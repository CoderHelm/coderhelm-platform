//! The run handlers end to end against the AWS stand-in: the voyage store
//! on the plans table, the order store and the worker queue. Invented data.

use std::sync::Arc;

use axum::http::StatusCode;
use common::voyage::{DecisionKind, ItemState, Voyage, VoyageState};
use common::voyage_run::gates::PlanShape;
use common::voyage_run::rows::{self, Pending, Step};
use common::voyage_store as store;
use serde_json::json;

use super::*;
use crate::fake_aws;

const TEAM: &str = "TEAM#acme";

fn dana() -> Claims {
    serde_json::from_value(json!({
        "sub": "USER#dana", "team_id": TEAM, "email": "dana@acme.example",
        "role": "admin", "github_login": "dana-ortiz", "exp": 4_000_000_000u64, "iat": 1u64,
    }))
    .unwrap()
}

fn sample(state: &str) -> Voyage {
    serde_json::from_value(json!({
        "id": "V1", "title": "Saved addresses at checkout", "state": state,
        "owner": "USER#dana", "owner_name": "Dana Ortiz", "repos": ["acme/web", "acme/api"],
        "settings": {"auto_run": true, "token_budget": 4000000},
        "created_at": "2026-12-07T14:02:11Z",
        "milestones": [{"id": "M1", "n": 1, "title": "Store addresses"},
                       {"id": "M2", "n": 2, "title": "Pick one at checkout"}],
        "requirements": [{"id": "R4", "text": "Quote again when the address changes",
                          "source_id": "s1", "anchor": "§4"}],
        "items": [
            {"id": "A", "n": "1.1", "key": "HELM-1", "milestone_id": "M1", "title": "Table",
             "repo": "acme/api", "order": 1, "state": "awaiting_approval"},
            {"id": "B", "n": "1.2", "key": "HELM-2", "milestone_id": "M1", "title": "Quote again",
             "repo": "acme/web", "order": 2, "state": "stuck", "failed_checks": 3,
             "covers": ["R4"], "depends_on": [{"item": "A"}],
             "status_line": "Checks fail on cart_totals.spec.ts, a test this change doesn't touch."},
            {"id": "C", "n": "2.1", "key": "HELM-3", "milestone_id": "M2", "title": "Picker",
             "repo": "acme/web", "order": 1, "depends_on": [{"item": "B"}], "state": "waiting"}
        ]
    }))
    .unwrap()
}

async fn seeded(v: Voyage) -> (fake_aws::Fake, Arc<AppState>) {
    let f = fake_aws::start().await;
    let st = fake_aws::state_all_tables(&f.url);
    store::save_new(&run_store(&st), TEAM, &v).await.unwrap();
    (f, st)
}

async fn decisions(st: &AppState) -> Vec<common::voyage::Decision> {
    store::decisions(&run_store(st), TEAM, "V1", None, 50)
        .await
        .unwrap()
}

fn item<'a>(v: &'a Voyage, id: &str) -> &'a common::voyage::Item {
    v.items.iter().find(|i| i.id == id).unwrap()
}

#[tokio::test]
async fn pause_and_resume_are_logged_and_resume_refuses_over_budget() {
    let (_f, st) = seeded(sample("running")).await;
    let v = pause(
        &st,
        &dana(),
        "V1",
        Note {
            note: Some("Waiting on finance sign-off.".into()),
        },
    )
    .await
    .unwrap()
    .0;
    assert_eq!(v.state, VoyageState::Paused);
    let v = resume(&st, &dana(), "V1", Note::default()).await.unwrap().0;
    assert_eq!(v.state, VoyageState::Running);
    let ds = decisions(&st).await;
    assert!(ds
        .iter()
        .any(|d| d.text.contains("Waiting on finance sign-off.")));
    assert!(ds.iter().any(|d| d.text.starts_with("Resumed")));

    let mut over = sample("paused");
    over.tokens = 4_000_000;
    let (_f, st) = seeded(over).await;
    assert_eq!(
        resume(&st, &dana(), "V1", Note::default())
            .await
            .unwrap_err(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        pause(&st, &dana(), "V9", Note::default())
            .await
            .unwrap_err(),
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn start_next_asks_the_worker_and_needs_a_running_voyage() {
    let (_f, st) = seeded(sample("running")).await;
    assert!(start_next(&st, &dana(), "V1", Note::default())
        .await
        .is_ok());
    let (_f, st) = seeded(sample("paused")).await;
    assert_eq!(
        start_next(&st, &dana(), "V1", Note::default())
            .await
            .unwrap_err(),
        StatusCode::CONFLICT
    );
}

async fn with_pending(st: &AppState) {
    let p = Pending {
        item_id: "A".into(),
        shape: PlanShape::of("acme/api", 2, &["api/addresses.rs".to_string()]),
        steps: vec![Step {
            title: "Add the saved_addresses table".into(),
            files: vec!["api/addresses.rs".into()],
        }],
        tokens: 260_000,
        runs_on: "CoderHelm cloud".into(),
        covers_text: "Your yes covers the later item in milestone 1 too, as long as its plan keeps this shape.".into(),
        card_id: String::new(),
        asked_at: "2026-12-14T09:00:00Z".into(),
    };
    rows::put_pending(&run_store(st), TEAM, "V1", &p)
        .await
        .unwrap();
}

#[tokio::test]
async fn the_plan_waiting_for_a_yes_and_what_it_covers() {
    let (_f, st) = seeded(sample("running")).await;
    assert_eq!(
        get_approval(&st, &dana(), "V1").await.unwrap_err(),
        StatusCode::NOT_FOUND
    );
    with_pending(&st).await;
    let p = get_approval(&st, &dana(), "V1").await.unwrap().0;
    assert_eq!(p.item_key, "HELM-1");
    assert_eq!(p.position, "first item of milestone 1");
    assert_eq!(p.files, 1);
    assert_eq!(p.steps[0].title, "Add the saved_addresses table");
    assert!(p.covers_text.contains("later item in milestone 1"));
}

#[tokio::test]
async fn a_yes_covers_the_milestone_and_the_item_codes() {
    let (_f, st) = seeded(sample("running")).await;
    with_pending(&st).await;
    let body = Approve {
        item: None,
        milestone: Some("M1".into()),
        decision: None,
        note: None,
    };
    let v = approve(&st, &dana(), "V1", body).await.unwrap().0;
    assert_eq!(item(&v, "A").state, ItemState::Running);
    assert_eq!(v.milestones[0].approved_by, "dana-ortiz");
    let yes = rows::yeses(&run_store(&st), TEAM, "V1").await;
    assert_eq!(yes.len(), 1);
    assert!(yes[0].milestone);
    assert!(rows::pending(&run_store(&st), TEAM, "V1").await.is_empty());
    assert!(decisions(&st)
        .await
        .iter()
        .any(|d| d.kind == DecisionKind::Approval));
    // Nothing else waits now.
    let again = Approve {
        item: None,
        milestone: None,
        decision: None,
        note: None,
    };
    assert_eq!(
        approve(&st, &dana(), "V1", again).await.unwrap_err(),
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn asking_for_changes_needs_words_and_plans_again() {
    let (_f, st) = seeded(sample("running")).await;
    with_pending(&st).await;
    let empty = Approve {
        item: Some("A".into()),
        milestone: None,
        decision: Some("changes".into()),
        note: None,
    };
    assert_eq!(
        approve(&st, &dana(), "V1", empty).await.unwrap_err(),
        StatusCode::BAD_REQUEST
    );
    let body = Approve {
        item: Some("A".into()),
        milestone: None,
        decision: Some("changes".into()),
        note: Some("Keep the old form for guests.".into()),
    };
    let v = approve(&st, &dana(), "V1", body).await.unwrap().0;
    assert_eq!(item(&v, "A").state, ItemState::Ready);
    assert!(rows::yeses(&run_store(&st), TEAM, "V1").await.is_empty());
}

#[tokio::test]
async fn the_replan_page_and_each_choice() {
    let (_f, st) = seeded(sample("running")).await;
    let r = replan_view(&st, &dana(), "V1", "B").await.unwrap().0;
    assert!(r.why_stopped.contains("third failed check"));
    assert_eq!(r.waiting, ["HELM-3"]);
    assert_eq!(r.choices[0].id, "fix");
    assert!(r.choices[0].suggested);
    assert!(r
        .choices
        .iter()
        .find(|c| c.id == "drop")
        .unwrap()
        .text
        .contains("§4"));
    assert_eq!(
        replan_view(&st, &dana(), "V1", "Z").await.unwrap_err(),
        StatusCode::NOT_FOUND
    );

    let bad = Replan {
        choice: "wish".into(),
        to: None,
        note: None,
    };
    assert_eq!(
        replan(&st, &dana(), "V1", "B", bad).await.unwrap_err(),
        StatusCode::BAD_REQUEST
    );
    let drop = Replan {
        choice: "drop".into(),
        to: None,
        note: None,
    };
    let v = replan(&st, &dana(), "V1", "B", drop).await.unwrap().0;
    assert_eq!(item(&v, "B").state, ItemState::Dropped);
    let ds = decisions(&st).await;
    assert!(ds
        .iter()
        .any(|d| d.kind == DecisionKind::Drop && d.text.contains("§4")));
    let again = Replan {
        choice: "fix".into(),
        to: None,
        note: None,
    };
    assert_eq!(
        replan(&st, &dana(), "V1", "B", again).await.unwrap_err(),
        StatusCode::CONFLICT
    );
}

#[tokio::test]
async fn replan_to_a_person_and_a_new_approach() {
    let (_f, st) = seeded(sample("running")).await;
    let person = Replan {
        choice: "person".into(),
        to: Some("Sam Lee".into()),
        note: None,
    };
    let v = replan(&st, &dana(), "V1", "B", person).await.unwrap().0;
    assert_eq!(item(&v, "B").state, ItemState::NotStarted);
    assert_eq!(item(&v, "B").assignee, "Sam Lee");
    let (_f, st) = seeded(sample("running")).await;
    let approach = Replan {
        choice: "approach".into(),
        to: None,
        note: Some("Quote on blur.".into()),
    };
    let v = replan(&st, &dana(), "V1", "B", approach).await.unwrap().0;
    assert_eq!(item(&v, "B").state, ItemState::Ready);
    assert_eq!(item(&v, "B").failed_checks, 0);
}

#[tokio::test]
async fn the_one_click_actions() {
    let (_f, st) = seeded(sample("running")).await;
    let act_ = |c: &str, to: Option<&str>| Replan {
        choice: c.into(),
        to: to.map(String::from),
        note: None,
    };
    let v = act(&st, &dana(), "V1", "B", act_("mark_flaky", None))
        .await
        .unwrap()
        .0;
    assert_eq!(item(&v, "B").state, ItemState::Running);
    let v = act(&st, &dana(), "V1", "C", act_("send_to_cloud", None))
        .await
        .unwrap()
        .0;
    assert_eq!(
        item(&v, "C").run_where,
        Some(common::voyage::RunWhere::Cloud)
    );
    let v = act(&st, &dana(), "V1", "C", act_("give", Some("Sam Lee")))
        .await
        .unwrap()
        .0;
    assert_eq!(item(&v, "C").state, ItemState::NotStarted);
    let v = act(&st, &dana(), "V1", "C", act_("start", None))
        .await
        .unwrap()
        .0;
    assert_eq!(item(&v, "C").state, ItemState::Ready);
    assert!(act(&st, &dana(), "V1", "C", act_("keep_theirs", None))
        .await
        .is_ok());
    assert!(act(&st, &dana(), "V1", "C", act_("keep_ours", None))
        .await
        .is_ok());
    assert_eq!(
        act(&st, &dana(), "V1", "C", act_("accept_scope", None))
            .await
            .unwrap_err(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        act(&st, &dana(), "V1", "C", act_("fly", None))
            .await
            .unwrap_err(),
        StatusCode::BAD_REQUEST
    );
    let ds = decisions(&st).await;
    assert!(ds.len() >= 6, "{}", ds.len());
}

#[tokio::test]
async fn a_proposed_scope_change_is_accepted_or_refused() {
    let mut v = sample("running");
    v.items[2].state = ItemState::Draft;
    let (_f, st) = seeded(v).await;
    let a = Replan {
        choice: "accept_scope".into(),
        to: None,
        note: None,
    };
    let v = act(&st, &dana(), "V1", "C", a).await.unwrap().0;
    assert_eq!(item(&v, "C").state, ItemState::Waiting);
}

#[tokio::test]
async fn a_retry_of_a_voyage_items_run_keeps_the_item() {
    use aws_sdk_dynamodb::types::AttributeValue as A;
    let f = fake_aws::start().await;
    let st = fake_aws::state_all_tables(&f.url);
    let rec: std::collections::HashMap<String, A> = [
        ("team_id", A::S(TEAM.into())),
        ("run_id", A::S("run-1".into())),
        ("ticket_source", A::S("alert".into())),
        ("ticket_id", A::S("HELM-7".into())),
        ("title", A::S("Preselect the default address".into())),
        ("repo", A::S("acme/web".into())),
        ("installation_id", A::N("42".into())),
        (common::voyage_run::FIELD_VOYAGE_ITEM, A::S("V1/A".into())),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v))
    .collect();
    let m = crate::routes::api::retry_message_as(&st, TEAM, "dana@acme.example".into(), None, &rec)
        .await
        .unwrap();
    assert_eq!(m.voyage_item.as_deref(), Some("V1/A"));
    assert!(common::voyage_run::is_voyage_run(&m));
}

#[test]
fn a_revert_branch_names_the_pull_request_it_undoes() {
    use crate::routes::github_webhook::reverted_pr;
    assert_eq!(reverted_pr("coderhelm/revert-846-1a2b3c4"), Some(846));
    assert_eq!(reverted_pr("coderhelm/helm-7-default-address"), None);
    assert_eq!(reverted_pr("coderhelm/revert-x-1a2b"), None);
}

#[tokio::test]
async fn a_persons_look_at_an_end_check_goes_to_the_worker() {
    let (_f, st) = seeded(sample("running")).await;
    let look = Replan {
        choice: "check_passed".into(),
        to: None,
        note: Some("Looks right.".into()),
    };
    assert!(act(&st, &dana(), "V1", "M1", look).await.is_ok());
    let bad = Replan {
        choice: "check_passed".into(),
        to: None,
        note: None,
    };
    assert_eq!(
        act(&st, &dana(), "V1", "M9", bad).await.unwrap_err(),
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn starting_a_voyage_brought_in_from_jira_makes_the_starter_its_owner() {
    let mut v = sample("breakdown");
    v.owner = String::new();
    v.owner_name = String::new();
    for it in v.items.iter_mut() {
        it.state = ItemState::Waiting;
    }
    let (_f, st) = seeded(v).await;
    let v = start(&st, &dana(), "V1", Note::default()).await.unwrap().0;
    assert_eq!(v.state, VoyageState::Running);
    assert_eq!(
        (v.owner.as_str(), v.owner_name.as_str()),
        ("USER#dana", "dana-ortiz")
    );

    // A voyage with an owner keeps them, whoever presses Start.
    let mut theirs = sample("breakdown");
    theirs.owner = "USER#sam".into();
    theirs.owner_name = "Sam Lee".into();
    for it in theirs.items.iter_mut() {
        it.state = ItemState::Waiting;
    }
    let (_f, st) = seeded(theirs).await;
    let v = start(&st, &dana(), "V1", Note::default()).await.unwrap().0;
    assert_eq!(v.owner, "USER#sam");
}
