//! The model builder's voyage routes end to end against the AWS stand-in:
//! the store on the plans table, the order store on the settings table, and
//! the worker queue. Invented data only.

use std::sync::Arc;

use axum::http::StatusCode;
use common::course_model::Condition;
use common::order_rules::RuleStore;
use common::voyage::{DecisionKind, Health, ItemState, Settings, Voyage, VoyageState};
use common::voyage_store as store;
use serde_json::json;

use super::*;
use crate::fake_aws;
use crate::routes::voyages::{
    Answer, DecisionsQuery, EditOp, Edits, ListQuery, Note, PriorityOrder, SetHealth,
};

const TEAM: &str = "TEAM#acme";

fn claims(sub: &str, role: &str) -> Claims {
    serde_json::from_value(json!({
        "sub": sub, "team_id": TEAM, "email": format!("{}@acme.example", &sub[5..]),
        "role": role, "github_login": null, "exp": 4_000_000_000u64, "iat": 1u64,
    }))
    .unwrap()
}

fn dana() -> Claims {
    claims("USER#dana", "admin")
}
fn sam() -> Claims {
    claims("USER#sam", "member")
}

fn sample(id: &str, state: &str) -> Voyage {
    let mut v: Voyage = serde_json::from_value(json!({
        "id": id, "title": format!("Voyage {id}"), "state": state,
        "owner": "USER#dana", "owner_name": "Dana Ortiz",
        "repos": ["acme/web", "acme/api"], "settings": {},
        "created_at": "2026-12-07T14:02:11Z",
        "milestones": [
            {"id": "M1", "n": 1, "title": "Store addresses"},
            {"id": "M2", "n": 2, "title": "Pick one at checkout"}
        ],
        "items": [
            {"id": "A", "n": "1.1", "key": "HELM-1", "milestone_id": "M1", "title": "Table",
             "repo": "acme/api", "order": 1, "touches": ["api/addresses.rs"]},
            {"id": "B", "n": "1.2", "key": "HELM-2", "milestone_id": "M1", "title": "API",
             "repo": "acme/api", "order": 2, "depends_on": [{"item": "A"}],
             "touches": ["api/addresses.rs"]},
            {"id": "C", "n": "2.1", "key": "HELM-3", "milestone_id": "M2", "title": "Picker",
             "repo": "acme/web", "order": 1, "depends_on": [{"item": "B"}], "assignee": "Sam Lee"}
        ],
        "questions": [
            {"id": "q1", "text": "Copy past addresses?", "affects": ["C"],
             "options": [{"id": "o1", "label": "The last 12 months"}, {"id": "o2", "label": "All"}],
             "asked_at": "2026-12-08T10:00:00Z"}
        ]
    }))
    .unwrap();
    // Past the breakdown, items are made: none is a draft any more.
    if !matches!(state, "describing" | "reading" | "breakdown") {
        for i in &mut v.items {
            i.state = common::voyage::ItemState::Waiting;
        }
    }
    v
}

async fn seeded(voyages_: &[Voyage]) -> (fake_aws::Fake, Arc<AppState>) {
    let f = fake_aws::start().await;
    let st = fake_aws::state_all_tables(&f.url);
    for v in voyages_ {
        store::save_new(&voyages(&st), TEAM, v).await.unwrap();
    }
    (f, st)
}

#[tokio::test]
async fn list_shows_tabs_counts_and_who_may_reorder() {
    let mut done = sample("V3", "done");
    done.done_at = chrono::Utc::now().to_rfc3339();
    let (f, st) = seeded(&[
        sample("V1", "running"),
        sample("V2", "breakdown"),
        done,
        sample("V4", "archived"),
    ])
    .await;
    // A plain plan in the same partition is not a voyage.
    f.store.put(
        &st.config.plans_table_name,
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("PLAN#P1")),
            ("title", json!("Plain")),
        ],
    );
    let l = list(&st, &dana(), ListQuery::default()).await.unwrap().0;
    assert_eq!(l.voyages.len(), 1);
    assert_eq!(l.voyages[0].id, "V1");
    assert_eq!(l.voyages[0].total, 3);
    assert_eq!(l.voyages[0].tracker_text, "CoderHelm only");
    assert_eq!(l.done_recently.len(), 1);
    assert_eq!(
        (
            l.counts.active,
            l.counts.planning,
            l.counts.done,
            l.counts.archived
        ),
        (1, 1, 1, 1)
    );
    assert!(l.can_reorder);
    let l = list(
        &st,
        &sam(),
        ListQuery {
            tab: Some("planning".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap()
    .0;
    assert_eq!(l.voyages[0].id, "V2");
    assert!(!l.can_reorder);
    assert_eq!(
        list(
            &st,
            &sam(),
            ListQuery {
                tab: Some("nope".into()),
                ..Default::default()
            }
        )
        .await
        .unwrap_err(),
        StatusCode::BAD_REQUEST
    );
}

#[tokio::test]
async fn only_voyage_templates_list_never_a_plan_template() {
    let (f, st) = seeded(&[]).await;
    // A plan template (Plans, Save as template) sits in the same table.
    f.store.put(
        &st.config.plans_table_name,
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("TEMPLATE#T1")),
            ("template_id", json!("T1")),
            ("title", json!("Runs page spacing fixes template")),
            ("description", json!("Two tasks from a finished plan")),
        ],
    );
    let t = templates(&st, &sam()).await.unwrap().0.templates;
    assert_eq!(t.len(), 3);
    assert!(t.iter().all(|x| x.builtin && x.id != "T1"));
    assert!(t.iter().all(|x| !x.title.contains("template")));
    // Each carries its shape: milestones, checks and gates.
    assert_eq!(t[0].id, "new-endpoint-plus-ui");
    assert_eq!(t[0].milestones.len(), 3);
    assert_eq!(t[0].milestones[0].title, "The endpoint, behind a flag");
    assert!(!t[0].checks.is_empty());
    assert!(!t[0].gates.is_empty());
}

#[tokio::test]
async fn only_autorun_holders_reorder() {
    let (_f, st) = seeded(&[sample("V1", "running"), sample("V2", "running")]).await;
    assert_eq!(
        set_priority(
            &st,
            &sam(),
            PriorityOrder {
                order: vec!["V2".into()]
            }
        )
        .await
        .unwrap_err(),
        StatusCode::FORBIDDEN
    );
    let l = set_priority(
        &st,
        &dana(),
        PriorityOrder {
            order: vec!["V2".into(), "V1".into()],
        },
    )
    .await
    .unwrap()
    .0;
    assert_eq!(
        l.voyages
            .iter()
            .map(|v| (v.id.as_str(), v.priority))
            .collect::<Vec<_>>(),
        [("V2", 1), ("V1", 2)]
    );
}

#[tokio::test]
async fn get_loads_with_decisions_and_can() {
    let (_f, st) = seeded(&[sample("V1", "breakdown")]).await;
    let v = get(&st, &sam(), "V1").await.unwrap().0;
    assert_eq!(v.items.len(), 3);
    assert_eq!(v.can, vec!["edit".to_string(), "abandon".to_string()]);
    assert_eq!(v.scope.at_start, 3);
    assert_eq!(
        get(&st, &sam(), "nope").await.unwrap_err(),
        StatusCode::NOT_FOUND
    );
    // Another team never sees it.
    let mut other = sam();
    other.team_id = "TEAM#other".into();
    assert_eq!(
        get(&st, &other, "V1").await.unwrap_err(),
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn answers_and_open_questions_move_readiness() {
    let (_f, st) = seeded(&[sample("V1", "running")]).await;
    let v = answer(
        &st,
        &sam(),
        "V1",
        Answer {
            question_id: "q1".into(),
            option: None,
            text: None,
            leave_open: true,
        },
    )
    .await
    .unwrap()
    .0;
    let c = v.items.iter().find(|i| i.id == "C").unwrap();
    assert_eq!(c.open_questions, vec!["q1".to_string()]);
    assert_eq!(c.readiness, common::voyage::Readiness::NeedsAnswer);
    let v = answer(
        &st,
        &sam(),
        "V1",
        Answer {
            question_id: "q1".into(),
            option: Some("o1".into()),
            text: None,
            leave_open: false,
        },
    )
    .await
    .unwrap()
    .0;
    let c = v.items.iter().find(|i| i.id == "C").unwrap();
    assert!(c.open_questions.is_empty());
    assert_eq!(c.readiness, common::voyage::Readiness::Ready);
    let q = &v.questions[0];
    assert_eq!(q.answer.as_deref(), Some("o1"));
    assert_eq!(q.answer_text, "The last 12 months");
    assert_eq!(v.recent_decisions[0].kind, DecisionKind::Answer);
    assert_eq!(v.decision_count, 2);
    // A made-up option is refused.
    let bad = answer(
        &st,
        &sam(),
        "V1",
        Answer {
            question_id: "q1".into(),
            option: Some("o9".into()),
            text: None,
            leave_open: false,
        },
    )
    .await
    .unwrap_err();
    assert_eq!(bad, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn edits_apply_refuse_and_write_the_order_store() {
    let (_f, st) = seeded(&[sample("V1", "running")]).await;
    let r = edit(
        &st,
        &sam(),
        "V1",
        Edits {
            ops: vec![
                EditOp::AddRule {
                    item: "A".into(),
                    after: "C".into(),
                    condition: None,
                },
                EditOp::AddRule {
                    item: "C".into(),
                    after: "A".into(),
                    condition: Some(Condition::OnStaging),
                },
                EditOp::AddItem {
                    milestone: "M2".into(),
                    title: "Help page".into(),
                    repo: None,
                },
            ],
        },
    )
    .await
    .unwrap()
    .0;
    assert_eq!(
        r.refused,
        vec!["That closes a loop: 1.1, 2.1, 1.2, 1.1.".to_string()]
    );
    let added = r
        .voyage
        .items
        .iter()
        .find(|i| i.title == "Help page")
        .unwrap();
    assert!(added.key.starts_with("HELM-"), "{}", added.key);
    // What the edit kept (the page's scope is worked out again on read).
    let (head, _) = store::load_head(&voyages(&st), TEAM, "V1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(head.scope.at_start, 3);
    assert_eq!(head.scope.now, 4);
    assert_eq!(head.scope.changes.len(), 1);
    // One rule per edge, with its condition.
    let rules = order_store(&st).read(TEAM).await.unwrap().rules;
    let staged = rules.iter().find(|r| r.id == "plan-V1-C-A").unwrap();
    assert_eq!(staged.condition, Some(Condition::OnStaging));
    assert_eq!(rules.len(), 3);
    // Both edits that stood are logged.
    let d = decisions(
        &st,
        &sam(),
        "V1",
        DecisionsQuery {
            q: Some("staging".into()),
        },
    )
    .await
    .unwrap()
    .0
    .decisions;
    assert_eq!(d.len(), 1);
    assert_eq!(d[0].kind, DecisionKind::OrderRule);
}

#[tokio::test]
async fn settings_need_autorun_and_admin_for_a_big_budget() {
    let (_f, st) = seeded(&[sample("V1", "running")]).await;
    let on = Settings {
        auto_run: true,
        ..Settings::default()
    };
    assert_eq!(
        update_settings(&st, &sam(), "V1", on.clone())
            .await
            .unwrap_err(),
        StatusCode::FORBIDDEN
    );
    let big = Settings {
        token_budget: store::DEFAULT_TOKEN_BUDGET * 2,
        ..Settings::default()
    };
    assert_eq!(
        update_settings(&st, &sam(), "V1", big.clone())
            .await
            .unwrap_err(),
        StatusCode::FORBIDDEN
    );
    let within = Settings {
        token_budget: 1_000_000,
        parallel: 40,
        ..Settings::default()
    };
    let v = update_settings(&st, &sam(), "V1", within).await.unwrap().0;
    assert_eq!(v.settings.parallel, 10);
    assert_eq!(v.settings.token_budget, 1_000_000);
    let v = update_settings(
        &st,
        &dana(),
        "V1",
        Settings {
            auto_run: true,
            ..big
        },
    )
    .await
    .unwrap()
    .0;
    assert!(v.settings.auto_run);
    let d = &v.recent_decisions[0];
    assert_eq!(d.kind, DecisionKind::Setting);
    assert!(d.text.contains("auto-run from off to on"), "{}", d.text);
}

#[tokio::test]
async fn archive_and_health_are_logged() {
    let (_f, st) = seeded(&[sample("V1", "running"), sample("V2", "done")]).await;
    assert_eq!(
        archive(&st, &sam(), "V1", Note::default())
            .await
            .unwrap_err(),
        StatusCode::CONFLICT
    );
    let v = archive(
        &st,
        &sam(),
        "V2",
        Note {
            note: Some("Shipped".into()),
        },
    )
    .await
    .unwrap()
    .0;
    assert_eq!(v.state, VoyageState::Archived);
    assert_eq!(v.recent_decisions[0].text, "Archived the voyage: Shipped");
    assert_eq!(
        set_health(
            &st,
            &sam(),
            "V1",
            SetHealth {
                health: Health::AtRisk,
                note: " ".into()
            }
        )
        .await
        .unwrap_err(),
        StatusCode::BAD_REQUEST
    );
    let v = set_health(
        &st,
        &sam(),
        "V1",
        SetHealth {
            health: Health::AtRisk,
            note: "Waiting on finance sign-off.".into(),
        },
    )
    .await
    .unwrap()
    .0;
    assert_eq!(v.health, Health::AtRisk);
    assert_eq!(v.health_note, "Waiting on finance sign-off.");
    assert_eq!(v.recent_decisions[0].kind, DecisionKind::ForecastOverruled);
}

#[tokio::test]
async fn abandon_cleans_the_books_and_tells_the_worker() {
    let mut v = sample("V1", "running");
    v.items[0].state = ItemState::Merged;
    v.items[1].state = ItemState::InReview;
    v.items[1].pr_number = 846;
    v.items[1].run_id = "R1".into();
    v.items[2].state = ItemState::Waiting;
    let (f, st) = seeded(&[v.clone()]).await;
    store::sync_rules(&order_store(&st), TEAM, &v, &|_| None)
        .await
        .unwrap();
    let r = abandon(
        &st,
        &dana(),
        "V1",
        Note {
            note: Some("Moved to next quarter".into()),
        },
    )
    .await
    .unwrap()
    .0;
    assert_eq!(r.voyage.state, VoyageState::Abandoned);
    assert!(r.summary.iter().any(|l| l == "Merged code stays: 1 items."));
    assert!(r.summary.iter().any(|l| l.contains("1 open pull requests")));
    assert!(order_store(&st).read(TEAM).await.unwrap().rules.is_empty());
    let merged = r.voyage.items.iter().find(|i| i.id == "A").unwrap();
    assert_eq!(merged.state, ItemState::Merged);
    let sent: Vec<serde_json::Value> = f
        .store
        .sent()
        .iter()
        .map(|b| serde_json::from_str(b).unwrap())
        .collect();
    let m = sent.iter().find(|m| m["type"] == "voyage_abandon").unwrap();
    assert_eq!(m["voyage_id"], "V1");
    assert_eq!(m["items"][0]["pr_number"], 846);
    assert_eq!(
        abandon(&st, &dana(), "V1", Note::default())
            .await
            .unwrap_err(),
        StatusCode::CONFLICT
    );
}

#[tokio::test]
async fn item_detail_reads_order_touches_and_who() {
    let (_f, st) = seeded(&[sample("V1", "running")]).await;
    let d = item(&st, &sam(), "V1", "1.2").await.unwrap().0;
    assert_eq!(d.item.id, "B");
    assert_eq!(d.milestone_title, "Store addresses");
    assert_eq!(d.order[0].text, "Starts after HELM-1 merges");
    assert!(!d.order[0].met);
    assert_eq!(d.touches[0].note, "also HELM-1, before this");
    assert_eq!(d.size_text, "Medium · forecast 2 days");
    let c = item(&st, &sam(), "V1", "C").await.unwrap().0;
    assert_eq!(c.who_why, "because Sam Lee is the assignee");
    assert_eq!(
        item(&st, &sam(), "V1", "Z").await.unwrap_err(),
        StatusCode::NOT_FOUND
    );
}
