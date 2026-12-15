//! Every carried field, the runs in flight and the suggestion's signals.
//! Invented data only (team acme, acme/web and acme/api, Dana Ortiz).

use super::*;
use crate::course_model::Condition;
use crate::order_rules::{ItemState as Known, Tri};
use crate::voyage_run::{next_to_start, Team, Trigger};

fn sv(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}
fn lv(v: &[&str]) -> AttributeValue {
    AttributeValue::L(v.iter().map(|x| sv(x)).collect())
}

fn row(pairs: &[(&str, AttributeValue)]) -> Row {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect()
}

fn plan_rows() -> (Row, Vec<Row>) {
    let plan = row(&[
        ("sk", sv("PLAN#P1")),
        ("plan_id", sv("P1")),
        ("title", sv("Saved addresses")),
        ("description", sv("Shoppers keep addresses for next time.")),
        ("repo", sv("acme/api")),
        ("chat_id", sv("CH1")),
        (
            "criteria",
            lv(&["Addresses are saved", "Checkout preselects one"]),
        ),
        ("created_at", sv("2026-12-01T10:00:00Z")),
    ]);
    let tasks = vec![
        row(&[
            ("task_id", sv("T1")),
            ("title", sv("Store addresses")),
            ("description", sv("A table and an endpoint.")),
            (
                "acceptance_criteria",
                sv("- Saves an address\n1. Lists them\n\n* Deletes one"),
            ),
            ("status", sv("filed")),
            ("state", sv("merged")),
            ("task_order", AttributeValue::N("0".into())),
            ("covers", lv(&["C1"])),
            ("files", lv(&["api/addresses.rs"])),
            ("jira_ticket_key", sv("acme-12")),
            ("jira_ticket_url", sv("https://acme.example/browse/ACME-12")),
            ("approved_at", sv("2026-12-02T09:00:00Z")),
            ("approved_by", sv("Dana Ortiz")),
            ("run_tokens", AttributeValue::N("900000".into())),
        ]),
        row(&[
            ("task_id", sv("T2")),
            ("title", sv("Pick one at checkout")),
            ("repo", sv("acme/web")),
            ("status", sv("filed")),
            ("state", sv("working")),
            ("task_order", AttributeValue::N("1".into())),
            ("depends_on", sv("T1")),
            ("covers", lv(&["C2"])),
            ("run_id", sv("R2")),
            ("issue_url", sv("https://github.com/Acme/Web/issues/212")),
            ("pr_url", sv("https://github.com/acme/web/pull/846")),
            ("touches", lv(&["web/Checkout.tsx"])),
        ]),
        row(&[
            ("task_id", sv("T3")),
            ("title", sv("Docs")),
            ("status", sv("draft")),
            ("task_order", AttributeValue::N("2".into())),
            ("depends_on_all", lv(&["T1", "T2@on_staging"])),
            ("edited_at", sv("2026-12-03T09:00:00Z")),
            ("edited_by", sv("Sam Lee")),
            ("added_by_kind", sv("person")),
            ("created_at", sv("2026-12-02T12:00:00Z")),
        ]),
        row(&[
            ("task_id", sv("T4")),
            ("title", sv("Old idea")),
            ("status", sv("rejected")),
            ("task_order", AttributeValue::N("3".into())),
            ("rejected_at", sv("2026-12-02T10:00:00Z")),
            ("rejected_by", sv("Dana Ortiz")),
        ]),
    ];
    (plan, tasks)
}

fn made() -> (Voyage, Vec<Decision>) {
    let (p, t) = plan_rows();
    to_voyage(
        &plan_in(&p, &t),
        None,
        "USER#dana",
        "Dana Ortiz",
        "2026-12-15T09:00:00Z",
    )
}

#[test]
fn the_plan_row_becomes_the_voyage_in_place() {
    let (v, _) = made();
    assert_eq!(v.id, "P1");
    assert_eq!(v.title, "Saved addresses");
    assert_eq!(v.goal, "Shoppers keep addresses for next time.");
    assert_eq!(v.state, VoyageState::Breakdown);
    assert_eq!(
        v.repos,
        vec!["acme/api".to_string(), "acme/web".to_string()]
    );
    assert_eq!(
        v.made_from_plan,
        Some(MadeFromPlan {
            plan_id: "P1".into(),
            title: "Saved addresses".into(),
            chat_id: "CH1".into()
        })
    );
    assert_eq!(v.milestones.len(), 1);
    assert!(v.items.iter().all(|i| i.milestone_id == v.milestones[0].id));
    assert_eq!(
        v.items.iter().map(|i| i.n.as_str()).collect::<Vec<_>>(),
        ["1.1", "1.2", "1.3", "1.4"]
    );
    assert_eq!(v.tokens, 900_000);
    assert_eq!((v.scope.at_start, v.scope.now), (3, 3));
    assert!(!v.started_at.is_empty());
    // A new title wins.
    let (p, t) = plan_rows();
    let (v, _) = to_voyage(
        &plan_in(&p, &t),
        Some("Addresses"),
        "USER#dana",
        "Dana",
        "now",
    );
    assert_eq!(v.title, "Addresses");
}

#[test]
fn tickets_keep_their_keys() {
    let (v, _) = made();
    let t1 = &v.items[0];
    assert_eq!(t1.key, "ACME-12");
    let tk = t1.ticket.as_ref().unwrap();
    assert_eq!((tk.tracker.as_str(), tk.linked), ("jira", true));
    let t2 = &v.items[1];
    assert_eq!(t2.key, "acme/web#212");
    assert_eq!(t2.ticket.as_ref().unwrap().tracker, "github");
    // No ticket: no key yet (a HELM key is given when it is saved).
    assert_eq!(v.items[2].key, "");
}

#[test]
fn order_files_checks_and_covers_carry() {
    let (v, _) = made();
    assert_eq!(
        v.items[0]
            .done_when
            .iter()
            .map(|c| c.text.as_str())
            .collect::<Vec<_>>(),
        ["Saves an address", "Lists them", "Deletes one"]
    );
    assert_eq!(v.items[0].touches, vec!["api/addresses.rs".to_string()]);
    assert_eq!(v.items[1].touches, vec!["web/Checkout.tsx".to_string()]);
    assert_eq!(v.items[1].repo, "acme/web");
    assert_eq!(v.items[0].repo, "acme/api");
    assert_eq!(v.items[1].depends_on.len(), 1);
    assert_eq!(v.items[1].depends_on[0].item, "T1");
    let docs = &v.items[2].depends_on;
    assert_eq!(docs.len(), 2);
    assert_eq!(docs[1].condition, Condition::OnStaging);
    assert_eq!(v.items[0].covers, vec!["C1".to_string()]);
    assert_eq!(v.items[1].brief, "");
    assert_eq!(v.items[0].brief, "A table and an endpoint.");
}

#[test]
fn success_criteria_become_requirements_with_coverage() {
    let (v, _) = made();
    assert_eq!(v.requirements.len(), 2);
    assert_eq!(v.requirements[0].id, "C1");
    assert_eq!(v.requirements[0].text, "Addresses are saved");
    assert_eq!(v.requirements[0].covered_by, vec!["T1".to_string()]);
    assert_eq!(v.requirements[1].covered_by, vec!["T2".to_string()]);
    assert_eq!(v.sources.len(), 1);
    assert_eq!(v.sources[0].id, PLAN_SOURCE_ID);
    assert_eq!(v.sources[0].requirements, 2);
}

#[test]
fn states_and_runs_carry() {
    let (v, _) = made();
    assert_eq!(v.items[0].state, ItemState::Merged);
    assert_eq!(v.items[1].state, ItemState::Running);
    assert_eq!(v.items[1].run_id, "R2");
    assert_eq!(v.items[1].pr_number, 846);
    assert_eq!(v.items[2].state, ItemState::Draft);
    assert_eq!(v.items[3].state, ItemState::Dropped);
    let t = |state: &str, status: &str, run: &str| TaskIn {
        state: state.into(),
        status: status.into(),
        run_id: run.into(),
        ..Default::default()
    };
    assert_eq!(
        item_state(&t("in_review", "filed", "R")),
        ItemState::InReview
    );
    assert_eq!(
        item_state(&t("needs_you", "filed", "R")),
        ItemState::Running
    );
    assert_eq!(item_state(&t("failed", "filed", "R")), ItemState::Failed);
    assert_eq!(item_state(&t("", "waiting", "")), ItemState::Waiting);
    assert_eq!(item_state(&t("queued", "filed", "R")), ItemState::Waiting);
    assert_eq!(item_state(&t("", "approved", "")), ItemState::Draft);
}

#[test]
fn the_plans_history_becomes_decisions() {
    let (_, d) = made();
    let texts: Vec<&str> = d.iter().map(|x| x.text.as_str()).collect();
    assert!(texts.contains(&"Approved the task \"Store addresses\" in the plan."));
    assert!(texts.contains(&"Rejected the task \"Old idea\" in the plan."));
    assert!(texts.contains(&"Changed the task \"Docs\" in the plan."));
    assert!(texts.contains(&"Added the task \"Docs\" to the plan (by hand)."));
    let last = d.last().unwrap();
    assert_eq!(last.text, "Made from plan Saved addresses");
    assert_eq!(last.by, "USER#dana");
    assert_eq!(last.by_name, "Dana Ortiz");
    assert_eq!(last.affects.len(), 4);
    // Oldest first before it.
    assert!(d[..d.len() - 1].windows(2).all(|w| w[0].at <= w[1].at));
}

#[test]
fn a_running_item_never_gets_a_second_run() {
    let (mut v, _) = made();
    v.state = VoyageState::Running;
    v.settings.auto_run = true;
    v.settings.plan_approval = crate::voyage::PlanApproval::None;
    for (k, i) in v.items.iter_mut().enumerate() {
        if i.key.is_empty() {
            i.key = format!("HELM-{k}");
        }
    }
    let known = |_: &str| Known {
        merged: Tri::Yes,
        on_staging: Tri::Yes,
        in_production: Tri::Yes,
        out: Tri::Yes,
    };
    let team = Team {
        cloud_free: 10,
        tokens_refused: None,
        default_budget: 0,
        local: None,
        kill_switch: false,
        people: &[],
        busy_files: &[],
        conflicts: &[],
        rules: &[],
        state_of: &known,
        now: 1_800_000_000,
    };
    for trigger in [
        Trigger::Auto,
        Trigger::StartNext {
            voyage_id: "P1".into(),
        },
        Trigger::Start {
            voyage_id: "P1".into(),
            item_id: "T2".into(),
        },
    ] {
        let a = next_to_start(&[&v], &team, &trigger);
        assert!(
            !a.starts.iter().any(|s| s.item_id == "T2"),
            "{trigger:?} started the running item again"
        );
    }
}

#[test]
fn the_suggestion_names_what_fired() {
    assert_eq!(suggestion(3, &["acme/web".into()], Some(4)), None);
    let s = suggestion(PLAN_IDEAL_MAX_TASKS + 1, &["acme/web".into()], None).unwrap();
    assert_eq!(s.signals, vec!["tasks".to_string()]);
    assert!(
        s.reason.starts_with("Its 6 open tasks are more than the 5"),
        "{}",
        s.reason
    );
    let s = suggestion(
        2,
        &["acme/web".into(), "Acme/API".into(), "acme/web".into()],
        None,
    )
    .unwrap();
    assert_eq!(s.signals, vec!["repos".to_string()]);
    assert!(s.reason.starts_with("It touches 2 repositories"));
    let s = suggestion(2, &[], Some(PLAN_IDEAL_MAX_TASKS + 3)).unwrap();
    assert_eq!(s.signals, vec!["estimate".to_string()]);
    assert!(s.reason.contains("up to 8 runs"));
    let s = suggestion(9, &["acme/web".into(), "acme/api".into()], Some(12)).unwrap();
    assert_eq!(s.signals.len(), 3);
    assert!(s
        .reason
        .contains(", it touches 2 repositories and this team's"));
}
