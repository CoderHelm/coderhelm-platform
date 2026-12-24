//! zz. A run stopped because its steps made no progress, and the run guard
//! closed it to further steps. After each release the self-heal sweep said
//! on the run page that it had resumed, but the guard still refused the
//! step, so the run never moved and its page promised another try again.
//!
//! Guarantee: a resume takes back a guard stop that only ended the steps'
//! loop, in the write that claims the run; a stop at a limit is never
//! resumed; a stalled run gets a bounded number of tries, and then its page
//! no longer promises one.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use common::one_run::{passed_on, Holder};
use common::run_fail::{update, Cause, RunFailure};
use common::run_recovery::{self as rr, Ledger, Next};

use crate::passes::recover::{claim_write, failed_run_error, sweep_wants};
use crate::passes::run_guard::{hold_of, GuardState, Hold};

const STALL: &str = "Stopped: steps 3 and 4 made no progress in planning. The plan stayed at \
     revision 1 with 3 open gaps in fernway/shop";

/// A failed run on its record, held by the guard for `code`.
fn failed(code: Option<&str>, ledger: &Ledger) -> HashMap<String, AttributeValue> {
    let s = |v: &str| AttributeValue::S(v.to_string());
    let mut item = HashMap::from([
        ("team_id".to_string(), s("TEAM#fernway")),
        ("run_id".to_string(), s("run-stalled")),
        ("status".to_string(), s("failed")),
        ("repo".to_string(), s("fernway/shop")),
        ("ticket_id".to_string(), s("SHOP-7")),
        (
            "created_at".to_string(),
            s(&chrono::Utc::now().to_rfc3339()),
        ),
        ("error_message".to_string(), s(STALL)),
        (rr::FIELD_LEDGER.to_string(), s(&ledger.to_json())),
    ]);
    if let Some(code) = code {
        let guard = GuardState {
            continuations: 7,
            tasks_done: 4,
            ..Default::default()
        };
        item.insert("guard_open".into(), AttributeValue::Bool(true));
        item.insert("loop_stop_reason".into(), s(code));
        item.insert(
            "run_guard".into(),
            s(&serde_json::to_string(&guard).unwrap()),
        );
    }
    item
}

#[test]
fn the_claim_takes_back_the_stop_that_refused_every_step() {
    let item = failed(Some("continuations"), &Ledger::default());
    assert!(sweep_wants(&item, "release-2"));
    let hold = hold_of(&item);
    let (expression, condition, values) = claim_write(&hold);
    // `resume_run_to_running` starts no step while `guard_open` is there.
    assert!(expression.contains("REMOVE guard_open"), "{expression}");
    assert!(condition.contains("#s = :failed"), "{condition}");
    assert!(condition.contains("loop_stop_reason = :code"));
    let counts = &values.iter().find(|(k, _)| *k == ":g").unwrap().1;
    let guard: GuardState = serde_json::from_str(counts).unwrap();
    assert_eq!(guard.continuations, 0, "the counts start over");
    assert_eq!(guard.tasks_done, 4, "what is built stays counted");
    assert!(guard.trip().is_none());
}

#[test]
fn a_run_stopped_at_a_limit_is_never_resumed() {
    for code in ["spend", "pass_transitions", "run_ceiling", ""] {
        let item = failed(Some(code), &Ledger::default());
        assert_eq!(hold_of(&item), Hold::Stands, "{code}");
        assert!(!sweep_wants(&item, "release-2"), "{code}");
    }
    // A stop written after the run was read is never lost to the claim.
    let (_, condition, _) = claim_write(&hold_of(&failed(None, &Ledger::default())));
    assert!(condition.contains("attribute_not_exists(guard_open)"));
}

#[test]
fn each_release_gives_a_real_try_and_the_tries_end() {
    let c = failed_run_error(&failed(None, &Ledger::default()));
    assert!(c.stalled());
    let mut ledger = Ledger::default();
    ledger.record(&c, "restart_from_plan", "plan", "t");
    assert_eq!(rr::next(&c, &ledger, "plan"), Next::Park);
    for release in 1..=rr::MAX_STALL_TRIES {
        let version = format!("release-{release}");
        assert!(
            sweep_wants(&failed(None, &ledger), &version),
            "{version} tries it"
        );
        ledger.mark_healed(&version);
        ledger.one_more_stall_try(&c);
        assert!(
            matches!(rr::next(&c, &ledger, "plan"), Next::Repair { .. }),
            "{version}: the run goes on, not the same line again"
        );
        ledger.record(&c, "restart_from_plan", "plan", "t");
    }
    assert!(!sweep_wants(&failed(None, &ledger), "release-later"));
    assert!(!ledger.tries_again(&c));
}

#[tokio::test]
async fn the_page_promises_a_try_only_while_one_is_left() {
    use crate::passes::recover::{fakes, recover, At, Recovered};
    let c = rr::classify(STALL);
    let at = At {
        owner: "fernway",
        repo: "shop",
        base: "main",
        mark: "plan",
        now: "t",
        not_before_secs: 0,
        unreachable: false,
    };
    let host = fakes::FakeHost::with(&[("fernway/shop", &["main"])]);
    for (tries, promised) in [(0, true), (rr::MAX_STALL_TRIES, false)] {
        let store = fakes::FakeRun::default();
        store.ledger.lock().unwrap().stall_tries = tries;
        while recover(&host, &store, &c, &at).await != Recovered::Park {}
        let last = store.notes.lock().unwrap().last().unwrap().clone();
        assert_eq!(last.contains("after its next update"), promised, "{last}");
        assert_eq!(last.contains("Press Retry"), !promised, "{last}");
    }
    // The ticket hears the same: never "by itself" for a stopped run.
    let u = update(
        "run-stalled",
        &RunFailure {
            cause: Cause::Error(STALL),
            ..Default::default()
        },
        "t",
    );
    assert!(!u.said.contains("resumes the run by itself"), "{}", u.said);
    assert!(u.said.contains("after its next update"), "{}", u.said);
}

#[test]
fn a_ticket_that_went_on_to_a_later_run_is_not_built_twice() {
    let holder = |run: &str, status: Option<&str>| Holder {
        run_id: run.into(),
        status: status.map(str::to_string),
        idle_hours: 300,
        claim_secs: 1_000_000,
        with_person: false,
    };
    assert!(passed_on("run-1", Some(&holder("run-2", Some("merged")))));
    assert!(!passed_on("run-1", Some(&holder("run-1", Some("failed")))));
    assert!(!passed_on("run-1", None));
    assert!(!passed_on("run-1", Some(&holder("run-2", None))));
}

#[test]
fn a_run_starts_again_only_while_its_ticket_still_wants_it() {
    use crate::passes::naming_pr;
    use crate::passes::restart_gate::{decide, jira_ticket, left_line, recent, stopped, Gate};
    use serde_json::json;
    let read = |category: &str, who: serde_json::Value| {
        jira_ticket(
            &json!({"key": "SHOP-7", "status_category": category, "assignee_id": who}),
            "acct-dana",
        )
        .unwrap()
    };
    let open = read("indeterminate", json!("acct-dana"));
    assert_eq!(decide(true, false, Some(&open)), Gate::Start);
    for t in [
        read("done", json!("acct-dana")),
        read("new", json!("acct-sam")),
        read("new", json!(null)),
    ] {
        assert!(matches!(decide(true, false, Some(&t)), Gate::Leave(_)));
        assert!(matches!(decide(false, false, Some(&t)), Gate::Leave(_)));
    }
    let mut covered = open.clone();
    let prs = json!([
        {"number": 4, "title": "Fix SHOP-7", "head": {"ref": "coderhelm/shop-7-mail"}},
        {"number": 9, "title": "Outage mails", "body": "For SHOP-7", "head": {"ref": "dana/mails"}}
    ]);
    // The run's own pull requests never count as somebody else's.
    let other = naming_pr(&prs, "SHOP-7", "coderhelm/shop-7").unwrap();
    assert_eq!(other, 9);
    covered.covered_by = Some(format!("fernway/shop#{other}"));
    let Gate::Leave(why) = decide(true, false, Some(&covered)) else {
        panic!("a covered ticket is left");
    };
    assert!(left_line(&why).contains("fernway/shop#9"));
    // The team's limit, or a tracker that doesn't answer, waits.
    assert_eq!(decide(true, true, Some(&open)), Gate::Later);
    assert_eq!(decide(true, false, None), Gate::Later);
    assert_eq!(decide(false, false, None), Gate::Start);
    // An old run stays, however lately its record was written to.
    let mut old = failed(Some("continuations"), &Ledger::default());
    assert!(stopped(&old) && sweep_wants(&old, "release-2"));
    let before = chrono::Utc::now() - chrono::Duration::days(18);
    old.insert("created_at".into(), AttributeValue::S(before.to_rfc3339()));
    assert!(!sweep_wants(&old, "release-2"));
    assert!(!recent("", chrono::Utc::now(), 14));
    // Once left, no later release starts it.
    let ledger = Ledger {
        left: "its ticket is done".into(),
        ..Default::default()
    };
    assert!(!sweep_wants(&failed(None, &ledger), "release-3"));
}

#[test]
fn a_sweep_starts_a_few_stopped_runs_and_says_one_line() {
    let src = include_str!("../recover.rs");
    let sweep = &src[src.find("pub async fn self_heal_sweep(").unwrap()..];
    assert!(sweep.contains("stopped_runs >= restart_gate::STOPPED_PER_SWEEP"));
    let heal = &src[src.find("async fn heal_one(").unwrap()..];
    let gate = heal.find("restart_gate::decide(").unwrap();
    let claim = heal.find("claim_write(").unwrap();
    assert!(gate < claim, "the ticket is read before the run is claimed");
    assert!(heal.contains("let store = HeldNotes {"));
}
