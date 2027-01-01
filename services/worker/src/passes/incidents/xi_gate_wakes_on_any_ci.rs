//! xi. The auto-merge gate brought the base into a person's pull request
//! and CoderHelm approved the new head. A code scanner from another app
//! finished its check on that head well after the approval, the last one
//! to go green. Nothing merged: the pull request sat approved and green for
//! over an hour until a person merged it by hand. CoderHelm's own check on
//! the head read "Already handled" (a repeat delivery of the review).
//!
//! Why: the gate was evaluated only on CoderHelm's own events. A completed
//! check run, commit status or workflow run never woke it, and a completed
//! check suite woke it only when its record was bound to that very head
//! and waiting on CI. The review's arming had run before the head moved to
//! the approved commit, so the record said "head moved"; the repeat review
//! delivery was dropped without arming; and no sweep looked at the gate.
//!
//! Guarantee: any CI completion on a PR's head, from any app (check run,
//! check suite, commit status, workflow run), wakes the gate when it allows:
//! waiting on CI for that head, or CoderHelm's approval of that exact head.
//! One wake per head and window, delivered after the window closes, so two
//! events at once evaluate once and see both. A wake only ever re-evaluates
//! the PR's current head and never restarts a chain polling it. A repeat
//! review delivery wakes it the same way. The pull request watch sweep wakes
//! every idle gate whose PR is approved and green at its head, once per
//! head. The gate itself still merges only on CoderHelm's approval of the
//! exact head (not dismissed) and every check passed; one merge attempt
//! per head at a time.

use super::fixture::fn_src;
use crate::passes::await_merge::{
    classify_check_runs, decide_gate, wake_on_current_head, Action, GateView, ReviewRules,
};
use crate::passes::review_actions::Approvals;
use common::merge_gate::{
    ci_wake, merge_claim_sk, parse_record_sk, record_sk, sweep_claim_sk, sweep_looks, sweep_wakes,
    wake_claim_sk, wake_starts, CiWake, LIVE_CHAIN_SECS, STATE_BLOCKED_CI, STATE_CLOSED,
    STATE_CONFLICT, STATE_HEAD_MOVED, STATE_MERGED, STATE_PAUSED, STATE_STOPPED,
    STATE_WAITING_APPROVAL, STATE_WAITING_CI, SWEEP_CLAIM_SECS, SWEEP_IDLE_SECS, WAKE_DELAY_SECS,
    WAKE_WINDOW_SECS,
};
use serde_json::{json, Value};
use std::collections::HashMap;

const OLD: &str = "aaa1111c0ffee000000000000000000000000000";
const HEAD: &str = "bbb2222c0ffee000000000000000000000000000";
const T0: i64 = 1_800_000_000;

fn worker_gate() -> &'static str {
    include_str!("../await_merge.rs")
}
fn webhook() -> &'static str {
    include_str!("../../../../gateway/src/routes/github_webhook.rs")
}

/// A check run as GitHub lists it on the head.
fn run(name: &str, status: &str, conclusion: Option<&str>, started: &str) -> Value {
    json!({"name": name, "status": status, "conclusion": conclusion, "started_at": started})
}

/// The head's checks: the repo's own workflows done, and a code scanner from
/// another app that finishes last.
fn checks(scanner: (&str, Option<&str>)) -> Vec<Value> {
    vec![
        run(
            "build",
            "completed",
            Some("success"),
            "2026-03-02T10:00:00Z",
        ),
        run(
            "tests",
            "completed",
            Some("success"),
            "2026-03-02T10:00:01Z",
        ),
        run(
            "CoderHelm review",
            "completed",
            Some("neutral"),
            "2026-03-02T10:00:02Z",
        ),
        run(
            "Analyze (rust)",
            scanner.0,
            scanner.1,
            "2026-03-02T10:00:03Z",
        ),
    ]
}

fn view(bot: Option<&str>, dismissed: bool, ci: Option<Vec<Value>>) -> GateView {
    GateView {
        draft: false,
        by_app: false,
        require_human: false,
        bot_verdict: bot.map(str::to_string),
        bot_holding: vec![],
        approvals: Approvals {
            bot_dismissed_at_head: dismissed,
            ..Default::default()
        },
        want_labels: vec![],
        present_labels: vec![],
        labels_added_at: None,
        taken_off: vec![],
        preview_ran: vec![],
        ci: ci.map(|r| classify_check_runs(&r)),
        now: T0,
        head: HEAD.into(),
        base: "main".into(),
        review_decision: None,
        earlier_approval_holds: false,
        rules: ReviewRules::default(),
        requested: vec![],
        base_merge_at_head: false,
        blocked: None,
    }
}

/// Claims as `common::claim` takes them: a live one holds, an expired one
/// is taken over.
#[derive(Default)]
struct Claims(HashMap<String, i64>);

impl Claims {
    fn take(&mut self, sk: &str, ttl: u64, now: i64) -> bool {
        match self.0.get(sk) {
            Some(until) if *until >= now => false,
            _ => {
                self.0.insert(sk.to_string(), now + ttl as i64);
                true
            }
        }
    }
}

/// The gateway's whole rule for one CI completion, with the verdict read
/// only when the rule asks for it (`common::merge_gate::wake_on_ci`).
fn wakes(
    claims: &mut Claims,
    record: (&str, &str, bool),
    event_head: &str,
    verdict_at_event_head: Option<&str>,
    now: i64,
) -> bool {
    let go = match ci_wake(record.0, record.1, record.2, event_head) {
        CiWake::Leave => false,
        CiWake::Wake => true,
        CiWake::IfApproved => verdict_at_event_head == Some("APPROVE"),
    };
    go && claims.take(
        &wake_claim_sk("acme", "web", 42, event_head),
        WAKE_WINDOW_SECS,
        now,
    )
}

#[test]
fn a_late_check_from_another_app_wakes_the_gate_and_it_merges() {
    // CoderHelm approved HEAD; the gate armed and evaluated while the
    // scanner was still running: it polls.
    let d = decide_gate(&view(
        Some("APPROVE"),
        false,
        Some(checks(("in_progress", None))),
    ));
    assert_eq!(d.action, Action::PollCi);

    // The record as the incident left it: bound to HEAD, "head moved" (the
    // review's arming ran before the PR's head became HEAD). Before, only a
    // gate waiting on CI woke; now CoderHelm's approval of HEAD wakes it.
    let mut claims = Claims::default();
    let record = (STATE_HEAD_MOVED, HEAD, false);
    assert_eq!(
        ci_wake(record.0, record.1, record.2, HEAD),
        CiWake::IfApproved
    );
    assert!(wakes(&mut claims, record, HEAD, Some("APPROVE"), T0));
    // Paused after the poll window, or bound to the head before it: woken too.
    assert_eq!(ci_wake(STATE_PAUSED, HEAD, false, HEAD), CiWake::Wake);
    assert_eq!(
        ci_wake(STATE_WAITING_APPROVAL, HEAD, false, HEAD),
        CiWake::IfApproved
    );
    assert_eq!(
        ci_wake(STATE_HEAD_MOVED, OLD, false, HEAD),
        CiWake::IfApproved
    );

    // The wake starts a chain on the PR's current head (nothing polls it).
    assert!(wake_starts(STATE_HEAD_MOVED, HEAD, HEAD, 3_600));
    assert!(wake_on_current_head(
        &json!({"state": "open", "head": {"sha": HEAD}}),
        HEAD
    ));
    // The scanner's check finished green: every check passed, merge.
    let d = decide_gate(&view(
        Some("APPROVE"),
        false,
        Some(checks(("completed", Some("success")))),
    ));
    assert_eq!(d.action, Action::Merge);

    // Every kind of CI completion reaches the wake, from any app.
    let hook = webhook();
    for handler in [
        "async fn handle_check_run(",
        "async fn handle_check_suite(",
        "async fn handle_workflow_run(",
        "async fn handle_status(",
    ] {
        assert!(
            fn_src(hook, handler).contains("wake_gate"),
            "{handler} must wake the merge gate"
        );
    }
    assert!(hook.contains("\"status\" => handle_status("));
    // The workflow run wakes before it narrows to CoderHelm's own branches.
    let wf = fn_src(hook, "async fn handle_workflow_run(");
    assert!(wf.find("wake_gates_on_ci(").unwrap() < wf.find("is_own_branch(").unwrap());
    // A commit status names no PR: an open gate on that commit is found
    // from the records, and only GitHub is asked for the rest.
    let st = fn_src(hook, "async fn handle_status(");
    assert!(st.find("open_gates(").unwrap() < st.find("commits/{sha}/pulls").unwrap());
    assert!(!wake_on_current_head(
        &json!({"state": "closed", "head": {"sha": HEAD}}),
        HEAD
    ));
}

#[test]
fn a_repeat_review_delivery_wakes_the_gate_instead_of_ending_it() {
    let review = include_str!("../review_pr.rs");
    let at = |n: &str| review.find(n).unwrap_or_else(|| panic!("{n}"));
    let handled = at("\"Already handled\"");
    let wake = at("await_merge::wake_after_review(");
    let done = handled + review[handled..].find("return Ok(DONE);").unwrap();
    assert!(handled < wake && wake < done);
    // It wakes through the same rule and window as a CI completion.
    assert!(fn_src(worker_gate(), "pub async fn wake_after_review(")
        .contains("common::merge_gate::wake_on_ci("));
}

#[test]
fn the_sweep_merges_a_stalled_gate_once() {
    // Idle past every poll and re-check delay, still open: looked at.
    const { assert!(SWEEP_IDLE_SECS > LIVE_CHAIN_SECS && SWEEP_IDLE_SECS > 900) };
    assert!(sweep_looks(STATE_HEAD_MOVED, false, SWEEP_IDLE_SECS));
    assert!(sweep_looks(STATE_WAITING_CI, false, 2 * 3_600));
    // A chain that just touched it is left to run.
    assert!(!sweep_looks(STATE_WAITING_CI, false, 60));
    // Finished, stopped by a person, or a conflict: never looked at.
    for s in [STATE_MERGED, STATE_CLOSED, STATE_STOPPED, STATE_CONFLICT] {
        assert!(!sweep_looks(s, false, 99_999), "{s}");
    }
    assert!(!sweep_looks(STATE_PAUSED, true, 99_999));

    // Approved at the head and green: woken, once per head ever.
    let mut claims = Claims::default();
    let mut woken = 0;
    for pass in 0..6 {
        let now = T0 + pass * 15 * 60;
        if sweep_wakes(true, Some("APPROVE"), true)
            && claims.take(
                &sweep_claim_sk("acme", "web", 42, HEAD),
                SWEEP_CLAIM_SECS,
                now,
            )
        {
            woken += 1;
        }
    }
    assert_eq!(woken, 1, "the sweep never loops on one head");
    // A new head is a new look.
    assert!(claims.take(
        &sweep_claim_sk("acme", "web", 42, OLD),
        SWEEP_CLAIM_SECS,
        T0
    ));

    // The record's key names the PR the sweep reads.
    assert_eq!(
        parse_record_sk(&record_sk("acme", "web-app", 42)),
        Some(("acme".into(), "web-app".into(), 42))
    );
    assert_eq!(parse_record_sk("MERGEGATEWAKE#acme/web#000042#x"), None);

    // The sweep runs inside the pull request watch, claims before it sends,
    // and only a won claim sends (a failed write never sends a second wake).
    let watch = include_str!("../pr_watch.rs");
    assert!(fn_src(watch, "pub async fn sweep(").contains("await_merge::sweep_stalled("));
    let one = fn_src(worker_gate(), "async fn sweep_one(");
    assert!(one.find("sweep_claim_sk(").unwrap() < one.find("send(state").unwrap());
    assert!(one.contains("claim != common::claim::Claim::Won"));
    assert!(one.contains("ci_with_ui_proof(") && one.contains("bot_verdict_at_head("));
}

#[test]
fn no_merge_on_a_failing_check_an_older_approval_or_a_dismissal() {
    // A check failed: blocked, never merged.
    let d = decide_gate(&view(
        Some("APPROVE"),
        false,
        Some(checks(("completed", Some("failure")))),
    ));
    assert_eq!(d.action, Action::BlockedOnCi);
    assert_eq!(d.state, STATE_BLOCKED_CI);
    // CoderHelm approved OLD only: no verdict on HEAD, the gate waits.
    let d = decide_gate(&view(
        None,
        false,
        Some(checks(("completed", Some("success")))),
    ));
    assert_eq!(d.action, Action::WaitForPeople);
    // A dismissed approval of HEAD counts for nothing.
    let d = decide_gate(&view(
        Some("APPROVE"),
        true,
        Some(checks(("completed", Some("success")))),
    ));
    assert_eq!(d.action, Action::WaitForPeople);

    // A CI completion on HEAD wakes nothing without the approval of HEAD.
    let mut claims = Claims::default();
    assert!(!wakes(
        &mut claims,
        (STATE_HEAD_MOVED, OLD, false),
        HEAD,
        None,
        T0
    ));
    assert!(!wakes(
        &mut claims,
        (STATE_WAITING_APPROVAL, HEAD, false),
        HEAD,
        Some("REQUEST_CHANGES"),
        T0
    ));
    // A person's stop, a finished PR, a conflict: never woken.
    assert_eq!(ci_wake(STATE_PAUSED, HEAD, true, HEAD), CiWake::Leave);
    assert_eq!(ci_wake(STATE_MERGED, HEAD, false, HEAD), CiWake::Leave);
    assert_eq!(ci_wake(STATE_CONFLICT, HEAD, false, HEAD), CiWake::Leave);
    assert_eq!(ci_wake(STATE_WAITING_CI, HEAD, false, ""), CiWake::Leave);
    // The sweep wakes neither a red PR nor one approved on an older head.
    assert!(!sweep_wakes(true, Some("APPROVE"), false));
    assert!(!sweep_wakes(true, None, true));
    assert!(!sweep_wakes(false, Some("APPROVE"), true));
    // A wake for a head the PR moved past never takes the gate.
    assert!(!wake_on_current_head(
        &json!({"state": "open", "head": {"sha": OLD}}),
        HEAD
    ));
    let run = fn_src(worker_gate(), "pub async fn run(");
    assert!(run.find("wake_holds(").unwrap() < run.find("start_chain(").unwrap());
}

#[test]
fn two_events_at_once_evaluate_the_gate_once() {
    // Two checks complete in the same second: one wake.
    let mut claims = Claims::default();
    let record = (STATE_PAUSED, HEAD, false);
    assert!(wakes(&mut claims, record, HEAD, Some("APPROVE"), T0));
    assert!(!wakes(&mut claims, record, HEAD, Some("APPROVE"), T0));
    assert!(!wakes(&mut claims, record, HEAD, Some("APPROVE"), T0 + 20));
    // The wake is read after its window closes, so it sees both results.
    const { assert!(WAKE_DELAY_SECS as u64 >= WAKE_WINDOW_SECS) };
    // A completion after the window wakes it again.
    assert!(wakes(&mut claims, record, HEAD, Some("APPROVE"), T0 + 31));
    // A wake that lands while a chain polls the head leaves it to that chain.
    assert!(!wake_starts(STATE_WAITING_CI, HEAD, HEAD, 60));
    assert!(wake_starts(STATE_WAITING_CI, HEAD, HEAD, LIVE_CHAIN_SECS));
    // Two chains that both reach the merge: one merge attempt per head.
    let mut merges = Claims::default();
    let sk = merge_claim_sk("acme", "web", 42, HEAD);
    assert!(merges.take(&sk, common::merge_gate::MERGE_CLAIM_SECS, T0));
    assert!(!merges.take(&sk, common::merge_gate::MERGE_CLAIM_SECS, T0));
    let merge = fn_src(worker_gate(), "async fn merge(");
    assert!(merge.find("merge_claim_sk(").unwrap() < merge.find(".merge_pull_request(").unwrap());
    // The gateway's wake is claim-guarded before it is sent, and a failed
    // send frees the window for a redelivery.
    let wake = fn_src(webhook(), "async fn wake_gate_on_ci(");
    assert!(
        wake.find("merge_gate::wake_on_ci(").unwrap() < wake.find("send_to_queue_after(").unwrap()
    );
    assert!(wake.contains("common::claim::release("));
}
