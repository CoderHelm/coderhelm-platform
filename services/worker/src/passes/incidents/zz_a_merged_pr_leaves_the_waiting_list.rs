//! zz. The reviewer page listed pull requests under "Waiting", each with
//! "Auto-merge armed · CI failing: <check>", days after a person had merged
//! them (squash merges by an admin, merges through the merge queue). Its
//! CI line was also stale: a check that later passed still read failing.
//!
//! Why: the waiting list is the auto-merge gate's record per pull request.
//! When a pull request closed, the webhook recorded it only on a gate a
//! person had stopped. Every other gate was left to "the loop running", but
//! only a gate polling CI has one. A gate waiting on approvals, on a failing
//! check, on a conflict or on GitHub's merge rules waits for an event, and a
//! person's merge sends none it listens to (the check events of a closed
//! pull request name no pull request). The sweep read such gates only to
//! wake approved and green ones, and passed over a closed pull request
//! without a word. So the record kept its last state, and its last checklist,
//! until it expired 30 days later.
//!
//! Guarantee: a pull request that closes, merged by anyone or not, records
//! it on its gate, whatever the gate waited on (`finish_closed`): merged
//! with who merged it, or closed. Every chain on the record stops. The
//! pull request watch sweep reads every unfinished gate idle a few minutes
//! against GitHub, least recently read first and bounded: a close no event
//! reported is recorded the same way, and an open pull request gets its
//! head's checks as they are now, which the page shows in place of the
//! gate's older line. The page says when its list was last read.

use super::fixture::fn_src;
use crate::passes::await_merge::{sync_due, tick, Tick};
use aws_sdk_dynamodb::types::AttributeValue;
use common::merge_gate::{
    checklist_now, ci_now, closed_condition, closed_outcome, gate_ci_state, sync_claim_sk,
    sync_looks, sync_wakes, CiNow, CLOSED_CHAIN, CLOSED_UPDATE, STATE_BLOCKED_CI, STATE_CLOSED,
    STATE_CONFLICT, STATE_MERGED, STATE_STOPPED, STATE_WAITING_APPROVAL, STATE_WAITING_CI,
    SYNC_EVERY_SECS, SYNC_IDLE_SECS, SYNC_MAX_LOOKS,
};
use common::review_live::{pr_status, GROUP_DONE, GROUP_WAITING, PHASE_DONE};
use serde_json::{json, Value};
use std::collections::HashMap;

const HEAD: &str = "c0ffee1111111111111111111111111111111111";
const T0: i64 = 1_800_000_000;

fn webhook() -> &'static str {
    include_str!("../../../../gateway/src/routes/github_webhook.rs")
}
fn worker_gate() -> &'static str {
    include_str!("../await_merge.rs")
}
fn live_route() -> &'static str {
    include_str!("../../../../gateway/src/routes/reviewer.rs")
}

/// The `pull_request` of a `closed` event, as GitHub sends it.
fn closed_pr(merged: bool, merged_by: Option<&str>) -> Value {
    json!({
        "number": 41,
        "state": "closed",
        "merged": merged,
        "merged_at": if merged { json!("2026-03-02T10:00:00Z") } else { Value::Null },
        "merged_by": merged_by.map(|l| json!({"login": l})).unwrap_or(Value::Null),
        "head": {"sha": HEAD, "ref": "fix-login"},
    })
}

/// What the gate record says once the close is recorded.
fn recorded(pr: &Value) -> (&'static str, String) {
    let (merged, by) = closed_outcome(pr).expect("a closed pull request is recorded");
    (if merged { STATE_MERGED } else { STATE_CLOSED }, by)
}

/// The waiting list's grouping of a gate in `state` with its review done.
fn group(state: &str) -> &'static str {
    pr_status(PHASE_DONE, state).group
}

fn gate(state: &str, touched: i64, synced_at: Option<i64>) -> HashMap<String, AttributeValue> {
    let mut m: HashMap<String, AttributeValue> = [
        ("sk", AttributeValue::S("MERGEGATE#acme/web#000041".into())),
        ("state", AttributeValue::S(state.into())),
        ("head_sha", AttributeValue::S(HEAD.into())),
        ("armed_at", AttributeValue::N(touched.to_string())),
        ("installation_id", AttributeValue::N("7".into())),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v))
    .collect();
    if let Some(t) = synced_at {
        m.insert("synced_at".into(), AttributeValue::N(t.to_string()));
    }
    m
}

#[test]
fn a_squash_merge_by_a_person_leaves_waiting() {
    // The gate was blocked on a failing check when an admin squash merged.
    assert_eq!(group(STATE_BLOCKED_CI), GROUP_WAITING);
    let (state, by) = recorded(&closed_pr(true, Some("a-maintainer")));
    assert_eq!(state, STATE_MERGED);
    assert_eq!(by, "a-maintainer");
    assert_eq!(group(state), GROUP_DONE);
    assert_eq!(pr_status(PHASE_DONE, state).status, "merged");
    // Recorded on any gate, not only a stopped one.
    assert_eq!(closed_condition(true), "attribute_exists(sk)");
    assert!(!closed_condition(false).contains("stopped_by"));
    // The webhook records it for every close, before any return.
    let handler = fn_src(webhook(), "async fn handle_pull_request(");
    assert!(handler.contains("merge_gate::closed_outcome(&payload[\"pull_request\"])"));
    assert!(handler.contains("merge_gate::finish_closed("));
    assert!(!webhook().contains("finish_stopped"));
}

#[test]
fn a_merge_through_the_queue_leaves_waiting() {
    // GitHub's `closed` event of a queue merge: merged, by the queue.
    let (state, by) = recorded(&closed_pr(true, Some("merge-queue-app")));
    assert_eq!((state, by.as_str()), (STATE_MERGED, "merge-queue-app"));
    assert_eq!(group(state), GROUP_DONE);
    // A merge with no `merged` flag but a merge time is still a merge.
    let mut pr = closed_pr(true, None);
    pr["merged"] = Value::Null;
    assert_eq!(recorded(&pr).0, STATE_MERGED);
    // The worker's own close path records it the same way, after its
    // status edit, and no longer writes a hand merge as "closed".
    let gate_tick = worker_gate();
    let close = &gate_tick[gate_tick
        .find("PR not open — stop await-merge")
        .expect("the gate's close path")..];
    let close = &close[..close.find("return Ok(Next::Stop);").unwrap()];
    assert!(close.contains("common::merge_gate::finish_closed("));
    assert!(close.find("publish_status(").unwrap() < close.find("finish_closed(").unwrap());
}

#[test]
fn a_close_without_a_merge_leaves_waiting_and_never_unmerges() {
    let (state, by) = recorded(&closed_pr(false, None));
    assert_eq!((state, by.as_str()), (STATE_CLOSED, ""));
    assert_eq!(group(state), GROUP_DONE);
    // A late "closed" never turns a merged record back.
    assert!(closed_condition(false).contains("#st <> :merged"));
    // Every chain still running on the record stops at its next tick; a
    // new arming (a reopened pull request's next review) starts afresh.
    assert!(CLOSED_UPDATE.contains("chain_id = :closed"));
    assert_eq!(tick("01J0CHAIN", CLOSED_CHAIN, false), Tick::Superseded);
    assert_eq!(tick("", CLOSED_CHAIN, false), Tick::Start);
    // An open pull request records nothing.
    assert_eq!(closed_outcome(&json!({"state": "open"})), None);
    assert_eq!(closed_outcome(&json!({})), None);
}

#[test]
fn a_missed_webhook_is_healed_by_the_sweep() {
    let now = T0;
    let idle = now - 2 * 3600;
    let items = vec![
        // Merged two hours ago; the `closed` delivery never arrived.
        gate(STATE_BLOCKED_CI, idle, None),
        gate(
            STATE_WAITING_APPROVAL,
            idle,
            Some(now - 2 * SYNC_EVERY_SECS),
        ),
        gate(STATE_STOPPED, idle, None),
        gate(STATE_CONFLICT, idle, None),
        // Read a minute ago: not again this sweep.
        gate(STATE_WAITING_APPROVAL, idle, Some(now - 60)),
        // A live chain polls on its own.
        gate(STATE_WAITING_CI, now - 60, None),
        // Finished: never read again.
        gate(STATE_MERGED, idle, None),
        gate(STATE_CLOSED, idle, None),
    ];
    let due: Vec<String> = sync_due(&items, now)
        .iter()
        .map(|i| i["state"].as_s().unwrap().clone())
        .collect();
    // Never read first, then the least recently read.
    assert_eq!(
        due,
        vec![
            STATE_BLOCKED_CI,
            STATE_STOPPED,
            STATE_CONFLICT,
            STATE_WAITING_APPROVAL
        ]
    );
    assert!(!sync_looks(STATE_BLOCKED_CI, SYNC_IDLE_SECS - 1, None, now));
    assert!(sync_looks(STATE_BLOCKED_CI, SYNC_IDLE_SECS, None, now));
    // What the sweep reads from GitHub decides, as the webhook would have.
    let read = closed_pr(true, Some("a-maintainer"));
    assert_eq!(recorded(&read).0, STATE_MERGED);
    // Bounded, inside the sweep's GitHub budget, and it records the close
    // and the read through the same functions.
    const { assert!(SYNC_MAX_LOOKS > 0 && SYNC_MAX_LOOKS <= 200) };
    let sweep = fn_src(worker_gate(), "pub(crate) async fn sweep_stalled(");
    assert!(sweep.contains("sync_due(&items, now)"));
    assert!(sweep.contains("SYNC_MAX_LOOKS"));
    assert!(sweep.contains(".allows(state, installation_id, SWEEP_LOOK_REQUESTS)"));
    assert!(sweep.contains("mark_team_synced("));
    let one = fn_src(worker_gate(), "async fn sync_one(");
    assert!(one.contains("common::merge_gate::closed_outcome(&pr)"));
    assert!(one.contains("common::merge_gate::finish_closed("));
    assert!(one.contains("common::merge_gate::record_synced("));
    // The page is told when its list was last read against GitHub.
    let live = fn_src(live_route(), "pub async fn live_prs(");
    assert!(live.contains("team_synced_at(") && live.contains("\"synced_at\""));
}

#[test]
fn a_check_that_went_from_pending_to_success_shows_passing() {
    let gate_wrote = T0 - 3600;
    let body = "x\n- ✅ CoderHelm approved\n- ⏳ CI running: `scan`\n";
    let before = checklist_now(body, HEAD, gate_wrote, None);
    assert_eq!(before[1].text, "CI running: scan");
    // The sync read the head's checks after the gate last wrote: all passed.
    let green = CiNow::default();
    let now = checklist_now(body, HEAD, gate_wrote, Some((HEAD, T0, &green)));
    assert_eq!((now[1].mark, now[1].text.as_str()), ("done", "CI green"));
    assert_eq!(now[0].text, "CoderHelm approved");
    // A read older than the gate's own write, or of another head, changes
    // nothing.
    assert_eq!(
        checklist_now(body, HEAD, gate_wrote, Some((HEAD, gate_wrote - 1, &green)))[1].text,
        "CI running: scan"
    );
    assert_eq!(
        checklist_now(body, HEAD, gate_wrote, Some(("another", T0, &green)))[1].text,
        "CI running: scan"
    );
    // A check that failed since reads failing, named.
    let red = CiNow {
        pending: vec![],
        failing: vec!["scan".into()],
    };
    let failing = checklist_now(body, HEAD, gate_wrote, Some((HEAD, T0, &red)));
    assert_eq!(
        (failing[1].mark, failing[1].text.as_str()),
        ("blocked", "CI failing: scan")
    );
    // As the record stores it.
    let mut item = gate(STATE_BLOCKED_CI, gate_wrote, Some(T0));
    item.insert("ci_head".into(), AttributeValue::S(HEAD.into()));
    item.insert("ci_read_at".into(), AttributeValue::N(T0.to_string()));
    item.insert("ci_pending".into(), AttributeValue::L(vec![]));
    item.insert(
        "ci_failing".into(),
        AttributeValue::L(vec![AttributeValue::S("scan".into())]),
    );
    let (head, at, ci) = ci_now(&item).expect("the sync's read");
    assert_eq!((head.as_str(), at, ci.state()), (HEAD, T0, "failing"));
    // The gate itself is woken once for the head and the new CI state, so
    // its own state and status comment catch up; never for a CI state it
    // already shows, nor a gate that doesn't wait on CI.
    assert_eq!(gate_ci_state(body), "running");
    assert!(sync_wakes(STATE_WAITING_CI, gate_ci_state(body), &green));
    assert!(!sync_wakes(
        STATE_WAITING_CI,
        gate_ci_state(body),
        &CiNow {
            pending: vec!["scan".into()],
            failing: vec![],
        }
    ));
    assert!(!sync_wakes(STATE_WAITING_APPROVAL, "running", &green));
    assert!(!sync_wakes(STATE_STOPPED, "running", &green));
    assert_ne!(
        sync_claim_sk("acme", "web", 41, HEAD, "green"),
        sync_claim_sk("acme", "web", 41, HEAD, "failing")
    );
    let one = fn_src(worker_gate(), "async fn sync_one(");
    assert!(one.contains("common::merge_gate::sync_wakes(") && one.contains("sync_claim_sk("));
}
