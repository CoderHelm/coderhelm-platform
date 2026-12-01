//! vo. Any error a pass returned that the run had no special case for
//! ended the run as failed, usually with the raw HTTP error as its reason:
//! a 5xx in the middle of the coder's work, a branch that wasn't there, a
//! base branch someone deleted. The run tried the same thing again in a
//! fresh step without changing anything until its ceilings ran out.
//!
//! Guarantee: every pass error takes one recovery path before anything is
//! marked failed: transient errors are tried again after a backoff, states
//! CoderHelm repairs are repaired and the same pass resumes from its
//! checkpoint (no second plan, no repeated ticket or pull request), the
//! same error again with no progress takes the next strategy, and only a
//! person's step stops a run, as "needs you" in plain words. An error
//! nobody classified is CoderHelm's own problem: tried again with longer
//! waits, then parked for the self-heal sweep (`xg`). Failed runs CoderHelm now gets past are resumed by the
//! self-heal sweep, on deploy and every 15 minutes, once per run per
//! deploy.

use super::fixture::*;
use crate::passes::recover::replay::{Fault, World};
use common::run_recovery::{self as rr, Kind};

#[tokio::test]
async fn a_5xx_in_the_middle_of_implement_resumes_and_finishes() {
    let mut w = World::new("acme", "site", &["site", "api"], "tk-2");
    w.faults
        .push_back(Fault::ServerErrorAfterWrite("site".into()));
    assert!(w.run_to_end(6).await);
    w.finished_once();
    // The work written before the 5xx is kept: nothing is written twice.
    assert!(w.writes.values().all(|n| *n == 1), "{:?}", w.writes);
    let notes = w.run.notes.lock().unwrap().join("\n");
    assert!(notes.contains("GitHub didn't answer for a moment (502 Bad Gateway)"));
    assert!(notes.contains("Trying the same pass again from its checkpoint in 30 seconds"));
}

#[tokio::test]
async fn a_404_on_a_missing_branch_is_repaired_and_finishes() {
    let mut w = World::new("acme", "site", &["site"], "tk-3");
    w.faults
        .push_back(Fault::BranchDeletedAfterWrite("site".into()));
    assert!(w.run_to_end(6).await);
    w.finished_once();
    let notes = w.run.notes.lock().unwrap().join("\n");
    assert!(notes.contains("Repaired:"), "{notes}");
    assert!(!notes.contains("api.github.com"));
}

#[tokio::test]
async fn a_deleted_base_branch_moves_to_the_default_and_finishes() {
    let mut w = World::new("acme", "site", &["site"], "tk-4");
    w.host.remove("acme/site", "main");
    w.host.add("acme/site", "trunk");
    w.host
        .default
        .lock()
        .unwrap()
        .insert("acme/site".into(), "trunk".into());
    assert!(w.run_to_end(6).await);
    w.finished_once();
    assert_eq!(w.base, "trunk");
    assert!(w.prs.values().all(|base| base == "trunk"));
}

/// An error nobody classified is CoderHelm's own problem (`xg`): tried
/// again with longer waits, then parked for the self-heal sweep with an
/// internal alert. It never stops the run for a person.
#[tokio::test]
async fn an_unclassified_error_is_retried_then_parked_never_a_persons() {
    let odd = "The frobnicator returned an answer nobody expected";
    let mut w = World::new("acme", "site", &["site"], "tk-5");
    for _ in 0..4 {
        w.faults.push_back(Fault::Unclassified(odd.into()));
    }
    assert!(!w.run_to_end(8).await);
    assert!(w.stopped.is_none(), "never a person's: {:?}", w.stopped);
    assert!(w.parked);
    assert_eq!(rr::classify(odd).kind, Kind::Unknown);
    // The one ending write parks it for the self-heal sweep.
    let u = common::run_fail::update(
        "R1",
        &common::run_fail::RunFailure {
            cause: common::run_fail::Cause::Error(odd),
            ..Default::default()
        },
        "now",
    );
    assert_eq!(u.status, common::run_status::FAILED);
    assert!(u.resumable);
    // Three tries with longer waits, then parked.
    assert_eq!(w.steps, 4);
    // Once it gets past it, the next error starts its own count.
    let mut w = World::new("acme", "site", &["site"], "tk-6");
    w.faults.push_back(Fault::Unclassified(odd.into()));
    assert!(w.run_to_end(6).await);
    w.finished_once();
}

#[test]
fn the_orchestrator_recovers_before_anything_is_marked_failed() {
    let src = include_str!("../mod.rs");
    let arm = &src[src.find("Ok(Err(e)) => {").expect("the error arm")..];
    let recover = arm
        .find("recover::after_error(")
        .expect("the recovery path");
    let fail = arm
        .find("fail_run(state, &msg, &run_id, &sanitized")
        .expect("the one failed write");
    let person = arm.find("recover::stop_for_person(").expect("needs you");
    assert!(recover < fail && recover < person);
    // Every failed write for an error reads the error first: an
    // unclassified one is parked as CoderHelm's own problem. A stop the pass knew the reason
    // for is typed and never read by the classifier (`vv`).
    let fail_fn = fn_src(src, "pub(crate) async fn fail_run(");
    assert!(fail_fn.contains("common::run_fail::Cause::Error(error_msg)"));
    let funnel = include_str!("../../../../common/src/run_fail.rs");
    assert!(funnel.contains("rr::ending(&raw)"));
    // The sweep runs every 15 minutes and on each release's first start.
    let main = include_str!("../../main.rs");
    assert!(main.contains("passes::recover::on_new_release(&state).await;"));
    assert!(main.contains("passes::recover::self_heal_sweep(&state).await;"));
    let infra = include_str!("../../../../../infra/lib/api-stack.ts");
    let rule = &infra[infra
        .find("\"SelfHealSweepSchedule\"")
        .expect("the schedule")..];
    assert!(rule[..600].contains("Duration.minutes(15)"));
    assert!(rule[..600].contains("type: \"self_heal_sweep\""));
}
