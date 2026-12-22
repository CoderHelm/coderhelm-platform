//! zs. A run built everything it could and had one planned task left: use a
//! hook from another ticket's pull request once that one merges. Its
//! planned-work rounds were told to build the task now, had nothing to
//! import, made no progress and ended the run failed.
//!
//! Guarantee: a planned task that needs another change still open is never
//! given to a round. The run finishes everything else, gets its checks
//! green, waits for that change by name without spending, and goes on with
//! exactly that task on the same pull request once it merged. A task that
//! only says its own file is missing is work to build now, as before.

use super::fixture::*;
use crate::passes::finish_planned as fp;
use common::change_wait::{self as cw, Dependency, OtherWork, Settled, Sources};

const WAITS: &str = "The submit hook defines its own request. Import the shared request hook of \
    the balance ticket once it merges, and drop the local types.";

#[test]
fn only_a_task_that_names_another_change_waits() {
    for waits in [
        WAITS,
        "`src/cards/api.ts` needs the route from FERN-12, which isn't built yet",
        "Remove the local type after fernway/api#7 lands",
        "The endpoint is not on main yet; it comes with PR #41",
    ] {
        assert!(cw::task_waits(waits), "{waits}");
    }
    for work in [
        // Work not done says its own file is missing: that is the work.
        "`src/cards/Balance.test.tsx` doesn't exist yet",
        "The balance page is not implemented yet",
        "`docs/cards.md` was never created",
        // What follows this pull request's own merge waits for nobody else.
        "Turn the flag on once this PR merges",
        "Remove the old route after the pull request is merged",
    ] {
        assert!(!cw::task_waits(work), "{work}");
    }
}

#[test]
fn the_wait_names_the_change_and_keeps_the_work() {
    let sibling = OtherWork {
        ticket: "FERN-12".into(),
        run_id: "R-12".into(),
        repo: "fernway/app".into(),
        pr: 41,
        status: "awaiting_ci".into(),
        waits_on: Vec::new(),
    };
    // The feature's release ticket has no pull request, and will wait for
    // this run: waiting for it too would hold both for good.
    let release = OtherWork {
        ticket: "FERN-15".into(),
        run_id: "R-15".into(),
        repo: "fernway/app".into(),
        pr: 0,
        status: "failed".into(),
        waits_on: Vec::new(),
    };
    let found = cw::find(
        &Sources {
            cause: WAITS,
            ticket_text: "Gift cards: the request form",
            own_ticket: "FERN-13",
            siblings: &[sibling, release],
            ..Default::default()
        },
        "t0",
    )
    .expect("the open ticket of the same feature");
    let dep = cw::for_planned(&found, &[WAITS.to_string()]);
    let line = cw::note(&dep);
    assert!(line.starts_with("Waiting for FERN-12"), "{line}");
    assert!(line.contains("The rest is built"), "{line}");
    assert!(!line.contains("FERN-15"), "{line}");
    // Kept in the run's record, and through a change that drops out.
    let kept = Dependency::from_json(&dep.to_json()).unwrap();
    assert_eq!(kept.planned, vec![WAITS.to_string()]);
    let (left, settled) = cw::settle_all(&dep, vec![(dep.clone(), Settled::Waiting)]);
    assert_eq!(settled, Settled::Waiting);
    assert_eq!(left.planned, dep.planned);
    // After the merge, a round is told exactly that work.
    let round = fp::first_round_of(&dep.planned, chrono::Utc::now()).unwrap();
    assert_eq!(fp::told(&round.feedback), dep.planned);
}

#[test]
fn every_way_into_planned_work_leaves_out_what_waits() {
    let resume = include_str!("../resume.rs");
    for f in [
        "async fn run_pending_round(",
        "async fn start_planned_work(",
        "async fn after_planned_round(",
    ] {
        assert!(
            fn_src(resume, &format!("\n{f}")).contains("change_wait::split_planned("),
            "{f}"
        );
    }
    assert!(include_str!("../mod.rs").contains("change_wait::split_planned("));
    // A completed run with such work waits; its pull request goes on with a
    // planned-work round, never a new plan.
    let done = fn_src(resume, "\nasync fn complete_run_with_status(");
    let hold = done.find("change_wait::hold_at_end(").expect("the wait");
    let end = done.rfind("end_run(").expect("the ending");
    assert!(hold < end);
    let wait = include_str!("../change_wait.rs");
    assert!(wait.contains("Settled::Merged if !dep.planned.is_empty() => resume_planned("));
}
