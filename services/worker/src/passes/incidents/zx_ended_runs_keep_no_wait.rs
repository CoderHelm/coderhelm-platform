//! zx. Finished runs kept naming checks as running, and holds outlived the
//! pull request they were for. Runs that had ended still carried a check wait (a run that finished green still named two
//! checks as running) and held drafts belonged to runs that had merged,
//! closed or been retried. Only a wait that ended in its own code path was
//! ever cleared.
//!
//! Guarantee: the wait on checks is cleared when CI is green, and a sweep
//! releases any check wait or hold a run no longer has (the run ended, or
//! its green result is newer than the wait), through conditional writes, so
//! it is idempotent and never touches a live wait.

use common::ci_watch::Wait;
use common::wait_model::{stale_waits, RunWaits, StaleWait};

fn wait() -> Wait {
    Wait {
        head: "f5068aa".into(),
        pending: vec![
            "Deploy Staging (in_progress)".into(),
            "Plan prod (in_progress)".into(),
        ],
        since: 1_000,
        ..Wait::default()
    }
}

#[test]
fn a_run_that_finished_green_keeps_no_check_wait() {
    let r = RunWaits {
        status: "completed".into(),
        ci_last: "passed".into(),
        updated: 1_200,
        ci_wait: Some(wait()),
        has_hold: false,
        settled: false,
    };
    assert_eq!(stale_waits(&r).len(), 1);
    // The green path itself clears it before the review starts.
    let src = include_str!("../resume.rs");
    let at = src
        .find("CiVerdict::Green | CiVerdict::NoChecks =>")
        .unwrap();
    assert!(src[at..at + 400].contains("clear_ci_wait"));
}

#[test]
fn a_run_that_merged_or_closed_keeps_neither_wait_nor_hold() {
    for status in ["merged", "closed", "failed", "cancelled", "retried"] {
        let r = RunWaits {
            status: status.into(),
            updated: 5,
            ci_wait: Some(wait()),
            has_hold: true,
            ..RunWaits::default()
        };
        assert_eq!(
            stale_waits(&r),
            vec![
                StaleWait::CiWait("the run ended"),
                StaleWait::Hold("the run ended")
            ],
            "{status}"
        );
    }
}

#[test]
fn a_live_wait_is_left_alone_and_the_sweep_runs_with_the_draft_sweep() {
    let waiting = RunWaits {
        status: "awaiting_ci".into(),
        ci_wait: Some(wait()),
        ..RunWaits::default()
    };
    assert!(stale_waits(&waiting).is_empty());
    let main = include_str!("../../main.rs");
    assert!(main.contains("passes::wait_settle::sweep(&state)"));
    let sweep = include_str!("../wait_settle.rs");
    assert!(
        sweep.contains("attribute_exists(#w)"),
        "writes are conditional"
    );
}
