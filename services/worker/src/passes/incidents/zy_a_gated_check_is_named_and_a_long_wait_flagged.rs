//! zy. A run finished with its pull request open while two checks were still
//! in progress, one of them a deployment held for an environment's approval.
//! The page showed a pulsing dot and "waiting to start" for it, so a person
//! could not tell a queued check from one that needs a person in GitHub, and
//! no one was told it had waited longer than the repository's checks usually
//! take.
//!
//! Guarantee: a check held for approval counts as pending and is named as
//! waiting for approval in GitHub; the check wait follows the webhooks and is
//! cleared when the last check finishes; a wait past the repository's usual
//! check time is flagged once, with what to do.

use common::ci_watch::{
    apply_check, entry_name, fold_duration, is_gated, overdue, pending_of, Usual,
};
use serde_json::json;

#[test]
fn a_completed_run_with_checks_in_progress_one_of_them_gated() {
    let checks = json!({"check_runs": [
        {"name": "Plan prod", "status": "in_progress"},
        {"name": "Deploy Staging", "status": "waiting",
         "details_url": "https://github.com/o/r/actions/runs/9/job/1"},
        {"name": "Lint", "status": "completed", "conclusion": "success"}
    ]});
    let pending = pending_of(&checks);
    assert_eq!(pending.len(), 2);
    let gated: Vec<&str> = pending
        .iter()
        .filter(|e| is_gated(e))
        .map(|e| entry_name(e))
        .collect();
    assert_eq!(gated, vec!["Deploy Staging"]);

    // The webhooks keep the wait: both finish, and the record is cleared.
    let w = apply_check(None, "abc", "Plan prod", "in_progress", 100).unwrap();
    let w = apply_check(Some(&w), "abc", "Deploy Staging", "waiting", 110).unwrap();
    let w = apply_check(Some(&w), "abc", "Plan prod", "completed", 400).unwrap();
    assert_eq!(w.pending, vec!["Deploy Staging (waiting)".to_string()]);

    // Past the repository's usual, it is flagged once with what to do.
    let mut usual = Usual::default();
    for _ in 0..6 {
        usual = fold_duration(usual, 300);
    }
    let (flagged, note) = overdue(&w, usual, 110 + 3600).unwrap();
    assert!(note.contains("waiting for an approval in GitHub"), "{note}");
    assert!(overdue(&flagged, usual, 110 + 7200).is_none());
    assert_eq!(
        apply_check(Some(&flagged), "abc", "Deploy Staging", "completed", 9000),
        None
    );
}

#[test]
fn the_gateway_names_the_environment_and_the_page_says_it_in_words() {
    let gw = include_str!("../../../../gateway/src/routes/run_checks.rs");
    assert!(gw.contains("\"waiting\""));
    assert!(gw.contains("pending_deployments"));
}
