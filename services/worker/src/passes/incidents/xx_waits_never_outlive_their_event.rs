//! xx. Two waits went on after what they waited for had happened. A run
//! stopped because the change it built on closed was told that reopening
//! the change takes it back to waiting by itself. The change was reopened,
//! but only the 15-minute sweep read stopped runs: the reopen webhook went
//! to the review triggers and returned, and the check a pull request event
//! sent skipped stopped runs. On an alert route that waits out a quiet
//! window before posting the recovery, the run that waited on a person for
//! that alert stayed waiting after the recovery posted: only a recovery
//! posted at once closed it, and the later post (the worker's episode
//! check) never reached the run.
//!
//! Guarantees: a pull request closed or reopened sends the team's change
//! check before any return a reopen reaches, naming the change, and that
//! check reads the runs stopped by that change's close (the sweep stays the
//! backstop for every team). A recovery closes its waiting run through one
//! path, `common::run_wake::alert_cleared`, whether it posts at once (the
//! gateway's `alert_delivery`) or after the quiet window (the worker's
//! episode check).

use common::change_wait::{self as cw, Dependency};
use common::run_wake::{self, AlertWake};

const GITHUB_WEBHOOK: &str = include_str!("../../../../gateway/src/routes/github_webhook.rs");
const GATEWAY_WAKE: &str = include_str!("../../../../gateway/src/routes/run_wake.rs");
const COMMON_WAKE: &str = include_str!("../../../../common/src/run_wake.rs");
const CHANGE_WAIT: &str = include_str!("../change_wait.rs");
const EPISODES: &str = include_str!("../alert_episodes.rs");
const MAIN: &str = include_str!("../../main.rs");

fn fn_src<'a>(src: &'a str, head: &str) -> &'a str {
    let start = src.find(head).unwrap_or_else(|| panic!("{head} is gone"));
    let rest = &src[start..];
    let end = [
        "\nfn ",
        "\npub fn ",
        "\nasync fn ",
        "\npub async fn ",
        "\n#[cfg(test)]",
    ]
    .iter()
    .filter_map(|h| rest[1..].find(h).map(|i| i + 1))
    .min()
    .unwrap_or(rest.len());
    &rest[..end]
}

/// The reopen GitHub reports reaches the run stopped by that change's close
/// at once; the sweep is only the backstop.
#[test]
fn a_reopened_change_takes_its_run_back_when_github_reports_it() {
    assert!(cw::event_moves_change("reopened"));
    assert!(cw::event_moves_change("closed"));
    let dep = Dependency {
        ticket: "WEB-7".into(),
        repo: "acme/bookstore-web".into(),
        pr: 12,
        ..Default::default()
    };
    assert!(cw::moved_is(&dep, "acme/bookstore-web", 12));
    assert!(!cw::moved_is(&dep, "acme/bookstore-web", 99));
    assert!(cw::moved_is(&dep, "", 0), "the sweep reads every change");
    assert_eq!(
        cw::after_close(Some(("open", false))),
        Some(cw::AfterClose::Reopened)
    );

    // The webhook sends the check before the reopen returns to the review
    // triggers.
    let handler = GITHUB_WEBHOOK
        .split("async fn handle_pull_request(")
        .nth(1)
        .unwrap();
    let check = handler
        .find("change_wait_check(action, payload, team_id)")
        .expect("the pull request handler sends the change check");
    assert!(check < handler.find("return handle_review_trigger(").unwrap());
    assert!(check < handler.find("if action != \"closed\"").unwrap());

    // The worker's check reads the stopped runs of that team for that
    // change, not only the sweep.
    assert!(MAIN.contains("passes::change_wait::check_change(&state, &msg).await;"));
    let scoped = fn_src(CHANGE_WAIT, "async fn check_scoped(");
    assert!(scoped.contains("check_closed(state, team, repo, pr)"));
    assert!(!scoped.contains("if team.is_none()"));
    let closed = fn_src(CHANGE_WAIT, "async fn check_closed(");
    assert!(closed.contains("super::team_runs::of_team(state, t, &filter)"));
    assert!(closed.contains("cw::moved_is(&dep, repo, pr)"));
    assert!(CHANGE_WAIT.contains("check_scoped(state, team, \"\", 0)"));
}

/// A recovery posted after the quiet window closes the waiting run the
/// way a recovery posted at once does: one path.
#[test]
fn a_later_recovery_closes_its_waiting_run_through_the_same_path() {
    for why in common::handback::HUMAN_ONLY {
        assert_eq!(
            run_wake::alert_wake(run_wake::WAITING, why.code(), true),
            Some(AlertWake::Close),
            "{why:?}"
        );
    }
    // Both posts end in the one close.
    let gateway = fn_src(GATEWAY_WAKE, "pub async fn alert_delivery(");
    assert!(gateway.contains("run_wake::alert_cleared("));
    assert!(!GATEWAY_WAKE.contains("async fn close_cleared("));
    let cleared = EPISODES
        .split("Decision::Cleared(ended) =>")
        .nth(1)
        .unwrap();
    let cleared = &cleared[..cleared.find("Decision::Remind =>").unwrap()];
    assert!(cleared.contains("episodes::post_cleared("));
    assert!(cleared.contains("common::run_wake::alert_cleared("));
    assert!(cleared.contains("common::run_wake::alert_ticket_id(&msg.fingerprint)"));
    // The close is written once, in common.
    let shared = fn_src(COMMON_WAKE, "pub async fn alert_cleared(");
    assert!(shared.contains("alert_wake(text(&item, \"status\"), &wait.handback, true)"));
    assert!(shared.contains("close_cleared(dynamo, runs_table, team_id, &item)"));
    assert_eq!(
        COMMON_WAKE.matches("pub async fn close_cleared(").count(),
        1
    );
    // The gateway's ticket for an alert is the one the worker looks up.
    let alerts = include_str!("../../../../gateway/src/routes/alerts.rs");
    let ticket = fn_src(alerts, "pub fn ticket_id(");
    assert!(ticket.contains("common::run_wake::alert_ticket_id(fingerprint)"));
}
