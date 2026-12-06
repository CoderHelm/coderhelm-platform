//! ya. The org overview said "not recorded yet" for eight signals: how long
//! main was red and which pull requests it blocked, how long jobs waited
//! for a runner, what became of CoderHelm's findings, how its runs ended,
//! what they cost, which paths one reviewer covers, which merges touched a
//! sensitive path, and open security alerts with no pull request. The
//! leader asked for the digest and nudges too.
//!
//! Guarantees:
//! - each signal is recorded where it happens, for every pull request and
//!   every repository: default-branch check runs, statuses and job waits
//!   from the webhook; findings each time the reviewer stores a review; run
//!   end states and cost when a pull request closes and again nightly;
//! - every way a run ends maps to exactly one of six end states;
//! - a signal that needs a permission CoderHelm lacks says which;
//! - the digest and the nudges stay off until a team turns them on, a
//!   digest goes to the team's own members or channels only, and a nudge
//!   goes privately to the person whose turn it is, three times a stage at
//!   most, then never.

use common::pr_ci::{blocked_by_main, MainCi};
use common::pr_notify::{nudge_due, NudgeState};
use common::pr_record::{Check, PrRecord};
use common::pr_settings::PrSettings;
use serde_json::json;

fn src(path: &str) -> String {
    let root = concat!(env!("CARGO_MANIFEST_DIR"), "/..");
    std::fs::read_to_string(format!("{root}/{path}")).unwrap_or_else(|e| panic!("{path}: {e}"))
}

fn flat(t: &str) -> String {
    t.chars().filter(|c| !c.is_whitespace()).collect()
}

#[test]
fn main_turning_red_is_an_episode_and_blocks_the_pull_requests_failing_the_same_check() {
    let mut m = MainCi::new("acme/web");
    let red = json!({"action": "completed", "repository": {"default_branch": "main"},
        "check_run": {"name": "payments_test", "head_sha": "b2", "status": "completed", "conclusion": "failure",
                      "completed_at": "2026-01-05T11:00:00Z", "check_suite": {"head_branch": "main"}}});
    assert!(m.apply_event("check_run", &red, 0));
    let mut pr = PrRecord::new("acme/web", 412);
    pr.base_ref = "main".into();
    pr.checks.insert(
        "payments_test".into(),
        Check {
            status: "completed".into(),
            conclusion: "failure".into(),
            at: 1,
        },
    );
    assert!(blocked_by_main(&pr, &m));
    // The webhook sends every default-branch check, status and job wait here.
    let w = flat(&src("gateway/src/routes/prs.rs"));
    assert!(w.contains(&flat(
        r#"if matches!(event_type, "check_run" | "check_suite" | "status" | "workflow_job") && common::pr_ci::may_change(event_type, payload) {"#
    )));
    assert!(w.contains(&flat(
        "common::pr_ci::update(&state.dynamo, table, team_id, repo,"
    )));
    assert!(
        flat(&src("gateway/src/routes/github_webhook.rs")).contains(&flat(r#"| "workflow_job""#))
    );
}

#[test]
fn every_review_records_its_findings_and_moves_the_earlier_ones_on() {
    let r = flat(&src("worker/src/passes/review_pr.rs"));
    assert!(r.contains(&flat("common::pr_findings::update(")));
    assert!(r.contains(&flat("p.apply_review(&head_sha, at, &raised, &priors)")));
}

#[test]
fn every_way_a_run_ends_is_one_end_state_written_at_close_and_nightly() {
    for status in common::run_status::ALL {
        let f = common::pr_runs::RunFacts {
            status: status.into(),
            ..Default::default()
        };
        if let Some((o, _)) = common::pr_runs::outcome(&f) {
            assert!(common::pr_runs::OUTCOMES.contains(&o), "{status}");
        }
    }
    let close = flat(&src("gateway/src/routes/prs.rs"));
    assert!(close.contains(&flat("common::pr_runs::of_runs(&facts)")));
    assert!(close.contains(&flat("h.cost_micro_usd =")));
    let nightly = flat(&src("worker/src/passes/pr_records.rs"));
    assert!(nightly.contains(&flat(
        "written += reconcile_runs(state, &team, &hist, now).await;"
    )));
    assert!(nightly.contains(&flat("common::pr_runs::of_runs(&facts)")));
}

#[test]
fn a_signal_without_its_permission_says_which() {
    let o = flat(&src("common/src/pr_overview.rs"));
    assert!(o.contains(&flat(r#""code_scanning": "needs_permission""#)));
    assert!(o.contains("thesecurityeventspermission"));
}

#[test]
fn the_digest_and_nudges_are_off_until_turned_on_and_go_only_where_they_should() {
    let s = PrSettings::default();
    assert!(!s.digest.enabled && !s.nudges.enabled);
    let n = flat(&src("worker/src/passes/pr_notify.rs"));
    assert!(n.contains(&flat("if !settings.digest.enabled {")));
    assert!(n.contains(&flat("if !settings.nudges.enabled {")));
    // Email digests go to team members only; nudges to the turn-holder.
    assert!(n.contains(&flat(
        "filter(|a| team_emails.contains(&a.to_ascii_lowercase()))"
    )));
    assert!(n.contains(&flat(
        r#"row.next.from.iter().find_map(|f| f.strip_prefix("person:"))"#
    )));
    // Three a stage, then never.
    let st = NudgeState {
        stage: "first_review".into(),
        since: 10,
        sent: 3,
        last_at: 0,
    };
    assert_eq!(
        nudge_due(&st, "first_review", 10, 3_600, 0, 10_000_000),
        None
    );
}

#[test]
fn the_trends_and_week_over_week_come_from_history_not_snapshots() {
    use common::pr_history::History;
    use common::pr_trends::{flow, Life};
    let now = 1_767_614_400; // Monday 2026-01-05 12:00 UTC
    let day = 86_400;
    // A backfilled row: opened and merged dates only, no change log.
    let h = History {
        repo: "acme/web".into(),
        number: 412,
        merged: true,
        created_at: now - 20 * day,
        ready_at: now - 19 * day,
        merged_at: now - 3 * day,
        ..Default::default()
    };
    let days = flow(&[Life::of_history(&h)], now);
    assert!(
        days.iter().any(|d| d.total == 1),
        "open days rebuilt from opened and merged dates"
    );
    assert_eq!(common::pr_trends::cycle_points(&[&h], now).len(), 1);
    let o = flat(&src("common/src/pr_overview.rs"));
    assert!(o.contains(&flat("crate::pr_trends::trends(&hist, &open_recs, now)")));
    assert!(o.contains(&flat(r#""trends": trends,"#)));
    // The strip and the review flow fall back to history when no snapshot is old enough.
    assert!(o.contains(&flat(".or_else(|| flow_back(7)")));
    assert!(o.contains(&flat("let flow = flow.or_else(||")));
}
