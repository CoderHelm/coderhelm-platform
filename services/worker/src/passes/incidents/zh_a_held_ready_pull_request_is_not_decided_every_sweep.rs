//! zh. One finished run, a test fix, woke between 100 and 200 times a day for
//! days. Its pull request had been marked ready so the checks that skip drafts
//! would run, and was held because those checks were skipped on its head. The
//! draft sweep (every 15 minutes, and again a minute later whenever GitHub's
//! budget skipped a pass) only looked at a held pull request to see whether it
//! was still a draft; a pull request CoderHelm had marked ready is not a draft
//! by design, so the look always ended in a full decision: a model-free but
//! costly pass of GitHub reads, a description write and a log line, with
//! nothing new to decide.
//!
//! Guarantee: a held pull request that is open, not a draft, on the head its
//! hold was decided on, and held by CoderHelm's own marking it ready, is left
//! alone by the sweep until its head moves, it closes, the code that decided
//! it changes, or its hold is an hour old.

use chrono::{Duration, TimeZone, Utc};
use common::draft_hold::{DraftHold, Kind, Reason};
use serde_json::json;

use crate::passes::proof::checks_version;
use crate::passes::ready::{peek_unchanged, sweep_step, Candidate, SweepStep, RECHECK_HELD_SECS};

fn hold(head: &str, at: chrono::DateTime<Utc>) -> DraftHold {
    let mut h = DraftHold::new(
        Kind::Held,
        vec![Reason::new("The checks that test it were skipped", "")],
        7,
        "https://github.com/acme/site/pull/7",
    )
    .unwrap();
    h.ready = true;
    h.head = head.to_string();
    h.version = checks_version().to_string();
    h.checked_at = at.to_rfc3339();
    h
}

fn candidate(h: DraftHold) -> Candidate {
    Candidate {
        team_id: "TEAM#acme".into(),
        run_id: "run-1".into(),
        status: "completed".into(),
        owner: "acme".into(),
        repo: "site".into(),
        pr: 7,
        installation_id: 1,
        hold: Some(h),
    }
}

/// A day of sweeps against a pull request that never changes: how many full
/// decisions it gets.
fn decisions_in_a_day(sweeps_per_day: i64) -> usize {
    let start = Utc.with_ymd_and_hms(2026, 12, 7, 0, 0, 0).unwrap();
    let mut c = candidate(hold("abc123", start));
    let pr = json!({ "state": "open", "draft": false, "head": { "sha": "abc123" } });
    let gap = 86_400 / sweeps_per_day;
    let mut decided = 0;
    for i in 1..=sweeps_per_day {
        let now = start + Duration::seconds(gap * i);
        let step = sweep_step(&c, now, checks_version());
        let decide = match step {
            SweepStep::Decide => true,
            SweepStep::Peek => !peek_unchanged(c.hold.as_ref(), &pr),
            SweepStep::Skip => false,
        };
        if decide {
            decided += 1;
            c.hold = Some(hold("abc123", now));
        }
    }
    decided
}

#[test]
fn a_day_of_sweeps_decides_an_unchanged_ready_hold_once_an_hour_at_most() {
    // Every 15 minutes, and twice as often when the budget made a pass wait.
    for sweeps in [96, 192] {
        let n = decisions_in_a_day(sweeps);
        assert!(
            n <= (86_400 / RECHECK_HELD_SECS) as usize,
            "{n} decisions in {sweeps} sweeps"
        );
    }
}

#[test]
fn a_new_head_or_a_closed_pull_request_is_decided_at_once() {
    let now = Utc.with_ymd_and_hms(2026, 12, 7, 3, 0, 0).unwrap();
    let h = hold("abc123", now);
    let moved = json!({ "state": "open", "draft": false, "head": { "sha": "def456" } });
    let closed = json!({ "state": "closed", "draft": false, "head": { "sha": "abc123" } });
    let back_to_draft = json!({ "state": "open", "draft": true, "head": { "sha": "abc123" } });
    assert!(!peek_unchanged(Some(&h), &moved));
    assert!(!peek_unchanged(Some(&h), &closed));
    assert!(!peek_unchanged(Some(&h), &back_to_draft));
}
