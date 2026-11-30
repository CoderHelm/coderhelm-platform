//! Which reviewer build wrote a review, and what an older one's verdict is
//! worth now.
//!
//! Every stored review carries the reviewer build that produced it
//! ([`REVIEWER_BUILD`], the record's `reviewer_build`). A record written
//! before the stamp existed reads as build 0. A carried verdict copies the
//! build of the full review it rests on, so a carry never makes an old
//! verdict look new.
//!
//! A verdict from an older build is never carried to a new head, never
//! returned as "already reviewed" for the same commit, and never held
//! against a fresh review by the same-commit rule: the reviewer that wrote
//! it has since been fixed, so the pull request is reviewed again. A
//! standing request for changes from an older build is picked up by the
//! review sweep after a deploy ([`stale_hold`]), so it is reviewed again
//! without anyone asking.

use super::review_sweep::ReviewRecord;

/// The reviewer build. Raise it by one in any change that fixes what the
/// reviewer concludes (a rule that blocked wrongly, a check that ran in the
/// wrong place, a gate that read the wrong lines): every verdict an older
/// build left is then reviewed again instead of carried.
///
/// 1: blocking findings anchor on lines the pull request adds or changes;
/// the probe gate reads only the change; verification runs in the package
/// that owns each changed file and skips a package where only prose
/// changed.
pub const REVIEWER_BUILD: u32 = 1;

/// The record's verdict was written by a reviewer build older than this one.
pub fn predates(build: u32) -> bool {
    build < REVIEWER_BUILD
}

/// The build a carried verdict is stamped with: the build of the full review
/// it rests on, never the build that posted the carry.
pub fn carried_build(origin_build: u32) -> u32 {
    origin_build.min(REVIEWER_BUILD)
}

/// CoderHelm's latest finished review of the pull request was written by an
/// older reviewer build (a carry counts as the build it rests on). `records`
/// is newest first.
pub fn latest_predates(records: &[ReviewRecord]) -> bool {
    records
        .iter()
        .find(|r| r.is_review() && !r.failed())
        .is_some_and(|r| predates(r.reviewer_build))
}

/// CoderHelm's standing verdict on the pull request holds the merge and an
/// older reviewer build wrote it: the record, so the sweep reviews the head
/// again. `records` is newest first. An approval from an older build is left
/// standing: it holds nothing, and a push reviews it again before any carry.
pub fn stale_hold(records: &[ReviewRecord]) -> Option<&ReviewRecord> {
    let latest = records.iter().find(|r| r.is_review() && !r.failed())?;
    (latest.verdict != "APPROVE" && predates(latest.reviewer_build)).then_some(latest)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(verdict: &str, posted_as: &str, build: u32) -> ReviewRecord {
        ReviewRecord {
            verdict: verdict.into(),
            posted_as: posted_as.into(),
            head_sha: "0a1b2c3d".into(),
            created_at: "2026-03-02T10:00:00Z".into(),
            reviewer_build: build,
            ..Default::default()
        }
    }

    #[test]
    fn a_record_without_a_stamp_predates_every_build() {
        assert!(predates(0));
        assert!(!predates(REVIEWER_BUILD));
        assert_eq!(carried_build(0), 0);
        assert_eq!(carried_build(REVIEWER_BUILD), REVIEWER_BUILD);
    }

    #[test]
    fn only_a_held_merge_from_an_older_build_is_swept() {
        assert!(stale_hold(&[rec("REQUEST_CHANGES", "REQUEST_CHANGES", 0)]).is_some());
        // A carried request is a comment recorded as a request for changes.
        assert!(stale_hold(&[rec("REQUEST_CHANGES", "COMMENT", 0)]).is_some());
        assert!(stale_hold(&[rec("REQUEST_CHANGES", "REQUEST_CHANGES", REVIEWER_BUILD)]).is_none());
        assert!(stale_hold(&[rec("APPROVE", "APPROVE", 0)]).is_none());
        // An answered question isn't a verdict: the review under it decides.
        let q = rec("QUESTION", "COMMENT", 0);
        assert!(stale_hold(&[q.clone(), rec("APPROVE", "APPROVE", 0)]).is_none());
        assert!(stale_hold(&[q, rec("REQUEST_CHANGES", "REQUEST_CHANGES", 0)]).is_some());
        assert!(stale_hold(&[]).is_none());
    }
}
