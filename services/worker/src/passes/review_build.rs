//! Which reviewer build wrote a review, and what another build's verdict is
//! worth now.
//!
//! Every stored review carries the reviewer build that produced it
//! ([`REVIEWER_BUILD`], the record's `reviewer_build`). The build is a hash
//! of the sources that decide a verdict, made by `worker/build.rs`
//! (`review_stamp`): any change to how the reviewer concludes is a new
//! build, with no number to remember. A record written before the stamp
//! existed has none. A carried verdict copies the build of the full review
//! it rests on, so a carry never makes an old verdict look current.
//!
//! A verdict another build wrote is never carried to a new head, never
//! returned as "already reviewed" for the same commit, and never held
//! against a fresh review by the same-commit rule: the reviewer that wrote
//! it has changed since, so the pull request is reviewed again. A standing
//! request for changes from another build is picked up by the review sweep
//! after a deploy ([`stale_hold`]), a few pull requests per team at a time
//! (`review_sweep::STALE_PER_TEAM`), so it is reviewed again without anyone
//! asking. A release that changes none of the reviewer's sources keeps the
//! build, and nothing is reviewed again for it.

use super::review_sweep::ReviewRecord;

/// The reviewer build this worker runs: the stamp of its reviewer sources.
pub const REVIEWER_BUILD: &str = env!("CODERHELM_REVIEWER_BUILD");

/// The record's verdict was written by another reviewer build than this
/// one (or by one before the stamp).
pub fn other_build(build: &str) -> bool {
    build != REVIEWER_BUILD
}

/// The build a carried verdict is stamped with: the build of the full review
/// it rests on, never the build that posted the carry.
pub fn carried_build(origin_build: &str) -> &str {
    origin_build
}

/// CoderHelm's latest finished review of the pull request was written by
/// another reviewer build (a carry counts as the build it rests on).
/// `records` is newest first.
pub fn latest_other_build(records: &[ReviewRecord]) -> bool {
    records
        .iter()
        .find(|r| r.is_review() && !r.failed())
        .is_some_and(|r| other_build(&r.reviewer_build))
}

/// CoderHelm's standing verdict on the pull request holds the merge and
/// another reviewer build wrote it: the record, so the sweep reviews the
/// head again. `records` is newest first. An approval from another build is
/// left standing: it holds nothing, and a push reviews it again before any
/// carry.
pub fn stale_hold(records: &[ReviewRecord]) -> Option<&ReviewRecord> {
    let latest = records.iter().find(|r| r.is_review() && !r.failed())?;
    (latest.verdict != "APPROVE" && other_build(&latest.reviewer_build)).then_some(latest)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(verdict: &str, posted_as: &str, build: &str) -> ReviewRecord {
        ReviewRecord {
            verdict: verdict.into(),
            posted_as: posted_as.into(),
            head_sha: "0a1b2c3d".into(),
            created_at: "2026-03-02T10:00:00Z".into(),
            reviewer_build: build.into(),
            ..Default::default()
        }
    }

    #[test]
    fn a_record_without_a_stamp_is_another_build() {
        assert_eq!(REVIEWER_BUILD.len(), 16);
        assert!(other_build(""));
        assert!(other_build("0123456789abcdef"));
        assert!(!other_build(REVIEWER_BUILD));
        assert_eq!(carried_build(""), "");
    }

    #[test]
    fn only_a_held_merge_from_another_build_is_swept() {
        assert!(stale_hold(&[rec("REQUEST_CHANGES", "REQUEST_CHANGES", "")]).is_some());
        // A carried request is a comment recorded as a request for changes.
        assert!(stale_hold(&[rec("REQUEST_CHANGES", "COMMENT", "")]).is_some());
        assert!(stale_hold(&[rec("REQUEST_CHANGES", "REQUEST_CHANGES", REVIEWER_BUILD)]).is_none());
        assert!(stale_hold(&[rec("APPROVE", "APPROVE", "")]).is_none());
        // An answered question isn't a verdict: the review under it decides.
        let q = rec("QUESTION", "COMMENT", "");
        assert!(stale_hold(&[q.clone(), rec("APPROVE", "APPROVE", "")]).is_none());
        assert!(stale_hold(&[q, rec("REQUEST_CHANGES", "REQUEST_CHANGES", "")]).is_some());
        assert!(stale_hold(&[]).is_none());
    }
}
