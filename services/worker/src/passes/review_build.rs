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
//! A verdict another build wrote is never carried to a new head. It still
//! stands for the commit it was written for: a deploy never starts a paid
//! review of a reviewed commit (`review_policy::start` returns the verdict,
//! the review sweep leaves it alone); a person's re-review ask reviews the
//! commit with the current reviewer.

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_record_without_a_stamp_is_another_build() {
        assert_eq!(REVIEWER_BUILD.len(), 16);
        assert!(other_build(""));
        assert!(other_build("0123456789abcdef"));
        assert!(!other_build(REVIEWER_BUILD));
        assert_eq!(carried_build(""), "");
    }
}
