//! zj. About two thirds of the review spend on one install over nine days was
//! review of commits that had already been reviewed. A new reviewer build sent
//! every standing request for changes back to the reviewer (the sweep, a few
//! per team per tick, once per build) and let a push, a label or a handoff
//! review the same commit again; a person who reworded one description over
//! and over started dozens of reviews of one commit.
//!
//! Guarantee: a commit CoderHelm reviewed is reviewed again only because a
//! person asked (the re-request button, a reply) or because the review didn't
//! finish. A reviewer change never starts a paid review of a reviewed commit:
//! an automatic trigger returns the standing verdict whichever build wrote
//! it, and the sweep leaves it alone. A commit gets at most
//! `review_description::MAX_PER_HEAD` description reviews.

use std::collections::HashSet;

use chrono::{DateTime, Utc};

use crate::passes::review_policy::{start, Start};
use crate::passes::review_sweep::{again, ReviewRecord};

const HEAD: &str = "9fceb02d0ae598e95dc970b74767f19372d61af8";

fn standing(verdict: &str, build: &str) -> ReviewRecord {
    ReviewRecord {
        verdict: verdict.into(),
        posted_as: verdict.into(),
        head_sha: HEAD.into(),
        created_at: "2026-12-05T10:00:00Z".into(),
        reviewer_build: build.into(),
        ..Default::default()
    }
}

#[test]
fn a_reviewer_change_starts_no_review_of_a_reviewed_commit() {
    // A verdict another build wrote ("" is one from before builds were
    // stamped, "0123456789abcdef" another stamp).
    for build in ["", "0123456789abcdef"] {
        for verdict in ["REQUEST_CHANGES", "APPROVE"] {
            let records = vec![standing(verdict, build)];
            for trigger in [
                "synchronize",
                "labeled",
                "handoff",
                "opened",
                "ready_for_review",
            ] {
                assert!(
                    matches!(
                        start(trigger, HEAD, "", &records),
                        Start::ReturnExisting { .. }
                    ),
                    "{trigger} on a reviewed commit ({verdict}, build {build:?}) is not paid for"
                );
            }
            // A person's ask is.
            assert_eq!(start("rerequest", HEAD, "", &records), Start::Review);
            assert_eq!(start("reply", HEAD, "", &records), Start::Review);
        }
    }
}

#[test]
fn the_sweep_never_sends_a_reviewed_commit_back_after_a_deploy() {
    let now: DateTime<Utc> = "2026-12-06T12:00:00Z".parse().unwrap();
    // Weeks of weekend ticks: the standing request for changes of another
    // build is never "stuck".
    let records = vec![standing("REQUEST_CHANGES", "0123456789abcdef")];
    for _tick in 0..200 {
        assert_eq!(again(&records, None, HEAD, now), None);
    }
    // A review that really didn't finish still is.
    let mut failed = standing("REQUEST_CHANGES", "");
    failed.body = format!("{} (x)", crate::passes::review_sweep::LEGACY_FAILED_PREFIX);
    failed.created_at = "2026-12-06T10:00:00Z".into();
    assert!(again(&[failed], None, HEAD, now).is_some());
}

#[test]
fn a_commit_gets_only_so_many_description_reviews() {
    use common::review_description::{cap_sk, MAX_PER_HEAD};
    // The worker takes the commit's slots in order; the edit that finds them
    // all held is skipped. Twenty edits of one commit, three reviews.
    let mut held: HashSet<String> = HashSet::new();
    let mut reviewed = 0;
    for _edit in 0..20 {
        let slot = (1..=MAX_PER_HEAD).find(|n| held.insert(cap_sk("acme", "web", 7, HEAD, *n)));
        if slot.is_some() {
            reviewed += 1;
        }
    }
    assert_eq!(reviewed, MAX_PER_HEAD as usize);
    // A new commit has its own.
    assert!(held.insert(cap_sk("acme", "web", 7, "newhead", 1)));
    // The worker takes the slots where the description is reviewed.
    let src = include_str!("../review_pr.rs");
    assert!(src.contains("common::review_description::MAX_PER_HEAD"));
    assert!(src.contains("common::review_description::cap_sk("));
}
