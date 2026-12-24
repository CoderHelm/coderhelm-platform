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
//! it, and the sweep leaves it alone. An edit of the description alone never
//! starts a review (`review_gate`); the next push or ask reads it.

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
                    matches!(start(trigger, HEAD, &records), Start::ReturnExisting { .. }),
                    "{trigger} on a reviewed commit ({verdict}, build {build:?}) is not paid for"
                );
            }
            // A person's ask is.
            assert_eq!(start("rerequest", HEAD, &records), Start::Review);
            assert_eq!(start("reply", HEAD, &records), Start::Review);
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
        assert_eq!(again(&records, None, HEAD, now, true), None);
    }
    // A review that really didn't finish still is.
    let mut failed = standing("REQUEST_CHANGES", "");
    failed.body = format!("{} (x)", crate::passes::review_sweep::LEGACY_FAILED_PREFIX);
    failed.created_at = "2026-12-06T10:00:00Z".into();
    assert!(again(&[failed], None, HEAD, now, true).is_some());
}

#[test]
fn an_edit_of_the_description_never_starts_a_review() {
    use crate::passes::review_gate::{decide, Admission, Job, Skip};
    // Twenty edits of one commit: none is reviewed.
    for _edit in 0..20 {
        let job = Job {
            trigger: common::review_description::TRIGGER,
            head: HEAD,
            ..Default::default()
        };
        assert_eq!(decide(&job), Some(Admission::Skip(Skip::DescriptionOnly)));
    }
    // The gateway queues nothing for an edit, and a changed description no
    // longer turns a push into a description review.
    let hook = include_str!("../../../../gateway/src/routes/github_webhook.rs");
    assert!(hook.contains("a description edit is not a review trigger"));
    let src = include_str!("../review_pr.rs");
    assert!(!src.contains("common::review_description::MAX_PER_HEAD"));
    let records = vec![standing("REQUEST_CHANGES", "")];
    assert!(matches!(
        start("ready_for_review", HEAD, &records),
        Start::ReturnExisting { .. }
    ));
}
