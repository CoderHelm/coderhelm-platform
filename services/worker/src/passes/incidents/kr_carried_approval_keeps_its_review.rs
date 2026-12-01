//! kr. A pull request on a web app, approved by CoderHelm a week earlier
//! after a full review. A person merged the base branch into it. CoderHelm
//! saw the PR's own change was the one it approved and posted a new approval
//! on the new head whose whole body was one line: "Approved: the new commits
//! only bring in the base branch; the PR's own change is the same as the
//! approved `abc1234`." plus the rating footer. Posting it rewrote every
//! earlier review of CoderHelm's to "Outdated: see CoderHelm's latest
//! review", and the tidy between reviews cuts any review of an older commit
//! to one line, so the full review the approval rested on was gone from
//! sight. The pull request's only visible approval had no review in it, and
//! a person pointed out there was no review left to check.
//!
//! Guarantee: a carried approval never leaves the review it rests on out of
//! sight. Its body is short (`wn`): the verdict, why the earlier review
//! still holds for the new head ("the PR's own change is unchanged since
//! `<sha>`; the new commits only bring in `<base>`") and the commit of the
//! full review it rests on, which its mark names; a carry of a carry rests
//! on the same full review, never on the carry before it. While any carried
//! approval still in sight rests on a review (`wr`), that review is never
//! rewritten, cut to one line or hidden, nor its comments hidden or its
//! threads resolved. With no stored full review behind the approved commit,
//! the PR is reviewed in full instead of approved with nothing in sight.

use super::super::review_pr::{carried_approval_body, carry_origin, CarriedApproval};
use super::super::review_sweep::ReviewRecord;
use common::review_supersede::{self as rs, PrState};
use serde_json::json;

/// The approved commit (the full review) and the head after the person
/// merged the base branch in.
const A: &str = "abc12340c1f2e3d4a5b6c7d8e9f0a1b2c3d4e5f6";
const B: &str = "7e8f9a0b1c2d3e4f5a6b7c8d9e0f1a2b3c4d5e6f";

/// The full review of `A` as it was posted, without the rating footer.
fn full_review() -> String {
    [
        "✅ **Approved with notes**: nothing blocks the merge; 1 note below is for a look.",
        "_Why approved: nothing blocks (no required rule broken, no failing check)._",
        "<details>\n<summary>Details: PR Overview · Risk · Criteria · Verification · Tests</summary>",
        "## PR Overview\n| File | What |\n|---|---|\n| `apps/web/src/signup/form.tsx` | Validates the date of birth |",
        "#### Risk: low",
        "#### Criteria\n- Ages under 18 are refused: proven by `form.test.tsx` \"refuses a minor\"",
        "#### Verification\n- typecheck passed\n- unit tests passed",
        "#### Tests\n- the under-18 branch is covered; the leap-day branch is not",
        "#### Additional findings\n- [low] apps/web/src/signup/form.tsx:41 — The error text is not translated",
        "</details>",
    ]
    .join("\n\n")
}

fn footer() -> String {
    super::super::review_pr::rating_footer("https://app.example", "acme", "web", 42)
}

/// CoderHelm's stored records, newest first: the full review of `A`.
fn records() -> Vec<ReviewRecord> {
    vec![ReviewRecord {
        verdict: "APPROVE".into(),
        posted_as: "APPROVE".into(),
        head_sha: A.into(),
        created_at: "2030-03-05T15:00:00Z".into(),
        body: "Validates the date of birth.".into(),
        posted_body: full_review(),
        reviewer_build: crate::passes::review_build::REVIEWER_BUILD.into(),
        ..Default::default()
    }]
}

/// The carried approval posted on `B`, as `carry_approval` builds it.
fn carried_on_b() -> String {
    let origin = carry_origin(&records(), A).expect("the stored review of A");
    carried_approval_body(
        &CarriedApproval {
            approved: A,
            only_base_merged: true,
            base_branch: "main",
            origin: &origin,
            full_review_url: "",
            notes: &[],
        },
        B,
    )
}

/// GitHub's reviews: the full one on `A`, a person's, then the carried one.
fn reviews(carried: &str) -> Vec<rs::Review> {
    super::super::conversation::reviews_of(&json!([
        {"id": 11, "state": "APPROVED", "body": format!("{}{}", full_review(), footer()),
         "commit_id": A, "user": {"login": "coderhelm[bot]", "type": "Bot"}},
        {"id": 12, "state": "COMMENTED", "body": "Thanks, merging main in.", "commit_id": A,
         "user": {"login": "sam", "type": "User"}},
        {"id": 13, "state": "APPROVED", "body": format!("{carried}{}", footer()),
         "commit_id": B, "user": {"login": "coderhelm[bot]", "type": "Bot"}},
    ]))
}

/// The full review's note, an inline thread of CoderHelm's.
fn note_thread() -> rs::Thread {
    rs::Thread {
        id: "T1".into(),
        path: "apps/web/src/signup/form.tsx".into(),
        first_body: "The error text is not translated.".into(),
        comments: vec![rs::ThreadComment {
            node_id: "C1".into(),
            own: true,
            review_id: 11,
            minimized: false,
            url: String::new(),
        }],
        ..Default::default()
    }
}

fn open_pr() -> rs::PrNow {
    super::super::review_tidy::pr_now(
        "acme",
        "web",
        42,
        &json!({"state": "open", "head": {"sha": B}}),
    )
}

/// The latest review on `B` states the verdict against `B`, why the review
/// of `A` holds, and names that review's commit, which stays in sight.
#[test]
fn the_carried_approval_names_the_review_it_rests_on() {
    let body = carried_on_b();
    assert!(
        body.contains(
            "✅ **Approved with notes** on `7e8f9a0`: the PR's own change is unchanged since \
             `abc1234`; the new commits only bring in `main`. CoderHelm's full review of \
             `abc1234` holds for this commit"
        ),
        "{body}"
    );
    assert_eq!(rs::carried_from(&body).as_deref(), Some(A));
}

/// Posting the carried approval rewrites nothing it rests on: the review of
/// `A` keeps its body, its note's comment stays in sight and its thread
/// open. A person's review is never touched either.
#[test]
fn posting_the_carry_keeps_the_review_it_rests_on() {
    let r = reviews(&carried_on_b());
    let p = rs::plan(&r, &[note_thread()], 13, &[]);
    assert!(!p.edit.contains(&11), "{p:?}");
    assert!(!p.minimize.contains(&"C1".to_string()), "{p:?}");
    assert!(!p.resolve.contains(&"T1".to_string()), "{p:?}");
    assert!(!p.edit.contains(&12), "{p:?}");
}

/// The tidy between reviews (a push, checks finishing, the sweep) never cuts
/// the review the latest carried approval rests on, nor the carried
/// approval; a second run does nothing.
#[test]
fn the_tidy_never_cuts_the_review_a_carry_rests_on() {
    let r = reviews(&carried_on_b());
    let t = rs::tidy(&r, &[note_thread()], &open_pr());
    assert!(t.collapse.is_empty(), "{t:?}");
    assert!(t.minimize.is_empty(), "{t:?}");
    assert_eq!(rs::kept_for_carry(&r), vec![11]);
}

/// The approval already posted the old way (one line, no review in it) is
/// still read as resting on `A`: the review of `A` is not cut while it
/// stands.
#[test]
fn an_old_one_line_carry_still_keeps_its_review() {
    let one_line = "✅ **Approved**: the new commits only bring in the base branch; the PR's \
                    own change is the same as the approved `abc1234`.";
    let r = reviews(one_line);
    assert!(rs::tidy(&r, &[], &open_pr()).collapse.is_empty());
    assert!(rs::plan(&r, &[], 13, &[]).edit.is_empty());
}

/// Once a real review follows (the PR's own change moved), it is the live
/// one: the review of `A` and the carried approval are both cut as before.
/// A merge cuts every body.
#[test]
fn a_later_review_supersedes_both() {
    let mut r = reviews(&carried_on_b());
    r.push(rs::Review {
        id: 14,
        own: true,
        state: "APPROVED".into(),
        body: "✅ **Approved**: the new validation reads well.".into(),
        commit_id: "0a1b2c3d4e5f60718293a4b5c6d7e8f901234567".into(),
        ..Default::default()
    });
    assert_eq!(rs::plan(&r, &[], 14, &[]).edit, vec![11, 13]);
    let merged = rs::tidy(
        &reviews(&carried_on_b()),
        &[],
        &rs::PrNow {
            state: PrState::Merged,
            ..open_pr()
        },
    );
    let cut: Vec<u64> = merged.collapse.iter().map(|(id, _)| *id).collect();
    assert_eq!(cut, vec![11, 13]);
}

/// A carry of a carry (the base branch merged in again) rests on the same
/// full review, through the carried approval's own record.
#[test]
fn a_second_merge_rests_on_the_same_review() {
    let first = carried_on_b();
    let mut stored = vec![ReviewRecord {
        verdict: "APPROVE".into(),
        posted_as: "APPROVE".into(),
        head_sha: B.into(),
        body: first.clone(),
        posted_body: first,
        reviewer_build: crate::passes::review_build::REVIEWER_BUILD.into(),
        ..Default::default()
    }];
    stored.extend(records());
    let origin = carry_origin(&stored, B).expect("the full review behind the carry");
    assert_eq!(origin.sha, A);
    let again = carried_approval_body(
        &CarriedApproval {
            approved: B,
            only_base_merged: true,
            base_branch: "main",
            origin: &origin,
            full_review_url: "",
            notes: &[],
        },
        "c3d4e5f60718293a4b5c6d7e8f90123456789abc",
    );
    assert!(again.contains("unchanged since `7e8f9a0`"), "{again}");
    assert!(
        again.contains("CoderHelm's full review of `abc1234`"),
        "{again}"
    );
    assert_eq!(rs::carried_from(&again).as_deref(), Some(A));
    // Without the full review's record the carry has nothing behind it.
    assert_eq!(carry_origin(&stored[..1], B), None);
}

/// No stored review to carry, or only a one-line carry whose review isn't
/// kept: nothing to carry, and the pipeline reviews the PR in full instead.
#[test]
fn nothing_to_carry_means_a_real_review() {
    assert_eq!(carry_origin(&[], A), None);
    let one_line = ReviewRecord {
        verdict: "APPROVE".into(),
        posted_as: "APPROVE".into(),
        head_sha: A.into(),
        body: "✅ **Approved**: the new commits only bring in the base branch; the PR's own \
               change is the same as the approved `1234abc`."
            .into(),
        ..Default::default()
    };
    assert_eq!(carry_origin(&[one_line], A), None);
    // A request for changes is never carried as an approval.
    let mut asked_changes = records();
    asked_changes[0].verdict = "REQUEST_CHANGES".into();
    assert!(!carry_origin(&asked_changes, A).unwrap().approves());
    // A record older than the posted body still rests on its review.
    let mut older = records();
    older[0].posted_body = String::new();
    assert_eq!(carry_origin(&older, A).map(|o| o.sha).as_deref(), Some(A));
    // The pipeline asks for the review before carrying, and reviews in full
    // without it.
    let src = include_str!("../review_pr.rs");
    let carry = src
        .find("carry_origin(&records, &approved).filter(CarryOrigin::approves)")
        .unwrap();
    let full = src[carry..]
        .find("if nothing_new && carried.is_none() {")
        .unwrap();
    assert!(src[carry + full..]
        .starts_with("if nothing_new && carried.is_none() {\n                    warn!"));
    assert!(src.contains("let posted_body = full_body.strip_suffix(&footer)"));
}
