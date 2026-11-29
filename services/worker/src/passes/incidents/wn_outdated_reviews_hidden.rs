//! wn. A pull request approved by CoderHelm had the base branch merged into
//! it several times. Each push that only merged the base in was answered
//! with a new approval on the new head that copied the full review into its
//! body, and each new review rewrote the one before it to "Outdated: see
//! CoderHelm's latest review" without hiding it. The pull request showed a
//! column of approvals reading only "Outdated", one between each "Merge main
//! into" commit, all in full view, and a person asked whether CoderHelm
//! could hide its old reviews.
//!
//! Guarantees: an earlier review of CoderHelm's that a new one supersedes is
//! rewritten and also hidden as outdated (its node id, the way its comments
//! are hidden), only CoderHelm's own, and a failure to hide is logged without
//! holding the new review. One rewritten earlier but still in sight is hidden
//! too as CoderHelm passes the pull request (a new review, or the tidy on a
//! push, checks finishing or the sweep). A push that leaves the PR's own diff
//! against its base as CoderHelm last reviewed it (the diff is compared, not
//! the commit messages) gets no review and no model call: the verdict is
//! carried to the new head in one short review naming the full review it
//! rests on, which stays in sight, and the carry before it is hidden. An
//! approval carried that way is an approval of the exact head, so the
//! auto-merge gate is armed on it; a request for changes is carried as a
//! comment recorded as a request for changes, so the formal request keeps
//! holding the merge and nothing is approved that wasn't. Any change to the
//! PR's own diff gets a review as before.

use super::super::conversation::{mark_minimized, reviews_of};
use super::super::review_pr::{carried_approval_body, carry_origin, CarriedApproval};
use super::super::review_scope::same_own_change;
use super::super::review_sweep::ReviewRecord;
use common::review_supersede::{self as rs, PrState, OUTDATED_BODY};
use serde_json::{json, Value};

/// The full review's commit, then two heads that only merged the base in.
const A: &str = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678";
const B: &str = "b2c3d4e5f60718293a4b5c6d7e8f901234567891";
const C: &str = "c3d4e5f60718293a4b5c6d7e8f9012345678912";

const FULL: &str = "✅ **Approved**: nothing blocks the merge.\n\n<details>\n<summary>Details: \
                    PR Overview · Verification</summary>\n\n## PR Overview\n| File | What |\n\n\
                    #### Verification\n- unit tests passed\n\n</details>";

fn bot(id: u64, state: &str, commit: &str, body: &str) -> Value {
    json!({"id": id, "node_id": format!("PRR_{id}"), "state": state, "body": body,
           "commit_id": commit, "user": {"login": "coderhelm[bot]", "type": "Bot"}})
}

/// The PR's own change: one file, its patch at the given line.
fn own_change(line: u32, added: &str) -> Value {
    json!({"status": "ahead", "files": [{
        "filename": "etl/export.py",
        "status": "modified",
        "patch": format!("@@ -{line},2 +{line},2 @@\n def batch_size():\n-    return 1\n+    return {added}"),
    }]})
}

fn record(head: &str, verdict: &str, posted: &str) -> ReviewRecord {
    ReviewRecord {
        verdict: verdict.into(),
        posted_as: verdict.into(),
        head_sha: head.into(),
        body: posted.into(),
        posted_body: posted.into(),
        ..Default::default()
    }
}

fn carry_to(records: &[ReviewRecord], reviewed: &str, head: &str) -> String {
    let origin = carry_origin(records, reviewed).expect("a full review to rest on");
    carried_approval_body(
        &CarriedApproval {
            approved: reviewed,
            only_base_merged: true,
            base_branch: "main",
            origin: &origin,
            full_review_url: "",
            notes: &[],
        },
        head,
    )
}

/// The reported pull request: four approvals already rewritten to
/// "Outdated" and in sight, then a new review. Every one is hidden, the
/// one already hidden is not asked again, and a person's review is never
/// touched.
#[test]
fn superseded_reviews_are_hidden_not_only_rewritten() {
    let mut list = vec![];
    for id in 1..=4 {
        list.push(bot(id, "APPROVED", A, OUTDATED_BODY));
    }
    list.push(
        json!({"id": 5, "node_id": "PRR_5", "state": "APPROVED", "body": "LGTM",
                     "commit_id": A, "user": {"login": "reviewer-a", "type": "User"}}),
    );
    list.push(bot(6, "APPROVED", A, FULL));
    let mut reviews = reviews_of(&Value::Array(list));
    mark_minimized(
        &mut reviews,
        &[
            json!({"databaseId": 4, "isMinimized": true}),
            json!({"databaseId": 6, "isMinimized": false}),
        ],
    );
    let p = rs::plan(&reviews, &[], 6, &[]);
    assert_eq!(p.hide, vec!["PRR_1", "PRR_2", "PRR_3"]);
    assert!(p.edit.is_empty(), "already rewritten: {p:?}");
    // Between reviews the tidy hides what is still in sight the same way.
    let now = rs::PrNow {
        head: A.into(),
        state: PrState::Open,
        ..Default::default()
    };
    assert_eq!(
        rs::tidy(&reviews, &[], &now).hide,
        vec!["PRR_1", "PRR_2", "PRR_3"]
    );
    // Hiding is carried out after the rewrite, and its failure only logs.
    let src = include_str!("../conversation.rs");
    let supersede = &src[src.find("pub async fn supersede_reviews(").unwrap()..];
    let rewrite = supersede.find("update_review_body").unwrap();
    let hide = supersede
        .find("hide_own_reviews(gh, number, &p.hide)")
        .unwrap();
    assert!(rewrite < hide);
    let hide_fn = &src[src.find("pub async fn hide_own_reviews(").unwrap()..];
    let hide_fn = &hide_fn[..hide_fn.find("\n}\n").unwrap()];
    assert!(hide_fn.contains("Skipped hiding an earlier review") && !hide_fn.contains('?'));
}

/// Two merges of the base branch: the PR's own diff is the one reviewed
/// (only its line numbers moved), so each head gets one short approval
/// resting on the full review of `A`. The second carry hides the first and
/// keeps the full review in sight.
#[test]
fn a_merge_from_base_carries_the_verdict_and_hides_the_carry_before() {
    assert!(same_own_change(&own_change(10, "2"), &own_change(24, "2")));
    let mut records = vec![record(A, "APPROVE", FULL)];
    let on_b = carry_to(&records, A, B);
    assert!(on_b.lines().count() <= 2, "{on_b}");
    assert!(
        !on_b.contains("PR Overview"),
        "the review is not copied in: {on_b}"
    );
    records.insert(0, record(B, "APPROVE", &on_b));
    let on_c = carry_to(&records, B, C);
    assert_eq!(rs::carried_from(&on_c).as_deref(), Some(A));
    assert!(on_c.contains("unchanged since `b2c3d4e`"), "{on_c}");
    let reviews = reviews_of(&json!([
        bot(1, "APPROVED", A, FULL),
        bot(2, "APPROVED", B, &on_b),
        bot(3, "APPROVED", C, &on_c),
    ]));
    let p = rs::plan(&reviews, &[], 3, &[]);
    assert_eq!(p.edit, vec![2]);
    assert_eq!(p.hide, vec!["PRR_2"]);
    let now = rs::PrNow {
        head: C.into(),
        state: PrState::Open,
        ..Default::default()
    };
    // The full review the carry rests on is never cut while it stands.
    let t = rs::tidy(&reviews, &[], &now);
    assert!(!t.collapse.iter().any(|(id, _)| *id == 1), "{t:?}");
    assert!(t.hide.is_empty(), "{t:?}");
}

/// The carry runs with no model call: both carry paths return before the
/// first model work of the review, and an approval carried arms the gate on
/// the new head.
#[test]
fn the_carry_makes_no_model_call() {
    let src = include_str!("../review_pr.rs");
    let model = src
        .find("super::review_lessons::settle_before_review(state, &provider")
        .expect("the first model work");
    for path in [
        "carry_origin(&records, &approved).filter(CarryOrigin::approves)",
        "let carried = carry_origin(&records, &reviewed)",
    ] {
        let at = src.find(path).expect(path);
        assert!(at < model, "{path}");
        let rest = &src[at..model];
        let rest = &rest[..rest.find("return Ok(Outcome::Skipped").expect(path)];
        assert!(rest.contains("carry_approval("), "{path}");
    }
    let approved = &src[src.find("review skipped, approval carried").unwrap()..model];
    let approved = &approved[..approved.find("let reason =").unwrap()];
    assert!(approved.contains("run_on_approve("));
}

/// A request for changes carried to a new head stays one: posted as a
/// comment recorded as a request for changes, never as an approval, and
/// the formal request it rests on is neither dismissed nor hidden.
#[test]
fn a_request_for_changes_carries_as_one() {
    let asked = "❌ **Changes requested**: the retry never ends when the list is empty.";
    let records = vec![record(A, "REQUEST_CHANGES", asked)];
    let origin = carry_origin(&records, A).unwrap();
    assert!(!origin.approves());
    let body = carry_to(&records, A, B);
    assert!(
        body.contains("❌ **Changes requested** on `b2c3d4e`"),
        "{body}"
    );
    assert!(!body.contains("Approved"), "{body}");
    let reviews = reviews_of(&json!([
        bot(1, "CHANGES_REQUESTED", A, asked),
        bot(2, "COMMENTED", B, &body),
    ]));
    let p = rs::plan(&reviews, &[], 2, &[]);
    assert!(
        p.dismiss.is_empty() && p.hide.is_empty() && p.edit.is_empty(),
        "{p:?}"
    );
    let src = include_str!("../review_pr.rs");
    let post = &src[src.find("async fn carry_approval(").unwrap()..];
    assert!(post.contains("let event = if carry.origin.approves() {\n        event\n    } else {\n        \"COMMENT\"\n    };"));
    assert!(post.contains("&carry.origin.verdict,"));
}

/// Any change to the PR's own diff is reviewed: no carry.
#[test]
fn a_change_to_the_prs_own_diff_is_reviewed() {
    assert!(!same_own_change(&own_change(10, "2"), &own_change(10, "3")));
    let src = include_str!("../review_pr.rs");
    assert!(src.contains(
        "let nothing_new =\n                    (ahead && !super::review_scope::touches_code(&since)) || own_change_unchanged;"
    ));
    assert!(src.contains("if own_change_unchanged && unconfirmed_in_body.is_empty() {\n            let carried = carry_origin(&records, &reviewed)"));
}
