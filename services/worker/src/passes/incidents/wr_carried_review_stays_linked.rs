//! wr. A pull request approved with notes after a full review: two inline
//! suggestions on one file. A person merged the base branch in, twice.
//! Each push was answered with a carried approval on the new head: "Approved
//! with notes on `<new>`: the PR's own change is unchanged since `<old>`;
//! ... The review of `<full>` below holds for this commit: what it checked,
//! its notes and its findings ... 2 notes below are for a look." The person
//! found no notes. The full review it pointed to had been rewritten to
//! "Outdated: see CoderHelm's latest review", and its two inline comments
//! were hidden. "Below" was wrong too: GitHub lists reviews oldest first, so
//! the review a carry rests on sits above it.
//!
//! Cause: the carries of that time named two commits, the carry before them
//! ([`rs::CARRIES_MARK`]) and the full review whose content they copied
//! ([`rs::CARRIED_REVIEW_MARK`]), and the rules read the first. The second
//! carry therefore rested on the first carry: superseding rewrote and hid
//! the full review, hid its comments and resolved its threads (a carry
//! raises no finding, so every thread read as settled), and the tidy cut
//! whatever was left. Nothing listed the notes in the carry itself.
//!
//! Guarantees: a carry names the commit of the full review it rests on, and
//! any carry is followed to it through carries of carries. While a carry
//! in sight points at a review, that review is never rewritten, cut or
//! hidden, its comments are never hidden and its threads never resolved,
//! by a new review or by the tidy. A carry judges no finding, so posting
//! one hides and resolves no thread at all. The carry lists the open notes
//! and findings it carries, one line each with `file:line` linked to the
//! inline comment, and links the full review directly, never "below". A
//! full review an earlier pass took out of sight is brought back when the
//! next carry rests on it: its body restored from the stored record, it
//! and its comments shown again. A real review that follows still settles
//! what it no longer raises.

use super::super::conversation::{reviews_of, threads_of};
use super::super::review_pr::{carried_approval_body, carry_origin, CarriedApproval};
use super::super::review_sweep::ReviewRecord;
use common::review_supersede::{self as rs, PrState, CARRIED_REVIEW_MARK, CARRIES_MARK};
use serde_json::{json, Value};

/// The full review's commit, then the two heads that only merged the base.
const A: &str = "a1a1a1a0c1f2e3d4a5b6c7d8e9f0a1b2c3d4e5f6";
const B: &str = "b2b2b2b0b1c2d3e4f5a6b7c8d9e0f1a2b3c4d5e6";
const C: &str = "c3c3c3c4d5e60718293a4b5c6d7e8f90123456ab";
/// A later head whose own change moved: reviewed in full.
const D: &str = "d4d4d4d5e60718293a4b5c6d7e8f90123456789a";

const FILE: &str = "apps/web/src/booking/slots.ts";

/// The full review of `A` as posted, without the rating footer.
const FULL: &str = "✅ **Approved with notes**: nothing blocks the merge; 2 notes below are \
                    for a look.\n\n_Why approved: nothing blocks (no required rule broken, no \
                    failing check); 2 suggestions._\n\n<details>\n<summary>Details: PR Overview \
                    · Verification</summary>\n\n## PR Overview\n| File | What |\n\n#### \
                    Verification\n- unit tests passed\n\n</details>";

fn bot(id: u64, state: &str, commit: &str, body: &str) -> Value {
    json!({"id": id, "node_id": format!("PRR_{id}"), "state": state, "body": body,
           "commit_id": commit, "user": {"login": "coderhelm[bot]", "type": "Bot"}})
}

fn record(head: &str, posted: &str) -> ReviewRecord {
    ReviewRecord {
        verdict: "APPROVE".into(),
        posted_as: "APPROVE".into(),
        head_sha: head.into(),
        body: posted.into(),
        posted_body: posted.into(),
        ..Default::default()
    }
}

/// The two suggestions of review 11, as GitHub's thread read returns them
/// once the base branch merged in moved the file: outdated, with no
/// current line, the line they were written on kept.
fn threads() -> Vec<rs::Thread> {
    let t = |id: &str, line: u64, text: &str| {
        json!({"id": id, "isResolved": false, "isOutdated": true, "line": null,
               "originalLine": line, "path": FILE,
               "comments": {"nodes": [{"id": format!("{id}c"), "isMinimized": false,
                 "url": format!("https://github.com/acme/web/pull/42#discussion_r{line}"),
                 "body": text, "author": {"login": "coderhelm[bot]"},
                 "pullRequestReview": {"databaseId": 11}}]}})
    };
    threads_of(&[
        t(
            "T1",
            12,
            "🟡 Suggestion: the slot list is sorted twice.\n\nSort once after the filter.",
        ),
        t(
            "T2",
            30,
            "🟡 Suggestion: the empty-day message is not translated.",
        ),
    ])
}

/// The carry to `head` from the stored `records`, as `carry_approval` posts
/// it: resting on the full review found on GitHub, its notes listed.
fn carry(records: &[ReviewRecord], reviewed: &str, head: &str, reviews: &[rs::Review]) -> String {
    let origin = carry_origin(records, reviewed).expect("the full review to rest on");
    let full = rs::full_review_of(reviews, &origin.sha).expect("the full review on GitHub");
    let notes = rs::carried_notes(&threads(), full.id);
    let url = rs::review_url("acme", "web", 42, full.id);
    carried_approval_body(
        &CarriedApproval {
            approved: reviewed,
            only_base_merged: true,
            base_branch: "main",
            origin: &origin,
            full_review_url: &url,
            notes: &notes,
        },
        head,
    )
}

fn open_at(head: &str) -> rs::PrNow {
    rs::PrNow {
        owner: "acme".into(),
        repo: "web".into(),
        number: 42,
        head: head.into(),
        state: PrState::Open,
        changed_paths: Some(vec![FILE.into()]),
        ..Default::default()
    }
}

/// Nothing of review 11 is touched: body, review, comments, threads.
fn untouched(p: &rs::Plan) {
    assert!(
        !p.edit.contains(&11) && !p.hide.contains(&"PRR_11".into()),
        "{p:?}"
    );
    assert!(p.minimize.is_empty() && p.resolve.is_empty(), "{p:?}");
}

fn untouched_by_tidy(t: &rs::Tidy) {
    assert!(!t.collapse.iter().any(|(id, _)| *id == 11), "{t:?}");
    assert!(!t.hide.contains(&"PRR_11".into()), "{t:?}");
    assert!(t.minimize.is_empty() && t.resolve.is_empty(), "{t:?}");
}

/// The reported shape replayed: a full review with two inline notes, two
/// merges of the base, a carry on each. Every pass leaves the full review
/// and its notes in sight, and the latest carry links the review and each
/// note.
#[test]
fn two_merges_keep_the_notes_in_sight_and_linked() {
    let mut records = vec![record(A, FULL)];
    let mut list = vec![bot(11, "APPROVED", A, FULL)];
    // The first merge of the base: carried to B.
    let on_b = carry(&records, A, B, &reviews_of(&Value::Array(list.clone())));
    list.push(bot(12, "APPROVED", B, &on_b));
    let reviews = reviews_of(&Value::Array(list.clone()));
    untouched(&rs::plan(&reviews, &threads(), 12, &[]));
    untouched_by_tidy(&rs::tidy(&reviews, &threads(), &open_at(B)));
    // The second: carried to C, resting on the same full review.
    records.insert(0, record(B, &on_b));
    let on_c = carry(&records, B, C, &reviews);
    list.push(bot(13, "APPROVED", C, &on_c));
    let reviews = reviews_of(&Value::Array(list));
    let p = rs::plan(&reviews, &threads(), 13, &[]);
    untouched(&p);
    assert_eq!(p.edit, vec![12], "the carry before is superseded");
    assert_eq!(p.hide, vec!["PRR_12"]);
    untouched_by_tidy(&rs::tidy(&reviews, &threads(), &open_at(C)));
    assert_eq!(rs::kept_for_carry(&reviews), vec![11]);
    // The latest carry links the full review and lists both notes.
    assert_eq!(rs::carried_from(&on_c).as_deref(), Some(A));
    assert!(
        on_c.contains(
            "CoderHelm's [full review of `a1a1a1a`](https://github.com/acme/web/pull/42#pullrequestreview-11) holds for this commit"
        ),
        "{on_c}"
    );
    assert!(
        on_c.contains(
            "Its open notes and findings (2):\n\
             - [`apps/web/src/booking/slots.ts:12`](https://github.com/acme/web/pull/42#discussion_r12) 🟡 Suggestion: the slot list is sorted twice.\n\
             - [`apps/web/src/booking/slots.ts:30`](https://github.com/acme/web/pull/42#discussion_r30) 🟡 Suggestion: the empty-day message is not translated."
        ),
        "{on_c}"
    );
    assert!(!on_c.contains("below"), "{on_c}");
    // The review style pass keeps both links: a review or an inline comment
    // is not the pull request itself.
    let place = common::conversation::Place::github("acme", "web", 42);
    let posted = common::comment_style::tidy(&on_c, &place);
    assert!(posted.contains("#pullrequestreview-11)"), "{posted}");
    assert!(posted.contains("#discussion_r30)"), "{posted}");
}

/// The carries of that time, read again: one naming the carry before it in
/// its first mark and the full review in its second rests on the full
/// review. Posting the second no longer rewrites, hides or resolves
/// anything of it.
#[test]
fn an_older_carry_rests_on_the_review_it_copied() {
    let old = |carried: &str, head: &str| {
        format!(
            "{CARRIES_MARK}{carried} -->\n✅ **Approved with notes** on `{}`: the PR's own change \
             is unchanged since `{}`. The review of `a1a1a1a` below holds for this commit: \
             what it checked, its notes and its findings.\n\n{CARRIED_REVIEW_MARK}{A} -->\n{FULL}",
            &head[..7],
            &carried[..7]
        )
    };
    assert_eq!(rs::carried_from(&old(B, C)).as_deref(), Some(A));
    let reviews = reviews_of(&json!([
        bot(11, "APPROVED", A, FULL),
        bot(12, "APPROVED", B, &old(A, B)),
        bot(13, "APPROVED", C, &old(B, C)),
    ]));
    untouched(&rs::plan(&reviews, &threads(), 13, &[]));
    untouched_by_tidy(&rs::tidy(&reviews, &threads(), &open_at(C)));
    // The one-line carries before those are followed through the carry
    // they name to the full review too.
    let one_line = |approved: &str| {
        format!(
            "✅ **Approved**: the new commits only bring in the base branch; the PR's own \
             change is the same as the approved `{}`.",
            &approved[..7]
        )
    };
    let reviews = reviews_of(&json!([
        bot(11, "APPROVED", A, FULL),
        bot(12, "APPROVED", B, &one_line(A)),
        bot(13, "APPROVED", C, &one_line(B)),
    ]));
    assert_eq!(rs::kept_for_carry(&reviews), vec![11]);
    untouched(&rs::plan(&reviews, &threads(), 13, &[]));
}

/// A full review an earlier pass took out of sight is brought back when a
/// carry rests on it: body restored from the stored record, the review and
/// its comments shown again. Its notes are still listed by the carry.
#[test]
fn a_review_taken_out_of_sight_is_brought_back() {
    let on_b = carry(
        &[record(A, FULL)],
        A,
        B,
        &reviews_of(&json!([bot(11, "APPROVED", A, FULL)])),
    );
    let mut reviews = reviews_of(&json!([
        bot(11, "APPROVED", A, rs::OUTDATED_BODY),
        bot(12, "APPROVED", B, &on_b),
    ]));
    reviews[0].minimized = true;
    let hidden: Vec<rs::Thread> = threads()
        .into_iter()
        .map(|mut t| {
            t.comments[0].minimized = true;
            t
        })
        .collect();
    let full = rs::full_review_of(&reviews, A).expect("the full review, rewritten");
    assert_eq!(full.id, 11);
    let fix = rs::repair(full, &hidden);
    assert_eq!(fix.restore, Some(11));
    assert_eq!(fix.unhide, vec!["PRR_11", "T1c", "T2c"]);
    // The stored record holds what to restore.
    let origin = carry_origin(&[record(A, FULL)], A).unwrap();
    assert_eq!(origin.posted, FULL);
    assert_eq!(rs::carried_notes(&hidden, 11).len(), 2);
    // A review in full needs nothing.
    let fine = reviews_of(&json!([bot(11, "APPROVED", A, FULL)]));
    assert_eq!(rs::repair(&fine[0], &threads()), rs::Repair::default());
    let src = include_str!("../review_pr.rs");
    let view = &src[src.find("async fn carried_review_view(").unwrap()..];
    let view = &view[..view.find("\n}\n").unwrap()];
    for step in [
        "rs::repair(full, &threads)",
        "super::conversation::bring_back_review(",
        "rs::carried_notes(&threads, full.id)",
    ] {
        assert!(view.contains(step), "{step}");
    }
    let layer = include_str!("../conversation.rs");
    let back = &layer[layer.find("pub async fn bring_back_review(").unwrap()..];
    let back = &back[..back.find("\n}\n").unwrap()];
    assert!(back.contains("update_review_body(owner, repo, number, id, body)"));
    assert!(back.contains("hide_own_comment(node, false)") && !back.contains('?'));
    let post = &src[src.find("async fn carry_approval(").unwrap()..];
    assert!(post.contains("carried_review_view(state, github, msg, carry.origin).await"));
}

/// A real review that follows still settles what it no longer raises: the
/// finding it raises again is replaced by its own comment, the other is
/// resolved, and the full review and the carries are superseded. Inline
/// comments are hidden only that way, never because a review is newer.
#[test]
fn a_real_review_after_the_carries_settles_as_before() {
    let mut records = vec![record(A, FULL)];
    let base = reviews_of(&json!([bot(11, "APPROVED", A, FULL)]));
    let on_b = carry(&records, A, B, &base);
    records.insert(0, record(B, &on_b));
    let reviews = reviews_of(&json!([
        bot(11, "APPROVED", A, FULL),
        bot(12, "APPROVED", B, &on_b),
        bot(14, "APPROVED", D, "✅ **Approved**: reads well."),
    ]));
    let raised = vec![rs::finding_key(
        FILE,
        "🟡 Suggestion: the slot list is sorted twice.",
    )];
    let p = rs::plan(&reviews, &threads(), 14, &raised);
    assert_eq!(p.edit, vec![11, 12]);
    assert_eq!(p.minimize, vec!["T1c", "T2c"]);
    assert_eq!(p.resolve, vec!["T2"]);
    // Between reviews the tidy hides a comment only once its code changed
    // or its finding settled, never because a newer review exists: the
    // note whose line is still in the diff stays, the one whose lines left
    // it is resolved and hidden.
    let after = reviews_of(&json!([
        bot(11, "APPROVED", A, rs::OUTDATED_BODY),
        bot(12, "APPROVED", B, rs::OUTDATED_BODY),
        bot(14, "APPROVED", D, "✅ **Approved**: reads well."),
    ]));
    let mut now = threads();
    now[0].outdated = false;
    now[0].line_gone = false;
    let t = rs::tidy(&after, &now, &open_at(D));
    assert_eq!(t.resolve, vec![("T2".to_string(), rs::Settled::LinesGone)]);
    assert_eq!(t.minimize, vec!["T2c"]);
}
