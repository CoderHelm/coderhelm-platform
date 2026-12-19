//! xh. A many-commit pull request whose re-reviews read only the newest
//! commit.
//!
//! After a push, the reviewer read the diff from the commit it had reviewed
//! before, not the pull request's merge-base diff. Its "PR Overview" listed
//! every changed file (that table comes from the whole compare) but its
//! sentence and its "Changes" bullets described only the newest commit, its
//! one blocking finding sat on a line that commit added, and an approval
//! after a push rested on the commits since the last approval alone ("the
//! rest of the PR was reviewed and approved").
//!
//! Guarantee: every review reads the whole pull request: its base...head
//! diff, every file, every commit (`review_scope`). What changed since the
//! previous review is a highlight in the prompt
//! (`review_scope::since_last_review_section`), never the scope; the commits
//! the overview describes are all of them (`review_scope::commits_section`).
//! Earlier findings still true at the head keep holding, whatever commit
//! added their code, and the ones the code now fixes are settled and
//! resolved (`review_pr::settled_prior_threads`, `closed_threads`). A part of
//! a review read in parts whose files are byte for byte the ones an earlier
//! reading saw is taken from that reading, without the earlier findings'
//! status (`review_parts::Checkpoint::reuse_unchanged`): the cost comes down,
//! the scope does not.
//!
//! A push after a request for changes may be reviewed incrementally
//! (`review_scope::incremental_scope`): the files that moved and every file
//! an open finding sits on, each as its whole change, so an earlier finding
//! on a file no later commit touched is still read and still holds. Such a
//! review never approves: a would-be approval reviews the whole pull
//! request in full first (`review_scope::widen_to_full`).
//!
//! The replay: an invented bookstore's gift-wrap pull request in three
//! commits. Commit 1 adds the wrap fee and subtracts it from the total (the
//! bug). Commit 2 prints the receipt without the wrap line. CoderHelm reviews
//! commit 2 and raises both. Commit 3 fixes the receipt and relabels the
//! shelf, and touches nothing of commit 1.

use serde_json::{json, Value};

use crate::clients::github::BotReviewThread;
use crate::passes::review_agent::{self, PriorStatus};
use crate::passes::review_one_verdict::State;
use crate::passes::review_scope::{self, SinceLastReview, TRIGGER_PUSH};
use crate::passes::review_sweep::ReviewRecord;

const WRAP: &str = "src/checkout/gift_wrap.rs";
const RECEIPT: &str = "src/checkout/receipt.rs";
const SHELF: &str = "src/shelf/labels.rs";

const C1: &str = "1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a";
const C2: &str = "2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b";
const C3: &str = "3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c";
const C4: &str = "4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d";

/// Commit 1's line, unchanged by every later commit: the bug.
const WRAP_BUG: &str = "+    order.total_cents - wrap_fee_cents(order.items)";
const WRAP_PATCH: &str = "@@ -0,0 +1,14 @@\n+pub fn wrap_fee_cents(items: u32) -> u64 {\n+    u64::from(items) * 250\n+}\n+\n+pub fn total_with_wrap(order: &Order) -> u64 {\n+    order.total_cents - wrap_fee_cents(order.items)\n+}";
const RECEIPT_AT_C2: &str =
    "@@ -6,2 +6,3 @@\n fn lines(order: &Order) -> Vec<String> {\n+    // gift wrap is printed later\n     items(order)";
const RECEIPT_AT_C3: &str = "@@ -6,2 +6,4 @@\n fn lines(order: &Order) -> Vec<String> {\n+    let mut out = items(order);\n+    out.push(wrap_line(order));\n+    out";
const SHELF_AT_C3: &str =
    "@@ -3,1 +3,1 @@\n-const LABEL: &str = \"Gifts\";\n+const LABEL: &str = \"Gift ideas\";";
const SHELF_AT_C4: &str =
    "@@ -3,1 +3,1 @@\n-const LABEL: &str = \"Gifts\";\n+const LABEL: &str = \"Gift picks\";";

fn file(name: &str, status: &str, blob: &str, patch: &str) -> Value {
    json!({"filename": name, "status": status, "sha": blob, "additions": patch.matches("\n+").count(), "deletions": patch.matches("\n-").count(), "patch": patch})
}

fn commit(sha: &str, message: &str) -> Value {
    json!({"sha": sha, "commit": {"message": message}})
}

/// The pull request's merge-base compare at each of its heads.
fn compare_at(head: &str) -> Value {
    let wrap = file(WRAP, "added", "b1", WRAP_PATCH);
    let commits = [
        commit(C1, "Add the gift wrap fee to checkout"),
        commit(C2, "Print gift wrap on the receipt"),
        commit(C3, "Fix the receipt's wrap line and relabel the gift shelf"),
        commit(C4, "Rename the gift shelf label"),
    ];
    match head {
        C2 => json!({"status": "ahead", "commits": commits[..2], "files": [
            wrap, file(RECEIPT, "modified", "r2", RECEIPT_AT_C2)]}),
        C3 => json!({"status": "ahead", "commits": commits[..3], "files": [
            wrap, file(RECEIPT, "modified", "r3", RECEIPT_AT_C3),
            file(SHELF, "modified", "s3", SHELF_AT_C3)]}),
        _ => json!({"status": "ahead", "commits": commits, "files": [
            wrap, file(RECEIPT, "modified", "r3", RECEIPT_AT_C3),
            file(SHELF, "modified", "s4", SHELF_AT_C4)]}),
    }
}

fn record(verdict: &str, head: &str) -> ReviewRecord {
    ReviewRecord {
        verdict: verdict.into(),
        posted_as: verdict.into(),
        head_sha: head.into(),
        created_at: "2026-11-30T15:00:00Z".into(),
        reviewer_build: crate::passes::review_build::REVIEWER_BUILD.into(),
        ..Default::default()
    }
}

fn thread(id: &str, path: &str, line: u64, body: &str) -> BotReviewThread {
    BotReviewThread {
        id: id.into(),
        root_id: 1,
        path: path.into(),
        line,
        outdated: false,
        body: body.into(),
        replies: vec![],
        resolved: false,
        resolved_by_person: false,
    }
}

/// The two findings CoderHelm's review of commit 2 raised.
fn threads() -> Vec<BotReviewThread> {
    vec![
        thread(
            "t-wrap",
            WRAP,
            6,
            "**Gift wrap lowers the order total** (bug)\nThe fee is subtracted, so a wrapped order is charged less.",
        ),
        thread(
            "t-receipt",
            RECEIPT,
            7,
            "**The receipt never prints the wrap line** (bug)\nA wrapped order's receipt omits its fee.",
        ),
    ]
}

/// What run_once gives the model on a push: the whole pull request, with
/// what moved since the previous review named as a highlight.
fn what_the_review_reads(
    records: &[ReviewRecord],
    head: &str,
) -> (String, Vec<String>, String, String) {
    let compare = compare_at(head);
    let reviewed = review_scope::approved_base(TRIGGER_PUSH, false, records, head)
        .map(|r| (r, true))
        .or_else(|| {
            review_scope::reviewed_base(TRIGGER_PUSH, false, false, records, head)
                .map(|r| (r, false))
        });
    let since = reviewed.map(|(r, approved)| SinceLastReview {
        moved: review_scope::own_files_moved(&compare_at(&r), &compare),
        reviewed: r,
        approved,
        only_base: false,
    });
    let diff = review_agent::format_diff(&compare, 40_000);
    let parts: Vec<String> = common::review_parts::Changed::from_compare(&compare)
        .into_iter()
        .map(|c| c.path)
        .collect();
    (
        diff,
        parts,
        review_scope::since_last_review_section(since.as_ref()),
        review_scope::commits_section(&compare),
    )
}

#[test]
fn the_review_after_commit_3_still_blocks_on_commit_1s_bug() {
    let records = [record("REQUEST_CHANGES", C2)];
    let (diff, parts, since, _) = what_the_review_reads(&records, C3);
    // The whole pull request: commit 1's file and its buggy line are read.
    assert!(diff.contains(&format!("### {WRAP}")), "{diff}");
    assert!(diff.contains(WRAP_BUG), "{diff}");
    assert_eq!(parts, vec![WRAP, RECEIPT, SHELF]);
    // What moved since commit 2 is named, commit 1's file is not, and the
    // highlight says the pass is whole.
    assert!(since.contains("## Since the last review"));
    assert!(since.contains(&format!("`{RECEIPT}`")) && since.contains(&format!("`{SHELF}`")));
    assert!(!since.contains(WRAP), "{since}");
    assert!(since.contains(review_scope::WHOLE_PR_PASS));
    // An incremental re-review would read commit 1's file too: its finding
    // is open. Here that is every file, so the review is a full one.
    let since_c2 = SinceLastReview {
        reviewed: C2.into(),
        approved: false,
        moved: vec![RECEIPT.into(), SHELF.into()],
        only_base: false,
    };
    let finding_paths: Vec<String> = threads().iter().map(|t| t.path.clone()).collect();
    assert_eq!(
        review_scope::incremental_scope(
            TRIGGER_PUSH,
            false,
            false,
            Some(&since_c2),
            &finding_paths,
            &parts
        ),
        None
    );
    let only_shelf = SinceLastReview {
        moved: vec![SHELF.into()],
        ..since_c2
    };
    let scope = review_scope::incremental_scope(
        TRIGGER_PUSH,
        false,
        false,
        Some(&only_shelf),
        &[WRAP.to_string()],
        &parts,
    )
    .expect("incremental");
    assert!(
        scope.contains(&WRAP.to_string()),
        "an open finding's file is always read"
    );

    // The model checks each earlier finding at this head: the wrap bug is
    // still there, the receipt is fixed.
    let threads = threads();
    let prior: Vec<&BotReviewThread> = threads.iter().collect();
    let statuses = vec![
        PriorStatus {
            index: 0,
            status: "open".into(),
        },
        PriorStatus {
            index: 1,
            status: "fixed".into(),
        },
    ];
    let fixed = crate::passes::review_pr::settled_prior_threads(&prior, &statuses);
    let still_holding = prior
        .iter()
        .filter(|t| !fixed.iter().any(|f| f.id == t.id))
        .filter(|t| review_agent::thread_holds_merge(&t.body))
        .count();
    assert_eq!(still_holding, 1);
    // No finding from this review at all, and still: changes requested, on
    // commit 1's bug.
    assert_eq!(
        review_agent::decide_verdict(&[], still_holding, &[], false),
        "REQUEST_CHANGES"
    );
    let changed: Vec<String> = parts.clone();
    let closed = crate::passes::review_pr::closed_threads(&threads, &fixed, &statuses, &changed);
    let wrap_key = crate::passes::review_one_verdict::Key::of_line(
        &crate::passes::own_review::thread_line(WRAP, 6, &threads[0].body),
    );
    assert!(
        !closed.iter().any(|(k, _)| k.same(&wrap_key)),
        "commit 1's finding is never closed for not being in the newest commit"
    );
}

#[test]
fn the_overview_describes_every_commit() {
    let records = [record("REQUEST_CHANGES", C2)];
    let (_, _, _, commits) = what_the_review_reads(&records, C3);
    let first = commits.find("Add the gift wrap fee to checkout").unwrap();
    let second = commits.find("Print gift wrap on the receipt").unwrap();
    let third = commits.find("relabel the gift shelf").unwrap();
    assert!(first < second && second < third, "{commits}");
    // The model is asked for the whole pull request's overview.
    let prompt = include_str!("../review_agent.rs");
    assert!(prompt.contains("what the whole PR does, all its commits together"));
    assert!(prompt.contains("never only its newest commit"));
    // And a review read in parts merges every part's overview.
    let a = json!({"verdict": "REQUEST_CHANGES", "overview": {"summary": "Adds gift wrap to checkout and the receipt.",
        "changes": ["Charge a gift wrap fee"], "files": [{"path": WRAP, "description": "The fee"}]}});
    let b = json!({"verdict": "APPROVE", "overview": {"summary": "",
        "changes": ["Relabel the gift shelf"], "files": [{"path": SHELF, "description": "The label"}]}});
    let merged = review_agent::review_from_answers(&[&a, &b]).unwrap();
    let overview = common::review_overview::build(
        &merged.overview,
        &common::review_overview::changed_files(&compare_at(C3)),
    );
    assert_eq!(
        overview.summary,
        "Adds gift wrap to checkout and the receipt."
    );
    assert_eq!(overview.files_total, 3);
    assert!(overview.changes.iter().any(|c| c.contains("fee")));
    assert!(overview.changes.iter().any(|c| c.contains("shelf")));
}

#[test]
fn a_prior_finding_commit_3_fixed_is_resolved() {
    let threads = threads();
    let prior: Vec<&BotReviewThread> = threads.iter().collect();
    let statuses = vec![PriorStatus {
        index: 1,
        status: "fixed".into(),
    }];
    let fixed = crate::passes::review_pr::settled_prior_threads(&prior, &statuses);
    assert_eq!(fixed.len(), 1);
    assert_eq!(fixed[0].id, "t-receipt");
    let changed = vec![WRAP.to_string(), RECEIPT.to_string(), SHELF.to_string()];
    let closed = crate::passes::review_pr::closed_threads(&threads, &fixed, &statuses, &changed);
    assert_eq!(closed.len(), 1);
    assert_eq!(closed[0].1, State::Settled);
    // The settled threads are the ones resolved on the pull request.
    let src = include_str!("../review_pr.rs");
    assert!(src.contains("settled_prior_threads(&prior_threads, &output.prior)"));
}

#[test]
fn an_approval_after_a_tiny_final_commit_reflects_the_whole_pr() {
    // CoderHelm approved commit 3; commit 4 changes one character of code.
    let records = [record("APPROVE", C3)];
    let since_c3 = json!({"status": "ahead", "files": [file(SHELF, "modified", "s4",
        "@@ -3,1 +3,1 @@\n-const LABEL: &str = \"Gift ideas\";\n+const LABEL: &str = \"Gift picks\";")]});
    assert!(
        review_scope::touches_code(&since_c3),
        "a code change is reviewed"
    );
    let (diff, parts, since, commits) = what_the_review_reads(&records, C4);
    // The review reads all of it, not the one-line commit.
    assert!(diff.contains(WRAP_BUG) && diff.contains(&format!("### {RECEIPT}")));
    assert_eq!(parts.len(), 3);
    assert!(since.contains("approved it") && since.contains(&format!("`{SHELF}`")));
    assert!(since.contains("never approve on the strength of the newest commits alone"));
    assert!(commits.contains("Add the gift wrap fee to checkout"));
    // The note that once scoped it to the newest commits is gone.
    let src = include_str!("../review_pr.rs");
    assert!(!src.contains("rest of the PR was reviewed and approved"));
    assert!(!src.contains("review_agent::format_diff(&own, 40_000)"));
    assert!(src.contains("diff_compare: &compare,"));
    assert!(src.contains("common::review_parts::Changed::from_compare(&scoped_compare)"));
    // An incremental re-review never approves alone.
    assert!(src.contains("super::review_scope::widen_to_full(incremental.is_some(), verdict)"));
    // A comment-only final commit is no review: the full review's approval
    // is carried as it stands.
    let comment_only = json!({"status": "ahead", "files": [file(SHELF, "modified", "s5",
        "@@ -2,1 +2,1 @@\n-// gift shelf\n+// The gift shelf")]});
    assert!(!review_scope::touches_code(&comment_only));
}

#[tokio::test]
async fn unchanged_parts_are_reused_and_one_part_is_always_read_fresh() {
    use common::review_parts::{file_contents, plan, Changed, Checkpoint, MemoryAnswers};
    // A pull request large enough to be read in parts.
    let compare = |shelf_blob: &str| {
        let mut files: Vec<Value> = (0..30)
            .map(|i| {
                file(
                    &format!("src/catalog/c{i:02}.rs"),
                    "modified",
                    &format!("c{i}"),
                    "@@ -1,1 +1,30 @@\n+x\n+x\n+x\n+x\n+x\n+x\n+x\n+x\n+x\n+x",
                )
            })
            .collect();
        files.push(file(SHELF, "modified", shelf_blob, SHELF_AT_C3));
        json!({"files": files})
    };
    let store = MemoryAnswers::default();
    let basis = "build\nAdd gift wrap\n";
    let at_c3 = compare("s3");
    let files = Changed::from_compare(&at_c3);
    let mut first = Checkpoint::new(C3, plan(&files));
    assert!(first.total() > 1);
    assert_eq!(
        first
            .reuse_unchanged(&store, &file_contents(&at_c3), basis)
            .await,
        0
    );
    for i in 0..first.total() {
        first.finish(
            i,
            vec![json!({"findings": [], "prior": [{"index": 0, "status": "open"}]})],
        );
        first.keep(i, &store).await.unwrap();
    }
    // Commit 4 changes the shelf file only.
    let at_c4 = compare("s4");
    let mut second = Checkpoint::new(C4, plan(&Changed::from_compare(&at_c4)));
    let reused = second
        .reuse_unchanged(&store, &file_contents(&at_c4), basis)
        .await;
    assert_eq!(reused, second.total() - 1);
    let shelf_part = second
        .parts
        .iter()
        .find(|p| p.files.iter().any(|f| f == SHELF))
        .unwrap();
    assert!(!shelf_part.done() && !shelf_part.reused);
    // A reused reading never brings an earlier finding's status.
    assert!(second.answers().iter().all(|a| a.get("prior").is_none()));
    // Nothing changed at all: one part is still read fresh at the head.
    let mut same = Checkpoint::new(C4, plan(&Changed::from_compare(&at_c3)));
    let n = same
        .reuse_unchanged(&store, &file_contents(&at_c3), basis)
        .await;
    assert_eq!(n, same.total() - 1);
    // Another reviewer build reads everything again.
    let mut rebuilt = Checkpoint::new(C4, plan(&Changed::from_compare(&at_c3)));
    assert_eq!(
        rebuilt
            .reuse_unchanged(&store, &file_contents(&at_c3), "another build")
            .await,
        0
    );
}
