//! ye. On acme/web the auto-merge gate merged the base into every approved,
//! green pull request whose base had moved, so the merged result passed CI
//! before merging. Each push restarted CI on the critical path, and while
//! the base kept moving a pull request waited again after its approval. The
//! base branch could put merges through GitHub's merge queue, which tests
//! the merged result itself, but the gate never used it.
//!
//! Guarantee: on a base branch with a merge queue, CoderHelm adds an
//! approved, green pull request to the queue at its exact head and never
//! merges the base into its branch or calls the merge endpoint there. The
//! queue's answer is the proof: merged is merged, and taken out of the queue
//! is the blocking reason, said where the gate says what holds a merge.
//! Every pull request workflow also runs on `merge_group`.

use super::fixture::fn_src;
use crate::passes::await_merge::{queue_line, Mark};
use common::merge_standing::{dequeue_words, merge_queue_on, queue_read, queue_step, QueueStep};
use serde_json::json;

const HEAD: &str = "a7e5c0de11c0ffee00000000000000000000beef";

fn gate_src() -> &'static str {
    include_str!("../await_merge.rs")
}

fn github_src() -> &'static str {
    include_str!("../../clients/github.rs")
}

#[test]
fn an_approved_green_pull_request_goes_to_the_queue_never_gets_the_base_merged_in() {
    // acme/web's main: a review rule and the merge queue.
    let rules = json!([
        {"type": "pull_request", "parameters": {"required_approving_review_count": 1}},
        {"type": "merge_queue", "parameters": {"merge_method": "SQUASH", "grouping_strategy": "ALLGREEN"}},
    ]);
    assert!(merge_queue_on(Some(&rules)));

    // The gate's merge asks the base's rules first, before the merge claim
    // and the merge call, and with the queue on hands off to the queue.
    let merge = fn_src(gate_src(), "async fn merge(");
    let at = |needle: &str| merge.find(needle).unwrap_or_else(|| panic!("{needle}"));
    assert!(at("queue_on(github, msg)") < at("merge_claim_sk("));
    assert!(at("through_queue(") < at(".merge_pull_request("));
    // The queue path adds the head to the queue and never merges the base
    // in, never resolves a conflict on the branch, never calls the merge
    // endpoint.
    let queue = fn_src(gate_src(), "async fn through_queue(");
    assert!(queue.contains(".enqueue_pull_request(owner, repo, msg.pr_number, &msg.head_sha)"));
    for never in [
        "keep_current(",
        "bring_base_in(",
        "resolve_conflicts(",
        "merge_pull_request(",
    ] {
        assert!(!queue.contains(never), "{never}");
    }
    // A branch only behind its base is never brought current on a queue.
    let eval = fn_src(gate_src(), "async fn evaluate(");
    assert!(eval.contains("!(need == BaseNeed::Behind && queue_on(github, msg).await?)"));

    // The entry is made at this exact head, behind the customer details
    // guard every merge has.
    let client = github_src();
    let enqueue = &client[client.find("pub async fn enqueue_pull_request(").unwrap()..];
    let enqueue = &enqueue[..enqueue.find("pub async fn merge_queue_state(").unwrap()];
    assert!(enqueue.contains("expectedHeadOid:$sha"));
    assert!(enqueue.find("guard_refusal(").unwrap() < enqueue.find("enqueuePullRequest").unwrap());

    // Not in the queue, never sent: added.
    let idle = queue_read(
        &json!({"merged": false, "headRefOid": HEAD, "mergeQueueEntry": null,
        "timelineItems": {"nodes": []}}),
    );
    assert_eq!(queue_step(&idle, HEAD, ""), QueueStep::Enqueue);
    // In the queue: the gate waits on GitHub and says so.
    let queued = queue_read(&json!({"merged": false, "headRefOid": HEAD,
        "mergeQueueEntry": {"state": "AWAITING_CHECKS", "position": 1}}));
    let step = queue_step(&queued, HEAD, HEAD);
    let (mark, line) = queue_line("main", &step);
    assert_eq!(mark, Mark::Waiting);
    assert!(
        line.contains("In `main`'s merge queue (position 1)"),
        "{line}"
    );
    assert!(
        line.contains("CoderHelm doesn't merge `main` into this branch"),
        "{line}"
    );
    assert!(queue.contains("(STATE_WAITING_CI, Next::Watch)"));
}

#[test]
fn the_queue_s_answer_is_the_proof() {
    // The queue merged it: merged, and what follows a merge runs once.
    let merged = queue_read(&json!({"merged": true, "headRefOid": HEAD, "mergeQueueEntry": null}));
    assert_eq!(queue_step(&merged, HEAD, HEAD), QueueStep::Merged);
    let eval = fn_src(gate_src(), "async fn evaluate(");
    assert!(eval.contains("by_coderhelm && queued && claim_queue_merged(state, msg).await"));
    assert!(eval.contains("after_merge("));

    // The merged group failed its checks: taken out at this head. That is
    // the blocking reason, in words, on the record, the run page and the
    // status comment; the gate stops until a new commit.
    let gone = queue_read(
        &json!({"merged": false, "headRefOid": HEAD, "mergeQueueEntry": null,
        "timelineItems": {"nodes": [{"reason": "CI_FAILURE", "createdAt": "t", "beforeCommit": {"oid": HEAD}}]}}),
    );
    let step = queue_step(&gone, HEAD, HEAD);
    assert_eq!(
        step,
        QueueStep::Dequeued {
            reason: "CI_FAILURE".into()
        }
    );
    let (mark, line) = queue_line("main", &step);
    assert_eq!(mark, Mark::Blocked);
    assert!(
        line.contains(
            "Taken out of `main`'s merge queue: a required check failed on the merged result"
        ),
        "{line}"
    );
    assert!(line.contains("Nothing was merged"), "{line}");
    let queue = fn_src(gate_src(), "async fn through_queue(");
    assert!(queue.contains("(STATE_DECLINED, Next::Stop)"));
    assert!(queue.contains("set_state(state, msg, gate_state, &line.1)"));
    assert!(queue.contains("publish_status("));
    assert_eq!(dequeue_words("MANUAL"), "a person took it out of the queue");

    // A new commit is a new head: it goes to the queue again.
    assert_eq!(
        queue_step(&gone, "b8f6d1ef22c0ffee00000000000000000000beef", HEAD),
        QueueStep::Enqueue
    );
}

#[test]
fn every_pull_request_check_reports_on_the_queue_s_commits() {
    // The required checks come from CI, which runs on merge_group; the
    // workflow guard fails any pull request workflow that doesn't.
    let ci = include_str!("../../../../../.github/workflows/ci.yml");
    assert!(ci.contains("\n  merge_group:\n"));
    let audit = include_str!("../../../../../.github/workflows/dependency-audit.yml");
    assert!(audit.contains("\n  merge_group:\n"));
    let guard = include_str!("../../../../../.github/scripts/check_workflows.py");
    assert!(guard.contains("def _merge_group(name, doc):"));
}
