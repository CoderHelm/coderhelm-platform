//! wk. A repository's owner asked for every pull request to be reviewed,
//! with no label needed. The reviewer only started from the repo's review
//! label (or a push to a labelled pull request, or an `@coderhelm re-review`
//! comment), so a pull request nobody labelled was never reviewed, and there
//! was no setting to change that.
//!
//! Guarantee: each repo's review config has a trigger next to its label
//! (`common::review_config::Trigger`), `label` by default so a repo set up
//! before it reviews exactly what it did. Set to `every_pr`, a pull request
//! opened, reopened, marked ready for review or pushed to is reviewed, a
//! person's or a dependency bot's, through the same path as a labelled one:
//! drafts wait for ready, one review per head, the same token limit, and the
//! label still works as a manual ask. CoderHelm's own pull requests follow
//! the label its PR maker adds, so they are never reviewed twice.

use common::review_config::{asks_review, build, view, Trigger};
use serde_json::json;

const HOOK: &str = include_str!("../../../../gateway/src/routes/github_webhook.rs");
const GATE: &str = include_str!("../await_merge.rs");

fn fn_src<'a>(src: &'a str, head: &str) -> &'a str {
    let start = src.find(head).expect(head);
    let end = src[start..].find("\n}\n").expect("fn end");
    &src[start..start + end]
}

#[test]
fn a_repo_set_to_every_pr_reviews_unlabelled_pull_requests() {
    // The setting round trips, and defaults to the label.
    let saved = build(
        "T",
        "acme/web",
        &json!({"trigger": "every_pr"}),
        None,
        "now",
        common::review_config::Who {
            by: "dana@fernway.test",
            how: common::review_config::How::Person,
            field: None,
        },
    )
    .unwrap();
    assert_eq!(view(&saved)["trigger"], "every_pr");
    assert_eq!(Trigger::of(&saved), Trigger::EveryPr);
    let old = build(
        "T",
        "acme/web",
        &json!({}),
        None,
        "now",
        common::review_config::Who {
            by: "dana@fernway.test",
            how: common::review_config::How::Person,
            field: None,
        },
    )
    .unwrap();
    assert_eq!(Trigger::of(&old), Trigger::Label);

    for action in ["opened", "reopened", "ready_for_review", "synchronize"] {
        // The old failure: no label, no review.
        assert!(!asks_review(Trigger::Label, action, false, false, false));
        // Now a person's or a bot's pull request is reviewed.
        assert!(asks_review(Trigger::EveryPr, action, false, false, false));
        // CoderHelm's own is reviewed through its label only.
        assert!(!asks_review(Trigger::EveryPr, action, false, false, true));
        assert!(asks_review(Trigger::EveryPr, action, false, true, true));
    }
    // The label stays a manual ask.
    assert!(asks_review(Trigger::EveryPr, "labeled", true, true, false));
}

#[test]
fn every_pr_reviews_go_through_the_labelled_path_s_checks() {
    let trigger = fn_src(HOOK, "async fn handle_review_trigger(");
    let at = |s: &str| trigger.find(s).unwrap_or_else(|| panic!("{s}"));
    // Asked, then the draft gate, the per-head claim, the token limit, and
    // the one way a review job is sent, in that order.
    assert!(at("pr_event_asks_review(") < at("pr[\"draft\"].as_bool()"));
    assert!(at("pr[\"draft\"].as_bool()") < at("claim_review_slot("));
    assert!(at("claim_review_slot(") < at("check_run_budget("));
    assert!(at("check_run_budget(") < at("send_review_job("));
    // The trigger is read from the repo's config.
    assert!(HOOK.contains("trigger: common::review_config::Trigger::of(&item)"));
    // A pull request every_pr opted in gets the merge gate's status comment.
    assert!(GATE.contains("|| cfg.review_every_pr"));
}
