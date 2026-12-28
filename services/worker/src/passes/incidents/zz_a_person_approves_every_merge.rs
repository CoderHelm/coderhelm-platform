//! zz. A ticket run finished on acme/mobile. Its pull request was green, and
//! CoderHelm's own review approved it. The branch had no review rule on
//! GitHub, so CoderHelm took its own approval as enough and merged. No person
//! had looked at the change, though the repo's setting asked for one.
//!
//! Guarantee: a pull request CoderHelm or another app opened merges only
//! after a person approved it, whatever the settings and the branch's rules
//! say. The merge call and the merge queue read the approval again
//! themselves, so no other path to a merge gets past it.
//! `replay_local::a_whole_run_on_a_machine_uses_no_model_and_no_sandbox_in_the_cloud`
//! plays the whole way.

use crate::passes::await_merge::needs_person;
use crate::passes::review_actions::{approval_state, by_app};
use serde_json::json;

const HEAD: &str = "a7e5c0de11c0ffee00000000000000000000beef";

#[test]
fn no_setting_and_no_missing_rule_lets_an_apps_pull_request_through() {
    for setting in [false, true] {
        for decision in [None, Some("APPROVED"), Some("REVIEW_REQUIRED")] {
            assert!(needs_person(setting, true, decision, true));
        }
    }
}

#[test]
fn only_a_person_gives_the_approval() {
    let review = |login: &str, kind: &str, commit: &str| json!([{"user": {"login": login, "type": kind}, "state": "APPROVED", "commit_id": commit}]);
    for (login, kind) in [
        ("coderhelm[bot]", "Bot"),
        ("lint-helper[bot]", "Bot"),
        ("lint-helper", "Bot"),
        ("lint-helper[bot]", ""),
    ] {
        let a = approval_state(&review(login, kind, HEAD), HEAD);
        assert!(!a.human_key_at_head(), "{login} {kind}");
        assert!(a.approved_by.is_empty(), "{login} {kind}");
        assert!(by_app(&json!({"login": login, "type": kind})));
    }
    assert!(approval_state(&review("dana", "User", HEAD), HEAD).human_key_at_head());
    assert!(!approval_state(&review("dana", "User", "0ld"), HEAD).human_key_at_head());
    assert!(!by_app(&json!({"login": "dana", "type": "User"})));
}

#[test]
fn an_apps_objection_still_holds() {
    let a = approval_state(
        &json!([
            {"user": {"login": "scan[bot]", "type": "Bot"}, "state": "CHANGES_REQUESTED", "commit_id": HEAD},
            {"user": {"login": "dana", "type": "User"}, "state": "APPROVED", "commit_id": HEAD},
        ]),
        HEAD,
    );
    assert!(!a.human_key_at_head());
}

/// The two calls that can merge both ask first.
#[test]
fn the_merge_call_and_the_queue_read_the_approval_themselves() {
    let client = include_str!("../../clients/github.rs");
    let body = |name: &str| {
        let b = client.split(name).nth(1).unwrap();
        &b[..b.find("\n    }\n").unwrap()]
    };
    let merge = body("pub async fn merge_pull_request(");
    assert!(
        merge
            .find("lacks_person(self, owner, repo, &pr, sha)")
            .unwrap()
            < merge.find("self.http.put(").unwrap()
    );
    let queue = body("pub async fn enqueue_pull_request(");
    assert!(
        queue
            .find("lacks_person(self, owner, repo, &pr, sha)")
            .unwrap()
            < queue.find("enqueuePullRequest(").unwrap()
    );
}
