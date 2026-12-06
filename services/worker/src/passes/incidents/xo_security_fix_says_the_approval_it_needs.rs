//! xo. CoderHelm opened a security fix pull request on a repository whose
//! default branch requires one approving review, from someone other than
//! the last pusher. CoderHelm opened the pull request and pushed every
//! commit on it, so its own approving review could not count. GitHub held
//! the merge as blocked, and nothing said so: the pull request, the run page
//! and the security finding all read as waiting on CoderHelm. The same
//! happened to an earlier fix for the same repository, which a person
//! replaced with a pull request of their own.
//!
//! Why: the security pass followed only the pull request's state and CI. It
//! never read the base branch's rules, so a pull request that only a
//! person's approval could merge looked the same as one about to merge.
//!
//! Guarantee: while a security fix pull request CoderHelm opened is open,
//! the security pass reads its base branch's rules (rulesets and classic
//! protection) once. When they require approving reviews and no person has
//! approved the head, it says exactly what is needed, once on the pull
//! request ("Needs 1 approval from a person (repo rule).", marked so it is
//! never posted twice) and once on each of its findings ("Needs 1 approval
//! from a person (repo rule) on #N."). CoderHelm's own review never counts
//! as a person's approval. A pull request it adopted is not read, and
//! nothing is posted in a dry run.

use super::fixture::fn_src;
use crate::passes::review_actions::approval_state;
use common::merge_standing::approvals_required;
use common::security_fixes::{approval_ask, approval_unread, PrRef, APPROVAL_ASK_MARKER};
use serde_json::json;

const HEAD: &str = "4e1d0c9a7b3f2e8d6c5b4a39281706f5e4d3c2b1";

/// The default branch's rules, in the shape `GET .../rules/branches/main`
/// returns: one approving review, from someone other than the last pusher.
fn rules() -> serde_json::Value {
    json!([
        {"type": "deletion", "ruleset_id": 4101},
        {"type": "pull_request", "ruleset_id": 4101, "parameters": {
            "required_approving_review_count": 1,
            "require_last_push_approval": true,
            "dismiss_stale_reviews_on_push": true,
            "require_code_owner_review": false,
            "required_review_thread_resolution": false
        }},
        {"type": "required_status_checks", "ruleset_id": 4101}
    ])
}

/// The fix pull request as the finding holds it once it opened.
fn opened() -> PrRef {
    PrRef {
        number: 27,
        url: "https://github.com/northwind/storefront/pull/27".into(),
        ci: Some("passing".into()),
        state: "open".into(),
        ..Default::default()
    }
}

#[test]
fn the_rule_coderhelm_cannot_satisfy_is_said_on_the_pull_request_and_the_finding() {
    let pr = opened();
    // The rules are read for the open pull request CoderHelm opened.
    assert!(approval_unread(&pr));
    // Classic protection unreadable (no administration access): the
    // ruleset alone says one approval.
    let required = approvals_required(Some(&rules()), None);
    assert_eq!(required, 1);

    // CoderHelm's own approving review of the head is not a person's.
    let reviews = json!([
        {"user": {"login": "coderhelm[bot]"}, "state": "APPROVED", "commit_id": HEAD}
    ]);
    let person = approval_state(&reviews, HEAD).human_key_at_head();
    assert!(!person, "CoderHelm's review counted as a person's");

    let ask = approval_ask(pr.number, "main", required, person).expect("the ask");
    assert_eq!(
        ask.line,
        "Needs 1 approval from a person (repo rule) on #27."
    );
    assert!(ask.comment.starts_with(APPROVAL_ASK_MARKER));
    assert!(ask
        .comment
        .contains("Needs 1 approval from a person (repo rule)."));
    assert!(ask.comment.contains("`main` require 1 approving review"));
    assert!(ask.comment.contains("its own review can't count"));

    // Said once: the recorded count is never read or said again.
    let mut after = pr.clone();
    after.person_approvals = Some(ask.approvals);
    assert!(!approval_unread(&after));
}

#[test]
fn nothing_is_asked_when_a_person_approved_or_no_rule_holds_it() {
    let reviews = json!([
        {"user": {"login": "coderhelm[bot]"}, "state": "APPROVED", "commit_id": HEAD},
        {"user": {"login": "dana-reviewer"}, "state": "APPROVED", "commit_id": HEAD}
    ]);
    let person = approval_state(&reviews, HEAD).human_key_at_head();
    assert!(person);
    assert_eq!(approval_ask(27, "main", 1, person), None);

    let open_rules = json!([{"type": "deletion", "ruleset_id": 4101}]);
    let required = approvals_required(Some(&open_rules), None);
    assert_eq!(required, 0);
    assert_eq!(approval_ask(27, "main", required, false), None);

    // A pull request CoderHelm adopted (a Dependabot one) is its author's.
    let adopted = PrRef {
        adopted: true,
        ..opened()
    };
    assert!(!approval_unread(&adopted));
}

#[test]
fn the_security_pass_reads_the_rules_and_says_it_once() {
    let src = include_str!("../security_fixes.rs");
    let track = fn_src(src, "async fn track_prs(");
    assert!(track.contains("sec::approval_unread(&p) && cx.cfg.acts()"));
    assert!(track.contains("read_approval_rule(cx, &f.repo, p.number)"));
    assert!(track.contains("add_event(cx.state, cx.team_id, &f.id, &a.line"));
    assert!(track.contains("p.person_approvals = Some(required)"));

    let read = fn_src(src, "async fn read_approval_rule(");
    assert!(read.contains("branch_rules(o, n, &base)"));
    assert!(read.contains("branch_protection(o, n, &base)"));
    assert!(read.contains("approvals_required("));
    assert!(read.contains("human_key_at_head()"));
    // Posted once: an earlier comment with the marker is never repeated.
    assert!(read.contains("list_issue_comments(o, n, number)"));
    assert!(read.contains("sec::APPROVAL_ASK_MARKER"));
    assert!(read.contains("Say::note(\"security-approval\", &a.comment)"));
    assert!(read.contains("conversation::github(&cx.gh, o, n, number, say)"));
}
