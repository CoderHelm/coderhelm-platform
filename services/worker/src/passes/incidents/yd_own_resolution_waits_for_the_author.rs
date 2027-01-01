//! yd. A person's labelled pull request went into conflict after its base
//! moved. The auto-merge gate merged the base into the branch itself and
//! resolved the conflict in one file, then CoderHelm approved the new
//! head. The repository's branch rules don't let an approval cover changes
//! the approver pushed (`require_extra_approval_for_unattributed_changes`)
//! and need the latest push approved by someone else
//! (`require_last_push_approval`): GitHub kept the review required and the
//! merge blocked, and the gate waited quietly. Nothing said why.
//!
//! Guarantee: on a person's pull request under those rules CoderHelm only
//! brings the base in when the merge is clean; a conflict is the author's,
//! said with the files and the rule, and nothing is pushed. A merge GitHub
//! reports blocked with green checks and CoderHelm's approval in is said
//! as blocked, with the reason CoderHelm can derive.

use super::fixture::fn_src;
use crate::passes::await_merge::{
    base_how, base_merge_line, blocked_facts, decide_gate, Action, BaseHow, BaseMerge, GateView,
    Mark, ReviewRules,
};
use crate::passes::review_actions::approval_state;
use common::merge_gate::STATE_WAITING_APPROVAL;
use common::own_push::{blocked, push_rules, Blocked, PushRules};
use serde_json::{json, Value};

const HEAD: &str = "ddd44444c0ffee00000000000000000000000000";

fn src() -> &'static str {
    include_str!("../await_merge.rs")
}

/// The branch's rules: one approval, approvals don't cover the approver's
/// own changes, the latest push approved by someone else, and no rule that
/// the branch be current.
fn rulesets() -> Value {
    json!([
        {"type": "non_fast_forward", "parameters": null},
        {"type": "pull_request", "parameters": {
            "required_approving_review_count": 1,
            "dismiss_stale_reviews_on_push": true,
            "require_extra_approval_for_unattributed_changes": true,
            "require_last_push_approval": true}},
        {"type": "required_status_checks", "parameters": {
            "strict_required_status_checks_policy": false,
            "required_status_checks": [{"context": "build"}]}}
    ])
}

fn person_pr() -> Value {
    json!({
        "user": {"login": "pat", "type": "User"},
        "mergeable": false,
        "mergeable_state": "dirty",
        "head": {"ref": "fix-schedule", "repo": {"full_name": "acme/web"}},
        "base": {"ref": "main", "repo": {"full_name": "acme/web"}}
    })
}

/// The gate's view once CoderHelm approved the head and CI is green.
fn view() -> GateView {
    GateView {
        draft: false,
        by_app: false,
        require_human: false,
        bot_verdict: Some("APPROVE".into()),
        bot_holding: vec![],
        approvals: approval_state(
            &json!([{"user": {"login": "coderhelm[bot]"}, "state": "APPROVED", "commit_id": HEAD}]),
            HEAD,
        ),
        want_labels: vec![],
        present_labels: vec![],
        labels_added_at: None,
        taken_off: vec![],
        preview_ran: vec![],
        ci: Some(Default::default()),
        now: 1_000,
        head: HEAD.into(),
        base: "main".into(),
        review_decision: Some("REVIEW_REQUIRED".into()),
        earlier_approval_holds: false,
        rules: ReviewRules::default(),
        requested: vec![],
        base_merge_at_head: true,
        blocked: None,
    }
}

#[test]
fn a_persons_conflict_under_own_push_rules_is_the_authors_and_nothing_is_pushed() {
    let rules = push_rules(Some(&rulesets()), None);
    assert!(rules.unattributed && rules.last_push);
    // A person's pull request: a clean merge only.
    let how = base_how(&person_pr(), false, Some(&rules));
    assert_eq!(
        how,
        BaseHow::CleanOnly {
            author: "pat".into(),
            rules
        }
    );
    // CoderHelm's own, a bot's, or a branch without those rules: it keeps
    // the branch current and resolves as before.
    assert_eq!(base_how(&person_pr(), true, Some(&rules)), BaseHow::Resolve);
    let bot = json!({"user": {"login": "dependabot[bot]", "type": "Bot"}});
    assert_eq!(base_how(&bot, false, Some(&rules)), BaseHow::Resolve);
    assert_eq!(
        base_how(&person_pr(), false, Some(&PushRules::default())),
        BaseHow::Resolve
    );
    // The gate decides it before the merge, and only the clean merge runs
    // on the person's branch; the resolution stays for the rest.
    let keep = fn_src(src(), "async fn keep_current(");
    let at = |needle: &str| keep.find(needle).unwrap_or_else(|| panic!("{needle}"));
    assert!(at("read_base_how(") < at("bring_base_in("));
    let bring = fn_src(src(), "async fn bring_base_in(");
    let clean = bring.find("pr::merge_base_clean(").expect("clean merge");
    let resolve = bring.find("pr::resolve_conflicts(").expect("resolution");
    assert!(bring.contains("BaseHow::CleanOnly"));
    assert!(clean < resolve);
    assert!(bring[clean..resolve].contains("return Ok(BaseMerge::AuthorMerges"));
    // Said once, with the files, the rule and who acts; reported like any
    // conflict it can't settle (the conflict state, the status comment,
    // the team's channel).
    let (mark, line) = base_merge_line(
        "main",
        &BaseMerge::AuthorMerges {
            files: vec!["src/schedule.ts".into()],
            author: "pat".into(),
            rules,
        },
    );
    assert_eq!(mark, Mark::Blocked);
    assert!(line.starts_with("Merge conflict with `main` in `src/schedule.ts`."));
    assert!(line.contains("Nothing was pushed: @pat merges `main` into the branch"));
    assert!(line.contains("approvals don't cover changes the approver pushed"));
    assert!(keep.contains("BaseMerge::AuthorMerges { .. } =>"));
}

#[test]
fn a_blocked_merge_with_green_checks_says_why_never_waits_quietly() {
    let rules = push_rules(Some(&rulesets()), None);
    // CoderHelm's base merge is the head, CoderHelm approved it, and GitHub
    // still requires a review.
    let v = view();
    let why = blocked(&rules, &blocked_facts(&v, v.base_merge_at_head, 1));
    assert_eq!(why, Blocked::OwnChanges);
    let mut v = view();
    v.blocked = Some(why.clone());
    let d = decide_gate(&v);
    assert_eq!(d.action, Action::WaitForPeople);
    assert_eq!(d.state, STATE_WAITING_APPROVAL);
    let (mark, line) = d.lines.last().unwrap();
    assert_eq!(*mark, Mark::Blocked);
    assert!(
        line.starts_with("GitHub reports the merge BLOCKED"),
        "{line}"
    );
    assert!(line.contains("CoderHelm's approval doesn't count"));
    // The run page's detail is the first line not done: this one.
    assert_eq!(
        d.lines.iter().find(|(m, _)| *m != Mark::Done).unwrap().1,
        *line
    );
    // Not read yet: the needs line, never "blocked" without a reason.
    let d = decide_gate(&view());
    assert_eq!(d.lines.last().unwrap().0, Mark::Waiting);
    // The person pushed the head: the approval still needed.
    let mut theirs = view();
    theirs.base_merge_at_head = false;
    assert_eq!(
        blocked(&rules, &blocked_facts(&theirs, false, 1)),
        Blocked::Approvals { needed: 1 }
    );
    // The gate reads the reason when GitHub reports it blocked, and the
    // merge's own refusal says it too.
    let eval = fn_src(src(), "async fn evaluate(");
    assert!(eval.contains("Some(\"blocked\")") && eval.contains("blocked_reason("));
    assert!(eval.contains("view.blocked.is_some()"));
    assert!(fn_src(src(), "async fn merge(").contains("declined_blocked_line("));
}

#[test]
fn the_run_page_names_the_reason_the_watcher_derived() {
    let mut f = common::merge_standing::Facts {
        head: HEAD.into(),
        reviewer_on: true,
        own_verdict: Some(("APPROVE".into(), HEAD.into())),
        auto_merge: true,
        blocked_by_rules: true,
        blocked_why: Some(Blocked::OwnChanges),
        ..Default::default()
    };
    let s = common::pr_needs::run_standing("acme/web", &f);
    assert_eq!(s.code, "repo_requires_person_review");
    assert!(s.text.contains("BLOCKED"), "{}", s.text);
    assert!(s.text.contains("ddd4444"), "{}", s.text);
    assert!(s.needs_person);
    f.blocked_why = Some(Blocked::Approvals { needed: 2 });
    let s = common::pr_needs::run_standing("acme/web", &f);
    assert!(s.text.contains("2 approvals of ddd4444"), "{}", s.text);
    assert_eq!(s.approvals, 2);
    // The watcher reads the reason whenever GitHub reports it blocked.
    let watch = include_str!("../pr_watch.rs");
    let standing = fn_src(watch, "async fn standing(");
    assert!(standing.contains("blocked_reason("));
    assert!(standing.contains("blocked_why,"));
    // A later look that reuses the stored standing keeps the reason.
    assert!(standing.contains("kept_blocked_why("));
    let stored = common::merge_standing::Standing::from_json(&s.to_json()).unwrap();
    f.blocked_why = common::merge_standing::kept_blocked_why(Some(&stored), true);
    assert_eq!(common::pr_needs::run_standing("acme/web", &f).text, s.text);
}
