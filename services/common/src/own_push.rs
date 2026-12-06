//! What a branch's rules say about a push CoderHelm makes itself, and why a
//! merge stays blocked after CoderHelm approved.
//!
//! GitHub's review rules can refuse to let an approval cover changes the
//! approver pushed: `require_extra_approval_for_unattributed_changes` (a
//! conflict resolution is the merger's own change, attributed to nobody
//! else) and `require_last_push_approval` (the latest reviewable push needs
//! an approval from someone other than its pusher). A clean merge of the
//! base brings in only the base's own commits and is not such a change.
//!
//! On a person's pull request under those rules, a conflict resolution
//! CoderHelm pushed and then approved itself can never satisfy the rule:
//! GitHub keeps the review required and the merge blocked. So CoderHelm
//! only brings the base in when the merge is clean ([`base_merge`]); a
//! conflict is the author's, said with its files. And whenever GitHub
//! reports a merge blocked with the checks green and CoderHelm's approval
//! in, the reason it can derive is said ([`blocked`]), never a quiet wait.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// What the branch's rules say about pushes and reviews, from its rulesets
/// and classic protection; the strictest of them wins.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PushRules {
    /// An approval doesn't cover changes its reviewer pushed
    /// (`require_extra_approval_for_unattributed_changes`).
    pub unattributed: bool,
    /// The latest push needs an approval from someone other than its pusher
    /// (`require_last_push_approval`).
    pub last_push: bool,
}

impl PushRules {
    /// A change CoderHelm pushes itself needs someone else's approval.
    pub fn own_push_needs_another(&self) -> bool {
        self.unattributed || self.last_push
    }
}

/// The rules from `GET /repos/{o}/{r}/rules/branches/{b}` and the classic
/// protection (`GET .../branches/{b}/protection`); either may be missing.
pub fn push_rules(rulesets: Option<&Value>, protection: Option<&Value>) -> PushRules {
    let mut out = PushRules::default();
    for rule in rulesets.and_then(Value::as_array).into_iter().flatten() {
        if rule["type"].as_str() == Some("pull_request") {
            let p = &rule["parameters"];
            out.unattributed |= p["require_extra_approval_for_unattributed_changes"]
                .as_bool()
                .unwrap_or(false);
            out.last_push |= p["require_last_push_approval"].as_bool().unwrap_or(false);
        }
    }
    if let Some(p) = protection {
        out.last_push |= p["required_pull_request_reviews"]["require_last_push_approval"]
            .as_bool()
            .unwrap_or(false);
    }
    out
}

/// Whose pull request it is, for what CoderHelm may push to it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Owner {
    /// CoderHelm's own.
    CoderHelm,
    /// A bot's (Dependabot, Renovate): nobody to hand a conflict to, so it
    /// is CoderHelm's to keep current.
    Bot,
    /// A person's, by login.
    Person(String),
}

/// Whose pull request `pr` (GitHub's pull request JSON) is.
/// `coderhelm_authored`: the gate knows it as CoderHelm's own.
pub fn owner_of(pr: &Value, coderhelm_authored: bool) -> Owner {
    let login = pr["user"]["login"].as_str().unwrap_or("");
    if coderhelm_authored || login.to_ascii_lowercase().contains("coderhelm") {
        return Owner::CoderHelm;
    }
    if pr["user"]["type"].as_str() == Some("Bot") || login.ends_with("[bot]") {
        return Owner::Bot;
    }
    Owner::Person(login.to_string())
}

/// How CoderHelm may bring the base into a pull request's branch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BaseMerge {
    /// Merge it in, resolving a conflict when there is one.
    Resolve,
    /// Only a clean merge (the base's own commits). A conflict is the
    /// author's to resolve: nothing of CoderHelm's own is pushed.
    CleanOnly,
}

/// How CoderHelm may bring the base in. A person's pull request under rules
/// that don't let CoderHelm's approval cover its own changes gets a clean
/// merge only. Rules that couldn't be read (`None`) keep the maintenance;
/// the merge watcher says the reason if the merge then stays blocked.
pub fn base_merge(rules: Option<&PushRules>, owner: &Owner) -> BaseMerge {
    match (owner, rules) {
        (Owner::Person(_), Some(r)) if r.own_push_needs_another() => BaseMerge::CleanOnly,
        _ => BaseMerge::Resolve,
    }
}

/// The rule names, as the line says them.
fn rule_name(rules: &PushRules) -> &'static str {
    if rules.unattributed {
        "approvals don't cover changes the approver pushed"
    } else {
        "the latest push needs an approval from someone other than its pusher"
    }
}

fn code_list(files: &[String]) -> String {
    const SHOW: usize = 8;
    let mut out = files
        .iter()
        .take(SHOW)
        .map(|f| format!("`{f}`"))
        .collect::<Vec<_>>()
        .join(", ");
    if files.len() > SHOW {
        out.push_str(&format!(" and {} more", files.len() - SHOW));
    }
    out
}

/// The line when a person's pull request conflicts with its base under
/// those rules: what conflicts, why CoderHelm didn't resolve it, and who
/// does. One sentence group, the block first.
pub fn author_merges_line(base: &str, author: &str, files: &[String], rules: &PushRules) -> String {
    let what = if files.is_empty() {
        format!("Merge conflict with `{base}`")
    } else {
        format!("Merge conflict with `{base}` in {}", code_list(files))
    };
    let who = if author.is_empty() {
        "The author".to_string()
    } else {
        format!("@{}", author.trim_start_matches('@'))
    };
    format!(
        "{what}. This branch's rules say {}, so a conflict resolution CoderHelm pushed could \
         never be approved by CoderHelm's own review and the merge would stay blocked. Nothing \
         was pushed: {who} merges `{base}` into the branch and resolves it; the review of that \
         commit starts auto-merge again",
        rule_name(rules)
    )
}

/// Why GitHub holds a merge that has green checks and CoderHelm's approval
/// of the head (`mergeable_state` = `blocked`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "why", rename_all = "snake_case")]
pub enum Blocked {
    /// The head carries changes CoderHelm pushed itself, and the rules
    /// don't let its approval cover them.
    OwnChanges,
    /// The latest push is CoderHelm's, and the rules need it approved by
    /// someone else.
    LastPush,
    /// Approvals the rules still need, from people.
    Approvals { needed: u32 },
    /// GitHub holds it and names no rule CoderHelm can read.
    Unnamed,
}

/// What is known when GitHub reports the merge blocked.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BlockedFacts {
    /// CoderHelm's approval is on the head.
    pub coderhelm_approved_head: bool,
    /// The head commit is CoderHelm's own push (its merge of the base, or
    /// any commit it made).
    pub coderhelm_pushed_head: bool,
    /// GitHub's `reviewDecision` says reviews are still required.
    pub review_required: bool,
    /// Approvals the branch's rules require (0 when not known).
    pub approvals_required: u32,
    /// People (not CoderHelm) whose approval is on the head.
    pub people_approved_head: u32,
}

/// The reason GitHub holds the merge, the first that holds.
pub fn blocked(rules: &PushRules, f: &BlockedFacts) -> Blocked {
    if f.coderhelm_approved_head && f.coderhelm_pushed_head && f.review_required {
        if rules.unattributed {
            return Blocked::OwnChanges;
        }
        if rules.last_push {
            return Blocked::LastPush;
        }
    }
    let short = f.approvals_required.saturating_sub(f.people_approved_head);
    if short > 0 {
        return Blocked::Approvals { needed: short };
    }
    if f.review_required {
        return Blocked::Approvals { needed: 1 };
    }
    Blocked::Unnamed
}

impl Blocked {
    /// Stable code, for the run page and the gate record.
    pub fn code(&self) -> &'static str {
        match self {
            Blocked::OwnChanges => "blocked_own_changes",
            Blocked::LastPush => "blocked_last_push",
            Blocked::Approvals { .. } => "blocked_approvals",
            Blocked::Unnamed => "blocked_unnamed",
        }
    }

    /// The line: GitHub's state first, then the reason, then who acts.
    pub fn line(&self, head: &str) -> String {
        let head = head.get(..7).unwrap_or(head);
        match self {
            Blocked::OwnChanges => format!(
                "GitHub reports the merge BLOCKED: the head {head} carries changes CoderHelm \
                 pushed itself, and this branch's rules don't let an approval cover changes \
                 its reviewer pushed, so CoderHelm's approval doesn't count. An approval of \
                 {head} from a person is needed"
            ),
            Blocked::LastPush => format!(
                "GitHub reports the merge BLOCKED: the latest push ({head}) is CoderHelm's, and \
                 this branch's rules need the latest push approved by someone other than who \
                 pushed it. An approval of {head} from a person is needed"
            ),
            Blocked::Approvals { needed } => format!(
                "GitHub reports the merge BLOCKED: the branch's rules still need {} of {head} \
                 from people",
                crate::merge_standing::approvals_words(*needed)
            ),
            Blocked::Unnamed => "GitHub reports the merge BLOCKED with the checks green and \
                 CoderHelm's approval in; the branch's rules hold it without naming which"
                .to_string(),
        }
    }

    /// The approvals from people it waits on (at least 1 for every reason
    /// a person can clear).
    pub fn approvals(&self) -> u32 {
        match self {
            Blocked::OwnChanges | Blocked::LastPush => 1,
            Blocked::Approvals { needed } => (*needed).max(1),
            Blocked::Unnamed => 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const HEAD: &str = "c0ffee1234567890c0ffee1234567890c0ffee12";

    /// The rules of a branch that asks for both.
    fn strict_reviews() -> Value {
        json!([
            {"type": "deletion", "parameters": null},
            {"type": "pull_request", "parameters": {
                "required_approving_review_count": 1,
                "require_extra_approval_for_unattributed_changes": true,
                "require_last_push_approval": true,
                "dismiss_stale_reviews_on_push": true}},
            {"type": "required_status_checks", "parameters": {
                "strict_required_status_checks_policy": false,
                "required_status_checks": [{"context": "build"}]}}
        ])
    }

    fn person_pr() -> Value {
        json!({"user": {"login": "alice", "type": "User"}})
    }

    #[test]
    fn the_rules_are_read_from_rulesets_and_classic_protection() {
        let r = push_rules(Some(&strict_reviews()), None);
        assert!(r.unattributed && r.last_push);
        assert!(r.own_push_needs_another());
        let classic = json!({
            "required_pull_request_reviews": {"require_last_push_approval": true}
        });
        let r = push_rules(Some(&json!([])), Some(&classic));
        assert!(!r.unattributed && r.last_push);
        assert_eq!(push_rules(None, None), PushRules::default());
        assert!(!PushRules::default().own_push_needs_another());
    }

    #[test]
    fn whose_pull_request_it_is() {
        assert_eq!(owner_of(&person_pr(), false), Owner::Person("alice".into()));
        assert_eq!(owner_of(&person_pr(), true), Owner::CoderHelm);
        let dep = json!({"user": {"login": "dependabot[bot]", "type": "Bot"}});
        assert_eq!(owner_of(&dep, false), Owner::Bot);
        let own = json!({"user": {"login": "acme-coderhelm[bot]", "type": "Bot"}});
        assert_eq!(owner_of(&own, false), Owner::CoderHelm);
    }

    #[test]
    fn a_persons_pr_under_own_push_rules_gets_a_clean_merge_only() {
        let rules = push_rules(Some(&strict_reviews()), None);
        let alice = owner_of(&person_pr(), false);
        assert_eq!(base_merge(Some(&rules), &alice), BaseMerge::CleanOnly);
        // Either rule alone is enough.
        for r in [
            PushRules {
                unattributed: true,
                ..Default::default()
            },
            PushRules {
                last_push: true,
                ..Default::default()
            },
        ] {
            assert_eq!(base_merge(Some(&r), &alice), BaseMerge::CleanOnly);
        }
        // No such rule: CoderHelm resolves as before.
        assert_eq!(
            base_merge(Some(&PushRules::default()), &alice),
            BaseMerge::Resolve
        );
        // Its own and a bot's pull request are CoderHelm's to keep current.
        assert_eq!(
            base_merge(Some(&rules), &Owner::CoderHelm),
            BaseMerge::Resolve
        );
        assert_eq!(base_merge(Some(&rules), &Owner::Bot), BaseMerge::Resolve);
        // Unread rules keep the maintenance (the watcher names a block).
        assert_eq!(base_merge(None, &alice), BaseMerge::Resolve);
    }

    #[test]
    fn the_author_is_told_what_conflicts_and_why_nothing_was_pushed() {
        let rules = push_rules(Some(&strict_reviews()), None);
        let line = author_merges_line("main", "alice", &["src/app.ts".into()], &rules);
        assert!(
            line.starts_with("Merge conflict with `main` in `src/app.ts`."),
            "{line}"
        );
        assert!(line.contains("approvals don't cover changes the approver pushed"));
        assert!(line.contains("Nothing was pushed: @alice merges `main` into the branch"));
        let only_last = PushRules {
            last_push: true,
            ..Default::default()
        };
        let line = author_merges_line("develop", "", &[], &only_last);
        assert!(line.starts_with("Merge conflict with `develop`."), "{line}");
        assert!(line.contains("someone other than its pusher"));
        assert!(line.contains("The author merges `develop`"));
    }

    #[test]
    fn a_blocked_merge_names_the_reason_it_can_derive() {
        let rules = push_rules(Some(&strict_reviews()), None);
        let own = BlockedFacts {
            coderhelm_approved_head: true,
            coderhelm_pushed_head: true,
            review_required: true,
            approvals_required: 1,
            people_approved_head: 0,
        };
        let b = blocked(&rules, &own);
        assert_eq!(b, Blocked::OwnChanges);
        let line = b.line(HEAD);
        assert!(
            line.starts_with("GitHub reports the merge BLOCKED"),
            "{line}"
        );
        assert!(line.contains("c0ffee1") && line.contains("CoderHelm's approval doesn't count"));
        assert_eq!(b.approvals(), 1);
        // Only the last-push rule.
        let last = PushRules {
            last_push: true,
            ..Default::default()
        };
        assert_eq!(blocked(&last, &own), Blocked::LastPush);
        assert!(blocked(&last, &own).line(HEAD).contains("latest push"));
        // CoderHelm didn't push the head: the approvals still needed.
        let theirs = BlockedFacts {
            coderhelm_pushed_head: false,
            ..own.clone()
        };
        let b = blocked(&rules, &theirs);
        assert_eq!(b, Blocked::Approvals { needed: 1 });
        assert!(b.line(HEAD).contains("still need 1 approval of c0ffee1"));
        let two = BlockedFacts {
            approvals_required: 2,
            people_approved_head: 1,
            review_required: false,
            ..theirs.clone()
        };
        assert_eq!(blocked(&rules, &two), Blocked::Approvals { needed: 1 });
        // Nothing CoderHelm can read: still said, never a quiet wait.
        let b = blocked(&PushRules::default(), &BlockedFacts::default());
        assert_eq!(b, Blocked::Unnamed);
        assert!(b.line(HEAD).contains("BLOCKED"));
        for b in [
            Blocked::OwnChanges,
            Blocked::LastPush,
            Blocked::Approvals { needed: 2 },
            Blocked::Unnamed,
        ] {
            assert!(b.code().starts_with("blocked_"));
            let s = serde_json::to_string(&b).unwrap();
            assert_eq!(serde_json::from_str::<Blocked>(&s).unwrap(), b);
        }
    }
}
