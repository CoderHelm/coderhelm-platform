//! Where a finished run's pull request stands on its way to merge, in the
//! one reason that is true.
//!
//! A run page once said "Needs a person" and "merging is your team's call"
//! for every finished run with an open pull request, whatever held the
//! merge: auto-merge being off, the repository asking for a person's
//! approval, CoderHelm's own review still asking for changes, or nothing at
//! all. A person is needed only for what only a person can give, and then
//! the page says exactly which thing that is and where it is set.
//!
//! [`decide`] reads the facts in the order they hold the merge and returns
//! one [`Standing`]: its code (stable, for the dashboard and analytics), the
//! sentence shown, whether a person has to act, and the setting it comes
//! from when it comes from a setting. The worker writes it on the run
//! record ([`FIELD`]) whenever it looks at the pull request.

use serde::{Deserialize, Serialize};

use crate::person_only::PersonOnly;

/// The run record's field holding the standing, as JSON.
pub const FIELD: &str = "merge_standing";

/// What the worker knows about the pull request and the repository's rules.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Facts {
    pub merged: bool,
    pub closed: bool,
    pub draft: bool,
    /// The pull request's head commit.
    pub head: String,
    /// CoderHelm's reviewer is on for the repository.
    pub reviewer_on: bool,
    /// CoderHelm's latest review verdict and the commit it is on.
    pub own_verdict: Option<(String, String)>,
    /// A fix round or a review of the head is queued or running.
    pub working: bool,
    /// Checks failing on the head (names), and whether any still runs.
    pub failing: Vec<String>,
    pub checks_running: bool,
    /// The pull request conflicts with its base.
    pub conflict: bool,
    /// The repository's auto-merge setting, and whether it asks for a
    /// person's approval before CoderHelm merges.
    pub auto_merge: bool,
    pub require_human_approval: bool,
    /// A person approved the head.
    pub human_approved: bool,
    /// GitHub reports the merge blocked by the branch's rules although the
    /// checks are green (`mergeable_state` = `blocked`).
    pub blocked_by_rules: bool,
    /// Why, when CoderHelm could derive it (`own_push::blocked`): its own
    /// changes its approval can't cover, its last push, or approvals still
    /// needed. `None` (or `Unnamed`) says the branch's rules hold it.
    pub blocked_why: Option<crate::own_push::Blocked>,
    /// Approving reviews from people the repository's rules require on the
    /// branch ([`approvals_required`]); 0 when not known.
    pub approvals_required: u32,
    /// Repositories of the run's plan that still owe their tasks
    /// (`plan_repos`): the run builds them before anything else.
    pub plan_owed: Vec<String>,
    /// The one reason a person is needed for the run's plan: a repository
    /// CoderHelm can't write to (`plan_repos::Part::person_only`).
    pub plan_person: Option<PersonOnly>,
}

/// One standing, as shown.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Standing {
    /// Stable code: `merged`, `closed`, `reviewing`, `fixing_review`,
    /// `review_changes_requested`, `checks_running`, `checks_failing`,
    /// `conflict`, `draft`, `auto_merge_off`, `needs_person_approval`,
    /// `repo_requires_person_review`, `merging`.
    pub code: String,
    /// What is true now, one sentence.
    pub text: String,
    /// What happens next, one sentence.
    pub next: String,
    /// A person has to act for the merge to happen.
    pub needs_person: bool,
    /// Where the rule is set, when it is a setting (a dashboard path, or a
    /// GitHub URL); empty otherwise.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub link: String,
    /// The approving reviews from people the repository's rule requires,
    /// for `needs_person_approval` and `repo_requires_person_review`; 0
    /// when not known.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub approvals: u32,
    /// The reason GitHub holds a blocked merge, when this standing says one
    /// ([`Facts::blocked_why`]). Kept with the standing so a later look that
    /// reuses this one's reads says it again ([`kept_blocked_why`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked_why: Option<crate::own_push::Blocked>,
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

/// "1 approval", "2 approvals".
pub fn approvals_words(n: u32) -> String {
    let n = n.max(1);
    if n == 1 {
        "1 approval".into()
    } else {
        format!("{n} approvals")
    }
}

/// The approving reviews the branch's rules require, from GitHub's rules
/// for the branch (`GET /repos/{o}/{r}/rules/branches/{b}`) and its classic
/// protection (`GET .../branches/{b}/protection`), the larger of the two.
/// 0 when neither names a count.
pub fn approvals_required(
    rules: Option<&serde_json::Value>,
    protection: Option<&serde_json::Value>,
) -> u32 {
    let from_rules = rules
        .and_then(|r| r.as_array())
        .map(|a| {
            a.iter()
                .filter(|r| r["type"].as_str() == Some("pull_request"))
                .filter_map(|r| r["parameters"]["required_approving_review_count"].as_u64())
                .max()
                .unwrap_or(0)
        })
        .unwrap_or(0);
    let from_protection = protection
        .and_then(|p| {
            p["required_pull_request_reviews"]["required_approving_review_count"].as_u64()
        })
        .unwrap_or(0);
    from_rules.max(from_protection).min(u64::from(u32::MAX)) as u32
}

impl Standing {
    fn new(code: &str, text: String, next: &str, needs_person: bool, link: String) -> Standing {
        Standing {
            code: code.to_string(),
            text,
            next: next.to_string(),
            needs_person,
            link,
            approvals: 0,
            blocked_why: None,
        }
    }

    fn with_approvals(mut self, n: u32) -> Standing {
        self.approvals = n;
        self
    }

    fn with_blocked(mut self, why: crate::own_push::Blocked) -> Standing {
        self.blocked_why = Some(why);
        self
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    pub fn from_json(s: &str) -> Option<Standing> {
        serde_json::from_str(s).ok()
    }
}

fn short(sha: &str) -> &str {
    sha.get(..7).unwrap_or(sha)
}

/// The blocked reason the last look derived (`prev`, the stored standing),
/// for a look that reuses its reads instead of reading the rules again:
/// kept only while GitHub still reports the merge blocked.
pub fn kept_blocked_why(
    prev: Option<&Standing>,
    blocked: bool,
) -> Option<crate::own_push::Blocked> {
    prev.filter(|_| blocked).and_then(|s| s.blocked_why.clone())
}

/// The dashboard page where a repository's reviewer and auto-merge are set.
pub fn settings_path(_repo: &str) -> String {
    "/reviewer/config".to_string()
}

/// GitHub's page for a repository's branch rules.
pub fn branch_rules_url(repo: &str) -> String {
    format!("https://github.com/{repo}/settings/branches")
}

/// GitHub's page where an organization's owner sets an app's repository
/// access.
pub fn app_access_url(repo: &str) -> String {
    let owner = repo.split('/').next().unwrap_or(repo);
    format!("https://github.com/organizations/{owner}/settings/installations")
}

impl Standing {
    /// The typed hand-off this standing waits on (#930's
    /// `person_only::PersonOnly`): the repository's approval rule, the
    /// team's auto-merge rule, or a repository CoderHelm can't write to.
    /// `None` for everything CoderHelm does itself. A standing names a
    /// person (`needs_person`) only when this is `Some` ([`decide`]).
    pub fn person_only(&self) -> Option<PersonOnly> {
        use crate::person_only::{admit, Grantor, Want};
        match self.code.as_str() {
            "needs_person_approval" | "repo_requires_person_review" => admit(
                Want::Approval,
                &format!(
                    "{} from a person, required by the repository's rule",
                    approvals_words(self.approvals)
                ),
            )
            .ok(),
            "auto_merge_off" => admit(
                Want::Approval,
                "a person on the team merges it: the team's rule turns auto-merge off",
            )
            .ok(),
            "plan_needs_access" => admit(Want::Grant(Grantor::OrgOwner), &self.text).ok(),
            _ => None,
        }
    }
}

/// The standing of `repo`'s pull request, from the facts, first holder
/// first. CoderHelm's own work (a review of the head, a fix round, checks)
/// never asks for a person; only the team's own rules do, and only through
/// the typed hand-off ([`Standing::person_only`]).
pub fn decide(repo: &str, f: &Facts) -> Standing {
    let mut s = decide_raw(repo, f);
    s.needs_person = s.needs_person && s.person_only().is_some();
    s
}

fn decide_raw(repo: &str, f: &Facts) -> Standing {
    let none = String::new;
    if f.merged {
        return Standing::new(
            "merged",
            "The pull request is merged.".into(),
            "CoderHelm watches the deploy of the merge commit.",
            false,
            none(),
        );
    }
    if f.closed {
        return Standing::new(
            "closed",
            "The pull request was closed without merging.".into(),
            "Nothing further runs on it.",
            false,
            none(),
        );
    }
    // The run's own plan comes first: a repository it still owes is built
    // before anything about this pull request is asked of anyone.
    if !f.plan_owed.is_empty() {
        return Standing::new(
            "building_plan",
            format!(
                "The plan still has tasks in {}: CoderHelm is building them.",
                f.plan_owed
                    .iter()
                    .map(|r| format!("`{r}`"))
                    .collect::<Vec<_>>()
                    .join(" and ")
            ),
            "Its pull request opens linked to this one, with the order they merge in.",
            false,
            none(),
        );
    }
    if f.conflict {
        return Standing::new(
            "conflict",
            "The pull request conflicts with its base branch.".into(),
            "CoderHelm merges the base branch in and resolves the conflict.",
            false,
            none(),
        );
    }
    if !f.failing.is_empty() && !f.checks_running {
        return Standing::new(
            "checks_failing",
            format!(
                "Checks fail on `{}`: {}.",
                short(&f.head),
                f.failing
                    .iter()
                    .take(4)
                    .cloned()
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            "CoderHelm fixes them, or says on the pull request why they are not this change's.",
            false,
            none(),
        );
    }
    if f.reviewer_on {
        match &f.own_verdict {
            Some((verdict, sha)) if sha == &f.head && verdict == "APPROVE" => {}
            Some((verdict, sha)) if sha == &f.head && verdict == "REQUEST_CHANGES" => {
                return if f.working {
                    Standing::new(
                        "fixing_review",
                        format!(
                            "CoderHelm's review asked for changes on `{}` and a fix round is \
                             taking them.",
                            short(sha)
                        ),
                        "The fix is pushed and the new head is reviewed.",
                        false,
                        none(),
                    )
                } else {
                    // CoderHelm's own review is CoderHelm's to answer: a
                    // fix round, or its review reading what its rounds
                    // settled. Never a person's wait.
                    Standing::new(
                        "review_changes_requested",
                        format!(
                            "CoderHelm's review asks for changes on `{}`; CoderHelm takes them \
                             in its next fix round.",
                            short(sha)
                        ),
                        "The fix is pushed and its review reads the new head.",
                        false,
                        none(),
                    )
                };
            }
            // No verdict, or one on an older commit: never shown as the
            // verdict on this head.
            other => {
                let was = other
                    .as_ref()
                    .map(|(_, sha)| format!(" (its last review was of `{}`)", short(sha)))
                    .unwrap_or_default();
                return Standing::new(
                    "reviewing",
                    format!("CoderHelm is reviewing the head `{}`{was}.", short(&f.head)),
                    "Its verdict on this commit decides what follows: a fix round, or the merge.",
                    false,
                    none(),
                );
            }
        }
    }
    if f.checks_running {
        return Standing::new(
            "checks_running",
            format!("Checks are still running on `{}`.", short(&f.head)),
            "CoderHelm reads their result when they finish.",
            false,
            none(),
        );
    }
    if f.draft {
        return Standing::new(
            "draft",
            "The pull request is still a draft; its description says why at the top.".into(),
            "CoderHelm marks it ready once what holds it is settled.",
            false,
            none(),
        );
    }
    if let Some(p) = &f.plan_person {
        return Standing::new(
            "plan_needs_access",
            format!("{}.", p.line().trim_end_matches('.')),
            "Once it is granted, CoderHelm builds that part of the plan and links its pull \
             request to this one.",
            true,
            app_access_url(repo),
        );
    }
    if !f.auto_merge {
        return Standing::new(
            "auto_merge_off",
            "Auto-merge is off for this repo, so CoderHelm leaves the merge to your team.".into(),
            "Merge it, or turn auto-merge on and CoderHelm merges approved pull requests itself.",
            true,
            settings_path(repo),
        );
    }
    if f.require_human_approval && !f.human_approved {
        let n = f.approvals_required.max(1);
        return Standing::new(
            "needs_person_approval",
            format!(
                "This repo's rule requires {} from a person before CoderHelm merges.",
                approvals_words(n)
            ),
            "Once a person approves this commit, CoderHelm merges it and follows the deploy.",
            true,
            settings_path(repo),
        )
        .with_approvals(n);
    }
    if f.blocked_by_rules {
        if let Some(why) = f
            .blocked_why
            .as_ref()
            .filter(|w| **w != crate::own_push::Blocked::Unnamed)
        {
            return Standing::new(
                "repo_requires_person_review",
                format!("{}.", why.line(&f.head)),
                "Once a person approves this commit, CoderHelm merges it and follows the deploy.",
                true,
                branch_rules_url(repo),
            )
            .with_approvals(why.approvals())
            .with_blocked(why.clone());
        }
        return if f.approvals_required > 0 {
            Standing::new(
                "repo_requires_person_review",
                format!(
                    "Your repo's branch rules require {} from a person before the merge.",
                    approvals_words(f.approvals_required)
                ),
                "Once a person approves this commit, CoderHelm merges it and follows the deploy.",
                true,
                branch_rules_url(repo),
            )
            .with_approvals(f.approvals_required)
        } else {
            Standing::new(
                "repo_requires_person_review",
                "Your repo's branch rules block the merge: they require an approving review from \
                 a person (or another rule GitHub enforces on this branch)."
                    .into(),
                "Once the branch's rules are met, CoderHelm merges it and follows the deploy.",
                true,
                branch_rules_url(repo),
            )
        };
    }
    Standing::new(
        "merging",
        "Approved, checks green, and the repo's rules allow it: CoderHelm merges it.".into(),
        "After the merge CoderHelm watches the deploy of the merge commit.",
        false,
        none(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEAD: &str = "9f8e7d6c5b4a39281706f5e4d3c2b1a098765432";
    const OLD: &str = "1111111aaaaaaa2222222bbbbbbb3333333ccccc";

    /// Everything in place for CoderHelm to merge on its own.
    fn clear() -> Facts {
        Facts {
            head: HEAD.into(),
            reviewer_on: true,
            own_verdict: Some(("APPROVE".into(), HEAD.into())),
            auto_merge: true,
            require_human_approval: false,
            ..Default::default()
        }
    }

    #[test]
    fn approved_green_and_allowed_merges_with_nobody_asked() {
        let s = decide("acme/shop", &clear());
        assert_eq!(s.code, "merging");
        assert!(!s.needs_person);
        assert!(s.next.contains("watches the deploy"));
    }

    #[test]
    fn a_verdict_on_an_older_commit_is_never_the_standing_verdict() {
        let mut f = clear();
        f.own_verdict = Some(("REQUEST_CHANGES".into(), OLD.into()));
        let s = decide("acme/shop", &f);
        assert_eq!(s.code, "reviewing");
        assert!(!s.needs_person, "a review of the head is CoderHelm's work");
        assert!(
            s.text.contains("`9f8e7d6`") && s.text.contains("its last review was of `1111111`")
        );
        assert!(!s.text.to_lowercase().contains("changes requested"));
        f.own_verdict = None;
        assert_eq!(decide("acme/shop", &f).code, "reviewing");
    }

    #[test]
    fn changes_requested_on_the_head_is_coderhelms_to_fix() {
        let mut f = clear();
        f.own_verdict = Some(("REQUEST_CHANGES".into(), HEAD.into()));
        f.working = true;
        let s = decide("acme/shop", &f);
        assert_eq!(s.code, "fixing_review");
        assert!(!s.needs_person);
        f.working = false;
        let s = decide("acme/shop", &f);
        assert_eq!(s.code, "review_changes_requested");
        assert!(!s.needs_person);
        assert!(!s.text.contains("deferred") && !s.text.contains("could not"));
        assert!(s.text.contains("next fix round"), "{}", s.text);
    }

    #[test]
    fn a_plan_that_still_owes_a_repo_is_built_before_anything_else() {
        let mut f = clear();
        f.own_verdict = Some(("REQUEST_CHANGES".into(), HEAD.into()));
        f.require_human_approval = true;
        f.plan_owed = vec!["acme/bookstore-api".into()];
        let s = decide("acme/bookstore-infra", &f);
        assert_eq!(s.code, "building_plan");
        assert!(!s.needs_person);
        assert!(s.text.contains("`acme/bookstore-api`"), "{}", s.text);
        assert_eq!(crate::rendered::person_text(&s.text), None);
    }

    #[test]
    fn a_repo_coderhelm_cannot_write_to_is_named_as_the_one_reason() {
        let mut f = clear();
        f.plan_person = Some(
            crate::person_only::admit(
                crate::person_only::Want::Grant(crate::person_only::Grantor::OrgOwner),
                "Grant the CoderHelm GitHub app write access to acme/bookstore-api",
            )
            .unwrap(),
        );
        let s = decide("acme/bookstore-infra", &f);
        assert_eq!(s.code, "plan_needs_access");
        assert!(s.needs_person);
        assert!(s.text.contains("acme/bookstore-api"), "{}", s.text);
        assert_eq!(
            s.link,
            "https://github.com/organizations/acme/settings/installations"
        );
    }

    /// The owner's rule: nothing says a person is needed without #930's
    /// typed hand-off.
    #[test]
    fn a_person_is_named_only_through_the_typed_hand_off() {
        let mut all = vec![clear()];
        for i in 0..9 {
            let mut f = clear();
            match i {
                0 => f.auto_merge = false,
                1 => f.require_human_approval = true,
                2 => f.blocked_by_rules = true,
                3 => {
                    f.blocked_by_rules = true;
                    f.approvals_required = 2
                }
                4 => f.own_verdict = Some(("REQUEST_CHANGES".into(), HEAD.into())),
                5 => f.plan_owed = vec!["acme/bookstore-api".into()],
                6 => {
                    f.plan_person = crate::person_only::admit(
                        crate::person_only::Want::Grant(crate::person_only::Grantor::OrgOwner),
                        "Grant the CoderHelm GitHub app write access to acme/bookstore-api",
                    )
                    .ok()
                }
                7 => f.draft = true,
                _ => f.checks_running = true,
            }
            all.push(f);
        }
        for f in all {
            let s = decide("acme/bookstore-infra", &f);
            assert_eq!(s.needs_person, s.person_only().is_some(), "{s:?}");
        }
    }

    #[test]
    fn the_required_approvals_are_counted_from_the_branch_rules() {
        let rules = serde_json::json!([
            {"type": "required_status_checks", "parameters": {}},
            {"type": "pull_request", "parameters": {"required_approving_review_count": 1}}
        ]);
        let classic = serde_json::json!({"required_pull_request_reviews": {"required_approving_review_count": 2}});
        assert_eq!(approvals_required(Some(&rules), None), 1);
        assert_eq!(approvals_required(Some(&rules), Some(&classic)), 2);
        assert_eq!(approvals_required(None, None), 0);
        let mut f = clear();
        f.require_human_approval = true;
        f.approvals_required = 1;
        let s = decide("acme/bookstore-infra", &f);
        assert_eq!(s.approvals, 1);
        assert!(s.text.contains("1 approval from a person"), "{}", s.text);
        let mut g = clear();
        g.blocked_by_rules = true;
        g.approvals_required = 2;
        let s = decide("acme/bookstore-infra", &g);
        assert_eq!(s.code, "repo_requires_person_review");
        assert_eq!(s.approvals, 2);
        assert!(s.text.contains("2 approvals from a person"), "{}", s.text);
    }

    #[test]
    fn a_person_is_asked_only_for_the_teams_own_rule_and_the_rule_is_named() {
        let mut off = clear();
        off.auto_merge = false;
        let s = decide("acme/shop", &off);
        assert_eq!(s.code, "auto_merge_off");
        assert!(s.needs_person);
        assert!(s.text.starts_with("Auto-merge is off for this repo"));
        assert_eq!(s.link, "/reviewer/config");

        let mut key = clear();
        key.require_human_approval = true;
        let s = decide("acme/shop", &key);
        assert_eq!(s.code, "needs_person_approval");
        assert!(s.needs_person);
        assert!(
            s.text.contains("requires 1 approval from a person"),
            "{}",
            s.text
        );
        assert_eq!(s.approvals, 1);
        key.human_approved = true;
        assert_eq!(decide("acme/shop", &key).code, "merging");

        let mut rules = clear();
        rules.blocked_by_rules = true;
        let s = decide("acme/shop", &rules);
        assert_eq!(s.code, "repo_requires_person_review");
        assert!(s
            .text
            .starts_with("Your repo's branch rules block the merge"));
        assert_eq!(s.link, "https://github.com/acme/shop/settings/branches");
    }

    #[test]
    fn a_blocked_merge_names_the_reason_coderhelm_derived() {
        let mut f = clear();
        f.blocked_by_rules = true;
        f.blocked_why = Some(crate::own_push::Blocked::LastPush);
        let s = decide("acme/shop", &f);
        assert_eq!(s.code, "repo_requires_person_review");
        assert!(s.needs_person);
        assert!(
            s.text.starts_with("GitHub reports the merge BLOCKED"),
            "{}",
            s.text
        );
        assert!(
            s.text.contains("latest push (9f8e7d6) is CoderHelm's"),
            "{}",
            s.text
        );
        assert_eq!(s.approvals, 1);
        assert_eq!(s.link, "https://github.com/acme/shop/settings/branches");
        // A later look reuses the stored standing's reads: the reason is
        // kept, never the generic sentence, while GitHub still says blocked.
        let stored = Standing::from_json(&s.to_json()).unwrap();
        assert_eq!(stored.blocked_why, Some(crate::own_push::Blocked::LastPush));
        let mut again = clear();
        again.blocked_by_rules = true;
        again.blocked_why = kept_blocked_why(Some(&stored), true);
        let second = decide("acme/shop", &again);
        assert_eq!(second.text, s.text);
        assert_eq!(second.approvals, 1);
        // No longer blocked: nothing kept.
        assert_eq!(kept_blocked_why(Some(&stored), false), None);
        assert_eq!(kept_blocked_why(None, true), None);
        // Nothing derived: the rules are named as before.
        f.blocked_why = Some(crate::own_push::Blocked::Unnamed);
        assert!(decide("acme/shop", &f)
            .text
            .starts_with("Your repo's branch rules block the merge"));
    }

    #[test]
    fn coderhelms_own_work_comes_before_any_ask_of_a_person() {
        // Auto-merge off AND red checks: the checks are said, not the setting.
        let mut f = clear();
        f.auto_merge = false;
        f.failing = vec!["unit".into()];
        let s = decide("acme/shop", &f);
        assert_eq!(s.code, "checks_failing");
        assert!(!s.needs_person);
        f.failing.clear();
        f.conflict = true;
        assert_eq!(decide("acme/shop", &f).code, "conflict");
        f.conflict = false;
        f.checks_running = true;
        assert_eq!(decide("acme/shop", &f).code, "checks_running");
    }

    #[test]
    fn no_standing_says_a_person_is_needed_without_naming_why() {
        let mut all = vec![clear()];
        for i in 0..7 {
            let mut f = clear();
            match i {
                0 => f.auto_merge = false,
                1 => f.require_human_approval = true,
                2 => f.blocked_by_rules = true,
                3 => f.draft = true,
                4 => f.merged = true,
                5 => f.closed = true,
                _ => f.reviewer_on = false,
            }
            all.push(f);
        }
        for f in all {
            let s = decide("acme/shop", &f);
            assert!(!s.text.is_empty() && !s.next.is_empty(), "{s:?}");
            if s.needs_person {
                assert!(
                    !s.link.is_empty(),
                    "a person's turn names its setting: {s:?}"
                );
            }
            assert_eq!(Standing::from_json(&s.to_json()), Some(s));
        }
    }
}
