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
    /// What outside the code the head's red check waits on, as the run
    /// kept it, and whether a re-run CoderHelm started is on. It counts only
    /// while [`Cause::holds`](crate::outside_cause::Cause::holds).
    pub outside: Option<crate::outside_cause::Cause>,
    pub rerunning: bool,
    /// CoderHelm's fix rounds on the head's red checks have ended.
    pub ci_ended: bool,
    /// The pull request conflicts with its base.
    pub conflict: bool,
    /// CoderHelm refused to merge the base in, and the refusal stands: the
    /// same versions of the file it refused are still the ones in conflict
    /// (`merge3::Refusals`). A person resolves it.
    pub conflict_refused: Option<ConflictRefused>,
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

/// A conflict CoderHelm refused to resolve, as the standing names it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConflictRefused {
    /// The file the refused merge was about.
    pub path: String,
    /// Why it was refused, as the run page said it.
    pub why: String,
}

/// One standing, as shown.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Standing {
    /// Stable code: `merged`, `closed`, `reviewing`, `fixing_review`,
    /// `review_changes_requested`, `checks_running`, `checks_failing`,
    /// `checks_wait_outside`, `conflict`, `conflict_refused`, `draft`,
    /// `auto_merge_off`, `needs_person_approval`,
    /// `repo_requires_person_review`, `building_plan`, `plan_needs_access`,
    /// `merging` ([`CODES`]).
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
    /// The file a refused conflict is in (`conflict_refused`); empty
    /// otherwise. Kept with the standing so its question names the file
    /// on any later read.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub file: String,
    /// What the red check waits on (`checks_wait_outside`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outside: Option<crate::outside_cause::Cause>,
    /// CoderHelm's own work on what this standing names has ended: nothing
    /// that reads it may promise more of it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub ended: bool,
}

/// Every code a standing can have. A new one is added here, to
/// [`examples`], and to every reader (`standing_readers` walks them).
pub const CODES: &[&str] = &[
    "merged",
    "closed",
    "building_plan",
    "conflict_refused",
    "conflict",
    crate::outside_cause::CODE,
    "checks_failing",
    "fixing_review",
    "review_changes_requested",
    "reviewing",
    "checks_running",
    "draft",
    "plan_needs_access",
    "auto_merge_off",
    "needs_person_approval",
    "repo_requires_person_review",
    "merging",
];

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
            file: String::new(),
            outside: None,
            ended: false,
        }
    }

    fn with_ended(mut self) -> Standing {
        self.ended = true;
        self
    }

    fn with_outside(mut self, cause: &crate::outside_cause::Cause) -> Standing {
        self.outside = Some(cause.clone());
        self
    }

    fn with_file(mut self, path: &str) -> Standing {
        self.file = path.to_string();
        self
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
            crate::outside_cause::CODE => self.outside.as_ref()?.person_only(),
            "conflict_refused" => admit(Want::ProductDecision, &conflict_question(&self.file)).ok(),
            _ => None,
        }
    }
}

/// The one question a refused conflict asks a person, about `path`.
fn conflict_question(path: &str) -> String {
    let file = if path.is_empty() {
        "the conflicting file".to_string()
    } else {
        format!("`{path}`")
    };
    format!(
        "resolve the conflict in {file} on the branch: keep this branch's lines, the base's, \
         or combine them"
    )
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
    if let Some(r) = f.conflict_refused.as_ref().filter(|_| f.conflict) {
        let why = match r.why.trim().trim_end_matches('.') {
            "" => "it can't merge the two sides safely",
            w => w,
        };
        return Standing::new(
            "conflict_refused",
            format!(
                "The pull request conflicts with its base branch in `{}`, and CoderHelm refused \
                 to merge it: {why}.",
                r.path
            ),
            "A person resolves the conflict on the branch (or answers the question on the pull \
             request); CoderHelm reviews the new head and takes it from there.",
            true,
            String::new(),
        )
        .with_file(&r.path);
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
    if let Some(c) = f
        .outside
        .as_ref()
        .filter(|c| c.holds(&f.head, &f.failing, f.checks_running, f.rerunning))
    {
        let link = match c.class {
            crate::outside_cause::Class::Permission => app_access_url(repo),
            crate::outside_cause::Class::Outside => none(),
        };
        return Standing::new(crate::outside_cause::CODE, c.text(), &c.next(), true, link)
            .with_outside(c)
            .with_ended();
    }
    if !f.failing.is_empty() && !f.checks_running {
        let s = Standing::new(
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
            if f.ci_ended {
                "CoderHelm's fix rounds on this commit have ended, and the pull request says \
                 what they found. A new push is read again."
            } else {
                "CoderHelm fixes them, or says on the pull request why they are not this change's."
            },
            false,
            none(),
        );
        return if f.ci_ended { s.with_ended() } else { s };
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
                    // Nothing is working on it: the run ended, and an
                    // ended run runs no fix round. Never promise one: what
                    // the review asked for is listed on the pull request as
                    // review notes, for its reviewer and the people on it.
                    Standing::new(
                        "review_changes_requested",
                        format!(
                            "CoderHelm's review asked for changes on `{}`; the run has ended \
                             and runs no more fix rounds, so they are listed on the pull \
                             request as review notes.",
                            short(sha)
                        ),
                        "Its reviewer, or a person on the pull request, decides on the notes; \
                         a new push is reviewed again.",
                        false,
                        none(),
                    )
                    .with_ended()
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
                "CoderHelm merges only after {} from a person.",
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

/// Why a pull request with this standing comes first on a person's page:
/// what it waits on. `None` for a code no person is asked about. None of
/// them is a question, so none says that CoderHelm waits for an answer.
pub fn first_because(code: &str) -> Option<&'static str> {
    Some(match code {
        "auto_merge_off" => "First because it only needs a merge",
        "needs_person_approval" | "repo_requires_person_review" => {
            "First because it only needs a person's approval"
        }
        crate::outside_cause::CODE => "First because its checks can't pass until that changes",
        "conflict_refused" => "First because it can't merge until a person settles the conflict",
        "plan_needs_access" => "First because the rest of the plan waits for access",
        _ => return None,
    })
}

/// One of every standing, as [`decide`] makes it, for the tests that walk
/// every code through every reader.
pub fn examples() -> Vec<Standing> {
    use crate::outside_cause::{Cause, Class};
    let head = "9f8e7d6c5b4a39281706f5e4d3c2b1a098765432".to_string();
    let base = || Facts {
        head: head.clone(),
        reviewer_on: true,
        own_verdict: Some(("APPROVE".into(), head.clone())),
        auto_merge: true,
        ..Default::default()
    };
    let red = || Facts {
        failing: vec!["e2e / tabs".into()],
        ..base()
    };
    let waits = |class, what: &str, place: &str| Facts {
        outside: Some(Cause {
            head: head.clone(),
            check: "E2E".into(),
            class,
            what: what.into(),
            place: place.into(),
            checks: vec!["e2e / tabs".into()],
            starts_again: true,
            held: String::new(),
            unread: false,
        }),
        ci_ended: true,
        ..red()
    };
    let asked = || Some(("REQUEST_CHANGES".to_string(), head.clone()));
    let all = vec![
        Facts {
            merged: true,
            ..base()
        },
        Facts {
            closed: true,
            ..base()
        },
        Facts {
            plan_owed: vec!["acme/api".into()],
            ..base()
        },
        Facts {
            conflict: true,
            conflict_refused: Some(ConflictRefused {
                path: "web/cart.ts".into(),
                why: "both sides changed the same lines".into(),
            }),
            ..base()
        },
        Facts {
            conflict: true,
            ..base()
        },
        waits(
            Class::Outside,
            "keep `panel` in the CDN cache key",
            "the acme-infra repository",
        ),
        waits(Class::Permission, "actions:write", "start the preview"),
        // Running it again could reach production: CoderHelm never starts it.
        {
            let mut f = waits(
                Class::Outside,
                "keep `panel` in the CDN cache key",
                "the acme-infra repository",
            );
            if let Some(c) = f.outside.as_mut() {
                c.starts_again = false;
                c.held = "running it again could deploy to production (`out`)".into();
            }
            f
        },
        // Words that name what CoderHelm owns: nobody is asked.
        waits(
            Class::Outside,
            "add the preview host to the network allowlist",
            "the sandbox",
        ),
        red(),
        Facts {
            ci_ended: true,
            ..red()
        },
        Facts {
            own_verdict: asked(),
            working: true,
            ..base()
        },
        Facts {
            own_verdict: asked(),
            ..base()
        },
        Facts {
            own_verdict: None,
            ..base()
        },
        Facts {
            checks_running: true,
            ..base()
        },
        Facts {
            draft: true,
            ..base()
        },
        Facts {
            plan_person: crate::person_only::admit(
                crate::person_only::Want::Grant(crate::person_only::Grantor::OrgOwner),
                "write access to acme/api for the CoderHelm GitHub app",
            )
            .ok(),
            ..base()
        },
        Facts {
            auto_merge: false,
            ..base()
        },
        Facts {
            require_human_approval: true,
            ..base()
        },
        Facts {
            blocked_by_rules: true,
            approvals_required: 1,
            ..base()
        },
        base(),
    ];
    all.iter().map(|f| decide("acme/web", f)).collect()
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
        // Not working means no round runs: none is promised.
        assert!(!s.text.contains("next fix round"), "{}", s.text);
        assert!(s.text.contains("review notes"), "{}", s.text);
    }

    #[test]
    fn a_conflict_coderhelm_refused_names_the_person_and_why() {
        let mut f = clear();
        f.conflict = true;
        let s = decide("acme/shop", &f);
        assert_eq!(s.code, "conflict");
        assert!(!s.needs_person);
        assert!(s.next.contains("CoderHelm merges the base branch in"));
        f.conflict_refused = Some(ConflictRefused {
            path: "web/src/cart.ts".into(),
            why: "both sides changed the same lines with different intent".into(),
        });
        let s = decide("acme/shop", &f);
        assert_eq!(s.code, "conflict_refused");
        assert!(s.needs_person, "{s:?}");
        assert!(s.text.contains("`web/src/cart.ts`"), "{}", s.text);
        assert!(s.text.contains("different intent"), "{}", s.text);
        assert!(!s.next.contains("CoderHelm merges the base branch in"));
        assert!(s.next.contains("A person resolves the conflict"));
        assert_eq!(s.file, "web/src/cart.ts");
        let p = s.person_only().expect("a typed hand-off");
        assert_eq!(p.code(), "product_decision");
        assert!(p.line().contains("`web/src/cart.ts`"));
        // Stored and read again: the same question.
        let back = Standing::from_json(&s.to_json()).unwrap();
        assert_eq!(back.person_only(), Some(p));
        // A refusal that no longer matches a conflict says nothing.
        f.conflict = false;
        assert_ne!(decide("acme/shop", &f).code, "conflict_refused");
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
            s.text.contains("only after 1 approval from a person"),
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

// ─── Merge queue ────────────────────────────────────────────────────────────
//
// Where a branch's rules put merges through GitHub's merge queue, the queue
// itself tests each pull request merged with the base and the entries ahead
// of it, and merges only when those checks pass. CoderHelm then adds an
// approved, green pull request to the queue instead of merging the base into
// its branch, and reads the queue's answer as the proof that the merged
// result passed.

/// Whether the branch's rules (`GET /repos/{o}/{r}/rules/branches/{b}`) put
/// merges through GitHub's merge queue: a rule of type `merge_queue`.
pub fn merge_queue_on(rules: Option<&serde_json::Value>) -> bool {
    rules
        .and_then(|r| r.as_array())
        .is_some_and(|a| a.iter().any(|r| r["type"].as_str() == Some("merge_queue")))
}

/// How GitHub answered `enqueuePullRequest`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Enqueued {
    /// In the queue (added now, or already there).
    Queued,
    /// The head is no longer the one asked for; GitHub's message.
    HeadMoved(String),
    /// GitHub refused; its message.
    Refused(String),
}

/// Reads GitHub's answer to `enqueuePullRequest` (the whole GraphQL
/// response, `data` and `errors`).
pub fn enqueue_outcome(v: &serde_json::Value) -> Enqueued {
    let errors: Vec<&str> = v["errors"]
        .as_array()
        .map(|a| a.iter().filter_map(|e| e["message"].as_str()).collect())
        .unwrap_or_default();
    if errors.is_empty() {
        return if v["data"]["enqueuePullRequest"]["mergeQueueEntry"].is_object() {
            Enqueued::Queued
        } else {
            Enqueued::Refused("GitHub did not add it to the merge queue".into())
        };
    }
    let msg = errors.join("; ");
    let low = msg.to_ascii_lowercase();
    if low.contains("already") && low.contains("queue") {
        Enqueued::Queued
    } else if low.contains("head") && (low.contains("expected") || low.contains("oid")) {
        Enqueued::HeadMoved(msg)
    } else {
        Enqueued::Refused(msg)
    }
}

/// A pull request's place in the merge queue, as GitHub answers it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QueueRead {
    pub merged: bool,
    /// The pull request's head (`headRefOid`).
    pub head: String,
    /// Its entry's state (`QUEUED`, `AWAITING_CHECKS`, `MERGEABLE`,
    /// `UNMERGEABLE`, `LOCKED`) and position, while it is in the queue.
    pub entry: Option<(String, Option<u64>)>,
    /// Why it last left the queue (GitHub's `reason`, possibly empty), when
    /// it has.
    pub removed: Option<String>,
}

/// Reads a pull request's `merged`, `headRefOid`, `mergeQueueEntry` and its
/// newest `RemovedFromMergeQueueEvent` (`timelineItems.nodes`).
pub fn queue_read(pr: &serde_json::Value) -> QueueRead {
    let entry = pr["mergeQueueEntry"].as_object().map(|e| {
        (
            e.get("state")
                .and_then(|s| s.as_str())
                .unwrap_or("QUEUED")
                .to_string(),
            e.get("position").and_then(|p| p.as_u64()),
        )
    });
    let removed = pr["timelineItems"]["nodes"]
        .as_array()
        .and_then(|n| n.last())
        .filter(|n| n.is_object())
        .map(|n| n["reason"].as_str().unwrap_or("").to_string());
    QueueRead {
        merged: pr["merged"].as_bool().unwrap_or(false),
        head: pr["headRefOid"].as_str().unwrap_or("").to_string(),
        entry,
        removed,
    }
}

/// What the gate does on a branch with a merge queue, once the pull request
/// is approved and green.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueueStep {
    /// Not in the queue, and CoderHelm hasn't sent this head: add it.
    Enqueue,
    /// In the queue: GitHub merges it once the merged result passes.
    InQueue {
        state: String,
        position: Option<u64>,
    },
    /// The queue merged it.
    Merged,
    /// CoderHelm sent this head and it left the queue unmerged: the queue's
    /// reason holds the merge until a new commit, or a person adds it again.
    Dequeued { reason: String },
}

/// Pure: the gate's step from the queue's answer. `sent_head` is the head
/// CoderHelm last added to the queue (empty for none); `head` the head the
/// gate is bound to. The merge base is never brought into the branch here:
/// the queue tests the merged result itself.
pub fn queue_step(read: &QueueRead, head: &str, sent_head: &str) -> QueueStep {
    if read.merged {
        return QueueStep::Merged;
    }
    if let Some((state, position)) = &read.entry {
        return QueueStep::InQueue {
            state: state.clone(),
            position: *position,
        };
    }
    if !sent_head.is_empty() && sent_head == head {
        return QueueStep::Dequeued {
            reason: read.removed.clone().unwrap_or_default(),
        };
    }
    QueueStep::Enqueue
}

/// Plain words for why the queue let a pull request go (GitHub's `reason`,
/// a code such as `CI_FAILURE` or a sentence); a sentence is kept as it is.
pub fn dequeue_words(reason: &str) -> String {
    let code = reason.trim().to_ascii_uppercase().replace([' ', '-'], "_");
    let known = match code.as_str() {
        "" => "GitHub gave no reason",
        "CI_FAILURE" | "FAILED_CHECKS" | "CHECKS_FAILED" => {
            "a required check failed on the merged result"
        }
        "CI_TIMEOUT" | "TIMED_OUT" => {
            "the required checks didn't finish in time on the merged result"
        }
        "MERGE_CONFLICT" | "CONFLICT" => {
            "it conflicts with the base or with a pull request ahead of it in the queue"
        }
        "MANUAL" | "REMOVED_BY_USER" => "a person took it out of the queue",
        "QUEUE_CLEARED" => "the queue was cleared",
        "ROLL_BACK" | "ROLLBACK" => "the queue rolled back a group it was part of",
        "BRANCH_PROTECTIONS" | "BRANCH_PROTECTION" => "the branch's rules no longer let it merge",
        "GIT_TREE_INVALID" | "INVALID_MERGE_COMMIT" => "GitHub couldn't build its merge commit",
        "ALREADY_MERGED" => "it was already merged",
        _ => "",
    };
    if known.is_empty() {
        crate::truncate_str(reason.trim(), 200).to_string()
    } else {
        known.to_string()
    }
}

#[cfg(test)]
mod queue_tests {
    use super::*;
    use serde_json::json;

    const HEAD: &str = "c0ffee11c0ffee11c0ffee11c0ffee11c0ffee11";
    const OLD: &str = "c0ffee00c0ffee00c0ffee00c0ffee00c0ffee00";

    #[test]
    fn a_merge_queue_rule_turns_the_queue_on() {
        let rules = json!([
            {"type": "pull_request", "parameters": {"required_approving_review_count": 1}},
            {"type": "merge_queue", "parameters": {"merge_method": "SQUASH"}},
        ]);
        assert!(merge_queue_on(Some(&rules)));
        let without = json!([{"type": "required_status_checks"}]);
        assert!(!merge_queue_on(Some(&without)));
        assert!(!merge_queue_on(None));
        assert!(!merge_queue_on(Some(&json!({"message": "Not Found"}))));
    }

    #[test]
    fn github_s_answer_to_the_enqueue_is_read() {
        let ok = json!({"data": {"enqueuePullRequest": {"mergeQueueEntry": {"state": "QUEUED", "position": 1}}}});
        assert_eq!(enqueue_outcome(&ok), Enqueued::Queued);
        let again = json!({"data": null, "errors": [{"message": "Pull request is already queued to merge"}]});
        assert_eq!(enqueue_outcome(&again), Enqueued::Queued);
        let moved = json!({"errors": [{"message": "Head ref was modified; expected head oid does not match"}]});
        assert!(matches!(enqueue_outcome(&moved), Enqueued::HeadMoved(_)));
        let refused = json!({"errors": [{"message": "Pull request is not mergeable"}]});
        assert_eq!(
            enqueue_outcome(&refused),
            Enqueued::Refused("Pull request is not mergeable".into())
        );
        assert!(matches!(
            enqueue_outcome(&json!({"data": {"enqueuePullRequest": null}})),
            Enqueued::Refused(_)
        ));
    }

    #[test]
    fn the_queue_s_answer_maps_to_one_step() {
        let read = |v: serde_json::Value| queue_read(&v);
        // Never sent, not queued: add it.
        let idle = read(
            json!({"merged": false, "headRefOid": HEAD, "mergeQueueEntry": null,
            "timelineItems": {"nodes": []}}),
        );
        assert_eq!(queue_step(&idle, HEAD, ""), QueueStep::Enqueue);
        // A head sent earlier says nothing about this one.
        assert_eq!(queue_step(&idle, HEAD, OLD), QueueStep::Enqueue);
        // In the queue: wait for GitHub.
        let queued = read(json!({"merged": false, "headRefOid": HEAD,
            "mergeQueueEntry": {"state": "AWAITING_CHECKS", "position": 2}}));
        assert_eq!(
            queue_step(&queued, HEAD, HEAD),
            QueueStep::InQueue {
                state: "AWAITING_CHECKS".into(),
                position: Some(2)
            }
        );
        // Merged by the queue.
        let merged = read(json!({"merged": true, "headRefOid": HEAD, "mergeQueueEntry": null}));
        assert_eq!(queue_step(&merged, HEAD, HEAD), QueueStep::Merged);
        // Sent at this head and gone without a merge: the reason blocks.
        let gone = read(
            json!({"merged": false, "headRefOid": HEAD, "mergeQueueEntry": null,
            "timelineItems": {"nodes": [{"reason": "CI_FAILURE", "createdAt": "t"}]}}),
        );
        assert_eq!(
            queue_step(&gone, HEAD, HEAD),
            QueueStep::Dequeued {
                reason: "CI_FAILURE".into()
            }
        );
        // No event readable: still a dequeue, with no reason.
        assert_eq!(
            queue_step(&idle, HEAD, HEAD),
            QueueStep::Dequeued {
                reason: String::new()
            }
        );
    }

    #[test]
    fn a_dequeue_reason_reads_as_words() {
        assert_eq!(
            dequeue_words("CI_FAILURE"),
            "a required check failed on the merged result"
        );
        assert!(dequeue_words("merge conflict").contains("conflicts"));
        assert_eq!(dequeue_words(""), "GitHub gave no reason");
        assert_eq!(
            dequeue_words("Removed because the base changed"),
            "Removed because the base changed"
        );
    }
}
