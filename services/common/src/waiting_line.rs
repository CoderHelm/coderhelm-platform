//! The one line at the top of a run page and its pull request: what the
//! run is waiting on, and whether the pull request is ready for review.
//!
//! A finished run's page once showed "completed" with a merge standing
//! code (`needs_person_approval`) and a paragraph about auto-merge
//! settings: nobody could tell at a glance that the pull request only
//! waited for a person's approving review, or that its checks had passed.
//! [`line`] builds the sentence from what CoderHelm records about the pull
//! request (`merge_standing`, `draft_hold`, the preview), so the run page
//! and the description say the same thing.

use crate::draft_hold::{DraftHold, Kind};
use crate::merge_standing::{approvals_words, Standing};
use crate::preview::{Stage, State as Preview};

/// What [`line`] reads.
#[derive(Debug, Clone, Default)]
pub struct Inputs<'a> {
    pub pr: u64,
    pub standing: Option<&'a Standing>,
    pub hold: Option<&'a DraftHold>,
    pub preview: Option<&'a Preview>,
    /// The repository's checks passed on the head (`ci_last` = passed).
    pub checks_passed: bool,
}

fn pr(n: u64) -> String {
    if n > 0 {
        format!("#{n}")
    } else {
        "the pull request".into()
    }
}

fn clause(s: &str) -> String {
    let s = s.trim().trim_end_matches('.');
    let mut c = s.chars();
    match c.next() {
        Some(f) if f.is_uppercase() && !c.clone().next().is_some_and(|n| n.is_uppercase()) => {
            f.to_lowercase().collect::<String>() + c.as_str()
        }
        _ => s.to_string(),
    }
}

/// What the pull request waits on, as "Waiting on: …." (or what happened
/// to it), from the draft hold first (it holds the pull request before
/// anything about merging), then the merge standing.
///
/// A person is named only from the one state that says a person must act
/// (`DraftHold::needs_person`, `Standing::needs_person`), so this line and
/// the run page's "Needs a person" / "Nothing needed from you" can never
/// disagree: the line names a person exactly when that state does
/// ([`names_a_person`]).
fn waiting(i: &Inputs) -> Option<String> {
    let n = pr(i.pr);
    if let Some(h) = i.hold {
        let what = h
            .reasons
            .first()
            .map(|r| clause(&r.what))
            .unwrap_or_default();
        return Some(match h.kind {
            Kind::Waiting => format!(
                "Waiting on: {what} on {n} (CoderHelm checks again by itself and marks it ready)."
            ),
            Kind::Held if h.needs_person() => {
                format!("Waiting on: a person, {n} stays a draft because {what}.")
            }
            // A hold with no person-only reason is CoderHelm's to settle.
            Kind::Held => format!(
                "Waiting on: CoderHelm, {n} stays a draft until it settles this: {what} (it checks again by itself)."
            ),
            // GitHub refusing is CoderHelm's to try again, never a person's
            // wait (`DraftHold::needs_person`).
            Kind::Failed => format!(
                "Waiting on: GitHub to take {n} out of draft (CoderHelm couldn't yet: {what}; it \
                 tries again within the hour)."
            ),
        });
    }
    let s = i.standing?;
    // A person only through the typed hand-off (#930).
    if s.needs_person && s.person_only().is_some() {
        return Some(person_line(s, &n));
    }
    Some(match s.code.as_str() {
        "building_plan" => format!(
            "Waiting on: CoderHelm building the rest of the plan (its pull request opens linked to {n})."
        ),
        "reviewing" => format!("Waiting on: CoderHelm's review of the head of {n}."),
        "fixing_review" => format!("Waiting on: CoderHelm's fix round for its review of {n}."),
        // No round runs (the standing says "fixing_review" while one does):
        // never promise one.
        "review_changes_requested" => format!(
            "Waiting on: CoderHelm's review notes on {n} to be read by its reviewer (no fix \
             round runs on them)."
        ),
        "checks_running" => format!("Waiting on: the checks still running on {n}."),
        "checks_failing" if s.ended => format!(
            "Waiting on: a new push to {n} (CoderHelm's fix rounds on its failing checks have \
             ended; the pull request says what they found)."
        ),
        "checks_failing" => format!("Waiting on: CoderHelm's fix for the failing checks on {n}."),
        // The cause names something CoderHelm owns: nobody is asked.
        crate::outside_cause::CODE => format!(
            "Waiting on: the failing check on {n} to pass, which no code change there fixes. {}",
            s.text
        ),
        "conflict" => format!("Waiting on: CoderHelm resolving the conflict on {n}."),
        "draft" => format!("Waiting on: {n} leaving draft (its description says why at the top)."),
        "merging" => format!("Nothing: {n} is approved and CoderHelm merges it."),
        "merged" => format!("Nothing: {n} is merged; CoderHelm watches the deploy."),
        "closed" => format!("Nothing: {n} was closed without merging."),
        _ => format!("Waiting on: CoderHelm, {}.", clause(&s.text)),
    })
}

/// The line for a standing a person must act on: exactly the rule, and
/// nothing else. "Needs 1 approval from a person (repo rule) on #42."
fn person_line(s: &Standing, n: &str) -> String {
    match s.code.as_str() {
        "needs_person_approval" => format!(
            "Needs {} from a person (repo rule) on {n}.",
            approvals_words(s.approvals)
        ),
        "repo_requires_person_review" if s.approvals > 0 => format!(
            "Needs {} from a person (repo rule) on {n}.",
            approvals_words(s.approvals)
        ),
        "repo_requires_person_review" => format!(
            "Needs a person: the branch rules on {n} require an approving review from a person, or another rule GitHub enforces (repo rule)."
        ),
        crate::outside_cause::CODE => match &s.outside {
            Some(c) if c.class == crate::outside_cause::Class::Permission => format!(
                "Needs the GitHub permission `{}` on CoderHelm's app before the checks on {n} can \
                 pass.",
                c.what
            ),
            _ => format!(
                "Needs a change outside the code before the checks on {n} can pass. {}",
                s.text
            ),
        },
        "auto_merge_off" => {
            format!("Needs a person on your team to merge {n} (auto-merge is off for this repo).")
        }
        _ => format!(
            "Needs a person on {n}. {}.",
            s.text.trim().trim_end_matches('.')
        ),
    }
}

/// Whether `line` names a person as the one who must act. The run page
/// shows "Needs a person" exactly when this is true of its line.
pub fn names_a_person(line: &str) -> bool {
    let l = line.to_lowercase();
    l.starts_with("needs ") || l.contains("waiting on: a person")
}

/// Whether the pull request is ready for review, and on what: its checks,
/// and its preview when the change has one. None while it is a draft, done
/// or not yet checked.
fn readiness(i: &Inputs) -> Option<String> {
    if i.hold.is_some()
        || i.standing.is_some_and(|s| {
            matches!(
                s.code.as_str(),
                "merged"
                    | "closed"
                    | "draft"
                    | "checks_failing"
                    | crate::outside_cause::CODE
                    | "checks_running"
                    | "conflict"
                    | "conflict_refused"
            )
        })
    {
        return None;
    }
    let mut on: Vec<&str> = Vec::new();
    if i.checks_passed {
        on.push("checks passed");
    }
    match i.preview {
        Some(p) if p.stage == Stage::Checked => on.push("preview checked"),
        Some(p) if p.stage == Stage::Failed => {
            return Some("Not ready for review: the preview checks failed.".into());
        }
        Some(p) if p.stage == Stage::Approval => {
            return Some("Not ready for review yet: preview waiting for an approval.".into());
        }
        Some(p) if p.pending() => {
            return Some(format!(
                "Not ready for review yet: {}.",
                p.phrase().unwrap_or("preview deploying")
            ));
        }
        Some(p) if p.stage == Stage::Blocked => {
            return Some(format!(
                "Ready for review without a preview: {}.",
                clause(if p.why.is_empty() {
                    "its preview couldn't be started"
                } else {
                    &p.why
                })
            ));
        }
        _ => {}
    }
    if !i.checks_passed {
        return None;
    }
    Some(format!("Ready for review: {}.", on.join(", ")))
}

/// The line: "Waiting on: …. Ready for review: …." Empty when nothing is
/// known about the pull request.
pub fn line(i: &Inputs) -> String {
    [waiting(i), readiness(i)]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::merge_standing::{decide, Facts};

    fn approval_standing() -> Standing {
        decide(
            "org/web",
            &Facts {
                head: "abc1234def".into(),
                reviewer_on: true,
                own_verdict: Some(("APPROVE".into(), "abc1234def".into())),
                auto_merge: true,
                require_human_approval: true,
                ..Default::default()
            },
        )
    }

    #[test]
    fn needs_person_approval_reads_as_one_plain_line() {
        let s = approval_standing();
        assert_eq!(s.code, "needs_person_approval");
        let p = Preview {
            stage: Stage::Checked,
            ..Default::default()
        };
        let l = line(&Inputs {
            pr: 42,
            standing: Some(&s),
            hold: None,
            preview: Some(&p),
            checks_passed: true,
        });
        assert_eq!(
            l,
            "Needs 1 approval from a person (repo rule) on #42. Ready for review: checks passed, preview checked."
        );
    }

    #[test]
    fn a_preview_still_deploying_is_not_called_ready() {
        let s = approval_standing();
        let p = Preview {
            stage: Stage::Deploying,
            ..Default::default()
        };
        let l = line(&Inputs {
            pr: 42,
            standing: Some(&s),
            preview: Some(&p),
            checks_passed: true,
            ..Default::default()
        });
        assert!(
            l.ends_with("Not ready for review yet: preview deploying."),
            "{l}"
        );
        assert!(!l.contains("Ready for review:"));
    }

    #[test]
    fn a_preview_held_for_an_environment_approval_is_not_called_ready() {
        let s = approval_standing();
        let p = Preview {
            stage: Stage::Approval,
            ..Default::default()
        };
        let l = line(&Inputs {
            pr: 42,
            standing: Some(&s),
            preview: Some(&p),
            checks_passed: true,
            ..Default::default()
        });
        assert!(
            l.ends_with("Not ready for review yet: preview waiting for an approval."),
            "{l}"
        );
        assert!(!l.contains("Ready for review:"));
    }

    #[test]
    fn a_draft_hold_comes_first() {
        let h = DraftHold::new(
            Kind::Waiting,
            vec![crate::draft_hold::Reason::new(
                "The preview checks are running",
                "",
            )],
            7,
            "",
        )
        .unwrap();
        let l = line(&Inputs {
            pr: 7,
            hold: Some(&h),
            checks_passed: true,
            ..Default::default()
        });
        assert_eq!(
            l,
            "Waiting on: the preview checks are running on #7 (CoderHelm checks again by itself and marks it ready)."
        );
    }

    /// Every standing and hold: the line names a person exactly when the
    /// state the run page's "Needs a person" reads says so, and never says
    /// a person and "nothing needed" at once.
    #[test]
    fn the_line_and_the_needs_a_person_badge_come_from_one_state() {
        use crate::draft_hold::Reason;
        let head = "abc1234def";
        let base = Facts {
            head: head.into(),
            reviewer_on: true,
            own_verdict: Some(("APPROVE".into(), head.into())),
            auto_merge: true,
            ..Default::default()
        };
        let mut all = vec![base.clone()];
        for k in 0..12 {
            let mut f = base.clone();
            match k {
                0 => f.own_verdict = Some(("REQUEST_CHANGES".into(), head.into())),
                1 => {
                    f.own_verdict = Some(("REQUEST_CHANGES".into(), head.into()));
                    f.working = true
                }
                2 => f.require_human_approval = true,
                3 => f.blocked_by_rules = true,
                4 => {
                    f.blocked_by_rules = true;
                    f.approvals_required = 1
                }
                5 => f.auto_merge = false,
                6 => f.plan_owed = vec!["acme/bookstore-api".into()],
                7 => {
                    f.plan_person = crate::person_only::admit(
                        crate::person_only::Want::Grant(crate::person_only::Grantor::OrgOwner),
                        "Grant the CoderHelm GitHub app write access to acme/bookstore-api",
                    )
                    .ok()
                }
                8 => f.conflict = true,
                9 => f.failing = vec!["unit".into()],
                10 => f.merged = true,
                _ => f.own_verdict = None,
            }
            all.push(f);
        }
        for f in &all {
            let s = decide("acme/bookstore-infra", f);
            let l = line(&Inputs {
                pr: 41,
                standing: Some(&s),
                checks_passed: true,
                ..Default::default()
            });
            assert_eq!(names_a_person(&l), s.needs_person, "{}: {l}", s.code);
            assert!(
                !(l.to_lowercase().contains("a person") && !s.needs_person),
                "{}: {l}",
                s.code
            );
            assert_eq!(crate::rendered::person_text(&l), None, "{}: {l}", s.code);
        }
        // A held draft names a person only for a person-only reason.
        let own = DraftHold::new(
            Kind::Held,
            vec![Reason::new("The security audit didn't run", "")],
            41,
            "",
        )
        .unwrap();
        let l = line(&Inputs {
            pr: 41,
            hold: Some(&own),
            ..Default::default()
        });
        assert_eq!(names_a_person(&l), own.needs_person(), "{l}");
        assert!(!names_a_person(&l), "{l}");
    }

    #[test]
    fn a_repo_rule_approval_reads_exactly_that() {
        let s = decide(
            "acme/bookstore-infra",
            &Facts {
                head: "abc1234def".into(),
                reviewer_on: true,
                own_verdict: Some(("APPROVE".into(), "abc1234def".into())),
                auto_merge: true,
                blocked_by_rules: true,
                approvals_required: 1,
                ..Default::default()
            },
        );
        let l = line(&Inputs {
            pr: 41,
            standing: Some(&s),
            ..Default::default()
        });
        assert_eq!(l, "Needs 1 approval from a person (repo rule) on #41.");
    }

    #[test]
    fn own_review_changes_never_read_as_a_persons_wait() {
        let s = decide(
            "acme/bookstore-infra",
            &Facts {
                head: "abc1234def".into(),
                reviewer_on: true,
                own_verdict: Some(("REQUEST_CHANGES".into(), "abc1234def".into())),
                auto_merge: true,
                require_human_approval: true,
                ..Default::default()
            },
        );
        let l = line(&Inputs {
            pr: 41,
            standing: Some(&s),
            ..Default::default()
        });
        assert!(
            !l.contains("a person") && !l.contains("could not make"),
            "{l}"
        );
        assert!(l.starts_with("Waiting on: CoderHelm"), "{l}");
        assert!(!l.contains("next fix round"), "{l}");
    }

    #[test]
    fn nothing_known_says_nothing() {
        assert_eq!(line(&Inputs::default()), "");
    }
}
