//! Which executor takes each round after a pull request exists.
//!
//! A fix keeps the run, as today: review fixes, human review rounds and CI
//! fixes are rounds of the same run. Before each round the router chooses
//! where it runs, and the round then claims a fresh lease (a new epoch and
//! a new run token). Mechanical rounds never go to a machine: a flaky
//! rerun is an API call, a merge code can make alone is made on the server,
//! and a rebase follows the force-push rules there. Lines both sides changed
//! are a code round (`RoundKind::Conflict`), as a fix is. Everything after a round (landing its commit, the pull request
//! sections, the merge gate, Learning) stays on the server.
//!
//! For a code round, in order: the team's `fix_rounds` policy, the
//! person's "Fix my PRs on my machine" choice, the daily caps (3 local
//! rounds per pull request, 10 per person, by default; the rest go to the
//! cloud so nobody can drain a teammate's plan with comments), the standing
//! of who asked (a comment counts only from someone with write access or a
//! linked team member), and then the assignee rule of [`super::route`],
//! read at the time of the round.

use runner_api::machines::{FixChoice, RouteReason};
use runner_api::policy::{FixRounds, LocalRunsPolicy};
use runner_api::run::RoundKind;

/// Every kind of round after the first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Round {
    /// A code round (review fix, human review, CI fix, an answer, a
    /// continuation).
    Code(RoundKind),
    /// Rerunning a flaky check: an API call.
    FlakyRerun,
    /// A merge code can make alone: on the server.
    Conflict,
    /// Bringing the branch up to date: git with force-push rules.
    Rebase,
}

/// What the router reads beyond [`super::route::Input`].
#[derive(Debug, Clone, Default)]
pub struct FixInput {
    /// Local rounds on this pull request today, and this person's.
    pub pr_rounds_today: u32,
    pub person_rounds_today: u32,
    /// The feedback came from someone with write access or a linked
    /// member (always true for CoderHelm's own reviewer and for CI).
    pub asker_has_standing: bool,
    /// The person's machine says they were active in the last 15 minutes.
    pub person_active: bool,
}

/// `None`: the round may go on to the assignee rule. `Some(reason)`: the
/// cloud, for this reason.
pub fn cloud_reason(
    round: Round,
    policy: &LocalRunsPolicy,
    choice: FixChoice,
    i: &FixInput,
) -> Option<RouteReason> {
    let kind = match round {
        Round::FlakyRerun | Round::Conflict | Round::Rebase => {
            return Some(RouteReason::RoundCloudOnly)
        }
        Round::Code(k) => k,
    };
    let is_fix = matches!(
        kind,
        RoundKind::ReviewFix | RoundKind::HumanReview | RoundKind::CiFix | RoundKind::Conflict
    );
    if is_fix {
        if policy.fix_rounds == FixRounds::CloudOnly {
            return Some(RouteReason::RoundCloudOnly);
        }
        match choice {
            FixChoice::Never => return Some(RouteReason::RoundCloudOnly),
            FixChoice::WhileActive if !i.person_active => return Some(RouteReason::RoundCloudOnly),
            _ => {}
        }
        if i.pr_rounds_today >= policy.max_fix_rounds_per_pr_day
            || i.person_rounds_today >= policy.max_fix_rounds_per_person_day
        {
            return Some(RouteReason::RoundCap);
        }
        if !i.asker_has_standing {
            return Some(RouteReason::PolicyDenied);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ok() -> FixInput {
        FixInput {
            asker_has_standing: true,
            person_active: true,
            ..Default::default()
        }
    }

    #[test]
    fn mechanical_rounds_stay_on_the_server() {
        let p = LocalRunsPolicy::default();
        for r in [Round::FlakyRerun, Round::Conflict, Round::Rebase] {
            assert_eq!(
                cloud_reason(r, &p, FixChoice::Always, &ok()),
                Some(RouteReason::RoundCloudOnly)
            );
        }
    }

    #[test]
    fn code_rounds_follow_policy_choice_caps_and_standing() {
        let p = LocalRunsPolicy::default();
        let fix = Round::Code(RoundKind::HumanReview);
        assert_eq!(cloud_reason(fix, &p, FixChoice::Always, &ok()), None);
        let cloud_only = LocalRunsPolicy {
            fix_rounds: FixRounds::CloudOnly,
            ..Default::default()
        };
        assert_eq!(
            cloud_reason(fix, &cloud_only, FixChoice::Always, &ok()),
            Some(RouteReason::RoundCloudOnly)
        );
        assert!(cloud_reason(fix, &p, FixChoice::Never, &ok()).is_some());
        let idle = FixInput {
            person_active: false,
            ..ok()
        };
        assert!(cloud_reason(fix, &p, FixChoice::WhileActive, &idle).is_some());
        assert_eq!(cloud_reason(fix, &p, FixChoice::WhileActive, &ok()), None);
        let capped = FixInput {
            pr_rounds_today: 3,
            ..ok()
        };
        assert_eq!(
            cloud_reason(fix, &p, FixChoice::Always, &capped),
            Some(RouteReason::RoundCap)
        );
        let person_capped = FixInput {
            person_rounds_today: 10,
            ..ok()
        };
        assert_eq!(
            cloud_reason(fix, &p, FixChoice::Always, &person_capped),
            Some(RouteReason::RoundCap)
        );
        let outsider = FixInput {
            asker_has_standing: false,
            ..ok()
        };
        assert_eq!(
            cloud_reason(fix, &p, FixChoice::Always, &outsider),
            Some(RouteReason::PolicyDenied)
        );
        // An answer or a continuation isn't a fix round: no caps.
        assert_eq!(
            cloud_reason(
                Round::Code(RoundKind::Answer),
                &cloud_only,
                FixChoice::Never,
                &capped
            ),
            None
        );
    }
}
