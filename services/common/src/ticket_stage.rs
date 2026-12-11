//! Where one ticket stands, worked out one way for every page: Navigator and
//! For you must say the same of the same ticket.
//!
//! Its pull requests say more than its run, and its run says more than Jira.
//! Jira has three kinds of status only ("to do", "in progress", "done"), so a
//! status in progress is told apart by its name: one that is about checking
//! the work ("QA", "Code review") is in review.

use crate::course_model::Stage;

/// Words in a status name that say the work is being checked, not made.
const CHECKING: [&str; 12] = [
    "review",
    "reviewing",
    "qa",
    "test",
    "testing",
    "uat",
    "verify",
    "verifying",
    "verification",
    "validate",
    "validating",
    "validation",
];

/// Whether a Jira status in progress means the work is being checked.
pub fn checks_the_work(status: &str) -> bool {
    status
        .split(|c: char| !c.is_alphanumeric())
        .any(|w| CHECKING.contains(&w.to_lowercase().as_str()))
}

/// Whether a run in this state is going, or paused on something.
pub fn run_is_active(state: &str) -> bool {
    matches!(
        state,
        "pending"
            | "queued"
            | "running"
            | "awaiting_ci"
            | "awaiting_setup"
            | "needs_input"
            | "needs_outside_change"
    )
}

/// What is known of a ticket's work besides Jira.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Work {
    /// A pull request of it is open and not a draft.
    pub pr_open: bool,
    /// A pull request of it is a draft.
    pub pr_draft: bool,
    pub pr_merged: bool,
    pub in_production: bool,
    /// Its newest run waits to be started.
    pub run_ready: bool,
    /// Its newest run is going, or paused on a question.
    pub run_active: bool,
}

/// The stage of one ticket, from its work and Jira's `category` (`new`,
/// `indeterminate` or `done`) and status name.
pub fn stage_of(category: &str, status: &str, w: Work) -> Stage {
    if w.pr_open {
        return Stage::InReview;
    }
    if w.pr_draft {
        return Stage::Building;
    }
    if w.pr_merged {
        return if w.in_production {
            Stage::Deployed
        } else {
            Stage::Merged
        };
    }
    if w.run_ready {
        return Stage::Ready;
    }
    if w.run_active {
        return Stage::Building;
    }
    match category {
        // Nothing is open, merged or running: done without code, even when a
        // pull request was closed unmerged or a run ended.
        "done" => Stage::DoneNoCode,
        "indeterminate" if checks_the_work(status) => Stage::InReview,
        "indeterminate" => Stage::Building,
        _ => Stage::ToPlan,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_status_about_checking_the_work_is_in_review_and_any_other_is_in_progress() {
        let none = Work::default();
        for s in [
            "QA",
            "In QA",
            "Code Review",
            "In review",
            "Ready for test",
            "UAT",
        ] {
            assert_eq!(stage_of("indeterminate", s, none), Stage::InReview, "{s}");
        }
        for s in ["In Progress", "Blocked", "Latest build", "Contest setup"] {
            assert_eq!(stage_of("indeterminate", s, none), Stage::Building, "{s}");
        }
        // The name counts only while Jira says it is in progress.
        assert_eq!(stage_of("new", "Ready for review", none), Stage::ToPlan);
        assert_eq!(stage_of("done", "QA passed", none), Stage::DoneNoCode);
    }

    #[test]
    fn pull_requests_say_more_than_a_run_and_a_run_more_than_jira() {
        let w = |f: fn(&mut Work)| {
            let mut w = Work::default();
            f(&mut w);
            w
        };
        let at = |x| stage_of("indeterminate", "QA", x);
        assert_eq!(at(w(|w| w.pr_draft = true)), Stage::Building);
        assert_eq!(at(w(|w| w.run_active = true)), Stage::Building);
        assert_eq!(at(w(|w| w.run_ready = true)), Stage::Ready);
        assert_eq!(at(w(|w| w.pr_merged = true)), Stage::Merged);
        let open = w(|w| {
            w.pr_open = true;
            w.run_active = true;
            w.pr_merged = true;
        });
        assert_eq!(stage_of("done", "Done", open), Stage::InReview);
    }
}
