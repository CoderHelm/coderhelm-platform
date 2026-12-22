//! Every way a run can end with work left, in one table: the ending's code
//! (as the run record keeps it), who acts next, and what a person reads.
//!
//! A run ended "taking another route" while it stopped, told people their
//! maintainers were alerted, and asked them for a fix CoderHelm could make:
//! each ending was written where it happened, in its own words. Now the
//! writers' codes are listed here, and a test in each service fails when
//! one of its endings is missing ([`of`]): a new ending is decided here,
//! once, before it can ship.

/// Who acts after an ending.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Next {
    /// CoderHelm goes on by itself: a step is scheduled, or new evidence (a
    /// push, a comment, CI's result) starts one. Said only when it does.
    CoderHelm,
    /// A person, for the step named in [`Ending::says`].
    Person,
    /// Nobody: the work is delivered, or a person chose this ending.
    Nobody,
}

/// One ending.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ending {
    /// The code the run record keeps (`ci_end`, a guard trip, a stop).
    pub code: &'static str,
    pub next: Next,
    /// What a person reads, in one plain sentence (the writer adds the
    /// specifics: the check, its error, what was tried).
    pub says: &'static str,
}

const fn e(code: &'static str, next: Next, says: &'static str) -> Ending {
    Ending { code, next, says }
}

/// The table.
pub const ENDINGS: &[Ending] = &[
    // The CI fix loop (`ci_end`).
    e(
        "budget",
        Next::Person,
        "CoderHelm stopped at its ceiling of automatic fixes for this pull request after its \
         last fixes stopped moving CI's result. Retry goes on from there.",
    ),
    e(
        "stalled",
        Next::Person,
        "The same failure came back after each really different fix CoderHelm pushed. Each fix \
         and CI's answer to it are on the pull request.",
    ),
    e(
        "no_change",
        Next::Person,
        "CoderHelm's fix round read the failure and found nothing to change on this branch, \
         and said why.",
    ),
    e(
        "no_progress",
        Next::Person,
        "CoderHelm's last fixes left the code as an earlier fix had it, so another push would \
         repeat itself.",
    ),
    e(
        "fix_held",
        Next::CoderHelm,
        "CoderHelm made a fix that isn't pushed, and said why. It is kept, and Retry goes on \
         from it.",
    ),
    e(
        "fix_error",
        Next::Person,
        "CoderHelm's fix round met the same fault after every way around it. Retry goes on \
         from where it stopped.",
    ),
    e(
        "red_on_base",
        Next::Nobody,
        "The failing checks fail on the base branch too: not this change's. The pull request \
         is delivered.",
    ),
    e(
        "unrelated_test",
        Next::CoderHelm,
        "The failing test fails for a reason outside this change; CoderHelm fixes it in a \
         pull request of its own.",
    ),
    e(
        "awaits_content",
        Next::Person,
        "The failing test waits on content only a person can add, named before merge.",
    ),
    e(
        "needs_outside",
        Next::Person,
        "The failing check waits on a change outside this repository, named before merge.",
    ),
    e(
        "needs_permission",
        Next::Person,
        "The failing check needs a GitHub permission the app lacks, named with how to grant it.",
    ),
    // The run guard (`run_guard::Trip::code`).
    e(
        "converged_with_open_items",
        Next::CoderHelm,
        "CoderHelm shipped the work with what is still open listed; CI's result or a comment \
         starts its next round.",
    ),
    e(
        "continuations",
        Next::CoderHelm,
        "CoderHelm shipped what is done with the tasks it couldn't finish deferred and why; \
         CI's result or a comment starts its next round.",
    ),
    e(
        "pass_transitions",
        Next::Person,
        "CoderHelm stopped: it moved between steps with no task finished, no fewer findings \
         and no green CI. Everything it did is on the draft pull request.",
    ),
    e(
        "spend",
        Next::Person,
        "CoderHelm stopped: it used about five full steps of tokens with no task finished, no \
         fewer findings and no green CI. Everything it did is on the draft pull request.",
    ),
    // A run's stop (`run_ending::Stop`).
    e(
        "red_ci",
        Next::Person,
        "CI is failing: the check, its error, what CoderHelm tried and what happens next.",
    ),
    e(
        "review_open",
        Next::Person,
        "CoderHelm's own review still asks for changes after every approach.",
    ),
    e(
        "guard",
        Next::Person,
        "CoderHelm's run guard stopped the run, with nothing to ship.",
    ),
    e("cancelled", Next::Nobody, "A person cancelled the run."),
    e("closed", Next::Nobody, "The run was closed, with why."),
    e("superseded", Next::Nobody, "Another run took over."),
    e(
        "sibling_lost",
        Next::Nobody,
        "The other attempt of the pair was kept.",
    ),
    e(
        "ending_unproven",
        Next::Person,
        "An ending was asked for without its evidence: what was missing.",
    ),
];

/// The ending for `code`. `None` for a code nobody decided: each service's
/// test fails on that.
pub fn of(code: &str) -> Option<&'static Ending> {
    ENDINGS.iter().find(|e| e.code == code)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_ending_is_listed_once_and_says_who_acts() {
        for (i, a) in ENDINGS.iter().enumerate() {
            assert!(
                ENDINGS[i + 1..].iter().all(|b| b.code != a.code),
                "{} twice",
                a.code
            );
            assert!(a.says.ends_with('.'), "{}", a.code);
            // The words a run used to stop with.
            for never in [
                "maintainers were alerted",
                "taking another route",
                "new budget",
                "http",
            ] {
                assert!(!a.says.contains(never), "{}: {never}", a.code);
            }
        }
        // "Goes on" is CoderHelm's to keep: a person is never told it
        // goes on by itself where they must act.
        for a in ENDINGS.iter().filter(|a| a.next == Next::Person) {
            assert!(!a.says.contains("by itself"), "{}", a.code);
        }
        for code in [
            crate::content_gap::CI_END,
            crate::red_reach::CI_END_OUTSIDE,
            crate::red_reach::CI_END_PERMISSION,
            crate::run_ending::GUARD_STOP,
        ] {
            assert!(of(code).is_some(), "{code}");
        }
        assert!(of("no such ending").is_none());
    }
}
