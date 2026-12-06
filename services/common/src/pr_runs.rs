//! How CoderHelm's run on a pull request ended, in exactly one of six
//! states, with the reason it stopped and what it cost, read from what the
//! run itself recorded: its status, the ending `run_ending::gate` wrote
//! (`run_ending` map: kind, reason), its CI rounds (`ci_fix_commits`,
//! `ci_flaky`) and its cost (`cost_usd`).
//!
//! Two paths write it onto the pull request's history: the pull request
//! closing (the gateway's history writer joins its runs), and the nightly
//! reconcile, for a run that ends after its pull request closed.

use crate::pr_record::Item;
use crate::run_status as st;

/// The six end states, in the order the overview lists them.
pub const OUTCOMES: [&str; 6] = [
    "first_try",
    "after_fixes",
    "rerun_only",
    "gave_up",
    "blocked",
    "stopped",
];

/// What one run recorded about how it ended.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RunFacts {
    pub run_id: String,
    pub status: String,
    /// `run_ending.kind`: `done`, `waiting` or `stopped` (empty on old runs).
    pub kind: String,
    /// `run_ending.reason`: the done, waiting or stop code.
    pub reason: String,
    pub fix_commits: u32,
    /// CI went green only after a rerun, with no fix.
    pub flaky: bool,
    pub cost_usd: f64,
    pub updated_at: String,
}

fn s(item: &Item, k: &str) -> String {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

fn n(item: &Item, k: &str) -> f64 {
    item.get(k)
        .and_then(|v| v.as_n().ok())
        .and_then(|v| v.parse().ok())
        .unwrap_or(0.0)
}

/// Pure: the facts of a runs-table item.
pub fn facts_of(item: &Item) -> RunFacts {
    let ending = item
        .get(crate::run_ending::FIELD_ENDING)
        .and_then(|v| v.as_m().ok());
    let field = |k: &str| {
        ending
            .and_then(|m| m.get(k))
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    RunFacts {
        run_id: s(item, "run_id"),
        status: s(item, "status"),
        kind: field("kind"),
        reason: field("reason"),
        fix_commits: n(item, "ci_fix_commits").max(0.0) as u32,
        flaky: matches!(s(item, "ci_flaky").as_str(), "yes" | "true"),
        cost_usd: n(item, "cost_usd").max(0.0),
        updated_at: s(item, "updated_at"),
    }
}

/// Stop codes a person chose (`run_ending::Stop::by_person`).
const BY_PERSON: [&str; 3] = ["cancelled", "closed", "superseded"];

/// Pure: the run's one end state and its stop reason; `None` while it is
/// still working, or when a later run took it over (`retried`).
pub fn outcome(f: &RunFacts) -> Option<(&'static str, String)> {
    if !crate::run_ending::is_ending(&f.status) && f.status != st::ARCHIVED {
        return None;
    }
    if f.status == st::RETRIED {
        return None;
    }
    let delivered = |f: &RunFacts| {
        if f.fix_commits > 0 {
            "after_fixes"
        } else if f.flaky {
            "rerun_only"
        } else {
            "first_try"
        }
    };
    let kind = if f.kind.is_empty() {
        // Runs from before endings were recorded: their status says it.
        match f.status.as_str() {
            st::COMPLETED | st::SUCCESS | st::MERGED | st::COVERED_BY_PR | st::NO_CHANGE => "done",
            st::NEEDS_INPUT | st::NEEDS_OUTSIDE_CHANGE => "waiting",
            st::CANCELLED | st::CLOSED | st::ARCHIVED => "stopped_by_person",
            _ => "stopped",
        }
    } else {
        f.kind.as_str()
    };
    let reason = if f.reason.is_empty() {
        f.status.clone()
    } else {
        f.reason.clone()
    };
    Some(match kind {
        "done" => (delivered(f), String::new()),
        "waiting" => ("blocked", reason),
        "stopped_by_person" => ("stopped", reason),
        _ if BY_PERSON.contains(&f.reason.as_str()) || st::ended_by_person(&f.status) => {
            ("stopped", reason)
        }
        _ => ("gave_up", reason),
    })
}

/// The outcome of a pull request's runs (the last one that ended), and
/// their cost together.
pub fn of_runs(runs: &[RunFacts]) -> (Option<(&'static str, String)>, f64) {
    let cost = runs.iter().map(|r| r.cost_usd).sum();
    let mut ended: Vec<&RunFacts> = runs.iter().filter(|r| outcome(r).is_some()).collect();
    ended.sort_by(|a, b| a.updated_at.cmp(&b.updated_at));
    (ended.last().and_then(|r| outcome(r)), cost)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn f(status: &str, kind: &str, reason: &str) -> RunFacts {
        RunFacts {
            status: status.into(),
            kind: kind.into(),
            reason: reason.into(),
            ..Default::default()
        }
    }

    #[test]
    fn every_way_a_run_ends_is_exactly_one_outcome() {
        // Every status a run can end in, with and without a recorded ending.
        for status in st::ALL {
            let ended = crate::run_ending::is_ending(status) || status == st::ARCHIVED;
            let got = outcome(&f(status, "", ""));
            if !ended || status == st::RETRIED {
                assert!(got.is_none(), "{status} hasn't ended for good");
            } else {
                let (o, _) = got.unwrap_or_else(|| panic!("{status} has no outcome"));
                assert!(OUTCOMES.contains(&o), "{status}: {o}");
            }
        }
        // Every ending kind and reason `run_ending::gate` writes.
        let done = ["pr", "merged", "no_change", "covered_by_pr", "answered"];
        let waiting = ["person", "permission", "outside_change"];
        let stopped = [
            "red_ci",
            "error:model",
            "review_open",
            "guard",
            "cancelled",
            "closed",
            "superseded",
            "ending_unproven",
        ];
        for r in done {
            assert_eq!(
                outcome(&f("completed", "done", r)).unwrap().0,
                "first_try",
                "{r}"
            );
        }
        for r in waiting {
            assert_eq!(
                outcome(&f("needs_input", "waiting", r)),
                Some(("blocked", r.to_string()))
            );
        }
        for r in stopped {
            let o = outcome(&f("failed", "stopped", r)).unwrap();
            assert_eq!(
                o.0,
                if ["cancelled", "closed", "superseded"].contains(&r) {
                    "stopped"
                } else {
                    "gave_up"
                },
                "{r}"
            );
            assert_eq!(o.1, r);
        }
    }

    #[test]
    fn fixes_and_reruns_are_told_apart() {
        let mut r = f("merged", "done", "merged");
        r.fix_commits = 2;
        assert_eq!(outcome(&r).unwrap().0, "after_fixes");
        r.fix_commits = 0;
        r.flaky = true;
        assert_eq!(
            outcome(&r).unwrap().0,
            "rerun_only",
            "green only on a rerun is flaky, not fixed"
        );
    }

    #[test]
    fn the_last_ended_run_decides_and_every_run_costs() {
        let mut a = f("retried", "", "");
        a.cost_usd = 1.25;
        a.updated_at = "2026-01-05T10:00:00Z".into();
        let mut b = f("completed", "done", "pr");
        b.cost_usd = 0.75;
        b.updated_at = "2026-01-05T12:00:00Z".into();
        let (o, cost) = of_runs(&[a, b]);
        assert_eq!(o.unwrap().0, "first_try");
        assert!((cost - 2.0).abs() < 1e-9);
    }
}
