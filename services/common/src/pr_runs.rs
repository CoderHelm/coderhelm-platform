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
    /// CI went green only after a rerun, with no fix (`ci_flaky`, a BOOL).
    pub flaky: bool,
    pub cost_usd: f64,
    /// New input plus output tokens (`tokens_in` + `tokens_out`).
    pub tokens: u64,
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
        // Written as a BOOL (`ci_flaky = :yes`, `:yes` = true); a string
        // from an older writer still reads.
        flaky: item.get("ci_flaky").is_some_and(|v| {
            v.as_bool().copied().unwrap_or(false)
                || v.as_s().is_ok_and(|x| matches!(x.as_str(), "yes" | "true"))
        }),
        cost_usd: n(item, "cost_usd").max(0.0),
        tokens: (n(item, "tokens_in").max(0.0) + n(item, "tokens_out").max(0.0)) as u64,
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

/// Whether a run is over: ended for good, or taken over by a later run.
pub fn is_over(f: &RunFacts) -> bool {
    crate::run_ending::is_ending(&f.status) || f.status == st::ARCHIVED
}

/// A pull request's runs, ready to settle: every run read and every one
/// over. `None` (a read failed, a run is missing, or one is still working)
/// leaves the row for a later night, so a partial cost or an early end
/// state is never stored for good.
pub fn complete(reads: Vec<Option<RunFacts>>) -> Option<Vec<RunFacts>> {
    let facts: Vec<RunFacts> = reads.into_iter().collect::<Option<_>>()?;
    (!facts.is_empty() && facts.iter().all(is_over)).then_some(facts)
}

/// The runs read for a pull request's ids, in id order: a run id with no
/// read item is `None`, so `complete` sees what is missing.
pub fn by_id(run_ids: &[String], found: Vec<RunFacts>) -> Vec<Option<RunFacts>> {
    run_ids
        .iter()
        .map(|id| found.iter().find(|f| &f.run_id == id).cloned())
        .collect()
}

/// The outcome of a pull request's runs (the last one that ended), and
/// their cost together.
pub fn of_runs(runs: &[RunFacts]) -> (Option<(&'static str, String)>, f64) {
    let cost = runs.iter().map(|r| r.cost_usd).sum();
    let mut ended: Vec<&RunFacts> = runs.iter().filter(|r| outcome(r).is_some()).collect();
    ended.sort_by(|a, b| a.updated_at.cmp(&b.updated_at));
    (ended.last().and_then(|r| outcome(r)), cost)
}

/// The new input plus output tokens of a pull request's runs together.
pub fn tokens_of_runs(runs: &[RunFacts]) -> u64 {
    runs.iter().map(|r| r.tokens).sum()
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
    fn a_run_not_read_at_close_leaves_the_row_for_the_reconcile() {
        let ended = |id: &str, cost: f64| RunFacts {
            run_id: id.into(),
            cost_usd: cost,
            ..f(
                st::ALL
                    .iter()
                    .copied()
                    .find(|x| crate::run_ending::is_ending(x) && *x != st::RETRIED)
                    .unwrap(),
                "done",
                "merged",
            )
        };
        let ids = vec!["r1".to_string(), "r2".to_string()];
        // Both read and over: settled, the cost over both.
        let both = complete(by_id(&ids, vec![ended("r2", 2.0), ended("r1", 1.0)]));
        assert_eq!(both.map(|v| of_runs(&v).1), Some(3.0));
        // One not read (a failed batch, another team's row): not settled.
        assert!(complete(by_id(&ids, vec![ended("r1", 1.0)])).is_none());
        // One still working at close: not settled, no early outcome.
        let working = RunFacts {
            run_id: "r2".into(),
            ..f("running", "", "")
        };
        assert!(complete(by_id(&ids, vec![ended("r1", 1.0), working])).is_none());
    }

    #[test]
    fn a_row_settles_only_once_every_run_is_read_and_over() {
        let done = || {
            f(
                st::ALL
                    .iter()
                    .copied()
                    .find(|x| crate::run_ending::is_ending(x) && *x != st::RETRIED)
                    .unwrap(),
                "done",
                "merged",
            )
        };
        let cheap = RunFacts {
            cost_usd: 1.0,
            ..done()
        };
        let dear = RunFacts {
            cost_usd: 3.0,
            ..done()
        };
        assert_eq!(
            complete(vec![Some(cheap.clone()), Some(dear.clone())]).map(|v| of_runs(&v).1),
            Some(4.0)
        );
        // A read that failed or a run not found: not settled, nothing partial.
        assert!(complete(vec![Some(cheap.clone()), None]).is_none());
        // A run still working.
        assert!(complete(vec![Some(cheap), Some(f("running", "", ""))]).is_none());
        assert!(complete(vec![]).is_none());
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
    fn a_run_stored_green_only_after_a_rerun_reads_as_rerun_only() {
        use aws_sdk_dynamodb::types::AttributeValue as A;
        // The item as the worker writes it: `ci_flaky` a BOOL, no fix pushed.
        let ending = std::collections::HashMap::from([
            ("kind".to_string(), A::S("done".into())),
            ("reason".to_string(), A::S("merged".into())),
        ]);
        let mut item: Item = Item::from([
            ("run_id".to_string(), A::S("run-7".into())),
            ("status".to_string(), A::S("merged".into())),
            ("ci_flaky".to_string(), A::Bool(true)),
            ("ci_fix_commits".to_string(), A::N("0".into())),
            ("cost_usd".to_string(), A::N("1.25".into())),
            (crate::run_ending::FIELD_ENDING.to_string(), A::M(ending)),
        ]);
        let f = facts_of(&item);
        assert!(f.flaky);
        assert_eq!(outcome(&f).unwrap().0, "rerun_only");
        // A fix pushed wins over the rerun; no flag reads first try.
        item.insert("ci_fix_commits".into(), A::N("2".into()));
        assert_eq!(outcome(&facts_of(&item)).unwrap().0, "after_fixes");
        item.insert("ci_fix_commits".into(), A::N("0".into()));
        item.insert("ci_flaky".into(), A::Bool(false));
        assert_eq!(outcome(&facts_of(&item)).unwrap().0, "first_try");
        // An older string value still reads.
        item.insert("ci_flaky".into(), A::S("true".into()));
        assert!(facts_of(&item).flaky);
    }

    #[test]
    fn the_last_ended_run_decides_and_every_run_costs() {
        let mut a = f("retried", "", "");
        a.cost_usd = 1.25;
        a.updated_at = "2026-01-05T10:00:00Z".into();
        let mut b = f("completed", "done", "pr");
        b.cost_usd = 0.75;
        b.updated_at = "2026-01-05T12:00:00Z".into();
        a.tokens = 300_000;
        b.tokens = 120_000;
        assert_eq!(tokens_of_runs(&[a.clone(), b.clone()]), 420_000);
        let (o, cost) = of_runs(&[a, b]);
        assert_eq!(o.unwrap().0, "first_try");
        assert!((cost - 2.0).abs() < 1e-9);
    }

    #[test]
    fn a_runs_tokens_are_new_input_plus_output() {
        use aws_sdk_dynamodb::types::AttributeValue as A;
        let item: Item = [
            ("tokens_in".to_string(), A::N("41000".into())),
            ("tokens_out".to_string(), A::N("9000".into())),
            ("cache_read_tokens".to_string(), A::N("900000".into())),
        ]
        .into_iter()
        .collect();
        assert_eq!(facts_of(&item).tokens, 50_000);
    }
}
