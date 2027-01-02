//! A nightly replay of the waits that once outlived their runs, against
//! the code as it is now.
//!
//! Every shape in [`CORPUS`] is a run that rested on a wait past its
//! deadline (invented here, from the kinds of run that did): checks named
//! as running on a finished run, a hold for a proof nothing required, a
//! conflict, a review asking for changes, an approval and a question
//! nobody answered. [`replay`] runs one through the current sweep and
//! deadline code and says whether the wait ends: settled (released,
//! never made, or the team told) or hangs. A hang fails the nightly run
//! (`.github/workflows/wait-replay.yml`) and opens a `release-blocker`
//! issue, which holds promotion of any release until it is closed; the
//! same test runs with every pull request's incident regressions, and
//! before any beta is cut (`.github/workflows/auto-release.yml`).
//!
//! The same [`replay`] also runs inside each install every night over its
//! own recent runs that waited past their deadline (`worker::passes::
//! wait_replay`), from the facts recorded on each run. The result,
//! [`ReplayResult`], is kept in the install and shown to admins on the
//! open waits page. Nothing about a real run leaves the install.

use crate::ci_watch::Wait;
use crate::draft_hold::Kind;
use crate::wait_deadline::{after, code_of, deadline_secs, next, track, Step};
use crate::wait_model::{hold, spec, stale_waits, Refused, Required, RunWaits, StaleWait, ENDED};

/// One run that waited, as it rests.
#[derive(Debug, Clone)]
pub struct Shape<'a> {
    pub name: &'a str,
    pub status: &'a str,
    pub ci_last: &'a str,
    /// Checks named as running on the run's record.
    pub ci_wait: bool,
    /// A draft hold, and whether the fact that would make it required is true.
    pub hold: Option<bool>,
    /// The merge standing's JSON code on the run, when it has one.
    pub standing: &'a str,
}

/// What came of a replay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    /// The wait ends; how.
    Settled(String),
    /// The wait would still be there.
    Hangs(String),
}

/// Days of steps a replay follows before it calls a wait a hang.
const DAYS: i64 = 30;

pub fn replay(s: &Shape<'_>) -> Verdict {
    let ended = ENDED.contains(&s.status);
    let wait = Wait {
        head: "abc".into(),
        pending: vec!["Plan (in_progress)".into()],
        since: 1_000,
        ..Wait::default()
    };
    let waits = RunWaits {
        status: s.status.into(),
        ci_last: s.ci_last.into(),
        updated: 2_000,
        ci_wait: s.ci_wait.then(|| wait.clone()),
        has_hold: s.hold.is_some(),
        settled: false,
    };
    let stale = stale_waits(&waits);
    let mut how: Vec<String> = Vec::new();
    if s.ci_wait {
        let released = stale.iter().any(|w| matches!(w, StaleWait::CiWait(_)));
        let live = !ended && s.ci_last != "passed";
        if released {
            how.push("check wait released".into());
        } else if !live {
            return Verdict::Hangs("a check wait stays on a run that is not running checks".into());
        }
    }
    if let Some(required) = s.hold {
        if ended {
            if !stale.iter().any(|w| matches!(w, StaleWait::Hold(_))) {
                return Verdict::Hangs("a hold stays on a run that ended".into());
            }
            how.push("hold released".into());
        } else {
            let made = hold(spec(
                Kind::Waiting,
                vec![crate::draft_hold::Reason::new(
                    "the proof is outstanding",
                    "",
                )],
                1,
                "",
                Required::fact("e2e_required", required),
            ));
            match made {
                Err(Refused::NotRequired(_)) => how.push("hold never made".into()),
                Ok(h) if !h.wake.is_empty() && !h.deadline.is_empty() => {
                    how.push("hold has a wake and a deadline".into())
                }
                _ => return Verdict::Hangs("a hold is made with no wake or no deadline".into()),
            }
        }
    }
    if let Some(code) = code_of(s.status, &standing_json(s.standing)) {
        let limit = match deadline_secs(&code) {
            Some(l) => l,
            None => return Verdict::Hangs(format!("{code} has no deadline")),
        };
        let mut e = track(None, &code, 0);
        let mut now = 0;
        let mut told = false;
        while now < DAYS * 24 * 3600 {
            now += limit;
            let step = next(&e, now);
            told |= step == Step::HandToTeam;
            e = after(&e, &step, now);
        }
        if !told {
            return Verdict::Hangs(format!("{code} is never handed to the team"));
        }
        how.push(format!("{code}: the team is told"));
    }
    if how.is_empty() {
        return Verdict::Settled("nothing waits".into());
    }
    Verdict::Settled(how.join(", "))
}

fn standing_json(code: &str) -> String {
    if code.is_empty() {
        return String::new();
    }
    format!(r#"{{"code":"{code}","text":"","next":"","needs_person":false}}"#)
}

/// One real run a replay found would still hang.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Hang {
    pub run_id: String,
    pub title: String,
    pub why: String,
}

/// What a night's replay of an install's own runs found, kept in the
/// install and shown on the open waits page.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ReplayResult {
    /// When it ran (epoch seconds).
    pub at: i64,
    /// Runs that waited past their deadline and were replayed.
    pub replayed: usize,
    /// How many of them end under the current rules.
    pub settled: usize,
    /// The ones that would still hang.
    pub hangs: Vec<Hang>,
}

impl ReplayResult {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    pub fn from_json(s: &str) -> Option<ReplayResult> {
        serde_json::from_str(s).ok()
    }
}

/// Replays real runs' recorded facts: `(run id, title, shape)` each.
/// Never reads anything but the facts it is given.
pub fn replay_runs<'a>(
    now: i64,
    runs: impl IntoIterator<Item = (&'a str, &'a str, Shape<'a>)>,
) -> ReplayResult {
    let mut out = ReplayResult {
        at: now,
        ..ReplayResult::default()
    };
    for (run_id, title, shape) in runs {
        out.replayed += 1;
        match replay(&shape) {
            Verdict::Settled(_) => out.settled += 1,
            Verdict::Hangs(why) => out.hangs.push(Hang {
                run_id: run_id.to_string(),
                title: title.to_string(),
                why,
            }),
        }
    }
    out.hangs.sort_by(|a, b| a.run_id.cmp(&b.run_id));
    out
}

/// The kinds of run that waited, as shapes (invented).
pub const CORPUS: &[Shape<'static>] = &[
    Shape {
        name: "a run that finished green still names two checks as running",
        status: "completed",
        ci_last: "passed",
        ci_wait: true,
        hold: None,
        standing: "",
    },
    Shape {
        name: "a draft held for a proof nothing required",
        status: "completed",
        ci_last: "passed",
        ci_wait: false,
        hold: Some(false),
        standing: "",
    },
    Shape {
        name: "a hold left on a run that merged",
        status: "merged",
        ci_last: "passed",
        ci_wait: true,
        hold: Some(true),
        standing: "",
    },
    Shape {
        name: "a finished run on a pull request in conflict",
        status: "completed",
        ci_last: "passed",
        ci_wait: false,
        hold: None,
        standing: "conflict",
    },
    Shape {
        name: "a review asking for changes nobody acts on",
        status: "completed",
        ci_last: "passed",
        ci_wait: false,
        hold: None,
        standing: "review_changes_requested",
    },
    Shape {
        name: "an approval nobody gives",
        status: "completed",
        ci_last: "passed",
        ci_wait: false,
        hold: None,
        standing: "needs_person_approval",
    },
    Shape {
        name: "a question nobody answers",
        status: "needs_input",
        ci_last: "",
        ci_wait: false,
        hold: None,
        standing: "",
    },
    Shape {
        name: "the team's rule keeps auto-merge off",
        status: "completed",
        ci_last: "passed",
        ci_wait: false,
        hold: None,
        standing: "auto_merge_off",
    },
    Shape {
        name: "a check that waits on something outside the code",
        status: "completed",
        ci_last: "failed",
        ci_wait: false,
        hold: None,
        standing: crate::outside_cause::CODE,
    },
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_shape_in_the_corpus_hangs() {
        let hung: Vec<_> = CORPUS
            .iter()
            .filter_map(|s| match replay(s) {
                Verdict::Hangs(why) => Some(format!("{}: {why}", s.name)),
                Verdict::Settled(_) => None,
            })
            .collect();
        assert!(hung.is_empty(), "waits that would still hang: {hung:#?}");
    }

    #[test]
    fn a_wait_the_rules_cannot_end_is_called_a_hang() {
        // A check wait on a run that says it awaits CI while its last
        // result is green: no rule releases it and no check is running.
        let stuck = Shape {
            name: "x",
            status: "awaiting_ci",
            ci_last: "passed",
            ci_wait: true,
            hold: None,
            standing: "",
        };
        assert!(matches!(replay(&stuck), Verdict::Hangs(_)));
    }

    #[test]
    fn real_runs_are_counted_and_the_hangs_named() {
        let stuck = Shape {
            name: "x",
            status: "awaiting_ci",
            ci_last: "passed",
            ci_wait: true,
            hold: None,
            standing: "",
        };
        let fine = Shape {
            name: "y",
            status: "completed",
            ci_last: "passed",
            ci_wait: true,
            hold: None,
            standing: "",
        };
        let r = replay_runs(
            99,
            [("r2", "Fix the form", stuck), ("r1", "Add limits", fine)],
        );
        assert_eq!((r.replayed, r.settled, r.hangs.len()), (2, 1, 1));
        assert_eq!(r.hangs[0].run_id, "r2");
        assert_eq!(ReplayResult::from_json(&r.to_json()), Some(r));
    }
}
