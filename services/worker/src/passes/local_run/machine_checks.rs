//! A change the person's machine checked itself, in a fresh copy at its
//! last commit, with the commands the repository's CI runs
//! (`runner_api::recheck`).
//!
//! CoderHelm's cloud then starts no sandbox and asks no model for the
//! change: it scans it (secrets, protected paths, size: the upload gate),
//! opens the pull request with what the machine found, and the
//! repository's own CI decides. What the machine says is shown as its
//! evidence, never as a CI pass; a check no CI job covers is named on the
//! pull request.
//!
//! Two cases stay with the cloud: a runner from before the re-check sends
//! none, and a team can turn "Check again in the cloud" on.

use std::collections::BTreeSet;

use common::local_runs::api::recheck::{AskStep, Recheck, RecheckAsk, Without};
use common::local_runs::store::Tables;
use common::pr_facts::MachineCheck;
use serde::{Deserialize, Serialize};

use super::tables;
use crate::passes::checks::{CheckKind, Step};
use crate::passes::dep_fix::ProbeChecks;
use crate::passes::proof::Finding;
use crate::WorkerState;

/// The landed work's trust when its machine checked it in a fresh copy.
pub(crate) use common::local_runs::trust::FRESH_COPY as TRUST;

/// Where a run's own re-check is kept: the last landed round's.
const NAME: &str = "recheck";

/// The re-check and whose machine made it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Kept {
    pub person: String,
    pub recheck: Recheck,
}

/// What the machine is asked to run: the change's checks, each with
/// whether the repository's CI runs that kind of check.
pub(crate) fn ask(steps: &[Step], in_ci: &BTreeSet<&'static str>) -> RecheckAsk {
    RecheckAsk {
        steps: steps
            .iter()
            .map(|s| AskStep {
                label: s.label(),
                command: s.cmd.clone(),
                tests: s.kinds.contains(&CheckKind::Tests),
                in_ci: !s.kinds.is_empty() && s.kinds.iter().all(|k| in_ci.contains(k.name())),
            })
            .collect(),
    }
}

/// The ask of a round from its probed checks; none when there is nothing
/// to run.
pub(crate) fn of(probe: &ProbeChecks) -> Option<RecheckAsk> {
    (!probe.steps.is_empty()).then(|| ask(&probe.steps, &probe.ci_kinds))
}

fn key(team: &str, run: &str) -> String {
    Tables::blob_key(team, run, 0, NAME)
}

pub(crate) async fn keep(
    state: &WorkerState,
    team: &str,
    run: &str,
    kept: &Kept,
) -> Result<(), String> {
    tables(state).put_blob(&key(team, run), kept).await
}

/// The run's re-check, when its last landed round was checked on the
/// machine.
pub(crate) async fn load(state: &WorkerState, team: &str, run: &str) -> Option<Kept> {
    read(state, team, run).await.ok().flatten()
}

/// The same, or why it couldn't be read.
async fn read(state: &WorkerState, team: &str, run: &str) -> Result<Option<Kept>, String> {
    if super::land::read_text(state, team, run, "local_trust").await? != TRUST {
        return Ok(None);
    }
    tables(state).blob(&key(team, run)).await
}

/// Where one repository's re-check is kept, in a run across several.
fn repo_key(team: &str, run: &str, repo: &str) -> String {
    Tables::part_key(team, run, 0, &format!("{NAME}-{repo}"))
}

/// Keeps what one repository's landing found, in a run across several:
/// nothing when the cloud checked it.
pub(crate) async fn keep_in(
    state: &WorkerState,
    team: &str,
    run: &str,
    repo: &str,
    kept: Option<&Kept>,
) -> Result<(), String> {
    tables(state)
        .put_blob(&repo_key(team, run, repo), &kept)
        .await
}

/// The re-check of the run's work in `repo` (`owner/name`): that
/// repository's own in a run across several, else the run's. None once the
/// cloud went on with the run, in any repository: its trust is gone then.
/// None as well when it couldn't be read ([`read_in`] says so).
pub(crate) async fn load_in(
    state: &WorkerState,
    team: &str,
    run: &str,
    repo: &str,
) -> Option<Kept> {
    read_in(state, team, run, repo).await.ok().flatten()
}

/// What [`load_in`] gives, or why it couldn't be read.
pub(crate) async fn read_in(
    state: &WorkerState,
    team: &str,
    run: &str,
    repo: &str,
) -> Result<Option<Kept>, String> {
    let trust = super::land::read_text(state, team, run, "local_trust").await?;
    if trust.is_empty() {
        return Ok(None);
    }
    match tables(state).blob(&repo_key(team, run, repo)).await? {
        Some(k) => Ok(Some(k)),
        None => read(state, team, run).await,
    }
}

/// What stays open after it: a check that failed there, one no CI job
/// covers, tests that say nothing about the change.
pub(crate) fn open_items(k: &Kept) -> Vec<Finding> {
    let item = |detail: String, settle: &str, check: &str| Finding {
        point: "ci_pending".into(),
        detail,
        settle: settle.into(),
        check: check.into(),
        ..Default::default()
    };
    let mut out = Vec::new();
    for s in k.recheck.failed() {
        out.push(item(
            format!("`{}` failed on {}'s machine", s.command, k.person),
            if s.in_ci {
                "CI on this pull request decides, and CoderHelm fixes what it finds."
            } else {
                "No CI job here runs it: CoderHelm keeps the pull request from merging by itself."
            },
            &s.label,
        ));
    }
    let alone: Vec<String> = k
        .recheck
        .outside_ci()
        .iter()
        .filter(|s| !s.failed())
        .map(|s| s.label.clone())
        .collect();
    if !alone.is_empty() {
        out.push(item(
            format!(
                "No CI job in this repository checks {}, so {} ran only on {}'s machine",
                alone.join(", "),
                if alone.len() == 1 { "it" } else { "they" },
                k.person
            ),
            "A person's approval covers it before CoderHelm merges.",
            "",
        ));
    }
    if !k.recheck.reviewed {
        out.push(item(
            format!("{}'s machine didn't review the change", k.person),
            "A person's review covers it before CoderHelm merges.",
            "",
        ));
    }
    if k.recheck.without == Without::PassedToo {
        out.push(item(
            "The change's tests also pass without the change".into(),
            "They need to check the behaviour the ticket asks for.",
            "tests",
        ));
    }
    out
}

/// The machine's results as the pull request's Verification table shows
/// them, each named as that machine's.
pub(crate) fn rows(k: &Kept) -> Vec<MachineCheck> {
    let row = |what: String, passed: Option<bool>, detail: &str| MachineCheck {
        what,
        person: k.person.clone(),
        passed,
        detail: detail.into(),
    };
    let mut out: Vec<MachineCheck> = k
        .recheck
        .steps
        .iter()
        .map(|s| {
            let what = format!("`{}`", s.command);
            match (s.passed(), s.failed()) {
                (true, _) => row(what, Some(true), "in a fresh copy of the change"),
                (_, true) => row(what, Some(false), "in a fresh copy of the change"),
                _ => row(what, None, &s.not_run),
            }
        })
        .collect();
    let tests = "The change's tests, without the change".to_string();
    match k.recheck.without {
        Without::Failed => out.push(row(tests, Some(true), "they fail, as they should")),
        Without::DidntStart => out.push(row(tests, Some(true), "they can't start, as they should")),
        Without::PassedToo => out.push(row(tests, Some(false), "they pass without it too")),
        Without::NotRun => {}
    }
    let review = "Review with the team's rules, for security too".to_string();
    out.push(match k.recheck.reviewed {
        true => row(review, Some(true), ""),
        false => row(review, None, "the machine didn't review the change"),
    });
    out
}

/// The Verification lines the pull request carries.
pub(crate) fn verification(k: &Kept) -> String {
    let mut out = format!(
        "On {}'s machine, in a fresh copy of this change:\n",
        k.person
    );
    for s in &k.recheck.steps {
        let said = if s.passed() {
            "passed".to_string()
        } else if s.failed() {
            "failed".to_string()
        } else {
            format!("not run ({})", s.not_run)
        };
        out.push_str(&format!("* `{}`: {said}\n", s.command));
    }
    match k.recheck.without {
        Without::Failed => {
            out.push_str("* The change's tests fail without the change and pass with it.\n")
        }
        Without::DidntStart => {
            out.push_str("* The change's tests can't start without the change and pass with it.\n")
        }
        Without::PassedToo | Without::NotRun => {}
    }
    if k.recheck.reviewed {
        out.push_str("* The change was reviewed there with the team's rules, for security too.\n");
    }
    out.push_str("\nThis repository's CI on the pull request decides.");
    out
}

/// The description: what the round wrote, or the plan's own words, with
/// the machine's results under Verification.
pub(crate) fn description(k: &Kept, proposal: &str) -> String {
    let own = k.recheck.description.trim();
    let body = if own.is_empty() {
        let text = proposal.trim();
        let text = text
            .strip_prefix("# ")
            .map_or(text, |t| t.split_once('\n').map_or(t, |(_, rest)| rest))
            .trim();
        format!("## Summary\n{}", common::truncate_str(text, 3000))
    } else {
        own.to_string()
    };
    let lines = verification(k);
    let head = "## Verification";
    match body.find(head) {
        Some(i) => {
            let at = i + head.len();
            format!("{}\n{lines}\n{}", &body[..at], &body[at..])
        }
        None => format!("{body}\n\n{head}\n{lines}"),
    }
}

/// The run log's line when the machine's work lands.
pub(crate) fn note(k: &Kept) -> String {
    let failed = k.recheck.failed().len();
    let ran = k
        .recheck
        .steps
        .iter()
        .filter(|s| s.result.is_some())
        .count();
    let said = match (ran, failed) {
        (0, _) => "no check could run there".to_string(),
        (_, 0) => format!("{ran} checks passed there in a fresh copy"),
        (_, f) => format!("{f} of {ran} checks failed there in a fresh copy"),
    };
    format!(
        "{}'s machine finished and checked the work: {said}. CoderHelm opens the pull request, and the repository's CI decides.",
        k.person
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::local_runs::api::evidence::RunResult;
    use common::local_runs::api::recheck::StepResult;

    fn step(label: &str, cmd: &str, exit: i32, in_ci: bool) -> StepResult {
        StepResult {
            label: label.into(),
            command: cmd.into(),
            in_ci,
            result: Some(RunResult {
                exit,
                ..Default::default()
            }),
            not_run: String::new(),
        }
    }

    fn kept(steps: Vec<StepResult>) -> Kept {
        Kept {
            person: "Ana Moreau".into(),
            recheck: Recheck {
                steps,
                without: Without::Failed,
                reviewed: true,
                ..Default::default()
            },
        }
    }

    #[test]
    fn the_ask_says_which_checks_ci_covers() {
        let s = |kinds: Vec<CheckKind>, cmd: &str| Step {
            kinds,
            cmd: cmd.into(),
            scope: None,
        };
        let a = ask(
            &[
                s(vec![], "npm ci"),
                s(vec![CheckKind::Tests], "npm test"),
                s(vec![CheckKind::Lint, CheckKind::Format], "npm run lint"),
            ],
            &BTreeSet::from([CheckKind::Tests.name(), CheckKind::Lint.name()]),
        );
        assert_eq!(a.steps[0].label, "install");
        assert!(a.steps[1].tests && a.steps[1].in_ci);
        assert!(!a.steps[2].in_ci, "CI lints and doesn't format");
    }

    #[test]
    fn the_machines_results_are_its_evidence_never_a_ci_pass() {
        let k = kept(vec![step("tests", "npm test", 0, true)]);
        let v = verification(&k);
        assert!(v.starts_with("On Ana Moreau's machine, in a fresh copy"));
        assert!(v.contains("`npm test`: passed"));
        assert!(v.ends_with("CI on the pull request decides."));
        assert!(open_items(&k).is_empty());
    }

    #[test]
    fn a_check_no_ci_covers_is_said() {
        let k = kept(vec![
            step("tests", "npm test", 0, true),
            step("lint", "npm run lint", 0, false),
        ]);
        let o = open_items(&k);
        assert_eq!(o.len(), 1);
        assert!(o[0]
            .detail
            .contains("No CI job in this repository checks lint"));
        assert!(o[0].settle.contains("approval"));
    }

    #[test]
    fn a_failure_there_is_open_and_the_pull_request_still_opens() {
        let k = kept(vec![step("tests", "npm test", 1, true)]);
        assert_eq!(open_items(&k).len(), 1);
        assert!(note(&k).contains("1 of 1 checks failed"));
    }

    #[test]
    fn the_description_is_the_rounds_or_the_plans() {
        let mut k = kept(vec![step("tests", "npm test", 0, true)]);
        let d = description(&k, "# Show the note\n\nThe cart lists the note.");
        assert!(d.starts_with("## Summary\nThe cart lists the note."));
        assert_eq!(d.matches("## Verification").count(), 1);
        k.recheck.description = "## Summary\nShows it.\n\n## Verification\nRan the tests.".into();
        let d = description(&k, "");
        assert!(d.starts_with("## Summary\nShows it."));
        assert_eq!(d.matches("## Verification").count(), 1);
        assert!(d.contains("In a fresh copy") || d.contains("in a fresh copy"));
        assert!(d.ends_with("Ran the tests."));
    }
}
