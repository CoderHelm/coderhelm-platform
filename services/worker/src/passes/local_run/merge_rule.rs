//! Merging a pull request written on a person's machine (D6).
//!
//! Work a person's machine wrote is the person's work: CoderHelm's
//! auto-merge treats it as a person's pull request. It merges only when
//! the person can still write to the repository, someone other than the
//! person approved it, and the upload gate flagged nothing; otherwise the
//! merge waits for a person, and the status says what for.

use common::local_runs::api::machines::Executor;

use super::tables;
use crate::clients::github::GitHubClient;
use crate::WorkerState;

/// What the rule reads.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Facts {
    /// The run is local, or a round of it landed from a machine.
    pub local: bool,
    /// The upload gate flagged something on a landed round.
    pub hold: bool,
    /// The flag's line, when the gate said one.
    pub hold_line: String,
    pub person_name: String,
    pub person_login: String,
    /// The person can write to the repository now.
    pub person_writes: bool,
    /// Logins whose latest review approves.
    pub approved_by: Vec<String>,
    /// Checks that ran only on the machine: no CI job covers them.
    pub only_there: Vec<String>,
    /// Checks that failed there and no CI job runs: nothing else says they
    /// pass.
    pub failed_there: Vec<String>,
    /// The repository's CI runs some of what the machine checked, and none
    /// of its checks has passed on this commit.
    pub ci_silent: bool,
}

/// `None`: CoderHelm may merge as for any pull request. `Some(line)`: the
/// merge waits for a person, for that reason.
pub(crate) fn holds(f: &Facts) -> Option<String> {
    if !f.local {
        return None;
    }
    if f.hold {
        return Some(if f.hold_line.is_empty() {
            "The upload from the machine was flagged; a person merges this one.".to_string()
        } else {
            format!(
                "{} A person merges this one.",
                f.hold_line.trim_end_matches('.').to_string() + "."
            )
        });
    }
    if !f.failed_there.is_empty() {
        return Some(format!(
            "{} failed on {}'s machine and no CI job here runs it; a person merges this one.",
            f.failed_there.join(", "),
            f.person_name
        ));
    }
    if f.ci_silent {
        return Some(format!(
            "Waiting for this repository's CI to pass on this commit: {}'s machine checked it, and CI decides.",
            f.person_name
        ));
    }
    if !f.person_writes {
        return Some(format!(
            "{} can't write to this repository now; a person with write access merges this one.",
            f.person_name
        ));
    }
    let other = f
        .approved_by
        .iter()
        .any(|l| !l.eq_ignore_ascii_case(&f.person_login) && !l.is_empty());
    if !other && !f.only_there.is_empty() {
        return Some(format!(
            "No CI job here checks {}, which ran only on {}'s machine. Needs a review from someone else before merge.",
            f.only_there.join(", "),
            f.person_name
        ));
    }
    if !other {
        return Some(format!(
            "Needs a review from someone other than {} before merge.",
            f.person_name
        ));
    }
    None
}

/// The rule for the run behind pull request `number`, read now. `None`
/// for a pull request no local run wrote.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn check(
    state: &WorkerState,
    github: &GitHubClient,
    team: &str,
    owner: &str,
    repo: &str,
    number: u64,
    approved_by: &[String],
    ci_passed: bool,
) -> Option<String> {
    let run_id =
        crate::passes::review_pr::lookup_run_by_pr(state, team, owner, repo, number).await?;
    let rec = tables(state)
        .run_local(team, &run_id)
        .await
        .ok()
        .flatten()?;
    let landed = super::land::rec_text(state, team, &run_id, "local_written_by").await;
    let local = rec.executor == Executor::Local
        || !landed.is_empty()
        || rec.rounds.iter().any(|r| r.executor == Executor::Local);
    if !local {
        return None;
    }
    let person = super::member(state, team, &rec.person).await;
    let (name, login) = match &person {
        Some(m) => (super::person_label(m), m.github_login.clone()),
        None => (
            if rec.person_name.is_empty() {
                "the assignee".to_string()
            } else {
                rec.person_name.clone()
            },
            String::new(),
        ),
    };
    let writes = if login.is_empty() {
        false
    } else {
        super::can_write(&super::github_permission(github, owner, repo, &login).await)
    };
    let hold = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", super::s(team))
        .key("run_id", super::s(&run_id))
        .projection_expression("local_merge_hold")
        .send()
        .await
        .ok()
        .and_then(|r| r.item)
        .and_then(|i| {
            i.get("local_merge_hold")
                .and_then(|v| v.as_bool().ok())
                .copied()
        })
        .unwrap_or(false);
    // The repository's CI decides the rest: `await_merge` comes here only
    // with no check red or running, and `ci_passed` says one of them passed.
    let there =
        super::machine_checks::load_in(state, team, &run_id, &format!("{owner}/{repo}")).await;
    let outside = |failed: bool| -> Vec<String> {
        there
            .iter()
            .flat_map(|k| k.recheck.outside_ci())
            .filter(|s| s.failed() == failed)
            .map(|s| s.label.clone())
            .collect()
    };
    holds(&Facts {
        ci_silent: !ci_passed
            && there
                .iter()
                .any(|k| k.recheck.steps.iter().any(|s| s.in_ci)),
        only_there: outside(false),
        failed_there: outside(true),
        local,
        hold,
        hold_line: rec
            .gate
            .first()
            .map(|g| g.message.clone())
            .unwrap_or_default(),
        person_name: name,
        person_login: login,
        person_writes: writes,
        approved_by: approved_by.to_vec(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn facts() -> Facts {
        Facts {
            local: true,
            person_name: "Priya Raman".into(),
            person_login: "priya-raman".into(),
            person_writes: true,
            approved_by: vec!["devon-li".into()],
            ..Default::default()
        }
    }

    #[test]
    fn a_cloud_pull_request_is_never_held_by_this_rule() {
        let f = Facts {
            local: false,
            approved_by: vec![],
            ..facts()
        };
        assert_eq!(holds(&f), None);
    }

    #[test]
    fn a_local_pull_request_merges_with_another_persons_approval() {
        assert_eq!(holds(&facts()), None);
    }

    #[test]
    fn the_persons_own_approval_is_not_enough() {
        let f = Facts {
            approved_by: vec!["Priya-Raman".into()],
            ..facts()
        };
        assert_eq!(
            holds(&f).as_deref(),
            Some("Needs a review from someone other than Priya Raman before merge.")
        );
        let none = Facts {
            approved_by: vec![],
            ..facts()
        };
        assert!(holds(&none).is_some());
    }

    #[test]
    fn no_write_access_or_a_gate_flag_waits_for_a_person() {
        let f = Facts {
            person_writes: false,
            ..facts()
        };
        assert!(holds(&f).unwrap().contains("can't write"));
        let f = Facts {
            hold: true,
            hold_line: "A test was skipped in src/cart/total.test.ts".into(),
            ..facts()
        };
        assert_eq!(
            holds(&f).as_deref(),
            Some("A test was skipped in src/cart/total.test.ts. A person merges this one.")
        );
    }

    /// The repository's CI decides. What it doesn't check needs a person: an
    /// approval when it passed on the machine, the merge itself when it
    /// failed there.
    #[test]
    fn a_check_no_ci_covers_needs_a_person() {
        let alone = Facts {
            only_there: vec!["lint".into()],
            ..facts()
        };
        assert_eq!(holds(&alone), None, "someone else approved it");
        let nobody = Facts {
            approved_by: vec![],
            ..alone
        };
        assert!(holds(&nobody)
            .unwrap()
            .starts_with("No CI job here checks lint"));
        let red = Facts {
            failed_there: vec!["lint".into()],
            ..facts()
        };
        assert!(holds(&red).unwrap().ends_with("a person merges this one."));
    }

    /// A machine's result is never a CI pass: with no check reported on the
    /// commit, nothing merges, whoever approved it.
    #[test]
    fn nothing_merges_before_ci_passes_on_the_commit() {
        let f = Facts {
            ci_silent: true,
            ..facts()
        };
        assert!(holds(&f).unwrap().contains("CI to pass on this commit"));
    }
}
