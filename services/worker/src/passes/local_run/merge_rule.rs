//! Merging a pull request written on a person's machine (D6).
//!
//! Work a person's machine wrote is the person's work: CoderHelm's
//! auto-merge treats it as a person's pull request. It merges only when
//! the person can still write to the repository, someone other than the
//! person approved it, and the upload gate flagged nothing; otherwise the
//! merge waits for a person, and the status says what for.

use common::local_runs::api::machines::Executor;
use common::local_runs::store::RunRecord;
use common::local_runs::wrote;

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
    /// Everybody whose machine wrote some of it, and their logins.
    pub writers: Vec<String>,
    pub logins: Vec<String>,
    /// Those of them whose GitHub account isn't known.
    pub unknown: Vec<String>,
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
    // An approval can't be told from their own.
    if !f.unknown.is_empty() {
        return Some(format!(
            "CoderHelm doesn't know the GitHub account of everybody whose machine wrote some of this ({}); a person merges this one.",
            f.unknown.join(", ")
        ));
    }
    if !f.person_writes {
        return Some(format!(
            "{} can't write to this repository now; a person with write access merges this one.",
            f.person_name
        ));
    }
    let wrote = |l: &String| f.logins.iter().any(|w| w.eq_ignore_ascii_case(l));
    let other = f.approved_by.iter().any(|l| !l.is_empty() && !wrote(l));
    if !other && !f.only_there.is_empty() {
        return Some(format!(
            "No CI job here checks {}, which ran only on {}'s machine. Needs a review from someone else before merge.",
            f.only_there.join(", "),
            f.person_name
        ));
    }
    if !other {
        return Some(format!(
            "Needs a review from someone other than {} before merge. If nobody else can review it, merge it on GitHub.",
            super::multi::names(&f.writers)
        ));
    }
    None
}

/// Said of a pull request whose commits GitHub doesn't list to the end.
const TOO_MANY: &str = "This pull request has more commits than GitHub lists, so CoderHelm can't tell whose work is in all of them; a person merges this one.";

/// Said of a pull request that work came into from more others than
/// [`MOST_FOLLOWED`].
const TOO_FAR: &str = "Work from more pull requests is in this one than CoderHelm follows, so it can't tell whose work is in all of them; a person merges this one.";

/// Whose machines wrote some of a pull request.
#[derive(Default)]
struct Writers {
    names: Vec<String>,
    logins: Vec<String>,
    /// Those whose GitHub account isn't known.
    unknown: Vec<String>,
}

impl Writers {
    fn add(&mut self, name: &str, login: &str) {
        let has = |l: &String| l.eq_ignore_ascii_case(login);
        if login.is_empty() {
            self.unknown.push(name.to_string());
        } else if !self.logins.iter().any(has) {
            self.logins.push(login.to_string());
            self.names.push(name.to_string());
        }
    }
}

/// From the runs that worked on the pull request, and from its commits: those
/// CoderHelm wrote from a machine's work have that person as their author.
async fn writers(
    state: &WorkerState,
    team: &str,
    runs: &[RunRecord],
    commits: &[serde_json::Value],
    app: &str,
) -> Result<Writers, String> {
    let mut all = Writers::default();
    let mut ids: Vec<String> = runs.iter().flat_map(|r| r.writers()).collect();
    ids.sort();
    ids.dedup();
    let mut only_named: Vec<String> = Vec::new();
    for id in &ids {
        if let Some(name) = wrote::only_a_name(id) {
            only_named.push(name.to_string());
            continue;
        }
        if id == wrote::NOT_KNOWN {
            all.add("somebody", "");
            continue;
        }
        match super::find_member(state, team, id).await? {
            Some(m) => all.add(&super::person_label(&m), &m.github_login),
            None => all.add("somebody who left the team", ""),
        }
    }
    for c in commits {
        match common::branch_commits::from_a_machine(c, app) {
            Some(Ok(login)) => all.add(&login, &login),
            Some(Err(name)) if !all.names.contains(&name) => all.add(&name, ""),
            _ => {}
        }
    }
    // A run from before the marks keeps only the last landing's name. When it
    // is nobody's above, that person can't be told from who approved.
    for r in runs.iter().filter(|r| r.wrote.people.is_empty()) {
        let name = &r.wrote.name;
        if !name.is_empty() && !ids.contains(name) {
            only_named.push(name.clone());
        } else if name.is_empty() && r.writers().is_empty() && r.has_a_persons_work() {
            all.add("somebody", "");
        }
    }
    for name in only_named {
        if !all.names.contains(&name) {
            all.add(&name, "");
        }
    }
    all.unknown.sort();
    all.unknown.dedup();
    Ok(all)
}

/// The work that is in a pull request.
#[derive(Default)]
struct Work {
    /// The runs that worked on the pull request itself.
    runs: Vec<RunRecord>,
    /// Those, the runs of every other pull request whose work came into it,
    /// and what was written down on those.
    all: Vec<RunRecord>,
    commits: Vec<serde_json::Value>,
    /// Why it can't be told whose work is in all of it.
    not_all: Option<&'static str>,
}

fn branch(pr: &serde_json::Value, end: &str) -> String {
    let at = pr[end]["ref"].as_str();
    at.unwrap_or_default().to_string()
}

/// The pull requests read for one: itself and every other whose work came into
/// it. Each is two requests to GitHub or a few more, and a gate looks about 40
/// times an hour, of the 5,000 requests GitHub allows in one.
const MOST_FOLLOWED: usize = 30;

/// When the work in a pull request began at the latest: its oldest commit or
/// its own beginning, and a month for commits that were written anew.
fn since(pr: &serde_json::Value, commits: &[serde_json::Value]) -> i64 {
    let at = |v: &serde_json::Value| {
        let at = chrono::DateTime::parse_from_rfc3339(v.as_str()?).ok()?;
        Some(at.timestamp())
    };
    let of = commits.iter().map(|c| at(&c["commit"]["author"]["date"]));
    let all = of.chain([at(&pr["created_at"])]).flatten();
    all.min().unwrap_or(0) - 30 * 86_400
}

/// Reads the pull request `number`, and to the end what came into it from
/// others: those merged into its branch and not in its base yet, the one it lands again
/// (`dead_base`), and those a run of it was built on, unless they are in its
/// base already or it goes into them.
async fn work_in(
    state: &WorkerState,
    github: &GitHubClient,
    team: &str,
    (owner, repo, number): (&str, &str, u64),
    pr: &serde_json::Value,
) -> Result<Work, String> {
    use common::run_prs::{branch_key, pr_key};
    let full = format!("{owner}/{repo}");
    let t = super::tables(state);
    let listed = t.every_run(team).await?;
    let unread = |n: u64, e: Box<dyn std::error::Error + Send + Sync>| {
        format!("whose work is on #{n} wasn't read ({e})")
    };
    let mut work = Work::default();
    let mut seen = std::collections::BTreeSet::from([number]);
    let mut todo = vec![(number, pr.clone())];
    let into_base = branch(pr, "base");
    // What is on the base already, and since when that was read.
    let mut there = (i64::MAX, std::collections::HashSet::new());
    while let Some((n, pr)) = todo.pop() {
        if seen.len() > MOST_FOLLOWED {
            work.not_all = Some(TOO_FAR);
            break;
        }
        let (head, base) = (branch(&pr, "head"), branch(&pr, "base"));
        let keys = [pr_key(&full, n), branch_key(&full, &head)];
        let mut runs = t.runs_among(team, &listed, &keys).await?;
        if n == number {
            work.runs = runs.clone();
        }
        runs.extend(t.wrote_on(team, (&full, n)).await?);
        let commits = github.list_pr_commits_all(owner, repo, n).await;
        let commits = commits.map_err(|e| unread(n, e))?;
        if commits.len() >= common::branch_commits::LISTED {
            work.not_all = Some(TOO_MANY);
            break;
        }
        // A branch of a fork has the same name as one here.
        let here = pr["head"]["repo"]["full_name"].as_str();
        if here.is_none_or(|h| h.eq_ignore_ascii_case(&full)) && !head.is_empty() {
            let from = since(&pr, &commits);
            let merged = github.pulls_merged_into(owner, repo, &head, from);
            let merged = merged.await.map_err(|e| unread(n, e))?;
            for into in merged {
                // A long lived branch had others merged into it that went to
                // the base before. One that is found in neither counts as in.
                let sha = into["merge_commit_sha"].as_str().unwrap_or_default();
                if !sha.is_empty() && !commits.iter().any(|c| c["sha"] == sha) {
                    if from < there.0 {
                        let read = github.commits_since(owner, repo, &into_base, from).await;
                        there = (from, read.map_err(|e| unread(n, e))?);
                    }
                    if there.1.contains(sha) {
                        continue;
                    }
                }
                if let Some(m) = into["number"].as_u64().filter(|m| seen.insert(*m)) {
                    todo.push((m, into));
                }
            }
        }
        work.commits.extend(commits);
        let mut from = Vec::new();
        let again = head.strip_prefix(crate::passes::dead_base::LAND_PREFIX);
        from.extend(again.and_then(|n| Some((n.parse::<u64>().ok()?, false))));
        let prefix = pr_key(&full, 0);
        let prefix = prefix.trim_end_matches('0');
        let on = runs.iter().flat_map(|r| &r.wrote.built_on);
        from.extend(on.filter_map(|k| Some((k.strip_prefix(prefix)?.parse::<u64>().ok()?, true))));
        for (other, built_on) in from {
            if seen.contains(&other) {
                continue;
            }
            let read = github.get_pull_request(owner, repo, other).await;
            let read = read.map_err(|e| unread(other, e))?;
            let merged = read["merged"].as_bool() == Some(true) || read["merged_at"].is_string();
            let in_base = merged && branch(&read, "base") == base;
            if built_on && (in_base || branch(&read, "head") == base) {
                continue;
            }
            seen.insert(other);
            todo.push((other, read));
        }
        work.all.extend(runs);
    }
    Ok(work)
}

/// What [`check`] says of a pull request.
#[derive(Debug, Default)]
pub(crate) struct Said {
    /// What the merge waits for; `None` when CoderHelm may merge.
    pub waits: Option<String>,
    /// The logins of those whose machines wrote some of it. The last look
    /// before the merge doesn't count their approvals
    /// (`review_actions::lacks_somebody_else`).
    pub writers: Vec<String>,
}

/// The rule for pull request `number`, read now. Nothing for one that no
/// machine wrote any of. What can't be read is an error, never a yes.
/// `approved_by`: the people whose own approval covers the change as it is
/// (`review_actions::whose_approval_holds`), each able to write here.
pub(crate) async fn check(
    state: &WorkerState,
    github: &GitHubClient,
    team: &str,
    (owner, repo, number): (&str, &str, u64),
    approved_by: &[String],
    ci_passed: bool,
) -> Result<Said, String> {
    let full = format!("{owner}/{repo}");
    let said = |e: Box<dyn std::error::Error + Send + Sync>| {
        format!("whose work is on the pull request wasn't read ({e})")
    };
    let pr = github.get_pull_request(owner, repo, number).await;
    let pr = pr.map_err(said)?;
    let app = github.app_bot_login().await.map_err(said)?;
    let on = (owner, repo, number);
    let work = work_in(state, github, team, on, &pr).await?;
    // Whoever's work isn't seen isn't named, and could be the one who
    // approved: a person decides.
    if let Some(why) = work.not_all {
        return Ok(Said {
            waits: Some(why.to_string()),
            writers: Vec::new(),
        });
    }
    let wrote = writers(state, team, &work.all, &work.commits, &app).await?;
    let runs = work.runs;
    let on_a_machine = |r: &&RunRecord| {
        r.executor == Executor::Local
            || r.has_a_persons_work()
            || r.rounds.iter().any(|r| r.executor == Executor::Local)
    };
    let rec = runs.iter().find(on_a_machine);
    if rec.is_none() && wrote.names.is_empty() && wrote.unknown.is_empty() {
        return Ok(Said::default());
    }
    let of_run = rec.map(|r| r.person.as_str()).unwrap_or_default();
    let (name, login) = match super::find_member(state, team, of_run).await? {
        Some(m) => (super::person_label(&m), m.github_login),
        None => match (wrote.names.first(), wrote.logins.first()) {
            (Some(name), Some(login)) => (name.clone(), login.clone()),
            _ => {
                let named = rec.map(|r| r.person_name.clone());
                let named = named.filter(|n| !n.is_empty());
                (named.unwrap_or("the assignee".into()), String::new())
            }
        },
    };
    let writes = if login.is_empty() {
        false
    } else {
        super::can_write(&super::github_permission(github, owner, repo, &login).await)
    };
    let mut hold = None;
    for r in &runs {
        if held(state, team, &r.run_id).await? {
            hold = Some(r);
            break;
        }
    }
    // The repository's CI decides the rest: `await_merge` comes here only
    // with no check red or running, and `ci_passed` says one of them passed.
    let there = match rec {
        Some(r) => super::machine_checks::read_in(state, team, &r.run_id, &full).await?,
        None => None,
    };
    let outside = |failed: bool| -> Vec<String> {
        there
            .iter()
            .flat_map(|k| k.recheck.outside_ci())
            .filter(|s| s.failed() == failed)
            .map(|s| s.label.clone())
            .collect()
    };
    let mut everybody = wrote;
    if !login.is_empty() {
        everybody.add(&name, &login);
    }
    let writers = everybody.logins.clone();
    let waits = holds(&Facts {
        ci_silent: !ci_passed
            && there
                .iter()
                .any(|k| k.recheck.steps.iter().any(|s| s.in_ci)),
        only_there: outside(false),
        failed_there: outside(true),
        local: true,
        hold: hold.is_some(),
        hold_line: hold
            .and_then(|r| r.gate.first())
            .map(|g| g.message.clone())
            .unwrap_or_default(),
        person_name: name,
        person_writes: writes,
        writers: everybody.names,
        logins: everybody.logins,
        unknown: everybody.unknown,
        approved_by: approved_by.to_vec(),
    });
    Ok(Said { waits, writers })
}

/// Whether the upload gate flagged something on a landed round of the run.
async fn held(state: &WorkerState, team: &str, run_id: &str) -> Result<bool, String> {
    let read = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", super::s(team))
        .key("run_id", super::s(run_id))
        .projection_expression("local_merge_hold")
        .send()
        .await
        .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())?;
    let flag = read.item.unwrap_or_default().remove("local_merge_hold");
    Ok(flag.is_some_and(|v| v.as_bool().is_ok_and(|b| *b)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn facts() -> Facts {
        Facts {
            local: true,
            person_name: "Priya Raman".into(),
            writers: vec!["Priya Raman".into()],
            logins: vec!["priya-raman".into()],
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
            Some("Needs a review from someone other than Priya Raman before merge. If nobody else can review it, merge it on GitHub.")
        );
        let none = Facts {
            approved_by: vec![],
            ..facts()
        };
        assert!(holds(&none).is_some());
    }

    #[test]
    fn nobody_whose_machine_wrote_some_of_it_approves_it() {
        let both = Facts {
            writers: vec!["Priya Raman".into(), "Devon Li".into()],
            logins: vec!["priya-raman".into(), "devon-li".into()],
            ..facts()
        };
        let line = holds(&both).unwrap_or_default();
        assert!(
            line.contains("Priya Raman") && line.contains("Devon Li"),
            "{line}"
        );
        let third = Facts {
            approved_by: vec!["devon-li".into(), "sam-ito".into()],
            ..both.clone()
        };
        assert_eq!(holds(&third), None);
        let unknown = Facts {
            unknown: vec!["Ana Moreau".into()],
            ..third
        };
        assert!(holds(&unknown).is_some_and(|l| l.contains("Ana Moreau")));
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
