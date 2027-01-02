//! A finished run's red check that only something outside the code turns
//! green (`common::outside_cause`): the reading is kept with the commit and
//! the checks it is about, its person is told once, and CoderHelm runs the
//! check again itself.
//!
//! The pull request watch calls [`hold`] before it decides the standing and
//! [`tend`] after. A re-run that fails the same way is the reading again
//! ([`same_red`]): no fix round is spent on it and nobody is told twice. One
//! that fails another way ends the reading, and the fix loop takes it.
//!
//! The reading holds only the jobs whose own log says its words. What else
//! is red on the commit goes to the fix loop, once, and so does a failure
//! whose words can't be compared.
//!
//! What a re-run could deploy is read first, as a failed deploy's is
//! (`deploy_failure::check_held_back`): one that could reach production, or
//! doesn't say, is never started, and the standing says it is a person's.
//! While GitHub doesn't answer nothing is started and nothing is said of it.

use common::outside_cause::{
    long_past, Cause, Class, Kept, Same, CODE, FIELD, TOLD_FIELD, TOLD_HELD_FIELD,
};
use common::red_reach::Reach;
use serde_json::Value;
use tracing::{info, warn};

use super::deploy_failure::{for_a_moment, NotNow};
use super::pr_watch::{Candidate, Marks, Seen};
use super::quarantine::FailedCheck;
use super::{attr_s, outside_exec};
use crate::clients::github::GitHubClient;
use crate::WorkerState;

/// What holds the pull request now: the reading, and whether a re-run
/// CoderHelm started may still be on.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Held {
    pub cause: Option<Cause>,
    pub rerunning: bool,
}

/// Keeps the reading a run ended its fix rounds on, with its commit.
pub(crate) async fn keep(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    reach: &Reach,
    (check, error, head): (&str, &str, &str),
) {
    let at = chrono::Utc::now().to_rfc3339();
    if let Some(k) = Kept::of(reach, check, error, head, &at) {
        write(state, team_id, run_id, &k, None).await;
    }
}

/// Writes `k` on the run; with `was`, only over that record (`""`: none).
async fn write(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    k: &Kept,
    was: Option<&str>,
) -> bool {
    let mut req = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET #f = :new")
        .expression_attribute_names("#f", FIELD)
        .expression_attribute_values(":new", attr_s(&k.to_json()));
    req = match was {
        None => req.condition_expression("attribute_exists(run_id)"),
        Some("") => {
            req.condition_expression("attribute_exists(run_id) AND attribute_not_exists(#f)")
        }
        Some(w) => req
            .condition_expression("#f = :was")
            .expression_attribute_values(":was", attr_s(w)),
    };
    match req.send().await {
        Ok(_) => true,
        Err(e) => {
            info!(run_id, error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "The red check's reading wasn't written: it moved on, or the write failed");
            false
        }
    }
}

/// The failing check runs of `failing` the reading's check covers: `check`
/// is a workflow's name, or the check's own. `workflows` is GitHub's list of
/// the commit's workflow runs.
pub fn about(
    check: &str,
    failing: &[String],
    listing: &Value,
    workflows: &[Value],
) -> Vec<FailedCheck> {
    let of_check = |c: &FailedCheck| {
        c.name == check
            || c.workflow_run_id.is_some_and(|id| {
                workflows
                    .iter()
                    .any(|w| w["id"].as_u64() == Some(id) && w["name"].as_str() == Some(check))
            })
    };
    let mut all = red_checks(listing);
    all.retain(|c| failing.contains(&c.name) && of_check(c));
    all
}

fn red_checks(listing: &Value) -> Vec<FailedCheck> {
    let all = listing["check_runs"].as_array();
    super::quarantine::failed_checks(all.map(Vec::as_slice).unwrap_or_default())
}

/// Most jobs whose logs are read to tell which the reading is about.
const MAX_LOGS: usize = 20;

/// What a failing check's own log says next to the reading's words. One that
/// isn't there, or belongs to no job, can't tell.
async fn says(
    github: &GitHubClient,
    (owner, repo): (&str, &str),
    k: &Kept,
    check: &FailedCheck,
) -> Result<Same, NotNow> {
    let Some(job) = check.job_id else {
        return Ok(Same::CantTell);
    };
    match github.get_check_run_logs(owner, repo, job).await {
        Ok(log) => Ok(k.same(&log)),
        Err(e) if for_a_moment(&*e) => Err(NotNow),
        Err(_) => Ok(Same::CantTell),
    }
}

/// The jobs among `of` the reading is about: the only one there is, or those
/// whose own log says its words. None when that can't be told.
async fn carriers(
    github: &GitHubClient,
    at: (&str, &str),
    k: &Kept,
    of: Vec<FailedCheck>,
) -> Result<Vec<FailedCheck>, NotNow> {
    if of.len() < 2 {
        return Ok(of);
    }
    let mut out = Vec::new();
    if k.has_words() && of.len() <= MAX_LOGS {
        for check in of {
            if says(github, at, k, &check).await? == Same::Yes {
                out.push(check);
            }
        }
    }
    Ok(out)
}

/// Whether the app has the permission `grant` names (`actions:write`);
/// `None` when its token hasn't said, or the words name no permission.
fn granted(installation: u64, grant: &str) -> Option<bool> {
    use common::github_grants::{grant as read, write_grant, Grant};
    let (name, level) = grant.split_once(':').unwrap_or((grant, ""));
    let name = name.trim().to_ascii_lowercase().replace([' ', '-'], "_");
    let known = if matches!(
        level.trim().to_ascii_lowercase().as_str(),
        "write" | "admin"
    ) {
        write_grant(installation, &name)
    } else {
        read(installation, &name)
    };
    match known {
        Grant::Granted => Some(true),
        Grant::Missing => Some(false),
        Grant::Unknown => None,
    }
}

/// Whether CoderHelm can start the check again: GitHub Actions ran it,
/// turns are left, and the app may (or the permission asked for is the one
/// that lets it).
fn starts_again(k: &Kept, installation: u64) -> bool {
    let asked =
        k.cause.class == Class::Permission && k.cause.what.to_lowercase().starts_with("actions");
    k.can_start()
        && k.cause.held.is_empty()
        && (asked || outside_exec::actions_write_allowed(installation))
}

/// Reads why running `k`'s check again is held back into `next` ("" when it
/// stays out of production). `false`: GitHub doesn't answer now, and `next`
/// is as it was.
async fn read_reach(
    state: &WorkerState,
    github: &GitHubClient,
    c: &Candidate,
    next: &mut Kept,
    now: &str,
) -> bool {
    let asks = std::sync::atomic::AtomicU64::new(0);
    let here = super::deploy_failure::At {
        team_id: &c.team_id,
        owner: &c.owner,
        repo: &c.repo,
        sha: &next.cause.head,
        base: "",
        check: true,
        pull: c.pr,
        asks: Some(&asks),
    };
    let read = super::deploy_failure::check_held_back(state, github, &here, &next.runs).await;
    let Ok(why) = read else {
        info!(run_id = %c.run_id, pr = c.pr, "GitHub doesn't say now where the waiting check could deploy; asked again on the next look");
        return false;
    };
    next.cause.held = why.unwrap_or_default();
    next.reach_at = now.to_string();
    next.reach_asks = asks.into_inner();
    true
}

/// GitHub requests a reading of where a check goes may take before one was
/// made, and the most a look asks the sweep's budget for.
const REACH_ASKS: u64 = 30;
const MOST_ASKS: u64 = 120;

/// The GitHub requests a look at `c` makes for its reading, beside its own.
pub(crate) fn asks(c: &Candidate) -> u64 {
    let Some(k) = &c.outside else {
        return 0;
    };
    let now = chrono::Utc::now().to_rfc3339();
    let first = k.cause.checks.is_empty();
    let starts = k.cause.held.is_empty() && k.due(&now, None);
    if !first && !k.reach_due(&now) && !starts {
        return 0;
    }
    let reach = if k.reach_asks > 0 {
        k.reach_asks
    } else {
        REACH_ASKS
    };
    (reach + 4).min(MOST_ASKS)
}

/// Whether the run is long past: it was when its reading was completed, and
/// nothing happened since. Its cause is named; nobody is told and nothing
/// is started.
fn is_past(c: &Candidate, now: &str) -> bool {
    let was = |k: &Kept| k.past || k.cause.checks.is_empty();
    c.outside.as_ref().is_some_and(was) && long_past(&c.updated_at, now)
}

/// The reading that may hold the pull request at this look. The checks it
/// is about are read from GitHub once and kept with it. Another check that
/// is red on the same commit is given back to the fix loop, once.
pub(crate) async fn hold(
    state: &WorkerState,
    github: &GitHubClient,
    c: &Candidate,
    seen: &Seen,
) -> Held {
    let Some(mut k) = c.outside.clone().filter(|k| k.cause.head == seen.head) else {
        return Held::default();
    };
    let now = chrono::Utc::now().to_rfc3339();
    let before = k.clone();
    k.past = is_past(c, &now);
    if k.cause.checks.is_empty() {
        if seen.failing.is_empty() {
            return Held::default();
        }
        let (Ok(listing), Ok(workflows)) = (
            github.list_ci_for_ref(&c.owner, &c.repo, &seen.head).await,
            github
                .list_workflow_runs_for_sha(&c.owner, &c.repo, &seen.head)
                .await,
        ) else {
            // Not an answer: the next look reads it.
            return Held::default();
        };
        let of = about(&k.cause.check, &seen.failing, &listing, &workflows);
        if of.is_empty() {
            return Held::default();
        }
        let Ok(own) = carriers(github, (&c.owner, &c.repo), &k, of).await else {
            return Held::default();
        };
        for check in own {
            if let Some(id) = check.workflow_run_id.filter(|id| !k.runs.contains(id)) {
                k.runs.push(id);
            }
            k.cause.checks.push(check.name);
        }
        if k.at.is_empty() {
            k.at = now.clone();
        }
        // Which of several failed jobs it is about can't be told.
        k.over = k.cause.checks.is_empty();
    }
    let others = !seen.checks_running && !seen.failing.iter().all(|f| k.cause.checks.contains(f));
    let give_back = others && !k.sent && !k.past;
    k.sent |= give_back;
    if !k.over && k.reach_due(&now) {
        read_reach(state, github, c, &mut k, &now).await;
    }
    let kept = k == before || write(state, &c.team_id, &c.run_id, &k, Some(&c.outside_json)).await;
    if give_back && kept {
        info!(run_id = %c.run_id, pr = c.pr, "Another check fails on the commit than the one that waits on something outside the code; the fix loop takes it");
        super::pr_watch::release(state, c, Marks::CI, &seen.head).await;
    }
    if k.over {
        return Held::default();
    }
    k.cause.unread = k.can_start() && k.reach_at.is_empty();
    if k.cause.held.is_empty() {
        k.cause.held = k.stopped(&now);
    }
    k.cause.starts_again = !k.cause.unread && starts_again(&k, github.installation_id());
    Held {
        rerunning: k.rerunning(&now),
        cause: Some(k.cause),
    }
}

/// What tells the person of the cause: who, what holds the check, what to
/// do and what CoderHelm does after. `None` when nobody is asked. Pure.
pub fn note(s: &common::merge_standing::Standing, person: &str) -> Option<String> {
    if s.code != CODE || !s.needs_person {
        return None;
    }
    let who = if person.is_empty() || person.contains("[bot]") {
        String::new()
    } else {
        format!("@{person}, ")
    };
    // A paragraph each: a long line of a comment is cut.
    Some(format!("{who}{}\n\n{}", s.text, s.next))
}

/// The run record's field that says a person was told of the cause `key`
/// names. Each cause has its own, so one that comes back is not told again.
fn told_field(field: &str, key: &str) -> String {
    format!("{field}#{key}")
}

/// After the standing is decided: the person is told once for this cause,
/// whatever the commit and the words, once more if the check turns out to be
/// theirs to start, and the check is run again when its turn comes.
pub(crate) async fn tend(
    state: &WorkerState,
    github: &GitHubClient,
    c: &Candidate,
    seen: &Seen,
    s: &common::merge_standing::Standing,
) {
    let Some(cause) = s.outside.as_ref().filter(|_| s.code == CODE) else {
        return;
    };
    if is_past(c, &chrono::Utc::now().to_rfc3339()) {
        return;
    }
    // What isn't known yet isn't said.
    if let Some(text) = note(s, &c.person).filter(|_| !cause.unread) {
        let key = cause.key();
        let told = told_field(TOLD_FIELD, &key);
        let told_held = told_field(TOLD_HELD_FIELD, &key);
        let mut first = super::pr_watch::claim(state, c, &told, &key).await;
        if !cause.held.is_empty() {
            first |= super::pr_watch::claim(state, c, &told_held, &key).await;
        }
        if first {
            if let Err(e) = super::conversation::github(
                github,
                &c.owner,
                &c.repo,
                c.pr,
                common::conversation::Say::note("outside-cause", text),
            )
            .await
            {
                warn!(run_id = %c.run_id, error = %e, "Could not tell the person what the red check waits on");
                super::pr_watch::release(state, c, &told, &key).await;
                super::pr_watch::release(state, c, &told_held, &key).await;
            }
        }
    }
    if !seen.checks_running {
        run_again(state, github, c).await;
    }
}

/// Whether the pull request is open with the reading's commit as its head,
/// read from GitHub now.
async fn still_there(github: &GitHubClient, c: &Candidate, head: &str) -> bool {
    let Ok(p) = github.get_pull_request(&c.owner, &c.repo, c.pr).await else {
        return false;
    };
    p["state"].as_str() == Some("open")
        && p["merged"].as_bool() != Some(true)
        && p["head"]["sha"].as_str() == Some(head)
}

/// Runs the check again when it is due: claimed on the run first, so two
/// looks never start it twice. Never one that could reach production, and
/// never once the pull request is closed or its head moved.
async fn run_again(state: &WorkerState, github: &GitHubClient, c: &Candidate) {
    // The record this look read. One it just completed is next look's. While
    // it is held, where it goes is read again by `hold`, every few hours.
    let Some(k) = c
        .outside
        .as_ref()
        .filter(|k| !k.cause.checks.is_empty() && k.cause.held.is_empty())
    else {
        return;
    };
    let installation = github.installation_id();
    let now = chrono::Utc::now().to_rfc3339();
    let has = match k.cause.class {
        Class::Permission => granted(installation, &k.cause.what),
        Class::Outside => None,
    };
    if !k.due(&now, has) || !outside_exec::actions_write_allowed(installation) {
        return;
    }
    let mut next = k.clone();
    if !read_reach(state, github, c, &mut next, &now).await {
        return;
    }
    if !next.cause.held.is_empty() {
        info!(run_id = %c.run_id, pr = c.pr, why = %next.cause.held, "The waiting check is not run again");
        write(state, &c.team_id, &c.run_id, &next, Some(&c.outside_json)).await;
        return;
    }
    next.reruns += 1;
    next.rerun_at = now;
    if !write(state, &c.team_id, &c.run_id, &next, Some(&c.outside_json)).await {
        return;
    }
    let mut started = false;
    for id in &k.runs {
        // Last thing before the call: it may have merged, or moved on.
        if !still_there(github, c, &k.cause.head).await {
            if !started {
                let claimed = next.to_json();
                write(state, &c.team_id, &c.run_id, k, Some(&claimed)).await;
            }
            return;
        }
        match github.rerun_failed_jobs(&c.owner, &c.repo, *id).await {
            Ok(()) => started = true,
            Err(e) => {
                warn!(run_id = %c.run_id, workflow_run_id = id, error = %e, "Could not run the waiting check again");
                if outside_exec::refused_actions_write(installation, &e.to_string()) {
                    break;
                }
            }
        }
    }
    if started {
        info!(run_id = %c.run_id, pr = c.pr, reruns = next.reruns, "Running a check again that waits on something outside the code");
    } else {
        // The turn is spent, so a refusal isn't met every look; nothing runs.
        next.rerun_at.clear();
        next.at = chrono::Utc::now().to_rfc3339();
        write(state, &c.team_id, &c.run_id, &next, None).await;
    }
}

/// Whether the failing checks a fix round was sent for are the run's
/// reading again, so there is nothing to fix here: each of them says the
/// reading's words in its own log. A failure with other words on the same
/// checks ends the reading. One whose words can't be compared gets one look
/// by the fix loop first.
pub(crate) async fn same_red(
    state: &WorkerState,
    github: &GitHubClient,
    (team_id, run_id): (&str, &str),
    (owner, repo, pr): (&str, &str, u64),
    failing: &[String],
    logs: &str,
) -> bool {
    let Some(c) = of_the_run(state, team_id, run_id).await else {
        return false;
    };
    let Some(mut k) = c.outside.filter(|k| k.is_about(failing)) else {
        return false;
    };
    let head = github
        .get_pull_request(owner, repo, pr)
        .await
        .ok()
        .and_then(|p| p["head"]["sha"].as_str().map(str::to_string));
    if head.as_deref() != Some(k.cause.head.as_str()) {
        return false;
    }
    let same = match each_says(github, (owner, repo), &k, failing).await {
        // The reading's words came from the reader of the run's results,
        // which can know more than the log.
        said if said != Same::Yes && failing.len() == 1 => {
            let check = &k.cause.check;
            let read = super::ci_repro::read_failure(github, owner, repo, pr, check, logs).await;
            match read.map(|e| k.same(&e.error)) {
                Some(Same::Yes) => Same::Yes,
                _ => said,
            }
        }
        said => said,
    };
    if same == Same::Yes || (same == Same::CantTell && k.looked) {
        info!(
            run_id,
            pr, "The check waits on the same thing outside the code: no fix round"
        );
        return true;
    }
    match same {
        Same::CantTell => k.looked = true,
        _ => k.over = true,
    }
    write(state, team_id, run_id, &k, Some(&c.outside_json)).await;
    false
}

/// The run, as the watch reads it.
async fn of_the_run(state: &WorkerState, team_id: &str, run_id: &str) -> Option<Candidate> {
    let got = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .send()
        .await
        .ok()?;
    super::pr_watch::candidate_of(&got.item?)
}

/// What the failing checks' own logs say, all together: the reading's words
/// only when each of them does.
async fn each_says(github: &GitHubClient, at: (&str, &str), k: &Kept, failing: &[String]) -> Same {
    let Ok(listing) = github.list_ci_for_ref(at.0, at.1, &k.cause.head).await else {
        return Same::CantTell;
    };
    let red = red_checks(&listing);
    let mut all = Same::Yes;
    for name in failing {
        let said = match red.iter().find(|c| c.name == *name) {
            Some(check) => says(github, at, k, check).await.unwrap_or(Same::CantTell),
            None => Same::CantTell,
        };
        match said {
            Same::No => return Same::No,
            Same::CantTell => all = Same::CantTell,
            Same::Yes => {}
        }
    }
    all
}

/// The checks of the run that wait on something outside the code, which a
/// fix round for another red check doesn't read first.
pub(crate) async fn waiting_checks(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
) -> Vec<String> {
    let c = of_the_run(state, team_id, run_id).await;
    let k = c.and_then(|c| c.outside);
    k.map(|k| k.cause.checks).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn the_reading_is_about_its_own_workflows_failing_checks() {
        let check = |name: &str, run: u64, conclusion: &str| {
            json!({"name": name, "status": "completed", "conclusion": conclusion,
                   "started_at": "2030-01-01T00:00:00Z",
                   "details_url": format!("https://github.com/acme/web/actions/runs/{run}/job/1")})
        };
        let listing = json!({"check_runs": [
            check("plan", 7, "failure"),
            check("apply", 7, "success"),
            check("unit", 8, "failure"),
        ]});
        let workflows = [
            json!({"id": 7, "name": "Deploy Staging"}),
            json!({"id": 8, "name": "Tests"}),
        ];
        let failing = ["plan".to_string(), "unit".to_string()];
        let found = |check: &str, workflows: &[Value]| -> Vec<(String, Option<u64>)> {
            let all = about(check, &failing, &listing, workflows);
            all.into_iter()
                .map(|c| (c.name, c.workflow_run_id))
                .collect()
        };
        let of_deploy = found("Deploy Staging", &workflows);
        assert_eq!(of_deploy, [("plan".to_string(), Some(7))]);
        // A check outside Actions is known by its own name.
        assert_eq!(found("unit", &[]), [("unit".to_string(), Some(8))]);
        assert!(found("Lint", &workflows).is_empty());
    }

    #[test]
    fn a_permission_is_read_from_the_apps_own_token() {
        let i = 991_771;
        assert_eq!(granted(i, "actions:write"), None);
        common::github_grants::record(i, &json!({"actions": "read"}));
        assert_eq!(granted(i, "actions:write"), Some(false));
        assert_eq!(granted(i, "Actions: write"), Some(false));
        assert_eq!(granted(i, "actions: read"), Some(true));
        common::github_grants::record(i, &json!({"actions": "write"}));
        assert_eq!(granted(i, "actions:write"), Some(true));
    }
}
