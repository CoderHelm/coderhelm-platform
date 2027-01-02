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
//! What a re-run could deploy is read first, as a failed deploy's is
//! (`deploy_failure::check_held_back`): one that could reach production, or
//! doesn't say, is never started, and the standing says it is a person's.

use common::outside_cause::{Cause, Class, Kept, CODE, FIELD, TOLD_FIELD, TOLD_HELD_FIELD};
use common::red_reach::Reach;
use serde_json::Value;
use tracing::{info, warn};

use super::pr_watch::{Candidate, Seen};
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

/// The failing check runs of `failing` the reading's check covers, and the
/// workflow runs they belong to: `check` is a workflow's name, or the
/// check's own. `workflows` is GitHub's list of the commit's workflow runs.
pub fn about(
    check: &str,
    failing: &[String],
    listing: &Value,
    workflows: &[Value],
) -> (Vec<String>, Vec<u64>) {
    let all: &[Value] = listing["check_runs"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    let mut names = Vec::new();
    let mut runs = Vec::new();
    for c in super::quarantine::failed_checks(all) {
        let of_check = c.name == check
            || c.workflow_run_id.is_some_and(|id| {
                workflows
                    .iter()
                    .any(|w| w["id"].as_u64() == Some(id) && w["name"].as_str() == Some(check))
            });
        if !of_check || !failing.contains(&c.name) {
            continue;
        }
        if let Some(id) = c.workflow_run_id.filter(|id| !runs.contains(id)) {
            runs.push(id);
        }
        names.push(c.name);
    }
    (names, runs)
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

/// Why running `k`'s check again is held back, read now; "" when it stays
/// out of production.
async fn held_back(state: &WorkerState, github: &GitHubClient, c: &Candidate, k: &Kept) -> String {
    let here = super::deploy_failure::At {
        team_id: &c.team_id,
        owner: &c.owner,
        repo: &c.repo,
        sha: &k.cause.head,
        base: "",
        check: true,
    };
    super::deploy_failure::check_held_back(state, github, &here, &k.runs)
        .await
        .unwrap_or_default()
}

/// The reading that may hold the pull request at this look. The checks it
/// is about are read from GitHub once and kept with it.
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
        (k.cause.checks, k.runs) = about(&k.cause.check, &seen.failing, &listing, &workflows);
        if k.at.is_empty() {
            k.at = now.clone();
        }
        if k.cause.checks.is_empty() {
            return Held::default();
        }
    }
    if k.reach_due(&now) {
        k.cause.held = held_back(state, github, c, &k).await;
        k.reach_at = now.clone();
    }
    if k != before {
        write(state, &c.team_id, &c.run_id, &k, Some(&c.outside_json)).await;
    }
    k.cause.starts_again = starts_again(&k, github.installation_id());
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

/// After the standing is decided: the person is told once for this cause,
/// whatever the commit, once more if the check turns out to be theirs to
/// start, and the check is run again when its turn comes.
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
    if let Some(text) = note(s, &c.person) {
        let key = cause.key();
        let mut first = super::pr_watch::claim(state, c, TOLD_FIELD, &key).await;
        if !cause.held.is_empty() {
            first |= super::pr_watch::claim(state, c, TOLD_HELD_FIELD, &key).await;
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
                super::pr_watch::release(state, c, TOLD_FIELD, &key).await;
                super::pr_watch::release(state, c, TOLD_HELD_FIELD, &key).await;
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
    // The record this look read. One it just completed is next look's.
    let Some(k) = c.outside.as_ref().filter(|k| !k.cause.checks.is_empty()) else {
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
    next.reach_at = now.clone();
    next.cause.held = held_back(state, github, c, k).await;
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
/// reading again, so there is nothing to fix here. A failure with other
/// words on the same checks ends the reading.
pub(crate) async fn same_red(
    state: &WorkerState,
    github: &GitHubClient,
    (team_id, run_id): (&str, &str),
    (owner, repo, pr): (&str, &str, u64),
    failing: &[String],
    logs: &str,
) -> bool {
    if failing.is_empty() {
        return false;
    }
    let Some(item) = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
    else {
        return false;
    };
    let Some(c) = super::pr_watch::candidate_of(&item) else {
        return false;
    };
    let Some(mut k) = c.outside.filter(|k| !k.cause.checks.is_empty()) else {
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
    // The reading's words came from the same reader.
    let said = super::ci_repro::read_failure(github, owner, repo, pr, &k.cause.check, logs)
        .await
        .map(|e| e.error)
        .unwrap_or_default();
    if k.same_red(failing, &format!("{said}\n{logs}")) {
        info!(
            run_id,
            pr, "The check waits on the same thing outside the code: no fix round"
        );
        return true;
    }
    if failing.iter().all(|f| k.cause.checks.contains(f)) {
        k.over = true;
        write(state, team_id, run_id, &k, Some(&c.outside_json)).await;
    }
    false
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
        assert_eq!(
            about("Deploy Staging", &failing, &listing, &workflows),
            (vec!["plan".to_string()], vec![7])
        );
        // A check outside Actions is known by its own name.
        assert_eq!(
            about("unit", &failing, &listing, &[]),
            (vec!["unit".to_string()], vec![8])
        );
        assert_eq!(
            about("Lint", &failing, &listing, &workflows),
            (vec![], vec![])
        );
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
