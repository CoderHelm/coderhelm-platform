//! A run waiting for another change to merge (`awaiting_change`,
//! `common::change_wait`): the wait itself, its one note, and what the run
//! does when the change moves (a merge webhook, the 15-minute sweep).

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use common::change_wait::{self as cw, Dependency, OtherWork, Settled};
use common::run_status::AWAITING_CHANGE;
use tracing::{info, warn};

use super::{add_progress_note, attr_s, RunUsageValues};
use crate::clients::github::GitHubClient;
use crate::models::{TicketMessage, TicketSource, TokenUsage};
use crate::WorkerState;
use common::run_status::EndedValues;

/// The team's latest run for each ticket key, as [`OtherWork`].
async fn other_work(state: &WorkerState, team_id: &str, keys: &[String]) -> Vec<OtherWork> {
    let mut out = Vec::new();
    for key in keys.iter().take(8) {
        let Ok(page) = state
            .dynamo
            .query()
            .table_name(&state.config.runs_table_name)
            .index_name("ticket-index")
            .key_condition_expression("team_id = :t AND ticket_id = :k")
            .expression_attribute_values(":t", attr_s(team_id))
            .expression_attribute_values(":k", attr_s(key))
            .send()
            .await
        else {
            continue;
        };
        let mut items: Vec<&HashMap<String, AttributeValue>> = page.items().iter().collect();
        items.sort_by_key(|i| std::cmp::Reverse(s(i, "run_id").to_string()));
        if let Some(i) = items.first() {
            out.push(OtherWork {
                ticket: key.clone(),
                ..work_of(i)
            });
        }
    }
    out
}

/// A run's record as [`OtherWork`].
fn work_of(i: &HashMap<String, AttributeValue>) -> OtherWork {
    let waits = Dependency::from_json(s(i, cw::FIELD))
        .filter(|_| s(i, "status") == AWAITING_CHANGE)
        .map(|d| d.parts())
        .unwrap_or_default();
    OtherWork {
        ticket: s(i, "ticket_id").to_string(),
        run_id: s(i, "run_id").to_string(),
        repo: s(i, "repo").to_string(),
        pr: n(i, "pr_number"),
        status: s(i, "status").to_string(),
        waits_on: waits.into_iter().map(|d| d.ticket).collect(),
    }
}

/// The team's newest run of every other ticket on the same feature: filed
/// under the same words before the title's colon (`cw::feature_of`), or
/// naming the same spec change (`cw::spec_changes`).
async fn sibling_work(state: &WorkerState, msg: &TicketMessage) -> Vec<OtherWork> {
    let feature = cw::feature_of(&msg.title);
    let specs = cw::spec_changes(&msg.body);
    if feature.is_none() && specs.is_empty() {
        return Vec::new();
    }
    let mut any: Vec<String> = Vec::new();
    let mut values: Vec<(String, AttributeValue)> = Vec::new();
    if let Some(f) = &feature {
        any.push("begins_with(title, :feature)".into());
        values.push((":feature".into(), attr_s(&format!("{f}:"))));
    }
    for (i, spec) in specs.iter().take(4).enumerate() {
        any.push(format!("contains(ticket_body, :spec{i})"));
        values.push((
            format!(":spec{i}"),
            attr_s(&format!("openspec/changes/{spec}")),
        ));
    }
    let expr = any.join(" OR ");
    let filter = super::team_runs::Filter {
        expr: &expr,
        names: vec![("#s", "status")],
        values: values
            .iter()
            .map(|(k, v)| (k.as_str(), v.clone()))
            .collect(),
        projection: Some("run_id, ticket_id, repo, pr_number, #s, waiting_change"),
    };
    let runs = match super::team_runs::of_team(state, &msg.team_id, &filter).await {
        Ok(runs) => runs,
        Err(e) => {
            warn!(error = %e, "The runs on the same feature couldn't be read");
            return Vec::new();
        }
    };
    newest_of_each(runs.iter().map(work_of).collect())
}

/// The newest run of each ticket (run ids sort by time), oldest first.
fn newest_of_each(mut runs: Vec<OtherWork>) -> Vec<OtherWork> {
    runs.retain(|w| !w.ticket.is_empty());
    runs.sort_by(|a, b| b.run_id.cmp(&a.run_id));
    let mut out: Vec<OtherWork> = Vec::new();
    for w in runs {
        if !out.iter().any(|o| o.ticket.eq_ignore_ascii_case(&w.ticket)) {
            out.push(w);
        }
    }
    out.reverse();
    out
}

/// Whether the pull request is still open, asked now (`None`: it isn't one,
/// or can't be read).
async fn still_open(gh: &GitHubClient, repo: &str, pr: u64) -> Option<bool> {
    let (o, r) = repo.split_once('/')?;
    let p = gh.get_pull_request(o, r, pr).await.ok()?;
    Some(p["state"].as_str() == Some("open"))
}

fn s<'a>(i: &'a HashMap<String, AttributeValue>, k: &str) -> &'a str {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .map(|x| x.as_str())
        .unwrap_or("")
}

fn n(i: &HashMap<String, AttributeValue>, k: &str) -> u64 {
    i.get(k)
        .and_then(|v| v.as_n().ok())
        .and_then(|x| x.parse().ok())
        .unwrap_or(0)
}

/// Ticket keys the run's record links (`related_criteria`'s `from`).
fn linked_keys(related: &str) -> Vec<String> {
    serde_json::from_str::<Vec<serde_json::Value>>(related)
        .unwrap_or_default()
        .iter()
        .filter_map(|v| v["from"].as_str().map(str::to_string))
        .collect()
}

/// The changes this run waits for, from what the planner listed
/// (`waits_for`) and its `cause`: `None` when neither says the target is
/// missing, or no other change is found that is still open.
pub async fn dependency_for(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    cause: &str,
    waits_for: &[String],
) -> Option<Dependency> {
    let listed = waits_for.join("\n");
    if listed.trim().is_empty() && !cw::target_missing(cause) {
        return None;
    }
    let record = record(state, &msg.team_id, run_id)
        .await
        .unwrap_or_default();
    let linked = linked_keys(s(&record, "related_criteria"));
    let text = format!("{}\n{}", msg.title, msg.body);
    let mut keys = cw::ticket_keys(&listed);
    keys.extend(cw::ticket_keys(cause));
    keys.extend(linked.iter().cloned());
    keys.extend(cw::ticket_keys(&text));
    keys.retain(|k| !k.eq_ignore_ascii_case(&msg.ticket_id));
    let mut once: Vec<String> = Vec::new();
    keys.retain(|k| {
        let new = !once.contains(k);
        once.push(k.clone());
        new
    });
    let mut work = other_work(state, &msg.team_id, &keys).await;
    let mut siblings = sibling_work(state, msg).await;
    let own_repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
    let mut pulls = cw::pull_refs(&format!("{listed}\n{cause}"), &own_repo);
    // A run never waits for its own pull request.
    let own_pr = n(&record, "pr_number");
    pulls.retain(|(r, p)| !(*p == own_pr && r.eq_ignore_ascii_case(&own_repo)));
    // A change that merged or closed already is nothing to wait for: a run
    // whose record still says otherwise would plan again at once, over and
    // over.
    if let Ok(gh) = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        msg.installation_id,
        &state.http,
    ) {
        for w in work.iter_mut().chain(siblings.iter_mut()) {
            if w.pr > 0 && w.is_open() && still_open(&gh, &w.repo, w.pr).await == Some(false) {
                w.status = "closed".into();
            }
        }
        let mut open = Vec::new();
        for (repo, pr) in pulls {
            if still_open(&gh, &repo, pr).await == Some(true) {
                open.push((repo, pr));
            }
        }
        pulls = open;
    } else {
        pulls.clear();
    }
    let now = chrono::Utc::now().to_rfc3339();
    cw::find(
        &cw::Sources {
            cause,
            listed: &listed,
            ticket_text: &text,
            linked: &linked,
            own_ticket: &msg.ticket_id,
            work: &work,
            siblings: &siblings,
            pulls: &pulls,
        },
        &now,
    )
}

async fn record(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
) -> Option<HashMap<String, AttributeValue>> {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .send()
        .await
        .ok()?
        .item()
        .cloned()
}

/// The run waits for `dep`: kept on the run (its page shows it), the
/// ticket told once, the continuation kept for when it merges. Never a
/// failure and never a plan-check failure. `false`: the wait could not be
/// written, so the run is not waiting (the caller carries on with it).
pub async fn begin(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    mut dep: Dependency,
    usage: &TokenUsage,
) -> bool {
    let earlier = record(state, &msg.team_id, run_id)
        .await
        .and_then(|r| Dependency::from_json(s(&r, cw::FIELD)));
    let told = !cw::should_note(earlier.as_ref(), &dep);
    dep.noted = true;
    super::recover::keep_resume_message(state, msg, run_id).await;
    let line = cw::note(&dep);
    let delta = usage.unrecorded();
    let res = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(
            "SET #s = :s, status_run_id = :sri, #w = :w, error_message = :em, current_pass = :cp, \
             updated_at = :t, \
             tokens_in = if_not_exists(tokens_in, :uzero) + :ti, tokens_out = if_not_exists(tokens_out, :uzero) + :to, \
             cache_read_tokens = if_not_exists(cache_read_tokens, :uzero) + :crt, cache_write_tokens = if_not_exists(cache_write_tokens, :uzero) + :cwt, \
             cost_usd = if_not_exists(cost_usd, :uzero) + :c \
             REMOVE failed_pass, error_detail, error_kind, run_ending, wait_released_at",
        )
        .condition_expression(common::run_status::not_ended("#s"))
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#w", cw::FIELD)
        .ended_values()
        .expression_attribute_values(":s", attr_s(AWAITING_CHANGE))
        .expression_attribute_values(":sri", common::run_ending::working(common::run_ending::Working::AwaitingChange, run_id).sri_attr())
        .expression_attribute_values(":w", attr_s(&dep.to_json()))
        .expression_attribute_values(":em", attr_s(&line))
        .expression_attribute_values(":cp", attr_s("waiting"))
        .expression_attribute_values(":t", attr_s(&chrono::Utc::now().to_rfc3339()))
        .usage_values(&delta)
        .send()
        .await;
    if let Err(e) = res {
        warn!(run_id, error = %e, "Could not set the run waiting for another change");
        return false;
    }
    usage.mark_recorded(&delta);
    info!(run_id, dependency = %dep.label(), "Waiting for another change to merge");
    // The wait is one kind of order rule: written beside the person's rules
    // so Navigator shows it and refuses a rule that would close a loop with it.
    // The wait itself is unchanged whether or not this is written.
    if dep.rule_id.is_empty() {
        let now = chrono::Utc::now().timestamp();
        for rule in dep
            .parts()
            .iter()
            .filter_map(|d| common::order_rules::from_dependency(&msg.ticket_id, d, now))
        {
            if let Err(e) =
                common::order_rules::add(&super::order_gate::rules(state), &msg.team_id, rule, &[])
                    .await
            {
                info!(run_id, error = %e.message(), "The wait is not kept as an order rule");
            }
        }
    }
    if !told {
        add_progress_note(state, &msg.team_id, run_id, &line).await;
        tell_ticket(state, msg, &line, "Waiting for another change").await;
    }
    true
}

/// The planned work that can be built now, and the rest, which waits for a
/// change that is still open: `None` when nothing waits. A task that says it
/// waits ("import the hook once it merges") but whose change can't be found,
/// or has merged, is work like any other.
pub async fn split_planned(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    items: &[String],
) -> (Vec<String>, Option<Dependency>) {
    let (waiting, now): (Vec<String>, Vec<String>) =
        items.iter().cloned().partition(|i| cw::task_waits(i));
    if waiting.is_empty() {
        return (now, None);
    }
    let listed = super::run_plan_files(state, msg)
        .await
        .and_then(|p| p.fix)
        .map(|d| d.waits_for)
        .unwrap_or_default();
    match dependency_for(state, msg, run_id, &waiting.join("\n"), &listed).await {
        Some(dep) => (now, Some(cw::for_planned(&dep, &waiting))),
        None => (items.to_vec(), None),
    }
}

/// A run about to complete whose pull request still lists planned work that
/// needs another change: it waits for that change instead, and the pull
/// request stays a draft. `true`: it waits.
pub async fn hold_at_end(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    pr_number: u64,
    usage: &TokenUsage,
) -> bool {
    let Ok(gh) = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        msg.installation_id,
        &state.http,
    ) else {
        return false;
    };
    let body = match gh
        .get_pull_request(&msg.repo_owner, &msg.repo_name, pr_number)
        .await
    {
        Ok(p) => p["body"].as_str().unwrap_or("").to_string(),
        Err(_) => return false,
    };
    let items = super::finish_planned::listed(&body);
    match split_planned(state, msg, run_id, &items).await {
        // Work left that waits for nothing is not this wait's to hide.
        (now, Some(dep)) if now.is_empty() => begin(state, msg, run_id, dep, usage).await,
        _ => false,
    }
}

/// The changes the planned work of an open pull request waited for merged:
/// the base branch goes into the pull request's, and a planned-work round
/// starts with exactly that work.
async fn resume_planned(
    state: &WorkerState,
    item: &HashMap<String, AttributeValue>,
    dep: &Dependency,
    gh: &GitHubClient,
) -> Option<bool> {
    let team_id = s(item, "team_id");
    let run_id = s(item, "run_id");
    let round = super::finish_planned::first_round_of(&dep.planned, chrono::Utc::now())?;
    if !claim_release(state, team_id, run_id).await {
        return None;
    }
    if let Some((o, r)) = s(item, "repo").split_once('/') {
        let base = match s(item, "base_branch") {
            "" => gh.get_default_branch(o, r).await.unwrap_or_default(),
            b => b.to_string(),
        };
        let branch = s(item, "branch");
        let merged = match super::shared_branch::check(state, gh, team_id, o, r, branch).await {
            Ok(()) => {
                let message = format!("Merge {base} into {branch}");
                gh.merge_branch(o, r, branch, &base, &message).await
            }
            Err(e) => Err(e),
        };
        if !matches!(merged, Ok(true)) {
            // The conflict pass takes it: the round still starts.
            warn!(
                run_id,
                "The base branch couldn't be merged into the waiting pull request yet"
            );
        }
    }
    super::round::record(state, team_id, run_id, &round).await;
    let res = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(
            "SET #s = :s, status_run_id = :sri, current_pass = :s, updated_at = :t \
             REMOVE error_message",
        )
        .condition_expression("#s = :w")
        .expression_attribute_names("#s", "status")
        .expression_attribute_values(":w", attr_s(AWAITING_CHANGE))
        .expression_attribute_values(":s", attr_s(common::run_status::AWAITING_CI))
        .expression_attribute_values(
            ":sri",
            common::run_ending::working(common::run_ending::Working::AwaitingCi, run_id).sri_attr(),
        )
        .expression_attribute_values(":t", attr_s(&chrono::Utc::now().to_rfc3339()))
        .send()
        .await;
    if let Err(e) = res {
        warn!(run_id, error = %e, "The waiting pull request couldn't go on; the next check tries again");
        return None;
    }
    let body = serde_json::json!({
        "type": "resume",
        "team_id": team_id,
        "run_id": run_id,
        "installation_id": n(item, "installation_id"),
    });
    let sent = state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(body.to_string())
        .delay_seconds(5)
        .send()
        .await
        .is_ok();
    add_progress_note(
        state,
        team_id,
        run_id,
        &format!(
            "{} merged: building the planned work that needed it",
            dep.label()
        ),
    )
    .await;
    Some(sent)
}

async fn tell_ticket(state: &WorkerState, msg: &TicketMessage, line: &str, title: &str) {
    let say = common::conversation::Say::status("run", line);
    if matches!(msg.source, TicketSource::Github) && msg.issue_number > 0 {
        let Ok(gh) = GitHubClient::new(
            &state.secrets.github_app_id,
            &state.secrets.github_private_key,
            msg.installation_id,
            &state.http,
        ) else {
            return;
        };
        if let Err(e) =
            super::conversation::github(&gh, &msg.repo_owner, &msg.repo_name, msg.issue_number, say)
                .await
        {
            warn!(error = %e, "Could not tell the issue about the wait");
        }
    } else if matches!(msg.source, TicketSource::Jira) && !msg.ticket_id.is_empty() {
        if let Err(e) =
            super::conversation::jira(state, &msg.team_id, &msg.ticket_id, say, "status", title)
                .await
        {
            warn!(error = %e, "Could not tell the ticket about the wait");
        }
    }
}

/// What [`check_all`] did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Checked {
    pub waiting: usize,
    pub resumed: usize,
    pub stopped: usize,
}

/// Every waiting run (of `team`, or all): its dependency read again, and
/// the run resumed (merged: planned again against the new base), stopped
/// as "needs you" (closed without merging), or left waiting with its
/// page saying why (the dependency's run stopped).
pub async fn check_all(state: &WorkerState, team: Option<&str>) -> Checked {
    check_scoped(state, team, "", 0).await
}

/// A pull request of the team moved (a merge, a close, a reopen as GitHub
/// reports it): the team's waiting runs read their change again, and a run
/// stopped because this change closed goes back to waiting at once when it
/// is reopened (or on when it merged). The sweep is the backstop.
pub async fn check_change(
    state: &WorkerState,
    msg: &common::messages::ChangeWaitCheckMessage,
) -> Checked {
    check_scoped(state, Some(&msg.team_id), &msg.repo, msg.pr).await
}

/// [`check_all`], with the stopped runs read only for the change `repo`
/// `pr` that moved (empty and 0: every change).
async fn check_scoped(state: &WorkerState, team: Option<&str>, repo: &str, pr: u64) -> Checked {
    let mut out = Checked::default();
    // Read to the last page either way: one team's waiting runs by the
    // status index, or every team's runs by key (a capped scan of the runs
    // table stopped before the later runs).
    let read = match team {
        Some(t) => {
            super::team_runs::read_all(|start| async move {
                state
                    .dynamo
                    .query()
                    .table_name(&state.config.runs_table_name)
                    .index_name("status-index")
                    .key_condition_expression("team_id = :t AND begins_with(status_run_id, :p)")
                    .expression_attribute_values(":t", attr_s(t))
                    .expression_attribute_values(":p", attr_s(&format!("{AWAITING_CHANGE}#")))
                    .set_exclusive_start_key(start)
                    .send()
                    .await
                    .map(|p| (p.items().to_vec(), p.last_evaluated_key().cloned()))
                    .map_err(|e| e.to_string())
            })
            .await
        }
        None => {
            let filter = super::team_runs::Filter {
                expr: "#s = :w",
                names: vec![("#s", "status")],
                values: vec![(":w", attr_s(AWAITING_CHANGE))],
                projection: None,
            };
            Ok(super::team_runs::matching(state, "Waiting runs", &filter).await)
        }
    };
    let items: Vec<HashMap<String, AttributeValue>> = match read {
        Ok(items) => items,
        Err(e) => {
            warn!(error = %e, "Waiting runs couldn't be listed");
            Vec::new()
        }
    }
    .into_iter()
    .filter(|i| s(i, "status") == AWAITING_CHANGE)
    .collect();
    out.waiting = items.len();
    for item in items {
        match check_one(state, &item).await {
            Some(true) => out.resumed += 1,
            Some(false) => out.stopped += 1,
            None => {}
        }
    }
    // Runs that stopped because their change closed: reopened, they wait
    // for it again; merged, they go on (a pull request event for the team
    // reads them at once; the 15-minute sweep reads every team's).
    out.resumed += check_closed(state, team, repo, pr).await;
    info!(
        waiting = out.waiting,
        resumed = out.resumed,
        stopped = out.stopped,
        "Waiting runs checked"
    );
    out
}

/// Every run that stopped because the change it waited for closed: when
/// that change is reopened the run waits for it again, and when it merged
/// the run goes on. Returns how many went back.
async fn check_closed(state: &WorkerState, team: Option<&str>, repo: &str, pr: u64) -> usize {
    let filter = super::team_runs::Filter {
        expr: "#s = :n AND attribute_exists(#w)",
        names: vec![("#s", "status"), ("#w", cw::FIELD)],
        values: vec![(":n", attr_s(common::run_wake::WAITING))],
        projection: None,
    };
    let items = match team {
        Some(t) => match super::team_runs::of_team(state, t, &filter).await {
            Ok(items) => items,
            Err(e) => {
                warn!(error = %e, "Runs whose change closed couldn't be listed");
                Vec::new()
            }
        },
        None => super::team_runs::matching(state, "Runs whose change closed", &filter).await,
    };
    let mut back = 0;
    for item in items {
        if s(&item, "status") != common::run_status::NEEDS_INPUT {
            continue;
        }
        // Only a run whose wait is the closed change's stop: a run that went
        // on after its change merged keeps the field, and a later wait of
        // another kind is that wait's to end.
        let wait = common::run_wait::WaitingOn::of_item(&item).unwrap_or_default();
        if !cw::waits_on_close(&wait.action) {
            continue;
        }
        let Some(dep) = Dependency::from_json(s(&item, cw::FIELD)) else {
            continue;
        };
        // An event reads only the runs of the change it reports.
        if !cw::moved_is(&dep, repo, pr) {
            continue;
        }
        // The closed change: the stop keeps it first on the run.
        let Some((o, r)) = dep.repo.split_once('/') else {
            continue;
        };
        if dep.pr == 0 {
            continue;
        }
        let Ok(gh) = GitHubClient::new(
            &state.secrets.github_app_id,
            &state.secrets.github_private_key,
            n(&item, "installation_id"),
            &state.http,
        ) else {
            continue;
        };
        let pr = gh.get_pull_request(o, r, dep.pr).await.ok();
        let moved = cw::after_close(pr.as_ref().map(|p| {
            (
                p["state"].as_str().unwrap_or("closed"),
                p["merged"].as_bool().unwrap_or(false),
            )
        }));
        let Some(moved) = moved else {
            continue;
        };
        let team_id = s(&item, "team_id");
        let run_id = s(&item, "run_id");
        let line = cw::note(&dep);
        // Back to waiting, only while it still waits on a person.
        let res = state
            .dynamo
            .update_item()
            .table_name(&state.config.runs_table_name)
            .key("team_id", attr_s(team_id))
            .key("run_id", attr_s(run_id))
            .update_expression(
                "SET #s = :s, status_run_id = :sri, error_message = :em, current_pass = :cp, \
                 updated_at = :t REMOVE waiting_on",
            )
            .condition_expression("#s = :n")
            .expression_attribute_names("#s", "status")
            .expression_attribute_values(":s", attr_s(AWAITING_CHANGE))
            .expression_attribute_values(
                ":sri",
                common::run_ending::working(common::run_ending::Working::AwaitingChange, run_id)
                    .sri_attr(),
            )
            .expression_attribute_values(":n", attr_s(common::run_wake::WAITING))
            .expression_attribute_values(":em", attr_s(&line))
            .expression_attribute_values(":cp", attr_s("waiting"))
            .expression_attribute_values(":t", attr_s(&chrono::Utc::now().to_rfc3339()))
            .send()
            .await;
        if res.is_err() {
            continue;
        }
        add_progress_note(
            state,
            team_id,
            run_id,
            &match moved {
                cw::AfterClose::Reopened => {
                    format!(
                        "{} was reopened: the run waits for it to merge again",
                        dep.label()
                    )
                }
                cw::AfterClose::Merged => {
                    format!("{} merged after all: the run goes on", dep.label())
                }
            },
        )
        .await;
        back += 1;
        if moved == cw::AfterClose::Merged {
            if let Some(now) = record(state, team_id, run_id).await {
                check_one(state, &now).await;
            }
        }
    }
    back
}

/// `Some(true)`: resumed; `Some(false)`: stopped for a person; `None`:
/// still waiting.
async fn check_one(state: &WorkerState, item: &HashMap<String, AttributeValue>) -> Option<bool> {
    let team_id = s(item, "team_id");
    let run_id = s(item, "run_id");
    let mut dep = Dependency::from_json(s(item, cw::FIELD))?;
    let by_rule = !dep.rule_id.is_empty();
    let gh = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        n(item, "installation_id"),
        &state.http,
    )
    .ok()?;
    let settled = if by_rule {
        order_settle(state, item).await
    } else {
        let mut each = Vec::new();
        for mut part in dep.parts() {
            let settled = settle_part(state, team_id, &gh, &mut part).await;
            each.push((part, settled));
        }
        let (left, settled) = cw::settle_all(&dep, each);
        // A change of several merged, or a pull request opened since: the
        // page names what the run waits for now.
        if settled != Settled::Merged && left != dep {
            set_dependency(state, team_id, run_id, &left).await;
            if left.label() != dep.label() && settled == Settled::Waiting {
                set_line(state, team_id, run_id, &cw::note(&left)).await;
            }
            dep = left;
        }
        settled
    };
    let mut next = super::recover::ticket_message_for(item)?;
    match settled {
        Settled::Waiting => None,
        Settled::DependencyStuck(why) => {
            let line = cw::stuck_line(&dep, &why);
            if s(item, "error_message") != line {
                set_line(state, team_id, run_id, &line).await;
                add_progress_note(state, team_id, run_id, &line).await;
            }
            None
        }
        Settled::ClosedUnmerged => {
            let reason = cw::closed_reason(&dep);
            add_progress_note(state, team_id, run_id, &reason).await;
            tell_ticket(
                state,
                &next,
                &reason,
                "The change this run waited for closed",
            )
            .await;
            let needs = common::run_recovery::NeedsYou {
                pause: None,
                kind: common::run_recovery::Kind::NeedsPerson,
                why: common::handback::HumanOnly::ProductDecision,
                action: cw::closed_action(&dep),
                detail: reason,
            };
            super::recover::stop_for_person(
                state,
                &next,
                run_id,
                &needs,
                &TokenUsage::default(),
                0,
            )
            .await;
            Some(false)
        }
        Settled::Merged if !dep.planned.is_empty() => resume_planned(state, item, &dep, &gh).await,
        Settled::Merged => {
            if !claim_release(state, team_id, run_id).await {
                return None;
            }
            // Planned again against the new base: the plan made before the
            // merge said there was nothing to change yet.
            if let Some((o, r)) = s(item, "repo").split_once('/') {
                if let Ok(b) = gh.get_default_branch(o, r).await {
                    next.base_branch = b;
                }
            }
            super::plan::unmark_plan_run(state, &next).await;
            super::checkpoint_back_to_plan(state, team_id, run_id).await;
            let line = if by_rule {
                "What this ticket waited on is done: the run starts now".to_string()
            } else {
                format!(
                    "{} merged: planning again against the new base and going on",
                    dep.label()
                )
            };
            let body = serde_json::to_string(&crate::models::WorkerMessage::Ticket(*next)).ok()?;
            let sent = state
                .sqs
                .send_message()
                .queue_url(&state.config.ticket_queue_url)
                .message_body(body)
                .delay_seconds(5)
                .send()
                .await
                .is_ok();
            if sent {
                add_progress_note(state, team_id, run_id, &line).await;
            }
            Some(sent)
        }
    }
}

/// Where one change of the wait stands. Its pull request may have opened
/// after the wait began, or a new run of its ticket may have opened another
/// one after the first closed: `part` follows the ticket's newest run.
async fn settle_part(
    state: &WorkerState,
    team_id: &str,
    gh: &GitHubClient,
    part: &mut Dependency,
) -> Settled {
    let newest = if part.ticket.is_empty() {
        None
    } else {
        other_work(state, team_id, std::slice::from_ref(&part.ticket))
            .await
            .into_iter()
            .next()
    };
    let read = |d: Dependency| async move {
        match d.repo.split_once('/') {
            Some((o, r)) if d.pr > 0 => gh.get_pull_request(o, r, d.pr).await.ok(),
            _ => None,
        }
    };
    let follow = |part: &mut Dependency, w: &OtherWork| {
        part.repo = w.repo.clone();
        part.pr = w.pr;
        part.run_id = w.run_id.clone();
    };
    if let Some(w) = newest.as_ref().filter(|_| part.pr == 0) {
        follow(part, w);
    }
    let mut pr = read(part.clone()).await;
    let closed = |p: &Option<serde_json::Value>| {
        p.as_ref().is_some_and(|p| {
            p["state"].as_str() == Some("closed") && !p["merged"].as_bool().unwrap_or(false)
        })
    };
    if closed(&pr) {
        if let Some(w) = newest
            .as_ref()
            .filter(|w| w.is_open() && w.run_id != part.run_id)
        {
            follow(part, w);
            pr = read(part.clone()).await;
        }
    }
    let status = newest
        .as_ref()
        .filter(|w| w.run_id == part.run_id)
        .map(|w| w.status.clone());
    let pr = pr.as_ref().map(|p| {
        (
            p["state"].as_str().unwrap_or("open"),
            p["merged"].as_bool().unwrap_or(false),
        )
    });
    cw::settle(pr, status.as_deref())
}

/// Where a run held by order rules stands: its ticket's binding rules, read
/// again now (a rule met or removed releases it; one still unmet keeps the
/// line on the run page current).
async fn order_settle(state: &WorkerState, item: &HashMap<String, AttributeValue>) -> Settled {
    let team_id = s(item, "team_id");
    let held = super::order_gate::start_blockers(
        state,
        team_id,
        n(item, "installation_id"),
        s(item, "ticket_id"),
    )
    .await;
    if held.is_empty() {
        return Settled::Merged;
    }
    let line = super::order_gate::wait_line(&held);
    let run_id = s(item, "run_id");
    if s(item, "error_message") != line {
        set_line(state, team_id, run_id, &line).await;
    }
    // A person changed what it waits on: the run's own record follows, so
    // every page names the rule that holds it now.
    if let (Some(first), Some(dep)) = (held.first(), Dependency::from_json(s(item, cw::FIELD))) {
        let next = held_by(&dep, first, &held, &line);
        if next != dep {
            set_dependency(state, team_id, run_id, &next).await;
        }
    }
    Settled::Waiting
}

/// `dep` as the rules that hold the run now say it. When it began and that
/// the ticket was told stay: one wait, one note.
fn held_by(
    dep: &Dependency,
    first: &common::order_rules::Blocker,
    held: &[common::order_rules::Blocker],
    line: &str,
) -> Dependency {
    Dependency {
        ticket: first.object_key.clone().unwrap_or_default(),
        rule_id: first.rule_id.clone(),
        line: line.to_string(),
        waits_for: super::order_gate::waits_for(held),
        since: dep.since.clone(),
        noted: dep.noted,
        ..Dependency::default()
    }
}

async fn set_dependency(state: &WorkerState, team_id: &str, run_id: &str, dep: &Dependency) {
    let res = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET #w = :w")
        .condition_expression("#s = :a")
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#w", cw::FIELD)
        .expression_attribute_values(":a", attr_s(AWAITING_CHANGE))
        .expression_attribute_values(":w", attr_s(&dep.to_json()))
        .send()
        .await;
    if let Err(e) = res {
        warn!(run_id, error = %e, "What the run waits on was not written again");
    }
}

/// Whether this check is the one that sends the waiting run on. Checks come
/// from pull requests, deploys, the sweep and a person's change of the order,
/// and two at once must not start one run twice.
async fn claim_release(state: &WorkerState, team_id: &str, run_id: &str) -> bool {
    let now = chrono::Utc::now().timestamp();
    let res = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET #r = :now")
        .condition_expression("#s = :w AND (attribute_not_exists(#r) OR #r < :old)")
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#r", cw::RELEASED)
        .expression_attribute_values(":w", attr_s(AWAITING_CHANGE))
        .expression_attribute_values(":now", AttributeValue::N(now.to_string()))
        .expression_attribute_values(
            ":old",
            AttributeValue::N((now - cw::RELEASE_SECS).to_string()),
        )
        .send()
        .await;
    match res {
        Ok(_) => true,
        Err(e)
            if e.as_service_error()
                .is_some_and(|x| x.is_conditional_check_failed_exception()) =>
        {
            info!(
                run_id,
                "The waiting run was sent on already, or is no longer waiting"
            );
            false
        }
        Err(e) => {
            warn!(run_id, error = %e, "The waiting run couldn't be claimed; the next check tries again");
            false
        }
    }
}

async fn set_line(state: &WorkerState, team_id: &str, run_id: &str, line: &str) {
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET error_message = :em, updated_at = :t")
        .condition_expression("#s = :w")
        .expression_attribute_names("#s", "status")
        .expression_attribute_values(":w", attr_s(AWAITING_CHANGE))
        .expression_attribute_values(":em", attr_s(line))
        .expression_attribute_values(":t", attr_s(&chrono::Utc::now().to_rfc3339()))
        .send()
        .await;
}

/// A run left failed because its plan "waits for nothing" while it waits
/// for another change (before this release): the self-heal sweep sets it
/// waiting, with no new plan before that change merges.
pub async fn wait_failed_run(state: &WorkerState, item: &HashMap<String, AttributeValue>) -> bool {
    let Some(super::recover::Resend::Ticket(msg)) = super::recover::resend_for(item) else {
        return false;
    };
    let cause = s(item, "error_message");
    let Some(dep) = dependency_for(state, &msg, s(item, "run_id"), cause, &[]).await else {
        return false;
    };
    // `begin` writes only over a run that isn't ended; a failed run is not.
    begin(state, &msg, s(item, "run_id"), dep, &TokenUsage::default()).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::order_rules::{Blocker, Tri};

    fn blocker(id: &str, key: Option<&str>, waits_for: &str) -> Blocker {
        Blocker {
            rule_id: id.into(),
            text: format!("Waits on {waits_for}"),
            object_key: key.map(str::to_string),
            waits_for: waits_for.into(),
            met: Tri::No,
        }
    }

    #[test]
    fn a_ticket_is_waited_for_by_its_newest_run() {
        let run = |ticket: &str, id: &str, pr: u64| OtherWork {
            ticket: ticket.into(),
            run_id: id.into(),
            pr,
            ..Default::default()
        };
        let got = newest_of_each(vec![
            run("TK-1", "01", 3),
            run("TK-2", "02", 0),
            run("TK-1", "03", 5),
            run("", "04", 9),
        ]);
        assert_eq!(got, vec![run("TK-2", "02", 0), run("TK-1", "03", 5)]);
    }

    #[test]
    fn a_wait_names_the_rule_that_holds_it_now_after_a_person_changes_the_order() {
        let before = Dependency {
            ticket: "ACME-9".into(),
            since: "2026-03-02T09:00:00Z".into(),
            noted: true,
            rule_id: "r1".into(),
            line: "Waits on ACME-9 to merge.".into(),
            waits_for: "ACME-9 to merge".into(),
            ..Default::default()
        };
        let held = [
            blocker("r2", Some("ACME-7"), "ACME-7 to reach staging"),
            blocker("r3", None, "the rest of the sprint to be out"),
        ];
        let next = held_by(&before, &held[0], &held, "line");
        assert_eq!(
            (next.ticket.as_str(), next.rule_id.as_str()),
            ("ACME-7", "r2")
        );
        assert_eq!(
            next.waiting_for(),
            "ACME-7 to reach staging and the rest of the sprint to be out"
        );
        assert_eq!(next.since, before.since);
        assert!(next.noted, "the ticket is not told twice");
    }

    #[test]
    fn a_wait_from_before_the_words_were_kept_still_says_what_it_waits_for() {
        let dep = |ticket: &str, rule: &str| Dependency {
            ticket: ticket.into(),
            rule_id: rule.into(),
            ..Default::default()
        };
        assert_eq!(dep("ACME-9", "r1").waiting_for(), "ACME-9 to merge");
        assert_eq!(dep("ACME-9", "").waiting_for(), "ACME-9 to merge");
        assert_eq!(
            dep("", "r1").waiting_for(),
            "the rest of the sprint to be out"
        );
    }
}
