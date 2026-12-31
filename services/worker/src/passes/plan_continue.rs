//! A run builds every repository of its plan before it ends.
//!
//! The run record keeps the plan's repositories (`common::plan_repos`) and
//! the count it still owes (`plan_owed`). Every done or waiting ending is
//! written only while that count is 0 (`common::run_ending::PLAN_GATE`),
//! so a run whose plan still has tasks in a repository CoderHelm can write
//! to can't be written as done, waiting or handed off. This module is what
//! moves such a run on:
//!
//! - [`continue_if_owed`]: called before a fix round on its own review's
//!   findings and before any deferral. A finding the rest of the plan would
//!   satisfy is never deferred and never a person's: the run builds the
//!   repository it owes first, in a fresh step from the plan it already has
//!   (never planned again). Repositories whose pull request is open are
//!   skipped by their own checkpoints; the new pull request is linked to
//!   the others with the order they merge in.
//! - [`sweep`]: on deploy and every sweep, runs that still owe a
//!   repository (and runs from before the record kept the plan: finished,
//!   with their own review asking for changes) are picked up the same way.
//!
//! - [`after_step`]: a step whose done or waiting ending the end gate
//!   refused leaves the run "running" with nothing queued: the owed step is
//!   queued as that step ends. The sweep is the backstop: a "running" run
//!   that owes a repository, with no step queued and no write for
//!   [`ORPHAN_LEASE_SECS`], gets its step queued ([`orphaned`]).
//!
//! Each continuation is claimed on the run (`plan_continues`, bounded by
//! [`MAX_CONTINUES`]), so two deciders never start two steps, and a
//! repository that can't be built ends the run with a typed stop rather
//! than looping.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use common::plan_repos::{Next, PlanRepos, FIELD, OWED_FIELD, TAKEN_UP_FIELD};
use tracing::{info, warn};

use super::{attr_n, attr_s, steps};
use crate::WorkerState;

/// Continuations of one run's plan, at most.
pub const MAX_CONTINUES: u32 = 4;
/// The run record's count of continuations taken.
pub const CONTINUES_FIELD: &str = "plan_continues";
/// The code version the sweep last read a run's plan for (runs from before
/// the record kept it are read once per version).
pub const CHECKED_FIELD: &str = "plan_checked_version";
/// The run record's time its next step was queued (`steps::mark_queued`).
pub const STEP_QUEUED_FIELD: &str = "step_queued_at";
/// How long a "running" run that owes a repository may go without a write
/// and with no step queued before the sweep reads it as having no step: a
/// step's own time (the worker's 15 minutes) and some. The stuck-run sweep
/// (`lambda/stuck-run-cleanup`) leaves such a run to this one for longer
/// (a test reads both).
pub const ORPHAN_LEASE_SECS: i64 = 20 * 60;

/// What a claim on a "running" run must still find: no step queued since
/// `since` (the step that just ended started then, or the run's last write),
/// and, from the sweep, no write since the one it read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NoStep {
    pub since: String,
    pub updated: Option<String>,
}

/// What the run's plan asks now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Owed {
    /// The plan owes a repository and the run is building it (a step was
    /// queued now, or the run is in a step already).
    Building,
    /// Nothing is owed (or nothing could be started: the caller goes on).
    Nothing,
}

fn s<'a>(item: &'a HashMap<String, AttributeValue>, k: &str) -> &'a str {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .map_or("", |v| v.as_str())
}

fn n(item: &HashMap<String, AttributeValue>, k: &str) -> u64 {
    item.get(k)
        .and_then(|v| v.as_n().ok())
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

/// The plan as the record keeps it, with the record's pull requests.
pub fn of_item(item: &HashMap<String, AttributeValue>) -> Option<PlanRepos> {
    let p = PlanRepos::from_json(s(item, FIELD))?;
    let prs = common::run_prs::from_item(item);
    Some(p.with_prs(prs.iter().map(|r| (r.repo.as_str(), r.pr_number))))
}

/// What a run in `status` with `item`'s plan does: build what it owes when
/// nothing else is building it now. Pure: the sweep and the tests read it.
pub fn wants_continue(item: &HashMap<String, AttributeValue>, plan: &PlanRepos) -> bool {
    use common::run_status as st;
    let status = s(item, "status");
    matches!(plan.next(), Next::Build(_))
        && !st::ended_by_person(status)
        && ![st::MERGED, st::RETRIED, st::ARCHIVED].contains(&status)
        && !item.contains_key("guard_open")
        && n(item, CONTINUES_FIELD) < u64::from(MAX_CONTINUES)
}

/// The plan of a run from before the record kept it: the task list the run
/// itself wrote (`openspec/<repo>/tasks.md`, under the repository whose
/// `plan_run.txt` names this run).
async fn plan_from_store(
    state: &WorkerState,
    item: &HashMap<String, AttributeValue>,
) -> Option<PlanRepos> {
    let team_id = s(item, "team_id");
    let ticket = s(item, "ticket_id").to_lowercase();
    let run_id = s(item, "run_id");
    if team_id.is_empty() || ticket.is_empty() || run_id.is_empty() {
        return None;
    }
    let root = format!("teams/{team_id}/runs/{ticket}/openspec/");
    let listed = state
        .s3
        .list_objects_v2()
        .bucket(&state.config.bucket_name)
        .prefix(&root)
        .delimiter("/")
        .send()
        .await
        .ok()?;
    for p in listed.common_prefixes() {
        let Some(prefix) = p.prefix() else { continue };
        let prefix = prefix.trim_end_matches('/');
        let owner =
            super::read_s3_text(state, &format!("{prefix}/{}", super::plan::PLAN_RUN_FILE)).await;
        if owner.as_deref().map(str::trim) != Some(run_id) {
            continue;
        }
        let tasks = super::read_s3_text(state, &format!("{prefix}/tasks.md")).await?;
        let repo = prefix
            .rsplit('/')
            .next()
            .unwrap_or("")
            .replacen("__", "/", 1);
        return PlanRepos::of_tasks(&repo, &tasks);
    }
    None
}

/// Keeps the plan and what it owes on the run. The count is what the end
/// gate reads (`run_ending::PLAN_GATE`).
pub async fn record(state: &WorkerState, team_id: &str, run_id: &str, plan: &PlanRepos) {
    keep(state, team_id, run_id, plan, OWED_FIELD, TAKEN_UP_FIELD).await
}

/// The plan and its count in `field`; `other` goes.
async fn keep(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    plan: &PlanRepos,
    field: &str,
    other: &str,
) {
    let owed = plan.owed().len() as u64;
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET #p = :p, #o = :o REMOVE #x")
        .condition_expression("attribute_exists(run_id)")
        .expression_attribute_names("#p", FIELD)
        .expression_attribute_names("#o", field)
        .expression_attribute_names("#x", other)
        .expression_attribute_values(":p", attr_s(&plan.to_json()))
        .expression_attribute_values(":o", attr_n(owed))
        .send()
        .await
    {
        warn!(run_id, error = %e, "Could not keep the plan's repositories on the run");
    }
}

/// The repositories the run recorded, with its pull requests.
pub async fn repos_of(state: &WorkerState, team_id: &str, run_id: &str) -> Option<PlanRepos> {
    read_repos(state, team_id, run_id).await.ok().flatten()
}

/// The repository whose saved plan has `repo`'s tasks, when the run's plan
/// spans several: `None` for any other run, an error when it can't be read.
pub async fn plan_home(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    repo: &str,
) -> Result<Option<String>, ()> {
    let plan = read_repos(state, team_id, run_id).await?;
    Ok(plan
        .filter(|p| p.parts.len() > 1)
        .filter(|p| p.parts.iter().any(|a| a.repo.eq_ignore_ascii_case(repo)))
        .map(|p| p.plan_repo))
}

async fn read_repos(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
) -> Result<Option<PlanRepos>, ()> {
    let read = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .consistent_read(true)
        .send()
        .await;
    match read {
        Ok(o) => Ok(o.item.as_ref().and_then(of_item)),
        Err(e) => {
            warn!(run_id, error = %e, "Could not read the run's repositories");
            Err(())
        }
    }
}

/// A Retry takes up `from`'s plan: what that run recorded of its
/// repositories is `run_id`'s too. What held one back there is tried again.
/// Until it codes, this run may still ask a person something: it counts
/// what is owed apart, for its done ending only (`run_ending::DONE_GATE`).
pub async fn take_over(state: &WorkerState, team_id: &str, from: &str, run_id: &str) {
    if let Some(mut plan) = repos_of(state, team_id, from).await {
        for p in &mut plan.parts {
            p.held.clear();
        }
        keep(state, team_id, run_id, &plan, TAKEN_UP_FIELD, OWED_FIELD).await;
    }
}

/// The recorded pull requests that are merged: the repository and number.
pub async fn merged(
    github: &crate::clients::github::GitHubClient,
    parts: &[common::plan_repos::Part],
) -> Vec<(String, u64)> {
    let mut out = Vec::new();
    for p in parts.iter().filter(|p| p.pr > 0) {
        let Some((owner, name)) = p.repo.split_once('/') else {
            continue;
        };
        match github.get_pull_request(owner, name, p.pr).await {
            Ok(pr) if pr["merged"].as_bool() == Some(true) => out.push((p.repo.clone(), p.pr)),
            Ok(_) => {}
            Err(e) => {
                warn!(repo = %p.repo, pr = p.pr, error = %e, "Could not read the pull request")
            }
        }
    }
    out
}

/// A Retry ends before it coded because another run works on the pull
/// request: that run has the plan, and this one owes nothing of it.
pub async fn leave_taken_up(state: &WorkerState, team_id: &str, run_id: &str) {
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("REMOVE #x")
        .condition_expression("attribute_exists(run_id)")
        .expression_attribute_names("#x", TAKEN_UP_FIELD)
        .send()
        .await
    {
        warn!(run_id, error = %e, "Could not clear what the Retry took up");
    }
}

/// The run's plan is gone, was made anew or has nothing left to do: what it
/// recorded of the plan before is no longer its.
pub async fn forget(state: &WorkerState, team_id: &str, run_id: &str) {
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("REMOVE #p, #o, #x")
        .condition_expression("attribute_exists(run_id)")
        .expression_attribute_names("#p", FIELD)
        .expression_attribute_names("#o", OWED_FIELD)
        .expression_attribute_names("#x", TAKEN_UP_FIELD)
        .send()
        .await
    {
        warn!(run_id, error = %e, "Could not clear the earlier plan's repositories");
    }
}

/// What the run's last step kept as holding each repository back
/// (`plan_repos::Part::held`): the repository and what holds it.
pub async fn held(state: &WorkerState, team_id: &str, run_id: &str) -> Vec<(String, String)> {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("#p")
        .expression_attribute_names("#p", FIELD)
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
        .and_then(|i| PlanRepos::from_json(s(&i, FIELD)))
        .map(|p| p.parts.into_iter().map(|p| (p.repo, p.held)).collect())
        .unwrap_or_default()
}

/// Claims one continuation: the run goes back to running, once per
/// decider. False when another decision took it, or the bound is reached.
/// A claim whose step can't be queued is put back ([`release`]). A
/// "running" run is claimed only while it has no step (`no_step`).
async fn claim(
    state: &WorkerState,
    item: &HashMap<String, AttributeValue>,
    no_step: Option<&NoStep>,
) -> bool {
    let team_id = s(item, "team_id");
    let run_id = s(item, "run_id");
    let was = s(item, "status");
    let mut cond = "#s = :was AND attribute_not_exists(guard_open) \
                    AND (attribute_not_exists(#c) OR #c < :max)"
        .to_string();
    let mut extra: Vec<(&str, AttributeValue)> = Vec::new();
    if let Some(ns) = no_step {
        cond.push_str(" AND (attribute_not_exists(#q) OR #q < :since)");
        extra.push((":since", attr_s(&ns.since)));
        if let Some(u) = &ns.updated {
            cond.push_str(" AND updated_at = :upd");
            extra.push((":upd", attr_s(u)));
        }
    }
    let mut req = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(
            "SET #s = :run, status_run_id = :sri, current_pass = :cp, updated_at = :t, \
             #c = if_not_exists(#c, :zero) + :one REMOVE waiting_on, wait_reminded_at",
        )
        .condition_expression(cond)
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#c", CONTINUES_FIELD)
        .expression_attribute_values(":run", attr_s(common::run_status::RUNNING))
        .expression_attribute_values(
            ":sri",
            common::run_ending::working(common::run_ending::Working::Running, run_id).sri_attr(),
        )
        .expression_attribute_values(":cp", attr_s("plan"))
        .expression_attribute_values(":t", attr_s(&chrono::Utc::now().to_rfc3339()))
        .expression_attribute_values(":was", attr_s(was))
        .expression_attribute_values(":zero", attr_n(0))
        .expression_attribute_values(":one", attr_n(1))
        .expression_attribute_values(":max", attr_n(u64::from(MAX_CONTINUES)));
    if no_step.is_some() {
        req = req.expression_attribute_names("#q", STEP_QUEUED_FIELD);
    }
    for (k, v) in extra {
        req = req.expression_attribute_values(k, v);
    }
    let res = req.send().await;
    match res {
        Ok(_) => true,
        Err(e) => {
            if !format!("{e:?}").contains("ConditionalCheckFailed") {
                warn!(run_id, error = %e, "Could not claim building the rest of the plan");
            }
            false
        }
    }
}

/// What a claim changed, as the record had it before: the update that puts
/// it back (the status and its index key, the pass, the wait and its
/// reminder, and the continuation it counted) and its values. Pure: the
/// tests read it.
pub fn release_update(
    item: &HashMap<String, AttributeValue>,
) -> (String, Vec<(&'static str, AttributeValue)>) {
    let run_id = s(item, "run_id");
    let was = s(item, "status");
    let mut set = vec![
        "#s = :was",
        "status_run_id = :was_sri",
        "#c = #c - :one",
        "updated_at = :t",
    ];
    let mut remove = Vec::new();
    let mut values = vec![
        (":was", attr_s(was)),
        (":was_sri", common::run_ending::restored_sri(was, run_id)),
        (":one", attr_n(1)),
        (":t", attr_s(&chrono::Utc::now().to_rfc3339())),
    ];
    for (field, set_expr, key) in [
        ("current_pass", "current_pass = :was_cp", ":was_cp"),
        ("waiting_on", "waiting_on = :was_wo", ":was_wo"),
        ("wait_reminded_at", "wait_reminded_at = :was_wr", ":was_wr"),
    ] {
        match item.get(field) {
            Some(v) => {
                set.push(set_expr);
                values.push((key, v.clone()));
            }
            // The claim wrote the pass; the record had none.
            None if field == "current_pass" => remove.push(field),
            None => {}
        }
    }
    let mut expr = format!("SET {}", set.join(", "));
    if !remove.is_empty() {
        expr.push_str(&format!(" REMOVE {}", remove.join(", ")));
    }
    (expr, values)
}

/// Puts back a claim whose step couldn't be queued: the run is never left
/// running with no step (the sweep reads a running run as building), and
/// the continuation isn't spent. Only the claim this decider made is put
/// back: the run must still be running on it.
async fn release(state: &WorkerState, item: &HashMap<String, AttributeValue>) {
    let team_id = s(item, "team_id");
    let run_id = s(item, "run_id");
    let (expr, values) = release_update(item);
    let mut req = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(expr)
        .condition_expression("#s = :run AND status_run_id = :claimed AND #c > :zero")
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#c", CONTINUES_FIELD)
        .expression_attribute_values(":run", attr_s(common::run_status::RUNNING))
        .expression_attribute_values(
            ":claimed",
            common::run_ending::working(common::run_ending::Working::Running, run_id).sri_attr(),
        )
        .expression_attribute_values(":zero", attr_n(0));
    for (k, v) in values {
        req = req.expression_attribute_values(k, v);
    }
    if let Err(e) = req.send().await {
        warn!(run_id, error = %e, "Could not put back the claim on the rest of the plan");
    }
}

/// The run's continuations are spent and its plan still owes a repository
/// it isn't building: it stops with a typed reason instead of waiting
/// forever behind the end gate. Pure: the sweep and the tests read it.
pub fn spent(item: &HashMap<String, AttributeValue>, plan: &PlanRepos) -> bool {
    use common::run_status as st;
    let status = s(item, "status");
    matches!(plan.next(), Next::Build(_))
        && n(item, CONTINUES_FIELD) >= u64::from(MAX_CONTINUES)
        && !st::ended_by_person(status)
        && ![
            st::MERGED,
            st::RETRIED,
            st::ARCHIVED,
            st::FAILED,
            st::RUNNING,
            st::QUEUED,
            st::PENDING,
        ]
        .contains(&status)
}

/// Ends a run whose plan can't be built in its continuations: a typed stop
/// (never gated on the plan), naming the repositories it still owes.
async fn stop_spent(state: &WorkerState, item: &HashMap<String, AttributeValue>, plan: &PlanRepos) {
    let run_id = s(item, "run_id").to_string();
    let Some((msg, _)) = super::recheck::message_of(item) else {
        warn!(
            run_id,
            "The run's plan can't be built and its record can't be stopped from here"
        );
        return;
    };
    let owed = plan.owed().join(" and ");
    let why = format!(
        "The plan still has tasks in {owed}, and {MAX_CONTINUES} steps couldn't build them"
    );
    warn!(run_id, owed = %owed, "The plan's continuations are spent: the run stops");
    super::stop_run(
        state,
        &msg,
        &run_id,
        &why,
        common::run_ending::Stopped {
            reason: common::run_ending::Stop::Guard { why: why.clone() },
            tried: common::run_ending::Tried {
                steps: vec![format!("{MAX_CONTINUES} steps building {owed}")],
                ..Default::default()
            },
        },
        &crate::models::TokenUsage::default(),
        0,
    )
    .await;
}

/// Starts the step that builds what the plan owes, from the plan the run
/// already has. True when it is queued.
async fn start(
    state: &WorkerState,
    item: &HashMap<String, AttributeValue>,
    plan: &PlanRepos,
    why: &str,
    no_step: Option<&NoStep>,
) -> bool {
    let Some((mut msg, _)) = super::recheck::message_of(item) else {
        warn!(
            run_id = s(item, "run_id"),
            "The run's record lacks what a step needs: its plan stays owed"
        );
        return false;
    };
    // The plan is kept under the repository it was made in (the ticket's).
    if let Some((o, r)) = plan.plan_repo.split_once('/') {
        msg.repo_owner = o.to_string();
        msg.repo_name = r.to_string();
    }
    let run_id = s(item, "run_id").to_string();
    if state.config.ticket_queue_url.is_empty() || !steps::under_ceiling(msg.continuation) {
        return false;
    }
    if let Some(reason) = super::check_budget_exceeded(state, &msg.team_id).await {
        info!(run_id, reason = %reason, "The rest of the plan waits for the usage limit");
        return false;
    }
    if !claim(state, item, no_step).await {
        return false;
    }
    super::checkpoint_back_to_plan(state, &msg.team_id, &run_id).await;
    steps::save_mark(state, &msg.team_id, &run_id, "", 0, 0).await;
    let now_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;
    let next = steps::next_message(&msg, &run_id, now_ms);
    let step = steps::step_number(next.continuation);
    if !super::send_ticket_after(state, &next, steps::STEP_DELAY_SECS as u64).await {
        warn!(
            run_id,
            "The step that builds the rest of the plan couldn't be queued: the claim is put back"
        );
        release(state, item).await;
        return false;
    }
    steps::mark_queued(state, &msg.team_id, &run_id, step).await;
    let line = plan.building_line().unwrap_or_default();
    super::add_progress_note(state, &msg.team_id, &run_id, &format!("{line} ({why})")).await;
    info!(run_id, step, owed = ?plan.owed(), "Building the rest of the run's plan");
    true
}

/// The run's plan, from its record or, for a run from before the record
/// kept it, from the task list it wrote (recorded on the run once read).
pub async fn plan_of(
    state: &WorkerState,
    item: &HashMap<String, AttributeValue>,
) -> Option<PlanRepos> {
    if let Some(p) = of_item(item) {
        return Some(p);
    }
    let p = plan_from_store(state, item).await?;
    let prs = common::run_prs::from_item(item);
    let p = p.with_prs(prs.iter().map(|r| (r.repo.as_str(), r.pr_number)));
    record(state, s(item, "team_id"), s(item, "run_id"), &p).await;
    Some(p)
}

/// Builds what the run's plan owes before anything else about it is
/// decided (see the module comment).
pub async fn continue_if_owed(state: &WorkerState, team_id: &str, run_id: &str, why: &str) -> Owed {
    let Ok(out) = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .consistent_read(true)
        .send()
        .await
    else {
        return Owed::Nothing;
    };
    let Some(item) = out.item else {
        return Owed::Nothing;
    };
    continue_item(state, &item, why).await
}

/// A "running" run whose plan still owes a repository and that has no step:
/// none was queued since `since`. Pure: the tests read it.
pub fn no_step_since(
    item: &HashMap<String, AttributeValue>,
    plan: &PlanRepos,
    since: &str,
) -> bool {
    s(item, "status") == common::run_status::RUNNING
        && matches!(plan.next(), Next::Build(_))
        && !since.is_empty()
        && s(item, STEP_QUEUED_FIELD) < since
}

/// The sweep's backstop: a "running" run that owes a repository, with no
/// step queued after its last write, and no write for [`ORPHAN_LEASE_SECS`]
/// (no step can still be working on it). Pure: the tests read it.
pub fn orphaned(
    item: &HashMap<String, AttributeValue>,
    plan: &PlanRepos,
    now: chrono::DateTime<chrono::Utc>,
) -> Option<NoStep> {
    let updated = s(item, "updated_at");
    let at = chrono::DateTime::parse_from_rfc3339(updated).ok()?;
    let quiet = now.signed_duration_since(at.with_timezone(&chrono::Utc));
    (quiet.num_seconds() >= ORPHAN_LEASE_SECS && no_step_since(item, plan, updated)).then(|| {
        NoStep {
            since: updated.to_string(),
            updated: Some(updated.to_string()),
        }
    })
}

/// A step begins: endings asked for before it (by other messages) are not
/// its own. Returns its start time for [`after_step`].
pub fn step_began() -> String {
    let _ = common::run_ending::take_gated();
    chrono::Utc::now().to_rfc3339()
}

/// After a step ends (it started at `started`): each run it asked a done
/// or waiting ending for (`run_ending::take_gated`) that is still running
/// with nothing queued since, while its plan owes a repository, had that
/// ending refused by the end gate (`run_ending::PLAN_GATE`) and has no
/// step. The owed step is queued now. Returns how many were queued.
pub async fn after_step(state: &WorkerState, team_id: &str, started: &str) -> usize {
    let mut queued = 0;
    for run_id in common::run_ending::take_gated() {
        if team_id.is_empty() {
            continue;
        }
        let Ok(out) = state
            .dynamo
            .get_item()
            .table_name(&state.config.runs_table_name)
            .key("team_id", attr_s(team_id))
            .key("run_id", attr_s(&run_id))
            .consistent_read(true)
            .send()
            .await
        else {
            continue;
        };
        let Some(item) = out.item else { continue };
        let Some(plan) = of_item(&item) else { continue };
        if !no_step_since(&item, &plan, started) || !wants_continue(&item, &plan) {
            continue;
        }
        warn!(run_id, owed = ?plan.owed(), "The end gate refused the step's ending and nothing is queued: queuing what the plan owes");
        let ns = NoStep {
            since: started.to_string(),
            updated: None,
        };
        if start(
            state,
            &item,
            &plan,
            "the step's ending waited for the rest of the plan",
            Some(&ns),
        )
        .await
        {
            queued += 1;
        }
    }
    queued
}

async fn continue_item(
    state: &WorkerState,
    item: &HashMap<String, AttributeValue>,
    why: &str,
) -> Owed {
    let Some(plan) = plan_of(state, item).await else {
        return Owed::Nothing;
    };
    if !matches!(plan.next(), Next::Build(_)) {
        return Owed::Nothing;
    }
    let status = s(item, "status");
    // "Running" past the lease with nothing queued: no step is on it (its
    // ending was refused by the end gate and nothing queued the next one).
    if status == common::run_status::RUNNING {
        if let Some(ns) = orphaned(item, &plan, chrono::Utc::now()) {
            if wants_continue(item, &plan)
                && start(state, item, &plan, "it was running with no step", Some(&ns)).await
            {
                return Owed::Building;
            }
        }
    }
    // A step is working on it already.
    if [
        common::run_status::RUNNING,
        common::run_status::QUEUED,
        common::run_status::PENDING,
    ]
    .contains(&status)
    {
        return Owed::Building;
    }
    if wants_continue(item, &plan) && start(state, item, &plan, why, None).await {
        return Owed::Building;
    }
    if spent(item, &plan) {
        stop_spent(state, item, &plan).await;
    }
    Owed::Nothing
}

/// Runs whose plan still owes a repository, and finished runs from before
/// the record kept the plan whose own review asks for changes: each builds
/// what it owes. Returns how many were started.
pub async fn sweep(state: &WorkerState) -> usize {
    let version = super::proof::checks_version();
    let since =
        (chrono::Utc::now() - chrono::Duration::days(super::recover::SWEEP_DAYS)).to_rfc3339();
    let filter = super::team_runs::Filter {
        expr: "updated_at >= :since AND (#o > :zero OR (attribute_not_exists(#p) \
               AND pr_number > :zero AND #s IN (:done, :old_done, :held, :ci) \
               AND (attribute_not_exists(#cv) OR #cv <> :v)))",
        names: vec![
            ("#o", OWED_FIELD),
            ("#p", FIELD),
            ("#s", "status"),
            ("#cv", CHECKED_FIELD),
        ],
        values: vec![
            (":since", attr_s(&since)),
            (":zero", attr_n(0)),
            (":done", attr_s(common::run_status::COMPLETED)),
            (":old_done", attr_s(common::run_status::SUCCESS)),
            // A condition value only, never a status written here.
            (
                ":held",
                AttributeValue::S(common::run_status::NEEDS_INPUT.to_string()),
            ),
            (":ci", attr_s(common::run_status::AWAITING_CI)),
            (":v", attr_s(version)),
        ],
        projection: None,
    };
    let found = super::team_runs::matching(state, "Plan sweep", &filter).await;
    let mut started = 0;
    for item in found {
        if started >= super::recover::SWEEP_MAX {
            break;
        }
        if !item.contains_key(FIELD) {
            // Read once per code version: a run whose plan is one repository
            // is not read again.
            mark_checked(state, &item, version).await;
        }
        if continue_item(state, &item, "picked up by the plan sweep").await == Owed::Building {
            started += 1;
        }
    }
    if started > 0 {
        info!(started, "Plan sweep: runs building the rest of their plan");
    }
    started
}

async fn mark_checked(state: &WorkerState, item: &HashMap<String, AttributeValue>, version: &str) {
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(s(item, "team_id")))
        .key("run_id", attr_s(s(item, "run_id")))
        .update_expression("SET #cv = :v")
        .condition_expression("attribute_exists(run_id)")
        .expression_attribute_names("#cv", CHECKED_FIELD)
        .expression_attribute_values(":v", attr_s(version))
        .send()
        .await;
}

#[cfg(test)]
mod tests {
    use super::*;

    const TASKS: &str = "## acme/bookstore-infra\n- [x] 1.1 Nightly stock sync module\n\
        ## acme/bookstore-api\n- [x] 2.1 Sync handler\n- [ ] 2.2 Handler tests\n";

    fn item(
        status: &str,
        plan: &PlanRepos,
        prs: &[(&str, u64)],
    ) -> HashMap<String, AttributeValue> {
        let mut m = HashMap::from([
            ("team_id".to_string(), attr_s("T1")),
            ("run_id".to_string(), attr_s("R1")),
            ("status".to_string(), attr_s(status)),
            (FIELD.to_string(), attr_s(&plan.to_json())),
        ]);
        let list: Vec<common::run_prs::RunPr> = prs
            .iter()
            .map(|(r, n)| common::run_prs::RunPr {
                repo: r.to_string(),
                pr_number: *n,
                branch: "coderhelm/stock-sync".into(),
                url: format!("https://github.com/{r}/pull/{n}"),
                outcome: String::new(),
            })
            .collect();
        m.insert(
            common::run_prs::FIELD.to_string(),
            AttributeValue::L(list.iter().map(|p| p.to_attr()).collect()),
        );
        m
    }

    #[test]
    fn a_finished_run_that_owes_a_repo_continues_and_one_with_both_prs_does_not() {
        let plan = PlanRepos::of_tasks("acme/bookstore-api", TASKS).unwrap();
        let stuck = item("completed", &plan, &[("acme/bookstore-infra", 41)]);
        let read = of_item(&stuck).unwrap();
        assert_eq!(read.owed(), vec!["acme/bookstore-api".to_string()]);
        assert!(wants_continue(&stuck, &read));
        let both = item(
            "completed",
            &plan,
            &[("acme/bookstore-infra", 41), ("acme/bookstore-api", 12)],
        );
        assert!(!wants_continue(&both, &of_item(&both).unwrap()));
        // A run a person closed, or one past its bound, is never resumed.
        let closed = item("closed", &plan, &[("acme/bookstore-infra", 41)]);
        assert!(!wants_continue(&closed, &of_item(&closed).unwrap()));
        let mut used = stuck.clone();
        used.insert(CONTINUES_FIELD.into(), attr_n(u64::from(MAX_CONTINUES)));
        assert!(!wants_continue(&used, &read));
        // Past its bound it stops with a typed reason, once: never while a
        // step is on it, and never again once failed.
        assert!(spent(&used, &read));
        assert!(!spent(&stuck, &read));
        for status in ["running", "queued", "failed", "closed"] {
            let mut other = used.clone();
            other.insert("status".into(), attr_s(status));
            assert!(!spent(&other, &read), "{status}");
        }
    }

    #[test]
    fn a_running_run_with_no_step_is_found_after_its_step_and_by_the_sweep() {
        let plan = PlanRepos::of_tasks("acme/bookstore-api", TASKS).unwrap();
        let mut run = item("running", &plan, &[("acme/bookstore-infra", 41)]);
        run.insert("updated_at".into(), attr_s("2026-12-03T10:05:00+00:00"));
        // The step started at 10:00 and queued nothing: its done write was
        // refused, and the run has no step.
        let started = "2026-12-03T10:00:00+00:00";
        assert!(no_step_since(&run, &plan, started));
        // A step that queued the next one leaves it alone.
        let mut handed = run.clone();
        handed.insert(
            STEP_QUEUED_FIELD.into(),
            attr_s("2026-12-03T10:04:00+00:00"),
        );
        assert!(!no_step_since(&handed, &plan, started));
        // Nothing owed, or not running: nothing to do.
        let both = item(
            "running",
            &plan,
            &[("acme/bookstore-infra", 41), ("acme/bookstore-api", 12)],
        );
        assert!(!no_step_since(&both, &of_item(&both).unwrap(), started));
        let done = item("completed", &plan, &[("acme/bookstore-infra", 41)]);
        assert!(!no_step_since(&done, &plan, started));

        // The sweep: past the lease with no step queued after the last write.
        let at = |m: i64| {
            chrono::DateTime::parse_from_rfc3339("2026-12-03T10:05:00+00:00")
                .unwrap()
                .with_timezone(&chrono::Utc)
                + chrono::Duration::minutes(m)
        };
        assert_eq!(orphaned(&run, &plan, at(5)), None);
        let ns = orphaned(&run, &plan, at(ORPHAN_LEASE_SECS / 60)).unwrap();
        assert_eq!(ns.since, "2026-12-03T10:05:00+00:00");
        assert_eq!(ns.updated.as_deref(), Some("2026-12-03T10:05:00+00:00"));
        // A step queued after the last write is waiting for the queue.
        let mut queued = run.clone();
        queued.insert(
            STEP_QUEUED_FIELD.into(),
            attr_s("2026-12-03T10:06:00+00:00"),
        );
        assert_eq!(orphaned(&queued, &plan, at(60)), None);
        // A step queued before the last write started and is gone.
        let mut died = run.clone();
        died.insert(
            STEP_QUEUED_FIELD.into(),
            attr_s("2026-12-03T09:50:00+00:00"),
        );
        assert!(orphaned(&died, &plan, at(60)).is_some());

        // Wired: every step that can end a run checks it, and the sweep
        // reads a running run before calling it building.
        let main = include_str!("../main.rs");
        assert!(
            main.matches("passes::plan_continue::after_step(&state, &team_id, &started)")
                .count()
                >= 3
        );
        assert_eq!(
            main.matches("let started = passes::plan_continue::step_began();")
                .count(),
            main.matches("passes::plan_continue::after_step(").count()
        );
        let src = include_str!("plan_continue.rs");
        let body = &src[src.find("async fn continue_item(").unwrap()..];
        assert!(
            body.find("orphaned(item, &plan").unwrap()
                < body
                    .find("return Owed::Building;\n    }\n    if wants")
                    .unwrap()
        );
        // The stuck-run sweep leaves such a run to this one for longer.
        let lambda = include_str!("../../../../lambda/stuck-run-cleanup/handler.py");
        let minutes: i64 = lambda
            .lines()
            .find_map(|l| l.strip_prefix("MAX_PLAN_ORPHAN_MINUTES = "))
            .and_then(|v| v.trim().parse().ok())
            .expect("the stuck-run sweep names its wait");
        assert!(ORPHAN_LEASE_SECS < minutes * 60);
    }

    #[test]
    fn a_claim_whose_step_isnt_queued_is_put_back_as_the_record_had_it() {
        let plan = PlanRepos::of_tasks("acme/bookstore-api", TASKS).unwrap();
        let mut waiting = item("needs_input", &plan, &[("acme/bookstore-infra", 41)]);
        waiting.insert("waiting_on".into(), attr_s("a person's answer"));
        waiting.insert("current_pass".into(), attr_s("review"));
        let (expr, values) = release_update(&waiting);
        assert!(expr.starts_with("SET #s = :was, status_run_id = :was_sri, #c = #c - :one"));
        assert!(expr.contains("waiting_on = :was_wo"));
        assert!(expr.contains("current_pass = :was_cp"));
        assert!(!expr.contains("REMOVE"));
        let v: HashMap<_, _> = values.into_iter().collect();
        assert_eq!(v[":was"], attr_s("needs_input"));
        assert_eq!(v[":was_sri"], attr_s("needs_input#R1"));
        assert_eq!(v[":was_wo"], attr_s("a person's answer"));
        assert_eq!(v[":was_cp"], attr_s("review"));
        // A record without a pass gets none back; no wait is invented.
        let done = item("completed", &plan, &[("acme/bookstore-infra", 41)]);
        let (expr, values) = release_update(&done);
        assert!(expr.ends_with(" REMOVE current_pass"), "{expr}");
        assert!(!expr.contains("waiting_on"));
        assert!(values
            .iter()
            .any(|(k, v)| *k == ":was" && *v == attr_s("completed")));
        // The release runs on the failed send, before `start` says false.
        let src = include_str!("plan_continue.rs");
        let send = src.find("if !super::send_ticket_after(").unwrap();
        let back = src[send..].find("release(state, item).await;").unwrap();
        let no = src[send..].find("return false;").unwrap();
        assert!(back < no);
    }
}
