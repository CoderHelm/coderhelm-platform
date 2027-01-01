//! The dashboard's local runs routes, with a signed-in session: a person's
//! own machines and settings, the consent page, the admin's list, policy
//! and kill switch, a run's local side, For you, Learning's "Where it ran",
//! notification choices, and the notification hook ([`notify`]) the runner
//! routes and these call.
//!
//! Members manage their own machines; admins see, pause and remove anyone's.
//! Learning reads only what the server saw happen (merges, CI on GitHub, fix
//! rounds, reverts, time to the pull request), never what a machine said
//! about itself.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use aws_sdk_dynamodb::types::AttributeValue;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::{Extension, Json};
use chrono::Utc;
use common::agent_policy::model::Pause;
use common::agent_policy::store::{PolicyStore, StoreError};
use common::local_runs::links::Page;
use common::local_runs::notify as nt;
use common::local_runs::store::{action, Accepted, Device, RunRecord, Work, Write};
use runner_api::enrol::{ConsentAnswer, ConsentView};
use runner_api::machines::{
    Channel, Executor, KillSwitch, LearningFinding, LocalForYou, LocalForYouRun, LocalLearning,
    LocalNotify, LocalState, Machine, MachinePool, Me, Moment, PersonSettings, PoolStats,
    PoolStatus, QueueItem, RecentOutcome, RecentRun, RouteReason, RunLocal, RunNotLocal, RunRef,
    Stats, TeamSide, Where, WhereRequest,
};
use runner_api::policy::LocalRunsPolicy;
use runner_api::{ErrorBody, ErrorCode};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tracing::warn;

use super::{fail, now, ok, rfc, tables, unavailable, Shared};
use crate::models::Claims;
use crate::AppState;

type Item = HashMap<String, AttributeValue>;

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}
fn gs(i: &Item, k: &str) -> String {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

fn forbidden(msg: &str) -> Response {
    fail(StatusCode::FORBIDDEN, ErrorCode::NotYours, msg)
}
fn not_found(msg: &str) -> Response {
    fail(StatusCode::NOT_FOUND, ErrorCode::Invalid, msg)
}
fn invalid(msg: &str) -> Response {
    fail(StatusCode::BAD_REQUEST, ErrorCode::Invalid, msg)
}
fn conflict(msg: &str) -> Response {
    fail(StatusCode::CONFLICT, ErrorCode::Invalid, msg)
}
fn role_refused(_: StatusCode) -> Response {
    forbidden("Your role can't do that.")
}

pub(crate) fn is_admin(c: &Claims) -> bool {
    c.role_level() >= 3
}

/// `curl ... | sh` for this install: CoderHelm's own on hosted, this
/// install's script (and server) on a self-hosted one.
pub fn install_command() -> String {
    install_command_for(
        common::public_urls::self_hosted(),
        common::public_urls::api_url_from_env(),
        common::public_urls::site_url(),
    )
}

/// The site's short install line on the hosted deployment (the marketing
/// site serves this repository's install script); on a self-hosted install
/// (or with no site), the install's own copy, pointed at its own server.
pub fn install_command_for(self_hosted: bool, api: &str, site: Option<&str>) -> String {
    if let (false, Some(site)) = (self_hosted, site) {
        return format!("curl -fsSL {}/install | sh", site.trim_end_matches('/'));
    }
    let api = api.trim_end_matches('/');
    format!(
        "curl -fsSL {api}{} | sh -s -- --server {api}",
        super::runner::INSTALL_PATH
    )
}

// ── Team members ───────────────────────────────────────────────────────

/// One member as the pages name them.
#[derive(Debug, Clone, Default)]
pub struct Person {
    pub id: String,
    pub role: String,
    pub email: String,
    pub name: String,
    pub github_login: String,
}

pub(crate) async fn people(state: &AppState, team: &str) -> Result<Vec<Person>, String> {
    let mut out = Vec::new();
    let mut start = None;
    loop {
        let r = state
            .dynamo
            .query()
            .table_name(&state.config.users_table_name)
            .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
            .expression_attribute_values(":pk", s(team))
            .expression_attribute_values(":p", s("USER#"))
            .set_exclusive_start_key(start)
            .send()
            .await
            .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())?;
        for i in r.items() {
            if gs(i, "status") == "invited" {
                continue;
            }
            let login = gs(i, "github_login");
            let name = [gs(i, "name"), login.clone(), gs(i, "email")]
                .into_iter()
                .find(|v| !v.is_empty())
                .unwrap_or_default();
            out.push(Person {
                id: gs(i, "sk"),
                role: match gs(i, "role").as_str() {
                    "" => "member".into(),
                    r => r.into(),
                },
                email: gs(i, "email"),
                name,
                github_login: login,
            });
        }
        start = r.last_evaluated_key().cloned();
        if start.is_none() {
            break;
        }
    }
    Ok(out)
}

fn admins(people: &[Person]) -> Vec<&Person> {
    let mut v: Vec<&Person> = people
        .iter()
        .filter(|p| matches!(p.role.as_str(), "owner" | "admin"))
        .collect();
    v.sort_by_key(|p| if p.role == "owner" { 0 } else { 1 });
    v
}

/// The person's member record now (their GitHub login, email).
async fn me_member(state: &AppState, c: &Claims) -> Result<Claims, Response> {
    match super::member(state, &c.team_id, &c.sub).await {
        Ok(Some(m)) => Ok(m),
        Ok(None) => Err(forbidden("You're no longer on this team.")),
        Err(e) => Err(unavailable("Member record not read", e)),
    }
}

fn linked(m: &Claims) -> bool {
    m.github_login
        .as_deref()
        .is_some_and(|l| !l.trim().is_empty())
}

// ── Machines ───────────────────────────────────────────────────────────

/// A machine is offline when it hasn't polled for this long.
pub const OFFLINE_SECS: i64 = 120;

pub fn machine_view(
    d: &Device,
    member_live: bool,
    works: &[Work],
    t_now: i64,
    stall_minutes: u32,
) -> Machine {
    let beat = d.beat.clone().unwrap_or_default();
    let state = if !d.active() {
        "removed"
    } else if !member_live {
        "left"
    } else if d.paused || beat.paused {
        "paused"
    } else if t_now - d.last_seen > OFFLINE_SECS {
        "offline"
    } else if !beat.readiness.is_empty() {
        "not_ready"
    } else {
        "ready"
    };
    Machine {
        device_id: d.device_id.clone(),
        machine_name: d.machine_name.clone(),
        os: d.os,
        os_user: d.os_user.clone(),
        person_id: d.person_id.clone(),
        person_name: d.person_name.clone(),
        runner_version: beat.runner_version.clone(),
        claude_version: beat.claude.version.clone(),
        auth: beat.claude.auth,
        state: state.into(),
        readiness: beat.readiness.clone(),
        repos: beat.repos.clone(),
        last_seen: if d.last_seen > 0 {
            rfc(d.last_seen)
        } else {
            String::new()
        },
        running: works
            .iter()
            .filter(|w| w.state == "claimed" && w.device == d.device_id)
            .map(|w| RunRef {
                run_id: w.run_id.clone(),
                ticket_key: w.ticket_key.clone(),
                team: w.team_line.clone(),
            })
            .collect(),
        created_at: d.created_at.clone(),
        docker: beat.docker.clone(),
        setup: beat.setup.clone(),
        own_mcp: beat.own_mcp.clone(),
        suggestions: beat.suggestions.clone(),
        projects: beat.projects.clone(),
        // What the runner noticed, then the checks it couldn't make (shown
        // as "couldn't check", never as a "no").
        notes: beat
            .notes
            .iter()
            .cloned()
            .chain(
                (!beat.runner_version.is_empty()
                    && !super::runner::services_runner(&beat.runner_version))
                .then(|| {
                    runner_api::machines::MachineNote::new(
                        runner_api::machines::MachineNoteKind::ServicesNeedUpdate,
                        "",
                    )
                }),
            )
            .map(|n| n.said_for(stall_minutes))
            .chain(beat.unchecked.iter().map(|u| u.note()))
            .collect(),
        plan_folder: beat.plan_folder.clone(),
        team_work: Vec::new(),
        folder_access: beat.folder_access.clone(),
        verdict: None,
    }
}

/// Can the machine run its person's tickets now: the router's checks, in
/// its order, as one answer (`runner_api::verdict`). The same words reach
/// the runner in its poll answer, so `coderhelm status` says what this
/// page says.
pub fn verdict_of(
    d: &Device,
    team: &super::Team,
    person: Option<&Person>,
    set: &PersonSettings,
    t_now: i64,
) -> runner_api::verdict::Verdict {
    let beat = d.beat.clone().unwrap_or_default();
    let p = &team.policy.local_runs;
    let team_work_here = set
        .team_work
        .get(&d.device_id)
        .is_some_and(|k| !k.is_empty());
    runner_api::verdict::verdict(&runner_api::verdict::VerdictInput {
        os: d.os,
        local_runs_on: team.on() && p.isolation.available(),
        team_paused: team.paused(),
        person_allowed: person.is_some_and(|m| p.person_allowed(&m.id, &m.role)),
        github_linked: person.is_some_and(|m| !m.github_login.trim().is_empty()),
        person_off: !set.on && !team_work_here,
        online: d.last_seen > 0 && t_now - d.last_seen <= OFFLINE_SECS,
        paused: d.paused || beat.paused || set.paused,
        readiness: &beat.readiness,
        couldnt_check: &[],
        repos: &beat.repos,
    })
}

/// What a server would start is for the machine's own person, signed in as
/// themselves.
fn hide_shown(machines: &mut [Machine]) {
    for inv in machines.iter_mut().filter_map(|m| m.own_mcp.as_mut()) {
        inv.approved.clear();
        inv.servers.iter_mut().for_each(|s| s.shown = None);
    }
}

async fn machines_of(
    state: &AppState,
    team: &str,
    only: Option<&str>,
) -> Result<Vec<Machine>, Response> {
    let t = tables(state);
    let devices = t
        .devices(team)
        .await
        .map_err(|e| unavailable("Machines not read", e))?;
    let everyone = people(state, team)
        .await
        .map_err(|e| unavailable("Members not read", e))?;
    let members: BTreeSet<String> = everyone.iter().map(|p| p.id.clone()).collect();
    let policy = super::team(state, team)
        .await
        .map_err(|e| unavailable("Team policy not read", e))?;
    let works = t
        .team_works(team)
        .await
        .map_err(|e| unavailable("Waiting rounds not read", e))?;
    let t_now = now();
    let mut out: Vec<Machine> = devices
        .iter()
        .filter(|d| only.is_none_or(|p| d.person_id == p))
        .map(|d| {
            machine_view(
                d,
                members.contains(&d.person_id),
                &works,
                t_now,
                policy.policy.local_runs.stall_minutes,
            )
        })
        // What a machine has of its person's own setup is shown to that
        // person only, never on the admin's list.
        .map(|mut m| {
            if only.is_none() {
                m.setup = None;
                m.own_mcp = None;
                m.suggestions.clear();
                m.projects = None;
                m.notes.clear();
            }
            m
        })
        .collect();
    // "Run team work here", as each owner set it for each machine.
    let owners: BTreeSet<String> = out.iter().map(|m| m.person_id.clone()).collect();
    for p in owners {
        // A failed read shows an error, never "team work off".
        let set = t
            .settings_of(team, &p)
            .await
            .map_err(|e| unavailable("Person settings not read", e))?;
        let person = everyone.iter().find(|x| x.id == p);
        for m in out.iter_mut().filter(|m| m.person_id == p) {
            m.team_work = set.team_work.get(&m.device_id).cloned().unwrap_or_default();
            if let Some(d) = devices.iter().find(|d| d.device_id == m.device_id) {
                if d.active() && person.is_some() {
                    m.verdict = Some(verdict_of(d, &policy, person, &set, t_now));
                }
            }
        }
    }
    out.sort_by(|a, b| {
        (a.state == "removed")
            .cmp(&(b.state == "removed"))
            .then(b.last_seen.cmp(&a.last_seen))
    });
    Ok(out)
}

/// `GET /api/local-runs/machines`: an admin's list of every machine, or the
/// person's own.
#[utoipa::path(get, path = "/api/local-runs/machines", tag = "Local runs",
    responses((status = 200, body = Vec<Machine>)))]
pub async fn machines(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
) -> Response {
    let only = (!is_admin(&claims)).then_some(claims.sub.as_str());
    match machines_of(&state, &claims.team_id, only).await {
        Ok(v) => ok(v),
        Err(r) => r,
    }
}

#[derive(Debug, Deserialize, utoipa::ToSchema)]
pub struct PauseBody {
    pub paused: bool,
}

async fn own_or_admin(
    state: &AppState,
    claims: &Claims,
    device_id: &str,
) -> Result<Device, Response> {
    match tables(state).device(&claims.team_id, device_id).await {
        Ok(Some(d)) if d.person_id == claims.sub || is_admin(claims) => Ok(d),
        Ok(_) => Err(not_found("There's no such machine on your team.")),
        Err(e) => Err(unavailable("Machine not read", e)),
    }
}

/// `POST /api/local-runs/machines/{device_id}/pause`: the person's own
/// machine, or any (admins).
#[utoipa::path(post, path = "/api/local-runs/machines/{device_id}/pause", tag = "Local runs",
    params(("device_id" = String, Path)), request_body = PauseBody,
    responses((status = 200, body = Machine), (status = 404, body = ErrorBody)))]
pub async fn pause_machine(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    Path(device_id): Path<String>,
    Json(body): Json<PauseBody>,
) -> Response {
    if let Err(r) = claims.require_role(1).map_err(role_refused) {
        return r;
    }
    let d = match own_or_admin(&state, &claims, &device_id).await {
        Ok(d) => d,
        Err(r) => return r,
    };
    let t = tables(&state);
    match t
        .set_device_paused(&claims.team_id, &device_id, body.paused)
        .await
    {
        Ok(common::local_runs::store::Write::Done) => {}
        Ok(_) => return conflict("That machine was removed."),
        Err(e) => return unavailable("Machine not paused", e),
    }
    t.audit(
        &claims.team_id,
        &claims.email,
        action::RUNNER_PAUSED,
        "",
        &format!(
            "{} {}",
            d.machine_name,
            if body.paused { "paused" } else { "resumed" }
        ),
    )
    .await;
    match machines_of(&state, &claims.team_id, None).await {
        Ok(v) => match v.into_iter().find(|m| m.device_id == device_id) {
            Some(m) => ok(m),
            None => not_found("There's no such machine on your team."),
        },
        Err(r) => r,
    }
}

/// `POST /api/local-runs/machines/{device_id}/look`: the machine's owner
/// opened its page, so its runner lists their connectors, servers and own
/// setup again at its next contact.
#[utoipa::path(post, path = "/api/local-runs/machines/{device_id}/look", tag = "Local runs",
    params(("device_id" = String, Path)),
    responses((status = 200, description = "{looking: true}"), (status = 404, body = ErrorBody)))]
pub async fn look_at_machine(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    Path(device_id): Path<String>,
) -> Response {
    if let Err(r) = claims.require_role(1).map_err(role_refused) {
        return r;
    }
    let d = match own_or_admin(&state, &claims, &device_id).await {
        Ok(d) => d,
        Err(r) => return r,
    };
    if d.person_id != claims.sub {
        return not_found("That isn't one of your machines.");
    }
    match tables(&state)
        .device_looked_at(&claims.team_id, &device_id, now())
        .await
    {
        Ok(common::local_runs::store::Write::Done) => ok(json!({ "looking": true })),
        Ok(_) => conflict("That machine was removed."),
        Err(e) => unavailable("Machine not asked", e),
    }
}

/// `DELETE /api/local-runs/machines/{device_id}`: the machine's grant ends,
/// its runs go to the cloud, and it deletes CoderHelm's copies at its next
/// contact.
#[utoipa::path(delete, path = "/api/local-runs/machines/{device_id}", tag = "Local runs",
    params(("device_id" = String, Path)),
    responses((status = 200, description = "{removed: true}"), (status = 404, body = ErrorBody)))]
pub async fn remove_machine(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    Path(device_id): Path<String>,
) -> Response {
    if let Err(r) = claims.require_role(1).map_err(role_refused) {
        return r;
    }
    let d = match own_or_admin(&state, &claims, &device_id).await {
        Ok(d) => d,
        Err(r) => return r,
    };
    if d.active() {
        let reason = if d.person_id == claims.sub {
            "removed_by_person"
        } else {
            "removed_by_admin"
        };
        super::runner::remove_device(&state, &d, reason, &claims.email).await;
    }
    ok(json!({ "removed": true }))
}

// ── Me ─────────────────────────────────────────────────────────────────

fn team_side(team: &super::Team) -> TeamSide {
    let p = &team.policy.local_runs;
    TeamSide {
        policy_on: p.on(),
        paused: team.paused(),
        paused_by: team
            .policy
            .local_runs_pause
            .as_ref()
            .filter(|_| team.paused())
            .map(|p| p.by.clone())
            .unwrap_or_default(),
        fallback_minutes: p.wait_minutes(),
        data: runner_api::machines::DataSide::of(p),
        plan_model: String::new(),
        code_model: String::new(),
    }
}

/// The team's runs started in the last `days` days, newest first (run ids
/// are ULIDs, so the key orders them by time).
pub async fn recent_runs(state: &AppState, team: &str, days: i64) -> Result<Vec<Item>, String> {
    let since = (Utc::now().timestamp_millis() - days * 86_400_000).max(0) as u64;
    let from = ulid::Ulid::from_parts(since, 0).to_string();
    let mut out = Vec::new();
    let mut start = None;
    for _ in 0..10 {
        let r = state
            .dynamo
            .query()
            .table_name(&state.config.runs_table_name)
            .key_condition_expression("team_id = :t AND run_id >= :r")
            .expression_attribute_values(":t", s(team))
            .expression_attribute_values(":r", s(&from))
            .scan_index_forward(false)
            .set_exclusive_start_key(start)
            .send()
            .await
            .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())?;
        out.extend(r.items().iter().cloned());
        start = r.last_evaluated_key().cloned();
        if start.is_none() {
            break;
        }
    }
    Ok(out)
}

fn merged(i: &Item) -> bool {
    gs(i, "status") == common::run_status::MERGED || gs(i, "pr_outcome") == "merged"
}

fn reverted(i: &Item) -> bool {
    i.get("reverted").is_some_and(|v| {
        v.as_bool().copied().unwrap_or(false) || v.as_s().is_ok_and(|x| x == "true")
    }) || !gs(i, "reverted_at").is_empty()
}

fn first_try(i: &Item) -> bool {
    let f = common::pr_runs::facts_of(i);
    merged(i) && common::pr_runs::outcome(&f).is_some_and(|(o, _)| o == "first_try")
}

fn has_pr(i: &Item) -> bool {
    i.get("pr_number")
        .and_then(|v| v.as_n().ok())
        .is_some_and(|n| n != "0")
        || !gs(i, "pr_url").is_empty()
}

fn time_of(v: &str) -> Option<i64> {
    chrono::DateTime::parse_from_rfc3339(v)
        .map(|d| d.timestamp())
        .ok()
        .or_else(|| v.parse::<i64>().ok())
}

fn recent_outcome(i: &Item, rec: &RunRecord) -> RecentOutcome {
    let status = gs(i, "status");
    if merged(i) {
        RecentOutcome::Merged
    } else if rec.state == Some(LocalState::MovedToCloud) {
        RecentOutcome::Moved
    } else if matches!(status.as_str(), "closed" | "cancelled" | "archived")
        || gs(i, "pr_outcome") == "closed"
    {
        RecentOutcome::Closed
    } else if has_pr(i) {
        RecentOutcome::PrOpen
    } else {
        RecentOutcome::Failed
    }
}

/// Plan progress of a round from its summaries: (done tasks, current task
/// title) against the brief's plan.
async fn progress_of(
    state: &AppState,
    team: &str,
    run: &str,
    round: u32,
) -> (u32, u32, Option<String>) {
    let t = tables(state);
    let brief: Option<runner_api::run::Brief> = t
        .blob(&common::local_runs::store::Tables::blob_key(
            team, run, round, "brief",
        ))
        .await
        .unwrap_or(None);
    let Some(b) = brief else { return (0, 0, None) };
    let events = t.events(team, run, round).await.unwrap_or_default();
    // Numbers that repeat are told for the first repository's tasks only.
    let repeat = runner_api::run::numbers_repeat(b.tasks().map(|t| t.id.as_str()));
    let plan: Vec<_> = b
        .tasks()
        .take(if repeat { b.plan.len() } else { usize::MAX })
        .collect();
    let mut done: BTreeSet<String> = plan
        .iter()
        .filter(|p| p.done)
        .map(|p| p.id.clone())
        .collect();
    let mut current = None;
    for e in &events {
        if let runner_api::progress::Summary::PlanTask {
            task_id, status, ..
        } = &e.summary
        {
            match status {
                runner_api::progress::StepStatus::Done
                | runner_api::progress::StepStatus::Skipped => {
                    // One the round no longer has counts for nothing.
                    if plan.iter().any(|p| p.id == *task_id) {
                        done.insert(task_id.clone());
                    }
                }
                runner_api::progress::StepStatus::Started => current = Some(task_id.clone()),
                _ => {}
            }
        }
    }
    let title = current.and_then(|c| plan.iter().find(|p| p.id == c).map(|p| p.title.clone()));
    (done.len() as u32, plan.len() as u32, title)
}

/// `GET /api/local-runs/me`: the person's card.
#[utoipa::path(get, path = "/api/local-runs/me", tag = "Local runs",
    responses((status = 200, body = Me)))]
pub async fn me(State(state): State<Shared>, Extension(claims): Extension<Claims>) -> Response {
    let team = match super::team(&state, &claims.team_id).await {
        Ok(t) => t,
        Err(e) => return unavailable("Team policy not read", e),
    };
    let member = match me_member(&state, &claims).await {
        Ok(m) => m,
        Err(r) => return r,
    };
    let t = tables(&state);
    let settings = t.settings_of(&claims.team_id, &claims.sub).await;
    // A failed read shows an error, never the person's choices as all off.
    let settings = match settings {
        Ok(s) => s,
        Err(e) => return unavailable("Person settings not read", e),
    };
    let mut machines = match machines_of(&state, &claims.team_id, Some(&claims.sub)).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if claims.api_key.is_some() || claims.support_view.is_some() {
        hide_shown(&mut machines);
    }
    let works = t
        .works(&claims.team_id, &claims.sub)
        .await
        .unwrap_or_default();
    let runs = recent_runs(&state, &claims.team_id, 30)
        .await
        .unwrap_or_default();
    let titles: HashMap<String, String> = runs
        .iter()
        .map(|i| (gs(i, "run_id"), gs(i, "title")))
        .collect();
    let t_now = now();
    let mut queue = Vec::new();
    let mut ordered: Vec<&Work> = works.iter().collect();
    ordered.sort_by_key(|w| if w.state == "claimed" { 0 } else { 1 });
    for w in ordered {
        let mut q = QueueItem {
            run_id: w.run_id.clone(),
            ticket_key: w.ticket_key.clone(),
            title: titles.get(&w.run_id).cloned().unwrap_or_default(),
            task: None,
            of: None,
            task_title: None,
            minutes: None,
        };
        if w.state == "claimed" {
            let (done, of, title) = progress_of(&state, &claims.team_id, &w.run_id, w.round).await;
            q.task = Some((done + 1).min(of.max(1)));
            q.of = Some(of);
            q.task_title = title;
            q.minutes = time_of(&w.created_at).map(|c| ((t_now - c).max(0) / 60) as u32);
        }
        queue.push(q);
    }
    let mine: Vec<(&Item, RunRecord)> = runs
        .iter()
        .map(|i| (i, RunRecord::from_item(i)))
        .filter(|(_, r)| r.executor == Executor::Local && r.person == claims.sub)
        .collect();
    let recent: Vec<RecentRun> = mine
        .iter()
        .take(10)
        .map(|(i, r)| RecentRun {
            run_id: r.run_id.clone(),
            ticket_key: r.ticket_key.clone(),
            title: gs(i, "title"),
            outcome: recent_outcome(i, r),
            at: [gs(i, "updated_at"), gs(i, "created_at")]
                .into_iter()
                .find(|v| !v.is_empty())
                .unwrap_or_default(),
        })
        .collect();
    let stats = (!mine.is_empty()).then(|| Stats {
        runs_30d: mine.len() as u32,
        merged_30d: mine.iter().filter(|(i, _)| merged(i)).count() as u32,
        first_try: mine.iter().filter(|(i, _)| first_try(i)).count() as u32,
    });
    let admin_name = if team.on() {
        String::new()
    } else {
        people(&state, &claims.team_id)
            .await
            .ok()
            .and_then(|p| admins(&p).first().map(|a| a.name.clone()))
            .unwrap_or_default()
    };
    let mut side = team_side(&team);
    (side.plan_model, side.code_model) = super::plan_on::team_models(&state, &claims.team_id).await;
    let verdict = best_verdict(&machines);
    ok(Me {
        team: side,
        settings,
        machines,
        github_linked: linked(&member),
        install_command: install_command(),
        queue,
        recent,
        stats,
        admin_name,
        email: member.email.clone(),
        verdict,
    })
}

/// The person's one answer: their readiest machine's (ready, then paused,
/// not ready, couldn't check, offline, off), none without a machine.
pub fn best_verdict(machines: &[Machine]) -> Option<runner_api::verdict::Verdict> {
    use runner_api::verdict::VerdictState as S;
    let rank = |s: S| match s {
        S::Ready => 0,
        S::Paused => 1,
        S::NotReady => 2,
        S::CouldntCheck => 3,
        S::Offline => 4,
        S::Off => 5,
    };
    machines
        .iter()
        .filter_map(|m| m.verdict.as_ref())
        .min_by_key(|v| rank(v.state))
        .cloned()
}

fn if_match(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(axum::http::header::IF_MATCH)
        .and_then(|v| v.to_str().ok())
        .map(|v| v.trim().trim_matches('"'))
        .and_then(|v| v.parse().ok())
}

/// The words for the first command shape a run would never get (its
/// first word is on the runner's hard-deny list), naming the shape and the
/// word: saved, the runner would only drop it.
pub fn refused_shape<'a>(shapes: impl IntoIterator<Item = &'a str>) -> Option<String> {
    shapes
        .into_iter()
        .find_map(runner_api::commands::shape_refusal)
}

/// The commands a person allows that wouldn't hold as a rule: the machine,
/// the repository and the shape.
fn refused_rules(set: &PersonSettings) -> Vec<(&str, &str, &str)> {
    let mut out = Vec::new();
    for (device, list) in &set.allowed_commands {
        let bad = |c: &&runner_api::machines::AllowedCommand| {
            c.on && runner_api::commands::rule_refusal(&c.shape).is_some()
        };
        let each = list.iter().filter(bad);
        out.extend(each.map(|c| (device.as_str(), c.repo.as_str(), c.shape.as_str())));
    }
    out
}

/// Why the person's settings can't be saved.
pub fn settings_invalid(set: &PersonSettings) -> Option<&'static str> {
    if set.team_work.len() > 20
        || set
            .team_work
            .values()
            .any(|k| k.len() > runner_api::team_work::WorkKind::ALL.len())
    {
        return Some("Too many machines in Run team work here.");
    }
    if !(1..=3).contains(&set.slots) {
        return Some("Run 1 to 3 tickets at a time.");
    }
    // A model the person picks for their machine: the team's, or one a
    // team may pick (their own Claude plan decides the rest on the machine).
    let model_ok = |m: &str| {
        let m = m.trim();
        m.is_empty()
            || m == runner_api::plan_here::TEAM_MODEL
            || common::model_ids::is_selectable(m)
    };
    if !model_ok(&set.plan_model) || !model_ok(&set.code_model) {
        return Some("Pick the team's model or one from the list.");
    }
    if set.plan_folder.len() > 10
        || set.plan_folder.values().any(|p| {
            let p = p.trim();
            p.len() > 400 || !(p.starts_with('/') || p.starts_with('~'))
        })
    {
        return Some("A plan folder is a full path, such as ~/code.");
    }
    if set.repos.len() > 200 || set.repos.iter().any(|r| r.len() > 200 || !r.contains('/')) {
        return Some("Repositories are written as owner/name.");
    }
    if set.allowed_commands.values().map(Vec::len).sum::<usize>() > 200
        || set
            .allowed_commands
            .values()
            .flatten()
            .any(|c| c.shape.len() > 200 || c.repo.len() > 200 || c.note.len() > 200)
    {
        return Some("Too many commands, or one too long.");
    }
    if set.services.values().map(Vec::len).sum::<usize>() > 200 {
        return Some("Too many repositories with services.");
    }
    if let Some(why) = set.services.values().flatten().find_map(|c| c.invalid()) {
        return Some(why);
    }
    if set.setup.len() > 10 || set.setup.values().any(|r| r.len() > 200) {
        return Some("Too many machines or repos in Use my setup.");
    }
    if let Some(why) = set
        .setup
        .values()
        .flat_map(|r| r.values())
        .find_map(runner_api::setup::RepoSetup::invalid)
    {
        return Some(why);
    }
    if set.setup_off.len() > 10 {
        return Some("Too many machines in Use my setup.");
    }
    if let Some(why) = set
        .setup_off
        .values()
        .find_map(runner_api::setup::SetupOff::invalid)
    {
        return Some(why);
    }
    if set.mcp.len() > 10 || set.mcp.values().any(|v| v.len() > 100) {
        return Some("Too many machines, or more than 100 MCP servers on one.");
    }
    if let Some(why) = set
        .mcp
        .values()
        .flatten()
        .find_map(runner_api::own_mcp::McpChoice::invalid)
    {
        return Some(why);
    }
    if set.allowed_tools.len() > 10
        || set.allowed_tools.values().any(|v| v.len() > 200)
        || set.allowed_tools.values().flatten().any(|t| {
            !runner_api::own_mcp::server_name_ok(&t.server)
                || !runner_api::own_mcp::server_name_ok(&t.tool)
                || t.repo.len() > 200
                || t.note.len() > 200
        })
    {
        return Some("Too many allowed MCP tools, or a name MCP doesn't use.");
    }
    if set.projects.len() > 10 || set.projects.values().any(|r| r.len() > 200) {
        return Some("Too many machines or repos in How this repo runs.");
    }
    if let Some(why) = set
        .projects
        .values()
        .flat_map(|r| r.values())
        .find_map(runner_api::project::RepoProject::invalid)
    {
        return Some(why);
    }
    if set
        .allowed_commands
        .values()
        .flatten()
        .any(|c| runner_api::commands::denied_first_word(&c.shape).is_some())
    {
        return Some(
            "A command starts with a word runs never get (docker, curl, sudo and the like), so the runner would drop it.",
        );
    }
    None
}

/// `PUT /api/local-runs/me/settings`, with `If-Match` the version read.
#[utoipa::path(put, path = "/api/local-runs/me/settings", tag = "Local runs",
    request_body = PersonSettings,
    params(("If-Match" = String, Header, description = "The settings' version as read")),
    responses((status = 200, body = PersonSettings), (status = 409, body = ErrorBody)))]
pub async fn save_settings(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    headers: HeaderMap,
    Json(mut set): Json<PersonSettings>,
) -> Response {
    if let Err(r) = claims.require_role(1).map_err(role_refused) {
        return r;
    }
    if let Some(why) = refused_shape(
        set.allowed_commands
            .values()
            .flatten()
            .map(|c| c.shape.as_str()),
    ) {
        return invalid(&why);
    }
    if let Some(why) = settings_invalid(&set) {
        return invalid(why);
    }
    if let Some(d) = set
        .allowed_domains
        .values()
        .flatten()
        .find(|d| runner_api::asks::domain_refusal(&d.host).is_some())
    {
        return invalid(&format!(
            "`{}` can't be allowed: {}.",
            d.host.trim(),
            runner_api::asks::domain_refusal(&d.host).unwrap_or("")
        ));
    }
    // A new rule the runner would drop isn't saved. One that is there from
    // before stays, so that it never stands in the way of other settings.
    let new = refused_rules(&set);
    if !new.is_empty() {
        let was = match tables(&state)
            .settings_of(&claims.team_id, &claims.sub)
            .await
        {
            Ok(w) => w,
            Err(e) => return unavailable("Settings not read for a save", e),
        };
        let had = refused_rules(&was);
        let mut new = new.iter().filter(|r| !had.contains(r));
        if let Some(why) = new.find_map(|r| runner_api::commands::rule_refusal(r.2)) {
            return invalid(&why);
        }
    }
    // Commands only for the person's own machines.
    if !set.allowed_commands.is_empty()
        || !set.allowed_domains.is_empty()
        || !set.machine_offline.is_empty()
        || !set.services.is_empty()
        || !set.my_dev_database.is_empty()
        || !set.projects.is_empty()
        || !set.plan_folder.is_empty()
        || !set.team_work.is_empty()
        || !set.mcp.is_empty()
    {
        // A failed read would clear every machine's choices on save.
        let devices = match tables(&state).devices(&claims.team_id).await {
            Ok(d) => d,
            Err(e) => return unavailable("Machines not read for a settings save", e),
        };
        let mine: BTreeSet<String> = devices
            .into_iter()
            .filter(|d| d.person_id == claims.sub && d.active())
            .map(|d| d.device_id)
            .collect();
        set.allowed_commands.retain(|k, _| mine.contains(k));
        set.allowed_domains.retain(|k, _| mine.contains(k));
        set.machine_offline.retain(|k, _| mine.contains(k));
        set.services.retain(|k, _| mine.contains(k));
        set.my_dev_database.retain(|k, _| mine.contains(k));
        set.projects.retain(|k, _| mine.contains(k));
        set.plan_folder.retain(|k, _| mine.contains(k));
        set.team_work.retain(|k, _| mine.contains(k));
        set.mcp.retain(|k, _| mine.contains(k));
    }
    let expect = if_match(&headers).unwrap_or(set.version);
    let t = tables(&state);
    if set.setup.values().any(|m| m.values().any(|p| p.adds)) {
        // Picks changed here are the whole choice from now on.
        let was = match t.settings_of(&claims.team_id, &claims.sub).await {
            Ok(w) => w,
            Err(e) => return unavailable("Settings not read for a save", e),
        };
        for (device, repos) in &mut set.setup {
            for (repo, p) in repos.iter_mut() {
                let stored = was.setup.get(device).and_then(|m| m.get(repo));
                let same = stored.is_some_and(|w| *w == *p);
                p.adds &= same;
            }
        }
    }
    match t
        .save_settings(&claims.team_id, &claims.sub, &set, expect)
        .await
    {
        Ok(common::local_runs::store::Write::Done) => {
            set.version = expect + 1;
            ok(set)
        }
        Ok(_) => conflict("Your settings changed somewhere else. Load them again."),
        Err(e) => unavailable("Settings not saved", e),
    }
}

// ── Consent ────────────────────────────────────────────────────────────

fn consent_view(
    e: &common::local_runs::store::Enrol,
    team_name: &str,
    github: bool,
    on: bool,
) -> ConsentView {
    let state = match e.state.as_str() {
        "allowed" | "taken" => "allowed",
        "denied" => "denied",
        _ if e.expires < now() => "expired",
        _ => "pending",
    };
    ConsentView {
        request_id: e.request_id.clone(),
        machine_name: e.machine_name.clone(),
        os_user: e.os_user.clone(),
        os: e.os,
        match_code: e.match_code.clone(),
        team_name: team_name.into(),
        github_linked: github,
        local_runs_on: on,
        state: state.into(),
        expires_at: rfc(e.expires),
    }
}

async fn enrol_or_404(
    state: &AppState,
    id: &str,
) -> Result<common::local_runs::store::Enrol, Response> {
    if id.len() > 64 {
        return Err(not_found(
            "That connection request isn't there. Start again: coderhelm setup",
        ));
    }
    match tables(state).enrol(id).await {
        Ok(Some(e)) => Ok(e),
        Ok(None) => Err(not_found(
            "That connection request isn't there. Start again: coderhelm setup",
        )),
        Err(e) => Err(unavailable("Consent request not read", e)),
    }
}

/// `GET /api/local-runs/enrol/{request_id}`: the consent page.
#[utoipa::path(get, path = "/api/local-runs/enrol/{request_id}", tag = "Local runs",
    params(("request_id" = String, Path)),
    responses((status = 200, body = ConsentView), (status = 404, body = ErrorBody)))]
pub async fn consent(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    Path(request_id): Path<String>,
) -> Response {
    let e = match enrol_or_404(&state, &request_id).await {
        Ok(e) => e,
        Err(r) => return r,
    };
    // A request someone else allowed isn't shown to anyone else.
    if !e.person_id.is_empty() && e.person_id != claims.sub {
        return not_found("That connection request isn't there. Start again: coderhelm setup");
    }
    let team = match super::team(&state, &claims.team_id).await {
        Ok(t) => t,
        Err(e) => return unavailable("Team policy not read", e),
    };
    let member = match me_member(&state, &claims).await {
        Ok(m) => m,
        Err(r) => return r,
    };
    let name = crate::routes::support::team_name(&state, &claims.team_id).await;
    ok(consent_view(&e, &name, linked(&member), team.on()))
}

/// `POST /api/local-runs/enrol/{request_id}`: allow or decline. Allowing
/// needs a linked GitHub login and local runs on for the team; it binds the
/// machine to the person and the team.
#[utoipa::path(post, path = "/api/local-runs/enrol/{request_id}", tag = "Local runs",
    params(("request_id" = String, Path)), request_body = ConsentAnswer,
    responses((status = 200, body = ConsentView), (status = 400, body = ErrorBody, description = "no_github_link"),
        (status = 403, body = ErrorBody), (status = 409, body = ErrorBody)))]
pub async fn answer_consent(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    Path(request_id): Path<String>,
    Json(body): Json<ConsentAnswer>,
) -> Response {
    if let Err(r) = claims.require_role(1).map_err(role_refused) {
        return r;
    }
    if claims.support_view.is_some() || claims.api_key.is_some() {
        return forbidden("Only the person themselves can connect their machine.");
    }
    let e = match enrol_or_404(&state, &request_id).await {
        Ok(e) => e,
        Err(r) => return r,
    };
    if e.state != "pending" || e.expires < now() {
        return fail(
            StatusCode::CONFLICT,
            ErrorCode::ExpiredToken,
            "That request was already answered or expired. Start again: coderhelm setup",
        );
    }
    let team = match super::team(&state, &claims.team_id).await {
        Ok(t) => t,
        Err(e) => return unavailable("Team policy not read", e),
    };
    let member = match me_member(&state, &claims).await {
        Ok(m) => m,
        Err(r) => return r,
    };
    let t = tables(&state);
    let name = crate::routes::support::team_name(&state, &claims.team_id).await;
    let mut next = e.clone();
    if body.allow {
        if !linked(&member) {
            return fail(StatusCode::BAD_REQUEST, ErrorCode::NoGithubLink, "Link your GitHub account first: CoderHelm checks your GitHub access to each repository before a run.");
        }
        if !team.on() {
            return fail(
                StatusCode::FORBIDDEN,
                ErrorCode::LocalRunsOff,
                "Your team doesn't run tickets on people's machines.",
            );
        }
        if !team
            .policy
            .local_runs
            .person_allowed(&claims.sub, member.session_role())
        {
            return fail(
                StatusCode::FORBIDDEN,
                ErrorCode::LocalRunsOff,
                "Your team's policy keeps your tickets in CoderHelm's cloud.",
            );
        }
        next.state = "allowed".into();
        next.team_id = claims.team_id.clone();
        next.team_name = name.clone();
        next.person_id = claims.sub.clone();
        next.person_name = super::display_name(&member);
        next.session = common::local_runs::store::ConsentSession {
            since: now() as u64,
            via_okta: claims.via_okta,
            okta_sub: claims.okta_sub.clone(),
            entra: claims.entra.clone(),
        };
    } else {
        next.state = "denied".into();
    }
    match t.update_enrol(&next, "pending").await {
        Ok(common::local_runs::store::Write::Done) => {}
        Ok(_) => {
            return fail(
                StatusCode::CONFLICT,
                ErrorCode::ExpiredToken,
                "That request was already answered.",
            )
        }
        Err(e) => return unavailable("Consent not saved", e),
    }
    if body.allow {
        turn_on_unless_chosen(&t, &claims.team_id, &claims.sub).await;
    }
    t.audit(
        &claims.team_id,
        &claims.email,
        if body.allow {
            action::RUNNER_ALLOWED
        } else {
            action::RUNNER_DENIED
        },
        "",
        &format!("{} ({})", e.machine_name, e.os_user),
    )
    .await;
    ok(consent_view(&next, &name, linked(&member), team.on()))
}

/// A machine the person just allowed takes their tickets: "Run my tickets
/// on my machine" is turned on, unless the person saved a choice of their
/// own before (a saved record keeps whatever they chose).
pub async fn turn_on_unless_chosen(
    t: &common::local_runs::store::Tables,
    team: &str,
    person: &str,
) {
    let set = match t.settings_of(team, person).await {
        Ok(s) => s,
        Err(e) => {
            tracing::warn!(error = %e, "Settings not read after a machine was allowed");
            return;
        }
    };
    if set.version > 0 {
        return;
    }
    let on = runner_api::machines::PersonSettings { on: true, ..set };
    if let Err(e) = t.save_settings(team, person, &on, 0).await {
        tracing::warn!(error = %e, "Settings not turned on after a machine was allowed");
    }
}

// ── Policy and the kill switch ─────────────────────────────────────────

fn policy_store(state: &AppState) -> common::agent_policy::store::DynamoStore {
    common::agent_policy::store::DynamoStore::new(
        state.dynamo.clone(),
        state.config.settings_table_name.clone(),
    )
}

/// `GET /api/local-runs/policy`.
#[utoipa::path(get, path = "/api/local-runs/policy", tag = "Local runs",
    responses((status = 200, body = LocalRunsPolicy)))]
pub async fn policy(State(state): State<Shared>, Extension(claims): Extension<Claims>) -> Response {
    match super::team_policy(&state, &claims.team_id).await {
        Ok(p) => ok(p.local_runs),
        Err(e) => unavailable("Team policy not read", e),
    }
}

/// The machines the picker lists: live ones, each with its owner's consent.
fn choices_of(ms: &[Machine]) -> Vec<runner_api::team_work::MachineChoice> {
    ms.iter()
        .filter(|m| m.state != "removed" && m.state != "left")
        .map(|m| runner_api::team_work::MachineChoice {
            device_id: m.device_id.clone(),
            machine_name: m.machine_name.clone(),
            person_name: m.person_name.clone(),
            state: m.state.clone(),
            team_work: m.team_work.clone(),
        })
        .collect()
}

async fn work_routes_view(
    state: &AppState,
    team: &str,
) -> Result<runner_api::team_work::WorkRoutes, Response> {
    let routes = super::team_policy(state, team)
        .await
        .map_err(|e| unavailable("Team policy not read", e))?
        .local_runs
        .work_routes;
    let machines = choices_of(&machines_of(state, team, None).await?);
    Ok(runner_api::team_work::WorkRoutes {
        rows: runner_api::team_work::view(&routes, &machines),
        machines,
    })
}

/// `GET /api/local-runs/work-routes` (admins): "Where work runs", one row
/// per kind of work, and the machines whose owners allow team work.
#[utoipa::path(get, path = "/api/local-runs/work-routes", tag = "Local runs",
    responses((status = 200, body = runner_api::team_work::WorkRoutes), (status = 403, body = ErrorBody)))]
pub async fn work_routes_get(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
) -> Response {
    if let Err(r) = claims.require_role(3).map_err(role_refused) {
        return r;
    }
    match work_routes_view(&state, &claims.team_id).await {
        Ok(v) => ok(v),
        Err(r) => r,
    }
}

/// `PUT /api/local-runs/work-routes` (admins): save "Where work runs". A
/// machine is refused unless its owner allows that kind of team work on it.
#[utoipa::path(put, path = "/api/local-runs/work-routes", tag = "Local runs",
    request_body = runner_api::team_work::WorkRoutesSave,
    responses((status = 200, body = runner_api::team_work::WorkRoutes), (status = 400, body = ErrorBody), (status = 403, body = ErrorBody)))]
pub async fn work_routes_save(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<runner_api::team_work::WorkRoutesSave>,
) -> Response {
    if let Err(r) = claims.require_role(3).map_err(role_refused) {
        return r;
    }
    let rows = match work_routes(&state, &claims, &body.rows).await {
        Ok(r) => r,
        Err(r) => return r,
    };
    let said = rows
        .iter()
        .filter_map(|r| {
            r.kind
                .map(|k| format!("{}={}", k.as_str(), r.place.as_str()))
        })
        .collect::<Vec<_>>()
        .join(",");
    if let Err(r) = change_policy(&state, &claims.team_id, &claims.email, move |tp| {
        tp.local_runs.work_routes = rows.clone()
    })
    .await
    {
        return r;
    }
    tables(&state)
        .audit(
            &claims.team_id,
            &claims.email,
            action::POLICY_CHANGED,
            "",
            &format!("where work runs: {said}"),
        )
        .await;
    match work_routes_view(&state, &claims.team_id).await {
        Ok(v) => ok(v),
        Err(r) => r,
    }
}

/// `GET /api/local-runs/run-on` query: the kind of work an action starts,
/// and the repository it is for (left out for a bulk selection).
#[derive(Debug, Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct RunOnQuery {
    /// The kind of work, as in Where work runs.
    pub kind: String,
    /// `owner/name`; left out for a selection across repositories.
    #[serde(default)]
    pub repo: Option<String>,
}

/// The team's live machines, as the "Run on" menu reads them.
pub(crate) fn run_on_machines(
    machines: &[Machine],
) -> Vec<common::local_runs::team_route::RunOnMachine> {
    machines
        .iter()
        .filter(|m| m.state != "removed" && m.state != "left")
        .map(|m| common::local_runs::team_route::RunOnMachine {
            device_id: m.device_id.clone(),
            machine_name: m.machine_name.clone(),
            person_id: m.person_id.clone(),
            person_name: m.person_name.clone(),
            state: m.state.clone(),
            busy: !m.running.is_empty(),
            consent: m.team_work.clone(),
            ready_repos: m
                .repos
                .iter()
                .filter(|r| r.ready)
                .map(|r| r.repo.clone())
                .collect(),
        })
        .collect()
}

/// `GET /api/local-runs/run-on?kind=&repo=` (members): the "Run on" choice
/// on an action that starts work of one kind (a security Fix, a log
/// finding's fix, a test's fix, For you's fix): where the team's "Where
/// work runs" row sends it, and the places this person may pick instead.
/// Only an admin, or a machine's owner, may pick a machine; everyone else
/// sees the default only.
#[utoipa::path(get, path = "/api/local-runs/run-on", tag = "Local runs",
    params(RunOnQuery),
    responses((status = 200, body = runner_api::team_work::RunOn), (status = 400, body = ErrorBody)))]
pub async fn run_on(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    axum::extract::Query(q): axum::extract::Query<RunOnQuery>,
) -> Response {
    let Some(kind) = runner_api::team_work::WorkKind::parse(&q.kind) else {
        return invalid("kind is one of the kinds of work in Where work runs.");
    };
    let repo = q.repo.as_deref().unwrap_or("").trim();
    if repo.len() > 200 || repo.chars().any(char::is_control) {
        return invalid("repo is owner/name.");
    }
    let team = match super::team(&state, &claims.team_id).await {
        Ok(t) => t,
        Err(e) => return unavailable("Team policy not read", e),
    };
    let machines = match machines_of(&state, &claims.team_id, None).await {
        Ok(m) => run_on_machines(&m),
        Err(r) => return r,
    };
    ok(common::local_runs::team_route::run_on(
        &common::local_runs::team_route::RunOnInput {
            kind,
            repo,
            routes: &team.policy.local_runs.work_routes,
            machines: &machines,
            caller_id: &claims.sub,
            caller_is_admin: is_admin(&claims),
            local_runs_on: team.policy.local_runs.on() && !team.paused(),
        },
    ))
}

/// Change the team policy once, from what is stored now.
async fn change_policy(
    state: &AppState,
    team: &str,
    by: &str,
    f: impl Fn(&mut common::agent_policy::model::TeamPolicy),
) -> Result<common::agent_policy::model::TeamPolicy, Response> {
    let st = policy_store(state);
    for _ in 0..3 {
        let mut p = st
            .load(team)
            .await
            .map_err(|e| unavailable("Team policy not read", e))?;
        let read = p.version;
        f(&mut p);
        p.version = read + 1;
        p.updated_by = by.to_string();
        p.updated_at = Utc::now().to_rfc3339();
        match st.save(team, &p, read).await {
            Ok(()) => return Ok(p),
            Err(StoreError::Conflict) => continue,
            Err(e) => return Err(unavailable("Team policy not saved", format!("{e:?}"))),
        }
    }
    Err(conflict("The policy changed while saving. Try again."))
}

/// The team's machines as "Where work runs" may pick them: live, with
/// their owners' consent.
pub(crate) async fn team_machines(
    state: &AppState,
    team: &str,
) -> Result<Vec<common::local_runs::team_route::TeamMachine>, Response> {
    Ok(machines_of(state, team, None)
        .await?
        .into_iter()
        .map(|m| common::local_runs::team_route::TeamMachine {
            live: m.state != "removed" && m.state != "left",
            device_id: m.device_id,
            machine_name: m.machine_name,
            person_id: m.person_id,
            person_name: m.person_name,
            consent: m.team_work,
        })
        .collect())
}

/// The name the run page shows for the person calling.
pub(crate) async fn caller_name(state: &AppState, claims: &Claims) -> String {
    people(state, &claims.team_id)
        .await
        .ok()
        .and_then(|v| v.into_iter().find(|p| p.id == claims.sub))
        .map(|p| p.name)
        .filter(|n| !n.trim().is_empty())
        .unwrap_or_else(|| claims.email.clone())
}

/// The table as saved by this admin, against the team's machines now and
/// the table before.
pub(crate) async fn work_routes(
    state: &AppState,
    claims: &Claims,
    rows: &[runner_api::team_work::KindRoute],
) -> Result<Vec<runner_api::team_work::KindRoute>, Response> {
    let before = super::team(state, &claims.team_id)
        .await
        .map(|t| t.policy.local_runs.work_routes)
        .unwrap_or_default();
    let machines = if rows
        .iter()
        .any(|r| r.place == runner_api::team_work::Place::Machine)
    {
        team_machines(state, &claims.team_id).await?
    } else {
        Vec::new()
    };
    let name = saver_name(state, claims).await;
    let at = Utc::now().to_rfc3339();
    common::local_runs::team_route::stamp(
        rows,
        &before,
        &machines,
        common::local_runs::team_route::Saver {
            name: &name,
            id: &claims.sub,
            at: &at,
        },
    )
    .map_err(|why| invalid(&why))
}

/// The saving admin's name, their email when they have none.
async fn saver_name(state: &AppState, claims: &Claims) -> String {
    people(state, &claims.team_id)
        .await
        .ok()
        .and_then(|v| v.into_iter().find(|p| p.id == claims.sub))
        .map(|p| p.name)
        .filter(|n| !n.trim().is_empty())
        .unwrap_or_else(|| claims.email.clone())
}

/// `PUT /api/local-runs/policy` (admins).
#[utoipa::path(put, path = "/api/local-runs/policy", tag = "Local runs",
    request_body = LocalRunsPolicy,
    responses((status = 200, body = LocalRunsPolicy), (status = 400, body = ErrorBody), (status = 403, body = ErrorBody)))]
pub async fn save_policy(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    Json(p): Json<LocalRunsPolicy>,
) -> Response {
    if let Err(r) = claims.require_role(3).map_err(role_refused) {
        return r;
    }
    if let Some(why) = refused_shape(p.allowable_commands.iter().map(String::as_str)) {
        return invalid(&why);
    }
    if let Some(why) = p.invalid() {
        return invalid(why);
    }
    if !p.isolation.available() {
        return invalid(
            "Containers on the machine aren't available yet; use Claude Code's sandbox.",
        );
    }
    // "Where work runs": each machine row needs its owner's consent for the
    // kind; who chose each row is the server's to say.
    let mut p = p;
    match work_routes(&state, &claims, &p.work_routes).await {
        Ok(rows) => p.work_routes = rows,
        Err(r) => return r,
    }
    // Who turned each capability off is the server's to say: a new off
    // gets this admin, an off kept from before keeps its record.
    let name = saver_name(&state, &claims).await;
    let at = Utc::now().to_rfc3339();
    let saved = match change_policy(&state, &claims.team_id, &claims.email, |tp| {
        let mut next = p.clone();
        next.stamp(
            &tp.local_runs,
            runner_api::policy::Saver {
                name: &name,
                id: &claims.sub,
                at: &at,
            },
        );
        tp.local_runs = next
    })
    .await
    {
        Ok(v) => v,
        Err(r) => return r,
    };
    tables(&state)
        .audit(
            &claims.team_id,
            &claims.email,
            action::POLICY_CHANGED,
            "",
            &format!("mode {:?}", saved.local_runs.mode),
        )
        .await;
    ok(saved.local_runs)
}

/// `POST /api/local-runs/kill` (admins): every machine stops its Claude at
/// its next poll and takes nothing new; uploads are refused.
#[utoipa::path(post, path = "/api/local-runs/kill", tag = "Local runs",
    request_body = KillSwitch,
    responses((status = 200, body = TeamSide), (status = 403, body = ErrorBody)))]
pub async fn kill(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<KillSwitch>,
) -> Response {
    if let Err(r) = claims.require_role(3).map_err(role_refused) {
        return r;
    }
    let by = claims.email.clone();
    let paused = body.paused;
    if let Err(r) = change_policy(&state, &claims.team_id, &claims.email, move |tp| {
        tp.local_runs_pause = paused.then(|| Pause {
            reason: "Runs on people's machines are paused.".into(),
            by: by.clone(),
            at: Utc::now().to_rfc3339(),
            until: None,
        });
    })
    .await
    {
        return r;
    }
    tables(&state)
        .audit(
            &claims.team_id,
            &claims.email,
            action::KILL_SWITCH,
            "",
            if paused { "on" } else { "off" },
        )
        .await;
    match super::team(&state, &claims.team_id).await {
        Ok(t) => ok(team_side(&t)),
        Err(e) => unavailable("Team policy not read", e),
    }
}

// ── A run's local side ─────────────────────────────────────────────────

pub(crate) async fn run_item(state: &AppState, team: &str, run: &str) -> Result<Item, Response> {
    let r = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", s(team))
        .key("run_id", s(run))
        .consistent_read(true)
        .send()
        .await
        .map_err(|e| {
            unavailable(
                "Run not read",
                aws_sdk_dynamodb::error::DisplayErrorContext(&e),
            )
        })?;
    r.item()
        .cloned()
        .ok_or_else(|| not_found("There's no such run on your team."))
}

/// The run's assignee: the member it was routed for, or whose machine has
/// (had) it.
fn assignee_of(rec: &RunRecord) -> &str {
    if rec.assignee_id.is_empty() {
        &rec.person
    } else {
        &rec.assignee_id
    }
}

pub(crate) async fn run_view(
    state: &AppState,
    claims: &Claims,
    team: &str,
    run_id: &str,
) -> Result<RunLocal, Response> {
    let item = run_item(state, team, run_id).await?;
    let rec = RunRecord::from_item(&item);
    if !local_ever(&rec) {
        return Err(not_found("Local runs don't apply to this run."));
    }
    let progress = if rec.round > 0 {
        tables(state)
            .events(team, run_id, rec.round)
            .await
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    let assignee = assignee_of(&rec).to_string();
    let mine = assignee == claims.sub;
    let fallback = if rec.fallback_at > 0 {
        rfc(rec.fallback_at)
    } else {
        String::new()
    };
    // Evidence and the repro brief are shown only to people who can read
    // the run's repository on GitHub now.
    let sees_repo = super::evidence::sees_repo(state, claims, &item, &rec.repo).await;
    let lease_until = if rec.lease.until > 0 && !rec.lease.holder.is_empty() {
        rfc(rec.lease.until)
    } else {
        String::new()
    };
    Ok(RunLocal {
        run_id: rec.run_id.clone(),
        executor: rec.executor,
        route_reason: rec.route_reason.unwrap_or(RouteReason::NoRunner),
        state: rec.state,
        person_name: rec.person_name.clone(),
        // The machine's own name only to its person and admins.
        machine_name: if mine || is_admin(claims) {
            rec.machine_name.clone()
        } else {
            String::new()
        },
        round: rec.round,
        epoch: rec.lease.epoch,
        lease_until,
        fallback_at: fallback,
        work_sent: super::goes_on::begins_again(&tables(state), team, &rec)
            .await
            .is_some(),
        stays_because: match rec.state {
            Some(LocalState::AwaitingStart) => gs(&item, super::goes_on::STAYS),
            _ => String::new(),
        },
        stays_until: item
            .get(super::goes_on::STAYS_UNTIL)
            .and_then(|v| v.as_n().ok()?.parse().ok())
            .filter(|at| *at > 0 && rec.state == Some(LocalState::AwaitingStart))
            .map(rfc)
            .unwrap_or_default(),
        resets_at: rec.resets_at.clone(),
        end_code: rec.end_code.clone(),
        progress,
        gate: rec.gate.clone(),
        trust: common::local_runs::trust::known(&rec.trust).to_string(),
        trust_detail: rec.trust.clone(),
        rounds: common::local_runs::rounds::shown(
            &rec,
            item.contains_key(common::run_round::FIELD),
        ),
        repro: if sees_repo {
            super::evidence::repro_of(&tables(state), team, run_id, rec.round).await
        } else {
            None
        },
        evidence: if sees_repo {
            super::evidence::rounds_of(&tables(state), team, run_id, &rec.evidence).await
        } else {
            Vec::new()
        },
        differs: rec.differs.clone().filter(|_| sees_repo),
        can_choose_local: mine && !assignee.is_empty(),
        assigned_by: if rec.route_reason == Some(RouteReason::AssignedByOther) {
            rec.assigned_by.clone()
        } else {
            String::new()
        },
        follow: super::follow::for_run(state, claims, team, &rec, &item, is_admin(claims)).await,
        placement: Some(super::placement::of_run(state, claims, &item, &rec).await),
        usage: usage_of(&item, &rec),
        team: rec.team_kind.map(|kind| runner_api::machines::TeamRun {
            kind,
            line: rec.team_line().unwrap_or_default(),
            routed_by: rec.team_by.clone(),
        }),
        claude: super::open_here::view(state, claims, team, &item, &rec).await,
    })
}

/// The run's tokens where they were used: the person's Claude plan, and
/// CoderHelm's cloud. Two numbers, never one.
fn usage_of(item: &Item, rec: &RunRecord) -> Option<runner_api::usage::RunUsage> {
    let n = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_n().ok())
            .and_then(|v| v.parse::<f64>().ok())
            .unwrap_or(0.0)
            .max(0.0) as u64
    };
    let (input, read, write, output) = (
        n("tokens_in"),
        n("cache_read_tokens"),
        n("cache_write_tokens"),
        n("tokens_out"),
    );
    let usage = runner_api::usage::RunUsage {
        claude_plan: rec.machine_usage.clone(),
        cloud: runner_api::usage::CloudTokens {
            input_tokens: input,
            cache_read_tokens: read,
            cache_write_tokens: write,
            output_tokens: output,
            total_tokens: input + read + write + output,
        },
    };
    (!usage.claude_plan.is_empty() || usage.cloud.total_tokens > 0).then_some(usage)
}

/// Local runs touched the run: it went to (or waited for) a machine, or
/// its hand-off recorded a route.
fn local_ever(rec: &RunRecord) -> bool {
    rec.executor == Executor::Local || rec.route_reason.is_some() || rec.state.is_some()
}

/// `GET /api/runs/{run_id}/local`'s answer: the run's local side, or, for a
/// run local runs never touched, that it isn't local and where it codes.
#[derive(Debug, Serialize, utoipa::ToSchema)]
#[serde(untagged)]
pub enum RunLocalAnswer {
    Local(Box<RunLocal>),
    NotLocal(RunNotLocal),
}

/// `GET /api/runs/{run_id}/local`: the run's local side; for a run local
/// runs never touched, `{local: false}` with where it codes and why (a run
/// still planning: where its coding step goes after the plan). 404 only for
/// a run that isn't on the team.
#[utoipa::path(get, path = "/api/runs/{run_id}/local", tag = "Local runs",
    params(("run_id" = String, Path)),
    responses((status = 200, body = RunLocalAnswer), (status = 404, body = ErrorBody)))]
pub async fn run_local(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    Path(run_id): Path<String>,
) -> Response {
    match run_answer(&state, &claims, &run_id).await {
        Ok(v) => ok(v),
        Err(r) => r,
    }
}

/// The run as the page reads it, as a response.
pub(crate) async fn run_answer_response(
    state: &AppState,
    claims: &Claims,
    run_id: &str,
) -> Response {
    match run_answer(state, claims, run_id).await {
        Ok(v) => ok(v),
        Err(r) => r,
    }
}

async fn run_answer(
    state: &AppState,
    claims: &Claims,
    run_id: &str,
) -> Result<RunLocalAnswer, Response> {
    let item = run_item(state, &claims.team_id, run_id).await?;
    let rec = RunRecord::from_item(&item);
    if local_ever(&rec) {
        return run_view(state, claims, &claims.team_id, run_id)
            .await
            .map(|v| RunLocalAnswer::Local(Box::new(v)));
    }
    Ok(RunLocalAnswer::NotLocal(RunNotLocal {
        run_id: run_id.to_string(),
        local: false,
        placement: super::placement::of_run(state, claims, &item, &rec).await,
    }))
}

/// `POST /api/runs/{run_id}/local/where`: "Run in cloud" (anyone with run
/// rights), "Run on my machine" or "Wait for my machine" (the assignee).
#[utoipa::path(post, path = "/api/runs/{run_id}/local/where", tag = "Local runs",
    params(("run_id" = String, Path)), request_body = WhereRequest,
    responses((status = 200, body = RunLocal), (status = 403, body = ErrorBody), (status = 409, body = ErrorBody)))]
pub async fn run_where(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    Path(run_id): Path<String>,
    Json(body): Json<WhereRequest>,
) -> Response {
    // Checked here for the route (the team page's table reads it) and
    // again in `where_as` for the MCP's and the terminal's paths.
    if let Err(r) = claims.require_role(1).map_err(role_refused) {
        return r;
    }
    where_as(&state, &claims, &run_id, body).await
}

/// Where a run goes, as `claims` asks: the run page's choice, the MCP's
/// `move_run` and the terminal's `coderhelm move` take this one path.
pub(crate) async fn where_as(
    state: &AppState,
    claims: &Claims,
    run_id: &str,
    body: WhereRequest,
) -> Response {
    if let Err(r) = claims.require_role(1).map_err(role_refused) {
        return r;
    }
    let (state, claims, run_id) = (state, claims.clone(), run_id.to_string());
    let team = claims.team_id.clone();
    let item = match run_item(state, &team, &run_id).await {
        Ok(i) => i,
        Err(r) => return r,
    };
    let rec = RunRecord::from_item(&item);
    let t = tables(state);
    // Still planning: the choice is kept for the hand-off after the plan.
    if !local_ever(&rec) && super::placement::still_planning(&rec, &gs(&item, "status")) {
        if body.to == Where::Machine {
            return conflict("Pick a machine once its plan is ready; until then, choose your machine or the cloud.");
        }
        return choose_while_planning(state, &claims, &item, &rec, body.to).await;
    }
    // In the cloud, and never on a machine: it moves to one until the
    // cloud's coding starts (`move_run`).
    if super::move_run::is_move(&rec, body.to) {
        return super::move_run::ask(state, &claims, &item, &rec, &body).await;
    }
    let assignee = assignee_of(&rec).to_string();
    match body.to {
        Where::Cloud => {
            if rec.executor == Executor::Cloud
                && rec.state.is_none_or(|s| s == LocalState::MovedToCloud)
            {
                return conflict("It already runs in CoderHelm's cloud.");
            }
            if rec.state == Some(LocalState::Pushed) && rec.landing.is_none() {
                let person = match rec.person.as_str() {
                    "" => &assignee,
                    p => p,
                };
                match t.work(&team, person, &run_id).await {
                    Ok(Some(_)) => {}
                    Ok(None) => return conflict(
                        "The machine's work is on its branch already, so nothing is left to move.",
                    ),
                    Err(e) => return unavailable("Waiting round not read", e),
                }
            }
            if let Err(e) = super::send_to_cloud_at(
                state,
                &team,
                &run_id,
                rec.round,
                RouteReason::OverrideCloud.as_str(),
                Some(rec.lease.epoch),
            )
            .await
            {
                return unavailable("Run not moved to the cloud", e);
            }
            let name = caller_name(state, &claims).await;
            let _ = t
                .note(
                    &team,
                    &run_id,
                    &format!(
                        "Asked to move to CoderHelm's cloud, by {}.",
                        if name.trim().is_empty() {
                            "a teammate"
                        } else {
                            name.trim()
                        }
                    ),
                )
                .await;
        }
        Where::Machine => {
            return conflict(
                "It's already on a machine. Move it to the cloud first to pick another.",
            );
        }
        Where::Local | Where::WaitForMachine => {
            if assignee != claims.sub {
                return forbidden("Only the person it's assigned to can run it on their machine.");
            }
            let mut w = match t.work(&team, &claims.sub, &run_id).await {
                Ok(Some(w)) => w,
                Ok(None) => return conflict("It already went on in CoderHelm's cloud."),
                Err(e) => return unavailable("Waiting round not read", e),
            };
            let pol = match super::team_policy(state, &team).await {
                Ok(p) => p,
                Err(e) => return unavailable("Team policy not read", e),
            };
            let mut sets = vec![("route_reason", s(RouteReason::OverrideLocal.as_str()))];
            if body.to == Where::WaitForMachine {
                // Bounded by the team's longest hold.
                w.wait_longer(pol.local_runs.max_hold_hours, now());
                let until = w.fallback_at;
                sets.push(("local_fallback_at", AttributeValue::N(until.to_string())));
                sets.push(("local_state", s("waiting_for_machine")));
            } else {
                // Its wait still ends: only what held it back goes.
                w.fallback_at = w.due_at();
                w.hold_until = 0;
                if w.state != "claimed" {
                    w.state = "queued".into();
                }
            }
            if let Err(e) = t.put_work(&w).await {
                return unavailable("Waiting round not saved", e);
            }
            if let Err(e) = t.set_run(&team, &run_id, &sets).await {
                return unavailable("Run not updated", e);
            }
        }
    }
    t.audit(
        &team,
        &claims.email,
        action::WHERE_CHOSEN,
        &run_id,
        &format!("{:?}", body.to),
    )
    .await;
    match run_view(state, &claims, &team, &run_id).await {
        Ok(v) => ok(v),
        Err(r) => r,
    }
}

/// "Run it on my machine instead" (the assignee, when the router would
/// take it there) or "Run it in the cloud instead" (anyone with run rights)
/// on a run still planning: kept on the run for its hand-off.
async fn choose_while_planning(
    state: &AppState,
    claims: &Claims,
    item: &Item,
    rec: &RunRecord,
    to: Where,
) -> Response {
    let now_at = super::placement::of_run(state, claims, item, rec).await;
    let choice = match to {
        Where::Cloud if now_at.can_cloud => "cloud",
        Where::Cloud => return conflict("It already runs in CoderHelm's cloud."),
        Where::Local | Where::WaitForMachine if now_at.can_local => "local",
        Where::Local | Where::WaitForMachine if !now_at.mine => {
            return forbidden("Only the person it's assigned to can run it on their machine.")
        }
        Where::Local | Where::WaitForMachine => {
            return conflict("Your machine can't take this run now.")
        }
        Where::Machine => return conflict("Pick a machine once its plan is ready."),
    };
    let t = tables(state);
    if let Err(e) = t
        .set_run(
            &claims.team_id,
            &rec.run_id,
            &[
                ("route_choice", s(choice)),
                ("route_choice_by", s(&claims.sub)),
            ],
        )
        .await
    {
        return unavailable("Choice not saved", e);
    }
    t.audit(
        &claims.team_id,
        &claims.email,
        action::WHERE_CHOSEN,
        &rec.run_id,
        &format!("{to:?} after the plan"),
    )
    .await;
    let rec = RunRecord {
        route_choice: choice.into(),
        route_choice_by: claims.sub.clone(),
        ..rec.clone()
    };
    ok(RunNotLocal {
        run_id: rec.run_id.clone(),
        local: false,
        placement: super::placement::of_run(state, claims, item, &rec).await,
    })
}

#[derive(Debug, Deserialize, utoipa::ToSchema)]
pub struct HeldBody {
    #[serde(default)]
    pub keep: Vec<String>,
    #[serde(default)]
    pub drop: Vec<String>,
}

/// The kept upload with the dropped files taken out; `None` when nothing
/// is left to push.
pub fn drop_held(a: &Accepted, drop: &BTreeSet<String>) -> Option<Accepted> {
    let commits: Vec<_> = a
        .commits
        .iter()
        .map(|c| common::local_runs::store::AcceptedCommit {
            message: c.message.clone(),
            files: c
                .files
                .iter()
                .filter(|f| !drop.contains(&f.path))
                .cloned()
                .collect(),
        })
        .filter(|c| !c.files.is_empty())
        .collect();
    // The machine checked the change with the dropped files in it.
    let recheck = a.recheck.clone().filter(|_| commits == a.commits);
    (!commits.is_empty()).then(|| Accepted {
        commits,
        recheck,
        ..a.clone()
    })
}

/// `POST /api/runs/{run_id}/local/held`: keep or drop the files the gate
/// held (outside the plan); then the work is checked and pushed.
#[utoipa::path(post, path = "/api/runs/{run_id}/local/held", tag = "Local runs",
    params(("run_id" = String, Path)), request_body = HeldBody,
    responses((status = 200, body = RunLocal), (status = 400, body = ErrorBody), (status = 403, body = ErrorBody), (status = 409, body = ErrorBody)))]
pub async fn run_held(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    Path(run_id): Path<String>,
    Json(body): Json<HeldBody>,
) -> Response {
    if let Err(r) = claims.require_role(1).map_err(role_refused) {
        return r;
    }
    let team = claims.team_id.clone();
    let item = match run_item(&state, &team, &run_id).await {
        Ok(i) => i,
        Err(r) => return r,
    };
    let rec = RunRecord::from_item(&item);
    if assignee_of(&rec) != claims.sub && rec.person != claims.sub {
        return forbidden("Only the person whose machine did the work, or the one the run is assigned to, says which of its files to keep and which to drop.");
    }
    if common::local_runs::landing::over(&rec.status) {
        return conflict("This run is over, so its files aren't waiting for you any more.");
    }
    if rec.state != Some(LocalState::HeldFiles) {
        return conflict("No files are waiting for you on this run.");
    }
    if rec.held_upload.is_empty() {
        // Kept work lands; with nothing to land, the run goes to the cloud,
        // and it is told again.
        if rec.landing.is_some() {
            return conflict("No files are waiting for you on this run.");
        }
        return match super::send_to_cloud(&state, &team, &run_id, rec.round, "failed").await {
            Ok(()) => conflict("The files were decided on already; the run goes on in the cloud."),
            Err(e) => unavailable("Run not moved to the cloud", e),
        };
    }
    let held: BTreeSet<String> = rec
        .gate
        .iter()
        .filter(|n| n.code == "out_of_scope" && !n.path.is_empty())
        .map(|n| n.path.clone())
        .collect();
    let keep: BTreeSet<String> = body.keep.iter().cloned().collect();
    let drop: BTreeSet<String> = body.drop.iter().cloned().collect();
    if !keep.is_disjoint(&drop) || keep.union(&drop).cloned().collect::<BTreeSet<_>>() != held {
        return invalid("Say keep or drop for each held file, once.");
    }
    let t = tables(&state);
    let kept: Option<Accepted> = match t.blob(&rec.held_upload).await {
        Ok(kept) => kept,
        Err(e) => return unavailable("Held upload not read", e),
    };
    let gone = kept.is_none();
    // Two presses, or a run that moved on since it was read: only the one the
    // files still wait for decides.
    const DECIDED: &str =
        "The files were decided on already, or the run moved on. Look at it again.";
    let Some(next) = kept.and_then(|k| drop_held(&k, &drop)) else {
        match t.decide_held(&team, &rec, &[]).await {
            Ok(Write::Done) => {}
            Ok(Write::Refused) => return conflict(DECIDED),
            Err(e) => return unavailable("Run not updated", e),
        }
        if let Err(e) = super::send_to_cloud(&state, &team, &run_id, rec.round, "failed").await {
            // Not told: they wait for the person again.
            if let Err(e) = t.hold_again(&team, &rec).await {
                tracing::warn!(run_id, error = %e, "A run's held files weren't put back");
            }
            return unavailable("Run not moved to the cloud", e);
        }
        if gone {
            return conflict("The held work is gone; the run goes on in the cloud.");
        }
        return match run_view(&state, &claims, &team, &run_id).await {
            Ok(v) => ok(v),
            Err(r) => r,
        };
    };
    // A name of its own for each answer.
    let decided = format!("-decided-{}.json", ulid::Ulid::new());
    let key = rec.held_upload.replace(".json", &decided);
    if let Err(e) = t.put_blob(&key, &next).await {
        return unavailable("Upload not kept", e);
    }
    let flags: Vec<_> = rec
        .gate
        .iter()
        .filter(|n| n.code != "out_of_scope")
        .cloned()
        .collect();
    let landing = common::local_runs::LandMessage {
        team_id: team.clone(),
        run_id: run_id.clone(),
        round: rec.round,
        epoch: rec.lease.epoch,
        upload_key: key,
        regenerate: Vec::new(),
        flags,
        cloud: String::new(),
        tries: 0,
    };
    let mut sets = vec![("local_state", s("uploading"))];
    sets.extend(common::local_runs::landing::keep(&landing, now()));
    if common::local_runs::sent::goes_on(rec.kind) {
        sets.push(common::local_runs::sent::opened(&[&landing.upload_key]));
    }
    match t.decide_held(&team, &rec, &sets).await {
        Ok(Write::Done) => {}
        Ok(Write::Refused) => return conflict(DECIDED),
        Err(e) => return unavailable("Run not updated", e),
    }
    let msg = common::messages::WorkerMessage::LocalLand(landing);
    if let Err(e) = super::to_worker(&state, &msg).await {
        return unavailable("Landing not queued", e);
    }
    t.audit(
        &team,
        &claims.email,
        action::HELD_DECIDED,
        &run_id,
        &format!("kept {} dropped {}", keep.len(), drop.len()),
    )
    .await;
    match run_view(&state, &claims, &team, &run_id).await {
        Ok(v) => ok(v),
        Err(r) => r,
    }
}

/// How a waiting round starts.
#[derive(Debug, Default, Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct StartHow {
    /// Without the work that was sent before. Asked for in these words only:
    /// otherwise a round never begins from nothing while CoderHelm has work
    /// of it.
    #[serde(default)]
    pub begin_again: bool,
}

/// `POST /api/runs/{run_id}/local/start`: the assignee says yes to a round
/// held for them (they ask before each start); the next offer is claimed
/// without asking.
#[utoipa::path(post, path = "/api/runs/{run_id}/local/start", tag = "Local runs",
    params(("run_id" = String, Path), StartHow),
    responses((status = 200, body = RunLocal), (status = 409, body = ErrorBody)))]
pub async fn run_start(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    Path(run_id): Path<String>,
    Query(how): Query<StartHow>,
) -> Response {
    if let Err(r) = claims.require_role(1).map_err(role_refused) {
        return r;
    }
    let team = claims.team_id.clone();
    let t = tables(&state);
    let mut w = match t.work(&team, &claims.sub, &run_id).await {
        Ok(Some(w)) => w,
        Ok(None) => return conflict("Nothing of yours waits to start on this run."),
        Err(e) => return unavailable("Waiting round not read", e),
    };
    let rec = match t.run_local(&team, &run_id).await {
        Ok(Some(r)) => r,
        Ok(None) => return not_found("There's no such run on your team."),
        Err(e) => return unavailable("Run not read", e),
    };
    let settings = match t.settings_of(&team, &claims.sub).await {
        Ok(s) => s,
        Err(e) => return unavailable("Person settings not read", e),
    };
    if rec.round_over(&w) {
        return conflict("This run ended. Retry goes on with it.");
    }
    let waiting = rec.state == Some(LocalState::AwaitingStart)
        || (matches!(w.state.as_str(), "queued" | "offered") && settings.ask_before_start);
    if !waiting || w.state == "claimed" {
        return conflict("This run isn't waiting for your start.");
    }
    if !how.begin_again {
        if let Some(why) = super::goes_on::begins_again(&t, &team, &rec).await {
            return conflict(why);
        }
    }
    w.begin_again = how.begin_again;
    w.start_approved = true;
    if let Err(e) = t.put_work(&w).await {
        return unavailable("Waiting round not saved", e);
    }
    let next = if w.state == "offered" {
        "offered"
    } else {
        "queued"
    };
    // Its machine has as long as any to take it, from now.
    let sets = [
        ("local_state", s(next)),
        ("updated_at", s(&chrono::Utc::now().to_rfc3339())),
    ];
    if let Err(e) = t.set_run(&team, &run_id, &sets).await {
        return unavailable("Run not updated", e);
    }
    t.audit(
        &team,
        &claims.email,
        action::START_APPROVED,
        &run_id,
        &w.ticket_key,
    )
    .await;
    match run_view(&state, &claims, &team, &run_id).await {
        Ok(v) => ok(v),
        Err(r) => r,
    }
}

// ── Rating ─────────────────────────────────────────────────────────────

/// The reasons a rating may give.
pub const RATING_REASONS: &[&str] = &[
    "wrong_approach",
    "missed_part",
    "too_many_changes",
    "broke_something",
    "good",
];

#[derive(Debug, Deserialize, utoipa::ToSchema)]
pub struct RatingBody {
    pub good: bool,
    #[serde(default)]
    pub reasons: Vec<String>,
}

/// Why a rating can't be taken.
pub fn rating_invalid(b: &RatingBody) -> Option<&'static str> {
    if b.reasons.len() > 5
        || b.reasons
            .iter()
            .any(|r| r.len() > 40 || !RATING_REASONS.contains(&r.as_str()))
    {
        return Some("Reasons are up to 5 of wrong_approach, missed_part, too_many_changes, broke_something, good.");
    }
    None
}

/// The rating's reward event: the local coder's pool, one per person and
/// run (the first counts, as with any rating); the assignee's own rating
/// of work their machine did counts at half (`value` 0.5, noted
/// `self_rated`).
pub fn rating_event(
    team: &str,
    run: &str,
    person: &str,
    good: bool,
    self_rated: bool,
    at: &str,
) -> common::rewards::event::RewardEvent {
    use common::rewards::event::{RewardEvent, RewardKind, AGENT_CODER};
    let kind = if good {
        RewardKind::RatingUp
    } else {
        RewardKind::RatingDown
    };
    let agent = common::local_runs::learning::pool(AGENT_CODER, true);
    let mut e = RewardEvent::new(
        team,
        kind,
        &agent,
        at,
        &format!("local_rating#{run}#{person}"),
    )
    .with_detail(if good {
        "A person rated a run on a machine good"
    } else {
        "A person rated a run on a machine bad"
    })
    .with_source("dashboard:local_run_rating");
    e.run_id = run.to_string();
    if self_rated {
        e = e.with_value(0.5);
        e.notes.push("self_rated".into());
    }
    e
}

/// `POST /api/runs/{run_id}/local/rating`: a member rates a local run's
/// work. One rating per person per run; a repeat overwrites the stored one.
#[utoipa::path(post, path = "/api/runs/{run_id}/local/rating", tag = "Local runs",
    params(("run_id" = String, Path)), request_body = RatingBody,
    responses((status = 200, body = RunLocal), (status = 400, body = ErrorBody), (status = 403, body = ErrorBody)))]
pub async fn run_rating(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    Path(run_id): Path<String>,
    Json(body): Json<RatingBody>,
) -> Response {
    if let Err(r) = claims.require_role(1).map_err(role_refused) {
        return r;
    }
    if claims.api_key.is_some() || claims.support_view.is_some() {
        return forbidden("Only a person rates a run.");
    }
    if let Some(why) = rating_invalid(&body) {
        return invalid(why);
    }
    let team = claims.team_id.clone();
    let item = match run_item(&state, &team, &run_id).await {
        Ok(i) => i,
        Err(r) => return r,
    };
    let rec = RunRecord::from_item(&item);
    if rec.executor != Executor::Local && rec.person.is_empty() {
        return conflict("This run didn't run on a machine.");
    }
    let at = Utc::now().to_rfc3339();
    let self_rated = assignee_of(&rec) == claims.sub || rec.person == claims.sub;
    let saved = state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", s(&team))
        .item("sk", s(&format!("LOCAL_RATING#{run_id}#{}", claims.sub)))
        .item("good", AttributeValue::Bool(body.good))
        .item(
            "reasons",
            s(&serde_json::to_string(&body.reasons).unwrap_or_default()),
        )
        .item("self_rated", AttributeValue::Bool(self_rated))
        .item("at", s(&at))
        .send()
        .await;
    if let Err(e) = saved {
        return unavailable(
            "Rating not saved",
            aws_sdk_dynamodb::error::DisplayErrorContext(&e),
        );
    }
    let ev = rating_event(&team, &run_id, &claims.sub, body.good, self_rated, &at);
    if let Err(e) =
        common::rewards::store::Store::new(&state.dynamo, &state.config.settings_table_name)
            .record(&ev)
            .await
    {
        warn!(error = %e, "Local run rating not recorded for learning");
    }
    tables(&state)
        .audit(
            &team,
            &claims.email,
            action::RATED,
            &run_id,
            &format!(
                "{}{}",
                if body.good { "good" } else { "bad" },
                if self_rated { " (self rated)" } else { "" }
            ),
        )
        .await;
    match run_view(&state, &claims, &team, &run_id).await {
        Ok(v) => ok(v),
        Err(r) => r,
    }
}

// ── For you ────────────────────────────────────────────────────────────

fn line_of(state: Option<LocalState>, machine: &str, task_title: Option<&str>) -> String {
    let on = if machine.is_empty() {
        "your machine".to_string()
    } else {
        machine.to_string()
    };
    match state {
        Some(LocalState::Running) => match task_title {
            Some(t) => format!("On {on}: {t}"),
            None => format!("Working on {on}"),
        },
        Some(LocalState::AwaitingStart) => "Waiting for you to start it".into(),
        Some(LocalState::Offered) | Some(LocalState::Queued) | None => format!("Next on {on}"),
        Some(LocalState::WaitingForMachine) | Some(LocalState::StoppedReporting) => {
            format!("Waiting for {on}")
        }
        Some(LocalState::Uploading) | Some(LocalState::Checking) => {
            "CoderHelm is checking the work".into()
        }
        Some(LocalState::CheckFailed) => "CoderHelm's check failed".into(),
        Some(LocalState::NeedsAnswer) => "Waiting for your answer".into(),
        Some(LocalState::Limit) => "Waiting for your Claude plan to reset".into(),
        Some(LocalState::HeldFiles) => "Some files wait for you to keep or drop".into(),
        Some(LocalState::Refused) => "The upload was refused".into(),
        Some(LocalState::MovedToCloud) => "Moved to CoderHelm's cloud".into(),
        Some(LocalState::Pushed) => "Pushed".into(),
        Some(LocalState::TakenOver) => "You took it over".into(),
        Some(LocalState::Interrupted) => format!("Interrupted on {on}. It waits for you there"),
    }
}

/// `GET /api/local-runs/foryou`: the person's local queue, with progress.
#[utoipa::path(get, path = "/api/local-runs/foryou", tag = "Local runs",
    responses((status = 200, body = LocalForYou)))]
pub async fn foryou(State(state): State<Shared>, Extension(claims): Extension<Claims>) -> Response {
    let team = claims.team_id.clone();
    let t = tables(&state);
    let works = t.works(&team, &claims.sub).await.unwrap_or_default();
    let runs = recent_runs(&state, &team, 7).await.unwrap_or_default();
    let by_id: HashMap<String, &Item> = runs.iter().map(|i| (gs(i, "run_id"), i)).collect();
    let mut out = LocalForYou::default();
    let in_queue: BTreeSet<String> = works.iter().map(|w| w.run_id.clone()).collect();
    for w in &works {
        let rec = t
            .run_local(&team, &w.run_id)
            .await
            .ok()
            .flatten()
            .unwrap_or_default();
        let (done, of, title) = if w.state == "claimed" {
            progress_of(&state, &team, &w.run_id, w.round).await
        } else {
            (0, 0, None)
        };
        let state_now = rec.state.or(match w.state.as_str() {
            "claimed" => Some(LocalState::Running),
            "offered" => Some(LocalState::Offered),
            _ => Some(LocalState::Queued),
        });
        out.running.push(LocalForYouRun {
            run_id: w.run_id.clone(),
            ticket_key: w.ticket_key.clone(),
            title: by_id
                .get(&w.run_id)
                .map(|i| gs(i, "title"))
                .unwrap_or_default(),
            task: if of > 0 { (done + 1).min(of) } else { 0 },
            of,
            line: line_of(state_now, &rec.machine_name, title.as_deref()),
            executor: Executor::Local,
            machine_name: rec.machine_name.clone(),
            fallback_at: if w.fallback_at > 0 {
                rfc(w.fallback_at)
            } else {
                String::new()
            },
            awaiting_start: rec.state == Some(LocalState::AwaitingStart),
            work_sent: super::goes_on::begins_again(&t, &team, &rec)
                .await
                .is_some(),
        });
    }
    // A round parked on a question leaves the queue; the run still waits
    // on the person ("Waiting on you").
    for i in &runs {
        let rec = RunRecord::from_item(i);
        if rec.assignee_id != claims.sub
            || in_queue.contains(&rec.run_id)
            || rec.executor != Executor::Local
            || rec.state != Some(LocalState::NeedsAnswer)
            || common::run_status::OVER.contains(&gs(i, "status").as_str())
        {
            continue;
        }
        out.waiting.push(LocalForYouRun {
            run_id: rec.run_id.clone(),
            ticket_key: rec.ticket_key.clone(),
            title: gs(i, "title"),
            task: 0,
            of: 0,
            line: "Waiting on you: answer its question".into(),
            executor: Executor::Local,
            machine_name: rec.machine_name.clone(),
            fallback_at: String::new(),
            awaiting_start: false,
            work_sent: false,
        });
    }
    for i in &runs {
        let rec = RunRecord::from_item(i);
        if rec.assignee_id != claims.sub
            || in_queue.contains(&rec.run_id)
            || rec.executor != Executor::Cloud
        {
            continue;
        }
        if rec.route_reason.is_none_or(|r| {
            matches!(
                r,
                RouteReason::CoderhelmAssignee | RouteReason::LocalRunsOff
            )
        }) {
            continue;
        }
        if !common::pr_view::RUN_ACTIVE.contains(&gs(i, "status").as_str()) {
            continue;
        }
        out.elsewhere.push(LocalForYouRun {
            run_id: rec.run_id.clone(),
            ticket_key: rec.ticket_key.clone(),
            title: gs(i, "title"),
            task: 0,
            of: 0,
            line: "In CoderHelm's cloud".into(),
            executor: Executor::Cloud,
            machine_name: String::new(),
            fallback_at: String::new(),
            awaiting_start: false,
            work_sent: false,
        });
    }
    ok(out)
}

// ── Learning ───────────────────────────────────────────────────────────

/// One run as Learning counts it: only what the server saw.
#[derive(Debug, Clone, Default)]
pub struct Observed {
    pub executor: Executor,
    pub machine: String,
    pub person: String,
    pub merged: bool,
    pub first_try: bool,
    pub fix_rounds: u32,
    pub reverted: bool,
    pub minutes_to_pr: Option<u32>,
    pub tokens: u64,
    pub ended: bool,
}

fn observe(i: &Item) -> Observed {
    let rec = RunRecord::from_item(i);
    let facts = common::pr_runs::facts_of(i);
    let fix_rounds = rec
        .rounds
        .iter()
        .filter(|r| common::local_runs::rounds::fixes(r))
        .count()
        .max(facts.fix_commits as usize) as u32;
    let minutes_to_pr = match (
        time_of(&gs(i, "created_at")),
        time_of(&gs(i, "pr_opened_at")),
    ) {
        (Some(a), Some(b)) if b >= a => Some(((b - a) / 60) as u32),
        _ => None,
    };
    Observed {
        executor: rec.executor,
        machine: rec.machine_name.clone(),
        person: rec.person_name.clone(),
        merged: merged(i),
        first_try: first_try(i),
        fix_rounds,
        reverted: reverted(i),
        minutes_to_pr,
        tokens: facts.tokens,
        ended: common::pr_runs::is_over(&facts) || merged(i),
    }
}

fn median(mut v: Vec<u32>) -> u32 {
    if v.is_empty() {
        return 0;
    }
    v.sort_unstable();
    v[v.len() / 2]
}

/// One pool's numbers.
pub fn pool(runs: &[&Observed], cloud: bool) -> PoolStats {
    let n = runs.len() as u32;
    let merged = runs.iter().filter(|r| r.merged).count() as u32;
    let with_pr: Vec<&&Observed> = runs.iter().filter(|r| r.minutes_to_pr.is_some()).collect();
    let rounds = if with_pr.is_empty() {
        0.0
    } else {
        let sum: u32 = with_pr.iter().map(|r| r.fix_rounds).sum();
        (sum as f64 / with_pr.len() as f64 * 10.0).round() / 10.0
    };
    let tokens: u64 = runs.iter().map(|r| r.tokens).sum();
    PoolStats {
        runs: n,
        merged,
        first_try: runs.iter().filter(|r| r.first_try).count() as u32,
        rounds,
        minutes_to_pr: median(with_pr.iter().filter_map(|r| r.minutes_to_pr).collect()),
        reverted: runs.iter().filter(|r| r.reverted).count() as u32,
        tokens_per_merge: (cloud && merged > 0).then(|| tokens / merged as u64),
        status: PoolStatus::Even,
        note: String::new(),
        machines: (!cloud).then(|| {
            runs.iter()
                .map(|r| r.machine.as_str())
                .filter(|m| !m.is_empty())
                .collect::<BTreeSet<_>>()
                .len() as u32
        }),
        local_pass: None,
    }
}

fn rate(p: &PoolStats) -> f64 {
    if p.runs == 0 {
        0.0
    } else {
        p.merged as f64 / p.runs as f64
    }
}

/// Fewer than this many finished runs in a pool and it's still trying.
pub const ENOUGH: u32 = 5;

/// Where each pool stands against the other, and why.
pub fn compare(cloud: &mut PoolStats, local: &mut PoolStats) -> Vec<LearningFinding> {
    let mut findings = Vec::new();
    if local.runs < ENOUGH || cloud.runs < ENOUGH {
        local.status = PoolStatus::Trying;
        cloud.status = PoolStatus::Trying;
        local.note = format!(
            "{} runs on machines so far; {ENOUGH} are needed to compare.",
            local.runs
        );
        cloud.note = format!("{} runs in the cloud.", cloud.runs);
        return findings;
    }
    let (l, c) = (rate(local), rate(cloud));
    let (ls, cs) = if l > c + 0.1 {
        (PoolStatus::Ahead, PoolStatus::Behind)
    } else if c > l + 0.1 {
        (PoolStatus::Behind, PoolStatus::Ahead)
    } else {
        (PoolStatus::Even, PoolStatus::Even)
    };
    local.status = ls;
    cloud.status = cs;
    let pct = |x: f64| (x * 100.0).round() as u32;
    local.note = format!("{}% merged over 30 days.", pct(l));
    cloud.note = format!("{}% merged over 30 days.", pct(c));
    if ls != PoolStatus::Even {
        let (better, worse) = if ls == PoolStatus::Ahead {
            ("on people's machines", "in the cloud")
        } else {
            ("in the cloud", "on people's machines")
        };
        findings.push(LearningFinding {
            title: format!("Runs {better} merge more often"),
            body: format!("{}% of runs on machines merged against {}% in the cloud, from the merges GitHub recorded. Runs {worse} may need a look.", pct(l), pct(c)),
        });
    }
    if local.reverted > 0 && local.reverted * 10 >= local.merged.max(1) {
        findings.push(LearningFinding {
            title: "Reverts after runs on machines".into(),
            body: format!(
                "{} of {} merged pull requests from machines were reverted.",
                local.reverted, local.merged
            ),
        });
    }
    findings
}

/// `GET /api/local-runs/learning`: the cloud coder against the local pool,
/// over 30 days, from server-observed outcomes only.
#[utoipa::path(get, path = "/api/local-runs/learning", tag = "Local runs",
    responses((status = 200, body = LocalLearning)))]
pub async fn learning(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
) -> Response {
    let runs = match recent_runs(&state, &claims.team_id, 30).await {
        Ok(v) => v,
        Err(e) => return unavailable("Runs not read", e),
    };
    let seen: Vec<Observed> = runs.iter().map(observe).filter(|o| o.ended).collect();
    let cloud_runs: Vec<&Observed> = seen
        .iter()
        .filter(|o| o.executor == Executor::Cloud)
        .collect();
    let local_runs: Vec<&Observed> = seen
        .iter()
        .filter(|o| o.executor == Executor::Local)
        .collect();
    let mut cloud = pool(&cloud_runs, true);
    let mut local = pool(&local_runs, false);
    let findings = compare(&mut cloud, &mut local);
    let mut by: BTreeMap<(String, String), MachinePool> = BTreeMap::new();
    for o in &local_runs {
        let e = by
            .entry((o.machine.clone(), o.person.clone()))
            .or_insert_with(|| MachinePool {
                machine_name: o.machine.clone(),
                person_name: o.person.clone(),
                runs: 0,
                merged: 0,
                first_try: 0,
                rounds: 0,
                reverted: 0,
            });
        e.runs += 1;
        e.merged += o.merged as u32;
        e.first_try += o.first_try as u32;
        e.rounds += o.fix_rounds;
        e.reverted += o.reverted as u32;
    }
    ok(LocalLearning {
        cloud,
        local,
        by_machine: by.into_values().collect(),
        findings,
    })
}

// ── Notification choices ───────────────────────────────────────────────

/// The person's notification choices, or the defaults.
pub async fn notify_of(state: &AppState, team: &str, person: &str) -> Result<LocalNotify, String> {
    nt::try_choices(
        &state.dynamo,
        &state.config.settings_table_name,
        team,
        person,
    )
    .await
}

/// `GET /api/local-runs/notifications`.
#[utoipa::path(get, path = "/api/local-runs/notifications", tag = "Local runs",
    responses((status = 200, body = LocalNotify)))]
pub async fn notifications(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
) -> Response {
    match notify_of(&state, &claims.team_id, &claims.sub).await {
        Ok(n) => ok(n),
        Err(e) => unavailable("Notification choices not read", e),
    }
}

/// `PUT /api/local-runs/notifications`, with `If-Match` the `version` read
/// (or the body's `version`).
#[utoipa::path(put, path = "/api/local-runs/notifications", tag = "Local runs",
    request_body = LocalNotify,
    params(("If-Match" = Option<String>, Header, description = "The choices' version as read")),
    responses((status = 200, body = LocalNotify), (status = 400, body = ErrorBody), (status = 409, body = ErrorBody)))]
pub async fn save_notifications(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    headers: HeaderMap,
    Json(n): Json<LocalNotify>,
) -> Response {
    if let Err(r) = claims.require_role(1).map_err(role_refused) {
        return r;
    }
    if let Some(why) = n.invalid() {
        return invalid(why);
    }
    if !n.time_zone.is_empty() && !nt::known_zone(&n.time_zone) {
        return invalid("That time zone isn't one CoderHelm knows.");
    }
    let expect = if_match(&headers).unwrap_or(n.version);
    match write_notify(&state, &claims.team_id, &claims.sub, n, expect).await {
        Ok(n) => ok(n),
        Err(None) => conflict("Your choices changed somewhere else. Load them again."),
        Err(Some(e)) => unavailable("Choices not saved", e),
    }
}

/// Writes the person's notification choices if their version is still
/// `expect`; `Err(None)` when it moved on.
pub async fn write_notify(
    state: &AppState,
    team: &str,
    person: &str,
    mut n: LocalNotify,
    expect: u64,
) -> Result<LocalNotify, Option<String>> {
    n.version = expect + 1;
    let data = serde_json::to_string(&n).map_err(|e| Some(e.to_string()))?;
    let mut q = state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", s(team))
        .item("sk", s(&format!("{}{}", nt::NOTIFY_PREFIX, person)))
        .item("data", s(&data))
        .item("version", AttributeValue::N(n.version.to_string()));
    q = if expect == 0 {
        q.condition_expression("attribute_not_exists(pk) OR version = :v")
    } else {
        q.condition_expression("version = :v")
    }
    .expression_attribute_values(":v", AttributeValue::N(expect.to_string()));
    match q.send().await {
        Ok(_) => Ok(n),
        Err(e) if format!("{e:?}").contains("ConditionalCheckFailed") => Err(None),
        Err(e) => Err(Some(
            aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string(),
        )),
    }
}

/// Changes the person's choices from an email's unsubscribe link, the
/// version moved on.
async fn change_choices(
    state: &AppState,
    team: &str,
    person: &str,
    change: impl FnOnce(&mut LocalNotify),
) -> Result<(), String> {
    let mut n = notify_of(state, team, person).await?;
    change(&mut n);
    n.version += 1;
    let data = serde_json::to_string(&n).map_err(|e| e.to_string())?;
    state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", s(team))
        .item("sk", s(&format!("{}{person}", nt::NOTIFY_PREFIX)))
        .item("data", s(&data))
        .item("version", AttributeValue::N(n.version.to_string()))
        .send()
        .await
        .map(|_| ())
        .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())
}

/// The person's daily digest off (the digest email's unsubscribe link).
pub async fn digest_off(state: &AppState, team: &str, person: &str) -> Result<(), String> {
    change_choices(state, team, person, |n| n.digest.on = false).await
}

/// Email off for these moments (an email's unsubscribe link); the digest
/// and the other moments stay as they are.
pub async fn moments_email_off(
    state: &AppState,
    team: &str,
    person: &str,
    moments: &[Moment],
) -> Result<(), String> {
    change_choices(state, team, person, |n| {
        for m in moments {
            n.grid.entry(*m).or_default().insert(Channel::Email, false);
        }
    })
    .await
}

/// `GET /api/local-runs/notifications/health`: each channel's last
/// delivery and last failure, with its reason.
#[utoipa::path(get, path = "/api/local-runs/notifications/health", tag = "Local runs",
    responses((status = 200, body = runner_api::notify::NotifyHealth)))]
pub async fn notify_health(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
) -> Response {
    let mut channels = common::local_runs::send::read_health(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
        &claims.sub,
    )
    .await;
    let devices = tables(&state)
        .devices(&claims.team_id)
        .await
        .unwrap_or_default();
    let names: Vec<String> = devices
        .iter()
        .filter(|d| d.person_id == claims.sub && d.state == "active")
        .map(|d| d.machine_name.clone())
        .collect();
    let push_on = kms_of(&state).is_some();
    channels.retain(|c| c.channel != "push" || push_on);
    let subs = if push_on {
        common::local_runs::push::subscriptions(
            &state.dynamo,
            &state.config.settings_table_name,
            &claims.team_id,
            &claims.sub,
        )
        .await
    } else {
        Vec::new()
    };
    for c in &mut channels {
        if c.channel == "push" {
            c.target = subs
                .iter()
                .map(|s| s.label.as_str())
                .filter(|l| !l.is_empty())
                .collect::<Vec<_>>()
                .join(", ");
            if c.target.is_empty() && !subs.is_empty() {
                c.target = "A browser".into();
            }
        }
        if c.channel == "desktop" {
            c.target = if names.is_empty() {
                "No machine connected".into()
            } else {
                names.join(", ")
            };
            c.off_in_macos = macs_off(&devices, &claims.sub, now_secs());
        } else if c.channel == "email" && c.target.is_empty() {
            c.target = me_member(&state, &claims)
                .await
                .map(|m| m.email)
                .unwrap_or_default();
        }
    }
    ok(runner_api::notify::NotifyHealth { channels })
}

/// `POST /api/local-runs/notifications/test`: one test notification on a
/// channel. Five an hour.
#[utoipa::path(post, path = "/api/local-runs/notifications/test", tag = "Local runs",
    request_body = runner_api::notify::TestRequest,
    responses((status = 200, body = runner_api::notify::TestAnswer), (status = 429, body = ErrorBody)))]
pub async fn notify_test(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    Json(req): Json<runner_api::notify::TestRequest>,
) -> Response {
    if let Err(r) = claims.require_role(1).map_err(role_refused) {
        return r;
    }
    if crate::middleware::rate_limit::allow_shared(
        &state,
        "local_notify_test",
        &claims.sub,
        5,
        3600,
    )
    .await
    .is_err()
    {
        return fail(
            StatusCode::TOO_MANY_REQUESTS,
            ErrorCode::RateLimited,
            "A few tests were sent already. Try again in an hour.",
        );
    }
    let machines = test_targets(&state, &claims).await;
    let r = common::local_runs::send::test(
        &send_ctx(&state),
        &claims.team_id,
        &claims.sub,
        req.channel,
        &machines,
    )
    .await;
    ok(match r {
        Ok((line, id)) => runner_api::notify::TestAnswer {
            sent: true,
            line,
            id,
        },
        Err(line) => runner_api::notify::TestAnswer {
            sent: false,
            line,
            id: String::new(),
        },
    })
}

/// The person's active machines, as a desktop test sees them.
async fn test_targets(
    state: &AppState,
    claims: &Claims,
) -> Vec<common::local_runs::send::TestTarget> {
    tables(state)
        .devices(&claims.team_id)
        .await
        .unwrap_or_default()
        .into_iter()
        .filter(|d| d.person_id == claims.sub && d.active())
        .map(|d| {
            let beat = d.beat.clone().unwrap_or_default();
            let off = beat.desktop.as_ref().is_some_and(|h| h.off_in_macos());
            let can = beat
                .can
                .iter()
                .any(|c| c == runner_api::notify::CAN_OPEN_NOTIFY_SETTINGS);
            common::local_runs::send::TestTarget {
                device_id: d.device_id.clone(),
                name: d.machine_name.clone(),
                last_seen: d.last_seen,
                runner_version: beat.runner_version,
                mac: d.os == runner_api::Os::Macos,
                off_in_macos: off,
                can_open_settings: can,
            }
        })
        .collect()
}

fn now_secs() -> i64 {
    chrono::Utc::now().timestamp()
}

/// The person's active Macs whose last heartbeat says macOS keeps
/// CoderHelm's notifications from showing.
fn macs_off(
    devices: &[common::local_runs::store::Device],
    person: &str,
    now: i64,
) -> Vec<runner_api::notify::MacOff> {
    devices
        .iter()
        .filter(|d| d.person_id == person && d.state == "active")
        .filter_map(|d| {
            let beat = d.beat.as_ref()?;
            let h = beat.desktop.as_ref().filter(|h| h.off_in_macos())?;
            Some(runner_api::notify::MacOff {
                device_id: d.device_id.clone(),
                name: d.machine_name.clone(),
                permission: h.permission.clone(),
                can_open: beat
                    .can
                    .iter()
                    .any(|c| c == runner_api::notify::CAN_OPEN_NOTIFY_SETTINGS),
                online: d.last_seen > 0
                    && now - d.last_seen <= common::local_runs::send::TEST_OFFLINE_SECS,
            })
        })
        .collect()
}

/// `POST /api/local-runs/notifications/open-settings`: asks one of the
/// person's Macs to open System Settings at CoderHelm's notifications, so
/// they can turn on Allow notifications there. Followed like a desktop
/// test. Five an hour, with the tests.
#[utoipa::path(post, path = "/api/local-runs/notifications/open-settings", tag = "Local runs",
    request_body = runner_api::notify::OpenSettingsRequest,
    responses((status = 200, body = runner_api::notify::TestAnswer), (status = 429, body = ErrorBody)))]
pub async fn notify_open_settings(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    Json(req): Json<runner_api::notify::OpenSettingsRequest>,
) -> Response {
    if let Err(r) = claims.require_role(1).map_err(role_refused) {
        return r;
    }
    if crate::middleware::rate_limit::allow_shared(
        &state,
        "local_notify_test",
        &claims.sub,
        5,
        3600,
    )
    .await
    .is_err()
    {
        return fail(
            StatusCode::TOO_MANY_REQUESTS,
            ErrorCode::RateLimited,
            "A few were sent already. Try again in an hour, or open System Settings > Notifications > CoderHelm on your Mac.",
        );
    }
    let machines = test_targets(&state, &claims).await;
    let picked = if req.device_id.is_empty() {
        let macs: Vec<_> = machines.iter().filter(|m| m.mac).collect();
        macs.iter()
            .find(|m| m.off_in_macos)
            .or(macs.first())
            .copied()
    } else {
        machines.iter().find(|m| m.device_id == req.device_id)
    };
    let r = match picked {
        None => Err("No Mac of yours is connected.".to_string()),
        Some(m) => {
            common::local_runs::send::open_settings(
                &send_ctx(&state),
                &claims.team_id,
                &claims.sub,
                m,
            )
            .await
        }
    };
    ok(match r {
        Ok((line, id)) => runner_api::notify::TestAnswer {
            sent: true,
            line,
            id,
        },
        Err(line) => runner_api::notify::TestAnswer {
            sent: false,
            line,
            id: String::new(),
        },
    })
}

/// `GET /api/local-runs/notifications/test/{id}`: what each machine did
/// with a desktop test, until each answered or a minute passed.
#[utoipa::path(get, path = "/api/local-runs/notifications/test/{id}", tag = "Local runs",
    params(("id" = String, Path, description = "The test's id, from the test's answer")),
    responses((status = 200, body = runner_api::notify::TestStatus), (status = 404, body = ErrorBody)))]
pub async fn notify_test_status(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
) -> Response {
    let machines = test_targets(&state, &claims).await;
    match common::local_runs::send::test_status(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
        &claims.sub,
        &id,
        &machines,
    )
    .await
    {
        Some(st) => ok(st),
        None => not_found("No such test. Send another one."),
    }
}

// ── Mail: the setup link, asking an admin ──────────────────────────────

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct Sent {
    pub sent: bool,
    pub to: String,
}

#[allow(clippy::too_many_arguments)]
async fn send_mail(
    state: &AppState,
    team: &str,
    kind: &str,
    to: &str,
    template: &'static str,
    params: serde_json::Value,
    subject: &str,
    text: &str,
) -> bool {
    use common::mail;
    let m = mail::Mail {
        kind: kind.into(),
        to: to.into(),
        template,
        params: params.as_object().cloned().unwrap_or_default(),
        ses: mail::SesBody::Simple {
            subject: subject.into(),
            text: text.into(),
            html: None,
            headers: vec![],
        },
    };
    let result = mail::send(&crate::routes::email_settings::sender(state), &m).await;
    crate::routes::deliveries::record_mail(state, team, kind, to, &result, None).await;
    match result {
        Ok(_) => true,
        Err(e) => {
            warn!(code = %e.code, "Local runs email not sent");
            false
        }
    }
}

/// `POST /api/local-runs/send-link`: emails the person the setup page
/// (from a phone, to open on their computer). Three an hour.
#[utoipa::path(post, path = "/api/local-runs/send-link", tag = "Local runs",
    responses((status = 200, body = Sent), (status = 429, body = ErrorBody)))]
pub async fn send_link(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
) -> Response {
    if let Err(r) = claims.require_role(1).map_err(role_refused) {
        return r;
    }
    if crate::middleware::rate_limit::allow_shared(&state, "local_send_link", &claims.sub, 3, 3600)
        .await
        .is_err()
    {
        return fail(
            StatusCode::TOO_MANY_REQUESTS,
            ErrorCode::RateLimited,
            "The link was sent a few times already. Check your inbox.",
        );
    }
    let member = match me_member(&state, &claims).await {
        Ok(m) => m,
        Err(r) => return r,
    };
    if member.email.is_empty() {
        return invalid("Your account has no email address.");
    }
    // The person's own page, with the install command (the team's settings
    // page is for admins).
    let link = Page::Machine.url();
    let sent = send_mail(
        &state,
        &claims.team_id,
        "local_runs_link",
        &member.email,
        "local_runs_link",
        json!({ "link": link }),
        "Set up CoderHelm on your computer",
        &format!("Open this on the computer you code on to run your tickets there:\n\n{link}\n"),
    )
    .await;
    ok(Sent {
        sent,
        to: member.email,
    })
}

/// `POST /api/local-runs/ask-admin`: tells the team's admins the person
/// wants runs on their machine. Once per person per day.
#[utoipa::path(post, path = "/api/local-runs/ask-admin", tag = "Local runs",
    responses((status = 200, body = Sent)))]
pub async fn ask_admin(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
) -> Response {
    if let Err(r) = claims.require_role(1).map_err(role_refused) {
        return r;
    }
    let all = match people(&state, &claims.team_id).await {
        Ok(p) => p,
        Err(e) => return unavailable("Members not read", e),
    };
    let to = admins(&all);
    let first = to.first().map(|a| a.name.clone()).unwrap_or_default();
    if to.is_empty() {
        return ok(Sent {
            sent: false,
            to: first,
        });
    }
    let day = Utc::now().format("%Y-%m-%d");
    let marked = state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", s(&claims.team_id))
        .item("sk", s(&format!("LOCAL_ASK#{}#{day}", claims.sub)))
        .item("ttl", AttributeValue::N((now() + 2 * 86_400).to_string()))
        .condition_expression("attribute_not_exists(pk)")
        .send()
        .await;
    if marked.is_err() {
        // Asked today already (or the mark failed): nothing sent twice.
        return ok(Sent {
            sent: false,
            to: first,
        });
    }
    let who = all
        .iter()
        .find(|p| p.id == claims.sub)
        .map(|p| p.name.clone())
        .unwrap_or_else(|| claims.display_name());
    let link = Page::TeamSettings.url();
    let mut any = false;
    for a in to.iter().filter(|a| !a.email.is_empty()).take(10) {
        any |= send_mail(
            &state,
            &claims.team_id,
            "local_runs_ask",
            &a.email,
            "local_runs_ask",
            json!({ "person": common::mail::templates::fit(&who, 80), "link": link }),
            "A teammate asks to run tickets on their machine",
            &format!("{who} asks to run their CoderHelm tickets on their own machine. Turn it on for the team here:\n\n{link}\n"),
        )
        .await;
    }
    ok(Sent {
        sent: any,
        to: first,
    })
}

// ── The notification hook ──────────────────────────────────────────────

/// The sender's context on the gateway: the same sender as the worker's
/// (`common::local_runs::send`), with this service's clients.
pub fn send_ctx(state: &AppState) -> common::local_runs::send::Ctx<'_> {
    common::local_runs::send::Ctx {
        dynamo: &state.dynamo,
        table: &state.config.settings_table_name,
        users_table: &state.config.users_table_name,
        runs_table: &state.config.runs_table_name,
        mail: crate::routes::email_settings::sender(state),
        sqs: &state.sqs,
        queue_url: &state.config.ticket_queue_url,
        jwt_secret: &state.secrets.jwt_secret,
        app_url: common::public_urls::app_url_from_env(),
        retry_ms: 500,
        kms: kms_of(state),
    }
}

/// Tell the person about a local-run moment, once per state change
/// (`round`, `version`: the round and its epoch), on the channels their
/// choices say now.
#[allow(clippy::too_many_arguments)]
pub async fn notify(
    state: &AppState,
    team: &str,
    person: &str,
    moment: Moment,
    kind: &str,
    ticket_key: &str,
    run_id: &str,
    round: u32,
    version: u64,
) -> common::local_runs::send::Told {
    common::local_runs::send::tell(
        &send_ctx(state),
        &common::local_runs::send::Tell {
            team,
            person,
            moment,
            kind,
            ticket_key,
            run_id,
            round,
            version,
        },
    )
    .await
}

// ── The inbox (the bell) ───────────────────────────────────────────────

/// The team runs tickets on people's machines.
/// A failed read is an error, never "local runs are off".
async fn local_on(state: &AppState, team: &str) -> Result<bool, String> {
    super::team_policy(state, team)
        .await
        .map(|p| p.local_runs.on())
        .map_err(|e| e.to_string())
}

/// The person uses CoderHelm now, in the dashboard or by a command they
/// typed: what waits to be emailed to them isn't needed
/// (`common::local_runs::seen`).
pub(super) async fn by_hand(state: &AppState, team: &str, person: &str) {
    let table = &state.config.settings_table_name;
    let kept = common::local_runs::seen::mark_active(&state.dynamo, table, team, person).await;
    if let Err(e) = kept {
        warn!(error = %e, "When a person last used CoderHelm wasn't kept");
    }
}

#[derive(Debug, Default, Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct Here {
    /// The person is using the dashboard, not only leaving it open.
    #[serde(default)]
    pub active: bool,
}

/// `GET /api/local-runs/inbox`: every moment CoderHelm told the signed-in
/// person about, newest first, and how many are unread.
#[utoipa::path(get, path = "/api/local-runs/inbox", tag = "Local runs", params(Here),
    responses((status = 200, body = runner_api::notify::Inbox)))]
pub async fn inbox(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    Query(here): Query<Here>,
) -> Response {
    if here.active && claims.api_key.is_none() {
        by_hand(&state, &claims.team_id, &claims.sub).await;
    }
    let on = match local_on(&state, &claims.team_id).await {
        Ok(on) => on,
        Err(e) => return unavailable("Team policy not read for the inbox", e),
    };
    match common::local_runs::inbox::read(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
        &claims.sub,
        on,
    )
    .await
    {
        Ok(mut i) => {
            // The menu's "Your Mac" status, on every page the bell is on.
            if let Ok(ms) = machines_of(&state, &claims.team_id, Some(&claims.sub)).await {
                i.verdict = best_verdict(&ms);
            }
            ok(i)
        }
        Err(e) => unavailable("Inbox not read", e),
    }
}

/// `POST /api/local-runs/inbox/read`: marks the person's own lines read
/// (none named: all of them). Answers the inbox after.
#[utoipa::path(post, path = "/api/local-runs/inbox/read", tag = "Local runs",
    request_body = runner_api::notify::InboxRead,
    responses((status = 200, body = runner_api::notify::Inbox), (status = 400, body = ErrorBody)))]
pub async fn inbox_read(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<runner_api::notify::InboxRead>,
) -> Response {
    if body.ids.len() > runner_api::notify::INBOX_SHOWN {
        return invalid("Mark at most 50 lines at a time, or none for all.");
    }
    let on = match local_on(&state, &claims.team_id).await {
        Ok(on) => on,
        Err(e) => return unavailable("Team policy not read for the inbox", e),
    };
    match common::local_runs::inbox::mark_read(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
        &claims.sub,
        &body.ids,
        on,
    )
    .await
    {
        Ok(i) => ok(i),
        Err(e) => unavailable("Inbox not marked read", e),
    }
}

// ── Web Push ───────────────────────────────────────────────────────────

/// The deployment's secrets key, which seals the team's push key.
pub fn kms_of(state: &AppState) -> Option<common::mcp_credentials::Kms<'_>> {
    (!state.config.secrets_key_id.is_empty()).then_some(common::mcp_credentials::Kms {
        client: &state.kms,
        key_id: &state.config.secrets_key_id,
    })
}

/// `GET /api/local-runs/push/key`: whether this install sends Web Push,
/// and the team's public key a browser subscribes with.
#[utoipa::path(get, path = "/api/local-runs/push/key", tag = "Local runs",
    responses((status = 200, body = runner_api::notify::PushKey)))]
pub async fn push_key(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
) -> Response {
    let kms = kms_of(&state);
    let cipher = kms
        .as_ref()
        .map(|k| k as &dyn common::mcp_credentials::Cipher);
    match common::local_runs::push::vapid(
        &state.dynamo,
        &state.config.settings_table_name,
        cipher,
        &claims.team_id,
    )
    .await
    {
        Ok(Some(v)) => ok(runner_api::notify::PushKey {
            available: true,
            public_key: v.public,
        }),
        Ok(None) => ok(runner_api::notify::PushKey {
            available: false,
            public_key: String::new(),
        }),
        Err(e) => {
            warn!(error = %e, "Push key not read");
            ok(runner_api::notify::PushKey {
                available: false,
                public_key: String::new(),
            })
        }
    }
}

/// `POST /api/local-runs/push/subscriptions`: keeps this browser's
/// subscription for the signed-in person.
#[utoipa::path(post, path = "/api/local-runs/push/subscriptions", tag = "Local runs",
    request_body = runner_api::notify::PushSubscription,
    responses((status = 200, body = runner_api::notify::PushSubscribed), (status = 400, body = ErrorBody)))]
pub async fn push_subscribe(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    Json(mut sub): Json<runner_api::notify::PushSubscription>,
) -> Response {
    if let Err(r) = claims.require_role(1).map_err(role_refused) {
        return r;
    }
    if kms_of(&state).is_none() {
        return invalid("This install doesn't send notifications to phones.");
    }
    sub.label = common::truncate_str(sub.label.trim(), 40).to_string();
    if let Some(why) = common::local_runs::push::invalid(&sub) {
        return invalid(why);
    }
    let table = &state.config.settings_table_name;
    if common::local_runs::push::subscriptions(&state.dynamo, table, &claims.team_id, &claims.sub)
        .await
        .len()
        >= 10
    {
        return invalid("You have 10 devices with notifications on. Turn one off first.");
    }
    match common::local_runs::push::keep(&state.dynamo, table, &claims.team_id, &claims.sub, &sub)
        .await
    {
        Ok(()) => ok(runner_api::notify::PushSubscribed {
            id: common::local_runs::push::id_of(&sub),
        }),
        Err(e) => unavailable("Push subscription not kept", e),
    }
}

/// `DELETE /api/local-runs/push/subscriptions/{id}`: one of the person's
/// own devices stops getting notifications.
#[utoipa::path(delete, path = "/api/local-runs/push/subscriptions/{id}", tag = "Local runs",
    params(("id" = String, Path)),
    responses((status = 200, body = runner_api::notify::PushSubscribed)))]
pub async fn push_forget(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
) -> Response {
    if let Err(r) = claims.require_role(1).map_err(role_refused) {
        return r;
    }
    common::local_runs::push::forget(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
        &claims.sub,
        &id,
    )
    .await;
    ok(runner_api::notify::PushSubscribed { id })
}

#[cfg(test)]
mod unit {
    use super::*;

    /// A round that began before a change of its tasks' numbers may have
    /// reported one its plan doesn't have.
    #[tokio::test]
    async fn a_task_the_plan_doesnt_have_isnt_counted() {
        use super::super::tests::{setup, TEAM};
        let (_f, state) = setup().await;
        let t = tables(&state);
        let brief: runner_api::run::Brief = serde_json::from_value(json!({
            "run_id": "RUN1", "round": 1, "kind": "initial", "ticket_key": "SHOP-1",
            "ticket_title": "Show the total", "ticket_body": "", "repo": "larkspur/checkout",
            "base_branch": "main", "base_sha": "a".repeat(40), "plan_summary": "",
            "plan": [{"id": "t1", "title": "One"}, {"id": "t2", "title": "Two"}],
            "answers": [], "team_rules": [], "scope": [],
            "limits": {"max_turns": 5, "wall_minutes": 5, "stall_minutes": 5,
                "model": "", "commands": []},
            "brain": {}
        }))
        .unwrap();
        let key = common::local_runs::store::Tables::blob_key(TEAM, "RUN1", 1, "brief");
        t.put_blob(&key, &brief).await.unwrap();
        for (seq, id) in (1u64..).zip(["t1", "t2", "t3"]) {
            let e = serde_json::from_value(json!({"seq": seq, "at": "2026-12-18T14:10:00Z",
                "kind": "plan_task", "task_id": id, "status": "done"}))
            .unwrap();
            t.put_event(TEAM, "RUN1", 1, &e).await.unwrap();
        }
        let (done, of, _) = progress_of(&state, TEAM, "RUN1", 1).await;
        assert_eq!((done, of), (2, 2));
    }

    #[test]
    fn a_check_the_runner_couldnt_make_is_a_note_not_not_ready() {
        use runner_api::unchecked::{Check, Unchecked};
        let d = Device {
            device_id: "dev_maple".into(),
            state: "active".into(),
            last_seen: 1_000,
            beat: Some(runner_api::poll::PollRequest {
                unchecked: vec![Unchecked::new(
                    Check::DiskEncryption,
                    "",
                    "fdesetup didn't answer within 10 seconds",
                )],
                ..Default::default()
            }),
            ..Default::default()
        };
        let m = machine_view(&d, true, &[], 1_010, 15);
        assert_eq!(m.state, "ready");
        let n = m.notes.last().unwrap();
        assert_eq!(n.kind, runner_api::machines::MachineNoteKind::Unchecked);
        assert!(n.warn);
        assert_eq!(
            n.line,
            "CoderHelm couldn't check disk encryption: fdesetup didn't answer within 10 seconds."
        );
        assert!(!n.fix.is_empty());
    }

    #[test]
    fn ratings_score_the_local_coder_and_self_ratings_at_half() {
        use common::rewards::event::RewardKind;
        let e = rating_event(
            "TEAM#larkspur",
            "RUN1",
            "USER#sam",
            true,
            false,
            "2026-12-14T12:00:00Z",
        );
        assert_eq!(
            (e.kind, e.agent.as_str()),
            (Some(RewardKind::RatingUp), "coder@local")
        );
        assert_eq!(
            common::rewards::score::shape(RewardKind::RatingUp, e.value),
            1.0
        );
        let own = rating_event(
            "TEAM#larkspur",
            "RUN1",
            "USER#priya",
            false,
            true,
            "2026-12-14T12:00:00Z",
        );
        assert_eq!(own.kind, Some(RewardKind::RatingDown));
        assert_eq!(
            common::rewards::score::shape(RewardKind::RatingDown, own.value),
            0.5
        );
        assert!(own.notes.iter().any(|n| n == "self_rated"));
        assert_ne!(e.dedup, own.dedup, "one per person per run");
        let bad = RatingBody {
            good: false,
            reasons: vec!["because".into()],
        };
        assert!(rating_invalid(&bad).is_some());
        let many = RatingBody {
            good: false,
            reasons: vec!["missed_part".into(); 6],
        };
        assert!(rating_invalid(&many).is_some());
        let ok = RatingBody {
            good: false,
            reasons: vec!["missed_part".into(), "broke_something".into()],
        };
        assert!(rating_invalid(&ok).is_none());
    }

    #[test]
    fn install_command_by_deployment() {
        assert_eq!(
            install_command_for(
                false,
                "https://api.example.org",
                Some("https://www.example.org/")
            ),
            "curl -fsSL https://www.example.org/install | sh"
        );
        assert_eq!(
            install_command_for(false, "https://api.example.org", None),
            "curl -fsSL https://api.example.org/api/runner/install.sh | sh -s -- --server https://api.example.org"
        );
        assert_eq!(
            install_command_for(true, "https://coderhelm.larkspur.example/", Some("https://www.example.org")),
            "curl -fsSL https://coderhelm.larkspur.example/api/runner/install.sh | sh -s -- --server https://coderhelm.larkspur.example"
        );
    }

    fn o(executor: Executor, merged: bool, first: bool) -> Observed {
        Observed {
            executor,
            merged,
            first_try: first,
            minutes_to_pr: Some(30),
            tokens: 1000,
            ended: true,
            machine: "MacBook".into(),
            ..Default::default()
        }
    }

    #[test]
    fn pools_compare_merges_and_hide_local_tokens() {
        let cloud: Vec<Observed> = (0..10).map(|i| o(Executor::Cloud, i < 5, i < 3)).collect();
        let local: Vec<Observed> = (0..10).map(|i| o(Executor::Local, i < 8, i < 6)).collect();
        let mut c = pool(&cloud.iter().collect::<Vec<_>>(), true);
        let mut l = pool(&local.iter().collect::<Vec<_>>(), false);
        assert_eq!(c.tokens_per_merge, Some(2000));
        assert_eq!(l.tokens_per_merge, None);
        assert_eq!(l.machines, Some(1));
        let f = compare(&mut c, &mut l);
        assert_eq!(
            (l.status, c.status),
            (PoolStatus::Ahead, PoolStatus::Behind)
        );
        assert_eq!(f.len(), 1);
        let mut few = pool(&local[..2].iter().collect::<Vec<_>>(), false);
        compare(&mut c, &mut few);
        assert_eq!(few.status, PoolStatus::Trying);
    }

    #[test]
    fn held_files_dropped_leave_the_rest() {
        use runner_api::upload::FileChange;
        let f = |p: &str| FileChange {
            path: p.into(),
            mode: runner_api::upload::MODE_FILE.into(),
            content_b64: Some("eA==".into()),
        };
        let a = Accepted {
            commits: vec![
                common::local_runs::store::AcceptedCommit {
                    message: "one".into(),
                    files: vec![f("src/a.ts"), f("README.md")],
                },
                common::local_runs::store::AcceptedCommit {
                    message: "two".into(),
                    files: vec![f("README.md")],
                },
            ],
            ..Default::default()
        };
        let drop = BTreeSet::from(["README.md".to_string()]);
        let kept = drop_held(&a, &drop).unwrap();
        assert_eq!(kept.commits.len(), 1);
        assert_eq!(kept.commits[0].files.len(), 1);
        let all = BTreeSet::from(["README.md".to_string(), "src/a.ts".to_string()]);
        assert!(drop_held(&a, &all).is_none());
    }
}

#[cfg(test)]
mod round_tests {
    use super::*;

    /// Learning counts the rounds that fixed something, on a machine or in
    /// the cloud: never the plan, the first code or its going on.
    #[test]
    fn learning_counts_fix_rounds_only() {
        use common::local_runs::rounds::{began, moved, FIELD};
        use runner_api::run::RoundKind;
        let mut i = Item::new();
        let take = |i: &mut Item, (_, v): (&str, AttributeValue)| {
            i.insert(FIELD.into(), v);
            RunRecord::from_item(i)
        };
        let rec = take(
            &mut i,
            began(&RunRecord::default(), 0, RoundKind::Plan, false, 1),
        );
        let rec = take(&mut i, began(&rec, 1, RoundKind::Initial, false, 2));
        let why = runner_api::machines::RouteReason::HandedBack;
        let rec = take(&mut i, moved(&rec, 1, RoundKind::Initial, why, 3).unwrap());
        assert_eq!(observe(&i).fix_rounds, 0);
        let rec = take(&mut i, began(&rec, 2, RoundKind::ReviewFix, false, 4));
        let rec = take(&mut i, began(&rec, 3, RoundKind::CiFix, false, 5));
        // The machine checks that one again: the same fix.
        take(&mut i, began(&rec, 4, RoundKind::CiFix, true, 6));
        assert_eq!(observe(&i).fix_rounds, 2);
    }
}
