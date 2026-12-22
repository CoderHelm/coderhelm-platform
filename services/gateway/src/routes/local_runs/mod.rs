//! Local runs: the runner API (`/api/runner/*`, a machine's own token) and
//! the dashboard's routes (`/api/local-runs/*`, `/api/runs/:id/local*`, a
//! signed-in session). The rules live in `common::local_runs`; the wire
//! types in the `runner-api` crate. A team's policy allows them by default;
//! each person opts in by installing the runner and turning it on.
//!
//! The dashboard's contract is its own OpenAPI document,
//! `docs/api/local-runs.openapi.json` ([`openapi`]).

pub mod asks;
#[cfg(test)]
mod asks_tests;
pub mod brain;
#[cfg(test)]
mod brain_tests;
#[cfg(test)]
mod choices_tests;
pub mod dash;
pub mod dash_brain;
pub mod data;
#[cfg(test)]
mod data_tests;
#[cfg(test)]
mod e2e;
pub mod evidence;
#[cfg(test)]
mod evidence_tests;
pub mod follow;
pub mod handed;
#[cfg(test)]
mod handed_tests;
#[cfg(test)]
mod jira_rows_tests;
pub mod mcp;
pub mod move_run;
#[cfg(test)]
mod move_run_tests;
#[cfg(test)]
mod notify_e2e;
#[cfg(test)]
pub mod openapi;
pub mod ops;
pub mod placement;
pub mod plan_on;
pub mod review_rules;
#[cfg(test)]
mod run_on_tests;
pub mod runner;
pub mod session;
#[cfg(test)]
mod session_tests;
pub mod steer;
#[cfg(test)]
mod steer_tests;
#[cfg(test)]
mod team_work_tests;
#[cfg(test)]
mod tests;
pub mod token;
#[cfg(test)]
mod voyage_context_tests;

use std::sync::Arc;

use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use common::agent_policy::model::TeamPolicy;
use common::agent_policy::store::PolicyStore;
use common::local_runs::store::Tables;
use runner_api::{ErrorBody, ErrorCode};

use crate::models::Claims;
use crate::AppState;

/// The routes, for the OpenAPI test: `(method, path, handler)`, paths
/// under `/api`.
#[cfg_attr(not(test), allow(dead_code))]
pub const ROUTES: &[(&str, &str, &str)] = &[
    ("POST", "/runner/enrol/start", "runner::enrol_start"),
    ("POST", "/runner/enrol/token", "runner::enrol_token"),
    ("POST", "/runner/token/refresh", "runner::refresh"),
    ("POST", "/runner/poll", "runner::poll"),
    ("POST", "/runner/runs/:run_id/claim", "runner::claim"),
    ("POST", "/runner/runs/:run_id/events", "runner::events"),
    ("POST", "/runner/runs/:run_id/upload", "runner::upload"),
    (
        "POST",
        "/runner/runs/:run_id/evidence",
        "evidence::evidence",
    ),
    ("POST", "/runner/runs/:run_id/finish", "runner::finish"),
    ("POST", "/runner/runs/:run_id/plan", "plan_on::plan"),
    (
        "POST",
        "/runner/runs/:run_id/takeover",
        "handed::runner_takeover",
    ),
    ("POST", "/runner/runs/:run_id/move", "move_run::runner_move"),
    ("POST", "/runner/runs/:run_id/handed", "handed::handed"),
    ("GET", "/runner/team-runs", "steer::team_runs"),
    ("POST", "/runner/runs/:run_id/say", "steer::say"),
    ("POST", "/runner/runs/:run_id/cancel", "steer::cancel"),
    ("POST", "/runner/runs/:run_id/retry", "steer::retry"),
    ("POST", "/runner/start", "steer::start"),
    (
        "GET",
        "/runner/runs/:run_id/conversation",
        "steer::conversation",
    ),
    ("POST", "/runner/runs/:run_id/steer", "steer::taken"),
    ("POST", "/runner/signout", "runner::signout"),
    ("POST", "/runner/report", "runner::report"),
    ("POST", "/runner/runs/:run_id/asks", "asks::ask"),
    (
        "POST",
        "/runner/runs/:run_id/asks/:ask_id",
        "asks::ask_status",
    ),
    (
        "POST",
        "/runner/runs/:run_id/asks/:ask_id/answer",
        "asks::machine_answer",
    ),
    ("POST", "/runner/asks", "asks::machine_asks"),
    ("POST", "/runner/project", "runner::save_project"),
    ("POST", "/runner/settings", "runner::settings"),
    ("GET", "/local-runs/me", "dash::me"),
    ("PUT", "/local-runs/me/settings", "dash::save_settings"),
    ("GET", "/local-runs/enrol/:request_id", "dash::consent"),
    (
        "POST",
        "/local-runs/enrol/:request_id",
        "dash::answer_consent",
    ),
    ("GET", "/local-runs/machines", "dash::machines"),
    (
        "POST",
        "/local-runs/machines/:device_id/pause",
        "dash::pause_machine",
    ),
    (
        "DELETE",
        "/local-runs/machines/:device_id",
        "dash::remove_machine",
    ),
    ("GET", "/local-runs/policy", "dash::policy"),
    ("PUT", "/local-runs/policy", "dash::save_policy"),
    ("GET", "/local-runs/work-routes", "dash::work_routes_get"),
    ("PUT", "/local-runs/work-routes", "dash::work_routes_save"),
    ("GET", "/local-runs/run-on", "dash::run_on"),
    ("POST", "/local-runs/kill", "dash::kill"),
    ("GET", "/runs/:run_id/local", "dash::run_local"),
    ("POST", "/runs/:run_id/local/where", "dash::run_where"),
    (
        "POST",
        "/runs/:run_id/local/plan-on",
        "plan_on::run_plan_on",
    ),
    (
        "POST",
        "/runs/:run_id/local/follow-up",
        "follow::run_follow_up",
    ),
    ("POST", "/runs/:run_id/local/held", "dash::run_held"),
    ("GET", "/runs/:run_id/local/asks", "asks::run_asks"),
    (
        "POST",
        "/runs/:run_id/local/asks/:ask_id",
        "asks::run_answer",
    ),
    ("GET", "/local-runs/asks", "asks::my_asks"),
    ("POST", "/runs/:run_id/local/start", "dash::run_start"),
    ("POST", "/runs/:run_id/local/rating", "dash::run_rating"),
    (
        "POST",
        "/runs/:run_id/local/session-evidence",
        "session::send_evidence",
    ),
    ("POST", "/runs/:run_id/local/takeover", "session::takeover"),
    ("POST", "/runs/:run_id/local/giveback", "handed::give_back"),
    ("GET", "/pulls/review-brief", "session::review_brief"),
    ("GET", "/pulls/ci-repro", "session::ci_repro"),
    ("POST", "/pulls/review-notes", "session::review_note"),
    ("GET", "/local-runs/foryou", "dash::foryou"),
    ("GET", "/local-runs/learning", "dash::learning"),
    ("GET", "/local-runs/notifications", "dash::notifications"),
    (
        "PUT",
        "/local-runs/notifications",
        "dash::save_notifications",
    ),
    (
        "GET",
        "/local-runs/notifications/health",
        "dash::notify_health",
    ),
    (
        "POST",
        "/local-runs/notifications/test",
        "dash::notify_test",
    ),
    (
        "GET",
        "/local-runs/notifications/test/:id",
        "dash::notify_test_status",
    ),
    (
        "POST",
        "/local-runs/notifications/open-settings",
        "dash::notify_open_settings",
    ),
    ("GET", "/local-runs/inbox", "dash::inbox"),
    ("POST", "/local-runs/inbox/read", "dash::inbox_read"),
    ("GET", "/local-runs/push/key", "dash::push_key"),
    (
        "POST",
        "/local-runs/push/subscriptions",
        "dash::push_subscribe",
    ),
    (
        "DELETE",
        "/local-runs/push/subscriptions/:id",
        "dash::push_forget",
    ),
    ("POST", "/local-runs/send-link", "dash::send_link"),
    ("POST", "/local-runs/ask-admin", "dash::ask_admin"),
];

/// The tables and bucket.
pub fn tables(state: &AppState) -> Tables {
    Tables {
        dynamo: state.dynamo.clone(),
        s3: state.s3.clone(),
        settings: state.config.settings_table_name.clone(),
        users: state.config.users_table_name.clone(),
        runs: state.config.runs_table_name.clone(),
        events: state.config.events_table_name.clone(),
        bucket: state.config.bucket_name.clone(),
    }
}

pub fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

pub fn rfc(secs: i64) -> String {
    chrono::DateTime::from_timestamp(secs, 0)
        .unwrap_or_default()
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// `{code, message}` with a status.
pub fn fail(status: StatusCode, code: ErrorCode, message: &str) -> Response {
    (status, Json(ErrorBody::new(code, message))).into_response()
}

pub fn unavailable(context: &str, e: impl std::fmt::Display) -> Response {
    tracing::error!(error = %e, "{context}");
    fail(
        StatusCode::SERVICE_UNAVAILABLE,
        ErrorCode::Unavailable,
        "CoderHelm couldn't do that just now. Try again.",
    )
}

pub fn ok<T: serde::Serialize>(v: T) -> Response {
    Json(v).into_response()
}

/// The team's agent policy (with its `local_runs` block).
pub async fn team_policy(state: &AppState, team: &str) -> Result<TeamPolicy, String> {
    common::agent_policy::store::DynamoStore::new(
        state.dynamo.clone(),
        state.config.settings_table_name.clone(),
    )
    .load(team)
    .await
}

/// Where the team stands: its policy and kill switch.
pub struct Team {
    pub policy: TeamPolicy,
}

impl Team {
    pub fn on(&self) -> bool {
        self.policy.local_runs.on()
    }
    pub fn paused(&self) -> bool {
        let now = chrono::Utc::now().to_rfc3339();
        self.policy
            .local_runs_pause
            .as_ref()
            .is_some_and(|p| p.active(&now))
    }
    pub fn state(&self) -> runner_api::poll::TeamState {
        let p = &self.policy.local_runs;
        runner_api::poll::TeamState {
            local_runs_on: self.on(),
            paused: self.paused(),
            keep_sessions: p.keep_sessions,
            keep_clones: p.keep_clones,
            require_disk_encryption: p.require_disk_encryption,
            min_claude_version: p.min_claude_version.clone(),
            min_runner_version: p.min_runner_version.clone(),
            allowed_auth: p.allowed_auth.clone(),
            own_setup: p.own_setup.clone(),
            own_mcp: p.own_mcp.clone(),
        }
    }
}

pub async fn team(state: &AppState, team_id: &str) -> Result<Team, String> {
    Ok(Team {
        policy: team_policy(state, team_id).await?,
    })
}

/// A member as their record says now; `None` when they are not an active
/// member of the team.
pub async fn member(state: &AppState, team: &str, user: &str) -> Result<Option<Claims>, String> {
    crate::mcp_server::member_claims(state, team, user, "", 0).await
}

/// A member with the session checks of the consent that connected the
/// machine (`since`, their Okta or Microsoft link): sessions ended since,
/// an SSO cut-off or an unlinked identity fail as a session would.
pub async fn live_member(
    state: &AppState,
    team: &str,
    user: &str,
    session: &common::local_runs::store::ConsentSession,
) -> Result<Option<Claims>, Response> {
    let mut m = match member(state, team, user).await {
        Ok(Some(m)) => m,
        Ok(None) => return Ok(None),
        Err(e) => return Err(unavailable("Member record not read", e)),
    };
    m.iat = session.since;
    m.via_okta = session.via_okta;
    m.okta_sub = session.okta_sub.clone();
    m.entra = session.entra.clone();
    if crate::routes::sign_in::check_member_session(state, &m)
        .await
        .is_err()
    {
        return Ok(None);
    }
    Ok(Some(m))
}

/// The person's display name, as the dashboard shows it.
pub fn display_name(c: &Claims) -> String {
    c.display_name()
}

/// What the person's GitHub access lets them do in `repo` now, through the
/// App: `admin`, `maintain`, `write`, `triage`, `read` or `none`.
pub async fn github_permission(
    state: &AppState,
    installation_id: u64,
    repo: &str,
    login: &str,
) -> Result<String, String> {
    if login.trim().is_empty() {
        return Ok("none".into());
    }
    let token = installation_token(state, installation_id).await?;
    let url = format!(
        "{}/repos/{repo}/collaborators/{}/permission",
        github_api(),
        urlencoding::encode(login)
    );
    let r = state
        .http
        .get(url)
        .bearer_auth(token)
        .header("Accept", "application/vnd.github+json")
        .header("User-Agent", "Coderhelm-bot")
        .send()
        .await
        .map_err(|e| e.without_url().to_string())?;
    if r.status().as_u16() == 404 {
        return Ok("none".into());
    }
    if !r.status().is_success() {
        return Err(format!("GitHub answered {}", r.status()));
    }
    let v: serde_json::Value = r.json().await.map_err(|e| e.without_url().to_string())?;
    Ok(v["role_name"]
        .as_str()
        .or(v["permission"].as_str())
        .unwrap_or("none")
        .to_string())
}

/// The App's installation token (a test's fixed one, with a stand-in
/// GitHub).
pub async fn installation_token(state: &AppState, installation_id: u64) -> Result<String, String> {
    if let Ok(fixed) = std::env::var("CODERHELM_TEST_INSTALLATION_TOKEN") {
        if cfg!(test) || std::env::var("CODERHELM_LOCAL_TEST").is_ok() {
            return Ok(fixed);
        }
    }
    crate::auth::github_app::get_installation_token(state, installation_id)
        .await
        .map_err(|e| e.to_string())
}

/// GitHub's API root (a test points it at a stand-in).
pub fn github_api() -> String {
    std::env::var("CODERHELM_GITHUB_API").unwrap_or_else(|_| "https://api.github.com".into())
}

/// At least read.
pub fn can_read(permission: &str) -> bool {
    matches!(
        permission,
        "admin" | "maintain" | "write" | "triage" | "read"
    )
}

/// The bearer token of a request.
pub fn bearer(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::trim)
        .filter(|t| !t.is_empty())
}

/// Send a message to the worker's queue.
pub async fn to_worker(
    state: &AppState,
    msg: &common::messages::WorkerMessage,
) -> Result<(), String> {
    let body = serde_json::to_string(msg).map_err(|e| e.to_string())?;
    state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(body)
        .send()
        .await
        .map(|_| ())
        .map_err(|e| format!("{}", aws_sdk_sqs::error::DisplayErrorContext(&e)))
}

/// Ask the worker to move a run to the cloud.
pub async fn send_to_cloud(
    state: &AppState,
    team: &str,
    run: &str,
    round: u32,
    reason: &str,
) -> Result<(), String> {
    to_worker(
        state,
        &common::messages::WorkerMessage::LocalTick(common::local_runs::TickMessage {
            team_id: team.to_string(),
            run_id: run.to_string(),
            round,
            tick: common::local_runs::Tick::ToCloud {
                reason: reason.to_string(),
            },
        }),
    )
    .await
}

/// A give's one-off choice of where its ticket runs, kept until its Jira
/// event starts the run (15 minutes, as the give's own window).
pub const GIVE_ROUTE_PREFIX: &str = "LOCAL_GIVE#";

pub async fn remember_give_route(
    state: &AppState,
    team: &str,
    ticket: &str,
    owner: &str,
    route: &str,
    plan_on: Option<&str>,
) {
    use aws_sdk_dynamodb::types::AttributeValue as A;
    let r = state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", A::S(team.to_string()))
        .item("sk", A::S(format!("{GIVE_ROUTE_PREFIX}{ticket}")))
        .item("owner", A::S(owner.to_string()))
        .item("route", A::S(route.to_string()))
        .item(
            "plan_on",
            A::S(
                plan_on
                    .and_then(runner_api::plan_here::PlanOn::parse)
                    .map(|p| p.as_str().to_string())
                    .unwrap_or_default(),
            ),
        )
        .item(
            "ttl",
            A::N((now() + common::foryou::GIVE_WINDOW_SECS).to_string()),
        )
        .send()
        .await;
    if let Err(e) = r {
        tracing::warn!(error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "Give route not kept");
    }
}

/// The give's choice for `ticket`, taken once: `(owner, route, plan_on)`.
pub async fn take_give_route(
    state: &AppState,
    team: &str,
    ticket: &str,
) -> Option<(String, String, String)> {
    use aws_sdk_dynamodb::types::AttributeValue as A;
    let r = state
        .dynamo
        .delete_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", A::S(team.to_string()))
        .key("sk", A::S(format!("{GIVE_ROUTE_PREFIX}{ticket}")))
        .return_values(aws_sdk_dynamodb::types::ReturnValue::AllOld)
        .send()
        .await
        .ok()?;
    let i = r.attributes()?;
    let g = |k: &str| {
        i.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let ttl: i64 = i
        .get("ttl")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse().ok())
        .unwrap_or(0);
    (ttl >= now()).then(|| (g("owner"), g("route"), g("plan_on")))
}

/// The ticket's assignee (the member, or why their Jira link doesn't
/// settle it), the give's one-off route (a `local` choice only when the
/// giver is the assignee) and its one-off choice of where the plan is
/// written (`plan_on_for`).
pub async fn ticket_route(
    state: &AppState,
    team: &str,
    ticket: &str,
    assignee_account: &str,
) -> (
    common::foryou::AssigneeStanding,
    Option<String>,
    Option<String>,
) {
    let standing = crate::identity::assignee_of_jira_account(state, team, assignee_account).await;
    let Some((owner, route, plan_on)) = take_give_route(state, team, ticket).await else {
        return (standing, None, None);
    };
    let over = route_override_for(&owner, &route, standing.member());
    let plan = plan_on_for(&owner, &plan_on, standing.member());
    (standing, over, plan)
}

/// A give's plan choice as the run takes it: `cloud` from anyone, `mac`
/// only from the assignee (nothing runs on a person's machine unasked).
pub fn plan_on_for(owner: &str, plan_on: &str, assignee: Option<&str>) -> Option<String> {
    use runner_api::plan_here::PlanOn;
    match PlanOn::parse(plan_on)? {
        PlanOn::Cloud => Some("cloud".into()),
        PlanOn::Mac if assignee == Some(owner) => Some("mac".into()),
        PlanOn::Mac => None,
    }
}

/// The member a GitHub issue is assigned to: the first of its assignees
/// (CoderHelm itself aside) whose login a member linked.
pub fn member_of_logins(people: &[dash::Person], logins: &[&str]) -> Option<String> {
    logins
        .iter()
        .filter(|l| !common::local_runs::route::coderhelm_assignee(l))
        .find_map(|l| {
            people
                .iter()
                .find(|p| !p.github_login.is_empty() && p.github_login.eq_ignore_ascii_case(l))
                .map(|p| p.id.clone())
        })
}

/// The member a GitHub issue is assigned to, read now.
pub async fn member_of_github_issue(
    state: &AppState,
    team: &str,
    issue: &serde_json::Value,
) -> Option<String> {
    let logins: Vec<&str> = issue["assignees"]
        .as_array()
        .map(|a| a.iter().filter_map(|x| x["login"].as_str()).collect())
        .unwrap_or_default();
    if logins.is_empty() {
        return None;
    }
    let people = dash::people(state, team).await.ok()?;
    member_of_logins(&people, &logins)
}

/// `where` on a manual start (Give, Start, Retry): `machine:<device id>`
/// becomes the run's one-off route to that machine, checked now
/// (`team_route::one_off`); anything else is as it was.
pub async fn where_for(
    state: &AppState,
    claims: &crate::models::Claims,
    run_where: &str,
    kind: runner_api::team_work::WorkKind,
) -> Result<String, String> {
    let Some(device) = run_where.strip_prefix("machine:") else {
        return Ok(run_where.to_string());
    };
    let machines = dash::team_machines(state, &claims.team_id)
        .await
        .map_err(|_| "The team's machines weren't read. Try again.".to_string())?;
    let name = dash::caller_name(state, claims).await;
    common::local_runs::team_route::one_off(
        &machines,
        device.trim(),
        kind,
        &claims.sub,
        &name,
        dash::is_admin(claims),
    )
}

/// What `where` on an action asks for, before any check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WhereAsked<'a> {
    /// Left out (or the team's default picked): the team's row decides.
    Default,
    Cloud,
    /// `machine:<device id>`.
    Machine(&'a str),
}

/// `where` as an action that starts work sends it: absent, `default`
/// (the team's row), `cloud`, or `machine:<device id>`.
pub fn where_asked(run_where: Option<&str>) -> Result<WhereAsked<'_>, String> {
    match run_where.map(str::trim) {
        None | Some("") | Some("default") | Some("assignee") => Ok(WhereAsked::Default),
        Some("cloud") => Ok(WhereAsked::Cloud),
        Some(w) => match w.strip_prefix("machine:").map(str::trim) {
            Some(d) if !d.is_empty() => Ok(WhereAsked::Machine(d)),
            _ => Err("Where is cloud, or machine:<machine id>.".into()),
        },
    }
}

/// A place a person chose for one run: the run message's
/// `route_override`, and its words ("Sam's Mac Studio").
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Chosen {
    pub route: String,
    pub label: String,
}

impl Chosen {
    /// " on Sam's Mac Studio", for the item's history and the reply.
    pub fn on(c: Option<&Chosen>) -> String {
        c.map(|c| format!(" on {}", c.label)).unwrap_or_default()
    }
}

/// The route an action's `where` gives its run: `None` for the team's
/// row, the cloud, or a one-off route to one machine, checked now: only an
/// admin or the machine's owner, and only where its owner allows `kind`
/// (`team_route::one_off`).
pub async fn route_of_where(
    state: &AppState,
    claims: &crate::models::Claims,
    run_where: Option<&str>,
    kind: runner_api::team_work::WorkKind,
) -> Result<Option<Chosen>, String> {
    match where_asked(run_where)? {
        WhereAsked::Default => Ok(None),
        WhereAsked::Cloud => Ok(Some(Chosen {
            route: "cloud".into(),
            label: common::local_runs::team_route::CLOUD_LABEL.into(),
        })),
        WhereAsked::Machine(d) => {
            let machines = dash::team_machines(state, &claims.team_id)
                .await
                .map_err(|_| "The team's machines weren't read. Try again.".to_string())?;
            let name = dash::caller_name(state, claims).await;
            let route = common::local_runs::team_route::one_off(
                &machines,
                d,
                kind,
                &claims.sub,
                &name,
                dash::is_admin(claims),
            )?;
            let label = machines
                .iter()
                .find(|m| m.device_id == d)
                .map(|m| {
                    if m.person_id == claims.sub {
                        m.machine_name.clone()
                    } else {
                        common::local_runs::team_route::machine_words(
                            &m.person_name,
                            &m.machine_name,
                        )
                    }
                })
                .unwrap_or_default();
            Ok(Some(Chosen { route, label }))
        }
    }
}

/// A give's route as the run takes it: `cloud` from anyone who gave it,
/// `local` only from its assignee, and an assigned route (someone else gave
/// it for the assignee) as it is.
pub fn route_override_for(owner: &str, route: &str, assignee: Option<&str>) -> Option<String> {
    match route {
        "cloud" => Some("cloud".into()),
        "local" if assignee == Some(owner) => Some("local".into()),
        // One machine, checked when it was given (`where_for`).
        r if common::local_runs::team_route::machine_of(r).is_some() => Some(r.to_string()),
        // Work given for someone else: the cloud, with who gave it.
        r if common::local_runs::route::assigned_by(r).is_some() => Some(r.to_string()),
        _ => None,
    }
}

/// How long a manual start waits for Jira to say who the ticket is
/// assigned to before it goes on from CoderHelm's records.
pub const JIRA_ASSIGNEE_WAIT: std::time::Duration = std::time::Duration::from_secs(4);

/// A person's start of a ticket again from an earlier run's record (Retry,
/// Start over, an answer, Start of a key CoderHelm has seen). For a Jira
/// ticket the assignee is the one Jira names now (the ticket may have been
/// reassigned since), resolved through [`ticket_route`] as the label's
/// event is; when Jira can't be read in time, the run routes as the record
/// says, and a record that kept nothing (a run started before the route was
/// kept) takes the newest earlier run of the ticket that did. Then
/// [`own_start`].
pub async fn route_from_record(
    state: &AppState,
    by: &str,
    m: &mut common::messages::TicketMessage,
    item: &std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>,
) {
    if matches!(m.source, common::messages::TicketSource::Github) && m.issue_number > 0 {
        // A GitHub issue's assignees as they are now, as the label reads
        // them; the record when GitHub can't be read.
        if let Some(member) = github_assignee_now(state, m).await {
            common::local_runs::route::carry_route(m, |k| {
                item.get(k)
                    .and_then(|v| v.as_s().ok())
                    .cloned()
                    .unwrap_or_default()
            });
            m.assignee_id = member;
            m.assignee_link = None;
            m.assignee_account = None;
            own_start(m, by);
            return;
        }
    }
    let now = if matches!(m.source, common::messages::TicketSource::Jira) {
        jira_assignee_now(state, &m.team_id, &m.ticket_id).await
    } else {
        None
    };
    route_with_jira(state, by, m, item, now).await;
}

/// The member a GitHub issue is assigned to now (`Some(None)`: nobody who
/// is a member). `None` when GitHub can't be read in time.
async fn github_assignee_now(
    state: &AppState,
    m: &common::messages::TicketMessage,
) -> Option<Option<String>> {
    let read = async {
        let token = crate::auth::github_app::get_installation_token(state, m.installation_id)
            .await
            .ok()?;
        let res = state
            .http
            .get(format!(
                "https://api.github.com/repos/{}/{}/issues/{}",
                m.repo_owner, m.repo_name, m.issue_number
            ))
            .bearer_auth(token)
            .header("Accept", "application/vnd.github+json")
            .header("User-Agent", "coderhelm")
            .header("X-GitHub-Api-Version", "2022-11-28")
            .send()
            .await
            .ok()?;
        if !res.status().is_success() {
            return None;
        }
        let issue: serde_json::Value = res.json().await.ok()?;
        Some(member_of_github_issue(state, &m.team_id, &issue).await)
    };
    tokio::time::timeout(JIRA_ASSIGNEE_WAIT, read)
        .await
        .ok()
        .flatten()
}

/// The Jira account `key` is assigned to now (`Some("")`: nobody), through
/// the team's Jira app, as the ticket details read it. `None` when the app
/// can't be read within [`JIRA_ASSIGNEE_WAIT`] or doesn't say.
pub async fn jira_assignee_now(state: &AppState, team: &str, key: &str) -> Option<String> {
    let read = async {
        let jira = crate::routes::chat_work_tickets::load(state, team).await;
        let app = jira.app?;
        let http = common::mcp_remote::http::GuardedHttps;
        let issues =
            crate::routes::chat_work_tickets::ask_jira(&http, &app, &[key.to_string()], None)
                .await
                .ok()?;
        let issue = issues
            .into_iter()
            .find(|i| i["key"].as_str() == Some(key))?;
        assignee_of_issue(&issue)
    };
    tokio::time::timeout(JIRA_ASSIGNEE_WAIT, read)
        .await
        .ok()
        .flatten()
}

/// The account an issue from the Jira app's lookup is assigned to
/// (`Some("")`: nobody); `None` for an app too old to say.
pub fn assignee_of_issue(issue: &serde_json::Value) -> Option<String> {
    match issue.get("assignee_id")? {
        serde_json::Value::Null => Some(String::new()),
        v => Some(v.as_str()?.trim().to_string()),
    }
}

/// [`route_from_record`] with Jira's answer already read (`now`).
pub async fn route_with_jira(
    state: &AppState,
    by: &str,
    m: &mut common::messages::TicketMessage,
    item: &std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>,
    now: Option<String>,
) {
    common::local_runs::route::carry_route(m, |k| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    });
    if !matches!(m.source, common::messages::TicketSource::Jira) {
        own_start(m, by);
        return;
    }
    let account = match now {
        Some(now) => {
            // A one-off route to the person the ticket was assigned to
            // before is not this assignee's choice.
            if m.assignee_account.as_deref().unwrap_or("") != now
                && matches!(
                    m.route_override.as_deref(),
                    Some("local" | "wait_for_machine")
                )
            {
                m.route_override = None;
            }
            m.assignee_id = None;
            m.assignee_link = None;
            now
        }
        None if m.assignee_id.is_some() || m.assignee_link.is_some() => {
            own_start(m, by);
            return;
        }
        None => match m.assignee_account.clone().filter(|a| !a.is_empty()) {
            Some(a) => a,
            None => {
                // A record that kept nothing: the newest earlier run of the
                // ticket that kept who it was assigned to.
                match earlier_route(state, &m.team_id, &m.ticket_id).await {
                    Some((member, account)) => {
                        if account.is_empty() {
                            m.assignee_id = Some(member);
                            own_start(m, by);
                            return;
                        }
                        account
                    }
                    None => String::new(),
                }
            }
        },
    };
    m.assignee_account = Some(account.clone()).filter(|a| !a.is_empty());
    if account.is_empty() {
        own_start(m, by);
        return;
    }
    let (standing, over, plan) = ticket_route(state, &m.team_id, &m.ticket_id, &account).await;
    m.assignee_id = standing.member().map(str::to_string);
    m.assignee_link = standing.problem().map(str::to_string);
    if m.route_override.is_none() {
        m.route_override = over;
    }
    if m.plan_on.is_none() {
        m.plan_on = plan;
    }
    own_start(m, by);
}

/// The newest run of `ticket` whose record kept who it was assigned to:
/// `(member, Jira account)`, either possibly empty but not both.
async fn earlier_route(state: &AppState, team: &str, ticket: &str) -> Option<(String, String)> {
    use common::local_runs::route::{FIELD_ASSIGNEE, FIELD_ASSIGNEE_ACCOUNT};
    let mut runs = common::log_findings::runs_for_ticket(
        &state.dynamo,
        &state.config.runs_table_name,
        team,
        ticket,
    )
    .await
    .ok()?;
    runs.sort_by(|a, b| b.run_id.cmp(&a.run_id));
    for r in runs.iter().take(10) {
        let Ok(out) = state
            .dynamo
            .get_item()
            .table_name(&state.config.runs_table_name)
            .key(
                "team_id",
                aws_sdk_dynamodb::types::AttributeValue::S(team.to_string()),
            )
            .key(
                "run_id",
                aws_sdk_dynamodb::types::AttributeValue::S(r.run_id.clone()),
            )
            .send()
            .await
        else {
            continue;
        };
        let Some(i) = out.item() else { continue };
        let g = |k: &str| {
            i.get(k)
                .and_then(|v| v.as_s().ok())
                .map(|v| v.trim().to_string())
                .unwrap_or_default()
        };
        let member = Some(g(FIELD_ASSIGNEE))
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| g("assignee_id"));
        let account = g(FIELD_ASSIGNEE_ACCOUNT);
        if !member.is_empty() || !account.is_empty() {
            return Some((member, account));
        }
    }
    None
}

/// A person starting a ticket assigned to them, by hand, chose to run it on
/// their own Mac: the run's one-off route is `local`, as Give with "Run on
/// my machine" is. Any choice already made (the cloud, one machine, a give)
/// stands.
pub fn own_start(m: &mut common::messages::TicketMessage, by: &str) {
    let by = by.trim();
    if !by.is_empty() && m.route_override.is_none() && m.assignee_id.as_deref() == Some(by) {
        m.route_override = Some("local".into());
    }
}

pub type Shared = Arc<AppState>;

#[cfg(test)]
mod assignee_of_issue_tests {
    use super::assignee_of_issue;
    use serde_json::json;

    #[test]
    fn the_jira_apps_answer_says_who_or_nobody_or_nothing() {
        assert_eq!(
            assignee_of_issue(&json!({"key": "SHOP-1", "assignee_id": "712020:a"})),
            Some("712020:a".into())
        );
        assert_eq!(
            assignee_of_issue(&json!({"key": "SHOP-1", "assignee_id": null})),
            Some(String::new())
        );
        // An app too old to say: the record decides.
        assert_eq!(assignee_of_issue(&json!({"key": "SHOP-1"})), None);
    }
}

#[cfg(test)]
mod own_start_tests {
    use super::own_start;
    use common::messages::TicketMessage;

    fn ticket(assignee: Option<&str>, route: Option<&str>) -> TicketMessage {
        TicketMessage {
            assignee_id: assignee.map(str::to_string),
            route_override: route.map(str::to_string),
            ..Default::default()
        }
    }

    #[test]
    fn the_assignees_own_start_is_their_mac_and_nobody_elses_is() {
        let dana = "USER#dana";
        let mut m = ticket(Some(dana), None);
        own_start(&mut m, dana);
        assert_eq!(m.route_override.as_deref(), Some("local"));
        // Someone else's start never puts it on Dana's Mac.
        let mut m = ticket(Some(dana), None);
        own_start(&mut m, "USER#sam");
        assert_eq!(m.route_override, None);
        // No assignee, nothing chosen.
        let mut m = ticket(None, None);
        own_start(&mut m, dana);
        assert_eq!(m.route_override, None);
        // A choice already made stands.
        let mut m = ticket(Some(dana), Some("cloud"));
        own_start(&mut m, dana);
        assert_eq!(m.route_override.as_deref(), Some("cloud"));
    }
}

#[cfg(test)]
mod plan_on_tests {
    use super::plan_on_for;

    #[test]
    fn a_give_plans_on_the_mac_only_for_its_own_assignee() {
        let dana = "USER#dana";
        assert_eq!(plan_on_for(dana, "mac", Some(dana)).as_deref(), Some("mac"));
        assert_eq!(plan_on_for("USER#sam", "mac", Some(dana)), None);
        assert_eq!(
            plan_on_for("USER#sam", "cloud", Some(dana)).as_deref(),
            Some("cloud")
        );
        assert_eq!(plan_on_for(dana, "", Some(dana)), None);
    }
}

#[cfg(test)]
mod give_route_tests {
    use super::route_override_for;
    use common::local_runs::route::{decide, Assignee, Input, Machine, Override};
    use runner_api::machines::{Executor, PersonSettings};
    use runner_api::policy::LocalRunsPolicy;

    const NOW: i64 = 1_800_000_000;
    const PRIYA: &str = "USER#priya";

    #[test]
    fn a_github_issue_is_assigned_to_the_member_who_linked_its_login() {
        let p = |id: &str, login: &str| super::dash::Person {
            id: id.into(),
            role: "member".into(),
            email: String::new(),
            name: String::new(),
            github_login: login.into(),
        };
        let people = [p("USER#priya", "priya-raman"), p("USER#sam", "")];
        assert_eq!(
            super::member_of_logins(&people, &["coderhelm[bot]", "Priya-Raman"]),
            Some("USER#priya".into())
        );
        assert_eq!(super::member_of_logins(&people, &["stranger"]), None);
        assert_eq!(super::member_of_logins(&people, &[""]), None);
    }

    #[test]
    fn a_machine_route_from_a_give_passes_through() {
        let r = common::local_runs::team_route::machine_route("dev-desk", "Alex Kim");
        assert_eq!(route_override_for("USER#alex", &r, None), Some(r.clone()));
        assert_eq!(
            route_override_for("USER#alex", "local", Some("USER#sam")),
            None
        );
    }

    #[test]
    fn work_given_for_someone_else_keeps_its_cloud_route() {
        assert_eq!(
            route_override_for("coderhelm", "cloud_assigned:Sam Lee", Some(PRIYA)).as_deref(),
            Some("cloud_assigned:Sam Lee")
        );
    }

    fn machine() -> Machine {
        Machine {
            device_id: "priyas-macbook".into(),
            last_seen: NOW - 5,
            ready_repos: vec!["larkspur/checkout".into()],
            free_slots: 1,
            claude_version: "2.1.352".into(),
            runner_version: "0.1.0".into(),
            ..Default::default()
        }
    }

    /// The give's `where`, as the Jira start reads it, then the run's
    /// routing: the same two steps the gateway and the worker take.
    fn route(giver: &str, choice: &str, settings_on: bool) -> (Executor, Option<String>) {
        let over = route_override_for(giver, choice, Some(PRIYA));
        let over = match over.as_deref() {
            Some("cloud") => Some(Override::Cloud),
            Some("local") => Some(Override::Local),
            _ => None,
        };
        let policy = LocalRunsPolicy::default();
        let settings = PersonSettings {
            on: settings_on,
            repos: vec!["larkspur/checkout".into()],
            ..Default::default()
        };
        let machines = [machine()];
        let d = decide(&Input {
            policy: Some(&policy),
            repo: "larkspur/checkout",
            assignee_name: "Priya Raman",
            assignee: Some(Assignee {
                user_id: PRIYA.into(),
                role: "member".into(),
                github_linked: true,
                can_read: true,
            }),
            settings: Some(&settings),
            machines: &machines,
            over,
            override_by_assignee: over == Some(Override::Local),
            now: NOW,
            ..Default::default()
        });
        (d.executor, d.device)
    }

    #[test]
    fn give_with_cloud_never_offers_to_a_machine() {
        // Whoever gives it, and even with the assignee's machine ready and on.
        assert_eq!(route(PRIYA, "cloud", true), (Executor::Cloud, None));
        assert_eq!(route("USER#sam", "cloud", true), (Executor::Cloud, None));
        assert_eq!(
            route_override_for("USER#sam", "cloud", Some(PRIYA)).as_deref(),
            Some("cloud")
        );
    }

    #[test]
    fn give_with_local_routes_to_the_givers_machine_when_they_are_the_assignee() {
        // The assignee's own choice reaches their machine, even with the
        // switch off for the rest of their tickets.
        assert_eq!(
            route(PRIYA, "local", false),
            (Executor::Local, Some("priyas-macbook".into()))
        );
        // Someone else's "local" is not taken: the usual rule applies.
        assert_eq!(route_override_for("USER#sam", "local", Some(PRIYA)), None);
        assert_eq!(route("USER#sam", "local", false).0, Executor::Cloud);
        // Anything else is no choice at all.
        assert_eq!(route_override_for(PRIYA, "moon", Some(PRIYA)), None);
    }
}
