//! Local runs: the runner API (`/api/runner/*`, a machine's own token) and
//! the dashboard's routes (`/api/local-runs/*`, `/api/runs/:id/local*`, a
//! signed-in session). The rules live in `common::local_runs`; the wire
//! types in the `runner-api` crate. Off for a team until a platform admin
//! turns its `local_runs` flag on and an admin sets the policy.
//!
//! The dashboard's contract is its own OpenAPI document,
//! `docs/api/local-runs.openapi.json` ([`openapi`]).

pub mod dash;
#[cfg(test)]
mod e2e;
#[cfg(test)]
pub mod openapi;
pub mod runner;
#[cfg(test)]
mod tests;
pub mod token;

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

/// The routes, for the router and the OpenAPI test: `(method, path,
/// handler)`, paths under `/api`.
pub const ROUTES: &[(&str, &str, &str)] = &[
    ("POST", "/runner/enrol/start", "runner::enrol_start"),
    ("POST", "/runner/enrol/token", "runner::enrol_token"),
    ("POST", "/runner/token/refresh", "runner::refresh"),
    ("POST", "/runner/poll", "runner::poll"),
    ("POST", "/runner/runs/:run_id/claim", "runner::claim"),
    ("POST", "/runner/runs/:run_id/events", "runner::events"),
    ("POST", "/runner/runs/:run_id/upload", "runner::upload"),
    ("POST", "/runner/runs/:run_id/finish", "runner::finish"),
    ("POST", "/runner/signout", "runner::signout"),
    ("GET", "/local-runs/me", "dash::me"),
    ("PUT", "/local-runs/me/settings", "dash::save_settings"),
    ("GET", "/local-runs/enrol/:request_id", "dash::consent"),
    ("POST", "/local-runs/enrol/:request_id", "dash::answer_consent"),
    ("GET", "/local-runs/machines", "dash::machines"),
    ("POST", "/local-runs/machines/:device_id/pause", "dash::pause_machine"),
    ("DELETE", "/local-runs/machines/:device_id", "dash::remove_machine"),
    ("GET", "/local-runs/policy", "dash::policy"),
    ("PUT", "/local-runs/policy", "dash::save_policy"),
    ("POST", "/local-runs/kill", "dash::kill"),
    ("GET", "/runs/:run_id/local", "dash::run_local"),
    ("POST", "/runs/:run_id/local/where", "dash::run_where"),
    ("POST", "/runs/:run_id/local/held", "dash::run_held"),
];

/// The tables and bucket.
pub fn tables(state: &AppState) -> Tables {
    Tables {
        dynamo: state.dynamo.clone(),
        s3: state.s3.clone(),
        settings: state.config.settings_table_name.clone(),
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

/// The team's `local_runs` feature flag. A read failure is off.
pub async fn flag_on(state: &AppState, team: &str) -> bool {
    let kv = common::plugins::kv::Dynamo {
        client: state.dynamo.clone(),
        table: state.config.settings_table_name.clone(),
    };
    common::plugins::flag::local_runs_enabled(&kv, team).await
}

/// Where the team stands: flag, policy, kill switch.
pub struct Team {
    pub flag_on: bool,
    pub policy: TeamPolicy,
}

impl Team {
    pub fn on(&self) -> bool {
        self.flag_on && self.policy.local_runs.on()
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
        }
    }
}

pub async fn team(state: &AppState, team_id: &str) -> Result<Team, String> {
    let policy = team_policy(state, team_id).await?;
    Ok(Team {
        flag_on: flag_on(state, team_id).await,
        policy,
    })
}

/// A member as their record says now; `None` when they are not an active
/// member of the team.
pub async fn member(state: &AppState, team: &str, user: &str) -> Result<Option<Claims>, String> {
    crate::mcp_server::member_claims(state, team, user, "", 0).await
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
    let token = crate::auth::github_app::get_installation_token(state, installation_id)
        .await
        .map_err(|e| e.to_string())?;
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

/// GitHub's API root (a test points it at a stand-in).
pub fn github_api() -> String {
    std::env::var("CODERHELM_GITHUB_API").unwrap_or_else(|_| "https://api.github.com".into())
}

/// At least read.
pub fn can_read(permission: &str) -> bool {
    matches!(permission, "admin" | "maintain" | "write" | "triage" | "read")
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
pub async fn to_worker(state: &AppState, msg: &common::messages::WorkerMessage) -> Result<(), String> {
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
pub async fn send_to_cloud(state: &AppState, team: &str, run: &str, round: u32, reason: &str) -> Result<(), String> {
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

pub type Shared = Arc<AppState>;
