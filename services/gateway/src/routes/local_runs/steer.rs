//! Talking to runs from the terminal, and a machine's round hearing what
//! people tell it (`runner_api::steer`).
//!
//! - `GET /api/runner/team-runs`: the team's newest runs, for
//!   `coderhelm runs`.
//! - `POST /api/runner/runs/{run_id}/say`: `coderhelm say` and the lines
//!   typed in `coderhelm attach`, as the machine's person
//!   (`run_messages::say`, the run page's own path and checks).
//! - `GET /api/runner/runs/{run_id}/conversation?after=`: what
//!   `coderhelm attach` follows.
//! - `POST /api/runner/runs/{run_id}/steer`: the machine holding a round
//!   put messages into its Claude session (each marked taken by
//!   `local:<device>`, once) and, later, the reply. Only while the lease is
//!   this machine's, at that epoch.
//!
//! The messages themselves reach the machine with its lease, in the poll
//! ([`waiting_for`]).

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use common::steer::{self, Source};
use runner_api::steer::{Conversation, RunRow, RunRows, SayAnswer, SayPost, Taken};
use runner_api::ErrorCode;

use super::runner::caller;
use super::{fail, ok, tables, unavailable, Shared};
use crate::routes::run_messages;

/// Messages waiting for the running session of `run`, as the lease carries
/// them.
pub async fn waiting_for(
    state: &crate::AppState,
    team: &str,
    run: &str,
) -> Vec<runner_api::steer::Steer> {
    match steer::read(&state.dynamo, &state.config.runs_table_name, team, run).await {
        Ok(Some(all)) => all
            .into_iter()
            .filter(|m| m.waiting())
            .map(|m| runner_api::steer::Steer {
                id: m.id,
                at: m.at,
                by_name: m.by_name,
                source: m.source,
                text: m.text,
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// A refusal from the run page's path, in the runner's error shape.
fn refused(r: run_messages::Refusal) -> Response {
    let (code, Json(v)) = r;
    let ec = match code {
        StatusCode::FORBIDDEN => ErrorCode::AccessDenied,
        StatusCode::TOO_MANY_REQUESTS => ErrorCode::RateLimited,
        _ => ErrorCode::Invalid,
    };
    fail(
        code,
        ec,
        v["error"].as_str().unwrap_or("That couldn't be done."),
    )
}

/// `GET /api/runner/team-runs`.
#[utoipa::path(get, path = "/api/runner/team-runs", tag = "Runner",
    responses((status = 200, body = RunRows)))]
pub async fn team_runs(State(state): State<Shared>, headers: HeaderMap) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    super::dash::by_hand(&state, &c.device.team_id, &c.device.person_id).await;
    let q: crate::routes::api::RunsQuery =
        serde_json::from_value(serde_json::json!({ "limit": 20 })).unwrap_or_default();
    match crate::routes::api::list_runs(State(state.clone()), Extension(c.member.clone()), Query(q))
        .await
    {
        Ok(Json(page)) => {
            let v = serde_json::to_value(&page).unwrap_or_default();
            let runs = v["runs"]
                .as_array()
                .cloned()
                .unwrap_or_default()
                .iter()
                .map(|r| {
                    let g = |k: &str| r[k].as_str().unwrap_or("").to_string();
                    RunRow {
                        run_id: g("run_id"),
                        status: g("status"),
                        ticket: g("ticket_id"),
                        title: g("title"),
                        repo: g("repo"),
                        updated_at: g("updated_at"),
                        pr_url: g("pr_url"),
                    }
                })
                .collect();
            ok(RunRows { runs })
        }
        Err(code) => fail(
            code,
            ErrorCode::Unavailable,
            "The runs couldn't be read. Try again.",
        ),
    }
}

/// `POST /api/runner/runs/{run_id}/say`.
#[utoipa::path(post, path = "/api/runner/runs/{run_id}/say", tag = "Runner", request_body = SayPost,
    params(("run_id" = String, Path)),
    responses((status = 200, body = SayAnswer), (status = 403, body = runner_api::ErrorBody),
        (status = 404, body = runner_api::ErrorBody), (status = 409, body = runner_api::ErrorBody)))]
pub async fn say(
    State(state): State<Shared>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
    Json(req): Json<SayPost>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    super::dash::by_hand(&state, &c.device.team_id, &c.device.person_id).await;
    match run_messages::say(&state, &c.member, &run_id, &req.text, Source::Cli).await {
        Ok(s) => ok(SayAnswer {
            run_id: s.run_id,
            route: s.route,
            followup_run_id: s.followup_run_id,
            said: s.said,
        }),
        Err(r) => refused(r),
    }
}

/// `?after=`.
#[derive(Debug, Default, serde::Deserialize)]
pub struct After {
    #[serde(default)]
    pub after: Option<String>,
}

/// `GET /api/runner/runs/{run_id}/conversation`.
#[utoipa::path(get, path = "/api/runner/runs/{run_id}/conversation", tag = "Runner",
    params(("run_id" = String, Path), ("after" = Option<String>, Query)),
    responses((status = 200, body = Conversation), (status = 404, body = runner_api::ErrorBody)))]
pub async fn conversation(
    State(state): State<Shared>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
    Query(q): Query<After>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    super::dash::by_hand(&state, &c.device.team_id, &c.device.person_id).await;
    match run_messages::conversation(&state, &c.member.team_id, &run_id, q.after.as_deref()).await {
        Ok(conv) => {
            let v = serde_json::to_value(&conv).unwrap_or_default();
            match serde_json::from_value::<Conversation>(v) {
                Ok(out) => ok(out),
                Err(e) => unavailable("Conversation not shaped", e),
            }
        }
        Err(r) => refused(r),
    }
}

/// `POST /api/runner/runs/{run_id}/steer`.
#[utoipa::path(post, path = "/api/runner/runs/{run_id}/steer", tag = "Runner", request_body = Taken,
    params(("run_id" = String, Path)),
    responses((status = 200), (status = 409, body = runner_api::ErrorBody)))]
pub async fn taken(
    State(state): State<Shared>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
    Json(req): Json<Taken>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let team = c.device.team_id.clone();
    let rec = match tables(&state).run_local(&team, &run_id).await {
        Ok(Some(r)) => r,
        Ok(None) => {
            return fail(
                StatusCode::NOT_FOUND,
                ErrorCode::Invalid,
                "There's no such run on your team.",
            )
        }
        Err(e) => return unavailable("Run not read for a message", e),
    };
    if !rec.lease.is(&c.holder(), req.epoch) {
        return fail(
            StatusCode::CONFLICT,
            ErrorCode::EpochMoved,
            "This machine isn't working the run now.",
        );
    }
    let by = c.holder();
    let table = &state.config.runs_table_name;
    for id in req.taken.iter().take(steer::MAX_MESSAGES) {
        steer::mark_taken(&state.dynamo, table, &team, &run_id, id, &by, "").await;
    }
    if !req.replied.is_empty() && !req.reply.trim().is_empty() {
        let ids: Vec<String> = req
            .replied
            .iter()
            .take(steer::MAX_MESSAGES)
            .cloned()
            .collect();
        steer::set_reply(&state.dynamo, table, &team, &run_id, &ids, &req.reply).await;
    }
    (StatusCode::OK, Json(serde_json::json!({ "ok": true }))).into_response()
}
