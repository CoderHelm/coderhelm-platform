//! `GET /api/local-runs/plan?run=<id>` (or `?ticket=<key>`): the plan a run
//! works from, as its local rounds read it: the plan version, summary,
//! tasks, approach and rationale, the ticket's decisions, the questions it
//! asked, the App map's impact and the times it left the plan. The person's
//! own session reads it through the MCP tools `get_plan` and
//! `get_decisions` (`crate::mcp_server::brain`), with their own access.
//! A run that never ran on a machine answers from the planner's files.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use common::local_runs::store::Tables;
use runner_api::run::Brief;
use serde_json::json;

use super::{tables, Shared};
use crate::models::Claims;
use crate::AppState;

fn fail(status: StatusCode, m: &str) -> Response {
    (status, Json(json!({ "error": m }))).into_response()
}

fn gs(i: &HashMap<String, AttributeValue>, k: &str) -> String {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

fn gn(i: &HashMap<String, AttributeValue>, k: &str) -> u32 {
    i.get(k)
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse().ok())
        .unwrap_or(0)
}

/// The team's newest run for `ticket`.
async fn run_for_ticket(
    state: &AppState,
    team: &str,
    ticket: &str,
) -> Option<HashMap<String, AttributeValue>> {
    let mut best: Option<HashMap<String, AttributeValue>> = None;
    let mut start = None;
    for _ in 0..10 {
        let r = state
            .dynamo
            .query()
            .table_name(&state.config.runs_table_name)
            .key_condition_expression("team_id = :t")
            .filter_expression("ticket_id = :k")
            .expression_attribute_values(":t", AttributeValue::S(team.into()))
            .expression_attribute_values(":k", AttributeValue::S(ticket.into()))
            .set_exclusive_start_key(start)
            .send()
            .await
            .ok()?;
        for i in r.items() {
            let newer = best
                .as_ref()
                .is_none_or(|b| gs(i, "created_at") > gs(b, "created_at"));
            if newer {
                best = Some(i.clone());
            }
        }
        start = r.last_evaluated_key().cloned();
        if start.is_none() {
            break;
        }
    }
    best
}

async fn s3_text(state: &AppState, key: &str) -> String {
    let Ok(o) = state
        .s3
        .get_object()
        .bucket(&state.config.bucket_name)
        .key(key)
        .send()
        .await
    else {
        return String::new();
    };
    o.body
        .collect()
        .await
        .map(|b| String::from_utf8_lossy(&b.into_bytes()).to_string())
        .unwrap_or_default()
}

/// The plan of a run's latest local round, else the planner's files.
pub async fn plan(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let team = claims.team_id.clone();
    let item = match (q.get("run"), q.get("ticket")) {
        (Some(run), _) if !run.trim().is_empty() => state
            .dynamo
            .get_item()
            .table_name(&state.config.runs_table_name)
            .key("team_id", AttributeValue::S(team.clone()))
            .key("run_id", AttributeValue::S(run.trim().to_string()))
            .send()
            .await
            .ok()
            .and_then(|r| r.item),
        (_, Some(t)) if !t.trim().is_empty() => run_for_ticket(&state, &team, t.trim()).await,
        _ => return fail(StatusCode::BAD_REQUEST, "Give run or ticket."),
    };
    let Some(item) = item else {
        return fail(StatusCode::NOT_FOUND, "There's no such run on your team.");
    };
    let run_id = gs(&item, "run_id");
    let ticket = gs(&item, "ticket_id");
    let repo = format!("{}/{}", gs(&item, "repo_owner"), gs(&item, "repo_name"));
    let t: Tables = tables(&state);
    let round = gn(&item, "local_round").max(1);
    let mut brief: Option<Brief> = None;
    for r in (1..=round.min(30)).rev() {
        if let Ok(Some(b)) = t
            .blob::<Brief>(&Tables::blob_key(&team, &run_id, r, "brief"))
            .await
        {
            brief = Some(b);
            break;
        }
    }
    let deviations = super::brain::deviations(&t, &team, &run_id, round).await;
    if let Some(b) = brief {
        return Json(json!({
            "run_id": run_id,
            "ticket": ticket,
            "repo": repo,
            "plan_version": b.brain.plan_version,
            "summary": common::steer::plain_summary(&b.plan_summary),
            "tasks": b.plan,
            "approach": b.brain.approach,
            "rationale": b.brain.rationale,
            "decisions": b.brain.decisions,
            "answered_in_this_run": b.answers,
            "map_impact": b.brain.map_impact,
            "deviations": deviations,
        }))
        .into_response();
    }
    // A cloud run: the planner's own files.
    for prefix in common::course_facts::openspec_prefixes(&team, &ticket, &repo) {
        let tasks = s3_text(&state, &format!("{prefix}/tasks.md")).await;
        if tasks.trim().is_empty() {
            continue;
        }
        let proposal = s3_text(&state, &format!("{prefix}/proposal.md")).await;
        let design = s3_text(&state, &format!("{prefix}/design.md")).await;
        return Json(json!({
            "run_id": run_id,
            "ticket": ticket,
            "repo": repo,
            "summary": common::truncate_str(&proposal, 4_000),
            "tasks_markdown": common::truncate_str(&tasks, 6_000),
            "approach": common::truncate_str(&design, runner_api::brain::APPROACH_MAX),
            "decisions": [],
            "deviations": deviations,
        }))
        .into_response();
    }
    fail(StatusCode::NOT_FOUND, "This run has no plan yet.")
}
