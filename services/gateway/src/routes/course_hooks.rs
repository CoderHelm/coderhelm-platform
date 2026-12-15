//! What GitHub's events tell Navigator: which tickets a merged pull request
//! finished, and where a repository was deployed.
//!
//! Both are written down as facts (`common::course_state`) and then the
//! team's waiting runs read their change again, so a ticket held by an order
//! rule starts the moment what it waits on is met. Nothing here fails a
//! webhook: a fact that couldn't be written is found again by the worker's
//! 15-minute sweep, which reads the runs and the deploy records itself.

use common::course_state::{self, DynamoFacts, Facts};
use serde_json::Value;
use tracing::{info, warn};

use crate::models::WorkerMessage;
use crate::AppState;

pub fn facts(state: &AppState) -> DynamoFacts {
    DynamoFacts {
        dynamo: state.dynamo.clone(),
        settings_table: state.config.settings_table_name.clone(),
        runs_table: state.config.runs_table_name.clone(),
    }
}

/// A pull request merged (any pull request: people's too). Its tickets are
/// the ones its title and branch name, and the run's ticket when it is a
/// CoderHelm pull request. Written before waiting runs are asked to read
/// their change again.
pub async fn on_merge(state: &AppState, payload: &Value, team_id: &str) {
    let pr = &payload["pull_request"];
    let (Some(repo), Some(number)) = (
        payload["repository"]["full_name"].as_str(),
        pr["number"].as_u64(),
    ) else {
        return;
    };
    let mut keys = course_state::keys_of_pr(
        pr["title"].as_str().unwrap_or(""),
        pr["head"]["ref"].as_str().unwrap_or(""),
    );
    let (owner, name) = repo.split_once('/').unwrap_or(("", ""));
    if let Some(run) =
        super::github_webhook::lookup_run_item_by_pr(state, team_id, owner, name, number).await
    {
        if let Some(t) = run.get("ticket_id").and_then(|v| v.as_s().ok()) {
            if !keys.iter().any(|k| k.eq_ignore_ascii_case(t)) {
                keys.push(t.clone());
            }
        }
    }
    if keys.is_empty() {
        return;
    }
    let merged_at = pr["merged_at"]
        .as_str()
        .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
        .map(|t| t.timestamp())
        .unwrap_or_else(|| chrono::Utc::now().timestamp());
    match course_state::record_merge(
        &facts(state),
        team_id,
        &keys,
        repo,
        number,
        pr["merge_commit_sha"].as_str().unwrap_or(""),
        merged_at,
    )
    .await
    {
        Ok(n) => info!(
            team_id,
            repo,
            number,
            tickets = n,
            "Navigator: merge written down"
        ),
        Err(e) => warn!(team_id, repo, number, error = %e, "Navigator: merge not written down"),
    }
}

/// A deploy finished (a `deployment_status` event, or a deploy workflow's
/// run). Written when it is the newest success for its environment, then the
/// team's waiting runs read again.
pub async fn on_deploy(state: &AppState, payload: &Value, team_id: &str, event: &str) {
    let mark = match event {
        "deployment_status" => course_state::deploy_from_status(payload),
        _ => course_state::deploy_from_workflow_run(payload),
    };
    let Some(mark) = mark else {
        return;
    };
    match facts(state).put_deploy_mark(team_id, &mark).await {
        Ok(true) => {
            info!(team_id, repo = %mark.repo, env = %mark.env, "Navigator: deploy written down");
            let check = WorkerMessage::ChangeWaitCheck(common::messages::ChangeWaitCheckMessage {
                team_id: team_id.to_string(),
                repo: mark.repo.clone(),
                pr: 0,
            });
            if let Err(e) =
                super::github_webhook::send_to_queue(state, &state.config.ticket_queue_url, &check)
                    .await
            {
                warn!(error = ?e, "Could not ask waiting runs to read the deploy");
            }
            // Voyage items that wait for this deploy start now.
            crate::voyage_api::run::nudge(state, team_id, "", "", "").await;
        }
        Ok(false) => {}
        Err(e) => warn!(team_id, error = %e, "Navigator: deploy not written down"),
    }
}
