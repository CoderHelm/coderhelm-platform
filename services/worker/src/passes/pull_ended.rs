//! A pull request that merged or closed while its run still waited on it.
//!
//! The webhook writes a merge on the run the moment it happens. A run can
//! still wait on its checks after that: the event was lost, or a step wrote
//! its own status over it. A late check result then started fix rounds on a
//! branch that was gone, and the run ended failed though the work had
//! shipped. Before a round starts, the pull request itself is asked: a
//! merged one ends its run, and a closed one gets no round for as long as it
//! is closed. A read that fails says nothing: it is never taken for a merge.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use common::messages::ResumeMessage;
use common::pr_outcome::{outcome, Outcome};
use common::run_ending::{self as re, EndWrite};
use common::run_status as st;
use tracing::{info, warn};

use super::attr_s;
use crate::clients::github::GitHubClient;
use crate::WorkerState;

/// What a run's pull request is, for the run that waits on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Pull {
    /// Open, or the record names none: the run goes on.
    Open,
    /// Merged: the run is over, and nothing more starts on it.
    Ended,
    /// Closed without a merge, and nothing else is open for its branch. No
    /// round starts, and the run keeps its status and its events: the pull
    /// request can be opened again, and its checks are the run's work then.
    Closed,
    /// Merged, and the run's record couldn't be written: look again soon.
    Later,
    /// GitHub didn't say.
    Unread,
}

/// Seconds until a run whose pull request is closed looks at it again.
pub(crate) const CLOSED_LOOK_SECS: i32 = 900;
/// Seconds until a merge that couldn't be recorded is tried again.
pub(crate) const RETRY_SECS: i32 = 120;

/// Reads the run's pull request and, when it merged, ends the run as that.
/// The outcome fields analytics read are left to the webhook or its daily
/// backfill (`pr_outcomes`), which also scores the pull request.
pub(crate) async fn settle(
    state: &WorkerState,
    msg: &ResumeMessage,
    run: &HashMap<String, AttributeValue>,
) -> Pull {
    let text = |k: &str| run.get(k).and_then(|v| v.as_s().ok()).cloned();
    let number = run
        .get("pr_number")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);
    let repo = text("repo").unwrap_or_default();
    let Some((owner, name)) = repo.split_once('/').filter(|_| number > 0) else {
        return Pull::Open;
    };
    let Ok(github) = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        msg.installation_id,
        &state.http,
    ) else {
        return Pull::Unread;
    };
    let pr = match github.get_pull_request(owner, name, number).await {
        Ok(pr) => pr,
        Err(e) => {
            warn!(run_id = %msg.run_id, error = %e, "Could not read the run's pull request");
            return Pull::Unread;
        }
    };
    match outcome(&pr) {
        Outcome::Open => return Pull::Open,
        Outcome::Closed { .. } => {
            // Another pull request may have taken the branch over.
            let branch = text("branch").unwrap_or_default();
            return match github.find_open_pr_for_branch(owner, name, &branch).await {
                Ok(None) => Pull::Closed,
                Ok(Some(_)) => Pull::Open,
                Err(_) => Pull::Unread,
            };
        }
        Outcome::Merged { .. } => {}
    }
    let url = text("pr_url")
        .filter(|u| !u.is_empty())
        .unwrap_or_else(|| re::pr_url(owner, name, number));
    let now = chrono::Utc::now().to_rfc3339();
    let end = re::delivered(st::MERGED, number, &url);
    let write = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(&msg.run_id))
        .update_expression(
            "SET #s = :s, status_run_id = :sri, updated_at = :t, current_pass = :cp \
             REMOVE #round, #inc, draft_hold",
        )
        // Only the wait this resume is about.
        .condition_expression("#s = :was")
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#round", common::run_round::FIELD)
        .expression_attribute_names("#inc", common::run_round::INCOMPLETE_FIELD)
        .run_status(":s", &re::gate(&msg.run_id, &end))
        .expression_attribute_values(":was", attr_s(st::AWAITING_CI))
        .expression_attribute_values(":t", attr_s(&now))
        .expression_attribute_values(":cp", attr_s("done"));
    match write.send().await {
        Ok(_) => {}
        // It ended or went on meanwhile, or its plan still owes a
        // repository, which the plan sweep starts. No round either way.
        Err(e) if common::run_fail::is_condition_failed(&e) => return Pull::Ended,
        Err(e) => {
            warn!(run_id = %msg.run_id, error = %e, "Could not end the run with its pull request");
            return Pull::Later;
        }
    }
    info!(run_id = %msg.run_id, number, "The run's pull request merged: the run ends with it, no fix round starts");
    if let Some(ticket) = text("ticket_id").filter(|t| !t.is_empty()) {
        super::release_ticket_lock(state, &msg.team_id, &ticket).await;
    }
    super::webhooks::emit_run(state, &msg.team_id, &msg.run_id, st::MERGED).await;
    // Its deploy is followed as after the webhook.
    super::pr_watch::after_pr_closed(state, &msg.team_id, &msg.run_id).await;
    Pull::Ended
}
