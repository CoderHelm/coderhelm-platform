//! A pull request that merged or closed while its run still waited on it.
//!
//! The webhook writes a merge on the run the moment it happens. A run can
//! still wait on its checks after that: the event was lost, or a step wrote
//! its own status over it. A late check result then started fix rounds on a
//! branch that was gone, and the run ended failed though the work had
//! shipped. Before a round starts, the pull request itself is asked, and a
//! run whose pull request is over ends as that. A read that fails says
//! nothing: it is never taken for a merge.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use common::messages::ResumeMessage;
use common::pr_outcome::{outcome, Outcome};
use common::run_ending::{self as re, EndWrite};
use common::run_status as st;
use serde_json::Value;
use tracing::{info, warn};

use super::attr_s;
use crate::clients::github::GitHubClient;
use crate::WorkerState;

/// What a run's pull request is, for the run that waits on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Pull {
    /// Open, or the record names none: the run goes on.
    Open,
    /// Merged or closed: the run is over, and nothing more starts on it.
    Ended,
    /// GitHub didn't say.
    Unread,
}

/// The status a pull request that is over ends its run with; `None` while
/// it is open.
pub(crate) fn ends_as(pr: &Value) -> Option<&'static str> {
    match outcome(pr) {
        Outcome::Merged { .. } => Some(st::MERGED),
        Outcome::Closed { .. } => Some(st::CLOSED),
        Outcome::Open => None,
    }
}

/// Reads the run's pull request and, when it is over, ends the run as that:
/// merged, or closed by whoever closed it. The outcome fields analytics read
/// are left to the webhook or its daily backfill (`pr_outcomes`), which also
/// scores the pull request.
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
    let Some(status) = ends_as(&pr) else {
        return Pull::Open;
    };
    let url = text("pr_url")
        .filter(|u| !u.is_empty())
        .unwrap_or_else(|| re::pr_url(owner, name, number));
    let now = chrono::Utc::now().to_rfc3339();
    let mut closed: Option<(String, String)> = None;
    let end = if status == st::MERGED {
        re::delivered(st::MERGED, number, &url)
    } else {
        // Another pull request may have taken the branch over.
        let branch = text("branch").unwrap_or_default();
        match github.find_open_pr_for_branch(owner, name, &branch).await {
            Ok(None) => {}
            Ok(Some(_)) => return Pull::Open,
            Err(_) => return Pull::Unread,
        }
        let who = github
            .get_pr_closed_by(owner, name, number)
            .await
            .unwrap_or_else(|| "someone on GitHub".into());
        let why = format!("pull request #{number} was closed without merging");
        closed = Some((who.clone(), why.clone()));
        re::RunEnd::Stopped(re::Stopped {
            reason: re::Stop::ClosedBy { who, why },
            tried: Default::default(),
        })
    };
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
            return Pull::Ended;
        }
    }
    // Who closed it and why, as a close from the dashboard keeps them.
    if let Some((who, why)) = closed {
        let kept = state
            .dynamo
            .update_item()
            .table_name(&state.config.runs_table_name)
            .key("team_id", attr_s(&msg.team_id))
            .key("run_id", attr_s(&msg.run_id))
            .update_expression(
                "SET closed_at = :t, closed_by = :by, closed_by_name = :by, closed_from = :was, \
                 close_reason = :why",
            )
            .condition_expression("#s = :closed")
            .expression_attribute_names("#s", "status")
            .expression_attribute_values(":closed", attr_s(st::CLOSED))
            .expression_attribute_values(":was", attr_s(st::AWAITING_CI))
            .expression_attribute_values(":t", attr_s(&now))
            .expression_attribute_values(":by", attr_s(&who))
            .expression_attribute_values(":why", attr_s(&why))
            .send()
            .await;
        if let Err(e) = kept {
            warn!(run_id = %msg.run_id, error = %e, "Could not keep who closed the pull request");
        }
    }
    info!(run_id = %msg.run_id, status, number, "The run's pull request is over: the run ends with it, no fix round starts");
    if let Some(ticket) = text("ticket_id").filter(|t| !t.is_empty()) {
        super::release_ticket_lock(state, &msg.team_id, &ticket).await;
    }
    super::webhooks::emit_run(state, &msg.team_id, &msg.run_id, status).await;
    if status == st::MERGED {
        // Its deploy is followed as after the webhook.
        super::pr_watch::after_pr_closed(state, &msg.team_id, &msg.run_id).await;
    }
    Pull::Ended
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_pull_request_ends_its_run_only_when_it_is_over() {
        let open = json!({"state": "open", "merged_at": null});
        assert_eq!(ends_as(&open), None);
        let merged = json!({"state": "closed", "merged_at": "2030-01-02T00:00:00Z"});
        assert_eq!(ends_as(&merged), Some(st::MERGED));
        let closed = json!({"state": "closed", "merged_at": null});
        assert_eq!(ends_as(&closed), Some(st::CLOSED));
        assert_eq!(ends_as(&json!({"message": "Not Found"})), None);
    }
}
