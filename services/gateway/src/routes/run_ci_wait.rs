//! The check wait on a run's record follows GitHub's check events.
//!
//! `ci_wait` names the checks a run's pull request still waits on. It was
//! written only by the worker's own look, so a run that ended while it was
//! kept named checks as running for days. Each `check_run` event now updates
//! it ([`common::ci_watch::apply_check`]): a check starting or held for an
//! approval is added, a finished one removed, and the last one finishing
//! clears the record. A run that has ended keeps none (the wait settle sweep
//! releases what an event could not).

use aws_sdk_dynamodb::types::AttributeValue;
use common::ci_watch::Usual;
use serde_json::Value;
use tracing::warn;

use super::github_webhook::lookup_run_item_by_pr;
use crate::AppState;

/// One check's new state, for each run whose pull request it is on.
pub(super) async fn on_check_run(state: &AppState, team_id: &str, payload: &Value) {
    let run = &payload["check_run"];
    let (Some(name), Some(status), Some(head)) = (
        run["name"].as_str(),
        run["status"].as_str(),
        run["head_sha"].as_str(),
    ) else {
        return;
    };
    let owner = payload["repository"]["owner"]["login"]
        .as_str()
        .unwrap_or("");
    let repo = payload["repository"]["name"].as_str().unwrap_or("");
    if status == "completed" && run["conclusion"].as_str() == Some("success") {
        note_duration(state, team_id, owner, repo, run).await;
    }
    for pr in run["pull_requests"].as_array().into_iter().flatten() {
        let (Some(n), true) = (
            pr["number"].as_u64(),
            pr["head"]["sha"].as_str().is_none_or(|h| h == head),
        ) else {
            continue;
        };
        let Some(item) = lookup_run_item_by_pr(state, team_id, owner, repo, n).await else {
            continue;
        };
        write(state, team_id, &item, head, name, status).await;
    }
}

async fn write(
    state: &AppState,
    team_id: &str,
    item: &common::paged::Item,
    head: &str,
    name: &str,
    status: &str,
) {
    let text = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let run_id = text("run_id");
    // A run that ended keeps no wait.
    if run_id.is_empty() || common::wait_model::ENDED.contains(&text("status").as_str()) {
        return;
    }
    let prev = common::ci_watch::from_json(&text(common::ci_watch::FIELD));
    let next = common::ci_watch::apply_check(
        prev.as_ref(),
        head,
        name,
        status,
        chrono::Utc::now().timestamp(),
    );
    if next == prev {
        return;
    }
    let req = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key(
            "team_id",
            aws_sdk_dynamodb::types::AttributeValue::S(team_id.to_string()),
        )
        .key(
            "run_id",
            aws_sdk_dynamodb::types::AttributeValue::S(run_id.clone()),
        )
        .expression_attribute_names("#w", common::ci_watch::FIELD);
    let req = match &next {
        Some(w) => req
            .update_expression("SET #w = :w")
            .expression_attribute_values(
                ":w",
                aws_sdk_dynamodb::types::AttributeValue::S(common::ci_watch::to_json(w)),
            ),
        None => req
            .update_expression("REMOVE #w")
            .condition_expression("attribute_exists(#w)"),
    };
    if let Err(e) = req.send().await {
        let msg = aws_sdk_dynamodb::error::DisplayErrorContext(e).to_string();
        if !msg.contains("ConditionalCheckFailed") {
            warn!(run_id, error = %msg, "Could not keep the run's check wait");
        }
    }
}

/// The settings record keeping a repository's usual check time.
fn usual_sk(repo: &str) -> String {
    format!("CIDUR#{}", repo.to_ascii_lowercase())
}

/// A repository's usual check time, from the checks that finished there.
pub(super) async fn usual_of(state: &AppState, team_id: &str, repo: &str) -> Usual {
    let got = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S(usual_sk(repo)))
        .send()
        .await
        .ok()
        .and_then(|o| o.item);
    let Some(item) = got else {
        return Usual::default();
    };
    let n = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_n().ok())
            .and_then(|v| v.parse::<f64>().ok())
            .unwrap_or(0.0)
    };
    Usual {
        avg_secs: n("avg_secs"),
        n: n("n") as u32,
    }
}

/// One finished green check's time joins the repository's usual.
async fn note_duration(state: &AppState, team_id: &str, owner: &str, repo: &str, run: &Value) {
    let secs = |k: &str| {
        run[k]
            .as_str()
            .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
            .map(|t| t.timestamp())
    };
    let (Some(a), Some(b)) = (secs("started_at"), secs("completed_at")) else {
        return;
    };
    let full = format!("{owner}/{repo}");
    let next = common::ci_watch::fold_duration(usual_of(state, team_id, &full).await, b - a);
    let put = state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", AttributeValue::S(team_id.to_string()))
        .item("sk", AttributeValue::S(usual_sk(&full)))
        .item(
            "avg_secs",
            AttributeValue::N(format!("{:.1}", next.avg_secs)),
        )
        .item("n", AttributeValue::N(next.n.to_string()))
        .send()
        .await;
    if let Err(e) = put {
        warn!(repo = %full, error = %aws_sdk_dynamodb::error::DisplayErrorContext(e), "Could not keep the usual check time");
    }
}
