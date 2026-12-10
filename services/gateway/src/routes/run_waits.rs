//! The team's open waits, oldest first: every finished run still waiting on
//! a conflict, a review asking for changes, a person's approval or an
//! unanswered question, with what happens next
//! (`common::wait_deadline`). Admins and owners only: it is where the team
//! looks to see what nobody has moved.

use std::sync::Arc;

use axum::{extract::State, http::StatusCode, Extension, Json};
use common::wait_deadline::{self as wd, OpenWait};
use serde::Serialize;

use crate::models::Claims;
use crate::AppState;

fn attr_s(v: &str) -> aws_sdk_dynamodb::types::AttributeValue {
    aws_sdk_dynamodb::types::AttributeValue::S(v.to_string())
}

/// The status a run waits on a question in, read here to find waits (never written).
const ASKING: &str = "needs_input";

/// The most runs read for one list.
const READ_LIMIT: usize = 5000;

#[derive(Serialize)]
pub struct OpenWaits {
    pub waits: Vec<OpenWait>,
    /// The last nightly replay of this install's own overdue runs through
    /// the current wait rules (kept in the install); `None` before the first.
    pub replay: Option<common::wait_replay::ReplayResult>,
}

/// The settings record the worker keeps the replay result in.
const REPLAY_SK: &str = "WAIT_REPLAY";

fn s(
    item: &std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>,
    k: &str,
) -> String {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

/// One run's open wait, when it has one.
pub fn open_wait_of(
    item: &std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>,
    now: i64,
) -> Option<OpenWait> {
    let code = wd::code_of(&s(item, "status"), &s(item, common::merge_standing::FIELD))?;
    let prev = wd::Escalation::from_json(&s(item, wd::FIELD));
    let mut esc = wd::track(prev.as_ref(), &code, now);
    if prev.as_ref().map(|p| p.code.as_str()) != Some(code.as_str()) {
        if let Ok(t) = chrono::DateTime::parse_from_rfc3339(&s(item, "updated_at")) {
            esc.since = t.timestamp().min(now);
        }
    }
    let pr = s(item, "pr_number").parse().unwrap_or(0);
    Some(OpenWait {
        run_id: s(item, "run_id"),
        title: s(item, "title"),
        repo: s(item, "repo"),
        pr_number: pr,
        what: wd::what_words(&code).to_string(),
        why: common::merge_standing::Standing::from_json(&s(item, common::merge_standing::FIELD))
            .map(|st| st.text)
            .unwrap_or_default(),
        until: esc.since + wd::deadline_secs(&code).unwrap_or(0),
        since: esc.since,
        next: wd::next_words(&esc, now),
        code,
    })
}

/// GET /api/runs/waits
pub async fn list_open_waits(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<OpenWaits>, StatusCode> {
    if claims.role_level() < 3 {
        return Err(StatusCode::FORBIDDEN);
    }
    let now = chrono::Utc::now().timestamp();
    let mut waits = Vec::new();
    let mut read = 0;
    let mut start = None;
    loop {
        let out = state
            .dynamo
            .query()
            .table_name(&state.config.runs_table_name)
            .key_condition_expression("team_id = :t")
            .filter_expression("attribute_exists(merge_standing) OR #s = :ni")
            .expression_attribute_names("#s", "status")
            .expression_attribute_values(":t", attr_s(&claims.team_id))
            .expression_attribute_values(":ni", attr_s(ASKING))
            .set_exclusive_start_key(start.take())
            .send()
            .await
            .map_err(|e| {
                tracing::error!("Failed to read the team's waits: {e}");
                StatusCode::INTERNAL_SERVER_ERROR
            })?;
        read += out.items().len();
        waits.extend(out.items().iter().filter_map(|i| open_wait_of(i, now)));
        start = out.last_evaluated_key().cloned();
        if start.is_none() || read >= READ_LIMIT {
            break;
        }
    }
    let replay = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&claims.team_id))
        .key("sk", attr_s(REPLAY_SK))
        .send()
        .await
        .ok()
        .and_then(|o| o.item().map(|i| s(i, "result")))
        .and_then(|j| common::wait_replay::ReplayResult::from_json(&j));
    Ok(Json(OpenWaits {
        waits: wd::oldest_first(waits),
        replay,
    }))
}
