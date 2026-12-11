use axum::{extract::State, http::StatusCode, Extension, Json};
use serde_json::{json, Value};
use std::sync::Arc;
use tracing::error;

use crate::models::Claims;
use crate::AppState;

fn attr_s(val: &str) -> aws_sdk_dynamodb::types::AttributeValue {
    aws_sdk_dynamodb::types::AttributeValue::S(val.to_string())
}

/// GET /api/banners — fetch active notification banners (global + team-specific),
/// and for admins and owners one more while a daily limit pauses automatic
/// work today ([`daily_limit_banner`]).
///
/// DynamoDB schema (main table):
///   Global:     pk=BANNER#GLOBAL,       sk=<banner_id>
///   Per-team: pk=BANNER#<team_id>,  sk=<banner_id>
///
/// Item attributes: message, banner_type (info|warning|error), dismissible,
///   link_text, link_url, starts_at, expires_at, created_at, active
pub async fn list_banners(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    let now = chrono::Utc::now().to_rfc3339();

    // Fetch global banners
    let global = state
        .dynamo
        .query()
        .table_name(&state.config.banners_table_name)
        .key_condition_expression("pk = :pk")
        .filter_expression("active = :t")
        .expression_attribute_values(":pk", attr_s("BANNER#GLOBAL"))
        .expression_attribute_values(":t", attr_s("true"))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to query global banners: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    // Fetch team-specific banners
    let team = state
        .dynamo
        .query()
        .table_name(&state.config.banners_table_name)
        .key_condition_expression("pk = :pk")
        .filter_expression("active = :t")
        .expression_attribute_values(":pk", attr_s(&format!("BANNER#{}", claims.team_id)))
        .expression_attribute_values(":t", attr_s("true"))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to query team banners: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let mut banners: Vec<Value> = Vec::new();

    for item in global.items().iter().chain(team.items().iter()) {
        // Skip expired banners
        if let Some(expires) = item
            .get("expires_at")
            .and_then(|v| v.as_s().ok())
            .filter(|s| !s.is_empty())
        {
            if expires.as_str() < now.as_str() {
                continue;
            }
        }
        // Skip banners that haven't started yet
        if let Some(starts) = item
            .get("starts_at")
            .and_then(|v| v.as_s().ok())
            .filter(|s| !s.is_empty())
        {
            if starts.as_str() > now.as_str() {
                continue;
            }
        }

        let banner_id = item
            .get("sk")
            .and_then(|v| v.as_s().ok())
            .map_or("unknown", |v| v.as_str());

        banners.push(json!({
            "id": banner_id,
            "message": item.get("message").and_then(|v| v.as_s().ok()),
            "type": item.get("banner_type").and_then(|v| v.as_s().ok()).map_or("info", |v| v.as_str()),
            "dismissible": item.get("dismissible").and_then(|v| v.as_s().ok()).map(|v| v == "true").unwrap_or(true),
            "link_text": item.get("link_text").and_then(|v| v.as_s().ok()),
            "link_url": item.get("link_url").and_then(|v| v.as_s().ok()),
        }));
    }

    if claims.role_level() >= 3 {
        banners.extend(daily_limit_banner(&claims.team_id).await);
    }

    Ok(Json(json!({ "banners": banners })))
}

/// The banner for a daily limit that pauses automatic work right now, read
/// through the same cached check every model call asks
/// (`common::usage::feature_refusal`), so it costs no more reads per page.
async fn daily_limit_banner(team: &str) -> Option<Value> {
    let mut refusals = Vec::new();
    for f in common::token_watch::limited_features() {
        if let Some(why) = common::usage::feature_refusal(team, f).await {
            refusals.push(why);
        }
    }
    let day = chrono::Utc::now().format("%Y-%m-%d").to_string();
    daily_banner(&refusals, &day)
}

/// The banner's words for today's refusals (pure): the team's limit, one
/// feature, or several; a feature turned off is a choice, not news.
pub fn daily_banner(refusals: &[String], day: &str) -> Option<Value> {
    use common::token_watch::{read_refusal, who, TEAM};
    let held: Vec<common::token_watch::DayRefusal> = refusals
        .iter()
        .filter_map(|r| read_refusal(r))
        .filter(|r| r.limit_usd.is_some())
        .collect();
    let team = who(TEAM);
    let message = if held.iter().any(|r| r.who == team) {
        "The team's daily limit is reached, so automatic work is paused until 00:00 UTC. Chat isn't paused.".to_string()
    } else {
        let mut names: Vec<&str> = held.iter().map(|r| r.who.as_str()).collect();
        names.dedup();
        match names.as_slice() {
            [] => return None,
            [one] => format!(
                "{one} reached its daily limit, so its automatic work is paused until 00:00 UTC. Chat isn't paused."
            ),
            many => format!(
                "{} features reached their daily limits ({}), so their automatic work is paused until 00:00 UTC. Chat isn't paused.",
                many.len(),
                many.join(", ")
            ),
        }
    };
    Some(json!({
        "id": format!("daily-limit-{day}"),
        "message": message,
        "type": "warning",
        "dismissible": true,
        "link_text": "Daily limits",
        "link_url": "/settings/budget#daily-limits",
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::token_watch::{off_text, refusal_text, who, TEAM};

    #[test]
    fn a_daily_limit_that_pauses_work_is_one_banner_for_the_day() {
        assert_eq!(daily_banner(&[], "2026-12-10"), None);
        // A feature turned off is the team's own choice, not news.
        assert_eq!(daily_banner(&[off_text("PR reviews")], "2026-12-10"), None);
        let one = daily_banner(&[refusal_text("App map", 8.0)], "2026-12-10").unwrap();
        assert_eq!(one["id"], "daily-limit-2026-12-10");
        assert_eq!(
            one["message"],
            "App map reached its daily limit, so its automatic work is paused until 00:00 UTC. Chat isn't paused."
        );
        assert_eq!(one["link_url"], "/settings/budget#daily-limits");
        let two = daily_banner(
            &[
                refusal_text("App map", 8.0),
                refusal_text("PR reviews", 30.0),
            ],
            "2026-12-10",
        )
        .unwrap();
        assert!(two["message"]
            .as_str()
            .unwrap()
            .starts_with("2 features reached their daily limits (App map, PR reviews)"));
        // The team's limit says so once, whatever each feature says.
        let team = refusal_text(&who(TEAM), 60.0);
        let all = daily_banner(&[team.clone(), team], "2026-12-10").unwrap();
        assert!(all["message"]
            .as_str()
            .unwrap()
            .starts_with("The team's daily limit is reached"));
    }
}
