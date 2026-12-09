//! "Where tokens went": today and the last 7 days by feature and by the
//! runs and pull requests that spent, with what is repeated or unattributed
//! first; and the admin's controls over the daily ceilings (set, clear,
//! resume). Reads the day and hour rows every model call writes
//! (`common::usage`, `common::token_watch`).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use aws_sdk_dynamodb::types::{AttributeValue as V, KeysAndAttributes};
use axum::{extract::State, http::StatusCode, Extension, Json};
use common::token_watch as tw;
use serde_json::{json, Value};
use tracing::error;

use crate::models::Claims;
use crate::AppState;

/// A subject that spent on this many separate days of the week is repeated
/// work (the same run or pull request again and again).
const REPEATED_DAYS: usize = 3;

type Item = HashMap<String, V>;

/// The per-feature rows of the response: spend, calls, usual day, ceiling,
/// pause. `unattributed` is the spend with no feature.
fn feature_rows(
    spend: &BTreeMap<String, tw::Spend>,
    days: f64,
    past: &[BTreeMap<String, tw::Spend>],
    settings: &tw::WatchSettings,
    today: &str,
    unattributed: f64,
) -> Vec<Value> {
    let mut rows: Vec<Value> = spend
        .iter()
        .map(|(f, s)| {
            let usual = tw::feature_day_median(past, f);
            let ceiling = tw::ceiling_usd(settings.ceilings.get(f).copied(), usual);
            let paused = settings
                .refusal(f, today, if days <= 1.0 { s.usd } else { 0.0 }, usual)
                .is_some();
            let flagged = days <= 1.0 && tw::day_flagged(s.usd, usual);
            json!({
                "feature": f,
                "usd": round(s.usd),
                "calls": s.calls,
                "usual_day_usd": round(usual),
                "ceiling_usd": round(ceiling),
                "own_ceiling": settings.ceilings.contains_key(f),
                "pausable": tw::pausable(f),
                "paused": paused,
                "flagged": flagged,
                "unattributed": f == "other" && unattributed > 0.0,
            })
        })
        .collect();
    // Unattributed first, then paused, then flagged, then the biggest.
    rows.sort_by(|a, b| {
        let key = |v: &Value| {
            (
                !v["unattributed"].as_bool().unwrap_or(false),
                !v["paused"].as_bool().unwrap_or(false),
                !v["flagged"].as_bool().unwrap_or(false),
            )
        };
        key(a).cmp(&key(b)).then(
            b["usd"]
                .as_f64()
                .partial_cmp(&a["usd"].as_f64())
                .unwrap_or(std::cmp::Ordering::Equal),
        )
    });
    rows
}

fn round(x: f64) -> f64 {
    (x * 100.0).round() / 100.0
}

/// GET /api/usage/where
pub async fn get_where(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    let team = &claims.team_id;
    let now = chrono::Utc::now();
    let today = now.format("%Y-%m-%d").to_string();
    let analytics = &state.config.analytics_table_name;
    let settings = tw::load_settings(&state.dynamo, &state.config.settings_table_name, team).await;

    // Today and the six days before, plus the 14 before those as the usual.
    let mut days: Vec<BTreeMap<String, tw::Spend>> = Vec::new();
    let mut unattributed_by_day: Vec<f64> = Vec::new();
    for back in 0..(7 + tw::BASELINE_DAYS as i64) {
        let d = (now - chrono::Duration::days(back))
            .format("%Y-%m-%d")
            .to_string();
        let item = state
            .dynamo
            .get_item()
            .table_name(analytics)
            .key("team_id", V::S(team.clone()))
            .key("period", V::S(format!("DAY#{d}")))
            .send()
            .await
            .map_err(|e| {
                error!("Failed to read a usage day: {e}");
                StatusCode::INTERNAL_SERVER_ERROR
            })?
            .item;
        unattributed_by_day.push(
            item.as_ref()
                .and_then(|i| i.get(common::usage::UNATTRIBUTED_COST))
                .and_then(|v| v.as_n().ok())
                .and_then(|n| n.parse::<f64>().ok())
                .unwrap_or(0.0),
        );
        days.push(tw::by_feature(item.as_ref()));
    }
    let past_for_today: Vec<_> = days[1..=tw::BASELINE_DAYS].to_vec();
    let mut week: BTreeMap<String, tw::Spend> = BTreeMap::new();
    for d in days.iter().take(7) {
        for (f, s) in d {
            let e = week.entry(f.clone()).or_default();
            e.usd += s.usd;
            e.calls += s.calls;
        }
    }

    // Who spent: the hour rows of the last 7 days, in batches of 100.
    let mut keys: Vec<String> = Vec::new();
    for h in 0..(7 * 24) {
        keys.push(common::usage::hour_period(now - chrono::Duration::hours(h)));
    }
    let mut hour_items: Vec<(String, Item)> = Vec::new();
    for chunk in keys.chunks(100) {
        let ks: Vec<Item> = chunk
            .iter()
            .map(|p| {
                HashMap::from([
                    ("team_id".to_string(), V::S(team.clone())),
                    ("period".to_string(), V::S(p.clone())),
                ])
            })
            .collect();
        let req = KeysAndAttributes::builder()
            .set_keys(Some(ks))
            .build()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        if let Ok(out) = state
            .dynamo
            .batch_get_item()
            .request_items(analytics, req)
            .send()
            .await
        {
            for it in out
                .responses
                .and_then(|mut r| r.remove(analytics.as_str()))
                .unwrap_or_default()
            {
                let p = it
                    .get("period")
                    .and_then(|v| v.as_s().ok())
                    .cloned()
                    .unwrap_or_default();
                hour_items.push((p, it));
            }
        }
    }
    let mut top_today: BTreeMap<(String, String), (f64, u64)> = BTreeMap::new();
    let mut top_week: BTreeMap<(String, String), (f64, u64)> = BTreeMap::new();
    let mut days_seen: BTreeMap<(String, String), std::collections::BTreeSet<String>> =
        BTreeMap::new();
    for (period, item) in &hour_items {
        let day = period
            .trim_start_matches("HOUR#")
            .split('T')
            .next()
            .unwrap_or("")
            .to_string();
        for f in tw::by_feature(Some(item)).keys() {
            for (subject, usd, calls) in tw::top_subjects(Some(item), f, usize::MAX) {
                let k = (f.clone(), subject);
                days_seen.entry(k.clone()).or_default().insert(day.clone());
                let w = top_week.entry(k.clone()).or_default();
                w.0 += usd;
                w.1 += calls;
                if day == today {
                    let t = top_today.entry(k).or_default();
                    t.0 += usd;
                    t.1 += calls;
                }
            }
        }
    }
    let list = |m: &BTreeMap<(String, String), (f64, u64)>| -> Vec<Value> {
        let mut v: Vec<_> = m.iter().collect();
        v.sort_by(|a, b| {
            b.1 .0
                .partial_cmp(&a.1 .0)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        v.into_iter()
            .take(10)
            .map(|((f, s), (usd, calls))| {
                json!({
                    "feature": f, "subject": tw::subject_label(s), "usd": round(*usd),
                    "calls": calls,
                    "repeated": days_seen.get(&(f.clone(), s.clone())).map(|d| d.len()).unwrap_or(0) >= REPEATED_DAYS,
                })
            })
            .collect()
    };
    let repeated: Vec<Value> = list(&top_week)
        .into_iter()
        .filter(|v| v["repeated"].as_bool().unwrap_or(false))
        .collect();

    Ok(Json(json!({
        "day": today,
        "today": feature_rows(&days[0], 1.0, &past_for_today, &settings, &today, unattributed_by_day[0]),
        "week": feature_rows(&week, 7.0, &past_for_today, &settings, &today, unattributed_by_day.iter().take(7).sum()),
        "unattributed_today_usd": round(unattributed_by_day[0]),
        "unattributed_week_usd": round(unattributed_by_day.iter().take(7).sum()),
        "top_today": list(&top_today),
        "top_week": list(&top_week),
        "repeated": repeated,
        "hourly_rows": hour_items.len(),
    })))
}

/// PUT /api/usage/watch: `{feature, ceiling_usd: number | null}` sets or
/// clears a ceiling; `{feature, resume: true}` resumes a paused feature for
/// the rest of the UTC day. Admins and owners only.
pub async fn put_watch(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<Value>,
) -> Result<StatusCode, StatusCode> {
    claims.require_role(3)?;
    let feature = body["feature"].as_str().ok_or(StatusCode::BAD_REQUEST)?;
    if !tw::pausable(feature) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let table = &state.config.settings_table_name;
    if body["resume"].as_bool() == Some(true) {
        let day = chrono::Utc::now().format("%Y-%m-%d").to_string();
        tw::resume(&state.dynamo, table, &claims.team_id, feature, &day)
            .await
            .map_err(|e| {
                error!("Failed to resume a feature: {e}");
                StatusCode::INTERNAL_SERVER_ERROR
            })?;
        return Ok(StatusCode::OK);
    }
    let usd = match body.get("ceiling_usd") {
        Some(Value::Null) => None,
        Some(v) => match v.as_f64() {
            Some(n) if n > 0.0 && n < 100_000.0 => Some(n),
            _ => return Err(StatusCode::BAD_REQUEST),
        },
        None => return Err(StatusCode::BAD_REQUEST),
    };
    tw::set_ceiling(&state.dynamo, table, &claims.team_id, feature, usd)
        .await
        .map_err(|e| {
            error!("Failed to set a ceiling: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    Ok(StatusCode::OK)
}
