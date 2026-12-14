//! GET /api/admin/site-traffic: visits to coderhelm.com and the docs, for
//! the dashboard's Admin, Site traffic page. Platform admins only, hosted
//! deployment only (middleware::hosted_only).
//!
//! The counts are made in the CoderHelm/coderhelm repository: CloudFront's
//! access logs for both sites land in a private bucket, and a job there
//! writes `counts/summary.json` every 15 minutes (infra/lambda/site-traffic).
//! This reads that one file and passes it on. The file holds counts only;
//! the gateway may read nothing else in that bucket (infra/lib/api-stack.ts).

use std::sync::Arc;

use axum::{extract::State, http::StatusCode, Extension, Json};
use serde_json::{json, Value};
use tracing::warn;

use super::api::is_platform_admin;
use crate::models::Claims;
use crate::AppState;

/// The bucket the counts are in; unset on every deployment but the hosted one.
pub const BUCKET_ENV: &str = "SITE_TRAFFIC_BUCKET";
pub const SUMMARY_KEY: &str = "counts/summary.json";
/// The summary is a few tens of KB; anything far bigger is not ours.
const MAX_BYTES: usize = 2 * 1024 * 1024;

fn bucket() -> Option<String> {
    std::env::var(BUCKET_ENV)
        .ok()
        .filter(|b| !b.trim().is_empty())
}

/// What the page gets: whether counting is set up here, and the summary
/// (null until the first count).
fn reply(configured: bool, summary: Option<Value>) -> Value {
    json!({ "configured": configured, "summary": summary })
}

/// The summary as JSON, if it is an object of the shape the page reads.
fn parse_summary(bytes: &[u8]) -> Option<Value> {
    if bytes.len() > MAX_BYTES {
        return None;
    }
    let v: Value = serde_json::from_slice(bytes).ok()?;
    (v.get("days").map(Value::is_array) == Some(true) && v.get("last_hour").is_some()).then_some(v)
}

pub async fn site_traffic(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    if !is_platform_admin(&claims) {
        return Err(StatusCode::FORBIDDEN);
    }
    let Some(bucket) = bucket() else {
        return Ok(Json(reply(false, None)));
    };
    let out = match state
        .s3
        .get_object()
        .bucket(&bucket)
        .key(SUMMARY_KEY)
        .send()
        .await
    {
        Ok(out) => out,
        Err(e) => {
            if e.as_service_error().map(|s| s.is_no_such_key()) == Some(true) {
                return Ok(Json(reply(true, None)));
            }
            warn!(error = %e, "Couldn't read the site traffic summary");
            return Err(StatusCode::BAD_GATEWAY);
        }
    };
    let bytes = out.body.collect().await.map_err(|e| {
        warn!(error = %e, "Couldn't read the site traffic summary body");
        StatusCode::BAD_GATEWAY
    })?;
    match parse_summary(&bytes.into_bytes()) {
        Some(summary) => Ok(Json(reply(true, Some(summary)))),
        None => {
            warn!("The site traffic summary is not in the expected shape");
            Err(StatusCode::BAD_GATEWAY)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_summary_passes_through_and_anything_else_does_not() {
        let ok =
            br#"{"version":1,"days":[{"date":"2026-01-06","sites":{}}],"last_hour":{"sites":{}}}"#;
        assert_eq!(parse_summary(ok).unwrap()["days"][0]["date"], "2026-01-06");
        assert!(parse_summary(b"not json").is_none());
        assert!(parse_summary(br#"{"days":{}}"#).is_none());
        assert!(parse_summary(br#"{"days":[]}"#).is_none());
        assert!(parse_summary(&vec![b' '; MAX_BYTES + 1]).is_none());
    }

    #[test]
    fn the_reply_says_whether_counting_is_set_up() {
        assert_eq!(
            reply(false, None),
            json!({ "configured": false, "summary": null })
        );
        assert_eq!(
            reply(true, Some(json!({ "days": [] }))),
            json!({ "configured": true, "summary": { "days": [] } })
        );
    }

    #[test]
    fn the_handler_refuses_anyone_but_the_platform_admin_first() {
        let src = include_str!("site_traffic.rs");
        let body = &src[src.find("pub async fn site_traffic(").unwrap()..];
        let body = &body[body.find("{\n").unwrap()..];
        let first = body
            .lines()
            .map(str::trim)
            .find(|l| !l.is_empty() && *l != "{")
            .unwrap();
        assert_eq!(first, "if !is_platform_admin(&claims) {");
    }
}
