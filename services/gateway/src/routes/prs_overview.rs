//! `GET /api/prs/overview?org=&repo=&window=` — the org's pull requests in
//! one answer (`common::pr_overview::build`): the written summary, the stage
//! strip, the aging dots, each repository's health, the stale, failure,
//! review and security panels, this week's events and CoderHelm's slice.
//!
//! Every pull request in the team's repositories counts: people's,
//! CoderHelm's and other bots'. The team is the session's, never a
//! parameter; every read is keyed by it (records, history, snapshots,
//! backfill progress). The short cache is keyed by the installation, the
//! team and the scope.

use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use axum::{
    extract::{Query, State},
    http::StatusCode,
    Extension, Json,
};
use common::pr_overview;
use serde::Deserialize;
use serde_json::{json, Value};
use tracing::error;

use super::prs::read_all;
use super::run_checks::{read_key, TtlCache};
use crate::models::Claims;
use crate::AppState;

/// How long one scope's overview is reused (the page polls every minute).
const OVERVIEW_TTL: Duration = Duration::from_secs(60);

/// The built overview, keyed by
/// `read_key(installation_id, "prs_overview#<team>#<org>#<repo>#<window>")`.
static OVERVIEW: LazyLock<TtlCache<Arc<Value>>> = LazyLock::new(TtlCache::new);

#[derive(Deserialize, Default)]
pub struct OverviewQuery {
    org: Option<String>,
    repo: Option<String>,
    window: Option<String>,
}

fn clean(v: Option<String>) -> Option<String> {
    v.map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
}

/// Pure: the scope and window, or 400 for anything outside them.
pub fn scope_of(q: OverviewQuery) -> Result<(Option<String>, Option<String>, i64), StatusCode> {
    let org = clean(q.org);
    if let Some(o) = &org {
        if o.len() > 100
            || !o
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.')
        {
            return Err(StatusCode::BAD_REQUEST);
        }
    }
    let repo = clean(q.repo);
    if let Some(r) = &repo {
        super::reviewer::validate_repo(r)?;
    }
    let days =
        pr_overview::window_days(clean(q.window).as_deref()).ok_or(StatusCode::BAD_REQUEST)?;
    Ok((org, repo, days))
}

/// GET /api/prs/overview — computed facts only; what isn't stored yet is
/// null and named in `missing`.
pub async fn get_overview(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<OverviewQuery>,
) -> Result<Json<Value>, StatusCode> {
    let (org, repo, days) = scope_of(q)?;
    let team_id = claims.team_id.as_str();
    let installation_id = super::api::get_team_installation_id(&state, team_id)
        .await
        .unwrap_or(0);
    let key = read_key(
        installation_id,
        &format!(
            "prs_overview#{team_id}#{}#{}#{days}",
            org.as_deref().unwrap_or(""),
            repo.as_deref().unwrap_or("")
        ),
    );
    let at = Instant::now();
    // Outside the cache: the first read is asked, and its progress shown, on
    // every visit.
    let first = super::prs::first_read(&state, team_id).await;
    if let Some(hit) = OVERVIEW.get(&key, at) {
        let mut out = (*hit).clone();
        out["first_read"] = first;
        return Ok(Json(out));
    }

    let now = chrono::Utc::now().timestamp();
    let (data, sources) = read_all(&state, team_id).await?;
    let out = common::pr_overview_read::read(
        &super::prs::tables(&state),
        team_id,
        org.as_deref(),
        repo.as_deref(),
        days,
        now,
        Some((&data.0, &data.1, sources)),
    )
    .await
    .map_err(|e| {
        error!(team_id, error = %e, "Overview not read");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    let out = Arc::new(out);
    OVERVIEW.put(key, out.clone(), OVERVIEW_TTL, at);
    let mut out = (*out).clone();
    out["first_read"] = first;
    Ok(Json(out))
}

/// GET /api/prs/settings — the team's sensitive paths, security deadlines,
/// digest and nudges (everything that reaches people off by default).
pub async fn get_settings(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    let s = common::pr_settings::load(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
    )
    .await
    .map_err(|e| {
        error!(team_id = %claims.team_id, error = %e, "Pull request settings not read");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    Ok(Json(json!({
        "settings": s,
        "default_sensitive": common::pr_settings::DEFAULT_SENSITIVE,
    })))
}

/// PUT /api/prs/settings — an admin's change; the whole document, checked.
pub async fn put_settings(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<common::pr_settings::PrSettings>,
) -> Result<Json<Value>, StatusCode> {
    claims.require_role(3)?;
    let mut s = body
        .validated()
        .map_err(|_| StatusCode::UNPROCESSABLE_ENTITY)?;
    s.updated_at = chrono::Utc::now().timestamp();
    s.updated_by = claims
        .github_login
        .clone()
        .unwrap_or_else(|| claims.email.clone());
    common::pr_settings::save(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
        &s,
    )
    .await
    .map_err(|e| {
        error!(team_id = %claims.team_id, error = %e, "Pull request settings not written");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    // The next read rebuilds the overview with the new settings.
    Ok(Json(json!({"settings": s})))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_scope_takes_only_its_own_words() {
        let q = |org: Option<&str>, repo: Option<&str>, w: Option<&str>| OverviewQuery {
            org: org.map(Into::into),
            repo: repo.map(Into::into),
            window: w.map(Into::into),
        };
        assert_eq!(scope_of(q(Some("acme"), None, None)).unwrap().2, 7);
        assert_eq!(
            scope_of(q(None, Some("acme/web"), Some("28d"))).unwrap().2,
            28
        );
        assert!(scope_of(q(Some("acme corp"), None, None)).is_err());
        assert!(scope_of(q(None, Some("acme/../web"), None)).is_err());
        assert!(scope_of(q(None, None, Some("1y"))).is_err());
    }

    #[test]
    fn the_lists_drill_down_takes_a_stage_or_a_percentile() {
        use super::super::prs::drill_of;
        let w = |s: &str| Some(s.to_string());
        assert_eq!(
            drill_of(w("first_review"), None).unwrap(),
            (w("first_review"), None)
        );
        assert_eq!(drill_of(None, w("p85")).unwrap(), (None, Some(85)));
        assert_eq!(drill_of(None, w("p95")).unwrap().1, Some(95));
        assert!(drill_of(w("everything"), None).is_err());
        assert!(drill_of(None, w("p99")).is_err());
    }
}
