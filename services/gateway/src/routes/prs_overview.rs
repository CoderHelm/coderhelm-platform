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

use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use axum::{
    extract::{Query, State},
    http::StatusCode,
    Extension, Json,
};
use common::pr_history::{self, Backfill, History, Snapshot};
use common::pr_overview::{self, Input, Open, Sla};
use common::pr_view;
use serde::Deserialize;
use serde_json::{json, Value};
use tracing::{error, warn};

use super::prs::{items_under, read_all};
use super::run_checks::{read_key, TtlCache};
use crate::models::Claims;
use crate::AppState;

/// How long one scope's overview is reused (the page polls every minute).
const OVERVIEW_TTL: Duration = Duration::from_secs(60);
/// Most repositories whose own snapshots are read for sparklines and ranges.
const MAX_REPO_SNAPS: usize = 30;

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

fn day(t: i64) -> String {
    chrono::DateTime::from_timestamp(t, 0)
        .map(|d| d.format("%Y-%m-%d").to_string())
        .unwrap_or_default()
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
    let table = &state.config.settings_table_name;
    let (data, mut sources) = read_all(&state, team_id).await?;
    let (items, joins) = (&data.0, &data.1);
    let recs = pr_view::records_of(team_id, items);
    let rows = pr_view::rows(team_id, items, joins, None, now);
    let open: Vec<Open> = recs
        .into_iter()
        .filter(|r| r.is_open())
        .filter_map(|rec| {
            let k = format!("{}#{}", rec.repo, rec.number);
            let row = rows
                .iter()
                .find(|r| r.key.eq_ignore_ascii_case(&k))?
                .clone();
            Some(Open { rec, row })
        })
        .collect();

    let hist: Vec<History> = match pr_history::all_since(
        &state.dynamo,
        table,
        team_id,
        now - pr_history::HISTORY_KEEP_SECS,
    )
    .await
    {
        Ok(h) => h,
        Err(e) => {
            warn!(team_id, error = %e, "Overview: history not read");
            sources.push(json!({"name": "history", "read": "failed", "detail": "merged and closed pull requests couldn't be read; numbers that need them say so"}));
            Vec::new()
        }
    };
    let org_scope = repo
        .as_deref()
        .and_then(|r| r.split('/').next())
        .map(str::to_string)
        .or(org.clone())
        .or_else(|| open.first().map(|o| o.rec.org().to_string()))
        .unwrap_or_default();
    let scope = repo.clone().unwrap_or_else(|| org_scope.clone());
    let since_day = day(now - 63 * 86_400);
    let snaps: Vec<Snapshot> = if scope.is_empty() {
        Vec::new()
    } else {
        pr_history::snapshots_of(&state.dynamo, table, team_id, &scope, &since_day)
            .await
            .unwrap_or_else(|e| {
                warn!(team_id, error = %e, "Overview: snapshots not read");
                Vec::new()
            })
    };
    // Each repository's own snapshots, for its sparkline and 8-week range:
    // the busiest first, bounded.
    let mut busy: BTreeMap<String, usize> = BTreeMap::new();
    for o in &open {
        if repo
            .as_deref()
            .is_none_or(|r| o.rec.repo.eq_ignore_ascii_case(r))
            && (org_scope.is_empty() || o.rec.org().eq_ignore_ascii_case(&org_scope))
        {
            *busy.entry(o.rec.repo.clone()).or_default() += 1;
        }
    }
    let mut names: Vec<(String, usize)> = busy.into_iter().collect();
    names.sort_by_key(|b| std::cmp::Reverse(b.1));
    let reads = names.iter().take(MAX_REPO_SNAPS).map(|(n, _)| {
        let n = n.clone();
        let st = state.clone();
        let since = since_day.clone();
        let team = team_id.to_string();
        async move {
            let t = st.config.settings_table_name.clone();
            let s = pr_history::snapshots_of(&st.dynamo, &t, &team, &n, &since)
                .await
                .unwrap_or_default();
            (n, s)
        }
    });
    let repo_snaps: BTreeMap<String, Vec<Snapshot>> =
        futures::future::join_all(reads).await.into_iter().collect();
    let backfill: Vec<Backfill> =
        match items_under(&state, team_id, pr_history::BACKFILL_PREFIX).await {
            Ok(items) => items
                .iter()
                .filter(|i| {
                    i.get("pk").and_then(|v| v.as_s().ok()).map(String::as_str) == Some(team_id)
                })
                .filter_map(|i| i.get("doc").and_then(|v| v.as_s().ok()))
                .filter_map(|d| serde_json::from_str(d).ok())
                .collect(),
            Err(e) => {
                error!(team_id, error = %e, "Overview: backfill progress not read");
                Vec::new()
            }
        };

    let mut out = pr_overview::build(&Input {
        open: &open,
        hist: &hist,
        snaps: &snaps,
        repo_snaps: &repo_snaps,
        backfill: &backfill,
        org: if org_scope.is_empty() {
            None
        } else {
            Some(org_scope.as_str())
        },
        repo: repo.as_deref(),
        window_days: days,
        sla: Sla::default(),
        now,
    });
    let mut orgs: Vec<String> = open.iter().map(|o| o.rec.org().to_string()).collect();
    orgs.sort();
    orgs.dedup();
    out["scope"]["orgs"] = json!(orgs);
    out["synced_at"] = json!(open
        .iter()
        .map(|o| o.rec.synced_at.max(o.rec.event_at))
        .filter(|t| *t > 0)
        .min()
        .and_then(pr_view::rfc3339));
    out["sources"] = json!(sources);
    let out = Arc::new(out);
    OVERVIEW.put(key, out.clone(), OVERVIEW_TTL, at);
    let mut out = (*out).clone();
    out["first_read"] = first;
    Ok(Json(out))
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
