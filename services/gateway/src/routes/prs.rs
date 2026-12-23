//! The pull requests view: every open pull request in the team's
//! repositories, where it is, who worked on it, its one state, and what it
//! needs next from whom.
//!
//! - [`on_webhook`] writes each pull request's record
//!   (`common::pr_record`) from the GitHub events the gateway already
//!   receives, for every pull request, not only CoderHelm's.
//! - `GET /api/prs` ([`list_prs`]) and `GET /api/prs/detail`
//!   ([`get_pr`]) read the team's records, join CoderHelm's runs and its
//!   reviewer's records, and decide each one's state with
//!   `common::pr_needs::decide`, the same function the merge gates use.
//!
//! The team is the session's, never a parameter; every read is keyed by it,
//! and the rows keep only records whose key is the team's
//! (`common::pr_view::records_of`). The short cache is keyed by the
//! installation and the team.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use aws_sdk_dynamodb::types::AttributeValue;
use axum::{
    extract::{Query, State},
    http::StatusCode,
    Extension, Json,
};
pub use common::pr_overview_read::{review_joins, run_join};
use common::pr_record::{self, Item, Pointer, PrRecord};
use common::pr_view::{self, Joins, RunJoin};
use serde::Deserialize;
use serde_json::{json, Value};
use tracing::{error, warn};

use super::run_checks::{read_key, TtlCache};
use crate::models::Claims;
use crate::AppState;

/// How long one team's read is reused (the page polls while visible).
const LIST_TTL: Duration = Duration::from_secs(10);

/// One team's records, what is joined to them, and how each source read
/// (a cache hit says the same as the read it keeps).
type Snapshot = Arc<(Vec<Item>, Joins, Vec<Value>)>;

/// The team's records and joins as last read, keyed by
/// `read_key(installation_id, "prs#<team>")`.
static LIST: LazyLock<TtlCache<Snapshot>> = LazyLock::new(TtlCache::new);

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

// ─── The writer ─────────────────────────────────────────────────────────────

/// Every pull request event updates its pull request's record: people's
/// pull requests as much as CoderHelm's. Never fails the webhook; a write
/// that can't land is logged, and the sync reads the pull request again.
pub async fn on_webhook(state: &AppState, team_id: &str, event_type: &str, payload: &Value) {
    let repo = payload["repository"]["full_name"].as_str().unwrap_or("");
    if repo.is_empty() || team_id.is_empty() {
        return;
    }
    let table = &state.config.settings_table_name;
    // The default branch's CI and every job's wait for a runner: its own
    // record, whatever pull request the event belongs to.
    if matches!(
        event_type,
        "check_run" | "check_suite" | "status" | "workflow_job"
    ) && common::pr_ci::may_change(event_type, payload)
    {
        let t = now();
        if let Err(e) = common::pr_ci::update(&state.dynamo, table, team_id, repo, |m| {
            m.apply_event(event_type, payload, t)
        })
        .await
        {
            warn!(repo, event_type, error = %e, "Default-branch CI record not written");
        }
    }
    if event_type == "workflow_job" {
        return;
    }
    let numbers = match pr_record::event_prs(event_type, payload) {
        Some(n) => n,
        None => {
            let sk = match event_type {
                "status" => payload["sha"]
                    .as_str()
                    .map(|sha| pr_record::pointer_sk(Pointer::Head, repo, sha)),
                "push" => payload["ref"]
                    .as_str()
                    .and_then(|r| r.strip_prefix("refs/heads/"))
                    .map(|b| pr_record::pointer_sk(Pointer::Ref, repo, b)),
                _ => None,
            };
            if event_type == "push" {
                base_push(state, team_id, repo, payload).await;
            }
            let Some(sk) = sk else { return };
            match pr_record::pointed(&state.dynamo, table, team_id, &sk).await {
                Ok(Some(n)) => vec![n],
                Ok(None) => return,
                Err(e) => {
                    warn!(repo, event_type, error = %e, "Pull request record: pointer read failed");
                    return;
                }
            }
        }
    };
    let t = now();
    for number in numbers {
        let written = pr_record::update(&state.dynamo, table, team_id, repo, number, t, |r| {
            r.apply_event(event_type, payload, t)
        })
        .await;
        let rec = match written {
            Ok(Some(rec)) => rec,
            Ok(None) => continue,
            Err(e) => {
                warn!(repo, number, event_type, error = %e, "Pull request record not written");
                continue;
            }
        };
        super::approval_risk::on_pr(state, team_id, event_type, payload, repo, number).await;
        if event_type == "pull_request" {
            if let Err(e) = pr_record::point(&state.dynamo, table, team_id, &rec, t).await {
                warn!(repo, number, error = %e, "Pull request record: pointer not written");
            }
            if !rec.is_open() {
                record_history(state, team_id, &rec, t).await;
            }
        }
        // CoderHelm's run on it, found once.
        let asks = rec.author_is_coderhelm() || !rec.requester.is_empty();
        if rec.coderhelm.run_id.is_empty() && asks {
            let (owner, name) = repo.split_once('/').unwrap_or((repo, ""));
            let run_id =
                super::github_webhook::lookup_run_by_pr(state, team_id, owner, name, number).await;
            if !run_id.is_empty() {
                let _ = pr_record::update(&state.dynamo, table, team_id, repo, number, t, |r| {
                    if r.coderhelm.run_id == run_id {
                        return false;
                    }
                    r.coderhelm.run_id = run_id.clone();
                    if !r.coderhelm.run_ids.contains(&run_id) {
                        r.coderhelm.run_ids.push(run_id.clone());
                    }
                    true
                })
                .await;
            }
        }
    }
}

/// A push to a branch other pull requests are based on: their drift
/// (commits behind, and those touching their files). Only the pull
/// requests a base pointer names are read (most pushes go to branches
/// nothing is based on, and read nothing), at most 200.
async fn base_push(state: &AppState, team_id: &str, repo: &str, payload: &Value) {
    let Some(branch) = payload["ref"]
        .as_str()
        .and_then(|r| r.strip_prefix("refs/heads/"))
    else {
        return;
    };
    if payload["commits"].as_array().is_none_or(|c| c.is_empty()) {
        return;
    }
    let table = &state.config.settings_table_name;
    let numbers = match pr_record::based_on(&state.dynamo, table, team_id, repo, branch).await {
        Ok(n) => n,
        Err(e) => {
            warn!(repo, error = %e, "Drift: base pointers not read");
            return;
        }
    };
    let t = now();
    for number in numbers.into_iter().take(200) {
        let _ = pr_record::update(&state.dynamo, table, team_id, repo, number, t, |r| {
            r.note_base_push(branch, payload, t)
        })
        .await;
    }
}

/// A pull request closed: its history row (kept over a year), and on a
/// merge the revert or follow-up links to the merged pull requests it
/// names.
async fn record_history(state: &AppState, team_id: &str, rec: &PrRecord, now: i64) {
    let table = &state.config.settings_table_name;
    let mut h = common::pr_history::History::from_record(rec);
    if !h.run_ids.is_empty() {
        // How CoderHelm's runs on it ended, and what they cost, only once
        // every run was read and is over (`pr_runs::complete`). Otherwise
        // the outcome stays empty and the nightly reconcile settles the row
        // when they are: never a partial cost or an early end state.
        let found: Vec<common::pr_runs::RunFacts> = run_items(state, team_id, &h.run_ids)
            .await
            .iter()
            .map(common::pr_runs::facts_of)
            .collect();
        if let Some(facts) = common::pr_runs::complete(common::pr_runs::by_id(&h.run_ids, found)) {
            let (ended, cost) = common::pr_runs::of_runs(&facts);
            if let Some((outcome, reason)) = ended {
                h.run_outcome = outcome.to_string();
                h.stop_reason = reason;
                h.cost_micro_usd = (cost * 1_000_000.0).round() as u64;
                h.tokens = common::pr_runs::tokens_of_runs(&facts);
            }
        }
    }
    if let Err(e) = common::pr_history::put(&state.dynamo, table, team_id, &h, now).await {
        warn!(repo = %rec.repo, number = rec.number, error = %e, "Pull request history not written");
        return;
    }
    if rec.status != "merged" {
        return;
    }
    let reverts = rec
        .links
        .iter()
        .find(|l| l.kind == "reverts")
        .map(|l| (l.repo.clone(), l.number));
    let mut targets: Vec<((String, u64), bool)> =
        reverts.clone().map(|t| (t, true)).into_iter().collect();
    for l in rec.links.iter().filter(|l| l.kind == "references") {
        let t = (l.repo.clone(), l.number);
        if Some(&t) != reverts.as_ref() && (t.0 != rec.repo || t.1 != rec.number) {
            targets.push((t, false));
        }
    }
    for ((repo, n), revert) in targets.into_iter().take(5) {
        let marked = common::pr_history::mark(
            &state.dynamo,
            table,
            team_id,
            &common::pr_history::Rework {
                target: (&repo, n),
                by: (&rec.repo, rec.number),
                at: rec.closed_at.max(1),
                revert,
                reason: if revert {
                    String::new()
                } else if rec
                    .labels
                    .iter()
                    .any(|l| l.to_ascii_lowercase().contains("hotfix"))
                    || rec.title.to_ascii_lowercase().contains("hotfix")
                {
                    "a hotfix that names it, merged within 14 days of it".into()
                } else {
                    "names it in its description, merged within 14 days of it".into()
                },
            },
            now,
        )
        .await;
        if let Err(e) = marked {
            warn!(repo, n, error = %e, "Revert or follow-up link not written");
        }
    }
}

// ─── The reads ──────────────────────────────────────────────────────────────

pub(crate) async fn items_under(
    state: &AppState,
    team_id: &str,
    prefix: &str,
) -> Result<Vec<Item>, String> {
    let mut out = Vec::new();
    let mut start: Option<Item> = None;
    loop {
        let page = state
            .dynamo
            .query()
            .table_name(&state.config.settings_table_name)
            .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
            .expression_attribute_values(":pk", AttributeValue::S(team_id.into()))
            .expression_attribute_values(":p", AttributeValue::S(prefix.into()))
            .set_exclusive_start_key(start)
            .send()
            .await
            .map_err(|e| format!("{}", aws_sdk_dynamodb::error::DisplayErrorContext(&e)))?;
        out.extend(page.items().iter().cloned());
        start = page.last_evaluated_key().cloned();
        if start.is_none() {
            return Ok(out);
        }
    }
}

async fn runs_by_id(state: &AppState, team_id: &str, ids: &[String]) -> HashMap<String, RunJoin> {
    run_items(state, team_id, ids)
        .await
        .iter()
        .map(|item| {
            let j = run_join(item);
            (j.run_id.clone(), j)
        })
        .collect()
}

/// The tables the overview's shared reader takes.
pub(crate) fn tables(state: &AppState) -> common::pr_overview_read::Tables<'_> {
    common::pr_overview_read::Tables {
        dynamo: &state.dynamo,
        settings: &state.config.settings_table_name,
        runs: &state.config.runs_table_name,
    }
}

/// The team's run records by id (`pr_overview_read::run_items`).
pub(crate) async fn run_items(state: &AppState, team_id: &str, ids: &[String]) -> Vec<Item> {
    common::pr_overview_read::run_items(&tables(state), team_id, ids).await
}

/// The team's records and joins, from the short cache or the tables.
/// One open pull request's plain status as every page says it: the label,
/// who approved it, and what moves it next (`common::pr_view::Row`). None
/// when CoderHelm holds no open record of it.
pub(crate) async fn status_line(
    state: &AppState,
    team_id: &str,
    repo: &str,
    number: u64,
) -> Option<String> {
    let (data, _) = read_all(state, team_id).await.ok()?;
    let key = format!("{repo}#{number}");
    let row = common::pr_view::rows(team_id, &data.0, &data.1, None, now())
        .into_iter()
        .find(|r| r.key.eq_ignore_ascii_case(&key))?;
    row.status.as_ref()?;
    Some(status_words(&row))
}

/// Pure: the status line of one row.
pub fn status_words(row: &common::pr_view::Row) -> String {
    let mut out = format!("CoderHelm's status: {}.", row.state_label);
    if !row.approval.text.is_empty() {
        out.push_str(&format!(" {}.", row.approval.text.trim_end_matches('.')));
    }
    if !row.next.text.is_empty() {
        out.push_str(&format!(" Next: {}", row.next.text));
    }
    out
}

pub(crate) async fn read_all(
    state: &AppState,
    team_id: &str,
) -> Result<(Snapshot, Vec<Value>), StatusCode> {
    let installation_id = super::api::get_team_installation_id(state, team_id)
        .await
        .unwrap_or(0);
    let key = read_key(installation_id, &format!("prs#{team_id}"));
    let at = Instant::now();
    if let Some(hit) = LIST.get(&key, at) {
        let sources = hit.2.clone();
        return Ok((hit, sources));
    }
    // The records, the reviewer's live work and the merge gates don't depend
    // on each other: read together.
    let (items, live, gates) = tokio::join!(
        items_under(state, team_id, pr_record::SK_PREFIX),
        items_under(state, team_id, common::review_live::SK_PREFIX),
        items_under(state, team_id, common::merge_gate::SK_PREFIX),
    );
    let items = items.map_err(|e| {
        error!(team_id, error = %e, "Pull requests: records not read");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    let mut sources = vec![json!({"name": "records", "read": "ok", "detail": ""})];
    let t = now();
    let (live, gates) = match (live, gates) {
        (Ok(l), Ok(g)) => (l, g),
        (l, g) => {
            sources.push(json!({"name": "reviewer", "read": "failed", "detail": "the reviewer's records couldn't be read; its work isn't shown"}));
            (l.unwrap_or_default(), g.unwrap_or_default())
        }
    };
    let recs = pr_view::records_of(team_id, &items);
    let mut ids: Vec<String> = recs
        .iter()
        .map(|r| r.coderhelm.run_id.clone())
        .filter(|r| !r.is_empty())
        .collect();
    ids.sort();
    ids.dedup();
    let joins = Joins {
        runs: runs_by_id(state, team_id, &ids).await,
        reviews: review_joins(&live, &gates, t),
    };
    let v = Arc::new((items, joins, sources.clone()));
    LIST.put(key, v.clone(), LIST_TTL, at);
    Ok((v, sources))
}

#[derive(Deserialize, Default)]
pub struct ListQuery {
    org: Option<String>,
    repo: Option<String>,
    turn: Option<String>,
    state: Option<String>,
    person: Option<String>,
    q: Option<String>,
    view: Option<String>,
    /// Plain statuses (`common::pr_needs::Status`), comma separated: what
    /// the overview's groups open.
    status: Option<String>,
    /// Links made before the plain statuses: a stage of the old overview
    /// (read as the statuses it meant), and open past a percentile.
    stage: Option<String>,
    past: Option<String>,
    limit: Option<usize>,
    cursor: Option<String>,
}

/// Pure: the overview's drill-down filters, or 400 for a word outside them.
/// An old stage is the statuses it meant.
pub fn drill_of(
    status: Option<String>,
    stage: Option<String>,
    past: Option<String>,
) -> Result<(Vec<String>, Option<u32>), StatusCode> {
    use common::pr_needs::Status;
    let mut statuses: Vec<String> = clean(status)
        .map(|s| s.split(',').map(|x| x.trim().to_string()).collect())
        .unwrap_or_default();
    if statuses.iter().any(|s| Status::from_code(s).is_none()) {
        return Err(StatusCode::BAD_REQUEST);
    }
    if let Some(st) = clean(stage) {
        let of = Status::of_stage(&st).ok_or(StatusCode::BAD_REQUEST)?;
        statuses.extend(of.iter().map(|s| s.code().to_string()));
    }
    let past = match clean(past).as_deref() {
        None => None,
        Some("p85") => Some(85),
        Some("p95") => Some(95),
        Some(_) => return Err(StatusCode::BAD_REQUEST),
    };
    Ok((statuses, past))
}

fn clean(v: Option<String>) -> Option<String> {
    v.map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
}

fn valid_word(v: &str) -> bool {
    v.len() <= 100
        && v.chars()
            .all(|c| c.is_ascii_alphanumeric() || "-_.,/@".contains(c))
}

/// Pure: the query's filters, or 400 for a word outside the vocabulary.
pub fn query_of(q: ListQuery) -> Result<(pr_view::Query, usize, Option<String>), StatusCode> {
    let org = clean(q.org);
    let repo = clean(q.repo);
    if let Some(r) = &repo {
        super::reviewer::validate_repo(r)?;
    }
    for v in [&org, &q.person, &q.turn, &q.state, &q.view]
        .into_iter()
        .flatten()
    {
        if !valid_word(v) {
            return Err(StatusCode::BAD_REQUEST);
        }
    }
    let turn = clean(q.turn);
    if turn
        .as_deref()
        .is_some_and(|t| !["you", "person", "coderhelm", "machines", "done"].contains(&t))
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    let states: Vec<String> = clean(q.state)
        .map(|s| s.split(',').map(|x| x.trim().to_string()).collect())
        .unwrap_or_default();
    if states
        .iter()
        .any(|s| common::pr_needs::State::from_code(s).is_none())
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    let view = clean(q.view);
    if view
        .as_deref()
        .is_some_and(|v| !pr_view::VIEWS.contains(&v))
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    let text = clean(q.q).map(|t| common::truncate_str(&t, 200).to_string());
    Ok((
        pr_view::Query {
            org,
            repo,
            turn,
            states,
            statuses: Vec::new(),
            person: clean(q.person),
            q: text,
            view,
        },
        q.limit.unwrap_or(100).clamp(1, 200),
        clean(q.cursor),
    ))
}

fn synced_at(items: &[Item], team_id: &str, q: &pr_view::Query) -> Option<String> {
    let recs = pr_view::records_of(team_id, items);
    recs.iter()
        .filter(|r| {
            q.org
                .as_deref()
                .is_none_or(|o| r.org().eq_ignore_ascii_case(o))
        })
        .filter(|r| {
            q.repo
                .as_deref()
                .is_none_or(|x| r.repo.eq_ignore_ascii_case(x))
        })
        .map(|r| r.synced_at.max(r.event_at))
        .filter(|t| *t > 0)
        .min()
        .and_then(pr_view::rfc3339)
}

/// GET /api/prs — every open pull request of the team, its one state and
/// what it needs next from whom; filters, counts over the scope, paging.
pub async fn list_prs(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(mut q): Query<ListQuery>,
) -> Result<Json<Value>, StatusCode> {
    let (statuses, past) = drill_of(q.status.take(), q.stage.take(), q.past.take())?;
    let (mut query, limit, cursor) = query_of(q)?;
    query.statuses = statuses;
    let (data, mut sources) = read_all(&state, &claims.team_id).await?;
    let (items, joins) = (&data.0, &data.1);
    let viewer = claims.github_login.as_deref();
    let t = now();
    let rows = pr_view::rows(&claims.team_id, items, joins, viewer, t);
    let synced = synced_at(items, &claims.team_id, &query);
    let page = match past {
        None => pr_view::page(rows, &query, limit, cursor.as_deref()),
        Some(p) => match past_secs(&state, &claims.team_id, &query, p, t).await {
            Some(secs) => {
                // The counts stay over the whole scope; the rows are the
                // ones open longer than that.
                let counts = pr_view::page(rows.clone(), &query, 1, None).counts;
                let older = rows
                    .into_iter()
                    .filter(|r| {
                        !r.draft
                            && r.ready_at
                                .as_deref()
                                .and_then(|a| chrono::DateTime::parse_from_rfc3339(a).ok())
                                .is_some_and(|a| t - a.timestamp() > secs)
                    })
                    .collect();
                let mut page = pr_view::page(older, &query, limit, cursor.as_deref());
                page.counts = counts;
                page
            }
            None => {
                sources.push(json!({"name": "percentiles", "read": "held", "detail": "too few merged pull requests to say what is usual yet, so every open one is shown"}));
                pr_view::page(rows, &query, limit, cursor.as_deref())
            }
        },
    };
    let (backfill, first) = futures::join!(
        backfill_progress(&state, &claims.team_id),
        first_read(&state, &claims.team_id)
    );
    Ok(Json(json!({
        "backfill": backfill,
        "first_read": first,
        "prs": page.rows,
        "total": page.total,
        "next": page.next,
        "counts": page.counts,
        "viewer": viewer,
        "synced_at": synced,
        "sources": sources,
    })))
}

/// The scope's cycle-time percentile from its newest snapshot (90 days of
/// merges): the line "past usual" is measured against.
async fn past_secs(
    state: &AppState,
    team_id: &str,
    q: &pr_view::Query,
    p: u32,
    now: i64,
) -> Option<i64> {
    let scope = q.repo.clone().or_else(|| q.org.clone())?;
    let since = chrono::DateTime::from_timestamp(now - 3 * 86_400, 0)?
        .format("%Y-%m-%d")
        .to_string();
    let snaps = common::pr_history::snapshots_of(
        &state.dynamo,
        &state.config.settings_table_name,
        team_id,
        &scope,
        &since,
    )
    .await
    .ok()?;
    let c = &snaps.last()?.pct.cycle;
    c.get(if p == 95 { 2 } else { 1 }).copied()
}

/// Pure: each organization's history backfill as the page shows it.
pub fn backfill_json(items: &[Item]) -> Vec<Value> {
    use common::pr_history::{Backfill, BACKFILL_MONTHS};
    items
        .iter()
        .filter_map(|i| i.get("doc").and_then(|v| v.as_s().ok()))
        .filter_map(|d| serde_json::from_str::<Backfill>(d).ok())
        .map(|b| {
            json!({
                "owner": b.owner,
                "months_read": b.months_read.min(BACKFILL_MONTHS),
                "months_total": BACKFILL_MONTHS,
                "done": b.done,
                "paused_until": (b.paused_until > 0).then(|| pr_view::rfc3339(b.paused_until)).flatten(),
                "paused_why": (!b.paused_why.is_empty()).then_some(b.paused_why),
                "repos": b.repos,
                "updated_at": pr_view::rfc3339(b.updated_at),
            })
        })
        .collect()
}

/// The team's first read of its open pull requests, as the page shows it
/// ("reading your repositories, n of m"). When it never finished and no ask
/// is in flight (an install from before the view, whose install event came
/// long ago), it asks the worker for it now: claimed with a conditional
/// write so one ask goes out per ten minutes however many pages poll, and
/// the read itself spends the shared budget like the hourly sweep.
pub(crate) async fn first_read(state: &AppState, team_id: &str) -> Value {
    let table = &state.config.settings_table_name;
    let now = now();
    let prev = match pr_record::load_first_read(&state.dynamo, table, team_id).await {
        Ok(f) => f,
        Err(e) => {
            warn!(team_id, error = %e, "Pull requests: first read not loaded");
            return Value::Null;
        }
    };
    if pr_record::first_read_due(prev.as_ref(), now) {
        let Ok(installation_id) = super::api::get_team_installation_id(state, team_id).await else {
            // Nothing to read with: said, never shown as reading.
            return pr_record::FirstRead::ended(pr_record::NOT_CONNECTED, now).json();
        };
        ask_first_read(state, team_id, installation_id, prev.as_ref(), now).await;
    }
    let shown = prev.unwrap_or(pr_record::FirstRead {
        asked_at: now,
        ..Default::default()
    });
    shown.json()
}

async fn ask_first_read(
    state: &AppState,
    team_id: &str,
    installation_id: u64,
    prev: Option<&pr_record::FirstRead>,
    now: i64,
) {
    let table = &state.config.settings_table_name;
    match pr_record::claim_first_read(&state.dynamo, table, team_id, prev, now).await {
        Ok(true) => {}
        Ok(false) => return,
        Err(e) => {
            warn!(team_id, error = %e, "Pull requests: first read not claimed");
            return;
        }
    }
    let msg = crate::models::WorkerMessage::PrRecordsSync(common::messages::PrRecordsSyncMessage {
        team_id: team_id.to_string(),
        installation_id,
    });
    if let Err(e) =
        super::github_webhook::send_to_queue(state, &state.config.ticket_queue_url, &msg).await
    {
        warn!(team_id, error = ?e, "Pull requests: first read not asked");
    }
}

async fn backfill_progress(state: &AppState, team_id: &str) -> Vec<Value> {
    match items_under(state, team_id, common::pr_history::BACKFILL_PREFIX).await {
        Ok(items) => backfill_json(&items),
        Err(e) => {
            warn!(team_id, error = %e, "Pull requests: backfill progress not read");
            Vec::new()
        }
    }
}

#[derive(Deserialize)]
pub struct DetailQuery {
    repo: String,
    number: u64,
}

/// GET /api/prs/detail?repo=&number= — one pull request: its row, the path
/// to merge, the wait ledger and the timeline with CoderHelm's runs.
pub async fn get_pr(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<DetailQuery>,
) -> Result<Json<Value>, StatusCode> {
    super::reviewer::validate_repo(&q.repo)?;
    let (data, _) = read_all(&state, &claims.team_id).await?;
    let (items, joins) = (&data.0, &data.1);
    let t = now();
    let viewer = claims.github_login.as_deref();
    // The same linked records, facts and decision as the list's row.
    let d = pr_view::detail_of(&claims.team_id, items, joins, viewer, t, &q.repo, q.number)
        .ok_or(StatusCode::NOT_FOUND)?;
    let (row, rec, facts, needs) = (d.row, d.record, d.facts, d.needs);
    let run = joins.runs.get(&rec.coderhelm.run_id);
    let runs: Vec<RunJoin> = run.cloned().into_iter().collect();
    let runs_out: Vec<Value> = runs
        .iter()
        .map(|r| {
            json!({
                "run_id": r.run_id,
                "title": r.title,
                "status": r.status,
                "started_at": (!r.created_at.is_empty()).then_some(&r.created_at),
                "ended_at": (!common::pr_view::RUN_ACTIVE.contains(&r.status.as_str()) && !r.updated_at.is_empty()).then_some(&r.updated_at),
                "url": format!("/runs/detail?id={}", r.run_id),
            })
        })
        .collect();
    Ok(Json(json!({
        "pr": row,
        "checklist": common::pr_needs::checklist(&facts),
        "ledger": pr_view::ledger(&rec, &needs, t),
        "timeline": pr_view::timeline(&rec, &runs),
        "runs": runs_out,
        "synced_at": pr_view::rfc3339(rec.synced_at.max(rec.event_at)),
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A burst of CI webhooks for one repository (every check of a run
    /// starting and ending within the same second) each lands its change on
    /// the default-branch record: none is dropped as "too many concurrent
    /// writes", none overwrites another's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_burst_of_ci_events_all_land_on_the_default_branch_record() {
        let fake = crate::fake_aws::start().await;
        // Every call waits a moment, so the writers' reads all overlap.
        fake.store.hold_calls(15);
        let state = crate::fake_aws::state(&fake.url);
        let writers = 10;
        let mut all = Vec::new();
        for i in 0..writers {
            let state = state.clone();
            all.push(tokio::spawn(async move {
                common::pr_ci::update(
                    &state.dynamo,
                    &state.config.settings_table_name,
                    "TEAM#t1",
                    "acme/web",
                    move |m| {
                        m.suites.insert(format!("suite-{i}"), true);
                        true
                    },
                )
                .await
                .map_err(|e| e.to_string())
            }));
        }
        for w in all {
            assert_eq!(w.await.unwrap(), Ok(true));
        }
        let item = fake
            .store
            .get(
                &state.config.settings_table_name,
                "TEAM#t1",
                &common::pr_ci::main_sk("acme/web"),
            )
            .expect("the record is written");
        let doc: common::pr_ci::MainCi =
            serde_json::from_str(item["doc"].as_str().unwrap()).unwrap();
        assert_eq!(doc.suites.len(), writers, "a writer's change was lost");
    }

    fn q(f: impl FnOnce(&mut ListQuery)) -> ListQuery {
        let mut l = ListQuery::default();
        f(&mut l);
        l
    }

    #[test]
    fn the_query_takes_only_its_own_words() {
        assert!(query_of(q(|l| l.turn = Some("you".into()))).is_ok());
        assert!(query_of(q(|l| l.turn = Some("everyone".into()))).is_err());
        assert!(query_of(q(|l| l.state = Some("needs_review,draft".into()))).is_ok());
        assert!(query_of(q(|l| l.state = Some("mergeable".into()))).is_err());
        assert!(query_of(q(|l| l.view = Some("my_turn".into()))).is_ok());
        assert!(query_of(q(|l| l.repo = Some("acme/../web".into()))).is_err());
        let (_, limit, _) = query_of(q(|l| l.limit = Some(9_999))).unwrap();
        assert_eq!(limit, 200);
    }

    #[test]
    fn a_waiting_run_is_its_hand_off_and_a_paused_one_is_not() {
        let mut item = Item::new();
        item.insert("run_id".into(), AttributeValue::S("01AAAA".into()));
        item.insert("status".into(), AttributeValue::S("needs_input".into()));
        item.insert(
            "waiting_on".into(),
            AttributeValue::S(
                r#"{"action":"Choose how stock counts migrate","handback":"product_decision"}"#
                    .into(),
            ),
        );
        let j = run_join(&item);
        assert_eq!(
            j.stop.as_ref().map(|s| s.code.as_str()),
            Some("product_decision")
        );
        assert!(j.stop.unwrap().text.contains("stock counts"));
    }

    #[test]
    fn the_reviewers_records_join_by_pull_request() {
        let mut live = Item::new();
        live.insert(
            "sk".into(),
            AttributeValue::S(common::review_live::record_sk("acme", "web", 318)),
        );
        live.insert("phase".into(), AttributeValue::S("reviewing".into()));
        live.insert("job".into(), AttributeValue::S("job-1".into()));
        let j = review_joins(&[live], &[], 0);
        assert!(j["acme/web#318"].reviewing);
        assert_eq!(j["acme/web#318"].session_id, "job-1");
    }
}
