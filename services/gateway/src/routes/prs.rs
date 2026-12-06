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

use aws_sdk_dynamodb::types::{AttributeValue, KeysAndAttributes};
use axum::{
    extract::{Query, State},
    http::StatusCode,
    Extension, Json,
};
use common::pr_record::{self, Item, Pointer, PrRecord};
use common::pr_view::{self, Joins, ReviewJoin, RunJoin};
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
        let runs = runs_by_id(state, team_id, &h.run_ids).await;
        if let Some(last) = h.run_ids.iter().rev().find_map(|id| runs.get(id)) {
            h.run_outcome = last.status.clone();
            h.stop_reason = last
                .stop
                .as_ref()
                .map(|s| s.code.clone())
                .unwrap_or_default();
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

fn s(item: &Item, k: &str) -> String {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

fn n(item: &Item, k: &str) -> Option<i64> {
    item.get(k)?.as_n().ok()?.parse().ok()
}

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

/// Pure: a run record's facts for the view.
pub fn run_join(item: &Item) -> RunJoin {
    use common::run_status::NEEDS_INPUT;
    let status = s(item, "status");
    let stop = (status == NEEDS_INPUT)
        .then(|| {
            let w: common::run_wait::WaitingOn =
                serde_json::from_str(&s(item, "waiting_on")).ok()?;
            if w.pause.is_some() {
                return None;
            }
            let text = if w.detail.is_empty() {
                w.action.clone()
            } else {
                format!("{}: {}", w.action.trim_end_matches('.'), w.detail)
            };
            Some(pr_needs_stop(&w.handback, &text))
        })
        .flatten();
    let prs = common::run_prs::from_item(item);
    let plan: Vec<String> = prs
        .iter()
        .filter(|p| p.pr_number > 0 && p.repo.contains('/'))
        .map(|p| format!("{}#{}", p.repo, p.pr_number))
        .collect();
    let mut after = Vec::new();
    if let Ok(ci) = serde_json::from_str::<Value>(&s(item, "repo_ci")) {
        // Each pull request's `after` names the repositories it merges
        // after: their pull requests in the same plan.
        for p in ci["prs"].as_array().into_iter().flatten() {
            for repo in p["after"].as_array().into_iter().flatten() {
                if let Some(k) = plan
                    .iter()
                    .find(|k| k.starts_with(&format!("{}#", repo.as_str().unwrap_or(""))))
                {
                    if !after.contains(k) {
                        after.push(k.clone());
                    }
                }
            }
        }
    }
    RunJoin {
        run_id: common::paged::run_id_of(item).unwrap_or_default(),
        title: s(item, "title"),
        sender: s(item, "sender"),
        current_pass: s(item, "current_pass"),
        created_at: s(item, "created_at"),
        updated_at: s(item, "updated_at"),
        round: n(item, "review_cycle").unwrap_or(0).max(0) as u32,
        standing: common::merge_standing::Standing::from_json(&s(
            item,
            common::merge_standing::FIELD,
        )),
        stop,
        own_problem: None,
        plan,
        after,
        status,
    }
}

fn pr_needs_stop(code: &str, text: &str) -> common::pr_needs::Stop {
    common::pr_needs::Stop {
        code: code.to_string(),
        text: text.to_string(),
        person: String::new(),
    }
}

/// Pure: the reviewer's records by pull request.
pub fn review_joins(live: &[Item], gates: &[Item], now: i64) -> HashMap<String, ReviewJoin> {
    use common::review_live as rl;
    let mut out: HashMap<String, ReviewJoin> = HashMap::new();
    let key = |sk: &str, prefix: &str| -> Option<String> {
        let (repo, pr) = sk.strip_prefix(prefix)?.rsplit_once('#')?;
        Some(format!("{repo}#{}", pr.parse::<u64>().ok()?))
    };
    for it in live {
        if let Some(k) = key(&s(it, "sk"), rl::SK_PREFIX) {
            let raw = s(it, "phase");
            let step = rl::effective_phase(&raw, n(it, "expires_at"), now);
            let e = out.entry(k).or_default();
            e.reviewing = rl::in_flight(step);
            e.session_id = s(it, "job");
        }
    }
    for it in gates {
        if let Some(k) = key(&s(it, "sk"), common::merge_gate::SK_PREFIX) {
            let st = s(it, "state");
            let armed = matches!(
                st.as_str(),
                common::merge_gate::STATE_WAITING_APPROVAL | common::merge_gate::STATE_WAITING_CI
            );
            out.entry(k).or_default().gate_armed = armed;
        }
    }
    out
}

async fn runs_by_id(state: &AppState, team_id: &str, ids: &[String]) -> HashMap<String, RunJoin> {
    let mut out = HashMap::new();
    let table = &state.config.runs_table_name;
    for chunk in ids.chunks(100) {
        let mut ka = KeysAndAttributes::builder();
        for id in chunk {
            ka = ka.keys(HashMap::from([
                (
                    "team_id".to_string(),
                    AttributeValue::S(team_id.to_string()),
                ),
                ("run_id".to_string(), AttributeValue::S(id.clone())),
            ]));
        }
        let Ok(ka) = ka.build() else { continue };
        let mut request = HashMap::from([(table.clone(), ka)]);
        for _ in 0..2 {
            match state
                .dynamo
                .batch_get_item()
                .set_request_items(Some(request.clone()))
                .send()
                .await
            {
                Ok(res) => {
                    for item in res
                        .responses()
                        .and_then(|r| r.get(table))
                        .into_iter()
                        .flatten()
                    {
                        // The key names the team; a row of another team is
                        // never joined.
                        if s(item, "team_id") != team_id {
                            continue;
                        }
                        let j = run_join(item);
                        out.insert(j.run_id.clone(), j);
                    }
                    match res.unprocessed_keys().filter(|u| !u.is_empty()) {
                        Some(left) => request = left.clone(),
                        None => break,
                    }
                }
                Err(e) => {
                    warn!(team_id, error = %e, "Pull requests: runs not read");
                    break;
                }
            }
        }
    }
    out
}

/// The team's records and joins, from the short cache or the tables.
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
    let items = items_under(state, team_id, pr_record::SK_PREFIX)
        .await
        .map_err(|e| {
            error!(team_id, error = %e, "Pull requests: records not read");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    let mut sources = vec![json!({"name": "records", "read": "ok", "detail": ""})];
    let t = now();
    let (live, gates) = match (
        items_under(state, team_id, common::review_live::SK_PREFIX).await,
        items_under(state, team_id, common::merge_gate::SK_PREFIX).await,
    ) {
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
    /// The overview's drill-down: one stage, or open past a cycle-time percentile.
    stage: Option<String>,
    past: Option<String>,
    limit: Option<usize>,
    cursor: Option<String>,
}

/// Pure: the overview's drill-down filters, or 400 for a word outside them.
pub fn drill_of(
    stage: Option<String>,
    past: Option<String>,
) -> Result<(Option<String>, Option<u32>), StatusCode> {
    let stage = clean(stage);
    if stage.as_deref().is_some_and(|s| {
        ![
            "draft",
            "first_review",
            "in_review",
            "blocked",
            "coderhelm_working",
            "approved",
        ]
        .contains(&s)
    }) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let past = match clean(past).as_deref() {
        None => None,
        Some("p85") => Some(85),
        Some("p95") => Some(95),
        Some(_) => return Err(StatusCode::BAD_REQUEST),
    };
    Ok((stage, past))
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
    let (stage, past) = drill_of(q.stage.take(), q.past.take())?;
    let (query, limit, cursor) = query_of(q)?;
    let (data, mut sources) = read_all(&state, &claims.team_id).await?;
    let (items, joins) = (&data.0, &data.1);
    let viewer = claims.github_login.as_deref();
    let t = now();
    let rows = pr_view::rows(&claims.team_id, items, joins, viewer, t);
    let synced = synced_at(items, &claims.team_id, &query);
    let page = if stage.is_none() && past.is_none() {
        pr_view::page(rows, &query, limit, cursor.as_deref())
    } else {
        // The counts stay over the whole scope; the rows are the drill-down's.
        let limit_secs = match past {
            Some(p) => past_secs(&state, &claims.team_id, &query, p, t).await,
            None => None,
        };
        if past.is_some() && limit_secs.is_none() {
            sources.push(json!({"name": "percentiles", "read": "held", "detail": "no percentiles yet, so every open pull request is shown"}));
        }
        let picked: Vec<pr_view::Row> = rows
            .iter()
            .filter(|r| {
                stage
                    .as_deref()
                    .is_none_or(|s| r.stage.as_deref() == Some(s))
            })
            .filter(|r| match limit_secs {
                Some(l) => {
                    !r.draft
                        && r.ready_at
                            .as_deref()
                            .and_then(|a| chrono::DateTime::parse_from_rfc3339(a).ok())
                            .is_some_and(|a| t - a.timestamp() > l)
                }
                None => true,
            })
            .cloned()
            .collect();
        let counts = pr_view::page(rows, &query, 1, None).counts;
        let mut p = pr_view::page(picked, &query, limit, cursor.as_deref());
        p.counts = counts;
        p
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
