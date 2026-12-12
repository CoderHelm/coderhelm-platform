//! "Where tokens went": one period (today, the last 7 days, a month) by
//! feature, by model with its prices, and by the pull requests and tickets
//! that spent most; and the admin's controls over each feature's daily limit
//! (set, clear, resume). The rows are read and added up by
//! `common::spend_view`; who spent is given its real name and link here.
//!
//! `GET /api/usage/daily-limits` and `PUT` are the Token limits page's daily
//! limits: the team's own on every feature's automatic work together, each
//! feature's own (or the default), features turned off, and today's spend
//! against each. They live in the one place the check before each model
//! call reads (`common::token_watch`, `SETTINGS#TOKEN_WATCH`), and every
//! save is in the team's audit log.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use aws_sdk_dynamodb::types::{AttributeValue as V, KeysAndAttributes};
use axum::extract::{Query, State};
use axum::{http::StatusCode, Extension, Json};
use common::spend_view::{self as sv, ByWho, Period};
use common::token_watch as tw;
use common::usage::{self, feature};
use serde_json::{json, Value};
use tracing::{error, warn};

use crate::models::Claims;
use crate::AppState;

type Item = HashMap<String, V>;

/// Most rows under "Top runs and pull requests".
const TOP: usize = 10;
/// Raw spenders looked up for them: a ticket's work is kept under the ticket
/// and under each of its runs, which are one row here.
const LOOK_UP: usize = 30;

#[derive(serde::Deserialize)]
pub struct WhereQuery {
    /// `today`, `week` or a month, `2026-11`.
    period: Option<String>,
    /// For today and the week: when the viewer's first day began (RFC 3339).
    since: Option<String>,
}

/// GET /api/usage/spend
pub async fn get_spend(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<WhereQuery>,
) -> Result<Json<Value>, StatusCode> {
    claims.require_role(3)?;
    let team = &claims.team_id;
    let now = chrono::Utc::now();
    let period =
        Period::parse(q.period.as_deref().unwrap_or("today")).ok_or(StatusCode::BAD_REQUEST)?;
    if let Period::Month(first) = period {
        if first > now.date_naive() {
            return Err(StatusCode::BAD_REQUEST);
        }
    }
    let since = q
        .since
        .as_deref()
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|t| t.with_timezone(&chrono::Utc));
    let table = &state.config.analytics_table_name;
    let failed = |e: String| {
        error!("Failed to read a period of usage: {e}");
        StatusCode::INTERNAL_SERVER_ERROR
    };
    let (view, months, settings) = tokio::join!(
        sv::load(&state.dynamo, table, team, period, since, now),
        sv::months(&state.dynamo, table, team),
        tw::load_settings(&state.dynamo, &state.config.settings_table_name, team),
    );
    let (view, months) = (view.map_err(failed)?, months.map_err(failed)?);
    let top = top_spenders(&state, team, &view.who).await;
    Ok(Json(body(&Parts {
        period,
        view: &view,
        months: &months,
        settings: &settings,
        top: &top,
        now,
        provider: common::model_provider::current().provider.as_str(),
    })))
}

/// What the answer is made from.
struct Parts<'a> {
    period: Period,
    view: &'a sv::View,
    months: &'a [sv::MonthSpend],
    settings: &'a tw::WatchSettings,
    top: &'a [Spender],
    now: chrono::DateTime<chrono::Utc>,
    provider: &'a str,
}

/// Dollars to a millionth: rows add up to the total before anyone rounds.
fn usd(x: f64) -> f64 {
    (x * 1e6).round() / 1e6
}

/// A feature's daily limit and where its spend today stands against it.
/// `None` for work a limit never pauses.
fn daily_limit(p: &Parts, f: &str, today: &str) -> Value {
    if !tw::pausable(f) || p.view.past.is_empty() {
        return Value::Null;
    }
    let usual = tw::feature_day_median(&p.view.past, f);
    let spent = p.view.today.get(f).map(|s| s.usd).unwrap_or(0.0);
    json!({
        "usd": usd(tw::ceiling_usd(p.settings.ceilings.get(f).copied(), usual)),
        "set_by_team": p.settings.ceilings.contains_key(f),
        "spent_usd": usd(spent),
        "usual_day_usd": usd(usual),
        // A feature turned off is not "paused": nothing resumes it today.
        "paused": !p.settings.off.contains(f) && p.settings.refusal(f, today, spent, usual).is_some(),
        "resumed": p.settings.resumed_on(f, today),
        "off": p.settings.off.contains(f),
        "over_usual": tw::day_flagged(spent, usual),
    })
}

/// The answer (pure).
fn body(p: &Parts) -> Value {
    let spend = &p.view.spend;
    let today = p.now.format("%Y-%m-%d").to_string();
    // Features that spent, and while the period is still going the ones with
    // a limit the team set or a pause, so neither is hidden by a quiet day.
    let mut names: BTreeSet<&str> = spend
        .features
        .iter()
        .filter(|(_, s)| s.calls > 0 || s.usd > 0.0)
        .map(|(f, _)| f.as_str())
        .collect();
    if !p.view.past.is_empty() {
        names.extend(p.settings.ceilings.keys().map(String::as_str));
        names.extend(
            p.settings
                .paused
                .iter()
                .filter(|(_, x)| x.day == today)
                .map(|(f, _)| f.as_str()),
        );
    }
    let mut features: Vec<(bool, f64, Value)> = names
        .into_iter()
        .map(|f| {
            let s = spend.features.get(f).cloned().unwrap_or_default();
            (
                f == feature::OTHER,
                s.usd,
                json!({
                    "feature": f,
                    "label": feature::label(f),
                    "usd": usd(s.usd),
                    "calls": s.calls,
                    "daily_limit": daily_limit(p, f, &today),
                }),
            )
        })
        .collect();
    // The most dollars first; calls with no feature are always last.
    features.sort_by(|a, b| a.0.cmp(&b.0).then(b.1.total_cmp(&a.1)));
    let not_split = spend.not_split_usd();
    let prices = usage::price_list();
    let w = &p.view.window;
    json!({
        "period": match p.period {
            Period::Today => "today".to_string(),
            Period::Week => "week".to_string(),
            Period::Month(m) => sv::month_key(m),
        },
        "from": w.start.to_rfc3339(),
        // Null when the days are the viewer's own.
        "utc_days": w.utc,
        "month": p.view.month_days.map(|(gone, all)| json!({
            "days_so_far": gone,
            "days": all,
            "over": gone == all && !p.view.window.days.contains(&p.now.date_naive()),
        })),
        "months": p.months,
        // False for a month that has only its token total.
        "detailed": p.view.detailed,
        "total": {
            "usd": usd(spend.usd),
            "calls": spend.calls,
            "tokens": spend.tokens,
        },
        "compare": p.view.compare,
        "features": features.into_iter().map(|f| f.2).collect::<Vec<_>>(),
        "not_split_usd": usd(not_split),
        "models": sv::model_lines(spend),
        "prices": {
            "source": prices.source,
            "checked": prices.checked,
            "provider": p.provider,
        },
        "embeddings_usd": usd(spend.embeddings_usd),
        "top": p.top.iter().map(Spender::json).collect::<Vec<_>>(),
        "top_since": p.view.who_since.map(|d| d.to_string()),
        "limits_reset_at": (p.now.date_naive() + chrono::Duration::days(1))
            .and_hms_opt(0, 0, 0)
            .map(|t| t.and_utc().to_rfc3339()),
    })
}

// ── Who spent, by name ─────────────────────────────────────────────────────

/// What a spender is.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Subject {
    Pr {
        repo: String,
        number: u64,
    },
    Run(String),
    Ticket(String),
    /// Its record is gone, or it is in a repository no longer connected:
    /// what kind of thing it was, and its reduced name to tell two apart.
    Gone(&'static str, String),
}

/// One row: a pull request, or a ticket with all its runs.
#[derive(Debug, Clone, PartialEq)]
struct Spender {
    subject: Subject,
    /// The run to open: the ticket's newest one that spent.
    run_id: Option<String>,
    session_id: Option<String>,
    title: String,
    features: Vec<String>,
    usd: f64,
    calls: u64,
    days: usize,
}

impl Spender {
    fn json(&self) -> Value {
        let (kind, repo, number, ticket) = match &self.subject {
            Subject::Pr { repo, number } => ("pull_request", Some(repo), Some(number), None),
            Subject::Ticket(t) => ("run", None, None, Some(t)),
            Subject::Run(_) => ("run", None, None, None),
            Subject::Gone(kind, _) => (*kind, None, None, None),
        };
        json!({
            "kind": kind,
            "repo": repo,
            "number": number,
            "ticket": ticket,
            "title": self.title,
            "run_id": self.run_id,
            "session_id": self.session_id,
            "features": self.features,
            "usd": usd(self.usd),
            "calls": self.calls,
            "days": self.days,
        })
    }
}

/// A pull request named in full, `owner/repo#12`.
fn pr_of(name: &str) -> Option<(String, u64)> {
    let (repo, n) = name.rsplit_once('#')?;
    repo.contains('/')
        .then(|| n.parse().ok().map(|n| (repo.to_string(), n)))?
}

/// What a spender's key stands for. Rows written before names were kept have
/// only a reduced key (lower case, `_` for `/` and `#`): a pull request is
/// then the connected repository whose own reduced name it is.
fn subject_of(key: &str, name: Option<&str>, repos: &[String]) -> Subject {
    if let Some(name) = name {
        if let Some((repo, number)) = name.strip_prefix("pr_").and_then(pr_of) {
            return Subject::Pr { repo, number };
        }
        if let Some(id) = name.strip_prefix("run_") {
            return Subject::Run(id.to_string());
        }
        if let Some(id) = name.strip_prefix("ticket_") {
            return Subject::Ticket(id.to_string());
        }
    }
    if let Some((_, n)) = key.strip_prefix("pr_").and_then(|r| r.rsplit_once('_')) {
        if let Ok(number) = n.parse::<u64>() {
            let repo = repos
                .iter()
                .find(|r| usage::subject_key(&format!("pr_{r}#{number}")) == key);
            if let Some(repo) = repo {
                return Subject::Pr {
                    repo: repo.clone(),
                    number,
                };
            }
        }
        return Subject::Gone("pull_request", key.to_string());
    }
    if let Some(id) = key.strip_prefix("run_") {
        return Subject::Run(id.to_ascii_uppercase());
    }
    if let Some(id) = key.strip_prefix("ticket_") {
        // A ticket key is upper case; CoderHelm's own end in lower case hex.
        let own = [
            common::security_fixes::TICKET_PREFIX,
            common::log_findings::TICKET_PREFIX,
        ]
        .into_iter()
        .find_map(|p| {
            id.strip_prefix(&p.to_ascii_lowercase())
                .map(|rest| format!("{p}{rest}"))
        });
        return Subject::Ticket(own.unwrap_or_else(|| id.to_ascii_uppercase()));
    }
    Subject::Gone("run", key.to_string())
}

/// A run as its record names it.
#[derive(Debug, Clone, Default, PartialEq)]
struct RunName {
    run_id: String,
    ticket: String,
    title: String,
}

/// The rows, the most dollars first: one per pull request and one per ticket
/// whose runs spent (pure). `runs` are the records found, by run and ticket.
fn gather(
    who: &[(&(String, String), &sv::Who)],
    subjects: &[Subject],
    runs: &HashMap<String, RunName>,
    tickets: &HashMap<String, RunName>,
) -> Vec<Spender> {
    let mut by: BTreeMap<Subject, (Spender, HashSet<chrono::NaiveDate>)> = BTreeMap::new();
    for (((f, key), w), subject) in who.iter().zip(subjects) {
        let (subject, run) = match subject {
            Subject::Run(id) => match runs.get(id) {
                Some(r) if !r.ticket.is_empty() => (Subject::Ticket(r.ticket.clone()), Some(r)),
                Some(r) => (subject.clone(), Some(r)),
                None => (Subject::Gone("run", key.clone()), None),
            },
            Subject::Ticket(t) => (subject.clone(), tickets.get(t)),
            s => (s.clone(), None),
        };
        let (row, days) = by.entry(subject.clone()).or_insert_with(|| {
            (
                Spender {
                    subject,
                    run_id: None,
                    session_id: None,
                    title: String::new(),
                    features: vec![],
                    usd: 0.0,
                    calls: 0,
                    days: 0,
                },
                HashSet::new(),
            )
        });
        row.usd += w.usd;
        row.calls += w.calls;
        days.extend(&w.days);
        let label = feature::label(f);
        if !row.features.contains(&label) {
            row.features.push(label);
        }
        if let Some(r) = run {
            // Run ids sort by when they were made.
            if row.run_id.as_ref().is_none_or(|had| *had < r.run_id) {
                row.run_id = Some(r.run_id.clone());
                if !r.title.is_empty() {
                    row.title = r.title.clone();
                }
            }
        }
    }
    let mut rows: Vec<Spender> = by
        .into_values()
        .map(|(mut s, days)| {
            s.days = days.len();
            s
        })
        .collect();
    rows.sort_by(|a, b| b.usd.total_cmp(&a.usd).then(a.subject.cmp(&b.subject)));
    rows.truncate(TOP);
    rows
}

/// The biggest spenders with their names, titles and where to open them. A
/// name that can't be read leaves its row without one; it never fails the
/// page.
async fn top_spenders(state: &AppState, team: &str, who: &ByWho) -> Vec<Spender> {
    let mut big: Vec<_> = who.iter().collect();
    big.sort_by(|a, b| b.1.usd.total_cmp(&a.1.usd));
    big.truncate(LOOK_UP);
    if big.is_empty() {
        return vec![];
    }
    let nameless_pr = big
        .iter()
        .any(|((_, key), w)| w.name.is_none() && key.starts_with("pr_"));
    let repos = if nameless_pr {
        super::repo_setup::team_repos(state, team)
            .await
            .unwrap_or_else(|e| {
                warn!(error = %e, "Usage: the team's repositories could not be read");
                vec![]
            })
    } else {
        vec![]
    };
    let subjects: Vec<Subject> = big
        .iter()
        .map(|((_, key), w)| subject_of(key, w.name.as_deref(), &repos))
        .collect();
    let (mut run_ids, mut ticket_ids) = (BTreeSet::new(), BTreeSet::new());
    for s in &subjects {
        match s {
            Subject::Run(id) => {
                run_ids.insert(id.clone());
            }
            Subject::Ticket(t) => {
                ticket_ids.insert(t.clone());
            }
            _ => {}
        }
    }
    let (runs, tickets) = tokio::join!(
        run_names(state, team, run_ids),
        futures::future::join_all(
            ticket_ids
                .into_iter()
                .map(|t| async move { ticket_run(state, team, &t).await.map(|r| (t, r)) })
        )
    );
    let tickets: HashMap<String, RunName> = tickets.into_iter().flatten().collect();
    let mut rows = gather(&big, &subjects, &runs, &tickets);
    let titles = futures::future::join_all(rows.iter().map(|r| async move {
        match &r.subject {
            Subject::Pr { repo, number } => last_review(state, team, repo, *number).await,
            _ => None,
        }
    }))
    .await;
    for (row, found) in rows.iter_mut().zip(titles) {
        if let Some((title, session)) = found {
            row.title = title;
            row.session_id = session;
        }
    }
    rows
}

fn str_of(i: &Item, k: &str) -> String {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

fn run_name(i: &Item) -> RunName {
    RunName {
        run_id: str_of(i, "run_id"),
        ticket: str_of(i, "ticket_id"),
        title: str_of(i, "title"),
    }
}

/// The records of these runs, by id.
async fn run_names(
    state: &AppState,
    team: &str,
    ids: BTreeSet<String>,
) -> HashMap<String, RunName> {
    if ids.is_empty() {
        return HashMap::new();
    }
    let table = &state.config.runs_table_name;
    let keys: Vec<Item> = ids
        .into_iter()
        .map(|id| {
            HashMap::from([
                ("team_id".to_string(), V::S(team.to_string())),
                ("run_id".to_string(), V::S(id)),
            ])
        })
        .collect();
    let Ok(ask) = KeysAndAttributes::builder()
        .set_keys(Some(keys))
        .projection_expression("run_id, ticket_id, title")
        .build()
    else {
        return HashMap::new();
    };
    match state
        .dynamo
        .batch_get_item()
        .request_items(table, ask)
        .send()
        .await
    {
        Ok(out) => out
            .responses
            .and_then(|mut r| r.remove(table))
            .unwrap_or_default()
            .iter()
            .map(|i| (str_of(i, "run_id"), run_name(i)))
            .collect(),
        Err(e) => {
            warn!(error = %e, "Usage: the runs that spent could not be read");
            HashMap::new()
        }
    }
}

/// A ticket's newest run.
async fn ticket_run(state: &AppState, team: &str, ticket: &str) -> Option<RunName> {
    state
        .dynamo
        .query()
        .table_name(&state.config.runs_table_name)
        .index_name("ticket-index")
        .key_condition_expression("team_id = :t AND ticket_id = :k")
        .expression_attribute_values(":t", V::S(team.to_string()))
        .expression_attribute_values(":k", V::S(ticket.to_string()))
        .limit(50)
        .send()
        .await
        .ok()?
        .items()
        .iter()
        .map(run_name)
        .max_by(|a, b| a.run_id.cmp(&b.run_id))
}

/// A pull request's last review: its title and the session to open.
async fn last_review(
    state: &AppState,
    team: &str,
    repo: &str,
    number: u64,
) -> Option<(String, Option<String>)> {
    let out = state
        .dynamo
        .query()
        .table_name(&state.config.settings_table_name)
        .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
        .expression_attribute_values(":pk", V::S(team.to_string()))
        .expression_attribute_values(":p", V::S(format!("REVIEW#{repo}#{number:0>6}#")))
        .scan_index_forward(false)
        .limit(1)
        .send()
        .await
        .ok()?;
    let i = out.items().first()?;
    Some((
        str_of(i, "pr_title"),
        common::review_session::session_id_of(i),
    ))
}

/// PUT /api/usage/watch: `{feature, ceiling_usd: number | null}` sets or
/// clears a daily limit; `{feature, resume: true}` resumes a paused feature for
/// the rest of the UTC day. Admins and owners only.
pub async fn put_watch(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<Value>,
) -> Result<StatusCode, StatusCode> {
    claims.require_role(3)?;
    let feature = body["feature"].as_str().ok_or(StatusCode::BAD_REQUEST)?;
    let team_wide = feature == tw::TEAM;
    if !tw::pausable(feature) && !team_wide {
        return Err(StatusCode::BAD_REQUEST);
    }
    let table = &state.config.settings_table_name;
    if body["resume"].as_bool() == Some(true) {
        let day = chrono::Utc::now().format("%Y-%m-%d").to_string();
        // One more day's limit from what it has spent now.
        let spent = tw::try_day(
            &state.dynamo,
            &state.config.analytics_table_name,
            &claims.team_id,
            &day,
        )
        .await
        .map_err(|e| {
            error!("Failed to read today's spend for a resume: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
        let from = if team_wide {
            tw::automatic_usd(&spent)
        } else {
            spent.get(feature).map(|s| s.usd).unwrap_or(0.0)
        };
        audit(
            &state,
            &claims,
            format!("{} resumed for today at ${from:.2}", tw::who(feature)),
        )
        .await?;
        tw::resume(&state.dynamo, table, &claims.team_id, feature, &day, from)
            .await
            .map_err(|e| {
                error!("Failed to resume a feature: {e}");
                StatusCode::INTERNAL_SERVER_ERROR
            })?;
        return Ok(StatusCode::OK);
    }
    if team_wide {
        return Err(StatusCode::BAD_REQUEST);
    }
    let usd = match body.get("ceiling_usd") {
        Some(Value::Null) => None,
        Some(v) => match v.as_f64() {
            Some(n) if n > 0.0 && n < 100_000.0 => Some(n),
            _ => return Err(StatusCode::BAD_REQUEST),
        },
        None => return Err(StatusCode::BAD_REQUEST),
    };
    audit(
        &state,
        &claims,
        format!(
            "{} daily limit set to {}",
            usage::feature::label(feature),
            usd.map_or("the default".to_string(), |n| format!("${n:.2}"))
        ),
    )
    .await?;
    tw::set_ceiling(&state.dynamo, table, &claims.team_id, feature, usd)
        .await
        .map_err(|e| {
            error!("Failed to set a daily limit: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    Ok(StatusCode::OK)
}

/// One line in the team's audit log; the change is refused when it can't be
/// written, so no limit changes without a record of it.
async fn audit(state: &AppState, claims: &Claims, detail: String) -> Result<(), StatusCode> {
    super::roles::record(
        state,
        claims,
        super::roles::AuditEntry {
            action: "token_limits",
            role_id: "",
            role_name: "",
            detail,
        },
    )
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

// ── The Token limits page's daily limits ────────────────────────────────────

/// GET /api/usage/daily-limits: the team's daily limit, each feature's, the
/// features turned off and the work never paused, with today's spend
/// against each. Admins and owners only.
pub async fn get_daily_limits(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    claims.require_role(3)?;
    daily_limits_now(&state, &claims.team_id).await.map(Json)
}

pub(crate) async fn daily_limits_now(state: &AppState, team: &str) -> Result<Value, StatusCode> {
    let now = chrono::Utc::now();
    let (view, settings) = tokio::join!(
        sv::load(
            &state.dynamo,
            &state.config.analytics_table_name,
            team,
            Period::Today,
            None,
            now
        ),
        tw::load_settings(&state.dynamo, &state.config.settings_table_name, team),
    );
    let view = view.map_err(|e| {
        error!("Failed to read today's usage for the daily limits: {e}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    Ok(limits_body(&settings, &view.today, &view.past, now))
}

/// PUT /api/usage/daily-limits: `{team_usd: number | null, features:
/// [{feature, usd: number | null, off: bool}]}`, written whole. A feature
/// left out keeps the default and is on. Answers with the limits as saved.
pub async fn put_daily_limits(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let fail = |code: StatusCode, why: &str| (code, Json(json!({ "error": why })));
    let allowed = claims.require_role(3);
    allowed.map_err(|c| fail(c, "Only admins and the owner can change the limits."))?;
    let limits =
        tw::DailyLimits::from_body(&body).map_err(|e| fail(StatusCode::BAD_REQUEST, &e))?;
    let table = &state.config.settings_table_name;
    let before = tw::load_settings(&state.dynamo, table, &claims.team_id).await;
    let changes = limits.changes_from(&before);
    if !changes.is_empty() {
        audit(
            &state,
            &claims,
            format!("Daily limits: {}", changes.join("; ")),
        )
        .await
        .map_err(|c| {
            fail(
                c,
                "The change couldn't be written to the audit log, so nothing was saved.",
            )
        })?;
        tw::save_limits(&state.dynamo, table, &claims.team_id, &limits)
            .await
            .map_err(|e| {
                error!("Failed to save the daily limits: {e}");
                fail(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "The limits weren't saved.",
                )
            })?;
    }
    daily_limits_now(&state, &claims.team_id)
        .await
        .map(Json)
        .map_err(|c| fail(c, "Saved, but today's use couldn't be read."))
}

/// The page's answer (pure): each limit and today's spend against it.
pub fn limits_body(
    s: &tw::WatchSettings,
    today_spend: &BTreeMap<String, tw::Spend>,
    past: &[BTreeMap<String, tw::Spend>],
    now: chrono::DateTime<chrono::Utc>,
) -> Value {
    let today = now.format("%Y-%m-%d").to_string();
    let automatic = tw::automatic_usd(today_spend);
    let team_paused = s.team_refusal(&today, automatic).is_some();
    let features: Vec<Value> = tw::limited_features()
        .into_iter()
        .map(|f| {
            let usual = tw::feature_day_median(past, f);
            let spent = today_spend.get(f).cloned().unwrap_or_default();
            let set = s.ceilings.get(f).copied();
            let off = s.off.contains(f);
            let held = !off && s.refusal(f, &today, spent.usd, usual).is_some();
            json!({
                "feature": f,
                "label": feature::label(f),
                "set_usd": set,
                "default_usd": usd(tw::ceiling_usd(None, usual)),
                "usd": usd(tw::ceiling_usd(set, usual)),
                "usual_day_usd": usd(usual),
                "spent_usd": usd(spent.usd),
                "calls": spent.calls,
                "off": off,
                "paused": held,
                "resumed": s.resumed_on(f, &today),
            })
        })
        .collect();
    let exempt: Vec<Value> = tw::exempt()
        .iter()
        .map(|f| {
            json!({
                "feature": f,
                "label": feature::label(f),
                "spent_usd": usd(today_spend.get(*f).map(|x| x.usd).unwrap_or(0.0)),
            })
        })
        .collect();
    json!({
        "day": today,
        "resets_at": (now.date_naive() + chrono::Duration::days(1))
            .and_hms_opt(0, 0, 0)
            .map(|t| t.and_utc().to_rfc3339()),
        "default": {
            "factor": tw::CEILING_FACTOR,
            "floor_usd": tw::CEILING_FLOOR_USD,
            "baseline_days": tw::BASELINE_DAYS,
        },
        "team": {
            "usd": s.team_ceiling,
            "spent_usd": usd(automatic),
            "paused": team_paused,
            "resumed": s.resumed_on(tw::TEAM, &today),
        },
        "features": features,
        "exempt": exempt,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{NaiveDate, TimeZone, Utc};

    fn day(d: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(2026, 12, d).unwrap()
    }

    fn who(usd: f64, calls: u64, name: Option<&str>, days: &[u32]) -> sv::Who {
        sv::Who {
            name: name.map(str::to_string),
            usd,
            calls,
            days: days.iter().map(|d| day(*d)).collect(),
        }
    }

    fn spent(rows: &[(&str, f64, u64)]) -> BTreeMap<String, tw::Spend> {
        rows.iter()
            .map(|(f, usd, calls)| {
                (
                    f.to_string(),
                    tw::Spend {
                        usd: *usd,
                        calls: *calls,
                        tokens: 0,
                    },
                )
            })
            .collect()
    }

    fn view(features: &[(&str, f64, u64)], current: bool) -> sv::View {
        let now = Utc.with_ymd_and_hms(2026, 12, 10, 21, 0, 0).unwrap();
        let f = spent(features);
        sv::View {
            detailed: true,
            spend: sv::Spend {
                usd: f.values().map(|s| s.usd).sum(),
                calls: f.values().map(|s| s.calls).sum(),
                features: f.clone(),
                ..Default::default()
            },
            window: sv::window(Period::Today, now, None),
            compare: None,
            month_days: None,
            who: ByWho::new(),
            who_since: None,
            today: if current { f } else { Default::default() },
            past: if current {
                vec![spent(&[("review", 2.0, 4)]); 14]
            } else {
                vec![]
            },
        }
    }

    fn answer(view: &sv::View, settings: &tw::WatchSettings) -> Value {
        body(&Parts {
            period: Period::Today,
            view,
            months: &[],
            settings,
            top: &[],
            now: Utc.with_ymd_and_hms(2026, 12, 10, 21, 0, 0).unwrap(),
            provider: "anthropic",
        })
    }

    #[test]
    fn features_are_by_dollars_and_calls_with_no_feature_are_last() {
        let v = view(
            &[
                ("other", 9.0, 2),
                ("review", 3.0, 8),
                ("reward_judge", 5.0, 1),
            ],
            true,
        );
        let a = answer(&v, &Default::default());
        let names: Vec<&str> = a["features"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["label"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["Reward judge", "PR reviews", "Other"]);
        // Nothing in the answer makes unnamed spend something to act on.
        let text = a.to_string();
        assert!(!text.contains("unattributed") && !text.contains("no feature"));
        let sum: f64 = a["features"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["usd"].as_f64().unwrap())
            .sum();
        assert_eq!(sum, a["total"]["usd"].as_f64().unwrap());
        assert!(a["prices"]["source"]
            .as_str()
            .unwrap()
            .starts_with("https://"));
        assert_eq!(a["prices"]["checked"].as_str().unwrap().len(), 10);
    }

    #[test]
    fn a_daily_limit_says_where_today_stands() {
        let v = view(&[("review", 26.0, 8), ("chat", 1.0, 1)], true);
        let mut s = tw::WatchSettings::default();
        s.ceilings.insert("app_map".into(), 12.0);
        let a = answer(&v, &s);
        let of = |f: &str| {
            a["features"]
                .as_array()
                .unwrap()
                .iter()
                .find(|x| x["feature"] == f)
                .unwrap()["daily_limit"]
                .clone()
        };
        let review = of("review");
        assert_eq!(review["usd"], 25.0);
        assert_eq!(review["paused"], true);
        assert_eq!(review["set_by_team"], false);
        assert_eq!(review["over_usual"], true);
        // Never paused: no limit to show.
        assert_eq!(of("chat"), Value::Null);
        // A limit the team set shows on a day the feature spent nothing.
        assert_eq!(of("app_map")["set_by_team"], true);
        // A month that is over has no daily limits.
        let a = answer(&view(&[("review", 26.0, 8)], false), &s);
        assert_eq!(a["features"].as_array().unwrap().len(), 1);
        assert_eq!(a["features"][0]["daily_limit"], Value::Null);
    }

    #[test]
    fn the_daily_limits_show_todays_use_against_each_and_the_default_when_none_is_set() {
        let now = Utc.with_ymd_and_hms(2026, 12, 10, 21, 0, 0).unwrap();
        let past = vec![spent(&[("app_map", 3.0, 40), ("review", 10.0, 9)]); 14];
        let today = spent(&[
            ("app_map", 9.5, 120),
            ("review", 4.0, 3),
            ("chat", 30.0, 12),
        ]);
        let mut s = tw::WatchSettings {
            team_ceiling: Some(60.0),
            ..Default::default()
        };
        s.ceilings.insert("app_map".into(), 8.0);
        s.off.insert("security_fix".into());
        let a = limits_body(&s, &today, &past, now);
        let of = |f: &str| {
            a["features"]
                .as_array()
                .unwrap()
                .iter()
                .find(|x| x["feature"] == f)
                .unwrap()
                .clone()
        };
        let map = of("app_map");
        assert_eq!(map["set_usd"], 8.0);
        assert_eq!(map["usd"], 8.0);
        assert_eq!(
            map["default_usd"], 25.0,
            "four times $3 is under the $25 floor"
        );
        assert_eq!(map["spent_usd"], 9.5);
        assert_eq!(map["paused"], true);
        let review = of("review");
        assert_eq!(review["set_usd"], Value::Null);
        assert_eq!(review["usd"], 40.0, "four times a usual $10 day");
        assert_eq!(review["paused"], false);
        assert_eq!(of("security_fix")["off"], true);
        assert_eq!(of("security_fix")["paused"], false);
        // The team's limit counts automatic work only: chat is exempt.
        assert_eq!(a["team"]["usd"], 60.0);
        assert_eq!(a["team"]["spent_usd"], 13.5);
        assert_eq!(a["team"]["paused"], false);
        let exempt: Vec<&str> = a["exempt"]
            .as_array()
            .unwrap()
            .iter()
            .map(|x| x["feature"].as_str().unwrap())
            .collect();
        assert!(exempt.contains(&"chat") && exempt.contains(&"brain"));
        assert!(!a["features"]
            .as_array()
            .unwrap()
            .iter()
            .any(|x| x["feature"] == "chat"));
        assert_eq!(a["resets_at"], "2026-12-11T00:00:00+00:00");
        assert_eq!(a["default"]["floor_usd"], 25.0);
    }

    #[test]
    fn a_spender_is_named_from_its_key() {
        let repos = vec!["Acme/web".to_string(), "Acme/web_app".to_string()];
        let pr = |repo: &str, number| Subject::Pr {
            repo: repo.into(),
            number,
        };
        // The name as it was kept.
        assert_eq!(
            subject_of("pr_acme_web_app_7", Some("pr_Acme/web_app#7"), &[]),
            pr("Acme/web_app", 7)
        );
        // Older rows: the connected repository with that reduced name.
        assert_eq!(
            subject_of("pr_acme_web_app_7", None, &repos),
            pr("Acme/web_app", 7)
        );
        assert_eq!(subject_of("pr_acme_web_7", None, &repos), pr("Acme/web", 7));
        assert_eq!(
            subject_of("pr_acme_gone_7", None, &repos),
            Subject::Gone("pull_request", "pr_acme_gone_7".into())
        );
        assert_eq!(
            subject_of("run_01abc", None, &repos),
            Subject::Run("01ABC".into())
        );
        assert_eq!(
            subject_of("ticket_web-42", None, &repos),
            Subject::Ticket("WEB-42".into())
        );
        assert_eq!(
            subject_of("ticket_sec-0a1b", None, &repos),
            Subject::Ticket("SEC-0a1b".into())
        );
    }

    #[test]
    fn a_tickets_runs_are_one_row_and_never_a_raw_id() {
        let k = |f: &str, s: &str| (f.to_string(), s.to_string());
        let rows = [
            (k("run", "run_01b"), who(5.0, 50, None, &[9, 10])),
            (k("run", "ticket_web-42"), who(2.0, 20, None, &[9])),
            (k("memory", "run_01a"), who(0.5, 2, None, &[8])),
            (k("review", "pr_acme_web_7"), who(6.0, 30, None, &[10])),
            (k("feedback", "run_01gone"), who(1.0, 3, None, &[10])),
        ];
        let big: Vec<_> = rows.iter().map(|(k, w)| (k, w)).collect();
        let repos = vec!["acme/web".to_string()];
        let subjects: Vec<Subject> = big
            .iter()
            .map(|((_, key), w)| subject_of(key, w.name.as_deref(), &repos))
            .collect();
        let run = |id: &str, title: &str| RunName {
            run_id: id.into(),
            ticket: "WEB-42".into(),
            title: title.into(),
        };
        let runs = HashMap::from([
            ("01A".to_string(), run("01A", "Old title")),
            ("01B".to_string(), run("01B", "Round cart totals")),
        ]);
        let tickets = HashMap::from([("WEB-42".to_string(), run("01B", "Round cart totals"))]);
        let out = gather(&big, &subjects, &runs, &tickets);
        assert_eq!(out.len(), 3);
        let t = &out[0];
        assert_eq!(t.subject, Subject::Ticket("WEB-42".into()));
        assert_eq!((t.usd, t.calls, t.days), (7.5, 72, 3));
        assert_eq!(t.run_id.as_deref(), Some("01B"));
        assert_eq!(t.title, "Round cart totals");
        assert_eq!(t.features, ["Ticket runs", "Memory"]);
        assert!(matches!(out[1].subject, Subject::Pr { number: 7, .. }));
        // A run whose record is gone says so; its id stays out of the answer.
        let gone = out[2].json();
        assert_eq!(gone["kind"], "run");
        assert_eq!(gone["run_id"], Value::Null);
        assert!(!gone.to_string().contains("01gone"));
    }
}
