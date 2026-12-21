//! Security fixes from the dashboard and from GitHub's webhooks
//! (`common::security_fixes` has the rules, `worker::passes::security_fixes`
//! the work).
//!
//! - `GET /api/security/overview` — the counts, the sources, the settings'
//!   switches. Any team member.
//! - `GET /api/security/findings?status=&tier=&repo=&cursor=` — the findings.
//! - `GET /api/security/findings/{id}` — one finding and its timeline.
//! - `POST /api/security/findings/{id}/dismiss` — with a reason and an
//!   optional end date; synced to the Dependabot alert when the app may.
//!   Admin.
//! - `POST /api/security/findings/{id}/reopen` — Admin.
//! - `POST /api/security/scan` — check one repository (or all) now. Admin.
//! - `GET /api/security/config`, `PUT /api/security/config` — the settings
//!   and the defaults; saving is Admin.
//! - `GET /api/security/preview` — what a dry run would open and post now.
//!   Admin.
//! - The `dependabot_alert` and `security_advisory` webhooks, and a push to
//!   a default branch that touches a dependency file, queue a
//!   `security_event` for the worker when the team turned this on.
//! - A security pull request closing or reopening, a person cancelling or
//!   closing a fix run, and a person's Retry of a fix run whose pull
//!   request is gone queue the release kinds (`common::security_release`):
//!   the findings follow what happened at once, and the worker's sweep
//!   catches what a webhook missed.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::extract::{Path, Query, State};
use axum::{http::StatusCode, Extension, Json};
use common::problems::{self, Check, Kind, ProblemState};
use common::security_fixes::{
    self as sec, Dismissed, Finding, FindingState, SecurityConfig, Status, Tier,
};
use serde::Deserialize;
use serde_json::{json, Value};
use tracing::{error, info, warn};

use crate::models::{Claims, SecurityEventMessage, WorkerMessage};
use crate::AppState;

type Item = HashMap<String, AttributeValue>;

/// Findings shown per page.
const PAGE: usize = 50;
const MAX_FINDINGS: usize = 5_000;

fn attr_s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn s(i: &Item, k: &str) -> String {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

fn bad(msg: &str) -> (StatusCode, Json<Value>) {
    (StatusCode::BAD_REQUEST, Json(json!({ "error": msg })))
}

fn code(c: StatusCode) -> (StatusCode, Json<Value>) {
    (
        c,
        Json(json!({ "error": c.canonical_reason().unwrap_or("error") })),
    )
}

async fn get_item(state: &AppState, pk: &str, sk: &str) -> Result<Option<Item>, StatusCode> {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(pk))
        .key("sk", attr_s(sk))
        .send()
        .await
        .map(|o| o.item().cloned())
        .map_err(|e| {
            error!(sk, error = %e, "security: read failed");
            StatusCode::INTERNAL_SERVER_ERROR
        })
}

/// The team's settings: saved, or the defaults.
pub(crate) async fn load_config(
    state: &AppState,
    team_id: &str,
) -> Result<Option<SecurityConfig>, StatusCode> {
    Ok(get_item(state, team_id, sec::CONFIG_SK)
        .await?
        .and_then(|i| SecurityConfig::from_json(&s(&i, "config"))))
}

pub(crate) async fn load_findings(
    state: &AppState,
    team_id: &str,
) -> Result<Vec<(Finding, FindingState)>, StatusCode> {
    let mut out = vec![];
    let mut start: Option<Item> = None;
    loop {
        let resp = state
            .dynamo
            .query()
            .table_name(&state.config.settings_table_name)
            .key_condition_expression("pk = :p AND begins_with(sk, :pfx)")
            .expression_attribute_values(":p", attr_s(team_id))
            .expression_attribute_values(":pfx", attr_s(sec::FINDING_PREFIX))
            .set_exclusive_start_key(start.take())
            .send()
            .await
            .map_err(|e| {
                error!(error = %e, "security: could not read the findings");
                StatusCode::INTERNAL_SERVER_ERROR
            })?;
        for i in resp.items() {
            if let Ok(f) = serde_json::from_str::<Finding>(&s(i, "finding")) {
                let st = serde_json::from_str(&s(i, "state")).unwrap_or_default();
                out.push((f, st));
            }
        }
        match resp.last_evaluated_key() {
            Some(k) if !k.is_empty() && out.len() < MAX_FINDINGS => start = Some(k.clone()),
            _ => break,
        }
    }
    Ok(out)
}

async fn load_finding(
    state: &AppState,
    team_id: &str,
    id: &str,
) -> Result<(Finding, FindingState), StatusCode> {
    if id.is_empty() || id.len() > 64 || !id.chars().all(|c| c.is_ascii_alphanumeric()) {
        return Err(StatusCode::NOT_FOUND);
    }
    let item = get_item(state, team_id, &sec::finding_sk(id))
        .await?
        .ok_or(StatusCode::NOT_FOUND)?;
    let f =
        serde_json::from_str::<Finding>(&s(&item, "finding")).map_err(|_| StatusCode::NOT_FOUND)?;
    let st = serde_json::from_str(&s(&item, "state")).unwrap_or_default();
    Ok((f, st))
}

async fn save_finding(
    state: &AppState,
    team_id: &str,
    f: &Finding,
    st: &FindingState,
) -> Result<(), StatusCode> {
    let fj = serde_json::to_string(f).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let sj = serde_json::to_string(st).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", attr_s(team_id))
        .item("sk", attr_s(&sec::finding_sk(&f.id)))
        .item("finding", attr_s(&fj))
        .item("state", attr_s(&sj))
        .item("status", attr_s(f.status.as_str()))
        .item("tier", attr_s(f.tier.map(|t| t.as_str()).unwrap_or("")))
        .item("repo", attr_s(&f.repo))
        .item("updated_at", attr_s(&f.updated_at))
        .send()
        .await
        .map(|_| ())
        .map_err(|e| {
            error!(error = %e, "security: could not save a finding");
            StatusCode::INTERNAL_SERVER_ERROR
        })
}

async fn add_event(state: &AppState, team_id: &str, id: &str, text: &str, link: Option<&str>) {
    let now = chrono::Utc::now();
    let n = now.timestamp_subsec_micros() % 1000;
    let mut put = state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", attr_s(team_id))
        .item("sk", attr_s(&sec::event_sk(id, &now, n)))
        .item("at", attr_s(&now.to_rfc3339()))
        .item("text", attr_s(common::truncate_str(text, 500)))
        .item(
            "ttl",
            AttributeValue::N((now.timestamp() + sec::EVENT_TTL_DAYS * 86_400).to_string()),
        );
    if let Some(l) = link {
        put = put.item("link", attr_s(l));
    }
    if let Err(e) = put.send().await {
        warn!(error = %e, "security: could not record a timeline line");
    }
}

// ── Overview ────────────────────────────────────────────────────────────

/// What the spend line reads of each month's triage rows.
pub(super) const SPEND_ATTRS: &[&str] = &["sk", "tokens", "packages"];
/// What the overview reads of each triage row.
pub(super) const TRIAGE_ATTRS: &[&str] = &["sk", "tokens"];
/// What the sources table reads of each repository's dependency row.
pub(super) const DEPS_ATTRS: &[&str] = &[
    "repo",
    "count",
    "ecosystems",
    "read_at",
    "updated_at",
    "inventory_state",
    "inventory_reason",
    "unpinned",
    "dependabot",
    "dependabot_reason",
    "osv_error",
    "osv_synced_at",
    "problem_dependabot",
    "problem_osv",
];

/// The items of one partition whose sort key starts with `prefix`, only the
/// named attributes.
async fn query_prefix(
    state: &AppState,
    pk: &str,
    prefix: &str,
    attrs: &[&str],
) -> Result<Vec<Item>, StatusCode> {
    let mut out = vec![];
    let mut start: Option<Item> = None;
    let p = common::dynamo_projection::Projection::of(attrs.iter().copied());
    for _ in 0..20 {
        let q = state
            .dynamo
            .query()
            .table_name(&state.config.settings_table_name)
            .key_condition_expression("pk = :p AND begins_with(sk, :pfx)")
            .expression_attribute_values(":p", attr_s(pk))
            .expression_attribute_values(":pfx", attr_s(prefix))
            .projection_expression(&p.expression)
            .set_expression_attribute_names(Some(p.names.clone()))
            .set_exclusive_start_key(start.take());
        let resp = q.send().await.map_err(|e| {
            error!(prefix, error = %e, "security: read failed");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
        out.extend(resp.items().iter().cloned());
        match resp.last_evaluated_key() {
            Some(k) if !k.is_empty() => start = Some(k.clone()),
            _ => break,
        }
    }
    Ok(out)
}

fn num(i: &Item, k: &str) -> u64 {
    i.get(k)
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<f64>().ok())
        .map(|f| f.max(0.0) as u64)
        .unwrap_or(0)
}

/// The later of two RFC 3339 times (either may be missing).
fn latest(a: Option<String>, b: Option<String>) -> Option<String> {
    let at = |t: &Option<String>| {
        t.as_deref()
            .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
    };
    match (at(&a), at(&b)) {
        (Some(x), Some(y)) if y > x => b,
        (Some(_), _) => a,
        (None, Some(_)) => b,
        (None, None) => a.or(b),
    }
}

/// A time as the sources panel shows it in words.
fn shown_time(t: &str) -> String {
    chrono::DateTime::parse_from_rfc3339(t)
        .map(|t| {
            t.with_timezone(&chrono::Utc)
                .format("%b %-d, %H:%M UTC")
                .to_string()
        })
        .unwrap_or_else(|_| t.to_string())
}

/// The advisory poll as the team's row keeps it (the worker's
/// `run_advisory_poll`): its last run, the checkpoint it reads on from while
/// it is behind, and the last run's failure.
#[derive(Debug, Default)]
struct AdvisoryPoll {
    run_at: Option<String>,
    read_up_to: Option<String>,
    error: Option<String>,
}

/// What the advisory feed row says: a failed poll, a poll still catching
/// up; else nothing once a webhook arrived, and until then that the poll is
/// what keeps it current.
fn advisory_feed_reason(
    webhook_at: Option<&str>,
    polled_at: Option<&str>,
    poll: &AdvisoryPoll,
) -> String {
    if let Some(e) = &poll.error {
        return format!("The last read of GitHub's advisory database failed ({e}); it is tried again within the hour.");
    }
    if let Some(t) = &poll.read_up_to {
        return format!(
            "Catching up on GitHub's advisory database: read up to {}.",
            shown_time(t)
        );
    }
    match (webhook_at, polled_at.or(poll.run_at.as_deref())) {
        (Some(_), _) => String::new(),
        // The webhook is optional: the hourly poll alone keeps the feed current.
        (None, Some(p)) => format!(
            "Read by polling GitHub's advisory database about hourly; last read {}.",
            shown_time(p)
        ),
        (None, None) => "Read by polling GitHub's advisory database about hourly; the first read runs on the next check.".into(),
    }
}

/// One check's problem across the repositories' dependency rows: the
/// repositories with a problem now (worst kind first), how many were read,
/// and the latest recovery when none has one. A row written before the
/// problem state existed reads its old fields.
struct RepoProblems {
    now: Vec<(String, problems::Problem)>,
    read: usize,
    recovered_at: Option<String>,
}

fn repo_problems(deps: &[Item], check: Check) -> RepoProblems {
    let mut out = RepoProblems {
        now: vec![],
        read: 0,
        recovered_at: None,
    };
    for i in deps {
        let mut st = problems::read_from(i, check);
        if !i.contains_key(&check.attr()) {
            st = legacy_state(i, check);
        }
        if st.current.is_none() && st.passed_at.is_none() {
            continue;
        }
        out.read += 1;
        match st.current {
            Some(p) => out.now.push((s(i, "repo"), p)),
            None => {
                if let Some(r) = st.history.first() {
                    out.recovered_at =
                        latest(out.recovered_at.take(), Some(r.recovered_at.clone()));
                }
            }
        }
    }
    let rank = |k: Kind| match k {
        Kind::DependabotNoPermission => 0,
        Kind::DependabotReadFailed | Kind::OsvReadFailed => 1,
        _ => 2,
    };
    out.now
        .sort_by_key(|(r, p)| (rank(p.kind), r.to_ascii_lowercase()));
    out
}

/// A dependency row from before the problem state: its `dependabot` and
/// `osv_error` fields, which each read rewrote.
fn legacy_state(i: &Item, check: Check) -> ProblemState {
    let mut st = ProblemState::default();
    let at = Some(s(i, "updated_at"))
        .filter(|v| !v.is_empty())
        .unwrap_or_default();
    let fail = |kind: Kind, message: String| problems::Problem {
        kind,
        message,
        since: at.clone(),
        seen_at: at.clone(),
    };
    match check {
        Check::Dependabot => {
            let reason = s(i, "dependabot_reason");
            st.current = match s(i, "dependabot").as_str() {
                "" => return st,
                "on" => None,
                "off" => Some(fail(Kind::DependabotOff, reason)),
                "no_permission" | "not_accepted" => {
                    Some(fail(Kind::DependabotNoPermission, reason))
                }
                _ => Some(fail(Kind::DependabotReadFailed, reason)),
            };
        }
        Check::Osv => {
            let e = s(i, "osv_error");
            if !e.is_empty() {
                st.current = Some(fail(
                    Kind::OsvReadFailed,
                    format!("{e}; tried again on the next check."),
                ));
            } else if s(i, "osv_synced_at").is_empty() {
                return st;
            }
        }
        _ => return st,
    }
    if st.current.is_none() {
        st.passed_at = Some(at);
    }
    st
}

/// "acme/web: …" for one repository, "2 of 5 repositories (acme/web, acme/api): …" for more.
fn repos_reason(p: &RepoProblems, total: usize) -> String {
    let Some((first, prob)) = p.now.first() else {
        return String::new();
    };
    let msg = prob.message.trim();
    if p.now.len() == 1 {
        return if total > 1 {
            format!("{first}: {msg}")
        } else {
            msg.to_string()
        };
    }
    let names: Vec<&str> = p.now.iter().take(3).map(|(r, _)| r.as_str()).collect();
    let more = if p.now.len() > 3 { ", and more" } else { "" };
    format!(
        "{} of {} repositories ({}{more}): {msg}",
        p.now.len(),
        total.max(p.now.len()),
        names.join(", ")
    )
}

/// The team's own state for a team-wide check (`problem_<check>`), when kept.
fn team_problem(team_state: &Item, check: Check) -> Option<ProblemState> {
    team_state
        .contains_key(&check.attr())
        .then(|| problems::read_from(team_state, check))
}

/// The latest recovery of a team-wide check, while nothing is wrong now.
fn recovered(st: &Option<ProblemState>) -> Option<String> {
    st.as_ref()
        .filter(|s| s.current.is_none())
        .and_then(|s| s.history.first())
        .map(|r| r.recovered_at.clone())
}

/// One row per source: what it gives, its state in plain words, when it
/// last synced, and how many findings came from it.
pub fn source_rows(
    team_state: &Item,
    kev: &Item,
    findings: &[(Finding, FindingState)],
    deps: &[Item],
) -> Value {
    let opt = |i: &Item, k: &str| Some(s(i, k)).filter(|v| !v.is_empty());
    let open: Vec<&Finding> = findings
        .iter()
        .map(|(f, _)| f)
        .filter(|f| f.status.is_open())
        .collect();
    let from = |src: &str| open.iter().filter(|f| f.advisory.source == src).count();
    // Read from every repository when there are dependency rows: the team's
    // own fields are whichever repository was read last.
    let dep_p = repo_problems(deps, Check::Dependabot);
    let osv_p = repo_problems(deps, Check::Osv);
    let total = deps.len();
    let dependabot_state = if deps.is_empty() || dep_p.read == 0 {
        s(team_state, "dependabot")
    } else {
        match dep_p.now.first().map(|(_, p)| p.kind) {
            None => "on".into(),
            Some(Kind::DependabotOff) => "off".into(),
            Some(Kind::DependabotNoPermission) => "no_permission".into(),
            Some(_) => "error".into(),
        }
    };
    let team_reason = if deps.is_empty() || dep_p.read == 0 {
        opt(team_state, "dependabot_reason")
    } else {
        Some(repos_reason(&dep_p, total)).filter(|r| !r.is_empty())
    };
    let (d_state, d_reason) = match dependabot_state.as_str() {
        "" => ("never", "Read on the first check of each repository.".to_string()),
        "on" => ("ok", String::new()),
        "off" => ("off", team_reason.clone().unwrap_or_else(|| "Dependabot alerts are turned off for a repository; turn them on in its Settings, Code security.".into())),
        "not_accepted" | "no_permission" => ("needs_permission", team_reason.clone().unwrap_or_else(|| "The GitHub App needs Dependabot alerts: read.".into())),
        _ => ("error", team_reason.clone().unwrap_or_else(|| "The last read of Dependabot's alerts failed; the next check tries again.".into())),
    };
    let osv_error = if deps.is_empty() || osv_p.read == 0 {
        opt(team_state, "osv_error").map(|e| format!("{e}; tried again on the next check."))
    } else {
        Some(repos_reason(&osv_p, total)).filter(|r| !r.is_empty())
    };
    let osv_synced = opt(team_state, "osv_synced_at");
    let adv_at = opt(team_state, "advisory_event_at");
    let adv_polled = opt(team_state, "advisory_polled_at");
    let poll_p = team_problem(team_state, Check::AdvisoryPoll);
    let poll = AdvisoryPoll {
        run_at: opt(team_state, "advisory_poll_run_at"),
        read_up_to: opt(team_state, "advisory_poll_from"),
        // The poll's problem state when kept; its last run's field before.
        error: match &poll_p {
            Some(p) => p.current.as_ref().map(|_| {
                opt(team_state, "advisory_poll_error")
                    .unwrap_or_else(|| "GitHub didn't answer".into())
            }),
            None => opt(team_state, "advisory_poll_error"),
        },
    };
    // The poll has read something: it finished once, keeps a checkpoint, or
    // ran (a run that read pages but lost its checkpoint save still polled).
    let poll_read = adv_polled.is_some() || poll.read_up_to.is_some() || poll.run_at.is_some();
    let epss_p = team_problem(team_state, Check::Epss);
    let epss_error = epss_p
        .as_ref()
        .and_then(|p| p.current.as_ref())
        .map(|p| p.message.clone());
    let poll_synced = latest(
        adv_polled.clone(),
        poll.run_at.clone().filter(|_| poll.read_up_to.is_some()),
    );
    let kev_at = opt(kev, "synced_at");
    let epss_at = opt(team_state, "epss_synced_at");
    json!([
        {
            "id": "dependabot",
            "name": "Dependabot alerts",
            "gives": "GitHub's own alerts for each repository's dependencies, with scope and the dependency path.",
            "state": d_state,
            "access": if dependabot_state.is_empty() { "on" } else { dependabot_state.as_str() },
            "reason": d_reason,
            "recovered_at": if d_state == "ok" { dep_p.recovered_at.clone() } else { None },
            "synced_at": opt(team_state, "dependabot_checked_at"),
            "count": open.iter().filter(|f| f.dependabot_alert.is_some() || f.advisory.source == "dependabot").count(),
        },
        {
            "id": "osv",
            "name": "OSV (by API)",
            "gives": "Open Source Vulnerabilities: every package and version in the dependency lists, matched against advisories from GitHub, PyPI, Go, RustSec and more.",
            "state": match (&osv_error, &osv_synced) {
                (Some(_), _) => "error",
                (None, Some(_)) => "ok",
                _ => "never",
            },
            "reason": osv_error.clone().unwrap_or_default(),
            "recovered_at": if osv_error.is_none() { osv_p.recovered_at.clone() } else { None },
            "synced_at": osv_synced,
            "count": from("osv"),
        },
        {
            "id": "github_advisory",
            "name": "GitHub advisory feed",
            "gives": "New and changed GitHub advisories (the security_advisory webhook, and GitHub's advisory database read about hourly), matched against the dependency lists.",
            "state": if poll.error.is_some() { "error" } else if adv_at.is_some() || poll_read { "ok" } else { "never" },
            "reason": advisory_feed_reason(adv_at.as_deref(), adv_polled.as_deref(), &poll),
            "recovered_at": recovered(&poll_p),
            "synced_at": latest(adv_at.clone(), poll_synced.clone()),
            "webhook_at": adv_at,
            "polled_at": adv_polled,
            "poll": {
                "run_at": poll.run_at,
                "synced_at": poll_synced,
                "caught_up": adv_polled.is_some() && poll.read_up_to.is_none() && poll.error.is_none(),
                "read_up_to": poll.read_up_to,
                "error": poll.error,
            },
            "count": from("github_advisory"),
        },
        {
            "id": "kev",
            "name": "CISA known exploited list",
            "gives": "Vulnerabilities attackers are using now, with CISA's due date. A listed one that your running code loads goes to the top tier (P0).",
            "state": if kev_at.is_some() { "ok" } else { "never" },
            "reason": if kev_at.is_some() { String::new() } else { "Read once a day on the first check.".into() },
            "synced_at": kev_at,
            "count": open.iter().filter(|f| f.advisory.kev).count(),
            "listed": num(kev, "count"),
        },
        {
            "id": "epss",
            "name": "FIRST EPSS",
            "gives": "The chance each vulnerability is exploited in the next 30 days. 0.1 or more raises the tier.",
            "state": if epss_error.is_some() { "error" } else if epss_at.is_some() { "ok" } else { "never" },
            "reason": match (&epss_error, &epss_at) {
                (Some(e), _) => e.clone(),
                (None, Some(_)) => String::new(),
                (None, None) => "Read once a day for open findings.".into(),
            },
            "recovered_at": recovered(&epss_p),
            "synced_at": epss_at,
            "count": open.iter().filter(|f| f.advisory.epss.is_some()).count(),
        },
    ])
}

/// The dependency inventory per repository, and the reason a repository's
/// couldn't be read.
/// When a read dependency list is read again (a push to the default branch
/// that changes a dependency file queues a read; the daily check is the
/// backstop), and what is checked against it in between.
pub const NEXT_READ: &str = "Read again whenever a dependency file changes on the default branch, and daily; new GitHub advisories are checked against it as they arrive.";

/// `team_state`: the team's row, whose Dependabot state a repository's is
/// shown only when it differs from.
pub fn repo_rows(deps: &[Item], cfg: &SecurityConfig, team_state: &Item) -> Value {
    let team_dependabot = (
        s(team_state, "dependabot"),
        s(team_state, "dependabot_reason"),
    );
    let mut rows: Vec<Value> = deps
        .iter()
        .map(|i| {
            let ecos: BTreeMap<String, u64> =
                serde_json::from_str(&s(i, "ecosystems")).unwrap_or_default();
            let state = Some(s(i, "inventory_state"))
                .filter(|v| !v.is_empty())
                .unwrap_or_else(|| "ok".into());
            let read_at = Some(s(i, "read_at"))
                .filter(|v| !v.is_empty())
                .or_else(|| Some(s(i, "updated_at")).filter(|v| !v.is_empty()));
            let own = (s(i, "dependabot"), s(i, "dependabot_reason"));
            let (dependabot, dependabot_reason) = if own.0.is_empty() || own == team_dependabot {
                (None, String::new())
            } else {
                (Some(own.0), own.1)
            };
            json!({
                "repo": s(i, "repo"),
                "packages": num(i, "count"),
                "ecosystems": ecos,
                "next_read": if read_at.is_some() { NEXT_READ } else { "" },
                "read_at": read_at,
                "branch": Some(s(i, "branch")).filter(|v| !v.is_empty()),
                "state": state,
                "reason": s(i, "inventory_reason"),
                "unpinned": num(i, "unpinned"),
                "dependabot": dependabot,
                "dependabot_reason": dependabot_reason,
                "osv_error": Some(s(i, "osv_error")).filter(|v| !v.is_empty()),
            })
        })
        .collect();
    if let sec::Repos::List(l) = &cfg.repos {
        for r in l {
            if !rows.iter().any(|x| {
                x["repo"]
                    .as_str()
                    .is_some_and(|x| x.eq_ignore_ascii_case(r))
            }) {
                rows.push(json!({
                    "repo": r, "packages": 0, "ecosystems": {}, "read_at": null, "state": "not_read",
                    "reason": "Not read yet: the next security check reads it.",
                    "unpinned": 0, "dependabot": null, "dependabot_reason": "", "osv_error": null, "next_read": "",
                }));
            }
        }
    }
    rows.sort_by(|a, b| {
        a["repo"]
            .as_str()
            .unwrap_or("")
            .to_ascii_lowercase()
            .cmp(&b["repo"].as_str().unwrap_or("").to_ascii_lowercase())
    });
    Value::Array(rows)
}

/// Tokens spent by one feature in an analytics period item.
async fn feature_tokens(state: &AppState, team_id: &str, period: &str, feature: &str) -> u64 {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.analytics_table_name)
        .key("team_id", attr_s(team_id))
        .key("period", attr_s(period))
        .send()
        .await
        .ok()
        .and_then(|o| o.item().cloned());
    common::usage::feature_totals(item.as_ref())
        .into_iter()
        .find(|(f, _)| f == feature)
        .map(|(_, u)| u.total())
        .unwrap_or(0)
}

/// Today's and this month's spend and the day's limits.
async fn spend(state: &AppState, team_id: &str, cfg: &SecurityConfig) -> Result<Value, StatusCode> {
    let now = chrono::Utc::now();
    let day = now.format("%Y%m%d").to_string();
    let month = now.format("%Y%m").to_string();
    let triage = query_prefix(state, team_id, &format!("SECTRIAGE#{month}"), SPEND_ATTRS).await?;
    let today = triage
        .iter()
        .find(|i| s(i, "sk") == format!("SECTRIAGE#{day}"));
    let runs = get_item(state, team_id, &format!("SECRUNS#{day}"))
        .await?
        .unwrap_or_default();
    let cards = get_item(state, team_id, &format!("SECCARDS#{day}"))
        .await?
        .unwrap_or_default();
    let fix_day = feature_tokens(
        state,
        team_id,
        &format!("DAY#{}", now.format("%Y-%m-%d")),
        common::usage::feature::SECURITY_FIX,
    )
    .await;
    let fix_month = feature_tokens(
        state,
        team_id,
        &now.format("%Y-%m").to_string(),
        common::usage::feature::SECURITY_FIX,
    )
    .await;
    let triage_month: u64 = triage.iter().map(|i| num(i, "tokens")).sum();
    Ok(json!({
        "triage": {
            "packages_today": today.map(|i| num(i, "packages")).unwrap_or(0),
            "tokens_today": today.map(|i| num(i, "tokens")).unwrap_or(0),
            "tokens_limit": cfg.triage_tokens_per_day,
            "tokens_month": triage_month,
        },
        "fix": {
            "runs_today": num(&runs, "runs"),
            "runs_limit": cfg.max_fix_runs_per_day,
            "tokens_today": fix_day,
            "tokens_limit": cfg.max_fix_tokens_per_day,
            "tokens_month": fix_month,
        },
        "cards": {
            "today": num(&cards, "cards"),
            "limit": cfg.max_cards_per_day,
        },
        "tokens_month": triage_month + fix_month,
    }))
}

/// GET /api/security/overview
pub async fn overview(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    let cfg = load_config(&state, &claims.team_id)
        .await?
        .unwrap_or_default();
    let findings = load_findings(&state, &claims.team_id).await?;
    let now = chrono::Utc::now();
    let mut out = sec::overview_counts(&findings, now);
    let team_state = get_item(&state, &claims.team_id, sec::STATE_SK)
        .await?
        .unwrap_or_default();
    let kev = get_item(&state, sec::GLOBAL_PK, sec::KEV_SK)
        .await?
        .unwrap_or_default();
    let opt = |i: &Item, k: &str| Some(s(i, k)).filter(|v| !v.is_empty());
    let dependabot = match s(&team_state, "dependabot").as_str() {
        "off" => "off",
        "no_permission" => "no_permission",
        "not_accepted" => "not_accepted",
        "error" => "error",
        // Not read yet: "on" until a read says otherwise.
        _ => "on",
    };
    out["enabled"] = json!(cfg.enabled);
    out["dry_run"] = json!(cfg.dry_run);
    out["bundle"] = json!(cfg.bundle);
    out["sources"] = json!({
        "dependabot": dependabot,
        "dependabot_reason": opt(&team_state, "dependabot_reason"),
        "osv": { "synced_at": opt(&team_state, "osv_synced_at"), "mode": "api" },
        "kev_synced_at": opt(&kev, "synced_at"),
        "epss_synced_at": opt(&team_state, "epss_synced_at"),
        "repository_advisories": sec::repo_advisories_source(&s(&team_state, "repository_advisories")),
    });
    let deps = query_prefix(&state, &claims.team_id, sec::DEPS_PREFIX, DEPS_ATTRS).await?;
    let rows = source_rows(&team_state, &kev, &findings, &deps);
    // The Dependabot state the banner and the row read: every repository's.
    let dep_row = rows
        .as_array()
        .and_then(|r| r.iter().find(|r| r["id"] == "dependabot"))
        .cloned()
        .unwrap_or_default();
    let dep_access = dep_row["access"].as_str().unwrap_or("on").to_string();
    out["sources"]["dependabot"] = json!(match dep_access.as_str() {
        "off" | "no_permission" | "not_accepted" | "error" => dep_access.as_str(),
        _ => "on",
    });
    out["sources"]["dependabot_reason"] =
        json!(dep_row["reason"].as_str().filter(|r| !r.is_empty()));
    let permission_missing = matches!(dep_access.as_str(), "no_permission" | "not_accepted");
    out["source_rows"] = rows;
    out["repos"] = repo_rows(&deps, &cfg, &team_state);
    out["spend"] = spend(&state, &claims.team_id, &cfg).await?;
    out["permission_missing"] = json!(permission_missing);
    Ok(Json(out))
}

// ── Groups ──────────────────────────────────────────────────────────────

#[derive(Deserialize, Default, Clone, Debug)]
pub struct GroupQuery {
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub tier: Option<String>,
    #[serde(default)]
    pub repo: Option<String>,
    /// Matches the package, an advisory id or title.
    #[serde(default)]
    pub q: Option<String>,
    /// `tier` (default), `due`, `package`.
    #[serde(default)]
    pub sort: Option<String>,
    #[serde(default)]
    pub cursor: Option<String>,
}

/// One page of the list: its groups, how many match, the next page's
/// cursor and how many of the matching groups can get a fix PR now (what
/// "select all that match" selects).
#[derive(Debug)]
pub struct GroupPage {
    pub page: Vec<sec::Group>,
    pub total: usize,
    pub next: Option<String>,
    pub fixable: usize,
}

/// Pure: the groups a query shows, in order, and the next page's cursor.
pub fn group_page(
    findings: &[(Finding, FindingState)],
    q: &GroupQuery,
) -> Result<GroupPage, StatusCode> {
    let offset: usize = match q.cursor.as_deref().filter(|c| !c.is_empty()) {
        Some(c) => c.parse().map_err(|_| StatusCode::BAD_REQUEST)?,
        None => 0,
    };
    let list = matching_groups(findings, q)?;
    let total = list.len();
    let fixable = list.iter().filter(|g| group_fixable(g)).count();
    let page: Vec<sec::Group> = list.into_iter().skip(offset).take(PAGE).collect();
    let next = (offset + PAGE < total).then(|| (offset + PAGE).to_string());
    Ok(GroupPage {
        page,
        total,
        next,
        fixable,
    })
}

/// Whether a group can get a fix PR now: the dashboard's checkbox is on
/// exactly for these (open, a fixed version, no open PR, no run on it).
pub fn group_fixable(g: &sec::Group) -> bool {
    matches!(g.status, Status::Open | Status::NoFix)
        && g.fixed_version.is_some()
        && !g.pr.as_ref().is_some_and(|p| p.state == "open")
}

/// Pure: every group the list's filters match, in the list's order (the
/// cursor is ignored). The list and "select all that match" both read it,
/// so they never disagree.
pub fn matching_groups(
    findings: &[(Finding, FindingState)],
    q: &GroupQuery,
) -> Result<Vec<sec::Group>, StatusCode> {
    let status = q.status.as_deref().unwrap_or("open");
    if !matches!(status, "open" | "fixed" | "dismissed" | "all") {
        return Err(StatusCode::BAD_REQUEST);
    }
    let tier = match q.tier.as_deref().filter(|t| !t.is_empty()) {
        Some(t) => Some(Tier::parse(t).ok_or(StatusCode::BAD_REQUEST)?),
        None => None,
    };
    let repo = q.repo.as_deref().filter(|r| !r.is_empty());
    if repo.is_some_and(|r| !sec::valid_repo(r)) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let needle =
        q.q.as_deref()
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty());
    let mut list: Vec<sec::Group> = sec::groups(findings)
        .into_iter()
        .filter(|g| match status {
            "open" => g.status.is_open(),
            "fixed" => g.status == Status::Fixed,
            "dismissed" => matches!(g.status, Status::Dismissed | Status::Withdrawn),
            _ => true,
        })
        .filter(|g| tier.is_none_or(|t| g.tier == Some(t)))
        .filter(|g| repo.is_none_or(|r| g.repo.eq_ignore_ascii_case(r)))
        .filter(|g| {
            needle.as_ref().is_none_or(|n| {
                g.package.to_ascii_lowercase().contains(n)
                    || g.advisories.iter().any(|a| {
                        a.title.to_ascii_lowercase().contains(n)
                            || a.ids.iter().any(|i| i.to_ascii_lowercase().contains(n))
                    })
            })
        })
        .collect();
    match q.sort.as_deref().unwrap_or("tier") {
        "tier" => {}
        "due" => list.sort_by(|a, b| a.due_at.cmp(&b.due_at).then_with(|| a.tier.cmp(&b.tier))),
        "package" => list.sort_by(|a, b| {
            a.package
                .to_ascii_lowercase()
                .cmp(&b.package.to_ascii_lowercase())
                .then_with(|| a.version.cmp(&b.version))
        }),
        _ => return Err(StatusCode::BAD_REQUEST),
    }
    Ok(list)
}

/// GET /api/security/groups: one row per fix (a package at one version),
/// with every advisory it clears.
pub async fn list_groups(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<GroupQuery>,
) -> Result<Json<Value>, StatusCode> {
    let findings = load_findings(&state, &claims.team_id).await?;
    let GroupPage {
        page,
        total,
        next,
        fixable,
    } = group_page(&findings, &q)?;
    let advisories: usize = page.iter().map(|g| g.advisories.len()).sum();
    let waiting: HashMap<String, Option<String>> = findings
        .iter()
        .map(|(f, _)| (f.id.clone(), f.waiting.clone()))
        .collect();
    let rows: Vec<Value> = page
        .iter()
        .map(|g| {
            let mut v = serde_json::to_value(g).unwrap_or_default();
            v["waiting"] = json!(g
                .finding_ids
                .iter()
                .find_map(|id| waiting.get(id).cloned().flatten()));
            v["evidence"] = json!(findings
                .iter()
                .find(|(f, _)| g.finding_ids.first() == Some(&f.id))
                .and_then(|(f, _)| f.evidence.clone()));
            v
        })
        .collect();
    Ok(Json(
        json!({ "groups": rows, "total": total, "fixable_total": fixable, "advisories_on_page": advisories, "next_cursor": next }),
    ))
}

// ── Insights ────────────────────────────────────────────────────────────

#[derive(Deserialize, Default)]
pub struct InsightsQuery {
    #[serde(default)]
    pub days: Option<i64>,
}

/// GET /api/security/insights?days=30: Analytics' security section.
pub async fn insights(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<InsightsQuery>,
) -> Result<Json<Value>, StatusCode> {
    let days = q.days.unwrap_or(30).clamp(7, 365);
    let findings = load_findings(&state, &claims.team_id).await?;
    let now = chrono::Utc::now();
    let from = (now - chrono::Duration::days(days))
        .format("%Y%m%d")
        .to_string();
    let triage = query_prefix(&state, &claims.team_id, "SECTRIAGE#", TRIAGE_ATTRS).await?;
    let mut spend: BTreeMap<String, u64> = BTreeMap::new();
    for i in &triage {
        let d = s(i, "sk").trim_start_matches("SECTRIAGE#").to_string();
        if d.len() == 8 && d >= from {
            spend.insert(
                format!("{}-{}-{}", &d[..4], &d[4..6], &d[6..8]),
                num(i, "tokens"),
            );
        }
    }
    let mut out = sec::insights(&findings, &spend, now, days);
    out["fix_tokens_month"] = json!(
        feature_tokens(
            &state,
            &claims.team_id,
            &now.format("%Y-%m").to_string(),
            common::usage::feature::SECURITY_FIX
        )
        .await
    );
    out["enabled"] = json!(load_config(&state, &claims.team_id)
        .await?
        .is_some_and(|c| c.enabled));
    Ok(Json(out))
}

// ── Findings ────────────────────────────────────────────────────────────

#[derive(Deserialize, Default)]
pub struct ListQuery {
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub tier: Option<String>,
    #[serde(default)]
    pub repo: Option<String>,
    #[serde(default)]
    pub cursor: Option<String>,
}

/// Pure: the findings a list query shows, in order (tier, then due date),
/// and the cursor of the next page.
pub fn list_page(
    findings: Vec<Finding>,
    q: &ListQuery,
) -> Result<(Vec<Finding>, Option<String>), StatusCode> {
    let status = q.status.as_deref().unwrap_or("open");
    if !matches!(status, "open" | "fixed" | "dismissed" | "all") {
        return Err(StatusCode::BAD_REQUEST);
    }
    let tier = match q.tier.as_deref().filter(|t| !t.is_empty()) {
        Some(t) => Some(Tier::parse(t).ok_or(StatusCode::BAD_REQUEST)?),
        None => None,
    };
    let repo = q.repo.as_deref().filter(|r| !r.is_empty());
    if repo.is_some_and(|r| !sec::valid_repo(r)) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let offset: usize = match q.cursor.as_deref().filter(|c| !c.is_empty()) {
        Some(c) => c.parse().map_err(|_| StatusCode::BAD_REQUEST)?,
        None => 0,
    };
    let mut list: Vec<Finding> = findings
        .into_iter()
        .filter(|f| match status {
            "open" => f.status.is_open(),
            "fixed" => f.status == Status::Fixed,
            "dismissed" => matches!(f.status, Status::Dismissed | Status::Withdrawn),
            _ => true,
        })
        .filter(|f| tier.is_none_or(|t| f.tier == Some(t)))
        .filter(|f| repo.is_none_or(|r| f.repo.eq_ignore_ascii_case(r)))
        .collect();
    list.sort_by(|a, b| {
        a.tier
            .unwrap_or(Tier::P3)
            .cmp(&b.tier.unwrap_or(Tier::P3))
            .then_with(|| a.due_at.cmp(&b.due_at))
            .then_with(|| a.id.cmp(&b.id))
    });
    let total = list.len();
    let page: Vec<Finding> = list.into_iter().skip(offset).take(PAGE).collect();
    let next = (offset + PAGE < total).then(|| (offset + PAGE).to_string());
    Ok((page, next))
}

/// GET /api/security/findings
pub async fn list_findings(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<ListQuery>,
) -> Result<Json<Value>, StatusCode> {
    let findings = load_findings(&state, &claims.team_id).await?;
    let (page, next) = list_page(findings.into_iter().map(|(f, _)| f).collect(), &q)?;
    Ok(Json(json!({ "findings": page, "next_cursor": next })))
}

/// GET /api/security/findings/{id}
pub async fn get_finding(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
) -> Result<Json<Value>, StatusCode> {
    let (f, _) = load_finding(&state, &claims.team_id, &id).await?;
    let mut timeline = vec![];
    let mut start: Option<Item> = None;
    for _ in 0..10 {
        let resp = state
            .dynamo
            .query()
            .table_name(&state.config.settings_table_name)
            .key_condition_expression("pk = :p AND begins_with(sk, :pfx)")
            .expression_attribute_values(":p", attr_s(&claims.team_id))
            .expression_attribute_values(":pfx", attr_s(&sec::event_prefix(&f.id)))
            .set_exclusive_start_key(start.take())
            .send()
            .await
            .map_err(|e| {
                error!(error = %e, "security: could not read the timeline");
                StatusCode::INTERNAL_SERVER_ERROR
            })?;
        for i in resp.items() {
            let link = s(i, "link");
            timeline.push(json!({
                "at": s(i, "at"),
                "text": s(i, "text"),
                "link": if link.is_empty() { Value::Null } else { json!(link) },
            }));
        }
        match resp.last_evaluated_key() {
            Some(k) if !k.is_empty() => start = Some(k.clone()),
            _ => break,
        }
    }
    Ok(Json(json!({ "finding": f, "timeline": timeline })))
}

#[derive(Deserialize)]
pub struct DismissBody {
    pub reason: String,
    #[serde(default)]
    pub until: Option<String>,
}

/// Pure: a dismissal's reason and end date, checked.
pub fn check_dismiss(
    b: &DismissBody,
    today: chrono::NaiveDate,
) -> Result<(String, Option<String>), &'static str> {
    let reason = b.reason.trim();
    if reason.is_empty() {
        return Err("a reason is required");
    }
    if reason.chars().count() > 500 {
        return Err("the reason is at most 500 characters");
    }
    let until = match b.until.as_deref().map(str::trim).filter(|u| !u.is_empty()) {
        None => None,
        Some(u) => {
            let d = chrono::NaiveDate::parse_from_str(u.get(..10).unwrap_or(u), "%Y-%m-%d")
                .map_err(|_| "until is a date (YYYY-MM-DD)")?;
            if d < today {
                return Err("until is in the past");
            }
            Some(d.format("%Y-%m-%d").to_string())
        }
    };
    Ok((reason.to_string(), until))
}

/// GitHub's reason word for a dismissal, from the verdict.
pub fn dismissed_reason(f: &Finding) -> &'static str {
    match f.verdict {
        sec::Verdict::NotReachable | sec::Verdict::NotLoaded => "not_used",
        _ => "tolerable_risk",
    }
}

/// Changes the finding's Dependabot alert; whether GitHub took it. A refusal
/// (no write permission) leaves it recorded in CoderHelm only.
async fn sync_alert(state: &AppState, team_id: &str, f: &Finding, body: &Value) -> bool {
    let Some(alert) = &f.dependabot_alert else {
        return false;
    };
    let Ok(iid) = super::api::get_team_installation_id(state, team_id).await else {
        return false;
    };
    let Ok(token) = crate::auth::github_app::get_installation_token(state, iid).await else {
        return false;
    };
    let url = format!(
        "https://api.github.com/repos/{}/dependabot/alerts/{}",
        f.repo, alert.number
    );
    match state
        .http
        .patch(&url)
        .header("Authorization", format!("Bearer {token}"))
        .header("Accept", "application/vnd.github+json")
        .header("User-Agent", "Coderhelm-bot")
        .json(&common::outbound_text::scrub_payload(body))
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => true,
        Ok(r) => {
            info!(repo = %f.repo, alert = alert.number, status = r.status().as_u16(), "security: the Dependabot alert wasn't changed (recorded in CoderHelm only)");
            false
        }
        Err(e) => {
            warn!(repo = %f.repo, error = %e, "security: could not reach GitHub for the Dependabot alert");
            false
        }
    }
}

/// POST /api/security/findings/{id}/dismiss
pub async fn dismiss(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
    Json(body): Json<DismissBody>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    claims.require_role(3).map_err(code)?;
    let (reason, until) = check_dismiss(&body, chrono::Utc::now().date_naive()).map_err(bad)?;
    let (mut f, st) = load_finding(&state, &claims.team_id, &id)
        .await
        .map_err(code)?;
    let now = chrono::Utc::now().to_rfc3339();
    f.status = Status::Dismissed;
    f.dismissed = Some(Dismissed {
        by: claims.email.clone(),
        reason: reason.clone(),
        until: until.clone(),
        at: now.clone(),
    });
    f.updated_at = now;
    save_finding(&state, &claims.team_id, &f, &st)
        .await
        .map_err(code)?;
    super::foryou_decisions::decided(&state, &claims).await;
    let synced = sync_alert(
        &state,
        &claims.team_id,
        &f,
        &json!({
            "state": "dismissed",
            "dismissed_reason": dismissed_reason(&f),
            "dismissed_comment": common::truncate_str(&format!("Dismissed in CoderHelm by {}: {reason}", claims.email), 280),
        }),
    )
    .await;
    add_event(
        &state,
        &claims.team_id,
        &f.id,
        &format!(
            "Dismissed by {}: {reason}{}{}",
            claims.email,
            until
                .as_deref()
                .map(|u| format!(" (until {u})"))
                .unwrap_or_default(),
            if synced {
                ". The Dependabot alert was dismissed too"
            } else {
                ""
            }
        ),
        None,
    )
    .await;
    info!(team = %claims.team_id, finding = %f.id, by = %claims.email, synced, "Security finding dismissed");
    Ok(Json(json!({ "finding": f, "synced": synced })))
}

/// POST /api/security/findings/{id}/reopen
pub async fn reopen(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
) -> Result<Json<Value>, StatusCode> {
    claims.require_role(3)?;
    let (mut f, st) = load_finding(&state, &claims.team_id, &id).await?;
    let was_dismissed = f.status == Status::Dismissed;
    f.status = match &f.pr {
        Some(p) if p.state == "open" => Status::PrOpen,
        _ => Status::Open,
    };
    f.dismissed = None;
    f.updated_at = chrono::Utc::now().to_rfc3339();
    save_finding(&state, &claims.team_id, &f, &st).await?;
    super::foryou_decisions::decided(&state, &claims).await;
    let synced =
        was_dismissed && sync_alert(&state, &claims.team_id, &f, &json!({ "state": "open" })).await;
    add_event(
        &state,
        &claims.team_id,
        &f.id,
        &format!(
            "Reopened by {}{}",
            claims.email,
            if synced {
                ". The Dependabot alert was reopened too"
            } else {
                ""
            }
        ),
        None,
    )
    .await;
    Ok(Json(json!({ "finding": f, "synced": synced })))
}

#[derive(Deserialize, Default)]
pub struct ScanBody {
    #[serde(default)]
    pub repo: Option<String>,
}

/// POST /api/security/scan
pub async fn scan(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    body: Option<Json<ScanBody>>,
) -> Result<(StatusCode, Json<Value>), StatusCode> {
    claims.require_role(3)?;
    let repo = body
        .and_then(|Json(b)| b.repo)
        .map(|r| r.trim().to_string())
        .filter(|r| !r.is_empty());
    if repo.as_deref().is_some_and(|r| !sec::valid_repo(r)) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let msg = WorkerMessage::SecurityEvent(SecurityEventMessage {
        team_id: claims.team_id.clone(),
        installation_id: 0,
        kind: "scan".into(),
        repo: repo.clone().unwrap_or_default(),
        ..Default::default()
    });
    super::github_webhook::send_to_queue(&state, &state.config.ticket_queue_url, &msg).await?;
    info!(team = %claims.team_id, repo = ?repo, by = %claims.email, "Security check queued");
    Ok((StatusCode::ACCEPTED, Json(json!({ "status": "queued" }))))
}

// ── Fix PRs a person asks for ───────────────────────────────────────────

/// Finding ids a request may name one by one. More is "every fix that
/// matches these filters" ([`SelectAll`]): the server resolves that set.
pub const MAX_PICKED_IDS: usize = 200;
/// The findings one request takes when it selects by filters; past it the
/// plan says which fixes go now and that the rest are left for the next
/// request (the most urgent go first). It bounds one request's writes and
/// the worker's message, never what a person can select.
pub const MAX_SELECTED_FINDINGS: usize = 1000;

/// "Every fix the list's filters match": the same filters
/// `GET /api/security/groups` takes (`status`, `tier`, `repo`, `q`; the
/// cursor and sort don't change the set), less the findings in `except_ids`.
/// Only fixes that can get a PR now count (open, a fixed version, no open
/// PR, no run on them), and only the team's own findings.
#[derive(Deserialize, Default, Clone, Debug)]
pub struct SelectAll {
    #[serde(default)]
    pub all: bool,
    #[serde(default)]
    pub filters: GroupQuery,
    #[serde(default)]
    pub except_ids: Vec<String>,
}

#[derive(Deserialize, Default)]
pub struct FixBody {
    /// The findings a person picked, at most [`MAX_PICKED_IDS`].
    #[serde(default)]
    pub finding_ids: Vec<String>,
    /// Instead of `finding_ids`: every fix the filters match.
    #[serde(default)]
    pub select: Option<SelectAll>,
    /// Raise today's fix-run limit for this request (recorded in the audit log).
    #[serde(default)]
    pub raise_limit: bool,
    /// `one_pr`: one pull request per repository for everything picked,
    /// whatever the policy says; `per_package`: one per package; `policy`
    /// (the default): as the policy's `bundle` says.
    #[serde(default)]
    pub combine: sec::Combine,
    /// "Run on": `cloud`, or `machine:<device id>` (an admin's pick, or the
    /// machine's owner's, where its owner allows security fixes). Left
    /// out: the team's "Where work runs".
    #[serde(default, rename = "where")]
    pub run_where: Option<String>,
}

/// The findings a request asks for, resolved, with what a filter selection
/// matched and what it left for the next request.
#[derive(Debug, Default, PartialEq)]
pub struct Selection {
    pub ids: Vec<String>,
    /// Filter form: the fixes (groups) this request takes.
    pub fixes: usize,
    /// Filter form: the fixes the filters matched (less the excepted ones).
    pub matched: usize,
    /// Filter form: matched fixes past [`MAX_SELECTED_FINDINGS`], and their findings.
    pub left_fixes: usize,
    pub left_findings: usize,
    pub by_filter: bool,
}

impl Selection {
    /// What the plan says about the selection: plain words, and a note when
    /// the request took only the first part of it.
    pub fn json(&self) -> Value {
        let plural =
            |n: usize, one: &str, many: &str| format!("{n} {}", if n == 1 { one } else { many });
        let note = (self.left_fixes > 0).then(|| {
            format!(
                "This request takes the first {} ({}), the most urgent first. The other {} ({}) are left for the next request: select every fix that matches again once these have started.",
                plural(self.fixes, "fix", "fixes"),
                plural(self.ids.len(), "finding", "findings"),
                plural(self.left_fixes, "fix", "fixes"),
                plural(self.left_findings, "finding", "findings"),
            )
        });
        json!({
            "by_filter": self.by_filter,
            "fixes": self.fixes,
            "findings": self.ids.len(),
            "matched": self.matched,
            "left_fixes": self.left_fixes,
            "left_findings": self.left_findings,
            "limit": MAX_SELECTED_FINDINGS,
            "note": note,
        })
    }
}

/// Pure: the findings a fix request names. `finding_ids` as sent (at most
/// [`MAX_PICKED_IDS`]), or the filter form resolved here exactly as the list
/// resolves it: the matching fixes that can get a PR now, in the list's
/// order, their open findings less `except_ids`, up to
/// [`MAX_SELECTED_FINDINGS`] findings.
pub fn resolve_selection(
    findings: &[(Finding, FindingState)],
    body: &FixBody,
) -> Result<Selection, String> {
    let Some(sel) = &body.select else {
        if body.finding_ids.len() > MAX_PICKED_IDS {
            return Err(format!(
                "finding_ids is at most {MAX_PICKED_IDS} finding ids; to ask for more, send select with the list's filters"
            ));
        }
        return Ok(Selection {
            ids: body.finding_ids.clone(),
            ..Default::default()
        });
    };
    if !body.finding_ids.is_empty() {
        return Err("send finding_ids or select, not both".into());
    }
    if !sel.all {
        return Err("select.all is true: every fix the filters match".into());
    }
    if sel.except_ids.len() > MAX_FINDINGS {
        return Err(format!(
            "select.except_ids is at most {MAX_FINDINGS} finding ids"
        ));
    }
    let filters = GroupQuery {
        cursor: None,
        ..sel.filters.clone()
    };
    let groups = matching_groups(findings, &filters)
        .map_err(|_| "select.filters aren't filters the list knows".to_string())?;
    let except: std::collections::HashSet<&str> =
        sel.except_ids.iter().map(String::as_str).collect();
    let status: HashMap<&str, Status> = findings
        .iter()
        .map(|(f, _)| (f.id.as_str(), f.status))
        .collect();
    let mut out = Selection {
        by_filter: true,
        ..Default::default()
    };
    for g in groups.iter().filter(|g| group_fixable(g)) {
        let ids: Vec<&String> = g
            .finding_ids
            .iter()
            .filter(|id| !except.contains(id.as_str()))
            .filter(|id| status.get(id.as_str()).is_some_and(|s| s.is_open()))
            .collect();
        if ids.is_empty() {
            continue;
        }
        out.matched += 1;
        if out.left_fixes > 0
            || (!out.ids.is_empty() && out.ids.len() + ids.len() > MAX_SELECTED_FINDINGS)
        {
            out.left_fixes += 1;
            out.left_findings += ids.len();
            continue;
        }
        out.fixes += 1;
        out.ids.extend(ids.into_iter().cloned());
    }
    Ok(out)
}

/// A refused "Run on": 403 when the person may not send work to that
/// machine, 400 for anything else (its owner hasn't allowed the kind, it
/// left the team, a `where` the server doesn't know).
pub(crate) fn refused_where(why: &str) -> (StatusCode, Json<Value>) {
    let code = if why.starts_with("Only an admin") {
        StatusCode::FORBIDDEN
    } else {
        StatusCode::BAD_REQUEST
    };
    (code, Json(json!({ "error": why })))
}

/// POST /api/security/fix `{finding_ids | select, raise_limit?, combine?}`:
/// fix pull requests for the findings a person picked (or every fix the
/// list's filters match), one per repository and package or one per
/// repository, started now whatever the dry run says, within the day's
/// limits (an admin may raise today's limit for the request); past them
/// they wait for tomorrow. Admin.
pub async fn fix(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<FixBody>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    claims.require_role(3).map_err(code)?;
    if body.select.is_none() && body.finding_ids.is_empty() {
        return Err(bad("pick at least one finding"));
    }
    let cfg = load_config(&state, &claims.team_id)
        .await
        .map_err(code)?
        .unwrap_or_default();
    let findings = load_findings(&state, &claims.team_id).await.map_err(code)?;
    let selection = resolve_selection(&findings, &body).map_err(|e| bad(&e))?;
    // "Run on", checked before anything is taken from today's limits.
    let chosen = super::local_runs::route_of_where(
        &state,
        &claims,
        body.run_where.as_deref(),
        runner_api::team_work::WorkKind::Security,
    )
    .await
    .map_err(|e| refused_where(&e))?;
    let now = chrono::Utc::now();
    let day = sec::limit_day(now);
    let (mut units, skipped) =
        sec::manual_units_as(&findings, &selection.ids, &cfg, now, body.combine);
    let joins: Vec<Option<u64>> = units
        .iter()
        .map(|u| {
            sec::open_bundle_pr(&findings, u, body.combine == sec::Combine::OnePr)
                .map(|(p, _)| p.number)
        })
        .collect();
    let join_of: std::collections::HashMap<String, u64> = units
        .iter()
        .zip(&joins)
        .filter_map(|(u, j)| j.map(|n| (u.ticket.clone(), n)))
        .collect();
    let slots = sec::DynamoSlots {
        dynamo: &state.dynamo,
        settings_table: &state.config.settings_table_name,
        analytics_table: &state.config.analytics_table_name,
        team_id: &claims.team_id,
    };
    let (started, queued) =
        sec::admit_request(&slots, &cfg, &day, &mut units, &findings, body.raise_limit).await;
    if body.raise_limit && !started.is_empty() {
        let _ = super::roles::record(
            &state,
            &claims,
            super::roles::AuditEntry {
                action: "security_fix_limit_raised",
                role_id: "",
                role_name: "",
                detail: format!(
                    "Raised today's fix-run limit ({}) for {} requested fix PR{}",
                    cfg.max_fix_runs_per_day,
                    started.len(),
                    if started.len() == 1 { "" } else { "s" }
                ),
            },
        )
        .await;
    }
    // The started units' runs: the worker opens them (it reads the code).
    let started_ids: Vec<String> = started.iter().flat_map(|r| r.finding_ids.clone()).collect();
    if !started_ids.is_empty() {
        let msg = SecurityEventMessage {
            team_id: claims.team_id.clone(),
            kind: "fix".into(),
            finding_ids: started_ids,
            requested_by: claims.email.clone(),
            combine: body.combine,
            route_override: chosen.as_ref().map(|c| c.route.clone()),
            ..Default::default()
        };
        if queue(&state, msg).await.is_err() {
            for _ in &started {
                sec::DailySlots::give_back(&slots, &day).await;
            }
            return Err((
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "The request couldn't be queued. Try again." })),
            ));
        }
    }
    // Every asked finding notes who asked; the queued ones wait with why.
    // A selection by filters can name hundreds: written a few at a time.
    let by_id: HashMap<&str, &(Finding, FindingState)> =
        findings.iter().map(|p| (p.0.id.as_str(), p)).collect();
    let writes: Vec<(Finding, FindingState, Option<String>)> = started
        .iter()
        .map(|r| (r, None))
        .chain(queued.iter().map(|r| (r, r.reason.clone())))
        .flat_map(|(r, waiting)| {
            r.finding_ids
                .iter()
                .filter_map(|id| by_id.get(id.as_str()))
                .map(move |(f, st)| (f.clone(), st.clone(), waiting.clone()))
                .collect::<Vec<_>>()
        })
        .collect();
    {
        use futures::stream::{self, StreamExt};
        let (state, claims) = (&state, &claims);
        let combine = body.combine;
        let on = super::local_runs::Chosen::on(chosen.as_ref());
        let on = on.as_str();
        stream::iter(writes)
            .map(|(mut f, mut st, waiting)| async move {
                if waiting.is_some() {
                    st.requested_by = Some(claims.email.clone());
                    st.requested_as = combine;
                }
                f.waiting = waiting.clone();
                f.updated_at = now.to_rfc3339();
                let _ = save_finding(state, &claims.team_id, &f, &st).await;
                add_event(
                    state,
                    &claims.team_id,
                    &f.id,
                    &format!(
                        "Fix PR requested by {}{}{}",
                        claims.email,
                        on,
                        waiting
                            .as_deref()
                            .map(|w| format!(". {w}"))
                            .unwrap_or_default()
                    ),
                    None,
                )
                .await;
            })
            .buffer_unordered(16)
            .collect::<Vec<()>>()
            .await;
    }
    super::foryou_decisions::decided(&state, &claims).await;
    info!(team = %claims.team_id, by = %claims.email, started = started.len(), queued = queued.len(), skipped = skipped.len(), by_filter = selection.by_filter, findings = selection.ids.len(), raise = body.raise_limit, "Security fix PRs requested");
    let runs_today = get_item(&state, &claims.team_id, &format!("SECRUNS#{day}"))
        .await
        .ok()
        .flatten()
        .map(|i| num(&i, "runs"))
        .unwrap_or(0);
    Ok(Json(json!({
        "started": started.iter().map(|r| json!({
            "unit": r.unit, "ticket": r.ticket, "repo": r.repo, "package": r.package,
            "finding_ids": r.finding_ids, "run_id": null,
            "runs_url": format!("/?q={}", r.ticket),
            "joins": join_of.get(&r.ticket),
        })).collect::<Vec<_>>(),
        "queued": queued,
        "skipped": skipped,
        "runs_today": runs_today,
        "runs_limit": cfg.max_fix_runs_per_day,
        "selection": selection.json(),
        "runs_on": chosen.as_ref().map(|c| c.label.clone()),
    })))
}

/// POST /api/security/fix/plan `{finding_ids | select, combine?}`: what
/// asking would do, before anyone confirms: the units (one PR each), which
/// start now and which wait for tomorrow's limit, the findings it skips,
/// and today's runs and tokens against the limits. Any team member.
pub async fn fix_plan(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<FixBody>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let cfg = load_config(&state, &claims.team_id)
        .await
        .map_err(code)?
        .unwrap_or_default();
    let findings = load_findings(&state, &claims.team_id).await.map_err(code)?;
    let selection = resolve_selection(&findings, &body).map_err(|e| bad(&e))?;
    let now = chrono::Utc::now();
    let (units, skipped) = sec::manual_units_as(&findings, &selection.ids, &cfg, now, body.combine);
    let runs_today = get_item(
        &state,
        &claims.team_id,
        &format!("SECRUNS#{}", sec::limit_day(now)),
    )
    .await
    .map_err(code)?
    .map(|i| num(&i, "runs"))
    .unwrap_or(0);
    let tokens_today = feature_tokens(
        &state,
        &claims.team_id,
        &format!("DAY#{}", now.format("%Y-%m-%d")),
        common::usage::feature::SECURITY_FIX,
    )
    .await;
    let mut out = fix_plan_json(
        &units,
        &skipped,
        &findings,
        &cfg,
        body.combine,
        runs_today,
        tokens_today,
    );
    out["selection"] = selection.json();
    Ok(Json(out))
}

/// Pure: whether each unit starts now or waits, in the order a request
/// admits them ([`sec::admit_request`] without raising the limit): a repo
/// with a fix run in progress waits for it; then the token limit; then
/// today's run slots. The reason is the note the waiting findings carry.
pub fn unit_starts(
    units: &[sec::FixUnit],
    findings: &[(Finding, FindingState)],
    cfg: &SecurityConfig,
    runs_today: u64,
    tokens_today: u64,
) -> Vec<Option<String>> {
    let mut busy: std::collections::HashSet<String> = findings
        .iter()
        .filter(|(f, _)| f.status == Status::Fixing)
        .map(|(f, _)| f.repo.to_ascii_lowercase())
        .collect();
    let mut left = u64::from(cfg.max_fix_runs_per_day).saturating_sub(runs_today);
    units
        .iter()
        .map(|u| {
            let repo = u.repo.to_ascii_lowercase();
            if busy.contains(&repo) {
                Some(sec::WAITING_REPO.to_string())
            } else if cfg.max_fix_runs_per_day == 0 {
                Some("Waiting: fix runs are set to 0 a day in the policy.".into())
            } else if tokens_today >= cfg.max_fix_tokens_per_day {
                Some(sec::waiting_tokens(cfg.max_fix_tokens_per_day))
            } else if left == 0 {
                Some(sec::waiting_runs(cfg.max_fix_runs_per_day))
            } else {
                left -= 1;
                busy.insert(repo);
                None
            }
        })
        .collect()
}

/// Pure: what the confirmation shows. Each unit with its bumps, the open
/// pull request it joins and whether it starts now or waits (and why); how
/// many new pull requests that makes; the runs and the token guess against
/// today's limits; the skipped findings' package names.
pub fn fix_plan_json(
    units: &[sec::FixUnit],
    skipped: &[sec::Skipped],
    findings: &[(sec::Finding, sec::FindingState)],
    cfg: &SecurityConfig,
    combine: sec::Combine,
    runs_today: u64,
    tokens_today: u64,
) -> Value {
    let mut ordered = units.to_vec();
    sec::order_units(&mut ordered, findings);
    let starts = unit_starts(&ordered, findings, cfg, runs_today, tokens_today);
    let plans: Vec<Value> = ordered
        .iter()
        .zip(&starts)
        .map(|(u, waits)| {
            let mut p = sec::unit_plan(u, findings, combine == sec::Combine::OnePr);
            p["starts_now"] = json!(waits.is_none());
            p["waits"] = json!(waits);
            p
        })
        .collect();
    let new_prs = plans.iter().filter(|p| p["joins"].is_null()).count();
    let estimated: u64 = units.iter().map(sec::estimate_tokens).sum();
    let starting = starts.iter().filter(|w| w.is_none()).count();
    let names: BTreeMap<&str, &str> = skipped
        .iter()
        .filter_map(|s| {
            findings
                .iter()
                .find(|(f, _)| f.id == s.finding_id)
                .map(|(f, _)| (s.finding_id.as_str(), f.package.as_str()))
        })
        .collect();
    json!({
        "units": plans,
        "skipped": skipped,
        "names": names,
        "combine": combine,
        "bundle": cfg.bundle,
        "pr_count": new_prs,
        "joins": plans.len() - new_prs,
        "starting_now": starting,
        "waiting": plans.len() - starting,
        "runs_today": runs_today,
        "runs_limit": cfg.max_fix_runs_per_day,
        "tokens_today": tokens_today,
        "tokens_limit": cfg.max_fix_tokens_per_day,
        "estimated_tokens": estimated,
    })
}

// ── Settings ────────────────────────────────────────────────────────────

/// GET /api/security/config
pub async fn get_config(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    let cfg = load_config(&state, &claims.team_id)
        .await?
        .unwrap_or_default();
    Ok(Json(
        json!({ "config": cfg, "defaults": SecurityConfig::default() }),
    ))
}

/// PUT /api/security/config
pub async fn put_config(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(cfg): Json<SecurityConfig>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    claims.require_role(3).map_err(code)?;
    cfg.validate().map_err(|e| bad(&e))?;
    let cfg = cfg.cleaned();
    let text = serde_json::to_string(&cfg).map_err(|_| code(StatusCode::INTERNAL_SERVER_ERROR))?;
    // The same item Setup writes (`common::setup::store::config_item`).
    state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .set_item(Some(common::setup::store::config_item(
            &claims.team_id,
            sec::CONFIG_SK,
            &text,
            &claims.email,
            &chrono::Utc::now().to_rfc3339(),
        )))
        .send()
        .await
        .map_err(|e| {
            error!(error = %e, "security: could not save the settings");
            code(StatusCode::INTERNAL_SERVER_ERROR)
        })?;
    if let Err(e) = common::settings_index::add(
        &state.dynamo,
        &state.config.settings_table_name,
        sec::INDEX_NAME,
        &claims.team_id,
    )
    .await
    {
        // The daily rebuild finds it.
        warn!(error = %e, "security: could not index the team");
    }
    info!(team = %claims.team_id, enabled = cfg.enabled, dry_run = cfg.dry_run, by = %claims.email, "Security settings saved");
    Ok(Json(json!({ "config": cfg })))
}

/// GET /api/security/preview
pub async fn preview(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    claims.require_role(3)?;
    let cfg = load_config(&state, &claims.team_id)
        .await?
        .unwrap_or_default();
    let findings = load_findings(&state, &claims.team_id).await?;
    Ok(Json(sec::preview(&findings, &cfg, chrono::Utc::now())))
}

// ── Webhooks ────────────────────────────────────────────────────────────

/// Whether the team turned security fixes on.
async fn enabled(state: &AppState, team_id: &str) -> bool {
    matches!(load_config(state, team_id).await, Ok(Some(c)) if c.enabled)
}

async fn queue(state: &AppState, msg: SecurityEventMessage) -> Result<StatusCode, StatusCode> {
    super::github_webhook::send_to_queue(
        state,
        &state.config.ticket_queue_url,
        &WorkerMessage::SecurityEvent(msg),
    )
    .await
}

/// Pure: the event a `dependabot_alert` webhook queues, if any.
pub fn dependabot_event(
    payload: &Value,
    installation_id: u64,
    team_id: &str,
) -> Option<SecurityEventMessage> {
    let action = payload["action"].as_str().unwrap_or("");
    if !matches!(
        action,
        "created"
            | "reopened"
            | "auto_reopened"
            | "reintroduced"
            | "fixed"
            | "dismissed"
            | "auto_dismissed"
            | "withdrawn"
    ) {
        return None;
    }
    let repo = payload["repository"]["full_name"].as_str()?;
    let number = payload["alert"]["number"].as_u64()?;
    sec::valid_repo(repo).then(|| SecurityEventMessage {
        team_id: team_id.to_string(),
        installation_id,
        kind: "dependabot_alert".into(),
        repo: repo.to_string(),
        action: action.to_string(),
        alert_number: number,
        ghsa_id: payload["alert"]["security_advisory"]["ghsa_id"]
            .as_str()
            .unwrap_or("")
            .to_string(),
        ..Default::default()
    })
}

/// Pure: the event a `security_advisory` webhook queues. `team_id` empty:
/// every team with security fixes on.
pub fn advisory_event(
    payload: &Value,
    installation_id: u64,
    team_id: &str,
) -> Option<SecurityEventMessage> {
    let action = payload["action"].as_str().unwrap_or("");
    if !matches!(action, "published" | "updated" | "withdrawn") {
        return None;
    }
    let ghsa = payload["security_advisory"]["ghsa_id"].as_str()?;
    (ghsa.starts_with("GHSA-") && ghsa.len() < 40).then(|| SecurityEventMessage {
        team_id: team_id.to_string(),
        installation_id,
        kind: "security_advisory".into(),
        action: action.to_string(),
        ghsa_id: ghsa.to_string(),
        ..Default::default()
    })
}

/// Pure: the event a `pull_request` webhook queues, if any: a pull request
/// that closed (merged or not) or was reopened and that security fixes may
/// have a finding in. Those are CoderHelm's own security pull requests (by
/// branch or by the marker in the description) and the Dependabot and
/// Renovate ones it adopts. The worker reads the pull request itself and
/// finds none when no finding names it.
pub fn pr_event(
    payload: &Value,
    installation_id: u64,
    team_id: &str,
) -> Option<SecurityEventMessage> {
    let action = payload["action"].as_str().unwrap_or("");
    if !matches!(action, "closed" | "reopened") {
        return None;
    }
    let pr = &payload["pull_request"];
    let number = pr["number"].as_u64().filter(|n| *n > 0)?;
    let repo = payload["repository"]["full_name"]
        .as_str()
        .filter(|r| sec::valid_repo(r))?;
    let head = pr["head"]["ref"].as_str().unwrap_or("");
    let ours = head.starts_with("coderhelm/security-")
        || head.starts_with("dependabot/")
        || head.starts_with("renovate/")
        || pr["body"].as_str().is_some_and(|b| b.contains(sec::MARKER));
    ours.then(|| SecurityEventMessage {
        team_id: team_id.to_string(),
        installation_id,
        kind: "pr".into(),
        repo: repo.to_string(),
        action: action.to_string(),
        pr_number: number,
        ..Default::default()
    })
}

/// The `pull_request` webhook, closed or reopened: the findings in that
/// pull request follow it now. For every team with security findings,
/// turned on or not (a release is the truth about a finding, not an
/// action). Best effort: the worker's sweep finds what is missed here.
pub(crate) async fn on_pull_request(
    state: &AppState,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
) {
    let Some(msg) = pr_event(payload, installation_id, team_id) else {
        return;
    };
    if !matches!(load_config(state, team_id).await, Ok(Some(_))) {
        return;
    }
    info!(team_id, repo = %msg.repo, pr = msg.pr_number, action = %msg.action, "Security pull request change queued for its findings");
    if queue(state, msg).await.is_err() {
        warn!(
            team_id,
            "Could not queue a security pull request's change; the sweep picks it up"
        );
    }
}

/// A person cancelled or closed a run: when it is a security fix run, the
/// findings it claimed are released now. Best effort, as above.
pub(crate) async fn on_run_ended(state: &AppState, team_id: &str, ticket: &str) {
    if !sec::is_ticket(ticket) {
        return;
    }
    let msg = SecurityEventMessage {
        team_id: team_id.to_string(),
        kind: "run".into(),
        ticket: ticket.to_string(),
        ..Default::default()
    };
    if queue(state, msg).await.is_err() {
        warn!(
            team_id,
            ticket, "Could not queue a fix run's end; the sweep picks it up"
        );
    }
}

/// A person's Retry of a security fix run. When the run's pull request is
/// gone (closed unmerged, or the run ended without one) and its findings
/// still need the fix, the retry is a new request for those findings as
/// they stand now, so the new run plans from today's findings and opens a
/// new pull request; the event to queue is returned. `None`: not a
/// dependency fix run, or the unit still has an open pull request or a
/// run, and the retry takes up the earlier run as any other does.
pub(crate) async fn retry_event(
    state: &AppState,
    team_id: &str,
    ticket: &str,
    by: &str,
) -> Option<SecurityEventMessage> {
    if !sec::is_ticket(ticket) {
        return None;
    }
    let item = get_item(state, team_id, &sec::ticket_sk(ticket))
        .await
        .ok()??;
    let unit: sec::FixUnit = serde_json::from_str(&s(&item, "unit")).ok()?;
    // An infrastructure fix run: the same decision on its own records.
    if unit.ecosystem == common::infra_vuln::records::UNIT_ECOSYSTEM {
        let records = super::infra_security::load_records(state, team_id)
            .await
            .ok()?;
        return super::infra_security::retry_of(&unit, &records, team_id, by);
    }
    let findings = load_findings(state, team_id).await.ok()?;
    retry_of(&unit, &findings, team_id, ticket, by)
}

/// Pure: [`retry_event`]'s decision.
pub fn retry_of(
    unit: &sec::FixUnit,
    findings: &[(Finding, FindingState)],
    team_id: &str,
    ticket: &str,
    by: &str,
) -> Option<SecurityEventMessage> {
    // Infrastructure fixes decide on their own records
    // (`infra_security::retry_of`); base images have their own runs.
    if unit.ecosystem == common::infra_vuln::records::UNIT_ECOSYSTEM
        || unit.ecosystem == common::base_images::ECOSYSTEM
        || unit.ecosystem == common::runtime_vuln::ECOSYSTEM
    {
        return None;
    }
    let members: Vec<(Finding, FindingState)> = findings
        .iter()
        .filter(|(f, _)| unit.finding_ids.contains(&f.id))
        .cloned()
        .collect();
    let ids = common::security_release::retry_ids(&members)?;
    Some(SecurityEventMessage {
        team_id: team_id.to_string(),
        kind: "retry".into(),
        repo: unit.repo.clone(),
        ticket: ticket.to_string(),
        requested_by: by.to_string(),
        finding_ids: ids,
        ..Default::default()
    })
}

/// Queues a release event built by [`retry_event`].
pub(crate) async fn queue_retry(
    state: &AppState,
    msg: SecurityEventMessage,
) -> Result<StatusCode, StatusCode> {
    queue(state, msg).await
}

/// Pure: whether a push changed a dependency file.
pub fn push_touches_dependencies(payload: &Value) -> bool {
    payload["commits"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|c| {
            ["added", "modified", "removed"].iter().any(|k| {
                c[*k]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|p| p.as_str())
                    .any(sec::is_dependency_file)
            })
        })
}

/// The `dependabot_alert` webhook.
pub(crate) async fn on_dependabot_alert(
    state: &AppState,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
) -> Result<StatusCode, StatusCode> {
    let Some(msg) = dependabot_event(payload, installation_id, team_id) else {
        return Ok(StatusCode::OK);
    };
    if !enabled(state, team_id).await {
        return Ok(StatusCode::OK);
    }
    info!(team_id, repo = %msg.repo, action = %msg.action, alert = msg.alert_number, "Dependabot alert queued for security fixes");
    queue(state, msg).await
}

/// The `security_advisory` webhook (`team_id` empty when GitHub sent it
/// without an installation).
pub(crate) async fn on_security_advisory(
    state: &AppState,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
) -> Result<StatusCode, StatusCode> {
    let Some(msg) = advisory_event(payload, installation_id, team_id) else {
        return Ok(StatusCode::OK);
    };
    if !team_id.is_empty() && !enabled(state, team_id).await {
        return Ok(StatusCode::OK);
    }
    info!(team_id, ghsa = %msg.ghsa_id, action = %msg.action, "GitHub advisory queued for security fixes");
    queue(state, msg).await
}

/// How long after a push that changed a dependency file its list is read.
const PUSH_READ_DELAY_SECS: i32 = 120;

/// A push to a default branch that changed a dependency file: its list is
/// read again two minutes later.
pub(crate) async fn on_default_branch_push(
    state: &AppState,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
    repo: &str,
) {
    if !push_touches_dependencies(payload) || !enabled(state, team_id).await {
        return;
    }
    let msg = SecurityEventMessage {
        team_id: team_id.to_string(),
        installation_id,
        kind: "push".into(),
        repo: repo.to_string(),
        ..Default::default()
    };
    // GitHub rebuilds the dependency graph after the push lands; reading at
    // once can still get the list from before it.
    if let Err(e) = super::github_webhook::send_to_queue_after(
        state,
        &state.config.ticket_queue_url,
        &WorkerMessage::SecurityEvent(msg),
        PUSH_READ_DELAY_SECS,
    )
    .await
    {
        warn!(team_id, repo, code = %e, "security: could not queue the inventory refresh");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn f(id: &str, tier: Tier, status: Status, due: &str, repo: &str) -> Finding {
        Finding {
            id: id.into(),
            tier: Some(tier),
            status,
            due_at: due.into(),
            repo: repo.into(),
            ..Default::default()
        }
    }

    #[test]
    fn findings_are_filtered_sorted_and_paged() {
        let all = vec![
            f("a", Tier::P2, Status::Open, "2026-12-01", "acme/web"),
            f("b", Tier::P0, Status::PrOpen, "2026-11-12", "acme/web"),
            f("c", Tier::P0, Status::Open, "2026-11-11", "acme/api"),
            f("d", Tier::P1, Status::Fixed, "2026-11-20", "acme/web"),
            f("e", Tier::P3, Status::Dismissed, "2027-01-01", "acme/web"),
        ];
        let q = ListQuery::default();
        let (page, next) = list_page(all.clone(), &q).unwrap();
        assert_eq!(
            page.iter().map(|f| f.id.as_str()).collect::<Vec<_>>(),
            vec!["c", "b", "a"]
        );
        assert_eq!(next, None);
        let q = ListQuery {
            status: Some("fixed".into()),
            ..Default::default()
        };
        assert_eq!(list_page(all.clone(), &q).unwrap().0.len(), 1);
        let q = ListQuery {
            status: Some("all".into()),
            tier: Some("p0".into()),
            repo: Some("acme/web".into()),
            ..Default::default()
        };
        assert_eq!(list_page(all.clone(), &q).unwrap().0[0].id, "b");
        for bad in [
            ListQuery {
                status: Some("weird".into()),
                ..Default::default()
            },
            ListQuery {
                tier: Some("P9".into()),
                ..Default::default()
            },
            ListQuery {
                repo: Some("../x".into()),
                ..Default::default()
            },
            ListQuery {
                cursor: Some("x".into()),
                ..Default::default()
            },
        ] {
            assert_eq!(
                list_page(all.clone(), &bad).unwrap_err(),
                StatusCode::BAD_REQUEST
            );
        }
        let many: Vec<Finding> = (0..120)
            .map(|i| {
                f(
                    &format!("{i:03}"),
                    Tier::P2,
                    Status::Open,
                    "2026-12-01",
                    "acme/web",
                )
            })
            .collect();
        let (p1, n1) = list_page(many.clone(), &ListQuery::default()).unwrap();
        assert_eq!((p1.len(), n1.as_deref()), (50, Some("50")));
        let (p3, n3) = list_page(
            many,
            &ListQuery {
                cursor: Some("100".into()),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!((p3.len(), n3), (20, None));
    }

    #[test]
    fn a_dismissal_needs_a_reason_and_a_future_date() {
        let today = chrono::NaiveDate::from_ymd_opt(2026, 11, 10).unwrap();
        let b = |r: &str, u: Option<&str>| DismissBody {
            reason: r.into(),
            until: u.map(String::from),
        };
        assert!(check_dismiss(&b(" ", None), today).is_err());
        assert!(check_dismiss(&b(&"x".repeat(501), None), today).is_err());
        assert!(check_dismiss(&b("build only", Some("soon")), today).is_err());
        assert!(check_dismiss(&b("build only", Some("2026-11-09")), today).is_err());
        assert_eq!(
            check_dismiss(&b(" build only ", Some("2027-01-31")), today).unwrap(),
            ("build only".to_string(), Some("2027-01-31".to_string()))
        );
        assert_eq!(check_dismiss(&b("ok", Some("")), today).unwrap().1, None);
        let mut fi = Finding::default();
        assert_eq!(dismissed_reason(&fi), "tolerable_risk");
        fi.verdict = sec::Verdict::NotLoaded;
        assert_eq!(dismissed_reason(&fi), "not_used");
    }

    #[test]
    fn a_security_pull_request_closing_or_reopening_tells_its_findings() {
        let p = |action: &str, head: &str, body: &str| {
            json!({
                "action": action,
                "repository": {"full_name": "acme/web"},
                "pull_request": {"number": 412, "merged": false, "head": {"ref": head}, "body": body},
            })
        };
        let ours = "coderhelm/security-updates-2026-11-12-0a1b2c";
        let m = pr_event(&p("closed", ours, ""), 7, "TEAM#a").unwrap();
        assert_eq!(
            (
                m.kind.as_str(),
                m.repo.as_str(),
                m.pr_number,
                m.action.as_str(),
                m.installation_id
            ),
            ("pr", "acme/web", 412, "closed", 7)
        );
        assert!(pr_event(&p("reopened", ours, ""), 7, "TEAM#a").is_some());
        // A bot's pull request CoderHelm may have adopted, and one named by
        // its description whatever its branch.
        assert!(pr_event(
            &p("closed", "dependabot/npm_and_yarn/ws-8.17.1", ""),
            7,
            "T"
        )
        .is_some());
        assert!(pr_event(&p("closed", "renovate/ws-8.x", ""), 7, "T").is_some());
        let marked = format!("Fixes two advisories.\n\n{}", sec::MARKER);
        assert!(pr_event(&p("closed", "feature/x", &marked), 7, "T").is_some());
        // Anyone else's pull request, and anything but a close or a reopen.
        assert!(pr_event(&p("closed", "feature/x", "A feature"), 7, "T").is_none());
        for action in ["opened", "synchronize", "edited", "labeled"] {
            assert!(pr_event(&p(action, ours, ""), 7, "T").is_none(), "{action}");
        }
        // The message the worker reads keeps the pull request and the kind.
        let wire = serde_json::to_value(&m).unwrap();
        assert_eq!(
            (wire["kind"].as_str(), wire["pr_number"].as_u64()),
            (Some("pr"), Some(412))
        );
        let back: SecurityEventMessage = serde_json::from_value(wire).unwrap();
        assert_eq!(back.pr_number, 412);
    }

    #[test]
    fn retry_after_a_closed_pull_request_asks_for_the_findings_as_they_are_now() {
        let mk = |id: &str, status: Status, pr_state: Option<&str>| {
            let mut x = f(id, Tier::P1, status, "2026-11-20", "acme/web");
            x.fixed_version = Some("2.0.0".into());
            x.pr = pr_state.map(|st| sec::PrRef {
                number: 412,
                url: "https://github.com/acme/web/pull/412".into(),
                state: st.into(),
                ..Default::default()
            });
            (x, FindingState::default())
        };
        let unit = sec::FixUnit {
            repo: "acme/web".into(),
            ecosystem: "npm".into(),
            bundle: true,
            finding_ids: vec!["a".into(), "b".into(), "c".into()],
            ..Default::default()
        };
        // Closed unmerged and released: a new request, for what still
        // needs the fix (one was fixed since).
        let released = vec![
            mk("a", Status::Open, Some("closed")),
            mk("b", Status::Open, Some("closed")),
            mk("c", Status::Fixed, Some("closed")),
            mk("other", Status::Open, None),
        ];
        let m = retry_of(
            &unit,
            &released,
            "TEAM#a",
            "SEC-0A1B2C3D4E5F",
            "dev@example.com",
        )
        .unwrap();
        assert_eq!(
            (m.kind.as_str(), m.ticket.as_str(), m.requested_by.as_str()),
            ("retry", "SEC-0A1B2C3D4E5F", "dev@example.com")
        );
        assert_eq!(m.finding_ids, vec!["a".to_string(), "b".to_string()]);
        // Its pull request still open, or a run working: the earlier run
        // is taken up as before.
        let open = vec![
            mk("a", Status::PrOpen, Some("open")),
            mk("b", Status::PrOpen, Some("open")),
        ];
        assert!(retry_of(&unit, &open, "T", "SEC-0A1B2C3D4E5F", "d").is_none());
        let working = vec![mk("a", Status::Fixing, None)];
        assert!(retry_of(&unit, &working, "T", "SEC-0A1B2C3D4E5F", "d").is_none());
        // Nothing left to fix, and an infrastructure fix: not this path.
        let done = vec![mk("a", Status::Fixed, Some("merged"))];
        assert!(retry_of(&unit, &done, "T", "SEC-0A1B2C3D4E5F", "d").is_none());
        let infra = sec::FixUnit {
            ecosystem: common::infra_vuln::records::UNIT_ECOSYSTEM.into(),
            ..unit.clone()
        };
        assert!(retry_of(&infra, &released, "T", "SEC-0A1B2C3D4E5F", "d").is_none());
    }

    #[test]
    fn a_group_says_who_closed_its_pull_request_and_which_run_works_on_it() {
        let mk = |id: &str, status: Status| {
            let mut x = f(id, Tier::P1, status, "2026-11-20", "acme/web");
            x.package = "ws".into();
            x.version = "8.0.0".into();
            x.fixed_version = Some("8.17.1".into());
            x
        };
        // Closed by a person: selectable again, with the record on the row.
        let mut closed = mk("a", Status::Open);
        closed.pr = Some(sec::PrRef {
            number: 412,
            url: "https://github.com/acme/web/pull/412".into(),
            state: "closed".into(),
            closed_at: Some("2026-11-13T09:30:00Z".into()),
            closed_by: Some("octo".into()),
            closed_by_person: true,
            ..Default::default()
        });
        let groups = sec::groups(&[(closed, FindingState::default())]);
        assert!(group_fixable(&groups[0]));
        let row = serde_json::to_value(&groups[0]).unwrap();
        assert_eq!(row["pr"]["state"], "closed");
        assert_eq!(row["pr"]["closed_by"], "octo");
        assert_eq!(row["pr"]["closed_at"], "2026-11-13T09:30:00Z");
        assert_eq!(row["pr"]["closed_by_person"], true);
        assert_eq!(row["ticket"], Value::Null);
        // A run working on it: not selectable, and the row names the run.
        let st = FindingState {
            ticket: Some("SEC-0A1B2C3D4E5F".into()),
            ..Default::default()
        };
        let groups = sec::groups(&[(mk("a", Status::Fixing), st.clone())]);
        assert!(!group_fixable(&groups[0]));
        assert_eq!(
            serde_json::to_value(&groups[0]).unwrap()["ticket"],
            "SEC-0A1B2C3D4E5F"
        );
        // An open pull request wins over an older closed one in the group.
        let mut old = mk("old", Status::Open);
        old.pr = Some(sec::PrRef {
            number: 300,
            state: "closed".into(),
            ..Default::default()
        });
        let mut now_open = mk("new", Status::PrOpen);
        now_open.pr = Some(sec::PrRef {
            number: 412,
            state: "open".into(),
            ..Default::default()
        });
        let groups = sec::groups(&[(old, FindingState::default()), (now_open, st)]);
        assert_eq!(groups[0].pr.as_ref().map(|p| p.number), Some(412));
        // An open pull request's record carries no closed fields.
        let row = serde_json::to_value(&groups[0]).unwrap();
        assert!(row["pr"].get("closed_by").is_none() && row["pr"].get("closed_at").is_none());
    }

    #[test]
    fn webhooks_queue_only_what_matters() {
        let p = json!({"action": "created", "repository": {"full_name": "acme/web"}, "alert": {"number": 88, "security_advisory": {"ghsa_id": "GHSA-q9fx-2w5c-8m4r"}}});
        let m = dependabot_event(&p, 7, "TEAM#a").unwrap();
        assert_eq!(
            (m.kind.as_str(), m.repo.as_str(), m.alert_number),
            ("dependabot_alert", "acme/web", 88)
        );
        for action in [
            "fixed",
            "dismissed",
            "auto_dismissed",
            "withdrawn",
            "reopened",
        ] {
            let mut q = p.clone();
            q["action"] = json!(action);
            assert!(dependabot_event(&q, 7, "TEAM#a").is_some(), "{action}");
        }
        let mut q = p.clone();
        q["action"] = json!("assignees_changed");
        assert!(dependabot_event(&q, 7, "TEAM#a").is_none());
        let adv =
            json!({"action": "withdrawn", "security_advisory": {"ghsa_id": "GHSA-q9fx-2w5c-8m4r"}});
        let m = advisory_event(&adv, 0, "").unwrap();
        assert!(m.team_id.is_empty() && m.action == "withdrawn");
        assert!(advisory_event(
            &json!({"action": "published", "security_advisory": {"ghsa_id": "nope"}}),
            0,
            ""
        )
        .is_none());
        let push =
            json!({"commits": [{"added": [], "modified": ["web/pnpm-lock.yaml"], "removed": []}]});
        assert!(push_touches_dependencies(&push));
        assert!(!push_touches_dependencies(
            &json!({"commits": [{"modified": ["src/a.ts"]}]})
        ));
    }

    /// What the confirmation shows for picked rows: one PR per repo for
    /// "one PR" whatever the policy says, the open PR it joins, and the
    /// runs and tokens against today's limits.
    #[test]
    fn the_fix_plan_counts_prs_joins_and_the_limits() {
        let mk = |id: &str, repo: &str, pkg: &str| {
            let mut f = Finding {
                id: id.into(),
                repo: repo.into(),
                ecosystem: "npm".into(),
                package: pkg.into(),
                version: "1.0.0".into(),
                fixed_version: Some("2.0.0".into()),
                tier: Some(Tier::P1),
                status: Status::Open,
                ..Default::default()
            };
            f.advisory.primary = format!("GHSA-{id}");
            f.advisory.ids = vec![f.advisory.primary.clone()];
            (f, sec::FindingState::default())
        };
        let mut findings = vec![
            mk("a", "acme/web", "tar"),
            mk("b", "acme/web", "ws"),
            mk("c", "acme/api", "qs"),
            mk("open", "acme/api", "undici"),
        ];
        findings[3].0.status = Status::PrOpen;
        findings[3].0.pr = Some(sec::PrRef {
            number: 812,
            url: "https://github.com/acme/api/pull/812".into(),
            state: "open".into(),
            ..Default::default()
        });
        findings[3].1.bundled = true;
        findings[3].1.ticket = Some("SEC-OPEN".into());
        let cfg = SecurityConfig {
            bundle: sec::Bundle::PerPackage,
            ..Default::default()
        };
        let ids: Vec<String> = ["a", "b", "c"].iter().map(|s| s.to_string()).collect();
        let now = chrono::Utc::now();
        let (units, skipped) =
            sec::manual_units_as(&findings, &ids, &cfg, now, sec::Combine::OnePr);
        let plan = fix_plan_json(
            &units,
            &skipped,
            &findings,
            &cfg,
            sec::Combine::OnePr,
            1,
            310_000,
        );
        assert_eq!(
            plan["units"].as_array().unwrap().len(),
            2,
            "one per repo, whatever the policy"
        );
        assert_eq!(plan["pr_count"], 1, "the api fix joins its open PR");
        assert_eq!(plan["joins"], 1);
        let api = plan["units"]
            .as_array()
            .unwrap()
            .iter()
            .find(|u| u["repo"] == "acme/api")
            .unwrap();
        assert_eq!(api["joins"]["number"], 812);
        let web = plan["units"]
            .as_array()
            .unwrap()
            .iter()
            .find(|u| u["repo"] == "acme/web")
            .unwrap();
        assert_eq!(web["bumps"].as_array().unwrap().len(), 2);
        assert_eq!(web["majors"], 2);
        assert_eq!(
            (plan["runs_today"].as_u64(), plan["runs_limit"].as_u64()),
            (Some(1), Some(3))
        );
        assert_eq!(plan["tokens_today"], 310_000);
        assert_eq!(plan["tokens_limit"], 2_000_000);
        assert!(plan["estimated_tokens"].as_u64().unwrap() > 0);
        // Per package: three units, nothing joins.
        let (units, _) = sec::manual_units_as(&findings, &ids, &cfg, now, sec::Combine::PerPackage);
        let plan = fix_plan_json(&units, &[], &findings, &cfg, sec::Combine::PerPackage, 0, 0);
        assert_eq!(
            (plan["pr_count"].as_u64(), plan["joins"].as_u64()),
            (Some(3), Some(0))
        );
    }

    #[test]
    fn a_saved_config_is_validated() {
        let ok: SecurityConfig =
            serde_json::from_value(json!({"enabled": true, "labels": ["security"]})).unwrap();
        assert!(
            ok.validate().is_ok() && !ok.dry_run,
            "turned on: opens PRs within the limits"
        );
        let bad: SecurityConfig =
            serde_json::from_value(json!({"due_days": {"P0": 0, "P1": 7, "P2": 30, "P3": 90}}))
                .unwrap();
        assert!(bad.validate().is_err());
    }

    fn item(pairs: &[(&str, &str)]) -> Item {
        pairs
            .iter()
            .map(|(k, v)| {
                let a = if v.chars().all(|c| c.is_ascii_digit()) && !v.is_empty() {
                    AttributeValue::N(v.to_string())
                } else {
                    attr_s(v)
                };
                (k.to_string(), a)
            })
            .collect()
    }

    /// The Sources panel: one row per source with its state in plain words,
    /// a last sync and the findings that came from it.
    #[test]
    fn sources_say_their_state_and_what_came_from_them() {
        let mut osv = f(
            "o",
            Tier::P2,
            Status::Open,
            "2026-12-01T00:00:00Z",
            "acme/web",
        );
        osv.advisory.source = "osv".into();
        let mut kev = f(
            "k",
            Tier::P0,
            Status::Open,
            "2026-11-14T00:00:00Z",
            "acme/web",
        );
        kev.advisory.source = "github_advisory".into();
        kev.advisory.kev = true;
        let fs = vec![
            (osv, FindingState::default()),
            (kev, FindingState::default()),
        ];
        let st = item(&[
            ("dependabot", "not_accepted"),
            ("dependabot_reason", "The GitHub App asks for Dependabot alerts: read, but the organization hasn't accepted it yet."),
            ("osv_synced_at", "2026-11-11T02:27:15Z"),
        ]);
        let rows = source_rows(
            &st,
            &item(&[("synced_at", "2026-11-11T02:22:00Z"), ("count", "1484")]),
            &fs,
            &[],
        );
        let by = |id: &str| {
            rows.as_array()
                .unwrap()
                .iter()
                .find(|r| r["id"] == id)
                .unwrap()
                .clone()
        };
        assert_eq!(by("dependabot")["state"], "needs_permission");
        assert!(by("dependabot")["reason"]
            .as_str()
            .unwrap()
            .contains("hasn't accepted"));
        assert_eq!(by("osv")["state"], "ok");
        assert_eq!(by("osv")["count"], 1);
        assert_eq!(by("github_advisory")["count"], 1);
        assert_eq!(by("kev")["count"], 1);
        assert_eq!(by("kev")["listed"], 1484);
        assert_eq!(by("epss")["state"], "never");
        let err = source_rows(
            &item(&[("osv_error", "OSV answered 503")]),
            &Item::new(),
            &fs,
            &[],
        );
        assert_eq!(err[1]["state"], "error");
        assert_eq!(
            err[1]["reason"],
            "OSV answered 503; tried again on the next check."
        );
    }

    #[test]
    fn the_inventory_lists_each_repo_or_why_it_couldnt_be_read() {
        let deps = vec![
            item(&[("repo", "acme/api"), ("count", "1304"), ("ecosystems", r#"{"npm":1301,"docker":1}"#), ("read_at", "2026-11-11T02:26:24Z"), ("inventory_state", "ok")]),
            item(&[("repo", "acme/web"), ("count", "1"), ("ecosystems", r#"{"docker":1}"#), ("inventory_state", "graph_off"), ("inventory_reason", "GitHub's dependency graph is off for this repo; turn it on in the repo's Settings, Code security.")]),
        ];
        let cfg = SecurityConfig {
            repos: sec::Repos::List(vec![
                "acme/api".into(),
                "acme/web".into(),
                "acme/docs".into(),
            ]),
            ..Default::default()
        };
        let rows = repo_rows(&deps, &cfg, &Item::new());
        let r = rows.as_array().unwrap();
        assert_eq!(r.len(), 3);
        assert_eq!(r[0]["next_read"], NEXT_READ);
        assert_eq!(r[1]["next_read"], "", "not read yet: no next read to name");
        assert_eq!(r[0]["repo"], "acme/api");
        assert_eq!(r[0]["packages"], 1304);
        assert_eq!(r[0]["ecosystems"]["npm"], 1301);
        assert_eq!(r[1]["repo"], "acme/docs");
        assert_eq!(r[1]["state"], "not_read");
        assert_eq!(r[2]["state"], "graph_off");
        assert!(r[2]["reason"]
            .as_str()
            .unwrap()
            .contains("Settings, Code security"));
    }

    #[test]
    fn a_repos_dependabot_state_shows_only_when_it_differs_from_the_teams() {
        let why = "GitHub turned down the request for Dependabot's alerts (400: x); it is tried again on the next check.";
        let team = item(&[("dependabot", "error"), ("dependabot_reason", why)]);
        let deps = vec![
            item(&[
                ("repo", "acme/api"),
                ("read_at", "2026-11-11T05:38:55Z"),
                ("dependabot", "error"),
                ("dependabot_reason", why),
            ]),
            item(&[
                ("repo", "acme/web"),
                ("read_at", "2026-11-11T05:38:55Z"),
                ("dependabot", "off"),
                (
                    "dependabot_reason",
                    "Dependabot alerts are turned off for this repo.",
                ),
            ]),
        ];
        let rows = repo_rows(&deps, &SecurityConfig::default(), &team);
        let r = rows.as_array().unwrap();
        assert_eq!(
            r[0]["dependabot"],
            Value::Null,
            "same as the team's row: not repeated"
        );
        assert_eq!(r[0]["dependabot_reason"], "");
        assert_eq!(r[1]["dependabot"], "off");
        assert!(r[1]["dependabot_reason"]
            .as_str()
            .unwrap()
            .contains("turned off"));
    }

    #[test]
    fn the_advisory_feed_counts_the_poll_until_a_webhook_arrives() {
        let row = |st: &Item| {
            source_rows(st, &Item::new(), &[], &[])
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["id"] == "github_advisory")
                .unwrap()
                .clone()
        };
        let none = row(&Item::new());
        assert_eq!(none["state"], "never");
        assert!(none["reason"].as_str().unwrap().starts_with(
            "Read by polling GitHub's advisory database about hourly; the first read"
        ));
        // A run that read pages but kept no checkpoint still polled: never
        // "Not synced yet" for a feed that polls every hour.
        let ran = row(&item(&[("advisory_poll_run_at", "2026-11-11T07:00:00Z")]));
        assert_eq!(ran["state"], "ok");
        assert!(ran["reason"]
            .as_str()
            .unwrap()
            .contains("last read Nov 11, 07:00 UTC"));
        let polled = row(&item(&[("advisory_polled_at", "2026-11-11T06:00:00Z")]));
        assert_eq!(polled["state"], "ok");
        assert_eq!(polled["synced_at"], "2026-11-11T06:00:00Z");
        assert_eq!(
            polled["reason"],
            "Read by polling GitHub's advisory database about hourly; last read Nov 11, 06:00 UTC."
        );
        // Last read is whichever ran last; a webhook clears the note.
        let both = row(&item(&[
            ("advisory_event_at", "2026-11-11T05:14:15Z"),
            ("advisory_polled_at", "2026-11-11T06:00:00Z"),
        ]));
        assert_eq!(both["synced_at"], "2026-11-11T06:00:00Z");
        assert_eq!(both["reason"], "");
        let hook_last = row(&item(&[
            ("advisory_event_at", "2026-11-11T07:00:00Z"),
            ("advisory_polled_at", "2026-11-11T06:00:00Z"),
        ]));
        assert_eq!(hook_last["synced_at"], "2026-11-11T07:00:00Z");
        assert_eq!(polled["poll"]["caught_up"], true);
    }

    #[test]
    fn the_advisory_feed_shows_a_poll_catching_up_or_failing() {
        let row = |st: &Item| {
            source_rows(st, &Item::new(), &[], &[])
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["id"] == "github_advisory")
                .unwrap()
                .clone()
        };
        // Never reached the end yet, but read up to a checkpoint: never
        // "not synced".
        let behind = row(&item(&[
            ("advisory_poll_run_at", "2026-11-11T06:00:00Z"),
            ("advisory_poll_from", "2026-11-10T17:42:00Z"),
            ("advisory_poll_caught_up", "false"),
        ]));
        assert_eq!(behind["state"], "ok");
        assert_eq!(behind["synced_at"], "2026-11-11T06:00:00Z");
        assert_eq!(behind["poll"]["caught_up"], false);
        assert_eq!(behind["poll"]["read_up_to"], "2026-11-10T17:42:00Z");
        assert_eq!(
            behind["reason"],
            "Catching up on GitHub's advisory database: read up to Nov 10, 17:42 UTC."
        );
        // Caught up: the last full poll.
        let caught = row(&item(&[
            ("advisory_poll_run_at", "2026-11-11T07:00:00Z"),
            ("advisory_polled_at", "2026-11-11T07:00:00Z"),
            ("advisory_poll_from", ""),
            ("advisory_poll_caught_up", "true"),
            ("advisory_poll_error", ""),
        ]));
        assert_eq!(caught["state"], "ok");
        assert_eq!(caught["poll"]["caught_up"], true);
        assert_eq!(caught["poll"]["synced_at"], "2026-11-11T07:00:00Z");
        // A failed run: its error, the checkpoint still kept.
        let failed = row(&item(&[
            ("advisory_poll_run_at", "2026-11-11T08:00:00Z"),
            ("advisory_polled_at", "2026-11-11T07:00:00Z"),
            ("advisory_poll_from", "2026-11-11T06:55:00Z"),
            ("advisory_poll_error", "GitHub answered 502: Server Error"),
        ]));
        assert_eq!(failed["state"], "error");
        assert_eq!(failed["poll"]["caught_up"], false);
        assert_eq!(failed["poll"]["error"], "GitHub answered 502: Server Error");
        assert_eq!(
            failed["reason"],
            "The last read of GitHub's advisory database failed (GitHub answered 502: Server Error); it is tried again within the hour."
        );
    }

    #[test]
    fn groups_page_filters_searches_and_sorts() {
        let mk = |id: &str, pkg: &str, ver: &str, tier: Tier, due: &str| {
            let mut x = f(id, tier, Status::Open, due, "acme/web");
            x.package = pkg.into();
            x.version = ver.into();
            x.advisory.ids = vec![format!("GHSA-{id}")];
            x.advisory.title = format!("{pkg} issue");
            (x, FindingState::default())
        };
        let fs = vec![
            mk("a", "tar", "6.2.1", Tier::P1, "2026-11-17T00:00:00Z"),
            mk("b", "tar", "6.2.1", Tier::P2, "2026-12-10T00:00:00Z"),
            mk("c", "axios", "1.8.3", Tier::P2, "2026-11-20T00:00:00Z"),
        ];
        let GroupPage {
            page,
            total,
            next,
            fixable,
        } = group_page(&fs, &GroupQuery::default()).unwrap();
        assert_eq!((total, next), (2, None));
        assert_eq!(fixable, 0, "no fixed version yet: nothing to select");
        assert_eq!(page[0].package, "tar");
        assert_eq!(page[0].advisories.len(), 2);
        let q = GroupQuery {
            q: Some("GHSA-c".into()),
            ..Default::default()
        };
        assert_eq!(group_page(&fs, &q).unwrap().page[0].package, "axios");
        let q = GroupQuery {
            sort: Some("package".into()),
            ..Default::default()
        };
        assert_eq!(group_page(&fs, &q).unwrap().page[0].package, "axios");
        let q = GroupQuery {
            sort: Some("sideways".into()),
            ..Default::default()
        };
        assert!(group_page(&fs, &q).is_err());
    }

    fn fixable(id: &str, repo: &str, pkg: &str, tier: Tier) -> (Finding, FindingState) {
        let mut x = f(id, tier, Status::Open, "2026-12-01T00:00:00Z", repo);
        x.ecosystem = "npm".into();
        x.package = pkg.into();
        x.version = "1.0.0".into();
        x.fixed_version = Some("1.0.1".into());
        x.advisory.primary = format!("GHSA-{id}");
        x.advisory.ids = vec![x.advisory.primary.clone()];
        x.advisory.title = format!("{pkg} issue");
        (x, FindingState::default())
    }

    fn select(filters: GroupQuery, except: &[&str]) -> FixBody {
        FixBody {
            select: Some(SelectAll {
                all: true,
                filters,
                except_ids: except.iter().map(|s| s.to_string()).collect(),
            }),
            ..Default::default()
        }
    }

    /// "Select all that match" takes exactly the rows the list shows with
    /// a checkbox: the same filters, only fixes that can get a PR now,
    /// less the rows unticked by hand.
    #[test]
    fn select_all_resolves_the_same_set_as_the_list() {
        let mut fs = vec![
            fixable("a1", "acme/web", "tar", Tier::P1),
            fixable("a2", "acme/web", "tar", Tier::P2),
            fixable("b", "acme/web", "ws", Tier::P1),
            fixable("c", "acme/api", "qs", Tier::P1),
            fixable("d", "acme/api", "undici", Tier::P2),
            fixable("nofix", "acme/api", "left-pad", Tier::P1),
            fixable("pr", "acme/api", "minimist", Tier::P1),
            fixable("run", "acme/docs", "marked", Tier::P1),
            fixable("gone", "acme/docs", "lodash", Tier::P1),
            fixable("done", "acme/docs", "semver", Tier::P1),
        ];
        let at = |fs: &mut Vec<(Finding, FindingState)>, id: &str| {
            fs.iter().position(|(f, _)| f.id == id).unwrap()
        };
        let i = at(&mut fs, "nofix");
        fs[i].0.fixed_version = None;
        let i = at(&mut fs, "pr");
        fs[i].0.status = Status::PrOpen;
        fs[i].0.pr = Some(sec::PrRef {
            number: 9,
            url: "https://github.com/acme/api/pull/9".into(),
            state: "open".into(),
            ..Default::default()
        });
        let i = at(&mut fs, "run");
        fs[i].0.status = Status::Fixing;
        let i = at(&mut fs, "gone");
        fs[i].0.status = Status::Dismissed;
        let i = at(&mut fs, "done");
        fs[i].0.status = Status::Fixed;

        // The list's own answer: every matching group with a checkbox.
        let listed = |q: &GroupQuery| -> Vec<String> {
            let mut ids: Vec<String> = matching_groups(&fs, q)
                .unwrap()
                .into_iter()
                .filter(group_fixable)
                .flat_map(|g| g.finding_ids)
                .collect();
            ids.sort();
            ids
        };
        let resolved = |b: &FixBody| {
            let mut s = resolve_selection(&fs, b).unwrap();
            s.ids.sort();
            s
        };
        for q in [
            GroupQuery::default(),
            GroupQuery {
                tier: Some("P1".into()),
                ..Default::default()
            },
            GroupQuery {
                repo: Some("acme/api".into()),
                ..Default::default()
            },
            GroupQuery {
                q: Some("tar".into()),
                ..Default::default()
            },
            GroupQuery {
                status: Some("all".into()),
                sort: Some("package".into()),
                cursor: Some("50".into()),
                ..Default::default()
            },
        ] {
            assert_eq!(resolved(&select(q.clone(), &[])).ids, listed(&q), "{q:?}");
        }
        let all = resolved(&select(GroupQuery::default(), &[]));
        assert_eq!(
            all,
            Selection {
                ids: ["a1", "a2", "b", "c", "d"].map(String::from).to_vec(),
                fixes: 4,
                matched: 4,
                left_fixes: 0,
                left_findings: 0,
                by_filter: true,
            }
        );
        assert_eq!(
            group_page(&fs, &GroupQuery::default()).unwrap().fixable,
            all.fixes,
            "the count the list offers is the count it selects"
        );
        // Unticked rows stay out; a group with every finding unticked is gone.
        let less = resolved(&select(GroupQuery::default(), &["b", "a2", "a1"]));
        assert_eq!(less.ids, vec!["c", "d"]);
        assert_eq!((less.fixes, less.matched), (2, 2));
        // The picked form is unchanged; the forms don't mix; the list's
        // filters are checked as the list checks them.
        let picked = FixBody {
            finding_ids: vec!["a1".into()],
            ..Default::default()
        };
        assert_eq!(resolve_selection(&fs, &picked).unwrap().ids, vec!["a1"]);
        let too_many = FixBody {
            finding_ids: (0..201).map(|i| i.to_string()).collect(),
            ..Default::default()
        };
        assert!(resolve_selection(&fs, &too_many)
            .unwrap_err()
            .contains("send select with the list's filters"));
        let both = FixBody {
            finding_ids: vec!["a1".into()],
            ..select(GroupQuery::default(), &[])
        };
        assert!(resolve_selection(&fs, &both).is_err());
        let mut off = select(GroupQuery::default(), &[]);
        off.select.as_mut().unwrap().all = false;
        assert!(resolve_selection(&fs, &off).is_err());
        let weird = select(
            GroupQuery {
                tier: Some("P9".into()),
                ..Default::default()
            },
            &[],
        );
        assert!(resolve_selection(&fs, &weird).is_err());
        let body: FixBody = serde_json::from_value(json!({
            "select": {"all": true, "filters": {"status": "open", "tier": "P1", "repo": "", "q": ""}, "except_ids": ["b"]},
            "combine": "one_pr"
        }))
        .unwrap();
        assert_eq!(resolved(&body).ids, vec!["a1", "a2", "c"]);
    }

    /// 350 fixes in three repos, every one selected by filter: one PR per
    /// repo with every bump in it, as the picked form makes them.
    #[test]
    fn select_all_groups_one_pr_per_repo() {
        let repos = ["acme/web", "acme/api", "acme/docs"];
        let fs: Vec<(Finding, FindingState)> = (0..350)
            .map(|i| {
                fixable(
                    &format!("f{i:03}"),
                    repos[i % 3],
                    &format!("pkg-{i:03}"),
                    Tier::P2,
                )
            })
            .collect();
        let sel = resolve_selection(&fs, &select(GroupQuery::default(), &["f000"])).unwrap();
        assert_eq!((sel.fixes, sel.ids.len(), sel.left_fixes), (349, 349, 0));
        let cfg = SecurityConfig {
            bundle: sec::Bundle::PerPackage,
            max_fix_runs_per_day: 10,
            ..Default::default()
        };
        let now = chrono::Utc::now();
        let (units, skipped) = sec::manual_units_as(&fs, &sel.ids, &cfg, now, sec::Combine::OnePr);
        assert!(skipped.is_empty());
        let plan = fix_plan_json(&units, &skipped, &fs, &cfg, sec::Combine::OnePr, 0, 0);
        let mut by_repo: Vec<(String, usize)> = plan["units"]
            .as_array()
            .unwrap()
            .iter()
            .map(|u| {
                (
                    u["repo"].as_str().unwrap().to_string(),
                    u["bumps"].as_array().unwrap().len(),
                )
            })
            .collect();
        by_repo.sort();
        assert_eq!(
            by_repo,
            vec![
                ("acme/api".to_string(), 117),
                ("acme/docs".to_string(), 116),
                ("acme/web".to_string(), 116),
            ]
        );
        assert_eq!(
            (
                plan["pr_count"].as_u64(),
                plan["starting_now"].as_u64(),
                plan["waiting"].as_u64()
            ),
            (Some(3), Some(3), Some(0))
        );
    }

    /// The day's limits never turn a request down: the plan says which
    /// repos start now and which wait for tomorrow, and why.
    #[test]
    fn the_daily_limits_make_repos_wait_for_tomorrow_not_an_error() {
        let repos = ["acme/a", "acme/b", "acme/c", "acme/d", "acme/e"];
        let mut fs: Vec<(Finding, FindingState)> = repos
            .iter()
            .enumerate()
            .map(|(i, r)| fixable(&format!("f{i}"), r, &format!("pkg-{i}"), Tier::P1))
            .collect();
        let cfg = SecurityConfig {
            max_fix_runs_per_day: 3,
            max_fix_tokens_per_day: 2_000_000,
            ..Default::default()
        };
        let sel = resolve_selection(&fs, &select(GroupQuery::default(), &[])).unwrap();
        let now = chrono::Utc::now();
        let plan_for = |fs: &[(Finding, FindingState)], runs: u64, tokens: u64| {
            let (units, skipped) =
                sec::manual_units_as(fs, &sel.ids, &cfg, now, sec::Combine::OnePr);
            fix_plan_json(
                &units,
                &skipped,
                fs,
                &cfg,
                sec::Combine::OnePr,
                runs,
                tokens,
            )
        };
        let waits = |plan: &Value| -> Vec<Option<String>> {
            plan["units"]
                .as_array()
                .unwrap()
                .iter()
                .map(|u| u["waits"].as_str().map(String::from))
                .collect()
        };
        // One run used today: two repos start, three wait for tomorrow.
        let plan = plan_for(&fs, 1, 0);
        let words = sec::waiting_runs(3);
        let runs = Some(words.clone());
        assert_eq!(
            waits(&plan),
            vec![None, None, runs.clone(), runs.clone(), runs.clone()]
        );
        assert!(words.contains("Next starts tomorrow"));
        assert_eq!(
            (plan["starting_now"].as_u64(), plan["waiting"].as_u64()),
            (Some(2), Some(3))
        );
        assert!(plan["units"][0]["starts_now"].as_bool().unwrap());
        // The token limit used up: every repo waits.
        let plan = plan_for(&fs, 0, 2_000_000);
        assert_eq!(waits(&plan), vec![Some(sec::waiting_tokens(2_000_000)); 5]);
        // A repo with a run in progress waits for it; the next repo takes the slot.
        let busy = fixable("busy", "acme/a", "other", Tier::P3);
        fs.push((
            Finding {
                status: Status::Fixing,
                ..busy.0
            },
            busy.1,
        ));
        let plan = plan_for(&fs, 0, 0);
        let first = &plan["units"][0];
        assert_eq!(first["repo"], "acme/a");
        assert_eq!(first["waits"], sec::WAITING_REPO);
        assert_eq!(plan["starting_now"], 3);
    }

    /// A filter selection past the bound is a plan with a note, never a
    /// validation error: the most urgent fixes go, the rest wait for the
    /// next request.
    #[test]
    fn a_selection_past_the_bound_is_a_note_not_an_error() {
        let n = MAX_SELECTED_FINDINGS + 150;
        let fs: Vec<(Finding, FindingState)> = (0..n)
            .map(|i| {
                let tier = if i % 2 == 0 { Tier::P3 } else { Tier::P0 };
                fixable(
                    &format!("f{i:05}"),
                    "acme/web",
                    &format!("pkg-{i:05}"),
                    tier,
                )
            })
            .collect();
        let sel = resolve_selection(&fs, &select(GroupQuery::default(), &[])).unwrap();
        assert_eq!(sel.ids.len(), MAX_SELECTED_FINDINGS);
        assert_eq!(
            (sel.fixes, sel.left_fixes, sel.left_findings),
            (1000, 150, 150)
        );
        assert_eq!(sel.matched, n);
        let p0 = fs
            .iter()
            .filter(|(f, _)| f.tier == Some(Tier::P0))
            .map(|(f, _)| f.id.clone())
            .collect::<std::collections::HashSet<_>>();
        assert!(
            p0.iter().all(|id| sel.ids.contains(id)),
            "every P0 is in the part that goes"
        );
        let j = sel.json();
        assert_eq!(j["left_fixes"], 150);
        assert!(j["note"]
            .as_str()
            .unwrap()
            .starts_with("This request takes the first 1000 fixes (1000 findings)"));
        let small = resolve_selection(&fs[..3], &select(GroupQuery::default(), &[])).unwrap();
        assert_eq!(small.json()["note"], Value::Null);
    }

    /// The Sources rows read every repository's own state: one repository
    /// with alerts off says so (with which one) even when the repository read
    /// last is fine, and once each repository's check passes again the row is
    /// "on" with when it recovered.
    #[test]
    fn sources_read_every_repository_and_clear_when_their_checks_pass() {
        use common::problems::{record, Check, Kind, Outcome, ProblemState};
        let state = |check: Check, fail: Option<Kind>| {
            let mut st = ProblemState::default();
            if let Some(k) = fail {
                record(
                    &mut st,
                    check,
                    Outcome::Fail(k, "Dependabot alerts are off for this repository.".into()),
                    "2026-11-11T01:00:00Z",
                );
            }
            record(&mut st, check, Outcome::Pass, "2026-11-11T02:00:00Z");
            st
        };
        let row = |deps: &[Item], team: &Item, id: &str| {
            source_rows(team, &Item::new(), &[], deps)
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["id"] == id)
                .unwrap()
                .clone()
        };
        let dep_row = |repo: &str, st: &ProblemState| {
            let mut i = item(&[("repo", repo)]);
            i.insert("problem_dependabot".into(), AttributeValue::S(st.to_json()));
            i
        };
        // acme/api is off now; acme/web (read last, team row "on") is fine.
        let mut off = ProblemState::default();
        record(
            &mut off,
            Check::Dependabot,
            Outcome::Fail(
                Kind::DependabotOff,
                "Dependabot alerts are off for this repository.".into(),
            ),
            "2026-11-11T03:00:00Z",
        );
        let on = state(Check::Dependabot, None);
        let team = item(&[("dependabot", "on")]);
        let r = row(
            &[dep_row("acme/api", &off), dep_row("acme/web", &on)],
            &team,
            "dependabot",
        );
        assert_eq!(r["state"], "off");
        assert_eq!(
            r["reason"],
            "acme/api: Dependabot alerts are off for this repository."
        );
        // It passes again: on, with when it recovered, and no old text.
        let recovered = state(Check::Dependabot, Some(Kind::DependabotOff));
        let r = row(
            &[dep_row("acme/api", &recovered), dep_row("acme/web", &on)],
            &team,
            "dependabot",
        );
        assert_eq!(r["state"], "ok");
        assert_eq!(r["reason"], "");
        assert_eq!(r["recovered_at"], "2026-11-11T02:00:00Z");
        // A row from before the problem state reads its old fields per repository.
        let legacy = [
            item(&[
                ("repo", "acme/api"),
                ("osv_error", "OSV answered 503"),
                ("updated_at", "2026-11-11T01:00:00Z"),
            ]),
            item(&[
                ("repo", "acme/web"),
                ("osv_synced_at", "2026-11-11T01:00:00Z"),
                ("updated_at", "2026-11-11T01:00:00Z"),
            ]),
        ];
        let r = row(&legacy, &Item::new(), "osv");
        assert_eq!(r["state"], "error");
        assert_eq!(
            r["reason"],
            "acme/api: OSV answered 503; tried again on the next check."
        );
    }

    /// EPSS: a failed read is an error, never a fresh sync; a later pass clears it.
    #[test]
    fn epss_says_a_failed_read_until_the_next_read_passes() {
        use common::problems::{record, Check, Kind, Outcome, ProblemState};
        let mut st = ProblemState::default();
        record(
            &mut st,
            Check::Epss,
            Outcome::Fail(
                Kind::EpssReadFailed,
                "FIRST's scores couldn't be read (FIRST answered 503); tried again tomorrow."
                    .into(),
            ),
            "2026-11-11T00:20:00Z",
        );
        let mut team = item(&[("epss_synced_at", "2026-11-10T00:20:00Z")]);
        team.insert("problem_epss".into(), AttributeValue::S(st.to_json()));
        let epss = |t: &Item| source_rows(t, &Item::new(), &[], &[])[4].clone();
        assert_eq!(epss(&team)["state"], "error");
        assert!(epss(&team)["reason"].as_str().unwrap().contains("503"));
        record(&mut st, Check::Epss, Outcome::Pass, "2026-11-12T00:20:00Z");
        team.insert("problem_epss".into(), AttributeValue::S(st.to_json()));
        assert_eq!(epss(&team)["state"], "ok");
        assert_eq!(epss(&team)["reason"], "");
        assert_eq!(epss(&team)["recovered_at"], "2026-11-12T00:20:00Z");
    }
}
