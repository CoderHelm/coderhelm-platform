//! Navigator, CoderHelm's project manager: the team's sprint (or board) with
//! where every ticket is, the order rules that hold work, what is stuck and
//! what to do about it.
//!
//! - `GET /api/navigator?board=<project>&sprint=<id|active>`: the whole page.
//! - `GET /api/navigator/item?key=ACME-12`: one ticket, with its rules.
//! - `GET /api/navigator/boards`: the team's boards (Jira projects).
//! - `POST /api/navigator/rules`, `DELETE /api/navigator/rules/:id`: order rules.
//! - `POST /api/navigator/suggestions/:id/accept` and `/dismiss`.
//!
//! One engine: the rules are `common::order_rules` (the plan's waits, a run's
//! wait for a change, Jira "blocks" links and the people's own rules are all
//! rows there), their gates are the run start and the merge gate in the
//! worker, and what the page shows is `common::course_view`. The same
//! functions answer the routes, the MCP tools (`mcp_server`, through these
//! routes) and Chat (`course_tools`). Everything is read for the session's
//! team only; the Jira app is asked for the team's own projects.
//!
//! Nothing is guessed: what couldn't be read is said (`unknowns`), a deploy
//! nobody reported stays unknown, and a Jira write needs the person's proven
//! link (`identity::proven_jira`), like For you's Give.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    Extension, Json,
};
use common::course_facts::{RunNote, TicketInfo, Viewer};
use common::course_model::{Condition, RuleKind, Suggestion};
use common::course_state::{self, Compare, DynamoFacts, Facts, SprintSnapshot};
use common::course_suggest::Accept;
use common::course_view::{self, Board, Input, PrIn, RawItem, RunIn, SprintMeta};
use common::course_wire::{self, Answer, TeamRead};
use common::order_rules::{
    self, Draft, DynamoRules, ItemState, Rule, RuleError, RuleStore, Source,
};
use serde::Deserialize;
use serde_json::{json, Value};
use tracing::warn;

use super::chat_work_needs as needs;
use super::foryou_link::user_of;
use crate::behind::on_heap;
use crate::models::Claims;
use crate::AppState;

type Refusal = (StatusCode, Json<Value>);

fn refuse(code: StatusCode, msg: &str) -> Refusal {
    (code, Json(json!({ "error": msg })))
}

/// A refusal the page tells apart by its `code`.
fn refuse_coded(status: StatusCode, msg: &str, code: &str) -> Refusal {
    (status, Json(json!({ "error": msg, "code": code })))
}

/// What a board that couldn't be read answers: 409 `jira_not_connected` or
/// `jira_app_old`, 502 `jira_failed`, each with the words for the person.
fn unread(state_: &str, detail: &str) -> Refusal {
    match state_ {
        "app_old" => refuse_coded(StatusCode::CONFLICT, detail, "jira_app_old"),
        "failed" => refuse_coded(StatusCode::BAD_GATEWAY, detail, "jira_failed"),
        _ => refuse_coded(StatusCode::CONFLICT, detail, "jira_not_connected"),
    }
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

fn st<'a>(item: &'a super::foryou::Item, k: &str) -> &'a str {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .map(String::as_str)
        .unwrap_or("")
}

fn num(item: &super::foryou::Item, k: &str) -> u64 {
    item.get(k)
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse().ok())
        .unwrap_or(0)
}

fn time(s: &str) -> i64 {
    needs::parse_time(s).map(|t| t.timestamp()).unwrap_or(0)
}

// ── What is asked ───────────────────────────────────────────────────────────

#[derive(Debug, Clone, Default, Deserialize)]
pub struct Params {
    /// A Jira project key; empty: every project the team enabled.
    pub board: Option<String>,
    /// A sprint id, or `active` (the default).
    pub sprint: Option<String>,
    /// `mine` (the viewer's tickets and what waits on them) or `everyone`
    /// (the default for callers that don't say, such as Chat and the MCP
    /// tools; the page always asks for one).
    pub view: Option<String>,
    /// Read Jira again instead of serving the kept read.
    pub refresh: Option<bool>,
}

/// Whether the answer is narrowed to the viewer.
fn wants_mine(p: &Params) -> bool {
    p.view.as_deref().map(str::trim) == Some("mine")
}

fn clean_board(b: &Option<String>) -> Result<Option<String>, Refusal> {
    match b.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        None => Ok(None),
        Some(k) => order_rules::valid_key(&format!("{k}-1"))
            .map(|_| Some(k.to_ascii_uppercase()))
            .ok_or_else(|| {
                refuse(
                    StatusCode::BAD_REQUEST,
                    "That isn't a board (a Jira project key).",
                )
            }),
    }
}

fn clean_sprint(s: &Option<String>) -> Result<Option<String>, Refusal> {
    match s
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "active")
    {
        None => Ok(None),
        Some(id) if id.len() <= 9 && id.chars().all(|c| c.is_ascii_digit()) => {
            Ok(Some(id.to_string()))
        }
        Some(_) => Err(refuse(
            StatusCode::BAD_REQUEST,
            "The sprint is a number, or \"active\".",
        )),
    }
}

// ── The team's Jira projects and the Jira app ───────────────────────────────

/// The projects the team enabled: key and name.
pub(crate) async fn team_projects(state: &AppState, team: &str) -> Vec<(String, String)> {
    let Ok(out) = state
        .dynamo
        .query()
        .table_name(&state.config.jira_config_table_name)
        .key_condition_expression("pk = :p AND begins_with(sk, :s)")
        .expression_attribute_values(":p", AttributeValue::S(team.into()))
        .expression_attribute_values(":s", AttributeValue::S("JIRA#PROJECT#".into()))
        .send()
        .await
    else {
        return Vec::new();
    };
    let mut v: Vec<(String, String)> = out
        .items()
        .iter()
        .filter(|i| {
            i.get("enabled")
                .and_then(|b| b.as_bool().ok())
                .copied()
                .unwrap_or(false)
        })
        .filter_map(|i| {
            let key = st(i, "sk").strip_prefix("JIRA#PROJECT#")?.to_string();
            let name = Some(st(i, "project_name"))
                .filter(|n| !n.is_empty())
                .unwrap_or(&key)
                .to_string();
            Some((key, name))
        })
        .collect();
    v.sort();
    v
}

/// What the Jira app said about the team's board.
enum Read {
    Ok {
        issues: Vec<Value>,
        kind: String,
        truncated: bool,
    },
    Old,
    Failed(String),
}

async fn ask(app: &super::chat_work_tickets::JiraApp, body: Value) -> Result<Value, Read> {
    use common::mcp_remote::http::{GuardedHttps, Http, HttpRequest, Limit};
    let http = GuardedHttps;
    let r = match tokio::time::timeout(
        needs::SOURCE_BUDGET,
        http.send(HttpRequest::json(&app.issues_url, &body, Limit::Metadata)),
    )
    .await
    {
        Ok(Ok(r)) => r,
        Ok(Err(e)) => return Err(Read::Failed(format!("Jira couldn't be reached: {e}"))),
        Err(_) => return Err(Read::Failed("Jira didn't answer in time".into())),
    };
    if r.status != 200 {
        return Err(Read::Failed(format!("Jira's app answered {}", r.status)));
    }
    r.json()
        .ok_or_else(|| Read::Failed("Jira's app sent something unreadable".into()))
}

/// How long a finished answer is served as it is, and how long it is served
/// while a new one is made behind it (seconds). A kept answer is shown, with
/// its age, for as long as the table keeps it usable
/// (`foryou_cache::USABLE_SECS`) while a new one is made behind it: a cold
/// open never waits for the board.
const ANSWER_FRESH_SECS: i64 = 10;
const ANSWER_STALE_SECS: i64 = super::foryou_cache::USABLE_SECS;

/// What is kept between requests on this instance: finished answers, one
/// store, every key starting with the team id (a rule or suggestion changing
/// on a team drops its entries at once). The team's sprint is kept apart, for
/// every instance (`team_jira`).
#[derive(Clone)]
enum Kept {
    Answer(i64, Value),
    /// A fresh read of the entry is running.
    Busy,
}

type KeptCache = HashMap<String, Kept>;

fn kept() -> &'static std::sync::Mutex<KeptCache> {
    static KEPT: std::sync::OnceLock<std::sync::Mutex<KeptCache>> = std::sync::OnceLock::new();
    KEPT.get_or_init(Default::default)
}

fn kept_get(key: &str) -> Option<Kept> {
    kept().lock().ok()?.get(key).cloned()
}

fn kept_put(key: String, v: Kept) {
    if let Ok(mut c) = kept().lock() {
        let t = now();
        c.retain(|_, k| match k {
            Kept::Answer(at, _) => t - *at < ANSWER_STALE_SECS,
            Kept::Busy => true,
        });
        c.insert(key, v);
    }
}

/// Takes the entry's refresh, false when one is already running.
fn kept_claim(key: &str) -> bool {
    kept().lock().is_ok_and(|mut c| {
        let busy = format!("{key}|busy");
        !c.contains_key(&busy) && c.insert(busy, Kept::Busy).is_none()
    })
}

fn kept_release(key: &str) {
    if let Ok(mut c) = kept().lock() {
        c.remove(&format!("{key}|busy"));
    }
}

fn forget_answers(team: &str) {
    if let Ok(mut c) = kept().lock() {
        c.retain(|k, v| matches!(v, Kept::Busy) || !k.starts_with(&format!("{team}|")));
    }
}

/// What the team's kept board says, and its age in seconds. The board is
/// kept for everyone (`team_jira`): a request gets it at once and a new read
/// runs behind it when it is old or `refresh` asks; only a team's very first
/// read waits.
async fn read_board(
    state: &Arc<AppState>,
    team: &str,
    app: &super::chat_work_tickets::JiraApp,
    projects: &[String],
    sprint: Option<&str>,
    refresh: bool,
) -> (Read, i64) {
    use super::team_jira::{self, Missing};
    match team_jira::read(state, team, app, projects, sprint, refresh).await {
        Ok(s) => (
            Read::Ok {
                issues: s.board.issues.clone(),
                kind: s.board.kind.clone(),
                truncated: s.board.truncated,
            },
            s.age,
        ),
        Err(Missing::Old) => (Read::Old, 0),
        Err(Missing::Failed(e)) => (Read::Failed(e), 0),
    }
}

/// How long the team's pace is kept (seconds): past sprints do not change
/// within a working day, and the read pages through Jira.
const PACE_KEPT_SECS: i64 = 6 * 3_600;

/// After a pace read failed, how long until it is tried again.
const PACE_RETRY_SECS: i64 = 600;

/// When it was read, and the past sprints (`None`: it couldn't be read).
type PaceRow = (i64, Option<Vec<common::course_pace::PastSprint>>);

fn pace_kept() -> &'static std::sync::Mutex<HashMap<String, PaceRow>> {
    static C: std::sync::OnceLock<std::sync::Mutex<HashMap<String, PaceRow>>> =
        std::sync::OnceLock::new();
    C.get_or_init(Default::default)
}

/// The kept shape of the past sprints. One kept by a version from before the
/// finished tickets were dated is served, and read again at once.
const PACE_SHAPE: i64 = 2;

/// What the team finished in its last closed sprints, from Jira's own record
/// (the app's `pace` read), and whether its first read is on its way. A
/// request never waits on Jira for it: what is kept (here, or in the table,
/// where every instance and a restarted one find it) is returned at once, old
/// or not, and a new read runs behind the request when it is old or `refresh`
/// asks. `None` before the first read finishes, or when the Jira app is from
/// before the read: the forecast then says it has nothing to go by.
async fn read_pace(
    state: &Arc<AppState>,
    team: &str,
    app: &super::chat_work_tickets::JiraApp,
    projects: &[String],
    refresh: bool,
) -> (Option<Vec<common::course_pace::PastSprint>>, bool) {
    use super::foryou_cache as store;
    let name = projects.join(",");
    let key = format!("{team}|pace|{name}");
    let mut kept = pace_kept().lock().ok().and_then(|c| c.get(&key).cloned());
    if kept.is_none() {
        if let Some(k) = store::get(state, team, store::KIND_PACE, &name).await {
            let rows = common::course_pace::past_sprints_of(&k.doc["sprints"]);
            let at = if k.doc["shape"].as_i64() == Some(PACE_SHAPE) {
                k.at
            } else {
                0
            };
            let row: PaceRow = (at, Some(rows));
            if let Ok(mut c) = pace_kept().lock() {
                c.insert(key.clone(), row.clone());
            }
            kept = Some(row);
        }
    }
    let good_for = match &kept {
        Some((_, Some(_))) => PACE_KEPT_SECS,
        _ => PACE_RETRY_SECS,
    };
    let fresh = kept.as_ref().is_some_and(|(at, _)| now() - at < good_for);
    if refresh || !fresh {
        let (state, team, app, projects) = (
            state.clone(),
            team.to_string(),
            app.clone(),
            projects.to_vec(),
        );
        store::spawn_once(format!("pace#{key}"), async move {
            let rows = fetch_pace(&app, &projects).await;
            let doc = rows.as_ref().map(
                |r| json!({"shape": PACE_SHAPE, "sprints": common::course_pace::kept_form(r)}),
            );
            let first = pace_kept()
                .lock()
                .map(|mut c| {
                    // The answers made without it, or from an older shape, are
                    // made again.
                    let had = matches!(c.get(&key), Some((at, Some(_))) if *at > 0);
                    match (rows, c.get_mut(&key)) {
                        // A failed read never takes a good one away; it is
                        // tried again in a while, not on every request.
                        (None, Some((at, Some(_)))) => {
                            *at = now() - PACE_KEPT_SECS + PACE_RETRY_SECS;
                        }
                        (rows, _) => {
                            c.insert(key, (now(), rows));
                        }
                    }
                    !had
                })
                .unwrap_or(false);
            if let Some(doc) = doc {
                store::put(&state, &team, store::KIND_PACE, &name, &doc).await;
                if first {
                    store::touch(&state, &team, &[store::KIND_NAV], None, false).await;
                }
            }
        });
    }
    let reading = kept.is_none();
    (kept.and_then(|(_, rows)| rows), reading)
}

/// The most answers one read of the finished tickets goes through (100 tickets
/// each).
const PACE_PAGES: usize = 20;

/// The background read behind [`read_pace`]: each ticket finished in the past
/// sprints, dated, a few pages of Jira at a time. An app from before it dated
/// them answers the first question with the counts alone, and those are used.
async fn fetch_pace(
    app: &super::chat_work_tickets::JiraApp,
    projects: &[String],
) -> Option<Vec<common::course_pace::PastSprint>> {
    let mut pages: Vec<Value> = Vec::new();
    let mut next = String::new();
    // How far back the pages reach: the look-back, or less when they run out.
    let mut from = i64::MAX;
    for _ in 0..PACE_PAGES {
        let page = finishes_page(app, projects, &next).await?;
        if !page["finishes"].is_array() {
            return Some(common::course_pace::past_sprints_of(&page["sprints"]));
        }
        next = page["next"].as_str().unwrap_or("").to_string();
        from = page["from"].as_i64().unwrap_or(from);
        pages.push(page);
        if next.is_empty() {
            from = now() - PACE_LOOKBACK_SECS;
            break;
        }
    }
    Some(common::course_pace::from_pages(&pages, from))
}

/// One answer of the app, asked for again when Jira was busy: a read that
/// lost a page would count some sprints low.
async fn finishes_page(
    app: &super::chat_work_tickets::JiraApp,
    projects: &[String],
    next: &str,
) -> Option<Value> {
    for wait in [0, 2, 10] {
        tokio::time::sleep(std::time::Duration::from_secs(wait)).await;
        let v = ask(
            app,
            json!({ "forge_secret": app.secret, "team_sprint": {
                "projects": projects, "pace": true, "finishes": true, "next": next,
            } }),
        )
        .await;
        if let Ok(v) = v {
            if v["team_sprint"]["found"] == true && v["team_sprint"]["pace"].is_object() {
                return Some(v["team_sprint"]["pace"].clone());
            }
        }
    }
    None
}

/// How far back the Jira app reads finished tickets (seconds).
const PACE_LOOKBACK_SECS: i64 = 120 * 86_400;

const NO_SPRINT_FIELD: &str = "Jira didn't say which sprint each ticket is in, so Navigator can't tell your sprint from the rest. In Jira, check that the CoderHelm app can read the Sprint field (Apps, CoderHelm), then reload.";

const APP_OLD: &str = "Update the CoderHelm Jira app: your Jira site runs an older version that can't read the whole sprint. An admin updates it in Atlassian Administration.";

fn raw_of(v: &Value) -> RawItem {
    let list = |k: &str| -> Vec<String> {
        v[k].as_array()
            .into_iter()
            .flatten()
            .filter_map(|x| x.as_str().map(str::to_string))
            .collect()
    };
    RawItem {
        key: v["key"].as_str().unwrap_or("").to_string(),
        title: v["summary"].as_str().unwrap_or("").to_string(),
        status: v["status"].as_str().unwrap_or("").to_string(),
        category: v["status_category"].as_str().unwrap_or("").to_string(),
        assignee_id: v["assignee_id"].as_str().unwrap_or("").to_string(),
        assignee_name: v["assignee"].as_str().unwrap_or("").to_string(),
        description_len: v["description"]
            .as_str()
            .map(|d| d.len() as u32)
            .unwrap_or(0),
        status_since: time(v["status_since"].as_str().unwrap_or("")),
        points: v["points"].as_f64(),
        blocks: list("blocks"),
        blocked_by: list("blocked_by"),
        joined_at: time(v["sprint_since"].as_str().unwrap_or("")),
    }
}

// ── GitHub's compare, through the team's installation ───────────────────────

pub(super) struct GatewayCompare<'a> {
    state: &'a AppState,
    token: Option<String>,
}

/// GitHub's compare as the team's connection.
pub(super) async fn compare<'a>(state: &'a AppState, team: &str) -> GatewayCompare<'a> {
    GatewayCompare {
        state,
        token: super::brain::github_token(state, team).await,
    }
}

#[async_trait::async_trait]
impl Compare for GatewayCompare<'_> {
    async fn contains(&self, repo: &str, ancestor: &str, descendant: &str) -> Result<bool, String> {
        let token = self
            .token
            .as_deref()
            .ok_or("GitHub isn't reachable for this team")?;
        let (code, v) = super::merge_control::gh_get(
            self.state,
            token,
            &format!("https://api.github.com/repos/{repo}/compare/{ancestor}...{descendant}"),
        )
        .await?;
        if code != 200 {
            return Err(format!("GitHub answered {code}"));
        }
        match v["status"].as_str() {
            Some("ahead" | "identical") => Ok(true),
            Some("behind" | "diverged") => Ok(false),
            other => Err(format!("GitHub's compare said {other:?}")),
        }
    }
}

fn facts(state: &AppState) -> DynamoFacts {
    super::course_hooks::facts(state)
}

pub(super) fn rules_store(state: &AppState) -> DynamoRules {
    DynamoRules {
        dynamo: state.dynamo.clone(),
        settings_table: state.config.settings_table_name.clone(),
    }
}

// ── Reading everything for one board ────────────────────────────────────────

/// Everything one answer is built from, with what was read.
#[derive(Default)]
pub struct Gathered {
    pub input: Input,
    /// What the brain reads beyond `input`: the Jira issues as the app sent
    /// them, the team's pull request records and runs, the installation.
    pub issues: Vec<Value>,
    pub records: Vec<common::pr_record::PrRecord>,
    pub runs: Vec<super::foryou::Item>,
    pub installation: u64,
    /// Which sprint the page is about, and the others found.
    pub scope: common::course_scope::Scope,
    /// The Jira account matched to the viewer (a link or a match), if any.
    pub matched_account: Option<String>,
    /// Seconds old the Jira read is (0: just read).
    pub board_age: i64,
    /// Something this answer lacks is being read for the first time (the
    /// sprint's finished tickets, the team's pace): the page looks again soon.
    pub reading: bool,
    /// `ok`, `app_old`, `not_connected` or `failed`, and the words.
    pub state: &'static str,
    pub detail: String,
}

async fn dismissals(state: &AppState, team: &str) -> Vec<(String, String)> {
    let Ok(out) = state
        .dynamo
        .query()
        .table_name(&state.config.settings_table_name)
        .key_condition_expression("pk = :p AND begins_with(sk, :s)")
        .expression_attribute_values(":p", AttributeValue::S(team.into()))
        .expression_attribute_values(":s", AttributeValue::S(DISMISS_PREFIX.into()))
        .send()
        .await
    else {
        return Vec::new();
    };
    out.items()
        .iter()
        .filter_map(|i| {
            Some((
                st(i, "sk").strip_prefix(DISMISS_PREFIX)?.to_string(),
                st(i, "fingerprint").to_string(),
            ))
        })
        .collect()
}

const DISMISS_PREFIX: &str = "COURSE#DISMISS#";
/// A Jira link whose rule a person removed while the link stays in Jira.
const IGNORE_LINK_PREFIX: &str = "COURSE#IGNORELINK#";

/// How long the link CoderHelm itself wrote for a rule that went is left
/// unread: until no kept read of the sprint still shows it.
const WRITTEN_LINK_IGNORED_SECS: i64 = 900;

/// Leaves the Jira link behind a removed rule unread: for good when a person
/// made the link in Jira (it stays there), for a while when CoderHelm wrote it
/// (it is taken away, and a sprint read kept from before still shows it).
pub(super) async fn ignore_link(state: &AppState, team: &str, rule: &Rule) {
    let Some((id, until)) = ignored_link_of(rule, now()) else {
        return;
    };
    let mut put = state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", AttributeValue::S(team.to_string()))
        .item("sk", AttributeValue::S(format!("{IGNORE_LINK_PREFIX}{id}")))
        .item("at", AttributeValue::N(now().to_string()));
    if let Some(until) = until {
        put = put.item("until", AttributeValue::N(until.to_string()));
    }
    if let Err(e) = put.send().await {
        warn!(error = %e, "Navigator: a removed rule's Jira link isn't ignored");
    }
}

/// The link of this rule counts again.
pub(super) async fn unignore_link(state: &AppState, team: &str, rule: &Rule) {
    let Some((id, _)) = ignored_link_of(rule, 0) else {
        return;
    };
    let _ = state
        .dynamo
        .delete_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S(team.to_string()))
        .key("sk", AttributeValue::S(format!("{IGNORE_LINK_PREFIX}{id}")))
        .send()
        .await;
}

/// The id a rule's Jira link is read back as, and until when to leave it
/// unread (`None`: for good). `None` when no link stands behind the rule.
fn ignored_link_of(rule: &Rule, now: i64) -> Option<(String, Option<i64>)> {
    if rule.source == Source::JiraLink {
        return Some((rule.id.clone(), None));
    }
    if rule.kind != RuleKind::StartAfter {
        return None;
    }
    let link = order_rules::from_jira_link(rule.object_key.as_deref()?, &rule.subject_key, now)?;
    Some((link.id, Some(now + WRITTEN_LINK_IGNORED_SECS)))
}

/// Rule ids of Jira links whose rule a person removed.
async fn ignored_links(state: &AppState, team: &str) -> BTreeSet<String> {
    let Ok(out) = state
        .dynamo
        .query()
        .table_name(&state.config.settings_table_name)
        .key_condition_expression("pk = :p AND begins_with(sk, :s)")
        .expression_attribute_values(":p", AttributeValue::S(team.into()))
        .expression_attribute_values(":s", AttributeValue::S(IGNORE_LINK_PREFIX.into()))
        .send()
        .await
    else {
        return BTreeSet::new();
    };
    let t = now();
    out.items()
        .iter()
        .filter(|i| {
            let until = num(i, "until") as i64;
            until == 0 || t < until
        })
        .filter_map(|i| {
            st(i, "sk")
                .strip_prefix(IGNORE_LINK_PREFIX)
                .map(str::to_string)
        })
        .collect()
}

/// The legacy orderings, read as rules: a plan's task waits (old plans have
/// no stored rule yet) and runs waiting on a change.
async fn legacy_rules(
    state: &AppState,
    team: &str,
    runs: &[super::foryou::Item],
    stored: &[Rule],
) -> Vec<Rule> {
    use common::plan_dependents::{DynamoPlans, PlanStore};
    let t = now();
    let mut out: Vec<Rule> = Vec::new();
    let plans = DynamoPlans {
        dynamo: state.dynamo.clone(),
        settings_table: state.config.settings_table_name.clone(),
        plans_table: state.config.plans_table_name.clone(),
    };
    if let Ok(tasks) = plans.team_tasks(team).await {
        let mut by_plan: BTreeMap<String, Vec<(String, String, String)>> = BTreeMap::new();
        for task in tasks {
            by_plan.entry(task.plan_id.clone()).or_default().push((
                task.task_id,
                task.jira_ticket_key,
                task.depends_on,
            ));
        }
        for (plan, rows) in by_plan {
            out.extend(order_rules::plan_rules(&plan, "", &rows, t));
        }
    }
    for r in runs.iter().filter(|r| st(r, "status") == "awaiting_change") {
        if let Some(dep) =
            common::change_wait::Dependency::from_json(st(r, common::change_wait::FIELD))
        {
            if !dep.rule_id.is_empty() {
                continue;
            }
            for part in dep.parts() {
                out.extend(order_rules::from_dependency(st(r, "ticket_id"), &part, t));
            }
        }
    }
    out.retain(|r| !stored.iter().any(|s| s.id == r.id));
    out
}

fn run_in(r: &super::foryou::Item) -> RunIn {
    RunIn {
        ticket: st(r, "ticket_id").to_string(),
        fact: common::course_model::RunFact {
            id: st(r, "run_id").to_string(),
            state: st(r, "status").to_string(),
            step: num(r, "run_step") as u32,
            steps_total: num(r, "steps_total") as u32,
            last_event_at: time(st(r, "updated_at")),
            started_at: time(st(r, "created_at")),
            // When it started waiting for a person (needs_input), from what it
            // waits for; 0 when it is not waiting.
            asked_at: if st(r, "status") == common::run_status::NEEDS_INPUT {
                common::run_wait::WaitingOn::of_item(r)
                    .map(|w| time(&w.since))
                    .unwrap_or(0)
            } else {
                0
            },
            runs_on: common::course_model::RunsOn::of_record(
                st(r, "executor"),
                st(r, "route_reason"),
                st(r, "local_state"),
                st(r, "runner_machine"),
                st(r, "runner_person_name"),
                num(r, "run_step") as u32,
                num(r, "steps_total") as u32,
            ),
            placed: common::local_runs::place::Placed::of_item(r),
        },
        repo: st(r, "repo").to_string(),
        pr_number: num(r, "pr_number"),
        pr_outcome: st(r, "pr_outcome").to_string(),
        created_at: time(st(r, "created_at")),
        merged_at: time(st(r, "merged_at")),
    }
}

fn pr_in(r: &common::pr_record::PrRecord) -> PrIn {
    let failed = r.checks.values().any(|c| {
        c.status == "completed"
            && matches!(
                c.conclusion.as_str(),
                "failure" | "timed_out" | "startup_failure" | "action_required" | "error"
            )
    });
    let running = r.checks.values().any(|c| c.status != "completed");
    let reviews: Vec<&common::pr_record::Review> = r.reviews.values().collect();
    let review = if reviews.iter().any(|v| v.state == "CHANGES_REQUESTED") {
        "changes_requested"
    } else if reviews.iter().any(|v| v.state == "APPROVED") {
        "approved"
    } else if !r.requested.is_empty() {
        "requested"
    } else {
        "none"
    };
    let red_since = r
        .checks
        .values()
        .filter(|c| {
            c.status == "completed"
                && matches!(c.conclusion.as_str(), "failure" | "timed_out" | "error")
        })
        .map(|c| c.at)
        .min()
        .unwrap_or(0);
    let state = match (r.status.as_str(), r.draft) {
        ("open", true) => "draft",
        (s, _) => s,
    };
    PrIn {
        fact: common::course_model::PrFact {
            repo: r.repo.to_ascii_lowercase(),
            number: r.number,
            url: if r.url.is_empty() {
                format!("https://github.com/{}/pull/{}", r.repo, r.number)
            } else {
                r.url.clone()
            },
            state: state.to_string(),
            review: review.to_string(),
            checks: if failed {
                "failing"
            } else if running {
                "pending"
            } else if r.checks.is_empty() {
                "none"
            } else {
                "passing"
            }
            .to_string(),
            head_sha: r.head_sha.clone(),
            merge_sha: Some(r.merge_sha.clone()).filter(|s| !s.is_empty()),
            opened_at: r.created_at,
            review_requested_at: if r.requested.is_empty() {
                0
            } else {
                r.ready_or_created()
            },
            approved_at: reviews
                .iter()
                .filter(|v| v.state == "APPROVED")
                .map(|v| v.at)
                .max()
                .unwrap_or(0),
            checks_red_since: red_since,
            reviewed_at: r
                .review_log
                .iter()
                .filter(|e| e.human)
                .map(|e| e.at)
                .max()
                .unwrap_or(0),
            // The newest push the record saw, else when it was opened.
            last_push_at: r
                .events
                .iter()
                .filter(|e| e.kind == "pushed")
                .map(|e| e.at)
                .max()
                .unwrap_or(r.created_at),
            merged_at: if r.status == "merged" { r.closed_at } else { 0 },
            files: r.files.clone(),
            reviewers: r
                .requested
                .iter()
                .cloned()
                .chain(r.reviews.keys().cloned())
                .collect(),
        },
        tickets: course_state::keys_of_pr(&r.title, &r.head_ref),
        ready_at: r.ready_or_created(),
    }
}

/// Reads the team's board and everything joined to it.
pub async fn gather(
    state: &Arc<AppState>,
    claims: &Claims,
    p: &Params,
) -> Result<Gathered, Refusal> {
    let team = claims.team_id.as_str();
    let board = clean_board(&p.board)?;
    let sprint_id = clean_sprint(&p.sprint)?;
    let t = now();
    let holder = super::roles::holder_for(state, claims).await;
    let readable = {
        let auds = crate::bases::audiences(state, team).await;
        let who = crate::bases::Asker {
            holder: &holder,
            email: &claims.email,
        };
        crate::bases::readable_kinds(&holder, &crate::bases::decide_all(&who, &auds, None))
    };
    let mut input = Input {
        team_id: team.to_string(),
        read_at: t,
        ..Input::default()
    };
    let lap = std::time::Instant::now();
    let (jira_projects_board, installation, stored, dismissed, prs, given, runs, matched) = tokio::join!(
        // Jira is the slowest read: it starts as soon as the team's Jira app and
        // projects are known, while everything else is still being read.
        on_heap(|| async {
            let (jira, projects) = tokio::join!(
                super::chat_work_tickets::load(state, team),
                team_projects(state, team)
            );
            let wanted: Vec<String> = projects
                .iter()
                .filter(|(k, _)| board.as_ref().is_none_or(|b| b == k))
                .map(|(k, _)| k.clone())
                .collect();
            let go = |sprint: Option<&str>| {
                let wanted = wanted.clone();
                let app = jira.app.clone();
                let refresh = p.refresh == Some(true);
                let sprint = sprint.map(str::to_string);
                let can = readable.contains(&"tickets") && !wanted.is_empty();
                async move {
                    match app.as_ref() {
                        Some(app) if can => Some(
                            read_board(state, team, app, &wanted, sprint.as_deref(), refresh).await,
                        ),
                        _ => None,
                    }
                }
            };
            // A chosen sprint reads only that sprint's tickets, so the list of
            // sprints (and which one is the team's) always comes from the
            // team's own read, kept apart by sprint.
            let boards = async {
                if sprint_id.is_some() {
                    tokio::join!(go(sprint_id.as_deref()), go(None))
                } else {
                    (go(None).await, None)
                }
            };
            // The team's pace is read beside the board, so the forecast does
            // not add a wait of its own.
            let pace = async {
                match jira.app.as_ref() {
                    Some(app) if readable.contains(&"tickets") && !wanted.is_empty() => {
                        read_pace(state, team, app, &wanted, p.refresh == Some(true)).await
                    }
                    _ => (None, false),
                }
            };
            let ((read, team_read), pace) = tokio::join!(boards, pace);
            (
                jira,
                projects,
                (read, team_read),
                lap.elapsed().as_millis(),
                pace,
            )
        }),
        async {
            super::api::get_team_installation_id(state, team)
                .await
                .unwrap_or(0)
        },
        async { rules_store(state).read(team).await },
        dismissals(state, team),
        async {
            if readable.contains(&"pull_requests") || readable.contains(&"runs") {
                on_heap(|| super::prs::read_all(state, team)).await.ok()
            } else {
                None
            }
        },
        on_heap(|| given_owners(state, team)),
        // The runs don't depend on the others: read with them.
        async {
            if readable.contains(&"runs") {
                Some(needs::Store::runs(&needs::Dynamo { state }, team).await)
            } else {
                None
            }
        },
        // The viewer's Jira account, by a link or a match.
        async {
            // A link, else the match For you makes on its own (a unique email
            // or name); never a guess.
            crate::identity::shown_jira(state, claims, &user_of(claims)).await
        },
    );
    let (jira, projects, (board_read_early, team_read), jira_ms, pace) = jira_projects_board;
    let (pace, pace_reading) = pace;
    input.pace = pace;
    tracing::info!(
        team,
        read_ms = lap.elapsed().as_millis() as u64,
        jira_ms = jira_ms as u64,
        "Navigator: reads done"
    );
    let runs: Vec<super::foryou::Item> = match runs {
        Some(read) => read.unwrap_or_else(|e| {
            input
                .unknowns
                .push(format!("CoderHelm's runs couldn't be read: {e}"));
            Vec::new()
        }),
        None => {
            input
                .unknowns
                .push("Your role can't see CoderHelm's runs, so runs aren't shown.".into());
            Vec::new()
        }
    };
    let stored_rules = match stored {
        Ok(s) => s.rules,
        Err(e) => {
            input
                .unknowns
                .push(format!("The order rules couldn't be read: {e}"));
            Vec::new()
        }
    };
    input.dismissed = dismissed;
    input.given = given;
    input.runs = runs.iter().map(run_in).collect();
    let mut records: Vec<common::pr_record::PrRecord> = Vec::new();
    if let Some((snap, _)) = &prs {
        records = common::pr_view::records_of(team, &snap.0);
        input.prs = records.iter().map(pr_in).collect();
    } else {
        input
            .unknowns
            .push("Pull requests couldn't be read.".into());
    }

    // The board, from the team's Jira app.
    let out = |state_: &'static str, detail: String, input: Input| Gathered {
        input,
        state: state_,
        detail,
        ..Gathered::default()
    };
    let Some(app) = jira.app.as_ref() else {
        let why = jira.off_words().to_string();
        input.rules = merge_rules(
            stored_rules.clone(),
            legacy_rules(state, team, &runs, &stored_rules).await,
        );
        return Ok(out("not_connected", why, input));
    };
    if !readable.contains(&"tickets") {
        input.rules = merge_rules(
            stored_rules.clone(),
            legacy_rules(state, team, &runs, &stored_rules).await,
        );
        return Ok(out(
            "not_connected",
            "Your role can't see tickets.".into(),
            input,
        ));
    }
    let wanted: Vec<String> = projects
        .iter()
        .filter(|(k, _)| board.as_ref().is_none_or(|b| b == k))
        .map(|(k, _)| k.clone())
        .collect();
    if wanted.is_empty() {
        input.rules = merge_rules(
            stored_rules.clone(),
            legacy_rules(state, team, &runs, &stored_rules).await,
        );
        let why = if board.is_some() {
            "That board isn't one of the Jira projects enabled for CoderHelm.".to_string()
        } else {
            "No Jira project is enabled for CoderHelm yet (Settings, Integrations).".to_string()
        };
        return Ok(out("not_connected", why, input));
    }
    input.board = Board {
        id: board.clone().unwrap_or_else(|| wanted.join(",")),
        name: projects
            .iter()
            .filter(|(k, _)| wanted.contains(k))
            .map(|(_, n)| n.clone())
            .collect::<Vec<_>>()
            .join(", "),
        kind: "scrum".into(),
    };
    let side_issues: Vec<Value>;
    let mut scope = common::course_scope::Scope::default();
    let mut board_age = 0;
    let mut reading = pace_reading;
    let (board_read, age) = board_read_early.unwrap_or((Read::Old, 0));
    board_age = board_age.max(age);
    match board_read {
        Read::Old => {
            input.rules = merge_rules(
                stored_rules.clone(),
                legacy_rules(state, team, &runs, &stored_rules).await,
            );
            return Ok(out("app_old", APP_OLD.into(), input));
        }
        Read::Failed(e) => {
            input.rules = merge_rules(
                stored_rules.clone(),
                legacy_rules(state, team, &runs, &stored_rules).await,
            );
            return Ok(out("failed", e, input));
        }
        Read::Ok {
            issues,
            kind,
            truncated,
        } => {
            // The page is about one sprint (the active one that holds the
            // team's work), or a kanban board's in-progress columns: never
            // every open ticket of the projects.
            let worked: BTreeSet<String> = runs
                .iter()
                .map(|r| st(r, "ticket_id").to_ascii_uppercase())
                .chain(
                    records
                        .iter()
                        .flat_map(|r| course_state::keys_of_pr(&r.title, &r.head_ref)),
                )
                .collect();
            let their_account = matched.clone();
            let theirs: BTreeSet<String> = issues
                .iter()
                .filter(|i| {
                    their_account
                        .as_deref()
                        .is_some_and(|a| i["assignee_id"].as_str() == Some(a))
                })
                .filter_map(|i| i["key"].as_str().map(str::to_string))
                .collect();
            let (issues, chosen_sprint) = if kind == "kanban" {
                let before = issues.len();
                let kept: Vec<Value> = issues
                    .into_iter()
                    .filter(|i| {
                        common::course_scope::in_progress(
                            i["status_category"].as_str().unwrap_or(""),
                        )
                    })
                    .collect();
                scope.left_out = before - kept.len();
                (kept, None)
            } else {
                scope =
                    common::course_scope::choose(&issues, &worked, &theirs, sprint_id.as_deref());
                if sprint_id.is_some() {
                    // The team's own read gives the list; the chosen read gives
                    // the chosen sprint when the team's list lacks it.
                    let team_issues: Vec<Value> = match &team_read {
                        Some((Read::Ok { issues, .. }, _)) => issues.clone(),
                        _ => Vec::new(),
                    };
                    let team_scope =
                        common::course_scope::choose(&team_issues, &worked, &theirs, None);
                    scope = common::course_scope::with_team_list(scope, &team_scope, &issues);
                } else {
                    scope.team = scope.chosen.clone();
                }
                if scope.sprint_unreadable {
                    input.rules = merge_rules(
                        stored_rules.clone(),
                        legacy_rules(state, team, &runs, &stored_rules).await,
                    );
                    return Ok(out("failed", NO_SPRINT_FIELD.into(), input));
                }
                // An open sprint with nothing left to do is an empty sprint; a read
                // that holds only future sprints is no active sprint at all.
                if scope.chosen.is_none() && sprint_id.is_none() && !issues.is_empty() {
                    input.rules = merge_rules(
                        stored_rules.clone(),
                        legacy_rules(state, team, &runs, &stored_rules).await,
                    );
                    return Ok(out(
                        "failed",
                        "No sprint is active for these Jira projects right now, so there is nothing to show. Start the sprint in Jira and reload.".into(),
                        input,
                    ));
                }
                let kept: Vec<Value> = issues
                    .iter()
                    .filter(|i| i["key"].as_str().is_some_and(|k| scope.keep.contains(k)))
                    .cloned()
                    .collect();
                let meta = kept
                    .iter()
                    .find_map(|i| i["sprint"].is_object().then(|| i["sprint"].clone()));
                let mut kept = kept;
                // The open sprint's read leaves out what is finished. The same
                // sprint read by its id has it: that board is kept too and
                // never waited for, and until it is here "done" isn't said.
                input.done_missing = sprint_id.is_none();
                if let (None, Some(id)) = (&sprint_id, scope.chosen.clone()) {
                    let again = p.refresh == Some(true);
                    let (whole, first) =
                        super::team_jira::peek(state, team, app, &wanted, &id, again).await;
                    reading |= first;
                    if let Some(whole) = whole {
                        let n = common::course_scope::add_finished(&mut kept, &whole.issues);
                        scope.count_more(&id, n);
                        input.done_missing = false;
                    }
                }
                (kept, meta)
            };
            side_issues = issues.clone();
            input.board.kind = kind;
            input.site = app.site.clone();
            input.raw = issues
                .iter()
                .map(raw_of)
                .filter(|r| !r.key.is_empty())
                .collect();
            if let Some(s) = chosen_sprint {
                input.sprint = Some(SprintMeta {
                    id: s["id"].to_string().trim_matches('"').to_string(),
                    name: s["name"].as_str().unwrap_or("").to_string(),
                    start: time(s["start_date"].as_str().unwrap_or("")),
                    end: time(s["end_date"].as_str().unwrap_or("")),
                });
            }
            if truncated {
                input.unknowns.push("The sprint has more tickets than one read returns (200); the rest are not shown.".into());
            }
            if input.board.kind == "kanban" {
                input.sprint = None;
            }
        }
    }

    // Jira's own "blocks" links are rules (source jira_link).
    let keys: BTreeSet<String> = input.raw.iter().map(|r| r.key.clone()).collect();
    let mut keep: Vec<Rule> = Vec::new();
    for r in &input.raw {
        for blocker in &r.blocked_by {
            keep.extend(order_rules::from_jira_link(blocker, &r.key, t));
        }
        for blocked in &r.blocks {
            keep.extend(order_rules::from_jira_link(&r.key, blocked, t));
        }
    }
    keep.retain(|k| {
        !stored_rules.iter().any(|s| {
            s.source != Source::JiraLink
                && s.binding
                && s.kind == RuleKind::StartAfter
                && s.subject_key == k.subject_key
                && s.object_key == k.object_key
        })
    });
    let ignored = ignored_links(state, team).await;
    keep.retain(|k| !ignored.contains(&k.id));
    keep.sort_by(|a, b| a.id.cmp(&b.id));
    keep.dedup_by(|a, b| a.id == b.id);
    let sprint_keys: Vec<String> = keys.iter().cloned().collect();
    let in_sprint = |r: &Rule| {
        keys.contains(&r.subject_key) || r.object_key.as_ref().is_some_and(|o| keys.contains(o))
    };
    let truncated_read = input
        .unknowns
        .iter()
        .any(|u| u.contains("more tickets than one read"));
    if !truncated_read {
        match order_rules::sync_source(
            &rules_store(state),
            team,
            Source::JiraLink,
            &in_sprint,
            keep,
            &sprint_keys,
        )
        .await
        {
            Ok(refused) => {
                for (rule, why) in refused {
                    input.unknowns.push(format!(
                        "A Jira link was left out: {}. ({})",
                        why.message(),
                        rule.text()
                    ));
                }
            }
            Err(e) => input.unknowns.push(format!(
                "Jira links couldn't be kept as rules: {}",
                e.message()
            )),
        }
    }
    let stored_rules = rules_store(state)
        .read(team)
        .await
        .map(|s| s.rules)
        .unwrap_or(stored_rules);
    input.rules = merge_rules(
        stored_rules.clone(),
        legacy_rules(state, team, &runs, &stored_rules).await,
    );

    // Merged and deployed, per ticket (the sprint's and those its rules name).
    let mut read_keys: BTreeSet<String> = keys.clone();
    for r in &input.rules {
        read_keys.extend(r.object_key.clone());
    }
    let f = facts(state);
    let cmp = GatewayCompare {
        state,
        token: if installation > 0 {
            crate::auth::github_app::get_installation_token(state, installation)
                .await
                .ok()
        } else {
            None
        },
    };
    let done: Vec<String> = input
        .raw
        .iter()
        .filter(|r| r.category == "done")
        .map(|r| r.key.clone())
        .collect();
    let list: Vec<String> = read_keys.into_iter().collect();
    // Every ticket's merged-and-deployed state is read at once, a bounded
    // number at a time: nothing waits on a ticket it does not depend on.
    let gate = tokio::sync::Semaphore::new(24);
    let states: HashMap<String, ItemState> = futures::future::join_all(list.iter().map(|k| {
        let (f, cmp, done, gate) = (&f, &cmp, &done, &gate);
        async move {
            let _turn = gate.acquire().await;
            (
                k.clone(),
                course_state::item_state(
                    f as &dyn Facts,
                    cmp as &dyn Compare,
                    team,
                    k,
                    done.contains(k),
                )
                .await,
            )
        }
    }))
    .await
    .into_iter()
    .collect();
    input.states = states;

    // The sprint's tickets are kept for the gates (a run about to start has no Jira).
    if keep_sprint_snapshot(
        sprint_id.as_deref(),
        input.sprint.is_some(),
        wanted.len(),
        projects.len(),
    ) {
        let snap = SprintSnapshot {
            keys: sprint_keys,
            done,
            read_at: t,
        };
        if let Err(e) = f.put_sprint(team, &snap).await {
            warn!(team, error = %e, "Navigator: the sprint's tickets were not kept for the gates");
        }
    }
    let mut g = out("ok", String::new(), input);
    g.issues = side_issues;
    g.records = records;
    g.runs = runs;
    g.installation = installation;
    g.scope = scope;
    g.matched_account = matched;
    g.board_age = board_age;
    g.reading = reading;
    Ok(g)
}

/// Whether this read is the team's sprint, to be kept for the gates: the
/// active sprint of every enabled project. A board filtered to one project,
/// or a sprint someone picked by id, would drop the other tickets from it.
fn keep_sprint_snapshot(
    sprint_id: Option<&str>,
    has_sprint: bool,
    read_projects: usize,
    enabled_projects: usize,
) -> bool {
    sprint_id.is_none() && has_sprint && read_projects == enabled_projects
}

fn merge_rules(mut stored: Vec<Rule>, legacy: Vec<Rule>) -> Vec<Rule> {
    stored.extend(legacy);
    stored.sort_by(|a, b| a.created_at.cmp(&b.created_at).then(a.id.cmp(&b.id)));
    stored
}

/// Tickets given to CoderHelm, by key (the person's id).
async fn given_owners(state: &AppState, team: &str) -> BTreeMap<String, String> {
    let Ok(out) = state
        .dynamo
        .query()
        .table_name(&state.config.settings_table_name)
        .key_condition_expression("pk = :p AND begins_with(sk, :s)")
        .expression_attribute_values(":p", AttributeValue::S(team.into()))
        .expression_attribute_values(":s", AttributeValue::S(common::foryou::GIVE_PREFIX.into()))
        .send()
        .await
    else {
        return BTreeMap::new();
    };
    out.items()
        .iter()
        .filter_map(|i| i.get("doc").and_then(|d| d.as_s().ok()))
        .filter_map(|d| serde_json::from_str::<common::foryou::Given>(d).ok())
        .map(|g| (g.ticket.clone(), g.owner.clone()))
        .collect()
}

// ── What the brain reads beyond the engine's board ─────────────────────────

/// What a run waits for, or why it failed, in words (the run's own records).
fn run_note(r: &super::foryou::Item) -> RunNote {
    let failure = r
        .get(common::run_ending::FIELD_ENDING)
        .and_then(|v| v.as_m().ok())
        .and_then(|m| m.get("reason"))
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default();
    RunNote {
        waiting_action: common::run_wait::WaitingOn::of_item(r)
            .map(|w| w.action)
            .unwrap_or_default(),
        failure,
    }
}

/// The ticket details the fit checklist reads, for each ticket on the board:
/// what For you reads for the same ticket (its repositories from a label, the
/// ticket's own words or earlier runs, and whether the repository has tests).
async fn ticket_infos(
    state: &Arc<AppState>,
    team: &str,
    g: &Gathered,
) -> BTreeMap<String, TicketInfo> {
    let repos = super::brain::load_repos(state, team).await;
    let team_repos: Vec<String> = repos.iter().map(|r| r.name.clone()).collect();
    let tickets: Vec<super::foryou::SprintTicket> =
        g.issues.iter().map(super::foryou::sprint_ticket).collect();
    let hints: Vec<(Vec<String>, &'static str)> = tickets
        .iter()
        .map(|t| super::foryou::repo_hints(t, &team_repos, &g.runs))
        .collect();
    let mut single: Vec<String> = hints
        .iter()
        .filter(|(r, _)| r.len() == 1)
        .map(|(r, _)| r[0].clone())
        .collect();
    single.sort();
    single.dedup();
    let tests = super::foryou_tests::for_repos(state, team, &single).await;
    tickets
        .iter()
        .zip(hints)
        .filter(|(t, _)| !t.key.is_empty())
        .map(|(t, (repos, source))| {
            let (has, why) = if repos.len() == 1 {
                common::foryou::tests_signal(
                    &repos[0],
                    tests.get(&repos[0]),
                    &common::foryou::named_files(&t.description),
                )
            } else {
                (None, String::new())
            };
            (
                t.key.clone(),
                TicketInfo {
                    description: t.description.clone(),
                    issue_type: t.issue_type.clone(),
                    priority: t.priority.clone(),
                    labels: t.labels.clone(),
                    components: t.components.clone(),
                    points: t.points,
                    repos,
                    repo_source: source.to_string(),
                    tests: has,
                    tests_why: why,
                },
            )
        })
        .collect()
}

/// The person looking: their GitHub login, and their Jira account only when a
/// signed code proved the link (a match or a pick is not proof).
async fn viewer_of(state: &AppState, claims: &Claims) -> Viewer {
    Viewer {
        login: claims.github_login.clone().unwrap_or_default(),
        jira_account: crate::identity::proven_jira(state, &claims.team_id, &user_of(claims)).await,
    }
}

/// How far back the team's closed pull requests are read (seconds).
const HISTORY_SECS: i64 = 90 * 86_400;

/// Everything the brain reads for one gathered board, from the team's own
/// records only: the stored change facts of the team's partition, its closed
/// pull requests, and its Jira tickets.
pub async fn team_read(state: &Arc<AppState>, claims: &Claims, g: &Gathered) -> TeamRead {
    let team = claims.team_id.as_str();
    let t = now();
    let table = &state.config.settings_table_name;
    let (viewer, tickets, history, rows, app_map) = tokio::join!(
        viewer_of(state, claims),
        ticket_infos(state, team, g),
        async {
            common::pr_history::all_since(&state.dynamo, table, team, t - HISTORY_SECS)
                .await
                .unwrap_or_else(|e| {
                    warn!(team, error = %e, "Navigator: pull request history not read");
                    Vec::new()
                })
        },
        async {
            common::course_facts::DynamoFacts {
                client: &state.dynamo,
                table,
            }
            .all_rows(team)
            .await
            .unwrap_or_else(|e| {
                warn!(team, error = %e, "Navigator: change facts not read");
                Vec::new()
            })
        },
        // Kept per team: the bucket is read once in a while, never per request.
        super::course_map_kept::of(state, team),
    );
    let run_notes: BTreeMap<String, RunNote> = g
        .runs
        .iter()
        .map(|r| (st(r, "run_id").to_string(), run_note(r)))
        .collect();
    let mut input = g.input.clone();
    input.merged_from = t - HISTORY_SECS;
    // A plan counts as read when its facts are stored (current schema).
    let stored = course_wire::team_rows(team, &rows);
    input.plans_read = stored
        .iter()
        .filter(|f| {
            f.source == common::course_facts::Source::Plan
                && f.schema == common::course_facts::SCHEMA
        })
        .map(|f| (f.item.to_ascii_uppercase(), 0))
        .collect();
    TeamRead {
        input,
        viewer,
        tickets,
        run_notes,
        records: g.records.clone(),
        history,
        fact_rows: rows,
        app_map,
    }
}

/// Asks the worker to read the plans and pull requests whose facts are
/// missing or out of date. Each item is asked for at most once in ten
/// minutes (a conditional write), and a failure never fails the answer.
async fn queue_fact_reads(state: &Arc<AppState>, team: &str, read: &TeamRead, installation: u64) {
    let repo_of: BTreeMap<String, String> = read
        .tickets
        .iter()
        .filter_map(|(k, t)| t.repos.first().map(|r| (k.clone(), r.clone())))
        .collect();
    let items = course_wire::queue_items(read, &repo_of);
    if items.is_empty() {
        return;
    }
    let t = now();
    // One conditional write per item, all made together.
    let puts = futures::future::join_all(items.into_iter().map(|item| async move {
        let marker = format!("COURSEQ#{}#{}#{}", item.key, item.pr_head_sha, item.plan);
        let put = state
            .dynamo
            .put_item()
            .table_name(&state.config.settings_table_name)
            .item("pk", AttributeValue::S(team.to_string()))
            .item("sk", AttributeValue::S(marker))
            .item("at", AttributeValue::N(t.to_string()))
            .item("ttl", AttributeValue::N((t + 3_600).to_string()))
            .condition_expression("attribute_not_exists(pk) OR #at < :cutoff")
            .expression_attribute_names("#at", "at")
            .expression_attribute_values(":cutoff", AttributeValue::N((t - 600).to_string()))
            .send()
            .await;
        put.is_ok().then_some(item)
    }))
    .await;
    let asked: Vec<_> = puts.into_iter().flatten().collect();
    for msg in course_wire::messages(team, installation, asked) {
        let n = msg.items.len();
        let wm = crate::models::WorkerMessage::CourseFacts(msg);
        match super::github_webhook::send_to_queue(state, &state.config.ticket_queue_url, &wm).await
        {
            Ok(_) => tracing::info!(team, items = n, "Navigator: change facts asked for"),
            Err(e) => warn!(team, error = ?e, "Navigator: change facts not asked for"),
        }
    }
}

/// Where each ticket's run runs, in the viewer's own terms (`RunPlace`), and
/// a machine's own name only to its person and admins.
async fn say_places(
    state: &AppState,
    claims: &Claims,
    read: &course_wire::TeamRead,
    v: &mut Value,
) {
    let placed: BTreeMap<&str, &common::local_runs::place::Placed> = read
        .input
        .runs
        .iter()
        .filter_map(|r| Some((r.fact.id.as_str(), r.fact.placed.as_ref()?)))
        .collect();
    let who = super::run_places::Who::of(claims);
    let devices = who.devices_for(state, placed.values().copied()).await;
    for it in v["items"].as_array_mut().into_iter().flatten() {
        let place = it["run"]["id"]
            .as_str()
            .and_then(|id| placed.get(id))
            .map(|p| who.sees(p, &devices));
        if let Some(on) = it["runs_on"].as_object_mut() {
            match place.as_ref().filter(|p| !p.machine_name.is_empty()) {
                Some(p) => on.insert("machine_name".into(), json!(p.machine_name)),
                None => on.remove("machine_name"),
            };
        }
        it["place"] = json!(place);
    }
}

/// Reads the board and the brain's inputs and answers: the one call every
/// surface goes through.
async fn read_answer(
    state: &Arc<AppState>,
    claims: &Claims,
    p: &Params,
    ask_for_facts: bool,
) -> Result<Answer, Refusal> {
    let g = on_heap(|| gather(state, claims, p)).await?;
    if g.state != "ok" {
        return Err(unread(g.state, &g.detail));
    }
    let lap = std::time::Instant::now();
    let mut read = on_heap(|| team_read(state, claims, &g)).await;
    tracing::info!(
        team = claims.team_id.as_str(),
        team_read_ms = lap.elapsed().as_millis() as u64,
        tickets = read.input.raw.len(),
        "Navigator: brain inputs read"
    );
    // Mine: the viewer's tickets and what waits on them. The forecast, the
    // stuck work, the unplanned list and the counts are then the viewer's.
    let given_by: BTreeSet<String> = g
        .input
        .given
        .iter()
        .filter(|(_, owner)| **owner == user_of(claims))
        .map(|(k, _)| k.clone())
        .collect();
    let mine = course_wire::mine_keys(&read, g.matched_account.as_deref(), &given_by);
    let tickets = course_wire::ticket_accounts(&read);
    let everyone = read.input.raw.len();
    // Where a person has too little history of their own, their view gets
    // their part of the team's, by how much of the open work is theirs.
    read.input.sprint_open = course_wire::open_tickets(&read);
    read.input.merged = common::course_pace::merged_of(&read.history);
    let mine_n = mine.keys.len();
    if ask_for_facts {
        // The facts of the whole sprint are read, whichever view is shown.
        queue_fact_reads(state, &claims.team_id, &read, g.installation).await;
    }
    if wants_mine(p) {
        course_wire::narrow_to(&mut read, &mine.keys);
        read.input.person = Some(course_wire::person_of(
            &read.viewer,
            g.matched_account.as_deref(),
            given_by,
        ));
    }
    let mut answer = course_wire::answer(&read, now());
    say_places(state, claims, &read, &mut answer.value).await;
    answer.value["view"] = json!(if wants_mine(p) { "mine" } else { "everyone" });
    answer.value["counts"] = json!({"mine": mine_n, "everyone": everyone});
    // What Mine rests on: the page says it when it is thin.
    answer.value["mine_basis"] = json!(mine.basis.as_str());
    // Nobody linked: the ranked guesses from every signal (email against the
    // Jira names, the sign-in and GitHub names, the tickets the person's pull
    // requests name, and who is not linked yet), the best one offered as
    // "Are you ...?" and the best five listed in the picker. Never picked for
    // them.
    let mut suggested = Value::Null;
    let mut candidates: Vec<Value> = Vec::new();
    if mine.basis == course_wire::MineBasis::None {
        let ranked =
            super::foryou_link::ranked_for(state, claims, &tickets, super::foryou_link::SEARCH_TOP)
                .await;
        candidates = ranked
            .candidates
            .iter()
            .map(|c| {
                json!({
                    "account_id": c.account_id, "name": c.name, "score": c.score,
                    "reason": common::foryou::sentence(&c.reason),
                    "confident": c.score >= common::foryou::CONFIDENT,
                })
            })
            .collect();
        suggested = match common::foryou::confident(&ranked.candidates) {
            Some(c) => json!({
                "account_id": c.account_id, "name": c.name,
                "reason": common::foryou::sentence(&c.reason),
            }),
            None => match &mine.suggested {
                Some(x) => {
                    json!({"account_id": x.account_id, "name": x.name, "reason": "Most of the tickets your pull requests point at are assigned to this account."})
                }
                None => Value::Null,
            },
        };
    }
    answer.value["mine_suggested"] = suggested;
    answer.value["mine_candidates"] = json!(candidates);
    // Who the viewer is linked as, so the page can say it when Mine is empty.
    answer.value["mine_linked_as"] = match (&g.matched_account, mine.basis) {
        (Some(a), course_wire::MineBasis::Linked) => {
            let seen = super::foryou_link::seen_jira_users(state, &claims.team_id).await;
            let name = seen
                .iter()
                .find(|u| &u.account_id == a)
                .map(|u| u.name.clone())
                .unwrap_or_default();
            json!({"account_id": a, "name": name})
        }
        _ => Value::Null,
    };
    answer.value["age_seconds"] = json!(g.board_age);
    if g.reading {
        answer.value["updating"] = json!(true);
    }
    answer.value["sprints"] = json!(g
        .scope
        .options
        .iter()
        .map(|o| json!({
            "id": o.id, "name": o.name, "tickets": o.tickets,
            "chosen": g.scope.chosen.as_deref() == Some(o.id.as_str()),
            "team": g.scope.team.as_deref() == Some(o.id.as_str()),
        }))
        .collect::<Vec<_>>());
    Ok(answer)
}

/// Navigator's stuck work, for For you: the team's stuck items with who they
/// concern. Empty when the board can't be read (For you says nothing then;
/// Navigator itself says why).
pub async fn stuck_for_foryou(
    state: &Arc<AppState>,
    claims: &Claims,
    fresh: bool,
) -> Vec<common::course_stuck::StuckDetail> {
    // For you loads often and every load would read the board, 90 days of
    // history and the stored facts: the answer is kept for a short
    // while per person (the answer is built for who is asking: their role and
    // their Jira link decide what they may act on).
    let who = format!("{}|{}", claims.team_id, super::foryou_link::user_of(claims));
    // A fresh ask (the page's `?fresh=1`) skips this short memory and reads
    // Jira again, so what it shows is as new as it says.
    if let Some(kept) = stuck_kept(&who, now()).filter(|_| !fresh) {
        return kept;
    }
    let p = Params {
        refresh: fresh.then_some(true),
        ..Params::default()
    };
    match on_heap(|| read_answer(state, claims, &p, false)).await {
        Ok(a) => {
            keep_stuck(&who, a.stuck.clone(), now());
            a.stuck
        }
        Err(_) => Vec::new(),
    }
}

/// How long a team's stuck work is kept for For you (seconds).
const STUCK_KEPT_SECS: i64 = 120;

type StuckKept = std::collections::HashMap<String, (i64, Vec<common::course_stuck::StuckDetail>)>;

fn stuck_cache() -> &'static std::sync::Mutex<StuckKept> {
    static C: std::sync::OnceLock<std::sync::Mutex<StuckKept>> = std::sync::OnceLock::new();
    C.get_or_init(Default::default)
}

fn stuck_kept(team: &str, at: i64) -> Option<Vec<common::course_stuck::StuckDetail>> {
    let c = stuck_cache().lock().ok()?;
    let (when, rows) = c.get(team)?;
    (at - when < STUCK_KEPT_SECS).then(|| rows.clone())
}

fn keep_stuck(team: &str, rows: Vec<common::course_stuck::StuckDetail>, at: i64) {
    if let Ok(mut c) = stuck_cache().lock() {
        c.retain(|_, (when, _)| at - *when < STUCK_KEPT_SECS);
        c.insert(team.to_string(), (at, rows));
    }
}

// ── The answers ─────────────────────────────────────────────────────────────

fn answer_key(claims: &Claims, p: &Params) -> String {
    format!(
        "{}|answer|{}|{}|{}|{}",
        claims.team_id,
        claims.sub,
        p.board.as_deref().unwrap_or(""),
        p.sprint.as_deref().unwrap_or(""),
        if wants_mine(p) { "mine" } else { "everyone" }
    )
}

async fn build_answer(
    state: &Arc<AppState>,
    claims: &Claims,
    p: &Params,
) -> Result<Value, Refusal> {
    let mut v = on_heap(|| read_answer(state, claims, p, true)).await?.value;
    v["state"] = json!("ok");
    v["detail"] = json!("");
    Ok(v)
}

/// The whole answer for one board.
///
/// A kept answer (this instance's memory, then the table every instance
/// reads) is served at once with its age. One that is old, touched by a
/// webhook or asked to be read again (`refresh`) is made again behind the
/// request, from the kept team sprint, and the answer says it is `updating`:
/// the page looks again in a moment. Only a person with no kept answer at all
/// waits for one to be made, and that build leans on the kept sprint too (no
/// Jira call).
pub async fn overview_value(
    state: &Arc<AppState>,
    claims: &Claims,
    p: &Params,
) -> Result<Value, Refusal> {
    let key = answer_key(claims, p);
    let t = now();
    let team = claims.team_id.as_str();
    let name = nav_name(&user_of(claims), &key);
    // This instance's memory first, then the table every instance reads.
    let mut hit = match kept_get(&key) {
        Some(Kept::Answer(at, v)) => Some((at, v, false)),
        _ => None,
    };
    // A local read that is not fresh may be older than the table's: the newer
    // of the two stands. A person's own change drops theirs from the table
    // (`foryou::forget`), so a read that finds none there builds it.
    if hit
        .as_ref()
        .is_none_or(|(at, _, _)| t - at >= ANSWER_FRESH_SECS)
    {
        let shared = super::foryou_cache::get(state, team, super::foryou_cache::KIND_NAV, &name)
            .await
            .filter(|k| k.usable(t))
            .map(|k| (k.at, k.doc, k.dirty));
        hit = match (hit, shared) {
            (Some(l), Some(r)) => Some(if r.0 > l.0 { r } else { l }),
            (None, Some(r)) => Some(r),
            // Dropped from the table: this instance's copy is old news.
            (Some(_), None) => None,
            (None, None) => None,
        };
    }
    if let Some((at, v, dirty)) = hit {
        let age = (t - at).max(0);
        let asked = p.refresh == Some(true);
        if age < ANSWER_FRESH_SECS && !dirty && !asked {
            return Ok(with_age(v, age));
        }
        if age < ANSWER_STALE_SECS {
            // A read a webhook touched, or one the person asked to renew, is
            // shown with its age and made again behind the request.
            if kept_claim(&key) {
                let (state, claims, p, key, name) = (
                    state.clone(),
                    claims.clone(),
                    p.clone(),
                    key.clone(),
                    name.clone(),
                );
                // Renewed behind the answer, inside the request (`behind`);
                // the claim goes back however it ends, finished or dropped.
                struct Release(String);
                impl Drop for Release {
                    fn drop(&mut self) {
                        kept_release(&self.0);
                    }
                }
                crate::behind::start(async move {
                    let _release = Release(key.clone());
                    if let Ok(fresh) = on_heap(|| build_answer(&state, &claims, &p)).await {
                        keep_answer(&state, &claims.team_id, key, name, &fresh).await;
                    }
                });
            }
            let mut v = with_age(v, age);
            v["updating"] = json!(true);
            return Ok(v);
        }
    }
    let v = on_heap(|| build_answer(state, claims, p)).await?;
    // Kept before it is answered: the process is frozen once the answer is
    // out, so a write left behind it is lost, and the next visit would wait
    // for the whole build again.
    keep_answer(state, team, key, name, &v).await;
    Ok(with_age(v, 0))
}

/// Keeps a finished answer here and in the table, so another instance serves it.
async fn keep_answer(state: &AppState, team: &str, key: String, name: String, v: &Value) {
    kept_put(key, Kept::Answer(now(), v.clone()));
    super::foryou_cache::put(state, team, super::foryou_cache::KIND_NAV, &name, v).await;
}

/// Drops one person's finished answers kept on this instance (the table's
/// are dropped by `foryou::forget_user`).
pub fn forget_person(team: &str, user: &str) {
    let user = user.strip_prefix("USER#").unwrap_or(user);
    let head = format!("{team}|answer|");
    if let Ok(mut c) = kept().lock() {
        c.retain(|k, v| {
            if matches!(v, Kept::Busy) {
                return true;
            }
            let who = k
                .strip_prefix(&head)
                .and_then(|r| r.split('|').next())
                .map(|w| w.strip_prefix("USER#").unwrap_or(w));
            who != Some(user)
        });
    }
}

/// The name a kept answer has in the table: the person, then a short hash of
/// its key (so what one person does drops theirs and no one else's).
fn nav_name(user: &str, key: &str) -> String {
    use sha2::{Digest, Sha256};
    let h = Sha256::digest(key.as_bytes());
    let short: String = h.iter().take(12).map(|b| format!("{b:02x}")).collect();
    format!("{user}#{short}")
}

/// Drops what is kept for a team, here and in the table, after a change.
pub(super) async fn forget_all(state: &AppState, team: &str) {
    forget_answers(team);
    super::foryou_cache::touch(state, team, &[super::foryou_cache::KIND_NAV], None, true).await;
}

/// The answer with how old the whole answer is (the Jira read's own age is
/// added to it).
fn with_age(mut v: Value, age: i64) -> Value {
    let jira = v["age_seconds"].as_i64().unwrap_or(0);
    v["age_seconds"] = json!(jira + age);
    v
}

#[derive(Deserialize)]
pub struct ItemQuery {
    pub key: String,
    pub board: Option<String>,
    pub sprint: Option<String>,
}

pub async fn item_value(
    state: &Arc<AppState>,
    claims: &Claims,
    q: &ItemQuery,
) -> Result<Value, Refusal> {
    let key = order_rules::valid_key(&q.key).ok_or_else(|| {
        refuse(
            StatusCode::BAD_REQUEST,
            "That isn't a ticket key like ACME-12.",
        )
    })?;
    let v = overview_value(
        state,
        claims,
        &Params {
            board: q.board.clone(),
            sprint: q.sprint.clone(),
            ..Params::default()
        },
    )
    .await?;
    if v["state"] != "ok" {
        return Ok(v);
    }
    course_view::item_of(&v, &key)
        .ok_or_else(|| refuse(StatusCode::NOT_FOUND, "That ticket isn't on this board."))
}

pub async fn boards_value(state: &Arc<AppState>, claims: &Claims) -> Result<Value, Refusal> {
    let team = claims.team_id.as_str();
    let projects = team_projects(state, team).await;
    let jira = super::chat_work_tickets::load(state, team).await;
    let Some(app) = jira.app.as_ref() else {
        return Err(unread("not_connected", jira.off_words()));
    };
    let keys: Vec<String> = projects.iter().map(|(k, _)| k.clone()).collect();
    if keys.is_empty() {
        return Err(unread(
            "not_connected",
            "No Jira project is enabled for CoderHelm yet.",
        ));
    }
    let v = match ask(
        app,
        json!({"forge_secret": app.secret, "team_sprint": {"projects": keys, "boards": true}}),
    )
    .await
    {
        Ok(v) => v,
        Err(Read::Failed(e)) => return Err(unread("failed", &e)),
        Err(_) => return Err(unread("failed", "Jira couldn't be read.")),
    };
    if !v["team_sprint"]["boards"].is_array() {
        return Err(unread("app_old", APP_OLD));
    }
    Ok(json!({"boards": v["team_sprint"]["boards"]}))
}

// ── Rules ───────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Deserialize)]
pub struct RuleBody {
    pub subject_key: String,
    pub kind: RuleKind,
    #[serde(default)]
    pub object_key: Option<String>,
    #[serde(default)]
    pub condition: Option<Condition>,
    #[serde(default)]
    pub fallback_merged: bool,
}

pub(super) fn rule_refusal(e: RuleError) -> Refusal {
    let code = match &e {
        RuleError::NotFound => StatusCode::NOT_FOUND,
        RuleError::Conflict => StatusCode::CONFLICT,
        RuleError::Store(_) => StatusCode::INTERNAL_SERVER_ERROR,
        _ => StatusCode::BAD_REQUEST,
    };
    refuse(code, &e.message())
}

async fn sprint_keys(state: &AppState, team: &str) -> Vec<String> {
    facts(state)
        .sprint(team)
        .await
        .ok()
        .flatten()
        .and_then(|s| s.fresh_keys(now()).map(<[String]>::to_vec))
        .unwrap_or_default()
}

/// The Jira app, when the team has one.
async fn jira_app(state: &AppState, team: &str) -> Option<super::chat_work_tickets::JiraApp> {
    super::chat_work_tickets::load(state, team).await.app
}

/// Writes (or takes away) the Jira "blocks" link of a start-after rule, as the
/// person: it needs their proven Jira link. Returns what the rule's `jira`
/// field and the person's message say.
pub(super) async fn jira_link(
    state: &AppState,
    claims: &Claims,
    rule: &Rule,
    write: bool,
) -> (String, String) {
    let (Some(blocker), true) = (
        rule.object_key.as_deref(),
        rule.kind == RuleKind::StartAfter,
    ) else {
        return (String::new(), String::new());
    };
    let team = claims.team_id.as_str();
    if crate::identity::proven_jira(state, team, &user_of(claims))
        .await
        .is_none()
    {
        return (
            "not_written: link your Jira account to CoderHelm first".into(),
            "Not written to Jira: link your Jira account to CoderHelm first (Connect Jira on the For you page).".into(),
        );
    }
    let Some(app) = jira_app(state, team).await else {
        return (
            "not_written: Jira isn't connected".into(),
            "Not written to Jira: Jira isn't connected.".into(),
        );
    };
    let key = if write { "link" } else { "unlink" };
    let body =
        json!({"forge_secret": app.secret, key: {"blocker": blocker, "blocked": rule.subject_key}});
    match ask(&app, body).await {
        Ok(v) if v[key]["ok"] == true => {
            if write {
                (
                    "written".into(),
                    "Written to Jira as a \"blocks\" link.".into(),
                )
            } else {
                (String::new(), "The Jira link was removed too.".into())
            }
        }
        Ok(v) if v[key].is_object() => {
            let why = v[key]["why"].as_str().unwrap_or("Jira refused").to_string();
            let denied = why.contains("403") || why.contains("401");
            let msg = if denied {
                "Not written to Jira (no permission).".to_string()
            } else {
                format!("Not written to Jira: {why}.")
            };
            (format!("not_written: {why}"), msg)
        }
        // An app from before the link write.
        Ok(_) => (
            "not_written: the Jira app is older".into(),
            "Not written to Jira: update the CoderHelm Jira app first.".into(),
        ),
        Err(Read::Failed(e)) => (
            format!("not_written: {e}"),
            format!("Not written to Jira: {e}."),
        ),
        Err(_) => (
            "not_written: Jira couldn't be reached".into(),
            "Not written to Jira.".into(),
        ),
    }
}

/// The Jira write as the page reads it: written or not, and why not.
fn jira_obj(sync: &str) -> Value {
    match sync {
        "" => Value::Null,
        "written" => json!({"written": true}),
        other => json!({
            "written": false,
            "note": other.strip_prefix("not_written: ").unwrap_or(other),
        }),
    }
}

/// Adds a rule as the session's person: validated, refused when it closes a
/// loop, written to Jira when the person has proven their link.
pub async fn add_rule_value(
    state: &Arc<AppState>,
    claims: &Claims,
    body: &RuleBody,
) -> Result<Value, Refusal> {
    claims
        .require_role(1)
        .map_err(|c| refuse(c, "Your role can't change the order of work."))?;
    forget_all(state, &claims.team_id).await;
    let draft = Draft {
        subject_key: body.subject_key.clone(),
        kind: Some(body.kind),
        object_key: body.object_key.clone(),
        condition: body.condition,
        evidence: Vec::new(),
        fallback_merged: body.fallback_merged,
    };
    let rule = order_rules::draft_to_rule(&draft, Source::Person, true, &user_of(claims), now())
        .map_err(rule_refusal)?;
    finish_rule(state, claims, rule, false).await
}

async fn finish_rule(
    state: &Arc<AppState>,
    claims: &Claims,
    rule: Rule,
    accepted: bool,
) -> Result<Value, Refusal> {
    let team = claims.team_id.as_str();
    let sprint = sprint_keys(state, team).await;
    let store = rules_store(state);
    let added = if accepted {
        order_rules::accept(&store, team, rule, &user_of(claims), &sprint).await
    } else {
        order_rules::add(&store, team, rule, &sprint).await
    }
    .map_err(rule_refusal)?;
    let (jira, said) = if added.jira_sync.is_empty() {
        jira_link(state, claims, &added, true).await
    } else {
        (added.jira_sync.clone(), String::new())
    };
    let mut added = added;
    if !jira.is_empty() && jira != added.jira_sync {
        let _ = order_rules::set_jira_sync(&store, team, &added.id, &jira).await;
        added.jira_sync = jira;
    }
    let mut message = format!("Added: {}.", added.text());
    if order_rules::holds_start(&added) {
        use super::give_start::Where;
        match super::give_start::run_of(state, team, &added.subject_key).await {
            // Said as it is: the order decides when a run starts, and this
            // one has.
            Ok(Where::Started { .. }) => message.push_str(&format!(
                " CoderHelm has already started {}, so this won't pause it.",
                added.subject_key
            )),
            // A run already waiting reads the new rule at once.
            Ok(Where::Held { .. }) => {
                super::give_start::check_waiting(state, team).await;
            }
            _ => {}
        }
    }
    if !said.is_empty() {
        message.push(' ');
        message.push_str(&said);
    }
    let rule_json = json!({
        "id": added.id, "subject_key": added.subject_key, "kind": added.kind,
        "object_key": added.object_key, "condition": added.condition,
        "source": added.source.as_str(), "binding": added.binding,
        "evidence": added.evidence,
        "created_by": added.created_by,
        "created_at": common::pr_view::rfc3339(added.created_at),
        "text": added.text(), "jira": jira_obj(&added.jira_sync),
    });
    // The rule's own fields, and the same rule under `rule` (an accepted
    // suggestion answers `{rule, message}`, for Undo).
    let mut out = rule_json.clone();
    out["rule"] = rule_json;
    out["message"] = json!(message);
    Ok(out)
}

/// Whether the ticket's run is held by the order rules now.
async fn waits_to_start(state: &AppState, team: &str, key: &str) -> bool {
    matches!(
        super::give_start::run_of(state, team, key).await,
        Ok(super::give_start::Where::Held { .. })
    )
}

pub async fn remove_rule_value(
    state: &Arc<AppState>,
    claims: &Claims,
    id: &str,
) -> Result<Value, Refusal> {
    claims
        .require_role(1)
        .map_err(|c| refuse(c, "Your role can't change the order of work."))?;
    forget_all(state, &claims.team_id).await;
    let team = claims.team_id.as_str();
    let store = rules_store(state);
    let snap = store
        .read(team)
        .await
        .map_err(|e| rule_refusal(RuleError::Store(e)))?;
    let Some(rule) = snap.rules.iter().find(|r| r.id == id).cloned() else {
        return Err(rule_refusal(RuleError::NotFound));
    };
    match rule.source {
        Source::Plan => {
            return Err(refuse(
                StatusCode::CONFLICT,
                "This order comes from a plan's task. Change the plan to change it.",
            ))
        }
        Source::ChangeWait => {
            return Err(refuse(
                StatusCode::CONFLICT,
                "A run is waiting on this change by itself. It goes on when the change merges.",
            ))
        }
        _ => {}
    }
    let mut said = String::new();
    if rule.jira_sync == "written" || rule.source == Source::JiraLink {
        let (_, msg) = jira_link(state, claims, &rule, false).await;
        said = msg;
        if !said.contains("removed") {
            // The link stays in Jira. A rule read from it is not read again.
            if rule.source == Source::JiraLink {
                ignore_link(state, team, &rule).await;
            }
            if !said.is_empty() {
                said.push_str(" The Jira link stays: remove it in Jira.");
            }
        }
    }
    let gone = order_rules::remove(&store, team, id)
        .await
        .map_err(rule_refusal)?;
    // The link was taken away, but a sprint read kept from before still shows
    // it: it isn't read back as a rule meanwhile.
    if said.contains("removed") {
        ignore_link(state, team, &gone).await;
    }
    // A run this rule held goes on now, not at the next merge.
    if order_rules::holds_start(&gone) && waits_to_start(state, team, &gone.subject_key).await {
        super::give_start::check_waiting(state, team).await;
    }
    let mut message = format!("Removed: {}.", gone.text());
    if !said.is_empty() {
        message.push(' ');
        message.push_str(&said);
    }
    Ok(json!({"removed": gone.id, "message": message}))
}

/// Asks `reviewer` for a review of a pull request through GitHub's own
/// request, as the team's GitHub connection. Refuses when the role cannot
/// change work, the repository is not a repository, the team has no GitHub
/// connection, or GitHub does not take the request.
async fn ask_reviewer(
    state: &Arc<AppState>,
    claims: &Claims,
    repo: &str,
    number: u64,
    reviewer: &str,
) -> Result<Value, Refusal> {
    claims
        .require_role(1)
        .map_err(|c| refuse(c, "Your role can't ask for reviews."))?;
    super::reviewer::validate_repo(repo).map_err(|c| refuse(c, "No such pull request."))?;
    let login = reviewer.trim().trim_start_matches('@');
    if login.is_empty() || !login.chars().all(|c| c.is_ascii_alphanumeric() || c == '-') {
        return Err(refuse(
            StatusCode::BAD_REQUEST,
            "That reviewer isn't a GitHub login.",
        ));
    }
    let Some(token) = super::brain::github_token(state, &claims.team_id).await else {
        return Err(refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            "CoderHelm can't reach GitHub for this team right now.",
        ));
    };
    let sent = state
        .http
        .post(format!(
            "https://api.github.com/repos/{repo}/pulls/{number}/requested_reviewers"
        ))
        .bearer_auth(&token)
        .header("Accept", "application/vnd.github+json")
        .header("User-Agent", "coderhelm")
        .json(&json!({"reviewers": [login]}))
        .send()
        .await;
    match sent {
        Ok(r) if r.status().is_success() => Ok(json!({"requested": login})),
        Ok(r) => Err(refuse(
            StatusCode::BAD_GATEWAY,
            &format!(
                "GitHub didn't take the request for {login} ({}).",
                r.status().as_u16()
            ),
        )),
        Err(_) => Err(refuse(
            StatusCode::BAD_GATEWAY,
            "GitHub couldn't be reached.",
        )),
    }
}

// ── Suggestions ─────────────────────────────────────────────────────────────

async fn suggestion_by_id(
    state: &Arc<AppState>,
    claims: &Claims,
    id: &str,
) -> Result<(Suggestion, Answer), Refusal> {
    let p = Params::default();
    let a = on_heap(|| read_answer(state, claims, &p, false)).await?;
    let s = a
        .suggestions
        .iter()
        .find(|s| s.id == id)
        .cloned()
        .ok_or_else(|| {
            refuse(
                StatusCode::NOT_FOUND,
                "That suggestion isn't there any more: the facts it rested on changed.",
            )
        })?;
    Ok((s, a))
}

/// Gives a ticket to CoderHelm (with a plan first, or not), as the person.
async fn give_ticket(
    state: &Arc<AppState>,
    claims: &Claims,
    key: &str,
    plan_first: bool,
) -> Result<Value, Refusal> {
    let body = serde_json::from_value(json!({"key": key, "plan_first": plan_first}))
        .map_err(|_| refuse(StatusCode::BAD_REQUEST, "No ticket to give."))?;
    let (code, Json(v)) =
        super::foryou_give::give(State(state.clone()), Extension(claims.clone()), Json(body))
            .await?;
    Ok(json!({"status": code.as_u16(), "result": v}))
}

/// Does what the suggestion says, as the person. The action comes from the
/// suggestion CoderHelm computes now, never from the request, and a ticket's
/// action needs the person to own the ticket by a proven Jira link (the same
/// rule For you's Give follows): it is read again from the facts here.
pub async fn accept_value(
    state: &Arc<AppState>,
    claims: &Claims,
    id: &str,
) -> Result<Value, Refusal> {
    claims
        .require_role(1)
        .map_err(|c| refuse(c, "Your role can't act on suggestions."))?;
    forget_all(state, &claims.team_id).await;
    let (s, answer) = suggestion_by_id(state, claims, id).await?;
    let accept = match course_wire::accept_of(&answer, &s) {
        Ok(a) => a,
        // A kind this build doesn't act on says where to do it, never half does it.
        Err(why) if why.starts_with("unknown action") => {
            return Ok(json!({
                "done": false,
                "action": s.action.kind,
                "open": s.action.payload["href"].clone(),
                "message": format!("{}: open the ticket to do it; Navigator doesn't change tickets in Jira.", s.action.label),
            }))
        }
        Err(why) => return Err(refuse(StatusCode::FORBIDDEN, &why)),
    };
    match accept {
        Accept::AddRule { rule, .. } => {
            let draft = Draft {
                subject_key: rule.subject.clone(),
                kind: Some(rule.kind),
                object_key: rule.object.clone(),
                condition: rule.condition,
                evidence: s.evidence.clone(),
                fallback_merged: false,
            };
            let rule = order_rules::draft_to_rule(
                &draft,
                Source::CoderhelmSuggested,
                false,
                "coderhelm",
                now(),
            )
            .map_err(rule_refusal)?;
            finish_rule(state, claims, rule, true).await
        }
        Accept::Give { ticket } => {
            let v = give_ticket(state, claims, &ticket, false).await?;
            // The give's own words: it may wait on the order.
            let said = v["result"]["message"]
                .as_str()
                .map_or_else(|| format!("Given {ticket} to CoderHelm."), str::to_string);
            Ok(json!({"done": true, "result": v, "message": said}))
        }
        Accept::DraftPlan { tickets } => {
            // A "Draft a plan first" run: CoderHelm writes the plan and its
            // questions and waits for a person's OK before coding.
            let mut done = Vec::new();
            for t in &tickets {
                give_ticket(state, claims, t, true).await?;
                done.push(t.clone());
            }
            Ok(
                json!({"done": true, "tickets": done, "message": format!("CoderHelm is drafting the plan for {}.", done.join(", "))}),
            )
        }
        Accept::AskReview {
            repo,
            number,
            reviewer,
            ..
        } => {
            // GitHub asks the named person (not whoever the pull request
            // waits on), and the answer says what GitHub did.
            let asked = ask_reviewer(state, claims, &repo, number, &reviewer).await?;
            Ok(
                json!({"done": true, "result": asked, "message": format!("{reviewer} was asked to review {repo}#{number}.")}),
            )
        }
        Accept::Start { tickets } => {
            let (mut done, mut had) = (Vec::new(), Vec::new());
            for ticket in &tickets {
                let body = super::run_start::StartRunBody {
                    ticket: ticket.clone(),
                    ..Default::default()
                };
                let key = format!("navigator:{}", ulid::Ulid::new());
                let r = super::run_start::start(state, claims, &body, &key)
                    .await
                    .map_err(|(c, Json(v))| {
                        refuse(c, v["error"].as_str().unwrap_or("The run didn't start."))
                    })?;
                if r.created {
                    done.push(ticket.clone());
                } else {
                    had.push(r.message);
                }
            }
            let mut said = had;
            if !done.is_empty() {
                said.insert(0, format!("Started {}.", done.join(", ")));
            }
            Ok(json!({"done": true, "tickets": done, "message": said.join(" ")}))
        }
        Accept::Retry { run_id, ticket } => {
            match super::api::retry_run(
                State(state.clone()),
                Extension(claims.clone()),
                axum::extract::Path(run_id.clone()),
                axum::extract::Query(super::api::RetryWhere::default()),
            )
            .await
            {
                Ok(Json(r)) => Ok(
                    json!({"done": true, "result": r, "message": format!("The run for {ticket} was asked to try again.")}),
                ),
                Err(no) => {
                    let why = no.why.as_deref();
                    Err(refuse(
                        no.status,
                        why.unwrap_or("The run couldn't be retried."),
                    ))
                }
            }
        }
        Accept::Fix { repo, number, .. } => {
            let Json(v) = super::foryou_signals::act(
                State(state.clone()),
                Extension(claims.clone()),
                Json(super::foryou_signals::ActBody {
                    key: format!("pr:{repo}#{number}"),
                    op: "fix".into(),
                    run_where: None,
                }),
            )
            .await?;
            Ok(
                json!({"done": true, "result": v, "message": format!("CoderHelm was asked to fix {repo}#{number}.")}),
            )
        }
        // These are a person's to do: answering a run, splitting a ticket and
        // moving it out of the sprint (Navigator doesn't change tickets in
        // Jira), a note to someone. Navigator says where.
        Accept::Answer { run_id, ticket } => Ok(json!({
            "done": false,
            "action": "answer",
            "open": format!("/runs/detail?id={}", urlencoding::encode(&run_id)),
            "message": format!("{ticket}: open the run to answer it."),
        })),
        Accept::Split { ticket } | Accept::MoveOut { ticket } | Accept::Nudge { ticket, .. } => {
            Ok(json!({
                "done": false,
                "action": s.action.kind,
                "open": s.action.payload["href"].clone(),
                "message": format!("{} ({ticket}): do it in Jira; Navigator doesn't change tickets there.", s.action.label),
            }))
        }
    }
}

pub async fn dismiss_value(
    state: &Arc<AppState>,
    claims: &Claims,
    id: &str,
) -> Result<Value, Refusal> {
    claims
        .require_role(1)
        .map_err(|c| refuse(c, "Your role can't act on suggestions."))?;
    forget_all(state, &claims.team_id).await;
    let (s, _) = suggestion_by_id(state, claims, id).await?;
    state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", AttributeValue::S(claims.team_id.clone()))
        .item("sk", AttributeValue::S(format!("{DISMISS_PREFIX}{}", s.id)))
        .item("fingerprint", AttributeValue::S(s.fingerprint.clone()))
        .item("by", AttributeValue::S(user_of(claims)))
        .item("at", AttributeValue::N(now().to_string()))
        .send()
        .await
        .map_err(|e| {
            warn!(error = %e, "Navigator: dismissal not written");
            refuse(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Something went wrong on our side. Try again.",
            )
        })?;
    Ok(json!({"dismissed": s.id, "message": "Hidden until what it rests on changes."}))
}

// ── Routes ──────────────────────────────────────────────────────────────────

/// GET /api/navigator
pub async fn overview(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(p): Query<Params>,
) -> Result<Json<Value>, Refusal> {
    on_heap(|| overview_value(&state, &claims, &p))
        .await
        .map(Json)
}

/// GET /api/navigator/item
pub async fn item(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<ItemQuery>,
) -> Result<Json<Value>, Refusal> {
    item_value(&state, &claims, &q).await.map(Json)
}

/// GET /api/navigator/boards
pub async fn boards(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, Refusal> {
    use super::foryou_cache as kept;
    let (team, t) = (claims.team_id.as_str(), now());
    // The boards change rarely: the kept read answers at once, with its age,
    // and a new one is read behind it when it is old or a Jira event touched it.
    if let Some(k) = kept::get(&state, team, kept::KIND_BOARDS, "all")
        .await
        .filter(|k| k.usable(t))
    {
        if !k.fresh(t) {
            let (state, claims) = (state.clone(), claims.clone());
            kept::spawn_once(format!("boards#{}", claims.team_id), async move {
                if let Ok(v) = boards_value(&state, &claims).await {
                    kept::put(&state, &claims.team_id, kept::KIND_BOARDS, "all", &v).await;
                }
            });
        }
        let mut v = k.doc.clone();
        v["age_seconds"] = json!(k.age(t));
        return Ok(Json(v));
    }
    let v = boards_value(&state, &claims).await?;
    kept::put(&state, team, kept::KIND_BOARDS, "all", &v).await;
    Ok(Json(v))
}

/// POST /api/navigator/rules
pub async fn add_rule(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<RuleBody>,
) -> Result<Json<Value>, Refusal> {
    if claims.require_role(1).is_err() {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            "Your role can't change the order of work.",
        ));
    }
    add_rule_value(&state, &claims, &body).await.map(Json)
}

/// DELETE /api/navigator/rules/:id
pub async fn remove_rule(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
) -> Result<Json<Value>, Refusal> {
    if claims.require_role(1).is_err() {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            "Your role can't change the order of work.",
        ));
    }
    remove_rule_value(&state, &claims, &id).await.map(Json)
}

/// POST /api/navigator/suggestions/:id/accept
pub async fn accept(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
) -> Result<Json<Value>, Refusal> {
    if claims.require_role(1).is_err() {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            "Your role can't change the order of work.",
        ));
    }
    accept_value(&state, &claims, &id).await.map(Json)
}

/// POST /api/navigator/suggestions/:id/dismiss
pub async fn dismiss(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
) -> Result<Json<Value>, Refusal> {
    if claims.require_role(1).is_err() {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            "Your role can't change the order of work.",
        ));
    }
    dismiss_value(&state, &claims, &id).await.map(Json)
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_ticket_is_read_from_the_older_jira_app_and_from_the_newer_one() {
        // What an app from before `sprint_since` sends for one ticket.
        let mut v = serde_json::json!({
            "key": "ACME-12", "summary": "Show delivery windows", "status": "In Progress",
            "status_category": "indeterminate", "assignee": "Dana Ortiz", "assignee_id": "acct-dana",
            "description": "Pick a window.", "points": 3, "status_since": "2026-12-02T09:00:00.000+0000",
            "blocks": ["ACME-14"], "blocked_by": ["ACME-9"],
            "sprint": {"id": 41, "name": "Sprint 41", "state": "active"},
        });
        let old = super::raw_of(&v);
        assert_eq!(old.key, "ACME-12");
        assert_eq!(old.points, Some(3.0));
        assert_eq!(old.blocked_by, ["ACME-9"]);
        assert!(old.status_since > 0);
        assert_eq!(old.joined_at, 0, "not known, so nothing is said about it");
        v["sprint_since"] = serde_json::json!("2026-12-03T09:00:00.000+0000");
        let new = super::raw_of(&v);
        assert_eq!(new.joined_at - new.status_since, 86_400);
        assert_eq!(new.key, old.key);
    }

    #[test]
    fn a_board_built_for_a_request_is_kept_before_it_is_answered() {
        // The process is frozen once the answer is out: a write spawned
        // behind it is lost, and every later visit builds the board again.
        let all = include_str!("course.rs");
        let from = all.find("pub async fn overview_value(").unwrap();
        let end = all[from..].find("async fn keep_answer(").unwrap();
        let body = &all[from..from + end];
        let inline = &body[body.rfind("build_answer(state, claims, p)").unwrap()..];
        assert!(inline.contains("keep_answer(state, team, key, name, &v).await;"));
        assert!(!inline.contains("spawn"));
    }

    #[test]
    fn a_kept_answer_is_shown_with_its_age_for_as_long_as_it_is_usable() {
        // A cold open serves the last kept answer and renews it behind: it
        // never waits ninety seconds' worth of age for a new board read.
        const { assert!(super::ANSWER_STALE_SECS >= 1800) };
    }

    #[test]
    fn for_you_keeps_a_persons_stuck_work_for_a_short_while() {
        let team = "team-keep-test|user-a";
        assert!(stuck_kept(team, 1_000).is_none());
        keep_stuck(team, Vec::new(), 1_000);
        // Another person of the same team has their own answer.
        assert!(stuck_kept("team-keep-test|user-b", 1_001).is_none());
        assert!(stuck_kept(team, 1_000 + STUCK_KEPT_SECS - 1).is_some());
        assert!(stuck_kept(team, 1_000 + STUCK_KEPT_SECS).is_none());
        assert!(stuck_kept("another-team", 1_001).is_none());
    }

    use super::{keep_sprint_snapshot, keep_stuck, stuck_kept, STUCK_KEPT_SECS};

    #[test]
    fn a_board_filtered_to_one_project_never_replaces_the_teams_sprint() {
        // Two projects enabled, one board opened: not the team's sprint.
        assert!(!keep_sprint_snapshot(None, true, 1, 2));
        // Every project read, the active sprint: it is kept.
        assert!(keep_sprint_snapshot(None, true, 2, 2));
        // A single enabled project is the whole team.
        assert!(keep_sprint_snapshot(None, true, 1, 1));
    }

    #[test]
    fn a_picked_sprint_or_no_sprint_is_not_kept() {
        assert!(!keep_sprint_snapshot(Some("41"), true, 2, 2));
        assert!(!keep_sprint_snapshot(None, false, 2, 2));
    }
    use super::{
        answer_key, forget_answers, kept_claim, kept_get, kept_put, kept_release, with_age, Kept,
        Params,
    };
    use crate::models::Claims;

    #[test]
    fn a_link_change_drops_that_persons_kept_answers_and_nobody_elses() {
        let mine = "team-q|answer|USER#u-one||active|mine".to_string();
        let everyone = "team-q|answer|USER#u-one||active|everyone".to_string();
        let other = "team-q|answer|USER#u-two||active|mine".to_string();
        let board = "team-q|board|ACME|active".to_string();
        for k in [&mine, &everyone, &other] {
            kept_put(
                k.clone(),
                Kept::Answer(super::now(), serde_json::json!({"mine_basis": "none"})),
            );
        }
        kept_put(
            board.clone(),
            Kept::Answer(super::now(), serde_json::json!({})),
        );
        super::forget_person("team-q", "u-one");
        assert!(kept_get(&mine).is_none());
        assert!(kept_get(&everyone).is_none());
        assert!(kept_get(&other).is_some());
        assert!(kept_get(&board).is_some());
        forget_answers("team-q");
    }

    #[test]
    fn a_kept_answer_is_named_for_its_person_so_their_link_change_reaches_it() {
        let name = super::nav_name("u-one", "team-q|answer|USER#u-one||active|mine");
        assert!(name.starts_with("u-one#"));
    }

    #[test]
    fn the_page_always_asks_for_a_view_and_other_callers_get_everyone() {
        let mine = Params {
            view: Some("mine".into()),
            ..Params::default()
        };
        assert!(super::wants_mine(&mine));
        assert!(!super::wants_mine(&Params::default()));
        assert!(!super::wants_mine(&Params {
            view: Some("everyone".into()),
            ..Params::default()
        }));
    }

    #[test]
    fn what_is_kept_is_dropped_with_its_teams_answers_and_a_refresh_is_claimed_once() {
        let key = "team-a|board|ACME|active".to_string();
        kept_put(
            key.clone(),
            Kept::Answer(super::now(), serde_json::json!({})),
        );
        assert!(kept_get(&key).is_some());
        forget_answers("team-b");
        assert!(kept_get(&key).is_some());
        assert!(kept_claim(&key));
        assert!(!kept_claim(&key), "one refresh at a time");
        kept_release(&key);
        assert!(kept_claim(&key));
        kept_release(&key);
        forget_answers("team-a");
        assert!(kept_get(&key).is_none());
    }

    #[test]
    fn an_answer_is_kept_per_person_and_per_view() {
        let claims: Claims = serde_json::from_value(serde_json::json!({
            "sub": "USER#1", "team_id": "TEAM#t", "email": "a@example.test", "role": "member",
            "exp": 0, "iat": 0
        }))
        .expect("claims");
        let mine = Params {
            view: Some("mine".into()),
            ..Params::default()
        };
        assert_ne!(
            answer_key(&claims, &mine),
            answer_key(&claims, &Params::default())
        );
        let v = with_age(serde_json::json!({"age_seconds": 5}), 7);
        assert_eq!(v["age_seconds"], 12);
    }

    #[test]
    fn a_kept_answers_name_in_the_table_is_stable_and_per_key() {
        let a = super::nav_name("u1", "team-a|answer|u1||active|mine");
        assert_eq!(a, super::nav_name("u1", "team-a|answer|u1||active|mine"));
        assert_ne!(
            a,
            super::nav_name("u1", "team-a|answer|u1||active|everyone")
        );
        assert_ne!(a, super::nav_name("u2", "team-a|answer|u2||active|mine"));
        assert_eq!(a.len(), "u1#".len() + 24);
    }
}
