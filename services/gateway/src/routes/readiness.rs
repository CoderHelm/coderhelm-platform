//! Whether each ticket is ready for work, and the plan attached to it.
//!
//! - `GET /api/navigator/readiness` ([`sprint`]): every not-started ticket
//!   of the sprint with its verdict and reasons, the counts and the summary
//!   line. Read from what Navigator already keeps (its answer, the board
//!   read), the attached plans' heads and the saved approaches: no model,
//!   and no Jira call when Navigator's answer is warm. Comments aren't on
//!   the board, so they are read only for one ticket.
//! - `GET /api/tickets/:key/readiness` ([`ticket`]): one ticket, with its
//!   comments (the details read), its plan and the team's rules.
//! - `GET/PUT /api/navigator/ready-rules` ([`rules`], [`put_rules`]): the
//!   team's definition of ready. Admins change it.
//! - `GET /api/tickets/:key/plan` ([`plan`]): the attached plan's head, the
//!   current version's text (or `?version=n`).
//! - `POST /api/tickets/:key/plan` ([`attach_plan`]): attach a version from
//!   CoderHelm's approach, an upload, Claude, or a link. Members.
//! - `DELETE /api/tickets/:key/plan` ([`detach_plan`]) and
//!   `POST /api/tickets/:key/plan/keep` ([`keep_plan`]).
//!
//! The judgment is `common::ticket_readiness`; the plan's storage and its
//! fence are `common::ticket_plan`. Plan text is data: stored as it came and
//! never acted on here.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    Extension, Json,
};
use base64::Engine;
use common::ticket_approach as ta;
use common::ticket_plan::{self as tp, Head, Version};
use common::ticket_readiness::{self as tr, Facts, PlanFacts, Rules};
use serde::Deserialize;
use serde_json::{json, Value};
use tracing::{info, warn};

use super::foryou::Item;
use crate::behind::on_heap;
use crate::models::Claims;
use crate::AppState;

type Refusal = (StatusCode, Json<Value>);

fn refuse(code: StatusCode, msg: &str) -> Refusal {
    (code, Json(json!({ "error": msg })))
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

fn valid(key: &str) -> Result<String, Refusal> {
    let k = key.trim().to_ascii_uppercase();
    if super::chat_work_tickets::valid_key(&k) {
        Ok(k)
    } else {
        Err(refuse(
            StatusCode::BAD_REQUEST,
            "That isn't a ticket key like ACME-12.",
        ))
    }
}

const PLAN_ROLE: &str = "Your role can't attach plans. A member of the team can.";

// ── The team's rules ────────────────────────────────────────────────────────

pub async fn read_rules(state: &AppState, team: &str) -> Rules {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S(team.into()))
        .key("sk", AttributeValue::S(tr::RULES_SK.into()))
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
        .and_then(|i| i.get("doc").and_then(|d| d.as_s().ok()).cloned())
        .and_then(|d| serde_json::from_str(&d).ok())
        .unwrap_or_default()
}

/// GET /api/navigator/ready-rules
pub async fn rules(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Json<Value> {
    let r = read_rules(&state, &claims.team_id).await;
    Json(json!({ "rules": r, "can_edit": claims.role_level() >= 3 }))
}

/// PUT /api/navigator/ready-rules: admins only.
pub async fn put_rules(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<Rules>,
) -> Result<Json<Value>, Refusal> {
    if claims.require_role(3).is_err() {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            "Only an admin can change the team's ready rules.",
        ));
    }
    let mut r = body.clamped();
    r.updated_by = super::run_close::profile_name(&state, &claims)
        .await
        .unwrap_or_else(|| claims.display_name());
    r.updated_at = now();
    let doc = serde_json::to_string(&r).unwrap_or_default();
    state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", AttributeValue::S(claims.team_id.clone()))
        .item("sk", AttributeValue::S(tr::RULES_SK.into()))
        .item("doc", AttributeValue::S(doc))
        .send()
        .await
        .map_err(|e| {
            warn!(error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "Ready rules not saved");
            refuse(
                StatusCode::INTERNAL_SERVER_ERROR,
                "That couldn't be saved. Try again.",
            )
        })?;
    forget(&claims.team_id);
    Ok(Json(json!({ "rules": r, "can_edit": true })))
}

// ── What readiness reads ────────────────────────────────────────────────────

/// Saved approaches of the team, by ticket.
async fn approaches(state: &AppState, team: &str) -> HashMap<String, ta::Saved> {
    let mut out = HashMap::new();
    let r = state
        .dynamo
        .query()
        .table_name(&state.config.settings_table_name)
        .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
        .expression_attribute_values(":pk", AttributeValue::S(team.into()))
        .expression_attribute_values(":p", AttributeValue::S(ta::SK_PREFIX.into()))
        .send()
        .await;
    match r {
        Ok(o) => {
            for i in o.items() {
                if let Some(s) = i
                    .get("doc")
                    .and_then(|d| d.as_s().ok())
                    .and_then(|d| serde_json::from_str::<ta::Saved>(d).ok())
                {
                    out.insert(s.ticket.clone(), s);
                }
            }
        }
        Err(e) => {
            warn!(error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "Readiness: approaches not read")
        }
    }
    out
}

fn st(item: &Item, k: &str) -> String {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

/// CoderHelm's runs per repository: (merged, failed).
pub fn run_history(runs: &[Item]) -> BTreeMap<String, (u32, u32)> {
    let mut m: BTreeMap<String, (u32, u32)> = BTreeMap::new();
    for r in runs {
        let repo = st(r, "repo");
        if repo.is_empty() {
            continue;
        }
        let e = m.entry(repo).or_default();
        match st(r, "status").as_str() {
            common::run_status::MERGED
            | common::run_status::COMPLETED
            | common::run_status::SUCCESS => e.0 += 1,
            common::run_status::FAILED => e.1 += 1,
            _ => {}
        }
    }
    m
}

/// The plan a ticket has: the attached one first, else the approach made.
pub fn plan_facts(
    head: Option<&Head>,
    approach: Option<&ta::Saved>,
    basis: &str,
) -> Option<PlanFacts> {
    if let Some(h) = head {
        if let Some(v) = h.current_version() {
            return Some(PlanFacts {
                kind: "attached".into(),
                version: v.n,
                stale: h.stale(basis),
                steps: v.steps,
                files: v.paths,
                questions: v.questions,
                dropped_files: 0,
                by: v.by.clone(),
                at: common::pr_view::rfc3339(v.at).unwrap_or_default(),
                source: v.source.clone(),
            });
        }
    }
    let s = approach?;
    let a = s.approach.as_ref().filter(|a| !a.is_empty())?;
    Some(PlanFacts {
        kind: "approach".into(),
        version: 0,
        stale: !basis.is_empty() && !s.basis.is_empty() && s.basis != basis,
        steps: a.steps.len(),
        files: a.files.len(),
        questions: a.questions.len(),
        dropped_files: s.dropped_files,
        by: s.asked_by.clone(),
        at: common::pr_view::rfc3339(s.made_at).unwrap_or_default(),
        source: tp::source::CODERHELM.into(),
    })
}

fn texts(v: &Value) -> Vec<String> {
    v.as_array()
        .into_iter()
        .flatten()
        .filter_map(|x| {
            x.as_str()
                .map(str::to_string)
                .or_else(|| {
                    x["waits_for"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                })
                .or_else(|| x["text"].as_str().map(str::to_string))
        })
        .collect()
}

fn waits_unmet(v: &Value) -> Vec<String> {
    let arr: Vec<Value> = v
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|w| w["met"] != json!(true))
        .collect();
    texts(&Value::Array(arr))
}

/// One sprint ticket's facts, from Navigator's item and the board's issue.
pub fn sprint_facts(
    item: &Value,
    issue: Option<&Value>,
    repos: Vec<String>,
    history: &BTreeMap<String, (u32, u32)>,
    plan: Option<PlanFacts>,
) -> Facts {
    let description = issue
        .and_then(|i| i["description"].as_str())
        .unwrap_or("")
        .to_string();
    let (merged, failed) = repos
        .first()
        .and_then(|r| history.get(r))
        .copied()
        .unwrap_or((0, 0));
    Facts {
        key: item["key"].as_str().unwrap_or("").to_string(),
        title: item["title"].as_str().unwrap_or("").to_string(),
        description_read: issue.is_some(),
        criteria: common::jira_text::acceptance(&description).len(),
        description,
        stage: item["stage"].as_str().unwrap_or("").to_string(),
        assignee: item["assignee"]["name"]
            .as_str()
            .or_else(|| item["assignee"].as_str())
            .unwrap_or("")
            .to_string(),
        points: issue.and_then(|i| i["points"].as_f64()),
        repos,
        touches: texts(&item["touches"]),
        comments: None,
        links: Vec::new(),
        runs_merged: merged,
        runs_failed: failed,
        plan,
        duplicate_of: None,
        waits_on: waits_unmet(&item["waits_on"]),
    }
}

/// A Jira issue's comments, oldest first, as readiness reads them.
pub fn comments_of(j: &Value) -> Vec<tr::Comment> {
    let mut c: Vec<tr::Comment> = j["comments"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .iter()
        .map(|c| tr::Comment {
            author: c["author"].as_str().unwrap_or("").into(),
            created: c["created"].as_str().unwrap_or("").into(),
            text: c["text"].as_str().unwrap_or("").into(),
        })
        .collect();
    c.sort_by(|a, b| a.created.cmp(&b.created));
    c
}

/// Links on a ticket: its Jira links' addresses and any address in its
/// description.
pub fn links_in(j: Option<&Value>, description: &str) -> Vec<String> {
    let mut out: Vec<String> = j
        .and_then(|j| j["links"].as_array().cloned())
        .unwrap_or_default()
        .iter()
        .filter_map(|l| l["url"].as_str().map(str::to_string))
        .collect();
    out.extend(
        description
            .split_whitespace()
            .filter(|w| w.starts_with("https://"))
            .map(str::to_string),
    );
    out
}

/// The ticket's own Jira read over the board's: its description (the newest
/// word, with acceptance criteria counted by the same parser the ticket's
/// details use, `jira_text::acceptance`), its comments and its links. The
/// sprint and the ticket's panel read the same facts this way, so they
/// always agree.
pub fn with_jira(f: &mut Facts, j: Option<&Value>) {
    let Some(j) = j else {
        return;
    };
    if let Some(d) = j["description"].as_str() {
        f.description = d.trim().to_string();
        f.description_read = true;
    }
    f.criteria = common::jira_text::acceptance(&f.description).len();
    f.comments = Some(comments_of(j));
    f.links = links_in(Some(j), &f.description);
}

/// What a plan's "changed since" compares, from the same words.
fn basis_of(f: &Facts) -> String {
    let lines: Vec<String> = f
        .comments
        .as_deref()
        .unwrap_or_default()
        .iter()
        .map(|c| format!("{}: {}", c.author, c.text))
        .collect();
    ta::basis_of(&f.title, &f.description, &lines)
}

/// The JSON one ticket's readiness is answered with.
pub fn readiness_json(r: &tr::Readiness) -> Value {
    json!({
        "key": r.key,
        "verdict": r.verdict.map(|v| v.key()),
        "label": r.label,
        "reasons": r.reasons,
        "fine": r.fine,
        "waits_on": r.waits_on,
        "plan": r.plan,
        "comments_read": r.comments_read,
    })
}

/// What the give-all preview reads from the sprint's verdicts
/// (`give_queue::Candidate.readiness`), by ticket: a ticket that isn't ready
/// is not recommended, with the verdict and its first reason ("Needs a plan
/// first: No acceptance criteria in the ticket"). A ready ticket is left out,
/// so the preview's own signals (tests in a sensitive area, a ticket better
/// for a person, past runs) still decide it.
pub fn give_verdicts(sprint: &Value) -> HashMap<String, (bool, String)> {
    let mut out = HashMap::new();
    for t in sprint["tickets"].as_array().into_iter().flatten() {
        let key = t["key"].as_str().unwrap_or_default();
        let head = match t["verdict"].as_str() {
            Some("needs_plan") => "Needs a plan first",
            Some("needs_decision") => "Needs a decision first",
            Some("too_big") => "Too big: split it first",
            _ => continue,
        };
        let why = t["reasons"][0]["text"]
            .as_str()
            .unwrap_or_default()
            .trim()
            .trim_end_matches('.');
        let line = if why.is_empty() {
            head.to_string()
        } else {
            format!("{head}: {why}")
        };
        if !key.is_empty() {
            out.insert(key.to_string(), (false, line));
        }
    }
    out
}

// ── The sprint ──────────────────────────────────────────────────────────────

#[derive(Debug, Default, Clone, Deserialize)]
pub struct SprintQuery {
    pub board: Option<String>,
    pub sprint: Option<String>,
}

const KEPT_SECS: i64 = 60;

type KeptMap = HashMap<String, (i64, Value)>;

fn kept() -> &'static std::sync::Mutex<KeptMap> {
    static K: std::sync::OnceLock<std::sync::Mutex<KeptMap>> = std::sync::OnceLock::new();
    K.get_or_init(Default::default)
}

/// Drops the team's kept sprint answers (a plan or the rules changed).
pub fn forget(team: &str) {
    if let Ok(mut k) = kept().lock() {
        k.retain(|key, _| !key.starts_with(&format!("{team}|")));
    }
}

/// The sprint's verdicts, for the page and for other surfaces (the give-all
/// preview reads `tickets[].verdict` and the first reason).
pub async fn sprint_value(
    state: &Arc<AppState>,
    claims: &Claims,
    q: &SprintQuery,
) -> Result<Value, Refusal> {
    let team = claims.team_id.as_str();
    let key = format!(
        "{team}|{}|{}",
        q.board.as_deref().unwrap_or(""),
        q.sprint.as_deref().unwrap_or("")
    );
    let t = now();
    if let Some((at, v)) = kept().lock().ok().and_then(|k| k.get(&key).cloned()) {
        if t - at < KEPT_SECS {
            return Ok(v);
        }
    }
    let p = super::course::Params {
        board: q.board.clone(),
        sprint: q.sprint.clone(),
        view: Some("everyone".into()),
        refresh: None,
    };
    let nav = on_heap(|| super::course::overview_value(state, claims, &p)).await?;
    if nav["state"] != "ok" {
        return Ok(json!({"state": nav["state"], "detail": nav["detail"], "tickets": []}));
    }
    let jira = super::chat_work_tickets::load(state, team).await;
    let projects: Vec<String> = super::course::team_projects(state, team)
        .await
        .into_iter()
        .map(|(k, _)| k)
        .collect();
    let board_read = async {
        match jira.app.as_ref() {
            Some(app) if !projects.is_empty() => {
                super::team_jira::read(state, team, app, &projects, q.sprint.as_deref(), false)
                    .await
                    .ok()
                    .map(|s| s.board.issues.clone())
            }
            _ => None,
        }
    };
    let needs = super::chat_work_needs::Dynamo { state };
    let (issues, heads, saved, runs, repos, rules) = tokio::join!(
        board_read,
        tp::read_heads(&state.dynamo, &state.config.settings_table_name, team),
        approaches(state, team),
        super::chat_work_needs::Store::runs(&needs, team),
        super::brain::load_repos(state, team),
        read_rules(state, team),
    );
    let issues = issues.unwrap_or_default();
    let heads: HashMap<String, Head> = heads
        .unwrap_or_default()
        .into_iter()
        .map(|h| (h.ticket.clone(), h))
        .collect();
    let runs = runs.unwrap_or_default();
    let team_repos: Vec<String> = repos.into_iter().map(|r| r.name).collect();
    let history = run_history(&runs);
    let items: Vec<Value> = nav["items"].as_array().cloned().unwrap_or_default();
    let titles: Vec<(String, String)> = items
        .iter()
        .map(|i| {
            (
                i["key"].as_str().unwrap_or("").to_string(),
                i["title"].as_str().unwrap_or("").to_string(),
            )
        })
        .collect();
    let dups: HashMap<String, (String, String)> = tr::duplicates(&titles).into_iter().collect();
    // The board has no comments: the tickets that haven't started are read
    // from Jira too (a few keys a call, all at once), so their verdict counts
    // their comments, exactly as the ticket's own panel does.
    let open: Vec<String> = items
        .iter()
        .filter(|i| tr::not_started(i["stage"].as_str().unwrap_or("")))
        .filter_map(|i| i["key"].as_str().map(str::to_string))
        .collect();
    let read: HashMap<String, Value> = match jira.app.as_ref() {
        Some(app) => {
            let http = common::mcp_remote::http::GuardedHttps;
            let asks = open
                .chunks(super::chat_work_tickets::MAX_RESULTS)
                .map(|keys| super::chat_work_tickets::ask_jira(&http, app, keys, None));
            futures::future::join_all(asks)
                .await
                .into_iter()
                .flat_map(|r| r.unwrap_or_default())
                .filter_map(|i| i["key"].as_str().map(|k| (k.to_string(), i.clone())))
                .collect()
        }
        None => HashMap::new(),
    };
    let mut out: Vec<tr::Readiness> = Vec::new();
    for it in &items {
        let k = it["key"].as_str().unwrap_or("");
        let issue = issues.iter().find(|i| i["key"].as_str() == Some(k));
        let ticket = issue.map(super::foryou::sprint_ticket).unwrap_or_default();
        let (repos, _) = super::foryou::repo_hints(&ticket, &team_repos, &runs);
        let mut f = sprint_facts(it, issue, repos, &history, None);
        with_jira(&mut f, read.get(k));
        let basis = if f.comments.is_some() {
            basis_of(&f)
        } else {
            String::new()
        };
        f.plan = plan_facts(heads.get(k), saved.get(k), &basis);
        f.duplicate_of = dups.get(k).cloned();
        out.push(tr::assess(&f, &rules));
    }
    let judged: Vec<&tr::Readiness> = out.iter().filter(|r| r.verdict.is_some()).collect();
    let v = json!({
        "state": "ok",
        "summary": tr::summary(&out),
        "counts": tr::counts(&out),
        "tickets": judged.iter().map(|r| readiness_json(r)).collect::<Vec<_>>(),
        "rules": rules,
        "note": if read.is_empty() && !open.is_empty() { "Jira's comments couldn't be read just now, so they aren't counted." } else { "" },
        "read_at": common::pr_view::rfc3339(t),
    });
    if let Ok(mut k) = kept().lock() {
        k.retain(|_, (at, _)| t - *at < KEPT_SECS);
        k.insert(key, (t, v.clone()));
    }
    Ok(v)
}

/// GET /api/navigator/readiness
pub async fn sprint(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<SprintQuery>,
) -> Result<Json<Value>, Refusal> {
    sprint_value(&state, &claims, &q).await.map(Json)
}

// ── One ticket ──────────────────────────────────────────────────────────────

pub async fn ticket_value(
    state: &Arc<AppState>,
    claims: &Claims,
    key: &str,
) -> Result<Value, Refusal> {
    let team = claims.team_id.as_str();
    let item_q = super::course::ItemQuery {
        key: key.to_string(),
        board: None,
        sprint: None,
    };
    let (read, head, saved, rules, item) = tokio::join!(
        super::ticket_details::gather(state, team, key),
        tp::read_head(&state.dynamo, &state.config.settings_table_name, team, key),
        ta::read(&state.dynamo, &state.config.settings_table_name, team, key),
        read_rules(state, team),
        super::course::item_value(state, claims, &item_q),
    );
    if !read.found() {
        return Err(refuse(
            StatusCode::NOT_FOUND,
            &format!(
                "CoderHelm can't find {key}: Jira didn't return it and no run has worked on it."
            ),
        ));
    }
    let t = read.ticket();
    let basis = read.basis();
    let (repos, _) = super::foryou::repo_hints(&t, &read.team_repos, &read.runs);
    let item = item.ok().map(|v| v["item"].clone()).unwrap_or(Value::Null);
    let history = run_history(&read.runs);
    let (merged, failed) = repos
        .first()
        .and_then(|r| history.get(r))
        .copied()
        .unwrap_or((0, 0));
    let comments = read.jira.as_ref().map(comments_of);
    let stage = item["stage"]
        .as_str()
        .map(str::to_string)
        .unwrap_or_else(|| {
            // Not on the board: judged as not started unless Jira says done or
            // a run is at it.
            if t.category == "done" || !read.runs.is_empty() {
                "building".into()
            } else {
                "to_plan".into()
            }
        });
    let f = Facts {
        key: key.to_string(),
        title: t.title.clone(),
        description_read: read.jira.is_some() || read.board.is_some(),
        criteria: common::jira_text::acceptance(&t.description).len(),
        links: links_in(read.jira.as_ref(), &t.description),
        description: t.description.clone(),
        stage,
        assignee: read
            .jira
            .as_ref()
            .and_then(|j| j["assignee"].as_str())
            .unwrap_or("")
            .to_string(),
        points: t.points,
        repos,
        touches: texts(&item["touches"]),
        comments,
        runs_merged: merged,
        runs_failed: failed,
        plan: plan_facts(head.as_ref(), saved.as_ref(), &basis),
        duplicate_of: None,
        waits_on: waits_unmet(&item["waits_on"]),
    };
    let r = tr::assess(&f, &rules);
    let mut v = readiness_json(&r);
    // One source: a ticket on the sprint's board answers with the sprint's
    // own verdict for it, the one its card shows.
    if let Ok(sprint) = sprint_value(state, claims, &SprintQuery::default()).await {
        if let Some(entry) = sprint["tickets"]
            .as_array()
            .and_then(|l| l.iter().find(|x| x["key"].as_str() == Some(key)))
        {
            v = entry.clone();
        }
    }
    v["plan_head"] = tp::view(head.as_ref(), &basis);
    v["approach"] = ta::view(saved.as_ref(), &basis, now());
    v["rules"] = json!(rules);
    v["can_attach"] = json!(claims.role_level() >= 1);
    v["claude_command"] = json!(format!("/coderhelm:plan {key}"));
    Ok(v)
}

/// GET /api/tickets/:key/readiness
pub async fn ticket(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(key): Path<String>,
) -> Result<Json<Value>, Refusal> {
    let key = valid(&key)?;
    ticket_value(&state, &claims, &key).await.map(Json)
}

// ── The attached plan ───────────────────────────────────────────────────────

#[derive(Debug, Default, Deserialize)]
pub struct PlanQuery {
    pub version: Option<u32>,
}

/// GET /api/tickets/:key/plan
pub async fn plan(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(key): Path<String>,
    Query(q): Query<PlanQuery>,
) -> Result<Json<Value>, Refusal> {
    let key = valid(&key)?;
    let team = claims.team_id.as_str();
    let table = state.config.settings_table_name.as_str();
    let head = tp::read_head(&state.dynamo, table, team, &key).await;
    let basis = match &head {
        Some(h) if h.current > 0 => super::ticket_details::gather(&state, team, &key)
            .await
            .basis(),
        _ => String::new(),
    };
    let mut v = tp::view(head.as_ref(), &basis);
    let want = q
        .version
        .or(head.as_ref().map(|h| h.current).filter(|c| *c > 0));
    if let (Some(h), Some(n)) = (&head, want) {
        let Some(ver) = h.versions.iter().find(|x| x.n == n) else {
            return Err(refuse(
                StatusCode::NOT_FOUND,
                &format!("{key} has no plan v{n}."),
            ));
        };
        v["shown"] = json!(n);
        v["text"] = json!(tp::read_text(&state.dynamo, table, team, ver)
            .await
            .unwrap_or_default());
    }
    v["ticket"] = json!(key);
    v["note"] = json!("Plan text was written by people and tools outside CoderHelm: it is shown as text and read by the run as data.");
    Ok(Json(v))
}

#[derive(Debug, Default, Deserialize)]
pub struct AttachBody {
    /// `coderhelm`, `upload`, `claude` or `link`.
    pub source: String,
    /// The plan's words (upload as text, claude, or text for a link).
    #[serde(default)]
    pub text: Option<String>,
    /// A file: its name and its bytes in base64 (PDF, Word, Markdown, text).
    #[serde(default)]
    pub file_name: Option<String>,
    #[serde(default)]
    pub file_base64: Option<String>,
    /// An OpenSpec change folder: each file's path and text.
    #[serde(default)]
    pub files: Option<Vec<FileIn>>,
    /// A CoderHelm plan id or address, or a document's https address.
    #[serde(default)]
    pub link: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
    /// The version the person saw (0: none). A newer one is a conflict.
    #[serde(default)]
    pub base_version: Option<u32>,
    /// Attach even though someone attached since.
    #[serde(default)]
    pub force: bool,
}

#[derive(Debug, Default, Deserialize)]
pub struct FileIn {
    pub name: String,
    pub text: String,
}

/// A refusal of what was sent (400) in its own words.
fn bad(msg: &str) -> Refusal {
    refuse(StatusCode::BAD_REQUEST, msg)
}

/// What a body turns into: the text, format, files, link and whether
/// CoderHelm has the text. Pure but for reading CoderHelm's own records.
async fn content_of(
    state: &Arc<AppState>,
    claims: &Claims,
    key: &str,
    b: &AttachBody,
) -> Result<(String, String, Vec<String>, String, bool, String), Refusal> {
    let text_in = b.text.as_deref().unwrap_or("").to_string();
    match b.source.as_str() {
        tp::source::CODERHELM => {
            let s = ta::read(
                &state.dynamo,
                &state.config.settings_table_name,
                &claims.team_id,
                key,
            )
            .await;
            let Some((a, at)) = s
                .as_ref()
                .and_then(|s| s.approach.as_ref().map(|a| (a, s.made_at)))
                .filter(|(a, _)| !a.is_empty())
            else {
                return Err(bad(
                    "CoderHelm hasn't made a plan for this ticket yet. Ask for one first.",
                ));
            };
            Ok((
                ta::markdown(a, at),
                "markdown".into(),
                vec![],
                String::new(),
                true,
                "CoderHelm's plan".into(),
            ))
        }
        tp::source::CLAUDE => {
            let t = tp::checked(&text_in).map_err(|e| bad(&e))?;
            Ok((
                t,
                "markdown".into(),
                vec![],
                String::new(),
                true,
                String::new(),
            ))
        }
        tp::source::UPLOAD => {
            if let Some(files) = b.files.as_ref().filter(|f| !f.is_empty()) {
                let pairs: Vec<(String, String)> = files
                    .iter()
                    .map(|f| (f.name.clone(), f.text.clone()))
                    .collect();
                let (t, names) = tp::openspec_text(&pairs).map_err(|e| bad(&e))?;
                let t = tp::checked(&t).map_err(|e| bad(&e))?;
                let title = names
                    .first()
                    .and_then(|n| n.split('/').next())
                    .unwrap_or("OpenSpec change")
                    .to_string();
                return Ok((t, "openspec".into(), names, String::new(), true, title));
            }
            if let (Some(name), Some(b64)) = (b.file_name.as_deref(), b.file_base64.as_deref()) {
                // Refused before decoding when it is plainly too large.
                if b64.len() > tp::MAX_UPLOAD / 3 * 4 + 8 {
                    return Err(bad(
                        "The file is larger than 5 MB; a plan file takes at most 5 MB.",
                    ));
                }
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(b64.trim())
                    .map_err(|_| bad("The file couldn't be read. Try again."))?;
                let (t, format) = tp::file_text(name, &bytes).map_err(|e| bad(&e))?;
                let t = tp::checked(&t).map_err(|e| bad(&e))?;
                return Ok((
                    t,
                    format.into(),
                    vec![name.to_string()],
                    String::new(),
                    true,
                    name.to_string(),
                ));
            }
            let t = tp::checked(&text_in).map_err(|e| bad(&e))?;
            Ok((
                t,
                "markdown".into(),
                vec![],
                String::new(),
                true,
                String::new(),
            ))
        }
        tp::source::LINK => {
            let link = b.link.as_deref().unwrap_or("").trim().to_string();
            if let Some(id) = tp::coderhelm_plan_id(&link) {
                let got = super::plans::get_plan(
                    State(state.clone()),
                    Extension(claims.clone()),
                    axum::extract::Path(id.clone()),
                )
                .await
                .map_err(|_| bad("CoderHelm has no plan with that id on this team."))?;
                let p = got.0;
                let mut t = format!(
                    "# {}\n\n{}\n",
                    p.plan.title.clone().unwrap_or_default(),
                    p.plan.description.clone().unwrap_or_default()
                );
                for (i, task) in p.tasks.iter().enumerate() {
                    t.push_str(&format!(
                        "\n{}. {}\n{}\n",
                        i + 1,
                        task.title.clone().unwrap_or_default(),
                        task.description.clone().unwrap_or_default()
                    ));
                    if let Some(ac) = task
                        .acceptance_criteria
                        .as_deref()
                        .filter(|a| !a.trim().is_empty())
                    {
                        t.push_str(&format!("Acceptance: {ac}\n"));
                    }
                }
                let t = tp::checked(&t).map_err(|e| bad(&e))?;
                let title = p
                    .plan
                    .title
                    .clone()
                    .unwrap_or_else(|| "CoderHelm plan".into());
                return Ok((
                    t,
                    "markdown".into(),
                    vec![],
                    format!("PLAN#{id}"),
                    true,
                    title,
                ));
            }
            let Some(url) = tp::document_link(&link) else {
                return Err(bad("Give a CoderHelm plan, or a document's https address."));
            };
            // A document CoderHelm can't read is kept as a reference; pasted
            // text with it is the text the run reads.
            let has = !text_in.trim().is_empty();
            let t = if has {
                tp::checked(&text_in).map_err(|e| bad(&e))?
            } else {
                String::new()
            };
            Ok((t, "link".into(), vec![], url.clone(), has, url))
        }
        _ => Err(bad(
            "Say where the plan comes from: coderhelm, upload, claude or link.",
        )),
    }
}

/// POST /api/tickets/:key/plan
pub async fn attach_plan(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(key): Path<String>,
    Json(b): Json<AttachBody>,
) -> Result<(StatusCode, Json<Value>), Refusal> {
    if claims.require_role(1).is_err() {
        return Err(refuse(StatusCode::FORBIDDEN, PLAN_ROLE));
    }
    let key = valid(&key)?;
    let team = claims.team_id.clone();
    let table = state.config.settings_table_name.clone();
    let (text, format, files, link, readable, default_title) =
        content_of(&state, &claims, &key, &b).await?;
    let read = super::ticket_details::gather(&state, &team, &key).await;
    if !read.found() {
        return Err(refuse(
            StatusCode::NOT_FOUND,
            &format!(
                "CoderHelm can't find {key}: Jira didn't return it and no run has worked on it."
            ),
        ));
    }
    let before = tp::read_head(&state.dynamo, &table, &team, &key).await;
    let n = match tp::next_version(before.as_ref(), b.base_version, b.force) {
        Ok(n) => n,
        Err(c) => {
            return Err((
                StatusCode::CONFLICT,
                Json(json!({"error": c.words(), "code": "plan_conflict", "current": c.current})),
            ))
        }
    };
    let by = super::run_close::profile_name(&state, &claims)
        .await
        .unwrap_or_else(|| claims.display_name());
    let id = ulid::Ulid::new().to_string().to_ascii_lowercase();
    let body = tp::body_sk(&key, n, &id);
    let (steps, paths, questions) = tp::stats(&text);
    let title = b
        .title
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(|t| t.chars().take(200).collect::<String>())
        .unwrap_or(default_title);
    let v = Version {
        n,
        source: b.source.clone(),
        format,
        title,
        by: by.clone(),
        by_user: super::foryou_link::user_of(&claims),
        at: now(),
        bytes: text.len(),
        basis: read.basis(),
        files,
        link,
        readable,
        steps,
        paths,
        questions,
        body: body.clone(),
    };
    tp::put_text(&state.dynamo, &table, &team, &body, &text)
        .await
        .map_err(|e| {
            warn!(error = %e, "Plan text not saved");
            refuse(
                StatusCode::INTERNAL_SERVER_ERROR,
                "That couldn't be saved. Try again.",
            )
        })?;
    let head = tp::with_version(before.clone(), &key, v.clone());
    match tp::put_head(&state.dynamo, &table, &team, &head, before.as_ref()).await {
        Ok(()) => {}
        Err(tp::WriteError::Conflict) => {
            let now_head = tp::read_head(&state.dynamo, &table, &team, &key).await;
            let c = tp::next_version(now_head.as_ref(), Some(u32::MAX), false)
                .err()
                .unwrap_or(tp::Conflict {
                    current: 0,
                    by: String::new(),
                    at: 0,
                });
            return Err((
                StatusCode::CONFLICT,
                Json(json!({"error": c.words(), "code": "plan_conflict", "current": c.current})),
            ));
        }
        Err(tp::WriteError::Store(e)) => {
            warn!(error = %e, "Plan head not saved");
            return Err(refuse(
                StatusCode::INTERNAL_SERVER_ERROR,
                "That couldn't be saved. Try again.",
            ));
        }
    }
    forget(&team);
    info!(team_id = %team, version = n, source = %b.source, "Plan attached");
    let mut out = tp::view(Some(&head), &v.basis);
    // A run already holding the ticket planned before this.
    if super::ticket_details::lock_held(&state, &team, &key).await {
        out["running"] = json!(
            "The run that is working now planned already; this plan is used by the next one."
        );
    }
    let rules = read_rules(&state, &team).await;
    if rules.jira_note {
        out["jira_note"] = json!(post_note(&state, &team, &key, &v).await);
    }
    Ok((StatusCode::CREATED, Json(out)))
}

/// Posts the one short note on the Jira ticket; says whether it was posted.
async fn post_note(state: &AppState, team: &str, key: &str, v: &Version) -> bool {
    let Some(url) = super::conversation::jira_comment_url(state, team).await else {
        return false;
    };
    let page = format!(
        "{}/navigator?item={}",
        common::public_urls::app_url_from_env(),
        urlencoding::encode(key)
    );
    let say =
        common::conversation::Say::note(&format!("plan-attached-{}", v.n), tp::jira_note(v, &page));
    match super::conversation::note_jira_at(state, team, &url, key, say).await {
        Ok(_) => true,
        Err(e) => {
            warn!(error = %e, "Plan note not posted on Jira");
            false
        }
    }
}

/// DELETE /api/tickets/:key/plan: the ticket keeps every version, none
/// current.
pub async fn detach_plan(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(key): Path<String>,
) -> Result<Json<Value>, Refusal> {
    if claims.require_role(1).is_err() {
        return Err(refuse(StatusCode::FORBIDDEN, PLAN_ROLE));
    }
    change_head(&state, &claims, &key, |h, _| h.current = 0).await
}

/// POST /api/tickets/:key/plan/keep: a stale plan stays as it is, against
/// the ticket as it reads now.
pub async fn keep_plan(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(key): Path<String>,
) -> Result<Json<Value>, Refusal> {
    if claims.require_role(1).is_err() {
        return Err(refuse(StatusCode::FORBIDDEN, PLAN_ROLE));
    }
    change_head(&state, &claims, &key, |h, (basis, by)| {
        h.kept_basis = basis.to_string();
        h.kept_by = by.to_string();
        h.kept_at = now();
    })
    .await
}

async fn change_head(
    state: &Arc<AppState>,
    claims: &Claims,
    key: &str,
    f: impl Fn(&mut Head, (&str, &str)),
) -> Result<Json<Value>, Refusal> {
    if claims.require_role(1).is_err() {
        return Err(refuse(StatusCode::FORBIDDEN, PLAN_ROLE));
    }
    let key = valid(key)?;
    let team = claims.team_id.as_str();
    let table = state.config.settings_table_name.as_str();
    let Some(before) = tp::read_head(&state.dynamo, table, team, &key).await else {
        return Err(refuse(
            StatusCode::NOT_FOUND,
            &format!("{key} has no plan attached."),
        ));
    };
    let basis = super::ticket_details::gather(state, team, &key)
        .await
        .basis();
    let by = super::run_close::profile_name(state, claims)
        .await
        .unwrap_or_else(|| claims.display_name());
    let mut head = before.clone();
    f(&mut head, (&basis, &by));
    match tp::put_head(&state.dynamo, table, team, &head, Some(&before)).await {
        Ok(()) => {
            forget(team);
            Ok(Json(tp::view(Some(&head), &basis)))
        }
        Err(tp::WriteError::Conflict) => Err((
            StatusCode::CONFLICT,
            Json(
                json!({"error": "Someone changed this plan just now. Look again.", "code": "plan_conflict"}),
            ),
        )),
        Err(tp::WriteError::Store(e)) => {
            warn!(error = %e, "Plan head not saved");
            Err(refuse(
                StatusCode::INTERNAL_SERVER_ERROR,
                "That couldn't be saved. Try again.",
            ))
        }
    }
}

#[cfg(test)]
mod tests;
