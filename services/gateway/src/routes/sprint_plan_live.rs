//! Sprint planning's routes, table and writers (the model is `sprint_plan`).
//!
//! - `GET /api/navigator/plan`: the sprint and the backlog with each ticket's
//!   assignee, points, priority and sprint, the people a ticket can go to,
//!   the sprints a move can name, and the newest change set (`sprint_get`).
//! - `POST /api/navigator/changes`: a preview of typed changes; saves nothing
//!   (`sprint_propose`).
//! - `POST /api/navigator/changes/:id/apply`: saves a preview, all or nothing
//!   (`sprint_apply`).
//! - `GET /api/navigator/change-sets/latest`: Navigator's banner.
//! - `POST /api/navigator/change-sets/:id/undo` (`sprint_undo`),
//!   `.../send` ("Send sprint changes to Jira"), `.../dismiss`.
//!
//! The MCP tools are requests to these routes, through the same router and
//! role checks as the page (`mcp_server.rs`).

use std::collections::BTreeMap;
use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::{
    extract::{Extension, Path, Query, State},
    http::StatusCode,
    Json,
};
use serde::Deserialize;
use serde_json::{json, Value};
use tracing::warn;

use super::chat_work_tickets::JiraApp;
use super::foryou_link::user_of;
use super::sprint_plan::{
    self as model, Applier, ChangeSet, Ctx, IssueNow, PlanError, Preview, Store, WriteError,
    Writers,
};
use crate::behind::on_heap;
use crate::mcp_server::McpCaller;
use crate::models::Claims;
use crate::permissions::{self, Access};
use crate::AppState;

type Refusal = (StatusCode, Json<Value>);

fn refuse(code: StatusCode, msg: &str) -> Refusal {
    (code, Json(json!({ "error": msg })))
}

fn refusal(e: PlanError) -> Refusal {
    match e {
        PlanError::NotFound(m) => refuse(StatusCode::NOT_FOUND, &m),
        PlanError::Forbidden(m) => refuse(StatusCode::FORBIDDEN, &m),
        PlanError::Gone(m) => refuse(StatusCode::GONE, &m),
        PlanError::Conflict(m) => refuse(StatusCode::CONFLICT, &m),
        PlanError::Store(e) => {
            warn!(error = %e, "Sprint plan: not saved");
            refuse(
                StatusCode::INTERNAL_SERVER_ERROR,
                "That couldn't be saved. Try again.",
            )
        }
    }
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

fn page() -> String {
    format!("{}/navigator", common::public_urls::app_url_from_env())
}

// ── The table ───────────────────────────────────────────────────────────────

const PREVIEW_PREFIX: &str = "SPRINTPLAN#PREVIEW#";
const SET_PREFIX: &str = "SPRINTPLAN#SET#";
const LATEST_SK: &str = "SPRINTPLAN#LATEST";
/// How long a change set is kept (who changed what).
const SET_DAYS: i64 = 90;

/// Previews and change sets on the settings table, one team.
pub struct DynamoStore<'a> {
    pub state: &'a AppState,
    pub team: &'a str,
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

impl DynamoStore<'_> {
    async fn doc<T: serde::de::DeserializeOwned>(&self, sk: &str) -> Option<(T, Option<String>)> {
        let out = self
            .state
            .dynamo
            .get_item()
            .table_name(&self.state.config.settings_table_name)
            .key("pk", s(self.team))
            .key("sk", s(sk))
            .consistent_read(true)
            .send()
            .await
            .ok()?
            .item?;
        let doc = out.get("doc")?.as_s().ok()?;
        let applied = out.get("applied_set").and_then(|v| v.as_s().ok()).cloned();
        Some((serde_json::from_str(doc).ok()?, applied))
    }

    async fn put_doc(&self, sk: &str, doc: String, ttl: i64) -> Result<(), String> {
        self.state
            .dynamo
            .put_item()
            .table_name(&self.state.config.settings_table_name)
            .item("pk", s(self.team))
            .item("sk", s(sk))
            .item("doc", AttributeValue::S(doc))
            .item("ttl", AttributeValue::N(ttl.to_string()))
            .send()
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
    }
}

#[async_trait::async_trait]
impl Store for DynamoStore<'_> {
    async fn put_preview(&self, p: &Preview) -> Result<(), String> {
        let doc = serde_json::to_string(p).map_err(|e| e.to_string())?;
        self.put_doc(
            &format!("{PREVIEW_PREFIX}{}", p.id),
            doc,
            p.expires_at + 86_400,
        )
        .await
    }

    async fn preview(&self, id: &str) -> Option<Preview> {
        let (mut p, applied): (Preview, _) = self.doc(&format!("{PREVIEW_PREFIX}{id}")).await?;
        if let Some(a) = applied {
            p.applied_set = a;
        }
        Some(p)
    }

    async fn claim_preview(&self, id: &str, set_id: &str) -> Result<bool, String> {
        let r = self
            .state
            .dynamo
            .update_item()
            .table_name(&self.state.config.settings_table_name)
            .key("pk", s(self.team))
            .key("sk", s(&format!("{PREVIEW_PREFIX}{id}")))
            .update_expression("SET applied_set = :s")
            .condition_expression("attribute_exists(sk) AND attribute_not_exists(applied_set)")
            .expression_attribute_values(":s", s(set_id))
            .send()
            .await;
        match r {
            Ok(_) => Ok(true),
            Err(e)
                if e.as_service_error()
                    .is_some_and(|x| x.is_conditional_check_failed_exception()) =>
            {
                Ok(false)
            }
            Err(e) => Err(e.to_string()),
        }
    }

    async fn put_set(&self, set: &ChangeSet) -> Result<(), String> {
        let doc = serde_json::to_string(set).map_err(|e| e.to_string())?;
        let ttl = set.at + SET_DAYS * 86_400;
        self.put_doc(&format!("{SET_PREFIX}{}", set.id), doc, ttl)
            .await?;
        // The newest set is the one the banner shows: a set becomes it when
        // it is saved. Undoing, sending or dismissing an older one never
        // puts it back on top, and a failed save is kept for the record only.
        let new =
            set.state == "applied" && set.undone_at == 0 && set.sent_at == 0 && !set.dismissed;
        if new {
            self.state
                .dynamo
                .put_item()
                .table_name(&self.state.config.settings_table_name)
                .item("pk", s(self.team))
                .item("sk", s(LATEST_SK))
                .item("set_id", s(&set.id))
                .item("ttl", AttributeValue::N(ttl.to_string()))
                .send()
                .await
                .map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    async fn set(&self, id: &str) -> Option<ChangeSet> {
        self.doc::<ChangeSet>(&format!("{SET_PREFIX}{id}"))
            .await
            .map(|(s, _)| s)
    }

    async fn latest(&self) -> Option<ChangeSet> {
        let out = self
            .state
            .dynamo
            .get_item()
            .table_name(&self.state.config.settings_table_name)
            .key("pk", s(self.team))
            .key("sk", s(LATEST_SK))
            .send()
            .await
            .ok()?
            .item?;
        let id = out.get("set_id")?.as_s().ok()?.clone();
        self.set(&id).await
    }
}

// ── Jira, through the Jira app ─────────────────────────────────────────────

/// One issue edit through the Jira app's issues trigger (`edit`): `set` the
/// fields, if they are still `expect`. Only assignee, priority, points and
/// sprint, which the app's `write:jira-work` scope covers.
pub async fn ask_edit(
    http: &dyn common::mcp_remote::http::Http,
    app: &JiraApp,
    key: &str,
    set: &Value,
    expect: &Value,
) -> Result<(), WriteError> {
    use common::mcp_remote::http::{HttpRequest, Limit};
    let body = edit_body(app, key, set, expect);
    let r = http
        .send(HttpRequest::json(&app.issues_url, &body, Limit::Metadata))
        .await
        .map_err(|e| WriteError::Refused(format!("Jira couldn't be reached ({e})")))?;
    if r.status != 200 {
        return Err(WriteError::Refused(format!(
            "Jira's app answered {}",
            r.status
        )));
    }
    let v = r.json().unwrap_or(Value::Null);
    let edit = &v["edit"];
    if !edit.is_object() {
        return Err(WriteError::Refused(
            "your Jira site runs an older CoderHelm app. An Atlassian site admin updates it".into(),
        ));
    }
    if edit["ok"] == true {
        return Ok(());
    }
    let why = edit["why"]
        .as_str()
        .unwrap_or("Jira refused it")
        .to_string();
    if edit["changed"].as_array().is_some_and(|c| !c.is_empty()) {
        Err(WriteError::Changed(why))
    } else if matches!(edit["status"].as_u64(), Some(401 | 403)) {
        Err(WriteError::Refused(format!("Jira didn't allow it ({why})")))
    } else {
        Err(WriteError::Refused(why))
    }
}

/// What `ask_edit` sends: the shared secret and the edit, typed fields only.
pub fn edit_body(app: &JiraApp, key: &str, set: &Value, expect: &Value) -> Value {
    let only = |v: &Value| -> Value {
        let mut out = serde_json::Map::new();
        if let Some(o) = v.as_object() {
            for (k, x) in o {
                if matches!(k.as_str(), "assignee" | "priority" | "points" | "sprint") {
                    out.insert(k.clone(), x.clone());
                }
            }
        }
        Value::Object(out)
    };
    json!({
        "forge_secret": app.secret,
        "edit": { "key": key, "set": only(set), "expect": only(expect) },
    })
}

/// What the Jira app's plan read answered.
#[derive(Debug, Clone, Default)]
pub struct PlanRead {
    pub issues: Vec<Value>,
    pub backlog: Vec<Value>,
    pub sprints: Vec<Value>,
    pub priorities: Vec<String>,
    pub points_field: bool,
    pub sprint_field: bool,
}

/// The Jira app's plan read: fields for `keys`, and the `projects`' backlog.
pub async fn ask_plan_read(
    http: &dyn common::mcp_remote::http::Http,
    app: &JiraApp,
    keys: &[String],
    projects: &[String],
    backlog: bool,
) -> Result<PlanRead, String> {
    use common::mcp_remote::http::{HttpRequest, Limit};
    let body = json!({
        "forge_secret": app.secret,
        "plan_read": { "keys": keys, "projects": projects, "backlog": backlog },
    });
    let r = http
        .send(HttpRequest::json(&app.issues_url, &body, Limit::Metadata))
        .await
        .map_err(|e| format!("Jira couldn't be reached ({e})"))?;
    if r.status != 200 {
        return Err(format!("Jira's app answered {}", r.status));
    }
    let v = r.json().unwrap_or(Value::Null);
    let p = &v["plan_read"];
    if !p.is_object() {
        return Err("Your Jira site runs an older CoderHelm app that can't plan the sprint. An Atlassian site admin updates it.".into());
    }
    if p["ok"] != true {
        return Err(p["why"]
            .as_str()
            .unwrap_or("Jira refused the read")
            .to_string());
    }
    let list = |k: &str| p[k].as_array().cloned().unwrap_or_default();
    Ok(PlanRead {
        issues: list("issues"),
        backlog: list("backlog"),
        sprints: list("sprints"),
        priorities: p["priorities"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default(),
        points_field: p["fields"]["points"] == true,
        sprint_field: p["fields"]["sprint"] == true,
    })
}

/// A ticket from the plan read.
pub fn issue_now(v: &Value) -> IssueNow {
    let str_of = |k: &str| v[k].as_str().unwrap_or("").to_string();
    let opt = |k: &str| v[k].as_str().filter(|s| !s.is_empty()).map(str::to_string);
    IssueNow {
        title: str_of("summary"),
        assignee: opt("assignee_id"),
        assignee_name: str_of("assignee"),
        priority: opt("priority"),
        points: v["points"].as_f64(),
        sprint: v["sprint"]["id"].as_str().map(str::to_string),
        sprint_name: v["sprint"]["name"].as_str().unwrap_or("").to_string(),
    }
}

/// The context a preview is checked against, from the plan read and what
/// CoderHelm knows of the people (pure; tested).
pub fn ctx_of(
    read: &PlanRead,
    seen_people: &[(String, String)],
    caller: Option<&str>,
    caller_name: &str,
) -> Ctx {
    let mut ctx = Ctx {
        caller_account: caller.map(str::to_string),
        caller_name: caller_name.to_string(),
        priorities: read.priorities.clone(),
        points_field: read.points_field,
        sprint_field: read.sprint_field,
        ..Ctx::default()
    };
    for (a, n) in seen_people {
        if !a.is_empty() {
            ctx.people.insert(a.clone(), n.clone());
        }
    }
    for i in read.issues.iter().chain(read.backlog.iter()) {
        let Some(key) = i["key"].as_str() else {
            continue;
        };
        let now = issue_now(i);
        if let Some(a) = &now.assignee {
            ctx.people
                .entry(a.clone())
                .or_insert_with(|| now.assignee_name.clone());
        }
        ctx.issues.entry(key.to_string()).or_insert(now);
    }
    if let Some(c) = caller {
        ctx.people
            .entry(c.to_string())
            .or_insert_with(|| caller_name.to_string());
    }
    for sp in &read.sprints {
        if let Some(id) = sp["id"].as_str() {
            ctx.sprints.insert(
                id.to_string(),
                sp["name"].as_str().unwrap_or("").to_string(),
            );
        }
    }
    ctx
}

// ── The live writers, as the person ─────────────────────────────────────────

pub struct LiveWriters {
    pub state: Arc<AppState>,
    pub claims: Claims,
    pub app: JiraApp,
}

#[async_trait::async_trait]
impl Writers for LiveWriters {
    async fn jira_edit(&self, key: &str, set: &Value, expect: &Value) -> Result<(), WriteError> {
        let r = ask_edit(
            &common::mcp_remote::http::GuardedHttps,
            &self.app,
            key,
            set,
            expect,
        )
        .await;
        if r.is_ok() {
            super::course::forget_all(&self.state, &self.claims.team_id).await;
        }
        r
    }

    async fn add_order(
        &self,
        key: &str,
        after: &str,
        condition: Option<&str>,
    ) -> Result<String, String> {
        use common::course_model::{Condition, RuleKind};
        let body = super::course::RuleBody {
            subject_key: key.to_string(),
            kind: RuleKind::StartAfter,
            object_key: Some(after.to_string()),
            condition: match condition {
                Some("on_staging") => Some(Condition::OnStaging),
                Some("in_production") => Some(Condition::InProduction),
                _ => Some(Condition::Merged),
            },
            fallback_merged: false,
        };
        super::course::add_rule_value(&self.state, &self.claims, &body)
            .await
            .map(|v| v["id"].as_str().unwrap_or("").to_string())
            .map_err(|(_, Json(v))| words(&v))
    }

    async fn remove_order(&self, rule_id: &str) -> Result<(), String> {
        if rule_id.is_empty() {
            return Ok(());
        }
        super::course::remove_rule_value(&self.state, &self.claims, rule_id)
            .await
            .map(|_| ())
            .map_err(|(_, Json(v))| words(&v))
    }

    async fn give(&self, key: &str, run_where: Option<&str>) -> Result<String, String> {
        // From a plan, a give always drafts a plan first and waits for a
        // person's yes before any code.
        let body = super::foryou_give::GiveBody {
            key: key.to_string(),
            plan_first: true,
            start_after: None,
            start_now: false,
            run_where: run_where.map(str::to_string),
            plan_on: None,
        };
        super::foryou_give::give(
            State(self.state.clone()),
            Extension(self.claims.clone()),
            Json(body),
        )
        .await
        .map(|(_, Json(v))| v["message"].as_str().unwrap_or("").to_string())
        .map_err(|(_, Json(v))| words(&v))
    }

    async fn give_back(&self, key: &str) -> Result<(), String> {
        super::give_start::give_back(
            State(self.state.clone()),
            Extension(self.claims.clone()),
            Path(key.to_string()),
        )
        .await
        .map(|_| ())
        .map_err(|(_, Json(v))| words(&v))
    }

    async fn run_started(&self, key: &str) -> bool {
        matches!(
            super::give_start::run_of(&self.state, &self.claims.team_id, key).await,
            Ok(super::give_start::Where::Started { .. })
        )
    }
}

fn words(v: &Value) -> String {
    v["error"]
        .as_str()
        .or_else(|| v["message"].as_str())
        .unwrap_or("It was refused.")
        .to_string()
}

// ── Who is asking ──────────────────────────────────────────────────────────

fn allowed(claims: &Claims, handler: &str) -> bool {
    matches!(
        permissions::resolve_access(&claims.holder(), Some(handler)),
        Access::Allow { .. }
    )
}

async fn applier(state: &AppState, claims: &Claims, mcp: Option<&McpCaller>) -> Applier {
    let name = super::run_close::profile_name(state, claims)
        .await
        .unwrap_or_else(|| claims.email.clone());
    Applier {
        user: user_of(claims),
        name,
        source: if mcp.is_some() { "claude" } else { "navigator" }.into(),
        client: mcp.map(|c| c.grant.client_name.clone()).unwrap_or_default(),
    }
}

async fn jira(state: &AppState, team: &str) -> Result<JiraApp, Refusal> {
    let j = super::chat_work_tickets::load(state, team).await;
    let off = j.off_words().to_string();
    j.app.ok_or_else(|| refuse(StatusCode::CONFLICT, &off))
}

async fn projects(state: &AppState, team: &str, board: Option<&str>) -> Vec<String> {
    match board.map(str::trim).filter(|b| !b.is_empty()) {
        Some(b) => vec![b.to_string()],
        None => super::course::team_projects(state, team)
            .await
            .into_iter()
            .map(|(k, _)| k)
            .collect(),
    }
}

async fn seen_people(state: &AppState, team: &str) -> Vec<(String, String)> {
    super::foryou_link::seen_jira_users(state, team)
        .await
        .into_iter()
        .map(|u| (u.account_id, u.name))
        .collect()
}

// ── Routes ─────────────────────────────────────────────────────────────────

#[derive(Debug, Deserialize, Default)]
pub struct PlanQuery {
    pub board: Option<String>,
    pub sprint: Option<String>,
}

/// The planning fields of one ticket, as the tool and page read them.
fn ticket_line(i: &Value, nav: Option<&Value>) -> Value {
    let now = issue_now(i);
    json!({
        "key": i["key"],
        "title": now.title,
        "status": i["status"],
        "assignee": now.assignee.as_ref().map(|a| json!({"account_id": a, "name": now.assignee_name})),
        "points": now.points,
        "priority": now.priority,
        "sprint": now.sprint.as_ref().map(|id| json!({"id": id, "name": now.sprint_name})),
        "stage": nav.map(|n| n["stage"].clone()),
        "where": nav.map(|n| n["runs_on"].clone()),
        "waits_on": nav.map(|n| n["waits_on"].clone()),
        "run": nav.map(|n| n["run"].clone()),
    })
}

/// GET /api/navigator/plan
pub async fn plan(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<PlanQuery>,
) -> Result<Json<Value>, Refusal> {
    let team = claims.team_id.as_str();
    let app = jira(&state, team).await?;
    // The sprint as Navigator reads it (its order, stages and runs).
    let p = super::course::Params {
        board: q.board.clone(),
        sprint: q.sprint.clone(),
        view: Some("everyone".into()),
        refresh: None,
    };
    let nav = on_heap(|| super::course::overview_value(&state, &claims, &p)).await?;
    let items: Vec<Value> = nav["items"].as_array().cloned().unwrap_or_default();
    let keys: Vec<String> = items
        .iter()
        .filter_map(|i| i["key"].as_str().map(str::to_string))
        .take(model::MAX_CHANGES)
        .collect();
    let projects = projects(&state, team, q.board.as_deref()).await;
    let http = common::mcp_remote::http::GuardedHttps;
    let read = ask_plan_read(&http, &app, &keys, &projects, true)
        .await
        .map_err(|e| refuse(StatusCode::BAD_GATEWAY, &e))?;
    let by_key: BTreeMap<&str, &Value> = items
        .iter()
        .filter_map(|i| Some((i["key"].as_str()?, i)))
        .collect();
    let caller = crate::identity::proven_jira(&state, team, &user_of(&claims)).await;
    let ctx = ctx_of(
        &read,
        &seen_people(&state, team).await,
        caller.as_deref(),
        "",
    );
    let latest = DynamoStore {
        state: &state,
        team,
    }
    .latest()
    .await
    .filter(|s| !s.dismissed)
    .map(|s| model::set_view(&s, &page()));
    Ok(Json(json!({
        "board": nav["board"],
        "sprint": nav["sprint"],
        "forecast": nav["forecast"],
        "tickets": read.issues.iter().map(|i| ticket_line(i, i["key"].as_str().and_then(|k| by_key.get(k).copied()))).collect::<Vec<_>>(),
        "backlog": read.backlog.iter().map(|i| ticket_line(i, None)).collect::<Vec<_>>(),
        "people": ctx.people.iter().map(|(a, n)| json!({"account_id": a, "name": n})).collect::<Vec<_>>(),
        "sprints": read.sprints,
        "priorities": read.priorities,
        "points_field": read.points_field,
        "sprint_field": read.sprint_field,
        "you": caller,
        "rules": nav["rules"],
        "latest_change_set": latest,
        "change_kinds": "assign {key, to}, estimate {key, points}, priority {key, priority}, sprint {key, sprint: id or backlog}, give {key, where?: local or cloud}, order {key, after, condition?}",
        "page": page(),
    })))
}

#[derive(Debug, Deserialize)]
pub struct ProposeBody {
    pub changes: Vec<Value>,
}

/// POST /api/navigator/changes: a preview, saving nothing.
pub async fn propose(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<ProposeBody>,
) -> Result<Json<Value>, Refusal> {
    if claims.require_role(1).is_err() {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            "Your role can't plan the sprint.",
        ));
    }
    if body.changes.len() > model::MAX_CHANGES {
        return Err(refuse(
            StatusCode::BAD_REQUEST,
            &format!(
                "At most {} changes go in one preview; this had {}. Split them.",
                model::MAX_CHANGES,
                body.changes.len()
            ),
        ));
    }
    let team = claims.team_id.as_str();
    // Each change read first: what isn't typed is refused before Jira is asked.
    let mut keys: Vec<String> = Vec::new();
    for raw in &body.changes {
        let c = model::parse_change(raw).map_err(|m| refuse(StatusCode::BAD_REQUEST, &m))?;
        for k in [
            Some(c.key().to_string()),
            match &c {
                model::Change::Order { after, .. } => Some(after.clone()),
                _ => None,
            },
        ]
        .into_iter()
        .flatten()
        {
            if !keys.contains(&k) {
                keys.push(k);
            }
        }
    }
    let app = jira(&state, team).await?;
    let projects = projects(&state, team, None).await;
    let http = common::mcp_remote::http::GuardedHttps;
    let read = ask_plan_read(&http, &app, &keys, &projects, false)
        .await
        .map_err(|e| refuse(StatusCode::BAD_GATEWAY, &e))?;
    let caller = crate::identity::proven_jira(&state, team, &user_of(&claims)).await;
    let who = applier(&state, &claims, None).await;
    let mut ctx = ctx_of(
        &read,
        &seen_people(&state, team).await,
        caller.as_deref(),
        &who.name,
    );
    ctx.may_give = allowed(&claims, "foryou_give::give");
    ctx.may_order = allowed(&claims, "course::add_rule");
    let entries =
        model::plan(&body.changes, &ctx).map_err(|m| refuse(StatusCode::BAD_REQUEST, &m))?;
    let p = model::new_preview(entries, &who.user, &who.name, now());
    DynamoStore {
        state: &state,
        team,
    }
    .put_preview(&p)
    .await
    .map_err(|e| refusal(PlanError::Store(e)))?;
    Ok(Json(model::preview_view(&p)))
}

/// POST /api/navigator/changes/:id/apply
pub async fn apply(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    mcp: Option<Extension<McpCaller>>,
    Path(id): Path<String>,
) -> Result<Json<Value>, Refusal> {
    if claims.require_role(1).is_err() {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            "Your role can't plan the sprint.",
        ));
    }
    let team = claims.team_id.as_str();
    let store = DynamoStore {
        state: &state,
        team,
    };
    // Applying the same preview again answers what it became, uncounted.
    if let Some(p) = store.preview(&id).await {
        if !p.applied_set.is_empty() {
            if let Some(set) = store.set(&p.applied_set).await {
                return Ok(Json(model::set_view(&set, &page())));
            }
        }
    }
    if crate::middleware::rate_limit::allow_shared(
        &state,
        "sprint_apply",
        team,
        model::APPLIES_PER_MINUTE,
        60,
    )
    .await
    .is_err()
    {
        return Err(refuse(
            StatusCode::TOO_MANY_REQUESTS,
            "At most 5 sprint plans are saved a minute. Try again in a minute.",
        ));
    }
    let app = jira(&state, team).await?;
    let who = applier(&state, &claims, mcp.as_ref().map(|Extension(c)| c)).await;
    let w = LiveWriters {
        state: state.clone(),
        claims: claims.clone(),
        app,
    };
    let set = model::apply(&store, &w, &id, &who, now())
        .await
        .map_err(refusal)?;
    super::course::forget_all(&state, team).await;
    let mut view = model::set_view(&set, &page());
    if set.state == "failed" {
        // Nothing was kept: said as a refusal, with every change's state.
        view["error"] = json!(set.note);
        return Err((StatusCode::CONFLICT, Json(view)));
    }
    Ok(Json(view))
}

/// GET /api/navigator/change-sets/latest: the banner, unless dismissed.
pub async fn latest(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, Refusal> {
    let set = DynamoStore {
        state: &state,
        team: &claims.team_id,
    }
    .latest()
    .await
    .filter(|s| !s.dismissed);
    Ok(Json(json!({
        "change_set": set.map(|s| model::set_view(&s, &page())),
    })))
}

/// POST /api/navigator/change-sets/:id/undo
pub async fn undo(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    mcp: Option<Extension<McpCaller>>,
    Path(id): Path<String>,
) -> Result<Json<Value>, Refusal> {
    if claims.require_role(1).is_err() {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            "Your role can't plan the sprint.",
        ));
    }
    let team = claims.team_id.as_str();
    let app = jira(&state, team).await?;
    let who = applier(&state, &claims, mcp.as_ref().map(|Extension(c)| c)).await;
    let w = LiveWriters {
        state: state.clone(),
        claims: claims.clone(),
        app,
    };
    let store = DynamoStore {
        state: &state,
        team,
    };
    let set = model::undo(&store, &w, &id, &who, now())
        .await
        .map_err(refusal)?;
    super::course::forget_all(&state, team).await;
    Ok(Json(model::set_view(&set, &page())))
}

/// POST /api/navigator/change-sets/:id/send: "Send sprint changes to Jira".
pub async fn send(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
) -> Result<Json<Value>, Refusal> {
    if claims.require_role(1).is_err() {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            "Your role can't plan the sprint.",
        ));
    }
    let team = claims.team_id.as_str();
    if crate::identity::proven_jira(&state, team, &user_of(&claims))
        .await
        .is_none()
    {
        return Err(refuse(
            StatusCode::CONFLICT,
            "Link your Jira account to CoderHelm first (Connect Jira on the For you page): sprint changes are sent for a person Jira knows.",
        ));
    }
    let app = jira(&state, team).await?;
    let site = app.site.clone();
    let who = applier(&state, &claims, None).await;
    let w = LiveWriters {
        state: state.clone(),
        claims: claims.clone(),
        app,
    };
    let store = DynamoStore {
        state: &state,
        team,
    };
    let set = model::send(&store, &w, &id, &who, &site, now())
        .await
        .map_err(refusal)?;
    super::course::forget_all(&state, team).await;
    Ok(Json(model::set_view(&set, &page())))
}

/// POST /api/navigator/change-sets/:id/dismiss: the banner goes until the
/// next change set.
pub async fn dismiss(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
) -> Result<Json<Value>, Refusal> {
    if claims.require_role(1).is_err() {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            "Your role can't plan the sprint.",
        ));
    }
    let store = DynamoStore {
        state: &state,
        team: &claims.team_id,
    };
    let Some(mut set) = store.set(&id).await else {
        return Err(refuse(
            StatusCode::NOT_FOUND,
            "That change set isn't there.",
        ));
    };
    set.dismissed = true;
    store
        .put_set(&set)
        .await
        .map_err(|e| refusal(PlanError::Store(e)))?;
    Ok(Json(json!({"dismissed": id})))
}

#[cfg(test)]
#[path = "sprint_plan_live_tests.rs"]
mod tests;
