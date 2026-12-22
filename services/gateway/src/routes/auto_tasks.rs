//! Tasks that start by themselves (`common::auto_tasks`): the pages' API, the
//! signed webhook that starts one, and the events on GitHub and from alerts
//! that do.
//!
//! Everyone on the team sees the tasks and what they started. Whoever may
//! start runs sets up tasks of their own; only the owner changes one, turns
//! it on or sees its webhook's secret (once), because it runs with their
//! permissions. An admin may turn off or delete anyone's, and holds the
//! team's switch.

use std::sync::Arc;

use axum::{
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    Extension, Json,
};
use common::auto_tasks::{self as at, AutoTask, Event, EventKind, Trigger};
use common::plugins::kv::{Dynamo, Expect, KvError};
use common::start_work::{self as sw, Origin, Outcome};
use common::webhooks::{endpoint, sign};
use serde::Deserialize;
use serde_json::{json, Value};
use tracing::{error, info, warn};

use super::roles::{self, AuditEntry};
use super::start_work::{kit, refused, Refused};
use crate::models::{Claims, WorkerMessage};
use crate::AppState;

type Reply = Result<Json<Value>, Refused>;

fn fail(status: StatusCode, message: &str) -> Refused {
    (status, Json(json!({ "error": message })))
}

fn internal(context: &str, e: impl std::fmt::Display) -> Refused {
    error!(error = %e, "{context}");
    fail(
        StatusCode::INTERNAL_SERVER_ERROR,
        "Something went wrong on our side. Try again.",
    )
}

fn changed() -> Refused {
    fail(
        StatusCode::CONFLICT,
        "The task changed meanwhile. Open it again.",
    )
}

fn kv(state: &AppState) -> Dynamo {
    Dynamo {
        client: state.dynamo.clone(),
        table: state.config.settings_table_name.clone(),
    }
}

fn kms(state: &AppState) -> common::mcp_credentials::Kms<'_> {
    common::mcp_credentials::Kms {
        client: &state.kms,
        key_id: &state.config.secrets_key_id,
    }
}

fn is_admin(claims: &Claims) -> bool {
    claims.role_level() >= 3
}

/// The address a team's system calls for a task.
pub fn hook_url(hook: &str) -> String {
    format!(
        "{}/webhooks/tasks/{hook}",
        common::public_urls::api_url_from_env()
    )
}

/// A task as this person sees it: a webhook's address is its owner's and
/// admins' to see.
fn view(t: &AutoTask, claims: &Claims) -> Value {
    let mine = t.owner == claims.sub;
    let mut v = at::view(t, chrono::Utc::now());
    if let Some(o) = v.as_object_mut() {
        o.remove("hook");
        o.insert("mine".into(), json!(mine));
        o.insert("can_stop".into(), json!(mine || is_admin(claims)));
        if !t.hook.is_empty() && (mine || is_admin(claims)) {
            o.insert("hook_url".into(), json!(hook_url(&t.hook)));
        }
    }
    v
}

async fn audit(
    state: &AppState,
    claims: &Claims,
    action: &str,
    t: &AutoTask,
    detail: String,
) -> Result<(), Refused> {
    roles::record(
        state,
        claims,
        AuditEntry {
            action,
            role_id: &t.id,
            role_name: &t.name,
            detail,
        },
    )
    .await
}

async fn load(state: &AppState, claims: &Claims, id: &str) -> Result<(AutoTask, u64), Refused> {
    at::get(&kv(state), &claims.team_id, id)
        .await
        .map_err(|e| internal("An automatic task wasn't read", e))?
        .ok_or_else(|| fail(StatusCode::NOT_FOUND, "That task doesn't exist."))
}

fn owner_only(t: &AutoTask, claims: &Claims) -> Result<(), Refused> {
    if t.owner == claims.sub {
        return Ok(());
    }
    Err(fail(
        StatusCode::FORBIDDEN,
        "Only the person whose task it is can change it, because it runs with their permissions.",
    ))
}

fn owner_or_admin(t: &AutoTask, claims: &Claims) -> Result<(), Refused> {
    if t.owner == claims.sub || is_admin(claims) {
        return Ok(());
    }
    Err(fail(
        StatusCode::FORBIDDEN,
        "Only the task's owner or an admin can do that.",
    ))
}

async fn save(state: &AppState, team: &str, t: &AutoTask, expect: Expect) -> Result<(), Refused> {
    match at::put(&kv(state), team, t, expect).await {
        Ok(_) => Ok(()),
        Err(KvError::Conflict) => Err(changed()),
        Err(e) => Err(internal("An automatic task wasn't saved", e)),
    }
}

async fn sync(state: &AppState, team: &str, t: &AutoTask) -> Result<(), Refused> {
    at::sync_schedule(&super::skill_runs::scheduler(state), team, t)
        .await
        .map_err(|e| internal("An automatic task's schedule wasn't set", e))
}

/// GET /api/auto-tasks
pub async fn list(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Reply {
    let kv = kv(&state);
    let team = claims.team_id.as_str();
    let (all, switch) = tokio::join!(at::list(&kv, team), at::switch(&kv, team));
    let all = all.map_err(|e| internal("Automatic tasks weren't read", e))?;
    let switch = switch.map_err(|e| internal("The switch wasn't read", e))?;
    let last = futures::future::join_all(all.iter().map(|t| at::history(&kv, team, &t.id))).await;
    let tasks: Vec<Value> = all
        .iter()
        .zip(last)
        .map(|(t, h)| {
            let mut v = view(t, &claims);
            v["last"] = json!(h.ok().and_then(|h| h.into_iter().next()));
            v
        })
        .collect();
    Ok(Json(json!({
        "on": switch.on,
        "switched_by": switch.by,
        "can_switch": is_admin(&claims),
        "can_create": claims.holder().holds("start_runs"),
        "tasks": tasks,
    })))
}

#[derive(Deserialize)]
pub struct OnBody {
    on: bool,
}

/// PUT /api/auto-tasks/switch: whether the team's tasks may start runs at
/// all.
pub async fn set_switch(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<OnBody>,
) -> Reply {
    if let Err(c) = claims.require_role(3) {
        return Err(fail(c, "Only admins can turn automatic tasks on or off."));
    }
    roles::record(
        &state,
        &claims,
        AuditEntry {
            action: "auto_tasks_switched",
            role_id: "",
            role_name: "Automatic tasks",
            detail: if body.on { "On" } else { "Off" }.into(),
        },
    )
    .await?;
    let s = at::Switch {
        on: body.on,
        by: claims.display_name(),
        at: chrono::Utc::now().to_rfc3339(),
    };
    at::set_switch(&kv(&state), &claims.team_id, &s)
        .await
        .map_err(|e| internal("The switch wasn't saved", e))?;
    Ok(Json(json!({ "on": s.on, "switched_by": s.by })))
}

/// What a person sets on a task. Everything else on the record is
/// CoderHelm's.
#[derive(Deserialize)]
pub struct TaskBody {
    name: String,
    text: String,
    repo: String,
    #[serde(default)]
    plan_first: bool,
    #[serde(default)]
    cloud: bool,
    trigger: Trigger,
    #[serde(default)]
    per_day: Option<u32>,
}

/// `body` on `base`, checked: its words, and that its owner may start work
/// in the repository now.
async fn from_body(
    state: &AppState,
    team: &str,
    body: TaskBody,
    base: AutoTask,
) -> Result<AutoTask, Refused> {
    let mut t = AutoTask {
        name: body.name,
        text: body.text,
        repo: body.repo,
        plan_first: body.plan_first,
        cloud: body.cloud,
        trigger: body.trigger,
        per_day: body.per_day.unwrap_or(base.per_day),
        updated_at: chrono::Utc::now().to_rfc3339(),
        ..base
    };
    at::validate(&mut t).map_err(|e| fail(StatusCode::BAD_REQUEST, &e))?;
    let kit = kit(state, team).await;
    let w = kit.world();
    sw::may_start(&w, team, &t.owner, &t.repo)
        .await
        .map_err(refused)?;
    // What happens in a repository is only for someone who may start work there.
    if let Trigger::Event { repo, .. } = &t.trigger {
        if !repo.is_empty() && !repo.eq_ignore_ascii_case(&t.repo) {
            sw::may_start(&w, team, &t.owner, repo)
                .await
                .map_err(refused)?;
        }
    }
    Ok(t)
}

/// Gives a webhook task its address and a new secret, which comes back in
/// the clear once; takes them from any other.
async fn hook_for(
    state: &AppState,
    team: &str,
    t: &mut AutoTask,
    rotate: bool,
) -> Result<Option<String>, Refused> {
    if t.trigger != Trigger::Webhook {
        t.hook.clear();
        t.secret_sealed.clear();
        t.secret_hint.clear();
        return Ok(None);
    }
    if !t.secret_sealed.is_empty() && !rotate {
        return Ok(None);
    }
    if t.hook.is_empty() {
        t.hook = at::new_hook();
        at::put_hook(&kv(state), &t.hook, team, &t.id)
            .await
            .map_err(|e| internal("A webhook's address wasn't kept", e))?;
    }
    let (secret, sealed) = endpoint::fresh_secret(&kms(state), team, &t.id)
        .await
        .map_err(|e| internal("A webhook's secret wasn't sealed", e))?;
    t.secret_hint = sign::hint(&secret);
    t.secret_sealed = sealed;
    Ok(Some(secret))
}

fn answer(t: &AutoTask, claims: &Claims, secret: Option<String>) -> Value {
    let mut v = json!({ "task": view(t, claims) });
    if let Some(s) = secret {
        v["secret"] = json!(s);
    }
    v
}

/// POST /api/auto-tasks: a new task, off until its owner turns it on.
pub async fn create(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<TaskBody>,
) -> Reply {
    if claims.require_role(1).is_err() {
        return Err(refused(sw::Refusal::RoleCantStart));
    }
    let team = claims.team_id.as_str();
    let have = at::list(&kv(&state), team)
        .await
        .map_err(|e| internal("Automatic tasks weren't read", e))?;
    if have.len() >= at::MAX_TASKS {
        return Err(fail(
            StatusCode::CONFLICT,
            &format!("A team keeps at most {} automatic tasks.", at::MAX_TASKS),
        ));
    }
    let now = chrono::Utc::now().to_rfc3339();
    let base = AutoTask {
        id: ulid::Ulid::new().to_string(),
        name: String::new(),
        text: String::new(),
        repo: String::new(),
        plan_first: false,
        cloud: false,
        trigger: Trigger::Webhook,
        per_day: at::DEFAULT_PER_DAY,
        on: false,
        owner: claims.sub.clone(),
        owner_name: claims.display_name(),
        created_at: now.clone(),
        updated_at: now,
        on_at: String::new(),
        off_why: String::new(),
        day: String::new(),
        day_starts: 0,
        hook: String::new(),
        secret_sealed: String::new(),
        secret_hint: String::new(),
    };
    let mut t = from_body(&state, team, body, base).await?;
    audit(&state, &claims, "auto_task_created", &t, about(&t)).await?;
    let secret = hook_for(&state, team, &mut t, false).await?;
    save(&state, team, &t, Expect::Absent).await?;
    info!(team, task = %t.id, "Automatic task created");
    Ok(Json(answer(&t, &claims, secret)))
}

/// What a task does, for the audit log.
fn about(t: &AutoTask) -> String {
    format!(
        "{} task in {}, at most {} runs a day",
        t.trigger.source(),
        t.repo,
        t.per_day
    )
}

/// PUT /api/auto-tasks/:id
pub async fn update(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
    Json(body): Json<TaskBody>,
) -> Reply {
    if claims.require_role(1).is_err() {
        return Err(refused(sw::Refusal::RoleCantStart));
    }
    let team = claims.team_id.as_str();
    let (old, rev) = load(&state, &claims, &id).await?;
    owner_only(&old, &claims)?;
    let mut t = from_body(&state, team, body, old).await?;
    audit(&state, &claims, "auto_task_changed", &t, about(&t)).await?;
    let secret = hook_for(&state, team, &mut t, false).await?;
    save(&state, team, &t, Expect::Rev(rev)).await?;
    sync(&state, team, &t).await?;
    Ok(Json(answer(&t, &claims, secret)))
}

/// POST /api/auto-tasks/:id/on: turned on by its owner, off by its owner or
/// an admin.
pub async fn set_on(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
    Json(body): Json<OnBody>,
) -> Reply {
    if claims.require_role(1).is_err() {
        return Err(refused(sw::Refusal::RoleCantStart));
    }
    let team = claims.team_id.as_str();
    let (mut t, rev) = load(&state, &claims, &id).await?;
    if body.on {
        owner_only(&t, &claims)?;
        let kit = kit(&state, team).await;
        sw::may_start(&kit.world(), team, &t.owner, &t.repo)
            .await
            .map_err(refused)?;
    } else {
        owner_or_admin(&t, &claims)?;
    }
    if t.on != body.on {
        let action = if body.on {
            "auto_task_on"
        } else {
            "auto_task_off"
        };
        audit(&state, &claims, action, &t, about(&t)).await?;
        t.on = body.on;
        t.off_why.clear();
        if body.on {
            t.on_at = chrono::Utc::now().to_rfc3339();
        }
        save(&state, team, &t, Expect::Rev(rev)).await?;
    }
    // Set again even when nothing changed: a schedule that didn't take
    // before does now.
    sync(&state, team, &t).await?;
    Ok(Json(answer(&t, &claims, None)))
}

/// DELETE /api/auto-tasks/:id. The runs it started stay.
pub async fn remove(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
) -> Reply {
    if claims.require_role(1).is_err() {
        return Err(refused(sw::Refusal::RoleCantStart));
    }
    let team = claims.team_id.as_str();
    let (mut t, _) = load(&state, &claims, &id).await?;
    owner_or_admin(&t, &claims)?;
    audit(&state, &claims, "auto_task_deleted", &t, about(&t)).await?;
    t.on = false;
    sync(&state, team, &t).await?;
    at::delete(&kv(&state), team, &t)
        .await
        .map_err(|e| internal("An automatic task wasn't deleted", e))?;
    Ok(Json(json!({ "ok": true })))
}

/// POST /api/auto-tasks/:id/secret: a new signing secret, shown once. The
/// old one stops at once.
pub async fn new_secret(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
) -> Reply {
    if claims.require_role(1).is_err() {
        return Err(refused(sw::Refusal::RoleCantStart));
    }
    let team = claims.team_id.as_str();
    let (mut t, rev) = load(&state, &claims, &id).await?;
    owner_only(&t, &claims)?;
    if t.trigger != Trigger::Webhook {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            "Only a task started by a webhook has a secret.",
        ));
    }
    audit(
        &state,
        &claims,
        "auto_task_secret",
        &t,
        "New signing secret".into(),
    )
    .await?;
    let secret = hook_for(&state, team, &mut t, true).await?;
    save(&state, team, &t, Expect::Rev(rev)).await?;
    Ok(Json(answer(&t, &claims, secret)))
}

#[derive(Deserialize, Default)]
pub struct TestBody {
    /// Also start a run that only writes the plan.
    #[serde(default)]
    plan: bool,
}

/// POST /api/auto-tasks/:id/test: every check a start makes, with nothing
/// started; with `plan`, a run that writes the plan and stops there.
pub async fn test(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
    Json(body): Json<TestBody>,
) -> Reply {
    if claims.require_role(1).is_err() {
        return Err(refused(sw::Refusal::RoleCantStart));
    }
    let team = claims.team_id.as_str();
    let (t, _) = load(&state, &claims, &id).await?;
    owner_only(&t, &claims)?;
    let kit = kit(&state, team).await;
    let w = kit.world();
    let now = chrono::Utc::now();
    if !body.plan {
        let checks = at::test(&w, team, &t, now)
            .await
            .map_err(|e| internal("An automatic task wasn't tested", e))?;
        return Ok(Json(json!({ "checks": checks })));
    }
    let f = at::Fire {
        team_id: team.into(),
        task_id: t.id.clone(),
        key: format!("test:{}", ulid::Ulid::new()),
        ..Default::default()
    };
    let mut ask = at::ask_of(team, &t, &f);
    ask.plan_first = true;
    // The person asked for this one, so it counts as theirs.
    ask.origin = Origin {
        source: "dashboard".into(),
        label: format!("Test of {}", t.name),
        ..Default::default()
    };
    match sw::start(&w, ask, now).await.map_err(refused)? {
        Outcome::Started(s) => Ok(Json(json!({ "run": s }))),
        Outcome::ChooseRepo(c) => Err(fail(StatusCode::CONFLICT, &c.why)),
    }
}

/// GET /api/auto-tasks/:id/history
pub async fn history(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
) -> Reply {
    load(&state, &claims, &id).await?;
    let mut all = at::history(&kv(&state), &claims.team_id, &id)
        .await
        .map_err(|e| internal("An automatic task's history wasn't read", e))?;
    for e in &mut all {
        e.key.clear();
    }
    Ok(Json(json!({ "history": all })))
}

// ── The signed webhook ──────────────────────────────────────────────────────

/// POST /webhooks/tasks/:hook: a signed call from the team's own system
/// starts the task. The body is background for the run (data).
pub async fn call(
    State(state): State<Arc<AppState>>,
    Path(hook): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Refused {
    let kv = kv(&state);
    let h = |k: &str| headers.get(k).and_then(|v| v.to_str().ok()).unwrap_or("");
    // One answer for a wrong address and a wrong signature.
    let no = || {
        fail(
            StatusCode::UNAUTHORIZED,
            "The address or the signature is wrong, or the timestamp is more than five minutes off.",
        )
    };
    let id = h(sign::ID_HEADER).to_string();
    if id.is_empty() || id.len() > 200 || h(sign::SIGNATURE_HEADER).is_empty() {
        return no();
    }
    let (team, t) = match at::hook_task(&kv, &hook).await {
        Ok(Some(x)) => x,
        Ok(None) => return no(),
        Err(e) => return internal("A webhook's task wasn't read", e),
    };
    let secret = match endpoint::open(&kms(&state), &team, &t.id, &t.secret_sealed).await {
        Ok(s) => s,
        Err(e) => return internal("A webhook's secret wasn't opened", e),
    };
    let now = chrono::Utc::now();
    if let Err(e) = sign::verify(
        &secret,
        &id,
        h(sign::TIMESTAMP_HEADER),
        h(sign::SIGNATURE_HEADER),
        &body,
        now.timestamp(),
    ) {
        warn!(team = %team, task = %t.id, why = ?e, "A webhook call didn't verify");
        return no();
    }
    let on = match at::switch(&kv, &team).await {
        Ok(s) => s.on && t.on,
        Err(e) => return internal("The switch wasn't read", e),
    };
    if !on {
        return fail(StatusCode::CONFLICT, "The task is off, so nothing started.");
    }
    match at::take_call(&kv, &hook, &id, now).await {
        Ok(at::Call::New) => {}
        Ok(at::Call::Repeat) => {
            return fail(
                StatusCode::CONFLICT,
                "This call was already received. Nothing more started.",
            )
        }
        Ok(at::Call::TooMany) => {
            return fail(
                StatusCode::TOO_MANY_REQUESTS,
                "Too many calls this minute. Try again in a minute.",
            )
        }
        Err(e) => return internal("A webhook call wasn't counted", e),
    }
    let f = at::webhook_fire(&team, &t, &id, &String::from_utf8_lossy(&body));
    if let Err(e) = super::local_runs::to_worker(&state, &WorkerMessage::AutoTask(f)).await {
        if let Err(e) = at::forget_call(&kv, &hook, &id).await {
            warn!(team = %team, task = %t.id, error = %e, "A webhook call that wasn't queued stays taken");
        }
        return internal("A webhook call wasn't queued", e);
    }
    (StatusCode::ACCEPTED, Json(json!({ "accepted": true })))
}

// ── Events ──────────────────────────────────────────────────────────────────

/// Sends the event to the tasks that wait for it. Best effort: what
/// CoderHelm does with the event otherwise never waits on this.
pub async fn on_event(state: &AppState, team: &str, e: Event) {
    let fires = match at::on_event(&kv(state), team, &e).await {
        Ok(f) => f,
        Err(err) => {
            warn!(team, error = %err, "Automatic tasks not read for an event");
            return;
        }
    };
    for f in fires {
        let task = f.task_id.clone();
        if let Err(err) = super::local_runs::to_worker(state, &WorkerMessage::AutoTask(f)).await {
            error!(team, task, error = %err, "An automatic task's event wasn't queued");
        }
    }
}

fn labels(of: &Value) -> Vec<String> {
    of["labels"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|l| l["name"].as_str().map(str::to_string))
        .collect()
}

fn text(v: &Value) -> String {
    v.as_str().unwrap_or("").to_string()
}

/// A label put on an issue, as an event. `None` for anything else, and for a
/// label CoderHelm put on itself: its own work never starts a task.
pub fn issue_labeled(payload: &Value, delivery: &str) -> Option<Event> {
    if payload["action"].as_str() != Some("labeled")
        || super::github_webhook::is_coderhelm_user(&payload["sender"])
    {
        return None;
    }
    let repo = payload["repository"]["full_name"].as_str()?;
    let issue = &payload["issue"];
    let n = issue["number"].as_u64()?;
    let label = payload["label"]["name"].as_str()?;
    Some(Event {
        kind: EventKind::IssueLabeled,
        repo: repo.into(),
        // The label put on now, never one that was there before.
        labels: vec![label.into()],
        title: text(&issue["title"]),
        body: text(&issue["body"]),
        author: text(&issue["user"]["login"]),
        by: text(&payload["sender"]["login"]),
        link: format!("https://github.com/{repo}/issues/{n}"),
        label: format!("Label {label} on {repo}#{n}"),
        key: format!("label:{delivery}"),
    })
}

/// A merged pull request, as an event.
pub fn pr_merged(payload: &Value) -> Option<Event> {
    let pr = &payload["pull_request"];
    if payload["action"].as_str() != Some("closed") || pr["merged"].as_bool() != Some(true) {
        return None;
    }
    let repo = payload["repository"]["full_name"].as_str()?;
    let n = pr["number"].as_u64()?;
    Some(Event {
        kind: EventKind::PrMerged,
        repo: repo.into(),
        labels: labels(pr),
        title: text(&pr["title"]),
        body: text(&pr["body"]),
        author: text(&pr["user"]["login"]),
        by: match text(&pr["merged_by"]["login"]) {
            who if who.is_empty() => text(&payload["sender"]["login"]),
            who => who,
        },
        link: format!("https://github.com/{repo}/pull/{n}"),
        label: format!("{repo}#{n} merged"),
        key: format!("merged:{repo}#{n}"),
    })
}

/// The tasks waiting for a merge, unless the pull request is one a task's
/// own run made: a task's work never starts another.
pub async fn on_merge(state: &AppState, team: &str, payload: &Value) {
    let Some(e) = pr_merged(payload) else { return };
    let kv = kv(state);
    // Read the run only when a task waits for this.
    match at::on_event(&kv, team, &e).await {
        Ok(f) if f.is_empty() => return,
        Ok(_) => {}
        Err(err) => {
            warn!(team, error = %err, "Automatic tasks not read for a merge");
            return;
        }
    }
    let (owner, name) = e.repo.split_once('/').unwrap_or(("", ""));
    let n = payload["pull_request"]["number"].as_u64().unwrap_or(0);
    let run = super::github_webhook::lookup_run_item_by_pr(state, team, owner, name, n).await;
    if run
        .and_then(|r| sw::origin_of(&r))
        .is_some_and(|o| !o.auto_task.is_empty())
    {
        info!(team, pr = %e.label, "A task's own pull request merged: it starts no task");
        return;
    }
    on_event(state, team, e).await;
}

/// Turns off the tasks of a member who was removed.
pub async fn end_for_member(state: &AppState, team: &str, user: &str) {
    match at::end_for_member(&kv(state), &super::skill_runs::scheduler(state), team, user).await {
        Ok(off) if off.is_empty() => {}
        Ok(off) => info!(
            team,
            user,
            tasks = off.len(),
            "A removed member's tasks turned off"
        ),
        // Each start checks the member again, so nothing starts either way.
        Err(e) => error!(team, user, error = %e, "A removed member's tasks not turned off"),
    }
}

#[cfg(test)]
#[path = "auto_tasks_tests.rs"]
mod tests;
