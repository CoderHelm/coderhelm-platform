//! CoderHelm in Slack and Microsoft Teams, both ways (`common::chat_apps`):
//! the settings page's routes, and where each sends what people write and
//! press.
//!
//! - [`events`], [`actions`]: public, signed by Slack over the raw body with
//!   the app's own signing secret. [`messages`]: public, with the Bot
//!   Framework's token for the team's own bot. What isn't for us is dropped,
//!   the rest is taken once by its event id and queued ([`turn`] does the
//!   work).
//! - [`status`] and below: under Settings, for admins ("Connect
//!   integrations"); every change is in the team's audit log.
//! - [`link`]: the trips to Slack or Microsoft and back, to add the app and
//!   to prove whose chat account it is.
//! - [`place`]: one team's chat, the same way for both.

pub mod caller;
pub mod link;
pub mod place;
pub mod slack_api;
pub mod teams_api;
pub mod turn;

#[cfg(test)]
mod flows;
#[cfg(test)]
mod flows_teams;

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use common::chat_apps::store::{self, AppSource, Channel, Conn, Secrets, Status};
use common::chat_apps::turn::{Turn, What};
use common::chat_apps::{slack, teams, Platform};
use common::plugins::kv;
use serde::Deserialize;
use serde_json::{json, Value};
use tracing::{error, info, warn};

use super::run_messages::{refuse, Refusal};
use crate::models::Claims;
use crate::AppState;
use place::{Chat, Place};
use slack_api::{Fail, Slack};
use teams_api::Teams;

const S: Platform = Platform::Slack;

pub fn kv(state: &AppState) -> kv::Dynamo {
    kv::Dynamo {
        client: state.dynamo.clone(),
        table: state.config.settings_table_name.clone(),
    }
}

pub fn cipher(state: &AppState) -> common::mcp_credentials::Kms<'_> {
    common::mcp_credentials::Kms {
        client: &state.kms,
        key_id: &state.config.secrets_key_id,
    }
}

pub fn slack_host(state: &AppState) -> &str {
    match state.config.slack_url.as_str() {
        "" => slack_api::HOST,
        u => u,
    }
}

pub fn teams_hosts(state: &AppState) -> teams_api::Hosts {
    teams_api::hosts(&state.config.teams_url)
}

fn api_url(state: &AppState) -> String {
    common::public_urls::api_url(&state.config.stage)
        .trim_end_matches('/')
        .to_string()
}

fn app_url(state: &AppState) -> String {
    common::public_urls::app_url(&state.config.stage)
        .trim_end_matches('/')
        .to_string()
}

/// The connection's keys. The app is the team's own, or the one this
/// deployment has registered.
pub async fn secrets(
    state: &AppState,
    team: &str,
    p: Platform,
    c: &Conn,
) -> Result<Secrets, String> {
    let mut s = if c.sealed.is_empty() {
        Secrets::default()
    } else {
        store::open(&cipher(state), team, p, &c.sealed).await?
    };
    if c.source == AppSource::Install {
        let app = install_app(state).ok_or("this deployment has no Slack app any more")?;
        s.client_secret = app.client_secret;
        s.signing_secret = app.signing_secret;
    }
    Ok(s)
}

/// The Slack app this deployment has registered.
pub struct InstallApp {
    pub app_id: String,
    pub client_id: String,
    pub client_secret: String,
    pub signing_secret: String,
}

pub fn install_app(state: &AppState) -> Option<InstallApp> {
    let get = |v: &Option<String>| {
        v.as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_string)
    };
    let s = &state.secrets;
    Some(InstallApp {
        app_id: get(&s.slack_app_id)?,
        client_id: get(&s.slack_client_id)?,
        client_secret: get(&s.slack_client_secret)?,
        signing_secret: get(&s.slack_signing_secret)?,
    })
}

/// The workspace's token, renewed first when the app rotates its tokens and
/// this one is about to end. A refresh token works once: the renewal is kept
/// only over the version it was read at, and whoever loses reads the
/// winner's.
pub async fn client<'a>(
    state: &'a AppState,
    team: &str,
    conn: &Conn,
    rev: u64,
) -> Result<Slack<'a>, Fail> {
    let later = |e: String| {
        warn!(error = %e, "Slack: the connection's keys weren't read");
        Fail::Later("keys_unreadable".into())
    };
    let s = secrets(state, team, S, conn).await.map_err(later)?;
    let slack = |token: String| Slack {
        http: &state.http,
        host: slack_host(state),
        token,
    };
    let now = chrono::Utc::now().timestamp();
    if s.refresh_token.is_empty() || s.expires_at - now > 600 {
        return Ok(slack(s.token));
    }
    let v = slack_api::token(
        &state.http,
        slack_host(state),
        (&conn.client_id, &s.client_secret),
        &[
            ("grant_type", "refresh_token".into()),
            ("refresh_token", s.refresh_token.clone()),
        ],
    )
    .await;
    let kv = kv(state);
    let v = match v {
        Ok(v) => v,
        Err(e) => {
            // Another call may have renewed it a moment ago.
            let newer = store::conn(&kv, team, S).await.ok().flatten();
            if let Some((c, r)) = newer.filter(|(_, r)| *r != rev) {
                let s = secrets(state, team, S, &c).await.map_err(later)?;
                info!(rev = r, "Slack: another call renewed the token");
                return Ok(slack(s.token));
            }
            return Err(e);
        }
    };
    let new = with_token(s, &v, now);
    let sealed = store::seal(&cipher(state), team, S, &new)
        .await
        .map_err(later)?;
    let c = Conn {
        sealed,
        ..conn.clone()
    };
    if let Err(e) = store::save_conn(&kv, team, S, &c, Some(rev)).await {
        // Both tokens work until they end; the next call renews again.
        warn!(error = %e.error, "Slack: the renewed token wasn't kept");
    }
    Ok(slack(new.token))
}

/// The team's bot, with a fresh token of its own.
async fn bot<'a>(state: &'a AppState, team: &str, conn: &Conn) -> Result<Teams<'a>, Fail> {
    let s = secrets(state, team, Platform::Teams, conn)
        .await
        .map_err(|e| {
            warn!(error = %e, "Teams: the connection's keys weren't read");
            Fail::Later("keys_unreadable".into())
        })?;
    let hosts = teams_hosts(state);
    let token = teams_api::bot_token(
        &state.http,
        &hosts,
        &conn.workspace,
        &conn.app_id,
        &s.client_secret,
    )
    .await?;
    Ok(Teams {
        http: &state.http,
        hosts,
        app: conn.app_id.clone(),
        tenant: conn.workspace.clone(),
        secret: s.client_secret,
        token,
    })
}

/// The connection, ready to be spoken to.
pub async fn open<'a>(
    state: &'a AppState,
    team: &str,
    p: Platform,
    conn: &'a Conn,
    rev: u64,
) -> Result<Place<'a>, Fail> {
    let chat = match p {
        Platform::Slack => Chat::Slack(client(state, team, conn, rev).await?),
        Platform::Teams => Chat::Teams(bot(state, team, conn).await?),
    };
    Ok(Place { conn, chat })
}

/// The app was added to a Teams team, taken out of it, or the team got
/// another name.
pub async fn set_group(state: &AppState, team: &str, what: &What) -> Result<(), String> {
    let What::Team {
        app,
        workspace,
        group,
        group_id,
        name,
        service_url,
        here,
    } = what
    else {
        return Ok(());
    };
    let kv = kv(state);
    for _ in 0..4 {
        let Some((mut c, rev)) = store::conn(&kv, team, Platform::Teams).await? else {
            return Ok(());
        };
        if c.app_id != *app || c.workspace != *workspace {
            return Ok(());
        }
        let before = c.groups.clone();
        if *here {
            let g = c.groups.entry(group.clone()).or_default();
            for (to, new) in [
                (&mut g.name, name),
                (&mut g.group_id, group_id),
                (&mut g.service_url, service_url),
            ] {
                if !new.is_empty() {
                    *to = new.clone();
                }
            }
        } else {
            c.groups.remove(group);
        }
        if c.groups == before {
            return Ok(());
        }
        match store::save_conn(&kv, team, Platform::Teams, &c, Some(rev)).await {
            Err(e) if e.code == common::plugins::code::STALE_VERSION => continue,
            r => return r.map_err(|e| e.error),
        }
    }
    Err("the connection kept changing".into())
}

/// The keys with what Slack's token answer gave.
fn with_token(mut s: Secrets, v: &Value, now: i64) -> Secrets {
    let get = |k: &str| v[k].as_str().unwrap_or("").to_string();
    s.token = get("access_token");
    s.refresh_token = get("refresh_token");
    s.expires_at = v["expires_in"].as_i64().map_or(0, |n| now + n);
    s
}

/// Marks the connection ended by the platform; its token is dropped. `at` is
/// when it ended, in seconds: a connection made after that is another one.
pub async fn mark_removed(
    state: &AppState,
    team: &str,
    p: Platform,
    app: &str,
    workspace: &str,
    at: Option<i64>,
) {
    let kv = kv(state);
    let Ok(Some((c, rev))) = store::conn(&kv, team, p).await else {
        return;
    };
    if c.app_id != app || c.workspace != workspace || c.status != Status::Connected {
        return;
    }
    if at.zip(c.made_at()).is_some_and(|(at, made)| at < made) {
        info!(
            team_id = team,
            platform = p.key(),
            "The chat ended an earlier connection; the one made since stays"
        );
        return;
    }
    let mut s = secrets(state, team, p, &c).await.unwrap_or_default();
    s.token.clear();
    s.refresh_token.clear();
    let sealed = store::seal(&cipher(state), team, p, &s)
        .await
        .unwrap_or_default();
    let c = Conn {
        status: Status::Removed,
        sealed,
        ..c
    };
    if let Err(e) = store::save_conn(&kv, team, p, &c, Some(rev)).await {
        warn!(error = %e.error, "Chat apps: an ended connection wasn't marked");
    }
    info!(
        team_id = team,
        platform = p.key(),
        "The chat ended the app's access"
    );
}

// ── What the chats send ────────────────────────────────────────────────────────

fn unverified() -> Response {
    (StatusCode::UNAUTHORIZED, "Not verified").into_response()
}

fn slack_header<'a>(h: &'a HeaderMap, k: &str) -> &'a str {
    h.get(k).and_then(|v| v.to_str().ok()).unwrap_or("")
}

/// A request that can't be Slack's by its headers is turned away with its
/// body unread.
fn can_be_slacks(h: &HeaderMap) -> bool {
    common::plugins::chat::slack_headers_fit(
        slack_header(h, "x-slack-request-timestamp"),
        slack_header(h, "x-slack-signature"),
        chrono::Utc::now().timestamp(),
    )
}

/// The team a signed request is for, when its app's secret signed it.
async fn signed(
    state: &AppState,
    headers: &HeaderMap,
    body: &[u8],
    named: &slack::Named,
) -> Option<(String, Conn)> {
    let (team, conn, _) = store::conn_for(&kv(state), S, &named.app, named.workspace()).await?;
    let s = match secrets(state, &team, S, &conn).await {
        Ok(s) => s,
        Err(e) => {
            warn!(team_id = %team, error = %e, "Slack: the signing secret wasn't read");
            return None;
        }
    };
    common::plugins::chat::verify_slack(
        &s.signing_secret,
        slack_header(headers, "x-slack-request-timestamp"),
        body,
        slack_header(headers, "x-slack-signature"),
        chrono::Utc::now().timestamp(),
    )
    .then_some((team, conn))
}

/// Takes the event once and queues it. A platform that gets no 200 sends it
/// again, so what couldn't be queued is given back.
async fn queue(state: &AppState, team: &str, p: Platform, what: What) -> Response {
    let table = &state.config.settings_table_name;
    let key = match &what {
        What::Said { from, .. } | What::Pressed { from, .. } if !from.event.is_empty() => {
            Some((from.workspace.clone(), from.event.clone()))
        }
        _ => None,
    };
    if let Some((ws, event)) = &key {
        match store::claim_event(&state.dynamo, table, team, p, ws, event).await {
            Ok(true) => {}
            Ok(false) => return StatusCode::OK.into_response(),
            Err(e) => {
                error!(error = %e, "Chat event not taken");
                return StatusCode::INTERNAL_SERVER_ERROR.into_response();
            }
        }
    }
    if send_turn(state, team, what).await {
        return StatusCode::OK.into_response();
    }
    if let Some((ws, event)) = &key {
        store::release_event(&state.dynamo, table, team, p, ws, event).await;
    }
    StatusCode::INTERNAL_SERVER_ERROR.into_response()
}

async fn send_turn(state: &AppState, team: &str, what: What) -> bool {
    let msg = common::messages::WorkerMessage::ChatTurn(Turn {
        team_id: team.to_string(),
        what,
        tries: 0,
    });
    let Ok(body) = serde_json::to_string(&msg) else {
        return false;
    };
    match state
        .sqs
        .send_message()
        .queue_url(&state.config.webhook_queue_url)
        .message_body(body)
        .send()
        .await
    {
        Ok(_) => true,
        Err(e) => {
            error!(error = %aws_sdk_sqs::error::DisplayErrorContext(&e), "Chat turn not queued");
            false
        }
    }
}

/// A run moved outside the chat (stopped on its page, its pull request
/// merged): its thread's message follows. Only a task's run has a thread.
pub async fn run_moved(state: &AppState, team: &str, ticket: &str, run: &str) {
    if state.config.webhook_queue_url.is_empty() || !common::chat_apps::may_have_a_thread(ticket) {
        return;
    }
    match store::thread_of_ticket(&kv(state), team, ticket).await {
        Ok(Some(_)) => {
            send_turn(
                state,
                team,
                What::Run {
                    ticket: ticket.into(),
                    run: run.into(),
                },
            )
            .await;
        }
        Ok(None) => {}
        Err(e) => warn!(error = %e, "Chat thread of a run not read"),
    }
}

/// POST /webhooks/slack/events
pub async fn events(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if !can_be_slacks(&headers) {
        return unverified();
    }
    let Ok(named) = serde_json::from_slice::<slack::Named>(&body) else {
        return unverified();
    };
    // Slack checks the address while the app is being made, before its
    // secret could be saved here. Its own word goes back and nothing else.
    if named.kind == "url_verification" {
        let word: String = named
            .challenge
            .chars()
            .filter(char::is_ascii_graphic)
            .take(200)
            .collect();
        return Json(json!({ "challenge": word })).into_response();
    }
    let Some((team, conn)) = signed(&state, &headers, &body, &named).await else {
        return unverified();
    };
    let Ok(v) = serde_json::from_slice::<Value>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let Some(what) = slack::event(&v, &conn.bot_user) else {
        return StatusCode::OK.into_response();
    };
    take(&state, &team, S, what).await
}

/// Queues what a chat sent. A reply nobody addressed to CoderHelm counts
/// only in its own threads.
async fn take(state: &AppState, team: &str, p: Platform, what: What) -> Response {
    if let What::Said {
        from,
        mentioned: false,
        ..
    } = &what
    {
        let sk = store::thread_sk(p.key(), &from.workspace, &from.conversation, &from.root);
        match store::thread(&kv(state), team, &sk).await {
            Ok(Some(_)) => {}
            Ok(None) => return StatusCode::OK.into_response(),
            Err(e) => {
                warn!(error = %e, "Chat thread not read");
                return StatusCode::INTERNAL_SERVER_ERROR.into_response();
            }
        }
    }
    queue(state, team, p, what).await
}

/// POST /webhooks/slack/actions: a button or a pick.
pub async fn actions(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if !can_be_slacks(&headers) {
        return unverified();
    }
    let form = common::plugins::chat::slack_form(&String::from_utf8_lossy(&body));
    let payload = form.get("payload").map(String::as_str).unwrap_or("");
    let Ok(named) = serde_json::from_str::<slack::Named>(payload) else {
        return unverified();
    };
    let Some((team, _)) = signed(&state, &headers, &body, &named).await else {
        return unverified();
    };
    let Ok(v) = serde_json::from_str::<Value>(payload) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    match slack::press(&v) {
        Some(what) => take(&state, &team, S, what).await,
        // A link button, or an answer being written.
        None => StatusCode::OK.into_response(),
    }
}

/// POST /webhooks/teams/messages: everything Teams tells the team's bot.
pub async fn messages(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let p = Platform::Teams;
    let refuse = || (StatusCode::FORBIDDEN, "Not verified").into_response();
    let bearer = headers
        .get(header::AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("Bearer "))
        .unwrap_or("");
    // The token is the Bot Framework's own and still good, or the body is
    // never read.
    let proven = match teams_api::proven(&state.http, &teams_hosts(&state), bearer).await {
        Ok(Some(p)) => p,
        Ok(None) => return refuse(),
        Err(e) => {
            warn!(error = %e, "Teams: the Bot Framework's keys weren't read");
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
    };
    let Ok(v) = serde_json::from_slice::<Value>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let (app, tenant) = teams::named(&v);
    let Some((team, conn, _)) = store::conn_for(&kv(&state), p, &app, &tenant).await else {
        return refuse();
    };
    // For this team's bot, and this very activity.
    if !proven.fits(&conn.app_id, &v) {
        return refuse();
    }
    match teams::activity(&v) {
        Some(what) => take(&state, &team, p, what).await,
        None => StatusCode::OK.into_response(),
    }
}

// ── Settings ────────────────────────────────────────────────────────────────

fn store_down(e: impl std::fmt::Display) -> Refusal {
    error!(error = %e, "Chat apps: settings not read or saved");
    refuse(
        StatusCode::INTERNAL_SERVER_ERROR,
        "The connection couldn't be read or saved. Try again.",
    )
}

fn admins_only(c: StatusCode) -> Refusal {
    refuse(c, "Only admins can manage Slack and Teams.")
}

fn members_only(c: StatusCode) -> Refusal {
    refuse(c, "Ask an admin for member access.")
}

fn refused(r: common::plugins::Refusal) -> Refusal {
    let status = match r.code {
        c if c == common::plugins::code::CONFLICT => StatusCode::CONFLICT,
        c if c == common::plugins::code::STORE => return store_down(r.error),
        _ => StatusCode::CONFLICT,
    };
    refuse(status, &r.error)
}

pub async fn audit(state: &AppState, claims: &Claims, action: &str, detail: String) {
    let entry = super::roles::AuditEntry {
        action,
        role_id: "",
        role_name: "",
        detail,
    };
    if super::roles::record(state, claims, entry).await.is_err() {
        error!(action, "Chat apps: audit log entry not written");
    }
}

fn platform(word: &str) -> Result<Platform, Refusal> {
    Platform::parse(word).ok_or_else(|| refuse(StatusCode::NOT_FOUND, "No such chat."))
}

/// GET /api/chat-apps: the team's connections, and this person's own links.
pub async fn status(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, Refusal> {
    claims.require_role(1).map_err(members_only)?;
    let kv = kv(&state);
    let team = &claims.team_id;
    let api = api_url(&state);
    let mut out = json!({});
    for p in [Platform::Slack, Platform::Teams] {
        let conn = store::conn(&kv, team, p)
            .await
            .map_err(store_down)?
            .map(|(c, _)| c);
        let me = store::link_of(&kv, team, p, &claims.sub)
            .await
            .map_err(store_down)?
            .filter(|l| conn.as_ref().is_some_and(|c| c.workspace == l.workspace));
        let c = conn.as_ref();
        let mut one = json!({
            "status": c.map(|c| c.status),
            "source": c.map(|c| c.source),
            "app_id": c.map(|c| &c.app_id),
            "workspace": c.map(|c| &c.workspace_name),
            "connected_by": c.map(|c| &c.connected_by),
            "connected_at": c.map(|c| &c.connected_at),
            "link_url": format!("{api}/auth/chat/{}/link", p.key()),
            "you": { "linked": me.is_some() },
        });
        match p {
            Platform::Slack => {
                one["shared_app"] = json!(install_app(&state).is_some());
                one["create_app_url"] = json!(slack::create_app_url(&api));
                one["manifest"] = slack::manifest(&api);
                one["install_url"] = json!(format!("{api}/auth/chat/slack/install"));
            }
            Platform::Teams => {
                one["tenant_id"] = json!(c.map(|c| &c.workspace));
                one["teams"] = json!(c
                    .map(|c| c
                        .groups
                        .values()
                        .map(|g| g.name.as_str())
                        .collect::<Vec<_>>())
                    .unwrap_or_default());
                one["messages_url"] = json!(format!("{api}{}", teams::MESSAGES_PATH));
                one["redirect_url"] = json!(format!("{api}{}", teams::LINK_CALLBACK));
            }
        }
        out[p.key()] = one;
    }
    Ok(Json(out))
}

/// A team's own app: a Slack app's keys from its Basic Information page, or
/// a Teams bot's app id, tenant id and client secret.
#[derive(Deserialize)]
pub struct AppKeys {
    pub app_id: String,
    #[serde(default)]
    pub client_id: String,
    pub client_secret: String,
    #[serde(default)]
    pub signing_secret: String,
    #[serde(default)]
    pub tenant_id: String,
}

fn plain(v: &str) -> bool {
    !v.is_empty() && v.len() <= 200 && v.chars().all(|c| c.is_ascii_graphic())
}

/// A Microsoft id: 32 hex digits in five groups.
fn guid(v: &str) -> bool {
    v.len() == 36
        && v.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => b.is_ascii_hexdigit(),
        })
}

/// PUT /api/chat-apps/:platform/app: the keys of the team's own app. They
/// are sealed and never shown again.
pub async fn save_app(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(p): Path<String>,
    Json(k): Json<AppKeys>,
) -> Result<Json<Value>, Refusal> {
    claims.require_role(3).map_err(admins_only)?;
    let k = AppKeys {
        app_id: k.app_id.trim().into(),
        client_id: k.client_id.trim().into(),
        client_secret: k.client_secret.trim().into(),
        signing_secret: k.signing_secret.trim().into(),
        tenant_id: k.tenant_id.trim().into(),
    };
    match platform(&p)? {
        Platform::Slack => save_slack(&state, &claims, k).await,
        Platform::Teams => save_teams(&state, &claims, k).await,
    }
}

/// The bot's keys are tried with Microsoft before they are kept: an answer
/// proves the app, the tenant and the secret belong together.
async fn save_teams(state: &AppState, claims: &Claims, k: AppKeys) -> Result<Json<Value>, Refusal> {
    let p = Platform::Teams;
    let (app, tenant) = (k.app_id.to_lowercase(), k.tenant_id.to_lowercase());
    let bad = |m: &str| Err(refuse(StatusCode::BAD_REQUEST, m));
    if !guid(&app) || !guid(&tenant) {
        return bad("The app id and the tenant id are on the app registration's Overview page, like 1a2b3c4d-0000-0000-0000-000000000000.");
    }
    if !plain(&k.client_secret) {
        return bad(
            "Copy the client secret's Value from Certificates and secrets, not its Secret ID.",
        );
    }
    let hosts = teams_hosts(state);
    match teams_api::bot_token(&state.http, &hosts, &tenant, &app, &k.client_secret).await {
        Ok(_) => {}
        Err(Fail::Refused(w)) => {
            info!(error = w, "Teams: the bot's keys were refused");
            return bad("Microsoft didn't accept these. Check the app id, the tenant id and that the secret is the Value, not its ID, and hasn't expired.");
        }
        Err(Fail::Later(_)) => {
            return Err(refuse(
                StatusCode::BAD_GATEWAY,
                "Microsoft didn't answer. Try again.",
            ))
        }
    }
    let kv = kv(state);
    let team = &claims.team_id;
    let before = store::conn(&kv, team, p).await.map_err(store_down)?;
    let rev = before.as_ref().map(|(_, r)| *r);
    let same = before
        .map(|(c, _)| c)
        .filter(|c| c.app_id == app && c.workspace == tenant);
    let sealed = store::seal(
        &cipher(state),
        team,
        p,
        &Secrets {
            client_secret: k.client_secret,
            ..Default::default()
        },
    )
    .await
    .map_err(store_down)?;
    let c = Conn {
        source: AppSource::Own,
        status: Status::Connected,
        bot_user: format!("28:{app}"),
        client_id: app.clone(),
        app_id: app,
        workspace: tenant,
        sealed,
        connected_by: claims.display_name(),
        connected_at: chrono::Utc::now().to_rfc3339(),
        ..same.unwrap_or_default()
    };
    store::save_conn(&kv, team, p, &c, rev)
        .await
        .map_err(refused)?;
    audit(
        state,
        claims,
        "chat_app_connected",
        format!("Microsoft Teams bot {}", c.app_id),
    )
    .await;
    Ok(Json(json!({ "status": c.status })))
}

/// GET /api/chat-apps/teams/package: the app package an admin uploads to
/// Teams.
pub async fn package(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(p): Path<String>,
) -> Result<Response, Refusal> {
    claims.require_role(3).map_err(admins_only)?;
    if platform(&p)? != Platform::Teams {
        return Err(refuse(StatusCode::NOT_FOUND, "Only Teams has a package."));
    }
    let (c, _) = connected(&state, &claims.team_id, Platform::Teams).await?;
    let zip = teams::package(&c.app_id, &api_url(&state), &app_url(&state)).map_err(store_down)?;
    Ok((
        [
            (header::CONTENT_TYPE, "application/zip"),
            (
                header::CONTENT_DISPOSITION,
                "attachment; filename=\"coderhelm-teams.zip\"",
            ),
        ],
        zip,
    )
        .into_response())
}

async fn save_slack(state: &AppState, claims: &Claims, k: AppKeys) -> Result<Json<Value>, Refusal> {
    let bad = |m: &str| Err(refuse(StatusCode::BAD_REQUEST, m));
    if !plain(&k.app_id) || !k.app_id.starts_with('A') {
        return bad(
            "The app id starts with A. It is at the top of the app's Basic Information page.",
        );
    }
    if !plain(&k.client_id) || !k.client_id.contains('.') {
        return bad("The client id is two numbers with a dot between them.");
    }
    if !plain(&k.client_secret) || !plain(&k.signing_secret) {
        return bad(
            "Copy the client secret and the signing secret from the app's Basic Information page.",
        );
    }
    let kv = kv(state);
    let team = &claims.team_id;
    let before = store::conn(&kv, team, S).await.map_err(store_down)?;
    let rev = before.as_ref().map(|(_, r)| *r);
    // The same app with new keys stays where it is; another app starts over.
    let same = before
        .map(|(c, _)| c)
        .filter(|c| c.app_id == k.app_id && c.source == AppSource::Own);
    let mut s = match &same {
        Some(c) => secrets(state, team, S, c).await.unwrap_or_default(),
        None => Secrets::default(),
    };
    s.client_secret = k.client_secret;
    s.signing_secret = k.signing_secret;
    let sealed = store::seal(&cipher(state), team, S, &s)
        .await
        .map_err(store_down)?;
    let c = Conn {
        source: AppSource::Own,
        app_id: k.app_id,
        client_id: k.client_id,
        sealed,
        ..same.unwrap_or_default()
    };
    store::save_conn(&kv, team, S, &c, rev)
        .await
        .map_err(refused)?;
    audit(
        state,
        claims,
        "chat_app_saved",
        format!("Slack app {}", c.app_id),
    )
    .await;
    Ok(Json(json!({ "status": c.status })))
}

async fn connected(state: &AppState, team: &str, p: Platform) -> Result<(Conn, u64), Refusal> {
    store::conn(&kv(state), team, p)
        .await
        .map_err(store_down)?
        .filter(|(c, _)| c.status == Status::Connected)
        .ok_or_else(|| {
            refuse(
                StatusCode::CONFLICT,
                &format!("{} isn't connected.", p.label()),
            )
        })
}

fn chat_down(p: Platform) -> impl Fn(Fail) -> Refusal {
    move |e| {
        let name = p.label();
        warn!(error = e.word(), "{name} refused or didn't answer");
        if e.gone() {
            return refuse(
                StatusCode::CONFLICT,
                &format!("{name} ended CoderHelm's access. Connect it again."),
            );
        }
        refuse(
            StatusCode::BAD_GATEWAY,
            &format!("{name} didn't answer as expected. Try again."),
        )
    }
}

/// GET /api/chat-apps/:platform/channels: the channels CoderHelm was added
/// to.
pub async fn channels(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(p): Path<String>,
) -> Result<Json<Value>, Refusal> {
    claims.require_role(3).map_err(admins_only)?;
    let p = platform(&p)?;
    let (conn, rev) = connected(&state, &claims.team_id, p).await?;
    let place = open(&state, &claims.team_id, p, &conn, rev)
        .await
        .map_err(chat_down(p))?;
    let list = place.channels().await.map_err(chat_down(p))?;
    Ok(Json(json!({
        "channels": list.iter().map(|c| json!({
            "id": c.id,
            "name": c.name,
            "private": c.private,
            "external": c.external,
            "on": conn.channel_on(&c.id, c.external),
            "repo": conn.repo_for(&c.id),
        })).collect::<Vec<_>>(),
    })))
}

/// A channel's own settings.
#[derive(Deserialize)]
pub struct ChannelBody {
    pub on: bool,
    /// The repository work asked for there starts in, when the words name
    /// no other. Empty: CoderHelm chooses.
    #[serde(default)]
    pub repo: String,
}

/// PUT /api/chat-apps/:platform/channels/:id
pub async fn set_channel(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path((p, id)): Path<(String, String)>,
    Json(b): Json<ChannelBody>,
) -> Result<Json<Value>, Refusal> {
    claims.require_role(3).map_err(admins_only)?;
    let p = platform(&p)?;
    let team = &claims.team_id;
    let (conn, rev) = connected(&state, team, p).await?;
    let list = {
        let place = open(&state, team, p, &conn, rev)
            .await
            .map_err(chat_down(p))?;
        place.channels().await.map_err(chat_down(p))?
    };
    let Some(ch) = list.into_iter().find(|c| c.id == id) else {
        return Err(refuse(
            StatusCode::NOT_FOUND,
            &format!(
                "CoderHelm isn't in that channel. Add it there in {} first.",
                p.label()
            ),
        ));
    };
    let repo = b.repo.trim().to_string();
    if !repo.is_empty() && !team_repo(&state, team, &repo).await? {
        return Err(refuse(
            StatusCode::BAD_REQUEST,
            "That isn't one of your team's repositories.",
        ));
    }
    // Reading the channels may have renewed the token: change the newest.
    let kv = kv(&state);
    let (mut conn, rev) = connected(&state, team, p).await?;
    conn.channels.insert(
        id,
        Channel {
            name: ch.name.clone(),
            on: Some(b.on),
            repo: repo.clone(),
            external: ch.external,
        },
    );
    store::save_conn(&kv, team, p, &conn, Some(rev))
        .await
        .map_err(refused)?;
    let how = if b.on { "on" } else { "off" };
    audit(
        &state,
        &claims,
        "chat_channel_set",
        format!(
            "{} channel {}: {how}, repository {}",
            p.label(),
            ch.name,
            if repo.is_empty() {
                "chosen per task"
            } else {
                &repo
            }
        ),
    )
    .await;
    Ok(Json(json!({ "on": b.on, "repo": repo })))
}

async fn team_repo(state: &AppState, team: &str, repo: &str) -> Result<bool, Refusal> {
    let r = super::api::list_repos_of(state, team)
        .await
        .map_err(|_| store_down("repositories"))?;
    Ok(r.iter().any(|x| x.name == repo))
}

/// DELETE /api/chat-apps/:platform: takes the Slack app out of the
/// workspace, and forgets the app's keys and who was linked. A Teams app is
/// taken out in Teams; without its keys it does nothing.
pub async fn disconnect(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(p): Path<String>,
) -> Result<Json<Value>, Refusal> {
    claims.require_role(3).map_err(admins_only)?;
    let p = platform(&p)?;
    let team = &claims.team_id;
    let kv = kv(&state);
    let Some((c, rev)) = store::conn(&kv, team, p).await.map_err(store_down)? else {
        return Ok(Json(json!({ "removed": false })));
    };
    if p == S && c.status == Status::Connected {
        let left = async {
            let slack = client(&state, team, &c, rev).await?;
            let s = secrets(&state, team, S, &c).await.map_err(Fail::Later)?;
            slack.uninstall(&c.client_id, &s.client_secret).await
        };
        if let Err(e) = left.await {
            // Gone from here either way; the page says how to remove it there.
            warn!(
                error = e.word(),
                "Slack: the app wasn't taken out of the workspace"
            );
        }
    }
    store::remove_conn(&kv, team, p).await.map_err(refused)?;
    let what = match p {
        Platform::Slack => format!("Slack workspace {}", c.workspace_name),
        Platform::Teams => format!("Microsoft Teams bot {}", c.app_id),
    };
    audit(&state, &claims, "chat_app_disconnected", what).await;
    Ok(Json(json!({ "removed": true })))
}

/// DELETE /api/chat-apps/:platform/me: this person's own link.
pub async fn unlink_me(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(p): Path<String>,
) -> Result<Json<Value>, Refusal> {
    claims.require_role(1).map_err(members_only)?;
    let p = platform(&p)?;
    let had = store::unlink(&kv(&state), &claims.team_id, p, &claims.sub)
        .await
        .map_err(store_down)?;
    if had {
        let what = p.label().to_string();
        audit(&state, &claims, "chat_account_unlinked", what).await;
    }
    Ok(Json(json!({ "unlinked": had })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_microsoft_id_is_read_strictly() {
        assert!(guid("1a2b3c4d-0000-1111-2222-333344445555"));
        for bad in [
            "",
            "1a2b3c4d00001111222233334444555",
            "1a2b3c4d-0000-1111-2222-33334444555g",
            "../../../../../../../../../../../..",
        ] {
            assert!(!guid(bad), "{bad}");
        }
    }
}
