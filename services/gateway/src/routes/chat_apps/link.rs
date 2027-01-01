//! The trips to Slack and back.
//!
//! - `GET /auth/chat/slack/install`: an admin adds the app to the
//!   workspace. Slack's answer names the workspace, so the team connects
//!   the one its admin signed in to and no other.
//! - `GET /auth/chat/slack/link`: a person proves which Slack account is
//!   theirs with Slack's own sign-in (OpenID Connect). The account must be
//!   in the workspace the person's team connected. Names and emails are
//!   never compared.
//!
//! - `GET /auth/chat/teams/link`: the same with Microsoft's sign-in, in the
//!   tenant the team connected and with the team's own app.
//!
//! No address carries anything that names a person: a forwarded link
//! can only link the account of whoever opens it, to their own CoderHelm
//! session. The session rides in the sealed trip cookie
//! (`routes::link_intent`), since the browser doesn't send the session
//! cookie on the way back from another site.

use std::sync::Arc;

use axum::extract::{Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use base64::Engine;
use common::chat_apps::store::{self, AppSource, Conn, LinkError, Person, Secrets, Status};
use common::chat_apps::{slack, teams, Platform};
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use tracing::{info, warn};

use super::super::link_intent::{self, Purpose};
use super::super::{atlassian_link, oauth_signin};
use super::{
    api_url, app_url, audit, cipher, install_app, kv, secrets, slack_api, slack_host, teams_api,
    teams_hosts,
};
use crate::auth::jwt::SignInProof;
use crate::models::Claims;
use crate::permissions::{self, Access};
use crate::AppState;

const S: Platform = Platform::Slack;
const SETTINGS_PAGE: &str = "/settings/chat/";
const PARAM: &str = "chat";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Connected,
    Linked,
    Cancelled,
    /// The trip or the session ended.
    Expired,
    /// The person's role doesn't connect integrations.
    AdminsOnly,
    NotSetUp,
    /// Another CoderHelm team connected this workspace.
    WorkspaceTaken,
    /// Signed in to a Slack workspace the team hasn't connected.
    OtherWorkspace,
    /// The app was added to a whole Slack organization.
    WholeOrganization,
    /// Slack answered for another app than the one saved.
    OtherApp,
    /// Another member linked this Slack account.
    AccountTaken,
    TeamOnly,
    Provider,
    Server,
}

impl Outcome {
    pub fn code(self) -> &'static str {
        match self {
            Outcome::Connected => "connected",
            Outcome::Linked => "linked",
            Outcome::Cancelled => "cancelled",
            Outcome::Expired => "expired",
            Outcome::AdminsOnly => "admins_only",
            Outcome::NotSetUp => "not_set_up",
            Outcome::WorkspaceTaken => "workspace_taken",
            Outcome::OtherWorkspace => "other_workspace",
            Outcome::WholeOrganization => "whole_organization",
            Outcome::OtherApp => "other_app",
            Outcome::AccountTaken => "account_taken",
            Outcome::TeamOnly => "team_only",
            Outcome::Provider => "provider",
            Outcome::Server => "server",
        }
    }
}

impl From<atlassian_link::Outcome> for Outcome {
    fn from(o: atlassian_link::Outcome) -> Self {
        match o {
            atlassian_link::Outcome::TeamOnly => Outcome::TeamOnly,
            atlassian_link::Outcome::Server => Outcome::Server,
            _ => Outcome::Expired,
        }
    }
}

fn back(state: &AppState, page: &str, outcome: Outcome) -> Response {
    let to = link_intent::back_url_as(&app_url(state), None, page, PARAM, outcome.code());
    let mut r = (StatusCode::FOUND, [(header::LOCATION, to)]).into_response();
    r.headers_mut()
        .append(header::SET_COOKIE, link_intent::clear_cookie());
    r
}

fn session_token(headers: &HeaderMap) -> Option<String> {
    headers
        .get(header::COOKIE)
        .and_then(|v| v.to_str().ok())
        .and_then(|c| oauth_signin::cookie_value(c, "__Host-coderhelm_session"))
        .map(str::to_string)
}

/// The signed-in person whose role may connect integrations.
async fn admin(state: &Arc<AppState>, token: &str) -> Result<Claims, Outcome> {
    let (claims, _) = atlassian_link::session_of(state, token).await?;
    let holder = super::super::roles::holder_for(state, &claims).await;
    match permissions::resolve_access(&holder, Some("chat_apps::save_app")) {
        Access::Allow { .. } => Ok(claims),
        Access::Deny { .. } => Err(Outcome::AdminsOnly),
    }
}

/// Sends the browser off with the sealed trip cookie.
fn leave(
    state: &AppState,
    page: &str,
    purpose: &str,
    token: &str,
    url: impl Fn(&str) -> String,
) -> Response {
    let nonce = ulid::Ulid::new().to_string();
    let now = chrono::Utc::now().timestamp();
    let cookie = link_intent::start(&nonce, Some(purpose), None, now)
        .map(|i| link_intent::Intent {
            session: Some(token.to_string()),
            ..i
        })
        .and_then(|i| link_intent::set_cookie(&state.secrets.jwt_secret, &i));
    let Some(cookie) = cookie else {
        return back(state, page, Outcome::Server);
    };
    let mut r = Redirect::temporary(&url(&nonce)).into_response();
    r.headers_mut().append(header::SET_COOKIE, cookie);
    r
}

fn query(pairs: &[(&str, &str)]) -> String {
    pairs
        .iter()
        .map(|(k, v)| format!("{k}={}", urlencoding::encode(v)))
        .collect::<Vec<_>>()
        .join("&")
}

/// GET /auth/chat/slack/install
pub async fn install(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    let Some(token) = session_token(&headers) else {
        return back(&state, SETTINGS_PAGE, Outcome::Expired);
    };
    let claims = match admin(&state, &token).await {
        Ok(c) => c,
        Err(o) => return back(&state, SETTINGS_PAGE, o),
    };
    let client_id = match store::conn(&kv(&state), &claims.team_id, S).await {
        Err(_) => return back(&state, SETTINGS_PAGE, Outcome::Server),
        Ok(Some((c, _))) if c.source == AppSource::Own => c.client_id,
        Ok(_) => match install_app(&state) {
            Some(a) => a.client_id,
            None => return back(&state, SETTINGS_PAGE, Outcome::NotSetUp),
        },
    };
    let to = format!("{}{}", api_url(&state), slack::INSTALL_CALLBACK);
    leave(&state, SETTINGS_PAGE, "chat_install", &token, |nonce| {
        format!(
            "{}/oauth/v2/authorize?{}",
            slack_api::HOST,
            query(&[
                ("client_id", &client_id),
                ("scope", &slack::SCOPES.join(",")),
                ("redirect_uri", &to),
                ("state", nonce),
            ])
        )
    })
}

#[derive(Deserialize, Default)]
pub struct CallbackQuery {
    #[serde(default)]
    pub code: Option<String>,
    #[serde(default)]
    pub state: Option<String>,
    #[serde(default)]
    pub error: Option<String>,
}

/// The trip that came back: its session and the code.
fn returned(
    state: &AppState,
    headers: &HeaderMap,
    q: &CallbackQuery,
    purpose: Purpose,
) -> Result<(String, String), Outcome> {
    let st = q.state.as_deref().unwrap_or("");
    let intent = link_intent::read(
        &state.secrets.jwt_secret,
        headers,
        st,
        chrono::Utc::now().timestamp(),
    )
    .filter(|i| i.purpose == purpose)
    .ok_or(Outcome::Expired)?;
    if q.error.is_some() {
        return Err(Outcome::Cancelled);
    }
    let code = q.code.as_deref().unwrap_or("").trim().to_string();
    if code.is_empty() {
        return Err(Outcome::Provider);
    }
    Ok((intent.session.ok_or(Outcome::Expired)?, code))
}

/// GET /auth/chat/slack/installed
pub async fn installed(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<CallbackQuery>,
) -> Response {
    let o = finish_install(&state, &headers, &q)
        .await
        .unwrap_or_else(|o| o);
    back(&state, SETTINGS_PAGE, o)
}

async fn finish_install(
    state: &Arc<AppState>,
    headers: &HeaderMap,
    q: &CallbackQuery,
) -> Result<Outcome, Outcome> {
    let (token, code) = returned(state, headers, q, Purpose::ChatInstall)?;
    // The admin as they are now, not as they left.
    let claims = admin(state, &token).await?;
    let team = &claims.team_id;
    let kv = kv(state);
    let server = |e: String| {
        warn!(error = %e, "Slack: the connection wasn't kept");
        Outcome::Server
    };
    let before = store::conn(&kv, team, S).await.map_err(server)?;
    let rev = before.as_ref().map(|(_, r)| *r);
    let (conn, mut keys) = match before {
        Some((c, _)) if c.source == AppSource::Own => {
            let s = secrets(state, team, S, &c).await.map_err(server)?;
            (c, s)
        }
        other => {
            let a = install_app(state).ok_or(Outcome::NotSetUp)?;
            let c = Conn {
                source: AppSource::Install,
                app_id: a.app_id,
                client_id: a.client_id,
                ..other.map(|(c, _)| c).unwrap_or_default()
            };
            (
                c,
                Secrets {
                    client_secret: a.client_secret,
                    ..Default::default()
                },
            )
        }
    };
    let v = slack_api::token(
        &state.http,
        slack_host(state),
        (&conn.client_id, &keys.client_secret),
        &[
            ("code", code),
            (
                "redirect_uri",
                format!("{}{}", api_url(state), slack::INSTALL_CALLBACK),
            ),
        ],
    )
    .await
    .map_err(|e| {
        warn!(error = e.word(), "Slack: adding the app was refused");
        Outcome::Provider
    })?;
    let get = |v: &Value| v.as_str().unwrap_or("").to_string();
    if v["is_enterprise_install"].as_bool() == Some(true) {
        return Err(Outcome::WholeOrganization);
    }
    if get(&v["app_id"]) != conn.app_id {
        return Err(Outcome::OtherApp);
    }
    let workspace = get(&v["team"]["id"]);
    let bot = get(&v["bot_user_id"]);
    if workspace.is_empty() || bot.is_empty() || get(&v["access_token"]).is_empty() {
        return Err(Outcome::Provider);
    }
    keys = super::with_token(keys, &v, chrono::Utc::now().timestamp());
    if conn.source == AppSource::Install {
        // The deployment's own, never copied into a team's record.
        keys.client_secret.clear();
        keys.signing_secret.clear();
    }
    // Another workspace has other channels.
    let channels = if conn.workspace == workspace {
        conn.channels.clone()
    } else {
        Default::default()
    };
    let c = Conn {
        status: Status::Connected,
        workspace,
        workspace_name: get(&v["team"]["name"]),
        bot_user: bot,
        sealed: store::seal(&cipher(state), team, S, &keys)
            .await
            .map_err(server)?,
        channels,
        connected_by: claims.display_name(),
        connected_at: chrono::Utc::now().to_rfc3339(),
        ..conn
    };
    store::save_conn(&kv, team, S, &c, rev).await.map_err(|e| {
        warn!(code = %e.code, "Slack: the workspace wasn't connected");
        if e.code == common::plugins::code::CONFLICT {
            Outcome::WorkspaceTaken
        } else {
            Outcome::Server
        }
    })?;
    audit(
        state,
        &claims,
        "chat_app_connected",
        format!("Slack workspace {}", c.workspace_name),
    )
    .await;
    info!(team_id = %team, "Slack connected");
    Ok(Outcome::Connected)
}

/// The one-time word the id token must repeat, from the trip's own state.
fn nonce_of(state: &str) -> String {
    hex::encode(&Sha256::digest(format!("chat-link|{state}").as_bytes())[..16])
}

/// GET /auth/chat/slack/link
pub async fn link(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    go_link(&state, &headers, Platform::Slack).await
}

/// GET /auth/chat/teams/link
pub async fn link_teams(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    go_link(&state, &headers, Platform::Teams).await
}

async fn go_link(state: &Arc<AppState>, headers: &HeaderMap, p: Platform) -> Response {
    let page = link_page(p);
    let Some(token) = session_token(headers) else {
        return back(state, page, Outcome::Expired);
    };
    let claims = match atlassian_link::session_of(state, &token).await {
        Ok((c, _)) => c,
        Err(o) => return back(state, page, o.into()),
    };
    let conn = match store::conn(&kv(state), &claims.team_id, p).await {
        Err(_) => return back(state, page, Outcome::Server),
        Ok(c) => c.map(|(c, _)| c).filter(|c| c.status == Status::Connected),
    };
    let Some(conn) = conn else {
        return back(state, page, Outcome::NotSetUp);
    };
    let to = format!("{}{}", api_url(state), callback(p));
    leave(state, page, purpose_word(p), &token, |nonce| {
        let once = nonce_of(nonce);
        let mut q = vec![
            ("response_type", "code"),
            ("client_id", conn.client_id.as_str()),
            ("redirect_uri", &to),
            ("state", nonce),
            ("nonce", &once),
        ];
        let at = match p {
            Platform::Slack => {
                q.push(("scope", "openid"));
                q.push(("team", &conn.workspace));
                format!("{}/openid/connect/authorize", slack_api::HOST)
            }
            Platform::Teams => {
                q.push(("scope", "openid profile"));
                q.push(("response_mode", "query"));
                // Someone signed in to two accounts says which one.
                q.push(("prompt", "select_account"));
                format!(
                    "{}/{}/oauth2/v2.0/authorize",
                    teams_api::hosts("").login,
                    conn.workspace
                )
            }
        };
        format!("{at}?{}", query(&q))
    })
}

fn link_page(p: Platform) -> &'static str {
    match p {
        Platform::Slack => "/link/chat/?app=slack",
        Platform::Teams => "/link/chat/?app=teams",
    }
}

fn callback(p: Platform) -> &'static str {
    match p {
        Platform::Slack => slack::LINK_CALLBACK,
        Platform::Teams => teams::LINK_CALLBACK,
    }
}

/// Which trip the sealed cookie is for: one platform's answer never
/// finishes the other's.
fn purpose_word(p: Platform) -> &'static str {
    match p {
        Platform::Slack => "chat_link",
        Platform::Teams => "chat_link_teams",
    }
}

fn purpose(p: Platform) -> Purpose {
    match p {
        Platform::Slack => Purpose::ChatLink,
        Platform::Teams => Purpose::ChatLinkTeams,
    }
}

/// GET /auth/chat/slack/linked
pub async fn linked(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<CallbackQuery>,
) -> Response {
    come_back(&state, &headers, &q, Platform::Slack).await
}

/// GET /auth/chat/teams/linked
pub async fn linked_teams(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<CallbackQuery>,
) -> Response {
    come_back(&state, &headers, &q, Platform::Teams).await
}

async fn come_back(
    state: &Arc<AppState>,
    headers: &HeaderMap,
    q: &CallbackQuery,
    p: Platform,
) -> Response {
    let o = finish_link(state, headers, q, p)
        .await
        .unwrap_or_else(|o| o);
    back(state, link_page(p), o)
}

/// An id token's claims. It came straight from the platform over TLS in
/// answer to our own secret; its audience, time and nonce are checked all
/// the same.
fn claims_of(id_token: &str, client_id: &str, nonce: &str, now: i64) -> Option<Value> {
    let body = id_token.split('.').nth(1)?;
    let body = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(body.trim_end_matches('='))
        .ok()?;
    let v: Value = serde_json::from_slice(&body).ok()?;
    let ok = v["aud"].as_str() == Some(client_id)
        && v["nonce"].as_str() == Some(nonce)
        && v["exp"].as_i64().is_some_and(|e| e > now);
    ok.then_some(v)
}

/// Who signed in: `(workspace, account)`.
pub fn identity(
    p: Platform,
    id_token: &str,
    client_id: &str,
    nonce: &str,
    now: i64,
) -> Option<(String, String)> {
    let v = claims_of(id_token, client_id, nonce, now)?;
    let get = |k: &str| v[k].as_str().filter(|x| !x.is_empty()).map(str::to_string);
    let iss = get("iss")?;
    match p {
        Platform::Slack => (iss == "https://slack.com").then_some(())?,
        Platform::Teams => {
            let own = format!("https://login.microsoftonline.com/{}/v2.0", get("tid")?);
            (iss == own).then_some(())?
        }
    }
    match p {
        Platform::Slack => Some((
            get("https://slack.com/team_id")?,
            get("https://slack.com/user_id")?,
        )),
        Platform::Teams => Some((get("tid")?.to_lowercase(), get("oid")?.to_lowercase())),
    }
}

async fn finish_link(
    state: &Arc<AppState>,
    headers: &HeaderMap,
    q: &CallbackQuery,
    p: Platform,
) -> Result<Outcome, Outcome> {
    let (token, code) = returned(state, headers, q, purpose(p))?;
    let (claims, proof) = atlassian_link::session_of(state, &token).await?;
    let team = &claims.team_id;
    let kv = kv(state);
    let (conn, _) = store::conn(&kv, team, p)
        .await
        .map_err(|_| Outcome::Server)?
        .filter(|(c, _)| c.status == Status::Connected)
        .ok_or(Outcome::NotSetUp)?;
    let keys = secrets(state, team, p, &conn)
        .await
        .map_err(|_| Outcome::Server)?;
    let app = (conn.client_id.as_str(), keys.client_secret.as_str());
    let to = format!("{}{}", api_url(state), callback(p));
    let answer = match p {
        Platform::Slack => {
            slack_api::openid(
                &state.http,
                slack_host(state),
                app,
                &[
                    ("grant_type", "authorization_code".into()),
                    ("code", code),
                    ("redirect_uri", to),
                ],
            )
            .await
        }
        Platform::Teams => {
            let h = teams_hosts(state);
            teams_api::sign_in(&state.http, &h, &conn.workspace, app, &code, &to).await
        }
    };
    let v = answer.map_err(|e| {
        warn!(
            error = e.word(),
            platform = p.key(),
            "Chat: a person's sign-in was refused"
        );
        Outcome::Provider
    })?;
    let now = chrono::Utc::now().timestamp();
    let nonce = nonce_of(q.state.as_deref().unwrap_or(""));
    let (workspace, user) = identity(
        p,
        v["id_token"].as_str().unwrap_or(""),
        &conn.client_id,
        &nonce,
        now,
    )
    .ok_or(Outcome::Provider)?;
    if workspace != conn.workspace {
        return Err(Outcome::OtherWorkspace);
    }
    let who = person(p, &claims, &proof, &workspace, &user, now);
    match store::link(&kv, team, p, &who).await {
        Ok(()) => {}
        Err(LinkError::Taken) => return Err(Outcome::AccountTaken),
        Err(LinkError::Store(e)) => {
            warn!(error = %e, "Chat: a person's account wasn't linked");
            return Err(Outcome::Server);
        }
    }
    audit(state, &claims, "chat_account_linked", p.label().to_string()).await;
    Ok(Outcome::Linked)
}

pub fn person(
    at: Platform,
    c: &Claims,
    p: &SignInProof,
    workspace: &str,
    user: &str,
    now: i64,
) -> Person {
    Person {
        platform: at.key().into(),
        workspace: workspace.into(),
        user: user.into(),
        member: c.sub.clone(),
        email: c.email.clone(),
        linked_at: now.max(0) as u64,
        mfa: p.mfa,
        via: p.via.clone(),
        okta_sub: p.okta_sub.clone(),
        entra: p.entra.clone(),
        auth_time: Some(p.auth_time.unwrap_or(c.iat)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn token(v: Value) -> String {
        let b = base64::engine::general_purpose::URL_SAFE_NO_PAD;
        format!("h.{}.s", b.encode(v.to_string()))
    }

    #[test]
    fn an_id_token_counts_only_for_this_app_and_this_trip() {
        let nonce = uuid::Uuid::new_v4().to_string();
        let good = json!({
            "iss": "https://slack.com", "aud": "1.2", "nonce": nonce, "exp": 200,
            "https://slack.com/team_id": "T1", "https://slack.com/user_id": "U1",
        });
        let read = |v: &Value| identity(S, &token(v.clone()), "1.2", &nonce, 100);
        assert_eq!(read(&good), Some(("T1".into(), "U1".into())));
        for (k, bad) in [
            ("iss", json!("https://slack.example")),
            ("aud", json!("9.9")),
            ("nonce", json!("other")),
            ("exp", json!(99)),
            ("https://slack.com/user_id", json!("")),
        ] {
            let mut v = good.clone();
            v[k] = bad;
            assert_eq!(read(&v), None, "{k}");
        }
        assert_eq!(identity(S, "nonsense", "1.2", &nonce, 100), None);
    }

    #[test]
    fn a_microsoft_id_token_names_its_tenant_and_account() {
        let nonce = uuid::Uuid::new_v4().to_string();
        let good = json!({
            "iss": "https://login.microsoftonline.com/TEN/v2.0", "aud": "a", "nonce": nonce,
            "exp": 200, "tid": "TEN", "oid": "O-Dana", "preferred_username": "someone@else.example",
        });
        let read = |v: &Value| identity(Platform::Teams, &token(v.clone()), "a", &nonce, 100);
        assert_eq!(read(&good), Some(("ten".into(), "o-dana".into())));
        for (k, bad) in [
            ("iss", json!("https://login.microsoftonline.com/OTHER/v2.0")),
            ("aud", json!("b")),
            ("oid", json!("")),
        ] {
            let mut v = good.clone();
            v[k] = bad;
            assert_eq!(read(&v), None, "{k}");
        }
    }
}
