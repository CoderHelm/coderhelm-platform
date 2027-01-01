//! "Link with Atlassian": a person proves a Jira account is theirs by signing
//! in to Atlassian, in one click, instead of pasting a code from Jira.
//!
//! - `GET /auth/atlassian-link?return_to=<page>` ([`start`]): sends the
//!   signed-in person to Atlassian's sign-in (OAuth 2.0, 3LO) asking for one
//!   scope, `read:me`: who they are, nothing in Jira.
//! - `GET /auth/atlassian-link/callback` ([`callback`]): exchanges the code,
//!   reads the person's Atlassian account id (`GET /me`) and the sites the
//!   sign-in reaches (`GET /oauth/token/accessible-resources`), and throws the
//!   token away. The account id must belong to the Jira site the team is
//!   connected to; the link is then recorded as a proven link (the same
//!   strength as the code from Jira, a proven link in `crate::identity`).
//!
//! This is strictly personal:
//!
//! - It has its own trip: its own sealed purpose (`atlassian_link`, bound to
//!   the OAuth `state`, `routes::link_intent`), its own routes and its own
//!   outcome word on the way back (`atlassian_link=<outcome>`). It never goes
//!   through the team's Atlassian connection (`mcp_remote`, `CONNECTOR#...`),
//!   so it can never replace the team's stored Atlassian sign-in.
//! - The only rows it writes are the person's own link rows
//!   (`FORYOU#JIRA#<user>` and the account's `JIRAUSER#<id>`, through
//!   `foryou_link::link`). It reads the team's `JIRA#config` for the site's
//!   address and writes nothing there, in the team's GitHub installation, or
//!   in any token table.
//! - The access token lives in one local variable for the three calls and is
//!   dropped; it is never stored, logged or sent anywhere.
//!
//! The OAuth app is the install's own (`atlassian_client_id` and
//! `atlassian_client_secret`, the keys Knowledge's Confluence sign-in
//! reads too). Without them the dashboard offers only the code.

use std::sync::Arc;

use axum::extract::{Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use serde::Deserialize;
use serde_json::{json, Value};
use tracing::{info, warn};

use super::link_intent::{self, Purpose};
use crate::auth::jwt;
use crate::AppState;
use common::foryou;

const AUTHORIZE: &str = "https://auth.atlassian.com/authorize";
const SCOPE: &str = "read:me";
const PARAM: &str = "atlassian_link";

/// Where the three Atlassian calls go. Tests point it at a stand-in.
#[derive(Debug, Clone)]
pub struct Endpoints {
    pub token: String,
    pub api: String,
}

impl Default for Endpoints {
    fn default() -> Self {
        Endpoints {
            token: "https://auth.atlassian.com/oauth/token".into(),
            api: "https://api.atlassian.com".into(),
        }
    }
}

/// Who Atlassian says the person is, and the sites its sign-in reaches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Identity {
    pub account_id: String,
    pub name: String,
    /// Site host names (`acme.atlassian.net`), lowercase.
    pub sites: Vec<String>,
}

/// How a trip ended, as the word the page reads from `atlassian_link=`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Linked,
    /// The person said no on Atlassian's page.
    Cancelled,
    /// The trip's cookie was missing, expired or another trip's, or the
    /// person's session ended.
    Expired,
    /// This install has no Atlassian sign-in app.
    NotSetUp,
    /// The team hasn't connected Jira, so there is no site to check.
    NoSite,
    /// The person's Atlassian account can't reach the team's Jira site.
    WrongSite,
    /// That Jira account is another person's own link.
    Taken,
    /// Atlassian refused or didn't answer.
    Provider,
    /// Something on our side failed.
    Server,
    /// A session a team's single sign-on holds can't link personal accounts.
    TeamOnly,
}

impl Outcome {
    pub fn code(self) -> &'static str {
        match self {
            Outcome::Linked => "linked",
            Outcome::Cancelled => "cancelled",
            Outcome::Expired => "expired",
            Outcome::NotSetUp => "not_set_up",
            Outcome::NoSite => "no_site",
            Outcome::WrongSite => "wrong_site",
            Outcome::Taken => "taken",
            Outcome::Provider => "provider",
            Outcome::Server => "server",
            Outcome::TeamOnly => "team_only",
        }
    }
}

/// The install's Atlassian OAuth app, when both keys are set.
pub fn app_of(state: &AppState) -> Option<(String, String)> {
    let get = |k: &str| {
        state
            .secrets
            .oauth_key(k)
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
    };
    Some((get("atlassian_client_id")?, get("atlassian_client_secret")?))
}

/// The address Atlassian sends the person back to (registered on the app).
pub fn callback_url(state: &AppState) -> String {
    format!(
        "{}/auth/atlassian-link/callback",
        common::public_urls::api_url(&state.config.stage).trim_end_matches('/')
    )
}

/// Whether "Link with Atlassian" is offered: the install has the app, and
/// the team's Jira site isn't one a self-hosted install keeps the people of.
pub async fn available(state: &AppState, team: &str) -> bool {
    app_of(state).is_some()
        && super::hybrid_jira::standing_route(state, team)
            .await
            .is_none()
}

fn back(state: &AppState, return_to: Option<&str>, outcome: Outcome) -> Response {
    let app = common::public_urls::app_url(&state.config.stage);
    let to = link_intent::back_url_as(app, return_to, "/foryou/", PARAM, outcome.code());
    let mut resp = (StatusCode::FOUND, [(header::LOCATION, to)]).into_response();
    resp.headers_mut()
        .append(header::SET_COOKIE, link_intent::clear_cookie());
    resp
}

#[derive(Deserialize, Default)]
pub struct StartQuery {
    #[serde(default)]
    pub return_to: Option<String>,
}

/// GET /auth/atlassian-link: begins the trip for the person with a session.
pub async fn start(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<StartQuery>,
) -> Response {
    let return_to = q.return_to.as_deref().and_then(link_intent::safe_return_to);
    let Some((client_id, _)) = app_of(&state) else {
        return back(&state, return_to.as_deref(), Outcome::NotSetUp);
    };
    if session(&state, &headers).await.is_err() {
        return back(&state, return_to.as_deref(), Outcome::Expired);
    }
    let nonce = ulid::Ulid::new().to_string();
    let now = chrono::Utc::now().timestamp();
    let Some(intent) =
        link_intent::start(&nonce, Some("atlassian_link"), return_to.as_deref(), now)
    else {
        return back(&state, return_to.as_deref(), Outcome::Server);
    };
    let Some(cookie) = link_intent::set_cookie(&state.secrets.jwt_secret, &intent) else {
        return back(&state, return_to.as_deref(), Outcome::Server);
    };
    let url = authorize_url(&client_id, &callback_url(&state), &nonce);
    let mut resp = Redirect::temporary(&url).into_response();
    resp.headers_mut().append(header::SET_COOKIE, cookie);
    resp
}

/// Atlassian's sign-in address: one scope, no refresh token.
pub fn authorize_url(client_id: &str, redirect_uri: &str, nonce: &str) -> String {
    let e = |v: &str| urlencoding::encode(v).into_owned();
    format!(
        "{AUTHORIZE}?audience=api.atlassian.com&client_id={}&scope={}&redirect_uri={}&state={}&response_type=code&prompt=consent",
        e(client_id),
        e(SCOPE),
        e(redirect_uri),
        e(nonce),
    )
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

/// GET /auth/atlassian-link/callback: finishes the trip.
pub async fn callback(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<CallbackQuery>,
) -> Response {
    let now = chrono::Utc::now().timestamp();
    let intent = link_intent::read(
        &state.secrets.jwt_secret,
        &headers,
        q.state.as_deref().unwrap_or(""),
        now,
    )
    .filter(|i| i.purpose == Purpose::AtlassianLink);
    let Some(intent) = intent else {
        return back(&state, None, Outcome::Expired);
    };
    let to = intent.return_to.as_deref();
    if q.error.is_some() {
        return back(&state, to, Outcome::Cancelled);
    }
    let code = q.code.as_deref().unwrap_or("").trim();
    let Some((id, secret)) = app_of(&state).filter(|_| !code.is_empty()) else {
        return back(&state, to, Outcome::NotSetUp);
    };
    let who = match identity(
        &state.http,
        &Endpoints::default(),
        (&id, &secret),
        &callback_url(&state),
        code,
    )
    .await
    {
        Ok(i) => i,
        Err(o) => return back(&state, to, o),
    };
    back(&state, to, finish(&state, &headers, &who).await)
}

/// Trades the code for a token, reads who the person is and which sites the
/// sign-in reaches, and drops the token.
pub async fn identity(
    http: &reqwest::Client,
    ep: &Endpoints,
    app: (&str, &str),
    redirect_uri: &str,
    code: &str,
) -> Result<Identity, Outcome> {
    let timeout = std::time::Duration::from_secs(10);
    let token = http
        .post(&ep.token)
        .timeout(timeout)
        .json(&json!({
            "grant_type": "authorization_code",
            "client_id": app.0,
            "client_secret": app.1,
            "code": code,
            "redirect_uri": redirect_uri,
        }))
        .send()
        .await
        .map_err(|e| {
            warn!(error = %e, "Atlassian link: token request failed");
            Outcome::Provider
        })?;
    if !token.status().is_success() {
        warn!(status = %token.status(), "Atlassian link: code refused");
        return Err(Outcome::Provider);
    }
    let token: Value = token.json().await.map_err(|_| Outcome::Provider)?;
    let bearer = format!(
        "Bearer {}",
        token["access_token"].as_str().unwrap_or("").trim()
    );
    if bearer.len() <= "Bearer ".len() {
        return Err(Outcome::Provider);
    }
    let get = |path: &str| {
        http.get(format!("{}{path}", ep.api.trim_end_matches('/')))
            .timeout(timeout)
            .header(header::AUTHORIZATION, bearer.clone())
            .header(header::ACCEPT, "application/json")
            .send()
    };
    let (me, sites) = tokio::join!(get("/me"), get("/oauth/token/accessible-resources"));
    let me = me.map_err(|_| Outcome::Provider)?;
    let sites = sites.map_err(|_| Outcome::Provider)?;
    if !me.status().is_success() || !sites.status().is_success() {
        warn!("Atlassian link: the person's profile or sites were refused");
        return Err(Outcome::Provider);
    }
    let me: Value = me.json().await.map_err(|_| Outcome::Provider)?;
    let sites: Value = sites.json().await.map_err(|_| Outcome::Provider)?;
    let account_id = me["account_id"].as_str().unwrap_or("").trim().to_string();
    if !foryou::valid_account_id(&account_id) {
        return Err(Outcome::Provider);
    }
    Ok(Identity {
        account_id,
        name: me["name"]
            .as_str()
            .unwrap_or("")
            .trim()
            .chars()
            .take(120)
            .collect(),
        sites: sites
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|s| s["url"].as_str())
                    .filter_map(super::hybrid_jira::site_host)
                    .collect()
            })
            .unwrap_or_default(),
    })
}

/// The signed-in person's session, as the other personal links read it.
async fn session(
    state: &Arc<AppState>,
    headers: &HeaderMap,
) -> Result<crate::models::Claims, Outcome> {
    let raw = headers
        .get(header::COOKIE)
        .and_then(|v| v.to_str().ok())
        .and_then(|c| super::oauth_signin::cookie_value(c, "__Host-coderhelm_session"));
    let Some(token) = raw else {
        return Err(Outcome::Expired);
    };
    session_of(state, token).await.map(|(c, _)| c)
}

/// The person a session token is, with every check a session gets, and how
/// they signed in.
pub(crate) async fn session_of(
    state: &Arc<AppState>,
    token: &str,
) -> Result<(crate::models::Claims, jwt::SignInProof), Outcome> {
    let Ok(claims) = jwt::validate_token(token, &state.secrets.jwt_secret) else {
        return Err(Outcome::Expired);
    };
    let proof = jwt::read_proof(token, &state.secrets.jwt_secret);
    if super::oidc_signin::is_held(&proof, super::setup_checks::self_hosted()) {
        return Err(Outcome::TeamOnly);
    }
    let claims = super::oidc_signin::mark_session(claims, &proof);
    if let Err(r) = super::sign_in::check_member_session(state, &claims).await {
        return Err(if r.status().is_server_error() {
            Outcome::Server
        } else {
            Outcome::Expired
        });
    }
    if super::require_sso::check_claims(state, &claims, &proof)
        .await
        .is_err()
    {
        return Err(Outcome::TeamOnly);
    }
    Ok((claims, proof))
}

/// The team's Jira site host, read from its `JIRA#config` (never written).
async fn team_site(state: &AppState, team: &str) -> Option<String> {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.jira_config_table_name)
        .key(
            "pk",
            aws_sdk_dynamodb::types::AttributeValue::S(team.into()),
        )
        .key(
            "sk",
            aws_sdk_dynamodb::types::AttributeValue::S("JIRA#config".into()),
        )
        .projection_expression("site_url")
        .send()
        .await
        .ok()?
        .item?;
    let raw = item.get("site_url")?.as_s().ok()?;
    super::hybrid_jira::site_host(raw)
}

/// Whether the site the team is connected to is one the person's sign-in
/// reaches (the same host, never another).
pub fn reaches(who: &Identity, site: &str) -> bool {
    who.sites.iter().any(|s| s.eq_ignore_ascii_case(site))
}

/// Records the link for the signed-in person: the account Atlassian named,
/// when it belongs to the team's Jira site. Touches only the person's own
/// link rows.
pub async fn finish(state: &Arc<AppState>, headers: &HeaderMap, who: &Identity) -> Outcome {
    let claims = match session(state, headers).await {
        Ok(c) => c,
        Err(o) => return o,
    };
    let Some(site) = team_site(state, &claims.team_id).await else {
        return Outcome::NoSite;
    };
    if !reaches(who, &site) {
        info!(team_id = %claims.team_id, "Atlassian link: the account can't reach the team's Jira site");
        return Outcome::WrongSite;
    }
    let user = super::foryou_link::user_of(&claims);
    match super::foryou_link::link_atlassian(state, &claims.team_id, &user, &who.account_id).await {
        Ok(()) => {
            super::foryou_link::name_account(state, &claims.team_id, &who.account_id, &who.name)
                .await;
            super::foryou::forget(state, &claims).await;
            info!(team_id = %claims.team_id, "For you: a person linked their Jira account with Atlassian");
            Outcome::Linked
        }
        Err(super::foryou_link::LinkError::Taken) => Outcome::Taken,
        Err(super::foryou_link::LinkError::Store) => Outcome::Server,
    }
}
