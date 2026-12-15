//! A team's own Microsoft Entra app registration, set in Settings, Sign-in,
//! Microsoft: the same way a team's Okta app is set.
//!
//! Sign in with Microsoft used to need the deployment's app (the
//! `microsoft_client_id` and `microsoft_client_secret` of the install's
//! secret), so a self-hosted operator had to edit Secrets Manager. Now the
//! owner (self-hosted: the organization's owner) can enter their own app:
//!
//! - **The app** (`pk = <team>`, `sk = SETTINGS#ENTRA_APP`, the live one;
//!   `SETTINGS#ENTRA_APP_DRAFT` while it is being tested): the tenant (a
//!   GUID, or on self-hosted `organizations` for an app any work or school
//!   account may use), the client id, and the client secret sealed with the
//!   deployment's KMS key exactly as an Okta client secret is
//!   (`oidc_signin::seal_for`, purpose `entra_client_secret`). The secret is
//!   never sent back by any answer and never logged.
//! - **Test sign-in**: saving the form saves a draft and starts a trip
//!   through the draft app at its tenant (Microsoft asks for the password
//!   again). The token is checked as a real sign-in's is: the code
//!   exchange with the draft's secret, Microsoft's signing keys, the client
//!   id, the nonce, an issuer that is exactly the tenant's (or, for
//!   `organizations`, the token's own work tenant), and an email Microsoft
//!   vouches for (`xms_edov`). The result is recorded as the member's who
//!   ran it.
//! - **Save**: the draft becomes the live app only after the owner's own
//!   Test sign-in of exactly it within the last hour
//!   (`oidc_signin::CLIENT_TEST_MAX_SECS`, the rule a new Okta app and a
//!   tenant follow). While the team requires single sign-on with Microsoft
//!   the owner also has to be signed in through the team's tenant and have
//!   tested as that same account, so a new app never locks anyone out.
//! - **Which app a sign-in uses** (`app_for`, `plain_app`): the team's own
//!   live app when there is one, else the deployment's, so installs that
//!   have one keep working. A trip through a team's tenant uses the team's
//!   app; on self-hosted the organization's app also serves the plain Sign
//!   in with Microsoft button. Hosted CoderHelm's plain button stays on the
//!   deployment's app (it signs in people from every team).
//! - Every change and every test is written to the team's audit log.

use aws_sdk_dynamodb::types::{AttributeValue, Delete, TransactWriteItem};
use axum::{
    extract::{Extension, Query, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{info, warn};

use super::entra_sso;
use super::oauth_signin::{self, CallbackQuery, Provider, Reason, SignInFailure};
use super::oidc_signin::{self as oidc, Flow};
use super::require_sso::{self, SsoProvider};
use crate::models::Claims;
use crate::AppState;

type Item = HashMap<String, AttributeValue>;
type ApiError = (StatusCode, Json<Value>);

pub const APP_SK: &str = "SETTINGS#ENTRA_APP";
pub const APP_DRAFT_SK: &str = "SETTINGS#ENTRA_APP_DRAFT";
/// The KMS encryption context's purpose for a sealed Entra client secret.
pub const SEAL_PURPOSE: &str = "entra_client_secret";
/// The tenant of an app any work or school account may sign in to.
pub const ORGANIZATIONS: &str = "organizations";
/// The deployment's app signs in at Microsoft's common endpoint.
const COMMON: &str = "common";
const TEST_AUD: &str = "entra_app_test";
const P: Provider = Provider::Microsoft;

fn attr_s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn s<'a>(item: &'a Item, k: &str) -> &'a str {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .map_or("", String::as_str)
}

fn opt(item: &Item, k: &str) -> Option<String> {
    Some(s(item, k))
        .filter(|v| !v.is_empty())
        .map(str::to_string)
}

fn fail(code: StatusCode, msg: &str) -> ApiError {
    (code, Json(json!({ "error": msg })))
}

fn fail_code(code: StatusCode, msg: &str, key: &str) -> ApiError {
    (code, Json(json!({ "error": msg, "code": key })))
}

fn internal(context: &str, e: impl std::fmt::Display) -> ApiError {
    tracing::error!("{context}: {e}");
    fail(
        StatusCode::INTERNAL_SERVER_ERROR,
        "Something went wrong on our side. Try again.",
    )
}

// ── The stored app ──────────────────────────────────────────────────

/// A team's (self-hosted: the organization's) own Entra app, live or draft.
/// The secret is only ever held sealed here.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct EntraApp {
    pub team_id: String,
    /// A tenant GUID (lowercase), or `organizations`.
    pub tenant: String,
    pub client_id: String,
    /// Sealed with the deployment's KMS key, base64.
    pub secret_sealed: String,
    /// The last Test sign-in of exactly these values: when, by which
    /// member, as which tenant and object id, with which verified email.
    pub tested_at: Option<String>,
    pub tested_by: Option<String>,
    pub tested_tid: Option<String>,
    pub tested_oid: Option<String>,
    pub tested_email: Option<String>,
    pub updated_at: Option<String>,
    pub updated_by: Option<String>,
}

impl std::fmt::Debug for EntraApp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EntraApp")
            .field("team_id", &self.team_id)
            .field("tenant", &self.tenant)
            .field("client_id", &self.client_id)
            .field("has_secret", &!self.secret_sealed.is_empty())
            .field("tested_at", &self.tested_at)
            .finish_non_exhaustive()
    }
}

impl EntraApp {
    pub fn from_item(item: &Item) -> Option<EntraApp> {
        let client_id = s(item, "client_id");
        if client_id.is_empty() {
            return None;
        }
        Some(EntraApp {
            team_id: s(item, "pk").to_string(),
            tenant: s(item, "tenant").to_lowercase(),
            client_id: client_id.to_string(),
            secret_sealed: s(item, "client_secret_sealed").to_string(),
            tested_at: opt(item, "tested_at"),
            tested_by: opt(item, "tested_by"),
            tested_tid: opt(item, "tested_tid"),
            tested_oid: opt(item, "tested_oid"),
            tested_email: opt(item, "tested_email"),
            updated_at: opt(item, "updated_at"),
            updated_by: opt(item, "updated_by"),
        })
    }

    fn to_item(&self, sk: &str) -> Item {
        let mut item = HashMap::from([
            ("pk".to_string(), attr_s(&self.team_id)),
            ("sk".to_string(), attr_s(sk)),
            ("tenant".to_string(), attr_s(&self.tenant)),
            ("client_id".to_string(), attr_s(&self.client_id)),
            (
                "client_secret_sealed".to_string(),
                attr_s(&self.secret_sealed),
            ),
        ]);
        for (k, v) in [
            ("tested_at", &self.tested_at),
            ("tested_by", &self.tested_by),
            ("tested_tid", &self.tested_tid),
            ("tested_oid", &self.tested_oid),
            ("tested_email", &self.tested_email),
            ("updated_at", &self.updated_at),
            ("updated_by", &self.updated_by),
        ] {
            if let Some(v) = v {
                item.insert(k.to_string(), attr_s(v));
            }
        }
        item
    }

    /// What an admin sees: never the secret, sealed or not.
    pub fn public(&self) -> Value {
        json!({
            "tenant": self.tenant,
            "client_id": self.client_id,
            "has_secret": !self.secret_sealed.is_empty(),
            "tested_at": self.tested_at,
            "tested_email": self.tested_email,
            "updated_at": self.updated_at,
            "updated_by": self.updated_by,
        })
    }
}

/// The app a trip to Microsoft uses: its client id and secret, and the
/// tenant it signs in at. Never printed with its secret.
#[derive(Clone)]
pub struct MsApp {
    pub client_id: String,
    secret: String,
    /// A tenant GUID, `organizations`, or `common` (the deployment's app).
    pub tenant: String,
    /// The team's own app, not the deployment's.
    pub own: bool,
}

impl std::fmt::Debug for MsApp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MsApp")
            .field("client_id", &self.client_id)
            .field("tenant", &self.tenant)
            .field("own", &self.own)
            .finish_non_exhaustive()
    }
}

impl MsApp {
    pub fn secret(&self) -> &str {
        &self.secret
    }

    /// The deployment's own app, from the install's secret.
    pub fn deployment(state: &AppState) -> Option<MsApp> {
        oidc::microsoft_client(state).map(|(id, secret)| MsApp {
            client_id: id.to_string(),
            secret: secret.to_string(),
            tenant: COMMON.into(),
            own: false,
        })
    }

    pub fn authorize_endpoint(&self) -> String {
        format!(
            "{}/{}/oauth2/v2.0/authorize",
            oidc::MS_AUTHORITY,
            self.tenant
        )
    }

    pub fn token_endpoint(&self) -> String {
        format!("{}/{}/oauth2/v2.0/token", oidc::MS_AUTHORITY, self.tenant)
    }

    /// The issuer its tokens must carry: exactly the tenant's for a tenant
    /// GUID, else the token's own tenant (checked by `token_tenant_ok`).
    pub fn issuer(&self) -> Option<String> {
        oidc::is_guid(&self.tenant).then(|| entra_sso::tenant_issuer(&self.tenant))
    }
}

/// A tenant an owner typed: a GUID, or on self-hosted `organizations`.
/// Never the personal accounts' tenant, `common` or `consumers`.
pub fn clean_tenant(input: &str, self_hosted: bool) -> Result<String, &'static str> {
    let t = input.trim().to_lowercase();
    if t == ORGANIZATIONS {
        return if self_hosted {
            Ok(t)
        } else {
            Err("Enter your tenant ID: a GUID such as 00000000-0000-0000-0000-000000000000 (Microsoft Entra admin center, Overview).")
        };
    }
    entra_sso::clean_tid(&t)
}

/// An Application (client) ID: a GUID.
pub fn clean_client_id(input: &str) -> Result<String, &'static str> {
    let c = input.trim().to_lowercase();
    if !oidc::is_guid(&c) {
        return Err("Enter the Application (client) ID from your Entra app's Overview: a GUID.");
    }
    Ok(c)
}

/// Whether an app at `tenant` can sign people in through the team's tenant
/// `tid`: an `organizations` app can, a single-tenant one only for its own
/// tenant. Pure.
pub fn serves_tenant(tenant: &str, tid: &str) -> bool {
    tenant == ORGANIZATIONS || tenant.eq_ignore_ascii_case(tid)
}

pub async fn load(state: &AppState, team: &str, sk: &str) -> Result<Option<EntraApp>, String> {
    if team.is_empty() {
        return Ok(None);
    }
    let out = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(team))
        .key("sk", attr_s(sk))
        .consistent_read(true)
        .send()
        .await
        .map_err(|e| format!("{e}"))?;
    Ok(out.item().and_then(EntraApp::from_item))
}

async fn put(state: &AppState, app: &EntraApp, sk: &str) -> Result<(), String> {
    state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .set_item(Some(app.to_item(sk)))
        .send()
        .await
        .map(|_| ())
        .map_err(|e| format!("{e}"))
}

async fn delete(state: &AppState, team: &str, sk: &str) -> Result<(), String> {
    state
        .dynamo
        .delete_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(team))
        .key("sk", attr_s(sk))
        .send()
        .await
        .map(|_| ())
        .map_err(|e| format!("{e}"))
}

async fn open(state: &AppState, app: &EntraApp) -> Result<MsApp, String> {
    let secret = oidc::unseal_for(state, &app.team_id, SEAL_PURPOSE, &app.secret_sealed).await?;
    Ok(MsApp {
        client_id: app.client_id.clone(),
        secret,
        tenant: app.tenant.clone(),
        own: true,
    })
}

// ── Which app a sign-in uses ────────────────────────────────────────

/// The app for a trip through `team`'s tenant (self-hosted: the
/// organization's): the team's own live app, else the deployment's.
pub async fn app_for(state: &AppState, team: &str) -> Result<Option<MsApp>, String> {
    match load(state, team, APP_SK).await? {
        Some(app) => open(state, &app).await.map(Some),
        None => Ok(MsApp::deployment(state)),
    }
}

/// The organization's team on a self-hosted install.
async fn org_team(state: &AppState) -> Result<Option<String>, String> {
    if !super::sign_in::applies() {
        return Ok(None);
    }
    Ok(super::sign_in::load_org(state).await?.map(|o| o.team_id))
}

/// The app for the plain Sign in with Microsoft button: on self-hosted the
/// organization's own app when it has one; else the deployment's.
pub async fn plain_app(state: &AppState) -> Result<Option<MsApp>, String> {
    match org_team(state).await? {
        Some(team) => app_for(state, &team).await,
        None => Ok(MsApp::deployment(state)),
    }
}

/// Whether a trip through `team`'s tenant has an app: its own or the
/// deployment's. A failed read counts as none (fails closed).
pub async fn ready_for(state: &AppState, team: &str) -> bool {
    MsApp::deployment(state).is_some()
        || load(state, team, APP_SK)
            .await
            .ok()
            .flatten()
            .is_some_and(|a| !a.secret_sealed.is_empty())
}

/// Whether the plain Sign in with Microsoft button works on this install.
pub async fn plain_ready(state: &AppState) -> bool {
    if MsApp::deployment(state).is_some() {
        return true;
    }
    match org_team(state).await {
        Ok(Some(team)) => ready_for(state, &team).await,
        _ => false,
    }
}

/// Whether a checked token is from the tenant the app is for: exactly the
/// tenant for a GUID (and the tenant's own member, not a guest), any work
/// or school tenant for `organizations`, never personal accounts. Pure.
pub fn token_tenant_ok(claims: &Value, tenant: &str) -> Result<(), &'static str> {
    let tid = claims["tid"].as_str().unwrap_or_default().to_lowercase();
    if tid.is_empty() || !oidc::is_guid(&tid) || tid == entra_sso::CONSUMER_TENANT {
        return Err("the token is not from a work or school tenant");
    }
    if tenant == ORGANIZATIONS || tenant == COMMON {
        return Ok(());
    }
    entra_sso::tenant_of(claims, tenant)
        .map(|_| ())
        .map_err(|_| "the token is not from the app's tenant")
}

// ── Test sign-in ────────────────────────────────────────────────────

/// Where a Test sign-in of the app lands: Settings, Sign-in, Microsoft.
pub fn test_result_url(app_url: &str, outcome: Result<(), &str>) -> String {
    let base = format!(
        "{}/settings/sign-in/microsoft/",
        app_url.trim_end_matches('/')
    );
    match outcome {
        Ok(()) => format!("{base}?microsoft_app_test=passed#app"),
        Err(c) => format!(
            "{base}?microsoft_app_test=failed&reason={}#app",
            urlencoding::encode(c)
        ),
    }
}

fn test_redirect(state: &AppState, outcome: Result<(), &str>) -> Response {
    let mut resp = (
        StatusCode::FOUND,
        [(header::LOCATION, test_result_url(oidc::app(state), outcome))],
    )
        .into_response();
    for c in oauth_signin::clear_cookies(P) {
        if let Ok(v) = HeaderValue::from_str(&c) {
            resp.headers_mut().append(header::SET_COOKIE, v);
        }
    }
    resp
}

/// The trip through the draft app at its tenant; Microsoft asks for the
/// password again.
fn start_test(state: &AppState, draft: &EntraApp, by: &str) -> Result<Response, String> {
    let mut flow = Flow::new(P, &draft.team_id, true);
    flow.app = true;
    flow.by = by.to_string();
    let cookie = oidc::flow_cookie(P, &flow, &state.secrets.jwt_secret)?;
    let csrf = oidc::random_token();
    let redirect_uri = oidc::microsoft_redirect_uri(oidc::api(state));
    let challenge = oidc::pkce_challenge(&flow.verifier);
    let url = oidc::authorize_url(
        &format!(
            "{}/{}/oauth2/v2.0/authorize",
            oidc::MS_AUTHORITY,
            draft.tenant
        ),
        &[
            ("client_id", draft.client_id.as_str()),
            ("response_type", "code"),
            ("redirect_uri", &redirect_uri),
            ("response_mode", "query"),
            ("scope", "openid email profile"),
            ("state", &csrf),
            ("nonce", &flow.nonce),
            ("code_challenge", &challenge),
            ("code_challenge_method", "S256"),
            ("prompt", "login"),
        ],
    );
    Ok(oidc::to_provider(P, &url, &csrf, &cookie))
}

#[derive(Deserialize)]
pub struct TicketQuery {
    #[serde(default)]
    pub ticket: String,
}

/// GET /auth/microsoft/app/test?ticket=...: only in the browser of the
/// member who asked, from their own session.
pub async fn test_begin(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<TicketQuery>,
) -> Response {
    let Some(t) = oidc::read_signed_ticket(&q.ticket, TEST_AUD, &state.secrets.jwt_secret) else {
        return test_redirect(&state, Err("expired"));
    };
    let session = oidc::session_of(&state, &headers).await.map(|(c, _)| c);
    if !oidc::ticket_is_theirs(&t, session.as_ref()) {
        return test_redirect(&state, Err("not_yours"));
    }
    let draft = match load(&state, t.team(), APP_DRAFT_SK).await {
        Ok(Some(d)) => d,
        Ok(None) => return test_redirect(&state, Err("no_draft")),
        Err(e) => {
            warn!(error = %e, "Entra app draft not read");
            return test_redirect(&state, Err("server"));
        }
    };
    match start_test(&state, &draft, t.by()) {
        Ok(r) => r,
        Err(e) => {
            warn!(error = %e, "Entra app test did not start");
            test_redirect(&state, Err("server"))
        }
    }
}

/// The checked claims of a trip through the draft app.
async fn draft_claims(
    state: &AppState,
    cookies: &str,
    params: &CallbackQuery,
    flow: &Flow,
    draft: &EntraApp,
) -> Result<Value, SignInFailure> {
    let code = oauth_signin::check_callback(P, cookies, params)?;
    let app = open(state, draft)
        .await
        .map_err(|e| SignInFailure::new(P, Reason::Server, "secret", e))?;
    let id_token = oidc::exchange(
        oidc::idp(),
        &app.token_endpoint(),
        &app.client_id,
        app.secret(),
        oidc::ClientAuth::Post,
        code,
        &oidc::microsoft_redirect_uri(oidc::api(state)),
        &flow.verifier,
    )
    .await
    .map_err(|e| SignInFailure::new(P, Reason::Provider, "token_exchange", e))?;
    let jwks = oidc::keys(oidc::idp(), oidc::MS_KEYS)
        .await
        .map_err(|e| SignInFailure::new(P, Reason::Provider, "keys", e))?;
    let exact = app.issuer();
    let claims = oidc::verify_id_token(
        &id_token,
        &jwks,
        &oidc::Expect {
            issuer: match &exact {
                Some(i) => oidc::Issuer::Exact(i),
                None => oidc::Issuer::MicrosoftTenant,
            },
            client_id: &app.client_id,
            nonce: &flow.nonce,
            now: chrono::Utc::now().timestamp() as u64,
        },
    )
    .map_err(|e| SignInFailure::new(P, Reason::Provider, "id_token", e))?;
    token_tenant_ok(&claims, &app.tenant)
        .map_err(|e| SignInFailure::new(P, Reason::NotOnTeam, "tenant", e))?;
    Ok(claims)
}

/// Records a passed Test sign-in on the draft, only while the draft is
/// exactly the one tested (a draft saved since needs its own test).
/// Returns the verified email it signed in as.
pub async fn record_test(
    state: &AppState,
    draft: &EntraApp,
    claims: &Value,
    by: &str,
) -> Result<String, &'static str> {
    token_tenant_ok(claims, &draft.tenant).map_err(|_| "other_tenant")?;
    let email = oidc::microsoft_email(claims).map_err(|_| "no_verified_email")?;
    let tid = claims["tid"].as_str().unwrap_or_default().to_lowercase();
    let oid = claims["oid"].as_str().unwrap_or_default();
    if oid.is_empty() || by.is_empty() {
        return Err("server");
    }
    state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&draft.team_id))
        .key("sk", attr_s(APP_DRAFT_SK))
        .update_expression(
            "SET tested_at = :t, tested_by = :b, tested_tid = :tid, tested_oid = :o, tested_email = :e",
        )
        .condition_expression("tenant = :tn AND client_id = :c AND client_secret_sealed = :s")
        .expression_attribute_values(":t", attr_s(&chrono::Utc::now().to_rfc3339()))
        .expression_attribute_values(":b", attr_s(by))
        .expression_attribute_values(":tid", attr_s(&tid))
        .expression_attribute_values(":o", attr_s(oid))
        .expression_attribute_values(":e", attr_s(&email))
        .expression_attribute_values(":tn", attr_s(&draft.tenant))
        .expression_attribute_values(":c", attr_s(&draft.client_id))
        .expression_attribute_values(":s", attr_s(&draft.secret_sealed))
        .send()
        .await
        .map_err(|_| "changed")?;
    Ok(email)
}

/// The end of a Test sign-in of the draft app (`flow.app`). Nobody is
/// signed in; the outcome goes to the audit log and back to Settings.
pub async fn test_return(
    state: &AppState,
    cookies: &str,
    params: &CallbackQuery,
    flow: &Flow,
) -> Response {
    let draft = match load(state, &flow.team, APP_DRAFT_SK).await {
        Ok(Some(d)) => d,
        _ => return test_redirect(state, Err("no_draft")),
    };
    let claims = match draft_claims(state, cookies, params, flow, &draft).await {
        Ok(c) => c,
        Err(f) => {
            warn!(
                step = f.step,
                reason = f.reason.code(),
                "Entra app test sign-in failed"
            );
            let code = match (f.step, f.reason) {
                (_, Reason::Cancelled) => "cancelled",
                (_, Reason::Expired) => "expired",
                ("tenant", _) => "other_tenant",
                ("token_exchange", _) => "token_exchange",
                ("id_token", _) => "id_token",
                _ => "server",
            };
            require_sso::audit_system(
                state,
                &draft.team_id,
                format!(
                    "Microsoft Entra app test sign-in failed ({code}): client {} in {}",
                    draft.client_id, draft.tenant
                ),
            )
            .await;
            return test_redirect(state, Err(code));
        }
    };
    match record_test(state, &draft, &claims, &flow.by).await {
        Ok(email) => {
            info!(team_id = %draft.team_id, "Entra app test sign-in passed");
            // One Test sign-in on the page: it also tests the team's tenant
            // when the app is at exactly that tenant (every check the
            // tenant's own test makes ran, its email domain checked too).
            tenant_tested_too(state, &draft, &claims, &flow.by, &email).await;
            require_sso::audit_system(
                state,
                &draft.team_id,
                format!(
                    "Microsoft Entra app test sign-in passed as {email}: client {} in {}",
                    draft.client_id, draft.tenant
                ),
            )
            .await;
            test_redirect(state, Ok(()))
        }
        Err(code) => {
            require_sso::audit_system(
                state,
                &draft.team_id,
                format!(
                    "Microsoft Entra app test sign-in failed ({code}): client {} in {}",
                    draft.client_id, draft.tenant
                ),
            )
            .await;
            test_redirect(state, Err(code))
        }
    }
}

/// Records the app's passed test on the team's tenant setup too, when the
/// app signs in at exactly that tenant and (hosted) the email is at one of
/// its domains. Returns whether it did.
pub async fn tenant_tested_too(
    state: &AppState,
    draft: &EntraApp,
    claims: &Value,
    by: &str,
    email: &str,
) -> bool {
    let Ok(Some(setup)) = entra_sso::load(state, &draft.team_id).await else {
        return false;
    };
    if !tenant_counts_for(&setup, &draft.tenant, email, super::sign_in::applies()) {
        return false;
    }
    let oid = claims["oid"].as_str().unwrap_or_default();
    entra_sso::mark_tested(state, &setup, by, oid, email).await
}

/// Whether an app test at `tenant` as `email` is also a test of `setup`:
/// the same tenant GUID, and on hosted an email at one of its domains. Pure.
pub fn tenant_counts_for(
    setup: &entra_sso::EntraSetup,
    tenant: &str,
    email: &str,
    self_hosted: bool,
) -> bool {
    oidc::is_guid(tenant)
        && setup.tid.eq_ignore_ascii_case(tenant)
        && (self_hosted
            || super::sign_in::email_domain(email).is_some_and(|d| setup.domains.contains(&d)))
}

/// Whether `claims` may make `draft` the live app now: the owner, after
/// their own Test sign-in of exactly it within the last hour; and while the
/// team requires single sign-on with Microsoft, from their own session
/// through the team's tenant, having tested as that same account. Pure.
pub fn may_save(
    claims: &Claims,
    draft: &EntraApp,
    required_tenant: Option<&str>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<(), &'static str> {
    if claims.role != "owner" || claims.support_view.is_some() {
        return Err("Only the owner can save the Microsoft Entra app.");
    }
    if draft.tested_by.as_deref() != Some(claims.sub.as_str()) || draft.tested_oid.is_none() {
        return Err("Run Test sign-in with your own Microsoft account first.");
    }
    let fresh = draft
        .tested_at
        .as_deref()
        .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
        .is_some_and(|t| {
            (now - t.with_timezone(&chrono::Utc)).num_seconds() <= oidc::CLIENT_TEST_MAX_SECS
        });
    if !fresh {
        return Err("Run Test sign-in again: the last one is over an hour old.");
    }
    if let Some(tid) = required_tenant {
        let tested = entra_sso::entra_id(
            draft.tested_tid.as_deref().unwrap_or_default(),
            draft.tested_oid.as_deref().unwrap_or_default(),
        );
        let mine = claims.entra.as_deref() == Some(tested.as_str());
        if !mine || draft.tested_tid.as_deref() != Some(tid) {
            return Err("Single sign-on with Microsoft is required: sign in through your tenant, then run Test sign-in with the new app as that same account.");
        }
    }
    Ok(())
}

// ── Settings, Sign-in, Microsoft ────────────────────────────────────

fn admin(claims: &Claims) -> Result<(), ApiError> {
    claims
        .require_role(3)
        .map_err(|_| fail(StatusCode::FORBIDDEN, "Only admins and owners can do that."))
}

fn owner(claims: &Claims) -> Result<(), ApiError> {
    if claims.role != "owner" || claims.support_view.is_some() {
        return Err(fail_code(
            StatusCode::FORBIDDEN,
            "Only the owner can save or remove the Microsoft Entra app.",
            "owner_only",
        ));
    }
    Ok(())
}

async fn setup_team(state: &AppState, claims: &Claims) -> Result<String, ApiError> {
    require_sso::rule_team(state, claims)
        .await
        .map_err(|e| internal("Organization not read", e))?
        .ok_or_else(|| fail(StatusCode::NOT_FOUND, "This team isn't the organization."))
}

async fn view(state: &AppState, team: &str) -> Result<Value, ApiError> {
    let live = load(state, team, APP_SK)
        .await
        .map_err(|e| internal("Entra app not read", e))?;
    let draft = load(state, team, APP_DRAFT_SK)
        .await
        .map_err(|e| internal("Entra app draft not read", e))?;
    let tenant = entra_sso::load(state, team)
        .await
        .map_err(|e| internal("Microsoft setup not read", e))?;
    Ok(json!({
        "redirect_uri": oidc::microsoft_redirect_uri(oidc::api(state)),
        "live": live.as_ref().map(EntraApp::public),
        "draft": draft.as_ref().map(EntraApp::public),
        "deployment_app": MsApp::deployment(state).is_some(),
        "tenant_id": tenant.map(|t| t.tid),
        "self_hosted": super::sign_in::applies(),
    }))
}

/// GET /api/sign-in/microsoft/app: the team's (self-hosted: the
/// organization's) own Entra app and its draft, without their secrets, and
/// the redirect URI to copy into Entra.
pub async fn app_get(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, ApiError> {
    admin(&claims)?;
    let team = setup_team(&state, &claims).await?;
    Ok(Json(view(&state, &team).await?))
}

#[derive(Deserialize)]
pub struct DraftBody {
    pub tenant: String,
    pub client_id: String,
    /// Empty or missing: keep the secret already saved (draft, else live).
    #[serde(default)]
    pub client_secret: Option<String>,
    /// The page has one tenant field for the app and the team's tenant:
    /// when the team's tenant is set up and differs, write it too (the
    /// owner's alone, refused while the rule requires Microsoft, and a new
    /// tenant drops every link, as saving it directly does).
    #[serde(default)]
    pub with_tenant: bool,
}

/// The sealed secret to keep when the secret box is left empty: only one
/// saved for exactly this tenant and client id. Pure.
pub fn kept_secret(saved: &[Option<EntraApp>], tenant: &str, client_id: &str) -> Option<String> {
    saved
        .iter()
        .flatten()
        .find(|a| a.tenant == tenant && a.client_id == client_id && !a.secret_sealed.is_empty())
        .map(|a| a.secret_sealed.clone())
}

/// The refusal when the app can't serve the team's tenant: a single-tenant
/// app for another tenant than the one set up below it.
fn tenant_mismatch(app_tenant: &str, tid: &str) -> ApiError {
    fail_code(
        StatusCode::BAD_REQUEST,
        &format!("This app is for tenant {app_tenant}, but your team's tenant is {tid}. Use the app registered in your tenant{}.", if super::sign_in::applies() { ", or organizations for a multi-tenant app" } else { "" }),
        "tenant_mismatch",
    )
}

/// POST /api/sign-in/microsoft/app/test: saves the values as the draft
/// (the secret sealed) and answers the Test sign-in link. Nothing changes
/// for anyone signing in until a tested draft is saved.
pub async fn app_test(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<DraftBody>,
) -> Result<Json<Value>, ApiError> {
    admin(&claims)?;
    let team = setup_team(&state, &claims).await?;
    let tenant = clean_tenant(&body.tenant, super::sign_in::applies())
        .map_err(|m| fail(StatusCode::BAD_REQUEST, m))?;
    let client_id =
        clean_client_id(&body.client_id).map_err(|m| fail(StatusCode::BAD_REQUEST, m))?;
    // A tenant to write with the draft: the shared field changed it.
    let mut move_tenant: Option<entra_sso::EntraSetup> = None;
    if let Some(t) = entra_sso::load(&state, &team)
        .await
        .map_err(|e| internal("Microsoft setup not read", e))?
    {
        if !serves_tenant(&tenant, &t.tid) {
            if !body.with_tenant || !oidc::is_guid(&tenant) {
                return Err(tenant_mismatch(&tenant, &t.tid));
            }
            owner(&claims)?;
            move_tenant = Some(t);
        }
    }
    let new_secret = body
        .client_secret
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty());
    let draft_before = load(&state, &team, APP_DRAFT_SK)
        .await
        .map_err(|e| internal("Entra app draft not read", e))?;
    let live = load(&state, &team, APP_SK)
        .await
        .map_err(|e| internal("Entra app not read", e))?;
    let rotated = new_secret.is_some();
    let secret_sealed = match new_secret {
        Some(v) if v.len() > 500 => {
            return Err(fail(
                StatusCode::BAD_REQUEST,
                "That client secret is too long.",
            ))
        }
        Some(v) => oidc::seal_for(&state, &team, SEAL_PURPOSE, v)
            .await
            .map_err(|e| internal("Entra secret not sealed", e))?,
        // A saved secret is reused only for the same tenant and client: it
        // is never sent to another app.
        None => kept_secret(&[draft_before, live], &tenant, &client_id).ok_or_else(|| {
            fail(
                StatusCode::BAD_REQUEST,
                "Enter the client secret from your Entra app. A saved secret is kept only while the tenant and Client ID stay the same.",
            )
        })?,
    };
    let draft = EntraApp {
        team_id: team.clone(),
        tenant,
        client_id,
        secret_sealed,
        updated_at: Some(chrono::Utc::now().to_rfc3339()),
        updated_by: Some(claims.display_name()),
        ..Default::default()
    };
    if let Some(t) = move_tenant {
        entra_sso::store_tenant(
            &state,
            &claims,
            &team,
            draft.tenant.clone(),
            t.domains,
            false,
        )
        .await?;
    }
    put(&state, &draft, APP_DRAFT_SK)
        .await
        .map_err(|e| internal("Entra app draft not saved", e))?;
    require_sso::audit(
        &state,
        &claims,
        &team,
        format!(
            "Microsoft Entra app test sign-in started: client {} in {}{}",
            draft.client_id,
            draft.tenant,
            if rotated { ", new client secret" } else { "" }
        ),
    )
    .await;
    let ticket = oidc::signed_ticket(&team, &claims.sub, TEST_AUD, &state.secrets.jwt_secret)
        .map_err(|e| internal("Test link not made", e))?;
    Ok(Json(json!({
        "test_url": format!("{}/auth/microsoft/app/test?ticket={ticket}", oidc::api(&state).trim_end_matches('/')),
        "draft": draft.public(),
    })))
}

#[derive(Deserialize)]
pub struct SaveBody {
    /// The draft the owner reviewed: its tenant, client id and `updated_at`.
    #[serde(default)]
    pub tenant: Option<String>,
    #[serde(default)]
    pub client_id: Option<String>,
    #[serde(default)]
    pub updated_at: Option<String>,
}

/// The draft the owner saw is the one saved. Pure.
pub fn draft_matches(draft: &EntraApp, body: &SaveBody) -> bool {
    body.tenant.as_deref() == Some(draft.tenant.as_str())
        && body.client_id.as_deref() == Some(draft.client_id.as_str())
        && body.updated_at.as_deref() == draft.updated_at.as_deref()
}

/// POST /api/sign-in/microsoft/app/save: the tested draft becomes the live
/// app, used from the next sign-in on.
pub async fn app_save(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<SaveBody>,
) -> Result<Json<Value>, ApiError> {
    admin(&claims)?;
    owner(&claims)?;
    let team = setup_team(&state, &claims).await?;
    let Some(draft) = load(&state, &team, APP_DRAFT_SK)
        .await
        .map_err(|e| internal("Entra app draft not read", e))?
    else {
        return Err(fail(StatusCode::NOT_FOUND, "There's nothing new to save."));
    };
    if !draft_matches(&draft, &body) {
        return Err(fail(
            StatusCode::CONFLICT,
            "These settings changed since you last looked. Check them again before saving.",
        ));
    }
    let tenant = entra_sso::load(&state, &team)
        .await
        .map_err(|e| internal("Microsoft setup not read", e))?;
    if let Some(t) = &tenant {
        if !serves_tenant(&draft.tenant, &t.tid) {
            return Err(tenant_mismatch(&draft.tenant, &t.tid));
        }
    }
    let rule = super::sign_in::team_rule(&state, &team)
        .await
        .map_err(|e| internal("Sign-in rules not read", e))?;
    let required = (rule.require_sso == Some(SsoProvider::Microsoft))
        .then(|| tenant.as_ref().map(|t| t.tid.as_str()).unwrap_or("-"));
    may_save(&claims, &draft, required, chrono::Utc::now())
        .map_err(|m| fail_code(StatusCode::CONFLICT, m, "test_first"))?;
    let live = EntraApp {
        updated_at: Some(chrono::Utc::now().to_rfc3339()),
        updated_by: Some(claims.display_name()),
        ..draft.clone()
    };
    put(&state, &live, APP_SK)
        .await
        .map_err(|e| internal("Entra app not saved", e))?;
    let _ = delete(&state, &team, APP_DRAFT_SK).await;
    require_sso::audit(
        &state,
        &claims,
        &team,
        format!(
            "Microsoft Entra app saved: client {} in {}, tested as {}; Microsoft sign-in uses it",
            live.client_id,
            live.tenant,
            live.tested_email.as_deref().unwrap_or("the owner")
        ),
    )
    .await;
    info!(team_id = %team, "Entra app saved");
    Ok(Json(view(&state, &team).await?))
}

/// DELETE /api/sign-in/microsoft/app: remove the team's own app (and any
/// draft). Microsoft sign-in goes back to the deployment's app. Refused
/// while the team requires single sign-on with Microsoft.
pub async fn app_delete(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, ApiError> {
    admin(&claims)?;
    owner(&claims)?;
    let team = setup_team(&state, &claims).await?;
    let del = Delete::builder()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&team))
        .key("sk", attr_s(APP_SK))
        .build()
        .map_err(|e| internal("Entra app not removed", e))?;
    require_sso::while_rule_off(
        &state,
        &team,
        Some(SsoProvider::Microsoft),
        vec![TransactWriteItem::builder().delete(del).build()],
    )
    .await?;
    let _ = delete(&state, &team, APP_DRAFT_SK).await;
    require_sso::audit(
        &state,
        &claims,
        &team,
        if MsApp::deployment(&state).is_some() {
            "Microsoft Entra app removed; Microsoft sign-in uses the install's app again".into()
        } else {
            "Microsoft Entra app removed; Microsoft sign-in is off until an app is added".into()
        },
    )
    .await;
    Ok(Json(view(&state, &team).await?))
}

/// DELETE /api/sign-in/microsoft/app/draft: drop the untested changes.
pub async fn app_discard_draft(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, ApiError> {
    admin(&claims)?;
    let team = setup_team(&state, &claims).await?;
    delete(&state, &team, APP_DRAFT_SK)
        .await
        .map_err(|e| internal("Entra app draft not removed", e))?;
    require_sso::audit(
        &state,
        &claims,
        &team,
        "Microsoft Entra app changes discarded".into(),
    )
    .await;
    Ok(Json(view(&state, &team).await?))
}

#[cfg(test)]
#[path = "entra_app_tests.rs"]
mod tests;
