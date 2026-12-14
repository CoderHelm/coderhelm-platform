//! Relay billing (spec 8, 15.2; task 3), both sides.
//!
//! Hosted side:
//! - [`gate`]: the billed parts (token broker, Jira relay, integration
//!   sign-ins, email through CoderHelm, new names) ask it first. The first
//!   billed call starts the install's free month; a stopped install that
//!   understands the answer gets a signed 402 `relay_unpaid`. Before
//!   go-live (`BILLING_FLAGS.enforced` off) and for releases older than
//!   `RELAY_BILLING_MIN_VERSION`, nothing is ever refused.
//! - `GET /hybrid/billing/status` and `POST /hybrid/billing/link-start`
//!   (signed by the install).
//! - `GET|POST /api/relay/link/{token}`: the link page on app.coderhelm.com;
//!   `POST /api/relay/subscribe` (+ `/confirm`), `DELETE
//!   /api/relay/installs/{install}`: paying and stopping, for people who
//!   manage billing on the team that pays.
//!
//! Install side (self-hosted, install admins):
//! - `GET /api/system/hybrid/billing`: the hosted status, kept on the
//!   install at `SYSTEM`/`HYBRID_BILLING` (no Stripe ids, no card data), read
//!   again from the hosted side when 15 minutes old.
//! - `POST /api/system/hybrid/billing/link`: starts a link (a one-hour URL
//!   and a 6-digit code to show).

use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::{
    body::Bytes,
    extract::{OriginalUri, Path, Query, State},
    http::{HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
    Extension, Json,
};
use chrono::Utc;
use common::billing::routes as billing_routes;
use common::billing::{
    self,
    api::{
        RelayInstallInfo, RelayLinkRequest, RelayLinkView, RelaySubscribeRequest, RelayTeamChoice,
    },
    relay::{self, CodeCheck, Decision},
    store::{self, Table},
    types::{BillingRow, Plan, RelayState},
    Template,
};
use common::hybrid::{client, names};
use serde::Deserialize;
use serde_json::{json, Value};
use tracing::warn;

use super::hybrid::{self, Install};
use crate::middleware::rate_limit::{self, ClientIp};
use crate::models::Claims;
use crate::permissions;
use crate::AppState;

type Reply = Result<Json<Value>, (StatusCode, Json<Value>)>;
type Fail = (StatusCode, Json<Value>);

fn fail(code: StatusCode, reason: &str, message: &str) -> Fail {
    (code, Json(json!({ "code": reason, "error": message })))
}

fn not_found() -> Fail {
    fail(StatusCode::NOT_FOUND, "not_found", "Not found.")
}

fn forbidden() -> Fail {
    fail(
        StatusCode::FORBIDDEN,
        "billing_forbidden",
        "Only people who can manage billing can do this. Ask an owner or admin.",
    )
}

fn paid_elsewhere_fail() -> Fail {
    fail(
        StatusCode::CONFLICT,
        "paid_by_another_team",
        "Another team pays for this install's relay. Ask them to stop paying for it in their Billing page first.",
    )
}

fn store_err(e: impl std::fmt::Display) -> Fail {
    warn!(error = %e, "relay billing: store error");
    fail(
        StatusCode::SERVICE_UNAVAILABLE,
        "store_unavailable",
        "Billing couldn't be read just now. Try again in a minute.",
    )
}

fn table() -> Option<Arc<dyn Table>> {
    billing::runtime().map(|rt| rt.table.clone())
}

/// The running deployment's billing effects (relay emails go through them).
fn effects() -> Arc<dyn billing::BillingEffects> {
    billing::runtime()
        .map(|rt| rt.effects())
        .unwrap_or_else(|| Arc::new(billing::NoEffects))
}

/// The install's address as people know it: its CoderHelm name, else its
/// CloudFront address.
pub fn install_address(i: &Install) -> String {
    if i.name.is_empty() {
        i.cloudfront.clone()
    } else {
        names::hostname(&i.name)
    }
}

// ── Hosted: the gate ─────────────────────────────────────────────────────

/// The release a signed call says it runs ([`relay::VERSION_HEADER`]).
pub fn caller_version(headers: &HeaderMap) -> Option<String> {
    headers
        .get(relay::VERSION_HEADER)
        .and_then(|v| v.to_str().ok())
        .and_then(common::release_use::version_of)
}

/// Every billed part asks this before it serves an install's call (8.5,
/// 13.1). Fails open on our own read errors: billing never stops work for
/// our fault.
pub async fn gate(state: &AppState, headers: &HeaderMap, install: &Install) -> Result<(), Fail> {
    let understands =
        relay::understands_either(caller_version(headers).as_deref(), &install.version);
    match decide_within(state, install, understands).await {
        Decision::Serve => Ok(()),
        Decision::Refuse { since } => {
            warn!(install = %install.id, metric = "RelayUnpaidRefused", "relay: refused, billing isn't set up");
            Err((
                StatusCode::PAYMENT_REQUIRED,
                Json(relay::unpaid_body(&install.id, &since)),
            ))
        }
    }
}

/// Whether hosted forwards GitHub and Jira events to an install now (the
/// relay part of 8.5). The install's stored release decides, as no call of
/// its own is in hand.
pub async fn forward_allowed(state: &AppState, install: &Install) -> bool {
    let understands = relay::understands_relay_billing(Some(install.version.as_str()));
    decide_within(state, install, understands).await == Decision::Serve
}

/// Whether a live event for this install is held instead of forwarded:
/// its relay doesn't serve it, or events held earlier still wait (they go
/// first, in the order they came, so this one waits behind them and the
/// replay is asked again). Before go-live nothing past the flags is read.
pub async fn holds_events(state: &AppState, install: &Install) -> bool {
    if !forward_allowed(state, install).await {
        return true;
    }
    let waiting = tokio::time::timeout(GATE_BUDGET, held_waiting(state, &install.id))
        .await
        .unwrap_or(false);
    if waiting {
        relay::request_replay(&install.id).await;
    }
    waiting
}

/// Whether the install has held events waiting (one key read, at most one
/// item), while billing is enforced.
async fn held_waiting(state: &AppState, install_id: &str) -> bool {
    let Some(t) = table() else {
        return false;
    };
    if billing::self_hosted() || !flags_cached(t.as_ref()).await.enforced {
        return false;
    }
    state
        .dynamo
        .query()
        .table_name(&state.config.settings_table_name)
        .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
        .expression_attribute_values(
            ":pk",
            AttributeValue::S(common::hybrid::relay::install_pk(install_id)),
        )
        .expression_attribute_values(
            ":p",
            AttributeValue::S(common::hybrid::relay::HELD_PREFIX.into()),
        )
        .limit(1)
        .send()
        .await
        .map(|r| r.count() > 0)
        .unwrap_or(false)
}

/// How long the gate may take on a billed call (token, forward, email):
/// past it the call is served. Billing never slows or stops the relay for
/// our own store's sake.
pub const GATE_BUDGET: std::time::Duration = std::time::Duration::from_millis(300);

/// `work` within [`GATE_BUDGET`], else `Serve`.
pub async fn within_budget(
    budget: std::time::Duration,
    work: impl std::future::Future<Output = Decision>,
) -> Decision {
    match tokio::time::timeout(budget, work).await {
        Ok(d) => d,
        Err(_) => {
            warn!(
                metric = "RelayGateTimeout",
                "relay: the gate ran out of time; served"
            );
            Decision::Serve
        }
    }
}

async fn decide_within(state: &AppState, install: &Install, understands: bool) -> Decision {
    within_budget(GATE_BUDGET, decide_for(state, install, understands)).await
}

/// The staff flags, read at most once a minute per instance (every billed
/// call asks whether billing is on).
async fn flags_cached(t: &dyn Table) -> billing::BillingFlags {
    use std::sync::Mutex;
    use std::time::{Duration, Instant};
    static CACHE: Mutex<Option<(Instant, billing::BillingFlags)>> = Mutex::new(None);
    if let Some((at, f)) = CACHE.lock().unwrap_or_else(|e| e.into_inner()).clone() {
        if at.elapsed() < Duration::from_secs(60) {
            return f;
        }
    }
    match store::get_flags(t).await {
        Ok(f) => {
            *CACHE.lock().unwrap_or_else(|e| e.into_inner()) = Some((Instant::now(), f.clone()));
            f
        }
        // Unreadable: billing off for this call (served, nothing written).
        Err(_) => billing::BillingFlags::default(),
    }
}

async fn decide_for(state: &AppState, install: &Install, understands: bool) -> Decision {
    let Some(t) = table() else {
        return Decision::Serve;
    };
    if billing::self_hosted() {
        return Decision::Serve;
    }
    // Before go-live nothing is read or written past the flags.
    let flags = flags_cached(t.as_ref()).await;
    if !flags.enforced {
        return Decision::Serve;
    }
    let now = Utc::now();
    let accounts: Vec<String> = hybrid::github_links(state, &install.id)
        .await
        .into_iter()
        .map(|l| l.account)
        .collect();
    match relay::gate(
        t.as_ref(),
        &flags,
        &install.id,
        &install.cloudfront,
        &accounts,
        understands,
        now,
    )
    .await
    {
        Ok((d, made)) => {
            if let Some(row) = made.filter(|r| r.state == RelayState::FreeMonth) {
                relay::notify(
                    t.as_ref(),
                    effects().as_ref(),
                    &row,
                    Template::RelayFreeStarted,
                    row.free_until.as_deref().unwrap_or(""),
                )
                .await;
            }
            d
        }
        Err(e) => {
            warn!(install = %install.id, error = %e, "relay: billing row unreadable; served");
            Decision::Serve
        }
    }
}

// ── Hosted: the install's own calls ──────────────────────────────────────

/// The hosted team's display name (`META.github_org`, which teams rename).
async fn team_name(state: &AppState, team: &str) -> Option<String> {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.table_name)
        .key("pk", AttributeValue::S(team.to_string()))
        .key("sk", AttributeValue::S("META".into()))
        .send()
        .await
        .ok()?
        .item()?
        .get("github_org")?
        .as_s()
        .ok()
        .cloned()
}

/// GET /hybrid/billing/status (signed): `RelayStatus`, signed by CoderHelm
/// on the way out. Never refused.
pub async fn status(
    State(state): State<Arc<AppState>>,
    method: Method,
    uri: OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> Reply {
    let install = hybrid::signed(&state, &headers, &method, &uri, &body).await?;
    let now = Utc::now();
    let row = match table() {
        Some(t) => relay::settle_checkout(t.as_ref(), effects().as_ref(), &install.id, now)
            .await
            .map_err(store_err)?,
        None => None,
    };
    let name = match row.as_ref().and_then(|r| r.billing_team.clone()) {
        Some(team) => team_name(&state, &team).await,
        None => None,
    };
    let v = relay::status_view(&install.id, row.as_ref(), name.as_deref(), now);
    let mut out = serde_json::to_value(&v).unwrap_or(Value::Null);
    // A row the launch script or staff never wrote and no billed call made
    // yet: nothing to bill.
    out["billed"] = json!(row.is_some());
    Ok(Json(out))
}

/// POST /hybrid/billing/link-start (signed): `{url, code, expires_at}`.
pub async fn link_start(
    State(state): State<Arc<AppState>>,
    method: Method,
    uri: OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> Reply {
    let install = hybrid::signed(&state, &headers, &method, &uri, &body).await?;
    let t = table().ok_or_else(not_found)?;
    rate_limit::allow_shared(&state, "relay-link-start", &install.id, 10, 3600)
        .await
        .map_err(|_| {
            fail(
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limited",
                "Too many links for this install. Try again in an hour.",
            )
        })?;
    let l = relay::link_start(t.as_ref(), &install.id, Utc::now())
        .await
        .map_err(store_err)?;
    hybrid::audit(&state, &install.id, "relay_link_started", json!({})).await;
    Ok(Json(json!({
        "url": format!(
            "{}/relay/billing?l={}",
            common::public_urls::app_url_from_env().trim_end_matches('/'),
            l.token
        ),
        "code": l.code,
        "expires_at": l.expires_at,
    })))
}

// ── Hosted: the link page ────────────────────────────────────────────────

/// Whether a role on a team may manage its billing (`billing.manage`, 14.1:
/// owners, admins and the Billing role). A custom role holds it only when
/// its capabilities say so.
pub fn may_manage(role: &str, custom_caps: Option<&[String]>) -> bool {
    match custom_caps {
        Some(caps) => caps.iter().any(|c| c == "billing.manage"),
        None => permissions::role_level(role) >= permissions::role_level("billing"),
    }
}

/// A session that may never pay: API keys, MCP agents, support views.
fn session_may_pay(claims: &Claims) -> bool {
    claims.api_key.is_none() && claims.support_view.is_none()
}

/// The person's role on a team (None: not a member, or only invited).
async fn role_on(state: &AppState, team: &str, sub: &str) -> Option<(String, Option<Vec<String>>)> {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.users_table_name)
        .key("pk", AttributeValue::S(team.to_string()))
        .key("sk", AttributeValue::S(sub.to_string()))
        .send()
        .await
        .ok()?
        .item?;
    if item
        .get("status")
        .and_then(|v| v.as_s().ok())
        .map(String::as_str)
        == Some("invited")
    {
        return None;
    }
    let role = item
        .get("role")
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_else(|| "member".into());
    // A custom role: what it holds on that team (read from that team's own
    // records).
    let custom = if role.starts_with("custom:") {
        let h = super::roles::holder_for_role(state, team, &role).await;
        Some(h.caps.iter().map(|c| c.to_string()).collect())
    } else {
        None
    };
    Some((role, custom))
}

/// The teams the person belongs to (the team list's own read).
async fn my_teams(state: &Arc<AppState>, claims: &Claims) -> Vec<String> {
    match super::api::list_teams(State(state.clone()), Extension(claims.clone())).await {
        Ok(Json(v)) => v["teams"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|t| t["team_id"].as_str().map(str::to_string))
            .collect(),
        Err(_) => vec![claims.team_id.clone()],
    }
}

/// Whether one of the install's GitHub installations is linked to `team`.
async fn shares_org(
    state: &AppState,
    links: &[common::hybrid::broker::GithubLink],
    team: &str,
) -> bool {
    for l in links {
        if super::github_webhook::resolve_team_by_installation(state, l.installation_id)
            .await
            .as_deref()
            == Some(team)
        {
            return true;
        }
    }
    false
}

async fn team_row(t: &dyn Table, team: &str) -> Result<BillingRow, Fail> {
    Ok(store::get_row(t, team)
        .await
        .map_err(store_err)?
        .unwrap_or_else(|| BillingRow::free(team)))
}

fn hosted_only(state: &AppState) -> Result<Arc<dyn Table>, Fail> {
    if hybrid::master(state).is_none() || billing::self_hosted() {
        return Err(not_found());
    }
    table().ok_or_else(not_found)
}

async fn install_of(state: &AppState, id: &str) -> Result<Install, Fail> {
    hybrid::load_install(state, id).await?.ok_or_else(not_found)
}

/// GET /api/relay/link/{token}: the install the link is for, and the
/// person's teams, each marked whether they can manage its billing and
/// whether it shares a GitHub organization with the install.
pub async fn link_view(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(token): Path<String>,
) -> Reply {
    let t = hosted_only(&state)?;
    let id = relay::link_install(t.as_ref(), &token, Utc::now())
        .await
        .map_err(store_err)?
        .ok_or_else(|| {
            fail(
                StatusCode::GONE,
                "link_gone",
                "This link has expired or was used. Start again from the install.",
            )
        })?;
    let install = install_of(&state, &id).await?;
    let links = hybrid::github_links(&state, &id).await;
    let mut teams = Vec::new();
    for team in my_teams(&state, &claims).await {
        let (role, custom) = match role_on(&state, &team, &claims.sub).await {
            Some(r) => r,
            None => continue,
        };
        let plan = team_row(t.as_ref(), &team)
            .await
            .map(|r| r.state.plan())
            .unwrap_or(Plan::Free);
        teams.push(RelayTeamChoice {
            name: team_name(&state, &team)
                .await
                .unwrap_or_else(|| team.clone()),
            plan,
            can_manage: session_may_pay(&claims) && may_manage(&role, custom.as_deref()),
            shares_github_org: shares_org(&state, &links, &team).await,
            id: team,
        });
    }
    let view = RelayLinkView {
        install: RelayInstallInfo {
            address: install_address(&install),
            cloudfront: install.cloudfront.clone(),
            registered_at: install.created_at.clone(),
            version: install.version.clone(),
            github_orgs: links.iter().map(|l| l.account.clone()).collect(),
        },
        teams,
    };
    Ok(Json(serde_json::to_value(view).unwrap_or(Value::Null)))
}

/// What a link confirmation may do, before the code is spent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LinkCheck {
    Go,
    /// The person can't manage billing on the chosen team.
    Forbidden,
    /// The session isn't on the chosen team: switch first (`/teams/switch`).
    SwitchTeam,
    /// No GitHub organization shared: the install's address must be typed.
    ConfirmAddress,
}

/// 15.2: the person must be on the chosen team (the session switched to
/// it), hold `billing.manage` there, and type the install's address when no
/// GitHub organization is shared.
pub fn link_check(
    session_team: &str,
    chosen_team: &str,
    may_manage_there: bool,
    shares: bool,
    confirm_address: Option<&str>,
    address: &str,
) -> LinkCheck {
    if session_team != chosen_team {
        return LinkCheck::SwitchTeam;
    }
    if !may_manage_there {
        return LinkCheck::Forbidden;
    }
    let typed = confirm_address
        .map(|a| {
            a.trim()
                .trim_start_matches("https://")
                .trim_end_matches('/')
        })
        .unwrap_or("");
    if !shares && !typed.eq_ignore_ascii_case(address) {
        return LinkCheck::ConfirmAddress;
    }
    LinkCheck::Go
}

/// POST /api/relay/link/{token} `{team_id, code, confirm_address?}`.
/// A Team team: links the install (`included`). A Free team: records the
/// team and answers the checkout path (`/relay/billing?install=<id>`).
/// Five wrong codes burn the token; 10 tries an hour per person and per
/// address.
pub async fn link_confirm(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    ip: ClientIp,
    Path(token): Path<String>,
    Json(req): Json<RelayLinkRequest>,
) -> Reply {
    // Billing managers only (`billing.manage`, checked again on the chosen
    // team below).
    claims.require_role(2).map_err(|_| forbidden())?;
    let t = hosted_only(&state)?;
    let limited = |_| {
        fail(
            StatusCode::TOO_MANY_REQUESTS,
            "rate_limited",
            "Too many tries. Wait an hour, or start again from the install.",
        )
    };
    rate_limit::allow_shared(&state, "relay-code-user", &claims.sub, 10, 3600)
        .await
        .map_err(limited)?;
    rate_limit::allow_shared(&state, "relay-code-ip", &ip.0, 10, 3600)
        .await
        .map_err(limited)?;
    let now = Utc::now();
    let id = relay::link_install(t.as_ref(), &token, now)
        .await
        .map_err(store_err)?
        .ok_or_else(|| {
            fail(
                StatusCode::GONE,
                "link_gone",
                "This link has expired or was used. Start again from the install.",
            )
        })?;
    let install = install_of(&state, &id).await?;
    let links = hybrid::github_links(&state, &id).await;
    let manage = session_may_pay(&claims)
        && match role_on(&state, &req.team_id, &claims.sub).await {
            Some((role, custom)) => may_manage(&role, custom.as_deref()),
            None => false,
        };
    let shares = shares_org(&state, &links, &req.team_id).await;
    let address = install_address(&install);
    match link_check(
        &claims.team_id,
        &req.team_id,
        manage,
        shares,
        req.confirm_address.as_deref(),
        &address,
    ) {
        LinkCheck::Go => {}
        LinkCheck::Forbidden => return Err(forbidden()),
        LinkCheck::SwitchTeam => {
            return Err((
                StatusCode::CONFLICT,
                Json(json!({
                    "code": "switch_team",
                    "error": "Switch to that team first.",
                    "team_id": req.team_id,
                })),
            ))
        }
        LinkCheck::ConfirmAddress => {
            return Err(fail(
                StatusCode::UNPROCESSABLE_ENTITY,
                "confirm_address",
                "This install isn't connected to any GitHub organization your team uses. Only continue if you run it: type its address.",
            ))
        }
    }
    // Another team still pays for or includes it: that team removes it
    // first (checked before the code is spent).
    if let Some(row) = relay::get(t.as_ref(), &id).await.map_err(store_err)? {
        if relay::paid_elsewhere(&row, &req.team_id, now) {
            return Err(paid_elsewhere_fail());
        }
    }
    match relay::take_link(t.as_ref(), &token, &req.code, now)
        .await
        .map_err(store_err)?
    {
        CodeCheck::Taken { .. } => {}
        CodeCheck::Wrong { left } => {
            return Err((
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({
                    "code": "wrong_code",
                    "error": "That code doesn't match the one the install shows.",
                    "tries_left": left,
                })),
            ))
        }
        CodeCheck::Gone => {
            return Err(fail(
                StatusCode::GONE,
                "link_gone",
                "This link has expired or was used. Start again from the install.",
            ))
        }
    }
    let team = team_row(t.as_ref(), &req.team_id).await?;
    let included = relay::team_includes(team.state);
    let row = match relay::link_to_team(
        t.as_ref(),
        effects().as_ref(),
        &id,
        &req.team_id,
        &claims.sub,
        included,
        now,
    )
    .await
    {
        Ok(r) => r,
        Err(store::StoreError::Other(m)) if m == relay::PAID_ELSEWHERE => {
            return Err(paid_elsewhere_fail())
        }
        Err(e) => return Err(store_err(e)),
    };
    hybrid::audit(
        &state,
        &id,
        "relay_billing_linked",
        json!({ "team_id": req.team_id, "included": included }),
    )
    .await;
    Ok(Json(json!({
        "install_id": id,
        "state": row.state,
        "included": included,
        "checkout_path": (!included).then(|| format!("/relay/billing?install={id}")),
    })))
}

// ── Hosted: paying and stopping ──────────────────────────────────────────
//
// What these do is `common::billing::routes::relay` (the clock suite calls
// it too); here: the session, the permission and the mutation headers
// (`Idempotency-Key`, `If-Match`), as the team billing routes have them.

/// `POST /api/relay/subscribe`'s body: 15.2's request, and a saved card
/// when the team has one.
#[derive(Debug, Deserialize, serde::Serialize)]
pub struct RelaySubscribeBody {
    #[serde(flatten)]
    pub req: RelaySubscribeRequest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payment_method: Option<String>,
}

fn billing_caller(claims: &Claims) -> Result<billing_routes::ctx::Caller, Response> {
    let caller = super::billing::ctx::caller(claims);
    if caller.must_manage().is_err() {
        return Err(forbidden().into_response());
    }
    Ok(caller)
}

/// The exact total of adding an install today, tax included, so the relay
/// checkout shows it before anyone pays. A read: no mutation headers, no
/// idempotency key; `billing.manage` on the session's team.
#[utoipa::path(post, path = "/api/relay/preview", tag = "Billing",
    request_body = common::billing::api::RelayPreviewRequest,
    responses(
        (status = 200, body = common::billing::api::RelayPreviewResponse),
        (status = 403, body = common::billing::api::ErrorBody),
        (status = 404, body = common::billing::api::ErrorBody),
        (status = 409, body = common::billing::api::ErrorBody),
    ))]
pub async fn relay_preview(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<common::billing::api::RelayPreviewRequest>,
) -> Response {
    let ctx = match super::billing::ctx::ctx(&state).await {
        Ok(c) => c,
        Err(e) => return super::billing::IntoResp::into_response(e),
    };
    if claims.require_role(2).is_err() {
        return forbidden().into_response();
    }
    let caller = match billing_caller(&claims) {
        Ok(c) => c,
        Err(r) => return r,
    };
    match billing_routes::relay::preview(&ctx, &caller, &body).await {
        Ok(v) => Json(v).into_response(),
        Err(e) => super::billing::IntoResp::into_response(e),
    }
}

/// POST /api/relay/subscribe (15.2, 12.10).
pub async fn relay_subscribe(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    headers: HeaderMap,
    Json(body): Json<RelaySubscribeBody>,
) -> Response {
    let ctx = match super::billing::ctx::ctx(&state).await {
        Ok(c) => c,
        Err(e) => return super::billing::IntoResp::into_response(e),
    };
    if claims.require_role(2).is_err() {
        return forbidden().into_response();
    }
    let caller = match billing_caller(&claims) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let key = super::billing::ctx::client_key(&headers);
    let value = serde_json::to_value(&body).unwrap_or_default();
    let clock = super::billing::ctx::test_clock(&ctx, &headers).await;
    let work = billing_routes::relay::subscribe(
        &ctx,
        &caller,
        &key,
        &body.req,
        body.payment_method.as_deref(),
        clock.as_deref(),
    );
    super::billing::ctx::mutate(
        &ctx,
        &caller.team,
        &headers,
        "relay_subscribe",
        &value,
        true,
        work,
    )
    .await
}

#[derive(Deserialize, serde::Serialize)]
pub struct InstallBody {
    pub install_id: String,
}

/// POST /api/relay/subscribe/confirm `{install_id}`: after the client
/// confirmed the payment.
pub async fn relay_confirm(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    headers: HeaderMap,
    Json(body): Json<InstallBody>,
) -> Response {
    let ctx = match super::billing::ctx::ctx(&state).await {
        Ok(c) => c,
        Err(e) => return super::billing::IntoResp::into_response(e),
    };
    if claims.require_role(2).is_err() {
        return forbidden().into_response();
    }
    let caller = match billing_caller(&claims) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let value = serde_json::to_value(&body).unwrap_or_default();
    let work = billing_routes::relay::confirm(&ctx, &caller, &body.install_id);
    super::billing::ctx::mutate(
        &ctx,
        &caller.team,
        &headers,
        "relay_confirm",
        &value,
        true,
        work,
    )
    .await
}

/// DELETE /api/relay/installs/{install}: stop paying for an install.
pub async fn relay_remove(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    headers: HeaderMap,
    Path(install): Path<String>,
) -> Response {
    let ctx = match super::billing::ctx::ctx(&state).await {
        Ok(c) => c,
        Err(e) => return super::billing::IntoResp::into_response(e),
    };
    if claims.require_role(2).is_err() {
        return forbidden().into_response();
    }
    let caller = match billing_caller(&claims) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let key = super::billing::ctx::client_key(&headers);
    let value = json!({ "install_id": install });
    let work = billing_routes::relay::remove(&ctx, &caller, &key, &install);
    super::billing::ctx::mutate(
        &ctx,
        &caller.team,
        &headers,
        "relay_remove",
        &value,
        true,
        work,
    )
    .await
}

// ── Install side ─────────────────────────────────────────────────────────

/// Where the install keeps the hosted status.
pub const LOCAL_SK: &str = "HYBRID_BILLING";
/// How old the kept status may be before the hosted side is asked again.
pub const REFRESH_SECS: i64 = 15 * 60;

#[derive(Deserialize, Default)]
pub struct RefreshQuery {
    refresh: Option<String>,
}

async fn local_status(state: &AppState) -> Option<Value> {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S("SYSTEM".into()))
        .key("sk", AttributeValue::S(LOCAL_SK.into()))
        .send()
        .await
        .ok()?
        .item?;
    serde_json::from_str(item.get("data")?.as_s().ok()?).ok()
}

/// What the install keeps of the hosted answer (8.3 step 5): no Stripe ids,
/// no card data, no secrets.
pub fn kept(hosted: &Value, checked_at: &str) -> Value {
    json!({
        "billing_state": hosted["state"],
        "billing_team_name": hosted["billing_team_name"],
        "free_until": hosted["free_until"],
        "address_until": hosted["address_until"],
        "manage_url": hosted["manage_url"],
        "billed": hosted["billed"],
        "checked_at": checked_at,
    })
}

/// GET /api/system/hybrid/billing (install admins): the relay's billing as
/// CoderHelm last said, asked again when 15 minutes old (or `?refresh=1`).
pub async fn install_status(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<RefreshQuery>,
) -> Reply {
    super::hybrid_install::admin(&claims)?;
    let stored = local_status(&state).await;
    let fresh = stored
        .as_ref()
        .and_then(|s| s["checked_at"].as_str())
        .and_then(billing::derive::parse_time)
        .is_some_and(|t| (Utc::now() - t).num_seconds() < REFRESH_SECS);
    if fresh && q.refresh.is_none() {
        return Ok(Json(with_hybrid(stored.unwrap_or(Value::Null), true)));
    }
    let Some(creds) = super::hybrid_install::creds_now().await else {
        return Ok(Json(with_hybrid(Value::Null, false)));
    };
    match client::call(&state.http, &creds, "GET", "/hybrid/billing/status", None).await {
        Ok(v) => {
            let now = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
            let k = kept(&v, &now);
            let _ = state
                .dynamo
                .put_item()
                .table_name(&state.config.settings_table_name)
                .item("pk", AttributeValue::S("SYSTEM".into()))
                .item("sk", AttributeValue::S(LOCAL_SK.into()))
                .item("data", AttributeValue::S(k.to_string()))
                .send()
                .await;
            Ok(Json(with_hybrid(k, true)))
        }
        // CoderHelm didn't answer: the last answer, said to be old.
        Err(e) => {
            warn!(error = %e, "hybrid: relay billing status not read");
            let mut v = with_hybrid(stored.unwrap_or(Value::Null), true);
            v["stale"] = json!(true);
            Ok(Json(v))
        }
    }
}

fn with_hybrid(mut v: Value, hybrid: bool) -> Value {
    if !v.is_object() {
        v = json!({});
    }
    v["hybrid"] = json!(hybrid);
    v
}

/// POST /api/system/hybrid/billing/link (install admins): a one-hour link
/// to app.coderhelm.com and the 6-digit code to type there.
pub async fn install_link(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Reply {
    super::hybrid_install::admin(&claims)?;
    let creds = super::hybrid_install::creds_now().await.ok_or_else(|| {
        fail(
            StatusCode::CONFLICT,
            "not_registered",
            "This install isn't registered with CoderHelm yet.",
        )
    })?;
    let v = client::call(
        &state.http,
        &creds,
        "POST",
        "/hybrid/billing/link-start",
        Some(&json!({})),
    )
    .await
    .map_err(|e| {
        let code = e
            .status
            .and_then(|s| StatusCode::from_u16(s).ok())
            .unwrap_or(StatusCode::BAD_GATEWAY);
        fail(code, &e.code, &e.message)
    })?;
    Ok(Json(json!({
        "url": v["url"],
        "code": v["code"],
        "expires_at": v["expires_at"],
    })))
}

/// Keeps a stored `Install.version` current from the version a signed call
/// carries (the relay gate for forwards reads it).
/// Only ever later: the header is unsigned, so it may raise the stored
/// release (an update) but never lower it.
pub fn version_to_store(headers: &HeaderMap, stored: &str) -> Option<String> {
    caller_version(headers).filter(|v| relay::version_newer(v, stored))
}

#[cfg(test)]
#[path = "hybrid_billing_tests.rs"]
mod tests;
