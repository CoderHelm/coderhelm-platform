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
    Extension, Json,
};
use chrono::Utc;
use common::billing::{
    self,
    api::{
        RelayInstallInfo, RelayLinkRequest, RelayLinkView, RelaySubscribeRequest, RelayTeamChoice,
    },
    relay::{self, CodeCheck, Decision, RelayBill, RelayCharge, StopPaying},
    store::{self, Table},
    stripe::{IdemKey, Params},
    types::{BillingRow, Interval, Plan, RelayState, State as BillState},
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

fn store_err(e: impl std::fmt::Display) -> Fail {
    warn!(error = %e, "relay billing: store error");
    fail(
        StatusCode::SERVICE_UNAVAILABLE,
        "store_unavailable",
        "Billing couldn't be read just now. Try again in a minute.",
    )
}

fn stripe_down() -> Fail {
    fail(
        StatusCode::SERVICE_UNAVAILABLE,
        "stripe_unavailable",
        "We couldn't reach our payment provider. Nothing changed. Try again in a minute.",
    )
}

fn table() -> Option<Arc<dyn Table>> {
    billing::runtime().map(|rt| rt.table.clone())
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
    let understands = relay::understands_relay_billing(caller_version(headers).as_deref());
    match decide_for(state, install, understands).await {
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
/// relay part of 8.5: events for a stopped install stay on hosted, kept the
/// usual 24 hours). The install's stored release decides, as no call of its
/// own is in hand.
pub async fn forward_allowed(state: &AppState, install: &Install) -> bool {
    let understands = relay::understands_relay_billing(Some(install.version.as_str()));
    decide_for(state, install, understands).await == Decision::Serve
}

async fn decide_for(state: &AppState, install: &Install, understands: bool) -> Decision {
    let Some(t) = table() else {
        return Decision::Serve;
    };
    if billing::self_hosted() {
        return Decision::Serve;
    }
    let now = Utc::now();
    let flags = store::get_flags(t.as_ref()).await.unwrap_or_default();
    let accounts: Vec<String> = hybrid::github_links(state, &install.id)
        .await
        .into_iter()
        .map(|l| l.account)
        .collect();
    match relay::on_billed_call(
        t.as_ref(),
        &install.id,
        &install.cloudfront,
        &accounts,
        &flags,
        now,
    )
    .await
    {
        Ok((row, made)) => {
            if made && row.state == RelayState::FreeMonth {
                relay::notify(
                    t.as_ref(),
                    &row,
                    Template::RelayFreeStarted,
                    row.free_until.as_deref().unwrap_or(""),
                )
                .await;
            }
            relay::decide(Some(&row), &flags, understands, now)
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
        Some(t) => relay::settle_checkout(t.as_ref(), &install.id, now)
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
    let row = relay::link_to_team(t.as_ref(), &id, &req.team_id, &claims.sub, included, now)
        .await
        .map_err(store_err)?;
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

async fn manager(state: &AppState, claims: &Claims) -> Result<(), Fail> {
    if !session_may_pay(claims) {
        return Err(forbidden());
    }
    let ok = match &claims.custom {
        Some(h) => h.holds("billing.manage"),
        None => match role_on(state, &claims.team_id, &claims.sub).await {
            Some((role, custom)) => may_manage(&role, custom.as_deref()),
            None => may_manage(&claims.role, None),
        },
    };
    if ok {
        Ok(())
    } else {
        Err(forbidden())
    }
}

fn idempotency_key(headers: &HeaderMap) -> Result<String, Fail> {
    headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|k| !k.is_empty() && k.len() <= 100)
        .map(str::to_string)
        .ok_or_else(|| {
            fail(
                StatusCode::BAD_REQUEST,
                "idempotency_key_missing",
                "Send an Idempotency-Key header.",
            )
        })
}

/// The install, when this team is the one linked to pay for it.
async fn linked_install(t: &dyn Table, install: &str, team: &str) -> Result<RelayBill, Fail> {
    relay::get(t, install)
        .await
        .map_err(store_err)?
        .filter(|r| r.billing_team.as_deref() == Some(team))
        .ok_or_else(|| {
            fail(
                StatusCode::NOT_FOUND,
                "link_first",
                "Link this install to the team first, from the install's Hybrid settings.",
            )
        })
}

/// Takes the billing row's checkout lease (12.1: one checkout, interval
/// change, relay subscribe or invoice payment at a time).
async fn take_lease(t: &dyn Table, team: &str, claims: &Claims) -> Result<BillingRow, Fail> {
    for _ in 0..3 {
        let row = team_row(t, team).await?;
        let now = Utc::now();
        let live = row
            .checkout_lock_until
            .as_deref()
            .and_then(billing::derive::parse_time)
            .is_some_and(|u| u > now);
        if live && row.checkout_lock_by.as_deref() != Some(claims.email.as_str()) {
            return Err((
                StatusCode::CONFLICT,
                Json(json!({
                    "code": "checkout_in_progress",
                    "error": "Someone on this team is upgrading right now.",
                    "by": row.checkout_lock_by,
                })),
            ));
        }
        let mut next = row.clone();
        next.checkout_lock = Some(ulid::Ulid::new().to_string());
        next.checkout_lock_until = Some(
            (now + chrono::Duration::minutes(30))
                .to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        );
        next.checkout_lock_by = Some(claims.email.clone());
        next.version = row.version + 1;
        match store::put_row(t, &next, row.version).await {
            Ok(()) => return Ok(next),
            Err(store::StoreError::Conflict) => continue,
            Err(e) => return Err(store_err(e)),
        }
    }
    Err(fail(
        StatusCode::CONFLICT,
        "stale",
        "Billing changed a moment ago. Here's the latest.",
    ))
}

async fn release_lease(t: &dyn Table, team: &str) {
    for _ in 0..3 {
        let Ok(Some(row)) = store::get_row(t, team).await else {
            return;
        };
        if row.checkout_lock.is_none() {
            return;
        }
        let mut next = row.clone();
        next.checkout_lock = None;
        next.checkout_lock_until = None;
        next.checkout_lock_by = None;
        next.version = row.version + 1;
        if store::put_row(t, &next, row.version).await.is_ok() {
            return;
        }
    }
}

/// POST /api/relay/subscribe `{install_id, interval, expected_total,
/// billing_name, billing_email, address, tax_id?}` (15.2, 12.10). Answers
/// like `/api/billing/subscribe`: `{status: "active"}`, `{status:
/// "requires_confirmation", client_secret, kind: "payment"}`, or 409
/// `total_changed` with `{total}`.
pub async fn relay_subscribe(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    headers: HeaderMap,
    Json(req): Json<RelaySubscribeRequest>,
) -> Reply {
    let t = hosted_only(&state)?;
    manager(&state, &claims).await?;
    let client_key = idempotency_key(&headers)?;
    let team = claims.team_id.clone();
    let now = Utc::now();
    linked_install(t.as_ref(), &req.install_id, &team).await?;
    let row = team_row(t.as_ref(), &team).await?;
    if row.internal || relay::team_includes(row.state) {
        relay::set_state(t.as_ref(), &req.install_id, RelayState::Included, now)
            .await
            .map_err(store_err)?;
        return Ok(Json(json!({ "status": "active" })));
    }
    match row.state {
        BillState::Disputed => {
            return Err(fail(
                StatusCode::CONFLICT,
                "dispute_block",
                "This team's billing needs a word with support before it can change.",
            ))
        }
        BillState::Restricted => {
            return Err(fail(
                StatusCode::CONFLICT,
                "team_paused",
                "Pay the team's open invoice first; then add the relay.",
            ))
        }
        _ => {}
    }
    let rt = billing::runtime().ok_or_else(not_found)?;
    let stripe = rt.stripe().ok_or_else(not_found)?;
    let prices = billing::config::current()
        .ok_or_else(not_found)?
        .prices
        .clone();
    rate_limit::allow_shared(&state, "relay-subscribe", &team, 5, 600)
        .await
        .map_err(|_| {
            fail(
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limited",
                "Too many tries. Wait 10 minutes or use another card.",
            )
        })?;
    let mut leased = take_lease(t.as_ref(), &team, &claims).await?;
    let out = async {
        // The customer, made once per team (`cus:<team>`).
        if leased.stripe_customer_id.is_none() {
            let c = stripe.team(&leased).map_err(|_| stripe_down())?;
            let mut p = Params::new()
                .add("name", req.billing_name.clone())
                .add("email", req.billing_email.clone())
                .add("metadata[team_id]", team.clone())
                .add("preferred_locales[0]", "en");
            if let Some(m) = stripe.mode() {
                p = p.add("metadata[stripe_mode]", serde_json::to_value(m).ok().and_then(|v| v.as_str().map(str::to_string)).unwrap_or_default());
            }
            for (k, v) in [
                ("line1", &req.address.line1),
                ("line2", &req.address.line2),
                ("city", &req.address.city),
                ("state", &req.address.state),
                ("postal_code", &req.address.postal_code),
                ("country", &req.address.country),
            ] {
                if let Some(v) = v.as_ref().filter(|v| !v.is_empty()) {
                    p = p.add(format!("address[{k}]"), v.clone());
                }
            }
            let cus = c
                .create_customer(p, IdemKey::fixed(format!("cus:{team}")))
                .await
                .map_err(|_| stripe_down())?;
            let mut next = leased.clone();
            next.stripe_customer_id = Some(cus.id.clone());
            next.stripe_mode = stripe.mode();
            next.billing_email = Some(req.billing_email.clone());
            next.billing_name = Some(req.billing_name.clone());
            next.version = leased.version + 1;
            store::put_row(t.as_ref(), &next, leased.version)
                .await
                .map_err(store_err)?;
            leased = next;
        }
        let customer = leased.stripe_customer_id.clone().unwrap_or_default();
        let price = match req.interval {
            Interval::Month => prices.relay_month.clone(),
            Interval::Year => prices.relay_year.clone(),
        };
        let c = stripe.team(&leased).map_err(|_| stripe_down())?;
        let charged = relay::charge_install(
            &c,
            &leased,
            &customer,
            &price,
            req.interval,
            &req.install_id,
            Some(req.expected_total),
            &client_key,
        )
        .await;
        match charged {
            Err(e) if e.to_string().contains("schedule_pending") => Err(fail(
                StatusCode::CONFLICT,
                "schedule_pending",
                "This team's plan has a change waiting for the end of its period. Add the relay after it, or ask support.",
            )),
            Err(_) => Err(stripe_down()),
            Ok(RelayCharge::TotalChanged { total }) => Err((
                StatusCode::CONFLICT,
                Json(json!({
                    "code": "total_changed",
                    "error": "The total changed because of your address. Check it and pay again.",
                    "total": total,
                })),
            )),
            Ok(RelayCharge::Confirm { client_secret }) => Ok(json!({
                "status": "requires_confirmation",
                "client_secret": client_secret,
                "kind": "payment",
            })),
            Ok(RelayCharge::Paid) => Ok(json!({ "status": "active" })),
        }
    }
    .await;
    release_lease(t.as_ref(), &team).await;
    let out = out?;
    // The UI never waits for the webhook (12.20).
    let _ = billing::reconcile(&team, "api:relay_subscribe").await;
    let _ = relay::settle_checkout(t.as_ref(), &req.install_id, Utc::now()).await;
    Ok(Json(out))
}

#[derive(Deserialize)]
pub struct InstallBody {
    pub install_id: String,
}

/// POST /api/relay/subscribe/confirm `{install_id}`: after the client
/// confirmed the payment; reconciles and answers the install's relay.
pub async fn relay_confirm(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(req): Json<InstallBody>,
) -> Reply {
    let t = hosted_only(&state)?;
    manager(&state, &claims).await?;
    linked_install(t.as_ref(), &req.install_id, &claims.team_id).await?;
    let _ = billing::reconcile(&claims.team_id, "api:relay_confirm").await;
    let row = relay::settle_checkout(t.as_ref(), &req.install_id, Utc::now())
        .await
        .map_err(store_err)?;
    Ok(Json(install_view(row.as_ref(), Utc::now())))
}

fn install_view(row: Option<&RelayBill>, now: chrono::DateTime<Utc>) -> Value {
    match row {
        Some(r) => json!({
            "install_id": r.install(),
            "state": relay::effective_state(r, now),
            "paid_until": r.paid_until,
            "grace_until": r.grace_until,
            "checkout_pending": r.checkout_pending,
        }),
        None => Value::Null,
    }
}

/// DELETE /api/relay/installs/{install}: stop paying for an install (8.6,
/// 12.10). Paid: the relay item's quantity drops now with no proration and
/// the install stays paid to the end of the period, then 30 days of grace.
/// Included: 30 days of grace from now.
pub async fn relay_remove(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    headers: HeaderMap,
    Path(install): Path<String>,
) -> Reply {
    let t = hosted_only(&state)?;
    manager(&state, &claims).await?;
    let client_key = idempotency_key(&headers)?;
    let team = claims.team_id.clone();
    let row = linked_install(t.as_ref(), &install, &team).await?;
    let team_row = team_row(t.as_ref(), &team).await?;
    let change = relay::stop_paying_change(&team_row, &row);
    if change != StopPaying::Nothing {
        let rt = billing::runtime().ok_or_else(not_found)?;
        let stripe = rt.stripe().ok_or_else(not_found)?;
        let c = stripe.team(&team_row).map_err(|_| stripe_down())?;
        let r = match &change {
            StopPaying::Quantity { item, quantity: 0 } => c
                .delete_subscription_item(item, Params::new().add("proration_behavior", "none"))
                .await
                .map(|_| ()),
            StopPaying::Quantity { item, quantity } => {
                let p = Params::new()
                    .add("quantity", quantity.to_string())
                    .add("proration_behavior", "none");
                let key = IdemKey::client("relay_remove", &team, &client_key, &p);
                c.update_subscription_item(item, p, key).await.map(|_| ())
            }
            StopPaying::CancelAtPeriodEnd { subscription } => {
                let p = Params::new().add("cancel_at_period_end", "true");
                let key = IdemKey::client("relay_remove", &team, &client_key, &p);
                c.update_subscription(subscription, p, key)
                    .await
                    .map(|_| ())
            }
            StopPaying::Nothing => Ok(()),
        };
        r.map_err(|_| stripe_down())?;
    }
    let now = Utc::now();
    let row = relay::stop_paying(
        t.as_ref(),
        &install,
        team_row.current_period_end.as_deref(),
        now,
    )
    .await
    .map_err(store_err)?;
    let _ = billing::reconcile(&team, "api:relay_remove").await;
    Ok(Json(install_view(row.as_ref(), now)))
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
pub fn version_to_store(headers: &HeaderMap, stored: &str) -> Option<String> {
    caller_version(headers).filter(|v| v != stored)
}

#[cfg(test)]
#[path = "hybrid_billing_tests.rs"]
mod tests;
