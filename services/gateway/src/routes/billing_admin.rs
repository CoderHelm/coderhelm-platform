//! Staff billing routes (spec 15.3): CoderHelm's platform admins only,
//! hosted only (`/admin/*` answers 404 on a self-hosted install).
//!
//! Every action needs a reason, is written to the staff audit stream
//! (`STAFFAUDIT` / `<ulid>`) and the team's audit log, and raises a staff
//! alert (emailed to support). Money and plan actions also need a sign-in
//! with a second factor in the last 15 minutes ([`fresh_second_factor`]).

use std::sync::Arc;

use super::billing::ctx;
use axum::extract::{Path, Query, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use common::billing::routes::error::ApiError;
use serde::{Deserialize, Serialize};
use serde_json::json;

pub use common::billing::routes::staff::*;

use super::billing::IntoResp;
use crate::auth::jwt::SignInProof;
use crate::models::Claims;
use crate::AppState;

/// How recent the second factor must be for money and plan actions.
pub const STEP_UP_SECS: u64 = 15 * 60;

/// The staff member, or 403.
fn staff(claims: &Claims) -> Result<String, ApiError> {
    if crate::routes::api::is_platform_admin(claims) {
        Ok(claims.email.clone())
    } else {
        Err(ApiError::new(
            403,
            "staff_only",
            "Only CoderHelm staff can do this.",
        ))
    }
}

/// A sign-in with a second factor in the last 15 minutes.
pub fn fresh_second_factor(
    claims: &Claims,
    proof: Option<&SignInProof>,
    now: u64,
) -> Result<(), ApiError> {
    let Some(p) = proof.filter(|p| p.mfa) else {
        return Err(step_up());
    };
    let at = p.auth_time.unwrap_or(claims.iat);
    if now.saturating_sub(at) > STEP_UP_SECS {
        return Err(step_up());
    }
    Ok(())
}

fn step_up() -> ApiError {
    ApiError::new(
        403,
        "step_up_required",
        "Confirm it's you: sign in again with your second factor, then try this within 15 minutes.",
    )
}

fn team_id(raw: &str) -> Result<String, ApiError> {
    if raw.starts_with("TEAM#") && raw.len() > 5 && !raw.contains(char::is_whitespace) {
        Ok(raw.to_string())
    } else {
        Err(ApiError::bad_request("Name the team as TEAM#<id>."))
    }
}

fn unix_now() -> u64 {
    chrono::Utc::now().timestamp().max(0) as u64
}

// ── Handlers ────────────────────────────────────────────────────────────────

macro_rules! staff_ctx {
    ($state:expr, $claims:expr) => {{
        let staff = match staff(&$claims) {
            Ok(s) => s,
            Err(e) => return e.into_response(),
        };
        let c = match ctx::ctx(&$state).await {
            Ok(c) => c,
            Err(e) => return e.into_response(),
        };
        (staff, c)
    }};
}

macro_rules! step_up_or {
    ($claims:expr, $proof:expr) => {
        if let Err(e) = fresh_second_factor(&$claims, $proof.as_ref().map(|p| &p.0), unix_now()) {
            return e.into_response();
        }
    };
}

macro_rules! team_or {
    ($raw:expr) => {
        match team_id(&$raw) {
            Ok(t) => t,
            Err(e) => return e.into_response(),
        }
    };
}

fn key_of(headers: &HeaderMap) -> String {
    ctx::client_key(headers)
}

/// Every billed team, for staff (platform admins). A read: no second
/// factor, and no Stripe call beyond the cached prices.
#[utoipa::path(get, path = "/api/admin/billing/teams", tag = "Billing staff",
    params(
        ("plan" = Option<String>, Query, description = "free or team"),
        ("state" = Option<String>, Query, description = "a billing state"),
        ("q" = Option<String>, Query, description = "part of a team id or billing email"),
    ),
    responses((status = 200, body = StaffTeamList), (status = 403, body = common::billing::api::ErrorBody),
        (status = 404, body = common::billing::api::ErrorBody)))]
pub async fn list_teams(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<TeamsQuery>,
) -> Response {
    let (_staff, c) = staff_ctx!(state, claims);
    match staff_list(&c, &q).await {
        Ok(teams) => Json(StaffTeamList { teams }).into_response(),
        Err(e) => e.into_response(),
    }
}

/// One team's billing for staff, read from CoderHelm's own rows only:
/// never a Stripe call, so an internal team never reaches Stripe from here.
#[utoipa::path(get, path = "/api/admin/billing/teams/{team}", tag = "Billing staff",
    params(("team" = String, Path, description = "TEAM#<id>, URL-encoded")),
    responses((status = 200, body = StaffTeamDetail), (status = 403, body = common::billing::api::ErrorBody),
        (status = 404, body = common::billing::api::ErrorBody)))]
pub async fn get_team(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(raw): Path<String>,
) -> Response {
    let (_staff, c) = staff_ctx!(state, claims);
    let team = team_or!(raw);
    match staff_team(&c, &team).await {
        Ok(d) => Json(d).into_response(),
        Err(e) => e.into_response(),
    }
}

/// Every install with relay billing, for staff, with whether its release
/// is too old to be refused.
#[utoipa::path(get, path = "/api/admin/billing/installs", tag = "Billing staff",
    responses((status = 200, body = StaffInstalls), (status = 403, body = common::billing::api::ErrorBody),
        (status = 404, body = common::billing::api::ErrorBody)))]
pub async fn list_installs(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Response {
    let (_staff, c) = staff_ctx!(state, claims);
    match staff_installs(&c).await {
        Ok(d) => Json(d).into_response(),
        Err(e) => e.into_response(),
    }
}

/// POST /api/admin/billing/teams/:team/internal
pub async fn set_internal(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    proof: Option<Extension<SignInProof>>,
    Path(raw): Path<String>,
    headers: HeaderMap,
    Json(req): Json<InternalRequest>,
) -> Response {
    let (staff, c) = staff_ctx!(state, claims);
    step_up_or!(claims, proof);
    let team = team_or!(raw);
    let body = serde_json::to_value(&req).unwrap_or_default();
    ctx::mutate(
        &c,
        &team,
        &headers,
        "staff_internal",
        &body,
        false,
        staff_internal(&c, &team, &staff, &req),
    )
    .await
}

/// POST /api/admin/billing/teams/:team/refund
pub async fn refund(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    proof: Option<Extension<SignInProof>>,
    Path(raw): Path<String>,
    headers: HeaderMap,
    Json(req): Json<RefundStaffRequest>,
) -> Response {
    let (staff, c) = staff_ctx!(state, claims);
    step_up_or!(claims, proof);
    let team = team_or!(raw);
    let key = key_of(&headers);
    let body = serde_json::to_value(&req).unwrap_or_default();
    ctx::mutate(
        &c,
        &team,
        &headers,
        "staff_refund",
        &body,
        false,
        staff_refund(&c, &team, &staff, &key, &req),
    )
    .await
}

/// POST /api/admin/billing/teams/:team/cancel-now
pub async fn cancel_now(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    proof: Option<Extension<SignInProof>>,
    Path(raw): Path<String>,
    headers: HeaderMap,
    Json(req): Json<CancelNowRequest>,
) -> Response {
    let (staff, c) = staff_ctx!(state, claims);
    step_up_or!(claims, proof);
    let team = team_or!(raw);
    let key = key_of(&headers);
    let body = serde_json::to_value(&req).unwrap_or_default();
    ctx::mutate(
        &c,
        &team,
        &headers,
        "staff_cancel_now",
        &body,
        false,
        staff_cancel_now(&c, &team, &staff, &key, &req),
    )
    .await
}

/// POST /api/admin/billing/teams/:team/coupon
pub async fn coupon(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    proof: Option<Extension<SignInProof>>,
    Path(raw): Path<String>,
    headers: HeaderMap,
    Json(req): Json<CouponRequest>,
) -> Response {
    let (staff, c) = staff_ctx!(state, claims);
    step_up_or!(claims, proof);
    let team = team_or!(raw);
    let key = key_of(&headers);
    let body = serde_json::to_value(&req).unwrap_or_default();
    ctx::mutate(
        &c,
        &team,
        &headers,
        "staff_coupon",
        &body,
        false,
        staff_coupon(&c, &team, &staff, &key, &req),
    )
    .await
}

/// POST /api/admin/billing/teams/:team/clear-dispute
pub async fn clear_dispute(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    proof: Option<Extension<SignInProof>>,
    Path(raw): Path<String>,
    headers: HeaderMap,
    Json(req): Json<NoteRequest>,
) -> Response {
    let (staff, c) = staff_ctx!(state, claims);
    step_up_or!(claims, proof);
    let team = team_or!(raw);
    let body = serde_json::to_value(&req).unwrap_or_default();
    ctx::mutate(
        &c,
        &team,
        &headers,
        "staff_clear_dispute",
        &body,
        false,
        staff_clear_dispute(&c, &team, &staff, &req),
    )
    .await
}

#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub struct ReasonOnly {
    pub reason: Option<String>,
}

/// POST /api/admin/billing/teams/:team/reconcile
pub async fn reconcile_team(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(raw): Path<String>,
    body: Option<Json<ReasonOnly>>,
) -> Response {
    let (staff, c) = staff_ctx!(state, claims);
    let team = team_or!(raw);
    let reason = body
        .and_then(|b| b.0.reason)
        .unwrap_or_else(|| "reconcile".into());
    match reconcile(&c, &team, &staff).await {
        Ok(()) => {
            record(&c, &team, &staff, "reconcile", &reason, &team).await;
            match c.row(&team).await {
                Ok(r) => Json(json!({"state": r.state, "plan": r.plan, "version": r.version}))
                    .into_response(),
                Err(e) => e.into_response(),
            }
        }
        Err(e) => e.into_response(),
    }
}

/// POST /api/admin/billing/teams/:team/reissue
pub async fn reissue(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    proof: Option<Extension<SignInProof>>,
    Path(raw): Path<String>,
    headers: HeaderMap,
    Json(req): Json<InvoiceRef>,
) -> Response {
    let (staff, c) = staff_ctx!(state, claims);
    step_up_or!(claims, proof);
    let team = team_or!(raw);
    let key = key_of(&headers);
    let body = serde_json::to_value(&req).unwrap_or_default();
    ctx::mutate(
        &c,
        &team,
        &headers,
        "staff_reissue",
        &body,
        false,
        staff_reissue(&c, &team, &staff, &key, &req),
    )
    .await
}

/// POST /api/admin/billing/installs/:install
pub async fn install_state(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    proof: Option<Extension<SignInProof>>,
    Path(install): Path<String>,
    headers: HeaderMap,
    Json(req): Json<InstallStateRequest>,
) -> Response {
    let (staff, c) = staff_ctx!(state, claims);
    step_up_or!(claims, proof);
    let body = serde_json::to_value(&req).unwrap_or_default();
    let scope = format!("HYBRID#{}", install.trim_start_matches("HYBRID#"));
    ctx::mutate(
        &c,
        &scope,
        &headers,
        "staff_install",
        &body,
        false,
        staff_install(&c, &install, &staff, &req),
    )
    .await
}

/// POST /api/admin/billing/teams/:team/tax-exempt
pub async fn tax_exempt(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    proof: Option<Extension<SignInProof>>,
    Path(raw): Path<String>,
    headers: HeaderMap,
    Json(req): Json<TaxExemptRequest>,
) -> Response {
    let (staff, c) = staff_ctx!(state, claims);
    step_up_or!(claims, proof);
    let team = team_or!(raw);
    let key = key_of(&headers);
    let body = json!({"exempt": req.exempt, "kind": req.kind, "reason": req.reason, "size": req.certificate_base64.as_ref().map(String::len)});
    ctx::mutate(
        &c,
        &team,
        &headers,
        "staff_tax_exempt",
        &body,
        false,
        staff_tax_exempt(&c, &team, &staff, &key, &req),
    )
    .await
}

/// POST /api/admin/billing/teams/:team/tax-hold-override
pub async fn tax_hold_override(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    proof: Option<Extension<SignInProof>>,
    Path(raw): Path<String>,
    headers: HeaderMap,
    Json(req): Json<HoldOverrideRequest>,
) -> Response {
    let (staff, c) = staff_ctx!(state, claims);
    step_up_or!(claims, proof);
    let team = team_or!(raw);
    let body = serde_json::to_value(&req).unwrap_or_default();
    ctx::mutate(
        &c,
        &team,
        &headers,
        "staff_tax_hold",
        &body,
        false,
        staff_hold_override(&c, &team, &staff, &req),
    )
    .await
}

/// POST /api/admin/billing/teams/:team/restore-from-payment
pub async fn restore_from_payment(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    proof: Option<Extension<SignInProof>>,
    Path(raw): Path<String>,
    headers: HeaderMap,
    Json(req): Json<InvoiceRef>,
) -> Response {
    let (staff, c) = staff_ctx!(state, claims);
    step_up_or!(claims, proof);
    let team = team_or!(raw);
    let key = key_of(&headers);
    let body = serde_json::to_value(&req).unwrap_or_default();
    ctx::mutate(
        &c,
        &team,
        &headers,
        "staff_restore",
        &body,
        false,
        staff_restore_from_payment(&c, &team, &staff, &key, &req),
    )
    .await
}

/// Every staff billing route: `(method, path under /api, handler)`.
#[cfg(test)]
pub const ROUTES: &[(&str, &str, &str)] = &[
    ("GET", "/admin/billing/teams", "billing_admin::list_teams"),
    (
        "GET",
        "/admin/billing/teams/:team",
        "billing_admin::get_team",
    ),
    (
        "GET",
        "/admin/billing/installs",
        "billing_admin::list_installs",
    ),
    (
        "POST",
        "/admin/billing/teams/:team/internal",
        "billing_admin::set_internal",
    ),
    (
        "POST",
        "/admin/billing/teams/:team/refund",
        "billing_admin::refund",
    ),
    (
        "POST",
        "/admin/billing/teams/:team/cancel-now",
        "billing_admin::cancel_now",
    ),
    (
        "POST",
        "/admin/billing/teams/:team/coupon",
        "billing_admin::coupon",
    ),
    (
        "POST",
        "/admin/billing/teams/:team/clear-dispute",
        "billing_admin::clear_dispute",
    ),
    (
        "POST",
        "/admin/billing/teams/:team/reconcile",
        "billing_admin::reconcile_team",
    ),
    (
        "POST",
        "/admin/billing/teams/:team/reissue",
        "billing_admin::reissue",
    ),
    (
        "POST",
        "/admin/billing/installs/:install",
        "billing_admin::install_state",
    ),
    (
        "POST",
        "/admin/billing/teams/:team/tax-exempt",
        "billing_admin::tax_exempt",
    ),
    (
        "POST",
        "/admin/billing/teams/:team/tax-hold-override",
        "billing_admin::tax_hold_override",
    ),
    (
        "POST",
        "/admin/billing/teams/:team/restore-from-payment",
        "billing_admin::restore_from_payment",
    ),
];

/// Money and plan actions: a fresh second factor first.
#[cfg(test)]
pub const STEP_UP: &[&str] = &[
    "billing_admin::set_internal",
    "billing_admin::refund",
    "billing_admin::cancel_now",
    "billing_admin::coupon",
    "billing_admin::clear_dispute",
    "billing_admin::reissue",
    "billing_admin::tax_exempt",
    "billing_admin::restore_from_payment",
    "billing_admin::install_state",
    "billing_admin::tax_hold_override",
];
