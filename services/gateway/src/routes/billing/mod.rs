//! Billing routes (spec 15.1): the Stripe webhook (task 1a) and the team's
//! billing API (task 1b). Staff routes are in `routes::billing_admin`.
//!
//! Hosted only: a self-hosted install answers 404 for every
//! `/api/billing/*` path (`middleware::hosted_only` and [`ctx::ctx`]).
//! Access is decided centrally from `permissions::CAPABILITIES`
//! (`billing.view` for the four reads, `billing.manage` for the rest); each
//! handler also checks the caller holds `billing.manage` in a session of its
//! own (a support view, an API key or a connected app never manages
//! billing). Mutations need `Idempotency-Key` and `If-Match` ([`ctx::mutate`]).

pub mod ctx;
#[cfg(test)]
pub mod openapi;
pub mod webhook;

pub use common::billing::routes::{error, team};

#[cfg(test)]
mod tests;

use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use common::billing::api::{
    CancelRequest, ConfigResponse, DetailsRequest, ErrorBody, IntervalRequest, InvoiceList,
    PayIntentResponse, PayRequest, PaymentMethodRequest, PreviewRequest, PreviewResponse,
    RefundRequest, StatusResponse, SubscribeRequest, SubscribeResponse, Summary, TaxIdInput,
    UsageResponse,
};
use serde::Deserialize;
use serde_json::{json, Value};

use self::ctx::{Caller, Reply};
use self::error::ApiError;
use crate::models::Claims;
use crate::AppState;
use axum::http::StatusCode;

/// Billing's error and reply types as HTTP answers (they live in `common`,
/// which has no web framework).
pub trait IntoResp {
    fn into_response(self) -> Response;
}

impl IntoResp for ApiError {
    fn into_response(self) -> Response {
        let status = StatusCode::from_u16(self.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        (status, Json(self.body())).into_response()
    }
}

impl IntoResp for Reply {
    fn into_response(self) -> Response {
        let status = StatusCode::from_u16(self.status).unwrap_or(StatusCode::OK);
        if status == StatusCode::NO_CONTENT {
            return status.into_response();
        }
        (status, Json(self.body)).into_response()
    }
}

macro_rules! ctx_or {
    ($state:expr) => {
        match ctx::ctx(&$state).await {
            Ok(c) => c,
            Err(e) => return e.into_response(),
        }
    };
}

fn respond<T: serde::Serialize>(r: Result<T, ApiError>) -> Response {
    match r {
        Ok(v) => Json(v).into_response(),
        Err(e) => e.into_response(),
    }
}

/// The caller, refused unless they manage billing.
fn manager(claims: &Claims) -> Result<Caller, ApiError> {
    let caller = ctx::caller(claims);
    caller.must_manage()?;
    Ok(caller)
}

use self::ctx::client_key;

async fn run(
    ctx: &ctx::Ctx,
    caller: &Caller,
    headers: &HeaderMap,
    route: &str,
    body: Value,
    work: impl std::future::Future<Output = Result<Reply, ApiError>>,
) -> Response {
    ctx::mutate(ctx, &caller.team, headers, route, &body, true, work).await
}

// ── Reads everyone on the team may make (billing.view) ──────────────────────

/// The publishable key, the mode and the prices.
#[utoipa::path(get, path = "/api/billing/config", tag = "Billing",
    responses((status = 200, body = ConfigResponse), (status = 404, body = ErrorBody)))]
pub async fn get_config(
    State(state): State<Arc<AppState>>,
    Extension(_claims): Extension<Claims>,
) -> Response {
    let ctx = ctx_or!(state);
    respond(team::config(&ctx).await)
}

/// The team's plan and status; the card, details and invoices only for
/// `billing.manage` holders.
#[utoipa::path(get, path = "/api/billing/summary", tag = "Billing",
    responses((status = 200, body = Summary), (status = 404, body = ErrorBody)))]
pub async fn get_summary(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Response {
    let ctx = ctx_or!(state);
    respond(team::summary(&ctx, &ctx::caller(&claims)).await)
}

#[derive(Debug, Deserialize)]
pub struct UsageQuery {
    pub month: Option<String>,
}

/// The month's plan usage (the gate's own counts).
#[utoipa::path(get, path = "/api/billing/usage", tag = "Billing",
    params(("month" = Option<String>, Query, description = "YYYY-MM; this month when left out")),
    responses((status = 200, body = UsageResponse), (status = 404, body = ErrorBody)))]
pub async fn get_usage(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<UsageQuery>,
) -> Response {
    let ctx = ctx_or!(state);
    respond(team::usage(&ctx, &ctx::caller(&claims), q.month.as_deref()).await)
}

/// Whether our payment provider answers.
#[utoipa::path(get, path = "/api/billing/status", tag = "Billing",
    responses((status = 200, body = StatusResponse), (status = 404, body = ErrorBody)))]
pub async fn get_status(
    State(state): State<Arc<AppState>>,
    Extension(_claims): Extension<Claims>,
) -> Response {
    let _ctx = ctx_or!(state);
    Json(team::status()).into_response()
}

// ── billing.manage ──────────────────────────────────────────────────────────

/// The first invoice for an interval and address, tax included.
#[utoipa::path(post, path = "/api/billing/preview", tag = "Billing", request_body = PreviewRequest,
    responses((status = 200, body = PreviewResponse), (status = 403, body = ErrorBody)))]
pub async fn preview(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(req): Json<PreviewRequest>,
) -> Response {
    let ctx = ctx_or!(state);
    if claims.require_role(2).is_err() {
        return ApiError::forbidden().into_response();
    }
    let caller = match manager(&claims) {
        Ok(c) => c,
        Err(e) => return e.into_response(),
    };
    respond(team::preview(&ctx, &caller, &req).await)
}

macro_rules! manager_or {
    ($claims:expr) => {
        match manager(&$claims) {
            Ok(c) => c,
            Err(e) => return e.into_response(),
        }
    };
}

/// Starts Team (12.1); a Free team paying for the relay upgrades its own
/// subscription (12.1b).
#[utoipa::path(post, path = "/api/billing/subscribe", tag = "Billing", request_body = SubscribeRequest,
    params(("Idempotency-Key" = String, Header), ("If-Match" = String, Header)),
    responses((status = 200, body = SubscribeResponse), (status = 409, body = ErrorBody),
        (status = 422, body = ErrorBody), (status = 503, body = ErrorBody)))]
pub async fn subscribe(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    headers: HeaderMap,
    Json(req): Json<SubscribeRequest>,
) -> Response {
    let ctx = ctx_or!(state);
    if claims.require_role(2).is_err() {
        return ApiError::forbidden().into_response();
    }
    let caller = manager_or!(claims);
    let key = client_key(&headers);
    let body = serde_json::to_value(&req).unwrap_or_default();
    let clock = ctx::test_clock(&ctx, &headers).await;
    let work = team::subscribe(&ctx, &caller, &key, req, clock.as_deref());
    run(&ctx, &caller, &headers, "subscribe", body, work).await
}

/// After the client confirmed the payment: the state now.
#[utoipa::path(post, path = "/api/billing/subscribe/confirm", tag = "Billing",
    params(("Idempotency-Key" = String, Header), ("If-Match" = String, Header)),
    responses((status = 200, body = Summary)))]
pub async fn subscribe_confirm(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    headers: HeaderMap,
) -> Response {
    let ctx = ctx_or!(state);
    if claims.require_role(2).is_err() {
        return ApiError::forbidden().into_response();
    }
    let caller = manager_or!(claims);
    let work = team::confirm(&ctx, &caller);
    run(
        &ctx,
        &caller,
        &headers,
        "subscribe_confirm",
        json!({}),
        work,
    )
    .await
}

/// Cancels a pending first payment (Start again).
#[utoipa::path(post, path = "/api/billing/subscribe/abandon", tag = "Billing",
    params(("Idempotency-Key" = String, Header), ("If-Match" = String, Header)),
    responses((status = 200, body = Summary), (status = 409, body = ErrorBody)))]
pub async fn subscribe_abandon(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    headers: HeaderMap,
) -> Response {
    let ctx = ctx_or!(state);
    if claims.require_role(2).is_err() {
        return ApiError::forbidden().into_response();
    }
    let caller = manager_or!(claims);
    let work = team::abandon(&ctx, &caller);
    run(
        &ctx,
        &caller,
        &headers,
        "subscribe_abandon",
        json!({}),
        work,
    )
    .await
}

/// A SetupIntent for a new card.
#[utoipa::path(post, path = "/api/billing/card/setup", tag = "Billing",
    params(("Idempotency-Key" = String, Header), ("If-Match" = String, Header)),
    responses((status = 200, body = common::billing::api::ClientSecret)))]
pub async fn card_setup(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    headers: HeaderMap,
) -> Response {
    let ctx = ctx_or!(state);
    if claims.require_role(2).is_err() {
        return ApiError::forbidden().into_response();
    }
    let caller = manager_or!(claims);
    let key = client_key(&headers);
    let work = team::card_setup(&ctx, &caller, &key);
    run(&ctx, &caller, &headers, "card_setup", json!({}), work).await
}

/// Makes a saved card the one charged; pays what is owed with it (12.3).
#[utoipa::path(post, path = "/api/billing/card/default", tag = "Billing", request_body = PaymentMethodRequest,
    params(("Idempotency-Key" = String, Header), ("If-Match" = String, Header)),
    responses((status = 200, body = Summary)))]
pub async fn card_default(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    headers: HeaderMap,
    Json(req): Json<PaymentMethodRequest>,
) -> Response {
    let ctx = ctx_or!(state);
    if claims.require_role(2).is_err() {
        return ApiError::forbidden().into_response();
    }
    let caller = manager_or!(claims);
    let key = client_key(&headers);
    let body = serde_json::to_value(&req).unwrap_or_default();
    let work = team::card_default(&ctx, &caller, &key, &req.payment_method);
    run(&ctx, &caller, &headers, "card_default", body, work).await
}

/// Removes the saved card (only when nothing will be charged).
#[utoipa::path(delete, path = "/api/billing/card", tag = "Billing",
    params(("Idempotency-Key" = String, Header), ("If-Match" = String, Header)),
    responses((status = 200, body = Summary), (status = 409, body = ErrorBody)))]
pub async fn card_remove(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    headers: HeaderMap,
) -> Response {
    let ctx = ctx_or!(state);
    if claims.require_role(2).is_err() {
        return ApiError::forbidden().into_response();
    }
    let caller = manager_or!(claims);
    let work = team::card_remove(&ctx, &caller);
    run(&ctx, &caller, &headers, "card_remove", json!({}), work).await
}

/// Pays an open invoice; on a paused team, restores Team (T12).
#[utoipa::path(post, path = "/api/billing/invoices/{id}/pay", tag = "Billing", request_body = PayRequest,
    params(("id" = String, Path), ("Idempotency-Key" = String, Header), ("If-Match" = String, Header)),
    responses((status = 200, body = common::billing::api::PayResponse)))]
pub async fn invoice_pay(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: Option<Json<PayRequest>>,
) -> Response {
    let ctx = ctx_or!(state);
    if claims.require_role(2).is_err() {
        return ApiError::forbidden().into_response();
    }
    let caller = manager_or!(claims);
    let req = body.map(|b| b.0).unwrap_or_default();
    let key = client_key(&headers);
    let v = json!({"id": id, "payment_method": req.payment_method});
    let work = team::pay_invoice(&ctx, &caller, &key, &id, req.payment_method.as_deref());
    run(&ctx, &caller, &headers, "invoice_pay", v, work).await
}

/// The invoice's confirmation secret (save card and pay, 12.3).
#[utoipa::path(post, path = "/api/billing/invoices/{id}/pay-intent", tag = "Billing",
    params(("id" = String, Path)), responses((status = 200, body = PayIntentResponse)))]
pub async fn invoice_pay_intent(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
) -> Response {
    let ctx = ctx_or!(state);
    if claims.require_role(2).is_err() {
        return ApiError::forbidden().into_response();
    }
    let caller = manager_or!(claims);
    respond(team::pay_intent(&ctx, &caller, &id).await)
}

/// What restoring a paused team charges today.
#[utoipa::path(post, path = "/api/billing/restore/preview", tag = "Billing",
    responses((status = 200, description = "`{total, lines}`")))]
pub async fn restore_preview(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Response {
    let ctx = ctx_or!(state);
    if claims.require_role(2).is_err() {
        return ApiError::forbidden().into_response();
    }
    let caller = manager_or!(claims);
    respond(team::restore_preview(&ctx, &caller).await)
}

#[derive(Debug, Deserialize)]
pub struct CursorQuery {
    pub cursor: Option<String>,
}

/// The team's invoices, newest first.
#[utoipa::path(get, path = "/api/billing/invoices", tag = "Billing",
    params(("cursor" = Option<String>, Query)), responses((status = 200, body = InvoiceList)))]
pub async fn list_invoices(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<CursorQuery>,
) -> Response {
    let ctx = ctx_or!(state);
    if claims.require_role(2).is_err() {
        return ApiError::forbidden().into_response();
    }
    let caller = manager_or!(claims);
    respond(team::invoices(&ctx, &caller, q.cursor.as_deref()).await)
}

/// One invoice with its lines, tax, payment and credit notes.
#[utoipa::path(get, path = "/api/billing/invoices/{id}", tag = "Billing",
    params(("id" = String, Path)), responses((status = 200, description = "The invoice")))]
pub async fn get_invoice(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
) -> Response {
    let ctx = ctx_or!(state);
    if claims.require_role(2).is_err() {
        return ApiError::forbidden().into_response();
    }
    let caller = manager_or!(claims);
    respond(team::invoice(&ctx, &caller, &id).await)
}

#[derive(Debug, Default, Deserialize, serde::Serialize, utoipa::ToSchema)]
pub struct SendRequest {
    /// The billing email or a team member's address; the billing email when
    /// left out.
    pub to: Option<String>,
}

/// Emails a copy of the invoice (five a day).
#[utoipa::path(post, path = "/api/billing/invoices/{id}/send", tag = "Billing", request_body = SendRequest,
    params(("id" = String, Path), ("Idempotency-Key" = String, Header), ("If-Match" = String, Header)),
    responses((status = 204, description = "Sent"), (status = 422, body = ErrorBody)))]
pub async fn invoice_send(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: Option<Json<SendRequest>>,
) -> Response {
    let ctx = ctx_or!(state);
    if claims.require_role(2).is_err() {
        return ApiError::forbidden().into_response();
    }
    let caller = manager_or!(claims);
    let req = body.map(|b| b.0).unwrap_or_default();
    let v = json!({"id": id, "to": req.to});
    let work = team::send_invoice(&ctx, &caller, &id, req.to.as_deref());
    run(&ctx, &caller, &headers, "invoice_send", v, work).await
}

/// Every invoice PDF in one zip, linked for five minutes.
#[utoipa::path(post, path = "/api/billing/invoices/archive", tag = "Billing",
    params(("Idempotency-Key" = String, Header), ("If-Match" = String, Header)),
    responses((status = 200, description = "`{url}`")))]
pub async fn invoices_archive(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    headers: HeaderMap,
) -> Response {
    let ctx = ctx_or!(state);
    if claims.require_role(2).is_err() {
        return ApiError::forbidden().into_response();
    }
    let caller = manager_or!(claims);
    let work = async { team::archive(&ctx, &caller).await.and_then(ctx::ok) };
    run(&ctx, &caller, &headers, "invoices_archive", json!({}), work).await
}

/// The billing name, email and address (future invoices).
#[utoipa::path(put, path = "/api/billing/details", tag = "Billing", request_body = DetailsRequest,
    params(("Idempotency-Key" = String, Header), ("If-Match" = String, Header)),
    responses((status = 200, body = Summary)))]
pub async fn put_details(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    headers: HeaderMap,
    Json(req): Json<DetailsRequest>,
) -> Response {
    let ctx = ctx_or!(state);
    if claims.require_role(2).is_err() {
        return ApiError::forbidden().into_response();
    }
    let caller = manager_or!(claims);
    let key = client_key(&headers);
    let body = serde_json::to_value(&req).unwrap_or_default();
    let work = team::details(&ctx, &caller, &key, &req);
    run(&ctx, &caller, &headers, "details", body, work).await
}

/// Adds a tax id.
#[utoipa::path(post, path = "/api/billing/tax-ids", tag = "Billing", request_body = TaxIdInput,
    params(("Idempotency-Key" = String, Header), ("If-Match" = String, Header)),
    responses((status = 200, body = Summary), (status = 422, body = ErrorBody)))]
pub async fn add_tax_id(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    headers: HeaderMap,
    Json(req): Json<TaxIdInput>,
) -> Response {
    let ctx = ctx_or!(state);
    if claims.require_role(2).is_err() {
        return ApiError::forbidden().into_response();
    }
    let caller = manager_or!(claims);
    let key = client_key(&headers);
    let body = serde_json::to_value(&req).unwrap_or_default();
    let work = team::add_tax(&ctx, &caller, &key, &req);
    run(&ctx, &caller, &headers, "tax_ids", body, work).await
}

/// Removes a tax id.
#[utoipa::path(delete, path = "/api/billing/tax-ids/{id}", tag = "Billing",
    params(("id" = String, Path), ("Idempotency-Key" = String, Header), ("If-Match" = String, Header)),
    responses((status = 200, body = Summary)))]
pub async fn remove_tax_id(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Response {
    let ctx = ctx_or!(state);
    if claims.require_role(2).is_err() {
        return ApiError::forbidden().into_response();
    }
    let caller = manager_or!(claims);
    let work = team::remove_tax(&ctx, &caller, &id);
    run(
        &ctx,
        &caller,
        &headers,
        "tax_ids_delete",
        json!({"id": id}),
        work,
    )
    .await
}

/// Cancels at the end of the period (12.6).
#[utoipa::path(post, path = "/api/billing/cancel", tag = "Billing", request_body = CancelRequest,
    params(("Idempotency-Key" = String, Header), ("If-Match" = String, Header)),
    responses((status = 200, body = Summary), (status = 409, body = ErrorBody)))]
pub async fn cancel(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    headers: HeaderMap,
    Json(req): Json<CancelRequest>,
) -> Response {
    let ctx = ctx_or!(state);
    if claims.require_role(2).is_err() {
        return ApiError::forbidden().into_response();
    }
    let caller = manager_or!(claims);
    let key = client_key(&headers);
    let body = serde_json::to_value(&req).unwrap_or_default();
    let work = team::cancel(&ctx, &caller, &key, &req);
    run(&ctx, &caller, &headers, "cancel", body, work).await
}

/// Undoes a cancel before the period ends.
#[utoipa::path(post, path = "/api/billing/resume", tag = "Billing",
    params(("Idempotency-Key" = String, Header), ("If-Match" = String, Header)),
    responses((status = 200, body = Summary)))]
pub async fn resume(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    headers: HeaderMap,
) -> Response {
    let ctx = ctx_or!(state);
    if claims.require_role(2).is_err() {
        return ApiError::forbidden().into_response();
    }
    let caller = manager_or!(claims);
    let key = client_key(&headers);
    let work = team::resume(&ctx, &caller, &key);
    run(&ctx, &caller, &headers, "resume", json!({}), work).await
}

/// Monthly to annual now; annual to monthly at the term end (12.9).
#[utoipa::path(post, path = "/api/billing/interval", tag = "Billing", request_body = IntervalRequest,
    params(("Idempotency-Key" = String, Header), ("If-Match" = String, Header)),
    responses((status = 200, body = Summary)))]
pub async fn change_interval(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    headers: HeaderMap,
    Json(req): Json<IntervalRequest>,
) -> Response {
    let ctx = ctx_or!(state);
    if claims.require_role(2).is_err() {
        return ApiError::forbidden().into_response();
    }
    let caller = manager_or!(claims);
    let key = client_key(&headers);
    let body = serde_json::to_value(&req).unwrap_or_default();
    let work = team::interval(&ctx, &caller, &key, req.interval, req.expected_total);
    run(&ctx, &caller, &headers, "interval", body, work).await
}

/// What switching the billing period charges.
#[utoipa::path(post, path = "/api/billing/interval/preview", tag = "Billing", request_body = IntervalRequest,
    responses((status = 200, body = PreviewResponse)))]
pub async fn interval_preview(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(req): Json<IntervalRequest>,
) -> Response {
    let ctx = ctx_or!(state);
    if claims.require_role(2).is_err() {
        return ApiError::forbidden().into_response();
    }
    let caller = manager_or!(claims);
    respond(team::interval_preview(&ctx, &caller, req.interval).await)
}

/// Undoes a scheduled move to monthly.
#[utoipa::path(delete, path = "/api/billing/interval/scheduled", tag = "Billing",
    params(("Idempotency-Key" = String, Header), ("If-Match" = String, Header)),
    responses((status = 200, body = Summary)))]
pub async fn unschedule_interval(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    headers: HeaderMap,
) -> Response {
    let ctx = ctx_or!(state);
    if claims.require_role(2).is_err() {
        return ApiError::forbidden().into_response();
    }
    let caller = manager_or!(claims);
    let work = team::interval_unschedule(&ctx, &caller);
    run(
        &ctx,
        &caller,
        &headers,
        "interval_unschedule",
        json!({}),
        work,
    )
    .await
}

/// Past due or paused: end Team now (12.5).
#[utoipa::path(post, path = "/api/billing/stop", tag = "Billing",
    params(("Idempotency-Key" = String, Header), ("If-Match" = String, Header)),
    responses((status = 200, body = Summary), (status = 409, body = ErrorBody)))]
pub async fn stop(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    headers: HeaderMap,
) -> Response {
    let ctx = ctx_or!(state);
    if claims.require_role(2).is_err() {
        return ApiError::forbidden().into_response();
    }
    let caller = manager_or!(claims);
    let work = team::stop(&ctx, &caller);
    run(&ctx, &caller, &headers, "stop", json!({}), work).await
}

/// Asks support for a refund (a ticket).
#[utoipa::path(post, path = "/api/billing/refund-request", tag = "Billing", request_body = RefundRequest,
    params(("Idempotency-Key" = String, Header), ("If-Match" = String, Header)),
    responses((status = 200, description = "`{ticket_id}`")))]
pub async fn refund_request(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    headers: HeaderMap,
    Json(req): Json<RefundRequest>,
) -> Response {
    let ctx = ctx_or!(state);
    if claims.require_role(2).is_err() {
        return ApiError::forbidden().into_response();
    }
    let caller = manager_or!(claims);
    let body = serde_json::to_value(&req).unwrap_or_default();
    let work = refund_ticket(&state, &ctx, &caller, &claims, &req);
    run(&ctx, &caller, &headers, "refund_request", body, work).await
}

/// `POST /refund-request`: a support ticket with the invoice named.
async fn refund_ticket(
    state: &Arc<AppState>,
    ctx: &ctx::Ctx,
    caller: &Caller,
    claims: &Claims,
    req: &RefundRequest,
) -> Result<Reply, ApiError> {
    let row = ctx.row(&caller.team).await?;
    if row.internal {
        return Err(ApiError::internal_team());
    }
    let inv = team::own_invoice(ctx, &row, &req.invoice_id, &[]).await?;
    let number = inv
        .get("number")
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| req.invoice_id.clone());
    let body = format!(
        "Refund request for invoice {number}.\n\n{}",
        req.message.trim()
    );
    let subject = format!("Refund request: invoice {number}");
    let ticket = ctx::open_ticket(state, claims, &subject, &body)
        .await
        .map_err(|e| {
            tracing::warn!(error = %e, "refund request ticket not opened");
            ApiError::new(
                503,
                "ticket_unavailable",
                "The support ticket couldn't be opened. Try again in a minute.",
            )
        })?;
    ctx::ok(json!({ "ticket_id": ticket }))
}

/// Every team billing route: `(method, path under /api, handler)`. The
/// router in `main.rs`, the permissions table and the tests read this.
#[cfg(test)]
pub const ROUTES: &[(&str, &str, &str)] = &[
    ("GET", "/billing/config", "billing::get_config"),
    ("GET", "/billing/summary", "billing::get_summary"),
    ("GET", "/billing/usage", "billing::get_usage"),
    ("GET", "/billing/status", "billing::get_status"),
    ("POST", "/billing/preview", "billing::preview"),
    ("POST", "/billing/subscribe", "billing::subscribe"),
    (
        "POST",
        "/billing/subscribe/confirm",
        "billing::subscribe_confirm",
    ),
    (
        "POST",
        "/billing/subscribe/abandon",
        "billing::subscribe_abandon",
    ),
    ("POST", "/billing/card/setup", "billing::card_setup"),
    ("POST", "/billing/card/default", "billing::card_default"),
    ("DELETE", "/billing/card", "billing::card_remove"),
    ("GET", "/billing/invoices", "billing::list_invoices"),
    (
        "POST",
        "/billing/invoices/archive",
        "billing::invoices_archive",
    ),
    ("GET", "/billing/invoices/:id", "billing::get_invoice"),
    ("POST", "/billing/invoices/:id/pay", "billing::invoice_pay"),
    (
        "POST",
        "/billing/invoices/:id/pay-intent",
        "billing::invoice_pay_intent",
    ),
    (
        "POST",
        "/billing/invoices/:id/send",
        "billing::invoice_send",
    ),
    (
        "POST",
        "/billing/restore/preview",
        "billing::restore_preview",
    ),
    ("PUT", "/billing/details", "billing::put_details"),
    ("POST", "/billing/tax-ids", "billing::add_tax_id"),
    ("DELETE", "/billing/tax-ids/:id", "billing::remove_tax_id"),
    ("POST", "/billing/cancel", "billing::cancel"),
    ("POST", "/billing/resume", "billing::resume"),
    ("POST", "/billing/interval", "billing::change_interval"),
    (
        "POST",
        "/billing/interval/preview",
        "billing::interval_preview",
    ),
    (
        "DELETE",
        "/billing/interval/scheduled",
        "billing::unschedule_interval",
    ),
    ("POST", "/billing/stop", "billing::stop"),
    ("POST", "/billing/refund-request", "billing::refund_request"),
];

/// Mutations: they need `Idempotency-Key` and `If-Match`.
#[cfg(test)]
pub fn is_mutation(handler: &str) -> bool {
    !matches!(
        handler,
        "billing::get_config"
            | "billing::get_summary"
            | "billing::get_usage"
            | "billing::get_status"
            | "billing::preview"
            | "billing::list_invoices"
            | "billing::get_invoice"
            | "billing::invoice_pay_intent"
            | "billing::restore_preview"
            | "billing::interval_preview"
    )
}
