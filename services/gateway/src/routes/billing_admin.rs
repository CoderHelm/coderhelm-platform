//! Staff billing routes (spec 15.3): CoderHelm's platform admins only,
//! hosted only (`/admin/*` answers 404 on a self-hosted install).
//!
//! Every action needs a reason, is written to the staff audit stream
//! (`STAFFAUDIT` / `<ulid>`) and the team's audit log, and raises a staff
//! alert (emailed to support). Money and plan actions also need a sign-in
//! with a second factor in the last 15 minutes ([`fresh_second_factor`]).

use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use common::billing::effects::{Effect, Template};
use common::billing::reconcile::Reason;
use common::billing::store::{self, Cond};
use common::billing::stripe::{IdemKey, Params};
use common::billing::types::{
    Interval, Plan, RelayBillRow, RelayState, State as BState, RELAYBILL_SK,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::billing::ctx::{self, ok, update_row, Ctx, Reply};
use super::billing::error::ApiError;
use super::billing::team;
use crate::auth::jwt::SignInProof;
use crate::models::Claims;
use crate::AppState;

/// How recent the second factor must be for money and plan actions.
pub const STEP_UP_SECS: u64 = 15 * 60;

pub const STAFF_AUDIT_PK: &str = "STAFFAUDIT";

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

fn reason_of(r: &Option<String>) -> Result<String, ApiError> {
    match r.as_deref().map(str::trim).filter(|r| !r.is_empty()) {
        Some(r) => Ok(r.chars().take(500).collect()),
        None => Err(ApiError::new(
            400,
            "reason_required",
            "Say why: a reason is required.",
        )),
    }
}

/// The staff audit line, the team's audit entry and the staff alert.
async fn record(c: &Ctx, team: &str, staff: &str, action: &str, reason: &str, object: &str) {
    let now = c.now();
    let item = json!({
        "pk": STAFF_AUDIT_PK,
        "sk": ulid::Ulid::new().to_string(),
        "staff": staff,
        "team_id": team,
        "action": format!("billing.{action}"),
        "reason": reason,
        "object": object,
        "at": ctx::fmt(now),
    });
    if let Value::Object(item) = item {
        let _ = c.table.put(item, Cond::Any).await;
    }
    team::effects(
        c,
        team,
        vec![
            (
                Effect::Audit {
                    action: action.into(),
                },
                format!("staff:{staff}:{}", now.timestamp()),
            ),
            (
                Effect::StaffAlert {
                    name: format!("staff_action:{action}"),
                },
                format!("{object}:{}", now.timestamp()),
            ),
        ],
    )
    .await;
}

async fn reconcile(c: &Ctx, team: &str, staff: &str) -> Result<(), ApiError> {
    c.reconciler()
        .reconcile_and_drain(team, &Reason::new(format!("staff:{staff}")))
        .await?;
    Ok(())
}

fn unix_now() -> u64 {
    chrono::Utc::now().timestamp().max(0) as u64
}

// ── List ────────────────────────────────────────────────────────────────────

#[derive(Debug, Deserialize, Default)]
pub struct TeamsQuery {
    pub plan: Option<String>,
    pub state: Option<String>,
    pub q: Option<String>,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct StaffTeamRow {
    pub team_id: String,
    pub plan: Plan,
    pub state: BState,
    pub internal: bool,
    pub interval: Option<Interval>,
    /// The Team price per month in cents (annual divided by 12); 0 when
    /// not paying.
    pub monthly_amount: i64,
    pub runs: u64,
    pub build_minutes: u64,
    pub dispute_block: bool,
}

pub async fn staff_list(c: &Ctx, q: &TeamsQuery) -> Result<Vec<StaffTeamRow>, ApiError> {
    let rows = c.table.scan_sk(common::billing::types::BILLING_SK).await?;
    let mut out = Vec::new();
    for item in rows {
        let Ok(r) = store::row_from_item(&item) else {
            continue;
        };
        if q.plan
            .as_deref()
            .is_some_and(|p| serde_json::to_value(r.plan).ok() != Some(json!(p)))
        {
            continue;
        }
        if q.state.as_deref().is_some_and(|s| r.state.as_str() != s) {
            continue;
        }
        if q.q.as_deref().is_some_and(|needle| {
            !r.team_id
                .to_ascii_lowercase()
                .contains(&needle.to_ascii_lowercase())
                && !r
                    .billing_email
                    .as_deref()
                    .unwrap_or("")
                    .to_ascii_lowercase()
                    .contains(&needle.to_ascii_lowercase())
        }) {
            continue;
        }
        let monthly_amount = match (r.state, r.interval) {
            (BState::Active | BState::Canceling | BState::PastDue, Some(i)) => {
                match c.price(c.team_price(i)).await {
                    Ok(p) => {
                        let a = p.unit_amount.unwrap_or(0);
                        if i == Interval::Year {
                            a / 12
                        } else {
                            a
                        }
                    }
                    Err(_) => 0,
                }
            }
            _ => 0,
        };
        let usage = common::billing::usage::month_usage_with(c.usage.as_ref(), &r.team_id, c.now())
            .await
            .ok();
        out.push(StaffTeamRow {
            team_id: r.team_id.clone(),
            plan: r.plan,
            state: r.state,
            internal: r.internal,
            interval: r.interval,
            monthly_amount,
            runs: usage.as_ref().map(|u| u.runs).unwrap_or(0),
            build_minutes: usage.as_ref().map(|u| u.build_minutes).unwrap_or(0),
            dispute_block: r.dispute_block,
        });
    }
    out.sort_by(|a, b| a.team_id.cmp(&b.team_id));
    Ok(out)
}

// ── Actions ─────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Deserialize, Serialize, utoipa::ToSchema)]
pub struct InternalRequest {
    pub internal: bool,
    pub reason: Option<String>,
}

/// T17 / T18. Marking internal cancels any subscription now (no proration,
/// no automatic refund) before the row turns internal, after which no Stripe
/// call is ever made for the team.
pub async fn staff_internal(
    c: &Ctx,
    team: &str,
    staff: &str,
    req: &InternalRequest,
) -> Result<Reply, ApiError> {
    let reason = reason_of(&req.reason)?;
    let row = c.row(team).await?;
    if req.internal {
        if row.internal {
            return Err(ApiError::wrong_state("This team is already internal."));
        }
        if row.stripe_subscription_id.is_some()
            && !matches!(
                row.subscription_status.as_deref(),
                Some("canceled" | "incomplete_expired")
            )
        {
            team::end_now(c, &row, "internal").await?;
        }
        let now = c.now_s();
        let by = format!("staff:{staff}");
        update_row(c, team, "staff_internal", move |r| {
            r.internal = true;
            r.state = BState::Internal;
            r.plan = Plan::Team;
            r.internal_reason = Some(by.clone());
            r.internal_set_at = Some(now.clone());
            r.internal_set_by = Some(by.clone());
            r.checkout_lock = None;
            r.checkout_lock_by = None;
            r.checkout_lock_until = None;
        })
        .await?;
        common::billing::entitlements::invalidate(team);
        record(c, team, staff, "internal_set", &reason, team).await;
    } else {
        if !row.internal {
            return Err(ApiError::wrong_state("This team isn't internal."));
        }
        let by = format!("staff:{staff}");
        let now = c.now_s();
        update_row(c, team, "staff_internal", move |r| {
            r.internal = false;
            r.state = BState::Free;
            r.plan = Plan::Free;
            r.internal_reason = None;
            r.internal_set_at = Some(now.clone());
            r.internal_set_by = Some(by.clone());
        })
        .await?;
        common::billing::entitlements::invalidate(team);
        record(c, team, staff, "internal_unset", &reason, team).await;
        team::effects(
            c,
            team,
            vec![(
                Effect::Send {
                    template: Template::PlanChangedByStaff,
                },
                format!("internal_unset:{}", c.now().timestamp()),
            )],
        )
        .await;
    }
    ok(json!({"team_id": team, "internal": req.internal}))
}

#[derive(Debug, Clone, Deserialize, Serialize, utoipa::ToSchema)]
pub struct RefundStaffRequest {
    pub invoice_id: String,
    /// Cents; the whole refundable amount when left out.
    pub amount: Option<i64>,
    pub reason: Option<String>,
    #[serde(default)]
    pub cancel_now: bool,
}

/// A refund through a credit note, capped at what was paid less earlier
/// refunds (12.14).
pub async fn staff_refund(
    c: &Ctx,
    team: &str,
    staff: &str,
    key: &str,
    req: &RefundStaffRequest,
) -> Result<Reply, ApiError> {
    let reason = reason_of(&req.reason)?;
    let row = c.row(team).await?;
    if row.internal {
        return Err(ApiError::internal_team());
    }
    let tc = c.stripe.team(&row)?;
    let inv: Value = c
        .stripe
        .get(&format!("/v1/invoices/{}", req.invoice_id), Params::new())
        .await?;
    if inv.get("customer").and_then(Value::as_str) != row.stripe_customer_id.as_deref()
        || row.stripe_customer_id.is_none()
    {
        return Err(ApiError::not_found());
    }
    let paid = inv.get("amount_paid").and_then(Value::as_i64).unwrap_or(0);
    let before = inv
        .get("post_payment_credit_notes_amount")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let left = paid - before;
    let amount = req.amount.unwrap_or(left);
    if amount <= 0 || amount > left {
        return Err(ApiError::new(
            422,
            "refund_too_large",
            format!("At most {left} cents of this invoice can be refunded."),
        )
        .with(json!({ "refundable": left })));
    }
    let p = Params::new()
        .add("invoice", req.invoice_id.clone())
        .add("amount", amount.to_string())
        .add("refund_amount", amount.to_string())
        .add("reason", "order_change")
        .add("memo", reason.clone());
    let note = tc
        .create_credit_note(p.clone(), IdemKey::client("staff_refund", team, key, &p))
        .await?;
    if req.cancel_now {
        team::end_now(c, &row, "staff_cancel").await?;
    }
    reconcile(c, team, staff).await?;
    record(c, team, staff, "refund", &reason, &note.id).await;
    ok(json!({"credit_note": note.id, "amount": amount, "canceled": req.cancel_now}))
}

#[derive(Debug, Clone, Deserialize, Serialize, utoipa::ToSchema)]
pub struct CancelNowRequest {
    pub reason: Option<String>,
    pub refund_invoice_id: Option<String>,
}

pub async fn staff_cancel_now(
    c: &Ctx,
    team: &str,
    staff: &str,
    key: &str,
    req: &CancelNowRequest,
) -> Result<Reply, ApiError> {
    let reason = reason_of(&req.reason)?;
    let row = c.row(team).await?;
    if row.internal {
        return Err(ApiError::internal_team());
    }
    if let Some(inv) = req.refund_invoice_id.clone() {
        let r = RefundStaffRequest {
            invoice_id: inv,
            amount: None,
            reason: Some(reason.clone()),
            cancel_now: true,
        };
        return staff_refund(c, team, staff, key, &r).await;
    }
    let sub = row.stripe_subscription_id.clone().unwrap_or_default();
    if sub.is_empty() {
        return Err(ApiError::wrong_state("This team has no subscription."));
    }
    match c.stripe.team(&row)?.cancel_subscription(&sub).await {
        Ok(_) => {}
        Err(e) if e.is_not_found() => {}
        Err(e) => return Err(e.into()),
    }
    reconcile(c, team, staff).await?;
    record(c, team, staff, "team_to_free", &reason, &sub).await;
    ok(json!({"canceled": true}))
}

#[derive(Debug, Clone, Deserialize, Serialize, utoipa::ToSchema)]
pub struct CouponRequest {
    pub coupon_id: Option<String>,
    #[serde(default)]
    pub remove: bool,
    pub reason: Option<String>,
}

pub async fn staff_coupon(
    c: &Ctx,
    team: &str,
    staff: &str,
    key: &str,
    req: &CouponRequest,
) -> Result<Reply, ApiError> {
    let reason = reason_of(&req.reason)?;
    let row = c.row(team).await?;
    let sub = row.stripe_subscription_id.clone().unwrap_or_default();
    if sub.is_empty() {
        return Err(ApiError::wrong_state("This team has no subscription."));
    }
    let p = if req.remove {
        Params::new().add("discounts", "")
    } else {
        let id = req
            .coupon_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let Some(id) = id else {
            return Err(ApiError::bad_request(
                "Name the coupon, or remove the discount.",
            ));
        };
        Params::new().add("discounts[0][coupon]", id)
    };
    c.stripe
        .team(&row)?
        .update_subscription(
            &sub,
            p.clone(),
            IdemKey::client("staff_coupon", team, key, &p),
        )
        .await?;
    reconcile(c, team, staff).await?;
    record(c, team, staff, "coupon_applied", &reason, &sub).await;
    ok(json!({"removed": req.remove}))
}

#[derive(Debug, Clone, Deserialize, Serialize, utoipa::ToSchema)]
pub struct NoteRequest {
    pub note: Option<String>,
}

/// T15: the block lifts and collection resumes.
pub async fn staff_clear_dispute(
    c: &Ctx,
    team: &str,
    staff: &str,
    req: &NoteRequest,
) -> Result<Reply, ApiError> {
    let reason = reason_of(&req.note)?;
    let row = c.row(team).await?;
    if !row.dispute_block {
        return Err(ApiError::wrong_state("This team has no dispute block."));
    }
    let dispute = row.dispute_id.clone().unwrap_or_default();
    if let Some(sub) = row.stripe_subscription_id.as_deref().filter(|_| {
        !matches!(
            row.subscription_status.as_deref(),
            Some("canceled" | "incomplete_expired")
        )
    }) {
        c.stripe
            .team(&row)?
            .pause_collection(
                sub,
                false,
                IdemKey::fixed(format!("dispute_clear:{team}:{dispute}")),
            )
            .await?;
    }
    update_row(c, team, "staff_clear_dispute", |r| {
        r.dispute_block = false;
        r.dispute_id = None;
    })
    .await?;
    reconcile(c, team, staff).await?;
    record(c, team, staff, "dispute_closed", &reason, &dispute).await;
    ok(json!({"cleared": true}))
}

#[derive(Debug, Clone, Deserialize, Serialize, utoipa::ToSchema)]
pub struct InvoiceRef {
    pub invoice_id: String,
    pub reason: Option<String>,
}

/// 12.12: a full credit note paid out of band, and a one-off invoice with
/// the same lines marked paid out of band (it carries the new details).
pub async fn staff_reissue(
    c: &Ctx,
    team: &str,
    staff: &str,
    key: &str,
    req: &InvoiceRef,
) -> Result<Reply, ApiError> {
    let reason = reason_of(&req.reason)?;
    let row = c.row(team).await?;
    let tc = c.stripe.team(&row)?;
    let inv: Value = c
        .stripe
        .get(&format!("/v1/invoices/{}", req.invoice_id), Params::new())
        .await?;
    let cus = row.stripe_customer_id.clone().unwrap_or_default();
    if cus.is_empty() || inv.get("customer").and_then(Value::as_str) != Some(cus.as_str()) {
        return Err(ApiError::not_found());
    }
    if inv.get("status").and_then(Value::as_str) != Some("paid") {
        return Err(ApiError::wrong_state("Only a paid invoice is re-issued."));
    }
    let total = inv.get("total").and_then(Value::as_i64).unwrap_or(0);
    let p = Params::new()
        .add("invoice", req.invoice_id.clone())
        .add("amount", total.to_string())
        .add("out_of_band_amount", total.to_string())
        .add("memo", "Re-issued with updated details");
    let note = tc
        .create_credit_note(p.clone(), IdemKey::client("reissue_note", team, key, &p))
        .await?;
    let p = Params::new()
        .add("customer", cus.clone())
        .add("collection_method", "send_invoice")
        .add("days_until_due", "0")
        .add("auto_advance", "false")
        .add("metadata[team_id]", team)
        .add("metadata[reissue_of]", req.invoice_id.clone());
    let fresh: Value = tc
        .post(
            "/v1/invoices",
            p.clone(),
            IdemKey::client("reissue_invoice", team, key, &p),
        )
        .await?;
    let fresh_id = fresh
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let lines = inv
        .pointer("/lines/data")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    for (i, l) in lines.iter().enumerate() {
        let p = Params::new()
            .add("customer", cus.clone())
            .add("invoice", fresh_id.clone())
            .add(
                "amount",
                l.get("amount")
                    .and_then(Value::as_i64)
                    .unwrap_or(0)
                    .to_string(),
            )
            .add(
                "currency",
                inv.get("currency").and_then(Value::as_str).unwrap_or("usd"),
            )
            .add(
                "description",
                l.get("description")
                    .and_then(Value::as_str)
                    .unwrap_or("CoderHelm"),
            );
        let _: Value = tc
            .post(
                "/v1/invoiceitems",
                p.clone(),
                IdemKey::fixed(format!("reissue_line:{team}:{fresh_id}:{i}")),
            )
            .await?;
    }
    let _: Value = tc
        .post(
            &format!("/v1/invoices/{fresh_id}/finalize"),
            Params::new(),
            IdemKey::fixed(format!("reissue_finalize:{team}:{fresh_id}")),
        )
        .await?;
    let _: Value = tc
        .post(
            &format!("/v1/invoices/{fresh_id}/pay"),
            Params::new().add("paid_out_of_band", "true"),
            IdemKey::fixed(format!("reissue_pay:{team}:{fresh_id}")),
        )
        .await?;
    record(c, team, staff, "details_changed", &reason, &fresh_id).await;
    ok(json!({"credit_note": note.id, "invoice_id": fresh_id}))
}

#[derive(Debug, Clone, Deserialize, Serialize, utoipa::ToSchema)]
pub struct InstallStateRequest {
    pub state: RelayState,
    pub reason: Option<String>,
}

/// Sets an install's relay billing state (grandfathered, free month, stopped).
pub async fn staff_install(
    c: &Ctx,
    install: &str,
    staff: &str,
    req: &InstallStateRequest,
) -> Result<Reply, ApiError> {
    let reason = reason_of(&req.reason)?;
    if !matches!(
        req.state,
        RelayState::Grandfathered | RelayState::FreeMonth | RelayState::Stopped
    ) {
        return Err(ApiError::bad_request(
            "The state is grandfathered, free_month or stopped.",
        ));
    }
    let pk = format!("HYBRID#{}", install.trim_start_matches("HYBRID#"));
    for _ in 0..3 {
        let item = c.table.get(&pk, RELAYBILL_SK).await?;
        let mut row: RelayBillRow = match item.as_ref() {
            Some(i) => serde_json::from_value(Value::Object(i.clone())).map_err(ApiError::store)?,
            None => RelayBillRow {
                install_key: pk.clone(),
                state: req.state,
                free_until: None,
                first_part_at: None,
                cloudfront_fingerprint: None,
                billing_team: None,
                linked_by: None,
                linked_at: None,
                ended_at: None,
                stopped_at: None,
                address_until: None,
                version: 0,
            },
        };
        let old = row.version;
        row.state = req.state;
        row.version = old + 1;
        if req.state == RelayState::Stopped {
            row.stopped_at = Some(c.now_s());
        }
        if req.state == RelayState::FreeMonth {
            let flags = c.flags().await;
            row.free_until = Some(ctx::fmt(
                c.now() + chrono::Duration::days(flags.relay_free_days),
            ));
        }
        let mut out = match serde_json::to_value(&row) {
            Ok(Value::Object(m)) => m,
            _ => return Err(ApiError::store("relay row")),
        };
        if let Some(Value::Object(prev)) = item.clone().map(Value::Object) {
            for (k, v) in prev {
                out.entry(k).or_insert(v);
            }
        }
        out.insert("sk".into(), json!(RELAYBILL_SK));
        if let Some(t) = row.billing_team.as_deref() {
            out.insert(
                "gsi1pk".into(),
                json!(format!(
                    "{}{t}",
                    common::billing::types::RELAY_TEAM_INDEX_PREFIX
                )),
            );
            out.insert("gsi1sk".into(), json!(RELAYBILL_SK));
        }
        let cond = if item.is_some() {
            Cond::Eq(vec![("version".into(), json!(old))])
        } else {
            Cond::Absent
        };
        match c.table.put(out, cond).await {
            Ok(()) => {
                let team = row.billing_team.clone().unwrap_or_else(|| "-".into());
                let _ = c.effects.relay_state(&pk, req.state).await;
                record(c, &team, staff, "relay_install_state", &reason, &pk).await;
                return ok(json!({"install": pk, "state": req.state}));
            }
            Err(store::StoreError::Conflict) => continue,
            Err(e) => return Err(e.into()),
        }
    }
    Err(ApiError::stale())
}

#[derive(Debug, Clone, Deserialize, Serialize, utoipa::ToSchema)]
pub struct TaxExemptRequest {
    pub exempt: bool,
    /// `exempt` or `reverse`.
    pub kind: Option<String>,
    /// The certificate (PDF or image), base64.
    pub certificate_base64: Option<String>,
    pub content_type: Option<String>,
    pub reason: Option<String>,
}

pub async fn staff_tax_exempt(
    c: &Ctx,
    team: &str,
    staff: &str,
    key: &str,
    req: &TaxExemptRequest,
) -> Result<Reply, ApiError> {
    use base64::Engine;
    let reason = reason_of(&req.reason)?;
    let row = c.row(team).await?;
    let cus = row
        .stripe_customer_id
        .clone()
        .ok_or_else(|| ApiError::wrong_state("This team has no customer yet."))?;
    let kind = req.kind.clone().unwrap_or_else(|| "exempt".into());
    if req.exempt && !matches!(kind.as_str(), "exempt" | "reverse") {
        return Err(ApiError::bad_request("kind is exempt or reverse."));
    }
    let mut cert = None;
    if req.exempt {
        let Some(b64) = req.certificate_base64.as_deref() else {
            return Err(ApiError::bad_request("Attach the exemption certificate."));
        };
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(b64)
            .map_err(|_| ApiError::bad_request("The certificate isn't valid base64."))?;
        if bytes.is_empty() || bytes.len() > 10 << 20 {
            return Err(ApiError::bad_request(
                "The certificate is empty or over 10 MB.",
            ));
        }
        let s3_key = format!(
            "billing/{}/tax-exempt/{}",
            team.trim_start_matches("TEAM#"),
            ulid::Ulid::new()
        );
        c.dir
            .put_private(
                &s3_key,
                bytes,
                req.content_type.as_deref().unwrap_or("application/pdf"),
            )
            .await
            .map_err(ApiError::store)?;
        cert = Some(common::billing::types::TaxExemptCert {
            s3_key,
            kind: kind.clone(),
            received_at: c.now_s(),
            staff: staff.to_string(),
        });
    }
    let value = if req.exempt { kind.as_str() } else { "none" };
    let p = Params::new().add("tax_exempt", value);
    c.stripe
        .team(&row)?
        .update_customer(
            &cus,
            p.clone(),
            IdemKey::client("tax_exempt", team, key, &p),
        )
        .await?;
    update_row(c, team, "staff_tax_exempt", move |r| {
        r.tax_exempt_cert = cert.clone()
    })
    .await?;
    record(c, team, staff, "tax_exempt", &reason, value).await;
    ok(json!({"tax_exempt": value}))
}

#[derive(Debug, Clone, Deserialize, Serialize, utoipa::ToSchema)]
pub struct HoldOverrideRequest {
    pub allow: bool,
    pub note: Option<String>,
}

pub async fn staff_hold_override(
    c: &Ctx,
    team: &str,
    staff: &str,
    req: &HoldOverrideRequest,
) -> Result<Reply, ApiError> {
    let reason = reason_of(&req.note)?;
    let allow = req.allow;
    update_row(c, team, "staff_tax_hold", move |r| {
        r.tax_hold_override = allow
    })
    .await?;
    record(
        c,
        team,
        staff,
        "tax_hold_override",
        &reason,
        if allow { "on" } else { "off" },
    )
    .await;
    ok(json!({"tax_hold_override": allow}))
}

/// 12.22: Team again from a payment that came after the plan ended. The
/// refund due for that invoice is deleted first, so the sweep never refunds
/// it; then a new subscription starts today with the payment as credit.
pub async fn staff_restore_from_payment(
    c: &Ctx,
    team: &str,
    staff: &str,
    key: &str,
    req: &InvoiceRef,
) -> Result<Reply, ApiError> {
    let reason = reason_of(&req.reason)?;
    let row = c.row(team).await?;
    if row.internal {
        return Err(ApiError::internal_team());
    }
    if matches!(
        row.state,
        BState::Active | BState::Canceling | BState::PastDue
    ) {
        return Err(ApiError::wrong_state("This team is on Team already."));
    }
    let tc = c.stripe.team(&row)?;
    let cus = row.stripe_customer_id.clone().unwrap_or_default();
    let inv: Value = c
        .stripe
        .get(&format!("/v1/invoices/{}", req.invoice_id), Params::new())
        .await?;
    if cus.is_empty() || inv.get("customer").and_then(Value::as_str) != Some(cus.as_str()) {
        return Err(ApiError::not_found());
    }
    let paid = inv.get("amount_paid").and_then(Value::as_i64).unwrap_or(0)
        - inv
            .get("post_payment_credit_notes_amount")
            .and_then(Value::as_i64)
            .unwrap_or(0);
    if paid <= 0 {
        return Err(ApiError::wrong_state(
            "Nothing of this payment is left to use.",
        ));
    }
    c.table
        .delete(
            common::billing::events::REFUND_DUE_PK,
            &common::billing::events::refund_due_sk(team, &req.invoice_id),
        )
        .await?;
    let p = Params::new()
        .add("amount", (-paid).to_string())
        .add("currency", "usd")
        .add("description", "Payment received after the plan ended");
    let _: Value = tc
        .post(
            &format!("/v1/customers/{cus}/balance_transactions"),
            p,
            IdemKey::fixed(format!("restore_credit:{team}:{}", req.invoice_id)),
        )
        .await?;
    let interval = row.interval.unwrap_or(Interval::Month);
    let p = Params::new()
        .add("customer", cus)
        .add("items[0][price]", c.team_price(interval))
        .add("collection_method", "charge_automatically")
        .add("payment_behavior", "allow_incomplete")
        .add(
            "payment_settings[save_default_payment_method]",
            "on_subscription",
        )
        .add("payment_settings[payment_method_types][0]", "card")
        .add("automatic_tax[enabled]", "true")
        .add("billing_mode[type]", "flexible")
        .add("metadata[team_id]", team);
    let sub: Value = tc
        .post(
            "/v1/subscriptions",
            p.clone(),
            IdemKey::client("restore_from_payment", team, key, &p),
        )
        .await?;
    let sub_id = sub
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let sid = sub_id.clone();
    update_row(c, team, "staff_restore", move |r| {
        r.stripe_subscription_id = Some(sid.clone())
    })
    .await?;
    reconcile(c, team, staff).await?;
    record(c, team, staff, "free_to_team", &reason, &sub_id).await;
    ok(json!({"subscription": sub_id}))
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
    ctx::idempotency_key(headers).unwrap_or_default()
}

/// GET /api/admin/billing/teams
pub async fn list_teams(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<TeamsQuery>,
) -> Response {
    let (_staff, c) = staff_ctx!(state, claims);
    match staff_list(&c, &q).await {
        Ok(rows) => Json(json!({ "teams": rows })).into_response(),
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
    Path(install): Path<String>,
    headers: HeaderMap,
    Json(req): Json<InstallStateRequest>,
) -> Response {
    let (staff, c) = staff_ctx!(state, claims);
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
    Path(raw): Path<String>,
    headers: HeaderMap,
    Json(req): Json<HoldOverrideRequest>,
) -> Response {
    let (staff, c) = staff_ctx!(state, claims);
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
];
