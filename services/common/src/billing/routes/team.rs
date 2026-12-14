//! The team's billing routes (spec 15.1): what each does, without HTTP.
//! The handlers in [`super`] check the caller and wrap these in
//! [`super::ctx::mutate`] (`Idempotency-Key`, `If-Match`).
//!
//! Every route that calls Stripe reconciles right after (10.5), so the
//! answer shows the new state without waiting for the webhook. Fields
//! derived from Stripe are written only by the reconciler; the routes write
//! the lease, the cancel reason, the tax hold override and their own items
//! (`CHECKOUT`, `CANCELKEEP`, `IDEM#`, `SENDCOUNT#`).

use crate::billing::api::{
    CardView, CheckoutPending, ConfigResponse, InvoiceList, InvoiceRow, Line, Manager, MessageKey,
    NextCharge, OpenInvoice, PayIntentResponse, PayResponse, PayStatus, PreviewResponse, PriceView,
    Prices, RelayInstallView, StatusResponse, StripeHealth, SubscribeRequest, SubscribeResponse,
    Summary, TaxIdInput, Then, UsageCounts, UsageLimits, UsageResponse,
};
use crate::billing::effects::{Effect, Template};
use crate::billing::reconcile::Reason;
use crate::billing::store::Cond;
use crate::billing::stripe::{IdemKey, Params, StripeError};
use crate::billing::types::{Address, BillingRow, Interval, Plan, RelayBillRow, State};
use chrono::Duration;
use serde_json::{json, Value};

use super::ctx::{
    fmt, ok, release_lease, take_lease, update_row, Caller, Ctx, Reply, RELAY_KEEP_SK,
};
use super::error::ApiError;

pub const CHECKOUT_SK: &str = "CHECKOUT";
pub const CANCEL_KEEP_SK: &str = "CANCELKEEP";
/// Checkout attempts per team per 10 minutes (12.1 edge case i).
pub const ATTEMPTS_PER_10_MIN: usize = 5;
/// Invoice copies a team may send a day.
pub const SENDS_PER_DAY: u64 = 5;

/// EU member states and the UK: a verified VAT id is required (10.7).
const VAT_COUNTRIES: &[&str] = &[
    "AT", "BE", "BG", "HR", "CY", "CZ", "DK", "EE", "FI", "FR", "DE", "GR", "HU", "IE", "IT", "LV",
    "LT", "LU", "MT", "NL", "PL", "PT", "RO", "SK", "SI", "ES", "SE", "GB",
];

pub fn needs_vat(country: &str) -> bool {
    VAT_COUNTRIES.contains(&country.to_ascii_uppercase().as_str())
}

fn s(v: &Value, ptr: &str) -> Option<String> {
    v.pointer(ptr).and_then(Value::as_str).map(str::to_string)
}

fn n(v: &Value, ptr: &str) -> i64 {
    v.pointer(ptr).and_then(Value::as_i64).unwrap_or(0)
}

pub(crate) async fn reconcile(ctx: &Ctx, team: &str, route: &str) -> Result<(), ApiError> {
    ctx.reconciler()
        .reconcile_and_drain(team, &Reason::new(format!("api:{route}")))
        .await?;
    Ok(())
}

/// Audit entries and emails for a route, through the team's outbox.
pub async fn effects(ctx: &Ctx, team: &str, list: Vec<(Effect, String)>) {
    let rec = ctx.reconciler();
    if crate::billing::events::add_effects(&rec, team, list)
        .await
        .is_ok()
    {
        let _ = rec.drain(team).await;
    }
}

pub(crate) fn audit(action: &str, key: &str) -> (Effect, String) {
    (
        Effect::Audit {
            action: action.into(),
        },
        key.into(),
    )
}

pub(crate) fn manage_only(row: &BillingRow) -> Result<(), ApiError> {
    if row.internal {
        return Err(ApiError::internal_team());
    }
    Ok(())
}

// ── Reads ───────────────────────────────────────────────────────────────────

pub async fn config(ctx: &Ctx) -> Result<ConfigResponse, ApiError> {
    let view = |p: Result<crate::billing::stripe::Price, ApiError>, fallback: Interval| match p {
        Ok(p) => PriceView {
            amount: p.unit_amount.unwrap_or(0),
            interval: p
                .recurring
                .as_ref()
                .and_then(|r| Interval::from_stripe(&r.interval))
                .unwrap_or(fallback),
        },
        Err(_) => PriceView {
            amount: 0,
            interval: fallback,
        },
    };
    let team_month = ctx.price(&ctx.prices.team_month).await?;
    let team_year = ctx.price(&ctx.prices.team_year).await?;
    Ok(ConfigResponse {
        publishable_key: ctx.publishable_key.clone(),
        mode: ctx.mode,
        prices: Prices {
            team_month: view(Ok(team_month), Interval::Month),
            team_year: view(Ok(team_year), Interval::Year),
            relay_month: view(ctx.price(&ctx.prices.relay_month).await, Interval::Month),
            relay_year: view(ctx.price(&ctx.prices.relay_year).await, Interval::Year),
        },
        enforced: ctx.flags().await.enforced,
    })
}

async fn invoice_cache(ctx: &Ctx, team: &str) -> Vec<Value> {
    let mut items: Vec<Value> = ctx
        .table
        .query(team, "INVOICE#")
        .await
        .unwrap_or_default()
        .into_iter()
        .map(Value::Object)
        .collect();
    items.sort_by_key(|b| std::cmp::Reverse(s(b, "/sk")));
    items
}

/// The summary (15.1), with the `billing.manage` fields only for managers.
pub async fn summary(ctx: &Ctx, caller: &Caller) -> Result<Summary, ApiError> {
    let team = caller.team.as_str();
    let row = ctx.row(team).await?;
    let flags = ctx.flags().await;
    let now = ctx.now();
    let members = ctx.dir.members(team).await.unwrap_or_default();
    let managers = members
        .iter()
        .filter(|m| m.manages)
        .map(|m| Manager {
            name: m.name.clone(),
            email: caller.manages.then(|| m.email.clone()),
        })
        .collect();
    let restricted_until = row
        .restricted_at
        .as_deref()
        .and_then(crate::billing::derive::parse_time)
        .map(|t| fmt(t + Duration::days(flags.unpaid_days)));
    let next_charge = match (row.state, row.interval, row.current_period_end.as_ref()) {
        (State::Active, Some(i), Some(at)) => match ctx.price(ctx.team_price(i)).await {
            Ok(p) => Some(NextCharge {
                amount: p.unit_amount.unwrap_or(0),
                at: at.clone(),
            }),
            Err(_) => None,
        },
        _ => None,
    };
    let lease_by = row
        .checkout_lock_until
        .as_deref()
        .and_then(crate::billing::derive::parse_time)
        .filter(|u| *u > now)
        .and(row.checkout_lock.as_deref())
        .filter(|by| *by != caller.sub)
        .and(row.checkout_lock_by.clone());
    let mut out = Summary {
        plan: row.plan,
        state: row.state,
        internal: row.internal,
        interval: row.interval,
        version: row.version,
        current_period_end: row.current_period_end.clone(),
        cancel_at_period_end: row.cancel_at_period_end,
        scheduled_interval: row.scheduled_interval,
        past_due_since: row.past_due_since.clone(),
        restricted_at: row.restricted_at.clone(),
        restricted_until,
        next_charge,
        managers,
        checkout_lock_by: lease_by,
        can_manage: caller.manages && !row.internal,
        default_pm: None,
        billing_email: None,
        billing_name: None,
        address: None,
        tax_ids: None,
        open_invoice: None,
        relay_installs: None,
        checkout_pending: None,
    };
    if !caller.manages {
        return Ok(out);
    }
    out.default_pm = row.default_pm.as_ref().map(|p| CardView {
        brand: p.brand.clone(),
        last4: p.last4.clone(),
        exp_month: p.exp_month,
        exp_year: p.exp_year,
    });
    out.billing_email = row.billing_email.clone();
    out.billing_name = row.billing_name.clone();
    out.address = row.billing_address.clone();
    out.tax_ids = Some(
        row.tax_ids
            .iter()
            .map(|t| crate::billing::api::TaxIdView {
                id: t.id.clone(),
                kind: t.kind.clone(),
                value_masked: t.value_masked.clone(),
                verification: t.verification.clone(),
            })
            .collect(),
    );
    if let Some(id) = row.open_invoice_id.as_ref() {
        let cached = invoice_cache(ctx, team)
            .await
            .into_iter()
            .find(|i| s(i, "/id").as_deref() == Some(id.as_str()));
        out.open_invoice = Some(OpenInvoice {
            id: id.clone(),
            number: cached.as_ref().and_then(|c| s(c, "/number")),
            amount_due: cached.as_ref().map(|c| n(c, "/amount_due")).unwrap_or(0),
            attempt_count: row.open_invoice_attempts,
            next_attempt_at: cached.as_ref().and_then(|c| s(c, "/next_attempt_at")),
            last_error: row.last_payment_error.as_ref().map(|e| MessageKey {
                message_key: e.message_key.clone(),
            }),
        });
    }
    let relay_key = format!("{}{team}", crate::billing::types::RELAY_TEAM_INDEX_PREFIX);
    let installs = ctx.table.query_gsi1(&relay_key).await.unwrap_or_default();
    out.relay_installs = Some(
        installs
            .into_iter()
            .filter_map(|i| serde_json::from_value::<RelayBillRow>(Value::Object(i)).ok())
            .map(|r| RelayInstallView {
                install_id: r.install_key.trim_start_matches("HYBRID#").to_string(),
                address: String::new(),
                state: r.state,
                since: r.linked_at.clone().unwrap_or_default(),
            })
            .collect(),
    );
    if row.state == State::CheckoutPending {
        let item = ctx.table.get(team, CHECKOUT_SK).await.ok().flatten();
        out.checkout_pending = item
            .and_then(|i| {
                i.get("invoice_id")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .map(|invoice_id| CheckoutPending { invoice_id });
    }
    Ok(out)
}

pub async fn summary_value(ctx: &Ctx, caller: &Caller) -> Result<Value, ApiError> {
    Ok(serde_json::to_value(summary(ctx, caller).await?).unwrap_or(Value::Null))
}

/// This month's (or `month`'s) plan usage, from the gate fields (7.3).
pub async fn usage(
    ctx: &Ctx,
    caller: &Caller,
    month: Option<&str>,
) -> Result<UsageResponse, ApiError> {
    let team = caller.team.as_str();
    let now = ctx.now();
    let this_month = crate::billing::usage::month_of(now);
    let month = match month {
        Some(m) if m.len() == 7 && m.as_bytes()[4] == b'-' => m.to_string(),
        Some(_) => return Err(ApiError::bad_request("month is YYYY-MM")),
        None => this_month.clone(),
    };
    let mut item = ctx.usage.month_item(team, &month).await.unwrap_or_default();
    let ent = crate::billing::entitlements::entitlements_with(
        &crate::billing::entitlements::Sources {
            table: ctx.table.as_ref(),
            usage: ctx.usage.as_ref(),
            self_hosted: false,
        },
        team,
        now,
    )
    .await;
    // A Free team's meter reads what its gate holds it to (7.3): the
    // larger of its own and its linked GitHub accounts' counts.
    if ent.plan == crate::billing::Plan::Free && !ent.internal {
        let accounts = crate::billing::gate::bounded(
            "account usage",
            Err("timed out".to_string()),
            crate::billing::usage::accounts_item(ctx.table.as_ref(), team, &month),
        )
        .await;
        if let Ok(a) = accounts {
            item = crate::billing::usage::max_item(item, &a);
        }
    }
    let get = |k: &str| item.get(k).copied().unwrap_or(0);
    let resets_at = if month == this_month {
        fmt(crate::billing::usage::resets_at(now))
    } else {
        chrono::NaiveDate::parse_from_str(&format!("{month}-01"), "%Y-%m-%d")
            .ok()
            .and_then(|d| d.and_hms_opt(0, 0, 0))
            .map(|d| fmt(crate::billing::usage::resets_at(d.and_utc())))
            .unwrap_or_default()
    };
    Ok(UsageResponse {
        month,
        resets_at,
        plan: ent.plan,
        limits: UsageLimits {
            runs: ent.limits.runs,
            reviews: ent.limits.reviews,
            repos: ent.limits.repos,
            build_minutes: ent.limits.build_minutes.filter(|_| caller.manages),
        },
        used: UsageCounts {
            runs: get(crate::billing::usage::RUNS_FIELD),
            reviews: get(crate::billing::usage::REVIEWS_FIELD),
            repos: ctx.dir.active_repos(team).await,
            build_minutes: caller
                .manages
                .then(|| get(crate::billing::usage::BUILD_SECONDS_FIELD).div_ceil(60)),
        },
        runs_by_kind: Default::default(),
        waiting: Default::default(),
    })
}

pub fn status() -> StatusResponse {
    StatusResponse {
        stripe: if super::ctx::stripe_degraded() {
            StripeHealth::Degraded
        } else {
            StripeHealth::Ok
        },
    }
}

// ── Preview ─────────────────────────────────────────────────────────────────

pub(crate) fn address_params(mut p: Params, prefix: &str, a: &Address) -> Params {
    for (k, v) in [
        ("line1", &a.line1),
        ("line2", &a.line2),
        ("city", &a.city),
        ("state", &a.state),
        ("postal_code", &a.postal_code),
        ("country", &a.country),
    ] {
        if let Some(v) = v.as_ref().filter(|v| !v.trim().is_empty()) {
            p = p.add(format!("{prefix}[{k}]"), v.trim());
        }
    }
    p
}

/// Every field required, for every country (10.7); a state where there are
/// states.
pub fn check_address(a: &Address) -> Result<String, ApiError> {
    let has = |v: &Option<String>| v.as_ref().is_some_and(|s| !s.trim().is_empty());
    let country = a
        .country
        .as_deref()
        .map(|c| c.trim().to_ascii_uppercase())
        .unwrap_or_default();
    let needs_state = matches!(country.as_str(), "US" | "CA" | "AU");
    if country.len() != 2
        || !has(&a.line1)
        || !has(&a.city)
        || !has(&a.postal_code)
        || (needs_state && !has(&a.state))
    {
        return Err(ApiError::new(
            422,
            "address_incomplete",
            "Enter the full billing address: street, city, postal code and country.",
        ));
    }
    Ok(country)
}

pub(crate) fn preview_from(v: &Value, then: Then) -> PreviewResponse {
    let total = n(v, "/total");
    let subtotal = n(v, "/subtotal");
    let tax = match v.get("total_excluding_tax").and_then(Value::as_i64) {
        Some(ex) => total - ex,
        None => v
            .get("total_taxes")
            .and_then(Value::as_array)
            .map(|a| a.iter().map(|t| n(t, "/amount")).sum())
            .unwrap_or(0),
    };
    let reverse = v
        .get("total_taxes")
        .and_then(Value::as_array)
        .is_some_and(|a| {
            a.iter()
                .any(|t| s(t, "/taxability_reason").as_deref() == Some("reverse_charge"))
        });
    let tax_note = if reverse {
        Some("reverse_charge".to_string())
    } else if tax > 0 {
        Some("sales_tax".to_string())
    } else {
        None
    };
    let lines = v
        .pointer("/lines/data")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .map(|l| Line {
                    description: s(l, "/description").unwrap_or_default(),
                    amount: n(l, "/amount"),
                })
                .collect()
        })
        .unwrap_or_default();
    PreviewResponse {
        subtotal,
        tax,
        total,
        tax_note,
        lines,
        today: v.get("amount_due").and_then(Value::as_i64).unwrap_or(total),
        then,
    }
}

async fn then_for(ctx: &Ctx, interval: Interval) -> Result<Then, ApiError> {
    let p = ctx.price(ctx.team_price(interval)).await?;
    Ok(Then {
        amount: p.unit_amount.unwrap_or(0),
        every: interval,
    })
}

/// `POST /preview`: the first invoice for this interval and address, tax
/// included, without creating a customer (`customer_details`).
pub async fn preview(
    ctx: &Ctx,
    caller: &Caller,
    req: &crate::billing::api::PreviewRequest,
) -> Result<PreviewResponse, ApiError> {
    let row = ctx.row(&caller.team).await?;
    manage_only(&row)?;
    let mut p = Params::new()
        .add(
            "subscription_details[items][0][price]",
            ctx.team_price(req.interval),
        )
        .add("automatic_tax[enabled]", "true");
    if let Some(a) = req.address.as_ref() {
        p = address_params(p, "customer_details[address]", a);
    }
    if let Some(t) = req.tax_id.as_ref() {
        p = p
            .add("customer_details[tax_ids][0][type]", t.kind.clone())
            .add("customer_details[tax_ids][0][value]", t.value.clone());
    }
    // The team's own customer when it has one: its balance, tax ids and
    // exemption shape the total, as they will on the real invoice.
    if let Some(cus) = row.stripe_customer_id.as_deref() {
        p = p.add("customer", cus);
    }
    let v = create_preview(ctx, &row, p).await?;
    Ok(preview_from(&v, then_for(ctx, req.interval).await?))
}

/// `invoices.create_preview`, with no idempotency key: a preview is a read,
/// and a key would replay an old answer for a day.
pub(crate) async fn create_preview(
    ctx: &Ctx,
    row: &BillingRow,
    p: Params,
) -> Result<Value, ApiError> {
    ctx.stripe.team(row)?;
    Ok(ctx
        .stripe
        .call(crate::billing::stripe::Request {
            method: crate::billing::stripe::Method::Post,
            path: "/v1/invoices/create_preview".into(),
            params: p,
            idempotency_key: None,
        })
        .await?)
}

// ── Customer ────────────────────────────────────────────────────────────────

/// The team's Stripe customer. The billing row is written first (so an event
/// naming the team finds it, 1a's webhook answers 500 otherwise); the
/// customer is created with fixed params under `cus:<team>`, and its id goes
/// on the row (the `gsi1` customer index) before any other call that can
/// make an event (tax ids, cards, subscriptions).
pub async fn ensure_customer(
    ctx: &Ctx,
    team: &str,
    clock: Option<&str>,
) -> Result<BillingRow, ApiError> {
    let row = ctx.row(team).await?;
    manage_only(&row)?;
    if row.stripe_customer_id.is_some() {
        return Ok(row);
    }
    let row = if row.version == 0 {
        update_row(ctx, team, "customer", |_| {}).await?
    } else {
        row
    };
    let c = ctx.stripe.team(&row)?;
    let p = Params::new()
        .add("metadata[team_id]", team)
        .add("metadata[stripe_mode]", ctx.mode.as_str())
        .add("preferred_locales[0]", "en");
    let customer = c
        .create_customer(
            crate::billing::config::with_test_clock(p, clock),
            IdemKey::fixed(format!("cus:{team}")),
        )
        .await?;
    let id = customer.id.clone();
    let mode = ctx.mode;
    update_row(ctx, team, "customer", move |r| {
        if r.stripe_customer_id.is_none() {
            r.stripe_customer_id = Some(id.clone());
            r.stripe_mode = Some(mode);
        }
    })
    .await
}

pub(crate) async fn set_details(
    ctx: &Ctx,
    row: &BillingRow,
    client_key: &str,
    name: Option<&str>,
    email: Option<&str>,
    address: Option<&Address>,
) -> Result<(), ApiError> {
    let Some(cus) = row.stripe_customer_id.as_deref() else {
        return Ok(());
    };
    let mut p = Params::new();
    if let Some(n) = name {
        p = p.add("name", n.trim());
    }
    if let Some(e) = email {
        p = p.add("email", e.trim());
    }
    if let Some(a) = address {
        p = address_params(p, "address", a);
    }
    if p.0.is_empty() {
        return Ok(());
    }
    let key = IdemKey::client("details", &row.team_id, client_key, &p);
    ctx.stripe.team(row)?.update_customer(cus, p, key).await?;
    Ok(())
}

fn same_tax_value(a: &str, b: &str) -> bool {
    let clean = |s: &str| {
        s.chars()
            .filter(|c| c.is_ascii_alphanumeric())
            .collect::<String>()
            .to_ascii_uppercase()
    };
    clean(a) == clean(b)
}

/// Adds a tax id unless the customer has it; 422 `tax_id_invalid` when
/// Stripe refuses its shape.
pub(crate) async fn add_tax_id(
    ctx: &Ctx,
    row: &BillingRow,
    client_key: &str,
    t: &TaxIdInput,
) -> Result<(), ApiError> {
    let Some(cus) = row.stripe_customer_id.as_deref() else {
        return Ok(());
    };
    let c = ctx.stripe.team(row)?;
    let customer = c.retrieve_customer(cus).await?;
    let have = customer
        .tax_ids
        .as_ref()
        .is_some_and(|l| l.data.iter().any(|x| same_tax_value(&x.value, &t.value)));
    if have {
        return Ok(());
    }
    let p = Params::new()
        .add("type", t.kind.clone())
        .add("value", t.value.trim());
    let key = IdemKey::client("tax_id", &row.team_id, client_key, &p);
    match c.create_tax_id(cus, p, key).await {
        Ok(_) => Ok(()),
        Err(StripeError::Api { status: 400, .. }) => Err(ApiError::new(
            422,
            "tax_id_invalid",
            "That tax ID doesn't look right for this country. Check it and try again.",
        )),
        Err(e) => Err(e.into()),
    }
}

/// EU and UK: a verified VAT id, or checkout stops here (10.7).
pub(crate) async fn vat_gate(ctx: &Ctx, row: &BillingRow) -> Result<(), ApiError> {
    let Some(cus) = row.stripe_customer_id.as_deref() else {
        return Err(vat_required());
    };
    let customer = ctx.stripe.team(row)?.retrieve_customer(cus).await?;
    let statuses: Vec<String> = customer
        .tax_ids
        .as_ref()
        .map(|l| {
            l.data
                .iter()
                .filter(|t| matches!(t.kind.as_str(), "eu_vat" | "gb_vat"))
                .map(|t| {
                    t.verification
                        .as_ref()
                        .map(|v| v.status.clone())
                        .unwrap_or_default()
                })
                .collect()
        })
        .unwrap_or_default();
    if statuses.iter().any(|s| s == "verified") {
        Ok(())
    } else if statuses.iter().any(|s| s == "pending") {
        Err(ApiError::new(
            422,
            "vat_pending",
            "Checking your VAT number with the tax authority. This usually takes a few seconds.",
        ))
    } else if statuses.is_empty() {
        Err(vat_required())
    } else {
        Err(ApiError::new(
            422,
            "vat_unverified",
            "We couldn't verify this VAT number. Check the number, or contact support.",
        ))
    }
}

pub(crate) fn vat_required() -> ApiError {
    ApiError::new(
        422,
        "vat_required",
        "CoderHelm can only sell to VAT-registered businesses in the EU and UK. Add your VAT number.",
    )
}

// ── Subscribe (12.1, 12.1b) ─────────────────────────────────────────────────

fn checkout_fingerprint(req: &SubscribeRequest) -> String {
    use sha2::{Digest, Sha256};
    let v = json!({"interval": req.interval, "address": req.address, "pm": req.payment_method});
    hex::encode(&Sha256::digest(v.to_string().as_bytes())[..12])
}

fn client_secret(sub: &Value) -> Option<String> {
    s(sub, "/latest_invoice/confirmation_secret/client_secret")
}

fn answer_for(sub: &Value, saved_card: bool) -> SubscribeResponse {
    let status = s(sub, "/status").unwrap_or_default();
    if status == "active" || status == "trialing" {
        return SubscribeResponse::Active;
    }
    if s(sub, "/latest_invoice/status").as_deref() == Some("paid")
        && sub.get("pending_update").is_none_or(Value::is_null)
    {
        return SubscribeResponse::Active;
    }
    let secret = client_secret(sub).unwrap_or_default();
    if saved_card {
        SubscribeResponse::RequiresAction {
            client_secret: secret,
        }
    } else {
        SubscribeResponse::RequiresConfirmation {
            client_secret: secret,
            kind: "payment".into(),
        }
    }
}

/// Counts this attempt; 429 past five in ten minutes (card testing).
pub(crate) async fn note_attempt(ctx: &Ctx, team: &str) -> Result<Vec<String>, ApiError> {
    let now = ctx.now();
    let item = ctx.table.get(team, CHECKOUT_SK).await?;
    let mut attempts: Vec<String> = item
        .as_ref()
        .and_then(|i| i.get("attempts"))
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .filter(|t| {
                    crate::billing::derive::parse_time(t)
                        .is_some_and(|t| now - t < Duration::minutes(10))
                })
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    if attempts.len() >= ATTEMPTS_PER_10_MIN {
        return Err(ApiError::new(
            429,
            "too_many_attempts",
            "Too many tries. Wait 10 minutes or use another card.",
        ));
    }
    attempts.push(fmt(now));
    Ok(attempts)
}

async fn write_checkout(ctx: &Ctx, team: &str, fields: Value) {
    let mut item = ctx
        .table
        .get(team, CHECKOUT_SK)
        .await
        .ok()
        .flatten()
        .unwrap_or_default();
    item.insert("pk".into(), json!(team));
    item.insert("sk".into(), json!(CHECKOUT_SK));
    if let Value::Object(f) = fields {
        for (k, v) in f {
            item.insert(k, v);
        }
    }
    let _ = ctx.table.put(item, Cond::Any).await;
}

/// `POST /subscribe`. `client_key` is the request's `Idempotency-Key`.
pub async fn subscribe(
    ctx: &Ctx,
    caller: &Caller,
    client_key: &str,
    req: SubscribeRequest,
    clock: Option<&str>,
) -> Result<Reply, ApiError> {
    let team = caller.team.as_str();
    let row = ctx.row(team).await?;
    manage_only(&row)?;
    if row.dispute_block {
        return Err(ApiError::dispute_block());
    }
    match row.state {
        State::Free | State::CheckoutPending => {}
        State::Restricted => {
            return Err(ApiError::wrong_state(
                "Pay the open invoice to restore Team.",
            ))
        }
        _ => return Err(ApiError::wrong_state("This team is already on Team.")),
    }
    let country = check_address(&req.address)?;
    let flags = ctx.flags().await;
    if flags
        .tax_hold_countries
        .iter()
        .any(|c| c.eq_ignore_ascii_case(&country))
        && !row.tax_hold_override
    {
        return Err(ApiError::new(
            422,
            "country_held",
            format!(
                "We can't take payments from {country} online yet. Contact support and we'll set it up with you."
            ),
        ));
    }
    if needs_vat(&country) && req.tax_id.is_none() && row.tax_ids.is_empty() {
        return Err(vat_required());
    }
    let attempts = note_attempt(ctx, team).await?;
    take_lease(ctx, team, caller, client_key).await?;
    let attempt = Attempt {
        client_key,
        country: &country,
        attempts,
        clock,
    };
    let mut stripe_has_it = false;
    let out = subscribe_leased(ctx, caller, &req, attempt, &mut stripe_has_it).await;
    // Once Stripe holds a live attempt, the lease stays until the attempt
    // ends (T2, T3, an abandon or 30 minutes): never a second subscription.
    if out.is_err() && !stripe_has_it {
        release_lease(ctx, team, Some(client_key)).await;
    }
    out
}

/// What one subscribe attempt carries.
struct Attempt<'a> {
    client_key: &'a str,
    country: &'a str,
    attempts: Vec<String>,
    clock: Option<&'a str>,
}

fn total_changed(due: i64) -> ApiError {
    ApiError::new(
        409,
        "total_changed",
        format!(
            "The total changed to ${}.{:02} because of your address. Check it and pay again.",
            due / 100,
            due % 100
        ),
    )
    .with(json!({ "total": due }))
}

async fn subscribe_leased(
    ctx: &Ctx,
    caller: &Caller,
    req: &SubscribeRequest,
    attempt: Attempt<'_>,
    stripe_has_it: &mut bool,
) -> Result<Reply, ApiError> {
    let team = caller.team.as_str();
    let client_key = attempt.client_key;
    let attempts = attempt.attempts;
    let row = ensure_customer(ctx, team, attempt.clock).await?;
    set_details(
        ctx,
        &row,
        client_key,
        Some(&req.billing_name),
        Some(&req.billing_email),
        Some(&req.address),
    )
    .await?;
    if let Some(t) = req.tax_id.as_ref() {
        add_tax_id(ctx, &row, client_key, t).await?;
    }
    if needs_vat(attempt.country) {
        if let Err(e) = vat_gate(ctx, &row).await {
            reconcile(ctx, team, "subscribe").await?;
            return Err(e);
        }
    }
    let c = ctx.stripe.team(&row)?;
    let cus = row.stripe_customer_id.clone().unwrap_or_default();
    let fingerprint = checkout_fingerprint(req);
    if let Some(pm) = req.payment_method.as_deref() {
        let cards = c.list_payment_methods(&cus).await?;
        if !cards.iter().any(|p| p.id == pm) {
            return Err(ApiError::bad_request(
                "That card isn't saved for this team.",
            ));
        }
    }

    // 12.1b: a Free team already paying for the relay upgrades its own
    // subscription (a pending update until paid).
    let relay_only = row.state == State::Free
        && row.team_item_id.is_none()
        && row.relay_item_id.is_some()
        && row
            .subscription_status
            .as_deref()
            .is_some_and(|s| matches!(s, "active" | "past_due"));
    if relay_only {
        let sub_id = row.stripe_subscription_id.clone().unwrap_or_default();
        let p = Params::new()
            .add("items[0][price]", ctx.team_price(req.interval))
            .add(
                "items[1][id]",
                row.relay_item_id.clone().unwrap_or_default(),
            )
            .add("items[1][deleted]", "true")
            .add("payment_behavior", "pending_if_incomplete")
            .add("proration_behavior", "always_invoice")
            .expand(&["latest_invoice.confirmation_secret"]);
        let key = IdemKey::client("upgrade", team, client_key, &p);
        let sub: Value = c
            .post(&format!("/v1/subscriptions/{sub_id}"), p, key)
            .await?;
        *stripe_has_it = true;
        reconcile(ctx, team, "subscribe").await?;
        effects(ctx, team, vec![audit("subscribe_started", client_key)]).await;
        let answer = if sub.get("pending_update").is_some_and(|v| !v.is_null()) {
            SubscribeResponse::RequiresConfirmation {
                client_secret: client_secret(&sub).unwrap_or_default(),
                kind: "payment".into(),
            }
        } else {
            release_lease(ctx, team, Some(client_key)).await;
            SubscribeResponse::Active
        };
        return ok(serde_json::to_value(answer).unwrap_or_default());
    }

    // The attempt Stripe already holds: reused when nothing changed,
    // canceled when it is still incomplete, and a refusal when it is live
    // (an earlier request went through: never a second subscription).
    let prior = ctx.table.get(team, CHECKOUT_SK).await?;
    let prior_sub = prior
        .as_ref()
        .and_then(|i| i.get("subscription_id"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let prior_print = prior
        .as_ref()
        .and_then(|i| i.get("fingerprint"))
        .and_then(Value::as_str)
        .map(str::to_string);
    if let Some(sid) = prior_sub.as_deref() {
        let p = Params::new().expand(&["latest_invoice.confirmation_secret"]);
        let old: Value = match ctx
            .stripe
            .get::<Value>(&format!("/v1/subscriptions/{sid}"), p)
            .await
        {
            Ok(v) => v,
            Err(e) if e.is_not_found() => Value::Null,
            Err(e) => return Err(e.into()),
        };
        match s(&old, "/status").as_deref() {
            None | Some("canceled" | "incomplete_expired") => {}
            Some("incomplete") => {
                if prior_print.as_deref() == Some(fingerprint.as_str())
                    && req.payment_method.is_none()
                {
                    *stripe_has_it = true;
                    write_checkout(ctx, team, json!({"attempts": attempts})).await;
                    reconcile(ctx, team, "subscribe").await?;
                    return ok(serde_json::to_value(answer_for(&old, false)).unwrap_or_default());
                }
                c.cancel_subscription(sid).await?;
            }
            Some(_) => {
                *stripe_has_it = true;
                reconcile(ctx, team, "subscribe").await?;
                return Err(ApiError::wrong_state("This team is already on Team."));
            }
        }
    }

    // Always an incomplete subscription first: its total is checked before
    // any card is charged, a saved card included.
    let p = Params::new()
        .add("customer", cus.clone())
        .add("items[0][price]", ctx.team_price(req.interval))
        .add("collection_method", "charge_automatically")
        .add("payment_behavior", "default_incomplete")
        .add(
            "payment_settings[save_default_payment_method]",
            "on_subscription",
        )
        .add("payment_settings[payment_method_types][0]", "card")
        .add("automatic_tax[enabled]", "true")
        .add("billing_mode[type]", "flexible")
        .add("metadata[team_id]", team)
        .expand(&["latest_invoice.confirmation_secret"]);
    // The key covers what the subscription's params don't (address, card,
    // total): an attempt canceled for a new total is never replayed.
    let scope = format!("{client_key}:{fingerprint}:{}", req.expected_total);
    let key = IdemKey::client("subscribe", team, &scope, &p);
    let sub: Value = c.post("/v1/subscriptions", p, key).await?;
    *stripe_has_it = true;
    let sub_id = s(&sub, "/id").unwrap_or_default();
    let invoice_id = s(&sub, "/latest_invoice/id").unwrap_or_default();
    write_checkout(
        ctx,
        team,
        json!({
            "attempts": attempts,
            "subscription_id": sub_id,
            "invoice_id": invoice_id,
            "fingerprint": fingerprint,
            "interval": req.interval,
            "by": caller.sub,
        }),
    )
    .await;
    let due = n(&sub, "/latest_invoice/amount_due");
    if due != req.expected_total && s(&sub, "/status").as_deref() == Some("incomplete") {
        // Nothing charged: the incomplete attempt goes, the person checks
        // the new total (12.1).
        c.cancel_subscription(&sub_id).await?;
        *stripe_has_it = false;
        write_checkout(
            ctx,
            team,
            json!({"subscription_id": Value::Null, "invoice_id": Value::Null}),
        )
        .await;
        reconcile(ctx, team, "subscribe").await?;
        return Err(total_changed(due));
    }
    let mut answer = answer_for(&sub, false);
    if let Some(pm) = req.payment_method.as_deref() {
        // The total is right: charge the saved card now.
        let p = Params::new().add("invoice", invoice_id.clone());
        let key = IdemKey::client("subscribe_pay", team, client_key, &p);
        match c.pay_invoice(&invoice_id, Some(pm), key).await {
            Ok(_) => answer = SubscribeResponse::Active,
            Err(e) if e.code() == Some("invoice_already_paid") => {
                answer = SubscribeResponse::Active
            }
            Err(e) if e.code() == Some("invoice_payment_intent_requires_action") => {
                answer = SubscribeResponse::RequiresAction {
                    client_secret: client_secret(&sub).unwrap_or_default(),
                };
            }
            Err(e) => {
                // Declined: nothing was charged, the attempt stays
                // incomplete and the next one replaces it.
                if matches!(e, StripeError::Api { .. }) {
                    *stripe_has_it = false;
                }
                reconcile(ctx, team, "subscribe").await?;
                return Err(e.into());
            }
        }
    }
    // The row names the subscription before Stripe's events about it are
    // reconciled; the reconciler finds it through the customer meanwhile.
    reconcile(ctx, team, "subscribe").await?;
    effects(ctx, team, vec![audit("subscribe_started", &sub_id)]).await;
    if answer == SubscribeResponse::Active {
        release_lease(ctx, team, Some(client_key)).await;
    }
    ok(serde_json::to_value(answer).unwrap_or_default())
}

/// `POST /subscribe/confirm`: reconcile after the client confirmed.
pub async fn confirm(ctx: &Ctx, caller: &Caller) -> Result<Reply, ApiError> {
    let team = caller.team.as_str();
    let before = ctx.row(team).await?;
    reconcile(ctx, team, "subscribe_confirm").await?;
    let after = ctx.row(team).await?;
    if after.state != State::CheckoutPending {
        release_lease(ctx, team, None).await;
    }
    if before.state != after.state && after.state.plan() == Plan::Team {
        effects(
            ctx,
            team,
            vec![audit(
                "free_to_team",
                after.stripe_subscription_id.as_deref().unwrap_or(""),
            )],
        )
        .await;
    }
    ok(summary_value(ctx, caller).await?)
}

/// `POST /subscribe/abandon` (12.1 edge case c: Start again).
pub async fn abandon(ctx: &Ctx, caller: &Caller) -> Result<Reply, ApiError> {
    let team = caller.team.as_str();
    let row = ctx.row(team).await?;
    if row.state != State::CheckoutPending {
        return Err(ApiError::wrong_state("There's no upgrade waiting."));
    }
    let item = ctx.table.get(team, CHECKOUT_SK).await?;
    let sid = item
        .as_ref()
        .and_then(|i| i.get("subscription_id"))
        .and_then(Value::as_str)
        .map(str::to_string)
        .or_else(|| row.stripe_subscription_id.clone());
    if let Some(sid) = sid {
        let c = ctx.stripe.team(&row)?;
        let sub: Value = ctx
            .stripe
            .get::<Value>(
                &format!("/v1/subscriptions/{sid}"),
                Params::new().expand(&["latest_invoice.payments.data.payment.payment_intent"]),
            )
            .await?;
        let going = sub
            .pointer("/latest_invoice/payments/data")
            .and_then(Value::as_array)
            .is_some_and(|a| {
                a.iter().any(|p| {
                    matches!(
                        s(p, "/payment/payment_intent/status").as_deref(),
                        Some("processing" | "succeeded")
                    )
                })
            });
        if going {
            return Err(ApiError::new(
                409,
                "payment_in_progress",
                "Your payment is going through. Give it a moment.",
            ));
        }
        if s(&sub, "/status").as_deref() == Some("incomplete") {
            c.cancel_subscription(&sid).await?;
        }
    }
    write_checkout(
        ctx,
        team,
        json!({"subscription_id": Value::Null, "invoice_id": Value::Null}),
    )
    .await;
    reconcile(ctx, team, "subscribe_abandon").await?;
    release_lease(ctx, team, None).await;
    ok(summary_value(ctx, caller).await?)
}

// ── Cards (12.2, 12.3) ──────────────────────────────────────────────────────

pub async fn card_setup(ctx: &Ctx, caller: &Caller, client_key: &str) -> Result<Reply, ApiError> {
    let row = ensure_customer(ctx, &caller.team, None).await?;
    let cus = row.stripe_customer_id.clone().unwrap_or_default();
    let p = Params::new()
        .add("customer", cus)
        .add("payment_method_types[0]", "card")
        .add("usage", "off_session");
    let key = IdemKey::client("card_setup", &caller.team, client_key, &p);
    let si = ctx.stripe.team(&row)?.create_setup_intent(p, key).await?;
    let secret = s(&si, "/client_secret").unwrap_or_default();
    ok(json!({ "client_secret": secret }))
}

/// Pays a subscription's open invoices oldest first with `pm` (12.3).
async fn pay_open(
    ctx: &Ctx,
    row: &BillingRow,
    pm: &str,
    client_key: &str,
    out: &mut Value,
) -> Result<bool, ApiError> {
    let Some(sub) = row.stripe_subscription_id.as_deref() else {
        return Ok(true);
    };
    let c = ctx.stripe.team(row)?;
    let mut open = c.list_invoices(sub, "open").await?;
    open.sort_by_key(|i| i.created);
    let mut paid = Vec::new();
    let mut all = true;
    for inv in open {
        let key = IdemKey::client(
            "pay",
            &row.team_id,
            client_key,
            &Params::new().add("invoice", inv.id.clone()),
        );
        match c.pay_invoice(&inv.id, Some(pm), key).await {
            Ok(_) => paid.push(json!(inv.id)),
            Err(e) if e.code() == Some("invoice_already_paid") => paid.push(json!(inv.id)),
            Err(e) if e.code() == Some("invoice_payment_intent_requires_action") => {
                let v: Value = ctx
                    .stripe
                    .get::<Value>(
                        &format!("/v1/invoices/{}", inv.id),
                        Params::new().expand(&["confirmation_secret"]),
                    )
                    .await?;
                out["requires_action"] = json!(s(&v, "/confirmation_secret/client_secret"));
                all = false;
                break;
            }
            Err(StripeError::Api {
                code,
                decline_code,
                status,
                ..
            }) if status == 402 || code.as_deref() == Some("card_declined") => {
                out["payment_error"] = json!({"message_key": crate::billing::decline::message_key(code.as_deref(), decline_code.as_deref())});
                all = false;
                break;
            }
            Err(e) => return Err(e.into()),
        }
    }
    out["paid_invoices"] = Value::Array(paid);
    Ok(all)
}

/// T12: void the drafts made while restricted and start a new period today
/// (paused time is never billed).
async fn reanchor(ctx: &Ctx, row: &BillingRow, client_key: &str) -> Result<(), ApiError> {
    let Some(sub) = row.stripe_subscription_id.as_deref() else {
        return Ok(());
    };
    let c = ctx.stripe.team(row)?;
    let since = row
        .restricted_at
        .as_deref()
        .and_then(crate::billing::derive::parse_time)
        .map(|t| t.timestamp())
        .unwrap_or(0);
    for d in c.list_invoices(sub, "draft").await? {
        if d.created >= since {
            c.void_invoice(
                &d.id,
                IdemKey::fixed(format!("restore_void:{}:{}", row.team_id, d.id)),
            )
            .await?;
        }
    }
    let p = Params::new()
        .add("billing_cycle_anchor", "now")
        .add("proration_behavior", "none");
    let key = IdemKey::client("restore", &row.team_id, client_key, &p);
    c.update_subscription(sub, p, key).await?;
    Ok(())
}

pub async fn card_default(
    ctx: &Ctx,
    caller: &Caller,
    client_key: &str,
    pm: &str,
) -> Result<Reply, ApiError> {
    let team = caller.team.as_str();
    let row = ctx.row(team).await?;
    manage_only(&row)?;
    let Some(cus) = row.stripe_customer_id.clone() else {
        return Err(ApiError::wrong_state(
            "Add a card from the upgrade page first.",
        ));
    };
    let c = ctx.stripe.team(&row)?;
    let cards = c.list_payment_methods(&cus).await?;
    if !cards.iter().any(|p| p.id == pm) {
        return Err(ApiError::bad_request(
            "That card isn't saved for this team.",
        ));
    }
    let p = Params::new().add("invoice_settings[default_payment_method]", pm);
    c.update_customer(
        &cus,
        p.clone(),
        IdemKey::client("card_default", team, client_key, &p),
    )
    .await?;
    let live = row
        .subscription_status
        .as_deref()
        .is_some_and(|s| !matches!(s, "canceled" | "incomplete_expired"));
    if let (Some(sub), true) = (row.stripe_subscription_id.as_deref(), live) {
        let p = Params::new().add("default_payment_method", pm);
        let key = IdemKey::client("card_default_sub", team, client_key, &p);
        c.update_subscription(sub, p, key).await?;
    }
    // One saved card per team: the one it replaced goes.
    for other in cards.iter().filter(|p| p.id != pm) {
        let _ = c
            .detach_payment_method(
                &other.id,
                IdemKey::fixed(format!("detach:{team}:{}", other.id)),
            )
            .await;
    }
    let mut extra = json!({});
    if matches!(row.state, State::PastDue | State::Restricted) {
        let all_paid = pay_open(ctx, &row, pm, client_key, &mut extra).await?;
        if all_paid && row.state == State::Restricted {
            reanchor(ctx, &row, client_key).await?;
        }
    }
    reconcile(ctx, team, "card_default").await?;
    let mut list = vec![
        audit("card_default_changed", pm),
        (
            Effect::Send {
                template: Template::CardChanged,
            },
            pm.to_string(),
        ),
    ];
    if !extra["paid_invoices"].as_array().is_none_or(Vec::is_empty) {
        list.push(audit("invoice_paid_manually", client_key));
    }
    effects(ctx, team, list).await;
    let mut body = summary_value(ctx, caller).await?;
    if let (Value::Object(b), Value::Object(e)) = (&mut body, extra) {
        b.extend(e);
    }
    ok(body)
}

pub async fn card_remove(ctx: &Ctx, caller: &Caller) -> Result<Reply, ApiError> {
    let team = caller.team.as_str();
    let row = ctx.row(team).await?;
    manage_only(&row)?;
    let removable =
        matches!(row.state, State::Canceling | State::Free) && row.open_invoice_id.is_none();
    if !removable {
        return Err(ApiError::new(
            409,
            "card_needed",
            "Add another card before removing this one.",
        ));
    }
    let Some(pm) = row.default_pm.as_ref().map(|p| p.id.clone()) else {
        return Err(ApiError::wrong_state("There's no saved card."));
    };
    ctx.stripe
        .team(&row)?
        .detach_payment_method(&pm, IdemKey::fixed(format!("detach:{team}:{pm}")))
        .await?;
    reconcile(ctx, team, "card_remove").await?;
    effects(ctx, team, vec![audit("card_removed", &pm)]).await;
    ok(summary_value(ctx, caller).await?)
}

// ── Invoices ────────────────────────────────────────────────────────────────

/// The team's own invoice (404 for another customer's).
pub async fn own_invoice(
    ctx: &Ctx,
    row: &BillingRow,
    id: &str,
    expand: &[&str],
) -> Result<Value, ApiError> {
    ctx.stripe.team(row)?;
    let v: Value = match ctx
        .stripe
        .get::<Value>(&format!("/v1/invoices/{id}"), Params::new().expand(expand))
        .await
    {
        Ok(v) => v,
        Err(e) if e.is_not_found() => return Err(ApiError::not_found()),
        Err(e) => return Err(e.into()),
    };
    if row.stripe_customer_id.is_none() || s(&v, "/customer") != row.stripe_customer_id {
        return Err(ApiError::not_found());
    }
    Ok(v)
}

/// `POST /invoices/{id}/pay`; on a restricted team, restore (T12).
pub async fn pay_invoice(
    ctx: &Ctx,
    caller: &Caller,
    client_key: &str,
    id: &str,
    pm: Option<&str>,
) -> Result<Reply, ApiError> {
    let team = caller.team.as_str();
    let row = ctx.row(team).await?;
    manage_only(&row)?;
    let inv = own_invoice(ctx, &row, id, &[]).await?;
    if s(&inv, "/status").as_deref() != Some("open") {
        // A paused team whose payment went through but whose new period
        // didn't start (a failure in between): start it now, once nothing
        // is left open, so paused time is never billed.
        if row.state == State::Restricted && s(&inv, "/status").as_deref() == Some("paid") {
            let open = match row.stripe_subscription_id.as_deref() {
                Some(sub) => ctx.stripe.team(&row)?.list_invoices(sub, "open").await?,
                None => Vec::new(),
            };
            if open.is_empty() {
                take_lease(ctx, team, caller, client_key).await?;
                let out = reanchor(ctx, &row, client_key).await;
                release_lease(ctx, team, Some(client_key)).await;
                out?;
                reconcile(ctx, team, "invoice_pay").await?;
                let answer = PayResponse {
                    status: PayStatus::Paid,
                    client_secret: None,
                    message_key: None,
                };
                return ok(serde_json::to_value(answer).unwrap_or_default());
            }
        }
        return Err(ApiError::wrong_state(
            "This invoice isn't waiting for payment.",
        ));
    }
    take_lease(ctx, team, caller, client_key).await?;
    let out = pay_leased(ctx, &row, client_key, id, pm).await;
    release_lease(ctx, team, Some(client_key)).await;
    let answer = out?;
    reconcile(ctx, team, "invoice_pay").await?;
    if answer.status == PayStatus::Paid {
        effects(ctx, team, vec![audit("invoice_paid_manually", id)]).await;
    }
    ok(serde_json::to_value(answer).unwrap_or_default())
}

async fn pay_leased(
    ctx: &Ctx,
    row: &BillingRow,
    client_key: &str,
    id: &str,
    pm: Option<&str>,
) -> Result<PayResponse, ApiError> {
    let c = ctx.stripe.team(row)?;
    let mut p = Params::new().add("invoice", id);
    if let Some(pm) = pm {
        p = p.add("payment_method", pm);
    }
    let key = IdemKey::client("pay", &row.team_id, client_key, &p);
    let answer = match c.pay_invoice(id, pm, key).await {
        Ok(_) => PayResponse {
            status: PayStatus::Paid,
            client_secret: None,
            message_key: None,
        },
        Err(e) if e.code() == Some("invoice_already_paid") => PayResponse {
            status: PayStatus::Paid,
            client_secret: None,
            message_key: None,
        },
        Err(e) if e.code() == Some("invoice_payment_intent_requires_action") => {
            let v = own_invoice(ctx, row, id, &["confirmation_secret"]).await?;
            PayResponse {
                status: PayStatus::RequiresAction,
                client_secret: s(&v, "/confirmation_secret/client_secret"),
                message_key: Some("authentication_required".into()),
            }
        }
        Err(StripeError::Api {
            status,
            code,
            decline_code,
            ..
        }) if status == 402 || code.as_deref() == Some("card_declined") => PayResponse {
            status: PayStatus::Failed,
            client_secret: None,
            message_key: Some(
                crate::billing::decline::message_key(code.as_deref(), decline_code.as_deref())
                    .to_string(),
            ),
        },
        Err(e) => return Err(e.into()),
    };
    if answer.status == PayStatus::Paid && row.state == State::Restricted {
        reanchor(ctx, row, client_key).await?;
    }
    Ok(answer)
}

pub async fn pay_intent(
    ctx: &Ctx,
    caller: &Caller,
    id: &str,
) -> Result<PayIntentResponse, ApiError> {
    let row = ctx.row(&caller.team).await?;
    manage_only(&row)?;
    let v = own_invoice(ctx, &row, id, &["confirmation_secret"]).await?;
    if s(&v, "/status").as_deref() != Some("open") {
        return Err(ApiError::wrong_state(
            "This invoice isn't waiting for payment.",
        ));
    }
    Ok(PayIntentResponse {
        client_secret: s(&v, "/confirmation_secret/client_secret").unwrap_or_default(),
        amount_due: n(&v, "/amount_due"),
    })
}

/// `POST /restore/preview`: the open invoice plus the new period from today.
pub async fn restore_preview(ctx: &Ctx, caller: &Caller) -> Result<Value, ApiError> {
    let row = ctx.row(&caller.team).await?;
    manage_only(&row)?;
    if row.state != State::Restricted {
        return Err(ApiError::wrong_state("Team isn't paused."));
    }
    let (Some(open), Some(sub), Some(cus)) = (
        row.open_invoice_id.as_deref(),
        row.stripe_subscription_id.as_deref(),
        row.stripe_customer_id.as_deref(),
    ) else {
        return Err(ApiError::wrong_state("There's no unpaid invoice."));
    };
    let inv = own_invoice(ctx, &row, open, &[]).await?;
    let p = Params::new()
        .add("customer", cus)
        .add("subscription", sub)
        .add("subscription_details[billing_cycle_anchor]", "now")
        .add("subscription_details[proration_behavior]", "none");
    let next = create_preview(ctx, &row, p).await?;
    let a = n(&inv, "/amount_due");
    let b = n(&next, "/amount_due");
    Ok(json!({
        "total": a + b,
        "lines": [
            {"description": "Unpaid invoice", "amount": a},
            {"description": "New period from today", "amount": b},
        ],
    }))
}

fn chip(v: &Value) -> String {
    let refunded = n(v, "/post_payment_credit_notes_amount");
    let paid = n(v, "/amount_paid");
    match s(v, "/status").as_deref() {
        Some("paid") if refunded > 0 && refunded >= paid => "refunded".into(),
        Some("paid") if refunded > 0 => "partly_refunded".into(),
        Some(st) => st.to_string(),
        None => "draft".into(),
    }
}

fn invoice_row(v: &Value) -> InvoiceRow {
    let ts = |p: &str| {
        v.pointer(p)
            .and_then(Value::as_i64)
            .map(crate::billing::derive::rfc3339)
    };
    let total = n(v, "/total");
    InvoiceRow {
        id: s(v, "/id").unwrap_or_default(),
        number: s(v, "/number"),
        created: ts("/created").unwrap_or_default(),
        period_start: ts("/period_start"),
        period_end: ts("/period_end"),
        status_chip: chip(v),
        amount_due: n(v, "/amount_due"),
        amount_paid: n(v, "/amount_paid"),
        total,
        tax: v
            .get("total_excluding_tax")
            .and_then(Value::as_i64)
            .map(|ex| total - ex)
            .unwrap_or(0),
        refunded: n(v, "/post_payment_credit_notes_amount"),
        pdf_url: s(v, "/invoice_pdf"),
    }
}

/// The list (16.6): the cache when fresh (10 minutes), else Stripe, which
/// refreshes the cache.
pub async fn invoices(
    ctx: &Ctx,
    caller: &Caller,
    cursor: Option<&str>,
) -> Result<InvoiceList, ApiError> {
    let team = caller.team.as_str();
    let row = ctx.row(team).await?;
    let Some(cus) = row.stripe_customer_id.clone() else {
        return Ok(InvoiceList {
            invoices: Vec::new(),
            next_cursor: None,
        });
    };
    if row.internal {
        return Ok(InvoiceList {
            invoices: Vec::new(),
            next_cursor: None,
        });
    }
    let now = ctx.now();
    let cached = invoice_cache(ctx, team).await;
    let fresh = !cached.is_empty()
        && cached.iter().all(|i| {
            s(i, "/cached_at")
                .as_deref()
                .and_then(crate::billing::derive::parse_time)
                .is_some_and(|t| now - t < Duration::minutes(10))
        });
    if cursor.is_none() && fresh && cached.iter().all(|i| i.get("raw").is_some()) {
        return Ok(InvoiceList {
            invoices: cached
                .iter()
                .filter_map(|i| i.get("raw"))
                .map(invoice_row)
                .take(24)
                .collect(),
            next_cursor: None,
        });
    }
    let mut p = Params::new().add("customer", cus).add("limit", "24");
    if let Some(c) = cursor {
        p = p.add("starting_after", c);
    }
    ctx.stripe.team(&row)?;
    let list: Value = ctx.stripe.get::<Value>("/v1/invoices", p).await?;
    let data = list
        .get("data")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    for v in &data {
        let created = v.get("created").and_then(Value::as_i64).unwrap_or(0);
        let item = json!({
            "pk": team,
            "sk": format!("INVOICE#{}#{}", crate::billing::derive::rfc3339(created), s(v, "/id").unwrap_or_default()),
            "id": s(v, "/id"),
            "number": s(v, "/number"),
            "status": s(v, "/status"),
            "amount_due": n(v, "/amount_due"),
            "amount_paid": n(v, "/amount_paid"),
            "total": n(v, "/total"),
            "currency": s(v, "/currency"),
            "next_attempt_at": v.get("next_payment_attempt").and_then(Value::as_i64).map(crate::billing::derive::rfc3339),
            "hosted_pdf_url": s(v, "/invoice_pdf"),
            "refunded_amount": n(v, "/post_payment_credit_notes_amount"),
            "raw": invoice_raw(v),
            "cached_at": fmt(now),
        });
        if let Value::Object(item) = item {
            let _ = ctx.table.put(item, Cond::Any).await;
        }
    }
    let more = list
        .get("has_more")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    Ok(InvoiceList {
        next_cursor: if more {
            data.last().and_then(|v| s(v, "/id"))
        } else {
            None
        },
        invoices: data.iter().map(invoice_row).collect(),
    })
}

/// The fields the list shows, kept on the cache row.
fn invoice_raw(v: &Value) -> Value {
    let mut out = serde_json::Map::new();
    for k in [
        "id",
        "number",
        "created",
        "period_start",
        "period_end",
        "status",
        "amount_due",
        "amount_paid",
        "total",
        "total_excluding_tax",
        "post_payment_credit_notes_amount",
        "invoice_pdf",
    ] {
        if let Some(x) = v.get(k) {
            out.insert(k.into(), x.clone());
        }
    }
    Value::Object(out)
}

/// One invoice with its lines, tax, payment and credit notes (16.6).
pub async fn invoice(ctx: &Ctx, caller: &Caller, id: &str) -> Result<Value, ApiError> {
    let row = ctx.row(&caller.team).await?;
    let v = own_invoice(
        ctx,
        &row,
        id,
        &["payments.data.payment.payment_intent.payment_method"],
    )
    .await?;
    let ts = |x: &Value, p: &str| {
        x.pointer(p)
            .and_then(Value::as_i64)
            .map(crate::billing::derive::rfc3339)
    };
    let lines: Vec<Value> = v
        .pointer("/lines/data")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .map(|l| {
                    json!({
                        "description": s(l, "/description").unwrap_or_default(),
                        "plain": s(l, "/description").unwrap_or_default(),
                        "amount": n(l, "/amount"),
                        "quantity": l.get("quantity").and_then(Value::as_u64).unwrap_or(1),
                        "period": {"start": ts(l, "/period/start"), "end": ts(l, "/period/end")},
                        "proration": l.pointer("/parent/subscription_item_details/proration").and_then(Value::as_bool).unwrap_or(false),
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    let tax_lines: Vec<Value> = v
        .get("total_taxes")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .map(|t| json!({"amount": n(t, "/amount"), "reason": s(t, "/taxability_reason")}))
                .collect()
        })
        .unwrap_or_default();
    let payment = v
        .pointer("/payments/data")
        .and_then(Value::as_array)
        .and_then(|a| {
            a.iter()
                .find(|p| s(p, "/status").as_deref() == Some("paid"))
        })
        .map(|p| {
            let card = p.pointer("/payment/payment_intent/payment_method/card");
            json!({
                "brand": card.and_then(|c| s(c, "/brand")),
                "last4": card.and_then(|c| s(c, "/last4")),
                "paid_at": ts(&v, "/status_transitions/paid_at"),
            })
        });
    let notes: Value = ctx
        .stripe
        .get::<Value>(
            "/v1/credit_notes",
            Params::new().add("invoice", id).add("limit", "20"),
        )
        .await
        .unwrap_or(Value::Null);
    let credit_notes: Vec<Value> = notes
        .get("data")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .map(|c| {
                    json!({
                        "number": s(c, "/number"),
                        "amount": n(c, "/amount"),
                        "refund_amount": n(c, "/refund_amount").max(n(c, "/amount_refunded")),
                        "pdf_url": s(c, "/pdf"),
                        "created": ts(c, "/created"),
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    let mut attempts = Vec::new();
    if let Some(e) = v
        .pointer("/last_finalization_error")
        .filter(|e| !e.is_null())
    {
        attempts.push(json!({"at": ts(&v, "/status_transitions/finalized_at"), "message_key": crate::billing::decline::message_key(s(e, "/code").as_deref(), s(e, "/decline_code").as_deref())}));
    }
    let mut out = serde_json::to_value(invoice_row(&v)).unwrap_or_default();
    if let Value::Object(m) = &mut out {
        m.insert("lines".into(), json!(lines));
        m.insert(
            "discount".into(),
            v.get("discounts")
                .cloned()
                .map(|d| json!({"applied": d}))
                .unwrap_or(Value::Null),
        );
        m.insert("tax_lines".into(), json!(tax_lines));
        m.insert("payment".into(), payment.unwrap_or(Value::Null));
        m.insert("credit_notes".into(), json!(credit_notes));
        m.insert("attempts".into(), json!(attempts));
    }
    Ok(out)
}

/// `POST /invoices/{id}/send`: our `invoice_copy` email to the billing email
/// or a member of the team, at most five a day.
pub async fn send_invoice(
    ctx: &Ctx,
    caller: &Caller,
    id: &str,
    to: Option<&str>,
) -> Result<Reply, ApiError> {
    let team = caller.team.as_str();
    let row = ctx.row(team).await?;
    manage_only(&row)?;
    own_invoice(ctx, &row, id, &[]).await?;
    let to = match to.map(str::trim).filter(|t| !t.is_empty()) {
        Some(t) => t.to_ascii_lowercase(),
        None => row
            .billing_email
            .clone()
            .unwrap_or_else(|| caller.email.clone())
            .to_ascii_lowercase(),
    };
    let billing = row.billing_email.as_deref().map(str::to_ascii_lowercase);
    let member = ctx
        .dir
        .members(team)
        .await
        .unwrap_or_default()
        .iter()
        .any(|m| m.email.eq_ignore_ascii_case(&to));
    if billing.as_deref() != Some(to.as_str()) && !member {
        return Err(ApiError::new(
            422,
            "recipient_not_allowed",
            "Invoices go only to the billing email or someone on the team.",
        ));
    }
    let day = ctx.now().format("%Y-%m-%d").to_string();
    let sk = format!("SENDCOUNT#{day}");
    let count = ctx
        .table
        .get(team, &sk)
        .await?
        .and_then(|i| i.get("count").and_then(Value::as_u64))
        .unwrap_or(0);
    if count >= SENDS_PER_DAY {
        return Err(ApiError::new(
            429,
            "too_many_sends",
            "Five invoice copies a day at most. Try again tomorrow.",
        ));
    }
    let cond = if count == 0 {
        Cond::Absent
    } else {
        Cond::Eq(vec![("count".into(), json!(count))])
    };
    let item =
        json!({"pk": team, "sk": sk, "count": count + 1, "ttl": ctx.now().timestamp() + 172_800});
    if let Value::Object(item) = item {
        ctx.table.put(item, cond).await?;
    }
    effects(
        ctx,
        team,
        vec![(
            Effect::Send {
                template: Template::InvoiceCopy,
            },
            format!("{id}|{to}|{day}#{}", count + 1),
        )],
    )
    .await;
    Ok(Reply {
        status: 204,
        body: Value::Null,
    })
}

/// A zip of every invoice PDF in the private billing prefix, linked for
/// five minutes.
pub async fn archive(ctx: &Ctx, caller: &Caller) -> Result<Value, ApiError> {
    let team = caller.team.as_str();
    let row = ctx.row(team).await?;
    manage_only(&row)?;
    let Some(cus) = row.stripe_customer_id.clone() else {
        return Err(ApiError::wrong_state("There are no invoices yet."));
    };
    ctx.stripe.team(&row)?;
    let mut files: Vec<(String, Vec<u8>)> = Vec::new();
    let mut after: Option<String> = None;
    for _ in 0..10 {
        let mut p = Params::new()
            .add("customer", cus.clone())
            .add("limit", "100");
        if let Some(a) = after.as_deref() {
            p = p.add("starting_after", a);
        }
        let list: Value = ctx.stripe.get::<Value>("/v1/invoices", p).await?;
        let data = list
            .get("data")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        for v in &data {
            if let Some(url) = s(v, "/invoice_pdf") {
                let name = format!(
                    "{}.pdf",
                    s(v, "/number").unwrap_or_else(|| s(v, "/id").unwrap_or_default())
                );
                match ctx.dir.fetch(&url).await {
                    Ok(bytes) => files.push((name, bytes)),
                    // The error can name the file's address: never logged.
                    Err(_) => tracing::warn!("invoice file not fetched"),
                }
            }
        }
        after = data.last().and_then(|v| s(v, "/id"));
        if !list
            .get("has_more")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            break;
        }
    }
    if files.is_empty() {
        return Err(ApiError::wrong_state("There are no invoices yet."));
    }
    let zip = zip_files(&files).map_err(ApiError::store)?;
    let key = format!(
        "billing/{}/archive/{}.zip",
        team.trim_start_matches("TEAM#"),
        ctx.now().timestamp()
    );
    ctx.dir
        .put_private(&key, zip, "application/zip")
        .await
        .map_err(ApiError::store)?;
    let url = ctx
        .dir
        .signed_url(&key, 300)
        .await
        .map_err(ApiError::store)?;
    Ok(json!({ "url": url }))
}

pub fn zip_files(files: &[(String, Vec<u8>)]) -> Result<Vec<u8>, String> {
    use std::io::Write;
    let mut buf = std::io::Cursor::new(Vec::new());
    {
        let mut z = zip::ZipWriter::new(&mut buf);
        let opts = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Deflated);
        let mut seen = std::collections::HashSet::new();
        for (name, bytes) in files {
            let mut name = name.replace(['/', '\\'], "_");
            while !seen.insert(name.clone()) {
                name = format!("copy-{name}");
            }
            z.start_file(name, opts).map_err(|e| e.to_string())?;
            z.write_all(bytes).map_err(|e| e.to_string())?;
        }
        z.finish().map_err(|e| e.to_string())?;
    }
    Ok(buf.into_inner())
}

// ── Details and tax ids (12.12) ─────────────────────────────────────────────

pub async fn details(
    ctx: &Ctx,
    caller: &Caller,
    client_key: &str,
    req: &crate::billing::api::DetailsRequest,
) -> Result<Reply, ApiError> {
    let team = caller.team.as_str();
    if let Some(a) = req.address.as_ref() {
        check_address(a)?;
    }
    if let Some(e) = req.billing_email.as_deref() {
        let e = e.trim();
        if e.len() < 3 || !e.contains('@') || e.contains(char::is_whitespace) {
            return Err(ApiError::new(
                422,
                "email_invalid",
                "Enter a valid email address.",
            ));
        }
    }
    let row = ctx.row(team).await?;
    manage_only(&row)?;
    let old_email = row.billing_email.clone();
    if row.stripe_customer_id.is_some() {
        set_details(
            ctx,
            &row,
            client_key,
            req.billing_name.as_deref(),
            req.billing_email.as_deref(),
            req.address.as_ref(),
        )
        .await?;
        reconcile(ctx, team, "details").await?;
    } else {
        let r = req.clone();
        update_row(ctx, team, "details", move |row| {
            if let Some(n) = r.billing_name.as_ref() {
                row.billing_name = Some(n.trim().to_string());
            }
            if let Some(e) = r.billing_email.as_ref() {
                row.billing_email = Some(e.trim().to_string());
            }
            if let Some(a) = r.address.as_ref() {
                row.billing_address = Some(a.clone());
            }
        })
        .await?;
    }
    let mut list = vec![audit("details_changed", client_key)];
    if let Some(new) = req.billing_email.as_deref() {
        if old_email.as_deref().map(str::trim) != Some(new.trim()) {
            list.push(audit("billing_email_changed", client_key));
            list.push((
                Effect::Send {
                    template: Template::BillingEmailChanged,
                },
                format!("{}>{}", old_email.unwrap_or_default(), new.trim()),
            ));
        }
    }
    effects(ctx, team, list).await;
    ok(summary_value(ctx, caller).await?)
}

pub async fn add_tax(
    ctx: &Ctx,
    caller: &Caller,
    client_key: &str,
    t: &TaxIdInput,
) -> Result<Reply, ApiError> {
    if t.kind.trim().is_empty() || t.value.trim().is_empty() {
        return Err(ApiError::new(
            422,
            "tax_id_invalid",
            "Enter the tax ID and its type.",
        ));
    }
    let row = ensure_customer(ctx, &caller.team, None).await?;
    add_tax_id(ctx, &row, client_key, t).await?;
    reconcile(ctx, &caller.team, "tax_ids").await?;
    effects(ctx, &caller.team, vec![audit("tax_id_added", client_key)]).await;
    ok(summary_value(ctx, caller).await?)
}

pub async fn remove_tax(ctx: &Ctx, caller: &Caller, id: &str) -> Result<Reply, ApiError> {
    let row = ctx.row(&caller.team).await?;
    manage_only(&row)?;
    let Some(cus) = row.stripe_customer_id.clone() else {
        return Err(ApiError::not_found());
    };
    match ctx.stripe.team(&row)?.delete_tax_id(&cus, id).await {
        Ok(_) => {}
        Err(e) if e.is_not_found() => return Err(ApiError::not_found()),
        Err(e) => return Err(e.into()),
    }
    reconcile(ctx, &caller.team, "tax_ids").await?;
    effects(ctx, &caller.team, vec![audit("tax_id_removed", id)]).await;
    ok(summary_value(ctx, caller).await?)
}

// ── Cancel, resume, interval, stop (12.0, 12.5, 12.6, 12.9) ─────────────────

fn feedback(reason: Option<&str>) -> Option<&'static str> {
    Some(match reason? {
        "too_expensive" => "too_expensive",
        "not_using" | "unused" => "unused",
        "missing_features" => "missing_features",
        "self_hosted" | "switching_self_hosted" => "switched_service",
        "another_tool" | "switched_service" => "switched_service",
        _ => "other",
    })
}

/// The cancel dialog's relay installs: only this team's own (its relay
/// index), each once.
async fn own_installs(
    ctx: &Ctx,
    team: &str,
    asked: Option<&[String]>,
) -> Result<Vec<String>, ApiError> {
    let asked = asked.unwrap_or_default();
    if asked.is_empty() {
        return Ok(Vec::new());
    }
    let key = format!("{}{team}", crate::billing::types::RELAY_TEAM_INDEX_PREFIX);
    let own: std::collections::BTreeSet<String> = ctx
        .table
        .query_gsi1(&key)
        .await?
        .into_iter()
        .filter_map(|i| i.get("pk").and_then(Value::as_str).map(str::to_string))
        .map(|pk| pk.trim_start_matches("HYBRID#").to_string())
        .collect();
    let mut out: Vec<String> = Vec::new();
    for i in asked {
        let i = i.trim().trim_start_matches("HYBRID#").to_string();
        if !own.contains(&i) {
            return Err(ApiError::new(
                422,
                "unknown_install",
                "One of those installs doesn't use this team's billing.",
            ));
        }
        if !out.contains(&i) {
            out.push(i);
        }
    }
    Ok(out)
}

/// The repositories the cancel dialog keeps on: this team's own, each once,
/// no more than Free allows.
async fn own_repos(
    ctx: &Ctx,
    team: &str,
    asked: Option<&[String]>,
) -> Result<Vec<String>, ApiError> {
    let asked = asked.unwrap_or_default();
    if asked.is_empty() {
        return Ok(Vec::new());
    }
    let own = ctx.dir.repos(team).await;
    let mut out: Vec<String> = Vec::new();
    for r in asked {
        if !own.contains(r) {
            return Err(ApiError::new(
                422,
                "unknown_repo",
                "One of those repositories isn't this team's.",
            ));
        }
        if !out.contains(r) {
            out.push(r.clone());
        }
    }
    let limit = ctx.flags().await.free_repos as usize;
    if out.len() > limit {
        return Err(ApiError::new(
            422,
            "too_many_repos",
            format!("The Free plan keeps {limit} repositories on. Choose {limit}."),
        ));
    }
    Ok(out)
}

/// The current step of a schedule as form params under `phases[0]`.
fn current_step(sched: &crate::billing::stripe::Schedule, mut p: Params) -> Params {
    if let Some(step) = sched.phases.first() {
        for (i, item) in step.items.iter().enumerate() {
            let price = match item.price.as_ref() {
                Some(Value::String(s)) => s.clone(),
                Some(v) => s(v, "/id").unwrap_or_default(),
                None => String::new(),
            };
            p = p.add(format!("phases[0][items][{i}][price]"), price);
            if let Some(q) = item.quantity {
                p = p.add(format!("phases[0][items][{i}][quantity]"), q.to_string());
            }
        }
        if let Some(start) = step.start_date {
            p = p.add("phases[0][start_date]", start.to_string());
        }
        if let Some(end) = step.end_date {
            p = p.add("phases[0][end_date]", end.to_string());
        }
    }
    p
}

/// The subscription's schedule, made from it when there is none.
async fn schedule_for(
    ctx: &Ctx,
    row: &BillingRow,
    client_key: &str,
) -> Result<crate::billing::stripe::Schedule, ApiError> {
    let c = ctx.stripe.team(row)?;
    let sub_id = row.stripe_subscription_id.clone().unwrap_or_default();
    let sub = c.retrieve_subscription(&sub_id).await?;
    if let Some(sched) = sub.schedule.as_ref().and_then(|s| s.object()) {
        return Ok(sched.clone());
    }
    let p = Params::new().add("from_subscription", sub_id);
    let key = IdemKey::client("schedule", &row.team_id, client_key, &p);
    Ok(c.create_schedule(p, key).await?)
}

pub async fn cancel(
    ctx: &Ctx,
    caller: &Caller,
    client_key: &str,
    req: &crate::billing::api::CancelRequest,
) -> Result<Reply, ApiError> {
    let team = caller.team.as_str();
    let row = ctx.row(team).await?;
    manage_only(&row)?;
    match row.state {
        State::Active => {}
        State::PastDue | State::Restricted => {
            return Err(ApiError::new(
                409,
                "past_due_cancel",
                "This period isn't paid. Use \"Stop paying for Team\" to end it now.",
            ))
        }
        State::Canceling => {
            return Err(ApiError::wrong_state(
                "Team already ends at the end of this period.",
            ))
        }
        _ => return Err(ApiError::wrong_state("This team isn't on Team.")),
    }
    let sub_id = row.stripe_subscription_id.clone().unwrap_or_default();
    let c = ctx.stripe.team(&row)?;
    let keep_relay = own_installs(ctx, team, req.keep_relay_installs.as_deref()).await?;
    let keep_repos = own_repos(ctx, team, req.keep_repos.as_deref()).await?;
    let existing = c.retrieve_subscription(&sub_id).await?;
    let has_schedule = existing.schedule.is_some();
    if !keep_relay.is_empty() {
        // 12.0: the next step holds only the kept relay installs.
        if let Some(sched) = existing.schedule.as_ref() {
            c.release_schedule(
                sched.id(),
                IdemKey::fixed(format!("release:{team}:{}", sched.id())),
            )
            .await?;
        }
        let p = Params::new().add("from_subscription", sub_id.clone());
        let sched = c
            .create_schedule(
                p.clone(),
                IdemKey::client("cancel_schedule", team, client_key, &p),
            )
            .await?;
        let interval = row.interval.unwrap_or(Interval::Month);
        let p = current_step(&sched, Params::new())
            .add("phases[1][items][0][price]", ctx.relay_price(interval))
            .add(
                "phases[1][items][0][quantity]",
                keep_relay.len().to_string(),
            )
            .add("phases[1][proration_behavior]", "none")
            .add("end_behavior", "release");
        let key = IdemKey::client("cancel_keep_relay", team, client_key, &p);
        c.update_schedule(&sched.id, p, key).await?;
        ctx.relay
            .mark_kept(team, &keep_relay)
            .await
            .map_err(ApiError::store)?;
    } else if has_schedule {
        let sched = schedule_for(ctx, &row, client_key).await?;
        let p = current_step(&sched, Params::new()).add("end_behavior", "cancel");
        let key = IdemKey::client("cancel_schedule", team, client_key, &p);
        c.update_schedule(&sched.id, p, key).await?;
    } else {
        let mut p = Params::new().add("cancel_at_period_end", "true");
        if let Some(f) = feedback(req.reason.as_deref()) {
            p = p.add("cancellation_details[feedback]", f);
        }
        if let Some(cm) = req.comment.as_deref().filter(|c| !c.trim().is_empty()) {
            p = p.add(
                "cancellation_details[comment]",
                cm.chars().take(500).collect::<String>(),
            );
        }
        let key = IdemKey::client("cancel", team, client_key, &p);
        c.update_subscription(&sub_id, p, key).await?;
    }
    let reason = req.reason.clone();
    let comment = req.comment.clone();
    update_row(ctx, team, "cancel", move |r| {
        r.cancel_reason = reason.clone();
        r.cancel_comment = comment.as_ref().map(|c| c.chars().take(500).collect());
    })
    .await?;
    let keep = json!({"pk": team, "sk": CANCEL_KEEP_SK, "repos": keep_repos, "relay_installs": keep_relay});
    if let Value::Object(item) = keep {
        ctx.table.put(item, Cond::Any).await?;
    }
    reconcile(ctx, team, "cancel").await?;
    effects(
        ctx,
        team,
        vec![audit(
            "cancel_scheduled",
            req.reason.as_deref().unwrap_or("none"),
        )],
    )
    .await;
    ok(summary_value(ctx, caller).await?)
}

pub async fn resume(ctx: &Ctx, caller: &Caller, client_key: &str) -> Result<Reply, ApiError> {
    let team = caller.team.as_str();
    let row = ctx.row(team).await?;
    manage_only(&row)?;
    if row.state != State::Canceling {
        return Err(ApiError::wrong_state("Team isn't set to end."));
    }
    let c = ctx.stripe.team(&row)?;
    let sub_id = row.stripe_subscription_id.clone().unwrap_or_default();
    let sub = c.retrieve_subscription(&sub_id).await?;
    if let Some(sched) = sub.schedule.as_ref() {
        c.release_schedule(
            sched.id(),
            IdemKey::fixed(format!("release:{team}:{}", sched.id())),
        )
        .await?;
    }
    if sub.cancel_at_period_end || sub.cancel_at.is_some() {
        let p = Params::new().add("cancel_at_period_end", "false");
        let key = IdemKey::client("resume", team, client_key, &p);
        c.update_subscription(&sub_id, p, key).await?;
    }
    update_row(ctx, team, "resume", |r| {
        r.cancel_reason = None;
        r.cancel_comment = None;
    })
    .await?;
    let _ = ctx.table.delete(team, CANCEL_KEEP_SK).await;
    let _ = ctx.table.delete(team, RELAY_KEEP_SK).await;
    // Undo: no install is kept apart from the team any more.
    let _ = crate::billing::relay::mark_kept(ctx.table.as_ref(), team, &[], ctx.now()).await;
    reconcile(ctx, team, "resume").await?;
    effects(ctx, team, vec![audit("cancel_undone", client_key)]).await;
    ok(summary_value(ctx, caller).await?)
}

pub async fn interval(
    ctx: &Ctx,
    caller: &Caller,
    client_key: &str,
    to: Interval,
    expected_total: Option<i64>,
) -> Result<Reply, ApiError> {
    let team = caller.team.as_str();
    let row = ctx.row(team).await?;
    manage_only(&row)?;
    if row.state != State::Active {
        return Err(ApiError::wrong_state(
            "The plan can change its billing period only while it's active.",
        ));
    }
    if row.interval == Some(to) && row.scheduled_interval.is_none() {
        return Err(ApiError::wrong_state(
            "The plan is already billed that way.",
        ));
    }
    // Monthly to annual charges now: the total the person saw is checked
    // against Stripe's before anything is changed.
    if to == Interval::Year && row.interval != Some(Interval::Year) {
        let Some(expected) = expected_total else {
            return Err(ApiError::new(
                422,
                "expected_total_required",
                "Send the total from the preview with the switch.",
            ));
        };
        let preview = interval_preview(ctx, caller, to).await?;
        if preview.today != expected {
            return Err(total_changed(preview.today));
        }
    }
    take_lease(ctx, team, caller, client_key).await?;
    let out = interval_leased(ctx, &row, client_key, to).await;
    release_lease(ctx, team, Some(client_key)).await;
    let extra = out?;
    reconcile(ctx, team, "interval").await?;
    let action = if to == Interval::Year {
        "interval_changed"
    } else {
        "interval_change_scheduled"
    };
    effects(
        ctx,
        team,
        vec![
            audit(action, client_key),
            (
                Effect::Send {
                    template: Template::PlanChanged,
                },
                format!("{action}:{client_key}"),
            ),
        ],
    )
    .await;
    match extra {
        Some(secret) => ok(json!({"requires_action": true, "client_secret": secret})),
        None => ok(summary_value(ctx, caller).await?),
    }
}

async fn interval_leased(
    ctx: &Ctx,
    row: &BillingRow,
    client_key: &str,
    to: Interval,
) -> Result<Option<String>, ApiError> {
    let team = row.team_id.as_str();
    let c = ctx.stripe.team(row)?;
    let sub_id = row.stripe_subscription_id.clone().unwrap_or_default();
    let sub = c.retrieve_subscription(&sub_id).await?;
    if let Some(sched) = sub.schedule.as_ref() {
        c.release_schedule(
            sched.id(),
            IdemKey::fixed(format!("release:{team}:{}", sched.id())),
        )
        .await?;
    }
    if to == Interval::Year && row.interval == Some(Interval::Year) {
        // Undo of a scheduled move to monthly: releasing the schedule was
        // it. Never a new annual charge on an annual plan.
        return Ok(None);
    }
    if to == Interval::Year {
        let mut p = Params::new()
            .add("items[0][id]", row.team_item_id.clone().unwrap_or_default())
            .add("items[0][price]", ctx.team_price(Interval::Year));
        if let Some(relay) = row.relay_item_id.as_deref() {
            p = p
                .add("items[1][id]", relay)
                .add("items[1][price]", ctx.relay_price(Interval::Year));
        }
        let p = p
            .add("proration_behavior", "always_invoice")
            .add("billing_cycle_anchor", "now")
            .add("payment_behavior", "pending_if_incomplete")
            .expand(&["latest_invoice.confirmation_secret"]);
        let key = IdemKey::client("interval", team, client_key, &p);
        let v: Value = c
            .post(&format!("/v1/subscriptions/{sub_id}"), p, key)
            .await?;
        if v.get("pending_update").is_some_and(|x| !x.is_null()) {
            return Ok(client_secret(&v));
        }
        return Ok(None);
    }
    if row.interval == Some(Interval::Month) {
        // Undo of a scheduled change: releasing the schedule was it.
        return Ok(None);
    }
    let p = Params::new().add("from_subscription", sub_id.clone());
    let sched = c
        .create_schedule(
            p.clone(),
            IdemKey::client("interval_schedule", team, client_key, &p),
        )
        .await?;
    let mut p = current_step(&sched, Params::new()).add(
        "phases[1][items][0][price]",
        ctx.team_price(Interval::Month),
    );
    if row.relay_quantity > 0 {
        p = p
            .add(
                "phases[1][items][1][price]",
                ctx.relay_price(Interval::Month),
            )
            .add(
                "phases[1][items][1][quantity]",
                row.relay_quantity.to_string(),
            );
    }
    let p = p
        .add("phases[1][proration_behavior]", "none")
        .add("end_behavior", "release");
    let key = IdemKey::client("interval_monthly", team, client_key, &p);
    c.update_schedule(&sched.id, p, key).await?;
    Ok(None)
}

pub async fn interval_preview(
    ctx: &Ctx,
    caller: &Caller,
    to: Interval,
) -> Result<PreviewResponse, ApiError> {
    let row = ctx.row(&caller.team).await?;
    manage_only(&row)?;
    let (Some(sub), Some(cus), Some(item)) = (
        row.stripe_subscription_id.as_deref(),
        row.stripe_customer_id.as_deref(),
        row.team_item_id.as_deref(),
    ) else {
        return Err(ApiError::wrong_state("This team isn't on Team."));
    };
    let then = then_for(ctx, to).await?;
    if to == Interval::Month {
        return Ok(PreviewResponse {
            subtotal: 0,
            tax: 0,
            total: 0,
            tax_note: None,
            lines: Vec::new(),
            today: 0,
            then,
        });
    }
    let p = Params::new()
        .add("customer", cus)
        .add("subscription", sub)
        .add("subscription_details[items][0][id]", item)
        .add("subscription_details[items][0][price]", ctx.team_price(to))
        .add("subscription_details[proration_behavior]", "always_invoice")
        .add("subscription_details[billing_cycle_anchor]", "now");
    let v = create_preview(ctx, &row, p).await?;
    Ok(preview_from(&v, then))
}

pub async fn interval_unschedule(ctx: &Ctx, caller: &Caller) -> Result<Reply, ApiError> {
    let team = caller.team.as_str();
    let row = ctx.row(team).await?;
    manage_only(&row)?;
    if row.scheduled_interval.is_none() {
        return Err(ApiError::wrong_state("No change is scheduled."));
    }
    let c = ctx.stripe.team(&row)?;
    let sub = c
        .retrieve_subscription(row.stripe_subscription_id.as_deref().unwrap_or_default())
        .await?;
    if let Some(sched) = sub.schedule.as_ref() {
        c.release_schedule(
            sched.id(),
            IdemKey::fixed(format!("release:{team}:{}", sched.id())),
        )
        .await?;
    }
    reconcile(ctx, team, "interval_unschedule").await?;
    effects(
        ctx,
        team,
        vec![audit("interval_change_undone", sub.id.as_str())],
    )
    .await;
    ok(summary_value(ctx, caller).await?)
}

/// Voids the subscription's open and draft invoices, then cancels it now.
pub async fn end_now(ctx: &Ctx, row: &BillingRow, why: &str) -> Result<(), ApiError> {
    let Some(sub) = row.stripe_subscription_id.as_deref() else {
        return Ok(());
    };
    let c = ctx.stripe.team(row)?;
    for status in ["open", "draft"] {
        for inv in c.list_invoices(sub, status).await? {
            c.void_invoice(
                &inv.id,
                IdemKey::fixed(format!("{why}_void:{}:{}", row.team_id, inv.id)),
            )
            .await?;
        }
    }
    match c.cancel_subscription(sub).await {
        Ok(_) => Ok(()),
        Err(e) if e.is_not_found() => Ok(()),
        Err(e) => Err(e.into()),
    }
}

/// `POST /stop` (12.5): past due or restricted, end now.
pub async fn stop(ctx: &Ctx, caller: &Caller) -> Result<Reply, ApiError> {
    let team = caller.team.as_str();
    let row = ctx.row(team).await?;
    manage_only(&row)?;
    if !matches!(row.state, State::PastDue | State::Restricted) {
        return Err(ApiError::wrong_state(
            "Only an unpaid plan can be stopped now. Cancel it at the end of the period instead.",
        ));
    }
    end_now(ctx, &row, "stop").await?;
    reconcile(ctx, team, "stop").await?;
    effects(ctx, team, vec![audit("team_to_free", "stop")]).await;
    ok(summary_value(ctx, caller).await?)
}
