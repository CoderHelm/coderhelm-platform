//! Billing emails (spec 17): who gets each one, what it says, and sending
//! it from the hosted deployment.
//!
//! The outbox calls [`BillingMail::send`] once per email, after claiming
//! its `NOTICE#` marker. This module:
//!
//! 1. reads what the email needs (the billing row, the invoice or credit
//!    note the key names, the month's usage, the relay install) into a
//!    [`Ctx`];
//! 2. turns it into the template's parameters ([`params`], pure, so the
//!    goldens are written by the same code that sends);
//! 3. picks the recipients ([`recipients`], pure): the billing email,
//!    owners, the Billing role and custom roles with `billing.manage`, plus
//!    admins for the late failure, restriction and dispute emails, minus
//!    people who turned off the billing emails that can be turned off;
//! 4. renders with `render_own` (the one email design) and sends through
//!    SES as "CoderHelm Billing", replies to support.
//!
//! Nothing goes out on a self-hosted install, for an internal team, or,
//! before go-live (`enforced` false), for a team that never went through
//! checkout (only staff can while billing is off).

use std::collections::BTreeSet;

use chrono::{DateTime, Duration, TimeZone, Utc};
use serde_json::{Map, Value};

use super::effects::Template;
use super::stripe::{Invoice, Params};
use super::types::{BillingFlags, BillingRow, Interval, RelayBillRow, State, RELAYBILL_SK};
use super::usage::MonthUsage;
use crate::mail::templates;

/// The display name billing emails come from.
pub const FROM_NAME: &str = "CoderHelm Billing";
/// Where replies to a billing email go: the deployment's support inbox.
pub fn reply_to() -> String {
    crate::public_urls::support_inbox()
}

/// Everything an email may say, read before writing it.
#[derive(Debug, Clone)]
pub struct Ctx {
    /// The team's name as people know it ("Acme").
    pub team: String,
    pub row: BillingRow,
    pub flags: BillingFlags,
    /// The invoice the key names, when it names one.
    pub invoice: Option<Invoice>,
    /// The invoice's subtotal and tax, in cents (Stripe's `subtotal` and
    /// `total` less `total_excluding_tax`).
    pub subtotal: Option<i64>,
    pub tax: Option<i64>,
    /// A refund's amount and its invoice number; a dispute's amount.
    pub amount: Option<i64>,
    pub amount_invoice: Option<String>,
    /// What the next period costs before tax, in cents.
    pub next_amount: Option<i64>,
    pub usage: Option<MonthUsage>,
    /// The once-only key (an invoice id and attempt, a month and kind).
    pub key: String,
    /// The relay install the email is about: its name and its relay row.
    pub install: String,
    pub install_name: String,
    pub relay: Option<RelayBillRow>,
    /// Who made the change, when known ("Dana Lee").
    pub actor: Option<String>,
    /// The dashboard's base URL, no trailing slash.
    pub app: String,
    pub now: DateTime<Utc>,
}

impl Ctx {
    pub fn new(team: &str, row: BillingRow, app: &str, key: &str, now: DateTime<Utc>) -> Ctx {
        Ctx {
            team: team.to_string(),
            row,
            flags: BillingFlags::default(),
            invoice: None,
            subtotal: None,
            tax: None,
            amount: None,
            amount_invoice: None,
            next_amount: None,
            usage: None,
            key: key.to_string(),
            install: String::new(),
            install_name: String::new(),
            relay: None,
            actor: None,
            app: app.trim_end_matches('/').to_string(),
            now,
        }
    }
}

// ── Formatting ────────────────────────────────────────────────────────────

/// "$1,234.56" from cents.
pub fn money(cents: i64) -> String {
    let neg = cents < 0;
    let c = cents.unsigned_abs();
    let dollars = (c / 100).to_string();
    let mut grouped = String::new();
    for (i, ch) in dollars.chars().enumerate() {
        if i > 0 && (dollars.len() - i).is_multiple_of(3) {
            grouped.push(',');
        }
        grouped.push(ch);
    }
    format!("{}${grouped}.{:02}", if neg { "-" } else { "" }, c % 100)
}

/// "Jan 12, 2027".
pub fn date(t: DateTime<Utc>) -> String {
    t.format("%b %-d, %Y").to_string()
}

/// "Jan 12".
pub fn day(t: DateTime<Utc>) -> String {
    t.format("%b %-d").to_string()
}

fn parse(s: Option<&str>) -> Option<DateTime<Utc>> {
    s.and_then(super::derive::parse_time)
}

fn epoch(s: Option<i64>) -> Option<DateTime<Utc>> {
    s.and_then(|t| Utc.timestamp_opt(t, 0).single())
}

/// "Visa ending 4242", or "Apple Pay (Visa ending 4242)".
pub fn card(row: &BillingRow) -> String {
    let Some(pm) = row.default_pm.as_ref() else {
        return "your card on file".into();
    };
    let brand = match pm.brand.as_str() {
        "visa" => "Visa",
        "mastercard" => "Mastercard",
        "amex" => "American Express",
        "discover" => "Discover",
        "jcb" => "JCB",
        "diners" => "Diners Club",
        "unionpay" => "UnionPay",
        "cartes_bancaires" => "Cartes Bancaires",
        "" => "Card",
        other => other,
    };
    let base = if pm.last4.is_empty() {
        brand.to_string()
    } else {
        format!("{brand} ending {}", pm.last4)
    };
    match pm.wallet.as_deref() {
        Some("apple_pay") => format!("Apple Pay ({base})"),
        Some("google_pay") => format!("Google Pay ({base})"),
        _ => base,
    }
}

/// Why a charge failed, in the words of the decline table (16.12), as the
/// end of "We couldn't charge Visa ending 4242 for $107.79: ...".
pub fn decline_reason(key: &str) -> &'static str {
    match key {
        "insufficient_funds" => "the card didn't have enough available credit or funds.",
        "expired_card" => "the card has expired.",
        "incorrect_cvc" => "the security code didn't match.",
        "incorrect_number" => "the card number didn't match your bank's records.",
        "invalid_expiry" => "the expiry date didn't look right.",
        "incorrect_address" => "your bank couldn't match the postal code or address.",
        "processing_error" => "we couldn't reach your bank.",
        "authentication_required" | "authentication_required_renewal" => {
            "your bank needs you to confirm the payment."
        }
        "card_not_supported" => "this card can't be used for this payment.",
        "invalid_amount" => "your bank didn't allow a charge of this amount.",
        _ => "your bank declined it.",
    }
}

fn month_year(month: u32, year: u32) -> String {
    chrono::NaiveDate::from_ymd_opt(year as i32, month.clamp(1, 12), 1)
        .map(|d| d.format("%B %Y").to_string())
        .unwrap_or_default()
}

/// The Free plan limit an email is about, from its key ("2026-12#runs").
pub fn limit_kind(key: &str) -> &'static str {
    let k = key.to_ascii_lowercase();
    if k.contains("build") {
        "build_minutes"
    } else if k.contains("review") {
        "reviews"
    } else {
        "runs"
    }
}

/// The install id at the start of a relay email's key (`<install>:...`).
pub fn install_of_key(key: &str) -> &str {
    key.split([':', '#', '|']).next().unwrap_or(key)
}

// ── Parameters ────────────────────────────────────────────────────────────

fn billing_url(ctx: &Ctx, query: &str) -> String {
    if query.is_empty() {
        format!("{}/settings/billing/", ctx.app)
    } else {
        format!("{}/settings/billing/?{query}", ctx.app)
    }
}

fn invoice_id(ctx: &Ctx) -> String {
    ctx.invoice
        .as_ref()
        .map(|i| i.id.clone())
        .or_else(|| ctx.row.open_invoice_id.clone())
        .unwrap_or_default()
}

fn invoice_number(ctx: &Ctx) -> Option<String> {
    ctx.invoice.as_ref().and_then(|i| i.number.clone())
}

fn interval_word(i: Option<Interval>) -> &'static str {
    match i {
        Some(Interval::Year) => "Team, annual",
        _ => "Team, monthly",
    }
}

fn period(ctx: &Ctx) -> Option<String> {
    let s = parse(ctx.row.current_period_start.as_deref())
        .or_else(|| epoch(ctx.invoice.as_ref().and_then(|i| i.period_start)))?;
    let e = parse(ctx.row.current_period_end.as_deref())
        .or_else(|| epoch(ctx.invoice.as_ref().and_then(|i| i.period_end)))?;
    // A month reads "Dec 12 to Jan 12, 2027"; a year names both years.
    Some(if e - s > Duration::days(40) {
        format!("{} to {}", date(s), date(e))
    } else {
        format!("{} to {}", day(s), date(e))
    })
}

/// The day Team pauses for a past-due team (day 14).
fn pause_at(ctx: &Ctx) -> Option<DateTime<Utc>> {
    parse(ctx.row.past_due_since.as_deref()).map(|t| t + Duration::days(ctx.flags.past_due_days))
}

/// The last day a restricted team can restore Team (day 44).
fn restore_by(ctx: &Ctx) -> Option<DateTime<Utc>> {
    parse(ctx.row.restricted_at.as_deref())
        .map(|t| t + Duration::days(ctx.flags.unpaid_days))
        .or_else(|| pause_at(ctx).map(|p| p + Duration::days(ctx.flags.unpaid_days)))
}

/// What the invoice the email is about asks for, or charged.
fn invoice_amount(ctx: &Ctx) -> Option<i64> {
    ctx.invoice.as_ref().map(|i| {
        if i.amount_paid > 0 {
            i.amount_paid
        } else if i.amount_due > 0 {
            i.amount_due
        } else {
            i.total
        }
    })
}

/// Which templates someone can turn off in Settings, Notifications
/// ("Billing emails"): receipts and plan changes only (spec 17.1). Failed
/// payments, restriction, disputes, card expiry, anything about money owed
/// or due, the Free plan's limits and a refused model key can't be.
pub fn can_turn_off(t: Template) -> bool {
    use Template as T;
    matches!(
        t,
        T::SubscriptionStarted
            | T::PaymentReceipt
            | T::CancelScheduled
            | T::CancelUndone
            | T::SubscriptionEnded
            | T::PlanChanged
            | T::RelayLinked
    )
}

/// Templates that go to the people who can change the team's model
/// provider (owners and admins), not to its billing recipients.
pub fn about_model_key(t: Template) -> bool {
    t == Template::ModelKeyRefused
}

/// The provider's own words in a `model_key_refused` key
/// (`<day>|<message>`), or empty.
pub fn provider_message_of(key: &str) -> &str {
    key.split_once('|').map(|(_, m)| m.trim()).unwrap_or("")
}

/// Templates that also go to every admin (Slack's widening pattern, 17.1).
pub fn adds_admins(t: Template) -> bool {
    use Template as T;
    matches!(
        t,
        T::PaymentFailedReminder | T::PaymentFailedFinal | T::TeamRestricted | T::DisputeOpened
    )
}

/// Templates about a relay install rather than a team's own plan.
pub fn about_install(t: Template) -> bool {
    use Template as T;
    matches!(
        t,
        T::RelayFreeStarted
            | T::RelayBillingNeeded
            | T::RelayStopped
            | T::RelayLinked
            | T::RelayPaymentWarning
            | T::RelayRestored
            | T::RelayAddressEnding
            | T::RelayAddressReleasing
    )
}

/// The date an address email is about, from its key (`<install>:<time>`).
fn key_date(key: &str) -> Option<DateTime<Utc>> {
    parse(key.split_once(':').map(|(_, d)| d))
}

/// The template's parameters from what was read; `None` when something it
/// can't go without is missing (the email is then skipped, and logged).
pub fn params(t: Template, ctx: &Ctx) -> Option<Map<String, Value>> {
    use Template as T;
    let mut m = Map::new();
    let mut put = |k: &str, v: String| {
        if !v.is_empty() {
            m.insert(k.to_string(), Value::String(v));
        }
    };
    let team = if ctx.team.trim().is_empty() {
        "Your team".to_string()
    } else {
        ctx.team.clone()
    };
    if !about_install(t) || matches!(t, T::RelayLinked | T::RelayPaymentWarning) {
        put("team", team);
    }
    let link = |q: &str| billing_url(ctx, q);
    let prefs = format!("{}/settings/notifications/", ctx.app);
    let period_end = parse(ctx.row.current_period_end.as_deref());
    let next_amount = ctx.next_amount.map(money).unwrap_or_default();
    let address = if ctx.install_name.trim().is_empty() {
        "your install".to_string()
    } else {
        ctx.install_name.clone()
    };
    let relay_link = format!("{}/relay/billing/?install={}", ctx.app, ctx.install);
    if can_turn_off(t) {
        put("prefs", prefs);
    }
    match t {
        T::SubscriptionStarted => {
            put("amount", money(invoice_amount(ctx)?));
            put("card", card(&ctx.row));
            put("plan", interval_word(ctx.row.interval).into());
            put("next_date", period_end.map(date).unwrap_or_default());
            put("next_amount", next_amount);
            put("invoice", invoice_number(ctx).unwrap_or_default());
            put("link", link(""));
        }
        T::PaymentReceipt => {
            let inv = ctx.invoice.as_ref()?;
            put("date", date(epoch(Some(inv.created)).unwrap_or(ctx.now)));
            put("total", money(invoice_amount(ctx)?));
            put("card", card(&ctx.row));
            put("period", period(ctx)?);
            put("subtotal", ctx.subtotal.map(money).unwrap_or_default());
            put("tax", ctx.tax.map(money).unwrap_or_default());
            put("invoice", invoice_number(ctx).unwrap_or_default());
            put("link", link(&format!("invoice={}", inv.id)));
        }
        T::AnnualRenewalUpcoming => {
            let end = period_end?;
            put("day", day(end));
            put("date", date(end));
            put("amount", ctx.next_amount.map(money)?);
            put("card", card(&ctx.row));
            put("link", link(""));
        }
        T::PaymentFailed => {
            put("amount", money(invoice_amount(ctx)?));
            put("card", card(&ctx.row));
            let why = ctx
                .row
                .last_payment_error
                .as_ref()
                .map(|e| e.message_key.as_str())
                .unwrap_or("generic");
            put("why", decline_reason(why).into());
            put(
                "retry_date",
                epoch(ctx.invoice.as_ref().and_then(|i| i.next_payment_attempt))
                    .map(date)
                    .unwrap_or_default(),
            );
            put("link", link("card=update"));
        }
        T::PaymentFailedReminder => {
            put("amount", money(invoice_amount(ctx)?));
            put("card", card(&ctx.row));
            let attempts = ctx
                .invoice
                .as_ref()
                .map(|i| i.attempt_count)
                .unwrap_or(ctx.row.open_invoice_attempts)
                .max(1);
            put("attempts", attempts.to_string());
            put("pause_date", date(pause_at(ctx)?));
            put("link", link("card=update"));
        }
        T::PaymentFailedFinal => {
            let pause = pause_at(ctx)?;
            let left = (pause - ctx.now).num_hours().max(0);
            put("days", ((left + 23) / 24).max(1).to_string());
            put("amount", money(invoice_amount(ctx)?));
            put("pause_date", date(pause));
            put("link", link(&format!("pay={}", invoice_id(ctx))));
        }
        T::TeamRestricted => {
            put("amount", money(invoice_amount(ctx)?));
            put("restore_by", date(restore_by(ctx)?));
            put("link", link(&format!("pay={}", invoice_id(ctx))));
        }
        T::PaymentRecovered => {
            put("amount", invoice_amount(ctx).map(money).unwrap_or_default());
            put("card", card(&ctx.row));
            put("invoice", invoice_number(ctx).unwrap_or_default());
            put("link", link(""));
        }
        T::PaymentActionRequired => {
            put("amount", money(invoice_amount(ctx)?));
            put("link", link(&format!("confirm={}", invoice_id(ctx))));
        }
        T::CardExpiring => {
            let pm = ctx.row.default_pm.as_ref()?;
            put("card", card(&ctx.row));
            put("expires", month_year(pm.exp_month, pm.exp_year));
            put("next_date", period_end.map(date).unwrap_or_default());
            put("link", link("card=update"));
        }
        T::CardChanged => {
            put("card", card(&ctx.row));
            put("actor", ctx.actor.clone().unwrap_or_default());
            put("link", link(""));
        }
        T::CancelScheduled => {
            let end = period_end?;
            put("day", day(end));
            put("date", date(end));
            put("link", link("keep=1"));
        }
        T::CancelUndone => {
            put("date", date(period_end?));
            put("link", link(""));
        }
        T::SubscriptionEnded => {
            put("date", date(period_end.unwrap_or(ctx.now)));
            put("repos", ctx.flags.free_repos.to_string());
            put("runs", ctx.flags.free_runs.to_string());
            put("reviews", ctx.flags.free_reviews.to_string());
            put("link", format!("{}/settings/billing/upgrade/", ctx.app));
        }
        T::SubscriptionEndedUnpaid => {
            let when = ctx
                .invoice
                .as_ref()
                .and_then(|i| epoch(Some(i.created)))
                .or_else(|| parse(ctx.row.past_due_since.as_deref()))
                .unwrap_or(ctx.now);
            put("invoice_date", day(when));
            put("link", format!("{}/settings/billing/upgrade/", ctx.app));
        }
        T::PlanChanged => {
            let to_monthly = ctx.row.interval == Some(Interval::Year)
                && ctx.row.scheduled_interval == Some(Interval::Month);
            if to_monthly {
                let end = period_end?;
                put("change", "to_monthly".into());
                put("day", day(end));
                put("date", date(end));
                put("next_amount", next_amount);
            } else {
                put("change", "to_annual".into());
                put("amount", money(invoice_amount(ctx)?));
                put("card", card(&ctx.row));
                put("next_date", period_end.map(date).unwrap_or_default());
                put("next_amount", next_amount);
            }
            put("link", link(""));
        }
        T::PlanChangedByStaff => {
            let plan = match ctx.row.state {
                State::Internal => "an internal plan that is never billed",
                State::Active | State::Canceling | State::PastDue => "the Team plan",
                _ => "the Free plan",
            };
            put("plan", plan.into());
            put("link", link(""));
        }
        T::RefundIssued => {
            put("amount", money(ctx.amount?));
            put("card", card(&ctx.row));
            put("invoice", ctx.amount_invoice.clone().unwrap_or_default());
            put("link", link(""));
        }
        T::DisputeOpened => {
            put("amount", money(ctx.amount.or_else(|| invoice_amount(ctx))?));
            put("link", format!("{}/support/", ctx.app));
        }
        T::FreeLimitNear | T::FreeLimitReached => {
            let kind = limit_kind(&ctx.key);
            let u = ctx.usage.as_ref()?;
            let (used, limit) = match kind {
                "reviews" => (u.reviews, ctx.flags.free_reviews),
                "build_minutes" => (u.build_minutes, ctx.flags.free_build_minutes),
                _ => (u.runs, ctx.flags.free_runs),
            };
            put("kind", kind.into());
            if t == T::FreeLimitNear {
                put("used", used.to_string());
            }
            put("limit", limit.to_string());
            let reset = parse(Some(&u.resets_at))?;
            put("reset", format!("{} (00:00 UTC)", date(reset)));
            put("link", format!("{}/settings/billing/upgrade/", ctx.app));
        }
        T::BillingEmailChanged => {
            put("actor", ctx.actor.clone().unwrap_or_default());
        }
        T::InvoiceCopy => {
            let inv = ctx.invoice.as_ref()?;
            put(
                "invoice",
                inv.number
                    .clone()
                    .unwrap_or_else(|| "from CoderHelm".into()),
            );
            put("amount", money(inv.total));
            put("period", period(ctx).unwrap_or_default());
            let status = match inv.status.as_deref() {
                Some("paid") => "Paid",
                Some("open") => "Open, not paid yet",
                Some("void") => "Void",
                Some("uncollectible") => "Written off",
                _ => "Draft",
            };
            put("status", status.into());
            put("link", link(&format!("invoice={}", inv.id)));
        }
        T::RelayFreeStarted | T::RelayBillingNeeded => {
            let until = parse(ctx.relay.as_ref()?.free_until.as_deref())?;
            put("address", address);
            put("day", day(until));
            put("date", date(until));
            put("link", relay_link);
        }
        T::RelayStopped => {
            put("address", address);
            put(
                "address_until",
                parse(ctx.relay.as_ref().and_then(|r| r.address_until.as_deref()))
                    .map(date)
                    .unwrap_or_default(),
            );
            put("link", relay_link);
        }
        T::RelayLinked => {
            put("address", address);
            let included = matches!(
                ctx.row.state,
                State::Active | State::Canceling | State::PastDue
            );
            put("how", if included { "included" } else { "paid" }.into());
            put("link", link(""));
        }
        T::RelayPaymentWarning => {
            put("address", address);
            put("date", date(restore_by(ctx)?));
            put("link", relay_link);
        }
        T::RelayAddressEnding | T::RelayAddressReleasing => {
            let when = key_date(&ctx.key)?;
            put("address", address);
            put("date", date(when));
            put("link", relay_link);
        }
        T::RelayRestored => {
            put("address", address);
            put(
                "held",
                "Events held for it in the last 24 hours were forwarded.".into(),
            );
        }
        T::VatIdUnverified => {
            let vat = ctx
                .row
                .tax_ids
                .iter()
                .find(|t| t.verification.as_deref() == Some("unverified"))
                .or_else(|| ctx.row.tax_ids.first())?;
            put("vat", vat.value_masked.clone());
            put("link", link("details=tax"));
        }
        T::FreeWaitingRuns => {
            put("link", format!("{}/runs/?waiting=plan", ctx.app));
        }
        T::ModelKeyRefused => {
            let said = provider_message_of(&ctx.key);
            put(
                "provider_message",
                if said.is_empty() {
                    "It didn't say why.".to_string()
                } else {
                    crate::truncate_str(said, 200).to_string()
                },
            );
            put("link", format!("{}/settings/models/", ctx.app));
        }
    }
    Some(m)
}

/// The email, written: subject, text and HTML, in the one design.
pub fn render(t: Template, ctx: &Ctx) -> Option<templates::Rendered> {
    let p = params(t, ctx)?;
    let host = crate::public_urls::host_of(&ctx.app).to_string();
    let (tpl, v) = templates::check(t.as_str(), &p, std::slice::from_ref(&host), false).ok()?;
    Some(templates::render_own(tpl, &v, &host, true))
}

// ── Recipients ────────────────────────────────────────────────────────────

/// One person on the team, as recipients need them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Member {
    pub email: String,
    /// `owner`, `admin`, `billing`, `member`, ..., or `custom:<id>`.
    pub role: String,
    /// Turned off the billing emails that can be turned off.
    pub billing_emails_off: bool,
}

/// Who gets `t` (17.1): the billing email, owners, the Billing role and
/// custom roles holding `billing.manage` (`billing_roles`, their ids), and
/// admins too for the late failure, restriction and dispute emails. People
/// who turned billing emails off don't get the ones that can be turned
/// off; the billing email always does. Each address once.
pub fn recipients(
    t: Template,
    members: &[Member],
    billing_email: Option<&str>,
    billing_roles: &BTreeSet<String>,
) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut seen = BTreeSet::new();
    let mut add = |e: &str, out: &mut Vec<String>| {
        let e = e.trim();
        if e.contains('@') && seen.insert(e.to_ascii_lowercase()) {
            out.push(e.to_string());
        }
    };
    // A refused model key is for who can fix the key: owners and admins.
    if about_model_key(t) {
        for m in members {
            if matches!(m.role.as_str(), "owner" | "admin") {
                add(&m.email, &mut out);
            }
        }
        return out;
    }
    if let Some(b) = billing_email {
        add(b, &mut out);
    }
    for m in members {
        let manages = match m.role.as_str() {
            "owner" | "billing" => true,
            "admin" => adds_admins(t),
            r => r
                .strip_prefix("custom:")
                .map(|id| billing_roles.contains(id))
                .unwrap_or(false),
        };
        if manages && !(m.billing_emails_off && can_turn_off(t)) {
            add(&m.email, &mut out);
        }
    }
    out
}

// ── Sending ───────────────────────────────────────────────────────────────

/// Who an install's relay email goes to when no team pays for it yet (the
/// install's admins, which the hosted side holds for the email relay).
/// Task 3 provides it; without one, those emails go to nobody.
#[async_trait::async_trait]
pub trait InstallAdmins: Send + Sync {
    async fn admins(&self, install: &str) -> Vec<String>;
}

/// Sends billing emails from the hosted deployment.
pub struct BillingMail {
    pub dynamo: aws_sdk_dynamodb::Client,
    pub ses: aws_sdk_sesv2::Client,
    /// The main table (team `META`: its name).
    pub main_table: String,
    pub users_table: String,
    /// The settings table (custom roles, notification choices, installs,
    /// deliveries).
    pub settings_table: String,
    /// The deployment's SES sender address.
    pub from: String,
    pub install_admins: Option<std::sync::Arc<dyn InstallAdmins>>,
}

fn s(
    i: &std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>,
    k: &str,
) -> String {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

fn av(v: &str) -> aws_sdk_dynamodb::types::AttributeValue {
    aws_sdk_dynamodb::types::AttributeValue::S(v.to_string())
}

/// `"CoderHelm Billing" <noreply@...>` from the deployment's sender.
pub fn from_line(from: &str) -> String {
    let addr = match (from.find('<'), from.rfind('>')) {
        (Some(a), Some(b)) if a < b => &from[a + 1..b],
        _ => from,
    };
    format!("\"{FROM_NAME}\" <{}>", addr.trim())
}

impl BillingMail {
    async fn team_name(&self, team: &str) -> String {
        self.dynamo
            .get_item()
            .table_name(&self.main_table)
            .key("pk", av(team))
            .key("sk", av("META"))
            .projection_expression("github_org")
            .send()
            .await
            .ok()
            .and_then(|r| r.item)
            .map(|i| s(&i, "github_org"))
            .unwrap_or_default()
    }

    async fn members(&self, team: &str) -> Vec<Member> {
        let mut out = Vec::new();
        let mut start = None;
        for _ in 0..20 {
            let Ok(resp) = self
                .dynamo
                .query()
                .table_name(&self.users_table)
                .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
                .expression_attribute_values(":pk", av(team))
                .expression_attribute_values(":p", av("USER#"))
                .set_exclusive_start_key(start.take())
                .send()
                .await
            else {
                break;
            };
            for i in resp.items() {
                if s(i, "status") == "invited" || s(i, "email").is_empty() {
                    continue;
                }
                let user = s(i, "sk");
                let user = user.strip_prefix("USER#").unwrap_or(&user).to_string();
                out.push((user, s(i, "email"), s(i, "role")));
            }
            match resp.last_evaluated_key() {
                Some(k) if !k.is_empty() => start = Some(k.clone()),
                _ => break,
            }
        }
        let mut members = Vec::new();
        for (user, email, role) in out {
            members.push(Member {
                billing_emails_off: self.billing_emails_off(team, &user).await,
                email,
                role,
            });
        }
        members
    }

    /// Settings, Notifications: `email_billing = false` on the person's
    /// `NOTIFICATIONS#<user>` item.
    async fn billing_emails_off(&self, team: &str, user: &str) -> bool {
        self.dynamo
            .get_item()
            .table_name(&self.settings_table)
            .key("pk", av(team))
            .key("sk", av(&format!("NOTIFICATIONS#{user}")))
            .send()
            .await
            .ok()
            .and_then(|r| r.item)
            .and_then(|i| {
                i.get("email_billing")
                    .and_then(|v| v.as_bool().ok())
                    .copied()
            })
            .map(|on| !on)
            .unwrap_or(false)
    }

    /// The ids of the team's custom roles that hold `billing.manage`.
    async fn billing_roles(&self, team: &str) -> BTreeSet<String> {
        let mut out = BTreeSet::new();
        let Ok(resp) = self
            .dynamo
            .query()
            .table_name(&self.settings_table)
            .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
            .expression_attribute_values(":pk", av(team))
            .expression_attribute_values(":p", av("CUSTOM_ROLE#"))
            .send()
            .await
        else {
            return out;
        };
        for i in resp.items() {
            let caps: Vec<String> = serde_json::from_str(&s(i, "capabilities")).unwrap_or_default();
            if caps.iter().any(|c| c == "billing.manage") {
                if let Some(id) = s(i, "sk").strip_prefix("CUSTOM_ROLE#") {
                    out.insert(id.to_string());
                }
            }
        }
        out
    }

    async fn install_name(&self, install: &str) -> String {
        self.dynamo
            .get_item()
            .table_name(&self.settings_table)
            .key("pk", av(&format!("HYBRID#{install}")))
            .key("sk", av("INSTALL"))
            .send()
            .await
            .ok()
            .and_then(|r| r.item)
            .map(|i| s(&i, "name"))
            .unwrap_or_default()
    }

    /// Reads what `t` needs into a [`Ctx`].
    async fn gather(
        &self,
        rt: &super::Runtime,
        t: Template,
        team: &str,
        key: &str,
        row: BillingRow,
        flags: BillingFlags,
    ) -> Ctx {
        let app = crate::public_urls::app_url_from_env();
        let mut ctx = Ctx::new(&self.team_name(team).await, row, app, key, Utc::now());
        ctx.flags = flags;
        let stripe = rt.stripe();
        let object = key.split(':').next().unwrap_or(key);
        let get = |path: String| {
            let c = stripe.clone();
            async move {
                match c {
                    Some(c) => c.get::<Value>(&path, Params::new()).await.ok(),
                    None => None,
                }
            }
        };
        let invoice_id = if object.starts_with("in_") {
            Some(object.to_string())
        } else {
            ctx.row.open_invoice_id.clone()
        };
        let wants_invoice = !about_install(t)
            && !matches!(
                t,
                Template::FreeLimitNear
                    | Template::FreeLimitReached
                    | Template::FreeWaitingRuns
                    | Template::ModelKeyRefused
            );
        if let (true, Some(id)) = (wants_invoice, invoice_id) {
            if let Some(v) = get(format!("/v1/invoices/{id}")).await {
                ctx.subtotal = v.get("subtotal").and_then(Value::as_i64);
                let total = v.get("total").and_then(Value::as_i64);
                let excl = v.get("total_excluding_tax").and_then(Value::as_i64);
                ctx.tax = total.zip(excl).map(|(a, b)| a - b);
                ctx.invoice = serde_json::from_value(v).ok();
            }
        }
        match t {
            Template::RefundIssued => {
                let path = if object.starts_with("ch_") {
                    format!("/v1/charges/{object}")
                } else {
                    format!("/v1/credit_notes/{object}")
                };
                if let Some(v) = get(path).await {
                    ctx.amount = v
                        .get("amount_refunded")
                        .or_else(|| v.get("refund_amount"))
                        .or_else(|| v.get("amount"))
                        .and_then(Value::as_i64);
                    if let Some(inv) = v.get("invoice").and_then(Value::as_str) {
                        if let Some(iv) = get(format!("/v1/invoices/{inv}")).await {
                            ctx.amount_invoice =
                                iv.get("number").and_then(Value::as_str).map(str::to_string);
                        }
                    }
                }
            }
            Template::DisputeOpened if object.starts_with("dp_") || object.starts_with("du_") => {
                if let Some(v) = get(format!("/v1/disputes/{object}")).await {
                    ctx.amount = v.get("amount").and_then(Value::as_i64);
                }
            }
            Template::FreeLimitNear | Template::FreeLimitReached => {
                ctx.usage = Some(super::usage::month_usage(team).await);
            }
            _ => {}
        }
        // What the next period costs, from the configured price.
        if let (Some(c), Some(cfg)) = (stripe.as_ref(), super::config::current()) {
            let next = ctx.row.scheduled_interval.or(ctx.row.interval);
            let price = match next {
                Some(Interval::Year) => cfg.prices.team_year.clone(),
                _ => cfg.prices.team_month.clone(),
            };
            if !price.is_empty() {
                if let Ok(p) = c.retrieve_price(&price).await {
                    ctx.next_amount = p.unit_amount;
                }
            }
        }
        if about_install(t) {
            let install = install_of_key(key).to_string();
            ctx.install_name = self.install_name(&install).await;
            ctx.relay = rt
                .table
                .get(&format!("HYBRID#{install}"), RELAYBILL_SK)
                .await
                .ok()
                .flatten()
                .and_then(|i| serde_json::from_value(Value::Object(i)).ok());
            ctx.install = install;
        }
        ctx
    }

    async fn deliver(
        &self,
        team: &str,
        t: Template,
        to: &str,
        email: &templates::Rendered,
    ) -> Result<(), String> {
        use aws_sdk_sesv2::types::{Body, Content, Destination, EmailContent, Message, MessageTag};
        let c = |v: &str| {
            Content::builder()
                .data(v)
                .charset("UTF-8")
                .build()
                .map_err(|e| e.to_string())
        };
        let msg = Message::builder()
            .subject(c(&email.subject)?)
            .body(
                Body::builder()
                    .text(c(&email.text)?)
                    .html(c(&email.html)?)
                    .build(),
            )
            .build();
        let tag = MessageTag::builder()
            .name(crate::mail::stats::KIND_TAG)
            .value(crate::mail::stats::kind_of(t.as_str()))
            .build()
            .map_err(|e| e.to_string())?;
        let started = std::time::Instant::now();
        let sent = self
            .ses
            .send_email()
            .from_email_address(from_line(&self.from))
            .reply_to_addresses(reply_to())
            .destination(Destination::builder().to_addresses(to).build())
            .content(EmailContent::builder().simple(msg).build())
            .email_tags(tag)
            .send()
            .await
            .map(|_| crate::mail::Route::Ses)
            .map_err(|e| crate::mail::SendError {
                code: "email_failed".into(),
                message: aws_sdk_sesv2::error::DisplayErrorContext(&e).to_string(),
            });
        crate::deliveries::record(
            &self.dynamo,
            &self.settings_table,
            team,
            &crate::mail::delivery(
                t.as_str(),
                to,
                &sent,
                Some(started.elapsed().as_millis() as u64),
            ),
        )
        .await;
        sent.map(|_| ()).map_err(|e| e.to_string())
    }

    /// Sends `t` for `team` (or, for an install with no paying team yet,
    /// `HYBRID#<install>`). Answers `Ok` when there is nothing to send, so
    /// the outbox doesn't retry what can never go; `Err` only when a send
    /// failed and a retry may work.
    pub async fn send(&self, t: Template, team: &str, key: &str) -> Result<(), String> {
        match self.send_to_someone(t, team, key).await {
            Ok(false) if needs_a_reader(t) => Err(super::effects::NO_RECIPIENTS.into()),
            Ok(_) => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// [`Self::send`]: `Ok(true)` when it went to at least one person.
    async fn send_to_someone(&self, t: Template, team: &str, key: &str) -> Result<bool, String> {
        if super::self_hosted() || self.from.is_empty() {
            return Ok(false);
        }
        let Some(rt) = super::runtime() else {
            return Ok(false);
        };
        let flags = super::store::get_flags(rt.table.as_ref())
            .await
            .unwrap_or_default();
        let unpaid_install = team.starts_with("HYBRID#");
        let row = if unpaid_install {
            BillingRow::free(team)
        } else {
            match super::store::get_row(rt.table.as_ref(), team).await {
                Ok(Some(r)) => r,
                Ok(None) => BillingRow::free(team),
                Err(e) => return Err(e.to_string()),
            }
        };
        if row.internal {
            return Ok(false);
        }
        // Before go-live only staff can check out; customers get nothing.
        if !flags.enforced && (unpaid_install || row.stripe_customer_id.is_none()) {
            tracing::info!(team_id = %team, template = t.as_str(), "billing email held: billing isn't live");
            return Ok(false);
        }
        let ctx = self.gather(&rt, t, team, key, row, flags).await;
        let Some(email) = render(t, &ctx) else {
            tracing::warn!(team_id = %team, template = t.as_str(), "billing email skipped: its facts are missing");
            return Ok(false);
        };
        let to = if unpaid_install {
            match &self.install_admins {
                Some(a) => a.admins(install_of_key(key)).await,
                None => Vec::new(),
            }
        } else {
            let members = self.members(team).await;
            let roles = self.billing_roles(team).await;
            recipients(t, &members, ctx.row.billing_email.as_deref(), &roles)
        };
        if to.is_empty() {
            tracing::warn!(team_id = %team, template = t.as_str(), "billing email has no recipients");
            return Ok(false);
        }
        let mut failed = 0;
        for addr in &to {
            if let Err(e) = self.deliver(team, t, addr, &email).await {
                tracing::warn!(team_id = %team, template = t.as_str(), error = %e, "billing email not sent");
                failed += 1;
            }
        }
        // Every one failed: let the outbox try again. Some went: done (a
        // retry would send the others twice).
        if failed == to.len() {
            return Err("every billing email send failed".into());
        }
        Ok(true)
    }
}

/// An email something waits on being read (an install's address is held or
/// released a week after it went): when it reaches nobody, the send says
/// [`super::effects::NO_RECIPIENTS`] instead of `Ok`, so the step never
/// happens unannounced.
pub fn needs_a_reader(t: Template) -> bool {
    matches!(
        t,
        Template::RelayAddressEnding | Template::RelayAddressReleasing
    )
}

/// The invented team every golden and test uses.
#[cfg(test)]
pub(crate) fn example(t: Template) -> Ctx {
    use super::types::{DefaultPm, LastPaymentError, TaxIdDisplay};
    use serde_json::json;
    let now = super::derive::parse_time("2026-12-12T15:00:00Z").unwrap();
    let mut row = BillingRow::free("TEAM#acme");
    row.plan = super::types::Plan::Team;
    row.state = State::Active;
    row.interval = Some(Interval::Month);
    row.current_period_start = Some("2026-12-12T00:00:00Z".into());
    row.current_period_end = Some("2027-01-12T00:00:00Z".into());
    row.default_pm = Some(DefaultPm {
        id: "pm_TEST_VISA".into(),
        brand: "visa".into(),
        last4: "4242".into(),
        exp_month: 1,
        exp_year: 2027,
        wallet: None,
    });
    row.billing_email = Some("ap@example.com".into());
    row.open_invoice_id = Some("in_TEST_0007".into());
    row.open_invoice_attempts = 3;
    row.past_due_since = Some("2026-12-12T09:00:00Z".into());
    row.last_payment_error = Some(LastPaymentError {
        code: Some("card_declined".into()),
        decline_code: Some("generic_decline".into()),
        message_key: "generic".into(),
        at: "2026-12-12T09:00:00Z".into(),
    });
    row.tax_ids = vec![TaxIdDisplay {
        id: None,
        kind: "eu_vat".into(),
        value_masked: "DE•••••6789".into(),
        verification: Some("unverified".into()),
    }];
    let app = crate::public_urls::stage_app_url("prod");
    let key = match t {
        Template::FreeLimitNear | Template::FreeLimitReached => "2026-12#runs",
        Template::RelayAddressEnding => "inst_example:2027-02-09T00:00:00Z",
        Template::RelayAddressReleasing => "inst_example:2027-04-10T00:00:00Z",
        Template::ModelKeyRefused => {
            "2026-12-12|Your credit balance is too low to access the Anthropic API. Please go to Plans & Billing to upgrade or purchase credits."
        }
        _ => "in_TEST_0007:1",
    };
    let mut ctx = Ctx::new("Acme", row, app, key, now);
    let invoice: Invoice = serde_json::from_value(json!({
        "id": "in_TEST_0007",
        "number": "CH-0042-0007",
        "status": if t == Template::PaymentReceipt || t == Template::SubscriptionStarted { "paid" } else { "open" },
        "amount_due": 10779,
        "amount_paid": if matches!(t, Template::PaymentReceipt | Template::SubscriptionStarted | Template::PaymentRecovered | Template::PlanChanged) { 10779 } else { 0 },
        "total": 10779,
        "currency": "usd",
        "attempt_count": 3,
        "next_payment_attempt": 1_797_292_800i64,
        "created": 1_797_033_600i64,
    }))
    .unwrap();
    ctx.invoice = Some(invoice);
    ctx.subtotal = Some(9900);
    ctx.tax = Some(879);
    ctx.next_amount = Some(9900);
    ctx.actor = Some("Dana Lee".into());
    ctx.amount = Some(4000);
    ctx.amount_invoice = Some("CH-0042-0007".into());
    ctx.usage = Some(MonthUsage {
        runs: 20,
        reviews: 80,
        build_minutes: 800,
        month: "2026-12".into(),
        resets_at: "2027-01-01T00:00:00Z".into(),
    });
    ctx.install = "inst_example".into();
    ctx.install_name = "acme-prod".into();
    ctx.relay = Some(RelayBillRow {
        install_key: "HYBRID#inst_example".into(),
        state: super::types::RelayState::FreeMonth,
        free_until: Some("2027-01-10T00:00:00Z".into()),
        first_part_at: None,
        cloudfront_fingerprint: None,
        billing_team: None,
        linked_by: None,
        linked_at: None,
        ended_at: None,
        stopped_at: None,
        address_until: Some("2027-02-09T00:00:00Z".into()),
        version: 1,
    });
    match t {
        Template::PaymentFailedFinal => {
            ctx.now = super::derive::parse_time("2026-12-24T09:00:00Z").unwrap();
        }
        Template::TeamRestricted | Template::RelayPaymentWarning => {
            ctx.row.state = State::Restricted;
            ctx.row.restricted_at = Some("2026-12-26T09:00:00Z".into());
        }
        Template::PlanChangedByStaff
        | Template::SubscriptionEnded
        | Template::SubscriptionEndedUnpaid => {
            ctx.row.state = State::Free;
        }
        Template::CancelScheduled => ctx.row.state = State::Canceling,
        Template::PlanChanged => {
            ctx.row.interval = Some(Interval::Year);
            ctx.next_amount = Some(94800);
        }
        Template::AnnualRenewalUpcoming => {
            ctx.row.interval = Some(Interval::Year);
            ctx.next_amount = Some(94800);
        }
        _ => {}
    }
    ctx
}

#[cfg(test)]
#[path = "mail_tests.rs"]
mod tests;
