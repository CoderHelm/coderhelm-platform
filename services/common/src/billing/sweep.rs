//! The daily sweep (worker pass `billing_sweep`, 06:00 UTC; spec 10.5):
//! reconciles every team whose row is a day old or that is past due,
//! restricted or mid-checkout; runs the time-based steps Stripe sends no
//! event for (the day 7 and day 12 reminders, the day 44 cancel, card
//! expiry notices, refunds due on payments after a cancel); and drains any
//! outbox a crash left behind.
//!
//! The relay's free month end is task 3's (it owns the relay rows).

use chrono::{DateTime, Datelike, Duration, TimeZone, Utc};
use serde_json::Value;

use super::derive::parse_time;
use super::effects::{Effect, Template};
use super::events::{add_effects, REFUND_DUE_PK};
use super::reconcile::{Reason, Reconciler};
use super::store::{self, row_from_item};
use super::stripe::{IdemKey, Params};
use super::types::{BillingFlags, BillingRow, State, BILLING_SK};

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SweepReport {
    pub rows: usize,
    pub reconciled: usize,
    pub canceled_unpaid: usize,
    pub refunds: usize,
    pub errors: usize,
}

fn needs_reconcile(row: &BillingRow, now: DateTime<Utc>) -> bool {
    if row.internal {
        return false;
    }
    if matches!(
        row.state,
        State::PastDue | State::Restricted | State::CheckoutPending
    ) {
        return true;
    }
    let has_sub = row.stripe_subscription_id.is_some();
    let old = row
        .updated_at
        .as_deref()
        .and_then(parse_time)
        .map(|t| now - t >= Duration::hours(24))
        .unwrap_or(true);
    has_sub && old
}

/// The last instant a card works: the end of its expiry month (UTC).
pub fn card_end(exp_month: u32, exp_year: u32) -> Option<DateTime<Utc>> {
    let (y, m) = if exp_month >= 12 {
        (exp_year as i32 + 1, 1)
    } else {
        (exp_year as i32, exp_month + 1)
    };
    Utc.with_ymd_and_hms(y, m, 1, 0, 0, 0).single()
}

/// The time-based notices for one row now (each once, by its key).
pub fn timed_notices(
    row: &BillingRow,
    flags: &BillingFlags,
    now: DateTime<Utc>,
) -> Vec<(Effect, String)> {
    let mut out = Vec::new();
    if row.internal {
        return out;
    }
    if row.state == State::PastDue {
        if let Some(since) = row.past_due_since.as_deref().and_then(parse_time) {
            let inv = row.open_invoice_id.clone().unwrap_or_default();
            let days = (now - since).num_days();
            if days >= 7 {
                out.push((
                    Effect::Send {
                        template: Template::PaymentFailedReminder,
                    },
                    inv.clone(),
                ));
            }
            if days >= flags.past_due_days - 2 {
                out.push((
                    Effect::Send {
                        template: Template::PaymentFailedFinal,
                    },
                    inv,
                ));
            }
        }
    }
    let paying = matches!(row.state, State::Active | State::Canceling | State::PastDue);
    if let (true, Some(pm)) = (paying, row.default_pm.as_ref()) {
        if let Some(end) = card_end(pm.exp_month, pm.exp_year) {
            for days in [30i64, 7] {
                if now < end && now >= end - Duration::days(days) {
                    out.push((
                        Effect::Send {
                            template: Template::CardExpiring,
                        },
                        format!("{}#{days}", pm.id),
                    ));
                }
            }
        }
    }
    out
}

/// Day 44 is due: restricted for `unpaid_days`.
pub fn unpaid_cancel_due(row: &BillingRow, flags: &BillingFlags, now: DateTime<Utc>) -> bool {
    row.state == State::Restricted
        && row
            .restricted_at
            .as_deref()
            .and_then(parse_time)
            .map(|t| now >= t + Duration::days(flags.unpaid_days))
            .unwrap_or(false)
}

/// Day 44 (T13): void every draft and open invoice of the subscription,
/// then cancel it; the reconcile after it moves the team to Free.
pub async fn cancel_unpaid(
    rec: &Reconciler,
    row: &BillingRow,
    now: DateTime<Utc>,
) -> Result<(), String> {
    let Some(sub) = row.stripe_subscription_id.as_deref() else {
        return Ok(());
    };
    let c = rec.stripe.team(row).map_err(|e| e.to_string())?;
    let date = format!("{:04}-{:02}-{:02}", now.year(), now.month(), now.day());
    for status in ["draft", "open"] {
        for inv in c
            .list_invoices(sub, status)
            .await
            .map_err(|e| e.to_string())?
        {
            c.void_invoice(&inv.id, IdemKey::job("void", &row.team_id, &inv.id, &date))
                .await
                .map_err(|e| e.to_string())?;
        }
    }
    match c.cancel_subscription(sub).await {
        Ok(_) => Ok(()),
        Err(e) if e.is_not_found() => Ok(()),
        Err(e) => Err(e.to_string()),
    }
}

/// Refunds due (12.22): a credit note refunding the whole payment.
async fn refunds_due(rec: &Reconciler, now: DateTime<Utc>, report: &mut SweepReport) {
    let Ok(items) = rec.table.query(REFUND_DUE_PK, "").await else {
        report.errors += 1;
        return;
    };
    let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    for i in items {
        let sk = i
            .get("sk")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let due = i.get("due_at").and_then(Value::as_str).unwrap_or_default();
        if due.is_empty() || due > now_s.as_str() {
            continue;
        }
        let team = i
            .get("team_id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let invoice = i
            .get("invoice_id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let amount = i.get("amount").and_then(Value::as_i64).unwrap_or(0);
        let Ok(Some(row)) = store::get_row(rec.table.as_ref(), &team).await else {
            report.errors += 1;
            continue;
        };
        // The team is on Team again (staff restored it from this payment,
        // 12.22): no automatic refund; staff hear of it and decide.
        if matches!(row.state, State::Active | State::Canceling | State::PastDue) {
            let _ = rec
                .effects
                .staff_alert(&team, "paid_after_cancel_team_restored", &invoice)
                .await;
            let _ = rec.table.delete(REFUND_DUE_PK, &sk).await;
            continue;
        }
        let Ok(c) = rec.stripe.team(&row) else {
            let _ = rec.table.delete(REFUND_DUE_PK, &sk).await;
            continue;
        };
        // Already credited (an earlier sweep's note, or staff by hand): done.
        match c.retrieve_invoice(&invoice).await {
            Ok(inv) if inv.post_payment_credit_notes_amount >= amount && amount > 0 => {
                let _ = rec.table.delete(REFUND_DUE_PK, &sk).await;
                continue;
            }
            Ok(_) => {}
            Err(_) => {
                report.errors += 1;
                continue;
            }
        }
        // A credit note needs `amount` (or lines); `refund_amount` sends it
        // back to the card.
        let params = Params::new()
            .add("invoice", invoice.clone())
            .add("amount", amount.to_string())
            .add("refund_amount", amount.to_string())
            .add("reason", "order_change")
            .add("memo", "Refunded: paid after the plan ended");
        match c
            .create_credit_note(
                params,
                IdemKey::job("refund_after_cancel", &team, &invoice, ""),
            )
            .await
        {
            Ok(note) => {
                let _ = add_effects(
                    rec,
                    &team,
                    vec![(
                        Effect::Send {
                            template: Template::RefundIssued,
                        },
                        note.id,
                    )],
                )
                .await;
                let _ = rec.drain(&team).await;
                let _ = rec.table.delete(REFUND_DUE_PK, &sk).await;
                report.refunds += 1;
            }
            Err(_) => report.errors += 1,
        }
    }
}

/// One sweep over every billing row.
pub async fn run(rec: &Reconciler) -> SweepReport {
    let mut report = SweepReport::default();
    let now = rec.clock.now();
    let flags = store::get_flags(rec.table.as_ref())
        .await
        .unwrap_or_default();
    let items = match rec.table.scan_sk(BILLING_SK).await {
        Ok(i) => i,
        Err(e) => {
            tracing::error!(error = %e, "billing sweep could not list rows");
            report.errors += 1;
            return report;
        }
    };
    let reason = Reason::new("job:billing_sweep");
    for item in items {
        let Ok(row) = row_from_item(&item) else {
            report.errors += 1;
            continue;
        };
        report.rows += 1;
        if row.internal {
            continue;
        }
        let team = row.team_id.clone();
        if needs_reconcile(&row, now) {
            match rec.reconcile(&team, &reason).await {
                Ok(_) => report.reconciled += 1,
                Err(e) => {
                    tracing::warn!(team_id = %team, error = %e, "billing sweep reconcile failed");
                    report.errors += 1;
                }
            }
        }
        let Ok(Some(row)) = store::get_row(rec.table.as_ref(), &team).await else {
            continue;
        };
        if unpaid_cancel_due(&row, &flags, now) {
            match cancel_unpaid(rec, &row, now).await {
                Ok(()) => {
                    report.canceled_unpaid += 1;
                    if rec.reconcile(&team, &reason).await.is_err() {
                        report.errors += 1;
                    }
                }
                Err(e) => {
                    tracing::warn!(team_id = %team, error = %e, "day 44 cancel failed");
                    report.errors += 1;
                }
            }
        }
        // A Free team's relay-only subscription unpaid since day 44: the
        // same void and cancel (only once billing is enforced: the relay
        // sweep records no unpaid installs before then).
        if flags.enforced && super::relay::relay_only(&row) {
            let since = super::relay::unpaid_since(rec.table.as_ref(), &team).await;
            if super::relay::relay_only_cancel_due(&row, since, now) {
                match cancel_unpaid(rec, &row, now).await {
                    Ok(()) => {
                        report.canceled_unpaid += 1;
                        if rec.reconcile(&team, &reason).await.is_err() {
                            report.errors += 1;
                        }
                    }
                    Err(e) => {
                        tracing::warn!(team_id = %team, error = %e, "relay-only day 44 cancel failed");
                        report.errors += 1;
                    }
                }
            }
        }
        let row = store::get_row(rec.table.as_ref(), &team)
            .await
            .ok()
            .flatten()
            .unwrap_or(row);
        if add_effects(rec, &team, timed_notices(&row, &flags, now))
            .await
            .is_err()
        {
            report.errors += 1;
        }
        if rec.drain(&team).await.is_err() {
            report.errors += 1;
        }
    }
    refunds_due(rec, now, &mut report).await;
    report
}
