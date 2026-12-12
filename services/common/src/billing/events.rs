//! The worker's half of a Stripe event (spec 10.4 steps 6 and 7): reconcile
//! the team from Stripe's current objects, add the emails an event brings
//! that aren't a state change (a renewal receipt, a refund), cache the
//! invoice for the list, drain the outbox, and mark the event done.

use serde_json::{json, Value};

use super::derive::rfc3339;
use super::effects::{Effect, Template};
use super::reconcile::{Reason, ReconcileError, Reconciler};
use super::store::{self, Cond, StoreError};
use super::stripe::{Invoice, StripeError};
use super::types::{EventStatus, Interval, EVENT_PK_PREFIX, EVENT_SK};
use super::webhook::BillingEventMessage;

/// The partition of refunds due for payments on canceled subscriptions
/// (12.22): `sk=<due at>#<team>#<invoice>`.
pub const REFUND_DUE_PK: &str = "REFUNDDUE";

/// The refund-due row of one invoice: `<team>#<invoice>`.
pub fn refund_due_sk(team: &str, invoice: &str) -> String {
    format!("{team}#{invoice}")
}

async fn set_status(rec: &Reconciler, event: &str, status: EventStatus, error: Option<String>) {
    let key = format!("{EVENT_PK_PREFIX}{event}");
    if let Ok(Some(mut item)) = rec.table.get(&key, EVENT_SK).await {
        item.insert("status".into(), json!(status));
        match error {
            Some(e) => item.insert("error".into(), json!(e)),
            None => item.remove("error"),
        };
        let _ = rec.table.put(item, Cond::Any).await;
    }
}

/// Appends effects to a team's outbox (conditional on `version`).
pub async fn add_effects(
    rec: &Reconciler,
    team: &str,
    effects: Vec<(Effect, String)>,
) -> Result<(), ReconcileError> {
    if effects.is_empty() {
        return Ok(());
    }
    let now = rec
        .clock
        .now()
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    for _ in 0..3 {
        let Some(mut row) = store::get_row(rec.table.as_ref(), team).await? else {
            return Ok(());
        };
        if row.internal {
            return Ok(());
        }
        let v = row.version;
        for (i, (e, key)) in effects.iter().enumerate() {
            let mut p = e.pending(key, &now);
            p.seq = (v + 1) * 1000 + i as u64;
            row.pending_effects.insert(p.id(), p);
        }
        row.version = v + 1;
        match store::put_row(rec.table.as_ref(), &row, v).await {
            Ok(()) => return Ok(()),
            Err(StoreError::Conflict) => continue,
            Err(e) => return Err(e.into()),
        }
    }
    Err(ReconcileError::Contended)
}

/// The invoice in the display cache: `TEAM#<id>` / `INVOICE#<created>#<id>`.
pub async fn cache_invoice(rec: &Reconciler, team: &str, inv: &Invoice) -> Result<(), StoreError> {
    let item = json!({
        "pk": team,
        "sk": format!("INVOICE#{}#{}", rfc3339(inv.created), inv.id),
        "id": inv.id,
        "number": inv.number,
        "status": inv.status,
        "amount_due": inv.amount_due,
        "amount_paid": inv.amount_paid,
        "total": inv.total,
        "currency": inv.currency,
        "period_start": inv.period_start.map(rfc3339),
        "period_end": inv.period_end.map(rfc3339),
        "paid_at": inv.status_transitions.paid_at.map(rfc3339),
        "attempt_count": inv.attempt_count,
        "next_attempt_at": inv.next_payment_attempt.map(rfc3339),
        "hosted_pdf_url": inv.invoice_pdf,
        "cached_at": rec.clock.now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
    });
    let Value::Object(item) = item else {
        return Ok(());
    };
    rec.table.put(item, Cond::Any).await
}

/// Handles one queued event. `Err` leaves the marker `failed` for SQS to
/// retry the message (the daily sweep reconciles the team regardless).
pub async fn handle(rec: &Reconciler, msg: &BillingEventMessage) -> Result<(), ReconcileError> {
    let key = format!("{EVENT_PK_PREFIX}{}", msg.event_id);
    if let Ok(Some(m)) = rec.table.get(&key, EVENT_SK).await {
        if m.get("status") == Some(&json!(EventStatus::Done)) {
            return Ok(());
        }
    }
    set_status(rec, &msg.event_id, EventStatus::Processing, None).await;
    match process(rec, msg).await {
        Ok(()) => {
            set_status(rec, &msg.event_id, EventStatus::Done, None).await;
            Ok(())
        }
        Err(e) => {
            set_status(rec, &msg.event_id, EventStatus::Failed, Some(e.to_string())).await;
            Err(e)
        }
    }
}

async fn process(rec: &Reconciler, msg: &BillingEventMessage) -> Result<(), ReconcileError> {
    let team = msg.team_id.as_str();
    let mut reason = Reason::new(format!("webhook:{}", msg.event_id));
    if !msg.object_id.is_empty() {
        reason = reason.object(msg.object_id.clone());
    }
    let mut extra: Vec<(Effect, String)> = Vec::new();

    if msg.event_type == "charge.dispute.created" {
        let dispute = rec.stripe.retrieve_dispute(&msg.object_id).await?;
        let refunded = match dispute.charge.as_deref() {
            Some(ch) => {
                let c = rec.stripe.retrieve_charge(ch).await?;
                c.refunded || (c.amount > 0 && c.amount_refunded >= c.amount)
            }
            None => false,
        };
        if refunded {
            // Nothing to claw back: staff look, the team is untouched.
            extra.push((
                Effect::StaffAlert {
                    name: "dispute_on_refunded_charge".into(),
                },
                dispute.id.clone(),
            ));
        } else {
            reason.dispute_opened = Some(dispute.id.clone());
        }
    }
    if msg.event_type.starts_with("charge.dispute.") && msg.event_type != "charge.dispute.created" {
        extra.push((
            Effect::StaffAlert {
                name: msg.event_type.replace('.', "_"),
            },
            msg.object_id.clone(),
        ));
    }

    let transition = rec.reconcile(team, &reason).await?;
    let Some(row) = store::get_row(rec.table.as_ref(), team).await? else {
        return Ok(());
    };
    if row.internal {
        return Ok(());
    }

    let is_invoice = msg.event_type.starts_with("invoice.") && msg.event_type != "invoice.upcoming";
    if is_invoice && !msg.object_id.is_empty() {
        let c = rec.stripe.team(&row)?;
        match c.retrieve_invoice(&msg.object_id).await {
            Ok(inv) => {
                cache_invoice(rec, team, &inv).await?;
                invoice_effects(rec, msg, &row, &inv, &transition, &mut extra).await?;
            }
            Err(e) if e.is_not_found() => {}
            Err(e) => return Err(e.into()),
        }
    }
    match msg.event_type.as_str() {
        "invoice.upcoming" => {
            // Annual plans only: Stripe sends it ~30 days before renewal.
            if row.interval == Some(Interval::Year) {
                let key = format!(
                    "{}:{}",
                    row.stripe_subscription_id.clone().unwrap_or_default(),
                    row.current_period_end.clone().unwrap_or_default()
                );
                extra.push((
                    Effect::Send {
                        template: Template::AnnualRenewalUpcoming,
                    },
                    key,
                ));
            }
        }
        "charge.refunded" | "credit_note.created" => {
            extra.push((
                Effect::Send {
                    template: Template::RefundIssued,
                },
                msg.object_id.clone(),
            ));
        }
        "customer.tax_id.updated" | "customer.tax_id.created" => {
            let unverified = row.vat_verification.as_deref() == Some("unverified");
            if unverified && row.stripe_subscription_id.is_some() {
                extra.push((
                    Effect::Send {
                        template: Template::VatIdUnverified,
                    },
                    msg.object_id.clone(),
                ));
                extra.push((
                    Effect::StaffAlert {
                        name: "vat_unverified".into(),
                    },
                    msg.object_id.clone(),
                ));
            }
        }
        "setup_intent.setup_failed" => {
            tracing::info!(metric = "billing.setup_intent.failed", team_id = %team, "card setup failed");
        }
        _ => {}
    }
    add_effects(rec, team, extra).await?;
    rec.drain(team).await?;
    Ok(())
}

async fn invoice_effects(
    rec: &Reconciler,
    msg: &BillingEventMessage,
    row: &super::types::BillingRow,
    inv: &Invoice,
    transition: &super::derive::Transition,
    extra: &mut Vec<(Effect, String)>,
) -> Result<(), StripeError> {
    match msg.event_type.as_str() {
        "invoice.paid" => {
            let ours = inv.subscription_id().is_some()
                && inv.subscription_id() == row.stripe_subscription_id.as_deref();
            let sub_over = row
                .subscription_status
                .as_deref()
                .map(|s| s == "canceled")
                .unwrap_or(false);
            if inv.amount_paid > 0 && ours && sub_over {
                // 12.22: paid after we canceled: alert, refund in 24 hours
                // unless staff restore Team from it first.
                extra.push((
                    Effect::StaffAlert {
                        name: "paid_after_cancel".into(),
                    },
                    inv.id.clone(),
                ));
                let due = rec.clock.now() + chrono::Duration::hours(24);
                // One row per invoice: a retried event finds it and adds none.
                let item = json!({
                    "pk": REFUND_DUE_PK,
                    "sk": refund_due_sk(&row.team_id, &inv.id),
                    "due_at": due.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                    "team_id": row.team_id,
                    "invoice_id": inv.id,
                    "amount": inv.amount_paid,
                });
                if let Value::Object(item) = item {
                    let _ = rec.table.put(item, Cond::Absent).await;
                }
            } else if ours
                && inv.status.as_deref() == Some("paid")
                && inv.amount_paid > 0
                && inv.attempt_count <= 1
                && !transition.changed()
                && matches!(
                    inv.billing_reason.as_deref(),
                    Some("subscription_cycle" | "subscription_update")
                )
            {
                // A renewal (or a mid-term change) paid on its first try. A
                // payment that recovers a failed one gets `payment_recovered`
                // from its transition instead; a first payment gets
                // `subscription_started`.
                extra.push((
                    Effect::Send {
                        template: Template::PaymentReceipt,
                    },
                    inv.id.clone(),
                ));
            }
        }
        "invoice.payment_action_required" => {
            extra.push((
                Effect::Send {
                    template: Template::PaymentActionRequired,
                },
                format!("{}:{}", inv.id, inv.attempt_count.max(1)),
            ));
        }
        _ => {}
    }
    Ok(())
}
