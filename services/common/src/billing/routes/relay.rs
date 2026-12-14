//! The relay's paying routes without HTTP (spec 15.2, 12.10): adding an
//! install to the team's billing, confirming its payment, and stopping it.
//! The gateway wraps them (`routes::hybrid_billing`); the clock suite calls
//! them directly. The link page (which team pays) is the gateway's: it reads
//! the hybrid install records.

use serde_json::json;

use super::ctx::{ok, release_lease, take_lease, Caller, Ctx, Reply};
use super::error::ApiError;
use super::team::{
    add_tax_id, audit, check_address, effects, ensure_customer, manage_only, needs_vat,
    note_attempt, reconcile, set_details, vat_gate, vat_required,
};
use crate::billing::api::{
    PreviewResponse, RelayPreviewRequest, RelayPreviewResponse, RelaySubscribeRequest, Then,
};
use crate::billing::relay::{self, RelayBill, RelayCharge, StopPaying};
use crate::billing::stripe::{IdemKey, Params, StripeError};
use crate::billing::types::{Interval, RelayState, State};

/// The install, when the caller's team is the one linked to pay for it.
async fn linked(ctx: &Ctx, team: &str, install: &str) -> Result<RelayBill, ApiError> {
    relay::get(ctx.table.as_ref(), install)
        .await?
        .filter(|r| r.billing_team.as_deref() == Some(team))
        .ok_or_else(|| {
            ApiError::new(
                404,
                "link_first",
                "Link this install to the team first, from the install's Hybrid settings.",
            )
        })
}

fn install_body(row: Option<&RelayBill>, ctx: &Ctx) -> serde_json::Value {
    match row {
        Some(r) => json!({
            "install_id": r.install(),
            "state": relay::effective_state(r, ctx.now()),
            "paid_until": r.paid_until,
            "grace_until": r.grace_until,
            "checkout_pending": r.checkout_pending,
        }),
        None => serde_json::Value::Null,
    }
}

/// The Stripe preview params for adding one install: on the team's live
/// subscription, the relay item one more (or a new one), prorated and
/// charged now as the subscribe does; with none, a relay-only subscription.
/// The team's customer when it has one, else the address and tax id given.
pub fn preview_params(
    row: &crate::billing::types::BillingRow,
    relay_price: &str,
    req: &RelayPreviewRequest,
) -> Params {
    let mut p = Params::new().add("automatic_tax[enabled]", "true");
    let live = row.stripe_subscription_id.as_deref().filter(|_| {
        !matches!(
            row.subscription_status.as_deref(),
            Some("canceled" | "incomplete_expired") | None
        )
    });
    match (live, row.relay_item_id.as_deref()) {
        (Some(sub), Some(item)) => {
            p = p
                .add("subscription", sub)
                .add("subscription_details[items][0][id]", item)
                .add(
                    "subscription_details[items][0][quantity]",
                    (row.relay_quantity + 1).to_string(),
                )
                .add("subscription_details[proration_behavior]", "always_invoice");
        }
        (Some(sub), None) => {
            p = p
                .add("subscription", sub)
                .add("subscription_details[items][0][price]", relay_price)
                .add("subscription_details[items][0][quantity]", "1")
                .add("subscription_details[proration_behavior]", "always_invoice");
        }
        (None, _) => {
            p = p
                .add("subscription_details[items][0][price]", relay_price)
                .add("subscription_details[items][0][quantity]", "1");
        }
    }
    if let Some(cus) = row.stripe_customer_id.as_deref() {
        p = p.add("customer", cus);
    } else {
        if let Some(a) = req.address.as_ref() {
            p = super::team::address_params(p, "customer_details[address]", a);
        }
        if let Some(t) = req.tax_id.as_ref() {
            p = p
                .add("customer_details[tax_ids][0][type]", t.kind.clone())
                .add("customer_details[tax_ids][0][value]", t.value.clone());
        }
    }
    p
}

/// The team's live subscription's schedule, when it has one (expanded).
async fn live_schedule(
    ctx: &Ctx,
    row: &crate::billing::types::BillingRow,
) -> Result<Option<crate::billing::stripe::Schedule>, ApiError> {
    let Some(sub) = row.stripe_subscription_id.as_deref().filter(|_| {
        !matches!(
            row.subscription_status.as_deref(),
            Some("canceled" | "incomplete_expired") | None
        )
    }) else {
        return Ok(None);
    };
    let c = ctx.stripe.team(row)?;
    Ok(c.retrieve_subscription(sub)
        .await?
        .schedule
        .and_then(|s| s.object().cloned()))
}

/// `POST /api/relay/preview`: the exact total of adding this install today,
/// tax included (`invoices.create_preview`, no idempotency key: a read), so
/// the relay checkout shows it before the person pays. A team whose plan
/// includes the relay, and an internal team, get `included` with no Stripe
/// call.
pub async fn preview(
    ctx: &Ctx,
    caller: &Caller,
    req: &RelayPreviewRequest,
) -> Result<RelayPreviewResponse, ApiError> {
    caller.must_manage()?;
    let team = caller.team.as_str();
    let install_row = linked(ctx, team, &req.install_id).await?;
    if let Some(why) = relay::subscribe_refusal(&install_row, ctx.now()) {
        return Err(ApiError::new(409, "relay_already_paid", why));
    }
    let row = ctx.row(team).await?;
    let relay_price = ctx.relay_price(req.interval).to_string();
    let then_amount = || async {
        ctx.price(&relay_price)
            .await
            .map(|p| p.unit_amount.unwrap_or(0))
    };
    if row.internal || relay::team_includes(row.state) {
        return Ok(RelayPreviewResponse {
            included: true,
            preview: PreviewResponse {
                subtotal: 0,
                tax: 0,
                total: 0,
                tax_note: None,
                lines: vec![],
                today: 0,
                then: Then {
                    amount: 0,
                    every: req.interval,
                },
            },
        });
    }
    manage_only(&row)?;
    // A schedule holds the subscription's steps (12.0): the subscribe adds
    // the install to every step, at the interval of the step it is in, so
    // the preview shows that same change.
    if let Some(sched) = live_schedule(ctx, &row).await? {
        let prices = relay_prices(ctx);
        let yearly = relay::schedule_yearly(&sched, prices, ctx.now().timestamp());
        let (interval, price) = if yearly {
            (Interval::Year, prices.relay_year)
        } else {
            (Interval::Month, prices.relay_month)
        };
        let Some(p) = relay::schedule_preview_params(&sched, prices, 1) else {
            return Err(ApiError::new(
                409,
                "schedule_pending",
                "This team's plan has a change waiting for the end of its period. Add the relay after it, or ask support.",
            ));
        };
        let p = p.add(
            "customer",
            row.stripe_customer_id.clone().unwrap_or_default(),
        );
        let v = super::team::create_preview(ctx, &row, p).await?;
        let then = Then {
            amount: ctx.price(price).await?.unit_amount.unwrap_or(0),
            every: interval,
        };
        return Ok(RelayPreviewResponse {
            included: false,
            preview: super::team::preview_from(&v, then),
        });
    }
    let p = preview_params(&row, &relay_price, req);
    let v = super::team::create_preview(ctx, &row, p).await?;
    let then = Then {
        amount: then_amount().await?,
        every: req.interval,
    };
    Ok(RelayPreviewResponse {
        included: false,
        preview: super::team::preview_from(&v, then),
    })
}

/// `POST /api/relay/subscribe`: like `/api/billing/subscribe`, for one
/// install. A team on Team (or internal) includes it with no Stripe call.
/// A Free team: the relay item goes on its subscription (prorated, charged
/// now), or a relay-only subscription is made, its total checked first.
/// Answers `{status: "active"}`, `{status: "requires_confirmation",
/// client_secret, kind: "payment"}`, or 409 `total_changed`.
pub async fn subscribe(
    ctx: &Ctx,
    caller: &Caller,
    client_key: &str,
    req: &RelaySubscribeRequest,
    payment_method: Option<&str>,
    clock: Option<&str>,
) -> Result<Reply, ApiError> {
    caller.must_manage()?;
    let team = caller.team.as_str();
    let install_row = linked(ctx, team, &req.install_id).await?;
    // Already paid, included, owed or free for good: never a second charge.
    if let Some(why) = relay::subscribe_refusal(&install_row, ctx.now()) {
        return Err(ApiError::new(409, "relay_already_paid", why));
    }
    let row = ctx.row(team).await?;
    if row.internal || relay::team_includes(row.state) {
        relay::set_state(
            ctx.table.as_ref(),
            ctx.effects.as_ref(),
            &req.install_id,
            RelayState::Included,
            ctx.now(),
        )
        .await?;
        return ok(json!({ "status": "active" }));
    }
    if row.dispute_block {
        return Err(ApiError::dispute_block());
    }
    if matches!(row.state, State::Restricted | State::CheckoutPending) {
        return Err(ApiError::wrong_state(
            "Finish the team's own payment first, then add the relay.",
        ));
    }
    manage_only(&row)?;
    let country = check_address(&req.address)?;
    if needs_vat(&country) && req.tax_id.is_none() && row.tax_ids.is_empty() {
        return Err(vat_required());
    }
    note_attempt(ctx, team).await?;
    take_lease(ctx, team, caller, client_key).await?;
    let out = subscribe_leased(ctx, caller, client_key, req, payment_method, clock).await;
    release_lease(ctx, team, Some(client_key)).await;
    let out = out?;
    reconcile(ctx, team, "relay_subscribe").await?;
    relay::settle_checkout(
        ctx.table.as_ref(),
        ctx.effects.as_ref(),
        &req.install_id,
        ctx.now(),
    )
    .await?;
    effects(ctx, team, vec![audit("relay_install_linked", client_key)]).await;
    ok(out)
}

fn relay_prices(ctx: &Ctx) -> relay::RelayPrices<'_> {
    relay::RelayPrices {
        relay_month: &ctx.prices.relay_month,
        relay_year: &ctx.prices.relay_year,
        team_year: &ctx.prices.team_year,
    }
}

async fn subscribe_leased(
    ctx: &Ctx,
    caller: &Caller,
    client_key: &str,
    req: &RelaySubscribeRequest,
    payment_method: Option<&str>,
    clock: Option<&str>,
) -> Result<serde_json::Value, ApiError> {
    let team = caller.team.as_str();
    let row = ensure_customer(ctx, team, clock).await?;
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
    if needs_vat(req.address.country.as_deref().unwrap_or("")) {
        vat_gate(ctx, &row).await?;
    }
    // The row as reconciled now (its subscription and relay item).
    reconcile(ctx, team, "relay_subscribe").await?;
    let row = ctx.row(team).await?;
    let c = ctx.stripe.team(&row)?;
    let customer = row.stripe_customer_id.clone().unwrap_or_default();
    let charged = relay::charge_install(
        &c,
        &row,
        &customer,
        ctx.relay_price(req.interval),
        req.interval,
        &req.install_id,
        Some(req.expected_total),
        payment_method,
        client_key,
    )
    .await;
    // A schedule holds the subscription's later steps (12.0): the install
    // is added to every step instead, charged now.
    let charged = match charged {
        Err(StripeError::Decode(m)) if m == "schedule_pending" => {
            let sub = row.stripe_subscription_id.clone().unwrap_or_default();
            match relay::change_on_schedule(
                &c,
                team,
                &sub,
                relay_prices(ctx),
                &req.install_id,
                1,
                client_key,
                relay::ScheduleCharge {
                    expected_total: Some(req.expected_total),
                    payment_method,
                },
            )
            .await
            {
                Ok(Some(charge)) => Ok(charge),
                Ok(None) => Err(StripeError::Decode("schedule_pending".into())),
                Err(e) => Err(e),
            }
        }
        other => other,
    };
    match charged {
        Err(StripeError::Decode(m)) if m == "schedule_pending" => Err(ApiError::new(
            409,
            "schedule_pending",
            "This team's plan has a change waiting for the end of its period. Add the relay after it, or ask support.",
        )),
        Err(e) => Err(e.into()),
        Ok(RelayCharge::TotalChanged { total }) => Err(ApiError::new(
            409,
            "total_changed",
            format!(
                "The total changed to ${}.{:02} because of your address. Check it and pay again.",
                total / 100,
                total % 100
            ),
        )
        .with(json!({ "total": total }))),
        Ok(RelayCharge::Confirm { client_secret }) => Ok(json!({
            "status": "requires_confirmation",
            "client_secret": client_secret,
            "kind": "payment",
        })),
        Ok(RelayCharge::Paid) => Ok(json!({ "status": "active" })),
    }
}

/// `POST /api/relay/subscribe/confirm` `{install_id}`: after the client
/// confirmed the payment; reconciles and answers the install's relay.
pub async fn confirm(ctx: &Ctx, caller: &Caller, install: &str) -> Result<Reply, ApiError> {
    caller.must_manage()?;
    let team = caller.team.as_str();
    linked(ctx, team, install).await?;
    reconcile(ctx, team, "relay_confirm").await?;
    let row = relay::settle_checkout(ctx.table.as_ref(), ctx.effects.as_ref(), install, ctx.now())
        .await?;
    ok(install_body(row.as_ref(), ctx))
}

/// `DELETE /api/relay/installs/{install}`: stop paying for an install
/// (8.6, 12.0, 12.10). Paid: the relay item's quantity drops now with no
/// proration (or a relay-only subscription ends at its period end) and the
/// install stays paid until then, then 30 days of grace. Included: 30 days
/// of grace from now.
pub async fn remove(
    ctx: &Ctx,
    caller: &Caller,
    client_key: &str,
    install: &str,
) -> Result<Reply, ApiError> {
    caller.must_manage()?;
    let team = caller.team.as_str();
    linked(ctx, team, install).await?;
    // One quantity change at a time (the checkout lease, 12.1): two removes
    // at once would both read the same quantity.
    take_lease(ctx, team, caller, client_key).await?;
    let out = remove_leased(ctx, team, client_key, install).await;
    release_lease(ctx, team, Some(client_key)).await;
    let out = out?;
    reconcile(ctx, team, "relay_remove").await?;
    effects(ctx, team, vec![audit("relay_install_removed", client_key)]).await;
    ok(install_body(out.as_ref(), ctx))
}

async fn remove_leased(
    ctx: &Ctx,
    team: &str,
    client_key: &str,
    install: &str,
) -> Result<Option<RelayBill>, ApiError> {
    // Read under the lease: the quantity and the install as they are now.
    let relay_row = linked(ctx, team, install).await?;
    reconcile(ctx, team, "relay_remove").await?;
    let row = ctx.row(team).await?;
    let change = relay::stop_paying_change(&row, &relay_row);
    if change != StopPaying::Nothing {
        let c = ctx.stripe.team(&row)?;
        if let Some(sub) = row.stripe_subscription_id.as_deref() {
            if c.retrieve_subscription(sub).await?.schedule.is_some() {
                // A schedule holds the later steps (12.0): one install fewer
                // in every step, no credit; the install stays paid to the
                // period's end like any removal.
                if relay::change_on_schedule(
                    &c,
                    team,
                    sub,
                    relay_prices(ctx),
                    install,
                    -1,
                    client_key,
                    relay::ScheduleCharge::default(),
                )
                .await?
                .is_none()
                {
                    return Err(ApiError::new(
                        409,
                        "schedule_pending",
                        "This team's plan has a change waiting for the end of its period. Stop the relay after it, or ask support.",
                    ));
                }
                let period_end = row.current_period_end.clone();
                return Ok(relay::stop_paying(
                    ctx.table.as_ref(),
                    install,
                    period_end.as_deref(),
                    ctx.now(),
                )
                .await?);
            }
        }
        match &change {
            StopPaying::Quantity { item, quantity: 0 } => {
                c.delete_subscription_item(item, Params::new().add("proration_behavior", "none"))
                    .await?;
            }
            StopPaying::Quantity { item, quantity } => {
                let p = Params::new()
                    .add("quantity", quantity.to_string())
                    .add("proration_behavior", "none");
                let key = IdemKey::client("relay_remove", team, client_key, &p);
                c.update_subscription_item(item, p, key).await?;
            }
            StopPaying::CancelAtPeriodEnd { subscription } => {
                let p = Params::new().add("cancel_at_period_end", "true");
                let key = IdemKey::client("relay_remove", team, client_key, &p);
                c.update_subscription(subscription, p, key).await?;
            }
            StopPaying::Nothing => {}
        }
    }
    Ok(relay::stop_paying(
        ctx.table.as_ref(),
        install,
        row.current_period_end.as_deref(),
        ctx.now(),
    )
    .await?)
}
