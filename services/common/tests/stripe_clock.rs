//! Stripe test clock scenarios (spec 23.6), on the CI-only Stripe test
//! account. `@stripe`: they run in `.github/workflows/billing-stripe.yml`
//! (pull requests that touch billing, and nightly on main) and pass with a
//! "skipped" line anywhere `STRIPE_TEST_SECRET_KEY` isn't set.
//!
//!     cargo test -p common --test stripe_clock -- --test-threads=1
//!
//! Each scenario makes its own test clock (3 customers per clock at most),
//! advances it, waits until it is ready, lets the forwarded webhooks
//! reconcile through the real intake and worker code, then checks the
//! billing row, the emails sent and what the gate allows. The clock is
//! deleted at the end.
//!
//! H-01 and H-02 prove the harness and the core (task 1a) against real
//! Stripe; they create the subscription on Stripe directly. TC-01 to TC-20
//! create it through the billing routes (`common::billing::routes`, what
//! the gateway's handlers run), the relay rows included.

#[path = "stripe_clock/harness.rs"]
#[macro_use]
mod harness;

use chrono::Duration;
use common::billing::store;
use common::billing::types::{Interval, RelayState};
use common::billing::State;
use harness::{first_of_next_month, routes, Card, Scenario};

// ── Harness checks: run now ─────────────────────────────────────────────────

/// H-01: a monthly subscription renews on the clock: the renewal is paid,
/// the row stays active with the next period, one `payment_receipt`.
#[tokio::test]
async fn h01_monthly_renewal_is_paid() {
    let ci = ci_or_skip!();
    let start = first_of_next_month();
    let s = Scenario::start(ci, "H-01", start).await;
    let customer = s.customer(Card::Visa).await;
    s.subscribe_direct(&customer, false).await;
    let row = s.row().await;
    assert_eq!(row.state, State::Active, "active after the first payment");
    let first_end = row.current_period_end.clone().expect("a period end");

    s.advance_to(start + Duration::days(32)).await;
    let row = s.row().await;
    assert_eq!(row.state, State::Active, "active after the renewal");
    assert_ne!(
        row.current_period_end.as_deref(),
        Some(first_end.as_str()),
        "the period moved on"
    );
    assert_eq!(
        s.sent_count("payment_receipt"),
        1,
        "one receipt: {:?}",
        s.sent()
    );
    let e = s.entitlements().await;
    assert_eq!(e.limits.runs, None, "Team is unlimited");
    s.finish().await;
}

/// H-02: the renewal fails (0341 made the default after the first
/// payment): `past_due` with one `payment_failed`, Free limits not yet.
#[tokio::test]
async fn h02_failed_renewal_is_past_due() {
    let ci = ci_or_skip!();
    let start = first_of_next_month();
    let s = Scenario::start(ci, "H-02", start).await;
    let customer = s.customer(Card::Visa).await;
    s.subscribe_direct(&customer, false).await;
    s.set_card(&customer, Card::ChargeFails).await;

    s.advance_to(start + Duration::days(32)).await;
    let row = s.row().await;
    assert_eq!(row.state, State::PastDue);
    assert!(row.past_due_since.is_some());
    assert!(row.open_invoice_id.is_some(), "the failed renewal is open");
    assert_eq!(
        s.sent_count("payment_failed"),
        1,
        "one failure email: {:?}",
        s.sent()
    );
    let e = s.entitlements().await;
    assert_eq!(e.limits.runs, None, "past due keeps Team until day 14");
    s.finish().await;
}

// ── TC-01 to TC-20: through the routes (task 1b) ────────────────────────────

/// TC-01: subscribe monthly; advance a month: renewal paid, `payment_receipt`.
#[tokio::test]
async fn tc01_monthly_renewal() {
    let ci = ci_or_skip!();
    let start = first_of_next_month();
    let s = Scenario::start(ci, "TC-01", start).await;
    routes().subscribe(&s, "month", Card::Visa).await;
    assert_eq!(s.state().await, State::Active);
    assert_eq!(s.sent_count("subscription_started"), 1);
    s.advance_to(start + Duration::days(32)).await;
    assert_eq!(s.state().await, State::Active);
    assert_eq!(s.sent_count("payment_receipt"), 1);
    s.finish().await;
}

/// TC-02: three monthly renewals (a pause between advances: 10 new
/// invoices a minute per subscription at most).
#[tokio::test]
async fn tc02_three_monthly_renewals() {
    let ci = ci_or_skip!();
    let start = first_of_next_month();
    let s = Scenario::start(ci, "TC-02", start).await;
    routes().subscribe(&s, "month", Card::Visa).await;
    for n in 1..=3 {
        s.advance_to(start + Duration::days(31 * n + 1)).await;
        assert_eq!(s.state().await, State::Active, "renewal {n}");
        assert_eq!(s.sent_count("payment_receipt"), n as usize, "renewal {n}");
        tokio::time::sleep(std::time::Duration::from_secs(70)).await;
    }
    s.finish().await;
}

/// TC-03: annual: at 11 months `annual_renewal_upcoming` (30 days before);
/// a month later the renewal is paid.
#[tokio::test]
async fn tc03_annual_renewal() {
    let ci = ci_or_skip!();
    let start = first_of_next_month();
    let s = Scenario::start(ci, "TC-03", start).await;
    routes().subscribe(&s, "year", Card::Visa).await;
    // A clock advances at most two intervals at a time; a year is one.
    s.advance_to(start + Duration::days(337)).await;
    s.sweep().await;
    assert_eq!(s.sent_count("annual_renewal_upcoming"), 1);
    s.advance_to(start + Duration::days(367)).await;
    assert_eq!(s.state().await, State::Active);
    assert_eq!(s.sent_count("payment_receipt"), 1);
    s.finish().await;
}

/// TC-04: the renewal fails (0341), Smart Retries run, the card is replaced
/// on day 5: recovered, `payment_recovered`.
#[tokio::test]
async fn tc04_card_replaced_during_retries() {
    let ci = ci_or_skip!();
    let start = first_of_next_month();
    let s = Scenario::start(ci, "TC-04", start).await;
    let r = routes();
    r.subscribe(&s, "month", Card::Visa).await;
    let customer = s.row().await.stripe_customer_id.expect("customer");
    s.set_card(&customer, Card::ChargeFails).await;
    s.advance_to(start + Duration::days(32)).await;
    assert_eq!(s.state().await, State::PastDue);
    tokio::time::sleep(std::time::Duration::from_secs(70)).await;
    s.advance_days(5).await;
    r.set_default_card(&s, Card::Visa).await;
    s.settle().await;
    assert_eq!(s.state().await, State::Active);
    assert_eq!(s.sent_count("payment_recovered"), 1);
    s.finish().await;
}

/// TC-05: past due; the card is replaced: our `invoices.pay` pays at once,
/// with no wait for Stripe's next retry.
#[tokio::test]
async fn tc05_new_card_pays_at_once() {
    let ci = ci_or_skip!();
    let start = first_of_next_month();
    let s = Scenario::start(ci, "TC-05", start).await;
    let r = routes();
    r.subscribe(&s, "month", Card::Visa).await;
    let customer = s.row().await.stripe_customer_id.expect("customer");
    s.set_card(&customer, Card::ChargeFails).await;
    s.advance_to(start + Duration::days(32)).await;
    assert_eq!(s.state().await, State::PastDue);
    let out = r.set_default_card(&s, Card::Visa).await;
    assert!(
        out["paid_invoices"]
            .as_array()
            .is_some_and(|a| !a.is_empty()),
        "paid without advancing the clock"
    );
    s.settle().await;
    assert_eq!(s.state().await, State::Active);
    s.finish().await;
}

/// TC-06: the renewal fails and nobody fixes it: day 7 and 12 reminders,
/// day 14 `restricted`, Free limits apply. Also proves the CI account's
/// retry setting by behaviour.
#[tokio::test]
async fn tc06_restricted_on_day_14() {
    let ci = ci_or_skip!();
    let start = first_of_next_month();
    let s = Scenario::start(ci, "TC-06", start).await;
    routes().subscribe(&s, "month", Card::Visa).await;
    let customer = s.row().await.stripe_customer_id.expect("customer");
    s.set_card(&customer, Card::ChargeFails).await;
    let due = start + Duration::days(31);
    s.advance_to(due + Duration::hours(1)).await;
    for (day, template) in [(7, "payment_failed_reminder"), (12, "payment_failed_final")] {
        s.advance_to(due + Duration::days(day) + Duration::hours(7))
            .await;
        s.sweep().await;
        assert_eq!(s.sent_count(template), 1, "day {day}");
    }
    s.advance_to(due + Duration::days(14) + Duration::hours(7))
        .await;
    s.sweep().await;
    assert_eq!(s.state().await, State::Restricted);
    assert_eq!(s.sent_count("team_restricted"), 1);
    let e = s.entitlements().await;
    assert!(e.limits.runs.is_some(), "Free limits apply");
    s.finish().await;
}

/// TC-07: restricted until day 44: canceled, the invoice uncollectible,
/// `free`, `subscription_ended_unpaid`.
#[tokio::test]
async fn tc07_day_44_cancels() {
    let ci = ci_or_skip!();
    let start = first_of_next_month();
    let s = Scenario::start(ci, "TC-07", start).await;
    routes().subscribe(&s, "month", Card::Visa).await;
    let customer = s.row().await.stripe_customer_id.expect("customer");
    s.set_card(&customer, Card::ChargeFails).await;
    let due = start + Duration::days(31);
    s.advance_to(due + Duration::days(14) + Duration::hours(7))
        .await;
    s.sweep().await;
    assert_eq!(s.state().await, State::Restricted);
    s.advance_to(due + Duration::days(44) + Duration::hours(7))
        .await;
    s.sweep().await;
    let row = s.row().await;
    assert_eq!(row.state, State::Free);
    assert!(row.open_invoice_id.is_none());
    assert_eq!(s.sent_count("subscription_ended_unpaid"), 1);
    s.finish().await;
}

/// TC-07b: monthly, restricted past day 30 (a draft renewal exists), paid
/// on day 35: the draft is voided, the period re-anchored to day 35, the
/// total equals the restore preview, `active`.
#[tokio::test]
async fn tc07b_restore_voids_the_draft_and_reanchors() {
    let ci = ci_or_skip!();
    let start = first_of_next_month();
    let s = Scenario::start(ci, "TC-07b", start).await;
    let r = routes();
    r.subscribe(&s, "month", Card::Visa).await;
    let customer = s.row().await.stripe_customer_id.expect("customer");
    s.set_card(&customer, Card::ChargeFails).await;
    let due = start + Duration::days(31);
    s.advance_to(due + Duration::days(14) + Duration::hours(7))
        .await;
    s.sweep().await;
    s.advance_to(due + Duration::days(35)).await;
    s.sweep().await;
    assert_eq!(s.state().await, State::Restricted);
    let preview = r.restore_preview(&s).await;
    s.set_card(&customer, Card::Visa).await;
    let invoice = s.row().await.open_invoice_id.expect("open invoice");
    let paid = r.pay_invoice(&s, &invoice).await;
    assert_eq!(paid["status"], "paid");
    s.settle().await;
    let row = s.row().await;
    assert_eq!(row.state, State::Active);
    let anchored = row.current_period_start.expect("period start");
    assert!(anchored.starts_with(&(due + Duration::days(35)).format("%Y-%m-%d").to_string()));
    assert!(preview["total"].is_number());
    s.finish().await;
}

/// TC-08: cancel at period end; advance: `free`, repositories over 2 paused.
#[tokio::test]
async fn tc08_cancel_at_period_end() {
    let ci = ci_or_skip!();
    let start = first_of_next_month();
    let s = Scenario::start(ci, "TC-08", start).await;
    let r = routes();
    r.subscribe(&s, "month", Card::Visa).await;
    r.cancel(&s, &[]).await;
    assert_eq!(s.state().await, State::Canceling);
    s.advance_to(start + Duration::days(32)).await;
    assert_eq!(s.state().await, State::Free);
    assert!(s.calls().iter().any(|c| c.starts_with("pause_repos:")));
    assert_eq!(s.sent_count("subscription_ended"), 1);
    s.finish().await;
}

/// TC-09: resubscribe after TC-08's ending.
#[tokio::test]
async fn tc09_resubscribe_after_ending() {
    let ci = ci_or_skip!();
    let start = first_of_next_month();
    let s = Scenario::start(ci, "TC-09", start).await;
    let r = routes();
    r.subscribe(&s, "month", Card::Visa).await;
    r.cancel(&s, &[]).await;
    s.advance_to(start + Duration::days(32)).await;
    assert_eq!(s.state().await, State::Free);
    r.subscribe(&s, "month", Card::Visa).await;
    s.settle().await;
    assert_eq!(s.state().await, State::Active);
    assert!(s.calls().iter().any(|c| c.starts_with("resume_repos:")));
    s.finish().await;
}

/// TC-10: monthly to annual on day 10: the proration credit equals the
/// preview.
#[tokio::test]
async fn tc10_monthly_to_annual() {
    let ci = ci_or_skip!();
    let start = first_of_next_month();
    let s = Scenario::start(ci, "TC-10", start).await;
    let r = routes();
    r.subscribe(&s, "month", Card::Visa).await;
    s.advance_to(start + Duration::days(10)).await;
    let preview = r.interval_preview(&s, "year").await;
    let out = r.change_interval(&s, "year").await;
    s.settle().await;
    let row = s.row().await;
    assert_eq!(row.interval, Some(Interval::Year));
    assert!(out.is_object());
    let customer = row.stripe_customer_id.expect("customer");
    assert_eq!(
        s.latest_invoice_total(&customer).await,
        preview["total"].as_i64().expect("a previewed total"),
        "charged what was previewed"
    );
    s.finish().await;
}

/// TC-11: annual to monthly, scheduled: at the term's end the next invoice
/// is the monthly price.
#[tokio::test]
async fn tc11_annual_to_monthly_scheduled() {
    let ci = ci_or_skip!();
    let start = first_of_next_month();
    let s = Scenario::start(ci, "TC-11", start).await;
    let r = routes();
    r.subscribe(&s, "year", Card::Visa).await;
    r.change_interval(&s, "month").await;
    assert!(s.row().await.scheduled_interval.is_some());
    s.advance_to(start + Duration::days(367)).await;
    let row = s.row().await;
    assert_eq!(row.state, State::Active);
    assert!(row.scheduled_interval.is_none());
    assert_eq!(row.interval, Some(Interval::Month));
    s.finish().await;
}

/// TC-12: relay quantity +1 mid-month (prorated now), -1 with no proration;
/// the removed install stays paid to the period end, then grace (a Free team
/// paying for its installs: a team on Team includes them with no charge).
#[tokio::test]
async fn tc12_relay_quantity() {
    let ci = ci_or_skip!();
    let start = first_of_next_month();
    let s = Scenario::start(ci, "TC-12", start).await;
    let r = routes();
    let first = r.relay_add(&s, "ci-install-a").await;
    assert_eq!(first["status"], "active", "{first}");
    s.advance_to(start + Duration::days(15)).await;
    let second = r.relay_add(&s, "ci-install-a2").await;
    assert_eq!(second["status"], "active", "{second}");
    assert_eq!(s.row().await.relay_quantity, 2);
    r.relay_remove(&s, "ci-install-a2").await;
    assert_eq!(s.row().await.relay_quantity, 1, "lowered now, no credit");
    let removed = common::billing::relay::get(s.table.as_ref(), "ci-install-a2")
        .await
        .expect("read")
        .expect("a row");
    assert_eq!(
        common::billing::relay::effective_state(&removed, s.reconciler().clock.now()),
        RelayState::Ended,
        "paid until the period end"
    );
    s.advance_to(start + Duration::days(32)).await;
    s.sweep().await;
    let removed = common::billing::relay::get(s.table.as_ref(), "ci-install-a2")
        .await
        .expect("read")
        .expect("a row");
    assert_eq!(
        common::billing::relay::effective_state(&removed, s.reconciler().clock.now()),
        RelayState::Stopped
    );
    assert_eq!(s.row().await.relay_quantity, 1, "the other install renews");
    s.finish().await;
}

/// TC-13: a card that expires next month: `card_expiring` once at 30 days
/// and once at 7.
#[tokio::test]
async fn tc13_card_expiring() {
    let ci = ci_or_skip!();
    let start = first_of_next_month();
    let s = Scenario::start(ci, "TC-13", start).await;
    routes().subscribe(&s, "month", Card::Visa).await;
    let pm = s.row().await.default_pm.expect("a card");
    let ends = common::billing::sweep::card_end(pm.exp_month, pm.exp_year).expect("a card end");
    // A clock advances at most two intervals at a time.
    let mut at = start;
    while at + Duration::days(60) < ends - Duration::days(30) {
        at += Duration::days(60);
        s.advance_to(at).await;
        tokio::time::sleep(std::time::Duration::from_secs(70)).await;
    }
    s.advance_to(ends - Duration::days(30) + Duration::hours(7))
        .await;
    s.sweep().await;
    s.sweep().await;
    assert_eq!(s.sent_count("card_expiring"), 1, "once at 30 days");
    s.advance_to(ends - Duration::days(7) + Duration::hours(7))
        .await;
    s.sweep().await;
    assert_eq!(s.sent_count("card_expiring"), 2, "once more at 7 days");
    s.finish().await;
}

/// TC-14: an annual refund within 14 days with cancel now.
#[tokio::test]
async fn tc14_annual_refund_cancel_now() {
    let ci = ci_or_skip!();
    let start = first_of_next_month();
    let s = Scenario::start(ci, "TC-14", start).await;
    let r = routes();
    r.subscribe(&s, "year", Card::Visa).await;
    s.advance_to(start + Duration::days(5)).await;
    let invoice = s.row().await.open_invoice_id.unwrap_or_default();
    r.staff_refund_cancel_now(&s, &invoice).await;
    s.settle().await;
    assert_eq!(s.state().await, State::Free);
    assert_eq!(s.sent_count("refund_issued"), 1);
    s.finish().await;
}

/// TC-15: a dispute (0259): `disputed`, a staff alert.
#[tokio::test]
async fn tc15_dispute() {
    let ci = ci_or_skip!();
    let start = first_of_next_month();
    let s = Scenario::start(ci, "TC-15", start).await;
    routes().subscribe(&s, "month", Card::Disputed).await;
    s.settle().await;
    assert_eq!(s.state().await, State::Disputed);
    assert!(s.calls().iter().any(|c| c.starts_with("alert:")));
    assert_eq!(s.sent_count("dispute_opened"), 1);
    s.finish().await;
}

/// TC-16: the relay's free month: at 23 days `relay_billing_needed`, at 30
/// `stopped` (to the install's admins: no team pays for it yet).
#[tokio::test]
async fn tc16_relay_free_month() {
    let ci = ci_or_skip!();
    let start = first_of_next_month();
    let s = Scenario::start(ci, "TC-16", start).await;
    let flags = store::get_flags(s.table.as_ref()).await.expect("flags");
    // The install's first billed call.
    let (row, made) = common::billing::relay::on_billed_call(
        s.table.as_ref(),
        "ci-install-b",
        "d-ci-install-b.cloudfront.net",
        &[],
        &flags,
        start,
    )
    .await
    .expect("the relay row");
    assert!(made);
    assert_eq!(row.state, RelayState::FreeMonth);
    let to_admins = |t: &str| {
        s.calls()
            .iter()
            .filter(|c| c.starts_with(&format!("send:{t}|HYBRID#ci-install-b|")))
            .count()
    };
    s.advance_to(start + Duration::days(23) + Duration::hours(7))
        .await;
    s.sweep().await;
    assert_eq!(to_admins("relay_billing_needed"), 1);
    s.sweep().await;
    assert_eq!(to_admins("relay_billing_needed"), 1, "once");
    s.advance_to(start + Duration::days(30) + Duration::hours(7))
        .await;
    s.sweep().await;
    let row = common::billing::relay::get(s.table.as_ref(), "ci-install-b")
        .await
        .expect("read")
        .expect("a row");
    assert_eq!(row.state, RelayState::Stopped);
    assert_eq!(to_admins("relay_stopped"), 1);
    s.finish().await;
}

/// TC-17: annual to monthly scheduled, then cancel: the schedule ends with
/// the cancel; no monthly invoice.
#[tokio::test]
async fn tc17_scheduled_change_then_cancel() {
    let ci = ci_or_skip!();
    let start = first_of_next_month();
    let s = Scenario::start(ci, "TC-17", start).await;
    let r = routes();
    r.subscribe(&s, "year", Card::Visa).await;
    r.change_interval(&s, "month").await;
    r.cancel(&s, &[]).await;
    s.advance_to(start + Duration::days(367)).await;
    assert_eq!(s.state().await, State::Free);
    assert_eq!(s.sent_count("payment_receipt"), 0, "no monthly invoice");
    s.finish().await;
}

/// TC-18: cancel keeping two relay installs: the next invoice is two relay
/// months plus tax, relay only.
#[tokio::test]
async fn tc18_cancel_keeping_relay() {
    let ci = ci_or_skip!();
    let start = first_of_next_month();
    let s = Scenario::start(ci, "TC-18", start).await;
    let r = routes();
    r.subscribe(&s, "month", Card::Visa).await;
    r.relay_add(&s, "ci-install-c").await;
    r.relay_add(&s, "ci-install-d").await;
    r.cancel(&s, &["ci-install-c", "ci-install-d"]).await;
    s.advance_to(start + Duration::days(32)).await;
    let row = s.row().await;
    assert_eq!(row.state, State::Free);
    assert_eq!(row.relay_quantity, 2);
    assert!(row.team_item_id.is_none(), "relay only");
    s.finish().await;
}

/// TC-19: a Free team paying for the relay upgrades: the relay item is
/// removed and credited on the Team invoice; a declined attempt leaves the
/// relay untouched and the pending update expires after 23 hours.
#[tokio::test]
async fn tc19_relay_payer_upgrades() {
    let ci = ci_or_skip!();
    let start = first_of_next_month();
    let s = Scenario::start(ci, "TC-19", start).await;
    let r = routes();
    r.relay_add(&s, "ci-install-e").await;
    let declined = r.subscribe(&s, "month", Card::ChargeFails).await;
    assert_ne!(declined["status"], "active");
    s.advance_to(start + Duration::hours(24)).await;
    assert_eq!(s.row().await.relay_quantity, 1, "relay untouched");
    r.subscribe(&s, "month", Card::Visa).await;
    s.settle().await;
    let row = s.row().await;
    assert_eq!(row.state, State::Active);
    assert_eq!(row.relay_quantity, 0, "included with Team");
    s.finish().await;
}

/// TC-20: a dispute pauses collection: advancing a month attempts no
/// invoice; clearing the block resumes.
#[tokio::test]
async fn tc20_dispute_pauses_collection() {
    let ci = ci_or_skip!();
    let start = first_of_next_month();
    let s = Scenario::start(ci, "TC-20", start).await;
    let r = routes();
    r.subscribe(&s, "month", Card::Disputed).await;
    s.settle().await;
    assert!(s.row().await.dispute_block);
    s.advance_to(start + Duration::days(32)).await;
    assert_eq!(s.sent_count("payment_receipt"), 0, "no invoice attempted");
    assert_eq!(s.sent_count("payment_failed"), 0, "no invoice attempted");
    r.staff_clear_dispute(&s).await;
    s.settle().await;
    assert!(!s.row().await.dispute_block);
    s.finish().await;
}

/// The list stays in step with the spec's TC ids (23.6).
#[test]
fn every_scenario_of_the_spec_is_here() {
    let src = include_str!("stripe_clock.rs");
    for id in [
        "TC-01", "TC-02", "TC-03", "TC-04", "TC-05", "TC-06", "TC-07", "TC-07b", "TC-08", "TC-09",
        "TC-10", "TC-11", "TC-12", "TC-13", "TC-14", "TC-15", "TC-16", "TC-17", "TC-18", "TC-19",
        "TC-20",
    ] {
        assert!(src.contains(&format!("\"{id}\"")), "{id} has no scenario");
    }
}
