//! Webhook replays (spec 23.2), the reconciler's outbox under crashes, and
//! the sweep, end to end in memory: a signed delivery goes through the
//! webhook, the worker queue, the reconciler (reading the fake Stripe) and
//! the outbox, and the tests read the row and the effects.
//!
//! The fixtures (`../fixtures/*.json`) are events in the pinned API
//! version's shapes with `_TEST_` ids. Each event's `data.object` is what
//! Stripe sent; the reconciler never reads it, it reads the fake's current
//! objects (`world.json`, changed per test).

use std::sync::Arc;
use std::time::Instant;

use serde_json::{json, Value};

use super::effects::Recording;
use super::events;
use super::reconcile::{FixedClock, Reason, Reconciler};
use super::store::{self, row_to_item, Cond, Memory, Table};
use super::stripe::{test_key, Client, Fake, Method, Response, Sleep};
use super::sweep;
use super::types::{BillingRow, EventStatus, State, EVENT_PK_PREFIX, EVENT_SK};
use super::webhook::{sign, Intake, MemoryQueue};

const TEAM: &str = "TEAM#acme";
const NOW: &str = "2026-12-11T12:00:00Z";

macro_rules! fixture {
    ($name:literal) => {
        serde_json::from_str::<Value>(include_str!(concat!("../fixtures/", $name, ".json")))
            .expect("fixture reads")
    };
}

fn world(name: &str) -> Value {
    let w: Value = serde_json::from_str(include_str!("../fixtures/world.json")).unwrap();
    w[name].clone()
}

struct NoSleep;
#[async_trait::async_trait]
impl Sleep for NoSleep {
    async fn sleep(&self, _d: std::time::Duration) {}
}

fn secret() -> String {
    format!("{}{}", "whsec_", "test_only_signing_value")
}

struct World {
    table: Arc<Memory>,
    fake: Arc<Fake>,
    queue: Arc<MemoryQueue>,
    fx: Arc<Recording>,
    clock: Arc<FixedClock>,
    rec: Reconciler,
    intake: Intake,
}

impl World {
    async fn new(state: State) -> World {
        Self::with_fake(state, Fake::new()).await
    }

    async fn with_fake(state: State, fake: Fake) -> World {
        let table = Arc::new(Memory::new());
        let fake = Arc::new(fake);
        let queue = Arc::new(MemoryQueue::default());
        let fx = Arc::new(Recording::new());
        let clock = Arc::new(FixedClock::at(NOW));
        let stripe = Client::new(fake.clone(), test_key()).with_sleep(Arc::new(NoSleep));
        let rec = Reconciler {
            table: table.clone(),
            stripe: stripe.clone(),
            prices: super::derive::tests::prices(),
            effects: fx.clone(),
            clock: clock.clone(),
        };
        let intake = Intake {
            table: table.clone(),
            stripe,
            secrets: vec![secret()],
            mode: super::types::StripeMode::Test,
            queue: queue.clone(),
            effects: fx.clone(),
        };
        let mut row = BillingRow::free(TEAM);
        row.state = state;
        row.plan = state.plan();
        row.internal = state == State::Internal;
        row.version = 1;
        if state != State::Internal {
            row.stripe_customer_id = Some("cus_TEST_ACME".into());
            row.stripe_subscription_id = Some("sub_TEST_ACME".into());
            row.stripe_mode = Some(super::types::StripeMode::Test);
        }
        let mut item = row_to_item(&row);
        if state == State::Internal {
            // An internal team never has a customer; a stray index row is
            // what a webhook naming it would find.
            item.insert("gsi1pk".into(), json!("STRIPECUS#cus_TEST_ACME"));
        }
        table.put(item, Cond::Any).await.unwrap();
        for o in [
            "customer",
            "payment_method",
            "charge_refunded",
            "charge_disputed",
            "dispute",
        ] {
            fake.put(world(o));
        }
        World {
            table,
            fake,
            queue,
            fx,
            clock,
            rec,
            intake,
        }
    }

    /// The Stripe objects as they are now.
    fn stripe_now(&self, sub: &str, invoice: &str) {
        let mut s = world(sub);
        let inv = world(invoice);
        s["latest_invoice"] = inv.clone();
        self.fake.put(s);
        self.fake.put(inv);
    }

    async fn deliver(&self, event: &Value) -> super::webhook::Answer {
        let body = serde_json::to_vec(event).unwrap();
        let now = self.clock.0.lock().unwrap().to_owned();
        let sig = sign(&body, &secret(), now.timestamp());
        self.intake.handle(Some(&sig), &body, now).await
    }

    /// The worker takes everything queued.
    async fn work(&self) {
        for m in self.queue.take() {
            events::handle(&self.rec, &m).await.unwrap();
        }
    }

    async fn deliver_and_work(&self, event: &Value) -> super::webhook::Answer {
        let a = self.deliver(event).await;
        self.work().await;
        a
    }

    async fn row(&self) -> BillingRow {
        store::get_row(self.table.as_ref(), TEAM)
            .await
            .unwrap()
            .unwrap()
    }

    fn sent(&self) -> Vec<String> {
        self.fx.sent()
    }

    fn marker(&self, evt: &Value) -> Value {
        let id = evt["id"].as_str().unwrap();
        Value::Object(
            self.table
                .item(&format!("{EVENT_PK_PREFIX}{id}"), EVENT_SK)
                .unwrap(),
        )
    }
}

fn with_id(mut e: Value, id: &str) -> Value {
    e["id"] = json!(id);
    e
}

// ── Each event alone ────────────────────────────────────────────────────────

#[tokio::test]
async fn first_payment_starts_team_once() {
    let w = World::new(State::CheckoutPending).await;
    w.stripe_now("sub_active", "invoice_first_paid");
    let a = w.deliver_and_work(&fixture!("invoice_paid")).await;
    assert_eq!(a.status, 200);
    let row = w.row().await;
    assert_eq!(row.state, State::Active);
    assert_eq!(row.default_pm.unwrap().last4, "4242");
    assert_eq!(w.sent(), vec!["subscription_started"]);
    assert!(w.fx.calls().contains(&format!("wake:{TEAM}")));
    assert_eq!(
        w.marker(&fixture!("invoice_paid"))["status"],
        json!(EventStatus::Done)
    );
    // The invoice is cached for the list.
    assert!(!w.table.query(TEAM, "INVOICE#").await.unwrap().is_empty());
    assert!(row.pending_effects.is_empty(), "the outbox drained");
}

#[tokio::test]
async fn every_subscribed_event_is_accepted_and_reconciled() {
    let all = [
        fixture!("customer_subscription_created"),
        fixture!("customer_subscription_updated"),
        fixture!("customer_subscription_deleted"),
        fixture!("customer_subscription_pending_update_applied"),
        fixture!("customer_subscription_pending_update_expired"),
        fixture!("invoice_created"),
        fixture!("invoice_finalized"),
        fixture!("invoice_paid"),
        fixture!("invoice_paid_renewal"),
        fixture!("invoice_payment_failed"),
        fixture!("invoice_payment_failed_2"),
        fixture!("invoice_payment_action_required"),
        fixture!("invoice_upcoming"),
        fixture!("invoice_marked_uncollectible"),
        fixture!("invoice_voided"),
        fixture!("invoice_updated"),
        fixture!("payment_method_attached"),
        fixture!("payment_method_detached"),
        fixture!("payment_method_automatically_updated"),
        fixture!("payment_method_updated"),
        fixture!("customer_updated"),
        fixture!("customer_tax_id_created"),
        fixture!("customer_tax_id_updated"),
        fixture!("customer_tax_id_deleted"),
        fixture!("charge_refunded"),
        fixture!("credit_note_created"),
        fixture!("charge_dispute_created"),
        fixture!("charge_dispute_updated"),
        fixture!("charge_dispute_closed"),
        fixture!("charge_dispute_funds_withdrawn"),
        fixture!("charge_dispute_funds_reinstated"),
        fixture!("subscription_schedule_updated"),
        fixture!("subscription_schedule_released"),
        fixture!("subscription_schedule_completed"),
        fixture!("subscription_schedule_canceled"),
        fixture!("setup_intent_setup_failed"),
    ];
    let types: std::collections::BTreeSet<&str> =
        all.iter().map(|e| e["type"].as_str().unwrap()).collect();
    for t in super::webhook::EVENTS {
        assert!(types.contains(t), "no fixture for {t}");
    }
    for e in &all {
        let w = World::new(State::Active).await;
        w.stripe_now("sub_active", "invoice_first_paid");
        let a = w.deliver(e).await;
        assert_eq!((a.status, a.outcome), (200, "queued"), "{}", e["type"]);
        let msgs = w.queue.take();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].team_id, TEAM, "{}: the team is resolved", e["type"]);
        events::handle(&w.rec, &msgs[0]).await.unwrap();
        assert_eq!(
            w.marker(e)["status"],
            json!(EventStatus::Done),
            "{}",
            e["type"]
        );
    }
}

#[tokio::test]
async fn renewal_receipt_on_a_paid_renewal() {
    let w = World::new(State::Active).await;
    let mut paid = world("invoice_renewal_paid");
    paid["attempt_count"] = json!(1);
    let mut s = world("sub_active");
    s["latest_invoice"] = paid.clone();
    w.fake.put(s);
    w.fake.put(paid);
    w.deliver_and_work(&fixture!("invoice_paid_renewal")).await;
    assert_eq!(w.row().await.state, State::Active);
    assert_eq!(w.sent(), vec!["payment_receipt"]);
}

#[tokio::test]
async fn a_failed_renewal_is_past_due_with_our_message_key() {
    let w = World::new(State::Active).await;
    w.stripe_now("sub_past_due", "invoice_renewal_open");
    w.deliver_and_work(&fixture!("invoice_payment_failed"))
        .await;
    let row = w.row().await;
    assert_eq!(row.state, State::PastDue);
    assert_eq!(row.open_invoice_id.as_deref(), Some("in_TEST_0002"));
    assert_eq!(
        row.last_payment_error.unwrap().message_key,
        "insufficient_funds"
    );
    assert_eq!(w.sent(), vec!["payment_failed"]);
}

#[tokio::test]
async fn action_required_and_upcoming_annual_emails() {
    let w = World::new(State::PastDue).await;
    w.stripe_now("sub_past_due", "invoice_renewal_open");
    w.deliver_and_work(&fixture!("invoice_payment_action_required"))
        .await;
    assert!(w.sent().contains(&"payment_action_required".to_string()));

    let w = World::new(State::Active).await;
    let mut s = world("sub_active");
    s["items"]["data"][0]["price"] =
        json!({"id": "price_TEST_TEAM_YEAR", "recurring": {"interval": "year"}});
    s["latest_invoice"] = world("invoice_first_paid");
    w.fake.put(s);
    w.deliver_and_work(&fixture!("invoice_upcoming")).await;
    assert_eq!(w.sent(), vec!["annual_renewal_upcoming"]);
    // Monthly plans get nothing.
    let w = World::new(State::Active).await;
    w.stripe_now("sub_active", "invoice_first_paid");
    w.deliver_and_work(&fixture!("invoice_upcoming")).await;
    assert!(w.sent().is_empty());
}

#[tokio::test]
async fn cancel_then_period_end() {
    let w = World::new(State::Active).await;
    w.stripe_now("sub_canceling", "invoice_first_paid");
    w.deliver_and_work(&fixture!("customer_subscription_updated"))
        .await;
    assert_eq!(w.row().await.state, State::Canceling);
    w.stripe_now("sub_canceled", "invoice_first_paid");
    w.deliver_and_work(&fixture!("customer_subscription_deleted"))
        .await;
    assert_eq!(w.row().await.state, State::Free);
    assert_eq!(w.sent(), vec!["cancel_scheduled", "subscription_ended"]);
    assert!(w.fx.calls().iter().any(|c| c.starts_with("pause_repos:")));
}

#[tokio::test]
async fn refunds_and_unverified_vat_ids_send_their_emails() {
    let w = World::new(State::Active).await;
    w.stripe_now("sub_active", "invoice_first_paid");
    w.deliver_and_work(&fixture!("credit_note_created")).await;
    assert_eq!(w.sent(), vec!["refund_issued"]);

    let w = World::new(State::Active).await;
    w.stripe_now("sub_active", "invoice_first_paid");
    let mut c = world("customer");
    c["tax_ids"]["data"] = json!([{"id": "txi_TEST_0001", "type": "eu_vat", "value": "DE123456789", "verification": {"status": "unverified"}}]);
    w.fake.put(c);
    w.deliver_and_work(&fixture!("customer_tax_id_updated"))
        .await;
    assert_eq!(
        w.row().await.vat_verification.as_deref(),
        Some("unverified")
    );
    assert_eq!(w.sent(), vec!["vat_id_unverified"]);
    assert!(w.fx.calls().iter().any(|c| c.ends_with("|vat_unverified")));
}

// ── Duplicates, order, late ─────────────────────────────────────────────────

#[tokio::test]
async fn a_duplicate_is_one_transition_and_one_email() {
    let w = World::new(State::CheckoutPending).await;
    w.stripe_now("sub_active", "invoice_first_paid");
    let e = fixture!("invoice_paid");
    assert_eq!(w.deliver_and_work(&e).await.outcome, "queued");
    assert_eq!(w.deliver_and_work(&e).await.outcome, "duplicate");
    // The same change under another event id (Stripe sends updated too).
    w.deliver_and_work(&fixture!("customer_subscription_updated"))
        .await;
    assert_eq!(w.sent(), vec!["subscription_started"]);
    assert_eq!(
        w.fx.calls()
            .iter()
            .filter(|c| c.starts_with("wake:"))
            .count(),
        1
    );
}

#[tokio::test]
async fn a_queue_message_delivered_twice_runs_once() {
    let w = World::new(State::CheckoutPending).await;
    w.stripe_now("sub_active", "invoice_first_paid");
    w.deliver(&fixture!("invoice_paid")).await;
    let m = w.queue.take().pop().unwrap();
    events::handle(&w.rec, &m).await.unwrap();
    events::handle(&w.rec, &m).await.unwrap();
    assert_eq!(w.sent(), vec!["subscription_started"]);
}

fn permutations<T: Clone>(items: &[T]) -> Vec<Vec<T>> {
    if items.len() <= 1 {
        return vec![items.to_vec()];
    }
    let mut out = Vec::new();
    for i in 0..items.len() {
        let mut rest = items.to_vec();
        let x = rest.remove(i);
        for mut p in permutations(&rest) {
            p.insert(0, x.clone());
            out.push(p);
        }
    }
    out
}

/// A renewal that fails twice then succeeds: the reconciler sees Stripe's
/// state as it was when each event is handled. Every order of the six
/// events ends `active` with exactly `payment_failed` and
/// `payment_recovered`.
#[tokio::test]
async fn every_order_of_a_failed_then_recovered_renewal_converges() {
    let failed1 = with_id(fixture!("invoice_payment_failed"), "evt_TEST_F1");
    let failed2 = with_id(fixture!("invoice_payment_failed_2"), "evt_TEST_F2");
    let paid = with_id(fixture!("invoice_paid_renewal"), "evt_TEST_P1");
    let up1 = with_id(fixture!("customer_subscription_updated"), "evt_TEST_U1");
    let up2 = with_id(fixture!("customer_subscription_updated"), "evt_TEST_U2");
    let up3 = with_id(fixture!("customer_subscription_updated"), "evt_TEST_U3");
    let events = vec![failed1, failed2, paid, up1, up2, up3];
    let orders = permutations(&events);
    assert_eq!(orders.len(), 720);
    for (n, order) in orders.iter().enumerate() {
        let w = World::new(State::Active).await;
        // Stripe's real history: two failures, then the payment. Events are
        // delivered out of order, but each is handled against Stripe's
        // state at that moment, which only moves forward.
        for (i, e) in order.iter().enumerate() {
            let step = match i {
                0 | 1 => ("sub_past_due", "invoice_renewal_open"),
                _ => ("sub_active", "invoice_renewal_paid"),
            };
            w.stripe_now(step.0, step.1);
            w.deliver_and_work(e).await;
        }
        let row = w.row().await;
        assert_eq!(row.state, State::Active, "order {n}");
        assert_eq!(
            w.sent(),
            vec!["payment_failed", "payment_recovered"],
            "order {n}"
        );
    }
}

#[tokio::test]
async fn a_late_event_for_an_older_subscription_changes_nothing() {
    let w = World::new(State::Active).await;
    w.stripe_now("sub_active", "invoice_first_paid");
    // The old, canceled subscription the team had before.
    let mut old = world("sub_canceled");
    old["id"] = json!("sub_TEST_OLD");
    old["created"] = json!(1_700_000_000);
    w.fake.put(old.clone());
    let mut e = fixture!("customer_subscription_updated");
    e["data"]["object"] = old;
    w.deliver_and_work(&e).await;
    let row = w.row().await;
    assert_eq!(row.state, State::Active);
    assert_eq!(row.stripe_subscription_id.as_deref(), Some("sub_TEST_ACME"));
    assert!(w.sent().is_empty());
}

#[tokio::test]
async fn a_newer_live_subscription_is_adopted_when_the_stored_one_ended() {
    let w = World::new(State::Free).await;
    w.stripe_now("sub_canceled", "invoice_first_paid");
    let mut new = world("sub_active");
    new["id"] = json!("sub_TEST_NEW");
    new["created"] = json!(1_800_000_000);
    new["latest_invoice"] = world("invoice_first_paid");
    w.fake.put(new);
    w.deliver_and_work(&fixture!("customer_subscription_created"))
        .await;
    let row = w.row().await;
    assert_eq!(row.stripe_subscription_id.as_deref(), Some("sub_TEST_NEW"));
    assert_eq!(row.state, State::Active);
    assert_eq!(w.sent(), vec!["subscription_started"]);
}

// ── What the webhook refuses or ignores ─────────────────────────────────────

#[tokio::test]
async fn a_bad_signature_is_400_and_writes_nothing() {
    let w = World::new(State::Active).await;
    let body = serde_json::to_vec(&fixture!("invoice_paid")).unwrap();
    let now = w.clock.now_ts();
    let before = w.table.all();
    for sig in [
        None,
        Some(sign(&body, "wrong-secret", now)),
        Some(sign(&body, &secret(), now - 301)),
    ] {
        let a = w
            .intake
            .handle(sig.as_deref(), &body, w.clock.now_dt())
            .await;
        assert_eq!(a.status, 400);
    }
    assert_eq!(w.table.all(), before);
    assert!(w.queue.take().is_empty());
}

#[tokio::test]
async fn the_other_modes_events_are_200_and_ignored() {
    let w = World::new(State::Active).await;
    let mut e = fixture!("invoice_paid");
    e["livemode"] = json!(true);
    let before = w.table.all();
    let a = w.deliver(&e).await;
    assert_eq!((a.status, a.outcome), (200, "mode_mismatch"));
    assert_eq!(w.table.all(), before);
    assert!(w.fx.calls().iter().any(|c| c.ends_with("|mode_mismatch")));
}

#[tokio::test]
async fn an_internal_teams_event_is_ignored_and_alerted_once_a_day() {
    let fake = Fake::new();
    let w = World::with_fake(State::Internal, fake).await;
    let before = w.row().await;
    let a = w.deliver(&fixture!("invoice_paid")).await;
    assert_eq!((a.status, a.outcome), (200, "internal_team"));
    let a = w
        .deliver(&with_id(fixture!("invoice_paid"), "evt_TEST_I2"))
        .await;
    assert_eq!(a.outcome, "internal_team");
    assert_eq!(w.row().await, before, "nothing written to the row");
    assert_eq!(
        w.marker(&fixture!("invoice_paid"))["status"],
        json!(EventStatus::Ignored)
    );
    assert_eq!(
        w.fx.calls()
            .iter()
            .filter(|c| c.ends_with("|internal_team_event"))
            .count(),
        1
    );
    assert!(w.queue.take().is_empty());
    assert!(w.fake.writes().is_empty());
}

#[tokio::test]
async fn an_unknown_customer_is_ignored_and_alerted() {
    let w = World::new(State::Active).await;
    let mut e = fixture!("customer_updated");
    e["data"]["object"]["id"] = json!("cus_TEST_NOBODY");
    e["data"]["object"]["customer"] = Value::Null;
    let mut e2 = fixture!("payment_method_attached");
    e2["data"]["object"]["customer"] = json!("cus_TEST_NOBODY");
    let a = w.deliver(&e2).await;
    assert_eq!((a.status, a.outcome), (200, "unknown_customer"));
    assert_eq!(w.marker(&e2)["status"], json!(EventStatus::Ignored));
    assert!(w
        .fx
        .calls()
        .iter()
        .any(|c| c.ends_with("|unknown_customer")));
}

#[tokio::test]
async fn an_unsubscribed_event_type_is_200_and_dropped() {
    let w = World::new(State::Active).await;
    let mut e = fixture!("invoice_paid");
    e["type"] = json!("product.created");
    let before = w.table.all();
    assert_eq!(w.deliver(&e).await.outcome, "not_subscribed");
    assert_eq!(w.table.all(), before);
}

#[tokio::test]
async fn a_failed_enqueue_is_500_and_the_retry_succeeds_once() {
    let w = World::new(State::CheckoutPending).await;
    w.stripe_now("sub_active", "invoice_first_paid");
    let e = fixture!("invoice_paid");
    w.queue
        .fail
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let a = w.deliver(&e).await;
    assert_eq!(a.status, 500);
    assert_eq!(w.marker(&e)["status"], json!(EventStatus::Failed));
    w.queue
        .fail
        .store(false, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(w.deliver_and_work(&e).await.outcome, "queued");
    assert_eq!(w.deliver_and_work(&e).await.outcome, "duplicate");
    assert_eq!(w.sent(), vec!["subscription_started"]);
}

#[tokio::test]
async fn two_deliveries_racing_the_marker_one_wins_the_other_gets_409() {
    let w = World::new(State::Active).await;
    let e = fixture!("invoice_paid");
    // Another instance took the marker a moment ago and is still at work.
    let item = json!({"pk": format!("{EVENT_PK_PREFIX}{}", e["id"].as_str().unwrap()), "sk": EVENT_SK, "type": "invoice.paid", "received_at": NOW, "status": "processing", "ttl": 0});
    w.table
        .put(item.as_object().cloned().unwrap(), Cond::Absent)
        .await
        .unwrap();
    assert_eq!(w.deliver(&e).await.status, 409);
    // Three minutes later it is stale: this delivery takes it over.
    w.clock.set("2026-12-11T12:03:00Z");
    assert_eq!(w.deliver(&e).await.outcome, "queued");
}

#[tokio::test]
async fn concurrent_deliveries_of_one_event_queue_it_once() {
    let w = Arc::new(World::new(State::Active).await);
    w.stripe_now("sub_active", "invoice_first_paid");
    let e = fixture!("invoice_paid");
    let (a, b) = tokio::join!(w.deliver(&e), w.deliver(&e));
    // One queues it; the other finds the marker (in progress, or queued).
    let mut outcomes = [a.outcome, b.outcome];
    outcomes.sort();
    assert!(
        outcomes == ["duplicate", "queued"] || outcomes == ["in_progress", "queued"],
        "{a:?} {b:?}"
    );
    assert_eq!(w.queue.take().len(), 1);
}

// ── Team resolution per object type ─────────────────────────────────────────

#[tokio::test]
async fn a_dispute_resolves_through_its_charge_and_pauses_collection() {
    let w = World::new(State::Active).await;
    w.stripe_now("sub_active", "invoice_first_paid");
    let e = fixture!("charge_dispute_created");
    assert!(
        e["data"]["object"].get("customer").is_none(),
        "disputes carry no customer"
    );
    w.deliver_and_work(&e).await;
    let row = w.row().await;
    assert_eq!(row.state, State::Disputed);
    assert!(row.dispute_block);
    assert_eq!(w.sent(), vec!["dispute_opened"]);
    let pause = w
        .fake
        .writes()
        .into_iter()
        .find(|c| c.path == "/v1/subscriptions/sub_TEST_ACME")
        .expect("collection paused");
    assert_eq!(
        pause.idempotency_key.as_deref(),
        Some("dispute:TEAM#acme:dp_TEST_0001")
    );
    assert!(pause
        .params
        .0
        .contains(&("pause_collection[behavior]".into(), "void".into())));
}

#[tokio::test]
async fn a_dispute_on_a_fully_refunded_charge_only_alerts() {
    let w = World::new(State::Active).await;
    w.stripe_now("sub_active", "invoice_first_paid");
    let mut d = world("dispute");
    d["charge"] = json!("ch_TEST_0001");
    w.fake.put(d.clone());
    let mut e = fixture!("charge_dispute_created");
    e["data"]["object"] = d;
    w.deliver_and_work(&e).await;
    let row = w.row().await;
    assert_eq!(row.state, State::Active);
    assert!(!row.dispute_block);
    assert!(w.sent().is_empty());
    assert!(w
        .fx
        .calls()
        .iter()
        .any(|c| c.ends_with("|dispute_on_refunded_charge")));
}

#[tokio::test]
async fn a_detached_card_resolves_through_previous_attributes() {
    let w = World::new(State::Active).await;
    w.stripe_now("sub_active", "invoice_first_paid");
    let e = fixture!("payment_method_detached");
    assert!(e["data"]["object"]["customer"].is_null());
    let a = w.deliver(&e).await;
    assert_eq!(a.outcome, "queued");
}

#[tokio::test]
async fn an_invoice_without_a_customer_index_resolves_through_its_parent_metadata() {
    let w = World::new(State::Active).await;
    w.stripe_now("sub_active", "invoice_first_paid");
    let mut e = fixture!("invoice_finalized");
    e["data"]["object"]["customer"] = Value::Null;
    let a = w.deliver(&e).await;
    assert_eq!(a.outcome, "queued");
    assert_eq!(w.queue.take()[0].team_id, TEAM);
}

#[tokio::test]
async fn an_expired_pending_update_leaves_the_relay_payer_untouched() {
    let w = World::new(State::Free).await;
    let mut s = world("sub_active");
    s["items"]["data"] = json!([{"id": "si_TEST_RELAY", "price": {"id": "price_TEST_RELAY_MONTH", "recurring": {"interval": "month"}}, "quantity": 1}]);
    s["pending_update"] = json!({"expires_at": 1_800_000_000});
    s["latest_invoice"] = world("invoice_first_open");
    w.fake.put(s);
    w.deliver_and_work(&fixture!("customer_subscription_pending_update_expired"))
        .await;
    let row = w.row().await;
    assert_eq!(row.state, State::Free);
    assert_eq!(row.relay_quantity, 1);
    assert!(w.sent().is_empty());
}

#[tokio::test]
async fn a_payment_after_cancel_alerts_and_is_refunded_a_day_later() {
    let w = World::new(State::Free).await;
    w.stripe_now("sub_canceled", "invoice_renewal_paid");
    w.deliver_and_work(&fixture!("invoice_paid_renewal")).await;
    assert!(w
        .fx
        .calls()
        .iter()
        .any(|c| c.ends_with("|paid_after_cancel")));
    assert!(!w.sent().contains(&"payment_receipt".to_string()));
    // Not yet: the sweep the same day leaves it for staff to restore.
    let r = sweep::run(&w.rec).await;
    assert_eq!(r.refunds, 0);
    w.clock.set("2026-12-12T12:00:01Z");
    let r = sweep::run(&w.rec).await;
    assert_eq!(r.refunds, 1);
    assert!(w.fake.writes().iter().any(|c| c.path == "/v1/credit_notes"));
    assert_eq!(w.sent(), vec!["refund_issued"]);
    // Done once.
    assert_eq!(sweep::run(&w.rec).await.refunds, 0);
}

#[tokio::test]
async fn a_restored_team_is_not_refunded() {
    let w = World::new(State::Free).await;
    w.stripe_now("sub_canceled", "invoice_renewal_paid");
    w.deliver_and_work(&fixture!("invoice_paid_renewal")).await;
    // Staff restore Team from the payment: the due refund is removed.
    for i in w.table.query(events::REFUND_DUE_PK, "").await.unwrap() {
        w.table
            .delete(events::REFUND_DUE_PK, i["sk"].as_str().unwrap())
            .await
            .unwrap();
    }
    w.clock.set("2026-12-13T12:00:00Z");
    assert_eq!(sweep::run(&w.rec).await.refunds, 0);
}

// ── The outbox under crashes ────────────────────────────────────────────────

#[tokio::test]
async fn a_crash_after_the_row_write_loses_no_effect_and_runs_each_once() {
    let w = World::new(State::CheckoutPending).await;
    w.stripe_now("sub_active", "invoice_first_paid");
    // The reconcile writes the row and its outbox, then the process dies
    // before any effect runs.
    w.rec
        .reconcile(TEAM, &Reason::new("webhook:evt_TEST_CRASH"))
        .await
        .unwrap();
    let row = w.row().await;
    assert_eq!(row.state, State::Active);
    assert!(!row.pending_effects.is_empty());
    assert!(w.fx.calls().is_empty(), "nothing ran yet");
    // The next drain (the retried message, or the sweep) runs them all.
    w.rec.drain(TEAM).await.unwrap();
    assert_eq!(w.sent(), vec!["subscription_started"]);
    assert!(w.row().await.pending_effects.is_empty());
    let calls = w.fx.calls();
    // And a second drain finds nothing to do.
    w.rec.drain(TEAM).await.unwrap();
    assert_eq!(w.fx.calls(), calls);
}

#[tokio::test]
async fn a_failing_effect_stays_until_it_succeeds_and_the_email_goes_once() {
    let w = World::new(State::CheckoutPending).await;
    w.stripe_now("sub_active", "invoice_first_paid");
    w.rec.reconcile(TEAM, &Reason::new("x")).await.unwrap();
    let pending = w.row().await.pending_effects.len();
    w.fx.fail_next(pending);
    let d = w.rec.drain(TEAM).await.unwrap();
    assert!(d.failed >= 1);
    assert_eq!(
        w.row().await.pending_effects.len(),
        d.failed,
        "failures stay queued"
    );
    assert!(w.sent().is_empty());
    w.fx.fail_next(0);
    let d = w.rec.drain(TEAM).await.unwrap();
    assert_eq!(d.failed, 0);
    assert!(w.row().await.pending_effects.is_empty());
    assert_eq!(w.sent(), vec!["subscription_started"]);
}

#[tokio::test]
async fn a_crash_while_removing_an_effect_does_not_send_twice() {
    // A write fails at each point in turn (the notice, each removal): the
    // email still goes exactly once and the outbox ends empty.
    for failing in 1..=8 {
        let w = World::new(State::CheckoutPending).await;
        w.stripe_now("sub_active", "invoice_first_paid");
        w.rec.reconcile(TEAM, &Reason::new("x")).await.unwrap();
        w.table.fail_next_writes(failing);
        for _ in 0..12 {
            let _ = w.rec.drain(TEAM).await;
        }
        w.rec.drain(TEAM).await.unwrap();
        assert_eq!(
            w.sent(),
            vec!["subscription_started"],
            "{failing} failing writes"
        );
        assert!(w.row().await.pending_effects.is_empty());
    }
}

#[tokio::test]
async fn a_reconcile_that_loses_the_version_race_retries() {
    let w = World::new(State::CheckoutPending).await;
    w.stripe_now("sub_active", "invoice_first_paid");
    let (ra, rb) = (Reason::new("a"), Reason::new("b"));
    let (a, b) = tokio::join!(w.rec.reconcile(TEAM, &ra), w.rec.reconcile(TEAM, &rb));
    a.unwrap();
    b.unwrap();
    w.rec.drain(TEAM).await.unwrap();
    assert_eq!(w.row().await.state, State::Active);
    assert_eq!(w.sent(), vec!["subscription_started"]);
}

#[tokio::test]
async fn stripe_down_leaves_the_row_alone_and_a_later_retry_works() {
    let w = World::new(State::CheckoutPending).await;
    w.stripe_now("sub_active", "invoice_first_paid");
    for _ in 0..3 {
        w.fake.script(
            "/v1/subscriptions",
            Ok(Response {
                status: 503,
                body: Value::Null,
                should_retry: None,
            }),
        );
    }
    let before = w.row().await;
    let r = w.rec.reconcile(TEAM, &Reason::new("x")).await;
    assert!(r.is_err());
    assert_eq!(w.row().await, before);
    w.rec
        .reconcile_and_drain(TEAM, &Reason::new("x"))
        .await
        .unwrap();
    assert_eq!(w.row().await.state, State::Active);
}

#[tokio::test]
async fn a_failed_worker_run_marks_the_event_failed_for_the_retry() {
    let w = World::new(State::CheckoutPending).await;
    w.stripe_now("sub_active", "invoice_first_paid");
    let e = fixture!("invoice_paid");
    w.deliver(&e).await;
    let m = w.queue.take().pop().unwrap();
    for _ in 0..3 {
        w.fake.script(
            "/v1/subscriptions",
            Ok(Response {
                status: 500,
                body: Value::Null,
                should_retry: None,
            }),
        );
    }
    assert!(events::handle(&w.rec, &m).await.is_err());
    assert_eq!(w.marker(&e)["status"], json!(EventStatus::Failed));
    events::handle(&w.rec, &m).await.unwrap();
    assert_eq!(w.marker(&e)["status"], json!(EventStatus::Done));
    assert_eq!(w.sent(), vec!["subscription_started"]);
}

// ── Internal teams never reach Stripe ───────────────────────────────────────

#[tokio::test]
async fn an_internal_team_is_never_sent_to_stripe() {
    let w = World::with_fake(State::Internal, Fake::panicking()).await;
    let t = w
        .rec
        .reconcile_and_drain(TEAM, &Reason::new("x"))
        .await
        .unwrap();
    assert_eq!(t.to, State::Internal);
    let r = sweep::run(&w.rec).await;
    assert_eq!(r.errors, 0);
}

// ── The sweep ───────────────────────────────────────────────────────────────

#[tokio::test]
async fn day_44_voids_drafts_and_open_invoices_then_cancels() {
    let w = World::new(State::Restricted).await;
    let mut row = w.row().await;
    row.restricted_at = Some("2026-11-01T00:00:00Z".into());
    row.past_due_since = Some("2026-10-18T00:00:00Z".into());
    store::put_row(w.table.as_ref(), &row, row.version)
        .await
        .unwrap();
    w.stripe_now("sub_unpaid", "invoice_renewal_open");
    let mut draft = world("invoice_renewal_open");
    draft["id"] = json!("in_TEST_0003");
    draft["status"] = json!("draft");
    w.fake.put(draft);
    let r = sweep::run(&w.rec).await;
    assert_eq!(r.canceled_unpaid, 1, "{r:?}");
    let writes: Vec<String> = w
        .fake
        .writes()
        .into_iter()
        .map(|c| format!("{:?} {}", c.method, c.path))
        .collect();
    assert!(
        writes.contains(&"Post /v1/invoices/in_TEST_0003/void".to_string()),
        "{writes:?}"
    );
    assert!(writes.contains(&"Post /v1/invoices/in_TEST_0002/void".to_string()));
    assert!(writes.contains(&"Delete /v1/subscriptions/sub_TEST_ACME".to_string()));
    let void = w
        .fake
        .writes()
        .into_iter()
        .find(|c| c.method == Method::Post)
        .unwrap();
    assert!(void.idempotency_key.unwrap().starts_with("void:TEAM#acme:"));
    assert_eq!(w.row().await.state, State::Free);
    assert_eq!(w.sent(), vec!["subscription_ended_unpaid"]);
}

#[tokio::test]
async fn the_sweep_restricts_on_day_14_without_an_event() {
    let w = World::new(State::PastDue).await;
    w.stripe_now("sub_past_due", "invoice_renewal_open");
    w.rec
        .reconcile_and_drain(TEAM, &Reason::new("x"))
        .await
        .unwrap();
    assert_eq!(w.row().await.state, State::PastDue);
    w.clock.set("2026-12-15T01:00:00Z");
    sweep::run(&w.rec).await;
    assert_eq!(w.row().await.state, State::Restricted);
    let sent = w.sent();
    assert!(sent.contains(&"team_restricted".to_string()), "{sent:?}");
    // Run twice: nothing more.
    sweep::run(&w.rec).await;
    assert_eq!(w.sent(), sent);
}

#[tokio::test]
async fn the_sweep_drains_an_outbox_a_crash_left() {
    let w = World::new(State::CheckoutPending).await;
    w.stripe_now("sub_active", "invoice_first_paid");
    w.rec.reconcile(TEAM, &Reason::new("x")).await.unwrap();
    sweep::run(&w.rec).await;
    assert_eq!(w.sent(), vec!["subscription_started"]);
}

// ── Latency ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn the_webhook_answers_200_events_with_a_p95_under_a_second() {
    let w = World::new(State::Active).await;
    w.stripe_now("sub_active", "invoice_first_paid");
    let mut times = Vec::new();
    for i in 0..200 {
        let e = with_id(fixture!("invoice_updated"), &format!("evt_TEST_L{i:04}"));
        let start = Instant::now();
        let a = w.deliver(&e).await;
        times.push(start.elapsed());
        assert_eq!(a.status, 200);
    }
    times.sort();
    assert!(
        times[189] < std::time::Duration::from_secs(1),
        "p95 {:?}",
        times[189]
    );
    assert_eq!(
        w.queue.take().len(),
        200,
        "every reconcile is queued, none inline"
    );
}

trait ClockExt {
    fn now_ts(&self) -> i64;
    fn now_dt(&self) -> chrono::DateTime<chrono::Utc>;
}

impl ClockExt for FixedClock {
    fn now_ts(&self) -> i64 {
        self.now_dt().timestamp()
    }
    fn now_dt(&self) -> chrono::DateTime<chrono::Utc> {
        *self.0.lock().unwrap()
    }
}

// ── Review fixes ────────────────────────────────────────────────────────────

/// A drain that read the outbox before another drain ran it never runs a
/// stale effect: a paying team's repositories stay on.
#[tokio::test]
async fn a_stale_drain_never_runs_an_old_pause_after_a_resume() {
    let w = World::new(State::PastDue).await;
    w.stripe_now("sub_unpaid", "invoice_renewal_open");
    w.rec
        .reconcile(TEAM, &Reason::new("job:day14"))
        .await
        .unwrap();
    // Drain A reads the outbox (holding PauseRepos) and stalls.
    let stale = w.row().await;
    assert!(stale
        .pending_effects
        .values()
        .any(|p| p.kind.starts_with("pause_repos")));
    // The team pays: a reconcile queues ResumeRepos; drain B runs both.
    w.stripe_now("sub_active", "invoice_renewal_paid");
    w.rec
        .reconcile(TEAM, &Reason::new("webhook:paid"))
        .await
        .unwrap();
    w.rec.drain(TEAM).await.unwrap();
    // Drain A wakes up with its old read.
    w.rec.drain_snapshot(TEAM, &stale).await.unwrap();
    let repo_calls: Vec<String> =
        w.fx.calls()
            .into_iter()
            .filter(|c| c.starts_with("pause_repos") || c.starts_with("resume_repos"))
            .collect();
    assert_eq!(
        repo_calls.last().map(|c| c.starts_with("resume_repos")),
        Some(true),
        "{repo_calls:?}"
    );
    assert_eq!(
        repo_calls
            .iter()
            .filter(|c| c.starts_with("pause_repos"))
            .count(),
        1,
        "{repo_calls:?}"
    );
    assert_eq!(w.row().await.state, State::Active);
}

/// Two drains at once run each effect once.
#[tokio::test]
async fn two_drains_at_once_run_each_effect_once() {
    let w = World::new(State::CheckoutPending).await;
    w.stripe_now("sub_active", "invoice_first_paid");
    w.rec.reconcile(TEAM, &Reason::new("x")).await.unwrap();
    let snap = w.row().await;
    let (a, b) = tokio::join!(
        w.rec.drain_snapshot(TEAM, &snap),
        w.rec.drain_snapshot(TEAM, &snap)
    );
    assert_eq!(a.unwrap().ran + b.unwrap().ran, snap.pending_effects.len());
    assert_eq!(
        w.fx.calls()
            .iter()
            .filter(|c| c.starts_with("wake:"))
            .count(),
        1
    );
}

#[tokio::test]
async fn a_retried_paid_after_cancel_event_queues_one_refund_with_an_amount() {
    let w = World::new(State::Free).await;
    w.stripe_now("sub_canceled", "invoice_renewal_paid");
    let e = fixture!("invoice_paid_renewal");
    w.deliver(&e).await;
    let m = w.queue.take().pop().unwrap();
    // The worker handles the same message three times (SQS retries).
    for _ in 0..3 {
        events::handle(&w.rec, &m).await.unwrap();
        let mut again = m.clone();
        again.attempt += 1;
        events::handle(&w.rec, &again).await.unwrap();
    }
    let rows = w.table.query(events::REFUND_DUE_PK, "").await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["sk"], json!("TEAM#acme#in_TEST_0002"));
    w.clock.set("2026-12-12T12:00:01Z");
    assert_eq!(sweep::run(&w.rec).await.refunds, 1);
    let note = w
        .fake
        .writes()
        .into_iter()
        .find(|c| c.path == "/v1/credit_notes")
        .expect("a credit note");
    assert!(
        note.params.0.contains(&("amount".into(), "9900".into())),
        "{:?}",
        note.params
    );
    assert!(note
        .params
        .0
        .contains(&("refund_amount".into(), "9900".into())));
}

#[tokio::test]
async fn the_fake_refuses_a_credit_note_without_an_amount_or_lines() {
    let w = World::new(State::Free).await;
    let row = w.row().await;
    let c = w.rec.stripe.team(&row).unwrap();
    let r = c
        .create_credit_note(
            super::stripe::Params::new()
                .add("invoice", "in_TEST_0002")
                .add("refund_amount", "9900"),
            super::stripe::IdemKey::fixed("k"),
        )
        .await;
    assert!(
        matches!(r, Err(super::stripe::StripeError::Api { status: 400, .. })),
        "a credit note without an amount was accepted"
    );
}

#[tokio::test]
async fn an_invoice_already_credited_is_not_refunded_again() {
    let w = World::new(State::Free).await;
    w.stripe_now("sub_canceled", "invoice_renewal_paid");
    w.deliver_and_work(&fixture!("invoice_paid_renewal")).await;
    // Staff credited it by hand in the meantime.
    let mut inv = world("invoice_renewal_paid");
    inv["post_payment_credit_notes_amount"] = json!(9900);
    w.fake.put(inv);
    w.clock.set("2026-12-12T12:00:01Z");
    assert_eq!(sweep::run(&w.rec).await.refunds, 0);
    assert!(!w.fake.writes().iter().any(|c| c.path == "/v1/credit_notes"));
    assert!(w
        .table
        .query(events::REFUND_DUE_PK, "")
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn a_team_restored_from_the_payment_is_not_refunded() {
    let w = World::new(State::Free).await;
    w.stripe_now("sub_canceled", "invoice_renewal_paid");
    w.deliver_and_work(&fixture!("invoice_paid_renewal")).await;
    // Staff restore Team: a new live subscription, the team is active.
    w.stripe_now("sub_active", "invoice_first_paid");
    let mut row = w.row().await;
    row.state = State::Active;
    row.plan = super::types::Plan::Team;
    store::put_row(w.table.as_ref(), &row, row.version)
        .await
        .unwrap();
    w.clock.set("2026-12-12T12:00:01Z");
    assert_eq!(sweep::run(&w.rec).await.refunds, 0);
    assert!(!w.fake.writes().iter().any(|c| c.path == "/v1/credit_notes"));
    assert!(w
        .fx
        .calls()
        .iter()
        .any(|c| c.ends_with("|paid_after_cancel_team_restored")));
}

/// An event naming a team whose row isn't written yet is retried by Stripe,
/// not dropped.
#[tokio::test]
async fn an_event_for_a_team_not_yet_written_is_retryable() {
    let w = World::new(State::Active).await;
    let mut e = fixture!("customer_subscription_created");
    e["data"]["object"]["metadata"]["team_id"] = json!("TEAM#globex");
    e["data"]["object"]["customer"] = json!("cus_TEST_GLOBEX");
    let a = w.deliver(&e).await;
    assert_eq!(a.status, 500, "{a:?}");
    assert_eq!(w.marker(&e)["status"], json!(EventStatus::Failed));
    // The row lands (task 1b writes it before creating the customer).
    let mut row = BillingRow::free("TEAM#globex");
    row.stripe_customer_id = Some("cus_TEST_GLOBEX".into());
    row.version = 1;
    w.table.put(row_to_item(&row), Cond::Any).await.unwrap();
    let a = w.deliver(&e).await;
    assert_eq!(a.outcome, "queued");
    assert_eq!(w.queue.take().last().unwrap().team_id, "TEAM#globex");
}

/// A worker fast enough to finish before the webhook writes `queued`.
struct FastWorker(Arc<Memory>);

#[async_trait::async_trait]
impl super::webhook::EventQueue for FastWorker {
    async fn enqueue(&self, msg: &super::webhook::BillingEventMessage) -> Result<(), String> {
        let key = format!("{EVENT_PK_PREFIX}{}", msg.event_id);
        let mut item = self.0.item(&key, EVENT_SK).unwrap();
        item.insert("status".into(), json!(EventStatus::Done));
        self.0.put(item, Cond::Any).await.map_err(|e| e.to_string())
    }
}

#[tokio::test]
async fn the_webhook_never_sets_a_done_marker_back_to_queued() {
    let mut w = World::new(State::Active).await;
    w.intake.queue = Arc::new(FastWorker(w.table.clone()));
    let e = fixture!("invoice_paid");
    assert_eq!(w.deliver(&e).await.status, 200);
    assert_eq!(w.marker(&e)["status"], json!(EventStatus::Done));
}

#[tokio::test]
async fn a_send_cut_off_by_a_crash_goes_out_on_a_later_drain() {
    let w = World::new(State::CheckoutPending).await;
    w.stripe_now("sub_active", "invoice_first_paid");
    w.rec.reconcile(TEAM, &Reason::new("x")).await.unwrap();
    // A drain claimed the email's notice and died before sending.
    let now = w.clock.now_dt();
    assert!(super::notices::claim(
        w.table.as_ref(),
        TEAM,
        "subscription_started",
        "in_TEST_0001",
        now
    )
    .await
    .unwrap());
    let d = w.rec.drain(TEAM).await.unwrap();
    assert!(w.sent().is_empty(), "the claim is still fresh");
    assert_eq!(d.failed, 1, "the email stays queued");
    // Twenty minutes on, the next drain takes the stale claim over.
    w.clock.set("2026-12-11T12:20:00Z");
    w.rec.drain(TEAM).await.unwrap();
    assert_eq!(w.sent(), vec!["subscription_started"]);
    assert!(w.row().await.pending_effects.is_empty());
    // And never again.
    w.clock.set("2026-12-12T12:20:00Z");
    super::events::add_effects(
        &w.rec,
        TEAM,
        vec![(
            super::effects::Effect::Send {
                template: super::effects::Template::SubscriptionStarted,
            },
            "in_TEST_0001".into(),
        )],
    )
    .await
    .unwrap();
    w.rec.drain(TEAM).await.unwrap();
    assert_eq!(w.sent(), vec!["subscription_started"]);
}

#[tokio::test]
async fn a_teams_event_markers_are_listed_under_its_index() {
    let w = World::new(State::CheckoutPending).await;
    w.stripe_now("sub_active", "invoice_first_paid");
    w.deliver_and_work(&fixture!("invoice_paid")).await;
    let m = w.marker(&fixture!("invoice_paid"));
    assert_eq!(m["gsi1pk"], json!(super::webhook::event_index_key(TEAM)));
    assert_eq!(m["gsi1sk"], m["received_at"]);
    let listed = w
        .table
        .query_gsi1(&super::webhook::event_index_key(TEAM))
        .await
        .unwrap();
    assert_eq!(listed.len(), 1);
}
