//! The billing Stripe client against stripe-mock (spec 19.4): every call
//! the client makes is a request Stripe's API accepts, and Stripe's own
//! response shapes decode into the client's types (the unit fixtures are
//! written by hand; these are Stripe's).
//!
//! stripe-mock is stateless: it proves request and response shapes, never
//! state. State comes from the clock suite (`stripe_clock.rs`).
//!
//!     docker run -p 12111:12111 stripe/stripe-mock
//!     STRIPE_MOCK_URL=http://localhost:12111 cargo test -p common --test stripe_mock
//!
//! Without `STRIPE_MOCK_URL` each test prints that it was skipped and passes.

use std::sync::Arc;

use common::billing::stripe::{Client, Http, IdemKey, Params, SecretKey};
use common::billing::BillingRow;

fn mock() -> Option<Client> {
    let base = std::env::var("STRIPE_MOCK_URL")
        .ok()
        .filter(|v| !v.is_empty())?;
    let mut http = Http::new(reqwest::Client::new());
    http.base = base.trim_end_matches('/').to_string();
    // stripe-mock takes any test-shaped key; built here so no file holds one.
    let key = SecretKey::new(format!("{}{}", "sk_test_", "stripemock"));
    Some(Client::new(Arc::new(http), key))
}

macro_rules! mock_or_skip {
    () => {
        match mock() {
            Some(c) => c,
            None => {
                eprintln!("skipped: STRIPE_MOCK_URL is not set");
                return;
            }
        }
    };
}

fn row() -> BillingRow {
    BillingRow::free("TEAM#acme")
}

fn key(n: &str) -> IdemKey {
    IdemKey::fixed(format!("mock:{n}:{}", ulid::Ulid::new()))
}

#[tokio::test]
async fn customers_decode_and_accept_our_params() {
    let c = mock_or_skip!();
    let r = row();
    let t = c.team(&r).expect("team client");
    let params = common::billing::config::with_test_clock(
        Params::new()
            .add("name", "Acme")
            .add("email", "billing@example.com")
            .add("address[country]", "US")
            .add("address[postal_code]", "10001")
            .add("metadata[team_id]", "TEAM#acme")
            .add("tax[validate_location]", "deferred")
            .add("preferred_locales[]", "en"),
        None,
    );
    let created = t.create_customer(params, key("cus")).await.expect("create");
    let got = t.retrieve_customer(&created.id).await.expect("retrieve");
    assert!(!got.id.is_empty());
    t.update_customer(
        &got.id,
        Params::new().add("invoice_settings[default_payment_method]", "pm_card_visa"),
        key("cus-up"),
    )
    .await
    .expect("update");
}

#[tokio::test]
async fn subscriptions_decode_and_accept_our_params() {
    let c = mock_or_skip!();
    let r = row();
    let t = c.team(&r).expect("team client");
    let s = t
        .create_subscription(
            Params::new()
                .add("customer", "cus_TEST_ACME")
                .add("items[0][price]", "price_TEST_TEAM_MONTH")
                .add("items[0][quantity]", "1")
                .add("metadata[team_id]", "TEAM#acme")
                .add("payment_behavior", "default_incomplete")
                .add(
                    "payment_settings[save_default_payment_method]",
                    "on_subscription",
                )
                .add("payment_settings[payment_method_types][]", "card")
                .add("automatic_tax[enabled]", "true")
                .expand(&["latest_invoice.confirmation_secret"]),
            key("sub"),
        )
        .await
        .expect("create");
    let got = t.retrieve_subscription(&s.id).await.expect("retrieve");
    t.update_subscription(
        &got.id,
        Params::new()
            .add("cancel_at_period_end", "true")
            .add("cancellation_details[comment]", "Too early for us"),
        key("sub-up"),
    )
    .await
    .expect("update");
    t.list_subscriptions("cus_TEST_ACME").await.expect("list");
    t.cancel_subscription(&got.id).await.expect("cancel");
}

#[tokio::test]
async fn invoices_decode_and_accept_our_params() {
    let c = mock_or_skip!();
    let r = row();
    let t = c.team(&r).expect("team client");
    let inv = t.retrieve_invoice("in_TEST_0001").await.expect("retrieve");
    assert!(!inv.id.is_empty());
    t.list_invoices("sub_TEST_ACME", "open")
        .await
        .expect("list");
    t.pay_invoice(&inv.id, Some("pm_TEST_VISA"), key("pay"))
        .await
        .expect("pay");
    t.void_invoice(&inv.id, key("void")).await.expect("void");
    t.create_preview(
        Params::new()
            .add("customer_details[address][country]", "US")
            .add("customer_details[address][postal_code]", "10001")
            .add(
                "subscription_details[items][0][price]",
                "price_TEST_TEAM_MONTH",
            )
            .add("automatic_tax[enabled]", "true"),
        key("preview"),
    )
    .await
    .expect("preview");
}

#[tokio::test]
async fn cards_and_setup_intents_accept_our_params() {
    let c = mock_or_skip!();
    let r = row();
    let t = c.team(&r).expect("team client");
    t.create_setup_intent(
        Params::new()
            .add("customer", "cus_TEST_ACME")
            // stripe-mock v0.207.0 refuses `payment_method_types` on a
            // SetupIntent in any form Stripe accepts; it is left out here.
            .add("usage", "off_session"),
        key("seti"),
    )
    .await
    .expect("setup intent");
    t.list_payment_methods("cus_TEST_ACME").await.expect("list");
    t.detach_payment_method("pm_TEST_VISA", key("detach"))
        .await
        .expect("detach");
}

#[tokio::test]
async fn prices_decode() {
    let c = mock_or_skip!();
    let p = c
        .retrieve_price("price_TEST_TEAM_MONTH")
        .await
        .expect("price");
    assert!(!p.id.is_empty());
}

#[tokio::test]
async fn schedules_decode_and_accept_our_params() {
    let c = mock_or_skip!();
    let r = row();
    let t = c.team(&r).expect("team client");
    let s = t
        .create_schedule(
            Params::new().add("from_subscription", "sub_TEST_ACME"),
            key("sched"),
        )
        .await
        .expect("create");
    t.release_schedule(&s.id, key("release"))
        .await
        .expect("release");
}

/// A schedule rewrite (adding an install to every step) keeps each step's
/// discounts and automatic tax, and Stripe's API accepts those params.
#[tokio::test]
async fn schedule_rewrites_keep_discounts_and_tax() {
    use common::billing::relay::{schedule_preview_params, schedule_relay_params, RelayPrices};
    let prices = RelayPrices {
        relay_month: "price_TEST_RELAY_MONTH",
        relay_year: "price_TEST_RELAY_YEAR",
        team_year: "price_TEST_TEAM_YEAR",
    };
    let sched: common::billing::stripe::Schedule = serde_json::from_value(serde_json::json!({
        "id": "sub_sched_TEST_1",
        "end_behavior": "release",
        "phases": [{
            "start_date": 1_797_033_600i64, "end_date": 1_828_569_600i64,
            "items": [{"price": "price_TEST_TEAM_YEAR", "quantity": 1}],
            "discounts": [{"coupon": "TEST_COUPON"}],
            "automatic_tax": {"enabled": true}
        }]
    }))
    .unwrap();
    let p = schedule_relay_params(&sched, prices, 1, "always_invoice").unwrap();
    let has = |p: &Params, k: &str, v: &str| p.0.iter().any(|(a, b)| a == k && b == v);
    assert!(has(&p, "phases[0][discounts][0][coupon]", "TEST_COUPON"));
    assert!(has(&p, "phases[0][automatic_tax][enabled]", "true"));
    let pp = schedule_preview_params(&sched, prices, 1).unwrap();
    assert!(has(
        &pp,
        "schedule_details[phases][0][discounts][0][coupon]",
        "TEST_COUPON"
    ));
    assert!(has(
        &pp,
        "schedule_details[phases][0][automatic_tax][enabled]",
        "true"
    ));
    // Against Stripe's API shape, when the mock runs.
    let c = mock_or_skip!();
    let r = row();
    let t = c.team(&r).expect("team client");
    t.update_schedule("sub_sched_TEST_1", p, key("sched-up"))
        .await
        .expect("the rewrite's params are accepted");
}
