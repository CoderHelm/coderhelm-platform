//! Relay billing (spec 23.1 relay rows): the version gate, the free month
//! once per install, distribution and GitHub account, the gate per state,
//! team moves, link codes, stop paying, the sweep, and the Stripe calls.

use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use serde_json::{json, Value};

use super::*;
use crate::billing::compose::RelaySide;
use crate::billing::store::{row_to_item, Memory};
use crate::billing::stripe::{test_key, Client, Fake, Method, Response};
use crate::billing::types::{BillingFlags, BillingRow, Interval, RelayState as R, State};

fn at(s: &str) -> DateTime<Utc> {
    parse_time(s).unwrap()
}

const T0: &str = "2026-12-12T10:00:00Z";

/// A table whose staff flags say billing is enforced (or not).
async fn table_with(enforced: bool) -> Memory {
    let t = Memory::new();
    let mut flags = serde_json::to_value(BillingFlags {
        enforced,
        ..BillingFlags::default()
    })
    .unwrap();
    flags["pk"] = json!(crate::billing::types::FLAGS_PK);
    flags["sk"] = json!(crate::billing::types::FLAGS_SK);
    t.put(flags.as_object().unwrap().clone(), Cond::Any)
        .await
        .unwrap();
    t
}

fn enforced() -> BillingFlags {
    BillingFlags {
        enforced: true,
        ..BillingFlags::default()
    }
}

#[test]
fn only_releases_from_task_3_understand_the_refusal() {
    assert!(!understands_relay_billing(None));
    assert!(!understands_relay_billing(Some("")));
    assert!(!understands_relay_billing(Some("v0.8.224")));
    assert!(!understands_relay_billing(Some("v0.8.224-beta.20261212")));
    assert!(!understands_relay_billing(Some("dev")));
    assert!(!understands_relay_billing(Some("v1.2")));
    assert!(understands_relay_billing(Some(RELAY_BILLING_MIN_VERSION)));
    assert!(understands_relay_billing(Some("v0.8.225-beta.20261213")));
    assert!(understands_relay_billing(Some("v0.8.300")));
    assert!(understands_relay_billing(Some("v0.9.0")));
    assert!(understands_relay_billing(Some("v1.0.0")));
}

#[test]
fn only_stopped_is_refused() {
    for s in [
        R::FreeMonth,
        R::Paid,
        R::Included,
        R::Grandfathered,
        R::PastDue,
        R::Grace,
        R::Ended,
    ] {
        assert!(relay_allowed(s), "{s:?}");
    }
    assert!(!relay_allowed(R::Stopped));
}

#[test]
fn a_pre_task_3_install_is_never_refused_in_any_state() {
    let now = at(T0);
    let mut row = RelayBill::new("i1", R::Stopped);
    row.stopped_at = Some("2026-11-01T00:00:00Z".into());
    for v in [None, Some("v0.8.100"), Some("v0.8.224")] {
        let understands = understands_relay_billing(v);
        assert_eq!(
            decide(Some(&row), &enforced(), understands, now),
            Decision::Serve,
            "{v:?}"
        );
    }
    assert_eq!(
        decide(
            Some(&row),
            &enforced(),
            understands_relay_billing(Some("v0.8.225")),
            now
        ),
        Decision::Refuse {
            since: "2026-11-01T00:00:00Z".into()
        }
    );
}

#[test]
fn nothing_is_refused_before_go_live() {
    let row = RelayBill::new("i1", R::Stopped);
    assert_eq!(
        decide(Some(&row), &BillingFlags::default(), true, at(T0)),
        Decision::Serve
    );
    assert_eq!(decide(None, &enforced(), true, at(T0)), Decision::Serve);
}

#[tokio::test]
async fn the_first_billed_call_starts_the_free_month_once() {
    let t = Memory::new();
    let now = at(T0);
    let flags = BillingFlags::default();
    let (row, made) = on_billed_call(
        &t,
        "i1",
        "d111.cloudfront.net",
        &["Acme".into()],
        &flags,
        now,
    )
    .await
    .unwrap();
    assert!(made);
    assert_eq!(row.state, R::FreeMonth);
    assert_eq!(row.free_until.as_deref(), Some("2027-01-11T10:00:00Z"));
    assert_eq!(row.free_accounts, vec!["acme".to_string()]);
    // A second call changes nothing.
    let (again, made) = on_billed_call(
        &t,
        "i1",
        "d111.cloudfront.net",
        &["acme".into()],
        &flags,
        now,
    )
    .await
    .unwrap();
    assert!(!made);
    assert_eq!(again, row);
    // Day 31: stopped without a sweep.
    let later = now + Duration::days(31);
    assert_eq!(effective_state(&row, later), R::Stopped);
    assert!(matches!(
        decide(Some(&row), &enforced(), true, later),
        Decision::Refuse { .. }
    ));
    assert_eq!(
        decide(Some(&row), &enforced(), true, now + Duration::days(29)),
        Decision::Serve
    );
}

#[tokio::test]
async fn a_new_install_on_a_used_distribution_or_account_starts_stopped() {
    let t = Memory::new();
    let now = at(T0);
    let flags = BillingFlags::default();
    on_billed_call(
        &t,
        "i1",
        "d111.cloudfront.net",
        &["acme".into()],
        &flags,
        now,
    )
    .await
    .unwrap();
    // Same CloudFront distribution, re-registered.
    let (row, _) = on_billed_call(&t, "i2", "d111.cloudfront.net", &[], &flags, now)
        .await
        .unwrap();
    assert_eq!(row.state, R::Stopped);
    assert!(row.free_until.is_none());
    // Same GitHub organisation, another distribution.
    let (row, _) = on_billed_call(
        &t,
        "i3",
        "d333.cloudfront.net",
        &["ACME".into()],
        &flags,
        now,
    )
    .await
    .unwrap();
    assert_eq!(row.state, R::Stopped);
    // A fresh one.
    let (row, _) = on_billed_call(
        &t,
        "i4",
        "d444.cloudfront.net",
        &["globex".into()],
        &flags,
        now,
    )
    .await
    .unwrap();
    assert_eq!(row.state, R::FreeMonth);
}

#[tokio::test]
async fn an_account_linked_during_the_free_month_is_used_up_or_stops_it() {
    let t = Memory::new();
    let now = at(T0);
    let flags = BillingFlags::default();
    on_billed_call(
        &t,
        "i1",
        "d111.cloudfront.net",
        &["acme".into()],
        &flags,
        now,
    )
    .await
    .unwrap();
    on_billed_call(&t, "i2", "d222.cloudfront.net", &[], &flags, now)
        .await
        .unwrap();
    // i2 links globex: globex's free month is now i2's.
    let (row, _) = on_billed_call(
        &t,
        "i2",
        "d222.cloudfront.net",
        &["globex".into()],
        &flags,
        now,
    )
    .await
    .unwrap();
    assert_eq!(row.state, R::FreeMonth);
    assert_eq!(row.free_accounts, vec!["globex".to_string()]);
    // i2 then links acme, whose free month i1 had: i2 stops.
    let (row, _) = on_billed_call(
        &t,
        "i2",
        "d222.cloudfront.net",
        &["globex".into(), "acme".into()],
        &flags,
        now,
    )
    .await
    .unwrap();
    assert_eq!(row.state, R::Stopped);
}

#[tokio::test]
async fn the_row_is_indexed_under_its_paying_team() {
    let t = Memory::new();
    let now = at(T0);
    on_billed_call(
        &t,
        "i1",
        "d1.cloudfront.net",
        &[],
        &BillingFlags::default(),
        now,
    )
    .await
    .unwrap();
    let item = t.item("HYBRID#i1", "RELAYBILL").unwrap();
    assert!(
        !item.contains_key("gsi1pk"),
        "no team yet: not in the index"
    );
    link_to_team(&t, &NoEffects, "i1", "TEAM#acme", "USER#dana", true, now)
        .await
        .unwrap();
    let item = t.item("HYBRID#i1", "RELAYBILL").unwrap();
    assert_eq!(item["gsi1pk"], json!("RELAYTEAM#TEAM#acme"));
    assert_eq!(item["gsi1sk"], json!("HYBRID#i1"));
    assert_eq!(item["state"], json!("included"));
    let mine = team_installs(&t, "TEAM#acme").await.unwrap();
    assert_eq!(mine.len(), 1);
    assert_eq!(mine[0].install(), "i1");
    // The 1a row type reads the same item.
    let old: crate::billing::types::RelayBillRow =
        serde_json::from_value(Value::Object(item)).unwrap();
    assert_eq!(old.state, R::Included);
    assert_eq!(old.billing_team.as_deref(), Some("TEAM#acme"));
}

#[tokio::test]
async fn team_moves_take_the_relay_along() {
    let t = Memory::new();
    let now = at(T0);
    link_to_team(&t, &NoEffects, "i1", "TEAM#acme", "USER#dana", true, now)
        .await
        .unwrap();
    let fx = RelayBilling {
        table: Arc::new(Memory::new()),
    };
    // (RelayBilling over its own table: no row there, nothing to do.)
    fx.relay_state("i1", R::PastDue).await.unwrap();

    // Restricted: still working.
    set_state(&t, &NoEffects, "i1", R::PastDue, now)
        .await
        .unwrap();
    let row = get(&t, "i1").await.unwrap().unwrap();
    assert_eq!(row.state, R::PastDue);
    assert!(relay_allowed(effective_state(&row, now)));
    // Paid again: included.
    set_state(&t, &NoEffects, "i1", R::Included, now)
        .await
        .unwrap();
    // Team ends: 30 days of grace, then stopped.
    set_state(&t, &NoEffects, "i1", R::Grace, now)
        .await
        .unwrap();
    let row = get(&t, "i1").await.unwrap().unwrap();
    assert_eq!(row.state, R::Grace);
    assert_eq!(row.grace_until.as_deref(), Some("2027-01-11T10:00:00Z"));
    assert_eq!(effective_state(&row, now + Duration::days(29)), R::Grace);
    assert_eq!(effective_state(&row, now + Duration::days(30)), R::Stopped);
}

#[tokio::test]
async fn kept_installs_stay_paid_when_team_ends() {
    let t = Memory::new();
    let now = at(T0);
    for i in ["i1", "i2"] {
        link_to_team(&t, &NoEffects, i, "TEAM#acme", "USER#dana", true, now)
            .await
            .unwrap();
    }
    mark_kept(&t, "TEAM#acme", &["i1".into()], now)
        .await
        .unwrap();
    set_state(&t, &NoEffects, "i1", R::Grace, now)
        .await
        .unwrap();
    set_state(&t, &NoEffects, "i2", R::Grace, now)
        .await
        .unwrap();
    assert_eq!(get(&t, "i1").await.unwrap().unwrap().state, R::Paid);
    assert_eq!(get(&t, "i2").await.unwrap().unwrap().state, R::Grace);
}

#[tokio::test]
async fn grandfathered_installs_never_move() {
    let t = Memory::new();
    let now = at(T0);
    let mut row = RelayBill::new("i1", R::Grandfathered);
    row.billing_team = Some("TEAM#acme".into());
    t.put(row.to_item(), Cond::Absent).await.unwrap();
    for s in [R::PastDue, R::Grace, R::Stopped, R::Included] {
        set_state(&t, &NoEffects, "i1", s, now).await.unwrap();
        assert_eq!(
            get(&t, "i1").await.unwrap().unwrap().state,
            R::Grandfathered
        );
    }
    // The launch script's bare row reads too.
    let t2 = Memory::new();
    let bare = json!({"pk": "HYBRID#i9", "sk": "RELAYBILL", "state": "grandfathered"});
    t2.put(bare.as_object().unwrap().clone(), Cond::Absent)
        .await
        .unwrap();
    let r = get(&t2, "i9").await.unwrap().unwrap();
    assert_eq!(r.state, R::Grandfathered);
    assert_eq!(decide(Some(&r), &enforced(), true, at(T0)), Decision::Serve);
}

#[tokio::test]
async fn a_link_works_once_and_five_wrong_codes_burn_it() {
    let t = Memory::new();
    let now = at(T0);
    let l = link_start(&t, "i1", now).await.unwrap();
    assert_eq!(l.code.len(), 6);
    assert!(l.code.chars().all(|c| c.is_ascii_digit()));
    assert_eq!(l.expires_at, "2026-12-12T11:00:00Z");
    assert_eq!(
        link_install(&t, &l.token, now).await.unwrap().as_deref(),
        Some("i1")
    );
    let wrong = if l.code == "000000" {
        "000001"
    } else {
        "000000"
    };
    for left in (1..MAX_WRONG_CODES).rev() {
        assert_eq!(
            take_link(&t, &l.token, wrong, now).await.unwrap(),
            CodeCheck::Wrong { left }
        );
    }
    assert_eq!(
        take_link(&t, &l.token, wrong, now).await.unwrap(),
        CodeCheck::Gone
    );
    // Burned: even the right code is refused.
    assert_eq!(
        take_link(&t, &l.token, &l.code, now).await.unwrap(),
        CodeCheck::Gone
    );

    let l = link_start(&t, "i1", now).await.unwrap();
    assert_eq!(
        take_link(&t, &l.token, &format!(" {} ", l.code), now)
            .await
            .unwrap(),
        CodeCheck::Taken {
            install: "i1".into()
        }
    );
    assert_eq!(
        take_link(&t, &l.token, &l.code, now).await.unwrap(),
        CodeCheck::Gone
    );

    // Expired after an hour.
    let l = link_start(&t, "i1", now).await.unwrap();
    let late = now + Duration::seconds(LINK_TTL_SECS);
    assert_eq!(link_install(&t, &l.token, late).await.unwrap(), None);
    assert_eq!(
        take_link(&t, &l.token, &l.code, late).await.unwrap(),
        CodeCheck::Gone
    );
    // Nothing secret is stored as typed.
    for item in t.all() {
        let s = Value::Object(item).to_string();
        assert!(!s.contains(&l.token) && !s.contains(&format!("\"{}\"", l.code)));
    }
}

fn team_row(state: State, sub_status: Option<&str>, qty: u64, team_item: bool) -> BillingRow {
    BillingRow {
        state,
        stripe_customer_id: Some("cus_TEST_ACME".into()),
        stripe_subscription_id: sub_status.map(|_| "sub_TEST_ACME".into()),
        subscription_status: sub_status.map(str::to_string),
        relay_item_id: (qty > 0).then(|| "si_TEST_RELAY".into()),
        relay_quantity: qty,
        team_item_id: team_item.then(|| "si_TEST_TEAM".into()),
        current_period_end: Some("2027-01-12T00:00:00Z".into()),
        version: 1,
        ..BillingRow::free("TEAM#acme")
    }
}

#[tokio::test]
async fn stopping_payment_keeps_the_relay_to_period_end() {
    let mut paid = RelayBill::new("i1", R::Paid);
    paid.billing_team = Some("TEAM#acme".into());
    assert_eq!(
        stop_paying_change(&team_row(State::Free, Some("active"), 2, false), &paid),
        StopPaying::Quantity {
            item: "si_TEST_RELAY".into(),
            quantity: 1
        }
    );
    assert_eq!(
        stop_paying_change(&team_row(State::Free, Some("active"), 1, false), &paid),
        StopPaying::CancelAtPeriodEnd {
            subscription: "sub_TEST_ACME".into()
        }
    );
    let included = RelayBill::new("i1", R::Included);
    assert_eq!(
        stop_paying_change(&team_row(State::Active, Some("active"), 0, true), &included),
        StopPaying::Nothing
    );

    let t = Memory::new();
    let now = at(T0);
    let mut row = paid.clone();
    put(&t, &mut row, now).await.unwrap();
    stop_paying(&t, "i1", Some("2027-01-12T00:00:00Z"), now)
        .await
        .unwrap();
    let row = get(&t, "i1").await.unwrap().unwrap();
    assert_eq!(row.state, R::Ended);
    assert_eq!(effective_state(&row, now), R::Ended);
    assert!(relay_allowed(effective_state(&row, now)));
    assert_eq!(
        effective_state(&row, at("2027-01-12T00:00:00Z")),
        R::Stopped
    );
}

#[tokio::test]
async fn the_sweep_writes_down_time_and_follows_relay_only_subscriptions() {
    let t = table_with(true).await;
    let now = at(T0);
    let flags = BillingFlags::default();
    // A free month that ended.
    on_billed_call(
        &t,
        "free",
        "d1.cloudfront.net",
        &[],
        &flags,
        now - Duration::days(31),
    )
    .await
    .unwrap();
    // A Free team paying for one install whose subscription went unpaid.
    let mut paid = RelayBill::new("paid", R::Paid);
    paid.billing_team = Some("TEAM#acme".into());
    put(&t, &mut paid, now).await.unwrap();
    t.put(
        row_to_item(&team_row(State::Free, Some("past_due"), 1, false)),
        Cond::Any,
    )
    .await
    .unwrap();
    let r = sweep(&t, &NoEffects, now).await;
    assert_eq!(r.errors, 0);
    assert_eq!(get(&t, "free").await.unwrap().unwrap().state, R::Stopped);
    let p = get(&t, "paid").await.unwrap().unwrap();
    assert_eq!(p.state, R::PastDue);
    assert!(relay_allowed(effective_state(&p, now)));
    // 44 days unpaid: grace.
    sweep(&t, &NoEffects, now + Duration::days(RELAY_UNPAID_DAYS)).await;
    assert_eq!(get(&t, "paid").await.unwrap().unwrap().state, R::Grace);
}

#[tokio::test]
async fn a_relay_checkout_settles_once_the_item_is_paid() {
    let t = Memory::new();
    let now = at(T0);
    link_to_team(&t, &NoEffects, "i1", "TEAM#acme", "USER#dana", false, now)
        .await
        .unwrap();
    t.put(
        row_to_item(&team_row(State::Free, Some("incomplete"), 1, false)),
        Cond::Any,
    )
    .await
    .unwrap();
    let r = settle_checkout(&t, &NoEffects, "i1", now)
        .await
        .unwrap()
        .unwrap();
    assert!(r.checkout_pending);
    t.put(
        row_to_item(&team_row(State::Free, Some("active"), 1, false)),
        Cond::Any,
    )
    .await
    .unwrap();
    let r = settle_checkout(&t, &NoEffects, "i1", now)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(r.state, R::Paid);
    assert!(!r.checkout_pending);
}

fn ok(body: Value) -> Result<Response, String> {
    Ok(Response {
        status: 200,
        body,
        should_retry: None,
    })
}

#[tokio::test]
async fn adding_an_install_to_an_existing_relay_subscription_is_charged_now() {
    let fake = Arc::new(Fake::new());
    fake.put(
        json!({"id": "sub_TEST_ACME", "object": "subscription", "status": "active",
        "customer": "cus_TEST_ACME", "metadata": {"installs": "i0"}}),
    );
    fake.script(
        "/v1/subscriptions/sub_TEST_ACME",
        ok(
            json!({"id": "sub_TEST_ACME", "object": "subscription", "status": "active",
            "customer": "cus_TEST_ACME", "metadata": {"installs": "i0"}}),
        ),
    );
    fake.script(
        "/v1/subscriptions/sub_TEST_ACME",
        ok(
            json!({"id": "sub_TEST_ACME", "status": "active", "pending_update": null,
            "latest_invoice": {"id": "in_TEST_0001", "amount_due": 1900}}),
        ),
    );
    let client = Client::new(fake.clone(), test_key());
    let team = team_row(State::Free, Some("active"), 1, false);
    let c = client.team(&team).unwrap();
    let r = charge_install(
        &c,
        &team,
        "cus_TEST_ACME",
        "price_TEST_RELAY_MONTH",
        Interval::Month,
        "i1",
        None,
        None,
        "key-1",
    )
    .await
    .unwrap();
    assert_eq!(r, RelayCharge::Paid);
    let w = fake.writes();
    assert_eq!(w.len(), 1);
    let p = &w[0].params.0;
    let has = |k: &str, v: &str| p.iter().any(|(a, b)| a == k && b == v);
    assert!(has("items[0][id]", "si_TEST_RELAY"));
    assert!(has("items[0][quantity]", "2"));
    assert!(has("proration_behavior", "always_invoice"));
    assert!(has("payment_behavior", "pending_if_incomplete"));
    assert!(has("metadata[installs]", "i0,i1"));
    assert!(w[0].idempotency_key.is_some());
}

#[tokio::test]
async fn a_relay_only_subscription_checks_the_total_first() {
    let fake = Arc::new(Fake::new());
    fake.script(
        "/v1/subscriptions",
        ok(json!({"id": "sub_TEST_NEW", "status": "incomplete",
            "latest_invoice": {"id": "in_TEST_0002", "amount_due": 2069,
                "confirmation_secret": {"client_secret": "secret_TEST_ONLY"}}})),
    );
    fake.put(json!({"id": "sub_TEST_NEW", "object": "subscription", "status": "incomplete"}));
    let client = Client::new(fake.clone(), test_key());
    let team = team_row(State::Free, None, 0, false);
    let c = client.team(&team).unwrap();
    let r = charge_install(
        &c,
        &team,
        "cus_TEST_ACME",
        "price_TEST_RELAY_MONTH",
        Interval::Month,
        "i1",
        Some(1900),
        None,
        "key-2",
    )
    .await
    .unwrap();
    assert_eq!(r, RelayCharge::TotalChanged { total: 2069 });
    // The incomplete subscription was canceled: nothing charged.
    assert!(fake
        .calls()
        .iter()
        .any(|c| c.method == Method::Delete && c.path == "/v1/subscriptions/sub_TEST_NEW"));

    let fake = Arc::new(Fake::new());
    fake.script(
        "/v1/subscriptions",
        ok(json!({"id": "sub_TEST_NEW", "status": "incomplete",
            "latest_invoice": {"id": "in_TEST_0002", "amount_due": 2069,
                "confirmation_secret": {"client_secret": "secret_TEST_ONLY"}}})),
    );
    let client = Client::new(fake.clone(), test_key());
    let c = client.team(&team).unwrap();
    let r = charge_install(
        &c,
        &team,
        "cus_TEST_ACME",
        "price_TEST_RELAY_MONTH",
        Interval::Month,
        "i1",
        Some(2069),
        None,
        "key-3",
    )
    .await
    .unwrap();
    assert_eq!(
        r,
        RelayCharge::Confirm {
            client_secret: "secret_TEST_ONLY".into()
        }
    );
    let p = &fake.writes()[0].params.0;
    assert!(p
        .iter()
        .any(|(a, b)| a == "payment_behavior" && b == "default_incomplete"));
    assert!(p
        .iter()
        .any(|(a, b)| a == "metadata[team_id]" && b == "TEAM#acme"));
}

#[test]
fn status_names_the_team_only_once_linked_and_dates_the_address() {
    let now = at(T0);
    let row = RelayBill::new("i1", R::FreeMonth);
    let s = status_view("i1", Some(&row), Some("Acme"), now);
    assert_eq!(s.billing_team_name, None);
    assert!(s.manage_url.ends_with("/relay/billing?install=i1"));
    let mut stopped = RelayBill::new("i1", R::Stopped);
    stopped.stopped_at = Some(T0.into());
    let s = status_view("i1", Some(&stopped), None, now);
    assert_eq!(s.state, R::Stopped);
    assert_eq!(s.address_until.as_deref(), Some("2027-01-11T10:00:00Z"));
    let mut linked = RelayBill::new("i1", R::Included);
    linked.billing_team = Some("TEAM#acme".into());
    let s = status_view("i1", Some(&linked), Some("Acme"), now);
    assert_eq!(s.billing_team_name.as_deref(), Some("Acme"));
}

#[tokio::test]
async fn relay_emails_go_once_to_the_install_admins_and_only_once_enforced() {
    use crate::billing::effects::Recording;
    use crate::billing::types::{FLAGS_PK, FLAGS_SK};
    let now = at(T0);
    let run = |enforced: bool| async move {
        let t = Memory::new();
        let mut flags = serde_json::to_value(BillingFlags {
            enforced,
            ..BillingFlags::default()
        })
        .unwrap();
        flags["pk"] = json!(FLAGS_PK);
        flags["sk"] = json!(FLAGS_SK);
        t.put(flags.as_object().unwrap().clone(), Cond::Any)
            .await
            .unwrap();
        on_billed_call(
            &t,
            "i1",
            "d1.cloudfront.net",
            &[],
            &BillingFlags::default(),
            now,
        )
        .await
        .unwrap();
        let fx = Recording::new();
        sweep(&t, &fx, now + Duration::days(24)).await;
        sweep(&t, &fx, now + Duration::days(25)).await;
        sweep(&t, &fx, now + Duration::days(31)).await;
        sweep(&t, &fx, now + Duration::days(32)).await;
        fx.calls()
            .into_iter()
            .filter_map(|c| c.strip_prefix("send:").map(str::to_string))
            .map(|c| c.split('|').take(2).collect::<Vec<_>>().join("|"))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        run(true).await,
        vec![
            "relay_billing_needed|HYBRID#i1".to_string(),
            "relay_stopped|HYBRID#i1".to_string()
        ]
    );
    assert!(run(false).await.is_empty(), "nothing before go-live");
}

/// Review finding 1: before go-live a billed call writes nothing (no row,
/// no free-month marker), so the launch script grandfathers every install
/// as it was; and the sweep moves nothing.
#[tokio::test]
async fn while_billing_is_off_the_gate_writes_nothing_and_the_sweep_moves_nothing() {
    let t = Memory::new();
    let off = BillingFlags::default();
    let now = at(T0);
    for i in 0..1000 {
        let (d, made) = gate(
            &t,
            &off,
            &format!("i{}", i % 7),
            "d1.cloudfront.net",
            &["acme".into()],
            true,
            now,
        )
        .await
        .unwrap();
        assert_eq!(d, Decision::Serve);
        assert!(made.is_none());
    }
    assert!(t.all().is_empty(), "nothing written while billing is off");

    // Rows that exist (staff, or from before) don't move while off.
    let t = table_with(false).await;
    let mut row = RelayBill::new("i1", R::FreeMonth);
    row.free_until = Some("2026-01-01T00:00:00Z".into());
    t.put(row.to_item(), Cond::Any).await.unwrap();
    let before = t.all();
    let out = sweep(&t, &NoEffects, now).await;
    assert_eq!(out.moved, 0);
    assert_eq!(t.all(), before, "the sweep changed nothing");

    // Once enforced, the first billed call starts the free month.
    let t = table_with(true).await;
    let (d, made) = gate(&t, &enforced(), "i1", "d1.cloudfront.net", &[], true, now)
        .await
        .unwrap();
    assert_eq!(d, Decision::Serve);
    assert_eq!(made.map(|r| r.state), Some(R::FreeMonth));
}

/// Review finding 3: a second checkout for an install already paid,
/// included, owed or free for good is refused.
#[test]
fn a_relay_checkout_is_refused_when_nothing_is_owed() {
    let now = at(T0);
    for (s, refused) in [
        (R::Paid, true),
        (R::Included, true),
        (R::PastDue, true),
        (R::Grandfathered, true),
        (R::FreeMonth, false),
        (R::Stopped, false),
        (R::Grace, false),
        (R::Ended, false),
    ] {
        let row = RelayBill::new("i1", s);
        assert_eq!(subscribe_refusal(&row, now).is_some(), refused, "{s:?}");
    }
}

/// Review finding 4: linking to another team while one pays for or
/// includes the install is refused until that team removes it.
#[tokio::test]
async fn another_team_cannot_take_an_install_a_team_still_pays_for() {
    let t = Memory::new();
    let now = at(T0);
    link_to_team(&t, &NoEffects, "i1", "TEAM#acme", "USER#dana", true, now)
        .await
        .unwrap();
    let e = link_to_team(&t, &NoEffects, "i1", "TEAM#globex", "USER#sam", false, now)
        .await
        .unwrap_err();
    assert_eq!(e, StoreError::Other(PAID_ELSEWHERE.into()));
    let row = get(&t, "i1").await.unwrap().unwrap();
    assert_eq!(row.billing_team.as_deref(), Some("TEAM#acme"), "unchanged");
    // A checkout started by one team blocks another too.
    link_to_team(&t, &NoEffects, "i2", "TEAM#acme", "USER#dana", false, now)
        .await
        .unwrap();
    assert!(
        link_to_team(&t, &NoEffects, "i2", "TEAM#globex", "USER#sam", false, now)
            .await
            .is_err()
    );
    // Removed by its team: another may take it.
    stop_paying(&t, "i1", None, now).await.unwrap();
    link_to_team(&t, &NoEffects, "i1", "TEAM#globex", "USER#sam", false, now)
        .await
        .unwrap();
    // The same team linking again is fine.
    link_to_team(&t, &NoEffects, "i1", "TEAM#globex", "USER#sam", false, now)
        .await
        .unwrap();
}

/// Review finding 6: the header only ever raises the stored release, and
/// the gate reads the newer of the two.
#[test]
fn the_release_is_never_lowered_and_the_gate_reads_the_newer() {
    assert!(version_newer("v0.8.226", "v0.8.225"));
    assert!(!version_newer("v0.8.100", "v0.8.225"));
    assert!(!version_newer("v0.8.225", "v0.8.225"));
    assert!(version_newer("v0.8.225", ""));
    assert!(!version_newer("junk", "v0.8.225"));
    assert!(understands_either(None, RELAY_BILLING_MIN_VERSION));
    assert!(understands_either(
        Some("v0.8.100"),
        RELAY_BILLING_MIN_VERSION
    ));
    assert!(understands_either(
        Some(RELAY_BILLING_MIN_VERSION),
        "v0.8.100"
    ));
    assert!(!understands_either(None, "v0.8.100"));
}
