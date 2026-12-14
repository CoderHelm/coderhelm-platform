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

fn prices() -> RelayPrices<'static> {
    RelayPrices {
        relay_month: "price_TEST_RELAY_MONTH",
        relay_year: "price_TEST_RELAY_YEAR",
        team_year: "price_TEST_TEAM_YEAR",
    }
}

/// Annual Team with one install, moving to monthly at the term's end (two
/// steps, 12.9).
fn annual_to_monthly(relay_qty: Option<u64>) -> crate::billing::stripe::Schedule {
    let mut first = vec![json!({"price": "price_TEST_TEAM_YEAR", "quantity": 1})];
    let mut then = vec![json!({"price": {"id": "price_TEST_TEAM_MONTH"}, "quantity": 1})];
    if let Some(q) = relay_qty {
        first.push(json!({"price": "price_TEST_RELAY_YEAR", "quantity": q}));
        then.push(json!({"price": "price_TEST_RELAY_MONTH", "quantity": q}));
    }
    serde_json::from_value(json!({
        "id": "sub_sched_TEST_1",
        "status": "active",
        "end_behavior": "release",
        "phases": [
            {"start_date": 1_797_033_600i64, "end_date": 1_828_569_600i64, "items": first},
            {"start_date": 1_828_569_600i64, "end_date": 1_831_248_000i64, "items": then},
        ],
    }))
    .unwrap()
}

fn param<'a>(p: &'a Params, k: &str) -> Option<&'a str> {
    p.0.iter().find(|(a, _)| a == k).map(|(_, b)| b.as_str())
}

#[test]
fn a_schedule_takes_one_more_install_in_every_step_at_its_own_interval() {
    // No relay yet: the annual step gets the annual relay, the monthly
    // step the monthly one; both steps' dates and the ending stay.
    let p = schedule_relay_params(&annual_to_monthly(None), prices(), 1, "always_invoice").unwrap();
    assert_eq!(
        param(&p, "phases[0][items][1][price]"),
        Some("price_TEST_RELAY_YEAR")
    );
    assert_eq!(param(&p, "phases[0][items][1][quantity]"), Some("1"));
    assert_eq!(
        param(&p, "phases[1][items][0][price]"),
        Some("price_TEST_TEAM_MONTH")
    );
    assert_eq!(
        param(&p, "phases[1][items][1][price]"),
        Some("price_TEST_RELAY_MONTH")
    );
    assert_eq!(param(&p, "phases[0][start_date]"), Some("1797033600"));
    assert_eq!(param(&p, "phases[1][end_date]"), Some("1831248000"));
    assert_eq!(param(&p, "end_behavior"), Some("release"));
    assert_eq!(param(&p, "proration_behavior"), Some("always_invoice"));
    // Two already: three in each step.
    let p =
        schedule_relay_params(&annual_to_monthly(Some(2)), prices(), 1, "always_invoice").unwrap();
    assert_eq!(param(&p, "phases[0][items][1][quantity]"), Some("3"));
    assert_eq!(param(&p, "phases[1][items][1][quantity]"), Some("3"));
}

#[test]
fn a_schedule_gives_up_one_install_without_credit_and_never_an_empty_step() {
    let p = schedule_relay_params(&annual_to_monthly(Some(2)), prices(), -1, "none").unwrap();
    assert_eq!(param(&p, "phases[0][items][1][quantity]"), Some("1"));
    assert_eq!(param(&p, "proration_behavior"), Some("none"));
    // The last install: its relay item leaves each step, Team stays.
    let p = schedule_relay_params(&annual_to_monthly(Some(1)), prices(), -1, "none").unwrap();
    assert_eq!(param(&p, "phases[0][items][1][price]"), None);
    assert_eq!(
        param(&p, "phases[1][items][0][price]"),
        Some("price_TEST_TEAM_MONTH")
    );
    // A cancel that keeps one install: its relay-only step would be empty.
    let mut keep = annual_to_monthly(Some(1));
    keep.phases[1]
        .items
        .retain(|i| i.price.as_ref().and_then(Value::as_str) == Some("price_TEST_RELAY_MONTH"));
    assert!(schedule_relay_params(&keep, prices(), -1, "none").is_none());
}

/// The subscription with its schedule (expanded), its last invoice
/// `in_TEST_OLD`, and the schedule's own metadata.
fn sub_with_schedule(sched_meta: Value) -> Value {
    let mut sched = serde_json::to_value(annual_to_monthly(Some(1))).unwrap();
    sched["metadata"] = sched_meta;
    json!({"id": "sub_TEST_ACME", "object": "subscription", "status": "active",
        "customer": "cus_TEST_ACME", "metadata": {"installs": "i0"},
        "latest_invoice": "in_TEST_OLD", "schedule": sched})
}

fn step_invoice(status: &str, total: i64) -> Value {
    json!({"id": "sub_TEST_ACME", "status": "active",
        "latest_invoice": {"id": "in_TEST_STEP", "status": status, "total": total,
            "amount_due": total, "confirmation_secret": {"client_secret": "pi_TEST_secret"}}})
}

#[tokio::test]
async fn adding_an_install_while_a_schedule_waits_edits_its_steps() {
    let fake = Arc::new(Fake::new());
    fake.script(
        "/v1/subscriptions/sub_TEST_ACME",
        ok(sub_with_schedule(json!({}))),
    );
    fake.script(
        "/v1/invoices/create_preview",
        ok(json!({"id": "upcoming", "amount_due": 1900})),
    );
    fake.script(
        "/v1/subscription_schedules/sub_sched_TEST_1",
        ok(serde_json::to_value(annual_to_monthly(Some(2))).unwrap()),
    );
    fake.script(
        "/v1/subscriptions/sub_TEST_ACME",
        ok(json!({"id": "sub_TEST_ACME"})),
    );
    fake.script(
        "/v1/subscriptions/sub_TEST_ACME",
        ok(step_invoice("paid", 1900)),
    );
    let client = Client::new(fake.clone(), test_key());
    let team = team_row(State::Active, Some("active"), 1, true);
    let c = client.team(&team).unwrap();
    let charge = ScheduleCharge {
        expected_total: Some(1900),
        payment_method: None,
    };
    let done = change_on_schedule(
        &c,
        "TEAM#acme",
        "sub_TEST_ACME",
        prices(),
        "i1",
        1,
        "key-9",
        charge,
    )
    .await
    .unwrap();
    assert_eq!(done, Some(RelayCharge::Paid));
    let w = fake.writes();
    assert_eq!(
        w.len(),
        3,
        "the preview, the schedule, then the installs list"
    );
    assert_eq!(w[0].path, "/v1/invoices/create_preview");
    assert_eq!(param(&w[0].params, "schedule"), Some("sub_sched_TEST_1"));
    assert_eq!(
        param(
            &w[0].params,
            "schedule_details[phases][0][items][1][quantity]"
        ),
        Some("2")
    );
    assert_eq!(w[1].path, "/v1/subscription_schedules/sub_sched_TEST_1");
    assert_eq!(
        param(&w[1].params, "phases[0][items][1][quantity]"),
        Some("2")
    );
    assert_eq!(
        param(&w[1].params, "phases[1][items][1][quantity]"),
        Some("2")
    );
    // The change carries its own mark, in the same update.
    assert_eq!(
        param(&w[1].params, "metadata[relay_change]"),
        Some(change_mark("relay_add_step", "i1", "key-9").as_str())
    );
    assert_eq!(param(&w[2].params, "metadata[installs]"), Some("i0,i1"));
    assert!(w.iter().all(|w| w.idempotency_key.is_some()));
}

#[tokio::test]
async fn a_retry_after_the_schedule_changed_never_adds_or_charges_again() {
    // The first try changed the schedule, then failed on the installs list.
    let mark = change_mark("relay_add_step", "i1", "key-9");
    let fake = Arc::new(Fake::new());
    fake.script(
        "/v1/subscriptions/sub_TEST_ACME",
        ok(sub_with_schedule(json!({"relay_change": mark}))),
    );
    fake.script(
        "/v1/subscriptions/sub_TEST_ACME",
        ok(json!({"id": "sub_TEST_ACME"})),
    );
    fake.script(
        "/v1/subscriptions/sub_TEST_ACME",
        ok(step_invoice("paid", 1900)),
    );
    let client = Client::new(fake.clone(), test_key());
    let team = team_row(State::Active, Some("active"), 1, true);
    let c = client.team(&team).unwrap();
    let charge = ScheduleCharge {
        expected_total: Some(1900),
        payment_method: None,
    };
    let done = change_on_schedule(
        &c,
        "TEAM#acme",
        "sub_TEST_ACME",
        prices(),
        "i1",
        1,
        "key-9",
        charge,
    )
    .await
    .unwrap();
    assert_eq!(done, Some(RelayCharge::Paid));
    let w = fake.writes();
    assert_eq!(w.len(), 1, "only the installs list: {w:?}");
    assert_eq!(param(&w[0].params, "metadata[installs]"), Some("i0,i1"));
}

#[tokio::test]
async fn a_schedule_change_whose_total_differs_charges_nothing() {
    let fake = Arc::new(Fake::new());
    fake.script(
        "/v1/subscriptions/sub_TEST_ACME",
        ok(sub_with_schedule(json!({}))),
    );
    fake.script(
        "/v1/invoices/create_preview",
        ok(json!({"id": "upcoming", "amount_due": 2300})),
    );
    let client = Client::new(fake.clone(), test_key());
    let team = team_row(State::Active, Some("active"), 1, true);
    let c = client.team(&team).unwrap();
    let charge = ScheduleCharge {
        expected_total: Some(1900),
        payment_method: None,
    };
    let done = change_on_schedule(
        &c,
        "TEAM#acme",
        "sub_TEST_ACME",
        prices(),
        "i1",
        1,
        "key-9",
        charge,
    )
    .await
    .unwrap();
    assert_eq!(done, Some(RelayCharge::TotalChanged { total: 2300 }));
    let w = fake.writes();
    assert_eq!(w.len(), 1, "only the preview");
    assert_eq!(w[0].path, "/v1/invoices/create_preview");
}

#[tokio::test]
async fn a_schedule_change_invoice_is_paid_with_the_card_or_confirmed() {
    let run = |pay: Result<Response, String>, pm: Option<&'static str>| async move {
        let fake = Arc::new(Fake::new());
        fake.script(
            "/v1/subscriptions/sub_TEST_ACME",
            ok(sub_with_schedule(json!({}))),
        );
        fake.script(
            "/v1/invoices/create_preview",
            ok(json!({"id": "upcoming", "amount_due": 1900})),
        );
        fake.script(
            "/v1/subscription_schedules/sub_sched_TEST_1",
            ok(serde_json::to_value(annual_to_monthly(Some(2))).unwrap()),
        );
        fake.script(
            "/v1/subscriptions/sub_TEST_ACME",
            ok(json!({"id": "sub_TEST_ACME"})),
        );
        fake.script(
            "/v1/subscriptions/sub_TEST_ACME",
            ok(step_invoice("open", 1900)),
        );
        fake.script("/v1/invoices/in_TEST_STEP/pay", pay);
        let client = Client::new(fake.clone(), test_key());
        let team = team_row(State::Active, Some("active"), 1, true);
        let c = client.team(&team).unwrap();
        let charge = ScheduleCharge {
            expected_total: Some(1900),
            payment_method: pm,
        };
        let r = change_on_schedule(
            &c,
            "TEAM#acme",
            "sub_TEST_ACME",
            prices(),
            "i1",
            1,
            "key-9",
            charge,
        )
        .await;
        let paid_with = fake
            .writes()
            .iter()
            .find(|w| w.path == "/v1/invoices/in_TEST_STEP/pay")
            .and_then(|w| param(&w.params, "payment_method").map(str::to_string));
        (r, paid_with)
    };
    let stripe_err = |code: &str| {
        Ok(Response {
            status: 402,
            body: json!({"error": {"type": "card_error", "code": code}}),
            should_retry: None,
        })
    };
    // The saved card pays it.
    let (r, with) = run(
        ok(json!({"id": "in_TEST_STEP", "status": "paid"})),
        Some("pm_TEST_SAVED"),
    )
    .await;
    assert_eq!(r.unwrap(), Some(RelayCharge::Paid));
    assert_eq!(with.as_deref(), Some("pm_TEST_SAVED"));
    // 3DS: the client confirms.
    let (r, _) = run(
        stripe_err("invoice_payment_intent_requires_action"),
        Some("pm_TEST_SAVED"),
    )
    .await;
    assert_eq!(
        r.unwrap(),
        Some(RelayCharge::Confirm {
            client_secret: "pi_TEST_secret".into()
        })
    );
    // A decline is the error, never "paid".
    let (r, _) = run(stripe_err("card_declined"), Some("pm_TEST_SAVED")).await;
    assert_eq!(r.unwrap_err().code(), Some("card_declined"));
    // No saved card: the client confirms the open invoice.
    let (r, with) = run(ok(json!({})), None).await;
    assert!(matches!(r.unwrap(), Some(RelayCharge::Confirm { .. })));
    assert_eq!(with, None);
}

#[test]
fn a_schedule_rewrite_keeps_each_steps_discounts_tax_and_metadata() {
    let mut sched = serde_json::to_value(annual_to_monthly(Some(1))).unwrap();
    sched["phases"][0]["discounts"] = json!([
        {"coupon": "TEST_COUPON", "discount": null, "promotion_code": null},
        {"coupon": null, "discount": {"id": "di_TEST_1"}, "promotion_code": null}
    ]);
    sched["phases"][0]["automatic_tax"] = json!({"enabled": true});
    sched["phases"][0]["metadata"] = json!({"team_id": "TEAM#acme"});
    sched["phases"][1]["automatic_tax"] = json!({"enabled": true});
    let sched: crate::billing::stripe::Schedule = serde_json::from_value(sched).unwrap();
    let p = schedule_relay_params(&sched, prices(), 1, "always_invoice").unwrap();
    assert_eq!(
        param(&p, "phases[0][discounts][0][coupon]"),
        Some("TEST_COUPON")
    );
    assert_eq!(
        param(&p, "phases[0][discounts][1][discount]"),
        Some("di_TEST_1")
    );
    assert_eq!(param(&p, "phases[0][automatic_tax][enabled]"), Some("true"));
    assert_eq!(param(&p, "phases[1][automatic_tax][enabled]"), Some("true"));
    assert_eq!(param(&p, "phases[0][metadata][team_id]"), Some("TEAM#acme"));
    assert_eq!(param(&p, "phases[1][discounts][0][coupon]"), None);
    // The preview asks the same change.
    let pp = schedule_preview_params(&sched, prices(), 1).unwrap();
    assert_eq!(
        param(&pp, "schedule_details[phases][0][discounts][0][coupon]"),
        Some("TEST_COUPON")
    );
    assert_eq!(
        param(&pp, "schedule_details[phases][0][automatic_tax][enabled]"),
        Some("true")
    );
    assert_eq!(
        param(&pp, "schedule_details[proration_behavior]"),
        Some("always_invoice")
    );
}

#[test]
fn the_step_running_now_sets_the_relay_interval() {
    let sched = annual_to_monthly(None);
    // In the annual step: yearly; in the monthly one after it: monthly.
    assert!(schedule_yearly(&sched, prices(), 1_800_000_000));
    assert!(!schedule_yearly(&sched, prices(), 1_830_000_000));
}

#[test]
fn a_relay_only_subscription_is_canceled_on_day_44_only() {
    let now = at(T0);
    let relay_only = team_row(State::Free, Some("past_due"), 1, false);
    let since = Some(now - Duration::days(RELAY_UNPAID_DAYS));
    assert!(super::relay_only(&relay_only));
    assert!(relay_only_cancel_due(&relay_only, since, now));
    // A day short, or never seen unpaid: not yet.
    assert!(!relay_only_cancel_due(
        &relay_only,
        Some(now - Duration::days(43)),
        now
    ));
    assert!(!relay_only_cancel_due(&relay_only, None, now));
    // Paid again, or a Team team (its own day 44 is the team's).
    assert!(!relay_only_cancel_due(
        &team_row(State::Free, Some("active"), 1, false),
        since,
        now
    ));
    assert!(!relay_only_cancel_due(
        &team_row(State::Restricted, Some("past_due"), 1, true),
        since,
        now
    ));
    // Already canceled: nothing left to cancel.
    assert!(!relay_only_cancel_due(
        &team_row(State::Free, Some("canceled"), 1, false),
        since,
        now
    ));
}

#[tokio::test]
async fn a_relay_only_team_is_unpaid_since_its_first_past_due_install() {
    let t = Memory::new();
    let now = at(T0);
    for (id, since) in [("a", 10), ("b", 20)] {
        let mut r = RelayBill::new(id, R::PastDue);
        r.billing_team = Some("TEAM#acme".into());
        r.past_due_since = Some(fmt(now - Duration::days(since)));
        put(&t, &mut r, now).await.unwrap();
    }
    assert_eq!(
        unpaid_since(&t, "TEAM#acme").await,
        Some(now - Duration::days(20))
    );
    assert_eq!(unpaid_since(&t, "TEAM#other").await, None);
}

#[test]
fn the_daily_sweep_cancels_relay_only_subscriptions_only_when_enforced() {
    let src = include_str!("../sweep.rs");
    let at = src.find("relay_only_cancel_due(").expect("the sweep asks");
    let before = &src[..at];
    assert!(before
        .rfind("flags.enforced && super::relay::relay_only(&row)")
        .is_some());
    assert!(src[at..].contains("cancel_unpaid(rec, &row, now)"));
}

/// Facts for an install that understands relay billing and whose emails
/// went `ending`/`releasing` days after the relay stopped.
fn facts_at(stopped: DateTime<Utc>, ending: Option<i64>, releasing: Option<i64>) -> AddressFacts {
    AddressFacts {
        understands: true,
        ending_sent: ending.map(|d| stopped + Duration::days(d)),
        releasing_sent: releasing.map(|d| stopped + Duration::days(d)),
    }
}

#[test]
fn an_unpaid_address_holds_after_30_days_and_is_released_after_60_more() {
    let stopped = at(T0);
    let mut row = RelayBill::new("i1", R::Stopped);
    row.stopped_at = Some(fmt(stopped));
    let day = |n: i64| stopped + Duration::days(n);
    // Both emails went on time (a week before each step).
    let f = facts_at(stopped, Some(23), Some(83));
    // Before go-live nothing moves, whatever the dates.
    assert_eq!(
        address_stage(Some(&row), false, day(200), &f),
        AddressStage::Keep
    );
    assert_eq!(
        address_stage(Some(&row), true, day(29), &f),
        AddressStage::Keep
    );
    assert_eq!(
        address_stage(Some(&row), true, day(30), &f),
        AddressStage::Hold
    );
    assert_eq!(
        address_stage(Some(&row), true, day(89), &f),
        AddressStage::Hold
    );
    assert_eq!(
        address_stage(Some(&row), true, day(90), &f),
        AddressStage::Release
    );
    // The row's own address date wins.
    row.address_until = Some(fmt(day(40)));
    let f40 = facts_at(stopped, Some(33), Some(93));
    assert_eq!(
        address_stage(Some(&row), true, day(35), &f40),
        AddressStage::Keep
    );
    assert_eq!(
        address_stage(Some(&row), true, day(40), &f40),
        AddressStage::Hold
    );
    // No row, a working relay, and grandfathered installs: always kept.
    assert_eq!(address_stage(None, true, day(200), &f), AddressStage::Keep);
    for s in [R::Paid, R::Included, R::Grandfathered, R::PastDue] {
        let mut r = RelayBill::new("i1", s);
        r.stopped_at = Some(fmt(stopped));
        assert_eq!(
            address_stage(Some(&r), true, day(200), &f),
            AddressStage::Keep,
            "{s:?}"
        );
    }
    // A free month that ran out stopped the relay that day.
    let mut free = RelayBill::new("i2", R::FreeMonth);
    free.free_until = Some(fmt(stopped));
    assert_eq!(stopped_since(&free, day(1)), Some(stopped));
    assert_eq!(
        address_stage(Some(&free), true, day(31), &f),
        AddressStage::Hold
    );
}

#[test]
fn an_install_too_old_for_relay_billing_keeps_its_address() {
    let stopped = at(T0);
    let mut row = RelayBill::new("i1", R::Stopped);
    row.stopped_at = Some(fmt(stopped));
    let mut f = facts_at(stopped, Some(23), Some(83));
    f.understands = false;
    for d in [30, 90, 400] {
        assert_eq!(
            address_stage(Some(&row), true, stopped + Duration::days(d), &f),
            AddressStage::Keep
        );
        assert_eq!(
            address_notice(&row, true, stopped + Duration::days(d), &f),
            None
        );
    }
}

#[test]
fn an_address_step_waits_a_full_week_after_its_email_went() {
    let stopped = at(T0);
    let mut row = RelayBill::new("i1", R::Stopped);
    row.stopped_at = Some(fmt(stopped));
    let day = |n: i64| stopped + Duration::days(n);
    // No email went: never held, never released.
    let none = facts_at(stopped, None, None);
    assert_eq!(
        address_stage(Some(&row), true, day(200), &none),
        AddressStage::Keep
    );
    // The ending email went late (day 40): held from day 47, not before.
    let late = facts_at(stopped, Some(40), None);
    assert_eq!(
        address_stage(Some(&row), true, day(46), &late),
        AddressStage::Keep
    );
    assert_eq!(
        address_stage(Some(&row), true, day(47), &late),
        AddressStage::Hold
    );
    // Past day 90 but the release email never went: still held.
    assert_eq!(
        address_stage(Some(&row), true, day(120), &late),
        AddressStage::Hold
    );
    // It went on day 100: released from day 107.
    let rel = facts_at(stopped, Some(40), Some(100));
    assert_eq!(
        address_stage(Some(&row), true, day(106), &rel),
        AddressStage::Hold
    );
    assert_eq!(
        address_stage(Some(&row), true, day(107), &rel),
        AddressStage::Release
    );
}

#[test]
fn the_address_emails_go_a_week_before_each_step() {
    let stopped = at(T0);
    let mut row = RelayBill::new("i1", R::Stopped);
    row.stopped_at = Some(fmt(stopped));
    let day = |n: i64| stopped + Duration::days(n);
    let none = facts_at(stopped, None, None);
    assert_eq!(address_notice(&row, true, day(22), &none), None);
    let (t, key) = address_notice(&row, true, day(23), &none).unwrap();
    assert_eq!(t, Template::RelayAddressEnding);
    assert_eq!(key, fmt(day(30)));
    // Still due when it couldn't go on time (the holding page waits).
    let (t, _) = address_notice(&row, true, day(50), &none).unwrap();
    assert_eq!(t, Template::RelayAddressEnding);
    let ended = facts_at(stopped, Some(23), None);
    assert_eq!(address_notice(&row, true, day(30), &ended), None);
    let (t, key) = address_notice(&row, true, day(83), &ended).unwrap();
    assert_eq!(t, Template::RelayAddressReleasing);
    assert_eq!(key, fmt(day(90)));
    assert_eq!(
        address_notice(&row, true, day(90), &facts_at(stopped, Some(23), Some(83))),
        None
    );
    // Not before go-live, and never for a grandfathered install.
    assert_eq!(address_notice(&row, false, day(23), &none), None);
    let mut gf = row.clone();
    gf.state = R::Grandfathered;
    assert_eq!(address_notice(&gf, true, day(23), &none), None);
}

/// Effects whose emails reach nobody, recording staff alerts.
#[derive(Default)]
struct NoOneToEmail(std::sync::Mutex<Vec<String>>);

#[async_trait::async_trait]
impl BillingEffects for NoOneToEmail {
    async fn wake_plan_waiters(&self, _: &str) -> Result<(), String> {
        Ok(())
    }
    async fn pause_repos(
        &self,
        _: &str,
        _: Vec<crate::billing::effects::RepoId>,
    ) -> Result<(), String> {
        Ok(())
    }
    async fn resume_repos(&self, _: &str) -> Result<(), String> {
        Ok(())
    }
    async fn relay_state(&self, _: &str, _: R) -> Result<(), String> {
        Ok(())
    }
    async fn send(&self, _: Template, _: &str, _: &str) -> Result<(), String> {
        Err(crate::billing::effects::NO_RECIPIENTS.into())
    }
    async fn refresh_support_queue(&self, _: &str) -> Result<(), String> {
        Ok(())
    }
    async fn staff_alert(&self, team: &str, name: &str, _: &str) -> Result<(), String> {
        self.0.lock().unwrap().push(format!("{team}|{name}"));
        Ok(())
    }
}

#[tokio::test]
async fn an_address_email_nobody_gets_keeps_the_address_and_alerts_staff_once() {
    let t = table_with(true).await;
    let stopped = at(T0);
    let mut row = RelayBill::new("i1", R::Stopped);
    row.stopped_at = Some(fmt(stopped));
    let fx = NoOneToEmail::default();
    for d in [23, 24, 40, 200] {
        let now = stopped + Duration::days(d);
        let f = address_notices(&t, &fx, &row, now, true).await;
        assert_eq!(f.ending_sent, None, "never marked sent");
        assert_eq!(address_stage(Some(&row), true, now, &f), AddressStage::Keep);
    }
    assert_eq!(
        *fx.0.lock().unwrap(),
        vec![format!("HYBRID#i1|{ADDRESS_NO_ONE_ALERT}")]
    );
}

#[tokio::test]
async fn a_sent_address_email_holds_the_address_a_week_later() {
    use crate::billing::effects::Recording;
    let t = table_with(true).await;
    let stopped = at(T0);
    let mut row = RelayBill::new("i1", R::Stopped);
    row.stopped_at = Some(fmt(stopped));
    let fx = Recording::new();
    // Too old: no email, kept.
    let old = address_notices(&t, &fx, &row, stopped + Duration::days(23), false).await;
    assert!(fx.sent().is_empty());
    assert_eq!(old.ending_sent, None);
    // The email goes on day 23 and is read back as sent.
    let f = address_notices(&t, &fx, &row, stopped + Duration::days(23), true).await;
    assert_eq!(fx.sent(), vec!["relay_address_ending"]);
    assert!(f.ending_sent.is_some());
}

struct Replays(std::sync::Mutex<Vec<String>>);

#[async_trait::async_trait]
impl ReplaySide for Replays {
    async fn replay(&self, install: &str) {
        self.0.lock().unwrap().push(install.to_string());
    }
}

#[tokio::test]
async fn a_relay_paid_again_asks_for_its_held_events() {
    let asked = Arc::new(Replays(std::sync::Mutex::new(Vec::new())));
    set_replay(asked.clone());
    let t = Memory::new();
    let now = at(T0);
    let mut row = RelayBill::new("held-1", R::Stopped);
    row.stopped_at = Some(T0.into());
    put(&t, &mut row, now).await.unwrap();
    set_state(&t, &NoEffects, "held-1", R::Paid, now)
        .await
        .unwrap();
    // Another install's move that gives nothing back asks nothing.
    let mut other = RelayBill::new("held-2", R::Paid);
    put(&t, &mut other, now).await.unwrap();
    set_state(&t, &NoEffects, "held-2", R::Grace, now)
        .await
        .unwrap();
    let got = asked.0.lock().unwrap().clone();
    assert!(got.contains(&"held-1".to_string()), "{got:?}");
    assert!(!got.contains(&"held-2".to_string()), "{got:?}");
    assert!(restores(R::Stopped, R::Included));
    assert!(!restores(R::Stopped, R::Stopped));
    assert!(!restores(R::Paid, R::Included));
}

#[test]
fn the_relay_preview_prices_one_more_install_the_way_the_charge_will() {
    let req = crate::billing::api::RelayPreviewRequest {
        install_id: "i1".into(),
        interval: Interval::Month,
        address: None,
        tax_id: None,
    };
    let has = |p: &Params, k: &str, v: &str| p.0.iter().any(|(a, b)| a == k && b == v);
    // On the team's subscription with two installs: three, prorated now,
    // on the team's own customer.
    let p = crate::billing::routes::relay::preview_params(
        &team_row(State::Free, Some("active"), 2, false),
        "price_TEST_RELAY_MONTH",
        &req,
    );
    assert!(has(&p, "subscription", "sub_TEST_ACME"));
    assert!(has(
        &p,
        "subscription_details[items][0][id]",
        "si_TEST_RELAY"
    ));
    assert!(has(&p, "subscription_details[items][0][quantity]", "3"));
    assert!(has(
        &p,
        "subscription_details[proration_behavior]",
        "always_invoice"
    ));
    assert!(has(&p, "customer", "cus_TEST_ACME"));
    assert!(has(&p, "automatic_tax[enabled]", "true"));
    // No subscription yet: a relay-only one.
    let p = crate::billing::routes::relay::preview_params(
        &team_row(State::Free, None, 0, false),
        "price_TEST_RELAY_MONTH",
        &req,
    );
    assert!(!p.0.iter().any(|(k, _)| k == "subscription"));
    assert!(has(
        &p,
        "subscription_details[items][0][price]",
        "price_TEST_RELAY_MONTH"
    ));
}
