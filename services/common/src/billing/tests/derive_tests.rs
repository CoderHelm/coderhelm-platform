//! `derive()`: one test per rule of 11.2, one per transition of 11.3, every
//! illegal transition, the day arithmetic, and a randomized property run.

use super::*;
use crate::billing::effects::{Effect, Template};
use crate::billing::sweep;
use crate::billing::types::{BillingFlags, BillingRow, Plan, RelayState, State};
use serde_json::{json, Value};

const NOW: &str = "2026-12-11T12:00:00Z";

pub(crate) fn prices() -> PriceIds {
    PriceIds {
        team_month: "price_TEST_TEAM_MONTH".into(),
        team_year: "price_TEST_TEAM_YEAR".into(),
        relay_month: "price_TEST_RELAY_MONTH".into(),
        relay_year: "price_TEST_RELAY_YEAR".into(),
    }
}

fn t(s: &str) -> DateTime<Utc> {
    parse_time(s).unwrap()
}

fn ts(s: &str) -> i64 {
    t(s).timestamp()
}

fn item(price: &str, interval: &str, qty: u64) -> Value {
    json!({
        "id": format!("si_TEST_{}", price.trim_start_matches("price_TEST_")),
        "price": {"id": price, "recurring": {"interval": interval}},
        "quantity": qty,
        "current_period_start": ts("2026-12-01T00:00:00Z"),
        "current_period_end": ts("2027-01-01T00:00:00Z"),
    })
}

fn sub_json(status: &str) -> Value {
    json!({
        "id": "sub_TEST_ACME",
        "object": "subscription",
        "customer": "cus_TEST_ACME",
        "status": status,
        "created": ts("2026-12-01T00:00:00Z"),
        "cancel_at_period_end": false,
        "items": {"data": [item("price_TEST_TEAM_MONTH", "month", 1)]},
        "metadata": {"team_id": "TEAM#acme"},
    })
}

fn sub(status: &str) -> Subscription {
    serde_json::from_value(sub_json(status)).unwrap()
}

fn invoice(status: &str) -> Invoice {
    serde_json::from_value(json!({
        "id": "in_TEST_0001",
        "object": "invoice",
        "status": status,
        "attempt_count": 1,
        "status_transitions": {"finalized_at": ts("2026-12-01T01:00:00Z")},
    }))
    .unwrap()
}

fn snap(s: Option<Subscription>, inv: Option<Invoice>) -> Snapshot {
    Snapshot {
        subscription: s,
        invoice: inv,
        customer: None,
    }
}

fn row(state: State) -> BillingRow {
    let mut r = BillingRow::free("TEAM#acme");
    r.state = state;
    r.plan = state.plan();
    r.stripe_customer_id = Some("cus_TEST_ACME".into());
    r.stripe_subscription_id = Some("sub_TEST_ACME".into());
    r
}

fn run(old: &BillingRow, s: &Snapshot) -> (BillingRow, Option<&'static str>) {
    derive(old, s, &prices(), &BillingFlags::default(), t(NOW))
}

fn state(old: State, s: &Snapshot) -> State {
    run(&row(old), s).0.state
}

fn templates(from: State, to: State) -> Vec<Template> {
    let tr = Transition {
        from,
        to,
        reason: "test".into(),
        object_id: Some("in_TEST_0001".into()),
    };
    effects_for(&tr, &row(from), &row(to), vec![])
        .into_iter()
        .filter_map(|(e, _)| match e {
            Effect::Send { template } => Some(template),
            _ => None,
        })
        .collect()
}

fn has_effect(from: State, to: State, want: &Effect) -> bool {
    let tr = Transition {
        from,
        to,
        reason: "test".into(),
        object_id: None,
    };
    effects_for(&tr, &row(from), &row(to), vec![])
        .iter()
        .any(|(e, _)| e == want)
}

// ── 11.2, rule by rule ──────────────────────────────────────────────────────

#[test]
fn rule_1_internal_wins_over_everything() {
    let mut r = row(State::Active);
    r.internal = true;
    r.dispute_block = true;
    let (out, refused) = run(&r, &snap(Some(sub("past_due")), Some(invoice("open"))));
    assert_eq!(out.state, State::Internal);
    assert_eq!(out.plan, Plan::Team);
    assert_eq!(refused, None);
}

#[test]
fn rule_2_dispute_block_is_disputed() {
    let mut r = row(State::Active);
    r.dispute_block = true;
    assert_eq!(
        run(&r, &snap(Some(sub("active")), Some(invoice("paid"))))
            .0
            .state,
        State::Disputed
    );
}

#[test]
fn rule_3_no_subscription_canceled_or_expired_is_free() {
    assert_eq!(state(State::Free, &snap(None, None)), State::Free);
    assert_eq!(
        state(State::Canceling, &snap(Some(sub("canceled")), None)),
        State::Free
    );
    assert_eq!(
        state(
            State::CheckoutPending,
            &snap(Some(sub("incomplete_expired")), None)
        ),
        State::Free
    );
}

#[test]
fn rule_3b_a_relay_only_subscription_gives_no_team_state() {
    let mut s = sub_json("active");
    s["items"]["data"] = json!([item("price_TEST_RELAY_MONTH", "month", 2)]);
    let s: Subscription = serde_json::from_value(s).unwrap();
    let (out, _) = run(&row(State::Free), &snap(Some(s), Some(invoice("paid"))));
    assert_eq!(out.state, State::Free);
    assert_eq!(out.relay_quantity, 2);
    assert_eq!(out.relay_item_id.as_deref(), Some("si_TEST_RELAY_MONTH"));
    assert_eq!(out.team_item_id, None);
    assert_eq!(out.subscription_status.as_deref(), Some("active"));
}

#[test]
fn rule_4_incomplete_is_checkout_pending() {
    assert_eq!(
        state(
            State::Free,
            &snap(Some(sub("incomplete")), Some(invoice("open")))
        ),
        State::CheckoutPending
    );
}

#[test]
fn rule_5_unpaid_is_restricted_with_restricted_at_kept() {
    let (out, _) = run(
        &row(State::PastDue),
        &snap(Some(sub("unpaid")), Some(invoice("open"))),
    );
    assert_eq!(out.state, State::Restricted);
    assert_eq!(out.plan, Plan::Free);
    let first = out.restricted_at.clone().unwrap();
    // Seen again later: the first time stays.
    let later = derive(
        &out,
        &snap(Some(sub("unpaid")), Some(invoice("open"))),
        &prices(),
        &BillingFlags::default(),
        t("2026-12-20T00:00:00Z"),
    )
    .0;
    assert_eq!(later.restricted_at.unwrap(), first);
}

#[test]
fn rule_6_past_due_under_14_days_then_restricted() {
    // The invoice was finalized (first attempt) on Dec 1 01:00.
    let s = snap(Some(sub("past_due")), Some(invoice("open")));
    let at = |now: &str| {
        derive(
            &row(State::Active),
            &s,
            &prices(),
            &BillingFlags::default(),
            t(now),
        )
        .0
    };
    assert_eq!(at("2026-12-15T00:59:59Z").state, State::PastDue);
    let r = at("2026-12-15T01:00:00Z");
    assert_eq!(r.state, State::Restricted);
    assert_eq!(r.past_due_since.as_deref(), Some("2026-12-01T01:00:00Z"));
    assert_eq!(r.restricted_at.as_deref(), Some("2026-12-15T01:00:00Z"));
    assert_eq!(r.open_invoice_id.as_deref(), Some("in_TEST_0001"));
}

#[test]
fn rule_6_past_due_falls_back_to_first_seen() {
    let mut inv = invoice("open");
    inv.status_transitions.finalized_at = None;
    let (out, _) = run(&row(State::Active), &snap(Some(sub("past_due")), Some(inv)));
    assert_eq!(out.state, State::PastDue);
    assert_eq!(out.past_due_since.as_deref(), Some(NOW));
}

#[test]
fn rule_7_active_and_canceling() {
    assert_eq!(
        state(
            State::Active,
            &snap(Some(sub("active")), Some(invoice("paid")))
        ),
        State::Active
    );
    let mut s = sub("active");
    s.cancel_at_period_end = true;
    assert_eq!(
        state(State::Active, &snap(Some(s), Some(invoice("paid")))),
        State::Canceling
    );
    let mut s = sub("active");
    s.cancel_at = Some(ts("2027-01-01T00:00:00Z"));
    assert_eq!(
        state(State::Active, &snap(Some(s), Some(invoice("paid")))),
        State::Canceling
    );
    // Trialing is treated as active.
    assert_eq!(
        state(
            State::Active,
            &snap(Some(sub("trialing")), Some(invoice("paid")))
        ),
        State::Active
    );
}

#[test]
fn rule_8_paused_is_restricted() {
    assert_eq!(
        state(
            State::Active,
            &snap(Some(sub("paused")), Some(invoice("paid")))
        ),
        State::Restricted
    );
}

// ── 11.3, transition by transition ──────────────────────────────────────────

#[test]
fn t1_free_to_checkout_pending_sends_nothing() {
    assert_eq!(
        state(
            State::Free,
            &snap(Some(sub("incomplete")), Some(invoice("open")))
        ),
        State::CheckoutPending
    );
    assert!(templates(State::Free, State::CheckoutPending).is_empty());
}

#[test]
fn t2_first_invoice_paid_starts_team_and_wakes_work() {
    let mut r = row(State::CheckoutPending);
    r.checkout_lock = Some("req-1".into());
    r.checkout_lock_by = Some("Dana Lee".into());
    let (out, _) = run(&r, &snap(Some(sub("active")), Some(invoice("paid"))));
    assert_eq!(out.state, State::Active);
    assert_eq!(out.checkout_lock, None, "the lease ends with the attempt");
    assert_eq!(
        templates(State::CheckoutPending, State::Active),
        vec![Template::SubscriptionStarted]
    );
    assert!(has_effect(
        State::CheckoutPending,
        State::Active,
        &Effect::WakePlanWaiters
    ));
    assert!(has_effect(
        State::CheckoutPending,
        State::Active,
        &Effect::ResumeRepos
    ));
    assert!(has_effect(
        State::CheckoutPending,
        State::Active,
        &Effect::RelayTeam {
            state: RelayState::Included
        }
    ));
}

#[test]
fn t3_checkout_expired_is_free_and_quiet() {
    let mut r = row(State::CheckoutPending);
    r.checkout_lock = Some("req-1".into());
    let (out, _) = run(&r, &snap(Some(sub("incomplete_expired")), None));
    assert_eq!(out.state, State::Free);
    assert_eq!(out.checkout_lock, None);
    assert!(templates(State::CheckoutPending, State::Free).is_empty());
}

#[test]
fn t4_and_t19_paid_at_once_from_free() {
    assert_eq!(
        state(
            State::Free,
            &snap(Some(sub("active")), Some(invoice("paid")))
        ),
        State::Active
    );
    assert_eq!(
        templates(State::Free, State::Active),
        vec![Template::SubscriptionStarted]
    );
}

#[test]
fn t5_t6_cancel_and_undo() {
    let mut s = sub("active");
    s.cancel_at_period_end = true;
    assert_eq!(
        state(State::Active, &snap(Some(s), Some(invoice("paid")))),
        State::Canceling
    );
    assert_eq!(
        templates(State::Active, State::Canceling),
        vec![Template::CancelScheduled]
    );
    assert_eq!(
        state(
            State::Canceling,
            &snap(Some(sub("active")), Some(invoice("paid")))
        ),
        State::Active
    );
    assert_eq!(
        templates(State::Canceling, State::Active),
        vec![Template::CancelUndone]
    );
}

#[test]
fn t7_period_end_downgrades() {
    assert_eq!(
        state(State::Canceling, &snap(Some(sub("canceled")), None)),
        State::Free
    );
    assert_eq!(
        templates(State::Canceling, State::Free),
        vec![Template::SubscriptionEnded]
    );
    assert!(has_effect(
        State::Canceling,
        State::Free,
        &Effect::PauseRepos { keep: vec![] }
    ));
    assert!(has_effect(
        State::Canceling,
        State::Free,
        &Effect::RelayTeam {
            state: RelayState::Grace
        }
    ));
}

#[test]
fn t8_renewal_fails() {
    assert_eq!(
        state(
            State::Active,
            &snap(Some(sub("past_due")), Some(invoice("open")))
        ),
        State::PastDue
    );
    assert_eq!(
        templates(State::Active, State::PastDue),
        vec![Template::PaymentFailed]
    );
}

#[test]
fn t9_retries_stay_past_due_without_an_email_per_attempt() {
    let mut r = row(State::PastDue);
    r.past_due_since = Some("2026-12-01T01:00:00Z".into());
    r.open_invoice_id = Some("in_TEST_0001".into());
    let mut inv = invoice("open");
    inv.attempt_count = 3;
    let (out, _) = run(&r, &snap(Some(sub("past_due")), Some(inv)));
    assert_eq!(out.state, State::PastDue);
    assert_eq!(out.open_invoice_attempts, 3);
    assert!(templates(State::PastDue, State::PastDue).is_empty());
}

#[test]
fn t9_reminders_on_day_7_and_day_12_come_from_the_sweep() {
    let mut r = row(State::PastDue);
    r.past_due_since = Some("2026-12-01T01:00:00Z".into());
    r.open_invoice_id = Some("in_TEST_0001".into());
    let f = BillingFlags::default();
    let sent = |now: &str| -> Vec<Template> {
        sweep::timed_notices(&r, &f, t(now))
            .into_iter()
            .filter_map(|(e, _)| match e {
                Effect::Send { template } => Some(template),
                _ => None,
            })
            .collect()
    };
    assert!(sent("2026-12-07T23:00:00Z").is_empty());
    assert_eq!(
        sent("2026-12-08T01:00:00Z"),
        vec![Template::PaymentFailedReminder]
    );
    assert_eq!(
        sent("2026-12-13T01:00:00Z"),
        vec![
            Template::PaymentFailedReminder,
            Template::PaymentFailedFinal
        ]
    );
}

#[test]
fn t10_recovered() {
    assert_eq!(
        state(
            State::PastDue,
            &snap(Some(sub("active")), Some(invoice("paid")))
        ),
        State::Active
    );
    assert_eq!(
        templates(State::PastDue, State::Active),
        vec![Template::PaymentRecovered]
    );
    let (out, _) = run(
        &row(State::PastDue),
        &snap(Some(sub("active")), Some(invoice("paid"))),
    );
    assert_eq!(out.past_due_since, None);
    assert_eq!(out.open_invoice_id, None);
}

#[test]
fn t11_restricted_on_day_14() {
    assert_eq!(
        templates(State::PastDue, State::Restricted),
        vec![Template::TeamRestricted, Template::RelayPaymentWarning]
    );
    assert!(has_effect(
        State::PastDue,
        State::Restricted,
        &Effect::PauseRepos { keep: vec![] }
    ));
    assert!(has_effect(
        State::PastDue,
        State::Restricted,
        &Effect::RelayTeam {
            state: RelayState::PastDue
        }
    ));
}

#[test]
fn t12_restore_after_restriction() {
    assert_eq!(
        state(
            State::Restricted,
            &snap(Some(sub("active")), Some(invoice("paid")))
        ),
        State::Active
    );
    assert_eq!(
        templates(State::Restricted, State::Active),
        vec![Template::PaymentRecovered]
    );
    assert!(has_effect(
        State::Restricted,
        State::Active,
        &Effect::WakePlanWaiters
    ));
}

#[test]
fn t13_day_44_cancel_is_free() {
    assert_eq!(
        state(State::Restricted, &snap(Some(sub("canceled")), None)),
        State::Free
    );
    assert_eq!(
        templates(State::Restricted, State::Free),
        vec![Template::SubscriptionEndedUnpaid]
    );
    let mut r = row(State::Restricted);
    r.restricted_at = Some("2026-12-15T01:00:00Z".into());
    let f = BillingFlags::default();
    assert!(!sweep::unpaid_cancel_due(&r, &f, t("2027-01-14T00:59:59Z")));
    assert!(sweep::unpaid_cancel_due(&r, &f, t("2027-01-14T01:00:00Z")));
}

#[test]
fn t14_dispute_from_each_paying_state() {
    for from in [
        State::Active,
        State::Canceling,
        State::PastDue,
        State::Restricted,
    ] {
        let mut r = row(from);
        r.dispute_block = true;
        assert_eq!(
            run(&r, &snap(Some(sub("active")), Some(invoice("paid"))))
                .0
                .state,
            State::Disputed,
            "{from:?}"
        );
        assert_eq!(
            templates(from, State::Disputed),
            vec![Template::DisputeOpened]
        );
        assert!(has_effect(from, State::Disputed, &Effect::PauseCollection));
    }
}

#[test]
fn t15_dispute_cleared_returns_to_the_derived_state() {
    let mut r = row(State::Disputed);
    r.dispute_block = false;
    assert_eq!(
        run(&r, &snap(Some(sub("active")), Some(invoice("paid"))))
            .0
            .state,
        State::Active
    );
}

#[test]
fn t16_dispute_lost_and_canceled_is_free_and_still_blocked() {
    let mut r = row(State::Disputed);
    r.dispute_block = true;
    let (out, _) = run(&r, &snap(Some(sub("canceled")), None));
    assert_eq!(
        out.state,
        State::Disputed,
        "the block keeps the team disputed"
    );
    r.dispute_block = false;
    assert_eq!(
        run(&r, &snap(Some(sub("canceled")), None)).0.state,
        State::Free
    );
}

#[test]
fn t17_marked_internal_from_any_state() {
    for from in State::ALL {
        let mut r = row(from);
        r.internal = true;
        assert_eq!(
            run(&r, &snap(Some(sub("past_due")), None)).0.state,
            State::Internal
        );
    }
}

#[test]
fn t18_unmarked_internal_mails_the_team() {
    assert_eq!(
        templates(State::Internal, State::Free),
        vec![Template::PlanChangedByStaff]
    );
}

#[test]
fn t21_changes_within_active_keep_active_and_mirror_the_fields() {
    let mut s = sub_json("active");
    s["items"]["data"] = json!([
        item("price_TEST_TEAM_YEAR", "year", 1),
        item("price_TEST_RELAY_YEAR", "year", 3)
    ]);
    let s: Subscription = serde_json::from_value(s).unwrap();
    let (out, _) = run(&row(State::Active), &snap(Some(s), Some(invoice("paid"))));
    assert_eq!(out.state, State::Active);
    assert_eq!(out.interval, Some(crate::billing::types::Interval::Year));
    assert_eq!(out.relay_quantity, 3);
    assert_eq!(
        out.current_period_end.as_deref(),
        Some("2027-01-01T00:00:00Z")
    );
    assert!(templates(State::Active, State::Active).is_empty());
}

#[test]
fn every_transition_writes_one_audit_entry() {
    for from in State::ALL {
        for to in State::ALL {
            let tr = Transition {
                from,
                to,
                reason: "x".into(),
                object_id: None,
            };
            let audits = effects_for(&tr, &row(from), &row(to), vec![])
                .into_iter()
                .filter(|(e, _)| matches!(e, Effect::Audit { .. }))
                .count();
            assert_eq!(audits, usize::from(from != to), "{from:?} to {to:?}");
        }
    }
}

// ── Illegal transitions ─────────────────────────────────────────────────────

#[test]
fn internal_never_leaves_through_derive() {
    for to in State::ALL.into_iter().filter(|s| *s != State::Internal) {
        assert!(
            illegal(State::Internal, to, &row(State::Internal), true).is_some(),
            "{to:?}"
        );
    }
}

#[test]
fn nothing_becomes_active_without_a_paid_invoice() {
    for from in [
        State::Free,
        State::CheckoutPending,
        State::Restricted,
        State::Disputed,
    ] {
        for inv in ["open", "draft", "void", "uncollectible"] {
            let (out, refused) = run(&row(from), &snap(Some(sub("active")), Some(invoice(inv))));
            assert_ne!(out.state, State::Active, "{from:?} with a {inv} invoice");
            assert_eq!(refused, Some("team_without_paid_invoice"));
        }
        let (out, refused) = run(&row(from), &snap(Some(sub("active")), None));
        assert_eq!(out.state, from);
        assert!(refused.is_some());
    }
}

#[test]
fn free_never_jumps_to_past_due() {
    let (out, refused) = run(
        &row(State::Free),
        &snap(Some(sub("past_due")), Some(invoice("open"))),
    );
    assert_eq!(out.state, State::Free);
    assert_eq!(refused, Some("free_to_past_due"));
}

#[test]
fn restricted_never_becomes_canceling() {
    assert_eq!(
        illegal(
            State::Restricted,
            State::Canceling,
            &row(State::Restricted),
            true
        ),
        Some("restricted_to_canceling")
    );
    // Even with cancel_at_period_end set, unpaid stays restricted (rule 5 first).
    let mut s = sub("unpaid");
    s.cancel_at_period_end = true;
    assert_eq!(
        state(State::Restricted, &snap(Some(s), Some(invoice("open")))),
        State::Restricted
    );
}

#[test]
fn disputed_never_becomes_active_while_blocked() {
    let mut r = row(State::Disputed);
    r.dispute_block = true;
    assert!(illegal(State::Disputed, State::Active, &r, true).is_some());
    assert_eq!(
        run(&r, &snap(Some(sub("active")), Some(invoice("paid"))))
            .0
            .state,
        State::Disputed
    );
}

#[test]
fn checkout_pending_never_becomes_past_due() {
    let (out, refused) = run(
        &row(State::CheckoutPending),
        &snap(Some(sub("past_due")), Some(invoice("open"))),
    );
    assert_eq!(out.state, State::CheckoutPending);
    assert_eq!(refused, Some("checkout_pending_to_past_due"));
}

#[test]
fn a_pending_update_invoice_never_moves_the_state() {
    // The reconciler leaves the pending update's invoice out of the
    // snapshot; a Free relay payer stays Free while its upgrade waits.
    let mut s = sub_json("active");
    s["items"]["data"] = json!([item("price_TEST_RELAY_MONTH", "month", 1)]);
    s["pending_update"] = json!({"expires_at": ts("2026-12-12T12:00:00Z")});
    let s: Subscription = serde_json::from_value(s).unwrap();
    assert_eq!(
        run(&row(State::Free), &snap(Some(s), None)).0.state,
        State::Free
    );
}

// ── Mirrors ─────────────────────────────────────────────────────────────────

#[test]
fn the_customer_is_mirrored_for_display() {
    let c: Customer = serde_json::from_value(json!({
        "id": "cus_TEST_ACME",
        "email": "ap@example.com",
        "name": "Acme",
        "address": {"country": "US", "postal_code": "10001", "line1": "1 Example St", "city": "New York", "state": "NY"},
        "invoice_settings": {"default_payment_method": {"id": "pm_TEST_VISA", "card": {"brand": "visa", "last4": "4242", "exp_month": 1, "exp_year": 2027}}},
        "tax_ids": {"data": [{"id": "txi_TEST_1", "type": "eu_vat", "value": "DE123456789", "verification": {"status": "verified"}}]}
    }))
    .unwrap();
    let s = Snapshot {
        subscription: Some(sub("active")),
        invoice: Some(invoice("paid")),
        customer: Some(c),
    };
    let (out, _) = run(&row(State::Active), &s);
    let pm = out.default_pm.unwrap();
    assert_eq!(
        (pm.brand.as_str(), pm.last4.as_str(), pm.exp_month),
        ("visa", "4242", 1)
    );
    assert_eq!(out.billing_email.as_deref(), Some("ap@example.com"));
    assert_eq!(out.tax_ids[0].value_masked, "*******6789");
    assert_eq!(out.vat_verification.as_deref(), Some("verified"));
}

#[test]
fn an_annual_to_monthly_schedule_is_shown() {
    let mut s = sub_json("active");
    s["items"]["data"] = json!([item("price_TEST_TEAM_YEAR", "year", 1)]);
    s["schedule"] = json!({
        "id": "sub_sched_TEST_1", "status": "active",
        "phases": [
            {"items": [{"price": "price_TEST_TEAM_YEAR", "quantity": 1}]},
            {"items": [{"price": "price_TEST_TEAM_MONTH", "quantity": 1}]}
        ]
    });
    let s: Subscription = serde_json::from_value(s).unwrap();
    let (out, _) = run(&row(State::Active), &snap(Some(s), Some(invoice("paid"))));
    assert_eq!(
        out.scheduled_interval,
        Some(crate::billing::types::Interval::Month)
    );
}

#[test]
fn card_expiry_notices_at_30_and_7_days() {
    let mut r = row(State::Active);
    r.default_pm = Some(crate::billing::types::DefaultPm {
        id: "pm_TEST_VISA".into(),
        brand: "visa".into(),
        last4: "4242".into(),
        exp_month: 1,
        exp_year: 2027,
        wallet: None,
    });
    let f = BillingFlags::default();
    let keys = |now: &str| -> Vec<String> {
        sweep::timed_notices(&r, &f, t(now))
            .into_iter()
            .map(|(_, k)| k)
            .collect()
    };
    // The card works to the end of January 2027.
    assert!(keys("2027-01-01T23:59:59Z").is_empty());
    assert_eq!(keys("2027-01-02T00:00:00Z"), vec!["pm_TEST_VISA#30"]);
    assert_eq!(
        keys("2027-01-25T00:00:00Z"),
        vec!["pm_TEST_VISA#30", "pm_TEST_VISA#7"]
    );
    assert!(keys("2027-02-01T00:00:00Z").is_empty());
    assert_eq!(sweep::card_end(12, 2026), Some(t("2027-01-01T00:00:00Z")));
}

// ── Property run (seeded, so a failure replays) ─────────────────────────────

const STATUSES: [&str; 8] = [
    "incomplete",
    "incomplete_expired",
    "active",
    "past_due",
    "unpaid",
    "canceled",
    "trialing",
    "paused",
];
const INVOICES: [Option<&str>; 5] = [
    None,
    Some("paid"),
    Some("open"),
    Some("draft"),
    Some("void"),
];

fn random_snapshot(rng: &mut impl rand::Rng) -> Snapshot {
    if rng.random_range(0..8) == 0 {
        return snap(None, None);
    }
    let mut s = sub(STATUSES[rng.random_range(0..STATUSES.len())]);
    s.cancel_at_period_end = rng.random_bool(0.2);
    let inv = INVOICES[rng.random_range(0..INVOICES.len())].map(invoice);
    snap(Some(s), inv)
}

#[test]
fn property_random_histories_keep_the_invariants() {
    use rand::{rngs::StdRng, Rng, SeedableRng};
    for seed in 0..400u64 {
        let mut rng = StdRng::seed_from_u64(seed);
        let internal = rng.random_bool(0.15);
        let mut r = row(State::Free);
        r.internal = internal;
        let mut now = t("2026-12-01T00:00:00Z");
        for _ in 0..30 {
            let s = random_snapshot(&mut rng);
            now += chrono::Duration::hours(rng.random_range(1..96));
            let before = r.state;
            let (next, _) = derive(&r, &s, &prices(), &BillingFlags::default(), now);
            if internal {
                assert_eq!(next.state, State::Internal, "seed {seed}");
            }
            let entered_team = matches!(next.state, State::Active | State::Canceling)
                && !matches!(before, State::Active | State::Canceling | State::PastDue);
            if entered_team {
                assert!(
                    s.invoice_paid(),
                    "seed {seed}: {before:?} to {:?} without a paid invoice",
                    next.state
                );
            }
            assert!(
                illegal(before, next.state, &r, s.invoice_paid()).is_none(),
                "seed {seed}"
            );
            // The same snapshot again (a duplicate event) changes nothing.
            let (again, _) = derive(&next, &s, &prices(), &BillingFlags::default(), now);
            assert_eq!(again, next, "seed {seed}: a duplicate moved the row");
            r = next;
        }
    }
}
