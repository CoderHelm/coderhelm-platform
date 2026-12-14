//! The state machine (spec 11): [`derive`] turns what Stripe says now into
//! our row, [`illegal`] refuses the transitions that must never happen, and
//! [`effects_for`] lists what a transition does. All pure: no I/O, no clock
//! but the `now` passed in, so every rule has its unit test.

use chrono::{DateTime, Duration, TimeZone, Utc};

use super::decline;
use super::effects::{Effect, RepoId};
use super::stripe::{Customer, Invoice, Subscription};
use super::types::{
    Address, BillingFlags, BillingRow, DefaultPm, Interval, LastPaymentError, Plan, RelayState,
    State, TaxIdDisplay,
};

/// The configured Price ids, to tell the Team item from the Relay item.
/// A Price whose `lookup_key` is `team_month` etc. counts too, so a fixture
/// or a re-created Price still reads.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PriceIds {
    pub team_month: String,
    pub team_year: String,
    pub relay_month: String,
    pub relay_year: String,
}

impl PriceIds {
    fn is_team(&self, id: &str, lookup: Option<&str>) -> bool {
        (!id.is_empty() && (id == self.team_month || id == self.team_year))
            || matches!(lookup, Some("team_month" | "team_year"))
    }
    fn is_relay(&self, id: &str, lookup: Option<&str>) -> bool {
        (!id.is_empty() && (id == self.relay_month || id == self.relay_year))
            || matches!(lookup, Some("relay_month" | "relay_year"))
    }
}

/// What the reconciler fetched from Stripe. `invoice` is the subscription's
/// latest invoice, left out when it belongs to a pending update (an
/// unconfirmed upgrade or switch never moves the state).
#[derive(Debug, Clone, Default)]
pub struct Snapshot {
    pub subscription: Option<Subscription>,
    pub invoice: Option<Invoice>,
    pub customer: Option<Customer>,
}

impl Snapshot {
    fn invoice_paid(&self) -> bool {
        self.invoice
            .as_ref()
            .and_then(|i| i.status.as_deref())
            .map(|s| s == "paid")
            .unwrap_or(false)
    }
}

/// A state change: what the transition table (11.3) is keyed by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Transition {
    pub from: State,
    pub to: State,
    /// Why the reconcile ran (`webhook:<evt id>`, `api:<route>`, `job:sweep`).
    pub reason: String,
    /// The Stripe object behind it (an invoice, a subscription, a dispute).
    pub object_id: Option<String>,
}

impl Transition {
    pub fn none(state: State, reason: &str) -> Transition {
        Transition {
            from: state,
            to: state,
            reason: reason.to_string(),
            object_id: None,
        }
    }
    pub fn changed(&self) -> bool {
        self.from != self.to
    }
}

pub fn rfc3339(ts: i64) -> String {
    Utc.timestamp_opt(ts, 0)
        .single()
        .unwrap_or_else(Utc::now)
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

pub fn parse_time(s: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(s)
        .ok()
        .map(|d| d.with_timezone(&Utc))
}

fn fmt(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

fn mask(value: &str) -> String {
    let n = value.chars().count();
    let tail: String = value.chars().skip(n.saturating_sub(4)).collect();
    format!("{}{tail}", "*".repeat(n.saturating_sub(4).min(8)))
}

/// The state from the rules of 11.2, in order (first match wins), before the
/// illegal-transition check.
pub fn state_of(
    row: &BillingRow,
    snap: &Snapshot,
    prices: &PriceIds,
    flags: &BillingFlags,
    now: DateTime<Utc>,
) -> (State, Option<String>, Option<String>) {
    // (state, past_due_since, restricted_at)
    if row.internal {
        return (State::Internal, None, None);
    }
    if row.dispute_block {
        return (State::Disputed, None, None);
    }
    let Some(sub) = snap.subscription.as_ref() else {
        return (State::Free, None, None);
    };
    if matches!(sub.status.as_str(), "canceled" | "incomplete_expired") {
        return (State::Free, None, None);
    }
    // A subscription with no Team item (a Free team paying for the relay)
    // gives no Team state.
    let has_team = sub
        .items
        .data
        .iter()
        .any(|i| prices.is_team(&i.price.id, i.price.lookup_key.as_deref()));
    if !has_team {
        return (State::Free, None, None);
    }
    let since = || -> String {
        let inv = snap.invoice.as_ref();
        if let (Some(s), Some(inv)) = (row.past_due_since.as_ref(), inv) {
            if row.open_invoice_id.as_deref() == Some(inv.id.as_str()) {
                return s.clone();
            }
        }
        if let Some(t) = inv.and_then(|i| i.status_transitions.finalized_at) {
            return rfc3339(t);
        }
        row.past_due_since.clone().unwrap_or_else(|| fmt(now))
    };
    match sub.status.as_str() {
        "incomplete" => (State::CheckoutPending, None, None),
        "unpaid" => {
            let s = since();
            let at = row.restricted_at.clone().unwrap_or_else(|| {
                parse_time(&s)
                    .map(|t| t + Duration::days(flags.past_due_days))
                    .filter(|t| *t <= now)
                    .map(fmt)
                    .unwrap_or_else(|| fmt(now))
            });
            (State::Restricted, Some(s), Some(at))
        }
        "past_due" => {
            let s = since();
            let due = parse_time(&s).map(|t| t + Duration::days(flags.past_due_days));
            match due {
                Some(d) if now >= d => {
                    let at = row.restricted_at.clone().unwrap_or_else(|| fmt(d));
                    (State::Restricted, Some(s), Some(at))
                }
                _ => (State::PastDue, Some(s), None),
            }
        }
        "active" | "trialing" => {
            if sub.cancel_at_period_end || sub.cancel_at.is_some() {
                (State::Canceling, None, None)
            } else {
                (State::Active, None, None)
            }
        }
        // We never pause; a paused subscription is restricted (and alerted).
        "paused" => (
            State::Restricted,
            None,
            Some(row.restricted_at.clone().unwrap_or_else(|| fmt(now))),
        ),
        _ => (
            row.state,
            row.past_due_since.clone(),
            row.restricted_at.clone(),
        ),
    }
}

/// Why a transition is refused (11.3, "Illegal transitions"), or `None`.
pub fn illegal(
    from: State,
    to: State,
    row: &BillingRow,
    invoice_paid: bool,
) -> Option<&'static str> {
    if from == to {
        return None;
    }
    if from == State::Internal {
        // Only staff leave internal, and only to free (T18), outside derive.
        return Some("internal_left_outside_staff");
    }
    let to_team = matches!(to, State::Active | State::Canceling);
    let from_unpaid = matches!(
        from,
        State::Free | State::CheckoutPending | State::Restricted | State::Disputed
    );
    if to_team && from_unpaid && !invoice_paid {
        return Some("team_without_paid_invoice");
    }
    if to_team && from == State::Disputed && row.dispute_block {
        return Some("disputed_to_team_while_blocked");
    }
    match (from, to) {
        (State::Free, State::PastDue) => Some("free_to_past_due"),
        (State::Restricted, State::Canceling) => Some("restricted_to_canceling"),
        (State::CheckoutPending, State::PastDue) => Some("checkout_pending_to_past_due"),
        _ => None,
    }
}

/// The new row from Stripe's current objects. Fields derived from Stripe
/// are replaced; everything the API owns (billing email edits pending, the
/// cancel reason, the lease, the outbox) is carried over.
///
/// Returns the row and, when the derived state was refused, the reason
/// (the row then keeps its old state and plan).
pub fn derive(
    old: &BillingRow,
    snap: &Snapshot,
    prices: &PriceIds,
    flags: &BillingFlags,
    now: DateTime<Utc>,
) -> (BillingRow, Option<&'static str>) {
    let mut row = old.clone();
    if old.internal {
        row.state = State::Internal;
        row.plan = Plan::Team;
        return (row, None);
    }

    if let Some(c) = snap.customer.as_ref() {
        mirror_customer(&mut row, c);
    }
    match snap.subscription.as_ref() {
        Some(sub) => mirror_subscription(&mut row, sub, prices),
        None => {
            row.subscription_status = None;
            row.team_item_id = None;
            row.relay_item_id = None;
            row.relay_quantity = 0;
            row.cancel_at_period_end = false;
            row.scheduled_interval = None;
        }
    }

    let (state, since, restricted_at) = state_of(old, snap, prices, flags, now);
    let refused = illegal(old.state, state, old, snap.invoice_paid());
    let state = if refused.is_some() { old.state } else { state };
    row.state = state;
    row.plan = state.plan();

    if matches!(state, State::PastDue | State::Restricted) && refused.is_none() {
        row.past_due_since = since;
        row.restricted_at = restricted_at;
        if let Some(inv) = snap
            .invoice
            .as_ref()
            .filter(|i| i.status.as_deref() == Some("open"))
        {
            row.open_invoice_id = Some(inv.id.clone());
            row.open_invoice_attempts = inv.attempt_count;
            if let Some(e) = inv.last_payment_error() {
                row.last_payment_error = Some(LastPaymentError {
                    message_key: decline::renewal_message_key(
                        e.code.as_deref(),
                        e.decline_code.as_deref(),
                    )
                    .to_string(),
                    code: e.code,
                    decline_code: e.decline_code,
                    at: fmt(now),
                });
            }
        }
    } else if refused.is_none() {
        row.past_due_since = None;
        row.restricted_at = None;
        row.open_invoice_id = None;
        row.open_invoice_attempts = 0;
        row.last_payment_error = None;
    }
    // The checkout lease ends with the attempt (T2, T3).
    if old.state == State::CheckoutPending && state != State::CheckoutPending {
        row.checkout_lock = None;
        row.checkout_lock_until = None;
        row.checkout_lock_by = None;
    }
    (row, refused)
}

fn mirror_customer(row: &mut BillingRow, c: &Customer) {
    row.stripe_customer_id = Some(c.id.clone());
    if c.email.is_some() {
        row.billing_email = c.email.clone();
    }
    if c.name.is_some() {
        row.billing_name = c.name.clone();
    }
    if let Some(a) = c.address.as_ref() {
        row.billing_address = Some(Address {
            line1: a.line1.clone(),
            line2: a.line2.clone(),
            city: a.city.clone(),
            state: a.state.clone(),
            postal_code: a.postal_code.clone(),
            country: a.country.clone(),
        });
    }
    row.default_pm = c
        .invoice_settings
        .default_payment_method
        .as_ref()
        .and_then(|pm| pm.object())
        .map(|pm| {
            let card = pm.card.clone().unwrap_or_default();
            DefaultPm {
                id: pm.id.clone(),
                brand: card.brand,
                last4: card.last4,
                exp_month: card.exp_month,
                exp_year: card.exp_year,
                wallet: card.wallet.map(|w| w.kind),
            }
        });
    if let Some(ids) = c.tax_ids.as_ref() {
        row.tax_ids = ids
            .data
            .iter()
            .map(|t| TaxIdDisplay {
                id: Some(t.id.clone()).filter(|id| !id.is_empty()),
                kind: t.kind.clone(),
                value_masked: mask(&t.value),
                verification: t.verification.as_ref().map(|v| v.status.clone()),
            })
            .collect();
        row.vat_verification = ids
            .data
            .iter()
            .filter(|t| matches!(t.kind.as_str(), "eu_vat" | "gb_vat"))
            .filter_map(|t| t.verification.as_ref())
            .map(|v| v.status.clone())
            .next_back();
    }
}

fn mirror_subscription(row: &mut BillingRow, sub: &Subscription, prices: &PriceIds) {
    row.stripe_subscription_id = Some(sub.id.clone());
    row.subscription_status = Some(sub.status.clone());
    if !sub.customer.is_empty() {
        row.stripe_customer_id = Some(sub.customer.clone());
    }
    row.cancel_at_period_end = sub.cancel_at_period_end || sub.cancel_at.is_some();
    let team = sub
        .items
        .data
        .iter()
        .find(|i| prices.is_team(&i.price.id, i.price.lookup_key.as_deref()));
    let relay = sub
        .items
        .data
        .iter()
        .find(|i| prices.is_relay(&i.price.id, i.price.lookup_key.as_deref()));
    row.team_item_id = team.map(|i| i.id.clone());
    if let Some(t) = team {
        row.interval = t
            .price
            .recurring
            .as_ref()
            .and_then(|r| Interval::from_stripe(&r.interval));
    }
    row.relay_item_id = relay.map(|i| i.id.clone());
    row.relay_quantity = relay.and_then(|i| i.quantity).unwrap_or(0);
    let period = team.or(relay).or(sub.items.data.first());
    row.current_period_start = period.and_then(|i| i.current_period_start).map(rfc3339);
    row.current_period_end = period.and_then(|i| i.current_period_end).map(rfc3339);
    // A schedule whose next step changes the Team price: annual to monthly.
    row.scheduled_interval = sub
        .schedule
        .as_ref()
        .and_then(|s| s.object())
        .filter(|s| matches!(s.status.as_str(), "active" | "not_started"))
        .and_then(|s| s.phases.get(1))
        .and_then(|p| {
            p.items.iter().find_map(|i| {
                let id = match i.price.as_ref()? {
                    serde_json::Value::String(s) => s.clone(),
                    v => v.get("id")?.as_str()?.to_string(),
                };
                if id == prices.team_month {
                    Some(Interval::Month)
                } else if id == prices.team_year {
                    Some(Interval::Year)
                } else {
                    None
                }
            })
        })
        .filter(|i| Some(*i) != row.interval);
}

/// The relay state a team's installs take when the team moves to `to`.
pub fn relay_state_for(to: State) -> Option<RelayState> {
    match to {
        State::Active | State::Canceling => Some(RelayState::Included),
        State::PastDue | State::Restricted | State::Disputed => Some(RelayState::PastDue),
        State::Free => Some(RelayState::Grace),
        State::Internal => Some(RelayState::Included),
        State::CheckoutPending => None,
    }
}

/// What a transition does (11.3), each effect with its once-only key.
/// `keep` is the cancel dialog's choice of repositories (task 1b stores it).
pub fn effects_for(
    t: &Transition,
    old: &BillingRow,
    new: &BillingRow,
    keep: Vec<RepoId>,
) -> Vec<(Effect, String)> {
    let mut out: Vec<(Effect, String)> = Vec::new();
    if !t.changed() {
        return out;
    }
    let obj = t.object_id.clone().unwrap_or_default();
    let sub = new
        .stripe_subscription_id
        .clone()
        .or_else(|| old.stripe_subscription_id.clone())
        .unwrap_or_default();
    let ver = new.version.to_string();
    let invoice_key = |row: &BillingRow| {
        format!(
            "{}:{}",
            row.open_invoice_id.clone().unwrap_or_else(|| obj.clone()),
            row.open_invoice_attempts.max(1)
        )
    };
    let send = |t: super::effects::Template| Effect::Send { template: t };
    use super::effects::Template as T;
    use State as S;

    let wake_all = |out: &mut Vec<(Effect, String)>, key: &str| {
        out.push((Effect::WakePlanWaiters, key.to_string()));
        out.push((Effect::ResumeRepos, key.to_string()));
        out.push((
            Effect::RelayTeam {
                state: RelayState::Included,
            },
            key.to_string(),
        ));
    };

    match (t.from, t.to) {
        // T2, T4, T19: the first payment.
        (S::CheckoutPending | S::Free, S::Active | S::Canceling) => {
            let key = if obj.is_empty() {
                sub.clone()
            } else {
                obj.clone()
            };
            out.push((send(T::SubscriptionStarted), key.clone()));
            wake_all(&mut out, &key);
        }
        // T10
        (S::PastDue, S::Active | S::Canceling) => {
            out.push((send(T::PaymentRecovered), invoice_key(old)));
            out.push((
                Effect::RelayTeam {
                    state: RelayState::Included,
                },
                invoice_key(old),
            ));
        }
        // T12 and T15 (restore, dispute cleared to a paid state)
        (S::Restricted | S::Disputed, S::Active | S::Canceling | S::PastDue) => {
            if t.from == S::Restricted {
                out.push((send(T::PaymentRecovered), invoice_key(old)));
            }
            let key = format!("{}:{ver}", t.from.as_str());
            if matches!(t.to, S::Active | S::Canceling) {
                wake_all(&mut out, &key);
            }
        }
        // T5
        (S::Active, S::Canceling) => {
            let key = format!(
                "{}:{ver}",
                new.current_period_end.clone().unwrap_or_default()
            );
            out.push((send(T::CancelScheduled), key));
        }
        // T6
        (S::Canceling, S::Active) => {
            let key = format!(
                "{}:{ver}",
                new.current_period_end.clone().unwrap_or_default()
            );
            out.push((send(T::CancelUndone), key));
        }
        // T7: period end.
        (S::Canceling | S::Active, S::Free) => {
            out.push((send(T::SubscriptionEnded), sub.clone()));
            out.push((Effect::PauseRepos { keep }, sub.clone()));
            out.push((
                Effect::RelayTeam {
                    state: RelayState::Grace,
                },
                sub.clone(),
            ));
        }
        // T8
        (S::Active | S::Canceling, S::PastDue) => {
            out.push((send(T::PaymentFailed), invoice_key(new)));
        }
        // T11 (also straight from active when 14 days passed unseen)
        (S::PastDue | S::Active | S::Canceling, S::Restricted) => {
            let key = new.open_invoice_id.clone().unwrap_or_else(|| sub.clone());
            out.push((send(T::TeamRestricted), key.clone()));
            out.push((send(T::RelayPaymentWarning), key.clone()));
            out.push((Effect::PauseRepos { keep }, key.clone()));
            out.push((
                Effect::RelayTeam {
                    state: RelayState::PastDue,
                },
                key,
            ));
        }
        // T13
        (S::Restricted | S::PastDue, S::Free) => {
            out.push((send(T::SubscriptionEndedUnpaid), sub.clone()));
            out.push((
                Effect::RelayTeam {
                    state: RelayState::Grace,
                },
                sub.clone(),
            ));
        }
        // T14
        (_, S::Disputed) => {
            let key = new.dispute_id.clone().unwrap_or_else(|| obj.clone());
            out.push((send(T::DisputeOpened), key.clone()));
            out.push((Effect::PauseCollection, key.clone()));
            out.push((
                Effect::StaffAlert {
                    name: "dispute".into(),
                },
                key.clone(),
            ));
            if t.from.plan() == Plan::Team {
                out.push((Effect::PauseRepos { keep }, key.clone()));
                out.push((
                    Effect::RelayTeam {
                        state: RelayState::PastDue,
                    },
                    key,
                ));
            }
        }
        // T18
        (S::Internal, S::Free) => {
            out.push((send(T::PlanChangedByStaff), format!("internal_unset:{ver}")));
        }
        _ => {}
    }
    out.push((
        Effect::Audit {
            action: format!("{}_to_{}", t.from.as_str(), t.to.as_str()),
        },
        format!("{}:{ver}", if obj.is_empty() { &sub } else { &obj }),
    ));
    out.push((Effect::RefreshSupportQueue, ver));
    out
}

#[cfg(test)]
#[path = "tests/derive_tests.rs"]
pub(crate) mod tests;
