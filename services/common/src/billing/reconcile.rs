//! The reconciler (spec 10.5): the one writer of everything derived from
//! Stripe on a team's billing row.
//!
//! It never trusts an event's payload. It reads the row, fetches the
//! subscription, its latest invoice and the customer from Stripe, derives
//! the state ([`super::derive::derive`]) and writes the row conditional on
//! `version`, with the transition's side effects appended to the outbox in
//! the same write. Duplicate, late and out-of-order events therefore all
//! converge to the same row. [`Reconciler::drain`] then runs the outbox.

use std::sync::Arc;

use chrono::{DateTime, Utc};

use super::derive::{self, PriceIds, Snapshot, Transition};
use super::effects::{BillingEffects, Effect};
use super::notices;
use super::store::{self, MapKey, StoreError, Table};
use super::stripe::{Client, IdemKey, Invoice, StripeError, Subscription, TeamClient};
use super::types::{BillingRow, State, RELAY_TEAM_INDEX_PREFIX};

/// Why a reconcile runs, and what it knows that Stripe's objects don't.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Reason {
    /// `webhook:<evt id>`, `api:<route>`, `job:billing_sweep`, `staff:<email>`.
    pub source: String,
    /// The Stripe object behind it (shown in the audit entry).
    pub object_id: Option<String>,
    /// A dispute was opened on a charge that isn't fully refunded (T14).
    pub dispute_opened: Option<String>,
}

impl Reason {
    pub fn new(source: impl Into<String>) -> Reason {
        Reason {
            source: source.into(),
            ..Reason::default()
        }
    }
    pub fn object(mut self, id: impl Into<String>) -> Reason {
        self.object_id = Some(id.into());
        self
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum ReconcileError {
    Store(String),
    Stripe(StripeError),
    /// The row moved three times while we wrote it.
    Contended,
}

impl std::fmt::Display for ReconcileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReconcileError::Store(e) => write!(f, "billing store: {e}"),
            ReconcileError::Stripe(e) => write!(f, "{e}"),
            ReconcileError::Contended => write!(f, "billing row kept changing"),
        }
    }
}

impl From<StoreError> for ReconcileError {
    fn from(e: StoreError) -> Self {
        ReconcileError::Store(e.to_string())
    }
}

impl From<StripeError> for ReconcileError {
    fn from(e: StripeError) -> Self {
        ReconcileError::Stripe(e)
    }
}

/// The clock (a test fixes it).
pub trait Clock: Send + Sync {
    fn now(&self) -> DateTime<Utc>;
}

pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }
}

/// A clock a test sets.
pub struct FixedClock(pub std::sync::Mutex<DateTime<Utc>>);

impl FixedClock {
    pub fn at(t: &str) -> FixedClock {
        FixedClock(std::sync::Mutex::new(
            derive::parse_time(t).expect("an RFC 3339 time"),
        ))
    }
    pub fn set(&self, t: &str) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) =
            derive::parse_time(t).expect("an RFC 3339 time");
    }
}

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        *self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Everything the reconciler uses.
#[derive(Clone)]
pub struct Reconciler {
    pub table: Arc<dyn Table>,
    pub stripe: Client,
    pub prices: PriceIds,
    pub effects: Arc<dyn BillingEffects>,
    pub clock: Arc<dyn Clock>,
}

/// A drain's claim on an effect older than this is a crashed drain's.
pub const CLAIM_STALE_MINUTES: i64 = 15;

/// What a drain did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Drained {
    pub ran: usize,
    pub failed: usize,
}

fn is_live(s: &Subscription) -> bool {
    !matches!(s.status.as_str(), "canceled" | "incomplete_expired")
}

impl Reconciler {
    fn now_str(&self) -> String {
        self.clock
            .now()
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
    }

    /// The subscription this team's state follows: the stored one; a newer
    /// live one when the stored one is over (adopted); else the customer's
    /// newest. A late event for an older subscription changes nothing,
    /// because the stored id is what is fetched.
    async fn subscription(
        &self,
        c: &TeamClient<'_>,
        row: &BillingRow,
    ) -> Result<Option<Subscription>, StripeError> {
        let stored = match row
            .stripe_subscription_id
            .as_deref()
            .filter(|s| !s.is_empty())
        {
            Some(id) => match c.retrieve_subscription(id).await {
                Ok(s) => Some(s),
                Err(e) if e.is_not_found() => None,
                Err(e) => return Err(e),
            },
            None => None,
        };
        if let Some(s) = stored.as_ref().filter(|s| is_live(s)) {
            return Ok(Some(s.clone()));
        }
        let Some(customer) = row.stripe_customer_id.as_deref().filter(|s| !s.is_empty()) else {
            return Ok(stored);
        };
        let listed = c.list_subscriptions(customer).await?;
        let newer_live = listed
            .iter()
            .filter(|s| is_live(s))
            .find(|s| {
                stored
                    .as_ref()
                    .is_none_or(|old| s.created >= old.created && s.id != old.id)
            })
            .cloned();
        if let Some(s) = newer_live {
            // Fetch it with the expansions the list doesn't carry.
            return c.retrieve_subscription(&s.id).await.map(Some);
        }
        Ok(stored.or_else(|| listed.into_iter().next()))
    }

    async fn invoice(
        &self,
        c: &TeamClient<'_>,
        sub: &Subscription,
    ) -> Result<Option<Invoice>, StripeError> {
        // An unconfirmed upgrade's invoice never moves the state (12.1b).
        if sub.pending_update.is_some() {
            return Ok(None);
        }
        let Some(latest) = sub.latest_invoice.as_ref() else {
            return Ok(None);
        };
        match latest.object() {
            Some(inv)
                if inv.payments.is_some()
                    || !matches!(sub.status.as_str(), "past_due" | "unpaid") =>
            {
                Ok(Some(inv.clone()))
            }
            _ => c.retrieve_invoice(latest.id()).await.map(Some),
        }
    }

    /// Reconciles one team (10.5). `keep` is the cancel dialog's repository
    /// choice for a downgrade this reconcile may find.
    pub async fn reconcile(
        &self,
        team: &str,
        reason: &Reason,
    ) -> Result<Transition, ReconcileError> {
        let flags = store::get_flags(self.table.as_ref())
            .await
            .unwrap_or_default();
        for _ in 0..3 {
            let existing = store::get_row(self.table.as_ref(), team).await?;
            let old = existing.clone().unwrap_or_else(|| BillingRow::free(team));
            if old.internal {
                return Ok(Transition::none(State::Internal, &reason.source));
            }
            let mut input = old.clone();
            if let Some(d) = reason.dispute_opened.as_ref() {
                input.dispute_block = true;
                input.dispute_id = Some(d.clone());
            }
            let has_stripe =
                input.stripe_customer_id.is_some() || input.stripe_subscription_id.is_some();
            if !has_stripe && reason.dispute_opened.is_none() {
                // Nothing in Stripe for this team: a Free team stays Free.
                return Ok(Transition::none(old.state, &reason.source));
            }
            let snap = if has_stripe {
                let c = self.stripe.team(&input)?;
                let subscription = self.subscription(&c, &input).await?;
                let invoice = match subscription.as_ref() {
                    Some(s) => self.invoice(&c, s).await?,
                    None => None,
                };
                let customer_id = subscription
                    .as_ref()
                    .map(|s| s.customer.clone())
                    .filter(|c| !c.is_empty())
                    .or_else(|| input.stripe_customer_id.clone());
                let customer = match customer_id {
                    Some(id) => Some(c.retrieve_customer(&id).await?),
                    None => None,
                };
                Snapshot {
                    subscription,
                    invoice,
                    customer,
                }
            } else {
                Snapshot::default()
            };
            let now = self.clock.now();
            let (mut row, refused) = derive::derive(&input, &snap, &self.prices, &flags, now);
            if input.stripe_mode.is_none() && input.stripe_customer_id.is_some() {
                row.stripe_mode = self.stripe.mode();
            }
            let transition = Transition {
                from: old.state,
                to: row.state,
                reason: reason.source.clone(),
                object_id: reason
                    .object_id
                    .clone()
                    .or_else(|| snap.invoice.as_ref().map(|i| i.id.clone())),
            };
            let mut unchanged = row.clone();
            unchanged.updated_at = old.updated_at.clone();
            unchanged.updated_from = old.updated_from.clone();
            if existing.is_some() && unchanged == old && refused.is_none() {
                return Ok(transition);
            }
            row.version = old.version + 1;
            row.updated_at = Some(self.now_str());
            row.updated_from = Some(reason.source.clone());
            let now_s = self.now_str();
            let mut effects = derive::effects_for(&transition, &old, &row, Vec::new());
            if let Some(why) = refused {
                tracing::warn!(team_id = %team, from = old.state.as_str(), refused = why, "billing transition refused");
                effects.push((
                    Effect::StaffAlert {
                        name: format!("illegal_transition:{why}"),
                    },
                    format!("{}:{}", why, row.version),
                ));
            }
            if snap.subscription.as_ref().map(|s| s.status.as_str()) == Some("trialing") {
                effects.push((
                    Effect::StaffAlert {
                        name: "trialing".into(),
                    },
                    row.version.to_string(),
                ));
            }
            if snap.subscription.as_ref().map(|s| s.status.as_str()) == Some("paused") {
                effects.push((
                    Effect::StaffAlert {
                        name: "paused".into(),
                    },
                    row.version.to_string(),
                ));
            }
            for (i, (e, key)) in effects.into_iter().enumerate() {
                let mut p = e.pending(&key, &now_s);
                p.seq = row.version * 1000 + i as u64;
                row.pending_effects.insert(p.id(), p);
            }
            match store::put_row(
                self.table.as_ref(),
                &row,
                existing.as_ref().map(|r| r.version).unwrap_or(0),
            )
            .await
            {
                Ok(()) => {
                    super::entitlements::invalidate(team);
                    return Ok(transition);
                }
                Err(StoreError::Conflict) => continue,
                Err(e) => return Err(e.into()),
            }
        }
        Err(ReconcileError::Contended)
    }

    /// Runs the outbox of one team, each effect once, and removes each that
    /// succeeded. Failures stay for the next drain.
    pub async fn drain(&self, team: &str) -> Result<Drained, ReconcileError> {
        let Some(row) = store::get_row(self.table.as_ref(), team).await? else {
            return Ok(Drained::default());
        };
        self.drain_snapshot(team, &row).await
    }

    /// Runs the effects of a row as read at some point. Each is claimed on
    /// the stored row before it runs, so an effect another drain already
    /// ran (and removed) or is running now is skipped: a stale read can
    /// never run an old `PauseRepos` after a newer `ResumeRepos`.
    pub async fn drain_snapshot(
        &self,
        team: &str,
        row: &BillingRow,
    ) -> Result<Drained, ReconcileError> {
        let mut pending: Vec<_> = row.pending_effects.iter().collect();
        pending.sort_by(|a, b| a.1.seq.cmp(&b.1.seq).then(a.0.cmp(b.0)));
        let mut out = Drained::default();
        let token = ulid::Ulid::new().to_string();
        for (id, p) in pending {
            let now = self.clock.now();
            let stale = now - chrono::Duration::minutes(CLAIM_STALE_MINUTES);
            let fmt = |t: DateTime<Utc>| t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
            let claimed = self
                .table
                .claim_map_key(
                    &MapKey {
                        pk: team,
                        sk: super::types::BILLING_SK,
                        map: "pending_effects",
                        key: id,
                    },
                    &token,
                    &fmt(now),
                    &fmt(stale),
                )
                .await?;
            if !claimed {
                continue;
            }
            let ok = match Effect::parse(p) {
                Some(e) => self.run(team, row, &e, &p.key).await,
                None => {
                    tracing::warn!(team_id = %team, kind = %p.kind, "unknown billing effect dropped");
                    Ok(())
                }
            };
            match ok {
                Ok(()) => {
                    // A failed removal leaves the effect for the next drain;
                    // running it again is safe (each is idempotent).
                    match self
                        .table
                        .remove_map_key(team, super::types::BILLING_SK, "pending_effects", id)
                        .await
                    {
                        Ok(_) => out.ran += 1,
                        Err(e) => {
                            // Free it for the next drain (running it again is
                            // safe; an email's notice is already `sent`).
                            tracing::warn!(team_id = %team, error = %e, "billing effect ran but stays queued");
                            let _ = self
                                .table
                                .unclaim_map_key(
                                    &MapKey {
                                        pk: team,
                                        sk: super::types::BILLING_SK,
                                        map: "pending_effects",
                                        key: id,
                                    },
                                    &token,
                                )
                                .await;
                            out.failed += 1;
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!(team_id = %team, kind = %p.kind, error = %e, "billing effect failed; kept for the next drain");
                    let _ = self
                        .table
                        .unclaim_map_key(
                            &MapKey {
                                pk: team,
                                sk: super::types::BILLING_SK,
                                map: "pending_effects",
                                key: id,
                            },
                            &token,
                        )
                        .await;
                    out.failed += 1;
                }
            }
        }
        Ok(out)
    }

    async fn run(&self, team: &str, row: &BillingRow, e: &Effect, key: &str) -> Result<(), String> {
        let fx = self.effects.as_ref();
        match e {
            Effect::WakePlanWaiters => fx.wake_plan_waiters(team).await,
            Effect::PauseRepos { keep } => fx.pause_repos(team, keep.clone()).await,
            Effect::ResumeRepos => fx.resume_repos(team).await,
            Effect::RefreshSupportQueue => fx.refresh_support_queue(team).await,
            Effect::Audit { action } => fx.audit(team, action, key).await,
            Effect::StaffAlert { name } => fx.staff_alert(team, name, key).await,
            Effect::RelayTeam { state } => {
                let installs = self
                    .table
                    .query_gsi1(&format!("{RELAY_TEAM_INDEX_PREFIX}{team}"))
                    .await
                    .map_err(|e| e.to_string())?;
                for i in installs {
                    if let Some(pk) = i.get("pk").and_then(|v| v.as_str()) {
                        let install = pk.strip_prefix("HYBRID#").unwrap_or(pk);
                        fx.relay_state(install, *state).await?;
                    }
                }
                Ok(())
            }
            Effect::Send { template } => {
                let now = self.clock.now();
                let t = template.as_str();
                match notices::claim_state(self.table.as_ref(), team, t, key, now)
                    .await
                    .map_err(|e| e.to_string())?
                {
                    notices::Claim::Claimed => {}
                    notices::Claim::Sent => return Ok(()),
                    // Another drain is sending it, or died doing so: keep
                    // the effect; a later drain sends it once the claim is
                    // stale, or finds it sent.
                    notices::Claim::InFlight => return Err("email send in flight".into()),
                }
                if let Err(e) = fx.send(*template, team, key).await {
                    let _ = notices::release(self.table.as_ref(), team, t, key).await;
                    return Err(e);
                }
                // It went. A failed `sent` mark leaves the claim to go stale,
                // but the effect is done: never send it again from here.
                if let Err(e) = notices::mark_sent(self.table.as_ref(), team, t, key, now).await {
                    tracing::warn!(team_id = %team, error = %e, "billing email sent; its marker wasn't updated");
                }
                Ok(())
            }
            Effect::PauseCollection => {
                let Some(sub) = row.stripe_subscription_id.as_deref() else {
                    return Ok(());
                };
                let c = self.stripe.team(row).map_err(|e| e.to_string())?;
                match c
                    .pause_collection(sub, true, IdemKey::fixed(format!("dispute:{team}:{key}")))
                    .await
                {
                    Ok(_) => Ok(()),
                    // A subscription already gone has nothing to collect.
                    Err(e) if e.is_not_found() => Ok(()),
                    Err(e) => Err(e.to_string()),
                }
            }
        }
    }

    /// Reconcile then drain: what every caller does.
    pub async fn reconcile_and_drain(
        &self,
        team: &str,
        reason: &Reason,
    ) -> Result<Transition, ReconcileError> {
        let t = self.reconcile(team, reason).await?;
        self.drain(team).await?;
        Ok(t)
    }
}
