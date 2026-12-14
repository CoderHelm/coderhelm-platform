//! Billing on the hosted deployment (the build spec's task 1a: the core).
//!
//! * [`types`]: the billing row, the staff flags, event markers, relay rows.
//! * [`derive`]: the state machine, pure: `derive()`, the illegal
//!   transitions, and the effects of each transition.
//! * [`reconcile`]: the one writer of Stripe-derived fields, with the
//!   outbox (`pending_effects`) drained through [`effects::BillingEffects`].
//! * [`stripe`]: the thin client and its fake; [`webhook`]: signature,
//!   marker and queue; [`events`]: the worker's half; [`sweep`]: the daily job.
//! * [`entitlements()`] and [`usage::month_usage`]: what a team may do and
//!   has used, the only things the rest of the product asks.
//!
//! The single gate is [`applies`]: the hosted deployment with its Stripe
//! config loaded. A self-hosted install never reads billing data, never
//! calls Stripe, and every plan read answers `Plan::SelfHosted`.
//! `BILLING_FLAGS.enforced` is false until go-live, so nothing changes for
//! anyone before then.

pub mod api;
pub mod compose;
pub mod config;
pub mod counter;
pub mod decline;
pub mod derive;
pub mod effects;
pub mod entitlements;
pub mod events;
pub mod gate;
pub mod mail;
pub mod notices;
pub mod plan_effects;
pub mod reconcile;
pub mod relay;
pub mod routes;
pub mod store;
pub mod stripe;
pub mod sweep;
pub mod types;
pub mod usage;
pub mod webhook;

#[cfg(test)]
mod tests;

use std::sync::{Arc, OnceLock, RwLock};

pub use derive::Transition;
pub use effects::{BillingEffects, NoEffects, Template};
pub use entitlements::{entitlements, Entitlements, Gate, LimitKind, Limits, PlanCounter};
pub use types::{BillingFlags, BillingRow, Plan, RelayState, State};
pub use usage::MonthUsage;

/// Whether this deployment is self-hosted (`DEPLOYMENT_KIND` not `hosted`).
pub fn self_hosted() -> bool {
    crate::mail::deployment() != crate::mail::Deployment::Hosted
}

/// Billing applies: the hosted deployment, with its Stripe config loaded.
pub fn applies() -> bool {
    !self_hosted() && config::current().is_some()
}

/// What billing uses at run time, set once at start by the gateway and the
/// worker ([`init`]).
pub struct Runtime {
    pub table: Arc<dyn store::Table>,
    pub usage: Arc<dyn usage::UsageReader>,
    pub http: reqwest::Client,
    pub queue: Option<Arc<dyn webhook::EventQueue>>,
    /// Where the Stripe config is re-read from (none in tests).
    secret: Option<(aws_sdk_secretsmanager::Client, String)>,
    counter: RwLock<Option<Arc<dyn PlanCounter>>>,
    effects: RwLock<Arc<dyn BillingEffects>>,
}

impl Runtime {
    pub fn new(
        table: Arc<dyn store::Table>,
        usage: Arc<dyn usage::UsageReader>,
        http: reqwest::Client,
        queue: Option<Arc<dyn webhook::EventQueue>>,
    ) -> Runtime {
        Runtime {
            table,
            usage,
            http,
            queue,
            secret: None,
            counter: RwLock::new(None),
            effects: RwLock::new(Arc::new(NoEffects)),
        }
    }

    pub fn counter(&self) -> Option<Arc<dyn PlanCounter>> {
        self.counter
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn effects(&self) -> Arc<dyn BillingEffects> {
        self.effects
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// The Stripe client, when the config is loaded.
    pub fn stripe(&self) -> Option<stripe::Client> {
        let c = config::current()?;
        Some(stripe::Client::new(
            Arc::new(stripe::Http::new(self.http.clone())),
            c.secret_key.clone(),
        ))
    }

    /// The reconciler, when billing applies.
    pub fn reconciler(&self) -> Option<reconcile::Reconciler> {
        if self_hosted() {
            return None;
        }
        let c = config::current()?;
        Some(reconcile::Reconciler {
            table: self.table.clone(),
            stripe: self.stripe()?,
            prices: c.prices.clone(),
            effects: self.effects(),
            clock: Arc::new(reconcile::SystemClock),
        })
    }

    /// The webhook's inline handler, when billing applies.
    pub fn intake(&self) -> Option<webhook::Intake> {
        if self_hosted() {
            return None;
        }
        let c = config::current()?;
        Some(webhook::Intake {
            table: self.table.clone(),
            stripe: self.stripe()?,
            secrets: c.webhook_secrets.clone(),
            mode: c.mode,
            queue: self.queue.clone()?,
            effects: self.effects(),
        })
    }
}

static RUNTIME: OnceLock<Arc<Runtime>> = OnceLock::new();

/// The runtime, once [`init`] ran.
pub fn runtime() -> Option<Arc<Runtime>> {
    RUNTIME.get().cloned()
}

/// Sets billing up at start: the billing table (`BILLING_TABLE_NAME`), the
/// analytics table for usage, the tickets queue for webhook events, and the
/// Stripe config from the deployment's secret (hosted only).
pub async fn init(
    dynamo: aws_sdk_dynamodb::Client,
    sqs: aws_sdk_sqs::Client,
    sm: &aws_sdk_secretsmanager::Client,
    secret_name: &str,
    analytics_table: &str,
    queue_url: &str,
    http: reqwest::Client,
) {
    let table = std::env::var("BILLING_TABLE_NAME").unwrap_or_default();
    if table.trim().is_empty() {
        return;
    }
    let queue: Option<Arc<dyn webhook::EventQueue>> = (!queue_url.is_empty()).then(|| {
        Arc::new(webhook::SqsQueue {
            sqs,
            queue_url: queue_url.to_string(),
        }) as Arc<dyn webhook::EventQueue>
    });
    let mut rt = Runtime::new(
        Arc::new(store::Dynamo {
            client: dynamo.clone(),
            table,
        }),
        Arc::new(usage::DynamoUsage {
            client: dynamo,
            table: analytics_table.to_string(),
        }),
        http,
        queue,
    );
    rt.secret = Some((sm.clone(), secret_name.to_string()));
    let _ = RUNTIME.set(Arc::new(rt));
    config::load(sm, secret_name).await;
}

/// Re-reads the Stripe config when it is 10 minutes old (a key or price
/// swap takes effect without a deploy).
pub async fn refresh_config() {
    if let Some((sm, name)) = runtime().and_then(|rt| rt.secret.clone()) {
        config::refresh(&sm, &name).await;
    }
}

/// Installs the plan counter (task 2's gate transaction).
pub fn set_counter(counter: Arc<dyn PlanCounter>) {
    if let Some(rt) = runtime() {
        *rt.counter.write().unwrap_or_else(|e| e.into_inner()) = Some(counter);
    }
}

/// Installs the side effects (tasks 2, 3 and 5 together).
pub fn set_effects(effects: Arc<dyn BillingEffects>) {
    if let Some(rt) = runtime() {
        *rt.effects.write().unwrap_or_else(|e| e.into_inner()) = effects;
    }
}

/// `reconcile(team, reason)` on the running deployment (10.5).
pub async fn reconcile(team: &str, reason: &str) -> Result<Transition, reconcile::ReconcileError> {
    let Some(rec) = runtime().and_then(|rt| rt.reconciler()) else {
        return Ok(Transition::none(State::Free, reason));
    };
    rec.reconcile_and_drain(team, &reconcile::Reason::new(reason))
        .await
}
