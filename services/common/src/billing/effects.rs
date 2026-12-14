//! What a billing transition does outside the billing row: wake waiting
//! work, pause or resume repositories, move relay installs, send an email,
//! write the audit entry, alert staff.
//!
//! The reconciler never calls these directly. It writes them to the row's
//! outbox (`pending_effects`) in the same conditional write as the new
//! state, and [`super::reconcile::drain`] runs them afterwards, each once:
//! emails behind a `NOTICE#` marker, the rest idempotent by nature. A crash
//! between the write and the effects loses nothing; the next drain (the same
//! queue message retried, or the daily sweep) runs what is left.
//!
//! [`BillingEffects`] is implemented by the tasks that own each part: task 2
//! wake, pause, resume and the support queue; task 3 `relay_state`; task 5
//! `send`. [`NoEffects`] does nothing, so billing can ship first.

use std::sync::Mutex;

use serde::{Deserialize, Serialize};

use super::types::{PendingEffect, RelayState};

/// A repository id as the repos table keys it.
pub type RepoId = String;

/// Every billing email (spec 17.2). Task 5 renders them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Template {
    SubscriptionStarted,
    PaymentReceipt,
    AnnualRenewalUpcoming,
    PaymentFailed,
    PaymentFailedReminder,
    PaymentFailedFinal,
    TeamRestricted,
    PaymentRecovered,
    PaymentActionRequired,
    CardExpiring,
    CardChanged,
    CancelScheduled,
    CancelUndone,
    SubscriptionEnded,
    SubscriptionEndedUnpaid,
    PlanChanged,
    PlanChangedByStaff,
    RefundIssued,
    DisputeOpened,
    FreeLimitNear,
    FreeLimitReached,
    BillingEmailChanged,
    InvoiceCopy,
    RelayFreeStarted,
    RelayBillingNeeded,
    RelayStopped,
    RelayLinked,
    RelayPaymentWarning,
    VatIdUnverified,
    FreeWaitingRuns,
    RelayRestored,
    /// A week before an unpaid install's CoderHelm address shows the
    /// holding page (8.5).
    RelayAddressEnding,
    /// A week before that address is released.
    RelayAddressReleasing,
    /// The team's model provider refused its key (spec 6.4).
    ModelKeyRefused,
}

impl Template {
    pub const ALL: [Template; 34] = [
        Template::SubscriptionStarted,
        Template::PaymentReceipt,
        Template::AnnualRenewalUpcoming,
        Template::PaymentFailed,
        Template::PaymentFailedReminder,
        Template::PaymentFailedFinal,
        Template::TeamRestricted,
        Template::PaymentRecovered,
        Template::PaymentActionRequired,
        Template::CardExpiring,
        Template::CardChanged,
        Template::CancelScheduled,
        Template::CancelUndone,
        Template::SubscriptionEnded,
        Template::SubscriptionEndedUnpaid,
        Template::PlanChanged,
        Template::PlanChangedByStaff,
        Template::RefundIssued,
        Template::DisputeOpened,
        Template::FreeLimitNear,
        Template::FreeLimitReached,
        Template::BillingEmailChanged,
        Template::InvoiceCopy,
        Template::RelayFreeStarted,
        Template::RelayBillingNeeded,
        Template::RelayStopped,
        Template::RelayLinked,
        Template::RelayPaymentWarning,
        Template::VatIdUnverified,
        Template::FreeWaitingRuns,
        Template::RelayRestored,
        Template::RelayAddressEnding,
        Template::RelayAddressReleasing,
        Template::ModelKeyRefused,
    ];

    pub fn as_str(self) -> &'static str {
        Template::ALL
            .iter()
            .position(|t| *t == self)
            .map(|i| TEMPLATE_NAMES[i])
            .unwrap_or("unknown")
    }

    pub fn parse(s: &str) -> Option<Template> {
        TEMPLATE_NAMES
            .iter()
            .position(|n| *n == s)
            .map(|i| Template::ALL[i])
    }
}

const TEMPLATE_NAMES: [&str; 34] = [
    "subscription_started",
    "payment_receipt",
    "annual_renewal_upcoming",
    "payment_failed",
    "payment_failed_reminder",
    "payment_failed_final",
    "team_restricted",
    "payment_recovered",
    "payment_action_required",
    "card_expiring",
    "card_changed",
    "cancel_scheduled",
    "cancel_undone",
    "subscription_ended",
    "subscription_ended_unpaid",
    "plan_changed",
    "plan_changed_by_staff",
    "refund_issued",
    "dispute_opened",
    "free_limit_near",
    "free_limit_reached",
    "billing_email_changed",
    "invoice_copy",
    "relay_free_started",
    "relay_billing_needed",
    "relay_stopped",
    "relay_linked",
    "relay_payment_warning",
    "vat_id_unverified",
    "free_waiting_runs",
    "relay_restored",
    "relay_address_ending",
    "relay_address_releasing",
    "model_key_refused",
];

/// One side effect, typed. Stored in the outbox as [`PendingEffect`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    WakePlanWaiters,
    /// Downgrade: repositories over the Free limit switched off (`paused_by:
    /// "plan"`), keeping the ones chosen in the cancel dialog.
    PauseRepos {
        keep: Vec<RepoId>,
    },
    ResumeRepos,
    /// Every relay install this team pays for moves to `state`.
    RelayTeam {
        state: RelayState,
    },
    Send {
        template: Template,
    },
    Audit {
        action: String,
    },
    StaffAlert {
        name: String,
    },
    RefreshSupportQueue,
    /// Stripe: pause collection for a dispute (`pause_collection=void`).
    PauseCollection,
}

impl Effect {
    /// The effect with its once-only key.
    pub fn pending(&self, key: &str, now: &str) -> PendingEffect {
        let kind = match self {
            Effect::WakePlanWaiters => "wake_plan_waiters".to_string(),
            Effect::PauseRepos { keep } => format!("pause_repos:{}", keep.join(",")),
            Effect::ResumeRepos => "resume_repos".into(),
            Effect::RelayTeam { state } => format!(
                "relay_team:{}",
                serde_json::to_value(state)
                    .ok()
                    .and_then(|v| v.as_str().map(str::to_string))
                    .unwrap_or_default()
            ),
            Effect::Send { template } => format!("send:{}", template.as_str()),
            Effect::Audit { action } => format!("audit:{action}"),
            Effect::StaffAlert { name } => format!("staff_alert:{name}"),
            Effect::RefreshSupportQueue => "refresh_support_queue".into(),
            Effect::PauseCollection => "stripe:pause_collection".into(),
        };
        PendingEffect {
            kind,
            key: key.to_string(),
            added_at: now.to_string(),
            seq: 0,
            claimed_by: None,
            claimed_at: None,
        }
    }

    pub fn parse(p: &PendingEffect) -> Option<Effect> {
        let (head, arg) = p.kind.split_once(':').unwrap_or((p.kind.as_str(), ""));
        Some(match head {
            "wake_plan_waiters" => Effect::WakePlanWaiters,
            "pause_repos" => Effect::PauseRepos {
                keep: arg
                    .split(',')
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .collect(),
            },
            "resume_repos" => Effect::ResumeRepos,
            "relay_team" => Effect::RelayTeam {
                state: serde_json::from_value(serde_json::Value::String(arg.into())).ok()?,
            },
            "send" => Effect::Send {
                template: Template::parse(arg)?,
            },
            "audit" => Effect::Audit {
                action: arg.to_string(),
            },
            "staff_alert" => Effect::StaffAlert {
                name: arg.to_string(),
            },
            "refresh_support_queue" => Effect::RefreshSupportQueue,
            "stripe" if arg == "pause_collection" => Effect::PauseCollection,
            _ => return None,
        })
    }
}

/// The side effects other tasks implement. Every method is idempotent: the
/// outbox may run one twice after a crash (emails are guarded by their
/// `NOTICE#` marker before `send` is called).
#[async_trait::async_trait]
pub trait BillingEffects: Send + Sync {
    async fn wake_plan_waiters(&self, team: &str) -> Result<(), String>;
    async fn pause_repos(&self, team: &str, keep: Vec<RepoId>) -> Result<(), String>;
    async fn resume_repos(&self, team: &str) -> Result<(), String>;
    async fn relay_state(&self, install: &str, state: RelayState) -> Result<(), String>;
    /// `key` is the once-only key (an invoice id and attempt, a period end).
    async fn send(&self, template: Template, team: &str, key: &str) -> Result<(), String>;
    async fn refresh_support_queue(&self, team: &str) -> Result<(), String>;
    /// The team's audit entry (`billing.<action>`). Default: a log line.
    async fn audit(&self, team: &str, action: &str, key: &str) -> Result<(), String> {
        tracing::info!(team_id = %team, action = %format!("billing.{action}"), object = %key, "billing audit");
        Ok(())
    }
    /// A staff alert (to support@; off in CI). Default: a warning log line.
    async fn staff_alert(&self, team: &str, name: &str, key: &str) -> Result<(), String> {
        tracing::warn!(team_id = %team, alert = %name, object = %key, "billing staff alert");
        Ok(())
    }
}

/// What [`BillingEffects::send`] answers for an email that must be read
/// ([`super::mail::needs_a_reader`]) and reached nobody.
pub const NO_RECIPIENTS: &str = "no recipients";

/// Does nothing: billing's default until the owning tasks land.
pub struct NoEffects;

#[async_trait::async_trait]
impl BillingEffects for NoEffects {
    async fn wake_plan_waiters(&self, _team: &str) -> Result<(), String> {
        Ok(())
    }
    async fn pause_repos(&self, _team: &str, _keep: Vec<RepoId>) -> Result<(), String> {
        Ok(())
    }
    async fn resume_repos(&self, _team: &str) -> Result<(), String> {
        Ok(())
    }
    async fn relay_state(&self, _install: &str, _state: RelayState) -> Result<(), String> {
        Ok(())
    }
    async fn send(&self, _template: Template, _team: &str, _key: &str) -> Result<(), String> {
        Ok(())
    }
    async fn refresh_support_queue(&self, _team: &str) -> Result<(), String> {
        Ok(())
    }
}

/// Records every call (tests), and can fail the next ones.
#[derive(Default)]
pub struct Recording {
    pub calls: Mutex<Vec<String>>,
    fail_next: Mutex<usize>,
}

impl Recording {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
    /// The templates sent, in order.
    pub fn sent(&self) -> Vec<String> {
        self.calls()
            .into_iter()
            .filter_map(|c| {
                c.strip_prefix("send:")
                    .map(|s| s.split('|').next().unwrap_or("").to_string())
            })
            .collect()
    }
    pub fn fail_next(&self, n: usize) {
        *self.fail_next.lock().unwrap_or_else(|e| e.into_inner()) = n;
    }
    fn record(&self, s: String) -> Result<(), String> {
        let mut f = self.fail_next.lock().unwrap_or_else(|e| e.into_inner());
        if *f > 0 {
            *f -= 1;
            return Err("injected effect failure".into());
        }
        self.calls.lock().unwrap_or_else(|e| e.into_inner()).push(s);
        Ok(())
    }
}

#[async_trait::async_trait]
impl BillingEffects for Recording {
    async fn wake_plan_waiters(&self, team: &str) -> Result<(), String> {
        self.record(format!("wake:{team}"))
    }
    async fn pause_repos(&self, team: &str, keep: Vec<RepoId>) -> Result<(), String> {
        self.record(format!("pause_repos:{team}|{}", keep.join(",")))
    }
    async fn resume_repos(&self, team: &str) -> Result<(), String> {
        self.record(format!("resume_repos:{team}"))
    }
    async fn relay_state(&self, install: &str, state: RelayState) -> Result<(), String> {
        self.record(format!("relay:{install}|{state:?}"))
    }
    async fn send(&self, template: Template, team: &str, key: &str) -> Result<(), String> {
        self.record(format!("send:{}|{team}|{key}", template.as_str()))
    }
    async fn refresh_support_queue(&self, team: &str) -> Result<(), String> {
        self.record(format!("support:{team}"))
    }
    async fn audit(&self, team: &str, action: &str, _key: &str) -> Result<(), String> {
        self.record(format!("audit:{team}|{action}"))
    }
    async fn staff_alert(&self, team: &str, name: &str, _key: &str) -> Result<(), String> {
        self.record(format!("alert:{team}|{name}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn template_names_round_trip() {
        for t in Template::ALL {
            assert_eq!(Template::parse(t.as_str()), Some(t), "{t:?}");
            // The stored name is the serde name too.
            assert_eq!(
                serde_json::to_value(t).unwrap(),
                serde_json::json!(t.as_str())
            );
        }
    }

    #[test]
    fn effects_round_trip_through_the_outbox() {
        let all = vec![
            Effect::WakePlanWaiters,
            Effect::PauseRepos {
                keep: vec!["r1".into(), "r2".into()],
            },
            Effect::PauseRepos { keep: vec![] },
            Effect::ResumeRepos,
            Effect::RelayTeam {
                state: RelayState::Grace,
            },
            Effect::Send {
                template: Template::PaymentFailed,
            },
            Effect::Audit {
                action: "active_to_past_due".into(),
            },
            Effect::StaffAlert {
                name: "dispute".into(),
            },
            Effect::RefreshSupportQueue,
            Effect::PauseCollection,
        ];
        for e in all {
            let p = e.pending("k", "2026-12-11T00:00:00Z");
            assert_eq!(Effect::parse(&p), Some(e.clone()), "{p:?}");
        }
    }
}
