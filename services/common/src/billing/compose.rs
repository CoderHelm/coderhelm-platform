//! The one [`BillingEffects`] the running deployment installs, made of the
//! parts each billing task owns:
//!
//! * the plan side ([`PlanSide`], task 2): wake waiting work, pause and
//!   resume repositories, the support queue's plan, audit and staff alerts;
//! * the relay side ([`RelaySide`], task 3): an install's relay state;
//! * the mail side ([`MailSide`], task 5): billing emails.
//!
//! The gateway and the worker install [`ComposedEffects`] once at start
//! (`billing::set_effects`). The relay and mail parts register themselves
//! with [`set_relay`] and [`set_mail`], at start too, and are read at call
//! time: a part that isn't registered does nothing and answers `Ok`, so no
//! part waits on another to ship.

use std::sync::{Arc, RwLock};

use super::effects::{BillingEffects, RepoId, Template};
use super::types::RelayState;

/// Task 2's part: the plan's side effects.
#[async_trait::async_trait]
pub trait PlanSide: Send + Sync {
    async fn wake_plan_waiters(&self, team: &str) -> Result<(), String>;
    async fn pause_repos(&self, team: &str, keep: Vec<RepoId>) -> Result<(), String>;
    async fn resume_repos(&self, team: &str) -> Result<(), String>;
    async fn refresh_support_queue(&self, team: &str) -> Result<(), String>;
    /// The team's audit entry (`billing.<action>`). Default: a log line.
    async fn audit(&self, team: &str, action: &str, key: &str) -> Result<(), String> {
        tracing::info!(team_id = %team, action = %format!("billing.{action}"), object = %key, "billing audit");
        Ok(())
    }
    /// A staff alert. Default: a warning log line.
    async fn staff_alert(&self, team: &str, name: &str, key: &str) -> Result<(), String> {
        tracing::warn!(team_id = %team, alert = %name, object = %key, "billing staff alert");
        Ok(())
    }
}

/// Task 3's part: moves one install's relay to `state`.
#[async_trait::async_trait]
pub trait RelaySide: Send + Sync {
    async fn relay_state(&self, install: &str, state: RelayState) -> Result<(), String>;
}

/// Task 5's part: sends one billing email (`key` is its once-only key; the
/// outbox checked its `NOTICE#` marker before calling).
#[async_trait::async_trait]
pub trait MailSide: Send + Sync {
    async fn send(&self, template: Template, team: &str, key: &str) -> Result<(), String>;
}

fn relay_slot() -> &'static RwLock<Option<Arc<dyn RelaySide>>> {
    static S: std::sync::OnceLock<RwLock<Option<Arc<dyn RelaySide>>>> = std::sync::OnceLock::new();
    S.get_or_init(|| RwLock::new(None))
}

fn mail_slot() -> &'static RwLock<Option<Arc<dyn MailSide>>> {
    static S: std::sync::OnceLock<RwLock<Option<Arc<dyn MailSide>>>> = std::sync::OnceLock::new();
    S.get_or_init(|| RwLock::new(None))
}

/// Registers the relay part (task 3, at start).
pub fn set_relay(relay: Arc<dyn RelaySide>) {
    *relay_slot().write().unwrap_or_else(|e| e.into_inner()) = Some(relay);
}

/// Registers the mail part (task 5, at start).
pub fn set_mail(mail: Arc<dyn MailSide>) {
    *mail_slot().write().unwrap_or_else(|e| e.into_inner()) = Some(mail);
}

fn relay() -> Option<Arc<dyn RelaySide>> {
    relay_slot()
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
}

fn mail() -> Option<Arc<dyn MailSide>> {
    mail_slot()
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
}

/// The billing emails (task 5) are the mail part.
#[async_trait::async_trait]
impl MailSide for super::mail::BillingMail {
    async fn send(&self, template: Template, team: &str, key: &str) -> Result<(), String> {
        super::mail::BillingMail::send(self, template, team, key).await
    }
}

/// Every part, behind the one trait the outbox drains through.
pub struct ComposedEffects {
    pub plan: Arc<dyn PlanSide>,
}

impl ComposedEffects {
    pub fn new(plan: Arc<dyn PlanSide>) -> ComposedEffects {
        ComposedEffects { plan }
    }
}

#[async_trait::async_trait]
impl BillingEffects for ComposedEffects {
    async fn wake_plan_waiters(&self, team: &str) -> Result<(), String> {
        self.plan.wake_plan_waiters(team).await
    }
    async fn pause_repos(&self, team: &str, keep: Vec<RepoId>) -> Result<(), String> {
        self.plan.pause_repos(team, keep).await
    }
    async fn resume_repos(&self, team: &str) -> Result<(), String> {
        self.plan.resume_repos(team).await
    }
    async fn relay_state(&self, install: &str, state: RelayState) -> Result<(), String> {
        match relay() {
            Some(r) => r.relay_state(install, state).await,
            None => Ok(()),
        }
    }
    async fn send(&self, template: Template, team: &str, key: &str) -> Result<(), String> {
        match mail() {
            Some(m) => m.send(template, team, key).await,
            None => Ok(()),
        }
    }
    async fn refresh_support_queue(&self, team: &str) -> Result<(), String> {
        self.plan.refresh_support_queue(team).await
    }
    async fn audit(&self, team: &str, action: &str, key: &str) -> Result<(), String> {
        self.plan.audit(team, action, key).await
    }
    async fn staff_alert(&self, team: &str, name: &str, key: &str) -> Result<(), String> {
        self.plan.staff_alert(team, name, key).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[derive(Default)]
    struct Log(Mutex<Vec<String>>);
    impl Log {
        fn push(&self, s: String) -> Result<(), String> {
            self.0.lock().unwrap().push(s);
            Ok(())
        }
        fn all(&self) -> Vec<String> {
            self.0.lock().unwrap().clone()
        }
    }

    #[async_trait::async_trait]
    impl PlanSide for Log {
        async fn wake_plan_waiters(&self, team: &str) -> Result<(), String> {
            self.push(format!("wake:{team}"))
        }
        async fn pause_repos(&self, team: &str, keep: Vec<RepoId>) -> Result<(), String> {
            self.push(format!("pause:{team}:{}", keep.join(",")))
        }
        async fn resume_repos(&self, team: &str) -> Result<(), String> {
            self.push(format!("resume:{team}"))
        }
        async fn refresh_support_queue(&self, team: &str) -> Result<(), String> {
            self.push(format!("support:{team}"))
        }
    }
    #[async_trait::async_trait]
    impl RelaySide for Log {
        async fn relay_state(&self, install: &str, state: RelayState) -> Result<(), String> {
            self.push(format!("relay:{install}:{state:?}"))
        }
    }
    #[async_trait::async_trait]
    impl MailSide for Log {
        async fn send(&self, template: Template, team: &str, key: &str) -> Result<(), String> {
            self.push(format!("send:{}:{team}:{key}", template.as_str()))
        }
    }

    #[test]
    fn the_billing_emails_are_a_mail_part() {
        fn is_mail_side<T: MailSide>() {}
        is_mail_side::<crate::billing::mail::BillingMail>();
    }

    // One test owns the process-wide slots, so the two halves run in order.
    #[tokio::test]
    async fn each_call_goes_to_its_part_and_missing_parts_do_nothing() {
        let plan = Arc::new(Log::default());
        let fx = ComposedEffects::new(plan.clone());
        // Nothing registered yet: relay and mail answer Ok and do nothing.
        assert!(fx.relay_state("i1", RelayState::Grace).await.is_ok());
        assert!(fx
            .send(Template::PaymentFailed, "TEAM#a", "k")
            .await
            .is_ok());
        fx.wake_plan_waiters("TEAM#a").await.unwrap();
        fx.pause_repos("TEAM#a", vec!["r1".into()]).await.unwrap();
        fx.resume_repos("TEAM#a").await.unwrap();
        fx.refresh_support_queue("TEAM#a").await.unwrap();
        assert_eq!(
            plan.all(),
            vec![
                "wake:TEAM#a",
                "pause:TEAM#a:r1",
                "resume:TEAM#a",
                "support:TEAM#a"
            ]
        );

        let relay = Arc::new(Log::default());
        let mail = Arc::new(Log::default());
        set_relay(relay.clone());
        set_mail(mail.clone());
        fx.relay_state("i1", RelayState::Grace).await.unwrap();
        fx.send(Template::PaymentFailed, "TEAM#a", "k")
            .await
            .unwrap();
        assert_eq!(relay.all(), vec!["relay:i1:Grace"]);
        assert_eq!(mail.all(), vec!["send:payment_failed:TEAM#a:k"]);
        assert_eq!(plan.all().len(), 4, "the plan side saw neither");
    }
}
