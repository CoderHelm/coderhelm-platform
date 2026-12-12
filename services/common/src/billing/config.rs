//! Billing's runtime config: the Stripe fields of the deployment's own
//! secret (`coderhelm/<stage>/secrets`), read at start and every 10 minutes
//! so a key or price swap needs no deploy (spec 10.1).
//!
//! Nothing here is ever logged but the mode. The key lives in a
//! [`SecretKey`], whose `Debug` prints `sk_***`. The old `stripe_price_id`
//! and `stripe_overage_price_id` fields are ignored.

use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use serde::Deserialize;

use super::derive::PriceIds;
use super::stripe::SecretKey;
use super::types::StripeMode;

pub const REFRESH_EVERY: Duration = Duration::from_secs(600);

#[derive(Deserialize, Default)]
struct Fields {
    #[serde(default)]
    stripe_secret_key: Option<String>,
    #[serde(default)]
    stripe_publishable_key: Option<String>,
    #[serde(default)]
    stripe_webhook_secret: Option<String>,
    #[serde(default)]
    stripe_price_team_month: Option<String>,
    #[serde(default)]
    stripe_price_team_year: Option<String>,
    #[serde(default)]
    stripe_price_relay_month: Option<String>,
    #[serde(default)]
    stripe_price_relay_year: Option<String>,
    #[serde(default)]
    stripe_tax_behavior: Option<String>,
    #[serde(default)]
    stripe_tax_code: Option<String>,
}

/// The loaded config. Only built when the required fields are present.
#[derive(Clone)]
pub struct BillingConfig {
    pub secret_key: SecretKey,
    pub publishable_key: String,
    /// Webhook signing secrets: more than one while a secret rolls.
    pub webhook_secrets: Vec<String>,
    pub prices: PriceIds,
    pub tax_behavior: String,
    pub tax_code: Option<String>,
    pub mode: StripeMode,
}

impl std::fmt::Debug for BillingConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BillingConfig")
            .field("mode", &self.mode)
            .field("secret_key", &self.secret_key)
            .finish_non_exhaustive()
    }
}

fn present(v: Option<String>) -> Option<String> {
    v.map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
}

impl BillingConfig {
    /// From the secret's JSON. `None` unless the key, the webhook secret and
    /// both Team prices are there (then billing doesn't apply).
    pub fn from_secret_json(json: &str) -> Option<BillingConfig> {
        let f: Fields = serde_json::from_str(json).ok()?;
        let key = SecretKey::new(present(f.stripe_secret_key)?);
        let mode = key.mode()?;
        let webhook = present(f.stripe_webhook_secret)?;
        let team_month = present(f.stripe_price_team_month)?;
        let team_year = present(f.stripe_price_team_year)?;
        Some(BillingConfig {
            secret_key: key,
            publishable_key: present(f.stripe_publishable_key).unwrap_or_default(),
            webhook_secrets: webhook
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect(),
            prices: PriceIds {
                team_month,
                team_year,
                relay_month: present(f.stripe_price_relay_month).unwrap_or_default(),
                relay_year: present(f.stripe_price_relay_year).unwrap_or_default(),
            },
            tax_behavior: present(f.stripe_tax_behavior).unwrap_or_else(|| "exclusive".into()),
            tax_code: present(f.stripe_tax_code),
            mode,
        })
    }
}

struct Loaded {
    config: Option<Arc<BillingConfig>>,
    at: Instant,
}

static CONFIG: RwLock<Option<Loaded>> = RwLock::new(None);

/// Sets the config (start, refresh, tests). Logs the mode once per change.
pub fn set(config: Option<BillingConfig>) {
    let mode_now = config.as_ref().map(|c| c.mode);
    let mut g = CONFIG.write().unwrap_or_else(|e| e.into_inner());
    let mode_before = g.as_ref().and_then(|l| l.config.as_ref().map(|c| c.mode));
    if mode_now != mode_before {
        // Fixed strings only: nothing read from the secret reaches a log.
        match mode_now {
            Some(StripeMode::Test) => tracing::info!("billing mode: test"),
            Some(StripeMode::Live) => tracing::info!("billing mode: live"),
            None => tracing::info!("billing mode: off"),
        }
    }
    *g = Some(Loaded {
        config: config.map(Arc::new),
        at: Instant::now(),
    });
}

/// The current config, if loaded.
pub fn current() -> Option<Arc<BillingConfig>> {
    CONFIG
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .and_then(|l| l.config.clone())
}

fn stale() -> bool {
    CONFIG
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .map(|l| l.at.elapsed() >= REFRESH_EVERY)
        .unwrap_or(true)
}

/// Reads the secret and sets the config. Only on the hosted deployment: a
/// self-hosted install never looks for Stripe fields.
pub async fn load(sm: &aws_sdk_secretsmanager::Client, secret_name: &str) {
    if crate::mail::deployment() != crate::mail::Deployment::Hosted {
        set(None);
        return;
    }
    match sm.get_secret_value().secret_id(secret_name).send().await {
        Ok(r) => set(r.secret_string().and_then(BillingConfig::from_secret_json)),
        // The error names the secret, never a value.
        Err(_) => tracing::warn!("billing config not read; keeping the last one"),
    }
}

/// Re-reads the secret when the last read is 10 minutes old.
pub async fn refresh(sm: &aws_sdk_secretsmanager::Client, secret_name: &str) {
    if stale() {
        load(sm, secret_name).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secret(extra: &str) -> String {
        format!(
            r#"{{"jwt_secret":"x","stripe_secret_key":"{}{}","stripe_webhook_secret":"whsec_example_one","stripe_price_team_month":"price_TEST_TEAM_MONTH","stripe_price_team_year":"price_TEST_TEAM_YEAR","stripe_price_id":"old","stripe_overage_price_id":"old"{extra}}}"#,
            "sk_test_", "FAKE_FOR_TESTS_ONLY"
        )
    }

    #[test]
    fn reads_the_fields_and_the_mode() {
        let c = BillingConfig::from_secret_json(&secret("")).unwrap();
        assert_eq!(c.mode, StripeMode::Test);
        assert_eq!(c.prices.team_month, "price_TEST_TEAM_MONTH");
        assert_eq!(c.tax_behavior, "exclusive");
        assert_eq!(c.webhook_secrets, vec!["whsec_example_one".to_string()]);
        assert!(
            !format!("{c:?}").contains("FAKE_FOR_TESTS_ONLY"),
            "Debug printed the key"
        );
    }

    #[test]
    fn missing_required_fields_mean_no_billing() {
        assert!(BillingConfig::from_secret_json(r#"{"jwt_secret":"x"}"#).is_none());
        let no_prices = secret("").replace("price_TEST_TEAM_YEAR", "");
        assert!(BillingConfig::from_secret_json(&no_prices).is_none());
        let bad_key = secret("").replace("sk_test_", "xx_");
        assert!(BillingConfig::from_secret_json(&bad_key).is_none());
    }
}
