//! `POST /webhooks/stripe`, the inline part (spec 10.3, 10.4 steps 1 to 5
//! and 8): verify the signature, check the mode, take the event marker,
//! find the team, skip internal teams, then put `{event, team, type}` on the
//! worker queue and answer at once. The worker reconciles from Stripe's
//! current objects (`super::events`), so the payload's state is never used.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::Sha256;

use super::effects::BillingEffects;
use super::notices;
use super::store::{self, Cond, StoreError, Table};
use super::stripe::Client;
use super::types::{EventStatus, StripeMode, EVENT_PK_PREFIX, EVENT_SK};

/// Seconds a signature's timestamp may be off (either way).
pub const TOLERANCE_SECS: i64 = 300;
/// A marker `processing` for less than this is another delivery at work.
pub const PROCESSING_FOR_SECS: i64 = 120;
/// Event markers are kept 35 days (Stripe resends up to 15 days later).
pub const MARKER_TTL_DAYS: i64 = 35;

/// The events billing subscribes to; anything else is answered 200 and
/// dropped (logged by type and id only).
pub const EVENTS: &[&str] = &[
    "customer.subscription.created",
    "customer.subscription.updated",
    "customer.subscription.deleted",
    "customer.subscription.pending_update_applied",
    "customer.subscription.pending_update_expired",
    "invoice.created",
    "invoice.finalized",
    "invoice.paid",
    "invoice.payment_failed",
    "invoice.payment_action_required",
    "invoice.upcoming",
    "invoice.marked_uncollectible",
    "invoice.voided",
    "invoice.updated",
    "payment_method.attached",
    "payment_method.detached",
    "payment_method.automatically_updated",
    "payment_method.updated",
    "customer.updated",
    "customer.tax_id.created",
    "customer.tax_id.updated",
    "customer.tax_id.deleted",
    "charge.refunded",
    "credit_note.created",
    "charge.dispute.created",
    "charge.dispute.updated",
    "charge.dispute.closed",
    "charge.dispute.funds_withdrawn",
    "charge.dispute.funds_reinstated",
    "subscription_schedule.updated",
    "subscription_schedule.released",
    "subscription_schedule.completed",
    "subscription_schedule.canceled",
    "setup_intent.setup_failed",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignatureError {
    Missing,
    Malformed,
    Expired,
    Mismatch,
}

type HmacSha256 = Hmac<Sha256>;

/// Checks `Stripe-Signature` (`t=<unix>,v1=<hex>,v1=<hex>`) against every
/// configured secret: any `v1` matching any secret passes, so a secret
/// roll (two `v1` values) never drops an event. Constant-time compare.
pub fn verify(
    header: Option<&str>,
    body: &[u8],
    secrets: &[String],
    now: i64,
) -> Result<(), SignatureError> {
    let header = header.ok_or(SignatureError::Missing)?;
    let mut ts: Option<i64> = None;
    let mut sigs: Vec<Vec<u8>> = Vec::new();
    for part in header.split(',') {
        let (k, v) = part
            .trim()
            .split_once('=')
            .ok_or(SignatureError::Malformed)?;
        match k {
            "t" => ts = v.parse().ok(),
            "v1" => {
                if let Ok(b) = hex::decode(v) {
                    sigs.push(b)
                }
            }
            _ => {}
        }
    }
    let ts = ts.ok_or(SignatureError::Malformed)?;
    if sigs.is_empty() {
        return Err(SignatureError::Malformed);
    }
    if (now - ts).abs() > TOLERANCE_SECS {
        return Err(SignatureError::Expired);
    }
    for secret in secrets {
        let Ok(mut mac) = HmacSha256::new_from_slice(secret.as_bytes()) else {
            continue;
        };
        mac.update(ts.to_string().as_bytes());
        mac.update(b".");
        mac.update(body);
        let expected = mac.finalize().into_bytes();
        for s in &sigs {
            if subtle::ConstantTimeEq::ct_eq(expected.as_slice(), s.as_slice()).into() {
                return Ok(());
            }
        }
    }
    Err(SignatureError::Mismatch)
}

/// Signs a body the way Stripe does (tests and the local harness).
pub fn sign(body: &[u8], secret: &str, ts: i64) -> String {
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).expect("any key length");
    mac.update(ts.to_string().as_bytes());
    mac.update(b".");
    mac.update(body);
    format!("t={ts},v1={}", hex::encode(mac.finalize().into_bytes()))
}

/// What the worker gets: the event to reconcile for.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, Default)]
pub struct BillingEventMessage {
    pub event_id: String,
    pub team_id: String,
    pub event_type: String,
    /// `data.object.id` (empty for objects without one, `invoice.upcoming`).
    #[serde(default)]
    pub object_id: String,
    /// Worker tries so far (a failed reconcile is sent again with a delay).
    #[serde(default)]
    pub attempt: u32,
}

/// The worker queue (SQS in production).
#[async_trait::async_trait]
pub trait EventQueue: Send + Sync {
    async fn enqueue(&self, msg: &BillingEventMessage) -> Result<(), String>;
}

/// Sends `{"type": "billing_event", ...}` to the tickets queue.
pub struct SqsQueue {
    pub sqs: aws_sdk_sqs::Client,
    pub queue_url: String,
}

#[async_trait::async_trait]
impl EventQueue for SqsQueue {
    async fn enqueue(&self, msg: &BillingEventMessage) -> Result<(), String> {
        let body =
            serde_json::to_string(&crate::messages::WorkerMessage::BillingEvent(msg.clone()))
                .map_err(|e| e.to_string())?;
        self.sqs
            .send_message()
            .queue_url(&self.queue_url)
            .message_body(body)
            .send()
            .await
            .map(|_| ())
            .map_err(|e| aws_sdk_sqs::error::DisplayErrorContext(&e).to_string())
    }
}

/// A queue in memory (tests).
#[derive(Default)]
pub struct MemoryQueue {
    pub sent: std::sync::Mutex<Vec<BillingEventMessage>>,
    pub fail: std::sync::atomic::AtomicBool,
}

impl MemoryQueue {
    pub fn take(&self) -> Vec<BillingEventMessage> {
        std::mem::take(&mut *self.sent.lock().unwrap_or_else(|e| e.into_inner()))
    }
}

#[async_trait::async_trait]
impl EventQueue for MemoryQueue {
    async fn enqueue(&self, msg: &BillingEventMessage) -> Result<(), String> {
        if self.fail.load(std::sync::atomic::Ordering::SeqCst) {
            return Err("injected queue failure".into());
        }
        self.sent
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(msg.clone());
        Ok(())
    }
}

/// What the webhook needs.
pub struct Intake {
    pub table: Arc<dyn Table>,
    pub stripe: Client,
    pub secrets: Vec<String>,
    pub mode: StripeMode,
    pub queue: Arc<dyn EventQueue>,
    pub effects: Arc<dyn BillingEffects>,
}

/// The webhook's answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Answer {
    pub status: u16,
    /// What happened, for logs and tests (never the payload).
    pub outcome: &'static str,
}

fn answer(status: u16, outcome: &'static str) -> Answer {
    Answer { status, outcome }
}

fn marker_key(id: &str) -> String {
    format!("{EVENT_PK_PREFIX}{id}")
}

fn s(v: &Value, ptr: &str) -> Option<String> {
    v.pointer(ptr)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

impl Intake {
    async fn mark(
        &self,
        id: &str,
        status: EventStatus,
        team: Option<&str>,
        error: Option<&str>,
        prior: &Value,
    ) -> Result<(), StoreError> {
        let mut item = prior.as_object().cloned().unwrap_or_default();
        item.insert("status".into(), json!(status));
        if let Some(t) = team {
            item.insert("team_id".into(), json!(t));
        }
        if let Some(e) = error {
            item.insert("error".into(), json!(e));
        }
        self.table.put(item, Cond::Any).await.map(|_| {
            let _ = id;
        })
    }

    async fn alert(&self, team: &str, name: &str, key: &str) {
        let _ = self.effects.staff_alert(team, name, key).await;
    }

    /// Resolves the team an event is about (10.4 step 4).
    async fn team_of(&self, event_type: &str, ev: &Value) -> Result<Option<String>, String> {
        let obj = ev.pointer("/data/object").cloned().unwrap_or(Value::Null);
        let kind = s(&obj, "/object").unwrap_or_default();
        let mut customer = s(&obj, "/customer");
        let mut team_meta = s(&obj, "/metadata/team_id");
        if kind == "customer" {
            customer = s(&obj, "/id");
        }
        if kind == "invoice" {
            team_meta =
                team_meta.or_else(|| s(&obj, "/parent/subscription_details/metadata/team_id"));
        }
        if kind == "dispute" || event_type.starts_with("charge.dispute.") {
            if let Some(charge) = s(&obj, "/charge") {
                let c = self
                    .stripe
                    .retrieve_charge(&charge)
                    .await
                    .map_err(|e| e.to_string())?;
                customer = c.customer;
            }
        }
        if event_type == "payment_method.detached" {
            customer = customer.or_else(|| s(ev, "/data/previous_attributes/customer"));
        }
        // Subscriptions and schedules carry the team in their metadata;
        // everything else goes through the customer's index row.
        let by_meta = matches!(
            kind.as_str(),
            "subscription" | "subscription_schedule" | "invoice"
        );
        if by_meta {
            if let Some(t) = team_meta.as_ref().filter(|t| t.starts_with("TEAM#")) {
                // Only a team whose row names this customer (or no customer yet).
                if let Some(row) = store::get_row(self.table.as_ref(), t)
                    .await
                    .map_err(|e| e.to_string())?
                {
                    if customer.is_none()
                        || row.stripe_customer_id.is_none()
                        || row.stripe_customer_id == customer
                    {
                        return Ok(Some(t.clone()));
                    }
                }
            }
        }
        match customer {
            Some(c) => store::team_for_customer(self.table.as_ref(), &c)
                .await
                .map_err(|e| e.to_string()),
            None => Ok(None),
        }
    }

    /// Handles one delivery.
    pub async fn handle(&self, signature: Option<&str>, body: &[u8], now: DateTime<Utc>) -> Answer {
        // 1. The signature. Nothing about a bad request is logged but that.
        if verify(signature, body, &self.secrets, now.timestamp()).is_err() {
            tracing::warn!(
                metric = "billing.webhook.bad_signature",
                "stripe webhook signature refused"
            );
            return answer(400, "bad_signature");
        }
        let Ok(ev) = serde_json::from_slice::<Value>(body) else {
            return answer(400, "unreadable");
        };
        let (Some(id), Some(event_type)) = (s(&ev, "/id"), s(&ev, "/type")) else {
            return answer(400, "unreadable");
        };
        if !EVENTS.contains(&event_type.as_str()) {
            tracing::info!(event = %id, kind = %event_type, "stripe event not used");
            return answer(200, "not_subscribed");
        }
        // 2. The mode.
        let live = ev.get("livemode").and_then(Value::as_bool).unwrap_or(false);
        if live != (self.mode == StripeMode::Live) {
            tracing::warn!(metric = "billing.webhook.mode_mismatch", event = %id, "stripe event from the other mode");
            self.alert("-", "mode_mismatch", &id).await;
            return answer(200, "mode_mismatch");
        }
        // 3. The marker.
        let key = marker_key(&id);
        let received_at = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let fresh = json!({
            "pk": key,
            "sk": EVENT_SK,
            "type": event_type,
            "received_at": received_at,
            "status": EventStatus::Processing,
            "ttl": now.timestamp() + MARKER_TTL_DAYS * 86_400,
        });
        let mut marker = fresh.clone();
        match self
            .table
            .put(fresh.as_object().cloned().unwrap_or_default(), Cond::Absent)
            .await
        {
            Ok(()) => {}
            Err(StoreError::Conflict) => {
                let existing = match self.table.get(&key, EVENT_SK).await {
                    Ok(Some(i)) => Value::Object(i),
                    Ok(None) => return answer(409, "marker_race"),
                    Err(_) => return answer(500, "store_error"),
                };
                let status: Option<EventStatus> = existing
                    .get("status")
                    .and_then(|v| serde_json::from_value(v.clone()).ok());
                let age = existing
                    .get("received_at")
                    .and_then(Value::as_str)
                    .and_then(super::derive::parse_time)
                    .map(|t| (now - t).num_seconds())
                    .unwrap_or(i64::MAX);
                match status {
                    Some(EventStatus::Done | EventStatus::Ignored | EventStatus::Queued) => {
                        return answer(200, "duplicate")
                    }
                    Some(EventStatus::Processing) if age < PROCESSING_FOR_SECS => {
                        return answer(409, "in_progress")
                    }
                    _ => {
                        // Failed, or processing too long: take it over.
                        let mut took = existing.as_object().cloned().unwrap_or_default();
                        took.insert("status".into(), json!(EventStatus::Processing));
                        took.insert("received_at".into(), json!(received_at));
                        took.remove("error");
                        let cond = Cond::Eq(vec![
                            (
                                "status".into(),
                                existing.get("status").cloned().unwrap_or(Value::Null),
                            ),
                            (
                                "received_at".into(),
                                existing.get("received_at").cloned().unwrap_or(Value::Null),
                            ),
                        ]);
                        match self.table.put(took.clone(), cond).await {
                            Ok(()) => marker = Value::Object(took),
                            Err(StoreError::Conflict) => return answer(409, "in_progress"),
                            Err(_) => return answer(500, "store_error"),
                        }
                    }
                }
            }
            Err(_) => return answer(500, "store_error"),
        }
        // 4. The team.
        let team = match self.team_of(&event_type, &ev).await {
            Ok(t) => t,
            Err(e) => {
                let _ = self
                    .mark(&id, EventStatus::Failed, None, Some(&e), &marker)
                    .await;
                return answer(500, "resolve_failed");
            }
        };
        let Some(team) = team else {
            let _ = self
                .mark(&id, EventStatus::Ignored, None, None, &marker)
                .await;
            tracing::warn!(metric = "billing.webhook.unknown_customer", event = %id, "stripe event for no team");
            self.alert("-", "unknown_customer", &id).await;
            return answer(200, "unknown_customer");
        };
        // 5. Internal teams: nothing is written to their row.
        match store::get_row(self.table.as_ref(), &team).await {
            Ok(Some(r)) if r.internal => {
                let _ = self
                    .mark(&id, EventStatus::Ignored, Some(&team), None, &marker)
                    .await;
                let day = now.format("%Y-%m-%d").to_string();
                if let Ok(true) = notices::claim(
                    self.table.as_ref(),
                    &team,
                    "staff_internal_team_event",
                    &day,
                    &received_at,
                )
                .await
                {
                    self.alert(&team, "internal_team_event", &id).await;
                }
                return answer(200, "internal_team");
            }
            Ok(_) => {}
            Err(e) => {
                let _ = self
                    .mark(
                        &id,
                        EventStatus::Failed,
                        None,
                        Some(&e.to_string()),
                        &marker,
                    )
                    .await;
                return answer(500, "store_error");
            }
        }
        // 8. Queue it for the worker and answer.
        let msg = BillingEventMessage {
            event_id: id.clone(),
            team_id: team.clone(),
            event_type,
            object_id: s(&ev, "/data/object/id").unwrap_or_default(),
            attempt: 0,
        };
        if let Err(e) = self.queue.enqueue(&msg).await {
            let _ = self
                .mark(&id, EventStatus::Failed, Some(&team), Some(&e), &marker)
                .await;
            return answer(500, "enqueue_failed");
        }
        let _ = self
            .mark(&id, EventStatus::Queued, Some(&team), None, &marker)
            .await;
        answer(200, "queued")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secret() -> String {
        format!("{}{}", "whsec_", "test_only_signing_value")
    }

    #[test]
    fn signatures() {
        let body = br#"{"id":"evt_TEST_0001"}"#;
        let now = 1_765_000_000;
        let good = sign(body, &secret(), now);
        let s = vec![secret()];
        assert_eq!(verify(Some(&good), body, &s, now), Ok(()));
        // Wrong secret.
        assert_eq!(
            verify(Some(&good), body, &["other".into()], now),
            Err(SignatureError::Mismatch)
        );
        // 301 seconds old, and from the future.
        assert_eq!(
            verify(Some(&good), body, &s, now + 301),
            Err(SignatureError::Expired)
        );
        assert_eq!(verify(Some(&good), body, &s, now + 300), Ok(()));
        assert_eq!(
            verify(Some(&good), body, &s, now - 301),
            Err(SignatureError::Expired)
        );
        // Missing header, malformed header.
        assert_eq!(verify(None, body, &s, now), Err(SignatureError::Missing));
        assert_eq!(
            verify(Some("garbage"), body, &s, now),
            Err(SignatureError::Malformed)
        );
        assert_eq!(
            verify(Some(&format!("t={now}")), body, &s, now),
            Err(SignatureError::Malformed)
        );
        // One byte of the body changed.
        let mut changed = body.to_vec();
        changed[5] ^= 1;
        assert_eq!(
            verify(Some(&good), &changed, &s, now),
            Err(SignatureError::Mismatch)
        );
    }

    #[test]
    fn two_v1_signatures_during_a_secret_roll() {
        let body = b"{}";
        let now = 1_765_000_000;
        let old = sign(body, "old-secret-value", now);
        let new = sign(body, &secret(), now);
        let v1_new = new.split(",v1=").nth(1).unwrap();
        // Stripe sends both: the old secret's and the new one's.
        let both = format!("{old},v1={v1_new}");
        assert_eq!(verify(Some(&both), body, &[secret()], now), Ok(()));
        assert_eq!(
            verify(Some(&both), body, &["old-secret-value".into()], now),
            Ok(())
        );
        // And a config holding both secrets accepts either alone.
        let two = vec!["old-secret-value".to_string(), secret()];
        assert_eq!(verify(Some(&old), body, &two, now), Ok(()));
        assert_eq!(verify(Some(&new), body, &two, now), Ok(()));
    }
}
