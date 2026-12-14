//! A thin, typed Stripe client over `reqwest` (form-encoded bodies, the
//! pinned `Stripe-Version`, bearer key), and [`Fake`], the in-memory Stripe
//! the tests use. No Stripe SDK crate: the calls are few.
//!
//! Every POST carries an `Idempotency-Key` ([`IdemKey`]). A 409
//! `idempotency_key_in_use` waits a second and retries once with the same
//! key; a 5xx or a timeout retries twice (1 s, 3 s) with the same key, then
//! the caller gets [`StripeError::Unavailable`] and the next webhook or the
//! sweep reconciles. `Stripe-Should-Retry: false` stops the retries.
//!
//! Calls about a team go through [`Client::team`], which refuses an internal
//! team ([`StripeError::InternalTeam`]) and a row created in the other mode
//! ([`StripeError::ModeMismatch`]) before anything leaves the process.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::types::{BillingRow, StripeMode};

/// The pinned API version (needs `billing_mode=flexible`: 2025-06-30.basil
/// or later). The webhook endpoint is created with the same version.
pub const STRIPE_API_VERSION: &str = "2026-11-18.endive";

const API_BASE: &str = "https://api.stripe.com";

// ── Objects (only the fields billing reads) ────────────────────────────────

/// A field Stripe may send as `null` (its "nullable" fields: metadata,
/// amounts of some objects): read as the type's default, as a missing one is.
fn null_default<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

/// A field Stripe returns as an id, or as the object when expanded.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Expandable<T> {
    Id(String),
    Object(Box<T>),
}

impl<T: HasId> Expandable<T> {
    pub fn id(&self) -> &str {
        match self {
            Expandable::Id(s) => s,
            Expandable::Object(o) => o.id(),
        }
    }
    pub fn object(&self) -> Option<&T> {
        match self {
            Expandable::Object(o) => Some(o),
            Expandable::Id(_) => None,
        }
    }
}

pub trait HasId {
    fn id(&self) -> &str;
}

macro_rules! has_id {
    ($($t:ty),*) => { $(impl HasId for $t { fn id(&self) -> &str { &self.id } })* };
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct List<T> {
    #[serde(default = "Vec::new")]
    pub data: Vec<T>,
    #[serde(default, deserialize_with = "null_default")]
    pub has_more: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Recurring {
    #[serde(default, deserialize_with = "null_default")]
    pub interval: String,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Price {
    pub id: String,
    #[serde(default)]
    pub unit_amount: Option<i64>,
    #[serde(default, deserialize_with = "null_default")]
    pub currency: String,
    #[serde(default)]
    pub recurring: Option<Recurring>,
    #[serde(default)]
    pub lookup_key: Option<String>,
    #[serde(default)]
    pub tax_behavior: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SubscriptionItem {
    pub id: String,
    pub price: Price,
    #[serde(default)]
    pub quantity: Option<u64>,
    /// On items, not the subscription, since the basil API versions.
    #[serde(default)]
    pub current_period_start: Option<i64>,
    #[serde(default)]
    pub current_period_end: Option<i64>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct PendingUpdate {
    #[serde(default)]
    pub expires_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Subscription {
    pub id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub customer: String,
    pub status: String,
    #[serde(default, deserialize_with = "null_default")]
    pub created: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub cancel_at_period_end: bool,
    #[serde(default)]
    pub cancel_at: Option<i64>,
    #[serde(default)]
    pub canceled_at: Option<i64>,
    #[serde(default, deserialize_with = "null_default")]
    pub items: List<SubscriptionItem>,
    #[serde(default)]
    pub latest_invoice: Option<Expandable<Invoice>>,
    #[serde(default)]
    pub schedule: Option<Expandable<Schedule>>,
    #[serde(default)]
    pub pending_update: Option<PendingUpdate>,
    #[serde(default)]
    pub pause_collection: Option<Value>,
    #[serde(default, deserialize_with = "null_default")]
    pub metadata: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SchedulePhaseItem {
    #[serde(default)]
    pub price: Option<Value>,
    #[serde(default)]
    pub quantity: Option<u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SchedulePhase {
    #[serde(default)]
    pub start_date: Option<i64>,
    #[serde(default)]
    pub end_date: Option<i64>,
    #[serde(default, deserialize_with = "null_default")]
    pub items: Vec<SchedulePhaseItem>,
    /// Kept when the steps are written again (a rewrite without them would
    /// drop the step's coupon).
    #[serde(default, deserialize_with = "null_default")]
    pub discounts: Vec<PhaseDiscount>,
    #[serde(default)]
    pub automatic_tax: Option<PhaseAutomaticTax>,
    #[serde(default, deserialize_with = "null_default")]
    pub metadata: BTreeMap<String, String>,
}

/// One discount of a schedule step: a coupon, a discount or a promotion
/// code (each an id, or the object when expanded).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct PhaseDiscount {
    #[serde(default)]
    pub coupon: Option<Value>,
    #[serde(default)]
    pub discount: Option<Value>,
    #[serde(default)]
    pub promotion_code: Option<Value>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct PhaseAutomaticTax {
    #[serde(default)]
    pub enabled: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Schedule {
    pub id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub status: String,
    #[serde(default)]
    pub end_behavior: Option<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub phases: Vec<SchedulePhase>,
    #[serde(default)]
    pub subscription: Option<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub metadata: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct StatusTransitions {
    #[serde(default)]
    pub finalized_at: Option<i64>,
    #[serde(default)]
    pub paid_at: Option<i64>,
    #[serde(default)]
    pub voided_at: Option<i64>,
    #[serde(default)]
    pub marked_uncollectible_at: Option<i64>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SubscriptionDetails {
    #[serde(default)]
    pub subscription: Option<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub metadata: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct InvoiceParent {
    #[serde(default)]
    pub subscription_details: Option<SubscriptionDetails>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct PaymentError {
    #[serde(default)]
    pub code: Option<String>,
    #[serde(default)]
    pub decline_code: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct PaymentIntent {
    pub id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub status: String,
    #[serde(default)]
    pub last_payment_error: Option<PaymentError>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct InvoicePaymentRef {
    #[serde(default)]
    pub payment_intent: Option<Expandable<PaymentIntent>>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct InvoicePayment {
    #[serde(default)]
    pub payment: Option<InvoicePaymentRef>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub created: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Invoice {
    pub id: String,
    #[serde(default)]
    pub customer: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub number: Option<String>,
    #[serde(default)]
    pub billing_reason: Option<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub amount_due: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub amount_paid: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub total: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub currency: String,
    #[serde(default, deserialize_with = "null_default")]
    pub attempt_count: u64,
    #[serde(default)]
    pub next_payment_attempt: Option<i64>,
    #[serde(default, deserialize_with = "null_default")]
    pub created: i64,
    #[serde(default)]
    pub period_start: Option<i64>,
    #[serde(default)]
    pub period_end: Option<i64>,
    #[serde(default, deserialize_with = "null_default")]
    pub status_transitions: StatusTransitions,
    #[serde(default)]
    pub parent: Option<InvoiceParent>,
    #[serde(default)]
    pub payments: Option<List<InvoicePayment>>,
    #[serde(default)]
    pub invoice_pdf: Option<String>,
    /// Credit notes issued after payment (refunds included).
    #[serde(default, deserialize_with = "null_default")]
    pub post_payment_credit_notes_amount: i64,
}

impl Invoice {
    /// The invoice's subscription (`parent.subscription_details`).
    pub fn subscription_id(&self) -> Option<&str> {
        self.parent
            .as_ref()?
            .subscription_details
            .as_ref()?
            .subscription
            .as_deref()
    }
    pub fn team_from_metadata(&self) -> Option<&str> {
        self.parent
            .as_ref()?
            .subscription_details
            .as_ref()?
            .metadata
            .get("team_id")
            .map(String::as_str)
    }
    /// The decline of the newest failed payment, when the payments were
    /// expanded with their PaymentIntents.
    pub fn last_payment_error(&self) -> Option<PaymentError> {
        let mut payments: Vec<&InvoicePayment> = self.payments.as_ref()?.data.iter().collect();
        payments.sort_by_key(|p| std::cmp::Reverse(p.created));
        payments.into_iter().find_map(|p| {
            p.payment
                .as_ref()?
                .payment_intent
                .as_ref()?
                .object()?
                .last_payment_error
                .clone()
        })
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Wallet {
    #[serde(rename = "type", default)]
    pub kind: String,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Card {
    #[serde(default, deserialize_with = "null_default")]
    pub brand: String,
    #[serde(default, deserialize_with = "null_default")]
    pub last4: String,
    #[serde(default, deserialize_with = "null_default")]
    pub exp_month: u32,
    #[serde(default, deserialize_with = "null_default")]
    pub exp_year: u32,
    #[serde(default)]
    pub wallet: Option<Wallet>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct PaymentMethod {
    pub id: String,
    #[serde(default)]
    pub customer: Option<String>,
    #[serde(default)]
    pub card: Option<Card>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct InvoiceSettings {
    #[serde(default)]
    pub default_payment_method: Option<Expandable<PaymentMethod>>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TaxIdVerification {
    #[serde(default, deserialize_with = "null_default")]
    pub status: String,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TaxId {
    pub id: String,
    #[serde(rename = "type", default)]
    pub kind: String,
    #[serde(default, deserialize_with = "null_default")]
    pub value: String,
    #[serde(default)]
    pub country: Option<String>,
    #[serde(default)]
    pub verification: Option<TaxIdVerification>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct StripeAddress {
    #[serde(default)]
    pub line1: Option<String>,
    #[serde(default)]
    pub line2: Option<String>,
    #[serde(default)]
    pub city: Option<String>,
    #[serde(default)]
    pub state: Option<String>,
    #[serde(default)]
    pub postal_code: Option<String>,
    #[serde(default)]
    pub country: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Customer {
    pub id: String,
    #[serde(default)]
    pub email: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub address: Option<StripeAddress>,
    #[serde(default, deserialize_with = "null_default")]
    pub invoice_settings: InvoiceSettings,
    #[serde(default)]
    pub tax_ids: Option<List<TaxId>>,
    #[serde(default, deserialize_with = "null_default")]
    pub metadata: BTreeMap<String, String>,
    #[serde(default, deserialize_with = "null_default")]
    pub deleted: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Charge {
    pub id: String,
    #[serde(default)]
    pub customer: Option<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub amount: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub amount_refunded: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub refunded: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Dispute {
    pub id: String,
    #[serde(default)]
    pub charge: Option<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub amount: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub status: String,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CreditNote {
    pub id: String,
    #[serde(default)]
    pub invoice: Option<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub amount: i64,
}

has_id!(
    Price,
    SubscriptionItem,
    Subscription,
    Schedule,
    Invoice,
    PaymentIntent,
    PaymentMethod,
    Customer,
    Charge,
    Dispute,
    CreditNote,
    TaxId
);

// ── Keys and modes ──────────────────────────────────────────────────────────

/// A secret key. Its `Debug` and `Display` never print it.
#[derive(Clone, PartialEq, Eq)]
pub struct SecretKey(String);

impl SecretKey {
    pub fn new(s: impl Into<String>) -> Self {
        SecretKey(s.into())
    }
    /// The mode the key is for, from its prefix (`sk_test_`, `sk_live_`, and
    /// the restricted `rk_` twins).
    pub fn mode(&self) -> Option<StripeMode> {
        let s = self.0.as_str();
        if s.starts_with("sk_test_") || s.starts_with("rk_test_") {
            Some(StripeMode::Test)
        } else if s.starts_with("sk_live_") || s.starts_with("rk_live_") {
            Some(StripeMode::Live)
        } else {
            None
        }
    }
    fn expose(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for SecretKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "sk_***")
    }
}

impl std::fmt::Display for SecretKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "sk_***")
    }
}

/// An `Idempotency-Key` for a POST.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdemKey(pub String);

impl IdemKey {
    /// A call made for a person's request: `<action>:<team>:<sha256(client
    /// key + canonical params)>`. The dashboard makes a new client key when
    /// the body changes, so the same key never meets other params.
    pub fn client(action: &str, team: &str, client_key: &str, params: &Params) -> IdemKey {
        let mut h = Sha256::new();
        h.update(client_key.as_bytes());
        h.update(b"\n");
        h.update(params.canonical().as_bytes());
        IdemKey(format!("{action}:{team}:{}", hex::encode(h.finalize())))
    }
    /// A call made by a job: `<action>:<team>:<object>:<date>`.
    pub fn job(action: &str, team: &str, object: &str, date: &str) -> IdemKey {
        IdemKey(format!("{action}:{team}:{object}:{date}"))
    }
    /// A key with a fixed meaning (`dispute:<team>:<dispute id>`).
    pub fn fixed(s: impl Into<String>) -> IdemKey {
        IdemKey(s.into())
    }
}

/// Form parameters, in order. Nested values are written Stripe's way:
/// `items[0][price]=...`, `expand[]=...`, `metadata[team_id]=...`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Params(pub Vec<(String, String)>);

impl Params {
    pub fn new() -> Self {
        Params(Vec::new())
    }
    pub fn add(mut self, k: impl Into<String>, v: impl Into<String>) -> Self {
        self.0.push((k.into(), v.into()));
        self
    }
    pub fn expand(mut self, fields: &[&str]) -> Self {
        for f in fields {
            self.0.push(("expand[]".into(), (*f).into()));
        }
        self
    }
    /// A JSON object flattened into form fields.
    pub fn from_json(v: &Value) -> Self {
        let mut out = Vec::new();
        fn walk(prefix: &str, v: &Value, out: &mut Vec<(String, String)>) {
            match v {
                Value::Object(m) => {
                    for (k, v) in m {
                        let key = if prefix.is_empty() {
                            k.clone()
                        } else {
                            format!("{prefix}[{k}]")
                        };
                        walk(&key, v, out);
                    }
                }
                Value::Array(a) => {
                    for (i, v) in a.iter().enumerate() {
                        walk(&format!("{prefix}[{i}]"), v, out);
                    }
                }
                Value::Null => out.push((prefix.to_string(), String::new())),
                Value::String(s) => out.push((prefix.to_string(), s.clone())),
                other => out.push((prefix.to_string(), other.to_string())),
            }
        }
        walk("", v, &mut out);
        Params(out)
    }
    pub fn encode(&self) -> String {
        self.0
            .iter()
            .map(|(k, v)| format!("{}={}", urlencoding::encode(k), urlencoding::encode(v)))
            .collect::<Vec<_>>()
            .join("&")
    }
    /// The params sorted, so the same request hashes the same.
    pub fn canonical(&self) -> String {
        let mut v = self.0.clone();
        v.sort();
        Params(v).encode()
    }
}

// ── Transport ───────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Method {
    Get,
    Post,
    Delete,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Request {
    pub method: Method,
    /// `/v1/...`
    pub path: String,
    pub params: Params,
    pub idempotency_key: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Response {
    pub status: u16,
    pub body: Value,
    /// `Stripe-Should-Retry`, when sent.
    pub should_retry: Option<bool>,
}

#[async_trait::async_trait]
pub trait Transport: Send + Sync {
    /// `Err` is a network failure or a timeout (the result is unknown).
    async fn send(&self, key: &SecretKey, req: &Request) -> Result<Response, String>;
}

/// Stripe over HTTPS.
pub struct Http {
    pub http: reqwest::Client,
    pub base: String,
}

impl Http {
    pub fn new(http: reqwest::Client) -> Self {
        Http {
            http,
            base: API_BASE.into(),
        }
    }
}

#[async_trait::async_trait]
impl Transport for Http {
    async fn send(&self, key: &SecretKey, req: &Request) -> Result<Response, String> {
        let url = format!("{}{}", self.base, req.path);
        let mut b = match req.method {
            Method::Get => self.http.get(&url).query(&req.params.0),
            Method::Delete => self.http.delete(&url).query(&req.params.0),
            Method::Post => self
                .http
                .post(&url)
                .header("Content-Type", "application/x-www-form-urlencoded")
                .body(req.params.encode()),
        };
        b = b
            .bearer_auth(key.expose())
            .header("Stripe-Version", STRIPE_API_VERSION)
            .timeout(Duration::from_secs(20));
        if let Some(k) = &req.idempotency_key {
            b = b.header("Idempotency-Key", k);
        }
        // Errors never carry the request (it holds the key in a header).
        let r = b.send().await.map_err(|e| {
            if e.is_timeout() {
                "timeout".to_string()
            } else {
                "network error".to_string()
            }
        })?;
        let status = r.status().as_u16();
        let should_retry = r
            .headers()
            .get("Stripe-Should-Retry")
            .and_then(|v| v.to_str().ok())
            .map(|v| v == "true");
        let body = r.json::<Value>().await.unwrap_or(Value::Null);
        Ok(Response {
            status,
            body,
            should_retry,
        })
    }
}

// ── Errors ──────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq)]
pub enum StripeError {
    /// The team is internal: no call is ever made for it.
    InternalTeam,
    /// The row was created in the other mode than the running key.
    ModeMismatch,
    /// No usable config (no key loaded): billing doesn't apply.
    NotConfigured,
    /// Stripe can't be reached after the retries (503 `stripe_unavailable`).
    Unavailable,
    /// Stripe answered with an error.
    Api {
        status: u16,
        code: Option<String>,
        decline_code: Option<String>,
        kind: Option<String>,
    },
    /// An answer we couldn't read.
    Decode(String),
}

impl std::fmt::Display for StripeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StripeError::InternalTeam => write!(f, "internal team: no Stripe call"),
            StripeError::ModeMismatch => write!(f, "the row's Stripe mode differs from the key's"),
            StripeError::NotConfigured => write!(f, "billing is not configured"),
            StripeError::Unavailable => write!(f, "stripe_unavailable"),
            StripeError::Api { status, code, .. } => {
                write!(
                    f,
                    "stripe error {status} {}",
                    code.as_deref().unwrap_or("-")
                )
            }
            StripeError::Decode(e) => write!(f, "stripe answer unreadable: {e}"),
        }
    }
}

impl StripeError {
    pub fn code(&self) -> Option<&str> {
        match self {
            StripeError::Api { code, .. } => code.as_deref(),
            _ => None,
        }
    }
    pub fn is_not_found(&self) -> bool {
        matches!(self, StripeError::Api { status: 404, .. })
            || self.code() == Some("resource_missing")
    }
}

fn api_error(r: &Response) -> StripeError {
    let e = r.body.get("error");
    let s = |k: &str| {
        e.and_then(|e| e.get(k))
            .and_then(Value::as_str)
            .map(str::to_string)
    };
    StripeError::Api {
        status: r.status,
        code: s("code"),
        decline_code: s("decline_code"),
        kind: s("type"),
    }
}

// ── Client ──────────────────────────────────────────────────────────────────

/// Waits between retries (a test makes it instant).
#[async_trait::async_trait]
pub trait Sleep: Send + Sync {
    async fn sleep(&self, d: Duration);
}

pub struct TokioSleep;

#[async_trait::async_trait]
impl Sleep for TokioSleep {
    async fn sleep(&self, d: Duration) {
        tokio::time::sleep(d).await
    }
}

#[derive(Clone)]
pub struct Client {
    transport: Arc<dyn Transport>,
    key: SecretKey,
    sleep: Arc<dyn Sleep>,
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client").field("key", &self.key).finish()
    }
}

impl Client {
    pub fn new(transport: Arc<dyn Transport>, key: SecretKey) -> Self {
        Client {
            transport,
            key,
            sleep: Arc::new(TokioSleep),
        }
    }

    pub fn with_sleep(mut self, sleep: Arc<dyn Sleep>) -> Self {
        self.sleep = sleep;
        self
    }

    pub fn mode(&self) -> Option<StripeMode> {
        self.key.mode()
    }

    /// The client for one team's calls: refused before any network for an
    /// internal team or a row from the other mode.
    pub fn team(&self, row: &BillingRow) -> Result<TeamClient<'_>, StripeError> {
        if row.internal {
            tracing::warn!(
                metric = "billing.stripe.internal_refused",
                "a Stripe call for an internal team was refused"
            );
            return Err(StripeError::InternalTeam);
        }
        if let (Some(m), Some(k)) = (row.stripe_mode, self.mode()) {
            if m != k {
                return Err(StripeError::ModeMismatch);
            }
        }
        Ok(TeamClient {
            client: self,
            team: row.team_id.clone(),
        })
    }

    /// One call with the retry rules above.
    pub async fn call(&self, req: Request) -> Result<Value, StripeError> {
        let mut busy_retried = false;
        let mut failures = 0u32;
        loop {
            let outcome = self.transport.send(&self.key, &req).await;
            match outcome {
                Ok(r) if (200..300).contains(&r.status) => return Ok(r.body),
                Ok(r) => {
                    let err = api_error(&r);
                    if r.status == 409
                        && err.code() == Some("idempotency_key_in_use")
                        && !busy_retried
                    {
                        busy_retried = true;
                        self.sleep.sleep(Duration::from_secs(1)).await;
                        continue;
                    }
                    let server = r.status >= 500 || r.status == 429;
                    if server && r.should_retry != Some(false) && failures < 2 {
                        self.sleep.sleep(backoff(failures)).await;
                        failures += 1;
                        continue;
                    }
                    if server {
                        return Err(StripeError::Unavailable);
                    }
                    return Err(err);
                }
                Err(_) => {
                    if failures < 2 {
                        self.sleep.sleep(backoff(failures)).await;
                        failures += 1;
                        continue;
                    }
                    return Err(StripeError::Unavailable);
                }
            }
        }
    }

    pub async fn get<T: DeserializeOwned>(
        &self,
        path: &str,
        params: Params,
    ) -> Result<T, StripeError> {
        let v = self
            .call(Request {
                method: Method::Get,
                path: path.into(),
                params,
                idempotency_key: None,
            })
            .await?;
        serde_json::from_value(v).map_err(|e| StripeError::Decode(e.to_string()))
    }

    /// Reads that resolve which team an event is about (no team yet).
    pub async fn retrieve_charge(&self, id: &str) -> Result<Charge, StripeError> {
        self.get(&format!("/v1/charges/{id}"), Params::new()).await
    }

    pub async fn retrieve_dispute(&self, id: &str) -> Result<Dispute, StripeError> {
        self.get(&format!("/v1/disputes/{id}"), Params::new()).await
    }

    pub async fn retrieve_price(&self, id: &str) -> Result<Price, StripeError> {
        self.get(&format!("/v1/prices/{id}"), Params::new()).await
    }
}

fn backoff(failures: u32) -> Duration {
    if failures == 0 {
        Duration::from_secs(1)
    } else {
        Duration::from_secs(3)
    }
}

/// Calls for one team (from [`Client::team`]).
pub struct TeamClient<'a> {
    client: &'a Client,
    team: String,
}

impl TeamClient<'_> {
    pub fn team(&self) -> &str {
        &self.team
    }

    async fn get<T: DeserializeOwned>(&self, path: &str, p: Params) -> Result<T, StripeError> {
        self.client.get(path, p).await
    }

    async fn send<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        params: Params,
        key: Option<IdemKey>,
    ) -> Result<T, StripeError> {
        let v = self
            .client
            .call(Request {
                method,
                path: path.into(),
                params,
                idempotency_key: key.map(|k| k.0),
            })
            .await?;
        serde_json::from_value(v).map_err(|e| StripeError::Decode(e.to_string()))
    }

    /// A POST: every one carries an idempotency key.
    pub async fn post<T: DeserializeOwned>(
        &self,
        path: &str,
        params: Params,
        key: IdemKey,
    ) -> Result<T, StripeError> {
        self.send(Method::Post, path, params, Some(key)).await
    }

    pub async fn retrieve_subscription(&self, id: &str) -> Result<Subscription, StripeError> {
        self.get(
            &format!("/v1/subscriptions/{id}"),
            Params::new().expand(&[
                "latest_invoice",
                "latest_invoice.payments.data.payment.payment_intent",
                "schedule",
            ]),
        )
        .await
    }

    /// The subscription as JSON with its latest invoice and that invoice's
    /// confirmation secret (what a client confirms a payment with).
    pub async fn subscription_invoice(&self, id: &str) -> Result<Value, StripeError> {
        self.get(
            &format!("/v1/subscriptions/{id}"),
            Params::new().expand(&["latest_invoice.confirmation_secret"]),
        )
        .await
    }

    /// The customer's subscriptions, newest first (status `all`, at most 3).
    pub async fn list_subscriptions(
        &self,
        customer: &str,
    ) -> Result<Vec<Subscription>, StripeError> {
        let l: List<Subscription> = self
            .get(
                "/v1/subscriptions",
                Params::new()
                    .add("customer", customer)
                    .add("status", "all")
                    .add("limit", "3")
                    .expand(&["data.latest_invoice", "data.schedule"]),
            )
            .await?;
        let mut v = l.data;
        v.sort_by_key(|s| std::cmp::Reverse(s.created));
        Ok(v)
    }

    pub async fn retrieve_customer(&self, id: &str) -> Result<Customer, StripeError> {
        self.get(
            &format!("/v1/customers/{id}"),
            Params::new().expand(&["invoice_settings.default_payment_method", "tax_ids"]),
        )
        .await
    }

    pub async fn retrieve_invoice(&self, id: &str) -> Result<Invoice, StripeError> {
        self.get(
            &format!("/v1/invoices/{id}"),
            Params::new().expand(&["payments.data.payment.payment_intent"]),
        )
        .await
    }

    /// A subscription's invoices in one status (`draft`, `open`).
    pub async fn list_invoices(
        &self,
        subscription: &str,
        status: &str,
    ) -> Result<Vec<Invoice>, StripeError> {
        let l: List<Invoice> = self
            .get(
                "/v1/invoices",
                Params::new()
                    .add("subscription", subscription)
                    .add("status", status)
                    .add("limit", "100"),
            )
            .await?;
        Ok(l.data)
    }

    pub async fn void_invoice(&self, id: &str, key: IdemKey) -> Result<Invoice, StripeError> {
        self.post(&format!("/v1/invoices/{id}/void"), Params::new(), key)
            .await
    }

    pub async fn pay_invoice(
        &self,
        id: &str,
        payment_method: Option<&str>,
        key: IdemKey,
    ) -> Result<Invoice, StripeError> {
        let mut p = Params::new();
        if let Some(pm) = payment_method {
            p = p.add("payment_method", pm);
        }
        self.post(&format!("/v1/invoices/{id}/pay"), p, key).await
    }

    pub async fn create_preview(
        &self,
        params: Params,
        key: IdemKey,
    ) -> Result<Invoice, StripeError> {
        self.post("/v1/invoices/create_preview", params, key).await
    }

    pub async fn create_customer(
        &self,
        params: Params,
        key: IdemKey,
    ) -> Result<Customer, StripeError> {
        self.post("/v1/customers", params, key).await
    }

    pub async fn update_customer(
        &self,
        id: &str,
        params: Params,
        key: IdemKey,
    ) -> Result<Customer, StripeError> {
        self.post(&format!("/v1/customers/{id}"), params, key).await
    }

    pub async fn create_tax_id(
        &self,
        customer: &str,
        params: Params,
        key: IdemKey,
    ) -> Result<TaxId, StripeError> {
        self.post(&format!("/v1/customers/{customer}/tax_ids"), params, key)
            .await
    }

    pub async fn delete_tax_id(&self, customer: &str, id: &str) -> Result<Value, StripeError> {
        self.send(
            Method::Delete,
            &format!("/v1/customers/{customer}/tax_ids/{id}"),
            Params::new(),
            None,
        )
        .await
    }

    pub async fn create_setup_intent(
        &self,
        params: Params,
        key: IdemKey,
    ) -> Result<Value, StripeError> {
        self.post("/v1/setup_intents", params, key).await
    }

    pub async fn list_payment_methods(
        &self,
        customer: &str,
    ) -> Result<Vec<PaymentMethod>, StripeError> {
        let l: List<PaymentMethod> = self
            .get(
                &format!("/v1/customers/{customer}/payment_methods"),
                Params::new().add("type", "card"),
            )
            .await?;
        Ok(l.data)
    }

    pub async fn detach_payment_method(
        &self,
        id: &str,
        key: IdemKey,
    ) -> Result<PaymentMethod, StripeError> {
        self.post(
            &format!("/v1/payment_methods/{id}/detach"),
            Params::new(),
            key,
        )
        .await
    }

    pub async fn create_subscription(
        &self,
        params: Params,
        key: IdemKey,
    ) -> Result<Subscription, StripeError> {
        self.post("/v1/subscriptions", params, key).await
    }

    pub async fn update_subscription(
        &self,
        id: &str,
        params: Params,
        key: IdemKey,
    ) -> Result<Subscription, StripeError> {
        self.post(&format!("/v1/subscriptions/{id}"), params, key)
            .await
    }

    /// Cancels now: no final invoice, no proration.
    pub async fn cancel_subscription(&self, id: &str) -> Result<Subscription, StripeError> {
        self.send(
            Method::Delete,
            &format!("/v1/subscriptions/{id}"),
            Params::new()
                .add("invoice_now", "false")
                .add("prorate", "false"),
            None,
        )
        .await
    }

    pub async fn create_subscription_item(
        &self,
        params: Params,
        key: IdemKey,
    ) -> Result<SubscriptionItem, StripeError> {
        self.post("/v1/subscription_items", params, key).await
    }

    pub async fn update_subscription_item(
        &self,
        id: &str,
        params: Params,
        key: IdemKey,
    ) -> Result<SubscriptionItem, StripeError> {
        self.post(&format!("/v1/subscription_items/{id}"), params, key)
            .await
    }

    pub async fn delete_subscription_item(
        &self,
        id: &str,
        params: Params,
    ) -> Result<Value, StripeError> {
        self.send(
            Method::Delete,
            &format!("/v1/subscription_items/{id}"),
            params,
            None,
        )
        .await
    }

    pub async fn create_schedule(
        &self,
        params: Params,
        key: IdemKey,
    ) -> Result<Schedule, StripeError> {
        self.post("/v1/subscription_schedules", params, key).await
    }

    pub async fn update_schedule(
        &self,
        id: &str,
        params: Params,
        key: IdemKey,
    ) -> Result<Schedule, StripeError> {
        self.post(&format!("/v1/subscription_schedules/{id}"), params, key)
            .await
    }

    pub async fn release_schedule(&self, id: &str, key: IdemKey) -> Result<Schedule, StripeError> {
        self.post(
            &format!("/v1/subscription_schedules/{id}/release"),
            Params::new(),
            key,
        )
        .await
    }

    pub async fn create_credit_note(
        &self,
        params: Params,
        key: IdemKey,
    ) -> Result<CreditNote, StripeError> {
        self.post("/v1/credit_notes", params, key).await
    }

    /// Collection paused (`void`) or resumed (`None`), for disputes.
    pub async fn pause_collection(
        &self,
        subscription: &str,
        pause: bool,
        key: IdemKey,
    ) -> Result<Subscription, StripeError> {
        let p = if pause {
            Params::new().add("pause_collection[behavior]", "void")
        } else {
            Params::new().add("pause_collection", "")
        };
        self.update_subscription(subscription, p, key).await
    }
}

// ── The fake Stripe (tests) ─────────────────────────────────────────────────

/// An in-memory Stripe: objects by id (stored expanded), every request
/// recorded, answers scripted per path. A fake built with [`Fake::panicking`]
/// fails the test on any call.
#[derive(Default)]
pub struct Fake {
    objects: Mutex<BTreeMap<String, Value>>,
    calls: Mutex<Vec<Request>>,
    scripted: Mutex<Vec<(String, Result<Response, String>)>>,
    panic_on_call: bool,
}

impl Fake {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn panicking() -> Self {
        Fake {
            panic_on_call: true,
            ..Self::default()
        }
    }

    /// Stores (or replaces) an object by its `id`.
    pub fn put(&self, object: Value) {
        if let Some(id) = object.get("id").and_then(Value::as_str) {
            self.lock_objects().insert(id.to_string(), object);
        }
    }

    pub fn object(&self, id: &str) -> Option<Value> {
        self.lock_objects().get(id).cloned()
    }

    /// The next request whose path contains `path_part` gets `answer`.
    pub fn script(&self, path_part: &str, answer: Result<Response, String>) {
        self.scripted
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push((path_part.into(), answer));
    }

    pub fn calls(&self) -> Vec<Request> {
        self.calls.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn writes(&self) -> Vec<Request> {
        self.calls()
            .into_iter()
            .filter(|c| c.method != Method::Get)
            .collect()
    }

    fn lock_objects(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Value>> {
        self.objects.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn not_found() -> Response {
        Response {
            status: 404,
            body: serde_json::json!({"error": {"code": "resource_missing", "type": "invalid_request_error"}}),
            should_retry: None,
        }
    }

    fn ok(body: Value) -> Response {
        Response {
            status: 200,
            body,
            should_retry: None,
        }
    }

    fn answer(&self, req: &Request) -> Response {
        let segs: Vec<&str> = req.path.trim_start_matches("/v1/").split('/').collect();
        let param = |k: &str| {
            req.params
                .0
                .iter()
                .find(|(pk, _)| pk == k)
                .map(|(_, v)| v.clone())
        };
        match (req.method, segs.as_slice()) {
            (Method::Get, ["subscriptions"]) => {
                let customer = param("customer");
                let data: Vec<Value> = self
                    .lock_objects()
                    .values()
                    .filter(|o| o.get("object").and_then(Value::as_str) == Some("subscription"))
                    .filter(|o| {
                        customer
                            .as_deref()
                            .is_none_or(|c| o.get("customer").and_then(Value::as_str) == Some(c))
                    })
                    .cloned()
                    .collect();
                Self::ok(serde_json::json!({"object": "list", "data": data, "has_more": false}))
            }
            (Method::Get, ["invoices"]) => {
                let sub = param("subscription");
                let status = param("status");
                let data: Vec<Value> = self
                    .lock_objects()
                    .values()
                    .filter(|o| o.get("object").and_then(Value::as_str) == Some("invoice"))
                    .filter(|o| {
                        sub.as_deref().is_none_or(|s| {
                            o.pointer("/parent/subscription_details/subscription")
                                .and_then(Value::as_str)
                                == Some(s)
                        })
                    })
                    .filter(|o| {
                        status
                            .as_deref()
                            .is_none_or(|s| o.get("status").and_then(Value::as_str) == Some(s))
                    })
                    .cloned()
                    .collect();
                Self::ok(serde_json::json!({"object": "list", "data": data, "has_more": false}))
            }
            (Method::Get, [_, id]) | (Method::Get, [_, id, ..]) => match self.object(id) {
                Some(o) => Self::ok(o),
                None => Self::not_found(),
            },
            (Method::Post, ["invoices", id, "void"]) => self.set_field(id, "status", "void"),
            (Method::Post, ["invoices", id, "pay"]) => self.set_field(id, "status", "paid"),
            (Method::Delete, ["subscriptions", id]) => self.set_field(id, "status", "canceled"),
            (Method::Post, ["subscriptions", id]) => {
                let pause = param("pause_collection[behavior]");
                let mut objects = self.lock_objects();
                match objects.get_mut(*id) {
                    Some(o) => {
                        if let Some(b) = pause {
                            o["pause_collection"] = serde_json::json!({"behavior": b});
                        } else if param("pause_collection").is_some() {
                            o["pause_collection"] = Value::Null;
                        }
                        Self::ok(o.clone())
                    }
                    None => Self::not_found(),
                }
            }
            (Method::Post, ["credit_notes"]) => {
                // Stripe refuses a credit note with neither an amount nor lines.
                let amount = param("amount").and_then(|a| a.parse::<i64>().ok());
                let has_lines = req.params.0.iter().any(|(k, _)| k.starts_with("lines["));
                if amount.is_none() && !has_lines {
                    return Response {
                        status: 400,
                        body: serde_json::json!({"error": {"type": "invalid_request_error", "code": "parameter_missing", "param": "amount"}}),
                        should_retry: None,
                    };
                }
                let amount = amount.unwrap_or(0);
                let id = format!("cn_TEST_{:04}", self.calls().len());
                let invoice = param("invoice").unwrap_or_default();
                if let Some(inv) = self.lock_objects().get_mut(&invoice) {
                    let before = inv["post_payment_credit_notes_amount"]
                        .as_i64()
                        .unwrap_or(0);
                    inv["post_payment_credit_notes_amount"] = serde_json::json!(before + amount);
                }
                let note = serde_json::json!({"id": id, "object": "credit_note", "invoice": invoice, "amount": amount});
                self.put(note.clone());
                Self::ok(note)
            }
            _ => Self::ok(serde_json::json!({"id": "obj_TEST_FAKE", "object": "unknown"})),
        }
    }

    fn set_field(&self, id: &str, field: &str, value: &str) -> Response {
        let mut objects = self.lock_objects();
        match objects.get_mut(id) {
            Some(o) => {
                o[field] = Value::String(value.into());
                Self::ok(o.clone())
            }
            None => Self::not_found(),
        }
    }
}

#[async_trait::async_trait]
impl Transport for Fake {
    async fn send(&self, _key: &SecretKey, req: &Request) -> Result<Response, String> {
        assert!(
            !self.panic_on_call,
            "a Stripe call was made where none may be: {:?} {}",
            req.method, req.path
        );
        self.calls
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(req.clone());
        let scripted = {
            let mut s = self.scripted.lock().unwrap_or_else(|e| e.into_inner());
            s.iter()
                .position(|(p, _)| req.path.contains(p.as_str()))
                .map(|i| s.remove(i).1)
        };
        match scripted {
            Some(a) => a,
            None => Ok(self.answer(req)),
        }
    }
}

/// A test key built at run time (never a literal that reads as a real key).
pub fn test_key() -> SecretKey {
    SecretKey::new(format!("{}{}", "sk_test_", "FAKE_FOR_TESTS_ONLY"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn nullable_fields_sent_as_null_read_as_defaults() {
        // Stripe sends nullable fields as null (stripe-mock showed it:
        // `parent.subscription_details.metadata`, amounts, metadata).
        let inv: Invoice = serde_json::from_value(serde_json::json!({
            "id": "in_TEST_0001",
            "amount_due": null,
            "currency": null,
            "status_transitions": null,
            "parent": {"subscription_details": {"metadata": null, "subscription": "sub_TEST_ACME"}},
        }))
        .expect("decodes");
        assert_eq!(inv.amount_due, 0);
        assert!(inv
            .parent
            .and_then(|p| p.subscription_details)
            .is_some_and(|d| d.metadata.is_empty()));
        let c: Customer = serde_json::from_value(serde_json::json!({
            "id": "cus_TEST_ACME", "metadata": null, "invoice_settings": null, "deleted": null,
        }))
        .expect("decodes");
        assert!(c.metadata.is_empty() && !c.deleted);
    }

    struct NoSleep(AtomicUsize);
    #[async_trait::async_trait]
    impl Sleep for NoSleep {
        async fn sleep(&self, _d: Duration) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn client(fake: Arc<Fake>) -> (Client, Arc<NoSleep>) {
        let s = Arc::new(NoSleep(AtomicUsize::new(0)));
        (Client::new(fake, test_key()).with_sleep(s.clone()), s)
    }

    fn status(code: u16) -> Result<Response, String> {
        Ok(Response {
            status: code,
            body: serde_json::json!({"error": {"type": "api_error"}}),
            should_retry: None,
        })
    }

    #[test]
    fn nested_params_are_form_encoded_stripes_way() {
        let p = Params::from_json(&serde_json::json!({
            "items": [{"price": "price_TEST_TEAM_MONTH", "quantity": 2}],
            "metadata": {"team_id": "TEAM#t1"},
            "payment_settings": {"save_default_payment_method": "on_subscription"}
        }))
        .expand(&["latest_invoice.confirmation_secret"]);
        let enc = p.encode();
        assert!(
            enc.contains("items%5B0%5D%5Bprice%5D=price_TEST_TEAM_MONTH"),
            "{enc}"
        );
        assert!(enc.contains("items%5B0%5D%5Bquantity%5D=2"));
        assert!(enc.contains("metadata%5Bteam_id%5D=TEAM%23t1"));
        assert!(enc.contains("expand%5B%5D=latest_invoice.confirmation_secret"));
    }

    #[test]
    fn idempotency_keys_hash_the_params_with_the_client_key() {
        let a = Params::new().add("interval", "month").add("a", "1");
        let b = Params::new().add("a", "1").add("interval", "month");
        let c = Params::new().add("interval", "year");
        let k = |p: &Params| IdemKey::client("subscribe", "TEAM#t1", "uuid-1", p);
        assert_eq!(
            k(&a),
            k(&b),
            "the same params in any order make the same key"
        );
        assert_ne!(k(&a), k(&c), "other params make another key");
        assert!(k(&a).0.starts_with("subscribe:TEAM#t1:"));
        assert_eq!(
            IdemKey::job("void", "TEAM#t1", "in_TEST_0001", "2026-12-11").0,
            "void:TEAM#t1:in_TEST_0001:2026-12-11"
        );
    }

    #[test]
    fn the_key_is_never_printed() {
        let c = Client::new(Arc::new(Fake::new()), test_key());
        let shown = format!("{c:?} {} {:?}", test_key(), test_key());
        assert!(
            !shown.contains("FAKE_FOR_TESTS_ONLY"),
            "Debug printed the key"
        );
        assert!(shown.contains("sk_***"));
        assert_eq!(test_key().mode(), Some(StripeMode::Test));
        assert_eq!(SecretKey::new("sk_live_x").mode(), Some(StripeMode::Live));
        assert_eq!(SecretKey::new("nonsense").mode(), None);
    }

    #[tokio::test]
    async fn every_post_carries_an_idempotency_key() {
        let fake = Arc::new(Fake::new());
        let (c, _) = client(fake.clone());
        let row = BillingRow::free("TEAM#t1");
        let t = c.team(&row).unwrap();
        let _ = t.void_invoice("in_TEST_0001", IdemKey::fixed("k1")).await;
        let calls = fake.writes();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].idempotency_key.as_deref(), Some("k1"));
    }

    #[tokio::test]
    async fn a_busy_key_waits_and_retries_once() {
        let fake = Arc::new(Fake::new());
        let busy = || {
            Ok(Response {
                status: 409,
                body: serde_json::json!({"error": {"code": "idempotency_key_in_use"}}),
                should_retry: None,
            })
        };
        fake.script("/v1/invoices", busy());
        fake.script("/v1/invoices", busy());
        let (c, sleeps) = client(fake.clone());
        let row = BillingRow::free("TEAM#t1");
        let r = c
            .team(&row)
            .unwrap()
            .void_invoice("in_TEST_0001", IdemKey::fixed("k"))
            .await;
        assert!(
            matches!(r, Err(StripeError::Api { status: 409, .. })),
            "{r:?}"
        );
        assert_eq!(fake.calls().len(), 2, "one retry only");
        assert_eq!(sleeps.0.load(Ordering::SeqCst), 1);
        assert!(fake
            .calls()
            .iter()
            .all(|c| c.idempotency_key.as_deref() == Some("k")));
    }

    #[tokio::test]
    async fn server_errors_retry_twice_then_report_unavailable() {
        let fake = Arc::new(Fake::new());
        for _ in 0..3 {
            fake.script("/v1/customers", status(500));
        }
        let (c, sleeps) = client(fake.clone());
        let row = BillingRow::free("TEAM#t1");
        let r = c
            .team(&row)
            .unwrap()
            .retrieve_customer("cus_TEST_ACME")
            .await;
        assert_eq!(r.unwrap_err(), StripeError::Unavailable);
        assert_eq!(fake.calls().len(), 3);
        assert_eq!(sleeps.0.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn timeouts_retry_and_a_later_success_returns() {
        let fake = Arc::new(Fake::new());
        fake.put(serde_json::json!({"id": "cus_TEST_ACME", "object": "customer"}));
        fake.script("/v1/customers", Err("timeout".into()));
        let (c, _) = client(fake.clone());
        let row = BillingRow::free("TEAM#t1");
        let r = c
            .team(&row)
            .unwrap()
            .retrieve_customer("cus_TEST_ACME")
            .await;
        assert_eq!(r.unwrap().id, "cus_TEST_ACME");
        assert_eq!(fake.calls().len(), 2);
    }

    #[tokio::test]
    async fn should_retry_false_is_respected() {
        let fake = Arc::new(Fake::new());
        fake.script(
            "/v1/customers",
            Ok(Response {
                status: 503,
                body: Value::Null,
                should_retry: Some(false),
            }),
        );
        let (c, _) = client(fake.clone());
        let row = BillingRow::free("TEAM#t1");
        let r = c
            .team(&row)
            .unwrap()
            .retrieve_customer("cus_TEST_ACME")
            .await;
        assert_eq!(r.unwrap_err(), StripeError::Unavailable);
        assert_eq!(fake.calls().len(), 1);
    }

    #[tokio::test]
    async fn an_internal_team_is_refused_before_any_network() {
        let fake = Arc::new(Fake::panicking());
        let (c, _) = client(fake);
        let row = BillingRow::internal_at_launch("TEAM#t1", "2026-12-11T00:00:00Z");
        assert_eq!(c.team(&row).err(), Some(StripeError::InternalTeam));
    }

    #[tokio::test]
    async fn a_row_from_the_other_mode_is_refused() {
        let (c, _) = client(Arc::new(Fake::panicking()));
        let mut row = BillingRow::free("TEAM#t1");
        row.stripe_mode = Some(StripeMode::Live);
        assert_eq!(c.team(&row).err(), Some(StripeError::ModeMismatch));
        row.stripe_mode = Some(StripeMode::Test);
        assert!(c.team(&row).is_ok());
    }

    #[test]
    fn invoices_read_their_subscription_from_the_parent() {
        let inv: Invoice = serde_json::from_value(serde_json::json!({
            "id": "in_TEST_0001",
            "parent": {"subscription_details": {"subscription": "sub_TEST_ACME", "metadata": {"team_id": "TEAM#t1"}}}
        }))
        .unwrap();
        assert_eq!(inv.subscription_id(), Some("sub_TEST_ACME"));
        assert_eq!(inv.team_from_metadata(), Some("TEAM#t1"));
    }
}
