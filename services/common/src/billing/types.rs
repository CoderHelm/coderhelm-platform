//! The billing rows as Rust types: the team's billing row (`TEAM#<id>` /
//! `BILLING`), the staff flags (`SYSTEM` / `BILLING_FLAGS`), the Stripe
//! event marker and the relay billing row. Every row lives in the
//! `<prefix>-billing-data` table with native attributes (not a JSON blob),
//! so the launch script and the `gsi1` index read the same fields.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// The billing state (spec 11.1). Stored lowercase in `state`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Free,
    CheckoutPending,
    Active,
    Canceling,
    PastDue,
    Restricted,
    Disputed,
    Internal,
}

impl State {
    pub const ALL: [State; 8] = [
        State::Free,
        State::CheckoutPending,
        State::Active,
        State::Canceling,
        State::PastDue,
        State::Restricted,
        State::Disputed,
        State::Internal,
    ];

    /// The plan this state gives (11.1).
    pub fn plan(self) -> Plan {
        match self {
            State::Active | State::Canceling | State::PastDue | State::Internal => Plan::Team,
            State::Free | State::CheckoutPending | State::Restricted | State::Disputed => {
                Plan::Free
            }
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            State::Free => "free",
            State::CheckoutPending => "checkout_pending",
            State::Active => "active",
            State::Canceling => "canceling",
            State::PastDue => "past_due",
            State::Restricted => "restricted",
            State::Disputed => "disputed",
            State::Internal => "internal",
        }
    }
}

/// What a team is entitled to. `SelfHosted` is never stored: it is what
/// every plan read answers on a self-hosted install.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Plan {
    Free,
    Team,
    SelfHosted,
}

/// The Team item's billing interval.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Interval {
    Month,
    Year,
}

impl Interval {
    pub fn from_stripe(s: &str) -> Option<Interval> {
        match s {
            "month" => Some(Interval::Month),
            "year" => Some(Interval::Year),
            _ => None,
        }
    }
}

/// The mode a customer was created in. A row whose mode differs from the
/// running config refuses every Stripe call (test ids never meet live keys).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum StripeMode {
    Test,
    Live,
}

impl StripeMode {
    pub fn as_str(self) -> &'static str {
        match self {
            StripeMode::Test => "test",
            StripeMode::Live => "live",
        }
    }
}

/// The last failed payment, as our own message key (never Stripe's text).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct LastPaymentError {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decline_code: Option<String>,
    pub message_key: String,
    pub at: String,
}

/// The default card, display copy only.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct DefaultPm {
    pub id: String,
    #[serde(default)]
    pub brand: String,
    #[serde(default)]
    pub last4: String,
    #[serde(default)]
    pub exp_month: u32,
    #[serde(default)]
    pub exp_year: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wallet: Option<String>,
}

/// A tax id as shown: type and a masked value.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct TaxIdDisplay {
    /// Stripe's id for the tax id, for `DELETE /api/billing/tax-ids/{id}`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(rename = "type")]
    pub kind: String,
    pub value_masked: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification: Option<String>,
}

/// A billing address, mirrored from the Stripe customer for display.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct Address {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub line1: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub line2: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub city: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub postal_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub country: Option<String>,
}

/// One side effect waiting in the outbox (10.5): `kind` says what, `key`
/// makes it once-only (an email's `NOTICE#` key, an install id, a dispute id).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingEffect {
    pub kind: String,
    pub key: String,
    #[serde(default)]
    pub added_at: String,
    /// Run order: the row version that queued it, then its place.
    #[serde(default)]
    pub seq: u64,
    /// The drain running it now (a claim; see `Table::claim_map_key`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claimed_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claimed_at: Option<String>,
}

impl PendingEffect {
    /// The effect's id in the outbox map: stable for the same kind and key,
    /// so a transition replayed twice queues it once.
    pub fn id(&self) -> String {
        use sha2::{Digest, Sha256};
        let h = Sha256::digest(format!("{}\n{}", self.kind, self.key).as_bytes());
        hex::encode(&h[..12])
    }
}

/// An exemption certificate stored by staff (10.7).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaxExemptCert {
    pub s3_key: String,
    pub kind: String,
    pub received_at: String,
    pub staff: String,
}

/// The team's billing row: `pk=TEAM#<id>`, `sk=BILLING` (spec 9.1).
///
/// Fields derived from Stripe are written only by the reconciler
/// (`billing::reconcile`), conditional on `version`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BillingRow {
    /// `TEAM#<id>`. Stored as `pk`.
    #[serde(rename = "pk")]
    pub team_id: String,
    pub plan: Plan,
    pub state: State,
    #[serde(default)]
    pub internal: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub internal_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub internal_set_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub internal_set_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stripe_customer_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stripe_subscription_id: Option<String>,
    /// The Stripe status of `stripe_subscription_id` as last read (task 3
    /// reads it for relay-only subscriptions, which give no Team state).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subscription_status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval: Option<Interval>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team_item_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay_item_id: Option<String>,
    #[serde(default)]
    pub relay_quantity: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_period_start: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_period_end: Option<String>,
    #[serde(default)]
    pub cancel_at_period_end: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel_comment: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scheduled_interval: Option<Interval>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub past_due_since: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restricted_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open_invoice_id: Option<String>,
    /// The open invoice's attempt count, for the once-only email keys.
    #[serde(default)]
    pub open_invoice_attempts: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_payment_error: Option<LastPaymentError>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_pm: Option<DefaultPm>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub billing_email: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub billing_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub billing_address: Option<Address>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tax_ids: Vec<TaxIdDisplay>,
    #[serde(default)]
    pub dispute_block: bool,
    /// The dispute that set `dispute_block` (collection paused under its key).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dispute_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkout_lock: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkout_lock_until: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkout_lock_by: Option<String>,
    /// The outbox (10.5), keyed by [`PendingEffect::id`].
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub pending_effects: BTreeMap<String, PendingEffect>,
    #[serde(default)]
    pub tax_hold: bool,
    #[serde(default)]
    pub tax_hold_override: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tax_exempt_cert: Option<TaxExemptCert>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vat_verification: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stripe_mode: Option<StripeMode>,
    #[serde(default)]
    pub version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_from: Option<String>,
}

impl BillingRow {
    /// A team with no billing row is on Free: this is that row.
    pub fn free(team_id: &str) -> BillingRow {
        BillingRow {
            team_id: team_id.to_string(),
            plan: Plan::Free,
            state: State::Free,
            internal: false,
            internal_reason: None,
            internal_set_at: None,
            internal_set_by: None,
            stripe_customer_id: None,
            stripe_subscription_id: None,
            subscription_status: None,
            interval: None,
            team_item_id: None,
            relay_item_id: None,
            relay_quantity: 0,
            current_period_start: None,
            current_period_end: None,
            cancel_at_period_end: false,
            cancel_reason: None,
            cancel_comment: None,
            scheduled_interval: None,
            past_due_since: None,
            restricted_at: None,
            open_invoice_id: None,
            open_invoice_attempts: 0,
            last_payment_error: None,
            default_pm: None,
            billing_email: None,
            billing_name: None,
            billing_address: None,
            tax_ids: Vec::new(),
            dispute_block: false,
            dispute_id: None,
            checkout_lock: None,
            checkout_lock_until: None,
            checkout_lock_by: None,
            pending_effects: BTreeMap::new(),
            tax_hold: false,
            tax_hold_override: false,
            tax_exempt_cert: None,
            vat_verification: None,
            stripe_mode: None,
            version: 0,
            updated_at: None,
            updated_from: None,
        }
    }

    /// The row the launch script writes for a team that existed at launch.
    pub fn internal_at_launch(team_id: &str, now: &str) -> BillingRow {
        BillingRow {
            plan: Plan::Team,
            state: State::Internal,
            internal: true,
            internal_reason: Some("launch".into()),
            internal_set_at: Some(now.into()),
            internal_set_by: Some("launch-script".into()),
            version: 1,
            ..BillingRow::free(team_id)
        }
    }

    /// The `gsi1pk` the row carries: the Stripe customer, when there is one.
    pub fn gsi1pk(&self) -> Option<String> {
        self.stripe_customer_id
            .as_deref()
            .filter(|c| !c.is_empty())
            .map(|c| format!("{CUSTOMER_INDEX_PREFIX}{c}"))
    }
}

/// `gsi1pk` of a billing row: `STRIPECUS#<customer>`.
pub const CUSTOMER_INDEX_PREFIX: &str = "STRIPECUS#";
/// `gsi1pk` of a relay billing row: `RELAYTEAM#<team>`.
pub const RELAY_TEAM_INDEX_PREFIX: &str = "RELAYTEAM#";
/// The billing row's sort key.
pub const BILLING_SK: &str = "BILLING";
/// The staff flags row.
pub const FLAGS_PK: &str = "SYSTEM";
pub const FLAGS_SK: &str = "BILLING_FLAGS";

/// Staff config, not secret: `pk=SYSTEM`, `sk=BILLING_FLAGS` (9.1). The
/// defaults are the spec's numbers; the row overrides them without a deploy.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct BillingFlags {
    /// Off until go-live: limits, banners and emails apply only when true.
    pub enforced: bool,
    pub launch_at: Option<String>,
    pub fair_use_runs: u64,
    pub fair_use_build_minutes: u64,
    pub free_runs: u64,
    pub free_reviews: u64,
    pub free_repos: u64,
    pub free_build_minutes: u64,
    pub past_due_days: i64,
    pub unpaid_days: i64,
    pub relay_free_days: i64,
    pub stripe_tax_enabled: bool,
    pub tax_hold_countries: Vec<String>,
    /// Test mode only: honour the test clock header (task 1c).
    pub allow_test_clock: bool,
}

impl Default for BillingFlags {
    fn default() -> Self {
        BillingFlags {
            enforced: false,
            launch_at: None,
            fair_use_runs: 1_000,
            fair_use_build_minutes: 5_000,
            free_runs: 25,
            free_reviews: 100,
            free_repos: 2,
            free_build_minutes: 1_000,
            past_due_days: 14,
            unpaid_days: 30,
            relay_free_days: 30,
            stripe_tax_enabled: true,
            tax_hold_countries: vec!["MX".into(), "KE".into(), "AE".into(), "SA".into()],
            allow_test_clock: false,
        }
    }
}

/// Where an event marker stands (10.4). `Queued`: the webhook verified it
/// and put it on the worker queue; the worker moves it to `Done` or `Failed`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventStatus {
    Processing,
    Queued,
    Done,
    Ignored,
    Failed,
}

/// The Stripe event marker: `pk=STRIPEEVT#<evt id>`, `sk=EVT`, TTL 35 days.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventMarker {
    #[serde(rename = "pk")]
    pub key: String,
    #[serde(rename = "type")]
    pub event_type: String,
    pub received_at: String,
    pub status: EventStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub ttl: i64,
}

pub const EVENT_PK_PREFIX: &str = "STRIPEEVT#";
pub const EVENT_SK: &str = "EVT";

/// An install's relay billing state (8.5). Task 3 owns the flows; the
/// reconciler moves the installs of a team when the team's state changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum RelayState {
    FreeMonth,
    Paid,
    Included,
    Grandfathered,
    PastDue,
    Grace,
    Stopped,
    Ended,
}

/// The relay billing row: `pk=HYBRID#<install>`, `sk=RELAYBILL` (9.1).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RelayBillRow {
    #[serde(rename = "pk")]
    pub install_key: String,
    pub state: RelayState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub free_until: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_part_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cloudfront_fingerprint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub billing_team: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub linked_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub linked_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopped_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address_until: Option<String>,
    #[serde(default)]
    pub version: u64,
}

pub const RELAYBILL_SK: &str = "RELAYBILL";
