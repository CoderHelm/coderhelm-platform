//! The billing API's request and response types (spec 15.1 and 15.2), with
//! OpenAPI schemas: the dashboard's contract. Task 1b serves them. Amounts
//! are integers in cents with `currency: "usd"`; examples are invented.

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use super::types::{Address, Interval, Plan, RelayState, State, StripeMode};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct PriceView {
    pub amount: i64,
    pub interval: Interval,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct Prices {
    pub team_month: PriceView,
    pub team_year: PriceView,
    pub relay_month: PriceView,
    pub relay_year: PriceView,
}

/// `GET /api/billing/config`
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct ConfigResponse {
    pub publishable_key: String,
    pub mode: StripeMode,
    pub prices: Prices,
    /// `BILLING_FLAGS.enforced`: billing is live for customers. While it is
    /// false the dashboard shows billing to platform admins only (19.1).
    #[serde(default)]
    pub enforced: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct NextCharge {
    pub amount: i64,
    pub at: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct Manager {
    pub name: String,
    /// Only for `billing.manage` holders.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub email: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct CardView {
    pub brand: String,
    pub last4: String,
    pub exp_month: u32,
    pub exp_year: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct TaxIdView {
    /// Stripe's id for the tax id: what `DELETE /api/billing/tax-ids/{id}`
    /// takes. Missing on rows written before it was kept.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(rename = "type")]
    pub kind: String,
    pub value_masked: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct MessageKey {
    pub message_key: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct OpenInvoice {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub number: Option<String>,
    pub amount_due: i64,
    pub attempt_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_attempt_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<MessageKey>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct RelayInstallView {
    pub install_id: String,
    pub address: String,
    pub state: RelayState,
    pub since: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct CheckoutPending {
    pub invoice_id: String,
}

/// `GET /api/billing/summary` (and what most mutations answer). The
/// `billing.manage`-only fields are absent for everyone else.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct Summary {
    pub plan: Plan,
    pub state: State,
    pub internal: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval: Option<Interval>,
    pub version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_period_end: Option<String>,
    pub cancel_at_period_end: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scheduled_interval: Option<Interval>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub past_due_since: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restricted_at: Option<String>,
    /// Day 44: when an unpaid restricted plan ends.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restricted_until: Option<String>,
    pub next_charge: Option<NextCharge>,
    pub managers: Vec<Manager>,
    pub checkout_lock_by: Option<String>,
    pub can_manage: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_pm: Option<CardView>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub billing_email: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub billing_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address: Option<Address>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tax_ids: Option<Vec<TaxIdView>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open_invoice: Option<OpenInvoice>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay_installs: Option<Vec<RelayInstallView>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkout_pending: Option<CheckoutPending>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct UsageCounts {
    pub runs: u64,
    pub reviews: u64,
    pub repos: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build_minutes: Option<u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct UsageLimits {
    pub runs: Option<u64>,
    pub reviews: Option<u64>,
    pub repos: Option<u64>,
    /// Only for `billing.manage` holders (not advertised).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build_minutes: Option<u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct RunsByKind {
    pub ticket: u64,
    pub plan: u64,
    pub alert: u64,
    pub security: u64,
    pub tests: u64,
    pub plugin: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct Waiting {
    pub runs: u64,
    pub reviews: u64,
}

/// `GET /api/billing/usage?month=YYYY-MM`
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct UsageResponse {
    pub month: String,
    pub resets_at: String,
    pub plan: Plan,
    pub limits: UsageLimits,
    pub used: UsageCounts,
    pub runs_by_kind: RunsByKind,
    pub waiting: Waiting,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct TaxIdInput {
    #[serde(rename = "type")]
    pub kind: String,
    pub value: String,
}

/// `POST /api/billing/preview` and `/interval/preview`
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct PreviewRequest {
    pub interval: Interval,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address: Option<Address>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tax_id: Option<TaxIdInput>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct Line {
    pub description: String,
    pub amount: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct Then {
    pub amount: i64,
    pub every: Interval,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct PreviewResponse {
    pub subtotal: i64,
    pub tax: i64,
    pub total: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tax_note: Option<String>,
    pub lines: Vec<Line>,
    pub today: i64,
    pub then: Then,
}

/// `POST /api/billing/subscribe`
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct SubscribeRequest {
    pub interval: Interval,
    pub expected_total: i64,
    pub billing_name: String,
    pub billing_email: String,
    pub address: Address,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tax_id: Option<TaxIdInput>,
    /// A saved card when resubscribing; otherwise the client confirms.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payment_method: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum SubscribeResponse {
    Active,
    RequiresConfirmation { client_secret: String, kind: String },
    RequiresAction { client_secret: String },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct ClientSecret {
    pub client_secret: String,
}

/// `POST /api/billing/card/default`
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct PaymentMethodRequest {
    pub payment_method: String,
}

/// `POST /api/billing/invoices/{id}/pay`
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct PayRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payment_method: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum PayStatus {
    Paid,
    RequiresAction,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct PayResponse {
    pub status: PayStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_secret: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_key: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct PayIntentResponse {
    pub client_secret: String,
    pub amount_due: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct InvoiceRow {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub number: Option<String>,
    pub created: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub period_start: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub period_end: Option<String>,
    pub status_chip: String,
    pub amount_due: i64,
    pub amount_paid: i64,
    pub total: i64,
    pub tax: i64,
    pub refunded: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pdf_url: Option<String>,
}

/// `GET /api/billing/invoices`
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct InvoiceList {
    pub invoices: Vec<InvoiceRow>,
    pub next_cursor: Option<String>,
}

/// `PUT /api/billing/details`
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct DetailsRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub billing_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub billing_email: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address: Option<Address>,
}

/// `POST /api/billing/cancel`
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct CancelRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keep_repos: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keep_relay_installs: Option<Vec<String>>,
}

/// `POST /api/billing/interval`
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct IntervalRequest {
    pub interval: Interval,
    /// Monthly to annual (charged now): the preview's `today`, checked
    /// against Stripe's before anything changes (409 `total_changed`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_total: Option<i64>,
}

/// `POST /api/billing/refund-request`
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct RefundRequest {
    pub invoice_id: String,
    pub message: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum StripeHealth {
    Ok,
    Degraded,
}

/// `GET /api/billing/status`
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct StatusResponse {
    pub stripe: StripeHealth,
}

/// An error body: `{code, message}` with the codes of 13.3.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct ErrorBody {
    pub code: String,
    pub message: String,
}

/// The error codes of 13.3 with their HTTP status.
pub const ERRORS: &[(&str, u16)] = &[
    ("plan_limit_runs", 402),
    ("checkout_in_progress", 409),
    ("total_changed", 409),
    ("vat_required", 422),
    ("vat_unverified", 422),
    ("country_held", 422),
    ("plan_limit_reviews", 402),
    ("plan_limit_build_minutes", 402),
    ("plan_limit_repos", 403),
    ("free_installation_taken", 409),
    ("no_model_key", 409),
    ("relay_unpaid", 402),
    ("billing_forbidden", 403),
    ("internal_team", 409),
    ("dispute_block", 409),
    ("stale", 409),
    ("stripe_unavailable", 503),
];

// ── Relay (hosted side, 15.2) ───────────────────────────────────────────────

/// `GET /hybrid/billing/status` (signed by CoderHelm).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct RelayStatus {
    pub state: RelayState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub free_until: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub billing_team_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address_until: Option<String>,
    pub manage_url: String,
}

/// `POST /hybrid/billing/link-start`
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct RelayLinkStart {
    pub url: String,
    pub code: String,
    pub expires_at: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct RelayInstallInfo {
    pub address: String,
    pub cloudfront: String,
    pub registered_at: String,
    pub version: String,
    pub github_orgs: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct RelayTeamChoice {
    pub id: String,
    pub name: String,
    pub plan: Plan,
    pub can_manage: bool,
    pub shares_github_org: bool,
}

/// `GET /api/relay/link/{token}`
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct RelayLinkView {
    pub install: RelayInstallInfo,
    pub teams: Vec<RelayTeamChoice>,
}

/// `POST /api/relay/link/{token}`
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct RelayLinkRequest {
    pub team_id: String,
    pub code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirm_address: Option<String>,
}

/// `POST /api/relay/subscribe`
/// `POST /api/relay/preview`: the relay subscribe body without the payment
/// (`expected_total`, the billing name and email may be sent and are not
/// read).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct RelayPreviewRequest {
    pub install_id: String,
    pub interval: Interval,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address: Option<Address>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tax_id: Option<TaxIdInput>,
}

/// `POST /api/relay/preview`: what adding the install costs today, tax
/// included, and after. `included`: the team's plan includes it (nothing to
/// pay, no Stripe call).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct RelayPreviewResponse {
    pub included: bool,
    #[serde(flatten)]
    pub preview: PreviewResponse,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct RelaySubscribeRequest {
    pub install_id: String,
    pub interval: Interval,
    pub expected_total: i64,
    pub billing_name: String,
    pub billing_email: String,
    pub address: Address,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tax_id: Option<TaxIdInput>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subscribe_answers_are_tagged_by_status() {
        let v = serde_json::to_value(SubscribeResponse::RequiresConfirmation {
            client_secret: "secret_example".into(),
            kind: "payment".into(),
        })
        .unwrap();
        assert_eq!(v["status"], "requires_confirmation");
        assert_eq!(
            serde_json::to_value(SubscribeResponse::Active).unwrap()["status"],
            "active"
        );
    }

    #[test]
    fn every_error_code_has_a_status() {
        assert_eq!(ERRORS.len(), 17);
        for (code, status) in ERRORS {
            assert!(matches!(status, 402 | 403 | 409 | 422 | 503), "{code}");
        }
    }
}
