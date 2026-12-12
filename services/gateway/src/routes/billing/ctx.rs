//! What every billing route uses: the billing context (table, Stripe client,
//! prices, effects, clock, and the team directory behind a trait so tests
//! run the routes without AWS), the caller, the `Idempotency-Key` and
//! `If-Match` rules (spec 15, 12.19), the checkout lease (12.1), the Price
//! cache (10.1) and the Stripe health count (12.21).

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use axum::Json;
use chrono::{DateTime, Utc};
use common::billing::derive::PriceIds;
use common::billing::effects::BillingEffects;
use common::billing::reconcile::{Clock, Reconciler};
use common::billing::store::{self, Cond, StoreError, Table};
use common::billing::stripe::{Client, Price, StripeError};
use common::billing::types::{BillingRow, Interval, StripeMode};
use common::billing::usage::UsageReader;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::error::ApiError;
use crate::models::Claims;
use crate::AppState;

/// One member of a team, as billing shows them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Member {
    pub id: String,
    pub name: String,
    pub email: String,
    /// Holds `billing.manage`.
    pub manages: bool,
}

/// The team's people and records outside the billing table.
#[async_trait::async_trait]
pub trait Directory: Send + Sync {
    /// Active members (not invites).
    async fn members(&self, team: &str) -> Result<Vec<Member>, String>;
    /// Repositories switched on.
    async fn active_repos(&self, team: &str) -> u64;
    /// A support ticket from this person; its id.
    async fn open_ticket(
        &self,
        claims: &Claims,
        subject: &str,
        body: &str,
    ) -> Result<String, String>;
    /// Downloads a file (an invoice PDF).
    async fn fetch(&self, url: &str) -> Result<Vec<u8>, String>;
    /// Writes a private object under the billing prefix.
    async fn put_private(
        &self,
        key: &str,
        bytes: Vec<u8>,
        content_type: &str,
    ) -> Result<(), String>;
    /// A signed GET for a private object, valid `secs`.
    async fn signed_url(&self, key: &str, secs: u64) -> Result<String, String>;
}

/// Relay installs a cancel keeps paying for (task 3 implements it with
/// `common::billing::relay::mark_kept`; until then the choice is stored).
#[async_trait::async_trait]
pub trait RelayKeep: Send + Sync {
    async fn mark_kept(&self, team: &str, installs: &[String]) -> Result<(), String>;
}

/// Stores the kept installs on `TEAM#<id>` / `RELAYKEEP` for task 3.
pub struct StoredRelayKeep(pub Arc<dyn Table>);

pub const RELAY_KEEP_SK: &str = "RELAYKEEP";

#[async_trait::async_trait]
impl RelayKeep for StoredRelayKeep {
    async fn mark_kept(&self, team: &str, installs: &[String]) -> Result<(), String> {
        let item = json!({"pk": team, "sk": RELAY_KEEP_SK, "installs": installs});
        let Value::Object(item) = item else {
            return Ok(());
        };
        self.0.put(item, Cond::Any).await.map_err(|e| e.to_string())
    }
}

/// Everything a billing route runs with.
pub struct Ctx {
    pub table: Arc<dyn Table>,
    pub usage: Arc<dyn UsageReader>,
    pub stripe: Client,
    pub prices: PriceIds,
    pub publishable_key: String,
    pub mode: StripeMode,
    pub effects: Arc<dyn BillingEffects>,
    pub clock: Arc<dyn Clock>,
    pub dir: Arc<dyn Directory>,
    pub relay: Arc<dyn RelayKeep>,
}

impl Ctx {
    pub fn reconciler(&self) -> Reconciler {
        Reconciler {
            table: self.table.clone(),
            stripe: self.stripe.clone(),
            prices: self.prices.clone(),
            effects: self.effects.clone(),
            clock: self.clock.clone(),
        }
    }

    pub fn now(&self) -> DateTime<Utc> {
        self.clock.now()
    }

    pub fn now_s(&self) -> String {
        fmt(self.now())
    }

    pub fn team_price(&self, i: Interval) -> &str {
        match i {
            Interval::Month => &self.prices.team_month,
            Interval::Year => &self.prices.team_year,
        }
    }

    pub fn relay_price(&self, i: Interval) -> &str {
        match i {
            Interval::Month => &self.prices.relay_month,
            Interval::Year => &self.prices.relay_year,
        }
    }

    /// The team's row, or the Free row it would have.
    pub async fn row(&self, team: &str) -> Result<BillingRow, ApiError> {
        Ok(store::get_row(self.table.as_ref(), team)
            .await?
            .unwrap_or_else(|| BillingRow::free(team)))
    }

    pub async fn flags(&self) -> common::billing::BillingFlags {
        store::get_flags(self.table.as_ref())
            .await
            .unwrap_or_default()
    }

    /// A Price, cached 10 minutes (10.1).
    pub async fn price(&self, id: &str) -> Result<Price, ApiError> {
        if id.is_empty() {
            return Err(ApiError::new(
                503,
                "price_missing",
                "This plan isn't set up yet. Try again later.",
            ));
        }
        static CACHE: Mutex<Option<HashMap<String, (Instant, Price)>>> = Mutex::new(None);
        if let Some((at, p)) = CACHE
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_or_insert_with(HashMap::new)
            .get(id)
        {
            if at.elapsed() < Duration::from_secs(600) {
                return Ok(p.clone());
            }
        }
        let p = self.stripe.retrieve_price(id).await?;
        note_stripe_ok();
        CACHE
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_or_insert_with(HashMap::new)
            .insert(id.to_string(), (Instant::now(), p.clone()));
        Ok(p)
    }
}

pub fn fmt(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

#[cfg(test)]
tokio::task_local! {
    /// A test's context: `None` plays a self-hosted install.
    pub static TEST_CTX: Option<Arc<Ctx>>;
}

/// The context for this request: 404 on a self-hosted install, or on a
/// hosted one whose Stripe config isn't loaded.
pub async fn ctx(state: &Arc<AppState>) -> Result<Arc<Ctx>, ApiError> {
    #[cfg(test)]
    if let Ok(c) = TEST_CTX.try_with(|c| c.clone()) {
        return c.ok_or_else(ApiError::not_found);
    }
    if common::billing::self_hosted() {
        return Err(ApiError::not_found());
    }
    common::billing::refresh_config().await;
    let rt = common::billing::runtime().ok_or_else(ApiError::not_found)?;
    let cfg = common::billing::config::current().ok_or_else(ApiError::not_found)?;
    let stripe = rt.stripe().ok_or_else(ApiError::not_found)?;
    Ok(Arc::new(Ctx {
        table: rt.table.clone(),
        usage: rt.usage.clone(),
        stripe,
        prices: cfg.prices.clone(),
        publishable_key: cfg.publishable_key.clone(),
        mode: cfg.mode,
        effects: rt.effects(),
        clock: Arc::new(common::billing::reconcile::SystemClock),
        dir: Arc::new(LiveDirectory {
            state: state.clone(),
        }),
        relay: Arc::new(StoredRelayKeep(rt.table.clone())),
    }))
}

// ── The caller ──────────────────────────────────────────────────────────────

/// Who is calling, as billing needs it.
#[derive(Debug, Clone)]
pub struct Caller {
    pub team: String,
    pub sub: String,
    pub name: String,
    pub email: String,
    /// Holds `billing.manage` (and isn't a read-only view, a key or an app).
    pub manages: bool,
    /// A support view, an API key or a connected app: reads only.
    pub read_only: bool,
}

impl Caller {
    pub fn from_claims(claims: &Claims) -> Caller {
        let read_only = claims.support_view.is_some() || claims.api_key.is_some();
        Caller {
            team: claims.team_id.clone(),
            sub: claims.sub.clone(),
            name: claims.display_name(),
            email: claims.email.clone(),
            manages: !read_only && claims.holder().holds(crate::permissions::BILLING_MANAGE),
            read_only,
        }
    }

    /// Mutations: a manager, in a session of their own.
    pub fn must_manage(&self) -> Result<(), ApiError> {
        if self.manages && !self.read_only {
            Ok(())
        } else {
            Err(ApiError::forbidden())
        }
    }
}

// ── Mutations: Idempotency-Key and If-Match ─────────────────────────────────

/// What a mutation answers.
#[derive(Debug, Clone, PartialEq)]
pub struct Reply {
    pub status: u16,
    pub body: Value,
}

pub fn ok(body: Value) -> Result<Reply, ApiError> {
    Ok(Reply { status: 200, body })
}

impl IntoResponse for Reply {
    fn into_response(self) -> Response {
        let status =
            axum::http::StatusCode::from_u16(self.status).unwrap_or(axum::http::StatusCode::OK);
        if status == axum::http::StatusCode::NO_CONTENT {
            return status.into_response();
        }
        (status, Json(self.body)).into_response()
    }
}

pub const IDEM_PREFIX: &str = "IDEM#";
const IDEM_TTL_SECS: i64 = 86_400;

pub fn idempotency_key(headers: &HeaderMap) -> Result<String, ApiError> {
    let k = headers
        .get("Idempotency-Key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .unwrap_or("");
    let ok =
        !k.is_empty() && k.len() <= 64 && k.chars().all(|c| c.is_ascii_alphanumeric() || c == '-');
    if !ok {
        return Err(ApiError::new(
            400,
            "idempotency_key_required",
            "This request needs an Idempotency-Key header (a UUID).",
        ));
    }
    Ok(k.to_string())
}

pub fn if_match(headers: &HeaderMap) -> Result<u64, ApiError> {
    headers
        .get("If-Match")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().trim_start_matches("W/").trim_matches('"'))
        .and_then(|s| s.parse::<u64>().ok())
        .ok_or_else(|| {
            ApiError::new(
                400,
                "if_match_required",
                "This request needs an If-Match header with the billing version.",
            )
        })
}

fn hash(route: &str, body: &Value) -> String {
    let mut h = Sha256::new();
    h.update(route.as_bytes());
    h.update(b"\n");
    h.update(body.to_string().as_bytes());
    hex::encode(h.finalize())
}

/// Runs a mutation once per `Idempotency-Key` (12.19): checks both headers,
/// the caller's right to manage, an internal team and the row's version;
/// a repeated key gets the first answer, the same key with another body 409.
/// `check_version: false` for the staff routes (they name another team).
pub async fn mutate<F>(
    ctx: &Ctx,
    team: &str,
    headers: &HeaderMap,
    route: &str,
    body: &Value,
    check_version: bool,
    work: F,
) -> Response
where
    F: Future<Output = Result<Reply, ApiError>>,
{
    match mutate_inner(ctx, team, headers, route, body, check_version, work).await {
        Ok(r) => r.into_response(),
        Err(e) => e.into_response(),
    }
}

async fn mutate_inner<F>(
    ctx: &Ctx,
    team: &str,
    headers: &HeaderMap,
    route: &str,
    body: &Value,
    check_version: bool,
    work: F,
) -> Result<Reply, ApiError>
where
    F: Future<Output = Result<Reply, ApiError>>,
{
    let key = idempotency_key(headers)?;
    let version = if check_version {
        Some(if_match(headers)?)
    } else {
        None
    };
    let sk = format!("{IDEM_PREFIX}{key}");
    let request_hash = hash(route, body);
    let now = ctx.now();
    let claim = json!({
        "pk": team, "sk": sk, "route": route, "request_hash": request_hash,
        "status": "running", "created_at": fmt(now),
        "ttl": now.timestamp() + IDEM_TTL_SECS,
    });
    let Value::Object(claim) = claim else {
        return Err(ApiError::store("idempotency row"));
    };
    match ctx.table.put(claim.clone(), Cond::Absent).await {
        Ok(()) => {}
        Err(StoreError::Conflict) => {
            let Some(prior) = ctx.table.get(team, &sk).await? else {
                return Err(ApiError::new(
                    409,
                    "request_in_progress",
                    "This request is still going through.",
                ));
            };
            if prior.get("request_hash").and_then(Value::as_str) != Some(request_hash.as_str()) {
                return Err(ApiError::new(
                    409,
                    "idempotency_key_reused",
                    "This Idempotency-Key was used for another request. Send a new one.",
                ));
            }
            if prior.get("status").and_then(Value::as_str) == Some("done") {
                return Ok(Reply {
                    status: prior
                        .get("response_status")
                        .and_then(Value::as_u64)
                        .unwrap_or(200) as u16,
                    body: prior.get("response").cloned().unwrap_or(Value::Null),
                });
            }
            return Err(ApiError::new(
                409,
                "request_in_progress",
                "This request is still going through.",
            ));
        }
        Err(e) => return Err(e.into()),
    }
    let outcome = async {
        if let Some(v) = version {
            let row = store::get_row(ctx.table.as_ref(), team).await?;
            if row.as_ref().is_some_and(|r| r.internal) {
                return Err(ApiError::internal_team());
            }
            if row.as_ref().map(|r| r.version).unwrap_or(0) != v {
                return Err(ApiError::stale());
            }
        }
        work.await
    }
    .await;
    let (status, response) = match &outcome {
        Ok(r) => (r.status, r.body.clone()),
        Err(e) => (e.status, e.body()),
    };
    if status >= 500 {
        // A failure on our side or Stripe's: the same key may try again.
        let _ = ctx.table.delete(team, &sk).await;
    } else {
        let mut done = claim;
        done.insert("status".into(), json!("done"));
        done.insert("response_status".into(), json!(status));
        done.insert("response".into(), response);
        let _ = ctx.table.put(done, Cond::Any).await;
    }
    outcome
}

// ── The checkout lease (12.1) ───────────────────────────────────────────────

pub const LEASE_MINUTES: i64 = 30;

fn lease_live(row: &BillingRow, now: DateTime<Utc>) -> bool {
    row.checkout_lock.is_some()
        && row
            .checkout_lock_until
            .as_deref()
            .and_then(common::billing::derive::parse_time)
            .is_some_and(|u| u > now)
}

/// Takes (or renews) the lease for `caller`. Another person's live lease:
/// 409 `checkout_in_progress` naming them. Returns the row as written.
pub async fn take_lease(ctx: &Ctx, team: &str, caller: &Caller) -> Result<BillingRow, ApiError> {
    for _ in 0..3 {
        let existing = store::get_row(ctx.table.as_ref(), team).await?;
        let mut row = existing.clone().unwrap_or_else(|| BillingRow::free(team));
        let now = ctx.now();
        if lease_live(&row, now) && row.checkout_lock.as_deref() != Some(caller.sub.as_str()) {
            let by = row
                .checkout_lock_by
                .clone()
                .unwrap_or_else(|| "Someone".into());
            return Err(ApiError::new(
                409,
                "checkout_in_progress",
                format!("{by} is upgrading right now."),
            )
            .with(json!({ "by": by })));
        }
        let old = existing.as_ref().map(|r| r.version).unwrap_or(0);
        row.checkout_lock = Some(caller.sub.clone());
        row.checkout_lock_by = Some(caller.name.clone());
        row.checkout_lock_until = Some(fmt(now + chrono::Duration::minutes(LEASE_MINUTES)));
        row.version = old + 1;
        row.updated_at = Some(fmt(now));
        row.updated_from = Some("api:lease".into());
        match store::put_row(ctx.table.as_ref(), &row, old).await {
            Ok(()) => return Ok(row),
            Err(StoreError::Conflict) => continue,
            Err(e) => return Err(e.into()),
        }
    }
    Err(ApiError::stale())
}

/// Lets the lease go when it is this caller's (after the attempt ends).
pub async fn release_lease(ctx: &Ctx, team: &str, caller: &Caller) {
    for _ in 0..3 {
        let Ok(Some(mut row)) = store::get_row(ctx.table.as_ref(), team).await else {
            return;
        };
        if row.checkout_lock.as_deref() != Some(caller.sub.as_str())
            || row.state == common::billing::State::CheckoutPending
        {
            return;
        }
        let old = row.version;
        row.checkout_lock = None;
        row.checkout_lock_by = None;
        row.checkout_lock_until = None;
        row.version = old + 1;
        match store::put_row(ctx.table.as_ref(), &row, old).await {
            Err(StoreError::Conflict) => continue,
            _ => return,
        }
    }
}

/// Writes fields the API may write (9.2) onto the stored row, conditional on
/// its version; retried on a race.
pub async fn update_row<F>(
    ctx: &Ctx,
    team: &str,
    from: &str,
    change: F,
) -> Result<BillingRow, ApiError>
where
    F: Fn(&mut BillingRow),
{
    for _ in 0..3 {
        let existing = store::get_row(ctx.table.as_ref(), team).await?;
        let mut row = existing.clone().unwrap_or_else(|| BillingRow::free(team));
        let old = existing.as_ref().map(|r| r.version).unwrap_or(0);
        change(&mut row);
        row.version = old + 1;
        row.updated_at = Some(ctx.now_s());
        row.updated_from = Some(format!("api:{from}"));
        match store::put_row(ctx.table.as_ref(), &row, old).await {
            Ok(()) => return Ok(row),
            Err(StoreError::Conflict) => continue,
            Err(e) => return Err(e.into()),
        }
    }
    Err(ApiError::stale())
}

// ── Stripe health (12.21) ───────────────────────────────────────────────────

static FAILURES: Mutex<Vec<Instant>> = Mutex::new(Vec::new());

pub fn note_stripe_result(e: &StripeError) {
    if matches!(e, StripeError::Unavailable) {
        let mut f = FAILURES.lock().unwrap_or_else(|e| e.into_inner());
        f.retain(|t| t.elapsed() < Duration::from_secs(300));
        f.push(Instant::now());
    }
}

pub fn note_stripe_ok() {}

/// Three failures in five minutes: degraded.
pub fn stripe_degraded() -> bool {
    let mut f = FAILURES.lock().unwrap_or_else(|e| e.into_inner());
    f.retain(|t| t.elapsed() < Duration::from_secs(300));
    f.len() >= 3
}

// ── The live directory ──────────────────────────────────────────────────────

pub struct LiveDirectory {
    pub state: Arc<AppState>,
}

fn attr(i: &HashMap<String, aws_sdk_dynamodb::types::AttributeValue>, k: &str) -> String {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

#[async_trait::async_trait]
impl Directory for LiveDirectory {
    async fn members(&self, team: &str) -> Result<Vec<Member>, String> {
        let items = crate::routes::users::team_items(&self.state, team)
            .await
            .map_err(|_| "members not read".to_string())?;
        let mut out = Vec::new();
        for i in items {
            if attr(&i, "status") == "invited" {
                continue;
            }
            let role = match attr(&i, "role") {
                r if r.is_empty() => "member".to_string(),
                r => r,
            };
            let holder = crate::routes::roles::holder_for_role(&self.state, team, &role).await;
            let email = attr(&i, "email");
            let name = [attr(&i, "name"), attr(&i, "github_login"), email.clone()]
                .into_iter()
                .find(|s| !s.is_empty())
                .unwrap_or_default();
            out.push(Member {
                id: attr(&i, "sk"),
                name,
                email,
                manages: holder.holds(crate::permissions::BILLING_MANAGE),
            });
        }
        Ok(out)
    }

    async fn active_repos(&self, team: &str) -> u64 {
        let r = self
            .state
            .dynamo
            .query()
            .table_name(&self.state.config.repos_table_name)
            .key_condition_expression("pk = :pk AND begins_with(sk, :prefix)")
            .expression_attribute_values(
                ":pk",
                aws_sdk_dynamodb::types::AttributeValue::S(team.into()),
            )
            .expression_attribute_values(
                ":prefix",
                aws_sdk_dynamodb::types::AttributeValue::S("REPO#".into()),
            )
            .send()
            .await;
        match r {
            Ok(out) => out
                .items()
                .iter()
                .filter(|i| {
                    i.get("enabled")
                        .and_then(|v| v.as_bool().ok())
                        .copied()
                        .unwrap_or(false)
                })
                .count() as u64,
            Err(_) => 0,
        }
    }

    async fn open_ticket(
        &self,
        claims: &Claims,
        subject: &str,
        body: &str,
    ) -> Result<String, String> {
        let req: crate::routes::support::NewTicket = serde_json::from_value(json!({
            "subject": subject, "body": body, "page": "/settings/billing",
        }))
        .map_err(|e| e.to_string())?;
        let out = crate::routes::support::create_handler(
            axum::extract::State(self.state.clone()),
            axum::Extension(claims.clone()),
            HeaderMap::new(),
            Json(req),
        )
        .await;
        let resp = out.into_response();
        if !resp.status().is_success() {
            return Err(format!("ticket refused: {}", resp.status()));
        }
        let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
            .await
            .map_err(|e| e.to_string())?;
        let v: Value = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
        v.pointer("/ticket/id")
            .or_else(|| v.get("id"))
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| "ticket id missing".to_string())
    }

    async fn fetch(&self, url: &str) -> Result<Vec<u8>, String> {
        let ok = url.starts_with("https://") && url.contains(".stripe.com/");
        if !ok {
            return Err("not a Stripe file".into());
        }
        let r = self
            .state
            .http
            .get(url)
            .timeout(Duration::from_secs(20))
            .send()
            .await
            .map_err(|e| e.to_string())?;
        if !r.status().is_success() {
            return Err(format!("file answered {}", r.status()));
        }
        r.bytes()
            .await
            .map(|b| b.to_vec())
            .map_err(|e| e.to_string())
    }

    async fn put_private(
        &self,
        key: &str,
        bytes: Vec<u8>,
        content_type: &str,
    ) -> Result<(), String> {
        self.state
            .s3
            .put_object()
            .bucket(&self.state.config.bucket_name)
            .key(key)
            .content_type(content_type)
            .server_side_encryption(aws_sdk_s3::types::ServerSideEncryption::AwsKms)
            .body(bytes.into())
            .send()
            .await
            .map(|_| ())
            .map_err(|e| aws_sdk_s3::error::DisplayErrorContext(&e).to_string())
    }

    async fn signed_url(&self, key: &str, secs: u64) -> Result<String, String> {
        let cfg = aws_sdk_s3::presigning::PresigningConfig::expires_in(Duration::from_secs(secs))
            .map_err(|e| e.to_string())?;
        let req = self
            .state
            .s3
            .get_object()
            .bucket(&self.state.config.bucket_name)
            .key(key)
            .presigned(cfg)
            .await
            .map_err(|e| e.to_string())?;
        Ok(req.uri().to_string())
    }
}
