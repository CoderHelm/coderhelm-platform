//! What every billing route uses: the context (table, Stripe client,
//! prices, effects, clock, and the team directory behind a trait), the
//! caller, the `Idempotency-Key` and `If-Match` rules (spec 15, 12.19), the
//! checkout lease (12.1), the Price cache (10.1) and the Stripe health count
//! (12.21). The gateway builds a [`Ctx`] per request; the clock suite builds
//! one per scenario.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::error::ApiError;
use crate::billing::derive::PriceIds;
use crate::billing::effects::BillingEffects;
use crate::billing::reconcile::{Clock, Reconciler};
use crate::billing::store::{self, Cond, StoreError, Table};
use crate::billing::stripe::{Client, Price, StripeError};
use crate::billing::types::{BillingRow, Interval, StripeMode};
use crate::billing::usage::UsageReader;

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
    /// The team's repositories, by the id the repos table keys them with.
    async fn repos(&self, team: &str) -> Vec<String>;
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
    /// The team's name as people know it (staff screens). Empty when unknown.
    async fn team_name(&self, _team: &str) -> String {
        String::new()
    }
    /// A self-hosted install's record (staff screens), when it has one.
    async fn install_info(&self, _install: &str) -> Option<InstallInfo> {
        None
    }
}

/// What staff see of an install's registration (the settings table's
/// `HYBRID#<install>` / `INSTALL`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InstallInfo {
    /// `<name>.<zone>` when it has a CoderHelm address, else empty.
    pub address: String,
    pub cloudfront: String,
    /// The release it last said it runs.
    pub version: String,
}

/// A directory with nobody in it (the clock suite).
pub struct NoDirectory;

#[async_trait::async_trait]
impl Directory for NoDirectory {
    async fn members(&self, _team: &str) -> Result<Vec<Member>, String> {
        Ok(Vec::new())
    }
    async fn active_repos(&self, _team: &str) -> u64 {
        0
    }
    async fn repos(&self, _team: &str) -> Vec<String> {
        Vec::new()
    }
    async fn fetch(&self, _url: &str) -> Result<Vec<u8>, String> {
        Err("no files here".into())
    }
    async fn put_private(&self, _k: &str, _b: Vec<u8>, _c: &str) -> Result<(), String> {
        Err("no files here".into())
    }
    async fn signed_url(&self, _k: &str, _s: u64) -> Result<String, String> {
        Err("no files here".into())
    }
}

/// Relay installs a cancel keeps paying for: stored on the team, and marked
/// on each install's relay row (`billing::relay::mark_kept`).
#[async_trait::async_trait]
pub trait RelayKeep: Send + Sync {
    async fn mark_kept(&self, team: &str, installs: &[String]) -> Result<(), String>;
}

/// Stores the kept installs on `TEAM#<id>` / `RELAYKEEP` and marks them.
pub struct StoredRelayKeep(pub Arc<dyn Table>);

pub const RELAY_KEEP_SK: &str = "RELAYKEEP";

#[async_trait::async_trait]
impl RelayKeep for StoredRelayKeep {
    async fn mark_kept(&self, team: &str, installs: &[String]) -> Result<(), String> {
        let item = json!({"pk": team, "sk": RELAY_KEEP_SK, "installs": installs});
        let Value::Object(item) = item else {
            return Ok(());
        };
        self.0
            .put(item, Cond::Any)
            .await
            .map_err(|e| e.to_string())?;
        // The installs' own rows: kept ones stay paid when Team ends, the
        // rest lose the mark (task 3).
        crate::billing::relay::mark_kept(self.0.as_ref(), team, installs, chrono::Utc::now())
            .await
            .map_err(|e| e.to_string())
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

    pub async fn flags(&self) -> crate::billing::BillingFlags {
        store::get_flags(self.table.as_ref())
            .await
            .unwrap_or_default()
    }

    /// The test clock a request names (`X-CoderHelm-Test-Clock`): only with
    /// a test key and `allow_test_clock` on, never live.
    pub async fn test_clock(&self, header: Option<&str>) -> Option<String> {
        header?;
        crate::billing::config::test_clock(header, self.mode, &self.flags().await)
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

pub const IDEM_PREFIX: &str = "IDEM#";
const IDEM_TTL_SECS: i64 = 86_400;

/// The `Idempotency-Key` header's value, checked.
pub fn idempotency_key(header: Option<&str>) -> Result<String, ApiError> {
    let k = header.map(str::trim).unwrap_or("");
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

/// The `If-Match` header's version.
pub fn if_match(header: Option<&str>) -> Result<u64, ApiError> {
    header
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

/// The two headers of a mutation.
#[derive(Debug, Clone, Copy, Default)]
pub struct MutationHeaders<'a> {
    pub idempotency_key: Option<&'a str>,
    /// `None` for the staff routes (they name another team).
    pub if_match: Option<Option<&'a str>>,
}

/// Runs a mutation once per `Idempotency-Key` (12.19): checks both headers,
/// an internal team and the row's version; a repeated key gets the first
/// answer, the same key with another body 409.
pub async fn run_once<F>(
    ctx: &Ctx,
    team: &str,
    headers: MutationHeaders<'_>,
    route: &str,
    body: &Value,
    work: F,
) -> Result<Reply, ApiError>
where
    F: Future<Output = Result<Reply, ApiError>>,
{
    let key = idempotency_key(headers.idempotency_key)?;
    let version = match headers.if_match {
        Some(h) => Some(if_match(h)?),
        None => None,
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
            .and_then(crate::billing::derive::parse_time)
            .is_some_and(|u| u > now)
}

/// Takes the lease for one attempt: its holder is the request's
/// `Idempotency-Key`, so two tabs of the same person are two attempts and
/// the second gets 409 `checkout_in_progress`. Only the same key renews it.
/// Returns the row as written.
pub async fn take_lease(
    ctx: &Ctx,
    team: &str,
    caller: &Caller,
    key: &str,
) -> Result<BillingRow, ApiError> {
    if key.is_empty() {
        return Err(idempotency_key(None).err().unwrap_or_else(ApiError::stale));
    }
    for _ in 0..3 {
        let existing = store::get_row(ctx.table.as_ref(), team).await?;
        let mut row = existing.clone().unwrap_or_else(|| BillingRow::free(team));
        let now = ctx.now();
        if lease_live(&row, now) && row.checkout_lock.as_deref() != Some(key) {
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
        row.checkout_lock = Some(key.to_string());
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

/// Lets the lease go once its attempt ended: only the holder's own key
/// (`Some`), or whoever holds it (`None`, after a confirm or an abandon).
/// Never while a first payment is pending.
pub async fn release_lease(ctx: &Ctx, team: &str, holder: Option<&str>) {
    for _ in 0..3 {
        let Ok(Some(mut row)) = store::get_row(ctx.table.as_ref(), team).await else {
            return;
        };
        if row.checkout_lock.is_none()
            || holder.is_some_and(|k| row.checkout_lock.as_deref() != Some(k))
            || row.state == crate::billing::State::CheckoutPending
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

/// Three failures in five minutes: degraded.
pub fn stripe_degraded() -> bool {
    let mut f = FAILURES.lock().unwrap_or_else(|e| e.into_inner());
    f.retain(|t| t.elapsed() < Duration::from_secs(300));
    f.len() >= 3
}
