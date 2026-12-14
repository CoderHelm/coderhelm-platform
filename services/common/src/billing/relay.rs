//! Relay billing (spec 8, task 3): what a self-hosted install pays for
//! CoderHelm's hosted parts (the address, the GitHub event relay and token
//! broker, the Jira relay, the integration apps, email through CoderHelm).
//!
//! * One row per install, `pk=HYBRID#<install>`, `sk=RELAYBILL`, in the
//!   billing table, with `gsi1pk=RELAYTEAM#<team>` once a hosted team pays
//!   for it, so the reconciler finds "the installs this team pays for".
//! * The first billed call creates the row on its free month, unless the
//!   install, its CloudFront distribution or a GitHub account linked to it
//!   had one already (`RELAYCF#`, `RELAYGH#` markers).
//! * [`decide`] answers whether a billed part may serve the install now.
//!   Only an install that understands the answer
//!   ([`understands_relay_billing`]) is ever refused, and only while
//!   `BILLING_FLAGS.enforced` is on: before go-live nothing changes.
//! * Time-based moves (free month end, grace end, removed installs whose
//!   paid period ended) are read live by [`effective_state`], so a refusal
//!   never waits on the sweep; [`sweep`] writes them down and sends the
//!   emails.
//! * [`RelayBilling`] is the relay part of the composed billing effects: the
//!   reconciler moves a team's installs through it when the team's state
//!   changes.
//!
//! GitHub sign-in through CoderHelm, registration, support, release reports,
//! billing calls and leaving hybrid are never billed and never refused.

use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use super::api::RelayStatus;
use super::derive::parse_time;
use super::effects::{BillingEffects, NoEffects, Template};
use super::notices;
use super::store::{self, Cond, Item, StoreError, Table};
use super::stripe::{IdemKey, Params, StripeError};
use super::types::{
    BillingFlags, BillingRow, Interval, RelayState, State, RELAYBILL_SK, RELAY_TEAM_INDEX_PREFIX,
};

/// The first release whose install side reads `relay_unpaid` as "held"
/// (parks its runs instead of ending them). Installs below it are served
/// whatever their billing state (spec 8.5, red-team 24).
pub const RELAY_BILLING_MIN_VERSION: &str = "v0.8.225";

/// The header every signed call from an install carries since
/// [`RELAY_BILLING_MIN_VERSION`]: the release it runs.
pub const VERSION_HEADER: &str = "x-coderhelm-version";

/// The partition of an install's rows.
pub fn install_pk(install: &str) -> String {
    format!("HYBRID#{install}")
}

const CF_PREFIX: &str = "RELAYCF#";
const GH_PREFIX: &str = "RELAYGH#";
const FREE_SK: &str = "FREE";
const LINK_PREFIX: &str = "RELAYLINK#";
const LINK_SK: &str = "LINK";
/// A link token lives an hour.
pub const LINK_TTL_SECS: i64 = 3600;
/// Wrong confirmation codes before the token is burned.
pub const MAX_WRONG_CODES: u32 = 5;
/// The days a relay keeps working after it lost its payer.
pub const GRACE_DAYS: i64 = 30;
/// Days before the free month ends that the "set up billing" email goes
/// (day 23 of 30).
pub const BILLING_NEEDED_DAYS_LEFT: i64 = 7;
/// A relay-only subscription unpaid this long (14 + 30 days, as a Team
/// team's day 44) moves its installs to grace.
pub const RELAY_UNPAID_DAYS: i64 = 44;
/// After `stopped`, the CoderHelm address keeps pointing at the install
/// this long (then the name is released 60 days later).
pub const ADDRESS_DAYS: i64 = 30;

fn fmt(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

fn sha(s: &str) -> String {
    hex::encode(Sha256::digest(s.as_bytes()))
}

// ── Version gate ─────────────────────────────────────────────────────────

fn core(v: &str) -> Option<(u64, u64, u64)> {
    let v = v.trim().strip_prefix('v')?;
    let nums = v.split('-').next()?;
    let mut it = nums.split('.').map(|p| p.parse::<u64>().ok());
    let t = (it.next()??, it.next()??, it.next()??);
    it.next().is_none().then_some(t)
}

/// Whether a release reads a `relay_unpaid` answer as held. `None` (no
/// version header: a release from before task 3) and anything that isn't
/// a release number never do.
pub fn understands_relay_billing(version: Option<&str>) -> bool {
    match (version.and_then(core), core(RELAY_BILLING_MIN_VERSION)) {
        (Some(v), Some(min)) => v >= min,
        _ => false,
    }
}

/// Whether `a` is a later release than `b` (release numbers only; anything
/// else is never later).
pub fn version_newer(a: &str, b: &str) -> bool {
    match (core(a), core(b)) {
        (Some(x), Some(y)) => x > y,
        (Some(_), None) => true,
        _ => false,
    }
}

/// The gate's view of an install's release: the newer of what the call
/// says (an unsigned header) and what the install's record holds, so a
/// header can never take an install back below the minimum.
pub fn understands_either(header: Option<&str>, stored: &str) -> bool {
    understands_relay_billing(header) || understands_relay_billing(Some(stored))
}

// ── The row ──────────────────────────────────────────────────────────────

/// One install's relay billing (9.1), with what task 3 keeps beside the
/// fields `types::RelayBillRow` names (a superset: both read the same item).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RelayBill {
    /// `HYBRID#<install>`.
    pub pk: String,
    pub state: RelayState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub free_until: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_part_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cloudfront_fingerprint: Option<String>,
    /// `TEAM#<id>` of the hosted team that pays (or includes) it.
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
    /// `grace`: the relay stops after this.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grace_until: Option<String>,
    /// `paid` or `ended` after "stop paying": paid up to this, then grace
    /// (`paid`) or stopped (`ended`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paid_until: Option<String>,
    /// Kept in the cancel dialog: stays `paid` when the team's Team ends.
    #[serde(default)]
    pub kept_on_cancel: bool,
    /// A relay checkout was started; `paid` once the team's subscription
    /// carries the relay item and isn't incomplete.
    #[serde(default)]
    pub checkout_pending: bool,
    /// `past_due`: since when (a relay-only subscription moves to grace
    /// after [`RELAY_UNPAID_DAYS`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub past_due_since: Option<String>,
    /// GitHub accounts (logins, lower case) whose free month this install
    /// used.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub free_accounts: Vec<String>,
    #[serde(default)]
    pub version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
}

impl RelayBill {
    pub fn new(install: &str, state: RelayState) -> RelayBill {
        RelayBill {
            pk: install_pk(install),
            state,
            free_until: None,
            first_part_at: None,
            cloudfront_fingerprint: None,
            billing_team: None,
            linked_by: None,
            linked_at: None,
            ended_at: None,
            stopped_at: None,
            address_until: None,
            grace_until: None,
            paid_until: None,
            kept_on_cancel: false,
            checkout_pending: false,
            past_due_since: None,
            free_accounts: Vec::new(),
            version: 0,
            updated_at: None,
        }
    }

    pub fn install(&self) -> &str {
        self.pk.strip_prefix("HYBRID#").unwrap_or(&self.pk)
    }

    /// The item: the row, `sk`, and the team index when a team pays.
    pub fn to_item(&self) -> Item {
        let mut item = match serde_json::to_value(self) {
            Ok(Value::Object(m)) => m,
            _ => Map::new(),
        };
        item.insert("sk".into(), json!(RELAYBILL_SK));
        if let Some(t) = self.billing_team.as_deref().filter(|t| !t.is_empty()) {
            item.insert(
                "gsi1pk".into(),
                json!(format!("{RELAY_TEAM_INDEX_PREFIX}{t}")),
            );
            item.insert("gsi1sk".into(), json!(self.pk));
        }
        item
    }

    pub fn from_item(item: &Item) -> Result<RelayBill, StoreError> {
        serde_json::from_value(Value::Object(item.clone()))
            .map_err(|e| StoreError::Other(format!("relay row: {e}")))
    }
}

pub async fn get(t: &dyn Table, install: &str) -> Result<Option<RelayBill>, StoreError> {
    match t.get(&install_pk(install), RELAYBILL_SK).await? {
        Some(i) => RelayBill::from_item(&i).map(Some),
        None => Ok(None),
    }
}

/// Writes `row` when the stored one is still at `row.version` (0: none yet),
/// moving it to the next version.
async fn put(t: &dyn Table, row: &mut RelayBill, now: DateTime<Utc>) -> Result<(), StoreError> {
    let expected = row.version;
    let mut next = row.clone();
    next.version = expected + 1;
    next.updated_at = Some(fmt(now));
    let cond = if expected == 0 {
        Cond::Absent
    } else {
        Cond::Version(expected)
    };
    t.put(next.to_item(), cond).await?;
    *row = next;
    Ok(())
}

/// Reads, changes with `f`, and writes conditionally, three times at most.
/// `f` answers false when nothing is to change.
async fn update<F>(
    t: &dyn Table,
    install: &str,
    now: DateTime<Utc>,
    mut f: F,
) -> Result<Option<RelayBill>, StoreError>
where
    F: FnMut(&mut RelayBill) -> bool + Send,
{
    for _ in 0..3 {
        let Some(mut row) = get(t, install).await? else {
            return Ok(None);
        };
        if !f(&mut row) {
            return Ok(Some(row));
        }
        match put(t, &mut row, now).await {
            Ok(()) => return Ok(Some(row)),
            Err(StoreError::Conflict) => continue,
            Err(e) => return Err(e),
        }
    }
    Err(StoreError::Conflict)
}

// ── Where an install stands now ──────────────────────────────────────────

fn passed(at: Option<&str>, now: DateTime<Utc>) -> bool {
    at.and_then(parse_time).is_some_and(|t| now >= t)
}

/// The state with the time-based moves applied (free month over, grace
/// over, a removed install's paid period over): what the gate reads.
pub fn effective_state(row: &RelayBill, now: DateTime<Utc>) -> RelayState {
    match row.state {
        RelayState::FreeMonth if passed(row.free_until.as_deref(), now) => RelayState::Stopped,
        RelayState::Grace if passed(row.grace_until.as_deref(), now) => RelayState::Stopped,
        RelayState::Paid if passed(row.paid_until.as_deref(), now) => {
            let grace_end = row
                .paid_until
                .as_deref()
                .and_then(parse_time)
                .map(|t| t + Duration::days(GRACE_DAYS));
            if grace_end.is_some_and(|g| now >= g) {
                RelayState::Stopped
            } else {
                RelayState::Grace
            }
        }
        RelayState::Ended if passed(row.paid_until.as_deref(), now) || row.paid_until.is_none() => {
            RelayState::Stopped
        }
        s => s,
    }
}

/// Whether the billed parts serve an install in `state` (23.1).
pub fn relay_allowed(state: RelayState) -> bool {
    !matches!(state, RelayState::Stopped)
}

/// What a billed part does for one call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    Serve,
    /// 402 `relay_unpaid`, stopped since then.
    Refuse {
        since: String,
    },
}

/// The gate (8.5): refuse only a stopped install that understands the
/// answer, and only once billing is enforced. No row: serve (the billed
/// call that creates it comes first).
pub fn decide(
    row: Option<&RelayBill>,
    flags: &BillingFlags,
    understands: bool,
    now: DateTime<Utc>,
) -> Decision {
    let Some(row) = row else {
        return Decision::Serve;
    };
    if !flags.enforced || !understands {
        return Decision::Serve;
    }
    if relay_allowed(effective_state(row, now)) {
        return Decision::Serve;
    }
    let since = row
        .stopped_at
        .clone()
        .or_else(|| row.grace_until.clone())
        .or_else(|| row.free_until.clone())
        .or_else(|| row.paid_until.clone())
        .unwrap_or_else(|| fmt(now));
    Decision::Refuse { since }
}

/// The manage address the install and its emails link to.
pub fn manage_url(install: &str) -> String {
    format!(
        "{}/relay/billing?install={install}",
        crate::public_urls::app_url_from_env().trim_end_matches('/')
    )
}

/// The 402 body (signed by the hosted side's answer layer).
pub fn unpaid_body(install: &str, since: &str) -> Value {
    json!({
        "code": "relay_unpaid",
        "error": "CoderHelm's relay is paused for this install: billing isn't set up.",
        "since": since,
        "manage_url": manage_url(install),
    })
}

/// `GET /hybrid/billing/status` for one install. The team's name only once
/// a team pays for it.
pub fn status_view(
    install: &str,
    row: Option<&RelayBill>,
    team_name: Option<&str>,
    now: DateTime<Utc>,
) -> RelayStatus {
    let state = row
        .map(|r| effective_state(r, now))
        .unwrap_or(RelayState::FreeMonth);
    RelayStatus {
        state,
        free_until: row.and_then(|r| r.free_until.clone()),
        billing_team_name: row
            .and_then(|r| r.billing_team.as_ref())
            .and(team_name.map(str::to_string)),
        address_until: row.and_then(|r| {
            r.address_until.clone().or_else(|| {
                (state == RelayState::Stopped).then(|| {
                    let from = r.stopped_at.as_deref().and_then(parse_time).unwrap_or(now);
                    fmt(from + Duration::days(ADDRESS_DAYS))
                })
            })
        }),
        manage_url: manage_url(install),
    }
}

// ── The first billed call and the free month ─────────────────────────────

/// The gate for one billed call (8.5), with the flags already read: while
/// billing isn't enforced it answers `Serve` and touches nothing (no row,
/// no free-month marker: free months start at go-live, so the launch
/// script's grandfathering sees every install as it was). Once enforced,
/// the first billed call starts the free month. Answers the decision and
/// the row when one was just made.
pub async fn gate(
    t: &dyn Table,
    flags: &BillingFlags,
    install: &str,
    cloudfront: &str,
    accounts: &[String],
    understands: bool,
    now: DateTime<Utc>,
) -> Result<(Decision, Option<RelayBill>), StoreError> {
    if !flags.enforced {
        return Ok((Decision::Serve, None));
    }
    let (row, made) = on_billed_call(t, install, cloudfront, accounts, flags, now).await?;
    let d = decide(Some(&row), flags, understands, now);
    Ok((d, made.then_some(row)))
}

/// Normalizes a GitHub account login for the free-month markers.
pub fn account_key(login: &str) -> String {
    login.trim().to_ascii_lowercase()
}

/// Claims `pk`/FREE for `install`. `Ok(true)`: claimed now or already this
/// install's; `Ok(false)`: another install had it.
async fn claim_free(
    t: &dyn Table,
    pk: &str,
    install: &str,
    now: DateTime<Utc>,
) -> Result<bool, StoreError> {
    let item = json!({"pk": pk, "sk": FREE_SK, "install": install, "at": fmt(now)});
    let Value::Object(item) = item else {
        return Ok(false);
    };
    match t.put(item, Cond::Absent).await {
        Ok(()) => Ok(true),
        Err(StoreError::Conflict) => Ok(t
            .get(pk, FREE_SK)
            .await?
            .and_then(|i| i.get("install").and_then(Value::as_str).map(str::to_string))
            .as_deref()
            == Some(install)),
        Err(e) => Err(e),
    }
}

async fn free_taken(t: &dyn Table, pk: &str, install: &str) -> Result<bool, StoreError> {
    Ok(t.get(pk, FREE_SK)
        .await?
        .and_then(|i| i.get("install").and_then(Value::as_str).map(str::to_string))
        .is_some_and(|other| other != install))
}

/// What the first billed call (and every later one) does to the row: makes
/// it on its free month (or stopped when the distribution or a linked
/// GitHub account already had one), and during the free month marks newly
/// linked accounts as used. Returns the row and whether it was just made.
pub async fn on_billed_call(
    t: &dyn Table,
    install: &str,
    cloudfront: &str,
    accounts: &[String],
    flags: &BillingFlags,
    now: DateTime<Utc>,
) -> Result<(RelayBill, bool), StoreError> {
    let accounts: Vec<String> = accounts
        .iter()
        .map(|a| account_key(a))
        .filter(|a| !a.is_empty())
        .collect();
    if let Some(row) = get(t, install).await? {
        if row.state != RelayState::FreeMonth || effective_state(&row, now) != row.state {
            return Ok((row, false));
        }
        let new: Vec<String> = accounts
            .iter()
            .filter(|a| !row.free_accounts.contains(a))
            .cloned()
            .collect();
        if new.is_empty() {
            return Ok((row, false));
        }
        // A GitHub account linked during the free month: its free month is
        // this one; if another install had it, this one stops.
        let mut used_elsewhere = false;
        for a in &new {
            if !claim_free(t, &format!("{GH_PREFIX}{a}"), install, now).await? {
                used_elsewhere = true;
            }
        }
        let row = update(t, install, now, |r| {
            for a in &new {
                if !r.free_accounts.contains(a) {
                    r.free_accounts.push(a.clone());
                }
            }
            if used_elsewhere && r.state == RelayState::FreeMonth {
                r.state = RelayState::Stopped;
                r.stopped_at = Some(fmt(now));
            }
            true
        })
        .await?
        .unwrap_or(row);
        return Ok((row, false));
    }
    let cf_pk = (!cloudfront.is_empty()).then(|| format!("{CF_PREFIX}{}", sha(cloudfront)));
    let mut had_free = false;
    if let Some(pk) = &cf_pk {
        had_free |= free_taken(t, pk, install).await?;
    }
    for a in &accounts {
        had_free |= free_taken(t, &format!("{GH_PREFIX}{a}"), install).await?;
    }
    let mut row = RelayBill::new(install, RelayState::FreeMonth);
    row.first_part_at = Some(fmt(now));
    row.cloudfront_fingerprint = cf_pk.as_ref().map(|p| p[CF_PREFIX.len()..].to_string());
    if had_free {
        row.state = RelayState::Stopped;
        row.stopped_at = Some(fmt(now));
    } else {
        if let Some(pk) = &cf_pk {
            claim_free(t, pk, install, now).await?;
        }
        for a in &accounts {
            claim_free(t, &format!("{GH_PREFIX}{a}"), install, now).await?;
        }
        row.free_accounts = accounts.clone();
        row.free_until = Some(fmt(now + Duration::days(flags.relay_free_days.max(0))));
    }
    match put(t, &mut row, now).await {
        Ok(()) => Ok((row, true)),
        // Two first calls at once: the other made it.
        Err(StoreError::Conflict) => Ok((
            get(t, install)
                .await?
                .ok_or(StoreError::Other("relay row vanished".into()))?,
            false,
        )),
        Err(e) => Err(e),
    }
}

// ── Team moves (the relay part of the billing effects) ───────────────────

/// What `state` (from a team transition, or a relay flow) does to a row.
/// False: nothing changes.
pub fn apply(row: &mut RelayBill, state: RelayState, now: DateTime<Utc>) -> bool {
    use RelayState as R;
    // Grandfathered installs keep their free relay whatever the team does;
    // staff change that on the admin page.
    if row.state == R::Grandfathered {
        return false;
    }
    let before = row.clone();
    match state {
        R::Included => {
            row.state = R::Included;
            row.grace_until = None;
            row.paid_until = None;
            row.stopped_at = None;
            row.address_until = None;
            row.checkout_pending = false;
            row.past_due_since = None;
        }
        R::Paid => {
            row.state = R::Paid;
            row.grace_until = None;
            row.paid_until = None;
            row.stopped_at = None;
            row.address_until = None;
            row.checkout_pending = false;
            row.past_due_since = None;
        }
        R::PastDue => {
            if matches!(row.state, R::Included | R::Paid) {
                row.state = R::PastDue;
                row.past_due_since = Some(fmt(now));
            }
        }
        R::Grace => {
            if row.kept_on_cancel && row.state != R::Stopped {
                // Kept in the cancel dialog: the relay-only step of the
                // team's schedule pays for it.
                row.state = R::Paid;
                row.kept_on_cancel = false;
                row.grace_until = None;
            } else if matches!(row.state, R::Included | R::Paid | R::PastDue) {
                row.state = R::Grace;
                row.grace_until = Some(fmt(now + Duration::days(GRACE_DAYS)));
            }
        }
        R::Stopped => {
            if row.state != R::Stopped {
                row.state = R::Stopped;
                row.stopped_at = Some(fmt(now));
                row.address_until = Some(fmt(now + Duration::days(ADDRESS_DAYS)));
            }
        }
        R::FreeMonth | R::Grandfathered | R::Ended => {
            row.state = state;
        }
    }
    *row != before
}

/// Moves one install to `state` and sends the email the move calls for
/// (`relay_stopped`, `relay_restored`).
pub async fn set_state(
    t: &dyn Table,
    fx: &dyn BillingEffects,
    install: &str,
    state: RelayState,
    now: DateTime<Utc>,
) -> Result<Option<RelayBill>, StoreError> {
    let mut from = None;
    let row = update(t, install, now, |r| {
        from = Some(r.state);
        apply(r, state, now)
    })
    .await?;
    if let (Some(from), Some(row)) = (from, row.as_ref()) {
        notify_move(t, fx, row, from, now).await;
    }
    Ok(row)
}

/// The relay part of the composed billing effects (`compose::RelaySide`):
/// the reconciler moves every install a team pays for through it.
pub struct RelayBilling {
    pub table: Arc<dyn Table>,
}

#[async_trait::async_trait]
impl super::compose::RelaySide for RelayBilling {
    async fn relay_state(&self, install: &str, state: RelayState) -> Result<(), String> {
        // The emails a move sends go through the running deployment's
        // effects (none in a process without billing).
        let fx: Arc<dyn BillingEffects> = super::runtime()
            .map(|rt| rt.effects())
            .unwrap_or_else(|| Arc::new(NoEffects));
        set_state(self.table.as_ref(), fx.as_ref(), install, state, Utc::now())
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
    }
}

/// The installs a team pays for or includes.
pub async fn team_installs(t: &dyn Table, team: &str) -> Result<Vec<RelayBill>, StoreError> {
    Ok(t.query_gsi1(&format!("{RELAY_TEAM_INDEX_PREFIX}{team}"))
        .await?
        .iter()
        .filter(|i| i.get("sk").and_then(Value::as_str) == Some(RELAYBILL_SK))
        .filter_map(|i| RelayBill::from_item(i).ok())
        .collect())
}

/// The cancel dialog's "keep the relay for this install" (12.6): those
/// installs stay paid when the team's Team ends (task 1b's cancel route
/// calls this with `keep_relay_installs`). Installs not listed lose the
/// mark.
pub async fn mark_kept(
    t: &dyn Table,
    team: &str,
    installs: &[String],
    now: DateTime<Utc>,
) -> Result<(), StoreError> {
    for row in team_installs(t, team).await? {
        let keep = installs.iter().any(|i| i == row.install());
        update(t, row.install(), now, |r| {
            let changed = r.kept_on_cancel != keep;
            r.kept_on_cancel = keep;
            changed
        })
        .await?;
    }
    Ok(())
}

// ── Emails ───────────────────────────────────────────────────────────────

/// Who an install's relay email is for: the billing team's recipients when
/// a team pays, else the install's admins (`HYBRID#<install>`, which the
/// mail part sends through the hybrid admin list, spec 17.1).
pub fn email_to(row: &RelayBill) -> String {
    row.billing_team
        .clone()
        .filter(|t| !t.is_empty())
        .unwrap_or_else(|| row.pk.clone())
}

/// What [`notify`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Notified {
    /// Sent now.
    Sent,
    /// Sent before (its marker holds).
    Before,
    /// Not now: billing isn't enforced, another send holds it, or the
    /// table didn't answer.
    NotNow,
    /// It reaches nobody ([`super::effects::NO_RECIPIENTS`]): not marked
    /// sent.
    NoOne,
    /// The send failed: not marked sent, tried again next time.
    Failed,
}

/// The once-only key of a relay email (under [`email_to`]).
fn notice_key(row: &RelayBill, key: &str) -> String {
    format!("{}:{key}", row.install())
}

/// Sends one relay email once (its `NOTICE#` marker under the recipient),
/// only once billing is enforced. Never fails the caller.
pub async fn notify(
    t: &dyn Table,
    fx: &dyn BillingEffects,
    row: &RelayBill,
    template: Template,
    key: &str,
) -> Notified {
    if !store::get_flags(t).await.unwrap_or_default().enforced {
        return Notified::NotNow;
    }
    let to = email_to(row);
    let now = Utc::now();
    let key = notice_key(row, key);
    match notices::claim_state(t, &to, template.as_str(), &key, now).await {
        Ok(notices::Claim::Claimed) => {}
        Ok(notices::Claim::Sent) => return Notified::Before,
        _ => return Notified::NotNow,
    }
    match fx.send(template, &to, &key).await {
        Ok(()) => {
            let _ = notices::mark_sent(t, &to, template.as_str(), &key, now).await;
            Notified::Sent
        }
        Err(e) => {
            tracing::warn!(install = %row.install(), template = template.as_str(), error = %e, "relay email not sent");
            let _ = notices::release(t, &to, template.as_str(), &key).await;
            if e == super::effects::NO_RECIPIENTS {
                Notified::NoOne
            } else {
                Notified::Failed
            }
        }
    }
}

/// When a relay email went (its marker marked sent), if it did.
pub async fn notice_sent_at(
    t: &dyn Table,
    row: &RelayBill,
    template: Template,
    key: &str,
) -> Option<DateTime<Utc>> {
    notices::sent_at(t, &email_to(row), template.as_str(), &notice_key(row, key))
        .await
        .ok()
        .flatten()
}

// ── Replaying held events (8.5) ──────────────────────────────────────────

/// Asks for an install's held events to be forwarded (the worker's
/// `relay_replay`). Registered at gateway and worker start.
#[async_trait::async_trait]
pub trait ReplaySide: Send + Sync {
    async fn replay(&self, install: &str);
}

fn replay_slot() -> &'static std::sync::RwLock<Option<Arc<dyn ReplaySide>>> {
    static SLOT: std::sync::OnceLock<std::sync::RwLock<Option<Arc<dyn ReplaySide>>>> =
        std::sync::OnceLock::new();
    SLOT.get_or_init(Default::default)
}

/// Registers who sends replays.
pub fn set_replay(r: Arc<dyn ReplaySide>) {
    *replay_slot().write().unwrap_or_else(|e| e.into_inner()) = Some(r);
}

/// Asks for a replay of the install's held events, when someone listens.
pub async fn request_replay(install: &str) {
    let r = replay_slot()
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    if let Some(r) = r {
        r.replay(install).await;
    }
}

/// Whether a move gives a stopped relay back (its held events go then).
pub fn restores(from: RelayState, to: RelayState) -> bool {
    from == RelayState::Stopped && relay_allowed(to)
}

/// Sends `relay_replay` on the tickets queue.
pub struct QueueReplay {
    pub sqs: aws_sdk_sqs::Client,
    pub queue_url: String,
}

#[async_trait::async_trait]
impl ReplaySide for QueueReplay {
    async fn replay(&self, install: &str) {
        let body = json!({"type": "relay_replay", "install_id": install}).to_string();
        if let Err(e) = self
            .sqs
            .send_message()
            .queue_url(&self.queue_url)
            .message_body(body)
            .send()
            .await
        {
            tracing::warn!(install, error = %e, "held relay events not sent on; the next restore or forward asks again");
        }
    }
}

async fn notify_move(
    t: &dyn Table,
    fx: &dyn BillingEffects,
    row: &RelayBill,
    from: RelayState,
    now: DateTime<Utc>,
) {
    let to = row.state;
    if from == to {
        return;
    }
    if restores(from, to) {
        request_replay(row.install()).await;
    }
    let stamp = row.updated_at.clone().unwrap_or_else(|| fmt(now));
    if to == RelayState::Stopped {
        notify(t, fx, row, Template::RelayStopped, &stamp).await;
    } else if from == RelayState::Stopped && matches!(to, RelayState::Paid | RelayState::Included) {
        notify(t, fx, row, Template::RelayRestored, &stamp).await;
    }
}

// ── Link codes (8.3 step 2) ──────────────────────────────────────────────

/// A link the install opens: the token in the URL and the 6-digit code the
/// install shows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Link {
    pub token: String,
    pub code: String,
    pub expires_at: String,
}

fn random_token() -> String {
    use rand::Rng;
    let mut b = [0u8; 32];
    rand::rng().fill(&mut b);
    hex::encode(b)
}

fn random_code() -> String {
    use rand::Rng;
    format!("{:06}", rand::rng().random_range(0..1_000_000u32))
}

/// Makes a link for an install (any earlier one keeps its own hour).
pub async fn link_start(
    t: &dyn Table,
    install: &str,
    now: DateTime<Utc>,
) -> Result<Link, StoreError> {
    let token = random_token();
    let code = random_code();
    let expires = now + Duration::seconds(LINK_TTL_SECS);
    let item = json!({
        "pk": format!("{LINK_PREFIX}{}", sha(&token)),
        "sk": LINK_SK,
        "install": install,
        "code_hash": sha(&code),
        "created_at": fmt(now),
        "expires_at": fmt(expires),
        "wrong_tries": 0,
        "ttl": expires.timestamp(),
    });
    if let Value::Object(item) = item {
        t.put(item, Cond::Absent).await?;
    }
    Ok(Link {
        token,
        code,
        expires_at: fmt(expires),
    })
}

/// The install a live link token is for.
pub async fn link_install(
    t: &dyn Table,
    token: &str,
    now: DateTime<Utc>,
) -> Result<Option<String>, StoreError> {
    let Some(item) = t
        .get(&format!("{LINK_PREFIX}{}", sha(token)), LINK_SK)
        .await?
    else {
        return Ok(None);
    };
    if passed(item.get("expires_at").and_then(Value::as_str), now) {
        return Ok(None);
    }
    Ok(item
        .get("install")
        .and_then(Value::as_str)
        .map(str::to_string))
}

/// What a code try came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodeCheck {
    /// Right: the link is taken (it works once).
    Taken { install: String },
    /// Wrong; this many tries left.
    Wrong { left: u32 },
    /// Gone: expired, taken, or burned by wrong codes.
    Gone,
}

/// Checks a code, taking the link when right; the fifth wrong code burns it.
pub async fn take_link(
    t: &dyn Table,
    token: &str,
    code: &str,
    now: DateTime<Utc>,
) -> Result<CodeCheck, StoreError> {
    let pk = format!("{LINK_PREFIX}{}", sha(token));
    for _ in 0..3 {
        let Some(item) = t.get(&pk, LINK_SK).await? else {
            return Ok(CodeCheck::Gone);
        };
        if passed(item.get("expires_at").and_then(Value::as_str), now) {
            let _ = t.delete(&pk, LINK_SK).await;
            return Ok(CodeCheck::Gone);
        }
        let install = item
            .get("install")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let wrong = item.get("wrong_tries").and_then(Value::as_u64).unwrap_or(0) as u32;
        let right =
            item.get("code_hash").and_then(Value::as_str) == Some(sha(code.trim()).as_str());
        if right {
            t.delete(&pk, LINK_SK).await?;
            return Ok(CodeCheck::Taken { install });
        }
        let wrong = wrong + 1;
        if wrong >= MAX_WRONG_CODES {
            t.delete(&pk, LINK_SK).await?;
            return Ok(CodeCheck::Gone);
        }
        let mut next = item.clone();
        next.insert("wrong_tries".into(), json!(wrong));
        let cond = Cond::Eq(vec![(
            "wrong_tries".into(),
            item.get("wrong_tries").cloned().unwrap_or(json!(0)),
        )]);
        match t.put(next, cond).await {
            Ok(()) => {
                return Ok(CodeCheck::Wrong {
                    left: MAX_WRONG_CODES - wrong,
                })
            }
            Err(StoreError::Conflict) => continue,
            Err(e) => return Err(e),
        }
    }
    Err(StoreError::Conflict)
}

// ── Linking to a team, paying, stopping ──────────────────────────────────

/// Why a relay checkout can't start for this install now (12.10): it is
/// already paid, included, owed (past due), or free for good. A second
/// subscribe would charge the team again.
pub fn subscribe_refusal(row: &RelayBill, now: DateTime<Utc>) -> Option<&'static str> {
    match effective_state(row, now) {
        RelayState::Paid | RelayState::PastDue => Some("This install's relay is already paid."),
        RelayState::Included => Some("This install's relay is already included with Team."),
        RelayState::Grandfathered => {
            Some("This install's relay is free: it used the relay before billing started.")
        }
        _ => None,
    }
}

/// The error `link_to_team` answers when another team still pays for or
/// includes the install: that team removes it first.
pub const PAID_ELSEWHERE: &str = "paid_elsewhere";

/// Whether another team than `team` still pays for or includes the install.
pub fn paid_elsewhere(row: &RelayBill, team: &str, now: DateTime<Utc>) -> bool {
    let other = row
        .billing_team
        .as_deref()
        .is_some_and(|t| !t.is_empty() && t != team);
    other
        && (row.checkout_pending
            || matches!(
                effective_state(row, now),
                RelayState::Paid | RelayState::Included | RelayState::PastDue
            ))
}

/// Whether a team's state includes the relay (Team, or internal).
pub fn team_includes(state: State) -> bool {
    matches!(
        state,
        State::Active | State::Canceling | State::PastDue | State::Internal
    )
}

/// Links an install to a team that includes the relay (`included`), or
/// records the team for a relay checkout about to start (`checkout_pending`).
pub async fn link_to_team(
    t: &dyn Table,
    fx: &dyn BillingEffects,
    install: &str,
    team: &str,
    by: &str,
    included: bool,
    now: DateTime<Utc>,
) -> Result<RelayBill, StoreError> {
    let mut from = None;
    // An install with no row yet (linked before its first billed call).
    if get(t, install).await?.is_none() {
        let mut row = RelayBill::new(install, RelayState::Stopped);
        row.first_part_at = Some(fmt(now));
        match put(t, &mut row, now).await {
            Ok(()) | Err(StoreError::Conflict) => {}
            Err(e) => return Err(e),
        }
    }
    let mut blocked = false;
    let row = update(t, install, now, |r| {
        if paid_elsewhere(r, team, now) {
            blocked = true;
            return false;
        }
        from = Some(r.state);
        r.billing_team = Some(team.to_string());
        r.linked_by = Some(by.to_string());
        r.linked_at = Some(fmt(now));
        r.kept_on_cancel = false;
        if included {
            apply(r, RelayState::Included, now);
        } else {
            r.checkout_pending = true;
        }
        true
    })
    .await?
    .ok_or(StoreError::Other("relay row vanished".into()))?;
    if blocked {
        return Err(StoreError::Other(PAID_ELSEWHERE.into()));
    }
    if let Some(from) = from {
        notify_move(t, fx, &row, from, now).await;
    }
    notify(t, fx, &row, Template::RelayLinked, &fmt(now)).await;
    Ok(row)
}

/// A relay checkout's install becomes `paid` once its team's subscription
/// carries the relay item and is paid (`active`). False: not yet.
pub fn checkout_paid(team: &BillingRow) -> bool {
    team.relay_item_id.is_some()
        && team.relay_quantity > 0
        && matches!(team.subscription_status.as_deref(), Some("active"))
        && !matches!(team.state, State::CheckoutPending)
}

/// Settles pending checkouts of one install against its team's row.
pub async fn settle_checkout(
    t: &dyn Table,
    fx: &dyn BillingEffects,
    install: &str,
    now: DateTime<Utc>,
) -> Result<Option<RelayBill>, StoreError> {
    let Some(row) = get(t, install).await? else {
        return Ok(None);
    };
    if !row.checkout_pending {
        return Ok(Some(row));
    }
    let Some(team) = row.billing_team.clone() else {
        return Ok(Some(row));
    };
    let Some(team_row) = store::get_row(t, &team).await? else {
        return Ok(Some(row));
    };
    if team_includes(team_row.state) {
        return set_state(t, fx, install, RelayState::Included, now).await;
    }
    if checkout_paid(&team_row) {
        return set_state(t, fx, install, RelayState::Paid, now).await;
    }
    Ok(Some(row))
}

/// The Stripe side of adding one install to a Free team's billing (12.10):
/// quantity +1 on the relay item (charged now, prorated), or a relay-only
/// subscription when the team has none.
#[derive(Debug, Clone, PartialEq)]
pub enum RelayCharge {
    /// Paid at once with the saved card.
    Paid,
    /// The client confirms this payment (card entry, 3DS).
    Confirm { client_secret: String },
    /// The total isn't the one the person saw: nothing was charged.
    TotalChanged { total: i64 },
}

fn secret_of(v: &Value) -> Option<String> {
    v.pointer("/latest_invoice/confirmation_secret/client_secret")
        .and_then(Value::as_str)
        .map(str::to_string)
}

fn installs_meta(existing: Option<&str>, install: &str) -> String {
    let mut ids: Vec<&str> = existing
        .unwrap_or_default()
        .split(',')
        .filter(|s| !s.is_empty() && *s != install)
        .collect();
    ids.push(install);
    ids.join(",")
}

/// Adds an install's relay item to the team's subscription, or creates a
/// relay-only subscription on the team's customer. `customer` must exist
/// (the route makes it first). `expected_total` guards the first charge.
#[allow(clippy::too_many_arguments)]
pub async fn charge_install(
    c: &super::stripe::TeamClient<'_>,
    team: &BillingRow,
    customer: &str,
    price: &str,
    interval: Interval,
    install: &str,
    expected_total: Option<i64>,
    payment_method: Option<&str>,
    client_key: &str,
) -> Result<RelayCharge, StripeError> {
    let team_id = team.team_id.clone();
    let live = team
        .stripe_subscription_id
        .as_deref()
        .filter(|_| {
            !matches!(
                team.subscription_status.as_deref(),
                Some("canceled" | "incomplete_expired") | None
            )
        })
        .map(str::to_string);
    if let Some(sub) = live {
        let current = c.retrieve_subscription(&sub).await?;
        if current.schedule.is_some() {
            // A schedule holds the subscription's future steps (12.0): the
            // relay quantity is changed there by the team's own billing
            // flows, not here.
            return Err(StripeError::Decode("schedule_pending".into()));
        }
        let meta = installs_meta(
            current.metadata.get("installs").map(String::as_str),
            install,
        );
        let mut p = Params::new();
        p = match team.relay_item_id.as_deref() {
            Some(item) => p
                .add("items[0][id]", item)
                .add("items[0][quantity]", (team.relay_quantity + 1).to_string()),
            None => p
                .add("items[0][price]", price)
                .add("items[0][quantity]", "1"),
        };
        let p = p
            .add("proration_behavior", "always_invoice")
            .add("payment_behavior", "pending_if_incomplete")
            .add("metadata[installs]", meta)
            .expand(&["latest_invoice.confirmation_secret"]);
        let key = IdemKey::client("relay_add", &team_id, client_key, &p);
        let v: Value = c.post(&format!("/v1/subscriptions/{sub}"), p, key).await?;
        return Ok(
            match (
                v.get("pending_update").filter(|p| !p.is_null()),
                secret_of(&v),
            ) {
                (Some(_), Some(s)) => RelayCharge::Confirm { client_secret: s },
                _ => RelayCharge::Paid,
            },
        );
    }
    let interval_s = match interval {
        Interval::Month => "month",
        Interval::Year => "year",
    };
    let p = Params::new()
        .add("customer", customer)
        .add("items[0][price]", price)
        .add("items[0][quantity]", "1")
        .add("collection_method", "charge_automatically")
        .add("payment_behavior", "default_incomplete")
        .add(
            "payment_settings[save_default_payment_method]",
            "on_subscription",
        )
        .add("payment_settings[payment_method_types][0]", "card")
        .add("automatic_tax[enabled]", "true")
        .add("billing_mode[type]", "flexible")
        .add("metadata[team_id]", team_id.clone())
        .add("metadata[installs]", install)
        .add("metadata[relay_interval]", interval_s)
        .expand(&["latest_invoice.confirmation_secret"]);
    let key = IdemKey::client("relay_subscribe", &team_id, client_key, &p);
    let v: Value = c.post("/v1/subscriptions", p, key).await?;
    let due = v
        .pointer("/latest_invoice/amount_due")
        .and_then(Value::as_i64);
    if let (Some(want), Some(due)) = (expected_total, due) {
        if want != due {
            if let Some(id) = v.get("id").and_then(Value::as_str) {
                let _ = c.cancel_subscription(id).await;
            }
            return Ok(RelayCharge::TotalChanged { total: due });
        }
    }
    // A saved card: the total is right, so it is charged now.
    if let (Some(pm), Some(invoice)) = (
        payment_method,
        v.pointer("/latest_invoice/id").and_then(Value::as_str),
    ) {
        let p = Params::new().add("invoice", invoice);
        let key = IdemKey::client("relay_subscribe_pay", &team_id, client_key, &p);
        return match c.pay_invoice(invoice, Some(pm), key).await {
            Ok(_) => Ok(RelayCharge::Paid),
            Err(e) if e.code() == Some("invoice_already_paid") => Ok(RelayCharge::Paid),
            Err(e) if e.code() == Some("invoice_payment_intent_requires_action") => {
                Ok(RelayCharge::Confirm {
                    client_secret: secret_of(&v).unwrap_or_default(),
                })
            }
            Err(e) => Err(e),
        };
    }
    let status = v.get("status").and_then(Value::as_str).unwrap_or_default();
    Ok(match (status, secret_of(&v)) {
        ("active", _) => RelayCharge::Paid,
        (_, Some(s)) => RelayCharge::Confirm { client_secret: s },
        _ => RelayCharge::Paid,
    })
}

// ── The CoderHelm address of an unpaid install (8.5) ─────────────────────

/// After the address's [`ADDRESS_DAYS`], the name is released this many
/// days later.
pub const RELEASE_DAYS: i64 = 60;
/// The address emails go this many days before each step.
pub const ADDRESS_NOTICE_DAYS: i64 = 7;

/// What the install's `<name>.coderhelm.com` does now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AddressStage {
    /// Points at the install as usual.
    Keep,
    /// The holding page, until billing is set up (the name stays the
    /// install's).
    Hold,
    /// Released: the name and its records go.
    Release,
}

/// When the install's relay stopped, read live like [`effective_state`]
/// (a free month or grace that ran out stopped it then). `None` while it
/// isn't stopped, and always for a grandfathered install.
pub fn stopped_since(row: &RelayBill, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    if row.state == RelayState::Grandfathered || effective_state(row, now) != RelayState::Stopped {
        return None;
    }
    let t = |s: &Option<String>| s.as_deref().and_then(parse_time);
    match row.state {
        RelayState::Stopped => t(&row.stopped_at).or_else(|| t(&row.updated_at)),
        RelayState::FreeMonth => t(&row.free_until),
        RelayState::Grace => t(&row.grace_until),
        RelayState::Paid => t(&row.paid_until).map(|p| p + Duration::days(GRACE_DAYS)),
        RelayState::Ended => t(&row.paid_until).or_else(|| t(&row.ended_at)),
        _ => None,
    }
}

/// Until when the address keeps pointing at the install: what the row
/// says, else 30 days after the relay stopped.
pub fn address_until(row: &RelayBill, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let since = stopped_since(row, now)?;
    Some(
        row.address_until
            .as_deref()
            .and_then(parse_time)
            .unwrap_or(since + Duration::days(ADDRESS_DAYS)),
    )
}

/// What the address's steps wait on besides the dates: an install too old
/// to show the holding page's reason is never held or released, and each
/// step happens only a full [`ADDRESS_NOTICE_DAYS`] after its email went
/// (marked sent; an email nobody could get never counts).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AddressFacts {
    /// The install's release understands relay billing
    /// ([`understands_relay_billing`]).
    pub understands: bool,
    /// When `relay_address_ending` went for this step.
    pub ending_sent: Option<DateTime<Utc>>,
    /// When `relay_address_releasing` went for this step.
    pub releasing_sent: Option<DateTime<Utc>>,
}

fn notice_aged(sent: Option<DateTime<Utc>>, now: DateTime<Utc>) -> bool {
    sent.is_some_and(|at| now - at >= Duration::days(ADDRESS_NOTICE_DAYS))
}

/// The address's step (8.5): kept while the relay works, the holding page
/// 30 days after it stopped, released 60 days after that, each only once
/// its email went a week before ([`AddressFacts`]). Never before go-live
/// (`enforced`), never for a grandfathered install, never for an install
/// with no relay row or one too old to understand relay billing.
pub fn address_stage(
    row: Option<&RelayBill>,
    enforced: bool,
    now: DateTime<Utc>,
    facts: &AddressFacts,
) -> AddressStage {
    if !facts.understands {
        return AddressStage::Keep;
    }
    let Some(until) = row.filter(|_| enforced).and_then(|r| address_until(r, now)) else {
        return AddressStage::Keep;
    };
    if now < until || !notice_aged(facts.ending_sent, now) {
        return AddressStage::Keep;
    }
    if now >= until + Duration::days(RELEASE_DAYS) && notice_aged(facts.releasing_sent, now) {
        AddressStage::Release
    } else {
        AddressStage::Hold
    }
}

/// The address email due now, if any, with its once-only key: from a week
/// before the holding page (`relay_address_ending`; still due when it
/// couldn't go on time, since the page waits for it), and from a week
/// before the release once the ending one went (`relay_address_releasing`).
pub fn address_notice(
    row: &RelayBill,
    enforced: bool,
    now: DateTime<Utc>,
    facts: &AddressFacts,
) -> Option<(Template, String)> {
    if !enforced || !facts.understands {
        return None;
    }
    let until = address_until(row, now)?;
    let release = until + Duration::days(RELEASE_DAYS);
    let before = Duration::days(ADDRESS_NOTICE_DAYS);
    if now < until - before {
        return None;
    }
    if facts.ending_sent.is_none() {
        return Some((Template::RelayAddressEnding, fmt(until)));
    }
    if now >= release - before && facts.releasing_sent.is_none() {
        return Some((Template::RelayAddressReleasing, fmt(release)));
    }
    None
}

/// The staff alert of an address email nobody could get (once per step).
pub const ADDRESS_NO_ONE_ALERT: &str = "relay_address_no_recipients";

/// Reads what the address's steps wait on, sends the email due now (once,
/// by its key), and answers the facts after it. An email nobody can get
/// raises a staff alert (once per step) and keeps the address.
pub async fn address_notices(
    t: &dyn Table,
    fx: &dyn BillingEffects,
    row: &RelayBill,
    now: DateTime<Utc>,
    understands: bool,
) -> AddressFacts {
    let mut facts = AddressFacts {
        understands,
        ..AddressFacts::default()
    };
    let enforced = store::get_flags(t).await.unwrap_or_default().enforced;
    let Some(until) = address_until(row, now).filter(|_| enforced && understands) else {
        return facts;
    };
    let release = until + Duration::days(RELEASE_DAYS);
    facts.ending_sent =
        notice_sent_at(t, row, Template::RelayAddressEnding, &fmt(until)).await;
    facts.releasing_sent =
        notice_sent_at(t, row, Template::RelayAddressReleasing, &fmt(release)).await;
    let Some((template, key)) = address_notice(row, enforced, now, &facts) else {
        return facts;
    };
    match notify(t, fx, row, template, &key).await {
        Notified::Sent | Notified::Before => {
            let sent = notice_sent_at(t, row, template, &key).await.or(Some(now));
            match template {
                Template::RelayAddressEnding => facts.ending_sent = sent,
                _ => facts.releasing_sent = sent,
            }
        }
        Notified::NoOne => {
            let to = email_to(row);
            let alert = notice_key(row, &format!("{}:{key}", template.as_str()));
            if let Ok(true) = notices::claim(t, &to, ADDRESS_NO_ONE_ALERT, &alert, now).await {
                match fx.staff_alert(&to, ADDRESS_NO_ONE_ALERT, &alert).await {
                    Ok(()) => {
                        let _ = notices::mark_sent(t, &to, ADDRESS_NO_ONE_ALERT, &alert, now).await;
                    }
                    Err(_) => {
                        let _ = notices::release(t, &to, ADDRESS_NO_ONE_ALERT, &alert).await;
                    }
                }
            }
        }
        Notified::NotNow | Notified::Failed => {}
    }
    facts
}

// ── A subscription with a schedule (12.0) ────────────────────────────────

/// The relay and Team price ids a schedule's steps are read with.
#[derive(Debug, Clone, Copy)]
pub struct RelayPrices<'a> {
    pub relay_month: &'a str,
    pub relay_year: &'a str,
    /// The Team annual price: a step holding it pays for the relay yearly.
    pub team_year: &'a str,
}

fn phase_item_price(item: &super::stripe::SchedulePhaseItem) -> String {
    match item.price.as_ref() {
        Some(Value::String(s)) => s.clone(),
        Some(v) => v
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        None => String::new(),
    }
}

/// Every step of `sched` again as form params, with the relay quantity
/// changed by `delta` in each step (the current one and every later one),
/// so a change of installs and a change waiting for the period's end
/// (annual to monthly, a cancel keeping relay installs) both stand. A step
/// with no relay item gets one at its own interval when adding; a relay
/// item that drops to nothing is removed. `None` when a step would be left
/// with nothing in it (the caller then refuses as before).
pub fn schedule_relay_params(
    sched: &super::stripe::Schedule,
    prices: RelayPrices<'_>,
    delta: i64,
    proration: &str,
) -> Option<Params> {
    let mut p = Params::new();
    for (i, step) in sched.phases.iter().enumerate() {
        let mut items: Vec<(String, u64)> = step
            .items
            .iter()
            .map(|it| (phase_item_price(it), it.quantity.unwrap_or(1)))
            .collect();
        let is_relay = |price: &str| price == prices.relay_month || price == prices.relay_year;
        match items.iter().position(|(price, _)| is_relay(price)) {
            Some(at) => {
                let q = (items[at].1 as i64 + delta).max(0) as u64;
                if q == 0 {
                    items.remove(at);
                } else {
                    items[at].1 = q;
                }
            }
            None if delta > 0 => {
                let yearly = items.iter().any(|(price, _)| price == prices.team_year);
                let relay = if yearly {
                    prices.relay_year
                } else {
                    prices.relay_month
                };
                items.push((relay.to_string(), delta as u64));
            }
            None => {}
        }
        if items.is_empty() {
            return None;
        }
        for (j, (price, q)) in items.iter().enumerate() {
            p = p
                .add(format!("phases[{i}][items][{j}][price]"), price.clone())
                .add(format!("phases[{i}][items][{j}][quantity]"), q.to_string());
        }
        // The step's discounts, tax and metadata stand as they were (a
        // rewrite without them would remove them).
        for (k, d) in step.discounts.iter().enumerate() {
            let id = |v: &Option<Value>| -> Option<String> {
                match v.as_ref()? {
                    Value::String(s) => Some(s.clone()),
                    o => o.get("id").and_then(Value::as_str).map(str::to_string),
                }
            };
            if let Some(c) = id(&d.coupon) {
                p = p.add(format!("phases[{i}][discounts][{k}][coupon]"), c);
            } else if let Some(x) = id(&d.discount) {
                p = p.add(format!("phases[{i}][discounts][{k}][discount]"), x);
            } else if let Some(x) = id(&d.promotion_code) {
                p = p.add(format!("phases[{i}][discounts][{k}][promotion_code]"), x);
            }
        }
        if let Some(tax) = step.automatic_tax.as_ref() {
            p = p.add(
                format!("phases[{i}][automatic_tax][enabled]"),
                tax.enabled.to_string(),
            );
        }
        for (k, v) in &step.metadata {
            p = p.add(format!("phases[{i}][metadata][{k}]"), v.clone());
        }
        if let Some(start) = step.start_date {
            p = p.add(format!("phases[{i}][start_date]"), start.to_string());
        }
        if let Some(end) = step.end_date {
            p = p.add(format!("phases[{i}][end_date]"), end.to_string());
        }
    }
    if let Some(end) = sched.end_behavior.as_deref() {
        p = p.add("end_behavior", end);
    }
    Some(p.add("proration_behavior", proration))
}

/// The same change as [`schedule_relay_params`], as
/// `invoices.create_preview` params for the schedule (`schedule_details`),
/// tax included: what adding the install charges today.
pub fn schedule_preview_params(
    sched: &super::stripe::Schedule,
    prices: RelayPrices<'_>,
    delta: i64,
) -> Option<Params> {
    let p = schedule_relay_params(sched, prices, delta, "always_invoice")?;
    let mut out = Params::new()
        .add("schedule", sched.id.clone())
        .add("automatic_tax[enabled]", "true");
    for (k, v) in p.0 {
        let k = match k.strip_prefix("phases") {
            Some(rest) => format!("schedule_details[phases]{rest}"),
            None => format!("schedule_details[{k}]"),
        };
        out = out.add(k, v);
    }
    Some(out)
}

/// Whether the schedule's step running at `now` pays yearly (it holds the
/// Team annual price, or the yearly relay price): the relay item it gets
/// is then the yearly one.
pub fn schedule_yearly(sched: &super::stripe::Schedule, prices: RelayPrices<'_>, now: i64) -> bool {
    let step = sched
        .phases
        .iter()
        .find(|s| s.start_date.is_none_or(|t| t <= now) && s.end_date.is_none_or(|t| now < t))
        .or_else(|| sched.phases.first());
    step.is_some_and(|s| {
        s.items.iter().any(|it| {
            let p = phase_item_price(it);
            p == prices.team_year || p == prices.relay_year
        })
    })
}

/// The id a change to the schedule is marked with (`metadata[relay_change]`
/// on the schedule, written in the same update), so a retry of the same
/// request finds it made and never adds or charges twice.
fn change_mark(what: &str, install: &str, client_key: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(format!("{what}\n{install}\n{client_key}").as_bytes());
    hex::encode(&h.finalize()[..16])
}

/// What adding to a schedule asks of the charge.
#[derive(Debug, Clone, Copy, Default)]
pub struct ScheduleCharge<'a> {
    /// The total the person saw (the preview): a different one charges
    /// nothing.
    pub expected_total: Option<i64>,
    /// A saved card to pay the invoice with.
    pub payment_method: Option<&'a str>,
}

/// Adds (`delta` 1) or removes (`delta` -1) one install on a subscription
/// that has a schedule, by editing the schedule's steps (12.0): charged
/// now when adding (`always_invoice`), no credit when removing (`none`).
///
/// Adding: the change is previewed first and refused with nothing charged
/// when its total isn't `expected_total`; the schedule update carries its
/// own mark, so a retry finds it made and doesn't add again; then the
/// invoice it made is read: paid, to confirm (3DS) or paid now with the
/// saved card like the subscribe, or the decline. The subscription's
/// `installs` metadata follows. `Ok(None)` when the schedule can't take
/// the change (a step would be left empty).
#[allow(clippy::too_many_arguments)]
pub async fn change_on_schedule(
    c: &super::stripe::TeamClient<'_>,
    team: &str,
    subscription: &str,
    prices: RelayPrices<'_>,
    install: &str,
    delta: i64,
    client_key: &str,
    charge: ScheduleCharge<'_>,
) -> Result<Option<RelayCharge>, StripeError> {
    let sub = c.retrieve_subscription(subscription).await?;
    let Some(sched) = sub.schedule.as_ref() else {
        return Ok(None);
    };
    // `retrieve_subscription` expands the schedule.
    let Some(sched) = sched.object().cloned() else {
        return Ok(None);
    };
    let what = if delta > 0 {
        "relay_add_step"
    } else {
        "relay_remove_step"
    };
    let mark = change_mark(what, install, client_key);
    let made = sched.metadata.get("relay_change") == Some(&mark);
    let invoice_before = sub.latest_invoice.as_ref().map(|i| i.id().to_string());
    if !made {
        let proration = if delta > 0 { "always_invoice" } else { "none" };
        let Some(p) = schedule_relay_params(&sched, prices, delta, proration) else {
            return Ok(None);
        };
        if let (true, Some(want)) = (delta > 0, charge.expected_total) {
            let Some(pp) = schedule_preview_params(&sched, prices, delta) else {
                return Ok(None);
            };
            let pp = pp.add("customer", sub.customer.clone());
            let key = IdemKey::client("relay_add_step_preview", team, client_key, &pp);
            let due = c.create_preview(pp, key).await?.amount_due;
            if due != want {
                return Ok(Some(RelayCharge::TotalChanged { total: due }));
            }
        }
        let p = p.add("metadata[relay_change]", mark.clone());
        let key = IdemKey::client(what, team, client_key, &p);
        c.update_schedule(&sched.id, p, key).await?;
    }
    let current = sub.metadata.get("installs").map(String::as_str);
    let meta = if delta > 0 {
        installs_meta(current, install)
    } else {
        current
            .unwrap_or_default()
            .split(',')
            .filter(|s| !s.is_empty() && *s != install)
            .collect::<Vec<_>>()
            .join(",")
    };
    if current.unwrap_or_default() != meta {
        let p = Params::new().add("metadata[installs]", meta);
        let key = IdemKey::client("relay_meta", team, client_key, &p);
        let _: Value = c
            .post(&format!("/v1/subscriptions/{subscription}"), p, key)
            .await?;
    }
    if delta <= 0 {
        return Ok(Some(RelayCharge::Paid));
    }
    // The invoice the change made (`always_invoice`): read like the
    // subscribe's.
    let v: Value = c
        .get(
            &format!("/v1/subscriptions/{subscription}"),
            Params::new().expand(&["latest_invoice.confirmation_secret"]),
        )
        .await?;
    let invoice = v.get("latest_invoice").cloned().unwrap_or(Value::Null);
    let id = invoice.get("id").and_then(Value::as_str).unwrap_or_default();
    if id.is_empty() || invoice_before.as_deref() == Some(id) {
        // Nothing to charge today (no new invoice).
        return Ok(Some(RelayCharge::Paid));
    }
    settle_step_invoice(c, team, &v, &invoice, charge, client_key).await
}

/// The invoice a schedule change made: paid; paid now with the saved card;
/// or the client confirms it (3DS, no saved card). A decline is the
/// error, as for the subscribe.
async fn settle_step_invoice(
    c: &super::stripe::TeamClient<'_>,
    team: &str,
    sub: &Value,
    invoice: &Value,
    charge: ScheduleCharge<'_>,
    client_key: &str,
) -> Result<Option<RelayCharge>, StripeError> {
    let id = invoice.get("id").and_then(Value::as_str).unwrap_or_default();
    let status = invoice.get("status").and_then(Value::as_str).unwrap_or_default();
    let total = invoice.get("total").and_then(Value::as_i64);
    if let (Some(want), Some(total)) = (charge.expected_total, total) {
        if want != total {
            tracing::warn!(team_id = %team, invoice = %id, want, total, "relay step invoice total differs from the preview");
        }
    }
    match status {
        "paid" | "void" => return Ok(Some(RelayCharge::Paid)),
        "draft" | "open" => {}
        _ => return Ok(Some(RelayCharge::Paid)),
    }
    if invoice.get("amount_due").and_then(Value::as_i64) == Some(0) {
        return Ok(Some(RelayCharge::Paid));
    }
    let confirm = || {
        secret_of(sub).map(|client_secret| RelayCharge::Confirm { client_secret })
    };
    let Some(pm) = charge.payment_method else {
        return Ok(Some(confirm().unwrap_or(RelayCharge::Paid)));
    };
    let p = Params::new().add("invoice", id);
    let key = IdemKey::client("relay_add_step_pay", team, client_key, &p);
    match c.pay_invoice(id, Some(pm), key).await {
        Ok(_) => Ok(Some(RelayCharge::Paid)),
        Err(e) if e.code() == Some("invoice_already_paid") => Ok(Some(RelayCharge::Paid)),
        Err(e) if e.code() == Some("invoice_payment_intent_requires_action") => {
            Ok(Some(confirm().unwrap_or(RelayCharge::Paid)))
        }
        Err(e) => Err(e),
    }
}

/// Stops paying for an install (8.6, 12.10). Included: 30 days of grace.
/// Paid: the relay item's quantity drops now with no proration, and the
/// install stays paid until `period_end`, then grace. Answers the Stripe
/// change to make, if any: `(item, new quantity)`, or `cancel` the
/// relay-only subscription at period end when it was the last one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StopPaying {
    Nothing,
    Quantity { item: String, quantity: u64 },
    CancelAtPeriodEnd { subscription: String },
}

pub fn stop_paying_change(team: &BillingRow, row: &RelayBill) -> StopPaying {
    if row.state != RelayState::Paid && !row.checkout_pending {
        return StopPaying::Nothing;
    }
    match (team.relay_item_id.as_deref(), team.relay_quantity) {
        (Some(item), q) if q > 1 => StopPaying::Quantity {
            item: item.to_string(),
            quantity: q - 1,
        },
        (Some(_), _) if team.team_item_id.is_none() => team
            .stripe_subscription_id
            .clone()
            .map(|s| StopPaying::CancelAtPeriodEnd { subscription: s })
            .unwrap_or(StopPaying::Nothing),
        (Some(item), _) => StopPaying::Quantity {
            item: item.to_string(),
            quantity: 0,
        },
        _ => StopPaying::Nothing,
    }
}

/// Our row after "stop paying" (the Stripe change already made).
pub async fn stop_paying(
    t: &dyn Table,
    install: &str,
    period_end: Option<&str>,
    now: DateTime<Utc>,
) -> Result<Option<RelayBill>, StoreError> {
    update(t, install, now, |r| match r.state {
        RelayState::Paid | RelayState::PastDue => {
            r.state = RelayState::Ended;
            r.ended_at = Some(fmt(now));
            r.paid_until = Some(period_end.map(str::to_string).unwrap_or_else(|| fmt(now)));
            r.checkout_pending = false;
            true
        }
        RelayState::Included => {
            r.state = RelayState::Grace;
            r.grace_until = Some(fmt(now + Duration::days(GRACE_DAYS)));
            r.ended_at = Some(fmt(now));
            true
        }
        _ if r.checkout_pending => {
            r.checkout_pending = false;
            true
        }
        _ => false,
    })
    .await
}

/// The install left hybrid or turned off every billed part (8.6): the same
/// as its team stopping paying; an install nobody pays for just ends.
pub async fn install_left(
    t: &dyn Table,
    install: &str,
    now: DateTime<Utc>,
) -> Result<(), StoreError> {
    update(t, install, now, |r| match r.state {
        RelayState::FreeMonth | RelayState::Grace | RelayState::Stopped => {
            r.ended_at = Some(fmt(now));
            true
        }
        _ => false,
    })
    .await?;
    Ok(())
}

// ── A relay-only subscription left unpaid (day 44) ───────────────────────

/// Whether `team` pays for installs with no Team item (a Free team paying
/// for the relay) on a subscription that is still live.
pub fn relay_only(team: &BillingRow) -> bool {
    team.team_item_id.is_none()
        && team.relay_item_id.is_some()
        && team.stripe_subscription_id.is_some()
        && !matches!(
            team.subscription_status.as_deref(),
            Some("canceled" | "incomplete_expired") | None
        )
}

/// Since when a relay-only subscription has gone unpaid: the earliest
/// `past_due_since` of the installs it pays for (written by the relay
/// sweep when the subscription went past due).
pub async fn unpaid_since(t: &dyn Table, team: &str) -> Option<DateTime<Utc>> {
    team_installs(t, team)
        .await
        .ok()?
        .iter()
        .filter(|r| r.state == RelayState::PastDue)
        .filter_map(|r| r.past_due_since.as_deref().and_then(parse_time))
        .min()
}

/// Day 44 for a relay-only subscription (spec 8.5, 11.3 T13): unpaid for
/// [`RELAY_UNPAID_DAYS`], so its open and draft invoices are voided and it
/// is canceled, as a Team team's is; its installs then get their grace.
pub fn relay_only_cancel_due(
    team: &BillingRow,
    unpaid_since: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> bool {
    relay_only(team)
        && matches!(
            team.subscription_status.as_deref(),
            Some("past_due" | "unpaid")
        )
        && unpaid_since.is_some_and(|s| now >= s + Duration::days(RELAY_UNPAID_DAYS))
}

// ── The daily sweep's relay part ─────────────────────────────────────────

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RelaySweep {
    pub rows: usize,
    pub moved: usize,
    pub errors: usize,
}

/// Writes down the time-based moves (free month over, grace over, a
/// removed install's period over), sends `relay_billing_needed` from day
/// 23 of the free month, settles pending checkouts, and follows relay-only
/// subscriptions (a Free team paying for installs): unpaid moves its
/// installs to `past_due`, canceled to grace.
pub async fn sweep(t: &dyn Table, fx: &dyn BillingEffects, now: DateTime<Utc>) -> RelaySweep {
    let mut out = RelaySweep::default();
    // Nothing moves before go-live: no row stops while billing is off.
    match store::get_flags(t).await {
        Ok(f) if f.enforced => {}
        Ok(_) => return out,
        Err(e) => {
            tracing::error!(error = %e, "relay sweep could not read the flags");
            out.errors += 1;
            return out;
        }
    }
    let items = match t.scan_sk(RELAYBILL_SK).await {
        Ok(i) => i,
        Err(e) => {
            tracing::error!(error = %e, "relay sweep could not list rows");
            out.errors += 1;
            return out;
        }
    };
    for item in items {
        let Ok(row) = RelayBill::from_item(&item) else {
            out.errors += 1;
            continue;
        };
        out.rows += 1;
        let install = row.install().to_string();
        if row.state == RelayState::FreeMonth {
            let day23 = row
                .free_until
                .as_deref()
                .and_then(parse_time)
                .map(|t| t - Duration::days(BILLING_NEEDED_DAYS_LEFT));
            if day23.is_some_and(|d| now >= d)
                && effective_state(&row, now) == RelayState::FreeMonth
            {
                notify(
                    t,
                    fx,
                    &row,
                    Template::RelayBillingNeeded,
                    row.free_until.as_deref().unwrap_or(""),
                )
                .await;
            }
        }
        let mut target = effective_state(&row, now);
        if row.checkout_pending {
            if settle_checkout(t, fx, &install, now).await.is_err() {
                out.errors += 1;
            }
            continue;
        }
        // A Free team's relay-only subscription.
        if matches!(row.state, RelayState::Paid | RelayState::PastDue) && row.paid_until.is_none() {
            if let Some(team) = row.billing_team.as_deref() {
                if let Ok(Some(tr)) = store::get_row(t, team).await {
                    if !team_includes(tr.state) && tr.team_item_id.is_none() {
                        let unpaid_long = row.state == RelayState::PastDue
                            && row
                                .past_due_since
                                .as_deref()
                                .and_then(parse_time)
                                .is_some_and(|s| now >= s + Duration::days(RELAY_UNPAID_DAYS));
                        target = match tr.subscription_status.as_deref() {
                            Some("past_due" | "unpaid") if unpaid_long => RelayState::Grace,
                            Some("past_due" | "unpaid") => RelayState::PastDue,
                            Some("canceled" | "incomplete_expired") | None => RelayState::Grace,
                            _ => RelayState::Paid,
                        };
                    }
                }
            }
        }
        // A removed install's period ended: grace from then (Paid), or the
        // end (Ended).
        let res = if target != row.state {
            let r = match (row.state, target) {
                (RelayState::Paid, RelayState::Grace) if row.paid_until.is_some() => {
                    let from = row.paid_until.clone().unwrap_or_default();
                    update(t, &install, now, |r| {
                        r.state = RelayState::Grace;
                        r.grace_until =
                            parse_time(&from).map(|f| fmt(f + Duration::days(GRACE_DAYS)));
                        r.paid_until = None;
                        true
                    })
                    .await
                }
                (RelayState::PastDue, RelayState::Paid) => {
                    update(t, &install, now, |r| {
                        r.state = RelayState::Paid;
                        r.past_due_since = None;
                        true
                    })
                    .await
                }
                _ => set_state(t, fx, &install, target, now).await,
            };
            if r.is_ok() {
                out.moved += 1;
            }
            r.map(|_| ())
        } else {
            Ok(())
        };
        if res.is_err() {
            out.errors += 1;
        }
    }
    out
}

#[cfg(test)]
#[path = "tests/relay_tests.rs"]
mod tests;
