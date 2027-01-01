//! Where local runs are kept, and the conditional writes that make the
//! lease a fence.
//!
//! Settings table, under the team's key unless said otherwise:
//! - `RUNNER#<device>`: a machine (its person, name, state, refresh token
//!   hash, last heartbeat). `pk = RUNNER#<device>, sk = RUNNER` points a
//!   device id at its team (for token refresh).
//! - `pk = RUNNER_ENROL#<request>, sk = RUNNER_ENROL`: a consent request
//!   waiting for the person (10 minutes).
//! - `LOCAL_PERSON#<user>`: the person's settings.
//! - `LOCAL_WORK#<user>#<run>`: a round waiting for, offered to or held by
//!   one of the person's machines. Gone when the round ends there.
//!
//! Runs table, on the run record: `executor`, `route_reason`,
//! `local_state`, the lease (`lease_epoch`, `lease_holder`, `lease_until`),
//! the round (`local_round`, `local_round_kind`), the progress fence
//! (`local_seq`, `local_diff_hash`), `local_base_sha`, the machine
//! (`runner_device`, `runner_person`, `runner_person_name`,
//! `runner_machine`), `local_fallback_at`, `local_resets_at`, `local_gate`,
//! `local_trust`, `local_rounds`, and evidence: `local_evidence` (each
//! round's digest), `local_ev_n` (bumped by each post), `local_differs`,
//! `local_repro_rerun`.
//!
//! Events table: progress summaries under the run (`run_events`), sort key
//! `LOCAL#<round>#<seq>`.
//!
//! Bucket: `local-runs/<team>/<run>/<round>/brief.json` (what a round works
//! from), `.../upload.json` (the gate's accepted commits) and
//! `.../evidence.json` (the round's typed evidence).

use std::collections::HashMap;

use aws_sdk_dynamodb::types::{AttributeValue, ReturnValue};
use aws_sdk_dynamodb::Client;
use serde::{Deserialize, Serialize};

use super::lease::{Lease, FENCE_CONDITION};
use runner_api::machines::{Executor, LocalState, RouteReason};
use runner_api::poll::PollRequest;
use runner_api::run::RoundKind;

type Item = HashMap<String, AttributeValue>;

pub const RUNNER_PREFIX: &str = "RUNNER#";
pub const ENROL_PREFIX: &str = "RUNNER_ENROL#";
pub const PERSON_PREFIX: &str = "LOCAL_PERSON#";
pub const WORK_PREFIX: &str = "LOCAL_WORK#";
/// Who may change which round of a run is open ([`Tables::lock_rounds`]).
const ROUNDS_LOCK: &str = "LOCAL_ROUNDS#";
pub const EVENT_PREFIX: &str = "LOCAL#";

/// The tables and bucket local runs use.
#[derive(Clone)]
pub struct Tables {
    pub dynamo: Client,
    pub s3: aws_sdk_s3::Client,
    pub settings: String,
    /// The users table: the team's members (`crate::identity`).
    pub users: String,
    pub runs: String,
    pub events: String,
    pub bucket: String,
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}
fn n(v: impl ToString) -> AttributeValue {
    AttributeValue::N(v.to_string())
}
fn gs(i: &Item, k: &str) -> String {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}
fn gn(i: &Item, k: &str) -> i64 {
    i.get(k)
        .and_then(|v| v.as_n().ok())
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}
fn err(e: impl std::fmt::Display) -> String {
    e.to_string()
}
/// The condition of a write that never moves a run its person took over
/// (`:taken` is [`TAKEN`]).
pub const NOT_TAKEN: &str = "(attribute_not_exists(local_state) OR local_state <> :taken)";
/// The condition of a write that never ends a run while a machine has a round
/// of it, or is to get one (the values are [`no_machine_values`]). The same as
/// [`RunRecord::is_with_a_machine`].
pub const NO_MACHINE: &str = "(attribute_not_exists(executor) OR executor <> :local OR attribute_not_exists(local_state) OR local_state IN (:none, :pushed, :moved))";
/// The values of [`NO_MACHINE`].
pub fn no_machine_values() -> [(&'static str, AttributeValue); 4] {
    [
        (":local", s(executor_str(Executor::Local))),
        (":none", s("")),
        (":pushed", s(state_str(LocalState::Pushed))),
        (":moved", s(state_str(LocalState::MovedToCloud))),
    ]
}
/// The condition of a write that offers a round: no finished work of the
/// machine that has the run is on its way to the branch ([`super::landing`]).
const NOTHING_LANDS: &str = "(attribute_not_exists(local_landing) OR local_landing = :none OR attribute_not_exists(local_landing_epoch) OR local_landing_epoch <> lease_epoch)";
/// The same place in a write that may go past one.
const ANY_LANDING: &str = "attribute_exists(run_id)";
/// The state of a run its person took over, as stored.
pub const TAKEN: &str = "taken_over";

/// Whether a person has a run now: they took it over or started it as
/// theirs and didn't give it back, and nobody ended, merged or replaced it
/// since. Such a run holds its ticket ([`crate::one_run::Holder::live`]).
pub fn with_person(status: &str, local_state: &str) -> bool {
    use crate::run_status::{ARCHIVED, CANCELLED, CLOSED, MERGED, RETRIED};
    local_state == TAKEN && ![CANCELLED, CLOSED, MERGED, RETRIED, ARCHIVED].contains(&status)
}

/// The `:taken` of [`NOT_TAKEN`] for a write that starts a run in `status`
/// again: its person's run is theirs, and one that was closed or cancelled
/// while they had it is nobody's.
pub fn taken_in(status: &str) -> &'static str {
    match with_person(status, TAKEN) {
        true => TAKEN,
        false => "-",
    }
}

/// How long after its time is up a wait still counts: the move to the cloud
/// is on its way.
const LATE_MOVE_SECS: i64 = 10 * 60;

/// How long a run waits for a person when nothing moves it on before
/// (`LOCAL_PERSON_WAIT_HOURS` in `lambda/stuck-run-cleanup`, which ends it).
pub const PERSON_WAIT_SECS: i64 = 72 * 3600;

/// The field of [`RunRecord::wait_ended`].
pub const WAIT_ENDED: &str = "local_wait_ended";
/// The field of [`RunRecord::ended_round`].
pub const ENDED_ROUND: &str = "local_ended_round";
/// When the run's `local_checkpoint` was sent (Unix seconds), and the name of
/// the machine that did.
pub const SENT_AT: &str = "local_sent_at";
pub const SENT_MACHINE: &str = "local_sent_machine";
/// The `local_checkpoint` that the cloud went on from: no machine goes on from
/// it any more.
pub const WORK_WENT: &str = "local_work_went";
/// The `local_checkpoint` that the round a machine claimed goes on from.
pub const GOES_ON_FROM: &str = "local_goes_on_from";
/// The work sent before which the claimed round began without, until its
/// machine sends some or the round ends.
pub const BEGAN_WITHOUT: &str = "local_began_without";
/// When a machine kept the changes that were never sent which the run named
/// last (Unix seconds).
const KEPT_SAID: &str = "local_kept_said";

/// The field of [`RunRecord::interrupted_at`].
pub const INTERRUPTED_AT: &str = "local_interrupted_at";

/// What a run on a person's machine waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Wait {
    /// A machine that takes it.
    Machine,
    /// The person's Claude plan to reset.
    PlanReset,
    /// The person to start it, also after they interrupted it.
    Start,
    /// The person, in the session they interrupted.
    Interrupted,
    /// The person to keep or drop files.
    Files,
}

impl Wait {
    fn of(state: &str) -> Option<Wait> {
        use LocalState as L;
        let of = [
            (L::Queued, Wait::Machine),
            (L::Offered, Wait::Machine),
            (L::WaitingForMachine, Wait::Machine),
            (L::Limit, Wait::PlanReset),
            (L::AwaitingStart, Wait::Start),
            (L::Interrupted, Wait::Interrupted),
            (L::HeldFiles, Wait::Files),
        ];
        of.into_iter()
            .find(|(s, _)| state == state_str(*s))
            .map(|(_, w)| w)
    }

    /// As a sentence.
    pub fn said(self) -> &'static str {
        match self {
            Wait::Machine => "It waits for a machine.",
            Wait::PlanReset => "It waits for its person's Claude plan to reset.",
            Wait::Start => "It waits for its person to start it.",
            Wait::Interrupted => "Its person interrupted it, and it waits for them.",
            Wait::Files => "It waits for its person to keep or drop files.",
        }
    }
}

/// What the run `item` waits for, while the time it may wait isn't over.
pub fn waits_for(item: &Item, now: i64) -> Option<Wait> {
    Wait::of(&gs(item, "local_state")).filter(|_| waits_until(item) > now)
}

/// Until when the run `item` counts as alive though nothing changes on it
/// (Unix seconds): it waits, or a machine works on it. 0 for any other run.
///
/// Each wait ends: at its time the worker moves the run to the cloud
/// (`LocalTick`), and one without a time is ended by the stuck-run sweep.
pub fn waits_until(item: &Item) -> i64 {
    use LocalState as L;
    let state = gs(item, "local_state");
    let is = |of: &[L]| of.iter().any(|s| state == state_str(*s));
    let to_cloud = gn(item, "local_fallback_at");
    let person = || {
        chrono::DateTime::parse_from_rfc3339(&gs(item, "updated_at"))
            .map_or(0, |t| t.timestamp() + PERSON_WAIT_SECS)
    };
    if is(&[
        L::Queued,
        L::Offered,
        L::WaitingForMachine,
        L::AwaitingStart,
        L::Limit,
    ]) {
        return match to_cloud {
            0 => person(),
            at => at + LATE_MOVE_SECS,
        };
    }
    // A machine holds these while it is there. Once it is quiet, the worker
    // writes down when the cloud takes the run.
    let leased = [
        L::Running,
        L::Uploading,
        L::Checking,
        L::Interrupted,
        L::NeedsAnswer,
        L::HeldFiles,
    ];
    if is(&leased) {
        return match gn(item, "lease_until") {
            0 if is(&[L::HeldFiles]) => person(),
            0 => 0,
            lease => lease.max(to_cloud) + LATE_MOVE_SECS,
        };
    }
    0
}

/// How long the team waits for a machine that went quiet before the cloud
/// takes its run, in seconds.
pub fn lapse_wait_secs(p: &runner_api::policy::LocalRunsPolicy) -> i64 {
    match p.wait_minutes() {
        Some(m) => i64::from(m) * 60,
        None => i64::from(p.max_hold_hours.max(1)) * 3600,
    }
}

/// Hours since the run `item` last changed, to tell a run that died from one
/// that works. One that waits, or that a machine works on, isn't idle
/// ([`waits_until`]).
pub fn idle_hours(
    item: &HashMap<String, AttributeValue>,
    now: chrono::DateTime<chrono::Utc>,
) -> i64 {
    idle_since(&gs(item, "updated_at"), waits_until(item), now)
}

/// [`idle_hours`] of a run that changed at `updated_at` and counts as alive
/// until `waits_until`.
pub fn idle_since(updated_at: &str, waits_until: i64, now: chrono::DateTime<chrono::Utc>) -> i64 {
    if waits_until > now.timestamp() {
        return 0;
    }
    chrono::DateTime::parse_from_rfc3339(updated_at)
        .map_or(i64::MAX, |t| now.signed_duration_since(t).num_hours())
}

/// The person who has the run `item` now, as a page names them.
pub fn person_of(item: &HashMap<String, AttributeValue>) -> Option<String> {
    let text = |k: &str| {
        let v = item.get(k).and_then(|v| v.as_s().ok());
        v.map(String::as_str).unwrap_or_default()
    };
    with_person(text("status"), text("local_state")).then(|| match text("runner_person_name") {
        "" => "Somebody on the team".to_string(),
        name => name.to_string(),
    })
}

/// Why nothing goes on with a run its person took over, in words for the
/// page and the chats; `None` when nobody has it.
pub fn person_has(item: &HashMap<String, AttributeValue>) -> Option<String> {
    let who = person_of(item)?;
    Some(format!(
        "{who} took this run over and works on it now. It goes on when they give it back."
    ))
}

fn failed_condition<E: std::fmt::Debug>(e: &aws_sdk_dynamodb::error::SdkError<E>) -> bool {
    format!("{e:?}").contains("ConditionalCheckFailed")
}

/// A write that may lose a race.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Write {
    Done,
    /// The condition didn't hold (the lease moved, the offer is gone).
    Refused,
}

// ── Machines ────────────────────────────────────────────────────────────

/// A refresh token that was replaced, by hash. The gateway's
/// `local_runs/signin.rs` decides what one of them coming back means.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Replaced {
    pub hash: String,
    /// The hash of the token given out in its place; empty when this one
    /// never reached the machine.
    pub by: String,
    /// Epoch seconds it was replaced.
    pub at: i64,
    /// Epoch seconds it would have lasted to.
    pub until: i64,
    /// It was already good for a second token, because the first never
    /// arrived.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub again: bool,
}

/// A machine.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Device {
    pub device_id: String,
    pub team_id: String,
    pub person_id: String,
    pub person_name: String,
    pub machine_name: String,
    pub os: runner_api::Os,
    pub os_user: String,
    pub arch: String,
    pub created_at: String,
    /// `active` or `removed`.
    pub state: String,
    pub removed_reason: String,
    /// Paused from the dashboard.
    pub paused: bool,
    /// Epoch seconds the person last opened its page.
    #[serde(default)]
    pub looked_at: i64,
    /// Runs its person asked to open that it named no copy of, as the
    /// gateway writes them ([`Tables::swap_open_asks`]).
    #[serde(default)]
    pub open_asks: String,
    pub refresh_hash: String,
    /// Epoch seconds the refresh token lasts to (7 days from last use).
    pub refresh_until: i64,
    /// Which refresh token has been used (the start of its hash); empty
    /// while the current one hasn't.
    #[serde(default)]
    pub refresh_used: String,
    /// The tokens replaced lately, oldest first.
    #[serde(default)]
    pub refresh_replaced: Vec<Replaced>,
    /// Epoch seconds of the last heartbeat.
    pub last_seen: i64,
    /// The last heartbeat as sent.
    pub beat: Option<PollRequest>,
    #[serde(default)]
    pub session: ConsentSession,
}

/// How the person was signed in when they allowed the machine: the
/// machine's calls get the same member checks a session of theirs gets
/// (sessions ended after `since`, their Okta or Microsoft link).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ConsentSession {
    /// Epoch seconds of the consent.
    #[serde(default)]
    pub since: u64,
    #[serde(default)]
    pub via_okta: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub okta_sub: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entra: Option<String>,
}

impl Device {
    pub fn active(&self) -> bool {
        self.state == "active"
    }

    pub(crate) fn from_item(i: &Item) -> Option<Self> {
        let mut d: Device = serde_json::from_str(&gs(i, "data")).ok()?;
        d.state = gs(i, "state");
        d.paused = i
            .get("paused")
            .and_then(|v| v.as_bool().ok())
            .copied()
            .unwrap_or(false);
        d.looked_at = gn(i, "looked_at");
        d.open_asks = gs(i, "open_asks");
        d.refresh_hash = gs(i, "refresh_hash");
        d.refresh_until = gn(i, "refresh_until");
        d.refresh_used = gs(i, "refresh_used");
        d.refresh_replaced = serde_json::from_str(&gs(i, "refresh_replaced")).unwrap_or_default();
        d.removed_reason = gs(i, "removed_reason");
        d.last_seen = gn(i, "last_seen");
        d.beat = serde_json::from_str(&gs(i, "beat")).ok();
        Some(d)
    }

    /// The rounds coming to this machine that its last beat doesn't count
    /// yet: offers open for it, and rounds it took since. The free places it
    /// reports are without every round it holds already.
    pub fn to_come(&self, works: &[Work], now: i64) -> u32 {
        let held = self.beat.as_ref().map_or(&[][..], |b| &b.held);
        let comes = |w: &&Work| match w.state.as_str() {
            "claimed" => {
                w.device == self.device_id
                    && !held
                        .iter()
                        .any(|h| h.run_id == w.run_id && h.round == w.round)
            }
            "offered" => w.offer_device == self.device_id && w.offer_until >= now,
            _ => false,
        };
        works.iter().filter(comes).count() as u32
    }

    /// As the router sees it, with `busy` rounds to come
    /// ([`Device::to_come`]).
    pub fn for_route(&self, busy: u32) -> super::route::Machine {
        let beat = self.beat.clone().unwrap_or_default();
        super::route::Machine {
            device_id: self.device_id.clone(),
            last_seen: self.last_seen,
            readiness: beat.readiness.clone(),
            ready_repos: beat
                .repos
                .iter()
                .filter(|r| r.ready)
                .map(|r| r.repo.to_ascii_lowercase())
                .collect(),
            unready_repos: beat
                .repos
                .iter()
                .filter(|r| !r.ready)
                .map(|r| r.repo.to_ascii_lowercase())
                .collect(),
            free_slots: beat.free_slots,
            paused: self.paused || beat.paused,
            removed: !self.active(),
            claude_version: beat.claude.version.clone(),
            runner_version: beat.runner_version.clone(),
            auth: beat.claude.auth,
            busy,
            working: working(&beat),
        }
    }
}

/// The rounds a machine works on, by its beat. One its person interrupted
/// waits for them and takes no place.
pub fn working(beat: &PollRequest) -> u32 {
    beat.held.iter().filter(|h| !h.interrupted).count() as u32
}

impl Tables {
    /// Save a new machine and its team pointer.
    pub async fn put_device(&self, d: &Device) -> Result<(), String> {
        let mut base = d.clone();
        base.beat = None;
        let data = serde_json::to_string(&base).map_err(err)?;
        self.dynamo
            .put_item()
            .table_name(&self.settings)
            .item("pk", s(&d.team_id))
            .item("sk", s(&format!("{RUNNER_PREFIX}{}", d.device_id)))
            .item("record_type", s("runner"))
            .item("data", s(&data))
            .item("state", s(&d.state))
            .item("paused", AttributeValue::Bool(d.paused))
            .item("person_id", s(&d.person_id))
            .item("refresh_hash", s(&d.refresh_hash))
            .item("refresh_until", n(d.refresh_until))
            .item("last_seen", n(d.last_seen))
            .condition_expression("attribute_not_exists(pk)")
            .send()
            .await
            .map_err(err)?;
        self.dynamo
            .put_item()
            .table_name(&self.settings)
            .item("pk", s(&format!("{RUNNER_PREFIX}{}", d.device_id)))
            .item("sk", s("RUNNER"))
            .item("team_id", s(&d.team_id))
            .send()
            .await
            .map_err(err)?;
        Ok(())
    }

    pub async fn device(&self, team: &str, device: &str) -> Result<Option<Device>, String> {
        let r = self
            .dynamo
            .get_item()
            .table_name(&self.settings)
            .key("pk", s(team))
            .key("sk", s(&format!("{RUNNER_PREFIX}{device}")))
            .consistent_read(true)
            .send()
            .await
            .map_err(err)?;
        Ok(r.item().and_then(Device::from_item))
    }

    /// The team a device belongs to.
    pub async fn device_team(&self, device: &str) -> Result<Option<String>, String> {
        let r = self
            .dynamo
            .get_item()
            .table_name(&self.settings)
            .key("pk", s(&format!("{RUNNER_PREFIX}{device}")))
            .key("sk", s("RUNNER"))
            .send()
            .await
            .map_err(err)?;
        Ok(r.item().map(|i| gs(i, "team_id")).filter(|t| !t.is_empty()))
    }

    /// Every machine of the team (removed ones included).
    pub async fn devices(&self, team: &str) -> Result<Vec<Device>, String> {
        Ok(self
            .query_prefix(&self.settings, team, RUNNER_PREFIX)
            .await?
            .iter()
            .filter_map(Device::from_item)
            .collect())
    }

    /// A heartbeat: only while the machine is active.
    pub async fn beat(
        &self,
        team: &str,
        device: &str,
        beat: &PollRequest,
        now: i64,
    ) -> Result<Write, String> {
        let data = serde_json::to_string(beat).map_err(err)?;
        let r = self
            .dynamo
            .update_item()
            .table_name(&self.settings)
            .key("pk", s(team))
            .key("sk", s(&format!("{RUNNER_PREFIX}{device}")))
            .update_expression("SET beat = :b, last_seen = :t")
            .condition_expression("#st = :active")
            .expression_attribute_names("#st", "state")
            .expression_attribute_values(":b", s(&data))
            .expression_attribute_values(":t", n(now))
            .expression_attribute_values(":active", s("active"))
            .send()
            .await;
        cond(r)
    }

    /// Swap the refresh token: only from the one that was read, while
    /// active. `unused`: only while nobody has used that one either.
    #[allow(clippy::too_many_arguments)]
    pub async fn rotate_refresh(
        &self,
        team: &str,
        device: &str,
        old_hash: &str,
        new_hash: &str,
        until: i64,
        replaced: &[Replaced],
        unused: bool,
    ) -> Result<Write, String> {
        let list = serde_json::to_string(replaced).map_err(err)?;
        let q = self
            .dynamo
            .update_item()
            .table_name(&self.settings)
            .key("pk", s(team))
            .key("sk", s(&format!("{RUNNER_PREFIX}{device}")))
            .update_expression(
                "SET refresh_hash = :new, refresh_until = :u, refresh_used = :none, refresh_replaced = :l",
            )
            .condition_expression(if unused {
                "#st = :active AND refresh_hash = :old AND refresh_used = :none"
            } else {
                "#st = :active AND refresh_hash = :old"
            })
            .expression_attribute_names("#st", "state")
            .expression_attribute_values(":new", s(new_hash))
            .expression_attribute_values(":old", s(old_hash))
            .expression_attribute_values(":u", n(until))
            .expression_attribute_values(":l", s(&list))
            .expression_attribute_values(":none", s(""))
            .expression_attribute_values(":active", s("active"));
        cond(q.send().await)
    }

    /// Note that the current refresh token is in use: `Refused` when it
    /// isn't the current one any more.
    pub async fn refresh_in_use(
        &self,
        team: &str,
        device: &str,
        hash: &str,
        mark: &str,
    ) -> Result<Write, String> {
        let r = self
            .dynamo
            .update_item()
            .table_name(&self.settings)
            .key("pk", s(team))
            .key("sk", s(&format!("{RUNNER_PREFIX}{device}")))
            .update_expression("SET refresh_used = :m")
            .condition_expression("#st = :active AND refresh_hash = :h")
            .expression_attribute_names("#st", "state")
            .expression_attribute_values(":m", s(mark))
            .expression_attribute_values(":h", s(hash))
            .expression_attribute_values(":active", s("active"))
            .send()
            .await;
        cond(r)
    }

    /// Remove a machine: it can never call again, and its next contact
    /// answers a wipe.
    pub async fn remove_device(
        &self,
        team: &str,
        device: &str,
        reason: &str,
    ) -> Result<(), String> {
        self.dynamo
            .update_item()
            .table_name(&self.settings)
            .key("pk", s(team))
            .key("sk", s(&format!("{RUNNER_PREFIX}{device}")))
            .update_expression(
                "SET #st = :removed, removed_reason = :r, refresh_hash = :none REMOVE beat",
            )
            .condition_expression("attribute_exists(pk)")
            .expression_attribute_names("#st", "state")
            .expression_attribute_values(":removed", s("removed"))
            .expression_attribute_values(":r", s(reason))
            .expression_attribute_values(":none", s(""))
            .send()
            .await
            .map(|_| ())
            .map_err(err)
    }

    /// The machine's owner opened its page.
    pub async fn device_looked_at(
        &self,
        team: &str,
        device: &str,
        at: i64,
    ) -> Result<Write, String> {
        let r = self
            .dynamo
            .update_item()
            .table_name(&self.settings)
            .key("pk", s(team))
            .key("sk", s(&format!("{RUNNER_PREFIX}{device}")))
            .update_expression("SET looked_at = :at")
            .condition_expression("#st = :active")
            .expression_attribute_names("#st", "state")
            .expression_attribute_values(":at", n(at))
            .expression_attribute_values(":active", s("active"))
            .send()
            .await;
        cond(r)
    }

    /// Replaces the machine's open asks only while they are still `was`: two
    /// presses at once keep both, and each is told once.
    pub async fn swap_open_asks(
        &self,
        team: &str,
        device: &str,
        was: &str,
        now: &str,
    ) -> Result<Write, String> {
        let is = match was {
            "" => "#st = :active AND (attribute_not_exists(open_asks) OR open_asks = :was)",
            _ => "#st = :active AND open_asks = :was",
        };
        let r = self
            .dynamo
            .update_item()
            .table_name(&self.settings)
            .key("pk", s(team))
            .key("sk", s(&format!("{RUNNER_PREFIX}{device}")))
            .update_expression("SET open_asks = :now")
            .condition_expression(is)
            .expression_attribute_names("#st", "state")
            .expression_attribute_values(":was", s(was))
            .expression_attribute_values(":now", s(now))
            .expression_attribute_values(":active", s("active"))
            .send()
            .await;
        cond(r)
    }

    pub async fn set_device_paused(
        &self,
        team: &str,
        device: &str,
        paused: bool,
    ) -> Result<Write, String> {
        let r = self
            .dynamo
            .update_item()
            .table_name(&self.settings)
            .key("pk", s(team))
            .key("sk", s(&format!("{RUNNER_PREFIX}{device}")))
            .update_expression("SET paused = :p")
            .condition_expression("#st = :active")
            .expression_attribute_names("#st", "state")
            .expression_attribute_values(":p", AttributeValue::Bool(paused))
            .expression_attribute_values(":active", s("active"))
            .send()
            .await;
        cond(r)
    }

    // ── Consent requests ────────────────────────────────────────────────

    pub async fn put_enrol(&self, e: &Enrol) -> Result<(), String> {
        let data = serde_json::to_string(e).map_err(err)?;
        self.dynamo
            .put_item()
            .table_name(&self.settings)
            .item("pk", s(&format!("{ENROL_PREFIX}{}", e.request_id)))
            .item("sk", s("RUNNER_ENROL"))
            .item("data", s(&data))
            .item("state", s(&e.state))
            .item("ttl", n(e.expires + 3600))
            .condition_expression("attribute_not_exists(pk)")
            .send()
            .await
            .map(|_| ())
            .map_err(err)
    }

    pub async fn enrol(&self, request_id: &str) -> Result<Option<Enrol>, String> {
        let r = self
            .dynamo
            .get_item()
            .table_name(&self.settings)
            .key("pk", s(&format!("{ENROL_PREFIX}{request_id}")))
            .key("sk", s("RUNNER_ENROL"))
            .consistent_read(true)
            .send()
            .await
            .map_err(err)?;
        Ok(r.item().and_then(|i| {
            let mut e: Enrol = serde_json::from_str(&gs(i, "data")).ok()?;
            e.state = gs(i, "state");
            Some(e)
        }))
    }

    /// Move a request from `from` to its new state (data replaced), once.
    pub async fn update_enrol(&self, e: &Enrol, from: &str) -> Result<Write, String> {
        let data = serde_json::to_string(e).map_err(err)?;
        let r = self
            .dynamo
            .update_item()
            .table_name(&self.settings)
            .key("pk", s(&format!("{ENROL_PREFIX}{}", e.request_id)))
            .key("sk", s("RUNNER_ENROL"))
            .update_expression("SET #st = :to, #d = :data")
            .condition_expression("#st = :from")
            .expression_attribute_names("#st", "state")
            .expression_attribute_names("#d", "data")
            .expression_attribute_values(":to", s(&e.state))
            .expression_attribute_values(":from", s(from))
            .expression_attribute_values(":data", s(&data))
            .send()
            .await;
        cond(r)
    }

    // ── The person's settings ───────────────────────────────────────────

    pub async fn settings_of(
        &self,
        team: &str,
        person: &str,
    ) -> Result<runner_api::machines::PersonSettings, String> {
        let r = self
            .dynamo
            .get_item()
            .table_name(&self.settings)
            .key("pk", s(team))
            .key("sk", s(&format!("{PERSON_PREFIX}{person}")))
            .send()
            .await
            .map_err(err)?;
        settings_from(r.item())
    }

    /// Save, only over the version read (`expect`); the saved one is
    /// `expect + 1`.
    pub async fn save_settings(
        &self,
        team: &str,
        person: &str,
        set: &runner_api::machines::PersonSettings,
        expect: u64,
    ) -> Result<Write, String> {
        let mut v = set.clone();
        v.version = expect + 1;
        // Saved under today's defaults: a `false` from now on is a choice.
        v.defaults = runner_api::policy::DEFAULTS;
        let data = serde_json::to_string(&v).map_err(err)?;
        let mut q = self
            .dynamo
            .put_item()
            .table_name(&self.settings)
            .item("pk", s(team))
            .item("sk", s(&format!("{PERSON_PREFIX}{person}")))
            .item("data", s(&data))
            .item("version", n(v.version));
        q = if expect == 0 {
            q.condition_expression("attribute_not_exists(pk) OR version = :v")
                .expression_attribute_values(":v", n(0))
        } else {
            q.condition_expression("version = :v")
                .expression_attribute_values(":v", n(expect))
        };
        cond(q.send().await)
    }

    // ── Work waiting for a person's machine ─────────────────────────────

    pub async fn put_work(&self, w: &Work) -> Result<(), String> {
        let data = serde_json::to_string(w).map_err(err)?;
        self.dynamo
            .put_item()
            .table_name(&self.settings)
            .item("pk", s(&w.team_id))
            .item("sk", s(&w.key()))
            .item("data", s(&data))
            .item("offer_id", s(&w.offer_id))
            .item("offer_device", s(&w.offer_device))
            .item("offer_until", n(w.offer_until))
            .item("work_state", s(&w.state))
            .send()
            .await
            .map(|_| ())
            .map_err(err)
    }

    /// [`Tables::put_work`] for a round read before with something added to
    /// it: refused when the round was offered, taken or removed since.
    pub async fn renew_work(&self, w: &Work) -> Result<Write, String> {
        self.put_work_if(w, "#d = :was", &w.raw).await
    }

    /// [`Tables::put_work`] for a new round in the place of `there`, the one
    /// read before it was made: refused when another stands there now.
    pub async fn replace_work(&self, w: &Work, there: Option<&Work>) -> Result<Write, String> {
        let was = there.map(|t| t.raw.as_str()).unwrap_or_default();
        self.put_work_if(w, "attribute_not_exists(pk) OR #d = :was", was)
            .await
    }

    async fn put_work_if(&self, w: &Work, cond_is: &str, was: &str) -> Result<Write, String> {
        let data = serde_json::to_string(w).map_err(err)?;
        let q = self
            .dynamo
            .put_item()
            .table_name(&self.settings)
            .item("pk", s(&w.team_id))
            .item("sk", s(&w.key()))
            .item("data", s(&data))
            .item("offer_id", s(&w.offer_id))
            .item("offer_device", s(&w.offer_device))
            .item("offer_until", n(w.offer_until))
            .item("work_state", s(&w.state))
            .condition_expression(cond_is)
            .expression_attribute_names("#d", "data")
            .expression_attribute_values(":was", s(was));
        cond(q.send().await)
    }

    /// Moves the round `w` from its person's queue to its run, which ended
    /// with it ([`RunRecord::ended_round`]). A run that went on since doesn't
    /// take it, and a round that took its place stays.
    pub async fn end_work(&self, w: &Work) -> Result<Write, String> {
        let data = serde_json::to_string(w).map_err(err)?;
        let q = self
            .dynamo
            .update_item()
            .table_name(&self.runs)
            .key("team_id", s(&w.team_id))
            .key("run_id", s(&w.run_id))
            .update_expression("SET #round = :round")
            .condition_expression("attribute_exists(#ended)")
            .expression_attribute_names("#round", ENDED_ROUND)
            .expression_attribute_names("#ended", WAIT_ENDED)
            .expression_attribute_values(":round", s(&data));
        match cond(q.send().await)? {
            Write::Done => self.drop_work(w).await,
            Write::Refused => Ok(Write::Refused),
        }
    }

    /// The run no longer says that its wait ended, and lets go of what
    /// [`Tables::end_work`] kept on it.
    pub async fn drop_ended(&self, team: &str, run: &str) -> Result<Write, String> {
        let q = self
            .dynamo
            .update_item()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .update_expression("REMOVE #round, #ended")
            .condition_expression("attribute_exists(#round) OR attribute_exists(#ended)")
            .expression_attribute_names("#round", ENDED_ROUND)
            .expression_attribute_names("#ended", WAIT_ENDED);
        cond(q.send().await)
    }

    /// Takes the round `w` off its person's queue, unless another stands
    /// there by now.
    pub async fn drop_work(&self, w: &Work) -> Result<Write, String> {
        let q = self
            .dynamo
            .delete_item()
            .table_name(&self.settings)
            .key("pk", s(&w.team_id))
            .key("sk", s(&w.key()))
            .condition_expression("attribute_not_exists(pk) OR #d = :was")
            .expression_attribute_names("#d", "data")
            .expression_attribute_values(":was", s(&w.raw));
        cond(q.send().await)
    }

    /// Takes the right to change which round of `run` is open, for `secs` at
    /// most: a round's files and its row are several writes. `None` while
    /// somebody else has it.
    pub async fn lock_rounds(
        &self,
        team: &str,
        run: &str,
        now: i64,
        secs: i64,
    ) -> Result<Option<String>, String> {
        let mine = ulid::Ulid::new().to_string();
        let q = self
            .dynamo
            .put_item()
            .table_name(&self.settings)
            .item("pk", s(team))
            .item("sk", s(&format!("{ROUNDS_LOCK}{run}")))
            .item("owner_token", s(&mine))
            .item("ttl", n(now + secs))
            .condition_expression("attribute_not_exists(pk) OR #ttl < :now")
            .expression_attribute_names("#ttl", "ttl")
            .expression_attribute_values(":now", n(now));
        Ok((cond(q.send().await)? == Write::Done).then_some(mine))
    }

    /// Gives back what [`Tables::lock_rounds`] took, unless it ran out and
    /// somebody else has it.
    pub async fn unlock_rounds(&self, team: &str, run: &str, mine: &str) -> Result<Write, String> {
        let q = self
            .dynamo
            .delete_item()
            .table_name(&self.settings)
            .key("pk", s(team))
            .key("sk", s(&format!("{ROUNDS_LOCK}{run}")))
            .condition_expression("owner_token = :mine")
            .expression_attribute_values(":mine", s(mine));
        cond(q.send().await)
    }

    /// The person's waiting, offered and held rounds, oldest first.
    pub async fn works(&self, team: &str, person: &str) -> Result<Vec<Work>, String> {
        let mut v: Vec<Work> = self
            .query_prefix(&self.settings, team, &format!("{WORK_PREFIX}{person}#"))
            .await?
            .iter()
            .filter_map(Work::from_item)
            .collect();
        v.sort_by(|a, b| a.created_at.cmp(&b.created_at));
        Ok(v)
    }

    /// Every waiting round of the team.
    pub async fn team_works(&self, team: &str) -> Result<Vec<Work>, String> {
        Ok(self
            .query_prefix(&self.settings, team, WORK_PREFIX)
            .await?
            .iter()
            .filter_map(Work::from_item)
            .collect())
    }

    pub async fn work(&self, team: &str, person: &str, run: &str) -> Result<Option<Work>, String> {
        let r = self
            .dynamo
            .get_item()
            .table_name(&self.settings)
            .key("pk", s(team))
            .key("sk", s(&format!("{WORK_PREFIX}{person}#{run}")))
            .consistent_read(true)
            .send()
            .await
            .map_err(err)?;
        Ok(r.item().and_then(Work::from_item))
    }

    /// Offer a waiting round to a device, unless a live offer or a claim
    /// stands, or it isn't the round that was read any more.
    pub async fn offer(
        &self,
        w: &Work,
        device: &str,
        offer_id: &str,
        until: i64,
        now: i64,
    ) -> Result<Write, String> {
        let mut next = w.clone();
        next.state = "offered".into();
        next.offer_id = offer_id.to_string();
        next.offer_device = device.to_string();
        next.offer_until = until;
        let data = serde_json::to_string(&next).map_err(err)?;
        let r = self
            .dynamo
            .update_item()
            .table_name(&self.settings)
            .key("pk", s(&w.team_id))
            .key("sk", s(&w.key()))
            .update_expression("SET #d = :d, offer_id = :o, offer_device = :dev, offer_until = :u, work_state = :st")
            .condition_expression(
                "(work_state = :queued OR (work_state = :offered AND offer_until < :now)) AND #d = :was",
            )
            .expression_attribute_names("#d", "data")
            .expression_attribute_values(":was", s(&w.raw))
            .expression_attribute_values(":d", s(&data))
            .expression_attribute_values(":o", s(offer_id))
            .expression_attribute_values(":dev", s(device))
            .expression_attribute_values(":u", n(until))
            .expression_attribute_values(":st", s("offered"))
            .expression_attribute_values(":queued", s("queued"))
            .expression_attribute_values(":offered", s("offered"))
            .expression_attribute_values(":now", n(now))
            .send()
            .await;
        cond(r)
    }

    /// Claim an offer: only the device it was offered to, in time.
    pub async fn take_offer(
        &self,
        w: &Work,
        device: &str,
        offer_id: &str,
        now: i64,
    ) -> Result<Write, String> {
        let mut next = w.clone();
        next.state = "claimed".into();
        next.device = device.to_string();
        // Said for this start only.
        next.begin_again = false;
        let data = serde_json::to_string(&next).map_err(err)?;
        let r = self
            .dynamo
            .update_item()
            .table_name(&self.settings)
            .key("pk", s(&w.team_id))
            .key("sk", s(&w.key()))
            .update_expression("SET #d = :d, work_state = :claimed")
            .condition_expression(
                "work_state = :offered AND offer_id = :o AND offer_device = :dev AND offer_until >= :now AND #d = :was",
            )
            .expression_attribute_names("#d", "data")
            .expression_attribute_values(":was", s(&w.raw))
            .expression_attribute_values(":d", s(&data))
            .expression_attribute_values(":claimed", s("claimed"))
            .expression_attribute_values(":offered", s("offered"))
            .expression_attribute_values(":o", s(offer_id))
            .expression_attribute_values(":dev", s(device))
            .expression_attribute_values(":now", n(now))
            .send()
            .await;
        cond(r)
    }

    pub async fn delete_work(&self, team: &str, person: &str, run: &str) -> Result<(), String> {
        self.dynamo
            .delete_item()
            .table_name(&self.settings)
            .key("pk", s(team))
            .key("sk", s(&format!("{WORK_PREFIX}{person}#{run}")))
            .send()
            .await
            .map(|_| ())
            .map_err(err)
    }

    // ── The run record: route and lease ─────────────────────────────────

    /// A run's local side, from its record.
    pub async fn run_local(&self, team: &str, run: &str) -> Result<Option<RunRecord>, String> {
        let r = self
            .dynamo
            .get_item()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .consistent_read(true)
            .send()
            .await
            .map_err(err)?;
        Ok(r.item().map(RunRecord::from_item))
    }

    /// The member whose Jira identity is Linked to `account`
    /// (`crate::identity`), as `USER#<id>`; `None` when nobody's is.
    pub async fn member_of_jira_account(&self, team: &str, account: &str) -> Option<String> {
        crate::identity::member_of_jira_account(&self.identity(), team, account).await
    }

    /// The member linked to `account` (`USER#<id>`) and whether that link
    /// is Linked (`crate::identity`); a Linked one goes first.
    pub async fn jira_link_of_account(&self, team: &str, account: &str) -> Option<(String, bool)> {
        crate::identity::link_of_account(&self.identity(), team, account).await
    }

    /// Where `crate::identity` reads from.
    pub fn identity(&self) -> crate::identity::Reader<'_> {
        crate::identity::Reader {
            dynamo: &self.dynamo,
            settings: &self.settings,
            users: &self.users,
        }
    }

    /// Record where a run goes and why; an earlier round's give-back is over
    /// with it. Refused while a person has the run, or gave it back with
    /// their work on its branch and it hasn't gone on from there yet (a fix
    /// round the cloud has goes on from its pull request's branch). A round
    /// isn't offered either while finished work is on its way to the branch.
    pub async fn set_route(
        &self,
        team: &str,
        run: &str,
        executor: Executor,
        reason: RouteReason,
        state: Option<LocalState>,
    ) -> Result<(), String> {
        let offers = matches!(
            state,
            Some(LocalState::Queued | LocalState::WaitingForMachine)
        );
        let lands = if offers { NOTHING_LANDS } else { ANY_LANDING };
        self.route(team, run, executor, reason, state, lands).await
    }

    /// Offers the round in which the machine checks the finished work that is
    /// on its way: that work goes along with the round, and comes off the run.
    pub async fn set_route_to_check(
        &self,
        team: &str,
        run: &str,
        reason: RouteReason,
        state: LocalState,
    ) -> Result<(), String> {
        let to = Executor::Local;
        self.route(team, run, to, reason, Some(state), ANY_LANDING)
            .await
    }

    async fn route(
        &self,
        team: &str,
        run: &str,
        executor: Executor,
        reason: RouteReason,
        state: Option<LocalState>,
        lands: &str,
    ) -> Result<(), String> {
        let mut q = self
            .dynamo
            .update_item()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .expression_attribute_values(":x", s(executor_str(executor)))
            .expression_attribute_values(":r", s(reason.as_str()))
            .expression_attribute_values(":taken", s(state_str(LocalState::TakenOver)))
            .expression_attribute_values(":none", s(""))
            .expression_attribute_values(":cloud", s(executor_str(Executor::Cloud)))
            .expression_attribute_values(":running", s(crate::run_status::RUNNING))
            .expression_attribute_values(":awaiting", s(crate::run_status::AWAITING_CI))
            .expression_attribute_values(":f1", s(RoundKind::ReviewFix.as_str()))
            .expression_attribute_values(":f2", s(RoundKind::HumanReview.as_str()))
            .expression_attribute_values(":f3", s(RoundKind::CiFix.as_str()))
            .expression_attribute_values(":f4", s(RoundKind::Conflict.as_str()))
            .expression_attribute_names("#given", super::given::BRANCH)
            .expression_attribute_names("#s", "status")
            .condition_expression(format!(
                "attribute_exists(run_id) AND {NOT_TAKEN} AND (attribute_not_exists(#given) OR #given = :none OR (#s <> :running AND #s <> :awaiting) OR (executor = :cloud AND local_round_kind IN (:f1, :f2, :f3, :f4))) AND {lands}"
            ));
        q = match state {
            // A round is offered: what an earlier one left to land is over.
            Some(st @ (LocalState::Queued | LocalState::WaitingForMachine)) => q
                .update_expression(
                    "SET executor = :x, route_reason = :r, local_state = :st, \
                     local_landing = :none, local_landing_built = :none \
                     REMOVE #given, local_wait_ended, local_ended_round",
                )
                .expression_attribute_values(":st", s(state_str(st))),
            Some(st) => q
                .update_expression(
                    "SET executor = :x, route_reason = :r, local_state = :st \
                     REMOVE #given, local_wait_ended, local_ended_round",
                )
                .expression_attribute_values(":st", s(state_str(st))),
            None => q.update_expression(
                "SET executor = :x, route_reason = :r REMOVE local_state, #given, local_wait_ended, local_ended_round",
            ),
        };
        match q.send().await {
            Ok(_) => Ok(()),
            Err(e) if failed_condition(&e) => Err(
                "a person has the run, its finished work is on its way to the branch, or it is gone"
                    .into(),
            ),
            Err(e) => Err(err(aws_sdk_dynamodb::error::DisplayErrorContext(&e))),
        }
    }

    /// Replaces the text of field `k` only while it is still `was` ("" when
    /// unset), for a list several writers add to.
    pub async fn swap_text(
        &self,
        team: &str,
        run: &str,
        k: &str,
        was: &str,
        now: &str,
    ) -> Result<Write, String> {
        let is = match was {
            "" => "attribute_exists(run_id) AND (attribute_not_exists(#k) OR #k = :was)",
            _ => "attribute_exists(run_id) AND #k = :was",
        };
        let q = self
            .dynamo
            .update_item()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .update_expression("SET #k = :now")
            .condition_expression(is)
            .expression_attribute_names("#k", k)
            .expression_attribute_values(":was", s(was))
            .expression_attribute_values(":now", s(now));
        cond(q.send().await)
    }

    /// Gives the kept landing its sends again, when they were used up and it
    /// went quiet. Refused when it still has some, or moved on.
    pub async fn fresh_sends(&self, team: &str, run: &str, now: i64) -> Result<Write, String> {
        use super::landing::{FIELD, MOST_SENDS, QUIET_SECS, SENDS, SENT_AT};
        let q = self
            .dynamo
            .update_item()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .update_expression("SET #sends = :none, #at = :now")
            .condition_expression("#landing > :empty AND #sends >= :most AND #at <= :quiet")
            .expression_attribute_names("#sends", SENDS)
            .expression_attribute_names("#at", SENT_AT)
            .expression_attribute_names("#landing", FIELD)
            .expression_attribute_values(":none", AttributeValue::N("0".into()))
            .expression_attribute_values(":now", AttributeValue::N(now.to_string()))
            .expression_attribute_values(":empty", s(""))
            .expression_attribute_values(":most", AttributeValue::N(MOST_SENDS.to_string()))
            .expression_attribute_values(
                ":quiet",
                AttributeValue::N((now - QUIET_SECS).to_string()),
            );
        cond(q.send().await)
    }

    /// Finished work that was left to a person's Retry landed after all: the
    /// run no longer says that its round didn't finish.
    pub async fn landed_after_all(&self, team: &str, run: &str) -> Result<Write, String> {
        let q = self
            .dynamo
            .update_item()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .update_expression("REMOVE #inc")
            .condition_expression("attribute_exists(#inc) AND #landing = :empty")
            .expression_attribute_names("#inc", crate::run_round::INCOMPLETE_FIELD)
            .expression_attribute_names("#landing", super::landing::FIELD)
            .expression_attribute_values(":empty", s(""));
        cond(q.send().await)
    }

    /// Where the run started, kept once: the first claim (a machine) or the
    /// first round in the cloud sets it, and nothing changes it after.
    pub async fn set_origin(
        &self,
        team: &str,
        run: &str,
        executor: Executor,
        device: &str,
    ) -> Result<(), String> {
        let r = self
            .dynamo
            .update_item()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .update_expression("SET origin_executor = :x, origin_device = :d")
            .condition_expression(
                "attribute_exists(run_id) AND attribute_not_exists(origin_executor)",
            )
            .expression_attribute_values(":x", s(executor_str(executor)))
            .expression_attribute_values(":d", s(device))
            .send()
            .await;
        match r {
            Ok(_) => Ok(()),
            Err(e) if failed_condition(&e) => Ok(()),
            Err(e) => Err(err(aws_sdk_dynamodb::error::DisplayErrorContext(&e))),
        }
    }

    /// Set fields on a run with no fence (server-side moves).
    pub async fn set_run(
        &self,
        team: &str,
        run: &str,
        sets: &[(&str, AttributeValue)],
    ) -> Result<(), String> {
        if sets.is_empty() {
            return Ok(());
        }
        let (expr, names, values) = set_parts(sets);
        let mut q = self
            .dynamo
            .update_item()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .update_expression(expr)
            .condition_expression("attribute_exists(run_id)");
        for (k, v) in names {
            q = q.expression_attribute_names(k, v);
        }
        for (k, v) in values {
            q = q.expression_attribute_values(k, v);
        }
        q.send().await.map(|_| ()).map_err(err)
    }

    /// The person decided on the files of the finished upload `read` holds:
    /// it waits no more, and `sets` says what comes next. Refused once that
    /// upload doesn't wait any more, or the run moved on since it was read.
    pub async fn decide_held(
        &self,
        team: &str,
        read: &RunRecord,
        sets: &[(&str, AttributeValue)],
    ) -> Result<Write, String> {
        let mut sets = sets.to_vec();
        sets.push(("local_held_upload", s("")));
        let (expr, names, values) = set_parts(&sets);
        let mut q = self
            .dynamo
            .update_item()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(&read.run_id))
            .update_expression(expr)
            .condition_expression(
                "local_state = :held AND local_held_upload = :upload AND lease_epoch = :seen",
            )
            .expression_attribute_values(":held", s(state_str(LocalState::HeldFiles)))
            .expression_attribute_values(":upload", s(&read.held_upload))
            .expression_attribute_values(":seen", n(read.lease.epoch));
        for (k, v) in names {
            q = q.expression_attribute_names(k, v);
        }
        for (k, v) in values {
            q = q.expression_attribute_values(k, v);
        }
        cond(q.send().await)
    }

    /// The files of the finished upload `read` holds wait for the person again,
    /// after [`Self::decide_held`] with nothing said of what comes next.
    /// Refused once anything else came next.
    pub async fn hold_again(&self, team: &str, read: &RunRecord) -> Result<Write, String> {
        let q = self
            .dynamo
            .update_item()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(&read.run_id))
            .update_expression("SET local_held_upload = :upload")
            .condition_expression(
                "local_state = :held AND local_held_upload = :none AND local_round = :round",
            )
            .expression_attribute_values(":held", s(state_str(LocalState::HeldFiles)))
            .expression_attribute_values(":upload", s(&read.held_upload))
            .expression_attribute_values(":none", s(""))
            .expression_attribute_values(":round", n(read.round));
        cond(q.send().await)
    }

    /// Sets `field` on a run, only while `person` has it with its copy on
    /// `device`: refused once it moved on.
    pub async fn set_while_theirs(
        &self,
        team: &str,
        run: &str,
        person: &str,
        device: &str,
        field: &str,
        value: &str,
    ) -> Result<Write, String> {
        let q = self
            .dynamo
            .update_item()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .update_expression("SET #f = :v")
            .condition_expression(
                "local_state = :taken AND local_taken_over_by = :p AND local_handed_device = :d",
            )
            .expression_attribute_names("#f", field)
            .expression_attribute_values(":v", s(value))
            .expression_attribute_values(":p", s(person))
            .expression_attribute_values(":d", s(device))
            .expression_attribute_values(":taken", s(state_str(LocalState::TakenOver)));
        cond(q.send().await)
    }

    /// The run names the changes that a machine kept `at`: `Refused` when it
    /// did before.
    pub async fn kept_there(
        &self,
        team: &str,
        run: &str,
        holder: &str,
        at: i64,
    ) -> Result<Write, String> {
        let q = self
            .dynamo
            .update_item()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .update_expression("SET #said = :at")
            .condition_expression(
                "lease_holder = :h AND (attribute_not_exists(#said) OR #said <> :at)",
            )
            .expression_attribute_names("#said", KEPT_SAID)
            .expression_attribute_values(":h", s(holder))
            .expression_attribute_values(":at", n(at));
        cond(q.send().await)
    }

    /// `device` keeps the copy of a run `person` took over, in place of
    /// `was` ("" when no machine did).
    pub async fn keep_copy_on(
        &self,
        team: &str,
        run: &str,
        person: &str,
        was: &str,
        device: &str,
    ) -> Result<Write, String> {
        let q = self
            .dynamo
            .update_item()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .update_expression("SET local_handed_device = :d")
            .condition_expression(
                "local_state = :taken AND local_taken_over_by = :p AND (attribute_not_exists(local_handed_device) OR local_handed_device = :was)",
            )
            .expression_attribute_values(":d", s(device))
            .expression_attribute_values(":p", s(person))
            .expression_attribute_values(":was", s(was))
            .expression_attribute_values(":taken", s(state_str(LocalState::TakenOver)));
        cond(q.send().await)
    }

    /// A worker begins to go on from the branch a run was given back on:
    /// refused when that is done, when another is at it, or when the person
    /// took the run over again.
    pub async fn begin_given(
        &self,
        team: &str,
        run: &str,
        branch: &str,
        now: i64,
    ) -> Result<Write, String> {
        use super::given;
        let q = self
            .dynamo
            .update_item()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .update_expression("SET #at = :now")
            .condition_expression(
                "#branch = :branch AND local_state <> :taken AND (attribute_not_exists(#at) OR #at < :old)",
            )
            .expression_attribute_names("#at", given::START_AT)
            .expression_attribute_names("#branch", given::BRANCH)
            .expression_attribute_values(":now", n(now))
            .expression_attribute_values(":old", n(now - given::START_SECS))
            .expression_attribute_values(":branch", s(branch))
            .expression_attribute_values(":taken", s(state_str(LocalState::TakenOver)));
        cond(q.send().await)
    }

    /// The run went on from its given-back branch, in the start begun at
    /// `begun`: a later give-back is not that start's to end.
    pub async fn end_given(&self, team: &str, run: &str, begun: i64) -> Result<Write, String> {
        use super::given;
        let q = self
            .dynamo
            .update_item()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .update_expression("SET #branch = :none")
            .condition_expression("#at = :begun")
            .expression_attribute_names("#at", given::START_AT)
            .expression_attribute_names("#branch", given::BRANCH)
            .expression_attribute_values(":none", s(""))
            .expression_attribute_values(":begun", n(begun));
        cond(q.send().await)
    }

    /// [`Self::set_run`], refused while a person has the run after taking it
    /// over: for what CoderHelm writes by itself, from something it read
    /// before they did.
    pub async fn set_run_unless_taken(
        &self,
        team: &str,
        run: &str,
        sets: &[(&str, AttributeValue)],
    ) -> Result<Write, String> {
        let (expr, names, values) = set_parts(sets);
        let mut q = self
            .dynamo
            .update_item()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .update_expression(expr)
            .condition_expression(
                "attribute_exists(run_id) AND (attribute_not_exists(local_state) OR local_state <> :taken)",
            )
            .expression_attribute_values(":taken", s(state_str(LocalState::TakenOver)));
        for (k, v) in names {
            q = q.expression_attribute_names(k, v);
        }
        for (k, v) in values {
            q = q.expression_attribute_values(k, v);
        }
        cond(q.send().await)
    }

    /// A round's claim: the epoch goes up by one, only while nobody holds
    /// a live lease. Answers the new lease.
    #[allow(clippy::too_many_arguments)]
    pub async fn claim_lease(
        &self,
        team: &str,
        run: &str,
        holder: &str,
        round: u32,
        kind: RoundKind,
        now: i64,
        extra: &[(&str, AttributeValue)],
    ) -> Result<Option<Lease>, String> {
        self.claim_over(team, run, holder, round, kind, now, extra, None)
            .await
    }

    /// The same. With `read`, only while the run's list of rounds is still
    /// that text (`RunRecord::rounds_read`).
    #[allow(clippy::too_many_arguments)]
    pub async fn claim_over(
        &self,
        team: &str,
        run: &str,
        holder: &str,
        round: u32,
        kind: RoundKind,
        now: i64,
        extra: &[(&str, AttributeValue)],
        read: Option<&str>,
    ) -> Result<Option<Lease>, String> {
        let same = match read {
            None => "",
            Some("") => " AND (attribute_not_exists(local_rounds) OR local_rounds = :read)",
            Some(_) => " AND local_rounds = :read",
        };
        let expr = "SET lease_holder = :h, lease_until = :u, local_round = :rd, local_round_kind = :rk, local_seq = :zero, local_diff_hash = :empty, local_end_code = :empty ADD lease_epoch :one";
        let (more, names, values) = set_parts(extra);
        let expr = joined(expr, &more);
        let mut q = self
            .dynamo
            .update_item()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .update_expression(expr)
            .condition_expression(format!(
                "attribute_exists(run_id) AND (attribute_not_exists(lease_holder) OR lease_holder = :empty OR lease_until < :now){same}"
            ))
            .set_expression_attribute_values(
                read.map(|r| HashMap::from([(":read".to_string(), s(r))])),
            )
            .expression_attribute_values(":h", s(holder))
            .expression_attribute_values(":u", n(now + runner_api::LEASE_SECS))
            .expression_attribute_values(":rd", n(round))
            .expression_attribute_values(":rk", s(kind.as_str()))
            .expression_attribute_values(":zero", n(0))
            .expression_attribute_values(":empty", s(""))
            .expression_attribute_values(":one", n(1))
            .expression_attribute_values(":now", n(now))
            .return_values(ReturnValue::AllNew);
        for (k, v) in names {
            q = q.expression_attribute_names(k, v);
        }
        for (k, v) in values {
            q = q.expression_attribute_values(k, v);
        }
        match q.send().await {
            Ok(o) => {
                let i = o.attributes().cloned().unwrap_or_default();
                Ok(Some(RunRecord::from_item(&i).lease))
            }
            Err(e) if failed_condition(&e) => Ok(None),
            Err(e) => Err(err(aws_sdk_dynamodb::error::DisplayErrorContext(&e))),
        }
    }

    /// A write fenced by the lease: refused unless `holder` holds `epoch`.
    pub async fn fenced(
        &self,
        team: &str,
        run: &str,
        holder: &str,
        epoch: u64,
        sets: &[(&str, AttributeValue)],
        extra_condition: Option<(&str, Vec<(&str, AttributeValue)>)>,
    ) -> Result<Write, String> {
        let (expr, names, values) = set_parts(sets);
        let mut condition = FENCE_CONDITION.to_string();
        let mut q = self
            .dynamo
            .update_item()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .update_expression(expr);
        for (k, v) in super::lease::fence_condition(holder, epoch) {
            q = q.expression_attribute_values(k, v);
        }
        if let Some((c, vals)) = extra_condition {
            condition = format!("{condition} AND {c}");
            for (k, v) in vals {
                q = q.expression_attribute_values(k, v);
            }
        }
        q = q.condition_expression(condition);
        for (k, v) in names {
            q = q.expression_attribute_names(k, v);
        }
        for (k, v) in values {
            q = q.expression_attribute_values(k, v);
        }
        cond(q.send().await)
    }

    /// Renew the holder's lease (a heartbeat).
    pub async fn renew(
        &self,
        team: &str,
        run: &str,
        holder: &str,
        epoch: u64,
        now: i64,
    ) -> Result<Write, String> {
        self.fenced(
            team,
            run,
            holder,
            epoch,
            &[("lease_until", n(now + runner_api::LEASE_SECS))],
            None,
        )
        .await
    }

    /// Give the lease back.
    pub async fn release(
        &self,
        team: &str,
        run: &str,
        holder: &str,
        epoch: u64,
        sets: &[(&str, AttributeValue)],
    ) -> Result<Write, String> {
        let mut all: Vec<(&str, AttributeValue)> =
            vec![("lease_holder", s("")), ("lease_until", n(0))];
        all.extend(sets.iter().cloned());
        self.fenced(team, run, holder, epoch, &all, None).await
    }

    /// Take the run from whoever holds it (the cloud, a removal, the kill
    /// switch): the epoch moves on, fencing out the old holder. `seen` is
    /// the epoch read before deciding; a newer one means someone else
    /// moved first.
    pub async fn take_over(
        &self,
        team: &str,
        run: &str,
        seen: u64,
        holder: &str,
        now: i64,
        sets: &[(&str, AttributeValue)],
    ) -> Result<Write, String> {
        let (more, names, values) = set_parts(sets);
        let expr =
            "SET lease_holder = :h, lease_until = :u ADD lease_epoch :one REMOVE local_wait_ended, local_ended_round";
        let expr = joined(expr, &more);
        let mut q = self
            .dynamo
            .update_item()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .update_expression(expr)
            .expression_attribute_values(":h", s(holder))
            .expression_attribute_values(":u", n(now + runner_api::LEASE_SECS))
            .expression_attribute_values(":one", n(1))
            .expression_attribute_values(":seen", n(seen));
        q = if seen == 0 {
            q.condition_expression("attribute_exists(run_id) AND (attribute_not_exists(lease_epoch) OR lease_epoch = :seen)")
        } else {
            q.condition_expression("lease_epoch = :seen")
        };
        for (k, v) in names {
            q = q.expression_attribute_names(k, v);
        }
        for (k, v) in values {
            q = q.expression_attribute_values(k, v);
        }
        cond(q.send().await)
    }

    /// A step of the run starts in the cloud: the work it goes on from is on
    /// its branch, so its landing is over, also when the worker that queued
    /// the step never came to say so. Sent again, it queues no second step.
    pub async fn step_began(&self, team: &str, run: &str) -> Result<Write, String> {
        let (expr, names, values) = set_parts(&super::landing::done());
        let mut q = self
            .dynamo
            .update_item()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .update_expression(expr)
            .condition_expression(
                "attribute_exists(local_landing) AND local_landing <> :none \
                 AND (executor = :cloud OR local_state = :pushed)",
            )
            .expression_attribute_values(":none", s(""))
            .expression_attribute_values(":cloud", s(executor_str(Executor::Cloud)))
            .expression_attribute_values(":pushed", s(state_str(LocalState::Pushed)));
        for (k, v) in names {
            q = q.expression_attribute_names(k, v);
        }
        for (k, v) in values {
            q = q.expression_attribute_values(k, v);
        }
        cond(q.send().await)
    }

    /// The round that waits for `person` or is worked on their machine, and
    /// how it is kept, for a write held to it ([`Self::person_takes`]).
    pub async fn work_as_kept(
        &self,
        team: &str,
        person: &str,
        run: &str,
    ) -> Result<Option<(Work, String)>, String> {
        let r = self
            .dynamo
            .get_item()
            .table_name(&self.settings)
            .key("pk", s(team))
            .key("sk", s(&format!("{WORK_PREFIX}{person}#{run}")))
            .consistent_read(true)
            .send()
            .await
            .map_err(err)?;
        let kept = |i: &Item| Work::from_item(i).map(|w| (w, gs(i, "data")));
        Ok(r.item().and_then(kept))
    }

    /// [`Self::take_over`] by the run's person: their rounds of the run go in
    /// the same write, so a machine that claims one at that moment leaves
    /// neither half. A round no machine claimed is named nowhere else, so
    /// `sets` says which it was. `read`: the run as it was read; the write is
    /// held to its lease and its state, which a machine that finishes changes
    /// without a new epoch. `works`: each person whose round goes, with how
    /// it was kept when it was read (`None`: there was none).
    #[allow(clippy::too_many_arguments)]
    pub async fn person_takes(
        &self,
        team: &str,
        read: &RunRecord,
        holder: &str,
        now: i64,
        sets: &[(&str, AttributeValue)],
        works: &[(&str, Option<String>)],
    ) -> Result<Write, String> {
        use aws_sdk_dynamodb::types::{Delete, TransactWriteItem, Update};
        let (expr, names, values) = set_parts(sets);
        let (run, seen) = (read.run_id.as_str(), read.lease.epoch);
        let state = read.state.map(state_str).unwrap_or("");
        // Unset reads as nothing (0, or "").
        let as_read = |k: &str, v: &str, unset: bool| match unset {
            true => format!("(attribute_not_exists({k}) OR {k} = {v})"),
            false => format!("{k} = {v}"),
        };
        let as_read = [
            as_read("lease_epoch", ":seen", seen == 0),
            as_read("lease_holder", ":was", read.lease.holder.is_empty()),
            as_read("local_state", ":state", state.is_empty()),
        ];
        let mut run_write = Update::builder()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .update_expression(joined(
                "SET lease_holder = :h, lease_until = :u ADD lease_epoch :one",
                &expr,
            ))
            .condition_expression(format!(
                "attribute_exists(run_id) AND {}",
                as_read.join(" AND ")
            ))
            .expression_attribute_values(":was", s(&read.lease.holder))
            .expression_attribute_values(":state", s(state))
            .expression_attribute_values(":h", s(holder))
            .expression_attribute_values(":u", n(now + runner_api::LEASE_SECS))
            .expression_attribute_values(":one", n(1))
            .expression_attribute_values(":seen", n(seen));
        for (k, v) in names {
            run_write = run_write.expression_attribute_names(k, v);
        }
        for (k, v) in values {
            run_write = run_write.expression_attribute_values(k, v);
        }
        let run_write = run_write.build().map_err(err)?;
        let mut q = self
            .dynamo
            .transact_write_items()
            .transact_items(TransactWriteItem::builder().update(run_write).build());
        for (person, kept) in works {
            let gone = Delete::builder()
                .table_name(&self.settings)
                .key("pk", s(team))
                .key("sk", s(&format!("{WORK_PREFIX}{person}#{run}")));
            let gone = match kept {
                Some(d) => gone
                    .condition_expression("#d = :d")
                    .expression_attribute_names("#d", "data")
                    .expression_attribute_values(":d", s(d)),
                None => gone.condition_expression("attribute_not_exists(pk)"),
            };
            let gone = gone.build().map_err(err)?;
            q = q.transact_items(TransactWriteItem::builder().delete(gone).build());
        }
        match q.send().await {
            // Another write had one of them at this moment.
            Err(e) if format!("{e:?}").contains("TransactionConflict") => Ok(Write::Refused),
            r => cond(r),
        }
    }

    // ── Progress ────────────────────────────────────────────────────────

    pub async fn put_event(
        &self,
        team: &str,
        run: &str,
        round: u32,
        e: &runner_api::progress::Event,
    ) -> Result<(), String> {
        let data = serde_json::to_string(e).map_err(err)?;
        let ttl = chrono::Utc::now().timestamp() + 30 * 86_400;
        crate::run_events::put(
            &self.dynamo,
            &self.events,
            team,
            run,
            &format!("{EVENT_PREFIX}{round:04}#{:010}", e.seq),
        )
        .item("data", s(&data))
        .item("ttl", n(ttl))
        .send()
        .await
        .map(|_| ())
        .map_err(err)
    }

    /// A round's summaries, oldest first.
    pub async fn events(
        &self,
        team: &str,
        run: &str,
        round: u32,
    ) -> Result<Vec<runner_api::progress::Event>, String> {
        let today = chrono::Utc::now().format("%Y-%m-%d").to_string();
        let mut out = Vec::new();
        let mut start = None;
        loop {
            let r = crate::run_events::query(
                &self.dynamo,
                &self.events,
                run,
                &format!("{EVENT_PREFIX}{round:04}#"),
            )
            .set_exclusive_start_key(start)
            .send()
            .await
            .map_err(err)?;
            for i in r.items() {
                if crate::run_events::owned_by(i, team, &today) {
                    if let Ok(e) = serde_json::from_str(&gs(i, "data")) {
                        out.push(e);
                    }
                }
            }
            start = r.last_evaluated_key().cloned();
            if start.is_none() {
                break;
            }
        }
        Ok(out)
    }

    // ── Blobs ───────────────────────────────────────────────────────────

    pub fn blob_key(team: &str, run: &str, round: u32, name: &str) -> String {
        let team = team.trim_start_matches("TEAM#");
        format!("local-runs/{team}/{run}/{round}/{name}.json")
    }

    /// Where a part's final upload is kept ([`PartUpload`]): one per
    /// repository of the round, the latest kept.
    pub fn part_key(team: &str, run: &str, round: u32, repo: &str) -> String {
        let name = repo
            .to_ascii_lowercase()
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' {
                    c
                } else {
                    '~'
                }
            })
            .collect::<String>();
        Self::blob_key(team, run, round, &format!("part-{name}"))
    }

    /// The write of `v` at `key`, not sent yet.
    fn blob_put<T: Serialize>(
        &self,
        key: &str,
        v: &T,
    ) -> Result<aws_sdk_s3::operation::put_object::builders::PutObjectFluentBuilder, String> {
        let body = serde_json::to_vec(v).map_err(err)?;
        Ok(self
            .s3
            .put_object()
            .bucket(&self.bucket)
            .key(key)
            .content_type("application/json")
            .server_side_encryption(aws_sdk_s3::types::ServerSideEncryption::Aes256)
            .body(body.into()))
    }

    pub async fn put_blob<T: Serialize>(&self, key: &str, v: &T) -> Result<(), String> {
        let sent = self.blob_put(key, v)?.send().await;
        sent.map(|_| ())
            .map_err(|e| err(aws_sdk_s3::error::DisplayErrorContext(&e)))
    }

    /// Writes `v` when the blob is still the one [`Tables::blob_at`] read
    /// with the tag `was`, or when there is still none (`None`).
    pub async fn put_blob_if<T: Serialize>(
        &self,
        key: &str,
        v: &T,
        was: Option<&str>,
    ) -> Result<Write, String> {
        let put = self.blob_put(key, v)?;
        let put = match was {
            Some(tag) => put.if_match(tag),
            None => put.if_none_match("*"),
        };
        match put.send().await {
            Ok(_) => Ok(Write::Done),
            // 412: another one is there. 409: another write at that moment.
            // 404: the one that was read is gone.
            Err(e)
                if e.raw_response()
                    .is_some_and(|r| matches!(r.status().as_u16(), 404 | 409 | 412)) =>
            {
                Ok(Write::Refused)
            }
            Err(e) => Err(err(aws_sdk_s3::error::DisplayErrorContext(&e))),
        }
    }

    pub async fn blob<T: serde::de::DeserializeOwned>(
        &self,
        key: &str,
    ) -> Result<Option<T>, String> {
        let got = self.blob_bytes(key).await?;
        Ok(got.and_then(|(b, _)| serde_json::from_slice(&b).ok()))
    }

    /// A blob and the tag that names it, for [`Tables::put_blob_if`]. One
    /// that can't be read as a `T` still has its tag.
    pub async fn blob_at<T: serde::de::DeserializeOwned>(
        &self,
        key: &str,
    ) -> Result<(Option<T>, Option<String>), String> {
        match self.blob_bytes(key).await? {
            None => Ok((None, None)),
            Some((_, None)) => Err(format!("no tag for {key}")),
            Some((b, tag)) => Ok((serde_json::from_slice(&b).ok(), tag)),
        }
    }

    async fn blob_bytes(&self, key: &str) -> Result<Option<(Vec<u8>, Option<String>)>, String> {
        match self
            .s3
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
        {
            Ok(o) => {
                let tag = o.e_tag().map(str::to_string);
                let b = o.body.collect().await.map_err(err)?.into_bytes();
                Ok(Some((b.to_vec(), tag)))
            }
            Err(e) => {
                if format!("{e:?}").contains("NoSuchKey") {
                    Ok(None)
                } else {
                    Err(err(aws_sdk_s3::error::DisplayErrorContext(&e)))
                }
            }
        }
    }

    pub async fn delete_blob(&self, key: &str) {
        let _ = self
            .s3
            .delete_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await;
    }

    // ── Audit ───────────────────────────────────────────────────────────

    /// One audit row (the agent activity log, kept 90 days).
    pub async fn audit(&self, team: &str, actor: &str, action: &str, run: &str, detail: &str) {
        use crate::agent_policy::audit::{ActorKind, Event};
        use crate::agent_policy::store::PolicyStore;
        let kind = if actor.starts_with("runner:") || actor == "system" {
            ActorKind::System
        } else {
            ActorKind::Person
        };
        let e = Event::new(actor, kind, action, "ok")
            .run(run)
            .detail(detail);
        crate::agent_policy::store::DynamoStore::new(self.dynamo.clone(), self.settings.clone())
            .audit(team, e)
            .await;
    }

    async fn query_prefix(&self, table: &str, pk: &str, prefix: &str) -> Result<Vec<Item>, String> {
        let mut out = Vec::new();
        let mut start = None;
        loop {
            let r = self
                .dynamo
                .query()
                .table_name(table)
                .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
                .expression_attribute_values(":pk", s(pk))
                .expression_attribute_values(":p", s(prefix))
                .set_exclusive_start_key(start)
                .consistent_read(true)
                .send()
                .await
                .map_err(err)?;
            out.extend(r.items().iter().cloned());
            start = r.last_evaluated_key().cloned();
            if start.is_none() {
                break;
            }
        }
        Ok(out)
    }
}

/// The audit actions local runs write.
pub mod action {
    pub const MOVE_ASKED: &str = "local_run_move_asked";
    pub const RUNNER_REGISTERED: &str = "runner_registered";
    pub const RUNNER_REVOKED: &str = "runner_revoked";
    pub const RUNNER_SIGNIN_RENEWED: &str = "runner_signin_renewed";
    pub const LOCAL_RUN_OFFERED: &str = "local_run_offered";
    pub const LOCAL_RUN_CLAIMED: &str = "local_run_claimed";
    pub const LOCAL_RUN_ROUND: &str = "local_run_round";
    pub const LOCAL_RUN_FINISHED: &str = "local_run_finished";
    pub const LOCAL_RUN_FELL_BACK: &str = "local_run_fell_back";
    pub const UPLOAD_REFUSED: &str = "upload_refused";
    pub const RUN_TOKEN_CALL: &str = "run_token_call";
    pub const POLICY_CHANGED: &str = "local_runs_policy_changed";
    pub const KILL_SWITCH: &str = "local_runs_paused";
    pub const RUNNER_ALLOWED: &str = "runner_allowed";
    pub const RUNNER_DENIED: &str = "runner_denied";
    pub const RUNNER_PAUSED: &str = "runner_paused";
    pub const START_APPROVED: &str = "local_run_start_approved";
    pub const WHERE_CHOSEN: &str = "local_run_where";
    pub const HELD_DECIDED: &str = "local_run_held_files";
    pub const RUNNER_REPORT: &str = "runner_report";
    pub const RATED: &str = "local_run_rated";
    pub const EVIDENCE_REFUSED: &str = "local_evidence_refused";
}

pub(super) fn cond<T, E: std::fmt::Debug + std::fmt::Display + std::error::Error + 'static>(
    r: Result<
        T,
        aws_sdk_dynamodb::error::SdkError<E, aws_sdk_dynamodb::config::http::HttpResponse>,
    >,
) -> Result<Write, String> {
    match r {
        Ok(_) => Ok(Write::Done),
        Err(e) if failed_condition(&e) => Ok(Write::Refused),
        Err(e) => Err(err(aws_sdk_dynamodb::error::DisplayErrorContext(&e))),
    }
}

type Parts<'a> = (String, Vec<(String, String)>, Vec<(String, AttributeValue)>);

/// `SET #a0 = :a0, ...` for the given fields (names always aliased, so a
/// reserved word is safe). A set of strings is added to what is there.
pub(super) fn set_parts<'a>(sets: &[(&'a str, AttributeValue)]) -> Parts<'a> {
    let mut names = Vec::new();
    let mut values = Vec::new();
    let (mut parts, mut adds) = (Vec::new(), Vec::new());
    for (i, (k, v)) in sets.iter().enumerate() {
        names.push((format!("#a{i}"), k.to_string()));
        values.push((format!(":a{i}"), v.clone()));
        match v {
            AttributeValue::Ss(_) => adds.push(format!("#a{i} :a{i}")),
            _ => parts.push(format!("#a{i} = :a{i}")),
        }
    }
    let clause = |word: &str, parts: Vec<String>| match parts.is_empty() {
        true => String::new(),
        false => format!("{word} {}", parts.join(", ")),
    };
    let expr = [clause("SET", parts), clause("ADD", adds)].join(" ");
    (expr.trim().to_string(), names, values)
}

/// `more` ([`set_parts`]) in one update with `own`, which sets fields and then
/// raises the lease's epoch.
fn joined(own: &str, more: &str) -> String {
    let (sets, adds) = match more.split_once("ADD ") {
        Some((sets, adds)) => (sets, adds),
        None => (more, ""),
    };
    let mut expr = own.to_string();
    let sets = sets.trim().trim_start_matches("SET ");
    if !sets.is_empty() {
        expr = expr.replacen("SET ", &format!("SET {sets}, "), 1);
    }
    if !adds.is_empty() {
        expr = expr.replacen("ADD ", &format!("ADD {adds}, "), 1);
    }
    expr
}

pub fn executor_str(e: Executor) -> &'static str {
    match e {
        Executor::Cloud => "cloud",
        Executor::Local => "local",
    }
}

pub fn state_str(s: LocalState) -> &'static str {
    match serde_json::to_value(s) {
        Ok(serde_json::Value::String(v)) => match v.as_str() {
            "queued" => "queued",
            "awaiting_start" => "awaiting_start",
            "offered" => "offered",
            "waiting_for_machine" => "waiting_for_machine",
            "running" => "running",
            "uploading" => "uploading",
            "checking" => "checking",
            "check_failed" => "check_failed",
            "needs_answer" => "needs_answer",
            "limit" => "limit",
            "stopped_reporting" => "stopped_reporting",
            "held_files" => "held_files",
            "refused" => "refused",
            "moved_to_cloud" => "moved_to_cloud",
            "taken_over" => "taken_over",
            "interrupted" => "interrupted",
            _ => "pushed",
        },
        _ => "",
    }
}

pub fn parse_state(v: &str) -> Option<LocalState> {
    serde_json::from_value(serde_json::Value::String(v.to_string())).ok()
}

pub fn parse_kind(v: &str) -> RoundKind {
    serde_json::from_value(serde_json::Value::String(v.to_string())).unwrap_or(RoundKind::Initial)
}

/// A consent request.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Enrol {
    pub request_id: String,
    pub secret_hash: String,
    pub match_code: String,
    pub machine_name: String,
    pub os: runner_api::Os,
    pub os_user: String,
    pub arch: String,
    pub runner_version: String,
    /// `pending`, `allowed`, `denied`, `taken` (tokens handed out).
    pub state: String,
    pub expires: i64,
    pub last_poll: i64,
    pub team_id: String,
    pub team_name: String,
    pub person_id: String,
    pub person_name: String,
    pub device_id: String,
    #[serde(default)]
    pub session: ConsentSession,
}

/// The gate's accepted commits, kept in the bucket for the landing (a
/// final upload, `upload-<id>`) or for whoever goes on (`checkpoint`, named
/// by the run's `local_checkpoint`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Accepted {
    pub base_sha: String,
    pub repo: String,
    pub installation_id: u64,
    pub person_id: String,
    pub commits: Vec<AcceptedCommit>,
    /// The machine's own re-check of this change, when it sent one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recheck: Option<runner_api::recheck::Recheck>,
    /// The lockfiles the machine wrote, for the landing to check
    /// (`super::lock_check`).
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub lockfiles: std::collections::BTreeMap<String, String>,
}

/// One part's accepted final upload in a round across several
/// repositories (`runner_api::run::Brief::parts`): kept at
/// [`Tables::part_key`] until the round's own final upload lands it with
/// the rest.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct PartUpload {
    pub accepted: Accepted,
    /// Folders whose lockfile the server writes again in this repository.
    #[serde(default)]
    pub regenerate: Vec<String>,
    /// The gate's flags for this repository's files.
    #[serde(default)]
    pub flags: Vec<runner_api::upload::GateNote>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct AcceptedCommit {
    pub message: String,
    pub files: Vec<runner_api::upload::FileChange>,
}

/// A round waiting for, offered to, or held by one of a person's machines.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Work {
    pub team_id: String,
    pub person_id: String,
    pub run_id: String,
    pub round: u32,
    pub kind: Option<RoundKind>,
    pub repo: String,
    pub ticket_key: String,
    pub installation_id: u64,
    /// `queued`, `offered`, `claimed`.
    pub state: String,
    pub offer_id: String,
    pub offer_device: String,
    pub offer_until: i64,
    /// The machine that claimed it.
    pub device: String,
    pub created_at: String,
    /// Epoch seconds the cloud takes it if no machine has; 0 under `wait`
    /// (then `hold_until`).
    pub fallback_at: i64,
    /// Alone, the longest it waits for a machine, which may take it any
    /// time before. Beside a later `fallback_at`, a Claude plan's reset:
    /// nothing takes it before ([`Work::not_before`]).
    pub hold_until: i64,
    /// The person pressed Start on the dashboard (they ask before each
    /// start): offers carry `approved`.
    #[serde(default)]
    pub start_approved: bool,
    /// A follow-up on the run's pull request (sticky follow-through): it
    /// goes ahead of new tickets in the person's queue.
    #[serde(default)]
    pub follow_up: bool,
    /// Offered only to this machine (the one the run started on); empty:
    /// any of the person's ready machines.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub target_device: String,
    /// The reason recorded when its wait ends and the cloud runs it
    /// (`origin_machine_waited`, `origin_machine_busy_cloud`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub late_reason: Option<RouteReason>,
    /// What started it (`review:<id>`, `comment:<id>`, `check:<id>`,
    /// `head:<sha>`): a trigger it already covers is not a new round.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub triggers: Vec<String>,
    /// What it is for, one part per trigger joined in, in the server's
    /// words ("2 review findings").
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub what: Vec<String>,
    /// Team work routed to this machine ("Where work runs"): its kind. Only
    /// offered while the owner still allows that kind on the machine, and
    /// even when they don't run their own tickets there.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team_kind: Option<runner_api::team_work::WorkKind>,
    /// Its line on Your machine ("Team work: ..., routed by ...").
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub team_line: String,
    /// The person interrupted this round and its session is gone: it goes
    /// on when they say so, never by itself, here or in the cloud.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub ask: bool,
    /// Its person chose to begin it again, without the work sent before.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub begin_again: bool,
    /// It only checks finished work, which goes along with it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub checks: bool,
    /// A review or a red check began it after Retry had started another run
    /// in its run's place.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub since_retry: bool,
    /// The row as it was read, which a write in its place is held against.
    #[serde(skip)]
    pub raw: String,
}

impl Work {
    /// When its wait for a machine is over; 0 when nobody said.
    pub fn due_at(&self) -> i64 {
        match self.fallback_at {
            0 => self.hold_until,
            at => at,
        }
    }

    /// `(fallback_at, hold_until)` of a round that waits for a machine, for
    /// `hours` at most: one that is ready takes it at once.
    pub fn longest_wait(hours: u32, now: i64) -> (i64, i64) {
        (0, now + i64::from(hours.max(1)) * 3600)
    }

    /// Its person waits for the machine: `hours` more, counted from a plan's
    /// reset when one is still to come.
    pub fn wait_longer(&mut self, hours: u32, now: i64) {
        self.hold_until = self.not_before();
        self.fallback_at = now.max(self.hold_until) + i64::from(hours) * 3600;
    }

    /// The first moment a machine may take it; 0 when it may now.
    pub fn not_before(&self) -> i64 {
        match self.fallback_at {
            0 => 0,
            _ => self.hold_until,
        }
    }

    pub fn key(&self) -> String {
        format!("{WORK_PREFIX}{}#{}", self.person_id, self.run_id)
    }

    pub fn kind(&self) -> RoundKind {
        self.kind.unwrap_or(RoundKind::Initial)
    }

    fn from_item(i: &Item) -> Option<Self> {
        let mut w: Work = serde_json::from_str(&gs(i, "data")).ok()?;
        w.state = gs(i, "work_state");
        w.offer_id = gs(i, "offer_id");
        w.offer_device = gs(i, "offer_device");
        w.offer_until = gn(i, "offer_until");
        w.raw = gs(i, "data");
        Some(w)
    }
}

/// A run record's local side.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct RunRecord {
    pub run_id: String,
    pub status: String,
    pub executor: Executor,
    pub route_reason: Option<RouteReason>,
    /// Who gave the work to CoderHelm for the assignee, when someone else
    /// did (`assigned_by_other`).
    pub assigned_by: String,
    pub state: Option<LocalState>,
    pub lease: Lease,
    pub round: u32,
    pub kind: RoundKind,
    pub seq: u64,
    pub diff_hash: String,
    pub base_sha: String,
    pub device: String,
    pub person: String,
    pub person_name: String,
    pub machine_name: String,
    pub fallback_at: i64,
    /// When the stuck-run sweep ended it because nobody did what it waited
    /// for (`local_wait_ended`, empty otherwise): Retry goes on with it.
    /// Whatever else goes on with the run takes it away.
    pub wait_ended: String,
    /// The follow-up round it ended with, off its person's queue since: Retry
    /// or the next review goes on with what it was for. It goes when either
    /// does, and with the pull request.
    pub ended_round: Option<Box<Work>>,
    /// Since when the round waits for its person, who interrupted it at the
    /// machine (Unix seconds); 0 while it works.
    pub interrupted_at: i64,
    pub updated_at: String,
    pub resets_at: String,
    /// How the last round ended on the machine (`local_end_code`, the
    /// runner's stable code, as `R-CLAUDE-SIGNED-OUT`), for the run page.
    pub end_code: String,
    pub trust: String,
    pub gate: Vec<runner_api::upload::GateNote>,
    pub rounds: Vec<runner_api::machines::RoundView>,
    /// The list as it was read, which a write in its place is held against.
    pub rounds_read: String,
    pub repo: String,
    pub ticket_key: String,
    pub assignee_id: String,
    pub held_upload: String,
    /// The round's finished work on its way to its branch
    /// (`local_landing`, [`super::landing`]).
    pub landing: Option<super::LandMessage>,
    /// The round's last accepted work, still on its way
    /// (`local_checkpoint`).
    pub checkpoint: String,
    /// When it was sent, and by which machine; 0 when that was before runs
    /// kept it.
    pub sent_at: i64,
    pub sent_machine: String,
    /// The checkpoint that went on in the cloud ([`WORK_WENT`]).
    pub work_went: String,
    /// The checkpoint that the claimed round goes on from
    /// ([`GOES_ON_FROM`]).
    pub goes_on_from: String,
    /// The one it began without ([`BEGAN_WITHOUT`]).
    pub began_without: String,
    /// The one that somebody's copy was made without
    /// ([`super::given::KEPT_LEFT_OUT`]).
    pub left_out: String,
    /// Where the work sent for the run is ([`super::sent`]).
    pub kept: super::sent::Kept,
    /// The commits CoderHelm wrote from its machines' work
    /// ([`super::landing::OWN`]).
    pub own_commits: Vec<super::landing::Own>,
    /// Whose machines wrote some of its work ([`super::wrote`]).
    pub wrote: super::wrote::Wrote,
    /// Other repositories the round may read (`local_repos`, from its
    /// brief), for the run token's `repos` claim at each renewal.
    pub repos: Vec<String>,
    /// Each round's evidence digest (`local_evidence`), oldest first.
    pub evidence: Vec<super::evidence::Digest>,
    /// Bumped by each evidence post (`local_ev_n`): the next post's write
    /// must find the number its record read.
    pub ev_n: u64,
    /// The machine passed it, CI failed it (`local_differs`).
    pub differs: Option<runner_api::evidence::Differs>,
    /// Where the run started (`local` or `cloud`), and the machine, from
    /// its first claim (sticky follow-through).
    pub origin_executor: String,
    pub origin_device: String,
    /// The run's own choice for its follow-ups: `cloud`, `local_once` or
    /// empty.
    pub follow_choice: String,
    /// Why it codes where it does (`route_why`), from the hand-off.
    pub route_why: Option<runner_api::machines::WhereWhy>,
    /// Where someone chose its coding step goes while it planned
    /// (`route_choice`: `local` or `cloud`), and who (`route_choice_by`).
    pub route_choice: String,
    pub route_choice_by: String,
    /// The ticket's assignee as the run started: the member
    /// (`route_assignee`), the tracker's account (`route_assignee_account`)
    /// and the give's one-off route (`route_override`). Present on runs that
    /// route at the hand-off after their plan.
    pub route_assignee: Option<String>,
    pub route_assignee_account: String,
    pub route_override: String,
    /// Team work ("Where work runs"): its kind (`team_kind`), what it is
    /// for (`team_what`), and the admin who routed it (`team_by`,
    /// `team_by_id`). Empty for a person's own run.
    pub team_kind: Option<runner_api::team_work::WorkKind>,
    pub team_what: String,
    pub team_by: String,
    pub team_by_id: String,
    /// A person's move of a cloud-routed run to a machine before coding
    /// starts (`move_ask`), while it is on its way or once it took
    /// (`super::move_run`).
    pub move_ask: Option<super::move_run::MoveAsk>,
    /// The branch its person gave it back on, until the run goes on from it
    /// ([`super::given`]).
    pub given_branch: String,
    /// Who took the run over last (their user id): it stays after they gave
    /// it back, since their changes may be on the branch.
    pub taken_by: String,
    /// When a worker last began to ([`super::given::START_AT`]).
    pub given_start_at: i64,
    /// When the cloud's coder first wrote to the run's branch
    /// (`cloud_code_started_at`): from then on the run stays in the cloud.
    pub cloud_code_started_at: i64,
    /// Where the run may still move before coding (`can_move`, kept at
    /// the hand-off): `any`, `machine` (only a chosen machine) or empty.
    pub can_move: String,
    /// What Claude used on the person's machine, on their own plan
    /// (`machine_usage`): apart from the run's own tokens and cost, which
    /// count the cloud alone and which every limit and bill reads.
    pub machine_usage: runner_api::usage::MachineUsage,
}

impl RunRecord {
    /// The work a machine sent and nobody went on from yet, which the waiting
    /// round `w` goes on from.
    pub fn sent_for(&self, w: &Work) -> Option<&str> {
        self.sent_in(w.kind(), w.round).filter(|_| !w.checks)
    }

    /// The same for the cloud, which takes the run's own round now.
    pub fn sent_work(&self) -> Option<&str> {
        self.sent_in(self.kind, self.round)
    }

    /// The same for the round `round` of `kind`. A plan writes no code, and a
    /// conflict is settled by itself: the work waits for the round after it.
    fn sent_in(&self, kind: RoundKind, round: u32) -> Option<&str> {
        use RoundKind::{CiFix, HumanReview, ReviewFix};
        let fixes = matches!(self.kind, ReviewFix | HumanReview | CiFix);
        // Sent before the run named when, and what went to the cloud: its coder
        // has it, or an earlier round's fix does.
        let theirs = !fixes && self.cloud_code_started_at > 0;
        (super::sent::goes_on(kind)
            && self.landing.is_none()
            && !theirs
            && (self.sent_at > 0 || super::sent::round_of(&self.checkpoint) == Some(round))
            && !self.checkpoint.is_empty()
            && self.checkpoint != self.work_went)
            .then_some(self.checkpoint.as_str())
    }

    /// The same, in words.
    pub fn sent_before(&self) -> runner_api::goes_on::SentBefore {
        let at = chrono::DateTime::from_timestamp(self.sent_at, 0);
        runner_api::goes_on::SentBefore {
            at: at
                .filter(|_| self.sent_at > 0)
                .map(|t| t.to_rfc3339())
                .unwrap_or_default(),
            machine: self.sent_machine.clone(),
        }
    }

    /// Whether the run ended with the round `w` in it, so no machine may
    /// begin it. A review or a red check brings a run back that ended: a
    /// round made since then is a new one.
    pub fn round_over(&self, w: &Work) -> bool {
        use crate::run_status::{ended_by_person, FAILED, RETRIED};
        let made_before = |at: &str| {
            let time = |t: &str| chrono::DateTime::parse_from_rfc3339(t).ok();
            match (time(&w.created_at), time(at)) {
                (Some(made), Some(at)) => made <= at,
                _ => true,
            }
        };
        ended_by_person(&self.status)
            || !self.wait_ended.is_empty() && made_before(&self.wait_ended)
            || self.status == FAILED && !w.follow_up
            || self.status == RETRIED && !w.since_retry
    }

    /// Whether Retry, or the next review, goes on with the follow-up `w` that
    /// it ended with.
    pub fn keeps_round(&self, w: &Work) -> bool {
        use crate::run_status::{ended_by_person, RETRIED};
        w.follow_up
            && !self.wait_ended.is_empty()
            && !ended_by_person(&self.status)
            && self.status != RETRIED
    }

    /// Whether its person left the round interrupted as long as a run waits
    /// for them.
    pub fn interrupted_too_long(&self, now: i64) -> bool {
        self.interrupted_at > 0 && now - self.interrupted_at >= PERSON_WAIT_SECS
    }

    /// "Team work": Security fix for ..., routed by ...", for team work.
    pub fn team_line(&self) -> Option<String> {
        self.team_kind
            .map(|k| runner_api::team_work::line(k, &self.team_what, &self.team_by))
    }
}

/// The repository a run works in: `repo`, which every step keeps current.
/// `repo_owner` and `repo_name` say what the ticket came with: empty when
/// CoderHelm chose the repository, and the first one after a run moved.
fn run_repo(i: &Item) -> String {
    let known =
        |r: &str| matches!(r.split_once('/'), Some((o, n)) if !o.is_empty() && !n.is_empty());
    let now = gs(i, "repo");
    if known(&now) {
        return now;
    }
    format!("{}/{}", gs(i, "repo_owner"), gs(i, "repo_name"))
        .trim_matches('/')
        .to_string()
}

impl RunRecord {
    /// Whether a round of the run is queued for a machine or a machine has it.
    pub fn is_with_a_machine(&self) -> bool {
        use LocalState::{MovedToCloud, Pushed};
        self.executor == Executor::Local
            && !matches!(self.state, None | Some(Pushed | MovedToCloud))
    }

    pub fn from_item(i: &Item) -> Self {
        RunRecord {
            run_id: gs(i, "run_id"),
            status: gs(i, "status"),
            executor: if gs(i, "executor") == "local" {
                Executor::Local
            } else {
                Executor::Cloud
            },
            route_reason: RouteReason::parse(&gs(i, "route_reason")),
            assigned_by: gs(i, "assigned_by"),
            state: parse_state(&gs(i, "local_state")),
            lease: Lease {
                epoch: gn(i, "lease_epoch").max(0) as u64,
                holder: gs(i, "lease_holder"),
                until: gn(i, "lease_until"),
            },
            round: gn(i, "local_round").max(0) as u32,
            kind: parse_kind(&gs(i, "local_round_kind")),
            seq: gn(i, "local_seq").max(0) as u64,
            diff_hash: gs(i, "local_diff_hash"),
            base_sha: gs(i, "local_base_sha"),
            device: gs(i, "runner_device"),
            person: gs(i, "runner_person"),
            person_name: gs(i, "runner_person_name"),
            machine_name: gs(i, "runner_machine"),
            fallback_at: gn(i, "local_fallback_at"),
            wait_ended: gs(i, WAIT_ENDED),
            ended_round: serde_json::from_str(&gs(i, ENDED_ROUND)).ok(),
            interrupted_at: gn(i, INTERRUPTED_AT),
            updated_at: gs(i, "updated_at"),
            resets_at: gs(i, "local_resets_at"),
            end_code: gs(i, "local_end_code"),
            trust: gs(i, "local_trust"),
            gate: serde_json::from_str(&gs(i, "local_gate")).unwrap_or_default(),
            rounds: serde_json::from_str(&gs(i, super::rounds::FIELD)).unwrap_or_default(),
            rounds_read: gs(i, super::rounds::FIELD),
            repo: run_repo(i),
            repos: gs(i, "local_repos")
                .split(',')
                .map(|r| r.trim().to_string())
                .filter(|r| !r.is_empty())
                .collect(),
            ticket_key: gs(i, "ticket_id"),
            assignee_id: gs(i, "assignee_id"),
            held_upload: gs(i, "local_held_upload"),
            // One kept for an earlier epoch isn't the run's any more.
            landing: serde_json::from_str(&gs(i, super::landing::FIELD))
                .ok()
                .filter(|_| {
                    i.contains_key(super::landing::EPOCH)
                        && gn(i, super::landing::EPOCH) == gn(i, "lease_epoch")
                }),
            checkpoint: gs(i, "local_checkpoint"),
            sent_at: gn(i, SENT_AT),
            sent_machine: gs(i, SENT_MACHINE),
            work_went: gs(i, WORK_WENT),
            goes_on_from: gs(i, GOES_ON_FROM),
            began_without: gs(i, BEGAN_WITHOUT),
            left_out: gs(i, super::given::KEPT_LEFT_OUT),
            kept: super::sent::Kept::from_item(i),
            wrote: super::wrote::Wrote::from_item(i),
            own_commits: serde_json::from_str(&gs(i, super::landing::OWN)).unwrap_or_default(),
            evidence: serde_json::from_str(&gs(i, "local_evidence")).unwrap_or_default(),
            ev_n: gn(i, "local_ev_n").max(0) as u64,
            differs: serde_json::from_str(&gs(i, "local_differs")).ok(),
            origin_executor: gs(i, "origin_executor"),
            origin_device: gs(i, "origin_device"),
            follow_choice: gs(i, "local_follow_choice"),
            route_why: runner_api::machines::WhereWhy::parse(&gs(i, "route_why")),
            route_choice: gs(i, "route_choice"),
            route_choice_by: gs(i, "route_choice_by"),
            route_assignee: i.get("route_assignee").and_then(|v| v.as_s().ok()).cloned(),
            route_assignee_account: gs(i, "route_assignee_account"),
            route_override: gs(i, "route_override"),
            team_kind: runner_api::team_work::WorkKind::parse(&gs(i, "team_kind")),
            team_what: gs(i, "team_what"),
            team_by: gs(i, "team_by"),
            team_by_id: gs(i, "team_by_id"),
            move_ask: serde_json::from_str(&gs(i, "move_ask")).ok(),
            given_branch: gs(i, super::given::BRANCH),
            taken_by: gs(i, "local_taken_over_by"),
            given_start_at: gn(i, super::given::START_AT),
            cloud_code_started_at: gn(i, "cloud_code_started_at"),
            can_move: gs(i, "can_move"),
            machine_usage: serde_json::from_str(&gs(i, "machine_usage")).unwrap_or_default(),
        }
    }
}

/// The run record's fields for a machine's tokens: the rounds as JSON, and
/// their sums as numbers for lists and Analytics. None of them is a name a
/// limit, a budget or a bill reads (`tokens_in`, `tokens_out`,
/// `cache_read_tokens`, `cache_write_tokens`, `cost_usd`).
pub fn machine_usage_sets(
    u: &runner_api::usage::MachineUsage,
) -> Vec<(&'static str, AttributeValue)> {
    let num = |v: u64| AttributeValue::N(v.to_string());
    vec![
        (
            "machine_usage",
            s(&serde_json::to_string(u).unwrap_or_default()),
        ),
        ("machine_input_tokens", num(u.total.input_tokens)),
        ("machine_cache_read_tokens", num(u.total.cache_read_tokens)),
        ("machine_output_tokens", num(u.total.output_tokens)),
    ]
}

/// A person's saved settings: none saved reads as the defaults; a saved
/// record that doesn't read is an error, never "everything off" (a default
/// here turns team work, MCP servers and allowed commands off and a later
/// save writes that over the person's choices).
pub(crate) fn settings_from(
    item: Option<&Item>,
) -> Result<runner_api::machines::PersonSettings, String> {
    let Some(i) = item else {
        return Ok(Default::default());
    };
    let data = gs(i, "data");
    if data.is_empty() {
        return Ok(Default::default());
    }
    serde_json::from_str::<runner_api::machines::PersonSettings>(&data)
        .map(runner_api::machines::PersonSettings::upgraded)
        .map_err(|e| format!("saved settings don't read: {e}"))
}

#[cfg(test)]
mod settings_read {
    use super::*;

    #[test]
    fn saved_settings_that_dont_read_are_an_error_not_defaults() {
        assert_eq!(settings_from(None).unwrap(), Default::default());
        let mut i: Item = HashMap::new();
        i.insert("data".into(), AttributeValue::S("{\"team_work\": ".into()));
        let e = settings_from(Some(&i)).unwrap_err();
        assert!(e.contains("saved settings don't read"), "{e}");
        i.insert("data".into(), AttributeValue::S("{}".into()));
        assert_eq!(settings_from(Some(&i)).unwrap(), Default::default());
    }
}

#[cfg(test)]
mod run_rows {
    use super::*;

    fn row(f: &[(&str, &str)]) -> Item {
        f.iter()
            .map(|(k, v)| (k.to_string(), AttributeValue::S(v.to_string())))
            .collect()
    }

    #[test]
    fn a_run_works_in_the_repository_it_is_in_now() {
        // CoderHelm chose it: the ticket named none.
        let chosen = row(&[
            ("repo", "fernway/shop"),
            ("repo_owner", ""),
            ("repo_name", ""),
        ]);
        assert_eq!(RunRecord::from_item(&chosen).repo, "fernway/shop");
        let moved = row(&[
            ("repo", "fernway/api"),
            ("repo_owner", "fernway"),
            ("repo_name", "shop"),
        ]);
        assert_eq!(RunRecord::from_item(&moved).repo, "fernway/api");
        let plain = row(&[
            ("repo", "/"),
            ("repo_owner", "fernway"),
            ("repo_name", "shop"),
        ]);
        assert_eq!(RunRecord::from_item(&plain).repo, "fernway/shop");
        assert_eq!(RunRecord::from_item(&row(&[])).repo, "");
    }

    /// A run that waits, or that a machine works on, holds its ticket until
    /// its time is up, and never for good.
    #[test]
    fn a_run_that_waits_is_alive_until_its_time_is_up() {
        let at: chrono::DateTime<chrono::Utc> = "2026-12-22T09:00:00Z".parse().unwrap();
        let began = at.timestamp();
        let person = PERSON_WAIT_SECS / 3600;
        for (state, to_cloud, lease, hours, waits) in [
            ("waiting_for_machine", 5, 0, 5, Some(Wait::Machine)),
            ("offered", 0, 0, person, Some(Wait::Machine)),
            ("limit", 9, 0, 9, Some(Wait::PlanReset)),
            // Interrupted, and its session is gone.
            ("awaiting_start", 0, 0, person, Some(Wait::Start)),
            // Interrupted, and its session is there, or was until the cloud's
            // time.
            ("interrupted", 1, 6, 6, Some(Wait::Interrupted)),
            ("interrupted", 22, 6, 22, Some(Wait::Interrupted)),
            ("held_files", 1, 0, person, Some(Wait::Files)),
            ("running", 1, 6, 6, None),
        ] {
            let mut i = row(&[
                ("updated_at", "2026-12-22T09:00:00Z"),
                ("local_state", state),
            ]);
            for (k, h) in [("local_fallback_at", to_cloud), ("lease_until", lease)] {
                let v = if h == 0 { 0 } else { began + h * 3600 };
                i.insert(k.into(), n(v));
            }
            let then = |m: i64| at + chrono::Duration::minutes(hours * 60 + m);
            assert_eq!(idle_hours(&i, then(-1)), 0, "{state} {hours}");
            assert_eq!(waits_for(&i, then(-1).timestamp()), waits, "{state}");
            assert_eq!(idle_hours(&i, then(11)), hours, "{state} {hours}: it ends");
            assert_eq!(waits_for(&i, then(11).timestamp()), None, "{state}");
        }
        // Nobody has it: only what it did itself counts.
        for state in ["running", "checking", "pushed", "moved_to_cloud", ""] {
            assert_eq!(waits_until(&row(&[("local_state", state)])), 0, "{state}");
        }
    }

    /// A plan that was interrupted begins again, also in the cloud.
    #[test]
    fn a_round_goes_on_from_sent_work_until_somebody_did() {
        const KEY: &str = "local-runs/1/R/2/checkpoint.json";
        let has = |more: &[(&str, &str)], kind, checks| {
            let mut all = vec![("local_checkpoint", KEY), ("local_round_kind", "initial")];
            all.extend(more);
            let w = Work {
                round: 2,
                kind: Some(kind),
                checks,
                ..Default::default()
            };
            RunRecord::from_item(&row(&all)).sent_for(&w).is_some()
        };
        for (kind, on) in [
            (RoundKind::Initial, true),
            (RoundKind::CiFix, true),
            (RoundKind::Plan, false),
            (RoundKind::Conflict, false),
        ] {
            assert_eq!(has(&[], kind, false), on, "{kind:?}");
        }
        // The round that checks finished work brings it itself.
        assert!(!has(&[], RoundKind::Initial, true));
        // The cloud went on from it, and then a machine sent more.
        assert!(!has(&[(WORK_WENT, KEY)], RoundKind::CiFix, false));
        assert!(has(&[(WORK_WENT, "")], RoundKind::CiFix, false));
        assert!(!has(&[("local_checkpoint", "")], RoundKind::Initial, false));
    }

    /// A run from before runs kept when work was sent never took it off once
    /// the cloud had it: what an earlier round sent isn't this one's. A round
    /// that waits since then goes on from its own.
    #[test]
    fn an_older_run_goes_on_only_from_the_rounds_own_work() {
        for (kind, sent_in, round, at, on) in [
            ("initial", 1, 1, 0, true),
            ("initial", 1, 2, 0, false),
            ("ci_fix", 2, 2, 0, true),
            ("ci_fix", 2, 3, 0, false),
            ("ci_fix", 2, 3, 1766600000, true),
        ] {
            let key = Tables::blob_key("TEAM#1", "R", sent_in, "checkpoint");
            let mut i = row(&[("local_checkpoint", &key), ("local_round_kind", kind)]);
            i.insert("local_round".into(), n(round as i64));
            i.insert(SENT_AT.into(), n(at));
            let w = Work {
                round,
                kind: Some(RoundKind::CiFix),
                ..Default::default()
            };
            let rec = RunRecord::from_item(&i);
            assert_eq!(rec.sent_for(&w).is_some(), on, "{kind} {sent_in} {round}");
            assert_eq!(rec.sent_work().is_some(), on, "{kind} {sent_in} {round}");
        }
    }

    /// The sweep ends what waits for a person, after the same time.
    #[test]
    fn the_sweep_waits_for_a_person_as_long() {
        let sweep = include_str!("../../../../lambda/stuck-run-cleanup/handler.py");
        let hours = PERSON_WAIT_SECS / 3600;
        let line = format!("LOCAL_PERSON_WAIT_HOURS = {hours}\n");
        assert!(sweep.contains(&line), "{line}");
        let field = format!("WAIT_ENDED_FIELD = \"{WAIT_ENDED}\"\n");
        assert!(sweep.contains(&field), "{field}");
    }

    /// What it ends so stays ended until its person says go on: the sweep of
    /// failed runs takes the words for no error it gets past by itself.
    #[test]
    fn a_wait_that_ended_is_not_resumed_by_itself() {
        for said in [
            "This run waited 3 days for someone to start it again on its machine or in the cloud, and nobody did. Nothing was removed: the work it sent from the machine is kept, and Retry goes on from it in CoderHelm's cloud.",
            "This run waited 3 days for someone to keep or drop its files, and nobody did. Nothing was removed: its work is kept, and Retry asks about the files again.",
            "This run waited 3 days for someone to start it again on its machine or in the cloud, and nobody did. It had sent no work from the machine yet, and Retry goes on in CoderHelm's cloud.",
            "This run waited 3 days for someone to start it again on its machine or in the cloud, and nobody did. It was still planning, and Retry plans it in CoderHelm's cloud.",
            "This run waited 3 days for its machine to take it, and it never did. It had sent no work from the machine yet, and Retry goes on in CoderHelm's cloud.",
        ] {
            let kind = crate::run_recovery::classify(said).kind;
            assert!(!kind.resumable(), "{kind:?}: {said}");
        }
    }
}
