//! The one sender of runs' notifications. The gateway (a question, a
//! limit, a start, a refused upload) and the worker (a plan, a pull
//! request, a fix, a move to the cloud, and every run in the cloud:
//! [`super::cloud`]) both tell a person through [`tell`], so every moment
//! gets the same choices, dedupe, links and emails.
//!
//! - **Once per state change.** [`tell`] first claims
//!   `LOCAL_SENT#<key>` (`runner_api::notify::key`) with a conditional put:
//!   a second tell of the same change (the question asked, then the round
//!   parked on it) does nothing.
//! - **Not what they already see.** A person with the run's page in front of
//!   them is told nothing about it ([`super::seen`]), and what waits is
//!   dropped once it no longer needs them.
//! - **Desktop.** One notice for all the person's machines (none, or none
//!   that can show it: the other channels only)
//!   (`LOCAL_NOTICE#<person>#<key>`), never deleted when read: each machine
//!   that polls gets it until it acknowledges it ([`offer`]), for
//!   [`OFFER_AGAIN_SECS`]. A check queued for then ([`check`]) marks it
//!   undelivered when no machine showed it. Moments of one run within [`BATCH_SECS`] that no machine took
//!   yet become one notice.
//! - **Email is the last resort** ([`mail_waiting`]). Only what needs the
//!   person ([`Moment::may_email`]) is kept for one, for
//!   [`wire::EMAIL_AFTER_SECS`]. Then it is dropped if it was answered, or if
//!   they opened the run, read its line or used CoderHelm since; what is
//!   left goes in one email. `LOCAL_MAIL_DAY#<person>` leaves
//!   [`wire::EMAIL_GAP_SECS`] between two and allows [`wire::EMAILS_A_DAY`];
//!   `LOCAL_MAILED#<key>` claims each moment once; 3 tries with a backoff;
//!   an unsubscribe header.
//! - **Quiet hours.** What they hold waits for their end (a pending record
//!   and a check queued for then, [`release`]), or for the digest when it is
//!   on.
//! - **Inbox.** Every moment told is kept in the person's inbox
//!   ([`super::inbox`]) before the channels are looked at, quiet hours or
//!   not, for the bell in the dashboard's top bar.
//! - **Health.** Each channel's last delivery and last failure
//!   (`LOCAL_HEALTH#<person>`) for the settings page.

use std::collections::{BTreeMap, HashMap};

use aws_sdk_dynamodb::types::AttributeValue;
use chrono::Utc;
use runner_api::notify::{
    self as wire, Channel, ChannelHealth, DesktopHealth, Moment, Notice, NoticeAck, BATCH_SECS,
    OFFER_AGAIN_SECS,
};
use serde::{Deserialize, Serialize};
use tracing::warn;

use super::links::{self, Page};
use super::notify::{self as nt, Pending, NOTICE_PREFIX};

const SENT_PREFIX: &str = "LOCAL_SENT#";
const MAILED_PREFIX: &str = "LOCAL_MAILED#";
const MAIL_DAY_PREFIX: &str = "LOCAL_MAIL_DAY#";
const HEALTH_PREFIX: &str = "LOCAL_HEALTH#";
/// How long a notice record is kept (its delivery shows on the settings
/// page meanwhile).
const NOTICE_DAYS: i64 = 2;
/// A dedupe claim lasts this long.
const CLAIM_DAYS: i64 = 30;
/// The unsubscribe purpose of a moment's email: `local_moment:<moment>`.
pub const MOMENT_PURPOSE: &str = "local_moment:";
/// In place of the moment, for an email about several runs: its link turns
/// off every email about runs.
pub const ALL_MOMENTS: &str = "all";
/// Email tries, and the wait before each retry.
pub const EMAIL_TRIES: usize = 3;

/// What the sender works with: the same on the gateway and the worker.
pub struct Ctx<'a> {
    pub dynamo: &'a aws_sdk_dynamodb::Client,
    /// The settings table (choices, notices, pending records, claims).
    pub table: &'a str,
    /// The users table (the person's email address).
    pub users_table: &'a str,
    /// The runs table (whether a held moment still stands).
    pub runs_table: &'a str,
    pub mail: crate::mail::Sender<'a>,
    pub sqs: &'a aws_sdk_sqs::Client,
    /// The worker's queue the delivery checks go to (empty: none queued).
    pub queue_url: &'a str,
    /// Signs the unsubscribe links (empty: no email).
    pub jwt_secret: &'a str,
    /// The app's address.
    pub app_url: &'a str,
    /// Milliseconds before the first email retry (doubled each time).
    pub retry_ms: u64,
    /// The deployment's secrets key, which seals the team's Web Push key.
    /// `None`: this install doesn't send Web Push.
    pub kms: Option<crate::mcp_credentials::Kms<'a>>,
}

/// One moment of one run, for one person.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tell<'a> {
    pub team: &'a str,
    /// `USER#...`.
    pub person: &'a str,
    pub moment: Moment,
    /// The fixed words' code (`runner_api::notify::KINDS`).
    pub kind: &'a str,
    pub ticket_key: &'a str,
    pub run_id: &'a str,
    pub round: u32,
    /// What moved: the round's epoch, or 0.
    pub version: u64,
}

impl Tell<'_> {
    pub fn key(&self) -> String {
        wire::key(self.run_id, self.round, self.moment, self.version)
    }
}

/// What [`tell`] did.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Told {
    /// The same change was told before: nothing sent.
    pub duplicate: bool,
    pub desktop: bool,
    /// Kept to be emailed, if it still needs them later.
    pub email: bool,
    /// Pushed to at least one of the person's phones or browsers.
    pub push: bool,
    pub digest: bool,
    /// Held for the end of quiet hours.
    pub later: bool,
    /// Kept in the person's inbox (the dashboard's bell).
    pub inbox: bool,
    /// Nothing sent: they have the run's page in front of them.
    pub looking: bool,
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}
fn n(v: i64) -> AttributeValue {
    AttributeValue::N(v.to_string())
}
fn now() -> i64 {
    Utc::now().timestamp()
}
fn rfc(t: i64) -> String {
    chrono::DateTime::from_timestamp(t, 0)
        .unwrap_or_default()
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}
fn dynamo_err(e: impl std::error::Error + 'static) -> String {
    aws_sdk_dynamodb::error::DisplayErrorContext(e).to_string()
}

/// Claims `sk` once (conditional put). True for the first claim; false when
/// claimed before, or when the claim couldn't be written (nothing is sent
/// twice).
async fn claim(ctx: &Ctx<'_>, team: &str, sk: &str) -> bool {
    ctx.dynamo
        .put_item()
        .table_name(ctx.table)
        .item("pk", s(team))
        .item("sk", s(sk))
        .item("ttl", n(now() + CLAIM_DAYS * 86_400))
        .condition_expression("attribute_not_exists(sk)")
        .send()
        .await
        .is_ok()
}

/// Tell the person about a moment of their run, on the channels
/// their choices say now. Once per state change.
pub async fn tell(ctx: &Ctx<'_>, t: &Tell<'_>) -> Told {
    let mut told = Told::default();
    if t.person.is_empty() || t.run_id.is_empty() {
        return told;
    }
    let key = t.key();
    if !claim(ctx, t.team, &format!("{SENT_PREFIX}{key}")).await {
        told.duplicate = true;
        return told;
    }
    if on_the_run_page(t.moment)
        && super::seen::looking(ctx.dynamo, ctx.table, t.team, t.run_id, t.person).await
    {
        told.looking = true;
        return told;
    }
    let link_path = links::for_kind(t.moment, t.kind, t.run_id).path();
    // The inbox first, whatever the channels: the one place every moment
    // is kept, so it never depends on a machine or a permission.
    let line = super::inbox::Line {
        key: key.clone(),
        kind: t.kind.to_string(),
        moment: Some(t.moment),
        ticket_key: t.ticket_key.to_string(),
        run_id: t.run_id.to_string(),
        link: link_path.clone(),
        at: now(),
    };
    match super::inbox::keep(ctx.dynamo, ctx.table, t.team, t.person, &line).await {
        Ok(()) => told.inbox = true,
        Err(e) => warn!(run_id = t.run_id, error = %e, "Local runs: an inbox line wasn't kept"),
    }
    if wire::bell_only(t.kind) {
        return told;
    }
    let choices = nt::choices(ctx.dynamo, ctx.table, t.team, t.person).await;
    let mut r = nt::route(&choices, t.moment, Utc::now());
    for c in &r.now {
        match c {
            Channel::Desktop if !desktop_shows(ctx, t.team, t.person).await => {
                // The machine asks before a start, and none can: the
                // question may need an email like any other.
                r.email |= t.moment == Moment::AskStart;
            }
            Channel::Desktop => match put_notice(ctx, t, &key).await {
                Ok(()) => told.desktop = true,
                Err(e) => warn!(run_id = t.run_id, error = %e, "Local runs: a notice wasn't kept"),
            },
            Channel::Push => {
                told.push = push(
                    ctx,
                    t.team,
                    t.person,
                    t.moment,
                    t.kind,
                    t.ticket_key,
                    t.run_id,
                )
                .await;
            }
            Channel::Email | Channel::Digest => {}
        }
    }
    let pending = |channel: Channel, release_at: i64| Pending {
        id: ulid::Ulid::new().to_string(),
        person_id: t.person.to_string(),
        moment: t.moment,
        channel,
        kind: t.kind.to_string(),
        ticket_key: t.ticket_key.to_string(),
        run_id: t.run_id.to_string(),
        link: link_path.clone(),
        at: now(),
        key: key.clone(),
        release_at,
    };
    if r.digest {
        match nt::put_pending(ctx.dynamo, ctx.table, t.team, &pending(Channel::Digest, 0)).await {
            Ok(()) => told.digest = true,
            Err(e) => warn!(run_id = t.run_id, error = %e, "Local runs: a digest item wasn't kept"),
        }
    }
    if r.email {
        let at = now() + wire::EMAIL_AFTER_SECS;
        match nt::put_pending(ctx.dynamo, ctx.table, t.team, &pending(Channel::Email, at)).await {
            Ok(()) => {
                told.email = true;
                queue(ctx, t.team, t.person, NoticeCheck::Release, at - now()).await;
            }
            Err(e) => warn!(run_id = t.run_id, error = %e, "Local runs: an email wasn't kept"),
        }
    }
    if let Some(at) = r.release_at {
        let at = at.timestamp();
        for c in &r.later {
            if let Err(e) = nt::put_pending(ctx.dynamo, ctx.table, t.team, &pending(*c, at)).await {
                warn!(run_id = t.run_id, error = %e, "Local runs: a held moment wasn't kept");
            } else {
                told.later = true;
            }
        }
        if told.later {
            queue(ctx, t.team, t.person, NoticeCheck::Release, at - now()).await;
        }
    }
    told
}

/// Moments the run's page shows as they happen.
fn on_the_run_page(m: Moment) -> bool {
    matches!(m, Moment::NeedsAnswer | Moment::Failed | Moment::PrReady)
}

/// Whether a kept moment still needs the person, or is still news: the
/// question unanswered, the run still ended without a result, the pull
/// request still open. A run that can't be read is told about.
pub async fn stands(ctx: &Ctx<'_>, team: &str, p: &Pending) -> bool {
    if p.run_id.is_empty() {
        return true;
    }
    let run = match super::cloud::read_run(ctx, team, &p.run_id).await {
        Ok(run) => run,
        Err(e) => {
            warn!(run_id = p.run_id, error = %e, "The run wasn't read before a kept notice was sent");
            return true;
        }
    };
    // A card outlives a run that was closed or cancelled; nobody needs to
    // answer it then.
    let approval = p.moment == Moment::NeedsAnswer
        && p.kind == "needs_approval"
        && !super::cloud::over(&run)
        && super::cloud::approval_open(ctx, team, &p.run_id).await;
    approval || run_stands(p.moment, &run)
}

/// Pure: [`stands`], from the run's record.
fn run_stands(moment: Moment, run: &HashMap<String, AttributeValue>) -> bool {
    use crate::run_status as rs;
    let get = |k: &str| {
        run.get(k)
            .and_then(|v| v.as_s().ok())
            .map(String::as_str)
            .unwrap_or("")
    };
    let status = get("status");
    // A round on a machine says it waits, or was refused, in its own state.
    let machine = |states: &[&str]| !over(status) && states.contains(&get("local_state"));
    match moment {
        Moment::NeedsAnswer => {
            matches!(status, rs::NEEDS_INPUT | rs::NEEDS_OUTSIDE_CHANGE)
                || machine(&["needs_answer"])
        }
        Moment::Failed => status == rs::FAILED || machine(&["refused"]),
        Moment::AskStart => {
            machine(&["queued", "awaiting_start", "offered", "waiting_for_machine"])
        }
        Moment::PrReady => !over(status) && !matches!(get("pr_outcome"), "merged" | "closed"),
        _ => !over(status),
    }
}

/// Pure: the run is done with, by a person or because another took its place.
pub(super) fn over(status: &str) -> bool {
    crate::run_status::OVER.contains(&status)
        || crate::run_status::ENDED_BY_PERSON.contains(&status)
}

/// Whether the person has seen it since: its line read, or the run's page
/// open. `read` is [`super::inbox::read_keys`].
pub async fn seen_since(
    ctx: &Ctx<'_>,
    team: &str,
    p: &Pending,
    read: &std::collections::HashSet<String>,
) -> bool {
    read.contains(&p.key)
        || super::seen::run_seen_at(ctx.dynamo, ctx.table, team, &p.run_id, &p.person_id).await
            >= p.at
}

/// Pure: the person has machines, and every one still on the team says
/// it can't show notifications (its last heartbeat's `desktop` is not ok,
/// or macOS says CoderHelm's notifications are denied).
/// A machine that never said is taken as able to.
pub fn desktop_off(devices: &[super::store::Device], person: &str) -> bool {
    let mine: Vec<&super::store::Device> = devices
        .iter()
        .filter(|d| d.person_id == person && d.active())
        .collect();
    !mine.is_empty()
        && mine.iter().all(|d| {
            d.beat
                .as_ref()
                .and_then(|b| b.desktop.as_ref())
                .is_some_and(|h| !h.ok || h.permission == wire::PERMISSION_DENIED)
        })
}

/// Whether a desktop notification can show anywhere: the person has a
/// machine, and not every one of them says it can't.
async fn desktop_shows(ctx: &Ctx<'_>, team: &str, person: &str) -> bool {
    let Ok(items) = nt::query_all(
        ctx.dynamo,
        ctx.table,
        team,
        super::store::RUNNER_PREFIX,
        None,
    )
    .await
    else {
        // Kept for the machines anyway: the one that polls shows it.
        tracing::warn!("Machines not read for a notice");
        return true;
    };
    let devices: Vec<super::store::Device> = items
        .iter()
        .filter_map(super::store::Device::from_item)
        .collect();
    devices.iter().any(|d| d.person_id == person && d.active()) && !desktop_off(&devices, person)
}

// ── Desktop: notices offered until acknowledged ──────────────────────────

/// A machine was given the notice and hasn't answered yet.
const OFFERED: &str = "offered";

/// A desktop notice as kept.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Kept {
    pub notice: Notice,
    /// When it was first kept (epoch seconds).
    pub at: i64,
    /// Each machine's answer: `offered` (given, not answered yet),
    /// `delivered`, or `failed: <reason>`.
    #[serde(default)]
    pub acks: BTreeMap<String, String>,
    /// `open`, then `delivered` or `undelivered`.
    pub state: String,
    /// Offered to this machine only (a device id; empty: every machine of
    /// the person's). "Open settings on my Mac" goes to the Mac it names.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub device: String,
}

impl Kept {
    /// A machine showed it, or handed it to the system without an answer
    /// (it may be on the screen).
    fn delivered(&self) -> bool {
        self.acks
            .values()
            .any(|v| v == DELIVERED || v.starts_with(HANDED))
    }
}

/// An acknowledgement the system confirmed.
const DELIVERED: &str = "delivered";
/// `handed: <tool>`: shown by a tool that can't tell whether macOS showed
/// it (`osascript`, `terminal-notifier`, a helper before 0.1.3).
const HANDED: &str = "handed: ";

/// The machine a poll comes from, as its acknowledgements are recorded.
#[derive(Debug, Clone, Copy, Default)]
pub struct Answering<'a> {
    pub device: &'a str,
    pub machine_name: &'a str,
    /// The tool the machine said it shows notifications with (the poll's
    /// `desktop.tool`), for acknowledgements that don't name one.
    pub tool: &'a str,
    pub runner_version: &'a str,
    pub mac: bool,
}

/// The stored answer for an acknowledgement, and the one line to act on.
pub fn answer_of(a: &NoticeAck, by: &Answering<'_>) -> (String, String) {
    let target = if by.machine_name.is_empty() {
        "this machine"
    } else {
        by.machine_name
    };
    if !a.shown {
        let why = if a.reason.is_empty() {
            "not shown"
        } else {
            &a.reason
        };
        return (
            format!("failed: {}", crate::truncate_str(why, 200)),
            String::new(),
        );
    }
    let via = if a.via.is_empty() { by.tool } else { &a.via };
    let current = runner_api::at_least(by.runner_version, wire::CONFIRMED_NOTIFY_VERSION);
    if wire::confirmed_via(via) && (current || !by.mac) {
        return (DELIVERED.into(), String::new());
    }
    let fix = if by.mac && !current {
        format!(
            "Runner is out of date ({}): run coderhelm update on {target} for CoderHelm's own notifications. Until then macOS shows them as Script Editor, and hides them when Script Editor isn't allowed in System Settings > Notifications.",
            if by.runner_version.is_empty() { "unknown version" } else { by.runner_version }
        )
    } else {
        format!(
            "{target} handed it to macOS through {via}, which can't tell whether it showed. Run coderhelm update there for CoderHelm's own notifications."
        )
    };
    (
        format!("{HANDED}{}", if via.is_empty() { "unknown" } else { via }),
        fix,
    )
}

fn notice_sk(person: &str, id: &str) -> String {
    format!("{NOTICE_PREFIX}{person}#{id}")
}

async fn get_kept(ctx: &Ctx<'_>, team: &str, person: &str, id: &str) -> Option<(Kept, i64)> {
    get_kept_in(ctx.dynamo, ctx.table, team, person, id).await
}

async fn get_kept_in(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    person: &str,
    id: &str,
) -> Option<(Kept, i64)> {
    let i = dynamo
        .get_item()
        .table_name(table)
        .key("pk", s(team))
        .key("sk", s(&notice_sk(person, id)))
        .consistent_read(true)
        .send()
        .await
        .ok()?
        .item?;
    kept_of(&i)
}

fn kept_of(i: &HashMap<String, AttributeValue>) -> Option<(Kept, i64)> {
    let k = serde_json::from_str::<Kept>(i.get("data")?.as_s().ok()?).ok()?;
    let v = i
        .get("v")
        .and_then(|v| v.as_n().ok())
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    Some((k, v))
}

/// Writes `k` over version `v` (0: a new record). False when it changed
/// meanwhile.
async fn put_kept(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    person: &str,
    k: &Kept,
    v: i64,
) -> Result<bool, String> {
    let data = serde_json::to_string(k).map_err(|e| e.to_string())?;
    let q = dynamo
        .put_item()
        .table_name(table)
        .item("pk", s(team))
        .item("sk", s(&notice_sk(person, &k.notice.id)))
        .item("data", s(&data))
        .item("v", n(v + 1))
        .item("ttl", n(k.at + NOTICE_DAYS * 86_400));
    let q = if v == 0 {
        q.condition_expression("attribute_not_exists(sk)")
    } else {
        q.condition_expression("v = :v")
            .expression_attribute_values(":v", n(v))
    };
    match q.send().await {
        Ok(_) => Ok(true),
        Err(e) if format!("{e:?}").contains("ConditionalCheckFailed") => Ok(false),
        Err(e) => Err(dynamo_err(e)),
    }
}

/// Every notice kept for the person, every page.
async fn all_kept(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    person: &str,
) -> Result<Vec<(Kept, i64)>, String> {
    Ok(nt::query_all(
        dynamo,
        table,
        team,
        &format!("{NOTICE_PREFIX}{person}#"),
        None,
    )
    .await?
    .iter()
    .filter_map(kept_of)
    .collect())
}

/// Keeps the desktop notice: added to a notice of the same run kept in the
/// last minute that no machine took yet, or a new one.
async fn put_notice(ctx: &Ctx<'_>, t: &Tell<'_>, key: &str) -> Result<(), String> {
    let at = now();
    for (mut k, v) in all_kept(ctx.dynamo, ctx.table, t.team, t.person).await? {
        if k.notice.run_id == t.run_id
            && k.state == "open"
            && k.acks.is_empty()
            && at - k.at <= BATCH_SECS
            && k.notice.kind != t.kind
        {
            k.notice.also.push(t.kind.to_string());
            if put_kept(ctx.dynamo, ctx.table, t.team, t.person, &k, v).await? {
                return Ok(());
            }
            break;
        }
    }
    let k = Kept {
        notice: Notice {
            id: key.to_string(),
            kind: t.kind.to_string(),
            ticket_key: t.ticket_key.to_string(),
            run_id: t.run_id.to_string(),
            link: links::for_kind(t.moment, t.kind, t.run_id).url_on(ctx.app_url),
            moment: Some(t.moment),
            also: vec![],
        },
        at,
        acks: BTreeMap::new(),
        state: "open".into(),
        device: String::new(),
    };
    put_kept(ctx.dynamo, ctx.table, t.team, t.person, &k, 0).await?;
    queue(
        ctx,
        t.team,
        t.person,
        NoticeCheck::Offered { id: k.notice.id },
        OFFER_AGAIN_SECS + 5,
    )
    .await;
    Ok(())
}

/// The poll's side: records the machine's acknowledgements, then answers
/// the notices it hasn't acknowledged yet, still offered. A machine that
/// doesn't acknowledge (`acks_supported` false: a runner from before
/// acknowledgements) is taken as having shown what it gets.
#[allow(clippy::too_many_arguments)]
pub async fn offer(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    person: &str,
    by: &Answering<'_>,
    acks: &[NoticeAck],
    acks_supported: bool,
) -> Vec<Notice> {
    let device = by.device;
    for a in acks.iter().take(100) {
        ack(dynamo, table, team, person, by, a).await;
    }
    let t = now();
    let Ok(all) = all_kept(dynamo, table, team, person).await else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (mut k, v) in all {
        if !k.device.is_empty() && k.device != device {
            continue;
        }
        let answered = k.acks.get(device).is_some_and(|a| a != OFFERED);
        if k.state == "open" && t - k.at < OFFER_AGAIN_SECS && !answered {
            if !acks_supported {
                let a = NoticeAck {
                    id: k.notice.id.clone(),
                    shown: true,
                    reason: String::new(),
                    via: String::new(),
                };
                ack(dynamo, table, team, person, by, &a).await;
            } else if !k.acks.contains_key(device) {
                // Taken by a machine: a later moment of the run is its own
                // notice, never folded into one a machine already showed.
                k.acks.insert(device.to_string(), OFFERED.into());
                let _ = put_kept(dynamo, table, team, person, &k, v).await;
            }
            out.push(k.notice);
        }
    }
    out
}

async fn ack(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    person: &str,
    by: &Answering<'_>,
    a: &NoticeAck,
) {
    let (answer, fix) = answer_of(a, by);
    for _ in 0..3 {
        let Some((mut k, v)) = get_kept_in(dynamo, table, team, person, &a.id).await else {
            return;
        };
        if k.acks.get(by.device) == Some(&answer) {
            return;
        }
        k.acks.insert(by.device.to_string(), answer.clone());
        match put_kept(dynamo, table, team, person, &k, v).await {
            // Opening System Settings is no notification: it says nothing
            // about the channel's health.
            Ok(true) if k.notice.kind == wire::OPEN_SETTINGS_KIND => return,
            Ok(true) => {
                let what = k.notice.words().0;
                let target = if by.machine_name.is_empty() {
                    "a machine".to_string()
                } else {
                    by.machine_name.to_string()
                };
                let result = if a.shown {
                    Ok(what.as_str())
                } else {
                    let why = format!("{target}: {}", answer.trim_start_matches("failed: "));
                    record_health(
                        dynamo,
                        table,
                        team,
                        person,
                        Channel::Desktop,
                        Err(&why),
                        &target,
                        &Delivery::default(),
                    )
                    .await;
                    return;
                };
                let via = answer
                    .strip_prefix(HANDED)
                    .map(str::to_string)
                    .unwrap_or_else(|| {
                        if a.via.is_empty() {
                            by.tool.to_string()
                        } else {
                            a.via.clone()
                        }
                    });
                record_health(
                    dynamo,
                    table,
                    team,
                    person,
                    Channel::Desktop,
                    result,
                    &target,
                    &Delivery {
                        via,
                        confirmed: answer == DELIVERED,
                        fix,
                    },
                )
                .await;
                return;
            }
            Ok(false) => continue,
            Err(e) => {
                warn!(error = %e, "Local runs: a notice's acknowledgement wasn't kept");
                return;
            }
        }
    }
}

/// A machine said whether it can show notifications at all.
pub async fn desktop_health(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    person: &str,
    machine_name: &str,
    h: &DesktopHealth,
) {
    if h.ok {
        return;
    }
    let why = if h.reason.is_empty() {
        "notifications didn't show"
    } else {
        &h.reason
    };
    health(
        dynamo,
        table,
        team,
        person,
        Channel::Desktop,
        Err(&format!("{machine_name}: {why}")),
        machine_name,
    )
    .await;
}

// ── Checks the worker runs later ─────────────────────────────────────────

/// A check queued for later (`WorkerMessage::LocalNotice`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "check", rename_all = "snake_case")]
pub enum NoticeCheck {
    /// The notice's offer is over.
    Offered { id: String },
    /// Send what waited for now: quiet hours ended, or an email is due.
    Release,
    /// A run in the cloud asked for this approval while it works
    /// ([`super::cloud::on_approval`]). `person` is empty: the worker reads
    /// whose the run is.
    Approval { approval: String },
}

/// `WorkerMessage::LocalNotice`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NoticeMessage {
    pub team_id: String,
    pub person: String,
    #[serde(flatten)]
    pub check: NoticeCheck,
}

/// The longest SQS delay.
const MAX_HOP_SECS: i64 = 900;

async fn queue(ctx: &Ctx<'_>, team: &str, person: &str, check: NoticeCheck, delay: i64) {
    queue_on(ctx.sqs, ctx.queue_url, team, person, check, delay).await;
}

/// A working run asked for this approval: the worker tells whose run it is
/// ([`NoticeCheck::Approval`]).
pub async fn queue_approval(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    team: &str,
    approval: &str,
) {
    let check = NoticeCheck::Approval {
        approval: approval.to_string(),
    };
    queue_on(sqs, queue_url, team, "", check, 0).await;
}

async fn queue_on(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    team: &str,
    person: &str,
    check: NoticeCheck,
    delay: i64,
) {
    if queue_url.is_empty() {
        return;
    }
    let msg = crate::messages::WorkerMessage::LocalNotice(NoticeMessage {
        team_id: team.to_string(),
        person: person.to_string(),
        check,
    });
    let Ok(body) = serde_json::to_string(&msg) else {
        return;
    };
    if let Err(e) = sqs
        .send_message()
        .queue_url(queue_url)
        .message_body(body)
        .delay_seconds(delay.clamp(0, MAX_HOP_SECS) as i32)
        .send()
        .await
    {
        warn!(error = %aws_sdk_sqs::error::DisplayErrorContext(&e), "Local runs: a notice check wasn't queued");
    }
}

/// The worker's side of a queued check.
pub async fn check(ctx: &Ctx<'_>, m: &NoticeMessage) {
    match &m.check {
        NoticeCheck::Offered { id } => offered(ctx, &m.team_id, &m.person, id).await,
        NoticeCheck::Release => release(ctx, &m.team_id, &m.person).await,
        NoticeCheck::Approval { approval } => {
            super::cloud::approval_asked(ctx, &m.team_id, approval).await;
        }
    }
}

/// A notice's offer is over. Shown by a machine: delivered. Otherwise
/// undelivered; what needs the person has its own email waiting.
pub async fn offered(ctx: &Ctx<'_>, team: &str, person: &str, id: &str) {
    let Some((mut k, v)) = get_kept(ctx, team, person, id).await else {
        return;
    };
    if k.state != "open" {
        return;
    }
    if now() - k.at < OFFER_AGAIN_SECS {
        // Kept again meanwhile (a batch): check when its own offer ends.
        queue(
            ctx,
            team,
            person,
            NoticeCheck::Offered { id: id.to_string() },
            OFFER_AGAIN_SECS - (now() - k.at) + 5,
        )
        .await;
        return;
    }
    if k.delivered() {
        k.state = "delivered".into();
        let _ = put_kept(ctx.dynamo, ctx.table, team, person, &k, v).await;
        return;
    }
    k.state = "undelivered".into();
    let _ = put_kept(ctx.dynamo, ctx.table, team, person, &k, v).await;
    if k.notice.kind == wire::OPEN_SETTINGS_KIND {
        return;
    }
    let why = if k.acks.values().all(|a| a == OFFERED) {
        "No machine showed it within 10 minutes".to_string()
    } else {
        k.acks
            .values()
            .next()
            .map(|a| a.trim_start_matches("failed: ").to_string())
            .unwrap_or_default()
    };
    health(
        ctx.dynamo,
        ctx.table,
        team,
        person,
        Channel::Desktop,
        Err(&why),
        "",
    )
    .await;
}

/// Sends what waited for now (quiet hours over, an email due); checks again
/// later when some still wait.
pub async fn release(ctx: &Ctx<'_>, team: &str, person: &str) {
    let Ok(items) = nt::pending(ctx.dynamo, ctx.table, team, person).await else {
        return;
    };
    let t = now();
    let mut next: Option<i64> = None;
    let (mail, items): (Vec<Pending>, Vec<Pending>) = items
        .into_iter()
        .filter(|p| p.release_at > 0)
        .partition(|p| p.channel == Channel::Email);
    if let Some(at) = mail_waiting(ctx, team, person, mail).await {
        next = Some(at);
    }
    for p in &items {
        if p.release_at > t {
            next = Some(next.map_or(p.release_at, |n| n.min(p.release_at)));
            continue;
        }
        if !stands(ctx, team, p).await {
            nt::delete_pending(ctx.dynamo, ctx.table, team, p).await;
            continue;
        }
        let key = if p.key.is_empty() {
            p.id.clone()
        } else {
            p.key.clone()
        };
        let tl = Tell {
            team,
            person,
            moment: p.moment,
            kind: &p.kind,
            ticket_key: &p.ticket_key,
            run_id: &p.run_id,
            round: 0,
            version: 0,
        };
        match p.channel {
            Channel::Desktop if !desktop_shows(ctx, team, person).await => {}
            Channel::Desktop => {
                if let Err(e) = put_notice(ctx, &tl, &key).await {
                    warn!(error = %e, "Local runs: a held notice wasn't kept");
                    continue;
                }
            }
            Channel::Push => {
                push(
                    ctx,
                    team,
                    person,
                    p.moment,
                    &p.kind,
                    &p.ticket_key,
                    &p.run_id,
                )
                .await;
            }
            Channel::Email | Channel::Digest => continue,
        }
        nt::delete_pending(ctx.dynamo, ctx.table, team, p).await;
    }
    if let Some(at) = next {
        queue(ctx, team, person, NoticeCheck::Release, at - t).await;
    }
}

// ── Email ────────────────────────────────────────────────────────────────

/// The person's email address, when they are an active member.
async fn email_of(ctx: &Ctx<'_>, team: &str, person: &str) -> Option<String> {
    let i = ctx
        .dynamo
        .get_item()
        .table_name(ctx.users_table)
        .key("pk", s(team))
        .key("sk", s(person))
        .send()
        .await
        .ok()?
        .item?;
    let get = |k: &str| {
        i.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    (get("status") != "invited" && !get("email").is_empty()).then(|| get("email"))
}

/// The headers of a one-click unsubscribe (RFC 8058).
pub fn unsubscribe_headers(link: &str) -> Vec<(String, String)> {
    vec![
        ("List-Unsubscribe".into(), format!("<{link}>")),
        (
            "List-Unsubscribe-Post".into(),
            "List-Unsubscribe=One-Click".into(),
        ),
    ]
}

/// The template's parameters for one moment's email.
pub fn moment_params(
    app: &str,
    kind: &str,
    ticket_key: &str,
    link: &str,
    unsubscribe: &str,
) -> serde_json::Map<String, serde_json::Value> {
    use crate::mail::templates::{fit, ticket_key as is_key};
    let (what, line) = wire::email_line(kind);
    let name = wire::run_name(ticket_key);
    let mut m = serde_json::json!({
        "ticket": fit(&name, 60),
        "headline": fit(&wire::words(kind, ticket_key).0, 80),
        "what": what,
        "line": fit(line, 200),
        "link": links::absolute(app, link),
        "settings": Page::Notifications.url_on(app),
        "unsubscribe": unsubscribe,
    });
    // In the subject when it can only be a ticket.
    if is_key(&name) {
        m["key"] = serde_json::json!(name);
    }
    m.as_object().cloned().unwrap_or_default()
}

/// The parameters of one email about several runs that need the person
/// (`runs`: distinct, oldest first).
pub fn waiting_params(
    app: &str,
    runs: &[&Pending],
    unsubscribe: &str,
) -> serde_json::Map<String, serde_json::Value> {
    use crate::mail::templates::{fit, LIST_MAX};
    let mut m = serde_json::json!({
        "what": "waiting",
        // Shown only by a relay from before `what`.
        "team": "They wait for you",
        "total": runs.len(),
        "link": Page::ForYou.url_on(app),
        "settings": Page::Notifications.url_on(app),
        "unsubscribe": unsubscribe,
    });
    for (i, p) in runs.iter().take(LIST_MAX).enumerate() {
        let k = i + 1;
        let title = wire::words(&p.kind, &p.ticket_key).0;
        m[format!("item{k}_title")] = serde_json::json!(fit(&title, 200));
        m[format!("item{k}_link")] = serde_json::json!(links::absolute(app, &p.link));
    }
    m.as_object().cloned().unwrap_or_default()
}

/// A person's emails today, as kept.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct MailDay {
    /// Their local date (`YYYY-MM-DD`).
    day: String,
    sent: u32,
    /// Epoch seconds.
    last_at: i64,
}

/// Pure: whether an email may go to them now, as the day's next record;
/// `Err`: when to look again.
fn mail_slot(d: &MailDay, today: &str, now: i64) -> Result<MailDay, i64> {
    let free = d.last_at + wire::EMAIL_GAP_SECS;
    if free > now {
        return Err(free);
    }
    let sent = if d.day == today { d.sent } else { 0 };
    if sent >= wire::EMAILS_A_DAY {
        return Err(now + wire::EMAIL_GAP_SECS);
    }
    Ok(MailDay {
        day: today.to_string(),
        sent: sent + 1,
        last_at: now,
    })
}

/// Takes one of the person's emails for today, or says when to look again.
async fn take_mail_slot(
    ctx: &Ctx<'_>,
    team: &str,
    person: &str,
    time_zone: &str,
) -> Result<(), i64> {
    let sk = format!("{MAIL_DAY_PREFIX}{person}");
    let later = now() + wire::EMAIL_GAP_SECS;
    let read = ctx
        .dynamo
        .get_item()
        .table_name(ctx.table)
        .key("pk", s(team))
        .key("sk", s(&sk))
        .consistent_read(true)
        .send()
        .await;
    // Not knowing what went out today is no reason to send more.
    let Ok(read) = read else { return Err(later) };
    let old = read
        .item
        .and_then(|i| i.get("data").and_then(|v| v.as_s().ok()).cloned());
    let day: MailDay = old
        .as_deref()
        .and_then(|d| serde_json::from_str(d).ok())
        .unwrap_or_default();
    let next = mail_slot(&day, &nt::local_date(time_zone, Utc::now()), now())?;
    let q = ctx
        .dynamo
        .put_item()
        .table_name(ctx.table)
        .item("pk", s(team))
        .item("sk", s(&sk))
        .item("data", s(&serde_json::to_string(&next).unwrap_or_default()))
        .item("ttl", n(now() + 7 * 86_400));
    let q = match &old {
        None => q.condition_expression("attribute_not_exists(sk)"),
        Some(o) => q
            .condition_expression("#d = :old")
            .expression_attribute_names("#d", "data")
            .expression_attribute_values(":old", s(o)),
    };
    // Taken by another check a moment ago: that one writes the email.
    q.send().await.map(|_| ()).map_err(|_| later)
}

/// The choice an email about `m` follows: a question before a start is a
/// question like any other once no machine can ask it.
fn email_choice(m: Moment) -> Moment {
    if m == Moment::AskStart {
        Moment::NeedsAnswer
    } else {
        m
    }
}

/// The person's emails that wait. What was handled or seen meanwhile is
/// dropped, and once one is due all that still needs them goes in it. When
/// to look again, if anything waits on.
async fn mail_waiting(
    ctx: &Ctx<'_>,
    team: &str,
    person: &str,
    waiting: Vec<Pending>,
) -> Option<i64> {
    let t = now();
    if !waiting.iter().any(|p| p.release_at <= t) {
        return waiting.iter().map(|p| p.release_at).min();
    }
    let choices = nt::choices(ctx.dynamo, ctx.table, team, person).await;
    let active = super::seen::active_at(ctx.dynamo, ctx.table, team, person).await;
    let read = super::inbox::read_keys(ctx.dynamo, ctx.table, team, person)
        .await
        .unwrap_or_default();
    let mut open: Vec<Pending> = Vec::new();
    for p in waiting {
        if choices.wants(email_choice(p.moment), Channel::Email)
            && active < p.at
            && !seen_since(ctx, team, &p, &read).await
            && stands(ctx, team, &p).await
        {
            open.push(p);
        } else {
            nt::delete_pending(ctx.dynamo, ctx.table, team, &p).await;
        }
    }
    // Due, and not held by quiet hours: the email goes, with the others.
    let wait = |open: Vec<Pending>, at: i64| async move {
        for mut p in open {
            if p.release_at < at {
                p.release_at = at;
                let _ = nt::move_pending(ctx.dynamo, ctx.table, team, &p).await;
            }
        }
        Some(at)
    };
    let due: Vec<&Pending> = open.iter().filter(|p| p.release_at <= t).collect();
    if due.is_empty() {
        return open.iter().map(|p| p.release_at).min();
    }
    if due
        .iter()
        .all(|p| nt::holds(&choices, p.moment, Utc::now()))
    {
        let at = nt::quiet_end(&choices, Utc::now()).timestamp();
        return wait(open, at).await;
    }
    if let Err(at) = take_mail_slot(ctx, team, person, &choices.time_zone).await {
        return wait(open, at).await;
    }
    let mut mine: Vec<Pending> = Vec::new();
    for p in open {
        if claim(ctx, team, &format!("{MAILED_PREFIX}{}", p.key)).await {
            mine.push(p);
        } else {
            nt::delete_pending(ctx.dynamo, ctx.table, team, &p).await;
        }
    }
    if mine.is_empty() {
        return None;
    }
    match email_waiting(ctx, team, person, &mine).await {
        Ok(()) => {
            for p in &mine {
                nt::delete_pending(ctx.dynamo, ctx.table, team, p).await;
            }
            None
        }
        Err(e) => {
            warn!(error = %e, "An email about what needs the person wasn't sent");
            for p in &mine {
                unclaim(ctx, team, &format!("{MAILED_PREFIX}{}", p.key)).await;
            }
            wait(mine, t + wire::EMAIL_GAP_SECS).await
        }
    }
}

/// Whether the person was emailed about this moment.
pub async fn mailed(ctx: &Ctx<'_>, team: &str, key: &str) -> bool {
    ctx.dynamo
        .get_item()
        .table_name(ctx.table)
        .key("pk", s(team))
        .key("sk", s(&format!("{MAILED_PREFIX}{key}")))
        .send()
        .await
        .is_ok_and(|r| r.item.is_some())
}

/// Gives a claim back: what it was for didn't happen.
async fn unclaim(ctx: &Ctx<'_>, team: &str, sk: &str) {
    let _ = ctx
        .dynamo
        .delete_item()
        .table_name(ctx.table)
        .key("pk", s(team))
        .key("sk", s(sk))
        .send()
        .await;
}

/// One email for everything in `items` (at least one): the run's own words
/// for one run, a list for several.
async fn email_waiting(
    ctx: &Ctx<'_>,
    team: &str,
    person: &str,
    items: &[Pending],
) -> Result<(), String> {
    if ctx.jwt_secret.is_empty() {
        return Err("no signing secret".into());
    }
    let Some(to) = email_of(ctx, team, person).await else {
        return Err("no email address".into());
    };
    // The newest of each run, oldest first.
    let mut runs: Vec<&Pending> = Vec::new();
    for p in items {
        runs.retain(|r| r.run_id != p.run_id);
        runs.push(p);
    }
    let first = runs[0];
    let stop = if runs.len() == 1 {
        email_choice(first.moment).code()
    } else {
        ALL_MOMENTS
    };
    let link = crate::unsubscribe::url(&crate::unsubscribe::sign(
        ctx.jwt_secret,
        team,
        person,
        &format!("{MOMENT_PURPOSE}{stop}"),
        now() + crate::unsubscribe::VALID_SECS,
    ));
    let (template, params, what) = if runs.len() == 1 {
        (
            "local_moment",
            moment_params(
                ctx.app_url,
                &first.kind,
                &first.ticket_key,
                &links::for_kind(first.moment, &first.kind, &first.run_id).path(),
                &link,
            ),
            wire::words(&first.kind, &first.ticket_key).0,
        )
    } else {
        (
            "local_digest",
            waiting_params(ctx.app_url, &runs, &link),
            format!("{} runs need you", runs.len()),
        )
    };
    send_mail(ctx, team, person, &to, template, params, &link, &what).await
}

/// Sends one local-run email with retries, and records it (Deliveries and
/// the channel's health).
#[allow(clippy::too_many_arguments)]
async fn send_mail(
    ctx: &Ctx<'_>,
    team: &str,
    person: &str,
    to: &str,
    template: &'static str,
    params: serde_json::Map<String, serde_json::Value>,
    unsubscribe: &str,
    what: &str,
) -> Result<(), String> {
    let Some(rendered) = crate::mail::own_email_with_api(template, &params) else {
        warn!(
            team,
            template, "Local runs: an email didn't pass its template's check"
        );
        return Err("the email didn't pass its template's check".into());
    };
    let mail = crate::mail::Mail {
        kind: template.into(),
        to: to.to_string(),
        template,
        params,
        ses: crate::mail::SesBody::Simple {
            subject: rendered.subject,
            text: rendered.text,
            html: Some(rendered.html),
            headers: unsubscribe_headers(unsubscribe),
        },
    };
    let mut wait = ctx.retry_ms;
    let mut last = Err(String::new());
    for attempt in 0..EMAIL_TRIES {
        if attempt > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(wait)).await;
            wait = wait.saturating_mul(4);
        }
        let clock = crate::deliveries::Clock::start();
        let sent = crate::mail::send(&ctx.mail, &mail).await;
        crate::deliveries::record(
            ctx.dynamo,
            ctx.table,
            team,
            &crate::mail::delivery(template, to, &sent, clock.ms()),
        )
        .await;
        match sent {
            Ok(_) => {
                last = Ok(());
                break;
            }
            Err(e) => last = Err(e.message),
        }
    }
    let target = to.to_string();
    match &last {
        Ok(()) => {
            health(
                ctx.dynamo,
                ctx.table,
                team,
                person,
                Channel::Email,
                Ok(what),
                &target,
            )
            .await
        }
        Err(e) => {
            health(
                ctx.dynamo,
                ctx.table,
                team,
                person,
                Channel::Email,
                Err(e),
                &target,
            )
            .await
        }
    }
    last
}

// ── Web Push ─────────────────────────────────────────────────────────────

/// The team's push key, when this install sends Web Push.
pub async fn vapid(ctx: &Ctx<'_>, team: &str) -> Option<super::push::Vapid> {
    let cipher = ctx
        .kms
        .as_ref()
        .map(|k| k as &dyn crate::mcp_credentials::Cipher);
    match super::push::vapid(ctx.dynamo, ctx.table, cipher, team).await {
        Ok(v) => v,
        Err(e) => {
            warn!(team, error = %e, "Local runs: the push key wasn't read");
            None
        }
    }
}

/// Pushes a moment to every phone or browser of the person (2 tries
/// each); a browser that unsubscribed is forgotten. True when one took it.
#[allow(clippy::too_many_arguments)]
async fn push(
    ctx: &Ctx<'_>,
    team: &str,
    person: &str,
    moment: Moment,
    kind: &str,
    ticket_key: &str,
    run_id: &str,
) -> bool {
    let (title, body) = wire::words(kind, ticket_key);
    let link = links::for_kind(moment, kind, run_id).url_on(ctx.app_url);
    push_payload(
        ctx,
        team,
        person,
        &super::push::Payload { title, body, link },
        moment.urgent(),
    )
    .await
    .is_ok()
}

async fn push_payload(
    ctx: &Ctx<'_>,
    team: &str,
    person: &str,
    p: &super::push::Payload,
    urgent: bool,
) -> Result<String, String> {
    let subs = super::push::subscriptions(ctx.dynamo, ctx.table, team, person).await;
    if subs.is_empty() {
        return Err("No phone or browser has notifications on.".into());
    }
    let Some(v) = vapid(ctx, team).await else {
        return Err("This install doesn't send notifications to phones.".into());
    };
    let subject = if ctx.app_url.starts_with("https://") {
        ctx.app_url.trim_end_matches('/').to_string()
    } else {
        "mailto:notifications@coderhelm.invalid".to_string()
    };
    let name = |s: &super::push::Subscription| {
        if s.label.is_empty() {
            "A browser".to_string()
        } else {
            s.label.clone()
        }
    };
    let mut ok: Vec<String> = Vec::new();
    let mut failed: Vec<String> = Vec::new();
    for s in &subs {
        match super::push::push_one(ctx.mail.http, &v, &subject, s, p, urgent).await {
            super::push::Pushed::Sent => ok.push(name(s)),
            super::push::Pushed::Gone => {
                super::push::forget(ctx.dynamo, ctx.table, team, person, &super::push::id_of(s))
                    .await;
                failed.push(format!(
                    "{} turned notifications off, so it was removed",
                    name(s)
                ));
            }
            super::push::Pushed::Failed(why) => failed.push(format!("{}: {why}", name(s))),
        }
    }
    let target = subs.iter().map(name).collect::<Vec<_>>().join(", ");
    if !failed.is_empty() {
        let why = failed.join("; ");
        health(
            ctx.dynamo,
            ctx.table,
            team,
            person,
            Channel::Push,
            Err(&why),
            &target,
        )
        .await;
    }
    if ok.is_empty() {
        Err(failed.join("; "))
    } else {
        health(
            ctx.dynamo,
            ctx.table,
            team,
            person,
            Channel::Push,
            Ok(&p.title),
            &target,
        )
        .await;
        Ok(ok.join(", "))
    }
}

// ── Send a test ──────────────────────────────────────────────────────────

/// A test notification on `channel`: a desktop notice for the person's
/// machines, or an email. Never deduplicated, never batched.
/// A machine of the person's, as a desktop test sees it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TestTarget {
    pub device_id: String,
    pub name: String,
    /// Epoch seconds of its last poll (0: never).
    pub last_seen: i64,
    pub runner_version: String,
    pub mac: bool,
    /// macOS keeps CoderHelm's notifications from showing there (its last
    /// heartbeat's [`DesktopHealth::off_in_macos`]).
    pub off_in_macos: bool,
    /// Its runner opens System Settings when asked
    /// ([`wire::CAN_OPEN_NOTIFY_SETTINGS`]).
    pub can_open_settings: bool,
}

/// The line for a Mac whose notifications macOS keeps off.
pub fn off_line(name: &str) -> String {
    format!(
        "Off in macOS on {name}: open settings on your Mac and turn on Allow notifications for CoderHelm, or run coderhelm notifications fix there."
    )
}

/// A machine is offline when it hasn't polled for this long (the
/// dashboard's own `OFFLINE_SECS`).
pub const TEST_OFFLINE_SECS: i64 = 120;

/// "4 minutes ago", "3 hours ago", "Dec 2".
pub fn ago(then: i64, now: i64) -> String {
    if then <= 0 {
        return "never".into();
    }
    let d = (now - then).max(0);
    match d {
        0..=89 => "a minute ago".into(),
        90..=3599 => format!("{} minutes ago", (d + 30) / 60),
        3600..=5399 => "an hour ago".into(),
        5400..=86_399 => format!("{} hours ago", (d + 1800) / 3600),
        _ => chrono::DateTime::from_timestamp(then, 0)
            .map(|t| t.format("%b %-d").to_string())
            .unwrap_or_else(|| "a while ago".into()),
    }
}

/// Whether a desktop test can go anywhere: the machines it goes to, or the
/// one line saying why not (no machine, every machine offline). Never
/// "sent" when nothing will take it.
pub fn desktop_test_targets(machines: &[TestTarget], now: i64) -> Result<Vec<&TestTarget>, String> {
    if machines.is_empty() {
        return Err(
            "No machine connected. Set up CoderHelm on your computer first: Your machine, Set up."
                .into(),
        );
    }
    let online: Vec<&TestTarget> = machines
        .iter()
        .filter(|m| m.last_seen > 0 && now - m.last_seen <= TEST_OFFLINE_SECS)
        .collect();
    if !online.is_empty() && online.iter().all(|m| m.off_in_macos) {
        return Err(off_line(
            &online
                .iter()
                .map(|m| m.name.as_str())
                .collect::<Vec<_>>()
                .join(", "),
        ));
    }
    if online.is_empty() {
        let last = machines
            .iter()
            .max_by_key(|m| m.last_seen)
            .expect("not empty");
        return Err(format!(
            "Machine offline: {} last checked in {}. Wake it, or run coderhelm status on it to see why CoderHelm isn't running, then send another test.",
            last.name,
            ago(last.last_seen, now)
        ));
    }
    Ok(online)
}

pub async fn test(
    ctx: &Ctx<'_>,
    team: &str,
    person: &str,
    channel: Channel,
    machines: &[TestTarget],
) -> Result<(String, String), String> {
    match channel {
        Channel::Desktop => {
            let to = desktop_test_targets(machines, now())?;
            let k = Kept {
                notice: Notice {
                    id: format!("test:{}", ulid::Ulid::new()),
                    kind: "test".into(),
                    ticket_key: String::new(),
                    run_id: String::new(),
                    link: Page::Notifications.url_on(ctx.app_url),
                    moment: None,
                    also: vec![],
                },
                at: now(),
                acks: BTreeMap::new(),
                state: "open".into(),
                device: String::new(),
            };
            put_kept(ctx.dynamo, ctx.table, team, person, &k, 0).await?;
            queue(
                ctx,
                team,
                person,
                NoticeCheck::Offered {
                    id: k.notice.id.clone(),
                },
                OFFER_AGAIN_SECS + 5,
            )
            .await;
            let names: Vec<&str> = to.iter().map(|m| m.name.as_str()).collect();
            Ok((
                format!("Sent to {}. Waiting for it to show...", names.join(", ")),
                k.notice.id,
            ))
        }
        Channel::Email => {
            if ctx.jwt_secret.is_empty() {
                return Err("Email isn't set up on this install.".into());
            }
            let Some(to) = email_of(ctx, team, person).await else {
                return Err("Your account has no email address.".into());
            };
            let token = crate::unsubscribe::sign(
                ctx.jwt_secret,
                team,
                person,
                &format!("{MOMENT_PURPOSE}test"),
                now() + crate::unsubscribe::VALID_SECS,
            );
            let unsubscribe = crate::unsubscribe::url(&token);
            let mut params = moment_params(
                ctx.app_url,
                "test",
                "Test",
                &Page::Notifications.path(),
                &unsubscribe,
            );
            params.insert("headline".into(), "CoderHelm's emails reach you".into());
            params.insert("what".into(), "test".into());
            params.insert(
                "line".into(),
                "You sent this test from your notification settings".into(),
            );
            send_mail(
                ctx,
                team,
                person,
                &to,
                "local_moment",
                params,
                &unsubscribe,
                "Test",
            )
            .await
            .map(|_| (format!("Sent to {to}."), String::new()))
            .map_err(|e| format!("Not sent: {e}"))
        }
        Channel::Push => {
            let (title, body) = wire::words("test", "");
            let p = super::push::Payload {
                title,
                body,
                link: Page::Notifications.url_on(ctx.app_url),
            };
            push_payload(ctx, team, person, &p, false)
                .await
                .map(|to| (format!("Sent to {to}."), String::new()))
        }
        Channel::Digest => Err("The digest has no test: it goes at its time.".into()),
    }
}

/// Tells the person one of their machines got its sign-in a second time,
/// because the first answer never arrived: under the bell, which only the
/// person signed in sees, and on their machines. No email.
pub async fn signin_renewed(ctx: &Ctx<'_>, team: &str, person: &str, device: &str) {
    const KIND: &str = "signin_renewed";
    let at = now();
    let id = format!("signin:{device}:{at}");
    let line = super::inbox::Line {
        key: id.clone(),
        kind: KIND.into(),
        moment: None,
        ticket_key: String::new(),
        run_id: String::new(),
        link: Page::Machine.path(),
        at,
    };
    if let Err(e) = super::inbox::keep(ctx.dynamo, ctx.table, team, person, &line).await {
        warn!(device, error = %e, "Local runs: an inbox line wasn't kept");
    }
    let k = Kept {
        notice: Notice {
            id,
            kind: KIND.into(),
            ticket_key: String::new(),
            run_id: String::new(),
            link: Page::Machine.url_on(ctx.app_url),
            moment: None,
            also: vec![],
        },
        at,
        acks: BTreeMap::new(),
        state: "open".into(),
        device: String::new(),
    };
    if let Err(e) = put_kept(ctx.dynamo, ctx.table, team, person, &k, 0).await {
        warn!(device, error = %e, "Local runs: a notice wasn't kept");
    }
}

/// Asks one Mac to open System Settings at CoderHelm's notifications: a
/// notice only that machine takes ([`Kept::device`]), followed like a
/// test. Only a runner that can ([`TestTarget::can_open_settings`]) is
/// asked; an older one would have nothing to do with it.
pub async fn open_settings(
    ctx: &Ctx<'_>,
    team: &str,
    person: &str,
    target: &TestTarget,
) -> Result<(String, String), String> {
    open_settings_target(target, now())?;
    let k = Kept {
        notice: Notice {
            id: format!("settings:{}", ulid::Ulid::new()),
            kind: wire::OPEN_SETTINGS_KIND.into(),
            ticket_key: String::new(),
            run_id: String::new(),
            link: Page::Notifications.url_on(ctx.app_url),
            moment: None,
            also: vec![],
        },
        at: now(),
        acks: BTreeMap::new(),
        state: "open".into(),
        device: target.device_id.clone(),
    };
    put_kept(ctx.dynamo, ctx.table, team, person, &k, 0).await?;
    Ok((
        format!(
            "Opening System Settings on {}: turn on Allow notifications for CoderHelm there.",
            target.name
        ),
        k.notice.id,
    ))
}

/// Whether "Open settings on my Mac" can go to `m`, or the one line why not.
pub fn open_settings_target(m: &TestTarget, now: i64) -> Result<(), String> {
    if !m.mac {
        return Err(format!("{} isn't a Mac.", m.name));
    }
    if m.last_seen <= 0 || now - m.last_seen > TEST_OFFLINE_SECS {
        return Err(format!(
            "Machine offline: {} last checked in {}. Wake it, then press Open settings again, or run coderhelm notifications fix on it.",
            m.name,
            ago(m.last_seen, now)
        ));
    }
    if !m.can_open_settings {
        return Err(format!(
            "{}'s CoderHelm can't open settings from here yet: run coderhelm update there, or open System Settings > Notifications > CoderHelm yourself.",
            m.name
        ));
    }
    Ok(())
}

/// What each machine did with a desktop test (`id`), as of `now`.
pub fn test_status_of(k: &Kept, machines: &[TestTarget], now: i64) -> wire::TestStatus {
    let over = now - k.at > wire::TEST_WAIT_SECS;
    let mut out = Vec::new();
    for m in machines {
        if !k.device.is_empty() && k.device != m.device_id {
            continue;
        }
        let online_then = m.last_seen > 0 && k.at - m.last_seen <= TEST_OFFLINE_SECS;
        let a = k.acks.get(&m.device_id).map(String::as_str);
        if a.is_none() && !online_then {
            // Offline when the test was sent: not waited for.
            continue;
        }
        let by = Answering {
            device: &m.device_id,
            machine_name: &m.name,
            tool: "",
            runner_version: &m.runner_version,
            mac: m.mac,
        };
        let (state, line, via) = match a {
            Some(DELIVERED) => ("delivered", String::new(), String::new()),
            Some(h) if h.starts_with(HANDED) => {
                let via = h.trim_start_matches(HANDED).to_string();
                let (_, fix) = answer_of(
                    &NoticeAck {
                        id: k.notice.id.clone(),
                        shown: true,
                        reason: String::new(),
                        via: via.clone(),
                    },
                    &by,
                );
                ("handed", fix, via)
            }
            Some(f) if f.starts_with("failed: ") => (
                "failed",
                f.trim_start_matches("failed: ").to_string(),
                String::new(),
            ),
            Some(_) if over => (
                "missed",
                format!(
                    "{} took it but never said whether it showed. Its CoderHelm may be out of date: run coderhelm update there.",
                    m.name
                ),
                String::new(),
            ),
            Some(_) => ("taken", String::new(), String::new()),
            None if over => (
                "missed",
                format!(
                    "{} didn't pick it up within {} seconds. Check it's awake, and run coderhelm status there.",
                    m.name,
                    wire::TEST_WAIT_SECS
                ),
                String::new(),
            ),
            None => ("waiting", String::new(), String::new()),
        };
        out.push(wire::TestMachine {
            name: m.name.clone(),
            state: state.into(),
            line,
            via,
        });
    }
    let done = over
        || out
            .iter()
            .all(|m| !matches!(m.state.as_str(), "waiting" | "taken"));
    wire::TestStatus {
        id: k.notice.id.clone(),
        done,
        machines: out,
    }
}

/// [`test_status_of`] for the kept test `id`; `None` when it isn't the
/// person's test.
pub async fn test_status(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    person: &str,
    id: &str,
    machines: &[TestTarget],
) -> Option<wire::TestStatus> {
    if !(id.starts_with("test:") || id.starts_with("settings:")) {
        return None;
    }
    let (k, _) = get_kept_in(dynamo, table, team, person, id).await?;
    Some(test_status_of(&k, machines, now()))
}

// ── Health ───────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Health {
    #[serde(default)]
    channels: BTreeMap<String, ChannelHealth>,
}

/// How a delivery went, beyond its words: what showed it, whether the
/// system confirmed it, and what to do.
#[derive(Debug, Clone, Default)]
struct Delivery {
    via: String,
    confirmed: bool,
    fix: String,
}

/// Records a delivery (`Ok(what)`) or a failure (`Err(why)`) on a channel.
async fn health(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    person: &str,
    channel: Channel,
    result: Result<&str, &str>,
    target: &str,
) {
    let confirmed = channel != Channel::Desktop;
    record_health(
        dynamo,
        table,
        team,
        person,
        channel,
        result,
        target,
        &Delivery {
            confirmed,
            ..Default::default()
        },
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn record_health(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    person: &str,
    channel: Channel,
    result: Result<&str, &str>,
    target: &str,
    d: &Delivery,
) {
    let sk = format!("{HEALTH_PREFIX}{person}");
    let mut h = read_health_in(dynamo, table, team, person).await;
    let c = h.channels.entry(channel.code().to_string()).or_default();
    c.channel = channel.code().to_string();
    if !target.is_empty() {
        c.target = target.to_string();
    }
    let at = rfc(now());
    match result {
        Ok(what) => {
            c.state = "delivered".into();
            c.last_ok_what = crate::truncate_str(what, 120).to_string();
            c.last_ok_at = at;
            c.last_ok_via = d.via.clone();
            c.last_ok_confirmed = d.confirmed;
            c.fix = crate::truncate_str(&d.fix, 300).to_string();
        }
        Err(why) => {
            c.state = "failed".into();
            c.fix = String::new();
            c.last_fail_reason = crate::truncate_str(why, 200).to_string();
            c.last_fail_at = at;
        }
    }
    let Ok(data) = serde_json::to_string(&h) else {
        return;
    };
    let _ = dynamo
        .put_item()
        .table_name(table)
        .item("pk", s(team))
        .item("sk", s(&sk))
        .item("data", s(&data))
        .send()
        .await;
}

async fn read_health_in(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    person: &str,
) -> Health {
    dynamo
        .get_item()
        .table_name(table)
        .key("pk", s(team))
        .key("sk", s(&format!("{HEALTH_PREFIX}{person}")))
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
        .and_then(|i| i.get("data").and_then(|v| v.as_s().ok()).cloned())
        .and_then(|d| serde_json::from_str(&d).ok())
        .unwrap_or_default()
}

/// Each channel's last delivery and failure, for the settings page.
pub async fn read_health(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    person: &str,
) -> Vec<ChannelHealth> {
    let h = read_health_in(dynamo, table, team, person).await;
    [Channel::Desktop, Channel::Push, Channel::Email]
        .iter()
        .map(|c| {
            h.channels.get(c.code()).cloned().unwrap_or(ChannelHealth {
                channel: c.code().to_string(),
                state: "none".into(),
                ..Default::default()
            })
        })
        .collect()
}

/// The notices kept for a person (tests and the settings page's history).
pub async fn kept(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    person: &str,
) -> Vec<Kept> {
    all_kept(dynamo, table, team, person)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|(k, _)| k)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn machine(person: &str, state: &str, ok: Option<bool>) -> super::super::store::Device {
        super::super::store::Device {
            device_id: format!("{person}-{state}-{ok:?}"),
            person_id: person.into(),
            state: state.into(),
            beat: Some(runner_api::poll::PollRequest {
                desktop: ok.map(|ok| DesktopHealth {
                    ok,
                    reason: if ok {
                        String::new()
                    } else {
                        "Notifications are off for CoderHelm".into()
                    },
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[test]
    fn desktop_is_off_only_when_every_machine_of_the_person_says_so() {
        let p = "USER#dana";
        assert!(!desktop_off(&[], p), "no machine: nothing to say");
        assert!(desktop_off(&[machine(p, "active", Some(false))], p));
        // A removed machine, or someone else's, says nothing for Dana.
        assert!(desktop_off(
            &[
                machine(p, "active", Some(false)),
                machine(p, "removed", Some(true)),
                machine("USER#sam", "active", Some(true)),
            ],
            p
        ));
        // One machine that can show them, or one that never said: not off.
        assert!(!desktop_off(
            &[
                machine(p, "active", Some(false)),
                machine(p, "active", Some(true))
            ],
            p
        ));
        assert!(!desktop_off(
            &[
                machine(p, "active", Some(false)),
                machine(p, "active", None)
            ],
            p
        ));
        // macOS denied them, though the last one went through.
        let mut denied = machine(p, "active", Some(true));
        if let Some(h) = denied.beat.as_mut().and_then(|b| b.desktop.as_mut()) {
            h.permission = wire::PERMISSION_DENIED.into();
        }
        assert!(desktop_off(&[denied], p));
    }

    #[test]
    fn a_moment_email_says_what_is_needed_and_opens_it() {
        let app = crate::public_urls::app_url_from_env();
        let app = app.trim_end_matches('/');
        let mail = |ticket: &str| {
            let p = moment_params(
                app,
                "needs_answer",
                ticket,
                &Page::Answer("run-1").path(),
                &crate::unsubscribe::url("t.s"),
            );
            assert_eq!(p["link"], format!("{app}/foryou/answer?run=run-1"));
            assert!(links::page_of(p["settings"].as_str().unwrap()).is_some());
            crate::mail::own_email_with_api("local_moment", &p).expect("passes its template")
        };
        let r = mail("ACME-412");
        assert_eq!(r.subject, "ACME-412 needs your answer");
        assert!(r.html.contains("Answer it") && r.text.contains("ACME-412"));
        assert!(!r.text.contains("Your team"), "{}", r.text);
        // What isn't a ticket key never gets in the subject.
        assert_eq!(mail("call <this> now").subject, "A run needs you");
    }

    #[test]
    fn at_most_two_emails_a_day_hours_apart() {
        let t = 1_800_000_000;
        let a = mail_slot(&MailDay::default(), "2026-12-14", t).unwrap();
        assert_eq!((a.sent, a.last_at), (1, t));
        assert_eq!(
            mail_slot(&a, "2026-12-14", t + 60),
            Err(t + wire::EMAIL_GAP_SECS)
        );
        let later = t + wire::EMAIL_GAP_SECS;
        let b = mail_slot(&a, "2026-12-14", later).unwrap();
        assert_eq!(b.sent, wire::EMAILS_A_DAY);
        let after = later + wire::EMAIL_GAP_SECS;
        assert!(mail_slot(&b, "2026-12-14", after).is_err());
        assert_eq!(mail_slot(&b, "2026-12-15", after).unwrap().sent, 1);
    }

    #[test]
    fn a_kept_moment_stands_only_while_it_needs_them() {
        let run = |status: &str, more: &[(&str, &str)]| -> HashMap<String, AttributeValue> {
            let mut r = HashMap::from([("status".to_string(), s(status))]);
            r.extend(more.iter().map(|(k, v)| (k.to_string(), s(v))));
            r
        };
        for (m, r, want) in [
            (Moment::NeedsAnswer, run("needs_input", &[]), true),
            (Moment::NeedsAnswer, run("running", &[]), false),
            // Parked on a question on a machine; then answered; then over.
            (
                Moment::NeedsAnswer,
                run("running", &[("local_state", "needs_answer")]),
                true,
            ),
            (
                Moment::NeedsAnswer,
                run("running", &[("local_state", "running")]),
                false,
            ),
            (
                Moment::NeedsAnswer,
                run("cancelled", &[("local_state", "needs_answer")]),
                false,
            ),
            (
                Moment::Failed,
                run("running", &[("local_state", "refused")]),
                true,
            ),
            (Moment::Failed, run("failed", &[]), true),
            (Moment::Failed, run("retried", &[]), false),
            (Moment::PrReady, run("closed", &[]), false),
            (
                Moment::NeedsAnswer,
                run("closed", &[("local_state", "needs_answer")]),
                false,
            ),
            (Moment::PrReady, run("completed", &[]), true),
            (
                Moment::PrReady,
                run("completed", &[("pr_outcome", "merged")]),
                false,
            ),
            (Moment::MachineOff, run("cancelled", &[]), false),
        ] {
            assert_eq!(run_stands(m, &r), want, "{m:?} {r:?}");
        }
    }

    #[test]
    fn every_moment_email_passes_its_template() {
        let app = crate::public_urls::app_url_from_env();
        let app = app.trim_end_matches('/');
        for k in wire::KINDS {
            let p = moment_params(
                app,
                k,
                "ACME-412",
                "/runs/detail?id=r",
                &crate::unsubscribe::url("t.s"),
            );
            assert!(
                crate::mail::own_email_with_api("local_moment", &p).is_some(),
                "{k}"
            );
        }
    }

    #[test]
    fn the_unsubscribe_header_is_one_click() {
        let h = unsubscribe_headers("https://api.example/email/unsubscribe?t=x");
        assert_eq!(h[0].1, "<https://api.example/email/unsubscribe?t=x>");
        assert_eq!(h[1].1, "List-Unsubscribe=One-Click");
    }

    #[test]
    fn a_check_message_reads_back() {
        let m = crate::messages::WorkerMessage::LocalNotice(NoticeMessage {
            team_id: "TEAM#acme".into(),
            person: "USER#dana".into(),
            check: NoticeCheck::Offered {
                id: "r:1:needs_answer:2".into(),
            },
        });
        let j = serde_json::to_string(&m).unwrap();
        let back: crate::messages::WorkerMessage = serde_json::from_str(&j).unwrap();
        assert!(matches!(
            back,
            crate::messages::WorkerMessage::LocalNotice(NoticeMessage {
                check: NoticeCheck::Offered { .. },
                ..
            })
        ));
    }

    fn mac(id: &str, name: &str, seen: i64, v: &str) -> TestTarget {
        TestTarget {
            device_id: id.into(),
            name: name.into(),
            last_seen: seen,
            runner_version: v.into(),
            mac: true,
            off_in_macos: false,
            can_open_settings: true,
        }
    }

    #[test]
    fn a_desktop_test_is_never_sent_to_nobody() {
        let now = 1_800_000_000;
        let e = desktop_test_targets(&[], now).unwrap_err();
        assert!(e.starts_with("No machine connected"), "{e}");
        let off = [mac("d1", "Priya's MacBook", now - 900, "0.1.3")];
        let e = desktop_test_targets(&off, now).unwrap_err();
        assert!(
            e.starts_with("Machine offline: Priya's MacBook last checked in 15 minutes ago"),
            "{e}"
        );
        let never = [mac("d1", "Priya's MacBook", 0, "")];
        assert!(desktop_test_targets(&never, now)
            .unwrap_err()
            .contains("last checked in never"));
        let both = [
            off[0].clone(),
            mac("d2", "Priya's Mac mini", now - 5, "0.1.3"),
        ];
        let to = desktop_test_targets(&both, now).unwrap();
        assert_eq!(to.len(), 1);
        assert_eq!(to[0].name, "Priya's Mac mini");
    }

    #[test]
    fn only_a_confirmed_tool_on_a_current_runner_counts_as_delivered() {
        let shown = |via: &str| NoticeAck {
            id: "test:1".into(),
            shown: true,
            reason: String::new(),
            via: via.into(),
        };
        let old = Answering {
            device: "d1",
            machine_name: "Priya's MacBook",
            tool: "osascript",
            runner_version: "0.1.1",
            mac: true,
        };
        // 0.1.1 sends no `via`: the poll's tool says osascript.
        let (a, fix) = answer_of(&shown(""), &old);
        assert_eq!(a, "handed: osascript");
        assert!(
            fix.starts_with(
                "Runner is out of date (0.1.1): run coderhelm update on Priya's MacBook"
            ),
            "{fix}"
        );
        assert!(fix.contains("Script Editor"));
        // 0.1.2's helper exits as soon as `open` starts it: not confirmed.
        let (a, _) = answer_of(
            &shown("helper"),
            &Answering {
                runner_version: "0.1.2",
                tool: "helper",
                ..old
            },
        );
        assert_eq!(a, "handed: helper");
        let current = Answering {
            runner_version: "0.1.3",
            tool: "helper",
            ..old
        };
        assert_eq!(
            answer_of(&shown("helper"), &current),
            ("delivered".to_string(), String::new())
        );
        let (a, fix) = answer_of(&shown("osascript"), &current);
        assert_eq!(a, "handed: osascript");
        assert!(fix.contains("through osascript"), "{fix}");
        let linux = Answering {
            mac: false,
            runner_version: "0.1.1",
            tool: "notify-send",
            ..old
        };
        assert_eq!(answer_of(&shown(""), &linux).0, "delivered");
        let denied = NoticeAck {
            id: "test:1".into(),
            shown: false,
            reason: "Notifications are off for CoderHelm: open System Settings > Notifications > CoderHelm and turn on Allow notifications.".into(),
            via: "helper".into(),
        };
        assert!(answer_of(&denied, &current)
            .0
            .starts_with("failed: Notifications are off for CoderHelm"));
    }

    #[test]
    fn a_test_says_what_each_machine_did() {
        let at = 1_800_000_000;
        let mut k = Kept {
            notice: Notice {
                id: "test:1".into(),
                kind: "test".into(),
                ticket_key: String::new(),
                run_id: String::new(),
                link: "https://app.example/settings/notifications".into(),
                moment: None,
                also: vec![],
            },
            at,
            acks: BTreeMap::new(),
            state: "open".into(),
            device: String::new(),
        };
        let ms = [
            mac("d1", "Priya's MacBook", at - 3, "0.1.3"),
            mac("d2", "Priya's Mac mini", at - 4, "0.1.1"),
            mac("d3", "Old iMac", at - 9000, "0.1.0"),
        ];
        let st = test_status_of(&k, &ms, at + 1);
        assert!(!st.done);
        assert_eq!(st.machines.len(), 2, "the offline one isn't waited for");
        assert!(st.machines.iter().all(|m| m.state == "waiting"));
        k.acks.insert("d1".into(), "delivered".into());
        k.acks.insert("d2".into(), "handed: osascript".into());
        let st = test_status_of(&k, &ms, at + 3);
        assert!(st.done);
        assert_eq!(st.machines[0].state, "delivered");
        assert_eq!(st.machines[1].state, "handed");
        assert!(st.machines[1].line.contains("run coderhelm update"));
        k.acks.insert(
            "d1".into(),
            "failed: Notifications are off for CoderHelm".into(),
        );
        k.acks.insert("d2".into(), OFFERED.into());
        let st = test_status_of(&k, &ms, at + 5);
        assert_eq!(st.machines[0].state, "failed");
        assert_eq!(st.machines[1].state, "taken");
        assert!(!st.done);
        let st = test_status_of(&k, &ms, at + runner_api::notify::TEST_WAIT_SECS + 1);
        assert!(st.done);
        assert_eq!(st.machines[1].state, "missed");
    }

    #[test]
    fn a_test_says_off_in_macos_instead_of_sending_to_a_mac_that_wont_show_it() {
        let now = 1_800_000_000;
        let mut off = mac("d1", "Priya's MacBook", now - 5, "0.1.5");
        off.off_in_macos = true;
        let e = desktop_test_targets(std::slice::from_ref(&off), now).unwrap_err();
        assert_eq!(e, off_line("Priya's MacBook"));
        assert!(e.contains("coderhelm notifications fix"), "{e}");
        // Another Mac that shows them still gets the test.
        let on = mac("d2", "Priya's Mac mini", now - 5, "0.1.5");
        let both = [off, on];
        let to = desktop_test_targets(&both, now).unwrap();
        assert_eq!(to.len(), 2);
    }

    #[test]
    fn open_settings_goes_only_to_a_mac_that_can_and_is_on() {
        let now = 1_800_000_000;
        let m = mac("d1", "Priya's MacBook", now - 5, "0.1.5");
        assert_eq!(open_settings_target(&m, now), Ok(()));
        let mut old = m.clone();
        old.can_open_settings = false;
        assert!(open_settings_target(&old, now)
            .unwrap_err()
            .contains("run coderhelm update there"));
        let mut asleep = m.clone();
        asleep.last_seen = now - 900;
        assert!(open_settings_target(&asleep, now)
            .unwrap_err()
            .starts_with("Machine offline: Priya's MacBook"));
        let mut linux = m;
        linux.mac = false;
        assert!(open_settings_target(&linux, now)
            .unwrap_err()
            .contains("isn't a Mac"));
    }

    #[test]
    fn an_open_settings_notice_is_followed_on_its_own_mac_only() {
        let at = 1_800_000_000;
        let mut k = Kept {
            notice: Notice {
                id: "settings:1".into(),
                kind: wire::OPEN_SETTINGS_KIND.into(),
                ticket_key: String::new(),
                run_id: String::new(),
                link: "https://app.example/settings/notifications".into(),
                moment: None,
                also: vec![],
            },
            at,
            acks: BTreeMap::new(),
            state: "open".into(),
            device: "d2".into(),
        };
        let ms = [
            mac("d1", "Priya's MacBook", at - 3, "0.1.5"),
            mac("d2", "Priya's Mac mini", at - 4, "0.1.5"),
        ];
        let st = test_status_of(&k, &ms, at + 1);
        assert_eq!(st.machines.len(), 1);
        assert_eq!(st.machines[0].name, "Priya's Mac mini");
        assert!(!st.done);
        let by = Answering {
            device: "d2",
            machine_name: "Priya's Mac mini",
            tool: "helper",
            runner_version: "0.1.5",
            mac: true,
        };
        let (a, _) = answer_of(
            &NoticeAck {
                id: "settings:1".into(),
                shown: true,
                reason: String::new(),
                via: wire::VIA_SETTINGS.into(),
            },
            &by,
        );
        assert_eq!(a, DELIVERED);
        k.acks.insert("d2".into(), a);
        let st = test_status_of(&k, &ms, at + 2);
        assert!(st.done);
        assert_eq!(st.machines[0].state, "delivered");
        // Kept records from before the field read as "every machine".
        let old: Kept = serde_json::from_str(
            r#"{"notice":{"id":"n","kind":"test","ticket_key":"","link":"x"},"at":1,"state":"open"}"#,
        )
        .unwrap();
        assert!(old.device.is_empty());
    }

    #[test]
    fn a_test_nobody_answers_ends_within_fifteen_seconds() {
        let at = 1_800_000_000;
        let k = Kept {
            notice: Notice {
                id: "test:2".into(),
                kind: "test".into(),
                ticket_key: String::new(),
                run_id: String::new(),
                link: "https://app.example/settings/notifications".into(),
                moment: None,
                also: vec![],
            },
            at,
            acks: BTreeMap::new(),
            state: "open".into(),
            device: String::new(),
        };
        let ms = [mac("d1", "Priya's MacBook", at - 3, "0.1.5")];
        assert!(!test_status_of(&k, &ms, at + 10).done);
        let st = test_status_of(&k, &ms, at + 16);
        assert!(st.done);
        assert_eq!(st.machines[0].state, "missed");
        assert!(
            st.machines[0].line.contains("within 15 seconds"),
            "{}",
            st.machines[0].line
        );
    }
}
