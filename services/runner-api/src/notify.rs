//! Notifications about local runs, as both sides read them: the moments a
//! person may be told about, the channels, the person's choices, the notice
//! a machine shows (and acknowledges), its fixed words, and the key that
//! makes each state change one notification.
//!
//! Rules every moment follows:
//! - one notification per state change, keyed by
//!   `(run, round, moment, state_version)` ([`key`]);
//! - a notification never acts: it opens the signed-in page ([`Notice::link`]);
//! - quiet hours hold everything but urgent moments the person lets through,
//!   and what they hold goes to the digest, or is shown when they end;
//! - a machine acknowledges each notice once it showed it, or failed to.

use std::collections::BTreeMap;

use serde::{Deserialize, Deserializer, Serialize};

/// A moment a person may be told about.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Moment {
    /// The plan is written and the run waits for the person's machine.
    PlanReady,
    /// CoderHelm asked the person a question.
    NeedsAnswer,
    /// "Ask before starting on my machine": the machine asks (desktop only).
    AskStart,
    /// The person's machine started a round.
    Started,
    /// The pull request is open.
    PrReady,
    /// The reviewer found things to fix on the person's pull request.
    ReviewFindings,
    /// CI failed on the person's pull request.
    CiFailed,
    /// A fix round landed on the pull request.
    Fixed,
    /// The person's machine is off and a round waits for it.
    MachineOff,
    /// The person's Claude plan hit its limit.
    Limit,
    /// The round moved to CoderHelm's cloud.
    MovedToCloud,
    /// The run stopped, or CoderHelm refused or failed the machine's work.
    Failed,
}

/// Where a person is told. Slack direct messages would need a Slack app of
/// CoderHelm's own; until they are sent, they are not offered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Channel {
    /// A desktop notification on the person's machines.
    Desktop,
    /// Web Push to the person's phone (or any browser they turned it on
    /// in). Offered when the install can send it.
    Push,
    /// One email for the moment.
    Email,
    /// A line in the daily digest email.
    Digest,
}

impl Channel {
    pub const ALL: [Channel; 4] = [
        Channel::Desktop,
        Channel::Push,
        Channel::Email,
        Channel::Digest,
    ];

    pub fn code(self) -> &'static str {
        match self {
            Channel::Desktop => "desktop",
            Channel::Push => "push",
            Channel::Email => "email",
            Channel::Digest => "digest",
        }
    }

    pub fn from_code(s: &str) -> Option<Channel> {
        Channel::ALL.into_iter().find(|c| c.code() == s)
    }
}

impl Moment {
    /// In the order the settings page lists them.
    pub const ALL: [Moment; 12] = [
        Moment::PlanReady,
        Moment::NeedsAnswer,
        Moment::AskStart,
        Moment::Started,
        Moment::PrReady,
        Moment::ReviewFindings,
        Moment::CiFailed,
        Moment::Fixed,
        Moment::MachineOff,
        Moment::Limit,
        Moment::MovedToCloud,
        Moment::Failed,
    ];

    /// Someone is blocked on the person: shown in quiet hours when they let
    /// urgent ones through.
    pub fn urgent(self) -> bool {
        matches!(
            self,
            Moment::PlanReady
                | Moment::NeedsAnswer
                | Moment::AskStart
                | Moment::MachineOff
                | Moment::Limit
        )
    }

    /// The channels this moment can go to. Asking before a start is the
    /// machine's own question, so it is only ever a desktop notification.
    pub fn channels(self) -> &'static [Channel] {
        match self {
            Moment::AskStart => &[Channel::Desktop],
            _ => &Channel::ALL,
        }
    }

    /// A desktop notice no machine showed within [`OFFER_AGAIN_SECS`] is
    /// emailed instead: only for moments someone is blocked on.
    pub fn email_fallback(self) -> bool {
        matches!(
            self,
            Moment::PlanReady | Moment::NeedsAnswer | Moment::MachineOff | Moment::Limit
        )
    }

    pub fn code(self) -> &'static str {
        match self {
            Moment::PlanReady => "plan_ready",
            Moment::NeedsAnswer => "needs_answer",
            Moment::AskStart => "ask_start",
            Moment::Started => "started",
            Moment::PrReady => "pr_ready",
            Moment::ReviewFindings => "review_findings",
            Moment::CiFailed => "ci_failed",
            Moment::Fixed => "fixed",
            Moment::MachineOff => "machine_off",
            Moment::Limit => "limit",
            Moment::MovedToCloud => "moved_to_cloud",
            Moment::Failed => "failed",
        }
    }

    pub fn from_code(s: &str) -> Option<Moment> {
        Moment::ALL.into_iter().find(|m| m.code() == s)
    }

    /// The moment's name, as the settings page and the emails say it.
    pub fn label(self) -> &'static str {
        match self {
            Moment::PlanReady => "Plan ready for you",
            Moment::NeedsAnswer => "Needs your answer",
            Moment::AskStart => "Ask before starting on my machine",
            Moment::Started => "Started on my machine",
            Moment::PrReady => "Pull request ready",
            Moment::ReviewFindings => "Review findings on my PR",
            Moment::CiFailed => "CI failed on my PR",
            Moment::Fixed => "A fix pushed to my PR",
            Moment::MachineOff => "My machine is off and work is waiting",
            Moment::Limit => "Claude plan limit hit",
            Moment::MovedToCloud => "Moved to the cloud",
            Moment::Failed => "Stopped or refused",
        }
    }

    /// The defaults (design 11.2, without the channels that are not sent).
    pub fn default_on(self, c: Channel) -> bool {
        use Channel::*;
        match self {
            Moment::PlanReady | Moment::NeedsAnswer => matches!(c, Desktop | Push | Email),
            Moment::AskStart | Moment::Started => c == Desktop,
            Moment::PrReady => matches!(c, Desktop | Digest),
            Moment::ReviewFindings | Moment::CiFailed => c == Desktop,
            Moment::Fixed => matches!(c, Desktop | Push),
            Moment::MachineOff => matches!(c, Push | Email),
            Moment::Limit => matches!(c, Desktop | Push),
            Moment::MovedToCloud => c == Digest,
            Moment::Failed => matches!(c, Desktop | Digest),
        }
    }
}

/// How long a machine is offered a notice it hasn't acknowledged; then it
/// is marked undelivered, and emailed if the moment allows.
pub const OFFER_AGAIN_SECS: i64 = 600;

/// Moments for one run within this many seconds become one notification.
pub const BATCH_SECS: i64 = 60;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Quiet {
    pub on: bool,
    /// `HH:MM` in the person's time zone.
    pub from: String,
    pub to: String,
    /// Urgent moments still come through.
    pub urgent_through: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Digest {
    pub on: bool,
    /// `HH:MM` in the person's time zone.
    pub at: String,
}

type Grid = BTreeMap<Moment, BTreeMap<Channel, bool>>;

/// `GET/PUT /api/local-runs/notifications`: a person's choices.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct LocalNotify {
    /// Moment by channel. Read leniently: a moment or channel CoderHelm no
    /// longer offers is dropped, a moment missing gets its defaults.
    #[serde(deserialize_with = "lenient_grid")]
    pub grid: Grid,
    pub quiet: Quiet,
    pub digest: Digest,
    /// The person's IANA time zone (`Europe/Madrid`). Empty until the
    /// settings page saves the browser's on the first visit; UTC till then.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub time_zone: String,
    /// Bumped on every save; send it back in `If-Match`.
    #[serde(default)]
    pub version: u64,
}

fn default_grid() -> Grid {
    Moment::ALL
        .iter()
        .map(|m| {
            (
                *m,
                m.channels()
                    .iter()
                    .map(|c| (*c, m.default_on(*c)))
                    .collect(),
            )
        })
        .collect()
}

/// The grid as saved, without what is no longer offered (a moment since
/// removed) and with the defaults for moments added since.
fn lenient_grid<'de, D: Deserializer<'de>>(d: D) -> Result<Grid, D::Error> {
    let raw: BTreeMap<String, BTreeMap<String, bool>> = BTreeMap::deserialize(d)?;
    let mut grid = default_grid();
    for (m, row) in raw {
        let Some(m) = Moment::from_code(&m) else {
            continue;
        };
        let cells = grid.entry(m).or_default();
        for (c, on) in row {
            if let Some(c) = Channel::from_code(&c).filter(|c| m.channels().contains(c)) {
                cells.insert(c, on);
            }
        }
    }
    Ok(grid)
}

impl LocalNotify {
    /// The defaults: desktop for most moments, email for a plan or a
    /// question, the digest for the pull request and what moved; quiet
    /// 19:00 to 08:00 with urgent ones through; a digest at 08:30.
    pub fn defaults() -> Self {
        LocalNotify {
            grid: default_grid(),
            quiet: Quiet {
                on: true,
                from: "19:00".into(),
                to: "08:00".into(),
                urgent_through: true,
            },
            digest: Digest {
                on: true,
                at: "08:30".into(),
            },
            time_zone: String::new(),
            version: 0,
        }
    }

    /// The person wants `m` on `c` (never a channel the moment can't use).
    pub fn wants(&self, m: Moment, c: Channel) -> bool {
        m.channels().contains(&c)
            && self
                .grid
                .get(&m)
                .and_then(|r| r.get(&c))
                .copied()
                .unwrap_or(false)
    }

    /// Why the choices can't be saved, or `None`.
    pub fn invalid(&self) -> Option<&'static str> {
        if !hm_ok(&self.quiet.from) || !hm_ok(&self.quiet.to) || !hm_ok(&self.digest.at) {
            return Some("Times are written as 19:00.");
        }
        if self.time_zone.len() > 64 {
            return Some("That time zone isn't one CoderHelm knows.");
        }
        None
    }

    /// The moments with a desktop notification on (the runner's own
    /// notifications follow them).
    pub fn desktop_moments(&self) -> Vec<Moment> {
        Moment::ALL
            .into_iter()
            .filter(|m| self.wants(*m, Channel::Desktop))
            .collect()
    }
}

fn hm_ok(v: &str) -> bool {
    let mut it = v.split(':');
    matches!(
        (it.next().and_then(|h| h.parse::<u32>().ok()), it.next().and_then(|m| m.parse::<u32>().ok()), it.next()),
        (Some(h), Some(m), None) if h < 24 && m < 60 && v.len() == 5
    )
}

/// The one key of a moment's notification: the same state change told
/// twice (the question asked, then the round parked on it; the lease lost
/// on the machine, then the cloud taking the round) has one key, so it is
/// shown, emailed and kept once. `version` is what moved: the round's
/// epoch, or 0.
pub fn key(run_id: &str, round: u32, moment: Moment, version: u64) -> String {
    format!("{run_id}:{round}:{}:{version}", moment.code())
}

/// A moment a machine shows as a desktop notification: the ticket key and
/// fixed words only (the lock screen may show them), and the signed-in
/// page a click opens. A notification never acts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Notice {
    /// The moment's [`key`]; the machine shows each id once.
    pub id: String,
    /// The fixed words' code ([`words`]).
    pub kind: String,
    pub ticket_key: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub run_id: String,
    /// The signed-in page a click opens.
    pub link: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub moment: Option<Moment>,
    /// Kinds of the same run batched into this one (within [`BATCH_SECS`]).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub also: Vec<String>,
}

/// A machine's answer for one notice: shown, or why not.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct NoticeAck {
    pub id: String,
    /// The OS took the notification.
    pub shown: bool,
    /// Why not (`notify-send exited 1`, `notifications are off`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub reason: String,
    /// What showed it ([`DesktopHealth::tool`]). Empty from a runner before
    /// 0.1.3: the poll's `desktop.tool` says it then.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub via: String,
}

/// Whether macOS or Linux confirmed a notification `via` this tool showed.
/// The helper waits for Notification Center's answer; `osascript` and
/// `terminal-notifier` exit 0 whether or not anything appeared (macOS
/// drops them silently when Script Editor or terminal-notifier isn't
/// allowed), so their "shown" is only "handed to the system".
pub fn confirmed_via(via: &str) -> bool {
    matches!(via, "helper" | "notify-send" | "test-stub" | VIA_SETTINGS)
}

/// Whether this machine can show notifications, as far as the runner can
/// tell. Never blocks work: it is told, not acted on.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct DesktopHealth {
    /// The last notification went through.
    pub ok: bool,
    /// Why not, in plain words ("Notifications are off for CoderHelm").
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub reason: String,
    /// What shows them: `helper`, `terminal-notifier`, `osascript`,
    /// `notify-send`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub tool: String,
    /// A click opens the run (false with `osascript`).
    #[serde(default)]
    pub clickable: bool,
    /// What macOS says about CoderHelm's notifications, read from the
    /// helper (a runner from 0.1.5 on, on a Mac with the helper):
    /// [`PERMISSION_ALLOWED`], [`PERMISSION_DENIED`],
    /// [`PERMISSION_NOT_ASKED`] or [`PERMISSION_BANNERS_OFF`]. Empty: not
    /// known (Linux, an older runner, no helper).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub permission: String,
}

/// macOS shows CoderHelm's notifications.
pub const PERMISSION_ALLOWED: &str = "allowed";
/// The person (or macOS, for them) said no: macOS won't ask again, only
/// System Settings turns them on.
pub const PERMISSION_DENIED: &str = "denied";
/// macOS hasn't asked yet.
pub const PERMISSION_NOT_ASKED: &str = "not_asked";
/// Allowed, but the banner style is None: they only collect in
/// Notification Center.
pub const PERMISSION_BANNERS_OFF: &str = "banners_off";

/// A runner that names this in its poll's `can` opens System Settings at
/// CoderHelm's notifications when it gets a notice of
/// [`OPEN_SETTINGS_KIND`] (the dashboard's "Open settings on my Mac").
pub const CAN_OPEN_NOTIFY_SETTINGS: &str = "open_notify_settings";

/// The notice kind that asks one machine to open System Settings at
/// CoderHelm's notifications. Shown nowhere: the machine opens the pane
/// and acknowledges it.
pub const OPEN_SETTINGS_KIND: &str = "open_settings";

/// What the runner's acknowledgement of [`OPEN_SETTINGS_KIND`] names as
/// its `via`.
pub const VIA_SETTINGS: &str = "settings";

impl DesktopHealth {
    /// macOS keeps CoderHelm's notifications from showing: off, or never
    /// asked.
    pub fn off_in_macos(&self) -> bool {
        matches!(
            self.permission.as_str(),
            PERMISSION_DENIED | PERMISSION_NOT_ASKED
        )
    }
}

/// The person's notification choices a machine follows for its own
/// notifications (asking before a start, started, moved, can't run).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RunnerNotify {
    /// Moments with a desktop notification on.
    #[serde(default)]
    pub desktop: Vec<Moment>,
    /// Quiet hours now, in the person's time zone.
    #[serde(default)]
    pub quiet_now: bool,
    /// Urgent moments come through quiet hours.
    #[serde(default)]
    pub urgent_through: bool,
}

impl RunnerNotify {
    /// Show `m` now: on in the grid, and not held by quiet hours.
    pub fn show_now(&self, m: Moment) -> bool {
        self.desktop.contains(&m) && (!self.quiet_now || (m.urgent() && self.urgent_through))
    }
}

/// One channel's health on the settings page.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ChannelHealth {
    /// `desktop`, `push` or `email`.
    pub channel: String,
    /// Where it goes: the machines' names, or the email address.
    #[serde(default)]
    pub target: String,
    /// `delivered`, `failed`, or `none` (nothing sent yet).
    pub state: String,
    /// The last delivery: what it was and when (RFC 3339).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub last_ok_what: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub last_ok_at: String,
    /// The last failure and its reason.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub last_fail_reason: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub last_fail_at: String,
    /// What showed the last delivery (desktop: `helper`, `osascript`, ...).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub last_ok_via: String,
    /// The last delivery was confirmed by the system ([`confirmed_via`]);
    /// false: handed to macOS without an answer, which may not show it.
    #[serde(default)]
    pub last_ok_confirmed: bool,
    /// What the person can do about the last delivery or failure, in one
    /// line ("Run coderhelm update on Dana's MacBook").
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub fix: String,
    /// Desktop: the person's Macs where macOS keeps CoderHelm's
    /// notifications from showing (their last heartbeat's permission).
    /// "Send a test" waits until they are on.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub off_in_macos: Vec<MacOff>,
}

/// A Mac where macOS keeps CoderHelm's notifications from showing.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct MacOff {
    pub device_id: String,
    pub name: String,
    /// [`PERMISSION_DENIED`] or [`PERMISSION_NOT_ASKED`].
    pub permission: String,
    /// Its runner opens System Settings when asked
    /// (`POST /api/local-runs/notifications/open-settings`).
    #[serde(default)]
    pub can_open: bool,
    /// It polled in the last two minutes: a request reaches it now.
    #[serde(default)]
    pub online: bool,
}

/// `POST /api/local-runs/notifications/open-settings`: asks a Mac to open
/// System Settings at CoderHelm's notifications. Followed like a desktop
/// test (`GET /api/local-runs/notifications/test/{id}`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct OpenSettingsRequest {
    /// The Mac ([`MacOff::device_id`]); empty: the person's one Mac with
    /// notifications off.
    #[serde(default)]
    pub device_id: String,
}

/// `GET /api/local-runs/notifications/health`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct NotifyHealth {
    pub channels: Vec<ChannelHealth>,
}

/// How long a line stays in the person's notifications inbox.
pub const INBOX_DAYS: i64 = 30;

/// The most lines `GET /api/local-runs/inbox` answers, newest first.
pub const INBOX_SHOWN: usize = 50;

/// One line of the person's notifications inbox (the bell in the
/// dashboard's top bar): every moment CoderHelm told them about, whichever
/// channels it went to, so nothing depends on a machine or a permission.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct InboxItem {
    pub id: String,
    /// The fixed words' code ([`KINDS`]).
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub moment: Option<Moment>,
    pub ticket_key: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub run_id: String,
    /// The same words a desktop notification shows ([`words`]).
    pub title: String,
    pub body: String,
    /// The dashboard page it opens (a path).
    pub link: String,
    /// When it was told (RFC 3339).
    pub at: String,
    pub read: bool,
}

/// `GET /api/local-runs/inbox`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Inbox {
    /// Newest first, at most [`INBOX_SHOWN`].
    pub items: Vec<InboxItem>,
    /// Unread lines, all of them (not only those shown).
    pub unread: u32,
    /// The team runs tickets on people's machines (local runs are on), so
    /// the moments can happen; with it off and nothing kept, the dashboard
    /// shows no bell.
    pub on: bool,
    /// The person's answer to "can my machine run tickets" (none without a
    /// machine), for the menu's status on every page
    /// (`crate::verdict`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verdict: Option<crate::verdict::Verdict>,
}

/// `POST /api/local-runs/inbox/read`: marks lines read.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct InboxRead {
    /// The lines to mark read; empty marks every line read.
    #[serde(default)]
    pub ids: Vec<String>,
}

/// `GET /api/local-runs/push/key`: whether this install sends Web Push,
/// and the team's public key (VAPID, base64url) a browser subscribes with.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct PushKey {
    pub available: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub public_key: String,
}

/// `POST /api/local-runs/push/subscriptions`: one browser's subscription.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct PushSubscription {
    /// The browser's push service address (`https://` only).
    pub endpoint: String,
    /// The browser's P-256 public key (base64url, 65 bytes).
    pub p256dh: String,
    /// The browser's auth secret (base64url, 16 bytes).
    pub auth: String,
    /// What the settings page names it ("iPhone, Safari").
    #[serde(default)]
    pub label: String,
}

/// A subscription kept (or removed).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct PushSubscribed {
    pub id: String,
}

/// `POST /api/local-runs/notifications/test`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct TestRequest {
    pub channel: Channel,
}

/// What a test did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct TestAnswer {
    pub sent: bool,
    /// One plain line: "Sent to Dana's MacBook" or why not.
    pub line: String,
    /// A desktop test's notice, to follow with
    /// `GET /api/local-runs/notifications/test/{id}` until each machine
    /// answers.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub id: String,
}

/// `GET /api/local-runs/notifications/test/{id}`: what each machine did
/// with a desktop test.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct TestStatus {
    pub id: String,
    /// Every machine answered, or the wait is over.
    pub done: bool,
    pub machines: Vec<TestMachine>,
}

/// One machine's answer to a desktop test.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct TestMachine {
    pub name: String,
    /// `waiting` (not taken yet), `taken` (taken, no answer yet),
    /// `delivered` (the system confirmed it), `handed` (handed to macOS,
    /// which may not show it), `failed`, or `missed` (no answer in time).
    pub state: String,
    /// The plain line: why it failed, or what to do.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub line: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub via: String,
}

/// How long a desktop test waits for the machines' answers: a machine that
/// is on takes a notice within a second or two of its long poll, and the
/// helper answers within a few more, so the page has a clear result
/// within about 15 seconds, never a "Sending..." that sits.
pub const TEST_WAIT_SECS: i64 = 15;

/// The first runner version whose macOS notifications are CoderHelm's own
/// (the helper app) and confirmed.
pub const CONFIRMED_NOTIFY_VERSION: &str = "0.1.3";

/// A ticket key as shown: letters, digits, `-` and `#` only.
pub fn shown_key(k: &str) -> String {
    k.chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '#'))
        .take(24)
        .collect()
}

/// The short phrase of a kind, for a batched title and the digest.
pub fn phrase(kind: &str) -> &'static str {
    match kind {
        "plan_ready" => "the plan is ready",
        "needs_answer" => "needs your answer",
        "team_asked" => "team work you routed asks its machine's owner",
        "ask_start" => "asks to start on this machine",
        "started" => "started on your machine",
        "finished" | "pr_ready" => "pull request open",
        "review_findings_local" | "review_findings_cloud" => "review findings",
        "ci_failed_local" | "ci_failed_cloud" => "CI failed",
        "fixed" => "a fix was pushed",
        "machine_off" => "waiting for your machine",
        k if k.starts_with("waiting_") => "waiting for your machine",
        "limit" => "waiting for your Claude plan to reset",
        "moved_to_cloud" => "moved to CoderHelm's cloud",
        "failed" => "stopped",
        "upload_refused" => "the upload was refused",
        "check_failed" => "didn't pass CoderHelm's checks",
        "removed" => "this machine was removed",
        "ready" => "set up on this machine",
        "test" => "a test",
        _ => "an update",
    }
}

/// Every kind a notice can carry; each has its own words.
pub const KINDS: &[&str] = &[
    "plan_ready",
    "needs_answer",
    "team_asked",
    "ask_start",
    "started",
    "finished",
    "pr_ready",
    "review_findings_local",
    "review_findings_cloud",
    "ci_failed_local",
    "ci_failed_cloud",
    "fixed",
    "machine_off",
    "waiting_off",
    "waiting_busy",
    "waiting_paused",
    "waiting_not_ready",
    "limit",
    "moved_to_cloud",
    "failed",
    "upload_refused",
    "check_failed",
    "removed",
    "ready",
    "test",
];

/// The kind's moment.
pub fn moment_of(kind: &str) -> Option<Moment> {
    Some(match kind {
        "plan_ready" => Moment::PlanReady,
        "needs_answer" | "team_asked" => Moment::NeedsAnswer,
        "ask_start" => Moment::AskStart,
        "started" => Moment::Started,
        "finished" | "pr_ready" => Moment::PrReady,
        "review_findings_local" | "review_findings_cloud" => Moment::ReviewFindings,
        "ci_failed_local" | "ci_failed_cloud" => Moment::CiFailed,
        "fixed" => Moment::Fixed,
        "machine_off" => Moment::MachineOff,
        k if k.starts_with("waiting_") => Moment::MachineOff,
        "limit" => Moment::Limit,
        "moved_to_cloud" => Moment::MovedToCloud,
        "failed" | "upload_refused" | "check_failed" => Moment::Failed,
        _ => return None,
    })
}

/// The fixed words of a notice: a title and a body, with the ticket key
/// and nothing else from the ticket.
pub fn words(kind: &str, ticket_key: &str) -> (String, String) {
    let k = shown_key(ticket_key);
    // Waiting for the machine, with why: `waiting_not_ready:<code>` says the
    // readiness code's own line.
    if let Some(why) = kind.strip_prefix("waiting_") {
        const ACTS: &str =
            "It waits for it. On the run page: Run in the cloud now, or Pick another machine.";
        let (title, reason) = match why.split_once(':') {
            Some(("not_ready", code)) => (
                format!("{k} is waiting for your machine: not ready"),
                serde_json::from_value::<crate::Readiness>(serde_json::Value::String(
                    code.to_string(),
                ))
                .map(|r| {
                    r.line()
                        .replace("{repo}", "the repo")
                        .replace("{tool}", "a tool")
                })
                .unwrap_or_else(|_| "Your machine isn't ready for it.".into()),
            ),
            _ => match why {
                "busy" => (
                    format!("{k} is waiting for your machine: busy"),
                    "Your machine is busy with other tickets.".into(),
                ),
                "paused" => (
                    format!("{k} is waiting for your machine: paused"),
                    "Your machine is paused.".into(),
                ),
                "not_ready" => (
                    format!("{k} is waiting for your machine: not ready"),
                    "Your machine isn't ready for it.".into(),
                ),
                _ => (
                    format!("{k} is waiting for your machine: asleep or off"),
                    "Your machine is asleep or off.".into(),
                ),
            },
        };
        return (title, format!("{reason} {ACTS}"));
    }
    let (t, b): (String, &str) = match kind {
        "plan_ready" => (
            format!("Plan ready: {k}"),
            "Read it on the run page. It waits for your machine.",
        ),
        "needs_answer" => (
            format!("{k} needs your answer"),
            "CoderHelm asked a question.",
        ),
        "team_asked" => (
            format!("{k}: team work you routed asks a question"),
            "Its machine's owner answers it. See it on the run page.",
        ),
        "ask_start" => (
            format!("Start {k} on this machine?"),
            "Run: coderhelm start, or let the cloud take it.",
        ),
        "started" => (
            format!("CoderHelm started {k}"),
            "On your machine. You can keep working.",
        ),
        "finished" | "pr_ready" => (
            format!("{k}: pull request open"),
            "Written on your machine, checked by CoderHelm.",
        ),
        "review_findings_local" => (
            format!("Review findings on {k}"),
            "Fixing them on your machine.",
        ),
        "review_findings_cloud" => (
            format!("Review findings on {k}"),
            "Fixing them in CoderHelm's cloud.",
        ),
        "ci_failed_local" => (format!("CI failed on {k}"), "Fixing it on your machine."),
        "ci_failed_cloud" => (
            format!("CI failed on {k}"),
            "Fixing it in CoderHelm's cloud.",
        ),
        "fixed" => (
            format!("{k}: fix pushed"),
            "CoderHelm checked the fix and pushed it to the pull request.",
        ),
        "machine_off" => (
            format!("{k} is waiting for your machine"),
            "It goes to the cloud unless your machine wakes.",
        ),
        "limit" => (
            "Your Claude plan is at its limit".into(),
            "Runs wait for the reset, or go to the cloud as you chose.",
        ),
        "moved_to_cloud" => (
            format!("{k} moved to the cloud"),
            "CoderHelm's cloud is finishing it.",
        ),
        "failed" => (format!("{k} stopped"), "Open the run in CoderHelm."),
        "upload_refused" => (format!("{k} wasn't uploaded"), "Open the run in CoderHelm."),
        "check_failed" => (
            format!("{k} failed CoderHelm's check"),
            "Open the run in CoderHelm.",
        ),
        "removed" => (
            "This machine was removed".into(),
            "CoderHelm deleted its repo copies.",
        ),
        "ready" => (
            "CoderHelm is set up on this machine".into(),
            "Notifications about your runs show here.",
        ),
        "test" => (
            "CoderHelm test notification".into(),
            "Its notifications reach this machine.",
        ),
        _ => (format!("{k}: an update"), "Open CoderHelm."),
    };
    (t, b.to_string())
}

impl Notice {
    /// The words shown: one moment's, or several of one run's in one line
    /// ("SHOP-412: CI failed, and review findings").
    pub fn words(&self) -> (String, String) {
        let (title, body) = words(&self.kind, &self.ticket_key);
        if self.also.is_empty() {
            return (title, body);
        }
        let mut parts = vec![phrase(&self.kind)];
        for k in &self.also {
            let p = phrase(k);
            if !parts.contains(&p) {
                parts.push(p);
            }
        }
        let last = self.also.last().map(String::as_str).unwrap_or(&self.kind);
        let list = match parts.split_last() {
            Some((tail, head)) if !head.is_empty() => format!("{}, and {tail}", head.join(", ")),
            _ => parts.join(""),
        };
        (
            format!("{}: {list}", shown_key(&self.ticket_key)),
            words(last, &self.ticket_key).1,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_kind_has_its_own_words_and_a_moment() {
        for k in KINDS {
            let (t, b) = words(k, "ACME-412");
            assert!(!t.contains("an update") && b != "Open CoderHelm.", "{k}");
            assert_ne!(phrase(k), "an update", "{k}");
            if !matches!(*k, "removed" | "ready" | "test") {
                assert!(moment_of(k).is_some(), "{k}");
            }
        }
        // The fix round's kind (gap 10).
        assert_eq!(words("fixed", "ACME-412").0, "ACME-412: fix pushed");
    }

    #[test]
    fn only_the_key_reaches_the_words() {
        let (t, _) = words("needs_answer", "ACME-412\" & do shell script \"x");
        assert_eq!(t, "ACME-412doshellscriptx needs your answer");
    }

    #[test]
    fn a_batch_is_one_line() {
        let n = Notice {
            id: key("run-1", 2, Moment::CiFailed, 3),
            kind: "ci_failed_local".into(),
            ticket_key: "ACME-412".into(),
            run_id: "run-1".into(),
            link: String::new(),
            moment: Some(Moment::CiFailed),
            also: vec!["review_findings_local".into()],
        };
        assert_eq!(
            n.words(),
            (
                "ACME-412: CI failed, and review findings".to_string(),
                "Fixing them on your machine.".to_string()
            )
        );
    }

    #[test]
    fn the_same_change_has_one_key() {
        assert_eq!(
            key("run-1", 1, Moment::NeedsAnswer, 4),
            key("run-1", 1, Moment::NeedsAnswer, 4)
        );
        assert_ne!(
            key("run-1", 1, Moment::NeedsAnswer, 4),
            key("run-1", 2, Moment::NeedsAnswer, 5)
        );
        assert_eq!(key("r", 1, Moment::MovedToCloud, 2), "r:1:moved_to_cloud:2");
    }

    #[test]
    fn old_choices_read_with_new_moments() {
        let saved = r#"{"grid":{"plan_ready":{"desktop":false,"push":true,"email":true,"digest":false},
            "gone_moment":{"desktop":true}},"quiet":{"on":true,"from":"19:00","to":"08:00","urgent_through":true},
            "digest":{"on":true,"at":"08:30"},"closed":"hold_until","hold_until":"09:00","max_hold_hours":16,"version":3}"#;
        let n: LocalNotify = serde_json::from_str(saved).unwrap();
        assert!(!n.wants(Moment::PlanReady, Channel::Desktop));
        assert!(n.wants(Moment::PlanReady, Channel::Email));
        assert!(n.wants(Moment::PlanReady, Channel::Push));
        // A moment added since: its defaults.
        assert!(n.wants(Moment::MachineOff, Channel::Email));
        assert_eq!(n.version, 3);
        let back = serde_json::to_value(&n).unwrap();
        assert!(back["grid"].get("gone_moment").is_none());
        assert!(back.get("closed").is_none() && back.get("hold_until").is_none());
        // Asking before a start is desktop only, whatever is sent.
        let mut n = LocalNotify::defaults();
        n.grid
            .entry(Moment::AskStart)
            .or_default()
            .insert(Channel::Email, true);
        assert!(!n.wants(Moment::AskStart, Channel::Email));
    }

    #[test]
    fn the_runner_follows_the_grid_and_quiet_hours() {
        let r = RunnerNotify {
            desktop: LocalNotify::defaults().desktop_moments(),
            quiet_now: true,
            urgent_through: true,
        };
        assert!(r.show_now(Moment::AskStart));
        assert!(!r.show_now(Moment::Started));
        assert!(!r.show_now(Moment::MovedToCloud));
        let day = RunnerNotify {
            quiet_now: false,
            ..r
        };
        assert!(day.show_now(Moment::Started));
        // Moved to the cloud is digest only by default.
        assert!(!day.show_now(Moment::MovedToCloud));
    }
}
