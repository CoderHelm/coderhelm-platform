//! What the dashboard reads and sets: the person's machines and settings,
//! the admin's list, a run's local state, and the notices a machine shows.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::poll::RepoReadiness;
use crate::progress::Event;
use crate::run::RoundKind;
use crate::upload::GateNote;
use crate::{AuthKind, Os, Readiness};

/// Where a run went, and why. Recorded on the run as `route_reason`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum RouteReason {
    /// The assignee's ready machine took it.
    AssigneeRunner,
    /// The assignee's machine was offline; CoderHelm waited, then the cloud.
    AssigneeOfflineWaited,
    /// The assignee has no machine, or theirs is switched off.
    NoRunner,
    /// The assignee's machine reported a problem (signed out, too old).
    RunnerNotReady,
    /// The team's policy keeps this repository or person in the cloud.
    PolicyDenied,
    /// Nobody is assigned, or the assignee isn't a linked member.
    Unassigned,
    /// Someone chose "Run in cloud".
    OverrideCloud,
    /// The assignee chose "Run on my machine".
    OverrideLocal,
    /// Assigned to CoderHelm itself: a cloud run, as always.
    CoderhelmAssignee,
    /// Local runs are off for the team.
    LocalRunsOff,
    /// The kind of round never runs on a machine (a merge conflict, a
    /// flaky rerun), or the team keeps fix rounds in the cloud.
    RoundCloudOnly,
    /// The person's daily local fix rounds, or the pull request's, are
    /// used up.
    RoundCap,
    /// A follow-up went where its run started (the machine, or the cloud
    /// for a run that started there).
    OriginMachine,
    /// The run's machine was off; CoderHelm waited by the person's choice
    /// for it, then the cloud.
    OriginMachineWaited,
    /// The run's machine was busy with another ticket past the team's
    /// wait: the cloud.
    OriginMachineBusyCloud,
    /// The ticket was reassigned: the new assignee's settings decide.
    Reassigned,
}

impl RouteReason {
    pub fn as_str(self) -> &'static str {
        match self {
            RouteReason::AssigneeRunner => "assignee_runner",
            RouteReason::AssigneeOfflineWaited => "assignee_offline_waited",
            RouteReason::NoRunner => "no_runner",
            RouteReason::RunnerNotReady => "runner_not_ready",
            RouteReason::PolicyDenied => "policy_denied",
            RouteReason::Unassigned => "unassigned",
            RouteReason::OverrideCloud => "override_cloud",
            RouteReason::OverrideLocal => "override_local",
            RouteReason::CoderhelmAssignee => "coderhelm_assignee",
            RouteReason::LocalRunsOff => "local_runs_off",
            RouteReason::RoundCloudOnly => "round_cloud_only",
            RouteReason::RoundCap => "round_cap",
            RouteReason::OriginMachine => "origin_machine",
            RouteReason::OriginMachineWaited => "origin_machine_waited",
            RouteReason::OriginMachineBusyCloud => "origin_machine_busy_cloud",
            RouteReason::Reassigned => "reassigned",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        serde_json::from_value(serde_json::Value::String(s.to_string())).ok()
    }
}

/// Where a run (or round) executes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Executor {
    #[default]
    Cloud,
    Local,
}

/// A local run's state, as the run page's badge shows it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum LocalState {
    /// Planned on the server, waiting for its turn on the machine.
    Queued,
    /// Held for the assignee's yes (they ask before each start).
    AwaitingStart,
    /// Offered to the machine; not claimed yet.
    Offered,
    /// No ready machine: the cloud takes over at `fallback_at`.
    WaitingForMachine,
    Running,
    /// The final upload is being checked by the gate.
    Uploading,
    /// The server re-checks the work in its sandbox.
    Checking,
    /// The server's check failed (it passed on the machine).
    CheckFailed,
    /// Parked on a question; the machine holds nothing.
    NeedsAnswer,
    /// Paused on the person's Claude plan limit.
    Limit,
    /// Heartbeats stopped; the cloud takes over at `fallback_at`.
    StoppedReporting,
    /// Files outside the plan wait for the person to keep or drop.
    HeldFiles,
    /// The upload was refused; nothing was pushed.
    Refused,
    /// The cloud took it (with `route_reason` or `moved_reason`).
    MovedToCloud,
    /// The work is pushed and the run goes on as any run.
    Pushed,
}

/// A machine, as the person's card and the admin's list show it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Machine {
    pub device_id: String,
    pub machine_name: String,
    pub os: Os,
    pub os_user: String,
    pub person_id: String,
    pub person_name: String,
    pub runner_version: String,
    #[serde(default)]
    pub claude_version: String,
    #[serde(default)]
    pub auth: AuthKind,
    /// `ready`, `not_ready`, `offline`, `paused`, `removed` or `left` (the
    /// person is no longer on the team and the machine hasn't checked in
    /// since).
    pub state: String,
    #[serde(default)]
    pub readiness: Vec<Readiness>,
    #[serde(default)]
    pub repos: Vec<RepoReadiness>,
    #[serde(default)]
    pub last_seen: String,
    /// Runs it holds now.
    #[serde(default)]
    pub running: Vec<RunRef>,
    pub created_at: String,
}

/// A run named by its ticket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RunRef {
    pub run_id: String,
    pub ticket_key: String,
}

/// How fix rounds use the person's machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum FixChoice {
    #[default]
    Always,
    /// Only when the machine says its person was active in the last 15
    /// minutes.
    WhileActive,
    Never,
}

/// "Follow-ups on my runs": where CI fixes, review fixes, `@coderhelm`
/// asks and the coding round after a new plan go.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum FollowUps {
    /// "Where the run started".
    #[default]
    Origin,
    /// "Any of my machines" (the preferred ready one).
    AnyMachine,
    /// "Always the cloud".
    Cloud,
}

/// What a Claude plan limit does to the person's runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum LimitChoice {
    Wait,
    Cloud,
    #[default]
    Ask,
}

/// The person's own settings ("Run on my machine" card).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct PersonSettings {
    /// "Run my tickets on my machine". On unless the person turned it off:
    /// nothing reaches a machine they haven't installed and allowed.
    #[serde(default = "yes")]
    pub on: bool,
    /// Repositories (`owner/name`) that run here; empty: every repository
    /// the machine reports ready.
    #[serde(default)]
    pub repos: Vec<String>,
    #[serde(default)]
    pub fixes: FixChoice,
    #[serde(default)]
    pub limit: LimitChoice,
    #[serde(default = "yes")]
    pub pause_on_low_battery: bool,
    /// Tickets at the same time, 1 to 3.
    #[serde(default = "one")]
    pub slots: u32,
    /// Paused from the dashboard.
    #[serde(default)]
    pub paused: bool,
    /// Bumped on every save; a save that read an older one is refused.
    #[serde(default)]
    pub version: u64,
    /// A notification asks before each start; no answer in 2 minutes and
    /// the machine's offline choice decides.
    #[serde(default)]
    pub ask_before_start: bool,
    /// Each machine's own choice when it is off (device id to choice); the
    /// team's fallback when absent. Bounded by the team's longest hold.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub machine_offline: BTreeMap<String, crate::policy::Fallback>,
    /// Commands the person allows on each machine (device id to commands),
    /// within the shapes the team permits. Off unless set.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub allowed_commands: BTreeMap<String, Vec<AllowedCommand>>,
    /// Which machine gets new tickets.
    #[serde(default)]
    pub preferred_machine: PreferredMachine,
    /// "My own dev database" on each machine (device id to on), within
    /// what the team allows. Off unless set.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub my_dev_database: BTreeMap<String, bool>,
    /// "Follow-ups on my runs".
    #[serde(default)]
    pub follow_ups: FollowUps,
}

/// A command shape a person allows on one machine, for one repository.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct AllowedCommand {
    /// A `Bash(...)` rule body, as `make test-integration *`. Never one
    /// whose first word is hard-denied (`crate::commands`).
    pub shape: String,
    /// `owner/name`.
    pub repo: String,
    /// Where it comes from, in a few words.
    #[serde(default)]
    pub note: String,
    #[serde(default)]
    pub on: bool,
}

/// Which of the person's machines gets new tickets.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "pick", rename_all = "snake_case")]
pub enum PreferredMachine {
    /// The ready machine heard from last.
    #[default]
    LastUsed,
    /// The first ready one of these.
    InOrder { order: Vec<String> },
}

fn yes() -> bool {
    true
}
fn one() -> u32 {
    1
}

impl Default for PersonSettings {
    fn default() -> Self {
        serde_json::from_str("{}").expect("every field has a default")
    }
}

/// The team's side, as the person's card needs it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct TeamSide {
    /// The policy's mode is not `off`.
    pub policy_on: bool,
    /// The kill switch.
    pub paused: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub paused_by: String,
    /// Minutes before the cloud takes a run whose machine is offline;
    /// absent under `wait`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fallback_minutes: Option<u32>,
    /// What the team allows for data from local runs.
    #[serde(default)]
    pub data: DataSide,
}

/// The team's data rules, as the person's settings show them.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct DataSide {
    /// "Team data sources in local runs" is on.
    #[serde(default)]
    pub team_sources: bool,
    /// "People's own dev databases" is on.
    #[serde(default)]
    pub own_databases: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_hosts: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub never_hosts: Vec<String>,
}

impl DataSide {
    pub fn of(p: &crate::data::DataPolicy) -> Self {
        DataSide {
            team_sources: p.team_sources,
            own_databases: p.own_databases,
            allowed_hosts: if p.own_databases {
                p.allowed_hosts.clone()
            } else {
                Vec::new()
            },
            never_hosts: if p.own_databases {
                p.never_hosts.clone()
            } else {
                Vec::new()
            },
        }
    }
}

impl PersonSettings {
    /// The person turned their own dev database on for this machine.
    pub fn my_db_on(&self, device: &str) -> bool {
        self.my_dev_database.get(device).copied().unwrap_or(false)
    }
}

/// `GET /api/local-runs/me`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Me {
    pub team: TeamSide,
    pub settings: PersonSettings,
    pub machines: Vec<Machine>,
    pub github_linked: bool,
    /// The one-line install command for this install.
    pub install_command: String,
    /// The person's rounds waiting for or running on their machines, the
    /// running one first.
    #[serde(default)]
    pub queue: Vec<QueueItem>,
    /// Their last local runs.
    #[serde(default)]
    pub recent: Vec<RecentRun>,
    /// The last 30 days, from server-observed outcomes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stats: Option<Stats>,
    /// The admin to ask while runs on machines are off.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub admin_name: String,
    /// The person's email, for "Send me the link".
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub email: String,
}

/// One round in the person's queue.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct QueueItem {
    pub run_id: String,
    pub ticket_key: String,
    pub title: String,
    /// For the one running: its plan task and how many.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub of: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub minutes: Option<u32>,
}

/// How a recent local run ended up.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum RecentOutcome {
    PrOpen,
    Merged,
    Moved,
    Closed,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RecentRun {
    pub run_id: String,
    pub ticket_key: String,
    pub title: String,
    pub outcome: RecentOutcome,
    pub at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Stats {
    pub runs_30d: u32,
    pub merged_30d: u32,
    /// Pull requests whose CI passed on the first try.
    pub first_try: u32,
}

/// `GET /api/local-runs/foryou`: the person's local queue for For you.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct LocalForYou {
    /// On or waiting for the person's machines.
    pub running: Vec<LocalForYouRun>,
    /// Their tickets that went to the cloud (or another machine).
    pub elsewhere: Vec<LocalForYouRun>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct LocalForYouRun {
    pub run_id: String,
    pub ticket_key: String,
    pub title: String,
    pub task: u32,
    pub of: u32,
    /// The one line For you shows.
    pub line: String,
    pub executor: Executor,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub machine_name: String,
    /// Waiting for an offline machine: when the cloud takes it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub fallback_at: String,
    /// Held for the person's yes (Start on the dashboard).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub awaiting_start: bool,
}

/// Where a pool stands against the other.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum PoolStatus {
    Even,
    Trying,
    Ahead,
    Behind,
}

/// One pool's outcomes over 30 days. Only server-observed outcomes count
/// (merges, CI on GitHub, fix rounds, reverts); nothing a machine reports
/// about itself.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct PoolStats {
    pub runs: u32,
    pub merged: u32,
    pub first_try: u32,
    /// Fix rounds per pull request, on average.
    pub rounds: f64,
    /// Median minutes from start to the pull request.
    pub minutes_to_pr: u32,
    pub reverted: u32,
    /// Tokens per merged pull request on the team's budget; absent for the
    /// local pool (each person's own plan).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens_per_merge: Option<u64>,
    pub status: PoolStatus,
    pub note: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machines: Option<u32>,
    /// Runs whose work passed on the machine and on CoderHelm's check.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_pass: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct MachinePool {
    pub machine_name: String,
    pub person_name: String,
    pub runs: u32,
    pub merged: u32,
    pub first_try: u32,
    pub rounds: u32,
    pub reverted: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct LearningFinding {
    pub title: String,
    pub body: String,
}

/// `GET /api/local-runs/learning`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct LocalLearning {
    pub cloud: PoolStats,
    pub local: PoolStats,
    pub by_machine: Vec<MachinePool>,
    pub findings: Vec<LearningFinding>,
}

/// A moment a person may be told about.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Moment {
    PlanReady,
    NeedsAnswer,
    Started,
    PrReady,
    Fixed,
    Limit,
    Failed,
}

impl Moment {
    pub const ALL: [Moment; 7] = [
        Moment::PlanReady,
        Moment::NeedsAnswer,
        Moment::Started,
        Moment::PrReady,
        Moment::Fixed,
        Moment::Limit,
        Moment::Failed,
    ];

    /// Someone is blocked on the person: shown in quiet hours when they let
    /// urgent ones through.
    pub fn urgent(self) -> bool {
        matches!(
            self,
            Moment::PlanReady | Moment::NeedsAnswer | Moment::Limit
        )
    }
}

/// Where a person is told.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Channel {
    Desktop,
    Push,
    Email,
    Digest,
}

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

/// "When my machine is closed".
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Closed {
    /// The cloud after the team's wait.
    #[default]
    Cloud,
    /// Hold until the machine is back (bounded by `max_hold_hours`).
    Hold,
    /// Hold until `hold_until`, then the cloud.
    HoldUntil,
}

/// `GET/PUT /api/local-runs/notifications`: a person's choices.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct LocalNotify {
    pub grid: BTreeMap<Moment, BTreeMap<Channel, bool>>,
    pub quiet: Quiet,
    pub digest: Digest,
    pub closed: Closed,
    /// `HH:MM` in the person's time zone, for `hold_until`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hold_until: Option<String>,
    /// The team's longest hold (read only; the team's policy sets it).
    pub max_hold_hours: u32,
    /// The person's IANA time zone (`Europe/Madrid`); UTC when absent.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub time_zone: String,
    /// Bumped on every save; send it back in `If-Match`.
    #[serde(default)]
    pub version: u64,
}

impl LocalNotify {
    /// The defaults of the design (15.3): desktop for every moment, push for
    /// the urgent ones, email for plan ready and questions, digest for the
    /// rest; quiet 19:00 to 08:00 with urgent ones through; a digest at
    /// 08:30; the cloud when the machine is closed.
    pub fn defaults(max_hold_hours: u32) -> Self {
        let grid = Moment::ALL
            .iter()
            .map(|m| {
                let urgent = m.urgent();
                (
                    *m,
                    BTreeMap::from([
                        (Channel::Desktop, true),
                        (Channel::Push, urgent),
                        (
                            Channel::Email,
                            matches!(m, Moment::PlanReady | Moment::NeedsAnswer),
                        ),
                        (Channel::Digest, !urgent),
                    ]),
                )
            })
            .collect();
        LocalNotify {
            grid,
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
            closed: Closed::Cloud,
            hold_until: None,
            max_hold_hours,
            time_zone: String::new(),
            version: 0,
        }
    }

    /// The person wants `m` on `c`.
    pub fn wants(&self, m: Moment, c: Channel) -> bool {
        self.grid
            .get(&m)
            .and_then(|r| r.get(&c))
            .copied()
            .unwrap_or(false)
    }

    /// Why the choices can't be saved, or `None`.
    pub fn invalid(&self) -> Option<&'static str> {
        let hm = |v: &str| {
            let mut it = v.split(':');
            matches!(
                (it.next().and_then(|h| h.parse::<u32>().ok()), it.next().and_then(|m| m.parse::<u32>().ok()), it.next()),
                (Some(h), Some(m), None) if h < 24 && m < 60 && v.len() == 5
            )
        };
        if !hm(&self.quiet.from) || !hm(&self.quiet.to) || !hm(&self.digest.at) {
            return Some("Times are written as 19:00.");
        }
        if self.closed == Closed::HoldUntil && !self.hold_until.as_deref().is_some_and(hm) {
            return Some("Say until when to hold, as 09:00.");
        }
        if self.time_zone.len() > 64 {
            return Some("That time zone isn't one CoderHelm knows.");
        }
        None
    }
}

/// `POST /api/local-runs/kill`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct KillSwitch {
    pub paused: bool,
}

/// `POST /api/runs/{run_id}/local/where` (and Give to CoderHelm's choice).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Where {
    /// "Run on my machine" (assignee only).
    Local,
    /// "Run in cloud" / "Run in cloud now" (anyone with run rights).
    Cloud,
    /// "Wait for my machine" (assignee only): the fallback waits.
    WaitForMachine,
}

/// Body of `POST /api/runs/{run_id}/local/where`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct WhereRequest {
    #[serde(rename = "where")]
    pub to: Where,
}

/// One round of a run, local or cloud.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RoundView {
    pub round: u32,
    pub kind: RoundKind,
    pub executor: Executor,
    pub route_reason: RouteReason,
    /// `working`, `done` or `failed`.
    pub state: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub started_at: String,
}

/// `GET /api/runs/{run_id}/local`: a run's local side, for the run page.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RunLocal {
    pub run_id: String,
    pub executor: Executor,
    pub route_reason: RouteReason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<LocalState>,
    /// The machine's person, and the machine's name (shown to the team as
    /// "{person}'s machine"; the name only to the person and admins).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub person_name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub machine_name: String,
    pub round: u32,
    pub epoch: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub lease_until: String,
    /// When the cloud takes over, while waiting for the machine.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub fallback_at: String,
    /// When the person's Claude plan resets, while on a limit.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub resets_at: String,
    /// The current round's progress, oldest first.
    #[serde(default)]
    pub progress: Vec<Event>,
    /// What the upload gate said (refusals, held files, flags).
    #[serde(default)]
    pub gate: Vec<GateNote>,
    /// `verified_on_coderhelm`, `checked_on_machine_only`, or empty before
    /// the check.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub trust: String,
    #[serde(default)]
    pub rounds: Vec<RoundView>,
    /// How the current CI fix round reproduces the failing check, when it
    /// does (names of secrets only, never values).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repro: Option<crate::repro::ReproBrief>,
    /// Each round's evidence, newest round first. A note for people, never
    /// a pass.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub evidence: Vec<crate::evidence::EvidenceRound>,
    /// The machine's result and CI's disagree: passed there, failed in CI.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub differs: Option<crate::evidence::Differs>,
    /// The person viewing may choose "Run on my machine" / "Wait for my
    /// machine" (they are the assignee).
    pub can_choose_local: bool,
    /// Where this run's follow-ups go, and the one waiting now.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub follow: Option<FollowView>,
}

/// The run page's "Where follow-ups run" card.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct FollowView {
    /// `origin_machine` (the machine the run started on), `any_machine`,
    /// `cloud` (the run started there, or the person or run chose it) or
    /// `assignee_rule` (the team's rule, or a reassigned ticket).
    pub goes_to: String,
    /// Where the run started.
    pub origin_executor: Executor,
    /// The machine's name to its person and admins, else "{person}'s
    /// machine"; empty for a run that started in the cloud.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub machine: String,
    /// `ready`, `busy`, `asleep` (not heard from), `paused`, `removed`, or
    /// empty for the cloud.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub machine_state: String,
    /// The person's choice for that machine when it is off.
    pub if_off: crate::policy::Fallback,
    /// Minutes for `wait_then_cloud`; hours for `wait`.
    pub if_off_minutes: u32,
    pub max_hold_hours: u32,
    /// The team's "A round waiting behind another ticket goes to the cloud
    /// after".
    pub busy_wait_minutes: u32,
    /// Local fix rounds today: on this pull request (both executors), and
    /// the person's.
    pub pr_rounds_today: u32,
    pub max_pr_rounds: u32,
    pub person_rounds_today: u32,
    pub max_person_rounds: u32,
    /// The run's own choice: `cloud` ("Send follow-ups to the cloud") or
    /// `local_once` ("Run the next round on my machine"); empty for none.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub run_choice: String,
    /// The follow-up round waiting now, if one is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending: Option<PendingFollowUp>,
    /// The viewer is the run's person: the buttons act for them.
    pub can_act: bool,
}

/// A follow-up round waiting for the run's machine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct PendingFollowUp {
    pub round: u32,
    pub kind: RoundKind,
    /// `waiting_for_machine` (it is off), `queued_behind` (busy with
    /// another ticket), `offered`, `running`.
    pub state: String,
    /// What the round is for, in the server's words: "2 review findings",
    /// "CI fix", "@coderhelm ask from Sam Lee".
    pub what: String,
    pub asked_at: String,
    /// When the cloud takes it; empty while it holds up to the team's
    /// longest hold with no time set.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub cloud_at: String,
    /// The ticket the machine is busy with, when queued behind one.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub after_ticket: String,
    /// Rounds ahead of it on that machine.
    #[serde(default)]
    pub ahead: u32,
    /// Triggers joined into this one round.
    #[serde(default)]
    pub parts: u32,
}

/// `POST /api/runs/{run_id}/local/follow-up`: the run's person acts on its
/// follow-ups.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum FollowAction {
    /// "Run in cloud now": the waiting round goes to the cloud.
    CloudNow,
    /// "Wait for my MacBook": the waiting round holds up to the team's
    /// longest hold.
    WaitForMachine,
    /// "Send follow-ups to the cloud": this run's next rounds too.
    FollowUpsToCloud,
    /// "Follow-ups go to my machine again": undo the above.
    FollowUpsToMachine,
    /// "Run the next round on my machine", for a run that started in the
    /// cloud: once.
    NextOnMyMachine,
}

/// Body of `POST /api/runs/{run_id}/local/follow-up`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct FollowRequest {
    pub action: FollowAction,
}

/// A moment the machine shows as a desktop notification. Only the ticket
/// key and a fixed phrase; the runner applies the OS's preview settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Notice {
    pub id: String,
    /// `needs_answer`, `finished`, `failed`, `moved_to_cloud`, `limit`,
    /// `upload_refused`, `check_failed`, `removed`.
    pub kind: String,
    pub ticket_key: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub run_id: String,
    /// The signed-in page that acts on it (a notification never acts).
    pub link: String,
}
