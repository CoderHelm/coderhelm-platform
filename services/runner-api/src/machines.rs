//! What the dashboard reads and sets: the person's machines and settings,
//! the admin's list, a run's local state, and the notices a machine shows.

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
    /// "Run my tickets on my machine".
    #[serde(default)]
    pub on: bool,
    /// Repositories (`owner/name`) that run here.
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
    /// The team's `local_runs` feature flag (platform admins).
    pub flag_on: bool,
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
    /// The person viewing may choose "Run on my machine" / "Wait for my
    /// machine" (they are the assignee).
    pub can_choose_local: bool,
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
