//! What the dashboard reads and sets: the person's machines and settings,
//! the admin's list, a run's local state, and the notices a machine shows.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::poll::RepoReadiness;
use crate::progress::Event;
use crate::run::RoundKind;
use crate::upload::GateNote;
use crate::{AuthKind, Os, Readiness};

pub use crate::notify::{Channel, Digest, LocalNotify, Moment, Notice, Quiet};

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
    /// Two people claim the assignee's Jira account: it routes to neither
    /// until one of them proves it is theirs with the Jira code.
    JiraLinkContested,
    /// The person who confirmed the assignee's Jira account has another
    /// name than the one Jira shows: theirs once they prove it with the
    /// Jira code.
    JiraNameMismatch,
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
    /// Someone other than the assignee gave the work to CoderHelm (a
    /// voyage item a manager assigned): it runs in CoderHelm's cloud until
    /// the assignee takes it, never on their machine unasked.
    AssignedByOther,
    /// The person took the run over and gave it back: it goes on from
    /// their changes (`crate::handed`).
    HandedBack,
    /// The team runs this kind of work in CoderHelm's cloud ("Where work
    /// runs").
    KindCloud,
    /// The team routes this kind of work to one machine, and it was ready.
    TeamMachine,
    /// The team's machine for this kind was offline: the cloud.
    TeamMachineOffline,
    /// The team's machine was busy past its at-once limit: the cloud.
    TeamMachineBusy,
    /// Its owner paused the team's machine: the cloud.
    TeamMachinePaused,
    /// The team's machine doesn't have the repository ready: the cloud.
    TeamMachineNoRepo,
    /// The team's machine reported a problem (signed out, too old): the
    /// cloud.
    TeamMachineNotReady,
    /// The machine's owner doesn't allow this kind of team work on it
    /// (any more): the cloud.
    TeamMachineNoConsent,
    /// The team's machine was removed, or its owner left the team: the
    /// cloud.
    TeamMachineGone,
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
            RouteReason::JiraLinkContested => "jira_link_contested",
            RouteReason::JiraNameMismatch => "jira_name_mismatch",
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
            RouteReason::AssignedByOther => "assigned_by_other",
            RouteReason::HandedBack => "handed_back",
            RouteReason::KindCloud => "kind_cloud",
            RouteReason::TeamMachine => "team_machine",
            RouteReason::TeamMachineOffline => "team_machine_offline",
            RouteReason::TeamMachineBusy => "team_machine_busy",
            RouteReason::TeamMachinePaused => "team_machine_paused",
            RouteReason::TeamMachineNoRepo => "team_machine_no_repo",
            RouteReason::TeamMachineNotReady => "team_machine_not_ready",
            RouteReason::TeamMachineNoConsent => "team_machine_no_consent",
            RouteReason::TeamMachineGone => "team_machine_gone",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        serde_json::from_value(serde_json::Value::String(s.to_string())).ok()
    }
}

/// Why a run codes where it does, as the run page says it: finer than
/// [`RouteReason`] (which Learning and the follow-up rules read). The
/// router decides it with the executor (`route::decide`); recorded on the
/// run as `route_why` at the hand-off.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum WhereWhy {
    /// The assignee's machine is ready for it.
    MachineReady,
    /// The assignee's machines are all asleep or closed (a local run
    /// waits for one; with no wait, the cloud).
    MachineOffline,
    /// The assignee's machines are busy with other tickets.
    MachineBusy,
    /// The assignee paused their machines.
    MachinePaused,
    /// Every online machine reported a problem (signed out, too old, the
    /// repository not ready there).
    MachineNotReady,
    /// The assignee has no machine connected.
    NotSetUp,
    /// The assignee's machines haven't been heard from in
    /// [`MACHINE_GONE_DAYS`] days: treated as gone (uninstalled without
    /// telling CoderHelm), so nothing waits for them.
    MachineGone,
    /// The assignee's "Run my tickets on my machine" is off or paused.
    SwitchedOff,
    /// The assignee didn't pick this repository on their machine.
    RepoNotPicked,
    /// Nobody is assigned to the ticket.
    NotAssigned,
    /// The tracker's assignee isn't linked to a member (their Jira account
    /// isn't linked to CoderHelm).
    JiraNotLinked,
    /// The tracker's assignee linked their Jira account but hasn't
    /// confirmed it is theirs (the Jira code), so it can't route to them.
    JiraLinkUnconfirmed,
    /// Two people claim the tracker assignee's Jira account
    /// ([`RouteReason::JiraLinkContested`]).
    JiraLinkContested,
    /// The person who confirmed the account has another name than Jira
    /// shows ([`RouteReason::JiraNameMismatch`]).
    JiraNameMismatch,
    /// The assignee hasn't linked GitHub.
    GithubNotLinked,
    /// The assignee's GitHub access can't read the repository.
    NoRepoAccess,
    /// The team's policy keeps this repository in the cloud.
    TeamCloudRepo,
    /// The team's policy keeps this person in the cloud.
    TeamCloudPerson,
    /// Local runs are off for the team.
    LocalRunsOff,
    /// An admin paused runs on people's machines.
    LocalRunsPaused,
    /// Someone chose CoderHelm's cloud for this run.
    ChoseCloud,
    /// The assignee chose their machine for this run.
    ChoseLocal,
    /// Assigned to CoderHelm itself.
    CoderhelmAssignee,
    /// Someone other than the assignee gave the work to CoderHelm.
    AssignedByOther,
    /// The assignee has too many tickets waiting for their machines.
    TooManyWaiting,
    /// The work never codes on a machine (more than one repository, a
    /// security fix, a dependency run, nothing to change).
    CloudOnlyWork,
    /// Something the preview needs couldn't be read just now (a policy,
    /// a person's settings, their machines or GitHub access): the place
    /// shown is a guess, read again on the next look, and no move is
    /// offered on it.
    NotChecked,
    /// Decided before reasons were recorded: `route_reason` says it.
    #[default]
    Other,
}

impl WhereWhy {
    pub fn as_str(self) -> &'static str {
        match self {
            WhereWhy::MachineReady => "machine_ready",
            WhereWhy::MachineOffline => "machine_offline",
            WhereWhy::MachineBusy => "machine_busy",
            WhereWhy::MachinePaused => "machine_paused",
            WhereWhy::MachineNotReady => "machine_not_ready",
            WhereWhy::NotSetUp => "not_set_up",
            WhereWhy::MachineGone => "machine_gone",
            WhereWhy::SwitchedOff => "switched_off",
            WhereWhy::RepoNotPicked => "repo_not_picked",
            WhereWhy::NotAssigned => "not_assigned",
            WhereWhy::JiraNotLinked => "jira_not_linked",
            WhereWhy::JiraLinkUnconfirmed => "jira_link_unconfirmed",
            WhereWhy::JiraLinkContested => "jira_link_contested",
            WhereWhy::JiraNameMismatch => "jira_name_mismatch",
            WhereWhy::GithubNotLinked => "github_not_linked",
            WhereWhy::NoRepoAccess => "no_repo_access",
            WhereWhy::TeamCloudRepo => "team_cloud_repo",
            WhereWhy::TeamCloudPerson => "team_cloud_person",
            WhereWhy::LocalRunsOff => "local_runs_off",
            WhereWhy::LocalRunsPaused => "local_runs_paused",
            WhereWhy::ChoseCloud => "chose_cloud",
            WhereWhy::ChoseLocal => "chose_local",
            WhereWhy::CoderhelmAssignee => "coderhelm_assignee",
            WhereWhy::AssignedByOther => "assigned_by_other",
            WhereWhy::TooManyWaiting => "too_many_waiting",
            WhereWhy::CloudOnlyWork => "cloud_only_work",
            WhereWhy::NotChecked => "not_checked",
            WhereWhy::Other => "other",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        serde_json::from_value(serde_json::Value::String(s.to_string())).ok()
    }

    /// The closest reason for a run routed before `route_why` was kept.
    pub fn of_reason(r: RouteReason) -> Self {
        match r {
            RouteReason::AssigneeRunner => WhereWhy::MachineReady,
            RouteReason::AssigneeOfflineWaited | RouteReason::OriginMachineWaited => {
                WhereWhy::MachineOffline
            }
            RouteReason::OriginMachineBusyCloud => WhereWhy::MachineBusy,
            RouteReason::RunnerNotReady => WhereWhy::MachineNotReady,
            RouteReason::Unassigned => WhereWhy::NotAssigned,
            RouteReason::JiraLinkContested => WhereWhy::JiraLinkContested,
            RouteReason::JiraNameMismatch => WhereWhy::JiraNameMismatch,
            RouteReason::OverrideCloud => WhereWhy::ChoseCloud,
            RouteReason::OverrideLocal => WhereWhy::ChoseLocal,
            RouteReason::CoderhelmAssignee => WhereWhy::CoderhelmAssignee,
            RouteReason::LocalRunsOff => WhereWhy::LocalRunsOff,
            RouteReason::AssignedByOther => WhereWhy::AssignedByOther,
            RouteReason::RoundCap => WhereWhy::TooManyWaiting,
            RouteReason::RoundCloudOnly => WhereWhy::CloudOnlyWork,
            // Team work ("Where work runs"): the nearest words; the run
            // page's team line says the rest.
            RouteReason::TeamMachine => WhereWhy::MachineReady,
            RouteReason::TeamMachineOffline => WhereWhy::MachineOffline,
            RouteReason::TeamMachineBusy => WhereWhy::MachineBusy,
            RouteReason::TeamMachinePaused => WhereWhy::MachinePaused,
            RouteReason::TeamMachineNotReady | RouteReason::TeamMachineNoRepo => {
                WhereWhy::MachineNotReady
            }
            RouteReason::TeamMachineNoConsent => WhereWhy::SwitchedOff,
            RouteReason::TeamMachineGone => WhereWhy::NotSetUp,
            RouteReason::KindCloud => WhereWhy::Other,
            RouteReason::NoRunner
            | RouteReason::PolicyDenied
            | RouteReason::OriginMachine
            | RouteReason::Reassigned
            | RouteReason::HandedBack => WhereWhy::Other,
        }
    }
}

/// Whether the run's coding step has been routed yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum PlacementStage {
    /// The run's first step: CoderHelm reads the ticket and its comments
    /// (and picks a Jira ticket's repo) on its own servers. Nothing is
    /// decided yet about where the plan and the code go; `next` names the
    /// machine they go to when the router would send them to a ready one
    /// now, and nothing is said otherwise.
    Reading,
    /// Still planning: where its coding step goes if the hand-off after
    /// the plan were now (read again on each look).
    AfterPlan,
    /// Routed at the hand-off (or the run never codes on a machine).
    Decided,
}

/// Where a run codes, and why, for the top of the run page. Always the
/// server's own routing: decided, or as the router would decide now.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Placement {
    pub stage: PlacementStage,
    pub executor: Executor,
    pub why: WhereWhy,
    /// The assignee's name, when there is one.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub person_name: String,
    /// The machine's own name, to its person and admins only.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub machine_name: String,
    /// The machine's system (a Mac is "your Mac").
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine_os: Option<Os>,
    /// The person viewing is the assignee.
    pub mine: bool,
    /// While it waits for a machine: minutes before the cloud takes it
    /// (`None` with `waits`: up to the team's longest hold).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_minutes: Option<u32>,
    /// The run waits for a machine that isn't ready now.
    #[serde(default)]
    pub waits: bool,
    /// The Jira step is the viewer's own: they haven't linked their Jira
    /// account (`jira_not_linked`: Connect), or theirs is the unconfirmed
    /// link (`jira_link_unconfirmed`: Confirm).
    #[serde(default)]
    pub viewer_jira_unlinked: bool,
    /// The person viewing made the run page's choice (`chose_cloud`,
    /// `chose_local`).
    #[serde(default)]
    pub chosen_by_viewer: bool,
    /// "Run it on my machine instead" would take: the viewer is the
    /// assignee and the router would send it to their machine.
    pub can_local: bool,
    /// "Run it in the cloud instead" is open to the viewer.
    pub can_cloud: bool,
    /// A run in CoderHelm's cloud whose coding hasn't started: the viewer
    /// may move it to one machine they can pick ("Run on", for `kind`).
    #[serde(default)]
    pub can_move: bool,
    /// The kind of work, for the machines the viewer may pick.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<crate::team_work::WorkKind>,
    /// A move to a machine asked and on its way.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub moving: Option<Moving>,
    /// While the run reads its ticket (`stage: reading`): the machine its
    /// plan and code go to next, when the router would send them to a
    /// machine that is ready for this repo now (named by `machine_name`,
    /// `machine_os`, `person_name` and `mine`). Absent: not known yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<NextPlace>,
    /// While the run reads its ticket: its repo isn't picked yet (a Jira
    /// ticket's), so no machine can be named.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub choosing_repo: bool,
    /// The repositories the run works in when it spans several
    /// (`owner/name`, the plan's order): its plan's, else the ones its
    /// ticket names. Empty: one repository.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub repos: Vec<String>,
    /// A run across several repositories that codes in the cloud because
    /// the machine isn't ready for one of them: that repository (`why`
    /// says what it lacks).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub blocked_repo: String,
}

/// Where a run reading its ticket goes next (`Placement::next`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct NextPlace {
    /// The machine writes the plan too ("Plan on this Mac too", or the
    /// run's own choice); false: it codes after CoderHelm plans.
    pub plans: bool,
}

/// What a run does where its row says it runs (`RunPlace::step`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum PlaceStep {
    /// Its plan is written there.
    Planning,
    /// Its code is written there.
    Coding,
    /// CoderHelm checks or finishes code that was written on a machine.
    Checking,
    /// Nothing runs now: its code was written there.
    Done,
}

/// Where a run runs, for its row in a list: the place of the step it is on
/// while it works, and the place its code was written once it is over.
/// Absent while nothing is decided (it reads its ticket, its repository
/// isn't picked) and for an old run nothing is known of.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RunPlace {
    /// `local`: a person's machine; `cloud`: CoderHelm's cloud.
    pub place: Executor,
    pub step: PlaceStep,
    /// The machine this run was on is the viewer's own.
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(example = true))]
    pub mine: bool,
    /// The machine's person, when a machine had a part in it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    #[cfg_attr(feature = "openapi", schema(example = "Dana Ortiz"))]
    pub person_name: String,
    /// The machine's own name, to its person and admins only.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    #[cfg_attr(feature = "openapi", schema(example = "Dana's MacBook Pro"))]
    pub machine_name: String,
    /// The machine's system: a Mac is called a Mac.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine_os: Option<Os>,
    /// It waits for that machine, which is off or stopped answering.
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(example = false))]
    pub waits: bool,
    /// Where it was before it moved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub moved_from: Option<Executor>,
}

/// `GET /api/runs/{run_id}/local` for a run local runs never touched: not
/// local, and where it codes and why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RunNotLocal {
    pub run_id: String,
    /// Always false: there's no local side to show.
    pub local: bool,
    pub placement: Placement,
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
    /// The person took the run over in their own session
    /// (`/coderhelm:takeover`): the round ended at its next checkpoint and
    /// nothing writes for the run until they hand it back.
    TakenOver,
    /// The person interrupted it on the machine: the session there keeps
    /// its work and waits for them.
    Interrupted,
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
    /// Docker as the runner found it, when the person turned local
    /// services on here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub docker: Option<crate::services::DockerFound>,
    /// What of the person's own Claude setup the machine has, for "Use my
    /// setup" (names and descriptions only; shown to the person only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub setup: Option<crate::setup::SetupInventory>,
    /// The person's own MCP servers the machine found, each with its
    /// default (names and annotations only; shown to the person only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub own_mcp: Option<crate::own_mcp::OwnMcpInventory>,
    /// Rules the runner suggests for the picked repositories, to confirm
    /// on Your machine (shown to the person only).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub suggestions: Vec<crate::asks::Suggestion>,
    /// What the runner found of each repo's own project on this machine
    /// (clones, local file names, commands, shell, ports; shown to the
    /// person only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub projects: Option<crate::project::ProjectInventory>,
    /// What the runner noticed about this machine that can stop an
    /// unattended run (a proxy, a custom CA, MDM, a dialog macOS may show),
    /// each with what to do. Shown to the machine's person only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<MachineNote>,
    /// Where plans run on this machine, as the person reads it (`~/code`),
    /// from its last heartbeat (`poll::PollRequest::plan_folder`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub plan_folder: String,
    /// "Run team work here": the kinds of team work its owner allows on
    /// it. Empty: none, and it can't be picked in "Where work runs".
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub team_work: Vec<crate::team_work::WorkKind>,
    /// Whether the runner may read each macOS privacy folder a clone sits
    /// in, from its last heartbeat (`poll::PollRequest::folder_access`):
    /// checked on the machine, never guessed from a path.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub folder_access: Vec<crate::poll::FolderAccess>,
    /// Can it run tickets now: the one answer, in the words `coderhelm
    /// status` prints (`crate::verdict`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verdict: Option<crate::verdict::Verdict>,
}

/// One thing the runner noticed about its machine, as a kind and a short
/// detail (a host, a folder name, never a secret or a full path).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct MachineNote {
    pub kind: MachineNoteKind,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub detail: String,
    /// What it means, in one sentence (filled in by the server).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub line: String,
    /// What to do about it (filled in by the server; empty when nothing).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub fix: String,
    /// It can stop a run (otherwise it is only worth knowing).
    #[serde(default)]
    pub warn: bool,
}

/// What a [`MachineNote`] is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum MachineNoteKind {
    /// An HTTPS proxy in the environment that `coderhelm setup` wasn't
    /// given.
    ProxyNotSetUp,
    /// The proxy runs use.
    ProxySetUp,
    /// A custom certificate authority runs trust.
    CustomCa,
    /// The Mac is managed by an organization (MDM).
    Managed,
    /// The runner's login item isn't loaded (often a management profile
    /// blocking background items).
    LoginItemOff,
    /// Claude's sign-in lives in the login keychain, which macOS may ask
    /// about.
    KeychainDialog,
    /// Runs touch a folder macOS guards with a privacy dialog (Documents,
    /// Desktop, Downloads).
    PrivacyFolder,
    /// Git over SSH may ask for a key's passphrase.
    SshPassphrase,
    /// The person signs their own commits (`detail`: the signing app, such
    /// as 1Password, when git names it). Runs never use their key; the
    /// commits CoderHelm pushes are signed by GitHub.
    CommitsUnsigned,
    /// The Mac stays awake while a run goes (on power).
    KeptAwake,
    /// Local services wait for a newer runner
    /// (`crate::services::MIN_RUNNER`); the server adds it.
    ServicesNeedUpdate,
    /// A check the runner couldn't make (`crate::unchecked`): the server
    /// writes its words from the runner's `unchecked` list.
    Unchecked,
}

impl MachineNote {
    pub fn new(kind: MachineNoteKind, detail: &str) -> MachineNote {
        MachineNote {
            kind,
            detail: detail.chars().take(80).collect(),
            line: String::new(),
            fix: String::new(),
            warn: false,
        }
    }

    /// The note with its words, for the dashboard, with the policy's
    /// default stall limit.
    pub fn said(self) -> MachineNote {
        self.said_for(15)
    }

    /// The note with its words, for the dashboard: `stall_minutes` is how
    /// long a run that hears nothing waits before it stops (the team's
    /// `stall_minutes`).
    pub fn said_for(mut self, stall_minutes: u32) -> MachineNote {
        use MachineNoteKind as K;
        let d = self.detail.clone();
        let keychain_fix = format!(
            "If it asks, choose Always Allow. A run waits for that answer; after {} without one it stops and CoderHelm's cloud carries on.",
            minutes(stall_minutes)
        );
        let signing_fix = format!(
            "Runs never use your own signing key, so {} never holds one up.",
            match d.as_str() {
                "" => "your signing app",
                "1Password" => "1Password or Touch ID",
                app => app,
            }
        );
        let (line, fix, warn): (String, &str, bool) = match self.kind {
            K::ProxyNotSetUp => (
                format!("Your shell uses an HTTPS proxy{} that CoderHelm wasn't given.", at(&d)),
                "Runs pass it on to Claude. To make it the runner's own too, run: coderhelm setup --proxy <url>",
                true,
            ),
            K::ProxySetUp => (
                format!("Runs go through your HTTPS proxy{}.", at(&d)),
                "",
                false,
            ),
            K::CustomCa => (
                "Runs trust your organization's own certificate authority.".into(),
                "If a run can't reach a registry, check the CA file still exists: coderhelm setup --ca <file>",
                false,
            ),
            K::Managed => (
                "This Mac is managed by your organization.".into(),
                "If CoderHelm stops after a restart, ask IT to allow its background item (com.coderhelm.runner).",
                false,
            ),
            K::LoginItemOff => (
                "CoderHelm's background item isn't running, so it won't start after a restart.".into(),
                "Turn it on in System Settings, General, Login Items, or run: coderhelm setup",
                true,
            ),
            K::KeychainDialog => (
                "macOS may ask whether claude can use your login keychain, where Claude's sign-in for runs is kept.".into(),
                &keychain_fix,
                true,
            ),
            K::PrivacyFolder => (
                format!("Runs read files from your {} folder, which macOS guards.", if d.is_empty() { "Documents" } else { d.as_str() }),
                "If macOS asks whether coderhelm may open it, choose Allow, or keep the repository outside Documents, Desktop and Downloads.",
                true,
            ),
            K::SshPassphrase => (
                "Your SSH keys need a passphrase and none is loaded in the agent.".into(),
                "Runs clone over HTTPS, so they aren't affected. If your setup pulls over SSH, add the key once: ssh-add --apple-use-keychain",
                false,
            ),
            K::CommitsUnsigned => (
                "Commits CoderHelm pushes are signed and show Verified on GitHub.".into(),
                &signing_fix,
                false,
            ),
            K::KeptAwake => (
                "This Mac stays awake while a run goes, when it's plugged in.".into(),
                "A closed lid still sleeps most Macs; the run picks up when it wakes.",
                false,
            ),
            K::ServicesNeedUpdate => (
                "Update coderhelm to use services.".into(),
                "Until then, runs here go on without your repositories' services. Run: coderhelm update",
                true,
            ),
            K::Unchecked => (
                format!("CoderHelm couldn't check {}.", if d.is_empty() { "something on this machine" } else { d.as_str() }),
                "CoderHelm checks again within 10 minutes.",
                true,
            ),
        };
        self.line = line;
        self.fix = fix.into();
        self.warn = warn;
        self
    }
}

/// "10 minutes", "1 minute".
fn minutes(n: u32) -> String {
    if n == 1 {
        "1 minute".into()
    } else {
        format!("{n} minutes")
    }
}

fn at(detail: &str) -> String {
    if detail.is_empty() {
        String::new()
    } else {
        format!(" ({detail})")
    }
}

/// A run named by its ticket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RunRef {
    pub run_id: String,
    pub ticket_key: String,
    /// Team work an admin routed here: "Team work: Security fix for ...,
    /// routed by ...". Empty for the person's own tickets.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub team: String,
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

/// A machine not heard from in this many days is treated as gone for
/// routing: work never waits for it, and the run page says so.
pub const MACHINE_GONE_DAYS: i64 = 7;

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
    /// Network hosts the person lets runs reach on each machine (device id
    /// to hosts), per repository, beyond the package registries every run
    /// reaches. Off unless set; "Always" on an ask adds one.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub allowed_domains: BTreeMap<String, Vec<crate::asks::AllowedDomain>>,
    /// Which machine gets new tickets.
    #[serde(default)]
    pub preferred_machine: PreferredMachine,
    /// "Docker and local services" on each machine (device id to one
    /// choice per repository), clamped to the team's bounds. A repository
    /// with no choice is on (`RepoServices::unset`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub services: BTreeMap<String, Vec<crate::services::RepoServices>>,
    /// "My own dev database" on each machine (device id to on), within
    /// what the team allows. On unless the person turned it off.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub my_dev_database: BTreeMap<String, bool>,
    /// "Follow-ups on my runs".
    #[serde(default)]
    pub follow_ups: FollowUps,
    /// "Review my change before it uploads": the local self-review. On
    /// unless the person turned it off (and the team allows it).
    #[serde(default = "yes")]
    pub local_review: bool,
    /// "Use my setup": per machine (device id), per repository
    /// (`owner/name`), what of the person's own setup runs may use. A
    /// repository not here uses the person's own skills, helper agents and
    /// CLAUDE.md, but what [`Self::setup_off`] keeps out.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub setup: BTreeMap<String, BTreeMap<String, crate::setup::RepoSetup>>,
    /// Per machine (device id), what of the person's own setup no run
    /// uses, whatever the repository.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub setup_off: BTreeMap<String, crate::setup::SetupOff>,
    /// "Use my MCP servers": per machine (device id), the person's on or
    /// off for each of their own MCP servers. A server with no choice
    /// follows its default.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub mcp: BTreeMap<String, Vec<crate::own_mcp::McpChoice>>,
    /// Per machine (device id), the servers that were on before the
    /// defaults changed and take their default since: one that is off now
    /// is named with why. A new choice takes it out.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub mcp_were_on: BTreeMap<String, Vec<String>>,
    /// MCP tools the person said "Always" to (device id to tools), per
    /// repository.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub allowed_tools: BTreeMap<String, Vec<crate::own_mcp::AllowedTool>>,
    /// "How this repo runs on your machine": per machine (device id), per
    /// repository, the person's clone, the local files brought along, the
    /// setup command, the shell, the working folder and the port variable.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub projects: BTreeMap<String, BTreeMap<String, crate::project::RepoProject>>,
    /// "Keep this Mac awake while a run is going" (plugged in only).
    #[serde(default = "yes")]
    pub keep_awake: bool,
    /// "Open Claude on this Mac from a run's page": "Work on it in
    /// Claude Code" on the run page opens a terminal window with Claude.
    /// Off: a notification instead.
    #[serde(default = "yes")]
    pub open_window: bool,
    /// "Run Claude at lower priority": runs start a little behind the
    /// person's own apps. Off unless they turn it on: runs go at normal
    /// priority.
    #[serde(default)]
    pub low_priority: bool,
    /// "Accept voyage items others give me": a standing yes to items a
    /// teammate assigns them, so they don't answer each one. Their machine
    /// settings still decide where and when. On unless they turn it off.
    #[serde(default = "yes")]
    pub accept_voyage_items: bool,
    /// "Plan on this Mac too": a run that comes to this person's machine
    /// is planned there as well (`crate::plan_here`). On unless they turn
    /// it off.
    #[serde(default = "yes")]
    pub plan_here: bool,
    /// Each machine's plan folder (device id to path); absent: picked
    /// (`crate::plan_here::pick_folder`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub plan_folder: BTreeMap<String, String>,
    /// The model a plan on this person's machine runs on; empty or `team`:
    /// the team's planning model.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub plan_model: String,
    /// The model coding on this person's machine runs on; empty or `team`:
    /// the team's coding model.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub code_model: String,
    /// "Run team work here": per machine (device id), the kinds of team
    /// work an admin may route to it (`crate::team_work`). It runs on the
    /// person's own Claude plan, so a machine with nothing saved takes
    /// none; setup offers every kind, and the person can save fewer or none.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub team_work: crate::team_work::Consent,
    /// The defaults the settings were saved under: 0 before capabilities
    /// were on by default, [`crate::policy::DEFAULTS`] since. Set by the
    /// server on every save.
    #[serde(default)]
    pub defaults: u32,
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
        serde_json::from_str::<PersonSettings>("{}")
            .expect("every field has a default")
            .upgraded()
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
    /// The team's planning model, what "Team default" plans on here.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub plan_model: String,
    /// The team's coding model, what "Team default" codes on here.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub code_model: String,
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
    /// Who turned "Team data sources in local runs" off, and when; absent
    /// while it is on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team_sources_off: Option<crate::policy::TurnedOff>,
    /// Who turned "People's own dev databases" off, and when.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub own_databases_off: Option<crate::policy::TurnedOff>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_hosts: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub never_hosts: Vec<String>,
}

impl DataSide {
    pub fn of(policy: &crate::policy::LocalRunsPolicy) -> Self {
        use crate::policy::Capability;
        let p = &policy.data;
        DataSide {
            team_sources: p.team_sources,
            own_databases: p.own_databases,
            team_sources_off: policy.turned_off_by(Capability::TeamSources).cloned(),
            own_databases_off: policy.turned_off_by(Capability::OwnDatabases).cloned(),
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
    /// The person's own dev database is on for this machine: on unless
    /// they turned it off (within what the team allows).
    pub fn my_db_on(&self, device: &str) -> bool {
        self.my_dev_database.get(device).copied().unwrap_or(true)
    }

    /// Stored settings read under today's defaults. Saved before
    /// [`crate::policy::DEFAULTS`] 2, `accept_voyage_items: false` was the
    /// old default, never a choice: it reads on. Saved before 3, a
    /// repository's own-setup picks said what to add to nothing: they get
    /// the new defaults too, and an entry with nothing on stays off. An MCP
    /// server turned on then takes its default; one turned off stays off.
    /// Idempotent.
    pub fn upgraded(mut self) -> Self {
        if self.defaults < 2 {
            self.accept_voyage_items = true;
        }
        if self.defaults < 3 {
            for p in self.setup.values_mut().flat_map(|m| m.values_mut()) {
                p.adds = !p.is_empty();
            }
            for (device, m) in &mut self.mcp {
                let on: Vec<String> = m
                    .iter()
                    .filter(|c| c.on)
                    .map(|c| c.server.clone())
                    .collect();
                if !on.is_empty() {
                    self.mcp_were_on.insert(device.clone(), on);
                }
                m.retain(|c| !c.on);
            }
            self.mcp.retain(|_, m| !m.is_empty());
        }
        self.defaults = crate::policy::DEFAULTS;
        self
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
    /// The person's answer to "can my machine run tickets": their readiest
    /// machine's verdict; none without a machine.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verdict: Option<crate::verdict::Verdict>,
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
    /// Runs parked on a question for the person ("Waiting on you").
    #[serde(default)]
    pub waiting: Vec<LocalForYouRun>,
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
    /// It waits to be started again, and only the cloud can go on from the
    /// work its machine sent before: a start on the machine is refused with
    /// why, unless it says `begin_again`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub work_sent: bool,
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
    /// One machine of the team, named by `machine` (an admin, or the
    /// machine's owner where it allows that kind of work): a run in
    /// CoderHelm's cloud moves there before its coding starts.
    Machine,
}

/// Body of `POST /api/runs/{run_id}/local/where`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct WhereRequest {
    #[serde(rename = "where")]
    pub to: Where,
    /// With `machine`: the machine's id (its name works too when it is the
    /// only one of that name the person may pick).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine: Option<String>,
}

/// A move to a machine asked for a run in CoderHelm's cloud, on its way
/// (the run page's line until the machine has it or the cloud goes on).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Moving {
    /// The place in words: "your machine", "Priya's Mac Studio".
    pub label: String,
    /// Who asked.
    pub by_name: String,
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
    /// It only checks what the round before it wrote.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub checks: bool,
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
    /// It waits to be started again, and only the cloud can go on from the
    /// work its machine sent before: a start on the machine is refused with
    /// why, unless it says `begin_again`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub work_sent: bool,
    /// Why it waits for its person instead of moving to the cloud, when the
    /// machine couldn't go on from the work it sent before.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub stays_because: String,
    /// When the cloud can take it again, where a token limit is why.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub stays_until: String,
    /// When the person's Claude plan resets, while on a limit.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub resets_at: String,
    /// How the last round ended on the machine: the runner's stable code
    /// (`R-CLAUDE-SIGNED-OUT`, `R-PRODUCTION-ENV`, `R-SECRET-IN-CHANGE`,
    /// `R-CLAUDE-CHANGED`...), empty while a round runs or when it ended
    /// without one.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub end_code: String,
    /// The current round's progress, oldest first.
    #[serde(default)]
    pub progress: Vec<Event>,
    /// What the upload gate said (refusals, held files, flags).
    #[serde(default)]
    pub gate: Vec<GateNote>,
    /// `verified_on_coderhelm`, `checked_on_machine_only`, or empty before the
    /// check.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub trust: String,
    /// The same, exactly: also `checked_in_fresh_copy` (the machine ran the
    /// checks again in a fresh copy, and the repository's CI decides) and
    /// `not_checked_together` (merged with somebody's commits, and the checks
    /// couldn't run on the two together).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub trust_detail: String,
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
    /// Who gave the work to CoderHelm for the assignee, when that was
    /// someone else (`route_reason` `assigned_by_other`): "Assigned by Alex".
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub assigned_by: String,
    /// Where this run's follow-ups go, and the one waiting now.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub follow: Option<FollowView>,
    /// Where the run codes and why, for the top of the run page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement: Option<Placement>,
    /// The run's tokens on the person's Claude plan and in the cloud, apart.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<crate::usage::RunUsage>,
    /// Team work an admin routed ("Where work runs"): its kind, and the
    /// line "Team work: Security fix for ..., routed by Alex Kim".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team: Option<TeamRun>,
    /// "Work on it in Claude Code", for the run's own person only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claude: Option<crate::open_here::ClaudeHere>,
}

/// A run that is team work, as its run page says it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct TeamRun {
    pub kind: crate::team_work::WorkKind,
    pub line: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub routed_by: String,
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

#[cfg(test)]
mod defaults_tests {
    use super::*;

    #[test]
    fn a_person_who_never_chose_reads_on_and_an_explicit_off_is_kept() {
        // Never saved, and saved before the defaults changed with the old
        // default written out: both read on.
        for json in ["{}", r#"{"accept_voyage_items":false,"version":4}"#] {
            let set = serde_json::from_str::<PersonSettings>(json)
                .unwrap()
                .upgraded();
            assert!(set.accept_voyage_items, "{json}");
            assert!(set.my_db_on("dev_mac"), "{json}");
        }
        assert!(PersonSettings::default().accept_voyage_items);
        // Own-setup picks from before the defaults join them; an entry with
        // nothing on stays off.
        let was: PersonSettings = serde_json::from_value(serde_json::json!({
            "defaults": 2,
            "setup": {"dev_mac": {"fernway/shop": {"skills": ["user:a"]}, "fernway/mail": {}}},
            "mcp": {"dev_mac": [{"server": "gmail", "on": true}, {"server": "orders-db", "on": false}]},
        }))
        .unwrap();
        let now = was.upgraded();
        assert!(now.setup["dev_mac"]["fernway/shop"].adds);
        assert!(!now.setup["dev_mac"]["fernway/mail"].adds);
        let mcp = &now.mcp["dev_mac"];
        assert!(mcp.len() == 1 && mcp[0].server == "orders-db" && !mcp[0].on);
        assert_eq!(now.mcp_were_on["dev_mac"], ["gmail"]);
        assert_eq!(now.clone().upgraded(), now);
        // Turned on again: their own choice.
        let mut again = now.clone();
        let patch: crate::choices::ChoicesPatch =
            serde_json::from_value(serde_json::json!({"mcp": [{"server": "gmail", "on": true}]}))
                .unwrap();
        patch.apply_on(&mut again, "dev_mac");
        assert!(again.mcp["dev_mac"][1].on);
        assert!(again.mcp_were_on.is_empty());
        assert_eq!(again.clone().upgraded(), again);
        // Saved since (the server writes `defaults` on every save): the
        // person's off is kept, for both.
        let mut mine = PersonSettings {
            accept_voyage_items: false,
            ..Default::default()
        };
        mine.my_dev_database.insert("dev_mac".into(), false);
        let json = serde_json::to_string(&mine).unwrap();
        let back = serde_json::from_str::<PersonSettings>(&json)
            .unwrap()
            .upgraded();
        assert!(!back.accept_voyage_items);
        assert!(!back.my_db_on("dev_mac"));
        assert!(back.my_db_on("dev_other"));
    }
}

#[cfg(test)]
mod machine_note_words {
    use super::*;

    #[test]
    fn signing_says_pushed_commits_are_verified_and_names_the_app() {
        let n = MachineNote::new(MachineNoteKind::CommitsUnsigned, "1Password").said();
        assert_eq!(
            n.line,
            "Commits CoderHelm pushes are signed and show Verified on GitHub."
        );
        assert_eq!(
            n.fix,
            "Runs never use your own signing key, so 1Password or Touch ID never holds one up."
        );
        assert!(!n.warn);
        let n = MachineNote::new(MachineNoteKind::CommitsUnsigned, "").said();
        assert_eq!(
            n.fix,
            "Runs never use your own signing key, so your signing app never holds one up."
        );
    }

    #[test]
    fn the_keychain_dialog_says_the_real_wait_and_can_stop_a_run() {
        let n = MachineNote::new(MachineNoteKind::KeychainDialog, "").said_for(10);
        assert!(n.warn);
        assert!(
            n.fix.contains("after 10 minutes without one it stops"),
            "{}",
            n.fix
        );
        assert!(!n.fix.contains("stall limit"));
        // Staying awake never stops a run.
        assert!(!MachineNote::new(MachineNoteKind::KeptAwake, "").said().warn);
    }
}
