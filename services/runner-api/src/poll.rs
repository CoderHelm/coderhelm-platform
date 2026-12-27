//! The long poll, `POST /api/runner/poll`, which is also the heartbeat.
//!
//! The runner posts its state; the server renews the leases of the runs it
//! names (each renewal answers a fresh run token), says what changed for
//! each, and offers new work. With nothing to say the server holds the
//! request up to [`crate::LONG_POLL_SECS`] (or `wait_secs`, if smaller) and
//! answers empty. While a run is in flight the runner polls with
//! `wait_secs: 0` every [`crate::HEARTBEAT_SECS`] so its leases renew.

use serde::{Deserialize, Serialize};

use crate::run::RoundKind;
use crate::{AuthKind, Os, Readiness};

/// What `claude` the runner found.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ClaudeInfo {
    /// `claude --version`, or empty when missing.
    #[serde(default)]
    pub version: String,
    /// How the CoderHelm config folder is signed in.
    #[serde(default)]
    pub auth: AuthKind,
}

/// One repository the person picked for this machine, and whether it can
/// take a run here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RepoReadiness {
    /// `owner/name`.
    pub repo: String,
    pub ready: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<Readiness>,
    /// For `toolchain_missing`: the tool, as `node 20`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub tool: String,
}

/// A run the runner holds (or thinks it holds), named so its lease renews.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct HeldRun {
    pub run_id: String,
    pub round: u32,
    pub epoch: u64,
    /// The last progress `seq` the server acknowledged.
    #[serde(default)]
    pub acked_seq: u64,
    /// Claude is still running for it.
    #[serde(default)]
    pub alive: bool,
    /// The person interrupted it at the machine: it waits for them.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub interrupted: bool,
}

/// `POST /api/runner/poll`.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct PollRequest {
    pub protocol: u32,
    pub runner_version: String,
    #[serde(default)]
    pub os: Os,
    #[serde(default)]
    pub claude: ClaudeInfo,
    /// Machine-wide problems; empty when ready.
    #[serde(default)]
    pub readiness: Vec<Readiness>,
    /// The repositories picked for this machine.
    #[serde(default)]
    pub repos: Vec<RepoReadiness>,
    /// Runs it can take now (0 while busy or paused).
    #[serde(default)]
    pub free_slots: u32,
    /// Paused by the person on this machine (`coderhelm pause`).
    #[serde(default)]
    pub paused: bool,
    #[serde(default)]
    pub on_battery: bool,
    /// Sent only when the person turned on "Only while I'm active": they
    /// used this computer in the last 15 minutes. Nothing else about use
    /// is sent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_active: Option<bool>,
    #[serde(default)]
    pub disk_free_mb: u64,
    /// Toolchain versions (`node`, `python3`, `go`, `cargo`), to show next
    /// to the server's when a check passes here and fails there.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub toolchain: Vec<(String, String)>,
    #[serde(default)]
    pub held: Vec<HeldRun>,
    /// Where plans run on this machine, as the person reads it (`~/code`):
    /// the folder they chose, or the one picked for their repositories
    /// (`crate::plan_here`). Empty when none can be picked yet.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub plan_folder: String,
    /// Docker on this machine, when the person turned local services on
    /// for a repository here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub docker: Option<crate::services::DockerFound>,
    /// How long the server may hold the poll (at most
    /// [`crate::LONG_POLL_SECS`]); 0 answers at once.
    #[serde(default)]
    pub wait_secs: u64,
    /// The notices it showed (or failed to) since the last poll.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub acks: Vec<crate::notify::NoticeAck>,
    /// Whether this machine can show notifications.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub desktop: Option<crate::notify::DesktopHealth>,
    /// What of the person's own Claude setup this machine has, for "Use my
    /// setup": names and descriptions only. Sent when it changed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub setup: Option<crate::setup::SetupInventory>,
    /// The person's own MCP servers, for "Use my MCP servers": names,
    /// scopes, transports and tool annotations, never a value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub own_mcp: Option<crate::own_mcp::OwnMcpInventory>,
    /// Rules the runner suggests for the picked repositories, from their own
    /// scripts and the person's own Claude allow rules, filtered through the
    /// hard denials. Shown on Your machine; nothing is used until the person
    /// confirms. Sent when it changed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub suggestions: Vec<crate::asks::Suggestion>,
    /// What this runner can do beyond the protocol's base
    /// ([`crate::handed::CAN_HAND_OVER`]). The server sends a verdict or
    /// field only to a runner that named it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub can: Vec<String>,
    /// Runs whose copy this machine keeps for the person after a takeover
    /// (`crate::handed`), so the server can say which were given back.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub handed: Vec<String>,
    /// How each of those copies is doing here, for the run page
    /// (`crate::open_here`). At most ten.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub copies: Vec<crate::open_here::CopyHere>,
    /// What the runner found of each repo's own project here (names only:
    /// no file contents, no variable values). Sent when it changed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub projects: Option<crate::project::ProjectInventory>,
    /// What the runner noticed about the machine (proxy, CA, MDM, dialogs
    /// macOS may show), kinds and short details only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<crate::machines::MachineNote>,
    /// Whether the runner may read each macOS privacy folder (Documents,
    /// Desktop, Downloads) a picked repository's clone sits in, as it
    /// last read one there. Only folders that hold a clone; empty off
    /// macOS.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub folder_access: Vec<FolderAccess>,
    /// Checks the runner couldn't make (a probe that didn't start, hung or
    /// answered nothing readable), each with why. Never a readiness code:
    /// shown on Your machine as "couldn't check".
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unchecked: Vec<crate::unchecked::Unchecked>,
}

/// One macOS privacy folder a clone sits in, and whether the runner may
/// read it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct FolderAccess {
    /// `Documents`, `Desktop` or `Downloads`.
    pub folder: String,
    /// `Some(true)`: a read there worked. `Some(false)`: macOS refused it
    /// (the person said no, or never answered). `None`: not checked yet;
    /// the runner reads it only after `coderhelm setup` or `coderhelm fix`
    /// asked, so macOS never asks while nobody is looking.
    #[serde(default)]
    pub granted: Option<bool>,
}

/// Work offered to this machine. Claim it within `expires_at`
/// (`POST /api/runner/runs/{run_id}/claim`) or it goes elsewhere.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Offer {
    pub offer_id: String,
    pub run_id: String,
    pub round: u32,
    pub round_kind: RoundKind,
    /// The ticket's key only (notifications show nothing else).
    pub ticket_key: String,
    /// `owner/name`.
    pub repo: String,
    pub expires_at: String,
    /// The person pressed Start on the dashboard: claim without asking.
    #[serde(default)]
    pub approved: bool,
    /// The person interrupted this round: it waits for their yes whatever
    /// they chose about asking.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub ask: bool,
    /// The run's signed-in page (an "ask before starting" notification
    /// opens it).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub link: String,
    /// Team work an admin routed to this machine ("Where work runs"): its
    /// kind. Claimed only while the person allows that kind here
    /// ([`PersonState::team_work`]), even with their own tickets off.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team_kind: Option<crate::team_work::WorkKind>,
    /// CoderHelm has work that a machine sent of it before, and the round
    /// goes on from that ([`crate::goes_on`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sent: Option<crate::goes_on::SentBefore>,
}

impl Offer {
    /// The machine may claim it under the person's choices: their own
    /// tickets with "Run my tickets" on, team work with its kind allowed.
    pub fn allowed_by(&self, person: &PersonState) -> bool {
        match self.team_kind {
            Some(k) => person.team_work.contains(&k),
            None => person.on,
        }
    }
}

/// What the server says about one held run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum LeaseVerdict {
    /// Still this machine's: renewed.
    Held,
    /// Moved on (the cloud took it, or a newer round): stop Claude, delete
    /// the worktree, send nothing more.
    EpochMoved,
    /// The team or the person stopped it: stop Claude, upload a checkpoint
    /// if the lease still allows, then finish as `stopped`.
    Stop,
    /// The person took the run over (`crate::handed`): stop Claude, commit
    /// the work so far in the run's copy, keep the copy and Claude's
    /// session for them, send the copy, and finish nothing (the round
    /// already ended). Sent only to a runner whose poll named
    /// [`crate::handed::CAN_HAND_OVER`].
    HandedOver,
}

/// One held run's answer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct LeaseAnswer {
    pub run_id: String,
    pub verdict: LeaseVerdict,
    pub epoch: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub lease_until: String,
    /// A fresh run token when renewed (the old one dies with the old
    /// lease).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub run_token: String,
    /// Why, for `epoch_moved` and `stop`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub reason: String,
    /// With `epoch_moved`: a person cancelled the run, so nothing goes on
    /// with it anywhere.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cancelled: bool,
    /// Messages people sent the run that its session hasn't taken yet, for
    /// a held round of a runner that named [`crate::steer::CAN_STEER`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub steer: Vec<crate::steer::Steer>,
}

/// What the machine must do, beyond its runs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "do", rename_all = "snake_case")]
pub enum Command {
    /// Delete every clone, worktree, buffer and the CoderHelm Claude
    /// folder, forget the tokens, and stop. Sent when the machine was
    /// removed, the person left the team, or local runs were turned off.
    Wipe { reason: WipeReason },
    /// Stop every Claude process within 30 seconds (the team's kill
    /// switch); take no new work until it lifts.
    StopAll,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum WipeReason {
    DeviceRevoked,
    MemberRemoved,
    LocalRunsOff,
    /// The server ended the machine's sign-in because an old copy of it was
    /// used again. Only the runner's own reading of a refusal
    /// (`REFRESH_REUSED`), never sent as a command: older runners don't
    /// know it.
    SignInReused,
}

/// The team's switches, as this machine must follow them.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct TeamState {
    /// The feature flag and the policy both allow local runs.
    pub local_runs_on: bool,
    /// The kill switch.
    pub paused: bool,
    /// Keep Claude sessions on disk (off: `--no-session-persistence`).
    pub keep_sessions: bool,
    /// Keep clones between runs.
    pub keep_clones: bool,
    pub require_disk_encryption: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub min_claude_version: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub min_runner_version: String,
    /// Credential kinds the team allows (empty: any).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_auth: Vec<AuthKind>,
    /// "People's own setup": what people may let runs use. The runner
    /// applies it again to every pick.
    #[serde(default)]
    pub own_setup: crate::setup::SetupPolicy,
    /// "People's own MCP servers": on unless an admin turned it off; the
    /// runner applies it again at every run.
    #[serde(default)]
    pub own_mcp: crate::own_mcp::OwnMcpPolicy,
}

/// The answer to [`PollRequest`].
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct PollResponse {
    #[serde(default)]
    pub offers: Vec<Offer>,
    #[serde(default)]
    pub leases: Vec<LeaseAnswer>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<Command>,
    pub team: TeamState,
    /// The person's own switches, set on the dashboard.
    pub person: PersonState,
    /// Desktop notifications to show once each (deduplicated by `id`), then
    /// acknowledge in the next poll's `acks`. Offered again until then, for
    /// [`crate::notify::OFFER_AGAIN_SECS`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notices: Vec<crate::machines::Notice>,
    /// When to poll again at the latest, in milliseconds.
    pub next_poll_ms: u64,
    /// Runs the person gave back on the dashboard whose copy this machine
    /// keeps (`crate::handed`): send each copy as a give-back.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub give_back: Vec<String>,
    /// Runs the person pressed "Work on it in Claude Code" or "Open Claude"
    /// for, whose copy this machine keeps. Sent only to a runner that named
    /// [`crate::open_here::CAN_OPEN_CLAUDE`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub open: Vec<crate::open_here::OpenAsk>,
    /// Can this machine run tickets now, as the dashboard says it
    /// (`crate::verdict`): `coderhelm status` prints these words.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verdict: Option<crate::verdict::Verdict>,
}

/// The person's settings this machine follows.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct PersonState {
    /// "Run my tickets on my machine".
    pub on: bool,
    /// Paused from the dashboard (the same as `coderhelm pause`).
    pub paused: bool,
    /// Repositories picked for this machine (`owner/name`).
    #[serde(default)]
    pub repos: Vec<String>,
    /// Runs at once (1 to 3).
    pub slots: u32,
    /// Pause on battery below 20%.
    pub pause_on_low_battery: bool,
    /// Ask the person (a notification) before claiming each offer; no
    /// answer before the offer expires leaves it to the fallback.
    #[serde(default)]
    pub ask_before_start: bool,
    /// Commands the person allowed on this machine that the team permits
    /// (the runner still drops anything on its hard-deny list).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_commands: Vec<crate::machines::AllowedCommand>,
    /// Hosts the person lets runs reach on this machine, per repository
    /// (the runner still drops any [`crate::asks::domain_refusal`] names).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_domains: Vec<crate::asks::AllowedDomain>,
    /// Commands the person turned off on this machine, per repository:
    /// denied in runs even when a default allows them (a repository
    /// script they removed on Your machine).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed_commands: Vec<crate::machines::AllowedCommand>,
    /// The person's notification choices this machine's own notifications
    /// follow (the grid's desktop column, quiet hours).
    #[serde(default)]
    pub notify: crate::notify::RunnerNotify,
    /// Local services this machine may start, per repository: the team's
    /// block and the person's choice, clamped. Empty: none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub services: Vec<crate::services::Grant>,
    /// The local self-review before upload: the person's switch and the
    /// team's, both on.
    #[serde(default)]
    pub local_review: bool,
    /// This machine's "Use my setup" picks, per repository, within the
    /// team's bounds.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub setup: std::collections::BTreeMap<String, crate::setup::RepoSetup>,
    /// What a repository not in `setup` uses: the person's own skills,
    /// helper agents and CLAUDE.md, but what is off here. Absent: nothing
    /// (an older server, or a team that turned people's own setup off).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub setup_off: Option<crate::setup::SetupOff>,
    /// Epoch seconds the person last opened this machine's page: a later
    /// one than the runner knows has it list the person's connectors,
    /// servers and own setup again. 0: never, or an older server.
    #[serde(default)]
    pub list_again: i64,
    /// Only the machine's owner answers what a run asks. Absent (an older
    /// server): not promised, and live systems stay off by default
    /// ([`crate::own_mcp::with_older_server`]).
    #[serde(default)]
    pub owner_answers: bool,
    /// The page shows what a repository's server would start before the
    /// person says yes. Absent (an older server): the runner lists one as
    /// before ([`crate::own_mcp::OwnServer::look`]).
    #[serde(default)]
    pub shows_mcp: bool,
    /// Servers on before the defaults changed
    /// ([`crate::machines::PersonSettings::mcp_were_on`]).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mcp_were_on: Vec<String>,
    /// "Use my MCP servers": the person's on and off for this machine's
    /// servers (none: each server's default).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mcp: Vec<crate::own_mcp::McpChoice>,
    /// MCP tools the person said Always to, per repository, on this
    /// machine.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_tools: Vec<crate::own_mcp::AllowedTool>,
    /// "How this repo runs on your machine", per repository, as the person
    /// confirmed it.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub projects: std::collections::BTreeMap<String, crate::project::RepoProject>,
    /// Keep the machine awake while a run goes (on power).
    #[serde(default)]
    pub keep_awake: bool,
    /// "Open Claude on this Mac from a run's page". Absent (an
    /// older server): off, and such a server never asks for one.
    #[serde(default)]
    pub open_window: bool,
    /// Claude runs at a lower CPU priority.
    #[serde(default)]
    pub low_priority: bool,
    /// The team's repositories the person may run on a machine
    /// (`owner/name`): the runner looks for the person's clones of these,
    /// picked or not, so the picker can start from what is on the machine.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub team_repos: Vec<String>,
    /// This machine's plan folder as the person chose it (`~/code`);
    /// empty: the runner picks it (`crate::plan_here::pick_folder`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub plan_folder: String,
    /// "Run team work here": the kinds of team work the person allows on
    /// this machine (`crate::team_work`). Empty: none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub team_work: Vec<crate::team_work::WorkKind>,
}
