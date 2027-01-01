//! Local runs: what the CoderHelm server and the CoderHelm runner say to
//! each other, and the rules both sides apply to it.
//!
//! A team member installs the runner on their laptop. When a ticket is
//! started (the CoderHelm label, or Give to CoderHelm) and its assignee's
//! machine is ready, CoderHelm plans it on the server and offers it to that
//! machine. The runner claims it, works it with the person's own `claude`
//! in a CoderHelm-managed clone under a locked profile, posts progress
//! summaries (never the transcript) and uploads its commits. It never
//! pushes: CoderHelm rebuilds the commits, checks them again and pushes as
//! its bot.
//!
//! The crate is small on purpose: the runner builds it for laptops, so it
//! has no AWS, HTTP or async dependencies. The gateway builds it with the
//! `openapi` feature to document the routes.
//!
//! - [`enrol`]: connecting a machine (OAuth device consent, scope
//!   [`SCOPE`]), and refreshing its tokens.
//! - [`poll`]: the long poll, which is also the heartbeat.
//! - [`run`]: claiming an offer, the run's brief, finishing.
//! - [`run_now`]: what a run does now, for programs that follow runs.
//! - [`progress`]: progress summaries, their schema and redaction rules.
//! - [`upload`]: the commits a run uploads, and the diff hash that binds
//!   them to its progress posts.
//! - [`policy`]: the team's `local_runs` policy block.
//! - [`machines`]: the dashboard's views of machines and local runs.
//! - [`notify`]: notifications: moments, channels, notices and their words.
//! - [`scan`]: the secret scan both sides run.
//! - [`paths`]: which paths may be named or written.
//! - [`data`]: team data sources, infra and team connections from local
//!   runs, and people's own dev databases.
//! - [`review`]: the local self-review before upload (advisory).
//! - [`setup`]: "Use my setup", the parts of a person's own Claude setup
//!   a run may use.
//! - [`own_mcp`]: "Use my MCP servers", the person's own MCP servers in
//!   runs on their machine.
//! - [`evidence`]: typed evidence a machine sends back, never a pass.
//! - [`repro`]: the brief a CI fix round reproduces the failing check from.
//! - [`choices`]: the choices `coderhelm setup` asks and Your machine
//!   shows, one record on the server.
//! - [`commands`]: the first words no allowed command may start with.
//! - [`summary`]: the words a fix round's tasks may carry.
//! - [`asks`]: permission asks: what a run may do that its rules don't
//!   already allow, put to the person.
//! - [`handed`]: taking a run over on the person's machine, and giving it
//!   back.
//! - [`open_here`]: "Work on it in Claude Code" on the run page, and the
//!   window it opens on the person's machine.
//! - [`steer`]: talking to a run from the terminal, and a run on this
//!   machine hearing what people tell it.
//! - [`plan_here`]: planning on the person's machine, its folder, and the
//!   models a local round runs on.

pub mod asks;
pub mod brain;
pub mod choices;
pub mod commands;
pub mod data;
pub mod enrol;
pub mod evidence;
pub mod goes_on;
pub mod handed;
pub mod machines;
pub mod mcp_shown;
pub mod notify;
pub mod open_here;
pub mod own_mcp;
pub mod paths;
pub mod plan_here;
pub mod policy;
pub mod poll;
pub mod progress;
pub mod project;
pub mod recheck;
pub mod repro;
pub mod review;
pub mod run;
pub mod run_now;
pub mod scan;
pub mod services;
pub mod setup;
pub mod steer;
pub mod summary;
pub mod team_work;
pub mod tickets;
pub mod unchecked;
pub mod upload;
pub mod usage;
pub mod verdict;

use serde::{Deserialize, Serialize};

/// The OAuth scope a runner's grant carries: run tickets on this machine.
pub const SCOPE: &str = "runs:local";

/// The protocol version this crate speaks. The server refuses a runner on
/// a protocol it no longer serves with [`ErrorCode::RunnerTooOld`].
pub const PROTOCOL: u32 = 1;

/// The header a runner sends its version in.
pub const VERSION_HEADER: &str = "x-coderhelm-runner";

/// How often a runner heartbeats while a run is in flight, in seconds.
pub const HEARTBEAT_SECS: u64 = 30;

/// A lease lasts this long past its last renewal: three missed heartbeats
/// and it lapses.
pub const LEASE_SECS: i64 = 180;

/// How long an offer waits for its claim.
pub const OFFER_SECS: i64 = 120;

/// The longest a poll is held open when there is nothing to say.
pub const LONG_POLL_SECS: u64 = 25;

/// Every refusal the runner API answers, as `{code, message}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ErrorBody {
    pub code: ErrorCode,
    /// One plain sentence for a person.
    pub message: String,
    /// Why, where the code alone doesn't say ([`REFRESH_REUSED`]).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub reason: String,
}

/// The reason of a `device_revoked` nobody asked for: a sign-in of the
/// machine that was replaced long before was used again.
pub const REFRESH_REUSED: &str = "refresh_reused";

/// Why the server refused a runner call. The runner acts on the code, never
/// on the message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    /// The request was malformed or broke the schema.
    Invalid,
    /// No token, or one that is expired or not for this route.
    Unauthorized,
    /// The machine was removed (by the person or an admin): wipe.
    DeviceRevoked,
    /// The person is no longer on the team: wipe.
    MemberRemoved,
    /// Local runs are off for the team (the feature flag or the policy).
    LocalRunsOff,
    /// The team paused local runs (the kill switch): stop Claude now.
    Paused,
    /// The run's lease moved on (to the cloud, or another round): stop,
    /// delete the worktree, send nothing more for this run.
    EpochMoved,
    /// The offer is gone: expired, or taken.
    OfferGone,
    /// The run isn't this machine's.
    NotYours,
    /// The device code is not approved yet (keep polling).
    AuthorizationPending,
    /// Polling the device code too fast.
    SlowDown,
    /// The device code expired or was denied.
    ExpiredToken,
    /// The person said no on the consent page.
    AccessDenied,
    /// The person has no linked GitHub login, which enrolling needs.
    NoGithubLink,
    /// The runner is older than the team or the server allows.
    RunnerTooOld,
    /// The upload was refused by the gate; the answer lists why.
    UploadRefused,
    /// Too many calls.
    RateLimited,
    /// The server could not do it now; try again.
    Unavailable,
}

impl ErrorBody {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            reason: String::new(),
        }
    }
}

/// `POST /api/runner/report`: a problem report the person previewed and
/// agreed to send (at most 256 KB; the server scrubs it again).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Report {
    pub report: String,
    /// Also file it with CoderHelm support; otherwise it is kept for the
    /// team's admins only.
    #[serde(default)]
    pub forward_to_coderhelm: bool,
}

/// What makes a machine unable to take tickets, one code each (the
/// dashboard has one line of words per code).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Readiness {
    ClaudeMissing,
    ClaudeSignedOut,
    ClaudePlanNotAllowed,
    ClaudeTooOld,
    ClaudeTooNew,
    SandboxUnavailable,
    NoGithubLink,
    RepoNoAccess,
    ToolchainMissing,
    DiskLow,
    DiskNotEncrypted,
    RunnerCrashing,
    RunnerTooOld,
    RunningAsRoot,
    /// A Claude plan limit was hit; the machine waits for its reset.
    PlanLimit,
}

impl Readiness {
    /// The one line a person reads for this code (`{repo}` and `{tool}` are
    /// filled in where they are known).
    pub fn line(self) -> &'static str {
        match self {
            Readiness::ClaudeMissing => "Claude Code isn't installed.",
            Readiness::ClaudeSignedOut => "Claude is signed out for CoderHelm runs.",
            Readiness::ClaudePlanNotAllowed => {
                "Your team doesn't allow CoderHelm runs on this kind of Claude account."
            }
            Readiness::ClaudeTooOld => "Claude Code is too old for runs on this machine.",
            Readiness::ClaudeTooNew => {
                "This Claude Code version has a known issue with CoderHelm runs."
            }
            Readiness::SandboxUnavailable => "The Claude sandbox can't start on this machine.",
            Readiness::NoGithubLink => "Link your GitHub account first.",
            Readiness::RepoNoAccess => "You can't read {repo} on GitHub.",
            Readiness::ToolchainMissing => "{repo} needs {tool}.",
            Readiness::DiskLow => "Less than 5 GB free.",
            Readiness::DiskNotEncrypted => "Your team requires disk encryption.",
            Readiness::RunnerCrashing => "The CoderHelm app on this machine keeps stopping.",
            Readiness::RunnerTooOld => {
                "The CoderHelm app on this machine needs an update. It updates by itself between runs."
            }
            Readiness::RunningAsRoot => "Run CoderHelm as your own user, not root.",
            Readiness::PlanLimit => "Your Claude plan hit its limit.",
        }
    }
}

/// How the person's `claude` is signed in for CoderHelm runs, as the runner
/// reads it from `claude auth status`. Only the kind is sent, never the
/// account.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum AuthKind {
    /// A Claude Team or Enterprise seat.
    OrgPlan,
    /// A personal Claude Pro or Max plan.
    PersonalPlan,
    /// An Anthropic Console API key (`apiKeyHelper` or an environment
    /// variable the person or the team set).
    ApiKey,
    /// Amazon Bedrock, Google Vertex AI or Microsoft Foundry.
    CloudProvider,
    /// Signed in, but the kind couldn't be told apart.
    #[default]
    Unknown,
}

/// A machine's operating system.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Os {
    Macos,
    Linux,
    /// Linux inside WSL2 on Windows.
    Wsl,
    #[default]
    Other,
}

/// A version string `MAJOR.MINOR.PATCH` (anything after the patch, such as
/// ` (Claude Code)`, is ignored) as numbers, for comparisons.
pub fn version_tuple(v: &str) -> Option<(u64, u64, u64)> {
    let core = v
        .trim()
        .trim_start_matches('v')
        .split(|c: char| !(c.is_ascii_digit() || c == '.'))
        .next()?;
    let mut it = core.split('.');
    let major = it.next()?.parse().ok()?;
    let minor = it.next().unwrap_or("0").parse().ok()?;
    let patch = it.next().unwrap_or("0").parse().ok()?;
    Some((major, minor, patch))
}

/// True when `have` is at least `need`. An unreadable `have` is never
/// enough; an empty or unreadable `need` asks for nothing.
pub fn at_least(have: &str, need: &str) -> bool {
    match (version_tuple(have), version_tuple(need)) {
        (_, None) => true,
        (None, Some(_)) => false,
        (Some(h), Some(n)) => h >= n,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions_compare_by_number() {
        assert!(at_least("2.1.352 (Claude Code)", "2.1.330"));
        assert!(!at_least("2.1.290", "2.1.330"));
        assert!(at_least("2.10.0", "2.9.99"));
        assert!(at_least("v0.3.0", "0.3.0"));
        assert!(at_least("1.0.0", ""));
        assert!(!at_least("garbage", "1.0.0"));
    }

    #[test]
    fn error_codes_are_snake_case_on_the_wire() {
        let b = ErrorBody::new(ErrorCode::EpochMoved, "moved");
        let v = serde_json::to_value(&b).unwrap();
        assert_eq!(v["code"], "epoch_moved");
    }
}
