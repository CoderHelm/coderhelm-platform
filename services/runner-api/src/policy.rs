//! The team's `local_runs` policy block (in the team's agent policy, so it
//! is versioned and audited with it). Admins edit it on the "Runs on
//! people's machines" page. Off until an admin turns it on, and the team's
//! `local_runs` feature flag must be on as well.

use serde::{Deserialize, Serialize};

use crate::AuthKind;

/// Off, or how strongly the team wants local runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    Off,
    /// A person's ready machine takes their tickets when they turned it on.
    /// The default: still opt-in per person, as nothing runs on a machine
    /// until its person installs the runner and turns it on.
    #[default]
    Allow,
    /// The same, and the dashboard suggests setting a machine up.
    Prefer,
}

/// What happens when the assignee's machine isn't ready.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Fallback {
    /// CoderHelm's cloud at once.
    CloudNow,
    /// Wait `fallback_minutes`, then the cloud.
    #[default]
    WaitThenCloud,
    /// Wait for the machine (bounded by `max_hold_hours`).
    Wait,
}

/// Whether fix rounds on a pull request may run on the person's machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum FixRounds {
    #[default]
    LocalOk,
    CloudOnly,
}

/// Where a run's follow-ups go (CI fixes, review fixes, `@coderhelm`
/// asks, the coding round after a new plan).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum FollowThrough {
    /// To the machine the run started on (or the cloud, for a run that
    /// started there).
    #[default]
    OriginMachine,
    /// Version 1's rule: the assignee's preferred ready machine.
    AssigneeRule,
}

/// Many tickets for one person's machine at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Queue {
    /// Wait their turn on the machine.
    #[default]
    Queue,
    /// Beyond the machine's free slots, to the cloud at once.
    Spill,
    /// At most `queue_cap` waiting; the rest to the cloud.
    Cap,
}

/// How a run is kept apart from the rest of the machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Isolation {
    /// Claude Code's own sandbox, under the locked profile.
    #[default]
    Sandbox,
    /// A container with only the repository copy mounted. Not available in
    /// version 1: a team that picks it keeps every run in the cloud until
    /// runners can do it.
    Container,
}

impl Isolation {
    /// Runners can run under this now.
    pub fn available(self) -> bool {
        self == Isolation::Sandbox
    }
}

/// The block.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct LocalRunsPolicy {
    #[serde(default)]
    pub mode: Mode,
    /// Repositories (`owner/name`) local runs may use; empty: every one.
    #[serde(default)]
    pub repos: Vec<String>,
    /// Members (user ids) allowed; empty: everyone with a role in `roles`.
    #[serde(default)]
    pub people: Vec<String>,
    /// Built-in roles allowed (`owner`, `admin`, `member`); empty: members
    /// and up.
    #[serde(default)]
    pub roles: Vec<String>,
    #[serde(default)]
    pub fallback: Fallback,
    #[serde(default = "default_fallback_minutes")]
    pub fallback_minutes: u32,
    /// The longest a run is held for a machine, under `wait`.
    #[serde(default = "default_max_hold_hours")]
    pub max_hold_hours: u32,
    #[serde(default)]
    pub fix_rounds: FixRounds,
    /// Local fix rounds per pull request per day; past it, the cloud.
    #[serde(default = "default_pr_rounds")]
    pub max_fix_rounds_per_pr_day: u32,
    /// Local fix rounds per person per day; past it, the cloud.
    #[serde(default = "default_person_rounds")]
    pub max_fix_rounds_per_person_day: u32,
    /// Where follow-ups go.
    #[serde(default)]
    pub follow_through: FollowThrough,
    /// "A round waiting behind another ticket goes to the cloud after", in
    /// minutes.
    #[serde(default = "default_busy_wait")]
    pub busy_wait_minutes: u32,
    /// Claude credential kinds allowed; empty: any (personal plans
    /// included).
    #[serde(default)]
    pub allowed_auth: Vec<AuthKind>,
    /// Keep Claude sessions on the machine (off by default:
    /// `--no-session-persistence`, and the runner deletes what is left).
    #[serde(default)]
    pub keep_sessions: bool,
    /// Keep repo copies between runs (clones untouched for 14 days go).
    #[serde(default = "yes")]
    pub keep_clones: bool,
    #[serde(default = "yes")]
    pub require_disk_encryption: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub min_claude_version: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub min_runner_version: String,
    #[serde(default)]
    pub queue: Queue,
    #[serde(default = "default_queue_cap")]
    pub queue_cap: u32,
    /// Knowledge bases a run token may search (base ids); empty: none.
    #[serde(default)]
    pub knowledge_bases: Vec<String>,
    /// Paths a team unlocked per repository (`owner/name:path`). A pull
    /// request that changes one is never merged by CoderHelm on its own.
    #[serde(default)]
    pub unlocked_paths: Vec<String>,
    /// Round limits passed to `claude -p`.
    #[serde(default = "default_max_turns")]
    pub max_turns: u32,
    #[serde(default = "default_wall_minutes")]
    pub wall_minutes: u32,
    #[serde(default = "default_stall_minutes")]
    pub stall_minutes: u32,
    #[serde(default)]
    pub isolation: Isolation,
    /// Command shapes people may allow on their own machines (`make
    /// test-integration *`). Empty: none. Never anything on the runner's
    /// hard-deny list (`crate::commands`): saving one is refused.
    #[serde(default)]
    pub allowable_commands: Vec<String>,
    /// Local services with Docker, owned by the runner (never a command
    /// shape: Claude never gets `docker`). Off until an admin turns it on.
    #[serde(default)]
    pub services: crate::services::ServicesPolicy,
    /// Team data sources, infra tools and team connections in local runs,
    /// and people's own dev databases. All off by default.
    #[serde(default)]
    pub data: crate::data::DataPolicy,
    /// The local self-review before upload ("Review my change before it
    /// uploads"): on for teams with local runs; each person can turn it
    /// off. Advisory: it never approves or blocks.
    #[serde(default = "yes")]
    pub local_review: bool,
    /// "People's own setup": which parts of their own Claude setup people
    /// may let runs use. Off until an admin turns it on.
    #[serde(default)]
    pub own_setup: crate::setup::SetupPolicy,
    /// "People's own MCP servers": people's own MCP servers in their runs.
    /// On unless an admin turns it off or names the only servers allowed.
    #[serde(default)]
    pub own_mcp: crate::own_mcp::OwnMcpPolicy,
    /// CI fix rounds on a machine reproduce the failing check first (the
    /// runner reads the failing job at the pull request's commit and runs
    /// its test step; secrets and cloud sign-ins never reach it).
    #[serde(default = "yes")]
    pub ci_reproduce: bool,
    /// The most a round's evidence may weigh, in MB (0 to 20; 0 takes
    /// none).
    #[serde(default = "default_evidence_mb")]
    pub evidence_max_mb: u32,
    /// "Where work runs": for each kind of work, CoderHelm's cloud, the
    /// assignee's machine or one machine of the team
    /// (`crate::team_work`). A kind with no row runs where it did before.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub work_routes: Vec<crate::team_work::KindRoute>,
}

fn default_evidence_mb() -> u32 {
    20
}

fn yes() -> bool {
    true
}
fn default_fallback_minutes() -> u32 {
    10
}
fn default_max_hold_hours() -> u32 {
    16
}
fn default_pr_rounds() -> u32 {
    3
}
fn default_person_rounds() -> u32 {
    10
}
fn default_busy_wait() -> u32 {
    30
}
fn default_queue_cap() -> u32 {
    5
}
fn default_max_turns() -> u32 {
    200
}
fn default_wall_minutes() -> u32 {
    60
}
fn default_stall_minutes() -> u32 {
    15
}

impl Default for LocalRunsPolicy {
    fn default() -> Self {
        serde_json::from_str("{}").expect("every field has a default")
    }
}

impl LocalRunsPolicy {
    /// Local runs are on in the policy.
    pub fn on(&self) -> bool {
        self.mode != Mode::Off
    }

    /// The repository (`owner/name`, any case) may use local runs.
    pub fn repo_allowed(&self, repo: &str) -> bool {
        self.repos.is_empty() || self.repos.iter().any(|r| r.eq_ignore_ascii_case(repo))
    }

    /// The member may run tickets on a machine.
    pub fn person_allowed(&self, user_id: &str, role: &str) -> bool {
        if !self.people.is_empty() {
            return self.people.iter().any(|p| p == user_id);
        }
        if self.roles.is_empty() {
            return matches!(role, "owner" | "admin" | "member");
        }
        self.roles.iter().any(|r| r == role)
    }

    /// The credential kind may run.
    pub fn auth_allowed(&self, auth: AuthKind) -> bool {
        self.allowed_auth.is_empty() || self.allowed_auth.contains(&auth)
    }

    /// The path is unlocked for the repository.
    pub fn unlocked(&self, repo: &str, path: &str) -> bool {
        self.unlocked_paths.iter().any(|u| {
            u.split_once(':')
                .is_some_and(|(r, p)| r.eq_ignore_ascii_case(repo) && p == path)
        })
    }

    /// Minutes to wait for a machine before the cloud, under this policy.
    pub fn wait_minutes(&self) -> Option<u32> {
        match self.fallback {
            Fallback::CloudNow => Some(0),
            Fallback::WaitThenCloud => Some(self.fallback_minutes.clamp(1, 240)),
            Fallback::Wait => None,
        }
    }

    /// Why the block can't be saved, or `None`.
    pub fn invalid(&self) -> Option<&'static str> {
        if self.fallback_minutes == 0 || self.fallback_minutes > 240 {
            return Some("The wait before the cloud is 1 to 240 minutes.");
        }
        if self.max_hold_hours == 0 || self.max_hold_hours > 72 {
            return Some("A run is held for a machine 1 to 72 hours at most.");
        }
        if self.busy_wait_minutes < 5 || self.busy_wait_minutes > 240 {
            return Some("A round waits behind another ticket 5 to 240 minutes.");
        }
        if self.max_turns == 0 || self.max_turns > 1000 {
            return Some("Turns per round are 1 to 1000.");
        }
        if self.wall_minutes < 5 || self.wall_minutes > 480 {
            return Some("A round's time limit is 5 to 480 minutes.");
        }
        if self.stall_minutes < 5 || self.stall_minutes > self.wall_minutes {
            return Some("The stall time is at least 5 minutes and within the round's limit.");
        }
        if self.repos.len() > 500 || self.people.len() > 2000 {
            return Some("Too many repos or people.");
        }
        let bad_version = |v: &str| !v.is_empty() && crate::version_tuple(v).is_none();
        if bad_version(&self.min_claude_version) || bad_version(&self.min_runner_version) {
            return Some("Versions are written as 2.1.330.");
        }
        if let Some(why) = self.services.invalid() {
            return Some(why);
        }
        if let Some(why) = self.data.invalid() {
            return Some(why);
        }
        if let Some(why) = self.own_setup.invalid() {
            return Some(why);
        }
        if let Some(why) = self.own_mcp.invalid() {
            return Some(why);
        }
        if self.evidence_max_mb > 20 {
            return Some("A round sends back at most 20 MB.");
        }
        if self
            .allowable_commands
            .iter()
            .any(|c| crate::commands::denied_first_word(c).is_some())
        {
            return Some(
                "A command shape starts with a word runs never get (docker, curl, sudo and the like).",
            );
        }
        if self.unlocked_paths.iter().any(|u| {
            u.split_once(':')
                .is_none_or(|(_, p)| crate::paths::normal(p).is_none())
        }) {
            return Some("An unlocked path is written as owner/repo:path.");
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_new_team_allows_with_safe_defaults() {
        let p = LocalRunsPolicy::default();
        assert!(p.on());
        assert_eq!(p.fallback, Fallback::WaitThenCloud);
        assert_eq!(p.wait_minutes(), Some(10));
        assert!(!p.keep_sessions);
        assert!(p.keep_clones);
        assert!(p.require_disk_encryption);
        // Personal Claude plans are allowed unless the team narrows it.
        assert!(p.auth_allowed(AuthKind::PersonalPlan));
        assert_eq!(p.follow_through, FollowThrough::OriginMachine);
        assert_eq!(p.busy_wait_minutes, 30);
        assert_eq!(p.invalid(), None);
        assert!(LocalRunsPolicy {
            busy_wait_minutes: 2,
            ..Default::default()
        }
        .invalid()
        .is_some());
        // The local review is on; people's own setup is off.
        assert!(p.local_review);
        assert!(!p.own_setup.on);
    }

    #[test]
    fn who_and_where() {
        let mut p = LocalRunsPolicy {
            mode: Mode::Allow,
            repos: vec!["Larkspur/Checkout".into()],
            ..Default::default()
        };
        assert!(p.repo_allowed("larkspur/checkout"));
        assert!(!p.repo_allowed("larkspur/web"));
        assert!(p.person_allowed("USER#1", "member"));
        assert!(!p.person_allowed("USER#1", "viewer"));
        p.people = vec!["USER#2".into()];
        assert!(!p.person_allowed("USER#1", "admin"));
        p.allowed_auth = vec![AuthKind::OrgPlan, AuthKind::ApiKey];
        assert!(!p.auth_allowed(AuthKind::PersonalPlan));
    }

    #[test]
    fn bounds_are_checked() {
        let p = LocalRunsPolicy {
            fallback_minutes: 0,
            ..Default::default()
        };
        assert!(p.invalid().is_some());
        let p = LocalRunsPolicy {
            unlocked_paths: vec!["larkspur/checkout:../x".into()],
            ..Default::default()
        };
        assert!(p.invalid().is_some());
        let p = LocalRunsPolicy {
            unlocked_paths: vec!["larkspur/checkout:.npmrc".into()],
            ..Default::default()
        };
        assert_eq!(p.invalid(), None);
        assert!(p.unlocked("Larkspur/Checkout", ".npmrc"));
    }
}
