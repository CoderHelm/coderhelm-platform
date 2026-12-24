//! The team's `local_runs` policy block (in the team's agent policy, so it
//! is versioned and audited with it). Admins edit it on the "Runs on
//! people's machines" page.
//!
//! **Capabilities are on by default** ([`Capability`]): team data sources,
//! infra tools, team connections, people's own dev databases, local
//! services (and their builds and job containers), people's own setup and
//! their own MCP servers. A team that never chose reads on; an admin who
//! turns one off is kept, with who and when ([`TurnedOff`]). Safety guards
//! (disk encryption, kept sessions, command shapes, limits) keep their own
//! defaults. Blocks saved before this ([`DEFAULTS`] 0) held `false` as the
//! old default, never as a choice, so they read on ([`LocalRunsPolicy::upgraded`]).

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

/// What happens when the assignee's machine is asleep, off, busy or not
/// ready.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Fallback {
    /// CoderHelm's cloud at once.
    CloudNow,
    /// Wait `fallback_minutes`, then the cloud.
    WaitThenCloud,
    /// Wait for the machine (bounded by `max_hold_hours`). The default: a
    /// person who set a machine up wants their work on it.
    #[default]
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
    /// "Check again in the cloud": a change a machine checked in a fresh
    /// copy is checked once more in CoderHelm's sandbox before its pull
    /// request opens. Off: the repository's own CI on the pull request
    /// decides.
    #[serde(default)]
    pub cloud_recheck: bool,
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
    /// The defaults the block was saved under: 0 before capabilities were
    /// on by default, [`DEFAULTS`] since. Set by the server on every save.
    #[serde(default)]
    pub defaults: u32,
    /// Capabilities an admin turned off, with who and when. Set by the
    /// server on save ([`LocalRunsPolicy::stamp`]), never by the client.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub turned_off: Vec<TurnedOff>,
}

/// The defaults [`LocalRunsPolicy::defaults`] names now.
///
/// - 2: capabilities are on, work waits for the machine.
/// - 3: people's own setup and every MCP server they set up are on.
pub const DEFAULTS: u32 = 3;

/// A switch that lets runs do more. On unless an admin turns it off.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Capability {
    /// `data.team_sources`.
    TeamSources,
    /// `data.infra_tools`.
    InfraTools,
    /// `data.team_tools`.
    TeamTools,
    /// `data.own_databases`.
    OwnDatabases,
    /// `services.on`.
    Services,
    /// `services.builds`.
    ServiceBuilds,
    /// `services.job_container`.
    JobContainer,
    /// `own_setup.on`.
    OwnSetup,
    /// `own_mcp.on` (on by default before [`DEFAULTS`] 2 as well).
    OwnMcp,
}

impl Capability {
    pub const ALL: [Capability; 9] = [
        Capability::TeamSources,
        Capability::InfraTools,
        Capability::TeamTools,
        Capability::OwnDatabases,
        Capability::Services,
        Capability::ServiceBuilds,
        Capability::JobContainer,
        Capability::OwnSetup,
        Capability::OwnMcp,
    ];

    /// Off was the default before [`DEFAULTS`] 2, so a stored `false`
    /// from then is no choice.
    fn was_off_by_default(self) -> bool {
        self != Capability::OwnMcp
    }
}

/// Who turned a capability off, and when.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct TurnedOff {
    pub what: Capability,
    /// The admin's name (their email when they have none).
    pub by: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub by_id: String,
    /// RFC 3339.
    pub at: String,
}

/// Who saves a block.
#[derive(Debug, Clone, Copy)]
pub struct Saver<'a> {
    pub name: &'a str,
    pub id: &'a str,
    pub at: &'a str,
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
        serde_json::from_str::<LocalRunsPolicy>("{}")
            .expect("every field has a default")
            .upgraded()
    }
}

/// Reads a stored block with [`LocalRunsPolicy::upgraded`]: use it as
/// `#[serde(default, deserialize_with = "...")]` where the block is stored.
pub fn deserialize_stored<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<LocalRunsPolicy, D::Error> {
    LocalRunsPolicy::deserialize(d).map(LocalRunsPolicy::upgraded)
}

impl LocalRunsPolicy {
    /// The capability's switch.
    pub fn capability(&self, c: Capability) -> bool {
        match c {
            Capability::TeamSources => self.data.team_sources,
            Capability::InfraTools => self.data.infra_tools,
            Capability::TeamTools => self.data.team_tools,
            Capability::OwnDatabases => self.data.own_databases,
            Capability::Services => self.services.on,
            Capability::ServiceBuilds => self.services.builds,
            Capability::JobContainer => self.services.job_container,
            Capability::OwnSetup => self.own_setup.on,
            Capability::OwnMcp => self.own_mcp.on,
        }
    }

    fn set_capability(&mut self, c: Capability, on: bool) {
        match c {
            Capability::TeamSources => self.data.team_sources = on,
            Capability::InfraTools => self.data.infra_tools = on,
            Capability::TeamTools => self.data.team_tools = on,
            Capability::OwnDatabases => self.data.own_databases = on,
            Capability::Services => self.services.on = on,
            Capability::ServiceBuilds => self.services.builds = on,
            Capability::JobContainer => self.services.job_container = on,
            Capability::OwnSetup => self.own_setup.on = on,
            Capability::OwnMcp => self.own_mcp.on = on,
        }
    }

    /// Who turned the capability off, when it is off by an admin's choice.
    pub fn turned_off_by(&self, c: Capability) -> Option<&TurnedOff> {
        if self.capability(c) {
            return None;
        }
        self.turned_off.iter().find(|t| t.what == c)
    }

    /// A stored block read under today's defaults. A block saved before
    /// [`DEFAULTS`] 2 held `false` as the old default, never as a choice:
    /// each such capability reads on, unless a record says an admin turned
    /// it off, or turning it on would make the block unsaveable (own dev
    /// databases with no host listed, services with no engine). The old
    /// "wait 10 minutes, then the cloud" was the old default too: it reads
    /// as waiting for the machine. Idempotent.
    pub fn upgraded(mut self) -> Self {
        if self.defaults < 2 {
            for c in Capability::ALL {
                if !c.was_off_by_default()
                    || self.capability(c)
                    || self.turned_off.iter().any(|t| t.what == c)
                {
                    continue;
                }
                let can = match c {
                    Capability::OwnDatabases => !self.data.allowed_hosts.is_empty(),
                    Capability::Services | Capability::ServiceBuilds | Capability::JobContainer => {
                        !self.services.engines.is_empty()
                    }
                    _ => true,
                };
                if can {
                    self.set_capability(c, true);
                }
            }
            if self.fallback == Fallback::WaitThenCloud
                && self.fallback_minutes == default_fallback_minutes()
            {
                self.fallback = Fallback::Wait;
            }
        }
        self.defaults = DEFAULTS;
        let on: Vec<Capability> = Capability::ALL
            .into_iter()
            .filter(|c| self.capability(*c))
            .collect();
        self.turned_off.retain(|t| !on.contains(&t.what));
        self
    }

    /// Records, on a block about to be saved over `before`, who turned
    /// each capability off: a new off gets the saver, an off kept from
    /// before keeps its record, an on drops it. What the client sent in
    /// `turned_off` is never trusted.
    pub fn stamp(&mut self, before: &LocalRunsPolicy, who: Saver<'_>) {
        let mut out = Vec::new();
        for c in Capability::ALL {
            if self.capability(c) {
                continue;
            }
            match before.turned_off_by(c) {
                Some(t) => out.push(t.clone()),
                None => out.push(TurnedOff {
                    what: c,
                    by: who.name.to_string(),
                    by_id: who.id.to_string(),
                    at: who.at.to_string(),
                }),
            }
        }
        self.turned_off = out;
        self.defaults = DEFAULTS;
    }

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
        // Work waits for the person's machine by default.
        assert_eq!(p.fallback, Fallback::Wait);
        assert_eq!(p.wait_minutes(), None);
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
        // The local review is on, and so is every capability.
        assert!(p.local_review);
        for c in Capability::ALL {
            assert!(p.capability(c), "{c:?} is on for a new team");
        }
        assert!(p.turned_off.is_empty());
        assert_eq!(p.defaults, DEFAULTS);
    }

    /// How the team's policy is stored: inside the agent policy, read with
    /// `deserialize_stored`.
    #[derive(Deserialize)]
    struct Stored {
        #[serde(default, deserialize_with = "deserialize_stored")]
        local_runs: LocalRunsPolicy,
    }

    fn stored(json: &str) -> LocalRunsPolicy {
        serde_json::from_str::<Stored>(json).unwrap().local_runs
    }

    const ADMIN: Saver<'static> = Saver {
        name: "Dana Reyes",
        id: "USER#dana",
        at: "2026-12-03T15:00:00Z",
    };

    #[test]
    fn a_team_that_never_chose_reads_every_capability_on() {
        // No block at all, an empty block, and a block saved before the
        // defaults changed with `false` written for every switch (the old
        // admin page saved the whole block).
        let old = r#"{"local_runs":{"mode":"allow",
            "data":{"team_sources":false,"infra_tools":false,"team_tools":false,"own_databases":false},
            "services":{"on":false,"builds":false,"job_container":false},
            "own_setup":{"on":false},
            "fallback":"wait_then_cloud","fallback_minutes":10}}"#;
        for json in ["{}", r#"{"local_runs":{}}"#, old] {
            let p = stored(json);
            for c in Capability::ALL {
                assert!(p.capability(c), "{c:?} reads on from {json}");
                assert!(p.turned_off_by(c).is_none());
            }
            assert_eq!(p.fallback, Fallback::Wait, "{json}");
            assert_eq!(p.invalid(), None);
        }
        // The fresh team's API answer says on, field by field.
        let v = serde_json::to_value(stored("{}")).unwrap();
        assert_eq!(v["data"]["team_sources"], true);
        assert_eq!(v["data"]["infra_tools"], true);
        assert_eq!(v["data"]["team_tools"], true);
        assert_eq!(v["data"]["own_databases"], true);
        assert_eq!(v["services"]["on"], true);
        assert_eq!(v["own_setup"]["on"], true);
        assert_eq!(v["own_mcp"]["on"], true);
        assert_eq!(v["fallback"], "wait");
    }

    #[test]
    fn an_admin_who_turns_one_off_is_kept_with_who_and_when() {
        let before = LocalRunsPolicy::default();
        let mut next = before.clone();
        next.data.team_sources = false;
        next.services.on = false;
        // What a client sends in `turned_off` is never trusted.
        next.turned_off = vec![TurnedOff {
            what: Capability::OwnSetup,
            by: "someone else".into(),
            by_id: String::new(),
            at: "x".into(),
        }];
        next.stamp(&before, ADMIN);
        assert_eq!(next.turned_off.len(), 2);
        let t = next.turned_off_by(Capability::TeamSources).unwrap();
        assert_eq!(
            (t.by.as_str(), t.at.as_str()),
            ("Dana Reyes", "2026-12-03T15:00:00Z")
        );
        assert!(next.own_setup.on);

        // Saved and read back: the off is kept, the rest stay on.
        let json = format!(
            r#"{{"local_runs":{}}}"#,
            serde_json::to_string(&next).unwrap()
        );
        let back = stored(&json);
        assert!(!back.data.team_sources);
        assert!(!back.services.on);
        assert!(back.data.infra_tools && back.own_setup.on);
        assert_eq!(
            back.turned_off_by(Capability::TeamSources).unwrap().by,
            "Dana Reyes"
        );

        // A later save by someone else keeps who turned it off first.
        let mut again = back.clone();
        again.stamp(
            &back,
            Saver {
                name: "Sam Ortiz",
                id: "USER#sam",
                at: "2026-12-05T09:00:00Z",
            },
        );
        assert_eq!(
            again.turned_off_by(Capability::TeamSources).unwrap().by,
            "Dana Reyes"
        );

        // Turned back on: the record goes.
        let mut on = again.clone();
        on.data.team_sources = true;
        on.stamp(&again, ADMIN);
        assert!(on.turned_off_by(Capability::TeamSources).is_none());
        assert!(on
            .turned_off
            .iter()
            .all(|t| t.what != Capability::TeamSources));
    }

    #[test]
    fn an_explicit_timed_choice_is_kept() {
        let mut p = LocalRunsPolicy {
            fallback: Fallback::WaitThenCloud,
            ..Default::default()
        };
        p.stamp(&LocalRunsPolicy::default(), ADMIN);
        let json = format!(r#"{{"local_runs":{}}}"#, serde_json::to_string(&p).unwrap());
        let back = stored(&json);
        assert_eq!(back.fallback, Fallback::WaitThenCloud);
        assert_eq!(back.wait_minutes(), Some(10));
        // An old block with a wait other than the old default was a choice.
        let old = stored(r#"{"local_runs":{"fallback":"wait_then_cloud","fallback_minutes":30}}"#);
        assert_eq!(old.wait_minutes(), Some(30));
        let old = stored(r#"{"local_runs":{"fallback":"cloud_now"}}"#);
        assert_eq!(old.wait_minutes(), Some(0));
    }

    #[test]
    fn an_old_block_is_never_made_unsaveable() {
        // Own dev databases with no host, services with no engine: left as
        // they were, so the next save isn't refused.
        let p = stored(
            r#"{"local_runs":{"data":{"own_databases":false,"allowed_hosts":[]},
            "services":{"on":false,"engines":[]}}}"#,
        );
        assert!(!p.data.own_databases && !p.services.on);
        assert!(p.data.team_sources);
        assert_eq!(p.invalid(), None);
    }

    #[test]
    fn own_mcp_off_from_before_was_a_choice() {
        // People's own MCP servers were on by default already: an old off is
        // an admin's choice and stays.
        let p = stored(r#"{"local_runs":{"own_mcp":{"on":false}}}"#);
        assert!(!p.own_mcp.on);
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
