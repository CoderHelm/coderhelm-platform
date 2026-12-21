//! Can this machine run CoderHelm tickets now? One answer, in the same
//! words on Your machine, in the dashboard's header, in `coderhelm status`
//! and `coderhelm fix`, and in the notification when it changes.
//!
//! The server works it out from the machine's last heartbeat, the team's
//! policy and the person's own switches, in the order the router checks
//! them (`common::local_runs::route::decide`), and hands it to the runner
//! in every poll answer ([`crate::poll::PollResponse::verdict`]): the
//! terminal prints the server's words, never its own guess.

use serde::{Deserialize, Serialize};

use crate::poll::RepoReadiness;
use crate::{Os, Readiness};

/// The answer's kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum VerdictState {
    /// Tickets run here.
    Ready,
    /// Something on the machine stops tickets: one reason, one fix.
    #[default]
    NotReady,
    /// Tickets run here, but a check couldn't run (an unchecked item never
    /// stops tickets; the person is told what and how to check it).
    CouldntCheck,
    /// Not heard from: asleep, closed, or no network.
    Offline,
    /// Paused on the machine, on the dashboard, or by the team.
    Paused,
    /// Local runs are off for the team or the person.
    Off,
}

impl VerdictState {
    pub fn as_str(self) -> &'static str {
        match self {
            VerdictState::Ready => "ready",
            VerdictState::NotReady => "not_ready",
            VerdictState::CouldntCheck => "couldnt_check",
            VerdictState::Offline => "offline",
            VerdictState::Paused => "paused",
            VerdictState::Off => "off",
        }
    }
}

/// What stops tickets, one code each, for `coderhelm fix` to act on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum VerdictReason {
    #[default]
    None,
    TeamOff,
    TeamPaused,
    PersonNotAllowed,
    GithubNotLinked,
    PersonOff,
    Offline,
    Paused,
    /// A readiness code from the machine ([`Verdict::readiness`]).
    Machine,
    /// The repos picked here can't run (a missing tool).
    Repos,
    /// The CoderHelm service on this machine isn't running.
    ServiceStopped,
}

/// The one answer.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Verdict {
    pub state: VerdictState,
    #[serde(default)]
    pub code: VerdictReason,
    /// The machine's readiness code, when [`VerdictReason::Machine`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readiness: Option<Readiness>,
    /// The first line, the same everywhere: "Ready: tickets run on this
    /// Mac." or "Not running tickets: Claude is signed out."
    pub headline: String,
    /// Why, in one short sentence (empty when ready).
    #[serde(default)]
    pub reason: String,
    /// The one step that fixes it, in words (empty when ready).
    #[serde(default)]
    pub fix: String,
    /// The command for that step, when there is one (`coderhelm fix`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub fix_command: String,
    /// The machine's system, so a page can say "Your Mac" or "Your machine".
    #[serde(default)]
    pub os: Os,
}

/// Everything the answer reads.
#[derive(Debug, Clone, Default)]
pub struct VerdictInput<'a> {
    pub os: Os,
    /// The team's flag and policy allow local runs.
    pub local_runs_on: bool,
    /// The team's kill switch.
    pub team_paused: bool,
    /// The team's policy allows this person.
    pub person_allowed: bool,
    pub github_linked: bool,
    /// "Run my tickets on my machine", and the person allows no team work
    /// here either.
    pub person_off: bool,
    /// Heard from within the router's minute.
    pub online: bool,
    /// Paused on the machine or from the dashboard.
    pub paused: bool,
    pub readiness: &'a [Readiness],
    /// Checks that couldn't run, as (what, fix): "disk encryption",
    /// "Run coderhelm fix from a terminal". They never stop tickets.
    pub couldnt_check: &'a [(String, String)],
    pub repos: &'a [RepoReadiness],
}

/// "this Mac", "this machine".
pub fn this_machine(os: Os) -> &'static str {
    match os {
        Os::Macos => "this Mac",
        _ => "this machine",
    }
}

/// The words for a machine's readiness code: why and the fix.
pub fn readiness_words(code: Readiness, os: Os) -> (&'static str, &'static str, &'static str) {
    use Readiness as R;
    let mac = os == Os::Macos;
    match code {
        R::ClaudeMissing => (
            "Claude Code isn't installed",
            "Install Claude Code",
            "curl -fsSL https://claude.ai/install.sh | bash",
        ),
        R::ClaudeSignedOut => (
            "Claude is signed out for CoderHelm runs",
            "Sign in to Claude for CoderHelm",
            "coderhelm claude-login",
        ),
        R::ClaudePlanNotAllowed => (
            "your team doesn't allow runs on this kind of Claude account",
            "Sign in with an account your team allows",
            "coderhelm claude-login",
        ),
        R::ClaudeTooOld => (
            "Claude Code is older than your team needs",
            "Update Claude Code",
            "claude update",
        ),
        R::ClaudeTooNew => (
            "this Claude Code version has a known problem with CoderHelm",
            "Nothing to do: it clears when a fixed version ships",
            "",
        ),
        R::SandboxUnavailable if mac => ("the macOS sandbox isn't available", "Update macOS", ""),
        R::SandboxUnavailable => (
            "the sandbox can't start",
            "Install bubblewrap and socat",
            "sudo apt install bubblewrap socat",
        ),
        R::NoGithubLink => (
            "your GitHub account isn't linked",
            "Link GitHub in CoderHelm, in Settings",
            "",
        ),
        R::RepoNoAccess => (
            "you can't read a picked repo on GitHub",
            "Ask a repo admin for read access",
            "",
        ),
        R::ToolchainMissing => (
            "a picked repo needs a tool this machine lacks",
            "Install the tool",
            "",
        ),
        R::DiskLow => ("less than 5 GB of disk is free", "Free some disk space", ""),
        R::DiskNotEncrypted if mac => (
            "your team requires FileVault and it's off",
            "Turn on FileVault in System Settings, Privacy & Security",
            "",
        ),
        R::DiskNotEncrypted => (
            "your team requires an encrypted disk",
            "Encrypt the disk with LUKS",
            "",
        ),
        R::RunnerCrashing => (
            "the CoderHelm service keeps stopping",
            "Send a problem report",
            "coderhelm diagnose",
        ),
        R::RunnerTooOld => (
            "CoderHelm on this machine needs an update",
            "Update CoderHelm",
            "coderhelm update",
        ),
        R::RunningAsRoot => (
            "CoderHelm runs as root",
            "Run it as your own user, without sudo",
            "",
        ),
        R::PlanLimit => (
            "your Claude plan hit its limit",
            "Nothing to do: tickets wait for the reset",
            "",
        ),
    }
}

fn sentence(s: &str) -> String {
    let mut c = s.chars();
    match c.next() {
        Some(f) => f.to_uppercase().collect::<String>() + c.as_str() + ".",
        None => String::new(),
    }
}

fn not_running(
    state: VerdictState,
    code: VerdictReason,
    why: &str,
    fix: &str,
    cmd: &str,
) -> Verdict {
    Verdict {
        state,
        code,
        readiness: None,
        headline: format!("Not running tickets: {why}."),
        reason: sentence(why),
        fix: sentence(fix),
        fix_command: cmd.into(),
        os: Os::default(),
    }
}

/// The answer, in the router's order.
pub fn verdict(i: &VerdictInput<'_>) -> Verdict {
    Verdict {
        os: i.os,
        ..answer(i)
    }
}

fn answer(i: &VerdictInput<'_>) -> Verdict {
    use VerdictReason as C;
    use VerdictState as S;
    let here = this_machine(i.os);
    if !i.local_runs_on {
        return not_running(
            S::Off,
            C::TeamOff,
            "local runs are off for your team",
            "an admin turns them on in Settings, Local runs",
            "",
        );
    }
    if i.team_paused {
        return Verdict {
            headline: "Paused: your team paused local runs. Tickets run in CoderHelm's cloud."
                .into(),
            ..not_running(
                S::Paused,
                C::TeamPaused,
                "your team paused local runs",
                "an admin resumes them in Settings, Local runs",
                "",
            )
        };
    }
    if !i.person_allowed {
        return not_running(
            S::Off,
            C::PersonNotAllowed,
            "your team runs your tickets in its cloud",
            "an admin adds you in Settings, Local runs",
            "",
        );
    }
    if !i.github_linked {
        return not_running(
            S::NotReady,
            C::GithubNotLinked,
            "your GitHub account isn't linked",
            "link GitHub in CoderHelm, in Settings",
            "",
        );
    }
    if i.person_off {
        return not_running(
            S::Off,
            C::PersonOff,
            "Run my tickets here is off",
            "turn it on",
            "coderhelm settings set run-here on",
        );
    }
    if !i.online {
        return not_running(
            S::Offline,
            C::Offline,
            &format!("{here} isn't connected"),
            &format!("wake {here} and check it's online; tickets wait for it a while, then run in the cloud"),
            "",
        );
    }
    if i.paused {
        return Verdict {
            headline: "Paused: new tickets run in CoderHelm's cloud.".into(),
            ..not_running(S::Paused, C::Paused, "paused", "resume", "coderhelm resume")
        };
    }
    if let Some(code) = i.readiness.first() {
        let (why, fix, cmd) = readiness_words(*code, i.os);
        return Verdict {
            readiness: Some(*code),
            ..not_running(S::NotReady, C::Machine, why, fix, cmd)
        };
    }
    if !i.repos.is_empty() && i.repos.iter().all(|r| !r.ready) {
        let r = &i.repos[0];
        let tool = if r.tool.is_empty() { "a tool" } else { &r.tool };
        return not_running(
            S::NotReady,
            C::Repos,
            &format!("{} needs {tool}", r.repo),
            &format!("install {tool}, then run coderhelm fix"),
            "coderhelm fix",
        );
    }
    if let Some((what, fix)) = i.couldnt_check.first() {
        return Verdict {
            state: S::CouldntCheck,
            code: C::None,
            readiness: None,
            headline: format!("Ready: tickets run on {here}, but CoderHelm couldn't check {what}."),
            reason: format!("CoderHelm couldn't check {what}."),
            fix: fix.clone(),
            fix_command: if fix.contains("coderhelm fix") {
                "coderhelm fix".into()
            } else {
                String::new()
            },
            os: i.os,
        };
    }
    Verdict {
        state: S::Ready,
        code: C::None,
        readiness: None,
        headline: format!("Ready: tickets run on {here}."),
        reason: String::new(),
        fix: String::new(),
        fix_command: String::new(),
        os: i.os,
    }
}

/// The answer when the CoderHelm service on this machine isn't running
/// (the terminal's own view: nothing polls, so nothing comes here).
pub fn service_stopped(os: Os) -> Verdict {
    let v = not_running(
        VerdictState::NotReady,
        VerdictReason::ServiceStopped,
        &format!(
            "the CoderHelm service isn't running on {}",
            this_machine(os)
        ),
        "start it",
        "coderhelm fix",
    );
    Verdict { os, ..v }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ready() -> VerdictInput<'static> {
        VerdictInput {
            os: Os::Macos,
            local_runs_on: true,
            person_allowed: true,
            github_linked: true,
            online: true,
            ..Default::default()
        }
    }

    #[test]
    fn a_ready_mac_says_so_in_one_line() {
        let v = verdict(&ready());
        assert_eq!(v.state, VerdictState::Ready);
        assert_eq!(v.headline, "Ready: tickets run on this Mac.");
        assert!(v.fix.is_empty());
    }

    #[test]
    fn one_reason_and_one_fix_in_the_routers_order() {
        let codes = [Readiness::DiskNotEncrypted, Readiness::ClaudeSignedOut];
        let v = verdict(&VerdictInput {
            readiness: &codes,
            ..ready()
        });
        assert_eq!(v.state, VerdictState::NotReady);
        assert_eq!(v.readiness, Some(Readiness::DiskNotEncrypted));
        assert_eq!(
            v.headline,
            "Not running tickets: your team requires FileVault and it's off."
        );
        assert_eq!(
            v.fix,
            "Turn on FileVault in System Settings, Privacy & Security."
        );
        // Offline goes before a problem it reported long ago.
        let v = verdict(&VerdictInput {
            readiness: &codes,
            online: false,
            ..ready()
        });
        assert_eq!(v.state, VerdictState::Offline);
        assert_eq!(v.headline, "Not running tickets: this Mac isn't connected.");
        // The team's switch goes before everything on the machine.
        let v = verdict(&VerdictInput {
            readiness: &codes,
            local_runs_on: false,
            ..ready()
        });
        assert_eq!(v.state, VerdictState::Off);
        assert_eq!(v.code, VerdictReason::TeamOff);
    }

    #[test]
    fn paused_and_signed_out_name_the_command_that_fixes_them() {
        let v = verdict(&VerdictInput {
            paused: true,
            ..ready()
        });
        assert_eq!(v.headline, "Paused: new tickets run in CoderHelm's cloud.");
        assert_eq!(v.fix_command, "coderhelm resume");
        let signed_out = [Readiness::ClaudeSignedOut];
        let v = verdict(&VerdictInput {
            readiness: &signed_out,
            ..ready()
        });
        assert_eq!(v.fix_command, "coderhelm claude-login");
    }

    #[test]
    fn a_check_that_couldnt_run_is_said_but_never_stops_tickets() {
        let unk = [(
            "FileVault".to_string(),
            "Run coderhelm fix from a terminal.".to_string(),
        )];
        let v = verdict(&VerdictInput {
            couldnt_check: &unk,
            ..ready()
        });
        assert_eq!(v.state, VerdictState::CouldntCheck);
        assert_eq!(
            v.headline,
            "Ready: tickets run on this Mac, but CoderHelm couldn't check FileVault."
        );
        assert_eq!(v.fix_command, "coderhelm fix");
        // A real problem goes first.
        let out = [Readiness::ClaudeSignedOut];
        let v = verdict(&VerdictInput {
            couldnt_check: &unk,
            readiness: &out,
            ..ready()
        });
        assert_eq!(v.state, VerdictState::NotReady);
    }

    #[test]
    fn every_picked_repo_unready_is_not_ready() {
        let repos = [RepoReadiness {
            repo: "larkspur/checkout".into(),
            ready: false,
            code: Some(Readiness::ToolchainMissing),
            tool: "node 20".into(),
            native: Vec::new(),
            proves: Vec::new(),
        }];
        let v = verdict(&VerdictInput {
            repos: &repos,
            ..ready()
        });
        assert_eq!(
            v.headline,
            "Not running tickets: larkspur/checkout needs node 20."
        );
    }

    #[test]
    fn the_wire_shape_is_snake_case() {
        let v = serde_json::to_value(verdict(&ready())).unwrap();
        assert_eq!(v["state"], "ready");
        assert_eq!(v["code"], "none");
        assert_eq!(v["os"], "macos");
        assert!(v.get("readiness").is_none());
    }
}
