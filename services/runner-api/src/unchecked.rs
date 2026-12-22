//! A check the runner couldn't make, kept apart from a real "no".
//!
//! A probe that can't start, hangs past its limit, exits with an error it
//! has no meaning for, or prints something unreadable says nothing about the
//! machine. It is sent as an [`Unchecked`] (which check, and why), shown on
//! Your machine and by `coderhelm status` and `coderhelm fix` as "couldn't
//! check", and never turns into a readiness code, an "off", or a missing
//! capability on its own.

use serde::{Deserialize, Serialize};

use crate::machines::{MachineNote, MachineNoteKind};

/// Which check couldn't be made.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Check {
    /// `claude --version`.
    ClaudeVersion,
    /// `claude auth status` for the CoderHelm Claude folder.
    ClaudeSignIn,
    /// Free space where the runner keeps its clones.
    DiskSpace,
    /// FileVault or a LUKS root.
    DiskEncryption,
    /// Whether the machine runs on battery.
    Battery,
    /// A toolchain's version (`detail` names the tool).
    Toolchain,
    /// Whether the runner's login item is loaded.
    LoginItem,
    /// Whether an SSH key needs a passphrase.
    SshKeys,
    /// Whether the person's git signs commits.
    GitSigning,
    /// The runner's own settings file.
    Settings,
    /// The runner's sign-in to CoderHelm, kept in the keychain.
    Keychain,
    /// A Claude Code settings file that lists MCP servers (`detail` names
    /// the file, as `.claude.json`).
    McpServers,
    /// Whether a newer runner can be installed.
    Updates,
    /// A check a newer runner knows and this server doesn't yet.
    #[serde(other)]
    Other,
}

/// One check the runner couldn't make, and why.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Unchecked {
    pub check: Check,
    /// What it was about, when one check covers several things (the tool,
    /// as `node`). Never a path or a secret.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub detail: String,
    /// Why, in a few words ("`fdesetup` didn't answer within 10 seconds").
    pub reason: String,
}

impl Unchecked {
    pub fn new(check: Check, detail: &str, reason: &str) -> Unchecked {
        Unchecked {
            check,
            detail: detail.chars().take(40).collect(),
            reason: reason.trim().chars().take(160).collect(),
        }
    }

    /// The thing that wasn't checked, in words.
    pub fn what(&self) -> String {
        match self.check {
            Check::ClaudeVersion => "Claude Code's version".into(),
            Check::ClaudeSignIn => "Claude's sign-in for runs".into(),
            Check::DiskSpace => "free disk space".into(),
            Check::DiskEncryption => "disk encryption".into(),
            Check::Battery => "whether this machine is on battery".into(),
            Check::Toolchain if !self.detail.is_empty() => format!("{}'s version", self.detail),
            Check::Toolchain => "a toolchain's version".into(),
            Check::LoginItem => "CoderHelm's background item".into(),
            Check::SshKeys => "your SSH keys".into(),
            Check::GitSigning => "whether your git signs commits".into(),
            Check::Settings => "CoderHelm's settings file".into(),
            Check::Keychain => "CoderHelm's sign-in in your keychain".into(),
            Check::McpServers if !self.detail.is_empty() => {
                format!("the MCP servers in {}", self.detail)
            }
            Check::McpServers => "your MCP servers".into(),
            Check::Updates => "runner updates".into(),
            Check::Other if !self.detail.is_empty() => self.detail.clone(),
            Check::Other => "something on this machine".into(),
        }
    }

    /// "CoderHelm couldn't check X: why."
    pub fn line(&self) -> String {
        let reason = self.reason.trim_end_matches('.');
        if reason.is_empty() {
            format!("CoderHelm couldn't check {}.", self.what())
        } else {
            format!("CoderHelm couldn't check {}: {reason}.", self.what())
        }
    }

    /// What the person can do, and what CoderHelm does meanwhile.
    pub fn fix(&self) -> String {
        match self.check {
            Check::ClaudeVersion => "Run claude --version in a terminal. If it fails there too, reinstall Claude Code: curl -fsSL https://claude.ai/install.sh | bash. Runs aren't held back meanwhile.".into(),
            Check::ClaudeSignIn => "Run coderhelm status in a terminal. If it says signed out, run coderhelm claude-login. Runs aren't held back meanwhile.".into(),
            Check::DiskSpace => "Check the disk in a terminal: df -h ~. Runs aren't held back meanwhile.".into(),
            Check::DiskEncryption => if cfg!(target_os = "macos") {
                "Check in a terminal: fdesetup status. CoderHelm checks again within 10 minutes.".into()
            } else {
                "Check in a terminal: lsblk -o NAME,TYPE. CoderHelm checks again within 10 minutes.".into()
            },
            Check::Battery => "Nothing to do: CoderHelm treats this machine as plugged in until it can tell.".into(),
            Check::Toolchain => format!(
                "Run {} --version in a terminal. Repositories that need it aren't held back meanwhile; a run that can't use it says so.",
                if self.detail.is_empty() { "the tool" } else { self.detail.as_str() }
            ),
            Check::LoginItem => "Check System Settings, General, Login Items. Nothing changes until CoderHelm can tell.".into(),
            Check::SshKeys | Check::GitSigning => "Nothing to do: runs don't depend on it.".into(),
            Check::Settings => "Run coderhelm status in a terminal. CoderHelm keeps the settings it last read until the file reads again.".into(),
            Check::McpServers => "Check the file is valid JSON (claude mcp list reads it too). Its servers aren't shown or offered until it reads.".into(),
            Check::Updates => "Install cosign (on a Mac: brew install cosign; elsewhere: https://docs.sigstore.dev/cosign/system_config/installation/), then run coderhelm update.".into(),
            Check::Keychain => "Unlock your login keychain (log in to this Mac once after a restart). CoderHelm keeps its sign-in and tries again; it doesn't sign this machine out.".into(),
            Check::Other => "CoderHelm checks again within 10 minutes.".into(),
        }
    }

    /// The note Your machine shows for it.
    pub fn note(&self) -> MachineNote {
        MachineNote {
            kind: MachineNoteKind::Unchecked,
            detail: self.what().chars().take(80).collect(),
            line: self.line(),
            fix: self.fix(),
            warn: true,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failed_check_names_itself_and_why() {
        let u = Unchecked::new(
            Check::DiskEncryption,
            "",
            "fdesetup didn't answer within 10 seconds",
        );
        assert_eq!(
            u.line(),
            "CoderHelm couldn't check disk encryption: fdesetup didn't answer within 10 seconds."
        );
        let t = Unchecked::new(Check::Toolchain, "node", "node isn't on the PATH");
        assert!(t.line().contains("node's version"));
        assert!(t.fix().contains("node --version"));
        let n = t.note();
        assert_eq!(n.kind, MachineNoteKind::Unchecked);
        assert!(n.warn);
        assert_eq!(n.line, t.line());
    }

    #[test]
    fn a_check_this_side_doesnt_know_still_reads() {
        let u: Unchecked =
            serde_json::from_str(r#"{"check":"from_the_future","reason":"x"}"#).unwrap();
        assert_eq!(u.check, Check::Other);
        let w = serde_json::to_string(&Unchecked::new(Check::ClaudeSignIn, "", "r")).unwrap();
        assert_eq!(w, r#"{"check":"claude_sign_in","reason":"r"}"#);
    }
}
