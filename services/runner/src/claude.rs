//! Finding the person's `claude` and reading how it is signed in.
//!
//! `CODERHELM_CLAUDE_BIN` names the binary to use (tests use a stub);
//! otherwise `claude` on PATH. `claude auth status` prints JSON and exits 0
//! when signed in, 1 when not (cli-reference: `claude auth status`). Only
//! the kind of sign-in is kept, never the account.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use runner_api::AuthKind;

use crate::{home, keystore};

/// The `claude` this runner starts.
pub fn bin() -> Option<PathBuf> {
    if let Some(p) = std::env::var_os("CODERHELM_CLAUDE_BIN") {
        let p = PathBuf::from(p);
        return p.is_file().then_some(p);
    }
    keystore::which("claude").or_else(|| {
        // The native installer's place, for a unit started without the
        // person's shell PATH.
        let p = home::user_home().join(".local/bin/claude");
        p.is_file().then_some(p)
    })
}

/// `claude --version`, trimmed (`2.1.352 (Claude Code)`).
pub fn version(bin: &Path) -> Option<String> {
    let out = Command::new(bin)
        .arg("--version")
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let v = String::from_utf8_lossy(&out.stdout).trim().to_string();
    (!v.is_empty()).then_some(v)
}

/// How a config folder is signed in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Auth {
    pub signed_in: bool,
    pub kind: AuthKind,
    /// The plan's words for the terminal ("Team", "Max"), never the account.
    pub plan: String,
}

/// Reads `claude auth status` JSON: `authMethod` (`none`, `claude.ai`,
/// `oauth_token`, `api_key`, `api_key_helper`, `third_party`),
/// `apiProvider`, and `subscriptionType` (`pro`, `max`, `team`,
/// `enterprise`) when present.
pub fn parse_auth(exit_ok: bool, json: &str) -> Auth {
    let v: serde_json::Value = serde_json::from_str(json).unwrap_or_default();
    let logged_in = v["loggedIn"].as_bool().unwrap_or(exit_ok) && exit_ok;
    let method = v["authMethod"].as_str().unwrap_or("");
    let provider = v["apiProvider"].as_str().unwrap_or("firstParty");
    let sub = v["subscriptionType"]
        .as_str()
        .unwrap_or("")
        .to_ascii_lowercase();
    if !logged_in || method == "none" {
        return Auth {
            signed_in: false,
            kind: AuthKind::Unknown,
            plan: String::new(),
        };
    }
    let kind = if method == "third_party" || provider != "firstParty" {
        AuthKind::CloudProvider
    } else if method == "api_key" || method == "api_key_helper" {
        AuthKind::ApiKey
    } else if matches!(sub.as_str(), "team" | "enterprise") {
        AuthKind::OrgPlan
    } else if matches!(sub.as_str(), "pro" | "max" | "free") {
        AuthKind::PersonalPlan
    } else {
        AuthKind::Unknown
    };
    let plan = match sub.as_str() {
        "" => String::new(),
        s => {
            let mut c = s.chars();
            c.next()
                .map(|f| f.to_uppercase().collect::<String>() + c.as_str())
                .unwrap_or_default()
        }
    };
    Auth {
        signed_in: true,
        kind,
        plan,
    }
}

/// `claude auth status` with `CLAUDE_CONFIG_DIR` set to `config_dir`, or
/// the person's own folder when `None`. Runs in the person's home folder.
pub fn auth_status(bin: &Path, config_dir: Option<&Path>) -> Auth {
    let mut c = Command::new(bin);
    c.args(["auth", "status"])
        .current_dir(home::user_home())
        .stdin(Stdio::null())
        .stderr(Stdio::null());
    match config_dir {
        Some(d) => {
            c.env("CLAUDE_CONFIG_DIR", d);
        }
        None => {
            c.env_remove("CLAUDE_CONFIG_DIR");
        }
    }
    match c.output() {
        Ok(out) => parse_auth(out.status.success(), &String::from_utf8_lossy(&out.stdout)),
        Err(_) => parse_auth(false, ""),
    }
}

/// How a sign-in attempt ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Login {
    /// Claude signed in.
    Done,
    /// Claude ran and didn't sign in (closed, refused, or failed).
    Failed,
    /// No terminal to run it on (CI, a service): nothing was started.
    NoTerminal,
}

/// `CLAUDE_CONFIG_DIR=~/.coderhelm/claude claude auth login`, on the
/// person's terminal (Anthropic's own browser flow; the runner never sees
/// the credential). Claude gets the terminal's own device for input,
/// output and errors (`term`), whatever this process's input is: under
/// `curl | sh` it is a pipe or the `/dev/tty` alias, and Claude Code stops
/// on either.
pub fn login(bin: &Path) -> Login {
    let Some((i, o, e)) = crate::term::stdio() else {
        return Login::NoTerminal;
    };
    let ran = Command::new(bin)
        .args(["auth", "login"])
        .env("CLAUDE_CONFIG_DIR", home::claude_dir())
        .current_dir(home::user_home())
        .stdin(i)
        .stdout(o)
        .stderr(e)
        .status()
        .is_ok_and(|s| s.success());
    if ran && auth_status(bin, Some(&home::claude_dir())).signed_in {
        Login::Done
    } else {
        Login::Failed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auth_kinds() {
        let a = parse_auth(
            true,
            r#"{"loggedIn":true,"authMethod":"claude.ai","apiProvider":"firstParty","subscriptionType":"team"}"#,
        );
        assert!(a.signed_in);
        assert_eq!(a.kind, AuthKind::OrgPlan);
        assert_eq!(a.plan, "Team");
        let p = parse_auth(
            true,
            r#"{"loggedIn":true,"authMethod":"claude.ai","subscriptionType":"max"}"#,
        );
        assert_eq!(p.kind, AuthKind::PersonalPlan);
        let k = parse_auth(true, r#"{"loggedIn":true,"authMethod":"api_key_helper"}"#);
        assert_eq!(k.kind, AuthKind::ApiKey);
        let c = parse_auth(
            true,
            r#"{"loggedIn":true,"authMethod":"third_party","apiProvider":"bedrock"}"#,
        );
        assert_eq!(c.kind, AuthKind::CloudProvider);
        let out = parse_auth(false, r#"{"loggedIn":false,"authMethod":"none"}"#);
        assert!(!out.signed_in);
        assert_eq!(parse_auth(true, "not json").kind, AuthKind::Unknown);
    }
}
