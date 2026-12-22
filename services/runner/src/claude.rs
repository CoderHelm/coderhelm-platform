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

/// Whether `p` is a version manager's stand-in: it picks the program from
/// files in the folder it starts in.
fn stand_in(p: &Path) -> Option<&'static str> {
    let real = p.canonicalize().unwrap_or_else(|_| p.to_path_buf());
    let name = |x: &Path| x.file_name().map(|n| n.to_string_lossy().to_string());
    let real_name = name(&real).unwrap_or_default();
    let shims = [p, &real]
        .iter()
        .any(|x| x.parent().and_then(name).as_deref() == Some("shims"));
    let text = |w: &str| p.to_string_lossy().contains(w) || real.to_string_lossy().contains(w);
    match real_name.as_str() {
        "mise" => Some("mise"),
        "volta-shim" => Some("volta"),
        _ if !shims => None,
        _ if text("mise") => Some("mise"),
        _ if text("nodenv") => Some("nodenv"),
        _ => Some("asdf"),
    }
}

/// The program behind `p`, asked of its version manager in the person's
/// home folder. `None` when it gives none.
fn behind(name: &str, p: &Path, path: &str) -> Option<PathBuf> {
    let Some(manager) = stand_in(p) else {
        return Some(p.to_path_buf());
    };
    let mut c = Command::new(crate::project::which(manager, path)?);
    c.args(["which", name])
        .env("PATH", path)
        .current_dir(home::user_home());
    let a = crate::unknown::probe(c, crate::unknown::LIMIT).ok()?;
    let said = PathBuf::from(a.stdout.trim());
    (a.code == Some(0) && said.is_absolute() && said.is_file() && stand_in(&said).is_none())
        .then_some(said)
}

/// What to start for `bin` in a run's copy: the program itself, with the
/// Node that runs it when it is a Node script. Settled here, so files in
/// the copy have no say in it. `path` is the PATH Claude gets.
pub fn program(bin: &Path, path: &str) -> Option<Vec<PathBuf>> {
    let bin = behind("claude", bin, path)?;
    let mut head = Vec::new();
    let file = std::fs::File::open(&bin).ok()?;
    std::io::Read::read_to_end(&mut std::io::Read::take(file, 200), &mut head).ok()?;
    let head = String::from_utf8_lossy(&head).to_string();
    let Some(line) = head.strip_prefix("#!").and_then(|h| h.lines().next()) else {
        return Some(vec![bin]);
    };
    let node = crate::project::which("node", path);
    let words: Vec<&str> = line.split_whitespace().collect();
    if let Some(i) = words.iter().position(|w| *w == "node") {
        let mut out = vec![behind("node", &node?, path)?];
        out.extend(words[i + 1..].iter().map(PathBuf::from));
        out.push(bin);
        return Some(out);
    }
    // A script that starts one beside it (a local install), or its own.
    let beside = bin.parent()?.join("node_modules/.bin/claude");
    if beside.is_file() && beside != bin {
        return program(&beside, path);
    }
    node.is_none_or(|n| stand_in(&n).is_none())
        .then(|| vec![bin])
}

/// `claude --version`, trimmed (`2.1.352 (Claude Code)`), or why it gave
/// no version: a `claude` that is there but didn't start, hung, failed or
/// printed nothing is "couldn't check", not "not installed".
pub fn try_version(bin: &Path) -> Result<String, String> {
    let mut c = Command::new(bin);
    c.arg("--version").current_dir(home::user_home());
    let a = crate::unknown::probe(c, crate::unknown::LIMIT)?;
    let v = a.stdout.trim().to_string();
    match a.code {
        Some(0) if !v.is_empty() => Ok(v),
        Some(0) => Err("claude --version printed nothing".into()),
        Some(n) => Err(format!("claude --version exited with code {n}")),
        None => Err("claude --version was stopped before it answered".into()),
    }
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

/// `claude auth status` as [`auth_status`] reads it, or why it gave no
/// answer: it didn't start, hung past its limit, or printed something that
/// isn't its JSON. Only an answer saying so is "signed out".
pub fn try_auth_status(bin: &Path, config_dir: Option<&Path>) -> Result<Auth, String> {
    let mut c = Command::new(bin);
    c.args(["auth", "status"]).current_dir(home::user_home());
    match config_dir {
        Some(d) => {
            c.env("CLAUDE_CONFIG_DIR", d);
        }
        None => {
            c.env_remove("CLAUDE_CONFIG_DIR");
        }
    }
    // Reading a claude.ai sign-in can wait on the login keychain.
    let a = crate::unknown::probe(c, std::time::Duration::from_secs(20))?;
    read_auth(a.code, &a.stdout)
}

/// An answer of `claude auth status`: its JSON, with exit 0 (signed in) or
/// 1 (not). Anything else says nothing about the sign-in.
pub fn read_auth(code: Option<i32>, stdout: &str) -> Result<Auth, String> {
    let json_ok =
        serde_json::from_str::<serde_json::Value>(stdout.trim()).is_ok_and(|v| v.is_object());
    match code {
        Some(0) | Some(1) if json_ok => Ok(parse_auth(code == Some(0), stdout)),
        Some(n) if !json_ok => Err(format!(
            "claude auth status exited with code {n} and printed no sign-in"
        )),
        Some(n) => Err(format!("claude auth status exited with code {n}")),
        None => Err("claude auth status was stopped before it answered".into()),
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
    fn the_program_is_settled_away_from_the_copy() {
        use std::os::unix::fs::PermissionsExt;
        let h = home::testenv::home("claude-program");
        let put = |p: &str, text: &str| {
            let p = h.dir.join(p);
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            std::fs::write(&p, text).unwrap();
            std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
            p
        };
        let of = |dirs: &[&str]| {
            let dirs: Vec<String> = dirs
                .iter()
                .map(|d| h.dir.join(d).display().to_string())
                .collect();
            dirs.join(":")
        };
        // A program, and a Node script with a Node of its own.
        let native = put("native/claude", "\u{7f}ELF");
        assert_eq!(program(&native, ""), Some(vec![native.clone()]));
        let node = put("node/node", "x");
        let script = put("npm/claude", "#!/usr/bin/env node\n");
        assert_eq!(
            program(&script, &of(&["node"])),
            Some(vec![node.clone(), script.clone()])
        );
        assert_eq!(program(&script, ""), None);
        // A version manager's stand-ins: the manager is asked, once each.
        let shim = put("asdf/shims/claude", "#!/bin/sh\n");
        put("asdf/shims/node", "#!/bin/sh\n");
        put(
            "asdf/bin/asdf",
            &format!(
                "#!/bin/sh\ncase $2 in node) echo {} ;; *) echo {} ;; esac\n",
                node.display(),
                script.display()
            ),
        );
        let path = of(&["asdf/shims", "asdf/bin"]);
        assert_eq!(program(&shim, &path), Some(vec![node, script]));
        // One that gives no answer, or its stand-in again: nothing starts.
        assert_eq!(program(&shim, &of(&["asdf/shims"])), None);
        put(
            "asdf/bin/asdf",
            &format!("#!/bin/sh\necho {}\n", shim.display()),
        );
        assert_eq!(program(&shim, &path), None);
    }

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

    #[test]
    fn only_an_answer_reads_as_signed_out() {
        // Claude's own "not signed in".
        let out = read_auth(Some(1), r#"{"loggedIn":false,"authMethod":"none"}"#).unwrap();
        assert!(!out.signed_in);
        assert!(
            read_auth(
                Some(0),
                r#"{"loggedIn":true,"authMethod":"claude.ai","subscriptionType":"team"}"#
            )
            .unwrap()
            .signed_in
        );
        // A crash, an unreadable answer, a signal: couldn't check.
        assert!(read_auth(Some(1), "").is_err());
        assert!(read_auth(Some(0), "Error: keychain locked").is_err());
        assert!(read_auth(Some(2), r#"{"loggedIn":false}"#).is_err());
        assert!(read_auth(None, "").is_err());
    }

    #[test]
    fn a_claude_that_hangs_or_fails_is_unchecked_not_missing() {
        let _h = home::testenv::home("claude-probe");
        let d = home::root().join("bin");
        std::fs::create_dir_all(&d).unwrap();
        let stub = |name: &str, body: &str| {
            use std::os::unix::fs::PermissionsExt;
            let p = d.join(name);
            std::fs::write(&p, format!("#!/bin/sh\n{body}\n")).unwrap();
            std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
            p
        };
        let ok = stub("ok", r#"echo "2.1.400 (Claude Code)""#);
        assert_eq!(try_version(&ok).unwrap(), "2.1.400 (Claude Code)");
        let broken = stub("broken", "exit 5");
        assert_eq!(
            try_version(&broken).unwrap_err(),
            "claude --version exited with code 5"
        );
        let out = stub(
            "out",
            r#"echo '{"loggedIn":false,"authMethod":"none"}'; exit 1"#,
        );
        assert!(!try_auth_status(&out, None).unwrap().signed_in);
        let crash = stub("crash", "echo 'TypeError: x' >&2; exit 1");
        assert!(try_auth_status(&crash, None).is_err());
    }
}
