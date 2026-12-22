//! What the runner notices about its machine that can stop an unattended
//! run, sent with the poll as [`MachineNote`]s (kinds and short details:
//! a proxy's host, a folder's name, never a secret or a full path) and
//! shown on Your machine with what to do.
//!
//! Every probe here is read-only and asks for nothing: no keychain read,
//! no file under a macOS privacy folder opened, no private key's contents
//! read by the runner (`ssh-keygen -y -P ""` only answers whether a key
//! opens without a passphrase).

use std::path::Path;

use runner_api::machines::{MachineNote, MachineNoteKind as K};
use runner_api::AuthKind;

use crate::preflight::run_text;
use crate::unknown::{self, Check};
use crate::{home, unit};

/// What the probes found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Seen {
    pub mac: bool,
    /// `HTTPS_PROXY` (or `https_proxy`) in the runner's environment.
    pub env_proxy: String,
    /// The proxy `coderhelm setup` was given.
    pub cfg_proxy: String,
    /// A custom CA: `NODE_EXTRA_CA_CERTS`, `SSL_CERT_FILE` or setup's.
    pub custom_ca: bool,
    /// Enrolled in MDM; `None` when it can't be told.
    pub managed: Option<bool>,
    /// The login item is installed but not loaded.
    pub login_item_off: bool,
    /// Claude's sign-in for runs is a claude.ai login (kept in the login
    /// keychain on macOS).
    pub claude_keychain: bool,
    /// The runner's folders sit in a macOS privacy folder.
    pub privacy_folder: Option<&'static str>,
    /// A key in `~/.ssh` needs a passphrase and the agent holds none.
    pub ssh_locked: bool,
    /// The person's own git signs commits.
    pub gpgsign: bool,
    /// The app that signs them, when git names one ("1Password").
    pub signing_app: String,
    /// The machine is kept awake while runs go.
    pub keep_awake: bool,
}

/// The notes for what was seen.
pub fn notes(s: &Seen) -> Vec<MachineNote> {
    let mut v = Vec::new();
    if !s.cfg_proxy.is_empty() {
        v.push(MachineNote::new(K::ProxySetUp, &proxy_host(&s.cfg_proxy)));
    } else if !s.env_proxy.is_empty() {
        v.push(MachineNote::new(
            K::ProxyNotSetUp,
            &proxy_host(&s.env_proxy),
        ));
    }
    if s.custom_ca {
        v.push(MachineNote::new(K::CustomCa, ""));
    }
    if s.mac && s.managed == Some(true) {
        v.push(MachineNote::new(K::Managed, ""));
    }
    if s.login_item_off {
        v.push(MachineNote::new(K::LoginItemOff, ""));
    }
    if s.mac && s.claude_keychain {
        v.push(MachineNote::new(K::KeychainDialog, ""));
    }
    if let Some(f) = s.privacy_folder.filter(|_| s.mac) {
        v.push(MachineNote::new(K::PrivacyFolder, f));
    }
    if s.ssh_locked {
        v.push(MachineNote::new(K::SshPassphrase, ""));
    }
    if s.gpgsign {
        v.push(MachineNote::new(K::CommitsUnsigned, &s.signing_app));
    }
    if s.keep_awake {
        v.push(MachineNote::new(K::KeptAwake, ""));
    }
    v
}

#[cfg(test)]
mod signing_tests {
    use super::*;

    #[test]
    fn the_signing_app_is_named_from_gits_program_never_as_a_path() {
        assert_eq!(
            signing_app("/Applications/1Password.app/Contents/MacOS/op-ssh-sign"),
            "1Password"
        );
        assert_eq!(signing_app("/opt/homebrew/bin/gpg"), "GPG");
        assert_eq!(signing_app("/usr/local/bin/my-signer"), "");
        let s = Seen {
            gpgsign: true,
            signing_app: "1Password".into(),
            ..Default::default()
        };
        let n = notes(&s);
        assert_eq!(n[0].kind, K::CommitsUnsigned);
        assert_eq!(n[0].detail, "1Password");
    }
}

/// A proxy URL as `host:port`, without its scheme, credentials or path.
pub fn proxy_host(url: &str) -> String {
    let u = url.trim();
    let u = u.split_once("://").map_or(u, |(_, r)| r);
    let u = u.rsplit_once('@').map_or(u, |(_, r)| r);
    u.split(['/', '?', '#'])
        .next()
        .unwrap_or("")
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | ':' | '[' | ']'))
        .take(80)
        .collect()
}

/// The macOS privacy folder (`Documents`, `Desktop`, `Downloads`) `path`
/// sits in under `user_home`, if any. Opening a file there from a
/// background process can bring up a privacy dialog that nobody answers.
pub fn privacy_folder(path: &Path, user_home: &Path) -> Option<&'static str> {
    let rel = path.strip_prefix(user_home).ok()?;
    let first = rel.components().next()?.as_os_str().to_str()?;
    ["Documents", "Desktop", "Downloads"]
        .into_iter()
        .find(|f| *f == first)
}

/// MDM enrollment as `profiles status -type enrollment` prints it.
pub fn parse_enrollment(text: &str) -> Option<bool> {
    let line = text
        .lines()
        .find(|l| l.to_ascii_lowercase().contains("mdm enrollment"))?;
    Some(line.to_ascii_lowercase().contains("yes"))
}

fn env_any(names: &[&str]) -> String {
    names
        .iter()
        .find_map(|n| std::env::var(n).ok().filter(|v| !v.trim().is_empty()))
        .unwrap_or_default()
}

/// A key in `~/.ssh` that needs a passphrase, with an agent that holds no
/// key. `ssh-keygen -y -P ""` fails on a key that needs one; its output
/// (the public key) goes nowhere.
fn ssh_locked(user_home: &Path) -> bool {
    let agent_empty = match std::process::Command::new("ssh-add")
        .arg("-l")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
    {
        // 1: an agent with no keys; 2: no agent.
        Ok(s) => matches!(s.code(), Some(1) | Some(2)),
        Err(_) => return false,
    };
    if !agent_empty {
        return false;
    }
    let dir = user_home.join(".ssh");
    ["id_ed25519", "id_ecdsa", "id_rsa"]
        .iter()
        .map(|k| dir.join(k))
        .filter(|p| p.is_file())
        .any(|p| {
            let p = p.to_string_lossy().to_string();
            // Only ssh-keygen's own refusal means a passphrase; one that
            // didn't run says nothing about the key.
            match unknown::probe_args("ssh-keygen", &["-y", "-P", "", "-f", &p]) {
                Ok(a) => {
                    unknown::set(Check::SshKeys, "", None);
                    !a.ok()
                }
                Err(why) => {
                    unknown::set(Check::SshKeys, "", Some(&why));
                    false
                }
            }
        })
}

/// `launchctl print gui/<uid>/<label>`: the item isn't loaded only when
/// launchctl says it can't find it (exit 113); any other failure is
/// "couldn't check" and isn't shown as off.
pub fn login_item_from(a: Result<unknown::Answer, String>) -> (bool, Option<String>) {
    match a {
        Ok(a) if a.ok() => (false, None),
        Ok(a) if a.code == Some(113) => (true, None),
        Ok(a) => (
            false,
            Some(format!(
                "launchctl exited with code {}",
                a.code.unwrap_or_default()
            )),
        ),
        Err(why) => (false, Some(why)),
    }
}

/// The signing app git's `gpg.ssh.program` or `gpg.program` names, as a
/// person knows it; empty when it isn't one we know (never a path).
pub fn signing_app(program: &str) -> String {
    let p = program.to_ascii_lowercase();
    if p.contains("1password") || p.contains("op-ssh-sign") {
        "1Password".into()
    } else if p.contains("secretive") {
        "Secretive".into()
    } else if p.contains("gpg") {
        "GPG".into()
    } else {
        String::new()
    }
}

/// `git config --global --get commit.gpgsign`: exit 1 is "not set"; any
/// other failure is "couldn't check".
pub fn gpgsign_from(a: Result<unknown::Answer, String>) -> (bool, Option<String>) {
    match a {
        Ok(a) if a.ok() => (a.stdout.trim().eq_ignore_ascii_case("true"), None),
        Ok(a) if a.code == Some(1) => (false, None),
        Ok(a) => (
            false,
            Some(format!(
                "git config exited with code {}",
                a.code.unwrap_or_default()
            )),
        ),
        Err(why) => (false, Some(why)),
    }
}

/// Probes the machine.
pub fn gather(cfg: &home::Config, auth: AuthKind, keep_awake: bool) -> Seen {
    let mac = cfg!(target_os = "macos");
    let user_home = home::user_home();
    // SAFETY: getuid has no preconditions.
    let uid = unsafe { libc::getuid() };
    let login_item_off = if mac && unit::plist_path().is_file() {
        let (off, why) = login_item_from(unknown::probe_args(
            &crate::unit::launchctl(),
            &["print", &format!("gui/{uid}/{}", unit::LABEL)],
        ));
        unknown::set(Check::LoginItem, "", why.as_deref());
        off
    } else {
        false
    };
    let (gpgsign, why) = gpgsign_from(unknown::probe_args(
        "git",
        &["config", "--global", "--get", "commit.gpgsign"],
    ));
    unknown::set(Check::GitSigning, "", why.as_deref());
    let program = |key: &str| {
        unknown::probe_args("git", &["config", "--global", "--get", key])
            .ok()
            .filter(|a| a.ok())
            .map(|a| a.stdout.trim().to_string())
            .unwrap_or_default()
    };
    let signing_app = if gpgsign {
        let ssh = signing_app(&program("gpg.ssh.program"));
        if ssh.is_empty() {
            signing_app(&program("gpg.program"))
        } else {
            ssh
        }
    } else {
        String::new()
    };
    Seen {
        mac,
        env_proxy: env_any(&["HTTPS_PROXY", "https_proxy"]),
        cfg_proxy: cfg.proxy.clone(),
        custom_ca: !cfg.ca.is_empty()
            || !env_any(&["NODE_EXTRA_CA_CERTS", "SSL_CERT_FILE"]).is_empty(),
        managed: if mac {
            run_text("/usr/bin/profiles", &["status", "-type", "enrollment"])
                .and_then(|t| parse_enrollment(&t))
        } else {
            None
        },
        login_item_off,
        claude_keychain: matches!(auth, AuthKind::PersonalPlan | AuthKind::OrgPlan),
        privacy_folder: privacy_folder(&home::root(), &user_home),
        ssh_locked: ssh_locked(&user_home),
        gpgsign,
        signing_app,
        keep_awake: keep_awake && crate::awake::keep_awake_command(1).is_some(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn answer(code: i32, out: &str) -> Result<unknown::Answer, String> {
        Ok(unknown::Answer {
            code: Some(code),
            stdout: out.into(),
        })
    }

    #[test]
    fn a_login_item_is_off_only_when_launchctl_says_so() {
        assert_eq!(login_item_from(answer(0, "gui/501/x = {")), (false, None));
        assert_eq!(login_item_from(answer(113, "")), (true, None));
        // A launchctl that hung, failed some other way or didn't start
        // says nothing about the item.
        let (off, why) = login_item_from(Err("launchctl didn't answer within 10 seconds".into()));
        assert!(!off);
        assert!(why.unwrap().contains("didn't answer"));
        let (off, why) = login_item_from(answer(5, ""));
        assert!(!off);
        assert_eq!(why.as_deref(), Some("launchctl exited with code 5"));
    }

    #[test]
    fn git_signing_unset_is_not_unchecked() {
        assert_eq!(gpgsign_from(answer(0, "true\n")), (true, None));
        assert_eq!(gpgsign_from(answer(1, "")), (false, None));
        let (on, why) = gpgsign_from(Err("git isn't on the runner's PATH".into()));
        assert!(!on);
        assert!(why.is_some());
    }

    #[test]
    fn a_proxy_is_named_by_its_host_only() {
        assert_eq!(
            proxy_host("http://ana:s3cret@proxy.corp.example:3128/"),
            "proxy.corp.example:3128"
        );
        assert_eq!(
            proxy_host("proxy.corp.example:8080"),
            "proxy.corp.example:8080"
        );
        assert_eq!(proxy_host(""), "");
    }

    #[test]
    fn privacy_folders_by_their_first_part() {
        let h = Path::new("/Users/ana");
        assert_eq!(
            privacy_folder(Path::new("/Users/ana/Documents/code/shop"), h),
            Some("Documents")
        );
        assert_eq!(
            privacy_folder(Path::new("/Users/ana/Desktop"), h),
            Some("Desktop")
        );
        assert_eq!(privacy_folder(Path::new("/Users/ana/.coderhelm"), h), None);
        assert_eq!(
            privacy_folder(Path::new("/Users/ana/src/Documents"), h),
            None
        );
        assert_eq!(privacy_folder(Path::new("/opt/Documents"), h), None);
    }

    #[test]
    fn enrollment_as_profiles_prints_it() {
        assert_eq!(
            parse_enrollment("Enrolled via DEP: Yes\nMDM enrollment: Yes (User Approved)\n"),
            Some(true)
        );
        assert_eq!(
            parse_enrollment("Enrolled via DEP: No\nMDM enrollment: No\n"),
            Some(false)
        );
        assert_eq!(parse_enrollment("something else"), None);
    }

    #[test]
    fn notes_for_what_was_seen() {
        let s = Seen {
            mac: true,
            env_proxy: "http://u:p@proxy.corp.example:3128".into(),
            custom_ca: true,
            managed: Some(true),
            claude_keychain: true,
            privacy_folder: Some("Documents"),
            gpgsign: true,
            keep_awake: true,
            ..Default::default()
        };
        let n = notes(&s);
        let kinds: Vec<K> = n.iter().map(|n| n.kind).collect();
        assert_eq!(
            kinds,
            vec![
                K::ProxyNotSetUp,
                K::CustomCa,
                K::Managed,
                K::KeychainDialog,
                K::PrivacyFolder,
                K::CommitsUnsigned,
                K::KeptAwake
            ]
        );
        assert_eq!(n[0].detail, "proxy.corp.example:3128");
        let wire = serde_json::to_string(&n).unwrap();
        assert!(!wire.contains("u:p"));
        // Every note has words on the server.
        for x in n {
            let said = x.said();
            assert!(!said.line.is_empty());
        }
        // A configured proxy wins, and Linux has no Mac notes.
        let linux = Seen {
            cfg_proxy: "http://proxy.corp.example:3128".into(),
            env_proxy: "http://other.example:1".into(),
            managed: Some(true),
            claude_keychain: true,
            privacy_folder: Some("Documents"),
            ..Default::default()
        };
        let kinds: Vec<K> = notes(&linux).iter().map(|n| n.kind).collect();
        assert_eq!(kinds, vec![K::ProxySetUp]);
        assert!(notes(&Seen::default()).is_empty());
    }
}
