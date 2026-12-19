//! Whether this machine can take a run, as readiness codes: at startup,
//! every 10 minutes, and before every claim.

use std::path::Path;

use runner_api::poll::{ClaudeInfo, RepoReadiness, TeamState};
use runner_api::{AuthKind, Os, Readiness};

use crate::unknown::{self, Check};
use crate::{claude, home, keystore};

/// The oldest Claude Code this runner's profile works with
/// (`permissions.denyInsteadOfPrompting` needs v2.1.319; the write block
/// v2.1.314; `--permission-prompts` v2.1.259).
pub const MIN_CLAUDE: &str = "2.1.319";
/// Free disk a machine needs, in MB.
pub const MIN_DISK_MB: u64 = 5 * 1024;

pub fn os() -> Os {
    if cfg!(target_os = "macos") {
        Os::Macos
    } else if cfg!(target_os = "linux") {
        let wsl = std::fs::read_to_string("/proc/version")
            .map(|v| v.to_ascii_lowercase().contains("microsoft"))
            .unwrap_or(false);
        if wsl {
            Os::Wsl
        } else {
            Os::Linux
        }
    } else {
        Os::Other
    }
}

pub fn arch() -> &'static str {
    if cfg!(target_arch = "aarch64") {
        "arm64"
    } else {
        "x86_64"
    }
}

pub fn is_root() -> bool {
    // SAFETY: geteuid has no preconditions.
    unsafe { libc::geteuid() == 0 }
}

/// Free space where the runner keeps its clones, in MB; 0 when it can't be
/// read (use [`try_disk_free_mb`] where 0 would read as "disk full").
pub fn disk_free_mb(p: &Path) -> u64 {
    try_disk_free_mb(p).unwrap_or(0)
}

/// Free space where the runner keeps its clones, in MB, or why it couldn't
/// be read.
pub fn try_disk_free_mb(p: &Path) -> Result<u64, String> {
    use std::ffi::CString;
    let c = CString::new(p.to_string_lossy().as_bytes())
        .map_err(|_| "the runner's folder has an unusable name".to_string())?;
    // SAFETY: statvfs fills the zeroed struct for a valid C string path.
    unsafe {
        let mut s: libc::statvfs = std::mem::zeroed();
        if libc::statvfs(c.as_ptr(), &mut s) != 0 {
            return Err(format!(
                "the disk didn't say ({})",
                std::io::Error::last_os_error()
            ));
        }
        Ok((s.f_bavail as u64).saturating_mul(s.f_frsize as u64) / (1024 * 1024))
    }
}

/// A probe's stdout when it succeeds within 10 seconds (a probe never
/// holds up a poll or setup; one that hangs is killed). `None` mixes "no"
/// with "no answer": a check that gates anything uses
/// [`unknown::probe`] instead.
pub fn run_text(cmd: &str, args: &[&str]) -> Option<String> {
    unknown::probe_args(cmd, args)
        .ok()
        .filter(|a| a.ok())
        .map(|a| a.stdout)
}

/// FileVault on macOS; a LUKS (dm-crypt) root on Linux.
pub fn disk_encrypted() -> bool {
    if cfg!(target_os = "macos") {
        return run_text("/usr/bin/fdesetup", &["status"])
            .is_some_and(|s| s.contains("FileVault is On"));
    }
    let Some(src) = run_text("findmnt", &["-no", "SOURCE", "/"]) else {
        return false;
    };
    let src = src.trim();
    run_text("lsblk", &["-s", "-no", "TYPE", src])
        .is_some_and(|t| t.lines().any(|l| l.trim() == "crypt"))
}

/// The machine runs on battery now. When `pmset` gives no answer it counts
/// as plugged in (nothing is held back) and says it couldn't check.
pub fn on_battery() -> bool {
    if cfg!(target_os = "macos") {
        let (on, why) = battery_from(unknown::probe_args("/usr/bin/pmset", &["-g", "batt"]));
        unknown::set(Check::Battery, "", why.as_deref());
        return on;
    }
    std::fs::read_dir("/sys/class/power_supply")
        .map(|rd| {
            rd.flatten().any(|e| {
                std::fs::read_to_string(e.path().join("status"))
                    .is_ok_and(|s| s.trim() == "Discharging")
            })
        })
        .unwrap_or(false)
}

/// `pmset -g batt`'s answer: on battery, and why it couldn't tell.
pub fn battery_from(a: Result<unknown::Answer, String>) -> (bool, Option<String>) {
    match a {
        Ok(a) if a.ok() => (a.stdout.contains("'Battery Power'"), None),
        Ok(a) => (
            false,
            Some(format!(
                "pmset exited with code {}",
                a.code.unwrap_or_default()
            )),
        ),
        Err(why) => (false, Some(why)),
    }
}

/// The sandbox's own needs (sandboxing.md: macOS Seatbelt; Linux and WSL2
/// need bubblewrap and socat). A run whose sandbox still can't start ends
/// with `sandbox_unavailable` (`failIfUnavailable` makes Claude exit).
pub fn sandbox_ok() -> bool {
    if cfg!(target_os = "macos") {
        return Path::new("/usr/bin/sandbox-exec").exists();
    }
    keystore::which("bwrap").is_some() && keystore::which("socat").is_some()
}

/// The versions of the common toolchains, as `(tool, version)`. A tool on
/// the PATH that gives no answer (it hangs, or is stopped) is recorded as
/// "couldn't check" ([`unchecked_tools`]) rather than missing.
pub fn toolchain() -> Vec<(String, String)> {
    let mut v = Vec::new();
    unknown::clear(Check::Toolchain);
    for (tool, args) in [
        ("node", &["--version"][..]),
        ("python3", &["--version"][..]),
        ("go", &["version"][..]),
        ("cargo", &["--version"][..]),
    ] {
        let out = match tool_answer(tool, unknown::probe_args(tool, args)) {
            ToolAnswer::Version(out) => out,
            ToolAnswer::Absent => continue,
            ToolAnswer::Unchecked(why) => {
                unknown::set(Check::Toolchain, tool, Some(&why));
                continue;
            }
        };
        {
            let ver = out
                .split_whitespace()
                .find(|w| {
                    w.chars()
                        .next()
                        .is_some_and(|c| c.is_ascii_digit() || c == 'v')
                        && w.contains('.')
                })
                .unwrap_or("")
                .trim_start_matches("go")
                .trim_start_matches('v')
                .to_string();
            if !ver.is_empty() {
                v.push((tool.to_string(), ver));
            }
        }
    }
    v
}

/// What a toolchain probe said.
#[derive(Debug, PartialEq, Eq)]
pub enum ToolAnswer {
    /// It answered: its output.
    Version(String),
    /// Not on the PATH, or it ran and refused (the macOS `python3` stub
    /// without the developer tools): a real "not here".
    Absent,
    /// It is there and gave no answer (hung, stopped, couldn't start).
    Unchecked(String),
}

pub fn tool_answer(tool: &str, a: Result<unknown::Answer, String>) -> ToolAnswer {
    match a {
        Ok(a) if a.ok() => ToolAnswer::Version(a.stdout),
        Ok(_) => ToolAnswer::Absent,
        Err(why) if why == format!("{tool} isn't on the runner's PATH") => ToolAnswer::Absent,
        Err(why) => ToolAnswer::Unchecked(why),
    }
}

/// The tools the last [`toolchain`] couldn't check.
pub fn unchecked_tools() -> Vec<String> {
    unknown::all()
        .into_iter()
        .filter(|u| u.check == Check::Toolchain)
        .map(|u| u.detail)
        .collect()
}

/// What a clone needs that this machine lacks: `(tool)` or `None`. A tool
/// in `tools` with an empty version was there but gave no answer: it isn't
/// missing.
pub fn repo_tool_missing(clone: &Path, tools: &[(String, String)]) -> Option<String> {
    let has = |t: &str| tools.iter().any(|(n, _)| n == t);
    let major = |t: &str| {
        tools
            .iter()
            .find(|(n, _)| n == t)
            .and_then(|(_, v)| v.split('.').next()?.parse::<u32>().ok())
    };
    if clone.join("package.json").exists() {
        if !has("node") {
            return Some("node".into());
        }
        if let Ok(want) = std::fs::read_to_string(clone.join(".nvmrc")) {
            let want = want.trim().trim_start_matches('v');
            if let (Some(w), Some(h)) = (
                want.split('.').next().and_then(|m| m.parse::<u32>().ok()),
                major("node"),
            ) {
                if h < w {
                    return Some(format!("node {w}"));
                }
            }
        }
    }
    if clone.join("go.mod").exists() && !has("go") {
        return Some("go".into());
    }
    if clone.join("Cargo.toml").exists() && !has("cargo") {
        return Some("cargo".into());
    }
    if (clone.join("pyproject.toml").exists() || clone.join("requirements.txt").exists())
        && !has("python3")
    {
        return Some("python3".into());
    }
    None
}

/// The full picture for a poll.
pub struct Picture {
    pub claude: ClaudeInfo,
    pub readiness: Vec<Readiness>,
    pub repos: Vec<RepoReadiness>,
    pub disk_free_mb: u64,
    pub toolchain: Vec<(String, String)>,
    pub on_battery: bool,
    /// The checks that couldn't be made, each with why.
    pub unchecked: Vec<runner_api::unchecked::Unchecked>,
}

pub fn check(team: &TeamState, repos: &[String]) -> Picture {
    let mut r = Vec::new();
    let mut info = ClaudeInfo::default();
    if is_root() {
        r.push(Readiness::RunningAsRoot);
    }
    match claude::bin() {
        None => r.push(Readiness::ClaudeMissing),
        Some(bin) => {
            // A `claude` that is there but gives no version is "couldn't
            // check", never "not installed".
            match claude::try_version(&bin) {
                Ok(v) => {
                    unknown::set(Check::ClaudeVersion, "", None);
                    if !runner_api::at_least(&v, MIN_CLAUDE)
                        || !runner_api::at_least(&v, &team.min_claude_version)
                    {
                        r.push(Readiness::ClaudeTooOld);
                    }
                    info.version = v;
                }
                Err(why) => unknown::set(Check::ClaudeVersion, "", Some(&why)),
            }
            // Only Claude's own answer is "signed out".
            match claude::try_auth_status(&bin, Some(&home::claude_dir())) {
                Ok(auth) => {
                    unknown::set(Check::ClaudeSignIn, "", None);
                    info.auth = auth.kind;
                    if !auth.signed_in {
                        r.push(Readiness::ClaudeSignedOut);
                    } else if !team.allowed_auth.is_empty()
                        && !team.allowed_auth.contains(&auth.kind)
                    {
                        r.push(Readiness::ClaudePlanNotAllowed);
                    }
                }
                Err(why) => unknown::set(Check::ClaudeSignIn, "", Some(&why)),
            }
        }
    }
    if !sandbox_ok() {
        r.push(Readiness::SandboxUnavailable);
    }
    // A disk that doesn't say how full it is isn't "low".
    let free = match try_disk_free_mb(&home::root()) {
        Ok(f) => {
            unknown::set(Check::DiskSpace, "", None);
            if f < MIN_DISK_MB {
                r.push(Readiness::DiskLow);
            }
            f
        }
        Err(why) => {
            unknown::set(Check::DiskSpace, "", Some(&why));
            0
        }
    };
    if team.require_disk_encryption && !disk_encrypted() {
        r.push(Readiness::DiskNotEncrypted);
    }
    let tools = toolchain();
    // A tool that gave no answer counts as there for a repo's readiness.
    let mut known = tools.clone();
    known.extend(unchecked_tools().into_iter().map(|t| (t, String::new())));
    let repos = repos
        .iter()
        .map(|repo| {
            let clone = home::clone_dir(repo);
            match repo_tool_missing(&clone, &known) {
                Some(tool) => RepoReadiness {
                    repo: repo.clone(),
                    ready: false,
                    code: Some(Readiness::ToolchainMissing),
                    tool,
                },
                None => RepoReadiness {
                    repo: repo.clone(),
                    ready: true,
                    code: None,
                    tool: String::new(),
                },
            }
        })
        .collect();
    r.sort();
    r.dedup();
    let on_battery = on_battery();
    Picture {
        claude: info,
        readiness: r,
        repos,
        disk_free_mb: free,
        toolchain: tools,
        on_battery,
        unchecked: unknown::all(),
    }
}

/// The one-line fix a person can run for a readiness code.
pub fn fix_line(code: Readiness) -> &'static str {
    match code {
        Readiness::ClaudeMissing => "curl -fsSL https://claude.ai/install.sh | bash",
        Readiness::ClaudeSignedOut | Readiness::ClaudePlanNotAllowed => "coderhelm claude-login",
        Readiness::ClaudeTooOld => "claude update",
        Readiness::ClaudeTooNew => "Nothing to do: it clears when a checked version ships.",
        Readiness::SandboxUnavailable => {
            if cfg!(target_os = "macos") {
                "The macOS sandbox isn't available on this machine."
            } else {
                "sudo apt install bubblewrap socat"
            }
        }
        Readiness::NoGithubLink => "Link GitHub in CoderHelm: Settings, then Link GitHub.",
        Readiness::RepoNoAccess => "Ask a repo admin for read access.",
        Readiness::ToolchainMissing => "Install the tool the repo needs.",
        Readiness::DiskLow => {
            "Free disk space (old repo copies go with: coderhelm uninstall, then setup)."
        }
        Readiness::DiskNotEncrypted => {
            if cfg!(target_os = "macos") {
                "System Settings, then Privacy & Security, then FileVault."
            } else {
                "Encrypt the disk with LUKS."
            }
        }
        Readiness::RunnerCrashing => "coderhelm diagnose",
        Readiness::RunnerTooOld => "coderhelm update",
        Readiness::RunningAsRoot => "Run CoderHelm as your own user, without sudo.",
        Readiness::PlanLimit => "Nothing to do: runs wait for your Claude plan to reset.",
    }
}

/// Whether the fix is safe to run for the person (`coderhelm fix`).
pub fn fix_is_safe(code: Readiness) -> bool {
    matches!(
        code,
        Readiness::ClaudeSignedOut
            | Readiness::ClaudePlanNotAllowed
            | Readiness::ClaudeTooOld
            | Readiness::RunnerTooOld
    )
}

/// A personal plan's sign-in.
pub fn personal(kind: AuthKind) -> bool {
    kind == AuthKind::PersonalPlan
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repo_tools_are_read_from_the_clone() {
        let _h = home::testenv::home("pre");
        let d = home::root().join("c");
        std::fs::create_dir_all(&d).unwrap();
        std::fs::write(d.join("package.json"), "{}").unwrap();
        std::fs::write(d.join(".nvmrc"), "v20\n").unwrap();
        let tools = vec![("node".to_string(), "18.19.0".to_string())];
        assert_eq!(repo_tool_missing(&d, &tools).as_deref(), Some("node 20"));
        let tools = vec![("node".to_string(), "20.11.0".to_string())];
        assert_eq!(repo_tool_missing(&d, &tools), None);
        assert_eq!(repo_tool_missing(&d, &[]).as_deref(), Some("node"));
        assert!(disk_free_mb(&home::root()) > 0);
    }

    fn answer(code: i32, out: &str) -> Result<unknown::Answer, String> {
        Ok(unknown::Answer {
            code: Some(code),
            stdout: out.into(),
        })
    }

    #[test]
    fn a_tool_that_hangs_is_unchecked_and_its_repo_stays_ready() {
        assert_eq!(
            tool_answer("node", answer(0, "v22.11.0\n")),
            ToolAnswer::Version("v22.11.0\n".into())
        );
        // Not on the PATH, or the macOS python3 stub refusing: not here.
        assert_eq!(
            tool_answer("node", Err("node isn't on the runner's PATH".into())),
            ToolAnswer::Absent
        );
        assert_eq!(tool_answer("python3", answer(1, "")), ToolAnswer::Absent);
        // There, and no answer: couldn't check.
        assert_eq!(
            tool_answer("node", Err("node didn't answer within 10 seconds".into())),
            ToolAnswer::Unchecked("node didn't answer within 10 seconds".into())
        );
        let _h = home::testenv::home("pre-unk");
        let d = home::root().join("c");
        std::fs::create_dir_all(&d).unwrap();
        std::fs::write(d.join("package.json"), "{}").unwrap();
        std::fs::write(d.join(".nvmrc"), "20\n").unwrap();
        // How check() counts an unchecked tool: there, version unknown.
        let known = vec![("node".to_string(), String::new())];
        assert_eq!(repo_tool_missing(&d, &known), None);
    }

    #[test]
    fn pmset_without_an_answer_is_plugged_in_and_unchecked() {
        assert_eq!(
            battery_from(answer(0, "Now drawing from 'Battery Power'\n")),
            (true, None)
        );
        assert_eq!(
            battery_from(answer(0, "Now drawing from 'AC Power'\n")),
            (false, None)
        );
        let (on, why) = battery_from(Err("pmset didn't answer within 10 seconds".into()));
        assert!(!on);
        assert_eq!(
            why.as_deref(),
            Some("pmset didn't answer within 10 seconds")
        );
    }

    #[test]
    fn a_disk_that_cant_be_read_is_not_low() {
        let _g = unknown::testing::lock();
        let _h = home::testenv::home("pre-disk");
        // A root that isn't there: statvfs fails.
        std::env::set_var("CODERHELM_HOME", "/nonexistent/coderhelm-check");
        // No real claude is asked anything in this test.
        std::env::set_var("CODERHELM_CLAUDE_BIN", "/nonexistent/claude");
        assert!(try_disk_free_mb(&home::root()).is_err());
        let p = check(&TeamState::default(), &[]);
        std::env::remove_var("CODERHELM_CLAUDE_BIN");
        assert!(
            !p.readiness.contains(&Readiness::DiskLow),
            "{:?}",
            p.readiness
        );
        assert!(p
            .unchecked
            .iter()
            .any(|u| u.check == Check::DiskSpace && u.reason.contains("the disk didn't say")));
    }

    #[test]
    fn a_claude_that_hangs_is_not_missing_or_signed_out() {
        let _g = unknown::testing::lock();
        let _h = home::testenv::home("pre-cl");
        let stub = home::root().join("claude");
        std::fs::write(&stub, "#!/bin/sh\nexit 7\n").unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&stub, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::env::set_var("CODERHELM_CLAUDE_BIN", &stub);
        let p = check(&TeamState::default(), &[]);
        std::env::remove_var("CODERHELM_CLAUDE_BIN");
        assert!(
            !p.readiness.contains(&Readiness::ClaudeMissing),
            "{:?}",
            p.readiness
        );
        assert!(
            !p.readiness.contains(&Readiness::ClaudeSignedOut),
            "{:?}",
            p.readiness
        );
        let checks: Vec<Check> = p.unchecked.iter().map(|u| u.check).collect();
        assert!(checks.contains(&Check::ClaudeVersion), "{checks:?}");
        assert!(checks.contains(&Check::ClaudeSignIn), "{checks:?}");
    }
}
