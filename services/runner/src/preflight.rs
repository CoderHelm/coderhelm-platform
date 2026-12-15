//! Whether this machine can take a run, as readiness codes: at startup,
//! every 10 minutes, and before every claim.

use std::path::Path;
use std::process::{Command, Stdio};

use runner_api::poll::{ClaudeInfo, RepoReadiness, TeamState};
use runner_api::{AuthKind, Os, Readiness};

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

/// Free space where the runner keeps its clones, in MB.
pub fn disk_free_mb(p: &Path) -> u64 {
    use std::ffi::CString;
    let Ok(c) = CString::new(p.to_string_lossy().as_bytes()) else {
        return 0;
    };
    // SAFETY: statvfs fills the zeroed struct for a valid C string path.
    unsafe {
        let mut s: libc::statvfs = std::mem::zeroed();
        if libc::statvfs(c.as_ptr(), &mut s) != 0 {
            return 0;
        }
        (s.f_bavail as u64).saturating_mul(s.f_frsize as u64) / (1024 * 1024)
    }
}

/// A probe's stdout when it succeeds within 10 seconds (a probe never
/// holds up a poll or setup; one that hangs is killed).
pub fn run_text(cmd: &str, args: &[&str]) -> Option<String> {
    use std::io::Read;
    let mut child = Command::new(cmd)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let mut out = child.stdout.take()?;
    let reader = std::thread::spawn(move || {
        let mut s = String::new();
        let _ = out.read_to_string(&mut s);
        s
    });
    let until = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let status = loop {
        match child.try_wait() {
            Ok(Some(st)) => break st,
            Ok(None) if std::time::Instant::now() < until => {
                std::thread::sleep(std::time::Duration::from_millis(50))
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    };
    let text = reader.join().ok()?;
    status.success().then_some(text)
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

/// The machine runs on battery now.
pub fn on_battery() -> bool {
    if cfg!(target_os = "macos") {
        return run_text("/usr/bin/pmset", &["-g", "batt"])
            .is_some_and(|s| s.contains("'Battery Power'"));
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

/// The sandbox's own needs (sandboxing.md: macOS Seatbelt; Linux and WSL2
/// need bubblewrap and socat). A run whose sandbox still can't start ends
/// with `sandbox_unavailable` (`failIfUnavailable` makes Claude exit).
pub fn sandbox_ok() -> bool {
    if cfg!(target_os = "macos") {
        return Path::new("/usr/bin/sandbox-exec").exists();
    }
    keystore::which("bwrap").is_some() && keystore::which("socat").is_some()
}

/// The versions of the common toolchains, as `(tool, version)`.
pub fn toolchain() -> Vec<(String, String)> {
    let mut v = Vec::new();
    for (tool, args) in [
        ("node", &["--version"][..]),
        ("python3", &["--version"][..]),
        ("go", &["version"][..]),
        ("cargo", &["--version"][..]),
    ] {
        if let Some(out) = run_text(tool, args) {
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

/// What a clone needs that this machine lacks: `(tool)` or `None`.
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
            info.version = claude::version(&bin).unwrap_or_default();
            if info.version.is_empty() {
                r.push(Readiness::ClaudeMissing);
            } else if !runner_api::at_least(&info.version, MIN_CLAUDE)
                || !runner_api::at_least(&info.version, &team.min_claude_version)
            {
                r.push(Readiness::ClaudeTooOld);
            }
            let auth = claude::auth_status(&bin, Some(&home::claude_dir()));
            info.auth = auth.kind;
            if !auth.signed_in {
                r.push(Readiness::ClaudeSignedOut);
            } else if !team.allowed_auth.is_empty() && !team.allowed_auth.contains(&auth.kind) {
                r.push(Readiness::ClaudePlanNotAllowed);
            }
        }
    }
    if !sandbox_ok() {
        r.push(Readiness::SandboxUnavailable);
    }
    let free = disk_free_mb(&home::root());
    if free < MIN_DISK_MB {
        r.push(Readiness::DiskLow);
    }
    if team.require_disk_encryption && !disk_encrypted() {
        r.push(Readiness::DiskNotEncrypted);
    }
    let tools = toolchain();
    let repos = repos
        .iter()
        .map(|repo| {
            let clone = home::clone_dir(repo);
            match repo_tool_missing(&clone, &tools) {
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
    Picture {
        claude: info,
        readiness: r,
        repos,
        disk_free_mb: free,
        toolchain: tools,
        on_battery: on_battery(),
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
}
