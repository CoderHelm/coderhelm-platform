//! Whether this machine can take a run, as readiness codes: at startup,
//! every 10 minutes, and before every claim.

use std::path::Path;
use std::process::{Command, Stdio};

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

/// What a probe did: its exit code (None when a signal ended it), its
/// stdout and stderr.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProbeOut {
    pub code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
}

/// A probe run to its end, or the reason it didn't (couldn't start, or
/// still running after `limit` and killed). Unlike [`run_text`], a non-zero
/// exit is an answer here, not a failure.
pub fn run_probe(cmd: &str, args: &[&str], limit: std::time::Duration) -> Result<ProbeOut, String> {
    use std::io::Read;
    let started = std::time::Instant::now();
    let spawn = || {
        Command::new(cmd)
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
    };
    // A file another process still has open for writing (an update in
    // progress) can't start for a moment (ETXTBSY): one more try.
    let mut child = match spawn() {
        Err(e) if e.raw_os_error() == Some(libc::ETXTBSY) => {
            std::thread::sleep(std::time::Duration::from_millis(200));
            spawn()
        }
        r => r,
    }
    .map_err(|e| format!("{cmd} couldn't start: {e}"))?;
    let mut out = child.stdout.take().ok_or("no stdout")?;
    let mut err = child.stderr.take().ok_or("no stderr")?;
    let out_t = std::thread::spawn(move || {
        let mut s = String::new();
        let _ = out.read_to_string(&mut s);
        s
    });
    let err_t = std::thread::spawn(move || {
        let mut s = String::new();
        let _ = err.read_to_string(&mut s);
        s
    });
    let until = started + limit;
    let status = loop {
        match child.try_wait() {
            Ok(Some(st)) => break st,
            Ok(None) if std::time::Instant::now() < until => {
                std::thread::sleep(std::time::Duration::from_millis(50))
            }
            Ok(None) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!(
                    "{cmd} {} didn't answer within {} seconds",
                    args.join(" "),
                    limit.as_secs()
                ));
            }
            Err(e) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!("{cmd} couldn't be waited on: {e}"));
            }
        }
    };
    Ok(ProbeOut {
        code: status.code(),
        stdout: out_t.join().unwrap_or_default(),
        stderr: err_t.join().unwrap_or_default(),
    })
}

/// Whether the disk is encrypted, as this machine can tell.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Encryption {
    On,
    Off,
    /// The checks couldn't say; the reason, in words.
    Unknown(String),
}

/// How long a disk encryption check may take. `fdesetup` asks a system
/// service; a runner started by an agent written before 0.1.10 runs at
/// background priority, where on a busy machine that answer takes many
/// seconds.
pub const ENCRYPTION_PROBE_LIMIT: std::time::Duration = std::time::Duration::from_secs(300);

/// `fdesetup isactive`: exit 0 and `true` when FileVault is on, exit 1 and
/// `false` when off (fdesetup(8)); anything else says nothing.
pub fn read_fdesetup_isactive(r: &Result<ProbeOut, String>) -> Encryption {
    match r {
        Err(e) => Encryption::Unknown(e.clone()),
        Ok(p) => match (p.code, p.stdout.trim()) {
            (Some(0), "true") => Encryption::On,
            (Some(1), "false") => Encryption::Off,
            (code, out) => Encryption::Unknown(format!(
                "fdesetup isactive {} said {:?}{}",
                code.map_or("was stopped by a signal".to_string(), |c| format!(
                    "exited {c} and"
                )),
                out,
                if p.stderr.trim().is_empty() {
                    String::new()
                } else {
                    format!(" ({})", p.stderr.trim())
                }
            )),
        },
    }
}

/// `diskutil info -plist <volume>`: the volume's `FileVault` key (APFS
/// volumes on Apple silicon and Intel; on macOS 10.15 and later the data
/// volume is the one that holds the person's files).
pub fn read_diskutil_info(r: &Result<ProbeOut, String>) -> Encryption {
    let p = match r {
        Err(e) => return Encryption::Unknown(e.clone()),
        Ok(p) if p.code != Some(0) => {
            return Encryption::Unknown(format!(
                "diskutil info exited {:?}: {}",
                p.code,
                p.stderr.trim()
            ))
        }
        Ok(p) => p,
    };
    let Some(at) = p.stdout.find("<key>FileVault</key>") else {
        return Encryption::Unknown("diskutil info doesn't list FileVault for the volume".into());
    };
    let rest = p.stdout[at + "<key>FileVault</key>".len()..].trim_start();
    if rest.starts_with("<true/>") {
        Encryption::On
    } else if rest.starts_with("<false/>") {
        Encryption::Off
    } else {
        Encryption::Unknown("diskutil info's FileVault value isn't true or false".into())
    }
}

/// The two macOS checks in order: `fdesetup isactive`, then (when it
/// can't say) the data volume's own FileVault flag from `diskutil`.
/// Unknown only when both can't say, with both reasons.
pub fn macos_encryption(
    fdesetup: impl FnOnce() -> Result<ProbeOut, String>,
    diskutil: impl FnOnce() -> Result<ProbeOut, String>,
) -> Encryption {
    let first = read_fdesetup_isactive(&fdesetup());
    let Encryption::Unknown(why) = first else {
        return first;
    };
    match read_diskutil_info(&diskutil()) {
        Encryption::Unknown(why2) => Encryption::Unknown(format!("{why}; {why2}")),
        known => known,
    }
}

/// The last answer that wasn't Unknown, for this process: encryption
/// doesn't come and go between two checks, so a check that can't answer
/// (a busy machine) keeps the last one it had and logs why.
static LAST_KNOWN: std::sync::Mutex<Option<bool>> = std::sync::Mutex::new(None);

/// `now` with the last known answer standing in for Unknown.
pub fn settle(now: Encryption, last: &std::sync::Mutex<Option<bool>>) -> Encryption {
    let mut last = last.lock().unwrap_or_else(|e| e.into_inner());
    match now {
        Encryption::On => {
            *last = Some(true);
            Encryption::On
        }
        Encryption::Off => {
            *last = Some(false);
            Encryption::Off
        }
        Encryption::Unknown(why) => match *last {
            Some(true) => Encryption::On,
            Some(false) => Encryption::Off,
            None => Encryption::Unknown(why),
        },
    }
}

/// How long a caller waits for the encryption check. The check itself goes
/// on past this (up to [`ENCRYPTION_PROBE_LIMIT`] a probe), and its answer
/// is kept for the next check: on a machine so busy that a background
/// service barely runs, the answer still arrives.
pub const ENCRYPTION_WAIT: std::time::Duration = std::time::Duration::from_secs(60);

/// A check started and not yet answered (never two at once).
static IN_FLIGHT: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// FileVault on macOS; a LUKS (dm-crypt) root on Linux. A check that
/// can't say is Unknown with its reason, never Off.
pub fn disk_encryption() -> Encryption {
    let now = waited(probe_now, ENCRYPTION_WAIT, &IN_FLIGHT, &LAST_KNOWN);
    record(&now);
    settle(now, &LAST_KNOWN)
}

/// Says how this check went in the shared "couldn't check" list: the
/// reason when it couldn't answer, cleared when it did.
pub fn record(now: &Encryption) {
    match now {
        Encryption::Unknown(why) => {
            crate::log::event("disk_encryption_unknown", &[("why", why)]);
            unknown::set(Check::DiskEncryption, "", Some(why));
        }
        _ => unknown::set(Check::DiskEncryption, "", None),
    }
}

fn probe_now() -> Encryption {
    if cfg!(target_os = "macos") {
        let data = if Path::new("/System/Volumes/Data").exists() {
            "/System/Volumes/Data"
        } else {
            "/"
        };
        macos_check(
            "/usr/bin/fdesetup",
            "/usr/sbin/diskutil",
            data,
            ENCRYPTION_PROBE_LIMIT,
        )
    } else {
        linux_encryption()
    }
}

/// `probe` on its own thread, waited for at most `wait`. When it answers
/// later, its answer goes into `last` for the next check.
pub fn waited(
    probe: fn() -> Encryption,
    wait: std::time::Duration,
    in_flight: &'static std::sync::atomic::AtomicBool,
    last: &'static std::sync::Mutex<Option<bool>>,
) -> Encryption {
    use std::sync::atomic::Ordering;
    if in_flight.swap(true, Ordering::SeqCst) {
        return Encryption::Unknown("the last check hasn't answered yet".into());
    }
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let e = probe();
        settle(e.clone(), last);
        in_flight.store(false, Ordering::SeqCst);
        let _ = tx.send(e);
    });
    rx.recv_timeout(wait).unwrap_or_else(|_| {
        Encryption::Unknown(format!(
            "the check hadn't answered after {} seconds (a busy machine); its answer is kept when it comes",
            wait.as_secs()
        ))
    })
}

/// The macOS check with its tools named (tests stand in for them).
pub fn macos_check(
    fdesetup: &str,
    diskutil: &str,
    volume: &str,
    limit: std::time::Duration,
) -> Encryption {
    macos_encryption(
        || run_probe(fdesetup, &["isactive"], limit),
        || run_probe(diskutil, &["info", "-plist", volume], limit),
    )
}

fn linux_encryption() -> Encryption {
    let Some(src) = run_text("findmnt", &["-no", "SOURCE", "/"]) else {
        return Encryption::Unknown("findmnt couldn't name the root device".into());
    };
    let src = src.trim();
    match run_text("lsblk", &["-s", "-no", "TYPE", src]) {
        None => Encryption::Unknown(format!("lsblk couldn't list {src}")),
        Some(t) if t.lines().any(|l| l.trim() == "crypt") => Encryption::On,
        Some(_) => Encryption::Off,
    }
}

/// The readiness code for a team that requires encryption. Only a check
/// that answered Off makes the machine not ready; one that couldn't answer
/// is "couldn't check" with its reason (`unknown::set` with
/// `Check::DiskEncryption`: the poll, the status file, `coderhelm status`
/// and `fix`), never not encrypted.
pub fn encryption_readiness(e: &Encryption) -> Option<Readiness> {
    match e {
        Encryption::Off => Some(Readiness::DiskNotEncrypted),
        Encryption::On | Encryption::Unknown(_) => None,
    }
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
    // What native UI proof needs (Xcode with a simulator, the Android
    // emulator, Maestro), for "Your Mac" and for where mobile tickets go.
    v.extend(crate::native_proof::probe_cached().lines());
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
    if team.require_disk_encryption {
        if let Some(code) = encryption_readiness(&disk_encryption()) {
            r.push(code);
        }
    } else {
        unknown::set(Check::DiskEncryption, "", None);
    }
    let tools = toolchain();
    // A tool that gave no answer counts as there for a repo's readiness.
    let mut known = tools.clone();
    known.extend(unchecked_tools().into_iter().map(|t| (t, String::new())));
    let native_tools = crate::native_proof::probe_cached();
    let repos = repos
        .iter()
        .map(|repo| {
            let clone = home::clone_dir(repo);
            // The native app the repository holds, and what of it this Mac
            // can prove: mobile tickets go to a Mac that can.
            let app = clone
                .join(".git")
                .exists()
                .then(|| crate::native_proof::detect_in(&clone))
                .flatten();
            let native = app
                .as_ref()
                .map(|a| a.platforms.clone())
                .unwrap_or_default();
            let proves = app
                .as_ref()
                .map(|a| native_tools.proves(a))
                .unwrap_or_default();
            match repo_tool_missing(&clone, &known) {
                Some(tool) => RepoReadiness {
                    repo: repo.clone(),
                    ready: false,
                    code: Some(Readiness::ToolchainMissing),
                    tool,
                    native,
                    proves,
                },
                None => RepoReadiness {
                    repo: repo.clone(),
                    ready: true,
                    code: None,
                    tool: String::new(),
                    native,
                    proves,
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

    fn out(code: i32, stdout: &str) -> Result<ProbeOut, String> {
        Ok(ProbeOut {
            code: Some(code),
            stdout: stdout.into(),
            stderr: String::new(),
        })
    }

    const PLIST_ON: &str = "<plist><dict><key>Encryption</key><true/>\n\t<key>FileVault</key>\n\t<true/></dict></plist>";
    const PLIST_OFF: &str = "<plist><dict><key>FileVault</key><false/></dict></plist>";

    #[test]
    fn fdesetup_isactive_on_off_and_anything_else_unknown() {
        assert_eq!(read_fdesetup_isactive(&out(0, "true\n")), Encryption::On);
        assert_eq!(read_fdesetup_isactive(&out(1, "false\n")), Encryption::Off);
        assert!(matches!(
            read_fdesetup_isactive(&out(2, "")),
            Encryption::Unknown(w) if w.contains("exited 2")
        ));
        assert!(matches!(
            read_fdesetup_isactive(&Err("fdesetup isactive didn't answer within 60 seconds".into())),
            Encryption::Unknown(w) if w.contains("didn't answer")
        ));
    }

    #[test]
    fn diskutil_reads_the_volumes_filevault_key() {
        assert_eq!(read_diskutil_info(&out(0, PLIST_ON)), Encryption::On);
        assert_eq!(read_diskutil_info(&out(0, PLIST_OFF)), Encryption::Off);
        assert!(matches!(
            read_diskutil_info(&out(0, "<plist><dict></dict></plist>")),
            Encryption::Unknown(_)
        ));
        assert!(matches!(
            read_diskutil_info(&out(1, "")),
            Encryption::Unknown(_)
        ));
    }

    #[test]
    fn diskutil_answers_when_fdesetup_cant_and_unknown_keeps_both_reasons() {
        // fdesetup's own answer wins; diskutil isn't asked.
        assert_eq!(
            macos_encryption(|| out(0, "true"), || panic!("not asked")),
            Encryption::On
        );
        assert_eq!(
            macos_encryption(|| out(1, "false"), || panic!("not asked")),
            Encryption::Off
        );
        // fdesetup too slow for a background service: the data volume says.
        assert_eq!(
            macos_encryption(|| Err("fdesetup timed out".into()), || out(0, PLIST_ON)),
            Encryption::On
        );
        match macos_encryption(
            || Err("fdesetup timed out".into()),
            || Err("diskutil timed out".into()),
        ) {
            Encryption::Unknown(w) => {
                assert!(w.contains("fdesetup timed out") && w.contains("diskutil timed out"))
            }
            e => panic!("{e:?}"),
        }
    }

    #[test]
    fn unknown_is_never_reported_as_not_encrypted() {
        assert_eq!(encryption_readiness(&Encryption::On), None);
        assert_eq!(
            encryption_readiness(&Encryption::Off),
            Some(Readiness::DiskNotEncrypted)
        );
        assert_eq!(encryption_readiness(&Encryption::Unknown("x".into())), None);
    }

    #[test]
    fn a_check_that_cant_answer_keeps_the_last_answer() {
        let last = std::sync::Mutex::new(None);
        assert!(matches!(
            settle(Encryption::Unknown("busy".into()), &last),
            Encryption::Unknown(_)
        ));
        assert_eq!(settle(Encryption::On, &last), Encryption::On);
        assert_eq!(
            settle(Encryption::Unknown("busy".into()), &last),
            Encryption::On
        );
        assert_eq!(settle(Encryption::Off, &last), Encryption::Off);
        assert_eq!(
            settle(Encryption::Unknown("busy".into()), &last),
            Encryption::Off
        );
    }

    /// A stand-in tool: a shell script that waits `secs`, prints `say` and
    /// exits `code`.
    #[cfg(unix)]
    fn tool(dir: &Path, name: &str, secs: u32, say: &str, code: i32) -> String {
        use std::os::unix::fs::PermissionsExt;
        let p = dir.join(name);
        std::fs::write(
            &p,
            format!("#!/bin/sh\nsleep {secs}\nprintf '%s\\n' '{say}'\nexit {code}\n"),
        )
        .unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        p.to_string_lossy().into_owned()
    }

    /// The 0.1.7 cause: under launchd the runner runs at background
    /// priority, and on a busy Mac `fdesetup` took longer than the probe's
    /// 10 seconds; the probe was killed and "couldn't check" became "not
    /// encrypted". A FileVault answer that takes 11 seconds is still On.
    #[cfg(unix)]
    #[test]
    fn a_slow_fdesetup_is_still_an_answer_not_off() {
        let _h = home::testenv::home("fde-slow");
        let d = home::root();
        std::fs::create_dir_all(&d).unwrap();
        let fde = tool(&d, "fdesetup", 11, "true", 0);
        let du = tool(&d, "diskutil", 0, "", 1);
        assert!(ENCRYPTION_PROBE_LIMIT > std::time::Duration::from_secs(11));
        assert_eq!(
            macos_check(&fde, &du, "/", ENCRYPTION_PROBE_LIMIT),
            Encryption::On
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_probe_that_hangs_is_unknown_with_why_and_diskutil_answers() {
        let _h = home::testenv::home("fde-hang");
        let d = home::root();
        std::fs::create_dir_all(&d).unwrap();
        let fde = tool(&d, "fdesetup", 5, "true", 0);
        let du_off = tool(&d, "diskutil-off", 0, PLIST_OFF, 0);
        let lim = std::time::Duration::from_secs(1);
        assert_eq!(macos_check(&fde, &du_off, "/", lim), Encryption::Off);
        let du_bad = tool(&d, "diskutil-bad", 0, "", 3);
        match macos_check(&fde, &du_bad, "/", lim) {
            Encryption::Unknown(w) => assert!(w.contains("didn't answer within 1 seconds"), "{w}"),
            e => panic!("{e:?}"),
        }
        // Off is an exit code, not a failure.
        let off = tool(&d, "fdesetup-off", 0, "false", 1);
        assert_eq!(macos_check(&off, &du_bad, "/", lim), Encryption::Off);
    }

    /// The service's stripped environment (launchd: no PATH from a shell,
    /// no TERM, HOME only): the probe names its tools by full path and
    /// needs nothing from the environment.
    #[cfg(unix)]
    #[test]
    fn the_probe_needs_nothing_from_the_environment() {
        let _h = home::testenv::home("fde-env");
        let d = home::root();
        std::fs::create_dir_all(&d).unwrap();
        let fde = tool(&d, "fdesetup", 0, "true", 0);
        let du = tool(&d, "diskutil", 0, "", 1);
        let r = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "preflight::tests::probe_child", "--nocapture"])
            .env_clear()
            .env("HOME", &d)
            .env("FDE_TOOL", &fde)
            .env("DU_TOOL", &du)
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&r.stdout);
        assert!(text.contains("encryption=On"), "{text}");
    }

    /// Run by the test above in a cleared environment.
    #[cfg(unix)]
    #[test]
    fn probe_child() {
        if let (Ok(f), Ok(d)) = (std::env::var("FDE_TOOL"), std::env::var("DU_TOOL")) {
            let e = macos_check(&f, &d, "/", ENCRYPTION_PROBE_LIMIT);
            println!("encryption={e:?}");
        }
    }

    fn slow_on() -> Encryption {
        std::thread::sleep(std::time::Duration::from_millis(1500));
        Encryption::On
    }

    /// On a machine where the background service barely runs, the check
    /// that outlasts the wait is Unknown (never Off), and its answer is
    /// there for the next check.
    #[test]
    fn a_late_answer_is_kept_for_the_next_check() {
        static FLIGHT: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
        static LAST: std::sync::Mutex<Option<bool>> = std::sync::Mutex::new(None);
        let wait = std::time::Duration::from_millis(200);
        let first = waited(slow_on, wait, &FLIGHT, &LAST);
        assert!(matches!(first, Encryption::Unknown(ref w) if w.contains("hadn't answered")));
        assert!(matches!(
            waited(slow_on, wait, &FLIGHT, &LAST),
            Encryption::Unknown(ref w) if w.contains("hasn't answered yet")
        ));
        std::thread::sleep(std::time::Duration::from_millis(1800));
        assert_eq!(*LAST.lock().unwrap(), Some(true));
        assert_eq!(
            settle(Encryption::Unknown("busy".into()), &LAST),
            Encryption::On
        );
    }

    #[test]
    fn a_check_that_cant_answer_is_in_the_shared_couldnt_check_list() {
        let _l = unknown::testing::lock();
        let _h = home::testenv::home("fde-record");
        record(&Encryption::Unknown(
            "fdesetup didn't answer within 60 seconds".into(),
        ));
        let u = unknown::all();
        assert_eq!(u.len(), 1);
        assert_eq!(u[0].check, Check::DiskEncryption);
        assert!(
            u[0].line().contains("fdesetup didn't answer"),
            "{}",
            u[0].line()
        );
        record(&Encryption::On);
        assert!(unknown::all().is_empty());
    }
}
