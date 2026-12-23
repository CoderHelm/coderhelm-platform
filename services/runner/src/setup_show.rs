//! What `coderhelm setup` shows as it goes: each step in the foreground,
//! in plain words, from the first check to the last line. Nothing starts
//! in the background without setup saying what it is, how to stop it, and
//! showing that it came up.

use runner_api::{Os, Readiness};

use crate::daemon::Status;
use crate::preflight::{self, Picture};
use crate::style::{self, Line, Paint, Tone};

/// A step's heading.
pub fn step(title: &str) -> String {
    format!("\n== {title}")
}

/// Prints one of setup's lines: on a terminal in the runner's look (a
/// heading, a tick, a cross), elsewhere as it is.
pub fn say(line: &str) {
    let p = Paint::stdout();
    if !p.attrs {
        println!("{line}");
        return;
    }
    style::print(&dressed(line, style::columns(100), &p), &p);
}

fn dressed(line: &str, w: usize, p: &Paint) -> Vec<Line> {
    if let Some(t) = line.strip_prefix("\n== ") {
        return vec![Line::new(), Line::new().bold(t)];
    }
    let (tone, mark, rest) = match (line.strip_prefix("  ok   "), line.strip_prefix("  no   ")) {
        (Some(t), _) => (Tone::Good, p.sym("✓", "+"), t),
        (_, Some(t)) => (Tone::Bad, p.sym("✗", "x"), t),
        _ => return vec![Line::new().text(line)],
    };
    style::wrap(rest, w.saturating_sub(5).max(20))
        .into_iter()
        .enumerate()
        .map(|(i, t)| {
            if i == 0 {
                Line::new().text("  ").tone(tone, mark).text(" ").text(t)
            } else {
                Line::new().text("    ").text(t)
            }
        })
        .collect()
}

fn ok(what: &str) -> String {
    format!("  ok   {what}")
}

fn no(code: Readiness) -> String {
    format!("  no   {} Fix: {}", code.line(), preflight::fix_line(code))
}

/// Each check on this machine with its result, one line each, in the
/// order a person would fix them. `repos` is each picked repository and
/// the tool it still needs, if any.
pub fn check_lines(p: &Picture, repos: &[(String, Option<String>)]) -> Vec<String> {
    let has = |c: Readiness| p.readiness.contains(&c);
    let mut out = Vec::new();
    if has(Readiness::RunningAsRoot) {
        out.push(no(Readiness::RunningAsRoot));
    }
    if has(Readiness::ClaudeMissing) {
        out.push(no(Readiness::ClaudeMissing));
    } else {
        let v = p.claude.version.split_whitespace().next().unwrap_or("");
        if has(Readiness::ClaudeTooOld) {
            out.push(no(Readiness::ClaudeTooOld));
        } else {
            out.push(ok(&format!("Claude Code {v} is installed.")));
        }
        if has(Readiness::ClaudeSignedOut) {
            out.push(no(Readiness::ClaudeSignedOut));
        } else if has(Readiness::ClaudePlanNotAllowed) {
            out.push(no(Readiness::ClaudePlanNotAllowed));
        } else {
            out.push(ok("Claude is signed in for CoderHelm runs."));
        }
    }
    if has(Readiness::SandboxUnavailable) {
        out.push(no(Readiness::SandboxUnavailable));
    } else {
        out.push(ok("The sandbox runs use is available."));
    }
    if has(Readiness::DiskLow) {
        out.push(no(Readiness::DiskLow));
    } else {
        out.push(ok(&format!(
            "{} GB free for repo copies.",
            p.disk_free_mb / 1024
        )));
    }
    if has(Readiness::DiskNotEncrypted) {
        out.push(no(Readiness::DiskNotEncrypted));
    }
    for (repo, tool) in repos {
        match tool {
            None => out.push(ok(&format!("{repo} has what it needs here."))),
            Some(t) => out.push(format!("  no   {repo} needs {t} here. Fix: install {t}.")),
        }
    }
    out
}

/// What the background service is, said before it is installed.
pub fn service_lines(os: Os) -> Vec<String> {
    let mut out = vec![
        "Tickets run from a small background service, so they run while this terminal is closed."
            .to_string(),
    ];
    match os {
        Os::Macos => {
            out.push(format!(
                "It is a LaunchAgent named {}: it starts when you log in, runs as you (never as root), and only asks CoderHelm for work.",
                crate::unit::LABEL
            ));
            out.push(
                "macOS will show \"Background Items Added\" for CoderHelm: that's the service that runs your tickets."
                    .to_string(),
            );
        }
        _ => out.push(
            "It is a systemd user service named coderhelm-runner: it starts when you log in, runs as you (never as root), and only asks CoderHelm for work."
                .to_string(),
        ),
    }
    out.push(
        "Stop taking tickets any time: coderhelm pause. Remove the service and everything else: coderhelm uninstall."
            .to_string(),
    );
    out
}

/// The service's process id in `launchctl print` (`pid = 4242`) or
/// `systemctl show -p MainPID` (`MainPID=4242`) output; none while it
/// isn't running.
pub fn pid_in(text: &str) -> Option<u32> {
    text.lines().find_map(|l| {
        let l = l.trim();
        let v = l
            .strip_prefix("pid = ")
            .or_else(|| l.strip_prefix("MainPID="))?;
        v.trim().parse::<u32>().ok().filter(|p| *p > 0)
    })
}

/// The service's process id now, asked of launchd or systemd (a read;
/// nothing is started).
pub fn service_pid() -> Option<u32> {
    if cfg!(target_os = "macos") {
        // SAFETY: getuid has no preconditions.
        let uid = unsafe { libc::getuid() };
        preflight::run_text(
            &crate::unit::launchctl(),
            &["print", &format!("gui/{uid}/{}", crate::unit::LABEL)],
        )
        .and_then(|t| pid_in(&t))
    } else {
        preflight::run_text(
            "systemctl",
            &[
                "--user",
                "show",
                "-p",
                "MainPID",
                "coderhelm-runner.service",
            ],
        )
        .and_then(|t| pid_in(&t))
    }
}

/// The last line of setup: whether tickets run here now, and the one fix
/// when they don't, in the words Your machine shows (the server's verdict
/// from the service's first report). `service` is false when setup
/// installed no service.
pub fn final_line(status: Option<&Status>, service: bool, mac: &str) -> String {
    if !service {
        return format!(
            "Not running tickets yet: no background service was installed on this {mac} (CODERHELM_NO_UNIT is set). Fix: run coderhelm setup without it"
        );
    }
    let Some(s) = status else {
        return "Not running tickets yet: the service hasn't reported to CoderHelm. Check again in a minute: coderhelm status".to_string();
    };
    let v = crate::follow::machine_verdict(Some(s), chrono::Utc::now().timestamp());
    match crate::cli::fix_words(&v) {
        Some(f) => format!("{} {f}", v.headline),
        None => v.headline,
    }
}

/// Said where setup ends.
pub const WATCH_LINE: &str =
    "See tickets as they run: coderhelm watch (press q to leave; CoderHelm keeps running in the background).";

#[cfg(test)]
mod tests {
    use super::*;

    fn status(readiness: Vec<Readiness>) -> Status {
        Status {
            at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            machine: "Priya's MacBook".into(),
            team: "Larkspur".into(),
            readiness,
            repos: Vec::new(),
            paused: false,
            team_paused: false,
            runs: Vec::new(),
            connected: true,
            ..Default::default()
        }
    }

    #[test]
    fn every_check_has_a_line_with_its_result() {
        let p = Picture {
            claude: runner_api::poll::ClaudeInfo {
                version: "2.1.400 (Claude Code)".into(),
                ..Default::default()
            },
            readiness: vec![Readiness::ClaudeSignedOut],
            repos: Vec::new(),
            disk_free_mb: 300 * 1024,
            toolchain: Vec::new(),
            on_battery: false,
            unchecked: Vec::new(),
        };
        let l = check_lines(
            &p,
            &[
                ("larkspur/checkout".into(), None),
                ("larkspur/api".into(), Some("go".into())),
            ],
        );
        let t = l.join("\n");
        assert!(t.contains("ok   Claude Code 2.1.400 is installed."), "{t}");
        assert!(
            t.contains("no   Claude is signed out for CoderHelm runs. Fix: coderhelm claude-login"),
            "{t}"
        );
        assert!(t.contains("ok   The sandbox"), "{t}");
        assert!(t.contains("ok   300 GB free"), "{t}");
        assert!(
            t.contains("ok   larkspur/checkout has what it needs here."),
            "{t}"
        );
        assert!(
            t.contains("no   larkspur/api needs go here. Fix: install go."),
            "{t}"
        );
        assert_eq!(l.len(), 6, "{t}");
    }

    #[test]
    fn the_service_is_named_with_how_to_stop_it_before_it_is_installed() {
        let t = service_lines(Os::Macos).join("\n");
        assert!(t.contains("com.coderhelm.runner"), "{t}");
        assert!(t.contains("Background Items Added"), "{t}");
        assert!(t.contains("coderhelm pause"), "{t}");
        assert!(t.contains("coderhelm uninstall"), "{t}");
        let l = service_lines(Os::Linux).join("\n");
        assert!(
            l.contains("coderhelm-runner") && !l.contains("Background Items"),
            "{l}"
        );
    }

    #[test]
    fn the_pid_is_read_from_launchd_and_systemd() {
        let launchd = "gui/501/com.coderhelm.runner = {\n\tactive count = 1\n\tstate = running\n\tpid = 4242\n}";
        assert_eq!(pid_in(launchd), Some(4242));
        assert_eq!(pid_in("MainPID=977\n"), Some(977));
        assert_eq!(pid_in("MainPID=0\n"), None);
        assert_eq!(pid_in("state = waiting\n"), None);
    }

    #[test]
    fn the_last_line_never_says_ready_when_it_isnt() {
        let mac = "Mac";
        let ready = final_line(Some(&status(Vec::new())), true, mac);
        assert!(ready.starts_with("Ready: tickets run on this "), "{ready}");
        let not = final_line(Some(&status(vec![Readiness::ClaudeSignedOut])), true, mac);
        assert!(
            not.starts_with("Not running tickets: Claude is signed out"),
            "{not}"
        );
        assert!(not.contains("Run: coderhelm claude-login"), "{not}");
        assert!(final_line(None, true, mac).starts_with("Not running tickets yet"));
        assert!(final_line(None, false, mac).starts_with("Not running tickets yet"));
        let mut paused = status(Vec::new());
        paused.paused = true;
        assert!(final_line(Some(&paused), true, mac).contains("coderhelm resume"));
        let mut off = status(Vec::new());
        off.connected = false;
        assert!(final_line(Some(&off), true, mac).contains("isn't connected"));
        for l in [
            final_line(None, true, mac),
            final_line(Some(&paused), true, mac),
            final_line(Some(&off), true, mac),
        ] {
            assert!(!l.contains("Ready"), "{l}");
        }
    }
}
