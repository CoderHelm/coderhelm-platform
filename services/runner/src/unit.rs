//! The user service that keeps `coderhelm daemon` running: a launchd user
//! agent on macOS, a systemd `--user` unit on Linux. Never a system
//! service, never as root.

use std::path::PathBuf;
use std::process::{Command, Stdio};

use crate::home;

pub const LABEL: &str = "com.coderhelm.runner";

/// The one-off job that reloads the agent for [`heal_at_start`].
pub const HEAL_LABEL: &str = "com.coderhelm.runner.heal";

/// launchctl. A development build takes another from
/// `CODERHELM_LAUNCHCTL` (the tests' stand-in for launchd); a release
/// build always runs `/bin/launchctl`.
pub fn launchctl() -> String {
    if cfg!(debug_assertions) {
        if let Some(p) = std::env::var_os("CODERHELM_LAUNCHCTL").filter(|p| !p.is_empty()) {
            return p.to_string_lossy().to_string();
        }
    }
    "/bin/launchctl".into()
}

pub fn plist_path() -> PathBuf {
    home::user_home()
        .join("Library/LaunchAgents")
        .join(format!("{LABEL}.plist"))
}

pub fn systemd_path() -> PathBuf {
    let base = std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| home::user_home().join(".config"));
    base.join("systemd/user/coderhelm-runner.service")
}

fn xml(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

/// The bundle id of CoderHelm's own app (the notifier), which macOS's
/// "Background Items Added" notice and Login Items name the agent after
/// when the agent names it (`AssociatedBundleIdentifiers`) and both are
/// signed by the same team; otherwise macOS ignores the key.
pub const APP_BUNDLE_ID: &str = "com.coderhelm.notifier";

/// The launchd agent's `ProcessType`. `Interactive`, the one type launchd
/// doesn't hold back: under `Background` and `Standard` macOS runs the
/// daemon, and every git, Claude and test it starts, behind everything a
/// person starts themselves, so on a busy Mac a run took many times as
/// long as the same work in a terminal. The person's "Run Claude at lower
/// priority" switch lowers runs only (`crate::awake`), never the daemon.
/// (`Adaptive` follows XPC traffic, which the daemon has none of, so it
/// would stay throttled.)
pub const PROCESS_TYPE: &str = "Interactive";

/// The lines agents written by earlier versions hold.
const OLD_PROCESS_TYPES: [&str; 2] = [
    "<key>ProcessType</key><string>Background</string>",
    "<key>ProcessType</key><string>Standard</string>",
];

/// The launchd agent: runs the daemon at login, restarts it if it stops,
/// no core dumps. It names CoderHelm's app, so macOS shows "CoderHelm"
/// rather than the binary's name.
pub fn plist(bin: &str, path_env: &str) -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>{LABEL}</string>
  <key>AssociatedBundleIdentifiers</key>
  <array><string>{APP_BUNDLE_ID}</string></array>
  <key>ProgramArguments</key>
  <array><string>{}</string><string>daemon</string></array>
  <key>EnvironmentVariables</key>
  <dict><key>PATH</key><string>{}</string></dict>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
  <key>ThrottleInterval</key><integer>30</integer>
  <key>ProcessType</key><string>{PROCESS_TYPE}</string>
  <key>HardResourceLimits</key><dict><key>Core</key><integer>0</integer></dict>
  <key>SoftResourceLimits</key><dict><key>Core</key><integer>0</integer></dict>
</dict>
</plist>
"#,
        xml(bin),
        xml(path_env)
    )
}

pub fn systemd(bin: &str, path_env: &str) -> String {
    format!(
        "[Unit]\nDescription=CoderHelm runner\nAfter=network-online.target\n\n[Service]\nExecStart={bin} daemon\nEnvironment=PATH={path_env}\nRestart=always\nRestartSec=30\nLimitCORE=0\nNoNewPrivileges=true\n\n[Install]\nWantedBy=default.target\n"
    )
}

/// `systemctl --user import-environment` of the session's bus and display.
pub const IMPORT_ENV: &[&str] = &[
    "--user",
    "import-environment",
    "DBUS_SESSION_BUS_ADDRESS",
    "DISPLAY",
    "WAYLAND_DISPLAY",
    "XDG_RUNTIME_DIR",
];

/// Whether the user's CoderHelm service may be stopped, started or
/// replaced from here. launchd's and systemd's user domains are one per
/// OS user, whatever `HOME` says: a `coderhelm` set up in a throwaway home
/// (a test, a second install) would otherwise stop the person's real one.
/// Refused in a development build or test unless `CODERHELM_ALLOW_REAL_HOME`
/// is `1`; everywhere, refused when the loaded service is another home's.
pub fn may_touch_service() -> Result<(), String> {
    if cfg!(test) {
        // Tests never reach the user's real service.
        return Err("a test reached the user's CoderHelm service".into());
    }
    home::guard_dev("Changing the CoderHelm background item", false)?;
    if cfg!(target_os = "macos") {
        // SAFETY: getuid has no preconditions.
        let uid = unsafe { libc::getuid() };
        let a = crate::unknown::probe_args(&launchctl(), &["print", &format!("gui/{uid}/{LABEL}")])
            .map_err(|why| format!("couldn't check which CoderHelm runs for this user: {why}"))?;
        return service_is_ours(a.code, &a.stdout, &plist_path());
    }
    Ok(())
}

/// `launchctl print`'s answer about the loaded service: none (113), or one
/// whose plist is `ours`. A service loaded from another home's plist is
/// refused.
pub fn service_is_ours(
    code: Option<i32>,
    print: &str,
    ours: &std::path::Path,
) -> Result<(), String> {
    match code {
        Some(113) => Ok(()),
        Some(0) => {
            let loaded = print
                .lines()
                .find_map(|l| l.trim().strip_prefix("path = "))
                .map(str::trim);
            match loaded {
                Some(p) if std::path::Path::new(p) == ours => Ok(()),
                Some(p) => Err(format!(
                    "the CoderHelm running for this user was set up from another home ({p}); this one ({}) leaves it alone",
                    ours.display()
                )),
                None => Err("couldn't tell which home the running CoderHelm belongs to".into()),
            }
        }
        Some(n) => Err(format!(
            "couldn't check which CoderHelm runs for this user (launchctl exited with code {n})"
        )),
        None => Err("couldn't check which CoderHelm runs for this user".into()),
    }
}

/// Runs a launchctl or systemctl command that changes the user's service.
/// A test never gets here, whatever the guards above say.
fn quiet(c: &mut Command) -> bool {
    if cfg!(test) {
        panic!(
            "a test reached the user's service: {:?}",
            c.get_args().collect::<Vec<_>>()
        );
    }
    c.stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

/// Whether the agent written at `text` runs the daemon at background
/// priority (written before 0.1.10), so it has to be written and loaded
/// again.
pub fn plist_is_stale(text: &str) -> bool {
    OLD_PROCESS_TYPES.iter().any(|t| text.contains(t))
}

/// `text` with the daemon at normal priority, everything else as it was.
pub fn plist_healed(text: &str) -> String {
    let now = format!("<key>ProcessType</key><string>{PROCESS_TYPE}</string>");
    OLD_PROCESS_TYPES
        .iter()
        .fold(text.to_string(), |t, old| t.replace(old, &now))
}

/// Writes the launchd agent for `bin` at `p`.
pub fn write_plist(p: &std::path::Path, bin: &str, path_env: &str) -> Result<(), String> {
    if let Some(d) = p.parent() {
        std::fs::create_dir_all(d).map_err(|e| e.to_string())?;
    }
    std::fs::write(p, plist(bin, path_env)).map_err(|e| e.to_string())
}

/// What an update does to the service: load the agent again when the one
/// on disk (`on_disk`, absent: none, or not macOS) is stale, as a restart
/// keeps launchd's loaded copy; otherwise a restart.
#[derive(Debug, PartialEq, Eq)]
pub enum AfterUpdate {
    Reinstall,
    Restart,
}

pub fn after_update(on_disk: Option<&str>) -> AfterUpdate {
    match on_disk {
        Some(t) if plist_is_stale(t) => AfterUpdate::Reinstall,
        _ => AfterUpdate::Restart,
    }
}

/// What to do about an agent of an earlier version when this service could
/// reload it: a reload stops everything the service started, so it waits
/// for a run to end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reload {
    No,
    Now,
    WhenIdle,
}

pub fn reload_when(on_disk: Option<&str>, working: bool) -> Reload {
    match (on_disk.is_some_and(plist_is_stale), working) {
        (false, _) => Reload::No,
        (true, false) => Reload::Now,
        (true, true) => Reload::WhenIdle,
    }
}

/// [`reload_when`] for the agent of this machine.
pub fn reload_due(working: bool) -> Reload {
    reload_when(plist_on_disk().as_deref(), working)
}

/// The agent on disk, when there is one (macOS).
fn plist_on_disk() -> Option<String> {
    if !cfg!(target_os = "macos") {
        return None;
    }
    std::fs::read_to_string(plist_path()).ok()
}

/// After `coderhelm update` (`updated`: a new binary is in place): writes
/// and loads the agent again when it still runs the daemon at background
/// priority, else restarts it when `updated`. True when the agent was
/// written again.
pub fn refresh(bin: &str, updated: bool) -> Result<bool, String> {
    match after_update(plist_on_disk().as_deref()) {
        AfterUpdate::Reinstall => install(bin).map(|()| true),
        AfterUpdate::Restart => {
            if updated {
                restart();
            }
            Ok(false)
        }
    }
}

/// What the heal job runs (`sh -c`), with `$1` the domain, `$2` the
/// agent's label, `$3` its plist, `$4` the file the outcome goes to, `$5`
/// the heal job's own label and `$6` launchctl. It waits until launchd has
/// let the old agent go before loading it again (a bootstrap right after a
/// bootout can fail while launchd still tears the old one down), tries the
/// load again for a while, starts the agent if launchd hasn't, and removes
/// itself last.
pub const HEAL_SCRIPT: &str = r#"L="$6"
sleep 1
"$L" bootout "$1/$2" >/dev/null 2>&1
n=0
while "$L" print "$1/$2" >/dev/null 2>&1; do
  n=$((n+1)); [ "$n" -ge 60 ] && break; sleep 0.5
done
n=0
until "$L" bootstrap "$1" "$3" >/dev/null 2>&1; do
  n=$((n+1))
  if [ "$n" -ge 30 ]; then
    echo "launchd didn't load the agent again" > "$4"
    "$L" bootout "$1/$5" >/dev/null 2>&1
    exit 1
  fi
  sleep 1
done
"$L" kickstart "$1/$2" >/dev/null 2>&1
echo ok > "$4"
"$L" bootout "$1/$5" >/dev/null 2>&1
exit 0
"#;

/// The one-off launchd job that reloads the agent: its own job, so
/// unloading the agent (which stops every process the agent started) never
/// stops the reload halfway, leaving no agent loaded and no daemon.
pub fn heal_plist(domain: &str, agent_plist: &str, outcome: &str, launchctl: &str) -> String {
    let arg = |s: &str| format!("<string>{}</string>", xml(s));
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>{HEAL_LABEL}</string>
  <key>ProgramArguments</key>
  <array>{}{}{}{}{}{}{}{}{}{}</array>
  <key>RunAtLoad</key><true/>
  <key>LaunchOnlyOnce</key><true/>
  <key>ProcessType</key><string>{PROCESS_TYPE}</string>
</dict>
</plist>
"#,
        arg("/bin/sh"),
        arg("-c"),
        arg(HEAL_SCRIPT),
        arg("sh"),
        arg(domain),
        arg(LABEL),
        arg(agent_plist),
        arg(outcome),
        arg(HEAL_LABEL),
        arg(launchctl),
    )
}

/// Where the heal job says how it ended (`ok`, or why not); read and
/// logged by the next daemon.
pub fn heal_outcome_path() -> PathBuf {
    home::state_dir().join("service-heal")
}

/// The last heal's outcome, logged once (`service_healed`, or
/// `service_heal_failed` with why). The daemon the heal starts begins
/// before the job writes it, so while the job's plist is still there it is
/// waited for (a minute at most, off the daemon's thread).
pub fn note_heal_outcome() {
    let job = home::state_dir().join(format!("{HEAL_LABEL}.plist"));
    if !job.exists() && !heal_outcome_path().exists() {
        return;
    }
    std::thread::spawn(move || {
        let p = heal_outcome_path();
        let until = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while !p.exists() && std::time::Instant::now() < until {
            std::thread::sleep(std::time::Duration::from_millis(250));
        }
        let said = std::fs::read_to_string(&p).unwrap_or_default();
        home::remove(&p);
        home::remove(&job);
        match said.trim() {
            "ok" => crate::log::event("service_healed", &[("process_type", PROCESS_TYPE)]),
            "" => crate::log::event(
                "service_heal_failed",
                &[("why", "the reload job never said how it ended")],
            ),
            why => crate::log::event("service_heal_failed", &[("why", why)]),
        }
    });
}

/// At the daemon's start, under an agent written before 0.1.10: writes the
/// agent at normal priority and has launchd load it again. The daemon
/// updates itself and launchd restarts it from its loaded copy, so without
/// this an install would stay at background priority until the next
/// `coderhelm setup` or `coderhelm update`.
///
/// The reload runs as a one-off launchd job of its own ([`heal_plist`]):
/// unloading the agent stops this daemon and everything it started, so a
/// reload started from here (0.1.10 used a child shell) could be stopped
/// with it and leave no agent loaded. True when the reload was handed to
/// launchd: this daemon is about to be stopped and restarted, so it should
/// start nothing meanwhile.
pub fn heal_at_start() -> bool {
    if std::env::var_os("CODERHELM_NO_UNIT").is_some() || cfg!(test) {
        return false;
    }
    let Some(text) = plist_on_disk().filter(|t| plist_is_stale(t)) else {
        return false;
    };
    if let Err(why) = may_touch_service() {
        crate::log::event("service_heal_skipped", &[("why", &why)]);
        return false;
    }
    let p = plist_path();
    if let Err(e) = std::fs::write(&p, plist_healed(&text)) {
        crate::log::event("service_heal_failed", &[("why", &e.to_string())]);
        return false;
    }
    // SAFETY: getuid has no preconditions.
    let uid = unsafe { libc::getuid() };
    let domain = format!("gui/{uid}");
    let job = home::state_dir().join(format!("{HEAL_LABEL}.plist"));
    let outcome = heal_outcome_path();
    home::remove(&outcome);
    let l = launchctl();
    let written = std::fs::write(
        &job,
        heal_plist(
            &domain,
            &p.to_string_lossy(),
            &outcome.to_string_lossy(),
            &l,
        ),
    );
    if let Err(e) = written {
        crate::log::event("service_heal_failed", &[("why", &e.to_string())]);
        return false;
    }
    // A heal job an earlier start left loaded goes first.
    quiet(Command::new(&l).args(["bootout", &format!("{domain}/{HEAL_LABEL}")]));
    if !quiet(Command::new(&l).args(["bootstrap", &domain]).arg(&job)) {
        crate::log::event(
            "service_heal_failed",
            &[("why", "launchd didn't take the reload job")],
        );
        return false;
    }
    crate::log::event("service_heal", &[("process_type", PROCESS_TYPE)]);
    true
}

/// Installs and starts the unit for `bin`.
pub fn install(bin: &str) -> Result<(), String> {
    may_touch_service()?;
    let path_env = std::env::var("PATH").unwrap_or_else(|_| "/usr/local/bin:/usr/bin:/bin".into());
    if cfg!(target_os = "macos") {
        let p = plist_path();
        write_plist(&p, bin, &path_env)?;
        // SAFETY: getuid has no preconditions.
        let uid = unsafe { libc::getuid() };
        let domain = format!("gui/{uid}");
        quiet(Command::new(launchctl()).args(["bootout", &format!("{domain}/{LABEL}")]));
        if !quiet(
            Command::new(launchctl())
                .args(["bootstrap", &domain])
                .arg(&p),
        ) {
            return Err("launchctl couldn't start the CoderHelm agent".into());
        }
        Ok(())
    } else {
        let p = systemd_path();
        if let Some(d) = p.parent() {
            std::fs::create_dir_all(d).map_err(|e| e.to_string())?;
        }
        std::fs::write(&p, systemd(bin, &path_env)).map_err(|e| e.to_string())?;
        // The desktop session's bus and display, so notify-send in the
        // unit reaches the person's screen.
        quiet(Command::new("systemctl").args(IMPORT_ENV));
        quiet(Command::new("systemctl").args(["--user", "daemon-reload"]));
        if !quiet(Command::new("systemctl").args([
            "--user",
            "enable",
            "--now",
            "coderhelm-runner.service",
        ])) {
            return Err("systemctl --user couldn't start the CoderHelm unit".into());
        }
        Ok(())
    }
}

/// Restarts the unit (after an update), only when it is this home's.
pub fn restart() {
    if let Err(why) = may_touch_service() {
        eprintln!("Not restarting the background item: {why}.");
        return;
    }
    if cfg!(target_os = "macos") {
        // SAFETY: getuid has no preconditions.
        let uid = unsafe { libc::getuid() };
        quiet(Command::new(launchctl()).args(["kickstart", "-k", &format!("gui/{uid}/{LABEL}")]));
    } else {
        quiet(Command::new("systemctl").args(["--user", "restart", "coderhelm-runner.service"]));
    }
}

/// Starts the unit [`stop`] stopped, when this home has one.
pub fn start() {
    if std::env::var_os("CODERHELM_NO_UNIT").is_some() || may_touch_service().is_err() {
        return;
    }
    if cfg!(target_os = "macos") {
        let p = plist_path();
        if p.exists() {
            // SAFETY: getuid has no preconditions.
            let uid = unsafe { libc::getuid() };
            let domain = format!("gui/{uid}");
            quiet(
                Command::new(launchctl())
                    .args(["bootstrap", &domain])
                    .arg(&p),
            );
        }
    } else if systemd_path().exists() {
        quiet(Command::new("systemctl").args(["--user", "start", "coderhelm-runner.service"]));
    }
}

/// Stops the unit until the next [`start`] or [`install`], only when it is this home's.
pub fn stop() {
    if std::env::var_os("CODERHELM_NO_UNIT").is_some() || may_touch_service().is_err() {
        return;
    }
    if cfg!(target_os = "macos") {
        // SAFETY: getuid has no preconditions.
        let uid = unsafe { libc::getuid() };
        quiet(Command::new(launchctl()).args(["bootout", &format!("gui/{uid}/{LABEL}")]));
    } else {
        quiet(Command::new("systemctl").args(["--user", "stop", "coderhelm-runner.service"]));
    }
}

/// Stops and removes the unit (not with `CODERHELM_NO_UNIT`, as tests run
/// it beside a real runner).
pub fn uninstall() {
    if std::env::var_os("CODERHELM_NO_UNIT").is_some() {
        return;
    }
    if let Err(why) = may_touch_service() {
        eprintln!("Not removing the background item: {why}.");
        return;
    }
    if cfg!(target_os = "macos") {
        // SAFETY: getuid has no preconditions.
        let uid = unsafe { libc::getuid() };
        quiet(Command::new(launchctl()).args(["bootout", &format!("gui/{uid}/{LABEL}")]));
        home::remove(&plist_path());
    } else {
        quiet(Command::new("systemctl").args([
            "--user",
            "disable",
            "--now",
            "coderhelm-runner.service",
        ]));
        home::remove(&systemd_path());
        quiet(Command::new("systemctl").args(["--user", "daemon-reload"]));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn units_run_the_daemon_without_core_dumps() {
        let p = plist("/Users/priya/.local/bin/coderhelm", "/usr/bin:/bin");
        assert!(p.contains("<string>daemon</string>"));
        assert!(p.contains("<key>Core</key><integer>0</integer>"));
        assert!(p.contains(LABEL));
        assert!(
            p.contains("<key>AssociatedBundleIdentifiers</key>\n  <array><string>com.coderhelm.notifier</string></array>"),
            "{p}"
        );
        // A well-formed property list, as launchd reads it.
        if std::path::Path::new("/usr/bin/plutil").exists() {
            let f = std::env::temp_dir().join(format!("chunit-{}.plist", std::process::id()));
            std::fs::write(&f, &p).unwrap();
            let ok = Command::new("/usr/bin/plutil")
                .arg("-lint")
                .arg(&f)
                .stdout(Stdio::null())
                .status()
                .unwrap()
                .success();
            let _ = std::fs::remove_file(&f);
            assert!(ok, "{p}");
        }
        let s = systemd("/home/priya/.local/bin/coderhelm", "/usr/bin");
        assert!(s.contains("ExecStart=/home/priya/.local/bin/coderhelm daemon"));
        assert!(s.contains("LimitCORE=0"));
        assert!(
            IMPORT_ENV.contains(&"DBUS_SESSION_BUS_ADDRESS")
                && IMPORT_ENV.contains(&"WAYLAND_DISPLAY")
        );
        assert_eq!(xml("a<b&"), "a&lt;b&amp;");
    }

    #[test]
    fn the_daemon_runs_at_normal_priority() {
        let p = plist("/Users/priya/.local/bin/coderhelm", "/usr/bin:/bin");
        assert!(
            p.contains("<key>ProcessType</key><string>Interactive</string>"),
            "{p}"
        );
        assert!(!p.contains("Background"), "{p}");
        assert!(!plist_is_stale(&p));
        // Whatever the person's switch says: it lowers runs, not the daemon.
        assert!(!p.contains("Nice") && !p.contains("LowPriorityIO"), "{p}");
    }

    #[test]
    fn a_reload_waits_for_the_run_that_goes_on() {
        let new = plist("/Users/priya/.local/bin/coderhelm", "/usr/bin:/bin");
        for was in ["<string>Background</string>", "<string>Standard</string>"] {
            let old = new.replace("<string>Interactive</string>", was);
            assert_eq!(reload_when(Some(&old), true), Reload::WhenIdle);
            assert_eq!(reload_when(Some(&old), false), Reload::Now);
        }
        for working in [true, false] {
            assert_eq!(reload_when(Some(&new), working), Reload::No);
            assert_eq!(reload_when(None, working), Reload::No);
        }
    }

    #[test]
    fn an_update_writes_an_old_agent_again() {
        let new = plist("/Users/priya/.local/bin/coderhelm", "/usr/bin:/bin");
        for was in ["<string>Background</string>", "<string>Standard</string>"] {
            let old = new.replace("<string>Interactive</string>", was);
            assert!(plist_is_stale(&old));
            assert_eq!(plist_healed(&old), new);
        }
        let old = new.replace(
            "<string>Interactive</string>",
            "<string>Background</string>",
        );
        assert_eq!(after_update(Some(&old)), AfterUpdate::Reinstall);
        assert_eq!(after_update(Some(&new)), AfterUpdate::Restart);
        assert_eq!(after_update(None), AfterUpdate::Restart);
        // The daemon's own heal changes that one line only.
        assert_eq!(plist_healed(&old), new);
        assert_eq!(plist_healed(&new), new);

        // What install writes: the old agent on disk becomes the new one.
        let h = home::testenv::home("unitw");
        let f = h
            .dir
            .join("Library/LaunchAgents")
            .join(format!("{LABEL}.plist"));
        std::fs::create_dir_all(f.parent().unwrap()).unwrap();
        std::fs::write(&f, &old).unwrap();
        write_plist(&f, "/Users/priya/.local/bin/coderhelm", "/usr/bin:/bin").unwrap();
        let on_disk = std::fs::read_to_string(&f).unwrap();
        assert_eq!(on_disk, new);
        assert_eq!(after_update(Some(&on_disk)), AfterUpdate::Restart);
    }

    #[test]
    fn another_homes_service_is_left_alone() {
        let ours = std::path::Path::new("/tmp/h1/Library/LaunchAgents/com.coderhelm.runner.plist");
        assert!(service_is_ours(Some(113), "", ours).is_ok());
        let print = "gui/501/com.coderhelm.runner = {\n\tactive count = 1\n\tpath = /tmp/h1/Library/LaunchAgents/com.coderhelm.runner.plist\n";
        assert!(service_is_ours(Some(0), print, ours).is_ok());
        let real = print.replace("/tmp/h1", "/Users/ana");
        let e = service_is_ours(Some(0), &real, ours).unwrap_err();
        assert!(e.contains("another home"), "{e}");
        assert!(service_is_ours(Some(5), "", ours).is_err());
        assert!(service_is_ours(Some(0), "no path line", ours).is_err());
    }

    #[test]
    fn no_test_reaches_the_users_service() {
        // Not even with CODERHELM_NO_UNIT unset and a home that looks real.
        let e = may_touch_service().unwrap_err();
        assert_eq!(e, "a test reached the user's CoderHelm service");
        let _h = home::testenv::home("unitg");
        std::env::remove_var("CODERHELM_NO_UNIT");
        assert!(install("/nonexistent/coderhelm").is_err());
        // uninstall and restart return without running launchctl.
        uninstall();
        restart();
    }
}
