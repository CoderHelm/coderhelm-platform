//! The user service that keeps `coderhelm daemon` running: a launchd user
//! agent on macOS, a systemd `--user` unit on Linux. Never a system
//! service, never as root.

use std::path::PathBuf;
use std::process::{Command, Stdio};

use crate::home;

pub const LABEL: &str = "com.coderhelm.runner";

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
  <key>ProcessType</key><string>Background</string>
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
        let a =
            crate::unknown::probe_args("/bin/launchctl", &["print", &format!("gui/{uid}/{LABEL}")])
                .map_err(|why| {
                    format!("couldn't check which CoderHelm runs for this user: {why}")
                })?;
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

/// Installs and starts the unit for `bin`.
pub fn install(bin: &str) -> Result<(), String> {
    may_touch_service()?;
    let path_env = std::env::var("PATH").unwrap_or_else(|_| "/usr/local/bin:/usr/bin:/bin".into());
    if cfg!(target_os = "macos") {
        let p = plist_path();
        if let Some(d) = p.parent() {
            std::fs::create_dir_all(d).map_err(|e| e.to_string())?;
        }
        std::fs::write(&p, plist(bin, &path_env)).map_err(|e| e.to_string())?;
        // SAFETY: getuid has no preconditions.
        let uid = unsafe { libc::getuid() };
        let domain = format!("gui/{uid}");
        quiet(Command::new("/bin/launchctl").args(["bootout", &format!("{domain}/{LABEL}")]));
        if !quiet(
            Command::new("/bin/launchctl")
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
        quiet(Command::new("/bin/launchctl").args([
            "kickstart",
            "-k",
            &format!("gui/{uid}/{LABEL}"),
        ]));
    } else {
        quiet(Command::new("systemctl").args(["--user", "restart", "coderhelm-runner.service"]));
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
        quiet(Command::new("/bin/launchctl").args(["bootout", &format!("gui/{uid}/{LABEL}")]));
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
