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

fn quiet(c: &mut Command) -> bool {
    c.stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

/// Installs and starts the unit for `bin`.
pub fn install(bin: &str) -> Result<(), String> {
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

/// Restarts the unit (after an update).
pub fn restart() {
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
}
