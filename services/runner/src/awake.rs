//! Living alongside the person: the machine stays awake while a run goes
//! (on power), and, when the person turns on "Run Claude at lower
//! priority" (off by default), Claude works a little behind their own apps.
//!
//! - macOS: `caffeinate -s -w <daemon pid>` holds a "prevent system sleep"
//!   assertion, which macOS honours only on AC power, and lets go by itself
//!   if the daemon stops. A closed lid still sleeps a MacBook without an
//!   external display (only root's `pmset disablesleep` changes that, and
//!   the runner never asks for root); the run picks up after the wake.
//! - Linux: `systemd-inhibit --what=idle:sleep` around a small wait on the
//!   daemon's pid, when systemd is there.
//! - Priority: runs start at the daemon's own, normal priority. With the
//!   switch on, Claude's process starts at `nice` 5, and every command it
//!   runs inherits it: a modest step down, never macOS's background
//!   priority, which throttled runs and the checks they make.

use std::os::unix::process::CommandExt;
use std::process::{Child, Command, Stdio};

/// The nice value Claude and its commands run at.
pub const NICE: i32 = 5;

/// Starts `cmd` at a lower priority when `on`. Every child it starts
/// inherits the value.
pub fn lower_priority(cmd: &mut Command, on: bool) {
    if !on {
        return;
    }
    // SAFETY: `setpriority` is async-signal-safe and touches only the new
    // process; a failure leaves the default priority.
    unsafe {
        cmd.pre_exec(|| {
            libc::setpriority(libc::PRIO_PROCESS as _, 0, NICE);
            Ok(())
        });
    }
}

/// The command that keeps this machine awake while `pid` lives, if the
/// machine has one.
pub fn keep_awake_command(pid: u32) -> Option<Command> {
    if cfg!(target_os = "macos") {
        let p = std::path::Path::new("/usr/bin/caffeinate");
        if !p.is_file() {
            return None;
        }
        let mut c = Command::new(p);
        // -s: no system sleep while on AC power; -w: let go when the
        // daemon goes.
        c.args(["-s", "-w", &pid.to_string()]);
        return Some(c);
    }
    let inhibit = crate::keystore::which("systemd-inhibit")?;
    let mut c = Command::new(inhibit);
    c.args([
        "--what=idle:sleep",
        "--who=CoderHelm",
        "--why=A CoderHelm run is going",
        "--mode=block",
        "/bin/sh",
        "-c",
        &format!("while kill -0 {pid} 2>/dev/null; do sleep 20; done"),
    ]);
    Some(c)
}

/// Holds the keep-awake process while runs go.
#[derive(Default)]
pub struct Awake {
    child: Option<Child>,
}

impl Awake {
    /// Holds or lets go: `want` is "a run is going and the person keeps
    /// the machine awake".
    pub fn hold(&mut self, want: bool) {
        if let Some(c) = self.child.as_mut() {
            if !matches!(c.try_wait(), Ok(None)) {
                self.child = None;
            }
        }
        match (want, self.child.is_some()) {
            (true, false) => {
                self.child = keep_awake_command(std::process::id()).and_then(|mut c| {
                    c.stdin(Stdio::null())
                        .stdout(Stdio::null())
                        .stderr(Stdio::null())
                        .spawn()
                        .ok()
                });
                if self.child.is_some() {
                    crate::log::event("keep_awake", &[("on", "yes")]);
                }
            }
            (false, true) => self.release(),
            _ => {}
        }
    }

    pub fn holding(&self) -> bool {
        self.child.is_some()
    }

    fn release(&mut self) {
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
            crate::log::event("keep_awake", &[("on", "no")]);
        }
    }
}

impl Drop for Awake {
    fn drop(&mut self) {
        self.release();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lower_priority_reaches_the_child_and_its_commands() {
        let mut c = Command::new("/bin/sh");
        // The child's own nice value, and one of a command it starts.
        c.args(["-c", "ps -o nice= -p $$; sh -c 'ps -o nice= -p $$'"]);
        lower_priority(&mut c, true);
        let out = c.output().unwrap();
        let text = String::from_utf8_lossy(&out.stdout);
        let vals: Vec<i32> = text
            .split_whitespace()
            .filter_map(|w| w.parse().ok())
            .collect();
        assert_eq!(vals.len(), 2, "{text}");
        // SAFETY: getpriority has no preconditions.
        let base = unsafe { libc::getpriority(libc::PRIO_PROCESS as _, 0) };
        // `nice` 5 itself; a process already further down stays there.
        let want = base.max(NICE);
        assert!(vals.iter().all(|v| *v == want), "{vals:?}");

        let mut plain = Command::new("/bin/sh");
        plain.args(["-c", "ps -o nice= -p $$"]);
        lower_priority(&mut plain, false);
        let out = plain.output().unwrap();
        let v: i32 = String::from_utf8_lossy(&out.stdout).trim().parse().unwrap();
        // Off: the child keeps this process's own priority.
        // SAFETY: getpriority has no preconditions.
        let own = unsafe { libc::getpriority(libc::PRIO_PROCESS as _, 0) };
        assert_eq!(v, own);
    }

    #[test]
    fn the_keep_awake_command_follows_the_daemon() {
        if let Some(c) = keep_awake_command(4242) {
            let args: Vec<String> = c
                .get_args()
                .map(|a| a.to_string_lossy().to_string())
                .collect();
            if cfg!(target_os = "macos") {
                assert_eq!(args, vec!["-s", "-w", "4242"]);
            } else {
                assert!(args.iter().any(|a| a.contains("kill -0 4242")));
                assert!(args.contains(&"--what=idle:sleep".to_string()));
            }
        }
    }

    #[test]
    fn holding_and_letting_go() {
        let mut a = Awake::default();
        a.hold(false);
        assert!(!a.holding());
        if keep_awake_command(std::process::id()).is_some() {
            a.hold(true);
            assert!(a.holding());
            a.hold(true);
            assert!(a.holding());
            a.hold(false);
            assert!(!a.holding());
        }
    }
}
