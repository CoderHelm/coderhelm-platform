//! The daemon of a new version, started by an agent written before 0.1.10
//! (background priority), writes the agent again and has it reloaded: the
//! reload ends with one daemon running from the new agent, its report
//! fresh within seconds, and nothing for the person to do.
//!
//! launchd is `tests/fake_launchctl` (CODERHELM_LAUNCHCTL, development
//! builds only), in a fresh HOME: it stops every process a job started when
//! the job is unloaded, and keeps an unloaded job for a second, as launchd
//! does. The real launchd, LaunchAgents and home are never touched.

#![cfg(target_os = "macos")]

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const LABEL: &str = "com.coderhelm.runner";

struct Home {
    dir: PathBuf,
}

impl Drop for Home {
    fn drop(&mut self) {
        // Every process the fake launchd started goes, then the folder.
        for f in std::fs::read_dir(self.fake().join("pids"))
            .into_iter()
            .flatten()
            .flatten()
        {
            if let Ok(p) = std::fs::read_to_string(f.path()) {
                let _ = Command::new("/bin/kill").arg("-9").arg(p.trim()).status();
            }
        }
        for pid in daemons(&self.bin()) {
            let _ = Command::new("/bin/kill")
                .arg("-9")
                .arg(pid.to_string())
                .status();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Home {
    fn new(name: &str) -> Home {
        let dir = std::env::temp_dir().join(format!("chheal-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join(".coderhelm/bin")).unwrap();
        std::fs::create_dir_all(dir.join(".coderhelm/state")).unwrap();
        std::fs::create_dir_all(dir.join("Library/LaunchAgents")).unwrap();
        std::fs::create_dir_all(dir.join("fake")).unwrap();
        let dir = std::fs::canonicalize(&dir).unwrap();
        std::fs::copy(
            env!("CARGO_BIN_EXE_coderhelm"),
            dir.join(".coderhelm/bin/coderhelm"),
        )
        .unwrap();
        Home { dir }
    }

    fn bin(&self) -> PathBuf {
        self.dir.join(".coderhelm/bin/coderhelm")
    }
    fn fake(&self) -> PathBuf {
        self.dir.join("fake")
    }
    fn plist(&self) -> PathBuf {
        self.dir.join(format!("Library/LaunchAgents/{LABEL}.plist"))
    }
    fn launchctl(&self) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fake_launchctl")
    }

    /// The fake launchd, with the environment every job it starts gets.
    fn ctl(&self, args: &[&str]) -> std::process::ExitStatus {
        assert_ne!(
            self.dir,
            PathBuf::from(std::env::var_os("HOME").unwrap_or_default()),
            "never the real home"
        );
        Command::new(self.launchctl())
            .args(args)
            .env_clear()
            .env("HOME", &self.dir)
            .env("PATH", "/usr/bin:/bin:/usr/sbin:/sbin")
            .env("TERM", "dumb")
            .env("CODERHELM_HOME", self.dir.join(".coderhelm"))
            .env("CODERHELM_LINK_DIRS", "")
            .env("CODERHELM_KEYSTORE", "file")
            .env("CODERHELM_KEYSTORE_KEY", "heal-test-key")
            .env("CODERHELM_NOTIFY", "off")
            .env("CODERHELM_NO_BROWSER", "1")
            .env("CODERHELM_LAUNCHCTL", self.launchctl())
            .env("FAKE_LAUNCHD", self.fake())
            // No release is reached: a newer one would replace the runner
            // under test.
            .env("https_proxy", "http://127.0.0.1:9")
            .stdin(Stdio::null())
            .status()
            .unwrap()
    }

    fn job_pid(&self, label: &str) -> Option<u32> {
        std::fs::read_to_string(self.fake().join("pids").join(label))
            .ok()
            .and_then(|p| p.trim().parse().ok())
    }

    fn loaded(&self, label: &str) -> bool {
        self.fake().join("jobs").join(label).exists()
    }

    fn calls(&self) -> String {
        std::fs::read_to_string(self.fake().join("calls")).unwrap_or_default()
    }

    fn status_at(&self) -> Option<(String, bool)> {
        let t = std::fs::read_to_string(self.dir.join(".coderhelm/state/status.json")).ok()?;
        let v: serde_json::Value = serde_json::from_str(&t).ok()?;
        Some((
            v["at"].as_str()?.to_string(),
            v["starting"].as_bool().unwrap_or(false),
        ))
    }
}

fn uid() -> String {
    let o = Command::new("/usr/bin/id").arg("-u").output().unwrap();
    String::from_utf8_lossy(&o.stdout).trim().to_string()
}

fn alive(pid: u32) -> bool {
    Command::new("/bin/kill")
        .args(["-0", &pid.to_string()])
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

/// The `coderhelm daemon` processes running `bin`.
fn daemons(bin: &Path) -> Vec<u32> {
    let o = Command::new("/bin/ps")
        .args(["-axo", "pid=,command="])
        .output()
        .unwrap();
    let want = format!("{} daemon", bin.display());
    String::from_utf8_lossy(&o.stdout)
        .lines()
        .filter(|l| {
            l.trim_start()
                .split_once(' ')
                .is_some_and(|(_, c)| c.trim() == want)
        })
        .filter_map(|l| l.split_whitespace().next()?.parse().ok())
        .collect()
}

fn wait_for(limit: Duration, mut ok: impl FnMut() -> bool) -> bool {
    let until = Instant::now() + limit;
    while Instant::now() < until {
        if ok() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    ok()
}

/// The agent as 0.1.9 wrote it: background priority.
fn old_agent(bin: &Path) -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>{LABEL}</string>
  <key>ProgramArguments</key>
  <array><string>{}</string><string>daemon</string></array>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
  <key>ProcessType</key><string>Background</string>
</dict>
</plist>
"#,
        bin.display()
    )
}

#[test]
fn a_new_daemon_under_an_old_agent_ends_as_one_healthy_daemon_with_no_one_acting() {
    let h = Home::new("one");
    std::fs::write(h.plist(), old_agent(&h.bin())).unwrap();
    // The report the daemon before it left, long stale.
    std::fs::write(
        h.dir.join(".coderhelm/state/status.json"),
        r#"{"at":"2026-12-21T09:00:00Z","machine":"Priya's MacBook","team":"Fernway","readiness":[],"repos":[],"paused":false,"team_paused":false,"runs":[],"connected":true}"#,
    )
    .unwrap();

    // launchd starts the new version under the old agent.
    let domain = format!("gui/{}", uid());
    assert!(h
        .ctl(&["bootstrap", &domain, &h.plist().to_string_lossy()])
        .success());
    assert!(wait_for(Duration::from_secs(10), || h
        .job_pid(LABEL)
        .is_some()));
    let first = h.job_pid(LABEL).unwrap();

    // Its report is fresh within seconds, marked as starting.
    assert!(
        wait_for(Duration::from_secs(5), || h.status_at().is_some_and(
            |(at, starting)| at.as_str() > "2026-12-21T09:00:00Z" && starting
        )),
        "no fresh report: {:?}",
        h.status_at()
    );

    // The agent is written at normal priority and reloaded by its own job:
    // the first daemon stopped, a second one runs from the new agent.
    assert!(
        wait_for(Duration::from_secs(30), || h
            .job_pid(LABEL)
            .is_some_and(|p| p != first && alive(p))),
        "no new daemon; launchctl calls:\n{}\nlog:\n{}",
        h.calls(),
        std::fs::read_to_string(h.fake().join("out.log")).unwrap_or_default()
    );
    let second = h.job_pid(LABEL).unwrap();
    assert!(
        wait_for(Duration::from_secs(10), || !alive(first)),
        "the old daemon still runs"
    );
    let agent = std::fs::read_to_string(h.plist()).unwrap();
    assert!(
        agent.contains("<key>ProcessType</key><string>Interactive</string>"),
        "{agent}"
    );
    assert!(h.loaded(LABEL));

    // The reload job removed itself and said how it went.
    assert!(
        wait_for(Duration::from_secs(10), || !h
            .loaded("com.coderhelm.runner.heal")),
        "{}",
        h.calls()
    );
    let calls = h.calls();
    assert!(
        calls.contains(&format!("bootstrap {domain} {}", h.plist().display())),
        "{calls}"
    );

    // One daemon, its report fresh, and the heal logged as done once the
    // new daemon read its outcome.
    assert!(
        wait_for(Duration::from_secs(10), || daemons(&h.bin())
            == vec![second]),
        "daemons: {:?}",
        daemons(&h.bin())
    );
    assert!(wait_for(Duration::from_secs(10), || {
        let logs = std::fs::read_dir(h.dir.join(".coderhelm/logs"))
            .into_iter()
            .flatten()
            .flatten()
            .filter_map(|f| std::fs::read_to_string(f.path()).ok())
            .collect::<String>();
        logs.contains("\"service_healed\"")
    }));
    let (at, _) = h.status_at().unwrap();
    let age = chrono::Utc::now()
        - chrono::DateTime::parse_from_rfc3339(&at)
            .unwrap()
            .with_timezone(&chrono::Utc);
    assert!(age.num_seconds() < 30, "report {at}");

    // The new daemon leaves the healed agent alone: no reload again.
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(h.job_pid(LABEL), Some(second));
    assert_eq!(
        h.calls()
            .matches(&format!("bootout {domain}/{LABEL}\n"))
            .count(),
        1
    );
}

/// A round's Claude that an earlier service left, and that doesn't stop
/// when it is asked to: in a process group of its own, as a round's is.
struct Working(std::process::Child);

impl Working {
    fn start() -> Working {
        use std::os::unix::process::CommandExt;
        Working(
            Command::new("/bin/sh")
                .args(["-c", "trap '' TERM; sleep 300; :"])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .process_group(0)
                .spawn()
                .unwrap(),
        )
    }

    fn end(&mut self) {
        let _ = Command::new("/bin/kill")
            .args(["-9", &format!("-{}", self.0.id())])
            .stderr(Stdio::null())
            .status();
        let _ = self.0.wait();
    }
}

impl Drop for Working {
    fn drop(&mut self) {
        self.end();
    }
}

fn logged(h: &Home) -> String {
    std::fs::read_dir(h.dir.join(".coderhelm/logs"))
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|f| std::fs::read_to_string(f.path()).ok())
        .collect()
}

/// The reload would stop everything the service started, so it waits while
/// a run still works, says so once, and comes by itself when it has ended.
#[test]
fn a_reload_waits_until_the_run_has_ended() {
    let h = Home::new("waits");
    let old = old_agent(&h.bin()).replace("Background", "Standard");
    std::fs::write(h.plist(), &old).unwrap();
    std::fs::write(
        h.dir.join(".coderhelm/config.json"),
        // Nothing listens there: CoderHelm can't be reached.
        r#"{"server":"http://127.0.0.1:9","device_id":"dev_fernway_1","team_id":"TEAM#fernway","team_name":"Fernway","person_name":"Priya","machine_name":"Priya's MacBook"}"#,
    )
    .unwrap();
    let mut run = Working::start();
    let journal = h.dir.join(".coderhelm/state/runs/r1");
    std::fs::create_dir_all(&journal).unwrap();
    std::fs::write(
        journal.join("journal.json"),
        format!(
            r#"{{"run_id":"r1","round":1,"epoch":1,"repo":"fernway/shop","worktree":"{}","pgid":{},"written":{}}}"#,
            h.dir.join("copy").display(),
            run.0.id(),
            chrono::Utc::now().timestamp()
        ),
    )
    .unwrap();

    let domain = format!("gui/{}", uid());
    assert!(h
        .ctl(&["bootstrap", &domain, &h.plist().to_string_lossy()])
        .success());
    assert!(
        wait_for(Duration::from_secs(30), || logged(&h)
            .contains("\"service_heal_waits\"")),
        "{}",
        logged(&h)
    );
    let first = h.job_pid(LABEL).unwrap();
    // It goes on as it is while the run works.
    std::thread::sleep(Duration::from_secs(8));
    assert_eq!(h.job_pid(LABEL), Some(first));
    assert!(alive(first));
    assert_eq!(std::fs::read_to_string(h.plist()).unwrap(), old);
    assert!(!h.calls().contains("bootout"), "{}", h.calls());

    run.end();
    assert!(
        wait_for(Duration::from_secs(120), || h
            .job_pid(LABEL)
            .is_some_and(|p| p != first && alive(p))),
        "no new daemon; launchctl calls:\n{}\nlog:\n{}",
        h.calls(),
        logged(&h)
    );
    assert!(wait_for(Duration::from_secs(10), || !alive(first)));
    let agent = std::fs::read_to_string(h.plist()).unwrap();
    assert!(agent.contains("<string>Interactive</string>"), "{agent}");
    assert_eq!(logged(&h).matches("\"service_heal_waits\"").count(), 1);
}
