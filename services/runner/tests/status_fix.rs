//! `coderhelm status` and `coderhelm fix` say what Your machine says: the
//! server's answer to "can this machine run tickets" from the last poll,
//! first line, same words; `fix` never says "Nothing to fix" while that
//! answer is not ready. Run with the real binary in a fresh HOME.
//!
//! Invented data only: Larkspur, Priya's MacBook.

use std::path::PathBuf;
use std::process::{Command, Output, Stdio};

use runner_api::verdict::{verdict, VerdictInput};
use runner_api::{Os, Readiness};

struct Home(PathBuf);

impl Drop for Home {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

impl Home {
    fn new(name: &str) -> Home {
        let dir =
            std::env::temp_dir().join(format!("coderhelm-status-it-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join(".coderhelm/state")).unwrap();
        std::fs::write(
            dir.join(".coderhelm/config.json"),
            r#"{"server":"https://api.larkspur.example","device_id":"dev-priya","team_name":"Larkspur","machine_name":"Priya's MacBook"}"#,
        )
        .unwrap();
        Home(dir)
    }

    /// The service's last report: `at` seconds ago, with the server's
    /// answer and the team's rules.
    fn status(&self, ago: i64, verdict: &runner_api::verdict::Verdict) {
        let at = (chrono::Utc::now() - chrono::Duration::seconds(ago))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let s = serde_json::json!({
            "at": at,
            "machine": "Priya's MacBook",
            "team": "Larkspur",
            "readiness": [],
            "repos": [],
            "paused": false,
            "team_paused": false,
            "runs": [],
            "connected": true,
            "verdict": verdict,
            "team_state": {
                "local_runs_on": true, "paused": false, "keep_sessions": false,
                "keep_clones": true, "require_disk_encryption": false
            }
        });
        std::fs::write(self.0.join(".coderhelm/state/status.json"), s.to_string()).unwrap();
    }

    fn run(&self, args: &[&str]) -> Output {
        assert_ne!(
            self.0,
            PathBuf::from(std::env::var_os("HOME").unwrap_or_default()),
            "never the real home"
        );
        Command::new(env!("CARGO_BIN_EXE_coderhelm"))
            .args(args)
            .env_clear()
            .env("HOME", &self.0)
            .env("PATH", "/usr/bin:/bin")
            .env("TERM", "dumb")
            .env("CODERHELM_HOME", self.0.join(".coderhelm"))
            .env("CODERHELM_LINK_DIRS", "")
            .env("CODERHELM_KEYSTORE", "file")
            .env("CODERHELM_KEYSTORE_KEY", "status-test-key")
            .env("CODERHELM_NO_UNIT", "1")
            .env("CODERHELM_NOTIFY", "off")
            .env("CODERHELM_NO_BROWSER", "1")
            // A signed-in Claude, so this machine's own checks pass and only
            // the server's answer can say it isn't ready.
            .env(
                "CODERHELM_CLAUDE_BIN",
                concat!(env!("CARGO_MANIFEST_DIR"), "/tests/stub_claude"),
            )
            .stdin(Stdio::null())
            .output()
            .unwrap()
    }
}

fn out(o: &Output) -> String {
    String::from_utf8_lossy(&o.stdout).to_string()
}

fn base() -> VerdictInput<'static> {
    VerdictInput {
        os: Os::Macos,
        local_runs_on: true,
        person_allowed: true,
        github_linked: true,
        online: true,
        ..Default::default()
    }
}

#[test]
fn status_and_fix_lead_with_the_servers_answer() {
    let h = Home::new("notready");
    let codes = [Readiness::DiskNotEncrypted];
    let not_ready = verdict(&VerdictInput {
        readiness: &codes,
        ..base()
    });
    h.status(5, &not_ready);

    let st = out(&h.run(&["status"]));
    let mut lines = st.lines();
    assert_eq!(lines.next(), Some(not_ready.headline.as_str()), "{st}");
    assert_eq!(
        lines.next(),
        Some("Fix: Turn on FileVault in System Settings, Privacy & Security."),
        "{st}"
    );

    let fx = out(&h.run(&["fix"]));
    assert_eq!(fx.lines().next(), Some(not_ready.headline.as_str()), "{fx}");
    assert!(!fx.contains("Nothing to fix"), "{fx}");
}

#[test]
fn a_ready_machine_says_ready_and_a_silent_service_is_named() {
    let h = Home::new("ready");
    let ready = verdict(&base());
    h.status(5, &ready);
    let st = out(&h.run(&["status"]));
    assert_eq!(
        st.lines().next(),
        Some("Ready: tickets run on this Mac."),
        "{st}"
    );

    // The service hasn't reported for ten minutes: it isn't running, whatever
    // its last answer said.
    h.status(600, &ready);
    let st = out(&h.run(&["status"]));
    assert!(
        st.lines().next().is_some_and(
            |l| l.starts_with("Not running tickets: the CoderHelm service isn't running")
        ),
        "{st}"
    );
    let fx = out(&h.run(&["fix"]));
    assert!(!fx.contains("Nothing to fix"), "{fx}");
}

#[test]
fn fix_before_setup_says_to_set_up_first() {
    let h = Home::new("fresh");
    std::fs::remove_file(h.0.join(".coderhelm/config.json")).unwrap();
    let o = h.run(&["fix"]);
    assert_eq!(
        out(&o).lines().next(),
        Some("Not set up. Run: coderhelm setup")
    );
    assert_eq!(o.status.code(), Some(1));
}
