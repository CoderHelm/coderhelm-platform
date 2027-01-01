//! What the small commands say on a machine that isn't set up yet: each
//! one says so, or says what it found, and never claims something it
//! didn't do (that tickets went to the cloud, or that a log is empty by
//! printing nothing at all).
//!
//! The real binary, in a fresh HOME, with no terminal.

use std::path::PathBuf;
use std::process::{Command, Stdio};

struct Ran {
    code: Option<i32>,
    out: String,
}

fn home(name: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("chplain-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).unwrap();
    p
}

fn coderhelm(home: &PathBuf, args: &[&str]) -> Ran {
    let o = Command::new(env!("CARGO_BIN_EXE_coderhelm"))
        .args(args)
        .env_clear()
        .env("HOME", home)
        .env("PATH", "/usr/bin:/bin")
        .env("CODERHELM_NO_UNIT", "1")
        .env("CODERHELM_NOTIFY", "off")
        .env("CODERHELM_LINK_DIRS", "")
        .env("CODERHELM_KEYSTORE", "file")
        .env("CODERHELM_KEYSTORE_KEY", "cli-plain-test-key")
        .stdin(Stdio::null())
        .output()
        .expect("runs");
    Ran {
        code: o.status.code(),
        out: format!(
            "{}{}",
            String::from_utf8_lossy(&o.stdout),
            String::from_utf8_lossy(&o.stderr)
        ),
    }
}

#[test]
fn pause_and_resume_on_a_machine_not_set_up_say_so() {
    let h = home("pause");
    for cmd in ["pause", "resume"] {
        let r = coderhelm(&h, &[cmd]);
        assert_eq!(r.code, Some(1), "{cmd}: {}", r.out);
        assert!(
            r.out.contains("Not set up. Run: coderhelm setup"),
            "{cmd}: {}",
            r.out
        );
        assert!(!r.out.contains("cloud"), "{cmd}: {}", r.out);
    }
    // Nothing was paused for later either.
    assert!(!h.join(".coderhelm/state/paused").exists());
    let _ = std::fs::remove_dir_all(&h);
}

#[test]
fn the_runner_log_says_when_there_is_none_yet() {
    let h = home("logs");
    let r = coderhelm(&h, &["logs"]);
    assert_eq!(r.code, Some(0), "{}", r.out);
    assert!(r.out.contains("No runner log yet."), "{}", r.out);
    let _ = std::fs::remove_dir_all(&h);
}

#[test]
fn doctor_is_the_report_people_type() {
    let h = home("doctor");
    let r = coderhelm(&h, &["doctor", "--save-only"]);
    assert!(!r.out.contains("no command doctor"), "{}", r.out);
    let d = coderhelm(&h, &["diagnose", "--save-only"]);
    assert_eq!(r.code, d.code, "doctor: {}\ndiagnose: {}", r.out, d.out);
    let _ = std::fs::remove_dir_all(&h);
}

#[test]
fn watch_without_a_terminal_prints_lines_and_no_keys() {
    let h = home("watch");
    let mut child = Command::new(env!("CARGO_BIN_EXE_coderhelm"))
        .arg("watch")
        .env_clear()
        .env("HOME", &h)
        .env("PATH", "/usr/bin:/bin")
        .env("CODERHELM_NO_UNIT", "1")
        .env("CODERHELM_NOTIFY", "off")
        .env("CODERHELM_LINK_DIRS", "")
        .env("CODERHELM_KEYSTORE", "file")
        .env("CODERHELM_KEYSTORE_KEY", "cli-plain-test-key")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("runs");
    std::thread::sleep(std::time::Duration::from_secs(3));
    let _ = child.kill();
    let o = child.wait_with_output().unwrap();
    let out = String::from_utf8_lossy(&o.stdout);
    assert!(
        out.contains("Nothing is running. A ticket shows up here as soon as it starts."),
        "{out}"
    );
    // Plain lines: no screen clearing, no key line, nothing picked.
    assert!(!out.contains('\u{1b}'), "{out:?}");
    assert!(!out.contains("look inside"), "{out}");
    // Each line once: nothing repeats while nothing changes.
    assert_eq!(out.matches("Nothing is running").count(), 1, "{out}");
    let _ = std::fs::remove_dir_all(&h);
}

#[test]
fn asking_for_help_never_runs_the_command() {
    let h = home("help");
    for (args, says) in [
        (&["update", "--help"][..], "coderhelm update"),
        (&["update", "-h"][..], "coderhelm update"),
        (&["help", "update"][..], "coderhelm update"),
        (&["uninstall", "--help"][..], "coderhelm uninstall"),
        (
            &["cancel", "FERN-1", "--yes", "--help"][..],
            "coderhelm cancel",
        ),
        (&["retry", "--help"][..], "coderhelm retry"),
        (&["pause", "--help"][..], "coderhelm pause | resume"),
        (&["resume", "--help"][..], "coderhelm pause | resume"),
    ] {
        let r = coderhelm(&h, args);
        assert_eq!(r.code, Some(0), "{args:?}: {}", r.out);
        assert!(r.out.starts_with(says), "{args:?}: {}", r.out);
        assert!(r.out.lines().count() < 6, "{args:?}: {}", r.out);
    }
    // One without lines of its own gets every command.
    let r = coderhelm(&h, &["watch", "--help"]);
    assert_eq!(r.code, Some(0), "{}", r.out);
    assert!(r.out.contains("coderhelm uninstall"), "{}", r.out);
    // Beside a message, or after `--` as a word of it, nothing was sent, so
    // it never ends well.
    for args in [
        &["say", "FERN-1", "--help"][..],
        &["say", "FERN-1", "--", "--help"][..],
        &["answer", "FERN-1", "--help"][..],
    ] {
        let r = coderhelm(&h, args);
        assert_ne!(r.code, Some(0), "{args:?}: {}", r.out);
    }
    for cmd in ["say", "answer"] {
        let r = coderhelm(&h, &[cmd, "--help"]);
        assert_eq!(r.code, Some(0), "{cmd}: {}", r.out);
    }
    // Asking changed nothing here.
    assert!(!h.join(".coderhelm/bin").exists());
}
