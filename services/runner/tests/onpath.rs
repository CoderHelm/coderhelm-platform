//! `coderhelm` stays runnable by name (src/onpath.rs), with the real
//! binary installed where the install script puts it
//! (`~/.coderhelm/bin/coderhelm`), in a fresh HOME:
//!
//! - an install with no link (made by an older script, or a link deleted)
//!   heals when the agent starts, which is also what follows a self-update
//!   (the unit restarts the agent on the new binary), and then a shell
//!   with the same PATH runs `coderhelm` with nothing sourced;
//! - `coderhelm status`, run from a terminal, makes the link and says so;
//! - `coderhelm uninstall` takes out its own link and nobody else's.
//!
//! The unit (launchd, systemd) is never touched: `CODERHELM_NO_UNIT`.

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

struct Home {
    dir: PathBuf,
}

impl Drop for Home {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Home {
    fn new(name: &str) -> Home {
        let dir =
            std::env::temp_dir().join(format!("coderhelm-onpath-it-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let bin = dir.join(".coderhelm/bin");
        std::fs::create_dir_all(&bin).unwrap();
        std::fs::copy(env!("CARGO_BIN_EXE_coderhelm"), bin.join("coderhelm")).unwrap();
        Home { dir }
    }

    fn installed(&self) -> PathBuf {
        self.dir.join(".coderhelm/bin/coderhelm")
    }

    /// A terminal's PATH: the system folders and ~/.local/bin, which
    /// doesn't exist yet. No ~/.coderhelm/bin.
    fn path(&self) -> String {
        format!("/usr/bin:/bin:{}/.local/bin", self.dir.display())
    }

    fn cmd(&self, program: &Path) -> Command {
        let mut c = Command::new(program);
        c.env_clear()
            .env("HOME", &self.dir)
            .env("PATH", self.path())
            .env("SHELL", "/bin/sh")
            .env("TERM", "dumb")
            .env("CODERHELM_LINK_DIRS", "")
            .env("CODERHELM_KEYSTORE", "file")
            .env("CODERHELM_KEYSTORE_KEY", "onpath-test-key")
            .env("CODERHELM_NO_UNIT", "1")
            .env("CODERHELM_NOTIFY", "off")
            .stdin(Stdio::null());
        c
    }

    fn runner(&self, args: &[&str]) -> Output {
        self.cmd(&self.installed()).args(args).output().unwrap()
    }

    /// `coderhelm --version` typed in a shell with the terminal's PATH,
    /// sourcing nothing.
    fn by_name(&self) -> Output {
        self.cmd(Path::new("/bin/sh"))
            .args(["-c", "coderhelm --version"])
            .output()
            .unwrap()
    }

    fn link(&self) -> PathBuf {
        self.dir.join(".local/bin/coderhelm")
    }
}

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

#[test]
fn an_install_with_no_link_heals_when_the_agent_starts() {
    let h = Home::new("start");
    assert!(!h.by_name().status.success(), "not on PATH before");
    // Not connected, so the agent stops after its start checks.
    let o = h.runner(&["daemon", "--once"]);
    assert_eq!(
        std::fs::read_link(h.link()).ok(),
        Some(h.installed()),
        "{}",
        text(&o)
    );
    let v = h.by_name();
    assert!(v.status.success(), "{}", text(&v));
    assert!(
        String::from_utf8_lossy(&v.stdout).starts_with("coderhelm "),
        "{}",
        text(&v)
    );
    let logs: String = std::fs::read_dir(h.dir.join(".coderhelm/logs"))
        .unwrap()
        .filter_map(|e| std::fs::read_to_string(e.ok()?.path()).ok())
        .collect();
    assert!(logs.contains("\"path_fixed\""), "{logs}");
    // New terminals too: the startup line and the env file.
    assert!(std::fs::read_to_string(h.dir.join(".profile"))
        .unwrap()
        .contains(".coderhelm/env"));
    assert!(h.dir.join(".coderhelm/env").is_file());

    // A second start changes nothing.
    let before = logs.matches("\"path_fixed\"").count();
    h.runner(&["daemon", "--once"]);
    let logs: String = std::fs::read_dir(h.dir.join(".coderhelm/logs"))
        .unwrap()
        .filter_map(|e| std::fs::read_to_string(e.ok()?.path()).ok())
        .collect();
    assert_eq!(logs.matches("\"path_fixed\"").count(), before, "{logs}");
}

#[test]
fn status_fixes_a_missing_link_and_says_so() {
    let h = Home::new("status");
    let o = h.runner(&["status"]);
    let said = text(&o);
    assert!(
        said.contains(&format!(
            "Linked coderhelm into {}/.local/bin, so it runs in this terminal now.",
            h.dir.display()
        )),
        "{said}"
    );
    assert!(h.by_name().status.success());
    let again = text(&h.runner(&["status"]));
    assert!(!again.contains("Linked"), "{again}");
}

#[test]
fn uninstall_removes_its_link_and_leaves_anyone_elses() {
    let h = Home::new("uninstall");
    h.runner(&["status"]);
    assert!(h.link().exists());
    let theirs = h.dir.join("bin/coderhelm");
    std::fs::create_dir_all(theirs.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink("/usr/bin/true", &theirs).unwrap();
    let o = h.runner(&["uninstall"]);
    assert!(o.status.success(), "{}", text(&o));
    assert!(std::fs::symlink_metadata(h.link()).is_err(), "{}", text(&o));
    assert_eq!(
        std::fs::read_link(&theirs).ok(),
        Some(PathBuf::from("/usr/bin/true"))
    );
    assert!(!std::fs::read_to_string(h.dir.join(".profile"))
        .unwrap_or_default()
        .contains(".coderhelm/env"));
    assert!(!h.dir.join(".coderhelm").exists());
}

#[test]
fn status_says_when_a_second_runner_copy_is_on_path() {
    let h = Home::new("copies");
    // The runner binary holds the mark a copy is known by.
    let bytes = std::fs::read(h.installed()).unwrap();
    assert!(bytes.windows(20).any(|w| w == b"com.coderhelm.runner"));
    // A copy of its own (a different build) where the link would go, as a
    // Mac had after an older install: first on PATH, not a link.
    let stray = h.link();
    std::fs::create_dir_all(stray.parent().unwrap()).unwrap();
    let mut other = bytes;
    other.extend_from_slice(b"\nanother build");
    std::fs::write(&stray, other).unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&stray, std::fs::Permissions::from_mode(0o755)).unwrap();
    let said = text(&h.runner(&["status"]));
    assert!(
        said.contains(&format!(
            "Two different coderhelm copies on this Mac: {} is a copy of its own, not a link to ~/.coderhelm/bin/coderhelm, which the background service runs. Fix: coderhelm update",
            stray.display()
        )),
        "{said}"
    );
    // Status only says it; the copy stays until `coderhelm update`.
    assert!(std::fs::symlink_metadata(&stray).unwrap().is_file());
    let doctor = text(&h.runner(&["doctor", "--save-only"]));
    let report: String = std::fs::read_dir(h.dir.join(".coderhelm/reports"))
        .into_iter()
        .flatten()
        .flatten()
        .flat_map(|d| std::fs::read_dir(d.path()).into_iter().flatten().flatten())
        .filter_map(|f| std::fs::read_to_string(f.path()).ok())
        .collect();
    assert!(
        report.contains("two different coderhelm copies")
            || doctor.contains("two different coderhelm copies"),
        "{doctor}\n{report}"
    );
}

/// The runner adds this machine's shared bin folders to its own PATH and
/// links itself into them. So every test that starts it, or the installer,
/// names other ones; a development build also stops before it links outside
/// of a test's folder (src/onpath.rs).
#[test]
fn every_test_that_starts_the_runner_keeps_out_of_the_shared_folders() {
    let here = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut files = vec![here.join("../gateway/src/routes/local_runs/e2e.rs")];
    for d in ["tests", "tests/watch_terminal"] {
        let d = std::fs::read_dir(here.join(d)).unwrap();
        files.extend(d.map(|f| f.unwrap().path()));
    }
    // Each environment a test gives the runner names the test key store.
    let (gives, names) = (
        concat!(".env(\"CODERHELM_", "KEYSTORE\", "),
        concat!(".env(\"CODERHELM_", "LINK_DIRS\", "),
    );
    let mut seen = 0;
    for f in files
        .iter()
        .filter(|f| f.extension().is_some_and(|e| e == "rs"))
    {
        let text = std::fs::read_to_string(f).unwrap();
        let n = text.matches(gives).count();
        assert_eq!(n, text.matches(names).count(), "{}", f.display());
        let starts = concat!("CARGO_BIN_EXE_", "coderhelm");
        assert!(n > 0 || !text.contains(starts), "{}", f.display());
        seen += n;
    }
    assert!(seen >= 11, "only {seen} found");
    let sh = include_str!("../../../scripts/runner/test_install.sh");
    let runs = sh.matches("FAKE=\"$FAKE\"").count();
    assert!(runs >= 2 && runs == sh.matches("CODERHELM_LINK_DIRS=\"\"").count());
}

#[test]
fn an_update_typed_beside_a_running_one_changes_nothing() {
    use std::os::fd::AsRawFd;
    let h = Home::new("busy");
    // A second copy on PATH, which an update makes a link to the installed one.
    std::fs::create_dir_all(h.link().parent().unwrap()).unwrap();
    std::fs::copy(h.installed(), h.link()).unwrap();
    let state = h.dir.join(".coderhelm/state");
    std::fs::create_dir_all(&state).unwrap();
    let running = std::fs::File::create(state.join("update.lock")).unwrap();
    // SAFETY: flock on a descriptor `running` owns.
    let held = unsafe { libc::flock(running.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    assert_eq!(held, 0);
    for args in [&["update"][..], &["update", "--rollback"]] {
        let o = h.runner(args);
        assert_eq!(o.status.code(), Some(1), "{}", text(&o));
        assert_eq!(
            text(&o).trim(),
            "CoderHelm is already checking for or installing an update on this machine, so nothing was changed. Try again in a few minutes."
        );
        let copy = std::fs::symlink_metadata(h.link()).unwrap();
        assert!(copy.is_file(), "the second copy was changed");
    }
}

#[test]
fn a_rollback_says_what_the_version_now_in_place_does_next() {
    use std::os::unix::fs::PermissionsExt;
    let waits = format!(
        "\nCoderHelm doesn't install {} again by itself; it waits for a newer version. To install it all the same: coderhelm update",
        env!("CARGO_PKG_VERSION")
    );
    for (before, next) in [
        (
            "echo coderhelm 0.1.35",
            "\nThis older version (0.1.35) updates itself again soon.",
        ),
        ("echo coderhelm 0.1.36", waits.as_str()),
        // It can't say its version: neither is said.
        ("exit 1", ""),
    ] {
        let h = Home::new("back");
        let prev = h.dir.join(".coderhelm/bin/coderhelm.previous");
        std::fs::write(&prev, format!("#!/bin/sh\n{before}\n")).unwrap();
        std::fs::set_permissions(&prev, std::fs::Permissions::from_mode(0o755)).unwrap();
        let o = h
            .cmd(&h.installed())
            .args(["update", "--rollback"])
            .env("CODERHELM_LAUNCHCTL", "/usr/bin/false")
            .output()
            .unwrap();
        assert!(o.status.success(), "{}", text(&o));
        assert_eq!(
            String::from_utf8_lossy(&o.stdout).trim(),
            format!("Back on the previous version.{next}")
        );
    }
}
