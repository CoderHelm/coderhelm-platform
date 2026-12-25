//! `coderhelm setup` signs Claude in on the person's real terminal, the
//! way the install command runs it: `curl ... | sh` leaves stdin on the
//! download, so the script starts setup with `</dev/tty`, or a person pipes
//! something in. Claude Code is a Bun program, and on macOS Bun's kqueue
//! refuses both a pipe and the `/dev/tty` alias (`error: EINVAL: invalid
//! argument, kqueue`). The stand-in `claude` here refuses them the same
//! way, so setup passes only when Claude's input, output and errors are the
//! terminal's own device.
//!
//! Each case runs the real binary in a fresh HOME, already connected to a
//! (closed) CoderHelm address, under `script`, which gives it a
//! pseudo-terminal the way a terminal window does.
//!
//! Invented data only: Larkspur, Priya.

use std::io::Read;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use coderhelm_runner::crypto;

const KEY: &str = "setup-terminal-test-key";

/// The stand-in `claude`. `auth status` reads a mark in the config folder
/// (`CLAUDE_CONFIG_DIR`, else `~/.claude`); `auth login` writes it, but
/// only on a real terminal device, and logs what its input was.
const FAKE_CLAUDE: &str = r#"#!/bin/sh
dir="${CLAUDE_CONFIG_DIR:-$HOME/.claude}"
case "$1" in
  --version) echo "2.1.400 (Claude Code)"; exit 0 ;;
  auth)
    case "$2" in
      status)
        if [ -f "$dir/.signed-in" ]; then
          echo '{"loggedIn":true,"authMethod":"claude.ai","apiProvider":"firstParty","subscriptionType":"max"}'
          exit 0
        fi
        echo '{"loggedIn":false,"authMethod":"none"}'
        exit 1 ;;
      login)
        t=$(tty 2>/dev/null) || t="not a tty"
        echo "login stdin=$t" >> "$FAKE_LOG"
        case "$t" in
          /dev/tty | "not a tty")
            echo "error: EINVAL: invalid argument, kqueue" >&2
            exit 1 ;;
        esac
        if [ ! -t 1 ] || [ ! -t 2 ]; then
          echo "error: EINVAL: invalid argument, kqueue" >&2
          exit 1
        fi
        if [ -n "$FAKE_LOGIN_FAILS" ]; then
          echo "Login cancelled" >&2
          exit 1
        fi
        mkdir -p "$dir"
        : > "$dir/.signed-in"
        echo "Login successful"
        exit 0 ;;
    esac
    exit 1 ;;
esac
exit 1
"#;

struct Case {
    root: PathBuf,
}

impl Case {
    fn new(name: &str) -> Case {
        use std::sync::atomic::{AtomicU32, Ordering};
        static N: AtomicU32 = AtomicU32::new(0);
        // Short and under /tmp: a terminal's paths stay plain.
        let root = PathBuf::from("/tmp").join(format!(
            "chsetup-{}-{name}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&root);
        let c = Case { root };
        let ch = c.home().join(".coderhelm");
        std::fs::create_dir_all(ch.join("state")).unwrap();
        // Already connected, so setup goes straight to Claude: the address
        // is closed, so the repo step after it finds nothing.
        std::fs::write(
            ch.join("config.json"),
            r#"{"server":"http://127.0.0.1:9","device_id":"dev_larkspur_1","team_id":"TEAM#larkspur","team_name":"Larkspur","person_name":"Priya","machine_name":"Priya's laptop"}"#,
        )
        .unwrap();
        std::fs::write(
            ch.join("state/refresh_token.sealed"),
            crypto::seal(&crypto::key_from(KEY), b"rt-larkspur-example"),
        )
        .unwrap();
        let claude = c.root.join("claude");
        std::fs::write(&claude, FAKE_CLAUDE).unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&claude, std::fs::Permissions::from_mode(0o755)).unwrap();
        c
    }

    fn home(&self) -> PathBuf {
        self.root.join("home")
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.root.join("claude.log")).unwrap_or_default()
    }

    fn sign_in(&self, dir: &Path) {
        std::fs::create_dir_all(dir).unwrap();
        std::fs::write(dir.join(".signed-in"), "").unwrap();
    }

    fn coderhelm_claude(&self) -> PathBuf {
        self.home().join(".coderhelm/claude")
    }

    fn person_claude(&self) -> PathBuf {
        self.home().join(".claude")
    }

    fn command(&self, program: &str) -> Command {
        let mut c = Command::new(program);
        c.env_clear()
            .env("PATH", "/usr/bin:/bin:/usr/sbin:/sbin")
            .env("HOME", self.home())
            .env("USER", "priya")
            .env("LANG", "C.UTF-8")
            .env("TERM", "xterm")
            .env("TMPDIR", &self.root)
            .env("CODERHELM_LINK_DIRS", "")
            .env("CODERHELM_KEYSTORE", "file")
            .env("CODERHELM_KEYSTORE_KEY", KEY)
            .env("CODERHELM_CLAUDE_BIN", self.root.join("claude"))
            .env("CODERHELM_NO_UNIT", "1")
            .env("CODERHELM_NO_BROWSER", "1")
            .env("CODERHELM_NOTIFY", "off")
            .env("FAKE_LOG", self.root.join("claude.log"))
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        c
    }

    /// `shell` (a sh command line) on a fresh pseudo-terminal, as a
    /// terminal window runs it. The terminal's keyboard stays open and
    /// silent.
    fn on_terminal(&self, shell: &str, extra: &[(&str, &str)]) -> Ran {
        let mut c = self.command("script");
        if cfg!(target_os = "macos") {
            c.args(["-q", "/dev/null", "sh", "-c", shell]);
        } else {
            c.args(["-qec", shell, "/dev/null"]);
        }
        for (k, v) in extra {
            c.env(k, v);
        }
        c.stdin(Stdio::piped());
        // SAFETY: setsid in the child before exec has no preconditions.
        unsafe {
            c.pre_exec(|| {
                libc::setsid();
                Ok(())
            });
        }
        run(c)
    }

    /// `coderhelm setup` with no terminal at all (CI, a service): no
    /// controlling terminal, input from nowhere.
    fn without_terminal(&self) -> Ran {
        let mut c = self.command(&bin());
        c.arg("setup").stdin(Stdio::null());
        // SAFETY: as above.
        unsafe {
            c.pre_exec(|| {
                libc::setsid();
                Ok(())
            });
        }
        run(c)
    }
}

impl Drop for Case {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

struct Ran {
    code: Option<i32>,
    out: String,
}

fn run(mut c: Command) -> Ran {
    let mut child = c.spawn().expect("starts");
    let keyboard = child.stdin.take();
    let mut stdout = child.stdout.take().unwrap();
    let mut stderr = child.stderr.take().unwrap();
    let o = std::thread::spawn(move || {
        let mut s = String::new();
        let _ = stdout.read_to_string(&mut s);
        s
    });
    let e = std::thread::spawn(move || {
        let mut s = String::new();
        let _ = stderr.read_to_string(&mut s);
        s
    });
    let started = Instant::now();
    let code = loop {
        match child.try_wait().unwrap() {
            Some(st) => break st.code(),
            None if started.elapsed() > Duration::from_secs(60) => {
                let _ = child.kill();
                let _ = child.wait();
                break None;
            }
            None => std::thread::sleep(Duration::from_millis(50)),
        }
    };
    drop(keyboard);
    let out = format!("{}{}", o.join().unwrap(), e.join().unwrap()).replace('\r', "");
    Ran { code, out }
}

fn bin() -> String {
    env!("CARGO_BIN_EXE_coderhelm").to_string()
}

fn sh_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\\''"))
}

fn script_exists() -> bool {
    Path::new("/usr/bin/script").is_file() || Path::new("/bin/script").is_file()
}

/// The two ways setup's input is not the terminal: the install script's
/// `</dev/tty` (the alias), and a pipe.
const ENTRIES: &[(&str, &str)] = &[
    ("the install script's </dev/tty", "{bin} setup </dev/tty"),
    ("a piped stdin", "echo | {bin} setup"),
];

#[test]
fn signed_out_claude_signs_in_on_the_real_terminal() {
    assert!(script_exists(), "this test needs script(1)");
    for (how, line) in ENTRIES {
        let c = Case::new("signin");
        let r = c.on_terminal(&line.replace("{bin}", &sh_quote(&bin())), &[]);
        let log = c.log();
        assert!(
            !r.out.contains("kqueue"),
            "{how}: Claude's sign-in got no terminal:\n{}\n{log}",
            r.out
        );
        assert!(
            log.lines().count() == 1
                && log.starts_with("login stdin=/dev/")
                && !log.contains("stdin=/dev/tty\n"),
            "{how}: the sign-in ran once, on the terminal's own device: {log:?}\n{}",
            r.out
        );
        assert!(
            r.out
                .contains("Signed in. Runs here use a personal Claude Max plan."),
            "{how}:\n{}",
            r.out
        );
        assert!(
            c.coderhelm_claude().join(".signed-in").is_file(),
            "{how}: CoderHelm's Claude folder is signed in"
        );
        assert!(
            !c.person_claude().exists(),
            "{how}: the person's own Claude folder is untouched"
        );
        assert_eq!(r.code, Some(0), "{how}:\n{}", r.out);
    }
}

#[test]
fn a_person_signed_in_already_is_told_why_runs_get_their_own_sign_in() {
    assert!(script_exists(), "this test needs script(1)");
    let c = Case::new("own");
    c.sign_in(&c.person_claude());
    let r = c.on_terminal(&format!("{} setup </dev/tty", sh_quote(&bin())), &[]);
    assert!(
        r.out.contains("signed in with a personal Claude Max plan")
            && r.out
                .contains("Runs get their own Claude sign-in, so yours is never touched.")
            && r.out.contains("one click"),
        "{}",
        r.out
    );
    assert!(c.log().starts_with("login stdin=/dev/"), "{}", c.log());
    assert!(c.coderhelm_claude().join(".signed-in").is_file());
    assert_eq!(r.code, Some(0), "{}", r.out);
}

#[test]
fn a_signed_in_runner_folder_asks_nothing() {
    assert!(script_exists(), "this test needs script(1)");
    let c = Case::new("ready");
    c.sign_in(&c.coderhelm_claude());
    let r = c.on_terminal(&format!("{} setup </dev/tty", sh_quote(&bin())), &[]);
    assert_eq!(c.log(), "", "no sign-in was started:\n{}", r.out);
    assert!(
        r.out.contains("Runs here use a personal Claude Max plan."),
        "{}",
        r.out
    );
    assert_eq!(r.code, Some(0), "{}", r.out);
}

#[test]
fn a_failed_sign_in_names_the_command_to_try_again() {
    assert!(script_exists(), "this test needs script(1)");
    let c = Case::new("fails");
    let r = c.on_terminal(
        &format!("{} setup </dev/tty", sh_quote(&bin())),
        &[("FAKE_LOGIN_FAILS", "1")],
    );
    assert!(c.log().starts_with("login stdin=/dev/"), "{}", c.log());
    assert!(!r.out.contains("kqueue"), "{}", r.out);
    assert!(r.out.contains("Run: coderhelm claude-login"), "{}", r.out);
    assert!(!c.coderhelm_claude().join(".signed-in").exists());
}

#[test]
fn with_no_terminal_the_sign_in_is_named_not_started() {
    let c = Case::new("ci");
    let r = c.without_terminal();
    assert_eq!(c.log(), "", "no sign-in was started:\n{}", r.out);
    assert!(r.out.contains("Run: coderhelm claude-login"), "{}", r.out);
    assert_eq!(r.code, Some(1), "{}", r.out);
}

#[test]
fn claude_login_signs_in_on_the_real_terminal_too() {
    assert!(script_exists(), "this test needs script(1)");
    let c = Case::new("login");
    let r = c.on_terminal(&format!("echo | {} claude-login", sh_quote(&bin())), &[]);
    assert!(c.log().starts_with("login stdin=/dev/"), "{}", c.log());
    assert!(!r.out.contains("kqueue"), "{}", r.out);
    assert!(
        r.out
            .contains("Signed in. Runs here use a personal Claude Max plan."),
        "{}",
        r.out
    );
}
