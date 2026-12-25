//! macOS's notification permission, asked while the person is at the
//! terminal: `coderhelm setup` and `coderhelm notifications fix` run the
//! helper's `--ask` from the person's own terminal, read the answer back,
//! and when macOS won't ask again, open System Settings at CoderHelm's
//! notifications and wait for the switch.
//!
//! The helper here is a stand-in with the real one's arguments and result
//! file (`CODERHELM_NOTIFIER`): its permission is a file the test sets, its
//! `--ask` answers what the "person" chose, and the settings opener
//! (`CODERHELM_SETTINGS_OPENER`) switches it on a few seconds later, the
//! way a person does in System Settings.
//!
//! Invented data only: Larkspur, Priya.

use std::io::Read;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use coderhelm_runner::crypto;

const KEY: &str = "notifications-terminal-test-key";

/// The stand-in helper. `$NSTATE` holds `authorization|style`; `--ask`
/// turns `not_determined` into what `$NASK` holds (the person's answer).
const HELPER: &str = r#"#!/bin/sh
state=$(cat "$NSTATE")
mode=notify; result=""
while [ $# -gt 0 ]; do
  case "$1" in
    --check|--ask) mode=$1 ;;
    --result) result=$2; shift ;;
  esac
  shift
done
echo "$mode" >> "$NLOG"
if [ "$mode" = --ask ]; then
  case "$state" in not_determined*) state=$(cat "$NASK"); echo "$state" > "$NSTATE" ;; esac
fi
auth=${state%%|*}; style=${state#*|}
mkdir -p "$HOME/.coderhelm/state"
printf '{"authorization":"%s","alert_style":"%s"}\n' "$auth" "$style" > "$HOME/.coderhelm/state/notifier.json"
if [ "$mode" = notify ]; then
  if [ "$auth" = authorized ]; then
    printf '{"shown":true,"alert_style":"%s"}' "$style" > "$result"
  else
    printf '{"shown":false,"authorization":"%s"}' "$auth" > "$result"
  fi
else
  printf '{"authorization":"%s","alert_style":"%s"}' "$auth" "$style" > "$result"
fi
"#;

/// The stand-in for opening System Settings: notes the address, and the
/// person turns Allow notifications on three seconds later.
const OPENER: &str = r#"#!/bin/sh
echo "open $1" >> "$NLOG"
( sleep 3; echo 'authorized|banner' > "$NSTATE" ) &
"#;

struct Case {
    root: PathBuf,
}

impl Case {
    fn new(name: &str, state: &str) -> Case {
        use std::sync::atomic::{AtomicU32, Ordering};
        static N: AtomicU32 = AtomicU32::new(0);
        let root = PathBuf::from("/tmp").join(format!(
            "chnotify-{}-{name}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&root);
        let c = Case { root };
        let ch = c.home().join(".coderhelm");
        std::fs::create_dir_all(ch.join("state")).unwrap();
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
        exec(&c.root.join("notifier"), HELPER);
        exec(&c.root.join("opener"), OPENER);
        exec(
            &c.root.join("claude"),
            "#!/bin/sh\ncase \"$1\" in --version) echo '2.1.400 (Claude Code)' ;; auth) echo '{\"loggedIn\":true,\"authMethod\":\"claude.ai\",\"subscriptionType\":\"max\"}' ;; esac\nexit 0\n",
        );
        c.set(state);
        std::fs::write(c.root.join("ask"), "authorized|banner\n").unwrap();
        c
    }

    fn home(&self) -> PathBuf {
        self.root.join("home")
    }

    fn set(&self, state: &str) {
        std::fs::write(self.root.join("state"), format!("{state}\n")).unwrap();
    }

    /// The person's answer to macOS's prompt.
    fn answer(&self, state: &str) {
        std::fs::write(self.root.join("ask"), format!("{state}\n")).unwrap();
    }

    fn log(&self) -> Vec<String> {
        std::fs::read_to_string(self.root.join("log"))
            .unwrap_or_default()
            .lines()
            .map(str::to_string)
            .collect()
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
            .env("CODERHELM_NOTIFIER", self.root.join("notifier"))
            .env("CODERHELM_SETTINGS_OPENER", self.root.join("opener"))
            .env("NSTATE", self.root.join("state"))
            .env("NASK", self.root.join("ask"))
            .env("NLOG", self.root.join("log"))
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        c
    }

    /// `coderhelm <args>` on a fresh pseudo-terminal, as a terminal window
    /// runs it.
    fn on_terminal(&self, args: &str) -> Ran {
        let shell = format!("{} {args}", sh_quote(env!("CARGO_BIN_EXE_coderhelm")));
        let mut c = self.command("script");
        if cfg!(target_os = "macos") {
            c.args(["-q", "/dev/null", "sh", "-c", &shell]);
        } else {
            c.args(["-qec", &shell, "/dev/null"]);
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

    /// `coderhelm <args>` with no terminal at all.
    fn without_terminal(&self, args: &[&str]) -> Ran {
        let mut c = self.command(env!("CARGO_BIN_EXE_coderhelm"));
        c.args(args).stdin(Stdio::null());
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

fn exec(p: &Path, body: &str) {
    std::fs::write(p, body).unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o755)).unwrap();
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
            None if started.elapsed() > Duration::from_secs(120) => {
                let _ = child.kill();
                let _ = child.wait();
                break None;
            }
            None => std::thread::sleep(Duration::from_millis(50)),
        }
    };
    drop(keyboard);
    let out = format!("{}{}", o.join().unwrap(), e.join().unwrap()).replace('\r', "");
    if let Some(dir) = std::env::var_os("CODERHELM_TRANSCRIPTS") {
        // The transcripts the PR's screenshots are made from.
        use std::sync::atomic::{AtomicU32, Ordering};
        static T: AtomicU32 = AtomicU32::new(0);
        let _ = std::fs::write(
            PathBuf::from(dir).join(format!(
                "{}-{}.txt",
                std::thread::current()
                    .name()
                    .unwrap_or("t")
                    .replace("::", "_"),
                T.fetch_add(1, Ordering::SeqCst)
            )),
            &out,
        );
    }
    Ran { code, out }
}

fn sh_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\\''"))
}

fn script_exists() -> bool {
    Path::new("/usr/bin/script").is_file() || Path::new("/bin/script").is_file()
}

#[test]
fn not_asked_yet_the_terminal_shows_macos_prompt_and_sends_a_sample_once_allowed() {
    if !script_exists() {
        return;
    }
    let c = Case::new("ask", "not_determined|none");
    let r = c.on_terminal("notifications fix");
    assert_eq!(r.code, Some(0), "{}", r.out);
    assert!(r.out.contains("macOS is asking: choose Allow"), "{}", r.out);
    assert!(r.out.contains("Notifications: allowed"), "{}", r.out);
    assert!(r.out.contains("\"CoderHelm is set up\""), "{}", r.out);
    assert!(r.out.contains("Shown."), "{}", r.out);
    assert_eq!(c.log(), ["--check", "--ask", "notify"]);
    // The status the heartbeat sends from now on.
    let r = c.without_terminal(&["notifications"]);
    assert_eq!(r.code, Some(0), "{}", r.out);
    assert!(
        r.out.starts_with("Notifications on this Mac: allowed"),
        "{}",
        r.out
    );
}

#[test]
fn denied_at_the_prompt_opens_system_settings_and_confirms_the_switch() {
    if !script_exists() {
        return;
    }
    let c = Case::new("deny", "not_determined|none");
    c.answer("denied|none");
    let r = c.on_terminal("notifications fix");
    assert_eq!(r.code, Some(0), "{}", r.out);
    assert!(r.out.contains("macOS won't ask again"), "{}", r.out);
    assert!(
        r.out.contains(
            "System Settings is open at Notifications > CoderHelm. Turn on Allow notifications"
        ),
        "{}",
        r.out
    );
    assert!(r.out.contains("Notifications: allowed"), "{}", r.out);
    let log = c.log();
    assert!(
        log.contains(&"open x-apple.systempreferences:com.apple.Notifications-Settings.extension?id=com.coderhelm.notifier".to_string()),
        "{log:?}"
    );
    assert_eq!(log.last().map(String::as_str), Some("notify"), "{log:?}");
}

#[test]
fn denied_before_never_asks_again_and_waits_for_system_settings() {
    if !script_exists() {
        return;
    }
    let c = Case::new("before", "denied|banner");
    let r = c.without_terminal(&["notifications"]);
    assert_eq!(r.code, Some(1), "{}", r.out);
    assert!(
        r.out.starts_with("Notifications on this Mac: denied"),
        "{}",
        r.out
    );
    let r = c.on_terminal("notifications fix");
    assert_eq!(r.code, Some(0), "{}", r.out);
    assert!(!c.log().contains(&"--ask".to_string()), "{:?}", c.log());
    assert!(r.out.contains("Waiting up to 60 seconds"), "{}", r.out);
    assert!(r.out.contains("Notifications: allowed"), "{}", r.out);
}

#[test]
fn with_yes_nothing_waits_and_no_window_opens() {
    let c = Case::new("yes", "denied|banner");
    let r = c.without_terminal(&["notifications", "fix", "--yes"]);
    assert_eq!(r.code, Some(1), "{}", r.out);
    assert!(
        r.out
            .contains("System Settings > Notifications > CoderHelm, turn on Allow notifications"),
        "{}",
        r.out
    );
    assert!(
        !c.log().iter().any(|l| l.starts_with("open ")),
        "{:?}",
        c.log()
    );
}

#[test]
fn banners_set_to_none_are_named() {
    let c = Case::new("none", "authorized|none");
    let r = c.without_terminal(&["notifications"]);
    assert!(r.out.contains("banners are off"), "{}", r.out);
    let r = c.without_terminal(&["notifications", "fix", "--yes"]);
    assert!(r.out.contains("their style is None"), "{}", r.out);
}

#[test]
fn notifications_test_sends_one_and_says_why_not() {
    let c = Case::new("test", "authorized|banner");
    let r = c.without_terminal(&["notifications", "test"]);
    assert_eq!(r.code, Some(0), "{}", r.out);
    assert!(
        r.out.contains("Shown: CoderHelm test notification"),
        "{}",
        r.out
    );
    c.set("denied|banner");
    let r = c.without_terminal(&["notifications", "test"]);
    assert_eq!(r.code, Some(1), "{}", r.out);
    assert!(
        r.out
            .contains("Not shown: Notifications are off for CoderHelm"),
        "{}",
        r.out
    );
    assert!(r.out.contains("coderhelm notifications fix"), "{}", r.out);
}

/// `coderhelm setup` on a terminal, the way the install script runs it,
/// asks macOS right there (the server is closed: the repo step finds
/// nothing, the rest goes on).
#[test]
fn setup_on_a_terminal_asks_macos_while_the_person_looks() {
    if !script_exists() {
        return;
    }
    let c = Case::new("setup", "not_determined|none");
    let r = c.on_terminal("setup");
    assert!(r.out.contains("macOS is asking: choose Allow"), "{}", r.out);
    assert!(r.out.contains("Notifications: allowed"), "{}", r.out);
    assert!(c.log().contains(&"--ask".to_string()), "{:?}", c.log());
}

/// `coderhelm setup --yes` (or no terminal): macOS's prompt shows, nothing
/// waits for it, and the status is recorded.
#[test]
fn setup_without_a_person_records_the_status_without_waiting() {
    let c = Case::new("setupyes", "denied|banner");
    let started = Instant::now();
    let r = c.without_terminal(&["setup", "--yes"]);
    assert!(
        started.elapsed() < Duration::from_secs(60),
        "{:?}",
        started.elapsed()
    );
    assert!(
        r.out.contains("Notifications: off for CoderHelm"),
        "{}",
        r.out
    );
    assert!(
        !c.log().iter().any(|l| l.starts_with("open ")),
        "{:?}",
        c.log()
    );
    let stored = std::fs::read_to_string(c.home().join(".coderhelm/state/notifier.json")).unwrap();
    assert!(stored.contains("\"denied\""), "{stored}");
}
