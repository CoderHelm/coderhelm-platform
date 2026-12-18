//! What macOS says about CoderHelm's notifications, and the steps that
//! change it while the person is at the machine.
//!
//! macOS asks once per app whether it may show notifications, and only
//! when the app itself asks. Asked from a background agent nobody watches,
//! the prompt goes by unseen; answered "Don't Allow" (or closed), macOS
//! never asks again and only System Settings turns them on. So
//! `coderhelm setup` (and the install script, which runs it) and
//! `coderhelm notifications fix` ask from the person's own terminal and
//! wait for the answer: the helper app requests permission (alert, sound
//! and badge), macOS shows its real prompt, and the runner reads the
//! status back. Denied: System Settings opens straight at CoderHelm's
//! notifications, the terminal says what to switch and waits for it.
//!
//! The status is the helper's (`--check`, `--ask`), kept in
//! `~/.coderhelm/state/notifier.json`; the daemon reads it again every few
//! minutes, after an update replaces the helper, and after the dashboard
//! asked it to open System Settings, and sends it with each heartbeat
//! (`DesktopHealth::permission`).
//!
//! `CODERHELM_NOTIFIER=<executable>` (the tests' stand-in helper) answers
//! `--check` and `--ask` through the same result file;
//! `CODERHELM_SETTINGS_OPENER=<executable>` is run with the settings
//! address instead of `/usr/bin/open`.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant};

use runner_api::notify as wire;

use crate::notify::{self, Tool};

/// What macOS says about CoderHelm's notifications.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Permission {
    /// They show.
    Allowed,
    /// Off: the person said no, or turned them off. macOS won't ask again.
    Denied,
    /// macOS hasn't asked yet.
    NotAsked,
    /// Allowed, but the style is None: they only collect in Notification
    /// Center, nothing appears on the screen.
    BannersOff,
}

impl Permission {
    /// The heartbeat's code (`DesktopHealth::permission`).
    pub fn code(self) -> &'static str {
        match self {
            Permission::Allowed => wire::PERMISSION_ALLOWED,
            Permission::Denied => wire::PERMISSION_DENIED,
            Permission::NotAsked => wire::PERMISSION_NOT_ASKED,
            Permission::BannersOff => wire::PERMISSION_BANNERS_OFF,
        }
    }

    /// As `coderhelm notifications` says it.
    pub fn words(self) -> &'static str {
        match self {
            Permission::Allowed => "allowed",
            Permission::Denied => "denied",
            Permission::NotAsked => "not asked yet",
            Permission::BannersOff => "allowed, but banners are off",
        }
    }
}

/// System Settings, open at CoderHelm's notifications.
pub const SETTINGS_URL: &str =
    "x-apple.systempreferences:com.apple.Notifications-Settings.extension?id=com.coderhelm.notifier";

/// The helper's status (`notifier.json`, or a `--check`/`--ask` result):
/// `{"authorization":"authorized","alert_style":"banner"}`. None when it
/// isn't one (a notification's result, or nothing readable).
pub fn parse(text: &str) -> Option<Permission> {
    let v: serde_json::Value = serde_json::from_str(text.trim()).ok()?;
    match v["authorization"].as_str()? {
        "authorized" if v["alert_style"] == "none" => Some(Permission::BannersOff),
        "authorized" => Some(Permission::Allowed),
        "denied" => Some(Permission::Denied),
        "not_determined" => Some(Permission::NotAsked),
        _ => None,
    }
}

/// The status the helper last wrote.
pub fn stored() -> Option<Permission> {
    let text = std::fs::read_to_string(crate::home::state_dir().join("notifier.json")).ok()?;
    parse(&text)
}

/// The command that runs the helper in `mode` (`--check` or `--ask`),
/// writing its answer to `result`. The app goes through Launch Services,
/// as for a notification, so macOS sees CoderHelm (its name, its icon,
/// its permission).
pub fn helper_command(app: &Path, mode: &str, result: &Path) -> Command {
    if app.extension().is_some_and(|e| e == "app") {
        let mut c = Command::new("/usr/bin/open");
        c.args(["-g", "-n", "-a"])
            .arg(app)
            .arg("--args")
            .arg(mode)
            .arg("--result")
            .arg(result);
        c
    } else {
        let mut c = Command::new(app);
        c.arg(mode).arg("--result").arg(result);
        c
    }
}

fn result_path() -> PathBuf {
    static N: AtomicI64 = AtomicI64::new(0);
    let dir = crate::home::state_dir().join("notify");
    let _ = crate::home::private_dir(&dir);
    dir.join(format!(
        "perm-{}-{}.json",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    ))
}

/// Runs the helper in `mode` and waits up to `wait` for its answer. None:
/// no helper on this machine, or no answer in time.
fn run_helper(mode: &str, wait: Duration) -> Option<Permission> {
    if std::env::var("CODERHELM_NOTIFY").as_deref() == Ok("off") {
        return None;
    }
    let Tool::Helper(app) = notify::tool() else {
        return None;
    };
    let result = result_path();
    let _ = std::fs::remove_file(&result);
    let started = helper_command(&app, mode, &result)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn();
    let mut child = match started {
        Ok(c) => c,
        Err(e) => {
            crate::log::event("notify_permission_failed", &[("why", &e.to_string())]);
            return None;
        }
    };
    let until = Instant::now() + wait;
    let mut answer = None;
    loop {
        if let Ok(text) = std::fs::read_to_string(&result) {
            if !text.trim().is_empty() {
                answer = parse(&text);
                break;
            }
        }
        if Instant::now() >= until {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let _ = std::fs::remove_file(&result);
    // `open` returns at once; a stand-in may still be running.
    if !matches!(child.try_wait(), Ok(Some(_))) {
        let _ = child.kill();
    }
    let _ = child.wait();
    if let Some(p) = answer {
        crate::log::event("notify_permission", &[("mode", mode), ("is", p.code())]);
    }
    answer
}

/// How long a check may take (the helper starts, asks Notification Center
/// and quits within a second or two).
const CHECK_WAIT: Duration = Duration::from_secs(10);

/// The status now, read by the helper without asking anything; else what
/// it last wrote. None where the helper isn't what shows notifications
/// (Linux, a Mac without it).
pub fn check() -> Option<Permission> {
    if !matches!(notify::tool(), Tool::Helper(_)) {
        return None;
    }
    run_helper("--check", CHECK_WAIT).or_else(stored)
}

/// Asks macOS (its prompt, the first time) and waits up to `wait` for the
/// person's answer. With a zero wait the prompt shows and nobody waits.
pub fn ask(wait: Duration) -> Option<Permission> {
    if wait.is_zero() {
        let _ = std::thread::spawn(|| run_helper("--ask", Duration::from_secs(300)));
        return None;
    }
    run_helper("--ask", wait)
}

/// Opens System Settings at CoderHelm's notifications.
pub fn open_settings() -> Result<(), String> {
    let mut c = match std::env::var_os("CODERHELM_SETTINGS_OPENER").filter(|p| !p.is_empty()) {
        Some(p) => Command::new(p),
        None if cfg!(target_os = "macos") => Command::new("/usr/bin/open"),
        None => return Err("System Settings is a Mac's".into()),
    };
    let s = c
        .arg(SETTINGS_URL)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map_err(|e| format!("System Settings didn't open: {e}"))?;
    crate::log::event(
        "notify_settings_opened",
        &[("ok", &s.success().to_string())],
    );
    if s.success() {
        Ok(())
    } else {
        Err("System Settings didn't open".into())
    }
}

static LAST_CHECK: AtomicI64 = AtomicI64::new(0);

/// The daemon's side: reads the status again (on a thread, so the poll
/// never waits) when the last check is older than `every`, so the
/// heartbeat says what macOS says now, also after the person changed it in
/// System Settings.
pub fn refresh_every(every: Duration) {
    if !matches!(notify::tool(), Tool::Helper(_)) {
        return;
    }
    let now = chrono::Utc::now().timestamp();
    let last = LAST_CHECK.load(Ordering::SeqCst);
    if now - last < every.as_secs() as i64 {
        return;
    }
    if LAST_CHECK
        .compare_exchange(last, now, Ordering::SeqCst, Ordering::SeqCst)
        .is_ok()
    {
        std::thread::spawn(check);
    }
}

/// After System Settings opened at the dashboard's request: reads the
/// status every few seconds for a minute and a half, so the heartbeat says
/// "allowed" soon after the person switched it on.
pub fn watch_after_settings() {
    std::thread::spawn(|| {
        let until = Instant::now() + Duration::from_secs(90);
        while Instant::now() < until {
            std::thread::sleep(Duration::from_secs(3));
            if check() == Some(Permission::Allowed) {
                LAST_CHECK.store(chrono::Utc::now().timestamp(), Ordering::SeqCst);
                return;
            }
        }
    });
}

// ── The steps, while the person is here ──────────────────────────────────

/// What the steps use of the Mac, so each branch is tested with a stand-in.
pub trait Mac {
    fn check(&mut self) -> Option<Permission>;
    fn ask(&mut self, wait: Duration) -> Option<Permission>;
    fn open_settings(&mut self) -> Result<(), String>;
    /// One sample notification.
    fn sample(&mut self) -> Result<(), String>;
    fn sleep(&mut self, d: Duration);
}

/// The real Mac.
pub struct Real;

impl Mac for Real {
    fn check(&mut self) -> Option<Permission> {
        check()
    }
    fn ask(&mut self, wait: Duration) -> Option<Permission> {
        ask(wait)
    }
    fn open_settings(&mut self) -> Result<(), String> {
        open_settings()
    }
    fn sample(&mut self) -> Result<(), String> {
        notify::show(SAMPLE_TITLE, SAMPLE_BODY, "")
    }
    fn sleep(&mut self, d: Duration) {
        std::thread::sleep(d);
    }
}

/// The sample notification's words.
pub const SAMPLE_TITLE: &str = "CoderHelm is set up";
pub const SAMPLE_BODY: &str =
    "Notifications about runs on this Mac look like this. A click opens the run.";

/// How long the terminal waits for an answer to macOS's prompt.
pub const ASK_WAIT: Duration = Duration::from_secs(120);
/// How long it waits for the switch in System Settings.
pub const SETTINGS_WAIT: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_secs(2);

/// The line that says what to switch in System Settings.
pub const SWITCH_LINE: &str =
    "In System Settings > Notifications > CoderHelm, turn on Allow notifications and choose Banners.";

/// The prompt-or-settings steps. `waiting`: a person is at the terminal
/// (not `--yes`, not a pipe), so the terminal asks, opens System Settings
/// and waits; otherwise it only shows macOS's prompt and records the
/// status. Answers the status it ended with.
pub fn walk(mac: &mut dyn Mac, waiting: bool, out: &mut dyn Write) -> Option<Permission> {
    walk_with(mac, waiting, out, ASK_WAIT, SETTINGS_WAIT)
}

pub fn walk_with(
    mac: &mut dyn Mac,
    waiting: bool,
    out: &mut dyn Write,
    ask_wait: Duration,
    settings_wait: Duration,
) -> Option<Permission> {
    let mut p = mac.check();
    if p.is_none() {
        let _ = writeln!(
            out,
            "Notifications: CoderHelm's notifier didn't answer, so macOS's setting isn't known. Run coderhelm update, then coderhelm notifications fix."
        );
        return None;
    }
    if p == Some(Permission::NotAsked) {
        if waiting {
            let _ = writeln!(
                out,
                "Notifications: macOS is asking: choose Allow on the CoderHelm prompt (top right of your screen)."
            );
            let _ = out.flush();
            p = mac.ask(ask_wait).or_else(|| mac.check());
        } else {
            // The prompt shows; nobody waits for it here.
            mac.ask(Duration::ZERO);
            let _ = writeln!(
                out,
                "Notifications: macOS will ask whether CoderHelm may show them: choose Allow. Check any time: coderhelm notifications"
            );
            return p;
        }
    }
    match p {
        Some(Permission::Allowed) => {
            allowed(mac, out);
        }
        Some(Permission::NotAsked) => {
            let _ = writeln!(
                out,
                "Notifications: macOS's prompt went unanswered. When you're ready: coderhelm notifications fix"
            );
        }
        Some(Permission::BannersOff) => {
            let _ = writeln!(
                out,
                "Notifications: allowed, but their style is None, so they only collect in Notification Center and nothing shows on your screen."
            );
            if waiting {
                p = settings(mac, out, settings_wait).or(p);
            } else {
                let _ = writeln!(out, "{SWITCH_LINE} Or run: coderhelm notifications fix");
            }
        }
        Some(Permission::Denied) => {
            let _ = writeln!(
                out,
                "Notifications: off for CoderHelm on this Mac, and macOS won't ask again: only System Settings turns them on."
            );
            if waiting {
                p = settings(mac, out, settings_wait).or(p);
            } else {
                let _ = writeln!(out, "{SWITCH_LINE} Or run: coderhelm notifications fix");
            }
        }
        None => {}
    }
    p
}

fn allowed(mac: &mut dyn Mac, out: &mut dyn Write) {
    let _ = writeln!(
        out,
        "Notifications: allowed. Sending one now: \"{SAMPLE_TITLE}\"."
    );
    match mac.sample() {
        Ok(()) => {
            let _ = writeln!(out, "Shown. A click on one opens its run in CoderHelm.");
        }
        Err(why) => {
            let _ = writeln!(out, "It didn't show: {why}");
        }
    }
}

/// Opens System Settings at CoderHelm and waits for the switch.
fn settings(mac: &mut dyn Mac, out: &mut dyn Write, wait: Duration) -> Option<Permission> {
    match mac.open_settings() {
        Ok(()) => {
            let _ = writeln!(
                out,
                "System Settings is open at Notifications > CoderHelm. Turn on Allow notifications and choose Banners. Waiting up to {} seconds...",
                wait.as_secs()
            );
        }
        Err(why) => {
            let _ = writeln!(out, "{why}. {SWITCH_LINE}");
        }
    }
    let _ = out.flush();
    let mut waited = Duration::ZERO;
    let mut last = None;
    while waited < wait {
        mac.sleep(POLL);
        waited += POLL;
        last = mac.check();
        if last == Some(Permission::Allowed) {
            allowed(mac, out);
            return last;
        }
    }
    let _ = writeln!(
        out,
        "Still {}. When you've switched it: coderhelm notifications",
        last.map_or("not known", Permission::words)
    );
    last
}

/// `coderhelm notifications`: the status and what to do.
pub fn status_lines(p: Option<Permission>, tool: &Tool) -> Vec<String> {
    let mut v = Vec::new();
    match (p, tool) {
        (Some(p), _) => {
            v.push(format!("Notifications on this Mac: {}", p.words()));
            v.push(
                match p {
                    Permission::Allowed => "They show as CoderHelm's; a click opens the run. Send one: coderhelm notifications test",
                    Permission::Denied => "macOS won't ask again. Turn them on: coderhelm notifications fix",
                    Permission::NotAsked => "macOS hasn't asked yet. Ask now: coderhelm notifications fix",
                    Permission::BannersOff => "They only collect in Notification Center. Show them: coderhelm notifications fix",
                }
                .into(),
            );
        }
        (None, Tool::Helper(_)) => {
            v.push(
                "Notifications on this Mac: not known (CoderHelm's notifier didn't answer)".into(),
            );
            v.push("Run coderhelm update, then coderhelm notifications fix".into());
        }
        (None, t) => {
            v.push(format!("Notifications here: shown with {}", t.name()));
            v.push(if t.clickable() {
                "A click opens the run. Send one: coderhelm notifications test".into()
            } else {
                "A click opens nothing here. Everything is also in CoderHelm's bell. Send one: coderhelm notifications test".into()
            });
        }
    }
    v
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_helper_status_reads_as_four_states() {
        let r = |s: &str| parse(s);
        assert_eq!(
            r(r#"{"authorization":"authorized","alert_style":"banner","at":1}"#),
            Some(Permission::Allowed)
        );
        assert_eq!(
            r(r#"{"authorization":"authorized","alert_style":"alert"}"#),
            Some(Permission::Allowed)
        );
        assert_eq!(
            r(r#"{"authorization":"authorized","alert_style":"none"}"#),
            Some(Permission::BannersOff)
        );
        assert_eq!(r(r#"{"authorization":"denied"}"#), Some(Permission::Denied));
        assert_eq!(
            r("{\"authorization\":\"not_determined\",\"alert_style\":\"none\"}\n"),
            Some(Permission::NotAsked)
        );
        // A 0.1.4 helper's file (no style) and a notification's result.
        assert_eq!(
            r(r#"{"authorization":"authorized"}"#),
            Some(Permission::Allowed)
        );
        assert_eq!(r(r#"{"shown":true,"alert_style":"banner"}"#), None);
        assert_eq!(r("nope"), None);
        assert_eq!(r(r#"{"authorization":"maybe"}"#), None);
        assert_eq!(Permission::NotAsked.code(), "not_asked");
        assert_eq!(Permission::BannersOff.code(), "banners_off");
    }

    #[test]
    fn the_settings_address_opens_coderhelms_own_pane() {
        assert_eq!(
            SETTINGS_URL,
            "x-apple.systempreferences:com.apple.Notifications-Settings.extension?id=com.coderhelm.notifier"
        );
        let plist = include_str!("../notifier/Info.plist");
        assert!(plist.contains("<string>com.coderhelm.notifier</string>"));
    }

    #[test]
    fn the_helper_is_asked_through_launch_services() {
        let r = Path::new("/s/r.json");
        let c = helper_command(Path::new("/h/CoderHelm Notifier.app"), "--ask", r);
        assert_eq!(c.get_program(), "/usr/bin/open");
        let a: Vec<String> = c
            .get_args()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            a,
            [
                "-g",
                "-n",
                "-a",
                "/h/CoderHelm Notifier.app",
                "--args",
                "--ask",
                "--result",
                "/s/r.json"
            ]
        );
        let d = helper_command(Path::new("/h/stand-in"), "--check", r);
        assert_eq!(d.get_program(), "/h/stand-in");
    }

    #[test]
    fn the_signing_keeps_one_identity_across_versions() {
        let build = include_str!("../notifier/build.sh");
        assert!(
            build.contains(r#"-r='designated => identifier "com.coderhelm.notifier"'"#),
            "an ad hoc helper names its bundle id as its designated requirement"
        );
    }

    /// A Mac whose answers are written down in order.
    struct Stand {
        checks: Vec<Option<Permission>>,
        asked: Option<Permission>,
        log: Vec<String>,
        sample: Result<(), String>,
    }

    impl Stand {
        fn new(checks: &[Option<Permission>]) -> Self {
            Stand {
                checks: checks.iter().rev().copied().collect(),
                asked: None,
                log: vec![],
                sample: Ok(()),
            }
        }
    }

    impl Mac for Stand {
        fn check(&mut self) -> Option<Permission> {
            self.log.push("check".into());
            if self.checks.len() > 1 {
                self.checks.pop().flatten()
            } else {
                self.checks.last().copied().flatten()
            }
        }
        fn ask(&mut self, wait: Duration) -> Option<Permission> {
            self.log.push(format!("ask {}", wait.as_secs()));
            if wait.is_zero() {
                None
            } else {
                self.asked
            }
        }
        fn open_settings(&mut self) -> Result<(), String> {
            self.log.push("open settings".into());
            Ok(())
        }
        fn sample(&mut self) -> Result<(), String> {
            self.log.push("sample".into());
            self.sample.clone()
        }
        fn sleep(&mut self, _: Duration) {}
    }

    fn run(m: &mut Stand, waiting: bool) -> (Option<Permission>, String) {
        let mut out = Vec::new();
        let p = walk_with(m, waiting, &mut out, ASK_WAIT, Duration::from_secs(10));
        (p, String::from_utf8(out).unwrap())
    }

    #[test]
    fn not_asked_the_terminal_shows_the_prompt_and_waits_then_a_sample() {
        let mut m = Stand::new(&[Some(Permission::NotAsked)]);
        m.asked = Some(Permission::Allowed);
        let (p, out) = run(&mut m, true);
        assert_eq!(p, Some(Permission::Allowed));
        assert!(out.contains("macOS is asking: choose Allow"), "{out}");
        assert!(out.contains("Notifications: allowed"), "{out}");
        assert!(out.contains("CoderHelm is set up"), "{out}");
        assert_eq!(m.log, ["check", "ask 120", "sample"]);
    }

    #[test]
    fn already_allowed_says_so_and_sends_one() {
        let mut m = Stand::new(&[Some(Permission::Allowed)]);
        let (p, out) = run(&mut m, true);
        assert_eq!(p, Some(Permission::Allowed));
        assert_eq!(m.log, ["check", "sample"]);
        assert!(out.contains("Shown."), "{out}");
        m.sample = Err("macOS refused the notification: busy".into());
        let (_, out) = run(&mut m, true);
        assert!(out.contains("It didn't show: macOS refused"), "{out}");
    }

    #[test]
    fn denied_at_the_prompt_opens_settings_and_confirms_the_switch() {
        // Asked, the person chose Don't Allow; then they switch it on in
        // System Settings while the terminal waits.
        let mut m = Stand::new(&[
            Some(Permission::NotAsked),
            Some(Permission::Denied),
            Some(Permission::Denied),
            Some(Permission::Allowed),
        ]);
        m.asked = Some(Permission::Denied);
        let (p, out) = run(&mut m, true);
        assert_eq!(p, Some(Permission::Allowed));
        assert!(out.contains("macOS won't ask again"), "{out}");
        assert!(
            out.contains("System Settings is open at Notifications > CoderHelm"),
            "{out}"
        );
        assert!(out.contains("Turn on Allow notifications"), "{out}");
        assert!(out.contains("Notifications: allowed"), "{out}");
        assert_eq!(
            m.log,
            [
                "check",
                "ask 120",
                "open settings",
                "check",
                "check",
                "check",
                "sample"
            ]
        );
    }

    #[test]
    fn denied_before_opens_settings_and_says_when_it_stayed_off() {
        let mut m = Stand::new(&[Some(Permission::Denied)]);
        let (p, out) = run(&mut m, true);
        assert_eq!(p, Some(Permission::Denied));
        assert!(
            !m.log.iter().any(|l| l.starts_with("ask")),
            "never asked again"
        );
        assert!(m.log.contains(&"open settings".to_string()));
        assert_eq!(
            m.log.iter().filter(|l| *l == "check").count(),
            6,
            "every 2 s for 10 s"
        );
        assert!(out.contains("Still denied."), "{out}");
        assert!(!m.log.contains(&"sample".to_string()));
    }

    #[test]
    fn banners_off_says_so_and_waits_for_banners() {
        let mut m = Stand::new(&[Some(Permission::BannersOff), Some(Permission::Allowed)]);
        let (p, out) = run(&mut m, true);
        assert_eq!(p, Some(Permission::Allowed));
        assert!(out.contains("their style is None"), "{out}");
        assert!(m.log.contains(&"open settings".to_string()));
    }

    #[test]
    fn without_a_person_nothing_waits_but_the_status_is_recorded() {
        // --yes, or no terminal: the prompt shows, nobody waits.
        let mut m = Stand::new(&[Some(Permission::NotAsked)]);
        let (p, out) = run(&mut m, false);
        assert_eq!(p, Some(Permission::NotAsked));
        assert_eq!(m.log, ["check", "ask 0"]);
        assert!(out.contains("coderhelm notifications"), "{out}");
        // Denied: the line says what to switch, no window opens.
        let mut m = Stand::new(&[Some(Permission::Denied)]);
        let (p, out) = run(&mut m, false);
        assert_eq!(p, Some(Permission::Denied));
        assert_eq!(m.log, ["check"]);
        assert!(out.contains(SWITCH_LINE), "{out}");
        assert!(out.contains("coderhelm notifications fix"), "{out}");
    }

    #[test]
    fn an_unanswered_prompt_says_how_to_come_back() {
        let mut m = Stand::new(&[Some(Permission::NotAsked)]);
        m.asked = None;
        let (p, out) = run(&mut m, true);
        assert_eq!(p, Some(Permission::NotAsked));
        assert!(out.contains("went unanswered"), "{out}");
        assert!(out.contains("coderhelm notifications fix"), "{out}");
    }

    #[test]
    fn no_answer_from_the_helper_says_so() {
        let mut m = Stand::new(&[None]);
        let (p, out) = run(&mut m, true);
        assert_eq!(p, None);
        assert!(out.contains("didn't answer"), "{out}");
    }

    #[test]
    fn the_status_command_says_each_state_and_what_to_do() {
        let h = Tool::Helper("/x".into());
        let l = status_lines(Some(Permission::Denied), &h);
        assert_eq!(l[0], "Notifications on this Mac: denied");
        assert!(l[1].contains("coderhelm notifications fix"));
        assert_eq!(
            status_lines(Some(Permission::NotAsked), &h)[0],
            "Notifications on this Mac: not asked yet"
        );
        assert!(status_lines(Some(Permission::BannersOff), &h)[0].contains("banners are off"));
        assert!(status_lines(Some(Permission::Allowed), &h)[1].contains("notifications test"));
        assert!(status_lines(None, &h)[0].contains("not known"));
        let l = status_lines(None, &Tool::NotifySend { actions: true });
        assert_eq!(l[0], "Notifications here: shown with notify-send");
    }
}
