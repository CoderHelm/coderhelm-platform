//! Desktop notifications: a ticket key and fixed words, never a title, a
//! question or code (the lock screen may show them). A click opens the
//! notice's signed-in page. The only buttons are on a notification about a
//! copy the person took over (`crate::window`): they leave a note for the
//! background service, which checks the run again before it does anything.
//!
//! What shows them, first found first:
//! - macOS: `CoderHelm Notifier.app` (next to the binary, or in the
//!   CoderHelm folder), a small signed helper that posts through
//!   `UNUserNotificationCenter` and opens the link on a click; else
//!   `terminal-notifier` with `-open`; else `osascript`, which can't open
//!   anything on a click.
//! - Linux: `notify-send` with a default action and `--wait` where it has
//!   them (a click runs `xdg-open` on the link), else plain `notify-send`.
//!
//! A non-zero exit is logged and kept as the machine's notification health
//! (sent with each poll, shown on the settings page), and each notice from
//! the server is acknowledged as shown or not, with the tool that showed
//! it. Only the helper's "shown" is confirmed: it waits for Notification
//! Center's answer and writes it to a result file the runner reads
//! (`--result`); `osascript` and `terminal-notifier` exit 0 even when macOS
//! drops the notification. `CODERHELM_NOTIFY=off` (tests) turns them off;
//! `CODERHELM_NOTIFIER=<executable>` runs that executable as the helper
//! (same arguments, started directly: the end-to-end tests' stand-in).

use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::Mutex;
use std::time::Duration;

use runner_api::notify::{DesktopHealth, Notice};

/// A ticket key as shown: letters, digits, `-` and `#` only.
pub fn key(k: &str) -> String {
    runner_api::notify::shown_key(k)
}

/// The fixed words of a notice.
pub fn words(n: &Notice) -> (String, String) {
    n.words()
}

fn applescript_quote(s: &str) -> String {
    format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""))
}

/// The app name of the macOS helper.
pub const HELPER_APP: &str = "CoderHelm Notifier.app";

/// The helper's bundle, when installed: next to the binary (the release
/// archive), in `libexec` beside its `bin` (Homebrew), or in the CoderHelm
/// folder (the install script and updates).
pub fn helper() -> Option<PathBuf> {
    if !cfg!(target_os = "macos") {
        return None;
    }
    let exe = std::env::current_exe()
        .ok()
        .map(|e| std::fs::canonicalize(&e).unwrap_or(e));
    helper_in(exe.as_deref(), &crate::home::root())
}

/// Pure but for the file checks: where [`helper`] looks, first found first.
pub fn helper_places(exe: Option<&std::path::Path>, home: &std::path::Path) -> Vec<PathBuf> {
    let dir = exe.and_then(|e| e.parent());
    let beside = dir.map(|d| d.join(HELPER_APP));
    let libexec = dir
        .and_then(|d| d.parent())
        .map(|p| p.join("libexec").join(HELPER_APP));
    [beside, libexec, Some(home.join(HELPER_APP))]
        .into_iter()
        .flatten()
        .collect()
}

/// Launch Services' register tool.
pub const LSREGISTER: &str = "/System/Library/Frameworks/CoreServices.framework/Frameworks/LaunchServices.framework/Support/lsregister";

/// The commands that make macOS read a replaced helper bundle again (its
/// icon included): a new modification time, Launch Services told to
/// register it now, and the registrations of copies that are gone dropped
/// (several registered copies of one bundle id is how the wrong icon
/// sticks). macOS keeps an app's icon by bundle id and version; the bundle
/// carries the runner's version (notifier/build.sh), and a bundle replaced
/// in place would otherwise go on showing the old, blank one.
pub fn register_commands(app: &std::path::Path) -> Vec<Command> {
    let mut touch = Command::new("/usr/bin/touch");
    touch.arg(app);
    let mut ls = Command::new(LSREGISTER);
    ls.arg("-f").arg(app);
    let mut gc = Command::new(LSREGISTER);
    gc.arg("-gc");
    vec![touch, ls, gc]
}

/// Whether `app` may be registered from here: a development build or a
/// test registers only a copy in a temp folder (and a test never runs
/// lsregister at all), so a developer's Mac never collects stray copies of
/// the helper. Release builds register the install's.
pub fn may_register(app: &std::path::Path) -> bool {
    if cfg!(test) {
        return false;
    }
    if !cfg!(debug_assertions) {
        return true;
    }
    let canon = |p: &std::path::Path| std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
    let a = canon(app);
    [
        std::env::temp_dir(),
        PathBuf::from("/tmp"),
        PathBuf::from("/private/tmp"),
        PathBuf::from("/private/var/folders"),
    ]
    .iter()
    .any(|t| a.starts_with(canon(t)))
}

/// Runs [`register_commands`] on macOS; failures change nothing else.
pub fn register_helper(app: &std::path::Path) {
    if !cfg!(target_os = "macos") || !may_register(app) {
        return;
    }
    for mut c in register_commands(app) {
        let _ = c
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

/// The helper's executable inside its bundle.
pub const HELPER_EXE: &str = "Contents/MacOS/coderhelm-notifier";

fn helper_in(exe: Option<&std::path::Path>, home: &std::path::Path) -> Option<PathBuf> {
    helper_places(exe, home)
        .into_iter()
        .find(|p| p.join(HELPER_EXE).is_file())
}

/// What the helper wrote about its permission: `denied` when the person
/// turned CoderHelm's notifications off in System Settings.
fn helper_permission() -> Option<String> {
    let p = crate::home::state_dir().join("notifier.json");
    let v: serde_json::Value = serde_json::from_slice(&std::fs::read(p).ok()?).ok()?;
    v["authorization"].as_str().map(str::to_string)
}

fn on_path(name: &str) -> Option<PathBuf> {
    std::env::split_paths(&std::env::var_os("PATH")?)
        .map(|d| d.join(name))
        .find(|p| p.is_file())
}

/// The tool this machine shows notifications with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Tool {
    Helper(PathBuf),
    TerminalNotifier(PathBuf),
    Osascript,
    /// `notify-send`, and whether it has `--action` and `--wait`.
    NotifySend {
        actions: bool,
    },
}

impl Tool {
    pub fn name(&self) -> &'static str {
        match self {
            Tool::Helper(_) => "helper",
            Tool::TerminalNotifier(_) => "terminal-notifier",
            Tool::Osascript => "osascript",
            Tool::NotifySend { .. } => "notify-send",
        }
    }

    /// A click opens the notice's page.
    pub fn clickable(&self) -> bool {
        !matches!(self, Tool::Osascript | Tool::NotifySend { actions: false })
    }
}

/// The tool, found once.
pub fn tool() -> Tool {
    static FOUND: std::sync::OnceLock<Tool> = std::sync::OnceLock::new();
    FOUND
        .get_or_init(|| {
            if let Some(p) = std::env::var_os("CODERHELM_NOTIFIER").filter(|p| !p.is_empty()) {
                return Tool::Helper(PathBuf::from(p));
            }
            if cfg!(target_os = "macos") {
                if let Some(h) = helper() {
                    return Tool::Helper(h);
                }
                if let Some(t) = on_path("terminal-notifier") {
                    return Tool::TerminalNotifier(t);
                }
                Tool::Osascript
            } else {
                let help = Command::new("notify-send")
                    .arg("--help")
                    .stderr(Stdio::null())
                    .output()
                    .map(|o| String::from_utf8_lossy(&o.stdout).into_owned())
                    .unwrap_or_default();
                Tool::NotifySend {
                    actions: help.contains("--action") && help.contains("--wait"),
                }
            }
        })
        .clone()
}

/// The command that shows one notification with `tool`. The helper writes
/// what Notification Center answered to `result`.
pub fn command(
    tool: &Tool,
    title: &str,
    body: &str,
    link: &str,
    group: &str,
    result: &std::path::Path,
) -> Command {
    match tool {
        Tool::Helper(app) => {
            let args = [
                "--title", title, "--body", body, "--link", link, "--group", group,
            ];
            let result = result.to_string_lossy();
            if app.extension().is_some_and(|e| e == "app") {
                // Through Launch Services, so the notification is
                // CoderHelm's (its name and icon) and a click reaches the
                // helper again.
                let mut c = Command::new("/usr/bin/open");
                c.args(["-g", "-n", "-a"])
                    .arg(app)
                    .arg("--args")
                    .args(args)
                    .args(["--result", &result]);
                c
            } else {
                let mut c = Command::new(app);
                c.args(args).args(["--result", &result]);
                c
            }
        }
        Tool::TerminalNotifier(bin) => {
            let mut c = Command::new(bin);
            c.args(["-title", title, "-message", body, "-group", group]);
            if link.starts_with("https://") || link.starts_with("http://") {
                c.args(["-open", link]);
            }
            c
        }
        Tool::Osascript => {
            let script = format!(
                "display notification {} with title {}",
                applescript_quote(body),
                applescript_quote(title)
            );
            let mut c = Command::new("/usr/bin/osascript");
            c.args(["-e", &script]);
            c
        }
        Tool::NotifySend { actions } => {
            let mut c = Command::new("notify-send");
            // A unit started before the session imported its bus: the
            // standard session bus of this user.
            if std::env::var_os("DBUS_SESSION_BUS_ADDRESS").is_none() {
                if let Some(run) = std::env::var_os("XDG_RUNTIME_DIR") {
                    let bus = PathBuf::from(run).join("bus");
                    if bus.exists() {
                        c.env(
                            "DBUS_SESSION_BUS_ADDRESS",
                            format!("unix:path={}", bus.display()),
                        );
                    }
                }
            }
            c.arg("--app-name=CoderHelm");
            if *actions && !link.is_empty() {
                c.args(["--action=default=Open", "--wait"]);
            }
            c.args([title, body]);
            c
        }
    }
}

static HEALTH: Mutex<Option<DesktopHealth>> = Mutex::new(None);

/// The machine's notification health, as of the last notification.
pub fn health() -> DesktopHealth {
    let t = tool();
    let mut h = HEALTH
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
        .unwrap_or(DesktopHealth {
            ok: true,
            ..Default::default()
        });
    if let (Tool::Helper(_), Some(a)) = (&t, helper_permission()) {
        if a == "denied" {
            h.ok = false;
            h.reason = DENIED.into();
        }
    }
    if matches!(t, Tool::Helper(_)) {
        h.permission = crate::permission::stored()
            .map(|p| p.code().to_string())
            .unwrap_or_default();
    }
    h.tool = t.name().into();
    h.clickable = t.clickable();
    h
}

fn record(r: &Result<(), String>) {
    let t = tool();
    *HEALTH.lock().unwrap_or_else(|e| e.into_inner()) = Some(DesktopHealth {
        ok: r.is_ok(),
        reason: r.clone().err().unwrap_or_default(),
        tool: t.name().into(),
        clickable: t.clickable(),
        permission: String::new(),
    });
}

/// Shows one notification that opens `link` on a click. `Err` says why it
/// didn't show.
pub fn show(title: &str, body: &str, link: &str) -> Result<(), String> {
    deliver(title, body, link).map(|_| ())
}

/// How long the helper may take to say what Notification Center did (the
/// first time, macOS asks the person to allow CoderHelm meanwhile).
const HELPER_WAIT: Duration = Duration::from_secs(8);

/// The line when the person hasn't answered macOS's question yet.
pub const ASKING: &str = "macOS is asking whether CoderHelm may show notifications: choose Allow on that prompt, then send another test.";

/// The line when the person turned CoderHelm's notifications off.
pub const DENIED: &str = "Notifications are off for CoderHelm on this Mac: open System Settings > Notifications > CoderHelm and turn on Allow notifications.";

/// The line when banners are set to None.
pub const NO_BANNERS: &str = "CoderHelm's notifications are set to None on this Mac, so they only collect in Notification Center: open System Settings > Notifications > CoderHelm and choose Banners or Alerts.";

/// What the helper's result file says, as `deliver`'s answer.
pub fn helper_result(text: &str) -> Result<(), String> {
    let v: serde_json::Value = serde_json::from_str(text)
        .map_err(|_| "CoderHelm's notifier wrote an unreadable answer".to_string())?;
    if v["shown"] == true {
        if v["alert_style"] == "none" {
            return Err(NO_BANNERS.into());
        }
        return Ok(());
    }
    match v["authorization"].as_str() {
        Some("denied") => Err(DENIED.into()),
        Some("not_determined") => Err(ASKING.into()),
        _ => Err(format!(
            "macOS refused the notification: {}",
            v["error"].as_str().unwrap_or("no reason given")
        )),
    }
}

/// [`show`], answering which tool showed it (`helper`, `osascript`, ...).
pub fn deliver(title: &str, body: &str, link: &str) -> Result<&'static str, String> {
    deliver_with(title, body, link, None)
}

/// The helper's arguments for the buttons of a run's copy: `open` ("Open
/// Claude") or `again` ("Open again"), each with "Give it back".
fn buttons(tool: &Tool, run: Option<(&str, &str)>) -> Vec<String> {
    match (tool, run) {
        (Tool::Helper(_), Some((kind, run))) => {
            vec!["--buttons".into(), kind.into(), "--run".into(), run.into()]
        }
        _ => Vec::new(),
    }
}

/// No notification is shown: turned off, or a test with no stand-in for the
/// notifier.
pub fn off() -> bool {
    let set = |k: &str| std::env::var_os(k).is_some_and(|v| !v.is_empty());
    std::env::var("CODERHELM_NOTIFY").as_deref() == Ok("off")
        || (!set("CODERHELM_NOTIFIER") && (cfg!(test) || set("CODERHELM_NO_UNIT")))
}

/// [`deliver`], with buttons for a copy the person took over.
pub fn deliver_with(
    title: &str,
    body: &str,
    link: &str,
    run: Option<(&str, &str)>,
) -> Result<&'static str, String> {
    if off() {
        return Err("notifications are turned off on this machine".into());
    }
    let t = tool();
    let group = format!("coderhelm-{}", link.len() % 97);
    let result = crate::home::state_dir()
        .join("notify")
        .join(format!("{}.json", result_name()));
    if matches!(t, Tool::Helper(_)) {
        let _ = crate::home::private_dir(result.parent().expect("has a folder"));
    }
    let mut c = command(&t, title, body, link, &group, &result);
    c.args(buttons(&t, run));
    c.stdin(Stdio::null()).stderr(Stdio::null());
    let r = match &t {
        Tool::NotifySend { actions: true } if !link.is_empty() => wait_for_click(c, link),
        _ => c
            .stdout(Stdio::null())
            .status()
            .map_err(|e| format!("{} didn't start: {e}", t.name()))
            .and_then(|s| {
                if s.success() {
                    Ok(())
                } else {
                    Err(format!(
                        "{} exited {}",
                        t.name(),
                        s.code().map_or("on a signal".into(), |c| c.to_string())
                    ))
                }
            }),
    };
    let (r, answered) = match (r, &t) {
        (Ok(()), Tool::Helper(_)) => match wait_for_helper(&result) {
            Ok(a) => (a, true),
            Err(why) => (Err(why), false),
        },
        (r, _) => (r, true),
    };
    if let Err(why) = &r {
        crate::log::event("notify_failed", &[("tool", t.name()), ("why", why)]);
    } else {
        crate::log::event("notify_shown", &[("tool", t.name())]);
    }
    // A helper that gave no answer in time says nothing about macOS's
    // setting: the health it last had stays, and it is "couldn't check".
    if answered {
        crate::unknown::set(crate::unknown::Check::Other, "desktop notifications", None);
        record(&r);
    } else {
        crate::unknown::set(
            crate::unknown::Check::Other,
            "desktop notifications",
            r.as_ref().err().map(String::as_str),
        );
    }
    r.map(|_| t.name())
}

/// A fresh result file name: the time, this process and a counter.
fn result_name() -> String {
    static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!(
        "{t}-{}-{}",
        std::process::id(),
        N.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    )
}

/// The helper's answer, waited for: its result file, else its permission
/// file ([`helper_permission`]) once the wait is over. `Err` when neither
/// says anything (a slow or stopped helper): no answer, not "asking".
fn wait_for_helper(result: &std::path::Path) -> Result<Result<(), String>, String> {
    let until = std::time::Instant::now() + HELPER_WAIT;
    loop {
        if let Ok(text) = std::fs::read_to_string(result) {
            if !text.trim().is_empty() {
                let _ = std::fs::remove_file(result);
                return Ok(helper_result(&text));
            }
        }
        if std::time::Instant::now() >= until {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    late_answer(helper_permission().as_deref())
}

/// What a helper that didn't answer in time leaves to go on: macOS's
/// setting as it last wrote it. Only "denied" and "not asked yet" are
/// answers; anything else is no answer.
pub fn late_answer(permission: Option<&str>) -> Result<Result<(), String>, String> {
    match permission {
        Some("denied") => Ok(Err(DENIED.into())),
        Some("not_determined") => Ok(Err(ASKING.into())),
        Some("authorized") => {
            Err("CoderHelm's notifier didn't say in time whether macOS showed it".into())
        }
        _ => Err("CoderHelm's notifier didn't answer in time".into()),
    }
}

/// `notify-send --wait`: it waits until the notification closes. A quick
/// non-zero exit is a failure; still running after a second, it showed.
/// The rest is waited for on a thread, and a click on its default action
/// opens the link.
fn wait_for_click(mut c: Command, link: &str) -> Result<(), String> {
    let mut child = c
        .stdout(Stdio::piped())
        .spawn()
        .map_err(|e| format!("notify-send didn't start: {e}"))?;
    let until = std::time::Instant::now() + Duration::from_secs(1);
    while std::time::Instant::now() < until {
        match child.try_wait() {
            Ok(Some(s)) if !s.success() => {
                return Err(format!(
                    "notify-send exited {}",
                    s.code().map_or("on a signal".into(), |c| c.to_string())
                ))
            }
            Ok(Some(_)) => break,
            Ok(None) => std::thread::sleep(Duration::from_millis(50)),
            Err(e) => return Err(e.to_string()),
        }
    }
    let link = link.to_string();
    std::thread::spawn(move || {
        let out = child.wait_with_output();
        if let Ok(o) = out {
            if String::from_utf8_lossy(&o.stdout).trim() == "default" {
                open(&link);
            }
        }
    });
    Ok(())
}

/// The first notification, shown at the end of `coderhelm setup` while the
/// person is at the machine: macOS asks to allow CoderHelm's notifications
/// then, not later when a run needs them and nobody is looking. Says in one
/// line where they will show and what a click does, or why they can't.
pub fn first_run() -> String {
    let (title, body) = runner_api::notify::words("ready", "");
    let t = tool();
    match show(&title, &body, "") {
        Ok(()) => first_run_line(&t, cfg!(target_os = "macos")).to_string(),
        Err(why) => format!("Desktop notifications can't show here ({why}). {OFF_LINE}"),
    }
}

/// What reaches the person while none of their machines can show
/// notifications: the server emails each moment it would have shown at
/// once, a run waiting for their yes included
/// (`common::local_runs::send::desktop_off`), and keeps every one in the bell.
pub const OFF_LINE: &str = "While none of your machines can show them, CoderHelm emails you each one at once instead, a ticket waiting for your yes to start included, and every one is in CoderHelm's bell.";

/// Pure: the setup line for a notification that showed with `t`.
pub fn first_run_line(t: &Tool, mac: bool) -> &'static str {
    match (t.clickable(), mac && matches!(t, Tool::Helper(_))) {
        (true, true) => "Notifications: on. A click opens the run in CoderHelm. If macOS asks, choose Allow.",
        (true, false) => "Notifications: on. A click opens the run in CoderHelm.",
        (false, _) => "Notifications: on, but a click opens nothing here. Everything is also in CoderHelm's bell.",
    }
}

/// Opens a page in the person's browser (signed-in pages only: the
/// server's links).
pub fn open(link: &str) -> bool {
    if !(link.starts_with("https://") || link.starts_with("http://")) {
        return false;
    }
    let bin = if cfg!(target_os = "macos") {
        "/usr/bin/open"
    } else {
        "xdg-open"
    };
    Command::new(bin)
        .arg(link)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

/// Puts `text` on the clipboard; false when nothing here can. Over SSH the
/// person's own terminal is asked (OSC 52): this machine's clipboard isn't
/// the one in front of them.
pub fn copy(text: &str) -> bool {
    use std::io::Write;
    if std::env::var_os("SSH_CONNECTION").is_some() {
        use base64::Engine;
        let b = base64::engine::general_purpose::STANDARD.encode(text);
        let mut o = std::io::stdout();
        return write!(o, "\x1b]52;c;{b}\x07")
            .and_then(|_| o.flush())
            .is_ok();
    }
    let tools: &[(&str, &[&str])] = if cfg!(target_os = "macos") {
        &[("/usr/bin/pbcopy", &[])]
    } else {
        &[
            ("wl-copy", &[]),
            ("xclip", &["-selection", "clipboard"]),
            ("xsel", &["--clipboard", "--input"]),
        ]
    };
    tools.iter().any(|(bin, args)| {
        let Ok(mut c) = Command::new(bin)
            .args(*args)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
        else {
            return false;
        };
        let wrote = c
            .stdin
            .take()
            .is_some_and(|mut i| i.write_all(text.as_bytes()).is_ok());
        c.wait().is_ok_and(|s| s.success()) && wrote
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_helper_that_is_slow_is_no_answer_not_asking() {
        assert_eq!(late_answer(Some("denied")), Ok(Err(DENIED.to_string())));
        assert_eq!(
            late_answer(Some("not_determined")),
            Ok(Err(ASKING.to_string()))
        );
        // No permission file, an unreadable one, or "authorized" with no
        // result: couldn't check, never "macOS is asking".
        assert!(late_answer(None).is_err());
        assert!(late_answer(Some("authorized")).is_err());
        assert!(late_answer(Some("something new")).is_err());
    }

    #[test]
    fn only_the_key_and_fixed_words() {
        let n = Notice {
            id: "n1".into(),
            kind: "needs_answer".into(),
            ticket_key: "ACME-412\" & do shell script \"x".into(),
            run_id: "r".into(),
            link: "https://app.coderhelm.com/foryou/answer?run=r".into(),
            moment: None,
            also: vec![],
        };
        let (t, b) = words(&n);
        assert_eq!(t, "ACME-412doshellscriptx needs your answer");
        assert_eq!(b, "CoderHelm asked a question.");
        assert_eq!(applescript_quote("a\"b"), "\"a\\\"b\"");
    }

    fn args(c: &Command) -> Vec<String> {
        c.get_args()
            .map(|a| a.to_string_lossy().into_owned())
            .collect()
    }

    #[test]
    fn a_click_opens_the_link_where_the_tool_can() {
        let link = "https://app.example.com/runs/detail?id=r";
        let tn = command(
            &Tool::TerminalNotifier("/opt/homebrew/bin/terminal-notifier".into()),
            "T",
            "B",
            link,
            "g",
            std::path::Path::new("/r.json"),
        );
        let a = args(&tn);
        assert!(a.windows(2).any(|w| w == ["-open", link]));
        let r = std::path::Path::new("/r.json");
        let ns = command(&Tool::NotifySend { actions: true }, "T", "B", link, "g", r);
        let a = args(&ns);
        assert!(
            a.contains(&"--action=default=Open".to_string()) && a.contains(&"--wait".to_string())
        );
        let old = command(&Tool::NotifySend { actions: false }, "T", "B", link, "g", r);
        assert!(!args(&old).contains(&"--wait".to_string()));
        let h = command(
            &Tool::Helper("/x/CoderHelm Notifier.app".into()),
            "T",
            "B",
            link,
            "g",
            r,
        );
        let a = args(&h);
        assert!(a.windows(2).any(|w| w == ["--link", link]));
        assert!(a.windows(2).any(|w| w == ["--result", "/r.json"]));
        assert_eq!(h.get_program(), "/usr/bin/open");
        // A plain executable (the tests' stand-in) runs directly.
        let d = command(&Tool::Helper("/x/notifier".into()), "T", "B", link, "g", r);
        assert_eq!(d.get_program(), "/x/notifier");
        assert!(Tool::Helper("/x".into()).clickable() && !Tool::Osascript.clickable());
    }

    #[test]
    fn the_setup_line_says_what_a_click_does() {
        let h = Tool::Helper("/x".into());
        assert!(first_run_line(&h, true).contains("choose Allow"));
        assert!(!first_run_line(&Tool::NotifySend { actions: true }, false).contains("Allow"));
        assert!(first_run_line(&Tool::Osascript, true).contains("bell"));
    }

    #[test]
    fn the_helper_is_found_beside_the_binary_in_libexec_or_home() {
        let p = helper_places(
            Some(std::path::Path::new(
                "/opt/homebrew/Cellar/coderhelm/0.2.0/bin/coderhelm",
            )),
            std::path::Path::new("/Users/dana/.coderhelm"),
        );
        assert_eq!(
            p,
            [
                PathBuf::from("/opt/homebrew/Cellar/coderhelm/0.2.0/bin").join(HELPER_APP),
                PathBuf::from("/opt/homebrew/Cellar/coderhelm/0.2.0/libexec").join(HELPER_APP),
                PathBuf::from("/Users/dana/.coderhelm").join(HELPER_APP),
            ]
        );
    }

    #[test]
    fn a_failed_tool_says_why() {
        // A tool that exits 1 (as notify-send does without a session bus).
        let mut c = Command::new("/bin/sh");
        c.args(["-c", "exit 1"]);
        let s = c.status().unwrap();
        assert!(!s.success() && s.code() == Some(1));
    }

    #[test]
    fn the_helper_answer_says_what_to_do() {
        assert_eq!(
            helper_result(r#"{"shown":true,"alert_style":"banner"}"#),
            Ok(())
        );
        assert_eq!(
            helper_result(r#"{"shown":true,"alert_style":"none"}"#),
            Err(NO_BANNERS.into())
        );
        assert_eq!(
            helper_result(r#"{"shown":false,"authorization":"denied"}"#),
            Err(DENIED.into())
        );
        assert_eq!(
            helper_result(r#"{"shown":false,"authorization":"not_determined"}"#),
            Err(ASKING.into())
        );
        assert!(
            helper_result(r#"{"shown":false,"authorization":"authorized","error":"busy"}"#)
                .unwrap_err()
                .contains("busy")
        );
        assert!(helper_result("nope").is_err());
        assert!(DENIED.contains("System Settings > Notifications > CoderHelm"));
    }

    #[test]
    fn a_replaced_helper_is_registered_again_for_its_icon() {
        let app = std::path::Path::new("/Users/dana/.coderhelm/CoderHelm Notifier.app");
        let c = register_commands(app);
        assert_eq!(c[0].get_program(), "/usr/bin/touch");
        assert_eq!(c[1].get_program(), LSREGISTER);
        assert_eq!(
            args(&c[1]),
            ["-f", "/Users/dana/.coderhelm/CoderHelm Notifier.app"]
        );
        assert_eq!(args(&c[2]), ["-gc"]);
        // A test never registers anything on the Mac it runs on.
        assert!(!may_register(app));
        assert!(!may_register(&std::env::temp_dir().join(HELPER_APP)));
    }

    #[test]
    fn the_helper_carries_the_runner_version_so_its_icon_is_read_again() {
        let build = include_str!("../notifier/build.sh");
        assert!(build.contains("plutil -replace CFBundleVersion -string \"$version\""));
        assert!(build.contains("plutil -replace CFBundleShortVersionString -string \"$version\""));
        assert!(build.contains("\"$lsregister\" -u \"$app\""));
        // Built on macOS: the stamped bundle says this runner's version.
        if cfg!(target_os = "macos") && std::path::Path::new("/usr/bin/plutil").exists() {
            let dir = std::env::temp_dir().join(format!("chnotif-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            let f = dir.join("Info.plist");
            std::fs::write(&f, include_str!("../notifier/Info.plist")).unwrap();
            for key in ["CFBundleShortVersionString", "CFBundleVersion"] {
                let ok = Command::new("/usr/bin/plutil")
                    .args(["-replace", key, "-string", crate::home::VERSION])
                    .arg(&f)
                    .status()
                    .unwrap()
                    .success();
                assert!(ok);
            }
            let o = Command::new("/usr/bin/plutil")
                .args(["-extract", "CFBundleVersion", "raw"])
                .arg(&f)
                .output()
                .unwrap();
            let _ = std::fs::remove_dir_all(&dir);
            assert_eq!(
                String::from_utf8_lossy(&o.stdout).trim(),
                crate::home::VERSION
            );
        }
    }

    #[test]
    fn the_helper_names_its_icon() {
        let plist = include_str!("../notifier/Info.plist");
        assert!(plist.contains("<key>CFBundleIconFile</key><string>AppIcon</string>"));
        let build = include_str!("../notifier/build.sh");
        assert!(build.contains("Contents/Resources/AppIcon.icns"));
    }
}
