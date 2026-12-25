//! "Work on it in Claude Code" on the run page: a terminal window with
//! Claude, on this machine, with nothing typed (`runner_api::open_here`).
//!
//! - The server names a run and nothing else. The run is looked up in this
//!   machine's own record of copies (`crate::handover`) and opens only when
//!   the copy is here and belongs to the person this machine is connected
//!   as.
//! - What opens is always the same small file ([`window_file`]): it starts
//!   CoderHelm and holds no run, no title and nothing the server said. Which
//!   run it is waits in a private folder, and `coderhelm` in the window
//!   takes it from there ([`cmd_asked`]).
//! - No window over a locked screen, with nobody at the desktop, on Linux,
//!   or with "Open Claude on this Mac from a run's page" off: a
//!   notification instead, whose buttons do the same.
//! - One window per run. While Claude is open for it a [`Seat`] is held with
//!   a file lock, so a crash or a closed window frees it by itself; one that
//!   was freed without a proper end is said: "SHOP-412 is still yours."
//!
//! `CODERHELM_WINDOW_OPENER=<executable>` (tests) is run in place of
//! `/usr/bin/open`, and `CODERHELM_SCREEN=ready|locked` answers for the
//! screen. A unit test, or anything with `CODERHELM_NO_UNIT` set, never
//! opens a real window.

use std::collections::HashSet;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Mutex;
use std::time::Duration;

use runner_api::open_here::{CopyHere, CopyStep, NoWindow, OpenAsk};
use serde::{Deserialize, Serialize};

use crate::api::Api;
use crate::handover::{self, Handed};
use crate::{home, log, notify};

/// A window that hasn't started CoderHelm after this long isn't coming.
const COMES_WITHIN_SECS: i64 = 45;

fn dir() -> PathBuf {
    home::state_dir().join("window")
}

/// A run id as a file name; `None` when it isn't one.
fn name(run_id: &str) -> Option<&str> {
    let ok = |c: char| c.is_ascii_alphanumeric() || matches!(c, '-' | '_');
    (!run_id.is_empty() && run_id.len() <= 80 && run_id.chars().all(ok)).then_some(run_id)
}

fn file(run_id: &str, kind: &str) -> Option<PathBuf> {
    Some(dir().join(format!("{}.{kind}", name(run_id)?)))
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

fn age(p: &Path) -> Option<i64> {
    std::fs::symlink_metadata(p).ok().map(|m| now() - m.mtime())
}

/// The runs with a file of `kind`.
fn runs_with(kind: &str) -> Vec<String> {
    let Ok(rd) = std::fs::read_dir(dir()) else {
        return Vec::new();
    };
    rd.flatten()
        .filter_map(|e| {
            let n = e.file_name().to_string_lossy().to_string();
            let run = n.strip_suffix(kind)?.strip_suffix('.')?;
            name(run).map(str::to_string)
        })
        .collect()
}

// ── What this machine remembers of a run's window ──────────────────────

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Known {
    /// The run's signed-in page, from its offer.
    #[serde(default)]
    link: String,
    /// No window came the last time one was asked for.
    #[serde(default)]
    why: Option<NoWindow>,
    /// Why giving it back from the page didn't go through the last time.
    #[serde(default)]
    back_failed: String,
    #[serde(default)]
    back_again: bool,
    /// The run page asked to open it: the page follows it, so the poll names
    /// it among the first.
    #[serde(default)]
    pressed: bool,
    /// There is no copy here, and why none could be had.
    #[serde(default)]
    failed: String,
    /// The run page's last press ([`OpenAsk::ask`]).
    #[serde(default)]
    ask: String,
}

fn known(run_id: &str) -> Known {
    file(run_id, "json")
        .and_then(|p| std::fs::read(p).ok())
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default()
}

fn remember(run_id: &str, change: impl FnOnce(&mut Known)) {
    let Some(p) = file(run_id, "json") else {
        return;
    };
    let before = known(run_id);
    let mut k = before.clone();
    change(&mut k);
    if k != before {
        let _ = home::write_private(&p, &serde_json::to_vec(&k).unwrap_or_default());
    }
}

/// Keeps the run's page address, for the notifications about its copy.
pub fn remember_link(run_id: &str, link: &str) {
    if link.starts_with("https://") || link.starts_with("http://") {
        remember(run_id, |k| k.link = link.to_string());
    }
}

/// A round of the run leaves its copy here: what was said of an earlier one
/// is over.
pub fn new_copy_comes(run_id: &str) {
    remember(run_id, |k| {
        k.why = None;
        k.failed.clear();
    });
}

// ── The seat: Claude is open for a run ─────────────────────────────────

/// What the window with Claude is doing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Step {
    /// Claude is open.
    Claude,
    /// Claude was left; the window asks what to do with the work.
    Asking,
    /// The work is on its way to the branch.
    Sending,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
struct SeatFile {
    step: Step,
    /// It ended properly, or its end was already said.
    #[serde(default)]
    ended: bool,
}

/// Held by the one window that has Claude open for a run. The lock goes with
/// the process, however it ends.
pub struct Seat {
    file: File,
    run_id: String,
    step: Step,
}

fn lock(f: &File, how: libc::c_int) -> bool {
    // SAFETY: flock on a descriptor this File owns.
    unsafe { libc::flock(f.as_raw_fd(), how | libc::LOCK_NB) == 0 }
}

impl Seat {
    /// The run's seat, or `None` when another window has it.
    pub fn take(run_id: &str) -> Option<Seat> {
        let p = file(run_id, "seat")?;
        home::private_dir(&dir()).ok()?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(p)
            .ok()?;
        // The background service looks at a seat for a moment too.
        let free = (0..20).any(|i| {
            if i > 0 {
                std::thread::sleep(Duration::from_millis(15));
            }
            lock(&file, libc::LOCK_EX)
        });
        if !free {
            return None;
        }
        let mut seat = Seat {
            file,
            run_id: run_id.to_string(),
            step: Step::Claude,
        };
        seat.write(false);
        remember(run_id, |k| {
            k.why = None;
            k.failed.clear();
            k.back_failed.clear();
        });
        Some(seat)
    }

    fn write(&mut self, ended: bool) {
        let b = serde_json::to_vec(&SeatFile {
            step: self.step,
            ended,
        })
        .unwrap_or_default();
        let _ = self.file.seek(SeekFrom::Start(0));
        let _ = self.file.set_len(0);
        let _ = self.file.write_all(&b);
    }

    /// What the window does from here on.
    pub fn step(&mut self, step: Step) {
        self.step = step;
        self.write(false);
        // Back in Claude: what the page asked for was answered with that.
        if step == Step::Claude {
            if let Some(p) = file(&self.run_id, "back") {
                home::remove(&p);
            }
        }
    }

    /// The person is done in this window, one way or the other.
    pub fn leave(mut self) {
        self.write(true);
        if let Some(p) = file(&self.run_id, "back") {
            home::remove(&p);
        }
    }
}

/// What the window that has `run_id` open is doing; `None` when none has.
pub fn seated(run_id: &str) -> Option<Step> {
    match look(run_id)? {
        (true, f) => Some(f.map_or(Step::Claude, |f| f.step)),
        _ => None,
    }
}

/// Whether the seat's file is held, and what it says.
fn look(run_id: &str) -> Option<(bool, Option<SeatFile>)> {
    let mut f = File::open(file(run_id, "seat")?).ok()?;
    let held = !lock(&f, libc::LOCK_SH);
    let mut b = Vec::new();
    let _ = f.read_to_end(&mut b);
    Some((held, serde_json::from_slice(&b).ok()))
}

/// "Give it back" was pressed on the run page while Claude was open: the
/// summary in the window starts on it.
pub fn page_asked(run_id: &str) -> bool {
    file(run_id, "back").is_some_and(|p| p.exists())
}

/// The run page's "Give it back" while a window has the run: the answer is
/// asked for there, and nothing is sent. False when no window has it.
pub fn give_back_waits(run_id: &str) -> bool {
    if seated(run_id).is_none() {
        return false;
    }
    if let Some(p) = file(run_id, "back") {
        let _ = home::write_private(&p, b"");
    }
    if let Some(h) = handover::load(run_id) {
        let k = notify::key(&h.ticket);
        say(
            &h,
            &format!("Give {k} back?"),
            "Leave Claude in its window and say what happens to your work there.",
            Buttons::None,
        );
    }
    true
}

// ── Rounds that work here ──────────────────────────────────────────────

static ROUNDS: Mutex<Option<HashSet<String>>> = Mutex::new(None);

/// The runs whose round this service holds now.
pub fn rounds(held: impl Iterator<Item = String>) {
    *ROUNDS.lock().unwrap_or_else(|e| e.into_inner()) = Some(held.collect());
}

/// Whether a round of the run works here, or left something that still goes
/// up. The history alone says nothing once a service holds the rounds: it
/// also names one that a crash ended.
pub(crate) fn round_here(run_id: &str) -> bool {
    let left = crate::run::journal_path(run_id);
    if !matches!(std::fs::symlink_metadata(left), Err(e) if e.kind() == std::io::ErrorKind::NotFound)
    {
        return true;
    }
    match &*ROUNDS.lock().unwrap_or_else(|e| e.into_inner()) {
        Some(held) => held.contains(run_id),
        None => {
            let e = crate::runs::find(&crate::runs::list(), run_id).unwrap_or_default();
            crate::take_session::works(&e)
        }
    }
}

// ── Work on its way with no window ─────────────────────────────────────

static SENDING: Mutex<Option<HashSet<String>>> = Mutex::new(None);

fn sending(run_id: &str) -> bool {
    let s = SENDING.lock().unwrap_or_else(|e| e.into_inner());
    s.as_ref().is_some_and(|s| s.contains(run_id))
}

/// A give-back from the page was heard and is being looked at, from here
/// until [`back_done`]: the next poll already says so.
pub fn back_heard(run_id: &str) {
    back_failed(run_id, "", false);
    set_sending(run_id, true);
}

pub fn back_done(run_id: &str) {
    set_sending(run_id, false);
}

fn set_sending(run_id: &str, on: bool) {
    let mut s = SENDING.lock().unwrap_or_else(|e| e.into_inner());
    let s = s.get_or_insert_with(HashSet::new);
    if on {
        s.insert(run_id.to_string());
    } else {
        s.remove(run_id);
    }
}

/// Runs `f` with the run shown as being put on its branch.
pub fn while_sending<T>(run_id: &str, f: impl FnOnce() -> T) -> T {
    set_sending(run_id, true);
    let r = f();
    set_sending(run_id, false);
    r
}

/// Keeps why a give-back asked for on the page didn't go through, for the
/// page to say, and whether trying again can help; empty once one did.
pub fn back_failed(run_id: &str, why: &str, again: bool) {
    remember(run_id, |k| {
        k.back_failed = why.chars().take(500).collect();
        k.back_again = again;
    });
}

/// How the copies kept here are doing, for the poll, which names ten. First
/// those the page asked to open, then a run it asked for that has none.
pub fn copies(kept: &[Handed]) -> Vec<CopyHere> {
    let mut asked = runs_with("json");
    asked.retain(|r| known(r).pressed);
    let (mut first, rest): (Vec<&Handed>, Vec<&Handed>) =
        kept.iter().partition(|h| asked.contains(&h.run_id));
    first.truncate(10);
    let none = asked
        .iter()
        .filter(|r| !kept.iter().any(|h| h.run_id == **r))
        .filter_map(|r| without(r));
    let mut v: Vec<CopyHere> = first.into_iter().map(here).chain(none).collect();
    v.extend(rest.into_iter().map(here));
    v.truncate(10);
    v
}

fn here(h: &Handed) -> CopyHere {
    let k = known(&h.run_id);
    let step = match seated(&h.run_id) {
        Some(Step::Claude) => CopyStep::Open,
        Some(Step::Asking) => CopyStep::Asking,
        Some(Step::Sending) => CopyStep::Sending,
        None if sending(&h.run_id) => CopyStep::Sending,
        None if coming(&h.run_id) => CopyStep::Opening,
        None if k.why.is_some() => CopyStep::NotOpened,
        None => CopyStep::Kept,
    };
    CopyHere {
        run_id: h.run_id.clone(),
        step,
        why: k.why.filter(|_| step == CopyStep::NotOpened),
        failed: k.failed,
        no_copy: String::new(),
        back_asked: page_asked(&h.run_id),
        back_failed: k.back_failed,
        back_again: k.back_again,
    }
}

/// A run the page asked for that has no copy here: on its way, or why not,
/// for a day. `None` when there is nothing to say.
fn without(run_id: &str) -> Option<CopyHere> {
    let k = known(run_id);
    let comes = file(run_id, "want").is_some_and(|p| p.exists())
        || coming(run_id)
        || seated(run_id).is_some();
    let said = file(run_id, "json").and_then(|p| age(&p));
    if !comes && (k.why.is_none() || said.is_none_or(|a| a > 86_400)) {
        return None;
    }
    Some(CopyHere {
        run_id: run_id.to_string(),
        step: if comes {
            CopyStep::Opening
        } else {
            CopyStep::NotOpened
        },
        why: k.why.filter(|_| !comes),
        failed: if comes { String::new() } else { k.failed },
        no_copy: if !comes && handover::none_on_disk(run_id) {
            k.ask
        } else {
            String::new()
        },
        ..Default::default()
    })
}

/// How long the next poll may wait: the page follows a window that opens or
/// work on its way closely, and an open one now and then.
pub fn poll_wait(copies: &[CopyHere], most: u64) -> u64 {
    let of = |s: CopyStep| match s {
        CopyStep::Opening | CopyStep::Sending => 2,
        CopyStep::Open | CopyStep::Asking => 10,
        _ => most,
    };
    copies.iter().map(|c| of(c.step)).min().unwrap_or(most)
}

// ── The screen and the terminal ────────────────────────────────────────

fn stand_in() -> Option<PathBuf> {
    std::env::var_os("CODERHELM_WINDOW_OPENER")
        .filter(|p| !p.is_empty())
        .map(PathBuf::from)
}

/// Whether `ioreg` says the screen is locked; `None` when it doesn't say.
fn locked_in(ioreg: &str) -> Option<bool> {
    let after = ioreg.split("<key>IOConsoleLocked</key>").nth(1)?;
    let v = after.trim_start();
    if v.starts_with("<true/>") {
        Some(true)
    } else if v.starts_with("<false/>") {
        Some(false)
    } else {
        None
    }
}

/// Why no window may open here now, if none may.
fn no_window() -> Option<NoWindow> {
    if stand_in().is_some() {
        return match std::env::var("CODERHELM_SCREEN").as_deref() {
            Ok("locked") => Some(NoWindow::Locked),
            _ => None,
        };
    }
    if !cfg!(target_os = "macos") {
        return Some(NoWindow::NoWindows);
    }
    // SAFETY: getuid has no preconditions.
    let me = unsafe { libc::getuid() };
    // Somebody else, or nobody, is signed in at the screen.
    if std::fs::metadata("/dev/console").map(|m| m.uid()).ok() != Some(me) {
        return Some(NoWindow::Locked);
    }
    let said = Command::new("/usr/sbin/ioreg")
        .args(["-n", "Root", "-d1", "-a"])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .ok()
        .and_then(|o| locked_in(&String::from_utf8_lossy(&o.stdout)));
    // A screen that doesn't say counts as locked.
    (said != Some(false)).then_some(NoWindow::Locked)
}

/// The terminals a window may open in: a fixed list, by bundle id.
const TERMINALS: [(&str, &str); 2] = [
    ("Apple_Terminal", "com.apple.Terminal"),
    ("iTerm.app", "com.googlecode.iterm2"),
];

/// The terminal's name in this process's environment, if it is one of
/// [`TERMINALS`].
fn terminal_of(term_program: &str, lc_terminal: &str) -> Option<&'static str> {
    // tmux says its own name, and passes iTerm's on in LC_TERMINAL.
    let said = if term_program == "tmux" && lc_terminal == "iTerm2" {
        "iTerm.app"
    } else {
        term_program
    };
    TERMINALS.iter().find(|(n, _)| *n == said).map(|(n, _)| *n)
}

/// Remembers the terminal the person uses CoderHelm in.
pub fn note_terminal() {
    // SAFETY: isatty has no preconditions.
    if unsafe { libc::isatty(0) } != 1 || std::env::var_os("SSH_CONNECTION").is_some() {
        return;
    }
    let env = |k: &str| std::env::var(k).unwrap_or_default();
    let Some(t) = terminal_of(&env("TERM_PROGRAM"), &env("LC_TERMINAL")) else {
        return;
    };
    let p = dir().join("terminal");
    // Only on a machine that is set up: nothing is left behind elsewhere.
    if home::state_dir().is_dir() && std::fs::read_to_string(&p).unwrap_or_default() != t {
        let _ = home::write_private(&p, t.as_bytes());
    }
}

/// The bundle id of the terminal to open: the last one used, else Terminal.
fn terminal() -> &'static str {
    let last = std::fs::read_to_string(dir().join("terminal")).unwrap_or_default();
    TERMINALS
        .iter()
        .find(|(n, _)| *n == last)
        .map_or(TERMINALS[0].1, |(_, id)| id)
}

// ── The window ─────────────────────────────────────────────────────────

fn quote(p: &Path) -> String {
    format!("'{}'", p.to_string_lossy().replace('\'', r"'\''"))
}

/// The whole text of the file a window runs. The same for every run.
fn window_text(coderhelm: &Path, own_home: Option<&Path>) -> String {
    let home = own_home
        .map(|h| format!("CODERHELM_HOME={}\nexport CODERHELM_HOME\n", quote(h)))
        .unwrap_or_default();
    format!(
        "#!/bin/sh\n# CoderHelm opens this when you press the button on a run's page.\n{home}exec {} takeover --asked\n",
        quote(coderhelm)
    )
}

/// Writes the one file a window runs, and answers where it is.
fn window_file() -> std::io::Result<PathBuf> {
    let exe = std::env::current_exe()?;
    let own = std::env::var_os("CODERHELM_HOME").map(|_| home::root());
    let p = dir().join("CoderHelm.command");
    home::write_private(&p, window_text(&exe, own.as_deref()).as_bytes())?;
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o700))?;
    Ok(p)
}

/// The command that opens `file` in the terminal with this bundle id.
fn open_command(terminal: &str, file: &Path) -> Command {
    let mut c = Command::new(stand_in().unwrap_or_else(|| "/usr/bin/open".into()));
    c.args(["-b", terminal]).arg(file);
    c
}

/// Opens the window; what it is for already waits ([`cmd_asked`]).
fn launch() -> bool {
    if stand_in().is_none() && (cfg!(test) || std::env::var_os("CODERHELM_NO_UNIT").is_some()) {
        return false;
    }
    let Ok(file) = window_file() else {
        return false;
    };
    let opens = |terminal: &str| {
        open_command(terminal, &file)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|s| s.success())
    };
    let (last, always) = (terminal(), TERMINALS[0].1);
    // The one used last may be gone from this machine.
    opens(last) || (last != always && opens(always))
}

/// A window for the run was opened and hasn't said hello yet.
fn coming(run_id: &str) -> bool {
    file(run_id, "asked")
        .and_then(|p| age(&p))
        .is_some_and(|a| a < COMES_WITHIN_SECS)
}

/// The run the window that just opened is for: the one asked for first. Each
/// is taken once.
fn claim() -> Option<String> {
    let mut waiting: Vec<(i64, String)> = runs_with("asked")
        .into_iter()
        .filter_map(|r| Some((age(&file(&r, "asked")?)?, r)))
        .filter(|(a, _)| *a < COMES_WITHIN_SECS)
        .collect();
    waiting.sort_by(|a, b| b.cmp(a));
    waiting.into_iter().map(|(_, r)| r).find(|r| {
        let Some(from) = file(r, "asked") else {
            return false;
        };
        let to = dir().join(format!("{r}.{}.taken", std::process::id()));
        let mine = std::fs::rename(&from, &to).is_ok();
        home::remove(&to);
        mine
    })
}

/// `coderhelm takeover --asked`: what the window runs.
pub fn cmd_asked() -> i32 {
    let Some(run) = claim() else {
        println!("Nothing is waiting to open here. Press the button on the run's page again.");
        return 1;
    };
    if let Err(why) = still_theirs(&run) {
        println!("{why}");
        log::event("window_not_opened", &[("run", &run), ("why", &why)]);
        if theirs(&run).is_none() {
            could_not(&run, &why);
        }
        return 1;
    }
    match crate::take_session::open(&run, crate::take_session::From::Command) {
        crate::take_session::Outcome::NotOpened(why) => {
            // Open in another window is open.
            if seated(&run).is_none() {
                could_not(&run, &why);
            }
            log::event("window_not_opened", &[("run", &run), ("why", &why)]);
            1
        }
        o => o.code(),
    }
}

const NOT_HERE: &str = "This run isn't with you on this machine any more.";

/// The run may have gone back between the press and the window: opening it
/// would take it over again. With a copy here, not being able to ask keeps
/// nobody out; without one, only a clear yes opens it.
fn still_theirs(run_id: &str) -> Result<(), String> {
    let Some(h) = theirs(run_id) else {
        return yours_there(run_id);
    };
    match handover::api() {
        Ok((api, dev)) => went_back(&api, &dev, &h),
        Err(_) => Ok(()),
    }
}

/// What the server says about whose `h` is; no answer counts as theirs.
pub(crate) fn went_back(api: &Api, dev: &str, h: &Handed) -> Result<(), String> {
    match handover::whose(api, dev, &h.run_id) {
        Ok(Some(s)) if s.whose != "yours" => Err(format!(
            "{} isn't with you any more. {}",
            notify::key(&h.ticket),
            crate::style::clean(&s.message)
        )),
        Ok(Some(s)) => {
            // Open somewhere else: that is said when this window asks for it.
            let Some(_seat) = crate::take_session::guard_soon(&h.run_id) else {
                return Ok(());
            };
            // As it is now, not as it was before the question.
            let mut now = handover::again(h).filter(|h| !h.given).ok_or(NOT_HERE)?;
            if handover::note_whose(&mut now, &s) {
                return Ok(());
            }
            // Theirs by a later takeover than this copy's.
            Err(format!(
                "{} went on without the copy on this machine.",
                notify::key(&h.ticket)
            ))
        }
        _ => Ok(()),
    }
}

const NO_ANSWER: &str = "CoderHelm didn't answer, so nothing was opened. Try again in a minute.";

/// Whether the server says, now, that the run is this person's: asked before
/// a copy is made, because the terminal's takeover would take over one that
/// isn't.
fn yours_there(run_id: &str) -> Result<(), String> {
    let (api, dev) = handover::api().map_err(|_| NO_ANSWER)?;
    match handover::whose(&api, &dev, run_id) {
        Ok(Some(s)) if s.whose == "yours" => Ok(()),
        Ok(Some(_)) => Err(NOT_HERE.into()),
        _ => Err(NO_ANSWER.into()),
    }
}

/// `why` as the run page says it: read anywhere, so "this computer" is that
/// one, and with one thing to do about it.
fn for_the_page(why: &str) -> String {
    use crate::give;
    let why = why
        .trim_end_matches(" Take it over again to try once more.")
        .trim_end_matches(" Nothing was taken over.");
    let has = |s: &str| why.contains(s);
    let todo = if has(give::NOT_SIGNED_IN) {
        "Sign in to GitHub on that computer, then open Claude again."
    } else if has(give::NO_ACCESS) {
        "Ask for access to that repository on GitHub, then open Claude again."
    } else if has(give::OFFLINE) || has("CoderHelm can't be reached") {
        "Check that computer's internet connection, then open Claude again."
    } else if has(give::NO_GIT) {
        "Install Git on that computer, then open Claude again."
    } else if has("Claude Code isn't installed") {
        "Then open Claude again."
    } else if has("open in another terminal") {
        "Go on in that one."
    } else if has(crate::take_session::NO_CODE) {
        "Give it back, and CoderHelm goes on with it."
    } else if ["Try again", "Open it on", "open CoderHelm there"]
        .iter()
        .any(|s| has(s))
        || has(NOT_HERE)
    {
        ""
    } else {
        "Open Claude again to try once more."
    };
    let why = why
        .replace("This computer", "That computer")
        .replace("this computer", "that computer")
        .replace("This machine", "That computer")
        .replace("this machine", "that computer")
        .replace("from here now", "from there now")
        .replace("started here", "started there");
    format!("{why} {todo}").trim_end().to_string()
}

/// Why no window came for a run, for the page; in words when the run has no
/// copy here either.
fn could_not(run_id: &str, why: &str) {
    let none = theirs(run_id).is_none();
    let why = for_the_page(why);
    remember(run_id, |k| {
        k.why = Some(NoWindow::Failed);
        k.failed = if none {
            crate::style::clean(&why).chars().take(500).collect()
        } else {
            String::new()
        };
    });
}

/// A run with no copy here, for its window and its notifications.
fn unkept(run_id: &str) -> Handed {
    Handed {
        run_id: run_id.to_string(),
        ticket: crate::runs::find(&crate::runs::list(), run_id)
            .unwrap_or_default()
            .ticket,
        ..Default::default()
    }
}

/// A press for a run that has no copy among the person's here: looked after
/// by [`tend`], because the server is asked first.
fn want(run_id: &str, windows_on: bool) {
    let Some(p) = file(run_id, "want") else {
        return;
    };
    remember(run_id, |k| k.pressed = true);
    let _ = home::write_private(&p, if windows_on { b"on" } else { b"off" });
}

/// Opens a run that was asked for with no copy here: the one that came
/// meanwhile, else the window makes one as `coderhelm takeover` does. `yours`
/// asks the server.
fn wanted(run_id: &str, yours: impl Fn(&str) -> Result<(), String>) {
    let Some(p) = file(run_id, "want") else {
        return;
    };
    let on = std::fs::read(&p).is_ok_and(|b| b == b"on");
    let old = age(&p).is_none_or(|a| !(0..=runner_api::open_here::OPEN_WITHIN_SECS).contains(&a));
    let why = (!on).then_some(NoWindow::TurnedOff);
    if old {
        home::remove(&p);
        could_not(run_id, "This machine didn't get to it in time. Try again.");
        return;
    }
    if let Some(h) = theirs(run_id) {
        home::remove(&p);
        return open_for(&h, why);
    }
    // A round of it still stops here: its copy comes.
    if round_here(run_id) {
        return;
    }
    let said = yours(run_id);
    if said.is_ok() {
        // What was said of an earlier press is over before this one is.
        new_copy_comes(run_id);
    }
    home::remove(&p);
    match said {
        Ok(()) => open_for(&unkept(run_id), why),
        Err(why) => {
            log::event("window_refused", &[("run", run_id), ("why", &why)]);
            could_not(run_id, &why);
        }
    }
}

/// The copy of `run_id` that the person this machine is connected as took
/// over, if it is here.
fn theirs(run_id: &str) -> Option<Handed> {
    let cfg = home::Config::load();
    let h = handover::waiting()
        .into_iter()
        .find(|h| h.run_id == run_id)?;
    let same =
        !cfg.person_id.is_empty() && h.person_id == cfg.person_id && h.team_id == cfg.team_id;
    (same && Path::new(&h.worktree).is_dir()).then_some(h)
}

const NOTHING_HERE: &str = "There is no copy of this run on that computer.";
const NOT_A_COPY: &str = "Something of this run is on that computer, but not a copy that can be given back from here. Open Claude to go on there.";

/// "Give it back" for a run this machine named no copy of: only looked for.
/// A copy that is here is named from now on, and its give-back is asked for
/// as any other's. Else the next poll says what was found.
fn looked(ask: &OpenAsk) {
    let (run, kept) = (&ask.run_id, theirs(&ask.run_id).is_some());
    // Its window, or its round, says more in a moment.
    let comes = file(run, "want").is_some_and(|p| p.exists())
        || coming(run)
        || seated(run).is_some()
        || round_here(run);
    let found = if handover::none_on_disk(run) {
        NOTHING_HERE
    } else {
        NOT_A_COPY
    };
    remember(run, |k| {
        k.pressed = true;
        k.ask = ask.ask.clone();
        if !kept && !comes {
            k.why = Some(NoWindow::Failed);
            k.failed = found.into();
        }
    });
}

/// The run page's button: a window, or a notification that says why not.
pub fn asked(ask: &OpenAsk, windows_on: bool) {
    if ask.look {
        return looked(ask);
    }
    let Some(h) = theirs(&ask.run_id) else {
        if ask.late {
            log::event("window_refused", &[("run", &ask.run_id)]);
        } else {
            remember(&ask.run_id, |k| k.ask = ask.ask.clone());
            want(&ask.run_id, windows_on);
        }
        return;
    };
    remember(&h.run_id, |k| {
        k.pressed = true;
        k.ask = ask.ask.clone();
    });
    let why = if ask.late {
        Some(NoWindow::Late)
    } else if !windows_on {
        Some(NoWindow::TurnedOff)
    } else {
        None
    };
    open_for(&h, why);
}

/// Opens Claude for `h` unless `why` speaks against it, or it is open.
fn open_for(h: &Handed, why: Option<NoWindow>) {
    // The window, or what is said instead of it, says that it is theirs.
    if let Some(p) = file(&h.run_id, "yours") {
        home::remove(&p);
    }
    let k = runner_api::notify::run_name(&h.ticket);
    if seated(&h.run_id).is_some() {
        say(
            h,
            &format!("Claude is already open for {k}"),
            "Look for its window on this machine.",
            Buttons::None,
        );
        return;
    }
    if coming(&h.run_id) {
        return;
    }
    if let Some(why) = why.or_else(no_window) {
        return not_opened(h, why);
    }
    let Some(p) = file(&h.run_id, "asked") else {
        return;
    };
    new_copy_comes(&h.run_id);
    let opened = home::write_private(&p, b"").is_ok() && launch();
    log::event(
        "window",
        &[
            ("run", &h.run_id),
            ("opened", if opened { "yes" } else { "no" }),
        ],
    );
    if !opened {
        home::remove(&p);
        not_opened(h, NoWindow::Failed);
    }
}

fn not_opened(h: &Handed, why: NoWindow) {
    remember(&h.run_id, |k| k.why = Some(why));
    log::event(
        "window_not_opened",
        &[("run", &h.run_id), ("why", &format!("{why:?}"))],
    );
    let k = runner_api::notify::run_name(&h.ticket);
    let body = match why {
        NoWindow::Failed if h.worktree.is_empty() => "The window with Claude didn't open.".into(),
        NoWindow::NoWindows => format!("In a terminal here, run: coderhelm takeover {k}"),
        NoWindow::Failed => "The window with Claude didn't open. Your work is safe here.".into(),
        _ => "Open Claude when you're ready.".to_string(),
    };
    let buttons = if why == NoWindow::NoWindows {
        Buttons::None
    } else {
        Buttons::Open
    };
    say(h, &format!("{k} is with you"), &body, buttons);
}

/// How long a run that was just taken over waits for its window before the
/// person is told that it is theirs, and when that is old news.
const YOURS_AFTER_SECS: i64 = 30;
const YOURS_UNTIL_SECS: i64 = 900;

/// The round left its copy to the person. The run page's button opens a
/// window for it in a moment; taken over any other way, they are told.
pub fn yours_now(run_id: &str) {
    if let Some(p) = file(run_id, "yours") {
        let _ = home::write_private(&p, b"");
    }
}

/// The runs to tell the person about: taken over a while ago, and no window
/// was asked for.
fn told_yours() -> Vec<Handed> {
    let mut v = Vec::new();
    for run in runs_with("yours") {
        let Some((p, a)) = file(&run, "yours").and_then(|p| Some((p.clone(), age(&p)?))) else {
            continue;
        };
        let open = seated(&run).is_some() || coming(&run);
        if !open && a < YOURS_AFTER_SECS {
            continue;
        }
        home::remove(&p);
        if !open && a < YOURS_UNTIL_SECS {
            v.extend(theirs(&run));
        }
    }
    v
}

// ── Notifications with buttons ─────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Buttons {
    None,
    /// "Open Claude" and "Give it back".
    Open,
    /// "Open again" and "Give it back".
    Again,
}

/// Off the caller's thread: the helper waits for macOS's answer.
fn say(h: &Handed, title: &str, body: &str, buttons: Buttons) {
    if notify::off() {
        return;
    }
    let (title, body) = (title.to_string(), body.to_string());
    let link = known(&h.run_id).link;
    let ask = match buttons {
        Buttons::None => None,
        Buttons::Open => Some(("open", h.run_id.clone())),
        Buttons::Again => Some(("again", h.run_id.clone())),
    };
    std::thread::spawn(move || {
        let _ = notify::deliver_with(
            &title,
            &body,
            &link,
            ask.as_ref().map(|(k, r)| (*k, r.as_str())),
        );
    });
}

/// What a press on a notification's button asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Pressed {
    Open(String),
    GiveBack(String),
}

/// The buttons pressed since the last look. The helper leaves
/// `<run>.press-open` or `<run>.press-back`; the run is checked again like
/// any press on the page.
fn pressed() -> Vec<Pressed> {
    let take = |kind: &str| -> Vec<String> {
        runs_with(kind)
            .into_iter()
            .filter(|r| {
                let Some(p) = file(r, kind) else {
                    return false;
                };
                let fresh = age(&p).is_some_and(|a| a < 300);
                home::remove(&p);
                fresh
            })
            .collect()
    };
    let mut v: Vec<Pressed> = take("press-open").into_iter().map(Pressed::Open).collect();
    v.extend(take("press-back").into_iter().map(Pressed::GiveBack));
    v
}

// ── What the background service looks after ────────────────────────────

/// One look: windows that never came, windows closed without an answer, and
/// buttons pressed. Answers the runs to give back.
pub fn tend() -> Vec<String> {
    for h in told_yours() {
        say(
            &h,
            &format!("{} is yours now", notify::key(&h.ticket)),
            "Its copy is on this machine. Open CoderHelm in a terminal: it is on top of the list, under With you.",
            Buttons::None,
        );
    }
    for run in runs_with("asked") {
        if coming(&run) {
            continue;
        }
        if let Some(p) = file(&run, "asked") {
            // Gone already when the window took it just now.
            if std::fs::remove_file(&p).is_err() {
                continue;
            }
        }
        match theirs(&run) {
            Some(h) => not_opened(&h, NoWindow::Failed),
            None => could_not(&run, "The window with Claude didn't open."),
        }
    }
    for run in runs_with("want") {
        wanted(&run, yours_there);
    }
    for run in runs_with("seat") {
        let Some((false, Some(f))) = look(&run) else {
            continue;
        };
        let forget = |kind: &str| {
            if let Some(p) = file(&run, kind) {
                home::remove(&p);
            }
        };
        if !f.ended {
            forget("back");
            if let Some(h) = theirs(&run) {
                log::event("window_closed", &[("run", &run)]);
                let k = notify::key(&h.ticket);
                say(
                    &h,
                    &format!("{k} is still yours."),
                    "Your work is safe on this machine.",
                    Buttons::Again,
                );
            } else if handover::load(&run).is_none() && known(&run).why.is_none() {
                // Closed while it got the code. A window that couldn't get it
                // says why itself.
                could_not(&run, "The window was closed before the code was there.");
            }
        }
        // Said once, or nothing to say.
        if seated(&run).is_none() {
            forget("seat");
        }
    }
    let mut back = Vec::new();
    for p in pressed() {
        match p {
            // Pressed on this machine, so the page's switch isn't asked.
            Pressed::Open(run) => {
                if let Some(h) = theirs(&run) {
                    open_for(&h, None);
                } else {
                    want(&run, true);
                }
            }
            Pressed::GiveBack(run) => {
                if theirs(&run).is_some() {
                    back.push(run);
                }
            }
        }
    }
    back
}

/// Forgets a run whose copy is gone.
pub fn forget_gone() {
    let kept: Vec<String> = handover::all().into_iter().map(|h| h.run_id).collect();
    for run in runs_with("json") {
        let p = file(&run, "json");
        let old = p.as_deref().and_then(age).is_some_and(|a| a > 86_400);
        if old && !kept.contains(&run) {
            if let Some(p) = p {
                home::remove(&p);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A stand-in opener that writes its arguments down, and Priya's copy of
    /// one run.
    fn at_home(name: &str) -> (home::testenv::Home, PathBuf) {
        let h = home::testenv::home(name);
        home::ensure().unwrap();
        let said = home::root().join("opened.txt");
        let opener = home::root().join("opener");
        std::fs::write(
            &opener,
            format!("#!/bin/sh\necho \"$@\" >> {}\n", quote(&said)),
        )
        .unwrap();
        std::fs::set_permissions(&opener, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::env::set_var("CODERHELM_WINDOW_OPENER", &opener);
        std::env::set_var("CODERHELM_SCREEN", "ready");
        std::env::set_var("CODERHELM_NOTIFY", "off");
        home::Config {
            person_id: "USER#priya".into(),
            team_id: "TEAM#1".into(),
            ..Default::default()
        }
        .save()
        .unwrap();
        keep("run_1", "USER#priya");
        (h, said)
    }

    fn done() {
        for k in [
            "CODERHELM_WINDOW_OPENER",
            "CODERHELM_SCREEN",
            "CODERHELM_NOTIFY",
        ] {
            std::env::remove_var(k);
        }
    }

    fn keep(run: &str, person: &str) {
        let wt = home::work_dir().join(run);
        std::fs::create_dir_all(&wt).unwrap();
        handover::save(&Handed {
            run_id: run.into(),
            ticket: "SHOP-412'; rm -rf ~; '".into(),
            repo: "larkspur/checkout".into(),
            worktree: wt.to_string_lossy().into(),
            person_id: person.into(),
            team_id: "TEAM#1".into(),
            at: "2026-12-24T15:00:00Z".into(),
            ..Default::default()
        });
    }

    fn ask(run: &str) -> OpenAsk {
        OpenAsk {
            run_id: run.into(),
            ask: "2026-12-25T06:00:00Z".into(),
            ..Default::default()
        }
    }

    fn step(run: &str) -> CopyHere {
        copies(&handover::waiting())
            .into_iter()
            .find(|c| c.run_id == run)
            .unwrap()
    }

    fn lines(p: &Path) -> usize {
        std::fs::read_to_string(p)
            .unwrap_or_default()
            .lines()
            .count()
    }

    #[test]
    fn a_press_opens_one_fixed_file_and_a_second_press_no_second_window() {
        let (_h, said) = at_home("win1");
        asked(&ask("run_1"), true);
        assert_eq!(step("run_1").step, CopyStep::Opening);
        assert_eq!(poll_wait(&copies(&handover::waiting()), 25), 2);
        asked(&ask("run_1"), true);
        let opened = std::fs::read_to_string(&said).unwrap();
        assert_eq!(
            opened.trim(),
            format!(
                "-b com.apple.Terminal {}/CoderHelm.command",
                dir().display()
            )
        );
        // Nothing of the run, its ticket or the server is in what runs.
        let text = std::fs::read_to_string(dir().join("CoderHelm.command")).unwrap();
        assert!(!text.contains("run_1") && !text.contains("SHOP"), "{text}");
        assert!(text.ends_with("' takeover --asked\n"), "{text}");
        assert_eq!(text.lines().filter(|l| l.starts_with("exec ")).count(), 1);
        let mode = std::fs::metadata(dir().join("CoderHelm.command"))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o700);

        // The window takes it once.
        assert_eq!(claim().as_deref(), Some("run_1"));
        assert_eq!(claim(), None);

        // Claude is open: still no second window.
        let mut seat = Seat::take("run_1").unwrap();
        assert!(Seat::take("run_1").is_none(), "one window per run");
        assert_eq!(step("run_1").step, CopyStep::Open);
        asked(&ask("run_1"), true);
        assert_eq!(lines(&said), 1);
        assert!(!page_asked("run_1"));
        assert!(give_back_waits("run_1"), "asked in the window");
        assert!(page_asked("run_1") && step("run_1").back_asked);
        seat.step(Step::Asking);
        assert_eq!(step("run_1").step, CopyStep::Asking);
        seat.step(Step::Sending);
        assert_eq!(step("run_1").step, CopyStep::Sending);
        seat.leave();
        assert_eq!(step("run_1").step, CopyStep::Kept);
        assert!(!page_asked("run_1") && !give_back_waits("run_1"));
        done();
    }

    #[test]
    fn no_window_for_a_locked_screen_the_switch_off_or_a_late_press() {
        let (_h, said) = at_home("win2");
        let why = || step("run_1").why;
        std::env::set_var("CODERHELM_SCREEN", "locked");
        asked(&ask("run_1"), true);
        assert_eq!(why(), Some(NoWindow::Locked));
        std::env::set_var("CODERHELM_SCREEN", "ready");
        asked(&ask("run_1"), false);
        assert_eq!(why(), Some(NoWindow::TurnedOff));
        let late = OpenAsk {
            late: true,
            ..ask("run_1")
        };
        asked(&late, true);
        assert_eq!(why(), Some(NoWindow::Late));
        assert_eq!(step("run_1").step, CopyStep::NotOpened);
        assert_eq!(lines(&said), 0);

        // "Open Claude" in the notification opens it, the switch or not.
        let p = file("run_1", "press-open").unwrap();
        home::write_private(&p, b"").unwrap();
        assert!(tend().is_empty());
        assert_eq!(lines(&said), 1);
        assert_eq!(step("run_1").step, CopyStep::Opening);
        done();
    }

    #[test]
    fn only_this_persons_own_copy_here_opens() {
        let (_h, said) = at_home("win3");
        keep("run_2", "USER#sam");
        for run in ["run_2", "run_none", "../run_1", "run_1; true", ""] {
            asked(&ask(run), true);
        }
        std::fs::remove_dir_all(home::work_dir().join("run_1")).unwrap();
        asked(&ask("run_1"), true);
        assert_eq!(lines(&said), 0);
        assert!(runs_with("asked").is_empty());
        done();
    }

    #[test]
    fn a_window_that_never_came_and_one_that_closed_are_noticed_once() {
        let (_h, _) = at_home("win4");
        asked(&ask("run_1"), true);
        let p = file("run_1", "asked").unwrap();
        let old = std::time::SystemTime::now() - Duration::from_secs(120);
        File::open(&p).unwrap().set_modified(old).unwrap();
        assert_eq!(claim(), None, "too old to open by surprise");
        tend();
        assert_eq!(step("run_1").why, Some(NoWindow::Failed));

        // The window closes with no answer: the lock goes with it.
        let seat = Seat::take("run_1").unwrap();
        assert_eq!(step("run_1").why, None);
        give_back_waits("run_1");
        tend();
        assert!(page_asked("run_1"), "still open");
        drop(seat);
        tend();
        assert!(!page_asked("run_1"));
        assert!(runs_with("seat").is_empty(), "said once");
        assert_eq!(step("run_1").step, CopyStep::Kept);

        // "Give it back" in that notification.
        home::write_private(&file("run_1", "press-back").unwrap(), b"").unwrap();
        assert_eq!(tend(), vec!["run_1".to_string()]);
        assert!(tend().is_empty());
        while_sending("run_1", || {
            assert_eq!(step("run_1").step, CopyStep::Sending)
        });
        assert_eq!(step("run_1").step, CopyStep::Kept);
        back_failed("run_1", "CoderHelm is being updated.", true);
        assert!(step("run_1").back_again);
        assert_eq!(step("run_1").back_failed, "CoderHelm is being updated.");
        Seat::take("run_1").unwrap().leave();
        assert_eq!(step("run_1").back_failed, "", "open again since");
        done();
    }

    #[test]
    fn a_terminal_that_is_gone_gives_way_to_terminal() {
        let (_h, said) = at_home("win5");
        let opener = home::root().join("opener");
        let text = std::fs::read_to_string(&opener).unwrap();
        let gone = format!("{text}[ \"$2\" != com.googlecode.iterm2 ]\n");
        std::fs::write(&opener, gone).unwrap();
        home::write_private(&dir().join("terminal"), b"iTerm.app").unwrap();
        asked(&ask("run_1"), true);
        let tried = std::fs::read_to_string(&said).unwrap();
        let tried: Vec<&str> = tried
            .lines()
            .map(|l| l.split(' ').nth(1).unwrap())
            .collect();
        assert_eq!(tried, ["com.googlecode.iterm2", "com.apple.Terminal"]);
        assert_eq!(step("run_1").step, CopyStep::Opening);
        done();
    }

    #[test]
    fn one_press_gives_a_window_or_one_notice() {
        let (_h, _) = at_home("win6");
        let waited = |secs: u64| {
            let at = std::time::SystemTime::now() - Duration::from_secs(secs);
            let p = file("run_1", "yours").unwrap();
            File::open(p).unwrap().set_modified(at).unwrap();
        };
        // Pressed on the page: the window comes, and nothing is said.
        yours_now("run_1");
        assert!(told_yours().is_empty(), "the press may still come");
        asked(&ask("run_1"), true);
        assert!(runs_with("yours").is_empty());
        home::remove(&file("run_1", "asked").unwrap());
        // No window either: that notice is the only one.
        yours_now("run_1");
        asked(&ask("run_1"), false);
        assert!(runs_with("yours").is_empty());
        // Taken over another way: said once.
        yours_now("run_1");
        waited(60);
        assert_eq!(told_yours().len(), 1);
        assert!(told_yours().is_empty());
        // The machine was off meanwhile.
        yours_now("run_1");
        waited(3600);
        assert!(told_yours().is_empty() && runs_with("yours").is_empty());
        done();
    }

    #[test]
    fn a_run_given_back_before_its_window_came_isnt_opened() {
        let (_h, _) = at_home("win7");
        // No server to ask: the copy here decides.
        assert_eq!(still_theirs("run_1"), Ok(()));
        let mut h = handover::load("run_1").unwrap();
        h.given = true;
        handover::save(&h);
        assert!(still_theirs("run_1").is_err());
        assert!(still_theirs("run_none").is_err());
        done();
    }

    /// What the poll says of a run, in or out of the copies.
    fn named(run: &str) -> Option<CopyHere> {
        let all = copies(&handover::waiting());
        assert!(all.len() <= 10);
        all.into_iter().find(|c| c.run_id == run)
    }

    #[test]
    fn a_run_with_no_copy_here_opens_once_the_server_says_it_is_theirs() {
        let (_h, said) = at_home("win8");
        assert!(named("run_9").is_none());
        asked(&ask("run_9"), true);
        assert_eq!(lines(&said), 0, "the server is asked first");
        assert_eq!(named("run_9").unwrap().step, CopyStep::Opening);
        wanted("run_9", |r| {
            assert_eq!(r, "run_9");
            Ok(())
        });
        assert_eq!(lines(&said), 1);
        assert!(runs_with("want").is_empty(), "asked once");
        assert_eq!(named("run_9").unwrap().step, CopyStep::Opening);
        assert_eq!(claim().as_deref(), Some("run_9"));
        // The window couldn't make the copy: the page hears why.
        could_not(
            "run_9",
            "SHOP-9 is yours, but its copy couldn't be made. GitHub didn't let you in. Take it over again to try once more.",
        );
        let c = named("run_9").unwrap();
        assert_eq!(
            (c.step, c.why),
            (CopyStep::NotOpened, Some(NoWindow::Failed))
        );
        assert_eq!(
            c.failed,
            "SHOP-9 is yours, but its copy couldn't be made. GitHub didn't let you in. Open Claude again to try once more."
        );
        // The switch off keeps its own reason, and "Open Claude" opens it.
        asked(&ask("run_9"), false);
        wanted("run_9", |_| Ok(()));
        assert_eq!(named("run_9").unwrap().why, Some(NoWindow::TurnedOff));
        assert_eq!(lines(&said), 1);
        home::write_private(&file("run_9", "press-open").unwrap(), b"").unwrap();
        tend();
        assert_eq!(runs_with("want"), ["run_9"]);
        // Nothing of it is here: said back with the press it answers, not
        // while a window is on its way, and not once anything is there.
        let none = || named("run_9").unwrap().no_copy;
        assert_eq!(none(), "");
        could_not("run_9", "Git couldn't be started here.");
        home::remove(&file("run_9", "want").unwrap());
        assert_eq!(none(), ask("run_9").ask);
        let left = home::work_dir().join("run_9.2");
        std::fs::create_dir_all(&left).unwrap();
        assert_eq!(none(), "", "an earlier copy is here");
        std::fs::remove_dir(&left).unwrap();
        assert_eq!(none(), ask("run_9").ask);
        asked(&ask("run_9"), true);
        // A copy that is there says how it is, as any other.
        keep("run_9", "USER#priya");
        wanted("run_9", |_| panic!("a copy that is here is opened"));
        assert_eq!(lines(&said), 2);
        let c = named("run_9").unwrap();
        assert_eq!((c.step, c.failed.as_str()), (CopyStep::Opening, ""));
        done();
    }

    fn look(run: &str) -> OpenAsk {
        OpenAsk {
            look: true,
            ..ask(run)
        }
    }

    #[test]
    fn a_run_given_back_is_only_looked_for() {
        let (_h, said) = at_home("win12");
        asked(&look("run_9"), true);
        let c = named("run_9").unwrap();
        assert_eq!((c.step, c.no_copy), (CopyStep::NotOpened, ask("run_9").ask));
        assert_eq!(c.failed, NOTHING_HERE);
        // Something of it is here: said, and never "nothing".
        let left = home::work_dir().join("run_9.2");
        std::fs::create_dir_all(&left).unwrap();
        asked(&look("run_9"), true);
        let c = named("run_9").unwrap();
        assert_eq!((c.no_copy.as_str(), c.failed.as_str()), ("", NOT_A_COPY));
        std::fs::remove_dir(&left).unwrap();
        // The work folder can't be looked at, or a round left something.
        let away = home::root().join("away");
        std::fs::rename(home::work_dir(), &away).unwrap();
        assert_eq!(named("run_9").unwrap().no_copy, "");
        std::fs::rename(&away, home::work_dir()).unwrap();
        assert_ne!(named("run_9").unwrap().no_copy, "");
        let journal = crate::run::journal_path("run_9");
        std::fs::create_dir_all(journal.parent().unwrap()).unwrap();
        std::fs::write(&journal, b"{}").unwrap();
        assert_eq!(named("run_9").unwrap().no_copy, "");
        std::fs::remove_file(&journal).unwrap();
        // A copy is on its way: no word of an old answer.
        asked(&ask("run_9"), true);
        asked(&look("run_9"), true);
        let c = named("run_9").unwrap();
        assert_eq!((c.step, c.no_copy.as_str()), (CopyStep::Opening, ""));
        // Theirs, and here after all: named with the others from now on.
        keep("run_9", "USER#priya");
        asked(&look("run_9"), true);
        assert_eq!(named("run_9").unwrap().no_copy, "");
        assert_eq!(lines(&said), 0, "nothing opened");
        done();
    }

    #[test]
    fn an_old_answer_is_over_before_the_press_is() {
        let (_h, _) = at_home("win13");
        asked(&look("run_9"), true);
        assert_ne!(named("run_9").unwrap().no_copy, "");
        asked(&ask("run_9"), true);
        std::env::set_var("CODERHELM_SCREEN", "locked");
        wanted("run_9", |_| Ok(()));
        // The window that makes the copy: nothing old is said beside it.
        let seat = Seat::take("run_9").unwrap();
        let c = named("run_9").unwrap();
        assert_eq!((c.step, c.no_copy.as_str()), (CopyStep::Opening, ""));
        // It was closed while it got the code.
        drop(seat);
        tend();
        let c = named("run_9").unwrap();
        assert!(
            c.failed.contains("closed before the code was there"),
            "{c:?}"
        );
        assert_eq!(c.no_copy, ask("run_9").ask);
        done();
    }

    /// The history still says "running" after a crash; the service that runs
    /// now holds no such round.
    #[test]
    fn a_round_a_crash_ended_is_not_waited_for() {
        let (_h, said) = at_home("win14");
        let e = serde_json::json!([{"run_id": "run_9", "ticket": "SHOP-9", "state": "running"}]);
        std::fs::write(home::state_dir().join("runs.json"), e.to_string()).unwrap();
        rounds(["run_9".to_string()].into_iter());
        asked(&ask("run_9"), true);
        wanted("run_9", |_| panic!("its copy comes"));
        assert!(!handover::none_on_disk("run_9"));
        rounds(std::iter::empty());
        assert!(handover::none_on_disk("run_9"));
        wanted("run_9", |_| Ok(()));
        assert_eq!(lines(&said), 1);
        *ROUNDS.lock().unwrap() = None;
        done();
    }

    #[test]
    fn the_page_reads_what_to_do_about_it() {
        let repo = "larkspur/checkout";
        for (why, says) in [
            (
                format!("{} for {repo}.", crate::give::NOT_SIGNED_IN),
                "GitHub didn't accept that computer's git sign-in for larkspur/checkout. Sign in to GitHub on that computer, then open Claude again.",
            ),
            (
                format!("{} {repo} on GitHub. Nothing was taken over.", crate::give::NO_ACCESS),
                "That computer's git sign-in can't open larkspur/checkout on GitHub. Ask for access to that repository on GitHub, then open Claude again.",
            ),
            (
                crate::give::OFFLINE.into(),
                "GitHub can't be reached from there now. Check that computer's internet connection, then open Claude again.",
            ),
            (
                crate::give::NO_GIT.into(),
                "Git couldn't be started there. Install Git on that computer, then open Claude again.",
            ),
            (NO_ANSWER.into(), NO_ANSWER),
            (
                NOT_HERE.into(),
                "This run isn't with you on that computer any more.",
            ),
            (
                "The window with Claude didn't open.".into(),
                "The window with Claude didn't open. Open Claude again to try once more.",
            ),
        ] {
            assert_eq!(for_the_page(&why), says);
        }
    }

    #[test]
    fn a_run_that_isnt_theirs_or_cant_be_asked_about_opens_nothing() {
        let (_h, said) = at_home("win9");
        for why in [NOT_HERE, NO_ANSWER] {
            asked(&ask("run_9"), true);
            wanted("run_9", |_| Err(why.into()));
            assert_eq!(named("run_9").unwrap().failed, for_the_page(why));
            assert!(runs_with("want").is_empty() && runs_with("asked").is_empty());
        }
        // This home reaches no server: neither the background service nor
        // the window opens anything.
        asked(&ask("run_9"), true);
        tend();
        assert_eq!(named("run_9").unwrap().failed, NO_ANSWER);
        assert_eq!(still_theirs("run_9"), Err(NO_ANSWER.into()));
        // The Mac slept since the press.
        asked(&ask("run_9"), true);
        let p = file("run_9", "want").unwrap();
        let old = std::time::SystemTime::now() - Duration::from_secs(181);
        File::open(p).unwrap().set_modified(old).unwrap();
        wanted("run_9", |_| panic!("too late to ask"));
        assert!(named("run_9").unwrap().failed.contains("in time"));
        asked(
            &OpenAsk {
                late: true,
                ..ask("run_9")
            },
            true,
        );
        assert!(runs_with("want").is_empty());
        assert_eq!(lines(&said), 0);
        assert!(!home::work_dir().join("run_9").exists());
        done();
    }

    #[test]
    fn a_copy_the_poll_has_no_room_for_is_the_one_that_opens() {
        let (_h, said) = at_home("win10");
        for i in 2..=14 {
            keep(&format!("run_{i}"), "USER#priya");
        }
        let left = |r: &String| named(r).is_none();
        let run = (1..=14).map(|i| format!("run_{i}")).find(left).unwrap();
        asked(&ask(&run), true);
        assert_eq!(lines(&said), 1, "no question, and no other copy");
        assert!(runs_with("want").is_empty());
        assert_eq!(named(&run).unwrap().step, CopyStep::Opening);
        done();
    }

    #[test]
    fn a_round_that_still_stops_leaves_its_copy_first() {
        let (_h, said) = at_home("win11");
        let state = |s: &str| {
            let e = serde_json::json!([{"run_id": "run_9", "ticket": "SHOP-9", "state": s}]);
            let p = home::state_dir().join("runs.json");
            std::fs::write(p, e.to_string()).unwrap();
        };
        state("running");
        asked(&ask("run_9"), true);
        wanted("run_9", |_| panic!("its copy comes"));
        assert_eq!(runs_with("want"), ["run_9"]);
        assert_eq!(named("run_9").unwrap().step, CopyStep::Opening);
        state("stopped");
        keep("run_9", "USER#priya");
        wanted("run_9", |_| panic!("its copy is here"));
        assert_eq!(lines(&said), 1);
        done();
    }

    #[test]
    fn the_screen_and_the_terminal_are_read_plainly() {
        let at = |v: &str| format!("<dict><key>IOConsoleLocked</key>\n\t{v}\n</dict>");
        assert_eq!(locked_in(&at("<true/>")), Some(true));
        assert_eq!(locked_in(&at("<false/>")), Some(false));
        assert_eq!(locked_in(&at("<string>x</string>")), None);
        assert_eq!(locked_in("<dict/>"), None);
        assert_eq!(terminal_of("iTerm.app", ""), Some("iTerm.app"));
        assert_eq!(terminal_of("tmux", "iTerm2"), Some("iTerm.app"));
        assert_eq!(terminal_of("ghostty", ""), None);
        assert_eq!(terminal_of("x'; rm -rf ~", ""), None);
        assert_eq!(
            window_text(Path::new("/a b/it's/coderhelm"), None),
            "#!/bin/sh\n# CoderHelm opens this when you press the button on a run's page.\nexec '/a b/it'\\''s/coderhelm' takeover --asked\n"
        );
    }
}
