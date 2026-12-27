//! `coderhelm daemon`, what the user unit runs: the long poll (which is
//! also the heartbeat), offers, leases, commands, notices, preflight and
//! updates between runs.
//!
//! - With a run held it polls every 30 seconds with `wait_secs: 0` so the
//!   lease renews; otherwise it long-polls.
//! - `Command::Wipe` and `StopAll` act within one loop (well under 30 s:
//!   a run's loop checks its signal every half second).
//! - Lease verdicts: `epoch_moved` kills Claude and deletes the worktree
//!   and buffer; `stop` stops, checkpoints and finishes `stopped`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use runner_api::notify::{Moment, NoticeAck};
use runner_api::poll::{
    Command, HeldRun, LeaseVerdict, Offer, PersonState, PollRequest, PollResponse, TeamState,
};
use runner_api::{Readiness, HEARTBEAT_SECS, LEASE_SECS, LONG_POLL_SECS, PROTOCOL};
use serde::{Deserialize, Serialize};

use crate::api::{Api, ApiError};
use crate::run::{self, Shared, Signal};
use crate::{home, log, notify, preflight, update, wipe};

/// What `coderhelm status` reads.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Status {
    pub at: String,
    pub machine: String,
    pub team: String,
    pub readiness: Vec<Readiness>,
    pub repos: Vec<runner_api::poll::RepoReadiness>,
    pub paused: bool,
    pub team_paused: bool,
    pub runs: Vec<RunLine>,
    /// How many runs this machine takes at once (0 from an older runner).
    #[serde(default)]
    pub slots: u32,
    /// How Claude is signed in for runs here.
    #[serde(default)]
    pub auth: runner_api::AuthKind,
    pub connected: bool,
    /// The server's answer to "can this machine run tickets", from the
    /// last poll that went through (`runner_api::verdict`).
    #[serde(default)]
    pub verdict: Option<runner_api::verdict::Verdict>,
    /// The team's rules from the last poll, so `coderhelm fix` checks
    /// what the server checks (FileVault, versions, sign-in kinds).
    #[serde(default)]
    pub team_state: TeamState,
    /// The checks the daemon couldn't make, each with why.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unchecked: Vec<runner_api::unchecked::Unchecked>,
    /// A line for each MCP server that was on before the defaults changed
    /// and is off now.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub servers_off: Vec<String>,
    /// A daemon that just started and hasn't finished its first checks and
    /// poll: the rest is its last report before it, with no runs.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub starting: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RunLine {
    pub ticket_key: String,
    pub task: String,
    pub minutes: u64,
    pub total_tasks: usize,
    /// The run, its repository and round, for `coderhelm status --json`.
    #[serde(default)]
    pub run_id: String,
    #[serde(default)]
    pub repo: String,
    #[serde(default)]
    pub round: u32,
}

pub fn status_path() -> std::path::PathBuf {
    home::state_dir().join("status.json")
}

/// Asks the running agent to check the machine again now (`coderhelm
/// fix`), instead of at its next 10-minute check.
pub fn ask_recheck() {
    let _ = home::write_private(&home::state_dir().join("recheck"), b"now");
}

/// Whether a check was asked for since the last loop (the flag goes).
fn recheck_asked() -> bool {
    let f = home::state_dir().join("recheck");
    if f.exists() {
        home::remove(&f);
        return true;
    }
    false
}

pub fn read_status() -> Option<Status> {
    try_read_status().ok().flatten()
}

/// The agent's last report: `None` when it hasn't written one, or why the
/// one there couldn't be read.
pub fn try_read_status() -> Result<Option<Status>, String> {
    let b = match std::fs::read(status_path()) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("it can't be opened ({e})")),
    };
    serde_json::from_slice(&b)
        .map(Some)
        .map_err(|e| format!("it doesn't read ({e})"))
}

struct Held {
    shared: Arc<Shared>,
    handle: std::thread::JoinHandle<()>,
    total_tasks: usize,
}

/// Restarts after a crash in the last 10 minutes; 3 or more is a crash
/// loop. A start counts only when the run before it ended without saying so
/// (a crash, a kill -9): a restart the person asked for, an update, setup
/// run again, a logout or a shutdown ends cleanly and never marks the
/// machine as "keeps stopping", which sends every ticket to the cloud.
fn note_start() -> bool {
    let p = home::state_dir().join("starts");
    let now = chrono::Utc::now().timestamp();
    let mut v: Vec<i64> = std::fs::read_to_string(&p)
        .unwrap_or_default()
        .lines()
        .filter_map(|l| l.parse().ok())
        .filter(|t| now - t < 600)
        .collect();
    let left = std::fs::read_to_string(running_marker()).ok();
    if ended_uncleanly(left.as_deref(), std::process::id(), pid_alive) {
        v.push(now);
    }
    let _ = home::write_private(
        &p,
        v.iter()
            .map(|t| t.to_string())
            .collect::<Vec<_>>()
            .join("\n")
            .as_bytes(),
    );
    mark_running();
    v.len() >= 3
}

/// Asks for a newer version and installs it: whether one was installed (the
/// daemon then ends and its unit starts the new one), `None` when it
/// couldn't be asked for or checked.
fn updated() -> Option<bool> {
    match update::update_now(update::By::Service) {
        Ok(Some(tag)) => {
            log::event("updated", &[("tag", &tag)]);
            Some(true)
        }
        Ok(None) => {
            log::event("update_checked", &[("version", home::VERSION)]);
            Some(false)
        }
        Err(why) => {
            log::event("update_refused", &[("why", &why)]);
            None
        }
    }
}

/// Where a running daemon keeps its pid; removed when it ends cleanly.
fn running_marker() -> std::path::PathBuf {
    home::state_dir().join("running")
}

/// The service, or a `coderhelm start` in a terminal, that runs here now.
/// A pid left by one that was killed may be another program's since.
pub(crate) fn running_pid() -> Option<u32> {
    let pid: u32 = std::fs::read_to_string(running_marker())
        .ok()?
        .trim()
        .parse()
        .ok()?;
    let ours = || {
        preflight::run_text("/bin/ps", &["-p", &pid.to_string(), "-o", "comm="])
            .is_none_or(|c| c.contains("coderhelm"))
    };
    (pid != std::process::id() && pid_alive(pid as i32) && ours()).then_some(pid)
}

/// The marker's path, for the signal handler (no allocation there).
static MARKER: std::sync::OnceLock<std::ffi::CString> = std::sync::OnceLock::new();

extern "C" fn ended_by_signal(sig: libc::c_int) {
    // SAFETY: unlink, signal and raise are async-signal-safe; the path was
    // made before the handler was installed.
    unsafe {
        if let Some(c) = MARKER.get() {
            libc::unlink(c.as_ptr());
        }
        libc::signal(sig, libc::SIG_DFL);
        libc::raise(sig);
    }
}

/// Writes this daemon's pid to the marker and takes it out again when the
/// daemon is asked to stop (launchd and systemd send SIGTERM; a terminal
/// Ctrl-C SIGINT; a closed terminal SIGHUP).
fn mark_running() {
    let m = running_marker();
    let _ = home::write_private(&m, std::process::id().to_string().as_bytes());
    if let Ok(c) = std::ffi::CString::new(m.to_string_lossy().as_bytes()) {
        let _ = MARKER.set(c);
        for sig in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP] {
            // SAFETY: installs a handler that only calls async-signal-safe
            // functions.
            unsafe {
                libc::signal(sig, ended_by_signal as *const () as libc::sighandler_t);
            }
        }
    }
}

/// The daemon ends on its own (an update, `--once`): it ended cleanly.
fn mark_stopped() {
    home::remove(&running_marker());
}

/// The run before this one ended without taking its marker out, and isn't
/// still running (a second daemon started by hand is no crash).
pub(crate) fn ended_uncleanly(left: Option<&str>, me: u32, alive: impl Fn(i32) -> bool) -> bool {
    match left.and_then(|s| s.trim().parse::<i32>().ok()) {
        None => false,
        Some(pid) if pid as u32 == me => false,
        Some(pid) => !alive(pid),
    }
}

fn pid_alive(pid: i32) -> bool {
    // SAFETY: kill with signal 0 only checks the process exists.
    pid > 0 && unsafe { libc::kill(pid, 0) == 0 }
}

/// The settings the daemon goes on with: the ones just read, or, when the
/// file didn't read, the last ones, with why.
pub fn settings_now(
    read: Result<home::Config, String>,
    last: &home::Config,
) -> (home::Config, Option<String>) {
    match read {
        Ok(c) => (c, None),
        Err(why) => (last.clone(), Some(why)),
    }
}

fn battery_low() -> bool {
    if cfg!(target_os = "macos") {
        let Ok(o) = std::process::Command::new("/usr/bin/pmset")
            .args(["-g", "batt"])
            .output()
        else {
            return false;
        };
        let s = String::from_utf8_lossy(&o.stdout);
        if !s.contains("discharging") {
            return false;
        }
        return s
            .split(|c: char| c.is_whitespace() || c == ';')
            .find_map(|w| w.strip_suffix('%').and_then(|n| n.parse::<u32>().ok()))
            .is_some_and(|p| p < 20);
    }
    std::fs::read_dir("/sys/class/power_supply")
        .map(|rd| {
            rd.flatten().any(|e| {
                let st = std::fs::read_to_string(e.path().join("status")).unwrap_or_default();
                let cap = std::fs::read_to_string(e.path().join("capacity")).unwrap_or_default();
                st.trim() == "Discharging" && cap.trim().parse::<u32>().is_ok_and(|c| c < 20)
            })
        })
        .unwrap_or(false)
}

/// Has launchd load the agent again by a job of launchd's own, which stops
/// this daemon and starts the new one. Nothing is started meanwhile; if
/// the stop never comes, this one goes on as it is.
fn reload_service() {
    if !crate::unit::heal_at_start() {
        return;
    }
    let until = Instant::now() + Duration::from_secs(90);
    while Instant::now() < until {
        std::thread::sleep(Duration::from_millis(500));
    }
    log::event("service_heal_no_restart", &[]);
}

/// Whether an offer may be claimed now. With `ask_before_start` on, the
/// person must have said yes: Start on the dashboard (`approved`), or
/// `coderhelm start <ticket>` (a one-time flag); otherwise a desktop
/// notification asks and the offer waits (and goes to the cloud when it
/// expires).
pub fn may_claim(offer: &Offer, ask_before_start: bool) -> bool {
    if !(ask_before_start || offer.ask) || offer.approved {
        return true;
    }
    let flag = home::state_dir()
        .join("start")
        .join(notify::key(&offer.ticket_key));
    if flag.exists() {
        home::remove(&flag);
        return true;
    }
    false
}

/// How often the daemon reads macOS's notification setting again.
const PERMISSION_EVERY: Duration = Duration::from_secs(300);

/// What this runner can do beyond the protocol's base, for the poll.
pub fn can() -> Vec<String> {
    let mut v = vec![
        runner_api::handed::CAN_HAND_OVER.to_string(),
        runner_api::steer::CAN_STEER.to_string(),
        runner_api::open_here::CAN_OPEN_CLAUDE.to_string(),
        runner_api::open_here::CAN_OPEN_WITHOUT_COPY.to_string(),
        runner_api::open_here::CAN_GIVE_BACK_BY_BRANCH.to_string(),
        runner_api::goes_on::CAN_GO_ON.to_string(),
    ];
    if cfg!(target_os = "macos") || std::env::var_os("CODERHELM_SETTINGS_OPENER").is_some() {
        v.push(runner_api::notify::CAN_OPEN_NOTIFY_SETTINGS.to_string());
    }
    v
}

pub fn daemon(once: bool) -> i32 {
    let code = daemon_run(once);
    mark_stopped();
    code
}

fn daemon_run(once: bool) -> i32 {
    if preflight::is_root() {
        eprintln!("{}", Readiness::RunningAsRoot.line());
        return 1;
    }
    log::no_crash_dumps();
    if home::ensure().is_err() {
        return 1;
    }
    log::rotate();
    // Said within seconds of starting, before the slow first checks.
    starting_beat();
    crate::unit::note_heal_outcome();
    // An install made by an older script, or a link deleted since, heals
    // here: `coderhelm` runs by name again (crate::onpath).
    crate::onpath::heal("start");
    // An agent of an earlier version runs this daemon, and every run it
    // starts, held back by macOS: written again and reloaded, but never
    // under a run that goes on.
    let mut reload_waits = false;
    match crate::unit::reload_due(run::any_working()) {
        crate::unit::Reload::Now => reload_service(),
        crate::unit::Reload::WhenIdle => {
            reload_waits = true;
            log::event("service_heal_waits", &[("for", "the run to end")]);
        }
        crate::unit::Reload::No => {}
    }
    // Nothing started without a folder of its own starts in a repository.
    let _ = std::env::set_current_dir(home::NO_REPO);
    let crashing = note_start();
    let up_since = Instant::now();
    if crashing && home::state_dir().join("updated").exists() {
        // A new version keeps stopping: go back once.
        if update::rollback().is_ok() {
            log::event("rollback_after_crashes", &[]);
            return 1;
        }
    }
    // An unreadable settings file waits like a missing one, but says why.
    let mut cfg = home::Config::try_load().unwrap_or_else(|why| {
        log::event("settings_unreadable", &[("why", &why)]);
        home::Config::default()
    });
    if !cfg.enrolled() {
        log::event("not_enrolled", &[]);
        if once {
            return 1;
        }
        // Wait for `coderhelm setup`.
        while !home::Config::load().enrolled() {
            std::thread::sleep(Duration::from_secs(30));
        }
        cfg = home::Config::load();
    }
    // A newer version first, before this one looks at any repository. Not
    // while crashing: the version just rolled back from would come back.
    let mut last_update_check: Option<Instant> = None;
    if !once && !crashing {
        match updated() {
            Some(true) => return 0,
            Some(false) => last_update_check = Some(Instant::now()),
            // Offline, or refused: asked again after the first poll.
            None => {}
        }
    }
    let api = match Api::new(&cfg) {
        Ok(a) => Arc::new(a),
        Err(_) => return 1,
    };
    // Windows with Claude, and the buttons on their notifications: looked
    // after beside the poll, which may wait.
    {
        let (api, dev) = (api.clone(), cfg.device_id.clone());
        crate::window::forget_gone();
        std::thread::spawn(move || loop {
            for run_id in crate::window::tend() {
                let (api, dev) = (api.clone(), dev.clone());
                std::thread::spawn(move || {
                    crate::handover::give_back_from_dashboard(&api, &dev, &run_id)
                });
            }
            std::thread::sleep(Duration::from_secs(1));
        });
    }
    let runner_bin = std::env::current_exe().unwrap_or_else(|_| "coderhelm".into());
    // Rounds a crash or reboot left: their work goes up first, then they
    // finish (`checkpoint::salvage_all`).
    crate::checkpoint::salvage_all(&api, &cfg.device_id, &[], true);
    // No round is held yet: skill copies still here are from one that died.
    home::clear_setup_dir();
    let salvaging = Arc::new(AtomicBool::new(false));
    let mut last_salvage = Instant::now();
    let mut awake = crate::awake::Awake::default();
    let mut notes: Vec<runner_api::machines::MachineNote> = Vec::new();
    let mut notes_at: Option<Instant> = None;
    // Whether the runner may read the macOS privacy folders the clones sit
    // in (`crate::folder_access`): read again every 10 minutes, and at once
    // when setup or fix asks.
    let mut folder_access: Vec<runner_api::poll::FolderAccess> = Vec::new();
    let mut folder_access_at: Option<Instant> = None;
    // What rounds left before this start (a crash, a reboot): no round is
    // held yet, so everything the runner labelled goes.
    std::thread::spawn(|| crate::services::sweep_now(&[]));
    let mut sweep_clock = SweepClock::new();
    let mut docker_found = crate::services::FoundCache::default();

    let mut team = TeamState::default();
    let mut person = PersonState::default();
    let mut verdict: Option<runner_api::verdict::Verdict> = None;
    // Where plans run here, as the person reads it: worked out again when
    // their choices change (`crate::plan_space::folder_label`).
    let mut plan_folder = String::new();
    let mut plan_folder_read = false;
    let mut held: HashMap<String, Held> = HashMap::new();
    let mut picture = preflight::check(&team, &cfg.repos);
    // Rules to suggest for the picked repositories (`crate::suggest`),
    // read again with the picture.
    let mut suggestions = crate::suggest::all(&cfg.repos);
    let mut last_check = Instant::now();
    // "Use my setup": what the machine has, listed when the team allows it
    // and again every 10 minutes (names and descriptions only).
    let mut own_setup: Option<runner_api::setup::SetupInventory> = None;
    let mut own_setup_at: Option<Instant> = None;
    // "Use my MCP servers": the person's own servers and their defaults,
    // every 10 minutes off the poll's thread (a server asked for its tools
    // can take seconds; listings are cached for hours).
    let own_mcp: std::sync::Arc<std::sync::Mutex<Option<runner_api::own_mcp::OwnMcpInventory>>> =
        Default::default();
    let mut own_mcp_at: Option<Instant> = None;
    // When the person last opened this machine's page, as listed for, and
    // whether that listing is still to be made.
    let mut listed_for: i64 = 0;
    let mut listed_answers = (person.owner_answers, person.shows_mcp);
    let mut look_now = false;
    let own_mcp_busy = std::sync::Arc::new(AtomicBool::new(false));
    // Nothing is listed before the server's first answer: until then the
    // team's switch and the person's choices aren't known.
    let mut answered = false;
    // When the last question the server answered was asked, while no later
    // one failed: what a yes covers is recorded on a fresh answer only.
    let mut fresh: Option<i64> = None;
    // Whether that was done before this process took its first run.
    let mut recorded = false;
    // "How this repo runs on your machine": what the runner finds of each
    // repo's own project, every 10 minutes, off the poll's thread (a slow
    // login shell never holds the heartbeat). Old run copies go too.
    let projects: std::sync::Arc<std::sync::Mutex<Option<runner_api::project::ProjectInventory>>> =
        Default::default();
    let mut projects_at: Option<Instant> = None;
    let projects_busy = std::sync::Arc::new(AtomicBool::new(false));
    let mut last_ok = Instant::now();
    let mut claimed_once = false;
    let mut notified_ready: Option<Vec<Readiness>> = None;
    let mut backoff = 1u64;
    // Notices shown (or not) since the last poll, acknowledged in the next.
    let mut acks: Vec<NoticeAck> = Vec::new();
    // Each held run's signed-in page (from its offer), for its own notices.
    let mut links: HashMap<String, String> = HashMap::new();

    loop {
        // A settings file that doesn't read (another tool mid-write, a
        // bad edit) keeps the settings last read: only a file that reads
        // and says "not enrolled" signs the machine out and wipes its runs.
        let (now, why) = settings_now(home::Config::try_load(), &cfg);
        cfg = now;
        if let Some(why) = &why {
            log::event("settings_unreadable", &[("why", why)]);
        }
        crate::unknown::set(crate::unknown::Check::Settings, "", why.as_deref());
        if !cfg.enrolled() {
            // Signed out or wiped by another command.
            for h in held.values() {
                h.shared.signal(Signal::Wipe);
            }
            return 0;
        }
        // The reload an earlier run held up, once nothing works here.
        if reload_waits && held.is_empty() && !run::any_working() {
            reload_waits = false;
            reload_service();
        }
        // The services sweep: every hour, and first thing after a sleep.
        if sweep_clock.due() {
            if sweep_clock.woke {
                // Just woke: each round checkpoints at once.
                for h in held.values() {
                    h.shared.checkpoint_now.store(true, Ordering::SeqCst);
                }
            }
            let live: Vec<(String, u32)> = held
                .iter()
                .map(|(k, h)| (k.clone(), h.shared.round))
                .collect();
            std::thread::spawn(move || crate::services::sweep_now(&live));
        }
        // Finished runs leave.
        let done: Vec<String> = held
            .iter()
            .filter(|(_, h)| h.shared.done.load(Ordering::SeqCst))
            .map(|(k, _)| k.clone())
            .collect();
        for k in done {
            links.remove(&k);
            if let Some(h) = held.remove(&k) {
                let _ = h.handle.join();
            }
        }
        crate::window::rounds(held.keys().cloned());
        if once && claimed_once && held.is_empty() {
            return 0;
        }
        if recheck_asked() || last_check.elapsed() > Duration::from_secs(600) {
            picture = preflight::check(&team, &checked_repos(&cfg, &person));
            suggestions = crate::suggest::all(&repos_for(&cfg, &person));
            last_check = Instant::now();
            log::rotate();
        }
        awake.hold(person.keep_awake && !held.is_empty());
        if notes_at.is_none_or(|t| t.elapsed() > Duration::from_secs(600)) {
            notes = crate::facts::notes(&crate::facts::gather(
                &cfg,
                picture.claude.auth,
                person.keep_awake,
            ));
            notes_at = Some(Instant::now());
        }
        if cfg!(target_os = "macos")
            && (folder_access_at.is_none_or(|t| t.elapsed() > Duration::from_secs(600))
                || crate::folder_access::requested())
        {
            let user_home = crate::project::person_home();
            let needed = crate::folder_access::folders_of(
                &crate::folder_access::clones(&person),
                &user_home,
            );
            folder_access =
                crate::folder_access::check(&crate::folder_access::Real, &needed, &user_home);
            folder_access_at = Some(Instant::now());
        }
        let mut readiness = picture.readiness.clone();
        // Ten minutes up without stopping: the crash loop is over.
        if crashing && up_since.elapsed() < Duration::from_secs(600) {
            readiness.push(Readiness::RunnerCrashing);
        }
        if !team.min_runner_version.is_empty()
            && !runner_api::at_least(home::VERSION, &team.min_runner_version)
        {
            readiness.push(Readiness::RunnerTooOld);
        }
        readiness.sort();
        readiness.dedup();
        // Shown once per change, outside quiet hours (held until they end).
        if notified_ready.as_ref() != Some(&readiness) && !person.notify.quiet_now {
            if let Some(first) = readiness.iter().find(|r| **r != Readiness::PlanLimit) {
                let _ = notify::show(
                    "CoderHelm can't use this machine",
                    &format!("{} Run: coderhelm fix", first.line()),
                    "",
                );
            }
            notified_ready = Some(readiness.clone());
        }
        // A yes to a server that came from the page is said here, once.
        if !person.notify.quiet_now {
            crate::own_mcp::tell_approvals(&|a| {
                let (title, body) = crate::own_mcp::approval_words(a);
                let _ = notify::show(&title, &body, "");
            });
        }
        let paused_here = home::pause_flag().exists();
        let low = person.pause_on_low_battery && battery_low();
        let paused = paused_here || person.paused || team.paused || low;
        let slots = person.slots.clamp(1, 3);
        let free = if paused || !readiness.is_empty() || (once && claimed_once) {
            0
        } else {
            // An interrupted run waits for its person and does nothing:
            // its place is free for the next ticket.
            let busy = held
                .values()
                .filter(|h| !h.shared.interrupted.load(Ordering::SeqCst))
                .count();
            slots.saturating_sub(busy as u32)
        };
        // The person opened this machine's page: what it lists is read now.
        if person.list_again > listed_for {
            look_now = true;
            listed_for = person.list_again;
            own_setup_at = None;
            own_mcp_at = None;
        }
        // Their defaults depend on what the server promises.
        let promised = (person.owner_answers, person.shows_mcp);
        if promised != listed_answers {
            listed_answers = promised;
            own_mcp_at = None;
        }
        if !team.own_setup.on {
            own_setup = None;
            own_setup_at = None;
        } else if own_setup_at.is_none_or(|t| t.elapsed() > Duration::from_secs(600)) {
            own_setup = Some(crate::setup::inventory(&team.own_setup));
            own_setup_at = Some(Instant::now());
        }
        if !team.own_mcp.on {
            *own_mcp.lock().unwrap_or_else(|e| e.into_inner()) = None;
            own_mcp_at = None;
        } else if answered
            && own_mcp_at.is_none_or(|t| t.elapsed() > Duration::from_secs(600))
            && !own_mcp_busy.swap(true, Ordering::SeqCst)
        {
            own_mcp_at = Some(Instant::now());
            let clones = crate::own_mcp::known_clones(&person.projects);
            let safe = cfg.safe_env.clone();
            let policy = team.own_mcp.clone();
            let now = std::mem::take(&mut look_now);
            let (answers, shows) = (person.owner_answers, person.shows_mcp);
            let (choices, asked) = (person.mcp.clone(), fresh);
            let slot = own_mcp.clone();
            let busy = own_mcp_busy.clone();
            std::thread::spawn(move || {
                let pc = home::PersonClaude::current();
                if let Some(at) = asked {
                    if let Err(e) = crate::own_mcp::record_listed(&pc, &clones, &choices, at, shows)
                    {
                        log::event("mcp_record_failed", &[("error", &e.to_string())]);
                    }
                }
                let mut inv = crate::own_mcp::inventory(&clones, &safe, &policy, now, answers);
                let out = crate::own_mcp::left_out(&pc, &clones, &choices);
                crate::own_mcp::mark(&mut inv, &out, shows);
                *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(inv);
                busy.store(false, Ordering::SeqCst);
            });
        }
        if projects_at.is_none_or(|t| t.elapsed() > Duration::from_secs(600))
            && !projects_busy.swap(true, Ordering::SeqCst)
        {
            projects_at = Some(Instant::now());
            let mut repos: Vec<String> = picture.repos.iter().map(|r| r.repo.clone()).collect();
            for r in repos_for(&cfg, &person) {
                if !repos.contains(&r) {
                    repos.push(r);
                }
            }
            let chosen = person.projects.clone();
            let look_for = person.team_repos.clone();
            let held_ids: Vec<String> = held.keys().cloned().collect();
            let slot = projects.clone();
            let busy = projects_busy.clone();
            std::thread::spawn(move || {
                crate::project::sweep_copies(&held_ids);
                crate::give::sweep();
                let found = crate::project::inventory_with(&repos, &look_for, &chosen, false);
                crate::project::LocalState {
                    found: found.clone(),
                    chosen,
                    at: chrono::Utc::now().to_rfc3339(),
                }
                .save();
                *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(found);
                busy.store(false, Ordering::SeqCst);
            });
        }
        let copies = crate::window::copies(&crate::handover::waiting());
        let req = PollRequest {
            protocol: PROTOCOL,
            runner_version: home::VERSION.into(),
            os: preflight::os(),
            claude: picture.claude.clone(),
            readiness: readiness.clone(),
            repos: picture.repos.clone(),
            free_slots: free,
            paused: paused_here,
            on_battery: picture.on_battery,
            user_active: None,
            disk_free_mb: picture.disk_free_mb,
            toolchain: picture.toolchain.clone(),
            plan_folder: plan_folder.clone(),
            held: held
                .values()
                .map(|h| HeldRun {
                    run_id: h.shared.run_id.clone(),
                    round: h.shared.round,
                    epoch: h.shared.epoch.load(Ordering::SeqCst),
                    acked_seq: h.shared.acked_seq.load(Ordering::SeqCst),
                    alive: h.shared.alive.load(Ordering::SeqCst),
                    interrupted: h.shared.interrupted.load(Ordering::SeqCst),
                })
                .collect(),
            wait_secs: if held.is_empty() {
                crate::window::poll_wait(&copies, LONG_POLL_SECS)
            } else {
                0
            },
            acks: std::mem::take(&mut acks),
            desktop: {
                // What macOS says now, read again every few minutes (and
                // at start, so after an update that replaced the helper).
                crate::permission::refresh_every(PERMISSION_EVERY);
                Some(notify::health())
            },
            docker: docker_found.get(!person.services.is_empty()),
            setup: own_setup.clone(),
            own_mcp: own_mcp.lock().unwrap_or_else(|e| e.into_inner()).clone(),
            unchecked: crate::unknown::all(),
            suggestions: suggestions.clone(),
            can: can(),
            handed: crate::handover::known_runs(|id| {
                held.values().any(|h| h.shared.run_id == id)
                    || crate::run::journal_path(id).exists()
            })
            .into_iter()
            .take(10)
            .collect(),
            copies,
            projects: projects.lock().unwrap_or_else(|e| e.into_inner()).clone(),
            notes: notes.clone(),
            folder_access: folder_access.clone(),
        };
        let sent = Instant::now();
        let asked = crate::own_mcp::now_ms();
        fresh = None;
        let resp = api.poll(&cfg.device_id, &req);
        let resp: PollResponse = match resp {
            Ok(r) => {
                last_ok = Instant::now();
                backoff = 1;
                // Evidence a round couldn't send while offline, if its
                // round still holds the lease.
                if let Ok(k) = crate::keystore::buffer_key() {
                    crate::evidence::flush(&api, &cfg.device_id, k);
                }
                // Rounds kept while offline, now that the network is back
                // (at most every two minutes, never two at once).
                if last_salvage.elapsed() > Duration::from_secs(120)
                    && !salvaging.swap(true, Ordering::SeqCst)
                {
                    last_salvage = Instant::now();
                    let skip: Vec<String> = held.keys().cloned().collect();
                    let (a, dev, flag) = (api.clone(), cfg.device_id.clone(), salvaging.clone());
                    std::thread::spawn(move || {
                        crate::checkpoint::salvage_all(&a, &dev, &skip, false);
                        flag.store(false, Ordering::SeqCst);
                    });
                }
                r
            }
            Err(ApiError::Wipe(reason)) => {
                do_wipe(&mut held, &format!("{reason:?}").to_lowercase());
                return 0;
            }
            Err(e) => {
                // Acknowledged with the next poll that goes through.
                acks = req.acks.clone();
                log::event("poll_failed", &[("error", &e.code())]);
                if !held.is_empty() && last_ok.elapsed() > Duration::from_secs(LEASE_SECS as u64) {
                    // Past three missed renewals the lease may lapse on the
                    // server, but the team's wait keeps it for this machine
                    // a while: Claude goes on, the work stays here, and the
                    // first poll that goes through says whether the round
                    // is still ours (renewed) or moved on (`epoch_moved`,
                    // the cloud goes on from the last checkpoint).
                    log::event(
                        "offline",
                        &[("seconds", &last_ok.elapsed().as_secs().to_string())],
                    );
                }
                write_status(
                    &cfg,
                    &team,
                    &readiness,
                    &picture,
                    paused,
                    &held,
                    slots,
                    false,
                    verdict.as_ref(),
                    servers_off(&own_mcp, &person, &team),
                );
                std::thread::sleep(Duration::from_secs(backoff.min(if held.is_empty() {
                    60
                } else {
                    10
                })));
                backoff = (backoff * 2).min(60);
                continue;
            }
        };
        team = resp.team.clone();
        if let Some(v) = &resp.verdict {
            if let Some(line) = verdict_changed(verdict.as_ref(), v) {
                let _ = notify::show(&line.0, &line.1, "");
            }
            verdict = Some(v.clone());
        }
        if resp.person.projects != person.projects {
            // New choices: look again now (the chosen clone, its files).
            projects_at = None;
        }
        if resp.person.team_repos != person.team_repos {
            // The team's repos changed (or this is the first answer): look
            // for clones of them now.
            projects_at = None;
        }
        let repos_changed = resp.person.repos != person.repos;
        let team_repos_changed = resp.person.team_repos != person.team_repos;
        if resp.person.projects != person.projects
            || resp.person.plan_folder != person.plan_folder
            || !plan_folder_read
        {
            plan_folder_read = true;
            plan_folder =
                crate::plan_space::folder_label(&resp.person.plan_folder, &resp.person.projects);
        }
        if !answered || resp.person.mcp != person.mcp {
            // The first answer, or a server turned on or off: list now.
            answered = true;
            own_mcp_at = None;
        }
        person = resp.person.clone();
        fresh = Some(asked);
        if (repos_changed || team_repos_changed) && cfg.repos.is_empty() {
            // The picked repos come from the server: say at once whether
            // each is ready here, so offers for them aren't held back.
            picture = preflight::check(&team, &checked_repos(&cfg, &person));
            last_check = Instant::now();
        }

        match &resp.command {
            Some(Command::Wipe { reason }) => {
                do_wipe(&mut held, &format!("{reason:?}").to_lowercase());
                return 0;
            }
            Some(Command::StopAll) => {
                for h in held.values() {
                    h.shared.signal(Signal::Paused);
                }
            }
            None => {}
        }
        if team.paused {
            for h in held.values() {
                h.shared.signal(Signal::Paused);
            }
        }
        for l in &resp.leases {
            let Some(h) = held.get(&l.run_id) else {
                continue;
            };
            match l.verdict {
                LeaseVerdict::Held => {
                    if !l.run_token.is_empty() {
                        *h.shared.token.lock().unwrap_or_else(|e| e.into_inner()) =
                            l.run_token.clone();
                    }
                    // What people told the run: the round puts it into its
                    // session at once (`runner_api::steer`).
                    h.shared.hear(&l.steer);
                }
                LeaseVerdict::EpochMoved => {
                    h.shared.signal(Signal::EpochMoved);
                    if l.cancelled {
                        // It ended; nobody goes on with it.
                        continue;
                    }
                    // The same key as the server's notice when the cloud
                    // takes the round: shown once.
                    let id = runner_api::notify::key(
                        &h.shared.run_id,
                        h.shared.round,
                        Moment::MovedToCloud,
                        h.shared.epoch.load(Ordering::SeqCst),
                    );
                    if person.notify.show_now(Moment::MovedToCloud) && cfg.first_showing(&id) {
                        let _ = cfg.save();
                        let (t, b) =
                            runner_api::notify::words("moved_to_cloud", &h.shared.ticket_key);
                        let _ = notify::show(&t, &b, links.get(&l.run_id).map_or("", |s| s));
                    }
                }
                LeaseVerdict::Stop => h.shared.signal(Signal::Stop),
                LeaseVerdict::HandedOver => {
                    let link = links.get(&l.run_id).map_or("", |s| s);
                    crate::window::remember_link(&l.run_id, link);
                    crate::window::new_copy_comes(&l.run_id);
                    h.shared.signal(Signal::HandedOver)
                }
            }
        }
        // "Work on it in Claude Code" on the run page.
        for ask in resp.open.iter().take(5) {
            crate::window::asked(ask, person.open_window);
        }
        // Copies the person gave back on the run page.
        for run_id in resp.give_back.iter().take(5) {
            let (api, dev, run_id) = (api.clone(), cfg.device_id.clone(), run_id.clone());
            crate::window::back_heard(&run_id);
            std::thread::spawn(move || {
                crate::handover::give_back_from_dashboard(&api, &dev, &run_id);
                crate::window::back_done(&run_id);
            });
        }
        // The first run may come with the first answer: what the person
        // approved in Claude Code is recorded before it starts, and waited
        // for a moment at most.
        if !recorded && !resp.offers.is_empty() && team.own_mcp.on {
            recorded = true;
            let clones = crate::own_mcp::known_clones(&person.projects);
            let (choices, shows) = (person.mcp.clone(), person.shows_mcp);
            let (done, wait) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                let pc = home::PersonClaude::current();
                let r = crate::own_mcp::record_listed(&pc, &clones, &choices, asked, shows);
                if let Err(e) = r {
                    log::event("mcp_record_failed", &[("error", &e.to_string())]);
                }
                let _ = done.send(());
            });
            let _ = wait.recv_timeout(Duration::from_secs(15));
        }
        let mut cfg_changed = false;
        for n in &resp.notices {
            if n.kind == runner_api::notify::OPEN_SETTINGS_KIND {
                // "Open settings on my Mac" on the dashboard: System
                // Settings opens at CoderHelm's notifications; nothing is
                // shown. The status is read again while the person
                // switches it on.
                let opened = if cfg.first_showing(&n.id) {
                    cfg_changed = true;
                    let r = crate::permission::open_settings();
                    if r.is_ok() {
                        crate::permission::watch_after_settings();
                    }
                    r
                } else {
                    Ok(())
                };
                acks.push(NoticeAck {
                    id: n.id.clone(),
                    shown: opened.is_ok(),
                    via: runner_api::notify::VIA_SETTINGS.into(),
                    reason: opened.err().unwrap_or_default(),
                });
                continue;
            }
            // Every notice is acknowledged: shown now, shown before (this
            // machine's own, with the same key), or why not.
            let shown = if cfg.first_showing(&n.id) {
                cfg_changed = true;
                let (t, b) = notify::words(n);
                notify::deliver(&t, &b, &n.link)
            } else {
                Ok("")
            };
            acks.push(NoticeAck {
                id: n.id.clone(),
                shown: shown.is_ok(),
                via: shown.as_ref().map(|v| v.to_string()).unwrap_or_default(),
                reason: shown.err().unwrap_or_default(),
            });
        }
        if cfg_changed {
            let _ = cfg.save();
        }

        // New work.
        // Team work routed here comes with the person's own tickets off too
        // (`Offer::allowed_by`): only the kinds they allow on this machine.
        let mut free_now = if paused
            || team.paused
            || !team.local_runs_on
            || (!person.on && person.team_work.is_empty())
        {
            0
        } else {
            free
        };
        for offer in &resp.offers {
            if free_now == 0 || held.contains_key(&offer.run_id) {
                break;
            }
            if !offer.allowed_by(&person) {
                continue;
            }
            let repos = repos_for(&cfg, &person);
            if !repos.is_empty() && !repos.contains(&offer.repo) {
                continue;
            }
            if picture
                .repos
                .iter()
                .any(|r| r.repo == offer.repo && !r.ready)
            {
                continue;
            }
            // Two pieces of work: its person picks one first.
            if crate::two_works::waits(offer) || !may_claim(offer, person.ask_before_start) {
                crate::runs::awaiting(offer);
                if person.notify.show_now(Moment::AskStart)
                    && cfg.first_showing(&format!("offer:{}", offer.offer_id))
                {
                    let _ = cfg.save();
                    let (t, b) = runner_api::notify::words("ask_start", &offer.ticket_key);
                    let _ = notify::show(&t, &b, &offer.link);
                }
                continue;
            }
            // Before every claim.
            picture = preflight::check(&team, &checked_repos(&cfg, &person));
            last_check = Instant::now();
            if !picture.readiness.is_empty() {
                break;
            }
            let from_kept = crate::two_works::from_here(&offer.run_id);
            match api.claim(&cfg.device_id, &offer.run_id, &offer.offer_id, from_kept) {
                Ok(claimed) => {
                    let shared = Arc::new(Shared {
                        run_id: claimed.run_id.clone(),
                        ticket_key: claimed.brief.ticket_key.clone(),
                        repo: claimed.brief.repo.clone(),
                        round: claimed.round,
                        epoch: AtomicU64::new(claimed.epoch),
                        token: Arc::new(Mutex::new(claimed.run_token.clone())),
                        signal: Mutex::new(None),
                        alive: AtomicBool::new(false),
                        interrupted: AtomicBool::new(false),
                        done: AtomicBool::new(false),
                        acked_seq: AtomicU64::new(0),
                        started: Instant::now(),
                        task: Mutex::new(String::new()),
                        checkpoint_now: AtomicBool::new(false),
                        inbox: Mutex::new(Vec::new()),
                        heard: Mutex::new(std::collections::HashSet::new()),
                    });
                    let total_tasks = claimed.brief.plan.len();
                    let ctx = run::Ctx {
                        api: api.clone(),
                        device_id: cfg.device_id.clone(),
                        team: team.clone(),
                        allowed: person.allowed_commands.clone(),
                        services: person.services.clone(),
                        person: person.clone(),
                        runner_bin: runner_bin.clone(),
                        cfg: cfg.clone(),
                    };
                    let s2 = shared.clone();
                    let handle = std::thread::spawn(move || run::run(ctx, claimed, s2));
                    // The same key as the server's notice of the start, which
                    // the person's other machines show.
                    let id = runner_api::notify::key(
                        &offer.run_id,
                        shared.round,
                        Moment::Started,
                        shared.epoch.load(Ordering::SeqCst),
                    );
                    if person.notify.show_now(Moment::Started) && cfg.first_showing(&id) {
                        let _ = cfg.save();
                        let (t, b) = runner_api::notify::words("started", &offer.ticket_key);
                        let _ = notify::show(&t, &b, &offer.link);
                    }
                    links.insert(offer.run_id.clone(), offer.link.clone());
                    held.insert(
                        offer.run_id.clone(),
                        Held {
                            shared,
                            handle,
                            total_tasks,
                        },
                    );
                    crate::window::rounds(held.keys().cloned());
                    free_now -= 1;
                    claimed_once = true;
                    if once {
                        break;
                    }
                }
                Err(ApiError::Wipe(reason)) => {
                    do_wipe(&mut held, &format!("{reason:?}").to_lowercase());
                    return 0;
                }
                Err(e) => log::event(
                    "claim_failed",
                    &[("run", &offer.run_id), ("error", &e.code())],
                ),
            }
        }
        write_status(
            &cfg,
            &team,
            &readiness,
            &picture,
            paused,
            &held,
            person.slots.clamp(1, 3),
            true,
            verdict.as_ref(),
            servers_off(&own_mcp, &person, &team),
        );

        // Updates, only between runs, at most every 6 hours.
        if held.is_empty()
            && !once
            && last_update_check.is_none_or(|t| t.elapsed() > Duration::from_secs(6 * 3600))
        {
            last_update_check = Some(Instant::now());
            if updated() == Some(true) {
                return 0;
            }
        }

        // Pace: with a run held, a heartbeat every 30 s.
        if !held.is_empty() {
            let gap = Duration::from_secs(HEARTBEAT_SECS);
            let next = Duration::from_millis(resp.next_poll_ms.max(1000)).min(gap);
            let until = sent + next;
            while Instant::now() < until {
                if held.values().any(|h| h.shared.done.load(Ordering::SeqCst)) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(500));
            }
        } else if resp.offers.is_empty() && sent.elapsed() < Duration::from_secs(2) {
            // The server answered at once with nothing: don't spin.
            std::thread::sleep(Duration::from_millis(resp.next_poll_ms.clamp(2000, 30_000)));
        }
    }
}

/// When the services sweep is due: hourly, or when the wall clock jumped
/// past the monotonic one (the machine slept).
pub struct SweepClock {
    /// The last `due` was a wake.
    pub woke: bool,
    last: Instant,
    wall: std::time::SystemTime,
    mono: Instant,
}

impl SweepClock {
    pub fn new() -> SweepClock {
        SweepClock {
            woke: false,
            last: Instant::now(),
            wall: std::time::SystemTime::now(),
            mono: Instant::now(),
        }
    }

    /// A sleep shows as wall time passing that the monotonic clock didn't
    /// count (it stops while the machine sleeps).
    pub fn slept(wall_gap: Duration, mono_gap: Duration) -> bool {
        wall_gap > mono_gap + Duration::from_secs(120)
    }

    pub fn due(&mut self) -> bool {
        let wall_gap = std::time::SystemTime::now()
            .duration_since(self.wall)
            .unwrap_or_default();
        let woke = Self::slept(wall_gap, self.mono.elapsed());
        self.woke = woke;
        self.wall = std::time::SystemTime::now();
        self.mono = Instant::now();
        if woke || self.last.elapsed() > Duration::from_secs(3600) {
            self.last = Instant::now();
            return true;
        }
        false
    }
}

impl Default for SweepClock {
    fn default() -> Self {
        Self::new()
    }
}

fn repos_for(cfg: &home::Config, person: &PersonState) -> Vec<String> {
    if cfg.repos.is_empty() {
        person.repos.clone()
    } else {
        cfg.repos.clone()
    }
}

/// The notification when the machine goes from ready to not ready, or
/// back: the verdict's own words. None on the first answer and while it
/// stays on the same side.
pub fn verdict_changed(
    was: Option<&runner_api::verdict::Verdict>,
    now: &runner_api::verdict::Verdict,
) -> Option<(String, String)> {
    use runner_api::verdict::VerdictState as S;
    let was = was?;
    if (was.state == S::Ready) == (now.state == S::Ready) {
        return None;
    }
    let body = crate::cli::fix_words(now).unwrap_or_default();
    Some((now.headline.clone(), body))
}

/// The repos whose readiness the heartbeat reports: the picked ones, or,
/// with none picked ("any repo you can read"), every team repo the person
/// may run here, so the router sees each one ready or not.
fn checked_repos(cfg: &home::Config, person: &PersonState) -> Vec<String> {
    match repos_for(cfg, person) {
        r if r.is_empty() => person.team_repos.clone(),
        r => r,
    }
}

fn do_wipe(held: &mut HashMap<String, Held>, reason: &str) {
    for h in held.values() {
        h.shared.signal(Signal::Wipe);
    }
    for (_, h) in held.drain() {
        let _ = h.handle.join();
    }
    wipe::wipe(reason, false);
    // The rounds' services were stopped with their rounds; anything else
    // the runner labelled goes too.
    crate::services::sweep_now(&[]);
    let (t, b) = if reason == wipe::SIGNIN_REUSED {
        (
            "This machine was disconnected".into(),
            "An old copy of its sign-in was used again. Connect it again: coderhelm setup".into(),
        )
    } else {
        runner_api::notify::words("removed", "")
    };
    let _ = notify::show(&t, &b, "");
}

/// Whether this daemon's own first report is out; held while either
/// writes, so the start's beat never lands on top of it.
static REPORTED: std::sync::Mutex<bool> = std::sync::Mutex::new(false);

/// The start's beat: the last report, with its time now, `starting` and no
/// runs (none is held yet).
fn starting_status(last: Status, at: &str) -> Status {
    Status {
        at: at.to_string(),
        runs: Vec::new(),
        starting: true,
        ..last
    }
}

/// From the start until the first report of the loop (its checks and its
/// first poll can take a minute or more on a busy Mac), the last report is
/// written again every 20 seconds marked `starting`, so `coderhelm status`
/// never says the service stopped while it is starting. Ten minutes at
/// most: a daemon stuck longer reads as stopped. Nothing when no report was
/// ever written (a first setup waits for the real one).
fn starting_beat() {
    let beat = || -> bool {
        let done = REPORTED.lock().unwrap_or_else(|e| e.into_inner());
        if *done {
            return false;
        }
        let Some(last) = read_status() else {
            return false;
        };
        let at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        if let Ok(b) = serde_json::to_vec_pretty(&starting_status(last, &at)) {
            let _ = home::write_private(&status_path(), &b);
        }
        true
    };
    if !beat() {
        return;
    }
    std::thread::spawn(move || {
        let until = Instant::now() + Duration::from_secs(600);
        while Instant::now() < until {
            std::thread::sleep(Duration::from_secs(20));
            if !beat() {
                return;
            }
        }
    });
}

/// [`Status::servers_off`], once the servers are listed.
fn servers_off(
    listed: &std::sync::Mutex<Option<runner_api::own_mcp::OwnMcpInventory>>,
    person: &PersonState,
    team: &TeamState,
) -> Vec<String> {
    let listed = listed.lock().unwrap_or_else(|e| e.into_inner());
    listed.as_ref().map_or_else(Vec::new, |inv| {
        crate::own_mcp::went_off_lines(inv, &person.mcp_were_on, &person.mcp, &team.own_mcp)
    })
}

#[allow(clippy::too_many_arguments)]
fn write_status(
    cfg: &home::Config,
    team: &TeamState,
    readiness: &[Readiness],
    picture: &preflight::Picture,
    paused: bool,
    held: &HashMap<String, Held>,
    slots: u32,
    connected: bool,
    verdict: Option<&runner_api::verdict::Verdict>,
    servers_off: Vec<String>,
) {
    let s = Status {
        at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        machine: cfg.machine_name.clone(),
        team: cfg.team_name.clone(),
        readiness: readiness.to_vec(),
        repos: picture.repos.clone(),
        paused,
        team_paused: team.paused,
        runs: held
            .values()
            .map(|h| RunLine {
                ticket_key: h.shared.ticket_key.clone(),
                task: h
                    .shared
                    .task
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone(),
                minutes: h.shared.started.elapsed().as_secs() / 60,
                total_tasks: h.total_tasks,
                run_id: h.shared.run_id.clone(),
                repo: h.shared.repo.clone(),
                round: h.shared.round,
            })
            .collect(),
        slots,
        auth: picture.claude.auth,
        connected,
        verdict: verdict.cloned(),
        team_state: team.clone(),
        unchecked: crate::unknown::all(),
        servers_off,
        starting: false,
    };
    let mut done = REPORTED.lock().unwrap_or_else(|e| e.into_inner());
    if let Ok(b) = serde_json::to_vec_pretty(&s) {
        let _ = home::write_private(&status_path(), &b);
    }
    *done = true;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unreadable_settings_file_keeps_the_machine_enrolled() {
        let last = home::Config {
            device_id: "dev_maple".into(),
            team_id: "team_cedar".into(),
            ..Default::default()
        };
        let (now, why) = settings_now(Err("its settings file doesn't read".into()), &last);
        assert!(
            now.enrolled(),
            "an unreadable file must not wipe the machine's runs"
        );
        assert_eq!(now.device_id, "dev_maple");
        assert!(why.is_some());
        // A file that reads and says signed out is a real "no".
        let (now, why) = settings_now(Ok(home::Config::default()), &last);
        assert!(!now.enrolled());
        assert!(why.is_none());
    }

    #[test]
    fn a_sleep_is_a_wall_clock_jump_the_monotonic_clock_missed() {
        let m = Duration::from_secs(30);
        assert!(!SweepClock::slept(Duration::from_secs(31), m));
        assert!(SweepClock::slept(Duration::from_secs(3 * 3600), m));
        let mut c = SweepClock::new();
        assert!(!c.due());
    }
    use runner_api::run::RoundKind;

    #[test]
    fn only_a_run_that_ended_without_saying_so_counts_toward_keeps_stopping() {
        let dead = |_: i32| false;
        let alive = |_: i32| true;
        // Ended cleanly (no marker): a restart, an update, setup again.
        assert!(!ended_uncleanly(None, 10, dead));
        // The marker left by a process that's gone: a crash.
        assert!(ended_uncleanly(Some("4242\n"), 10, dead));
        // Still running (a second daemon by hand), or this very process.
        assert!(!ended_uncleanly(Some("4242"), 10, alive));
        assert!(!ended_uncleanly(Some("10"), 10, dead));
        assert!(!ended_uncleanly(Some("garbage"), 10, dead));
    }

    #[test]
    fn the_start_beat_keeps_the_last_report_with_no_runs() {
        let last = Status {
            at: "2026-12-21T12:00:00Z".into(),
            machine: "Priya's MacBook".into(),
            connected: true,
            runs: vec![RunLine {
                ticket_key: "FERN-12".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let s = starting_status(last, "2026-12-21T12:05:00Z");
        assert_eq!(s.at, "2026-12-21T12:05:00Z");
        assert!(s.starting && s.runs.is_empty() && s.connected);
        assert_eq!(s.machine, "Priya's MacBook");
        let text = serde_json::to_string(&s).unwrap();
        assert!(text.contains("\"starting\":true"));
        // A real report doesn't carry the word at all.
        let real = serde_json::to_string(&Status::default()).unwrap();
        assert!(!real.contains("starting"), "{real}");
    }

    #[test]
    fn three_clean_restarts_are_not_a_crash_loop() {
        let _h = home::testenv::home("starts");
        home::ensure().unwrap();
        for _ in 0..4 {
            assert!(!note_start(), "a clean restart is no crash");
            mark_stopped();
        }
        // Three that ended without saying so are.
        let mut looping = false;
        for _ in 0..3 {
            std::fs::write(running_marker(), "999999").unwrap();
            looping = note_start();
        }
        assert!(looping);
        mark_stopped();
    }

    #[test]
    fn a_notification_says_when_the_machine_stops_or_starts_taking_tickets() {
        use runner_api::verdict::{verdict, VerdictInput};
        use runner_api::Readiness;
        let base = VerdictInput {
            os: runner_api::Os::Macos,
            local_runs_on: true,
            person_allowed: true,
            github_linked: true,
            online: true,
            ..Default::default()
        };
        let ready = verdict(&base);
        let out = [Readiness::ClaudeSignedOut];
        let signed_out = verdict(&VerdictInput {
            readiness: &out,
            ..base.clone()
        });
        assert_eq!(verdict_changed(None, &ready), None);
        assert_eq!(verdict_changed(Some(&ready), &ready), None);
        let (title, body) = verdict_changed(Some(&ready), &signed_out).unwrap();
        assert_eq!(
            title,
            "Not running tickets: Claude is signed out for CoderHelm runs."
        );
        assert_eq!(
            body,
            "Fix: Sign in to Claude for CoderHelm. Run: coderhelm claude-login"
        );
        let (title, _) = verdict_changed(Some(&signed_out), &ready).unwrap();
        assert_eq!(title, "Ready: tickets run on this Mac.");
    }

    #[test]
    fn with_no_repo_picked_the_heartbeat_reports_every_team_repo() {
        let cfg = home::Config::default();
        let person = PersonState {
            team_repos: vec!["larkspur/checkout".into(), "larkspur/web".into()],
            ..Default::default()
        };
        assert_eq!(
            checked_repos(&cfg, &person),
            vec!["larkspur/checkout".to_string(), "larkspur/web".to_string()]
        );
        // Picks narrow it.
        let picked = PersonState {
            repos: vec!["larkspur/web".into()],
            ..person
        };
        assert_eq!(
            checked_repos(&cfg, &picked),
            vec!["larkspur/web".to_string()]
        );
    }

    fn offer(approved: bool) -> Offer {
        Offer {
            offer_id: "off_1".into(),
            ask: false,
            run_id: "run_1".into(),
            round: 1,
            round_kind: RoundKind::Initial,
            ticket_key: "SHOP-412".into(),
            repo: "larkspur/checkout".into(),
            expires_at: "2026-12-14T10:02:00Z".into(),
            approved,
            link: String::new(),
            team_kind: None,
            sent: None,
        }
    }

    #[test]
    fn ask_before_start_waits_for_a_yes() {
        let _h = home::testenv::home("claim");
        home::ensure().unwrap();
        // Not asking: claim.
        assert!(may_claim(&offer(false), false));
        let interrupted = Offer {
            ask: true,
            ..offer(false)
        };
        assert!(!may_claim(&interrupted, false));
        // Asking, no yes yet: wait.
        assert!(!may_claim(&offer(false), true));
        // Start on the dashboard: claim without asking.
        assert!(may_claim(&offer(true), true));
        // `coderhelm start SHOP-412`: claim once.
        assert_eq!(crate::cli::start(&["SHOP-412".to_string()]), 0);
        assert!(may_claim(&offer(false), true));
        assert!(!may_claim(&offer(false), true));
        // An approved offer arrives in the wire format with the field, and
        // an older server without it still parses (not approved).
        let v = serde_json::to_value(offer(true)).unwrap();
        assert_eq!(v["approved"], true);
        let mut old = v.clone();
        old.as_object_mut().unwrap().remove("approved");
        let o: Offer = serde_json::from_value(old).unwrap();
        assert!(!o.approved);
    }
}
