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
    pub connected: bool,
    /// The checks the daemon couldn't make, each with why.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unchecked: Vec<runner_api::unchecked::Unchecked>,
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

/// Restarts in the last 10 minutes; 3 or more is a crash loop.
fn note_start() -> bool {
    let p = home::state_dir().join("starts");
    let now = chrono::Utc::now().timestamp();
    let mut v: Vec<i64> = std::fs::read_to_string(&p)
        .unwrap_or_default()
        .lines()
        .filter_map(|l| l.parse().ok())
        .filter(|t| now - t < 600)
        .collect();
    v.push(now);
    let _ = home::write_private(
        &p,
        v.iter()
            .map(|t| t.to_string())
            .collect::<Vec<_>>()
            .join("\n")
            .as_bytes(),
    );
    v.len() >= 3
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

/// Whether an offer may be claimed now. With `ask_before_start` on, the
/// person must have said yes: Start on the dashboard (`approved`), or
/// `coderhelm start <ticket>` (a one-time flag); otherwise a desktop
/// notification asks and the offer waits (and goes to the cloud when it
/// expires).
pub fn may_claim(offer: &Offer, ask_before_start: bool) -> bool {
    if !ask_before_start || offer.approved {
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
    ];
    if cfg!(target_os = "macos") || std::env::var_os("CODERHELM_SETTINGS_OPENER").is_some() {
        v.push(runner_api::notify::CAN_OPEN_NOTIFY_SETTINGS.to_string());
    }
    v
}

pub fn daemon(once: bool) -> i32 {
    if preflight::is_root() {
        eprintln!("{}", Readiness::RunningAsRoot.line());
        return 1;
    }
    log::no_crash_dumps();
    if home::ensure().is_err() {
        return 1;
    }
    log::rotate();
    // An install made by an older script, or a link deleted since, heals
    // here: `coderhelm` runs by name again (crate::onpath).
    crate::onpath::heal("start");
    let crashing = note_start();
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
    let api = match Api::new(&cfg) {
        Ok(a) => Arc::new(a),
        Err(_) => return 1,
    };
    let runner_bin = std::env::current_exe().unwrap_or_else(|_| "coderhelm".into());
    // Rounds a crash or reboot left: their work goes up first, then they
    // finish (`checkpoint::salvage_all`).
    crate::checkpoint::salvage_all(&api, &cfg.device_id, &[], true);
    let salvaging = Arc::new(AtomicBool::new(false));
    let mut last_salvage = Instant::now();
    let mut awake = crate::awake::Awake::default();
    let mut notes: Vec<runner_api::machines::MachineNote> = Vec::new();
    let mut notes_at: Option<Instant> = None;
    // What rounds left before this start (a crash, a reboot): no round is
    // held yet, so everything the runner labelled goes.
    std::thread::spawn(|| crate::services::sweep_now(&[]));
    let mut sweep_clock = SweepClock::new();
    let mut docker_found = crate::services::FoundCache::default();

    let mut team = TeamState::default();
    let mut person = PersonState::default();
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
    let own_mcp_busy = std::sync::Arc::new(AtomicBool::new(false));
    // "How this repo runs on your machine": what the runner finds of each
    // repo's own project, every 10 minutes, off the poll's thread (a slow
    // login shell never holds the heartbeat). Old run copies go too.
    let projects: std::sync::Arc<std::sync::Mutex<Option<runner_api::project::ProjectInventory>>> =
        Default::default();
    let mut projects_at: Option<Instant> = None;
    let projects_busy = std::sync::Arc::new(AtomicBool::new(false));
    let mut last_ok = Instant::now();
    let mut last_update_check: Option<Instant> = None;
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
        if once && claimed_once && held.is_empty() {
            return 0;
        }
        if recheck_asked() || last_check.elapsed() > Duration::from_secs(600) {
            picture = preflight::check(&team, &repos_for(&cfg, &person));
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
        let mut readiness = picture.readiness.clone();
        if crashing {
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
        let paused_here = home::pause_flag().exists();
        let low = person.pause_on_low_battery && battery_low();
        let paused = paused_here || person.paused || team.paused || low;
        let slots = person.slots.clamp(1, 3);
        let free = if paused || !readiness.is_empty() || (once && claimed_once) {
            0
        } else {
            slots.saturating_sub(held.len() as u32)
        };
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
        } else if own_mcp_at.is_none_or(|t| t.elapsed() > Duration::from_secs(600))
            && !own_mcp_busy.swap(true, Ordering::SeqCst)
        {
            own_mcp_at = Some(Instant::now());
            let clones = crate::own_mcp::known_clones(&person.projects);
            let safe = cfg.safe_env.clone();
            let policy = team.own_mcp.clone();
            let slot = own_mcp.clone();
            let busy = own_mcp_busy.clone();
            std::thread::spawn(move || {
                let inv = crate::own_mcp::inventory(&clones, &safe, &policy);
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
                })
                .collect(),
            wait_secs: if held.is_empty() { LONG_POLL_SECS } else { 0 },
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
            handed: crate::handover::all()
                .into_iter()
                .take(10)
                .map(|h| h.run_id)
                .collect(),
            projects: projects.lock().unwrap_or_else(|e| e.into_inner()).clone(),
            notes: notes.clone(),
        };
        let sent = Instant::now();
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
                write_status(&cfg, &team, &readiness, &picture, paused, &held, false);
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
        if resp.person.projects != person.projects
            || resp.person.plan_folder != person.plan_folder
            || !plan_folder_read
        {
            plan_folder_read = true;
            plan_folder =
                crate::plan_space::folder_label(&resp.person.plan_folder, &resp.person.projects);
        }
        person = resp.person.clone();
        if repos_changed && cfg.repos.is_empty() {
            // The picked repos come from the server: say at once whether
            // each is ready here, so offers for them aren't held back.
            picture = preflight::check(&team, &repos_for(&cfg, &person));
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
                LeaseVerdict::HandedOver => h.shared.signal(Signal::HandedOver),
            }
        }
        // Copies the person gave back on the run page.
        for run_id in resp.give_back.iter().take(5) {
            let (api, dev, run_id) = (api.clone(), cfg.device_id.clone(), run_id.clone());
            std::thread::spawn(move || {
                crate::handover::give_back_from_dashboard(&api, &dev, &run_id)
            });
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
            if !may_claim(offer, person.ask_before_start) {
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
            picture = preflight::check(&team, &repos_for(&cfg, &person));
            last_check = Instant::now();
            if !picture.readiness.is_empty() {
                break;
            }
            match api.claim(&cfg.device_id, &offer.run_id, &offer.offer_id) {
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
        write_status(&cfg, &team, &readiness, &picture, paused, &held, true);

        // Updates, only between runs, at most every 6 hours.
        if held.is_empty()
            && !once
            && last_update_check.is_none_or(|t| t.elapsed() > Duration::from_secs(6 * 3600))
        {
            last_update_check = Some(Instant::now());
            match update::update_now() {
                Ok(Some(tag)) => {
                    log::event("updated", &[("tag", &tag)]);
                    // The unit restarts us on the new binary.
                    return 0;
                }
                Ok(None) => log::event("update_checked", &[("version", home::VERSION)]),
                Err(why) => log::event("update_refused", &[("why", &why)]),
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
    let (t, b) = runner_api::notify::words("removed", "");
    let _ = notify::show(&t, &b, "");
}

fn write_status(
    cfg: &home::Config,
    team: &TeamState,
    readiness: &[Readiness],
    picture: &preflight::Picture,
    paused: bool,
    held: &HashMap<String, Held>,
    connected: bool,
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
        connected,
        unchecked: crate::unknown::all(),
    };
    if let Ok(b) = serde_json::to_vec_pretty(&s) {
        let _ = home::write_private(&status_path(), &b);
    }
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

    fn offer(approved: bool) -> Offer {
        Offer {
            offer_id: "off_1".into(),
            run_id: "run_1".into(),
            round: 1,
            round_kind: RoundKind::Initial,
            ticket_key: "SHOP-412".into(),
            repo: "larkspur/checkout".into(),
            expires_at: "2026-12-14T10:02:00Z".into(),
            approved,
            link: String::new(),
            team_kind: None,
        }
    }

    #[test]
    fn ask_before_start_waits_for_a_yes() {
        let _h = home::testenv::home("claim");
        home::ensure().unwrap();
        // Not asking: claim.
        assert!(may_claim(&offer(false), false));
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
