//! What runs on this machine, chosen from the terminal: the choices screen
//! `coderhelm setup` shows after the browser approval, and `coderhelm add`,
//! `remove`, `repos`, `settings` and a bare `coderhelm`.
//!
//! Nothing here keeps its own copy of a choice: every one is the person's
//! record on the server (`POST /api/runner/settings`), the same one Your
//! machine shows. The machine keeps only where its clones are (the links
//! `coderhelm project link` writes).
//!
//! Repos come from the machine: the clone the command runs in, and clones
//! of the team's repos in the usual code folders of the home folder. The
//! folders macOS guards (Documents, Desktop, Downloads) are read only from
//! the person's own terminal, and only after they say yes (or pass
//! `--scan-all`), unless the command runs inside one.

use std::path::{Path, PathBuf};

use runner_api::choices::{self, Choices, ChoicesPatch, RunnerSettings, SETTINGS};
use runner_api::project::{ProjectFound, ProjectSave, RepoProject};

use crate::api::{Api, ApiError};
use crate::cli::{ask, interactive};
use crate::{home, project};

// ── Finding repos on this machine ──────────────────────────────────────

/// A clone of one of the team's repos.
#[derive(Debug, Clone)]
pub struct Found {
    pub repo: String,
    pub dir: PathBuf,
    /// `~/code/checkout`.
    pub label: String,
    /// The command ran inside it.
    pub here: bool,
    pub project: ProjectFound,
}

/// The team's repo `remotes` names (a fork's clone has two remotes; the
/// team's one counts), as the team writes it.
pub fn team_repo_of(remotes: &[String], team_repos: &[String]) -> Option<String> {
    remotes.iter().find_map(|r| {
        team_repos
            .iter()
            .find(|t| t.eq_ignore_ascii_case(r))
            .cloned()
    })
}

/// Clones of `team_repos` on this machine: the one `cwd` is in first,
/// then the usual code folders (and Documents, Desktop and Downloads when
/// `deep`), one clone per repo, by name.
pub fn discover(team_repos: &[String], cwd: Option<&Path>, deep: bool) -> Vec<Found> {
    let mut out: Vec<Found> = Vec::new();
    if let Some((dir, remotes)) = cwd.and_then(project::clone_of) {
        if let Some(repo) = team_repo_of(&remotes, team_repos) {
            out.push(found(&repo, &dir, true));
        }
    }
    let mut by_repo: Vec<(String, PathBuf)> =
        project::find_clones(team_repos, &project::scan_roots(deep), 4, deep)
            .into_iter()
            .filter_map(|(r, mut dirs)| {
                dirs.sort();
                dirs.into_iter().next().map(|d| (r, d))
            })
            .collect();
    // Linked before (`coderhelm project link`, `coderhelm add`).
    for (repo, l) in project::Links::load().links {
        let d = project::unlabel(&l);
        if team_repos.iter().any(|t| t.eq_ignore_ascii_case(&repo))
            && project::clone_ok(&d, &repo)
            && (deep || project::privacy_folder_of(&d).is_none())
        {
            by_repo.retain(|(r, _)| !r.eq_ignore_ascii_case(&repo));
            by_repo.push((repo, d));
        }
    }
    by_repo.sort_by_key(|(r, _)| r.to_ascii_lowercase());
    for (repo, dir) in by_repo {
        if !out.iter().any(|f| f.repo.eq_ignore_ascii_case(&repo)) {
            out.push(found(&repo, &dir, false));
        }
    }
    out
}

fn found(repo: &str, dir: &Path, here: bool) -> Found {
    Found {
        repo: repo.to_string(),
        dir: dir.to_path_buf(),
        label: project::label(dir),
        here,
        project: project::quick_found(repo, dir),
    }
}

/// Cores and memory say two at once is comfortable: 10 or more cores and
/// 32 GB or more. Otherwise one.
pub fn smart_slots(cores: usize, mem_gb: u64) -> u32 {
    if cores >= 10 && mem_gb >= 32 {
        2
    } else {
        1
    }
}

fn mem_gb() -> u64 {
    if cfg!(target_os = "macos") {
        std::process::Command::new("/usr/sbin/sysctl")
            .args(["-n", "hw.memsize"])
            .output()
            .ok()
            .and_then(|o| {
                String::from_utf8_lossy(&o.stdout)
                    .trim()
                    .parse::<u64>()
                    .ok()
            })
            .map(|b| b / (1 << 30))
            .unwrap_or(0)
    } else {
        std::fs::read_to_string("/proc/meminfo")
            .ok()
            .and_then(|t| {
                t.lines()
                    .find(|l| l.starts_with("MemTotal:"))
                    .and_then(|l| l.split_whitespace().nth(1))
                    .and_then(|kb| kb.parse::<u64>().ok())
            })
            .map(|kb| kb / (1 << 20))
            .unwrap_or(0)
    }
}

fn this_machine_slots() -> u32 {
    smart_slots(
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1),
        mem_gb(),
    )
}

/// "Mac" on a Mac, else "machine".
pub fn machine_word() -> &'static str {
    if cfg!(target_os = "macos") {
        "Mac"
    } else {
        "machine"
    }
}

// ── The setup screen ───────────────────────────────────────────────────

/// Everything setup asks, with its answer so far.
#[derive(Debug, Clone)]
pub struct Screen {
    pub found: Vec<Found>,
    pub picked: Vec<bool>,
    /// Picked before and not found here: they stay picked, and run in
    /// CoderHelm's own copy.
    pub kept: Vec<String>,
    /// The team's other repos, not found here.
    pub others: usize,
    pub choices: Choices,
    /// "Use my MCP servers": each server, on or off now, and whether the
    /// team keeps it off.
    pub mcp: Vec<McpRow>,
    /// "Use my setup": the person's own skills, helper agents and
    /// CLAUDE.md.
    pub own: Vec<crate::setup::OwnRow>,
}

/// One of the person's MCP servers on the setup screen.
#[derive(Debug, Clone)]
pub struct McpRow {
    pub name: String,
    pub on: bool,
    /// On or off before this screen.
    pub was: bool,
    pub why: String,
    /// The team keeps it off; it can't be turned on here.
    pub locked: bool,
    /// Where it is: "yours", "larkspur/checkout's .mcp.json", "plugin",
    /// "your Claude account".
    pub scope: String,
    /// The name shown: a connector's name on claude.ai, else `name`.
    pub label: String,
    /// The repository it came with; empty for one of the person's own.
    pub repo: String,
    /// Which group setup shows it in ([`McpScope::group`]).
    pub kind: runner_api::own_mcp::McpScope,
}

impl Screen {
    /// The screen for `rs` (what the person chose before) and what was
    /// found. A repo found here is ticked; one picked before stays.
    pub fn new(rs: &RunnerSettings, found: Vec<Found>, first: bool, slots: u32) -> Screen {
        let mut choices = rs.choices.clone();
        if first && choices.slots == 1 {
            choices.slots = slots.clamp(1, 3);
        }
        // A new machine starts on team work of every kind; one that set
        // up before keeps what it saved, No included.
        if first && choices.team_work.is_empty() {
            choices.team_work = Choices::default().team_work;
        }
        let picked = vec![true; found.len()];
        let kept: Vec<String> = rs
            .choices
            .repos
            .iter()
            .filter(|r| !found.iter().any(|f| f.repo.eq_ignore_ascii_case(r)))
            .cloned()
            .collect();
        let others = rs
            .team_repos
            .iter()
            .filter(|t| {
                !found.iter().any(|f| f.repo.eq_ignore_ascii_case(t))
                    && !kept.iter().any(|k| k.eq_ignore_ascii_case(t))
            })
            .count();
        Screen {
            found,
            picked,
            kept,
            others,
            choices,
            mcp: Vec::new(),
            own: match &rs.own_setup {
                Some(p) if p.on => {
                    crate::setup::own_rows(&crate::setup::inventory_names(p), p, &rs.setup_off)
                }
                _ => Vec::new(),
            },
        }
    }

    /// Where plans run, as setup shows it: the person's folder, or the one
    /// picked for the ticked clones (`runner_api::plan_here::pick_folder`).
    pub fn plan_folder_words(&self) -> String {
        if !self.choices.plan_folder.is_empty() {
            return self.choices.plan_folder.clone();
        }
        let dirs: Vec<PathBuf> = self
            .found
            .iter()
            .zip(&self.picked)
            .filter(|(_, on)| **on)
            .map(|(f, _)| f.dir.clone())
            .collect();
        let Some(first) = dirs.first() else {
            return "CoderHelm's copy of each repo".into();
        };
        let picked = runner_api::plan_here::pick_folder(
            first,
            &dirs[1..],
            &project::person_home(),
            &crate::plan_space::repos_in,
        );
        format!("{} (picked)", project::label(&picked.folder))
    }

    /// The person's MCP servers, each as it is now: their choice when they
    /// made one, else its default.
    pub fn with_mcp(
        mut self,
        inv: &runner_api::own_mcp::OwnMcpInventory,
        chosen: &[runner_api::own_mcp::McpChoice],
        policy: &runner_api::own_mcp::OwnMcpPolicy,
    ) -> Screen {
        for srv in &inv.servers {
            let repo = crate::own_mcp::repo_word(srv);
            if self
                .mcp
                .iter()
                .any(|r| r.name == srv.name && r.repo == repo)
            {
                continue;
            }
            let (was, why) = runner_api::own_mcp::decide(srv, chosen, policy);
            let locked =
                policy.refuses(&srv.name).is_some() || runner_api::own_mcp::reserved(&srv.name);
            let lacks = if was {
                crate::own_mcp::state_word(srv)
            } else {
                ""
            };
            self.mcp.push(McpRow {
                name: srv.name.clone(),
                on: was,
                was,
                why: format!("{why}{lacks}"),
                locked,
                scope: srv.scope_word(),
                label: srv.shown().to_string(),
                repo: repo.to_string(),
                kind: srv.scope,
            });
        }
        self
    }

    /// A repository's server that is on but isn't as the person approved it
    /// says so. Leaving it on here is no yes: the words say how to give one.
    pub fn with_waiting(mut self, waits: &std::collections::BTreeMap<String, String>) -> Screen {
        for r in &mut self.mcp {
            if r.kind != runner_api::own_mcp::McpScope::Project || !r.was {
                continue;
            }
            if let Some(why) = waits.get(&crate::own_mcp::bound_key(&r.repo, &r.name)) {
                r.why = why.clone();
            }
        }
        self
    }

    /// The servers whose switch this screen changed.
    pub fn mcp_changes(&self) -> Vec<runner_api::own_mcp::McpChoice> {
        self.mcp
            .iter()
            .filter(|r| r.on != r.was && !r.locked)
            .map(|r| runner_api::own_mcp::McpChoice {
                server: r.name.clone(),
                on: r.on,
                repo: r.repo.clone(),
                ..Default::default()
            })
            .collect()
    }

    /// The repos picked after this screen (empty: every repo).
    pub fn repos(&self) -> Vec<String> {
        let mut out = self.kept.clone();
        for (f, on) in self.found.iter().zip(&self.picked) {
            if *on {
                out.push(f.repo.clone());
            }
        }
        out
    }

    /// The choices after this screen.
    pub fn result(&self) -> Choices {
        Choices {
            repos: self.repos(),
            ..self.choices.clone()
        }
    }
}

/// A setting's label with "this machine" said as this machine is.
pub fn screen_label(label: &str, mac: &str) -> String {
    label.replace("this machine", &format!("this {mac}"))
}

/// A choice's value as setup shows it.
pub fn screen_value(c: &Choices, key: &str) -> String {
    let yes = |b: bool| if b { "yes" } else { "no" };
    match key {
        "run-here" => yes(c.on).into(),
        "at-once" => c.slots.to_string(),
        "keep-awake" => {
            if c.keep_awake {
                "yes, while plugged in".into()
            } else {
                "no".into()
            }
        }
        "open-window" => yes(c.open_window).into(),
        "low-priority" => yes(c.low_priority).into(),
        "teammate-items" => {
            if c.accept_voyage_items {
                "accept without asking".into()
            } else {
                "ask me each time".into()
            }
        }
        "notifications" => yes(c.notifications).into(),
        "team-work" => match choices::value_words(c, key).as_str() {
            "off" => "no".into(),
            "all" => "yes, every kind".into(),
            v => format!("yes: {v}"),
        },
        "plan-here" => yes(c.plan_here).into(),
        k => choices::value_words(c, k),
    }
}

/// One line on what a repo's runs bring and run: names only.
pub fn detail_line(f: &ProjectFound) -> String {
    let files = project::suggested_files(&f.files);
    let mut parts = vec![if files.is_empty() {
        "brings no local files".to_string()
    } else {
        format!("brings {}", files.join(", "))
    }];
    match f.setup.first() {
        Some(s) => parts.push(format!("setup: {s}")),
        None => parts.push("no setup".into()),
    }
    if !f.checks.is_empty() {
        parts.push(format!("checks: {}", f.checks.join(", ")));
    }
    parts.join(" · ")
}

/// The one-screen summary setup ends with.
pub fn summary(c: &Choices, link: &str, mac: &str) -> String {
    let mut s = String::new();
    if !c.on {
        s.push_str(&format!(
            "Your tickets don't run on this {mac}: they run in CoderHelm's cloud.\n"
        ));
    } else if c.repos.is_empty() {
        s.push_str(&format!(
            "This {mac} runs tickets for any repo you can read.\n"
        ));
    } else {
        s.push_str(&format!(
            "This {mac} runs {}: {}.\n",
            if c.repos.len() == 1 {
                "1 repo".to_string()
            } else {
                format!("{} repos", c.repos.len())
            },
            c.repos.join(", ")
        ));
    }
    let mut bits = vec![if c.slots == 1 {
        "1 ticket at a time".to_string()
    } else {
        format!("{} tickets at a time", c.slots)
    }];
    bits.push(if c.keep_awake {
        "kept awake while plugged in".into()
    } else {
        "sleeps as usual".into()
    });
    if c.low_priority {
        bits.push("lower priority".into());
    }
    bits.push(if c.accept_voyage_items {
        "teammates' items start without asking".into()
    } else {
        "teammates' items ask you first".into()
    });
    bits.push(if c.notifications {
        "notifications on".into()
    } else {
        "notifications off".into()
    });
    if c.on {
        bits.push(match (c.plan_here, c.plan_folder.is_empty()) {
            (false, _) => "plans in CoderHelm's cloud".into(),
            (true, true) => "plans here too".into(),
            (true, false) => format!("plans here too, in {}", c.plan_folder),
        });
    }
    s.push_str(&format!("{}.\n", bits.join(" · ")));
    s.push_str("Change any of it: coderhelm settings");
    if !link.is_empty() {
        s.push_str(&format!(", or {link}"));
    }
    s.push('\n');
    s
}

/// What setup did with the screen, for its last lines.
pub struct SetupDone {
    pub choices: Choices,
    pub link: String,
    /// macOS was asked about notifications during the steps.
    pub asked_os: bool,
}

/// `--plain`: numbered questions that never redraw.
pub fn plain_flag(args: &[String]) -> bool {
    args.iter().any(|a| a == "--plain")
}

/// After the browser approval: setup's questions (`crate::setup_steps`),
/// or with `--yes` or no terminal the choices as they are and what
/// `--set` flags changed, saved to the person's record in one request;
/// then each picked clone's files, setup and checks saved for this
/// machine. None: the person left before Save, and nothing was saved.
pub fn setup_screen(
    api: &Api,
    cfg: &mut home::Config,
    args: &[String],
    confirmed: &std::collections::BTreeMap<String, RepoProject>,
) -> Result<Option<SetupDone>, String> {
    let asking = interactive(args);
    let mac = machine_word();
    let asked = crate::own_mcp::now_ms();
    let rs = api
        .settings(&cfg.device_id, &ChoicesPatch::default())
        .map_err(|e| said(&e, "coderhelm setup"))?;
    let cwd = std::env::current_dir().ok();
    let mut deep = args.iter().any(|a| a == "--scan-all");
    let mut found = discover(&rs.team_repos, cwd.as_deref(), deep);
    // Nothing in the usual folders: offer the guarded ones, once.
    if found.is_empty() && !deep && asking && !rs.team_repos.is_empty() {
        let a = ask("No clones found in your code folders. Also look in Documents, Desktop and Downloads? macOS may ask to allow it. [y/N] ");
        if a.eq_ignore_ascii_case("y") || a.eq_ignore_ascii_case("yes") {
            deep = true;
            found = discover(&rs.team_repos, cwd.as_deref(), true);
        }
    }
    let mut screen = Screen::new(&rs, found, !cfg.choices_seen, this_machine_slots());
    let mut clones: Vec<(String, PathBuf)> = Vec::new();
    let mut mine = runner_api::own_mcp::OwnMcpInventory::default();
    if rs.own_mcp.on {
        clones = screen
            .found
            .iter()
            .map(|f| (f.repo.clone(), f.dir.clone()))
            .collect();
        for c in crate::own_mcp::known_clones(confirmed) {
            if !clones.contains(&c) {
                clones.push(c);
            }
        }
        let inv =
            crate::own_mcp::inventory(&clones, &cfg.safe_env, &rs.own_mcp, true, rs.owner_answers);
        let pc = home::PersonClaude::current();
        let waits = crate::own_mcp::waiting(&pc, &clones, &rs.mcp, asked, rs.shows_mcp);
        screen = screen
            .with_mcp(&inv, &rs.mcp, &rs.own_mcp)
            .with_waiting(&waits);
        mine = inv;
    }
    let given = crate::setup_steps::take_flags(args, &mut screen.choices)?;
    let mut asked_os = false;
    match asking.then(crate::form::Tty::open).flatten() {
        Some(mut tty) => {
            let look = crate::form::Look::detect(plain_flag(args), tty.width());
            let mut out = std::io::stdout();
            let dirs: Vec<PathBuf> = screen.found.iter().map(|f| f.dir.clone()).collect();
            let folder = |t: &str| crate::plan_space::typed_folder(t, &dirs);
            let mut walk = |w: &mut dyn std::io::Write| {
                crate::permission::walk(&mut crate::permission::Real, true, w);
            };
            let mac_prompt = cfg!(target_os = "macos")
                && std::env::var("CODERHELM_NOTIFY").as_deref() != Ok("off")
                && matches!(crate::notify::tool(), crate::notify::Tool::Helper(_));
            let mut m = crate::setup_steps::Machine {
                mac,
                folder: &folder,
                ask_os: if mac_prompt { Some(&mut walk) } else { None },
            };
            let mut ui = crate::form::Ui::new(&mut tty, &mut out, look);
            println!();
            ui.intro(&format!("Choose what runs on this {mac}"));
            match crate::setup_steps::first_run(&mut ui, &mut screen, &mut m, &given) {
                Ok(e) => {
                    asked_os = e == crate::setup_steps::Ending::SaveAsked;
                    ui.outro("Saving your choices.");
                }
                Err(crate::form::Cancelled) => {
                    ui.cancelled("Setup stopped before saving: none of these choices were saved.");
                    return Ok(None);
                }
            }
        }
        None => {
            // No one to ask (`--yes`, a script, CI): the choices as they
            // are, with what flags changed, said before they're saved. A
            // server is ticked only for a person who sees the list: here
            // each keeps its default.
            for r in &mut screen.mcp {
                r.on = r.was;
            }
            println!();
            println!("What runs on this {mac}:");
            for l in crate::setup_steps::review(&screen, mac).lines() {
                println!("  {l}");
            }
        }
    }
    let want = screen.result();
    let mut patch = choices::diff(&rs.choices, &want);
    patch.mcp = screen.mcp_changes();
    patch.setup_off = crate::setup::own_changes(&screen.own, &rs.setup_off);
    let shown = crate::own_mcp::before_yes(&clones, &mut patch.mcp, &mut |what| {
        println!("{what}");
        let yes = !asking || crate::cli::yes_to("Let runs start it? [y/N] ");
        if !yes {
            println!("It stays as it was.");
        }
        yes
    });
    let saved = if patch.is_empty() {
        rs.clone()
    } else {
        api.settings(&cfg.device_id, &patch)
            .map_err(|e| said(&e, "coderhelm setup"))?
    };
    if let Err(why) = crate::own_mcp::keep_yes(shown, &patch.mcp, &saved.mcp) {
        println!("{why}");
    }
    if asking {
        for s in crate::own_mcp::need_sign_in(&mine, &saved.mcp, &rs.own_mcp) {
            let a = ask(&format!(
                "Sign in to {} so runs can use it? Your browser opens. [Y/n] ",
                s.shown()
            ));
            let yes = a.is_empty() || a.eq_ignore_ascii_case("y") || a.eq_ignore_ascii_case("yes");
            match yes.then(|| crate::own_mcp::sign_in_listed(&clones, &s)) {
                Some(Ok(())) => println!("{}: signed in for runs.", s.name),
                Some(Err(why)) => println!("{why} Runs go on without it until then."),
                None => println!("Later: coderhelm settings mcp"),
            }
        }
    }
    // Each picked clone, as this machine's way to run its repo, unless
    // the person already chose one.
    let mut links = project::Links::load();
    for (f, on) in screen.found.iter().zip(&screen.picked) {
        if !on {
            continue;
        }
        links.links.insert(f.repo.clone(), f.label.clone());
        if confirmed.get(&f.repo).is_some_and(|p| p.confirmed) {
            continue;
        }
        if let Err(e) = save_clone(api, &cfg.device_id, f) {
            println!("{} wasn't saved ({e}); it runs in CoderHelm's own copy until you run: coderhelm add {}", f.repo, f.label);
        }
    }
    let _ = links.save();
    if deep {
        // The background service never looks there; remember what was
        // found so it still knows these clones.
        for f in &screen.found {
            links.scanned.insert(f.repo.clone(), vec![f.label.clone()]);
        }
        let _ = links.save();
    }
    // The server's list is the one that counts from now on.
    cfg.repos.clear();
    cfg.choices_seen = true;
    let _ = cfg.save();
    Ok(Some(SetupDone {
        choices: saved.choices,
        link: saved.link,
        asked_os,
    }))
}

fn save_clone(api: &Api, dev: &str, f: &Found) -> Result<RepoProject, String> {
    let (p, checks) = crate::project_cli::choice_from(&[], Some(&f.project), None);
    api.save_project(
        dev,
        &ProjectSave {
            repo: f.repo.clone(),
            project: p,
            checks,
        },
    )
    .map_err(|e| e.code())
}

/// An API error in words, with the command to run.
pub fn said(e: &ApiError, again: &str) -> String {
    match e {
        ApiError::NotEnrolled => "This machine isn't connected yet. Run: coderhelm setup".into(),
        ApiError::Net(_) => format!(
            "Can't reach CoderHelm. Check your connection and run {again} again. Behind a proxy? Run: coderhelm setup --proxy URL --ca PATH"
        ),
        ApiError::Wipe(runner_api::poll::WipeReason::SignInReused) => {
            format!("{} Connect it again: coderhelm setup", home::SIGNIN_ENDED)
        }
        ApiError::Wipe(_) => {
            "This machine was removed from CoderHelm. Connect it again: coderhelm setup".into()
        }
        ApiError::Refused { status: 404, .. } => {
            "This CoderHelm server is older than this command. Change it on Your machine in CoderHelm, or ask an admin to update CoderHelm.".into()
        }
        ApiError::Refused { body, .. } if !body.message.is_empty() => body.message.clone(),
        e => format!(
            "CoderHelm refused that ({}). Try again, or run: coderhelm diagnose",
            e.code()
        ),
    }
}

// ── Commands ───────────────────────────────────────────────────────────

pub(crate) fn connected() -> Result<(home::Config, Api), i32> {
    let cfg = home::Config::load();
    if !cfg.enrolled() {
        eprintln!(
            "{}",
            cfg.not_connected("This machine isn't connected yet. Run: coderhelm setup")
        );
        return Err(1);
    }
    match Api::new(&cfg) {
        Ok(a) => Ok((cfg, a)),
        Err(e) => {
            eprintln!("{e}");
            Err(1)
        }
    }
}

fn json_flag(args: &[String]) -> bool {
    args.iter().any(|a| a == "--json")
}

fn words(args: &[String]) -> Vec<&String> {
    args.iter().filter(|a| !a.starts_with('-')).collect()
}

pub(crate) fn print_json<T: serde::Serialize>(v: &T) {
    println!(
        "{}",
        serde_json::to_string_pretty(v).unwrap_or_else(|_| "{}".into())
    );
}

/// `coderhelm add [folder | owner/name]`: runs that repo here, in the
/// clone the folder is in (the current one by default).
pub fn add(args: &[String]) -> i32 {
    let (cfg, api) = match connected() {
        Ok(x) => x,
        Err(c) => return c,
    };
    let json = json_flag(args);
    let arg = words(args).first().map(|s| s.to_string());
    let rs = match api.settings(&cfg.device_id, &ChoicesPatch::default()) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("{}", said(&e, "coderhelm add"));
            return 1;
        }
    };
    let target = arg.clone().unwrap_or_else(|| ".".into());
    let dir = project::unlabel(&target);
    // A repo by name, with no clone here.
    if !dir.exists() && choices::repo_ok(&target) {
        let Some(repo) = team_repo_of(
            std::slice::from_ref(&target.to_ascii_lowercase()),
            &rs.team_repos,
        ) else {
            eprintln!("{target} isn't one of your team's repos on CoderHelm. See the ones you can run here: coderhelm repos --all");
            return 1;
        };
        return add_repo(&api, &cfg, &rs, &repo, None, json);
    }
    let Some((clone, remotes)) = project::clone_of(&dir) else {
        if arg.is_none() {
            eprintln!("This folder isn't a git clone with a GitHub remote. Run coderhelm add inside a clone, or name one: coderhelm add ~/code/<repo>");
        } else {
            eprintln!("{target} isn't a git clone with a GitHub remote. Name a clone's folder, or a repo: coderhelm add owner/name");
        }
        return 1;
    };
    let Some(repo) = team_repo_of(&remotes, &rs.team_repos) else {
        eprintln!(
            "{} is a clone of {}, which isn't one of your team's repos on CoderHelm (or your team keeps it in the cloud). An admin adds repos in Settings, Repositories. See yours: coderhelm repos --all",
            project::label(&clone),
            remotes.join(" and ")
        );
        return 1;
    };
    let f = found(&repo, &clone, true);
    add_repo(&api, &cfg, &rs, &repo, Some(&f), json)
}

fn add_repo(
    api: &Api,
    cfg: &home::Config,
    rs: &RunnerSettings,
    repo: &str,
    f: Option<&Found>,
    json: bool,
) -> i32 {
    let was_every = rs.choices.repos.is_empty();
    let after = match api.settings(
        &cfg.device_id,
        &ChoicesPatch {
            add_repos: vec![repo.to_string()],
            ..Default::default()
        },
    ) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("{}", said(&e, "coderhelm add"));
            return 1;
        }
    };
    let mut saved: Option<RepoProject> = None;
    if let Some(f) = f {
        let mut links = project::Links::load();
        links.links.insert(f.repo.clone(), f.label.clone());
        let _ = links.save();
        match save_clone(api, &cfg.device_id, f) {
            Ok(p) => saved = Some(p),
            Err(e) => eprintln!(
                "The clone wasn't saved ({e}); {repo} runs in CoderHelm's own copy until you run: coderhelm add {}",
                f.label
            ),
        }
    }
    if json {
        print_json(&serde_json::json!({
            "repo": repo,
            "clone": f.map(|f| f.label.clone()),
            "project": saved,
            "repos": after.choices.repos,
        }));
        return 0;
    }
    match f {
        Some(f) => {
            println!("Added {repo}. Runs here work in a new worktree of {}.", f.label);
            println!("  {}", detail_line(&f.project));
        }
        None => println!("Added {repo}. Runs here use CoderHelm's own copy; add your clone with: coderhelm add <folder>"),
    }
    if was_every && after.choices.repos.len() == 1 {
        println!("Only {repo} runs here now (before, any repo you can read did). Add more: coderhelm add <folder>");
    }
    println!("See them all: coderhelm repos");
    0
}

/// `coderhelm remove <owner/name | folder>`: stops running a repo here.
pub fn remove(args: &[String]) -> i32 {
    let w = words(args);
    let (cfg, api) = match connected() {
        Ok(x) => x,
        Err(c) => return c,
    };
    let rs = match api.settings(&cfg.device_id, &ChoicesPatch::default()) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("{}", said(&e, "coderhelm remove"));
            return 1;
        }
    };
    let picked = &rs.choices.repos;
    let repo = match w.first() {
        Some(a) if choices::repo_ok(a) && !project::unlabel(a).exists() => {
            picked.iter().find(|p| p.eq_ignore_ascii_case(a)).cloned()
        }
        Some(a) => project::clone_of(&project::unlabel(a))
            .and_then(|(_, remotes)| team_repo_of(&remotes, picked)),
        None => std::env::current_dir()
            .ok()
            .and_then(|d| project::clone_of(&d))
            .and_then(|(_, remotes)| team_repo_of(&remotes, picked)),
    };
    let Some(repo) = repo else {
        match w.first() {
            Some(a) => eprintln!("{a} isn't picked on this machine. See what is: coderhelm repos"),
            None => eprintln!("Which repo? coderhelm remove owner/name (see them: coderhelm repos). To take CoderHelm off this machine: coderhelm uninstall"),
        }
        return 2;
    };
    let after = match api.settings(
        &cfg.device_id,
        &ChoicesPatch {
            remove_repos: vec![repo.clone()],
            ..Default::default()
        },
    ) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("{}", said(&e, "coderhelm remove"));
            return 1;
        }
    };
    let mut links = project::Links::load();
    links.links.remove(&repo);
    let _ = links.save();
    if json_flag(args) {
        print_json(&serde_json::json!({"removed": repo, "repos": after.choices.repos}));
        return 0;
    }
    println!("{repo} runs in CoderHelm's cloud now, not here.");
    if after.choices.repos.is_empty() {
        println!("No repos are picked now, so this machine takes tickets for any repo you can read. Pick one: coderhelm add <folder>, or stop: coderhelm settings set run-here off");
    }
    0
}

/// One line of `coderhelm repos`.
#[derive(Debug, Clone, serde::Serialize)]
pub struct RepoLine {
    pub repo: String,
    /// `picked`, `found` (a clone here, not picked) or `other`.
    pub state: &'static str,
    /// The clone here, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub clone: Option<String>,
}

/// `coderhelm repos`'s lines: picked first, then clones found here that
/// aren't picked (suggested, never added), then the rest.
pub fn repo_lines(rs: &RunnerSettings, here: &[(String, String)]) -> Vec<RepoLine> {
    let clone_of = |r: &str| {
        here.iter()
            .find(|(x, _)| x.eq_ignore_ascii_case(r))
            .map(|(_, l)| l.clone())
    };
    let picked = |r: &str| rs.choices.repos.iter().any(|x| x.eq_ignore_ascii_case(r));
    let mut out: Vec<RepoLine> = rs
        .choices
        .repos
        .iter()
        .map(|r| RepoLine {
            repo: r.clone(),
            state: "picked",
            clone: clone_of(r),
        })
        .collect();
    for (r, l) in here {
        if !picked(r) && !out.iter().any(|x| x.repo.eq_ignore_ascii_case(r)) {
            out.push(RepoLine {
                repo: r.clone(),
                state: "found",
                clone: Some(l.clone()),
            });
        }
    }
    for r in &rs.team_repos {
        if !out.iter().any(|x| x.repo.eq_ignore_ascii_case(r)) {
            out.push(RepoLine {
                repo: r.clone(),
                state: "other",
                clone: None,
            });
        }
    }
    out
}

/// The clones this machine knows of (what the background runner found,
/// what was linked) and the one the command runs in: repo and `~/path`.
fn clones_known(team_repos: &[String]) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    let mut push = |r: String, l: String| {
        if !out.iter().any(|(x, _)| x.eq_ignore_ascii_case(&r)) {
            out.push((r, l));
        }
    };
    if let Some((d, remotes)) = std::env::current_dir()
        .ok()
        .and_then(|d| project::clone_of(&d))
    {
        if let Some(r) = team_repo_of(&remotes, team_repos) {
            push(r, project::label(&d));
        }
    }
    for (r, l) in project::Links::load().links {
        push(r, l);
    }
    for f in project::LocalState::load().found.repos {
        if let Some(c) = f.clones.iter().find(|c| !c.gone) {
            push(f.repo.clone(), c.path.clone());
        }
    }
    out.retain(|(r, _)| team_repos.iter().any(|t| t.eq_ignore_ascii_case(r)));
    out
}

/// `coderhelm repos [--all] [--json]`.
pub fn repos(args: &[String]) -> i32 {
    let (cfg, api) = match connected() {
        Ok(x) => x,
        Err(c) => return c,
    };
    let rs = match api.settings(&cfg.device_id, &ChoicesPatch::default()) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("{}", said(&e, "coderhelm repos"));
            return 1;
        }
    };
    let here = clones_known(&rs.team_repos);
    let lines = repo_lines(&rs, &here);
    if json_flag(args) {
        print_json(&serde_json::json!({
            "every_repo": rs.choices.repos.is_empty(),
            "repos": lines,
        }));
        return 0;
    }
    print!(
        "{}",
        repos_text(
            &lines,
            rs.choices.repos.is_empty(),
            args.iter().any(|a| a == "--all")
        )
    );
    0
}

/// `coderhelm repos` as printed.
pub fn repos_text(lines: &[RepoLine], every: bool, all: bool) -> String {
    let mut s = String::new();
    let w = lines
        .iter()
        .filter(|l| all || l.state != "other")
        .map(|l| l.repo.chars().count())
        .max()
        .unwrap_or(0);
    let picked: Vec<&RepoLine> = lines.iter().filter(|l| l.state == "picked").collect();
    if every {
        s.push_str(
            "Runs here: any repo you can read (none picked). Pick one: coderhelm add <folder>\n",
        );
    } else {
        s.push_str(&format!("Runs here ({}):\n", picked.len()));
        for l in &picked {
            s.push_str(&format!(
                "  {:<w$}  {}\n",
                l.repo,
                l.clone.as_deref().unwrap_or("CoderHelm's own copy")
            ));
        }
    }
    let found: Vec<&RepoLine> = lines.iter().filter(|l| l.state == "found").collect();
    if !found.is_empty() {
        s.push_str(&format!(
            "\nAlso on this {} ({}), not picked:\n",
            machine_word(),
            found.len()
        ));
        for l in &found {
            let c = l.clone.as_deref().unwrap_or("");
            s.push_str(&format!("  {:<w$}  {c}   add: coderhelm add {c}\n", l.repo));
        }
    }
    let others: Vec<&RepoLine> = lines.iter().filter(|l| l.state == "other").collect();
    if !others.is_empty() {
        if all {
            s.push_str(&format!(
                "\nOther repos you can access ({}), in CoderHelm's cloud:\n",
                others.len()
            ));
            for l in &others {
                s.push_str(&format!("  {}\n", l.repo));
            }
        } else {
            s.push_str(&format!(
                "\n{} other repos you can access run in CoderHelm's cloud. List them: coderhelm repos --all\n",
                others.len()
            ));
        }
    }
    s
}

/// `coderhelm settings`: every choice; `settings set <key> <value>`
/// changes one; with a terminal and no arguments, a letter picks one to
/// change.
pub fn settings(args: &[String]) -> i32 {
    let w = words(args);
    let json = json_flag(args);
    let (cfg, api) = match connected() {
        Ok(x) => x,
        Err(c) => return c,
    };
    let patch = match w.first().map(|s| s.as_str()) {
        None | Some("list") | Some("show") => ChoicesPatch::default(),
        Some("set") => {
            let (Some(k), Some(v)) = (w.get(1), w.get(2)) else {
                eprintln!("coderhelm settings set <setting> <value>, for example: coderhelm settings set keep-awake off. See them all: coderhelm settings");
                return 2;
            };
            match choices::parse(k, v).and_then(checked_folder) {
                Ok(p) => p,
                Err(e) => {
                    eprintln!("{e}");
                    return 2;
                }
            }
        }
        Some("mcp") => {
            let rest: Vec<String> = args
                .iter()
                .skip_while(|a| a.as_str() != "mcp")
                .skip(1)
                .cloned()
                .collect();
            return crate::own_mcp::settings_cmd(&rest);
        }
        Some("get") => {
            let Some(k) = w.get(1) else {
                eprintln!("coderhelm settings get <setting>, for example: coderhelm settings get keep-awake");
                return 2;
            };
            if choices::setting(k).is_none() {
                eprintln!("{}", choices::parse(k, "").unwrap_err());
                return 2;
            }
            ChoicesPatch::default()
        }
        Some(other) => {
            eprintln!("coderhelm settings: no command {other}. Try: coderhelm settings, coderhelm settings set keep-awake off");
            return 2;
        }
    };
    let asked = crate::own_mcp::now_ms();
    let rs = match api.settings(&cfg.device_id, &patch) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("{}", said(&e, "coderhelm settings"));
            return 1;
        }
    };
    if w.first().map(|s| s.as_str()) == Some("get") {
        let key = choices::setting(w[1]).map(|s| s.key).unwrap_or_default();
        if json {
            print_json(&serde_json::json!({ key: choices::value_words(&rs.choices, key) }));
        } else {
            println!("{}", choices::value_words(&rs.choices, key));
        }
        return 0;
    }
    if json {
        print_json(&rs);
        return 0;
    }
    if !patch.is_empty() {
        let key = choices::setting(w[1]).map(|s| s.key).unwrap_or_default();
        let set = choices::setting(key).expect("parsed");
        println!(
            "{}: {}. Saved; Your machine in CoderHelm shows the same.",
            screen_label(set.label, machine_word()),
            choices::value_words(&rs.choices, key)
        );
        return 0;
    }
    let tty = if interactive(args) {
        crate::form::Tty::open()
    } else {
        None
    };
    let Some(mut tty) = tty else {
        print!("{}", settings_text(&rs.choices, &rs.link));
        return 0;
    };
    edit_settings(&api, &cfg, &rs, asked, &mut tty, plain_flag(args))
}

/// `coderhelm settings` on a terminal: the settings editor setup's
/// summary opens too, saved in one request when the person leaves from
/// its first line; Escape leaves with nothing changed.
fn edit_settings(
    api: &Api,
    cfg: &home::Config,
    rs: &RunnerSettings,
    asked: i64,
    tty: &mut crate::form::Tty,
    plain: bool,
) -> i32 {
    let mac = machine_word();
    let mut screen = Screen::new(rs, Vec::new(), false, 1);
    if rs.own_mcp.on {
        let clones = crate::own_mcp::known_clones(&std::collections::BTreeMap::new());
        let inv =
            crate::own_mcp::inventory(&clones, &cfg.safe_env, &rs.own_mcp, true, rs.owner_answers);
        let pc = home::PersonClaude::current();
        let waits = crate::own_mcp::waiting(&pc, &clones, &rs.mcp, asked, rs.shows_mcp);
        screen = screen
            .with_mcp(&inv, &rs.mcp, &rs.own_mcp)
            .with_waiting(&waits);
    }
    let clones = crate::plan_space::known_clones();
    let folder = |t: &str| crate::plan_space::typed_folder(t, &clones);
    let mut m = crate::setup_steps::Machine {
        mac,
        folder: &folder,
        ask_os: None,
    };
    let look = crate::form::Look::detect(plain, tty.width());
    let mut out = std::io::stdout();
    let mut ui = crate::form::Ui::new(tty, &mut out, look);
    ui.intro(&format!("CoderHelm settings for this {mac}"));
    let words = "auto (the folder holding your clones)".to_string();
    let r = crate::setup_steps::editor(
        &mut ui,
        &mut screen.choices,
        &mut screen.mcp,
        &mut screen.own,
        &mut m,
        &words,
        "Save and leave",
    );
    match r {
        Err(crate::form::Cancelled) => {
            ui.cancelled("Left without saving: nothing changed.");
            0
        }
        Ok(false) => {
            ui.outro("Nothing changed.");
            0
        }
        Ok(true) => {
            let mut patch = choices::diff(&rs.choices, &screen.choices);
            patch.mcp = screen.mcp_changes();
            patch.setup_off = crate::setup::own_changes(&screen.own, &rs.setup_off);
            let clones = crate::own_mcp::known_clones(&std::collections::BTreeMap::new());
            let shown = crate::own_mcp::before_yes(&clones, &mut patch.mcp, &mut |what| {
                ui.note(what);
                let opts = [crate::form::Opt::new("No"), crate::form::Opt::new("Yes")];
                matches!(ui.select("Let runs start it?", "", &opts, 0), Ok(1))
            });
            match api.settings(&cfg.device_id, &patch) {
                Ok(saved) => {
                    let mut lines = Vec::new();
                    lines.extend(crate::own_mcp::keep_yes(shown, &patch.mcp, &saved.mcp).err());
                    for set in SETTINGS {
                        let (a, b) = (
                            choices::value_words(&rs.choices, set.key),
                            choices::value_words(&saved.choices, set.key),
                        );
                        if a != b {
                            lines.push(format!("{}: {b}", screen_label(set.label, mac)));
                        }
                    }
                    for c in &patch.mcp {
                        lines.push(format!(
                            "{}: {}",
                            c.shown(),
                            if c.on { "on" } else { "off" }
                        ));
                    }
                    for r in screen.own.iter().filter(|r| r.on != r.was) {
                        lines.push(format!("{}: {}", r.name, if r.on { "on" } else { "off" }));
                    }
                    ui.note(&lines.join("\n"));
                    let mut tail = "Saved; Your machine in CoderHelm shows the same.".to_string();
                    if !saved.link.is_empty() {
                        tail.push_str(&format!(" {}", saved.link));
                    }
                    ui.outro(&tail);
                    0
                }
                Err(e) => {
                    ui.cancelled(&said(&e, "coderhelm settings"));
                    1
                }
            }
        }
    }
}

/// A plan folder the person typed, checked on this machine: it must be
/// there, readable, hold one of their clones and not be their home folder,
/// Documents, Desktop, Downloads or a folder of too many repos. Saved as
/// they read it (`~/code`).
pub fn checked_folder(mut p: ChoicesPatch) -> Result<ChoicesPatch, String> {
    if let Some(f) = p.plan_folder.as_deref().filter(|f| !f.is_empty()) {
        let saved = crate::plan_space::typed_folder(f, &crate::plan_space::known_clones())?;
        p.plan_folder = Some(saved);
    }
    Ok(p)
}

/// `coderhelm settings` as printed: the key, the value and the label of
/// each.
pub fn settings_text(c: &Choices, link: &str) -> String {
    let mac = machine_word();
    let mut s = String::new();
    for set in SETTINGS {
        s.push_str(&format!(
            "  {:<15} {:<7} {}\n",
            set.key,
            choices::value_words(c, set.key),
            screen_label(set.label, mac)
        ));
    }
    if c.team_work.is_empty() {
        s.push_str("\nteam-work is off. On, an admin can route kinds of team work here (security fixes, alerts...), on your own Claude plan: coderhelm settings set team-work security,alert\n");
    } else {
        s.push_str(&format!("\nTeam work: {}\n", runner_api::team_work::NOTICE));
    }
    s.push_str("\nChange one: coderhelm settings set <setting> <value>, for example: coderhelm settings set keep-awake off\n");
    if !link.is_empty() {
        s.push_str(&format!("The same settings in CoderHelm: {link}\n"));
    }
    s
}

/// The step that comes next, from what the machine last reported.
pub fn next_step(
    enrolled: bool,
    status: Option<&crate::daemon::Status>,
    cwd_repo: Option<(&str, &str)>,
) -> String {
    if !enrolled {
        return match cwd_repo {
            Some((repo, _)) => {
                format!("Next: coderhelm setup (it connects this machine and runs {repo} here)")
            }
            None => "Next: coderhelm setup".into(),
        };
    }
    let Some(s) = status else {
        return "Next: coderhelm fix (the CoderHelm agent hasn't reported yet)".into();
    };
    if !s.readiness.is_empty() {
        return "Next: coderhelm fix".into();
    }
    if s.paused {
        return "Next: coderhelm resume".into();
    }
    if let Some((repo, label)) = cwd_repo {
        if !s.repos.is_empty() && !s.repos.iter().any(|r| r.repo.eq_ignore_ascii_case(repo)) {
            return format!("Next: coderhelm add (runs {repo}, {label}, here)");
        }
    }
    "Next: give it a ticket. Add the coderhelm label to a ticket assigned to you, or Give to CoderHelm in For you.".into()
}

/// A bare `coderhelm`: the machine's state and the one next step.
pub fn bare() -> i32 {
    let cfg = home::Config::load();
    let cwd = std::env::current_dir()
        .ok()
        .and_then(|d| project::clone_of(&d))
        .and_then(|(d, remotes)| remotes.first().cloned().map(|r| (r, project::label(&d))));
    let cwd_ref = cwd.as_ref().map(|(r, l)| (r.as_str(), l.as_str()));
    if !cfg.enrolled() {
        println!("coderhelm runs your CoderHelm tickets on this machine with your own Claude Code. It isn't set up here yet.");
        println!("{}", next_step(false, None, cwd_ref));
        println!("All commands: coderhelm help");
        return 0;
    }
    // On a terminal: the one screen everything is done from.
    if crate::runs::has_screen() {
        return crate::watch::run(None);
    }
    let code = crate::cli::status();
    let s = crate::daemon::read_status();
    println!("{}", next_step(true, s.as_ref(), cwd_ref));
    println!("All commands: coderhelm help");
    code
}

#[cfg(test)]
mod tests {
    use super::*;
    use runner_api::project::{FileKind, LocalFile};

    fn rs(picked: &[&str], team: &[&str]) -> RunnerSettings {
        RunnerSettings {
            choices: Choices {
                repos: picked.iter().map(|s| s.to_string()).collect(),
                ..Default::default()
            },
            version: 3,
            team_repos: team.iter().map(|s| s.to_string()).collect(),
            link: "https://app.coderhelm.example/machine/settings?id=d1".into(),
            ..Default::default()
        }
    }

    fn f(repo: &str, label: &str) -> Found {
        Found {
            repo: repo.into(),
            dir: PathBuf::from("/x"),
            label: label.into(),
            here: false,
            project: ProjectFound {
                repo: repo.into(),
                files: vec![LocalFile {
                    path: ".env.local".into(),
                    kind: FileKind::Env,
                    bytes: 120,
                    dir: false,
                    too_big: false,
                }],
                setup: vec!["pnpm install --frozen-lockfile".into()],
                checks: vec!["pnpm run test".into()],
                ..Default::default()
            },
        }
    }

    #[test]
    fn found_clones_are_ticked_and_one_enter_takes_the_defaults() {
        let s = Screen::new(
            &rs(&[], &["larkspur/checkout", "larkspur/api", "larkspur/docs"]),
            vec![f("larkspur/checkout", "~/code/checkout")],
            true,
            1,
        );
        assert_eq!(s.repos(), vec!["larkspur/checkout"]);
        assert_eq!(s.others, 2);
        let text = crate::setup_steps::review(&s, "Mac");
        assert!(text.contains("Repos: larkspur/checkout"), "{text}");
        assert!(
            text.contains("Keep this Mac awake while a run is going: yes, while plugged in"),
            "{text}"
        );
        assert!(!text.contains("ask me each time"), "{text}");
        let out = s.result();
        assert!(out.on && out.keep_awake && out.notifications);
        assert!(!out.low_priority, "runs go at normal priority by default");
        assert!(
            out.accept_voyage_items,
            "teammates' items are accepted by default"
        );
    }

    #[test]
    fn mcp_servers_show_on_the_screen_with_their_defaults_and_m_turns_one() {
        use runner_api::own_mcp::{
            McpScope, McpTransport, OwnMcpInventory, OwnMcpPolicy, OwnServer,
        };
        let srv = |name: &str, on: bool, why: &str| OwnServer {
            name: name.into(),
            scope: McpScope::User,
            repo: String::new(),
            transport: McpTransport::Stdio,
            tools: vec![],
            listed: true,
            default_on: on,
            why: why.into(),
            label: String::new(),
            state: None,
            left_out: String::new(),
            look: String::new(),
            shown: None,
        };
        let inv = OwnMcpInventory {
            approved: vec![],
            servers: vec![
                srv("aws-readonly", true, "all 4 tools are marked read only"),
                srv("design-tokens", false, "came with the repo"),
            ],
        };
        let mut s = Screen::new(&rs(&[], &["larkspur/checkout"]), vec![], true, 1).with_mcp(
            &inv,
            &[],
            &OwnMcpPolicy::default(),
        );
        assert!(s.mcp[0].on && !s.mcp[0].locked);
        assert_eq!(s.mcp[0].scope, "yours");
        // Each as its default has it: Enter alone saves nothing.
        assert!(!s.mcp[1].on && !s.mcp[1].locked);
        assert!(s.mcp_changes().is_empty());
        s.mcp[1].on = true;
        assert_eq!(
            s.mcp_changes(),
            vec![runner_api::own_mcp::McpChoice {
                server: "design-tokens".into(),
                on: true,
                ..Default::default()
            }]
        );
        s.mcp[0].on = false;
        assert!(s.mcp_changes().contains(&runner_api::own_mcp::McpChoice {
            server: "aws-readonly".into(),
            on: false,
            ..Default::default()
        }));
        // A choice the person made before stays as they made it.
        let chosen = [runner_api::own_mcp::McpChoice {
            server: "aws-readonly".into(),
            on: false,
            ..Default::default()
        }];
        let s2 = Screen::new(&rs(&[], &[]), vec![], true, 1).with_mcp(
            &inv,
            &chosen,
            &OwnMcpPolicy::default(),
        );
        assert!(!s2.mcp[0].on && s2.mcp_changes().is_empty());
        // A production setting stays unticked.
        let prod = OwnMcpInventory {
            approved: vec![],
            servers: vec![srv(
                "billing",
                false,
                &format!("AWS_PROFILE {}", runner_api::own_mcp::PRODUCTION_WHY),
            )],
        };
        let s3 = Screen::new(&rs(&[], &[]), vec![], true, 1).with_mcp(
            &prod,
            &[],
            &OwnMcpPolicy::default(),
        );
        assert!(!s3.mcp[0].on && s3.mcp_changes().is_empty());
        // The team's list keeps a server off, and says why.
        let only = OwnMcpPolicy {
            on: true,
            only: vec!["aws-readonly".into()],
        };
        let mut s = Screen::new(&rs(&[], &[]), vec![], true, 1).with_mcp(&inv, &[], &only);
        assert!(s.mcp[1].locked);
        assert!(
            s.mcp[1].why.contains("your team allows only aws-readonly"),
            "{}",
            s.mcp[1].why
        );
        s.mcp[1].on = true;
        assert!(s.mcp_changes().is_empty(), "a locked one never changes");
    }

    #[test]
    fn a_repositorys_server_that_isnt_as_approved_says_so_and_saving_is_no_yes() {
        use runner_api::own_mcp::{
            McpChoice, McpScope, McpTransport, OwnMcpInventory, OwnMcpPolicy, OwnServer,
        };
        let srv = |name: &str, scope: McpScope| OwnServer {
            name: name.into(),
            scope,
            repo: "larkspur/checkout".into(),
            transport: McpTransport::Stdio,
            tools: vec![],
            listed: false,
            default_on: true,
            why: "you use it in this repo".into(),
            label: String::new(),
            state: None,
            left_out: String::new(),
            look: String::new(),
            shown: None,
        };
        let inv = OwnMcpInventory {
            approved: vec![],
            servers: vec![
                srv("tokens", McpScope::Project),
                srv("docs", McpScope::User),
            ],
        };
        let waits = ["tokens", "docs"]
            .map(|n| {
                let key = crate::own_mcp::bound_key("larkspur/checkout", n);
                (key, "approve it again".to_string())
            })
            .into();
        let mut s = Screen::new(&rs(&[], &[]), vec![], true, 1)
            .with_mcp(&inv, &[], &OwnMcpPolicy::default())
            .with_waiting(&waits);
        assert_eq!(s.mcp[0].why, "approve it again");
        assert_eq!(s.mcp[1].why, "you use it in this repo");
        assert!(s.mcp_changes().is_empty());
        s.mcp[0].on = false;
        let off = McpChoice {
            server: "tokens".into(),
            repo: "larkspur/checkout".into(),
            ..Default::default()
        };
        assert_eq!(s.mcp_changes(), vec![off]);
    }

    #[test]
    fn a_remembered_pick_is_kept_and_the_first_setup_sizes_slots() {
        let s = Screen::new(
            &rs(
                &["larkspur/payments"],
                &["larkspur/payments", "larkspur/checkout"],
            ),
            vec![f("larkspur/checkout", "~/code/checkout")],
            true,
            2,
        );
        assert_eq!(s.repos(), vec!["larkspur/payments", "larkspur/checkout"]);
        assert_eq!(s.choices.slots, 2);
        let d = choices::diff(&rs(&["larkspur/payments"], &[]).choices, &s.result());
        assert_eq!(d.add_repos, vec!["larkspur/checkout"]);
        assert!(d.remove_repos.is_empty());
    }

    #[test]
    fn nothing_found_says_so_and_keeps_every_repo() {
        let s = Screen::new(&rs(&[], &["larkspur/checkout"]), vec![], true, 1);
        assert!(s.repos().is_empty());
        let t = crate::setup_steps::review(&s, "Mac");
        assert!(t.contains("Repos: any repo you can read"), "{t}");
    }

    #[test]
    fn slots_follow_the_machine_size() {
        assert_eq!(smart_slots(8, 16), 1);
        assert_eq!(smart_slots(12, 16), 1);
        assert_eq!(smart_slots(12, 36), 2);
    }

    #[test]
    fn the_summary_names_the_repos_and_where_to_change_them() {
        let c = Choices {
            repos: vec!["larkspur/checkout".into()],
            ..Default::default()
        };
        let t = summary(
            &c,
            "https://app.coderhelm.example/machine/settings?id=d1",
            "Mac",
        );
        assert!(
            t.contains("This Mac runs 1 repo: larkspur/checkout."),
            "{t}"
        );
        assert!(t.contains("teammates' items start without asking"), "{t}");
        assert!(
            t.contains("Change any of it: coderhelm settings, or https://"),
            "{t}"
        );
        let t = summary(&Choices::default(), "", "Mac");
        assert!(t.contains("any repo you can read"), "{t}");
    }

    #[test]
    fn repos_lists_picked_then_found_then_the_rest() {
        let r = rs(
            &["larkspur/checkout"],
            &["larkspur/api", "larkspur/checkout", "larkspur/docs"],
        );
        let here = vec![
            (
                "larkspur/checkout".to_string(),
                "~/code/checkout".to_string(),
            ),
            ("larkspur/api".to_string(), "~/code/api".to_string()),
        ];
        let lines = repo_lines(&r, &here);
        let states: Vec<(&str, &str)> = lines.iter().map(|l| (l.repo.as_str(), l.state)).collect();
        assert_eq!(
            states,
            vec![
                ("larkspur/checkout", "picked"),
                ("larkspur/api", "found"),
                ("larkspur/docs", "other")
            ]
        );
        let t = repos_text(&lines, false, false);
        assert!(t.contains("add: coderhelm add ~/code/api"), "{t}");
        assert!(t.contains("1 other repos you can access"), "{t}");
        assert!(!t.contains("larkspur/docs"), "{t}");
        assert!(repos_text(&lines, false, true).contains("larkspur/docs"));
    }

    #[test]
    fn the_next_step_fits_the_machine() {
        assert_eq!(next_step(false, None, None), "Next: coderhelm setup");
        assert!(
            next_step(false, None, Some(("larkspur/checkout", "~/code/checkout")))
                .contains("runs larkspur/checkout here")
        );
        let mut s = crate::daemon::Status {
            connected: true,
            repos: vec![runner_api::poll::RepoReadiness {
                repo: "larkspur/api".into(),
                ready: true,
                code: None,
                tool: String::new(),
            }],
            ..Default::default()
        };
        assert!(next_step(
            true,
            Some(&s),
            Some(("larkspur/checkout", "~/code/checkout"))
        )
        .starts_with("Next: coderhelm add"));
        assert!(next_step(true, Some(&s), None).contains("give it a ticket"));
        s.paused = true;
        assert_eq!(next_step(true, Some(&s), None), "Next: coderhelm resume");
        s.readiness = vec![runner_api::Readiness::ClaudeSignedOut];
        assert_eq!(next_step(true, Some(&s), None), "Next: coderhelm fix");
    }

    #[test]
    fn settings_text_has_a_key_and_value_for_each() {
        // A machine whose owner saved No for team work.
        let off = Choices {
            team_work: Vec::new(),
            ..Choices::default()
        };
        let t = settings_text(&off, "");
        assert!(t.contains("  keep-awake      on"), "{t}");
        assert!(t.contains("teammate-items  accept"), "{t}");
        assert!(t.contains("coderhelm settings set keep-awake off"));
        assert!(t.contains("team-work       off"), "{t}");
        assert!(t.contains("on your own Claude plan"), "{t}");
        let on = Choices {
            team_work: vec![runner_api::team_work::WorkKind::Security],
            ..Choices::default()
        };
        let t = settings_text(&on, "");
        assert!(t.contains("team-work       security"), "{t}");
        assert!(
            t.contains("Team work: Team work an admin routes here"),
            "{t}"
        );
    }
}
