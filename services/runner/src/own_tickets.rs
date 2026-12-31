//! The person's own tickets, and working on one with Claude on this
//! machine.
//!
//! [`list`] is the list CoderHelm keeps, with the last one kept here for
//! when it can't be read. [`work_on`] starts a ticket with the person
//! (`runner_api::tickets`): CoderHelm gives them its one run, the copy is
//! made here the way a run's copy is made, and Claude opens in it
//! (`crate::take_session`). The copy is written down before Claude opens,
//! so the run is with the person on this machine from then on, and is given
//! back like any run they took over.
//!
//! A ticket's words are only ever shown, or handed to Claude as text to
//! read. The folder is named for the run, and the branch by CoderHelm.

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};

use runner_api::handed::TakeoverAnswer;
use runner_api::project::{CopyFrom, RepoProject};
use runner_api::run::{Brief, CloneGrant};
use runner_api::tickets::{StartWithMe, StartedWithMe, TicketList, TicketRow};

use crate::api::ApiError;
use crate::handover::{self, Handed};
use crate::steer_cli::{self, Remote};
use crate::take_session::{self, From, Outcome};
use crate::{git, home, log, project, runs};

const OLD_SERVER: &str =
    "This CoderHelm can't list your tickets here yet. They are in For you in the dashboard.";

// ── The list ───────────────────────────────────────────────────────────

pub(crate) fn kept_file() -> PathBuf {
    home::state_dir().join("tickets.json")
}

/// The last list read without a word missing.
pub fn kept() -> Option<TicketList> {
    serde_json::from_slice(&std::fs::read(kept_file()).ok()?).ok()
}

fn read(r: &Remote, word: &str) -> Result<TicketList, String> {
    let path = format!("/api/runner/tickets?q={}", steer_cli::q(word.trim()));
    match r.api.get(&r.dev, &path) {
        Ok(l) => Ok(l),
        Err(ApiError::Refused { status: 404, .. } | ApiError::Bad(404)) => Err(OLD_SERVER.into()),
        Err(e) => Err(steer_cli::words(e)),
    }
}

/// What to show: the list as it is now, or, when something couldn't be
/// read, what is known of it now with the kept rows it misses. `failed`
/// stays set then, and `as_of` says from when the kept ones are.
pub fn joined(now: Result<TicketList, String>, kept: Option<TicketList>) -> TicketList {
    let mut l = match now {
        Ok(l) if !l.failed => return l,
        Ok(l) => l,
        Err(why) => TicketList {
            note: why,
            failed: true,
            ..Default::default()
        },
    };
    if let Some(old) = kept {
        let have: HashSet<String> = l.tickets.iter().map(|t| t.key.clone()).collect();
        let missed = old.tickets.into_iter().filter(|t| !have.contains(&t.key));
        l.tickets.extend(missed);
        l.total = l.tickets.len() as u32;
        l.as_of = old.as_of;
        if l.repos.is_empty() {
            l.repos = old.repos;
        }
    }
    l
}

/// The person's tickets, or the ones `word` finds.
pub fn list(r: &Remote, word: &str) -> TicketList {
    let now = read(r, word);
    if !word.trim().is_empty() {
        // Nothing kept answers a search.
        return joined(now, None);
    }
    if let Ok(l) = now.as_ref() {
        if !l.failed {
            if let Ok(b) = serde_json::to_vec(l) {
                let _ = home::write_private(&kept_file(), &b);
            }
        }
    }
    joined(now, kept())
}

// ── Which repository ───────────────────────────────────────────────────

pub(crate) fn picks_file() -> PathBuf {
    home::state_dir().join("ticket_repos.json")
}

fn picks() -> BTreeMap<String, String> {
    std::fs::read(picks_file())
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default()
}

/// The part of a key every ticket of its project has.
fn project_of(key: &str) -> &str {
    key.rsplit_once('-').map_or(key, |(p, _)| p)
}

/// Remembers where the person put a ticket's work, for its project's next
/// ticket.
pub fn remember_pick(key: &str, repo: &str) {
    let mut all = picks();
    all.insert(project_of(key).to_string(), repo.to_string());
    if let Ok(b) = serde_json::to_vec(&all) {
        let _ = home::write_private(&picks_file(), &b);
    }
}

/// The repositories to choose from for `t`, the best guess first: its own,
/// then where the person put its project's last ticket, then the others.
pub fn repos_for(t: &TicketRow, all: &[String]) -> Vec<String> {
    ordered(t, picks().get(project_of(&t.key)), all)
}

fn ordered(t: &TicketRow, last: Option<&String>, all: &[String]) -> Vec<String> {
    let last = last.filter(|r| all.contains(r) || t.repos.contains(r));
    let first: Vec<&String> = if t.repos.is_empty() {
        last.into_iter().collect()
    } else {
        let mut v: Vec<&String> = t.repos.iter().collect();
        v.sort_by_key(|r| Some(*r) != last);
        v
    };
    let mut out: Vec<String> = Vec::new();
    for r in first.into_iter().chain(all) {
        if !out.contains(r) {
            out.push(r.clone());
        }
    }
    out
}

// ── Starting one ───────────────────────────────────────────────────────

/// A ticket that is with the person.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Begun {
    pub run_id: String,
    pub ticket: String,
    /// Its copy here. `None`: it has none on this machine, and
    /// `take_session` gets it, or says where it is.
    pub folder: Option<PathBuf>,
    /// The person started it themselves, so CoderHelm wrote nothing yet.
    pub theirs: bool,
}

/// Why a ticket isn't open here.
#[derive(Debug, Default)]
pub struct Unbegun {
    pub why: String,
    /// CoderHelm answered, and said no.
    refused: bool,
    /// No copy here is the run's any more, so none is opened: another
    /// machine keeps it, or the run isn't the person's now.
    stop: bool,
}

impl Unbegun {
    fn stop(why: String) -> Self {
        Unbegun {
            why,
            refused: true,
            stop: true,
        }
    }
}

impl std::convert::From<String> for Unbegun {
    fn from(why: String) -> Self {
        Unbegun {
            why,
            ..Default::default()
        }
    }
}

fn ask(r: &Remote, ticket: &str, repo: &str) -> Result<StartedWithMe, Unbegun> {
    let body = StartWithMe {
        ticket: ticket.to_string(),
        repo: repo.to_string(),
    };
    match r.api.call(&r.dev, "/api/runner/tickets/start", &body) {
        Ok(a) => Ok(a),
        Err(ApiError::Bad(404)) => Err(OLD_SERVER.to_string().into()),
        Err(ApiError::Refused {
            status: 404,
            ref body,
        }) if body.message.is_empty() => Err(OLD_SERVER.to_string().into()),
        Err(e) => Err(Unbegun {
            refused: matches!(e, ApiError::Refused { .. }),
            why: steer_cli::words(e),
            stop: false,
        }),
    }
}

/// The run's copy when it is here and still there.
fn copy_here(run_id: &str) -> Option<Handed> {
    handover::mine(run_id).filter(|h| Path::new(&h.worktree).is_dir())
}

/// Makes `ticket` the person's and gets its copy ready. `say` hears each
/// step that takes a while.
pub fn begin(
    r: &Remote,
    ticket: &str,
    repo: &str,
    say: &mut dyn FnMut(&str),
) -> Result<Begun, Unbegun> {
    say("Asking CoderHelm for the ticket");
    let a = ask(r, ticket, repo)?;
    if a.run_id.is_empty() || steer_cli::clean(&a.run_id) != a.run_id {
        return Err("CoderHelm's answer names no run, so nothing was opened."
            .to_string()
            .into());
    }
    let begun = |folder| Begun {
        run_id: a.run_id.clone(),
        ticket: a.ticket.clone(),
        folder,
        theirs: a.brief.is_some(),
    };
    let there = |h: &mut Handed| {
        if !a.push_to.is_empty() && h.push_to != a.push_to {
            h.push_to.clone_from(&a.push_to);
            handover::save(h);
        }
    };
    // A copy that was here before stays as it is, whoever keeps the run's.
    let before = |mut h: Handed| {
        there(&mut h);
        match not_here(r, &a) {
            Some(why) => Err(Unbegun::stop(format!(
                "{why} The copy on this machine stays at {}.",
                h.worktree
            ))),
            None => {
                // Not kept yet when its first start was cut off.
                if let Some(b) = &a.brief {
                    take_session::remember(b);
                }
                Ok(begun(Some(PathBuf::from(&h.worktree))))
            }
        }
    };
    if let Some(h) = copy_here(&a.run_id) {
        return before(h);
    }
    let (Some(brief), Some(clone)) = (&a.brief, &a.clone) else {
        return Ok(begun(None));
    };
    // Two windows never make the same copy.
    let Some(_seat) = take_session::guard(&a.run_id) else {
        return Err(format!(
            "{} is open in another window on this machine already.",
            a.ticket
        )
        .into());
    };
    if let Some(h) = copy_here(&a.run_id) {
        return before(h);
    }
    say(&format!("Getting the code of {}", brief.repo));
    match make_copy(&a, brief, clone) {
        Ok(mut h) => {
            there(&mut h);
            if let Some(why) = not_here(r, &a) {
                log::event("own_ticket_not_here", &[("run", &a.run_id)]);
                let left = if take_away(&h) {
                    "Nothing was opened here.".to_string()
                } else {
                    handover::put_aside(&h);
                    format!("The copy made here stays at {}.", h.worktree)
                };
                return Err(Unbegun::stop(format!("{why} {left}")));
            }
            settle(&mut h, brief);
            log::event("own_ticket_started", &[("run", &a.run_id)]);
            Ok(begun(Some(PathBuf::from(&h.worktree))))
        }
        Err(why) => {
            log::event("own_ticket_no_copy", &[("run", &a.run_id)]);
            Err(format!(
                "{} is yours, but its copy couldn't be made here: {why} Nothing is lost: choose it again to try once more, or press x to let it go.",
                a.ticket
            )
            .into())
        }
    }
}

/// Lets the person's run of `ticket` go: it ends, and anyone can start the
/// ticket, or go on in its pull request when it has one. Nothing here is
/// removed, and nothing in it is sent. Says where its copy is.
pub fn let_go(r: &Remote, ticket: &str, run_id: &str) -> Result<String, (String, i32)> {
    // Never under somebody who works in it.
    let Some(_seat) = take_session::guard_soon(run_id) else {
        let why = "is open in another window on this machine. Leave Claude there first.";
        return Err((format!("{ticket} {why}"), 5));
    };
    r.cancel(run_id)?;
    log::event("own_ticket_let_go", &[("run", run_id)]);
    let free = format!("{ticket} isn't with you any more.");
    Ok(match handover::mine(run_id) {
        Some(mut h) => {
            h.over = "ended".into();
            handover::save(&h);
            if Path::new(&h.worktree).is_dir() {
                format!("{free} Your copy stays at {}.", h.worktree)
            } else {
                free
            }
        }
        None => format!("{free} A copy on another machine of yours stays there."),
    })
}

/// Tells CoderHelm that this machine has the run's copy, so it is asked for
/// it and no other machine of the person's makes a second one. Said again
/// each time the ticket is opened here, so one that didn't arrive costs
/// nothing. Answers why the run isn't worked on here, when another machine
/// keeps its copy or it isn't the person's any more.
fn not_here(r: &Remote, s: &StartedWithMe) -> Option<String> {
    // The copy is here already: nothing is made from the branch now.
    let say = || handover::take(&r.api, &r.dev, &s.run_id, true, Some(false));
    let mut a = say();
    if matches!(a, Err(ApiError::Refused { status: 409, .. })) {
        // Another machine said the same in this moment: now it is known.
        a = say();
    }
    match a {
        Ok(a) => elsewhere(&a, &home::Config::load().machine_name).map(|on| {
            format!(
                "{} is yours already, and its copy is on {on}. Open coderhelm there to go on, or give it back from there first.",
                s.ticket
            )
        }),
        // It ended or somebody else took it while the code came.
        Err(ApiError::Refused {
            status: 403 | 409,
            body,
        }) if !body.message.is_empty() => Some(body.message),
        Err(e) => {
            log::event(
                "own_ticket_holder",
                &[("run", &s.run_id), ("error", &e.code())],
            );
            None
        }
    }
}

/// The person's other machine that keeps the run's copy, by the server's
/// answer to the machine named `here`.
fn elsewhere(a: &TakeoverAnswer, here: &str) -> Option<String> {
    let other = match a.no_push.as_ref().map(|n| n.code.as_str()) {
        Some("other_machine") => true,
        // Only the machine that keeps the copy gets as far as these.
        None | Some("updating") => false,
        // Another reason came first: the name is all there is.
        Some(_) => !a.copy_on.is_empty() && !here.is_empty() && a.copy_on != here,
    };
    other.then(|| match a.copy_on.as_str() {
        "" | "your machine" => "another machine of yours".to_string(),
        name => name.to_string(),
    })
}

/// Whether another machine keeps the run's copy. Asking changes nothing.
fn other_keeps(r: &Remote, run_id: &str) -> bool {
    let s = handover::whose(&r.api, &r.dev, run_id).ok().flatten();
    s.and_then(|s| s.no_push)
        .is_some_and(|n| n.code == "other_machine")
}

/// Takes away the copy this start just made, with its record and branch.
/// Only while it is as git made it: a commit, a change or any other file in
/// it, also one git ignores, keeps it all.
fn take_away(h: &Handed) -> bool {
    let wt = Path::new(&h.worktree);
    let says = |args: &[&str]| git::out(wt, args).ok().map(|s| s.trim().to_string());
    let untouched = says(&["rev-parse", "HEAD"]).is_some_and(|t| t == h.base_sha)
        && says(&[
            "status",
            "--porcelain",
            "--ignored",
            "--untracked-files=all",
        ])
        .is_some_and(|s| s.is_empty());
    let Some(c) = crate::copies::of(wt).filter(|_| untouched) else {
        return false;
    };
    handover::drop_copy(h);
    if wt.exists() {
        return false;
    }
    // Only while it holds nothing but the commit it was made at.
    let branch = format!("refs/heads/{}", h.branch);
    let _ = git::out(&c.common, &["update-ref", "-d", &branch, &h.base_sha]);
    true
}

/// The run's copy, made as a round's is (`crate::run`): from the person's
/// clone when they chose that for the repository, else from CoderHelm's
/// own, at the commit CoderHelm named.
fn make_copy(a: &StartedWithMe, b: &Brief, c: &CloneGrant) -> Result<Handed, String> {
    if b.run_id != a.run_id
        || !git::url_ok(&c.url, &b.repo)
        || b.repo.split('/').count() != 2
        || b.repo.contains("..")
        || !runner_api::upload::looks_like_sha(&b.base_sha)
    {
        return Err("CoderHelm's answer doesn't name a repository this machine can use.".into());
    }
    let (choice, theirs) = chosen(&b.repo);
    let full = "there is no free folder for it.";
    let mut worktree = None;
    if let (Some(p), Some(t)) = (&choice, &theirs) {
        if p.copy == CopyFrom::YourClone {
            let pass = git::Askpass::new(&c.username, &c.token).map_err(disk)?;
            let to = home::work_dir().join(free_folder(&a.run_id, t).ok_or(full)?);
            if project::worktree_from_clone(t, &to, &c.url, &pass, &b.base_sha, &[], false).is_ok()
            {
                worktree = Some(to);
            }
        }
    }
    let worktree = match worktree {
        Some(w) => w,
        None => {
            // A round of the background service writes the same helper for
            // git and takes it away again: a second try writes it anew.
            let mut clone = Err(git::GitError { class: "failed" });
            for _ in 0..2 {
                let pass = git::Askpass::new(&c.username, &c.token).map_err(disk)?;
                clone = git::ensure_clone(&b.repo, &c.url, &pass, &b.base_sha);
                if clone.is_ok() {
                    break;
                }
            }
            let clone = clone.map_err(|e| git_words(e.class))?;
            let folder = free_folder(&a.run_id, &clone).ok_or(full)?;
            let to = home::work_dir().join(&folder);
            git::add_worktree(&clone, &to, &format!("coderhelm/{folder}"), &b.base_sha)
                .map_err(|_| "git couldn't make the folder for it.")?;
            to
        }
    };
    // No round worked in it.
    let h = handover::keep_made(
        Some(true),
        &a.run_id,
        &a.ticket,
        &b.repo,
        b.round,
        &b.base_sha,
        &worktree,
        "",
        false,
    );
    Ok(h)
}

/// The person's clone of `repo`, when they chose one, with how it is used.
fn chosen(repo: &str) -> (Option<RepoProject>, Option<PathBuf>) {
    let choice = project::LocalState::load()
        .chosen
        .get(repo)
        .filter(|p| p.confirmed && !p.clone.is_empty())
        .cloned();
    let theirs = choice
        .as_ref()
        .map(|p| project::unlabel(&p.clone))
        .filter(|t| project::clone_ok(t, repo));
    (choice, theirs)
}

/// The rest of a new copy, once it is known to be the run's: the ticket's
/// text, the person's local files, and its line in the history.
fn settle(h: &mut Handed, b: &Brief) {
    take_session::remember(b);
    // After the record, which commits what is loose: the person's own local
    // files are never part of the work, and never sent.
    if let (Some(p), Some(t)) = chosen(&b.repo) {
        if !p.files.is_empty() {
            let (brought, _) = project::bring(&t, Path::new(&h.worktree), &p.files);
            project::remember_brought(&h.run_id, &brought);
            h.brought = project::brought_of(&h.run_id);
            handover::save(h);
        }
    }
    let at = runs::now();
    runs::upsert(runs::Entry {
        run_id: h.run_id.clone(),
        ticket: h.ticket.clone(),
        title: b.ticket_title.clone(),
        repo: b.repo.clone(),
        round: b.round,
        kind: b.kind,
        state: "stopped".into(),
        code: "R-HANDED-OVER".into(),
        started_at: at.clone(),
        ended_at: at,
        ..Default::default()
    });
}

/// A folder name nothing has used: no copy, no record of one and no branch
/// of it in `clone`. What an earlier try left behind stays as it is.
fn free_folder(run_id: &str, clone: &Path) -> Option<String> {
    let nothing = |p: PathBuf| {
        matches!(std::fs::symlink_metadata(p),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound)
    };
    let branches = git::out(
        clone,
        &[
            "for-each-ref",
            "--format=%(refname:short)",
            "refs/heads/coderhelm/",
        ],
    )
    .ok()?;
    std::iter::once(run_id.to_string())
        .chain((2..100).map(|n| format!("{run_id}.{n}")))
        .find(|f| {
            nothing(home::work_dir().join(f))
                && nothing(handover::path(f))
                && !branches
                    .lines()
                    .any(|b| b.strip_prefix("coderhelm/") == Some(f.as_str()))
        })
}

fn disk(_: std::io::Error) -> String {
    "the disk is full or can't be written.".into()
}

fn git_words(class: &str) -> &'static str {
    match class {
        "clone_403" | "clone_404" => "CoderHelm can't read that repository on GitHub.",
        "network" => "GitHub can't be reached.",
        "stalled" => "the download stopped for too long.",
        _ => "git couldn't get the code.",
    }
}

/// Works on `ticket` with Claude in this terminal, until the person gave it
/// back or kept it. `run_id` is the run they have of it, if any: its copy
/// here opens also when CoderHelm can't be reached.
pub fn work_on(r: &Remote, ticket: &str, repo: &str, run_id: &str) -> Outcome {
    // The server's words can carry a name somebody chose.
    let no = |why: String| {
        let why = crate::style::clean(&why);
        eprintln!("{why}");
        Outcome::NotOpened(why)
    };
    // Before the ticket becomes theirs.
    if crate::claude::bin().is_none() {
        return no("Claude Code isn't installed on this machine, so nothing was started. Get it at https://claude.com/claude-code".into());
    }
    let mut say = |t: &str| println!("{t}...");
    match begin(r, ticket, repo, &mut say) {
        Ok(b) if b.theirs => take_session::open(&b.run_id, From::Ticket),
        Ok(b) => take_session::open(&b.run_id, From::Screen),
        Err(e)
            if !e.stop
                && !run_id.is_empty()
                && copy_here(run_id).is_some()
                && !(e.refused && other_keeps(r, run_id)) =>
        {
            take_session::open(run_id, From::Screen)
        }
        Err(e) => no(e.why),
    }
}

// ── `coderhelm tickets` ────────────────────────────────────────────────

/// `coderhelm tickets [word] [--json]`: the list on its screen, or as lines.
pub fn cmd(args: &[String]) -> i32 {
    let json = args.iter().any(|a| a == "--json");
    let words: Vec<&str> = args
        .iter()
        .filter(|a| !a.starts_with("--"))
        .map(String::as_str)
        .collect();
    let word = words.join(" ");
    let cfg = home::Config::load();
    let Some(r) = steer_cli::remote_of(&cfg) else {
        eprintln!(
            "{}",
            cfg.not_connected("This machine isn't set up for CoderHelm. Run: coderhelm setup")
        );
        return 1;
    };
    if !json && runs::has_screen() {
        return crate::tickets_view::run(r, &word);
    }
    let l = list(&r, &word);
    if json {
        println!("{}", serde_json::to_string(&l).unwrap_or_default());
    } else {
        for line in crate::tickets_view::lines(&l) {
            println!("{line}");
        }
    }
    i32::from(l.failed && l.tickets.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(key: &str) -> TicketRow {
        TicketRow {
            key: key.into(),
            title: format!("About {key}"),
            ..Default::default()
        }
    }

    fn of(keys: &[&str], failed: bool, as_of: &str) -> TicketList {
        TicketList {
            tickets: keys.iter().map(|k| row(k)).collect(),
            failed,
            as_of: as_of.into(),
            ..Default::default()
        }
    }

    #[test]
    fn a_tracker_that_is_down_shows_the_last_list_with_its_time() {
        let old = of(&["FERN-1", "FERN-2"], false, "2026-12-24T10:00:00Z");
        // Read whole: nothing old is mixed in.
        let l = joined(Ok(of(&["FERN-3"], false, "now")), Some(old.clone()));
        assert_eq!((l.tickets.len(), l.as_of.as_str()), (1, "now"));
        // Part of it: the new row stands, the missing ones come from before.
        let mut part = of(&["FERN-2"], true, "now");
        part.tickets[0].title = "New words".into();
        let l = joined(Ok(part), Some(old.clone()));
        let keys: Vec<&str> = l.tickets.iter().map(|t| t.key.as_str()).collect();
        assert_eq!(keys, ["FERN-2", "FERN-1"]);
        assert_eq!(l.tickets[0].title, "New words");
        assert_eq!(l.as_of, "2026-12-24T10:00:00Z");
        // Nothing read: all of it, and why.
        let l = joined(Err("CoderHelm couldn't be reached.".into()), Some(old));
        assert!(l.failed && l.tickets.len() == 2 && l.note.contains("reached"));
        assert!(joined(Err("x".into()), None).tickets.is_empty());
    }

    #[test]
    fn the_best_guess_for_a_repository_comes_first() {
        let all = ["fernway/api", "fernway/docs", "fernway/shop"].map(String::from);
        let shop = "fernway/shop".to_string();
        let t = row("FERN-141");
        assert_eq!(ordered(&t, None, &all), all);
        assert_eq!(ordered(&t, Some(&shop), &all)[0], shop);
        // One that isn't the team's any more is no guess.
        assert_eq!(ordered(&t, Some(&"old/one".to_string()), &all), all);
        // The ticket's own come before the last pick.
        let two = TicketRow {
            repos: vec!["fernway/docs".into(), shop.clone()],
            ..t
        };
        assert_eq!(
            ordered(&two, Some(&shop), &all),
            ["fernway/shop", "fernway/docs", "fernway/api"]
        );
        let _h = home::testenv::home("picks");
        home::ensure().unwrap();
        remember_pick("FERN-141", &shop);
        assert_eq!(repos_for(&row("FERN-150"), &all)[0], shop);
        assert_eq!(repos_for(&row("OAK-1"), &all)[0], "fernway/api");
    }

    #[test]
    fn the_machine_that_keeps_the_copy_is_named() {
        let here = "Priya's MacBook";
        let of = |code: &str, on: &str, push_to: &str| {
            let no_push = (!code.is_empty()).then(|| runner_api::handed::NoPush {
                code: code.into(),
                ..Default::default()
            });
            let a = TakeoverAnswer {
                no_push,
                copy_on: on.into(),
                push_to: push_to.into(),
                ..Default::default()
            };
            elsewhere(&a, here)
        };
        let studio = Some("Mac Studio".to_string());
        assert_eq!(of("other_machine", "Mac Studio", ""), studio);
        assert_eq!(of("unknown", "Mac Studio", ""), studio);
        let unnamed = of("other_machine", "your machine", "");
        assert_eq!(unnamed.unwrap(), "another machine of yours");
        // This one keeps it, whatever name it has there by now.
        assert_eq!(of("", "Mac Studio", "coderhelm/fern-140"), None);
        assert_eq!(of("updating", "Mac Studio", ""), None);
        assert_eq!(of("unknown", here, ""), None);
        assert_eq!(of("no_branch", "", ""), None);
    }

    /// The copy goes only while it is as git made it.
    #[test]
    fn a_copy_with_anything_in_it_is_never_taken_away() {
        let _h = home::testenv::home("takeaway");
        home::ensure().unwrap();
        let clone = home::repos_dir().join("fernway/shop");
        std::fs::create_dir_all(&clone).unwrap();
        std::fs::write(clone.join(".gitignore"), ".env\n").unwrap();
        std::fs::write(clone.join("cart.ts"), "1\n").unwrap();
        let git = |dir: &Path, args: &[&str]| {
            let who = ["-c", "user.name=P", "-c", "user.email=p@fernway.example"];
            git::out(dir, &[&who[..], args].concat()).unwrap()
        };
        git(&clone, &["init", "-q", "-b", "main"]);
        git(&clone, &["add", "."]);
        git(&clone, &["commit", "-q", "-m", "The cart"]);
        let base = git(&clone, &["rev-parse", "HEAD"]).trim().to_string();
        let wt = home::work_dir().join("01RUN");
        git::add_worktree(&clone, &wt, "coderhelm/01RUN", &base).unwrap();
        let h = handover::keep("01RUN", "FERN-1", "fernway/shop", 1, &base, &wt, "", false);
        // A new file, one git ignores, a change, a commit.
        for f in ["note.txt", ".env"] {
            std::fs::write(wt.join(f), "mine").unwrap();
            assert!(!take_away(&h), "{f}");
            assert_eq!(std::fs::read_to_string(wt.join(f)).unwrap(), "mine");
            std::fs::remove_file(wt.join(f)).unwrap();
        }
        std::fs::write(wt.join("cart.ts"), "2\n").unwrap();
        assert!(!take_away(&h));
        git(&wt, &["commit", "-q", "-a", "-m", "Mine"]);
        assert!(!take_away(&h));
        assert!(handover::mine("01RUN").is_some());
        git(&wt, &["reset", "-q", "--hard", &base]);
        assert!(take_away(&h));
        assert!(!wt.exists() && handover::load("01RUN").is_none());
        assert!(!git(&clone, &["branch", "--list"]).contains("01RUN"));
        assert!(clone.join("cart.ts").exists());
    }

    #[test]
    fn a_copy_is_only_made_from_an_answer_that_fits_the_run() {
        let _h = home::testenv::home("nocopy");
        home::ensure().unwrap();
        let mut b = crate::prompt::tests_brief();
        b.run_id = "01RUN".into();
        b.repo = "fernway/shop".into();
        b.base_sha = "1".repeat(40);
        let a = StartedWithMe {
            run_id: "01RUN".into(),
            ..Default::default()
        };
        let clone = |url: &str| CloneGrant {
            url: url.into(),
            username: "x-access-token".into(),
            token: "t".into(),
            expires_at: String::new(),
        };
        let good = "https://github.com/fernway/shop.git";
        for (b, url) in [
            (b.clone(), "https://example.com/fernway/shop.git"),
            (
                Brief {
                    run_id: "01OTHER".into(),
                    ..b.clone()
                },
                good,
            ),
            (
                Brief {
                    base_sha: "--upload-pack=x".into(),
                    ..b.clone()
                },
                good,
            ),
        ] {
            let e = make_copy(&a, &b, &clone(url)).unwrap_err();
            assert!(e.contains("doesn't name a repository"), "{e}");
        }
        assert!(handover::mine("01RUN").is_none());
        assert!(!home::work_dir().join("01RUN").exists());
    }
}
