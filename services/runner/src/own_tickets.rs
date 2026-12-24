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

use runner_api::project::CopyFrom;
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

fn ask(r: &Remote, ticket: &str, repo: &str) -> Result<StartedWithMe, String> {
    let body = StartWithMe {
        ticket: ticket.to_string(),
        repo: repo.to_string(),
    };
    match r.api.call(&r.dev, "/api/runner/tickets/start", &body) {
        Ok(a) => Ok(a),
        Err(ApiError::Bad(404)) => Err(OLD_SERVER.into()),
        Err(ApiError::Refused {
            status: 404,
            ref body,
        }) if body.message.is_empty() => Err(OLD_SERVER.into()),
        Err(e) => Err(steer_cli::words(e)),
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
) -> Result<Begun, String> {
    say("Asking CoderHelm for the ticket");
    let a = ask(r, ticket, repo)?;
    if a.run_id.is_empty() || steer_cli::clean(&a.run_id) != a.run_id {
        return Err("CoderHelm's answer names no run, so nothing was opened.".into());
    }
    let begun = |folder| Begun {
        run_id: a.run_id.clone(),
        ticket: a.ticket.clone(),
        folder,
        theirs: a.brief.is_some(),
    };
    let there = |mut h: Handed| {
        if !a.push_to.is_empty() && h.push_to != a.push_to {
            h.push_to.clone_from(&a.push_to);
            handover::save(&h);
        }
        holds(r, &a.run_id);
        begun(Some(PathBuf::from(&h.worktree)))
    };
    if let Some(h) = copy_here(&a.run_id) {
        return Ok(there(h));
    }
    let (Some(brief), Some(clone)) = (&a.brief, &a.clone) else {
        return Ok(begun(None));
    };
    // Two windows never make the same copy.
    let Some(_seat) = take_session::guard(&a.run_id) else {
        return Err(format!(
            "{} is open in another window on this machine already.",
            a.ticket
        ));
    };
    if let Some(h) = copy_here(&a.run_id) {
        return Ok(there(h));
    }
    say(&format!("Getting the code of {}", brief.repo));
    match make_copy(&a, brief, clone) {
        Ok(h) => {
            log::event("own_ticket_started", &[("run", &a.run_id)]);
            Ok(there(h))
        }
        Err(why) => {
            log::event("own_ticket_no_copy", &[("run", &a.run_id)]);
            Err(format!(
                "{} is yours, but its copy couldn't be made here: {why} Nothing is lost: choose it again to try once more, or press x on it to let it go, so anyone can start it.",
                a.ticket
            ))
        }
    }
}

/// Lets the person's run of `ticket` go: it ends, and anyone can start the
/// ticket, or go on in its pull request when it has one. Nothing here is
/// removed, and nothing in it is sent. Says where its copy is.
pub fn let_go(r: &Remote, ticket: &str, run_id: &str) -> Result<String, String> {
    // Never under somebody who works in it.
    let Some(_seat) = take_session::guard_soon(run_id) else {
        return Err(format!(
            "{ticket} is open in another window on this machine. Leave Claude there first."
        ));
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
/// nothing.
fn holds(r: &Remote, run_id: &str) {
    if let Err(e) = handover::take(&r.api, &r.dev, run_id, true) {
        log::event(
            "own_ticket_holder",
            &[("run", run_id), ("error", &e.code())],
        );
    }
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
    let choice = project::LocalState::load()
        .chosen
        .get(&b.repo)
        .filter(|p| p.confirmed && !p.clone.is_empty())
        .cloned();
    let theirs = choice
        .as_ref()
        .map(|p| project::unlabel(&p.clone))
        .filter(|t| project::clone_ok(t, &b.repo));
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
    let mut h = handover::keep(
        &a.run_id,
        &a.ticket,
        &b.repo,
        b.round,
        &b.base_sha,
        &worktree,
        "",
        false,
    );
    // After the record, which commits what is loose: the person's own local
    // files are never part of the work, and never sent.
    if let (Some(p), Some(t)) = (&choice, &theirs) {
        if !p.files.is_empty() {
            let (brought, _) = project::bring(t, &worktree, &p.files);
            project::remember_brought(&a.run_id, &brought);
            h.brought = project::brought_of(&a.run_id);
            handover::save(&h);
        }
    }
    take_session::remember(b);
    let at = runs::now();
    runs::upsert(runs::Entry {
        run_id: a.run_id.clone(),
        ticket: a.ticket.clone(),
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
    Ok(h)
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
        Err(_) if !run_id.is_empty() && copy_here(run_id).is_some() => {
            take_session::open(run_id, From::Screen)
        }
        Err(why) => no(why),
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
