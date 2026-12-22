//! Handing a run between CoderHelm and the person on this machine, both
//! ways (`runner_api::handed`).
//!
//! - **Take over** (`coderhelm takeover`, the run page, or
//!   `/coderhelm:takeover`): the round that was working stops, its work so
//!   far is committed in the run's copy, and the copy stays on this
//!   machine for the person ([`keep`]), with Claude's conversation when
//!   the team keeps sessions. The copy opens in their editor and the exact
//!   command to resume Claude is printed and shown. The work is also sent
//!   to CoderHelm ([`HandedKind::Copy`]) so the run page and the cloud have
//!   it.
//! - **Give it back** (`coderhelm giveback`, or the run page): what the
//!   person changed in the copy, committed or not, goes back
//!   ([`give_back`]); the run goes on from it and the copy is cleaned up.
//! - **Continue from my current work** (`coderhelm start <ticket>
//!   --from-here`): a snapshot of the person's branch and uncommitted
//!   changes ([`crate::git::snapshot_commit`], which never touches their
//!   branch, index or files) becomes the start of the ticket's next round
//!   on this machine ([`apply_from_here`]).

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use runner_api::handed::{HandedAnswer, HandedKind, HandedPost};
use runner_api::upload::Verdict;
use serde::{Deserialize, Serialize};

use crate::api::{Api, ApiError};
use crate::{git, home, keystore, log, notify, upload};

/// A copy kept for the person after a takeover.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Handed {
    pub run_id: String,
    pub ticket: String,
    pub repo: String,
    pub round: u32,
    pub base_sha: String,
    pub worktree: String,
    pub branch: String,
    /// Claude's session id, empty when Claude never said one.
    #[serde(default)]
    pub session_id: String,
    /// Claude's conversation was kept and can be resumed.
    #[serde(default)]
    pub session_kept: bool,
    /// The command that opens the copy and resumes Claude there.
    pub resume: String,
    pub at: String,
}

fn dir() -> PathBuf {
    home::state_dir().join("handed")
}

fn safe(id: &str) -> String {
    id.chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
        .take(80)
        .collect()
}

pub fn path(run_id: &str) -> PathBuf {
    dir().join(format!("{}.json", safe(run_id)))
}

pub fn save(h: &Handed) {
    let _ = home::private_dir(&dir());
    if let Ok(b) = serde_json::to_vec_pretty(h) {
        let _ = home::write_private(&path(&h.run_id), &b);
    }
}

pub fn load(run_id: &str) -> Option<Handed> {
    serde_json::from_slice(&std::fs::read(path(run_id)).ok()?).ok()
}

/// Every copy kept here.
pub fn all() -> Vec<Handed> {
    let Ok(rd) = std::fs::read_dir(dir()) else {
        return Vec::new();
    };
    let mut v: Vec<Handed> = rd
        .flatten()
        .filter_map(|e| serde_json::from_slice(&std::fs::read(e.path()).ok()?).ok())
        .collect();
    v.sort_by(|a, b| b.at.cmp(&a.at));
    v
}

/// The copy a ticket key or run id names.
pub fn find(key: &str) -> Option<Handed> {
    let k = key.trim();
    let all = all();
    all.iter()
        .find(|h| h.run_id == k)
        .or_else(|| all.iter().find(|h| h.ticket.eq_ignore_ascii_case(k)))
        .cloned()
}

/// The person's own Claude folder: `CLAUDE_CONFIG_DIR` when they set one
/// (and it isn't CoderHelm's), else the one `coderhelm setup` recorded,
/// else `~/.claude`.
pub fn person_claude_dir() -> PathBuf {
    home::PersonClaude::current().dir
}

/// Claude's saved conversation for `session_id` in a config folder, as
/// `projects/<folder Claude named for the working directory>/<id>.jsonl`.
pub fn session_file(config_dir: &Path, session_id: &str) -> Option<PathBuf> {
    if session_id.is_empty()
        || !session_id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-')
    {
        return None;
    }
    let name = format!("{session_id}.jsonl");
    std::fs::read_dir(config_dir.join("projects"))
        .ok()?
        .flatten()
        .map(|e| e.path().join(&name))
        .find(|p| p.is_file())
}

/// Copies the run's conversation into the person's own Claude folder,
/// under the same project folder name Claude gave it (Claude names it for
/// the working directory, which is the copy in both places), so plain
/// `claude --resume <id>` in the copy finds it with the person's own
/// sign-in and settings. Answers where it went.
pub fn copy_session(session_id: &str, to_config: &Path) -> Option<PathBuf> {
    let from = session_file(&home::claude_dir(), session_id)?;
    let project = from.parent()?.file_name()?.to_owned();
    let dest_dir = to_config.join("projects").join(project);
    std::fs::create_dir_all(&dest_dir).ok()?;
    let dest = dest_dir.join(from.file_name()?);
    std::fs::copy(&from, &dest).ok()?;
    Some(dest)
}

fn quote(p: &str) -> String {
    format!("'{}'", p.replace('\'', r"'\''"))
}

/// The command that resumes Claude in the copy: plain `claude --resume`
/// when the conversation is in the person's own folder, with CoderHelm's
/// folder named when it couldn't be copied, and plain `claude` when no
/// conversation was kept.
pub fn resume_command(worktree: &Path, session_id: &str, copied: bool, kept: bool) -> String {
    let cd = format!("cd {}", quote(&worktree.to_string_lossy()));
    if !kept || session_id.is_empty() {
        format!("{cd} && claude")
    } else if copied {
        format!("{cd} && claude --resume {session_id}")
    } else {
        format!(
            "{cd} && CLAUDE_CONFIG_DIR={} claude --resume {session_id}",
            quote(&home::claude_dir().to_string_lossy())
        )
    }
}

/// Opens the copy for the person: VS Code or Cursor when either is on
/// PATH, else Finder (or the desktop's file manager).
pub fn open_copy(worktree: &Path) {
    let editor = ["cursor", "code"].iter().find_map(|e| keystore::which(e));
    let mut c = match editor {
        Some(e) => Command::new(e),
        None if cfg!(target_os = "macos") => Command::new("/usr/bin/open"),
        None => Command::new("xdg-open"),
    };
    let _ = c
        .arg(worktree)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn();
}

/// What a takeover keeps: the work so far committed in the copy, the copy
/// and the conversation left in place, the record saved, and the copy's
/// resume command. Nothing is deleted.
#[allow(clippy::too_many_arguments)]
pub fn keep(
    run_id: &str,
    ticket: &str,
    repo: &str,
    round: u32,
    base_sha: &str,
    worktree: &Path,
    session_id: &str,
    sessions_kept: bool,
) -> Handed {
    let _ = git::commit_all(worktree, &format!("{ticket}: work so far, handed over"));
    // From here on the person's own git and editor look into the copy.
    crate::copies::drop_nested(worktree);
    crate::copies::put_back_link(worktree);
    let kept = sessions_kept && session_file(&home::claude_dir(), session_id).is_some();
    let copied = kept && copy_session(session_id, &person_claude_dir()).is_some();
    let h = Handed {
        run_id: run_id.to_string(),
        ticket: ticket.to_string(),
        repo: repo.to_string(),
        round,
        base_sha: base_sha.to_string(),
        worktree: worktree.to_string_lossy().into(),
        branch: format!("coderhelm/{run_id}"),
        session_id: session_id.to_string(),
        session_kept: kept,
        resume: resume_command(worktree, session_id, copied, kept),
        at: chrono::Utc::now().to_rfc3339(),
    };
    save(&h);
    log::event(
        "handed_over",
        &[
            ("run", run_id),
            ("session", if kept { "kept" } else { "none" }),
        ],
    );
    h
}

/// The words for a kept copy: where it is and how to go on.
pub fn words(h: &Handed) -> String {
    let convo = if h.session_kept {
        "Claude's conversation is there too."
    } else {
        "Your team keeps no Claude conversations, so Claude starts fresh there; every change so far is in the copy."
    };
    format!(
        "{} is yours. Its copy is at {} ({convo})\nGo on with:\n  {}\nGive it back with: coderhelm giveback {}",
        h.ticket, h.worktree, h.resume, h.ticket
    )
}

/// The copy's commits from its start, after committing what's
/// uncommitted with `message`.
pub fn post_for(h: &Handed, kind: HandedKind, message: &str) -> Result<HandedPost, String> {
    let wt = Path::new(&h.worktree);
    git::commit_all(wt, message).map_err(|e| format!("git failed ({})", e.class))?;
    let commits =
        upload::commits(wt, &h.base_sha).map_err(|e| format!("git failed ({})", e.class))?;
    Ok(HandedPost {
        kind,
        round: h.round,
        base_sha: h.base_sha.clone(),
        diff_hash: runner_api::upload::diff_hash(&commits),
        commits,
    })
}

/// Where the post would carry a value from the copy's own local files
/// (the `.env` and config files the person's setup brought, read again
/// here), if it would: the file and line, never the value. Such a post is
/// never sent (`crate::secrets`).
pub fn local_value_in(copy: &Path, run_id: &str, p: &HandedPost) -> Option<String> {
    let _held = crate::secrets::Held::new(run_id, crate::secrets::collect(copy, &[]));
    crate::secrets::upload_hit(&p.commits).map(|h| h.said())
}

/// Sends the copy's work, unless it holds a value from the copy's local
/// files (`local_value_in`): then nothing leaves the machine.
pub fn send(
    api: &Api,
    dev: &str,
    run_id: &str,
    copy: &Path,
    p: &HandedPost,
) -> Result<HandedAnswer, ApiError> {
    if let Some(where_) = local_value_in(copy, run_id, p) {
        return Err(ApiError::SecretInChange(where_));
    }
    let id: String = run_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        .collect();
    api.call(dev, &format!("/api/runner/runs/{id}/handed"), p)
}

/// Sends the copy's work as it is at the takeover, so the run page and the
/// cloud have it. A refusal is said in the log; the copy stays either way.
pub fn send_copy(api: &Api, dev: &str, h: &Handed) {
    let Ok(p) = post_for(h, HandedKind::Copy, &format!("{}: work so far", h.ticket)) else {
        return;
    };
    let r = send(api, dev, &h.run_id, Path::new(&h.worktree), &p);
    log::event(
        "handed_copy_sent",
        &[
            ("run", &h.run_id),
            (
                "result",
                &match &r {
                    Ok(a) => format!("{:?}", a.verdict).to_lowercase(),
                    Err(e) => e.code(),
                },
            ),
        ],
    );
}

/// How many files in the copy are changed and not committed yet.
pub fn uncommitted(h: &Handed) -> usize {
    git::out(Path::new(&h.worktree), &["status", "--porcelain"])
        .map(|s| s.lines().filter(|l| !l.trim().is_empty()).count())
        .unwrap_or(0)
}

/// Gives the copy back: commits what's left, sends it, and on acceptance
/// removes the copy and its record. Answers the sentence for the person.
pub fn give_back(api: &Api, dev: &str, h: &Handed) -> Result<String, String> {
    let p = post_for(
        h,
        HandedKind::GiveBack,
        &format!("{}: my changes", h.ticket),
    )?;
    match send(api, dev, &h.run_id, Path::new(&h.worktree), &p) {
        // Never echo where the value sits into a terminal or log: the
        // person finds it in the copy, which stays.
        Err(ApiError::SecretInChange(_)) => Err(format!(
            "Not sent: the change holds a value from this copy's local files (its .env or config). Take it out and give it back again; the copy is still at {}.",
            h.worktree
        )),
        Ok(a) if a.verdict == Verdict::Refused => {
            let why: Vec<String> = a.notes.iter().map(|n| n.message.clone()).collect();
            Err(format!(
                "CoderHelm didn't take it back: {}. The copy is still at {}.",
                if why.is_empty() {
                    a.message.clone()
                } else {
                    why.join("; ")
                },
                h.worktree
            ))
        }
        Ok(a) => {
            let _ = git::remove_worktree(&home::clone_dir(&h.repo), Path::new(&h.worktree));
            home::remove(&path(&h.run_id));
            log::event("handed_back", &[("run", &h.run_id)]);
            Ok(a.message)
        }
        Err(e) => Err(format!(
            "CoderHelm couldn't be reached ({}); the copy is still at {}. Try again.",
            e.code(),
            h.worktree
        )),
    }
}

/// The daemon's part of a give-back pressed on the run page: no question
/// (the page asked), and a notification with the result.
pub fn give_back_from_dashboard(api: &Api, dev: &str, run_id: &str) {
    let Some(h) = load(run_id) else {
        return;
    };
    let (title, body) = match give_back(api, dev, &h) {
        Ok(m) => (format!("{} is back with CoderHelm", h.ticket), m),
        Err(e) => (format!("{} wasn't given back", h.ticket), e),
    };
    let _ = notify::show(&title, &body, "");
}

// ── Continue from my current work ──────────────────────────────────────

/// A snapshot of the person's own work, waiting for the ticket's next
/// round on this machine.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FromHere {
    pub ticket: String,
    /// The person's clone the snapshot lives in.
    pub clone: String,
    pub branch: String,
    /// [`git::snapshot_commit`] of the clone.
    pub snapshot: String,
    /// Where their branch left the base branch: the snapshot's changes
    /// are counted from here.
    pub base: String,
    pub files: usize,
    pub at: String,
}

fn from_here_path(ticket: &str) -> PathBuf {
    home::state_dir()
        .join("from_here")
        .join(format!("{}.json", safe(&ticket.to_ascii_uppercase())))
}

/// The person's clone at `dir` as it is now: its branch, the files they
/// changed from where it left the base branch (committed or not), and the
/// snapshot. Touches nothing of theirs.
pub fn snapshot_here(dir: &Path, ticket: &str) -> Result<FromHere, String> {
    let top = git::out(dir, &["rev-parse", "--show-toplevel"])
        .map_err(|_| "This isn't a git repository.".to_string())?
        .trim()
        .to_string();
    let top = PathBuf::from(top);
    let branch = git::out(&top, &["rev-parse", "--abbrev-ref", "HEAD"])
        .map(|s| s.trim().to_string())
        .unwrap_or_default();
    let snap = git::snapshot_commit(&top, &format!("{ticket}: my current work"))
        .map_err(|e| format!("The snapshot failed ({}).", e.class))?;
    let upstream = ["origin/HEAD", "origin/main", "origin/master", "@{upstream}"]
        .iter()
        .find_map(|r| {
            git::out(&top, &["merge-base", &snap, r])
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        })
        .ok_or("Your branch has no base branch to count from (no origin/HEAD, origin/main or upstream).")?;
    let files = changed_files(&top, &upstream, &snap)?.len();
    Ok(FromHere {
        ticket: ticket.to_ascii_uppercase(),
        clone: top.to_string_lossy().into(),
        branch,
        snapshot: snap,
        base: upstream,
        files,
        at: chrono::Utc::now().to_rfc3339(),
    })
}

/// `(status letter, path)` of each file `to` changed from `from`.
fn changed_files(repo: &Path, from: &str, to: &str) -> Result<Vec<(char, String)>, String> {
    let raw = git::out_bytes(
        repo,
        &["diff", "--name-status", "-z", "--no-renames", from, to],
    )
    .map_err(|e| format!("git failed ({})", e.class))?;
    let mut out = Vec::new();
    let mut parts = raw.split(|b| *b == 0).filter(|p| !p.is_empty());
    while let Some(st) = parts.next() {
        let Some(p) = parts.next() else { break };
        let status = String::from_utf8_lossy(st).chars().next().unwrap_or('M');
        out.push((status, String::from_utf8_lossy(p).to_string()));
    }
    Ok(out)
}

pub fn save_from_here(f: &FromHere) -> Result<(), String> {
    let p = from_here_path(&f.ticket);
    if let Some(d) = p.parent() {
        home::private_dir(d).map_err(|e| e.to_string())?;
    }
    home::write_private(&p, &serde_json::to_vec_pretty(f).unwrap_or_default())
        .map_err(|e| e.to_string())
}

pub fn load_from_here(ticket: &str) -> Option<FromHere> {
    serde_json::from_slice(&std::fs::read(from_here_path(ticket)).ok()?).ok()
}

/// A snapshot waits at most a day for its round.
const FROM_HERE_SECS: i64 = 24 * 3600;

/// Puts the person's snapshot for `ticket` into the round's copy, as one
/// commit on top of the round's start: each file they changed, as they
/// have it, and each they deleted, gone. Used once, then forgotten.
/// Answers the number of files, or `None` when nothing waited.
pub fn apply_from_here(ticket: &str, worktree: &Path) -> Option<usize> {
    let f = load_from_here(ticket)?;
    home::remove(&from_here_path(ticket));
    let fresh = chrono::DateTime::parse_from_rfc3339(&f.at)
        .map(|t| chrono::Utc::now().timestamp() - t.timestamp() < FROM_HERE_SECS)
        .unwrap_or(false);
    if !fresh {
        return None;
    }
    let clone = Path::new(&f.clone);
    let files = changed_files(clone, &f.base, &f.snapshot).ok()?;
    for (status, p) in &files {
        let Some(rel) = runner_api::paths::normal(p) else {
            continue;
        };
        let dest = worktree.join(&rel);
        if *status == 'D' {
            let _ = std::fs::remove_file(&dest);
            continue;
        }
        let Ok(bytes) = git::blob(clone, &f.snapshot, p) else {
            continue;
        };
        if let Some(d) = dest.parent() {
            let _ = std::fs::create_dir_all(d);
        }
        let _ = std::fs::write(&dest, bytes);
    }
    let _ = git::commit_all(
        worktree,
        &format!("{ticket}: start from my current work on {}", f.branch),
    );
    log::event("from_here_applied", &[("ticket", ticket)]);
    Some(files.len())
}

// ── The commands ───────────────────────────────────────────────────────

fn api() -> Result<(Api, String), i32> {
    let cfg = home::Config::load();
    if !cfg.enrolled() {
        eprintln!(
            "{}",
            cfg.not_connected("This machine isn't set up for CoderHelm. Run: coderhelm setup")
        );
        return Err(1);
    }
    match Api::new(&cfg) {
        Ok(a) => Ok((a, cfg.device_id.clone())),
        Err(e) => {
            eprintln!("{e}");
            Err(1)
        }
    }
}

/// The run a ticket key or run id names on this machine, else the key as
/// given (a run id from the run page).
fn run_of(key: &str) -> String {
    crate::runs::find(&crate::runs::list(), key)
        .map(|e| e.run_id)
        .unwrap_or_else(|| key.trim().to_string())
}

/// `coderhelm takeover <ticket|run>`.
pub fn cmd_takeover(args: &[String]) -> i32 {
    let Some(key) = args.first().filter(|a| !a.starts_with('-')) else {
        eprintln!("Which run? coderhelm takeover SHOP-412");
        return 1;
    };
    let (api, dev) = match api() {
        Ok(x) => x,
        Err(c) => return c,
    };
    let run_id = run_of(key);
    let id: String = run_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        .collect();
    let a: runner_api::handed::TakeoverAnswer = match api.call(
        &dev,
        &format!("/api/runner/runs/{id}/takeover"),
        &serde_json::json!({}),
    ) {
        Ok(a) => a,
        Err(ApiError::Refused { body, .. }) => {
            eprintln!("{}", body.message);
            return 1;
        }
        Err(e) => {
            eprintln!("CoderHelm couldn't be reached ({}). Try again.", e.code());
            return 1;
        }
    };
    println!("{}", a.message);
    if a.copy_on.is_empty() {
        if !a.branch.is_empty() {
            println!(
                "Nothing was running here, so there is no copy. Its branch is {}.",
                a.branch
            );
        }
        return 0;
    }
    // The daemon stops the round and keeps the copy at its next heartbeat.
    println!("Waiting for the round here to stop and keep its copy...");
    let until = std::time::Instant::now() + std::time::Duration::from_secs(120);
    while std::time::Instant::now() < until {
        if let Some(h) = load(&a.run_id) {
            println!("{}", words(&h));
            return 0;
        }
        std::thread::sleep(std::time::Duration::from_secs(2));
    }
    println!(
        "The copy is kept on {} when its round stops. coderhelm giveback {} lists it later.",
        a.copy_on, a.ticket
    );
    0
}

/// `coderhelm giveback <ticket|run> [--yes]`.
pub fn cmd_giveback(args: &[String]) -> i32 {
    let Some(key) = args.first().filter(|a| !a.starts_with('-')) else {
        let all = all();
        if all.is_empty() {
            println!("No run is taken over on this machine.");
        }
        for h in all {
            println!("{}  {}  {}", h.ticket, h.repo, h.worktree);
        }
        return 0;
    };
    let Some(h) = find(key) else {
        eprintln!("No copy of {key} on this machine. coderhelm giveback lists them.");
        return 1;
    };
    let commits = git::commits_since(Path::new(&h.worktree), &h.base_sha)
        .map(|c| c.len())
        .unwrap_or(0);
    let loose = uncommitted(&h);
    println!(
        "{}: {commits} commit(s) and {loose} uncommitted file(s) in {} go back to CoderHelm, which goes on from them. The copy is then removed.",
        h.ticket, h.worktree
    );
    if crate::cli::interactive(args)
        && !crate::cli::ask("Give it back? [y/N] ").eq_ignore_ascii_case("y")
    {
        println!("Nothing was sent.");
        return 1;
    }
    let (api, dev) = match api() {
        Ok(x) => x,
        Err(c) => return c,
    };
    match give_back(&api, &dev, &h) {
        Ok(m) => {
            println!("{m}");
            0
        }
        Err(e) => {
            eprintln!("{e}");
            1
        }
    }
}

/// `coderhelm start <ticket> --from-here`: the snapshot, after a yes.
pub fn cmd_from_here(ticket: &str, here: &Path, ask: bool) -> i32 {
    let f = match snapshot_here(here, ticket) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("{e}");
            return 1;
        }
    };
    let loose = git::out(Path::new(&f.clone), &["status", "--porcelain"])
        .map(|s| s.lines().filter(|l| !l.trim().is_empty()).count())
        .unwrap_or(0);
    println!(
        "{} starts from your work in {} on branch {}: {} changed file(s) from its base, {loose} of them uncommitted. Your branch and files stay as they are.",
        f.ticket, f.clone, f.branch, f.files
    );
    if ask && !crate::cli::ask("Start from here? [y/N] ").eq_ignore_ascii_case("y") {
        println!("Nothing changed.");
        return 1;
    }
    if let Err(e) = save_from_here(&f) {
        eprintln!("The snapshot wasn't kept: {e}");
        return 1;
    }
    println!(
        "Kept. It applies when {} next starts on this machine (within a day).",
        f.ticket
    );
    0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_give_back_holding_a_local_value_is_never_sent() {
        let _h = home::testenv::home("handsec");
        home::ensure().unwrap();
        let wt = home::root().join("copy");
        let base = repo(&wt);
        std::fs::write(wt.join(".gitignore"), ".env.local\n").unwrap();
        // Brought along by the person's setup.
        std::fs::write(
            wt.join(".env.local"),
            "PAYMENTS_TOKEN=fernway-violet-4271\n",
        )
        .unwrap();
        let h = Handed {
            run_id: "run_79".into(),
            ticket: "SHOP-414".into(),
            repo: "larkspur/checkout".into(),
            round: 1,
            base_sha: base,
            worktree: wt.to_string_lossy().into(),
            branch: "coderhelm/run_79".into(),
            session_id: String::new(),
            session_kept: false,
            resume: String::new(),
            at: String::new(),
        };
        std::fs::write(wt.join("total.ts"), "export const total = 3;\n").unwrap();
        let clean = post_for(&h, HandedKind::GiveBack, "SHOP-414: my changes").unwrap();
        assert_eq!(local_value_in(&wt, &h.run_id, &clean), None);
        std::fs::write(
            wt.join("total.ts"),
            "export const total = 3;\nexport const t = 'fernway-violet-4271';\n",
        )
        .unwrap();
        let p = post_for(&h, HandedKind::GiveBack, "SHOP-414: my changes").unwrap();
        let w = local_value_in(&wt, &h.run_id, &p).expect("the value is found");
        assert!(w.contains("total.ts") && w.contains("line 2"), "{w}");
        assert!(!w.contains("fernway"));
    }

    fn repo(at: &Path) -> String {
        std::fs::create_dir_all(at).unwrap();
        git::out(at, &["init", "-q", "-b", "main"]).unwrap();
        git::out(at, &["config", "user.email", "priya@larkspur.example"]).unwrap();
        git::out(at, &["config", "user.name", "Priya Raman"]).unwrap();
        std::fs::write(at.join("total.ts"), "export const total = 1;\n").unwrap();
        std::fs::write(at.join("old.ts"), "old\n").unwrap();
        git::commit_all(at, "base").unwrap();
        git::out(at, &["rev-parse", "HEAD"]).unwrap().trim().into()
    }

    #[test]
    fn a_takeover_keeps_the_copy_and_the_conversation() {
        let _h = home::testenv::home("handkeep");
        home::ensure().unwrap();
        let origin = home::root().join("origin");
        let base = repo(&origin);
        let wt = home::work_dir().join("run_77");
        git::add_worktree(&origin, &wt, "coderhelm/run_77", &base).unwrap();
        std::fs::write(wt.join("total.ts"), "export const total = 2;\n").unwrap();
        // Claude's saved conversation, as Claude Code keeps it.
        let sid = "0b7c5e2a-1d3f-4a6b-9c8d-2e4f6a8b0c1d";
        let proj = home::claude_dir()
            .join("projects")
            .join("-Users-priya--coderhelm-work-run-77");
        std::fs::create_dir_all(&proj).unwrap();
        std::fs::write(proj.join(format!("{sid}.jsonl")), "{}\n").unwrap();
        let mine = home::root().join("my-claude");
        std::env::set_var("CLAUDE_CONFIG_DIR", &mine);

        let h = keep(
            "run_77",
            "SHOP-412",
            "larkspur/checkout",
            1,
            &base,
            &wt,
            sid,
            true,
        );
        std::env::remove_var("CLAUDE_CONFIG_DIR");

        assert!(wt.join("total.ts").is_file(), "the copy stays");
        assert_eq!(uncommitted(&h), 0, "the work so far is committed");
        assert_eq!(git::commits_since(&wt, &base).unwrap().len(), 1);
        assert!(h.session_kept);
        // The conversation is in the person's own folder, under the same
        // project name, and the command resumes it plainly.
        assert!(mine
            .join("projects/-Users-priya--coderhelm-work-run-77")
            .join(format!("{sid}.jsonl"))
            .is_file());
        assert_eq!(
            h.resume,
            format!("cd '{}' && claude --resume {sid}", wt.display())
        );
        assert_eq!(find("shop-412").unwrap().run_id, "run_77");
        assert!(words(&h).contains("coderhelm giveback SHOP-412"));

        // A team that keeps no sessions: the copy, and a fresh start.
        let h2 = keep(
            "run_78",
            "SHOP-413",
            "larkspur/checkout",
            1,
            &base,
            &wt,
            "",
            false,
        );
        assert!(!h2.session_kept);
        assert!(h2.resume.ends_with("&& claude"));
        assert!(words(&h2).contains("starts fresh"));
    }

    #[test]
    fn a_give_back_carries_commits_and_uncommitted_edits() {
        let _h = home::testenv::home("handback");
        home::ensure().unwrap();
        let origin = home::root().join("origin");
        let base = repo(&origin);
        let wt = home::work_dir().join("run_9");
        git::add_worktree(&origin, &wt, "coderhelm/run_9", &base).unwrap();
        let h = Handed {
            run_id: "run_9".into(),
            ticket: "SHOP-9".into(),
            repo: "larkspur/checkout".into(),
            round: 2,
            base_sha: base.clone(),
            worktree: wt.to_string_lossy().into(),
            ..Default::default()
        };
        // The person commits one change and leaves another uncommitted.
        std::fs::write(wt.join("total.ts"), "export const total = 3;\n").unwrap();
        git::commit_all(&wt, "Fix the rounding").unwrap();
        std::fs::write(wt.join("note.md"), "checked by hand\n").unwrap();
        std::fs::remove_file(wt.join("old.ts")).unwrap();
        assert_eq!(uncommitted(&h), 2);

        let p = post_for(&h, HandedKind::GiveBack, "SHOP-9: my changes").unwrap();
        assert_eq!(p.kind, HandedKind::GiveBack);
        assert_eq!(p.round, 2);
        assert_eq!(p.base_sha, base);
        assert_eq!(p.commits.len(), 2);
        let all: Vec<&str> = p
            .commits
            .iter()
            .flat_map(|c| c.files.iter().map(|f| f.path.as_str()))
            .collect();
        assert!(all.contains(&"total.ts") && all.contains(&"note.md") && all.contains(&"old.ts"));
        assert_eq!(p.diff_hash, runner_api::upload::diff_hash(&p.commits));
        assert_eq!(uncommitted(&h), 0);
    }

    #[test]
    fn continue_from_my_work_carries_the_snapshot_into_the_round() {
        let _h = home::testenv::home("fromhere");
        home::ensure().unwrap();
        let origin = home::root().join("origin");
        let base = repo(&origin);
        // The person's clone, with origin/main, a branch and loose edits.
        let mine = home::root().join("mine");
        // The person's own clone, made by their own git.
        let ok = Command::new("git")
            .args(["clone", "-q"])
            .arg(&origin)
            .arg(&mine)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .status()
            .unwrap()
            .success();
        assert!(ok);
        git::out(&mine, &["config", "user.email", "priya@larkspur.example"]).unwrap();
        git::out(&mine, &["config", "user.name", "Priya Raman"]).unwrap();
        git::out(&mine, &["checkout", "-q", "-b", "priya/total"]).unwrap();
        std::fs::write(mine.join("total.ts"), "export const total = 5;\n").unwrap();
        git::commit_all(&mine, "wip").unwrap();
        std::fs::write(mine.join("helper.ts"), "export {};\n").unwrap();
        std::fs::remove_file(mine.join("old.ts")).unwrap();
        let status = git::out(&mine, &["status", "--porcelain"]).unwrap();

        let f = snapshot_here(&mine, "shop-5").unwrap();
        assert_eq!(f.branch, "priya/total");
        assert_eq!(f.files, 3);
        assert_eq!(f.base, base);
        assert_eq!(git::out(&mine, &["status", "--porcelain"]).unwrap(), status);
        save_from_here(&f).unwrap();

        let wt = home::work_dir().join("run_5");
        git::add_worktree(&origin, &wt, "coderhelm/run_5", &base).unwrap();
        assert_eq!(apply_from_here("SHOP-5", &wt), Some(3));
        assert_eq!(
            std::fs::read_to_string(wt.join("total.ts")).unwrap(),
            "export const total = 5;\n"
        );
        assert!(wt.join("helper.ts").is_file());
        assert!(!wt.join("old.ts").exists());
        assert_eq!(git::commits_since(&wt, &base).unwrap().len(), 1);
        // Used once.
        assert_eq!(apply_from_here("SHOP-5", &wt), None);
    }
}
