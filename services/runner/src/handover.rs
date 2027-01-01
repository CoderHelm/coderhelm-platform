//! Handing a run between CoderHelm and the person on this machine, both
//! ways (`runner_api::handed`).
//!
//! - **Take over** (`coderhelm takeover`, the run page, or
//!   `/coderhelm:takeover`): the round that was working stops, its work so
//!   far is committed in the run's copy, and the copy stays on this
//!   machine for the person ([`keep`]), with Claude's conversation when
//!   the team keeps sessions. Claude opens in it in the terminal that
//!   asked (`crate::take_session`). The work is also sent to CoderHelm
//!   ([`HandedKind::Copy`]) so the run page and the cloud have it.
//! - **Give it back** (leaving Claude, `coderhelm giveback`, or the run
//!   page): what the person changed in the copy, committed or not, goes on
//!   the run's branch and the run goes on from there (`crate::give`).
//! - **Continue from my current work** (`coderhelm start <ticket>
//!   --from-here`): a snapshot of the person's branch and uncommitted
//!   changes ([`crate::git::snapshot_commit`], which never touches their
//!   branch, index or files) becomes the start of the ticket's next round
//!   on this machine ([`apply_from_here`]).

use std::path::{Path, PathBuf};

use runner_api::handed::{
    HandedAnswer, HandedKind, HandedPost, TakeoverAnswer, TakeoverPost, TakeoverStatus,
};
use serde::{Deserialize, Serialize};

use crate::api::{Api, ApiError};
use crate::git::GitError;
use crate::{git, home, log, notify, upload};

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
    /// CoderHelm took the work back. The copy stays for a few days all the
    /// same (`crate::give::sweep`).
    #[serde(default)]
    pub given: bool,
    /// Who took it over: the person's and the team's id.
    #[serde(default)]
    pub person_id: String,
    #[serde(default)]
    pub team_id: String,
    /// The branch the work goes on when it is given back, as the server
    /// named it. Empty: it didn't, and changes stay with the person.
    #[serde(default)]
    pub push_to: String,
    /// The copy's commit when the person got it: what comes after is theirs.
    #[serde(default)]
    pub tip: String,
    /// The person's local files the setup put in the copy: they never leave.
    #[serde(default)]
    pub brought: Vec<String>,
    /// What a repository the run made in the copy left out of the change.
    #[serde(default)]
    pub left_out: Vec<String>,
    /// Claude was opened in the copy.
    #[serde(default)]
    pub opened: bool,
    /// The copy's own commit the branch holds, once it was read back there.
    /// Never one of somebody else's on top of it.
    #[serde(default)]
    pub sent: String,
    /// The server says the run isn't the person's any more (it went on
    /// somewhere else, or ended), in its own word. The copy stays.
    #[serde(default)]
    pub over: String,
    /// Which takeover the copy is of, as the server named it when the copy
    /// was kept (`TakeoverStatus::taken_at`). Never written down later: by
    /// then it may be another one. Empty: not known.
    #[serde(default)]
    pub taken_at: String,
    /// What is nowhere but in this copy, once that kept it past its time.
    #[serde(default)]
    pub held: String,
    /// Whether the copy was made from the run's branch; `false` for one a
    /// round worked in. `None`: an older runner didn't write it down.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_branch: Option<bool>,
    /// The run had no plan yet when it was taken over.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub planning: bool,
    /// What CoderHelm asked when it was given back, once the person was
    /// shown that: giving it back again answers it.
    #[serde(default)]
    pub question: String,
    /// When it was given back.
    #[serde(default)]
    pub given_at: String,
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

/// The record of the copy in `folder`, a name in the work folder. The first
/// copy of a run is in a folder with the run's id ([`folder_for`]).
pub fn path(folder: &str) -> PathBuf {
    let name: String = folder
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        .take(200)
        .collect();
    dir().join(format!("{name}.json"))
}

/// The folder in the work folder a copy is, or is in.
pub(crate) fn folder_of(copy: &Path) -> Option<String> {
    let mut inside = copy.strip_prefix(home::work_dir()).ok()?.components();
    Some(inside.next()?.as_os_str().to_string_lossy().to_string())
}

fn record_of(h: &Handed) -> PathBuf {
    // A copy whose home folder has since moved keeps the name it had.
    let folder = folder_of(Path::new(&h.worktree)).unwrap_or_else(|| h.run_id.clone());
    path(&folder)
}

pub fn save(h: &Handed) {
    let _ = home::private_dir(&dir());
    if let Ok(b) = serde_json::to_vec_pretty(h) {
        let _ = home::write_private(&record_of(h), &b);
    }
}

/// The same copy's record as it is on disk now, whatever others the run has.
pub fn again(h: &Handed) -> Option<Handed> {
    let now: Handed = serde_json::from_slice(&std::fs::read(record_of(h)).ok()?).ok()?;
    (now.run_id == h.run_id && now.worktree == h.worktree).then_some(now)
}

/// The run's newest copy here.
pub fn load(run_id: &str) -> Option<Handed> {
    all().into_iter().find(|h| h.run_id == run_id)
}

/// The run's copy that is with the person now.
pub fn mine(run_id: &str) -> Option<Handed> {
    waiting().into_iter().find(|h| h.run_id == run_id)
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
    // A copy that is still there comes before one somebody moved away.
    v.sort_by_key(|h| std::cmp::Reverse((Path::new(&h.worktree).is_dir(), h.at.clone())));
    v
}

/// The copies of runs that are with the person now.
pub fn waiting() -> Vec<Handed> {
    all()
        .into_iter()
        .filter(|h| !h.given && h.over.is_empty())
        .collect()
}

// ── A copy the person took over is theirs ──────────────────────────────

/// The folder a new round of `run_id` works in: the run's id, or beside it
/// when a person took over an earlier round's copy. That one never moves (an
/// editor, a terminal or Claude is open in it), and its name is never used
/// again while its record is there. Beside it too when an earlier round's work
/// in there can't be kept anywhere else (`kept::let_go`). `None`: the records
/// can't be looked at.
pub fn folder_for(run_id: &str) -> Option<String> {
    let work = home::work_dir();
    names(run_id).find(|f| !recorded(f) && crate::kept::let_go(&work.join(f)))
}

/// Whether nothing of `run_id` is on this machine: no copy of anybody's, no
/// folder, no record, and no round that works or left something to send. What
/// can't be looked at counts as something, the work folder itself too.
pub fn none_on_disk(run_id: &str) -> bool {
    let work = home::work_dir();
    let gone = |p: PathBuf| matches!(std::fs::symlink_metadata(p), Err(e) if e.kind() == std::io::ErrorKind::NotFound);
    std::fs::read_dir(&work).is_ok()
        && !crate::window::round_here(run_id)
        && names(run_id).all(|f| !recorded(&f) && gone(work.join(f)))
}

/// A name for a copy made now for a person: no record has it, and no folder.
/// What is in a folder already may be nowhere else.
pub fn free_folder(run_id: &str) -> Option<String> {
    let work = home::work_dir();
    let free = |f: &String| {
        !recorded(f)
            && matches!(std::fs::symlink_metadata(work.join(f)),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound)
    };
    names(run_id).find(free)
}

fn names(run_id: &str) -> impl Iterator<Item = String> + '_ {
    std::iter::once(run_id.to_string()).chain((2..100).map(move |n| format!("{run_id}.{n}")))
}

/// A copy a round left here without saying whose it is: kept to be sent when
/// the network is back, or because its change held a secret.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Left {
    pub worktree: PathBuf,
    pub base: String,
    pub round: u32,
}

/// What a round of `run_id` in `repo` left here, newest first. Only to be
/// asked for while no round of it works here.
pub fn left_behind(run_id: &str, repo: &str) -> Vec<Left> {
    let journal = std::fs::read(crate::run::journal_path(run_id))
        .ok()
        .and_then(|b| serde_json::from_slice::<crate::run::Journal>(&b).ok());
    let mut found = Vec::new();
    for f in names(run_id).filter(|f| !recorded(f)) {
        let root = home::work_dir().join(f);
        if !root.is_dir() {
            continue;
        }
        let own = journal.as_ref().filter(|j| {
            let wt = Path::new(&j.worktree);
            wt.starts_with(&root) && wt.is_dir() && !j.base_sha.is_empty()
        });
        if let Some(j) = own {
            found.push(Left {
                worktree: PathBuf::from(&j.worktree),
                base: j.base_sha.clone(),
                round: j.round,
            });
            continue;
        }
        let of_repo = crate::copies::under(std::slice::from_ref(&root))
            .into_iter()
            .map(|(_, c)| c)
            .find(|c| {
                let clone = c.common.parent();
                !c.base.is_empty() && clone.is_some_and(|d| crate::project::clone_ok(d, repo))
            });
        found.extend(of_repo.map(|c| Left {
            worktree: c.worktree,
            base: c.base,
            round: 0,
        }));
    }
    found.reverse();
    found
}

/// Makes what a round left the person's: committed, written down, and no
/// round's to send or remove any more. `now`: the round the run is in. A copy
/// of another one, or of one nobody knows, doesn't say how it was made.
pub fn adopt(run_id: &str, ticket: &str, repo: &str, left: &Left, now: u32) -> Handed {
    let h = keep_made(
        (left.round == now && now != 0).then_some(false),
        run_id,
        ticket,
        repo,
        left.round,
        &left.base,
        &left.worktree,
        "",
        false,
    );
    forget_round(run_id);
    h
}

/// `over` of a copy the run went on without.
const EARLIER: &str = "earlier";

/// Writes down a copy the run went on without: the person's, so nothing
/// removes it, sends it or works in it, and never the one they work in.
pub fn set_aside(run_id: &str, ticket: &str, repo: &str, left: &Left) {
    let h = made(
        None,
        run_id,
        ticket,
        repo,
        left.round,
        &left.base,
        &left.worktree,
        "",
        false,
    );
    save(&Handed {
        over: EARLIER.into(),
        ..h
    });
    say_aside(run_id, &left.worktree);
}

/// Puts `h` aside: another machine of the person's keeps the copy the run
/// goes on from. It stays as it is and is never sent for the run.
pub(crate) fn put_aside(h: &Handed) {
    save(&Handed {
        over: EARLIER.into(),
        ..h.clone()
    });
    say_aside(&h.run_id, Path::new(&h.worktree));
}

fn say_aside(run_id: &str, copy: &Path) {
    crate::runlog::write(
        run_id,
        "kept",
        &format!(
            "Its copy stays at {}: the run went on without it. Remove the folder when you don't need it.",
            copy.display()
        ),
    );
    log::event("set_aside", &[("run", run_id)]);
}

/// Whether the run went on without this copy.
pub fn aside(h: &Handed) -> bool {
    !h.given && h.over == EARLIER
}

/// A new round of the run begins here, so the run isn't with the person: the
/// copies they had of it stay theirs, aside, and are never sent for it.
pub fn went_on(run_id: &str) {
    for mut h in all() {
        if h.run_id == run_id && !h.given && (h.over.is_empty() || h.over == ENDED) {
            h.over = EARLIER.into();
            save(&h);
            say_aside(run_id, Path::new(&h.worktree));
        }
    }
}

/// Nothing of the run's last round waits to be sent any more.
pub fn forget_round(run_id: &str) {
    home::remove(&home::runs_state_dir().join(run_id));
    home::remove_run_files(run_id);
}

/// The run a folder in the work folder belongs to ([`folder_for`]).
pub fn run_in(folder: &str) -> &str {
    match folder.rsplit_once('.') {
        Some((run, n)) if !run.is_empty() && n.parse::<u32>().is_ok() => run,
        _ => folder,
    }
}

/// Whether `folder` has a record, readable or not. One that can't be looked
/// at counts.
fn recorded(folder: &str) -> bool {
    !matches!(std::fs::symlink_metadata(path(folder)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound)
}

/// The copies people took over on this machine: the folders with a record,
/// whatever it says.
pub fn copies() -> Vec<PathBuf> {
    let work = home::work_dir();
    match std::fs::read_dir(&work) {
        Ok(rd) => rd
            .flatten()
            .filter(|e| recorded(&e.file_name().to_string_lossy()))
            .map(|e| e.path())
            .collect(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        // A folder that can't be listed is taken to hold one.
        Err(_) => vec![work],
    }
}

/// Everything a copy somebody took over needs: the copies, their records,
/// and the clones CoderHelm made that hold the copies' commits. Nothing the
/// runner does by itself removes any of it: some of a person's work may be
/// nowhere else.
pub fn spared() -> Vec<PathBuf> {
    let mut v = copies();
    if v.is_empty() {
        return v;
    }
    let known = crate::copies::under(&v);
    let repos = home::repos_dir();
    let placed = |p: &PathBuf| known.iter().any(|(_, c)| c.worktree.starts_with(p));
    if v.iter().all(placed) {
        // Git may write the folder down by its real name. A clone outside
        // it is the person's own.
        let real = repos.canonicalize().unwrap_or_else(|_| repos.clone());
        for clone in known.iter().filter_map(|(_, c)| c.common.parent()) {
            let ours = clone
                .strip_prefix(&real)
                .or_else(|_| clone.strip_prefix(&repos));
            v.extend(ours.ok().map(|c| repos.join(c)));
        }
    } else {
        // Which clone is under one of them isn't known: none goes.
        v.push(repos);
    }
    v.extend(known.into_iter().map(|(file, _)| file));
    v.push(dir());
    v
}

/// Whether removing `p` would take a copy somebody took over with it.
pub fn keeps(p: &Path) -> bool {
    copies()
        .iter()
        .any(|k| p.starts_with(k) || k.starts_with(p))
}

/// The copies somebody other than `person` on `team` took over, or that no
/// longer say who did.
pub fn of_others(person: &str, team: &str) -> Vec<PathBuf> {
    let theirs = |h: &Handed| !person.is_empty() && h.person_id == person && h.team_id == team;
    let mine: Vec<Handed> = all().into_iter().filter(theirs).collect();
    copies()
        .into_iter()
        .filter(|p| !mine.iter().any(|h| Path::new(&h.worktree).starts_with(p)))
        .collect()
}

/// Removes a copy its person gave back, with the same run's copies of other
/// repositories beside it, then its record: while the record is there no new
/// round takes the folder. Whatever else is in the folder stays, and the
/// record with it.
pub(crate) fn drop_copy(h: &Handed) {
    let Some(folder) = folder_of(Path::new(&h.worktree)) else {
        return;
    };
    let root = home::work_dir().join(folder);
    for (file, c) in crate::copies::under(std::slice::from_ref(&root)) {
        let wt = c.worktree.to_string_lossy();
        let _ = git::out(&c.common, &["worktree", "remove", "--force", &wt]);
        home::remove_now(&c.worktree);
        crate::copies::drop_entry(&c.common, &c.worktree);
        home::remove_now(&file);
        // The folders it was in, once nothing is left in them.
        for d in c.worktree.ancestors().skip(1) {
            if !d.starts_with(&root) {
                break;
            }
            home::remove_now(&d.join(FINDER));
            if std::fs::remove_dir(d).is_err() {
                break;
            }
        }
    }
    if root.exists() {
        save(&Handed {
            given: true,
            ..h.clone()
        });
    } else {
        home::remove_now(&record_of(h));
    }
}

/// What the Finder leaves in a folder somebody looked at.
const FINDER: &str = ".DS_Store";

/// The folder in the work folder a copy is, or is in, as a path.
pub fn folder_root(copy: &Path) -> Option<PathBuf> {
    folder_of(copy).map(|f| home::work_dir().join(f))
}

/// Changes beside `h`'s own copy: in the same run's copy of another
/// repository, or loose in the run's folder. So says what can't be read.
pub fn others_changed(h: &Handed) -> bool {
    let wt = Path::new(&h.worktree);
    let Some(root) = folder_root(wt) else {
        return true;
    };
    let mut copies = vec![wt.to_path_buf()];
    for (_, c) in crate::copies::under(std::slice::from_ref(&root)) {
        if c.worktree == wt {
            continue;
        }
        let new = git::commits_since(&c.worktree, &c.base);
        if c.base.is_empty() || git::uncommitted(&c.worktree) || !new.is_ok_and(|n| n.is_empty()) {
            return true;
        }
        copies.push(c.worktree);
    }
    loose(&root, &copies)
}

/// Whether `dir` holds anything that is in none of `copies`.
fn loose(dir: &Path, copies: &[PathBuf]) -> bool {
    if copies.iter().any(|c| c == dir) {
        return false;
    }
    let Ok(rd) = std::fs::read_dir(dir) else {
        return true;
    };
    rd.flatten().any(|e| {
        let p = e.path();
        let above = copies.iter().any(|c| c.starts_with(&p));
        e.file_name() != FINDER && (!above || loose(&p, copies))
    })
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

/// [`keep_made`] for the copy a round worked in.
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
    keep_made(
        Some(false),
        run_id,
        ticket,
        repo,
        round,
        base_sha,
        worktree,
        session_id,
        sessions_kept,
    )
}

/// What a takeover keeps: the work so far committed in the copy, the copy
/// and the conversation left in place, the record saved, and the copy's
/// resume command. Nothing is deleted. `from_branch`: how the copy was made
/// ([`Handed::from_branch`]).
#[allow(clippy::too_many_arguments)]
pub fn keep_made(
    from_branch: Option<bool>,
    run_id: &str,
    ticket: &str,
    repo: &str,
    round: u32,
    base_sha: &str,
    worktree: &Path,
    session_id: &str,
    sessions_kept: bool,
) -> Handed {
    let h = made(
        from_branch,
        run_id,
        ticket,
        repo,
        round,
        base_sha,
        worktree,
        session_id,
        sessions_kept,
    );
    save(&h);
    log::event(
        "handed_over",
        &[
            ("run", run_id),
            ("session", if h.session_kept { "kept" } else { "none" }),
        ],
    );
    h
}

/// The record of a copy that is the person's from here on: committed, and
/// clean of what a session may have put in it. Not written down yet.
#[allow(clippy::too_many_arguments)]
fn made(
    from_branch: Option<bool>,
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
    // From here on the person's own git and editor look into the copy. What a
    // repository made in it leaves out is written down while it still says so.
    let nested = crate::copies::nested(worktree);
    let _ = nested.and_then(|n| crate::nested::taken_in(worktree, &n));
    crate::copies::drop_nested(worktree);
    crate::copies::put_back_link(worktree);
    let kept = sessions_kept && session_file(&home::claude_dir(), session_id).is_some();
    let copied = kept && copy_session(session_id, &person_claude_dir()).is_some();
    let cfg = home::Config::load();
    Handed {
        run_id: run_id.to_string(),
        ticket: ticket.to_string(),
        repo: repo.to_string(),
        round,
        base_sha: base_sha.to_string(),
        worktree: worktree.to_string_lossy().into(),
        branch: format!(
            "coderhelm/{}",
            folder_of(worktree).as_deref().unwrap_or(run_id)
        ),
        session_id: session_id.to_string(),
        session_kept: kept,
        person_id: cfg.person_id,
        team_id: cfg.team_id,
        tip: git::out(worktree, &["rev-parse", "HEAD"])
            .map(|s| s.trim().to_string())
            .unwrap_or_default(),
        brought: crate::project::brought_of(run_id),
        left_out: crate::copies::of(worktree)
            .map(|c| c.left_out)
            .unwrap_or_default(),
        resume: resume_command(worktree, session_id, copied, kept),
        at: chrono::Utc::now().to_rfc3339(),
        from_branch,
        ..Default::default()
    }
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
    let failed = |e: GitError| format!("git failed ({})", e.class);
    git::commit_all(wt, message).map_err(failed)?;
    let tip = git::out(wt, &["rev-parse", "HEAD"]).map_err(failed)?;
    let tip = tip.trim().to_string();
    let commits = upload::commits_to(wt, &h.base_sha, &tip).map_err(failed)?;
    let p = HandedPost {
        kind,
        round: h.round,
        base_sha: h.base_sha.clone(),
        diff_hash: runner_api::upload::diff_hash(&commits),
        commits,
        pushed: None,
        note: String::new(),
        answers: None,
        from_branch: h.from_branch,
    };
    Ok(p)
}

/// Where the post would carry a value from the copy's own local files
/// (the `.env` and config files the person's setup brought, read again
/// here), if it would: the file and line, never the value. Such a post is
/// never sent (`crate::secrets`).
pub fn local_value_in(copy: &Path, run_id: &str, p: &HandedPost) -> Option<String> {
    let _held = crate::secrets::Held::new(run_id, crate::secrets::collect(copy, &[]));
    crate::secrets::upload_hit(&p.commits).map(|h| h.said())
}

/// The run's address for the runner on the server.
pub fn path_of(run_id: &str, what: &str) -> String {
    let id: String = run_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        .collect();
    format!("/api/runner/runs/{id}/{what}")
}

/// Takes the run over. For the person who has it already it changes
/// nothing (an older server refuses it then). `keeps_copy`: one is made here
/// when no other machine keeps one. `from_branch`: from the run's branch, as
/// far as it can be told.
pub fn take(
    api: &Api,
    dev: &str,
    run_id: &str,
    keeps_copy: bool,
    from_branch: Option<bool>,
) -> Result<TakeoverAnswer, ApiError> {
    let r: Result<TakeoverAnswer, ApiError> = api.call(
        dev,
        &path_of(run_id, "takeover"),
        &TakeoverPost {
            keeps_copy,
            from_branch,
        },
    );
    // Its words go on a terminal.
    r.map(|mut a| {
        for s in [&mut a.ticket, &mut a.repo, &mut a.message, &mut a.copy_on] {
            *s = crate::style::clean(s);
        }
        a
    })
}

/// Whose the run is now. Asking changes nothing. `None`: this server can't
/// say.
pub fn whose(api: &Api, dev: &str, run_id: &str) -> Result<Option<TakeoverStatus>, ApiError> {
    match api.get(dev, &path_of(run_id, "takeover")) {
        Ok(s) => Ok(Some(s)),
        Err(ApiError::Refused {
            status: 404 | 405, ..
        })
        | Err(ApiError::Bad(404 | 405)) => Ok(None),
        Err(e) => Err(e),
    }
}

/// Writes down in `h` what the server says about whose it is, when it isn't
/// the person's any more, or is by a later takeover than this copy's: then
/// the run went on without it. Answers whether it is theirs.
pub fn note_whose(h: &mut Handed, s: &TakeoverStatus) -> bool {
    if s.whose == "yours" {
        let known = !h.taken_at.is_empty() && !s.taken_at.is_empty();
        let same = !known || h.taken_at == s.taken_at;
        if !same && !h.given && h.over != EARLIER {
            h.over = EARLIER.into();
            save(h);
            say_aside(&h.run_id, Path::new(&h.worktree));
        }
        return same;
    }
    if matches!(
        s.whose.as_str(),
        "given_back" | "someone_else" | "ended" | "not_taken"
    ) && !h.given
    {
        h.over.clone_from(&s.whose);
        save(h);
    }
    false
}

/// Asks about each run that is with the person here, so one that was merged,
/// closed or given back somewhere else doesn't wait here for ever.
/// `first`: the list just opened, so runs that had ended are asked about too.
pub fn refresh(first: bool) {
    let ended: Vec<String> = all()
        .into_iter()
        .filter(|h| first && h.over == ENDED)
        .map(|h| h.run_id)
        .collect();
    if waiting().is_empty() && ended.is_empty() {
        return;
    }
    let cfg = home::Config::load();
    let Ok(api) = Api::new(&cfg) else {
        return;
    };
    refresh_all(&api, &cfg.device_id, &ended);
}

/// [`refresh`] with `ended`, the ended runs to ask about. Stops at the first
/// question that doesn't reach CoderHelm: the others wouldn't either.
pub(crate) fn refresh_all(api: &Api, dev: &str, ended: &[String]) {
    if refresh_from(api, dev).is_err() {
        return;
    }
    for run_id in ended {
        if let Err(ApiError::Net(_)) = opened_again(api, dev, run_id) {
            return;
        }
    }
}

/// `over` of a copy whose run ended.
const ENDED: &str = "ended";

/// The run's copy that is with the person: also one whose run had ended and
/// was opened again ([`opened_again`]).
pub fn with_me(api: &Api, dev: &str, run_id: &str) -> Option<Handed> {
    mine(run_id).or_else(|| opened_again(api, dev, run_id).ok().flatten())
}

/// The copy of a run that had ended, when the server says the run is the
/// person's again by the same takeover. By another one, the run went on
/// without this copy, which stays aside; so it does when an older server
/// can't say which it is.
fn opened_again(api: &Api, dev: &str, run_id: &str) -> Result<Option<Handed>, ApiError> {
    let ended = all()
        .into_iter()
        .find(|h| h.run_id == run_id && h.over != EARLIER)
        .filter(|h| !h.given && h.over == ENDED && Path::new(&h.worktree).is_dir());
    let Some(mut h) = ended else {
        return Ok(None);
    };
    let Some(said) = whose(api, dev, run_id)? else {
        return Ok(None);
    };
    if !note_whose(&mut h, &said) || said.taken_at.is_empty() || h.taken_at.is_empty() {
        return Ok(None);
    }
    h.over.clear();
    save(&h);
    Ok(Some(h))
}

/// Writes down which takeover a copy that was kept just now is of. The
/// terminal that has the run was told it with its own takeover.
pub fn note_takeover(api: &Api, dev: &str, h: &Handed) {
    let Ok(Some(s)) = whose(api, dev, &h.run_id) else {
        return;
    };
    let Some(_seat) = crate::take_session::guard(&h.run_id) else {
        return;
    };
    if let Some(mut h) = again(h).filter(|h| s.whose == "yours" && h.taken_at.is_empty()) {
        h.taken_at = s.taken_at;
        save(&h);
    }
}

/// The runs a give-back on the run page can ask this machine about: those
/// with the person first, then every other it kept a copy of, so the page
/// hears why there is nothing to send. Not one a round `works` on or is
/// still stopping: its request waits until that round's copy is kept.
pub fn known_runs(works: impl Fn(&str) -> bool) -> Vec<String> {
    let mut v: Vec<String> = Vec::new();
    let others = all().into_iter().filter(|h| !works(&h.run_id));
    for h in waiting().into_iter().chain(others) {
        if !v.contains(&h.run_id) {
            v.push(h.run_id);
        }
    }
    v
}

/// Asks about the runs that are with the person. `Err`: CoderHelm can't be
/// reached, and the rest weren't asked about.
pub(crate) fn refresh_from(api: &Api, dev: &str) -> Result<(), ApiError> {
    for h in waiting() {
        // Asked without its seat: a key pressed meanwhile opens the run.
        let s = match whose(api, dev, &h.run_id) {
            Ok(Some(s)) => s,
            Err(e @ ApiError::Net(_)) => return Err(e),
            _ => continue,
        };
        // One that is open is asked about when it closes.
        let Some(_seat) = crate::take_session::guard(&h.run_id) else {
            continue;
        };
        // As it is now, not as it was before the question.
        if let Some(mut h) = self::mine(&h.run_id) {
            note_whose(&mut h, &s);
        }
    }
    Ok(())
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
    api.call(dev, &path_of(run_id, "handed"), p)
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

/// Forgets what was written down for Claude about the run.
pub fn forget_brief(h: &Handed) {
    home::remove(&crate::take_session::brief_of(&h.run_id));
}

/// The daemon's part of a give-back pressed on the run page: no question
/// (the page asked), and a notification with the result.
pub fn give_back_from_dashboard(api: &Api, dev: &str, run_id: &str) {
    // Claude is open for it: the window asks, and nothing is sent.
    if crate::window::give_back_waits(run_id) {
        return;
    }
    let (title, body) = give_back_asked(api, dev, run_id);
    let _ = notify::show(&title, &body, "");
}

/// Gives back what the page asked for; answers what to tell the person.
/// When it stays with them, the page hears why.
pub(crate) fn give_back_asked(api: &Api, dev: &str, run_id: &str) -> (String, String) {
    let found = with_me(api, dev, run_id);
    let of = found.clone().or_else(|| load(run_id));
    let ticket = of
        .as_ref()
        .map_or_else(|| "Your run".to_string(), |h| h.ticket.clone());
    let why = match (found, crate::take_session::guard(run_id)) {
        (None, _) => nothing_here(of.as_ref()).to_string(),
        (_, None) => {
            let why = "It is open in Claude. Leave Claude, then choose Give it back.";
            crate::window::back_failed(run_id, why, false);
            why.to_string()
        }
        (Some(mut h), Some(_seat)) => {
            let sent = crate::window::while_sending(run_id, || {
                crate::give::give(api, dev, &mut h, "", false, &|_| {})
            });
            match sent {
                Ok(m) => return (format!("{ticket} is back with CoderHelm"), m),
                Err(e) => {
                    // Something has to change first, there or in Claude.
                    let again = !e.closed && !e.who && e.ask.is_empty();
                    crate::window::back_failed(run_id, &e.why, again);
                    e.why
                }
            }
        }
    };
    // An older server doesn't know the word and changes nothing.
    let post = HandedPost {
        kind: HandedKind::Stays,
        round: 0,
        base_sha: String::new(),
        diff_hash: String::new(),
        commits: Vec::new(),
        pushed: None,
        note: why.clone(),
        answers: None,
        from_branch: None,
    };
    let r: Result<HandedAnswer, ApiError> = api.call(dev, &path_of(run_id, "handed"), &post);
    let code = r.err().map_or_else(|| "told".to_string(), |e| e.code());
    log::event("give_back_stays", &[("run", run_id), ("result", &code)]);
    (format!("{ticket} is still yours"), why)
}

/// Why a machine asked for a run has nothing of it to send. `h`: its newest
/// copy here.
fn nothing_here(h: Option<&Handed>) -> &'static str {
    match h {
        Some(h) if !Path::new(&h.worktree).is_dir() => {
            "Its copy isn't on this computer any more. Take the run over again to get one from its branch."
        }
        Some(h) if h.over == ENDED => {
            "CoderHelm couldn't say that the copy on this computer is still the one it needs. Try again in a minute, or take the run over again."
        }
        Some(h) if h.given => {
            "The copy on this computer was given back before. Take the run over again to go on with it here."
        }
        Some(_) => {
            "The run went on without the copy on this computer, which stays there. Take the run over again to go on with it here."
        }
        None => "This computer has no copy of the run. Take it over again to get one from its branch.",
    }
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

pub(crate) fn api() -> Result<(Api, String), i32> {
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

/// The run a ticket key or run id names: a copy here, a run this machine
/// knows, else one of the person's runs, else the key as given.
fn run_of(key: &str) -> String {
    let k = key.trim();
    if let Some(h) = waiting()
        .into_iter()
        .find(|h| h.run_id == k || h.ticket.eq_ignore_ascii_case(k))
    {
        return h.run_id;
    }
    if let Some(e) = crate::runs::find(&crate::runs::list(), k) {
        return e.run_id;
    }
    let rows = crate::steer_cli::remote_of(&home::Config::load())
        .and_then(|r| r.matching(k).ok())
        .unwrap_or_default();
    crate::steer_cli::resolve(&rows, k)
}

/// `coderhelm takeover <ticket|run> [--no-open]`.
pub fn cmd_takeover(args: &[String]) -> i32 {
    let Some(key) = args.iter().find(|a| !a.starts_with('-')) else {
        eprintln!("Which run? coderhelm takeover SHOP-412");
        return 1;
    };
    let run = run_of(key);
    // Without a person at the terminal (a script, Claude Code's own shell)
    // the words are all there is to give.
    if args.iter().any(|a| a == "--no-open") || !crate::take_session::person_here() {
        return take_words(&run);
    }
    crate::take_session::open(&run, crate::take_session::From::Command).code()
}

/// Takes `run_id` over and says where its copy is, opening nothing.
fn take_words(run_id: &str) -> i32 {
    if let Some(h) = mine(run_id) {
        println!("{}", words(&h));
        return 0;
    }
    let (api, dev) = match api() {
        Ok(x) => x,
        Err(c) => return c,
    };
    if let Some(h) = with_me(&api, &dev, run_id) {
        println!("{}", words(&h));
        return 0;
    }
    let planned = crate::take_session::planned(run_id);
    if let Some(says) = planned.as_ref().and_then(|p| p.warning()) {
        println!("{says}");
    }
    // An earlier takeover's copy isn't the one to wait for.
    let before: Vec<String> = all().into_iter().map(|h| h.worktree).collect();
    let a = match take(&api, &dev, run_id, false, None) {
        Ok(a) => a,
        Err(ApiError::Refused { body, .. }) => {
            eprintln!("{}", crate::style::clean(&body.message));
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
                "Nothing was running here, so there is no copy yet. Its branch is {}. coderhelm takeover {} in a terminal opens it in Claude.",
                a.branch, a.ticket
            );
        }
        return 0;
    }
    // The daemon stops the round and keeps the copy at its next heartbeat.
    println!("Waiting for the round here to stop and keep its copy...");
    let until = std::time::Instant::now() + std::time::Duration::from_secs(120);
    while std::time::Instant::now() < until {
        if let Some(mut h) = mine(&a.run_id).filter(|h| !before.contains(&h.worktree)) {
            h.push_to = a.push_to;
            h.taken_at = a.taken_at;
            h.planning = planned.is_some();
            save(&h);
            println!("{}", words(&h));
            return 0;
        }
        std::thread::sleep(std::time::Duration::from_secs(1));
    }
    println!(
        "The copy is kept on {} when its round stops. coderhelm giveback lists it later.",
        a.copy_on
    );
    0
}

/// `coderhelm giveback <ticket|run> [--yes] [--note "..."]`.
pub fn cmd_giveback(args: &[String]) -> i32 {
    let said = args.iter().position(|a| a == "--note");
    let note = said.and_then(|i| args.get(i + 1)).cloned();
    if said.is_some() && note.is_none() {
        eprintln!("What should the note say? coderhelm giveback SHOP-412 --note \"Keep the icon\"");
        return 1;
    }
    let note = note.unwrap_or_default();
    let key = args
        .iter()
        .enumerate()
        .find(|(i, a)| !a.starts_with('-') && said.is_none_or(|n| *i != n + 1))
        .map(|(_, a)| a);
    let Some(key) = key else {
        let mine = waiting();
        if mine.is_empty() {
            println!("No run is with you on this machine.");
        }
        for h in mine {
            println!("{}  {}  {}", h.ticket, h.repo, h.worktree);
        }
        return 0;
    };
    let k = key.trim();
    let of = |h: &Handed| h.run_id == k || h.ticket.eq_ignore_ascii_case(k);
    let again = || {
        let h = all().into_iter().find(|h| of(h) && h.over == ENDED)?;
        let (api, dev) = api().ok()?;
        with_me(&api, &dev, &h.run_id)
    };
    let Some(mut h) = waiting().into_iter().find(|h| of(h)).or_else(again) else {
        eprintln!("{key} isn't with you on this machine. coderhelm giveback lists what is.");
        return 1;
    };
    if note.chars().count() > crate::give::NOTE_MAX {
        eprintln!("A note has at most {} characters.", crate::give::NOTE_MAX);
        return 1;
    }
    // The same screen as after Claude, for somebody who can answer it.
    let plain = args.iter().any(|a| matches!(a.as_str(), "--yes" | "-y"));
    if !plain && said.is_none() && crate::take_session::person_here() {
        return crate::take_session::give_back(&h.run_id).code();
    }
    let Some(_seat) = crate::take_session::guard_soon(&h.run_id) else {
        eprintln!(
            "{} is open in Claude. Leave Claude there, then choose Give it back.",
            h.ticket
        );
        return 1;
    };
    let l = crate::give::look(&h);
    if let Some(s) = &l.stuck {
        eprintln!("{} The copy is at {}.", s.why, h.worktree);
        return 1;
    }
    println!("{}", crate::take_session::changed_words(&l));
    for n in l.sends().iter().chain(&l.notes) {
        println!("{n}");
    }
    let asks = crate::cli::interactive(args);
    if asks
        && !crate::cli::ask(&format!(
            "Give {} back? CoderHelm goes on from your work. [y/N] ",
            h.ticket
        ))
        .eq_ignore_ascii_case("y")
    {
        println!("It stays yours.");
        return 1;
    }
    let (api, dev) = match api() {
        Ok(x) => x,
        Err(c) => return c,
    };
    let say = |s: crate::give::Step| println!("{}...", s.words());
    match crate::give::give(&api, &dev, &mut h, &note, asks, &say) {
        Ok(m) => {
            println!("{m}");
            0
        }
        Err(e) => {
            eprintln!("{} The copy is at {}.", e.why, h.worktree);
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
pub(crate) mod tests {
    use super::*;

    /// How many files in the copy are changed and not committed yet.
    fn loose_files(h: &Handed) -> usize {
        let s = git::out(Path::new(&h.worktree), &["status", "--porcelain"]).unwrap();
        s.lines().filter(|l| !l.trim().is_empty()).count()
    }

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
            ..Default::default()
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
        assert_eq!(loose_files(&h), 0, "the work so far is committed");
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
        assert_eq!(loose_files(&h), 2);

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
        assert_eq!(loose_files(&h), 0);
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
        let ok = std::process::Command::new("git")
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

    /// The copy `run` of `larkspur/shop` its person took over, with an edit
    /// made since that is nowhere else.
    fn mine(run: &str) -> (PathBuf, String) {
        let clone = home::clone_dir("larkspur/shop");
        let base = match git::out(&clone, &["rev-parse", "main"]) {
            Ok(b) => b.trim().to_string(),
            Err(_) => repo(&clone),
        };
        let wt = home::work_dir().join(run);
        git::add_worktree(&clone, &wt, &format!("coderhelm/{run}"), &base).unwrap();
        keep(run, "SHOP-6", "larkspur/shop", 1, &base, &wt, "", false);
        std::fs::write(wt.join("total.ts"), "export const total = 6;\n").unwrap();
        (wt, base)
    }

    /// The edit is there and git still reads the copy.
    fn whole(wt: &Path, why: &str) {
        let now = std::fs::read_to_string(wt.join("total.ts")).unwrap_or_default();
        assert_eq!(now, "export const total = 6;\n", "{why}");
        assert_eq!(
            git::out(wt, &["status", "--porcelain"]).unwrap().trim(),
            "M total.ts",
            "{why}"
        );
    }

    /// Git as the person runs it in their copy: their own, not the runner's
    /// ([`git::cmd`]), which on Linux keeps nothing it writes outside the
    /// copy.
    fn persons_git(wt: &Path, args: &[&str]) {
        let o = std::process::Command::new("git")
            .args(["-c", "user.name=Priya Raman"])
            .args(["-c", "user.email=priya@larkspur.example"])
            .arg("-C")
            .arg(wt)
            .args(args)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&o.stderr);
        assert!(o.status.success(), "git {args:?}: {said}");
    }

    /// Puts everything changed in the copy in a stash.
    pub(crate) fn stashed(wt: &Path) {
        persons_git(wt, &["stash", "push", "-u"]);
        assert!(!git::uncommitted(wt));
    }

    /// Takes it out again.
    pub(crate) fn unstashed(wt: &Path) {
        persons_git(wt, &["stash", "pop"]);
        assert!(git::uncommitted(wt));
    }

    fn days_old(p: &Path) {
        let old = std::time::SystemTime::now() - std::time::Duration::from_secs(9 * 86400);
        std::fs::File::open(p).unwrap().set_modified(old).unwrap();
    }

    /// Whatever cleans up on this machine, a copy a person took over stays
    /// with their work in it, and so does the clone its commits are in.
    #[test]
    fn nothing_removes_a_copy_its_person_took_over() {
        type Clean = (&'static str, fn(&Path));
        let ways: [Clean; 6] = [
            ("the clean up of old copies", |_| {
                crate::project::sweep_copies(&[]);
            }),
            ("a round of the same run ending", |wt| {
                crate::project::remove_worktree_of(&home::clone_dir("larkspur/shop"), wt);
            }),
            ("a round that starts over", |wt| {
                let _ = git::remove_worktree(&home::clone_dir("larkspur/shop"), wt);
            }),
            ("another run's clone going", |_| {
                home::remove(&home::clone_dir("larkspur/shop"));
            }),
            ("room made for another sign-in", |_| {
                crate::wipe::wipe(crate::wipe::ANOTHER_OWNER, false);
            }),
            ("its record damaged, then all of these", |wt| {
                let run = wt.file_name().unwrap().to_str().unwrap();
                std::fs::write(path(run), "{").unwrap();
                crate::project::sweep_copies(&[]);
                crate::project::remove_worktree_of(&home::clone_dir("larkspur/shop"), wt);
                home::remove(&home::clone_dir("larkspur/shop"));
                crate::wipe::wipe(crate::wipe::ANOTHER_OWNER, false);
            }),
        ];
        for (n, (why, clean)) in ways.into_iter().enumerate() {
            let _h = home::testenv::home(&format!("handstays{n}"));
            home::ensure().unwrap();
            let (wt, base) = mine("run_mine");
            // A round nobody took over, as old.
            let clone = home::clone_dir("larkspur/shop");
            let left = home::work_dir().join("run_left");
            git::add_worktree(&clone, &left, "coderhelm/run_left", &base).unwrap();
            days_old(&wt);
            days_old(&left);
            clean(&wt);
            whole(&wt, why);
            assert_eq!(copies(), std::slice::from_ref(&wt), "{why}");
            crate::project::sweep_copies(&[]);
            assert!(!left.exists(), "{why}: an old copy nobody has still goes");
        }
    }

    /// A stash is no change git shows in the copy: it stays all the same,
    /// and can be taken out again.
    #[test]
    fn clean_up_leaves_a_copy_whose_only_work_is_a_stash() {
        let _h = home::testenv::home("handstash");
        home::ensure().unwrap();
        let (wt, _) = mine("run_stash");
        stashed(&wt);
        days_old(&wt);
        crate::project::sweep_copies(&[]);
        home::remove(&home::clone_dir("larkspur/shop"));
        assert_eq!(copies(), std::slice::from_ref(&wt));
        unstashed(&wt);
        whole(&wt, "a stash");
    }

    /// CoderHelm works on the same run here again: its round gets a folder
    /// of its own, and the person's copy stays where they have it open.
    #[test]
    fn a_new_round_works_beside_the_persons_copy() {
        let _h = home::testenv::home("handbeside");
        home::ensure().unwrap();
        assert_eq!(folder_for("run_7").unwrap(), "run_7");
        let (hers, base) = mine("run_7");
        let clone = home::clone_dir("larkspur/shop");
        let round = |f: &str| {
            let wt = home::work_dir().join(f);
            git::add_worktree(&clone, &wt, &format!("coderhelm/{f}"), &base).unwrap();
            wt
        };
        assert_eq!(folder_for("run_7").unwrap(), "run_7.2");
        let second = round("run_7.2");
        assert_eq!(copies(), std::slice::from_ref(&hers));
        // The round cleans up after itself, its written down copy too.
        crate::project::remove_worktree_of(&clone, &second);
        assert!(!second.exists() && !crate::copies::any_moved(&second));
        assert!(crate::copies::under(std::slice::from_ref(&second)).is_empty());
        whole(&hers, "the round ended");

        // Taken over once more: two copies, each with its own record.
        let second = round("run_7.2");
        keep(
            "run_7",
            "SHOP-6",
            "larkspur/shop",
            2,
            &base,
            &second,
            "",
            false,
        );
        assert_eq!(folder_for("run_7").unwrap(), "run_7.3");
        assert_eq!(copies().len(), 2);
        drop_copy(&load("run_7").unwrap());
        assert!(!second.exists());
        whole(&hers, "the second was given back");

        // Moved away by hand: the record left behind claims no new folder.
        std::fs::remove_dir_all(&hers).unwrap();
        assert!(copies().is_empty() && spared().is_empty());
        assert_eq!(folder_for("run_7").unwrap(), "run_7.2");
    }

    /// How a copy was made is in its record from the first time it is
    /// written: a program that stops right after leaves the right word.
    #[test]
    fn the_record_says_how_a_copy_was_made() {
        let _h = home::testenv::home("handmade");
        home::ensure().unwrap();
        let (wt, base) = mine("run_7");
        let said = || load("run_7").unwrap().from_branch;
        assert_eq!(said(), Some(false), "a round worked in it");
        let how = Some(true);
        keep_made(
            how,
            "run_7",
            "SHOP-6",
            "larkspur/shop",
            1,
            &base,
            &wt,
            "",
            false,
        );
        assert_eq!(said(), Some(true));
        for (round, now, says) in [(2, 2, Some(false)), (1, 2, None), (0, 0, None)] {
            let left = Left {
                worktree: wt.clone(),
                base: base.clone(),
                round,
            };
            adopt("run_7", "SHOP-6", "larkspur/shop", &left, now);
            assert_eq!(said(), says, "{round} in {now}");
        }
    }

    /// The person gets the copy without the git folder of a repository the run
    /// made in it. What that one left out is named, and goes nowhere.
    #[test]
    fn what_the_runs_repository_left_out_is_named_for_the_person() {
        let _h = home::testenv::home("handleftout");
        home::ensure().unwrap();
        // Still the run's: nothing is taken out of a copy that is a person's.
        let clone = home::clone_dir("larkspur/shop");
        let base = repo(&clone);
        let wt = home::work_dir().join("run_7");
        git::add_worktree(&clone, &wt, "coderhelm/run_7", &base).unwrap();
        let app = wt.join("app");
        // Made elsewhere: git in a copy only knows the copy.
        let made = home::root().join("elsewhere/app");
        crate::copies::tests::repo(&made);
        std::fs::rename(&made, &app).unwrap();
        std::fs::create_dir_all(app.join(".git/info")).unwrap();
        std::fs::write(app.join(".git/info/exclude"), "*.private\n").unwrap();
        for f in [".env", "a.private"] {
            std::fs::write(app.join(f), "KEY=x\n").unwrap();
        }
        let h = keep_made(
            None,
            "run_7",
            "SHOP-6",
            "larkspur/shop",
            1,
            &base,
            &wt,
            "",
            false,
        );
        assert!(!app.join(".git").exists());
        assert_eq!(h.left_out, ["app/.env", "app/a.private"]);
        std::fs::write(app.join("b.txt"), "b\n").unwrap();
        let p = post_for(&h, HandedKind::GiveBack, "SHOP-6: my changes").unwrap();
        let sent = p.commits.iter().flat_map(|c| &c.files);
        let mut sent: Vec<&str> = sent.map(|f| f.path.as_str()).collect();
        sent.retain(|f| f.starts_with("app/"));
        assert_eq!(sent, ["app/a.txt", "app/b.txt"]);
        assert!(app.join(".env").is_file() && app.join("a.private").is_file());
    }

    /// Records nobody can look at: no folder is free, and nothing waits.
    #[test]
    fn no_round_starts_while_the_records_cant_be_read() {
        let _h = home::testenv::home("handshut");
        home::ensure().unwrap();
        std::fs::write(dir(), "not a folder").unwrap();
        assert_eq!(folder_for("run_7"), None);
        assert_eq!(
            (run_in("run_7.2"), run_in("run_7"), run_in("a.b")),
            ("run_7", "run_7", "a.b")
        );
    }

    /// A note beside the copies, and a folder that is no copy anybody wrote
    /// down: neither is in what was sent, so neither goes.
    #[test]
    fn what_is_beside_the_copies_stays() {
        let _h = home::testenv::home("handloose");
        home::ensure().unwrap();
        let clone = home::clone_dir("larkspur/shop");
        let base = repo(&clone);
        let root = home::work_dir().join("run_9");
        let wt = root.join("shop");
        git::add_worktree(&clone, &wt, "coderhelm/run_9", &base).unwrap();
        keep("run_9", "SHOP-9", "larkspur/shop", 1, &base, &wt, "", false);
        let h = load("run_9").unwrap();
        std::fs::write(root.join(FINDER), "").unwrap();
        assert!(!others_changed(&h));
        std::fs::create_dir_all(root.join("team/api")).unwrap();
        assert!(others_changed(&h), "a folder that isn't a known copy");
        std::fs::remove_dir_all(root.join("team")).unwrap();
        std::fs::write(root.join("notes.md"), "mine\n").unwrap();
        assert!(others_changed(&h));
        drop_copy(&h);
        assert!(!wt.exists() && root.join("notes.md").exists());
        assert!(keeps(&root) && waiting().is_empty());
    }

    /// Several repositories: a record in the run's folder keeps every copy
    /// in it, and the other rounds' records of copies still go.
    #[test]
    fn a_round_across_repositories_is_kept_whole() {
        let _h = home::testenv::home("handparts");
        home::ensure().unwrap();
        let mut wts = Vec::new();
        for name in ["shop", "api"] {
            let clone = home::clone_dir(&format!("larkspur/{name}"));
            let base = repo(&clone);
            let wt = home::work_dir().join("run_9").join(name);
            git::add_worktree(&clone, &wt, "coderhelm/run_9", &base).unwrap();
            wts.push((wt, base));
        }
        let (shop, base) = &wts[0];
        keep("run_9", "SHOP-9", "larkspur/shop", 1, base, shop, "", false);
        std::fs::write(wts[1].0.join("total.ts"), "export const total = 6;\n").unwrap();
        let h = load("run_9").unwrap();
        days_old(&home::work_dir().join("run_9"));
        crate::project::sweep_copies(&[]);
        home::remove(&home::clone_dir("larkspur/api"));
        whole(&wts[1].0, "the other repository's copy");
        assert!(others_changed(&h), "the other copy's change isn't sent");
    }
}
