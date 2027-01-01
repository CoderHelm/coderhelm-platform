//! Giving a run back by its branch: what the person did in their copy goes
//! on the run's branch on GitHub with their own git sign-in, the branch is
//! read back, and only then CoderHelm hears that it can go on from there
//! ([`give`]).
//!
//! - Nothing here deletes, resets or forces anything. The copy stays where
//!   it is for [`KEEP_DAYS`] days after CoderHelm took the work
//!   ([`sweep`]), and as long as it has something the branch doesn't. The
//!   server is asked whose the run is before anything is pushed.
//! - Every step can be done again: a push that arrived is seen on the
//!   branch, and the same commit given back twice is one give back.
//! - Whatever can't be read or decided stops it, with the reason in plain
//!   words, and the copy stays the person's.

use std::collections::BTreeSet;
use std::io::Read;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use runner_api::handed::{HandedAnswer, HandedKind, HandedPost, NoPush, Pushed};
use runner_api::upload::{self as up, Verdict};

use crate::api::{Api, ApiError};
use crate::git;
use crate::handover::{self, Handed};
use crate::{home, log};

/// How long a copy stays after its work was given back.
pub const KEEP_DAYS: i64 = 7;
/// The longest note CoderHelm takes.
pub const NOTE_MAX: usize = 4000;
/// GitHub takes no file this big.
const TOO_BIG: u64 = 100 * 1024 * 1024;
/// A file worth naming before it is sent.
const BIG: u64 = 10 * 1024 * 1024;
/// How long one git command may take.
const LOCAL: Duration = Duration::from_secs(120);
const PUSH: Duration = Duration::from_secs(900);

/// Why the work didn't go back. The copy has everything it had.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Stuck {
    pub why: String,
    /// What GitHub said itself, when it says more.
    pub said: String,
    /// What to ask Claude for when the person opens it to settle this.
    pub ask: String,
    /// Trying again can't help: giving back isn't offered.
    pub closed: bool,
    /// Something has to change first, somewhere else: trying again is
    /// offered, and isn't the first choice.
    pub later: bool,
    /// The person's name and email for commits are missing: ask for them.
    pub who: bool,
}

impl Stuck {
    pub(crate) fn new(why: impl Into<String>) -> Stuck {
        Stuck::asking(why, "")
    }
    fn asking(why: impl Into<String>, ask: impl Into<String>) -> Stuck {
        Stuck {
            why: why.into(),
            ask: ask.into(),
            ..Stuck::default()
        }
    }
    /// The server has no branch for this run, and says why (an older one
    /// doesn't).
    fn no_branch(said: Option<NoPush>) -> Stuck {
        let said = said.filter(|n| !n.message.is_empty()).unwrap_or(NoPush {
            code: String::new(),
            message: NOT_YET.into(),
        });
        let message = crate::style::clean(&said.message);
        Stuck {
            closed: !matches!(said.code.as_str(), "updating" | "unknown"),
            ..Stuck::new(message)
        }
    }
}

// ── The person's own git ───────────────────────────────────────────────

struct Said {
    ok: bool,
    code: Option<i32>,
    out: Vec<u8>,
    err: String,
}

impl Said {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.out).trim().to_string()
    }
}

/// Git as the person has it in `dir`: their sign-in, their settings, none
/// of the repository's hooks.
fn theirs(dir: &Path) -> Command {
    let mut c = Command::new("git");
    for kv in [
        "core.hooksPath=/dev/null",
        "core.fsmonitor=false",
        "submodule.recurse=false",
        "push.recurseSubmodules=no",
        "push.followTags=false",
    ] {
        c.args(["-c", kv]);
    }
    #[cfg(test)]
    c.args(crate::git::stand_in::args())
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1");
    c.arg("-C").arg(dir);
    for k in [
        "GIT_DIR",
        "GIT_COMMON_DIR",
        "GIT_WORK_TREE",
        "GIT_INDEX_FILE",
        "GIT_CONFIG",
        "GIT_CONFIG_PARAMETERS",
    ] {
        c.env_remove(k);
    }
    // Its words are read here.
    c.env("LC_ALL", "C").stdin(Stdio::null());
    c
}

/// Runs `c` for at most `limit`.
fn run(mut c: Command, limit: Duration) -> Result<Said, Stuck> {
    let gone = |_| Stuck::new(NO_GIT);
    let mut child = c
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(gone)?;
    fn all(r: Option<impl Read + Send + 'static>) -> std::sync::mpsc::Receiver<Vec<u8>> {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut b = Vec::new();
            if let Some(mut r) = r {
                let _ = r.read_to_end(&mut b);
            }
            let _ = tx.send(b);
        });
        rx
    }
    let (out, err) = (all(child.stdout.take()), all(child.stderr.take()));
    let until = Instant::now() + limit;
    let status = loop {
        if let Some(s) = child.try_wait().map_err(gone)? {
            break Some(s);
        }
        if Instant::now() > until {
            let _ = child.kill();
            let _ = child.wait();
            break None;
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    // Something it started may hold the pipes open after it: an answer cut
    // short is no answer.
    let wait = Duration::from_secs(20);
    let err = err.recv_timeout(wait).unwrap_or_default();
    let out = out.recv_timeout(wait).ok();
    Ok(Said {
        ok: status.is_some_and(|s| s.success()) && out.is_some(),
        code: status.and_then(|s| s.code()).filter(|_| out.is_some()),
        out: out.unwrap_or_default(),
        err: match status {
            Some(_) => String::from_utf8_lossy(&err).into_owned(),
            None => "timed out".into(),
        },
    })
}

fn here(dir: &Path, args: &[&str]) -> Result<Said, Stuck> {
    let mut c = theirs(dir);
    c.args(args);
    run(c, LOCAL)
}

/// What a local git command says; a failure stops everything.
fn read(dir: &Path, args: &[&str]) -> Result<String, Stuck> {
    let s = here(dir, args)?;
    if s.ok {
        Ok(s.text())
    } else {
        Err(Stuck::new(format!(
            "Git couldn't read your copy ({}).",
            last_line(&s.err)
        )))
    }
}

/// The last thing git said, short and with nothing secret in it.
fn last_line(err: &str) -> String {
    let l = err
        .lines()
        .map(str::trim)
        .rfind(|l| !l.is_empty() && !l.starts_with("hint:"))
        .unwrap_or("it gave no reason");
    let l = runner_api::scan::scrub(l);
    crate::style::clean(
        l.trim_start_matches("fatal: ")
            .trim_start_matches("error: "),
    )
    .chars()
    .take(160)
    .collect()
}

/// Whether `a` is in the history of `b`.
fn within(wt: &Path, a: &str, b: &str) -> Result<bool, Stuck> {
    match here(wt, &["merge-base", "--is-ancestor", a, b])?.code {
        Some(0) => Ok(true),
        Some(1) => Ok(false),
        _ => Err(Stuck::new(
            "Git couldn't compare your copy with the branch.",
        )),
    }
}

/// One setting as git reads it in `dir`.
fn setting(dir: &Path, k: &str) -> Option<String> {
    here(dir, &["config", "--get", k])
        .ok()
        .filter(|s| s.ok)
        .map(|s| s.text())
        .filter(|s| !s.is_empty())
}

/// Who git says writes a commit in `dir`, from its settings or this
/// terminal's; never one git makes up from the computer's name.
fn ident(dir: &Path) -> Option<(String, String)> {
    let args = ["-c", "user.useConfigOnly=true", "var", "GIT_AUTHOR_IDENT"];
    let s = here(dir, &args).ok().filter(|s| s.ok)?.text();
    let (name, rest) = s.split_once(" <")?;
    let (email, _) = rest.split_once('>')?;
    (!name.is_empty() && !email.is_empty()).then(|| (name.to_string(), email.to_string()))
}

/// CoderHelm's own clone sets a name of its own, and no signature. In a
/// copy of it the person's come from their git settings.
fn ours(wt: &Path) -> bool {
    ident(wt).is_none_or(|(_, e)| e.ends_with("@coderhelm.invalid"))
}

/// The name and email the person gave CoderHelm on this computer for their
/// commits, because their git has none. Their git settings stay as they are.
fn who_file() -> PathBuf {
    home::state_dir().join("git_identity.json")
}

/// Keeps what the person answered.
pub fn save_who(name: &str, email: &str) -> Result<(), &'static str> {
    let bad = |s: &str| s.chars().any(|c| c.is_control() || matches!(c, '<' | '>'));
    let (name, email) = (name.trim(), email.trim());
    if name.is_empty() || bad(name) {
        return Err("Type the name your commits should have.");
    }
    let whole = email
        .split_once('@')
        .is_some_and(|(a, b)| !a.is_empty() && b.contains('.'));
    if !whole || bad(email) || email.contains(' ') {
        return Err("Type the whole email address, as you use it on GitHub.");
    }
    let b = serde_json::to_vec(&(name, email)).unwrap_or_default();
    home::write_private(&who_file(), &b).map_err(|_| "It couldn't be kept on this computer.")
}

/// The person's GitHub name and the address GitHub has for commits without
/// their own, as the GitHub CLI they are signed in with says.
#[cfg(not(test))]
fn on_github() -> Option<(String, String)> {
    let mut c = Command::new(crate::keystore::which("gh")?);
    c.args([
        "api",
        // Another GitHub's number would be somebody else's address here.
        "--hostname",
        "github.com",
        "user",
        "--jq",
        "[.id, .login, .name // .login] | @tsv",
    ])
    .env("GH_PROMPT_DISABLED", "1")
    .stdin(Stdio::null());
    let s = run(c, Duration::from_secs(20))
        .ok()
        .filter(|s| s.ok)?
        .text();
    github_ident(&s)
}

#[cfg(test)]
thread_local!(static ON_GITHUB: std::cell::RefCell<String> = const { std::cell::RefCell::new(String::new()) });

#[cfg(test)]
fn on_github() -> Option<(String, String)> {
    ON_GITHUB.with(|g| github_ident(&g.borrow()))
}

fn github_ident(tsv: &str) -> Option<(String, String)> {
    let mut f = tsv.trim().split('\t');
    let (id, login, name) = (f.next()?, f.next()?, f.next()?);
    let plain = |s: &str| !s.is_empty() && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '-');
    (id.parse::<u64>().is_ok() && plain(login) && !name.is_empty()).then(|| {
        (
            crate::style::clean(name),
            format!("{id}+{login}@users.noreply.github.com"),
        )
    })
}

/// Who the person is to git, where the copy's settings don't say: as
/// environment, also for a program that commits in the copy (their Claude).
/// `None`: nobody knows, and a name is never made up.
pub fn identity(wt: &Path) -> Option<Vec<(String, String)>> {
    if !ours(wt) {
        return Some(Vec::new());
    }
    let said = || serde_json::from_slice(&std::fs::read(who_file()).ok()?).ok();
    let (n, e) = ident(&home::user_home()).or_else(said).or_else(on_github)?;
    let all = ["AUTHOR", "COMMITTER"].into_iter().flat_map(|w| {
        [
            (format!("GIT_{w}_NAME"), n.clone()),
            (format!("GIT_{w}_EMAIL"), e.clone()),
        ]
    });
    Some(all.collect())
}

/// Git for a commit of the person's; whether it is signed is their
/// setting.
fn committing(wt: &Path) -> Result<(Command, bool), Stuck> {
    let from = if ours(wt) {
        home::user_home()
    } else {
        wt.to_path_buf()
    };
    let who = identity(wt).ok_or_else(|| Stuck {
        who: true,
        ..Stuck::new("Git on this computer has no name and email for you, and a commit needs both.")
    })?;
    let signs = here(&from, &["config", "--type=bool", "--get", "commit.gpgsign"])
        .is_ok_and(|s| s.text() == "true");
    let mut c = theirs(wt);
    c.args(["-c", "user.useConfigOnly=true"]).envs(who);
    Ok((c, signs))
}

// ── What is in the copy ────────────────────────────────────────────────

/// What the person's work comes to, for the summary.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Look {
    /// Files that differ from what CoderHelm left.
    pub files: usize,
    /// Of those, tests that weren't there.
    pub tests: usize,
    /// Each of them.
    pub paths: Vec<Changed>,
    /// Worth knowing before it goes back.
    pub notes: Vec<String>,
    /// Why it can't go back as it is.
    pub stuck: Option<Stuck>,
}

/// One file that differs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Changed {
    pub path: String,
    /// Git's letter: `A` new, `D` gone, else changed.
    pub how: char,
}

/// How many changed files are few enough to name them all.
const FEW: usize = 6;
/// How many new files are named.
const NEW: usize = 20;

impl Look {
    /// The files that will be sent, in a few lines: all when there are few,
    /// the new ones, and always those that can run something.
    pub fn sends(&self) -> Vec<String> {
        let of = |f: &dyn Fn(&Changed) -> bool| -> Vec<String> {
            let some = self.paths.iter().filter(|c| f(c));
            some.map(|c| crate::style::clean(&c.path)).collect()
        };
        let line = |head: &str, v: Vec<String>, most: usize| {
            let over = v.len().saturating_sub(most);
            let more = match over {
                0 => String::new(),
                n => format!(" and {n} more"),
            };
            let shown = v[..v.len() - over].join(", ");
            (!v.is_empty()).then(|| format!("{head}: {shown}{more}"))
        };
        let few = self.paths.len() <= FEW;
        let quiet = |c: &Changed| !runs_things(&c.path);
        let mut out = Vec::new();
        out.extend(line(
            "Look twice, these can run something",
            of(&|c| !quiet(c)),
            usize::MAX,
        ));
        out.extend(line("New", of(&|c| c.how == 'A' && quiet(c)), NEW));
        if few {
            let changed = of(&|c| !matches!(c.how, 'A' | 'D') && quiet(c));
            out.extend(line("Changed", changed, FEW));
            out.extend(line("Deleted", of(&|c| c.how == 'D' && quiet(c)), FEW));
        }
        out
    }
}

/// A file that makes something run, or says what may: worth a second look.
fn runs_things(p: &str) -> bool {
    let name = p.rsplit('/').next().unwrap_or(p);
    p.starts_with(".github/workflows/")
        || p.starts_with(".github/actions/")
        || p.split('/').rev().skip(1).any(|d| {
            matches!(
                d,
                ".claude" | ".husky" | ".githooks" | "hooks" | "git-hooks"
            )
        })
        || matches!(
            name,
            ".npmrc"
                | ".yarnrc.yml"
                | ".mcp.json"
                | ".envrc"
                | ".gitmodules"
                | ".pre-commit-config.yaml"
                | "lefthook.yml"
                | "lefthook.yaml"
        )
}

fn is_test(p: &str) -> bool {
    let p = p.to_ascii_lowercase();
    let name = p.rsplit('/').next().unwrap_or(&p);
    p.split('/')
        .any(|d| matches!(d, "test" | "tests" | "__tests__" | "spec"))
        || [".test.", ".spec.", "_test."]
            .iter()
            .any(|w| name.contains(w))
        || name.starts_with("test_")
}

fn names(paths: &[String]) -> String {
    let shown: Vec<String> = paths
        .iter()
        .take(3)
        .map(|p| crate::style::clean(p))
        .collect();
    match paths.len() {
        0..=3 => shown.join(", "),
        n => format!("{} and {} more", shown.join(", "), n - 3),
    }
}

fn zlist(out: &[u8]) -> Vec<String> {
    out.split(|b| *b == 0)
        .filter(|p| !p.is_empty())
        .map(|p| String::from_utf8_lossy(p).into_owned())
        .collect()
}

/// `path` is one of the person's local files their setup put in the copy,
/// or in such a folder, or Claude's settings for this computer. Those never
/// leave the machine.
fn is_brought(h: &Handed, path: &str) -> bool {
    format!("/{path}").ends_with(&format!("/{CLAUDE_LOCAL}"))
        || h.brought.iter().chain(&h.left_out).any(|b| {
            path.strip_prefix(b.trim_end_matches('/'))
                .is_some_and(|r| r.is_empty() || r.starts_with('/'))
        })
}

/// What Claude Code keeps for one computer.
const CLAUDE_LOCAL: &str = ".claude/settings.local.json";

/// New files git doesn't ignore; a folder that is a repository of its own
/// ends in a slash.
fn untracked(h: &Handed) -> Result<Vec<String>, Stuck> {
    let s = here(
        Path::new(&h.worktree),
        &["ls-files", "--others", "--exclude-standard", "-z"],
    )?;
    if !s.ok {
        return Err(Stuck::new("Git couldn't read what is new in your copy."));
    }
    let mut v = zlist(&s.out);
    v.retain(|p| !is_brought(h, p));
    Ok(v)
}

/// Each file that differs from what CoderHelm left, saved, committed or
/// not.
fn changed(h: &Handed) -> Result<Vec<Changed>, Stuck> {
    let d = here(
        Path::new(&h.worktree),
        &[
            "diff",
            "--name-status",
            "--no-renames",
            "--no-ext-diff",
            "-z",
            from(h),
        ],
    )?;
    if !d.ok {
        return Err(Stuck::new("Git couldn't read what changed in your copy."));
    }
    let mut out: Vec<Changed> = zlist(&d.out)
        .chunks_exact(2)
        .map(|c| Changed {
            path: c[1].clone(),
            how: c[0].chars().next().unwrap_or('M'),
        })
        .collect();
    for path in untracked(h)? {
        if !path.ends_with('/') && !out.iter().any(|c| c.path == path) {
            out.push(Changed { path, how: 'A' });
        }
    }
    Ok(out)
}

/// How many files the person changed; nothing when git can't say.
pub fn count(h: &Handed) -> Option<usize> {
    changed(h).ok().map(|c| c.len())
}

/// Where the person's own work starts.
fn from(h: &Handed) -> &str {
    if h.tip.is_empty() {
        &h.base_sha
    } else {
        &h.tip
    }
}

/// Work in another repository's copy beside this one, or loose there.
const SEVERAL: &str =
    "Files outside this run's main repository changed. CoderHelm can't take those back yet, so your work stays here.";

/// A merge, rebase or the like the person hasn't finished.
fn unfinished(wt: &Path) -> Result<Option<&'static str>, Stuck> {
    let own = PathBuf::from(read(wt, &["rev-parse", "--absolute-git-dir"])?);
    Ok([
        ("MERGE_HEAD", "merge"),
        ("rebase-merge", "rebase"),
        ("rebase-apply", "rebase"),
        ("CHERRY_PICK_HEAD", "cherry-pick"),
        ("REVERT_HEAD", "revert"),
    ]
    .into_iter()
    .find(|(f, _)| own.join(f).exists())
    .map(|(_, w)| w))
}

fn has_markers(p: &Path) -> bool {
    let small = std::fs::symlink_metadata(p).is_ok_and(|m| m.is_file() && m.len() < BIG);
    let Some(b) = small.then(|| std::fs::read(p).ok()).flatten() else {
        return false;
    };
    let t = String::from_utf8_lossy(&b);
    let has = |m: &str| t.lines().any(|l| l.starts_with(m));
    has("<<<<<<< ") && has(">>>>>>> ") && t.lines().any(|l| l == "=======")
}

/// The copy now: nothing is written, and no network.
pub fn look(h: &Handed) -> Look {
    look_at(h).unwrap_or_else(|s| Look {
        stuck: Some(s),
        ..Default::default()
    })
}

fn look_at(h: &Handed) -> Result<Look, Stuck> {
    let wt = Path::new(&h.worktree);
    if !wt.is_dir() {
        return Err(Stuck::new(format!(
            "The copy isn't at {} any more.",
            h.worktree
        )));
    }
    read(wt, &["rev-parse", "--verify", "HEAD^{commit}"])?;
    let files = changed(h)?;
    let mut l = Look {
        files: files.len(),
        tests: files
            .iter()
            .filter(|c| c.how == 'A' && is_test(&c.path))
            .count(),
        paths: files.clone(),
        ..Default::default()
    };
    if handover::aside(h) {
        l.stuck = Some(aside());
        return Ok(l);
    }
    if handover::others_changed(h) {
        l.stuck = Some(Stuck::new(SEVERAL));
        return Ok(l);
    }
    if let Some(what) = unfinished(wt)? {
        l.stuck = Some(Stuck::asking(
            format!("A {what} isn't finished in your copy."),
            format!("A {what} isn't finished here. Help me finish it."),
        ));
        return Ok(l);
    }
    let pick = |f: &dyn Fn(&str) -> bool| -> Vec<String> {
        files
            .iter()
            .filter(|c| f(&c.path))
            .map(|c| c.path.clone())
            .collect()
    };
    let marked = pick(&|p| has_markers(&wt.join(p)));
    if !marked.is_empty() {
        l.stuck = Some(Stuck::asking(
            format!("Conflict markers are left in {}.", names(&marked)),
            "Some files here still hold conflict markers. Find them and help me settle each one.",
        ));
        return Ok(l);
    }
    let size = |p: &str| std::fs::symlink_metadata(wt.join(p)).map_or(0, |m| m.len());
    let huge = pick(&|p| size(p) >= TOO_BIG);
    if !huge.is_empty() {
        l.stuck = Some(Stuck::new(format!(
            "GitHub takes no file over 100 MB: {}.",
            names(&huge)
        )));
        return Ok(l);
    }
    let big = pick(&|p| size(p) >= BIG);
    if !big.is_empty() {
        l.notes.push(format!("Large: {}.", names(&big)));
    }
    for (what, files) in only_here(h)? {
        l.notes.push(match what {
            Only::Nested => format!(
                "{}: a repository of its own, so it stays here.",
                names(&files)
            ),
            Only::Ignored => format!("Git ignores {}, so it stays here.", names(&files)),
            Only::Local => format!("Your local {} changed. It stays here.", names(&files)),
            Only::LeftOut => format!("{} is in no commit. It stays here.", names(&files)),
        });
    }
    if l.files > 0 && has_hooks(wt) {
        l.notes
            .push("Your git hooks don't run when this is committed and pushed.".into());
    }
    // Only what is new since.
    let since = taken_at(h);
    let stashed = here(wt, &["stash", "list", "--format=%ct"]).is_ok_and(|s| {
        s.text()
            .lines()
            .any(|l| l.trim().parse::<i64>().is_ok_and(|t| t > since))
    });
    if stashed {
        l.notes.push("What you stashed stays here.".into());
    }
    Ok(l)
}

/// Why something in the copy is in no commit and never will be by itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Only {
    /// In a repository of its own inside the copy.
    Nested,
    /// Git ignores it.
    Ignored,
    /// A repository the run made left it out of the change.
    LeftOut,
    /// One of the person's local files, changed here.
    Local,
}

/// Folders a tool fills by itself, and fills again.
const MADE: &[&str] = &[
    "node_modules",
    "target",
    "dist",
    "build",
    "coverage",
    "vendor",
    "venv",
    ".venv",
    ".next",
    ".nuxt",
    ".turbo",
    ".cache",
    ".parcel-cache",
    ".yarn",
    ".gradle",
    "__pycache__",
    ".pytest_cache",
    ".mypy_cache",
    ".ruff_cache",
];

/// Whether something under `p` was written after `since`. Yes when it can't
/// be told, or there is too much to look at.
fn newer(p: &Path, since: i64, left: &mut usize) -> bool {
    if *left == 0 {
        return true;
    }
    *left -= 1;
    let Ok(m) = std::fs::symlink_metadata(p) else {
        return true;
    };
    if m.is_dir() {
        let made = p
            .file_name()
            .is_some_and(|n| MADE.contains(&n.to_string_lossy().as_ref()));
        if made {
            return false;
        }
        // Moved in whole, its files keep all their times.
        if m.ctime() > since {
            return true;
        }
        return match std::fs::read_dir(p) {
            Ok(rd) => rd
                .into_iter()
                .any(|e| e.is_ok_and(|e| newer(&e.path(), since, left))),
            Err(_) => true,
        };
    }
    // Moved or copied with its old time, it is still new here.
    let (written, put) = (m.mtime(), m.ctime());
    written.max(put) > since
}

/// What was written in the copy since the person got it and is in no
/// commit: it goes when the copy does. Not what a tool makes by itself.
fn only_here(h: &Handed) -> Result<Vec<(Only, Vec<String>)>, Stuck> {
    let wt = Path::new(&h.worktree);
    let since = taken_at(h);
    let mut left = 20_000;
    let nested: Vec<String> = untracked(h)?
        .iter()
        .filter_map(|p| p.strip_suffix('/').map(str::to_string))
        .collect();
    let s = here(
        wt,
        &[
            "ls-files",
            "--others",
            "--ignored",
            "--exclude-standard",
            "--directory",
            "-z",
        ],
    )?;
    if !s.ok {
        return Err(Stuck::new(
            "Git couldn't read what it ignores in your copy.",
        ));
    }
    let ignored = zlist(&s.out)
        .into_iter()
        .filter(|p| !is_brought(h, p))
        .filter(|p| newer(&wt.join(p), since, &mut left))
        .map(|p| p.trim_end_matches('/').to_string())
        .collect::<Vec<_>>();
    let local = h
        .brought
        .iter()
        .map(|b| b.trim_end_matches('/').to_string())
        .filter(|b| std::fs::symlink_metadata(wt.join(b)).is_ok())
        .filter(|b| newer(&wt.join(b), since, &mut left))
        .collect::<Vec<_>>();
    // Nobody else has these, however old they are.
    let left_out = h.left_out.iter().map(|b| b.trim_end_matches('/'));
    let left_out = left_out.filter(|b| std::fs::symlink_metadata(wt.join(b)).is_ok());
    let left_out: Vec<String> = left_out.map(str::to_string).collect();
    Ok([
        (Only::Nested, nested),
        (Only::Ignored, ignored),
        (Only::Local, local),
        (Only::LeftOut, left_out),
    ]
    .into_iter()
    .filter(|(_, v)| !v.is_empty())
    .collect())
}

/// Whether the repository has git hooks of its own: here none of them run.
fn has_hooks(wt: &Path) -> bool {
    let set = setting(wt, "core.hooksPath").is_some_and(|p| p != "/dev/null");
    if set || wt.join(".husky").is_dir() {
        return true;
    }
    let Ok(common) = read(
        wt,
        &["rev-parse", "--path-format=absolute", "--git-common-dir"],
    ) else {
        return false;
    };
    std::fs::read_dir(Path::new(&common).join("hooks")).is_ok_and(|rd| {
        rd.flatten()
            .any(|e| !e.file_name().to_string_lossy().ends_with(".sample"))
    })
}

fn taken_at(h: &Handed) -> i64 {
    chrono::DateTime::parse_from_rfc3339(&h.at).map_or(0, |t| t.timestamp())
}

// ── What may leave this machine ────────────────────────────────────────

/// One file of a commit: its path, mode and content's id, and the content's
/// id before.
struct Touched {
    path: String,
    mode: String,
    blob: String,
    before: String,
}

/// The files a commit changed. For a merge only those that are in none of
/// its parents as they are now: the rest is in a commit looked at already,
/// or on GitHub.
fn touched(wt: &Path, sha: &str) -> Result<Vec<Touched>, Stuck> {
    let failed = || Stuck::new("Git couldn't read one of your commits.");
    let s = here(
        wt,
        &[
            "diff-tree",
            "-r",
            "-c",
            "--root",
            "--raw",
            "--no-abbrev",
            "--no-renames",
            "--no-commit-id",
            "-z",
            sha,
        ],
    )?;
    if !s.ok {
        return Err(failed());
    }
    let mut out = Vec::new();
    for c in zlist(&s.out).chunks(2) {
        let [meta, path] = c else {
            return Err(failed());
        };
        let n = meta.chars().take_while(|c| *c == ':').count();
        let f: Vec<&str> = meta.trim_start_matches(':').split_whitespace().collect();
        if n == 0 || f.len() < 2 * n + 3 {
            return Err(failed());
        }
        out.push(Touched {
            path: path.clone(),
            mode: f[n].to_string(),
            blob: f[2 * n + 1].to_string(),
            before: f[n + 1].to_string(),
        });
    }
    Ok(out)
}

fn none(sha: &str) -> bool {
    sha.bytes().all(|b| b == b'0')
}

/// Reads everything that isn't on GitHub yet, up to `tip`: a secret, a
/// value of the copy's local files, a file that can't go there. The first
/// one found stops it. Never says a value.
fn checked(h: &Handed, tip: &str) -> Result<(), Stuck> {
    let wt = Path::new(&h.worktree);
    let not = format!("^{}", h.base_sha);
    let mut args = vec!["rev-list", "--reverse", tip];
    if up::looks_like_sha(&h.base_sha) {
        args.push(&not);
    }
    // What was fetched from GitHub is there: a merge of the main branch
    // isn't read again file by file.
    args.extend(["--not", "--remotes=origin"]);
    let shas = read(wt, &args)?;
    let _held = crate::secrets::Held::new(&h.run_id, crate::secrets::collect(wt, &[]));
    let head = read(wt, &["rev-parse", "HEAD"])?;
    for sha in shas.lines() {
        let committed = within(wt, sha, &head)?;
        let found = |what: String| {
            if committed {
                Stuck::asking(
                    format!("Not sent: {what}. It is in a commit, so take it out of the history too."),
                    "Giving this back found something in a commit that must not leave this computer. Help me take it out of the history here, without losing the rest.",
                )
            } else {
                Stuck::asking(
                    format!("Not sent: {what}. Take it out, then give it back."),
                    "Giving this back found something that must not leave this computer. Help me take it out.",
                )
            }
        };
        let content = |id: &str| -> Result<Vec<u8>, Stuck> {
            let s = here(wt, &["cat-file", "blob", id])?;
            if s.ok {
                Ok(s.out)
            } else {
                Err(Stuck::new("Git couldn't read one of your files."))
            }
        };
        let mut files = Vec::new();
        for t in touched(wt, sha)? {
            let path = crate::style::clean(&t.path);
            if none(&t.blob) {
                continue;
            }
            if is_brought(h, &t.path) {
                return Err(found(format!("{path} is one of your local files")));
            }
            if t.mode == up::MODE_GITLINK {
                return Err(Stuck::new(format!(
                    "{path} is a submodule, and CoderHelm can't take a change of one back yet. Your work stays here."
                )));
            }
            let size = read(wt, &["cat-file", "-s", &t.blob])?;
            if size.parse::<u64>().unwrap_or(u64::MAX) >= TOO_BIG {
                return Err(found(format!(
                    "{path} is over 100 MB, more than GitHub takes"
                )));
            }
            let now = content(&t.blob)?;
            if up::lfs_pointer(&now) {
                return Err(Stuck::new(format!(
                    "{path} is kept with Git LFS, and CoderHelm can't send those yet. Your work stays here."
                )));
            }
            let was = if none(&t.before) || t.mode == up::MODE_LINK {
                None
            } else {
                // A submodule before has no content here.
                content(&t.before).ok()
            };
            let was = was.map(|b| String::from_utf8_lossy(&b).into_owned());
            let text = String::from_utf8_lossy(&now);
            if let Some(hit) =
                runner_api::scan::new_secret_hits(&t.path, &text, was.as_deref()).first()
            {
                return Err(found(format!(
                    "{path} line {} looks like a secret ({})",
                    hit.line, hit.kind
                )));
            }
            files.push(up::FileChange {
                path: t.path,
                mode: t.mode,
                content_b64: Some(up::encode(&now)),
            });
        }
        let message = read(wt, &["log", "-1", "--format=%B", sha])?;
        if !runner_api::scan::new_secret_hits("message.txt", &message, None).is_empty() {
            return Err(found(
                "a commit's message looks like it holds a secret".into(),
            ));
        }
        let one = up::UploadCommit { message, files };
        if let Some(hit) = crate::secrets::upload_hit(std::slice::from_ref(&one)) {
            return Err(found(format!(
                "{} line {} holds a value from this copy's local files (its .env or config)",
                crate::style::clean(&hit.path),
                hit.line
            )));
        }
    }
    Ok(())
}

/// The arguments that add everything of the person's: not the local files
/// their setup brought, nor a repository inside this one.
fn adding(h: &Handed) -> Result<Vec<String>, Stuck> {
    let nested = untracked(h)?;
    let nested = nested.iter().filter_map(|p| p.strip_suffix('/'));
    let local = h.brought.iter().chain(&h.left_out);
    let left = nested.chain(local.map(|b| b.trim_end_matches('/')));
    Ok(["add", "-A", "--", ":(top)"]
        .into_iter()
        .map(str::to_string)
        .chain(left.map(|p| format!(":(top,exclude,literal){p}")))
        .chain([format!(":(top,exclude,glob)**/{CLAUDE_LOCAL}")])
        .collect())
}

/// A commit of everything in the copy now, beside its history: nothing in
/// the copy moves. HEAD itself when everything is committed.
fn snapshot(h: &Handed) -> Result<String, Stuck> {
    let wt = Path::new(&h.worktree);
    let failed = |why: &str| {
        Stuck::new(format!(
            "Git couldn't read what isn't committed in your copy ({why})."
        ))
    };
    let dir = home::state_dir().join("snapshots");
    home::private_dir(&dir).map_err(|e| failed(&e.to_string()))?;
    let index = dir.join(format!("{:016x}.index", rand::random::<u64>()));
    let real = read(wt, &["rev-parse", "--absolute-git-dir"])?;
    let with = |args: &[String]| -> Result<String, Stuck> {
        let mut c = theirs(wt);
        c.env("GIT_INDEX_FILE", &index).args(args);
        let s = run(c, LOCAL)?;
        if s.ok {
            Ok(s.text())
        } else {
            Err(failed(&last_line(&s.err)))
        }
    };
    let words = |a: &[&str]| -> Vec<String> { a.iter().map(|s| s.to_string()).collect() };
    let made = (|| {
        let head = read(wt, &["rev-parse", "HEAD"])?;
        if git::copy_index(&Path::new(&real).join("index"), &index).is_err() {
            with(&words(&["read-tree", "HEAD"]))?;
        }
        with(&adding(h)?)?;
        let tree = with(&words(&["write-tree"]))?;
        if tree == read(wt, &["rev-parse", "HEAD^{tree}"])? {
            return Ok(head);
        }
        let mut c = theirs(wt);
        for (k, v) in [
            ("NAME", "CoderHelm snapshot"),
            ("EMAIL", "run@coderhelm.invalid"),
        ] {
            c.env(format!("GIT_AUTHOR_{k}"), v)
                .env(format!("GIT_COMMITTER_{k}"), v);
        }
        c.args([
            "commit-tree",
            &tree,
            "-p",
            &head,
            "-m",
            "Before giving it back",
        ]);
        let s = run(c, LOCAL)?;
        if s.ok {
            Ok(s.text())
        } else {
            Err(failed(&last_line(&s.err)))
        }
    })();
    home::remove(&index);
    made
}

/// Commits what isn't committed yet, as the person.
fn commit(h: &Handed) -> Result<(), Stuck> {
    let wt = Path::new(&h.worktree);
    let args = adding(h)?;
    read(wt, &args.iter().map(String::as_str).collect::<Vec<_>>())?;
    match here(wt, &["diff", "--cached", "--quiet"])?.code {
        Some(0) => return Ok(()),
        Some(1) => {}
        _ => {
            return Err(Stuck::new(
                "Git couldn't read what isn't committed in your copy.",
            ))
        }
    }
    let (mut c, signs) = committing(wt)?;
    c.args([
        "-c",
        if signs {
            "commit.gpgsign=true"
        } else {
            "commit.gpgsign=false"
        },
    ])
    .args(["commit", "-q", "--no-verify", "-m"])
    .arg(format!("{}: my changes", h.ticket));
    let s = run(c, LOCAL)?;
    if s.ok {
        Ok(())
    } else {
        Err(Stuck::new(format!(
            "Git didn't commit your changes ({}).",
            last_line(&s.err)
        )))
    }
}

// ── The branch on GitHub ───────────────────────────────────────────────

/// A way to the repository with the person's own sign-in.
#[derive(Clone)]
pub struct Door {
    url: String,
    conf: Vec<String>,
    /// The person may be asked for a passphrase.
    asks: bool,
}

impl Door {
    fn git(&self, wt: &Path) -> Command {
        let mut c = theirs(wt);
        for kv in &self.conf {
            c.args(["-c", kv]);
        }
        if !self.asks {
            c.env("GIT_TERMINAL_PROMPT", "0");
            let set = |k: &str| std::env::var_os(k).is_some_and(|v| !v.is_empty());
            if !set("GIT_SSH_COMMAND")
                && !set("GIT_SSH")
                && setting(wt, "core.sshCommand").is_none()
            {
                c.env("GIT_SSH_COMMAND", "ssh -o BatchMode=yes");
            }
        }
        c
    }
}

pub const OFFLINE: &str = "GitHub can't be reached from here now.";
pub const NO_GIT: &str = "Git couldn't be started here.";
pub const NOT_SIGNED_IN: &str = "GitHub didn't accept this computer's git sign-in";
pub const NO_ACCESS: &str = "This computer's git sign-in can't open";

const SAFE: &str = "Your work is safe in your copy.";

/// What a failed talk with GitHub means.
fn github(repo: &str, err: &str) -> Stuck {
    let low = err.to_lowercase();
    let has = |ws: &[&str]| ws.iter().any(|w| low.contains(w));
    let said = err
        .lines()
        .filter_map(|l| l.trim().strip_prefix("remote:"))
        .map(|l| l.trim().trim_start_matches("error: "))
        .find(|l| l.chars().any(char::is_alphabetic))
        .map(last_line)
        .unwrap_or_default();
    // It answered, and will answer the same until something changes there.
    let refused = |why: &str| Stuck {
        why: format!("GitHub didn't accept the push{why}. {SAFE}"),
        said: said.clone(),
        later: true,
        ..Stuck::default()
    };
    if low.contains("push protection")
        || low.contains("contain secrets")
        || low.contains("gh013") && low.contains("secret")
    {
        return Stuck {
            ask: "GitHub refused this work because something in it looks like a secret. Help me find it and take it out of the history here, without losing the rest, and don't push.".into(),
            ..refused(", because something in it looks like a secret")
        };
    }
    if has(&["gh001", "file size limit"]) {
        return refused(", because a file is too large");
    }
    if has(&["protected branch", "gh006"]) {
        // Trying again now can't help; another day it is offered again.
        return Stuck {
            closed: true,
            why: format!("GitHub didn't accept the push, because the branch is protected. Ask somebody who can push to it, or keep it for now. {SAFE}"),
            ..refused("")
        };
    }
    if has(&["gh013", "rule violations"]) {
        return refused(", because of a rule of the repository");
    }
    if has(&["declined"]) {
        return refused("");
    }
    if has(&[
        "authentication failed",
        "could not read username",
        "could not read password",
        "permission denied",
        "permission to",
        "host key verification",
        "terminal prompts disabled",
        "403",
        "write access",
        "read only",
    ]) {
        return Stuck {
            later: true,
            ..Stuck::new(format!("{NOT_SIGNED_IN} for {repo}."))
        };
    }
    if has(&["not found", "does not exist"]) {
        return Stuck {
            later: true,
            ..Stuck::new(format!("{NO_ACCESS} {repo} on GitHub."))
        };
    }
    if has(&[
        "could not resolve",
        "couldn't connect",
        "failed to connect",
        "timed out",
        "unreachable",
        "connection",
        "early eof",
    ]) {
        return Stuck::new(OFFLINE);
    }
    Stuck::new(format!(
        "GitHub didn't answer as expected ({}).",
        last_line(err)
    ))
}

/// The branch's commit on GitHub; `None` when there is no such branch.
fn ask(door: &Door, wt: &Path, branch: &str) -> Result<Option<String>, String> {
    let want = format!("refs/heads/{branch}");
    let mut c = door.git(wt);
    c.args(["ls-remote", &door.url, &want]);
    let s = run(c, LOCAL).map_err(|s| s.why)?;
    if !s.ok {
        return Err(s.err);
    }
    let text = s.text();
    if text.is_empty() {
        return Ok(None);
    }
    text.lines()
        .filter_map(|l| l.split_once('\t'))
        .find(|(sha, name)| *name == want && up::looks_like_sha(sha))
        .map(|(sha, _)| Some(sha.to_string()))
        .ok_or_else(|| "an answer that isn't a branch".into())
}

/// The first way to `repo` that opens, with where `branch` is there: as the
/// clone is set up, over HTTPS with the person's git, with the GitHub CLI's
/// sign-in, over SSH. With a person to answer (`tty`), then one that may
/// ask for a passphrase. `wt`: the copy or a clone, or any folder. `push`:
/// only a way that may also write there counts, as anybody can read a public
/// repository.
pub fn door(
    wt: &Path,
    repo: &str,
    branch: &str,
    tty: bool,
    push: bool,
) -> Result<(Door, Option<String>), Stuck> {
    let https = format!("https://github.com/{repo}.git");
    let tail = repo.to_lowercase();
    let origin = setting(wt, "remote.origin.url").filter(|u| {
        let u = u
            .trim_end_matches('/')
            .trim_end_matches(".git")
            .to_lowercase();
        !u.starts_with("http")
            && u.strip_suffix(&tail)
                .is_some_and(|b| b.ends_with('/') || b.ends_with(':'))
    });
    let plain = |url: &str| Door {
        url: url.to_string(),
        conf: Vec::new(),
        asks: false,
    };
    let mut ways: Vec<Door> = origin.iter().map(|u| plain(u)).collect();
    ways.push(plain(&https));
    if let Some(gh) = crate::keystore::which("gh") {
        let gh = gh.to_string_lossy().replace('\'', r"'\''");
        ways.push(Door {
            conf: vec![
                "credential.https://github.com.helper=".into(),
                format!("credential.https://github.com.helper=!'{gh}' auth git-credential"),
            ],
            ..plain(&https)
        });
    }
    let ssh = origin.unwrap_or_else(|| format!("git@github.com:{repo}.git"));
    ways.push(plain(&ssh));
    if tty {
        ways.push(Door {
            asks: true,
            ..plain(&ssh)
        });
    }
    let (mut first, mut reads) = (None, None);
    for d in ways {
        let tried = ask(&d, wt, branch).and_then(|at| {
            if push {
                can_push(&d, wt, branch).inspect_err(|e| {
                    reads.get_or_insert_with(|| github(repo, e));
                })?;
            }
            Ok(at)
        });
        match tried {
            Ok(at) => return Ok((d, at)),
            Err(e) => {
                let s = github(repo, &e);
                // Nothing else gets through either.
                if s.why == OFFLINE {
                    return Err(s);
                }
                first.get_or_insert(s);
            }
        }
    }
    Err(reads.or(first).unwrap_or_default())
}

/// The branch got commits that aren't in what was pushed: whoever hears that
/// may write there.
fn moved_ahead(err: &str) -> bool {
    let low = err.to_lowercase();
    [
        "fetch first",
        "non-fast-forward",
        "cannot lock ref",
        "stale info",
    ]
    .iter()
    .any(|w| low.contains(w))
}

/// Asks GitHub whether this way may write there. Sends nothing.
fn can_push(door: &Door, wt: &Path, branch: &str) -> Result<(), String> {
    let mut c = door.git(wt);
    c.args(["push", "--dry-run", "--quiet", "--no-verify", &door.url]);
    c.arg(format!("HEAD:refs/heads/{branch}"));
    let s = run(c, LOCAL).map_err(|s| s.why)?;
    if s.ok || moved_ahead(&s.err) {
        Ok(())
    } else {
        Err(s.err)
    }
}

fn has(wt: &Path, sha: &str) -> bool {
    here(wt, &["cat-file", "-e", &format!("{sha}^{{commit}}")]).is_ok_and(|s| s.ok)
}

/// Whether `sha` is in what the copy at `wt` has. Yes also for a commit of
/// CoderHelm's with just the copy's files.
pub fn holds(wt: &Path, sha: &str) -> bool {
    let tree = |c: &str| read(wt, &["rev-parse", &format!("{c}^{{tree}}")]).ok();
    has(wt, sha)
        && (within(wt, sha, "HEAD").unwrap_or(false)
            || tree(sha).is_some_and(|t| tree("HEAD") == Some(t)))
}

/// Brings `sha` here, asking for `what` (a branch, or the commit itself).
/// Moves nothing in the copy or the clone.
pub fn fetch(door: &Door, wt: &Path, repo: &str, what: &str, sha: &str) -> Result<(), Stuck> {
    if has(wt, sha) {
        return Ok(());
    }
    let mut c = door.git(wt);
    c.args([
        "fetch",
        "--quiet",
        "--no-tags",
        "--no-recurse-submodules",
        "--no-write-fetch-head",
        &door.url,
        what,
    ]);
    let s = run(c, PUSH)?;
    if s.ok && has(wt, sha) {
        Ok(())
    } else {
        Err(github(repo, &s.err))
    }
}

/// Clones `repo` into `dir` with the person's sign-in, without its files.
pub fn clone(door: &Door, repo: &str, dir: &Path) -> Result<(), Stuck> {
    let up = dir.parent().unwrap_or(dir);
    home::private_dir(up)
        .map_err(|e| Stuck::new(format!("{} can't be written ({e}).", up.display())))?;
    let mut c = door.git(up);
    c.args([
        "clone",
        "--quiet",
        "--no-checkout",
        "--no-recurse-submodules",
        &door.url,
    ])
    .arg(dir);
    let s = run(c, PUSH)?;
    if s.ok {
        return Ok(());
    }
    // Half a clone would be taken for a whole one next time.
    home::remove_now(dir);
    Err(github(repo, &s.err))
}

/// Whether the branch's commit is only an earlier state of this copy: what
/// CoderHelm put there itself, or what the person went on from.
fn earlier(h: &Handed, wt: &Path, theirs: &str) -> Result<bool, Stuck> {
    if theirs == h.base_sha || theirs == h.sent || within(wt, theirs, from(h))? {
        return Ok(true);
    }
    if !up::looks_like_sha(&h.base_sha) || !within(wt, &h.base_sha, theirs)? {
        return Ok(false);
    }
    // CoderHelm's commits there have ids of their own. They are this copy's
    // when each has the files of one of its commits, in the same order: a
    // person's commit, also one that takes something back, breaks that.
    let trees = |to: &str| {
        let range = format!("{}..{to}", h.base_sha);
        read(wt, &["log", "--reverse", "--format=%T", &range])
    };
    let mine = trees(from(h))?;
    let mut mine = mine.lines();
    let there = trees(theirs)?;
    Ok(!there.is_empty() && there.lines().all(|t| mine.any(|m| m == t)))
}

/// Makes the copy's commit one the branch can move to without losing
/// anything of either side. Answers the commit the branch should have.
fn join(h: &Handed, wt: &Path, branch: &str, theirs: &str) -> Result<String, Stuck> {
    let head = read(wt, &["rev-parse", "HEAD"])?;
    if within(wt, theirs, &head)? {
        return Ok(head);
    }
    // Whether the copy still has all it began with, and all it gave before.
    // If not, the person took that out, and that is part of their work.
    let whole = within(wt, from(h), &head)? && (h.sent.is_empty() || within(wt, &h.sent, &head)?);
    if whole && within(wt, &head, theirs)? {
        return Ok(theirs.to_string());
    }
    let settle = |files: &str| {
        format!(
            "The branch {branch} on GitHub has newer commits (up to {}, already fetched here) that clash with the work in this copy{files}. Merge that commit here and settle the clashes with me. Keep both sides' intent, and don't push.",
            theirs.get(..12).unwrap_or(theirs)
        )
    };
    let (tree, message) = if earlier(h, wt, theirs)? {
        // The person rewrote what was there: theirs is what counts, and the
        // branch still only moves forward.
        let t = read(wt, &["rev-parse", &format!("{head}^{{tree}}")])?;
        (t, format!("{}: go on from my version", h.ticket))
    } else if !whole {
        return Err(Stuck::asking(
            "The run's branch has newer commits and your history was rewritten, so git can't join them by itself.",
            settle(""),
        ));
    } else {
        let s = here(
            wt,
            &[
                "merge-tree",
                "--write-tree",
                "--name-only",
                "--no-messages",
                &head,
                theirs,
            ],
        )?;
        let text = s.text();
        let mut l = text.lines();
        let tree = l.next().unwrap_or_default().to_string();
        match s.code {
            Some(0) if up::looks_like_sha(&tree) => {
                (tree, format!("Join the newer commits on {branch}"))
            }
            Some(1) if up::looks_like_sha(&tree) => {
                let files: BTreeSet<String> = l
                    .take_while(|l| !l.is_empty())
                    .map(str::to_string)
                    .collect();
                let files: Vec<String> = files.into_iter().collect();
                return Err(Stuck::asking(
                    format!(
                        "The run's branch has newer commits that clash with yours in {}.",
                        names(&files)
                    ),
                    settle(&format!(", in {}", names(&files))),
                ));
            }
            _ => {
                return Err(Stuck::asking(
                    "The run's branch has newer commits, and git here couldn't join them.",
                    settle(""),
                ))
            }
        }
    };
    let (mut c, signs) = committing(wt)?;
    c.args([
        "commit-tree",
        &tree,
        "-p",
        &head,
        "-p",
        theirs,
        "-m",
        &message,
    ]);
    if signs {
        c.arg("-S");
    }
    let s = run(c, LOCAL)?;
    let made = s.text();
    if !s.ok || !up::looks_like_sha(&made) {
        return Err(Stuck::new(format!(
            "Git couldn't join the branch's newer commits ({}).",
            last_line(&s.err)
        )));
    }
    // Forward only, and never over a file that isn't in git.
    let s = here(
        wt,
        &[
            "merge",
            "--quiet",
            "--ff-only",
            "--no-overwrite-ignore",
            &made,
        ],
    )?;
    if !s.ok {
        return Err(Stuck::new(format!(
            "The branch's newer commits couldn't be joined ({}).",
            last_line(&s.err)
        )));
    }
    Ok(made)
}

/// A branch name that is only that.
pub fn plain_ref(b: &str) -> bool {
    !b.is_empty()
        && b.len() < 250
        && !b.starts_with(['-', '/', '.'])
        && !b.contains("..")
        && !b.ends_with(".lock")
        && !matches!(b, "HEAD" | "main" | "master")
        && b.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '/' | '-'))
}

/// Puts the copy's work on `branch` and reads it back. Answers the copy's
/// own commit, which the branch holds; the branch may be further on.
fn put(h: &Handed, branch: &str, tty: bool) -> Result<String, Stuck> {
    push(h, branch, tty)?;
    read(Path::new(&h.worktree), &["rev-parse", "HEAD"])
}

/// A run's work is never pushed to the repository's default branch, nor to
/// one that can't be told from it.
fn not_the_default(door: &Door, wt: &Path, repo: &str, branch: &str) -> Result<(), Stuck> {
    let mut c = door.git(wt);
    c.args(["ls-remote", "--symref", &door.url, "HEAD"]);
    let s = run(c, LOCAL)?;
    if !s.ok {
        return Err(github(repo, &s.err));
    }
    let text = s.text();
    let default = text
        .lines()
        .filter_map(|l| l.strip_prefix("ref: refs/heads/")?.strip_suffix("\tHEAD"))
        .next();
    match default {
        Some(d) if d != branch => Ok(()),
        Some(_) => Err(Stuck::new(format!(
            "`{branch}` is the repository's default branch, and CoderHelm never writes to it. Nothing was pushed."
        ))),
        None => Err(Stuck::new(
            "GitHub didn't say which branch is the repository's default one, so nothing was pushed.",
        )),
    }
}

fn push(h: &Handed, branch: &str, tty: bool) -> Result<(), Stuck> {
    let wt = Path::new(&h.worktree);
    if !plain_ref(branch) {
        return Err(Stuck::new(
            "The run's branch has a name that can't be used here.",
        ));
    }
    let whole = format!("refs/heads/{branch}");
    let (door, mut at) = door(wt, &h.repo, branch, tty, true)?;
    not_the_default(&door, wt, &h.repo, branch)?;
    for _ in 0..3 {
        let want = match &at {
            Some(theirs) => {
                fetch(&door, wt, &h.repo, &whole, theirs)?;
                join(h, wt, branch, theirs)?
            }
            None => read(wt, &["rev-parse", "HEAD"])?,
        };
        let mut said = None;
        if at.as_deref() != Some(want.as_str()) {
            let mut c = door.git(wt);
            c.args(["push", "--quiet", "--no-verify", &door.url]);
            c.arg(format!("{want}:{whole}"));
            said = Some(run(c, PUSH)?).filter(|s| !s.ok).map(|s| s.err);
        }
        // What GitHub has now, not what the push said: one that failed may
        // have arrived all the same.
        at = ask(&door, wt, branch).map_err(|e| {
            let s = github(&h.repo, said.as_deref().unwrap_or(&e));
            Stuck {
                why: format!("The run's branch couldn't be read back. {}", s.why),
                ..s
            }
        })?;
        if let Some(now) = &at {
            if *now == want {
                return Ok(());
            }
            fetch(&door, wt, &h.repo, &whole, now)?;
            if within(wt, &want, now)? {
                return Ok(());
            }
        }
        // Somebody else's commits came first: joined, and tried again.
        let moved = said.as_deref().is_some_and(moved_ahead);
        match said {
            Some(e) if !moved => return Err(github(&h.repo, &e)),
            None => {
                return Err(Stuck::new(
                    "Your work was pushed, but GitHub doesn't show it on the run's branch.",
                ))
            }
            _ => {}
        }
    }
    Err(Stuck::new(
        "The run's branch keeps getting new commits. Try again in a moment.",
    ))
}

// ── Giving it back ─────────────────────────────────────────────────────

/// Why nothing with changes can go back to this server yet.
pub const NOT_YET: &str =
    "CoderHelm can't take changes back for this run yet, so your work stays here.";

/// Asks the server whose the run is and which branch its work goes to.
/// Changes nothing there. `Err`: it isn't the person's any more, or it
/// can't be asked.
fn whose(api: &Api, dev: &str, h: &mut Handed) -> Result<Whose, Stuck> {
    match handover::whose(api, dev, &h.run_id) {
        Ok(Some(s)) => {
            if handover::note_whose(h, &s) {
                if h.push_to != s.push_to {
                    h.push_to = s.push_to;
                    handover::save(h);
                }
                return Ok(Whose::Theirs(s.no_push));
            }
            if s.whose == "yours" {
                return Err(aside());
            }
            if s.whose == "given_back" {
                return Ok(Whose::Back(crate::style::clean(&s.message)));
            }
            Err(Stuck {
                closed: true,
                ..Stuck::new(format!("{} {STAYS}", sentence(&s.message)))
            })
        }
        // An older server can't say, so nothing is pushed to it.
        Ok(None) => {
            h.push_to.clear();
            Ok(Whose::Theirs(None))
        }
        Err(ApiError::Refused { body, .. }) => Err(Stuck::new(sentence(&body.message))),
        Err(e) => Err(Stuck::new(format!(
            "CoderHelm can't be reached ({}).",
            e.code()
        ))),
    }
}

/// Whose the run is ([`whose`]).
enum Whose {
    /// The person's; why there is no branch, when there is none.
    Theirs(Option<NoPush>),
    /// Given back already, in the server's words.
    Back(String),
}

const STAYS: &str = "What you have in your copy stays there.";

/// For a copy of an earlier takeover.
fn aside() -> Stuck {
    Stuck {
        closed: true,
        ..Stuck::new(format!("The run went on without this copy. {STAYS}"))
    }
}

/// Somebody else's words as one clean sentence.
fn sentence(m: &str) -> String {
    let m = crate::style::clean(m.trim());
    let dot = if m.is_empty() || m.ends_with(['.', '!', '?']) {
        ""
    } else {
        "."
    };
    format!("{m}{dot}")
}

/// Whether the work can go back, before the person is asked: `Err` says why
/// not. Nothing changes anywhere.
pub fn can_go(api: &Api, dev: &str, h: &mut Handed) -> Result<(), Stuck> {
    match whose(api, dev, h)? {
        Whose::Theirs(_) if !h.push_to.is_empty() => Ok(()),
        Whose::Theirs(no) => Err(Stuck::no_branch(no)),
        Whose::Back(m) => Err(Stuck {
            closed: true,
            ..Stuck::new(format!("{} {STAYS}", sentence(&m)))
        }),
    }
}

/// What to say once it is back: who goes on, where, and the way back.
pub fn closing(h: &Handed) -> String {
    // Given back unchanged, `sent` is the commit it started from.
    let went = !h.sent.is_empty() && h.sent != h.base_sha && !h.push_to.is_empty();
    let next = match (went, h.planning) {
        (true, true) => format!(
            "Your work is on {}. CoderHelm plans what is left on top of it.",
            h.push_to
        ),
        (true, false) => format!("CoderHelm goes on from {}.", h.push_to),
        (false, true) => "CoderHelm goes on planning.".to_string(),
        (false, false) => "CoderHelm goes on.".to_string(),
    };
    let kept = match only_here(h) {
        Ok(v) if v.is_empty() => String::new(),
        Ok(v) => {
            let v: Vec<String> = v.into_iter().flat_map(|(_, f)| f).collect();
            format!(
                "\nOnly in your copy, which stays for that at {}: {}",
                h.worktree,
                names(&v)
            )
        }
        Err(_) => format!("\nYour copy stays at {}.", h.worktree),
    };
    format!(
        "{next}\nTo take it over again: coderhelm takeover {}, or t in the list.{kept}",
        h.ticket
    )
}

/// The steps, said as they begin.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    Looking,
    Pushing,
    Telling,
}

impl Step {
    pub fn words(self) -> &'static str {
        match self {
            Step::Looking => "Checking your work",
            Step::Pushing => "Putting your work on the run's branch",
            Step::Telling => "Giving it back to CoderHelm",
        }
    }
}

/// Gives the run back with everything in its copy. `tty`: somebody can
/// answer a question of git's. Answers what to tell the person.
pub fn give(
    api: &Api,
    dev: &str,
    h: &mut Handed,
    note: &str,
    tty: bool,
    say: &dyn Fn(Step),
) -> Result<String, Stuck> {
    say(Step::Looking);
    // Put aside since it was read, by a round that began here meanwhile.
    if let Some(now) = handover::again(h) {
        h.over = now.over;
    }
    if let Some(s) = look(h).stuck {
        return Err(s);
    }
    let wt = PathBuf::from(&h.worktree);
    // Everything is read before anything is written, here or there.
    let now = snapshot(h)?;
    // Nothing the person did, and nothing of the run's that is only here.
    let nothing = now == from(h);
    let bare = nothing && now == h.base_sha;
    let no_push = match whose(api, dev, h)? {
        Whose::Theirs(no) => no,
        // The yes to an earlier try was lost on its way here.
        Whose::Back(_) if bare || now == h.sent => return Ok(done(h, nothing, &now)),
        Whose::Back(m) => {
            return Err(Stuck {
                closed: true,
                ..Stuck::new(format!("{} {STAYS}", sentence(&m)))
            })
        }
    };
    let mut pushed = None;
    if bare {
        // The branch as it is, when there is one. Nothing is pushed.
        if !h.push_to.is_empty() {
            pushed = as_it_is(h, &now, tty);
        }
    } else if h.push_to.is_empty() {
        return Err(Stuck::no_branch(no_push));
    } else {
        checked(h, &now)?;
        commit(h)?;
        // Read again when what was committed isn't what was read.
        let head = read(&wt, &["rev-parse", "HEAD"])?;
        let tree = |c: &str| read(&wt, &["rev-parse", &format!("{c}^{{tree}}")]);
        if head != now && tree(&head)? != tree(&now)? {
            checked(h, &head)?;
        }
        say(Step::Pushing);
        pushed = Some(put(h, &h.push_to, tty)?);
    }
    if let Some(head) = &pushed {
        h.sent.clone_from(head);
        handover::save(h);
    }
    let pushed = pushed.map(|head| Pushed {
        repo: h.repo.clone(),
        branch: h.push_to.clone(),
        head,
    });
    say(Step::Telling);
    let post = HandedPost {
        kind: HandedKind::GiveBack,
        round: h.round,
        base_sha: h.base_sha.clone(),
        diff_hash: up::diff_hash(&[]),
        commits: Vec::new(),
        pushed,
        note: note.trim().chars().take(NOTE_MAX).collect(),
        answers: Some(h.question.clone()),
        from_branch: h.from_branch,
    };
    let there = if bare {
        String::new()
    } else {
        format!(" Your work is on the branch {} and still here.", h.push_to)
    };
    let answer: Result<HandedAnswer, ApiError> =
        api.call(dev, &handover::path_of(&h.run_id, "handed"), &post);
    match answer {
        Ok(a) if a.verdict == Verdict::Accepted => {
            let m = done(h, nothing, &now);
            // Work on the branch brings its note along; alone it is said to
            // the run.
            if post.pushed.is_none() && !post.note.is_empty() {
                let words = runner_api::steer::SayPost {
                    text: post.note.clone(),
                    ..Default::default()
                };
                let r: Result<serde_json::Value, ApiError> =
                    api.call(dev, &handover::path_of(&h.run_id, "say"), &words);
                if r.is_err() {
                    return Ok(format!(
                        "{m}\nYour note couldn't be sent, so say it again: {}",
                        post.note
                    ));
                }
            }
            Ok(m)
        }
        // Anything but a yes: the run stays with the person.
        Ok(a) => {
            if h.question != a.question {
                h.question.clone_from(&a.question);
                handover::save(h);
            }
            let why: Vec<String> = a.notes.iter().map(|n| sentence(&n.message)).collect();
            let why = if why.is_empty() {
                sentence(&a.message)
            } else {
                why.join(" ")
            };
            Err(Stuck::new(format!(
                "CoderHelm didn't take it back. {why}{there}"
            )))
        }
        Err(ApiError::Refused { body, .. }) => {
            Err(Stuck::new(format!("{}{there}", sentence(&body.message))))
        }
        Err(ApiError::EpochMoved) => Err(Stuck::new(format!(
            "CoderHelm says this run isn't with you any more.{there}"
        ))),
        Err(e) => Err(Stuck::new(format!(
            "CoderHelm can't be reached ({}).{there} Give it back again when you're online.",
            e.code()
        ))),
    }
}

/// The commit the branch holds of a copy nothing was done in, when there is
/// a branch that holds it.
fn as_it_is(h: &Handed, now: &str, tty: bool) -> Option<String> {
    let wt = Path::new(&h.worktree);
    if !plain_ref(&h.push_to) {
        return None;
    }
    let (door, at) = door(wt, &h.repo, &h.push_to, tty, false).ok()?;
    let at = at?;
    fetch(
        &door,
        wt,
        &h.repo,
        &format!("refs/heads/{}", h.push_to),
        &at,
    )
    .ok()?;
    within(wt, now, &at).ok()?.then(|| now.to_string())
}

/// Writes down that CoderHelm took it, and answers what to say.
fn done(h: &mut Handed, nothing: bool, now: &str) -> String {
    log::event("handed_back", &[("run", &h.run_id)]);
    h.given = true;
    h.over.clear();
    h.given_at = chrono::Utc::now().to_rfc3339();
    let m = if nothing {
        "is back with CoderHelm. Nothing had changed."
    } else {
        "is back with CoderHelm, with your work."
    };
    let m = format!("{} {m}\n{}", h.ticket, closing(h));
    if h.sent.is_empty() {
        h.sent = now.to_string();
    }
    handover::save(h);
    handover::forget_brief(h);
    m
}

/// Removes the copies whose work CoderHelm took [`KEEP_DAYS`] days ago and
/// that have had nothing new since. Any doubt keeps one.
pub fn sweep() -> u32 {
    let mut n = 0;
    for mut h in handover::all() {
        let old = chrono::DateTime::parse_from_rfc3339(&h.given_at)
            .is_ok_and(|t| chrono::Utc::now().timestamp() - t.timestamp() > KEEP_DAYS * 86_400);
        if !h.given || h.sent.is_empty() || !old {
            continue;
        }
        let Some(_seat) = crate::take_session::guard(&h.run_id) else {
            continue;
        };
        let wt = Path::new(&h.worktree);
        // The branch may have gone on past the copy; never the other way.
        let same = snapshot(&h).is_ok_and(|now| within(wt, &now, &h.sent).unwrap_or(false));
        if !same || handover::others_changed(&h) {
            continue;
        }
        let held = match only_here(&h) {
            Ok(v) => {
                let v: Vec<String> = v.into_iter().flat_map(|(_, f)| f).collect();
                names(&v)
            }
            Err(_) => "something git can't read".into(),
        };
        if held.is_empty() {
            handover::drop_copy(&h);
            n += 1;
        } else if h.held != held {
            crate::runlog::write(
                &h.run_id,
                "kept",
                &format!(
                    "Its copy stays at {}: {held} is nowhere else. Remove the folder when you don't need it.",
                    h.worktree
                ),
            );
            h.held = held;
            handover::save(&h);
        }
    }
    crate::take_session::sweep_briefs();
    n
}

#[cfg(test)]
#[path = "give_tests.rs"]
mod tests;
