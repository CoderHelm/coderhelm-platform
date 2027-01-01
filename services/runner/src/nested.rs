//! The repositories inside a run's copy: submodules, ones the run cloned and
//! ones it made. Nothing under a copy is moved, renamed or stripped of its
//! `.git` here. The files of a repository made in the copy are part of the
//! run's change ([`made_and_others`], [`tree_of`]). Work in any other isn't,
//! so unless its own remote is known to have it the copy stays where it is,
//! whole ([`stays`]).
//!
//! What such a repository says is only read: its objects, and its branches as
//! text. Its settings never are, and nothing outside the copy is.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use runner_api::project::{is_brought, own_env_file};

use crate::copies::{self, Copy};
use crate::git::{self, GitError};
use crate::home;

const FAILED: GitError = GitError { class: "failed" };

/// The tree without files.
pub const NO_FILES: &str = "4b825dc642cb6eb9a060e54bf8d69288fbee4904";

/// What is at a path in the copy.
#[derive(Debug, PartialEq, Eq)]
enum Place {
    Nothing,
    Folder,
    /// A link, there or on the way, or a file: it may lead out of the copy.
    Other,
}

fn place(worktree: &Path, rel: &str) -> Place {
    let mut at = worktree.to_path_buf();
    for part in Path::new(rel).components() {
        let std::path::Component::Normal(part) = part else {
            return Place::Other;
        };
        at.push(part);
        match std::fs::symlink_metadata(&at) {
            Ok(m) if m.is_dir() => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Place::Nothing,
            _ => return Place::Other,
        }
    }
    Place::Folder
}

fn is_dir(p: &Path) -> bool {
    std::fs::symlink_metadata(p).is_ok_and(|m| m.is_dir())
}

fn is_file(p: &Path) -> bool {
    std::fs::symlink_metadata(p).is_ok_and(|m| m.is_file())
}

fn is_there(p: &Path) -> bool {
    !matches!(std::fs::symlink_metadata(p), Err(e) if e.kind() == std::io::ErrorKind::NotFound)
}

/// Whether the repository `n` in the copy was made there (`git init`, or a
/// tool that starts a project): it comes from nowhere else, so it has no
/// remote. Read from its settings as text; one that can't be read, or that
/// names other files, counts as somebody else's.
fn made_there(worktree: &Path, n: &str) -> bool {
    let git = worktree.join(n).join(".git");
    let config = git.join("config");
    if place(worktree, n) != Place::Folder || !is_dir(&git) || !is_file(&config) {
        return false;
    }
    if left_out_there(&git).is_none() {
        return false;
    }
    std::fs::read_to_string(config).is_ok_and(|c| {
        !c.to_ascii_lowercase().lines().any(|l| {
            let l = l.trim_start();
            l.starts_with("[remote") || l.starts_with("[include") || l.starts_with("[url")
        })
    })
}

/// What the repository with the git folder `git` leaves out by a list that is
/// only there, as text. `None` when that can't be read.
fn left_out_there(git: &Path) -> Option<Vec<u8>> {
    let (info, list) = (git.join("info"), git.join("info/exclude"));
    if !is_there(&info) {
        return Some(Vec::new());
    }
    if !is_dir(&info) {
        return None;
    }
    match is_there(&list) {
        true if is_file(&list) => std::fs::read(&list).ok(),
        true => None,
        false => Some(Vec::new()),
    }
}

/// The files of the repository `n`, made in the copy, for the copy's own git:
/// with an index of its own, and with what `n` leaves out left out.
struct Files<'a> {
    c: &'a Copy,
    n: &'a str,
    index: PathBuf,
    /// The list that `n` has itself.
    left_out: PathBuf,
    /// The same after the person's own, which counts in every repository here.
    rules: PathBuf,
}

/// The person's own list of what git ignores in every repository, as text.
fn persons_rules(worktree: &Path) -> Vec<u8> {
    let set = ["config", "--type=path", "--get", "core.excludesFile"];
    let set = git::out(worktree, &set).unwrap_or_default();
    let file = match set.trim() {
        "" => std::env::var_os("XDG_CONFIG_HOME")
            .filter(|d| !d.is_empty())
            .map_or_else(|| home::user_home().join(".config"), PathBuf::from)
            .join("git/ignore"),
        at => worktree.join(at),
    };
    std::fs::read(file).unwrap_or_default()
}

impl Drop for Files<'_> {
    fn drop(&mut self) {
        home::remove(&self.index);
        home::remove(&self.left_out);
        home::remove(&self.rules);
    }
}

impl<'a> Files<'a> {
    fn of(c: &'a Copy, n: &'a str) -> Result<Files<'a>, GitError> {
        let name = format!("nested-{:016x}", rand::random::<u64>());
        let files = Files {
            c,
            n,
            index: c.own.join(&name),
            left_out: c.own.join(format!("{name}.exclude")),
            rules: c.own.join(format!("{name}.rules")),
        };
        let says = left_out_there(&c.worktree.join(n).join(".git")).ok_or(FAILED)?;
        home::write_private(&files.left_out, &says).map_err(|_| FAILED)?;
        let rules = [&persons_rules(&c.worktree)[..], b"\n", &says].concat();
        home::write_private(&files.rules, &rules).map_err(|_| FAILED)?;
        Ok(files)
    }

    fn cmd(&self, args: &[&str]) -> std::process::Command {
        let rules = format!("core.excludesFile={}", self.rules.display());
        let mut c = git::cmd(Some(&self.c.worktree));
        c.env("GIT_INDEX_FILE", &self.index)
            .env("GIT_WORK_TREE", self.c.worktree.join(self.n))
            .args(["-c", &rules])
            .args(args);
        c
    }

    fn ask(&self, args: &[&str]) -> Result<String, GitError> {
        let out = git::run(self.cmd(args))?;
        Ok(String::from_utf8_lossy(&out.stdout).to_string())
    }

    /// Its index has what `commit` of the copy has there.
    fn start_from(&self, commit: &str) -> Result<(), GitError> {
        let said = git::out(&self.c.worktree, &["ls-tree", "-z", commit, "--", self.n])?;
        let tree = said.strip_prefix("040000 tree ");
        let tree = tree.and_then(|t| t.split_once('\t'));
        let tree = tree.map_or(NO_FILES, |(id, _)| id);
        self.ask(&["read-tree", tree]).map(|_| ())
    }

    /// What isn't in its index and is not left out; a repository ends in a
    /// slash.
    fn others(&self) -> Result<Vec<String>, GitError> {
        let all = self.ask(&["ls-files", "-z", "--others", "--exclude-standard"])?;
        Ok(entries(&all))
    }

    /// The repositories in it, named from there. Asked before anything is in
    /// the index, so one that is in the copy's own index, or is not yet, says
    /// the same.
    fn inside(&self) -> Result<Vec<String>, GitError> {
        let all = self.others()?.into_iter();
        Ok(all
            .filter_map(|p| p.strip_suffix('/').map(str::to_string))
            .collect())
    }

    /// What is left out of it that the copy's base doesn't have, named from the
    /// copy: by its own list, and files with environment values that nothing
    /// says are ignored.
    fn left_out(&self) -> Result<(Vec<String>, Vec<String>), GitError> {
        self.start_from(base_of(self.c))?;
        let by = format!("--exclude-from={}", self.left_out.display());
        let listed = self.ask(&["ls-files", "-z", "--others", "-i", &by, "--directory"])?;
        let named = |f: &String| format!("{}/{f}", self.n);
        let mut listed: Vec<String> = entries(&listed).iter().map(named).collect();
        // git also names a folder whose files are all left out, each by a rule
        // of its own: a later file in it may be meant for the change.
        let dirs: Vec<String> = listed
            .iter()
            .filter(|f| f.ends_with('/'))
            .cloned()
            .collect();
        let dirs = self.listed(&dirs)?;
        listed.retain(|f| !f.ends_with('/') || dirs.contains(f));
        let env = self.others()?.into_iter().filter(|f| own_env_file(f));
        let mut env: Vec<String> = env.map(|f| named(&f)).collect();
        let ignored = ignored(&self.c.worktree, self.c, &env)?;
        env.retain(|f| !ignored.contains(f));
        Ok((listed, env))
    }

    /// Those of `paths` in it, named from the copy, that its own list leaves
    /// out, whether or not they are there.
    fn listed(&self, paths: &[String]) -> Result<Vec<String>, GitError> {
        let from = format!("{}/", self.n);
        let there = paths.iter().filter_map(|p| p.strip_prefix(&from));
        let there: Vec<String> = there.map(str::to_string).collect();
        if there.is_empty() {
            return Ok(Vec::new());
        }
        // Only that list: the names are asked about in an empty folder.
        let empty = self
            .c
            .own
            .join(format!("empty-{:016x}", rand::random::<u64>()));
        home::private_dir(&empty).map_err(|_| FAILED)?;
        let list = format!("core.excludesFile={}", self.left_out.display());
        let ask = ["check-ignore", "--no-index", "-z", "--stdin"];
        let mut asked = self.cmd(&[&["-c", &list], &ask[..]].concat());
        asked.env("GIT_WORK_TREE", &empty);
        let said = answered(self.c, &there, asked);
        home::remove(&empty);
        Ok(said?.iter().map(|f| format!("{from}{f}")).collect())
    }

    /// Those nobody here can read, named from there.
    fn unreadable(&self) -> Result<Vec<String>, GitError> {
        let new = ["--modified", "--others", "--exclude-standard"];
        let all = self.ask(&[&["ls-files", "-z"], &new[..]].concat())?;
        Ok(git::locked(&self.c.worktree.join(self.n), &all))
    }
}

/// The commit the copy was made at.
fn base_of(c: &Copy) -> &str {
    match c.base.is_empty() {
        true => "HEAD",
        false => &c.base,
    }
}

/// The folders with a `.git` whose files the copy's index has: taken in
/// before, or in the base commit.
fn with_files(worktree: &Path) -> Result<Vec<String>, GitError> {
    let mut dirs = BTreeSet::new();
    for f in entries(&git::out(worktree, &["ls-files", "-z"])?) {
        let mut at = f.as_str();
        while let Some((dir, _)) = at.rsplit_once('/') {
            if !dirs.insert(dir.to_string()) {
                break;
            }
            at = dir;
        }
    }
    let git = |d: &String| {
        place(worktree, d) == Place::Folder && is_there(&worktree.join(d).join(".git"))
    };
    Ok(dirs.into_iter().filter(git).collect())
}

/// The repositories in the copy whose files are part of the change, each before
/// what is in it, and the others: `nested`, the ones the copy's index has no
/// files of, and all it has. One whose files are in there is still taken in
/// when it got a remote since.
fn made_and_others(c: &Copy, nested: &[String]) -> Result<(Vec<String>, Vec<String>), GitError> {
    let worktree = &c.worktree;
    let (mut made, mut others) = (BTreeSet::new(), BTreeSet::new());
    let had = with_files(worktree)?;
    let mut todo: Vec<String> = nested.iter().chain(&had).cloned().collect();
    while let Some(n) = todo.pop() {
        if made.contains(&n) || others.contains(&n) {
            continue;
        }
        let git = worktree.join(&n).join(".git");
        let still = had.contains(&n) && is_dir(&git) && left_out_there(&git).is_some();
        if still || made_there(worktree, &n) {
            let inside = Files::of(c, &n)?.inside()?;
            todo.extend(inside.iter().map(|d| format!("{n}/{d}")));
            made.insert(n);
        } else {
            others.insert(n);
        }
    }
    Ok((made.into_iter().collect(), others.into_iter().collect()))
}

/// What is left out of the change now: what was before, and what the
/// repositories `made` leave out as they are. The second: their files with
/// environment values, which nothing says are ignored.
fn left_out(c: &Copy, made: &[String]) -> Result<(Vec<String>, Vec<String>), GitError> {
    let mut all = c.left_out.clone();
    all.retain(|f| !is_brought(f, made));
    let mut env: Vec<String> = all.iter().filter(|f| own_env_file(f)).cloned().collect();
    for n in made {
        let (listed, theirs) = Files::of(c, n)?.left_out()?;
        all.extend(listed);
        all.extend(theirs.iter().cloned());
        env.extend(theirs);
    }
    all.sort();
    all.dedup();
    Ok((all, env))
}

/// The repositories of the copy to take in as plain files, and the others, of
/// `nested` and those whose files are in the change already. Writes down what is
/// left out of them, which stays out when their git folders are gone.
pub fn taken_in(
    worktree: &Path,
    nested: &[String],
) -> Result<(Vec<String>, Vec<String>), GitError> {
    let Some(c) = copies::of(worktree) else {
        return Ok((Vec::new(), nested.to_vec()));
    };
    let (made, others) = made_and_others(&c, nested)?;
    let (all, env) = left_out(&c, &made)?;
    if !copies::set_left_out(worktree, all) {
        return Err(FAILED);
    }
    for f in &env {
        copies::say_env_file(worktree, f);
    }
    Ok((made, others))
}

/// Those of the files in `all` (a `-z` answer) that are left out of the change
/// as it is written down. What the copy's base has never is.
pub fn left_out_among(worktree: &Path, all: &str) -> Result<Vec<String>, GitError> {
    let held = copies::of(worktree).map(|c| c.left_out).unwrap_or_default();
    let mut out = entries(all);
    out.retain(|f| is_brought(f, &held));
    not_in_base(worktree, out)
}

/// Whether every new file in the copy is one that is left out of the change.
pub fn only_left_out(worktree: &Path) -> Result<bool, GitError> {
    let new = ["ls-files", "-z", "--others", "--exclude-standard"];
    let new = entries(&git::out(worktree, &new)?);
    let held = copies::of(worktree).map(|c| c.left_out).unwrap_or_default();
    for f in new.iter().filter(|f| !is_brought(f, &held)) {
        // One made in the copy may have nothing but such files.
        let Some(n) = f.strip_suffix('/').filter(|n| made_there(worktree, n)) else {
            return Ok(false);
        };
        let tree = tree_of(worktree, n)?;
        let all = git::out(worktree, &["ls-tree", "-r", "-z", "--name-only", &tree])?;
        let mut all = entries(&all).into_iter().map(|f| format!("{n}/{f}"));
        if !all.all(|f| is_brought(&f, &held)) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// `f`, one file or folder, as a pattern of git's that matches only that.
pub fn pattern(f: &str) -> String {
    let mut line = String::from("/");
    for c in f.chars() {
        if matches!(c, '\\' | '*' | '?' | '[' | ' ') {
            line.push('\\');
        }
        line.push(c);
    }
    line
}

fn not_in_base(worktree: &Path, mut paths: Vec<String>) -> Result<Vec<String>, GitError> {
    if let (false, Some(c)) = (paths.is_empty(), copies::of(worktree)) {
        let had = ["ls-tree", "-r", "-z", "--name-only", base_of(&c)];
        let had: BTreeSet<String> = entries(&git::out(worktree, &had)?).into_iter().collect();
        paths.retain(|f| !had.contains(f));
    }
    Ok(paths)
}

/// Which of `paths`, files that commits of the copy changed, are left out of
/// the change: also when the run committed them itself, or they are gone.
pub fn left_out_of(worktree: &Path, paths: &[String]) -> Result<Vec<String>, GitError> {
    let Some(c) = copies::of(worktree) else {
        return Ok(Vec::new());
    };
    let (made, _) = made_and_others(&c, &copies::nested(worktree)?)?;
    let (all, _) = left_out(&c, &made)?;
    let mut out: BTreeSet<String> = BTreeSet::new();
    for n in &made {
        let within = |p: &&String| is_brought(p, std::slice::from_ref(n));
        let inside: Vec<String> = paths.iter().filter(within).cloned().collect();
        out.extend(inside.iter().filter(|p| own_env_file(p)).cloned());
        out.extend(Files::of(&c, n)?.listed(&inside)?);
    }
    out.extend(paths.iter().filter(|p| is_brought(p, &all)).cloned());
    not_in_base(worktree, out.into_iter().collect())
}

/// Which of `paths` in the copy its own rules leave out, whether or not its
/// index has them.
fn ignored(worktree: &Path, c: &Copy, paths: &[String]) -> Result<Vec<String>, GitError> {
    if paths.is_empty() {
        return Ok(Vec::new());
    }
    let mut asked = git::cmd(Some(worktree));
    asked.args(["check-ignore", "--no-index", "-z", "--stdin"]);
    answered(c, paths, asked)
}

/// What `asked`, a `check-ignore`, says of `paths`.
fn answered(
    c: &Copy,
    paths: &[String],
    mut asked: std::process::Command,
) -> Result<Vec<String>, GitError> {
    let names = c.own.join(format!("names-{:016x}", rand::random::<u64>()));
    let said = names_from(&names, paths).and_then(|from| {
        asked.stdin(from);
        git::answer(asked)
    });
    home::remove(&names);
    let said = said?;
    // It ends with 1 when none is.
    if !matches!(said.status.code(), Some(0 | 1)) {
        return Err(FAILED);
    }
    Ok(entries(&String::from_utf8_lossy(&said.stdout)))
}

/// `paths` for a command that reads them, written to `file`.
fn names_from(file: &Path, paths: &[String]) -> Result<Stdio, GitError> {
    home::write_private(file, paths.join("\0").as_bytes()).map_err(|_| FAILED)?;
    Ok(std::fs::File::open(file).map_err(|_| FAILED)?.into())
}

/// The entries of a `-z` answer.
fn entries(all: &str) -> Vec<String> {
    let all = all.split('\0').filter(|f| !f.is_empty());
    all.map(str::to_string).collect()
}

/// The files of the repository `n`, made in the copy, as a tree in the copy's
/// own git, which reads nothing of the git folder in there but the list of what
/// is left out. What `n` or the copy leaves out, ones nobody can read, and
/// repositories inside `n` aren't in it, but for what the copy's last commit
/// has. Files with environment values still are ([`left_out_among`]).
pub fn tree_of(worktree: &Path, n: &str) -> Result<String, GitError> {
    let c = copies::of(worktree).ok_or(FAILED)?;
    let files = Files::of(&c, n)?;
    let but = |f: &String| format!(":(top,exclude,literal){f}");
    let left: Vec<String> = files.inside()?.iter().map(but).collect();
    files.start_from("HEAD")?;
    let had = entries(&files.ask(&["ls-files", "-z"])?);
    let had: BTreeSet<String> = had.into_iter().collect();
    let mut args = vec!["add", "-A", "--", ":(top)"];
    args.extend(left.iter().map(String::as_str));
    if let Err(e) = files.ask(&args) {
        // One file that can't be read doesn't keep the others out.
        let locked = files.unreadable()?;
        if locked.is_empty() {
            return Err(e);
        }
        let left: Vec<String> = locked.iter().map(but).collect();
        args.extend(left.iter().map(String::as_str));
        files.ask(&args)?;
        for f in &locked {
            copies::say_unreadable(worktree, &format!("{n}/{f}"));
        }
    }
    let new = entries(&files.ask(&["ls-files", "-z"])?).into_iter();
    let new = new.filter(|f| !had.contains(f)).map(|f| format!("{n}/{f}"));
    let out = ignored(worktree, &c, &new.collect::<Vec<_>>())?;
    let out = out.iter().filter_map(|f| f.strip_prefix(&format!("{n}/")));
    let out: Vec<String> = out.map(str::to_string).collect();
    if !out.is_empty() {
        let names = c.own.join(format!("names-{:016x}", rand::random::<u64>()));
        let gone = names_from(&names, &out).and_then(|from| {
            let mut gone = files.cmd(&["update-index", "--force-remove", "-z", "--stdin"]);
            gone.stdin(from);
            git::run(gone)
        });
        home::remove(&names);
        gone?;
    }
    Ok(files.ask(&["write-tree"])?.trim().to_string())
}

/// Something in a copy that would be lost with it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stays {
    /// Where, from the copy.
    pub at: String,
    pub why: &'static str,
}

const WORK: &str = "is a git repository of its own, with work that is nowhere else";
const UNREAD: &str = "is a git repository of its own that couldn't be read";
const LINK: &str = "is a link where the base commit has a git repository";
const NOT_FETCHED: &str = "has files, where the base commit has a git repository of its own";
const FILE: &str = "can't be read, so it isn't in the change";
const ENV: &str = "holds environment values, so it isn't in the change";

/// What is in the copy at `worktree`, isn't in the run's change, and isn't
/// known to be anywhere else.
pub fn stays(worktree: &Path) -> Result<Vec<Stays>, GitError> {
    let Some(c) = copies::of(worktree) else {
        return Ok(Vec::new());
    };
    let mut out = Vec::new();
    let mut say = |at: &str, why| {
        // Once the files of a repository the run made are in the index, git
        // finds one there both ways: it is said once.
        let it = Stays {
            at: at.to_string(),
            why,
        };
        if !out.contains(&it) {
            out.push(it);
        }
    };
    for f in git::unreadable(worktree)? {
        say(&f, FILE);
    }
    let (taken, _) = made_and_others(&c, &copies::nested(worktree)?)?;
    let mut env = left_out(&c, &taken)?.1;
    env.retain(|f| is_there(&worktree.join(f)));
    let ignored_now = ignored(worktree, &c, &env)?;
    for f in env.iter().filter(|f| !ignored_now.contains(f)) {
        say(f, ENV);
    }
    let mut todo = links(&git::out(worktree, &["ls-tree", "-r", "-z", base_of(&c)])?);
    let mut seen = BTreeSet::new();
    while let Some((commit, at)) = todo.pop() {
        seen.insert(at.clone());
        match place(worktree, &at) {
            Place::Nothing => continue,
            Place::Other => {
                say(&at, LINK);
                continue;
            }
            Place::Folder => {}
        }
        let dir = worktree.join(&at);
        if std::fs::read_dir(&dir).is_ok_and(|mut d| d.next().is_none()) {
            continue;
        }
        if !is_there(&dir.join(".git")) {
            say(&at, NOT_FETCHED);
            continue;
        }
        // Its own submodules are at what the commit given to it says.
        let look = Look::at(&c, &at);
        let read = look.and_then(|l| Ok((l.has_nothing_new(Some(&commit))?, l.links(&commit)?)));
        match read {
            Ok((same, more)) => {
                if !same {
                    say(&at, WORK);
                }
                todo.extend(more.into_iter().map(|(c, p)| (c, format!("{at}/{p}"))));
            }
            Err(_) => say(&at, UNREAD),
        }
    }
    let named = |git: PathBuf| {
        let at = git.parent()?.strip_prefix(worktree).ok()?;
        Some(at.to_string_lossy().to_string())
    };
    let gits = copies::gits(worktree);
    let mut all: Vec<String> = gits.into_iter().filter_map(named).collect();
    // Each before what is in it.
    all.sort();
    let ignored = ignored(worktree, &c, &all)?;
    // The ones whose files are in the change: made in the copy, as is every
    // repository around them.
    let mut made: Vec<&String> = Vec::new();
    for at in &all {
        let around = |r: &&String| at != *r && Path::new(at).starts_with(r);
        let mine = |r: &String| made.contains(&r) && !seen.contains(r);
        let taken = all.iter().filter(around).all(mine);
        if taken && !seen.contains(at) && !ignored.contains(at) && made_there(worktree, at) {
            made.push(at);
        }
    }
    for at in &made {
        match Files::of(&c, at).and_then(|f| f.unreadable()) {
            Ok(locked) => locked.iter().for_each(|f| say(&format!("{at}/{f}"), FILE)),
            Err(_) => say(at, UNREAD),
        }
    }
    for at in all.iter().filter(|at| !seen.contains(*at)) {
        let look = Look::at(&c, at);
        let same = look.and_then(|l| match made.contains(&at) {
            true => l.has_one_line(),
            false => l.has_nothing_new(None),
        });
        match same {
            Ok(true) => {}
            Ok(false) => say(at, WORK),
            Err(_) => say(at, UNREAD),
        }
    }
    out.sort_by(|a, b| a.at.cmp(&b.at));
    Ok(out)
}

/// The commit and the path of each submodule in the answer of `ls-tree -z`.
fn links(tree: &str) -> Vec<(String, String)> {
    let of = |l: &str| {
        let (what, path) = l.split_once('\t')?;
        let commit = what.strip_prefix("160000 commit ")?;
        Some((commit.trim().to_string(), path.to_string()))
    };
    tree.split('\0').filter_map(of).collect()
}

/// A repository in the copy, read through a git folder of the runner's own:
/// only the objects are the repository's.
struct Look {
    worktree: PathBuf,
    files: PathBuf,
    git: PathBuf,
    /// The runner's git folder for it, which goes with this.
    own: PathBuf,
}

impl Drop for Look {
    fn drop(&mut self) {
        home::remove(&self.own);
    }
}

impl Look {
    fn at(c: &Copy, rel: &str) -> Result<Look, GitError> {
        if place(&c.worktree, rel) != Place::Folder {
            return Err(FAILED);
        }
        let files = c.worktree.join(rel);
        let git = git_folder(c, &files).ok_or(FAILED)?;
        let plain = |f: &str| !is_there(&git.join(f)) || is_file(&git.join(f));
        let known = is_dir(&git.join("objects"))
            && is_dir(&git.join("refs"))
            && is_file(&git.join("HEAD"))
            && ["packed-refs", "shallow", "FETCH_HEAD"].iter().all(|f| plain(f))
            // A worktree of another repository.
            && !is_there(&git.join("commondir"))
            // Its branches are in there, and not as text.
            && !is_there(&git.join("reftable"));
        if !known {
            return Err(FAILED);
        }
        let own = c.own.join(format!("look-{:016x}", rand::random::<u64>()));
        let look = Look {
            worktree: c.worktree.clone(),
            files,
            git,
            own,
        };
        look.set_up().map_err(|_| FAILED)?;
        Ok(look)
    }

    fn set_up(&self) -> std::io::Result<()> {
        let put = |f: &str, what: &str| std::fs::write(self.own.join(f), what);
        std::fs::create_dir_all(self.own.join("objects/info"))?;
        std::fs::create_dir_all(self.own.join("refs"))?;
        put("HEAD", "ref: refs/heads/none\n")?;
        let names = match cfg!(target_os = "macos") {
            true => "\tignorecase = true\n\tprecomposeunicode = true\n",
            false => "",
        };
        put(
            "config",
            &format!("[core]\n\trepositoryformatversion = 0\n\tbare = false\n{names}"),
        )?;
        let objects = self.git.join("objects");
        put(
            "objects/info/alternates",
            &format!("{}\n", objects.display()),
        )?;
        if is_file(&self.git.join("shallow")) {
            std::fs::copy(self.git.join("shallow"), self.own.join("shallow"))?;
        }
        Ok(())
    }

    fn ask(&self, args: &[&str]) -> Result<String, GitError> {
        let mut c = git::cmd(Some(&self.worktree));
        c.env("GIT_DIR", &self.own)
            .env_remove("GIT_COMMON_DIR")
            .env("GIT_WORK_TREE", &self.files)
            .env("GIT_INDEX_FILE", self.own.join("index"))
            .args(args);
        git::run(c).map(|o| String::from_utf8_lossy(&o.stdout).to_string())
    }

    /// Its submodules at `commit`.
    fn links(&self, commit: &str) -> Result<Vec<(String, String)>, GitError> {
        Ok(links(&self.ask(&["ls-tree", "-r", "-z", commit])?))
    }

    /// Whether its files are as its last commit has them.
    fn is_clean(&self, head: Option<&str>) -> Result<bool, GitError> {
        self.ask(&["read-tree", head.unwrap_or("--empty")])?;
        let new = ["--modified", "--deleted", "--others", "--exclude-standard"];
        let new = self.ask(&[&["ls-files", "-z"], &new[..]].concat())?;
        Ok(new.is_empty())
    }

    /// Whether `known` leads to every one of `tips`.
    fn leads_to(&self, known: &[String], tips: &[String]) -> Result<bool, GitError> {
        if tips.is_empty() {
            return Ok(true);
        }
        // One of them that isn't there is an error; a known one may be missing.
        let mut there = vec!["rev-list", "--no-walk"];
        there.extend(tips.iter().map(String::as_str));
        self.ask(&there)?;
        let mut args = vec!["rev-list", "--ignore-missing", "-n", "1"];
        args.extend(tips.iter().map(String::as_str));
        args.push("--not");
        args.extend(known.iter().map(String::as_str));
        Ok(self.ask(&args)?.trim().is_empty())
    }

    /// The commits of its tags that it was at itself. The others came with the
    /// clone. All of its tags when that can't be told.
    fn own_tags(&self, said: &Refs) -> Result<Vec<String>, GitError> {
        let Some(was_at) = &said.was_at else {
            return Ok(said.tags.clone());
        };
        let mut own = Vec::new();
        for some in said.tags.chunks(500) {
            // Through the object of its own that a tag may have.
            let mut of = vec!["rev-list", "--no-walk"];
            of.extend(some.iter().map(String::as_str));
            let commits = self.ask(&of)?;
            let mine = commits.lines().filter(|c| was_at.contains(*c));
            own.extend(mine.map(str::to_string));
        }
        Ok(own)
    }

    /// Whether its remote has all that is in it: no changed file, and every
    /// commit on a branch leads from one that came from the remote. `given`:
    /// the commit its parent names, which was fetched.
    fn has_nothing_new(&self, given: Option<&str>) -> Result<bool, GitError> {
        let mut said = Refs::of(&self.git).ok_or(FAILED)?;
        said.known.extend(given.map(str::to_string));
        said.own.extend(self.own_tags(&said)?);
        Ok(self.is_clean(said.head.as_deref())? && self.leads_to(&said.known, &said.own)?)
    }

    /// Whether one made in the copy has nothing beside what is checked out,
    /// whose files are in the change.
    fn has_one_line(&self) -> Result<bool, GitError> {
        let mut said = Refs::of(&self.git).ok_or(FAILED)?;
        said.own.append(&mut said.tags);
        let head: Vec<String> = said.head.into_iter().collect();
        self.leads_to(&head, &said.own)
    }
}

/// The git folder of the repository at `files`: in it, or where the copy's
/// own submodules have theirs. Never one outside the copy.
fn git_folder(c: &Copy, files: &Path) -> Option<PathBuf> {
    let git = files.join(".git");
    if is_dir(&git) {
        return Some(git);
    }
    if !is_file(&git) {
        return None;
    }
    let says = std::fs::read_to_string(&git).ok()?;
    let to = files.join(says.trim().strip_prefix("gitdir: ")?);
    let to = to.canonicalize().ok()?;
    let mut ours = [c.own.join("modules"), c.worktree.clone()].into_iter();
    let inside = ours.any(|r| r.canonicalize().is_ok_and(|r| to != r && to.starts_with(r)));
    inside.then_some(to)
}

/// What a repository's branches say, read as text.
#[derive(Debug, Default)]
struct Refs {
    head: Option<String>,
    /// What its own branches, its stash and its checkout are at.
    own: Vec<String>,
    /// What its tags name: a commit, or an object of the tag's own.
    tags: Vec<String>,
    /// Every commit its checkout was at. `None` when it doesn't say, or when a
    /// tag may have come from a folder here.
    was_at: Option<BTreeSet<String>>,
    /// Commits that came from its remote, and not from a folder here.
    known: Vec<String>,
}

/// Whether a repository at `address` is on another machine. A folder may be
/// the repository itself, or go with the copy.
fn outside(address: &str) -> bool {
    let here = |host: &str| {
        let host = host.rsplit('@').next().unwrap_or(host).to_ascii_lowercase();
        let name = host.split(':').next().unwrap_or_default();
        name.is_empty() || name == "localhost" || name.starts_with("127.") || host.starts_with('[')
    };
    if let Some((scheme, rest)) = address.split_once("://") {
        let known = ["https", "http", "ssh", "git", "git+ssh", "ssh+git"];
        let host = rest.split('/').next().unwrap_or_default();
        return known.contains(&scheme.to_ascii_lowercase().as_str()) && !here(host);
    }
    // `git@github.com:larkspur/tool`; `helper::address` is another program's.
    address
        .split_once(':')
        .is_some_and(|(host, path)| !host.contains('/') && !path.starts_with(':') && !here(host))
}

/// Where a line of `FETCH_HEAD` says its commit came from.
fn fetched_from(line: &str) -> &str {
    let said = line.splitn(3, '\t').nth(2).unwrap_or_default();
    // `branch 'main' of <address>`: no branch has a space in its name.
    said.split_once("' of ")
        .map_or(said, |(_, from)| from)
        .trim()
}

/// Each remote in the settings `config`, and whether all its addresses are
/// [`outside`]. `None` when they aren't plain enough to tell.
fn remotes(config: &str) -> Option<Vec<(String, bool)>> {
    let mut all: Vec<(String, Vec<bool>)> = Vec::new();
    let mut remote = false;
    for l in config.lines() {
        let mut l = l.trim();
        if l.starts_with('[') {
            let low = l.to_ascii_lowercase();
            if low.starts_with("[include") || low.starts_with("[url") {
                return None;
            }
            remote = low.starts_with("[remote");
            if !remote {
                continue;
            }
            let name = l["[remote".len()..].trim_start().strip_prefix('"')?;
            let (name, rest) = name.split_once("\"]")?;
            if name.contains(['\\', '"']) {
                return None;
            }
            all.push((name.to_string(), Vec::new()));
            l = rest.trim();
        }
        let (key, address) = l.split_once('=').unwrap_or((l, ""));
        let key = key.trim().to_ascii_lowercase();
        if remote && (key == "url" || key == "pushurl") {
            let address = address.trim();
            let plain = !address.contains(['\\', '"', '#', ';']);
            all.last_mut()?.1.push(plain && outside(address));
        }
    }
    let of = |name: &str| {
        let mut said = all.iter().filter(|(n, _)| n == name).flat_map(|(_, a)| a);
        let some = said.clone().next().is_some();
        some && said.all(|a| *a)
    };
    let names: BTreeSet<&String> = all.iter().map(|(n, _)| n).collect();
    Some(names.into_iter().map(|n| (n.clone(), of(n))).collect())
}

fn commit_in(line: &str) -> Option<String> {
    let id = line.split_whitespace().next()?;
    let hex = id.len() >= 40 && id.chars().all(|c| c.is_ascii_hexdigit());
    hex.then(|| id.to_string())
}

impl Refs {
    /// `None` when they can't all be read.
    fn of(git: &Path) -> Option<Refs> {
        let text = |f: &str| match is_file(&git.join(f)) {
            true => std::fs::read_to_string(git.join(f)).ok(),
            false => Some(String::new()),
        };
        let mut all: Vec<(String, String)> = Vec::new();
        for l in text("packed-refs")?.lines() {
            let name = l.split_whitespace().nth(1);
            if let (Some(id), Some(name)) = (commit_in(l), name) {
                all.push((name.to_string(), id));
            }
        }
        let mut dirs = vec![git.join("refs")];
        while let Some(d) = dirs.pop() {
            for e in std::fs::read_dir(&d).ok()? {
                let p = e.ok()?.path();
                if is_dir(&p) {
                    dirs.push(p);
                    continue;
                }
                if !is_file(&p) {
                    return None;
                }
                let name = p.strip_prefix(git).ok()?.to_string_lossy().to_string();
                let says = std::fs::read_to_string(&p).ok()?;
                // One that names another branch has no commit of its own.
                all.retain(|(n, _)| *n != name);
                all.extend(commit_in(&says).map(|id| (name, id)));
            }
        }
        let mut refs = Refs::default();
        let head = text("HEAD")?;
        refs.head = match head.trim().strip_prefix("ref: ") {
            // One not born yet has no commit.
            Some(at) => all.iter().find(|(n, _)| n == at).map(|(_, id)| id.clone()),
            None => Some(commit_in(&head)?),
        };
        let config = match is_there(&git.join("config.worktree")) {
            true => None,
            false => remotes(&text("config")?),
        };
        let remotes = config.unwrap_or_default();
        let fetched = text("FETCH_HEAD")?;
        let (from_there, from_here): (Vec<&str>, Vec<&str>) =
            fetched.lines().partition(|l| outside(fetched_from(l)));
        refs.known
            .extend(from_there.into_iter().filter_map(commit_in));
        let all_outside =
            from_here.is_empty() && !remotes.is_empty() && remotes.iter().all(|(_, out)| *out);
        let log = git.join("logs/HEAD");
        if all_outside && is_file(&log) {
            let log = std::fs::read_to_string(&log).ok()?;
            let ids = |l: &str| l.split(' ').take(2).map(str::to_string).collect::<Vec<_>>();
            refs.was_at = Some(log.lines().flat_map(ids).collect());
        }
        // What a short history ends at came with it, from one of them.
        if all_outside {
            refs.known
                .extend(text("shallow")?.lines().filter_map(commit_in));
        }
        for (name, id) in all {
            match name.strip_prefix("refs/remotes/") {
                Some(at) => {
                    // The longest name: one may begin with another.
                    let of = |(n, _): &&(String, bool)| {
                        at.strip_prefix(n.as_str())
                            .is_some_and(|r| r.starts_with('/'))
                    };
                    let remote = remotes.iter().filter(of).max_by_key(|(n, _)| n.len());
                    if remote.is_some_and(|(_, out)| *out) {
                        refs.known.push(id);
                    }
                }
                None if name.starts_with("refs/tags/") => refs.tags.push(id),
                None => refs.own.push(id),
            }
        }
        refs.own.extend(refs.head.clone());
        Some(refs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::copies::tests::{comes_from_elsewhere, copy, files, put_in, repo};
    use crate::{kept, runlog};

    /// Git as a run uses it: nothing of the runner's.
    fn sh(at: &Path, args: &[&str]) -> String {
        let mut c = std::process::Command::new("git");
        c.arg("-C").arg(at);
        for v in [
            "GIT_DIR",
            "GIT_COMMON_DIR",
            "GIT_WORK_TREE",
            "GIT_INDEX_FILE",
        ] {
            c.env_remove(v);
        }
        c.env("GIT_CONFIG_GLOBAL", "/dev/null");
        c.args(["-c", "user.name=t", "-c", "user.email=t@t.test"]);
        let o = c.args(args).output().unwrap();
        assert!(o.status.success(), "{args:?}: {o:?}");
        String::from_utf8_lossy(&o.stdout).trim().to_string()
    }

    fn tree(wt: &Path, commit: &str) -> Vec<String> {
        let t = git::out(wt, &["ls-tree", "-r", "-z", "--name-only", commit]).unwrap();
        let t = t.split('\0').filter(|f| !f.is_empty());
        t.map(str::to_string).collect()
    }

    /// Where in the copy something would be lost.
    fn held(wt: &Path) -> Vec<String> {
        stays(wt).unwrap().into_iter().map(|s| s.at).collect()
    }

    /// A tool made a repository in the copy.
    fn made_in(wt: &Path, name: &str) -> PathBuf {
        let made = home::root().join("elsewhere").join(name);
        repo(&made);
        std::fs::rename(&made, wt.join(name)).unwrap();
        wt.join(name)
    }

    /// The run cloned a repository into its copy.
    fn cloned(wt: &Path, name: &str) -> PathBuf {
        let from = home::root().join("origin").join(name);
        repo(&from);
        let to = wt.join(name);
        std::fs::create_dir_all(to.parent().unwrap()).unwrap();
        let (from, at) = (from.to_string_lossy(), to.to_string_lossy());
        sh(&home::root(), &["clone", "-q", &from, &at]);
        sh(&to, &["config", "remote.origin.url", TOOL]);
        to
    }

    /// Where the clones say they are from.
    const TOOL: &str = "https://github.com/larkspur/tool";

    /// `parent`, a repository, gets the one at `made` as a submodule at `name`,
    /// with its git folder in `modules`: the commit it is at.
    fn submodule(parent: &Path, made: &Path, name: &str, modules: &Path) -> String {
        let head = sh(made, &["rev-parse", "HEAD"]);
        let (own, at) = (modules.join(name), parent.join(name));
        std::fs::create_dir_all(own.parent().unwrap()).unwrap();
        std::fs::create_dir_all(at.parent().unwrap()).unwrap();
        std::fs::rename(made.join(".git"), &own).unwrap();
        std::fs::rename(made, &at).unwrap();
        std::fs::write(at.join(".git"), format!("gitdir: {}\n", own.display())).unwrap();
        head
    }

    /// The base commit of the copy has the submodules at `names`.
    fn has_submodules(wt: &Path, names: &[(&str, &str)]) {
        for (name, commit) in names {
            let entry = format!("160000,{commit},{name}");
            git::out(wt, &["update-index", "--add", "--cacheinfo", &entry]).unwrap();
        }
        git::out(wt, &["commit", "-q", "-m", "with submodules"]).unwrap();
        let base = git::out(wt, &["rev-parse", "HEAD"]).unwrap();
        copies::remember(wt, base.trim()).unwrap();
        copies::note_submodules(wt);
    }

    fn commit_in(at: &Path) {
        std::fs::write(at.join("mine.txt"), "mine\n").unwrap();
        sh(at, &["add", "-A"]);
        sh(at, &["commit", "-q", "-m", "of the run's own"]);
    }

    /// A tool started a project with a repository of its own: its files are
    /// in every checkpoint and in the round's commits, now and after more
    /// work, and nothing of that repository's settings runs.
    #[test]
    fn the_files_of_a_repository_the_run_made_are_part_of_the_change() {
        let (_h, _clone, wt, base) = copy("copies-made");
        let ran = put_in(&wt, "apps/new");
        std::fs::write(wt.join("apps/new/.gitignore"), "out/\n").unwrap();
        std::fs::create_dir_all(wt.join("apps/new/out")).unwrap();
        std::fs::write(wt.join("apps/new/out/big.js"), "x\n").unwrap();
        // It holds another one made there, and one that was cloned.
        let _ = put_in(&wt, "deeper");
        std::fs::rename(wt.join("deeper"), wt.join("apps/new/deeper")).unwrap();
        let _ = put_in(&wt, "tools");
        comes_from_elsewhere(&wt.join("tools"));
        std::fs::rename(wt.join("tools"), wt.join("apps/new/deeper/tools")).unwrap();
        let cloned = ["apps/new/deeper/tools"];
        assert_eq!(held(&wt), cloned);
        let snap = git::snapshot(&wt, &home::run_dir().join("run_1"), "checkpoint").unwrap();
        let tree = tree(&wt, &snap);
        let there = |t: &[String]| -> Vec<String> {
            t.iter()
                .filter(|f| f.starts_with("apps"))
                .cloned()
                .collect()
        };
        let first = [
            "apps/new/.gitignore",
            "apps/new/a.txt",
            "apps/new/deeper/a.txt",
        ];
        assert_eq!(there(&tree), first);
        // Its own git folder is as it was.
        assert!(wt.join("apps/new/.git/config").exists());

        assert!(git::commit_all(&wt, "work").unwrap());
        assert_eq!(there(&files(&wt)), there(&tree));
        assert!(!git::commit_all(&wt, "work").unwrap(), "nothing is new");
        assert_eq!(held(&wt), cloned);
        // More work in it, and a file that goes.
        std::fs::write(wt.join("apps/new/b.txt"), "b\n").unwrap();
        std::fs::remove_file(wt.join("apps/new/a.txt")).unwrap();
        assert!(git::commit_all(&wt, "more").unwrap());
        let now = there(&files(&wt));
        let then = [
            "apps/new/.gitignore",
            "apps/new/b.txt",
            "apps/new/deeper/a.txt",
        ];
        assert_eq!(now, then);
        // Added and committed by the run itself, as a link to it.
        let _ = put_in(&wt, "tool");
        git::out(&wt, &["add", "tool"]).unwrap();
        git::out(&wt, &["commit", "-q", "-m", "with it"]).unwrap();
        assert!(git::commit_all(&wt, "work").unwrap());
        assert!(files(&wt).contains(&"tool/a.txt".to_string()));
        let _ = std::fs::remove_file(&ran);
        let up = crate::upload::commits(&wt, &base).unwrap();
        let sent = up.iter().flat_map(|c| c.files.iter());
        let sent: Vec<&str> = sent
            .filter(|f| f.content_b64.is_some())
            .map(|f| f.path.as_str())
            .collect();
        assert!(
            sent.contains(&"apps/new/b.txt") && sent.contains(&"tool/a.txt"),
            "{sent:?}"
        );
        assert!(!ran.exists());
    }

    /// What the copy's own rules leave out stays out of a repository made in
    /// it, though that one doesn't leave it out.
    #[test]
    fn what_the_copy_ignores_is_not_in_a_repository_made_there() {
        let (_h, _clone, wt, _) = copy("nested-ignored");
        std::fs::write(wt.join(".gitignore"), ".env\nnode_modules/\n").unwrap();
        git::commit_all(&wt, "rules").unwrap();
        put_in(&wt, "app");
        std::fs::write(wt.join("app/.env"), "KEY=x\n").unwrap();
        std::fs::create_dir_all(wt.join("app/node_modules/dates")).unwrap();
        std::fs::write(wt.join("app/node_modules/dates/index.js"), "x\n").unwrap();
        assert!(git::commit_all(&wt, "work").unwrap());
        let app: Vec<_> = files(&wt)
            .into_iter()
            .filter(|f| f.starts_with("app"))
            .collect();
        assert_eq!(app, ["app/a.txt"]);
        assert!(held(&wt).is_empty(), "{:?}", stays(&wt));
    }

    /// Twenty clones with work don't push the run's own patch out, and none is
    /// moved or changed: the copy stays, and says so once.
    #[test]
    fn clones_with_work_keep_the_copy_beside_the_runs_patch() {
        let (_h, clone, wt, base) = copy("nested-twenty");
        let work = [("larkspur/checkout", wt.as_path(), base.as_str())];
        assert!(kept::begins("run_1", "SHOP-1", &work));
        std::fs::write(wt.join("a.txt"), "changed\n").unwrap();
        let all: Vec<PathBuf> = (0..20).map(|n| cloned(&wt, &format!("c{n}"))).collect();
        all.iter().for_each(|c| commit_in(c));
        for _ in 0..2 {
            assert!(!crate::project::remove_worktree_of(&clone, &wt));
        }
        let (_, patch) = kept::newest("run_1", "SHOP-1", "larkspur/checkout").unwrap();
        let patch = std::fs::read_to_string(patch).unwrap();
        assert!(patch.contains("+changed"), "{patch}");
        assert_eq!(std::fs::read_dir(kept::dir()).unwrap().count(), 1);
        for c in &all {
            assert!(sh(c, &["log", "-1", "--format=%s"]).starts_with("of the run"));
            assert!(c.join("mine.txt").exists());
        }
        let (log, _) = runlog::read_from("run_1", 0);
        let said = log.iter().filter(|l| l.text.contains("so its copy stays"));
        assert_eq!(said.count(), 1, "{log:?}");
        let staying = kept::staying();
        assert_eq!(staying.len(), 1);
        assert!(staying[0].1.contains("17 more"), "{staying:?}");
    }

    /// A clone nothing was done in goes with its copy; one with a file, a
    /// commit, a stash or a branch its remote doesn't have keeps it.
    #[test]
    fn a_clone_its_remote_has_goes_with_the_copy() {
        let (_h, clone, wt, _) = copy("nested-clean");
        let ui = cloned(&wt, "ui");
        assert!(held(&wt).is_empty(), "{:?}", stays(&wt));
        std::fs::write(ui.join("a.txt"), "changed\n").unwrap();
        assert_eq!(held(&wt), ["ui"], "a file");
        sh(&ui, &["stash", "-q"]);
        assert_eq!(held(&wt), ["ui"], "a stash");
        sh(&ui, &["stash", "drop", "-q"]);
        assert!(held(&wt).is_empty());
        sh(&ui, &["checkout", "-q", "-b", "more"]);
        commit_in(&ui);
        sh(&ui, &["checkout", "-q", "main"]);
        assert_eq!(held(&wt), ["ui"], "another branch");
        let there = home::root().join("origin/ui");
        let there = format!("url.{}.insteadOf={TOOL}", there.display());
        sh(&ui, &["-c", &there, "push", "-q", "origin", "more"]);
        assert!(held(&wt).is_empty(), "it was pushed");
        // As a tool fetches one: a single commit.
        let from = format!("file://{}", home::root().join("origin/ui").display());
        let at = wt.join("lib").to_string_lossy().to_string();
        sh(&wt, &["clone", "-q", "--depth", "1", &from, &at]);
        assert_eq!(held(&wt), ["lib"], "it came from a folder");
        sh(&wt.join("lib"), &["config", "remote.origin.url", TOOL]);
        assert!(held(&wt).is_empty(), "{:?}", stays(&wt));
        // Or without any branch.
        let one = wt.join("one");
        std::fs::create_dir_all(&one).unwrap();
        sh(&one, &["init", "-q", "-b", "main"]);
        sh(&one, &["remote", "add", "origin", &from]);
        sh(&one, &["fetch", "-q", "--depth", "1", &from, "main"]);
        sh(&one, &["checkout", "-q", "FETCH_HEAD"]);
        assert_eq!(held(&wt), ["one"], "it came from a folder");
        let says = std::fs::read_to_string(one.join(".git/FETCH_HEAD")).unwrap();
        let says = says.replace(&from, TOOL);
        assert!(says.contains(TOOL), "{says}");
        std::fs::write(one.join(".git/FETCH_HEAD"), says).unwrap();
        assert!(held(&wt).is_empty(), "{:?}", stays(&wt));
        assert!(crate::project::remove_worktree_of(&clone, &wt));
    }

    /// What was fetched from the repository itself, or from another folder
    /// here, isn't on its remote.
    #[test]
    fn a_commit_that_came_from_a_folder_keeps_the_copy() {
        let (_h, _clone, wt, _) = copy("nested-from-here");
        let ui = cloned(&wt, "ui");
        sh(&ui, &["checkout", "-q", "-b", "feature"]);
        commit_in(&ui);
        sh(&ui, &["checkout", "-q", "main"]);
        sh(&ui, &["pull", "-q", "--ff-only", ".", "feature"]);
        sh(&ui, &["branch", "-q", "-D", "feature"]);
        assert_eq!(held(&wt), ["ui"], "from itself");
        sh(&ui, &["reset", "-q", "--hard", "origin/main"]);
        assert!(held(&wt).is_empty(), "{:?}", stays(&wt));
        let other = home::root().join("elsewhere/other");
        repo(&other);
        commit_in(&other);
        let other = other.to_string_lossy();
        sh(&ui, &["fetch", "-q", &other, "main"]);
        sh(&ui, &["reset", "-q", "--hard", "FETCH_HEAD"]);
        assert_eq!(held(&wt), ["ui"], "from a folder");
        sh(&ui, &["reset", "-q", "--hard", "origin/main"]);
        assert!(held(&wt).is_empty(), "{:?}", stays(&wt));
        sh(&ui, &["remote", "add", "near", &other]);
        sh(&ui, &["fetch", "-q", "near"]);
        sh(&ui, &["reset", "-q", "--hard", "near/main"]);
        assert_eq!(held(&wt), ["ui"], "from a remote that is a folder");
    }

    #[test]
    fn an_address_on_another_machine_is_told_from_a_folder() {
        for there in [
            TOOL,
            "ssh://git@github.com/larkspur/tool",
            "git@github.com:larkspur/tool.git",
            "github.com:tool",
        ] {
            assert!(outside(there), "{there}");
        }
        for here in [
            "",
            ".",
            "../tool",
            "/srv/tool",
            "/srv/a:b",
            "file:///srv/tool",
            "http://localhost:3000/tool",
            "ssh://git@127.0.0.1/tool",
            "http://[::1]/tool",
            "ext::sh -c x",
        ] {
            assert!(!outside(here), "{here}");
        }
        let id = "1".repeat(40);
        let from = |said: &str| fetched_from(&format!("{id}\t\t{said}")).to_string();
        assert_eq!(from("branch 'main' of ."), ".");
        assert_eq!(from("tag 'v1' of github.com:tool"), "github.com:tool");
        assert_eq!(from(TOOL), TOOL);
        let config = |more: &str| {
            let more = format!("[core]\n\tbare = false\n{more}");
            remotes(&more).map(|r| r.into_iter().map(|(_, out)| out).collect::<Vec<_>>())
        };
        let one = format!("[remote \"origin\"]\n\turl = {TOOL}\n");
        assert_eq!(config(&one), Some(vec![true]));
        assert_eq!(
            config(&format!("{one}\tpushurl = ../x\n")),
            Some(vec![false])
        );
        assert_eq!(config(&format!("{one}[url \"/x\"]\n")), None);
        assert_eq!(config("[remote \"origin\"]\n"), Some(vec![false]));
        assert_eq!(config(""), Some(vec![]));
    }

    /// Commits that only a tag still names.
    #[test]
    fn a_tag_beside_the_branches_keeps_the_copy() {
        let (_h, _clone, wt, _) = copy("nested-tag");
        let ui = cloned(&wt, "ui");
        for tag in [&["tag", "backup"][..], &["tag", "-a", "-m", "b", "backup"]] {
            commit_in(&ui);
            sh(&ui, tag);
            sh(&ui, &["reset", "-q", "--hard", "origin/main"]);
            assert_eq!(held(&wt), ["ui"], "{tag:?}");
            sh(&ui, &["pack-refs", "--all"]);
            assert_eq!(held(&wt), ["ui"], "{tag:?} packed");
            sh(&ui, &["tag", "-d", "backup"]);
            assert!(held(&wt).is_empty(), "{:?}", stays(&wt));
        }
        sh(&ui, &["tag", "-a", "-m", "b", "same"]);
        assert!(held(&wt).is_empty(), "{:?}", stays(&wt));
    }

    /// A tag that came with the clone is on its remote, also when no branch
    /// leads to it. Without the clone's log nobody can tell.
    #[test]
    fn a_tag_that_came_with_the_clone_is_no_work() {
        let (_h, _clone, wt, _) = copy("nested-their-tag");
        let from = home::root().join("origin/lib");
        repo(&from);
        commit_in(&from);
        sh(&from, &["tag", "-a", "-m", "old", "v1"]);
        sh(&from, &["reset", "-q", "--hard", "HEAD~1"]);
        let lib = wt.join("lib");
        let (from, at) = (from.to_string_lossy(), lib.to_string_lossy());
        sh(&wt, &["clone", "-q", &from, &at]);
        assert_eq!(held(&wt), ["lib"], "it came from a folder");
        sh(&lib, &["config", "remote.origin.url", TOOL]);
        assert!(held(&wt).is_empty(), "{:?}", stays(&wt));
        std::fs::remove_file(lib.join(".git/logs/HEAD")).unwrap();
        assert_eq!(held(&wt), ["lib"]);
    }

    /// Branches that aren't kept as text can't be read here.
    #[test]
    fn a_repository_whose_branches_are_in_a_table_keeps_the_copy() {
        let (_h, _clone, wt, _) = copy("nested-table");
        let ui = cloned(&wt, "ui");
        std::fs::create_dir_all(ui.join(".git/reftable")).unwrap();
        let said = stays(&wt).unwrap();
        assert_eq!(said.len(), 1, "{said:?}");
        assert_eq!((said[0].at.as_str(), said[0].why), ("ui", UNREAD));
    }

    /// The files of `app` that are in the change.
    fn of_app(wt: &Path) -> Vec<String> {
        let all = files(wt).into_iter();
        all.filter(|f| f.starts_with("app")).collect()
    }

    /// A repository made in the copy may leave files out by a list in its own
    /// git folder. Environment values stay here whether or not it does.
    #[test]
    fn what_a_made_repository_leaves_out_and_its_env_files_stay_here() {
        let (_h, _clone, wt, _) = copy("nested-exclude");
        let app = made_in(&wt, "app");
        std::fs::create_dir_all(app.join(".git/info")).unwrap();
        std::fs::write(app.join(".git/info/exclude"), "notes/\n*.private\n").unwrap();
        std::fs::create_dir_all(app.join("notes")).unwrap();
        std::fs::create_dir_all(app.join("web")).unwrap();
        for f in [
            "notes/a.txt",
            "key.private",
            ".env",
            "web/.env.local",
            ".env.example",
            "web/b.txt",
        ] {
            std::fs::write(app.join(f), "KEY=x\n").unwrap();
        }
        assert!(git::commit_all(&wt, "work").unwrap());
        let all = ["app/.env.example", "app/a.txt", "app/web/b.txt"];
        assert_eq!(of_app(&wt), all);
        let (log, _) = runlog::read_from("run_1", 0);
        let said = |f: &str| log.iter().any(|l| l.text.starts_with(f));
        assert!(said("app/.env holds") && said("app/web/.env.local holds"));
        // The two with environment values are nowhere else.
        let env = |s: &Stays| (s.at.clone(), s.why);
        let env: Vec<_> = stays(&wt).unwrap().iter().map(env).collect();
        let two = ["app/.env", "app/web/.env.local"].map(|f| (f.to_string(), ENV));
        assert_eq!(env, two);
        // A list that leads elsewhere is not read, and neither are the files.
        std::fs::remove_file(app.join(".git/info/exclude")).unwrap();
        std::os::unix::fs::symlink("/etc/hosts", app.join(".git/info/exclude")).unwrap();
        assert!(!made_there(&wt, "app"));
        std::fs::write(app.join("later.txt"), "x\n").unwrap();
        git::commit_all(&wt, "work").unwrap();
        assert_eq!(of_app(&wt), all);
        assert!(held(&wt).contains(&"app".to_string()));
    }

    /// The same files stay here in every commit and checkpoint after the first,
    /// whatever became of the repository: it got a remote, the run committed
    /// them itself, or its git folder is gone.
    #[test]
    fn what_is_left_out_once_is_left_out_of_every_commit() {
        let (_h, _clone, wt, base) = copy("nested-again");
        let app = made_in(&wt, "app");
        std::fs::create_dir_all(app.join(".git/info")).unwrap();
        std::fs::write(app.join(".git/info/exclude"), "notes/\n*.private\n").unwrap();
        std::fs::create_dir_all(app.join("notes")).unwrap();
        for f in ["notes/a.txt", "key [1].private", ".env", ".env.test"] {
            std::fs::write(app.join(f), "KEY=x\n").unwrap();
        }
        let checkpoint = || {
            let tip = git::snapshot(&wt, &home::run_dir().join("run_1"), "checkpoint").unwrap();
            let all = git::out(&wt, &["ls-tree", "-r", "-z", "--name-only", &tip]).unwrap();
            let mut all = entries(&all);
            all.retain(|f| f.starts_with("app/"));
            all
        };
        let sent = || {
            let sent = crate::upload::commits_to(&wt, &base, "HEAD").unwrap();
            let files = sent.into_iter().flat_map(|c| c.files);
            files.map(|f| f.path).collect::<BTreeSet<String>>()
        };
        let mut want = vec!["app/.env.test".to_string(), "app/a.txt".to_string()];
        let mut again = |new: &str, what: &str| {
            std::fs::write(app.join("a.txt"), what).unwrap();
            std::fs::write(app.join(new), "new\n").unwrap();
            want.push(format!("app/{new}"));
            want.sort();
            assert_eq!(checkpoint(), want, "{what}");
            assert!(git::commit_all(&wt, what).unwrap(), "{what}");
            assert_eq!(of_app(&wt), want, "{what}");
            assert_eq!(checkpoint(), want, "{what}");
            assert!(
                !git::commit_all(&wt, what).unwrap(),
                "{what}: nothing is new"
            );
            assert!(!git::unsaved(&wt), "{what}");
            assert!(sent().iter().all(|f| want.contains(f)), "{what}");
            assert_eq!(held(&wt), ["app/.env"], "{what}");
        };
        again("one.txt", "the first");
        again("two.txt", "after it");
        // The run's own commit takes all of them.
        let taken = ["app/.env", "app/notes/a.txt", "app/key [1].private"];
        git::out(&wt, &[&["add", "-f", "--"], &taken[..]].concat()).unwrap();
        let own = [
            "-c",
            "user.name=Run",
            "-c",
            "user.email=run@larkspur.example",
        ];
        git::out(&wt, &[&own[..], &["commit", "-q", "-m", "all"]].concat()).unwrap();
        again("three.txt", "after a commit of the run's own");
        std::fs::remove_dir_all(app.join(".git")).unwrap();
        again("four.txt", "without its git folder");
        assert!(taken.iter().all(|f| wt.join(f).is_file()));
    }

    /// A folder that only has files left out isn't left out itself: what the run
    /// writes there later is in the change, also without the git folder.
    #[test]
    fn a_folder_with_only_left_out_files_takes_new_ones() {
        let (_h, _clone, wt, _) = copy("nested-only-left-out");
        let app = made_in(&wt, "app");
        std::fs::create_dir_all(app.join(".git/info")).unwrap();
        std::fs::write(app.join(".git/info/exclude"), "notes/\n*.private\n").unwrap();
        for f in ["web/a.private", "notes/a.txt"] {
            let at = app.join(f);
            std::fs::create_dir_all(at.parent().unwrap()).unwrap();
            std::fs::write(at, "x\n").unwrap();
        }
        assert!(git::commit_all(&wt, "work").unwrap());
        assert_eq!(of_app(&wt), ["app/a.txt"]);
        std::fs::remove_dir_all(app.join(".git")).unwrap();
        std::fs::write(app.join("web/b.txt"), "new\n").unwrap();
        std::fs::write(app.join("notes/b.txt"), "new\n").unwrap();
        assert!(git::commit_all(&wt, "more").unwrap());
        assert_eq!(of_app(&wt), ["app/a.txt", "app/web/b.txt"]);
    }

    /// With a remote it is no longer the run's alone, and its files are in the
    /// change all the same.
    #[test]
    fn a_repository_that_got_a_remote_stays_in_the_change() {
        let (_h, _clone, wt, _) = copy("nested-remote-later");
        let app = made_in(&wt, "app");
        assert!(git::commit_all(&wt, "work").unwrap());
        sh(&app, &["remote", "add", "origin", TOOL]);
        std::fs::write(app.join("b.txt"), "b\n").unwrap();
        std::fs::write(app.join(".env"), "KEY=x\n").unwrap();
        assert!(git::commit_all(&wt, "more").unwrap());
        assert_eq!(of_app(&wt), ["app/a.txt", "app/b.txt"]);
    }

    /// What the base commit has is the project's: it stays in the change, with
    /// what the run did to it.
    #[test]
    fn a_repository_made_around_files_of_the_base_leaves_them_in() {
        let (_h, _clone, wt, _) = copy("nested-around");
        let web = wt.join("web");
        std::fs::create_dir_all(&web).unwrap();
        for f in [".env", "a.private", "a.txt"] {
            std::fs::write(web.join(f), "old\n").unwrap();
        }
        git::commit_all(&wt, "the project").unwrap();
        let base = git::out(&wt, &["rev-parse", "HEAD"]).unwrap();
        copies::remember(&wt, base.trim()).unwrap();
        sh(&web, &["init", "-q", "-b", "main"]);
        std::fs::create_dir_all(web.join(".git/info")).unwrap();
        std::fs::write(web.join(".git/info/exclude"), "*.private\n").unwrap();
        for f in [".env", "a.private", ".env.local", "b.private"] {
            std::fs::write(web.join(f), "new\n").unwrap();
        }
        assert!(git::commit_all(&wt, "work").unwrap());
        let said = git::out(&wt, &["diff", "--name-status", base.trim(), "HEAD"]).unwrap();
        assert_eq!(said.trim(), "M\tweb/.env\nM\tweb/a.private");
    }

    /// Undoing what a session did leaves what is in no commit by intent.
    #[test]
    fn putting_the_copy_back_leaves_what_was_left_out() {
        let (_h, _clone, wt, _) = copy("nested-put-back");
        let app = made_in(&wt, "app");
        std::fs::write(app.join(".env"), "KEY=x\n").unwrap();
        assert!(git::commit_all(&wt, "work").unwrap());
        let head = git::out(&wt, &["rev-parse", "HEAD"]).unwrap();
        std::fs::write(app.join("a.txt"), "changed\n").unwrap();
        std::fs::write(wt.join("stray.txt"), "x\n").unwrap();
        git::put_back(&wt, head.trim()).unwrap();
        assert!(app.join(".env").is_file() && !wt.join("stray.txt").exists());
        assert!(!git::unsaved(&wt));
    }

    #[test]
    fn a_locked_file_in_a_made_repository_keeps_only_itself_out() {
        use std::os::unix::fs::PermissionsExt;
        let (_h, _clone, wt, _) = copy("nested-made-locked");
        let app = made_in(&wt, "app");
        std::fs::write(wt.join("mine.txt"), "mine\n").unwrap();
        let locked = app.join("locked.txt");
        std::fs::write(&locked, "x").unwrap();
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o0)).unwrap();
        let made = git::commit_all(&wt, "work");
        assert!(matches!(made, Ok(true)), "{made:?}");
        assert!(files(&wt).contains(&"mine.txt".to_string()));
        assert_eq!(of_app(&wt), ["app/a.txt"]);
        let said = stays(&wt).unwrap();
        assert_eq!(said.len(), 1, "{said:?}");
        assert_eq!((said[0].at.as_str(), said[0].why), ("app/locked.txt", FILE));
        let (log, _) = runlog::read_from("run_1", 0);
        let says = |l: &runlog::Line| l.text.contains("app/locked.txt can't be read");
        assert!(log.iter().any(says));
    }

    /// A repository in a folder the copy ignores is in no patch either.
    #[test]
    fn work_in_an_ignored_folder_keeps_the_copy() {
        let (_h, _clone, wt, _) = copy("nested-vendor");
        std::fs::write(wt.join(".gitignore"), "vendor/\n").unwrap();
        git::commit_all(&wt, "rules").unwrap();
        let ui = cloned(&wt, "vendor/ui");
        assert!(held(&wt).is_empty(), "{:?}", stays(&wt));
        commit_in(&ui);
        put_in(&wt, "vendor/made");
        assert_eq!(held(&wt), ["vendor/made", "vendor/ui"]);
    }

    /// A repository made in the copy whose other branch has more.
    #[test]
    fn a_branch_beside_the_files_of_a_made_repository_keeps_the_copy() {
        let (_h, _clone, wt, _) = copy("nested-branch");
        let app = made_in(&wt, "app");
        assert!(held(&wt).is_empty(), "{:?}", stays(&wt));
        sh(&app, &["checkout", "-q", "-b", "other"]);
        commit_in(&app);
        sh(&app, &["checkout", "-q", "main"]);
        assert_eq!(held(&wt), ["app"]);
    }

    /// Submodules at the commit their parent names go with the copy, also one
    /// in another and one nobody fetched. Work in either keeps it.
    #[test]
    fn a_submodule_is_compared_with_what_its_parent_names() {
        let (_h, _clone, wt, _) = copy("nested-subs");
        let modules = copies::of(&wt).unwrap().own.join("modules");
        let made = |n: &str| {
            let at = home::root().join("elsewhere").join(n);
            repo(&at);
            at
        };
        // `lib` has `deep` in it.
        let (lib, deep) = (made("lib"), made("deep"));
        let at = submodule(&lib, &deep, "deep", &modules.join("lib-modules"));
        let entry = format!("160000,{at},deep");
        sh(&lib, &["update-index", "--add", "--cacheinfo", &entry]);
        sh(&lib, &["commit", "-q", "-m", "with deep"]);
        let lib = submodule(&wt, &lib, "lib", &modules);
        // Nobody fetched this one.
        std::fs::create_dir_all(wt.join("far")).unwrap();
        has_submodules(&wt, &[("lib", &lib), ("far", &"1".repeat(40))]);
        assert!(held(&wt).is_empty(), "{:?}", stays(&wt));

        std::fs::write(wt.join("lib/deep/a.txt"), "changed\n").unwrap();
        assert_eq!(held(&wt), ["lib/deep"]);
        std::fs::write(wt.join("far/new.txt"), "new\n").unwrap();
        assert_eq!(held(&wt), ["far", "lib/deep"]);
        commit_in(&wt.join("lib/deep"));
        // Its parent's own files changed with it.
        assert_eq!(held(&wt), ["far", "lib", "lib/deep"]);
        std::fs::write(wt.join("lib/.git"), "gitdir: ../g\n").unwrap();
        assert_eq!(stays(&wt).unwrap()[1].why, UNREAD);
    }

    /// The same in the second repository of a round over two: its copy stays,
    /// and the first one's doesn't.
    #[test]
    fn work_in_a_submodule_of_a_second_repository_keeps_its_copy() {
        let (_h, clone, _, base) = copy("nested-second");
        let root = home::work_dir().join("run_2");
        let (one, two) = (root.join("checkout"), root.join("payments"));
        for (at, branch) in [(&one, "coderhelm/one"), (&two, "coderhelm/two")] {
            git::add_worktree(&clone, at, branch, &base).unwrap();
        }
        std::fs::create_dir_all(two.join("far")).unwrap();
        has_submodules(&two, &[("far", &"1".repeat(40))]);
        let now = git::out(&two, &["rev-parse", "HEAD"]).unwrap();
        let work = [
            ("larkspur/checkout", one.as_path(), base.as_str()),
            ("larkspur/payments", two.as_path(), now.trim()),
        ];
        assert!(kept::begins("run_2", "SHOP-2", &work));
        assert!(kept::let_go(&root));
        std::fs::write(two.join("far/new.txt"), "new\n").unwrap();
        assert!(!kept::let_go(&root));
        let staying = kept::staying();
        assert_eq!(staying.len(), 1);
        assert_eq!(staying[0].0, two);
        assert!(kept::let_go(&one));
        // Its person says it can go: only then it does.
        assert!(crate::project::remove_staying("run_9").is_err());
        for other in ["", ".", "..", "./", "run_2/.."] {
            assert!(crate::project::remove_staying(other).is_err(), "{other}");
        }
        crate::project::remove_staying("run_2").unwrap();
        assert!(!root.exists());
    }

    /// A link on the way leads out of the copy: what it leads to is a person's
    /// own, and is neither read nor touched.
    #[test]
    fn a_link_in_the_way_is_not_followed() {
        let (_h, clone, wt, base) = copy("nested-link");
        let theirs = home::root().join("theirs");
        repo(&theirs.join("lib"));
        std::fs::write(theirs.join("lib/mine.txt"), "mine\n").unwrap();
        let head = sh(&theirs.join("lib"), &["rev-parse", "HEAD"]);
        std::fs::create_dir_all(wt.join("parts/lib")).unwrap();
        has_submodules(&wt, &[("parts/lib", &head)]);
        let work = [("larkspur/checkout", wt.as_path(), base.as_str())];
        assert!(kept::is_of("run_1", "SHOP-1", work[0]));
        assert!(held(&wt).is_empty());
        std::fs::remove_dir_all(wt.join("parts")).unwrap();
        std::os::unix::fs::symlink(&theirs, wt.join("parts")).unwrap();
        assert!(!made_there(&wt, "parts/lib"));
        let c = copies::of(&wt).unwrap();
        assert!(Look::at(&c, "parts/lib").is_err());
        let said = stays(&wt).unwrap();
        assert_eq!(said.len(), 1, "{said:?}");
        assert_eq!((said[0].at.as_str(), said[0].why), ("parts/lib", LINK));
        assert!(!crate::project::remove_worktree_of(&clone, &wt));
        assert!(theirs.join("lib/.git").is_dir());
        assert!(theirs.join("lib/mine.txt").exists());
        // Nor by a `.git` file that names a folder outside.
        std::fs::remove_dir_all(made_in(&wt, "app").join(".git")).unwrap();
        let out = format!("gitdir: {}\n", theirs.join("lib/.git").display());
        std::fs::write(wt.join("app/.git"), out).unwrap();
        assert!(Look::at(&c, "app").is_err());
    }

    /// One file nobody can read doesn't keep the rest out of the commit, and
    /// the copy stays for it.
    #[test]
    fn a_file_that_cant_be_read_keeps_only_itself_out() {
        use std::os::unix::fs::PermissionsExt;
        let (_h, _clone, wt, _) = copy("nested-locked");
        std::fs::write(wt.join("mine.txt"), "mine\n").unwrap();
        let locked = wt.join("locked.txt");
        std::fs::write(&locked, "x").unwrap();
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o0)).unwrap();
        let made = git::commit_all(&wt, "work");
        assert!(matches!(made, Ok(true)), "{made:?}");
        let now = files(&wt);
        assert!(now.contains(&"mine.txt".to_string()), "{now:?}");
        assert!(!now.contains(&"locked.txt".to_string()), "{now:?}");
        assert_eq!(stays(&wt).unwrap()[0].why, FILE);
        let (log, _) = runlog::read_from("run_1", 0);
        assert!(log
            .iter()
            .any(|l| l.text.contains("locked.txt can't be read")));
    }
}
