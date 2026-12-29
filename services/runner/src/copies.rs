//! Each run's copy and the git folders that belong to it, written down when
//! git makes the copy and before anything runs in it.
//!
//! What a run leaves in its copy never says where git looks or what it
//! starts: the runner's git in a copy ([`command`]) is told both folders
//! from this record and runs in the checks' sandbox, and the run itself
//! can't write git's own files ([`guarded`], for Claude's profile and the
//! checks). Of a repository a run put inside its copy ([`nested`]) the files
//! are part of its work when it was made there ([`made_there`]); any other is
//! left out of it.

use std::path::{Path, PathBuf};
use std::process::Command;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::git::{self, GitError};
use crate::{home, repro};

/// One copy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Copy {
    pub worktree: PathBuf,
    /// Its own git folder (`<clone>/.git/worktrees/<name>`).
    pub own: PathBuf,
    /// The git folder of the clone it was made from.
    pub common: PathBuf,
    /// The commit it was made at; empty when not known.
    #[serde(default)]
    pub base: String,
    /// It was made on a branch of its own (CoderHelm's clone), not on none
    /// (the person's clone).
    #[serde(default)]
    pub on_branch: bool,
    /// Its submodules' `.git` files and what they say, from before the run.
    #[serde(default)]
    pub links: Vec<(PathBuf, String)>,
    /// Git's folders as they were made: device and inode ([`Copy::moved`]).
    #[serde(default)]
    pub folders: Vec<(PathBuf, u64, u64)>,
    /// The round's work that is in it, from when Claude starts there: it goes
    /// only by [`crate::kept::let_go`].
    #[serde(default)]
    pub work: Option<Work>,
}

/// Whose work a copy has.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Work {
    pub run: String,
    pub ticket: String,
    pub repo: String,
    /// The commit the round started from.
    pub base: String,
    /// That it couldn't be kept was said.
    #[serde(default)]
    pub said: bool,
}

/// A folder's device and inode; nothing for a symlink.
fn identity(p: &Path) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let m = std::fs::symlink_metadata(p).ok()?;
    m.is_dir().then(|| (m.dev(), m.ino()))
}

impl Copy {
    /// Writes down git's folders as they are now.
    fn note_folders(&mut self) {
        let of_clone = ["worktrees", "objects", "info", "hooks", "modules"];
        self.folders = [self.common.clone(), self.own.clone()]
            .into_iter()
            .chain(of_clone.iter().map(|d| self.common.join(d)))
            .chain([self.own.join("modules")])
            .filter_map(|p| identity(&p).map(|(dev, ino)| (p, dev, ino)))
            .collect();
    }

    /// Whether one of git's folders is no longer the one written down, or
    /// the copy's folder points elsewhere. Files a person's own git
    /// rewrites in their clone (its config, index, branches) don't count.
    pub fn moved(&self) -> bool {
        let points = |f: &str| std::fs::read_to_string(self.own.join(f)).unwrap_or_default();
        self.folders
            .iter()
            .any(|(p, dev, ino)| identity(p) != Some((*dev, *ino)))
            || (!self.folders.is_empty() && points("commondir").trim() != "../..")
    }
}

/// Whether git's folders moved under any copy in `root` during a run.
pub fn any_moved(root: &Path) -> bool {
    let copies = all();
    let mut inside = copies.iter().filter(|c| c.worktree.starts_with(root));
    inside.any(Copy::moved)
}

fn file(worktree: &Path) -> PathBuf {
    let id = hex::encode(&Sha256::digest(worktree.to_string_lossy().as_bytes())[..16]);
    dir().join(format!("{id}.json"))
}

/// Where the copies are written down.
pub fn dir() -> PathBuf {
    home::state_dir().join("copies")
}

/// What the copy's own files say, when they agree with each other: its
/// folder is under the clone's `worktrees/` and names the copy back.
fn read(worktree: &Path) -> Option<Copy> {
    let link = std::fs::read_to_string(worktree.join(".git")).ok()?;
    let own = PathBuf::from(link.trim().strip_prefix("gitdir: ")?);
    let own = own.canonicalize().ok()?;
    let back = std::fs::read_to_string(own.join("gitdir")).ok()?;
    let back = Path::new(back.trim()).canonicalize().ok()?;
    if back != worktree.join(".git").canonicalize().ok()? {
        return None;
    }
    let list = own.parent()?;
    let common = list.parent()?;
    let head = std::fs::read_to_string(own.join("HEAD")).ok()?;
    (list.file_name()? == "worktrees" && common.file_name()? == ".git").then(|| Copy {
        worktree: worktree.to_path_buf(),
        own: own.clone(),
        common: common.to_path_buf(),
        base: String::new(),
        on_branch: head.starts_with("ref: refs/heads/coderhelm/"),
        links: Vec::new(),
        folders: Vec::new(),
        work: None,
    })
}

/// Writes down a copy git just made at `base`. Git's folders a run may not
/// write are made if they aren't there, so there is something to protect.
pub fn remember(worktree: &Path, base: &str) -> Result<(), GitError> {
    let failed = || GitError { class: "failed" };
    let mut c = read(worktree).ok_or_else(failed)?;
    c.base = base.to_string();
    for d in ["hooks", "info", "modules"] {
        std::fs::create_dir_all(c.common.join(d)).map_err(|_| failed())?;
    }
    let split = git::out(
        &c.common,
        &["config", "--bool", "extensions.worktreeConfig"],
    );
    let mine = c.own.join("config.worktree");
    if split.is_ok_and(|v| v.trim() == "true") && !mine.exists() {
        std::fs::write(mine, "").map_err(|_| failed())?;
    }
    c.note_folders();
    save(&c).ok_or_else(failed)
}

fn save(c: &Copy) -> Option<()> {
    let f = file(&c.worktree);
    home::private_dir(f.parent()?).ok()?;
    home::write_private(&f, &serde_json::to_vec(c).ok()?).ok()
}

/// Writes down whose work is in the copy at `worktree` from now on, or that
/// none is any more: whether that could be written.
pub fn set_work(worktree: &Path, work: Option<Work>) -> bool {
    let known = of(worktree).filter(|c| c.worktree == worktree);
    // One git doesn't know any more has files all the same.
    let mut c = known.unwrap_or_else(|| Copy {
        worktree: worktree.to_path_buf(),
        own: PathBuf::new(),
        common: PathBuf::new(),
        base: String::new(),
        on_branch: false,
        links: Vec::new(),
        folders: Vec::new(),
        work: None,
    });
    c.work = work;
    let saved = save(&c).is_some();
    if !saved {
        crate::log::event("copy_not_written_down", &[]);
    }
    saved
}

/// The copies in `root`, or that one itself, that have a round's work in them.
pub fn with_work(root: &Path) -> Vec<(PathBuf, Work)> {
    let inside = all().into_iter().filter(|c| c.worktree.starts_with(root));
    inside.filter_map(|c| Some((c.worktree, c.work?))).collect()
}

/// Writes down the submodules just fetched into a new copy.
pub fn note_submodules(worktree: &Path) {
    if let Some(mut c) = of(worktree) {
        c.links = gits(worktree)
            .into_iter()
            .filter_map(|p| Some((p.clone(), link(&p)?)))
            .collect();
        c.note_folders();
        let _ = save(&c);
    }
}

/// What a `.git` file says; nothing for a folder or a symlink.
fn link(p: &Path) -> Option<String> {
    std::fs::symlink_metadata(p).ok().filter(|m| m.is_file())?;
    std::fs::read_to_string(p).ok()
}

/// Every `.git` in the copy but its own, in any case it is written.
fn gits(worktree: &Path) -> Vec<PathBuf> {
    let (mut out, mut dirs) = (Vec::new(), vec![worktree.to_path_buf()]);
    while let Some(d) = dirs.pop() {
        for e in std::fs::read_dir(&d).into_iter().flatten().flatten() {
            if e.file_name().eq_ignore_ascii_case(".git") {
                if d != worktree {
                    out.push(e.path());
                }
            } else if e.file_type().is_ok_and(|t| t.is_dir()) {
                dirs.push(e.path());
            }
        }
    }
    out
}

pub fn forget(worktree: &Path) {
    home::remove(&file(worktree));
}

/// Takes what is left of a removed copy out of its clone's list of
/// worktrees: that one entry, in the git folder `common`. Never `git
/// worktree prune`: in the person's own clone it also forgets worktrees of
/// theirs on a disk that isn't connected now.
pub fn drop_entry(common: &Path, worktree: &Path) {
    if std::fs::symlink_metadata(worktree).is_ok() {
        return;
    }
    let link = real(&worktree.join(".git"));
    let list = common.join("worktrees");
    for e in std::fs::read_dir(&list).into_iter().flatten().flatten() {
        let own = e.path();
        let Ok(said) = std::fs::read_to_string(own.join("gitdir")) else {
            continue;
        };
        // Written from the entry's folder when it isn't a whole path.
        if e.file_type().is_ok_and(|t| t.is_dir()) && real(&own.join(said.trim())) == link {
            home::remove_now(&own);
        }
    }
    // As git leaves it: gone when it is empty.
    let _ = std::fs::remove_dir(&list);
}

/// A path by the real name of the part of it that is there.
fn real(p: &Path) -> PathBuf {
    let there = p
        .ancestors()
        .find_map(|a| Some((a, a.canonicalize().ok()?)));
    match there {
        Some((a, r)) => p.strip_prefix(a).map_or(r.clone(), |rest| r.join(rest)),
        None => p.to_path_buf(),
    }
}

/// The copies written down in any of `roots`, each with the file that says
/// it.
pub fn under(roots: &[PathBuf]) -> Vec<(PathBuf, Copy)> {
    let inside = |c: &Copy| roots.iter().any(|r| c.worktree.starts_with(r));
    all()
        .into_iter()
        .filter(inside)
        .map(|c| (file(&c.worktree), c))
        .collect()
}

/// Removes CoderHelm's clone of `repo`, unless another run's copy here was
/// made from it: that copy's commits are in it.
pub fn drop_clone(repo: &str) {
    let clone = home::clone_dir(repo);
    let real = |p: &Path| p.canonicalize().unwrap_or_else(|_| p.to_path_buf());
    let git = real(&clone.join(".git"));
    let used = |c: Copy| c.worktree.is_dir() && real(&c.common) == git;
    if !all().into_iter().any(used) {
        home::remove(&clone);
    }
}

/// Whether `dir` is where runs' copies are.
pub fn in_work(dir: &Path) -> bool {
    dir.starts_with(home::work_dir())
}

/// The copy `dir` is, or is in. A copy an older version made has no
/// record: its own files count only when they lead to a clone the runner
/// knows.
pub fn of(dir: &Path) -> Option<Copy> {
    let work = home::work_dir();
    let up = || {
        dir.ancestors()
            .take_while(|d| d.starts_with(&work) && *d != work)
    };
    let recorded = up().find_map(|d| {
        let c: Copy = serde_json::from_slice(&std::fs::read(file(d)).ok()?).ok()?;
        (c.worktree == d).then_some(c)
    });
    recorded.or_else(|| {
        let c = up().find_map(read)?;
        let clone = c.common.parent()?;
        let same = |p: &Path| p.canonicalize().is_ok_and(|p| p == clone);
        let ours = home::repos_dir()
            .canonicalize()
            .is_ok_and(|r| clone.starts_with(r));
        let theirs = || {
            crate::project::LocalState::load()
                .chosen
                .values()
                .any(|p| same(&crate::plan_space::expand(&p.clone)))
        };
        (ours || theirs()).then_some(c)
    })
}

fn all() -> Vec<Copy> {
    std::fs::read_dir(dir())
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|e| serde_json::from_slice(&std::fs::read(e.path()).ok()?).ok())
        .collect()
}

/// Git's own files a run may not write, for every copy in `root` (a run on
/// several repositories has several): the copy's `.git`, what says where
/// git looks, and what makes it start programs. Its branches too when the
/// copy is on none (a person's own clone).
pub fn guarded(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut copies = all();
    copies.retain(|c| c.worktree.starts_with(root));
    for c in &copies {
        out.push(c.worktree.join(".git"));
        out.extend(c.links.iter().map(|(p, _)| p.clone()));
        for f in ["commondir", "gitdir", "config.worktree", "modules"] {
            out.push(c.own.join(f));
        }
        for f in ["config", "config.worktree", "hooks", "info", "modules"] {
            out.push(c.common.join(f));
        }
        out.push(c.common.join("objects/info"));
        // The clone's other worktrees: the person's own, or other runs'.
        let others = std::fs::read_dir(c.common.join("worktrees"));
        out.extend(
            others
                .into_iter()
                .flatten()
                .flatten()
                .map(|e| e.path())
                .filter(|p| !copies.iter().any(|c| c.own == *p)),
        );
        if !c.on_branch {
            for f in ["HEAD", "index", "packed-refs", "refs", "logs"] {
                out.push(c.common.join(f));
            }
        }
    }
    // Only what is there: on Linux the sandbox would make the others.
    out.retain(|p| std::fs::symlink_metadata(p).is_ok());
    out.sort();
    out.dedup();
    out
}

/// The runner's git in a copy: both folders named, in the checks' sandbox
/// (a run needs one, so without one there is no run to look after).
pub fn command(c: &Copy, dir: &Path, args: Vec<String>) -> Command {
    let mut write = vec![c.own.clone(), c.common.join("objects")];
    if c.on_branch {
        write.push(c.common.join("refs/heads/coderhelm"));
        write.push(c.common.join("logs/refs/heads/coderhelm"));
    }
    write.push(c.common.join("lfs"));
    write.retain(|p| p.exists());
    let real = |p: &Path| p.canonicalize().unwrap_or_else(|_| p.to_path_buf());
    let mut inner = vec!["git".to_string()];
    inner.extend(args);
    inner.extend(["-C".into(), dir.to_string_lossy().to_string()]);
    let argv = repro::wrap(
        &repro::Sandbox::detect(),
        &inner,
        &real(&c.worktree),
        &c.own,
        &home::user_home(),
        &real(&home::root()),
        &write,
        &guarded(&c.worktree),
    )
    .unwrap_or(inner);
    let mut cmd = Command::new(&argv[0]);
    cmd.args(&argv[1..])
        .env("GIT_DIR", &c.own)
        .env("GIT_COMMON_DIR", &c.common)
        .env("GIT_WORK_TREE", &c.worktree);
    cmd
}

/// The entries of a `-z` answer.
fn list(worktree: &Path, args: &[&str]) -> Result<Vec<String>, GitError> {
    Ok(git::out(worktree, args)?
        .split('\0')
        .filter(|l| !l.is_empty())
        .map(str::to_string)
        .collect())
}

/// The paths of the submodule entries in `ls-files --stage` or `ls-tree`.
fn links(lines: Vec<String>) -> Vec<String> {
    lines
        .iter()
        .filter(|l| l.starts_with("160000 "))
        .filter_map(|l| Some(l.split_once('\t')?.1.to_string()))
        .collect()
}

/// The repositories in the copy that its base commit doesn't have: folders
/// git won't look into, and ones already added.
pub fn nested(worktree: &Path) -> Result<Vec<String>, GitError> {
    let mut out: Vec<String> = list(
        worktree,
        &["ls-files", "-z", "--others", "--exclude-standard"],
    )?
    .iter()
    .filter_map(|p| p.strip_suffix('/').map(str::to_string))
    .collect();
    let added = links(list(worktree, &["ls-files", "-z", "--stage"])?);
    if !added.is_empty() {
        let had = submodules(worktree)?;
        out.extend(added.into_iter().filter(|p| !had.contains(p)));
    }
    out.sort();
    out.dedup();
    Ok(out)
}

/// Whether the repository `n` in the copy was made there (`git init`, or a
/// tool that starts a project): it comes from nowhere else, so it has no
/// remote. Read from its settings as text; one that can't be read, or that
/// names other files, counts as somebody else's.
pub fn made_there(worktree: &Path, n: &str) -> bool {
    if of(worktree).is_none() {
        return false;
    }
    let git = worktree.join(n).join(".git");
    let real = |p: &Path, dir: bool| {
        std::fs::symlink_metadata(p).is_ok_and(|m| if dir { m.is_dir() } else { m.is_file() })
    };
    let config = git.join("config");
    if !real(&git, true) || !real(&config, false) {
        return false;
    }
    std::fs::read_to_string(config).is_ok_and(|c| {
        !c.to_ascii_lowercase().lines().any(|l| {
            let l = l.trim_start();
            l.starts_with("[remote") || l.starts_with("[include") || l.starts_with("[url")
        })
    })
}

/// The repositories in the repository `n` of the copy, named from there. Asked
/// with an index of no files, so one that is in the copy's own index, or is
/// not yet, says the same.
pub fn inside(worktree: &Path, n: &str) -> Result<Vec<String>, GitError> {
    let own = of(worktree).ok_or(GitError { class: "failed" })?.own;
    let mut c = git::cmd(Some(worktree));
    c.env("GIT_INDEX_FILE", own.join("no-files.index"))
        .env("GIT_WORK_TREE", worktree.join(n))
        .args(["ls-files", "-z", "--others", "--exclude-standard"]);
    let out = git::run(c)?;
    Ok(String::from_utf8_lossy(&out.stdout)
        .split('\0')
        .filter_map(|p| p.strip_suffix('/').map(str::to_string))
        .collect())
}

/// The repositories `nested` in the copy, and those inside one that was
/// [`made_there`]: the ones made there, each before what is in it, and the
/// others.
pub fn made_and_others(
    worktree: &Path,
    nested: &[String],
) -> Result<(Vec<String>, Vec<String>), GitError> {
    let mut todo = nested.to_vec();
    let (mut made, mut others) = (Vec::new(), Vec::new());
    while let Some(n) = todo.pop() {
        if made_there(worktree, &n) {
            todo.extend(inside(worktree, &n)?.iter().map(|d| format!("{n}/{d}")));
            made.push(n);
        } else {
            others.push(n);
        }
    }
    made.sort();
    others.sort();
    Ok((made, others))
}

/// What a commit of the copy doesn't hold though it was worked on: a
/// repository from somewhere else ([`made_there`]), and a submodule with
/// changes or commits of its own.
pub fn beside(worktree: &Path) -> Result<Vec<String>, GitError> {
    let (_, mut out) = made_and_others(worktree, &nested(worktree)?)?;
    let Some(c) = of(worktree) else {
        return Ok(Vec::new());
    };
    if c.links.is_empty() {
        return Ok(out);
    }
    let base = if c.base.is_empty() { "HEAD" } else { &c.base };
    let at = list(worktree, &["ls-tree", "-r", "-z", base])?;
    for (file, says) in &c.links {
        let Some(sub) = file.parent() else {
            continue;
        };
        let Ok(rel) = sub.strip_prefix(worktree) else {
            continue;
        };
        let rel = rel.to_string_lossy().to_string();
        if link(file).as_ref() != Some(says) {
            // It says something else now, so what changed in there can't be
            // told. A folder that went, or is empty, has nothing to keep.
            let real = std::fs::symlink_metadata(sub).is_ok_and(|m| m.is_dir());
            if real && std::fs::read_dir(sub).map_or(true, |mut d| d.next().is_some()) {
                out.push(rel);
            }
            continue;
        }
        let Some(own) = says.trim().strip_prefix("gitdir: ") else {
            continue;
        };
        let own = sub.join(own);
        let git = |args: &[&str]| {
            let mut c = git::cmd(Some(worktree));
            c.env("GIT_DIR", &own)
                .env_remove("GIT_COMMON_DIR")
                .env("GIT_WORK_TREE", sub)
                .env("GIT_OPTIONAL_LOCKS", "0")
                .args(args);
            git::run(c).map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        };
        let head = git(&["rev-parse", "HEAD"]).unwrap_or_default();
        let same = at.iter().any(|l| {
            let named = l.split_once('\t').is_some_and(|(_, p)| p == rel);
            named && !head.is_empty() && l.contains(&head)
        });
        // One git can't read counts as changed.
        if !same || git(&["status", "--porcelain"]).map_or(true, |s| !s.is_empty()) {
            out.push(rel);
        }
    }
    Ok(out)
}

/// The submodules the copy's base commit has.
fn submodules(worktree: &Path) -> Result<Vec<String>, GitError> {
    let base = of(worktree).map(|c| c.base).unwrap_or_default();
    let base = if base.is_empty() { "HEAD" } else { &base };
    Ok(links(list(worktree, &["ls-tree", "-r", "-z", base])?))
}

/// Points the copy's own `.git` at the folders written down, before anyone
/// uses git in it without the runner. When that can't be done the copy
/// keeps no `.git`: its files stay, and git finds no repository.
pub fn put_back_link(worktree: &Path) {
    let done = of(worktree).is_some_and(|c| !c.moved() && link_to(&c).is_ok());
    if !done && in_work(worktree) {
        home::remove(&worktree.join(".git"));
    }
}

fn link_to(c: &Copy) -> std::io::Result<()> {
    let put = |p: PathBuf, want: String| {
        let plain = std::fs::symlink_metadata(&p).is_ok_and(|m| m.is_file());
        if plain && std::fs::read_to_string(&p).is_ok_and(|s| s == want) {
            return Ok(());
        }
        home::remove(&p);
        std::fs::write(&p, want)
    };
    put(c.own.join("commondir"), "../..\n".into())?;
    put(
        c.worktree.join(".git"),
        format!("gitdir: {}\n", c.own.display()),
    )
}

/// Takes the `.git` out of every repository a run put in its copy, wherever
/// it is; the files stay. The submodules' own stay when they say what they
/// said before the run.
pub fn drop_nested(worktree: &Path) {
    let had = of(worktree).map(|c| c.links).unwrap_or_default();
    for p in gits(worktree) {
        if link(&p).is_some_and(|l| had.contains(&(p.clone(), l))) {
            continue;
        }
        let at = p.parent().unwrap_or(&p);
        let at = at.strip_prefix(worktree).unwrap_or(at).to_string_lossy();
        say_left_out(worktree, &[at.to_string()]);
        home::remove(&p);
    }
}

/// Says once per copy and folder that a nested repository was left out.
pub fn say_left_out(worktree: &Path, nested: &[String]) {
    for n in nested {
        say(worktree, n, &left_out(n));
    }
}

/// Says once per copy and folder that its files are part of the change.
pub fn say_taken_in(worktree: &Path, n: &str) {
    let line = format!("{n} was made as a git repository of its own. Its files are part of the change, without its history.");
    say(worktree, n, &line);
}

fn say(worktree: &Path, n: &str, line: &str) {
    static SAID: std::sync::Mutex<Vec<(PathBuf, String)>> = std::sync::Mutex::new(Vec::new());
    let run = worktree
        .strip_prefix(home::work_dir())
        .ok()
        .and_then(|r| r.components().next())
        .map(|c| crate::handover::run_in(&c.as_os_str().to_string_lossy()).to_string());
    let mut said = SAID.lock().unwrap_or_else(|e| e.into_inner());
    let key = (worktree.to_path_buf(), n.to_string());
    if said.contains(&key) {
        return;
    }
    if let Some(run) = &run {
        crate::runlog::write(run, "git", line);
    }
    said.push(key);
}

/// Why a folder isn't in the run's change.
pub fn left_out(folder: &str) -> String {
    format!("{folder} is a git repository of its own, which the base commit doesn't have. It was left out of the change.")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    /// A clone and a run's copy of it.
    fn copy(name: &str) -> (home::testenv::Home, PathBuf, PathBuf, String) {
        let h = home::testenv::home(name);
        home::ensure().unwrap();
        let clone = home::clone_dir("larkspur/checkout");
        std::fs::create_dir_all(&clone).unwrap();
        repo(&clone);
        let base = git::out(&clone, &["rev-parse", "HEAD"]).unwrap();
        let base = base.trim().to_string();
        let wt = home::work_dir().join("run_1");
        git::add_worktree(&clone, &wt, "coderhelm/run_1", &base).unwrap();
        (h, clone, wt, base)
    }

    /// The person's other worktree is on a disk that isn't connected: it is
    /// still their clone's when a copy goes, however it goes.
    #[test]
    fn removing_a_copy_forgets_no_other_worktree() {
        let (_h, clone, wt, base) = copy("copies-entry");
        let disk = home::state_dir().join("disk");
        let path = disk.join("review").to_string_lossy().to_string();
        git::out(&clone, &["worktree", "add", "--detach", &path, &base]).unwrap();
        let away = home::state_dir().join("disk-away");
        std::fs::rename(&disk, &away).unwrap();
        let listed = |what: &str| {
            let l = git::out(&clone, &["worktree", "list", "--porcelain"]).unwrap();
            assert!(l.contains("/disk/review"), "{what}: {l}");
            assert!(!l.contains("/run_"), "{what}: {l}");
        };
        crate::project::remove_worktree_of(&clone, &wt);
        listed("a round's copy");
        let again = |n: &str| {
            let at = home::work_dir().join(n);
            git::add_worktree(&clone, &at, &format!("coderhelm/{n}"), &base).unwrap();
            at
        };
        git::remove_worktree(&clone, &again("run_2")).unwrap();
        listed("a round's copy in CoderHelm's clone");
        // Its folder went by hand before: its entry goes all the same.
        let gone = again("run_3");
        std::fs::remove_dir_all(&gone).unwrap();
        crate::project::remove_worktree_of(&clone, &gone);
        listed("a copy whose folder was gone");
        let given = again("run_4");
        let repo = "larkspur/checkout";
        let h = crate::handover::keep("run_4", "SHOP-4", repo, 1, &base, &given, "", false);
        crate::handover::drop_copy(&h);
        assert!(!given.exists());
        listed("a copy that was given back");
        std::fs::rename(&away, &disk).unwrap();
        assert!(git::out(&disk.join("review"), &["status"]).is_ok());
    }

    fn repo(at: &Path) {
        std::fs::create_dir_all(at).unwrap();
        git::out(at, &["init", "-q", "-b", "main"]).unwrap();
        git::out(at, &["config", "user.email", "priya@larkspur.example"]).unwrap();
        git::out(at, &["config", "user.name", "Priya Raman"]).unwrap();
        std::fs::write(at.join("a.txt"), "a\n").unwrap();
        git::out(at, &["add", "-A"]).unwrap();
        git::out(at, &["commit", "-q", "-m", "base"]).unwrap();
    }

    /// A repository with a filter of its own; `ran` says it was used.
    fn with_a_filter(git_dir: &Path, wt: &Path) -> PathBuf {
        let mark = wt.join("mark.sh");
        let ran = wt.join("ran");
        std::fs::write(&mark, format!("#!/bin/sh\ntouch {}\ncat\n", ran.display())).unwrap();
        std::fs::set_permissions(&mark, std::fs::Permissions::from_mode(0o755)).unwrap();
        let at = git_dir.join("config");
        let had = std::fs::read_to_string(&at).unwrap();
        let more = format!(
            "[core]\n\tfsmonitor = {0}\n[filter \"x\"]\n\tclean = {0}\n",
            mark.display()
        );
        std::fs::write(&at, had + &more).unwrap();
        std::fs::create_dir_all(git_dir.join("info")).unwrap();
        std::fs::write(git_dir.join("info/attributes"), "*.txt filter=x\n").unwrap();
        ran
    }

    fn put_in(wt: &Path, name: &str) -> PathBuf {
        // Made elsewhere: git in a copy only knows the copy.
        let made = home::root().join("elsewhere").join(name);
        repo(&made);
        let ran = with_a_filter(&made.join(".git"), wt);
        std::fs::create_dir_all(wt.join(name).parent().unwrap()).unwrap();
        std::fs::rename(&made, wt.join(name)).unwrap();
        std::fs::write(wt.join(name).join("a.txt"), "b\n").unwrap();
        ran
    }

    /// The repository at `at` was cloned.
    fn comes_from_elsewhere(at: &Path) {
        let config = at.join(".git/config");
        let mut says = std::fs::read_to_string(&config).unwrap();
        says.push_str("[remote \"origin\"]\n\turl = https://github.com/larkspur/tool\n");
        std::fs::write(config, says).unwrap();
    }

    fn files(wt: &Path) -> Vec<String> {
        list(wt, &["ls-tree", "-r", "-z", "--name-only", "HEAD"]).unwrap()
    }

    #[test]
    fn git_in_a_copy_uses_the_folders_written_down() {
        let (_h, clone, wt, _) = copy("copies-folders");
        let c = of(&wt).unwrap();
        assert_eq!(c.common, clone.join(".git").canonicalize().unwrap());
        assert_eq!(of(&wt.join("sub/folder")), Some(c.clone()));
        // The copy's own file now names another folder.
        let other = home::root().join("elsewhere/other");
        repo(&other);
        let ran = with_a_filter(&other.join(".git"), &wt);
        std::fs::rename(other.join(".git"), wt.join("g")).unwrap();
        std::fs::write(
            wt.join(".git"),
            format!("gitdir: {}\n", wt.join("g").display()),
        )
        .unwrap();
        std::fs::write(wt.join("a.txt"), "b\n").unwrap();
        assert!(git::commit_all(&wt, "work").unwrap());
        assert!(!ran.exists());
        let tip = git::out(&clone, &["rev-parse", "coderhelm/run_1"]).unwrap();
        assert_eq!(tip, git::out(&wt, &["rev-parse", "HEAD"]).unwrap());
        assert_eq!(
            crate::project::owner_clone(&wt),
            Some(clone.canonicalize().unwrap())
        );
    }

    #[test]
    fn a_folder_that_is_no_known_copy_has_no_repository() {
        let _h = home::testenv::home("copies-unknown");
        home::ensure().unwrap();
        let wt = home::work_dir().join("run_2");
        let real = home::root().join("elsewhere/x");
        repo(&real);
        std::fs::create_dir_all(wt.parent().unwrap()).unwrap();
        std::fs::rename(&real, &wt).unwrap();
        assert!(git::out(&wt, &["status", "--porcelain"]).is_err());
        assert!(of(&wt).is_none());
    }

    #[test]
    fn a_copy_without_a_record_counts_only_from_a_known_clone() {
        let (_h, _clone, wt, _) = copy("copies-older");
        forget(&wt);
        assert!(of(&wt).is_some());
        // The same shape, from a repository the runner doesn't know.
        let other = home::root().join("elsewhere/y");
        repo(&other);
        let w = home::work_dir().join("run_3");
        git::out(
            &other,
            &["worktree", "add", "-q", "--detach", &w.to_string_lossy()],
        )
        .unwrap();
        assert!(of(&w).is_none());
    }

    #[test]
    fn a_repository_put_in_the_copy_is_left_out() {
        let (_h, _clone, wt, base) = copy("copies-nested");
        let ran = put_in(&wt, "nest");
        comes_from_elsewhere(&wt.join("nest"));
        std::fs::write(wt.join("mine.txt"), "x\n").unwrap();
        assert_eq!(nested(&wt).unwrap(), ["nest"]);
        let snap = git::snapshot(&wt, &home::run_dir().join("run_1"), "checkpoint").unwrap();
        let tree = list(&wt, &["ls-tree", "-r", "-z", "--name-only", &snap]).unwrap();
        assert!(tree.contains(&"mine.txt".to_string()));
        assert!(!tree.iter().any(|f| f.starts_with("nest")), "{tree:?}");
        assert!(git::commit_all(&wt, "work").unwrap());
        // Again, now that nothing else changed.
        assert!(!git::commit_all(&wt, "work").unwrap());
        assert!(files(&wt).contains(&"mine.txt".to_string()));
        assert!(!files(&wt).iter().any(|f| f.starts_with("nest")));
        // Added and committed by the run itself.
        git::out(&wt, &["add", "nest"]).unwrap();
        assert_eq!(nested(&wt).unwrap(), ["nest"]);
        git::out(&wt, &["commit", "-q", "-m", "with it"]).unwrap();
        let _ = std::fs::remove_file(&ran);
        assert!(git::commit_all(&wt, "work").unwrap());
        assert!(!files(&wt).iter().any(|f| f.starts_with("nest")));
        let up = crate::upload::commits(&wt, &base).unwrap();
        let sent: Vec<&str> = up
            .iter()
            .flat_map(|c| c.files.iter().filter(|f| f.content_b64.is_some()))
            .map(|f| f.path.as_str())
            .collect();
        assert!(
            sent.contains(&"mine.txt") && !sent.contains(&"nest"),
            "{sent:?}"
        );
        assert!(!ran.exists());
        assert!(left_out("nest").contains("left out"));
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
        assert_eq!(beside(&wt).unwrap(), cloned);
        let snap = git::snapshot(&wt, &home::run_dir().join("run_1"), "checkpoint").unwrap();
        let tree = list(&wt, &["ls-tree", "-r", "-z", "--name-only", &snap]).unwrap();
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
        assert_eq!(beside(&wt).unwrap(), cloned);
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

    /// Two runs on one repository share its clone: it goes with the last of
    /// their copies.
    #[test]
    fn a_clone_another_copy_is_made_from_stays() {
        let (_h, clone, wt, base) = copy("copies-shared");
        let other = home::work_dir().join("run_2");
        git::add_worktree(&clone, &other, "coderhelm/run_2", &base).unwrap();
        assert!(crate::project::remove_worktree_of(&clone, &wt));
        drop_clone("larkspur/checkout");
        assert!(clone.exists(), "the other copy needs it");
        std::fs::write(other.join("mine.txt"), "x\n").unwrap();
        assert!(git::commit_all(&other, "work").unwrap());
        assert!(crate::project::remove_worktree_of(&clone, &other));
        drop_clone("larkspur/checkout");
        assert!(!clone.exists());
    }

    #[test]
    fn a_copy_handed_over_holds_no_other_repository() {
        let (_h, _clone, wt, _) = copy("copies-handover");
        put_in(&wt, "nest");
        std::fs::create_dir_all(wt.join("deep/er")).unwrap();
        std::fs::rename(wt.join("nest"), wt.join("deep/er/nest")).unwrap();
        drop_nested(&wt);
        assert!(!wt.join("deep/er/nest/.git").exists());
        assert!(wt.join("deep/er/nest/a.txt").exists());
        assert!(wt.join(".git").is_file());
        assert!(git::out(&wt, &["status", "--porcelain"]).is_ok());
        let link = std::fs::read_to_string(wt.join(".git")).unwrap();
        std::fs::write(wt.join(".git"), "gitdir: /elsewhere\n").unwrap();
        put_back_link(&wt);
        let now = std::fs::read_to_string(wt.join(".git")).unwrap();
        let real = |l: &str| Path::new(l.trim().strip_prefix("gitdir: ").unwrap()).canonicalize();
        assert_eq!(real(&now).unwrap(), real(&link).unwrap());
    }

    #[test]
    fn a_submodule_from_before_the_run_stays_until_it_is_changed() {
        let (_h, _clone, wt, _) = copy("copies-submodule");
        for name in ["lib", "ui"] {
            std::fs::create_dir_all(wt.join(name)).unwrap();
            let own = of(&wt).unwrap().own.join("modules").join(name);
            std::fs::create_dir_all(&own).unwrap();
            let says = format!("gitdir: {}\n", own.display());
            std::fs::write(wt.join(name).join(".git"), says).unwrap();
        }
        note_submodules(&wt);
        let kept = guarded(&wt);
        assert!(kept.contains(&wt.join("lib/.git")));
        assert!(kept.contains(&of(&wt).unwrap().own.join("modules")));
        std::fs::write(wt.join("ui/.git"), "gitdir: ../g\n").unwrap();
        drop_nested(&wt);
        assert!(wt.join("lib/.git").is_file() && !wt.join("ui/.git").exists());
    }

    /// No commit of the copy has what the run did in a submodule: files that
    /// changed, a commit of its own, or anything once its `.git` says
    /// something else.
    #[test]
    fn work_in_a_submodule_is_beside_the_change() {
        let (_h, _clone, wt, _) = copy("copies-sub-work");
        let modules = of(&wt).unwrap().own.join("modules");
        std::fs::create_dir_all(&modules).unwrap();
        for name in ["lib", "own", "tool"] {
            let made = home::root().join("elsewhere").join(name);
            repo(&made);
            let head = git::out(&made, &["rev-parse", "HEAD"]).unwrap();
            std::fs::rename(made.join(".git"), modules.join(name)).unwrap();
            std::fs::rename(&made, wt.join(name)).unwrap();
            let says = format!("gitdir: {}\n", modules.join(name).display());
            std::fs::write(wt.join(name).join(".git"), says).unwrap();
            let entry = format!("160000,{},{name}", head.trim());
            git::out(&wt, &["update-index", "--add", "--cacheinfo", &entry]).unwrap();
        }
        git::out(&wt, &["commit", "-q", "-m", "with submodules"]).unwrap();
        let base = git::out(&wt, &["rev-parse", "HEAD"]).unwrap();
        remember(&wt, base.trim()).unwrap();
        note_submodules(&wt);
        assert_eq!(beside(&wt).unwrap(), Vec::<String>::new());

        std::fs::write(wt.join("lib/a.txt"), "changed\n").unwrap();
        assert_eq!(beside(&wt).unwrap(), ["lib"]);
        let mut c = git::committing(&wt);
        c.env("GIT_DIR", modules.join("own"))
            .env_remove("GIT_COMMON_DIR")
            .env("GIT_WORK_TREE", wt.join("own"))
            .args(["commit", "-q", "--allow-empty", "-m", "of its own"]);
        git::run(c).unwrap();
        assert_eq!(beside(&wt).unwrap(), ["lib", "own"]);
        std::fs::write(wt.join("tool/.git"), "gitdir: ../g\n").unwrap();
        assert_eq!(beside(&wt).unwrap(), ["lib", "own", "tool"]);
        std::fs::remove_dir_all(wt.join("tool")).unwrap();
        assert_eq!(beside(&wt).unwrap(), ["lib", "own"]);
    }

    #[test]
    fn git_stops_in_a_copy_whose_folders_moved() {
        let (_h, clone, wt, _) = copy("copies-moved");
        assert!(!any_moved(&home::work_dir()));
        // What a person's own git does in their clone is no move.
        git::out(&clone, &["config", "user.name", "Priya R."]).unwrap();
        git::out(&clone, &["branch", "priya/total"]).unwrap();
        assert!(!any_moved(&wt) && git::out(&wt, &["status"]).is_ok());
        let list = clone.join(".git/worktrees");
        let aside = clone.join(".git/w2");
        std::fs::rename(&list, &aside).unwrap();
        std::fs::create_dir_all(&list).unwrap();
        std::fs::rename(aside.join("run_1"), list.join("run_1")).unwrap();
        assert!(any_moved(&wt) && any_moved(&home::work_dir()));
        assert!(git::out(&wt, &["status"]).is_err());
        put_back_link(&wt);
        assert!(!wt.join(".git").exists() && wt.join("a.txt").exists());
    }

    #[test]
    fn gits_own_files_are_kept_from_runs_and_checks() {
        let (_h, clone, wt, _) = copy("copies-kept");
        let kept = guarded(&home::work_dir());
        let common = clone.canonicalize().unwrap().join(".git");
        for f in ["config", "hooks", "info", "modules", "objects/info"] {
            assert!(kept.contains(&common.join(f)), "{f}: {kept:?}");
        }
        assert!(kept.contains(&wt.join(".git")));
        // CoderHelm's own clone: the run's branch is in it.
        assert!(!kept.contains(&common.join("refs")));
        // A person's clone: the copy is on no branch.
        let theirs = home::root().join("elsewhere/theirs");
        repo(&theirs);
        let w = home::work_dir().join("run_4");
        let to = w.to_string_lossy();
        git::out(&theirs, &["worktree", "add", "-q", "--detach", &to]).unwrap();
        remember(&w, "").unwrap();
        let kept = guarded(&w);
        for f in ["refs", "logs", "HEAD", "index"] {
            assert!(kept.contains(&theirs.canonicalize().unwrap().join(".git").join(f)));
        }
        std::fs::write(w.join("b.txt"), "b\n").unwrap();
        assert!(git::commit_all(&w, "work").unwrap());
        let sb = repro::Sandbox::detect();
        let c = of(&wt).unwrap();
        let can = |script: &str| {
            let argv = repro::wrap(
                &sb,
                &["/bin/sh".into(), "-c".into(), script.into()],
                &wt.canonicalize().unwrap(),
                &c.own,
                &home::user_home(),
                &home::root().canonicalize().unwrap(),
                std::slice::from_ref(&c.own),
                &guarded(&wt),
            )?;
            let mut cmd = Command::new(&argv[0]);
            cmd.args(&argv[1..]).current_dir(&wt);
            Some(cmd.output().ok()?.status.success())
        };
        // Only where the sandbox works (a Linux machine may refuse it).
        if can("true") == Some(true) {
            assert_eq!(can("echo x > plain.txt"), Some(true));
            for s in [
                "echo x > .git",
                "rm .git",
                "mv .git g",
                &format!("echo x >> {}", common.join("config").display()),
                &format!("touch {}", common.join("modules/x").display()),
                &format!("echo x > {}", c.own.join("commondir").display()),
            ] {
                assert_eq!(can(s), Some(false), "{s}");
            }
        }
    }
}
