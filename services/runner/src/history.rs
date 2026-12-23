//! Git history for a copy, from a git folder of the runner's own.
//!
//! A copy made as a worktree leads git into the person's clone, whose
//! config can hold a remote's token, includes and programs to start. The
//! copy gets a git folder made here instead: a config the runner wrote, no
//! remote, no hook, and only the commits its base reaches. What the clone
//! holds beside them (unpushed branches, stashes) isn't in it.
//!
//! - [`own_folder`]: one per copy: its HEAD and index, and objects of its own
//!   with the base commit alone, so git works from the start. A run that
//!   commits writes there, never into the clone.
//! - [`Store`]: one per clone a run works in, kept between runs: the packs of
//!   what its base commits reach. The first is the size of that history; the
//!   next one adds only what is new. [`follow`] makes it while the run goes on
//!   already, then the copy's folder borrows it and git has the whole history.
//! - [`sweep`]: what isn't used for [`UNUSED_DAYS`], or whose clone is gone.
//!
//! Git reads the clone only to write packs, so objects the clone borrows
//! from elsewhere are packed like its own, and a worktree clone works like
//! any other. A shallow clone's history ends where it ends there. A clone
//! that fetches missing objects on demand is refused: packing it would fetch.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};

use crate::project::CloneLock;
use crate::{git, home};

/// The longest a clone's history may take to pack; past it the run goes on
/// without.
const PACKING: u64 = 180;

/// Days a history stays after the last run that used it.
pub const UNUSED_DAYS: u64 = 14;

/// The free disk a new history leaves, in megabytes, beside its own size.
const LEAVE_FREE_MB: u64 = 10 * 1024;

/// The only config a copy's git reads from its repository.
const CONFIG: &str = "[core]\n\trepositoryformatversion = 0\n\tbare = false\n\tlogallrefupdates = false\n\thooksPath = /dev/null\n";

/// Where the kept histories are.
pub fn dir() -> PathBuf {
    home::root().join("history")
}

/// The folder in [`dir`] with the git folders of the runs going on.
const RUNS: &str = "runs";

fn runs() -> PathBuf {
    dir().join(RUNS)
}

const LOW_DISK: &str = "this machine is low on disk";

/// A clone's kept history.
pub struct Store(PathBuf);

impl Store {
    fn of(clone: &Path) -> Store {
        let id = hex::encode(&Sha256::digest(clone.to_string_lossy().as_bytes())[..8]);
        Store(dir().join(id))
    }

    pub fn objects(&self) -> PathBuf {
        self.0.join("objects")
    }

    /// A run uses it now ([`sweep`]).
    fn used(&self) {
        let _ = std::fs::write(self.0.join("used"), "");
    }

    /// The bases packed already, newest last.
    fn bases(&self) -> Vec<String> {
        std::fs::read_to_string(self.0.join("bases"))
            .unwrap_or_default()
            .lines()
            .map(str::to_string)
            .collect()
    }
}

fn is_commit(sha: &str) -> bool {
    matches!(sha.len(), 40 | 64) && sha.chars().all(|c| c.is_ascii_hexdigit())
}

fn says(clone: &Path, args: &[&str]) -> Option<String> {
    git::out(clone, args).ok().map(|s| s.trim().to_string())
}

/// One pack at `to` of what `said` names in `clone`.
fn pack(clone: &Path, how: &[&str], said: &str, to: &Path) -> Result<(), &'static str> {
    let mut c = git::cmd(Some(clone));
    c.args(["pack-objects", "--delta-base-offset", "--threads=2", "-q"])
        .args(how)
        .arg(to)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut child = c.spawn().map_err(|_| "git didn't start")?;
    if let Some(mut to) = child.stdin.take() {
        let _ = to.write_all(said.as_bytes());
    }
    let until = Instant::now() + Duration::from_secs(PACKING);
    loop {
        match child.try_wait() {
            Ok(Some(s)) if s.success() => return Ok(()),
            Ok(Some(_)) => return Err("git couldn't copy it"),
            Ok(None) if Instant::now() < until => std::thread::sleep(Duration::from_millis(100)),
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return Err("copying it took too long");
            }
        }
    }
}

/// Whether the disk has room for the history of a clone whose git folder is
/// `clone_mb`, with [`LEAVE_FREE_MB`] left. A disk that can't be read counts
/// as full.
fn room(free_mb: Option<u64>, clone_mb: u64) -> bool {
    free_mb.is_some_and(|f| f > clone_mb.saturating_add(LEAVE_FREE_MB))
}

/// Packs what `base` reaches in `clone`, over what is kept from before.
/// `Err` says in a few words why there is none.
pub fn keep(clone: &Path, base: &str) -> Result<Store, &'static str> {
    if !is_commit(base) {
        return Err("the base commit isn't known");
    }
    let store = Store::of(clone);
    let _lock = CloneLock::take(&store.0, Duration::from_secs(PACKING))
        .ok_or("another run was still copying it")?;
    let bases = store.bases();
    if bases.iter().any(|b| b == base) {
        store.used();
        return Ok(store);
    }
    let size = says(
        clone,
        &["rev-parse", "--path-format=absolute", "--git-common-dir"],
    )
    .map_or(0, |d| {
        crate::project::disk_mb(&Path::new(&d).join("objects"))
    });
    if !room(crate::preflight::try_disk_free_mb(&home::root()).ok(), size) {
        return Err(LOW_DISK);
    }
    // Packing a partial clone would fetch every object it left out.
    let partial = says(
        clone,
        &[
            "config",
            "--get-regexp",
            r"^(extensions\.partialclone|remote\..*\.promisor)$",
        ],
    )
    .is_some_and(|v| !v.is_empty());
    if partial {
        return Err("the clone holds only part of its files (a partial clone)");
    }
    let shallow = says(clone, &["rev-parse", "--is-shallow-repository"]).as_deref() == Some("true");
    let packs = store.objects().join("pack");
    home::private_dir(&store.0)
        .and_then(|_| home::private_dir(&packs))
        .map_err(|_| "there was no room for it")?;
    // A shallow clone's end can move when it fetches more: packed whole
    // each time, so nothing is left out for being "had already".
    let had: String = bases
        .iter()
        .filter(|_| !shallow)
        .filter(|b| says(clone, &["cat-file", "-t", b]).as_deref() == Some("commit"))
        .map(|b| format!("^{b}\n"))
        .collect();
    pack(
        clone,
        &["--revs"],
        &format!("{base}\n{had}"),
        &packs.join("pack"),
    )?;
    if shallow {
        let from = says(
            clone,
            &[
                "rev-parse",
                "--path-format=absolute",
                "--git-path",
                "shallow",
            ],
        );
        let ends = from.and_then(|p| std::fs::read(p).ok());
        let ends = ends.ok_or("where its history ends isn't known")?;
        std::fs::write(store.0.join("shallow"), ends).map_err(|_| "there was no room for it")?;
    }
    let mut all = bases;
    all.push(base.to_string());
    std::fs::write(store.0.join("bases"), all.join("\n"))
        .map_err(|_| "there was no room for it")?;
    let _ = std::fs::write(store.0.join("clone"), clone.to_string_lossy().as_bytes());
    store.used();
    Ok(store)
}

/// The git folder of a run's copy, and where the history it borrows is: all
/// of this a run may read.
#[derive(Debug, Clone)]
pub struct Here {
    pub own: PathBuf,
    pub objects: PathBuf,
}

/// The folders for `run_id`'s copy of `clone`, empty yet: a sandbox can only
/// open one that is there when it starts.
pub fn folders(run_id: &str, clone: &Path) -> std::io::Result<Here> {
    let here = Here {
        own: runs().join(run_id),
        objects: Store::of(clone).objects(),
    };
    home::remove(&here.own);
    home::private_dir(&here.own)?;
    home::private_dir(&here.objects)?;
    Ok(here)
}

/// A run's git folder goes with the run.
pub fn forget(run_id: &str) {
    home::remove(&runs().join(run_id));
}

/// Gives the copy git and then its history, beside the run: nothing waits
/// for it. What went wrong is a line in the run's log; a full disk is said
/// once until there is room again.
pub fn start(run_id: String, clone: PathBuf, copy: PathBuf, base: String, here: Here) {
    std::thread::spawn(move || {
        let said = dir().join("low-disk-said");
        let made = own_folder(&clone, &copy, &base, &here.own)
            .and_then(|_| follow(&clone, &base, &here.own));
        let Err(why) = made else {
            home::remove(&said);
            return;
        };
        // The run ended first.
        if !here.own.exists() {
            return;
        }
        if why == LOW_DISK && (said.exists() || std::fs::write(&said, "").is_err()) {
            return;
        }
        crate::runlog::write(
            &run_id,
            "plan",
            &format!("Older commits come from CoderHelm's history tool in this plan: {why}."),
        );
    });
}

/// Removes the histories no run used for [`UNUSED_DAYS`], those whose clone
/// is gone, and the git folders of runs that aren't in `held`.
pub fn sweep(held: &[String]) {
    let entries = |d: PathBuf| std::fs::read_dir(d).into_iter().flatten().flatten();
    for e in entries(runs()) {
        if !held.contains(&e.file_name().to_string_lossy().to_string()) {
            home::remove(&e.path());
        }
    }
    let unused = Duration::from_secs(UNUSED_DAYS * 24 * 3600);
    let age = |p: &Path| p.metadata().and_then(|m| m.modified()).ok()?.elapsed().ok();
    for e in entries(dir()) {
        let store = Store(e.path());
        if e.file_name() == RUNS || !store.0.is_dir() {
            continue;
        }
        // One that was never finished has neither file: it goes once it is
        // as old as an unused one.
        let gone =
            std::fs::read_to_string(store.0.join("clone")).is_ok_and(|c| !Path::new(&c).exists());
        let last = age(&store.0.join("used")).or_else(|| age(&store.0));
        if !gone && last.is_none_or(|a| a <= unused) {
            continue;
        }
        // Not while a run copies into it.
        if let Some(_lock) = CloneLock::take(&store.0, Duration::ZERO) {
            home::remove(&store.0);
        }
    }
}

/// Makes `at` the git folder of `copy`, whose files are `base`'s, and leads
/// the copy's `.git` there. It holds the base commit alone, whose history
/// [`follow`] adds. The clone is only read. The runner's own git doesn't
/// look at that `.git` ([`crate::copies`]).
pub fn own_folder(clone: &Path, copy: &Path, base: &str, at: &Path) -> Result<(), &'static str> {
    if !is_commit(base) {
        return Err("the base commit isn't known");
    }
    let failed = |_: std::io::Error| "there was no room for it";
    for d in ["objects/info", "objects/pack", "refs/heads", "info"] {
        std::fs::create_dir_all(at.join(d)).map_err(failed)?;
    }
    let one = format!("{base}\n");
    for (f, text) in [("config", CONFIG), ("HEAD", &one), ("shallow", &one)] {
        std::fs::write(at.join(f), text).map_err(failed)?;
    }
    let holds = git::out(clone, &["rev-list", "--objects", "--no-walk", base])
        .map_err(|_| "git couldn't read the base commit")?;
    pack(clone, &[], &holds, &at.join("objects/pack/pack"))?;
    // The index: what `base` holds, without touching the copy's files.
    let made = git::cmd(None)
        .args(["read-tree", base])
        .env("GIT_DIR", at)
        .env("GIT_WORK_TREE", copy)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
    if !made.is_ok_and(|s| s.success()) {
        return Err("git couldn't read it");
    }
    // Written in place: a sandbox that started already sees it.
    std::fs::write(copy.join(".git"), format!("gitdir: {}\n", at.display())).map_err(failed)
}

/// Gives the copy's folder `at` the whole history of `base`. Called while
/// the run goes on: what git reads before is one commit, after it all.
pub fn follow(clone: &Path, base: &str, at: &Path) -> Result<(), &'static str> {
    let store = keep(clone, base)?;
    let failed = |_: std::io::Error| "there was no room for it";
    let put = |f: &str, text: &[u8]| {
        let new = at.join(format!("{f}.new"));
        std::fs::write(&new, text).and_then(|_| std::fs::rename(&new, at.join(f)))
    };
    // The objects first: a history without its end marked needs them all.
    let objects = format!("{}\n", store.objects().display());
    put("objects/info/alternates", objects.as_bytes()).map_err(failed)?;
    match std::fs::read(store.0.join("shallow")) {
        Ok(ends) => put("shallow", &ends).map_err(failed),
        Err(_) => {
            home::remove(&at.join("shallow"));
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn g(dir: &Path, args: &[&str]) -> String {
        git::out(dir, args).unwrap().trim().to_string()
    }

    fn commit(dir: &Path, text: &str, message: &str) -> String {
        std::fs::write(dir.join("a.txt"), text).unwrap();
        g(dir, &["add", "-A"]);
        g(dir, &["commit", "-q", "-m", message]);
        g(dir, &["rev-parse", "HEAD"])
    }

    fn clone_at(root: &Path) -> (PathBuf, String) {
        let c = root.join("theirs");
        std::fs::create_dir_all(&c).unwrap();
        g(&c, &["init", "-q", "-b", "main"]);
        g(&c, &["config", "user.email", "priya@larkspur.example"]);
        g(&c, &["config", "user.name", "Priya Raman"]);
        let base = commit(&c, "one\n", "Cache the cart");
        (c, base)
    }

    /// The copy's files as a run gets them, with its own git folder.
    fn copy_of(clone: &Path, base: &str, name: &str) -> PathBuf {
        // Outside the runs' folder, where the runner's git reads its own record.
        let copy = home::root().join("copies-of-tests").join(name);
        std::fs::create_dir_all(&copy).unwrap();
        std::fs::write(
            copy.join("a.txt"),
            g(clone, &["show", &format!("{base}:a.txt")]) + "\n",
        )
        .unwrap();
        let at = home::root()
            .join("copies-of-tests")
            .join(format!("{name}.git"));
        own_folder(clone, &copy, base, &at).unwrap();
        // One commit and a clean copy, before its history is there.
        assert_eq!(g(&copy, &["rev-list", "--count", "HEAD"]), "1");
        assert_eq!(g(&copy, &["status", "--porcelain"]), "");
        follow(clone, base, &at).unwrap();
        copy
    }

    #[test]
    fn a_copy_reads_its_history_and_nothing_else_of_the_clone() {
        let _h = home::testenv::home("history");
        home::ensure().unwrap();
        let (clone, base) = clone_at(&home::root());
        g(&clone, &["checkout", "-q", "-b", "secret-idea"]);
        let unpushed = commit(&clone, "two\n", "Not pushed");
        g(&clone, &["checkout", "-q", "main"]);
        g(
            &clone,
            &[
                "config",
                "remote.origin.url",
                "https://x:planted@example.invalid/a.git",
            ],
        );

        let copy = copy_of(&clone, &base, "run_1");
        assert!(g(&copy, &["log", "--oneline"]).contains("Cache the cart"));
        assert!(g(&copy, &["blame", "a.txt"]).contains("Priya Raman"));
        assert_eq!(g(&copy, &["grep", "one"]), "a.txt:one");
        assert_eq!(g(&copy, &["status", "--porcelain"]), "");
        assert!(git::out(&copy, &["cat-file", "-t", &unpushed]).is_err());
        assert!(!g(&copy, &["config", "--list", "--local"]).contains("planted"));

        // A run may commit in it; the clone and the kept history don't change.
        let kept = std::fs::read_dir(Store::of(&clone).objects().join("pack"))
            .unwrap()
            .count();
        std::fs::write(copy.join("a.txt"), "three\n").unwrap();
        for a in [
            &["config", "user.email", "priya@larkspur.example"][..],
            &["config", "user.name", "Priya Raman"],
            &["commit", "-q", "-a", "-m", "Work"],
        ] {
            g(&copy, a);
        }
        let work = g(&copy, &["rev-parse", "HEAD"]);
        assert!(git::out(&clone, &["cat-file", "-t", &work]).is_err());
        assert_eq!(g(&clone, &["rev-parse", "HEAD"]), base);
        let now = std::fs::read_dir(Store::of(&clone).objects().join("pack"))
            .unwrap()
            .count();
        assert_eq!(kept, now);
    }

    #[test]
    fn the_next_base_adds_only_what_is_new() {
        let _h = home::testenv::home("history-next");
        home::ensure().unwrap();
        let (clone, first) = clone_at(&home::root());
        let store = keep(&clone, &first).unwrap();
        let packs = || {
            std::fs::read_dir(store.objects().join("pack"))
                .unwrap()
                .flatten()
                .filter(|e| e.path().extension().is_some_and(|x| x == "pack"))
                .count()
        };
        keep(&clone, &first).unwrap();
        assert_eq!(packs(), 1, "the same base is packed once");
        let second = commit(&clone, "two\n", "Stream the page");
        let copy = copy_of(&clone, &second, "run_2");
        assert_eq!(packs(), 2);
        assert_eq!(g(&copy, &["rev-list", "--count", "HEAD"]), "2");
        g(&copy, &["fsck", "--connectivity-only"]);
    }

    #[test]
    fn borrowed_shallow_worktree_and_partial_clones() {
        let _h = home::testenv::home("history-kinds");
        home::ensure().unwrap();
        let root = home::root();
        let (clone, _) = clone_at(&root);
        let base = commit(&clone, "two\n", "Stream the page");
        let from = clone.to_string_lossy().to_string();

        g(&root, &["clone", "-q", "--shared", &from, "borrows"]);
        let copy = copy_of(&root.join("borrows"), &base, "run_borrows");
        assert_eq!(g(&copy, &["rev-list", "--count", "HEAD"]), "2");

        g(&clone, &["worktree", "add", "-q", "--detach", "../linked"]);
        let copy = copy_of(&root.join("linked"), &base, "run_linked");
        assert_eq!(g(&copy, &["rev-list", "--count", "HEAD"]), "2");

        let url = format!("file://{from}");
        let out = git::cmd(Some(&root))
            .args([
                "-c",
                "protocol.file.allow=always",
                "clone",
                "-q",
                "--depth=1",
                &url,
                "shallow",
            ])
            .status()
            .unwrap();
        assert!(out.success());
        let copy = copy_of(&root.join("shallow"), &base, "run_shallow");
        assert_eq!(g(&copy, &["rev-list", "--count", "HEAD"]), "1");

        g(&clone, &["config", "extensions.partialClone", "origin"]);
        g(&clone, &["config", "core.repositoryformatversion", "1"]);
        let e = keep(&clone, &commit(&clone, "3\n", "Three")).err().unwrap();
        assert!(e.contains("part of its files"), "{e}");
        assert!(keep(&clone, "HEAD").is_err());
    }

    #[test]
    fn a_full_disk_makes_no_history() {
        assert!(room(Some(LEAVE_FREE_MB + 500), 400));
        assert!(!room(Some(LEAVE_FREE_MB + 500), 500));
        assert!(!room(None, 0));
    }

    #[test]
    fn unused_histories_and_those_of_gone_clones_are_removed() {
        let _h = home::testenv::home("history-sweep");
        home::ensure().unwrap();
        let (clone, base) = clone_at(&home::root());
        let store = keep(&clone, &base).unwrap();
        sweep(&[]);
        assert!(store.0.exists(), "in use");
        let past = std::time::SystemTime::now() - Duration::from_secs(UNUSED_DAYS * 24 * 3600 + 60);
        let used = std::fs::File::options()
            .write(true)
            .open(store.0.join("used"));
        used.unwrap().set_modified(past).unwrap();
        sweep(&[]);
        assert!(!store.0.exists(), "unused");
        let store = keep(&clone, &base).unwrap();
        std::fs::remove_dir_all(&clone).unwrap();
        sweep(&[]);
        assert!(!store.0.exists(), "its clone is gone");
    }
}
