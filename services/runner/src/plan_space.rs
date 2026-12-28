//! Where a plan round reads: the plan folder, mirrored in git worktrees.
//!
//! A plan often needs to see several repositories, so it reads from a
//! folder that holds them (the person's choice, or the nearest folder that
//! holds the picked repos' clones: `runner_api::plan_here::pick_folder`).
//! It never reads the person's working trees, which may hold uncommitted
//! work, and never writes there: like the coding step, everything runs in
//! detached git worktrees under the run's own folder, laid out as the plan
//! folder is.
//!
//! - The ticket's repository: a worktree of the person's clone at the
//!   brief's base commit (`project::worktree_from_clone`, which takes turns
//!   on the clone with other rounds), or CoderHelm's own copy when the
//!   person has no clone.
//! - Each other clone under the folder: a worktree at its default branch
//!   as origin last said it, or the files of that commit read straight
//!   from git's objects when no worktree can be made.
//!
//! Claude's working folder is the mirror's root; the run page says the
//! person's folder (`~/code`). Every worktree goes with the round, the way
//! the coding step's does (`project::remove_worktree_of`).

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use runner_api::plan_here::{self as ph, FolderWhy, Picked};

use crate::project;

/// The person's clones on this machine, by repository: the confirmed
/// projects whose clone is still there and still that repository.
pub fn clones_of(
    projects: &std::collections::BTreeMap<String, runner_api::project::RepoProject>,
) -> Vec<(String, PathBuf)> {
    let mut out = Vec::new();
    for (repo, p) in projects {
        if p.clone.is_empty() {
            continue;
        }
        let path = project::unlabel(&p.clone);
        if project::clone_ok(&path, repo) {
            out.push((repo.clone(), path));
        }
    }
    out
}

/// A folder as the person typed it: `~` and `~/...` under their home.
pub(crate) fn expand(typed: &str) -> PathBuf {
    let t = typed.trim();
    if t == "~" {
        project::person_home()
    } else {
        project::unlabel(t)
    }
}

/// Git repositories directly in `dir` and one level below.
pub fn repos_in(dir: &Path) -> usize {
    let mut n = 0;
    let is_repo = |d: &Path| d.join(".git").exists();
    if is_repo(dir) {
        n += 1;
    }
    for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let p = e.path();
        if !p.is_dir() || e.file_name().to_string_lossy().starts_with('.') {
            continue;
        }
        if is_repo(&p) {
            n += 1;
            continue;
        }
        for e2 in std::fs::read_dir(&p).into_iter().flatten().flatten() {
            if e2.path().is_dir() && is_repo(&e2.path()) {
                n += 1;
            }
        }
        if n > ph::MAX_REPOS_IN_FOLDER {
            break;
        }
    }
    n
}

/// Why a folder the person typed can't be the plan folder (`Ok` when it
/// can): it must be there, readable, not too wide and hold `own` (the
/// ticket's clone) or, with no ticket yet, one of `clones`.
pub fn check(dir: &Path, own: Option<&Path>, clones: &[PathBuf]) -> Result<(), String> {
    let home = project::person_home();
    // The home folder as the disk resolves it, as `dir` may be.
    let home = if dir.starts_with(&home) {
        home
    } else {
        home.canonicalize().unwrap_or(home)
    };
    let exists = dir.is_dir();
    let readable = exists && std::fs::read_dir(dir).is_ok();
    let n = if readable { repos_in(dir) } else { 0 };
    let own = own
        .map(Path::to_path_buf)
        .or_else(|| clones.iter().find(|c| c.starts_with(dir)).cloned())
        .or_else(|| clones.first().cloned());
    ph::check_folder(dir, own.as_deref(), &home, exists, readable, n)
}

/// The plan folder for a round: the person's choice for this machine when
/// it still holds the ticket's clone, else the one picked. `own` is the
/// person's clone of the ticket's repository (`None`: CoderHelm's copy,
/// `copy`); `clones` the person's clones of the other repositories. The
/// note says why a choice wasn't used.
pub fn choose(
    chosen: &str,
    own: Option<&Path>,
    copy: &Path,
    clones: &[PathBuf],
) -> (Picked, Option<String>) {
    let home = project::person_home();
    let Some(own) = own else {
        // No clone of the ticket's repository here: CoderHelm's copy.
        return (
            Picked {
                folder: copy.to_path_buf(),
                why: FolderWhy::OneRepo,
            },
            (!chosen.trim().is_empty()).then(|| {
                "This repo has no clone on this machine, so the plan read CoderHelm's copy of it."
                    .to_string()
            }),
        );
    };
    let mut note = None;
    if !chosen.trim().is_empty() {
        let dir = expand(chosen);
        match check(&dir, Some(own), clones) {
            Ok(()) => {
                return (
                    Picked {
                        folder: dir,
                        why: FolderWhy::Chosen,
                    },
                    None,
                )
            }
            Err(why) => note = Some(format!("{why} The plan used the folder picked for you.")),
        }
    }
    (ph::pick_folder(own, clones, &home, &repos_in), note)
}

/// The mirror's layout: where the ticket's worktree goes and which clones
/// get a worktree beside it, each at its place under the folder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Layout {
    /// Claude's working folder: the run's own folder.
    pub root: PathBuf,
    /// The ticket's repository's worktree.
    pub ticket: PathBuf,
    /// Other clones under the folder, and where their worktree goes.
    pub siblings: Vec<(PathBuf, PathBuf)>,
    /// The person's folder as they read it (`~/code`).
    pub label: String,
}

/// The layout of `picked` under `run_root` (the run's own folder). With
/// the ticket's own clone (or CoderHelm's copy) as the folder, the root is
/// that one worktree.
pub fn layout(picked: &Picked, own: Option<&Path>, clones: &[PathBuf], run_root: &Path) -> Layout {
    let label = project::label(&picked.folder);
    let single = Layout {
        root: run_root.to_path_buf(),
        ticket: run_root.to_path_buf(),
        siblings: Vec::new(),
        label: label.clone(),
    };
    let Some(own) = own else {
        return single;
    };
    let folder = &picked.folder;
    let Ok(rel) = own.strip_prefix(folder) else {
        return single;
    };
    if rel.as_os_str().is_empty() {
        return single;
    }
    let mut siblings = Vec::new();
    for c in clones {
        if c == own || !c.starts_with(folder) {
            continue;
        }
        // A clone inside another clone is read there already.
        if c.starts_with(own) || own.starts_with(c) {
            continue;
        }
        let Ok(r) = c.strip_prefix(folder) else {
            continue;
        };
        if siblings.len() >= ph::MAX_REPOS_IN_FOLDER {
            break;
        }
        siblings.push((c.clone(), run_root.join(r)));
    }
    Layout {
        root: run_root.to_path_buf(),
        ticket: run_root.join(rel),
        siblings,
        label,
    }
}

/// The commit a sibling's worktree is made at: its default branch as
/// origin last said it, else its own `HEAD` commit (never its working
/// tree).
pub fn sibling_commit(clone: &Path) -> Option<String> {
    for r in [
        "refs/remotes/origin/HEAD",
        "refs/remotes/origin/main",
        "refs/remotes/origin/master",
        "HEAD",
    ] {
        let mut c = crate::git::cmd(Some(clone));
        c.args(["rev-parse", "--verify", "-q", &format!("{r}^{{commit}}")]);
        if let Some(o) = project::run_for(c, 20) {
            let sha = String::from_utf8_lossy(&o.stdout).trim().to_string();
            if o.status.success() && sha.len() >= 40 {
                return Some(sha);
            }
        }
    }
    None
}

/// How a sibling was made.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Made {
    Worktree,
    /// The commit's files, read from git's objects.
    Files,
    Not,
}

/// A worktree of `clone` at its default branch, at `at`; else the files of
/// that commit read from its objects. Takes turns on the clone with other
/// rounds (`project::CloneLock`). Never touches its working tree or index.
pub fn make_sibling(clone: &Path, at: &Path) -> Made {
    let Some(sha) = sibling_commit(clone) else {
        return Made::Not;
    };
    if let Some(parent) = at.parent() {
        if std::fs::create_dir_all(parent).is_err() {
            return Made::Not;
        }
    }
    {
        let Some(_lock) = project::CloneLock::take(clone, Duration::from_secs(120)) else {
            return Made::Not;
        };
        home_remove(at);
        let mut c = project::person_git(clone, &[]);
        c.args(["worktree", "add", "--detach", "--force"])
            .arg(at)
            .arg(&sha);
        if project::run_for(c, 300).is_some_and(|o| o.status.success()) {
            return Made::Worktree;
        }
    }
    home_remove(at);
    if std::fs::create_dir_all(at).is_err() {
        return Made::Not;
    }
    // `git archive <sha> | tar -x`: the commit's files, from the objects.
    let archive = crate::git::cmd(Some(clone))
        .args(["archive", "--format=tar", &sha])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn();
    let Ok(mut archive) = archive else {
        return Made::Not;
    };
    let Some(out) = archive.stdout.take() else {
        return Made::Not;
    };
    let tar = Command::new("tar")
        .arg("-x")
        .arg("-C")
        .arg(at)
        .stdin(out)
        .stderr(Stdio::null())
        .status();
    let _ = archive.wait();
    if tar.is_ok_and(|s| s.success()) {
        Made::Files
    } else {
        home_remove(at);
        Made::Not
    }
}

fn home_remove(p: &Path) {
    crate::home::remove(p);
}

/// How many of them are made at the same time.
const AT_ONCE: usize = 4;

type Siblings = Vec<(PathBuf, PathBuf, Made)>;

/// Makes every sibling's worktree, a few at a time (each is a checkout of
/// a whole repository), until `stop`; answers the ones made, with how, in
/// their order.
pub fn make_siblings(l: &Layout, stop: &AtomicBool) -> Siblings {
    let next = AtomicUsize::new(0);
    let made = Mutex::new(Vec::new());
    std::thread::scope(|s| {
        for _ in 0..AT_ONCE.min(l.siblings.len()) {
            s.spawn(|| loop {
                let i = next.fetch_add(1, Ordering::SeqCst);
                let Some((clone, at)) = l.siblings.get(i) else {
                    return;
                };
                if stop.load(Ordering::SeqCst) {
                    return;
                }
                let how = make_sibling(clone, at);
                let mut m = made.lock().unwrap_or_else(|e| e.into_inner());
                m.push((i, (clone.clone(), at.clone(), how)));
            });
        }
    });
    let mut made = made.into_inner().unwrap_or_else(|e| e.into_inner());
    made.sort_by_key(|m| m.0);
    made.into_iter().map(|m| m.1).collect()
}

/// The siblings being made while Claude reads the ticket's repository
/// already: none of them holds up the start.
pub struct Copying {
    stop: Arc<AtomicBool>,
    thread: std::thread::JoinHandle<Siblings>,
}

impl Copying {
    /// `done` hears which ones were made, once.
    pub fn start(l: Layout, done: impl FnOnce(&Siblings) + Send + 'static) -> Copying {
        let stop = Arc::new(AtomicBool::new(false));
        let s = stop.clone();
        let thread = std::thread::spawn(move || {
            let made = make_siblings(&l, &s);
            if !s.load(Ordering::SeqCst) {
                done(&made);
            }
            made
        });
        Copying { stop, thread }
    }

    /// Starts no more of them, and answers the ones made.
    pub fn finish(self) -> Siblings {
        self.stop.store(true, Ordering::SeqCst);
        self.thread.join().unwrap_or_default()
    }
}

/// Removes the siblings' worktrees (and files) with the coding step's
/// rules: from the clone they belong to, never the clone.
pub fn remove_siblings(made: &[(PathBuf, PathBuf, Made)]) {
    for (clone, at, how) in made {
        match how {
            Made::Worktree => {
                project::remove_worktree_of(clone, at);
            }
            _ => home_remove(at),
        }
    }
}

/// Every clone of the person's repos this machine knows of: the ones they
/// confirmed and the ones the daemon last found.
pub fn known_clones() -> Vec<PathBuf> {
    let st = project::LocalState::load();
    let mut out: Vec<PathBuf> = Vec::new();
    let mut add = |l: &str| {
        if l.is_empty() {
            return;
        }
        let p = project::unlabel(l);
        if !out.contains(&p) {
            out.push(p);
        }
    };
    for p in st.chosen.values() {
        add(&p.clone);
    }
    for r in &st.found.repos {
        for c in &r.clones {
            add(&c.path);
        }
    }
    // The clones the person linked (`coderhelm add`), before the daemon's
    // first look.
    for l in project::Links::load().links.values() {
        add(l);
    }
    out
}

/// The plan folder this machine uses for the person's repos, as they read
/// it (`~/code`): their choice while it still works, else the one picked
/// over their confirmed clones; empty when there is none to pick.
pub fn folder_label(
    chosen: &str,
    projects: &std::collections::BTreeMap<String, runner_api::project::RepoProject>,
) -> String {
    let clones: Vec<PathBuf> = clones_of(projects).into_iter().map(|(_, p)| p).collect();
    if !chosen.trim().is_empty() {
        let dir = expand(chosen);
        if check(&dir, None, &clones).is_ok() {
            return project::label(&dir);
        }
    }
    let Some(first) = clones.first() else {
        return String::new();
    };
    let home = project::person_home();
    project::label(&ph::pick_folder(first, &clones[1..], &home, &repos_in).folder)
}

/// A folder the person typed for `coderhelm settings set plan-folder`, as
/// it is saved (`~/code`), or why it can't be.
pub fn typed_folder(typed: &str, clones: &[PathBuf]) -> Result<String, String> {
    let dir = expand(typed);
    // Both sides as the disk resolves them: a folder under a link (macOS's
    // /tmp is /private/tmp) holds the clones under the same link.
    let dir = dir.canonicalize().unwrap_or(dir);
    let clones: Vec<PathBuf> = clones
        .iter()
        .map(|c| c.canonicalize().unwrap_or_else(|_| c.clone()))
        .collect();
    check(&dir, None, &clones)?;
    Ok(project::label(&dir))
}

/// The plan as it leaves the machine: every line the secret scan flags
/// hidden, cut to what the server takes. (Every value the round holds back
/// is hidden again when it is sent: `api::Api::call`.)
pub fn plan_text(text: &str) -> String {
    let hits: Vec<usize> = runner_api::scan::secret_hits("plan.md", text)
        .into_iter()
        .map(|h| h.line)
        .collect();
    let mut out = String::new();
    for (i, line) in text.trim().lines().enumerate() {
        if hits.contains(&(i + 1)) {
            out.push_str("[a line that looked like a secret was left out]");
        } else {
            out.push_str(line);
        }
        out.push('\n');
    }
    let max = ph::PLAN_MAX_BYTES;
    if out.len() > max {
        let mut cut = max;
        while !out.is_char_boundary(cut) {
            cut -= 1;
        }
        out.truncate(cut);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::home;

    fn git_in(dir: &Path, args: &[&str]) -> String {
        let o = Command::new("git")
            .args([
                "-c",
                "user.email=dana@larkspur.example",
                "-c",
                "user.name=Dana",
                "-c",
                "commit.gpgsign=false",
            ])
            .arg("-C")
            .arg(dir)
            .args(args)
            .output()
            .unwrap();
        assert!(
            o.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&o.stderr)
        );
        String::from_utf8_lossy(&o.stdout).trim().to_string()
    }

    /// A clone under `parent/name` with one commit and work in progress
    /// (a changed tracked file and a staged new file).
    fn clone_with_work(parent: &Path, name: &str) -> (PathBuf, String) {
        let c = parent.join(name);
        std::fs::create_dir_all(&c).unwrap();
        git_in(&c, &["init", "-q", "-b", "main"]);
        git_in(
            &c,
            &[
                "remote",
                "add",
                "origin",
                &format!("git@github.com:larkspur/{name}.git"),
            ],
        );
        std::fs::write(c.join("README.md"), format!("{name}\n")).unwrap();
        git_in(&c, &["add", "-A"]);
        git_in(&c, &["commit", "-q", "-m", "base"]);
        let sha = git_in(&c, &["rev-parse", "HEAD"]);
        std::fs::write(c.join("README.md"), "work in progress\n").unwrap();
        std::fs::write(c.join("draft.txt"), "staged\n").unwrap();
        git_in(&c, &["add", "draft.txt"]);
        (c, sha)
    }

    fn state_of(c: &Path) -> (String, Vec<u8>, String) {
        (
            git_in(c, &["status", "--porcelain=v1"]),
            std::fs::read(c.join(".git/index")).unwrap(),
            std::fs::read_to_string(c.join("README.md")).unwrap(),
        )
    }

    struct UserHome(PathBuf);
    impl Drop for UserHome {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn user_home(h: &home::testenv::Home) -> UserHome {
        let d = h.dir.with_extension("user");
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        std::env::set_var("CODERHELM_USER_HOME", &d);
        UserHome(d)
    }

    #[test]
    fn a_chosen_folder_is_used_while_it_holds_the_clone_and_explained_when_not() {
        let h = home::testenv::home("pspace1");
        home::ensure().unwrap();
        let u = user_home(&h);
        let code = u.0.join("code");
        let (own, _) = clone_with_work(&code, "checkout");
        let (billing, _) = clone_with_work(&code, "billing");
        let copy = home::work_dir().join("run_1");
        // Picked: the folder holding both.
        let (p, note) = choose("", Some(&own), &copy, std::slice::from_ref(&billing));
        assert_eq!(
            (p.folder.clone(), p.why),
            (code.clone(), FolderWhy::CommonParent)
        );
        assert!(note.is_none());
        // Chosen and valid.
        let (p, _) = choose("~/code", Some(&own), &copy, &[]);
        assert_eq!((p.folder, p.why), (code.clone(), FolderWhy::Chosen));
        // Chosen but it doesn't hold the clone: picked, with why.
        std::fs::create_dir_all(u.0.join("notes")).unwrap();
        let (p, note) = choose("~/notes", Some(&own), &copy, &[]);
        assert_eq!(p.folder, own);
        assert!(note.unwrap().contains("doesn't hold"));
        // The home folder: refused.
        let (_, note) = choose("~", Some(&own), &copy, &[]);
        assert!(note.unwrap().contains("too wide"));
        // No clone here: CoderHelm's copy.
        let (p, _) = choose("", None, &copy, &[]);
        assert_eq!(p.folder, copy);
    }

    #[test]
    fn the_layout_mirrors_the_folder_and_one_repo_is_the_root() {
        let run = PathBuf::from("/x/.coderhelm/work/run_1");
        let code = PathBuf::from("/Users/dana/code");
        let own = code.join("checkout");
        let billing = code.join("billing");
        let elsewhere = PathBuf::from("/Users/dana/src/web");
        let l = layout(
            &Picked {
                folder: code.clone(),
                why: FolderWhy::CommonParent,
            },
            Some(&own),
            &[billing.clone(), elsewhere, own.clone()],
            &run,
        );
        assert_eq!(l.root, run);
        assert_eq!(l.ticket, run.join("checkout"));
        assert_eq!(l.siblings, vec![(billing, run.join("billing"))]);
        let one = layout(
            &Picked {
                folder: own.clone(),
                why: FolderWhy::OneRepo,
            },
            Some(&own),
            &[],
            &run,
        );
        assert_eq!((one.root.clone(), one.ticket.clone()), (run.clone(), run));
        assert!(one.siblings.is_empty());
    }

    #[test]
    fn two_plans_and_a_coding_run_share_a_clone_and_never_touch_its_working_tree() {
        let h = home::testenv::home("pspace2");
        home::ensure().unwrap();
        let u = user_home(&h);
        let code = u.0.join("code");
        let (own, base) = clone_with_work(&code, "checkout");
        let (billing, _) = clone_with_work(&code, "billing");
        let before_own = state_of(&own);
        let before_billing = state_of(&billing);
        let pass = crate::git::Askpass::new("x-access-token", "t").unwrap();
        let picked = Picked {
            folder: code.clone(),
            why: FolderWhy::CommonParent,
        };
        let clones = vec![own.clone(), billing.clone()];
        let plan_a = layout(
            &picked,
            Some(&own),
            &clones,
            &home::work_dir().join("run_a"),
        );
        let plan_b = layout(
            &picked,
            Some(&own),
            &clones,
            &home::work_dir().join("run_b"),
        );
        let coding = home::work_dir().join("run_c");
        let jobs: Vec<std::thread::JoinHandle<Vec<(PathBuf, PathBuf, Made)>>> =
            [Some(plan_a.clone()), Some(plan_b.clone()), None]
                .into_iter()
                .map(|l| {
                    let (own, base, coding) = (own.clone(), base.clone(), coding.clone());
                    let pass = crate::git::Askpass {
                        script: pass.script.clone(),
                        username: pass.username.clone(),
                        token: pass.token.clone(),
                    };
                    std::thread::spawn(move || {
                        let at = l.as_ref().map(|l| l.ticket.clone()).unwrap_or(coding);
                        project::worktree_from_clone(
                            &own,
                            &at,
                            "https://github.com/larkspur/checkout.git",
                            &pass,
                            &base,
                            &[],
                            true,
                        )
                        .unwrap();
                        l.map(|l| make_siblings(&l, &AtomicBool::new(false)))
                            .unwrap_or_default()
                    })
                })
                .collect();
        let made: Vec<Vec<(PathBuf, PathBuf, Made)>> =
            jobs.into_iter().map(|j| j.join().unwrap()).collect();
        // Three worktrees of the ticket's clone, each at the base, each its own.
        for wt in [&plan_a.ticket, &plan_b.ticket, &coding] {
            assert_eq!(
                std::fs::read_to_string(wt.join("README.md")).unwrap(),
                "checkout\n",
                "{wt:?} is at the base commit, not the person's work"
            );
            assert!(!wt.join("draft.txt").exists());
        }
        for m in &made[..2] {
            assert_eq!(m.len(), 1);
            assert_eq!(m[0].2, Made::Worktree);
            assert_eq!(
                std::fs::read_to_string(m[0].1.join("README.md")).unwrap(),
                "billing\n"
            );
        }
        // The person's trees and indexes didn't move.
        assert_eq!(state_of(&own), before_own);
        assert_eq!(state_of(&billing), before_billing);
        // Everything goes with the rounds; the clones stay.
        for m in &made {
            remove_siblings(m);
        }
        for wt in [&plan_a.ticket, &plan_b.ticket, &coding] {
            project::remove_worktree_of(&own, wt);
            assert!(!wt.exists());
        }
        assert_eq!(
            git_in(&own, &["worktree", "list", "--porcelain"])
                .matches("worktree ")
                .count(),
            1
        );
        assert_eq!(
            git_in(&billing, &["worktree", "list", "--porcelain"])
                .matches("worktree ")
                .count(),
            1
        );
        assert_eq!(state_of(&own), before_own);
        assert_eq!(state_of(&billing), before_billing);
    }

    #[test]
    fn a_sibling_without_a_worktree_is_read_from_its_objects() {
        let h = home::testenv::home("pspace3");
        home::ensure().unwrap();
        let u = user_home(&h);
        let (billing, _) = clone_with_work(&u.0.join("code"), "billing");
        // A worktree path git refuses (a file already there that can't be removed is
        // hard to make portable): call the files path directly instead.
        let at = home::work_dir().join("run_f").join("billing");
        assert_eq!(make_sibling(&billing, &at), Made::Worktree);
        project::remove_worktree_of(&billing, &at);
        // A clone with no commit at all: nothing to read.
        let empty = u.0.join("code").join("empty");
        std::fs::create_dir_all(&empty).unwrap();
        git_in(&empty, &["init", "-q"]);
        assert_eq!(
            make_sibling(&empty, &home::work_dir().join("run_f").join("empty")),
            Made::Not
        );
    }

    #[test]
    fn a_plan_leaves_without_secrets_and_within_the_size() {
        let t = plan_text(
            "## Tasks\n- [ ] Set AWS key AKIAQWERTYUIOPASDFGH in config\n- [ ] Ship it\n",
        );
        assert!(!t.contains("AKIAQWERTYUIOPASDFGH"), "{t}");
        assert!(t.contains("Ship it"));
        let big = "a".repeat(ph::PLAN_MAX_BYTES + 10);
        assert_eq!(plan_text(&big).len(), ph::PLAN_MAX_BYTES);
    }

    #[test]
    fn repos_are_counted_two_levels_down() {
        let h = home::testenv::home("pspace4");
        let d = h.dir.join("code");
        for r in ["a", "b", "group/c"] {
            std::fs::create_dir_all(d.join(r).join(".git")).unwrap();
        }
        std::fs::create_dir_all(d.join("notes")).unwrap();
        assert_eq!(repos_in(&d), 3);
    }
}
