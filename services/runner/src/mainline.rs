//! Where a round starts, next to the repository's default branch.
//!
//! What the runner starts outside Claude's sandbox takes its orders from
//! the files it finds: a setup command runs a package's scripts, git reads
//! `.gitmodules` and `.lfsconfig`, a version manager its version files. So
//! those files come from the default branch, and the runner finds out what
//! that is by itself: it asks GitHub for the branch and fetches it, whatever
//! the brief says. A round that starts from work not yet merged gets its
//! setup on the commit where that work left the default branch, and then
//! its own files back ([`Start::prepare`]).

use std::path::{Path, PathBuf};
use std::time::Duration;

use runner_api::upload::looks_like_sha;

use crate::git::{self, Askpass, GitError};
use crate::home;
use crate::project::{run_for, CloneLock};

/// Files that say where git gets more from.
const SOURCES: &[&str] = &[".gitmodules", ".lfsconfig"];

/// The repository on GitHub, and the round's way in.
#[derive(Clone)]
pub struct Origin {
    pub url: String,
    pub username: String,
    pub token: String,
}

/// Where one copy starts.
#[derive(Clone)]
pub struct Start {
    /// The commit the round was given.
    pub base: String,
    /// The newest commit of the default branch in it; `None` when the
    /// runner couldn't tell.
    pub main: Option<String>,
    /// For what a clone doesn't hold (one with only some of its files).
    pub origin: Option<Origin>,
}

fn failed() -> GitError {
    GitError { class: "failed" }
}

fn remote(dir: &Path) -> std::process::Command {
    let c = git::cmd(Some(dir));
    // Tests keep their origin on disk.
    #[cfg(test)]
    let c = {
        let mut c = c;
        c.args(["-c", "protocol.file.allow=always"]);
        c
    };
    c
}

/// The runner's own record of a repository's commits, where no run can
/// write. Runs share a clone's object store, so what a clone says about
/// history isn't enough here.
fn history(repo: &str) -> PathBuf {
    let name = format!("{}.git", repo.replace('/', "__"));
    home::state_dir().join("history").join(name)
}

fn init(dir: &Path, bare: bool) -> bool {
    let mut c = git::cmd(None);
    c.args(["init", "--quiet"]);
    if bare {
        c.arg("--bare");
    }
    c.arg(dir);
    home::private_dir(dir).is_ok() && run_for(c, 20).is_some_and(|o| o.status.success())
}

/// Where `base` left the default branch of the repository at `url`, from
/// GitHub's own answer: the branch asked for now, both histories fetched
/// into [`history`] (the commits only, and only the new ones).
fn left_main(repo: &str, url: &str, pass: &Askpass, base: &str) -> Option<String> {
    let dir = history(repo);
    let _turn = CloneLock::take(&dir, Duration::from_secs(300))?;
    if !dir.join("HEAD").is_file() && !init(&dir, true) {
        return None;
    }
    let mut c = remote(&dir);
    pass.apply(&mut c);
    c.args(["ls-remote", "--quiet", url, "HEAD"]);
    let said = run_for(c, 60).filter(|o| o.status.success())?;
    let said = String::from_utf8_lossy(&said.stdout).to_string();
    let tip = said
        .lines()
        .filter_map(|l| l.split_once('\t'))
        .find(|(_, name)| *name == "HEAD")
        .map(|(sha, _)| sha)
        .filter(|s| looks_like_sha(s))?;
    let mut c = remote(&dir);
    pass.apply(&mut c);
    c.args(["fetch", "--quiet", "--no-tags", "--no-write-fetch-head"])
        .args(["--filter=tree:0", url])
        .arg(format!("+{tip}:refs/heads/main"))
        .arg(format!("+{base}:refs/heads/round"));
    let left = run_for(c, 600)
        .filter(|o| o.status.success())
        .and_then(|_| git::out(&dir, &["merge-base", tip, base]).ok())
        .map(|s| s.trim().to_string())
        .filter(|s| looks_like_sha(s));
    if left.is_none() {
        // Made again next time, in case the record itself is at fault.
        home::remove(&dir);
    }
    left
}

/// The files of `sha`, in a new repository at `dir` with nothing else in
/// it: from the clone, or from GitHub when the clone doesn't hold them all.
/// Git works out every object's name again as it takes them, so they are
/// that commit's or this fails, whatever is in the clone.
pub fn snapshot(clone: &Path, origin: Option<&Origin>, sha: &str, dir: &Path) -> bool {
    let take = |from: &str, pass: Option<&Askpass>| {
        home::remove(dir);
        let ours = |args: &[&str]| {
            let mut c = git::cmd(Some(dir));
            // The clone is a folder on this machine.
            c.args(["-c", "protocol.file.allow=always"]).args(args);
            if let Some(p) = pass {
                p.apply(&mut c);
            }
            run_for(c, 600).is_some_and(|o| o.status.success())
        };
        init(dir, false)
            && ours(&["fetch", "--quiet", "--no-tags", "--depth=1", from, sha])
            && ours(&["checkout", "--quiet", "--detach", sha])
    };
    looks_like_sha(sha)
        && (take(&clone.to_string_lossy(), None)
            || origin.is_some_and(|o| {
                Askpass::new(&o.username, &o.token).is_ok_and(|p| take(&o.url, Some(&p)))
            }))
}

/// Where a run's snapshots go, apart from its copy: no run may write here.
pub fn fresh_dir(run_id: &str) -> PathBuf {
    home::root().join("fresh").join(run_id)
}

/// Whether a change to `path` can change what `command` installs.
fn decides(path: &str, command: &str) -> bool {
    let base = path.rsplit('/').next().unwrap_or(path);
    let versions = [
        ".nvmrc",
        ".node-version",
        ".python-version",
        ".ruby-version",
        ".java-version",
        ".tool-versions",
        "mise.toml",
        ".mise.toml",
        "rust-toolchain",
        "rust-toolchain.toml",
        "pnpm-workspace.yaml",
        ".pnpmfile.cjs",
        "Makefile",
        "justfile",
        "Justfile",
        "Rakefile",
        "Taskfile.yml",
        "setup.py",
        "setup.cfg",
        ".gitmodules",
        ".lfsconfig",
    ];
    let refused = runner_api::paths::refused(path);
    runner_api::paths::manifest(path)
        || runner_api::scan::is_lockfile(path)
        || refused == Some(runner_api::paths::Refused::ShellOrRegistry)
        || versions.contains(&base)
        || base.starts_with("requirements") && base.ends_with(".txt")
        || command
            .split_whitespace()
            .any(|w| w.trim_start_matches("./") == path)
}

impl Start {
    /// Finds where `base` left the repository's default branch.
    pub fn find(repo: &str, url: &str, pass: &Askpass, base: &str) -> Start {
        Start {
            base: base.to_string(),
            main: left_main(repo, url, pass, base),
            origin: Some(Origin {
                url: url.to_string(),
                username: pass.username.clone(),
                token: pass.token.clone(),
            }),
        }
    }

    /// The round starts on a commit of the default branch.
    pub fn on_main(&self) -> bool {
        self.main.as_deref() == Some(self.base.as_str())
    }

    /// Git may fetch submodules and LFS files for the copy: what says where
    /// from is as the default branch has it.
    pub fn sources_kept(&self, copy: &Path) -> bool {
        let Some(main) = &self.main else {
            return false;
        };
        let mut args = vec!["diff-tree", "--name-only", "-r", main, &self.base, "--"];
        args.extend(SOURCES);
        self.on_main() || git::out(copy, &args).is_ok_and(|o| o.trim().is_empty())
    }

    /// The files this round's work changed that decide what `command`
    /// installs, then how many more it changed.
    pub fn changed(&self, copy: &Path, command: &str) -> (Vec<String>, usize) {
        let Some(main) = &self.main else {
            return (Vec::new(), 0);
        };
        let args = ["diff-tree", "--name-only", "-r", "-z", main, &self.base];
        let all = git::out(copy, &args).unwrap_or_default();
        let all: Vec<&str> = all.split('\0').filter(|p| !p.is_empty()).collect();
        let some = all.iter().filter(|p| decides(p, command));
        let some: Vec<String> = some.map(|p| p.to_string()).collect();
        let more = all.len() - some.len();
        (some, more)
    }

    /// Runs `setup` with the default branch's files in `copy`, then puts
    /// the round's own files back. `None`: not run, since the commit isn't
    /// known. An error: the copy isn't as the round needs it.
    pub fn prepare<T>(
        &self,
        clone: &Path,
        copy: &Path,
        fresh: &Path,
        setup: impl FnOnce() -> T,
    ) -> Result<Option<T>, GitError> {
        let Some(main) = &self.main else {
            return Ok(None);
        };
        // That commit's files can be had as GitHub has them.
        let whole = snapshot(clone, self.origin.as_ref(), main, fresh);
        home::remove(fresh);
        if !whole {
            return Ok(None);
        }
        if self.on_main() {
            return Ok(Some(setup()));
        }
        // The person's current work may be a commit on top.
        let head = git::out(copy, &["rev-parse", "HEAD"])?;
        let head = head.trim();
        // The files only: the copy's branch stays where it is.
        let files_of = |sha: &str| git::out(copy, &["read-tree", "--reset", "-u", sha]);
        let there = files_of(main).is_ok() && at(copy, main);
        let done = there.then(setup);
        files_of(head)?;
        if at(copy, head) {
            Ok(done)
        } else {
            Err(failed())
        }
    }
}

/// The copy's files say git should fetch more.
pub fn has_sources(copy: &Path) -> bool {
    SOURCES.iter().any(|f| copy.join(f).is_file())
}

/// Git's list of the copy's files is `sha`'s.
fn at(copy: &Path, sha: &str) -> bool {
    git::out(copy, &["diff-index", "--cached", "--name-only", sha, "--"])
        .is_ok_and(|o| o.trim().is_empty())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::project;
    use runner_api::project::SetupRun;

    pub(crate) struct Fix {
        _h: home::testenv::Home,
        pub origin: PathBuf,
        pub clone: PathBuf,
        pub copy: PathBuf,
        said: PathBuf,
        pub main: String,
        pub work: String,
    }

    pub(crate) fn git_in(d: &Path, args: &[&str]) -> String {
        let o = std::process::Command::new("git")
            .args(["-c", "user.name=a", "-c", "user.email=a@example.com"])
            .args([
                "-c",
                "commit.gpgsign=false",
                "-c",
                "protocol.file.allow=always",
            ])
            .arg("-C")
            .arg(d)
            .args(args)
            .output()
            .unwrap();
        assert!(
            o.status.success(),
            "{args:?} {}",
            String::from_utf8_lossy(&o.stderr)
        );
        String::from_utf8_lossy(&o.stdout).trim().to_string()
    }

    pub(crate) fn put(d: &Path, name: &str, text: &str) {
        std::fs::write(d.join(name), text).unwrap();
    }

    pub(crate) fn commit(d: &Path, what: &str) -> String {
        git_in(d, &["add", "-A"]);
        git_in(d, &["commit", "-q", "-m", what]);
        git_in(d, &["rev-parse", "HEAD"])
    }

    /// An origin whose `work` branch left `main` and changes the setup
    /// script, `main` one commit further, and a run's copy at `work`.
    pub(crate) fn fix(name: &str) -> Fix {
        let h = home::testenv::home(name);
        home::ensure().unwrap();
        let (origin, said) = (h.dir.join("origin"), h.dir.join("said"));
        std::fs::create_dir_all(&origin).unwrap();
        git_in(&origin, &["init", "-q", "-b", "main"]);
        git_in(&origin, &["config", "uploadpack.allowFilter", "true"]);
        git_in(
            &origin,
            &["config", "uploadpack.allowAnySHA1InWant", "true"],
        );
        let script = |who: &str| {
            format!("echo {who} >> '{}'\nmkdir -p deps\necho {who} > deps/from\necho changed > kept.txt\n", said.display())
        };
        put(&origin, "setup.sh", &script("main"));
        put(&origin, "kept.txt", "kept\n");
        put(&origin, ".gitignore", "deps/\n");
        let main = commit(&origin, "main");
        git_in(&origin, &["checkout", "-q", "-b", "work"]);
        put(&origin, "setup.sh", &script("work"));
        put(&origin, "new.txt", "new\n");
        let work = commit(&origin, "work");
        git_in(&origin, &["checkout", "-q", "main"]);
        put(&origin, "later.txt", "later\n");
        commit(&origin, "later");
        let clone = home::clone_dir("larkspur/checkout");
        std::fs::create_dir_all(clone.parent().unwrap()).unwrap();
        git_in(
            &h.dir,
            &[
                "clone",
                "-q",
                &origin.to_string_lossy(),
                &clone.to_string_lossy(),
            ],
        );
        let copy = home::work_dir().join("run_1");
        git::add_worktree(&clone, &copy, "coderhelm/run_1", &work).unwrap();
        Fix {
            _h: h,
            origin,
            clone,
            copy,
            said,
            main,
            work,
        }
    }

    impl Fix {
        pub fn start(&self, base: &str) -> Start {
            let pass = Askpass::new("x-access-token", "t").unwrap();
            Start::find(
                "larkspur/checkout",
                &format!("file://{}", self.origin.display()),
                &pass,
                base,
            )
        }
        pub fn setup(&self) -> SetupRun {
            let env = vec![("PATH".to_string(), "/usr/bin:/bin".to_string())];
            project::run_setup("run_1", &self.copy, "sh setup.sh", &env)
        }
        pub fn read(&self, f: &str) -> String {
            std::fs::read_to_string(self.copy.join(f)).unwrap_or_default()
        }
        pub fn said(&self) -> String {
            std::fs::read_to_string(&self.said).unwrap_or_default()
        }
    }

    #[test]
    fn setup_uses_the_default_branchs_files_and_the_rounds_come_back() {
        let f = fix("mainline-setup");
        // In the copy as it is, setup is the branch's.
        assert!(f.setup().ok);
        assert_eq!(f.said(), "work\n");
        std::fs::remove_file(&f.said).unwrap();

        let s = f.start(&f.work);
        assert_eq!(s.main.as_deref(), Some(f.main.as_str()));
        assert!(!s.on_main());
        let head = git::out(&f.copy, &["symbolic-ref", "HEAD"]).unwrap();
        assert!(
            s.prepare(&f.clone, &f.copy, &fresh_dir("run_1"), || f.setup())
                .unwrap()
                .unwrap()
                .ok
        );
        assert_eq!(f.said(), "main\n");
        assert_eq!(f.read("deps/from"), "main\n");
        // The round's files are back, with nothing setup changed.
        assert!(f.read("setup.sh").contains("echo work"));
        assert_eq!(
            (f.read("new.txt"), f.read("kept.txt")),
            ("new\n".into(), "kept\n".into())
        );
        assert_eq!(git::out(&f.copy, &["status", "--porcelain"]).unwrap(), "");
        assert_eq!(git::out(&f.copy, &["symbolic-ref", "HEAD"]).unwrap(), head);
        assert_eq!(
            git::out(&f.copy, &["rev-parse", "HEAD"]).unwrap().trim(),
            f.work
        );
    }

    #[test]
    fn on_the_default_branch_setup_runs_as_it_is() {
        let f = fix("mainline-on");
        let s = f.start(&f.main);
        assert!(s.on_main() && s.sources_kept(&f.copy));
        assert_eq!(
            s.prepare(&f.clone, &f.copy, &fresh_dir("run_1"), || 7)
                .unwrap(),
            Some(7)
        );
    }

    #[test]
    fn setup_waits_when_the_default_branch_isnt_known() {
        let f = fix("mainline-unknown");
        // Origin doesn't answer; and work with no commit in common.
        let away = f.origin.with_extension("away");
        std::fs::rename(&f.origin, &away).unwrap();
        let s = f.start(&f.work);
        assert_eq!(s.main, None);
        assert!(!s.on_main() && !s.sources_kept(&f.copy));
        assert!(s
            .prepare(&f.clone, &f.copy, &fresh_dir("run_1"), || f.setup())
            .unwrap()
            .is_none());
        assert_eq!(f.said(), "");
        std::fs::rename(&away, &f.origin).unwrap();
        git_in(&f.origin, &["checkout", "-q", "--orphan", "other"]);
        let other = commit(&f.origin, "other");
        git_in(&f.origin, &["checkout", "-q", "main"]);
        assert_eq!(f.start(&other).main, None);
    }

    #[test]
    fn a_clone_that_holds_other_files_under_a_commits_name_isnt_used() {
        let f = fix("mainline-objects");
        let fresh = fresh_dir("run_1");
        assert!(snapshot(&f.clone, None, &f.main, &fresh));
        assert!(fresh.join("setup.sh").is_file());
        // Other content put where the clone keeps the script's.
        git_in(&f.clone, &["config", "gc.auto", "0"]);
        let pack = f.clone.join(".git/objects/pack");
        let kept: Vec<_> = std::fs::read_dir(&pack)
            .unwrap()
            .flatten()
            .map(|e| e.path())
            .collect();
        for p in kept
            .iter()
            .filter(|p| p.extension().is_some_and(|x| x == "pack"))
        {
            let away = f.clone.join("away.pack");
            std::fs::rename(p, &away).unwrap();
            let o = std::process::Command::new("git")
                .arg("-C")
                .arg(&f.clone)
                .args(["unpack-objects", "-q"])
                .stdin(std::fs::File::open(&away).unwrap())
                .status()
                .unwrap();
            assert!(o.success());
        }
        let at = |sha: &str| f.clone.join(".git/objects").join(&sha[..2]).join(&sha[2..]);
        let real = git_in(&f.clone, &["rev-parse", &format!("{}:setup.sh", f.main)]);
        let other = git_in(&f.clone, &["rev-parse", &format!("{}:setup.sh", f.work)]);
        std::fs::remove_file(at(&real)).unwrap();
        std::fs::copy(at(&other), at(&real)).unwrap();
        assert!(!snapshot(&f.clone, None, &f.main, &fresh));
        // GitHub still has them; without it, setup doesn't run.
        let mut s = f.start(&f.work);
        assert!(snapshot(&f.clone, s.origin.as_ref(), &f.main, &fresh));
        s.origin = None;
        assert_eq!(s.main.as_deref(), Some(f.main.as_str()));
        assert!(s
            .prepare(&f.clone, &f.copy, &fresh, || f.setup())
            .unwrap()
            .is_none());
        assert_eq!(f.said(), "");
    }

    #[test]
    fn a_clone_with_only_some_of_its_files_is_completed_from_origin() {
        let f = fix("mainline-partial");
        let part = f.clone.with_extension("part");
        let url = format!("file://{}", f.origin.display());
        let to = part.to_string_lossy().to_string();
        let dir = f.origin.parent().unwrap();
        git_in(dir, &["clone", "-q", "-n", "--filter=blob:none", &url, &to]);
        let (fresh, s) = (fresh_dir("run_1"), f.start(&f.main));
        assert!(snapshot(&part, s.origin.as_ref(), &f.main, &fresh));
        assert!(fresh.join("setup.sh").is_file());
    }

    #[test]
    fn what_decides_an_install_is_named() {
        let f = fix("mainline-changed");
        let s = f.start(&f.work);
        // The work changes the setup script and one more file.
        assert_eq!(
            s.changed(&f.copy, "sh setup.sh"),
            (vec!["setup.sh".to_string()], 1)
        );
        assert_eq!(s.changed(&f.copy, "npm ci"), (vec![], 2));
        for p in [
            "package.json",
            "web/pnpm-lock.yaml",
            ".npmrc",
            ".nvmrc",
            "Makefile",
            "requirements-dev.txt",
        ] {
            assert!(decides(p, "npm ci"), "{p}");
        }
        assert!(!decides("src/app.ts", "npm ci"));
    }

    #[test]
    fn where_git_fetches_from_is_the_default_branchs() {
        let f = fix("mainline-sources");
        assert!(f.start(&f.work).sources_kept(&f.copy));
        for name in SOURCES {
            git_in(&f.origin, &["checkout", "-q", "-B", "more", &f.work]);
            put(&f.origin, name, "[x]\n");
            let more = commit(&f.origin, "more");
            git_in(&f.clone, &["fetch", "-q", "origin", &more]);
            git_in(&f.origin, &["checkout", "-q", "main"]);
            assert!(!f.start(&more).sources_kept(&f.copy), "{name}");
        }
    }
}
