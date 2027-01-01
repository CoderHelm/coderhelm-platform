//! The runner's own git: the managed clone, one worktree per run, and
//! reading a run's commits. Every command runs with repository-controlled
//! code switched off (hooks, fsmonitor, file-protocol submodules) and with
//! no global, system or user git configuration.
//!
//! The clone token reaches git only through `GIT_ASKPASS` (a tiny script
//! that echoes environment variables the runner sets on that one git
//! process); it is never in a URL, a file Claude can read, or Claude's
//! environment.

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::{copies, home};

/// The `-c` settings every runner git command carries.
pub const SAFE_CONFIG: &[&str] = &[
    "core.hooksPath=/dev/null",
    "core.fsmonitor=false",
    "protocol.file.allow=never",
    "submodule.recurse=false",
];

/// A git command with the safe flags and environment.
pub fn cmd(dir: Option<&Path>) -> Command {
    let mut args: Vec<String> = Vec::new();
    for kv in SAFE_CONFIG {
        args.extend(["-c".into(), kv.to_string()]);
    }
    #[cfg(test)]
    args.extend(stand_in::args());
    // In a run's copy, git's folders come from the runner's own record.
    let mut c = match dir.filter(|d| copies::in_work(d)) {
        Some(d) => {
            let mut c = match copies::of(d).filter(|c| !c.moved()) {
                Some(copy) => copies::command(&copy, d, args),
                None => {
                    // Not a copy the runner knows, or not as it was made: no
                    // repository at all.
                    let mut c = Command::new("git");
                    c.args(args).env("GIT_DIR", "/dev/null");
                    c
                }
            };
            // The runner's own folder isn't readable in the sandbox.
            c.env("GIT_CONFIG_GLOBAL", "/dev/null");
            c
        }
        None => {
            let mut c = Command::new("git");
            c.args(args);
            if let Some(d) = dir {
                c.arg("-C").arg(d);
            }
            c.env("GIT_CONFIG_GLOBAL", home::empty_gitconfig())
                .env_remove("GIT_DIR")
                .env_remove("GIT_COMMON_DIR")
                .env_remove("GIT_WORK_TREE");
            c
        }
    };
    c.env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_ASKPASS", "/bin/false")
        .env("SSH_ASKPASS", "/bin/false")
        .env_remove("GIT_INDEX_FILE")
        .env_remove("GIT_CONFIG")
        .env_remove("GIT_CONFIG_PARAMETERS")
        .env_remove("GIT_CONFIG_COUNT")
        .env_remove("GIT_EXEC_PATH")
        .env_remove("GIT_SSH")
        .env_remove("GIT_SSH_COMMAND")
        .env_remove("GIT_PROXY_COMMAND")
        .stdin(Stdio::null());
    c
}

/// Tests of a whole round keep GitHub's side of it on disk: for this
/// thread, a repository's address there leads to a folder.
#[cfg(test)]
pub(crate) mod stand_in {
    use std::cell::RefCell;

    thread_local!(static AT: RefCell<Option<(String, String)>> = const { RefCell::new(None) });
    thread_local!(static MORE: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) });

    /// More of git's settings, beside the address.
    pub fn more(settings: &[String]) {
        MORE.with(|m| *m.borrow_mut() = settings.to_vec());
    }

    pub fn set(url: &str, dir: &std::path::Path) {
        let dir = format!("file://{}", dir.display());
        AT.with(|a| *a.borrow_mut() = Some((url.to_string(), dir)));
    }

    pub fn args() -> Vec<String> {
        let at = AT.with(|a| a.borrow().clone());
        let Some((url, dir)) = at else {
            return Vec::new();
        };
        let more = MORE.with(|m| m.borrow().clone());
        [
            format!("url.{dir}.insteadOf={url}"),
            "protocol.file.allow=always".into(),
        ]
        .into_iter()
        .chain(more)
        .flat_map(|s| ["-c".to_string(), s])
        .collect()
    }
}

/// The argument list of [`cmd`] (for tests and logs).
pub fn safe_args(dir: Option<&Path>, args: &[&str]) -> Vec<String> {
    let c = {
        let mut c = cmd(dir);
        c.args(args);
        c
    };
    c.get_args()
        .map(|a| a.to_string_lossy().to_string())
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GitError {
    /// `clone_403`, `clone_404`, `network`, `stalled`, `git_missing`,
    /// `failed`.
    pub class: &'static str,
}

thread_local!(static AT_MOST: std::cell::Cell<Option<Duration>> = const { std::cell::Cell::new(None) });

/// `what`, whose git commands on this thread each get `most` and are then
/// stopped (`stalled`): for what may never hold up the rest.
pub fn each_within<T>(most: Duration, what: impl FnOnce() -> T) -> T {
    let was = AT_MOST.replace(Some(most));
    let done = what();
    AT_MOST.set(was);
    done
}

/// The output of a command that is stopped after `most`.
fn output_within(mut c: Command, most: Duration) -> std::io::Result<Option<Output>> {
    use std::io::Read;
    use std::os::unix::process::CommandExt;
    let mut child = c
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0)
        .spawn()?;
    fn all(from: Option<impl Read + Send + 'static>) -> std::thread::JoinHandle<Vec<u8>> {
        std::thread::spawn(move || {
            let mut b = Vec::new();
            if let Some(mut f) = from {
                let _ = f.read_to_end(&mut b);
            }
            b
        })
    }
    let (stdout, stderr) = (all(child.stdout.take()), all(child.stderr.take()));
    let from = Instant::now();
    let mut nap = Duration::from_millis(1);
    let status = loop {
        if let Some(s) = child.try_wait()? {
            break Some(s);
        }
        if from.elapsed() > most {
            // SAFETY: signals our own child's process group.
            unsafe { libc::kill(-(child.id() as i32), libc::SIGKILL) };
            let _ = child.wait();
            break None;
        }
        std::thread::sleep(nap);
        nap = (nap * 2).min(Duration::from_millis(50));
    };
    let Some(status) = status else {
        return Ok(None);
    };
    Ok(Some(Output {
        status,
        stdout: stdout.join().unwrap_or_default(),
        stderr: stderr.join().unwrap_or_default(),
    }))
}

pub(crate) fn run(c: Command) -> Result<Output, GitError> {
    let out = answer(c)?;
    if out.status.success() {
        Ok(out)
    } else {
        let class = classify(&String::from_utf8_lossy(&out.stderr));
        Err(GitError { class })
    }
}

/// What a command said, however it ended.
pub(crate) fn answer(mut c: Command) -> Result<Output, GitError> {
    let ran = match AT_MOST.get() {
        Some(most) => output_within(c, most).transpose(),
        None => Some(c.output()),
    };
    ran.ok_or(GitError { class: "stalled" })?
        .map_err(|e| GitError {
            // Only a git that isn't there is "missing"; one that didn't start
            // for another reason is a plain failure.
            class: if e.kind() == std::io::ErrorKind::NotFound {
                "git_missing"
            } else {
                "failed"
            },
        })
}

/// [`run`] for a command that reads `sent`: its output. In a copy, git can't
/// open a file of the runner's own folder ([`copies::command`]).
pub(crate) fn fed(mut c: Command, sent: &[u8]) -> Result<Vec<u8>, GitError> {
    use std::io::Write;
    let failed = |_| GitError { class: "failed" };
    c.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let mut child = c.spawn().map_err(failed)?;
    let wrote = match child.stdin.take() {
        Some(mut to) => to.write_all(sent),
        None => Ok(()),
    };
    let out = child.wait_with_output().map_err(failed)?;
    wrote.map_err(failed)?;
    if !out.status.success() {
        return Err(GitError { class: "failed" });
    }
    Ok(out.stdout)
}

/// How long GitHub may send nothing before a fetch is given up.
const QUIET: Duration = Duration::from_secs(120);
/// What a person reads when it was.
pub const STALLED: &str = "GitHub sent nothing for 2 minutes, so getting the code stopped. Check this computer's connection, then start the run again.";

/// [`run`] for what goes over the network (with `--progress`): as long as
/// it takes while something comes in, and given up (`stalled`) once git
/// says nothing for [`QUIET`].
pub(crate) fn run_moving(c: Command) -> Result<Output, GitError> {
    run_while_moving(c, QUIET)
}

fn run_while_moving(mut c: Command, quiet: Duration) -> Result<Output, GitError> {
    use std::io::Read;
    use std::os::unix::process::CommandExt;
    let failed = || GitError { class: "failed" };
    let mut child = c
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .process_group(0)
        .spawn()
        .map_err(|e| GitError {
            class: if e.kind() == std::io::ErrorKind::NotFound {
                "git_missing"
            } else {
                "failed"
            },
        })?;
    let last = Arc::new(Mutex::new(Instant::now()));
    let moved = last.clone();
    let mut from = child.stderr.take().ok_or_else(failed)?;
    let said = std::thread::spawn(move || {
        let (mut all, mut b) = (Vec::new(), [0u8; 4096]);
        while let Ok(n) = from.read(&mut b) {
            if n == 0 {
                break;
            }
            *moved.lock().unwrap_or_else(|e| e.into_inner()) = Instant::now();
            all.extend(&b[..n]);
            // Progress lines are many; the end says what went wrong.
            if all.len() > 64 * 1024 {
                all.drain(..32 * 1024);
            }
        }
        all
    });
    let status = loop {
        if let Some(s) = child.try_wait().map_err(|_| failed())? {
            break s;
        }
        if last.lock().unwrap_or_else(|e| e.into_inner()).elapsed() > quiet {
            // SAFETY: signals our own child's process group.
            unsafe { libc::kill(-(child.id() as i32), libc::SIGKILL) };
            let _ = child.wait();
            return Err(GitError { class: "stalled" });
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    let stderr = said.join().unwrap_or_default();
    if status.success() {
        return Ok(Output {
            status,
            stdout: Vec::new(),
            stderr,
        });
    }
    Err(GitError {
        class: classify(&String::from_utf8_lossy(&stderr)),
    })
}

/// Whether `dir` holds `commit` already.
fn has(dir: &Path, commit: &str) -> bool {
    out(dir, &["cat-file", "-e", &format!("{commit}^{{commit}}")]).is_ok()
}

/// What git's error output says, by GitHub's and git's own phrases. A
/// number or word inside something else (a commit id with "403" in it,
/// "templates not found") is no access verdict: that reads as `failed`.
pub fn classify(stderr: &str) -> &'static str {
    let err = stderr.to_ascii_lowercase();
    let any = |ps: &[&str]| ps.iter().any(|p| err.contains(p));
    if any(&[
        "returned error: 403",
        "http 403",
        "error: 403",
        "403 forbidden",
        "saml sso",
        "saml single sign-on",
        "permission to ",
    ]) {
        "clone_403"
    } else if any(&[
        "repository not found",
        "returned error: 404",
        "http 404",
        "error: 404",
        "404 not found",
    ]) {
        "clone_404"
    } else if any(&[
        "could not resolve",
        "timed out",
        "unable to access",
        "connection refused",
        "network is unreachable",
    ]) {
        "network"
    } else {
        "failed"
    }
}

/// Runs git in `dir` and returns stdout as text.
pub fn out(dir: &Path, args: &[&str]) -> Result<String, GitError> {
    let mut c = cmd(Some(dir));
    c.args(args);
    run(c).map(|o| String::from_utf8_lossy(&o.stdout).to_string())
}

/// Runs git in `dir` and returns stdout bytes.
pub fn out_bytes(dir: &Path, args: &[&str]) -> Result<Vec<u8>, GitError> {
    let mut c = cmd(Some(dir));
    c.args(args);
    run(c).map(|o| o.stdout)
}

/// The credential for one fetch: a script that answers git's prompts from
/// two environment variables set only on that git process.
pub struct Askpass {
    pub script: PathBuf,
    pub username: String,
    pub token: String,
}

impl Askpass {
    pub fn new(username: &str, token: &str) -> std::io::Result<Askpass> {
        let script = home::state_dir().join("askpass.sh");
        let body = "#!/bin/sh\ncase \"$1\" in\n  Username*) printf '%s\\n' \"$CODERHELM_GIT_USER\" ;;\n  *) printf '%s\\n' \"$CODERHELM_GIT_TOKEN\" ;;\nesac\n";
        home::write_private(&script, body.as_bytes())?;
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700))?;
        Ok(Askpass {
            script,
            username: username.to_string(),
            token: token.to_string(),
        })
    }

    pub(crate) fn apply(&self, c: &mut Command) {
        c.env("GIT_ASKPASS", &self.script)
            .env("CODERHELM_GIT_USER", &self.username)
            .env("CODERHELM_GIT_TOKEN", &self.token);
    }
}

/// A clone URL the runner accepts: `https://github.com/<owner>/<name>.git`
/// for exactly the run's repository.
pub fn url_ok(url: &str, repo: &str) -> bool {
    url == format!("https://github.com/{repo}.git") || url == format!("https://github.com/{repo}")
}

/// Makes or refreshes the managed clone of `repo` and fetches `base_sha`.
pub fn ensure_clone(
    repo: &str,
    url: &str,
    pass: &Askpass,
    base_sha: &str,
) -> Result<PathBuf, GitError> {
    let dir = home::clone_dir(repo);
    if !dir.join(".git").exists() {
        if let Some(parent) = dir.parent() {
            home::private_dir(parent).map_err(|_| GitError { class: "failed" })?;
        }
        // No repository, so no copy's commits.
        home::remove_now(&dir);
        let mut c = cmd(None);
        c.args([
            "clone",
            "--progress",
            "--no-checkout",
            "--no-recurse-submodules",
            url,
        ])
        .arg(&dir);
        pass.apply(&mut c);
        if let Err(e) = run_moving(c) {
            // Half a clone would be taken for a whole one next time.
            home::remove_now(&dir);
            return Err(e);
        }
    }
    // The clone's own config: hooks off for Claude's git calls in its
    // worktrees too, and the remote pinned to the run's repository.
    for (k, v) in [
        ("core.hooksPath", "/dev/null"),
        ("core.fsmonitor", "false"),
        ("protocol.file.allow", "never"),
        ("submodule.recurse", "false"),
        ("remote.origin.url", url),
        ("remote.origin.pushurl", "no-push://coderhelm"),
        ("user.name", "CoderHelm run"),
        ("user.email", "run@coderhelm.invalid"),
        ("commit.gpgsign", "false"),
    ] {
        out(&dir, &["config", "--local", k, v])?;
    }
    if has(&dir, base_sha) {
        return Ok(dir);
    }
    let mut c = cmd(Some(&dir));
    c.args([
        "fetch",
        "--progress",
        "--no-tags",
        "--no-recurse-submodules",
        "origin",
        base_sha,
    ]);
    pass.apply(&mut c);
    run_moving(c)?;
    Ok(dir)
}

/// Fetches one more commit into a clone (the base a conflict round brings
/// in).
pub fn fetch_commit(clone: &Path, url: &str, pass: &Askpass, sha: &str) -> Result<(), GitError> {
    let mut c = cmd(Some(clone));
    c.args(["fetch", "--no-tags", "--no-recurse-submodules", url, sha]);
    pass.apply(&mut c);
    run(c).map(|_| ())
}

/// A new worktree for the run at `base_sha`, on a local branch named for it.
pub fn add_worktree(
    clone: &Path,
    worktree: &Path,
    branch: &str,
    base_sha: &str,
) -> Result<(), GitError> {
    if crate::handover::keeps(worktree) || !crate::kept::let_go(worktree) {
        return Err(GitError { class: "failed" });
    }
    let _ = remove_worktree(clone, worktree);
    if let Some(parent) = worktree.parent() {
        home::private_dir(parent).map_err(|_| GitError { class: "failed" })?;
    }
    let wt = worktree.to_string_lossy().to_string();
    out(
        clone,
        &["worktree", "add", "--force", "-B", branch, &wt, base_sha],
    )?;
    copies::remember(worktree, base_sha)
}

pub fn remove_worktree(clone: &Path, worktree: &Path) -> Result<(), GitError> {
    if crate::handover::keeps(worktree) || !crate::kept::let_go(worktree) {
        return Err(GitError { class: "failed" });
    }
    let wt = worktree.to_string_lossy().to_string();
    let r = out(clone, &["worktree", "remove", "--force", &wt]);
    home::remove(worktree);
    copies::forget(worktree);
    copies::drop_entry(&clone.join(".git"), worktree);
    r.map(|_| ())
}

/// [`cmd`] for a command that writes a commit. Git needs a name and an email
/// for one, and a copy of the person's own clone has neither here: theirs
/// are in the global configuration [`cmd`] leaves out. Whichever of the two
/// the clone doesn't set itself is the runner's.
pub(crate) fn committing(dir: &Path) -> Command {
    let mut c = cmd(Some(dir));
    for (key, ours) in [
        ("user.name", "CoderHelm run"),
        ("user.email", "run@coderhelm.invalid"),
    ] {
        let set = out(dir, &["config", "--get", key]).is_ok_and(|v| !v.trim().is_empty());
        if !set {
            c.arg("-c").arg(format!("{key}={ours}"));
        }
    }
    c
}

/// Whether the worktree has anything not committed; so says one git can't
/// read.
pub fn uncommitted(worktree: &Path) -> bool {
    !out(worktree, &["status", "--porcelain"]).is_ok_and(|s| s.trim().is_empty())
}

/// The same without what a repository made in the copy leaves out: that is in
/// no commit by intent.
pub fn unsaved(worktree: &Path) -> bool {
    let tracked = || out(worktree, &["status", "--porcelain", "--untracked-files=no"]);
    !tracked().is_ok_and(|s| s.trim().is_empty())
        || !crate::nested::only_left_out(worktree).is_ok_and(|only| only)
}

/// Puts the copy back as it is at `commit`. What is in no commit by intent, or
/// because nobody can read it, stays.
pub fn put_back(worktree: &Path, commit: &str) -> Result<(), GitError> {
    out(worktree, &["reset", "--hard", commit])?;
    let mut stay = copies::of(worktree).map(|c| c.left_out).unwrap_or_default();
    stay.extend(unreadable(worktree)?);
    let stay = stay
        .iter()
        .map(|f| format!("--exclude={}", crate::nested::pattern(f)));
    let mut args = vec!["clean".to_string(), "-fd".to_string()];
    args.extend(stay);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    out(worktree, &args).map(|_| ())
}

/// The files git would commit in the copy but can't read.
pub fn unreadable(worktree: &Path) -> Result<Vec<String>, GitError> {
    let new = ["--modified", "--others", "--exclude-standard"];
    let all = out(worktree, &[&["ls-files", "-z"], &new[..]].concat())?;
    Ok(locked(worktree, &all))
}

/// Those of the files in `all` (a `-z` answer, named from `root`) that nobody
/// here can read.
pub(crate) fn locked(root: &Path, all: &str) -> Vec<String> {
    let locked = |f: &&str| {
        let p = root.join(f);
        std::fs::symlink_metadata(&p).is_ok_and(|m| m.is_file())
            && std::fs::File::open(&p)
                .is_err_and(|e| e.kind() == std::io::ErrorKind::PermissionDenied)
    };
    let mut out: Vec<String> = all.split('\0').filter(locked).map(str::to_string).collect();
    out.sort();
    out.dedup();
    out
}

/// `git add -A` through `git`. Of the repositories the run put in its copy
/// one it made there goes in as plain files, each time without what is left out
/// of it ([`crate::nested::taken_in`]); any other is left out, and so is a file
/// nobody can read.
fn add_all(
    worktree: &Path,
    git: &dyn Fn(&[&str]) -> Result<String, GitError>,
) -> Result<(), GitError> {
    let nested = copies::nested(worktree)?;
    let (made, others) = crate::nested::taken_in(worktree, &nested)?;
    copies::say_left_out(worktree, &others);
    for n in &nested {
        git(&["update-index", "--force-remove", "--", n])?;
    }
    let left: Vec<String> = made
        .iter()
        .chain(&others)
        .map(|n| format!(":(top,exclude,literal){n}"))
        .collect();
    let mut args = vec!["add", "-A", "--", ":(top)"];
    args.extend(left.iter().map(String::as_str));
    if let Err(e) = git(&args) {
        // One file that can't be read doesn't keep the others out.
        let locked = unreadable(worktree)?;
        if locked.is_empty() {
            return Err(e);
        }
        let but: Vec<String> = locked
            .iter()
            .map(|f| format!(":(top,exclude,literal){f}"))
            .collect();
        args.extend(but.iter().map(String::as_str));
        git(&args)?;
        for f in &locked {
            copies::say_unreadable(worktree, f);
        }
    }
    for n in &made {
        let tree = crate::nested::tree_of(worktree, n)?;
        let there = format!(":(top,literal){n}");
        let had = ["rm", "-r", "-q", "-f", "--cached", "--ignore-unmatch"];
        git(&[&had[..], &["--", &there]].concat())?;
        if tree != crate::nested::NO_FILES {
            git(&["read-tree", &format!("--prefix={n}/"), &tree])?;
        }
        copies::say_taken_in(worktree, n);
    }
    // Also what a commit of the run's own put there.
    let all = git(&["ls-files", "-z"])?;
    for some in crate::nested::left_out_among(worktree, &all)?.chunks(500) {
        let mut gone = vec!["update-index", "--force-remove", "--"];
        gone.extend(some.iter().map(String::as_str));
        git(&gone)?;
    }
    Ok(())
}

/// Commits whatever Claude left uncommitted (a checkpoint, or the end of a
/// round). Returns whether a commit was made.
pub fn commit_all(worktree: &Path, message: &str) -> Result<bool, GitError> {
    add_all(worktree, &|args| out(worktree, args))?;
    let staged = out(
        worktree,
        &[
            "diff",
            "--cached",
            "--name-only",
            "--no-ext-diff",
            "--ignore-submodules=dirty",
        ],
    )?;
    if staged.trim().is_empty() {
        return Ok(false);
    }
    let mut c = committing(worktree);
    c.args([
        "commit",
        "-q",
        "--no-verify",
        "--no-gpg-sign",
        "-m",
        message,
    ]);
    run(c)?;
    Ok(true)
}

/// The commits from `base` to HEAD, oldest first.
pub fn commits_since(worktree: &Path, base: &str) -> Result<Vec<String>, GitError> {
    commits_between(worktree, base, "HEAD")
}

/// The commits from `base` to `tip`, oldest first.
pub fn commits_between(worktree: &Path, base: &str, tip: &str) -> Result<Vec<String>, GitError> {
    let range = format!("{base}..{tip}");
    let text = out(
        worktree,
        &["rev-list", "--reverse", "--first-parent", &range],
    )?;
    Ok(text.lines().map(str::to_string).collect())
}

/// A commit of everything in the worktree now (tracked changes and new
/// files that aren't ignored) on top of HEAD, made through a temporary
/// index: HEAD, the branch, the real index and the files stay exactly as
/// they were, so Claude, working in the same worktree, never notices.
/// Answers HEAD itself when nothing changed since it.
pub fn snapshot(worktree: &Path, index_dir: &Path, message: &str) -> Result<String, GitError> {
    let fail = || GitError { class: "failed" };
    home::private_dir(index_dir).map_err(|_| fail())?;
    // In a copy, git may write only the copy's own folder.
    let own = copies::of(worktree).map(|c| c.own);
    let index = own
        .as_deref()
        .unwrap_or(index_dir)
        .join(format!("snapshot-{:016x}.index", rand::random::<u64>()));
    let with_index = |args: &[&str]| -> Result<String, GitError> {
        let mut c = cmd(Some(worktree));
        c.env("GIT_INDEX_FILE", &index).args(args);
        run(c).map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
    };
    let made = (|| {
        let head = out(worktree, &["rev-parse", "HEAD"])?.trim().to_string();
        // A copy of the real index keeps git's file stat cache (a large
        // repository isn't hashed again); without one, HEAD's tree.
        let real = out(
            worktree,
            &["rev-parse", "--path-format=absolute", "--git-path", "index"],
        )
        .map(|s| PathBuf::from(s.trim()))
        .ok()
        .filter(|p| std::fs::symlink_metadata(p).is_ok_and(|m| m.is_file()));
        // With its time: a file written in the second the index was is only
        // looked into when git sees that.
        let copied = real.map(|r| {
            let at = std::fs::metadata(&r)?.modified()?;
            std::fs::copy(&r, &index)?;
            let copy = std::fs::File::options().write(true).open(&index)?;
            copy.set_modified(at)
        });
        match copied {
            Some(Ok(())) => {}
            _ => {
                with_index(&["read-tree", "HEAD"])?;
            }
        }
        add_all(worktree, &with_index)?;
        let tree = with_index(&["write-tree"])?;
        let head_tree = out(worktree, &["rev-parse", "HEAD^{tree}"])?
            .trim()
            .to_string();
        if tree == head_tree {
            return Ok(head);
        }
        let mut c = committing(worktree);
        c.args(["commit-tree", &tree, "-p", &head, "-m", message]);
        run(c).map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
    })();
    home::remove(&index);
    made
}

/// One changed file of a commit against its parent: status letter, mode,
/// path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Change {
    pub status: char,
    pub mode: String,
    pub path: String,
}

/// The files `commit` changed against its first parent (renames split into
/// a deletion and an addition).
pub fn changes(worktree: &Path, commit: &str) -> Result<Vec<Change>, GitError> {
    let parent = format!("{commit}^");
    let raw = out_bytes(
        worktree,
        &[
            "diff-tree",
            "-r",
            "-z",
            "--no-renames",
            "--raw",
            "--no-commit-id",
            &parent,
            commit,
        ],
    )?;
    let mut v = Vec::new();
    let mut parts = raw.split(|b| *b == 0).filter(|p| !p.is_empty());
    while let Some(meta) = parts.next() {
        let meta = String::from_utf8_lossy(meta);
        let Some(path) = parts.next() else { break };
        // ":old_mode new_mode old_sha new_sha status"
        let f: Vec<&str> = meta.trim_start_matches(':').split_whitespace().collect();
        if f.len() < 5 {
            continue;
        }
        v.push(Change {
            status: f[4].chars().next().unwrap_or('M'),
            mode: f[1].to_string(),
            path: String::from_utf8_lossy(path).to_string(),
        });
    }
    Ok(v)
}

/// A file's bytes at `commit`.
pub fn blob(worktree: &Path, commit: &str, path: &str) -> Result<Vec<u8>, GitError> {
    out_bytes(worktree, &["cat-file", "blob", &format!("{commit}:{path}")])
}

/// A commit of everything in `repo` now (its HEAD, plus staged,
/// unstaged and untracked files git doesn't ignore), made without
/// touching the person's branch, index or working tree: a temporary
/// index (`GIT_INDEX_FILE`), `write-tree`, then `commit-tree` on HEAD. Only
/// new objects are written; no ref moves. Answers the commit.
pub fn snapshot_commit(repo: &Path, message: &str) -> Result<String, GitError> {
    let failed = || GitError { class: "failed" };
    let tmp = home::state_dir().join(format!("snapshot-index-{:08x}", rand::random::<u32>()));
    if let Some(d) = tmp.parent() {
        home::private_dir(d).map_err(|_| failed())?;
    }
    let with_index = |args: &[&str]| -> Result<String, GitError> {
        let mut c = cmd(Some(repo));
        c.env("GIT_INDEX_FILE", &tmp)
            .env("GIT_AUTHOR_NAME", "CoderHelm snapshot")
            .env("GIT_AUTHOR_EMAIL", "snapshot@coderhelm.invalid")
            .env("GIT_COMMITTER_NAME", "CoderHelm snapshot")
            .env("GIT_COMMITTER_EMAIL", "snapshot@coderhelm.invalid")
            .args(args);
        run(c).map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
    };
    let r = (|| {
        let head = with_index(&["rev-parse", "--verify", "HEAD^{commit}"])?;
        with_index(&["read-tree", &head])?;
        with_index(&["add", "-A"])?;
        let tree = with_index(&["write-tree"])?;
        with_index(&["commit-tree", &tree, "-p", &head, "-m", message])
    })();
    home::remove(&tmp);
    r
}

/// Copies git's index with its time: git looks into a file written in the
/// second the index was only when it sees that.
pub fn copy_index(index: &Path, to: &Path) -> std::io::Result<()> {
    let at = std::fs::metadata(index)?.modified()?;
    std::fs::copy(index, to)?;
    let copy = std::fs::File::options().write(true).open(to)?;
    copy.set_modified(at)
}

/// A commit's message.
pub fn message(worktree: &Path, commit: &str) -> Result<String, GitError> {
    out(worktree, &["log", "-1", "--format=%B", commit]).map(|s| s.trim().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A change that leaves a file as long as it was, written in the same
    /// second as git's own list of the files, is in a snapshot made later.
    #[test]
    fn a_snapshot_has_what_was_written_as_the_index_was() {
        let _h = home::testenv::home("snapshot-second");
        let repo = home::root().join("copy");
        std::fs::create_dir_all(&repo).unwrap();
        let sh = |args: &[&str]| {
            let mut c = Command::new("git");
            c.arg("-C").arg(&repo);
            c.args(["-c", "user.name=t", "-c", "user.email=t@t.test"]);
            assert!(c.args(args).output().unwrap().status.success(), "{args:?}");
        };
        sh(&["init", "-q"]);
        let second = |p: &str| {
            use std::os::unix::fs::MetadataExt;
            std::fs::metadata(repo.join(p)).unwrap().mtime()
        };
        let file = repo.join("cart.ts");
        let same = (0..20).any(|n| {
            std::fs::write(&file, format!("one {n:02}\n")).unwrap();
            sh(&["add", "-A"]);
            sh(&["commit", "-qm", "base"]);
            let listed = second("cart.ts");
            std::fs::write(&file, format!("two {n:02}\n")).unwrap();
            listed == second("cart.ts") && listed == second(".git/index")
        });
        assert!(same, "never within one second");
        std::thread::sleep(Duration::from_millis(1100));
        let made = snapshot(&repo, &home::state_dir(), "later").unwrap();
        let has = out(&repo, &["show", &format!("{made}:cart.ts")]).unwrap();
        assert!(has.starts_with("two"), "{has}");
    }

    /// A git command that doesn't end is stopped, and one that does says all
    /// it has.
    #[test]
    fn a_command_with_a_limit_is_stopped() {
        let sh = |what: &str| {
            let mut c = Command::new("sh");
            c.args(["-c", what]);
            c
        };
        let from = Instant::now();
        let most = Duration::from_millis(300);
        let hung = each_within(most, || run(sh("sleep 60 & sleep 60")));
        assert!(matches!(&hung, Err(e) if e.class == "stalled"), "{hung:?}");
        assert!(from.elapsed() < Duration::from_secs(30));
        let said = each_within(Duration::from_secs(60), || run(sh("yes | head -c 300000")));
        assert_eq!(said.unwrap().stdout.len(), 300_000);
        assert_eq!(AT_MOST.get(), None);
    }

    #[test]
    fn a_fetch_is_given_up_only_when_nothing_comes() {
        let sh = |script: &str| {
            let mut c = Command::new("/bin/sh");
            c.args(["-c", script]);
            c
        };
        let quiet = Duration::from_millis(1500);
        // It says something now and then: as long as it takes.
        let from = Instant::now();
        let slow = "for i in 1 2 3 4 5 6; do echo $i% >&2; sleep 0.5; done";
        assert!(run_while_moving(sh(slow), quiet).is_ok());
        assert!(from.elapsed() > quiet);
        // Nothing comes: given up, and nothing it started stays.
        let from = Instant::now();
        let e = run_while_moving(sh("sleep 60 & wait"), quiet).unwrap_err();
        assert_eq!(e.class, "stalled");
        assert!(from.elapsed() < Duration::from_secs(30));
        // What git says of a refusal is still read.
        let no = "echo 'fatal: unable to access: Connection refused' >&2; exit 128";
        assert_eq!(
            run_while_moving(sh(no), quiet).unwrap_err().class,
            "network"
        );
    }

    #[test]
    fn only_githubs_own_words_are_an_access_verdict() {
        assert_eq!(
            classify("remote: Write access to repository not granted.\nfatal: unable to access 'https://github.com/acme/web/': The requested URL returned error: 403"),
            "clone_403"
        );
        assert_eq!(
            classify("remote: The 'acme' organization has enabled or enforced SAML SSO."),
            "clone_403"
        );
        assert_eq!(classify("remote: Repository not found.\nfatal: repository 'https://github.com/acme/web/' not found"), "clone_404");
        assert_eq!(
            classify("fatal: unable to access: Could not resolve host: github.com"),
            "network"
        );
        // A commit id with 403 in it, templates not found: no verdict.
        assert_eq!(
            classify("fatal: remote error: upload-pack: not our ref 4031a2b9c8d7e6f5a4b3c2d1e0f9a8b7c6d5e403"),
            "failed"
        );
        assert_eq!(
            classify("warning: templates not found in /usr/share/git-core/templates"),
            "failed"
        );
        assert_eq!(classify("error: pathspec 'lasso' did not match"), "failed");
    }

    #[test]
    fn every_command_carries_the_safe_flags() {
        let _h = home::testenv::home("git");
        let a = safe_args(Some(Path::new("/w")), &["status"]);
        for kv in SAFE_CONFIG {
            let i = a.iter().position(|x| x == kv).expect(kv);
            assert_eq!(a[i - 1], "-c");
        }
        assert_eq!(a.last().unwrap(), "status");
        let c = cmd(None);
        let envs: Vec<(String, Option<String>)> = c
            .get_envs()
            .map(|(k, v)| {
                (
                    k.to_string_lossy().to_string(),
                    v.map(|v| v.to_string_lossy().to_string()),
                )
            })
            .collect();
        let get = |k: &str| {
            envs.iter()
                .find(|(n, _)| n == k)
                .and_then(|(_, v)| v.clone())
        };
        assert_eq!(get("GIT_CONFIG_NOSYSTEM").as_deref(), Some("1"));
        assert!(get("GIT_CONFIG_GLOBAL")
            .unwrap()
            .ends_with("empty.gitconfig"));
        assert_eq!(get("GIT_TERMINAL_PROMPT").as_deref(), Some("0"));
        assert!(envs
            .iter()
            .any(|(k, v)| k == "GIT_CONFIG_PARAMETERS" && v.is_none()));
    }

    #[test]
    fn only_the_runs_repository_is_cloned() {
        assert!(url_ok(
            "https://github.com/larkspur/checkout.git",
            "larkspur/checkout"
        ));
        assert!(!url_ok(
            "https://evil.example/larkspur/checkout.git",
            "larkspur/checkout"
        ));
        assert!(!url_ok("file:///etc", "larkspur/checkout"));
    }

    #[test]
    fn a_worktree_commit_is_read_back() {
        let _h = home::testenv::home("gitwt");
        home::ensure().unwrap();
        let origin = home::root().join("origin");
        std::fs::create_dir_all(&origin).unwrap();
        out(&origin, &["init", "-q", "-b", "main"]).unwrap();
        out(&origin, &["config", "user.email", "priya@larkspur.example"]).unwrap();
        out(&origin, &["config", "user.name", "Priya Raman"]).unwrap();
        // A hook in the repository must never run.
        std::fs::write(origin.join("README.md"), "hi\n").unwrap();
        out(&origin, &["add", "-A"]).unwrap();
        out(&origin, &["commit", "-q", "-m", "base"]).unwrap();
        let base = out(&origin, &["rev-parse", "HEAD"])
            .unwrap()
            .trim()
            .to_string();
        let hook = origin.join(".git/hooks/pre-commit");
        std::fs::write(&hook, "#!/bin/sh\ntouch \"$HOME/hook-ran\"\nexit 1\n").unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755)).unwrap();
        let wt = home::work_dir().join("run_1");
        add_worktree(&origin, &wt, "coderhelm/run_1", &base).unwrap();
        std::fs::write(wt.join("src.txt"), "new\n").unwrap();
        std::fs::remove_file(wt.join("README.md")).unwrap();
        assert!(commit_all(&wt, "work").unwrap());
        let commits = commits_since(&wt, &base).unwrap();
        assert_eq!(commits.len(), 1);
        let mut ch = changes(&wt, &commits[0]).unwrap();
        ch.sort_by(|a, b| a.path.cmp(&b.path));
        assert_eq!(ch[0].path, "README.md");
        assert_eq!(ch[0].status, 'D');
        assert_eq!(ch[1].path, "src.txt");
        assert_eq!(ch[1].mode, "100644");
        assert_eq!(blob(&wt, &commits[0], "src.txt").unwrap(), b"new\n");
        remove_worktree(&origin, &wt).unwrap();
        assert!(!wt.exists());
    }

    #[test]
    fn a_snapshot_leaves_the_branch_index_and_files_alone() {
        let _h = home::testenv::home("gitsnap");
        home::ensure().unwrap();
        let repo = home::root().join("mine");
        std::fs::create_dir_all(&repo).unwrap();
        out(&repo, &["init", "-q", "-b", "main"]).unwrap();
        out(&repo, &["config", "user.email", "priya@larkspur.example"]).unwrap();
        out(&repo, &["config", "user.name", "Priya Raman"]).unwrap();
        std::fs::write(repo.join("a.ts"), "one\n").unwrap();
        std::fs::write(repo.join(".gitignore"), "secret.local\n").unwrap();
        out(&repo, &["add", "-A"]).unwrap();
        out(&repo, &["commit", "-q", "-m", "base"]).unwrap();
        out(&repo, &["checkout", "-q", "-b", "priya/order-total"]).unwrap();
        // Staged, unstaged, untracked and ignored.
        std::fs::write(repo.join("a.ts"), "two\n").unwrap();
        out(&repo, &["add", "a.ts"]).unwrap();
        std::fs::write(repo.join("a.ts"), "three\n").unwrap();
        std::fs::write(repo.join("new.ts"), "fresh\n").unwrap();
        std::fs::write(repo.join("secret.local"), "x\n").unwrap();
        let head = out(&repo, &["rev-parse", "HEAD"]).unwrap();
        let status = out(&repo, &["status", "--porcelain"]).unwrap();
        let staged = out(&repo, &["diff", "--cached", "--name-only"]).unwrap();

        let snap = snapshot_commit(&repo, "snapshot").unwrap();

        assert_eq!(out(&repo, &["rev-parse", "HEAD"]).unwrap(), head);
        assert_eq!(
            out(&repo, &["symbolic-ref", "--short", "HEAD"])
                .unwrap()
                .trim(),
            "priya/order-total"
        );
        assert_eq!(out(&repo, &["status", "--porcelain"]).unwrap(), status);
        assert_eq!(
            out(&repo, &["diff", "--cached", "--name-only"]).unwrap(),
            staged
        );
        assert_eq!(std::fs::read(repo.join("a.ts")).unwrap(), b"three\n");
        // The snapshot holds the files as they are on disk, ignored ones left out.
        assert_eq!(blob(&repo, &snap, "a.ts").unwrap(), b"three\n");
        assert_eq!(blob(&repo, &snap, "new.ts").unwrap(), b"fresh\n");
        assert!(blob(&repo, &snap, "secret.local").is_err());
        assert_eq!(
            out(&repo, &["rev-parse", &format!("{snap}^")]).unwrap(),
            head
        );
        // No temporary index left behind.
        assert!(!std::fs::read_dir(home::state_dir())
            .unwrap()
            .flatten()
            .any(|e| e
                .file_name()
                .to_string_lossy()
                .starts_with("snapshot-index")));
    }
}
