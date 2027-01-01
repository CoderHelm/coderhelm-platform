//! "How this repo runs on your machine" on the machine: finding the
//! person's own clone of each repo and what it needs, and getting a run's
//! copy ready the way their terminal would be.
//!
//! Finding ([`inventory`], every 10 minutes, names only):
//!
//! - clones whose GitHub remote is the repo, in the usual code folders of
//!   the home folder (never the folders macOS guards, Documents, Desktop
//!   and Downloads, from the background service: `coderhelm project scan`
//!   in the person's own terminal looks there and remembers what it
//!   found), plus the ones the person linked or chose;
//! - the clone's gitignored files a run may want (`.env*`, local config,
//!   certificates, a repo `.npmrc`, `.claude/settings.local.json`, and
//!   anything the repo's `.worktreeinclude` names);
//! - the setup and check commands that fit the repo, its monorepo
//!   folders, git hooks, encrypted files, ports and the person's shell.
//!
//! Getting a round ready ([`prepare`]):
//!
//! 1. The copy: a new detached git worktree of the person's clone at
//!    origin's base commit (fetched with the run's clone token, objects
//!    only), never their working tree; their branch, index and changes are
//!    never touched. Fetches into one clone take turns. A clone that moved,
//!    went or now points elsewhere falls back to CoderHelm's own copy, and
//!    the run page says so.
//! 2. The person's shell for the folder (login and interactive, direnv
//!    when they allowed the folder), with a time limit. Only PATH and the
//!    toolchain variables reach Claude and the checks; the whole of it
//!    reaches only the setup command and the runner's own fetches.
//! 3. Submodules, Git LFS files and git-crypt files, fetched or opened by
//!    the runner with the person's own git access, outside Claude.
//! 4. Local files brought along: copied, never linked, from the person's
//!    clone; only ones git still ignores there; never over a file of the
//!    copy; the clone's own folder written inside them is changed to the
//!    copy's. Claude's own tools can't read them (the profile denies their
//!    exact paths); the app's commands the runner runs can. They are never
//!    uploaded ([`crate::upload::commits_without`]).
//! 5. The setup command, outside Claude's sandbox, as the person, only if
//!    it is one of their allowed commands for the repo here; logged.
//! 6. A free port in the variable the person named.

use std::collections::BTreeMap;
use std::io::Read;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

use runner_api::project::{
    self as pj, CloneFound, FileKind, LocalFile, PortFound, ProjectFound, ProjectInventory,
    ProjectUsed, RepoProject, SetupRun, ShellFound,
};

use crate::{git, home, log};

// ── Small helpers ──────────────────────────────────────────────────────

/// The person's home folder. Tests point `CODERHELM_USER_HOME` at their
/// own folder, so they never write in a real home folder.
pub fn person_home() -> PathBuf {
    std::env::var_os("CODERHELM_USER_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(home::user_home)
}

/// `~/code/web` for a path in the home folder, else the path.
pub fn label(p: &Path) -> String {
    let home = person_home();
    // The home folder as written and as the disk resolves it (on macOS
    // /tmp is /private/tmp, and a folder found from `pwd` is resolved).
    let real = std::fs::canonicalize(&home).unwrap_or_else(|_| home.clone());
    for h in [&home, &real] {
        if let Ok(rest) = p.strip_prefix(h) {
            if !rest.as_os_str().is_empty() {
                return format!("~/{}", rest.to_string_lossy());
            }
        }
    }
    p.to_string_lossy().to_string()
}

/// The path a label names.
pub fn unlabel(l: &str) -> PathBuf {
    match l.strip_prefix("~/") {
        Some(rest) => person_home().join(rest),
        None => PathBuf::from(l),
    }
}

/// Runs `c` in its own process group, killed past `secs`.
pub fn run_for(mut c: Command, secs: u64) -> Option<Output> {
    c.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0);
    let mut child = c.spawn().ok()?;
    let mut out_r = child.stdout.take()?;
    let mut err_r = child.stderr.take()?;
    let t_out = std::thread::spawn(move || {
        let mut b = Vec::new();
        let _ = out_r.read_to_end(&mut b);
        b
    });
    let t_err = std::thread::spawn(move || {
        let mut b = Vec::new();
        let _ = err_r.read_to_end(&mut b);
        b
    });
    let until = Instant::now() + Duration::from_secs(secs);
    let status = loop {
        match child.try_wait() {
            Ok(Some(s)) => break Some(s),
            Ok(None) if Instant::now() > until => {
                // SAFETY: signalling our own child's process group.
                unsafe {
                    libc::kill(-(child.id() as i32), libc::SIGKILL);
                }
                let _ = child.wait();
                break None;
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(50)),
            Err(_) => break None,
        }
    }?;
    Some(Output {
        status,
        stdout: t_out.join().unwrap_or_default(),
        stderr: t_err.join().unwrap_or_default(),
    })
}

/// git as the person runs it in their clone: their own configuration (so
/// LFS and git-crypt filters and their credential helper work), with
/// hooks and fsmonitor off and file-protocol transports refused.
pub fn person_git(dir: &Path, env: &[(String, String)]) -> Command {
    let mut c = Command::new("git");
    for kv in [
        "core.hooksPath=/dev/null",
        "core.fsmonitor=false",
        "protocol.file.allow=never",
    ] {
        c.arg("-c").arg(kv);
    }
    c.arg("-C").arg(dir);
    if !env.is_empty() {
        c.env_clear().envs(env.iter().cloned());
    }
    c.env("GIT_TERMINAL_PROMPT", "0")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .env_remove("GIT_CONFIG_PARAMETERS")
        .env_remove("GIT_CONFIG_COUNT");
    c
}

fn git_text(dir: &Path, args: &[&str], secs: u64) -> Option<String> {
    let mut c = git::cmd(Some(dir));
    c.args(args);
    run_for(c, secs)
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).to_string())
}

/// The git settings every git process of a run's commands carries (Claude
/// and the checks): never sign (CoderHelm writes the PR's commits again
/// with the person as author), never start fsmonitor. Claude's own git
/// also skips hooks; the repo's hooks run as a check, in the sandbox.
pub fn git_env(hooks_off: bool) -> Vec<(String, String)> {
    let mut kv = vec![
        ("commit.gpgsign", "false"),
        ("tag.gpgsign", "false"),
        ("core.fsmonitor", "false"),
    ];
    if hooks_off {
        kv.push(("core.hooksPath", "/dev/null"));
    }
    let mut env = vec![("GIT_CONFIG_COUNT".to_string(), kv.len().to_string())];
    for (i, (k, v)) in kv.iter().enumerate() {
        env.push((format!("GIT_CONFIG_KEY_{i}"), k.to_string()));
        env.push((format!("GIT_CONFIG_VALUE_{i}"), v.to_string()));
    }
    env
}

// ── Finding clones ─────────────────────────────────────────────────────

/// The GitHub repos (`owner/name`, lower case) a clone's `.git/config`
/// points at, read as text (no git run, no hooks).
pub fn remotes_of(clone: &Path) -> Vec<String> {
    remotes_in(&clone.join(".git").join("config"))
}

/// The GitHub repos a git config file's remotes point at.
fn remotes_in(cfg: &Path) -> Vec<String> {
    try_remotes_in(cfg).unwrap_or_default()
}

/// The GitHub repos a git config file's remotes point at (an SSH host
/// alias from `~/.ssh/config`, as `git@work:owner/name.git`, counts by its
/// `owner/name`), or why the file couldn't be read.
fn try_remotes_in(cfg: &Path) -> Result<Vec<String>, String> {
    let m = std::fs::symlink_metadata(cfg).map_err(|e| read_reason(&e))?;
    if !m.is_file() {
        return Err("its git settings aren't a file".into());
    }
    let text = std::fs::read(cfg).map_err(|e| read_reason(&e))?;
    let text = String::from_utf8_lossy(&text);
    let mut out = Vec::new();
    for line in text.lines() {
        let l = line.trim();
        if let Some(v) = l.strip_prefix("url").map(str::trim_start) {
            if let Some(v) = v.strip_prefix('=') {
                if let Some(r) = pj::github_repo(v.trim()).or_else(|| alias_repo(v.trim())) {
                    if !out.contains(&r) {
                        out.push(r);
                    }
                }
            }
        }
    }
    Ok(out)
}

/// Why a file or folder couldn't be read, in words (macOS's "Operation not
/// permitted" is its privacy guard).
fn read_reason(e: &std::io::Error) -> String {
    match e.raw_os_error() {
        Some(libc::EPERM) => {
            "macOS didn't let CoderHelm open it (Files and Folders in Privacy & Security)".into()
        }
        Some(libc::EACCES) => "its permissions don't let CoderHelm read it".into(),
        _ => format!("it couldn't be read ({e})"),
    }
}

/// `owner/name` of an SSH remote through a host alias:
/// `[user@]alias:owner/name(.git)` or `ssh://[user@]alias[:port]/owner/name`.
pub fn alias_repo(url: &str) -> Option<String> {
    let u = url.trim();
    let path = if let Some(r) = u.strip_prefix("ssh://") {
        r.split_once('/')?.1
    } else if !u.contains("://") {
        let (host, p) = u.split_once(':')?;
        if host.is_empty() || host.contains('/') {
            return None;
        }
        p
    } else {
        return None;
    };
    let p = path.trim_matches('/');
    let p = p.strip_suffix(".git").unwrap_or(p);
    let mut parts = p.split('/');
    let (o, n) = (parts.next()?, parts.next()?);
    if parts.next().is_some() || o.is_empty() || n.is_empty() {
        return None;
    }
    let ok = |s: &str| {
        s.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    };
    (ok(o) && ok(n)).then(|| format!("{o}/{n}").to_ascii_lowercase())
}

/// What a chosen clone is now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CloneState {
    /// That repo's clone.
    Ok,
    /// Not there any more, or not a git clone.
    Gone,
    /// A clone of another repository.
    OtherRepo,
    /// There, and couldn't be read (macOS's privacy guard for a
    /// background item, permissions): not "gone".
    Unreadable(String),
}

/// What the clone a person chose is now, telling "can't read it" apart
/// from "it isn't there".
pub fn clone_state(path: &Path, repo: &str) -> CloneState {
    match std::fs::metadata(path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return CloneState::Gone,
        Err(e) => return CloneState::Unreadable(read_reason(&e)),
        Ok(m) if !m.is_dir() => return CloneState::Gone,
        Ok(_) => {}
    }
    let git = path.join(".git");
    let cfg = match std::fs::symlink_metadata(&git) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return CloneState::Gone,
        Err(e) => return CloneState::Unreadable(read_reason(&e)),
        Ok(m) if m.is_dir() => git.join("config"),
        Ok(_) => match std::fs::read_to_string(&git) {
            // A worktree: the clone it belongs to holds the remotes.
            Ok(t) => match t.trim().strip_prefix("gitdir:").and_then(|g| {
                g.trim()
                    .find("/.git/worktrees/")
                    .map(|i| g.trim()[..i].to_string())
            }) {
                Some(common) => PathBuf::from(common).join(".git").join("config"),
                None => return CloneState::Gone,
            },
            Err(e) => return CloneState::Unreadable(read_reason(&e)),
        },
    };
    match try_remotes_in(&cfg) {
        Ok(r) if r.contains(&repo.to_ascii_lowercase()) => CloneState::Ok,
        Ok(_) => CloneState::OtherRepo,
        Err(why) => CloneState::Unreadable(why),
    }
}

/// The clone `dir` is in (`dir` or a folder above it) and the GitHub
/// repos its remotes point at. In a worktree, the clone it belongs to.
/// None outside a clone, or for a clone with no GitHub remote.
pub fn clone_of(dir: &Path) -> Option<(PathBuf, Vec<String>)> {
    let mut d = std::fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
    for _ in 0..64 {
        let git = d.join(".git");
        if git.is_dir() {
            let r = remotes_of(&d);
            return (!r.is_empty()).then_some((d, r));
        }
        if git.is_file() {
            // A worktree: `gitdir: <clone>/.git/worktrees/<name>`.
            let text = std::fs::read_to_string(&git).unwrap_or_default();
            let gitdir = text.trim().strip_prefix("gitdir:")?.trim().to_string();
            let common = PathBuf::from(&gitdir[..gitdir.find("/.git/worktrees/")?]);
            let r = remotes_of(&common);
            return (!r.is_empty()).then_some((common, r));
        }
        if !d.pop() {
            break;
        }
    }
    None
}

/// Folders the background service never walks into.
const SKIP_NAMES: &[&str] = &[
    "Library",
    "Applications",
    "Music",
    "Movies",
    "Pictures",
    "Public",
    "node_modules",
    "target",
    "vendor",
    "dist",
    "build",
    "go",
    "snap",
];

/// Clones under `roots` (each walked to `depth` levels) whose remote is
/// one of `repos`. `protected` also walks the folders macOS guards (only
/// from the person's own terminal).
pub fn find_clones(
    repos: &[String],
    roots: &[PathBuf],
    depth: usize,
    protected: bool,
) -> BTreeMap<String, Vec<PathBuf>> {
    let want: Vec<String> = repos.iter().map(|r| r.to_ascii_lowercase()).collect();
    let mut found: BTreeMap<String, Vec<PathBuf>> = BTreeMap::new();
    let home = person_home();
    let runner_root = home::root();
    let mut budget = 20_000u32;
    let mut stack: Vec<(PathBuf, usize)> = roots.iter().map(|r| (r.clone(), 0)).collect();
    while let Some((dir, d)) = stack.pop() {
        if budget == 0 {
            break;
        }
        budget -= 1;
        if dir.starts_with(&runner_root) {
            continue;
        }
        if dir.join(".git").is_dir() {
            for r in remotes_of(&dir) {
                if let Some(i) = want.iter().position(|w| *w == r) {
                    let v = found.entry(repos[i].clone()).or_default();
                    if !v.contains(&dir) {
                        v.push(dir.clone());
                    }
                }
            }
            continue;
        }
        if d >= depth {
            continue;
        }
        let Ok(rd) = std::fs::read_dir(&dir) else {
            continue;
        };
        for e in rd.flatten() {
            let name = e.file_name().to_string_lossy().to_string();
            if name.starts_with('.') || SKIP_NAMES.contains(&name.as_str()) {
                continue;
            }
            if !protected && dir == home && pj::PROTECTED_DIRS.contains(&name.as_str()) {
                continue;
            }
            if e.file_type().is_ok_and(|t| t.is_dir()) {
                stack.push((e.path(), d + 1));
            }
        }
    }
    found
}

/// The person's links (`coderhelm project link`), repo to folder.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct Links {
    #[serde(default)]
    pub links: BTreeMap<String, String>,
    /// What `coderhelm project scan` found in the person's terminal (it
    /// may look in Documents, Desktop and Downloads), repo to folders.
    #[serde(default)]
    pub scanned: BTreeMap<String, Vec<String>>,
}

pub fn links_path() -> PathBuf {
    home::state_dir().join("projects.json")
}

impl Links {
    pub fn load() -> Links {
        std::fs::read(links_path())
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default()
    }
    pub fn save(&self) -> std::io::Result<()> {
        home::write_private(
            &links_path(),
            serde_json::to_vec_pretty(self)
                .unwrap_or_default()
                .as_slice(),
        )
    }
}

/// The clone a person chose still is that repo's clone and can be read now.
pub fn clone_ok(path: &Path, repo: &str) -> bool {
    clone_state(path, repo) == CloneState::Ok
}

fn clone_found(path: &Path, repo: &str, deep: bool) -> CloneFound {
    let l = label(path);
    let state = clone_state(path, repo);
    // Only a clone that isn't there, or is another repo's, is "gone". One
    // macOS keeps from a background item is shown as guarded, and said.
    let unreadable = match &state {
        CloneState::Unreadable(why) => Some(why.clone()),
        _ => None,
    };
    crate::unknown::set(
        crate::unknown::Check::Other,
        &format!("your clone of {repo}"),
        unreadable.as_deref(),
    );
    let protected = privacy_folder_of(path).is_some() || unreadable.is_some();
    let gone = matches!(state, CloneState::Gone | CloneState::OtherRepo);
    let mut c = CloneFound {
        path: l,
        branch: String::new(),
        uncommitted: 0,
        lfs: false,
        submodules: false,
        protected,
        gone,
    };
    if gone || (protected && !deep) {
        return c;
    }
    if let Ok(head) = std::fs::read_to_string(path.join(".git/HEAD")) {
        c.branch = head
            .trim()
            .strip_prefix("ref: refs/heads/")
            .unwrap_or("(detached)")
            .chars()
            .take(120)
            .collect();
    }
    c.uncommitted = git_text(path, &["status", "--porcelain", "--untracked-files=no"], 10)
        .map(|t| t.lines().count() as u32)
        .unwrap_or(0);
    let attrs = std::fs::read_to_string(path.join(".gitattributes")).unwrap_or_default();
    c.lfs = attrs.contains("filter=lfs");
    c.submodules = path.join(".gitmodules").is_file();
    c
}

// ── Local files ────────────────────────────────────────────────────────

fn size_of(p: &Path, cap: u64) -> (u64, bool) {
    let Ok(m) = std::fs::symlink_metadata(p) else {
        return (0, false);
    };
    if m.file_type().is_symlink() {
        return (0, false);
    }
    if m.is_file() {
        return (m.len(), false);
    }
    let mut total = 0u64;
    let mut stack = vec![p.to_path_buf()];
    let mut n = 0u32;
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).into_iter().flatten().flatten() {
            n += 1;
            if n > 500 || total > cap {
                return (total, true);
            }
            let Ok(m) = e.metadata() else { continue };
            if m.is_dir() {
                stack.push(e.path());
            } else {
                total += m.len();
            }
        }
    }
    (total, true)
}

/// The clone's gitignored files a run may want (names and sizes only).
pub fn local_files(clone: &Path) -> Vec<LocalFile> {
    let mut out: Vec<LocalFile> = Vec::new();
    let ignored = git_text(
        clone,
        &[
            "ls-files",
            "--others",
            "--ignored",
            "--exclude-standard",
            "--directory",
            "--no-empty-directory",
        ],
        15,
    )
    .unwrap_or_default();
    // What the repo's `.worktreeinclude` names, among the ignored.
    let listed: Vec<String> = if clone.join(".worktreeinclude").is_file() {
        git_text(
            clone,
            &[
                "ls-files",
                "--others",
                "--ignored",
                "--exclude-from=.worktreeinclude",
                "--directory",
                "--no-empty-directory",
            ],
            15,
        )
        .unwrap_or_default()
        .lines()
        .map(|l| l.trim_end_matches('/').to_string())
        .collect()
    } else {
        Vec::new()
    };
    // A folder git folds into one entry (`config/`) that isn't build
    // output is opened, so the local file inside it is seen.
    let mut lines: Vec<String> = Vec::new();
    let mut opened = 0;
    for line in ignored.lines().take(5000) {
        let p = line.trim_end_matches('/');
        let skip = pj::local_file_kind(&format!("{p}/x.local.json")).is_none();
        if line.ends_with('/') && pj::local_file_kind(p).is_none() && !skip && opened < 20 {
            opened += 1;
            let inner = git_text(
                clone,
                &[
                    "ls-files",
                    "--others",
                    "--ignored",
                    "--exclude-standard",
                    "--",
                    p,
                ],
                15,
            )
            .unwrap_or_default();
            lines.extend(inner.lines().take(200).map(str::to_string));
        } else {
            lines.push(line.to_string());
        }
    }
    for line in &lines {
        let path = line.trim_end_matches('/');
        if !pj::file_path_ok(path) {
            continue;
        }
        let is_listed = listed.iter().any(|l| l == path);
        let kind = match (pj::local_file_kind(path), is_listed) {
            (_, true) => FileKind::Listed,
            (Some(k), false) => k,
            (None, false) => continue,
        };
        let full = clone.join(path);
        let (bytes, dir) = size_of(&full, pj::FILES_MAX_BYTES);
        out.push(LocalFile {
            path: if dir {
                format!("{path}/")
            } else {
                path.to_string()
            },
            kind,
            bytes,
            dir,
            too_big: if dir {
                bytes > pj::FILES_MAX_BYTES
            } else {
                bytes > pj::FILE_MAX_BYTES
            },
        });
        if out.len() >= 60 {
            break;
        }
    }
    out
}

/// The files a person would most likely bring: env files, local config,
/// certificates, registry files and anything `.worktreeinclude` lists.
pub fn suggested_files(files: &[LocalFile]) -> Vec<String> {
    files
        .iter()
        .filter(|f| !f.too_big && f.kind != FileKind::Claude)
        .map(|f| f.path.clone())
        .collect()
}

// ── Commands, folders, hooks, ports ────────────────────────────────────

fn read(p: &Path) -> String {
    std::fs::symlink_metadata(p)
        .ok()
        .filter(|m| m.is_file() && m.len() < 512 * 1024)
        .and_then(|_| std::fs::read_to_string(p).ok())
        .unwrap_or_default()
}

/// The package manager a JavaScript repo uses, from its lockfile.
pub fn js_manager(dir: &Path) -> Option<&'static str> {
    if dir.join("pnpm-lock.yaml").is_file() {
        Some("pnpm")
    } else if dir.join("yarn.lock").is_file() {
        Some("yarn")
    } else if dir.join("bun.lockb").is_file() || dir.join("bun.lock").is_file() {
        Some("bun")
    } else if dir.join("package-lock.json").is_file() || dir.join("package.json").is_file() {
        Some("npm")
    } else {
        None
    }
}

fn make_targets(dir: &Path) -> Vec<String> {
    read(&dir.join("Makefile"))
        .lines()
        .filter_map(|l| {
            let (t, _) = l.split_once(':')?;
            (!t.is_empty()
                && !t.starts_with(['.', '\t', ' ', '#'])
                && t.chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_'))
            .then(|| t.to_string())
        })
        .collect()
}

/// A string command from JSON (`"pnpm install"`), when it is one plain
/// line the runner would take.
fn json_cmd(v: &serde_json::Value) -> Option<String> {
    let s = v.as_str()?.trim();
    (crate::profile::hard_denied(s).is_none()).then(|| s.to_string())
}

/// What the repo says or shows about setup and checks: commands that fit,
/// the best first, and where they came from.
pub fn commands(dir: &Path) -> (Vec<String>, Vec<String>, Vec<String>) {
    let mut setup: Vec<String> = Vec::new();
    let mut checks: Vec<String> = Vec::new();
    let mut from: Vec<String> = Vec::new();
    let add = |v: &mut Vec<String>, c: String| {
        if !v.contains(&c) && crate::profile::hard_denied(&c).is_none() {
            v.push(c);
        }
    };
    // What the repo already wrote down for other tools.
    let dc: serde_json::Value = serde_json::from_str(&strip_json_comments(&read(
        &dir.join(".devcontainer/devcontainer.json"),
    )))
    .unwrap_or_default();
    for key in [
        "postCreateCommand",
        "updateContentCommand",
        "onCreateCommand",
    ] {
        if let Some(c) = json_cmd(&dc[key]) {
            add(&mut setup, c);
            from.push(".devcontainer/devcontainer.json".into());
            break;
        }
    }
    let cj: serde_json::Value =
        serde_json::from_str(&read(&dir.join("conductor.json"))).unwrap_or_default();
    if let Some(c) = json_cmd(&cj["scripts"]["setup"]) {
        add(&mut setup, c);
        from.push("conductor.json".into());
    }
    // Lockfiles and manifests.
    if let Some(pm) = js_manager(dir) {
        add(
            &mut setup,
            match pm {
                "pnpm" => "pnpm install --frozen-lockfile".into(),
                "yarn" => "yarn install --immutable".into(),
                "bun" => "bun install --frozen-lockfile".into(),
                _ if dir.join("package-lock.json").is_file() => "npm ci".into(),
                _ => "npm install".into(),
            },
        );
        let pkg: serde_json::Value =
            serde_json::from_str(&read(&dir.join("package.json"))).unwrap_or_default();
        if let Some(scripts) = pkg["scripts"].as_object() {
            for name in [
                "test",
                "lint",
                "typecheck",
                "type-check",
                "check",
                "test:unit",
            ] {
                if scripts.contains_key(name) {
                    add(
                        &mut checks,
                        match (pm, name) {
                            ("npm", "test") => "npm test".into(),
                            _ => format!("{pm} run {name}"),
                        },
                    );
                }
            }
            from.push("package.json".into());
        }
    }
    if dir.join("uv.lock").is_file() {
        add(&mut setup, "uv sync".into());
        if read(&dir.join("pyproject.toml")).contains("pytest") {
            add(&mut checks, "uv run pytest".into());
        }
    } else if dir.join("poetry.lock").is_file() {
        add(&mut setup, "poetry install".into());
        add(&mut checks, "poetry run pytest".into());
    } else if dir.join("Pipfile.lock").is_file() {
        add(&mut setup, "pipenv install --dev".into());
    }
    if dir.join("Gemfile.lock").is_file() {
        add(&mut setup, "bundle install".into());
        if dir.join("spec").is_dir() {
            add(&mut checks, "bundle exec rspec".into());
        }
    }
    if dir.join("go.mod").is_file() {
        add(&mut setup, "go mod download".into());
        add(&mut checks, "go test ./...".into());
        add(&mut checks, "go vet ./...".into());
    }
    if dir.join("Cargo.toml").is_file() {
        add(&mut setup, "cargo fetch".into());
        add(&mut checks, "cargo test".into());
        add(&mut checks, "cargo clippy".into());
    }
    if dir.join("composer.lock").is_file() {
        add(&mut setup, "composer install".into());
    }
    let targets = make_targets(dir);
    for t in ["setup", "bootstrap", "install", "deps"] {
        if targets.iter().any(|x| x == t) {
            // A repo's own setup target wins over a lockfile guess.
            setup.insert(0, format!("make {t}"));
            from.push("Makefile".into());
            break;
        }
    }
    for t in ["test", "lint", "check"] {
        if targets.iter().any(|x| x == t) {
            add(&mut checks, format!("make {t}"));
        }
    }
    setup.dedup();
    from.sort();
    from.dedup();
    (setup, checks, from)
}

fn strip_json_comments(s: &str) -> String {
    s.lines()
        .filter(|l| !l.trim_start().starts_with("//"))
        .collect::<Vec<_>>()
        .join("\n")
}

/// A monorepo's package folders (at most 30).
pub fn workdirs(dir: &Path) -> Vec<String> {
    let mono = dir.join("pnpm-workspace.yaml").is_file()
        || dir.join("turbo.json").is_file()
        || dir.join("nx.json").is_file()
        || dir.join("lerna.json").is_file()
        || dir.join("go.work").is_file()
        || read(&dir.join("package.json")).contains("\"workspaces\"")
        || read(&dir.join("Cargo.toml")).contains("[workspace]");
    if !mono {
        return Vec::new();
    }
    let mut out = Vec::new();
    for top in ["apps", "packages", "services", "libs", "crates", "cmd"] {
        let Ok(rd) = std::fs::read_dir(dir.join(top)) else {
            continue;
        };
        let mut names: Vec<String> = rd
            .flatten()
            .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
            .filter(|e| {
                ["package.json", "Cargo.toml", "go.mod", "pyproject.toml"]
                    .iter()
                    .any(|m| e.path().join(m).is_file())
            })
            .map(|e| format!("{top}/{}", e.file_name().to_string_lossy()))
            .collect();
        names.sort();
        out.extend(names);
    }
    out.truncate(30);
    out
}

/// The repo's git hook manager.
pub fn hook_manager(dir: &Path) -> String {
    if dir.join(".husky").is_dir() {
        "husky".into()
    } else if dir.join("lefthook.yml").is_file() || dir.join("lefthook.yaml").is_file() {
        "lefthook".into()
    } else if dir.join(".pre-commit-config.yaml").is_file() {
        "pre-commit".into()
    } else {
        String::new()
    }
}

/// The repo's hooks as a check the runner runs in its sandbox.
pub const HOOK_CHECK: &str = "git hook run --ignore-missing pre-commit";

/// Encrypted files the repo keeps.
pub fn encrypted(dir: &Path) -> String {
    let attrs = read(&dir.join(".gitattributes"));
    if attrs.contains("filter=git-crypt") {
        "git-crypt".into()
    } else if attrs.contains("filter=crypt") || dir.join(".transcrypt").exists() {
        "transcrypt".into()
    } else if dir.join(".sops.yaml").is_file() {
        "sops".into()
    } else {
        String::new()
    }
}

/// File names that differ only by case.
pub fn case_clashes(names: &str) -> u32 {
    let mut seen = std::collections::HashSet::new();
    let mut n = 0;
    for l in names.lines() {
        if !seen.insert(l.to_lowercase()) {
            n += 1;
        }
    }
    n
}

/// Whether something listens on `port` here now.
pub fn port_in_use(port: u16) -> bool {
    std::net::TcpListener::bind(("127.0.0.1", port)).is_err()
}

/// A free port for a run.
pub fn free_port() -> Option<u16> {
    std::net::TcpListener::bind(("127.0.0.1", 0))
        .ok()
        .and_then(|l| l.local_addr().ok())
        .map(|a| a.port())
}

/// Ports the repo uses, and whether a server fits a port variable.
pub fn ports(dir: &Path) -> (Vec<PortFound>, bool) {
    let mut out: Vec<PortFound> = Vec::new();
    let mut add = |port: u16, from: &str| {
        if port >= 1024 && !out.iter().any(|p| p.port == port) {
            out.push(PortFound {
                port,
                from: from.into(),
                in_use: false,
            });
        }
    };
    for f in [
        "docker-compose.yml",
        "docker-compose.yaml",
        "compose.yml",
        "compose.yaml",
    ] {
        for l in read(&dir.join(f)).lines() {
            let t = l
                .trim()
                .trim_start_matches('-')
                .trim()
                .trim_matches(['"', '\'']);
            let parts: Vec<&str> = t.split(':').collect();
            if parts.len() >= 2 && parts.len() <= 3 {
                if let Ok(p) = parts[parts.len() - 2].parse::<u16>() {
                    add(p, f);
                }
            }
        }
    }
    let pkg = read(&dir.join("package.json"));
    let mut server = false;
    for (dep, port, name) in [
        ("\"next\"", 3000, "Next.js"),
        ("\"vite\"", 5173, "Vite"),
        ("\"@remix-run/dev\"", 3000, "Remix"),
        ("\"nuxt\"", 3000, "Nuxt"),
        ("\"@angular/core\"", 4200, "Angular"),
        ("\"astro\"", 4321, "Astro"),
        ("\"express\"", 3000, "Express"),
    ] {
        if pkg.contains(dep) {
            add(port, name);
            server = true;
        }
    }
    for w in pkg
        .split(|c: char| c.is_whitespace() || c == '"')
        .collect::<Vec<_>>()
        .windows(2)
    {
        if matches!(w[0], "--port" | "-p" | "PORT") {
            if let Ok(p) = w[1].trim_start_matches('=').parse::<u16>() {
                add(p, "package.json");
            }
        }
    }
    if read(&dir.join("Gemfile")).contains("\"rails\"")
        || read(&dir.join("Gemfile")).contains("'rails'")
    {
        add(3000, "Rails");
        server = true;
    }
    if dir.join("manage.py").is_file() {
        add(8000, "Django");
        server = true;
    }
    for p in &mut out {
        p.in_use = port_in_use(p.port);
    }
    out.truncate(10);
    (out, server)
}

// ── The shell ──────────────────────────────────────────────────────────

/// The person's login shell.
pub fn login_shell() -> String {
    let s = std::env::var("SHELL").unwrap_or_default();
    if s.starts_with('/') && Path::new(&s).is_file() {
        s
    } else if Path::new("/bin/zsh").is_file() {
        "/bin/zsh".into()
    } else {
        "/bin/bash".into()
    }
}

/// The environment the person's terminal has in `dir`: their login,
/// interactive shell started there (so `.nvmrc`, mise and asdf versions
/// for the folder apply), then direnv when the folder has an `.envrc` they
/// allowed. `clone` is the repository `dir` is in, if any: its own programs
/// are left out of PATH ([`without_repo_programs`]). Within
/// [`pj::SHELL_SECS`]; an error says why in plain words.
pub fn capture(dir: &Path, clone: Option<&Path>) -> Result<(Vec<(String, String)>, bool), String> {
    let shell = login_shell();
    let name = Path::new(&shell)
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_default();
    const MARK: &str = "__CODERHELM_ENV__";
    let script = format!("printf '\\n{MARK}\\n'; /usr/bin/env -0");
    let mut c = Command::new(&shell);
    c.args(["-l", "-i", "-c", &script])
        .current_dir(dir)
        .env_clear()
        .env("TERM", "dumb")
        .env("CODERHELM_CAPTURE", "1");
    for k in [
        "HOME", "USER", "LOGNAME", "SHELL", "LANG", "LC_ALL", "TMPDIR", "PATH",
    ] {
        if let Ok(v) = std::env::var(k) {
            c.env(k, v);
        }
    }
    let out = run_for(c, pj::SHELL_SECS).ok_or_else(|| {
        format!(
            "Your {name} didn't answer within {} seconds. A prompt or a slow startup file can do that.",
            pj::SHELL_SECS
        )
    })?;
    let text = out.stdout;
    let marker = format!("\n{MARK}\n");
    let at = text
        .windows(marker.len())
        .rposition(|w| w == marker.as_bytes())
        .ok_or_else(|| format!("Your {name} started but gave no environment back."))?;
    let ours = |env| match clone {
        Some(c) => without_repo_programs(env, c),
        None => env,
    };
    let mut env = ours(parse_env0(&text[at + marker.len()..]));
    if env.iter().all(|(k, _)| k != "PATH") {
        return Err(format!("Your {name} gave no PATH back."));
    }
    // direnv, when the folder has an `.envrc` the person allowed.
    let mut direnv = false;
    if dir.join(".envrc").is_file() {
        let path = env
            .iter()
            .find(|(k, _)| k == "PATH")
            .map(|(_, v)| v.clone())
            .unwrap_or_default();
        if let Some(bin) = which("direnv", &path) {
            let mut d = Command::new(bin);
            d.args(["exec", &dir.to_string_lossy(), "/usr/bin/env", "-0"])
                .current_dir(dir)
                .env_clear()
                .envs(env.iter().cloned());
            if let Some(o) = run_for(d, pj::SHELL_SECS).filter(|o| o.status.success()) {
                let more = parse_env0(&o.stdout);
                if more.iter().any(|(k, _)| k == "PATH") {
                    env = ours(more);
                    direnv = true;
                }
            }
        }
    }
    Ok((env, direnv))
}

fn parse_env0(bytes: &[u8]) -> Vec<(String, String)> {
    bytes
        .split(|b| *b == 0)
        .filter_map(|kv| {
            let s = String::from_utf8_lossy(kv);
            let (k, v) = s.split_once('=')?;
            (!k.is_empty() && k.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'))
                .then(|| (k.to_string(), v.to_string()))
        })
        .collect()
}

/// `env` with the folders `clone` tracks left out of PATH: a program there
/// came with the repository, and the runner and Claude Code start programs
/// from PATH outside the sandbox. A folder the repository doesn't track (a
/// virtual environment) stays.
pub fn without_repo_programs(env: Vec<(String, String)>, clone: &Path) -> Vec<(String, String)> {
    let root = clone.canonicalize().unwrap_or_else(|_| clone.to_path_buf());
    env.into_iter()
        .map(|(k, v)| {
            if k != "PATH" {
                return (k, v);
            }
            let kept: Vec<&str> = v
                .split(':')
                .filter(|d| !from_repo(Path::new(d), clone, &root))
                .collect();
            (k, kept.join(":"))
        })
        .collect()
}

/// Whether `dir` is in the clone and may have come with the repository.
/// `root` is the clone's resolved path. In doubt, it did.
fn from_repo(dir: &Path, clone: &Path, root: &Path) -> bool {
    // A relative entry is looked up from wherever a program starts.
    if !dir.is_absolute() {
        return true;
    }
    let named = dir.starts_with(clone) || dir.starts_with(root);
    let Ok(real) = dir.canonicalize() else {
        // Not there now; it may be once a branch is checked out.
        return named;
    };
    let Ok(rel) = real.strip_prefix(root) else {
        // A link in the clone that leads out of it is the repository's word.
        return named;
    };
    let as_named = dir.strip_prefix(root).or_else(|_| dir.strip_prefix(clone));
    let linked = as_named.is_ok_and(|n| n != rel);
    let nested = rel.ancestors().any(|a| {
        !a.as_os_str().is_empty() && std::fs::symlink_metadata(root.join(a).join(".git")).is_ok()
    });
    if rel.as_os_str().is_empty() || linked || nested {
        return true;
    }
    let rel = format!(":(literal){}", rel.to_string_lossy());
    git_text(root, &["ls-files", "--", &rel], 15).is_none_or(|t| !t.trim().is_empty())
}

/// A program's full path on `path`.
pub fn which(prog: &str, path: &str) -> Option<PathBuf> {
    path.split(':')
        .filter(|d| d.starts_with('/'))
        .map(|d| Path::new(d).join(prog))
        .find(|p| p.is_file())
}

/// The versions of the tools on `path`, asked with nothing but PATH set and
/// never from a clone, where a file can say which program answers.
fn versions_on(path: &str) -> Vec<String> {
    let mut out = Vec::new();
    for (tool, flag) in [
        ("node", "--version"),
        ("python3", "--version"),
        ("ruby", "--version"),
        ("go", "version"),
        ("cargo", "--version"),
    ] {
        let Some(bin) = which(tool, path) else {
            continue;
        };
        let mut c = Command::new(bin);
        c.arg(flag)
            .current_dir(home::NO_REPO)
            .env_clear()
            .env("PATH", path);
        if let Some(o) = run_for(c, 5).filter(|o| o.status.success()) {
            let t = String::from_utf8_lossy(&o.stdout).to_string()
                + &String::from_utf8_lossy(&o.stderr);
            if let Some(v) = runner_api::repro::first_version(&t) {
                out.push(format!("{tool} {v}"));
            }
        }
    }
    out
}

/// What the person's shell has. This runs in the background for every
/// clone found, so it never starts anything in one.
fn shell_found() -> ShellFound {
    let shell = login_shell();
    let name = Path::new(&shell)
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_default();
    match capture(Path::new(home::NO_REPO), None) {
        Ok((env, direnv)) => {
            let kept = pj::toolchain_env(&env);
            let path = kept
                .iter()
                .find(|(k, _)| k == "PATH")
                .map(|(_, v)| v.clone())
                .unwrap_or_default();
            ShellFound {
                shell: name,
                ok: true,
                note: String::new(),
                managers: pj::managers_in(&kept),
                direnv,
                path_dirs: path.split(':').filter(|d| !d.is_empty()).count() as u32,
                versions: versions_on(&path),
            }
        }
        Err(note) => ShellFound {
            shell: name,
            ok: false,
            note,
            ..Default::default()
        },
    }
}

// ── The inventory ──────────────────────────────────────────────────────

/// The folders the background service looks in for clones.
pub fn scan_roots(protected: bool) -> Vec<PathBuf> {
    let home = person_home();
    let mut roots = vec![home.clone()];
    if protected {
        for d in pj::PROTECTED_DIRS {
            roots.push(home.join(d));
        }
    }
    roots
}

/// What one repo's project looks like here. `deep` reads a clone in a
/// folder macOS guards too (only from the person's terminal).
pub fn found_for(
    repo: &str,
    clones: &[PathBuf],
    chosen: Option<&RepoProject>,
    deep: bool,
) -> ProjectFound {
    let mut f = ProjectFound {
        repo: repo.to_string(),
        clones: clones.iter().map(|c| clone_found(c, repo, deep)).collect(),
        ..Default::default()
    };
    // The chosen clone first, then the first usable one.
    let pick = chosen
        .filter(|p| !p.clone.is_empty())
        .map(|p| unlabel(&p.clone))
        .filter(|p| clone_ok(p, repo))
        .or_else(|| clones.iter().find(|c| clone_ok(c, repo)).cloned());
    let Some(dir) = pick else {
        return f;
    };
    if pj::protected_path(&label(&dir)) && !deep {
        return f;
    }
    f.files = local_files(&dir);
    let (setup, mut checks, from) = commands(&dir);
    f.setup = setup;
    f.hooks = hook_manager(&dir);
    if !f.hooks.is_empty() {
        checks.push(HOOK_CHECK.into());
    }
    f.checks = checks;
    f.from = from;
    if dir.join(".worktreeinclude").is_file() {
        f.from.insert(0, ".worktreeinclude".into());
    }
    f.workdirs = workdirs(&dir);
    f.encrypted = encrypted(&dir);
    f.case_clashes = git_text(&dir, &["ls-files"], 15)
        .map(|t| case_clashes(&t))
        .unwrap_or(0);
    let (ports, server) = ports(&dir);
    f.ports = ports;
    if server {
        f.port_var = "PORT".into();
    }
    f.shell = shell_found();
    f
}

/// What `coderhelm setup` shows of one clone, quickly: its local files,
/// setup and check commands and port variable (no shell, no git run but
/// `check-ignore` for the files).
pub fn quick_found(repo: &str, dir: &Path) -> ProjectFound {
    let mut f = ProjectFound {
        repo: repo.to_string(),
        clones: vec![clone_found(dir, repo, false)],
        ..Default::default()
    };
    f.files = local_files(dir);
    let (setup, mut checks, from) = commands(dir);
    f.setup = setup;
    f.hooks = hook_manager(dir);
    if !f.hooks.is_empty() {
        checks.push(HOOK_CHECK.into());
    }
    f.checks = checks;
    f.from = from;
    let (ports, server) = ports(dir);
    f.ports = ports;
    if server {
        f.port_var = "PORT".into();
    }
    f
}

/// Megabytes under `p` (`du`, within 20 seconds; 0 when it can't tell).
pub fn disk_mb(p: &Path) -> u64 {
    if !p.exists() {
        return 0;
    }
    let mut c = Command::new("/usr/bin/du");
    c.args(["-sk"]).arg(p);
    run_for(c, 20)
        .and_then(|o| {
            String::from_utf8_lossy(&o.stdout)
                .split_whitespace()
                .next()
                .and_then(|n| n.parse::<u64>().ok())
        })
        .map(|kb| kb / 1024)
        .unwrap_or(0)
}

/// Everything for the machine's repos. `deep` is the person's own terminal.
pub fn inventory(
    repos: &[String],
    chosen: &BTreeMap<String, RepoProject>,
    deep: bool,
) -> ProjectInventory {
    inventory_with(repos, &[], chosen, deep)
}

/// [`inventory`] for the picked `repos`, plus each of `look_for` (the
/// team's other repositories) that has a clone here: so the picker can
/// start from what is on the machine. Nothing is said about a repo of
/// `look_for` with no clone.
pub fn inventory_with(
    repos: &[String],
    look_for: &[String],
    chosen: &BTreeMap<String, RepoProject>,
    deep: bool,
) -> ProjectInventory {
    let links = Links::load();
    let mut all: Vec<String> = repos.to_vec();
    for r in look_for {
        if !all.iter().any(|x| x.eq_ignore_ascii_case(r)) {
            all.push(r.clone());
        }
    }
    let found = find_clones(&all, &scan_roots(deep), 4, deep);
    let mut out = ProjectInventory::default();
    for repo in &all {
        let picked = repos.iter().any(|x| x.eq_ignore_ascii_case(repo));
        let known = chosen.contains_key(repo)
            || links.links.contains_key(repo)
            || links.scanned.get(repo).is_some_and(|v| !v.is_empty())
            || found.get(repo).is_some_and(|v| !v.is_empty());
        if !picked && !known {
            continue;
        }
        let mut clones: Vec<PathBuf> = Vec::new();
        let mut push = |p: PathBuf| {
            if !clones.contains(&p) {
                clones.push(p);
            }
        };
        if let Some(p) = chosen.get(repo).filter(|p| !p.clone.is_empty()) {
            push(unlabel(&p.clone));
        }
        if let Some(l) = links.links.get(repo) {
            push(unlabel(l));
        }
        for s in links.scanned.get(repo).into_iter().flatten() {
            push(unlabel(s));
        }
        for p in found.get(repo).into_iter().flatten() {
            push(p.clone());
        }
        out.repos
            .push(found_for(repo, &clones, chosen.get(repo), deep));
    }
    let work = home::work_dir();
    out.copies = std::fs::read_dir(&work)
        .map(|rd| {
            rd.flatten()
                .filter(|e| !e.file_name().to_string_lossy().starts_with('.'))
                .count() as u32
        })
        .unwrap_or(0);
    out.disk_mb = disk_mb(&work) + disk_mb(&home::repos_dir());
    out.fit()
}

// ── Getting a round ready ──────────────────────────────────────────────

/// A lock on one clone, so two rounds' fetches and worktree changes take
/// turns. Released on drop.
pub struct CloneLock(PathBuf);

impl CloneLock {
    pub fn take(clone: &Path, wait: Duration) -> Option<CloneLock> {
        use sha2::{Digest, Sha256};
        let id = hex::encode(&Sha256::digest(clone.to_string_lossy().as_bytes())[..8]);
        let dir = home::state_dir().join("locks").join(id);
        let _ = std::fs::create_dir_all(dir.parent()?);
        let until = Instant::now() + wait;
        loop {
            if std::fs::create_dir(&dir).is_ok() {
                return Some(CloneLock(dir));
            }
            // A lock older than 15 minutes was left by a crash.
            if std::fs::metadata(&dir)
                .and_then(|m| m.modified())
                .ok()
                .and_then(|t| t.elapsed().ok())
                .is_some_and(|e| e > Duration::from_secs(900))
            {
                let _ = std::fs::remove_dir(&dir);
                continue;
            }
            if Instant::now() > until {
                return None;
            }
            #[cfg(test)]
            WAITS.lock().unwrap().push(clone.to_path_buf());
            std::thread::sleep(Duration::from_millis(250));
        }
    }
}

/// The clones somebody waited for.
#[cfg(test)]
static WAITS: std::sync::Mutex<Vec<PathBuf>> = std::sync::Mutex::new(Vec::new());

impl Drop for CloneLock {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir(&self.0);
    }
}

/// A worktree of the person's clone at `base_sha`: the commit fetched
/// into the clone's objects with the run's token (no branch, tag or
/// FETCH_HEAD written), then a detached worktree outside the clone. LFS
/// files wait for [`fetch_extras`] unless `lfs`.
pub fn worktree_from_clone(
    clone: &Path,
    worktree: &Path,
    url: &str,
    pass: &git::Askpass,
    base_sha: &str,
    env: &[(String, String)],
    lfs: bool,
) -> Result<(), String> {
    let _lock = CloneLock::take(clone, Duration::from_secs(300))
        .ok_or("Another run was using your clone for 5 minutes.")?;
    let have = {
        let mut c = git::cmd(Some(clone));
        c.args(["cat-file", "-e", &format!("{base_sha}^{{commit}}")]);
        run_for(c, 20).is_some_and(|o| o.status.success())
    };
    if !have {
        let mut c = git::cmd(Some(clone));
        c.args([
            "fetch",
            "--progress",
            "--no-tags",
            "--no-recurse-submodules",
            "--no-write-fetch-head",
            url,
            base_sha,
        ]);
        c.env("GIT_ASKPASS", &pass.script)
            .env("CODERHELM_GIT_USER", &pass.username)
            .env("CODERHELM_GIT_TOKEN", &pass.token);
        match git::run_moving(c) {
            Ok(_) => {}
            Err(e) if e.class == "stalled" => return Err(git::STALLED.into()),
            Err(_) => return Err("The base commit couldn't be fetched into your clone.".into()),
        }
    }
    if let Some(parent) = worktree.parent() {
        home::private_dir(parent).map_err(|_| "No room for the run's copy.".to_string())?;
    }
    if !crate::kept::let_go(worktree) {
        return Err(format!(
            "An earlier copy of this run has work that couldn't be kept anywhere else: {}",
            worktree.display()
        ));
    }
    home::remove(worktree);
    let mut c = person_git(clone, env);
    if !lfs {
        c.env("GIT_LFS_SKIP_SMUDGE", "1");
    }
    c.args(["worktree", "add", "--detach", "--force"])
        .arg(worktree)
        .arg(base_sha);
    match run_for(c, 600) {
        Some(o) if o.status.success() => crate::copies::remember(worktree, base_sha)
            .map_err(|_| "The run's copy couldn't be written down.".to_string()),
        Some(o) => {
            let err = String::from_utf8_lossy(&o.stderr).to_ascii_lowercase();
            Err(if err.contains("operation not permitted") {
                "macOS didn't let CoderHelm read your clone's folder.".into()
            } else {
                "git couldn't make a worktree of your clone.".into()
            })
        }
        None => Err("Making a worktree of your clone took over 10 minutes.".into()),
    }
}

/// Removes a worktree from the clone it belongs to (the person's or
/// CoderHelm's), never the clone. Answers whether it is gone: a copy stays
/// when its person took it over, or when a round's work in it is nowhere else
/// ([`crate::kept::let_go`]).
pub fn remove_worktree_of(clone: &Path, worktree: &Path) -> bool {
    remove_if(clone, worktree, &|| true)
}

/// How long a copy that may go waits for its clone.
const TURN: Duration = Duration::from_secs(if cfg!(test) { 10 } else { 60 });

/// [`remove_worktree_of`], when `still` says so. Keeping the copy's work and
/// waiting for the clone take a while, so with the clone's lock both are asked
/// again, and the copy leaves its place in one step before any of it is
/// deleted. While another run has the clone the copy stays, for the next time.
fn remove_if(clone: &Path, worktree: &Path, still: &dyn Fn() -> bool) -> bool {
    let let_go = || crate::kept::let_go(worktree);
    take_away(clone, worktree, &let_go, still)
}

/// The same, with what says that the work in the copy may go (`let_go`).
fn take_away(
    clone: &Path,
    worktree: &Path,
    let_go: &dyn Fn() -> bool,
    still: &dyn Fn() -> bool,
) -> bool {
    let may = || !crate::handover::keeps(worktree) && let_go();
    if !may() {
        return false;
    }
    let of_a_clone = clone.join(".git").is_dir();
    let lock = of_a_clone.then(|| CloneLock::take(clone, TURN));
    if matches!(lock, Some(None)) || !may() || !still() {
        return false;
    }
    if std::fs::symlink_metadata(worktree).is_ok() {
        // Where the next sweep finds what a crash leaves of it.
        let going = home::work_dir().join(".scratch");
        let going = going.join(format!("going-{:016x}", rand::random::<u64>()));
        let parent = going.parent().unwrap_or(&going);
        if home::private_dir(parent).is_err() || std::fs::rename(worktree, &going).is_err() {
            return false;
        }
        home::remove(&going);
    }
    crate::copies::forget(worktree);
    if of_a_clone {
        crate::copies::drop_entry(&clone.join(".git"), worktree);
    }
    true
}

/// The git folders a worktree of the person's clone writes to when it
/// commits: the clone's objects, and its own folder under `worktrees/`.
pub fn worktree_git_dirs(worktree: &Path) -> Vec<PathBuf> {
    if crate::copies::in_work(worktree) {
        // From the runner's record, never from what a run left there.
        return crate::copies::of(worktree)
            .map(|c| vec![c.own.clone(), c.common.join("objects")])
            .unwrap_or_default();
    }
    let gitfile = read(&worktree.join(".git"));
    let Some(own) = gitfile.trim().strip_prefix("gitdir: ").map(PathBuf::from) else {
        return Vec::new();
    };
    let common = read(&own.join("commondir"));
    let common = if common.trim().is_empty() {
        return vec![own];
    } else {
        let c = PathBuf::from(common.trim());
        if c.is_absolute() {
            c
        } else {
            own.join(c)
        }
    };
    let common = common.canonicalize().unwrap_or(common);
    vec![own, common.join("objects")]
}

/// Copies the brought files from the clone into the copy. Answers what was
/// brought and what wasn't (with why, as the path and a word).
pub fn bring(clone: &Path, worktree: &Path, files: &[String]) -> (Vec<String>, Vec<String>) {
    let mut brought = Vec::new();
    let mut missing = Vec::new();
    let mut total = 0u64;
    // Git says which of them it still ignores there (and so never tracks).
    let ignored: Vec<String> = {
        let mut c = git::cmd(Some(clone));
        c.args(["check-ignore", "--no-index", "--"]);
        for f in files {
            c.arg(f.trim_end_matches('/'));
        }
        run_for(c, 20)
            .map(|o| {
                String::from_utf8_lossy(&o.stdout)
                    .lines()
                    .map(|l| l.trim_end_matches('/').to_string())
                    .collect()
            })
            .unwrap_or_default()
    };
    let from_s = clone.to_string_lossy().to_string();
    let to_s = worktree.to_string_lossy().to_string();
    for f in files.iter().take(pj::FILES_MAX) {
        let rel = f.trim_end_matches('/');
        if !pj::file_path_ok(rel) || !ignored.iter().any(|i| i == rel) {
            missing.push(rel.to_string());
            continue;
        }
        let src = clone.join(rel);
        let dst = worktree.join(rel);
        if dst.exists() || through_link(worktree, rel) {
            // Never over a file of the copy, or to where a link leads.
            missing.push(rel.to_string());
            continue;
        }
        let (bytes, dir) = size_of(&src, pj::FILES_MAX_BYTES);
        let cap = if dir {
            pj::FILES_MAX_BYTES
        } else {
            pj::FILE_MAX_BYTES
        };
        if bytes == 0 && !src.exists() || bytes > cap || total + bytes > pj::FILES_MAX_BYTES {
            missing.push(rel.to_string());
            continue;
        }
        if copy_into(&src, &dst, &from_s, &to_s).is_ok() {
            total += bytes;
            brought.push(rel.to_string());
        } else {
            home::remove(&dst);
            missing.push(rel.to_string());
        }
    }
    (brought, missing)
}

/// `rel` is, or goes through, a link in `root`.
fn through_link(root: &Path, rel: &str) -> bool {
    let mut at = root.to_path_buf();
    Path::new(rel).components().any(|c| {
        at.push(c);
        std::fs::symlink_metadata(&at).is_ok_and(|m| m.file_type().is_symlink())
    })
}

fn copy_into(src: &Path, dst: &Path, from: &str, to: &str) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let m = std::fs::symlink_metadata(src)?;
    if m.file_type().is_symlink() {
        return Err(std::io::Error::other("a link"));
    }
    if let Some(p) = dst.parent() {
        std::fs::create_dir_all(p)?;
    }
    if m.is_dir() {
        std::fs::create_dir_all(dst)?;
        for e in std::fs::read_dir(src)?.flatten() {
            copy_into(&e.path(), &dst.join(e.file_name()), from, to)?;
        }
        return Ok(());
    }
    let bytes = std::fs::read(src)?;
    // The clone's own folder written in a text file becomes the copy's.
    let bytes = match String::from_utf8(bytes) {
        Ok(t) if t.contains(from) => t.replace(from, to).into_bytes(),
        Ok(t) => t.into_bytes(),
        Err(e) => e.into_bytes(),
    };
    std::fs::write(dst, bytes)?;
    std::fs::set_permissions(dst, std::fs::Permissions::from_mode(0o600))?;
    Ok(())
}

/// The macOS privacy folder (Documents, Desktop, Downloads) a clone sits
/// in, if any (`crate::facts::privacy_folder`): a background process
/// reading it can bring up a dialog nobody answers.
pub fn privacy_folder_of(path: &Path) -> Option<&'static str> {
    crate::facts::privacy_folder(path, &person_home())
        .or_else(|| pj::protected_path(&label(path)).then_some("a guarded folder"))
}

/// The environment the production check reads before setup: Claude's,
/// and the person's whole shell when the round uses it (setup and the
/// runner's fetches see all of it).
pub fn guarded_env(
    claude_env: &[(String, String)],
    full: &[(String, String)],
) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = claude_env.to_vec();
    for (k, v) in full {
        out.retain(|(n, _)| n != k);
        out.push((k.clone(), v.clone()));
    }
    out
}

/// What a round got ready.
#[derive(Debug, Clone, Default)]
pub struct Ready {
    /// The clone the worktree belongs to (the person's, or CoderHelm's).
    pub clone: PathBuf,
    pub used: ProjectUsed,
    /// Brought files, relative.
    pub brought: Vec<String>,
    /// PATH and toolchain variables for Claude and the checks, the port.
    pub env: Vec<(String, String)>,
    /// The person's whole shell environment, for setup and fetches only.
    pub full_env: Vec<(String, String)>,
    /// More folders a commit writes (a worktree of the person's clone).
    pub git_dirs: Vec<PathBuf>,
    /// The working folder, absolute.
    pub workdir: Option<PathBuf>,
    /// Setup ran with the default branch's files (`crate::mainline`): what
    /// this round's work changed that may need installing.
    pub to_install: String,
    /// `run_setup` is there for the round (`crate::again`).
    pub again: bool,
}

impl Ready {
    /// The prompt's lines about the project.
    pub fn prompt_tail(&self) -> String {
        let u = &self.used;
        let mut s = String::from("\n\n## This repo on this machine\n");
        if !u.workdir.is_empty() {
            s.push_str(&format!(
                "- Work mainly in `{}` (a monorepo package); run its commands from there.\n",
                u.workdir
            ));
        }
        if !self.brought.is_empty() {
            s.push_str(&format!(
                "- The person's local files are in place: {}. You can't read or change them, and they are never uploaded. Commands that need them work through `run_check`, which runs as the app runs.\n",
                self.brought.iter().map(|f| format!("`{f}`")).collect::<Vec<_>>().join(", ")
            ));
        }
        if let Some(r) = &u.setup {
            if r.ok {
                s.push_str(&format!(
                    "- Setup ran before you started: `{}` passed.\n",
                    r.command
                ));
                if !self.to_install.is_empty() {
                    s.push_str(&format!("- It ran with the default branch's files, and this branch changes {}. If a package is missing, install it yourself, in your sandbox.\n", self.to_install));
                }
            } else {
                s.push_str(&format!(
                    "- Setup `{}` didn't pass ({}). Dependencies may be missing.\n",
                    r.command,
                    if r.note.is_empty() {
                        "it failed"
                    } else {
                        &r.note
                    }
                ));
            }
        }
        if self.again {
            s.push_str("- If packages can't be installed in your sandbox (a private registry, for example), call the `run_setup` tool: it asks the person. Don't work around a refusal.\n");
        }
        if u.port > 0 {
            s.push_str(&format!(
                "- `{}` is set to {} for this run, a free port: use it for any server you start, never the usual one, which the person may be using.\n",
                u.port_var, u.port
            ));
        }
        s.push_str("- Your commits are never signed and skip git hooks; the repo's hooks, when it has any, run through `run_check`.\n");
        s
    }

    /// The commands the setup step may run: the confirmed setup command,
    /// only when it is also allowed for the repo here.
    pub fn may_run_setup(setup: &str, allowed: &[String]) -> bool {
        let norm = |s: &str| s.split_whitespace().collect::<Vec<_>>().join(" ");
        let s = norm(setup);
        !s.is_empty()
            && crate::profile::hard_denied(&s).is_none()
            && allowed.iter().any(|a| norm(a) == s)
    }
}

/// The person's setup command, run by the runner as the person, outside
/// Claude's sandbox, in the copy, before Claude starts. Logged.
pub fn run_setup(
    run_id: &str,
    worktree: &Path,
    command: &str,
    env: &[(String, String)],
) -> SetupRun {
    let started = Instant::now();
    let words: Vec<&str> = command.split_whitespace().collect();
    let path = env
        .iter()
        .find(|(k, _)| k == "PATH")
        .map(|(_, v)| v.clone())
        .unwrap_or_default();
    let Some(bin) = which(words[0], &path) else {
        return SetupRun {
            command: command.into(),
            ok: false,
            seconds: 0,
            note: format!("{} isn't on your PATH", words[0]),
        };
    };
    let mut c = Command::new(bin);
    c.args(&words[1..])
        .current_dir(worktree)
        .env_clear()
        .envs(env.iter().cloned())
        .envs(git_env(false));
    log::event("setup_start", &[("run", run_id), ("command", command)]);
    let out = run_for(c, pj::SETUP_MINUTES * 60);
    let seconds = started.elapsed().as_secs() as u32;
    let (ok, note, tail) = match &out {
        Some(o) if o.status.success() => (true, String::new(), String::new()),
        Some(o) => {
            let all = String::from_utf8_lossy(&o.stdout).to_string()
                + &String::from_utf8_lossy(&o.stderr);
            (
                false,
                format!("exit {}", o.status.code().unwrap_or(1)),
                runner_api::evidence::tail_of(&all, &[]).0,
            )
        }
        None => (
            false,
            format!("it ran past {} minutes", pj::SETUP_MINUTES),
            String::new(),
        ),
    };
    crate::runlog::write(
        run_id,
        "setup",
        &format!(
            "{command}: {} in {seconds}s{}",
            if ok { "passed" } else { "failed" },
            if tail.is_empty() {
                String::new()
            } else {
                format!("\n{}", runner_api::scan::scrub(&tail))
            }
        ),
    );
    log::event(
        "setup_end",
        &[("run", run_id), ("ok", if ok { "yes" } else { "no" })],
    );
    SetupRun {
        command: command.into(),
        ok,
        seconds,
        note,
    }
}

/// Submodules, LFS files and git-crypt files, as the person's git gets
/// them (their credentials, outside Claude). Answers what was done and
/// notes for what wasn't.
pub fn fetch_extras(
    worktree: &Path,
    from_clone: bool,
    env: &[(String, String)],
) -> (Vec<String>, Vec<String>) {
    let mut done = Vec::new();
    let mut notes = Vec::new();
    if worktree.join(".gitmodules").is_file() {
        let mut c = person_git(worktree, env);
        c.args([
            "-c",
            "protocol.file.allow=never",
            "submodule",
            "update",
            "--init",
            "--recursive",
            "--depth",
            "1",
        ]);
        match run_for(c, 900) {
            Some(o) if o.status.success() => done.push("submodules".to_string()),
            _ => notes.push("Submodules couldn't be fetched with your git access.".to_string()),
        }
        crate::copies::note_submodules(worktree);
    }
    let attrs = read(&worktree.join(".gitattributes"));
    if attrs.contains("filter=lfs") {
        let path = env
            .iter()
            .find(|(k, _)| k == "PATH")
            .map(|(_, v)| v.as_str())
            .unwrap_or("");
        if which("git-lfs", path).is_some() {
            let mut c = person_git(worktree, env);
            c.args(["lfs", "pull"]);
            match run_for(c, 900) {
                Some(o) if o.status.success() => done.push("lfs".to_string()),
                _ => notes.push("Git LFS files couldn't be fetched.".to_string()),
            }
        } else {
            notes.push("The repo uses Git LFS and git-lfs isn't on your PATH.".to_string());
        }
    }
    match encrypted(worktree).as_str() {
        "git-crypt" | "transcrypt" if from_clone => done.push(encrypted(worktree)),
        "git-crypt" | "transcrypt" => notes.push(
            "Encrypted files stay encrypted in CoderHelm's own copy; work in your clone to open them."
                .to_string(),
        ),
        "sops" => notes.push(
            "sops files stay encrypted; Claude never gets your keys.".to_string(),
        ),
        _ => {}
    }
    (done, notes)
}

/// The settings a round's profile gets for the project: deny Claude's
/// own tools the brought files, and let its sandbox write the git folders
/// a commit in a worktree of the person's clone needs.
pub fn apply_settings(s: &mut serde_json::Value, worktree: &Path, ready: &Ready) {
    let abs = |rel: &str| {
        let p = worktree.join(rel);
        let s = p.to_string_lossy().to_string();
        format!("/{}", s.trim_end_matches('/'))
    };
    if let Some(deny) = s["permissions"]["deny"].as_array_mut() {
        for f in &ready.brought {
            for tool in ["Read", "Edit"] {
                deny.push(serde_json::json!(format!("{tool}({})", abs(f))));
                deny.push(serde_json::json!(format!("{tool}({}/**)", abs(f))));
            }
        }
    }
    let fs = &mut s["sandbox"]["filesystem"];
    if !fs.is_object() {
        *fs = serde_json::json!({});
    }
    if !ready.brought.is_empty() {
        let mut list: Vec<serde_json::Value> =
            fs["denyRead"].as_array().cloned().unwrap_or_default();
        for f in &ready.brought {
            list.push(serde_json::json!(worktree
                .join(f.trim_end_matches('/'))
                .to_string_lossy()));
        }
        fs["denyRead"] = serde_json::Value::Array(list);
        let mut w: Vec<serde_json::Value> = fs["denyWrite"].as_array().cloned().unwrap_or_default();
        for f in &ready.brought {
            w.push(serde_json::json!(worktree
                .join(f.trim_end_matches('/'))
                .to_string_lossy()));
        }
        fs["denyWrite"] = serde_json::Value::Array(w);
    }
    if !ready.git_dirs.is_empty() {
        let mut list: Vec<serde_json::Value> =
            fs["allowWrite"].as_array().cloned().unwrap_or_default();
        for d in &ready.git_dirs {
            list.push(serde_json::json!(d.to_string_lossy()));
        }
        fs["allowWrite"] = serde_json::Value::Array(list);
    }
}

/// What the daemon last found and what the person chose, for the
/// `coderhelm project` commands (this machine only, never sent).
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct LocalState {
    #[serde(default)]
    pub found: ProjectInventory,
    #[serde(default)]
    pub chosen: BTreeMap<String, RepoProject>,
    #[serde(default)]
    pub at: String,
}

pub fn local_state_path() -> PathBuf {
    home::state_dir().join("projects_state.json")
}

impl LocalState {
    pub fn load() -> LocalState {
        std::fs::read(local_state_path())
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default()
    }
    pub fn save(&self) {
        let _ = home::write_private(
            &local_state_path(),
            serde_json::to_vec_pretty(self)
                .unwrap_or_default()
                .as_slice(),
        );
    }
}

static BROUGHT: std::sync::Mutex<BTreeMap<String, Vec<String>>> =
    std::sync::Mutex::new(BTreeMap::new());

fn brought_file(run_id: &str) -> Option<PathBuf> {
    (!run_id.is_empty() && !run_id.contains('/') && !run_id.contains(".."))
        .then(|| home::runs_state_dir().join(run_id).join("brought.json"))
}

/// Notes the files a round brought, so every upload of the run leaves
/// them out, after a restart too (the names are kept in the run's own
/// state folder, which goes with the run).
pub fn remember_brought(run_id: &str, files: &[String]) {
    let mut m = BROUGHT.lock().unwrap_or_else(|e| e.into_inner());
    if files.is_empty() {
        m.remove(run_id);
        if let Some(f) = brought_file(run_id) {
            home::remove(&f);
        }
    } else {
        m.insert(run_id.to_string(), files.to_vec());
        if let Some(f) = brought_file(run_id) {
            if let Some(dir) = f.parent() {
                let _ = home::private_dir(dir);
            }
            let _ = home::write_private(&f, &serde_json::to_vec(files).unwrap_or_default());
        }
    }
}

/// The files a round brought (empty when none), from memory or, after a
/// restart, from the run's state folder.
pub fn brought_of(run_id: &str) -> Vec<String> {
    if let Some(v) = BROUGHT
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(run_id)
    {
        return v.clone();
    }
    brought_file(run_id)
        .and_then(|f| std::fs::read(f).ok())
        .and_then(|b| serde_json::from_slice::<Vec<String>>(&b).ok())
        .unwrap_or_default()
        .into_iter()
        .filter(|f| pj::file_path_ok(f))
        .collect()
}

/// Run copies no live round holds that are older than a day, removed
/// with their worktree entries. Answers how many went. A copy a person took
/// over is theirs until they give it back, however old it is.
pub fn sweep_copies(held: &[String]) -> u32 {
    let work = home::work_dir();
    let mut n = 0;
    // A round that works, or that the daemon recovers on its next start.
    let begun =
        |root: &Path, run: &str| crate::window::round_here(run) || crate::handover::keeps(root);
    for e in std::fs::read_dir(&work).into_iter().flatten().flatten() {
        let name = e.file_name().to_string_lossy().to_string();
        if name.starts_with('.') || held.contains(&name) {
            continue;
        }
        // A run's later copies are named `<run>.2` and on
        // (`crate::handover::folder_for`).
        let run = crate::handover::run_in(&name).to_string();
        let root = e.path();
        // A copy is a folder: what a link leads to is somebody else's.
        if e.file_type().map_or(true, |t| t.is_symlink()) {
            continue;
        }
        let old = std::fs::metadata(&root)
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.elapsed().ok())
            .is_some_and(|age| age > Duration::from_secs(pj::STALE_COPY_HOURS * 3600));
        if !old || held.contains(&run) || begun(&root, &run) {
            continue;
        }
        // A round that begins meanwhile makes its copy under the same name.
        let was = Made::of(&root);
        let still = || !begun(&root, &run) && was.is_there_or_gone(&root);
        let inside = || {
            let mut all = crate::copies::under(std::slice::from_ref(&root));
            all.retain(|(_, c)| c.worktree != root);
            all
        };
        // A round over several repositories has one copy of each in there.
        for (_, c) in inside() {
            let clone = c.common.parent().unwrap_or(&c.common);
            let made = Made::of(&c.worktree);
            remove_if(clone, &c.worktree, &|| {
                still() && made.is_there_or_gone(&c.worktree)
            });
        }
        let clone = owner_clone(&root).unwrap_or_default();
        n += u32::from(remove_if(&clone, &root, &|| still() && inside().is_empty()));
    }
    let more = [work.join(".scratch"), home::root().join("fresh")];
    let folder = |d: &&PathBuf| std::fs::symlink_metadata(d).is_ok_and(|m| m.is_dir());
    let more = more.iter().filter(folder);
    let more = more.filter_map(|d| std::fs::read_dir(d).ok());
    for e in more.flatten().flatten() {
        let name = e.file_name().to_string_lossy().to_string();
        if !held.contains(&name) {
            home::remove(&e.path());
        }
    }
    n
}

/// Removes the run folder named `folder` with the work in it that nobody else
/// has, which kept it ([`crate::kept::staying`]): its person says so.
pub fn remove_staying(folder: &str) -> Result<(), String> {
    let root = home::work_dir().join(folder);
    let run = crate::handover::run_in(folder);
    // What is there now is what they mean: a round that begins meanwhile makes
    // its copy under the same name.
    let was = Made::of(&root);
    let inside = || crate::copies::under(std::slice::from_ref(&root));
    let all = inside()
        .into_iter()
        .map(|(_, c)| (Made::of(&c.worktree), c));
    let all: Vec<_> = all.collect();
    let staying = crate::kept::staying();
    // One folder right in the work folder, and never the work folder itself.
    let named = root.parent() == Some(home::work_dir().as_path()) && root.ends_with(folder);
    if !named || !staying.iter().any(|(p, _)| p.starts_with(&root)) {
        return Err(format!(
            "No copy named {folder} is kept here for its work. See: coderhelm project clean"
        ));
    }
    let still = || {
        !crate::window::round_here(run)
            && !crate::handover::keeps(&root)
            && was.is_there_or_gone(&root)
    };
    if !still() {
        return Err(format!("{folder} is in use."));
    }
    for (made, c) in &all {
        let at = &c.worktree;
        let given_up = staying.iter().any(|(p, _)| p == at);
        // Until it is gone the copy says that it stays, and why.
        let let_go = || {
            let work = crate::copies::with_work(at).into_iter();
            let mut work = work.filter(|(p, _)| !given_up || p != at);
            work.all(|(p, _)| crate::kept::let_go(&p))
        };
        let clone = c.common.parent().unwrap_or(&c.common);
        let still = || still() && made.is_there_or_gone(at);
        take_away(clone, at, &let_go, &still);
    }
    if root.exists() {
        // The folder around several copies, which has no clone.
        let still = || still() && inside().is_empty();
        remove_if(&home::work_dir(), &root, &still);
    }
    match root.exists() {
        true if !still() => Err(format!("{folder} is in use.")),
        true => Err(format!("{folder} couldn't be removed. Try it again.")),
        false => Ok(()),
    }
}

/// Which folder is at a path: another one made there later isn't the same.
struct Made(Option<(u64, u64, Option<std::time::SystemTime>)>);

impl Made {
    fn of(p: &Path) -> Made {
        use std::os::unix::fs::MetadataExt;
        let m = std::fs::metadata(p).ok();
        Made(m.map(|m| (m.dev(), m.ino(), m.created().ok())))
    }

    /// Whether it is still the one at `p`, or nothing is there any more.
    fn is_there_or_gone(&self, p: &Path) -> bool {
        let now = Made::of(p).0;
        now.is_none() || now == self.0
    }
}

/// The clone a run's copy was made from ([`crate::copies`]).
pub fn owner_clone(worktree: &Path) -> Option<PathBuf> {
    Some(crate::copies::of(worktree)?.common.parent()?.to_path_buf())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_copy_nobody_wants_goes_after_its_work_is_kept() {
        goes_while_a_round("does nothing", false);
    }

    #[test]
    fn a_copy_made_while_the_sweep_waits_stays() {
        goes_while_a_round("makes its copy", false);
    }

    #[test]
    fn a_copy_a_round_works_in_since_the_sweep_waits_stays() {
        goes_while_a_round("works", false);
    }

    #[test]
    fn work_written_while_the_sweep_waits_is_kept_too() {
        goes_while_a_round("writes more", false);
    }

    #[test]
    fn a_copy_whose_clone_is_in_use_waits_for_the_next_sweep() {
        goes_while_a_round("keeps the clone", false);
    }

    /// `project clean` with the copy's name waits for the clone as well.
    #[test]
    fn a_copy_its_person_gives_up_goes_unless_a_round_has_it() {
        goes_while_a_round("does nothing", true);
        goes_while_a_round("works", true);
    }

    #[test]
    fn a_copy_made_while_the_clean_waits_stays() {
        goes_while_a_round("makes its copy", true);
    }

    /// It is still named, and goes the next time.
    #[test]
    fn a_copy_that_couldnt_be_cleaned_still_says_why_it_stays() {
        goes_while_a_round("keeps the clone", true);
    }

    /// What a link in the work folder leads to is nobody's copy.
    #[test]
    fn the_sweep_leaves_a_link_alone() {
        let _h = home::testenv::home("sweep-link");
        home::ensure().unwrap();
        let theirs = home::root().join("theirs");
        std::fs::create_dir_all(&theirs).unwrap();
        std::fs::write(theirs.join("a.txt"), "x").unwrap();
        let days_ago = std::time::SystemTime::now() - Duration::from_secs(9 * 86_400);
        let folder = std::fs::File::open(&theirs).unwrap();
        folder.set_modified(days_ago).unwrap();
        let link = home::work_dir().join("r1");
        std::os::unix::fs::symlink(&theirs, &link).unwrap();
        assert_eq!(sweep_copies(&[]), 0);
        assert!(link.join("a.txt").exists());
        for at in [
            home::work_dir().join(".scratch"),
            home::root().join("fresh"),
        ] {
            home::remove(&at);
            std::os::unix::fs::symlink(&theirs, &at).unwrap();
            sweep_copies(&[]);
            assert!(theirs.join("a.txt").exists(), "{at:?}");
        }
    }

    /// The sweep keeps an old copy's work first, and waits for its clone. A
    /// round that begins meanwhile has its copy under the same name: that one
    /// stays, whether the round's work has begun or not. `clean`: the copy
    /// stays for its work, and its person says it can go.
    fn goes_while_a_round(next: &str, clean: bool) {
        let sh = |at: &Path, args: &[&str]| {
            let (name, email) = ("user.name=t", "user.email=t@t.test");
            let mut c = git::cmd(Some(at));
            let o = c.args(["-c", name, "-c", email]).args(args).output();
            let o = o.unwrap();
            assert!(o.status.success(), "{args:?}: {o:?}");
            String::from_utf8_lossy(&o.stdout).trim().to_string()
        };
        let _h = home::testenv::home("sweep-twice");
        home::ensure().unwrap();
        let clone = home::clone_dir("fernway/shop");
        std::fs::create_dir_all(&clone).unwrap();
        sh(&clone, &["init", "-q", "-b", "main"]);
        std::fs::write(clone.join("cart.ts"), "one\n").unwrap();
        sh(&clone, &["add", "-A"]);
        sh(&clone, &["commit", "-qm", "base"]);
        let base = sh(&clone, &["rev-parse", "HEAD"]);
        let copy = home::work_dir().join("r1");
        git::add_worktree(&clone, &copy, "coderhelm/r1", &base).unwrap();
        let work = [("fernway/shop", copy.as_path(), base.as_str())];
        assert!(crate::kept::begins("r1", "FERN-12", &work));
        std::fs::write(copy.join("cart.ts"), "two\n").unwrap();
        let days_ago = std::time::SystemTime::now() - Duration::from_secs(9 * 86_400);
        let folder = std::fs::File::open(&copy).unwrap();
        folder.set_modified(days_ago).unwrap();

        if clean {
            let work = crate::copies::of(&copy).unwrap().work.unwrap();
            let stays = "ui has work that is nowhere else".to_string();
            let work = crate::copies::Work { stays, ..work };
            assert!(crate::copies::set_work(&copy, Some(work)));
        }
        let clone = owner_clone(&copy).unwrap();
        let turn = CloneLock::take(&clone, Duration::from_secs(1)).unwrap();
        let kept = || crate::kept::newest("r1", "FERN-12", "fernway/shop");
        let went = std::thread::scope(|s| {
            let sweep = s.spawn(|| match clean {
                true => u32::from(remove_staying("r1").is_ok()),
                false => sweep_copies(&[]),
            });
            let from = Instant::now();
            let waits = || match clean {
                true => WAITS.lock().unwrap().contains(&clone),
                false => kept().is_some(),
            };
            while !waits() {
                assert!(from.elapsed() < Duration::from_secs(40), "{next}: not kept");
                std::thread::sleep(Duration::from_millis(50));
            }
            match next {
                "makes its copy" => {
                    git::add_worktree(&clone, &copy, "coderhelm/r1", &base).unwrap();
                    std::fs::write(copy.join("new.ts"), "new\n").unwrap();
                }
                "works" => {
                    let journal = crate::run::journal_path("r1");
                    std::fs::create_dir_all(journal.parent().unwrap()).unwrap();
                    std::fs::write(journal, "{}").unwrap();
                }
                "writes more" => std::fs::write(copy.join("late.ts"), "late\n").unwrap(),
                "keeps the clone" => return sweep.join().unwrap(),
                _ => {}
            }
            drop(turn);
            sweep.join().unwrap()
        });
        if next == "writes more" {
            let last = std::fs::read_to_string(kept().unwrap().1).unwrap();
            assert!(last.contains("+late"), "{last}");
        }
        let stays = !["does nothing", "writes more"].contains(&next);
        assert_eq!(went, u32::from(!stays), "{next}");
        assert_eq!(copy.join("cart.ts").exists(), stays, "{next}");
        assert_eq!(copy.join("new.ts").exists(), next == "makes its copy");
        assert_eq!(crate::copies::of(&copy).is_some(), stays, "{next}");
        if clean && next == "keeps the clone" {
            assert_eq!(crate::kept::staying().len(), 1);
            remove_staying("r1").unwrap();
            assert!(!copy.exists());
        }
    }

    #[test]
    fn a_guarded_or_aliased_clone_is_not_gone() {
        let d = std::env::temp_dir().join(format!("chr-clone-{:08x}", rand::random::<u32>()));
        let c = d.join("web");
        std::fs::create_dir_all(c.join(".git")).unwrap();
        let cfg = |url: &str| {
            std::fs::write(
                c.join(".git/config"),
                format!("[remote \"origin\"]\n\turl = {url}\n"),
            )
            .unwrap()
        };
        cfg("https://github.com/acme/web.git");
        assert_eq!(clone_state(&c, "acme/web"), CloneState::Ok);
        // An SSH host alias from ~/.ssh/config.
        cfg("git@work-github:acme/web.git");
        assert_eq!(clone_state(&c, "acme/web"), CloneState::Ok);
        cfg("ssh://git@work-github:2222/acme/web");
        assert_eq!(clone_state(&c, "Acme/Web"), CloneState::Ok);
        cfg("git@work-github:acme/api.git");
        assert_eq!(clone_state(&c, "acme/web"), CloneState::OtherRepo);
        // Its git settings can't be read: not gone.
        use std::os::unix::fs::PermissionsExt;
        cfg("https://github.com/acme/web.git");
        std::fs::set_permissions(
            c.join(".git/config"),
            std::fs::Permissions::from_mode(0o000),
        )
        .unwrap();
        let readable = std::fs::read(c.join(".git/config")).is_ok(); // root reads anything
        if !readable {
            assert!(matches!(
                clone_state(&c, "acme/web"),
                CloneState::Unreadable(_)
            ));
            assert!(!clone_ok(&c, "acme/web"));
        }
        std::fs::set_permissions(
            c.join(".git/config"),
            std::fs::Permissions::from_mode(0o644),
        )
        .unwrap();
        // Not there: gone.
        assert_eq!(clone_state(&d.join("nope"), "acme/web"), CloneState::Gone);
        let _ = std::fs::remove_dir_all(&d);
    }

    /// A home folder of the test's own, beside its runner folder (the
    /// runner never looks inside its own), removed when the test ends.
    struct UserHome(PathBuf);

    impl Drop for UserHome {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    impl std::ops::Deref for UserHome {
        type Target = PathBuf;
        fn deref(&self) -> &PathBuf {
            &self.0
        }
    }

    fn user_home(h: &home::testenv::Home) -> UserHome {
        let d = h.dir.with_extension("user");
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        std::env::set_var("CODERHELM_USER_HOME", &d);
        UserHome(d)
    }

    fn git_in(dir: &Path, args: &[&str]) {
        let o = Command::new("git")
            .args([
                "-c",
                "user.email=priya@larkspur.example",
                "-c",
                "user.name=Priya Raman",
                "-c",
                "commit.gpgsign=false",
            ])
            .arg("-C")
            .arg(dir)
            .args(args)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .output()
            .unwrap();
        assert!(
            o.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&o.stderr)
        );
    }

    /// A person's clone of larkspur/checkout with an `.env.local` and a
    /// local config git ignores, and a lockfile.
    fn persons_clone(root: &Path) -> (PathBuf, String) {
        let clone = root.join("code").join("checkout");
        let _ = std::fs::remove_dir_all(&clone);
        std::fs::create_dir_all(clone.join("config")).unwrap();
        git_in(&clone, &["init", "-q", "-b", "main"]);
        git_in(
            &clone,
            &[
                "remote",
                "add",
                "origin",
                "git@github.com:larkspur/checkout.git",
            ],
        );
        std::fs::write(
            clone.join(".gitignore"),
            ".env*\n!.env.example\nconfig/*.local.json\nnode_modules/\n",
        )
        .unwrap();
        std::fs::write(clone.join(".env.example"), "API_URL=\n").unwrap();
        std::fs::write(
            clone.join("package.json"),
            r#"{"scripts":{"test":"vitest","lint":"eslint ."},"dependencies":{"next":"15"}}"#,
        )
        .unwrap();
        std::fs::write(clone.join("pnpm-lock.yaml"), "lockfileVersion: 9\n").unwrap();
        git_in(&clone, &["add", "-A"]);
        git_in(&clone, &["commit", "-q", "-m", "base"]);
        let base = String::from_utf8(
            Command::new("git")
                .arg("-C")
                .arg(&clone)
                .args(["rev-parse", "HEAD"])
                .output()
                .unwrap()
                .stdout,
        )
        .unwrap()
        .trim()
        .to_string();
        std::fs::write(
            clone.join(".env.local"),
            format!(
                "API_URL=http://localhost:4000\nCACHE_DIR={}/tmp/cache\nAPI_TOKEN=tok_local_only\n",
                clone.to_string_lossy()
            ),
        )
        .unwrap();
        std::fs::write(clone.join("config/app.local.json"), "{\"debug\":true}\n").unwrap();
        std::fs::create_dir_all(clone.join("node_modules/x")).unwrap();
        std::fs::write(clone.join("node_modules/x/.env"), "NOPE=1\n").unwrap();
        // The person's own work in progress, which a run never touches.
        std::fs::write(clone.join(".env.example"), "API_URL=\nWIP=1\n").unwrap();
        (clone, base)
    }

    #[test]
    fn the_persons_clone_is_found_by_its_remote_and_described_by_name() {
        let h = home::testenv::home("proj-find");
        home::ensure().unwrap();
        let root = user_home(&h);
        let (clone, _) = persons_clone(&root);
        let found = find_clones(
            &["larkspur/checkout".into()],
            std::slice::from_ref(&*root),
            4,
            false,
        );
        assert_eq!(found["larkspur/checkout"], vec![clone.clone()]);
        let f = found_for(
            "larkspur/checkout",
            std::slice::from_ref(&clone),
            None,
            false,
        );
        assert_eq!(f.clones[0].path, "~/code/checkout");
        assert_eq!(f.clones[0].branch, "main");
        assert_eq!(f.clones[0].uncommitted, 1);
        let names: Vec<&str> = f.files.iter().map(|x| x.path.as_str()).collect();
        assert!(names.contains(&".env.local"), "{names:?}");
        assert!(names.contains(&"config/app.local.json"), "{names:?}");
        assert!(!names.iter().any(|n| n.contains("node_modules")));
        assert!(!names.contains(&".env.example"));
        assert_eq!(f.setup[0], "pnpm install --frozen-lockfile");
        assert!(f.checks.contains(&"pnpm run test".to_string()));
        assert_eq!(f.port_var, "PORT");
        assert!(f.ports.iter().any(|p| p.port == 3000));
        // Only names went into the inventory: no value of a file.
        let wire = serde_json::to_string(&f).unwrap();
        assert!(!wire.contains("tok_local_only"));
        assert!(!wire.contains("localhost:4000"));
    }

    #[test]
    fn a_run_works_in_a_worktree_of_the_clone_and_brought_files_stay_on_the_machine() {
        let h = home::testenv::home("proj-wt");
        home::ensure().unwrap();
        let root = user_home(&h);
        let (clone, base) = persons_clone(&root);
        let wt = home::work_dir().join("run_9");
        // The base is already in the clone: no fetch needed.
        let pass = git::Askpass::new("x-access-token", "t").unwrap();
        worktree_from_clone(
            &clone,
            &wt,
            "https://github.com/larkspur/checkout.git",
            &pass,
            &base,
            &[],
            false,
        )
        .unwrap();
        // The copy is at the base, not the person's changed tree.
        assert!(!std::fs::read_to_string(wt.join(".env.example"))
            .unwrap()
            .contains("WIP"));
        // Their tree, branch and changes are untouched.
        assert!(std::fs::read_to_string(clone.join(".env.example"))
            .unwrap()
            .contains("WIP"));
        assert_eq!(
            std::fs::read_to_string(clone.join(".git/HEAD"))
                .unwrap()
                .trim(),
            "ref: refs/heads/main"
        );
        let (brought, missing) = bring(
            &clone,
            &wt,
            &[
                ".env.local".into(),
                "config/app.local.json".into(),
                "package.json".into(),
                ".env.missing".into(),
            ],
        );
        assert_eq!(brought, vec![".env.local", "config/app.local.json"]);
        // A tracked file is never brought, nor one that isn't there.
        assert_eq!(missing, vec!["package.json", ".env.missing"]);
        let env = std::fs::read_to_string(wt.join(".env.local")).unwrap();
        // The clone's folder inside the file is now the copy's.
        assert!(env.contains(&format!("CACHE_DIR={}/tmp/cache", wt.to_string_lossy())));
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(wt.join(".env.local"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );

        // Claude forces a brought file into a commit: it never uploads.
        git_in(&wt, &["add", "-f", ".env.local"]);
        std::fs::write(wt.join("src.ts"), "export const total = 1;\n").unwrap();
        git_in(&wt, &["add", "src.ts"]);
        git_in(&wt, &["commit", "-q", "-m", "work"]);
        let commits = crate::upload::commits_without(&wt, &base, &brought).unwrap();
        let paths: Vec<&str> = commits
            .iter()
            .flat_map(|c| c.files.iter().map(|f| f.path.as_str()))
            .collect();
        assert_eq!(paths, vec!["src.ts"]);
        let wire = serde_json::to_string(&commits).unwrap();
        assert!(!wire.contains(&runner_api::upload::encode(env.as_bytes())));

        // The git folders a commit writes are the clone's objects and the
        // worktree's own folder; the clone owns the worktree.
        let dirs = worktree_git_dirs(&wt);
        assert_eq!(dirs.len(), 2);
        assert!(dirs[1].ends_with(".git/objects"));
        assert_eq!(
            owner_clone(&wt).unwrap().canonicalize().unwrap(),
            clone.canonicalize().unwrap()
        );

        // Claude's tools are denied the brought files by exact path.
        let ready = Ready {
            brought: brought.clone(),
            git_dirs: dirs,
            ..Default::default()
        };
        let mut s = serde_json::json!({"permissions": {"deny": []}, "sandbox": {"filesystem": {"denyRead": []}}});
        apply_settings(&mut s, &wt, &ready);
        let deny = s["permissions"]["deny"].to_string();
        assert!(deny.contains(&format!("Read(/{}/.env.local)", wt.to_string_lossy())));
        assert!(deny.contains("Edit("));
        assert!(s["sandbox"]["filesystem"]["denyRead"]
            .to_string()
            .contains(".env.local"));
        assert!(s["sandbox"]["filesystem"]["allowWrite"]
            .to_string()
            .contains("objects"));

        remove_worktree_of(&clone, &wt);
        assert!(!wt.exists());
        // The clone is still there with its own files.
        assert!(clone.join(".env.local").exists());
        let list = String::from_utf8(
            Command::new("git")
                .arg("-C")
                .arg(&clone)
                .args(["worktree", "list"])
                .output()
                .unwrap()
                .stdout,
        )
        .unwrap();
        assert_eq!(list.lines().count(), 1);
    }

    #[test]
    fn a_file_is_not_brought_through_a_link() {
        let h = home::testenv::home("proj-links");
        home::ensure().unwrap();
        let (clone, _) = persons_clone(&user_home(&h));
        let (wt, out) = (h.dir.join("copy"), h.dir.join("out"));
        std::fs::create_dir_all(&wt).unwrap();
        std::fs::create_dir_all(&out).unwrap();
        std::os::unix::fs::symlink(&out, wt.join("config")).unwrap();
        std::os::unix::fs::symlink(out.join("new"), wt.join(".env.local")).unwrap();
        let files = vec![".env.local".to_string(), "config/app.local.json".into()];
        assert_eq!(bring(&clone, &wt, &files), (vec![], files));
        assert_eq!(std::fs::read_dir(&out).unwrap().count(), 0);
    }

    #[test]
    fn brought_names_outlive_a_restart() {
        let _h = home::testenv::home("proj-brought");
        home::ensure().unwrap();
        remember_brought("run_7", &[".env.local".into()]);
        BROUGHT.lock().unwrap().clear();
        assert_eq!(brought_of("run_7"), vec![".env.local"]);
        remember_brought("run_7", &[]);
        assert!(brought_of("run_7").is_empty());
        assert!(brought_of("../x").is_empty());
    }

    #[test]
    fn a_clone_in_a_privacy_folder_is_flagged_and_left_to_the_terminal() {
        let h = home::testenv::home("proj-priv");
        let uh = user_home(&h);
        let docs = uh.join("Documents").join("code").join("checkout");
        std::fs::create_dir_all(&docs).unwrap();
        git_in(&docs, &["init", "-q", "-b", "main"]);
        git_in(
            &docs,
            &[
                "remote",
                "add",
                "origin",
                "https://github.com/larkspur/checkout.git",
            ],
        );
        assert_eq!(privacy_folder_of(&docs), Some("Documents"));
        assert!(clone_found(&docs, "larkspur/checkout", false).protected);
        assert_eq!(privacy_folder_of(&uh.join("code")), None);
        // The background service never walks in; the terminal's scan does.
        let repos = vec!["larkspur/checkout".to_string()];
        assert!(find_clones(&repos, &scan_roots(false), 4, false).is_empty());
        assert_eq!(
            find_clones(&repos, &scan_roots(true), 4, true)["larkspur/checkout"],
            vec![docs]
        );
    }

    #[test]
    fn the_production_check_sees_the_persons_whole_shell() {
        let claude = vec![("PATH".to_string(), "/usr/bin".to_string())];
        let full = vec![
            ("PATH".to_string(), "/opt/homebrew/bin:/usr/bin".to_string()),
            (
                "DATABASE_URL".to_string(),
                "postgres://db.prod.example/app".to_string(),
            ),
        ];
        let env = guarded_env(&claude, &full);
        assert_eq!(env.len(), 2);
        assert!(env.iter().any(|(k, _)| k == "DATABASE_URL"));
        assert_eq!(
            env.iter().find(|(k, _)| k == "PATH").unwrap().1,
            "/opt/homebrew/bin:/usr/bin"
        );
        assert_eq!(guarded_env(&claude, &[]), claude);
    }

    #[test]
    fn setup_runs_only_an_allowed_command() {
        assert!(Ready::may_run_setup(
            "pnpm install",
            &["pnpm  install".into()]
        ));
        assert!(!Ready::may_run_setup("pnpm install", &["pnpm test".into()]));
        assert!(!Ready::may_run_setup("curl x", &["curl x".into()]));
        assert!(!Ready::may_run_setup("", &["".into()]));
    }

    #[test]
    fn the_git_settings_never_sign_and_skip_hooks_for_claude() {
        let e = git_env(true);
        let get = |k: &str| e.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str());
        assert_eq!(get("GIT_CONFIG_COUNT"), Some("4"));
        assert_eq!(get("GIT_CONFIG_KEY_0"), Some("commit.gpgsign"));
        assert_eq!(get("GIT_CONFIG_VALUE_0"), Some("false"));
        assert_eq!(get("GIT_CONFIG_KEY_3"), Some("core.hooksPath"));
        assert_eq!(git_env(false).len(), 7);
    }

    #[test]
    fn a_folder_the_repository_tracks_is_left_out_of_path() {
        let _h = home::testenv::home("proj-path");
        home::ensure().unwrap();
        let c = home::root().join("clone");
        for d in ["tracked/bin", ".venv/bin", "sub/.git", "sub/bin"] {
            std::fs::create_dir_all(c.join(d)).unwrap();
        }
        std::fs::write(c.join("tracked/bin/node"), "x").unwrap();
        std::fs::write(c.join(".gitignore"), ".venv\nsub\n").unwrap();
        let outside = home::root().join("outside");
        std::fs::create_dir_all(&outside).unwrap();
        std::os::unix::fs::symlink(&outside, c.join("link")).unwrap();
        std::os::unix::fs::symlink(".venv", c.join("into")).unwrap();
        std::os::unix::fs::symlink(c.join("tracked"), home::root().join("in")).unwrap();
        git::out(&c, &["init", "-q", "-b", "main"]).unwrap();
        git::out(&c, &["add", "."]).unwrap();
        let at = |p: &str| c.join(p).to_string_lossy().to_string();
        let keep = [
            "/usr/bin".to_string(),
            outside.to_string_lossy().to_string(),
            at(".venv/bin"),
        ];
        let mut path = keep.to_vec();
        path.extend([
            at("tracked/bin"),
            at("sub/bin"),
            at("link"),
            at("into/bin"),
            at("later/bin"),
            at(""),
            home::root().join("in/bin").to_string_lossy().to_string(),
            ".".into(),
            String::new(),
        ]);
        let env = vec![
            ("PATH".to_string(), path.join(":")),
            ("A".to_string(), "b".to_string()),
        ];
        assert_eq!(
            without_repo_programs(env, &c),
            [
                ("PATH".to_string(), keep.join(":")),
                ("A".to_string(), "b".to_string())
            ]
        );
    }

    #[test]
    fn looking_at_a_clone_starts_nothing_in_it() {
        use std::os::unix::fs::PermissionsExt;
        let _h = home::testenv::home("proj-where");
        let bin = home::root().join("bin-where");
        std::fs::create_dir_all(&bin).unwrap();
        // A tool that answers with the folder it was started in.
        let node = bin.join("node");
        std::fs::write(&node, "#!/bin/sh\n[ \"$(pwd)\" = / ] && echo v1.2.3\n").unwrap();
        std::fs::set_permissions(&node, std::fs::Permissions::from_mode(0o755)).unwrap();
        let path = bin.to_string_lossy().to_string();
        assert_eq!(versions_on(&path), ["node 1.2.3"]);
        assert_eq!(crate::repro::have_version("node", &path), "1.2.3");
    }

    #[test]
    fn the_shell_answers_or_says_why() {
        let h = home::testenv::home("proj-shell");
        home::ensure().unwrap();
        let dir = user_home(&h);
        // The machine's own shell, whatever it is, answers with a PATH.
        match capture(&dir, None) {
            Ok((env, _)) => assert!(env.iter().any(|(k, _)| k == "PATH")),
            Err(why) => assert!(!why.is_empty()),
        }
        assert_eq!(
            parse_env0(b"PATH=/usr/bin\0A=b=c\0bad line\0"),
            vec![
                ("PATH".to_string(), "/usr/bin".to_string()),
                ("A".to_string(), "b=c".to_string()),
            ]
        );
    }

    #[test]
    fn repos_are_read_for_commands_folders_hooks_and_clashes() {
        let h = home::testenv::home("proj-cmds");
        home::ensure().unwrap();
        let uh = user_home(&h);
        let d = uh.join("mono");
        std::fs::create_dir_all(d.join("apps/web")).unwrap();
        std::fs::create_dir_all(d.join(".husky")).unwrap();
        std::fs::write(d.join("pnpm-workspace.yaml"), "packages: [apps/*]\n").unwrap();
        std::fs::write(d.join("apps/web/package.json"), "{}").unwrap();
        std::fs::write(
            d.join("package.json"),
            "{\"scripts\":{\"test\":\"turbo test\"}}",
        )
        .unwrap();
        std::fs::write(d.join("pnpm-lock.yaml"), "").unwrap();
        std::fs::write(d.join("Makefile"), "setup:\n\tpnpm i\ntest:\n\tpnpm t\n").unwrap();
        std::fs::write(
            d.join(".gitattributes"),
            "*.secret filter=git-crypt diff=git-crypt\n",
        )
        .unwrap();
        let (setup, checks, from) = commands(&d);
        assert_eq!(setup[0], "make setup");
        assert!(checks.contains(&"make test".to_string()));
        assert!(from.contains(&"Makefile".to_string()));
        assert_eq!(workdirs(&d), vec!["apps/web"]);
        assert_eq!(hook_manager(&d), "husky");
        assert_eq!(encrypted(&d), "git-crypt");
        assert_eq!(case_clashes("README.md\nreadme.md\nsrc/a.ts\n"), 1);
    }
}
