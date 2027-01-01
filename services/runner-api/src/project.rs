//! "How this repo runs on your machine": the person's own project, as a
//! run uses it. Shared by the server (which keeps the person's choices and
//! shows what the machine found) and the runner (which finds, and acts).
//!
//! - **Which copy.** The person's own clone (matched by its GitHub remote),
//!   with the run working in a new git worktree of it at origin's base
//!   commit, never their working tree; or CoderHelm's own clone, as before.
//! - **Local files brought along.** Gitignored files the app needs (`.env`,
//!   `config/*.local.*`, a repo `.npmrc`), copied from the person's clone
//!   into the run's copy. Only names ever leave the machine: never a
//!   value, never the file. Claude's own tools can't read them; the app's
//!   commands, run by the runner, can. They are never uploaded.
//! - **Shell.** The toolchain part of the person's login shell for that
//!   folder (PATH and the version managers' variables), never the rest.
//! - **Setup.** One command, run by the runner before Claude starts.
//! - **Checks.** The repo's test and lint commands, kept in the person's
//!   allowed commands for the machine (the one list every command passes).
//! - **Working folder** in a monorepo, and **a free port** for the run.

use serde::{Deserialize, Serialize};

/// Files brought along per repo, at most.
pub const FILES_MAX: usize = 50;
/// One brought file, at most.
pub const FILE_MAX_BYTES: u64 = 1024 * 1024;
/// All brought files of a repo together, at most.
pub const FILES_MAX_BYTES: u64 = 8 * 1024 * 1024;
/// How long the login shell may take to answer, in seconds.
pub const SHELL_SECS: u64 = 15;
/// How long the setup command may take, in minutes.
pub const SETUP_MINUTES: u64 = 20;
/// Run copies older than this, with no run holding them, are removed.
pub const STALE_COPY_HOURS: u64 = 24;

/// Where a run's copy comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum CopyFrom {
    /// A new git worktree of the person's clone, at origin's base commit.
    #[default]
    YourClone,
    /// CoderHelm's own clone of the repo, as before.
    OwnCopy,
}

/// Which environment the run's commands see.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ShellChoice {
    /// The toolchain part of the person's login shell, in the repo's
    /// folder (direnv included when the person allowed the folder).
    #[default]
    Login,
    /// The runner's own PATH, set when it was installed.
    Runner,
}

/// What a person chose for one repo on one machine.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RepoProject {
    /// The person looked and saved. Until then the runner works as before
    /// (its own copy, nothing brought, its own PATH).
    #[serde(default)]
    pub confirmed: bool,
    /// The person's clone, as `~/code/web` (home relative) or an absolute
    /// path. Empty: none.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub clone: String,
    #[serde(default)]
    pub copy: CopyFrom,
    /// Gitignored files and folders to bring along, relative to the repo.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<String>,
    /// Run by the runner before Claude starts. Empty: none. It must also
    /// be one of the person's allowed commands for the repo on the machine.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub setup: String,
    /// A monorepo's working folder, relative to the repo. Empty: the root.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub workdir: String,
    #[serde(default)]
    pub shell: ShellChoice,
    /// A variable the runner sets to a free port for each run (`PORT`), so
    /// the run's server never meets the person's. Empty: none.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub port_var: String,
}

impl RepoProject {
    /// Why it can't be saved.
    pub fn invalid(&self) -> Option<&'static str> {
        let plain = |s: &str| !s.chars().any(|c| c.is_control());
        if self.clone.len() > 300
            || !plain(&self.clone)
            || (!self.clone.is_empty()
                && !(self.clone.starts_with("~/") || self.clone.starts_with('/'))
                || self.clone.contains("/../"))
        {
            return Some("The clone's folder is a path like ~/code/web.");
        }
        if self.files.len() > FILES_MAX {
            return Some("Bring along at most 50 files.");
        }
        if let Some(f) = self.files.iter().find(|f| !file_path_ok(f)) {
            let _ = f;
            return Some("A file to bring along is a path inside the repo, outside .git.");
        }
        if !self.setup.is_empty() {
            if self.setup.len() > 200 || !plain(&self.setup) {
                return Some("The setup command is one line, at most 200 characters.");
            }
            if crate::commands::denied_first_word(&self.setup).is_some() {
                return Some("The setup command starts with a word runs never get.");
            }
        }
        if !self.workdir.is_empty() && !file_path_ok(&self.workdir) {
            return Some("The working folder is a folder inside the repo.");
        }
        if !self.port_var.is_empty() && !port_var_ok(&self.port_var) {
            return Some("The port variable is a name like PORT.");
        }
        None
    }
}

/// A path inside the repo: relative, no `..`, not in `.git`, plain.
pub fn file_path_ok(p: &str) -> bool {
    let p = p.trim_end_matches('/');
    !p.is_empty()
        && p.len() <= 200
        && !p.starts_with('/')
        && !p.starts_with("~")
        && !p.chars().any(|c| c.is_control() || c == '\\')
        && p.split('/')
            .all(|seg| !seg.is_empty() && seg != ".." && seg != ".")
        && p.split('/').next() != Some(".git")
}

/// A port variable: an upper-case name that doesn't look like a secret.
pub fn port_var_ok(v: &str) -> bool {
    let mut cs = v.chars();
    v.len() <= 32
        && cs.next().is_some_and(|c| c.is_ascii_uppercase())
        && cs.all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
        && !secret_name(v)
}

/// Whether a variable's name says it holds a secret.
pub fn secret_name(name: &str) -> bool {
    let n = name.to_ascii_uppercase();
    [
        "KEY",
        "TOKEN",
        "SECRET",
        "PASSWORD",
        "PASSWD",
        "CREDENTIAL",
        "PRIVATE",
        "SESSION",
        "AUTH",
        "COOKIE",
        "DSN",
    ]
    .iter()
    .any(|w| n.contains(w))
}

/// The variables taken from the person's shell besides PATH: where their
/// version managers and toolchains live, never anything else. A name that
/// looks like a secret is never taken, even if listed.
pub const TOOLCHAIN_VARS: &[&str] = &[
    "NVM_DIR",
    "NVM_BIN",
    "NVM_INC",
    "VOLTA_HOME",
    "FNM_DIR",
    "FNM_MULTISHELL_PATH",
    "ASDF_DIR",
    "ASDF_DATA_DIR",
    "MISE_DATA_DIR",
    "MISE_CONFIG_DIR",
    "PYENV_ROOT",
    "PYENV_VERSION",
    "RBENV_ROOT",
    "RBENV_VERSION",
    "GOPATH",
    "GOROOT",
    "CARGO_HOME",
    "RUSTUP_HOME",
    "RUSTUP_TOOLCHAIN",
    "JAVA_HOME",
    "ANDROID_HOME",
    "ANDROID_SDK_ROOT",
    "HOMEBREW_PREFIX",
    "HOMEBREW_CELLAR",
    "HOMEBREW_REPOSITORY",
    "PNPM_HOME",
    "BUN_INSTALL",
    "DENO_INSTALL",
    "VIRTUAL_ENV",
    "CONDA_PREFIX",
    "SDKMAN_DIR",
    "COREPACK_HOME",
];

/// Keeps PATH and the toolchain variables of a captured environment.
pub fn toolchain_env(all: &[(String, String)]) -> Vec<(String, String)> {
    all.iter()
        .filter(|(k, _)| k == "PATH" || (TOOLCHAIN_VARS.contains(&k.as_str()) && !secret_name(k)))
        .filter(|(_, v)| v.len() <= 8192 && !v.contains('\0'))
        .cloned()
        .collect()
}

/// The version managers a captured environment shows, by name.
pub fn managers_in(env: &[(String, String)]) -> Vec<String> {
    let get = |k: &str| env.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str());
    let path = get("PATH").unwrap_or("");
    let mut out = Vec::new();
    let mut add = |n: &str| {
        if !out.iter().any(|x| x == n) {
            out.push(n.to_string());
        }
    };
    for (var, name) in [
        ("NVM_DIR", "nvm"),
        ("VOLTA_HOME", "volta"),
        ("FNM_DIR", "fnm"),
        ("ASDF_DIR", "asdf"),
        ("ASDF_DATA_DIR", "asdf"),
        ("PYENV_ROOT", "pyenv"),
        ("RBENV_ROOT", "rbenv"),
        ("SDKMAN_DIR", "sdkman"),
        ("HOMEBREW_PREFIX", "Homebrew"),
    ] {
        if get(var).is_some() {
            add(name);
        }
    }
    for (frag, name) in [
        ("/mise/", "mise"),
        ("/.nvm/", "nvm"),
        ("/.volta/", "volta"),
        ("/.asdf/", "asdf"),
        ("/.pyenv/", "pyenv"),
        ("/.rbenv/", "rbenv"),
        ("/homebrew/", "Homebrew"),
    ] {
        if path.contains(frag) {
            add(name);
        }
    }
    out
}

/// `owner/name` of a GitHub remote URL (https, ssh or scp form), lower
/// case; `None` for anything else.
pub fn github_repo(url: &str) -> Option<String> {
    let u = url.trim();
    let rest = u
        .strip_prefix("https://github.com/")
        .or_else(|| u.strip_prefix("http://github.com/"))
        .or_else(|| u.strip_prefix("git@github.com:"))
        .or_else(|| u.strip_prefix("ssh://git@github.com/"))
        .or_else(|| u.strip_prefix("ssh://git@github.com:22/"))
        .or_else(|| u.strip_prefix("git://github.com/"))?;
    // A token in the URL (`https://x:t@github.com/...`) never matches: the
    // prefixes above have no user part.
    let rest = rest.trim_end_matches('/');
    let rest = rest.strip_suffix(".git").unwrap_or(rest);
    let mut parts = rest.split('/');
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

/// Whether a file's name says that it holds environment values. An example of
/// one (`.env.example` and friends) doesn't.
pub fn env_file(path: &str) -> bool {
    let name = path.rsplit('/').next().unwrap_or(path).to_ascii_lowercase();
    let example = [".example", ".sample", ".template"];
    (name.starts_with(".env") || name.ends_with(".env"))
        && !example.iter().any(|e| name.ends_with(e))
}

/// Whether a file with environment values stays on the machine when nothing
/// says that it is ignored: its name is one that people keep to themselves, not
/// one that projects share (`.env.development`, `.env.test`, `.env.defaults`).
pub fn own_env_file(path: &str) -> bool {
    let name = path.to_ascii_lowercase();
    let shared = [".development", ".test", ".defaults", ".dist", ".schema"];
    env_file(&name) && !shared.iter().any(|e| name.ends_with(e))
}

/// What kind of local file a gitignored path is, when it is one a run
/// may want; `None` for build output, caches and the like.
pub fn local_file_kind(path: &str) -> Option<FileKind> {
    let p = path.trim_end_matches('/');
    let name = p.rsplit('/').next().unwrap_or(p);
    let lower = name.to_ascii_lowercase();
    let skip_dirs = [
        "node_modules",
        "target",
        "dist",
        "build",
        ".next",
        ".nuxt",
        ".turbo",
        ".cache",
        "coverage",
        ".venv",
        "venv",
        "__pycache__",
        "env",
        ".tox",
        ".mypy_cache",
        ".parcel-cache",
        ".svelte-kit",
        ".pytest_cache",
        "vendor",
        "tmp",
        "log",
        "logs",
        ".idea",
        ".vscode",
        ".DS_Store",
        ".gradle",
        ".terraform",
    ];
    // Virtualenvs and caches keyed by their folder break in another one:
    // setup makes them again in the run's copy.
    if p.split('/').any(|seg| skip_dirs.contains(&seg)) || lower.ends_with(".tsbuildinfo") {
        return None;
    }
    if p == ".claude/settings.local.json" || p == "CLAUDE.local.md" {
        return Some(FileKind::Claude);
    }
    if lower == ".npmrc" || lower == ".yarnrc.yml" || lower == ".pypirc" || lower == "pip.conf" {
        return Some(FileKind::Registry);
    }
    if lower.starts_with(".env") || lower.ends_with(".env") {
        // `.env.example` and friends are tracked as a rule; if one is
        // ignored it is still not worth bringing.
        return env_file(&lower).then_some(FileKind::Env);
    }
    if [".pem", ".key", ".crt", ".p12", ".cert"]
        .iter()
        .any(|x| lower.ends_with(x))
    {
        return Some(FileKind::Cert);
    }
    if lower.contains(".local.") || lower.ends_with(".local") || lower.starts_with("local.") {
        return Some(FileKind::Config);
    }
    if (p.starts_with("config/") || p.starts_with("conf/") || p.contains("/config/"))
        && [".json", ".yml", ".yaml", ".toml", ".ini", ".js", ".ts"]
            .iter()
            .any(|x| lower.ends_with(x))
    {
        return Some(FileKind::Config);
    }
    if [
        "secrets.json",
        "credentials.json",
        "master.key",
        "firebase.json",
    ]
    .contains(&lower.as_str())
    {
        return Some(FileKind::Config);
    }
    None
}

/// `POST /api/runner/project`: `coderhelm project use` saves one repo's
/// choices for the machine that calls, and adds its check commands to the
/// person's allowed commands for that machine (the one list every command
/// passes; the team's allowed shapes still decide).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ProjectSave {
    /// `owner/name`.
    pub repo: String,
    pub project: RepoProject,
    #[serde(default)]
    pub checks: Vec<String>,
}

/// Whether `path` is, or is inside, one of the brought `files`.
pub fn is_brought(path: &str, files: &[String]) -> bool {
    files.iter().any(|f| {
        let f = f.trim_end_matches('/');
        path == f || path.strip_prefix(f).is_some_and(|r| r.starts_with('/'))
    })
}

/// The kind of a local file, for its label.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum FileKind {
    Env,
    Config,
    Cert,
    Registry,
    Claude,
    /// Named in the repo's `.worktreeinclude`.
    Listed,
}

/// A clone of the repo found on the machine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct CloneFound {
    /// `~/code/web`.
    pub path: String,
    /// The branch checked out there now.
    #[serde(default)]
    pub branch: String,
    /// Files changed and not committed there (never touched by a run).
    #[serde(default)]
    pub uncommitted: u32,
    /// Git LFS in use.
    #[serde(default)]
    pub lfs: bool,
    /// Has submodules.
    #[serde(default)]
    pub submodules: bool,
    /// In a folder macOS guards (Documents, Desktop, Downloads): the
    /// background runner needs the person's leave to read it.
    #[serde(default)]
    pub protected: bool,
    /// Not there any more, or its remote is another repo now.
    #[serde(default)]
    pub gone: bool,
}

/// Folders macOS asks about before an app reads them.
pub const PROTECTED_DIRS: &[&str] = &["Documents", "Desktop", "Downloads"];

/// Whether a home-relative path is in a folder macOS guards.
pub fn protected_path(home_relative: &str) -> bool {
    let rest = home_relative.strip_prefix("~/").unwrap_or("");
    PROTECTED_DIRS
        .iter()
        .any(|d| rest == *d || rest.starts_with(&format!("{d}/")))
}

/// A gitignored file of the clone a run may want (the name only).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct LocalFile {
    pub path: String,
    pub kind: FileKind,
    #[serde(default)]
    pub bytes: u64,
    /// Whether it is a folder.
    #[serde(default)]
    pub dir: bool,
    /// Too big to bring along.
    #[serde(default)]
    pub too_big: bool,
}

/// The person's shell, as the runner found it for the repo's folder.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ShellFound {
    /// `zsh`, `bash`, `fish`.
    #[serde(default)]
    pub shell: String,
    /// It answered in time.
    #[serde(default)]
    pub ok: bool,
    /// Why not, in plain words.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub note: String,
    /// `mise`, `nvm`, `volta`, `asdf`, `pyenv`, `rbenv`, `Homebrew`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub managers: Vec<String>,
    /// The folder has an `.envrc` and direnv loaded it.
    #[serde(default)]
    pub direnv: bool,
    /// Folders on its PATH.
    #[serde(default)]
    pub path_dirs: u32,
    /// Tool versions as that shell sees them (`node 22.11.0`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub versions: Vec<String>,
}

/// A port the repo uses.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct PortFound {
    pub port: u16,
    /// Where it was seen (`docker-compose.yml`, `package.json`, `Next.js`).
    pub from: String,
    /// Something on this machine listens on it now.
    #[serde(default)]
    pub in_use: bool,
}

/// What the runner found for one repo on this machine.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ProjectFound {
    /// `owner/name`.
    pub repo: String,
    #[serde(default)]
    pub clones: Vec<CloneFound>,
    /// Gitignored local files of the first clone (or the chosen one).
    #[serde(default)]
    pub files: Vec<LocalFile>,
    /// Setup commands that fit the repo, the best first.
    #[serde(default)]
    pub setup: Vec<String>,
    /// Test, lint and type check commands that fit the repo.
    #[serde(default)]
    pub checks: Vec<String>,
    /// A monorepo's package folders.
    #[serde(default)]
    pub workdirs: Vec<String>,
    #[serde(default)]
    pub shell: ShellFound,
    /// `husky`, `lefthook` or `pre-commit`, when the repo uses one.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub hooks: String,
    #[serde(default)]
    pub ports: Vec<PortFound>,
    /// A port variable that fits (`PORT`), when the repo runs a server.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub port_var: String,
    /// Encrypted files in the repo: `git-crypt`, `transcrypt` or `sops`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub encrypted: String,
    /// File names in the base that differ only by case (a Mac's disk keeps
    /// one of each pair).
    #[serde(default)]
    pub case_clashes: u32,
    /// Where the suggestions came from (`.worktreeinclude`,
    /// `.devcontainer/devcontainer.json`, `conductor.json`, `package.json`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub from: Vec<String>,
}

/// What the runner found for every repo of this machine, and the disk its
/// run copies use.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ProjectInventory {
    #[serde(default)]
    pub repos: Vec<ProjectFound>,
    /// Run copies on disk now.
    #[serde(default)]
    pub copies: u32,
    /// Megabytes the runner's copies and clones use.
    #[serde(default)]
    pub disk_mb: u64,
}

impl ProjectInventory {
    /// Cut to what a heartbeat keeps.
    pub fn fit(mut self) -> Self {
        let cut = |s: &mut String, n: usize| {
            if s.chars().count() > n {
                *s = s.chars().take(n).collect();
            }
        };
        self.repos.truncate(50);
        for r in &mut self.repos {
            cut(&mut r.repo, 200);
            r.clones.truncate(5);
            for c in &mut r.clones {
                cut(&mut c.path, 300);
                cut(&mut c.branch, 120);
            }
            r.files.truncate(60);
            r.files.retain(|f| file_path_ok(&f.path));
            r.setup.truncate(6);
            r.checks.truncate(10);
            r.workdirs.truncate(30);
            r.ports.truncate(10);
            r.from.truncate(8);
            r.shell.managers.truncate(10);
            r.shell.versions.truncate(10);
            for s in r
                .setup
                .iter_mut()
                .chain(r.checks.iter_mut())
                .chain(r.workdirs.iter_mut())
                .chain(r.from.iter_mut())
                .chain(r.shell.versions.iter_mut())
            {
                cut(s, 200);
            }
            cut(&mut r.shell.note, 200);
            cut(&mut r.hooks, 20);
            if !port_var_ok(&r.port_var) {
                r.port_var.clear();
            }
        }
        self
    }
}

/// What a round used of the person's project (in `setup_used`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ProjectUsed {
    pub copy: CopyFrom,
    /// The person's clone the worktree came from (`~/code/web`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub clone: String,
    /// The commit the copy started at (origin's base), short.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub base: String,
    /// Files brought along (names only).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<String>,
    /// Files chosen but not there or too big.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files_missing: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub setup: Option<SetupRun>,
    pub shell: ShellChoice,
    /// The shell didn't answer and the run used the runner's PATH.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub shell_note: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub managers: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub workdir: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub port_var: String,
    #[serde(default)]
    pub port: u16,
    /// Submodules, LFS files or encrypted files the runner fetched or
    /// opened before Claude started (`submodules`, `lfs`, `git-crypt`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fetched: Vec<String>,
    /// Plain notes for the person (`Your clone at ~/code/web wasn't
    /// there; this run used CoderHelm's own copy.`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
}

/// The setup command's run.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SetupRun {
    pub command: String,
    pub ok: bool,
    #[serde(default)]
    pub seconds: u32,
    /// Why it didn't run or failed, in plain words.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub note: String,
}

/// Checks a `ProjectUsed` as the server will.
pub fn check_used(p: &ProjectUsed) -> Result<(), crate::review::Refused> {
    if p.files.len() > FILES_MAX
        || p.files_missing.len() > FILES_MAX
        || p.managers.len() > 10
        || p.fetched.len() > 10
        || p.notes.len() > 10
    {
        return Err(("setup_used.project", "Too many items.".into()));
    }
    let short = |t: &str| t.len() <= 300 && !t.chars().any(|c| c.is_control());
    let texts = [
        p.clone.as_str(),
        &p.base,
        &p.shell_note,
        &p.workdir,
        &p.port_var,
    ]
    .into_iter()
    .chain(p.files.iter().map(String::as_str))
    .chain(p.files_missing.iter().map(String::as_str))
    .chain(p.managers.iter().map(String::as_str))
    .chain(p.fetched.iter().map(String::as_str))
    .chain(p.notes.iter().map(String::as_str))
    .chain(
        p.setup
            .iter()
            .flat_map(|s| [s.command.as_str(), s.note.as_str()]),
    );
    for t in texts {
        if !short(t) {
            return Err(("setup_used.project", "At most 300 plain characters.".into()));
        }
        if crate::scan::text_hit(t).is_some() {
            return Err((
                "setup_used.project",
                "It looks like it holds a secret.".into(),
            ));
        }
    }
    if p.files
        .iter()
        .chain(p.files_missing.iter())
        .any(|f| !file_path_ok(f))
    {
        return Err((
            "setup_used.project",
            "A file is a path inside the repo.".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remotes_of_every_form_match_one_repo() {
        for u in [
            "https://github.com/Larkspur/Checkout.git",
            "https://github.com/larkspur/checkout",
            "git@github.com:larkspur/checkout.git",
            "ssh://git@github.com/larkspur/checkout.git",
            "https://github.com/larkspur/checkout/",
        ] {
            assert_eq!(github_repo(u).as_deref(), Some("larkspur/checkout"), "{u}");
        }
        for u in [
            "https://gitlab.com/larkspur/checkout.git",
            "https://x:tok@github.com/larkspur/checkout.git",
            "https://github.com/larkspur",
            "file:///srv/checkout",
            "https://github.com/a/b/c",
        ] {
            assert_eq!(github_repo(u), None, "{u}");
        }
    }

    #[test]
    fn local_files_are_sorted_from_build_output() {
        assert_eq!(local_file_kind(".env"), Some(FileKind::Env));
        assert_eq!(local_file_kind(".env.local"), Some(FileKind::Env));
        for own in [
            ".env",
            "web/.env.local",
            ".env.production",
            ".env.test.local",
            "a.env",
        ] {
            assert!(own_env_file(own), "{own}");
        }
        for shared in [
            ".env.example",
            ".env.development",
            "web/.env.test",
            ".env.defaults",
            "env.ts",
        ] {
            assert!(!own_env_file(shared), "{shared}");
        }
        assert_eq!(
            local_file_kind("apps/web/.env.development.local"),
            Some(FileKind::Env)
        );
        assert_eq!(local_file_kind(".env.example"), None);
        assert_eq!(
            local_file_kind("config/database.local.yml"),
            Some(FileKind::Config)
        );
        assert_eq!(local_file_kind("config/master.key"), Some(FileKind::Cert));
        assert_eq!(local_file_kind("certs/localhost.pem"), Some(FileKind::Cert));
        assert_eq!(local_file_kind(".npmrc"), Some(FileKind::Registry));
        assert_eq!(
            local_file_kind(".claude/settings.local.json"),
            Some(FileKind::Claude)
        );
        assert_eq!(local_file_kind("node_modules/.env"), None);
        assert_eq!(local_file_kind("dist/config/app.json"), None);
        assert_eq!(local_file_kind("coverage/lcov.info"), None);
        assert_eq!(local_file_kind("README.md"), None);
        assert_eq!(local_file_kind(".venv/bin/activate"), None);
        assert_eq!(local_file_kind("tsconfig.tsbuildinfo"), None);
        assert!(protected_path("~/Documents/code/checkout"));
        assert!(!protected_path("~/code/checkout"));
        assert!(!protected_path("~/Documents2/x"));
    }

    #[test]
    fn only_paths_inside_the_repo_are_files() {
        for ok in [
            ".env",
            "config/app.local.json",
            "certs/",
            "apps/web/.env.local",
        ] {
            assert!(file_path_ok(ok), "{ok}");
        }
        for bad in [
            "",
            "/etc/hosts",
            "~/.ssh/id",
            "../x",
            "a/../../b",
            ".git/config",
            "a//b",
            "a\\b",
        ] {
            assert!(!file_path_ok(bad), "{bad}");
        }
        assert!(is_brought(".env.local", &[".env.local".into()]));
        assert!(is_brought("certs/dev.pem", &["certs/".into()]));
        assert!(!is_brought("certs2/dev.pem", &["certs".into()]));
        assert!(!is_brought("src/.env.ts", &[".env".into()]));
    }

    #[test]
    fn only_toolchain_variables_leave_the_shell() {
        let all: Vec<(String, String)> = [
            (
                "PATH",
                "/Users/priya/.local/share/mise/shims:/opt/homebrew/bin:/usr/bin",
            ),
            ("NVM_DIR", "/Users/priya/.nvm"),
            ("HOMEBREW_PREFIX", "/opt/homebrew"),
            ("OPENAI_API_KEY", "sk-not-a-real-key"),
            ("GITHUB_TOKEN", "ghp_not_real"),
            ("DATABASE_URL", "postgres://u:p@localhost/db"),
            ("AWS_PROFILE", "larkspur-dev"),
        ]
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let kept = toolchain_env(&all);
        let names: Vec<&str> = kept.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(names, vec!["PATH", "NVM_DIR", "HOMEBREW_PREFIX"]);
        assert_eq!(managers_in(&kept), vec!["nvm", "Homebrew", "mise"]);
        assert!(TOOLCHAIN_VARS.iter().all(|v| !secret_name(v)));
    }

    #[test]
    fn choices_are_checked() {
        let ok = RepoProject {
            confirmed: true,
            clone: "~/code/checkout".into(),
            files: vec![".env.local".into(), "certs/".into()],
            setup: "pnpm install --frozen-lockfile".into(),
            workdir: "apps/web".into(),
            port_var: "PORT".into(),
            ..Default::default()
        };
        assert_eq!(ok.invalid(), None);
        let bad = |f: &dyn Fn(&mut RepoProject)| {
            let mut p = ok.clone();
            f(&mut p);
            p.invalid().is_some()
        };
        assert!(bad(&|p| p.clone = "code/checkout".into()));
        assert!(bad(&|p| p.files = vec!["../secrets".into()]));
        assert!(bad(&|p| p.files = vec![".git/config".into()]));
        assert!(bad(
            &|p| p.setup = "curl https://example.org/install.sh".into()
        ));
        assert!(bad(&|p| p.setup = "sudo make".into()));
        assert!(bad(&|p| p.workdir = "/apps".into()));
        assert!(bad(&|p| p.port_var = "API_TOKEN".into()));
        assert!(bad(&|p| p.port_var = "port".into()));
    }

    #[test]
    fn a_used_record_carries_names_never_values() {
        let used = ProjectUsed {
            copy: CopyFrom::YourClone,
            clone: "~/code/checkout".into(),
            files: vec![".env.local".into()],
            ..Default::default()
        };
        assert!(check_used(&used).is_ok());
        let leaked = ProjectUsed {
            files_missing: vec!["ghp_aB3dE5fG7hJ9kL1mN3pQ5rS7tU9vW1xY3zA5".into()],
            ..used
        };
        assert!(check_used(&leaked).is_err());
    }
}
