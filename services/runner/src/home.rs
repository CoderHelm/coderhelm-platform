//! Where the runner keeps its state: `~/.coderhelm` (mode 0700), or the
//! folder `CODERHELM_HOME` names (tests).
//!
//! ```text
//! ~/.coderhelm/
//!   config.json        server, proxy, CA, device, repos, paused (no secrets)
//!   claude/            the CoderHelm Claude config folder (CLAUDE_CONFIG_DIR)
//!   repos/<o>/<r>/     CoderHelm-managed clones
//!   work/<run>/        one worktree per run
//!   run/<run>/         the run's profile, MCP config and socket
//!   state/runs/<run>   the run's journal and encrypted progress buffer
//!   logs/              structured logs, 7 days, 10 MB
//!   reports/<id>/      problem reports, shown before sending
//!   bin/               the previous runner binary, for one rollback
//! ```

use std::fs;
use std::io;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

/// The hosted CoderHelm API.
pub const DEFAULT_SERVER: &str = "https://api.coderhelm.com";

/// The runner's root folder.
pub fn root() -> PathBuf {
    if let Some(h) = std::env::var_os("CODERHELM_HOME") {
        return PathBuf::from(h);
    }
    user_home().join(".coderhelm")
}

/// The OS user's home folder.
pub fn user_home() -> PathBuf {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/"))
}

pub fn config_file() -> PathBuf {
    root().join("config.json")
}
pub fn claude_dir() -> PathBuf {
    root().join("claude")
}
pub fn repos_dir() -> PathBuf {
    root().join("repos")
}
pub fn work_dir() -> PathBuf {
    root().join("work")
}
pub fn run_dir() -> PathBuf {
    root().join("run")
}
pub fn state_dir() -> PathBuf {
    root().join("state")
}
pub fn runs_state_dir() -> PathBuf {
    state_dir().join("runs")
}
pub fn logs_dir() -> PathBuf {
    root().join("logs")
}
pub fn reports_dir() -> PathBuf {
    root().join("reports")
}
pub fn bin_dir() -> PathBuf {
    root().join("bin")
}
/// An empty file every runner git command uses as its global config.
pub fn empty_gitconfig() -> PathBuf {
    state_dir().join("empty.gitconfig")
}
/// The pause flag (`coderhelm pause`), read by the daemon every loop.
pub fn pause_flag() -> PathBuf {
    state_dir().join("paused")
}
/// The clone of `owner/name`.
pub fn clone_dir(repo: &str) -> PathBuf {
    repos_dir().join(repo)
}

/// A folder with mode 0700 (and its parents, also 0700 when created).
pub fn private_dir(p: &Path) -> io::Result<()> {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(p)?;
    fs::set_permissions(p, fs::Permissions::from_mode(0o700))
}

/// Writes a file only its owner can read (0600), replacing it atomically.
pub fn write_private(p: &Path, bytes: &[u8]) -> io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    if let Some(dir) = p.parent() {
        private_dir(dir)?;
    }
    let tmp = p.with_extension(format!("tmp{}", std::process::id()));
    {
        let mut f = fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    fs::set_permissions(&tmp, fs::Permissions::from_mode(0o600))?;
    fs::rename(&tmp, p)
}

/// Makes the root and its fixed folders, all 0700.
pub fn ensure() -> io::Result<()> {
    for d in [
        root(),
        claude_dir(),
        repos_dir(),
        work_dir(),
        run_dir(),
        state_dir(),
        runs_state_dir(),
        logs_dir(),
    ] {
        private_dir(&d)?;
    }
    if !empty_gitconfig().exists() {
        write_private(&empty_gitconfig(), b"")?;
    }
    Ok(())
}

/// Removes a path whether it is a file or a folder; missing is fine.
pub fn remove(p: &Path) {
    if let Ok(m) = fs::symlink_metadata(p) {
        if m.is_dir() {
            let _ = fs::remove_dir_all(p);
        } else {
            let _ = fs::remove_file(p);
        }
    }
}

/// What `coderhelm setup` settled, kept between runs. Never a secret: the
/// refresh token and the buffer key live in the keystore.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Config {
    #[serde(default)]
    pub server: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub proxy: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub ca: String,
    #[serde(default)]
    pub device_id: String,
    #[serde(default)]
    pub team_id: String,
    #[serde(default)]
    pub team_name: String,
    #[serde(default)]
    pub person_name: String,
    #[serde(default)]
    pub machine_name: String,
    /// Repositories picked on this machine (`owner/name`); empty follows the
    /// dashboard's list.
    #[serde(default)]
    pub repos: Vec<String>,
    /// The newest runner version this machine has run (never downgrade).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub highest_version: String,
    /// Notice ids already shown.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub shown_notices: Vec<String>,
    /// Production-looking settings the person marked safe, as
    /// `owner/name VARIABLE` (`coderhelm safe`). Kept on this machine only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub safe_env: Vec<String>,
    /// `coderhelm setup` has shown its choices on this machine once (later
    /// setups show the saved ones as they are).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub choices_seen: bool,
    /// The person's own Claude Code config folder (`CLAUDE_CONFIG_DIR` in
    /// the terminal `coderhelm setup` ran in), kept for the background
    /// service, which doesn't get the shell's environment. Empty: Claude
    /// Code's default (`~/.claude` and `~/.claude.json`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub claude_config_dir: String,
}

impl Config {
    pub fn load() -> Config {
        fs::read(config_file())
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default()
    }

    pub fn save(&self) -> io::Result<()> {
        let b = serde_json::to_vec_pretty(self).map_err(io::Error::other)?;
        write_private(&config_file(), &b)
    }

    pub fn server(&self) -> String {
        if let Ok(s) = std::env::var("CODERHELM_SERVER") {
            if !s.is_empty() {
                return s.trim_end_matches('/').to_string();
            }
        }
        if self.server.is_empty() {
            DEFAULT_SERVER.to_string()
        } else {
            self.server.trim_end_matches('/').to_string()
        }
    }

    pub fn enrolled(&self) -> bool {
        !self.device_id.is_empty()
    }

    /// Remembers a notice id; false when it was shown before. Keeps the
    /// newest 200.
    pub fn first_showing(&mut self, id: &str) -> bool {
        if self.shown_notices.iter().any(|n| n == id) {
            return false;
        }
        self.shown_notices.push(id.to_string());
        let over = self.shown_notices.len().saturating_sub(200);
        self.shown_notices.drain(..over);
        true
    }
}

/// Where the person's own Claude Code keeps its config: the settings,
/// plugins and memory folder, and the file with their MCP servers and
/// per-folder approvals. Never the runs' own folder ([`claude_dir`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonClaude {
    /// `~/.claude`, or the folder `CLAUDE_CONFIG_DIR` names.
    pub dir: PathBuf,
    /// `~/.claude.json`, or `.claude.json` inside the folder
    /// `CLAUDE_CONFIG_DIR` names.
    pub json: PathBuf,
}

impl PersonClaude {
    /// Claude Code's default: `~/.claude` and `~/.claude.json`.
    pub fn in_home(user_home: &Path) -> PersonClaude {
        PersonClaude {
            dir: user_home.join(".claude"),
            json: user_home.join(".claude.json"),
        }
    }

    /// The folder `CLAUDE_CONFIG_DIR` names: Claude Code keeps its
    /// settings, plugins and `.claude.json` all inside it.
    pub fn in_dir(dir: &Path) -> PersonClaude {
        PersonClaude {
            dir: dir.to_path_buf(),
            json: dir.join(".claude.json"),
        }
    }

    /// As Claude Code resolves it: `env` (the `CLAUDE_CONFIG_DIR` of this
    /// process) when set, else the folder recorded at setup (the
    /// background service has no shell environment), else the default.
    /// CoderHelm's own runs folder is never the person's.
    pub fn resolve(env: Option<&str>, recorded: &str, user_home: &Path) -> PersonClaude {
        let ours = claude_dir();
        let usable = |d: &str| {
            let d = d.trim();
            (!d.is_empty() && Path::new(d) != ours).then(|| PathBuf::from(d))
        };
        match env.and_then(usable).or_else(|| usable(recorded)) {
            Some(d) => PersonClaude::in_dir(&d),
            None => PersonClaude::in_home(user_home),
        }
    }

    /// This process's view: its `CLAUDE_CONFIG_DIR`, then the one
    /// `coderhelm setup` recorded, then the default.
    pub fn current() -> PersonClaude {
        let env = std::env::var("CLAUDE_CONFIG_DIR").ok();
        PersonClaude::resolve(
            env.as_deref(),
            &Config::load().claude_config_dir,
            &user_home(),
        )
    }

    /// What `coderhelm setup` records from the person's terminal: the
    /// folder `CLAUDE_CONFIG_DIR` names, or empty for the default.
    pub fn to_record(env: Option<&str>) -> String {
        let ours = claude_dir();
        env.map(str::trim)
            .filter(|d| !d.is_empty() && Path::new(d) != ours)
            .map(|d| {
                fs::canonicalize(d)
                    .map(|p| p.to_string_lossy().to_string())
                    .unwrap_or_else(|_| d.to_string())
            })
            .unwrap_or_default()
    }
}

/// The runner's own version.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

#[cfg(test)]
pub(crate) mod testenv {
    //! Tests that touch `CODERHELM_HOME` take this lock so they never share a
    //! root.
    use std::sync::{Mutex, MutexGuard};

    static LOCK: Mutex<()> = Mutex::new(());

    pub struct Home {
        pub dir: std::path::PathBuf,
        _g: MutexGuard<'static, ()>,
    }

    impl Drop for Home {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    pub fn home(name: &str) -> Home {
        let g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = std::env::temp_dir().join(format!(
            "chr-{}-{:08x}",
            &name[..name.len().min(6)],
            rand::random::<u32>()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        // Tests that set these hold LOCK, so no other test thread reads or
        // writes them at the same time.
        std::env::set_var("CODERHELM_HOME", &dir);
        std::env::set_var("CODERHELM_KEYSTORE", "file");
        std::env::set_var(
            "CODERHELM_KEYSTORE_KEY",
            hex::encode(rand::random::<[u8; 16]>()),
        );
        Home { dir, _g: g }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn folders_are_private_and_notices_dedup() {
        let _h = testenv::home("home");
        ensure().unwrap();
        let m = fs::metadata(root()).unwrap();
        assert_eq!(m.permissions().mode() & 0o777, 0o700);
        let mut c = Config::default();
        assert!(c.first_showing("n1"));
        assert!(!c.first_showing("n1"));
        c.save().unwrap();
        let m = fs::metadata(config_file()).unwrap();
        assert_eq!(m.permissions().mode() & 0o777, 0o600);
        assert_eq!(Config::load().shown_notices, vec!["n1".to_string()]);
    }
}
