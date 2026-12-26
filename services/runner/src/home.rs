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
//!   kept/              unsent work of runs that ended here, as patches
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

/// The OS user's own home folder, from the user database (not `HOME`).
pub fn passwd_home() -> Option<PathBuf> {
    // SAFETY: getpwuid returns a pointer into static storage or null; the
    // directory string is copied out at once.
    unsafe {
        let pw = libc::getpwuid(libc::getuid());
        if pw.is_null() || (*pw).pw_dir.is_null() {
            return None;
        }
        let dir = std::ffi::CStr::from_ptr((*pw).pw_dir);
        Some(PathBuf::from(dir.to_string_lossy().to_string()))
    }
}

fn under(p: &Path, dir: &Path) -> bool {
    let canon = |x: &Path| fs::canonicalize(x).unwrap_or_else(|_| x.to_path_buf());
    p.starts_with(dir) || canon(p).starts_with(canon(dir))
}

/// Development builds and tests never delete or replace what belongs to
/// the person's real install: `what` is refused when the runner's root is
/// in the real home folder (outside the temp folder), unless
/// `CODERHELM_ALLOW_REAL_HOME=1`. In a test it panics. Release builds pass.
pub fn guard_dev(what: &str, root_only: bool) -> Result<(), String> {
    let dev = cfg!(test) || cfg!(debug_assertions);
    if !dev || std::env::var("CODERHELM_ALLOW_REAL_HOME").as_deref() == Ok("1") {
        return Ok(());
    }
    let r = root();
    let temp = [
        std::env::temp_dir(),
        PathBuf::from("/tmp"),
        PathBuf::from("/private/tmp"),
        PathBuf::from("/var/folders"),
        PathBuf::from("/private/var/folders"),
    ];
    let in_temp = temp.iter().any(|t| under(&r, t));
    let real = passwd_home().is_some_and(|h| under(&r, &h));
    // The service is one per user: any development build is refused unless
    // its root is a temp folder.
    let refused = if root_only {
        real && !in_temp
    } else {
        !in_temp
    };
    if !refused {
        return Ok(());
    }
    let msg = format!(
        "{what} refused in a development build: {} isn't a throwaway folder. Use a temp HOME, or set CODERHELM_ALLOW_REAL_HOME=1",
        r.display()
    );
    if cfg!(test) {
        panic!("{msg}");
    }
    Err(msg)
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
/// One folder per run for the copies of the person's skills. Apart from
/// [`run_dir`], which every run is denied: a run opens a skill's
/// references from here.
pub fn setup_dir() -> PathBuf {
    root().join("setup")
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
/// Where the runner asks programs about themselves: tools look for settings
/// in the folder they start in and every folder above it, and here there is
/// no repository and nothing above.
pub const NO_REPO: &str = "/";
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
        setup_dir(),
        state_dir(),
        runs_state_dir(),
        logs_dir(),
        crate::kept::dir(),
    ] {
        private_dir(&d)?;
    }
    if !empty_gitconfig().exists() {
        write_private(&empty_gitconfig(), b"")?;
    }
    Ok(())
}

/// Removes a run's own files: its settings and socket, and the copies of
/// the person's skills.
pub fn remove_run_files(run_id: &str) {
    remove(&run_dir().join(run_id));
    remove(&setup_dir().join(run_id));
}

/// Removes every run's copies of the person's skills. The folder itself
/// stays: a sandbox can only hide one that is there.
pub fn clear_setup_dir() {
    remove(&setup_dir());
    let _ = private_dir(&setup_dir());
}

/// Removes a path whether it is a file or a folder; missing is fine. What a
/// person took over is never removed here, whoever asks and whatever folder
/// around it goes ([`crate::handover::spared`]).
pub fn remove(p: &Path) {
    remove_but(p, &crate::handover::spared());
}

fn remove_but(p: &Path, spared: &[PathBuf]) {
    if spared.iter().any(|k| p.starts_with(k)) {
        return;
    }
    if spared.iter().any(|k| k.starts_with(p)) {
        // A link to where one is stays as it is.
        if !fs::symlink_metadata(p).is_ok_and(|m| m.is_dir()) {
            return;
        }
        for e in fs::read_dir(p).into_iter().flatten().flatten() {
            remove_but(&e.path(), spared);
        }
        return;
    }
    remove_now(p);
}

/// [`remove`] for a copy its person gave back.
pub fn remove_now(p: &Path) {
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
    /// Who the machine is connected as. Empty until a server that says it
    /// has answered.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub person_id: String,
    /// The server it was connected to (`server` is what setup was told).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub connected_to: String,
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
    /// CoderHelm ended this machine's sign-in on its own (an old copy of it
    /// was used again). Said until the machine is connected again.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub signin_ended: bool,
}

/// What a person reads when the server ended the sign-in on its own.
pub const SIGNIN_ENDED: &str = "CoderHelm disconnected this machine because an old copy of its sign-in was used again, which can mean somebody else has it. CoderHelm's copies here were deleted, with any work not handed in yet.";

impl Config {
    /// The settings, or empty ones when they can't be read. A gate (the
    /// daemon's "enrolled", `coderhelm status`) uses [`Config::try_load`]:
    /// an unreadable file isn't "not set up".
    pub fn load() -> Config {
        Config::try_load().unwrap_or_default()
    }

    /// The settings: empty when there is no file yet, or why the file that
    /// is there can't be read.
    pub fn try_load() -> Result<Config, String> {
        match fs::read(config_file()) {
            Ok(b) => serde_json::from_slice(&b)
                .map_err(|e| format!("its settings file doesn't read as settings ({e})")),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Config::default()),
            Err(e) => Err(format!("its settings file can't be opened ({e})")),
        }
    }

    /// Writes the settings. Never over a file that is there but can't be
    /// read: an unreadable one is kept as `config.json.unreadable` first,
    /// and one that can't be opened at all isn't written over.
    pub fn save(&self) -> io::Result<()> {
        let p = config_file();
        match fs::read(&p) {
            Ok(b) if serde_json::from_slice::<Config>(&b).is_err() => {
                fs::rename(&p, p.with_extension("json.unreadable"))?;
            }
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        let b = serde_json::to_vec_pretty(self).map_err(io::Error::other)?;
        write_private(&p, &b)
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

    /// Why nothing works before `coderhelm setup`: `first`, or what ended the
    /// sign-in of a machine that was connected.
    pub fn not_connected(&self, first: &str) -> String {
        if self.signin_ended {
            format!("{SIGNIN_ENDED} Connect it again: coderhelm setup")
        } else {
            first.to_string()
        }
    }

    /// Remembers who this machine is connected as, once the server says it.
    pub fn remember_person(device_id: &str, person_id: &str) {
        if person_id.is_empty() {
            return;
        }
        if let Ok(mut c) = Config::try_load() {
            if c.device_id == device_id && c.person_id != person_id {
                c.person_id = person_id.to_string();
                let _ = c.save();
            }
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

    /// What the background service goes by, whatever this terminal has.
    pub fn recorded() -> PersonClaude {
        PersonClaude::resolve(None, &Config::load().claude_config_dir, &user_home())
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

/// The runner's own version. The release workflow names it when it builds:
/// the crate's for a release, `X.Y.Z-early.N` for a build made before
/// release X.Y.Z, which an update moves to that release (`update::pick`).
pub const VERSION: &str = match option_env!("CODERHELM_RUNNER_VERSION") {
    Some(v) if !v.is_empty() => v,
    _ => env!("CARGO_PKG_VERSION"),
};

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

    #[test]
    fn an_unreadable_settings_file_is_not_empty_settings() {
        let _h = testenv::home("cfgbad");
        ensure().unwrap();
        // No file yet: empty settings, no error.
        assert_eq!(Config::try_load().unwrap(), Config::default());
        let good = Config {
            device_id: "dev_maple".into(),
            team_id: "team_cedar".into(),
            ..Default::default()
        };
        good.save().unwrap();
        // Cut short mid-write by another tool: not "not set up".
        let text = fs::read_to_string(config_file()).unwrap();
        fs::write(config_file(), &text[..text.len() / 2]).unwrap();
        let e = Config::try_load().unwrap_err();
        assert!(e.contains("doesn't read as settings"), "{e}");
        // A save over it keeps the unreadable file for the person.
        let mut c = Config::load();
        c.highest_version = "0.9.0".into();
        c.save().unwrap();
        let kept = config_file().with_extension("json.unreadable");
        assert_eq!(fs::read_to_string(kept).unwrap(), &text[..text.len() / 2]);
    }
}
