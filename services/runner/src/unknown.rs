//! Probes that tell "couldn't check" apart from a real "no".
//!
//! [`probe`] runs a command with a time limit and answers its exit code and
//! output, or why it gave no answer at all (it didn't start, hung, or was
//! stopped). A check that gets no answer records an [`Unchecked`] here
//! ([`set`]) instead of reading as "missing", "off" or "signed out"; the
//! daemon sends them with the poll and `coderhelm status` / `coderhelm fix`
//! print them.

use std::collections::BTreeMap;
use std::io::Read;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::Mutex;
use std::time::{Duration, Instant};

pub use runner_api::unchecked::{Check, Unchecked};

/// How long a probe may take before it is stopped.
pub const LIMIT: Duration = Duration::from_secs(10);

/// What a probe that ran answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Answer {
    /// The exit code (`None` only when a signal ended it).
    pub code: Option<i32>,
    pub stdout: String,
}

impl Answer {
    pub fn ok(&self) -> bool {
        self.code == Some(0)
    }
}

/// The command's name for a reason, never its full path (paths carry the
/// person's user name).
pub fn name_of(cmd: &Command) -> String {
    Path::new(cmd.get_program())
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_else(|| "the command".into())
}

/// Why a command didn't start, in words.
pub fn spawn_reason(name: &str, absolute: bool, e: &std::io::Error) -> String {
    match e.kind() {
        std::io::ErrorKind::NotFound if absolute => format!("{name} isn't on this machine"),
        std::io::ErrorKind::NotFound => format!("{name} isn't on the runner's PATH"),
        std::io::ErrorKind::PermissionDenied => format!("{name} wasn't allowed to start"),
        _ => format!("{name} didn't start ({e})"),
    }
}

/// Runs `cmd` (stdin and stderr closed) for at most `limit`: its answer,
/// or why there is none. Started away from any repository unless `cmd` says
/// where: `coderhelm fix` may be typed inside one.
pub fn probe(mut cmd: Command, limit: Duration) -> Result<Answer, String> {
    let name = name_of(&cmd);
    let absolute = Path::new(cmd.get_program()).is_absolute();
    if cmd.get_current_dir().is_none() {
        cmd.current_dir(crate::home::NO_REPO);
    }
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| spawn_reason(&name, absolute, &e))?;
    let Some(mut out) = child.stdout.take() else {
        let _ = child.kill();
        let _ = child.wait();
        return Err(format!("{name}'s output couldn't be read"));
    };
    let reader = std::thread::spawn(move || {
        let mut s = Vec::new();
        let _ = out.read_to_end(&mut s);
        String::from_utf8_lossy(&s).to_string()
    });
    let until = Instant::now() + limit;
    let status = loop {
        match child.try_wait() {
            Ok(Some(st)) => break st,
            Ok(None) if Instant::now() < until => std::thread::sleep(Duration::from_millis(50)),
            Ok(None) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!(
                    "{name} didn't answer within {} seconds",
                    limit.as_secs()
                ));
            }
            Err(e) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!("{name} couldn't be waited on ({e})"));
            }
        }
    };
    let stdout = reader
        .join()
        .map_err(|_| format!("{name}'s output couldn't be read"))?;
    if status.code().is_none() {
        return Err(format!("{name} was stopped before it answered"));
    }
    Ok(Answer {
        code: status.code(),
        stdout,
    })
}

/// `probe` of `cmd args` with the default limit.
pub fn probe_args(cmd: &str, args: &[&str]) -> Result<Answer, String> {
    let mut c = Command::new(cmd);
    c.args(args);
    probe(c, LIMIT)
}

/// The PATH a background runner should search: `path` as the login item
/// was given it at setup, then the usual tool folders under `home` that
/// exist and aren't on it yet (a Node manager's version folder moves on an
/// upgrade, and Homebrew, cargo or Go may come after setup). The PATH a
/// login item gets is fixed when it is written: without this, a tool the
/// terminal finds reads as missing in the background.
pub fn widened_path(path: &str, home: &Path, exists: impl Fn(&Path) -> bool) -> String {
    let mut dirs: Vec<std::path::PathBuf> = std::env::split_paths(path).collect();
    let mut extra: Vec<std::path::PathBuf> = vec![
        home.join(".local/bin"),
        "/opt/homebrew/bin".into(),
        "/opt/homebrew/sbin".into(),
        "/usr/local/bin".into(),
        home.join(".cargo/bin"),
        home.join("go/bin"),
        "/usr/local/go/bin".into(),
        home.join(".volta/bin"),
        home.join(".bun/bin"),
        home.join(".local/share/mise/shims"),
        home.join(".asdf/shims"),
        home.join(".pyenv/shims"),
    ];
    // nvm: the newest installed Node, when the PATH's own is gone.
    let has_node = dirs.iter().any(|d| exists(&d.join("node")));
    if !has_node {
        if let Ok(rd) = std::fs::read_dir(home.join(".nvm/versions/node")) {
            let mut v: Vec<std::path::PathBuf> = rd.flatten().map(|e| e.path()).collect();
            v.sort_by_key(|p| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .map(|n| {
                        n.trim_start_matches('v')
                            .split('.')
                            .map(|x| x.parse::<u64>().unwrap_or(0))
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default()
            });
            if let Some(newest) = v.last() {
                extra.push(newest.join("bin"));
            }
        }
    }
    for d in extra {
        if !dirs.contains(&d) && exists(&d) {
            dirs.push(d);
        }
    }
    std::env::join_paths(dirs)
        .map(|p| p.to_string_lossy().to_string())
        .unwrap_or_else(|_| path.to_string())
}

fn registry() -> &'static Mutex<BTreeMap<(Check, String), String>> {
    static R: std::sync::OnceLock<Mutex<BTreeMap<(Check, String), String>>> =
        std::sync::OnceLock::new();
    R.get_or_init(Default::default)
}

/// Records how a check went: `Some(reason)` when it couldn't be made,
/// `None` when it was (clearing what an earlier try left).
pub fn set(check: Check, detail: &str, reason: Option<&str>) {
    let mut r = registry().lock().unwrap_or_else(|e| e.into_inner());
    let key = (check, detail.to_string());
    match reason {
        Some(why) => {
            r.insert(key, why.to_string());
        }
        None => {
            r.remove(&key);
        }
    }
}

/// Clears every entry of `check` (a toolchain pass starts afresh).
pub fn clear(check: Check) {
    let mut r = registry().lock().unwrap_or_else(|e| e.into_inner());
    r.retain(|(c, _), _| *c != check);
}

/// The checks that couldn't be made, as last tried.
pub fn all() -> Vec<Unchecked> {
    let r = registry().lock().unwrap_or_else(|e| e.into_inner());
    r.iter()
        .map(|((c, d), why)| Unchecked::new(*c, d, why))
        .collect()
}

/// The lines `coderhelm status` and `coderhelm fix` print for them.
pub fn lines(u: &[Unchecked]) -> Vec<String> {
    u.iter()
        .map(|u| format!("{} {}", u.line(), u.fix()))
        .collect()
}

#[cfg(test)]
pub(crate) mod testing {
    /// Tests that use the registry run one at a time.
    pub fn lock() -> std::sync::MutexGuard<'static, ()> {
        static L: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let g = L.lock().unwrap_or_else(|e| e.into_inner());
        super::registry()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        g
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_probe_tells_no_answer_from_an_answer() {
        let a = probe_args("/bin/sh", &["-c", "echo yes; exit 3"]).unwrap();
        assert_eq!(a.code, Some(3));
        assert_eq!(a.stdout.trim(), "yes");
        let e = probe_args("/nonexistent/fdesetup", &["status"]).unwrap_err();
        assert_eq!(e, "fdesetup isn't on this machine");
        let e = probe_args("no-such-tool-anywhere", &[]).unwrap_err();
        assert_eq!(e, "no-such-tool-anywhere isn't on the runner's PATH");
        let mut c = Command::new("/bin/sleep");
        c.arg("5");
        let e = probe(c, Duration::from_millis(200)).unwrap_err();
        assert_eq!(e, "sleep didn't answer within 0 seconds");
        let e = probe_args("/bin/sh", &["-c", "kill -9 $$"]).unwrap_err();
        assert!(e.contains("stopped"), "{e}");
    }

    #[test]
    fn a_frozen_path_gets_the_tool_folders_back() {
        let home = std::env::temp_dir().join(format!("chr-path-{:08x}", rand::random::<u32>()));
        let old = home.join(".nvm/versions/node/v20.1.0/bin");
        let new = home.join(".nvm/versions/node/v22.11.0/bin");
        std::fs::create_dir_all(&new).unwrap();
        std::fs::create_dir_all(home.join(".nvm/versions/node/v9.0.0/bin")).unwrap();
        std::fs::write(new.join("node"), "").unwrap();
        std::fs::create_dir_all(home.join(".cargo/bin")).unwrap();
        // Setup froze v20's folder; Node was upgraded since and v20 removed.
        let frozen = format!("{}:/usr/bin:/bin", old.display());
        let w = widened_path(&frozen, &home, |p| p.exists());
        let parts: Vec<&str> = w.split(':').collect();
        assert_eq!(parts[0], old.to_string_lossy());
        assert!(parts.contains(&new.to_str().unwrap()), "{w}");
        assert!(parts.contains(&home.join(".cargo/bin").to_str().unwrap()));
        assert!(!w.contains("v9.0.0"));
        // Nothing twice, nothing that isn't there.
        let again = widened_path(&w, &home, |p| p.exists());
        assert_eq!(again, w);
        assert!(!w.contains(".volta"));
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn the_registry_keeps_the_last_word_per_check() {
        let _g = testing::lock();
        set(Check::Battery, "", Some("pmset didn't answer"));
        set(Check::Toolchain, "node", Some("node didn't answer"));
        assert_eq!(all().len(), 2);
        set(Check::Battery, "", None);
        clear(Check::Toolchain);
        assert!(all().is_empty());
    }
}
