//! `run_setup`: the person's setup command on the round's own commit.
//!
//! Setup runs with the default branch's files (`crate::mainline`), and
//! Claude adds what the round's work needs inside its sandbox. Some
//! packages can't be had there, such as ones behind the person's own
//! registry sign-in. Then Claude calls this tool, and the runner asks the
//! person, naming the commit and the files that changed. One yes runs the
//! command once, for that commit only: in a new checkout no run can write
//! to, never in the copy Claude works in. What it installed is then copied
//! over, in the checks' sandbox.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};

use runner_api::asks::AskKind;
use runner_api::project::SetupRun;
use serde_json::{json, Value};

use crate::asks::{Asker, Waiting};
use crate::{git, home, mainline, project, repro};

pub const TOOL: &str = "run_setup";

/// What `run_setup` needs, settled before Claude starts.
pub struct Again {
    pub run_id: String,
    pub clone: PathBuf,
    pub copy: PathBuf,
    /// The repository on GitHub.
    pub origin: Option<mainline::Origin>,
    pub base: String,
    pub command: String,
    pub env: Vec<(String, String)>,
    /// The person's clone and the local files brought along from it.
    pub files: Option<(PathBuf, Vec<String>)>,
    /// What decides what the command installs and changed, and how many
    /// other files did ([`mainline::Start::changed`]).
    pub changed: (Vec<String>, usize),
    /// Submodules and LFS files may be fetched.
    pub sources: bool,
    pub scratch: PathBuf,
    /// The answer, once there is one: the person is asked once a round.
    pub done: Mutex<Option<(String, bool)>>,
}

/// The tool, as Claude reads it.
pub fn tool_def(command: &str) -> Value {
    json!({
        "name": TOOL,
        "description": format!("Asks the person to run their setup command (`{command}`) for this round's commit outside your sandbox, and waits for the answer. Only for packages you couldn't install in your sandbox, such as ones from a private registry: try there first. It uses the commit the round started from, never your edits. Once a round."),
        "inputSchema": {"type": "object", "properties": {}}
    })
}

/// `files`, plain and short enough to show, and how many more.
pub fn listed(changed: &(Vec<String>, usize), room: usize) -> String {
    let plain = |p: &String| -> String { p.chars().filter(|c| !c.is_control()).collect() };
    let mut out = String::new();
    let mut shown = 0;
    for p in changed.0.iter().map(plain) {
        if out.len() + p.len() + 2 > room {
            break;
        }
        if shown > 0 {
            out.push_str(", ");
        }
        out.push_str(&p);
        shown += 1;
    }
    let more = changed.0.len() - shown + changed.1;
    match (shown, more) {
        (_, 0) => out,
        (0, n) => format!("{n} files"),
        (_, 1) => format!("{out} and 1 more file"),
        (_, n) => format!("{out} and {n} more files"),
    }
}

impl Again {
    /// What the person reads: the command, the commit, what changed.
    pub fn subject(&self) -> String {
        let commit: String = self.base.chars().take(12).collect();
        let what = if self.changed.0.is_empty() && self.changed.1 == 0 {
            "what it changes isn't known".to_string()
        } else {
            let room = 200usize.saturating_sub(self.command.len());
            format!("which changes {}", listed(&self.changed, room))
        };
        format!("{} at commit {commit}, {what}", self.command)
    }

    /// Answers the tool: its text, whether it is an error, and what the run
    /// page says when something happened.
    pub fn call(
        &self,
        asker: Option<&Arc<Asker>>,
        waiting: &dyn Fn(Waiting),
    ) -> (String, bool, Option<SetupRun>) {
        let mut done = self.done.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((text, error)) = done.clone() {
            return (text, error, None);
        }
        let (yes, why) = match asker {
            Some(a) => a.ask_person(AskKind::Setup, self.subject(), waiting),
            None => (false, "Nobody can answer on this run.".into()),
        };
        let run = if yes {
            let line = format!("Setup is running: {}", self.command);
            waiting(Waiting::Asked(line.clone()));
            let r = self.carry_out();
            waiting(Waiting::Settled(line));
            r
        } else {
            self.not_run("not run for this round's commit: no yes from the machine's owner")
        };
        let text = match (yes, run.ok) {
            (false, _) => why,
            (_, true) => format!("`{}` ran for the commit this round started from, and what it installed is in your copy.", self.command),
            _ => format!("`{}` didn't work ({}). Go on without it, and say in your summary what you needed.", self.command, run.note),
        };
        *done = Some((text.clone(), !run.ok));
        (text, !run.ok, Some(run))
    }

    fn not_run(&self, note: &str) -> SetupRun {
        SetupRun {
            command: self.command.clone(),
            ok: false,
            seconds: 0,
            note: note.into(),
        }
    }

    /// Runs the command in a new checkout of the commit and copies over
    /// what it installed.
    pub fn carry_out(&self) -> SetupRun {
        let fresh = mainline::fresh_dir(&self.run_id);
        let r = self.in_fresh(&fresh);
        home::remove(&fresh);
        r
    }

    fn in_fresh(&self, fresh: &Path) -> SetupRun {
        if !mainline::snapshot(&self.clone, self.origin.as_ref(), &self.base, fresh) {
            return self.not_run("not run: the commit couldn't be checked out on its own");
        }
        if let (true, Some(o)) = (self.sources, &self.origin) {
            let _ = git::out(fresh, &["remote", "add", "origin", &o.url]);
            project::fetch_extras(fresh, false, &self.env);
        }
        let brought = match &self.files {
            Some((from, files)) => project::bring(from, fresh, files).0,
            None => Vec::new(),
        };
        let mut run = project::run_setup(&self.run_id, fresh, &self.command, &self.env);
        if run.ok {
            match self.take_over(fresh, &brought) {
                Ok(()) => {
                    run.note =
                        "for this round's own commit, with a yes from the machine's owner".into()
                }
                Err(why) => {
                    run.ok = false;
                    run.note = why;
                }
            }
        }
        run
    }

    /// Copies what git ignores in `fresh` (installed packages, builds) over
    /// the same places in the copy. In the sandbox: Claude writes there.
    fn take_over(&self, fresh: &Path, brought: &[String]) -> Result<(), String> {
        let args = [
            "ls-files",
            "-z",
            "--others",
            "--ignored",
            "--exclude-standard",
            "--directory",
        ];
        let made = git::out(fresh, &args).map_err(|_| "what it installed couldn't be listed")?;
        let made: Vec<&str> = made
            .split('\0')
            .map(|p| p.trim_end_matches('/'))
            .filter(|p| !p.is_empty())
            .filter(|p| {
                !brought.iter().any(|b| {
                    let b = Path::new(b.trim_end_matches('/'));
                    b.starts_with(p) || Path::new(p).starts_with(b)
                })
            })
            .collect();
        if made.is_empty() {
            return Ok(());
        }
        let real = |p: &Path| p.canonicalize().unwrap_or_else(|_| p.to_path_buf());
        let (fresh, copy) = (real(fresh), real(&self.copy));
        const COPY: &str = "from=$0; to=$1; shift; for p; do rm -rf \"$to/$p\" && mkdir -p \"$(dirname -- \"$to/$p\")\" && cp -RPp \"$from/$p\" \"$to/$p\" || exit 1; done";
        let mut inner = vec!["/bin/sh".to_string(), "-c".into(), COPY.into()];
        inner.push(fresh.to_string_lossy().into());
        inner.push(copy.to_string_lossy().into());
        inner.extend(made.iter().map(|p| p.to_string()));
        let _ = home::private_dir(&self.scratch);
        // Readable by name: on Linux the sandbox has a `/tmp` of its own,
        // and the home folder may be in there.
        let mut keep = crate::copies::guarded(&self.copy);
        keep.push(fresh.clone());
        let argv = repro::wrap(
            &repro::Sandbox::detect(),
            &inner,
            &copy,
            &real(&self.scratch),
            &home::user_home(),
            &real(&home::root()),
            &[],
            &keep,
        )
        .ok_or("what it installed wasn't copied: there is no sandbox here (bubblewrap isn't installed)")?;
        let mut c = Command::new(&argv[0]);
        c.args(&argv[1..]).current_dir(home::NO_REPO);
        match project::run_for(c, 900) {
            Some(o) if o.status.success() => Ok(()),
            Some(o) => Err(not_copied(&String::from_utf8_lossy(&o.stderr))),
            None => Err("what it installed took over 15 minutes to copy".into()),
        }
    }
}

/// Why the copy step failed, from what it said: a sandbox this computer
/// doesn't let start is told apart from a file that couldn't be copied.
fn not_copied(said: &str) -> String {
    // The run page takes short plain text, without the person's folders.
    let home = home::user_home().to_string_lossy().to_string();
    let plain = |l: &str| -> String {
        let l = l.replace(&home, "~");
        let shown = l.chars().filter(|c| c.is_ascii() && !c.is_control());
        shown.take(120).collect()
    };
    let mut lines = said.lines().map(str::trim).filter(|l| !l.is_empty());
    let first = lines.clone().next().map(plain).unwrap_or_default();
    match lines.find(|l| l.starts_with("bwrap:") || l.starts_with("sandbox-exec:")) {
        Some(l) => format!(
            "what it installed wasn't copied: this computer didn't let the sandbox start ({})",
            plain(l)
        ),
        None if first.is_empty() => {
            "what it installed couldn't be copied into the run's copy".into()
        }
        None => format!("what it installed couldn't be copied into the run's copy ({first})"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mainline::tests::{fix, Fix};

    fn again(f: &Fix, command: &str) -> Again {
        Again {
            run_id: "run_1".into(),
            clone: f.clone.clone(),
            copy: f.copy.clone(),
            origin: None,
            base: f.work.clone(),
            command: command.into(),
            env: vec![("PATH".into(), "/usr/bin:/bin".into())],
            files: None,
            changed: f.start(&f.work).changed(&f.copy, command),
            sources: true,
            scratch: home::work_dir().join(".scratch/run_1"),
            done: Mutex::new(None),
        }
    }

    #[test]
    fn a_yes_runs_setup_for_the_commit_and_not_for_the_edits() {
        let f = fix("again-yes");
        if repro::Sandbox::detect() == repro::Sandbox::None {
            return;
        }
        // What Claude did meanwhile.
        std::fs::write(f.copy.join("setup.sh"), "echo edited > deps/from\n").unwrap();
        std::fs::create_dir_all(f.copy.join("deps")).unwrap();
        std::fs::write(f.copy.join("deps/from"), "old").unwrap();
        let r = again(&f, "sh setup.sh").carry_out();
        assert!(r.ok, "{r:?}");
        assert_eq!(f.said(), "work\n");
        assert_eq!(f.read("deps/from"), "work\n");
        // Its edits stay, and nothing else came over.
        assert!(f.read("setup.sh").contains("edited"));
        assert_eq!(f.read("kept.txt"), "kept\n");
        assert!(!mainline::fresh_dir("run_1").exists());
    }

    #[test]
    fn why_the_copy_failed_is_said() {
        let refused = "bwrap: setting up uid map: Permission denied\n";
        let why = not_copied(refused);
        assert!(why.contains("didn't let the sandbox start"), "{why}");
        assert!(why.contains("setting up uid map: Permission denied"));
        let why = not_copied("cp: deps: No space left on device\n");
        assert!(why.contains("No space left") && !why.contains("sandbox"));
        assert!(not_copied("").ends_with("into the run's copy"));
    }

    #[test]
    fn what_was_installed_lands_in_the_copy_only() {
        let f = fix("again-link");
        if repro::Sandbox::detect() == repro::Sandbox::None {
            return;
        }
        let out = f.origin.with_extension("out");
        std::fs::create_dir_all(out.join("deps")).unwrap();
        std::fs::write(out.join("deps/mine"), "mine").unwrap();
        std::os::unix::fs::symlink(out.join("deps"), f.copy.join("deps")).unwrap();
        assert!(again(&f, "sh setup.sh").carry_out().ok);
        assert_eq!(f.read("deps/from"), "work\n");
        assert_eq!(
            std::fs::read_to_string(out.join("deps/mine")).unwrap(),
            "mine"
        );
        assert!(!out.join("deps/from").exists());
    }

    #[test]
    fn without_a_yes_nothing_runs_and_it_is_asked_once() {
        let f = fix("again-no");
        let a = again(&f, "sh setup.sh");
        let (text, error, run) = a.call(None, &|_| {});
        assert!(error && !text.is_empty());
        assert!(run.unwrap().note.starts_with("not run"));
        assert_eq!(a.call(None, &|_| {}), (text, true, None));
        assert_eq!(f.said(), "");
    }

    #[test]
    fn the_ask_names_the_commit_and_the_files() {
        let f = fix("again-subject");
        let a = again(&f, "sh setup.sh");
        assert_eq!(
            a.subject(),
            format!(
                "sh setup.sh at commit {}, which changes setup.sh and 1 more file",
                &f.work[..12]
            )
        );
        let many = (0..90)
            .map(|i| format!("packages/p{i}/package.json"))
            .collect();
        let a = Again {
            changed: (many, 4),
            ..again(&f, "sh setup.sh")
        };
        assert!(a.subject().len() <= runner_api::asks::SUBJECT_MAX);
        assert!(a.subject().ends_with("more files"));
    }
}
