//! Picking what runs on a machine from the terminal, with the real binary
//! in a fresh HOME and clones made on disk (`.git/config` with a GitHub
//! remote; nothing is fetched):
//!
//! - the folder a command runs in is found, from any folder inside the
//!   clone, from a worktree of it, and inside Documents, where the
//!   background never looks;
//! - the usual code folders are looked through; Documents, Desktop and
//!   Downloads only when asked (`deep`);
//! - a fork's clone counts for the team's repo;
//! - without a terminal, or before setup, every command answers at once,
//!   says what to run, and never waits;
//! - tab completion is written for zsh, bash and fish, where each shell
//!   loads it, and each script parses.
//!
//! Invented data only: Larkspur, larkspur/checkout, larkspur/api.

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::Mutex;

use coderhelm_runner::repos_cli;

/// The library reads the home folder from the environment; one test at a
/// time sets it.
static ENV: Mutex<()> = Mutex::new(());

struct Home {
    dir: PathBuf,
}

impl Drop for Home {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Home {
    fn new(name: &str) -> Home {
        let dir =
            std::env::temp_dir().join(format!("coderhelm-repos-it-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        // macOS hands out /var/folders, which is /private/var/folders.
        let dir = std::fs::canonicalize(&dir).unwrap();
        Home { dir }
    }

    /// A clone of `remotes` (`owner/name`, the first as origin) at `rel`.
    fn clone(&self, rel: &str, remotes: &[&str]) -> PathBuf {
        let d = self.dir.join(rel);
        std::fs::create_dir_all(d.join(".git")).unwrap();
        std::fs::create_dir_all(d.join("src/deep/inside")).unwrap();
        let mut cfg = String::from("[core]\n\trepositoryformatversion = 0\n");
        for (i, r) in remotes.iter().enumerate() {
            let name = if i == 0 { "origin" } else { "upstream" };
            cfg.push_str(&format!(
                "[remote \"{name}\"]\n\turl = git@github.com:{r}.git\n\tfetch = +refs/heads/*:refs/remotes/{name}/*\n"
            ));
        }
        std::fs::write(d.join(".git/config"), cfg).unwrap();
        std::fs::write(d.join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();
        d
    }

    fn cmd(&self, args: &[&str], cwd: &Path) -> Output {
        Command::new(env!("CARGO_BIN_EXE_coderhelm"))
            .args(args)
            .current_dir(cwd)
            .env_clear()
            .env("HOME", &self.dir)
            .env("PATH", "/usr/bin:/bin")
            .env("SHELL", "/bin/sh")
            .env("TERM", "dumb")
            .env("CODERHELM_HOME", self.dir.join(".coderhelm"))
            .env("CODERHELM_LINK_DIRS", "")
            .env("CODERHELM_KEYSTORE", "file")
            .env("CODERHELM_KEYSTORE_KEY", "repos-test-key")
            .env("CODERHELM_NO_UNIT", "1")
            .env("CODERHELM_NOTIFY", "off")
            .env("CODERHELM_NO_BROWSER", "1")
            .stdin(Stdio::null())
            .output()
            .unwrap()
    }
}

fn text(o: &Output) -> (String, String) {
    (
        String::from_utf8_lossy(&o.stdout).to_string(),
        String::from_utf8_lossy(&o.stderr).to_string(),
    )
}

const TEAM: &[&str] = &["larkspur/checkout", "larkspur/api", "larkspur/docs"];

fn team() -> Vec<String> {
    TEAM.iter().map(|s| s.to_string()).collect()
}

#[test]
fn the_folder_a_command_runs_in_is_found_and_the_guarded_folders_wait_for_a_yes() {
    let _g = ENV.lock().unwrap_or_else(|e| e.into_inner());
    let h = Home::new("find");
    std::env::set_var("CODERHELM_USER_HOME", &h.dir);
    std::env::set_var("CODERHELM_HOME", h.dir.join(".coderhelm"));
    let checkout = h.clone("code/checkout", &["larkspur/checkout"]);
    // A fork: origin is the person's, upstream the team's.
    h.clone("code/api-fork", &["priya-dev/api", "larkspur/api"]);
    let docs = h.clone("Documents/docs", &["larkspur/docs"]);
    h.clone("code/side-project", &["priya-dev/side-project"]);

    // The usual folders: Documents is never read without a yes.
    let found = repos_cli::discover(&team(), None, false);
    let names: Vec<(&str, &str)> = found
        .iter()
        .map(|f| (f.repo.as_str(), f.label.as_str()))
        .collect();
    assert_eq!(
        names,
        vec![
            ("larkspur/api", "~/code/api-fork"),
            ("larkspur/checkout", "~/code/checkout"),
        ]
    );
    assert!(found.iter().all(|f| !f.here));

    // From deep inside a clone in Documents: that clone first, marked as
    // this folder, the guarded folder still not walked.
    let found = repos_cli::discover(&team(), Some(&docs.join("src/deep/inside")), false);
    assert_eq!(found[0].repo, "larkspur/docs");
    assert!(found[0].here);
    assert_eq!(found[0].label, "~/Documents/docs");
    assert_eq!(found.len(), 3);

    // With a yes (or --scan-all), Documents too.
    let found = repos_cli::discover(&team(), None, true);
    assert!(found.iter().any(|f| f.repo == "larkspur/docs"));

    // A worktree of the clone is the clone.
    let wt = h.dir.join("worktrees/checkout-fix");
    std::fs::create_dir_all(&wt).unwrap();
    std::fs::write(
        wt.join(".git"),
        format!(
            "gitdir: {}/.git/worktrees/checkout-fix\n",
            checkout.display()
        ),
    )
    .unwrap();
    let found = repos_cli::discover(&team(), Some(&wt), false);
    assert_eq!(found[0].repo, "larkspur/checkout");
    assert!(found[0].here);
    assert_eq!(found[0].dir, checkout);

    // Not a team repo: nothing from it.
    let side = h.dir.join("code/side-project");
    let found = repos_cli::discover(&team(), Some(&side), false);
    assert!(found.iter().all(|f| !f.repo.contains("side-project")));
    std::env::remove_var("CODERHELM_USER_HOME");
    std::env::remove_var("CODERHELM_HOME");
}

#[test]
fn before_setup_every_command_says_what_to_run_and_never_waits() {
    let h = Home::new("fresh");
    let checkout = h.clone("code/checkout", &["larkspur/checkout"]);

    // A bare `coderhelm`: what it is and the next step, from a clone too.
    let (out, _) = text(&h.cmd(&[], &h.dir));
    assert!(out.contains("Next: coderhelm setup"), "{out}");
    let o = h.cmd(&[], &checkout.join("src"));
    assert!(o.status.success());
    let (out, _) = text(&o);
    assert!(
        out.contains(
            "Next: coderhelm setup (it connects this machine and runs larkspur/checkout here)"
        ),
        "{out}"
    );

    for args in [
        vec!["add"],
        vec!["remove", "larkspur/checkout"],
        vec!["repos", "--json"],
        vec!["settings"],
        vec!["settings", "set", "keep-awake", "off"],
    ] {
        let o = h.cmd(&args, &checkout);
        let (_, err) = text(&o);
        assert_eq!(o.status.code(), Some(1), "{args:?}: {err}");
        assert!(
            err.contains("This machine isn't connected yet. Run: coderhelm setup"),
            "{args:?}: {err}"
        );
    }

    // A typo names the nearest command; `help` lists them all.
    let o = h.cmd(&["stauts"], &h.dir);
    assert_eq!(o.status.code(), Some(2));
    assert!(text(&o).1.contains("Did you mean: coderhelm status?"));
    let (out, _) = text(&h.cmd(&["help"], &h.dir));
    for c in [
        "coderhelm add",
        "coderhelm remove",
        "coderhelm repos",
        "coderhelm settings",
        "coderhelm completion",
    ] {
        assert!(out.contains(c), "help lacks {c}");
    }
    // `remove` no longer uninstalls: CoderHelm's folder stays.
    std::fs::create_dir_all(h.dir.join(".coderhelm/state")).unwrap();
    h.cmd(&["remove"], &h.dir);
    assert!(h.dir.join(".coderhelm/state").is_dir());
}

#[test]
fn tab_completion_is_written_where_each_shell_loads_it() {
    let h = Home::new("compl");
    let o = h.cmd(&["completion", "--install"], &h.dir);
    assert!(o.status.success(), "{:?}", text(&o));
    let zsh = h.dir.join(".coderhelm/completions/_coderhelm");
    let bash = h
        .dir
        .join(".local/share/bash-completion/completions/coderhelm");
    let fish = h.dir.join(".config/fish/completions/coderhelm.fish");
    for f in [&zsh, &bash, &fish] {
        let t = std::fs::read_to_string(f).unwrap_or_else(|_| panic!("{} missing", f.display()));
        assert!(
            t.contains("settings") && t.contains("keep-awake"),
            "{}",
            f.display()
        );
    }
    // Again: nothing to do.
    let (out, _) = text(&h.cmd(&["completion", "--install"], &h.dir));
    assert!(out.contains("already in place"), "{out}");
    // A file someone else wrote is left alone.
    std::fs::write(&fish, "# mine\n").unwrap();
    h.cmd(&["completion", "--install"], &h.dir);
    assert_eq!(std::fs::read_to_string(&fish).unwrap(), "# mine\n");
    // zsh finds the folder through ~/.coderhelm/env, read by .zshenv.
    assert!(coderhelm_runner::onpath::ENV_SH.contains("$HOME/.coderhelm/completions"));
    let (out, _) = text(&h.cmd(&["completion", "bash"], &h.dir));
    assert!(out.contains("complete -o default -F _coderhelm coderhelm"));
    let o = h.cmd(&["completion", "tcsh"], &h.dir);
    assert_eq!(o.status.code(), Some(2));
    assert!(text(&o).1.contains("coderhelm completion --install"));
}

#[test]
fn the_env_file_still_runs_in_plain_sh_and_adds_the_zsh_folder_only_in_zsh() {
    let h = Home::new("envsh");
    let env = h.dir.join("env");
    std::fs::write(&env, coderhelm_runner::onpath::ENV_SH).unwrap();
    let o = Command::new("/bin/sh")
        .arg("-c")
        .arg(format!(". '{}' && echo ok", env.display()))
        .env("HOME", &h.dir)
        .output()
        .unwrap();
    assert_eq!(String::from_utf8_lossy(&o.stdout).trim(), "ok", "{o:?}");
    if Path::new("/bin/zsh").is_file() {
        let o = Command::new("/bin/zsh")
            .args(["-f", "-c"])
            .arg(format!(". '{}' && print -l $fpath[1]", env.display()))
            .env("HOME", &h.dir)
            .output()
            .unwrap();
        assert_eq!(
            String::from_utf8_lossy(&o.stdout).trim(),
            format!("{}/.coderhelm/completions", h.dir.display())
        );
    }
}
