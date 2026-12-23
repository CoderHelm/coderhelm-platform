//! Whose machine this is when `coderhelm setup` connects it again.
//!
//! The same person on the same team and server goes on where they were: work
//! an earlier sign-in's runs hadn't sent is kept for them first
//! (`crate::kept`), since those runs aren't this new sign-in's to send.
//! For anybody else, everything of the last person's goes before the new
//! sign-in is saved: a machine holds one person's work at a time.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use runner_api::enrol::Tokens;

use crate::run::Journal;
use crate::{checkpoint, daemon, home, kept, log, runlog, unit, wipe};

/// What the state folder holds of the machine itself. Everything else in it
/// was learned for the last person (approvals, setups, answers, queries, a
/// pause) and goes with them, so a new file does too unless it is named here.
const MACHINES: [&str; 9] = [
    "folder_access.json",
    "locks",
    "notifier.json",
    "running",
    "service-heal",
    "signin.lock",
    "starts",
    "update",
    "updated",
];

/// Whether the sign-in `t` on `server` is for who `was` was connected as. A
/// machine connected before the server said a person's id has their name.
fn same(was: &home::Config, server: &str, t: &Tokens) -> bool {
    let person = if was.person_id.is_empty() || t.person_id.is_empty() {
        was.person_name == t.person_name
    } else {
        was.person_id == t.person_id
    };
    person && was.team_id == t.team_id && was.connected_to == server
}

/// Ends what still runs here, so nothing writes once this returns: the
/// service (setup starts it again), then what its rounds left behind.
fn quiet() -> Result<(), String> {
    unit::stop();
    let until = Instant::now() + Duration::from_secs(10);
    while let Some(pid) = daemon::running_pid() {
        if Instant::now() > until {
            return Err(format!(
                "CoderHelm is still running here (process {pid}). Stop it and run coderhelm setup again."
            ));
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    // SAFETY: signalling a process group a journal recorded as ours.
    let signal = |j: &Journal, sig| unsafe { libc::kill(-j.pgid, sig) } == 0;
    let mut left = checkpoint::kept(&[]);
    left.retain(|j| j.pgid > 1 && signal(j, libc::SIGTERM));
    let until = Instant::now() + Duration::from_secs(5);
    while !left.is_empty() && Instant::now() < until {
        std::thread::sleep(Duration::from_millis(200));
        left.retain(|j| signal(j, 0));
    }
    for j in &left {
        signal(j, libc::SIGKILL);
    }
    Ok(())
}

/// Keeps what earlier runs hadn't sent, as patches in `~/.coderhelm/kept`.
/// `Err` names a copy that could be neither read nor moved: it stays.
fn keep_unsent() -> Result<Vec<PathBuf>, String> {
    let mut out = Vec::new();
    for j in checkpoint::kept(&[]) {
        let own = (j.repo.as_str(), j.worktree.as_str(), j.base_sha.as_str());
        let parts = j
            .parts
            .iter()
            .map(|p| (p.repo.as_str(), p.worktree.as_str(), p.base_sha.as_str()));
        for (repo, copy, base) in std::iter::once(own).chain(parts) {
            let copy = Path::new(copy);
            if !copy.is_dir() || base.is_empty() {
                continue;
            }
            let kept = kept::keep(&j.run_id, &j.ticket_key, &[(repo, copy, base)]);
            if kept.is_empty() && !copy.join(".git").exists() {
                return Err(format!(
                    "Work a run hadn't sent couldn't be kept: {}. Move that folder somewhere else and run coderhelm setup again.",
                    copy.display()
                ));
            }
            out.extend(kept);
        }
    }
    Ok(out)
}

/// The folders that hold a person's work.
fn theirs() -> [PathBuf; 8] {
    [
        home::work_dir(),
        home::repos_dir(),
        home::runs_state_dir(),
        kept::dir(),
        home::run_dir(),
        runlog::dir(),
        home::root().join("fresh"),
        home::claude_dir(),
    ]
}

/// Whether a machine nobody is connected on still holds somebody's work: a
/// folder that couldn't be deleted when they left.
fn leftover() -> bool {
    theirs()[..4]
        .iter()
        .any(|d| std::fs::read_dir(d).is_ok_and(|mut r| r.next().is_some()))
}

/// What the state folder holds of the last person's.
fn learned() -> Vec<PathBuf> {
    std::fs::read_dir(home::state_dir())
        .into_iter()
        .flatten()
        .flatten()
        .filter(|e| !MACHINES.iter().any(|m| e.file_name() == *m))
        .map(|e| e.path())
        .collect()
}

/// Deletes everything of the last person's, or says what is still there.
fn clear() -> Result<(), String> {
    wipe::wipe(wipe::ANOTHER_OWNER, false);
    let learned = learned();
    learned.iter().for_each(|p| home::remove(p));
    // What this same person took over is still theirs (`others_copies`).
    let spared = crate::handover::spared();
    let kept = |p: &PathBuf| spared.iter().any(|k| k.starts_with(p) || p.starts_with(k));
    let mut left = theirs().into_iter().chain(learned);
    match left.find(|p| p.exists() && !kept(p)) {
        Some(p) => Err(format!(
            "What was here from before couldn't be deleted: {}. Delete it and run coderhelm setup again.",
            p.display()
        )),
        None => home::ensure().map_err(|e| format!("CoderHelm's folder can't be written: {e}")),
    }
}

/// Stops, before anything is deleted, when somebody else took a run over
/// here and changed it since: their work may be nowhere else, and only a
/// person deletes it.
fn others_copies(t: &Tokens) -> Result<(), String> {
    let changed = crate::handover::changed();
    let mut left = crate::handover::of_others(&t.person_id, &t.team_id);
    left.retain(|p| changed.contains(p));
    let Some(first) = left.first() else {
        crate::handover::drop_unchanged();
        let stays = crate::handover::of_others(&t.person_id, &t.team_id);
        return match stays.iter().find(|p| p.exists()) {
            Some(p) => Err(format!(
                "Somebody took a run over on this machine and their copy couldn't be deleted: {}. Delete that folder and run coderhelm setup again.",
                p.display()
            )),
            None => Ok(()),
        };
    };
    Err(format!(
        "Somebody took a run over on this machine and their changes may be only here: {}. Copy what is needed out of that folder, delete it, and run coderhelm setup again.",
        first.display()
    ))
}

/// Before the sign-in `t` is saved: keeps the same person's unsent work, or
/// clears the machine of somebody else's. `cfg` is who it was connected as,
/// and afterwards has nothing of anybody else's in it. Answers whether it is
/// the same person.
pub fn settle(cfg: &mut home::Config, t: &Tokens) -> Result<bool, String> {
    if !cfg.enrolled() {
        if leftover() {
            others_copies(t)?;
            quiet()?;
            clear()?;
        }
        return Ok(false);
    }
    let same = same(cfg, &cfg.server(), t);
    if !same {
        others_copies(t)?;
    }
    quiet()?;
    if same {
        let kept = keep_unsent()?;
        if !kept.is_empty() {
            println!("Work your earlier runs hadn't sent is kept here:");
            for p in &kept {
                println!("  {}", p.display());
            }
        }
        return Ok(true);
    }
    println!(
        "This machine was connected as {} ({}). Deleting what those runs left here.",
        cfg.person_name, cfg.team_name
    );
    clear()?;
    log::event("owner_changed", &[]);
    *cfg = home::Config {
        server: cfg.server.clone(),
        proxy: cfg.proxy.clone(),
        ca: cfg.ca.clone(),
        machine_name: cfg.machine_name.clone(),
        highest_version: cfg.highest_version.clone(),
        claude_config_dir: cfg.claude_config_dir.clone(),
        ..Default::default()
    };
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keystore;
    use crate::run::{write_journal, PartCopy};

    fn priya() -> home::Config {
        home::Config {
            server: "https://coderhelm.fernway.example".into(),
            connected_to: "https://coderhelm.fernway.example".into(),
            device_id: "dev_maple".into(),
            person_id: "person_priya".into(),
            person_name: "Priya Raman".into(),
            team_id: "team_fernway".into(),
            team_name: "Fernway".into(),
            machine_name: "maple".into(),
            repos: vec!["fernway/shop".into()],
            safe_env: vec!["fernway/shop DATABASE_URL".into()],
            ..Default::default()
        }
    }

    fn sign_in(person: &str, name: &str, team: &str) -> Tokens {
        Tokens {
            access_token: "a".into(),
            expires_in: 900,
            refresh_token: "r".into(),
            device_id: "dev_new".into(),
            team_id: team.into(),
            team_name: "Team".into(),
            person_name: name.into(),
            person_id: person.into(),
            scope: runner_api::SCOPE.into(),
        }
    }

    /// A run's copy of `repo` with an edit nobody has; answers its base.
    fn edited(repo: &str, copy: &Path) -> String {
        let clone = home::clone_dir(repo);
        std::fs::create_dir_all(&clone).unwrap();
        let git = |args: &[&str]| crate::git::out(&clone, args).unwrap();
        git(&["init", "-q", "-b", "main"]);
        std::fs::write(clone.join("cart.ts"), "one\n").unwrap();
        crate::git::commit_all(&clone, "base").unwrap();
        let base = git(&["rev-parse", "HEAD"]).trim().to_string();
        std::fs::create_dir_all(copy.parent().unwrap()).unwrap();
        crate::git::add_worktree(&clone, copy, "coderhelm/r1", &base).unwrap();
        std::fs::write(copy.join("cart.ts"), "one\ntwo\n").unwrap();
        base
    }

    /// A round across two repositories that stopped before it sent either.
    fn unsent() {
        home::ensure().unwrap();
        let copy = home::work_dir().join("r1/shop");
        let api = home::work_dir().join("r1/api");
        let base_sha = edited("fernway/shop", &copy);
        let parts = vec![PartCopy {
            repo: "fernway/api".into(),
            worktree: api.to_string_lossy().into(),
            base_sha: edited("fernway/api", &api),
        }];
        write_journal(&Journal {
            run_id: "r1".into(),
            round: 1,
            epoch: 1,
            repo: "fernway/shop".into(),
            worktree: copy.to_string_lossy().into(),
            session_id: String::new(),
            pgid: 0,
            base_sha,
            ticket_key: "FERN-12".into(),
            written: 0,
            interrupted: false,
            pending: None,
            parts,
        });
        for f in [
            home::claude_dir().join("history.jsonl"),
            home::clone_dir("fernway/shop").join("cart.ts"),
            home::state_dir().join("mcp-bound.json"),
            home::state_dir().join("evidence/r1"),
            home::state_dir().join("my-db-queries.jsonl"),
            home::state_dir().join("notifier.json"),
        ] {
            home::write_private(&f, b"theirs").unwrap();
        }
        keystore::set(keystore::REFRESH, "old").unwrap();
        priya().save().unwrap();
    }

    fn patch(repo: &str) -> PathBuf {
        kept::dir().join(format!("FERN-12-{repo}-r1.patch"))
    }

    #[test]
    fn the_same_person_loses_nothing() {
        // As this server says it, and as one that didn't say who yet.
        for id in ["person_priya", ""] {
            let _h = home::testenv::home("ownsame");
            unsent();
            let mut cfg = priya();
            cfg.person_id = id.into();
            let t = sign_in("person_priya", "Priya Raman", "team_fernway");
            assert!(settle(&mut cfg, &t).unwrap());
            for repo in ["shop", "api"] {
                let p = std::fs::read_to_string(patch(repo)).unwrap();
                assert!(p.contains("+two"), "{p}");
            }
            assert_eq!(cfg.repos, priya().repos);
            assert_eq!(cfg.safe_env, priya().safe_env);
            for f in [
                home::claude_dir().join("history.jsonl"),
                home::clone_dir("fernway/shop").join("cart.ts"),
                home::state_dir().join("mcp-bound.json"),
            ] {
                assert!(f.exists(), "{}", f.display());
            }
        }
    }

    #[test]
    fn anybody_else_starts_with_an_empty_machine() {
        let same = ("person_priya", "Priya Raman", "team_fernway");
        for (was_id, now, server) in [
            ("person_priya", ("person_dana", "Dana", "team_fernway"), ""),
            // Another person of the same name.
            (
                "person_priya",
                ("person_two", "Priya Raman", "team_fernway"),
                "",
            ),
            (
                "person_priya",
                ("person_priya", "Priya Raman", "team_oak"),
                "",
            ),
            ("person_priya", same, "https://coderhelm.larkspur.example"),
            // Connected before the server said who it was.
            ("", ("person_dana", "Dana", "team_fernway"), ""),
        ] {
            let _h = home::testenv::home("ownother");
            unsent();
            home::write_private(&patch("old"), b"kept before").unwrap();
            let mut cfg = priya();
            cfg.person_id = was_id.into();
            if !server.is_empty() {
                cfg.server = server.into();
            }
            assert!(!settle(&mut cfg, &sign_in(now.0, now.1, now.2)).unwrap());
            for left in [
                home::work_dir().join("r1"),
                home::claude_dir().join("history.jsonl"),
                home::clone_dir("fernway/shop"),
                home::runs_state_dir().join("r1"),
                home::state_dir().join("mcp-bound.json"),
                home::state_dir().join("evidence"),
                home::state_dir().join("my-db-queries.jsonl"),
                patch("old"),
                patch("shop"),
            ] {
                assert!(!left.exists(), "{now:?}: {}", left.display());
            }
            assert!(home::state_dir().join("notifier.json").exists());
            assert!(keystore::get(keystore::REFRESH).is_none());
            assert!(!cfg.enrolled() && !home::Config::load().enrolled());
            assert!(cfg.repos.is_empty() && cfg.safe_env.is_empty());
            assert_eq!(cfg.machine_name, "maple");
        }
    }

    #[test]
    fn a_folder_that_stays_stops_the_new_sign_in() {
        use std::os::unix::fs::PermissionsExt;
        let _h = home::testenv::home("ownstuck");
        unsent();
        let d = home::repos_dir().join("fernway");
        std::fs::set_permissions(&d, std::fs::Permissions::from_mode(0o500)).unwrap();
        let dana = sign_in("person_dana", "Dana", "team_fernway");
        let r = settle(&mut priya(), &dana);
        // Run again: nobody is connected by then, and it still says so.
        let again = settle(&mut home::Config::load(), &dana);
        std::fs::set_permissions(&d, std::fs::Permissions::from_mode(0o700)).unwrap();
        // Root deletes it anyway (a container's tests).
        // SAFETY: geteuid has no preconditions.
        if unsafe { libc::geteuid() } != 0 {
            assert!(r.unwrap_err().contains("couldn't be deleted"));
            assert!(again.unwrap_err().contains("couldn't be deleted"));
        }
        assert!(!settle(&mut home::Config::load(), &dana).unwrap());
        assert!(!d.exists());
    }

    /// Somebody else's changes are never deleted to make room: setup says
    /// where they are and changes nothing. The person who made them goes on
    /// with them on a machine that isn't connected any more.
    #[test]
    fn a_run_somebody_took_over_stops_anybody_elses_setup() {
        let _h = home::testenv::home("owntaken");
        home::ensure().unwrap();
        let copy = home::work_dir().join("r2");
        let base = edited("fernway/shop", &copy);
        priya().save().unwrap();
        crate::handover::keep("r2", "FERN-13", "fernway/shop", 1, &base, &copy, "", false);
        std::fs::write(copy.join("cart.ts"), "one\ntwo\nthree\n").unwrap();
        home::write_private(&home::state_dir().join("mcp-bound.json"), b"x").unwrap();
        let edits = || std::fs::read_to_string(copy.join("cart.ts")).unwrap();

        let dana = sign_in("person_dana", "Dana", "team_fernway");
        let said = settle(&mut priya(), &dana).unwrap_err();
        assert!(said.contains(&copy.display().to_string()), "{said}");
        assert!(home::state_dir().join("mcp-bound.json").exists());

        let mut none = home::Config::default();
        let said = settle(&mut none, &dana).unwrap_err();
        assert!(said.contains(&copy.display().to_string()), "{said}");
        let hers = sign_in("person_priya", "Priya Raman", "team_fernway");
        assert!(!settle(&mut none, &hers).unwrap());
        assert!(edits().contains("three"));

        home::remove_now(&copy);
        assert!(!settle(&mut none, &dana).unwrap());
    }

    /// The server has all of it, but the folder can't be deleted: setup says
    /// so and doesn't leave it to whoever connects next.
    #[test]
    fn a_copy_that_cant_be_deleted_stops_anybody_elses_setup() {
        use std::os::unix::fs::PermissionsExt;
        let _h = home::testenv::home("ownlocked");
        home::ensure().unwrap();
        let copy = home::work_dir().join("r4");
        let base = edited("fernway/shop", &copy);
        std::fs::write(copy.join(".gitignore"), "built\n").unwrap();
        priya().save().unwrap();
        let h = crate::handover::keep("r4", "FERN-14", "fernway/shop", 1, &base, &copy, "", false);
        let head = crate::git::out(&copy, &["rev-parse", "HEAD"]).unwrap();
        crate::handover::save(&crate::handover::Handed {
            sent: head.trim().to_string(),
            ..h
        });
        let built = copy.join("built");
        std::fs::create_dir(&built).unwrap();
        std::fs::write(built.join("app.js"), "x").unwrap();
        let mode = |m| std::fs::set_permissions(&built, std::fs::Permissions::from_mode(m));
        mode(0o555).unwrap();

        let dana = sign_in("person_dana", "Dana", "team_fernway");
        let said = settle(&mut priya(), &dana);
        mode(0o755).unwrap();
        let said = said.unwrap_err();
        assert!(said.contains("couldn't be deleted"), "{said}");
        home::remove_now(&copy);
        assert!(!settle(&mut priya(), &dana).unwrap());
    }
}
