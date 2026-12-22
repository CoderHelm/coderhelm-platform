//! Wiping the machine's CoderHelm data: on `device_revoked`,
//! `member_removed`, local runs turned off, and `coderhelm uninstall`.

use crate::{home, keystore, log};

/// Deletes clones, worktrees, run folders, buffers, the CoderHelm Claude
/// folder and the tokens, and forgets the enrolment. The log stays (codes
/// only) unless `everything`.
pub fn wipe(reason: &str, everything: bool) {
    // A development build or test never deletes the real install.
    if let Err(why) = home::guard_dev("Deleting CoderHelm's data", true) {
        eprintln!("{why}.");
        return;
    }
    log::event("wipe", &[("reason", reason)]);
    for d in [
        home::work_dir(),
        home::repos_dir(),
        home::run_dir(),
        home::runs_state_dir(),
        home::claude_dir(),
        home::reports_dir(),
        crate::kept::dir(),
        crate::runlog::dir(),
        home::state_dir().join("runs.json"),
    ] {
        home::remove(&d);
    }
    keystore::delete(keystore::REFRESH);
    keystore::delete(keystore::BUFFER_KEY);
    // The person's own dev database: its connection and the query log.
    keystore::delete(crate::mydb::KEY);
    home::remove(&crate::mydb::QueryLog::default_path());
    if everything {
        home::remove(&home::root());
        return;
    }
    home::remove(&home::state_dir().join("askpass.sh"));
    let mut c = home::Config::load();
    let server = c.server.clone();
    let proxy = c.proxy.clone();
    let ca = c.ca.clone();
    let highest = c.highest_version.clone();
    c = home::Config {
        server,
        proxy,
        ca,
        highest_version: highest,
        ..Default::default()
    };
    let _ = c.save();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_test_never_wipes_a_root_in_the_real_home() {
        let _h = home::testenv::home("wipeg");
        let Some(real) = home::passwd_home() else {
            return;
        };
        // A root that would be the person's (not created: a broken guard
        // deletes nothing real).
        let fake = real.join(format!(".coderhelm-guard-{:08x}", rand::random::<u32>()));
        std::env::set_var("CODERHELM_HOME", &fake);
        let r = std::panic::catch_unwind(|| wipe("uninstall", true));
        std::env::set_var("CODERHELM_HOME", &_h.dir);
        let e = r.unwrap_err();
        let msg = e.downcast_ref::<String>().cloned().unwrap_or_default();
        assert!(msg.contains("refused in a development build"), "{msg}");
        assert!(!fake.exists());
    }

    #[test]
    fn a_wipe_leaves_no_code_tokens_or_sessions() {
        let _h = home::testenv::home("wipe");
        home::ensure().unwrap();
        std::fs::create_dir_all(home::clone_dir("larkspur/checkout")).unwrap();
        std::fs::write(home::claude_dir().join("x.jsonl"), "session").unwrap();
        std::fs::create_dir_all(home::work_dir().join("run_1")).unwrap();
        keystore::set(keystore::REFRESH, "rt").unwrap();
        let c = home::Config {
            device_id: "dev_1".into(),
            server: "https://coderhelm.larkspur.example".into(),
            ..Default::default()
        };
        c.save().unwrap();
        wipe("device_revoked", false);
        assert!(!home::repos_dir().exists());
        assert!(!home::claude_dir().exists());
        assert!(!home::work_dir().exists());
        assert!(keystore::get(keystore::REFRESH).is_none());
        let after = home::Config::load();
        assert!(!after.enrolled());
        assert_eq!(after.server, "https://coderhelm.larkspur.example");
    }
}
