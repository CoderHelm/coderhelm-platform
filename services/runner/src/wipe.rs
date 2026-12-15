//! Wiping the machine's CoderHelm data: on `device_revoked`,
//! `member_removed`, local runs turned off, and `coderhelm uninstall`.

use crate::{home, keystore, log};

/// Deletes clones, worktrees, run folders, buffers, the CoderHelm Claude
/// folder and the tokens, and forgets the enrolment. The log stays (codes
/// only) unless `everything`.
pub fn wipe(reason: &str, everything: bool) {
    log::event("wipe", &[("reason", reason)]);
    for d in [
        home::work_dir(),
        home::repos_dir(),
        home::run_dir(),
        home::runs_state_dir(),
        home::claude_dir(),
        home::reports_dir(),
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
