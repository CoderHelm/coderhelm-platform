//! Wiping the machine's CoderHelm data: on `device_revoked`,
//! `member_removed`, local runs turned off, and `coderhelm uninstall`.

use crate::{home, keystore, log};

/// The reason when the server ended the sign-in on its own.
pub const SIGNIN_REUSED: &str = "signinreused";

/// The reason when setup makes room for another sign-in.
pub const ANOTHER_OWNER: &str = "anotherowner";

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
    // After a refresh that is still under way, so it doesn't save its token
    // once this is done; a wipe never waits long for it.
    let turn = crate::signin::take(std::time::Duration::from_secs(5));
    let alone = matches!(turn, Ok(Some(_)));
    // Everything goes, a copy a person took over too: the machine lost its
    // access, or they said yes to it (`cli::uninstall`). Only making room
    // for another sign-in leaves those (`crate::owner`).
    let remove = if reason == ANOTHER_OWNER {
        home::remove
    } else {
        home::remove_now
    };
    for d in [
        home::work_dir(),
        home::root().join("fresh"),
        home::state_dir().join("history"),
        home::repos_dir(),
        home::run_dir(),
        home::setup_dir(),
        home::runs_state_dir(),
        home::claude_dir(),
        home::reports_dir(),
        crate::kept::dir(),
        crate::runlog::dir(),
        home::state_dir().join("runs.json"),
        crate::sent::file(),
        crate::own_tickets::kept_file(),
        crate::own_tickets::picks_file(),
    ] {
        remove(&d);
    }
    forget_signin();
    keystore::delete(keystore::BUFFER_KEY);
    // The person's own dev database: its connection and the query log.
    keystore::delete(crate::mydb::KEY);
    home::remove(&crate::mydb::QueryLog::default_path());
    if everything {
        remove(&home::root());
        if !alone {
            forget_late_signin();
        }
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
        signin_ended: reason == SIGNIN_REUSED,
        ..Default::default()
    };
    let _ = c.save();
    // A refresh it didn't wait for may have saved its tokens just before the
    // settings said that there is no machine any more.
    if !alone {
        forget_late_signin();
    }
}

/// The sign-in saved since, while the settings name no machine. One that was
/// set up in the meantime keeps its own.
fn forget_late_signin() {
    if home::Config::try_load().is_ok_and(|c| !c.enrolled()) {
        forget_signin();
    }
}

fn forget_signin() {
    keystore::delete(keystore::REFRESH);
    keystore::delete(keystore::ACCESS);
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
        keystore::set(keystore::ACCESS, "at").unwrap();
        // Ticket titles and repository names are the team's too.
        let lists = ["tickets.json", "ticket_repos.json"].map(|f| home::state_dir().join(f));
        for f in &lists {
            std::fs::write(f, "{}").unwrap();
        }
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
        assert!(lists.iter().all(|f| !f.exists()));
        assert!(keystore::get(keystore::REFRESH).is_none());
        assert!(keystore::get(keystore::ACCESS).is_none());
        let after = home::Config::load();
        assert!(!after.enrolled());
        assert_eq!(after.server, "https://coderhelm.larkspur.example");
    }

    /// A setup in another window was done before the wipe ended.
    #[test]
    fn a_machine_set_up_meanwhile_keeps_its_sign_in() {
        let _h = home::testenv::home("wipelate");
        home::ensure().unwrap();
        for (device, kept) in [("dev_oak", true), ("", false)] {
            keystore::set(keystore::REFRESH, "rt").unwrap();
            keystore::set(keystore::ACCESS, "at").unwrap();
            let c = home::Config {
                device_id: device.into(),
                ..Default::default()
            };
            c.save().unwrap();
            forget_late_signin();
            for name in [keystore::REFRESH, keystore::ACCESS] {
                assert_eq!(keystore::get(name).is_some(), kept, "{name}");
            }
        }
    }

    /// A machine that lost its access keeps no code, a copy a person took
    /// over included.
    #[test]
    fn a_removed_machine_keeps_no_copy_somebody_took_over() {
        let _h = home::testenv::home("wipetaken");
        home::ensure().unwrap();
        let copy = home::work_dir().join("run_3");
        std::fs::create_dir_all(&copy).unwrap();
        let (shop, base) = ("larkspur/shop", "0".repeat(40));
        crate::handover::keep("run_3", "SHOP-3", shop, 1, &base, &copy, "", false);
        assert_eq!(crate::handover::copies(), std::slice::from_ref(&copy));
        wipe("devicerevoked", false);
        assert!(!home::work_dir().exists());
    }

    #[test]
    fn a_sign_in_ended_by_the_server_is_said_until_setup() {
        let _h = home::testenv::home("wipere");
        home::ensure().unwrap();
        let c = home::Config {
            device_id: "dev_1".into(),
            ..Default::default()
        };
        c.save().unwrap();
        wipe(SIGNIN_REUSED, false);
        let said = home::Config::load().not_connected("Not set up.");
        assert!(said.contains("old copy of its sign-in"), "{said}");
        assert!(said.ends_with("coderhelm setup"), "{said}");
        // A machine somebody removed says nothing of it.
        c.save().unwrap();
        wipe("devicerevoked", false);
        assert_eq!(
            home::Config::load().not_connected("Not set up."),
            "Not set up."
        );
        // The daemon's reason for it is this one.
        let r = format!("{:?}", runner_api::poll::WipeReason::SignInReused).to_lowercase();
        assert_eq!(r, SIGNIN_REUSED);
    }
}
