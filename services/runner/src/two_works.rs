//! A run with two pieces of work: changes this machine kept because they
//! were never sent (`crate::kept`), and work CoderHelm has of it, sent later
//! or from another machine. They are never merged. The run waits here until
//! `coderhelm start <ticket>` was asked which one it goes on from. The other
//! one stays where it is.

use std::path::{Path, PathBuf};
use std::time::SystemTime;

use runner_api::goes_on::SentBefore;
use runner_api::poll::Offer;
use serde::{Deserialize, Serialize};

use crate::{git, home, kept, notify};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Pick {
    /// Nobody said yet.
    #[default]
    Open,
    /// The changes kept here.
    Here,
    /// What CoderHelm has. Also what is noted once the ones here were used.
    Sent,
}

/// The question, and its answer.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Two {
    pub run_id: String,
    pub ticket: String,
    pub repo: String,
    pub sent: SentBefore,
    pub pick: Pick,
}

fn file(run_id: &str) -> PathBuf {
    home::state_dir()
        .join("two_works")
        .join(format!("{}.json", notify::key(run_id)))
}

fn read(run_id: &str) -> Option<Two> {
    serde_json::from_slice(&std::fs::read(file(run_id)).ok()?).ok()
}

fn write(t: &Two) -> std::io::Result<()> {
    let f = file(&t.run_id);
    if let Some(dir) = f.parent() {
        home::private_dir(dir)?;
    }
    home::write_private(&f, &serde_json::to_vec(t).unwrap_or_default())
}

fn written(p: &Path) -> Option<SystemTime> {
    std::fs::metadata(p).ok()?.modified().ok()
}

/// Whether the offered round waits for its person to pick.
pub fn waits(o: &Offer) -> bool {
    let Some(sent) = &o.sent else { return false };
    let Some(here) = kept::newest(&o.run_id, &o.ticket_key, &o.repo) else {
        return false;
    };
    let at = written(&here);
    let sent_at = chrono::DateTime::parse_from_rfc3339(&sent.at).ok();
    if sent.here && sent_at.is_some_and(|s| at.is_some_and(|a| a <= SystemTime::from(s))) {
        // This machine sent its work after that.
        return false;
    }
    // Answered, and nothing more was kept since.
    let before = read(&o.run_id);
    let answered = before.as_ref().is_some_and(|t| t.pick != Pick::Open);
    if answered && written(&file(&o.run_id)) >= at {
        return false;
    }
    let two = Two {
        run_id: o.run_id.clone(),
        ticket: o.ticket_key.clone(),
        repo: o.repo.clone(),
        sent: sent.clone(),
        pick: Pick::Open,
    };
    if before.as_ref() != Some(&two) {
        if let Err(e) = write(&two) {
            crate::log::event("two_works_not_kept", &[("error", &e.to_string())]);
        }
    }
    true
}

/// The run of `ticket` that waits for an answer.
pub fn open(ticket: &str) -> Option<Two> {
    let dir = home::state_dir().join("two_works");
    std::fs::read_dir(dir)
        .ok()?
        .flatten()
        .filter_map(|e| serde_json::from_slice::<Two>(&std::fs::read(e.path()).ok()?).ok())
        .find(|t| t.pick == Pick::Open && t.ticket.eq_ignore_ascii_case(ticket))
}

pub fn answer(t: &Two, pick: Pick) -> std::io::Result<()> {
    write(&Two { pick, ..t.clone() })
}

/// Both, with time and machine.
pub fn said(t: &Two) -> String {
    let day = |t: chrono::DateTime<chrono::Local>| t.format("%b %-d, %H:%M").to_string();
    let here = kept::newest(&t.run_id, &t.ticket, &t.repo);
    let here_at = here.as_deref().and_then(written).map(|w| day(w.into()));
    let sent_at = chrono::DateTime::parse_from_rfc3339(&t.sent.at)
        .ok()
        .map(|w| day(w.with_timezone(&chrono::Local)));
    let machine = match (t.sent.here, t.sent.machine.trim()) {
        (true, _) => "this machine",
        (_, "") => "another machine",
        (_, name) => name,
    };
    let when = |w: Option<String>| w.unwrap_or_else(|| "at a time nobody noted".into());
    format!(
        "{} has two pieces of work, and CoderHelm doesn't merge them.\n  1. The work CoderHelm has: sent from {machine}, {}\n  2. Changes kept on this machine, never sent: {}\n     {}\nThe one you don't pick stays where it is.",
        t.ticket,
        when(sent_at),
        when(here_at),
        here.map(|p| p.display().to_string()).unwrap_or_default(),
    )
}

/// Whether the claimed run goes on from what is kept here.
pub fn from_here(run_id: &str) -> bool {
    read(run_id).is_some_and(|t| t.pick == Pick::Here)
}

/// Puts what is kept here of `repo` into its copy, as one commit. `false`
/// when there is nothing; an error leaves the copy half changed.
pub fn put(run_id: &str, ticket: &str, repo: &str, copy: &Path) -> Result<bool, git::GitError> {
    let Some(patch) = kept::newest(run_id, ticket, repo) else {
        return Ok(false);
    };
    // Read here: in a copy, git can't see the runner's own folder.
    let patch = std::fs::read(&patch).map_err(|_| git::GitError { class: "failed" })?;
    // The setup command may have changed files the work changes too.
    git::out(copy, &["reset", "-q", "--hard"])?;
    let mut apply = git::cmd(Some(copy));
    apply.args(["apply", "--3way", "--whitespace=nowarn", "-"]);
    git::fed(apply, &patch)?;
    git::commit_all(copy, &format!("{ticket}: changes made before"))?;
    Ok(true)
}

/// What is kept here doesn't fit any more: its person picks once more.
pub fn ask_again(run_id: &str) {
    if let Some(t) = read(run_id) {
        let _ = answer(&t, Pick::Open);
    }
}

/// They are in the run now: nobody is asked about them again.
pub fn used(run_id: &str) {
    if let Some(t) = read(run_id) {
        let _ = answer(&t, Pick::Sent);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn offer(here: bool, at: &str) -> Offer {
        serde_json::from_value(serde_json::json!({
            "offer_id": "o1", "run_id": "r1", "round": 2, "round_kind": "initial",
            "ticket_key": "FERN-12", "repo": "fernway/shop", "expires_at": "",
            "sent": {"at": at, "machine": "Priya's iMac", "here": here}
        }))
        .unwrap()
    }

    fn sh(dir: &Path, args: &[&str]) -> String {
        let mut c = git::committing(dir);
        c.args(args);
        let out = git::run(c).unwrap_or_else(|e| panic!("git {args:?}: {}", e.class));
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    /// A copy with one commit, and changes kept from it.
    fn copy_with_kept_changes() -> (PathBuf, String) {
        home::ensure().unwrap();
        let copy = home::root().join("copy");
        std::fs::create_dir_all(&copy).unwrap();
        sh(&copy, &["init", "-q"]);
        std::fs::write(copy.join("cart.ts"), "one\n").unwrap();
        sh(&copy, &["add", "-A"]);
        sh(&copy, &["commit", "-qm", "base"]);
        let base = sh(&copy, &["rev-parse", "HEAD"]);
        std::fs::write(copy.join("cart.ts"), "one\ntwo\n").unwrap();
        let work = [("fernway/shop", copy.as_path(), base.as_str())];
        assert_eq!(kept::keep("r1", "FERN-12", &work).len(), 1);
        sh(&copy, &["reset", "-q", "--hard", &base]);
        (copy, base)
    }

    #[test]
    fn a_run_with_two_pieces_of_work_waits_for_a_pick() {
        let _h = home::testenv::home("two-works");
        let o = offer(false, "2026-12-14T10:02:00Z");
        assert!(!waits(&o), "nothing is kept here");
        let (copy, _) = copy_with_kept_changes();
        assert!(!waits(&Offer {
            sent: None,
            ..o.clone()
        }));
        assert!(waits(&o));
        assert!(waits(&o), "asked until answered");
        assert!(!from_here("r1"));
        let two = open("fern-12").unwrap();
        let text = said(&two);
        assert!(text.contains("Priya's iMac"), "{text}");
        assert!(text.contains("FERN-12-shop-r1.patch"), "{text}");

        answer(&two, Pick::Here).unwrap();
        assert!(!waits(&o) && from_here("r1") && open("FERN-12").is_none());
        assert_eq!(put("r1", "FERN-12", "fernway/shop", &copy), Ok(true));
        let now = std::fs::read_to_string(copy.join("cart.ts")).unwrap();
        assert_eq!(now, "one\ntwo\n");
        assert_eq!(sh(&copy, &["status", "--porcelain"]), "");
        used("r1");
        assert!(!from_here("r1") && !waits(&o));
        assert!(kept::newest("r1", "FERN-12", "fernway/shop").is_some());
    }

    #[test]
    fn work_this_machine_sent_later_asks_nothing() {
        let _h = home::testenv::home("two-works-here");
        copy_with_kept_changes();
        assert!(!waits(&offer(true, "2999-01-01T00:00:00Z")));
        assert!(waits(&offer(true, "2020-01-01T00:00:00Z")));
    }

    #[test]
    fn changes_that_no_longer_fit_are_said_and_stay() {
        let _h = home::testenv::home("two-works-clash");
        let (copy, _) = copy_with_kept_changes();
        std::fs::write(copy.join("cart.ts"), "three\nfour\n").unwrap();
        sh(&copy, &["commit", "-qam", "newer"]);
        assert!(put("r1", "FERN-12", "fernway/shop", &copy).is_err());
        assert!(kept::newest("r1", "FERN-12", "fernway/shop").is_some());
        // And its person is asked once more.
        let o = offer(false, "2026-12-14T10:02:00Z");
        assert!(waits(&o));
        answer(&open("FERN-12").unwrap(), Pick::Here).unwrap();
        assert!(!waits(&o));
        ask_again("r1");
        assert!(waits(&o) && !from_here("r1") && open("FERN-12").is_some());
    }
}
