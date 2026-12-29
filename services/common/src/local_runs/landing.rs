//! A round's finished work on its way to its branch, kept on the run until
//! it is there.
//!
//! The gate keeps the landing (`LandMessage`) on the run in the same write
//! that accepts the upload, so the work is never only in a queue message. The
//! worker lands it under a lease it renews, and takes the landing off the run
//! when it is done. One that stopped halfway is sent again by the stuck-run
//! sweep (`lambda/stuck-run-cleanup`), and by a person's Retry when the run
//! ended first. [`pickup`] says who may go on with it: a landing that is still
//! being worked on, or that a person took over, is left alone.

use aws_sdk_dynamodb::types::AttributeValue;

use super::api::machines::{Executor, LocalState};
use super::store::RunRecord;
use super::LandMessage;

/// The landing, as JSON; empty once it is done.
pub const FIELD: &str = "local_landing";
/// How often the sweep sent it again, and when it was last sent.
pub const SENDS: &str = "local_landing_sends";
pub const SENT_AT: &str = "local_landing_sent_at";
/// The commits it wrote, by repository (JSON): a second pickup goes on with
/// the same commits instead of writing them again.
pub const BUILT: &str = "local_landing_built";
/// The commits CoderHelm wrote from its machines' work, for good ([`Own`], as
/// JSON).
pub const OWN: &str = "local_own_commits";
/// The lease epoch the kept landing goes with. Every claim, takeover or move
/// of the run raises the run's epoch, so a landing nobody took along stops
/// counting by itself ([`RunRecord::landing`] is then `None`), whoever forgot
/// to take it off.
pub const EPOCH: &str = "local_landing_epoch";
/// Who holds the run's lease while its work lands.
pub const HOLDER: &str = "cloud:land";

/// Who holds the run's lease while it moves to the cloud with its work.
pub const MOVER: &str = "cloud:worker";

/// Commits CoderHelm wrote in one repository from the work of a round: every
/// commit after `base` up to `tip`, one on top of the other. They carry the
/// name of the machine's person, so only this record tells them from what that
/// person pushed. One that was written again since (a rebase, a squash) is
/// another commit, and not in here.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Own {
    pub repo: String,
    pub base: String,
    pub tip: String,
}

/// The most of them a run keeps: the newest.
const MOST_OWN: usize = 40;

/// [`OWN`] of `rec` with `new` in it, for the write that keeps the commit;
/// `None` when it is there already.
pub fn with_own(rec: &RunRecord, new: Own) -> Option<(&'static str, AttributeValue)> {
    if new.base.is_empty() || new.tip.is_empty() || rec.own_commits.contains(&new) {
        return None;
    }
    let mut all = rec.own_commits.clone();
    all.push(new);
    let over = all.len().saturating_sub(MOST_OWN);
    all.drain(..over);
    let text = serde_json::to_string(&all).ok()?;
    Some((OWN, AttributeValue::S(text)))
}

/// Whether the work at `key` is a person's: the copy they took over, or what
/// they gave back. Its commits are theirs.
pub fn is_a_persons(key: &str) -> bool {
    let name = key.rsplit('/').next().unwrap_or(key);
    matches!(name.trim_end_matches(".json"), HANDED_COPY | GIVEN_BACK)
}

/// The names of that work's blobs.
pub const HANDED_COPY: &str = "handed-copy";
pub const GIVEN_BACK: &str = "given-back";

/// The fields that keep `m` on the run, for the write that accepts it.
pub fn keep(m: &LandMessage, now: i64) -> Vec<(&'static str, AttributeValue)> {
    keep_at(m, m.epoch, now)
}

/// [`keep`], in a write that moves the run's lease on to `epoch`.
pub fn keep_at(m: &LandMessage, epoch: u64, now: i64) -> Vec<(&'static str, AttributeValue)> {
    vec![
        taken_along(epoch),
        (
            FIELD,
            AttributeValue::S(serde_json::to_string(m).unwrap_or_default()),
        ),
        (SENDS, AttributeValue::N("0".into())),
        (SENT_AT, AttributeValue::N(now.to_string())),
        (BUILT, AttributeValue::S(String::new())),
    ]
}

/// Keeps the landing the run's own in a write that moves its lease on to
/// `epoch`.
pub fn taken_along(epoch: u64) -> (&'static str, AttributeValue) {
    (EPOCH, AttributeValue::N(epoch.to_string()))
}

/// Whether nothing lands for a run in `status` any more: a person ended it,
/// it is merged, or another run took its place.
pub fn over(status: &str) -> bool {
    crate::run_status::ended_by_person(status) || crate::run_status::OVER.contains(&status)
}

/// The fields once the work landed, or the cloud went on from it.
pub fn done() -> Vec<(&'static str, AttributeValue)> {
    vec![
        (FIELD, AttributeValue::S(String::new())),
        (BUILT, AttributeValue::S(String::new())),
    ]
}

/// How often the sweep sends one, and how long it waits after each
/// (`LANDING_MAX_SENDS`, `LANDING_QUIET_SECONDS` there).
pub const MOST_SENDS: u32 = 5;
pub const QUIET_SECS: i64 = 10 * 60;
/// How often the sweep sends it after that while a comment waits for it: an
/// hour later, then a day apart (`LANDING_SLOW_SECONDS` there).
pub const SLOW_SENDS: u32 = 4;

/// Whether a machine's finished work is still on its way to its branch, so
/// that a new round would take its place.
pub fn on_its_way(rec: &RunRecord) -> bool {
    let ours = |m: &LandMessage| of_this_round(rec, m);
    rec.executor == Executor::Local && !over(&rec.status) && rec.landing.as_ref().is_some_and(ours)
}

/// What to do with a landing that arrived.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pickup {
    /// Nobody started it.
    First,
    /// It was started and stopped halfway.
    Again,
    /// The run was moving to the cloud with this work and stopped halfway.
    Move,
    /// Not this one, or not now.
    Leave,
}

/// Whether `m` is the run's current work: its round's, or an earlier round's
/// that comes back for the cloud's checks after its machine was to check it
/// in a round of its own (`cloud` says why).
pub fn of_this_round(rec: &RunRecord, m: &LandMessage) -> bool {
    rec.round == m.round || !m.cloud.is_empty()
}

/// Whether `m` may be landed now, from the run as just read. The write that
/// takes it must find the lease epoch of `rec`, so one of two wins.
pub fn pickup(rec: &RunRecord, m: &LandMessage, now: i64) -> Pickup {
    if over(&rec.status) || rec.state == Some(LocalState::TakenOver) {
        return Pickup::Leave;
    }
    let same = rec
        .landing
        .as_ref()
        .is_some_and(|l| l.upload_key == m.upload_key);
    if rec.executor == Executor::Cloud {
        // The cloud has the run, and its work is still kept: the move that
        // was to put it on the branch never ended.
        let left = rec.lease.holder.is_empty()
            || ([MOVER, HOLDER].contains(&rec.lease.holder.as_str()) && rec.lease.until < now);
        return match same && left {
            true => Pickup::Move,
            false => Pickup::Leave,
        };
    }
    if !of_this_round(rec, m) {
        return Pickup::Leave;
    }
    if rec.lease.epoch == m.epoch {
        return Pickup::First;
    }
    // Released halfway, or its lease lapsed: whoever had it is gone. A person
    // who took the run over holds it under their own name.
    let left = rec.lease.holder.is_empty() || (rec.lease.holder == HOLDER && rec.lease.until < now);
    if same && rec.lease.epoch > m.epoch && left {
        return Pickup::Again;
    }
    Pickup::Leave
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::local_runs::lease::Lease;

    #[test]
    fn a_run_keeps_its_newest_commits_once_each() {
        let own = |n: usize| Own {
            repo: "fernway/shop".into(),
            base: format!("b{n}"),
            tip: format!("t{n}"),
        };
        let mut rec = RunRecord::default();
        for n in 0..MOST_OWN + 2 {
            let (field, kept) = with_own(&rec, own(n)).expect("a new one");
            assert_eq!(field, OWN);
            rec.own_commits = serde_json::from_str(kept.as_s().unwrap()).unwrap();
        }
        assert_eq!(rec.own_commits.len(), MOST_OWN);
        assert_eq!(rec.own_commits.last(), Some(&own(MOST_OWN + 1)));
        assert!(with_own(&rec, own(5)).is_none(), "kept already");
        let no_base = Own {
            base: String::new(),
            ..own(99)
        };
        assert!(
            with_own(&rec, no_base).is_none(),
            "where it ends isn't known"
        );
    }

    #[test]
    fn work_a_person_made_is_told_by_its_key() {
        use crate::local_runs::store::Tables;
        let key = |name| Tables::blob_key("TEAM#1", "R", 2, name);
        assert!(is_a_persons(&key(HANDED_COPY)) && is_a_persons(&key(GIVEN_BACK)));
        assert!(!is_a_persons(&key("upload-1")) && !is_a_persons(&key("checkpoint-1")));
    }

    fn message() -> LandMessage {
        LandMessage {
            team_id: "TEAM#1".into(),
            run_id: "R".into(),
            round: 1,
            epoch: 3,
            upload_key: "u-1".into(),
            regenerate: vec![],
            flags: vec![],
            cloud: String::new(),
            tries: 0,
        }
    }

    fn rec(epoch: u64, holder: &str, until: i64) -> RunRecord {
        RunRecord {
            status: "running".into(),
            executor: Executor::Local,
            round: 1,
            lease: Lease {
                epoch,
                holder: holder.into(),
                until,
            },
            landing: Some(message()),
            ..Default::default()
        }
    }

    #[test]
    fn the_sweep_has_the_same_limits() {
        let sweep = include_str!("../../../../lambda/stuck-run-cleanup/handler.py");
        assert!(sweep.contains(&format!("LANDING_MAX_SENDS = {MOST_SENDS}\n")));
        assert!(sweep.contains("LANDING_QUIET_SECONDS = 10 * 60\n"));
        assert_eq!(QUIET_SECS, 600);
        assert!(sweep.contains("LANDING_SLOW_SECONDS = [3600, 86400, 86400, 86400]\n"));
        assert_eq!(SLOW_SENDS, 4);
    }

    #[test]
    fn a_landing_goes_on_only_when_whoever_had_it_is_gone() {
        let m = message();
        assert_eq!(pickup(&rec(3, "local:mac", 200), &m, 100), Pickup::First);
        assert_eq!(pickup(&rec(3, "", 0), &m, 100), Pickup::First);
        assert_eq!(pickup(&rec(4, HOLDER, 200), &m, 100), Pickup::Leave);
        assert_eq!(pickup(&rec(4, HOLDER, 99), &m, 100), Pickup::Again);
        assert_eq!(pickup(&rec(5, "", 0), &m, 100), Pickup::Again);
        // A person has it, live or not.
        assert_eq!(pickup(&rec(4, "person:u1", 0), &m, 100), Pickup::Leave);
    }

    #[test]
    fn a_landing_that_is_done_or_over_is_left_alone() {
        let m = message();
        let mut r = rec(4, "", 0);
        r.landing = None;
        assert_eq!(pickup(&r, &m, 100), Pickup::Leave);
        let mut r = rec(4, "", 0);
        r.round = 2;
        assert_eq!(pickup(&r, &m, 100), Pickup::Leave);
        let mut r = rec(3, "", 0);
        for status in ["cancelled", "closed", "merged", "retried", "archived"] {
            r.status = status.into();
            assert_eq!(pickup(&r, &m, 100), Pickup::Leave, "{status}");
        }
        let mut r = rec(4, "", 0);
        r.state = Some(LocalState::TakenOver);
        assert_eq!(pickup(&r, &m, 100), Pickup::Leave);
    }

    /// Whoever moved the run on without its landing is done with it, also
    /// one that came back for the cloud's checks (`cloud`).
    #[test]
    fn a_landing_counts_only_at_the_epoch_it_was_kept_for() {
        for cloud in ["", "it was asleep"] {
            let m = LandMessage {
                cloud: cloud.into(),
                ..message()
            };
            let read = |epoch: u64, kept_for: Option<u64>| {
                let mut i: std::collections::HashMap<String, AttributeValue> = keep(&m, 100)
                    .into_iter()
                    .map(|(k, v)| (k.to_string(), v))
                    .collect();
                i.remove(EPOCH);
                if let Some(e) = kept_for {
                    let (k, v) = taken_along(e);
                    i.insert(k.into(), v);
                }
                i.insert("lease_epoch".into(), AttributeValue::N(epoch.to_string()));
                RunRecord::from_item(&i).landing
            };
            assert_eq!(read(3, Some(3)), Some(m.clone()));
            assert_eq!(read(5, Some(5)), Some(m.clone()));
            assert_eq!(read(4, Some(3)), None);
            assert_eq!(read(3, None), None);
        }
    }

    #[test]
    fn a_move_to_the_cloud_goes_on_while_its_work_is_kept() {
        let m = message();
        let cloud = |holder: &str, until| RunRecord {
            executor: Executor::Cloud,
            ..rec(5, holder, until)
        };
        assert_eq!(pickup(&cloud("", 0), &m, 100), Pickup::Move);
        assert_eq!(pickup(&cloud(MOVER, 99), &m, 100), Pickup::Move);
        assert_eq!(pickup(&cloud(MOVER, 200), &m, 100), Pickup::Leave);
        assert_eq!(pickup(&cloud("person:u1", 0), &m, 100), Pickup::Leave);
        let mut done = cloud("", 0);
        done.landing = None;
        assert_eq!(pickup(&done, &m, 100), Pickup::Leave);
        let mut over = cloud("", 0);
        over.status = "cancelled".into();
        assert_eq!(pickup(&over, &m, 100), Pickup::Leave);
    }
}
