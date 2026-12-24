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

use super::api::machines::Executor;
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
/// Who holds the run's lease while its work lands.
pub const HOLDER: &str = "cloud:land";

/// The fields that keep `m` on the run, for the write that accepts it.
pub fn keep(m: &LandMessage, now: i64) -> Vec<(&'static str, AttributeValue)> {
    vec![
        (
            FIELD,
            AttributeValue::S(serde_json::to_string(m).unwrap_or_default()),
        ),
        (SENDS, AttributeValue::N("0".into())),
        (SENT_AT, AttributeValue::N(now.to_string())),
        (BUILT, AttributeValue::S(String::new())),
    ]
}

/// The fields once the work landed, or the cloud went on from it.
pub fn done() -> Vec<(&'static str, AttributeValue)> {
    vec![
        (FIELD, AttributeValue::S(String::new())),
        (BUILT, AttributeValue::S(String::new())),
    ]
}

/// What to do with a landing that arrived.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pickup {
    /// Nobody started it.
    First,
    /// It was started and stopped halfway.
    Again,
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
    if !of_this_round(rec, m)
        || rec.executor != Executor::Local
        || crate::run_status::ended_by_person(&rec.status)
    {
        return Pickup::Leave;
    }
    if rec.lease.epoch == m.epoch {
        return Pickup::First;
    }
    let same = rec
        .landing
        .as_ref()
        .is_some_and(|l| l.upload_key == m.upload_key);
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
        r.status = "cancelled".into();
        assert_eq!(pickup(&r, &m, 100), Pickup::Leave);
        let mut r = rec(4, "", 0);
        r.executor = Executor::Cloud;
        assert_eq!(pickup(&r, &m, 100), Pickup::Leave);
    }
}
