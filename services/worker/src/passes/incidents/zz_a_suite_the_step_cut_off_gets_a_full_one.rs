//! zz. A repository's full test suite takes several minutes. It was started
//! late in a step because an average build would have fit, was stopped when
//! the step's time ran out, and counted as "the sandbox gave no result". The
//! coder was told to go on without it, and the fix was held for a check that
//! never finished.
//!
//! Guarantee: a check the step's end cut off is owed to the next step, the
//! same as one the step had no time to start, and it isn't started again in
//! the run without the most time a step can give. A command that finished is
//! planned by its own time, not by what other builds take. A check stopped
//! that way twice is the named blocker, so nothing goes round for ever.

use crate::clients::sandbox::{
    blocked_by, counted, stall_key, time_key, CheckOutcome, CheckTime, RecordChange, Stall,
    StallKind,
};
use std::time::Duration;

fn cut_off(hosts: &[&str]) -> CheckOutcome {
    let mut o = finished();
    o.ran = false;
    o.stall = Some(Stall {
        kind: StallKind::Deadline,
        hosts: hosts.iter().map(|h| h.to_string()).collect(),
        ..Default::default()
    });
    o
}

fn finished() -> CheckOutcome {
    crate::clients::sandbox::outcome_from_log(
        "===CODERHELM_CHECKS_START===\nok\n===CODERHELM_CHECKS_END exit=0===\n",
        "SUCCEEDED",
        &[],
    )
}

const MIN: fn(u64) -> Duration = |m| Duration::from_secs(m * 60);

#[test]
fn a_suite_cut_off_waits_for_a_step_with_its_full_time() {
    let o = cut_off(&[]);
    assert!(o.short_of_time());
    let t = CheckTime::after(&o, MIN(5)).unwrap();
    // The six and a half minutes that fit an average build don't fit it.
    assert!(!t.fits(Duration::from_secs(390)));
    // A fresh step does.
    assert!(t.fits(MIN(12)));
}

#[test]
fn a_command_that_finished_is_planned_by_its_own_time() {
    let t = CheckTime::after(&finished(), MIN(7)).unwrap();
    assert!(!t.fits(MIN(7)));
    assert!(t.fits(MIN(9)));
    // However long it took, a fresh step may run it.
    let long = CheckTime::after(&finished(), MIN(30)).unwrap();
    assert!(long.fits(MIN(12)));
}

#[test]
fn the_same_cut_twice_or_a_refused_host_is_not_owed_again() {
    let mut rec = None;
    let mut last = cut_off(&[]);
    for _ in 0..2 {
        let (change, o) = counted(rec.take(), cut_off(&[]), "first");
        let RecordChange::Keep(r) = change else {
            panic!("a stop is kept")
        };
        rec = Some(r);
        last = o;
    }
    assert!(!last.short_of_time(), "the second cut is the blocker");
    assert!(!blocked_by(rec.clone(), "first").unwrap().short_of_time());
    // Newer code is checked again, and its count starts at one.
    assert!(blocked_by(rec.clone(), "second").is_none());
    let (_, newer) = counted(rec, cut_off(&[]), "second");
    assert!(newer.short_of_time());
    assert!(!cut_off(&["api.fernway-pay.example"]).short_of_time());
    assert!(!finished().short_of_time());
}

#[test]
fn the_time_and_the_stops_are_kept_apart() {
    let src = crate::clients::sandbox::source_key("run-fernway", "c0ffee");
    let (t, s) = (time_key(&src, "pnpm test"), stall_key(&src, "pnpm test"));
    assert!(t.is_some() && s.is_some());
    assert_ne!(t, s);
    assert_ne!(t, time_key(&src, "pnpm lint"));
}

#[test]
fn every_run_of_the_checks_owes_what_the_step_cut_off() {
    let src = include_str!("../implement.rs");
    // The coder's command and its checks, each before the "no result" arm.
    let arms: Vec<_> = src
        .match_indices("Ok(o) if o.short_of_time() =>")
        .map(|(at, _)| &src[at..at + 900])
        .collect();
    assert_eq!(arms.len(), 2);
    assert!(arms[0].contains("self.owe(command)"));
    assert!(arms[1].contains("refused_for_time = true"));
    assert!(arms[1].contains("self.owe(OWED_CHECKS)"));
    // The comparison with the code before the fix.
    assert!(src.contains("Ok(None) => record.compare_owed = true"));
}
