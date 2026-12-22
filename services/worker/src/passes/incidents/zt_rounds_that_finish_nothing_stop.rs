//! zt. A large ticket's planned-work rounds each pushed some files and
//! finished no task, round after round, and most of the ticket's money went
//! there. The proof of its tests ran the first few changed test files only.
//! And its pull request's preview and device tests never ran, with nothing
//! on the page saying why.
//!
//! Guarantee: a second planned-work round in a row that finishes no task
//! stops the work and says so. Every changed test file of an ordinary
//! change is run. The run page says once which checks didn't run and what
//! starts them, and CoderHelm starts no device test by itself.

use crate::passes::finish_planned::{next, next_round, Next, Ran};
use common::e2e::workflow_gate::{LabelGated, Skipped};
use common::run_round::{Kind, Round};

#[test]
fn a_second_round_that_finishes_no_task_stops_the_work() {
    let now = chrono::Utc::now();
    let open: Vec<String> = ["the list page", "its empty state"]
        .map(str::to_string)
        .to_vec();
    let first = Round::start(Kind::PlannedWork, 4, "", "", false, now);
    let pushed = Ran::Finished { files: 5 };
    assert_eq!(
        next(&open, Some(&open), &pushed, &[], &first),
        Next::Again { stalled: 1 }
    );
    let second = next_round(&first, &open, 1, &[], now);
    let Next::Stop(why) = next(&open, Some(&open), &pushed, &[], &second) else {
        panic!("a second round with nothing finished goes on");
    };
    assert!(why.contains("rounds 4 and 5 finished no task"), "{why}");
    assert!(why.contains("- the list page"), "{why}");
    // One task finished in between: the work goes on.
    assert_eq!(
        next(&open, Some(&open[..1]), &pushed, &[], &second),
        Next::Again { stalled: 0 }
    );
}

#[test]
fn an_ordinary_changes_test_files_all_run() {
    const { assert!(crate::passes::habits_check::MAX_TEST_FILES >= 20) };
}

#[test]
fn the_page_says_which_checks_didnt_run_and_what_starts_them() {
    let s = Skipped {
        draft_gated: vec!["Preview".into()],
        label_gated: vec![LabelGated {
            check: "Device tests".into(),
            any: vec!["devices-ios".into(), "devices-android".into()],
            ..Default::default()
        }],
        ..Default::default()
    };
    let line = s.not_run_line().unwrap();
    assert!(line.contains("Preview"), "{line}");
    assert!(line.contains("once this pull request is ready"), "{line}");
    assert!(
        line.contains("`devices-ios` or `devices-android`"),
        "{line}"
    );
    assert!(line.ends_with("CoderHelm didn't start them."), "{line}");
    assert_eq!(Skipped::default().not_run_line(), None);
}
