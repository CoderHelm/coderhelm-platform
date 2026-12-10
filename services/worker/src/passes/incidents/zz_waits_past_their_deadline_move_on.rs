//! zz. Runs rested for days on a wait nobody moved. Runs waiting on a
//! question stayed past their reminder with nothing done, and finished
//! runs sat on a pull request in conflict. Only draft holds and check waits
//! had a deadline; a conflict, a review asking for changes, an approval and
//! a question had none.
//!
//! Guarantee: every such wait has a deadline and a next step. A conflict
//! is tried again by merging the base in, a review is asked for again, a
//! person is reminded once, and what is still waiting after that is
//! handed to the team with a note. Following the steps always reaches the
//! team, and a wait that has ended leaves no record.

use common::wait_deadline::{
    after, code_of, deadline_secs, next, plan, track, Escalation, Input, Step, KINDS, PERSON_SECS,
};

#[test]
fn a_question_waiting_for_days_is_reminded_then_handed_to_the_team() {
    // The shape: a needs_input run, days old, never reminded.
    let day = 24 * 3600;
    let now = 5 * day;
    let esc = track(None, "needs_input", 0);
    assert_eq!(next(&esc, now), Step::Remind);
    let esc = after(&esc, &Step::Remind, now);
    assert_eq!(next(&esc, now + PERSON_SECS), Step::HandToTeam);
}

#[test]
fn a_conflict_is_retried_and_never_left_to_rest() {
    let esc = track(None, "conflict", 0);
    let now = 3 * 24 * 3600;
    assert_eq!(next(&esc, now), Step::RetryConflict);
}

#[test]
fn every_wait_kind_has_a_deadline_and_ends_with_the_team() {
    for k in KINDS {
        assert!(deadline_secs(k).is_some(), "{k} has no deadline");
        let mut e = Escalation {
            code: (*k).into(),
            ..Default::default()
        };
        let mut now = 0;
        let mut told = false;
        for _ in 0..8 {
            now += deadline_secs(k).unwrap();
            let s = next(&e, now);
            told |= s == Step::HandToTeam;
            e = after(&e, &s, now);
        }
        assert!(told, "{k} never reaches the team");
    }
}

#[test]
fn a_wait_that_ended_names_no_code() {
    let standing = r#"{"code":"conflict","text":"","next":"","needs_person":false}"#;
    assert_eq!(code_of("completed", standing).as_deref(), Some("conflict"));
    assert_eq!(code_of("merged", standing), None);
    assert_eq!(code_of("completed", ""), None);
}

#[test]
fn the_sweep_runs_with_the_other_wait_sweeps() {
    let main = include_str!("../../main.rs");
    assert!(main.contains("passes::wait_deadline::sweep(&state)"));
}

#[test]
fn a_backlog_of_old_waits_is_one_message_and_a_person_gets_one_a_day() {
    let now = 90 * 24 * 3600;
    let codes = [
        "needs_person_approval",
        "needs_input",
        "auto_merge_off",
        "conflict",
    ];
    // The first sweep after the release: eighty waits weeks old, none recorded.
    let backlog: Vec<Input> = (0..80)
        .map(|n| Input {
            run_id: format!("r{n:03}"),
            code: codes[n % 4].into(),
            recorded: None,
            since: now - (20 + n as i64) * 24 * 3600,
            person: ["ann", "bo", "cy"][n % 3].into(),
            has_pr: true,
        })
        .collect();
    let first = plan(&backlog, now, &Default::default(), true);
    assert!(first.reminders.is_empty());
    assert!(
        first.messages() <= 1,
        "{} messages for a backlog",
        first.messages()
    );
    // What code can do (a conflict retried) sends nothing.
    assert!(!first.code_steps.is_empty());
    // A day later, with the waits now recorded, each person is told once.
    let recorded: Vec<Input> = backlog
        .iter()
        .map(|i| Input {
            recorded: first
                .records
                .iter()
                .find(|(id, _)| *id == i.run_id)
                .map(|(_, e)| e.clone()),
            ..i.clone()
        })
        .collect();
    let day2 = plan(&recorded, now + 2 * PERSON_SECS, &Default::default(), true);
    assert!(
        day2.reminders.len() <= 3,
        "one per person, not one per wait"
    );
    assert!(day2.messages() <= 4, "{} messages", day2.messages());
}
