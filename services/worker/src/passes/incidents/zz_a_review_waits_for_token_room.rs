//! zz. A team's monthly token limit was used up and a push was waiting for
//! its review. The refused model call was read as a failure of the review:
//! it was sent again two minutes later, folded into the review queued for
//! the end of the pull request's window, and the folded job started its
//! count of tries at none. So the same refusal came back every ten minutes,
//! for hours, and the review never reached its last try.
//!
//! Guarantee: a review the team's limit refuses waits for room. It spends no
//! try, is sent by the stuck-review sweep once the limit has room (never
//! before), and a person who asked is told when. A review that fails for any
//! other reason keeps its count of tries when it folds, so it always ends.

use crate::models::ReviewMessage;
use crate::passes::review_gate::collapsed_message;
use crate::passes::review_pr::{
    failure_plan, gave_up_note, retry_message, room_wait, room_wait_note, FailurePlan,
};
use crate::passes::review_sweep::{
    again, sweep_claim, waits_for_room, FailureNote, ReviewRecord, ROOM_AGAIN,
};
use common::token_room::PauseKind;

const HEAD: &str = "a1b2c3d4";
const MONTH: &str = "the model call failed: Monthly cache write tokens limit reached (24.0M of \
     24M). New model calls are stopped until the month turns or an admin raises the limit in \
     Settings, Token limits.";

fn at(t: &str) -> chrono::DateTime<chrono::Utc> {
    t.parse().unwrap()
}

fn push() -> ReviewMessage {
    serde_json::from_value(serde_json::json!({
        "team_id": "TEAM#t1",
        "installation_id": 7,
        "repo_owner": "acme",
        "repo_name": "web",
        "pr_number": 42,
        "head_sha": HEAD,
        "label": "",
        "trigger": "synchronize",
        "dedup_key": format!("head#{HEAD}"),
    }))
    .unwrap()
}

fn held(noted: &str) -> FailureNote {
    FailureNote {
        head_sha: HEAD.into(),
        waits_for_room: true,
        updated_at: noted.into(),
        ..Default::default()
    }
}

#[test]
fn a_refused_review_waits_for_the_limit_and_is_no_failure() {
    let p = room_wait(MONTH, at("2026-10-24T09:00:00Z")).expect("the month's limit");
    assert_eq!(p.kind, PauseKind::TokenLimit);
    assert_eq!(p.resumes(), Some(at("2026-11-01T00:00:00Z")));
    // The reviewer's own daily limit waits the same way, for the day.
    let day = common::token_watch::refusal_text("The reviewer", 20.0);
    let p = room_wait(&day, at("2026-10-24T09:00:00Z")).expect("the day's limit");
    assert_eq!(p.kind, PauseKind::DailyLimit);
    // Any other error is still retried.
    assert!(room_wait("model API 529 overloaded", at("2026-10-24T09:00:00Z")).is_none());
}

#[test]
fn the_sweep_sends_it_once_there_is_room_and_not_before() {
    let note = held("2026-10-24T09:00:00Z");
    let soon = at("2026-10-24T09:01:00Z");
    assert_eq!(again(&[], Some(&note), HEAD, soon, false), None);
    let days = at("2026-10-30T09:00:00Z");
    assert_eq!(again(&[], Some(&note), HEAD, days, false), None);
    // Room again, a minute later or a week later: sent, for the newest
    // commit even when a push came in the meantime.
    assert_eq!(again(&[], Some(&note), HEAD, soon, true), Some(ROOM_AGAIN));
    assert_eq!(
        again(&[], Some(&note), "c0ffee1", days, true),
        Some(ROOM_AGAIN)
    );
    // A review stored since answers it.
    let since = ReviewRecord {
        verdict: "APPROVE".into(),
        posted_as: "APPROVE".into(),
        created_at: "2026-10-24T10:00:00Z".into(),
        ..Default::default()
    };
    assert!(!waits_for_room(&[since], Some(&note)));
    // Refused again on the same commit: a second wait is sent again too.
    let claim = |n: &FailureNote| sweep_claim("acme/web", 42, HEAD, ROOM_AGAIN, &n.updated_at);
    assert_ne!(claim(&note), claim(&held("2026-10-24T11:00:00Z")));
    assert_eq!(claim(&note), claim(&held("2026-10-24T09:00:00Z")));
}

#[test]
fn a_person_who_asked_is_told_when_and_never_blames_the_review() {
    let p = room_wait(MONTH, at("2026-10-24T09:00:00Z")).unwrap();
    let review = room_wait_note(false, &p);
    assert!(review.contains("Nov 1, 00:00 UTC"), "{review}");
    assert!(review.contains("an admin raises the limit"), "{review}");
    assert!(review.contains("no need to ask again"), "{review}");
    let question = room_wait_note(true, &p);
    assert!(question.contains("please ask again"), "{question}");
    for note in [review, question] {
        assert!(!note.contains("CoderHelm's side"), "{note}");
        assert!(!note.contains("didn't finish"), "{note}");
    }
}

#[test]
fn a_review_that_keeps_failing_ends_though_each_retry_folds() {
    // The day's shape: every retry lands inside the pull request's window
    // and folds into the review queued for its end.
    let mut m = push();
    let mut tries = 1;
    while let FailurePlan::Retry { delay_secs } = failure_plan(m.attempt) {
        let (retry, _) = retry_message(&m, HEAD, delay_secs);
        m = collapsed_message(&retry, 1, 1_000 + i64::from(tries) * 600);
        tries += 1;
        assert!(tries < 10, "the review never reaches its last try");
    }
    assert_eq!(tries, 4);
    assert!(gave_up_note(&m, HEAD, "model API 529 overloaded", 1_000).contains("4 tries"));
    // A push's own job folds with every try ahead of it.
    assert_eq!(collapsed_message(&push(), 1, 1_000).attempt, 0);
}
