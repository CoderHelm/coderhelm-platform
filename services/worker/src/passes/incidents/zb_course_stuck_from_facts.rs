//! zb. Work sat still and nobody was told: a run went quiet for hours, a
//! question waited a day for its answer, a pull request waited three days for
//! a review nobody was asked for, and an approved change was never merged.
//! Each was visible in records CoderHelm already kept; nothing read them
//! together.
//!
//! Guarantee: Navigator names each kind of stuck work from the facts, with the
//! reason in numbers and the one thing to do (ask a specific reviewer, retry or
//! answer the run, plan more, split, move out). The same facts do not flag a
//! run that is slow but still moving. The thresholds are the team's own when
//! its history is long enough and the defaults otherwise, and the reason says
//! which. Stuck detection shares For you's logic: the sprint's last two days
//! are decided by the same function, and a person's slice is the stuck items
//! that name them. Nothing is offered as an action on a ticket that is another
//! person's.

use common::course_facts::{
    Assignee, AssigneeKind, Board, ItemFacts, PrFacts, ReviewedFile, ReviewerCandidate, RunFacts,
    SprintFacts, Stage, Viewer,
};
use common::course_model::{Condition, RuleKind};
use common::course_stuck::{detect, forecast, StuckDetail, Thresholds};
use common::foryou_signals;

use super::za_course_order_from_the_code::item;

/// A Thursday, 12:00 UTC.
const NOW: i64 = 1_796_904_000;
const HOUR: i64 = 3_600;
const DAY: i64 = 86_400;

fn world(items: Vec<ItemFacts>) -> Board {
    Board {
        team: "team-acme".into(),
        viewer: Some(Viewer {
            login: "nam".into(),
            jira_account: Some("acct-nam".into()),
        }),
        items,
        ..Default::default()
    }
}

fn run(state: &str, last_event: i64) -> RunFacts {
    RunFacts {
        id: "run-1".into(),
        state: state.into(),
        started_at: NOW - 8 * HOUR,
        last_event_at: last_event,
        ..Default::default()
    }
}

fn kinds(s: &[StuckDetail]) -> Vec<(&str, &str)> {
    s.iter()
        .map(|s| (s.key.as_str(), s.kind.as_str()))
        .collect()
}

fn open_pr() -> PrFacts {
    PrFacts {
        repo: "acme/api".into(),
        number: 412,
        url: "https://github.example.test/acme/api/pull/412".into(),
        author: "coderhelm[bot]".into(),
        state: "open".into(),
        ready_at: NOW - 3 * DAY,
        checks: "green".into(),
        files: vec!["api/orders/list.ts".into()],
        ..Default::default()
    }
}

#[test]
fn a_run_with_no_events_for_over_the_threshold_is_stalled_and_a_slow_one_is_not() {
    let mut quiet = item("ACME-1", "Quiet run", Stage::Building);
    quiet.run = Some(run("running", NOW - 80 * 60));
    let mut slow = item("ACME-2", "Slow run", Stage::Building);
    slow.run = Some(run("running", NOW - 9 * 60));
    slow.run.as_mut().unwrap().step = 3;
    slow.run.as_mut().unwrap().steps_total = 9;
    let s = detect(&world(vec![quiet, slow]), NOW);
    assert_eq!(kinds(&s), vec![("ACME-1", "run_stalled")]);
    assert!(
        s[0].reason.contains("no progress for 1 h 20 min"),
        "{}",
        s[0].reason
    );
    assert_eq!(s[0].action.as_ref().unwrap().kind, "retry");
}

#[test]
fn a_team_whose_runs_pause_for_hours_is_not_flagged_at_the_default() {
    let mut f = world(vec![]);
    f.history.run_gap_secs = vec![2 * HOUR; 12];
    let th = Thresholds::learn(&f.history);
    assert!(th.run_stall.from.starts_with("learned from 12"));
    let mut i = item("ACME-1", "Long compile", Stage::Building);
    i.run = Some(run("running", NOW - 80 * 60));
    f.items = vec![i];
    assert!(detect(&f, NOW).is_empty());
}

#[test]
fn a_question_unanswered_over_four_weekday_hours_names_what_it_waits_for() {
    let mut i = item("ACME-1", "Needs an answer", Stage::Building);
    let mut r = run("needs_input", NOW - 30 * 60);
    r.waiting_since = NOW - 6 * HOUR;
    r.waiting_action = "Answer 2 questions on the run page".into();
    i.run = Some(r);
    let s = detect(&world(vec![i]), NOW);
    assert_eq!(kinds(&s), vec![("ACME-1", "needs_input_unanswered")]);
    assert!(s[0].reason.contains("Answer 2 questions on the run page"));
    assert_eq!(s[0].action.as_ref().unwrap().kind, "answer");
}

#[test]
fn a_pull_request_waiting_a_working_day_for_review_names_who_to_ask_and_why() {
    let mut i = item("ACME-1", "Waiting", Stage::InReview);
    i.prs = vec![open_pr()];
    let mut f = world(vec![i]);
    let reviewed = |at| {
        vec![ReviewedFile {
            repo: "acme/api".into(),
            path: "api/orders/list.ts".into(),
            pr: 388,
            at,
        }]
    };
    f.reviewers = vec![
        ReviewerCandidate {
            login: "dana".into(),
            waiting: 4,
            reviewed: reviewed(NOW - DAY),
        },
        ReviewerCandidate {
            login: "lee".into(),
            waiting: 1,
            reviewed: reviewed(NOW - 9 * DAY),
        },
    ];
    let s = detect(&f, NOW);
    assert_eq!(kinds(&s), vec![("ACME-1", "review_waiting")]);
    let a = s[0].action.as_ref().unwrap();
    assert_eq!(
        (a.kind.as_str(), a.payload["reviewer"].as_str()),
        ("ask_review", Some("lee"))
    );
    let why: Vec<&str> = s[0].evidence.iter().map(|e| e.text.as_str()).collect();
    assert!(
        why.iter()
            .any(|t| t.contains("lee reviewed api/orders/list.ts in acme/api#388")),
        "{why:?}"
    );
    assert!(
        why.iter()
            .any(|t| t.contains("lee has 1 review waiting (dana has 4)")),
        "{why:?}"
    );
}

#[test]
fn red_checks_with_no_push_since_are_stuck_and_a_push_clears_them() {
    let mut p = open_pr();
    p.ready_at = NOW - 2 * HOUR;
    p.checks = "red".into();
    p.red_since = NOW - 6 * HOUR;
    p.last_push_at = NOW - 7 * HOUR;
    p.failing = vec!["unit-tests".into()];
    let mut i = item("ACME-1", "Red", Stage::InReview);
    i.prs = vec![p.clone()];
    assert_eq!(
        kinds(&detect(&world(vec![i.clone()]), NOW)),
        vec![("ACME-1", "checks_red")]
    );
    p.last_push_at = NOW - 2 * HOUR;
    i.prs = vec![p];
    assert!(detect(&world(vec![i]), NOW).is_empty());
}

#[test]
fn approved_and_green_for_a_working_day_and_a_dropped_queue_entry_are_stuck() {
    let mut a = open_pr();
    a.ready_at = NOW - HOUR;
    a.approved = true;
    a.approved_at = NOW - 2 * DAY;
    let mut approved = item("ACME-1", "Approved", Stage::InReview);
    approved.prs = vec![a];
    let mut q = open_pr();
    q.ready_at = NOW - HOUR;
    q.left_queue = Some("a required check failed in the queue".into());
    let mut queued = item("ACME-2", "Queue", Stage::InReview);
    queued.prs = vec![q];
    let s = detect(&world(vec![approved, queued]), NOW);
    let k = kinds(&s);
    assert!(k.contains(&("ACME-1", "approved_not_merged")), "{k:?}");
    assert!(k.contains(&("ACME-2", "merge_queue_failed")), "{k:?}");
}

#[test]
fn in_progress_for_two_working_days_with_nothing_behind_it_is_stuck() {
    let mut i = item("ACME-1", "Quiet ticket", Stage::Ready);
    i.assignee = Assignee {
        kind: AssigneeKind::Person,
        name: "Nam".into(),
        account_id: "acct-nam".into(),
        login: "nam".into(),
    };
    i.in_progress_since = NOW - 3 * DAY;
    let s = detect(&world(vec![i.clone()]), NOW);
    assert_eq!(kinds(&s), vec![("ACME-1", "no_activity")]);
    // A run exists: not stuck for lack of one.
    i.run = Some(run("running", NOW - 60));
    assert!(detect(&world(vec![i]), NOW).is_empty());
}

#[test]
fn the_sprints_last_two_days_use_for_yous_own_rule() {
    let mut i = item("ACME-1", "Late", Stage::Ready);
    i.jira_category = "new".into();
    i.assignee = Assignee::default();
    let mut f = world(vec![i]);
    f.sprint = Some(SprintFacts {
        id: "9".into(),
        name: "Sprint 9".into(),
        start: NOW - 9 * DAY,
        end: NOW + DAY,
    });
    let s = detect(&f, NOW);
    let r = s.iter().find(|s| s.kind == "sprint_risk").expect("at risk");
    // The same function For you's sprint_risk item runs, on the same inputs.
    let t = foryou_signals::RiskTicket {
        key: "ACME-1".into(),
        category: "new".into(),
        secs_left: DAY,
        ..Default::default()
    };
    assert_eq!(foryou_signals::sprint_risk_days(&t, false), Some(1));
    assert!(r.reason.contains("ends in 1 day"));
    assert_eq!(foryou_signals::sprint_risk_days(&t, true), None);
}

#[test]
fn a_ticket_waiting_on_stuck_work_shows_the_chain_and_what_frees_it() {
    use common::course_facts::ExistingRule;
    let mut a = item("ACME-239", "Migration", Stage::Building);
    a.run = Some(run("running", NOW - 3 * HOUR));
    let b = item("ACME-247", "List", Stage::Ready);
    let c = item("ACME-250", "Footer", Stage::Ready);
    let mut f = world(vec![a, b, c]);
    let rule = |s: &str, o: &str| ExistingRule {
        id: format!("{s}>{o}"),
        subject: s.into(),
        kind: RuleKind::StartAfter,
        object: Some(o.into()),
        condition: Some(Condition::Merged),
        binding: true,
        met: false,
    };
    f.rules = vec![rule("ACME-247", "ACME-239"), rule("ACME-250", "ACME-247")];
    let s = detect(&f, NOW);
    let c = s
        .iter()
        .find(|s| s.key == "ACME-250")
        .expect("two links down");
    assert_eq!(c.kind, "blocked_on_stuck");
    assert!(
        c.reason.contains("ACME-247, which waits on ACME-239"),
        "{}",
        c.reason
    );
    assert_eq!(
        c.action.as_ref().unwrap().kind,
        "retry",
        "the fix is the stuck run's"
    );
}

#[test]
fn the_forecast_never_fills_a_thin_history_with_a_guess() {
    let mut f = world(vec![
        item("ACME-1", "Done", Stage::Merged),
        item("ACME-2", "In review", Stage::InReview),
    ]);
    f.sprint = Some(SprintFacts {
        id: "9".into(),
        name: "Sprint 9".into(),
        start: NOW - 5 * DAY,
        end: NOW + 5 * DAY,
    });
    let fc = forecast(&f, NOW);
    assert_eq!((fc.likely_done, fc.total), (1, 2));
    assert!(fc.at_risk.is_empty());
    assert_eq!(fc.unknown.len(), 1);
    assert!(fc.unknown[0].reason.contains("not enough history"));
}

#[test]
fn a_person_sees_their_slice_of_the_same_stuck_list() {
    let mut mine = item("ACME-1", "Mine", Stage::Building);
    mine.assignee = Assignee {
        kind: AssigneeKind::Person,
        name: "Sam".into(),
        account_id: "acct-sam".into(),
        login: "sam".into(),
    };
    let mut r = run("needs_input", NOW - 30 * 60);
    r.waiting_since = NOW - 6 * HOUR;
    mine.run = Some(r);
    let mut other = item("ACME-2", "Theirs", Stage::Building);
    other.run = Some(run("running", NOW - 2 * HOUR));
    let s = detect(&world(vec![mine, other]), NOW);
    assert_eq!(s.len(), 2, "the team's view has both");
    let sam = foryou_signals::course_items("sam", &s, &[]);
    assert_eq!(sam.len(), 1);
    assert_eq!(sam[0]["where"], "ACME-1");
    assert_eq!(sam[0]["kind"], "needs_input_unanswered");
    assert!(foryou_signals::course_items("dana", &s, &[]).is_empty());
}

#[test]
fn nothing_is_an_action_on_a_ticket_that_is_someone_elses() {
    let mut i = item("ACME-1", "Sam's", Stage::Building);
    i.assignee = Assignee {
        kind: AssigneeKind::Person,
        name: "Sam".into(),
        account_id: "acct-sam".into(),
        login: "sam".into(),
    };
    let mut r = run("needs_input", NOW - 30 * 60);
    r.waiting_since = NOW - 6 * HOUR;
    i.run = Some(r);
    let s = detect(&world(vec![i.clone()]), NOW);
    let a = s[0].action.as_ref().unwrap();
    assert_eq!(
        a.kind, "nudge",
        "the viewer may tell Sam, not answer for Sam"
    );
    assert_eq!(a.payload["to"], "sam");
    // A viewer matched to Sam but not proven: still no action.
    let mut f = world(vec![i]);
    f.viewer = Some(Viewer {
        login: "sam".into(),
        jira_account: None,
    });
    assert_eq!(detect(&f, NOW)[0].action.as_ref().unwrap().kind, "nudge");
}
