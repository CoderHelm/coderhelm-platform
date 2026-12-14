//! zz. A ticket run's pull request had its CI green and its change done
//! early. The run then went back and forth between its review and fix
//! rounds for hours. Its last review held the merge on one earlier thread,
//! although that review's model approved and found nothing blocking; the
//! thread was a product question the run had already answered in the
//! description. A fix round's change was refused because it undid an
//! earlier review fix: two reviews had asked for opposite changes. The run
//! ended "completed" with its pull request still a draft. The run page
//! said "CoderHelm is fixing 1 finding" and that it would mark the pull
//! request ready "once the check passes", but no round and no check were
//! running. Each sweep sent the finished run back to a review that never
//! came, and the PR watch started fix work again after the run ended.
//!
//! Guarantees: a run that ended runs no fix round, and its own review never
//! keeps its pull request a draft. The findings still listed become review
//! notes, the pull request is marked ready, and its reviewer and the people
//! on it decide. The run's status is the one source of truth for "is a
//! round running" (the ready decision, the PR watch and the merge standing
//! read it), and nothing says CoderHelm is fixing anything when no round
//! runs. A review whose model approves, with nothing blocking and no failed
//! check, never requests changes on an earlier thread alone. A fix that
//! would undo an earlier review fix is kept open for people. A pull request
//! a person must decide on stays a draft, with that one reason in one line.
//! The draft sweep catches up pull requests already stuck this way.

use crate::passes::own_review;
use crate::passes::own_review_ledger::{Ledger, Settled, UNDO_WHY};
use crate::passes::pr_watch::{is_working, Act, Performed};
use crate::passes::ready::{decide, sweep_step, Candidate, Ci, Decision, Facts, SweepStep};
use crate::passes::review_policy::{earlier_thread_holds, earlier_threads_hold, named_holding};
use crate::passes::review_verdict::Verdict;
use common::draft_hold::DraftHold;
use common::merge_standing;
use common::run_status::{AWAITING_CI, COMPLETED, NEEDS_INPUT};

const HEAD: &str = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678";
const FINDING: &str = "A plan marked legacy could be hidden too (`web/src/pricing/plans.tsx:30`)";

/// The description of the invented pull request: its own review still lists
/// one finding under "Open review findings".
fn held_body() -> String {
    format!(
        "Hides archived plans from the pricing page.\n\n{}\n\n## Checks\nAll green.",
        own_review::section_with(&[FINDING.to_string()], &[])
    )
}

fn draft(body: &str) -> Facts {
    Facts {
        draft: true,
        body: body.to_string(),
        title: "Hide archived plans from the pricing page".into(),
        head: HEAD.into(),
        ci: Ci {
            green: true,
            why: String::new(),
        },
        ..Default::default()
    }
}

#[test]
fn the_replayed_run_ends_with_its_pull_request_ready() {
    let body = held_body();
    assert!(
        own_review::hold(&body).is_some(),
        "its review holds the draft"
    );
    // Before: the ended run's decision waited on a round nothing ran.
    let mut before = draft(&body);
    before.own_fixing = true;
    assert!(matches!(decide(&before), Decision::Wait { .. }));
    // Now: the run's own completion decides (`finishing`), and later the
    // sweep and the PR watch read the finished status. Either way it ended.
    assert!(own_review::run_ended(AWAITING_CI, true));
    assert!(own_review::run_ended(COMPLETED, false));
    assert!(
        !own_review::run_ended(AWAITING_CI, false),
        "a run still working may take a round"
    );
    let settled = own_review::settle_as_notes(&body, own_review::ENDED_WHY);
    assert!(own_review::hold(&settled).is_none(), "{settled}");
    assert!(own_review::listed(&settled).is_empty());
    assert!(settled.contains(own_review::NOTES_HEADING));
    assert!(settled.contains("kept open for the reviewer"));
    assert!(settled.contains("A plan marked legacy could be hidden too"));
    assert!(
        settled.contains("## Checks"),
        "the rest of the description is kept"
    );
    match decide(&draft(&settled)) {
        Decision::Ready { .. } => {}
        other => panic!("{other:?}"),
    }
    // Idempotent: a second settle changes nothing.
    assert_eq!(
        own_review::settle_as_notes(&settled, own_review::ENDED_WHY),
        settled
    );
}

#[test]
fn notes_already_listed_keep_one_section() {
    let body = format!(
        "Intro.\n\n{}\n\n## Checks\nGreen.",
        own_review::section_with(
            &[FINDING.to_string()],
            &["Could cache this (`a.ts:3`)".into()]
        )
    );
    let settled = own_review::settle_as_notes(&body, own_review::ENDED_WHY);
    assert_eq!(
        settled.matches(own_review::NOTES_HEADING).count(),
        1,
        "{settled}"
    );
    let notes = settled.find(own_review::NOTES_HEADING).unwrap();
    let checks = settled.find("## Checks").unwrap();
    let item = settled.find("A plan marked legacy").unwrap();
    assert!(notes < item && item < checks, "{settled}");
    assert!(settled.contains("Could cache this"));
}

#[test]
fn a_person_must_decide_keeps_the_draft_with_one_line() {
    let mut f = draft(&held_body());
    f.put_back_by = Some("a-teammate".into());
    match decide(&f) {
        Decision::Held { reasons } => {
            assert_eq!(reasons.len(), 1);
            let line = reasons[0].line();
            assert!(!line.contains('\n'), "{line}");
            assert!(line.contains("a-teammate"), "{line}");
            assert!(
                !reasons[0].todo.trim().is_empty(),
                "what to do is never empty"
            );
        }
        other => panic!("{other:?}"),
    }
}

fn hold(json: serde_json::Value) -> DraftHold {
    serde_json::from_value(json).unwrap()
}

#[test]
fn the_catch_up_sweep_takes_only_drafts_stuck_on_a_finished_run() {
    let now = chrono::Utc::now();
    let recent = now.to_rfc3339();
    let stuck = Candidate {
        team_id: "t".into(),
        run_id: "r".into(),
        status: COMPLETED.into(),
        owner: "acme".into(),
        repo: "web".into(),
        pr: 7,
        installation_id: 1,
        hold: Some(hold(serde_json::json!({
            "kind": "waiting",
            "reasons": [{"what": own_review::fixing_why(1)}],
            "since": recent, "checked_at": recent, "head": HEAD, "version": "older-code"
        }))),
    };
    // Written by older code: decided again on the first sweep after the
    // release, whatever its age.
    assert_eq!(sweep_step(&stuck, now, "this-code"), SweepStep::Decide);
    // A run still working is not the sweep's.
    let mut working = stuck.clone();
    working.status = AWAITING_CI.into();
    assert_eq!(sweep_step(&working, now, "this-code"), SweepStep::Skip);
    // A held draft a person must act on is only looked at.
    let mut person = stuck.clone();
    person.status = NEEDS_INPUT.into();
    person.hold = Some(hold(serde_json::json!({
        "kind": "held",
        "reasons": [{"what": "`a-teammate` put it back to draft", "todo": "Mark it ready."}],
        "since": recent, "checked_at": recent, "version": "this-code"
    })));
    assert_eq!(sweep_step(&person, now, "this-code"), SweepStep::Peek);
}

#[test]
fn an_ended_run_never_reads_as_working_or_promises_a_round() {
    // The PR watch on a finished run: settling its findings is not work.
    assert!(!is_working(
        &Act::FixFindings,
        Performed::Settled,
        COMPLETED
    ));
    assert!(is_working(&Act::Nothing, Performed::Settled, AWAITING_CI));
    let f = merge_standing::Facts {
        draft: false,
        head: HEAD.into(),
        reviewer_on: true,
        own_verdict: Some(("REQUEST_CHANGES".into(), HEAD.into())),
        working: false,
        auto_merge: true,
        ..Default::default()
    };
    let s = merge_standing::decide("acme/web", &f);
    assert_eq!(s.code, "review_changes_requested");
    assert!(!s.needs_person);
    assert!(!s.text.contains("next fix round"), "{}", s.text);
    assert!(s.text.contains("review notes"), "{}", s.text);
    let line = common::waiting_line::line(&common::waiting_line::Inputs {
        pr: 7,
        standing: Some(&s),
        ..Default::default()
    });
    assert!(!line.contains("next fix round"), "{line}");
    assert!(!common::waiting_line::names_a_person(&line), "{line}");
    let busy = merge_standing::decide("acme/web", &merge_standing::Facts { working: true, ..f });
    assert_eq!(busy.code, "fixing_review");
}

#[test]
fn an_approving_review_with_nothing_blocking_never_requests_changes_on_an_earlier_thread() {
    let earlier =
        "**Could a plan marked legacy be hidden too?**\n\nThe rule hides any plan with no price.";
    assert!(crate::passes::review_agent::thread_holds_merge(earlier));
    // The model approved, nothing of this review holds, no check failed.
    let hold = earlier_threads_hold("APPROVE", 0, false);
    assert!(!hold);
    let open: Vec<(String, u64, String)> =
        vec![("web/src/pricing/plans.tsx".into(), 30, earlier.to_string())]
            .into_iter()
            .filter(|(_, _, b)| earlier_thread_holds(b, hold))
            .collect();
    let v = Verdict::from_holding(named_holding(&[], &open, &[], false, &[], &[]));
    assert_eq!(v.event(), "APPROVE");
    // Anything that holds now, and the earlier thread holds with it.
    assert!(earlier_threads_hold("APPROVE", 1, false));
    assert!(earlier_threads_hold("APPROVE", 0, true));
    assert!(earlier_threads_hold("REQUEST_CHANGES", 0, false));
    // A required rule's thread is a rule, never a judgment: it still holds.
    let required = format!("{earlier}\n{}", crate::passes::review_rules::REQUIRED_MARK);
    assert!(earlier_thread_holds(&required, false));
}

#[test]
fn a_fix_that_would_undo_an_earlier_review_fix_is_kept_open_for_people() {
    let mut l = Ledger::default();
    let open = vec![FINDING.to_string()];
    l.observe(&open, "");
    l.start_round(&open);
    assert_eq!(l.keep_undoing_open(), 1);
    assert!(matches!(
        l.settled_item(FINDING),
        Some(Settled::KeptOpen { why }) if why == UNDO_WHY
    ));
    assert_eq!(l.keep_undoing_open(), 0, "once");
}
