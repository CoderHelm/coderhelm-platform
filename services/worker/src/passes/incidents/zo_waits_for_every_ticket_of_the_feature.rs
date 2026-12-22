//! zo. A ticket held the end-to-end tests and the rollout of a feature whose
//! screens other tickets' runs were still building. The planner said so and
//! recommended waiting. The plan check knew a fixed list of wordings and
//! ticket keys only: "haven't been built" and "only in the open PR" weren't
//! on it, and nobody had named the other tickets by key. So the plan was
//! rejected as one that "waits for nothing", planned again at a cost
//! and ended failed. Every try, and every later sweep,
//! wrote the same long line, cut in the middle of a word and ending in "the
//! run goes on by itself" on a run that had failed.
//!
//! Guarantee: a target that isn't built yet is read by what the sentence
//! means, or from the planner's own list. The run waits, in one line, for
//! every open ticket on the same feature and every open pull request named,
//! spends nothing while it waits, and plans again only when all of them
//! merged. A run left failed this way is set waiting by the sweep. A
//! failure of CoderHelm's own is said once and says what really follows.

use super::fixture::*;
use crate::passes::recover::waits_for_another_change;
use common::change_wait::{self as cw, Dependency, OtherWork, Settled, Sources};
use common::run_recovery as rr;

const CAUSE: &str = "This ticket covers the end-to-end tests and the rollout of a feature whose \
    screens and gateway endpoint haven't been built; the spec is only in the open PR #40.";
const CAUSE_AGAIN: &str = "The gift card feature that this ticket tests and releases does not \
    exist on `main` yet. Its spec is only in open PR #40.";
const TICKET: &str = "FERN-15";
const TITLE: &str = "Gift cards: end-to-end tests and release";

fn sibling(ticket: &str, pr: u64, status: &str) -> OtherWork {
    OtherWork {
        ticket: ticket.into(),
        run_id: format!("R-{ticket}"),
        repo: "fernway/app".into(),
        pr,
        status: status.into(),
        waits_on: Vec::new(),
    }
}

fn wait_for(cause: &str, siblings: &[OtherWork]) -> Option<Dependency> {
    cw::find(
        &Sources {
            cause,
            ticket_text: TITLE,
            own_ticket: TICKET,
            siblings,
            pulls: &cw::pull_refs(cause, "fernway/app"),
            ..Default::default()
        },
        "t0",
    )
}

#[test]
fn it_waits_for_every_ticket_of_the_feature_and_the_open_pull_request() {
    let siblings = [
        sibling("FERN-11", 41, "failed"),
        sibling("FERN-12", 0, "running"),
        sibling("FERN-13", 43, "completed"),
        // Merged or closed already, its own older run, and a ticket that
        // waits for this one: none is waited for.
        sibling("FERN-10", 39, "merged"),
        sibling("FERN-9", 38, "closed"),
        sibling(TICKET, 0, "running"),
        OtherWork {
            waits_on: vec![TICKET.into()],
            ..sibling("FERN-16", 0, "awaiting_change")
        },
    ];
    for cause in [CAUSE, CAUSE_AGAIN] {
        let dep = wait_for(cause, &siblings).expect("something to wait for");
        assert_eq!(
            cw::note(&dep),
            "Waiting for FERN-11, FERN-12, FERN-13 and fernway/app#40 to merge; this run \
             continues by itself after that."
        );
    }
    assert_eq!(cw::feature_of(TITLE).as_deref(), Some("Gift cards"));
}

#[test]
fn it_goes_on_only_when_all_of_them_merged() {
    let mut dep = wait_for(
        CAUSE,
        &[
            sibling("FERN-11", 41, "awaiting_ci"),
            sibling("FERN-12", 42, "running"),
        ],
    )
    .unwrap();
    dep.noted = true;
    let whole = dep.clone();
    // The pull requests merge one by one, in any order.
    for (merged, left) in [(1, 2), (0, 1)] {
        let each = dep
            .parts()
            .into_iter()
            .enumerate()
            .map(|(i, p)| {
                let settled = cw::settle(
                    Some(if i == merged {
                        ("closed", true)
                    } else {
                        ("open", false)
                    }),
                    None,
                );
                (p, settled)
            })
            .collect();
        let (now, settled) = cw::settle_all(&dep, each);
        assert_eq!(settled, Settled::Waiting);
        assert_eq!(now.parts().len(), left);
        // The ticket is not told again.
        assert!(!cw::should_note(Some(&whole), &now));
        assert!(cw::moved_is(&now, "fernway/app", now.parts()[0].pr));
        dep = now;
    }
    let each = vec![(dep.clone(), cw::settle(Some(("closed", true)), None))];
    assert_eq!(cw::settle_all(&dep, each).1, Settled::Merged);
}

#[test]
fn the_planners_own_list_needs_no_wording() {
    let d = crate::passes::fix_location::parse(
        "```fix_location.json\n{\"fix_location\": \"outside_code\", \"cause\": \"Two tickets come \
         first.\", \"waits_for\": [\"FERN-11\", \"fernway/api#7\"]}\n```",
    )
    .expect("the block reads");
    assert_eq!(d.waits_for, vec!["FERN-11", "fernway/api#7"]);
    let listed = d.waits_for.join("\n");
    let dep = cw::find(
        &Sources {
            cause: &d.cause,
            listed: &listed,
            own_ticket: TICKET,
            work: &[sibling("FERN-11", 41, "running")],
            pulls: &cw::pull_refs(&listed, "fernway/app"),
            ..Default::default()
        },
        "t0",
    )
    .unwrap();
    assert_eq!(dep.label(), "FERN-11 and fernway/api#7");
}

#[test]
fn a_run_left_failed_this_way_is_set_waiting_by_the_sweep() {
    let error = format!(
        "CoderHelm couldn't write a usable plan for this ticket: the plan stopped on a change \
         outside the code that leaves nothing for a person and waits for nothing ({CAUSE}), \
         after asking the planner again."
    );
    let item = run_item(&[
        ("team_id", s("TEAM#t1")),
        ("run_id", s("R15")),
        ("status", s("failed")),
        ("repo", s("fernway/app")),
        ("ticket_id", s(TICKET)),
        ("title", s(TITLE)),
        ("installation_id", n(7)),
        ("error_message", s(&error)),
    ]);
    assert!(waits_for_another_change(&item, "release-2"));
}

#[test]
fn its_own_failure_is_short_true_and_said_once() {
    let failure = crate::passes::plan_failure(
        "the plan stopped on a change outside the code that leaves nothing for a person and \
         waits for nothing (The vendor's screen is read only)",
        None,
    );
    let c = rr::classify(&failure);
    let line = rr::own_problem_line(&c);
    assert!(line.chars().count() < 420, "{line}");
    assert!(!line.contains("goes on by itself"), "a stopped run: {line}");
    assert!(line.contains("tries the run again after its next update"));
    assert!(common::rendered::is_own_failure(&line));
    // A new release really tries: one try, not none.
    let mut ledger = rr::Ledger::default();
    for _ in 0..3 {
        ledger.record(&c, "retry", "plan", "t");
    }
    assert_eq!(rr::next(&c, &ledger, "plan"), rr::Next::Park);
    ledger.one_more_try();
    assert!(matches!(
        rr::next(&c, &ledger, "plan"),
        rr::Next::Retry { .. }
    ));
    ledger.record(&c, "retry", "plan", "t");
    assert_eq!(rr::next(&c, &ledger, "plan"), rr::Next::Park);
}

#[tokio::test]
async fn a_repeat_of_the_same_failure_does_not_repeat_its_words() {
    use crate::passes::recover::{fakes, recover, At, Recovered};
    let host = fakes::FakeHost::with(&[("fernway/app", &["main"])]);
    let store = fakes::FakeRun::default();
    let c = rr::classify("CoderHelm couldn't write a usable plan for this ticket: no tasks.");
    let at = At {
        owner: "fernway",
        repo: "app",
        base: "main",
        mark: "plan",
        now: "t",
        not_before_secs: 0,
        unreachable: false,
    };
    while recover(&host, &store, &c, &at).await != Recovered::Park {}
    let notes = store.notes.lock().unwrap().clone();
    let said = notes.iter().filter(|n| n.contains("no tasks")).count();
    assert_eq!(said, 1, "{notes:#?}");
}
