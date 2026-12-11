//! zz. A ticket run opened its pull request early, with the work done and
//! its CI green. Then it spent hours in review and fix rounds. Its reviewer
//! raised leftover indentation and long lines on every review; each fix
//! round ran the formatter, and CoderHelm's own write guard refused the
//! write as a reformat of a file CI doesn't format, so the finding could
//! never close. The rounds ran the end-to-end browser suite through `bash`,
//! which the sandbox can't finish, used their time and went on in fresh
//! steps, each reading the whole context again. The run ended with its
//! checks "not run: no time" and several items open, its pull request
//! having waited all along only for a person's approval.
//!
//! Guarantees: a finding that asks only for formatting is a preference
//! whatever category it carries, the same rule the write guard applies, so
//! it never holds the merge and never starts a round. With CI green, only
//! what the PR reviewer holds (a bug, a security problem, a failing check,
//! a risk of data loss) starts a round; the rest is listed on the pull
//! request for its reviewer. A finding back unchanged after a round is kept
//! open, never looped; the run's spend past a few usual runs stops the
//! rounds with a plain note. The coder's `bash` refuses a browser suite and
//! says CI runs it, and a review fix round takes at most three steps.

use crate::passes::live_guard::{LiveGuard, Shaped};
use crate::passes::own_review;
use crate::passes::own_review_ledger::{
    completion, round_budget_usd, typed_settle, Completion, Ledger, Plan,
};
use crate::passes::review_agent::Finding;
use common::coder_shell::{classify, Shell};
use common::run_round::{Kind, Round};
use serde_json::json;

fn finding(v: serde_json::Value) -> Finding {
    let mut base = json!({
        "file": "web/src/pages/orders/list.tsx", "line": 42, "severity": "medium",
        "category": "maintainability", "title": "T", "body": "b",
        "basis": "code", "evidence": "verified-defect", "caused_by_diff": true
    });
    for (k, val) in v.as_object().unwrap() {
        base[k] = val.clone();
    }
    serde_json::from_value(base).unwrap()
}

fn formatting() -> Finding {
    finding(json!({
        "title": "Leftover indentation and long lines in the orders list",
        "body": "The filter block keeps the old indentation and two lines run past 120 \
                 characters; run prettier on the file."
    }))
}

fn bug() -> Finding {
    finding(json!({
        "category": "correctness", "severity": "blocking",
        "title": "Empty filter drops every order",
        "body": "`applyFilter(orders, \"\")` returns `[]`: the guard at `list.tsx:42` treats an \
                 empty string as no match.",
        "failing_input": "an empty filter string"
    }))
}

/// The reviewer's formatting finding and the write guard are one rule:
/// the guard refuses the reformat, and the reviewer neither holds on it nor
/// asks a round for it.
#[test]
fn the_reviewer_never_asks_for_what_the_write_guard_refuses() {
    let guard = LiveGuard::new(Vec::new(), Vec::new(), Vec::new());
    let old = "export const a = {\n    one: 1,\n      two: 2\n}\n";
    let new = "export const a = {\n  one: 1,\n  two: 2,\n};\n";
    assert!(matches!(
        guard.shape("web/src/pages/orders/list.tsx", old, new, true),
        Shaped::Refused(m) if m.contains("only reformats")
    ));
    let f = formatting();
    assert!(!f.holds_merge());
    assert!(own_review::required(std::slice::from_ref(&f), &[]).is_empty());
    assert!(own_review::open_items(&[f]).is_empty());
}

/// The browser suite the rounds kept running is refused with what to run
/// instead; its type check still runs.
#[test]
fn the_browser_suite_is_left_to_ci() {
    for line in [
        "cd e2e && CI=true pnpm run test",
        "cd e2e && pnpm exec playwright test --reporter=list",
    ] {
        match classify(line) {
            Shell::Refuse(why) => assert!(why.contains("CI runs it"), "{why}"),
            other => panic!("{line}: {other:?}"),
        }
    }
    assert!(matches!(
        classify("cd e2e && pnpm exec tsc --noEmit"),
        Shell::Run { .. }
    ));
}

/// The replay: CI green, the reviewer's formatting finding, a should-fix
/// note and one real bug. One round runs, on the bug alone; the bug comes
/// back unchanged and is kept open; the run completes with every finding
/// listed. Bounded: one round of at most three steps.
#[test]
fn a_green_pull_request_ends_after_at_most_one_round() {
    let note = finding(json!({
        "category": "maintainability", "optional": true,
        "title": "Could share the filter helper",
        "body": "Optional: the same filter exists in `search.tsx`."
    }));
    let findings = vec![formatting(), note, bug()];
    let open = own_review::required(&findings, &[]);
    assert_eq!(
        open,
        vec!["Empty filter drops every order (`web/src/pages/orders/list.tsx:42`)".to_string()]
    );
    assert_eq!(
        own_review::open_items(&findings),
        vec!["Could share the filter helper (`web/src/pages/orders/list.tsx:42`)".to_string()]
    );
    // With CI green, the PR reviewer's hold is what starts a round.
    assert!(own_review::round_after_green(false, Some(!open.is_empty())));
    assert!(!own_review::round_after_green(false, Some(false)));

    let mut ledger = Ledger::default();
    let mut rounds = 0;
    let mut steps = 0;
    for _review in 0..10 {
        ledger.observe(&open, "");
        match ledger.decide(&open, 4.0, 200.0) {
            Plan::Round { focus, .. } => {
                rounds += 1;
                ledger.start_round(&focus);
                // The round's steps: each runs out of time with work saved,
                // up to its ceiling.
                let mut r = Round::start(Kind::ReviewFix, rounds, "", "", true, chrono::Utc::now());
                loop {
                    steps += 1;
                    r = r.stepped(&format!("wip-{steps}"));
                    if !r.may_continue() {
                        break;
                    }
                    r = r.parked(true).resumed(chrono::Utc::now());
                }
                ledger.end_round(Vec::new(), "Changed the guard; the review still raises it.");
            }
            Plan::Settle {
                kept,
                deferred,
                by_ticket,
                noted,
            } => {
                let lines = typed_settle(&ledger, &deferred, &by_ticket, &noted, &kept)
                    .expect("kept open is listed, never CoderHelm's alerted limit");
                assert_eq!(lines.len(), 1);
                assert!(lines[0].contains("kept open for the reviewer"), "{lines:?}");
                break;
            }
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(rounds, 1, "at most one review fix round");
    assert!(steps <= 3, "{steps} steps");
    assert_eq!(
        completion(Some(("REQUEST_CHANGES", "abc1234")), "abc1234", &ledger),
        Completion::Complete
    );
}

/// Past a few usual runs (never under the floor) the rounds stop.
#[test]
fn the_rounds_stop_at_the_review_budget() {
    let budget = round_budget_usd(Some(3.0), 200.0);
    assert_eq!(budget, 15.0);
    let mut ledger = Ledger::default();
    let open = vec!["Empty filter drops every order (`web/src/a.tsx:4`)".to_string()];
    ledger.observe(&open, "");
    assert!(matches!(
        ledger.decide(&open, 4.0, 200.0),
        Plan::Round { .. }
    ));
    assert!(ledger.stop_at_budget(&open, "the run reached its review budget"));
    assert!(matches!(
        ledger.decide(&open, budget, 200.0),
        Plan::Settle { ref kept, .. } if kept.len() == 1
    ));
}
