//! zv. Reviews held pull requests for a line of the instructions written in
//! capitals, a critical path nothing proved, a main path nobody ran, a test
//! out of proportion and a missing browser spec, none with a failing input,
//! a security hole, a failing check or lost data. One review held on a
//! missing browser spec while its text said none was needed, and the same
//! finding came back on every run as a new thread.
//!
//! Guarantees: only four reasons block (a correctness bug with a concrete
//! failing input, a security issue, a failing check, a risk of data loss),
//! plus a missing test under the team's "Require tests"; everything else is
//! a note. The verdict, the holding list and the words agree before posting.
//! One issue is one thread across runs.

use crate::passes::review_agent::Finding;
use crate::passes::review_rules::{self, Policy};
use crate::passes::review_standards::{
    disagreements, gate, reconcile_summary, route, Route, Skipped, ThreadView,
};
use crate::passes::review_verdict::{HoldKind, Holding, Verdict};
use serde_json::json;

fn finding(v: serde_json::Value) -> Finding {
    let mut base = json!({
        "file": "api/src/discount.py", "line": 11, "severity": "blocking",
        "category": "bug", "title": "T", "body": "b",
        "evidence": "verified-defect", "caused_by_diff": true
    });
    for (k, val) in v.as_object().unwrap() {
        base[k] = val.clone();
    }
    serde_json::from_value(base).unwrap()
}

#[test]
fn a_critical_path_blocks_only_with_a_failing_input() {
    let bare = finding(json!({
        "title": "No proof for the write", "critical_path": "the total another system charges",
        "proof": ""
    }));
    assert!(review_rules::critical_unproven(&bare));
    assert_eq!(review_rules::mandatory(&bare), None);
    assert!(!bare.holds_merge());
    let with_input = finding(json!({
        "title": "The write divides by zero", "critical_path": "the total another system charges",
        "proof": "", "failing_input": "an order with no lines raises ZeroDivisionError"
    }));
    assert_eq!(
        review_rules::mandatory(&with_input),
        Some(review_rules::CRITICAL_WHY)
    );
    assert!(with_input.holds_merge());
}

#[test]
fn a_rule_or_a_missing_test_blocks_only_by_its_exception() {
    // A rule written in capitals needs one of the four reasons.
    let policy = Policy::new(false, "- Handlers MUST validate input.");
    let mut fs = vec![
        finding(json!({
            "category": "convention", "title": "Input is not validated first",
            "team_rule": "Handlers MUST validate input."
        })),
        finding(json!({
            "category": "correctness", "title": "A negative quantity is accepted",
            "team_rule": "Handlers MUST validate input.",
            "failing_input": "a quantity of -3 returns a negative total"
        })),
    ];
    review_rules::apply(&mut fs, &policy, &["api/src/discount.py".to_string()]);
    assert!(!fs[0].holds_merge());
    assert!(fs[1].holds_merge());
    // A missing test blocks only where the team requires tests.
    let changed = ["api/src/discount.py".to_string()];
    for (on, blocks) in [(true, true), (false, false)] {
        let mut missing = vec![finding(json!({
            "category": "tests", "title": "The discount has no test",
            "body": "There is no test for the discount this adds."
        }))];
        review_rules::apply(&mut missing, &Policy::new(on, ""), &changed);
        assert_eq!(missing[0].holds_merge(), blocks);
    }
}

#[test]
fn a_review_never_blocks_on_e2e_and_says_none_is_needed() {
    let spec = "No end-to-end spec for a change a person sees (`app/robots.ts`)";
    let g = gate(
        "No e2e needed for a crawler file.",
        vec![Holding::new(HoldKind::Required, spec)],
    );
    assert_eq!(g.dropped.len(), 1);
    let verdict = Verdict::from_holding(g.holding);
    assert_eq!(verdict.event(), "APPROVE");
    assert!(disagreements(verdict.event(), verdict.holding(), "No e2e needed.").is_empty());
    let (said, dropped) = reconcile_summary("APPROVE", "Fine. I am requesting changes.");
    assert_eq!(dropped.len(), 1);
    assert_eq!(said, "Fine.");
}

#[test]
fn one_issue_is_one_thread_across_runs() {
    let f = finding(json!({
        "title": "Division by zero when the order has no lines",
        "failing_input": "an order with no lines raises ZeroDivisionError"
    }));
    let body = "🛑 **Blocking: Division by zero when the order has no lines** (bug)\n\nb";
    let open = ThreadView {
        path: "api/src/discount.py".into(),
        body: body.into(),
        resolved: false,
        said: vec![],
    };
    assert!(matches!(
        route(&f, std::slice::from_ref(&open), ""),
        Route::Update { reply: None, .. }
    ));
    let resolved = ThreadView {
        resolved: true,
        ..open
    };
    // A defect with a failing input is raised again; the same issue as a
    // note is not.
    assert_eq!(route(&f, std::slice::from_ref(&resolved), ""), Route::Post);
    let note = finding(json!({
        "title": "Division by zero when the order has no lines", "severity": "low",
        "evidence": "unverified-concern", "optional": true
    }));
    assert_eq!(
        route(&note, &[resolved], ""),
        Route::Skip(Skipped::Resolved)
    );
}

#[test]
fn the_wiring_runs_the_gate_and_the_identity_before_the_verdict() {
    const PR: &str = include_str!("../review_pr.rs");
    const AGENT: &str = include_str!("../review_agent.rs");
    assert!(PR.contains("super::review_standards::gate("));
    assert!(PR.contains("super::review_standards::reconcile_summary("));
    assert!(PR.contains("use super::review_standards::{route, Route, ThreadView};"));
    assert!(PR.contains("super::review_rules::e2e_under_policy("));
    assert!(AGENT.contains("a finding holds the merge for exactly four reasons"));
}
