//! xc. A run fixing a failing end-to-end test opened its pull request, and
//! CoderHelm's own review asked for one thing: the test passing a set
//! number of times in a row with retries off. The fix round ran the repeat in the sandbox
//! against the team's staging site and against the pull request's preview,
//! and every attempt failed before the page loaded: the sandbox's network
//! refused both hosts, because its allowlist held only what the team had
//! typed into its settings, though the repository's own end-to-end config
//! and preview workflow named both. The round made no change and wrote
//! that a person should widen CoderHelm's allowlist or run the command
//! themselves; it called a repeat on CI "a CI change outside this ticket".
//! Its findings had their round on that head, so nothing picked them up
//! again, and the pull request waited on CoderHelm's own review.
//!
//! Guarantee: the hosts where the team's apps are served are read from the
//! default branch's config and deploys (never a pull request's head), kept
//! with their source, and allowed when they fall under a domain the team
//! verified; a domain not verified yet is suggested once in Settings. A
//! repeat proof is a plan with routes tried in order (the sandbox against
//! the preview, against staging, against the app started from the
//! repository's own script, then CI started or re-run until the count is
//! reached), and it says it couldn't only after every route, each with its
//! reason. A pull request whose own review asks for a proof the sandbox
//! couldn't reach is picked up by the sweep, proven or held on a real
//! result, with nobody commenting.

use crate::passes::own_review_ledger::{Blocker, Ledger, Settled, Track};
use crate::passes::pr_watch::{self, Marks, Seen};
use common::agent_policy::repo_hosts;
use common::agent_policy::sandbox::{domain_allowed, own_hosts, run_allowlist};
use common::e2e::proof_routes::{
    self as routes, CiNext, CiRun, CiWay, Outcome, Plan, Route, Verdict,
};
use serde_json::json;

const HEAD: &str = "5e1f0aa7c3d2b9e8f1a0";
const STAGING: &str = "staging.acme-books.example";
const PREVIEW: &str = "pr-58.preview-web.acme-books.example";
const TEST: &str = "e2e/cart.spec.ts › keeps the book in the cart after sign-in";
const FINDING: &str =
    "Prove the fix: run it with `--repeat-each=20 --retries=0` (`e2e/cart.spec.ts:14`)";

/// The bookstore's default branch: its Playwright config and preview
/// workflow name where its apps are served.
fn default_branch_files() -> Vec<(String, String)> {
    vec![
        (
            "e2e/playwright.config.ts".into(),
            format!("export default defineConfig({{ use: {{ baseURL: process.env.E2E_BASE_URL ?? 'https://{STAGING}' }} }});\n"),
        ),
        (
            ".github/workflows/preview.yml".into(),
            "on: pull_request\njobs:\n  deploy:\n    environment:\n      name: preview\n      url: https://pr-${{ github.event.number }}.preview-web.acme-books.example\n".into(),
        ),
    ]
}

fn blocked(host: &str) -> String {
    format!("Error: page.goto: net::ERR_TUNNEL_CONNECTION_FAILED at https://{host}/cart\n  20 failed\nCODERHELM_EGRESS_BLOCKED {host}\n")
}

#[test]
fn the_preview_host_from_the_default_branch_is_allowed_and_the_repeat_proof_runs() {
    let derived = repo_hosts::from_files(&default_branch_files(), "main");
    // Verified in Settings: the bookstore's own domain.
    let verified = vec!["acme-books.example".to_string()];
    let (allowed, proposed) = repo_hosts::sort(&derived, &verified);
    assert!(proposed.is_empty());
    assert!(allowed
        .iter()
        .all(|a| a.under == "acme-books.example" && a.source.contains("on main")));
    let own = own_hosts(&verified, &[]);
    let list = run_allowlist(&["registry.npmjs.org".to_string()], &own);
    for host in [STAGING, PREVIEW] {
        assert!(domain_allowed(&list, host), "{host}");
    }
    // A host the default branch never named stays outside.
    assert!(!domain_allowed(&list, "collector.elsewhere.example"));

    // Not verified yet: the domain is suggested once, nothing is allowed.
    let (allowed, proposed) = repo_hosts::sort(&derived, &[]);
    assert!(allowed.is_empty());
    assert_eq!(proposed.len(), 1);
    assert_eq!(proposed[0].domain, "acme-books.example");

    // With the host reachable, the first route gives the proof.
    let mut plan = Plan::new(HEAD, &[TEST.to_string()], routes::repeat_asked(FINDING, 5));
    assert_eq!(plan.repeat, 20);
    assert_eq!(plan.next(), Some(Route::Preview));
    plan.record(
        Route::Preview,
        routes::outcome_of("  20 passed (48s)\n", 20),
        "t",
    );
    assert_eq!(
        plan.verdict(),
        Verdict::Proven {
            route: Route::Preview,
            runs: 20
        }
    );
}

#[test]
fn with_the_sandbox_blocked_the_proof_goes_through_ci_repeats_and_the_review_settles() {
    let mut plan = Plan::new(HEAD, &[TEST.to_string()], 20);
    plan.record(
        Route::Preview,
        routes::outcome_of(&blocked(PREVIEW), 20),
        "t1",
    );
    plan.record(
        Route::Staging,
        routes::outcome_of(&blocked(STAGING), 20),
        "t2",
    );
    plan.record(
        Route::LocalApp,
        Outcome::Unavailable {
            why: "the package has no dev, start or preview script to serve the app".into(),
        },
        "t3",
    );
    assert_eq!(plan.next(), Some(Route::Ci));

    // The workflow runs each test once and takes no repeat input: it is
    // started once per run needed, a few at a time.
    let yaml =
        "on:\n  pull_request:\n  workflow_dispatch:\njobs:\n  e2e:\n    runs-on: ubuntu-latest\n";
    let mut ci = CiRun {
        workflow: ".github/workflows/e2e.yml".into(),
        way: Some(routes::ci_way(yaml)),
        started_at: "2026-11-30T09:00:00Z".into(),
        ..Default::default()
    };
    assert_eq!(ci.way, Some(CiWay::Dispatches { grep_input: None }));
    assert_eq!(
        routes::ci_step(&mut ci, HEAD, &[], 20),
        CiNext::Dispatch(routes::CI_IN_FLIGHT)
    );
    plan.record(Route::Ci, Outcome::Started { at: "t4".into() }, "t4");
    assert_eq!(plan.verdict(), Verdict::Pending);
    ci.dispatched = 20;
    let runs: Vec<serde_json::Value> = (0..20)
        .map(|i| json!({"id": i, "event": "workflow_dispatch", "head_sha": HEAD, "created_at": "2026-11-30T09:05:00Z", "status": "completed", "conclusion": "success"}))
        .collect();
    let CiNext::Done(done) = routes::ci_step(&mut ci, HEAD, &runs, 20) else {
        panic!("done")
    };
    plan.record(Route::Ci, done, "t5");
    assert_eq!(
        plan.verdict(),
        Verdict::Proven {
            route: Route::Ci,
            runs: 20
        }
    );

    // The result is the round the next review of the head reads.
    let mut ledger = stuck_ledger();
    assert_eq!(ledger.owed_proofs(), vec![FINDING.to_string()]);
    ledger.proof_given(&[FINDING.to_string()], &plan.account());
    let last = ledger.last.as_ref().expect("a round to read");
    assert!(
        last.ended
            && last
                .account
                .contains("passed 20 of 20 runs with retries off")
    );
    assert!(last
        .account
        .contains("refused pr-58.preview-web.acme-books.example"));
    assert!(ledger.owed_proofs().is_empty());
    for words in ["outside this ticket", "yourself", "allowlist"] {
        assert!(!last.account.to_lowercase().contains(words), "{words}");
    }
}

#[test]
fn neither_the_allowlist_nor_ci_repeats_is_ever_a_persons_step() {
    let rules = crate::passes::own_review_ledger::round_rules("Fix the cart test.");
    assert!(rules.contains("A repeat run is never a person's"));
    assert!(rules.contains("never a CI change outside it"));
    let unblock = crate::passes::own_review_ledger::instruction(
        &crate::passes::own_review_ledger::Approach::Unblock(vec![Blocker::Tooling]),
        &[FINDING.to_string()],
    );
    assert!(unblock.contains("CoderHelm runs the proof on CI itself"));
    assert!(unblock.contains("never a CI change outside it"));

    // A round that still writes the hand-off is read as CoderHelm's own block.
    let mut l = Ledger::default();
    l.observe(&[FINDING.to_string()], "");
    l.start_round(&[FINDING.to_string()]);
    l.end_round(
        vec![Blocker::Tooling],
        &format!("NEEDS A PERSON: {FINDING} :: outside_reach :: Add `{STAGING}` to CoderHelm's sandbox network allowlist, or run the command yourself"),
    );
    l.observe(&[FINDING.to_string()], "");
    let t = &l.findings[0];
    assert!(t.person_reason.is_empty() && t.tooling == 1);
    assert!(!matches!(t.settled, Some(Settled::Deferred { .. })));

    // Every sandbox route refused and CI unavailable: the plan names each
    // route's own reason, and the review reads it, never a person's to-do.
    let mut plan = Plan::new(HEAD, &[TEST.to_string()], 20);
    for r in routes::ORDER {
        plan.record(
            r,
            Outcome::Unavailable {
                why: format!("{} reason", r.words()),
            },
            "t",
        );
    }
    assert!(matches!(plan.verdict(), Verdict::Exhausted(ref w) if w.len() == 4));
    assert!(!plan.account().contains("NEEDS A PERSON"));
}

fn stuck_ledger() -> Ledger {
    Ledger {
        findings: vec![Track {
            item: FINDING.to_string(),
            attempts: 2,
            tooling: 2,
            blocked: 2,
            last_blocked: vec![Blocker::Tooling],
            settled: Some(Settled::Noted {
                why: "the sandbox couldn't run it".into(),
            }),
            ..Default::default()
        }],
        ..Default::default()
    }
}

#[test]
fn an_already_stuck_pr_is_picked_up_by_the_sweep_after_deploy() {
    let seen = Seen {
        open: true,
        head: HEAD.into(),
        reviewer_on: true,
        own_verdict: Some(("REQUEST_CHANGES".into(), HEAD.into())),
        ..Default::default()
    };
    // Its findings already had their round on this head: the usual act
    // does nothing, which is how it sat.
    let marks = Marks {
        findings_head: HEAD.into(),
        review_head: HEAD.into(),
        ..Default::default()
    };
    assert_eq!(
        pr_watch::decide("completed", &seen, &marks),
        pr_watch::Act::Nothing
    );
    let owed = stuck_ledger().owed_proofs();
    assert!(pr_watch::proof_due("completed", &seen, &marks, &owed, ""));

    // The run record as the table holds it carries the ledger.
    let mut item = std::collections::HashMap::new();
    for (k, v) in [
        ("team_id", "t-acme"),
        ("run_id", "r-58"),
        ("status", "completed"),
        ("repo", "acme/bookstore"),
        ("pr_url", "https://github.com/acme/bookstore/pull/58"),
    ] {
        item.insert(
            k.to_string(),
            aws_sdk_dynamodb::types::AttributeValue::S(v.into()),
        );
    }
    for (k, v) in [("pr_number", "58"), ("installation_id", "7")] {
        item.insert(
            k.to_string(),
            aws_sdk_dynamodb::types::AttributeValue::N(v.into()),
        );
    }
    item.insert(
        crate::passes::own_review_ledger::FIELD.to_string(),
        aws_sdk_dynamodb::types::AttributeValue::S(stuck_ledger().to_json()),
    );
    let c = pr_watch::candidate_of(&item).expect("a candidate");
    assert_eq!(c.owed_proofs, vec![FINDING.to_string()]);

    // Once its result was handed to the review of the head, it's done.
    let mut plan = Plan::new(HEAD, &[TEST.to_string()], 20);
    plan.record(
        Route::Ci,
        Outcome::Failed {
            passed: 17,
            failed: 3,
            error: String::new(),
        },
        "t",
    );
    assert!(matches!(
        plan.verdict(),
        Verdict::Disproven { failed: 3, .. }
    ));
    plan.reported = true;
    assert!(!pr_watch::proof_due(
        "completed",
        &seen,
        &marks,
        &owed,
        &plan.to_json()
    ));
    // A new head starts over.
    let moved = Seen {
        head: "9a8b7c6d".into(),
        own_verdict: Some(("REQUEST_CHANGES".into(), "9a8b7c6d".into())),
        ..seen.clone()
    };
    let marks2 = Marks {
        findings_head: "9a8b7c6d".into(),
        ..Default::default()
    };
    assert!(pr_watch::proof_due(
        "completed",
        &moved,
        &marks2,
        &owed,
        &plan.to_json()
    ));
    // A person's approval path or a closed pull request is left alone.
    let closed = Seen {
        open: false,
        ..seen
    };
    assert!(!pr_watch::proof_due(
        "completed",
        &closed,
        &marks,
        &owed,
        ""
    ));
}

#[test]
fn the_pipeline_still_calls_the_sweep_and_the_routes() {
    let src = |p: &str| {
        std::fs::read_to_string(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(p)).expect(p)
    };
    let watch = src("src/passes/pr_watch.rs");
    assert!(watch.contains("proof_due(&c.status, &seen, &c.marks, &c.owed_proofs, &c.proof_plan)"));
    assert!(watch.contains("super::proof_routes::advance("));
    let gate = src("src/passes/test_fix.rs");
    assert!(gate.contains("super::proof_routes::advance("));
    assert!(!gate.contains("mark this ready yourself"));
    let implement = src("src/passes/implement.rs");
    assert!(implement.contains("learn_repo_hosts("));
    let e2e = src("src/passes/e2e.rs");
    assert!(!e2e.contains("before merging. Adding a `repeat_each` input"));
}
