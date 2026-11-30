//! xd. A bookstore team's end-to-end suite kept failing, and the runs that
//! fixed its tests guessed. Most fix pull requests were opened on a cause
//! the run itself called "inferred, not reproduced"; several only added
//! messages so the next failure would say more. Waits went into page
//! objects for causes outside the test (a cache in front of the site, a
//! deploy in progress). A test that failed every run was filed as "flaky",
//! and the sandbox's own blocked network was counted as the test failing
//! every time. The same failure got a run per test and another weeks
//! later, a merged fix whose test failed again was never looked at, and
//! the one proof asked for was twenty runs whatever the test's rate.
//!
//! Guarantee (`common::e2e::fix_evidence`, called by the fix pipeline):
//! no code change without a reproduction (a repeat run failing, or a kept
//! report with the error and its trace or screenshot); runs that never
//! reached the page are not failures. One class from a closed set, which
//! must fit the evidence, decides where the fix goes: an app bug in the
//! app, never in the test; a test bug in the test with its root cause;
//! infrastructure and third parties to quarantine, with an owner, reason,
//! ticket and expiry. A fixed sleep, a raised timeout, retries, a loosened
//! assertion, a skip and a broadened selector are refused unless a trace
//! line the diagnosis quotes justifies them (a sleep never). The repeat
//! count follows the measured failure rate, on the head and the target
//! that failed. A sibling failure joins the open run; a failure after the
//! merge reopens the same run.

use chrono::{Duration, TimeZone, Utc};
use common::e2e::failure::FailureExtract;
use common::e2e::fix_evidence::{
    self as fe, Attach, Banned, Diagnosis, FailureClass, Measure, Next, Occurrence, OpenFix,
    ProofVerdict, QuarantineTerms, Repro, RunResult, Watch, WatchStep,
};

use super::fixture::fn_src;

const OLD_TITLE: &str = "A flaky end-to-end test needs a real fix.\n";
const STAGING: &str = "https://staging.acme-books.test";

fn file(path: &str, patch: &str) -> (String, String, String) {
    (path.into(), "modified".into(), patch.into())
}

/// The failing run's report: the basket shows no item after "Add to basket".
fn basket_failure() -> FailureExtract {
    FailureExtract {
        test: "Basket › a paperback added from its page shows in the basket".into(),
        file: "e2e/basket.spec.ts".into(),
        status: "failed".into(),
        error: "Error: expect(locator).toHaveText(expected) failed\nLocator: getByTestId('basket-count')\nExpected: \"1 item\"\nReceived: \"0 items\"".into(),
        failed_step: "Expect toHaveText getByTestId('basket-count')".into(),
        attachments: vec!["data/7f3e.zip".into(), "data/7f3e.png".into()],
        source: "s3://acme-bookstore-e2e/runs/812/index.html".into(),
        ..Default::default()
    }
}

#[test]
fn an_app_bug_is_fixed_in_the_app_and_never_in_the_test() {
    let base = Measure {
        passed: 0,
        failed: 12,
        not_reached: 0,
    };
    let repro = fe::reproduction(Some((&base, STAGING, None)), &[basket_failure()], None);
    assert!(matches!(repro, Repro::Repeat { .. }));
    let d = Diagnosis::from_notes(
        "Class: app_bug\n\
         Root cause: the basket badge reads the cached count before the add request resolves\n\
         Trace: Received: \"0 items\"\n\
         Cause in: apps/shop/src/basket/badge.tsx:28\n\
         Why this fixes it: the badge renders the count the add response returns",
    );
    assert_eq!(fe::next_step(&repro, d.class, None), Next::Fix);
    let rates = fe::PassRates {
        base: Some(base),
        ..Default::default()
    };
    assert!(fe::class_problems(&d, &repro, &rates, &["acme-books.test".into()]).is_empty());
    assert!(fe::trace_problems(&d, &[&basket_failure().error]).is_empty());

    // The test made to accept the wrong count: refused twice over.
    let test_patch = "@@ -10,3 +10,3 @@\n-  await expect(basket.count).toHaveText('1 item');\n+  await expect(basket.count).toContainText('item');\n";
    let r = fe::judge_diff(&[file("e2e/basket.spec.ts", test_patch)], &d);
    let kinds: Vec<Banned> = r.iter().map(|x| x.kind).collect();
    assert!(kinds.contains(&Banned::AppBugInTest), "{kinds:?}");
    assert!(kinds.contains(&Banned::WeakenedAssertion), "{kinds:?}");

    // The fix in the app, test untouched: nothing refused.
    let app_patch = "@@ -26,3 +26,3 @@\n-  const count = cache.basketCount;\n+  const count = (await addResponse).basketCount;\n";
    assert!(fe::judge_diff(&[file("apps/shop/src/basket/badge.tsx", app_patch)], &d).is_empty());
}

#[test]
fn a_sleep_only_fix_is_refused_even_for_a_race() {
    let d = Diagnosis::from_notes(
        "Class: timing_race\n\
         Root cause: the test clicks before the button's handler is attached\n\
         Trace: Received: \"0 items\"\n\
         Cause in: e2e/pages/book.ts:14\n\
         Justify fixed_sleep: Received: \"0 items\"",
    );
    let sleep = "@@ -12,2 +12,3 @@\n   await page.goto('/books/moby-dick');\n+  await page.waitForTimeout(3000);\n   await page.getByRole('button', { name: 'Add to basket' }).click();\n";
    let r = fe::judge_diff(&[file("e2e/pages/book.ts", sleep)], &d);
    assert!(r.iter().any(|x| x.kind == Banned::FixedSleep), "{r:?}");

    // A wait for the state the test needs is not a banned change.
    let state_wait = "@@ -12,2 +12,3 @@\n   await page.goto('/books/moby-dick');\n+  await expect(page.getByRole('button', { name: 'Add to basket' })).toBeEnabled();\n   await page.getByRole('button', { name: 'Add to basket' }).click();\n";
    let r = fe::judge_diff(&[file("e2e/pages/book.ts", state_wait)], &d);
    assert!(r.iter().all(|x| x.kind != Banned::FixedSleep), "{r:?}");

    // A selector loosened to "match something" is refused for a race.
    let broad = "@@ -14 +14 @@\n-  await page.getByRole('button', { name: 'Add to basket', exact: true }).click();\n+  await page.getByRole('button', { name: /basket/i }).first().click();\n";
    let r = fe::judge_diff(&[file("e2e/pages/book.ts", broad)], &d);
    assert!(
        r.iter().any(|x| x.kind == Banned::BroadenedSelector),
        "{r:?}"
    );
}

#[test]
fn no_reproduction_means_no_code_change() {
    // Every sandbox run was refused by the network: not the test failing.
    let blocked: Vec<RunResult> = (0..20)
        .map(|_| {
            RunResult::failed(
                "net::ERR_TUNNEL_CONNECTION_FAILED at https://staging.acme-books.test/basket",
            )
        })
        .collect();
    let m = Measure::of(&blocked);
    assert_eq!((m.failed, m.not_reached), (0, 20));
    assert!(
        !m.every_run_failed(),
        "a blocked sandbox is never 'fails every run'"
    );
    let repro = fe::reproduction(Some((&m, STAGING, None)), &[], None);
    assert!(!repro.reproduced());
    match fe::next_step(&repro, Some(FailureClass::TestBug), Some(0.1)) {
        Next::Quarantine { reason } => {
            assert!(reason.contains("couldn't be reproduced"), "{reason}")
        }
        other => panic!("{other:?}"),
    }

    // A failing report with no trace, screenshot or page: not enough.
    let mut words_only = basket_failure();
    words_only.attachments.clear();
    let repro = fe::reproduction(None, &[words_only], None);
    assert!(matches!(
        fe::next_step(&repro, Some(FailureClass::TestBug), None),
        Next::GatherEvidence { .. }
    ));

    // Too few clean runs for the rate CI shows: run more, change nothing.
    let few = Repro::NotReproduced {
        measure: Measure {
            passed: 20,
            ..Default::default()
        },
    };
    match fe::next_step(&few, None, Some(0.04)) {
        Next::GatherEvidence { what } => assert!(what.contains("74 runs"), "{what}"),
        other => panic!("{other:?}"),
    }

    // The pipeline stops before the fix rounds when it isn't reproduced.
    let test_fix = include_str!("../test_fix.rs");
    let gate = fn_src(test_fix, "async fn check_and_fix(");
    assert!(gate.contains("fix_evidence::next_step("));
    assert!(gate.contains("quarantine_for_fix("));
    assert!(gate.contains("fix_evidence::judge_diff("));
    assert!(gate.contains("fix_evidence::class_problems("));
}

#[test]
fn outside_causes_go_to_quarantine_with_terms() {
    let d = Diagnosis::from_notes(
        "Class: third_party\n\
         Root cause: the payment sandbox returns 503 on card tokenisation\n\
         Trace: POST https://sandbox.example-pay.test/v1/tokens 503",
    );
    assert!(fe::class_problems(
        &d,
        &Repro::None,
        &Default::default(),
        &["acme-books.test".into()]
    )
    .is_empty());
    let any = "@@ -1 +1 @@\n-  await pay(card);\n+  await pay(card, { retry: true });\n";
    let r = fe::judge_diff(&[file("e2e/checkout.spec.ts", any)], &d);
    assert!(r.iter().any(|x| x.kind == Banned::CodeForOutsideCause));

    let now = Utc.with_ymd_and_hms(2030, 4, 2, 9, 0, 0).unwrap();
    let t = QuarantineTerms::new(
        "payments@acme-books.test",
        "payment sandbox 503s",
        "BOOK-77",
        now,
        Some(7),
    )
    .unwrap();
    assert!(!t.expired(now + Duration::days(6)));
    assert!(t.expired(now + Duration::days(7)));
    let shown = t.summary(now);
    assert_eq!(shown["owner"], "payments@acme-books.test");
    assert_eq!(shown["expired"], false);
}

#[test]
fn duplicate_alerts_join_one_run() {
    let open = vec![OpenFix {
        run_id: "01J0BOOKRUN".into(),
        test_ids: vec!["basket-desktop".into()],
        file: "e2e/basket.spec.ts".into(),
        signatures: vec!["sig-basket-count".into()],
    }];
    let same_test_later = Occurrence {
        test_id: "basket-desktop".into(),
        file: "e2e/basket.spec.ts".into(),
        error: "TimeoutError: locator.click: Timeout 20000ms exceeded.".into(),
        ..Default::default()
    };
    assert_eq!(
        fe::attach(&open, &same_test_later),
        Attach::Join {
            run_id: "01J0BOOKRUN".into(),
            sibling: false
        }
    );
    let sibling = Occurrence {
        test_id: "basket-phone".into(),
        file: "e2e/basket.spec.ts".into(),
        signature: "sig-basket-count".into(),
        ..Default::default()
    };
    assert_eq!(
        fe::attach(&open, &sibling),
        Attach::Join {
            run_id: "01J0BOOKRUN".into(),
            sibling: true
        }
    );
    let elsewhere = Occurrence {
        test_id: "search-isbn".into(),
        file: "e2e/search.spec.ts".into(),
        signature: "sig-basket-count".into(),
        ..Default::default()
    };
    assert_eq!(fe::attach(&open, &elsewhere), Attach::New);

    let e2e = include_str!("../e2e.rs");
    let start = fn_src(e2e, "async fn start_fix(");
    assert!(start.contains("fix_evidence::attach("));
    assert!(
        start.contains("return;"),
        "a joined occurrence starts no second run"
    );
}

#[test]
fn a_regression_after_merge_reopens_the_same_run() {
    let mut w = Watch::new(
        "01J0BOOKRUN",
        "basket-desktop",
        "c0ffee1234",
        "2030-04-02T10:00:00Z",
        Some(0.3),
    );
    assert_eq!(w.need, fe::MIN_REPEATS);
    for run in 1..=3 {
        assert!(matches!(
            w.observe(run, "c0ffee1", &RunResult::Passed),
            WatchStep::Watching { .. }
        ));
    }
    match w.observe(
        4,
        "beef999",
        &RunResult::failed("Expected: \"1 item\"\nReceived: \"0 items\""),
    ) {
        WatchStep::Reopen { run_id, evidence } => {
            assert_eq!(run_id, "01J0BOOKRUN");
            assert!(evidence.contains("0 items") && evidence.contains("3 clean run"));
        }
        other => panic!("{other:?}"),
    }

    let e2e = include_str!("../e2e.rs");
    let watch = fn_src(e2e, "async fn watch_merged(");
    assert!(watch.contains("WatchStep::Reopen"));
    assert!(watch.contains("start_fix(state, msg, r, Some(t), Some((run_id, evidence)))"));
    let start = fn_src(e2e, "async fn start_fix(");
    assert!(
        start.contains("continuation_run_id = Some(run_id.clone())"),
        "the same run, not a fresh one"
    );
    assert!(!start.contains(OLD_TITLE));
    let follow = fn_src(e2e, "async fn follow_fix(");
    assert!(follow.contains("start_watch(r, &p, at)"));
}

#[test]
fn the_repeat_count_scales_with_the_flake_rate() {
    let at = |rate: f64| fe::repeats_for(rate, fe::CONFIDENCE).runs;
    assert_eq!(at(0.30), fe::MIN_REPEATS);
    assert_eq!(at(0.10), 29);
    assert_eq!(at(0.05), 59);
    assert_eq!(at(0.01), 299);
    assert!(at(0.30) < at(0.10) && at(0.10) < at(0.05) && at(0.05) < at(0.01));

    // Twenty clean runs prove a 30% flake gone, not a 5% one.
    let twenty = Measure {
        passed: 20,
        ..Default::default()
    };
    assert!(fe::proof(Some(0.30), &twenty, ("ab12", "ab12"), (STAGING, STAGING)).holds());
    assert_eq!(
        fe::proof(Some(0.05), &twenty, ("ab12", "ab12"), (STAGING, STAGING)),
        ProofVerdict::TooFew { have: 20, need: 59 }
    );
    // And only against the target that failed.
    assert!(matches!(
        fe::proof(
            Some(0.30),
            &twenty,
            ("ab12", "ab12"),
            ("http://localhost:3000", STAGING)
        ),
        ProofVerdict::WrongTarget { .. }
    ));

    // The CI repeat runs are sized the same way.
    let e2e = include_str!("../e2e.rs");
    let proof = fn_src(e2e, "async fn begin_fix_proof(");
    assert!(proof.contains("runs_needed(r, BURN_IN_RUNS, None)"));
}
