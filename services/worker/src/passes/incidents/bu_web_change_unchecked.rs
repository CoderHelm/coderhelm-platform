//! bu. A run opened a pull request on a web app and called it ready with
//! nothing looked at in a browser. The repository's preview deploy and its
//! preview end-to-end checks skip drafts and run on a label; the
//! description was written while the pull request was a draft, so every
//! deploy and end-to-end check on the head read "skipped (its conditions
//! left this PR out)", next to passing unit tests. It said "No screenshot:
//! CoderHelm had no runnable preview", gave `npm test` as the way to check
//! it, and the tests check passed with none of the changed test files
//! failing without the change. The run page only said `needs_person_approval`.
//!
//! Guarantee, all read from the repository and the run's records:
//! - the preview and end-to-end jobs that cover the change, and the labels
//!   that start them, come from the workflow files (`common::preview`);
//!   a draft is marked ready for the checks that skip drafts and is ready
//!   only once they pass (`ready::decide`);
//! - a skipped check that covers the change is a gap CoderHelm closes,
//!   never evidence (`pr_facts`);
//! - the changed pages are captured at desktop and phone width once the
//!   preview is up (`preview::capture`), and "How to check" names the
//!   changed specs and tests;
//! - zero tests failing without the change is never a pass
//!   (`habits_check::unproven`);
//! - the run page and the description say in one line what the pull
//!   request waits on (`common::waiting_line`).

use common::pr_facts::{CheckFact, Facts, FileChange, Outcome};
use common::preview::{self as pv, Stage};

const WORKFLOW: &str = r#"
name: preview
on:
  pull_request:
    types: [opened, synchronize, reopened, ready_for_review, labeled, closed]
    branches: [main]
jobs:
  preview_app:
    name: preview deploy
    if: >-
      github.event.action != 'closed' &&
      github.event.pull_request.draft != true &&
      (github.event.action != 'labeled' ||
       github.event.label.name == 'deploy:preview' ||
       github.event.label.name == 'e2e-all' ||
       startsWith(github.event.label.name, 'e2e:'))
    runs-on: ubuntu-latest
    steps: [{run: deploy}]
  e2e_on_preview:
    name: e2e (preview)
    needs: preview_app
    if: >-
      (contains(github.event.pull_request.labels.*.name, 'e2e-all') ||
       contains(join(github.event.pull_request.labels.*.name, ','), 'e2e:')) &&
      !contains(github.event.pull_request.labels.*.name, 'deploy:stage')
    runs-on: ubuntu-latest
    steps: [{run: e2e}]
  cleanup:
    name: preview teardown
    if: github.event.action == 'closed'
    runs-on: ubuntu-latest
    steps: [{run: bye}]
"#;

fn s(v: &[&str]) -> Vec<String> {
    v.iter().map(|x| x.to_string()).collect()
}

fn changed() -> Vec<String> {
    s(&[
        "apps/storefront/src/components/cart/use-cart-form.ts",
        "apps/storefront/src/lib/validation.ts",
        "apps/storefront/src/test/lib/validation.test.ts",
    ])
}

#[test]
fn the_workflows_say_which_labels_start_the_preview_and_its_e2e() {
    let w = vec![(
        ".github/workflows/preview.yml".to_string(),
        WORKFLOW.to_string(),
    )];
    let c = changed();
    let labels = s(&[
        "deploy:preview",
        "e2e-all",
        "deploy:stage",
        "e2e:cart",
        "e2e:search",
    ]);
    let p = pv::plan(&pv::PlanInput {
        workflows: &w,
        changed: &c,
        base: "main",
        repo_labels: &labels,
        on_pr: &[],
        preferred: &[],
        areas: &[],
    });
    assert_eq!(
        p.add,
        s(&["e2e:cart"]),
        "the change's own area, never staging"
    );
    assert_eq!(p.draft_gated, s(&["preview deploy", "e2e (preview)"]));
    // The test map names the area when the repository keeps one.
    let areas = s(&["cart"]);
    let mapped = pv::plan(&pv::PlanInput {
        workflows: &w,
        changed: &c,
        base: "main",
        repo_labels: &s(&["e2e-all"]),
        on_pr: &[],
        preferred: &[],
        areas: &areas,
    });
    assert_eq!(mapped.add, s(&["e2e:cart"]));
}

fn facts(preview: Option<pv::State>) -> Facts {
    Facts {
        head: "abc1234def".into(),
        files: changed()
            .into_iter()
            .map(|path| FileChange {
                path,
                status: "modified".into(),
                previous: String::new(),
                changed: 4,
            })
            .collect(),
        files_complete: true,
        checks_read: true,
        checks: vec![
            CheckFact {
                name: "Unit tests".into(),
                outcome: Outcome::Passed,
                url: String::new(),
            },
            CheckFact {
                name: "preview deploy".into(),
                outcome: Outcome::DidNotRun,
                url: String::new(),
            },
            CheckFact {
                name: "e2e (preview)".into(),
                outcome: Outcome::DidNotRun,
                url: String::new(),
            },
            CheckFact {
                name: "deploy (stage)".into(),
                outcome: Outcome::DidNotRun,
                url: String::new(),
            },
        ],
        preview,
        ..Default::default()
    }
}

#[test]
fn a_skipped_preview_check_is_a_gap_never_evidence() {
    let f = facts(None);
    assert_eq!(
        common::pr_facts::preview_gaps(&f),
        s(&["preview deploy", "e2e (preview)"])
    );
    let b = common::pr_facts::body_of(&f, &[]);
    assert!(b.evidence.contains(&format!(
        "`preview deploy`: {}",
        common::pr_facts::GAP_WORDS
    )));
    assert!(!b
        .evidence
        .contains("`e2e (preview)`: skipped (its conditions left this PR out)"));
    // A staging deploy is not this pull request's to start.
    assert!(b
        .evidence
        .contains("`deploy (stage)`: skipped (its conditions left this PR out)"));
}

#[test]
fn the_pages_are_shown_at_both_widths_once_the_preview_is_checked() {
    let st = pv::State {
        head: "abc1234def".into(),
        stage: Stage::Checked,
        url: "https://pr-1.preview.acme.example".into(),
        shots: vec![
            pv::Shot {
                page: "/cart".into(),
                width: "desktop".into(),
                src:
                    "https://github.com/acme/storefront/blob/c1/pr-1/abc/cart-desktop.png?raw=true"
                        .into(),
            },
            pv::Shot {
                page: "/cart".into(),
                width: "phone".into(),
                src: "https://github.com/acme/storefront/blob/c1/pr-1/abc/cart-phone.png?raw=true"
                    .into(),
            },
        ],
        ..Default::default()
    };
    let b = common::pr_facts::body_of(&facts(Some(st)), &[]);
    match b.screens {
        Some(common::pr_body::Screens::Pages(p)) => {
            assert_eq!(p.len(), 1);
            assert!(p[0].1.ends_with("cart-desktop.png?raw=true"));
            assert!(p[0].2.ends_with("cart-phone.png?raw=true"));
        }
        other => panic!("pages expected, got {other:?}"),
    }
    assert!(b
        .evidence
        .contains("Preview: https://pr-1.preview.acme.example"));
    // Still deploying: it says so, never "no runnable preview".
    let deploying = pv::State {
        head: "abc1234def".into(),
        stage: Stage::Deploying,
        ..Default::default()
    };
    let b = common::pr_facts::body_of(&facts(Some(deploying)), &[]);
    let Some(common::pr_body::Screens::Missing(why)) = b.screens else {
        panic!("a line expected");
    };
    assert!(why.contains("still deploying"), "{why}");
}

#[test]
fn how_to_check_is_the_changed_specs_and_tests() {
    let suite = pv::Suite {
        dir: "apps/storefront/e2e".into(),
        runner: "playwright".into(),
    };
    let mut c = changed();
    c.push("apps/storefront/e2e/tests/cart.spec.ts".into());
    let how = pv::how_to_check(&c, Some(&suite), "npx vitest run");
    assert!(
        how.contains("npx playwright test tests/cart.spec.ts"),
        "{how}"
    );
    assert!(how.contains("apps/storefront/src/test/lib/validation.test.ts"));
}

#[test]
fn the_run_page_says_what_it_waits_on_in_one_line() {
    let standing = common::merge_standing::decide(
        "acme/storefront",
        &common::merge_standing::Facts {
            head: "abc1234def".into(),
            reviewer_on: true,
            own_verdict: Some(("APPROVE".into(), "abc1234def".into())),
            auto_merge: true,
            require_human_approval: true,
            ..Default::default()
        },
    );
    let preview = pv::State {
        stage: Stage::Checked,
        ..Default::default()
    };
    let line = common::waiting_line::line(&common::waiting_line::Inputs {
        pr: 42,
        standing: Some(&standing),
        hold: None,
        preview: Some(&preview),
        checks_passed: true,
    });
    assert_eq!(
        line,
        "Waiting on: an approving review from a person on #42 (this repo requires one before CoderHelm merges). Ready for review: checks passed, preview checked."
    );
}

/// The same review, a second pull request: its Open items told a reader to
/// run `npm test` in an unrelated function's folder, and it said the e2e
/// log couldn't be read while the e2e workflow's comment named the failing
/// test. "How to check" and Open items come from the jobs that test the
/// changed paths; a failure is said from its own report.
#[test]
fn open_items_name_the_job_that_covers_the_change_and_failures_are_read() {
    use common::e2e::failure_read as fr;
    use common::pr_facts::{Closer, OpenItem};
    let jobs = common::ci_cover::covering_jobs(
        &[(
            "storefront.yml".to_string(),
            "on:\n  pull_request:\n    paths: ['apps/storefront/**']\njobs:\n  unit:\n    name: Storefront unit tests\n    defaults:\n      run:\n        working-directory: apps/storefront\n    steps:\n      - run: npm test\n".to_string(),
        )],
        &changed(),
        "main",
    );
    let mut failure = fr::read(
        "e2e (preview)",
        &fr::Sources {
            comment: "1 failed\n  1) [chromium] › tests/cart.spec.ts:9:3 › Cart › shows the gift note length error\n    Error: expect(locator).toBeVisible() failed".into(),
            ..Default::default()
        },
    )
    .unwrap();
    failure.cause = fr::cause(&failure, &changed(), Some(false));
    let st = pv::State {
        head: "abc1234def".into(),
        stage: Stage::Failed,
        ci_jobs: jobs,
        failures: vec![failure],
        ..Default::default()
    };
    let mut f = facts(None);
    f.open = vec![
        OpenItem {
            text: "Run `cd workers/invoice-export && npm test` before merge".into(),
            closer: Closer::CoderHelm,
        },
        OpenItem {
            text: "CoderHelm couldn't read the log of the E2E run".into(),
            closer: Closer::CoderHelm,
        },
        OpenItem {
            text: "Run `cd apps/storefront && npm test`".into(),
            closer: Closer::CoderHelm,
        },
    ];
    f.how_to_check = "`cd workers/invoice-export && npm test`".into();
    crate::passes::description_facts::with_preview(&mut f, Some(&st));
    let texts: Vec<&str> = f.open.iter().map(|o| o.text.as_str()).collect();
    assert_eq!(texts, vec!["Run `cd apps/storefront && npm test`"]);
    assert_eq!(f.how_to_check, "`cd apps/storefront && npm test`");
    assert!(f
        .evidence
        .iter()
        .any(|e| e.contains("`Storefront unit tests` in `apps/storefront` runs `npm test`")));
    let read = f
        .evidence
        .iter()
        .find(|e| e.starts_with("`e2e (preview)` failed"))
        .expect("the failure, read");
    assert!(
        read.contains("tests/cart.spec.ts › shows the gift note length error"),
        "{read}"
    );
    assert!(read.contains("This change caused it"), "{read}");
}
