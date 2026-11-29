//! cm. A storefront ticket in a monorepo (the web app under
//! `apps/storefront`, a shared `packages/ui`, one small worker) was told
//! its test environment came from the invoice export worker's release
//! workflow: install `(cd workers/invoice-export && npm ci)`, tests
//! `(cd workers/invoice-export && npm test)`. That workflow sorts first and
//! runs only for `workers/invoice-export/**`; the run read the first job
//! with a test step and stopped. Every sandbox command of the run went
//! through the worker's install, and the coder was told to run the
//! worker's tests "directly" for a change to the storefront. Before that,
//! many of the coder's own test commands for that app failed to start or
//! were refused.
//!
//! Guarantee: the CI job chosen is the one whose tests run for the files
//! the run plans to change: a workflow filtered to other paths, or a job
//! that runs in a folder none of them is in, is taken only when nothing
//! fits better, and with no files a job that runs on every change from the
//! root comes first. A run's record made for another package's job is
//! worked out again (`test_env::from_workflows_for`, `TestEnv::misses`,
//! `test_setup::for_run`).

use common::test_env::{from_workflows, from_workflows_for, Kind};

const WORKER: &str = r#"
name: Release invoice export worker
on:
  push:
    branches: [main]
    paths:
      - 'workers/invoice-export/**'
      - '.github/workflows/release-invoice-export.yml'
  pull_request:
    types: [opened, synchronize, reopened]
    paths:
      - 'workers/invoice-export/**'
jobs:
  check:
    name: worker tests
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-node@v4
        with:
          node-version: '20'
      - name: Install
        working-directory: workers/invoice-export
        run: npm ci
      - name: Test
        working-directory: workers/invoice-export
        run: npm test
"#;

const SUITE: &str = r#"
name: CI
on:
  pull_request:
    branches: [main]
  push:
    branches: [main]
jobs:
  unit:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: pnpm/action-setup@v4
      - uses: actions/setup-node@v4
        with:
          node-version: '20'
      - name: Install
        run: pnpm install --frozen-lockfile
      - name: UI package tests
        run: pnpm --filter ui test
      - name: Storefront tests
        run: pnpm --filter storefront test -- --run
"#;

fn workflows() -> Vec<(String, String)> {
    // The order the repository lists them in: the worker's sorts first.
    vec![
        (
            ".github/workflows/release-invoice-export.yml".into(),
            WORKER.into(),
        ),
        (".github/workflows/ci.yml".into(), SUITE.into()),
    ]
}

fn tree() -> Vec<String> {
    vec![
        "pnpm-lock.yaml".into(),
        "package.json".into(),
        "workers/invoice-export/package-lock.json".into(),
    ]
}

#[test]
fn a_storefront_change_gets_the_storefront_suite_not_the_workers() {
    let focus = vec![
        "apps/storefront/src/components/cart/gift-note.tsx".to_string(),
        "apps/storefront/src/components/cart/gift-note.test.tsx".to_string(),
    ];
    let env = from_workflows_for(&workflows(), &tree(), &focus).expect("a test job");
    assert!(env.source.contains("ci.yml"), "{}", env.source);
    assert_eq!(env.kind, Kind::Node);
    assert!(env.dir.is_empty());
    assert_eq!(env.install, vec!["pnpm install --frozen-lockfile"]);
    assert!(env.test.iter().any(|t| t.contains("--filter storefront")));
    assert!(
        !env.summary().contains("invoice-export"),
        "{}",
        env.summary()
    );
    assert!(!env.misses(&focus));
}

#[test]
fn with_no_files_the_root_suite_comes_before_a_filtered_package() {
    let env = from_workflows(&workflows(), &tree()).expect("a test job");
    assert!(env.source.contains("ci.yml"), "{}", env.source);
}

#[test]
fn a_change_to_the_worker_gets_the_workers_job() {
    let focus = vec!["workers/invoice-export/src/export.ts".to_string()];
    let env = from_workflows_for(&workflows(), &tree(), &focus).expect("a test job");
    assert!(env.source.contains("invoice-export"), "{}", env.source);
    assert!(env
        .test
        .iter()
        .all(|t| t.contains("workers/invoice-export")));
    assert!(!env.misses(&focus));
}

/// The record the run kept from the earlier version names the worker's
/// job: for a storefront change it is worked out again.
#[test]
fn a_record_for_another_package_is_worked_out_again() {
    let old = from_workflows_for(
        &workflows(),
        &tree(),
        &["workers/invoice-export/src/export.ts".to_string()],
    )
    .unwrap();
    assert!(old.misses(&["apps/storefront/src/app/page.tsx".to_string()]));
    // No files to judge by: the record stands.
    assert!(!old.misses(&[]));
}

/// Only another package's job exists: it is still used, nothing better
/// fits (the sandbox needs some install).
#[test]
fn the_only_job_is_used_when_nothing_fits_better() {
    let env = from_workflows_for(
        &workflows()[..1],
        &tree(),
        &["apps/storefront/src/app/page.tsx".to_string()],
    )
    .expect("the worker's job, for want of another");
    assert!(env.source.contains("invoice-export"));
}
