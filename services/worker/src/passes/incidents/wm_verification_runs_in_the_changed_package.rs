//! wm. A pull request changed files in a subfolder package of a repository
//! (its own `package.json` with type-check, lint and build scripts, and
//! Playwright end-to-end specs in its `e2e/` folder). Every CI check passed.
//! The review's verification run read one command for the whole repository
//! and ran it at the root: the root manifest's install, a type-check script
//! the root manifest doesn't have, and a unit-test script the root doesn't
//! have either, handed the changed end-to-end spec. The first script stopped
//! with `Missing script: "typecheck"`, and the review requested changes on
//! a correct pull request because "the verification run failed".
//!
//! Guarantees: each changed file's checks run in its own package (the
//! nearest manifest above it), with the type-check its CI runs in that
//! folder when the script exists there, else the scripts its manifest has;
//! a changed unit test runs through its own package's test script; an
//! end-to-end spec never goes to a unit-test runner, and the pull request's
//! CI result stands for it. A step that couldn't start (a missing script or
//! runner, an install the change has nothing to do with) is CoderHelm's own
//! problem: the review says once that its verification couldn't run and
//! why, and never holds the merge on it. A check or test that ran and
//! failed still requests changes.

use crate::passes::review_agent::decide_verdict;
use crate::passes::review_verify::{judge, plan, script, Kind, Outcome, Plan, STEP_MARK};
use std::collections::HashMap;

const ROOT_PKG: &str = r#"{"name":"repo","private":true,"scripts":{"lint":"eslint ."}}"#;

const APP_PKG: &str = r#"{
  "name": "app",
  "scripts": {
    "typecheck": "tsc --noEmit",
    "lint": "eslint .",
    "build": "vite build",
    "test:e2e": "playwright test"
  },
  "devDependencies": {"@playwright/test": "1.0.0", "typescript": "5.0.0"}
}"#;

const LIB_PKG: &str = r#"{
  "name": "lib",
  "scripts": {"check-types": "tsc -p .", "test": "vitest run"},
  "devDependencies": {"vitest": "1.0.0"}
}"#;

/// The app's CI runs its type-check in its folder; another job runs a
/// unit-test script at the root that no manifest has.
const WORKFLOW: &str = r#"
on: pull_request
jobs:
  app:
    runs-on: ubuntu-latest
    defaults:
      run:
        working-directory: app
    steps:
      - uses: actions/checkout@v4
      - run: npm ci
      - run: npm run typecheck
      - run: npm run lint
  unit:
    runs-on: ubuntu-latest
    steps:
      - run: npm ci
      - run: npm run test:unit
"#;

const SPEC: &str = "app/e2e/require-login.spec.ts";
const SOURCE: &str = "app/src/routes/login.ts";

fn tree() -> Vec<String> {
    [
        "package.json",
        "package-lock.json",
        ".github/workflows/ci.yml",
        "app/package.json",
        "app/package-lock.json",
        "app/tsconfig.json",
        "app/playwright.config.ts",
        SOURCE,
        SPEC,
        "lib/package.json",
        "lib/package-lock.json",
        "lib/src/sum.ts",
        "lib/src/sum.test.ts",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect()
}

fn texts() -> HashMap<String, String> {
    [
        ("package.json", ROOT_PKG),
        ("app/package.json", APP_PKG),
        ("lib/package.json", LIB_PKG),
    ]
    .iter()
    .map(|(p, t)| (p.to_string(), t.to_string()))
    .collect()
}

fn workflows() -> Vec<(String, String)> {
    vec![(".github/workflows/ci.yml".into(), WORKFLOW.into())]
}

fn planned(changed: &[&str]) -> Plan {
    let t = texts();
    let read = |p: &str| t.get(p).cloned();
    let changed: Vec<String> = changed.iter().map(|s| s.to_string()).collect();
    plan(&tree(), &changed, &workflows(), &read)
}

/// The app change's run: what each step printed, by its step number.
fn output(steps: usize, codes: &[(usize, i32, &str)]) -> String {
    let mut out = String::new();
    for (n, code, text) in codes {
        if *code != 0 {
            out.push_str(&format!("--- verify step {n} output ---\n{text}\n"));
        }
    }
    for n in 1..=steps {
        let code = codes
            .iter()
            .find(|(k, _, _)| *k == n)
            .map_or(0, |(_, c, _)| *c);
        out.push_str(&format!("{STEP_MARK} {n} {code}\n"));
    }
    out
}

#[test]
fn a_subfolder_change_runs_in_its_package_with_its_real_scripts() {
    let p = planned(&[SOURCE, SPEC]);
    let cmds: Vec<&str> = p.steps.iter().map(|s| s.cmd.as_str()).collect();
    assert_eq!(
        cmds,
        [
            "cd 'app' && npm ci --no-audit --no-fund --workspaces=false",
            "cd 'app' && npm run typecheck",
        ],
        "the app's own install and CI's type-check, in its folder"
    );
    assert!(p.steps.iter().all(|s| s.dir == "app"));
    // Nothing runs at the root, and no script a manifest lacks is named.
    assert!(!cmds.iter().any(|c| c.contains("test:unit")));
    assert!(!cmds.iter().any(|c| c.starts_with("cd '.'")));
    // The end-to-end spec isn't handed to a unit-test runner.
    assert!(!cmds.iter().any(|c| c.contains("require-login")));
    assert_eq!(p.left_out.len(), 1);
    assert!(p.left_out[0].contains(SPEC) && p.left_out[0].contains("end-to-end spec"));
    assert!(script(&p.steps).contains("( cd 'app' && npm run typecheck )"));
}

#[test]
fn a_package_without_a_ci_line_runs_the_scripts_its_manifest_has() {
    let p = planned(&["lib/src/sum.ts", "lib/src/sum.test.ts"]);
    let cmds: Vec<&str> = p.steps.iter().map(|s| s.cmd.as_str()).collect();
    assert_eq!(
        cmds[0],
        "cd 'lib' && npm ci --no-audit --no-fund --workspaces=false"
    );
    assert_eq!(cmds[1], "cd 'lib' && npm run check-types");
    assert_eq!(p.steps[2].kind, Kind::Test);
    assert!(
        cmds[2].contains("lib")
            && cmds[2].contains("vitest run")
            && cmds[2].contains("sum.test.ts"),
        "the changed unit test through its own package's script: {}",
        cmds[2]
    );
    assert!(p.left_out.is_empty());
}

#[test]
fn a_missing_script_is_coderhelms_problem_and_never_a_hold() {
    let p = planned(&[SOURCE]);
    let out = output(
        p.steps.len(),
        &[(
            2,
            1,
            "npm error Missing script: \"typecheck\"\nnpm error\nnpm error To see a list of scripts, run:\nnpm error   npm run",
        )],
    );
    let v = judge(&p, &[SOURCE.to_string()], &out);
    assert_eq!(v.outcome, Outcome::Incomplete);
    assert!(!v.blocks());
    assert_eq!(decide_verdict(&[], 0, &[], v.blocks()), "APPROVE");
    assert!(!v.md.contains("FAILED"), "{}", v.md);
    assert_eq!(v.md.matches("couldn't run").count(), 1, "{}", v.md);
    assert!(v.md.contains("CoderHelm's problem, not the change's"));
    assert!(v.md.contains("CI results stand for that part"));
    assert!(v.md.contains("Missing script"));

    // An install the change has nothing to do with: CoderHelm's too, and
    // the checks after it are said with it, not run.
    let out = output(
        p.steps.len(),
        &[(1, 1, "npm error network ETIMEDOUT"), (2, -1, "")],
    );
    let v = judge(&p, &[SOURCE.to_string()], &out);
    assert!(!v.blocks());
    assert!(v.md.contains("touches none of its dependency files"));
}

#[test]
fn a_real_failure_of_the_change_still_blocks() {
    let p = planned(&[SOURCE]);
    let out = output(
        p.steps.len(),
        &[(
            2,
            2,
            "src/routes/login.ts(12,7): error TS2322: Type 'string' is not assignable to type 'number'.",
        )],
    );
    let v = judge(&p, &[SOURCE.to_string()], &out);
    assert_eq!(v.outcome, Outcome::Failed);
    assert!(v.blocks());
    assert_eq!(decide_verdict(&[], 0, &[], v.blocks()), "REQUEST_CHANGES");
    assert!(v.md.contains("**FAILED** (exit 2)") && v.md.contains("TS2322"));

    // A unit test that ran and failed is the change's too.
    let p = planned(&["lib/src/sum.ts", "lib/src/sum.test.ts"]);
    let out = output(
        p.steps.len(),
        &[(
            3,
            1,
            "FAIL src/sum.test.ts > adds\nAssertionError: expected 3 to be 4",
        )],
    );
    assert!(judge(&p, &["lib/src/sum.ts".to_string()], &out).blocks());
}

#[test]
fn the_review_reads_the_verdict_from_the_judged_run() {
    let src = include_str!("../review_pr.rs");
    assert!(src.contains("verify_failed = v.blocks();"));
    let agent = include_str!("../review_agent.rs");
    assert!(agent.contains("check_plan::read(github, owner, repo, head_sha, changed_files, false)"));
    assert!(!agent.contains("super::detect_ci_test(github, owner, repo, head_sha)"));
}
