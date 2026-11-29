//! wp. The review's verification learned to run each changed package's
//! checks in its own folder (case `wm`), but the coder paths still read one
//! command for the whole repository: the root manifest's install and
//! scripts, a type-check line from any workflow and the first unit-test line
//! of any workflow, with the changed test files appended. In a monorepo the
//! coder's run_checks, the settle build, the dependency fix's probes and a
//! bug fix's unit test before and after all ran at the root, named scripts
//! the root manifest doesn't have, and handed end-to-end specs to a unit
//! runner. The command broke before testing anything, and the coder read
//! that as its change failing: another fix round, or a bump taken out, for
//! CoderHelm's own command.
//!
//! Guarantees: every coder path plans its checks with the review's planner
//! (`check_plan`): each changed file's package, its install and checks in
//! its folder, only scripts its manifest has, no end-to-end spec in a unit
//! runner. Each run is read the way the review reads it: a step that
//! couldn't start (a missing script or runner, an install the change has
//! nothing to do with, exit 127 or 137, a filter that matched no test) is
//! CoderHelm's own problem. The coder is told it once, as a tool problem;
//! it never fails the gate, never starts a fix round, never takes a bump
//! out, and a fix's commit says `Unverified:` for that part instead of
//! red. A check or test that ran and failed still counts against the
//! change.

use std::collections::HashMap;

use common::push_gate::{self, Verdict};

use crate::passes::check_plan::{self, Repo};
use crate::passes::checks::{self, CheckKind};
use crate::passes::proof::SandboxRecord;
use crate::passes::review_verify::StepRead;

const ROOT_PKG: &str = r#"{"name":"repo","private":true,"scripts":{"lint":"eslint ."}}"#;

const SHOP_PKG: &str = r#"{
  "name": "shop",
  "scripts": {
    "typecheck": "tsc --noEmit",
    "test": "vitest run"
  },
  "devDependencies": {"vitest": "1.0.0"}
}"#;

const E2E_PKG: &str = r#"{
  "name": "e2e",
  "scripts": {"test": "playwright test"},
  "devDependencies": {"@playwright/test": "1.0.0"}
}"#;

/// CI runs a unit-test script at the root that no manifest has: the line
/// the old helpers picked first.
const WORKFLOW: &str = r#"
on: pull_request
jobs:
  unit:
    runs-on: ubuntu-latest
    steps:
      - run: npm ci
      - run: npm run test:unit
"#;

const SOURCE: &str = "shop/src/cart/total.ts";
const UNIT: &str = "shop/src/cart/total.test.ts";
const SPEC: &str = "e2e/tests/checkout.spec.ts";

fn repo() -> Repo {
    let tree: Vec<String> = [
        "package.json",
        "package-lock.json",
        ".github/workflows/ci.yml",
        "shop/package.json",
        "shop/package-lock.json",
        "shop/tsconfig.json",
        "e2e/package.json",
        "e2e/package-lock.json",
        "e2e/playwright.config.ts",
        SOURCE,
        UNIT,
        SPEC,
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    let texts: HashMap<String, String> = [
        ("package.json", ROOT_PKG),
        ("shop/package.json", SHOP_PKG),
        ("e2e/package.json", E2E_PKG),
    ]
    .iter()
    .map(|(p, t)| (p.to_string(), t.to_string()))
    .collect();
    Repo {
        tree,
        workflows: vec![(".github/workflows/ci.yml".into(), WORKFLOW.into())],
        texts,
    }
}

fn files(f: &[&str]) -> Vec<String> {
    f.iter().map(|s| s.to_string()).collect()
}

/// A `checks::script` run's output: each failing step's header and text,
/// then every step's code.
fn run(steps: &[checks::Step], failing: &[(usize, i32, &str)]) -> String {
    let mut out = String::new();
    for (n, c, text) in failing {
        out.push_str(&format!(
            "--- {} failed (exit {c}), last output ---\n{text}\n",
            steps[*n].label()
        ));
    }
    out.push_str("=== CoderHelm check summary ===\n");
    for n in 0..steps.len() {
        let c = failing.iter().find(|f| f.0 == n).map_or(0, |f| f.1);
        out.push_str(&format!("CODERHELM_STEP {} {c}\n", n + 1));
    }
    out
}

fn gate(steps: &[checks::Step], j: &check_plan::Judged, changed: &[String]) -> Verdict {
    let mut rec = SandboxRecord::from_steps(steps, &j.codes);
    rec.failure = j.unchecked_reason();
    push_gate::verdict(&crate::passes::push_checks::checked_of(&rec, changed))
}

#[test]
fn the_coders_checks_run_in_the_changed_package_with_its_real_scripts() {
    let changed = files(&[SOURCE, UNIT, SPEC]);
    let plan = repo().plan(&changed);
    let all = check_plan::steps(&plan);
    let cmds: Vec<&str> = all.iter().map(|s| s.cmd.as_str()).collect();
    // The spec's own package is only installed; the shop runs its checks.
    let steps: Vec<&checks::Step> = all.iter().filter(|s| s.cmd.contains("shop")).collect();
    assert_eq!(
        steps[..2]
            .iter()
            .map(|s| s.cmd.as_str())
            .collect::<Vec<_>>(),
        [
            "cd 'shop' && npm ci --no-audit --no-fund --workspaces=false",
            "cd 'shop' && npm run typecheck",
        ]
    );
    assert!(steps[2].cmd.contains("vitest run") && steps[2].cmd.contains("cart/total.test.ts"));
    assert_eq!(steps[2].kinds, vec![CheckKind::Tests]);
    assert_eq!(all.len(), 4);
    // Nothing at the root, no script a manifest lacks, no spec in a unit runner.
    assert!(!cmds.iter().any(|c| c.contains("test:unit")));
    assert!(!cmds.iter().any(|c| c.starts_with("cd '.'")));
    assert!(!cmds.iter().any(|c| c.contains("checkout.spec")));
    assert!(plan.left_out.iter().any(|l| l.contains(SPEC)));
}

#[test]
fn a_missing_script_is_coderhelms_problem_told_once_and_never_a_fix_round() {
    let changed = files(&[SOURCE]);
    let plan = repo().plan(&changed);
    let steps = check_plan::steps(&plan);
    let out = run(
        &steps,
        &[(
            1,
            1,
            "npm error Missing script: \"typecheck\"\nnpm error To see a list of scripts",
        )],
    );
    let j = check_plan::judge(&plan, &steps, &changed, &out);
    assert!(
        !j.failed,
        "the gate holds the coder only on the change's failures"
    );
    assert_eq!(j.codes, vec![Some(0), None]);
    let lines = j.lines(&steps);
    assert!(lines[1].contains("not run, CoderHelm's own problem"));
    assert!(!lines.iter().any(|l| l.contains("FAIL")));
    // Told once, as a tool problem.
    let mut told = Vec::new();
    let note = check_plan::own_note(&j.own, &mut told).unwrap();
    assert!(note.contains("CoderHelm's own problem, not your change's"));
    assert!(note.contains("Missing script"));
    assert!(check_plan::own_note(&j.own, &mut told).is_none());
    // A fix's commit says why it's unverified; it is never held as red.
    assert!(
        matches!(gate(&steps, &j, &changed), Verdict::Unverified(w) if w.contains("CoderHelm's own check"))
    );

    // Exit 127 and an out-of-memory sandbox read the same way.
    for (code, text) in [(127, "sh: 1: tsc: not found"), (137, "Killed")] {
        let j = check_plan::judge(&plan, &steps, &changed, &run(&steps, &[(1, code, text)]));
        assert!(!j.failed && j.own.len() == 1, "exit {code}");
    }
    // An install the change has nothing to do with: the check after it is
    // said with it, not run.
    let out = run(
        &steps,
        &[
            (0, 1, "npm error network ETIMEDOUT"),
            (1, 1, "sh: tsc: not found"),
        ],
    );
    let j = check_plan::judge(&plan, &steps, &changed, &out);
    assert!(!j.failed);
    assert_eq!(j.reads[1], StepRead::Skipped);
}

#[test]
fn a_real_failure_of_the_change_still_counts() {
    let changed = files(&[SOURCE, UNIT]);
    let plan = repo().plan(&changed);
    let steps = check_plan::steps(&plan);
    let out = run(
        &steps,
        &[(
            1,
            2,
            "src/cart/total.ts(4,3): error TS2322: Type 'string' is not assignable",
        )],
    );
    let j = check_plan::judge(&plan, &steps, &changed, &out);
    assert!(j.failed);
    assert!(j.own.is_empty());
    assert!(matches!(gate(&steps, &j, &changed), Verdict::Red(_)));
    let out = run(
        &steps,
        &[(
            2,
            1,
            "FAIL src/cart/total.test.ts\nAssertionError: expected 3 to be 4",
        )],
    );
    assert!(check_plan::judge(&plan, &steps, &changed, &out).failed);
    // An install the change broke (its manifest changed) is the change's.
    let changed = files(&[SOURCE, "shop/package.json"]);
    let plan = repo().plan(&changed);
    let steps = check_plan::steps(&plan);
    let out = run(&steps, &[(0, 1, "npm error ERESOLVE could not resolve")]);
    assert!(check_plan::judge(&plan, &steps, &changed, &out).failed);
}

#[test]
fn a_dependency_probe_checks_the_bumped_package_and_never_blames_a_bump_for_coderhelm() {
    let changed = files(&["shop/package-lock.json", "shop/package.json"]);
    let probe = crate::passes::dep_fix::probe_checks(&repo(), &[], changed);
    let cmds: Vec<&str> = probe.steps.iter().map(|s| s.cmd.as_str()).collect();
    assert_eq!(
        cmds,
        [
            "cd 'shop' && npm ci --no-audit --no-fund --workspaces=false",
            "cd 'shop' && npm run typecheck",
            "cd 'shop' && npm run test",
        ],
        "the bumped package's install, type-check and whole unit suite, in its folder"
    );
    // A runner that wasn't installed: left out of the checks, said apart.
    let out = run(&probe.steps, &[(2, 1, "sh: 1: vitest: not found")]);
    let (checks, own) = probe.read(&out);
    assert_eq!(
        checks,
        vec![
            ("install".to_string(), true),
            ("typecheck".to_string(), true)
        ]
    );
    assert_eq!(own.len(), 1);
    // A suite that ran and failed with the bump is the bump's.
    let out = run(
        &probe.steps,
        &[(
            2,
            1,
            "FAIL src/cart/total.test.ts\nTypeError: x is not a function",
        )],
    );
    let (checks, own) = probe.read(&out);
    assert!(own.is_empty());
    assert!(checks.contains(&("tests".to_string(), false)));
}

#[test]
fn a_bug_fixs_unit_test_runs_in_its_package_and_a_tool_failure_is_never_a_proof() {
    let unit = files(&[UNIT]);
    let plan = repo().plan(&unit);
    let steps = check_plan::unit_steps(&plan).unwrap();
    assert_eq!(steps[0].kind, "install");
    assert_eq!(steps[1].kind, "unit");
    assert!(steps[1].cmd.contains("cart/total.test.ts") && !steps[1].cmd.contains("test:unit"));
    let out = |code: i32, text: &str| {
        format!(
            "--- unit failed (exit {code}) ---\n{text}\n{m} 1 0\n{m} 2 {code}\n",
            m = common::e2e::test_package::STEP_MARK
        )
    };
    // Fails before the fix, passes after: the proof.
    let before = check_plan::unit_result(
        &plan,
        &steps,
        &[Some(0), Some(1)],
        &out(1, "AssertionError"),
        &unit,
    );
    let after = check_plan::unit_result(&plan, &steps, &[Some(0), Some(0)], "", &unit);
    assert_eq!(before, Ok(Some(1)));
    assert_eq!(
        common::e2e::bug_rules::unit_proof(before.unwrap(), after.unwrap()),
        Ok(Some(
            "The unit test fails on the code before the fix and passes after it.".into()
        ))
    );
    // A runner that couldn't start is CoderHelm's, never "fails before".
    let r = check_plan::unit_result(
        &plan,
        &steps,
        &[Some(0), Some(127)],
        &out(127, "sh: vitest: not found"),
        &unit,
    );
    assert!(r.unwrap_err().contains("CoderHelm's own problem"));
    // An end-to-end spec has no unit run at all.
    assert!(check_plan::unit_steps(&repo().plan(&files(&[SPEC]))).is_err());
}

#[test]
fn every_coder_path_plans_with_the_shared_planner() {
    let implement = include_str!("../implement.rs");
    assert!(implement.contains("super::check_plan::judge(&plan, &steps, &changed, &o.output)"));
    assert!(implement.contains("check_plan::own_note(&judged.own"));
    let dep = include_str!("../dep_fix.rs");
    assert!(dep.contains("repo.plan_with_suites(&changed)"));
    assert!(dep.contains("self.checks.read(&o.output)"));
    let settle = include_str!("../settle.rs");
    assert!(settle.contains("rec.record_judged(&steps, &j, &o.output)"));
    let bug = include_str!("../test_bug.rs");
    assert!(bug.contains("check_plan::unit_result(&plan, &steps, &codes, &out, unit_files)"));
    let habits = include_str!("../habits_check.rs");
    assert!(habits.contains("check_plan::ci_test_for("));
    let helpers = include_str!("../mod.rs");
    for gone in [
        "fn detect_check_commands(",
        "fn detect_ci_test(",
        "fn detect_ci_typecheck(",
    ] {
        assert!(
            !helpers.contains(gone),
            "{gone} still picks a root-level command"
        );
    }
    for src in [implement, dep, settle, bug, habits] {
        assert!(!src.contains("detect_ci_test(") && !src.contains("detect_check_commands("));
    }
}
