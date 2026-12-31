//! zz. CI's lint step wrote its report to `"$METRICS_DIR/eslint-report.json"`
//! and read its own exit code. CoderHelm took the word with a variable for a
//! list of files and put the branch's changed files there, so the linter
//! wrote its report over the first one, a test. That file then failed lint
//! and the test run, a finished fix looked red twice, and the run gave up
//! without pushing it.
//!
//! Guarantee: a variable is a list of files only when it is known to be one.
//! A value comes from the workflow, and a command that needs what only CI
//! knows is left to CI, and said. A script that reads its own exit code runs
//! whole. Whatever a check writes over is put back before the next one. A
//! result kept from before holds no fix: its checks run again.

use crate::clients::sandbox::check_keys;
use crate::passes::check_plan;
use crate::passes::checks::{self, CheckKind, Step, Workflow};
use crate::passes::held_fix::{from_record, to_record, HeldFix, Waiting};
use crate::passes::proof::SandboxRecord;
use crate::passes::push_checks::{decide, Gate};
use crate::passes::review_verify::Plan;

const CI: &str = r#"
name: CI
on: pull_request
jobs:
  lint:
    runs-on: ubuntu-latest
    env:
      METRICS_DIR: /tmp/lint-metrics
    steps:
      - uses: actions/checkout@v4
      - run: npm ci
      - run: mkdir -p "$METRICS_DIR"
      - name: ESLint
        run: |
          npx eslint . --format json --output-file "$METRICS_DIR/eslint-report.json" && exit 0
          code=$?
          npx eslint . --quiet || true
          if [ "$code" = 2 ]; then
            echo "::error::Fixed violations are still listed. Run npm run lint:prune and commit it."
          fi
          exit "$code"
"#;

/// ESLint as far as this needs it: `--output-file` writes its report, exit 1
/// for a source that is no code, exit 2 for a fixed violation still listed.
const NPX: &str = r#"#!/bin/bash
out=
while [ $# -gt 0 ]; do
  case "$1" in --output-file) out=$2; shift;; esac
  shift
done
code=0
if [ -f still-listed ]; then code=2; fi
if grep -l '^\[{' src/*.js; then echo "1:1 error no-unused-expressions"; code=1; fi
if [ -n "$out" ]; then echo '[{"messages":[]}]' > "$out" || exit 9; fi
exit $code
"#;

const TEST: &str = "src/cart.test.js";

fn changed() -> Vec<String> {
    vec![TEST.into(), "src/cart.js".into()]
}

/// The check steps of the fix: CI's lint, then the package's tests.
fn steps(ci: &str) -> Vec<Step> {
    let commands = checks::pr_commands(
        &[Workflow {
            path: ".github/workflows/ci.yml".into(),
            text: ci.into(),
        }],
        "main",
    );
    let mut steps = checks::with_changed_files(&checks::mirrored_steps(&commands), &changed());
    steps.push(Step {
        kinds: vec![CheckKind::Tests],
        cmd: format!(
            "grep -q '^test(' {TEST} || {{ echo ' FAIL  {TEST} > Your test suite must contain at least one test'; exit 1; }}"
        ),
        scope: None,
    });
    steps
}

/// Runs the steps in a repository of the fix's, and gives the run's output
/// and the test file after it.
fn run(name: &str, steps: &[Step], extra: &[&str]) -> (String, String) {
    use std::os::unix::fs::PermissionsExt;
    let dir = std::env::temp_dir().join(format!("ch-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("repo/src")).unwrap();
    std::fs::create_dir_all(dir.join("bin")).unwrap();
    std::fs::write(dir.join("bin/npx"), NPX).unwrap();
    std::fs::set_permissions(dir.join("bin/npx"), std::fs::Permissions::from_mode(0o755)).unwrap();
    std::fs::write(dir.join("repo").join(TEST), "test('adds up', () => {});\n").unwrap();
    std::fs::write(dir.join("repo/src/cart.js"), "export const a = 1;\n").unwrap();
    for f in extra {
        std::fs::write(dir.join("repo").join(f), "x").unwrap();
    }
    let path = format!(
        "{}:{}",
        dir.join("bin").display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let out = std::process::Command::new("bash")
        .arg("-c")
        .arg(checks::script_here(steps))
        .current_dir(dir.join("repo"))
        .env("PATH", path)
        .output()
        .expect("bash runs");
    let after = std::fs::read_to_string(dir.join("repo").join(TEST)).unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    (String::from_utf8_lossy(&out.stdout).to_string(), after)
}

/// The push gate's answer to a run of `steps`.
fn gate(steps: &[Step], output: &str) -> (SandboxRecord, Gate) {
    let judged = check_plan::judge(&Plan::default(), steps, &changed(), output);
    let mut record = SandboxRecord::from_steps(steps, &judged.codes);
    record.steps = check_plan::step_runs(steps, &judged, output);
    let gate = decide(&record, &judged.lines(steps), &changed());
    (record, gate)
}

#[test]
fn a_finished_fix_on_such_a_repository_is_pushed() {
    let steps = steps(CI);
    assert_eq!(steps.len(), 2, "CI's lint and the tests: {steps:?}");
    let (out, after) = run("pushed", &steps, &[]);
    assert_eq!(after, "test('adds up', () => {});\n", "{out}");
    assert_eq!(
        checks::step_results(&out, 2),
        vec![Some(0), Some(0)],
        "{out}"
    );
    let (_, gate) = gate(&steps, &out);
    let Gate::Push(Some(line)) = gate else {
        panic!("the fix is whole: {gate:?}");
    };
    assert!(line.contains("- lint: PASS"), "{line}");
    assert!(line.contains("- tests: PASS"), "{line}");
}

#[test]
fn cis_own_red_is_red_here_with_its_words() {
    let steps = steps(CI);
    let (out, _) = run("listed", &steps, &["still-listed"]);
    assert_eq!(
        checks::step_results(&out, 2),
        vec![Some(2), Some(0)],
        "{out}"
    );
    assert!(out.contains("::error::Fixed violations are still listed"));
}

/// The command as it was made: even so the change's own file is whole for
/// every check after it.
#[test]
fn a_check_that_writes_over_a_file_fails_nothing_after_it() {
    let mut steps = steps(CI);
    steps[0].cmd = format!("npx eslint . --output-file {TEST} &&\nnpx eslint . --quiet");
    let (out, after) = run("over", &steps, &[]);
    assert_eq!(after, "test('adds up', () => {});\n", "{out}");
    assert_eq!(
        checks::step_results(&out, 2),
        vec![Some(0), Some(0)],
        "{out}"
    );
    assert!(matches!(gate(&steps, &out).1, Gate::Push(_)));
}

/// A run held on the old command's result: Retry runs the checks again, and
/// what is red then holds the fix like any red.
#[test]
fn a_result_kept_from_before_holds_no_fix() {
    let steps = steps(CI);
    let red = format!(
        "--- tests failed (exit 1), last output ---\n FAIL  {TEST} > Your test suite must contain at least one test\n{}\nCODERHELM_STEP 1 0\nCODERHELM_STEP 2 1\n",
        checks::SUMMARY
    );
    let (record, held) = gate(&steps, &red);
    let Gate::Hold(hold) = held else {
        panic!("a red test holds a fix");
    };
    let fix = HeldFix {
        repo: "acme/shop".into(),
        ..Default::default()
    };
    let twice =
        fix.clone()
            .held(&hold.said, &hold.failures, None)
            .held(&hold.said, &hold.failures, None);
    assert!(twice.stuck());
    // As a run recorded it before.
    let old = |h: &HeldFix| {
        let mut v = serde_json::to_value(h).unwrap();
        v.as_object_mut().unwrap().remove("reading");
        from_record(&v.to_string())
    };
    let now = old(&twice);
    assert_eq!(now.recheck.as_deref(), Some(""));
    assert!(!now.stuck());
    let on = now.retried().begin("acme/shop", &[], "", &[], true);
    assert!(on.recheck.is_some(), "Retry goes on from the kept fix");
    assert!(on.brief().contains("a failure that is gone"));
    // Its work is gone: there is nothing to check again.
    assert!(old(&twice)
        .begin("acme/shop", &[], "", &[], false)
        .recheck
        .is_none());
    // The result that waited goes too, its account stays.
    let waits = fix.held(
        &hold.said,
        &hold.failures,
        Some(Waiting {
            head: "abc".into(),
            sandbox: record,
            notes: "Adds the total up.".into(),
            ..Default::default()
        }),
    );
    let now = old(&waits);
    assert!(now.waiting.is_none());
    assert_eq!(now.recheck.as_deref(), Some("Adds the total up."));
    // Red again under today's reading, it is held and stays held.
    let again = from_record(&to_record(&now.held(&hold.said, &hold.failures, None)));
    assert!(again.recheck.is_none() && again.failures == hold.failures);
    assert!(again.held(&hold.said, &hold.failures, None).stuck());
    // The same command on the same tree is asked anew.
    let before = &common::sha256_hex(&["npm test"])[..16];
    assert!(!check_keys("run", "tree", "npm test").0.contains(before));

    let step = include_str!("../implement.rs");
    let recheck = step.find("if let Some(notes) = &held.recheck {").unwrap();
    let model = step.find("executor.write_executor.warm_checks().await;");
    assert!(recheck < model.unwrap(), "the checks come before the model");
    assert!(step.contains("lines.extend(super::checks::left_to_ci(&self.ci_commands));"));
}
