//! The gates a fix passes before it is committed and pushed
//! (`common::push_gate`), read from the repository and the round's own
//! commit.
//!
//! - [`package_steps`]: the sandbox's checks come from the package that
//!   owns each touched file (its test, type-check and lint scripts), in
//!   place of a test command picked from the first workflow that has one.
//! - [`before_push`]: a CI fix round's commit is pushed only when its checks
//!   ran on its tree and passed, or the sandbox couldn't run them (the
//!   commit then says `Unverified:`), and when no test still names what it
//!   took out.
//! - A red step that was red with the same failures before the fix doesn't
//!   hold it (`common::whose_failure`): the commit says `Unverified:` and
//!   why, and CI decides. A browser suite is never a step: CI runs it.
//! - [`FixLedger`] on the run record (`ci_test_fixes`): two pushed fixes
//!   per failing test, then the fix rounds stop with the test named.

use aws_sdk_dynamodb::types::AttributeValue;
use common::browser_suite::is_browser_file;
use common::push_gate::{self, FileChange, FixLedger, Verdict};
use common::whose_failure::{self, Whose};

use super::checks::{CheckKind, Step};
use crate::clients::github::GitHubClient;
use crate::WorkerState;

/// The run record's field for [`FixLedger`].
pub(crate) const LEDGER_FIELD: &str = "ci_test_fixes";

/// What the packages owning a change check it with.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct PackageChecks {
    /// The sandbox steps.
    pub steps: Vec<Step>,
    /// The changed files whose package's only suite is a browser one: left
    /// to CI.
    pub browser: Vec<String>,
    /// GitHub didn't give the tree or a manifest: no step is no sign that
    /// there is none.
    pub unread: bool,
}

/// The sandbox steps for `changed`, from each owning package's own scripts
/// (`common::push_gate::package_steps`), read on `git_ref`.
pub(crate) async fn package_steps(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    git_ref: &str,
    changed: &[String],
) -> PackageChecks {
    if changed.is_empty() {
        return PackageChecks::default();
    }
    let Ok(tree) = github.get_tree(owner, repo, git_ref).await else {
        return PackageChecks {
            unread: true,
            ..Default::default()
        };
    };
    let root: Vec<String> = tree
        .iter()
        .filter(|e| e.entry_type == "blob" && !e.path.contains('/'))
        .map(|e| e.path.clone())
        .collect();
    let (mut manifests, mut unread) = (Vec::new(), false);
    for dir in push_gate::manifest_dirs(changed) {
        let path = if dir.is_empty() {
            "package.json".to_string()
        } else {
            format!("{dir}/package.json")
        };
        if !tree.iter().any(|e| e.path == path) {
            continue;
        }
        match github.read_file(owner, repo, &path, git_ref).await {
            Ok(text) => manifests.push((dir, text)),
            Err(_) => unread = true,
        }
    }
    PackageChecks {
        unread,
        steps: to_steps(&push_gate::package_steps(changed, &manifests, &root)),
        browser: push_gate::browser_files(changed, &manifests),
    }
}

/// [`push_gate::PkgStep`]s as sandbox steps.
pub(crate) fn to_steps(pkg: &[push_gate::PkgStep]) -> Vec<Step> {
    pkg.iter()
        .map(|p| {
            let (kind, scope) = match p.kind {
                "tests" => (
                    CheckKind::Tests,
                    "only the test files this change touched (it changed nothing else), with their package's own test script",
                ),
                "suite" => (
                    CheckKind::Tests,
                    "the package's whole unit suite, as CI runs it: a non-test file changed, and its other callers are outside the diff",
                ),
                "types" => (CheckKind::Typecheck, "the touched package's type check"),
                _ => (CheckKind::Lint, "the touched package's lint"),
            };
            Step {
                kinds: vec![kind],
                cmd: p.cmd.clone(),
                scope: Some(format!("{scope} (`{}`)", if p.dir.is_empty() { "." } else { &p.dir })),
            }
        })
        .collect()
}

/// The steps run_checks runs: the derived and CI steps, with the owning
/// packages' steps (`pkg`). A package test step replaces the test step
/// picked from the first workflow with a test line: that one ran another
/// package's suite with `--passWithNoTests`, so it passed without running
/// a touched test. A package's type-check or lint step is added only when
/// no step already checks that.
pub(crate) fn merge_steps(steps: Vec<Step>, pkg: Vec<Step>) -> Vec<Step> {
    let has = |steps: &[Step], k: CheckKind| steps.iter().any(|s| s.kinds.contains(&k));
    let pkg_tests = has(&pkg, CheckKind::Tests);
    let mut out: Vec<Step> = steps
        .into_iter()
        .filter(|s| !(pkg_tests && s.kinds == vec![CheckKind::Tests]))
        .collect();
    for p in pkg {
        let k = p.kinds[0];
        if k == CheckKind::Tests || !has(&out, k) {
            out.push(p);
        }
    }
    out
}

/// Whether a changed file's tests are a browser suite's: the file is in an
/// end-to-end folder, or in a package that has no other suite.
fn left_to_ci(sandbox: &super::proof::SandboxRecord, file: &str) -> bool {
    is_browser_file(file) || sandbox.browser.iter().any(|f| f == file)
}

/// The push gate's reading of a round's last check run.
pub(crate) fn checked_of(
    sandbox: &super::proof::SandboxRecord,
    files: &[String],
) -> push_gate::Checked {
    let ran = |k| sandbox.ran.contains(&k);
    let passed = |k| sandbox.passed.contains(&k);
    let code: Vec<&String> = files
        .iter()
        .filter(|f| push_gate::is_test_file(f) || push_gate::is_code_file(f))
        .collect();
    let browser: Vec<&&String> = code.iter().filter(|f| left_to_ci(sandbox, f)).collect();
    push_gate::Checked {
        // A pass with a sandbox either ran checks, gave no result, or owes
        // them (`checks_owed`); none of the three is a pass with none.
        sandbox: !sandbox.ran.is_empty() || sandbox.failure.is_some() || sandbox.refused_for_time,
        // Tests must run when a test or any code changed: a changed helper
        // breaks callers outside the diff. An end-to-end suite's own code
        // has no test here.
        touched_tests: code.len() > browser.len(),
        tests_ran: ran(CheckKind::Tests),
        tests_passed: passed(CheckKind::Tests),
        types_ran: ran(CheckKind::Typecheck) || ran(CheckKind::Build),
        types_passed: (!ran(CheckKind::Typecheck) || passed(CheckKind::Typecheck))
            && (!ran(CheckKind::Build) || passed(CheckKind::Build)),
        browser_only: !browser.is_empty() && code.len() == browser.len() && !ran(CheckKind::Tests),
        before: sandbox
            .steps
            .iter()
            .filter(|s| s.holds() && sandbox.before.contains(&s.run.cmd))
            .map(|s| whose_failure::before_line(&s.run))
            .collect(),
        failure: sandbox.failure.clone(),
        owed: sandbox.refused_for_time,
    }
}

/// The record of a check run the step's end stopped, when a step that holds
/// a push had already failed, with a line per step. `None` when none had:
/// the stop says nothing about the code then.
pub(crate) fn red_before_stop(
    plan: &super::review_verify::Plan,
    steps: &[Step],
    changed: &[String],
    o: &crate::clients::sandbox::CheckOutcome,
) -> Option<(super::proof::SandboxRecord, Vec<String>)> {
    if o.ran || o.finished.is_empty() {
        return None;
    }
    let judged = super::check_plan::judge(plan, steps, changed, &o.finished);
    let mut record = super::proof::SandboxRecord::from_steps(steps, &judged.codes);
    record.steps = super::check_plan::step_runs(steps, &judged, &o.finished);
    (!record.holding().is_empty()).then(|| (record, judged.lines(steps)))
}

/// What a step for the checks alone came to when its time ended first.
/// Waiting for another gives nothing: the fix goes to the gate as one the
/// sandbox gave no result for, and the pull request's own CI, red already,
/// is the first run of it. A step that failed before the stop
/// ([`red_before_stop`]) still holds it.
pub(crate) fn after_own_step(sandbox: super::proof::SandboxRecord) -> super::proof::SandboxRecord {
    if !sandbox.refused_for_time {
        return sandbox;
    }
    if !sandbox.holding().is_empty() {
        return super::proof::SandboxRecord {
            refused_for_time: false,
            ..sandbox
        };
    }
    let why = if sandbox.not_started {
        "the checks couldn't be started in the time a step has"
    } else {
        "the checks didn't finish in a step of their own"
    };
    super::proof::SandboxRecord {
        failure: Some(why.into()),
        browser: sandbox.browser,
        ..Default::default()
    }
}

/// A step for the checks alone that gave no result takes back nothing: a
/// step the coder's own check saw fail on exactly this code (`source`) still
/// holds the fix, whether this step's build never started, was cut off
/// earlier or broke. `true`: that earlier result stands.
pub(crate) fn red_stands(
    now: super::proof::SandboxRecord,
    was: &super::proof::SandboxRecord,
    source: &str,
) -> (super::proof::SandboxRecord, bool) {
    let same = !source.is_empty() && was.on == source;
    if !same || !now.ran.is_empty() || !now.holding().is_empty() || was.holding().is_empty() {
        return (now, false);
    }
    let red = super::proof::SandboxRecord {
        refused_for_time: false,
        not_started: false,
        failure: None,
        ..was.clone()
    };
    (red, true)
}

/// What the gate decides for a round's commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Gate {
    /// Pushed, with these lines added to the commit: which suite ran and
    /// how it ended, or `Unverified:` and why.
    Push(Option<String>),
    /// Not pushed, and why.
    Hold(Hold),
}

/// Why a fix isn't pushed yet.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Hold {
    /// In a person's words, for the run page and the pull request.
    pub said: String,
    /// For the coder: the same, with what to do about it.
    pub ask: String,
    /// The failures it is held on, when a step named them.
    pub failures: Vec<String>,
    /// Its red step still waits to be compared with the code before it.
    pub compare_owed: bool,
}

/// What a red step's hold says: each step that holds it, with its failures.
pub(crate) fn red_said(sandbox: &super::proof::SandboxRecord, why: &str) -> (String, Vec<String>) {
    let holding = sandbox.holding();
    if holding.is_empty() {
        return (why.to_string(), Vec::new());
    }
    let said = holding
        .iter()
        .map(|s| {
            let on = s.run.named();
            let on = if on.is_empty() {
                format!("exit {}", s.run.code)
            } else {
                on
            };
            format!(
                "`{}` failed in the sandbox ({on})",
                common::truncate_str(&s.run.cmd, 200)
            )
        })
        .collect::<Vec<_>>()
        .join("; ");
    let failures = holding
        .iter()
        .flat_map(|s| s.run.failures.clone())
        .collect();
    (said, failures)
}

/// The verdict for a fix that changes `files`, from its last check run, as
/// the gate's decision. Everything but the tests against what it takes out.
pub(crate) fn decide(
    sandbox: &super::proof::SandboxRecord,
    checks: &[String],
    files: &[String],
) -> Gate {
    let ran = suite_lines(checks);
    match push_gate::verdict(&checked_of(sandbox, files)) {
        Verdict::Verified => {
            Gate::Push((!ran.is_empty()).then(|| format!("Checked before this push:\n{ran}")))
        }
        Verdict::Red(why) => {
            let (said, failures) = red_said(sandbox, &why);
            let ask = if sandbox.compare_owed {
                format!(
                    "{said}. CoderHelm compares it with the code before this fix next: don't \
                     call run_checks for it again before that."
                )
            } else {
                format!(
                    "{said}. These failures weren't there before this fix, or are the ones CI is \
                     red on. Read them in run_checks' output, fix them, and run the checks once \
                     on the last edit; a fix is pushed only when they pass."
                )
            };
            Gate::Hold(Hold {
                said,
                ask,
                failures,
                compare_owed: sandbox.compare_owed,
            })
        }
        Verdict::Owed => Gate::Hold(Hold {
            said: "its checks haven't run on its last edit yet".into(),
            ask: "The checks didn't run on the fix's last edit. Call run_checks on it before you \
                  finish; a fix nothing ran on is never pushed."
                .into(),
            ..Default::default()
        }),
        Verdict::Unverified(why) => {
            let line = if sandbox.held_before.is_empty() {
                push_gate::unverified_line(&why)
            } else {
                push_gate::unverified_after_hold(&why, &sandbox.held_before)
            };
            Gate::Push(Some(if ran.is_empty() {
                format!("{line}\nNo test suite ran.")
            } else {
                format!("{line}\nWhat ran:\n{ran}")
            }))
        }
    }
}

/// The gate for a CI fix round's commit (its WIP branch `wip` since
/// `base_sha`): its checks ([`decide`]) and its tests against what it
/// takes out (`push_gate::still_expected`).
pub(crate) async fn before_push(
    pr: &super::round::Pr<'_>,
    wip: &str,
    base_sha: &str,
    sandbox: &super::proof::SandboxRecord,
    checks: &[String],
    files: &[String],
) -> Gate {
    let gate = decide(sandbox, checks, files);
    let stale: Vec<String> = stale_tests(pr, wip, base_sha)
        .await
        .iter()
        .map(|s| s.line())
        .collect();
    if stale.is_empty() {
        return gate;
    }
    let mut hold = match gate {
        Gate::Hold(h) => h,
        Gate::Push(_) => Hold::default(),
    };
    for line in stale {
        for text in [&mut hold.said, &mut hold.ask] {
            if !text.is_empty() {
                text.push(' ');
            }
            text.push_str(&format!("{line}."));
        }
        hold.failures.push(line);
    }
    Gate::Hold(hold)
}

/// The red steps of `sandbox` that were red the same way on `before_tree`,
/// the tree before the change, excused; and those the run has no result for
/// there yet, to run. `held`: what CI reported for the round.
pub(crate) fn compare(
    sandbox: &mut super::proof::SandboxRecord,
    seen: &whose_failure::Seen,
    before_tree: &str,
    held: &super::held_fix::HeldFix,
) -> Vec<String> {
    // CI's own report couldn't be read: any red step may be what it is red
    // on, so none is excused and none is worth a build to compare.
    if !held.asked_known {
        return Vec::new();
    }
    let red: Vec<whose_failure::StepRun> =
        sandbox.holding().iter().map(|s| s.run.clone()).collect();
    let mut unknown = Vec::new();
    for run in red {
        let before = seen.on(before_tree, &run.cmd);
        match whose_failure::whose(&run, before, &held.asked, held.asked_known) {
            Whose::Before => sandbox.excuse(&run.cmd),
            Whose::Change(_) => {}
            Whose::Unknown => unknown.push(run.cmd),
        }
    }
    unknown
}

/// The steps to run on the code before the change to compare `red` with it:
/// those steps, after the installs they stand on.
pub(crate) fn compare_steps(sandbox: &super::proof::SandboxRecord, red: &[String]) -> Vec<Step> {
    let installs = |s: &super::proof::StepSeen| {
        s.kinds.is_empty() || s.run.cmd.contains(" install") || s.run.cmd.contains("npm ci")
    };
    let last = sandbox
        .steps
        .iter()
        .rposition(|s| red.contains(&s.run.cmd))
        .unwrap_or(0);
    sandbox
        .steps
        .iter()
        .take(last + 1)
        .filter(|s| red.contains(&s.run.cmd) || installs(s))
        .map(|s| Step {
            kinds: s.kinds.clone(),
            cmd: s.run.cmd.clone(),
            scope: None,
        })
        .collect()
}

/// The check lines of the last sandbox run (`- Tests: PASS, \`cmd\` (scope)`),
/// as the commit records which suite ran.
pub(crate) fn suite_lines(checks: &[String]) -> String {
    checks
        .iter()
        .filter(|l| !l.trim().is_empty())
        .map(|l| l.trim().to_string())
        .collect::<Vec<_>>()
        .join("\n")
}

/// The tests on the WIP branch that still name a definition the round
/// removed. Empty when nothing was removed or the compare can't be read.
async fn stale_tests(
    pr: &super::round::Pr<'_>,
    wip: &str,
    base_sha: &str,
) -> Vec<push_gate::Stale> {
    let (github, owner, repo) = (pr.github, pr.owner, pr.repo);
    let Ok(compare) = github.get_diff(owner, repo, base_sha, wip).await else {
        return Vec::new();
    };
    let files: Vec<FileChange> = push_gate::changes_of(&compare);
    let removed = push_gate::removed_symbols(&files);
    if removed.is_empty() {
        return Vec::new();
    }
    let tree: Vec<String> = github
        .get_tree(owner, repo, wip)
        .await
        .map(|t| {
            t.into_iter()
                .filter(|e| e.entry_type == "blob")
                .map(|e| e.path)
                .collect()
        })
        .unwrap_or_default();
    let mut tests = Vec::new();
    for path in push_gate::tests_to_read(&files, &tree) {
        if let Ok(text) = github.read_file_live(owner, repo, &path, wip).await {
            tests.push((path, text));
        }
    }
    push_gate::still_expected(&removed, &tests)
}

/// The run's [`FixLedger`].
pub(crate) async fn load_ledger(state: &WorkerState, team_id: &str, run_id: &str) -> FixLedger {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", AttributeValue::S(team_id.to_string()))
        .key("run_id", AttributeValue::S(run_id.to_string()))
        .projection_expression("#f")
        .expression_attribute_names("#f", LEDGER_FIELD)
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
        .and_then(|i| i.get(LEDGER_FIELD).and_then(|v| v.as_s().ok()).cloned())
        .map(|s| FixLedger::from_json(&s))
        .unwrap_or_default()
}

/// One pushed fix for each of `failing`, on the run record.
pub(crate) async fn record_push(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    failing: &[String],
) {
    if failing.is_empty() {
        return;
    }
    let mut ledger = load_ledger(state, team_id, run_id).await;
    ledger.record_push(failing);
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", AttributeValue::S(team_id.to_string()))
        .key("run_id", AttributeValue::S(run_id.to_string()))
        .update_expression("SET #f = :v")
        .expression_attribute_names("#f", LEDGER_FIELD)
        .expression_attribute_values(":v", AttributeValue::S(ledger.to_json()))
        .send()
        .await;
}

/// CI went green: every pushed fix the ledger counts turned its test green,
/// so none of them is a fix "that left it red". A later change that makes a
/// test red again (another round's commit, a person's push) starts that
/// test's count from nothing: its one attempt on a check the sandbox can't
/// run, and its two pushed fixes, are its own.
pub(crate) async fn clear_ledger(state: &WorkerState, team_id: &str, run_id: &str) {
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", AttributeValue::S(team_id.to_string()))
        .key("run_id", AttributeValue::S(run_id.to_string()))
        .update_expression("REMOVE #f")
        .condition_expression("attribute_exists(#f)")
        .expression_attribute_names("#f", LEDGER_FIELD)
        .send()
        .await;
}

/// What a failure is counted under: the tests its report names
/// (`reported`), else the tests its logs name, else the failing checks.
pub(crate) fn failing_keys(reported: &[String], logs: &str, checks: &[String]) -> Vec<String> {
    if !reported.is_empty() {
        return reported.to_vec();
    }
    let tests = push_gate::failing_tests(logs);
    if tests.is_empty() {
        checks.to_vec()
    } else {
        tests
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn step(k: CheckKind, cmd: &str) -> Step {
        Step {
            kinds: vec![k],
            cmd: cmd.into(),
            scope: None,
        }
    }

    #[test]
    fn the_owning_packages_test_step_replaces_the_first_workflows() {
        let steps = vec![
            step(CheckKind::Typecheck, "pnpm check-types"),
            step(CheckKind::Lint, "pnpm lint"),
            step(
                CheckKind::Tests,
                "(cd lambdas/receipts && npm test) -- --passWithNoTests a.test.tsx",
            ),
        ];
        let pkg = to_steps(&[
            push_gate::PkgStep {
                kind: "tests",
                dir: "apps/web".into(),
                cmd: "cd apps/web && CI=true pnpm exec vitest run src/a.test.tsx".into(),
            },
            push_gate::PkgStep {
                kind: "types",
                dir: "apps/web".into(),
                cmd: "cd apps/web && pnpm run check-types".into(),
            },
        ]);
        let out = merge_steps(steps, pkg);
        let cmds: Vec<&str> = out.iter().map(|s| s.cmd.as_str()).collect();
        assert_eq!(
            cmds,
            vec![
                "pnpm check-types",
                "pnpm lint",
                "cd apps/web && CI=true pnpm exec vitest run src/a.test.tsx"
            ]
        );
        // Without a package test step, the existing one stays.
        let only = merge_steps(vec![step(CheckKind::Tests, "npm test")], Vec::new());
        assert_eq!(only.len(), 1);
    }

    #[test]
    fn the_push_gate_reads_the_rounds_last_check_run() {
        use super::super::proof::SandboxRecord;
        let files = vec!["src/a.ts".to_string(), "src/a.test.ts".to_string()];
        let green = SandboxRecord {
            ran: vec![CheckKind::Typecheck, CheckKind::Tests],
            passed: vec![CheckKind::Typecheck, CheckKind::Tests],
            ..Default::default()
        };
        assert_eq!(
            push_gate::verdict(&checked_of(&green, &files)),
            Verdict::Verified
        );
        let red = SandboxRecord {
            passed: vec![CheckKind::Typecheck],
            ..green.clone()
        };
        assert!(matches!(
            push_gate::verdict(&checked_of(&red, &files)),
            Verdict::Red(_)
        ));
        // The types alone passed: the touched tests never ran.
        let no_tests = SandboxRecord {
            ran: vec![CheckKind::Typecheck],
            passed: vec![CheckKind::Typecheck],
            ..Default::default()
        };
        assert!(matches!(
            push_gate::verdict(&checked_of(&no_tests, &files)),
            Verdict::Unverified(_)
        ));
        let owed = SandboxRecord {
            refused_for_time: true,
            ..green
        };
        assert_eq!(
            push_gate::verdict(&checked_of(&owed, &files)),
            Verdict::Owed
        );
        let install = SandboxRecord {
            failure: Some("the install exited 1".into()),
            ..Default::default()
        };
        assert!(matches!(
            push_gate::verdict(&checked_of(&install, &files)),
            Verdict::Unverified(w) if w.contains("install")
        ));
        assert!(matches!(
            push_gate::verdict(&checked_of(&SandboxRecord::default(), &files)),
            Verdict::Unverified(w) if w.contains("no sandbox")
        ));
        assert_eq!(
            failing_keys(&[], "nothing here", &["Test Suite".into()]),
            vec!["Test Suite"]
        );
    }
}
