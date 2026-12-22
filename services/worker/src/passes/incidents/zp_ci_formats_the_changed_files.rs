//! zp. CI ran Prettier over the files a pull request changed
//! (`git diff --name-only ... | xargs prettier --check`). The checks read
//! from the workflow didn't look past `xargs`, so CoderHelm believed CI
//! checked no formatting. Three things followed, in every run on that
//! repository. The sandbox said lint passed and the pull request opened red.
//! In the fix round, the write guard refused the formatting as churn
//! nobody asked for, and the round was then said to have "changed no code"
//! until its attempts ran out. And what the run page named as the failure
//! was a deprecation warning Node printed on the way.
//!
//! Guarantee: a command fed by a pipe or a variable is a check like any
//! other, and the sandbox runs it on the branch's changed files. The
//! repository's own formatter writes the formatting before the pull request
//! opens and again when CI is red on it, before any model round. The guard
//! never refuses the change that turns a failing check green, and a write it
//! did refuse is never "no change". The failure named is the command and
//! its files, never a warning.


use crate::clients::sandbox::CodegenOutcome;
use crate::passes::checks::{self, CheckKind, Workflow};
use crate::passes::format_fix;
use crate::passes::live_guard::{format_cmds, LiveGuard, Shaped};
use crate::passes::resume::{failure_excerpt, guard_refused};
use crate::passes::write_guard::Refusal;

const CI: &str = r#"
name: CI
on:
  pull_request:
jobs:
  lint:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - run: npm ci
      - name: ESLint
        run: npm run lint
      - name: Prettier (changed files only)
        run: |
          git diff --name-only -z --diff-filter=ACMR "origin/$BASE...HEAD" \
            | xargs -0 -r npx prettier --check --ignore-unknown
"#;

/// The failed job's log, as GitHub gives it.
const LOG: &str = "##[group]Run git diff --name-only -z --diff-filter=ACMR \"origin/$BASE...HEAD\" \\\n\
\u{1b}[36;1mgit diff --name-only -z --diff-filter=ACMR \"origin/$BASE...HEAD\" \\\u{1b}[0m\n\
\u{1b}[36;1m  | xargs -0 -r npx prettier --check --ignore-unknown\u{1b}[0m\n\
##[endgroup]\n\
Checking formatting...\n\
[warn] src/cards/Balance.tsx\n\
[warn] Code style issues found in the above file. Run Prettier with --write to fix.\n\
##[error]Process completed with exit code 123.\n\
(node:2100) [DEP0169] DeprecationWarning: `url.parse()` behavior is not standardized and prone to errors that have security implications.\n";

fn ci() -> Vec<checks::CiCommand> {
    checks::pr_commands(
        &[Workflow {
            path: ".github/workflows/ci.yml".into(),
            text: CI.into(),
        }],
        "main",
    )
}

fn changed() -> Vec<String> {
    vec![
        "src/cards/Balance.tsx".into(),
        "src/cards/Balance.test.tsx".into(),
        "package-lock.json".into(),
    ]
}

#[test]
fn the_sandbox_runs_the_format_check_on_the_changed_files() {
    let steps = checks::with_changed_files(&checks::mirrored_steps(&ci()), &changed());
    let format = steps
        .iter()
        .find(|s| s.kinds.contains(&CheckKind::Format))
        .expect("CI's format check is one of the sandbox's steps");
    assert!(
        format.cmd.contains("prettier --check"),
        "the tool CI runs: {}",
        format.cmd
    );
    assert!(
        format.cmd.contains("'src/cards/Balance.tsx'"),
        "{}",
        format.cmd
    );
    assert!(!format.cmd.contains("CODERHELM_CHANGED"), "{}", format.cmd);
    assert!(!format.cmd.contains("xargs"), "{}", format.cmd);
}

#[test]
fn the_formatter_writes_the_formatting_before_ci_reads_it() {
    let tree: Vec<String> = changed()
        .into_iter()
        .chain(["package.json".to_string()])
        .collect();
    let plan = format_fix::plan(&ci(), &changed(), &tree).expect("CI checks these files");
    assert_eq!(plan.files, changed()[..2], "never the lockfile");
    assert!(
        plan.cmd.contains("prettier --write --ignore-unknown"),
        "{}",
        plan.cmd
    );
    assert!(plan.cmd.contains("npm ci"), "the repository's own version");
    // What it wrote is committed; a file outside the change never is.
    let (files, done) = format_fix::read(
        &plan,
        &CodegenOutcome {
            ran: true,
            passed: true,
            changed: vec![
                ("src/cards/Balance.tsx".into(), "formatted".into()),
                ("src/other.ts".into(), "x".into()),
            ],
            executable: vec![],
            dropped: vec![],
            output: "CODERHELM_FORMAT 0 0".into(),
        },
    );
    assert_eq!(files.len(), 1);
    assert_eq!(done.written, vec!["src/cards/Balance.tsx"]);

    // Before the pull request opens, and when CI is red on it, before any
    // model round.
    let run = include_str!("../mod.rs");
    assert!(run.matches("format_fix::before_pr(").count() >= 2);
    let resume = include_str!("../resume.rs");
    let repair = resume.find("super::format_fix::repair(").expect("repair");
    let round = resume.find("let mut guard_lifted").expect("the fix rounds");
    assert!(repair < round, "the formatter comes before the model");
}

#[test]
fn the_guard_lets_a_formatting_fix_through_and_keeps_churn_out() {
    let file = "src/cards/Balance.tsx";
    let base = "const a = 1;\n";
    let old = "const a = 1;\nexport const b = call( 'x',\n  2 );\n";
    let new = "const a = 1;\nexport const b = call('x', 2);\n";
    let cmds = format_cmds(&ci(), &checks::mirrored_steps(&ci()));
    let write = Shaped::Write(new.to_string(), 0);
    let build = LiveGuard::new(cmds, vec![], vec![]);
    assert_eq!(build.shape(file, Some(base), old, new), write);
    // A round that fixes a failing check, on a repository whose format
    // check nobody could read: the change's own file may be formatted.
    let fix = LiveGuard::new(vec![], vec![], vec![]).for_round(true, "lint failed");
    assert_eq!(fix.shape(file, Some(base), old, new), write);
    // Any other round on such a repository keeps reformatting out.
    let other = LiveGuard::new(vec![], vec![], vec![]);
    let said = other.shape(file, Some(base), old, new);
    assert!(matches!(said, Shaped::Refused(_)), "{said:?}");
}

#[test]
fn a_refused_write_is_known_until_it_is_made() {
    let g = LiveGuard::new(vec![], vec![], vec![]);
    g.settle::<()>("src/a.ts", &Err("Not written: only reformats".into()));
    assert_eq!(
        g.refused(),
        vec![Refusal {
            path: "src/a.ts".into(),
            why: "only reformats".into()
        }]
    );
    assert!(guard_refused(&g.refused()).contains("`src/a.ts`"));
    g.settle("src/a.ts", &Ok(()));
    assert!(g.refused().is_empty());

    // The round's ending asks about refused writes before it says that
    // nothing was changed.
    let resume = include_str!("../resume.rs");
    let refused = resume
        .find("let refused = guard_refused(&result.guarded)")
        .expect("the refused branch");
    let no_change = resume[refused..]
        .find("changed no code")
        .expect("the no change ending comes after it");
    assert!(no_change > 0);
}

#[test]
fn the_failure_named_is_the_command_and_its_files() {
    let said = failure_excerpt(LOG);
    assert!(said.contains("prettier --check"), "{said}");
    assert!(said.contains("src/cards/Balance.tsx"), "{said}");
    assert!(!said.contains("DEP0169"), "{said}");
    // A test's log: the warning is skipped, the error is named.
    let said = failure_excerpt(
        "(node:7) [DEP0169] DeprecationWarning: prone to errors\n\
         Error: expected 2 to equal 3\n",
    );
    assert!(said.contains("expected 2 to equal 3"), "{said}");
    assert!(!said.contains("DEP0169"), "{said}");

}
