//! gc. CI's browser tests went red on a run's pull request, and the CI fix
//! round edited a page helper in the repository's top-level `e2e/` package.
//! The sandbox took that package's `test` script, `playwright test`, for a
//! unit suite. Its screenshot tests can't pass there and had failed the same
//! way before the edit. The push gate read "the touched tests failed in the
//! sandbox", held the fix and dropped it, and the run ended failed saying
//! its round "changed no code" and "found no change to make". What the
//! sandbox kept of the failing suite was the end of a list of names, with no
//! error.
//!
//! Guarantee: a browser suite is never a sandbox step, whatever names it (its
//! script, its folder, its dependency); its package's type check and lint
//! still run, and unit tests beside it do too (`common::browser_suite`). A
//! red step holds a fix only when the failures are the fix's: not ones the
//! same step had on the code before it, always ones CI reported
//! (`common::whose_failure`). CI judges the rest, on a commit that says
//! `Unverified:` and why. A fix that is held stays on its branch, the next
//! step is told what held it, and the same failures holding it twice end the
//! round (`held_fix`). The run says which of the three happened: no change,
//! a fix held and by what, or a fix pushed.

use super::fixture::fn_src;
use crate::passes::checks::{self, CheckKind, Step};
use crate::passes::held_fix::{self, HeldFix};
use crate::passes::proof::{SandboxRecord, StepSeen};
use crate::passes::push_checks::{self, Gate};
use crate::passes::resume;
use common::push_gate;
use common::whose_failure::{Seen, StepRun};

const E2E: &str = r#"{"scripts":{"test":"playwright test","check-types":"tsc --noEmit","lint":"eslint ."},"devDependencies":{"@playwright/test":"1.50.0"}}"#;
const WEB: &str = r#"{"scripts":{"test":"vitest","check-types":"tsc --noEmit"},"devDependencies":{"@playwright/test":"1.50.0","vitest":"3.0.0"}}"#;
/// CI's log of the preview tests, as the run read it.
const CI_LOG: &str = "2030-04-02T10:00:00.000Z   ✘  3 [preview] › tests/events.spec.ts:21:5 › Events › lists the next event first (4.1s)\n2030-04-02T10:00:00.000Z     Error: strict mode violation: getByRole('link') resolved to 2 elements";
const SUITE: &str = "cd apps/web && CI=true pnpm run test";
const BEFORE_TREE: &str = "tree-before";

fn manifests() -> Vec<(String, String)> {
    vec![
        (String::new(), r#"{"scripts":{"dev":"turbo dev"}}"#.into()),
        ("apps/web".into(), WEB.into()),
        ("e2e".into(), E2E.into()),
    ]
}

fn steps(files: &[&str]) -> Vec<String> {
    let files: Vec<String> = files.iter().map(|f| f.to_string()).collect();
    push_gate::package_steps(&files, &manifests(), &["pnpm-lock.yaml".into()])
        .into_iter()
        .map(|s| s.cmd)
        .collect()
}

/// A suite that was red on `names`, as the sandbox prints it.
fn red(names: &[&str]) -> StepRun {
    let lines: Vec<String> = names
        .iter()
        .map(|n| format!(" FAIL  src/test/visual/{n}"))
        .collect();
    StepRun::of(SUITE, 1, &lines.join("\n"))
}

/// The round's last check run: types green, the suite as `run`.
fn record(run: StepRun) -> SandboxRecord {
    let types = StepRun::of("cd apps/web && pnpm run check-types", 0, "");
    let code = run.code;
    let mut r = SandboxRecord::from_steps(
        &[
            step(CheckKind::Typecheck, &types.cmd),
            step(CheckKind::Tests, SUITE),
        ],
        &[Some(0), Some(code)],
    );
    r.steps = vec![
        StepSeen {
            kinds: vec![CheckKind::Typecheck],
            run: types,
        },
        StepSeen {
            kinds: vec![CheckKind::Tests],
            run,
        },
    ];
    r
}

fn step(kind: CheckKind, cmd: &str) -> Step {
    Step {
        kinds: vec![kind],
        cmd: cmd.into(),
        scope: None,
    }
}

/// The round CI's failure started.
fn round() -> HeldFix {
    HeldFix::default().begin("acme/site", &[], CI_LOG, &["events".into()], false)
}

const HOME: &str = "home.test.tsx > home > matches the reference";
const FILES: [&str; 1] = ["apps/web/src/blocks/hero.tsx"];

fn files(f: &[&str]) -> Vec<String> {
    f.iter().map(|s| s.to_string()).collect()
}

#[test]
fn the_e2e_package_gets_its_type_check_and_lint_and_never_its_browser_suite() {
    let cmds = steps(&["e2e/pages/events.ts", "e2e/tests/events.spec.ts"]);
    assert_eq!(
        cmds,
        vec!["cd e2e && pnpm run check-types", "cd e2e && pnpm run lint"]
    );
    // The site keeps its unit suite, though it depends on a browser runner.
    let both = steps(&["e2e/pages/events.ts", "apps/web/src/blocks/hero.tsx"]);
    assert!(
        both.contains(&"cd apps/web && CI=true pnpm exec vitest run".to_string()),
        "{both:?}"
    );
    assert!(!both.iter().any(|c| c.starts_with("cd e2e && CI=true")));
}

#[test]
fn a_fix_only_browser_tests_cover_is_pushed_for_ci_to_judge() {
    let mut r = SandboxRecord::from_steps(
        &[step(CheckKind::Typecheck, "cd e2e && pnpm run check-types")],
        &[Some(0)],
    );
    let Gate::Push(Some(line)) = push_checks::decide(
        &r,
        &["- typecheck: PASS, `cd e2e && pnpm run check-types`".into()],
        &files(&["e2e/pages/events.ts"]),
    ) else {
        panic!("its type check passed: CI judges it");
    };
    assert!(
        line.starts_with("Unverified:") && line.contains("browser tests run only in CI"),
        "{line}"
    );
    assert!(line.contains("typecheck: PASS"), "{line}");
    // A type error in the page helper is the fix's own, and holds it.
    r.passed.clear();
    assert!(matches!(
        push_checks::decide(&r, &[], &files(&["e2e/pages/events.ts"])),
        Gate::Hold(_)
    ));
}

#[test]
fn a_suite_red_the_same_way_before_the_fix_does_not_hold_it() {
    let mut now = record(red(&[HOME]));
    let mut seen = Seen::default();
    // No result from before the fix yet: that is run first, once.
    assert_eq!(
        push_checks::compare(&mut now, &seen, BEFORE_TREE, &round()),
        vec![SUITE]
    );
    assert!(!now.holding().is_empty());
    // The run already had it, from the review round that left that tree.
    seen.record(BEFORE_TREE, false, &[red(&[HOME])]);
    assert!(push_checks::compare(&mut now, &seen, BEFORE_TREE, &round()).is_empty());
    let Gate::Push(Some(line)) = push_checks::decide(&now, &[], &files(&FILES)) else {
        panic!("not this fix's failure");
    };
    assert!(
        line.starts_with("Unverified:") && line.contains("already red with the same failures"),
        "{line}"
    );
}

#[test]
fn a_failure_the_fix_made_or_ci_reported_still_holds_it() {
    let mut seen = Seen::default();
    seen.record(BEFORE_TREE, true, &[red(&[HOME])]);
    let held = |now: StepRun, round: &HeldFix| {
        let mut r = record(now);
        push_checks::compare(&mut r, &seen, BEFORE_TREE, round);
        match push_checks::decide(&r, &[], &files(&FILES)) {
            Gate::Hold(h) => h,
            g => panic!("{g:?}"),
        }
    };
    // A new unit failure beside the old one.
    let h = held(
        red(&[HOME, "hero.test.tsx > hero > shows its title"]),
        &round(),
    );
    assert!(h.said.contains("shows its title"), "{}", h.said);
    // CI is red on this very test: the round is there to fix it.
    let asked = HeldFix::default().begin(
        "acme/site",
        &[format!("src/test/visual/{HOME}")],
        "",
        &[],
        false,
    );
    held(red(&[HOME]), &asked);
    // CI's report couldn't be read: nothing is called old.
    held(
        red(&[HOME]),
        &HeldFix::default().begin("acme/site", &[], "", &[], false),
    );
    // A type error is compared the same way.
    let mut r = record(StepRun::of(SUITE, 0, ""));
    r.passed.retain(|k| *k != CheckKind::Typecheck);
    r.steps[0].run = StepRun::of(
        "cd apps/web && pnpm run check-types",
        2,
        "src/blocks/hero.tsx(4,2): error TS2322: Type 'string' is not assignable.",
    );
    push_checks::compare(&mut r, &seen, BEFORE_TREE, &round());
    assert!(matches!(
        push_checks::decide(&r, &[], &files(&FILES)),
        Gate::Hold(_)
    ));
}

#[test]
fn a_held_fix_goes_on_from_its_branch_and_stops_on_the_same_failure_twice() {
    let now = record(red(&["hero.test.tsx > hero > shows its title"]));
    let Gate::Hold(h) = push_checks::decide(&now, &[], &files(&FILES)) else {
        panic!("held");
    };
    let once = round().held(&h.said, &h.failures, None);
    assert!(!once.stuck());
    let told = held_fix::held_first("Fix the failing checks.", &once);
    assert!(told.contains("shows its title") && told.contains("never start over"));
    let next = resume::next_attempt_feedback(
        "CI failed.",
        2,
        3,
        std::slice::from_ref(&h.said),
        &h.ask,
        true,
    );
    assert!(
        next.contains("made a fix") && !next.contains("No earlier attempt"),
        "{next}"
    );
    assert!(once.held(&h.said, &h.failures, None).stuck());

    // Both places a CI fix lands ask the gate first, and keep a held one.
    let src = include_str!("../resume.rs");
    let parked = fn_src(src, "async fn run_fix_round(");
    let gate = parked.find("push_checks::before_push(").unwrap();
    assert!(gate < parked.rfind("round::land_agreeing(").unwrap());
    assert!(parked.contains("push_checks::record_push("));
    assert_eq!(src.matches("hold_fix(").count(), 3, "both places keep it");
}

#[test]
fn the_run_says_whether_no_fix_was_made_held_or_pushed() {
    let said = |rounds, pushed, held: &str| {
        resume::ci_failing_reason(
            &["Preview tests".into()],
            "strict mode violation",
            resume::Tally {
                rounds,
                pushed,
                held: held.into(),
                short: false,
            },
        )
    };
    let held = said(
        1,
        0,
        "`cd apps/web && pnpm run check-types` failed in the sandbox",
    );
    assert!(
        held.contains("made a fix that isn't pushed: `cd apps/web && pnpm run check-types` failed"),
        "{held}"
    );
    assert!(!held.contains("changed no code") && !held.contains("no change to make"));
    assert!(said(1, 0, "").contains("1 CI fix round changed no code"));
    assert!(said(2, 1, "").contains("pushed 1 fix"));
    let needed = held_fix::needed("the type check failed", "coderhelm-wip/x");
    assert!(
        needed.contains("kept on the branch `coderhelm-wip/x`"),
        "{needed}"
    );
}

/// Nine steps, the last one red: its share of the output is all of it, and
/// what is kept names the failing test with its error.
#[test]
fn the_kept_output_of_a_failing_suite_has_its_errors() {
    let mut nine: Vec<Step> = (0..8).map(|_| step(CheckKind::Lint, "true")).collect();
    nine.push(step(
        CheckKind::Tests,
        "printf '  1) [visual] › tests/visual/home.spec.ts:9:7 › Home › matches the reference\\n\\n    Error: A snapshot is missing at home-desktop.png\\n\\n'; \
         i=0; while [ $i -lt 400 ]; do echo \"    [visual] › tests/visual/page.spec.ts:$i:1 › Page $i › matches the reference\"; i=$((i+1)); done; \
         echo '  401 failed'; exit 1",
    ));
    let out = std::process::Command::new("bash")
        .arg("-c")
        .arg(checks::script_apart(&nine))
        .output()
        .expect("bash runs");
    let out = String::from_utf8_lossy(&out.stdout);
    assert!(out.contains("Error: A snapshot is missing"), "{out}");
    assert!(out.contains("Home › matches the reference"), "{out}");
    assert!(out.contains("401 failed"), "{out}");
    assert!(out.contains("CODERHELM_STEP 9 1"));
}
