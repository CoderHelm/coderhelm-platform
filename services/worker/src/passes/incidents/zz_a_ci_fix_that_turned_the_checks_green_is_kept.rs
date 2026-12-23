//! zz. A ticket restyled a storefront's promo banner and asked that white
//! text stay readable over a bright photo. The plan read the ticket's shade
//! as a box half the banner wide, and the run added an end-to-end test of
//! its own for the readable text. On the preview that test failed: the
//! title sat at the box's edge, where the shade adds almost nothing. A CI
//! fix round changed one line (the shade became one layer over the whole
//! banner), updated the test's check of the shade's shape, and CI went
//! green. Then the check before the pull request compared the branch with
//! the plan, listed the plan's box as planned work not done, and a
//! planned-work round put the plan's line back. The same test went red. The
//! CI fix rounds that followed were refused by the team's daily limit; each
//! refusal was counted as a fix attempt, and the run ended as red CI asking
//! a person to press Retry instead of waiting for the limit to reset. Under
//! the newer one-attempt rule for checks the sandbox can't run, the fix
//! that had turned the test green would also have counted as "one pushed
//! fix that left it red", and the run would have handed the test over.
//!
//! Guarantees (an invented storefront; nothing from a real run):
//! - the fix for the failing checks is settled like a review fix: what it
//!   changed is not planned work left, and an item a criterion still asks
//!   for is built keeping that fix (`round_agree::fixes_checks`,
//!   `round_agree::taken_out_by_checks`, `round_agree::sort`);
//! - a later round that reverses all of a CI fix in a file, even one line,
//!   lands only with `Undoes <sha>: <why>` (`round_agree::undoes`);
//! - a CI fix attempt the usage limit refused is no attempt spent: the run
//!   waits on the limit (`resume::limit_refused`, `end_at_usage_limit`);
//! - green CI clears the pushed-fix count, so a red that comes back later
//!   gets its own attempts (`push_checks::clear_ledger`);
//! - every CI fix round is told to update a test that is out of date with
//!   the change, a CI-only test included, and never to loosen one
//!   (`resume::CI_FIX_RULES`).

use crate::passes::round_agree::{self, answers_review, fixes_checks, settled_fix};

const BANNER: &str = "apps/storefront/src/components/promo-banner.tsx";

/// The pull request's change to the banner up to the CI fix's parent.
const BUILD: &str = "@@ -1,6 +1,14 @@\n export function PromoBanner({ title }: Props) {\n   return (\n-    <div className=\"banner drop-shadow-md\">\n+    <div className=\"relative text-white\">\n+      <h1 className=\"text-4xl font-bold\">{title}</h1>\n+      <div\n+        aria-hidden=\"true\"\n+        data-shade=\"radial\"\n+        className=\"absolute left-1/2 top-[60%] h-[40%] w-[50%] bg-[radial-gradient(closest-side,rgb(0_0_0/0.4),transparent)]\"\n+      />\n     </div>\n";

/// The CI fix: one line, the shade over the whole banner.
const CI_FIX: &str = "@@ -9,1 +9,1 @@\n-        className=\"absolute left-1/2 top-[60%] h-[40%] w-[50%] bg-[radial-gradient(closest-side,rgb(0_0_0/0.4),transparent)]\"\n+        className=\"absolute inset-0 bg-[radial-gradient(50%_40%_at_50%_60%,rgb(0_0_0/0.4),transparent)]\"\n";

/// The planned-work round that followed: the plan's line put back.
const PLANNED: &str = "@@ -9,1 +9,1 @@\n-        className=\"absolute inset-0 bg-[radial-gradient(50%_40%_at_50%_60%,rgb(0_0_0/0.4),transparent)]\"\n+        className=\"absolute left-1/2 top-[60%] h-[40%] w-[50%] bg-[radial-gradient(closest-side,rgb(0_0_0/0.4),transparent)]\"\n";

const CI_SHA: &str = "c1f0a2b3d4e5f60718293a4b5c6d7e8f90a1b2c3";
const CI_MESSAGE: &str =
    "SHOP-12: Fix the failing checks\n\nUnverified: the browser suite runs in CI";

const ITEM: &str = "`apps/storefront/src/components/promo-banner.tsx` draws the radial shade over the whole banner instead of the plan's ellipse box (`w-[50%]`, `closest-side`).";

const CRITERIA: &[&str] = &[
    "The banner's radial shade is an ellipse half the banner wide over the photo",
    "White text stays readable over a bright photo at phone width",
];

fn criteria() -> Vec<String> {
    CRITERIA.iter().map(|c| c.to_string()).collect()
}

/// The replay: the CI fix's one line is read as settled, the plan's item is
/// built keeping it (or not at all), and the round that put the line back
/// is refused until it says why.
#[test]
fn the_planned_work_round_never_silently_puts_back_what_the_ci_fix_changed() {
    // The CI fix's commit is a settled fix, though it answers no review.
    assert!(fixes_checks(CI_MESSAGE));
    assert!(!answers_review(CI_MESSAGE));
    assert!(settled_fix(CI_MESSAGE));
    assert!(!fixes_checks(
        "SHOP-12: Finish the planned work still not done"
    ));

    // One line is too little for a review's take-out, never for a CI fix's.
    let before = [(BANNER.to_string(), BUILD.to_string())];
    let fix = [(BANNER.to_string(), CI_FIX.to_string())];
    assert!(round_agree::taken_out(&before, &fix, CI_SHA).is_empty());
    let taken = round_agree::taken_out_by_checks(&before, &fix, CI_SHA);
    assert_eq!(taken.len(), 1);
    assert!(taken[0].by_checks);
    assert!(taken[0].lines[0].contains("closest-side"));

    // A criterion still asks for the shade: the item is built keeping the
    // fix. It names no way to take the fix back: a round once used it on a
    // fix the checks had passed with (`green_fix`).
    let sorted = round_agree::sort(&[ITEM.to_string()], &taken, &criteria());
    assert!(sorted.skipped.is_empty());
    assert_eq!(sorted.build.len(), 1);
    let built = &sorted.build[0];
    assert!(built.contains("Keep that fix"), "{built}");
    assert!(built.contains("c1f0a2b"), "{built}");
    assert!(!built.contains("Undoes"), "{built}");
    assert!(!built.contains("A review took this out"), "{built}");

    // No criterion asks for it: the plan's first reading is not built again.
    let none = round_agree::sort(&[ITEM.to_string()], &taken, &[]);
    assert!(none.build.is_empty());
    let note = round_agree::skipped_note(&none.skipped);
    assert!(
        note.contains("by the fix for the failing checks in c1f0a2b"),
        "{note}"
    );

    // The round that put the one line back undoes the fix: refused until
    // its account says why. Before, a revert under three lines passed.
    let fixes = vec![(CI_SHA.to_string(), fix.to_vec())];
    let ours = [(BANNER.to_string(), PLANNED.to_string())];
    let undos = round_agree::undoes(&fixes, &ours);
    assert_eq!(undos.len(), 1, "a one-line CI fix put back is undone");
    assert_eq!(undos[0].lines.len(), 2);
    let refusal = round_agree::undo_refusal(&undos);
    assert!(refusal.contains("Undoes <sha>"));
    assert!(!round_agree::says_why(
        "Built the plan's shade box.",
        CI_SHA
    ));
    assert!(round_agree::says_why(
        "- Undoes c1f0a2b: the design team confirmed the box reading and lowered the photo's brightness",
        CI_SHA
    ));

    // A change elsewhere in the file undoes nothing.
    let other = [(
        BANNER.to_string(),
        "@@ -2,1 +2,1 @@\n-      <h1 className=\"text-4xl font-bold\">{title}</h1>\n+      <h1 className=\"text-5xl font-bold\">{title}</h1>\n".to_string(),
    )];
    assert!(round_agree::undoes(&fixes, &other).is_empty());

    // The reader that feeds the check and the landing counts CI fixes.
    let src = include_str!("../round_agree.rs");
    let read = &src[src.find("pub async fn read(").unwrap()..];
    let read = &read[..read.find("\n}\n").unwrap()];
    assert!(read.contains("settled_fix("));
    assert!(read.contains("taken_out_by_checks("));
    let fixes_src = &src[src.find("pub async fn review_fixes(").unwrap()..];
    assert!(fixes_src[..fixes_src.find("\n}\n").unwrap()].contains("settled_fix("));
    // Every round but a CI fix lands keeping the CI fixes; a CI fix round
    // may revise an earlier one, CI decides.
    let round = include_str!("../round.rs");
    let land = &round[round.find("pub(crate) async fn land_agreeing(").unwrap()..];
    let land = &land[..land.find("\n}\n").unwrap()];
    assert!(land.contains("let with_checks = !super::round_agree::fixes_checks(message);"));
}

/// The daily limit's refusal ends a CI fix attempt before the fault
/// decision runs it again: the run waits on the limit, no attempt spent.
#[test]
fn a_ci_fix_the_daily_limit_refused_waits_instead_of_spending_attempts() {
    use crate::passes::resume::limit_refused;
    use common::model_retry::{ModelCallError, ModelErrorKind};

    let words = common::token_watch::refusal_text("Ticket runs", 25.0);
    let typed = ModelCallError::new(ModelErrorKind::LimitReached, words.clone());
    assert_eq!(limit_refused(&typed).as_deref(), Some(words.as_str()));
    // The type lost on the way: the limit's own words still say it.
    let lost = std::io::Error::other(words.clone());
    assert!(limit_refused(&lost).is_some());
    let month = std::io::Error::other("Monthly new tokens limit reached (40.3M of 40M).");
    assert!(limit_refused(&month).is_some());
    // Anything else takes the way around it.
    assert!(limit_refused(&std::io::Error::other("connection reset by peer")).is_none());

    let src = include_str!("../resume.rs");
    let at = src
        .find("CI fix attempt errored; taking the way around it")
        .expect("the fault decision");
    let limit = src[..at]
        .rfind("limit_refused(&*e)")
        .expect("the limit is read in the CI fix loop");
    let between = &src[limit..at];
    assert!(between.contains("super::end_at_usage_limit("), "{between}");
    // Read after the GitHub wait and the model retry, before the fault.
    let gh = src[..at]
        .rfind("wait_for_github(state, &msg, &*e)")
        .unwrap();
    assert!(gh < limit);
}

/// Green CI clears the pushed-fix count: the one attempt on a check the
/// sandbox can't run, and the two fixes per test, count only fixes that
/// left the test red.
#[test]
fn green_ci_clears_the_pushed_fix_count() {
    let src = include_str!("../resume.rs");
    let at = src
        .find("CiVerdict::Green | CiVerdict::NoChecks =>")
        .expect("the green arm");
    let arm = &src[at..at + 700];
    assert!(arm.contains("verdict == CiVerdict::Green"), "{arm}");
    assert!(arm.contains("push_checks::clear_ledger("), "{arm}");
    let pc = include_str!("../push_checks.rs");
    let clear = &pc[pc.find("pub(crate) async fn clear_ledger(").unwrap()..];
    assert!(clear[..clear.find("\n}\n").unwrap()].contains("REMOVE #f"));
}

/// Every CI fix round, the single-repository loop's and the run's own CI
/// pass, is told to update a test that is out of date with the change, a
/// CI-only one included, and never to loosen one.
#[test]
fn ci_fix_rounds_update_out_of_date_tests_ci_only_ones_too() {
    let rules = crate::passes::resume::CI_FIX_RULES;
    for words in [
        "is out of date, not wrong code",
        "page object, fixtures, test map, stored snapshot",
        "the repository's own",
        "name each test you updated and why",
        "Never delete, skip or loosen an assertion",
        "acceptance criteria to fit the code",
        "runs only in CI",
        "without running it",
        "CI runs it on your push",
        "name the baseline to",
        "only when it shows a real bug",
    ] {
        assert!(rules.contains(words), "missing: {words}");
    }
    let mod_src = include_str!("../mod.rs");
    assert!(mod_src.contains("rules = resume::CI_FIX_RULES"));
    assert!(!mod_src.contains("If tests need updating because the feature changed"));
}
