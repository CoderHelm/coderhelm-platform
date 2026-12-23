//! zz. A ticket gave a storefront's hero shade as exact stops and asked for
//! white text over it. The run added its own test that the text keeps a 3:1
//! contrast. CI measured the ticket's shade and refused it, a CI fix round
//! moved one stop, and every check passed. The check of the plan called the
//! moved stop planned work not done. The planned-work round that put the
//! ticket's stop back was refused once, for undoing a fix without saying
//! why; its next step gave a reason, landed, and turned the contrast check
//! into a note so the test would pass. The check of the plan then asked for
//! the contrast check again.
//!
//! Guarantees (an invented storefront; nothing from a real run):
//! - the check of the plan is told each fix a failing check needed, with the
//!   error before it, and an item that asks for the replaced value is not
//!   work left (`green_fix::Kept`);
//! - the ticket's owner is asked once, on the pull request, with what CI
//!   printed and what the ticket's exact value would take; nothing waits
//!   (`green_fix::question`);
//! - no round of CoderHelm's own takes such a fix back, whatever reason its
//!   account gives; a person's comment and a later CI fix still do
//!   (`green_fix::refusal`), and the refused round isn't run again;
//! - a planned-work round may add checks and never loosens one that passed,
//!   also in a test the pull request added
//!   (`integrity::loosened_checks`);
//! - a branch where a round already did all that gets the fix and its check
//!   back in one commit, with no model call (`green_fix::put_back`).

use crate::passes::green_fix::{self, Commit, GreenFix, Kept};
use crate::passes::held_fix::HeldFix;
use crate::passes::{finish_planned, round_agree, write_guard::Refusal};

const HERO: &str = "apps/web/src/components/hero.tsx";
const SPEC: &str = "apps/web/e2e/hero-contrast.spec.ts";
const TICKET: &str = "Restyle the hero.\n\n## Acceptance criteria\n\
    - The shade is `linear-gradient(black 0%, transparent 60%)`\n\
    - White text stays readable over a bright photo\n";
const CI_SAID: &str = "Error: white text on the shade: contrast 2.4, expected at least 3";

/// The CI fix: one stop moved.
const FIX: &str = "@@ -9,1 +9,1 @@\n-  background: \"linear-gradient(black 0%, transparent 60%)\",\n+  background: \"linear-gradient(black 0%, transparent 80%)\",\n";
/// The planned-work round: the ticket's stop back, and the check a note.
const BACK: &str = "@@ -9,1 +9,1 @@\n-  background: \"linear-gradient(black 0%, transparent 80%)\",\n+  background: \"linear-gradient(black 0%, transparent 60%)\",\n";
const NOTE: &str = "@@ -20,3 +20,3 @@\n   const ratio = await contrast(page, 'h1');\n-  expect(ratio).toBeGreaterThanOrEqual(3);\n+  test.info().annotations.push({ type: 'contrast', description: String(ratio) });\n";

const ITEM: &str = "`apps/web/src/components/hero.tsx` ends the shade at 80% where the plan's task 2 says `transparent 60%`.";

const PLANNED: &str = "SHOP-31: Finish the planned work still not done";
const CI_FIX: &str = "SHOP-31: Fix the failing checks";

fn files(list: &[(&str, &str)]) -> Vec<(String, String)> {
    list.iter()
        .map(|(p, d)| (p.to_string(), d.to_string()))
        .collect()
}

fn commit(sha: &str, parent: &str, message: &str, green: bool, f: &[(&str, &str)]) -> Commit {
    Commit {
        sha: sha.into(),
        parent: parent.into(),
        message: message.into(),
        files: files(f),
        green,
        person: false,
    }
}

fn fix() -> GreenFix {
    GreenFix {
        sha: "b2b2b2b2b2".into(),
        parent: "a1a1a1a1a1".into(),
        files: files(&[(HERO, FIX)]),
        before: CI_SAID.into(),
    }
}

fn kept() -> Kept {
    Kept {
        number: 7,
        fixes: vec![fix()],
    }
}

/// Red, a CI fix, green, and the check of the plan asks for the old value:
/// nothing is built, one question is asked, and the pull request is ready.
#[test]
fn the_replaced_value_is_a_question_and_never_work_left() {
    let kept = kept();
    let told = kept.for_judge().join("\n");
    for words in [
        "b2b2b2b",
        HERO,
        "transparent 60%",
        CI_SAID,
        "Every check passed",
    ] {
        assert!(told.contains(words), "{words}: {told}");
    }
    assert_eq!(kept.conflict(ITEM), Some(&fix()));
    // Other work in the same file, or the same value elsewhere, is work.
    for other in [
        "`apps/web/src/components/hero.tsx` has no subtitle under the title.",
        "`apps/web/src/components/footer.tsx` ends its shade at 80%, not 60%.",
        "`apps/web/e2e/hero-contrast.spec.ts` doesn't check the shade at 60%.",
    ] {
        assert_eq!(kept.conflict(other), None, "{other}");
    }

    let q = green_fix::question(&fix(), TICKET, ITEM, "@maya").expect("the ticket asks for it");
    for words in [
        "@maya, one question.",
        "linear-gradient(black 0%, transparent 60%)",
        CI_SAID,
        "transparent 80%",
        "every check passes",
        "doesn't wait for an answer",
        "Use the ticket's value and drop the check that refuses it",
    ] {
        assert!(q.contains(words), "{words}: {q}");
    }
    // Only CI's number is a measurement: none, none is given.
    let unknown = GreenFix {
        before: String::new(),
        ..fix()
    };
    let q = green_fix::question(&unknown, TICKET, ITEM, "@maya").unwrap();
    assert!(!q.contains("2.4") && q.contains("a check failed"), "{q}");
    // The plan's own reading, which the ticket never gave: no question.
    assert_eq!(
        green_fix::question(&fix(), "Restyle the hero.", ITEM, "@maya"),
        None
    );
}

/// The planned-work round can't land the old value, whatever it says; a
/// person's comment and a later CI fix can.
#[test]
fn only_a_person_or_a_ci_fix_takes_a_green_fix_back() {
    let ours = files(&[(HERO, BACK)]);
    for own in [
        PLANNED,
        "SHOP-31: Address the review",
        "SHOP-31: Fix the security issues the check found",
    ] {
        let why = green_fix::refusal(own, &[fix()], &ours, true).expect(own);
        assert!(why.contains(green_fix::GREEN_MARK), "{why}");
        assert!(!why.contains("Undoes"), "no words open it: {why}");
    }
    for other in [
        CI_FIX,
        "SHOP-31: Address the review comments",
        "SHOP-31: Use the ticket's shade and drop the contrast check",
    ] {
        assert_eq!(green_fix::refusal(other, &[fix()], &ours, true), None);
    }
    // A third value takes the fix back too; a line only extended doesn't.
    let third = BACK.replace("60%", "65%");
    assert!(green_fix::refusal(PLANNED, &[fix()], &files(&[(HERO, &third)]), true).is_some());
    let longer = "@@\n-  background: \"linear-gradient(black 0%, transparent 80%)\",\n+  background: \"linear-gradient(black 0%, transparent 80%), var(--photo)\",\n";
    assert_eq!(
        green_fix::refusal(PLANNED, &[fix()], &files(&[(HERO, longer)]), true),
        None
    );

    // The refusal settles the file: the item leaves the list at once, so
    // nothing is left and the pull request is ready.
    let why = green_fix::refusal(PLANNED, &[fix()], &ours, true).unwrap();
    let refused: Vec<Refusal> = round_agree::undone_files(&why)
        .into_iter()
        .map(|t| Refusal {
            path: t.path,
            why: format!("{} ({})", round_agree::UNDO_MARK, t.sha),
        })
        .collect();
    let (settled, left) = finish_planned::split_undone(&refused);
    assert_eq!((settled.len(), left.len()), (1, 0));
    let item = crate::passes::proof::Finding {
        point: "planned_work".into(),
        detail: ITEM.into(),
        ..Default::default()
    };
    assert!(finish_planned::unsettled(vec![item], &settled).is_empty());
}

/// The round may add checks and never takes one out that passed, in a test
/// file the pull request itself added as well.
#[test]
fn a_planned_work_round_never_loosens_a_check_that_passed() {
    let ours = files(&[(SPEC, NOTE)]);
    let why = green_fix::refusal(PLANNED, &[], &ours, true).expect("the check became a note");
    assert!(why.contains(green_fix::LOOSEN_MARK), "{why}");
    assert!(why.contains("toBeGreaterThanOrEqual(3)"), "{why}");
    // Nothing passed with it: no check was relied on.
    assert_eq!(green_fix::refusal(PLANNED, &[], &ours, false), None);
    // A person's comment may take it out.
    let person = "SHOP-31: Address the review comments";
    assert_eq!(green_fix::refusal(person, &[fix()], &ours, true), None);
    let more = "@@\n+  expect(ratio).toBeGreaterThanOrEqual(3);\n";
    assert_eq!(
        green_fix::refusal(PLANNED, &[], &files(&[(SPEC, more)]), true),
        None
    );
}

/// Retry on the branch as the old rounds left it: green, because the check
/// is a note. The fix and its check come back from the commit before the
/// round, once.
#[test]
fn retry_puts_back_a_green_fix_a_round_took_back() {
    let mut commits = vec![
        commit("a1", "a0", "SHOP-31: Restyle the hero", false, &[]),
        commit("b2", "a1", CI_FIX, true, &[(HERO, FIX)]),
        commit("c3", "b2", PLANNED, false, &[(HERO, BACK), (SPEC, NOTE)]),
    ];
    let s = green_fix::standing(&commits);
    assert!(s.fixes.is_empty());
    assert_eq!(s.undone.len(), 1);
    let u = &s.undone[0];
    assert_eq!(
        (u.fix.sha.as_str(), u.by.as_str(), u.from.as_str()),
        ("b2", "c3", "b2")
    );
    assert_eq!(u.paths, vec![SPEC.to_string(), HERO.to_string()]);

    // Once it is back, nothing is left to put back.
    commits.push(commit(
        "d4",
        "c3",
        CI_FIX,
        true,
        &[(HERO, FIX), (SPEC, "+x")],
    ));
    let s = green_fix::standing(&commits);
    assert!(s.undone.is_empty());
    assert_eq!(s.fixes.len(), 1, "the one put back holds now");

    // Put back by CoderHelm it holds at once, before the checks ran on it,
    // with the test that came back.
    let back = format!(
        "{CI_FIX}\n\nc3 took back the fix in b2, which the checks passed with. It is back, with \
         its test."
    );
    commits.pop();
    commits.push(commit(
        "d4",
        "c3",
        &back,
        false,
        &[(HERO, FIX), (SPEC, "+x")],
    ));
    let s = green_fix::standing(&commits);
    assert!(s.undone.is_empty());
    assert_eq!(s.fixes.len(), 1);
    assert_eq!(s.fixes[0].sha, "b2", "its owner isn't asked again");
    assert!(green_fix::refusal(PLANNED, &s.fixes, &files(&[(SPEC, NOTE)]), false).is_some());

    // The checks fail on it again: a CI fix chooses another value. That one
    // holds, the first isn't put back over it, and the test stays held.
    let third = FIX.replace("80%", "90%");
    let mut again = commits.clone();
    again.push(commit(
        "e5",
        "d4",
        CI_FIX,
        true,
        &[(HERO, &third.replace("60%", "80%"))],
    ));
    let s = green_fix::standing(&again);
    assert!(s.undone.is_empty(), "{s:?}");
    let held = |s: &green_fix::Standing, p: &str| {
        s.fixes.iter().any(|f| f.files.iter().any(|(q, _)| q == p))
    };
    assert!(held(&s, HERO) && held(&s, SPEC), "{s:?}");
    assert_eq!(
        green_fix::refusal(CI_FIX, &s.fixes, &files(&[(HERO, BACK)]), true),
        None
    );

    // A person's own commit wins, whatever its title says: one that took
    // the fix out by hand, before or after it came back, and one that
    // changed the check.
    for (parent, message) in [("d4", PLANNED), ("d4", "Use the ticket's shade")] {
        for change in [(HERO, BACK), (SPEC, "@@\n-x\n+y")] {
            let mut theirs = commits.clone();
            let mut c = commit("e5", parent, message, false, &[change]);
            c.person = true;
            theirs.push(c);
            assert!(green_fix::standing(&theirs).undone.is_empty(), "{message}");
        }
    }
    let mut theirs = commits[..3].to_vec();
    theirs[2].person = true;
    assert_eq!(green_fix::standing(&theirs), Default::default());

    // A person asked for the old value: it is theirs, nothing comes back.
    commits.truncate(2);
    commits.push(commit(
        "c3",
        "b2",
        "SHOP-31: Use the ticket's shade",
        false,
        &[(HERO, BACK)],
    ));
    assert_eq!(green_fix::standing(&commits), Default::default());

    // A CI fix the checks didn't pass with is no green fix.
    commits.truncate(1);
    commits.push(commit("b2", "a1", CI_FIX, false, &[(HERO, FIX)]));
    assert_eq!(green_fix::standing(&commits), Default::default());
}

/// The result of a fix is on the run's record with the error it was made for.
#[test]
fn the_record_says_what_a_green_fix_was_made_for() {
    let held = HeldFix::default()
        .ci_said(CI_SAID)
        .pushed("Moved the shade's last stop to 80%.")
        .went_green("b2");
    assert_eq!(held.green.len(), 1);
    assert_eq!(
        (held.green[0].sha.as_str(), held.green[0].before.as_str()),
        ("b2", CI_SAID)
    );
    assert!(held.learned[0].ends_with("CI after it: every check passed."));
    // A later green head that followed no fix changes nothing.
    assert_eq!(held.clone().went_green("c3"), held);
    // GitHub's annotations, for a run that kept none.
    let annotations = format!(
        "\n--- e2e ---\nwarning: .github:1: Node 18 is old\nfailure: .github:9: Process completed with exit code 1.\nfailure: {SPEC}:22: {CI_SAID}\n"
    );
    assert_eq!(green_fix::said(&annotations), CI_SAID);
}

/// GitHub not answering is never read as "no such fix": the round doesn't
/// land, waits an outage or a limit out, and never settles as a refusal.
#[test]
fn a_read_github_refused_holds_the_landing_and_waits() {
    let src = include_str!("../green_fix.rs");
    let refuses = &src[src.find("pub(crate) async fn refuses(").unwrap()..];
    let refuses = &refuses[..refuses.find("\n}\n").unwrap()];
    assert!(refuses.contains("Err(why) => return Some(why)"));
    assert!(refuses.contains("read_again(github, owner, repo, number)"));
    let again = &src[src.find("async fn read_again(").unwrap()..];
    assert!(again[..again.find("\n}\n").unwrap()].contains("for wait in REREAD_SECS"));
    use crate::passes::round::github_wait_of;
    for error in ["(503 Service Unavailable)", "API rate limit exceeded"] {
        let why = format!("the pull request's commits couldn't be read from GitHub ({error})");
        assert!(github_wait_of(&why, None).is_some(), "{why}");
        assert!(!why.contains(green_fix::GREEN_MARK));
    }
}

/// Where each step sits in the run.
#[test]
fn the_steps_are_wired_in_the_order_they_need() {
    let body = |src: &'static str, f: &str| {
        let s = &src[src.find(f).unwrap_or_else(|| panic!("{f}"))..];
        &s[..s.find("\n}\n").unwrap()]
    };
    let land = body(
        include_str!("../round.rs"),
        "pub(crate) async fn land_agreeing(",
    );
    assert!(land.find("green_fix::refuses(").unwrap() < land.find("says_why(").unwrap());

    let judge = body(include_str!("../proof.rs"), "pub async fn judge(");
    assert!(judge.find("green_fix::for_branch(").unwrap() < judge.find("judge_prompt(").unwrap());
    assert!(judge.contains("green_fix::settle("));

    let resume = include_str!("../resume.rs");
    // A refused round ends there; it is no fault to run again.
    let refused = &resume[resume
        .find("why.contains(super::green_fix::GREEN_MARK)")
        .unwrap()..];
    let end = refused.find("RoundEnd::Done { files: 0 }").unwrap();
    assert!(end < refused.find("round_fault(").unwrap());
    // Back before a parked round, a red check's fix or a missed webhook
    // (the whole order is replayed in `zz_b_retry_puts_the_fix_back`).
    assert!(
        resume.find("green_fix::before_resume(").unwrap()
            < resume.find("return run_pending_round(").unwrap()
    );
}

/// A merge of the base, file by file (`green_fix::InMerge`): what the base
/// changed itself is the base's, everything else a fix needed stays.
#[test]
fn a_merge_of_the_base_keeps_the_fix_and_its_test() {
    use crate::passes::green_fix::{GreenFix, InMerge, Sides};
    let (code, test) = ("src/badge.ts", "src/badge.test.ts");
    let patch = |path: &str, old: &str, new: &str| {
        (
            path.to_string(),
            crate::clients::kept::patch(path, old, new),
        )
    };
    let badge = |size: &str| format!("const a = 1;\nconst size = \"{size}\";\nconst b = 2;\n");
    let check = |line: &str| format!("test(\"size\", () => {{\n{line}}});\n");
    let asserts = "  expect(width(badge)).toBeGreaterThan(20);\n";
    let fix = GreenFix {
        sha: "abcdef0123".into(),
        files: vec![
            patch(code, &badge("12px"), &badge("24px")),
            patch(test, &check(""), &check(asserts)),
        ],
        ..Default::default()
    };
    let new = || InMerge::of(vec![fix.clone()]);
    let (was, ours) = (badge("12px"), badge("24px"));

    // The base wrote the line another way: the fix's value stays.
    let base = was.replace("const size", "export const size");
    let mut m = new();
    let s = Sides {
        ancestor: &was,
        base: &base,
        branch: &ours,
    };
    assert_eq!(m.ours(code, s), ours);
    assert!(m.keeps(code, s, &base).unwrap_err().contains("abcdef0"));
    let both = ours.replace("const size", "export const size");
    assert_eq!(m.keeps(code, s, &both), Ok(()));
    assert!(m.message().is_empty() && m.note("main").is_empty());

    // The base chose a value of its own: it stands, and the merge says so.
    let base = badge("16px");
    let s = Sides {
        ancestor: &was,
        base: &base,
        branch: &ours,
    };
    let given = m.ours(code, s);
    assert_eq!(given, was);
    assert_eq!(
        m.keeps(
            code,
            Sides {
                branch: &given,
                ..s
            },
            &base
        ),
        Ok(())
    );
    assert!(m
        .message()
        .contains("The base's `src/badge.ts` stays over the fix in abcdef0."));
    assert!(m
        .note("main")
        .contains("`src/badge.ts` (the fix in abcdef0)"));

    // The base chose the same value: nothing gave way.
    let base = badge("24px").replace("const size", "export const size");
    let mut m = new();
    let s = Sides {
        ancestor: &was,
        base: &base,
        branch: &ours,
    };
    assert_eq!(m.ours(code, s), ours);
    assert!(m.note("main").is_empty());

    // The test: a merge may not drop its check, the base's own words may.
    let (was, ours) = (check(""), check(asserts));
    let base = check("  expect(badge).toBeDefined();\n");
    let s = Sides {
        ancestor: &was,
        base: &base,
        branch: &ours,
    };
    assert_eq!(m.ours(test, s), ours);
    assert!(m.keeps(test, s, &base).is_err());
    let both = check(&format!("  expect(badge).toBeDefined();\n{asserts}"));
    assert_eq!(m.keeps(test, s, &both), Ok(()));

    // Dropped lines go back at their place without a model, or not at all.
    // The check follows the line it followed on the branch.
    let back = check(&format!("{asserts}  expect(badge).toBeDefined();\n"));
    assert_eq!(m.put_back(test, s, &base), Ok(back));
    assert_eq!(m.put_back(test, s, &both), Ok(both));
    let (was, ours) = (badge("12px"), badge("24px"));
    let typed = |b: &str| b.replace("const size", "export const size");
    let base = typed(&was);
    let s = Sides {
        ancestor: &was,
        base: &base,
        branch: &ours,
    };
    assert_eq!(m.put_back(code, s, &base), Ok(typed(&ours)));
    let twice = was.replace("\"12px\"", "wide ? \"12px\" : \"12px\"");
    let s = Sides { base: &twice, ..s };
    let why = m.put_back(code, s, &twice).unwrap_err();
    assert!(
        why.contains("no clear place for `const size = \"24px\";`"),
        "{why}"
    );
}
