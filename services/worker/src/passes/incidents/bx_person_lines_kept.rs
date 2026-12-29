//! bx. A person pushed a fixed end-to-end spec to CoderHelm's pull request:
//! they took out assertions that failed and fixed a selector, and the suite
//! passed in full on staging. CoderHelm's next round looked at an older
//! version of the spec and wrote the removed assertions back in; a second
//! commit did it again from another old version. Most of the tests broke.
//! The branch guards stopped only resets and force pushes, and the
//! snapshot check only writes over commits the pass had never read. This
//! pass had read the person's commit and wrote over it anyway.
//!
//! Guarantee: every write CoderHelm commits (`write_file`, `batch_write`,
//! so every edit, restore, revert and fix round) is held against every
//! commit a person made on the branch since its base, not only the ones
//! since CoderHelm's last commit. A write that puts back a line a person
//! removed, or takes out one they added, is not committed, whole: a file is
//! never half of one version and half of another (see below).
//! The pull request gets one note, edited in place, that names what was
//! kept and asks. A round a person asked for is their answer. Red checks
//! never roll the branch back to an older head, so no revert writes over
//! a person's lines either.

use crate::clients::github::{person_commits, FileOp};
use common::person_lines::{guard, note, refusal, PersonEdit, Undo, NOTE_MARKER};
use serde_json::json;

const SPEC: &str = "e2e/tests/account/wishlist.spec.ts";

/// The spec as the person left it: two failing assertions out, the
/// move button found by its new name.
const PERSONS_SPEC: &str = "\
import { test, expect } from '@playwright/test';

test('wishlist keeps a saved title', async ({ page }) => {
  await page.goto('/account/wishlist');
  await expect(page.getByTestId('wishlist-row').first()).toBeVisible();
  await page.getByRole('button', { name: 'Move to cart' }).click();
});
";

/// The person's commit, as GitHub's patch shows it.
const PERSONS_PATCH: &str = "\
@@ -3,8 +3,6 @@ import { test, expect } from '@playwright/test';
 test('wishlist keeps a saved title', async ({ page }) => {
   await page.goto('/account/wishlist');
-  await expect(page.getByRole('heading', { name: 'My Wishlist' })).toBeVisible();
-  await expect(page.getByRole('region', { name: 'Saved' }).getByRole('cell', { name: 'Paperback' })).toBeVisible();
   await expect(page.getByTestId('wishlist-row').first()).toBeVisible();
-  await page.getByRole('button', { name: 'Add' }).click();
+  await page.getByRole('button', { name: 'Move to cart' }).click();
 });
";

/// What the round wrote: an older version of the spec, which puts the
/// assertions and the old selector back, plus one change of its own.
const ROUNDS_SPEC: &str = "\
import { test, expect } from '@playwright/test';

test('wishlist keeps a saved title', async ({ page }) => {
  await page.goto('/account/wishlist');
  await expect(page.getByRole('heading', { name: 'My Wishlist' })).toBeVisible();
  await expect(page.getByRole('region', { name: 'Saved' }).getByRole('cell', { name: 'Paperback' })).toBeVisible();
  await expect(page.getByTestId('wishlist-row').first()).toBeVisible();
  await page.getByRole('button', { name: 'Add' }).click();
});

test('wishlist page has a title', async ({ page }) => {
  await page.goto('/account/wishlist');
  await expect(page).toHaveTitle(/Wishlist/);
});
";

fn persons_edit() -> PersonEdit {
    PersonEdit::from_patch("abc4567b7e", "a-person", SPEC, PERSONS_PATCH)
}

#[test]
fn a_round_that_writes_back_what_a_person_removed_commits_none_of_it() {
    let g = guard(SPEC, Some(PERSONS_SPEC), ROUNDS_SPEC, &[persons_edit()]);
    for (line, undo) in [
        ("Paperback", Undo::RestoresWhatTheyRemoved),
        ("'My Wishlist'", Undo::RestoresWhatTheyRemoved),
        ("{ name: 'Add' }", Undo::RestoresWhatTheyRemoved),
        ("'Move to cart'", Undo::RemovesTheirLine),
    ] {
        assert!(
            g.iter().any(|k| k.undo == undo && k.line.contains(line)),
            "{line}: {g:?}"
        );
    }
    let why = refusal(&g);
    assert!(why.starts_with("Not committed"), "{why}");
    assert!(why.contains("a-person") && why.contains("abc4567"), "{why}");
    let n = note(&g);
    assert!(n.starts_with(NOTE_MARKER));
    assert!(n.lines().count() <= 6, "{n}");
    assert!(n.contains("Reply here"), "{n}");
    // Its own new test alone, around the person's lines, goes through.
    let own = ROUNDS_SPEC.split("\ntest('wishlist page").nth(1).unwrap();
    let around = format!("{PERSONS_SPEC}\ntest('wishlist page{own}");
    assert!(guard(SPEC, Some(PERSONS_SPEC), &around, &[persons_edit()]).is_empty());
}

/// A person trimmed a unit test and wrote its image mock on one line. A
/// review fix rewrote the mock over four lines. The hold committed the part
/// that undid nothing, so the person's line landed beside the new block:
/// two `Image` keys in one object, a type error in CI. The coder was told
/// its edit was applied, its next edits didn't match the file, and every
/// repair of the block was mixed again, for the rest of the run.
#[test]
fn a_rewritten_block_is_never_mixed_with_a_persons_old_line() {
    let path = "src/test/card.test.tsx";
    let theirs = "  Image: ({ id, alt }: Props) => <img src={id} alt={alt} />,";
    let person = PersonEdit::from_patch(
        "abc4567b7e",
        "a-person",
        path,
        &format!("@@ -1,3 +1,3 @@\n vi.mock(\"@/image\", () => ({{\n-  Image: () => null,\n+{theirs}\n }}));\n"),
    );
    let current = format!("vi.mock(\"@/image\", () => ({{\n{theirs}\n}}));\n");
    let rewritten = "const image = vi.hoisted(() => vi.fn());\n\nvi.mock(\"@/image\", () => ({\n  Image: (props: Props) => {\n    image(props);\n    return null;\n  },\n}));\n";
    let held = guard(
        path,
        Some(&current),
        rewritten,
        std::slice::from_ref(&person),
    );
    assert_eq!(held.len(), 1, "{held:?}");
    assert_eq!(held[0].undo, Undo::RemovesTheirLine);
    // A file already mixed that way can be repaired: their line stays.
    let mixed = format!("vi.mock(\"@/image\", () => ({{\n{theirs}\n    return null;\n}}));\n");
    assert!(guard(path, Some(&mixed), &current, &[person]).is_empty());
    // Whole or not at all: nothing the hold hands on differs from what the
    // coder wrote.
    let gh = include_str!("../../clients/github.rs");
    let hold = &gh[gh.find("pub async fn hold_for_people(").unwrap()..];
    let hold = &hold[..hold.find("\n    }\n").unwrap()];
    assert!(hold.contains("return Ok(ops);") && hold.contains("Err(pl::refusal(&kept))"));
    assert!(!hold.contains("content: "), "a write is never changed");
}

#[test]
fn the_persons_commit_counts_after_coderhelm_commits_on_top_of_it() {
    // Base, the person's fix, then CoderHelm's first revert: the second
    // revert must still see the person's commit.
    let commits = vec![
        json!({"sha": "1111111", "author": {"login": "coderhelm[bot]", "type": "Bot"}, "parents": [{}]}),
        json!({"sha": "abc4567b7e", "author": {"login": "a-person", "type": "User"}, "parents": [{}]}),
        json!({"sha": "2222222", "author": {"login": "coderhelm[bot]", "type": "Bot"}, "parents": [{}]}),
        // A merge of the base is not the person's work.
        json!({"sha": "3333333", "author": {"login": "a-person", "type": "User"}, "parents": [{}, {}]}),
    ];
    assert_eq!(
        person_commits(&commits, &Default::default()),
        vec![("abc4567b7e".to_string(), "a-person".to_string())]
    );
}

/// The commits CoderHelm wrote from a machine's work have the machine's person
/// as their author. The run names them; whatever it doesn't name is a
/// person's, also the same work written again by a rebase.
#[test]
fn a_machines_commits_are_told_by_the_runs_record() {
    use crate::clients::github::machine_commits;
    use common::local_runs::landing::Own;
    let by_ana = |sha: &str, parents: &[&str]| {
        let parents: Vec<_> = parents.iter().map(|p| json!({"sha": p})).collect();
        json!({"sha": sha, "author": {"login": "ana", "type": "User"}, "parents": parents})
    };
    let own = |base: &str, tip: &str| Own {
        repo: "fernway/shop".into(),
        base: base.into(),
        tip: tip.into(),
    };
    let commits = vec![
        by_ana("m1", &["start"]),
        by_ana("m2", &["m1"]),
        by_ana("hers", &["m2"]),
        by_ana("m3", &["hers"]),
    ];
    let named = [
        own("start", "m2"),
        own("hers", "m3"),
        own("start", "rebased"),
    ];
    let ours = machine_commits(&commits, named.iter());
    let people = person_commits(&commits, &ours);
    assert_eq!(people, vec![("hers".to_string(), "ana".to_string())]);
    assert_eq!(person_commits(&commits, &Default::default()).len(), 4);
}

#[test]
fn red_checks_never_roll_the_branch_back_over_a_persons_files() {
    let resume = include_str!("../resume.rs");
    let out = super::fixture::fn_src(resume, "async fn take_out_failing_bumps(");
    assert!(!out.contains("list_pr_commits(") && !out.contains("own_revert_paths("));
    assert!(!include_str!("../supervisor.rs").contains("pub fn own_revert_paths("));
}

/// Every commit path goes through the hold, and a person's round lifts it.
#[test]
fn every_write_is_held_and_a_persons_round_is_their_answer() {
    let gh = include_str!("../../clients/github.rs");
    for f in ["pub async fn write_file(", "pub async fn batch_write("] {
        let at = gh.find(f).unwrap();
        let body = &gh[at..at + 1200];
        assert!(body.contains(".hold_for_people("), "{f}");
    }
    // A round's WIP branch is held against its pull request's people too.
    assert!(gh.contains("let wip = common::run_round::wip_branch(\"\");"));
    let implement = include_str!("../implement.rs");
    assert!(implement
        .contains("person_asked_round(round_for == super::write_guard::RoundFor::PersonAsk)"));
    let feedback = include_str!("../feedback.rs");
    assert!(feedback.contains("github.person_asked_round(!ci_only)"));
    // FileOp is cloned into the hold.
    let op = FileOp::Delete { path: SPEC.into() };
    assert_eq!(op.clone(), op);
}
