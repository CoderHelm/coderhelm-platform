//! sl. A ticket said the catalog's genre picker showed Poetry twice (two
//! genre records share one key). The plan fixed the picker and wrote, in
//! its proposal, "Out: author page genre lists ... Both are open product
//! questions", with an "Open product questions" section that already
//! answered each with "Meanwhile". Its task list then said "switch any
//! other genreKey caller". Later a round built the author page lists (a
//! component, a helper and their tests); the tests and scope check took
//! the code out again as "no task of the plan" but left the tests, which
//! that check exempts; the run's automatic revert put the author page
//! tests back for code that was no longer there; a person deleted them by
//! hand. The description kept saying the author pages were out of scope
//! while the diff changed them, and asked the team the questions the plan
//! had answered.
//!
//! Guarantee: scope is decided once, from the ticket's acceptance criteria
//! (`stop_judge::acceptance`) and the plan, before any code
//! (`common::scope_ledger`). A plan without `## Out of scope`, with an open
//! question, an item without a reason, an item a criterion asks for, a
//! task naming an out-of-scope item or an open-ended task goes back. Every
//! round's check reads the diff, tests included, against the ledger; a
//! planned-work round never builds an out-of-scope item; a scope change
//! needs a `Scope change:` line citing a criterion or a person's comment,
//! and the ledger records it. The description says what the ledger says:
//! questions become defaults, and a sentence the diff refutes goes.

use crate::passes::habits_check::{self, PrFacts};
use crate::passes::stop_judge::acceptance;
use crate::passes::{description_facts, scope_ledger as store};
use common::pr_facts::{Facts, FileChange};
use common::scope_ledger::{self, Ledger};

const TICKET: &str = "How to see it\nOpen the catalog\nOpen the genre picker\nWhat happens\nPoetry is listed twice\nAcceptance Criteria\nOnly one Poetry chip to show";

/// The planner's proposal.
const PROPOSAL: &str = "## Problem\nPoetry shows twice in the genre picker.\n\n## Scope\n- In: the catalog's genre chips and `?genres=` parsing wherever the picker is used.\n- Out:\n  - Merging the two genre records.\n  - Author page genre lists, which read `authorGenres` in `AuthorPage.tsx`. Both are open product questions.\n\n## Open product questions\n- Should the catalog merge the two Poetry records? Meanwhile both records stay.\n- Which label should the single chip use? Meanwhile it uses the older record's label.\n- Should author page genre lists also show each genre key once? Meanwhile they keep current behaviour (one key each).\n";

const TASKS: &str = "- [ ] apps/storefront/test/genre-index.test.ts: [modify] Add uniqueGenresByKey cases\n- [ ] apps/storefront/lib/genre-index.ts: [modify] Add uniqueGenresByKey; switch any other genreKey caller in apps/storefront that builds a genre list to uniqueGenresByKey\n- [ ] apps/storefront/components/GenrePicker.tsx: [modify] One chip per genre key\n";

/// The plan after the send-back: scope decided once.
const DESIGN: &str = "## Out of scope\n- Merging the two genre records: a data change in the admin app\n- Author page genre lists: decided with the default: `authorGenres` in `AuthorPage.tsx` keeps one key each, as today\n- The chip's label: decided with the default: the older record's label\n";
const TASKS_AFTER: &str = "- [ ] apps/storefront/test/genre-index.test.ts: [modify] Add uniqueGenresByKey cases\n- [ ] apps/storefront/lib/genre-index.ts: [modify] Add uniqueGenresByKey\n- [ ] apps/storefront/components/GenrePicker.tsx: [modify] One chip per genre key\n";

fn patch(lines: &[&str]) -> String {
    lines
        .iter()
        .map(|l| format!("+{l}"))
        .collect::<Vec<_>>()
        .join("\n")
}

/// The round that built the author page lists, later.
fn author_page_round() -> Vec<(String, String, String)> {
    vec![
        (
            "apps/storefront/components/AuthorPage.tsx".into(),
            "modified".into(),
            patch(&[
                "  // Each genre key once on an author's page",
                "  const genres = uniqueGenresByKey(author.genres);",
            ]),
        ),
        (
            "apps/storefront/lib/authors.ts".into(),
            "modified".into(),
            patch(&[
                "export const authorGenres = (a) =>",
                "  uniqueGenresByKey(a.genres);",
            ]),
        ),
        (
            "apps/storefront/test/author-page-genres.test.tsx".into(),
            "modified".into(),
            patch(&[
                "  it(\"lists Poetry once for an author with two Poetry records\", () => {",
                "    expect(authorGenres(author)).toHaveLength(3);",
            ]),
        ),
    ]
}

/// The automatic revert: the code was out again, the tests came back.
fn revert_head() -> Vec<(String, String, String)> {
    vec![
        (
            "apps/storefront/lib/genre-index.ts".into(),
            "modified".into(),
            patch(&["export const uniqueGenresByKey = (all) => [];"]),
        ),
        author_page_round().remove(2),
    ]
}

fn ledger() -> Ledger {
    Ledger::from_ticket_and_plan(&acceptance(TICKET), PROPOSAL, DESIGN, TASKS_AFTER)
}

#[test]
fn the_plan_decides_scope_once_and_asks_nothing() {
    let g = common::scope_ledger::plan_gaps(
        PROPOSAL,
        "## Reuse\n- `genreKey`\n",
        TASKS,
        &acceptance(TICKET),
    );
    let all = g.join("\n");
    assert!(all.contains("lacks `## Out of scope`"), "{all}");
    assert!(all.contains("3 product question(s) open"), "{all}");
    assert!(all.contains("reaches past its files"), "{all}");
    // The plan as the send-back asks for it passes, and its criteria are
    // the ledger's in-scope list.
    assert!(common::scope_ledger::plan_gaps(
        PROPOSAL.split("## Open product questions").next().unwrap(),
        DESIGN,
        TASKS_AFTER,
        &acceptance(TICKET)
    )
    .is_empty());
    let l = ledger();
    assert_eq!(l.criteria, vec!["Only one Poetry chip to show".to_string()]);
    let authors = l
        .outs()
        .find(|e| e.item.contains("Author page genre lists"))
        .expect("author pages out");
    assert!(
        authors.marks.contains(&"authorGenres".to_string()),
        "{:?}",
        authors.marks
    );
}

#[test]
fn every_round_is_held_to_it_tests_included() {
    let l = ledger();
    // The round that built the author page lists: each file is a breach.
    let b = scope_ledger::breaches(&l, &author_page_round());
    assert_eq!(b.len(), 3, "{b:?}");
    // The revert that put the tests back with the code gone: the tests and
    // scope check exempts tests from "inside the plan", the ledger doesn't.
    let head = revert_head();
    let changed: Vec<String> = head.iter().map(|(p, _, _)| p.clone()).collect();
    let plan = crate::passes::plan::PlanResult {
        tasks: TASKS_AFTER.into(),
        ..Default::default()
    };
    assert!(habits_check::outside_plan(&changed, &plan, &[], "").is_empty());
    let breaches = scope_ledger::breaches(&l, &head);
    assert_eq!(breaches.len(), 1);
    let f = PrFacts {
        out_of_scope: breaches,
        ..Default::default()
    };
    let lines = habits_check::blocking(&f, &plan);
    assert!(
        lines
            .iter()
            .any(|x| x.contains("author-page-genres.test.tsx")
                && x.contains("decided is out of scope")),
        "{lines:?}"
    );
    let open = habits_check::open_findings(&f, &plan);
    assert!(open.iter().any(|o| o.point == "Out of scope brought back"));
    // A planned-work round never builds it.
    let (keep, gone) = store::drop_covered(
        &l,
        vec![
            "apps/storefront/lib/authors.ts: prefer the unique key list over `authorGenres`".into(),
            "apps/storefront/components/GenrePicker.tsx: one chip per genre key".into(),
        ],
    );
    assert_eq!((keep.len(), gone.len()), (1, 1));
}

#[test]
fn scope_changes_only_with_a_cited_reason() {
    let mut l = ledger();
    let sources =
        vec!["Please also make the author page genre lists show each genre key once".to_string()];
    let (ok, no) = l.apply_changes(
        "Scope change: author page genre lists: it seemed incomplete without them",
        &sources,
    );
    assert!(ok.is_empty() && no.len() == 1);
    assert_eq!(scope_ledger::breaches(&l, &author_page_round()).len(), 3);
    let (ok, _) = l.apply_changes(
        "Scope change: author page genre lists: the comment asks that author page genre lists show each key once",
        &sources,
    );
    assert_eq!(ok.len(), 1);
    assert!(scope_ledger::breaches(&l, &author_page_round()).is_empty());
}

#[test]
fn the_description_says_what_the_ledger_says() {
    let l = ledger();
    let files = author_page_round();
    let mut facts = Facts {
        head: "abc1234def5678901234567890abcdef12345678".into(),
        files: files
            .iter()
            .map(|(p, s, _)| FileChange {
                path: p.clone(),
                status: s.clone(),
                changed: 2,
                ..Default::default()
            })
            .collect(),
        files_complete: true,
        ..Default::default()
    };
    description_facts::with_scope(&mut facts, Some(&l), &files);
    // Brought back: not verified, never "out of scope".
    assert!(
        !facts
            .out_of_scope
            .iter()
            .any(|x| x.contains("Author page genre lists")),
        "{:?}",
        facts.out_of_scope
    );
    assert!(facts
        .out_of_scope
        .iter()
        .any(|x| x.starts_with("Merging the two genre records")));
    assert!(facts
        .unverified
        .iter()
        .any(|u| u.what.contains("decided out of scope at plan time")));
    let written = "## Changes\nOne chip per genre key.\n\nPrice helpers are untouched. Out of scope: merging the two records, and author page genre lists, which still read `authorGenres`.\n\n## Open product questions\nThe ticket doesn't settle these. Please answer on the pull request:\n- Which label should the single chip use? Meanwhile it uses the older record's label.\n";
    let (text, corrections) = description_facts::hold_scope(written, &mut facts);
    assert!(!text.contains("still read `authorGenres`"), "{text}");
    assert!(text.contains("Price helpers are untouched."));
    assert!(!text.to_lowercase().contains("question"), "{text}");
    assert_eq!(corrections.len(), 1);
    assert!(
        facts
            .out_of_scope
            .iter()
            .any(|x| x.contains("decided with the default")),
        "{:?}",
        facts.out_of_scope
    );
    let shaped = description_facts::shape(written, "ACME-12: One Poetry chip", facts, None);
    let low = shaped.body.to_lowercase();
    assert!(
        !low.contains("open product question") && !low.contains("please answer"),
        "{}",
        shaped.body
    );
    assert!(
        shaped.body.contains(common::pr_body::OUT_OF_SCOPE),
        "{}",
        shaped.body
    );
    assert!(!common::pr_body::defects(&shaped.body, "abc1234")
        .iter()
        .any(|d| d.contains("question")));
}
