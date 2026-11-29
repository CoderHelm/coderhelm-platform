//! sn. The genre picker ticket again (see `sl`). The plan left the author
//! page genre lists out of scope, decided with a default. A reviewer,
//! reviewer-a, answered on the pull request that the author pages needed
//! the same fix. The run replied "Understood" and then reverted the author
//! page work as out of scope: the scope ledger was seeded from the
//! ticket's criteria and the plan only, and a person's comment counted only
//! when the coder itself wrote a `Scope change:` line quoting it.
//!
//! Guarantee: what people say decides scope as they say it. At seed and on
//! every round's comments, an out-of-scope entry a person's answer or
//! comment asks for moves in, recording who asked
//! (`Ledger::take_people`, `scope_ledger::people`, `load_or_seed`, `held`,
//! `load_with_people`). From then on the author page work is in scope, and a
//! diff that takes it out is a breach that goes back to be put back. A
//! comment that keeps the item out moves nothing.

use crate::passes::habits_check::{self, PrFacts};
use crate::passes::stop_judge::acceptance;
use common::scope_ledger::{self, Ledger};

const TICKET: &str = "What happens\nPoetry is listed twice in the genre picker\nAcceptance Criteria\nOnly one Poetry chip to show";
const PROPOSAL: &str = "## Problem\nPoetry shows twice in the genre picker.\n";
const DESIGN: &str = "## Out of scope\n- Merging the two genre records: a data change in the admin app\n- Author page genre lists: decided with the default: `authorGenres` in `AuthorPage.tsx` keeps one key each, as today\n";
const TASKS: &str = "- [ ] apps/storefront/lib/genre-index.ts: [modify] Add uniqueGenresByKey\n";

/// reviewer-a's answer on the pull request.
const ANSWER: &str = "Yes please, the author page genre lists need this fix too. Poetry should appear once there as well.";

fn ledger() -> Ledger {
    Ledger::from_ticket_and_plan(&acceptance(TICKET), PROPOSAL, DESIGN, TASKS)
}

fn said(text: &str) -> Vec<(String, String)> {
    vec![("reviewer-a".to_string(), text.to_string())]
}

/// The round that built the author page lists after reviewer-a's answer.
fn author_pages_built() -> Vec<(String, String, String)> {
    vec![(
        "apps/storefront/lib/authors.ts".into(),
        "modified".into(),
        "+  // Each genre key once on an author's page\n+  const genres = uniqueGenresByKey(authorGenres(author));".into(),
    )]
}

/// The later revert that took them out "as out of scope".
fn author_pages_reverted() -> Vec<(String, String, String)> {
    vec![(
        "apps/storefront/lib/authors.ts".into(),
        "modified".into(),
        "-  // Each genre key once on an author's page\n-  const genres = uniqueGenresByKey(authorGenres(author));\n+  const genres = [];".into(),
    )]
}

#[test]
fn the_answer_moves_the_author_pages_in_and_a_revert_is_a_breach() {
    // Before the answer the author pages are out, and building them breaches.
    let l = ledger();
    assert_eq!(scope_ledger::breaches(&l, &author_pages_built()).len(), 1);

    // reviewer-a's answer moves them in on its own: no `Scope change:` line.
    let mut l = ledger();
    let moved = l.take_people(&said(ANSWER));
    assert_eq!(moved.len(), 1, "{moved:?}");
    let e = l
        .entries
        .iter()
        .find(|e| e.item.contains("Author page genre lists"))
        .unwrap();
    assert!(!e.is_out() && e.moved_in.starts_with("reviewer-a asked for it"));
    // The other entry stays out.
    assert_eq!(l.outs().count(), 1);
    // Building them is no breach now.
    assert!(scope_ledger::breaches(&l, &author_pages_built()).is_empty());

    // Taking them out again is the breach, and it goes back.
    let b = scope_ledger::breaches(&l, &author_pages_reverted());
    assert_eq!(b.len(), 1, "{b:?}");
    assert!(b[0].reverted);
    let plan = crate::passes::plan::PlanResult {
        tasks: TASKS.into(),
        ..Default::default()
    };
    let f = PrFacts {
        out_of_scope: b,
        ..Default::default()
    };
    let lines = habits_check::blocking(&f, &plan);
    assert!(
        lines
            .iter()
            .any(|x| x.contains("takes out") && x.contains("reviewer-a asked for it")),
        "{lines:?}"
    );
    let open = habits_check::open_findings(&f, &plan);
    assert!(open.iter().any(|o| o.point == "A person's ask taken out"));
}

#[test]
fn the_answer_counts_at_seed_and_a_comment_keeping_it_out_moves_nothing() {
    // An answer the run already had when the plan was made: in scope from
    // the start, never written as out of scope.
    let mut l = ledger();
    l.take_people(&said(ANSWER));
    assert!(l
        .outs()
        .all(|e| !e.item.contains("Author page genre lists")));
    // A comment that keeps the author pages out leaves them out.
    let mut l = ledger();
    let moved = l.take_people(&said(
        "Leave the author page genre lists for a separate ticket.",
    ));
    assert!(moved.is_empty());
    assert_eq!(l.outs().count(), 2);
}
