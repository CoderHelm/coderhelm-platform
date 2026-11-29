//! sm. A ticket asked the checkout page's embedded payments widget to drop
//! its "open in a new window" link and to size the frame to its content.
//! The pull request changed six files, most of the lines tests. Over many commits its
//! description piled up: an "Earlier attempts" section, "Deferred: reverted
//! N file(s)" and "Waiting on CI" after the work had come back, a note that
//! the frame height assertions were "dropped from this pull request" while
//! the diff still changed that page object, and implementation notes longer
//! than the change they described. A description is written about the
//! head, not about the run's history; another pull request's grew to
//! several times its diff and contradicted the diff in places.
//!
//! Guarantee: every build of a description, on every push, holds the
//! written text to the head (`description_facts::hold_scope`,
//! `common::scope_ledger`): sections about earlier attempts, pushes and
//! waits go (the revert and "CI is failing" lines stay for `ci_lines`,
//! which drops them once untrue); a sentence that says a file was reverted,
//! put back or dropped while the diff still changes it goes; open product
//! questions become out-of-scope defaults; and the written notes fit a
//! length scaled to the changed lines of code (tests and generated files
//! left out), with the run page for the rest. The visible part stays
//! Problem, Changes (with one Out of scope line), Risk and Verification.

use crate::passes::description_facts;
use common::pr_facts::{Facts, FileChange};
use common::scope_ledger;

fn facts() -> Facts {
    let files = [
        ("apps/storefront/src/checkout/PayFrame.tsx", 22),
        ("apps/storefront/src/checkout/Payment.tsx", 6),
        ("apps/storefront/src/config/urls.ts", 2),
        ("apps/storefront/src/checkout/PayFrame.test.tsx", 50),
        ("e2e/pages/checkout.ts", 30),
        ("e2e/tests/checkout/pay.spec.ts", 80),
    ];
    Facts {
        head: "fedcba9876543210fedcba9876543210fedcba98".into(),
        files: files
            .iter()
            .map(|(p, n)| FileChange {
                path: p.to_string(),
                status: "modified".into(),
                changed: *n,
                ..Default::default()
            })
            .collect(),
        files_complete: true,
        ..Default::default()
    }
}

fn written() -> String {
    let notes = "The frame now takes its height from the widget's resize message, so the order summary sits right under it and no inner scrollbar shows. ".repeat(12);
    format!(
        "## Changes\nRemoves the new-window link from the payments widget and sizes its frame to the content.\n\n\
         ## Earlier attempts\n- The first push fixed the frame height; the review took the sizing out; a planned-work round put it back.\n\n\
         ## Deferred\n- Waiting on CI for the reverted files.\n- Reverted 3 file(s) to the last green head <!-- coderhelm:revert to=b2c3d4e5f paths=e2e/pages/checkout.ts -->\n\n\
         ## Notes\nThe frame height assertions were dropped from this pull request (`checkout.ts`).\n\n{notes}\n\n{notes}\n\n{notes}"
    )
}

#[test]
fn the_description_describes_the_head_only() {
    let mut f = facts();
    let (text, corrections) = description_facts::hold_scope(&written(), &mut f);
    // History goes; the revert line stays for `ci_lines` to judge.
    assert!(!text.contains("Earlier attempts"), "{text}");
    assert!(!text.contains("fixed the frame height"));
    assert!(!text.contains("Waiting on CI"));
    assert!(text.contains("coderhelm:revert"));
    // A claim the diff refutes goes.
    assert!(!text.contains("were dropped from this pull request"));
    assert_eq!(corrections.len(), 1, "{corrections:?}");
    assert_eq!(
        corrections[0].kind,
        common::pr_claims::Kind::ScopeContradiction
    );
    // The notes fit the change: 60 changed lines of code, not 1,100 words.
    let code = description_facts::code_lines(&f);
    assert_eq!(code, 60);
    let budget = scope_ledger::budget_words(code);
    assert!(
        scope_ledger::words(&text) <= budget + 20,
        "{} words",
        scope_ledger::words(&text)
    );
    assert!(text.ends_with(scope_ledger::REST));
    // Holding twice changes nothing more.
    let (again, _) = description_facts::hold_scope(&text, &mut f);
    assert_eq!(again, text);
}

#[test]
fn the_shaped_body_stays_four_short_sections() {
    let f = facts();
    let shaped = description_facts::shape(&written(), "SHOP-12: Drop the new-window link", f, None);
    assert!(!shaped.body.contains("Earlier attempts"));
    assert!(!shaped.body.contains("Waiting on CI"));
    let defects = common::pr_body::defects(&shaped.body, "fedcba9");
    assert!(
        !defects
            .iter()
            .any(|d| d.contains("Changes has") || d.contains("question")),
        "{defects:?}"
    );
}
