//! v. A run replaced two old flags on its shelf cards with one placement
//! setting, and shipped an expand migration and a separate contract
//! migration that removes the old fields. The new-feature rules saw the
//! schema drop both fields, found no staging CMS connection, and listed
//! "remove the field from every document that still has it" for both as a
//! check the change didn't pass. The pull request was held as a draft on
//! work its own contract migration does, for fields that are inert anyway:
//! the CMS ignores a field its schema no longer has, and the code stopped
//! reading it.
//!
//! The same run also spent several fresh steps on one planned file the coder
//! showed needs no change (every query already fetched the new field), and
//! rebuilt its stacked branch at the start of each step though the branch
//! it was stacked on never moved.
//!
//! Guarantees:
//! - A field a migration in the change removes or sets is never staging
//!   work for a person; a dropped field never holds the pull request.
//! - A line written the old way, listing only dropped fields, is settled:
//!   the pull request is not held on it and the line goes when it is marked
//!   ready.
//! - A planned file the coder, told to change it, says needs no change is
//!   listed for a person and ends the rounds.
//! - A branch already holding its stacked branch's head is not rebuilt.

use std::collections::BTreeSet;

use crate::passes::feature::content::{self, Blocked, Need};
use crate::passes::proof;
use crate::passes::ready::{self, Ci, Decision, Facts};

fn dropped(doc_type: &str, field: &str) -> Need {
    Need::Unset {
        doc_type: doc_type.into(),
        field: field.into(),
    }
}

/// The Open items line written the old way.
fn the_line_as_written() -> String {
    let (why, grant) = (
        "there is no staging CMS write connection for acme/shop".to_string(),
        "add one in Settings, Repositories, acme/shop, Staging CMS".to_string(),
    );
    let lines: Vec<String> = [
        dropped("shelfCard", "isFeatured"),
        dropped("promoBanner", "isPinned"),
    ]
    .iter()
    .map(|n| {
        Blocked {
            what: n.line(),
            why_person: why.clone(),
            grant: grant.clone(),
        }
        .line()
    })
    .collect();
    let why = format!(
        "the change makes the staging content its end-to-end tests read out of date. Change \
         this content on staging: {}",
        lines.join("; ")
    );
    proof::gaps_section(&[proof::check_item("The new-feature rules", &why)])
}

fn facts(body: &str) -> Facts {
    Facts {
        draft: true,
        title: "Shelf cards: one placement setting instead of two flags".into(),
        body: format!("## Summary\nEvery shelf card now reads a single placement value.\n\n{body}"),
        ci: Ci {
            green: true,
            why: String::new(),
        },
        approved: true,
        ..Default::default()
    }
}

#[test]
fn the_changes_own_migration_and_dropped_fields_are_never_staging_work() {
    let needs = vec![
        dropped("shelfCard", "isFeatured"),
        dropped("promoBanner", "isPinned"),
        Need::Require {
            doc_type: "shelfCard".into(),
            field: "placement".into(),
            default: None,
        },
    ];
    let removes: BTreeSet<String> = ["isFeatured".to_string()].into();
    let sets: BTreeSet<String> = ["placement".to_string()].into();
    // No connection: nothing is left for a person.
    assert!(content::still_needed(needs.clone(), &removes, &sets, false).is_empty());
    // With one, CoderHelm still removes a dropped field the migration doesn't.
    assert_eq!(
        content::still_needed(needs.clone(), &removes, &sets, true),
        vec![dropped("promoBanner", "isPinned")]
    );
    // A required field nothing sets is still real work.
    assert_eq!(
        content::still_needed(needs, &BTreeSet::new(), &BTreeSet::new(), false).len(),
        1
    );
}

#[test]
fn a_line_listing_only_dropped_fields_never_holds_the_pull_request() {
    let body = the_line_as_written();
    assert!(body.contains(proof::BLOCKED_MARK), "{body}");
    let d = ready::decide(&facts(&body));
    assert_eq!(d, Decision::Ready { open: vec![] }, "held on: {body}");
    let after = ready::body_for(&facts(&body).body, &d).expect("the line goes");
    assert!(!after.contains("isFeatured"), "{after}");
    assert!(after.contains("a single placement value"), "{after}");

    // A line that also names content a person must make still holds.
    let real = body.replace(
        "remove `isPinned` from every `promoBanner` document that still has it",
        "give every `shelfCard` document a value for the now required `placement`",
    );
    assert!(matches!(ready::found(&facts(&real)), Decision::Held { .. }));
}

#[test]
fn a_file_the_coder_shows_needs_no_change_ends_the_rounds() {
    // The coder's account of the planned file.
    let notes = "What I checked on the branch:\n\
        - **`queries.ts` needs no change:** each card query spreads the whole document, \
        so `placement` is already fetched.";
    let why = crate::passes::plan_coverage::declined_by_coder(
        notes,
        "apps/storefront/src/lib/cms/queries.ts",
    )
    .expect("the coder said so");
    assert!(why.contains("already fetched"), "{why}");
    assert!(crate::passes::plan_coverage::declined_by_coder(
        "Updated `queries.ts` to fetch placement.",
        "apps/storefront/src/lib/cms/queries.ts"
    )
    .is_none());
}

#[test]
fn a_branch_holding_its_stacked_branchs_head_is_not_rebuilt() {
    use crate::passes::stack::holds_head;
    assert!(holds_head(
        &serde_json::json!({"ahead_by": 5, "behind_by": 0})
    ));
    assert!(!holds_head(
        &serde_json::json!({"ahead_by": 5, "behind_by": 1})
    ));
    assert!(!holds_head(&serde_json::json!({})));
}
