//! wg. The reviewer's checks that run with no model held pull requests on
//! generic findings. "No end-to-end spec for a change a person sees" held
//! content admin schema changes the end-to-end suite had no way to open, round
//! after round, against people's rebuttals. "A test out of proportion to
//! the change" held even more, and once pushed back on the very spec that
//! later caught a regression after merge. The model's own findings that
//! blocked with evidence held up: people acted on them. And the reviewer
//! missed what people then corrected by hand: it approved, at high risk,
//! a change whose flag limited the ticket's behaviour to one case
//! while the acceptance line said every case, and approved others that
//! built another variant or wrote by hand a file the repository's
//! generator writes.
//!
//! Guarantees: a check with no model holds the merge only with evidence
//! that applies to this change. The end-to-end spec check blocks only for
//! files the suite can load (`common::preview::e2e_reach`: the package it
//! drives, or one that serves pages) and says what shows it; elsewhere it
//! is advice. The test-size check no longer asks to cut a test for its
//! size (the owner's standards, `zv`): only cases that repeat each other
//! are raised, as a note. The
//! reviewer reads each acceptance line of the ticket against the diff, and
//! a line it shows unmet, quoting the diff line that narrows or misses it,
//! blocks by rule (`review_acceptance::findings`); a read without that
//! evidence is a note. A generated file edited while none of its
//! generator's inputs changed blocks (`review_acceptance::hand_written_outputs`).

use crate::passes::generators::{GenKind, Generator};
use crate::passes::review_acceptance::{self, AcceptanceRead};
use crate::passes::review_agent::Finding;
use crate::passes::review_rules::{self, E2E_TITLE};

fn s(v: &[&str]) -> Vec<String> {
    v.iter().map(|x| x.to_string()).collect()
}

fn d(path: &str, status: &str, patch: &str) -> (String, String, String) {
    (path.into(), status.into(), patch.into())
}

/// A made-up monorepo: a storefront with pages, a content admin, and an
/// end-to-end suite of its own at the root.
fn tree() -> Vec<String> {
    s(&[
        "package.json",
        "e2e/playwright.config.ts",
        "e2e/tests/home.spec.ts",
        "apps/storefront/package.json",
        "apps/storefront/src/app/orders/page.tsx",
        "apps/storefront/src/components/OrderTabs.tsx",
        "apps/admin/package.json",
        "apps/admin/admin.config.ts",
        "apps/admin/schemas/returnPolicy.ts",
    ])
}

const TABS: &str = "@@ -30,6 +30,9 @@ export function OrderTabs({tabs}: Props) {\n   const [active, setActive] = useState(tabs[0]?.key)\n+  useEffect(() => {\n+    setActive(new URLSearchParams(window.location.search).get('tab') ?? active)\n+  }, [tabs])\n   return (\n";

fn spec(about: &str, route: &str) -> String {
    let mut p = format!(
        "@@ -0,0 +1,180 @@\n+import {{test, expect}} from '@playwright/test'\n+test('{about}', async ({{page}}) => {{\n+  await page.goto('{route}')\n"
    );
    for i in 0..176 {
        p.push_str(&format!(
            "+  await expect(page.getByTestId('order-{i}')).toHaveAttribute('data-state', 's{i}')\n"
        ));
    }
    p.push_str("+})\n");
    p
}

fn holding(f: &[Finding]) -> Vec<&str> {
    f.iter()
        .filter(|f| f.holds_merge())
        .map(|f| f.title.as_str())
        .collect()
}

#[test]
fn an_admin_change_the_suite_cant_load_is_advice_and_a_storefront_change_still_blocks() {
    let admin = e2e_finding_for(&["apps/admin/schemas/returnPolicy.ts"]);
    assert!(!admin.holds_merge(), "{admin:?}");
    assert!(admin.body.contains("serves no page"), "{}", admin.body);
    assert!(admin.required.is_none());

    // A storefront change the suite can load is a missing test for a
    // behavior change: it blocks only where the team requires tests.
    let web = e2e_finding_for(&["apps/storefront/src/components/OrderTabs.tsx"]);
    assert!(!review_rules::e2e_under_policy(web.clone(), false).holds_merge());
    let web = review_rules::e2e_under_policy(web, true);
    assert!(web.holds_merge());
    assert_eq!(
        review_rules::mandatory_label(&web).as_deref(),
        Some("Blocking (required: tests)")
    );
    assert!(web.body.contains("apps/storefront/src/app/orders/page.tsx"));
}

fn e2e_finding_for(changed: &[&str]) -> Finding {
    review_rules::e2e_finding(&s(changed), &tree()).expect("a finding")
}

#[test]
fn a_spec_of_the_changed_behaviour_is_never_cut_for_its_size() {
    let covering = [
        d(
            "apps/storefront/src/components/OrderTabs.tsx",
            "modified",
            TABS,
        ),
        d(
            "e2e/tests/orders/order-tabs.spec.ts",
            "added",
            &spec("a tab link opens that tab", "/orders?tab=returns"),
        ),
    ];
    let f = review_rules::diff_check_findings(&covering, &[], "Open the tab a link names", false);
    // A test is never asked to be cut for its size (the owner's standards).
    assert!(
        f.iter()
            .all(|f| f.title != "A test out of proportion to the change"),
        "{f:?}"
    );

    // Not even a test of code the change never edits.
    let untouched = [
        d(
            "apps/storefront/src/components/OrderTabs.tsx",
            "modified",
            TABS,
        ),
        d(
            "e2e/tests/invoices/download.spec.ts",
            "added",
            &spec("the invoice PDF downloads", "/invoices"),
        ),
    ];
    let f = review_rules::diff_check_findings(&untouched, &[], "Open the tab a link names", false);
    assert!(
        f.iter()
            .all(|f| f.title != "A test out of proportion to the change"),
        "{f:?}"
    );
}

const DEDUPE: &str = "@@ -20,6 +20,9 @@ export function dedupeReminders(rows: Row[], list: ReminderList) {\n   const seen = new Set<string>()\n+  if (!list.perWishlist) {\n+    return rows.filter((r) => keepFirst(seen, r.customerId))\n+  }\n   return rows.filter((r) => keepFirst(seen, `${r.customerId}:${r.wishlistId}`))\n";

const TICKET: &str = "Send price-drop reminders once per wishlist\n\nAcceptance criteria:\n- Per-wishlist dedupe covers every reminder list from now on\n- A customer with a single wishlist still gets exactly one email\n";

#[test]
fn a_flag_that_narrows_an_acceptance_line_blocks_with_the_line_that_shows_it() {
    let criteria = crate::passes::stop_judge::acceptance(TICKET);
    assert_eq!(criteria.len(), 2);
    let diff = [d("src/reminders/dedupe.ts", "modified", DEDUPE)];
    let read = AcceptanceRead {
        criterion: "Per-wishlist dedupe covers every reminder list from now on".into(),
        met: "partly".into(),
        at: "src/reminders/dedupe.ts:21".into(),
        shows: "if (!list.perWishlist) {".into(),
        why: "The new `perWishlist` flag keeps every other list on per-customer dedupe".into(),
        ..Default::default()
    };
    let f = review_acceptance::findings(std::slice::from_ref(&read), &criteria, &diff);
    // An unmet line is a scope finding: a note unless it comes with one of
    // the four reasons, here an input that fails.
    assert!(holding(&f).is_empty(), "{f:?}");
    assert_eq!(f[0].line, 21);
    let mut f = f;
    f[0].failing_input =
        Some("a list without the flag still dedupes per customer and mails twice".into());
    assert_eq!(holding(&f), vec![review_acceptance::UNMET_TITLE]);
    assert_eq!(
        review_rules::mandatory_label(&f[0]).as_deref(),
        Some("Blocking (required: the ticket's acceptance)")
    );
    // The discipline rules can't talk it down: a person's ticket words
    // match it, criteria proven and CI green.
    let mut judged = f.clone();
    let people = vec![TICKET.to_string()];
    crate::passes::review_discipline::judge(
        &mut judged,
        &crate::passes::review_discipline::Facts {
            people: &people,
            criteria_proven: true,
            ci_green: true,
            ..Default::default()
        },
    );
    assert!(judged[0].holds_merge());

    // A read quoting a line the diff doesn't have is only a note.
    let guess = AcceptanceRead {
        shows: "if (list.kind === 'restock') {".into(),
        ..read
    };
    let f = review_acceptance::findings(&[guess], &criteria, &diff);
    assert!(holding(&f).is_empty(), "{f:?}");
}

#[test]
fn a_generated_file_written_by_hand_blocks() {
    let g = Generator {
        kind: GenKind::Documented,
        name: "npm run gen:forms".into(),
        command: "npm run gen:forms".into(),
        inputs: s(&["forms/*.yaml"]),
        outputs: s(&["src/forms/generated/*.ts"]),
    };
    let diff = [d(
        "src/forms/generated/checkout.ts",
        "modified",
        "@@ -1,3 +1,4 @@\n export const checkout = {\n+  giftNote: true,\n }\n",
    )];
    let f = review_acceptance::hand_written_outputs(&[g], &diff);
    assert_eq!(holding(&f), vec![review_acceptance::HAND_WRITTEN_TITLE]);
    assert_eq!(f[0].line, 2);
}

#[test]
fn the_reviewer_is_asked_for_each_acceptance_line_and_the_review_reads_them() {
    const AGENT: &str = include_str!("../review_agent.rs");
    const PR: &str = include_str!("../review_pr.rs");
    assert!(AGENT.contains("{ACCEPTANCE_PROMPT_RULE}"));
    assert!(AGENT.contains("\\\"acceptance\\\": [{{"));
    assert!(PR.contains("super::review_acceptance::section(&ticket_criteria)"));
    assert!(PR.contains("std::mem::take(&mut output.acceptance)"));
    assert!(PR.contains("super::review_acceptance::findings_for("));
    assert!(PR.contains("super::review_rules::diff_check_findings("));
    assert!(PR.contains("super::review_acceptance::hand_written_outputs("));
    assert!(
        !E2E_TITLE.is_empty() && review_acceptance::section(&[]).is_empty(),
        "no acceptance lines, no section"
    );
}
