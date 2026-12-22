//! zz. A ticket asked to stop a vendor's "Gift card" item from showing in a
//! website's product list. The run hid it by guessing from its shape (an
//! item with no delivery slots), in the website, after the API had
//! already paginated the list: a page could show nine products of ten and
//! the count still said ten. Its plan named a change in the data sync that
//! brings the vendor's items in, and that change was never made, while the
//! pull request was offered for review. The run also reformatted whole
//! files and wrote a very long description.
//!
//! Guarantees: the planner and every coder are told to fix data at its
//! source, by ID, never after a page came back, and the review raises a
//! filter on a page of fetched results and a record the ticket names hidden
//! by a pattern as blocking findings with their failing input. A change the
//! plan puts in another connected repository gets its own pull request in
//! the run; when it can't, the description's first line says "Not
//! finished: <repo> still needs <change>" and the pull request stays a
//! draft with that reason. A formatter's hunks stay only next to the lines
//! the change makes. A description is Problem, Changes, Risk and
//! Verification with one short collapsed section; the run's notes are on
//! the run page.
use crate::passes::fix_location::{EndToEndStep, FixDecision};
use crate::passes::live_guard::{LiveGuard, Shaped};
use crate::passes::plan::PlanResult;
use crate::passes::review_rules;
use common::plan_repos;

const SITE: &str = "acme/studio-site";
const SYNC: &str = "acme/vendor-sync";

const TICKET: &str = "The \"Gift card\" item from the catalog vendor shows up in the product list. It should not show anywhere.";

/// The website's change the run made: the page filters what the API
/// already paginated, by the shape of the item's delivery.
fn site_diff() -> Vec<(String, String, String)> {
    vec![(
        "web/src/pages/products/list.tsx".to_string(),
        "modified".to_string(),
        "@@ -18,7 +18,8 @@ export async function loadProducts(page: number) {\n   const res = await fetch(`/api/products?page=${page}&per_page=10`);\n   const data = await res.json();\n-  return data.items;\n+  // The gift card has no delivery slots.\n+  return data.items.filter((c) => c.delivery.slots.length > 0);\n }\n".to_string(),
    )]
}

#[test]
fn a_filter_after_the_api_paginated_blocks_with_its_failing_input() {
    let found = review_rules::source_findings(&site_diff(), TICKET, "");
    let page = found
        .iter()
        .find(|f| f.title == common::source_rules::PAGE_FILTER_TITLE)
        .expect("the page filter is raised");
    assert!(review_rules::mandatory(page).is_some(), "{page:?}");
    assert!(page.failing_input.as_deref().unwrap().contains("nine"));
    assert!(page.body.contains("in the query"));
    assert!(page.line > 0);
}

#[test]
fn a_named_record_hidden_by_its_shape_blocks_and_an_id_does_not() {
    let found = review_rules::source_findings(&site_diff(), TICKET, "");
    let shape = found
        .iter()
        .find(|f| f.title == common::source_rules::PATTERN_HIDE_TITLE)
        .expect("the shape hide is raised");
    assert!(review_rules::mandatory(shape).is_some(), "{shape:?}");
    // The fix at the source: the sync skips the item by its ID.
    let by_id = vec![(
        "sync/vendor_items.py".to_string(),
        "modified".to_string(),
        "@@ -40,6 +40,9 @@ def import_items(client):\n     for item in client.items():\n+        # The vendor's gift card, never a product.\n+        if item[\"id\"] in EXCLUDED_ITEM_IDS:\n+            continue\n         yield to_product(item)\n".to_string(),
    )];
    assert!(review_rules::source_findings(&by_id, TICKET, "").is_empty());
    // A ticket that names no record leaves a shape filter to the reviewer.
    let found =
        review_rules::source_findings(&site_diff(), "Show only products with delivery slots", "");
    assert!(found
        .iter()
        .all(|f| f.title != common::source_rules::PATTERN_HIDE_TITLE));
}

/// A pull request the reviewer read with no CoderHelm ticket: its
/// description is the only "ticket", a heading, a "remove" and a reference
/// in it.
const MEMO_PR_BODY: &str = "## Summary\nMemoize the order rows so typing in the search box doesn't remove focus or re-render the table (#212).\n\n## Testing\nProfiled in the browser.";

#[test]
fn a_rule_says_nothing_about_a_pull_request_outside_its_scope() {
    // Memoizing a list a person searches: no record hidden.
    let memo = vec![(
        "web/src/components/OrderTable.tsx".to_string(),
        "modified".to_string(),
        "@@ -8,6 +8,10 @@ export function OrderTable({ orders, query, page }) {\n-  const rows = orders.filter((m) => m.name.toLowerCase().includes(query.toLowerCase()));\n+  const rows = useMemo(\n+    () => orders.filter((m) => m.name.toLowerCase().includes(query.toLowerCase())),\n+    [orders, query],\n+  );\n   return <Table rows={rows} page={page} limit={25} />;\n".to_string(),
    )];
    assert!(review_rules::source_findings(&memo, &format!("\n{MEMO_PR_BODY}"), "").is_empty());
    // Cleaning word-processor markup out of descriptions while mapping.
    let sanitize = vec![(
        "sync/products.py".to_string(),
        "modified".to_string(),
        "@@ -30,3 +30,8 @@ def to_product(raw):\n+def keep_classes(node):\n+    return [c for c in node[\"class\"] if not c.lower().startswith(\"mso\")]\n+\n+def clean(html):\n+    return re.sub(r\"<o:p>\\s*</o:p>\", \"\", html, flags=re.I)\n".to_string(),
    )];
    let body = "\n## Summary\nRemove word-processor markup (\"MsoNormal\" classes) from product descriptions while mapping.";
    assert!(review_rules::source_findings(&sanitize, body, "").is_empty());
}

#[test]
fn a_named_record_hidden_by_a_name_regex_still_blocks_with_its_scope() {
    let diff = vec![(
        "web/src/pages/products.tsx".to_string(),
        "modified".to_string(),
        "@@ -4,3 +4,4 @@\n const items = await loadItems();\n+const shown = items.filter((i) => !/gift card/i.test(i.name));\n"
            .to_string(),
    )];
    let found = review_rules::source_findings(&diff, TICKET, "");
    let f = found
        .iter()
        .find(|f| f.title == common::source_rules::PATTERN_HIDE_TITLE)
        .expect("the name regex is raised");
    assert!(review_rules::mandatory(f).is_some(), "{f:?}");
    assert!(
        f.premise
            .as_deref()
            .unwrap()
            .contains("the ticket asks to hide \"Gift card\""),
        "{f:?}"
    );
}

#[test]
fn a_website_filter_for_a_problem_the_plan_puts_upstream_is_a_note() {
    let diff = vec![(
        "web/src/components/ClassCard.tsx".to_string(),
        "modified".to_string(),
        "@@ -3,3 +3,4 @@\n+const shown = products.filter((c) => c.kind !== \"gift_card\");\n"
            .to_string(),
    )];
    let found = review_rules::source_findings(
        &diff,
        "Products look wrong",
        "The vendor sync imports the gift card as a product; the data sync is where it goes wrong.",
    );
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].title, common::source_rules::UPSTREAM_NOTE_TITLE);
    assert!(review_rules::mandatory(&found[0]).is_none());
    assert!(found[0].note_only.is_some());
}

/// The plan the run wrote: the website's change, and a step it gives the
/// data sync repository.
fn plan() -> PlanResult {
    PlanResult {
        proposal: String::new(),
        design: String::new(),
        tasks: "- [ ] 1.1 Hide the gift card\n".into(),
        spec: String::new(),
        repo_tasks: Vec::new(),
        fix: Some(FixDecision {
            end_to_end: vec![
                EndToEndStep {
                    step: "Hide the gift card in the product list".into(),
                    by: "this_pr".into(),
                    owner: String::new(),
                    repo: SITE.into(),
                },
                EndToEndStep {
                    step: "Exclude the gift card item by its ID in the vendor import".into(),
                    by: "other_repo".into(),
                    owner: String::new(),
                    repo: SYNC.into(),
                },
            ],
            ..Default::default()
        }),
    }
}

#[test]
fn a_planned_change_in_another_repo_gets_its_pull_request_in_the_run() {
    // A code plan's step in another repository becomes that repository's
    // part of the plan, with the step's words as its task.
    let mut p = plan();
    assert!(crate::passes::infra_repo::link_into_plan(
        &mut p,
        ("acme", "studio-site"),
        SYNC,
        &[],
        &[]
    ));
    assert_eq!(p.repo_tasks.len(), 2);
    assert_eq!(p.repo_tasks[1].name, "vendor-sync");
    assert!(p.repo_tasks[1]
        .tasks
        .contains("Exclude the gift card item by its ID"));
    // The step is not listed twice.
    let steps = &p.fix.as_ref().unwrap().end_to_end;
    assert_eq!(steps.iter().filter(|s| s.repo == SYNC).count(), 1);
}

#[test]
fn a_missing_second_repo_pull_request_keeps_the_first_a_draft_and_says_so_first() {
    let planned = crate::passes::infra_repo::planned_elsewhere(&plan());
    let connected = vec![SITE.to_string(), SYNC.to_string()];
    let missing = plan_repos::missing_prs(&planned, &connected, &[SITE.to_string()], SITE);
    assert_eq!(missing.len(), 1);
    let line = missing[0].line();
    assert_eq!(
        line,
        "Not finished: acme/vendor-sync still needs exclude the gift card item by its ID in the vendor import."
    );
    // The description says it first.
    let body = crate::passes::completeness::with_section(
        "## Problem\n\nThe gift card shows in the product list.\n\n## Changes\n\nHides it.\n",
        crate::passes::completeness::Section::Elsewhere,
        plan_repos::elsewhere_section(&missing),
    );
    assert!(body.starts_with(plan_repos::ELSEWHERE_START), "{body}");
    assert!(body.contains("**Not finished:** acme/vendor-sync still needs"));
    // It holds the pull request a draft, with that one line as the reason
    // the run page and For you show.
    let holds = crate::passes::ready::body_holds_on(&body, true);
    assert!(holds.iter().any(|r| r.what == line), "{holds:?}");
    // Once the sync's pull request is open, nothing is missing and the
    // block goes.
    assert!(plan_repos::missing_prs(
        &planned,
        &connected,
        &[SITE.to_string(), SYNC.to_string()],
        SITE
    )
    .is_empty());
    let cleared = crate::passes::completeness::with_section(
        &body,
        crate::passes::completeness::Section::Elsewhere,
        String::new(),
    );
    assert!(crate::passes::ready::body_holds_on(&cleared, true).is_empty());
}

fn list_page() -> (&'static str, String, String, String) {
    let pad = "const gap = 1;\n".repeat(12);
    (
        "web/src/pages/products/list.tsx",
        format!("const title = 'Products';\n{pad}export const size = 10;\n"),
        // The coder changed one line, then ran the formatter.
        format!("const title = 'Products';\n{pad}export const size = 12;\n"),
        format!("const title = \"Products\";\n{pad}export const size = 12;\n"),
    )
}

#[test]
fn a_whole_file_reformat_is_churn_where_ci_checks_no_formatting() {
    let (path, base, edited, formatted) = list_page();
    let g = LiveGuard::new(vec![], vec![], vec![]);
    let Shaped::Write(kept, n) = g.shape(path, Some(&base), &base, &formatted) else {
        panic!("the change's line is written");
    };
    assert_eq!((kept, n), (edited.clone(), 1));
    assert!(matches!(
        g.shape(path, Some(&base), &edited, &formatted),
        Shaped::Refused(m) if m.contains("only reformats")
    ));
}

#[test]
fn a_file_ci_checks_whole_is_written_as_its_formatter_leaves_it() {
    let (path, base, edited, formatted) = list_page();
    let ci = LiveGuard::new(vec!["npx prettier --check .".into()], vec![], vec![]);
    for old in [&base, &edited] {
        assert_eq!(
            ci.shape(path, Some(&base), old, &formatted),
            Shaped::Write(formatted.clone(), 0)
        );
    }
    // A file the change isn't in stays out of it.
    let only_quotes = base.replace('\'', "\"");
    assert!(matches!(
        ci.shape(path, Some(&base), &base, &only_quotes),
        Shaped::Refused(_)
    ));
}

#[test]
fn a_long_description_keeps_its_four_sections_and_one_short_fold() {
    let lead = "<!-- coderhelm:lead -->\n<!-- coderhelm:body v1 ticket=FWY-12 head=abc1234 -->\n### Problem\n\nThe gift card shows in the product list (FWY-12).\n\n### Changes\n\nExcludes the gift card by its ID in the vendor import.<!-- ch:summary-end -->\n\n### Risk\n\n**Risk:** Low. One import step changes.\n\n**Rollback:** Revert this pull request.\n\n### Verification\n\nOn abc1234 (head of this PR):\n\n| Check | Result |\n|---|---|\n| tests (CI) | Passed |\n\n<!-- /coderhelm:lead -->";
    let survey = "## Survey of the vendor's items\n\n".to_string()
        + &"- An item the run looked at, with its stock and its delivery slots.\n".repeat(60);
    let fixes = format!(
        "<!-- coderhelm:review-fixes -->\n**Review fixes**\n{}<!-- /coderhelm:review-fixes -->",
        "- A round checked the import against a recorded page of items.\n".repeat(60)
    );
    let body = format!(
        "{lead}\n\n{survey}\n## Run notes\n\nThe plan took three steps.\n\n{fixes}\n\n<!-- coderhelm:unverified -->\n## Open items\n- The vendor's staging account has no gift card to check against.\n<!-- /coderhelm:unverified -->\n\n<!-- coderhelm:built -->\nThe plan, step by step.\n<!-- /coderhelm:built -->\n\n<!-- coderhelm:footer -->\nOpened by CoderHelm from FWY-12\n<!-- /coderhelm:footer -->"
    );
    assert!(body.len() > 6_000);
    let out = common::pr_layout::layout(&body);
    assert!(out.len() < 3_500, "{} characters:\n{out}", out.len());
    for gone in [
        "Survey of the vendor",
        "Run notes",
        "The plan, step by step",
    ] {
        assert!(!out.contains(gone), "{gone}: {out}");
    }
    // One collapsed section, its review notes cut to the cap, the open
    // items whole.
    assert_eq!(out.matches("<details>").count(), 1, "{out}");
    assert!(out.contains(common::pr_body::REVIEW_NOTES));
    assert!(out.contains("- More on the run page."));
    assert!(out.contains("<!-- /coderhelm:review-fixes -->"));
    assert!(out.contains("- The vendor's staging account has no gift card"));
    assert!(
        common::pr_body::defects(&out, "abc1234").is_empty(),
        "{:?}",
        common::pr_body::defects(&out, "abc1234")
    );
    assert_eq!(common::pr_layout::layout(&out), out);
}

#[test]
fn every_coder_and_the_planner_are_told_and_the_reviewer_too() {
    for s in [
        crate::passes::ownership::coder_stance(),
        crate::passes::ownership::planner_stance(),
    ] {
        assert!(s.contains(common::source_rules::GUIDANCE));
    }
    let review =
        crate::passes::review_agent::review_system_prompt("acme", "studio-site", "", false);
    assert!(review.contains("DATA AT ITS SOURCE"));
}
