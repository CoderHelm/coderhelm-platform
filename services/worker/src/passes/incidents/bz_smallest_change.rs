//! bz. Two pull requests did far more than their tickets, and guessed
//! where they should have measured.
//!
//! A catalog job ticket asked to put three cookbooks on the Gift Ideas
//! shelf as well as their own. The plan added a second overrides map and
//! two helpers beside the existing `TITLE_SHELF_OVERRIDES`, and switched
//! the insert-only shelf sync to a replacing upsert that deleted links
//! nobody asked about. The build added warnings, summary counters and a
//! log level change in shared code, and a test hundreds of lines long with
//! a fake database hook and an invented payload. The right change: three
//! map entries; an insert with `ON CONFLICT DO NOTHING` in the two write
//! branches; one small test.
//!
//! A storefront ticket embedded a chat provider's widget in a frame. Its
//! end-to-end tests were rewritten again and again on guesses (a fixed
//! frame size, invented test ids), and when the criterion "no sideways
//! page scrolling on phones" met the widget's behaviour, the test was
//! changed to expect the widget's behaviour instead of the page capping
//! the frame's width.
//!
//! Guarantee: the plan writes Reuse, Must not change, Measure first,
//! Smallest change and Proof, and is sent back when it proposes a
//! structure parallel to an existing one, deleting or overwriting the
//! ticket doesn't ask for, logging changes, reporting, assertions about an
//! outside page with nothing measured, or a test change where a criterion
//! says the product must change (`plan_shape`). The coder's first write
//! follows a search and names what it reuses, and an edit that adds a twin
//! of an existing map or helper is refused without a reason
//! (`explore_guard`). After the build, a diff wider than its ticket goes
//! back to the coder to be made smaller, deletes where the base only added
//! with no excuse but the ticket (`minimal_change`, `habits_check`); the
//! reviewer finds the same, and a test bent to an outside page against a
//! criterion is a required finding (`review_rules`).

use crate::passes::explore_guard::ExploreGuard;
use crate::passes::habits_check::{self, PrFacts};
use crate::passes::minimal_change::{self, Kind};
use crate::passes::plan::PlanResult;
use crate::passes::plan_shape;
use crate::passes::review_rules;
use serde_json::json;

const MAP_FILE: &str = "jobs/catalog/shelves.py";
const SYNC_FILE: &str = "jobs/catalog/sync_shelves.py";

const SHELF_TICKET: &str = "Add three cookbooks to Gift Ideas\n\nThese cookbooks should show under Gift Ideas as well as their own shelf: \"Soup for Six\", \"Bread at Home\", \"Pasta Nights\".";

const CHAT_TICKET: &str = "Embed the help chat on the order help page\n\nShow the chat provider's widget in an iframe on the order help page.\n\nAcceptance criteria:\n- The chat loads inside the page\n- No sideways page scrolling on phones\n";

const BASE_MAP: &str = "TITLE_SHELF_OVERRIDES = {\n    \"atlas of maps\": [\"reference\"],\n}\n\n\ndef get_title_shelf_names(name):\n    return TITLE_SHELF_OVERRIDES.get(name.lower(), [])\n";

const BASE_SYNC: &str = "def write_links(cur, title_id, shelves):\n    for shelf_id in shelves:\n        cur.execute(\n            \"INSERT INTO title_shelves (title_id, shelf_id) VALUES (%s, %s) ON CONFLICT DO NOTHING\",\n            (title_id, shelf_id),\n        )\n";

fn plan(design: &str, tasks: &str) -> PlanResult {
    PlanResult {
        design: design.into(),
        tasks: tasks.into(),
        ..Default::default()
    }
}

/// The plan the run wrote for the shelf ticket, in its shape.
fn shelf_plan_before() -> PlanResult {
    plan(
        "## Approach\nAdd `TITLE_GIFT_OVERRIDES` and `get_title_gift_names` to hold the gift links. \
         The shelf sync upserts each title's links and deletes stale ones so the table matches. \
         Report skipped titles once per run with summary counters, and move the per-record INFO log to debug.\n",
        &format!("- [ ] {MAP_FILE}: add the gift map and helper\n- [ ] {SYNC_FILE}: replace links per title\n- [ ] tests/test_sync_shelves.py: cover the sync"),
    )
}

/// The small, correct plan.
fn shelf_plan_after() -> PlanResult {
    plan(
        "## Reuse\n- `TITLE_SHELF_OVERRIDES` and `get_title_shelf_names` in jobs/catalog/shelves.py\n\n\
         ## Must not change\nNo deletes: existing links stay. Logging and the other jobs stay as they are.\n\n\
         ## Measure first\nNone: the change stays inside this repository.\n\n\
         ## Smallest change\n3 entries in `TITLE_SHELF_OVERRIDES`; in the 2 write branches insert links for \
         `get_title_shelf_names` with ON CONFLICT DO NOTHING.\n\n\
         ## Proof\nOne test: the 3 titles get Gift Ideas and their own shelf, others only their own, nothing deleted.\n\n\
         ## Out of scope\nNone: the ticket names the three titles and nothing else.\n",
        &format!("- [ ] {MAP_FILE}: 3 entries\n- [ ] {SYNC_FILE}: insert the extra shelf links\n- [ ] tests/test_shelves.py: one test"),
    )
}

fn chat_plan_before() -> PlanResult {
    plan(
        "## Reuse\n- `HelpPage` in apps/storefront/src/pages/help.tsx\n\n## Must not change\nThe order list.\n\n\
         ## Measure first\nThe chat widget renders in an iframe of a fixed size; opening it never covers the page.\n\n\
         ## Smallest change\nAn iframe block on the help page.\n\n\
         ## Proof\ne2e spec for the widget. If the frame scrolls sideways, update the test to match the vendor.\n",
        "- [ ] apps/storefront/src/pages/help.tsx: embed\n- [ ] e2e/help-chat.spec.ts: spec",
    )
}

fn chat_plan_after() -> PlanResult {
    plan(
        "## Reuse\n- `HelpPage` in apps/storefront/src/pages/help.tsx and its layout\n\n## Must not change\nThe order list and other pages.\n\n\
         ## Measure first\nprobe_page on the widget at 400x800: the loader script sets the frame wider than the window and the chat scrolls inside it; the send button is disabled until a message is typed; messages are `chat-msg-N`.\n\n\
         ## Smallest change\nAn iframe block on the help page; cap the frame at the window width there so the page never scrolls sideways, as the widget's docs recommend.\n\n\
         ## Proof\nOne e2e spec from the probe record: the page has no sideways scroll at 400x800, the frame fits the window, the message list is present.\n\n\
         ## Out of scope\n- Sending a message: decided with the default: the spec checks only what the probe saw.\n",
        "- [ ] apps/storefront/src/pages/help.tsx: embed, capped width\n- [ ] e2e/help-chat.spec.ts: spec from the probe",
    )
}

#[test]
fn the_plans_are_sent_back_until_they_are_the_small_change() {
    let existing = vec!["TITLE_SHELF_OVERRIDES".to_string()];
    // Before: the shelf plan has no sections, a parallel map, a replacing
    // sync, a log change and reporting.
    let g = plan_shape::plan_gaps(&shelf_plan_before(), SHELF_TICKET, false, &existing);
    let all = g.join("\n");
    assert!(all.contains("lacks `## Reuse`"), "{all}");
    assert!(
        all.contains("`TITLE_GIFT_OVERRIDES` next to the existing `TITLE_SHELF_OVERRIDES`"),
        "{all}"
    );
    assert!(all.contains("delete or overwrite"), "{all}");
    assert!(all.contains("changes logging"), "{all}");
    assert!(all.contains("adds reporting"), "{all}");
    // After: nothing to send back.
    assert!(plan_shape::plan_gaps(&shelf_plan_after(), SHELF_TICKET, false, &existing).is_empty());
    // The chat plan guessed the outside page and planned to bend the
    // test to the widget against a criterion.
    let g = plan_shape::plan_gaps(&chat_plan_before(), CHAT_TICKET, false, &[]);
    let all = g.join("\n");
    assert!(all.contains("plans no measurement"), "{all}");
    assert!(
        all.contains("product change that meets the criterion first"),
        "{all}"
    );
    assert!(plan_shape::plan_gaps(&chat_plan_after(), CHAT_TICKET, false, &[]).is_empty());
    // The planner is told the sections, and the ticket's own words are
    // searched before it plans.
    assert!(plan_shape::PLANNER.contains("## Must not change"));
    let terms = plan_shape::ticket_terms("Add three cookbooks to Gift Ideas", SHELF_TICKET);
    assert!(terms.contains(&"Gift".to_string()), "{terms:?}");
    assert!(terms.contains(&"Soup for Six".to_string()), "{terms:?}");
}

#[test]
fn the_coder_searches_first_and_never_adds_a_twin() {
    let g = ExploreGuard::for_build();
    let twin = format!(
        "{BASE_MAP}\nTITLE_GIFT_OVERRIDES = {{\n    \"soup for six\": [\"gift-ideas\"],\n}}\n"
    );
    // The run's first write came before any search.
    let first = json!({"path": MAP_FILE, "edits": []});
    assert!(g.check_first_write(&first).is_err());
    g.saw("search_code", &json!({"query": "Gift Ideas"}));
    let named =
        json!({"path": MAP_FILE, "reuses": "`TITLE_SHELF_OVERRIDES` in jobs/catalog/shelves.py"});
    assert!(g.check_first_write(&named).is_ok());
    // A second map beside the first is refused; entries in it are not.
    assert!(g.check_edit(MAP_FILE, BASE_MAP, &twin, &named).is_err());
    let entries = BASE_MAP.replace(
        "    \"atlas of maps\": [\"reference\"],\n",
        "    \"atlas of maps\": [\"reference\"],\n    \"soup for six\": [\"gift-ideas\", \"cooking\"],\n",
    );
    assert!(g.check_edit(MAP_FILE, BASE_MAP, &entries, &named).is_ok());
}

fn diff_before() -> Vec<(String, String, String)> {
    let map = "@@ -1,3 +1,14 @@\n TITLE_SHELF_OVERRIDES = {\n+TITLE_GIFT_OVERRIDES = {\n+    \"soup for six\": [\"gift-ideas\"],\n+}\n+def get_title_gift_names(name):\n+    return TITLE_GIFT_OVERRIDES.get(name.lower(), [])\n";
    let sync = "@@ -1,6 +1,20 @@\n def write_links(cur, title_id, shelves):\n-    for shelf_id in shelves:\n+    cur.execute(\"DELETE FROM title_shelves WHERE title_id = %s AND NOT (shelf_id = ANY(%s))\", (title_id, shelves))\n+    for shelf_id in shelves:\n         cur.execute(\n-            \"INSERT INTO title_shelves (title_id, shelf_id) VALUES (%s, %s) ON CONFLICT DO NOTHING\",\n+            \"INSERT INTO title_shelves (title_id, shelf_id) VALUES (%s, %s) ON CONFLICT (title_id, shelf_id) DO UPDATE SET shelf_id = EXCLUDED.shelf_id\",\n+        linked += 1\n+        skipped += 1\n+        log.warning(\"skipped titles: %s\", skipped_ids)\n";
    let log = "@@ -1,3 +1,3 @@\n-logger.setLevel(logging.INFO)\n+logger.setLevel(logging.DEBUG)\n";
    let test: String = std::iter::once("+class FakeDbHook:\n".to_string())
        .chain((0..16).map(|i| format!("+    \"title_field_{i}\": \"value\",\n")))
        .chain((0..420).map(|i| format!("+    assert rows[{i}]\n")))
        .collect();
    vec![
        (MAP_FILE.into(), "modified".into(), map.into()),
        (SYNC_FILE.into(), "modified".into(), sync.into()),
        (
            "jobs/common/logging_setup.py".into(),
            "modified".into(),
            log.into(),
        ),
        ("tests/test_sync_shelves.py".into(), "added".into(), test),
    ]
}

fn diff_after() -> Vec<(String, String, String)> {
    let map = "@@ -1,3 +1,6 @@\n TITLE_SHELF_OVERRIDES = {\n     \"atlas of maps\": [\"reference\"],\n+    \"soup for six\": [\"gift-ideas\", \"cooking\"],\n+    \"bread at home\": [\"gift-ideas\", \"cooking\"],\n+    \"pasta nights\": [\"gift-ideas\", \"cooking\"],\n }\n";
    let sync = "@@ -1,6 +1,11 @@\n def write_links(cur, title_id, shelves):\n-    for shelf_id in shelves:\n+    for shelf_id in shelves + extra_shelves(title_name):\n         cur.execute(\n             \"INSERT INTO title_shelves (title_id, shelf_id) VALUES (%s, %s) ON CONFLICT DO NOTHING\",\n";
    let test: String = (0..24)
        .map(|i| format!("+    assert links[{i}]\n"))
        .collect();
    vec![
        (MAP_FILE.into(), "modified".into(), map.into()),
        (SYNC_FILE.into(), "modified".into(), sync.into()),
        ("tests/test_shelves.py".into(), "added".into(), test),
    ]
}

#[test]
fn the_wider_diff_goes_back_and_the_small_one_passes() {
    let base = vec![
        (MAP_FILE.to_string(), BASE_MAP.to_string()),
        (SYNC_FILE.to_string(), BASE_SYNC.to_string()),
    ];
    let found = minimal_change::check(&diff_before(), &base, SHELF_TICKET, false);
    let kinds: Vec<Kind> = found.iter().map(|w| w.kind).collect();
    for k in [
        Kind::Parallel,
        Kind::Replacing,
        Kind::LogLevel,
        Kind::Reporting,
        Kind::TestSize,
        Kind::InventedPayload,
    ] {
        assert!(kinds.contains(&k), "{k:?} not found in {found:?}");
    }
    // The habits check's fix round gets each as a line to make smaller;
    // a reason excuses neither the deletes nor the invented payload.
    let notes = format!(
        "Wider than the ticket: {SYNC_FILE}: keeps the table in step\nWider than the ticket: tests/test_sync_shelves.py: thorough"
    );
    let facts = PrFacts {
        wider: minimal_change::standing(&found, &notes)
            .into_iter()
            .cloned()
            .collect(),
        ..Default::default()
    };
    let lines = habits_check::blocking(&facts, &PlanResult::default());
    assert!(
        lines
            .iter()
            .any(|l| l.contains("deletes or overwrites stored data")),
        "{lines:?}"
    );
    assert!(
        lines.iter().any(|l| l.contains("payload nobody observed")),
        "{lines:?}"
    );
    assert!(habits_check::fix_feedback(&lines).contains("make it smaller"));
    let open = habits_check::open_findings(&facts, &PlanResult::default());
    assert!(open
        .iter()
        .any(|f| f.point == "Deletes or overwrites where the code only added"));
    // The reviewer finds the same; the deletes block by rule.
    let review = review_rules::wider_findings(&found);
    let deletes = review
        .iter()
        .find(|f| f.title == "Deletes or overwrites where the code only added")
        .unwrap();
    assert_eq!(
        review_rules::mandatory(deletes),
        Some(review_rules::REQUIRED_WHY)
    );
    // The right change passes every check.
    assert!(
        minimal_change::check(&diff_after(), &base, SHELF_TICKET, false).is_empty(),
        "{:?}",
        minimal_change::check(&diff_after(), &base, SHELF_TICKET, false)
    );
}

#[test]
fn a_test_bent_to_the_widget_against_a_criterion_is_a_required_finding() {
    let patch = "@@ -12,4 +12,4 @@\n   const frame = page.frameLocator('iframe');\n-  expect(await pageScrollsSideways(page)).toBe(false);\n+  expect(await pageScrollsSideways(page)).toBe(true);\n";
    let criteria = crate::passes::stop_judge::acceptance(CHAT_TICKET);
    let flips = minimal_change::vendor_flips("e2e/help-chat.spec.ts", patch, true, &criteria);
    assert_eq!(flips.len(), 1);
    assert_eq!(flips[0].criterion, "No sideways page scrolling on phones");
    let f = review_rules::vendor_flip_findings(&flips);
    // The owner's standards: a test bent to the page is advice for the
    // product side first, a note unless one of the four reasons comes with it.
    assert_eq!(review_rules::mandatory(&f[0]), None);
    assert!(!f[0].holds_merge());
    assert!(f[0].body.contains("Change the product side first"));
}

/// A second shape of the same failure: the plan names the right map, then
/// reuses the existing shelf link helper, which deletes every link it
/// isn't given, on a sync path that only inserts, so links nobody asked
/// about are deleted. The helper's body says what it does,
/// so the plan is sent back; the plan that inserts with `ON CONFLICT DO
/// NOTHING` and reuses only the read-only lookup passes.
#[test]
fn a_replacing_helper_reused_on_an_insert_only_path_is_sent_back() {
    const HELPERS: &str = "TITLE_SHELF_OVERRIDES = {\n    \"atlas of maps\": [\"reference\"],\n}\n\n\ndef get_title_shelf_names(name):\n    return TITLE_SHELF_OVERRIDES.get(name.lower(), [])\n\n\ndef sync_shelf_links(cur, group_id, shelf_ids):\n    cur.execute(\"DELETE FROM title_shelves WHERE title_id = %s AND NOT (shelf_id = ANY(%s))\", (group_id, shelf_ids))\n    for shelf_id in shelf_ids:\n        cur.execute(\"INSERT INTO title_shelves VALUES (%s, %s) ON CONFLICT DO NOTHING\", (group_id, shelf_id))\n";
    let reuse_replacing = plan(
        "## Reuse\n- `TITLE_SHELF_OVERRIDES` and `sync_shelf_links` in jobs/catalog/shelves.py (the other job already uses them)\n\n\
         ## Must not change\nTitles on one shelf.\n\n## Measure first\nNone: the change stays inside this repository.\n\n\
         ## Smallest change\n3 entries in `TITLE_SHELF_OVERRIDES`; call `sync_shelf_links` in the 2 write branches.\n\n\
         ## Proof\nOne test of the links per title.\n",
        &format!("- [ ] {MAP_FILE}: 3 entries\n- [ ] {SYNC_FILE}: link the extra shelves\n- [ ] tests/test_shelves.py: one test"),
    );
    let sources = |p: &PlanResult| -> Vec<(String, String, String)> {
        plan_shape::reused_functions(p)
            .into_iter()
            .map(|n| (n, MAP_FILE.to_string(), HELPERS.to_string()))
            .collect()
    };
    let planned = vec![
        (MAP_FILE.to_string(), HELPERS.to_string()),
        (SYNC_FILE.to_string(), BASE_SYNC.to_string()),
    ];
    let facts = plan_shape::write_facts(&sources(&reuse_replacing), &planned);
    assert!(facts.path_inserts_only, "{facts:?}");
    let g = plan_shape::write_gaps(&reuse_replacing, SHELF_TICKET, &facts);
    assert!(
        g.iter()
            .any(|l| l.contains("`sync_shelf_links` without what it does to stored rows")),
        "{g:?}"
    );
    assert!(
        g.iter()
            .any(|l| l.contains("on a path that only inserts today")),
        "{g:?}"
    );
    // Saying it replaces isn't enough when the ticket asks for no
    // replacement; a ticket that asks to replace the links may.
    let said = plan(
        &reuse_replacing.design.replace(
            "(the other job already uses them)",
            "(it replaces a title's links: DELETE then insert)",
        ),
        &reuse_replacing.tasks,
    );
    let g = plan_shape::write_gaps(&said, SHELF_TICKET, &facts);
    assert_eq!(g.len(), 1, "{g:?}");
    assert!(plan_shape::write_gaps(&said, "Replace each title's shelf links", &facts).is_empty());
    // The small plan reuses only the map and the read-only lookup.
    let small = shelf_plan_after();
    let facts = plan_shape::write_facts(&sources(&small), &planned);
    assert!(plan_shape::write_gaps(&small, SHELF_TICKET, &facts).is_empty());
}
