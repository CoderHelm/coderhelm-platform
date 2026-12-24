//! xa. A pull request added a settings control to a dashboard, with types,
//! docs and a new end-to-end test in a spec that already mocked the app's
//! API. The review requested changes for two reasons, both wrong. Three
//! "Test ids `<host>` doesn't have" blockers sat on lines the base branch
//! already had: links inside the spec's mocked JSON, not pages the spec
//! drives. And "the verification run failed" because one command ran at the
//! repository root, where the manifest has no type-check script (`Missing
//! script: "typecheck"`); the script lives in the dashboard's own package.
//! Both mistakes were fixed in the reviewer soon after. A later push only
//! merged the base branch in, so the request for changes was carried to the
//! new head with "what it asks for is still to do": the carry never asked
//! whether the reviewer that wrote it had been fixed since.
//!
//! Guarantees: a finding holds the merge only on a line the pull request
//! adds or changes (`review_policy::anchor_on_the_change`); one anchored on
//! a line it keeps, or in a file it doesn't touch, is a note, a required
//! rule's included. The probe gate holds only what the change writes
//! (`review_probe::of_the_change`): the line that opens the outside page,
//! or the selectors on lines it adds. Verification runs in the package that
//! owns each changed file, prose starts nothing, and a missing script is
//! never the change's failure. Every review is stamped with the reviewer
//! build that wrote it (`review_build`, a hash of the reviewer's sources
//! made at build time by `review_stamp`); a carry has the build of the full
//! review behind it. A verdict from an other build is never carried, never
//! returned as already reviewed, and never held against a new review of the
//! same commit; a standing request for changes from an other build is
//! reviewed again by the sweep after the deploy, with nobody asking.

use std::collections::HashMap;

use common::e2e::probe;

use crate::passes::review_agent::{decide_verdict, Finding};
use crate::passes::review_build::{self, REVIEWER_BUILD};
use crate::passes::review_fingerprint::Changed;
use crate::passes::review_policy::{self, Start};
use crate::passes::review_pr::carry_origin;
use crate::passes::review_probe;
use crate::passes::review_rules;
use crate::passes::review_sweep::{self, ReviewRecord};
use crate::passes::review_verify::{judge, plan, prose, Outcome, STEP_MARK};

const SPEC: &str = "console/e2e/settings.spec.ts";

/// The spec on the base branch: the app's API is mocked, and the mocked
/// config holds links to a code host and two chat webhooks.
const SPEC_BEFORE: &str = r#"import { test, expect } from "@playwright/test";

const CONFIG = {
  repos: [{ url: "https://code-host.test/acme/shop" }],
  alerts: [
    { kind: "chat", hook: "https://hooks.chat-one.test/T000/B000" },
    { kind: "team", hook: "https://acme.team-chat.test/hook/1" },
  ],
};

test.beforeEach(async ({ page }) => {
  await page.route("**/api/settings", (r) => r.fulfill({ json: CONFIG }));
});

test("lists the alert targets", async ({ page }) => {
  await page.goto("/settings");
  await expect(page.getByTestId("alert-row")).toHaveCount(2);
});
"#;

/// What the pull request adds at the end of the spec.
const SPEC_ADDED: &str = r#"
test("switches when reviews run", async ({ page }) => {
  await page.goto("/settings");
  await page.getByTestId("trigger-every").click();
  await expect(page.getByTestId("trigger-help")).toContainText("every");
});
"#;

/// A spec on the base branch that opens a vendor's widget and selects on it.
const VENDOR_BEFORE: &str = r#"import { test, expect } from "@playwright/test";

test("shows the reviews widget", async ({ page }) => {
  await page.goto("https://widgets.review-vendor.test/store/7");
  await expect(page.getByTestId("stars")).toBeVisible();
});
"#;

fn s(v: &[&str]) -> Vec<String> {
    v.iter().map(|x| x.to_string()).collect()
}

/// (path, text at the head, added lines), as the review's probe step reads
/// a changed spec.
fn changed(path: &str, before: &str, added: &str) -> (String, String, String) {
    (path.into(), format!("{before}{added}"), added.into())
}

#[test]
fn mocked_links_and_kept_lines_never_hold_and_the_change_still_does() {
    let own = s(&["console.acme.test"]);
    // The incident's spec: links in mocked data are no page the spec drives.
    let files = [changed(SPEC, SPEC_BEFORE, SPEC_ADDED)];
    assert!(probe::unprobed(&files, &[], &own).is_empty());

    // A spec that opens an outside page on a line the base already had,
    // with its selectors there too: the pull request adds an assertion that
    // selects nothing. The gate reads the whole file and finds the gap; it
    // is not this change's.
    let added = "\ntest(\"loads\", async ({ page }) => {\n  await page.goto(\"/\");\n});\n";
    let files = [changed("console/e2e/widget.spec.ts", VENDOR_BEFORE, added)];
    let gaps = probe::unprobed(&files, &[], &own);
    assert_eq!(gaps.len(), 1, "{gaps:?}");
    assert!(review_probe::of_the_change(gaps, &files).is_empty());

    // The change adds a selector on that page: only that one is its to prove.
    let added = "  await page.getByTestId(\"reviews-count\").click();\n";
    let files = [changed("console/e2e/widget.spec.ts", VENDOR_BEFORE, added)];
    let gaps = review_probe::of_the_change(probe::unprobed(&files, &[], &own), &files);
    assert_eq!(gaps.len(), 1);
    assert_eq!(gaps[0].missing, ["reviews-count"]);
    let mut f = review_rules::probe_findings(&gaps);
    // A selector no probe observed is a note; with an input that fails it
    // holds (the owner's standards), and holds only for the change's line.
    assert!(!f[0].holds_merge());
    f[0].failing_input =
        Some("the spec clicks a test id the page doesn't have and times out".into());
    assert!(f[0].holds_merge());

    // The change opens the outside page itself: every selector it uses there.
    let opened = "  await page.goto(\"https://widgets.review-vendor.test/store/9\");\n  await expect(page.getByTestId(\"stars\")).toBeVisible();\n";
    let files = [changed("console/e2e/vendor.spec.ts", "", opened)];
    let gaps = review_probe::of_the_change(probe::unprobed(&files, &[], &own), &files);
    assert_eq!(gaps.len(), 1);
    assert_eq!(gaps[0].missing, ["stars"]);
}

/// A compare whose spec patch adds lines 18 to 23 under three context lines.
fn compare() -> serde_json::Value {
    let mut patch = String::from("@@ -14,3 +14,9 @@ test(\"lists\", async ({ page }) => {\n");
    patch.push_str(" a\n b\n c\n");
    for l in SPEC_ADDED.lines().skip(1) {
        patch.push_str(&format!("+{l}\n"));
    }
    serde_json::json!({ "files": [
        { "filename": SPEC, "patch": patch },
        { "filename": "console/src/lib/api.ts", "patch": "@@ -1,1 +1,2 @@\n a\n+export type Trigger = \"label\" | \"every\";\n" },
    ]})
}

fn required_at(file: &str, line: u64) -> Finding {
    let gap = probe::Unprobed {
        path: file.into(),
        origin: "widgets.review-vendor.test".into(),
        missing: s(&["stars"]),
        opened: "await page.goto(\"https://widgets.review-vendor.test/store/7\");".into(),
    };
    let mut f = review_rules::probe_findings(&[gap]).remove(0);
    f.line = line;
    f.failing_input =
        Some("the spec waits on a test id the page doesn't have and times out".into());
    f
}

#[test]
fn a_blocker_holds_only_on_a_line_the_pull_request_adds_or_changes() {
    let changed = review_policy::changed_lines(&compare());
    let mut findings = vec![
        // On a line the change keeps (the mocked config, line 4).
        required_at(SPEC, 4),
        // In a file the change doesn't touch.
        required_at("console/e2e/other.spec.ts", 9),
        // On a line it adds.
        required_at(SPEC, 20),
        // Of the whole changed file.
        required_at(SPEC, 0),
        // Of the whole pull request.
        required_at("", 0),
    ];
    assert!(findings.iter().all(Finding::holds_merge));
    assert_eq!(
        review_policy::anchor_on_the_change(&mut findings, &changed),
        2
    );
    let holds: Vec<bool> = findings.iter().map(Finding::holds_merge).collect();
    assert_eq!(holds, [false, false, true, true, true]);
    for f in &findings[..2] {
        assert_eq!(review_rules::mandatory(f), None);
        assert!(f.body.contains(review_policy::OFF_CHANGE_NOTE));
    }
    // With only the kept-line findings, the pull request is approved.
    let mut kept = vec![required_at(SPEC, 4), required_at(SPEC, 2)];
    review_policy::anchor_on_the_change(&mut kept, &changed);
    assert_eq!(decide_verdict(&kept, 0, &[], false), "APPROVE");
    // A compare whose file list may be cut short changes nothing either: a
    // changed file past the cap would read as untouched.
    assert_eq!(review_policy::pr_changed_lines(&compare()), changed);
    let files: Vec<serde_json::Value> = (0..review_policy::COMPARE_FILE_CAP)
        .map(|i| serde_json::json!({ "filename": format!("console/src/gen/f{i}.ts"), "patch": "@@ -1,1 +1,2 @@\n a\n+b\n" }))
        .collect();
    let capped = review_policy::pr_changed_lines(&serde_json::json!({ "files": files }));
    assert!(capped.is_empty());
    let mut f = vec![required_at("console/src/past-the-cap.ts", 7)];
    assert_eq!(review_policy::anchor_on_the_change(&mut f, &capped), 0);
    assert!(f[0].holds_merge());
    // A diff that couldn't be read changes nothing.
    let mut f = vec![required_at(SPEC, 4)];
    assert_eq!(
        review_policy::anchor_on_the_change(&mut f, &HashMap::new()),
        0
    );
    assert!(f[0].holds_merge());
}

const ROOT_PKG: &str = r#"{"name":"acme","private":true,"scripts":{"dev":"next dev","build":"next build","lint":"eslint .","test:e2e":"playwright test"}}"#;
const CONSOLE_PKG: &str = r#"{"name":"console","scripts":{"build":"next build","typecheck":"tsc --noEmit","test:e2e":"playwright test"},"devDependencies":{"@playwright/test":"1.0.0","typescript":"5.0.0"}}"#;
const SITE_PKG: &str = r#"{"name":"site","scripts":{"build":"next build"}}"#;

#[test]
fn verification_runs_in_each_owning_package_and_a_missing_script_never_fails() {
    let tree = s(&[
        "package.json",
        "package-lock.json",
        "tsconfig.json",
        "README.md",
        "console/package.json",
        "console/package-lock.json",
        "console/tsconfig.json",
        "console/playwright.config.ts",
        "console/src/app/settings/page.tsx",
        "console/src/lib/api.ts",
        SPEC,
        "site/package.json",
        "site/package-lock.json",
        "site/content/guide.mdx",
    ]);
    let texts: HashMap<String, String> = [
        ("package.json", ROOT_PKG),
        ("console/package.json", CONSOLE_PKG),
        ("site/package.json", SITE_PKG),
    ]
    .iter()
    .map(|(p, t)| (p.to_string(), t.to_string()))
    .collect();
    let read = |p: &str| texts.get(p).cloned();
    let changed_files = s(&[
        "README.md",
        SPEC,
        "console/src/app/settings/page.tsx",
        "console/src/lib/api.ts",
    ]);
    let p = plan(&tree, &changed_files, &[], &read);
    let cmds: Vec<&str> = p.steps.iter().map(|x| x.cmd.as_str()).collect();
    assert_eq!(
        cmds,
        [
            "cd 'console' && npm ci --no-audit --no-fund --workspaces=false",
            "cd 'console' && npm run typecheck",
        ],
        "the console's own install and type-check, nothing at the root"
    );
    // The readme starts nothing at the root, and the spec is CI's.
    assert!(!cmds.iter().any(|c| c.starts_with("cd '.'")));
    assert!(p.left_out.iter().any(|l| l.contains(SPEC)));

    // Prose starts nothing; a file a build reads is never taken for prose.
    for p in [
        "README.md",
        "docs/guide.mdx.md",
        "LICENSE",
        "CHANGELOG.txt",
        "notes/adr.rst",
    ] {
        assert!(prose(p), "{p}");
    }
    for p in [
        "requirements.txt",
        "api/requirements-dev.txt",
        "api/constraints.txt",
        "CMakeLists.txt",
        "site/content/guide.mdx",
    ] {
        assert!(!prose(p), "{p}");
    }

    // A step that stops on a missing script is CoderHelm's, never a hold.
    let out = format!(
        "--- verify step 2 output ---\nnpm error Missing script: \"typecheck\"\n{STEP_MARK} 1 0\n{STEP_MARK} 2 1\n"
    );
    let v = judge(&p, &changed_files, &out);
    assert_eq!(v.outcome, Outcome::Incomplete);
    assert!(!v.blocks());
}

fn rec(head: &str, verdict: &str, posted_as: &str, at: &str, build: &str) -> ReviewRecord {
    ReviewRecord {
        verdict: verdict.into(),
        posted_as: posted_as.into(),
        head_sha: head.into(),
        created_at: at.into(),
        body: "Changes requested: three required items.".into(),
        posted_body: "Changes requested: three required items.".into(),
        holding: s(&["Test ids `code-host.test` doesn't have"]),
        reviewer_build: build.into(),
        ..Default::default()
    }
}

const FULL: &str = "1111111aaaaaaa";
const MERGED: &str = "2222222bbbbbbb";

/// The stored records of the incident's shape, newest first: a full
/// request for changes by an other build, then its carry to a head that
/// only merged the base branch in.
fn incident_records() -> Vec<ReviewRecord> {
    let mut carry = rec(
        MERGED,
        "REQUEST_CHANGES",
        "COMMENT",
        "2026-03-04T15:08:50Z",
        "",
    );
    carry.body = format!("<!-- coderhelm:carries {FULL} -->\nChanges requested on `2222222`.");
    carry.posted_body = carry.body.clone();
    vec![
        carry,
        rec(
            FULL,
            "REQUEST_CHANGES",
            "REQUEST_CHANGES",
            "2026-03-02T23:06:52Z",
            "",
        ),
    ]
}

#[test]
fn a_verdict_another_build_wrote_is_reviewed_again_never_carried() {
    let records = incident_records();
    // The carry rests on the full review and has its build, not a newer one.
    let origin = carry_origin(&records, MERGED).expect("origin");
    assert_eq!(origin.sha, FULL);
    assert!(review_build::other_build(&origin.build));
    assert!(review_build::latest_other_build(&records));
    assert_eq!(review_build::carried_build(&origin.build), "");

    // A push or label event on the same head returns the standing verdict:
    // a deploy never pays for a second review of a reviewed commit (a
    // person's ask does review it).
    assert!(matches!(
        review_policy::start("push", MERGED, &records),
        Start::ReturnExisting { .. }
    ));
    assert_eq!(
        review_policy::start("rerequest", MERGED, &records),
        Start::Review
    );
    // The old verdict isn't held against the new review of that commit.
    let mut none: Vec<Finding> = Vec::new();
    let stable = review_policy::stabilize(
        Some(&records[0]),
        "APPROVE",
        &mut none,
        &[Changed::Reviewer],
        "",
        false,
    );
    assert_eq!(stable.verdict, "APPROVE");
    assert!(!stable.held);

    // A review by this build stands as before.
    let mut fresh = records.clone();
    fresh.insert(
        0,
        rec(
            MERGED,
            "APPROVE",
            "APPROVE",
            "2026-03-05T09:00:00Z",
            REVIEWER_BUILD,
        ),
    );
    assert!(!review_build::latest_other_build(&fresh));
    assert!(matches!(
        review_policy::start("push", MERGED, &fresh),
        Start::ReturnExisting { .. }
    ));
    let origin = carry_origin(&fresh, MERGED).expect("origin");
    assert!(!review_build::other_build(&origin.build));
}

#[test]
fn the_sweep_never_reviews_another_builds_held_merge_after_a_deploy() {
    let now: chrono::DateTime<chrono::Utc> = "2026-03-05T12:00:00Z".parse().unwrap();
    let records = incident_records();
    // Nothing failed: it is the build that makes it due, at once.
    assert_eq!(review_sweep::stuck(&records, None, MERGED, now), None);
    assert_eq!(review_sweep::again(&records, None, MERGED, now, true), None);
    let claim =
        review_sweep::sweep_claim("acme/console", 42, MERGED, review_sweep::OLDER_BUILD, "");
    assert!(
        claim.ends_with(&format!("#build{REVIEWER_BUILD}")),
        "{claim}"
    );
    // Once this build has reviewed it, the sweep leaves it alone.
    let mut fresh = records.clone();
    fresh.insert(
        0,
        rec(
            MERGED,
            "REQUEST_CHANGES",
            "REQUEST_CHANGES",
            "2026-03-05T12:20:00Z",
            REVIEWER_BUILD,
        ),
    );
    assert_eq!(review_sweep::again(&fresh, None, MERGED, now, true), None);
    // An approval by an other build holds nothing: not swept.
    // A few per team per sweep; a review that didn't finish is never held back.
    assert!((0..review_sweep::STALE_PER_TEAM)
        .all(|n| review_sweep::may_send(review_sweep::OLDER_BUILD, n)));
    assert!(!review_sweep::may_send(
        review_sweep::OLDER_BUILD,
        review_sweep::STALE_PER_TEAM
    ));
    assert!(review_sweep::may_send(
        "the standing review is one that didn't finish",
        99
    ));
    let approved = vec![rec(FULL, "APPROVE", "APPROVE", "2026-03-02T23:06:52Z", "")];
    assert_eq!(review_sweep::again(&approved, None, FULL, now, true), None);
}

#[test]
fn the_pipeline_calls_each_rule_where_it_decides() {
    let review = include_str!("../review_pr.rs");
    assert!(
        review.contains("review_policy::anchor_on_the_change(")
            && review.contains("review_policy::pr_changed_lines(&compare)")
    );
    assert!(review.contains("review_probe::of_the_change("));
    assert!(review.contains("review_build::latest_other_build(&records)"));
    assert!(review.contains("review_build::other_build(&o.build)"));
    assert!(review.contains("Changed::Reviewer"));
    assert!(review.contains("super::review_build::carried_build(&carry.origin.build)"));
    let sweep = include_str!("../review_sweep.rs");
    assert!(sweep.contains("again(&records, note.as_ref(), head, now, room)"));
    assert!(sweep.contains("msg.full_review = true"));
    assert!(sweep.contains("if !may_send(why, *stale_sent)"));
    // The stamp is made at build time from the reviewer's sources.
    assert!(include_str!("../../../build.rs").contains("review_stamp::stamp_of(&root)"));
}
