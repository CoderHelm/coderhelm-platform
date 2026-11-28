//! wg. The reviewer's checks that run with no model held pull requests on
//! generic findings. "No end-to-end spec for a change a person sees" held
//! CMS studio schema changes the end-to-end suite had no way to open, round
//! after round, against people's rebuttals. "A test out of proportion to
//! the change" held even more, and once pushed back on the very spec that
//! later caught a regression after merge. The model's own findings that
//! blocked with evidence held up: people acted on them. And the reviewer
//! missed what people then corrected by hand: it approved, twice at high
//! risk, a change whose flag limited the ticket's behaviour to one case
//! while the acceptance line said every case, and approved others that
//! built another variant or wrote by hand a file the repository's
//! generator writes.
//!
//! Guarantees: a check with no model holds the merge only with evidence
//! that applies to this change. The end-to-end spec check blocks only for
//! files the suite can load (`common::preview::e2e_reach`: the package it
//! drives, or one that serves pages) and says what shows it; elsewhere it
//! is advice. The test-size check never holds a test that exercises what
//! the change edits (`minimal_change::exercises_change`); a test of
//! untouched code, or cases that repeat each other, still block. The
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

/// A made-up monorepo: a web app with pages, a CMS studio, and an
/// end-to-end suite of its own at the root.
fn tree() -> Vec<String> {
    s(&[
        "package.json",
        "e2e/playwright.config.ts",
        "e2e/tests/home.spec.ts",
        "apps/web/package.json",
        "apps/web/src/app/events/page.tsx",
        "apps/web/src/components/EventTabs.tsx",
        "apps/studio/package.json",
        "apps/studio/sanity.config.ts",
        "apps/studio/schemas/faqBlock.ts",
    ])
}

const TABS: &str = "@@ -12,6 +12,9 @@ export function EventTabs({tabs}: Props) {\n   const [active, setActive] = useState(tabs[0]?.slug)\n+  useEffect(() => {\n+    setActive(new URLSearchParams(window.location.search).get('tab') ?? active)\n+  }, [tabs])\n   return (\n";

fn spec(about: &str, route: &str) -> String {
    let mut p = format!(
        "@@ -0,0 +1,240 @@\n+import {{test, expect}} from '@playwright/test'\n+test('{about}', async ({{page}}) => {{\n+  await page.goto('{route}')\n"
    );
    for i in 0..236 {
        p.push_str(&format!(
            "+  await expect(page.getByTestId('row-{i}')).toHaveAttribute('data-step', 'n{i}')\n"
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
fn a_studio_change_the_suite_cant_load_is_advice_and_a_web_change_still_blocks() {
    let studio = e2e_finding_for(&["apps/studio/schemas/faqBlock.ts"]);
    assert!(!studio.holds_merge(), "{studio:?}");
    assert!(studio.body.contains("serves no page"), "{}", studio.body);
    assert!(studio.required.is_none());

    let web = e2e_finding_for(&["apps/web/src/components/EventTabs.tsx"]);
    assert!(web.holds_merge());
    assert_eq!(
        review_rules::mandatory_label(&web).as_deref(),
        Some("Blocking (required: end-to-end test)")
    );
    assert!(web.body.contains("apps/web/src/app/events/page.tsx"));
}

fn e2e_finding_for(changed: &[&str]) -> Finding {
    review_rules::e2e_finding(&s(changed), &tree()).expect("a finding")
}

#[test]
fn a_spec_of_the_changed_behaviour_is_never_cut_for_its_size() {
    let covering = [
        d("apps/web/src/components/EventTabs.tsx", "modified", TABS),
        d(
            "e2e/tests/site/event-tabs.spec.ts",
            "added",
            &spec("a tab link opens that tab", "/events?tab=parties"),
        ),
    ];
    let f = review_rules::diff_check_findings(&covering, &[], "Open the tab a link names", false);
    let size = f
        .iter()
        .find(|f| f.title == "A test out of proportion to the change")
        .expect("the size is still said");
    assert!(!size.holds_merge(), "{size:?}");
    assert!(size.body.contains("`EventTabs`"), "{}", size.body);
    assert!(!size.body.contains("Cut them"));

    // A test of code the change never edits: the size is evidence.
    let untouched = [
        d("apps/web/src/components/EventTabs.tsx", "modified", TABS),
        d(
            "e2e/tests/billing/export.spec.ts",
            "added",
            &spec("the invoice export downloads", "/billing/export"),
        ),
    ];
    let f = review_rules::diff_check_findings(&untouched, &[], "Open the tab a link names", false);
    assert!(
        holding(&f).contains(&"A test out of proportion to the change"),
        "{f:?}"
    );
}

const DEDUPE: &str = "@@ -10,6 +10,9 @@ export function dedupeEnrolments(rows: Row[], campaign: Campaign) {\n   const seen = new Set<string>()\n+  if (!campaign.perChild) {\n+    return rows.filter((r) => keepFirst(seen, r.accountId))\n+  }\n   return rows.filter((r) => keepFirst(seen, `${r.accountId}:${r.childId}`))\n";

const TICKET: &str = "Dedupe enrolments per child\n\nAcceptance criteria:\n- Per-child dedup applies to every campaign going forward\n- A family with one child still gets exactly one email\n";

#[test]
fn a_flag_that_narrows_an_acceptance_line_blocks_with_the_line_that_shows_it() {
    let criteria = crate::passes::stop_judge::acceptance(TICKET);
    assert_eq!(criteria.len(), 2);
    let diff = [d("src/enrolments/dedupe.ts", "modified", DEDUPE)];
    let read = AcceptanceRead {
        criterion: "Per-child dedup applies to every campaign going forward".into(),
        met: "partly".into(),
        at: "src/enrolments/dedupe.ts:11".into(),
        shows: "if (!campaign.perChild) {".into(),
        why: "The new `perChild` flag keeps every other campaign on per-account dedup".into(),
    };
    let f = review_acceptance::findings(std::slice::from_ref(&read), &criteria, &diff);
    assert_eq!(holding(&f), vec![review_acceptance::UNMET_TITLE]);
    assert_eq!(f[0].line, 11);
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
        shows: "if (campaign.id === 'spring') {".into(),
        ..read
    };
    let f = review_acceptance::findings(&[guess], &criteria, &diff);
    assert!(holding(&f).is_empty(), "{f:?}");
}

#[test]
fn a_generated_file_written_by_hand_blocks() {
    let g = Generator {
        kind: GenKind::Documented,
        name: "npm run gen:blocks".into(),
        command: "npm run gen:blocks".into(),
        inputs: s(&["blocks/*.yaml"]),
        outputs: s(&["src/blocks/generated/*.ts"]),
    };
    let diff = [d(
        "src/blocks/generated/faq.ts",
        "modified",
        "@@ -1,3 +1,4 @@\n export const faq = {\n+  subtitle: true,\n }\n",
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
    assert!(PR.contains("super::review_acceptance::findings("));
    assert!(PR.contains("super::review_rules::diff_check_findings("));
    assert!(PR.contains("super::review_acceptance::hand_written_outputs("));
    assert!(
        !E2E_TITLE.is_empty() && review_acceptance::section(&[]).is_empty(),
        "no acceptance lines, no section"
    );
}
