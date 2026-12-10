//! zr. A pull request that added a path to a crawler's disallow list, with a
//! unit test for it, was held for "No end-to-end spec for a change a person
//! sees": the file sat under `app/`, and a rule read that path as a page. The
//! review's own pass found nothing. The author answered that a robots file
//! needs no end-to-end spec; the reply said it did not have the review's
//! finding in front of it and sent the author to check, and the re-review
//! said "unchanged since my last review", because a required rule's thread
//! could be settled only by a fix.
//!
//! Guarantees: whether a change is one a person sees is the reviewer's read
//! of the diff, with the diff line quoted; the paths are a hint. A change a
//! test already proves, or that no person sees, raises no end-to-end finding.
//! A reply is written with the review's findings in its prompt. A person's
//! reasoned answer settles a required rule's thread when the review judged
//! it holds, and a re-review that read people's words says so, never
//! "unchanged".

use crate::passes::review_rules::{self, E2E_TITLE};
use crate::passes::review_visible::VisibleRead;

fn s(v: &[&str]) -> Vec<String> {
    v.iter().map(|x| x.to_string()).collect()
}

fn tree() -> Vec<String> {
    s(&[
        "package.json",
        "e2e/playwright.config.ts",
        "e2e/tests/home.spec.ts",
        "apps/shop/package.json",
        "apps/shop/src/app/page.tsx",
        "apps/shop/src/app/robots.ts",
    ])
}

#[test]
fn a_crawler_file_is_not_a_change_a_person_sees() {
    let changed = s(&["apps/shop/src/app/robots.ts"]);
    let diff = vec![(
        "apps/shop/src/app/robots.ts".to_string(),
        "modified".to_string(),
        "@@ -1,2 +1,3 @@\n+  disallow: ['/metrics/'],\n".to_string(),
    )];
    let no = VisibleRead {
        file: "apps/shop/src/app/robots.ts".into(),
        visible: "no".into(),
        why: "a crawler reads it".into(),
        ..Default::default()
    };
    assert!(review_rules::e2e_judged(&changed, &tree(), &diff, &[no]).is_none());
    // With no read, a file that is not a page or a component isn't held.
    assert!(review_rules::e2e_judged(&changed, &tree(), &diff, &[]).is_none());
    // A page with the diff line shown still needs its spec.
    let page = s(&["apps/shop/src/app/page.tsx"]);
    let diff = vec![(
        "apps/shop/src/app/page.tsx".to_string(),
        "modified".to_string(),
        "@@ -1,2 +1,3 @@\n+  <h1>Welcome</h1>\n".to_string(),
    )];
    let yes = VisibleRead {
        file: "apps/shop/src/app/page.tsx".into(),
        visible: "yes".into(),
        shows: "<h1>Welcome</h1>".into(),
        ..Default::default()
    };
    let f = review_rules::e2e_judged(&page, &tree(), &diff, &[yes]).expect("a finding");
    assert_eq!(f.title, E2E_TITLE);
    // It blocks only where the team requires tests.
    assert!(!review_rules::e2e_under_policy(f.clone(), false).holds_merge());
    let f = review_rules::e2e_under_policy(f, true);
    assert!(review_rules::mandatory(&f).is_some());
    assert!(f.body.contains("Welcome"));
}

#[test]
fn a_reasoned_answer_settles_a_required_thread_and_a_complaint_does_not() {
    let thread = format!("{E2E_TITLE}\n\n{}", review_rules::REQUIRED_MARK);
    assert!(review_rules::settles(&thread, "answered"));
    assert!(review_rules::settles(&thread, "fixed"));
    assert!(!review_rules::settles(&thread, "open"));
    assert!(!review_rules::settles(&thread, "accepted"));
}

#[test]
fn the_wiring_gives_the_reply_its_review_and_the_reviewer_its_read() {
    const AGENT: &str = include_str!("../review_agent.rs");
    const PR: &str = include_str!("../review_pr.rs");
    assert!(AGENT.contains("{VISIBLE_PROMPT_RULE}"));
    assert!(AGENT.contains("\\\"visible\\\": [{{"));
    assert!(PR.contains("std::mem::take(&mut output.visible)"));
    assert!(PR.contains("super::review_rules::e2e_judged("));
    assert!(PR.contains("super::review_thread_reply::review_section(&records, &head_sha)"));
    assert!(PR.contains("Some(review_agent::VerdictChange::Clear) => true"));
}

#[test]
fn what_a_person_told_the_reviewer_is_read_by_every_path_and_never_blocks() {
    const AGENT: &str = include_str!("../review_agent.rs");
    const PR: &str = include_str!("../review_pr.rs");
    const FIX: &str = include_str!("../feedback.rs");
    assert!(AGENT.contains("{DIRECTIVES_RULE}"));
    assert!(PR.contains("super::review_directives::DIRECTIVES_RULE"));
    assert!(PR.contains("super::review_directives::enforce(&mut findings, &said_by_people)"));
    assert!(FIX.contains("super::review_directives::FIX_ROUND_RULE"));
    let mut f = crate::passes::review_agent::Finding {
        file: "api/src/units.py".into(),
        severity: "blocking".into(),
        title: "A data fix outside the code is missing".into(),
        body: "b".into(),
        evidence: Some("verified-defect".into()),
        caused_by_diff: Some(true),
        directive: Some("narrowed: data fixes belong to another team".into()),
        ..Default::default()
    };
    assert!(f.holds_merge());
    crate::passes::review_directives::enforce(
        std::slice::from_mut(&mut f),
        "Narrowed: data fixes belong to another team.",
    );
    assert!(!f.holds_merge());
    let thread = format!("x\n\n{}", review_rules::REQUIRED_MARK);
    assert!(review_rules::settles(&thread, "withdrawn"));
}
