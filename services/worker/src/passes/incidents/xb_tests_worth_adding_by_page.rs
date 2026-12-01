//! xb. The Tests page's "Tests worth adding" was a wall of about seventy
//! cards, one per pull request: "Cover <folder> with an E2E test", the same
//! folder again and again, some titles with an empty slot where a root file
//! had no folder, and suggestions for a package manifest, a version file, an
//! env sample, a lint config, type declarations, scripts and stylesheets.
//! Nothing was ranked, and right under it the Areas section said every area
//! had a test.
//!
//! Guarantee: a suggestion is about a page or a user journey. Files that
//! never run in the app suggest nothing. Every pull request that changes one
//! page joins that page's one suggestion, listed with its title and link. A
//! payment, sign-in, sign-up or password journey, production errors that
//! name the page, traffic, the number of changes and bug fixes without a
//! test rank it. No title is empty, and the summary counts pages from the
//! same placement as the list, so they agree. A dismissed suggestion stays
//! dismissed until new evidence arrives, and the per-PR suggestions older
//! rules stored are dropped when the repo is built again.

use common::e2e::coverage::parse_test_map;
use common::e2e::model::{Evidence, Recommendation};
use common::e2e::suggest::{self, Change, Incident, Tests};

const REPO: &str = "acme/bookstore";
const NOW: &str = "2030-03-01T12:00:00Z";

/// The made-up bookstore's tree: a storefront with a home page, a book page,
/// a cart, a checkout, sign-in, a password reset and an about page.
fn tree() -> Vec<String> {
    [
        "apps/web/src/app/page.tsx",
        "apps/web/src/app/books/[id]/page.tsx",
        "apps/web/src/app/books/[id]/Reviews.tsx",
        "apps/web/src/app/cart/page.tsx",
        "apps/web/src/app/checkout/page.tsx",
        "apps/web/src/app/checkout/PaymentForm.tsx",
        "apps/web/src/app/sign-in/page.tsx",
        "apps/web/src/app/account/reset-password/page.tsx",
        "apps/web/src/app/about/page.tsx",
        "apps/web/src/components/Header.tsx",
        "apps/web/src/lib/prices.ts",
        "apps/web/package.json",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect()
}

fn pr(n: u64, title: &str, at: &str, files: &[&str]) -> Change {
    Change {
        pr: n,
        title: title.into(),
        url: format!("https://github.com/{REPO}/pull/{n}"),
        at: at.into(),
        files: files.iter().map(|s| s.to_string()).collect(),
        fix: suggest::is_fix_title(title),
        tested: false,
    }
}

/// The pull requests of a month: config-only ones, five on the book page,
/// two on checkout (one a fix), one shared component.
fn changes() -> Vec<Change> {
    vec![
        pr(
            1,
            "Bump the toolchain",
            "2030-02-01T00:00:00Z",
            &[
                "apps/web/package.json",
                "pnpm-lock.yaml",
                ".nvmrc",
                "sample.env",
                "apps/web/.eslintrc.cjs",
                "apps/web/vitest.config.ts",
                "apps/web/src/types/books.d.ts",
                "scripts/seed-books.ts",
                "monitoring/alerts/checkout-latency.ts",
                "server.js",
                "e2e/specs/checkout.txt",
                "README.md",
            ],
        ),
        pr(
            2,
            "Darker header",
            "2030-02-02T00:00:00Z",
            &[
                "apps/web/src/app/globals.css",
                "apps/web/src/styles/header.scss",
            ],
        ),
        pr(
            3,
            "Show the book's series",
            "2030-02-03T00:00:00Z",
            &["apps/web/src/app/books/[id]/page.tsx"],
        ),
        pr(
            4,
            "Star ratings on reviews",
            "2030-02-04T00:00:00Z",
            &["apps/web/src/app/books/[id]/Reviews.tsx"],
        ),
        pr(
            5,
            "Reviews load more",
            "2030-02-05T00:00:00Z",
            &["apps/web/src/app/books/[id]/Reviews.tsx"],
        ),
        pr(
            6,
            "Book page shows the format",
            "2030-02-06T00:00:00Z",
            &["apps/web/src/app/books/[id]/page.tsx"],
        ),
        pr(
            7,
            "Book page: author link",
            "2030-02-07T00:00:00Z",
            &[
                "apps/web/src/app/books/[id]/page.tsx",
                "apps/web/src/app/books/[id]/Reviews.tsx",
            ],
        ),
        pr(
            8,
            "Card form keeps the postcode",
            "2030-02-08T00:00:00Z",
            &["apps/web/src/app/checkout/PaymentForm.tsx"],
        ),
        pr(
            9,
            "fix: gift card total rounds down",
            "2030-02-09T00:00:00Z",
            &["apps/web/src/features/payments/giftCard.ts"],
        ),
        pr(
            10,
            "Header search box",
            "2030-02-10T00:00:00Z",
            &["apps/web/src/components/Header.tsx"],
        ),
    ]
}

fn suggestions() -> suggest::Built {
    let pages = suggest::pages_from_tree(&tree());
    let incidents = vec![Incident {
        kind: "error".into(),
        id: "f1".into(),
        title: "TypeError on /checkout: total is undefined".into(),
        text: "TypeError on /checkout: total is undefined".into(),
        url: Some("/logs?finding=f1".into()),
    }];
    suggest::build(REPO, &pages, &changes(), &incidents, &Tests::default(), NOW)
}

#[test]
fn config_only_pull_requests_suggest_nothing() {
    let pages = suggest::pages_from_tree(&tree());
    let only = &changes()[..2];
    let built = suggest::build(REPO, &pages, only, &[], &Tests::default(), NOW);
    assert!(
        built.suggestions.iter().all(|s| s.prs.is_empty()),
        "{:#?}",
        built.suggestions
    );
    for f in &only[0].files {
        assert!(!suggest::is_runtime(f), "{f}");
    }
}

#[test]
fn five_pull_requests_on_one_page_are_one_suggestion() {
    let built = suggestions();
    let book: Vec<&Recommendation> = built
        .suggestions
        .iter()
        .filter(|s| s.route.as_deref() == Some("/books/[id]"))
        .collect();
    assert_eq!(book.len(), 1);
    let b = book[0];
    assert_eq!(b.title, "Book details page");
    let mut nums: Vec<u64> = b.prs.iter().map(|p| p.number).collect();
    nums.sort();
    assert_eq!(nums, vec![3, 4, 5, 6, 7]);
    assert!(b
        .prs
        .iter()
        .all(|p| p.url.ends_with(&format!("/pull/{}", p.number))));
    assert_eq!(b.prs[0].title, "Book page: author link");
    // Every id is distinct: no page twice.
    let mut ids: Vec<&str> = built.suggestions.iter().map(|s| s.id.as_str()).collect();
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), built.suggestions.len());
}

#[test]
fn the_checkout_page_ranks_first() {
    let built = suggestions();
    let first = &built.suggestions[0];
    assert_eq!(first.title, "Checkout page");
    assert_eq!(first.reason.as_deref(), Some("risky"));
    assert!(first.reasons.iter().any(|r| r == "errors"));
    // The payments fix landed on checkout by its folder's name.
    assert!(first.prs.iter().any(|p| p.number == 9 && p.fix));
    assert!(
        first
            .why
            .starts_with("Payments go through it, 1 error or alert in production names it"),
        "{}",
        first.why
    );
    assert!(first.evidence.iter().any(|e| e.kind == "error"));
    // Ranked by score, highest first.
    assert!(built
        .suggestions
        .windows(2)
        .all(|w| w[0].score >= w[1].score));
}

#[test]
fn no_title_is_empty_and_no_title_names_a_folder() {
    let built = suggestions();
    for s in &built.suggestions {
        assert!(!s.title.trim().is_empty());
        assert!(!s.title.contains('/'), "{}", s.title);
        assert!(!s.why.trim().is_empty());
        assert!(!s.why.contains("changes code that no E2E test covers"));
    }
    // A shared component feeds no single page here: it suggests nothing.
    assert!(built
        .suggestions
        .iter()
        .all(|s| s.prs.iter().all(|p| p.number != 10)));
}

#[test]
fn the_summary_agrees_with_the_suggestions() {
    let map = parse_test_map(
        r#"{"areas": {"about": {"tag": "@about", "paths": ["apps/web/src/app/about/**"]}}}"#,
    )
    .unwrap();
    let tests = Tests {
        map: Some(&map),
        covered_areas: ["about".to_string()].into_iter().collect(),
        tests: vec!["e2e/specs/about.spec.ts shows the team".into()],
    };
    let pages = suggest::pages_from_tree(&tree());
    let built = suggest::build(REPO, &pages, &changes(), &[], &tests, NOW);
    let s = &built.summary;
    assert_eq!(s.pages, 7);
    // The about page (its area has a test) and the home page are covered.
    assert_eq!(s.pages_covered, 2);
    let uncovered_pages = (s.pages - s.pages_covered) as usize;
    let suggested_pages = built
        .suggestions
        .iter()
        .filter(|r| r.kind.as_deref() == Some("page"))
        .count();
    assert!(suggested_pages <= uncovered_pages);
    assert_eq!(s.suggestions as usize, built.suggestions.len());
    assert!(built.suggestions.iter().all(|r| r.title != "About page"));
    // The every-area-covered sentence can't sit above suggestions: the
    // summary counts pages, and these pages are not covered.
    assert!(s.pages_covered < s.pages);
}

#[test]
fn dismissed_stays_gone_until_new_evidence_and_old_cards_are_dropped() {
    let built = suggestions();
    let book = built
        .suggestions
        .iter()
        .find(|s| s.route.as_deref() == Some("/books/[id]"))
        .unwrap()
        .clone();
    let mut dismissed = book.clone();
    suggest::dismiss(&mut dismissed);
    // An older per-PR card, the kind this replaces.
    let legacy = Recommendation {
        id: "old1".into(),
        repo: REPO.into(),
        title: "Cover  with an E2E test".into(),
        why: "PR #2 changes code that no E2E test covers.".into(),
        evidence: vec![Evidence {
            kind: "changed_code".into(),
            text: "apps/web/src/app/globals.css".into(),
            url: Some(format!("https://github.com/{REPO}/pull/2")),
        }],
        status: "open".into(),
        ..Default::default()
    };
    let existing = vec![dismissed.clone(), legacy.clone()];
    let sync = suggest::sync(&existing, &built.suggestions);
    assert!(sync.delete.contains(&"old1".to_string()));
    let kept = sync.put.iter().find(|r| r.id == book.id);
    assert!(kept.is_none_or(|r| r.status == "dismissed"));
    // A sixth pull request on the book page brings it back.
    let mut more = changes();
    more.push(pr(
        11,
        "Book page: preview a chapter",
        "2030-02-11T00:00:00Z",
        &["apps/web/src/app/books/[id]/page.tsx"],
    ));
    let pages = suggest::pages_from_tree(&tree());
    let again = suggest::build(REPO, &pages, &more, &[], &Tests::default(), NOW);
    let sync = suggest::sync(&existing, &again.suggestions);
    let back = sync.put.iter().find(|r| r.id == book.id).unwrap();
    assert_eq!(back.status, "open");
    assert!(back.reopened);
    // The old cards' pull requests are kept as changes, configs and all,
    // and the rebuild filters them like any other.
    let carried = suggest::legacy_changes(&[legacy]);
    assert_eq!(carried[0].pr, 2);
    // Shown: only suggestions built by these rules, open ones.
    let shown = suggest::shown(existing);
    assert!(shown.is_empty());
}

#[test]
fn the_worker_builds_suggestions_by_page_and_the_old_builder_is_gone() {
    let src = include_str!("../e2e.rs");
    assert!(src.contains("record_change(&st, &gh, &msg, pr, &changed, pull.as_ref())"));
    assert!(src.contains("rebuild_coverage(state, &gh, &msg, map.as_ref(), false)"));
    assert!(src.contains("\"coverage\" =>"));
    assert!(!src.contains("changes code that no E2E test covers"));
    assert!(!src.contains("fn recommend_from_pr"));
}
