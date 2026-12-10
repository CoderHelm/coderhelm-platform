//! wu. The reviewer's checks with no model held correct pull requests
//! whose CI passed. "No end-to-end spec for a change a person sees" held a
//! one-line change to a test golden (the expected output of an email a
//! test renders) in a repository with no end-to-end suite at all: a copy
//! of a runner's config kept as a test's input text was read as the suite,
//! the golden's `.html` as a page, and the crate it sits in, with no
//! package manifest above it, as the suite's own package. And "Test ids
//! `<host>` doesn't have" held specs of the team's own dashboard that mock
//! every API response: the links to a code host, an advisory database and
//! a chat webhook inside the mocked JSON, and an expected `href`, were
//! read as pages of another company the spec drives.
//!
//! Guarantees: a test golden, fixture, snapshot, test data or mock is
//! never a change a person sees, and a config inside one is never the
//! repository's suite (`common::preview::is_test_data`); a runner's config
//! is code (`playwright.config.ts`), never a text copy of one. An email
//! template is not in the browser. A suite of its own reaches a file only
//! through a package that serves a page, the root package included, so a
//! file outside any package is never reached by default; a page the suite
//! can't serve is a note at most. The probe gate holds a spec only for a
//! host it drives (`common::e2e::probe::outside_origins`): an argument of
//! a navigation, or a URL bound to a name in code that may open it. A URL
//! in data (a mocked response, an array item, an expected link) is never
//! one, and a spec that opens only its own app's paths drives no outside
//! host through the names it binds. A real page change the suite loads
//! still needs its spec, and a test that opens an outside page and selects
//! on it still needs a probe. As a rule for every check: a required rule
//! blocks only with the premise its check read in the repository
//! (`review_rules::require`: the package that serves the page, the line
//! that opens the outside page, the diff line that misses the criterion);
//! with no premise checked it is posted as a note that says so.

use common::e2e::probe::{self, ProbeRecord};
use common::preview;

use crate::passes::review_rules::{self, E2E_TITLE};

fn s(v: &[&str]) -> Vec<String> {
    v.iter().map(|x| x.to_string()).collect()
}

/// A made-up service repository: Rust crates with mail goldens and a test
/// that reads a runner's config kept as text, an infrastructure package
/// with static error pages, and no end-to-end suite.
fn service_tree() -> Vec<String> {
    s(&[
        "package.json",
        "infra/package.json",
        "infra/error-pages/403.html",
        "infra/lib/cdn-stack.ts",
        "services/shelf/src/mail/golden/order_shipped.html",
        "services/shelf/src/mail/golden/order_shipped.txt",
        "services/shelf/src/mail/templates/order_shipped.html",
        "services/shelf/src/runner/testdata/playwright.config.ts.txt",
        "services/shelf/tests/fixtures/catalog/index.html",
    ])
}

/// A made-up bookstore monorepo with an end-to-end suite of its own at the
/// root, a storefront that serves pages, and a crate beside them.
fn store_tree() -> Vec<String> {
    s(&[
        "package.json",
        "e2e/playwright.config.ts",
        "e2e/tests/home.spec.ts",
        "apps/storefront/package.json",
        "apps/storefront/src/app/cart/page.tsx",
        "apps/storefront/src/components/CartTotal.tsx",
        "infra/package.json",
        "infra/error-pages/404.html",
        "services/shelf/src/mail/golden/order_shipped.html",
        "services/shelf/src/report/summary.html",
    ])
}

#[test]
fn a_text_copy_of_a_runner_config_is_no_suite_and_goldens_are_never_seen() {
    let tree = service_tree();
    assert_eq!(preview::e2e_suite(&tree), None);
    for p in [
        "services/shelf/src/mail/golden/order_shipped.html",
        "services/shelf/tests/fixtures/catalog/index.html",
        "web/src/components/__snapshots__/Cart.tsx.snap",
        "web/src/mocks/books.json",
    ] {
        assert!(!preview::is_user_visible(p), "{p}");
    }
    // An email template shows in a mail client, not a browser.
    assert!(!preview::is_user_visible(
        "services/shelf/src/mail/templates/order_shipped.html"
    ));
    let changed = s(&[
        "services/shelf/src/mail/golden/order_shipped.html",
        "services/shelf/src/mail/golden/order_shipped.txt",
    ]);
    assert!(review_rules::e2e_finding(&changed, &tree).is_none());
    // With a real suite, a golden is still not a change a person sees.
    assert!(review_rules::e2e_finding(&changed, &store_tree()).is_none());
}

#[test]
fn a_page_the_suite_cant_serve_is_a_note_and_a_storefront_change_still_blocks() {
    let tree = store_tree();
    // A static error page of an infrastructure package with no page route.
    let error_page =
        review_rules::e2e_finding(&s(&["infra/error-pages/404.html"]), &tree).expect("advice");
    assert_eq!(error_page.title, E2E_TITLE);
    assert!(!error_page.holds_merge(), "{error_page:?}");
    // A file outside any package is not the suite's by default.
    let crate_html =
        review_rules::e2e_finding(&s(&["services/shelf/src/report/summary.html"]), &tree)
            .expect("advice");
    assert!(!crate_html.holds_merge(), "{crate_html:?}");
    assert!(
        crate_html.body.contains("serves no page"),
        "{}",
        crate_html.body
    );

    let web =
        review_rules::e2e_finding(&s(&["apps/storefront/src/components/CartTotal.tsx"]), &tree)
            .expect("a finding");
    assert!(!review_rules::e2e_under_policy(web.clone(), false).holds_merge());
    let web = review_rules::e2e_under_policy(web, true);
    assert!(web.holds_merge(), "{web:?}");
    assert!(web.body.contains("apps/storefront/src/app/cart/page.tsx"));
}

/// A spec of the team's own dashboard: every request is answered from a
/// mock, whose JSON carries links to outside sites, and a link's `href` is
/// asserted. It opens only the app's own paths.
const MOCKED: &str = r#"
const ORDER = {
  id: "ord_12",
  pr: { number: 12, url: "https://code-host.test/acme/bookstore/pull/12" },
  advisories: ["https://advisories.vendor.test/BOOK-2031-1"],
  hook: { url: "https://hooks.chat.test/services/T1/B2" },
};
test("the order page links its pull request", async ({ page }) => {
  await page.route((url) => url.hostname !== "localhost", (route) => route.abort());
  await page.route("**/api/orders/*", (route) => route.fulfill({ json: ORDER }));
  await page.goto("/orders/ord_12");
  await expect(page.getByTestId("order-pr")).toHaveAttribute(
    "href",
    "https://code-host.test/acme/bookstore/pull/12",
  );
  await page.goto(`/orders?id=${ORDER.id}`);
  await expect(page.getByTestId("order-row")).toHaveCount(1);
});
"#;

/// A spec that opens a vendor's checkout and clicks in it.
const OUTSIDE: &str = r#"
test("pays on the vendor's checkout", async ({ page }) => {
  await page.goto("https://checkout.pay-vendor.test/session/1");
  await page.getByTestId("pay-now").click();
});
"#;

/// A page object for the same checkout: the URL is bound to a name the
/// specs open.
const PAGE_OBJECT: &str = r#"
export class Checkout {
  url = "https://checkout.pay-vendor.test/session";
  pay() { return this.page.getByTestId("pay-now").click(); }
}
"#;

fn spec(path: &str, code: &str) -> (String, String, String) {
    (path.into(), code.into(), code.into())
}

#[test]
fn urls_in_mocked_data_are_not_pages_and_an_opened_outside_page_still_needs_a_probe() {
    let own = s(&["bookstore.example.org"]);
    assert!(probe::outside_origins(MOCKED, &own).is_empty());
    assert!(probe::unprobed(&[spec("e2e/orders.spec.ts", MOCKED)], &[], &own).is_empty());

    let gaps = probe::unprobed(
        &[
            spec("e2e/pay.spec.ts", OUTSIDE),
            spec("e2e/pages/checkout.ts", PAGE_OBJECT),
        ],
        &[],
        &own,
    );
    assert_eq!(gaps.len(), 2, "{gaps:?}");
    assert!(gaps
        .iter()
        .all(|g| g.origin == "checkout.pay-vendor.test" && g.missing == ["pay-now"]));
    let f = review_rules::probe_findings(&gaps);
    // A selector no probe observed is a test finding: a note.
    assert!(f.iter().all(|f| !f.holds_merge()));
    // A probe that saw the test id settles both.
    let seen = ProbeRecord {
        origin: "checkout.pay-vendor.test".into(),
        testids: vec!["pay-now".into()],
        ..Default::default()
    };
    assert!(probe::unprobed(&[spec("e2e/pay.spec.ts", OUTSIDE)], &[seen], &own).is_empty());
}

/// Every required rule rests on a premise its check read in the
/// repository. A finding held by a required rule with no premise checked
/// is posted as a note that says so; with one, it still blocks, and the
/// premise is what the check saw.
#[test]
fn a_required_rule_blocks_only_on_a_premise_checked_against_the_repository() {
    use crate::passes::review_agent::Finding;
    use crate::passes::review_discipline::{judge, Facts};
    let finding = || Finding {
        file: "apps/storefront/src/components/CartTotal.tsx".into(),
        line: 9,
        severity: "blocking".into(),
        category: "tests".into(),
        title: E2E_TITLE.into(),
        body: "No spec covers the cart total.".into(),
        evidence: Some("verified-defect".into()),
        caused_by_diff: Some(true),
        ..Default::default()
    };
    let mut unchecked = finding();
    review_rules::require(&mut unchecked, review_rules::TESTS_RULE, "");
    assert_eq!(review_rules::mandatory(&unchecked), None);
    let mut checked = finding();
    review_rules::require(
        &mut checked,
        review_rules::TESTS_RULE,
        "`apps/storefront` serves pages the suite loads",
    );
    assert!(review_rules::mandatory(&checked).is_some());
    let mut all = vec![unchecked, checked];
    let made = judge(&mut all, &Facts::default());
    assert!(!all[0].holds_merge(), "{:?}", all[0]);
    assert!(all[0]
        .body
        .contains("wasn't checked against the repository"));
    assert!(all[1].holds_merge());
    assert_eq!(made.len(), 1);

    // The checks set their premise from what they read.
    let web = review_rules::e2e_finding(
        &s(&["apps/storefront/src/components/CartTotal.tsx"]),
        &store_tree(),
    )
    .expect("a finding");
    assert!(web
        .premise
        .as_deref()
        .unwrap_or("")
        .contains("serves pages"));
    let gaps = probe::unprobed(&[spec("e2e/pay.spec.ts", OUTSIDE)], &[], &[]);
    let f = review_rules::probe_findings(&gaps);
    assert!(f[0]
        .premise
        .as_deref()
        .unwrap_or("")
        .contains("page.goto(\"https://checkout.pay-vendor.test/session/1\")"));
}
