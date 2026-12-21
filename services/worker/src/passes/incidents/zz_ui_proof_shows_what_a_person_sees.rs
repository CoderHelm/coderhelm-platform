//! zz. A run changed how a shop's cart shows its total. The pull request said
//! "preview checked": the cart page had loaded on the preview and two
//! screenshots were in the description, at desktop and phone width. Nobody
//! had clicked anything. The ticket's second criterion, "Place order opens
//! the order page", was never tried, the description had no picture of the
//! page before the change, and a reviewer had to open the preview to see
//! whether the change did what it said. (A made-up shop; every value is
//! invented.)
//!
//! Guarantees:
//! - each criterion gets a scenario the model writes as data (3 to 12 steps
//!   on the accessibility tree), run by CoderHelm's own driver on the head
//!   and on the base, never by the model;
//! - the description shows, per criterion, the base's and the head's
//!   decisive frames side by side and one GIF of the decisive moment;
//! - the "CoderHelm UI proof" check is neutral unless the repository
//!   requires it, and always says what wasn't verified and why;
//! - a criterion failing on the head goes back to the coder with the head's
//!   frames, and CoderHelm's own red check is never taken for CI to fix;
//! - a frame that shows an email address after masking never leaves the
//!   sandbox, and the check names it.

use common::ui_proof::driver::{self as drv, Config, DriverSide};
use common::ui_proof::present;
use common::ui_proof::scenario::{self, Written};
use common::ui_proof::{How, State, Verdict, READER};
use serde_json::json;

const DESIGN: &str = "## Criteria map\n\
- The cart shows one total line | page: /cart | e2e: e2e/cart.spec.ts › one total | asserts: \"Total $42.00\" once\n\
- Place order opens the order page | page: /checkout | e2e: e2e/checkout.spec.ts › place order | asserts: the heading \"Order placed\"\n";

/// The scenarios a model wrote for the two criteria, as recorded.
fn answer() -> serde_json::Value {
    json!({"scenarios": [
        {"criterion": 1, "steps": [
            {"do": "goto", "path": "/cart"},
            {"do": "expect", "target": {"by": "text", "text": "Total $42.00"}, "says": "The total shows"},
            {"do": "expect", "target": {"by": "text", "text": "Subtotal"}, "state": "hidden", "says": "The cart shows one total line"}
        ]},
        {"criterion": 2, "steps": [
            {"do": "goto", "path": "/checkout"},
            {"do": "click", "target": {"by": "role", "role": "button", "name": "Place order"}},
            {"do": "expect", "target": {"by": "role", "role": "heading", "name": "Order placed"}, "says": "The order is placed"}
        ]}
    ]})
}

/// What the driver gave back: the cart shown, Place order still broken on
/// the head, and the head's phone frame of the cart dropped for an email.
fn results() -> serde_json::Value {
    let a = |says: &str, passed: Option<bool>, side: &str, i: u32, sc: u32| {
        json!({"says": says, "passed": passed, "error": if passed == Some(false) { "waiting for getByRole('heading', { name: 'Order placed' }) to be visible: timed out" } else { "" },
               "desktop": format!("s{sc}/{side}/a{i}-desktop.png"), "desktop_full": format!("s{sc}/{side}/a{i}-desktop-full.png"), "phone": format!("s{sc}/{side}/a{i}-phone.png"), "phone_passed": passed})
    };
    json!({
        "sides": {"head": {"how": "preview", "why": ""}, "base": {"how": "staging", "why": ""}},
        "scenarios": [
            {"criterion": "The cart shows one total line", "sides": {
                "head": {"ran": true, "assertions": [a("The total shows", Some(true), "head", 0, 0), a("The cart shows one total line", Some(true), "head", 1, 0)],
                         "video": "s0/head/video.mp4", "gif": "s0/head/moment.gif", "trace": "s0/head/trace.zip", "console_errors": [], "failed_requests": [], "secs": 6.1},
                "base": {"ran": true, "assertions": [a("The total shows", Some(true), "base", 0, 0), a("The cart shows one total line", Some(false), "base", 1, 0)],
                         "video": "s0/base/video.mp4", "gif": "", "trace": "s0/base/trace.zip", "console_errors": [], "failed_requests": [], "secs": 14.0}}},
            {"criterion": "Place order opens the order page", "sides": {
                "head": {"ran": true, "assertions": [a("The order is placed", Some(false), "head", 0, 1)], "video": "s1/head/video.mp4", "gif": "s1/head/moment.gif", "trace": "", "console_errors": ["TypeError: submit is not a function"], "failed_requests": [], "secs": 12.0},
                "base": {"ran": true, "assertions": [a("The order is placed", Some(false), "base", 0, 1)], "video": "s1/base/video.mp4", "gif": "", "trace": "", "console_errors": [], "failed_requests": [], "secs": 12.0}}}
        ],
        "cut": [],
        "dropped": ["the phone frame of \"The total shows\" (\"The cart shows one total line\" on the head): an email address still showed after masking"],
        "secs": 61.0
    })
}

fn proof(required: bool) -> State {
    let map = common::e2e_proof::parse_map(DESIGN);
    let criteria = common::e2e_proof::criteria_or_map("Cart total", "", &[], &map);
    let (written, _) = scenario::read(&answer(), &criteria, &map);
    let scenarios: Vec<_> = written
        .into_iter()
        .map(|w| match w {
            Written::Ok(s) => s,
            Written::No(w) => panic!("{w}"),
        })
        .collect();
    let side = |name: &str, url: &str, how| DriverSide {
        name: name.into(),
        url: url.into(),
        how,
        access: false,
        why: String::new(),
        local: None,
    };
    let cfg = Config::new(
        scenarios.clone(),
        vec![
            side("head", "https://pr-7.preview.shop.example", How::Preview),
            side("base", "https://staging.shop.example", How::Staging),
        ],
        &[],
        common::preview_access::Kind::None,
    );
    let mut r = results();
    // The dropped frame left no file behind.
    r["scenarios"][0]["sides"]["head"]["assertions"][0]["phone"] = json!("");
    let got = drv::read(&r, &cfg);
    let mut criteria = drv::proofs(&scenarios, &got, &[]);
    drv::link(&mut criteria, &|p| {
        Some(format!(
            "https://github.com/acme/shop/blob/c0ffee/pr-7/abc1234def56/ui-proof/{p}?raw=true"
        ))
    });
    State {
        head: "abc1234def56".into(),
        base_ref: "main".into(),
        screen: true,
        head_side: got.head,
        base_side: got.base,
        criteria,
        dropped: got.dropped,
        required,
        reader: READER,
        ..Default::default()
    }
}

#[test]
fn each_criterion_is_clicked_through_on_head_and_base() {
    let st = proof(false);
    assert_eq!(st.criteria.len(), 2);
    assert_eq!(st.criteria[0].verdict(), Verdict::Shown);
    assert!(matches!(st.criteria[1].verdict(), Verdict::Fails(w) if w.contains("Order placed")));
    // The model's scenario is data the driver runs; it holds no script.
    assert!(!crate::passes::ui_proof::DRIVER.contains("eval("));
}

#[test]
fn the_description_shows_before_and_after_and_the_decisive_moment() {
    let st = proof(false);
    let b = present::block(&st, "https://app.shop.example/runs/detail?id=r7").unwrap();
    assert!(
        b.contains("**Before \u{b7} `main` on staging**")
            && b.contains("**After \u{b7} this pull request on the preview**")
            && b.contains("[whole page](https://"),
        "{b}"
    );
    assert!(b.contains("s0/base/a1-desktop.png"));
    assert!(b.contains("s0/head/a1-desktop.png"));
    assert!(b.contains("s0/head/moment.gif"));
    assert!(!b.contains("preview checked"));
    // Through the description builder, under the screenshots.
    let body = common::pr_body::render(&common::pr_body::Body {
        head: "abc1234".into(),
        ui_proof: b.clone(),
        ..Default::default()
    });
    assert!(body.visible.contains("### UI proof"), "{}", body.visible);
}

#[test]
fn the_check_is_neutral_by_default_and_names_what_wasnt_verified() {
    let st = proof(false);
    let c = present::check_body(&st, "https://app.shop.example/runs/detail?id=r7");
    assert_eq!(c["conclusion"], "neutral");
    let s = c["output"]["summary"].as_str().unwrap();
    assert!(s.contains("Couldn't check:"), "{s}");
    assert!(
        s.contains("an email address still showed after masking"),
        "{s}"
    );
    assert_eq!(present::conclusion(&proof(true)), "failure");
}

#[test]
fn a_failure_on_the_head_goes_to_the_coder_with_its_frames_and_never_reads_as_ci() {
    let st = proof(false);
    let items = present::coder_items(&st);
    assert_eq!(items.len(), 1);
    assert!(items[0].contains("s1/head/a0-desktop.png"), "{}", items[0]);
    assert!(items[0].contains("submit is not a function"));
    // CoderHelm's own red check on the head is not a failing CI check.
    let listing = json!({"check_runs": [
        {"name": "CoderHelm UI proof", "status": "completed", "conclusion": "failure", "started_at": "2026-06-02T10:00:00Z"},
        {"name": "build", "status": "completed", "conclusion": "success", "started_at": "2026-06-02T10:00:00Z"}
    ]});
    let (failing, _) = crate::passes::pr_watch::failing_names(&listing);
    assert!(failing.is_empty(), "{failing:?}");
}

#[test]
fn it_runs_once_the_preview_settles_and_again_on_a_new_head() {
    let pv = common::preview::State {
        head: "abc1234def56".into(),
        stage: common::preview::Stage::Checked,
        ..Default::default()
    }
    .to_json();
    assert!(crate::passes::pr_watch::ui_proof_due(
        "",
        &pv,
        "abc1234def56"
    ));
    let done = proof(false).to_json();
    assert!(!crate::passes::pr_watch::ui_proof_due(
        &done,
        &pv,
        "abc1234def56"
    ));
    let pending = common::preview::State {
        head: "abc1234def56".into(),
        stage: common::preview::Stage::Deploying,
        ..Default::default()
    }
    .to_json();
    assert!(!crate::passes::pr_watch::ui_proof_due(
        "",
        &pending,
        "abc1234def56"
    ));
}
