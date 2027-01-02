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
//! - it runs only where an admin turned it on, or for one pull request a
//!   person asked a video of; off spends nothing;
//! - the description says what was checked and links the video on the run
//!   page: no picture of the app is put on GitHub;
//! - the "CoderHelm UI proof" check is neutral unless the repository
//!   requires it, and always says what wasn't verified and why; where it is
//!   required, only a finished proof of the head that passes, or a change
//!   with no screen, lets the merge through
//!   (`where_the_proof_is_required_only_a_passed_one_lets_a_merge_through`);
//! - a criterion failing on the head goes back to the coder with the steps
//!   that led there, and CoderHelm's own red check is never taken for CI to fix;
//! - a frame that shows an email address after masking never leaves the
//!   sandbox, and the check names it.

use common::ui_proof::decision::{Decision, Description};
use common::ui_proof::driver::{self as drv, Config, DriverSide};
use common::ui_proof::present;
use common::ui_proof::scenario::{self, Written};
use common::ui_proof::{How, State, READER};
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
        json!({"says": says, "passed": passed, "held": "code", "error": if passed == Some(false) { "waiting for getByRole('heading', { name: 'Order placed' }) to be visible: timed out" } else { "" },
               "desktop": format!("s{sc}/{side}/a{i}-desktop.png"), "desktop_full": format!("s{sc}/{side}/a{i}-desktop-full.png"), "phone": format!("s{sc}/{side}/a{i}-phone.png"), "phone_passed": passed})
    };
    json!({
        "sides": {"head": {"how": "preview", "why": ""}, "base": {"how": "staging", "why": ""}},
        "scenarios": [
            {"criterion": "The cart shows one total line", "sides": {
                "head": {"ran": true, "opened": true, "assertions": [a("The total shows", Some(true), "head", 0, 0), a("The cart shows one total line", Some(true), "head", 1, 0)],
                         "video": "s0/head/video.mp4", "trace": "s0/head/trace.zip", "console_errors": [], "failed_requests": [], "secs": 6.1},
                "base": {"ran": true, "opened": true, "assertions": [a("The total shows", Some(true), "base", 0, 0), a("The cart shows one total line", Some(false), "base", 1, 0)],
                         "video": "s0/base/video.mp4", "trace": "s0/base/trace.zip", "console_errors": [], "failed_requests": [], "secs": 14.0}}},
            {"criterion": "Place order opens the order page", "sides": {
                "head": {"ran": true, "opened": true, "assertions": [a("The order is placed", Some(false), "head", 0, 1)], "video": "s1/head/video.mp4", "trace": "", "console_errors": ["TypeError: submit is not a function"], "failed_requests": [], "secs": 12.0},
                "base": {"ran": true, "opened": true, "assertions": [a("The order is placed", Some(false), "base", 0, 1)], "video": "s1/base/video.mp4", "trace": "", "console_errors": [], "failed_requests": [], "secs": 12.0}}}
        ],
        "cut": [],
        "dropped": ["the phone frame of \"The total shows\" (\"The cart shows one total line\" on the head): an email address still showed after masking"],
        "secs": 61.0
    })
}

fn proof(required: bool) -> State {
    let map = common::e2e_proof::parse_map(DESIGN);
    let criteria = common::e2e_proof::criteria_or_map("Cart total", "", &[], &map);
    let (written, _) = scenario::read(&answer(), &criteria);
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
    criteria.only_kept(None, &|_| true);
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
    let rows = st.rows_to_show();
    assert_eq!(rows[0].verdict, "shown");
    assert!(rows[1].verdict == "fails" && rows[1].words.contains("Order placed"));
    // The model's scenario is data the driver runs; it holds no script.
    assert!(!crate::passes::ui_proof::DRIVER.contains("eval("));
}

#[test]
fn the_description_says_what_was_checked_and_shows_no_picture_of_the_app() {
    let st = proof(false);
    let b = present::block(&st, "https://app.shop.example/runs/detail?id=r7").unwrap();
    assert!(b.contains("Passed: The cart shows one total line"), "{b}");
    assert!(b.contains("Failed: The order is placed"), "{b}");
    assert!(
        b.contains("https://app.shop.example/runs/detail?id=r7#ui-proof"),
        "{b}"
    );
    assert!(
        !b.contains(".png") && !b.contains(".mp4") && !b.contains("<img"),
        "{b}"
    );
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
fn a_failure_on_the_head_goes_to_the_coder_with_its_steps_and_never_reads_as_ci() {
    let st = proof(false);
    let follows = Decision::of(&st);
    let items = follows.coder();
    assert_eq!(items.len(), 1);
    assert!(
        items[0].contains("Click the button \"Place order\""),
        "{}",
        items[0]
    );
    assert!(items[0].contains("submit is not a function"));
    // CoderHelm's own red check on the head is not a failing CI check.
    let listing = json!({"check_runs": [
        {"name": "CoderHelm UI proof", "status": "completed", "conclusion": "failure", "started_at": "2026-06-02T10:00:00Z"},
        {"name": "build", "status": "completed", "conclusion": "success", "started_at": "2026-06-02T10:00:00Z"}
    ]});
    let (failing, _) = crate::passes::pr_watch::failing_names(&listing);
    assert!(failing.is_empty(), "{failing:?}");
}

/// A person asks for one video where the repository has UI proof off. What it
/// finds is shown, and no path after it puts the run back to work.
#[test]
fn a_video_asked_for_where_it_is_off_starts_no_work() {
    let st = State {
        alone: true,
        ..proof(false)
    };
    assert_eq!(st.rows_to_show()[1].verdict, "fails");
    let follows = Decision::of(&st);
    assert_eq!(follows.description(), Description::OwnBlock);
    assert!(follows.coder().is_empty());
    assert_eq!(Decision::of(&proof(false)).coder().len(), 1);
    // So it is for whatever comes of the ask, a change with no screen too:
    // it is marked before anything is read.
    let made = include_str!("../ui_proof.rs");
    let marked = made.find("alone: ui::alone(setting, ask),").unwrap();
    assert!(marked < made.find("if !reach.any() {").unwrap());
    // The watch: its block and its check. The description isn't built again
    // (that records open items and may send them to the coder), and the ready
    // decision isn't asked again.
    let watch = include_str!("../pr_watch.rs");
    let from = watch.find("Description::OwnBlock => {").unwrap();
    let arm = &watch[from..from + watch[from..].find("Description::Rebuilt").unwrap()];
    assert!(arm.contains("ui_proof::show("));
    for no in [
        "rebuild_run",
        "queue_own_review_round",
        "proved",
        "request_for",
    ] {
        assert!(!arm.contains(no), "{no}");
    }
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
        "abc1234def56",
        false,
        false,
    ));
    let done = proof(false).to_json();
    assert!(!crate::passes::pr_watch::ui_proof_due(
        &done,
        &pv,
        "abc1234def56",
        false,
        false,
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
        "abc1234def56",
        false,
        false,
    ));
}

/// A proof that only waits for the head's other checks is no work: the
/// rest of the watch goes on, until something changed or its hour is up.
#[test]
fn a_proof_that_waits_for_checks_holds_nothing_else_back() {
    use crate::passes::pr_watch::{after_preview, ui_proof_rests, Act, Performed};
    let wait = common::ui_proof::Wait {
        head: "abc1234def56".into(),
        since: 1000,
        said: true,
        ..Default::default()
    }
    .to_json();
    assert!(ui_proof_rests(&wait, "abc1234def56", false, 1600, true));
    assert!(!ui_proof_rests(&wait, "abc1234def56", true, 1600, true));
    assert!(!ui_proof_rests(&wait, "def", false, 1600, true));
    let up = 1000 + common::ui_proof::WAIT_SECS;
    assert!(!ui_proof_rests(&wait, "abc1234def56", false, up, true));
    assert!(!ui_proof_rests("", "abc1234def56", false, 1600, true));
    // Turned off or on since: looked at again.
    assert!(!ui_proof_rests(&wait, "abc1234def56", false, 1600, false));
    let after = |performed, due| after_preview(Act::Preview, performed, due);
    assert_eq!(after(Performed::NotStarted, false), Act::Nothing);
    assert_eq!(after(Performed::NotStarted, true), Act::Preview);
    assert_eq!(after(Performed::Settled, false), Act::Preview);
}
