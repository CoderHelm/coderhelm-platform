//! The UI proof's rules on a made-up shop: the criteria map in
//! `testdata/design.md`, the scenarios a model wrote for it
//! (`testdata/answer.json`), and what the sandbox driver gave back when it
//! ran them on the shop's base and head (`testdata/results.json`, recorded
//! from `services/worker/ui_proof/fixture.e2e.mjs`).

use serde_json::{json, Value};

use super::driver::{self, Config, DriverSide};
use super::present;
use super::redact;
use super::scenario::{self, Locator, Scenario, Step, Written};
use super::*;
use crate::e2e_proof as ep;

const DESIGN: &str = include_str!("testdata/design.md");
const ANSWER: &str = include_str!("testdata/answer.json");
const RESULTS: &str = include_str!("testdata/results.json");
const GOLDEN: &str = "../worker/ui_proof/fixture/config.shop.json";

fn criteria() -> (Vec<ep::Criterion>, Vec<ep::MapLine>) {
    let map = ep::parse_map(DESIGN);
    let c = ep::criteria_or_map("One total line on the cart", "", &[], &map);
    (c, map)
}

/// The scenarios, the criteria with none (criterion, page, why), and the cuts.
type Written3 = (Vec<Scenario>, Vec<(String, String, String)>, Vec<String>);

fn scenarios() -> Written3 {
    let (c, map) = criteria();
    let (written, cuts) = scenario::read(&serde_json::from_str(ANSWER).unwrap(), &c, &map);
    let mut ok = Vec::new();
    let mut none = Vec::new();
    for (w, crit) in written.into_iter().zip(c.iter()) {
        match w {
            Written::Ok(s) => ok.push(s),
            Written::No(why) => none.push((
                crit.text.clone(),
                crit.page.clone().unwrap_or_default(),
                why,
            )),
        }
    }
    (ok, none, cuts)
}

fn sides() -> Vec<DriverSide> {
    vec![
        DriverSide {
            name: "head".into(),
            url: "https://pr-7.preview.shop.example".into(),
            how: How::Preview,
            access: true,
            why: String::new(),
            local: None,
        },
        DriverSide {
            name: "base".into(),
            url: "https://staging.shop.example".into(),
            how: How::Staging,
            access: false,
            why: String::new(),
            local: None,
        },
    ]
}

fn config() -> Config {
    let (s, _, _) = scenarios();
    Config::new(
        s,
        sides(),
        &redact::hidden_fields(&[vec!["loyalty_id".into()]]),
        crate::preview_access::Kind::Header,
    )
}

/// The proof as the worker keeps it, media linked by made-up addresses.
fn state(required: bool) -> State {
    let cfg = config();
    let (s, none, cuts) = scenarios();
    let r = driver::read(&serde_json::from_str(RESULTS).unwrap(), &cfg);
    let mut criteria = driver::proofs(&s, &r, &none);
    driver::link(&mut criteria, &|p| {
        Some(format!(
            "https://github.com/acme/shop/blob/c0ffee/pr-7/abc1234/ui-proof/{p}?raw=true"
        ))
    });
    let mut cut = cuts;
    cut.extend(r.cut.clone());
    State {
        head: "abc1234def".into(),
        base_ref: "main".into(),
        screen: true,
        head_side: r.head.clone(),
        base_side: r.base.clone(),
        criteria,
        cut,
        dropped: r.dropped.clone(),
        required,
        reader: READER,
        ..Default::default()
    }
}

// ── scenario generation from the criteria map ─────────────────────────────

#[test]
fn the_criteria_map_gives_the_criteria_and_the_prompt_names_each_with_its_page() {
    let (c, map) = criteria();
    assert_eq!(c.len(), 3);
    assert_eq!(c[0].page.as_deref(), Some("/cart"));
    let p = scenario::prompt(&c, &map, &["/cart".into()], "+ <p>Total</p>", 20_000);
    assert!(
        p.contains("1. The cart shows one total line (page: /cart)"),
        "{p}"
    );
    assert!(
        p.contains("the plan asserts: \"Total $42.00\" shows once"),
        "{p}"
    );
    assert!(p.contains("<diff>"));
    // The model is told it writes steps, never drives the browser.
    assert!(scenario::SYSTEM.contains("You never run anything yourself"));
}

#[test]
fn the_models_answer_becomes_checked_scenarios_and_a_skip_keeps_its_reason() {
    let (s, none, cuts) = scenarios();
    assert_eq!(s.len(), 2);
    assert_eq!(s[0].page, "/cart");
    assert_eq!(s[1].steps.len(), 6);
    assert_eq!(
        s[1].assertions(),
        vec!["The order page opens", "The order is placed"]
    );
    assert_eq!(none.len(), 1);
    assert!(none[0].2.contains("mail job"), "{none:?}");
    assert!(cuts.is_empty());
    assert_eq!(s[1].words()[3], "Click the button \"Place order\"");
}

#[test]
fn a_scenario_is_refused_off_the_accessibility_tree_off_host_or_too_short() {
    let (c, map) = criteria();
    let bad = |steps: Value| {
        let v = json!({"scenarios": [{"criterion": 2, "steps": steps}]});
        scenario::read(&v, &c[..2], &[]).0.remove(1)
    };
    // A CSS selector is no locator kind.
    let css = bad(json!([
        {"do": "goto", "path": "/checkout"},
        {"do": "click", "target": {"by": "css", "text": "#buy"}},
        {"do": "expect_url", "contains": "/orders/", "says": "The order opens"}
    ]));
    assert!(
        matches!(&css, Written::No(w) if w.contains("refused")),
        "{css:?}"
    );
    // Another host.
    let off = bad(json!([
        {"do": "goto", "path": "https://evil.example/x"},
        {"do": "click", "target": {"by": "role", "role": "button", "name": "Go"}},
        {"do": "expect_url", "contains": "/x", "says": "x"}
    ]));
    assert!(
        matches!(&off, Written::No(w) if w.contains("own host")),
        "{off:?}"
    );
    // Two steps.
    let short = bad(json!([
        {"do": "goto", "path": "/checkout"},
        {"do": "expect_url", "contains": "/checkout", "says": "It opens"}
    ]));
    assert!(
        matches!(&short, Written::No(w) if w.contains("3 to 12")),
        "{short:?}"
    );
    // An unknown role.
    let role = bad(json!([
        {"do": "goto", "path": "/checkout"},
        {"do": "click", "target": {"by": "role", "role": "widgetthing", "name": "Go"}},
        {"do": "expect_url", "contains": "/o", "says": "x"}
    ]));
    assert!(
        matches!(&role, Written::No(w) if w.contains("accessibility role")),
        "{role:?}"
    );
    // Criterion 2 with no scenario falls back to the plan's own when it
    // names a page and an assertion.
    let _ = map;
}

#[test]
fn a_criterion_the_model_left_out_gets_the_plans_own_scenario() {
    let (c, map) = criteria();
    let (w, _) = scenario::read(&json!({"scenarios": []}), &c, &map);
    match &w[1] {
        Written::Ok(s) => {
            assert_eq!(
                s.steps[0],
                Step::Goto {
                    path: "/checkout".into()
                }
            );
            assert!(
                matches!(&s.steps[2], Step::Expect { target: Locator::Text { text }, .. } if text == "Order placed")
            );
        }
        other => panic!("{other:?}"),
    }
    // The mail criterion has no page: no fallback, the reason stays.
    assert!(matches!(&w[2], Written::No(_)));
}

// ── budgets ───────────────────────────────────────────────────────────────

#[test]
fn budgets_cut_steps_scenarios_and_name_what_they_cut() {
    assert_eq!(BUDGET.side_ms, 90_000);
    assert_eq!(BUDGET.total_ms, 360_000);
    // Fourteen steps: the last two are cut and the cut is said.
    let mut steps = vec![Step::Goto {
        path: "/cart".into(),
    }];
    for i in 0..13 {
        steps.push(Step::Expect {
            target: Locator::Text {
                text: format!("line {i}"),
            },
            state: scenario::Shown::Visible,
            text: String::new(),
            says: format!("line {i} shows"),
        });
    }
    let (s, cut) = scenario::check(Scenario {
        criterion: "Lines".into(),
        page: String::new(),
        steps,
    })
    .unwrap();
    assert_eq!(s.steps.len(), MAX_STEPS);
    assert!(cut.unwrap().contains("after the 12th were left out"));
    // Eight criteria: two past the sixth aren't run, and that is said.
    let many: Vec<ep::Criterion> = (0..8)
        .map(|i| ep::Criterion {
            text: format!("Card {i} shows"),
            page: Some(format!("/c{i}")),
            visible: true,
        })
        .collect();
    let (w, cuts) = scenario::read(&json!({"scenarios": []}), &many, &[]);
    assert_eq!(w.len(), MAX_SCENARIOS);
    assert!(
        cuts.iter()
            .any(|c| c.contains("2 criteria past the first 6")),
        "{cuts:?}"
    );
    // A leg the side's budget stopped is unverified with the budget named.
    let leg = Leg {
        ran: true,
        why: "the 90 second budget for this side ran out".into(),
        assertions: vec![
            Assertion {
                says: "The cart opens".into(),
                passed: Some(true),
                ..Default::default()
            },
            Assertion {
                says: "One total line".into(),
                passed: None,
                error: "the 90 second budget for this side ran out".into(),
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let c = CriterionProof {
        criterion: "One total line".into(),
        head: leg,
        ..Default::default()
    };
    assert!(matches!(c.verdict(), Verdict::Unverified(w) if w.contains("90 second budget")));
    // The driver's own cut lines reach the check.
    let mut st = state(false);
    st.cut
        .push("the 6 minute budget for every scenario ran out; what came after wasn't run".into());
    assert!(
        st.unverified().iter().any(|(w, _)| w == "Cut short"),
        "{:?}",
        st.unverified()
    );
}

// ── egress ────────────────────────────────────────────────────────────────

#[test]
fn the_egress_allowlist_adds_this_runs_hosts_only() {
    let a = egress_hosts(
        "https://pr-7.preview.shop.example/cart",
        "https://staging.shop.example",
        false,
    );
    assert!(a.contains(&"pr-7.preview.shop.example".to_string()));
    assert!(a.contains(&"staging.shop.example".to_string()));
    assert!(a.contains(&"registry.npmjs.org".to_string()));
    assert!(!a.contains(&"registry.yarnpkg.com".to_string()));
    // Another run's preview is another run's list.
    let b = egress_hosts("https://pr-8.preview.shop.example", "", true);
    assert!(!b.contains(&"pr-7.preview.shop.example".to_string()));
    assert!(b.contains(&"registry.yarnpkg.com".to_string()));
    // The app in the sandbox needs no host of its own.
    let c = egress_hosts("http://localhost:5173", "http://127.0.0.1:4000", false);
    assert!(!c.iter().any(|h| h == "localhost" || h == "127.0.0.1"));
    assert_eq!(
        host_of("https://user:pw@Pr-7.Preview.example:8443/x?y"),
        Some("pr-7.preview.example".into())
    );
    // The command installs CoderHelm's pinned browser and tools, never the
    // repository's.
    let cmd = command();
    assert!(cmd.contains(&format!("playwright@{}", crate::preview::PLAYWRIGHT)));
    assert!(cmd.contains("tesseract.js@7.0.0") && cmd.ends_with("node driver.mjs"));
}

// ── the driver's contract ─────────────────────────────────────────────────

#[test]
fn the_config_matches_the_golden_the_drivers_own_test_reads() {
    let got = config().to_json();
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(GOLDEN);
    if std::env::var("UPDATE_GOLDEN").is_ok() {
        std::fs::write(&path, format!("{got}\n")).unwrap();
    }
    let want = std::fs::read_to_string(&path).unwrap();
    assert_eq!(
        got.trim(),
        want.trim(),
        "regenerate with UPDATE_GOLDEN=1, then rerun fixture.e2e.mjs"
    );
}

#[test]
fn the_recorded_run_reads_as_each_criterions_two_sides() {
    let st = state(false);
    assert_eq!(st.criteria.len(), 3);
    let cart = &st.criteria[0];
    assert_eq!(cart.verdict(), Verdict::Shown, "{cart:?}");
    assert!(
        cart.head.video.ends_with(".mp4?raw=true"),
        "{}",
        cart.head.video
    );
    assert!(cart.head.gif.ends_with(".gif?raw=true"));
    assert!(cart
        .head
        .assertions
        .iter()
        .all(|a| a.desktop.starts_with("https://")));
    let order = &st.criteria[1];
    assert_eq!(order.verdict(), Verdict::Shown, "{order:?}");
    // The password typed into a masked field is in the trace: it never
    // leaves, and that is said.
    assert!(order.head.trace.is_empty());
    assert!(
        st.dropped
            .iter()
            .any(|d| d.contains("trace") && d.contains("masked field")),
        "{:?}",
        st.dropped
    );
    assert!(matches!(st.criteria[2].verdict(), Verdict::Unverified(w) if w.contains("mail job")));
    assert_eq!(st.head_side.how, How::Preview);
    assert_eq!(st.base_side.how, How::Staging);
}

// ── the pull request ──────────────────────────────────────────────────────

#[test]
fn the_pr_block_has_a_before_and_after_table_and_one_gif_per_criterion() {
    let st = state(false);
    let b = present::block(&st, "https://app.coderhelm.example/runs/detail?id=r1").unwrap();
    // Written out for a look at how GitHub renders it, when asked.
    if let Ok(p) = std::env::var("UI_PROOF_BLOCK_OUT") {
        std::fs::write(p, &b).unwrap();
    }
    assert!(b.starts_with(HEADING));
    assert!(
        b.contains("Checked on `abc1234`: this pull request on the preview, `main` on staging."),
        "{b}"
    );
    assert!(
        b.contains("**Before \u{b7} `main` on staging**")
            && b.contains("**After \u{b7} this pull request on the preview**")
            && b.contains("[whole page](https://"),
        "{b}"
    );
    assert!(b.contains("Works now: broken on `main`, works on this pull request."));
    assert_eq!(b.matches("alt=\"The deciding moment:").count(), 2, "{b}");
    assert!(b.contains("[run page](https://app.coderhelm.example/runs/detail?id=r1)"));
    assert!(b.contains("**Couldn't check:**"));
    assert!(
        b.contains("\"The order email is sent once\": it can't be shown in a browser"),
        "{b}"
    );
    // Only https images: a path that wasn't kept shows no image.
    assert!(!b.contains("src=\"s0/"));
    // No screen: no block.
    let none = State {
        head: "abc".into(),
        screen: false,
        why: "the change touches no screen".into(),
        ..Default::default()
    };
    assert!(present::block(&none, "").is_none());
}

#[test]
fn the_check_is_neutral_by_default_red_only_when_required_and_says_what_wasnt_verified() {
    let st = state(false);
    assert_eq!(present::conclusion(&st), "neutral");
    let body = present::check_body(&st, "https://app.coderhelm.example/runs/detail?id=r1");
    assert_eq!(body["name"], CHECK_NAME);
    let summary = body["output"]["summary"].as_str().unwrap();
    // Written out for a look at how GitHub shows the check, when asked.
    if let Ok(p) = std::env::var("UI_PROOF_CHECK_OUT") {
        let title = body["output"]["title"].as_str().unwrap_or("");
        std::fs::write(p, format!("{title}\n{summary}")).unwrap();
    }
    assert!(summary.contains("**Couldn't check:**"));
    assert!(summary.contains("mail job"), "{summary}");
    assert!(summary.contains("UI proof required"));
    // Required: a criterion not verified turns it red.
    let req = state(true);
    assert_eq!(present::conclusion(&req), "failure");
    // Required and every criterion passing: green, and it says nothing was
    // left unverified only when that is true.
    let mut all = state(true);
    all.criteria.truncate(2);
    all.cut.clear();
    all.dropped.clear();
    assert_eq!(present::conclusion(&all), "success");
    assert!(present::summary(&all, "").contains("Couldn't check:** nothing"));
    // A head that couldn't be reached says why.
    let mut gone = state(false);
    for c in &mut gone.criteria {
        c.head = Leg {
            ran: false,
            why: "no preview for this head and `npm run dev` printed no address".into(),
            ..Default::default()
        };
    }
    let s = present::summary(&gone, "");
    assert!(s.contains("printed no address"), "{s}");
    assert_eq!(present::title(&gone), "None of the 3 could be checked.");
}

#[test]
fn the_coder_gets_the_failing_assertion_and_the_heads_frames() {
    let mut st = state(false);
    st.criteria[0].head.assertions[2].passed = Some(false);
    st.criteria[0].head.assertions[2].error = "it is still visible".into();
    let items = present::coder_items(&st);
    assert_eq!(items.len(), 1);
    assert!(
        items[0].contains("\"The cart shows one total line\" failed: it is still visible"),
        "{}",
        items[0]
    );
    assert!(
        items[0].contains("https://github.com/acme/shop/blob/"),
        "{}",
        items[0]
    );
}

// ── redaction ─────────────────────────────────────────────────────────────

#[test]
fn masks_cover_passwords_private_marks_and_the_teams_hidden_fields() {
    let m = redact::mask_selectors(&redact::hidden_fields(&[vec!["users.loyalty_id".into()]]));
    assert!(m.contains(&"input[type=\"password\" i]".to_string()));
    assert!(m.contains(&"[data-private]".to_string()));
    assert!(m.contains(&"input[name*=\"loyalty_id\" i]".to_string()));
    assert!(m.contains(&"input[autocomplete*=\"email\" i]".to_string()));
    // A name can't break out of its selector.
    let odd = redact::mask_selectors(&["a\"]),body{".into()]);
    assert!(odd.iter().all(|s| !s.contains("body{")), "{odd:?}");
}

#[test]
fn ocr_text_drops_a_frame_for_a_held_value_a_real_email_or_a_phone() {
    let held = redact::held_values("X-Preview-Bypass: bypass-7f3a9c\nX-Other: ok");
    assert!(held.contains(&"bypass-7f3a9c".to_string()));
    assert!(!held.contains(&"ok".to_string()));
    assert!(redact::hit("token bypass-7f3a9c shown", &held)
        .unwrap()
        .contains("secret"));
    assert!(redact::hit("Write to jane.doe@shopmail.io", &[])
        .unwrap()
        .contains("email"));
    assert_eq!(redact::hit("Signed in as buyer@example.com", &[]), None);
    assert!(redact::hit("Call (555) 010-0199", &[])
        .unwrap()
        .contains("phone"));
    assert_eq!(
        redact::hit("Total $1,234.56 on 2026-12-20 10:45", &[]),
        None
    );
    // A frame the driver dropped is named, and its address is gone.
    let r: Value = serde_json::from_str(RESULTS).unwrap();
    let mut leak = r.clone();
    leak["scenarios"][0]["sides"]["head"]["assertions"][2]["desktop"] = json!("");
    leak["dropped"] = json!(["the desktop frame of \"The cart shows one total line\" (\"The cart shows one total line\" on the head): an email address still showed after masking"]);
    let cfg = config();
    let got = driver::read(&leak, &cfg);
    assert!(got.legs[0].0.assertions[2].desktop.is_empty());
    let (s, none, _) = scenarios();
    let mut crit = driver::proofs(&s, &got, &none);
    driver::link(&mut crit, &|p| {
        Some(format!("https://github.com/acme/shop/blob/c/{p}?raw=true"))
    });
    assert!(crit[0].head.assertions[2].desktop.is_empty());
    let st = State {
        head: "abc".into(),
        screen: true,
        criteria: crit,
        dropped: got.dropped,
        ..Default::default()
    };
    assert!(present::summary(&st, "").contains("an email address still showed after masking"));
}

// ── when it runs ──────────────────────────────────────────────────────────

#[test]
fn it_runs_once_per_head_after_the_preview_settles_on_a_visible_change() {
    assert!(due("", "abc", true, true));
    assert!(!due("", "abc", false, true));
    assert!(!due("", "abc", true, false));
    let done = State {
        head: "abc".into(),
        reader: READER,
        ..Default::default()
    }
    .to_json();
    assert!(!due(&done, "abc", true, true));
    assert!(due(&done, "def", true, true));
    let old = State {
        head: "abc".into(),
        reader: 0,
        ..Default::default()
    }
    .to_json();
    assert!(due(&old, "abc", true, true));
}

#[test]
fn the_app_map_says_which_screens_a_change_reaches() {
    let graph = json!({
        "coderhelm": {"repos": {"shop": "acme/shop"}},
        "files": [{"p": "shop/apps/shop/src/cart/Totals.tsx"}, {"p": "shop/apps/shop/src/cart/CartPage.tsx"}],
        "screens": [{"id": "s1", "url": "/cart", "name": "Cart", "file": "shop/apps/shop/src/cart/CartPage.tsx"}],
        "links": [{"a": "f:shop/apps/shop/src/cart/CartPage.tsx", "b": "f:shop/apps/shop/src/cart/Totals.tsx", "k": "import"}]
    });
    // A component the cart page renders reaches the cart screen.
    let r = screens::reach(
        Some(&graph),
        "acme/shop",
        &["apps/shop/src/cart/Totals.tsx".into()],
    );
    assert_eq!(r.screens.len(), 1);
    assert_eq!(r.screens[0].url, "/cart");
    assert_eq!(
        screens::pages(&r, &["/checkout".into()]),
        vec!["/cart".to_string(), "/checkout".to_string()]
    );
    assert!(r.line().contains("`/cart`"));
    let none = screens::reach(
        None,
        "acme/shop",
        &["services/api/src/jobs/mail.rs".into(), "README.md".into()],
    );
    assert!(!none.any());
    assert_eq!(none.line(), "the change touches no screen");
}
