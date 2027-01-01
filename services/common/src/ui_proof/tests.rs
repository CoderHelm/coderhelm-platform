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
    driver::only_kept(&mut criteria, &|_| true);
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
    let code = scenario::Code {
        screens: &[("src/Cart.tsx".into(), "<h1>Your cart</h1>".into())],
        diff: "+ <p>Total</p>",
    };
    let p = scenario::prompt(&c, &map, &["/cart".into()], true, &code);
    assert!(p.contains("<screen file=\"src/Cart.tsx\">") && p.contains("Your cart"));
    assert!(p.contains("already signed in"), "{p}");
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
    // Inside the sandbox's own wait.
    const { assert!(BUDGET.wall_ms < 12 * 60_000) };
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
        film: false,
    })
    .unwrap();
    assert_eq!(s.steps.len(), MAX_STEPS);
    assert!(cut.unwrap().contains("after the 12th were left out"));
    // Eight criteria: five past the third aren't run, and that is said.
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
            .any(|c| c.contains("5 criteria past the first 3")),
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
    let cmd = setup_command(&Allowed { video: false });
    // Pictures alone install no video encoder.
    assert!(!cmd.contains("ffmpeg") && setup_command(&Allowed { video: true }).contains(ENCODER));
    assert!(cmd.contains(&format!("playwright@{}", crate::preview::PLAYWRIGHT)));
    assert!(cmd.contains("tesseract.js@7.0.0"));
    // On its own, before the driver, and no package's script runs.
    assert!(cmd.contains("--ignore-scripts") && !cmd.contains("driver.mjs"));
    assert!(!COMMAND.contains("npm") && !COMMAND.contains("npx"));
    assert_eq!(
        setup_stopped("x\nthe browser couldn't be downloaded\nThe script's setup failed (exit 1)"),
        Some("the browser couldn't be downloaded".into())
    );
    assert_eq!(setup_stopped("all good"), None);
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
    // Only the flow that proves the change is filmed.
    assert!(cart.head.video.is_empty());
    assert!(cart
        .head
        .assertions
        .iter()
        .all(|a| media::name_ok(&a.desktop)));
    let order = &st.criteria[1];
    assert_eq!(order.verdict(), Verdict::Shown, "{order:?}");
    assert!(order.head.video.ends_with("video.mp4") && order.head.film_secs > 0.0);
    // The base failed it, so its video shows the change too.
    assert!(!order.base.video.is_empty());
    // What a masked password field gets is said without it.
    let does = &order.head.assertions[0].does;
    assert!(
        does.iter().any(|d| d.starts_with("Type a made-up value")),
        "{does:?}"
    );
    assert!(!does.concat().contains("made-up-pass"));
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
fn the_pr_block_says_what_was_checked_and_links_the_video_with_no_picture_of_the_app() {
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
        b.contains("**[Watch it before and after the change ("),
        "{b}"
    );
    assert!(
        b.contains("](https://app.coderhelm.example/runs/detail?id=r1#ui-proof)**"),
        "{b}"
    );
    assert!(b.contains("Works now: broken on `main`, works on this pull request."));
    assert!(b.contains("\n   - Passed: The order is placed"), "{b}");
    assert!(b.contains("**Couldn't check:**"));
    assert!(
        b.contains("\"The order email is sent once\": it can't be shown in a browser"),
        "{b}"
    );
    // GitHub can't promise who sees a file: it gets none, and no name of one.
    for no in ["<img", "![", ".png", ".mp4", ".zip", "github.com"] {
        assert!(!b.contains(no), "{no}: {b}");
    }
    // Pictures only: the run page is still linked, no video is promised.
    let mut still = state(false);
    driver::only_kept(&mut still.criteria, &|n| !n.ends_with(".mp4"));
    let b = present::block(&still, "https://app.coderhelm.example/r").unwrap();
    assert!(
        b.contains("The pictures are on the [run page]") && !b.contains("Watch"),
        "{b}"
    );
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
fn the_coder_gets_the_failing_assertion_and_the_steps() {
    let mut st = state(false);
    st.criteria[0].head.assertions[2].passed = Some(false);
    st.criteria[0].head.assertions[2].error = "it is still visible".into();
    let items = present::coder_items(&st);
    assert_eq!(items.len(), 1);
    assert!(
        items[0].contains("\"The cart shows one total line\" failed: it is still visible")
            && items[0].contains("the scenario: Open `/cart`"),
        "{}",
        items[0]
    );
    assert!(!items[0].contains("https://"), "{}", items[0]);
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
    driver::only_kept(&mut crit, &|_| true);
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
    let due = |stored: &str, head: &str, settled| super::due(stored, head, settled, false);
    assert!(due("", "abc", true));
    assert!(!due("", "abc", false));
    let done = State {
        head: "abc".into(),
        reader: READER,
        ..Default::default()
    };
    assert!(!due(&done.to_json(), "abc", true));
    assert!(due(&done.to_json(), "def", true));
    // Asked for a video: made even for a head that is settled, not twice at
    // once.
    assert!(super::due(&done.to_json(), "abc", true, true));
    let old = State {
        reader: 0,
        ..done.clone()
    };
    assert!(due(&old.to_json(), "abc", true));
    // One being recorded is left alone, until it must have been cut off.
    let at = |mins: i64| State {
        recording: true,
        at: (chrono::Utc::now() - chrono::Duration::minutes(mins)).to_rfc3339(),
        ..done.clone()
    };
    assert!(!due(&at(5).to_json(), "abc", true));
    assert!(!super::due(&at(5).to_json(), "abc", true, true));
    assert!(due(&at(30).to_json(), "abc", true));
}

#[test]
fn a_simulators_proof_from_before_the_update_still_stands() {
    let app = State {
        head: "abc".into(),
        screen: true,
        reader: expo::READER,
        head_side: Side {
            how: How::Simulator,
            ..Default::default()
        },
        ..Default::default()
    };
    assert!(app.reader < READER, "made by the reading before");
    assert!(!due(&app.to_json(), "abc", true, false));
    assert!(due(&app.to_json(), "def", true, false));
    // A browser's of that reading is made again.
    let web = State {
        head_side: Side {
            how: How::Preview,
            ..Default::default()
        },
        ..app
    };
    assert!(due(&web.to_json(), "abc", true, false));
}

fn waits(red: &[&str], unfinished: &[&str]) -> Waits {
    let v = |l: &[&str]| l.iter().map(|s| s.to_string()).collect();
    Waits {
        red: v(red),
        unfinished: v(unfinished),
    }
}

#[test]
fn a_wait_for_the_other_checks_is_said_once_ends_after_an_hour_and_always_says_why() {
    let red = waits(&["test"], &["deploy"]);
    let first = wait_step(None, "abc", &red, 1000).unwrap();
    assert!(!first.over && first.since == 1000);
    let b = present::wait_body(&first, "");
    assert_eq!(b["status"], "in_progress");
    assert_eq!(
        b["output"]["title"],
        "Waiting for test to pass and deploy to finish"
    );
    // The same again says nothing; another reason is said, the clock kept.
    assert_eq!(wait_step(Some(&first), "abc", &red, 1600), None);
    let moved = wait_step(Some(&first), "abc", &waits(&["test"], &[]), 1600).unwrap();
    assert!(moved.since == 1000 && !moved.over);
    // A look that read nothing new has nothing to do before the hour is up.
    assert!(moved.rests("abc", false, 1600));
    assert!(!moved.rests("abc", true, 1600) && !moved.rests("def", false, 1600));
    let end = 1000 + WAIT_SECS;
    assert!(!moved.rests("abc", false, end));
    // Past it, red holds the merge and says what to mend.
    let over = wait_step(Some(&moved), "abc", &moved.waits, end).unwrap();
    let b = present::wait_body(&over, "");
    assert_eq!(
        (b["status"].as_str(), b["conclusion"].as_str()),
        (Some("completed"), Some("failure"))
    );
    let said = b["output"]["summary"].as_str().unwrap();
    assert!(said.contains("Fix test") && said.contains("Required to merge"));
    assert!(over.rests("abc", false, end + 9) && !over.rests("abc", true, end + 9));
    assert_eq!(wait_step(Some(&over), "abc", &over.waits, end + 9), None);
    // One that never finishes may be waiting for this check: it lets go.
    let stuck = wait_step(Some(&over), "abc", &waits(&[], &["merge gate"]), end + 9).unwrap();
    let b = present::wait_body(&stuck, "");
    assert_eq!(b["conclusion"], "neutral");
    assert!(b["output"]["title"]
        .as_str()
        .unwrap()
        .contains("merge gate to finish"));
    // A new head starts its own hour.
    assert!(!wait_step(Some(&over), "def", &red, end + 9).unwrap().over);
}

#[test]
fn nothing_waits_for_the_check_that_waits() {
    let l = serde_json::json!({"check_runs": [
        {"name": CHECK_NAME, "status": "in_progress"},
        {"name": "test", "status": "in_progress"},
    ]});
    let left = without_waiting(l);
    assert_eq!(left["check_runs"].as_array().unwrap().len(), 1);
    assert_eq!(left["check_runs"][0]["name"], "test");
    let done = serde_json::json!({"check_runs": [{"name": CHECK_NAME, "status": "completed"}]});
    assert_eq!(without_waiting(done.clone()), done);
}

#[test]
fn a_required_proof_that_could_not_start_says_why_on_its_check() {
    let st = State {
        head: "abc1234".into(),
        required: true,
        screen: true,
        why: "add the `ui-proof` label to run it on a simulator".into(),
        ..Default::default()
    };
    assert_eq!(present::conclusion(&st), "failure");
    assert_eq!(
        present::title(&st),
        "Couldn't be checked: add the ui-proof label to run it on a simulator"
    );
}

#[test]
fn a_pull_request_is_followed_until_it_closes_its_run_ends_or_it_is_old() {
    let now = chrono::Utc::now();
    let days = |n: i64| (now - chrono::Duration::days(n)).to_rfc3339();
    let why =
        |status: &str, outcome: &str, age: i64| not_followed(status, outcome, &days(age), now);
    assert_eq!(why("completed", "", 1), None);
    assert_eq!(why("awaiting_ci", "", 1), None);
    for (status, outcome) in [("merged", ""), ("closed", ""), ("completed", "closed")] {
        assert!(why(status, outcome, 1).unwrap().contains("closed"));
    }
    assert!(why("failed", "", 1).unwrap().contains("run has ended"));
    assert!(why("completed", "", FOLLOW_DAYS)
        .unwrap()
        .contains("14 days"));
    assert_eq!(not_followed("completed", "", "", now), None);
}

#[test]
fn two_looks_at_once_name_the_same_proof() {
    let ask = Ask {
        by: "a@example.com".into(),
        at: "2027-01-01T10:00:00Z".into(),
    };
    assert_eq!(claim_key("abc", 1, None), claim_key("abc", 1, None));
    assert_ne!(claim_key("abc", 1, None), claim_key("abc", 2, None));
    assert_ne!(claim_key("abc", 1, None), claim_key("abc", 1, Some(&ask)));
}

#[test]
fn nothing_is_wanted_until_an_admin_picks_a_level_or_a_person_asks_for_one_video() {
    use crate::preview_access::{PreviewAccess, Proof};
    assert_eq!(allowed(None, None), None);
    // Saved by an earlier version, "required" on: still off.
    let old = PreviewAccess {
        ui_proof_required: true,
        ..Default::default()
    };
    assert_eq!(allowed(Some(&old), None), None);
    let pictures = PreviewAccess {
        proof: Proof::Screenshots,
        ..Default::default()
    };
    assert_eq!(
        allowed(Some(&pictures), None),
        Some(Allowed { video: false })
    );
    let ask = Ask::default();
    assert_eq!(
        allowed(Some(&pictures), Some(&ask)),
        Some(Allowed { video: true })
    );
    assert_eq!(allowed(None, Some(&ask)), Some(Allowed { video: true }));
    // Off reads as nothing at all, and never holds a merge.
    let off = State {
        head: "abc1234".into(),
        off: true,
        required: true,
        ..Default::default()
    };
    assert!(present::block(&off, "https://app.example/r").is_none());
    assert_eq!(present::conclusion(&off), "neutral");
    assert!(present::title(&off).contains("off"));
}

#[test]
fn a_push_that_leaves_the_screens_alone_keeps_the_proof() {
    let a = fingerprint(&[("src/Cart.tsx", "@@ -1,2 +1,2 @@\n ctx\n-a\n+b")]).unwrap();
    // The same change further down the file is the same change.
    let moved = fingerprint(&[("src/Cart.tsx", "@@ -9,2 +9,2 @@\n other\n-a\n+b")]).unwrap();
    assert_eq!(a, moved);
    let other = fingerprint(&[("src/Cart.tsx", "@@ -1,2 +1,2 @@\n ctx\n-a\n+c")]).unwrap();
    assert_ne!(a, other);
    // A change GitHub doesn't show counts as changed.
    assert_eq!(fingerprint(&[("src/Cart.tsx", "")]), None);
    let before = State {
        screens: a.clone(),
        ..state(false)
    };
    assert!(still_good(&before, &a, false));
    assert!(!still_good(&before, &other, false));
    assert!(!still_good(&before, "", false));
    // It has no video and one is wanted now.
    assert!(!still_good(&before, &a, true));
    // It failed: the push may be the fix, whatever it touches.
    let mut failed = before.clone();
    failed.criteria[0].head.assertions[0].passed = Some(false);
    assert!(!still_good(&failed, &a, false));
    // Its pictures are deleted.
    let gone = State {
        kept_until: "2020-01-01".into(),
        ..before.clone()
    };
    assert!(!still_good(&gone, &a, false));
    // On the new head it says which commit was looked at.
    let next = State {
        made_on: before.head.clone(),
        head: "def5678abc".into(),
        ..before
    };
    let b = present::block(&next, "").unwrap();
    assert!(
        b.contains("Checked on `abc1234` (the screens are the same on `def5678`)"),
        "{b}"
    );
}

#[test]
fn a_limit_stops_it_and_says_so_and_never_holds_a_merge() {
    let st = State {
        head: "abc1234def".into(),
        screen: true,
        required: true,
        limit: "the team has used its 10 UI proofs for today".into(),
        ..Default::default()
    };
    assert_eq!(present::conclusion(&st), "neutral");
    assert!(present::block(&st, "")
        .unwrap()
        .contains("Nothing was made: the team has used its 10"));
    assert!(present::summary(&st, "").contains("10 UI proofs for today"));
}

#[test]
fn media_are_kept_under_the_run_for_a_month_and_only_the_drivers_names_count() {
    assert_eq!(
        media::key("team-1", "r1", "abc1234def5678", "s0/head/video.mp4").unwrap(),
        "ui-proof/team-1/r1/abc1234def56/s0/head/video.mp4"
    );
    for bad in [
        "https://github.com/acme/shop/blob/c/a.png?raw=true",
        "s0/head/../../../x.png",
        "../s0/head/a.png",
        "s0/other/a.png",
        "s0/head/a.html",
        "s0/head/",
        "",
    ] {
        assert!(media::key("team-1", "r1", "abc", bad).is_none(), "{bad}");
    }
    // A team or run can't climb out of its folder.
    assert!(media::key("../x", "a/b", "abc", "s0/head/a.png")
        .unwrap()
        .starts_with("ui-proof/---x/a-b/"));
    let day: chrono::DateTime<chrono::Utc> = "2026-12-22T10:00:00Z".parse().unwrap();
    assert_eq!(media::kept_until(day), "2027-01-21");
    // The bucket's own rule deletes them, whatever the setting is by then.
    let infra = include_str!("../../../../infra/lib/storage-stack.ts");
    let rule = &infra[infra.find("prefix: \"ui-proof/\"").unwrap()..];
    assert!(rule[..120].contains(&format!("Duration.days({KEEP_DAYS})")));
}

#[test]
fn a_name_the_code_doesnt_hold_is_asked_about_once_and_one_flow_is_filmed() {
    let (c, map) = criteria();
    let (written, _) = scenario::read(&serde_json::from_str(ANSWER).unwrap(), &c, &map);
    let code = |text: &str| {
        let screens = vec![("src/Checkout.tsx".to_string(), text.to_string())];
        let code = scenario::Code {
            screens: &screens,
            diff: "",
        };
        scenario::unfounded(&written, &code)
    };
    assert!(code("Email Password <button>Place  order</button>").is_empty());
    let g = code("Email Password <button>Buy now</button>");
    assert_eq!(g, vec![(2, "Place order".to_string())]);
    assert!(scenario::rewrite(&g).contains("criterion 2: \"Place order\""));
    let filmed = |w: &[Written]| {
        w.iter()
            .filter(|w| matches!(w, Written::Ok(s) if s.film))
            .count()
    };
    assert_eq!(filmed(&written), MAX_FILMS);
    // Every scenario marked, or none: still one.
    let mut v: Value = serde_json::from_str(ANSWER).unwrap();
    for on in [true, false] {
        for s in v["scenarios"].as_array_mut().unwrap() {
            s["film"] = json!(on);
        }
        assert_eq!(filmed(&scenario::read(&v, &c, &map).0), MAX_FILMS);
    }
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
