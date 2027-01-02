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
    let (c, _) = criteria();
    let (written, cuts) = scenario::read(&serde_json::from_str(ANSWER).unwrap(), &c);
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
    criteria.only_kept(None, &|_| true);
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
        ..Default::default()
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
    let (c, _) = criteria();
    let bad = |steps: Value| {
        let v = json!({"scenarios": [{"criterion": 2, "steps": steps}]});
        scenario::read(&v, &c[..2]).0.remove(1)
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
}

#[test]
fn no_check_is_made_up_for_a_criterion_and_the_writers_reason_stays() {
    // The plan names a page and what it asserts for each: still no check.
    let card = ep::Criterion {
        text: "[ ] The delivery note is a solid card".into(),
        page: Some("/cart".into()),
        visible: true,
    };
    let one = [card];
    let why = |v: Value| match scenario::read(&v, &one).0.remove(0) {
        Written::No(why) => why,
        Written::Ok(s) => panic!("{s:?}"),
    };
    assert_eq!(
        why(json!({"scenarios": []})),
        "no scenario was written for it"
    );
    assert_eq!(
        why(
            json!({"scenarios": [], "skipped": [{"criterion": 1, "why": "a rounded corner has no text"}]})
        ),
        "it can't be shown in a browser: a rounded corner has no text"
    );
    assert_eq!(
        why(json!({"scenarios": [], "unwritten": "the model gave no answer"})),
        "the model gave no answer"
    );
    let none = vec![(
        one[0].text.clone(),
        "/cart".into(),
        why(json!({"scenarios": []})),
    )];
    let proof = driver::proofs(&[], &driver::Results::default(), &none)
        .0
        .remove(0);
    assert!(
        matches!(proof.verdict(), Verdict::Unverified(w) if w == "no scenario was written for it")
    );
    assert_eq!(proof.criterion, "The delivery note is a solid card");
}

#[test]
fn a_scenario_that_looks_for_the_plans_prose_is_taken_out() {
    let map = ep::parse_map(
        "## Criteria map\n- The delivery note is a card | page: /cart | e2e: e2e/cart.spec.ts › card | asserts: a solid card with the set radius and outline, and \"Delivery is free over $40\" in it\n",
    );
    let c = ep::criteria_or_map("Delivery note", "", &[], &map);
    let looks_for = |text: &str| {
        json!({"scenarios": [{"criterion": 1, "steps": [
            {"do": "goto", "path": "/cart"},
            {"do": "expect", "target": {"by": "role", "role": "heading", "name": "Your cart"}, "says": "The cart opens"},
            {"do": "expect", "target": {"by": "text", "text": text}, "says": "The card shows"}
        ]}]})
    };
    let after = |text: &str, diff: &str| {
        let code = scenario::Code {
            patches: diff,
            ..Default::default()
        };
        let (w, _) = scenario::read(&looks_for(text), &c);
        scenario::without_prose(w, &c, &map, &code).remove(0)
    };
    let prose = "solid card with the set radius";
    assert!(
        matches!(after(prose, "+ <section>"), Written::No(w) if w.contains("the plan's own words"))
    );
    // Nor is it on the page because the change took it out.
    assert!(matches!(
        after(prose, "- <p>Solid card with the set radius</p>"),
        Written::No(_)
    ));
    // What the code prints, what the plan quotes and a short name stay.
    assert!(matches!(
        after(prose, "+ <p>Solid card with the set radius</p>"),
        Written::Ok(_)
    ));
    assert!(matches!(
        after("Delivery is free over $40", "+ <section>"),
        Written::Ok(s) if s.film
    ));
    assert!(matches!(after("Delivery note", ""), Written::Ok(_)));
    // The writer is told before it writes.
    assert!(scenario::SYSTEM.contains("they say what to check, not what the page reads"));
}

#[test]
fn a_criterion_never_shows_its_checkbox() {
    for (raw, want) in [
        ("[ ] One total line", "One total line"),
        ("- [x] One total line", "One total line"),
        ("* [X]  One total line ", "One total line"),
        ("One [x] line", "One [x] line"),
        ("-5 degrees shows", "-5 degrees shows"),
    ] {
        assert_eq!(plain(raw), want);
    }
    // One kept from before, and one being recorded.
    let old = r#"{"head": "abc", "screen": true, "criteria": [{"criterion": "[ ] One total line"}],
        "scenarios": [{"criterion": "[x] One total line", "page": "/cart", "steps": []}]}"#;
    let st = State::from_json(old).unwrap();
    assert_eq!(st.criteria.0[0].criterion, "One total line");
    assert_eq!(st.scenarios[0].criterion, "One total line");
    // The writer reads it without, and so does the scenario it writes.
    let c = [ep::Criterion {
        text: "[ ] One total line".into(),
        page: Some("/cart".into()),
        visible: true,
    }];
    let code = scenario::Code::default();
    assert!(scenario::prompt(&c, &[], &[], false, &code).contains("1. One total line"));
    let v = json!({"scenarios": [{"criterion": 1, "steps": [
        {"do": "goto", "path": "/cart"},
        {"do": "expect", "target": {"by": "text", "text": "Total"}, "says": "The total shows"},
        {"do": "expect", "target": {"by": "text", "text": "Subtotal"}, "state": "hidden", "says": "One line"}
    ]}]});
    assert!(
        matches!(&scenario::read(&v, &c).0[0], Written::Ok(s) if s.criterion == "One total line")
    );
}

// ── asked for by one person ───────────────────────────────────────────────

fn failing_state(alone: bool) -> State {
    let mut st = State {
        alone,
        video: alone,
        asked_by: "a@example.com".into(),
        ..state(false)
    };
    st.criteria.0[0].head.assertions[2].passed = Some(false);
    st
}

#[test]
fn a_video_asked_for_where_the_proof_is_off_shows_what_it_found_and_starts_nothing() {
    use crate::preview_access::{PreviewAccess, Proof};
    use decision::Description;
    let ask = Ask::default();
    let on = PreviewAccess {
        proof: Proof::Screenshots,
        ..Default::default()
    };
    // "Required" alone is still off.
    let required_off = PreviewAccess {
        ui_proof_required: true,
        ..Default::default()
    };
    assert!(super::alone(None, Some(&ask)) && super::alone(Some(&required_off), Some(&ask)));
    assert!(!super::alone(Some(&on), Some(&ask)) && !super::alone(None, None));

    let st = failing_state(true);
    assert_eq!(st.rows_to_show()[0].verdict, "fails");
    assert!(Decision::of(&st).coder().is_empty());
    assert_eq!(Decision::of(&st).description(), Description::OwnBlock);
    assert_eq!(present::conclusion(&st), "neutral");
    let all = format!(
        "{}\n{}\n{}",
        present::title(&st),
        present::summary(&st, "https://app.example/r"),
        present::block(&st, "https://app.example/r").unwrap()
    );
    assert!(all.contains("Didn't work on this pull request"), "{all}");
    assert!(all.contains("nothing else follows from it"), "{all}");
    assert!(
        !all.contains("is fixing") && !all.contains("still broken") && !all.contains("fixes what"),
        "{all}"
    );
    // The setting on: the same failure goes to the coder, asked for or not.
    let st = failing_state(false);
    assert!(Decision::of(&st).coder().len() == 1, "{st:?}");
    assert!(present::tally(&st).contains("still broken"));
}

#[test]
fn a_video_asked_for_alone_is_no_proof_a_merge_waits_for_unless_it_passed() {
    let now = 1000;
    let st = failing_state(true).resettled(true, now).unwrap();
    assert!(!st.alone && st.again_at == now, "made anew: {st:?}");
    let mut good = State {
        alone: true,
        ..state(false)
    };
    good.criteria.0.truncate(2);
    let good = good.resettled(true, now).unwrap();
    assert!(good.required && !good.alone && good.limit.is_empty());
    assert_eq!(present::conclusion(&good), "success");
}

// ── a look at the page ────────────────────────────────────────────────────

fn looked_state() -> State {
    let mut cfg = Config::new(vec![], sides(), &[], crate::preview_access::Kind::None);
    cfg.look = Some(driver::Look {
        page: "/cart".into(),
    });
    let side = |name: &str, secs: f32| {
        json!({"ran": true, "why": "", "video": format!("s0/{name}/video.mp4"), "film_secs": secs,
            "assertions": [{"says": "Scroll to what changed", "passed": null, "desktop": format!("s0/{name}/look.png")}]})
    };
    let got = driver::read(
        &json!({"scenarios": [], "look": {"sides": {"head": side("head", 6.0), "base": side("base", 5.0)}}}),
        &cfg,
    );
    State {
        head: "abc1234def".into(),
        base_ref: "main".into(),
        screen: true,
        alone: true,
        video: true,
        head_side: got.head,
        base_side: got.base,
        criteria: driver::proofs(
            &[],
            &driver::Results::default(),
            &[(
                "[ ] The note is a card".into(),
                "/cart".into(),
                "it can't be shown in a browser: a corner has no text".into(),
            )],
        ),
        look: got.look,
        reader: READER,
        ..Default::default()
    }
}

#[test]
fn with_nothing_to_check_the_video_is_a_look_at_the_page_and_claims_nothing() {
    let st = looked_state();
    let url = "https://app.coderhelm.example/runs/detail?id=r1";
    let block = present::block(&st, url).unwrap();
    assert!(
        block.contains("**[Watch it before and after the change (5 seconds and 6 seconds)]("),
        "{block}"
    );
    assert!(
        block.contains("Opened on `abc1234`: this pull request on the preview, `main` on staging."),
        "{block}"
    );
    assert!(
        block.contains("only a look at the page: it doesn't say whether the change works"),
        "{block}"
    );
    // What couldn't be checked is said once, with its reason.
    assert_eq!(block.matches("a corner has no text").count(), 1, "{block}");
    assert_eq!(
        present::title(&st),
        "A look at /cart: nothing could be checked."
    );
    assert_eq!(present::conclusion(&st), "neutral");
    let all = format!("{block}\n{}", present::summary(&st, url));
    for no in [
        "Passed", "Failed", "broken", "Works ", "works on", "work on", "[ ]",
    ] {
        assert!(!all.contains(no), "{no}: {all}");
    }
    // Its media are kept and served like any other's.
    assert_eq!(driver::media_paths(&st.look).len(), 4);
    let mut gone = st.clone();
    driver::only_kept(&mut gone.look, &|_| false);
    assert!(gone.looked().is_none());
    assert!(
        gone.unverified()
            .iter()
            .any(|(w, why)| w == "A look at `/cart`" && why.contains("no video")),
        "{:?}",
        gone.unverified()
    );
    // Something was checked: the checks speak, not the look.
    let checked = State {
        look: st.look.clone(),
        ..state(false)
    };
    assert!(checked.looked().is_none());
    assert!(present::tally(&checked).contains("checked:"));
    // It takes no finished proof's place, and is kept beside it.
    let done = State {
        head: st.head.clone(),
        ..state(false)
    };
    let (kept, replaced) = settle(Some(&done), st.clone());
    assert!(!replaced && kept.criteria == done.criteria && kept.look == st.look);
    // The kept one failed while the setting was on. It is off now, and the
    // ask that made nothing new starts nothing from it either.
    let failed = State {
        head: st.head.clone(),
        ..failing_state(false)
    };
    assert_eq!(Decision::of(&failed).coder().len(), 1);
    let (kept, _) = settle(Some(&failed), st.clone());
    assert!(Decision::of(&kept).coder().is_empty());
}

#[test]
fn a_look_opens_a_page_the_change_touches() {
    let v = |l: &[&str]| l.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    let page = |t: &[&str], n: &[&str]| screens::look_page(&v(t), &v(n));
    assert_eq!(page(&["/", "/cart"], &["/cart"]).unwrap(), "/cart");
    assert_eq!(page(&["/orders/[id]", "/orders"], &[]).unwrap(), "/orders");
    assert_eq!(page(&["/orders/:id"], &["/cart"]).unwrap(), "/cart");
    assert_eq!(page(&["/orders/[id]"], &[]), None);
}

#[test]
fn only_the_proofs_own_block_changes_in_a_description() {
    let body = "Lead.\n\n### Verification\n\n| Check | Result |\n|---|---|\n| test | passed |\n\n<details>\n<summary>More</summary>\n\nNotes\n</details>\n\n<!-- coderhelm:x -->";
    let once = present::with_block(body, "### UI proof\n\nOne.\n- a");
    assert_eq!(
        once,
        body.replace(
            "\n\n<details>",
            "\n\n### UI proof\n\nOne.\n- a\n\n<details>"
        )
    );
    // Replaced, never twice, and everything around it stays.
    let two = present::with_block(&once, "### UI proof\n\nTwo.");
    assert_eq!(two, once.replace("One.\n- a", "Two."));
    assert_eq!(present::with_block(&two, ""), body);
    assert_eq!(present::with_block(body, ""), body);
    // A description of a person's own: at its end.
    assert_eq!(
        present::with_block("Hello.\n\n<!-- x -->", "### UI proof\n\nOne."),
        "Hello.\n\n### UI proof\n\nOne.\n\n<!-- x -->"
    );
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
        in_code: Vec::new(),
        in_base: Vec::new(),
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
    let (w, cuts) = scenario::read(&json!({"scenarios": []}), &many);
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
    let cart = &st.criteria.0[0];
    assert_eq!(cart.verdict(), Verdict::Shown, "{cart:?}");
    // Only the flow that proves the change is filmed.
    assert!(cart.head.video.is_empty());
    assert!(cart
        .head
        .assertions
        .iter()
        .all(|a| media::name_ok(&a.desktop)));
    let order = &st.criteria.0[1];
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
    assert!(matches!(st.criteria.0[2].verdict(), Verdict::Unverified(w) if w.contains("mail job")));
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
    still.criteria.only_kept(None, &|n| !n.ends_with(".mp4"));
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
    all.criteria.0.truncate(2);
    all.cut.clear();
    all.dropped.clear();
    assert_eq!(present::conclusion(&all), "success");
    assert!(present::summary(&all, "").contains("Couldn't check:** nothing"));
    // A head that couldn't be reached says why.
    let mut gone = state(false);
    for c in &mut gone.criteria.0 {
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
    st.criteria.0[0].head.assertions[2].passed = Some(false);
    st.criteria.0[0].head.assertions[2].error = "it is still visible".into();
    let items = Decision::of(&st).coder().to_vec();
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
    crit.only_kept(None, &|_| true);
    assert!(crit.0[0].head.assertions[2].desktop.is_empty());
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
    let due = |stored: &str, head: &str, settled| super::due(stored, head, settled, false, false);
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
    assert!(super::due(&done.to_json(), "abc", true, true, false));
    // One being recorded is left alone, until it must have been cut off.
    let at = |mins: i64| State {
        recording: true,
        at: (chrono::Utc::now() - chrono::Duration::minutes(mins)).to_rfc3339(),
        ..done.clone()
    };
    assert!(!due(&at(5).to_json(), "abc", true));
    assert!(!super::due(&at(5).to_json(), "abc", true, true, false));
    assert!(due(&at(30).to_json(), "abc", true));
}

#[test]
fn a_simulators_proof_from_before_the_update_still_stands() {
    let app = State {
        head: "abc".into(),
        screen: true,
        reader: READER - 1,
        head_side: Side {
            how: How::Simulator,
            ..Default::default()
        },
        ..Default::default()
    };
    assert!(!due(&app.to_json(), "abc", true, false, false));
    assert!(due(&app.to_json(), "def", true, false, false));
}

/// An update makes no pull request's proof again by itself, except one that
/// was said to fail without what shows it.
#[test]
fn an_older_readings_result_stands_unless_it_was_a_failure() {
    let kept = |passed: Option<bool>| {
        let mut head = missed();
        head.opened = false;
        head.assertions[0].held = Held::Nowhere;
        head.assertions[0].passed = passed;
        State {
            head: "abc".into(),
            screen: true,
            screens: "f1".into(),
            criteria: vec![CriterionProof {
                criterion: "One total".into(),
                head,
                ..Default::default()
            }]
            .into(),
            reader: READER - 1,
            ..Default::default()
        }
        .to_json()
    };
    for passed in [Some(true), None] {
        let json = kept(passed);
        assert!(!due(&json, "abc", true, false, false), "{passed:?}");
        let st = State::from_json(&json).unwrap();
        assert!(still_good(&st, "def", false, "f1", false));
    }
    let failed = State::from_json(&kept(Some(false))).unwrap();
    assert!(failed.doubted && Decision::of(&failed).coder().is_empty());
    // Written back in between, it is still to be made again.
    let again = failed.to_json();
    assert!(due(&again, "abc", true, false, false));
    let again = State::from_json(&again).unwrap();
    assert!(!still_good(&again, "def", false, "f1", false));
    assert!(!again.settled_on_simulator("abc"));
    // Tried again, and nothing could be checked this time either: that was
    // its one try, until a new push.
    let tried = |required: bool, limit: &str| {
        let new = State {
            head: "abc".into(),
            screen: true,
            why: "the browser didn't start".into(),
            limit: limit.into(),
            required,
            reader: READER,
            ..Default::default()
        };
        let (st, replaced) = settle(Some(&again), new);
        assert!(!replaced && st.criteria.len() == 1);
        State::from_json(&st.to_json()).unwrap().to_json()
    };
    let rests = tried(false, "");
    assert!(!due(&rests, "abc", true, false, false));
    assert!(due(&rests, "def", true, false, false));
    assert!(!due(&tried(true, ""), "abc", true, false, false));
    assert!(!due(&tried(false, "used up"), "abc", true, false, false));
    // A limit is no try where a merge waits for it.
    assert!(due(&tried(true, "used up"), "abc", true, false, false));
}

fn waits(red: &[&str], unfinished: &[&str]) -> Waits {
    let v = |l: &[&str]| l.iter().map(|s| s.to_string()).collect();
    Waits {
        red: v(red),
        unfinished: v(unfinished),
    }
}

#[test]
fn a_wait_for_the_other_checks_is_said_once_and_holds_with_its_reason_past_the_hour() {
    let red = waits(&["test"], &["deploy"]);
    let step = |kept: Option<&Wait>, w: &Waits, now: i64| wait_step(kept, "abc", w, now, true);
    let first = step(None, &red, 1000).unwrap();
    assert!(!first.over && first.since == 1000);
    let b = present::wait_body(&first, "");
    assert_eq!(b["status"], "in_progress");
    assert_eq!(
        b["output"]["title"],
        "Waiting for test to pass and deploy to finish"
    );
    // The same again says nothing; another reason is said, the clock kept.
    assert_eq!(step(Some(&first), &red, 1600), None);
    let moved = step(Some(&first), &waits(&[], &["deploy"]), 1600).unwrap();
    assert!(moved.since == 1000 && !moved.over);
    // A look that read nothing new has nothing to do before the hour is up,
    // unless the setting changed.
    assert!(moved.rests("abc", false, 1600, true));
    assert!(!moved.rests("abc", false, 1600, false));
    assert!(!moved.rests("abc", true, 1600, true) && !moved.rests("def", false, 1600, true));
    let end = 1000 + WAIT_SECS;
    assert!(!moved.rests("abc", false, end, true) && moved.past(end));
    // Past it, the merge is still held, and the title says why.
    let over = step(Some(&moved), &moved.waits, end).unwrap();
    let b = present::wait_body(&over, "");
    assert_eq!(
        (b["status"].as_str(), b["conclusion"].as_str()),
        (Some("completed"), Some("failure"))
    );
    assert!(b["output"]["title"]
        .as_str()
        .unwrap()
        .contains("deploy to finish"));
    let said = b["output"]["summary"].as_str().unwrap();
    assert!(said.contains("Open deploy on GitHub") && said.contains("Required to merge"));
    assert!(over.rests("abc", false, end + 9, true) && !over.rests("abc", true, end + 9, true));
    assert_eq!(step(Some(&over), &over.waits, end + 9), None);
    // A red check run again changes what it waits for, never that it holds.
    let again = step(Some(&over), &waits(&["test"], &["merge gate"]), end + 9).unwrap();
    assert_eq!(present::wait_body(&again, "")["conclusion"], "failure");
    // Not required any more: the same wait lets go.
    let free = wait_step(Some(&over), "abc", &over.waits, end + 9, false).unwrap();
    let b = present::wait_body(&free, "");
    assert_eq!(
        (b["status"].as_str(), b["conclusion"].as_str()),
        (Some("completed"), Some("neutral"))
    );
    // A new head starts its own hour.
    assert!(
        !wait_step(Some(&over), "def", &red, end + 9, true)
            .unwrap()
            .over
    );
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
    assert_eq!(claim_key("abc", None), claim_key("abc", None));
    assert_ne!(claim_key("abc", None), claim_key("def", None));
    assert_ne!(claim_key("abc", None), claim_key("abc", Some(&ask)));
}

#[test]
fn a_proof_cut_off_is_started_again_without_being_counted_again() {
    let there = |key: &str, tries: u8, made: u32| Claimed {
        key: key.into(),
        at: 1000,
        tries,
        made,
    };
    let late = 1000 + RECORDING_SECS;
    assert_eq!(there("a", 1, 1).turned("a", 10, 1500), Turned::Busy);
    assert_eq!(there("a", 1, 1).turned("a", 10, late), Turned::Again);
    // Also when it was the last one the pull request gets.
    assert_eq!(there("a", 1, 10).turned("a", 10, late), Turned::Again);
    assert_eq!(
        there("a", MAX_TRIES, 1).turned("a", 10, late),
        Turned::GaveUp
    );
    assert_eq!(there("a", 1, 10).turned("b", 10, late), Turned::Used);
    assert_eq!(there("a", 1, 9).turned("b", 10, late), Turned::Busy);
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
    let still_good = |b: &State, screens: &str, video: bool| {
        super::still_good(b, "the next head", false, screens, video)
    };
    assert!(still_good(&before, &a, false));
    assert!(!still_good(&before, &other, false));
    assert!(!still_good(&before, "", false));
    // Somebody asked: the proof this head already has isn't the answer, all
    // of it checked or not. An earlier head's may be.
    assert!(!super::still_good(&before, &before.head, true, &a, false));
    assert!(super::still_good(&before, "the next head", true, &a, false));
    // It has no video and one is wanted now.
    assert!(!still_good(&before, &a, true));
    // It failed: the push may be the fix, whatever it touches.
    let mut failed = before.clone();
    failed.criteria.0[0].head.assertions[0].passed = Some(false);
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
fn a_limit_stops_it_says_so_and_holds_only_where_the_proof_is_required() {
    let now = chrono::Utc::now();
    let st = State {
        head: "abc1234def".into(),
        screen: true,
        limit: "the team has used its 10 UI proofs for today".into(),
        reader: READER,
        ..Default::default()
    };
    assert_eq!(present::conclusion(&st), "neutral");
    assert!(present::block(&st, "")
        .unwrap()
        .contains("Nothing was made: the team has used its 10"));
    assert!(present::summary(&st, "").contains("10 UI proofs for today"));
    assert!(!due(&st.to_json(), &st.head, true, false, false));
    // Required, it holds with its reason, and is tried again at its time.
    let held = State {
        required: true,
        again_at: now.timestamp() + 600,
        ..st.clone()
    };
    assert_eq!(present::conclusion(&held), "failure");
    assert!(present::title(&held).contains("10 UI proofs for today"));
    let said = present::summary(&held, "");
    assert!(said.contains("tries again by itself") && said.contains("Required to merge"));
    for asked in [false, true] {
        assert!(!due(&held.to_json(), &held.head, true, asked, false));
    }
    let then = State {
        again_at: now.timestamp() - 1,
        ..held.clone()
    };
    assert!(due(&then.to_json(), &then.head, true, false, false));
    // The pull request's own limit isn't tried again.
    let used = State {
        again_at: 0,
        ..held
    };
    assert!(!due(&used.to_json(), &used.head, true, false, false));
    assert_eq!((max_per_pr(false), max_per_pr(true)), (3, 10));
}

/// A proof of one head in every state a run can keep.
fn every_result(required: bool) -> Vec<(&'static str, State)> {
    let all = state(required);
    let with = |passed: bool| {
        let mut s = all.clone();
        s.criteria.0.truncate(1);
        for a in &mut s.criteria.0[0].head.assertions {
            a.passed = Some(passed);
        }
        s
    };
    let none = State {
        criteria: Proofs::default(),
        ..all.clone()
    };
    let limit = |again_at: i64| State {
        limit: "a limit".into(),
        again_at,
        ..none.clone()
    };
    let mut blind = with(true);
    blind.criteria.0[0].head.ran = false;
    blind.criteria.0[0].head.assertions.clear();
    blind.criteria.0[0].head.why = "the page asked for a sign-in".into();
    vec![
        ("passed", with(true)),
        ("failed", with(false)),
        ("some", all.clone()),
        ("blind", blind),
        (
            "no screen",
            State {
                screen: false,
                why: "the change touches no screen".into(),
                ..none.clone()
            },
        ),
        (
            "no label",
            State {
                screen: required,
                why: format!(
                    "{}ui-proof` label to run it on a simulator",
                    expo::LABEL_MISSING
                ),
                ..none.clone()
            },
        ),
        (
            "cut off",
            State {
                why: "the recording was cut off twice before it finished".into(),
                ..none.clone()
            },
        ),
        ("limit for now", limit(i64::MAX)),
        ("limit for good", limit(0)),
        (
            "recording",
            State {
                recording: true,
                at: chrono::Utc::now().to_rfc3339(),
                ..none.clone()
            },
        ),
        (
            "off",
            State {
                off: true,
                screen: false,
                ..none
            },
        ),
    ]
}

fn lets_through(check: &Value) -> bool {
    check["status"] == "completed"
        && ["neutral", "success"].contains(&check["conclusion"].as_str().unwrap_or(""))
}

/// The proof itself says the merge may go: a finished one of the head with
/// every criterion passing, or no screen to check.
fn passed(st: &State) -> bool {
    st.finished(&st.head)
        && (st.no_screen()
            || (!st.criteria.is_empty() && st.criteria.0.iter().all(|c| c.verdict().passes())))
}

/// Every row of (required, what the run keeps of this head, what a look
/// finds next, a limit, an ask): where the proof is required, no check is
/// neutral or green without a finished proof of that head that passes, and
/// nothing but another finished proof touches a finished one's.
#[test]
fn where_the_proof_is_required_only_a_passed_one_lets_a_merge_through() {
    let head = state(true).head;
    let mut rows = 0;
    for required in [true, false] {
        let mut kept: Vec<(&str, Option<State>)> = vec![("nothing", None)];
        // Also what was kept before the setting changed.
        for was in [true, false] {
            for (name, st) in every_result(was) {
                let now = st.resettled(required, 1).unwrap_or(st);
                assert!(now.required == required || now.recording, "{name}");
                kept.push((name, Some(now)));
            }
        }
        let wait = |over: bool, said: bool| Wait {
            head: head.clone(),
            since: 1,
            waits: waits(&["test"], &["deploy"]),
            over,
            said,
        };
        for (name, before) in &kept {
            let before = before.as_ref();
            let stands = before.is_some_and(|k| k.finished(&head));
            // What is on the head while nothing happens.
            let mut check = before
                .filter(|k| !k.recording)
                .map(|k| present::check_body(k, ""));
            let holds = |what: &str, check: &Option<Value>, st: Option<&State>| {
                let free = check.as_ref().is_some_and(lets_through);
                assert!(
                    !required || !free || st.is_some_and(passed),
                    "{name}, {what}: {check:?}"
                );
            };
            holds("kept", &check, before);
            for asked in [false, true] {
                // The wait for the other checks, in its hour and after it.
                for over in [false, true] {
                    let w = wait(over, required && !stands);
                    let said = present::on_head(before, present::Next::Waits(&w), "");
                    assert!(!(stands && said.is_some()), "{name}: a wait wrote over it");
                    assert_eq!(said.is_some(), required && !stands, "{name}");
                    holds("waits", &said.clone().or(check.clone()), before);
                    if said.is_some() {
                        check = said;
                    }
                    rows += 1;
                }
                // It starts, and everything that can come of it.
                for (next, new) in every_result(required) {
                    if new.recording {
                        let said = present::on_head(before, present::Next::Starts(&new), "");
                        assert!(!(stands && said.is_some()), "{name}: a start wrote over it");
                        holds("starts", &said.or(check.clone()), before);
                        rows += 1;
                        continue;
                    }
                    // Required and off is no setting a repository can have.
                    if new.off {
                        continue;
                    }
                    let new = State {
                        asked_by: if asked { "a@example.com" } else { "" }.into(),
                        ..new
                    };
                    let (after, replaced) = settle(before, new.clone());
                    if stands && !new.finished(&head) {
                        assert!(!replaced && !after.not_made.is_empty(), "{name}, {next}");
                        let same = State {
                            not_made: String::new(),
                            made: before.unwrap().made,
                            ..after.clone()
                        };
                        assert_eq!(Some(&same), before, "{name}, {next}");
                        assert_eq!(
                            present::on_head(before, present::Next::Is(&new), ""),
                            None,
                            "{name}, {next}"
                        );
                    } else {
                        assert!(replaced && after == new, "{name}, {next}");
                    }
                    let said = replaced
                        .then(|| present::on_head(None, present::Next::Is(&after), ""))
                        .flatten();
                    holds(next, &said.or(check.clone()), Some(&after));
                    rows += 1;
                }
            }
        }
    }
    assert!(rows > 500, "{rows}");
}

#[test]
fn a_changed_setting_frees_a_held_head_and_holds_one_without_a_proof() {
    for (name, st) in every_result(true) {
        let free = st.resettled(false, 1).unwrap();
        assert!(lets_through(&present::check_body(&free, "")), "{name}");
        assert_eq!(free.resettled(false, 1), None, "{name}");
    }
    for (name, st) in every_result(false) {
        if st.recording {
            assert_eq!(st.resettled(true, 1), None);
            continue;
        }
        let held = st.resettled(true, 1).unwrap();
        let through = lets_through(&present::check_body(&held, ""));
        assert_eq!(through, passed(&held), "{name}");
        // Read while nothing waited for it, "no screen" is no proof.
        assert_eq!(through, name == "passed", "{name}");
        // One that made nothing because none was needed is made next, by a
        // browser or on a simulator.
        let made_nothing = [
            "no screen",
            "no label",
            "off",
            "limit for now",
            "limit for good",
        ];
        if made_nothing.contains(&name) {
            assert!(due(&held.to_json(), &held.head, true, false, false));
            assert!(!held.settled_on_simulator(&held.head), "{name}");
        }
    }
}

/// The check written again from what the run keeps is the one the run's state
/// stands for: never neutral or green where the kept state holds.
#[test]
fn a_check_written_again_says_what_the_run_keeps() {
    for required in [true, false] {
        for (name, st) in every_result(required) {
            let head = st.head.clone();
            let body = present::kept_body(Some(&st), None, &head, "").unwrap();
            // Required and off is no setting a repository can have.
            assert!(
                !required || st.off || !lets_through(&body) || passed(&st),
                "{name}"
            );
            assert!(required || lets_through(&body), "{name}");
            // Another head's is not this one's.
            assert_eq!(present::kept_body(Some(&st), None, "def", ""), None);
            let w = Wait {
                head: head.clone(),
                since: 1,
                waits: waits(&["test"], &[]),
                over: false,
                said: required,
            };
            let body = present::kept_body(Some(&st), Some(&w), &head, "").unwrap();
            if st.finished(&head) {
                assert_eq!(body, present::check_body(&st, ""), "{name}");
            } else {
                assert_eq!(body, present::wait_body(&w, ""), "{name}");
            }
        }
    }
    let mark = unsaid_mark("abc", 5_000);
    assert_eq!(unsaid_since(&mark, "abc"), Some(5_000));
    assert_eq!(unsaid_since(&mark, "def"), None);
    assert_eq!(unsaid_since("", ""), None);
}

#[test]
fn a_repository_on_a_simulator_has_no_browsers_proof_due_whatever_is_kept() {
    let old = State {
        head: "abc".into(),
        screen: true,
        reader: READER - 1,
        why: "no Expo access token is saved for the repository".into(),
        ..Default::default()
    };
    for stored in [String::new(), old.to_json()] {
        assert!(due(&stored, "abc", true, false, false));
        assert!(!due(&stored, "abc", true, false, true));
        // An ask is due, to be answered.
        assert!(due(&stored, "abc", true, true, true));
    }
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
    let (c, _) = criteria();
    let (written, _) = scenario::read(&serde_json::from_str(ANSWER).unwrap(), &c);
    let code = |text: &str| {
        let screens = vec![("src/Checkout.tsx".to_string(), text.to_string())];
        let code = scenario::Code {
            screens: &screens,
            ..Default::default()
        };
        scenario::unfounded(&written, &code)
    };
    assert!(code("Email Password <button>Place  order</button>").is_empty());
    let g = code("Email Password <button>Buy now</button>");
    assert_eq!(g, vec![(2, "Place order".to_string())]);
    assert!(scenario::rewrite(&g).contains("criterion 2: \"Place order\""));
    // A button the change took out is asked about; one another file holds isn't.
    let gone = scenario::Code {
        patches: " Email Password\n-<button>Place order</button>\n",
        ..Default::default()
    };
    assert_eq!(scenario::unfounded(&written, &gone), g);
    let missing = gone.missing(&written);
    assert!(missing.contains(&"Place order".to_string()), "{missing:?}");
    let changed = Default::default();
    let mut search = scenario::Search::new(missing, &changed);
    search.file("locales/en.json", r#"{"pay": "Place order"}"#);
    let found = scenario::Code {
        elsewhere: search.found(),
        ..gone
    };
    assert!(scenario::unfounded(&written, &found).is_empty());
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
        assert_eq!(filmed(&scenario::read(&v, &c).0), MAX_FILMS);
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
    // A page that is deleted is a page the change touches.
    let file = |p: &str, status: &str| (p.to_string(), status.to_string(), String::new());
    let gone = screens::reach_of(
        Some(&graph),
        "acme/shop",
        &[file("apps/shop/src/cart/CartPage.tsx", "removed")],
    );
    assert!(gone.any() && gone.screens[0].url == "/cart");
    // A list GitHub cut off may leave a page out.
    let many = |n: usize| -> Vec<_> {
        (0..n)
            .map(|i| file(&format!("services/api/src/{i}.rs"), "modified"))
            .collect()
    };
    let full = screens::reach_of(None, "acme/shop", &many(screens::LISTED_FILES));
    assert!(full.any() && full.line().contains("more than the 300 files"));
    assert!(!screens::reach_of(None, "acme/shop", &many(screens::LISTED_FILES - 1)).any());
}

// ── the evidence a "fails" takes ──────────────────────────────────────────

/// A head whose one check failed with all the evidence.
fn missed() -> Leg {
    Leg {
        ran: true,
        opened: true,
        assertions: vec![Assertion {
            says: "The total shows".into(),
            passed: Some(false),
            held: Held::Code,
            phone_passed: Some(false),
            ..Default::default()
        }],
        ..Default::default()
    }
}

#[test]
fn a_failure_needs_a_page_that_opened_every_host_and_something_real_to_look_for() {
    let of = |head: Leg| CriterionProof {
        criterion: "One total".into(),
        head,
        ..Default::default()
    };
    assert!(matches!(of(missed()).verdict(), Verdict::Fails(f) if f.held() == Held::Code));
    let mut closed = missed();
    closed.opened = false;
    let mut away = missed();
    away.unreached = vec!["pictures.fernway.example".into()];
    let mut building = missed();
    building.waiting = vec!["GET /api/cart".into()];
    let broke = |other| {
        let mut leg = missed();
        leg.broke = vec![Broke {
            asked: "GET /api/cart".into(),
            status: 502,
            other,
        }];
        leg
    };
    // The change's own doing: the same request went well without it.
    assert!(matches!(
        of(broke(Other::Fine)).verdict(),
        Verdict::Fails(_)
    ));
    let mut unreal = missed();
    unreal.assertions[0].held = Held::Nowhere;
    for (leg, says) in [
        (closed, "wasn't seen to open"),
        (away, "pictures.fernway.example"),
        (building, "still building"),
        (broke(Other::Same), "502 to `GET /api/cart` on both sides"),
        (broke(Other::Unknown), "nothing shows whether"),
        (unreal, "neither in the code nor on the page"),
    ] {
        let c = of(leg);
        assert!(
            matches!(c.verdict(), Verdict::Unverified(w) if w.contains(says)),
            "{c:?}"
        );
        // Nothing follows from it, and it never reads as failed.
        let st = State {
            head: "abc1234".into(),
            screen: true,
            criteria: vec![c].into(),
            ..Default::default()
        };
        assert!(Decision::of(&st).coder().is_empty());
        let st = State::from_json(&st.to_json()).unwrap();
        let a = &st.criteria.0[0].head.assertions[0];
        assert!(a.passed.is_none() && a.phone_passed.is_none() && a.error.contains(says));
        let block = present::block(&st, "").unwrap();
        assert!(!block.contains("Failed") && block.contains(says), "{block}");
    }
    // "Broken before the change" takes the same of the base.
    let mut passed = missed();
    passed.assertions[0].passed = Some(true);
    let mut before = missed();
    let both = |base: &Leg| CriterionProof {
        head: passed.clone(),
        base: base.clone(),
        ..Default::default()
    };
    assert_eq!(both(&before).verdict(), Verdict::Shown);
    before.unreached = vec!["pictures.fernway.example".into()];
    assert!(matches!(both(&before).verdict(), Verdict::HeadOnly(_)));
}

#[test]
fn a_check_is_grounded_when_the_code_holds_what_it_looks_for() {
    let screens = [(
        "src/Cart.tsx".to_string(),
        "<h1>Your cart</h1><p>Total {money(sum)}</p><p>You can&apos;t pay yet</p>".to_string(),
    )];
    let code = scenario::Code {
        screens: &screens,
        before: &screens,
        patches: "+ navigate(`/orders/${id}`)\n- <b>Delivery is free</b>",
        ..Default::default()
    };
    let sides = |step: Value| {
        let mut s = vec![scenario::Scenario {
            criterion: "One".into(),
            page: "/cart".into(),
            steps: vec![
                scenario::Step::Goto {
                    path: "/cart".into(),
                },
                serde_json::from_value(step).unwrap(),
            ],
            film: false,
            in_code: vec![],
            in_base: vec![],
        }];
        scenario::ground(&mut s, &code);
        assert_eq!(
            (s[0].in_code.len(), s[0].in_base.len()),
            (1, 1),
            "one for each check"
        );
        (s[0].in_code[0], s[0].in_base[0])
    };
    let held = |step: Value| sides(step).0;
    let text =
        |t: &str| held(json!({"do": "expect", "target": {"by": "text", "text": t}, "says": "x"}));
    for t in ["Your cart", "Total $42.00", "You can't pay yet"] {
        assert!(text(t), "{t}");
    }
    // What the change took out is on the base alone, what it added on the head.
    assert_eq!(
        sides(
            json!({"do": "expect", "target": {"by": "text", "text": "Delivery is free"}, "says": "x"})
        ),
        (false, true)
    );
    assert_eq!(
        sides(json!({"do": "expect_url", "contains": "/orders/", "says": "x"})),
        (true, false)
    );
    for t in ["a solid card with the set radius", "Your carts", "$42.00"] {
        assert!(!text(t), "{t}");
    }
    assert!(held(
        json!({"do": "expect_url", "contains": "/orders/", "says": "x"})
    ));
    assert!(!held(
        json!({"do": "expect_url", "contains": "/thanks", "says": "x"})
    ));
    // A role without a name is only ever found on the page.
    assert!(!held(
        json!({"do": "expect", "target": {"by": "role", "role": "button"}, "says": "x"})
    ));
    // Both the element's name and the text in it.
    assert!(!held(
        json!({"do": "expect", "target": {"by": "text", "text": "Total"}, "text": "sold out", "says": "x"})
    ));
}

/// The driver makes a look only when no criterion has a verdict, and the look
/// is shown only then: both decide by the same cases (`driver.test.mjs` reads
/// them too).
#[test]
fn the_driver_and_the_decision_agree_on_what_has_a_verdict() {
    let cases: Value = serde_json::from_str(include_str!(
        "../../../worker/ui_proof/fixture/verdicts.json"
    ))
    .unwrap();
    for c in cases.as_array().unwrap() {
        let results = json!({"sides": {}, "scenarios": [{"sides": {"head": c["head"], "base": {"skipped": true}}}]});
        let mut cfg = config();
        cfg.scenarios.truncate(1);
        let (head, base) = driver::read(&results, &cfg).legs.remove(0);
        let proof = CriterionProof {
            head,
            base,
            ..Default::default()
        };
        let has = !matches!(proof.verdict(), Verdict::Unverified(_));
        assert_eq!(json!(has), c["verdict"], "{}", c["name"]);
    }
}

/// A video that isn't there says why, on the pull request too.
#[test]
fn a_missing_video_says_why() {
    let mut st = state(false);
    let c = st.criteria.0.iter_mut().find(|c| c.filmed()).unwrap();
    (c.head.film_secs, c.base.film_secs) = (6.0, 0.0);
    c.base.video.clear();
    c.base.no_video = "it went the same way there".into();
    let name = c.head.video.clone();
    let said = present::block(&st, "https://app.example/r").unwrap();
    assert!(
        said.contains("There is no video before the change: it went the same way there."),
        "{said}"
    );
    st.criteria.only_kept(None, &|n| n != name);
    let c = st.criteria.0.iter().find(|c| !c.base.no_video.is_empty());
    assert_eq!(c.unwrap().head.no_video, "its file couldn't be kept");
}

#[test]
fn a_medium_is_known_by_its_proof_its_scenario_and_its_side() {
    for ok in [
        "m2-s0/head/video.mp4",
        "m12-look/base/look.png",
        "s0/head/a0-desktop.png",
    ] {
        assert!(media::name_ok(ok), "{ok}");
    }
    for no in [
        "m-s0/head/video.mp4",
        "mx-s0/head/video.mp4",
        "m2-/head/video.mp4",
        "m2-s/head/video.mp4",
        "m2-s0/other/video.mp4",
        "m2-s0/head/../video.mp4",
        "m2-s0/head/run.sh",
    ] {
        assert!(!media::name_ok(no), "{no}");
    }
    // Two proofs of one head never share a name.
    assert_ne!(media::take(1), media::take(2));
}
