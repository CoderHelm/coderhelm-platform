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
}

/// The made-up shop's pull request on GitHub, as the watch finds it.
struct Github {
    /// The description, with a person's own words.
    body: String,
    checks: Vec<serde_json::Value>,
    /// Every call that isn't a read.
    wrote: Vec<String>,
    /// Done once, when the change is read.
    meanwhile: Option<Box<dyn FnOnce() + Send>>,
}

const TEAM: &str = "TEAM#fernway";
const RUN: &str = "01KTESTUIPROOFASKED0000000";
const HEAD: &str = "abc1234def5678900000000000000000000000ab";
const MAIN: &str = "1111111111111111111111111111111111111111";
const SCREEN: &str = "app/cart/page.tsx";
/// A person wrote this after CoderHelm built the description of an older head.
const EDITED: &str = "Ready for a look on Friday.\n\nI tried the cart by hand.\n\n<!-- coderhelm:built-for 2222222222222222 -->";

fn on_github(w: &mut Github, method: &str, path: &str, sent: &[u8]) -> (u16, serde_json::Value) {
    let p = path.split_once('?').map_or(path, |(p, _)| p);
    if p.ends_with("/access_tokens") {
        return (
            201,
            json!({"token": "t", "expires_at": "2099-01-01T00:00:00Z"}),
        );
    }
    let sent: serde_json::Value = serde_json::from_slice(sent).unwrap_or_default();
    if method != "GET" {
        w.wrote.push(format!("{method} {p} {sent}"));
    }
    let rest = p
        .trim_start_matches('/')
        .splitn(4, '/')
        .nth(3)
        .unwrap_or("");
    let rest: Vec<&str> = rest.split('/').collect();
    let file = |t: &str| {
        use base64::Engine;
        let b = base64::engine::general_purpose::STANDARD.encode(t);
        (
            200,
            json!({"type": "file", "encoding": "base64", "content": b, "sha": "f1", "size": t.len()}),
        )
    };
    match (method, rest.as_slice()) {
        ("PATCH", ["pulls", "7"]) => {
            if let Some(b) = sent["body"].as_str() {
                w.body = b.to_string();
            }
            (200, json!({}))
        }
        ("GET", ["pulls", "7"]) => (
            200,
            json!({"number": 7, "title": "One total line", "state": "open", "merged": false,
                   "draft": false, "mergeable": true, "mergeable_state": "clean", "body": w.body,
                   "commits": 1, "changed_files": 1, "user": {"login": "coderhelm[bot]"},
                   "head": {"sha": HEAD, "ref": "cart-total"}, "base": {"sha": MAIN, "ref": "main"}}),
        ),
        ("GET", ["git", "ref", ..]) => (200, json!({"object": {"sha": MAIN}})),
        ("GET", ["compare", ..]) => (
            {
                if let Some(f) = w.meanwhile.take() {
                    f();
                }
                200
            },
            json!({"status": "ahead", "merge_base_commit": {"sha": MAIN}, "commits": [],
                   "files": [{"filename": SCREEN, "status": "modified",
                              "patch": "@@ -3 +3 @@\n-<p>Subtotal</p>\n+<p>Total $42.00</p>"}]}),
        ),
        ("GET", ["contents", "app", "cart", "page.tsx"]) => file(
            "export default () => <main>\n<h1>Your cart</h1>\n<p>Total $42.00</p>\n<button>Place order</button>\n{done && <h1>Order placed</h1>}\n</main>\n",
        ),
        ("GET", ["git", "trees", ..]) => (
            200,
            json!({"truncated": false, "tree": [{"path": SCREEN, "mode": crate::clients::git_mode::FILE, "type": "blob", "sha": "f1"}]}),
        ),
        ("GET", ["commits", _, "check-runs"]) => {
            (200, json!({"total_count": w.checks.len(), "check_runs": w.checks}))
        }
        ("POST", ["check-runs"]) => {
            let mut made = sent.clone();
            made["id"] = json!(w.checks.len() + 1);
            w.checks.push(made.clone());
            (201, made)
        }
        ("PATCH", ["check-runs", id]) => {
            let id: u64 = id.parse().expect("a number");
            let one = w.checks.iter_mut().find(|c| c["id"] == id);
            let one = one.expect("a check there is");
            for (k, v) in sent.as_object().into_iter().flatten() {
                one[k] = v.clone();
            }
            (200, one.clone())
        }
        _ => (404, json!({"message": "Not Found"})),
    }
}

/// One look of the watch at that pull request, its preview up, with a proof
/// due: what a person asked for where the setting is `off`, or the
/// repository's own. The sandbox finds the order button broken. What the run
/// keeps of the proof, GitHub after it, and the messages sent.
async fn one_look(
    repo: &'static str,
    off: bool,
) -> (State, std::sync::Arc<std::sync::Mutex<Github>>, Vec<String>) {
    let (st, world, sent, _) = one_look_while(repo, off, None).await;
    (st, world, sent)
}

/// The same, with the setting changed to `then` while the sandbox runs; and
/// what the driver was given.
async fn one_look_while(
    repo: &'static str,
    off: bool,
    then: Option<&'static str>,
) -> (
    State,
    std::sync::Arc<std::sync::Mutex<Github>>,
    Vec<String>,
    serde_json::Value,
) {
    use crate::replay_local;
    use std::sync::{Arc, Mutex};
    // A process makes one proof at a time and leaves the others to their next
    // look, so the looks here take turns.
    static TURN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let _turn = TURN.lock().await;
    let aws = crate::fake_aws::start().await;
    let world = Arc::new(Mutex::new(Github {
        body: EDITED.into(),
        checks: vec![],
        wrote: vec![],
        meanwhile: None,
    }));
    let there = world.clone();
    let http = replay_local::github(Arc::new(move |method: &str, path: &str, sent: &[u8]| {
        on_github(&mut there.lock().unwrap(), method, path, sent)
    }))
    .await;
    let state = crate::fake_aws_state::state_with(&aws.url, http, &replay_local::self_signed().0);
    let key = format!("replay-{repo}");
    replay_local::serve_model(
        &key,
        Arc::new(|_: &serde_json::Value| replay_local::streamed(&answer().to_string())),
    )
    .await;
    aws.store.put(
        "settings",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("SETTINGS#MODEL_PROVIDER")),
            ("api_key", json!(key)),
        ],
    );
    let full = format!("fernway/{repo}");
    aws.store.put(
        "settings",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!(common::preview_access::sk(&full))),
            ("repo", json!(full)),
            ("kind", json!("none")),
            ("ui_proof", json!(if off { "off" } else { "video" })),
        ],
    );
    let preview = common::preview::State {
        head: HEAD.into(),
        stage: common::preview::Stage::Checked,
        url: "https://pr-7.preview.fernway.example".into(),
        looked_at: chrono::Utc::now().to_rfc3339(),
        reader: common::preview::READER,
        ..Default::default()
    };
    let mut row = vec![
        ("team_id", json!(TEAM)),
        ("run_id", json!(RUN)),
        ("status", json!("completed")),
        ("repo", json!(full)),
        ("title", json!("One total line")),
        (
            "ticket_body",
            json!("## Acceptance criteria\n- The cart shows one total line\n- Place order opens the order page\n"),
        ),
        ("pr_number", json!(7)),
        ("ticket_id", json!("SHOP-7")),
        ("ticket_source", json!("github")),
        ("issue_number", json!(7)),
        ("branch", json!("cart-total")),
        ("installation_id", json!(7)),
        ("base_branch", json!("main")),
        ("created_at", json!("2026-06-02T09:00:00Z")),
        ("updated_at", json!(chrono::Utc::now().to_rfc3339())),
        (common::preview::FIELD, json!(preview.to_json())),
    ];
    let ask = json!({"by": "ana@fernway.example", "at": "2026-06-02T10:00:00Z"}).to_string();
    if off {
        row.push((common::ui_proof::ASK_FIELD, json!(ask)));
    } else {
        // The criteria's own tests were run on this head before, so what goes
        // to the coder now is the UI proof's.
        let done = common::e2e_proof::Proof {
            criterion: "The cart shows one total line".into(),
            record: common::ci_repro::Record {
                head: HEAD.into(),
                ..Default::default()
            },
            ..Default::default()
        };
        row.push((
            common::e2e_proof::FIELD,
            json!(common::e2e_proof::to_json(&[done])),
        ));
    }
    aws.store.put("runs", &row);
    // The sandbox hands out what the driver wrote.
    let store = Arc::downgrade(&aws.store);
    let given = Arc::new(Mutex::new(serde_json::Value::Null));
    let (saw, name) = (given.clone(), full.clone());
    aws.store.run_builds(move |_| {
        if let Some(level) = then {
            store.upgrade().unwrap().put(
                "settings",
                &[
                    ("pk", json!(TEAM)),
                    ("sk", json!(common::preview_access::sk(&name))),
                    ("repo", json!(name)),
                    ("kind", json!("none")),
                    ("ui_proof", json!(level)),
                ],
            );
        }
        let packed =
            crate::passes::skill_run::pack(&[("results.json".into(), results().to_string())]);
        let key = format!("{RUN}-ui-proof-{}", &HEAD[..12]);
        let (source, _, out) = crate::clients::sandbox::script_keys(&key);
        let source = store.upgrade().unwrap().object("sandbox", &source).unwrap();
        let mut files = tar::Archive::new(flate2::read::GzDecoder::new(source.body.as_slice()));
        for f in files.entries().unwrap() {
            let f = f.unwrap();
            if f.path().unwrap().ends_with("config.json") {
                *saw.lock().unwrap() = serde_json::from_reader(f).unwrap();
            }
        }
        store
            .upgrade()
            .unwrap()
            .put_object("sandbox", &out, packed.unwrap());
        (
            0,
            "===CODERHELM_SCRIPT_START===\nCODERHELM_SCRIPT_END exit=0".into(),
        )
    });
    let read = || async {
        let got = state
            .dynamo
            .get_item()
            .table_name("runs")
            .key("team_id", crate::passes::attr_s(TEAM))
            .key("run_id", crate::passes::attr_s(RUN))
            .send()
            .await
            .unwrap();
        got.item.unwrap()
    };
    let c = crate::passes::pr_watch::candidate_of(&read().await).expect("a run to look at");
    let github = crate::clients::github::GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        7,
        &state.http,
    )
    .unwrap();
    Box::pin(crate::passes::pr_watch::look(&state, &github, &c)).await;
    let now = read().await;
    let st = now
        .get(common::ui_proof::FIELD)
        .and_then(|v| v.as_s().ok())
        .and_then(|s| State::from_json(s))
        .unwrap_or_else(|| panic!("no proof kept: {:#?}", world.lock().unwrap().wrote));
    assert!(!now.contains_key(common::ui_proof::ASK_FIELD), "answered");
    assert_eq!(
        aws.store.builds().len(),
        1,
        "one sandbox build, the proof's"
    );
    let given = given.lock().unwrap().clone();
    (st, world, aws.store.sent(), given)
}

/// Minutes go by while the sandbox runs. What was found is decided under the
/// setting as it is then, and the media are named after this proof.
#[test]
fn the_setting_is_read_again_once_the_proof_is_there() {
    crate::replay_local::deep(|| async {
        let (st, world, sent, given) = one_look_while("cart-turned-off", false, Some("off")).await;
        assert!(st.off && st.criteria.is_empty(), "{st:#?}");
        // No round for the coder. That the pull request may be ready now is
        // asked, as nothing waits for a proof any more.
        assert!(
            sent.iter().all(|m| m.contains("\"type\":\"mark_ready\"")),
            "{sent:?}"
        );
        assert!(!world.lock().unwrap().body.contains("Failed:"));
        assert_eq!(st.made, 1);
        assert_eq!(given["take"], common::ui_proof::media::take(st.made));
        // Turned on since: what was asked for alone counts as any other's.
        let (st, _, _, _) = one_look_while("cart-turned-on", true, Some("video")).await;
        assert!(!st.off && !st.alone, "{st:#?}");
        assert_eq!(st.rows_to_show()[1].verdict, "fails");
    });
}

/// The same for an app proved on a simulator.
#[test]
fn a_simulators_setting_is_read_again_too() {
    crate::replay_local::deep(|| async {
        for (repo, turned_off) in [("app-on", false), ("app-turned-off", true)] {
            let st = one_simulator_look(repo, turned_off).await;
            assert_eq!(st.off, turned_off, "{st:#?}");
            assert_eq!(
                st.why.contains("turned off while"),
                turned_off,
                "{}",
                st.why
            );
        }
    });
}

/// One simulator proof of the shop's app. It ends at the access token nobody
/// saved; before that, where `turned_off`, a person turns it off.
async fn one_simulator_look(repo: &'static str, turned_off: bool) -> State {
    use crate::replay_local;
    use std::sync::{Arc, Mutex};
    let aws = crate::fake_aws::start().await;
    let full = format!("fernway/{repo}");
    let (store, name) = (Arc::downgrade(&aws.store), full.clone());
    let set = move |when: &str| {
        let e = json!({"repo": name, "when": when, "slug": "shop"}).to_string();
        store.upgrade().unwrap().put(
            "settings",
            &[
                ("pk", json!(TEAM)),
                ("sk", json!(common::ui_proof::expo::sk(&name))),
                ("expo_proof", json!(e)),
            ],
        );
    };
    set("always");
    let meanwhile: Option<Box<dyn FnOnce() + Send>> = if turned_off {
        Some(Box::new(move || set("off")))
    } else {
        None
    };
    let world = Arc::new(Mutex::new(Github {
        body: EDITED.into(),
        checks: vec![json!({"id": 1, "name": "test", "status": "completed",
                            "conclusion": "success", "app": {"slug": "github-actions"}})],
        wrote: vec![],
        meanwhile,
    }));
    let there = world.clone();
    let http = replay_local::github(Arc::new(move |method: &str, path: &str, sent: &[u8]| {
        on_github(&mut there.lock().unwrap(), method, path, sent)
    }))
    .await;
    let state = crate::fake_aws_state::state_with(&aws.url, http, &replay_local::self_signed().0);
    aws.store.put(
        "runs",
        &[
            ("team_id", json!(TEAM)),
            ("run_id", json!(RUN)),
            ("status", json!("completed")),
            ("repo", json!(full)),
            ("title", json!("One total line")),
            (
                "ticket_body",
                json!("## Acceptance criteria\n- The cart shows one total line\n"),
            ),
            ("pr_number", json!(7)),
            ("installation_id", json!(7)),
            ("created_at", json!("2026-06-02T09:00:00Z")),
            ("updated_at", json!(chrono::Utc::now().to_rfc3339())),
        ],
    );
    let msg = common::messages::ExpoProofMessage {
        team_id: TEAM.into(),
        run_id: RUN.into(),
        asked: false,
        waited: 0,
        missed: 0,
        person: None,
    };
    Box::pin(crate::passes::ui_proof_expo::run(&state, &msg)).await;
    let rows = aws.store.rows("runs");
    let kept = rows[0][common::ui_proof::FIELD].as_str();
    kept.and_then(State::from_json)
        .unwrap_or_else(|| panic!("no proof kept: {rows:#?}"))
}

/// The whole way, on a pull request whose description a person edited and no
/// look has built again since: the asker gets the result, and the person's
/// words, the open items and the coder are left alone.
#[test]
fn an_ask_where_it_is_off_changes_nothing_but_its_own_result() {
    crate::replay_local::deep(|| async {
        let (st, world, sent) = one_look("cart-asked", true).await;
        assert_eq!(st.rows_to_show()[1].verdict, "fails", "{st:#?}");
        assert!(st.alone && !st.required);
        let w = world.lock().unwrap();
        assert!(w
            .body
            .starts_with("Ready for a look on Friday.\n\nI tried the cart by hand."));
        assert!(w.body.contains(common::ui_proof::HEADING), "{}", w.body);
        assert!(w.body.contains("built-for 2222222222222222"), "{}", w.body);
        assert!(sent.is_empty(), "nothing is queued: {sent:?}");
        for call in &w.wrote {
            assert!(
                call.contains("/check-runs")
                    || call.starts_with("PATCH /repos/fernway/cart-asked/pulls/7 "),
                "{call}"
            );
        }
        let edits = w.wrote.iter().filter(|c| c.contains("/pulls/7 ")).count();
        assert_eq!(edits, 1, "{:#?}", w.wrote);
    });
}

/// The same finding where the repository has it on: built again, and sent to
/// the coder.
#[test]
fn the_same_finding_where_it_is_on_goes_to_the_coder() {
    crate::replay_local::deep(|| async {
        let (st, world, sent) = one_look("cart-on", false).await;
        assert_eq!(st.rows_to_show()[1].verdict, "fails", "{st:#?}");
        assert!(!st.alone);
        let w = world.lock().unwrap();
        assert!(!w.body.contains("built-for 2222222222222222"), "{}", w.body);
        assert!(
            sent.iter().any(|m| m.contains("\"type\":\"resume\"")),
            "{sent:?}"
        );
    });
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
