//! The whole proof in a real headless browser, on the made-up shop in
//! `services/worker/ui_proof/fixture/shop`: the setup the sandbox runs, the
//! driver, its network behind the sandbox's own proxy, and what is decided
//! from the result. GitHub runs it ("UI proof in a real browser" in
//! `ci.yml`); it refuses to open a browser anywhere else.
//!
//! The shop takes twelve seconds to build a page the first time, longer than
//! a step may take. Its cart shows a picture and a form from hosts the
//! network doesn't allow. Nothing of that may be filmed or counted against
//! the change, and a button that really does nothing must still be caught.
//! Its other pages each have one more thing that gets in the way: a host
//! asked over plain http, a server behind it that isn't there, a socket, data
//! built after a click, a sign-in, and something private.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use serde_json::{json, Value};

use super::decision::{Decision, Description, Merge};
use super::driver::{self, Config, DriverSide, Local};
use super::scenario::{self, Written};
use super::{media, present, Allowed, CriterionProof, How, State, Verdict, READER};
use crate::e2e_proof::Criterion;

const SHOP: &str = include_str!("../../../worker/ui_proof/fixture/shop/server.mjs");
const PICTURES: &str = "pictures.fernway.example";
const FORMS: &str = "forms.fernway.example";

fn sh(dir: &Path, cmd: &str) {
    let out = Command::new("bash")
        .args(["-c", cmd])
        .current_dir(dir)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{cmd}\n{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// The sandbox's network proxy, allowing one host nothing here asks for.
struct Network(std::process::Child);

impl Network {
    fn start(root: &Path) -> Network {
        let file = root.join("egress_proxy.py");
        std::fs::write(&file, include_str!("../agent_policy/egress_proxy.py")).unwrap();
        let mut child = Command::new("python3")
            .arg(file)
            .env("EGRESS_ALLOW", "registry.npmjs.org")
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut line = String::new();
        let out = child.stdout.take().unwrap();
        std::io::BufRead::read_line(&mut std::io::BufReader::new(out), &mut line).unwrap();
        assert!(line.contains("CODERHELM_EGRESS_READY"), "{line}");
        Network(child)
    }
}

impl Drop for Network {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Made {
    st: State,
    media: PathBuf,
    /// Every file the sandbox would hand out, by its name.
    out: Vec<String>,
}

struct Shop {
    root: PathBuf,
    _network: Network,
}

impl Shop {
    /// What the sandbox installs before the driver, installed the same way.
    fn open() -> Shop {
        let root = std::env::temp_dir().join(format!("ui-proof-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        sh(&root, &super::setup_command(&Allowed { video: true }));
        let here = Path::new(env!("CARGO_MANIFEST_DIR")).join("../worker/ui_proof");
        std::fs::copy(here.join("driver.mjs"), root.join("driver.mjs")).unwrap();
        for version in ["old", "new", "broken"] {
            let dir = root.join("src").join(version);
            std::fs::create_dir_all(&dir).unwrap();
            let from = here.join("fixture/shop");
            sh(&dir, &format!("cp -R '{}' shop", from.display()));
            std::fs::write(dir.join("shop/variant.txt"), version).unwrap();
            sh(&dir, "tar czf ../$(basename \"$PWD\").tgz shop");
        }
        let _network = Network::start(&root);
        Shop { root, _network }
    }

    /// One proof of `version` against `old`, as the worker makes it from what
    /// a model `answer`ed: the head's `made`th, with a look at the page `asked`
    /// for when nothing is checked.
    fn prove(
        &self,
        version: &str,
        criteria: &[Criterion],
        answer: Value,
        asked: Option<&str>,
        made: u32,
    ) -> Made {
        let shop = [("server.mjs".to_string(), SHOP.to_string())];
        let code = scenario::Code {
            screens: &shop,
            before: &shop,
            ..Default::default()
        };
        let (written, _) = scenario::read(&answer, criteria);
        let written = scenario::without_prose(written, criteria, &[], &code);
        let (mut scenarios, mut none) = (Vec::new(), Vec::new());
        for (w, c) in written.into_iter().zip(criteria) {
            match w {
                Written::Ok(s) => scenarios.push(s),
                // Refused for its form: the case is written wrong.
                Written::No(why) if why.contains("a scenario has") => {
                    panic!("\"{}\": {why}", c.text)
                }
                Written::No(why) => none.push((c.text.clone(), "/cart".to_string(), why)),
            }
        }
        scenario::ground(&mut scenarios, &code);
        let side = |name: &str| DriverSide {
            name: name.into(),
            url: String::new(),
            how: How::None,
            access: false,
            why: "no preview of it".into(),
            local: Some(Local {
                dir: String::new(),
                script: "dev".into(),
                manager: "npm".into(),
                source: name.into(),
            }),
        };
        let mut cfg = Config::new(
            scenarios.clone(),
            vec![side("head"), side("base")],
            &[],
            crate::preview_access::Kind::None,
        );
        cfg.base_ref = "main".into();
        cfg.take = media::take(made);
        cfg.look = asked.map(|page| driver::Look { page: page.into() });
        let asked = asked.is_some();
        let n = std::fs::read_dir(&self.root).unwrap().count();
        let out = self.root.join(format!("run-{n}"));
        let media = out.join("media");
        std::fs::create_dir_all(&out).unwrap();
        std::fs::write(out.join("config.json"), cfg.to_json()).unwrap();
        let archive = |v: &str| format!("file://{}/src/{v}.tgz", self.root.display());
        let sources = [("head", archive(version)), ("base", archive("old"))];
        let ran = Command::new("bash")
            .args(["-c", super::COMMAND])
            .current_dir(&self.root)
            .env("CODERHELM_OUT", &out)
            .env("UI_PROOF_CONFIG", out.join("config.json"))
            .env("UI_PROOF_MEDIA", &media)
            .env("GH_TOKEN", driver::secret_bundle("", &[], &sources, None))
            .env("HTTP_PROXY", "http://127.0.0.1:3128")
            .env("HTTPS_PROXY", "http://127.0.0.1:3128")
            .status()
            .unwrap();
        let text = std::fs::read_to_string(out.join("results.json")).unwrap();
        println!("{version}, asked: {asked}, {ran}\n{text}\n");
        let r = driver::read(&serde_json::from_str(&text).unwrap(), &cfg);
        assert_eq!(r.error, "");
        // A film that isn't there says why.
        for (s, (head, base)) in scenarios.iter().zip(&r.legs).filter(|(s, _)| s.film) {
            for leg in [head, base].into_iter().filter(|l| l.ran) {
                assert!(
                    leg.video.is_empty() != leg.no_video.is_empty(),
                    "{}: {leg:?}",
                    s.criterion
                );
            }
        }
        let st = State {
            head: "abc1234def".into(),
            base_ref: "main".into(),
            screen: true,
            alone: asked,
            video: true,
            asked_by: if asked { "a@example.com" } else { "" }.into(),
            head_side: r.head.clone(),
            base_side: r.base.clone(),
            criteria: driver::proofs(&scenarios, &r, &none),
            look: r.look.clone(),
            cut: r.cut.clone(),
            dropped: r.dropped.clone(),
            reader: READER,
            ..Default::default()
        };
        assert_eq!(
            (st.head_side.how, st.base_side.how),
            (How::LocalApp, How::LocalApp)
        );
        // What leaves the sandbox is the archive, not the folder.
        let kept = out.join("kept");
        std::fs::create_dir_all(&kept).unwrap();
        sh(
            &kept,
            "ls ../media.b64.* >/dev/null 2>&1 || exit 0; cat ../media.b64.* | base64 -d | tar xz",
        );
        let mut files = Vec::new();
        let mut dirs = vec![kept.clone()];
        while let Some(d) = dirs.pop() {
            for f in std::fs::read_dir(d).unwrap().flatten() {
                if f.path().is_dir() {
                    dirs.push(f.path());
                } else {
                    let name = f.path().strip_prefix(&kept).unwrap().display().to_string();
                    assert!(media::name_ok(&name), "{name}");
                    files.push(name);
                }
            }
        }
        Made {
            st,
            media: kept,
            out: files,
        }
    }

    /// The text a person reads in a kept picture, or in every picture of a
    /// kept video, by the driver's own OCR.
    fn reads(&self, file: &Path) -> String {
        std::fs::write(
            self.root.join("read.mjs"),
            "import { makeOcr } from './driver.mjs';\n\
             const o = await makeOcr();\n\
             if (o.error) throw new Error(o.error);\n\
             for (const f of process.argv.slice(2)) console.log(await o.read(f));\n\
             await o.stop();\n",
        )
        .unwrap();
        let mut pictures = vec![file.to_path_buf()];
        if file.extension().is_some_and(|e| e == "mp4") {
            let dir = file.with_extension("pictures");
            std::fs::create_dir_all(&dir).unwrap();
            let done = Command::new(self.ffmpeg())
                .args(["-hide_banner", "-loglevel", "error", "-i"])
                .arg(file)
                .args(["-vf", "fps=4"])
                .arg(dir.join("%03d.png"))
                .status()
                .unwrap();
            assert!(done.success());
            pictures = std::fs::read_dir(&dir)
                .unwrap()
                .flatten()
                .map(|f| f.path())
                .collect();
        }
        let out = Command::new("node")
            .arg("read.mjs")
            .args(&pictures)
            .current_dir(&self.root)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).into_owned()
    }

    fn ffmpeg(&self) -> PathBuf {
        std::fs::read_dir(self.root.join("node_modules/@ffmpeg-installer"))
            .unwrap()
            .flatten()
            .map(|d| d.path().join("ffmpeg"))
            .find(|f| f.is_file())
            .unwrap()
    }

    /// The video is there, at least two seconds long, and shows the page from
    /// its first picture on.
    fn watch(&self, media: &Path, name: &str, secs: f32) {
        let file = media.join(name);
        assert!(!name.is_empty() && file.is_file(), "no video: {name}");
        assert!(secs >= 2.0, "{name}: {secs} s");
        // The page is above the caption.
        const W: usize = 320;
        const H: usize = 200;
        let out = Command::new(self.ffmpeg())
            .args(["-hide_banner", "-loglevel", "error", "-i"])
            .arg(&file)
            .args(["-vf", "fps=5,crop=1280:800:0:0,scale=320:200,format=gray"])
            .args(["-f", "rawvideo", "-"])
            .output()
            .unwrap();
        let pictures: Vec<&[u8]> = out.stdout.chunks_exact(W * H).collect();
        assert!(pictures.len() >= 9, "{name}: {} pictures", pictures.len());
        let blank = |p: &[u8]| p.iter().max().unwrap() - p.iter().min().unwrap() <= 60;
        assert!(!blank(pictures[0]), "{name}: it starts blank");
        let empty = pictures.iter().filter(|p| blank(p)).count();
        // One between two pages may be.
        assert!(
            empty * 10 <= pictures.len(),
            "{name}: {empty} blank pictures"
        );
    }
}

fn criteria(texts: &[&str]) -> Vec<Criterion> {
    texts
        .iter()
        .map(|t| Criterion {
            text: t.to_string(),
            page: None,
            visible: true,
        })
        .collect()
}

fn sees(text: &str, says: &str) -> Value {
    json!({"do": "expect", "target": {"by": "text", "text": text}, "says": says})
}

/// A scenario for the criterion `n`: a page, and a text it has to show.
fn shows(n: usize, page: &str, text: &str) -> Value {
    json!({"criterion": n, "steps": [
        {"do": "goto", "path": page},
        {"do": "expect", "target": {"by": "role", "role": "heading", "name": HEADINGS.iter().find(|h| h.0 == page).unwrap().1}, "says": "The page opens"},
        sees(text, "It shows")
    ]})
}

const HEADINGS: [(&str, &str); 6] = [
    ("/cart", "Your cart"),
    ("/about", "About the shop"),
    ("/stock", "Stock"),
    ("/delivery", "Delivery"),
    ("/gifts", "Gifts"),
    ("/live", "Live"),
];

impl Made {
    fn named(&self, criterion: &str) -> &CriterionProof {
        let all = &self.st.criteria.0;
        all.iter()
            .find(|c| c.criterion == criterion)
            .unwrap_or_else(|| panic!("no result for \"{criterion}\": {all:?}"))
    }

    /// The browser opened it on both sides and came to a check.
    fn ran(&self, criterion: &str) -> &CriterionProof {
        let c = self.named(criterion);
        for leg in [&c.head, &c.base] {
            assert!(
                leg.ran && leg.opened && !leg.assertions.is_empty(),
                "\"{criterion}\" never ran: {c:?}"
            );
        }
        c
    }

    /// Nothing is known of it, and the reason says `why`.
    fn open(&self, criterion: &str, why: &str) {
        match self.named(criterion).verdict() {
            Verdict::Unverified(w) => assert!(w.contains(why), "\"{criterion}\": {w}, not {why}"),
            v => panic!("\"{criterion}\": {v:?}"),
        }
    }
}

#[test]
#[ignore = "opens a headless browser: GitHub runs it"]
fn the_whole_proof_in_a_real_browser() {
    assert!(
        std::env::var("GITHUB_ACTIONS").is_ok(),
        "this test opens a browser; GitHub runs it"
    );
    let shop = Shop::open();
    // A proof kept of the same head, for the case that looks at it later.
    let films = std::cell::RefCell::new(None);
    let cases: [(&str, &dyn Fn()); 13] = [
        ("a video asked for with nothing to check", &|| {
            layout_alone_gets_a_look_that_claims_nothing(&shop)
        }),
        ("a button that does nothing", &|| {
            a_dead_button_and_nothing_else_goes_to_the_coder(&shop)
        }),
        ("a change that works", &|| {
            *films.borrow_mut() = Some(a_change_that_works_is_shown(&shop))
        }),
        ("what gets in the way", &|| {
            what_gets_in_the_way_is_no_failure(&shop)
        }),
        ("a press and a film", &|| {
            a_press_is_made_once_and_a_film_holds_nothing_up(&shop)
        }),
        ("a page behind a link", &|| {
            a_page_behind_a_link_is_built_before_it_is_timed(&shop)
        }),
        ("a page whose rest comes late", &|| {
            a_page_whose_rest_comes_late_is_waited_for(&shop)
        }),
        ("a press before the script is there", &|| {
            a_press_waits_for_the_script_of_the_page(&shop)
        }),
        ("a sign-in on the way", &|| {
            a_sign_in_on_the_way_is_on_no_picture(&shop)
        }),
        ("a sign-in drawn over the page", &|| {
            a_sign_in_drawn_over_the_page_is_none_of_it(&shop)
        }),
        ("a page with a password", &|| {
            a_page_with_a_password_is_not_always_a_sign_in(&shop)
        }),
        ("nobody is filmed signing in", &|| {
            nobody_is_filmed_signing_in(&shop)
        }),
        ("what is private in a look", &|| {
            let films = films.borrow();
            what_is_private_is_masked_in_a_look(&shop, films.as_ref())
        }),
    ];
    // Every case runs, whatever the others came to.
    let mut failed = Vec::new();
    for (name, case) in cases {
        println!("\n=== {name}");
        if let Err(e) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(case)) {
            let why = e
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| e.downcast_ref::<&str>().map(|s| s.to_string()))
                .unwrap_or_else(|| "it stopped without a word".into());
            failed.push(format!("{name}:\n{why}"));
        }
    }
    let _ = std::fs::remove_dir_all(&shop.root);
    assert!(
        failed.is_empty(),
        "{} of the cases failed\n\n{}",
        failed.len(),
        failed.join("\n\n")
    );
}

/// A person asks for a video where the setting is off. The criteria are about
/// layout alone, and the model still tried two of them.
fn layout_alone_gets_a_look_that_claims_nothing(shop: &Shop) {
    let layout = criteria(&[
        "[ ] The delivery note is a solid card with the set radius and outline",
        "[ ] The card has even spacing",
        "[ ] The note has round corners",
    ]);
    let answer = json!({
        "scenarios": [
            shows(1, "/cart", "a solid card with the set radius and outline"),
            shows(3, "/cart", "Round corners")
        ],
        "skipped": [{"criterion": 2, "why": "a spacing has no text"}]
    });
    let made = shop.prove("new", &layout, answer, Some("/cart"), 1);
    let st = &made.st;
    assert_eq!(st.criteria.len(), 3);
    for c in &st.criteria.0 {
        assert!(!c.criterion.contains('['), "{}", c.criterion);
    }
    // Refused for what it looks for, before a browser opens.
    made.open(
        "The delivery note is a solid card with the set radius and outline",
        "the plan's own words",
    );
    made.open("The card has even spacing", "a spacing has no text");
    // Run, and no text of the page's.
    let round = "The note has round corners";
    made.ran(round);
    made.open(round, PICTURES);
    let look = st.looked().expect("a look at the page");
    shop.watch(&made.media, &look.head.video, look.head.film_secs);
    shop.watch(&made.media, &look.base.video, look.base.film_secs);
    let follows = Decision::of(st);
    assert!(follows.coder().is_empty());
    assert_eq!(follows.description(), Description::OwnBlock);
    assert_eq!(follows.merge(), Merge::Free);
    let said = present::block(st, "https://app.example/r").unwrap();
    assert!(
        !said.contains("Failed") && !said.contains("Passed"),
        "{said}"
    );
}

const NEWSLETTER: &str = "The cart offers the newsletter";
const ORDER: &str = "Place order opens the order";

/// Two criteria a browser can check: one needs a form the network doesn't
/// reach, the other is the change itself.
fn an_order(shop: &Shop, version: &str) -> Made {
    let answer = json!({"scenarios": [
        shows(1, "/cart", "Get our newsletter"),
        {"criterion": 2, "film": true, "steps": [
            goes("/checkout"),
            {"do": "expect", "target": {"by": "role", "role": "heading", "name": "Checkout"}, "says": "The checkout opens"},
            presses("Place order"),
            {"do": "expect", "target": {"by": "role", "role": "heading", "name": "Order placed"}, "says": "The order is placed"}
        ]}
    ]});
    let made = shop.prove(version, &criteria(&[NEWSLETTER, ORDER]), answer, None, 1);
    made.ran(NEWSLETTER);
    made.open(NEWSLETTER, PICTURES);
    made.open(NEWSLETTER, FORMS);
    let order = made.ran(ORDER);
    shop.watch(&made.media, &order.head.video, order.head.film_secs);
    shop.watch(&made.media, &order.base.video, order.base.film_secs);
    made
}

/// The setting is on and the button does nothing: that, and only that, goes
/// to the coder.
fn a_dead_button_and_nothing_else_goes_to_the_coder(shop: &Shop) {
    let made = an_order(shop, "broken");
    let order = made.ran(ORDER);
    assert!(matches!(order.verdict(), Verdict::Fails(_)), "{order:?}");
    assert_eq!(order.head.assertions[0].passed, Some(true), "{order:?}");
    let follows = Decision::of(&made.st);
    assert_eq!(follows.coder().len(), 1, "{follows:?}");
    assert!(follows.coder()[0].contains(ORDER));
    // The same finding, had a person asked for it where the setting is off.
    let asked = State {
        alone: true,
        ..made.st.clone()
    };
    assert!(Decision::of(&asked).coder().is_empty());
}

/// The change that works: shown, and nothing for the coder.
fn a_change_that_works_is_shown(shop: &Shop) -> Made {
    let made = an_order(shop, "new");
    let order = made.ran(ORDER);
    assert_eq!(order.verdict(), Verdict::Shown, "{order:?}");
    assert!(Decision::of(&made.st).coder().is_empty());
    made
}

/// One page each: what the sandbox can't reach or the app hasn't built yet is
/// named as what it is, and the same pages still catch what the change broke.
fn what_gets_in_the_way_is_no_failure(shop: &Shop) {
    let asks = criteria(&[
        "The about page tells of the history",
        "The stock page says what there is today",
        "The delivery page says when it comes",
    ]);
    let answer = json!({"scenarios": [
        // Neither in the code nor on a page that lacks nothing.
        shows(1, "/about", "Since nineteen twelve"),
        shows(2, "/stock", "In stock today"),
        shows(3, "/delivery", "Arrives tomorrow")
    ]});
    let made = shop.prove("broken", &asks, answer, None, 1);
    let about = "The about page tells of the history";
    made.ran(about);
    made.open(about, "neither in the code nor on the page");
    let stock = "The stock page says what there is today";
    for host in ["stock", "shelf", "map"] {
        let host = format!("{host}.fernway.example");
        let head = &made.ran(stock).head;
        assert!(head.unreached.contains(&host), "{host}: {head:?}");
        made.open(stock, &host);
    }
    let delivery = "The delivery page says when it comes";
    made.ran(delivery);
    made.open(delivery, "GET /api/delivery");
    made.open(delivery, "on both sides");
    assert!(Decision::of(&made.st).coder().is_empty());

    let asks = criteria(&[
        "The gifts page says what wrapping costs",
        "The live page follows the prices",
        "The about page leads to the guide",
    ]);
    let guide = json!({"criterion": 3, "steps": [
        {"do": "goto", "path": "/about"},
        {"do": "click", "target": {"by": "role", "role": "link", "name": "See the guide"}},
        sees("How to brew tea", "The guide shows")
    ]});
    let answer = json!({"scenarios": [
        shows(1, "/gifts", "Wrapped for free"),
        shows(2, "/live", "Prices are live"),
        guide
    ]});
    let made = shop.prove("broken", &asks, answer, None, 1);
    let gifts = made.ran("The gifts page says what wrapping costs");
    assert!(matches!(gifts.verdict(), Verdict::Fails(_)), "{gifts:?}");
    let live = "The live page follows the prices";
    for host in ["live", "news"] {
        let host = format!("{host}.fernway.example");
        let head = &made.ran(live).head;
        assert!(head.unreached.contains(&host), "{host}: {head:?}");
        made.open(live, &host);
    }
    // Built for longer than a step may take, and waited for.
    let guide = made.ran("The about page leads to the guide");
    assert_eq!(guide.verdict(), Verdict::AlreadyTrue, "{guide:?}");
    assert_eq!(Decision::of(&made.st).coder().len(), 1);
}

fn presses(name: &str) -> Value {
    json!({"do": "click", "target": {"by": "role", "role": "button", "name": name}})
}

fn goes(path: &str) -> Value {
    json!({"do": "goto", "path": path})
}

/// The page a press leads to takes longer than a step and has a button of the
/// same name: pressed again, it would show a failure nobody made. And a film
/// the shop keeps sending is no reason to let a dead button go.
fn a_press_is_made_once_and_a_film_holds_nothing_up(shop: &Shop) {
    let asks = criteria(&["The size leads to the colour", "The tour can be added"]);
    let answer = json!({"scenarios": [
        {"criterion": 1, "steps": [goes("/size"), presses("Continue"), sees("Pick a colour", "The colours show")]},
        {"criterion": 2, "steps": [goes("/tour"), presses("Add the tour"), sees("The tour is added", "It is added")]}
    ]});
    let made = shop.prove("broken", &asks, answer, None, 1);
    let size = made.ran("The size leads to the colour");
    assert_eq!(size.verdict(), Verdict::AlreadyTrue, "{size:?}");
    let tour = made.ran("The tour can be added");
    assert!(tour.head.waiting.is_empty(), "{tour:?}");
    assert!(matches!(tour.verdict(), Verdict::Fails(_)), "{tour:?}");
}

/// Reached by a click alone, a page that takes twelve seconds to build is
/// there at once when the scenario comes to it.
fn a_page_behind_a_link_is_built_before_it_is_timed(shop: &Shop) {
    let asks = criteria(&["The recipes lead to the iced tea"]);
    let answer = json!({"scenarios": [{"criterion": 1, "steps": [
        goes("/recipes"),
        {"do": "click", "target": {"by": "role", "role": "link", "name": "Iced tea"}},
        sees("Steep it cold", "The recipe shows")
    ]}]});
    let made = shop.prove("new", &asks, answer, None, 1);
    let tea = made.ran("The recipes lead to the iced tea");
    assert_eq!(tea.verdict(), Verdict::AlreadyTrue, "{tea:?}");
    for leg in [&tea.head, &tea.base] {
        assert!(leg.secs < 11.0, "it was waited for: {leg:?}");
    }
}

/// The first of a page, or of the answer it waits for, comes at once and the
/// rest later than a step may take, for the answer later than opening the page
/// and looking for it take together: a quiet answer isn't a finished one.
fn a_page_whose_rest_comes_late_is_waited_for(shop: &Shop) {
    let (news, feed) = ("The news tell of the tea", "The shop tells of the kettles");
    let asks = criteria(&[news, feed]);
    let heading = |name: &str| json!({"do": "expect", "target": {"by": "role", "role": "heading", "name": name}, "says": "The page opens"});
    let answer = json!({"scenarios": [
        {"criterion": 1, "steps": [goes("/news"), heading("The news"), sees("A new tea is in", "The news show")]},
        {"criterion": 2, "steps": [goes("/feed"), heading("From the shop"), sees("The kettles are back", "It shows")]}
    ]});
    let made = shop.prove("new", &asks, answer, None, 1);
    for asked in [news, feed] {
        let c = made.ran(asked);
        assert_eq!(c.verdict(), Verdict::AlreadyTrue, "{c:?}");
    }
}

/// The button is there eighteen seconds before the script that makes it work:
/// the page counts as open by then, and a press would meet nothing.
fn a_press_waits_for_the_script_of_the_page(shop: &Shop) {
    let asks = criteria(&["The tea can be added"]);
    let answer = json!({"scenarios": [{"criterion": 1, "steps": [
        goes("/teas"), presses("Add the tea"), sees("The tea is added", "It is added")
    ]}]});
    let made = shop.prove("new", &asks, answer, None, 1);
    let tea = made.ran("The tea can be added");
    assert_eq!(tea.verdict(), Verdict::AlreadyTrue, "{tea:?}");
}

/// A sign-in beneath a box about cookies is one, and one the scenario only
/// passes by is on no video and in no trace; what comes after it is shown.
fn a_sign_in_on_the_way_is_on_no_picture(shop: &Shop) {
    let (visits, pickup) = ("The visits are listed", "A day can be picked");
    let asks = criteria(&[visits, pickup]);
    let answer = json!({"scenarios": [
        {"criterion": 1, "steps": [goes("/visits"), sees("Your last visits", "The visits show"), sees("Your visits", "They are named")]},
        {"criterion": 2, "film": true, "steps": [
            goes("/pickup"),
            {"do": "click", "target": {"by": "role", "role": "link", "name": "Continue as guest"}},
            sees("Pick a day", "The days show")
        ]}
    ]});
    let made = shop.prove("broken", &asks, answer, None, 1);
    made.ran(visits);
    made.open(visits, "asked to sign in");
    let day = made.ran(pickup);
    assert_eq!(day.verdict(), Verdict::AlreadyTrue, "{day:?}");
    for leg in [&day.head, &day.base] {
        assert!(leg.no_video.contains("asked to sign in"), "{leg:?}");
        assert!(!leg.assertions[0].desktop.is_empty(), "{leg:?}");
    }
    assert!(!made.out.is_empty());
    for name in &made.out {
        assert!(name.contains("s1/") && name.contains("/a0-"), "{name}");
    }
}

/// The page was fine, and then a press draws the sign-in over it: what comes
/// after couldn't be checked, and no picture, video or trace shows it.
fn a_sign_in_drawn_over_the_page_is_none_of_it(shop: &Shop) {
    let asks = criteria(&["Check out offers a day"]);
    let answer = json!({"scenarios": [{"criterion": 1, "film": true, "steps": [
        goes("/basket"),
        {"do": "expect", "target": {"by": "role", "role": "heading", "name": "Your basket"}, "says": "The basket shows"},
        presses("Check out"),
        sees("Choose a delivery day", "The days show")
    ]}]});
    let made = shop.prove("broken", &asks, answer, None, 1);
    let day = made.ran("Check out offers a day");
    made.open("Check out offers a day", "asked to sign in");
    for leg in [&day.head, &day.base] {
        assert_eq!(leg.assertions[0].passed, Some(true), "{leg:?}");
        assert!(!leg.assertions[0].desktop.is_empty(), "{leg:?}");
        assert!(leg.no_video.contains("asked to sign in"), "{leg:?}");
        assert!(leg.assertions[1].dropped.contains("asked to sign in"));
    }
    assert!(!made.out.is_empty());
    for name in &made.out {
        assert!(name.contains("/a0-"), "{name}");
    }
}

/// A criterion no browser can check, so that the page is only looked at.
fn a_look(shop: &Shop, page: &str, made: u32) -> Made {
    let none = criteria(&["The page has even spacing"]);
    let answer =
        json!({"scenarios": [], "skipped": [{"criterion": 1, "why": "a spacing has no text"}]});
    shop.prove("new", &none, answer, Some(page), made)
}

/// A password field is no sign-in by itself. A scenario sent to a page that
/// asks who is there, by name first or on the very page, couldn't be checked;
/// on the shop's own page that changes a password, a button that does nothing
/// is the change's.
fn a_page_with_a_password_is_not_always_a_sign_in(shop: &Shop) {
    let asks = criteria(&[
        "The account page lists the addresses",
        "The orders page lists what was sent",
        "Save changes the password",
    ]);
    let answer = json!({"scenarios": [
        {"criterion": 1, "film": true, "steps": [{"do": "goto", "path": "/account"}, sees("Your address book", "The book shows"), sees("Your addresses", "It is named")]},
        {"criterion": 2, "steps": [{"do": "goto", "path": "/orders"}, sees("Teapot, sent on Monday", "The order shows"), sees("Your orders", "It is named")]},
        {"criterion": 3, "steps": [
            {"do": "goto", "path": "/password"},
            {"do": "click", "target": {"by": "role", "role": "button", "name": "Save"}},
            sees("Your password is changed", "It says so")
        ]}
    ]});
    let made = shop.prove("broken", &asks, answer, None, 1);
    for asked in [
        "The account page lists the addresses",
        "The orders page lists what was sent",
    ] {
        made.ran(asked);
        made.open(asked, "asked to sign in");
    }
    // No picture, video or trace of either.
    for name in &made.out {
        assert!(name.contains("s2/"), "{name}");
    }
    let save = made.ran("Save changes the password");
    assert!(matches!(save.verdict(), Verdict::Fails(_)), "{save:?}");

    let made = a_look(shop, "/password", 1);
    let look = made.st.looked().expect("a look at the page");
    shop.watch(&made.media, &look.head.video, look.head.film_secs);
    shop.watch(&made.media, &look.base.video, look.base.film_secs);
}

/// Asked who is there by name on another page, on the page itself, or only
/// after a while: no film and no picture of it is kept.
fn nobody_is_filmed_signing_in(shop: &Shop) {
    for page in ["/account", "/orders", "/returns"] {
        let made = a_look(shop, page, 1);
        let look = made.st.look.as_ref().expect("why there is no look");
        for leg in [&look.head, &look.base] {
            assert!(
                leg.why.contains("asked to sign in") && leg.video.is_empty(),
                "{page}: {leg:?}"
            );
        }
        assert!(made.out.is_empty(), "{page}: {:?}", made.out);
        assert!(made.st.looked().is_none());
    }
}

/// An email address in the text and in a field, and what the page marks as
/// private, a part of it that comes late included: none can be read in what is
/// kept, and the page around them can. A look takes no name of `films`, a
/// proof kept of the same head.
fn what_is_private_is_masked_in_a_look(shop: &Shop, films: Option<&Made>) {
    let made = a_look(shop, "/profile", 2);
    assert!(made.st.dropped.is_empty(), "{:?}", made.st.dropped);
    let look = made.st.looked().expect("a look at the page");
    for leg in [&look.head, &look.base] {
        shop.watch(&made.media, &leg.video, leg.film_secs);
        let film = shop.reads(&made.media.join(&leg.video));
        let shot = shop.reads(&made.media.join(&leg.assertions[0].desktop));
        assert!(film.contains("Your profile"), "{film}");
        // The closed part with styles of its own was on it.
        assert!(film.contains("card"), "{film}");
        // The OCR may read "A line" as one word.
        assert!(shot.contains("line of the page"), "{shot}");
        for text in [film, shot] {
            for private in ["jane", "shopmail", "KELP", "4821"] {
                assert!(!text.contains(private), "{private}: {text}");
            }
        }
    }
    let films = films.expect("the case before it kept no proof");
    assert!(!films.out.is_empty() && !made.out.is_empty());
    for name in &made.out {
        assert!(!films.out.contains(name), "{name} is another proof's");
    }
}
