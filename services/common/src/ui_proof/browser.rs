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

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use serde_json::{json, Value};

use super::decision::{Decision, Description, Merge};
use super::driver::{self, Config, DriverSide, Local};
use super::scenario::{self, Written};
use super::{present, Allowed, CriterionProof, How, State, Verdict, READER};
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
    /// a model `answer`ed.
    fn prove(&self, version: &str, criteria: &[Criterion], answer: Value, asked: bool) -> Made {
        let code = scenario::Code {
            screens: &[("server.mjs".into(), SHOP.into())],
            diff: "",
        };
        let (written, _) = scenario::read(&answer, criteria);
        let written = scenario::without_prose(written, criteria, &[], &code);
        let (mut scenarios, mut none) = (Vec::new(), Vec::new());
        for (w, c) in written.into_iter().zip(criteria) {
            match w {
                Written::Ok(s) => scenarios.push(s),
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
        cfg.look = asked.then(|| driver::Look {
            page: "/cart".into(),
        });
        let out = self.root.join(format!("{version}-{asked}"));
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
        Made { st, media }
    }

    /// The video is there, at least two seconds long, and shows the page from
    /// its first picture on.
    fn watch(&self, media: &Path, name: &str, secs: f32) {
        let file = media.join(name);
        assert!(!name.is_empty() && file.is_file(), "no video: {name}");
        assert!(secs >= 2.0, "{name}: {secs} s");
        let installer = self.root.join("node_modules/@ffmpeg-installer");
        let ffmpeg = std::fs::read_dir(&installer)
            .unwrap()
            .flatten()
            .map(|d| d.path().join("ffmpeg"))
            .find(|f| f.is_file())
            .unwrap();
        // The page is above the caption.
        const W: usize = 320;
        const H: usize = 200;
        let out = Command::new(ffmpeg)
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

fn open(c: &CriterionProof) -> String {
    match c.verdict() {
        Verdict::Unverified(why) => why,
        v => panic!("{}: {v:?}", c.criterion),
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

    // A person asks for a video where the setting is off. The criteria are
    // about layout alone, and the model still tried two of them.
    let layout = criteria(&[
        "[ ] The delivery note is a solid card with the set radius and outline",
        "[ ] The card has even spacing",
        "[ ] The note has round corners",
    ]);
    let go = json!({"do": "goto", "path": "/cart"});
    let answer = json!({
        "scenarios": [
            {"criterion": 1, "steps": [go, sees("a solid card with the set radius and outline", "The card shows")]},
            {"criterion": 3, "steps": [go, sees("Round corners", "The corners are round")]}
        ],
        "skipped": [{"criterion": 2, "why": "a spacing has no text"}]
    });
    let made = shop.prove("new", &layout, answer, true);
    let st = &made.st;
    assert_eq!(st.criteria.len(), 3);
    for c in &st.criteria.0 {
        assert!(!c.criterion.contains('['), "{}", c.criterion);
        open(c);
    }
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

    // Two criteria a browser can check: one needs a form the network doesn't
    // reach, the other is the change itself.
    let real = criteria(&[
        "The cart offers the newsletter",
        "Place order opens the order",
    ]);
    let answer = json!({"scenarios": [
        {"criterion": 1, "steps": [go, sees("Get our newsletter", "The newsletter form shows")]},
        {"criterion": 2, "film": true, "steps": [
            {"do": "goto", "path": "/checkout"},
            {"do": "expect", "target": {"by": "role", "role": "heading", "name": "Checkout"}, "says": "The checkout opens"},
            {"do": "click", "target": {"by": "role", "role": "button", "name": "Place order"}},
            {"do": "expect", "target": {"by": "role", "role": "heading", "name": "Order placed"}, "says": "The order is placed"}
        ]}
    ]});

    // The setting is on and the button does nothing: that, and only that,
    // goes to the coder.
    let made = shop.prove("broken", &real, answer.clone(), false);
    let st = &made.st;
    let why = open(&st.criteria.0[0]);
    assert!(why.contains(PICTURES) && why.contains(FORMS), "{why}");
    let order = &st.criteria.0[1];
    assert!(matches!(order.verdict(), Verdict::Fails(_)), "{order:?}");
    assert_eq!(order.head.assertions[0].passed, Some(true), "{order:?}");
    shop.watch(&made.media, &order.head.video, order.head.film_secs);
    shop.watch(&made.media, &order.base.video, order.base.film_secs);
    let follows = Decision::of(st);
    assert_eq!(follows.coder().len(), 1, "{follows:?}");
    assert!(follows.coder()[0].contains("Place order opens the order"));
    // The same finding, had a person asked for it where the setting is off.
    let asked = State {
        alone: true,
        ..st.clone()
    };
    assert!(Decision::of(&asked).coder().is_empty());

    // The change that works: shown, and nothing for the coder.
    let made = shop.prove("new", &real, answer, false);
    let st = &made.st;
    open(&st.criteria.0[0]);
    let order = &st.criteria.0[1];
    assert_eq!(order.verdict(), Verdict::Shown, "{order:?}");
    shop.watch(&made.media, &order.head.video, order.head.film_secs);
    shop.watch(&made.media, &order.base.video, order.base.film_secs);
    assert!(Decision::of(st).coder().is_empty());
    let _ = std::fs::remove_dir_all(&shop.root);
}
