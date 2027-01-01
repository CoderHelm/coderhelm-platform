//! Whole rounds, from the claim to the finish, with a real `npm install`:
//! what setup runs, what the session finds installed and what the run page
//! says. GitHub is a folder, the npm registry and CoderHelm's server are
//! one server of the test's own, and `tests/session_claude.js` stands in for
//! Claude (its sandbox isn't part of these).

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};

use serde_json::{json, Value};

use super::*;
use crate::mainline::tests::{commit, git_in, put};

const REPO: &str = "larkspur/checkout";
const URL: &str = "https://github.com/larkspur/checkout.git";
/// The other repository of a round across two, the same folder.
const PART: &str = "larkspur/payments";
const PART_URL: &str = "https://github.com/larkspur/payments.git";

/// What the server was sent, and how it answers.
#[derive(Default)]
struct Heard {
    posts: Mutex<Vec<(String, Value)>>,
    /// The next answer to an ask.
    answer: Mutex<String>,
    /// The private package, packed.
    package: Mutex<Vec<u8>>,
    /// The person takes the run over just before a message whose path ends
    /// with the word, or that has it in it; from then on every message is
    /// told to try again. `checking`: once the round is that far.
    taken: Mutex<Option<(&'static str, Arc<Shared>)>>,
    /// How the upload of the round's own repository is refused, when it is.
    own_refused: Mutex<Option<u16>>,
    /// Requests for it the registry refused.
    refused: AtomicU64,
    /// More the person allowed on this machine, and the round's commands.
    own_rules: Mutex<Vec<String>>,
    commands: Mutex<Vec<String>>,
}

fn serve(heard: Arc<Heard>) -> String {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let at = format!("http://{}", l.local_addr().unwrap());
    let here = at.clone();
    std::thread::spawn(move || {
        for s in l.incoming().flatten() {
            let (heard, at) = (heard.clone(), here.clone());
            std::thread::spawn(move || reply(s, &heard, &at));
        }
    });
    at
}

fn reply(mut s: TcpStream, heard: &Heard, at: &str) -> Option<()> {
    let mut r = BufReader::new(s.try_clone().ok()?);
    let mut first = String::new();
    r.read_line(&mut first).ok()?;
    let path = first.split_whitespace().nth(1)?.to_string();
    let (mut len, mut agent) = (0usize, String::new());
    loop {
        let mut h = String::new();
        r.read_line(&mut h).ok()?;
        let Some((k, v)) = h.trim().split_once(':') else {
            break;
        };
        match k.to_ascii_lowercase().as_str() {
            "content-length" => len = v.trim().parse().ok()?,
            "user-agent" => agent = v.trim().to_string(),
            _ => {}
        }
    }
    let mut body = vec![0; len];
    r.read_exact(&mut body).ok()?;
    let body: Value = serde_json::from_slice(&body).unwrap_or_default();
    let (status, answer) = if path.starts_with("/larkspur-private") {
        // It refuses the session, as a registry behind the person's own
        // sign-in would.
        if agent.contains("in-session") {
            heard.refused.fetch_add(1, Ordering::SeqCst);
            (403, b"{}".to_vec())
        } else if path.ends_with(".tgz") {
            (200, heard.package.lock().unwrap().clone())
        } else {
            let version = json!({"name": "larkspur-private", "version": "1.0.0",
                "dist": {"tarball": format!("{at}/larkspur-private/-/larkspur-private-1.0.0.tgz")}});
            let all = json!({"name": "larkspur-private", "dist-tags": {"latest": "1.0.0"},
                "versions": {"1.0.0": version}});
            (200, all.to_string().into_bytes())
        }
    } else {
        let ask = |kind: &Value, subject: &Value, answer: &str| {
            json!({"ask_id": "ask_1", "run_id": "run_1", "repo": REPO, "device_id": "dev_maple",
                "round": 1, "kind": kind, "subject": subject, "can_always": false,
                "asked_at": "2026-12-22T15:00:00Z", "deadline": "2026-12-22T15:10:00Z",
                "answer": answer})
        };
        let a = match path.rsplit('/').next().unwrap_or("") {
            "events" => {
                let n = body["events"].as_array().map_or(0, |e| e.len());
                let last = body["events"][n.saturating_sub(1)]["seq"].clone();
                json!({"acked_seq": last.as_u64().unwrap_or(0), "taken": n})
            }
            "upload" => json!({"verdict": "accepted"}),
            "finish" => json!({"next": ""}),
            "asks" => ask(&body["kind"], &body["subject"], "pending"),
            "ask_1" => ask(&json!("setup"), &json!("x"), &heard.answer.lock().unwrap()),
            "takeover" => json!({"whose": "yours", "taken_at": "the first", "message": "Yours"}),
            "mcp" => json!({"jsonrpc": "2.0", "id": body["id"], "result": {"tools": []}}),
            _ => json!({}),
        };
        let taken = heard.taken.lock().unwrap().clone();
        let taken = taken.is_some_and(|(at, shared)| {
            if path.ends_with(at) || body.to_string().contains(at) {
                shared.signal(Signal::HandedOver);
            }
            matches!(shared.current(), Some(Signal::HandedOver))
        });
        let own = path.ends_with("/upload") && body["repo"].as_str().unwrap_or("").is_empty();
        let own_refused = *heard.own_refused.lock().unwrap();
        let (status, a) = match own_refused.filter(|_| own) {
            _ if taken && !path.ends_with("/takeover") => (503, a),
            Some(409) => (409, json!({"code": "epoch_moved", "message": "Moved on"})),
            Some(other) => (other, a),
            None => (200, a),
        };
        heard.posts.lock().unwrap().push((path, body));
        (status, a.to_string().into_bytes())
    };
    write!(
        s,
        "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        answer.len()
    )
    .ok()?;
    s.write_all(&answer).ok()
}

fn npm(dir: &Path, args: &[&str]) -> String {
    let o = Command::new("npm")
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&o.stderr).to_string();
    assert!(o.status.success(), "npm {args:?}: {text}");
    String::from_utf8_lossy(&o.stdout).trim().to_string()
}

fn package(dir: &Path, name: &str, says: &str) {
    std::fs::create_dir_all(dir).unwrap();
    put(
        dir,
        "package.json",
        &json!({"name": name, "version": "1.0.0", "main": "index.js"}).to_string(),
    );
    put(dir, "index.js", &format!("module.exports = '{says}';\n"));
}

struct World {
    h: home::testenv::Home,
    heard: Arc<Heard>,
    server: String,
    origin: PathBuf,
    /// Each run of the package's install script adds a line here.
    said: PathBuf,
    main: String,
}

struct Round {
    /// What the session saw (`tests/session_claude.js`).
    did: Value,
    /// The run page's last word on the project.
    used: Value,
    finish: Value,
    uploads: Vec<Value>,
    asks: Vec<Value>,
}

impl World {
    /// A repository whose default branch has one package of its own and an
    /// install script.
    fn new(name: &str) -> World {
        let h = home::testenv::home(name);
        home::ensure().unwrap();
        let heard = Arc::new(Heard::default());
        let server = serve(heard.clone());
        let origin = h.dir.join("origin");
        std::fs::create_dir_all(&origin).unwrap();
        git_in(&origin, &["init", "-q", "-b", "main"]);
        for k in ["allowFilter", "allowAnySHA1InWant"] {
            git_in(&origin, &["config", &format!("uploadpack.{k}"), "true"]);
        }
        let w = World {
            said: h.dir.join("said"),
            h,
            heard,
            server,
            origin,
            main: String::new(),
        };
        put(&w.origin, ".gitignore", "node_modules/\n");
        put(
            &w.origin,
            ".npmrc",
            &format!(
                "registry={}/\naudit=false\nfund=false\nupdate-notifier=false\nfetch-retries=0\n",
                w.server
            ),
        );
        package(&w.origin.join("packages/dates"), "larkspur-dates", "dates");
        w.wants(&[("larkspur-dates", "file:packages/dates")]);
        w.script("main");
        let main = commit(&w.origin, "main");
        World { main, ..w }
    }

    fn wants(&self, all: &[(&str, &str)]) {
        let all: serde_json::Map<String, Value> =
            all.iter().map(|(n, v)| (n.to_string(), json!(v))).collect();
        let p = json!({"name": "checkout", "version": "1.0.0", "private": true,
            "scripts": {"postinstall": "node mark.js"}, "dependencies": all});
        put(&self.origin, "package.json", &p.to_string());
        let args = ["install", "--package-lock-only", "--ignore-scripts"];
        npm(&self.origin, &args);
    }

    fn script(&self, who: &str) {
        let text = format!(
            "require('fs').appendFileSync({}, '{who}' + (process.env.IN_SESSION ? ' in the session' : '') + '\\n');\n",
            json!(self.said.to_string_lossy())
        );
        put(&self.origin, "mark.js", &text);
    }

    /// A branch from `main`, changed by `change`: its commit.
    fn branch(&self, name: &str, change: impl FnOnce(&World)) -> String {
        git_in(&self.origin, &["checkout", "-q", "-b", name, &self.main]);
        change(self);
        let sha = commit(&self.origin, name);
        git_in(&self.origin, &["checkout", "-q", "main"]);
        sha
    }

    fn said(&self) -> String {
        std::fs::read_to_string(&self.said).unwrap_or_default()
    }

    fn round(&self, run_id: &str, base: &str, setup: &str, steps: Value, answer: &str) -> Round {
        self.round_of(run_id, base, setup, steps, answer, Value::Null)
    }

    /// `check_only`: the round's, when it only checks.
    fn round_of(
        &self,
        run_id: &str,
        base: &str,
        setup: &str,
        steps: Value,
        answer: &str,
        check_only: Value,
    ) -> Round {
        let claude = self.h.dir.join("claude-bin");
        std::fs::create_dir_all(&claude).unwrap();
        let from = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/session_claude.js");
        std::fs::copy(from, claude.join("claude")).unwrap();
        put(&claude, "steps.json", &steps.to_string());
        home::remove(&claude.join("did.json"));
        std::env::set_var("CODERHELM_CLAUDE_BIN", claude.join("claude"));
        git::stand_in::set(URL, &self.origin);
        let part = format!("url.file://{}.insteadOf={PART_URL}", self.origin.display());
        git::stand_in::more(&[part]);
        self.heard.posts.lock().unwrap().clear();
        *self.heard.answer.lock().unwrap() = answer.into();

        let mut claimed: Claimed = serde_json::from_value(json!({
            "run_id": run_id, "round": 1, "epoch": 1, "lease_until": "2026-12-22T18:00:00Z",
            "run_token": "rt",
            "clone": {"url": URL, "username": "x-access-token", "token": "t",
                "expires_at": "2026-12-22T18:00:00Z"},
            "brief": {"run_id": run_id, "round": 1, "kind": "initial", "ticket_key": "SHOP-412",
                "ticket_title": "Keep the postcode", "repo": REPO, "base_branch": "main",
                "base_sha": base, "check_only": check_only,
                "limits": {"max_turns": 4, "wall_minutes": 15, "stall_minutes": 15}}
        }))
        .unwrap();
        if steps["in"].is_array() {
            let part = json!([{"repo": PART, "base_branch": "main", "base_sha": base}]);
            claimed.brief.parts = serde_json::from_value(part).unwrap();
            let mut grant = claimed.clone.clone();
            grant.url = PART_URL.into();
            claimed.part_clones = vec![grant];
        }
        claimed.brief.limits.commands = self.heard.commands.lock().unwrap().clone();
        let mut ctx = Ctx {
            api: Arc::new(Api::signed_in(&self.server)),
            device_id: "dev_maple".into(),
            team: TeamState::default(),
            allowed: vec![AllowedCommand {
                shape: "npm install".into(),
                repo: REPO.into(),
                note: String::new(),
                on: true,
            }],
            services: Vec::new(),
            runner_bin: PathBuf::from("/usr/local/bin/coderhelm"),
            cfg: home::Config::default(),
            person: Default::default(),
        };
        for shape in self.heard.own_rules.lock().unwrap().iter() {
            ctx.allowed.push(AllowedCommand {
                shape: shape.clone(),
                repo: REPO.into(),
                note: String::new(),
                on: true,
            });
        }
        ctx.team.own_mcp.on = false;
        ctx.person.projects.insert(
            REPO.into(),
            runner_api::project::RepoProject {
                confirmed: true,
                setup: setup.into(),
                ..Default::default()
            },
        );
        let shared = Arc::new(shared_for_tests(run_id));
        if let Some((at, s)) = self.heard.taken.lock().unwrap().as_mut() {
            *s = shared.clone();
            ctx.person.local_review = true;
            if *at == "checking" {
                claimed.brief.recheck = serde_json::from_value(json!({
                    "steps": [{"label": "Tests", "command": "sleep 3"}]
                }))
                .unwrap();
                let run = run_id.to_string();
                std::thread::spawn(move || {
                    let now = || crate::runs::find(&crate::runs::list(), &run);
                    while now().is_none_or(|e| e.state != "checking") {
                        std::thread::sleep(Duration::from_millis(20));
                    }
                    // Pressed at this machine, before the server says it.
                    crate::orders::give(&run, &crate::orders::Order::HandOver).unwrap();
                });
            }
        }
        run(ctx, claimed, shared);
        std::env::remove_var("CODERHELM_CLAUDE_BIN");

        let posts = self.heard.posts.lock().unwrap().clone();
        let to = |end: &str| -> Vec<Value> {
            let all = posts.iter().filter(|(p, _)| p.ends_with(end));
            all.map(|(_, b)| b.clone()).collect()
        };
        let events: Vec<Value> = to("/events")
            .iter()
            .flat_map(|b| b["events"].as_array().cloned().unwrap_or_default())
            .collect();
        let used = events.iter().rev().find(|e| e["kind"] == "project");
        let finish = to("/finish").pop().unwrap_or_default();
        let did = match std::fs::read_to_string(claude.join("did.json")) {
            Ok(did) => did,
            Err(_) if check_only.is_object() => "null".into(),
            Err(_) => panic!("the session didn't run: {finish}"),
        };
        Round {
            did: serde_json::from_str(&did).unwrap(),
            used: used.map(|e| e["used"].clone()).unwrap_or_default(),
            finish,
            uploads: to("/upload"),
            asks: to("/asks"),
        }
    }
}

impl Round {
    /// It finished, with the session's own change and nothing setup made.
    fn done(&self) {
        assert_eq!(self.finish["outcome"], "done", "{}", self.finish);
        assert_eq!(self.uploads.len(), 1);
        let sent = self.uploads[0]["commits"].to_string();
        assert!(sent.contains("change.txt"), "{sent}");
        for not in ["node_modules", "package-lock.json", "mark.js", "index.js"] {
            assert!(!sent.contains(not), "{not}: {sent}");
        }
    }

    fn offers_setup(&self) -> bool {
        let tools = self.did["tools"].as_array().unwrap();
        tools.iter().any(|t| t == "run_setup")
    }

    fn notes(&self) -> String {
        self.used["notes"].to_string()
    }
}

/// The run moved on before the round's own upload, which lands what another
/// repository's brought: that work stays here, also when it is the upload
/// after a restart that hears it.
#[test]
fn another_repositorys_work_is_kept_until_the_round_landed_it() {
    let w = World::new("round-parts");
    for (run, first) in [("run_1", 409), ("run_2", 503)] {
        *w.heard.own_refused.lock().unwrap() = Some(first);
        let both = json!({"in": ["checkout", "payments"]});
        let r = w.round(run, &w.main, "", both, "");
        let sent = |repo: &str| r.uploads.iter().filter(|u| u["repo"] == repo).count();
        assert_eq!(sent(PART), 1, "{:?}", r.uploads);
        if first == 503 {
            assert!(journal_path(run).exists(), "it is sent later");
            *w.heard.own_refused.lock().unwrap() = Some(409);
            let api = Api::signed_in(&w.server);
            crate::checkpoint::salvage_all(&api, "dev_maple", &[], false);
        }
        assert!(!home::work_dir().join(run).exists(), "{run}: a copy stayed");
        for repo in [REPO, PART] {
            let kept = crate::kept::newest(run, "SHOP-412", repo);
            let (_, kept) = kept.unwrap_or_else(|| panic!("{run}: {repo} is gone"));
            let kept = std::fs::read_to_string(kept).unwrap();
            assert!(kept.contains("+changed"), "{kept}");
        }
    }
}

/// What the person allowed here and can't be a rule stays on this machine:
/// CoderHelm hears how many and why, and a problem report holds none of it.
#[test]
fn a_persons_own_rule_that_is_left_out_is_never_sent() {
    let w = World::new("round-own-rules");
    *w.heard.own_rules.lock().unwrap() = vec![
        "DB_PASSWORD=hunter22 npm test *".into(),
        "make -C /Users/priya/code/shop test *".into(),
    ];
    *w.heard.commands.lock().unwrap() = vec![
        "npm test && npm run lint".into(),
        "MODE=quiet npm test".into(),
    ];
    let r = w.round("run_1", &w.main, "", json!({}), "");
    r.done();
    let notes = r.notes();
    assert!(notes.contains("npm test && npm run lint"), "{notes}");
    assert!(notes.contains("and 1 more, and 2 of your own"), "{notes}");
    let sent = format!("{:?}", w.heard.posts.lock().unwrap());
    let report = crate::log::recent(24).join("\n");
    assert!(report.contains("allowed_command_dropped"), "{report}");
    for private in ["DB_PASSWORD", "hunter22", "priya", "MODE=quiet"] {
        assert!(!notes.contains(private), "{private}: {notes}");
        assert!(!sent.contains(private), "{private} was sent: {sent}");
        assert!(!report.contains(private), "{private}: {report}");
    }
    let (log, _) = crate::runlog::read_from("run_1", 0);
    let log: Vec<_> = log.into_iter().map(|l| l.text).collect();
    let log = log.join("\n");
    assert!(log.contains("make -C /Users/priya/code/shop test"), "{log}");
}

fn kept_of(run: &str, repo: &str) -> Option<String> {
    let (_, at) = crate::kept::newest(run, "SHOP-412", repo)?;
    std::fs::read_to_string(at).ok()
}

/// A round over two repositories that ends before its own final upload: the
/// other repository's work went nowhere, and stays here. So it is after a
/// session that stopped, and after a restart, which sends a checkpoint of the
/// round's own repository only. A round that landed leaves nothing here.
#[test]
fn another_repositorys_work_stays_when_the_round_ends_early() {
    let w = World::new("round-parts-early");
    for (run, ends) in [
        ("run_1", "done"),
        ("run_2", "stopped"),
        ("run_3", "restart"),
    ] {
        let mut steps = json!({"in": ["checkout", "payments"]});
        if ends == "stopped" {
            steps["ends"] = "error_max_turns".into();
        }
        *w.heard.own_refused.lock().unwrap() = (ends == "restart").then_some(503);
        let r = w.round(run, &w.main, "", steps, "");
        if ends == "restart" {
            // As a runner that was killed leaves it.
            let read = std::fs::read(journal_path(run)).unwrap();
            let mut j: Journal = serde_json::from_slice(&read).unwrap();
            j.pending = None;
            write_journal(&j);
            *w.heard.own_refused.lock().unwrap() = None;
            let api = Api::signed_in(&w.server);
            crate::checkpoint::salvage_all(&api, "dev_maple", &[], true);
            assert!(!journal_path(run).exists());
        }
        let kinds: Vec<_> = r.uploads.iter().map(|u| u["kind"].clone()).collect();
        let part = kept_of(run, PART);
        assert_eq!(part.is_some(), ends != "done", "{ends}: {kinds:?}");
        assert!(part.is_none_or(|p| p.contains("+changed")), "{ends}");
        assert_eq!(kept_of(run, REPO), None, "{ends}: CoderHelm has it");
        assert!(
            !home::work_dir().join(run).exists(),
            "{ends}: a copy stayed"
        );
    }
}

/// Work that can't be committed in one of the round's copies: nothing lands
/// as if it were all of it, the round says why, and the work stays here. So
/// it is after a restart as well.
#[test]
fn a_round_whose_work_cant_be_committed_lands_nothing() {
    let w = World::new("round-not-saved");
    // Another repository's work lands with the round's own, never alone.
    let own = |u: &Value| u["repo"].as_str().unwrap_or("").is_empty();
    let is_final = |u: &Value| u["kind"] == "final" && own(u);
    for (run, locked) in [("run_1", "checkout"), ("run_2", "payments")] {
        let steps = json!({"in": ["checkout", "payments"], "locked": locked});
        let r = w.round(run, &w.main, "", steps, "");
        assert_eq!(r.finish["code"], "R-NOT-SAVED", "{locked}: {}", r.finish);
        assert!(!r.uploads.iter().any(is_final), "{locked}: {:?}", r.uploads);
        let (log, _) = crate::runlog::read_from(run, 0);
        let said = |l: &crate::runlog::Line| l.text.contains("couldn't be committed");
        assert!(log.iter().any(said), "{locked}: {log:?}");
        let repo = if locked == "checkout" { REPO } else { PART };
        let kept = kept_of(run, repo);
        assert!(kept.is_some_and(|k| k.contains("+changed")), "{locked}");
    }

    *w.heard.own_refused.lock().unwrap() = Some(503);
    w.round("run_3", &w.main, "", json!({}), "");
    assert!(journal_path("run_3").exists(), "it is sent later");
    let copy = home::work_dir().join("run_3");
    // The session's file is committed by now; this one isn't.
    std::fs::write(copy.join("late.txt"), "late\n").unwrap();
    let own = crate::copies::of(&copy).unwrap().own;
    std::fs::write(own.join("index.lock"), "").unwrap();
    *w.heard.own_refused.lock().unwrap() = None;
    w.heard.posts.lock().unwrap().clear();
    let api = Api::signed_in(&w.server);
    crate::checkpoint::salvage_all(&api, "dev_maple", &[], false);
    let posts = w.heard.posts.lock().unwrap().clone();
    assert!(!posts.iter().any(|(_, b)| is_final(b)), "{posts:?}");
    let ended = posts.iter().find(|(p, _)| p.ends_with("/finish"));
    assert_eq!(ended.unwrap().1["code"], "R-NOT-SAVED", "{posts:?}");
}

/// Neither a patch nor the copy itself can go where work is kept: every copy
/// stays as it is, whoever wants it gone, and goes once its work is kept.
#[test]
fn a_copy_whose_work_cannot_be_kept_stays() {
    let w = World::new("round-not-kept");
    home::remove(&crate::kept::dir());
    std::fs::write(crate::kept::dir(), "a file").unwrap();
    *w.heard.own_refused.lock().unwrap() = Some(409);
    let both = json!({"in": ["checkout", "payments"]});
    w.round("run_1", &w.main, "", both, "");
    let root = home::work_dir().join("run_1");
    let there = |what: &str| {
        for repo in ["checkout", "payments"] {
            let text = std::fs::read_to_string(root.join(repo).join("change.txt"));
            assert_eq!(text.unwrap_or_default(), "changed\n", "{repo}: {what}");
            assert!(root.join(repo).join(".git").exists(), "{repo}: {what}");
        }
    };
    there("the round ended");
    let old = Command::new("touch")
        .args(["-t", "202601010000"])
        .arg(&root)
        .status();
    assert!(old.unwrap().success());
    assert_eq!(crate::project::sweep_copies(&[]), 0);
    there("a day later");
    assert_eq!(crate::handover::folder_for("run_1").unwrap(), "run_1.2");
    let clone = home::clone_dir(REPO);
    assert!(git::add_worktree(&clone, &root.join("checkout"), "x", &w.main).is_err());
    there("another round's copy");
    let (log, _) = crate::runlog::read_from("run_1", 0);
    let said = log.iter().filter(|l| l.text.contains("so its copy stays"));
    assert_eq!(said.count(), 2, "{log:?}");

    home::remove(&crate::kept::dir());
    assert_eq!(crate::project::sweep_copies(&[]), 1);
    assert!(!root.exists());
    for repo in [REPO, PART] {
        assert!(kept_of("run_1", repo).unwrap().contains("+changed"));
    }
}

#[test]
fn a_first_round_runs_setup_as_it_is() {
    let w = World::new("round-first");
    let r = w.round("run_1", &w.main, "npm install", json!({}), "");
    r.done();
    assert_eq!(w.said(), "main\n");
    assert_eq!(r.did["before"]["larkspur-dates"], "dates");
    assert_eq!(r.used["setup"]["ok"], true, "{}", r.used);
    assert_eq!(r.notes(), "null");
    assert!(!r.offers_setup() && r.asks.is_empty());
}

/// A person took over the first round's copy. The run's next round here works
/// beside it: nothing of theirs moves or changes, and the round finishes as
/// any other, whatever state their copy or its record is in.
#[test]
fn a_round_after_a_takeover_leaves_the_persons_copy_alone() {
    let w = World::new("round-beside");
    let clone = home::clone_dir(REPO);
    std::fs::create_dir_all(clone.parent().unwrap()).unwrap();
    let from = w.origin.to_string_lossy().to_string();
    git_in(&w.h.dir, &["clone", "-q", &from, &clone.to_string_lossy()]);
    for (run, damaged) in [("run_1", false), ("run_2", true)] {
        let hers = home::work_dir().join(run);
        let own = format!("coderhelm/{run}");
        git::add_worktree(&clone, &hers, &own, &w.main).unwrap();
        crate::handover::keep(run, "SHOP-412", REPO, 1, &w.main, &hers, "", false);
        if damaged {
            std::fs::write(crate::handover::path(run), "{\"run_id\": ").unwrap();
        }
        put(&hers, "total.txt", "hers\n");

        w.round(run, &w.main, "", json!({}), "").done();

        let total = std::fs::read_to_string(hers.join("total.txt")).unwrap();
        assert_eq!(total, "hers\n");
        assert!(
            !hers.join("change.txt").exists(),
            "the round worked in her copy"
        );
        let on = git_in(&hers, &["rev-parse", "--abbrev-ref", "HEAD"]);
        assert_eq!(on.trim(), own);
        assert!(crate::handover::keeps(&hers));
        // The run went on without it: no give back sends it any more.
        assert!(crate::handover::mine(run).is_none());
        let (log, _) = crate::runlog::read_from(run, 0);
        let said = log.iter().any(|l| l.text.contains("went on without it"));
        assert_eq!(said, !damaged, "{log:?}");
        let beside = home::work_dir().join(format!("{run}.2"));
        assert!(!beside.exists(), "the round's own copy stayed");
    }
}

/// The person takes the run over after Claude is done and before the round
/// is: while its rules for the review come, while the work goes up, at the
/// finish. The copy is theirs with everything in it, at once.
#[test]
fn a_takeover_while_the_round_finishes_keeps_its_copy() {
    let w = World::new("round-taken");
    for (run, at) in [
        ("run_1", "review_rules"),
        ("run_2", "checking"),
        ("run_3", "/upload"),
        ("run_4", "/finish"),
    ] {
        let nobody = Arc::new(shared_for_tests("x"));
        *w.heard.taken.lock().unwrap() = Some((at, nobody));
        let began = Instant::now();
        w.round(run, &w.main, "", json!({}), "");
        assert!(began.elapsed() < Duration::from_secs(60), "{at}: it waited");
        let h = crate::handover::mine(run).unwrap_or_else(|| panic!("{at}: no copy is kept"));
        let wt = PathBuf::from(&h.worktree);
        let text = std::fs::read_to_string(wt.join("change.txt")).unwrap_or_default();
        assert_eq!(text, "changed\n", "{at}");
        assert!(!git::uncommitted(&wt), "{at}: the work isn't committed");
        assert!(!journal_path(run).exists(), "{at}: it would be sent again");
        assert_eq!(h.taken_at, "the first", "{at}");
    }
}

#[test]
fn a_later_round_that_adds_no_package_finds_them_installed() {
    let w = World::new("round-later");
    let work = w.branch("work", |w| put(&w.origin, "page.txt", "new\n"));
    let r = w.round("run_1", &work, "npm install", json!({}), "");
    r.done();
    assert_eq!(w.said(), "main\n");
    assert_eq!(r.did["before"]["larkspur-dates"], "dates");
    assert_eq!(r.used["setup"]["ok"], true, "{}", r.used);
    assert!(r
        .notes()
        .contains("changes nothing about what is installed"));
    assert!(r.asks.is_empty());
}

#[test]
fn a_later_round_that_adds_a_package_installs_it_in_the_session() {
    let w = World::new("round-adds");
    let work = w.branch("work", |w| {
        package(&w.origin.join("packages/money"), "larkspur-money", "money");
        w.wants(&[
            ("larkspur-dates", "file:packages/dates"),
            ("larkspur-money", "file:packages/money"),
        ]);
        w.script("work");
    });
    let r = w.round("run_1", &work, "npm install", json!({"install": true}), "");
    r.done();
    // Before the session, only what the default branch installs.
    assert_eq!(w.said(), "main\nwork in the session\n");
    assert_eq!(r.did["before"]["larkspur-dates"], "dates");
    assert_eq!(r.did["before"]["larkspur-money"], Value::Null);
    assert_eq!(r.did["install"]["code"], 0, "{}", r.did["install"]);
    assert_eq!(r.did["after"]["larkspur-money"], "money");
    assert_eq!(r.used["setup"]["ok"], true, "{}", r.used);
    assert!(
        r.notes()
            .contains("changes package-lock.json, package.json"),
        "{}",
        r.notes()
    );
    let prompt = r.did["prompt"].as_str().unwrap();
    assert!(prompt.contains("this branch changes package-lock.json, package.json"));
    assert!(prompt.contains("run_setup") && r.offers_setup());
    // The sandbox opens only a cache folder that is there from the start.
    assert_eq!(r.did["cache"], json!({"there": true, "open": true}));
    assert!(r.asks.is_empty());
}

#[test]
fn a_repository_without_a_setup_command_starts_as_before() {
    let w = World::new("round-none");
    let work = w.branch("work", |w| w.script("work"));
    for (run_id, base) in [("run_1", &w.main), ("run_2", &work)] {
        let r = w.round(run_id, base, "", json!({}), "");
        r.done();
        assert_eq!(w.said(), "");
        assert_eq!(r.used["setup"], Value::Null);
        assert_eq!(r.notes(), "null");
        assert!(!r.offers_setup() && r.asks.is_empty());
        assert!(!r.did["prompt"].as_str().unwrap().contains("run_setup"));
    }
}

#[test]
fn a_package_the_session_cant_have_is_installed_with_one_yes() {
    if crate::repro::Sandbox::detect() == crate::repro::Sandbox::None {
        return;
    }
    let w = World::new("round-asks");
    let packed = w.h.dir.join("private");
    package(&packed, "larkspur-private", "private");
    let file = npm(&packed, &["pack", "--silent"]);
    *w.heard.package.lock().unwrap() = std::fs::read(packed.join(file)).unwrap();
    let adds = |w: &World| {
        w.wants(&[
            ("larkspur-dates", "file:packages/dates"),
            ("larkspur-private", "1.0.0"),
        ]);
        w.script("work");
    };
    let work = w.branch("work", adds);
    let next = w.branch("next", |w| {
        adds(w);
        put(&w.origin, "page.txt", "new\n");
    });
    let steps = json!({"install": true, "ask": 2});

    let r = w.round("run_1", &work, "npm install", steps.clone(), "once");
    r.done();
    assert!(w.heard.refused.load(Ordering::SeqCst) > 0);
    assert_ne!(r.did["install"]["code"], 0);
    // One ask, however often the session calls: the command, the commit
    // and the files.
    assert_eq!(r.asks.len(), 1, "{:?}", r.asks);
    assert_eq!(r.asks[0]["kind"], "setup");
    assert_eq!(
        r.asks[0]["subject"].as_str().unwrap(),
        format!(
            "npm install at commit {}, which changes package-lock.json, package.json and 1 more file",
            &work[..12]
        )
    );
    // One run of it, for that commit, and what it installed is there.
    assert_eq!(w.said(), "main\nwork\n");
    assert_eq!(r.did["said"][0], r.did["said"][1]);
    assert_eq!(r.did["said"][0]["error"], false, "{}", r.did["said"]);
    assert_eq!(r.did["after"]["larkspur-private"], "private");
    assert_eq!(r.did["after"]["larkspur-dates"], "dates");
    assert_eq!(r.used["setup"]["ok"], true, "{}", r.used);
    assert!(r.used["setup"]["note"]
        .as_str()
        .unwrap()
        .contains("with a yes"));

    // The next commit is asked about again, and a no runs nothing.
    std::fs::remove_file(&w.said).unwrap();
    let r = w.round("run_2", &next, "npm install", steps, "deny");
    r.done();
    assert_eq!(r.asks.len(), 1);
    let subject = r.asks[0]["subject"].as_str().unwrap();
    assert!(subject.contains(&next[..12]), "{subject}");
    assert_eq!(w.said(), "main\n");
    assert_eq!(r.did["said"][0]["error"], true);
    assert_eq!(r.did["after"]["larkspur-private"], Value::Null);
    assert_eq!(r.used["setup"]["ok"], false);
    assert!(r.used["setup"]["note"]
        .as_str()
        .unwrap()
        .contains("no yes from the machine's owner"));
}

/// A round that only checks starts from the code that lands: no coding
/// session runs, and that code comes back as it is.
#[test]
fn a_round_that_only_checks_writes_nothing_of_its_own() {
    let w = World::new("rounds_check_only");
    let lands = w.branch("lands", |w| put(&w.origin, "change.txt", "as it lands\n"));
    let r = w.round_of(
        "run_1",
        &w.main,
        "",
        json!([]),
        "",
        json!({"commit": lands, "description": "Keeps the postcode."}),
    );
    r.done();
    assert!(r.did.is_null(), "a session ran: {}", r.did);
}
