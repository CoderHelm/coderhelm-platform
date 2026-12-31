//! `coderhelm show` and `coderhelm answer` as a script uses them: the real
//! program in a fresh HOME against a stand-in server. What a run asks is
//! printed, answers go out in the run page's own shape, and a refusal is
//! words on stderr with nothing on stdout.
//!
//! Invented data only.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::fd::{FromRawFd, OwnedFd};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Value};

const KEY: &str = "answer-test-key";
const ONE: &str = "01JRUNWITHONEQUESTIONAAAAA";
const TWO: &str = "01JRUNWITHTWOQUESTIONSAAAA";
/// Older than the newest runs: found by its whole id alone.
const OLD: &str = "01JOLDERRUNASKSTOOAAAAAAAA";
/// What FERN-1 goes on in once it is answered.
const NEXT: &str = "01JRUNZZZTHATGOESONAAAAAAA";
/// Two runs of one ticket, in two repositories.
const BOTH: [&str; 2] = ["01JRUNBOTHASKONEAAAAAAAAAA", "01JRUNBOTHASKTWOAAAAAAAAAA"];
/// An older run that asks, and a newer one of its ticket that works.
const ASKS: &str = "01JRUNOLDERTHATASKSAAAAAAA";
const WORKS: &str = "01JRUNZNEWERTHATWORKSAAAAA";
const NONE: &str = "01JRUNTHATASKSNOTHINGAAAAA";

/// The path of each question the program asked, beside what it sent.
static ASKED: Mutex<Vec<String>> = Mutex::new(Vec::new());

type Posts = Arc<Mutex<Vec<(String, Value)>>>;

struct World {
    home: PathBuf,
    posts: Posts,
}

impl Drop for World {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.home);
    }
}

fn request(c: &mut TcpStream) -> Option<(String, String)> {
    let (mut got, mut buf) = (Vec::new(), [0u8; 8192]);
    loop {
        let n = c.read(&mut buf).ok().filter(|n| *n > 0)?;
        got.extend_from_slice(&buf[..n]);
        let text = String::from_utf8_lossy(&got).to_string();
        let Some(h) = text.find("\r\n\r\n") else {
            continue;
        };
        let len = text[..h]
            .lines()
            .filter_map(|l| l.split_once(':'))
            .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
            .and_then(|(_, v)| v.trim().parse::<usize>().ok())
            .unwrap_or(0);
        if got.len() >= h + 4 + len {
            let path = text.split(' ').nth(1).unwrap_or("").to_string();
            return Some((path, text[h + 4..].to_string()));
        }
    }
}

fn run(id: &str, ticket: &str, questions: Value) -> Value {
    json!({"run_id": id, "ticket": ticket, "title": "Show the total", "status": "needs_input",
        "mine": true, "reason": "Answer CoderHelm's question", "questions": questions})
}

fn serve(posts: &Posts, takes_answers: bool, mut c: TcpStream) {
    let Some((path, body)) = request(&mut c) else {
        return;
    };
    ASKED.lock().unwrap().push(path.clone());
    let q1 = json!({"id": "q1", "question": "Which stores\nget it?\u{1b}[2J", "why": "Each has its own page.",
        "suggestions": ["Online only", "Every store"], "changes": "One page or three.",
        "checked": ["pages/total.tsx"]});
    let q2 = json!({"id": "q2", "question": "Is tax shown?"});
    let newest = vec![
        run(ONE, "FERN-1", json!([q1])),
        run(TWO, "FERN-2", json!([q1, q2])),
        run(NONE, "FERN-3", json!([])),
        run(BOTH[0], "FERN-5", json!([q2])),
        run(BOTH[1], "FERN-5", json!([q2])),
        run(ASKS, "FERN-6", json!([q2])),
        run(WORKS, "FERN-6", json!([])),
    ];
    let (status, out) = if path.ends_with("/token/refresh") {
        (
            200,
            json!({"access_token": "at", "expires_in": 900, "refresh_token": "rt_1",
            "device_id": "dev_maple", "team_id": "TEAM#l", "team_name": "Larkspur",
            "person_name": "Priya", "scope": "runner"}),
        )
    } else if path.ends_with(&format!("{WORKS}/now")) {
        let v = json!({"live": {"working": true, "needs_you": false, "now": "Writing the code",
                "tasks_done": 1, "tasks_total": 2, "can": ["say", "cancel"]},
            "tasks": [{"id": "t1", "title": "Add it", "state": "done"},
                {"id": "t2", "title": "Test it"}],
            "pull_requests": [{"url": "https://github.com/fernway/shop/pull/31", "number": 31,
                "repo": "fernway/shop", "state": "draft", "checks": "running"}]});
        (200, v)
    } else if path.contains("/team-runs") {
        let mut runs = newest;
        if path.contains("now=1") {
            for r in &mut runs {
                r["live"] = json!({"working": false, "needs_you": true, "now": "Asks you",
                    "can": ["say", "answer"]});
            }
        }
        if path.contains(OLD) {
            runs.push(run(OLD, "FERN-4", json!([q2])));
        }
        if posts.lock().unwrap().iter().any(|(p, _)| p.contains(ONE)) {
            runs.push(run(NEXT, "FERN-1", json!([])));
        }
        if !takes_answers {
            // From before this command: a run's row says no questions.
            for r in &mut runs {
                r.as_object_mut().unwrap().remove("questions");
            }
        }
        (200, json!({ "runs": runs }))
    } else if path.ends_with("/answer") && takes_answers {
        let v: Value = serde_json::from_str(&body).unwrap();
        let blank = v["answers"].as_array().is_none_or(|a| a.is_empty());
        posts.lock().unwrap().push((path, v));
        if blank {
            (
                400,
                json!({"code": "invalid", "message": "Write an answer to at least one question."}),
            )
        } else {
            (
                200,
                json!({"status": "continuing", "run_id": "01JTHENEXTRUN"}),
            )
        }
    } else {
        (404, json!({}))
    };
    let out = out.to_string();
    let _ = write!(
        c,
        "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{out}",
        out.len()
    );
}

struct Ran {
    code: Option<i32>,
    out: String,
    err: String,
}

impl World {
    fn new(name: &str, takes_answers: bool) -> World {
        let home = std::env::temp_dir().join(format!("chr-answer-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&home);
        std::fs::create_dir_all(home.join(".coderhelm")).unwrap();
        let home = std::fs::canonicalize(&home).unwrap();
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let at = format!("http://{}", l.local_addr().unwrap());
        let posts = Posts::default();
        let p = posts.clone();
        std::thread::spawn(move || {
            for c in l.incoming().map_while(Result::ok) {
                let p = p.clone();
                std::thread::spawn(move || serve(&p, takes_answers, c));
            }
        });
        std::fs::write(
            home.join(".coderhelm/config.json"),
            json!({"server": at, "device_id": "dev_maple", "team_id": "TEAM#l"}).to_string(),
        )
        .unwrap();
        static ENV: Mutex<()> = Mutex::new(());
        let _g = ENV.lock().unwrap_or_else(|e| e.into_inner());
        std::env::set_var("CODERHELM_HOME", home.join(".coderhelm"));
        std::env::set_var("CODERHELM_KEYSTORE", "file");
        std::env::set_var("CODERHELM_KEYSTORE_KEY", KEY);
        use coderhelm_runner::keystore;
        keystore::set(keystore::REFRESH, "rt_0").unwrap();
        World { home, posts }
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut c = Command::new(env!("CARGO_BIN_EXE_coderhelm"));
        c.args(args)
            .env_clear()
            .env("HOME", &self.home)
            .env("PATH", "/usr/bin:/bin")
            .env("CODERHELM_HOME", self.home.join(".coderhelm"))
            .env("CODERHELM_LINK_DIRS", "")
            .env("CODERHELM_KEYSTORE", "file")
            .env("CODERHELM_KEYSTORE_KEY", KEY)
            .env("CODERHELM_NO_UNIT", "1")
            .env("CODERHELM_NOTIFY", "off")
            .env("CODERHELM_NO_BROWSER", "1");
        c
    }

    /// The command in a terminal. Each step waits for words on the screen,
    /// then types: all of it at once, as a paste arrives.
    fn in_a_terminal(&self, args: &[&str], steps: &[(&str, &str)]) -> (Option<i32>, String) {
        let (mut a, mut b) = (0, 0);
        let none = std::ptr::null_mut();
        // SAFETY: openpty fills two descriptors that are owned from here.
        let (mut at, line) = unsafe {
            let made = libc::openpty(
                &mut a,
                &mut b,
                none,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            );
            assert_eq!(made, 0);
            (std::fs::File::from_raw_fd(a), OwnedFd::from_raw_fd(b))
        };
        let end = || Stdio::from(line.try_clone().unwrap());
        let mut child = self
            .command(args)
            .env("TERM", "xterm-256color")
            .stdin(end())
            .stdout(end())
            .stderr(end())
            .spawn()
            .unwrap();
        let bytes = Arc::new(Mutex::new(Vec::new()));
        let (mut from, to) = (at.try_clone().unwrap(), bytes.clone());
        std::thread::spawn(move || {
            let mut buf = [0u8; 4096];
            while let Some(n) = from.read(&mut buf).ok().filter(|n| *n > 0) {
                to.lock().unwrap().extend_from_slice(&buf[..n]);
            }
        });
        let said = || String::from_utf8_lossy(&bytes.lock().unwrap()).to_string();
        let started = Instant::now();
        let wait = |what: &str, done: &mut dyn FnMut() -> bool| {
            while !done() {
                assert!(started.elapsed().as_secs() < 60, "{what}: {}", said());
                std::thread::sleep(Duration::from_millis(20));
            }
        };
        for (words, typed) in steps {
            wait(words, &mut || said().contains(words));
            at.write_all(typed.as_bytes()).unwrap();
        }
        let mut code = None;
        wait("its end", &mut || {
            code = child.try_wait().unwrap();
            code.is_some()
        });
        // What it said last is still on its way through the terminal.
        std::thread::sleep(Duration::from_millis(100));
        (code.and_then(|c| c.code()), said())
    }

    fn coderhelm(&self, args: &[&str], stdin: &str) -> Ran {
        let mut c = self
            .command(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        // A command that reads nothing may be gone already.
        let _ = c.stdin.take().unwrap().write_all(stdin.as_bytes());
        let o = c.wait_with_output().unwrap();
        Ran {
            code: o.status.code(),
            out: String::from_utf8_lossy(&o.stdout).into(),
            err: String::from_utf8_lossy(&o.stderr).into(),
        }
    }

    fn posted(&self) -> Vec<(String, Value)> {
        std::mem::take(&mut *self.posts.lock().unwrap())
    }
}

#[test]
fn what_a_run_asks_is_shown_to_a_script_and_to_a_person() {
    let w = World::new("show", true);
    let v: Value =
        serde_json::from_str(&w.coderhelm(&["show", TWO, "--json"], "").out).expect("one object");
    assert_eq!(v["needs_you"], true);
    let q = &v["questions"];
    assert_eq!(q[0]["suggestions"], json!(["Online only", "Every store"]));
    assert_eq!(
        q[1],
        json!({"id": "q2", "question": "Is tax shown?", "why": "", "suggestions": [],
            "changes": "", "checked": []})
    );
    for (id, n) in [(NONE, 0), (OLD, 1), ("fern-1", 1)] {
        let r = w.coderhelm(&["show", id, "--json"], "");
        let v: Value = serde_json::from_str(&r.out).unwrap_or_else(|_| panic!("{id}: {}", r.err));
        assert_eq!(v["questions"].as_array().unwrap().len(), n, "{id}");
    }
    let t = w.coderhelm(&["show", ONE], "").out;
    for line in [
        "question q1: Which stores get it?",
        "  why:     Each has its own page.",
        "  maybe:   Online only",
        "  checked: pages/total.tsx",
    ] {
        assert!(t.contains(line), "{line}\n{t}");
    }
    assert!(!t.contains('\u{1b}'), "{t}");
    assert!(
        t.contains(&format!("coderhelm answer {ONE} \"...\"")),
        "{t}"
    );
}

/// What a program that follows runs reads: the lists it knew stay as they
/// were, and beside them each run is there once with what it does now.
#[test]
fn a_program_reads_what_each_run_does_now() {
    let w = World::new("now", true);
    let v: Value = serde_json::from_str(&w.coderhelm(&["runs", "--json"], "").out).unwrap();
    let all = v["all"].as_array().unwrap();
    let mut ids: Vec<&str> = all.iter().map(|r| r["run_id"].as_str().unwrap()).collect();
    ids.sort_unstable();
    let n = ids.len();
    ids.dedup();
    assert_eq!((ids.len(), n), (7, 7));
    let one = all.iter().find(|r| r["run_id"] == ONE).unwrap();
    assert_eq!(
        (&one["now"], &one["working"], &one["place"]),
        (&json!("Asks you"), &json!(false), &json!("cloud"))
    );
    assert_eq!(one["can"], json!(["say", "answer"]));
    assert!(one.get("tasks_done").is_none(), "not known, so not said");
    let team = v["team"].as_array().unwrap();
    assert!(team.len() == 7 && team.iter().all(|r| r.get("live").is_none()));

    let v: Value = serde_json::from_str(&w.coderhelm(&["show", WORKS, "--json"], "").out).unwrap();
    assert_eq!(
        (&v["working"], &v["now"]),
        (&json!(true), &json!("Writing the code"))
    );
    assert_eq!(
        (&v["tasks_done"], &v["tasks_total"]),
        (&json!(1), &json!(2))
    );
    assert_eq!(v["tasks"][1], json!({"id": "t2", "title": "Test it"}));
    assert_eq!(v["pull_request"]["checks"], "running");
    assert_eq!(
        (&v["expected_end"], &v["expected_from"]),
        (&json!(""), &json!(""))
    );
    // The other tests of this file ask too; a program's questions say so,
    // and none of them says that a person typed.
    let asked = ASKED.lock().unwrap();
    let now = |p: &&String| p.contains("now=1");
    assert!(asked.iter().filter(now).count() >= 3, "{asked:?}");
    assert!(!asked.iter().filter(now).any(|p| p.contains("active=1")));
}

/// CoderHelm doesn't answer: a run in the cloud isn't said to work on the
/// word of an earlier answer, and the exit code says it.
#[test]
fn without_an_answer_a_program_hears_from_when_what_it_reads_is() {
    let w = World::new("offline", true);
    assert_eq!(w.coderhelm(&["show", WORKS, "--json"], "").code, Some(0));
    let config = w.home.join(".coderhelm/config.json");
    let gone = {
        // A port nothing listens on any more.
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        format!("http://{}", l.local_addr().unwrap())
    };
    let gone = json!({"server": gone, "device_id": "dev_maple", "team_id": "TEAM#l"});
    std::fs::write(&config, gone.to_string()).unwrap();
    let r = w.coderhelm(&["show", WORKS, "--json"], "");
    assert_eq!(r.code, Some(1), "{}", r.err);
    assert!(!r.err.trim().is_empty(), "nothing says why");
    let one: Value = serde_json::from_str(&r.out).unwrap();
    let r = w.coderhelm(&["runs", "--json"], "");
    assert_eq!(r.code, Some(1), "{}", r.err);
    let v: Value = serde_json::from_str(&r.out).unwrap();
    let all = v["all"].as_array().unwrap();
    let listed = all.iter().find(|r| r["run_id"] == WORKS).unwrap();
    for v in [&one, listed] {
        for k in ["working", "needs_you", "now", "can"] {
            assert!(v.get(k).is_none(), "{k}: {v}");
        }
        assert!(v["as_of"].as_str().is_some_and(|t| t.ends_with('Z')), "{v}");
    }
}

#[test]
fn answers_go_out_from_a_script_and_in_words() {
    let w = World::new("sent", true);
    let given =
        json!({"answers": [{"question_id": "q2", "answer": "Yes,\nwith \"VAT\" under it"}]});
    let r = w.coderhelm(&["answer", TWO, "--json"], &given.to_string());
    assert_eq!(r.code, Some(0), "{}", r.err);
    let v: Value = serde_json::from_str(&r.out).unwrap();
    assert_eq!(
        (&v["status"], &v["run_id"]),
        (&json!("continuing"), &json!("01JTHENEXTRUN"))
    );
    assert_eq!(
        w.posted(),
        [(format!("/api/runner/runs/{TWO}/answer"), given)]
    );
    for (id, q) in [(ONE, "q1"), (OLD, "q2"), ("fern-6", "q2")] {
        let r = w.coderhelm(&["answer", id, "Online only"], "");
        assert_eq!(r.code, Some(0), "{}", r.err);
        assert!(r.out.contains("goes on in a new run"), "{}", r.out);
        assert_eq!(
            w.posted()[0].1,
            json!({"answers": [{"question_id": q, "answer": "Online only"}]})
        );
    }
}

/// The ticket stands for its newest run, also once this machine knows an
/// earlier one.
#[test]
fn a_ticket_names_the_run_that_goes_on_after_an_answer() {
    let w = World::new("next", true);
    let id = |w: &World| {
        let r = w.coderhelm(&["show", "FERN-1", "--json"], "");
        let v: Value = serde_json::from_str(&r.out).unwrap_or_else(|_| panic!("{}", r.err));
        v["run_id"].as_str().unwrap().to_string()
    };
    assert_eq!((id(&w), id(&w)), (ONE.into(), ONE.into()));
    let r = w.coderhelm(&["answer", "FERN-1", "Online only"], "");
    assert_eq!(r.code, Some(0), "{}", r.err);
    assert_eq!(id(&w), NEXT);
}

#[test]
fn an_answer_that_cannot_go_says_why_and_sends_nothing() {
    let w = World::new("refused", true);
    for (args, stdin, code, why) in [
        (vec!["answer", TWO, "Yes"], "", 5, "asks 2 questions"),
        (vec!["answer", NONE, "Yes"], "", 5, "no question to answer"),
        (vec!["answer", TWO, "--json"], "yes", 2, "couldn't be read"),
        (vec!["answer", ONE], "", 2, "standard input"),
        (vec!["answer"], "", 2, "Which run?"),
        (vec!["answer", ONE, "--help"], "", 2, "no option --help"),
        (
            vec!["answer", ONE, "Yes", "--jsno"],
            "",
            2,
            "no option --jsno",
        ),
        (vec!["answer", ONE, "-json"], "", 2, "no option -json"),
        (vec!["answer", ONE, " "], "", 2, "Write an answer"),
        (vec!["answer", "FERN-5", "Yes"], "", 2, BOTH[0]),
        (vec!["answer", "FERN-99", "Yes"], "", 4, "No run FERN-99"),
    ] {
        let r = w.coderhelm(&args, stdin);
        assert_eq!(r.code, Some(code), "{args:?}: {}", r.err);
        assert!(
            r.err.contains(why) && r.out.is_empty(),
            "{args:?}: {} {}",
            r.err,
            r.out
        );
        assert!(w.posted().is_empty(), "{args:?}");
    }
    // The server's own words, on stderr alone.
    let r = w.coderhelm(&["answer", TWO, "--json"], r#"{"answers":[]}"#);
    assert_eq!((r.code, r.out.as_str()), (Some(5), ""));
    assert!(r.err.contains("at least one question"), "{}", r.err);
    // A server from before this command.
    let old = World::new("old", false);
    let r = old.coderhelm(&["answer", ONE, "Online only"], "");
    assert_eq!((r.code, r.out.as_str()), (Some(5), ""));
    assert!(r.err.contains("Its page says more"), "{}", r.err);
    let given = r#"{"answers":[{"question_id":"q1","answer":"Yes"}]}"#;
    let r = old.coderhelm(&["answer", ONE, "--json"], given);
    assert_eq!((r.code, r.out.as_str()), (Some(5), ""));
    let why = "can't take answers from here yet";
    assert!(r.err.contains(why), "{}", r.err);
    // One that can't be reached isn't a run that doesn't exist.
    let gone =
        json!({"server": "http://127.0.0.1:9", "device_id": "dev_maple", "team_id": "TEAM#l"});
    std::fs::write(old.home.join(".coderhelm/config.json"), gone.to_string()).unwrap();
    let r = old.coderhelm(&["answer", "FERN-1", "Yes"], "");
    assert_eq!((r.code, r.out.as_str()), (Some(3), ""), "{}", r.err);
    assert!(r.err.contains("couldn't be reached"), "{}", r.err);
}

/// A terminal that doesn't mark a paste hands it over key by key, and its
/// line ends are Enter. A marked one stays one answer.
#[test]
fn a_pasted_answer_waits_for_a_yes() {
    let w = World::new("paste", true);
    let paste = "Online only\rbut not the outlet\r";
    let ask = "Send this answer?";
    let down = "\u{1b}[B\r";
    let (code, said) = w.in_a_terminal(&["answer", ONE], &[("Your answer", paste), (ask, down)]);
    assert_eq!(code, Some(1), "{said}");
    assert!(said.contains("Nothing was sent."), "{said}");
    assert!(w.posted().is_empty(), "{said}");
    let (code, said) = w.in_a_terminal(&["answer", ONE], &[("Your answer", paste), (ask, "\r")]);
    assert_eq!(code, Some(0), "{said}");
    assert_eq!(
        w.posted()[0].1,
        json!({"answers": [{"question_id": "q1", "answer": "Online only"}]})
    );
    let marked = "\u{1b}[200~Online only\r\nbut not the outlet\u{1b}[201~\r";
    let (code, said) = w.in_a_terminal(&["answer", ONE], &[("Your answer", marked), (ask, "\r")]);
    assert_eq!(code, Some(0), "{said}");
    assert_eq!(
        w.posted()[0].1,
        json!({"answers": [{"question_id": "q1", "answer": "Online only but not the outlet"}]})
    );
}
