//! `coderhelm talk` and `coderhelm say --json` as a program uses them: the
//! real program in a fresh HOME against a stand-in server.
//!
//! Invented data only.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};

const KEY: &str = "talk-test-key";
const RUN: &str = "01JRUNFORTALKAAAAAAAAAAAAA";
/// It can't take a message.
const FULL: &str = "01JRUNWITHNOROOMAAAAAAAAAA";
const NONE: &str = "01JNOSUCHRUNAAAAAAAAAAAAAA";

#[derive(Default)]
struct Server {
    /// The messages it was sent, each time.
    said: Vec<Value>,
    /// It keeps the next message and never answers.
    drops: bool,
    old: bool,
}

type Shared = Arc<Mutex<Server>>;

struct World {
    home: PathBuf,
    server: Shared,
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

fn say(s: &mut Server, body: &str) -> Option<(u16, Value)> {
    s.said.push(serde_json::from_str(body).unwrap());
    if std::mem::take(&mut s.drops) {
        return None;
    }
    let told = "CoderHelm reads it at its next step and replies here.";
    let mut v = json!({"run_id": RUN, "route": "live", "said": told});
    if !s.old {
        v["id"] = "01JMA".into();
    }
    Some((200, v))
}

fn serve(server: &Shared, mut c: TcpStream) {
    let Some((path, body)) = request(&mut c) else {
        return;
    };
    let (status, out) = if path.ends_with("/token/refresh") {
        let v = json!({"access_token": "at", "expires_in": 900, "refresh_token": "rt_1",
            "device_id": "dev_maple", "team_id": "TEAM#l", "team_name": "Larkspur",
            "person_name": "Priya", "scope": "runner"});
        (200, v)
    } else if path.contains(NONE) {
        let v = json!({"code": "invalid", "message": "No run with this id in the team."});
        (404, v)
    } else if path.ends_with(&format!("{FULL}/say")) {
        let why = "This run holds the most messages a run keeps. Retry it to talk to a fresh run.";
        (409, json!({"code": "invalid", "message": why}))
    } else if path.ends_with("/say") {
        match say(&mut server.lock().unwrap(), &body) {
            Some(a) => a,
            None => return,
        }
    } else if path.contains("/conversation") {
        let v = json!({"run_id": RUN, "status": "running", "working": true, "cursor": "",
            "messages": [{"id": "01JMA", "at": "2026-12-18T14:10:00Z", "by_name": "Priya",
                "source": "cli", "text": "Keep it\u{1b}[2J", "route": "live", "mine": true,
                "read": true, "read_at": "2026-12-18T14:10:09Z"}],
            "notes": []});
        (200, v)
    } else {
        (200, json!({"runs": []}))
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

impl Ran {
    fn json(&self) -> Value {
        let out = serde_json::from_str(&self.out);
        out.unwrap_or_else(|_| panic!("not JSON: {} {}", self.out, self.err))
    }
}

impl World {
    fn new(name: &str) -> World {
        let home = std::env::temp_dir().join(format!("chr-talk-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&home);
        std::fs::create_dir_all(home.join(".coderhelm")).unwrap();
        let home = std::fs::canonicalize(&home).unwrap();
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let at = format!("http://{}", l.local_addr().unwrap());
        let server = Shared::default();
        let s = server.clone();
        std::thread::spawn(move || {
            for c in l.incoming().map_while(Result::ok) {
                let s = s.clone();
                std::thread::spawn(move || serve(&s, c));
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
        World { home, server }
    }

    fn coderhelm(&self, args: &[&str], stdin: &str) -> Ran {
        let mut c = Command::new(env!("CARGO_BIN_EXE_coderhelm"))
            .args(args)
            .env_clear()
            .env("HOME", &self.home)
            .env("PATH", "/usr/bin:/bin")
            .env("CODERHELM_HOME", self.home.join(".coderhelm"))
            .env("CODERHELM_LINK_DIRS", "")
            .env("CODERHELM_KEYSTORE", "file")
            .env("CODERHELM_KEYSTORE_KEY", KEY)
            .env("CODERHELM_NO_UNIT", "1")
            .env("CODERHELM_NOTIFY", "off")
            .env("CODERHELM_NO_BROWSER", "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let _ = c.stdin.take().unwrap().write_all(stdin.as_bytes());
        let o = c.wait_with_output().unwrap();
        Ran {
            code: o.status.code(),
            out: String::from_utf8_lossy(&o.stdout).into(),
            err: String::from_utf8_lossy(&o.stderr).into(),
        }
    }

    fn said(&self) -> Vec<Value> {
        std::mem::take(&mut self.server.lock().unwrap().said)
    }
}

#[test]
fn a_text_from_standard_input_arrives_whole_and_is_only_sent() {
    let w = World::new("say");
    let text = "Keep the \"postcode\".\n\n  - and its label";
    let r = w.coderhelm(&["say", RUN, "--json"], text);
    assert_eq!(r.code, Some(0), "{}", r.err);
    let v = r.json();
    assert_eq!((&v["id"], &v["state"]), (&json!("01JMA"), &json!("sent")));
    assert!(v.get("read_when").is_none(), "{v}");
    assert_eq!(v["done"], true);
    let first = w.said();
    assert_eq!(first[0]["text"], text);
    // It was told that this one arrived: the same words are a new message.
    w.coderhelm(&["say", RUN, "--json"], text);
    assert_ne!(first[0]["key"], w.said()[0]["key"]);
    // A server that gives no id: none is made up.
    w.server.lock().unwrap().old = true;
    let v = w.coderhelm(&["say", RUN, "--json", "Go on"], "").json();
    assert!(v.get("id").is_none() && v["state"] == "sent", "{v}");
}

#[test]
fn a_message_without_an_answer_is_sent_again_as_the_same_one() {
    let w = World::new("again");
    w.server.lock().unwrap().drops = true;
    let r = w.coderhelm(&["say", RUN, "--json"], "Keep it");
    assert_eq!(r.code, Some(6), "{}", r.err);
    assert_eq!(r.json()["done"], false);
    assert!(r.err.contains("same words again"), "{}", r.err);
    let r = w.coderhelm(&["say", RUN, "--json"], "Keep it");
    assert_eq!(r.code, Some(0), "{}", r.err);
    let said = w.said();
    let key = said[0]["key"].as_str().unwrap();
    assert!(
        !key.is_empty() && said.iter().all(|s| s["key"] == key),
        "{said:?}"
    );
}

#[test]
fn each_refusal_has_its_words_and_its_code() {
    let w = World::new("refusal");
    for (args, stdin, code, words) in [
        (vec!["say", FULL, "--json"], "Keep it", 5, "Retry it"),
        (vec!["say", NONE, "--json"], "Keep it", 4, "coderhelm runs"),
        (vec!["say", RUN, "--json"], "  \n", 2, ""),
        (vec!["say", RUN, "--json", "--now"], "x", 5, "without --now"),
        (vec!["say", "--json"], "Keep it", 2, "Which run?"),
        (vec!["talk", NONE, "--json"], "", 4, "coderhelm runs"),
        (vec!["talk", "--json"], "", 2, "Which run?"),
        (vec!["talk", RUN, "--after"], "", 2, "--after"),
        (vec!["talk", RUN, "--jsn"], "", 2, "--jsn"),
    ] {
        let r = w.coderhelm(&args, stdin);
        assert_eq!(r.code, Some(code), "{args:?} {}", r.err);
        assert!(
            r.err.contains(words) && !r.err.is_empty(),
            "{args:?} {}",
            r.err
        );
    }
    assert!(w.said().is_empty());
    // A program reads why from its answer too.
    let v = w.coderhelm(&["say", RUN, "--json"], " ").json();
    assert_eq!(v["done"], false);
    assert!(!v["error"].as_str().unwrap().is_empty(), "{v}");
    // After -- every word is the message's.
    w.coderhelm(&["say", RUN, "--json", "--", "Use", "--now", "here"], "");
    assert_eq!(w.said()[0]["text"], "Use --now here");
}

#[test]
fn talk_is_one_object_whose_cursor_goes_on() {
    let w = World::new("talk");
    let r = w.coderhelm(&["talk", RUN, "--json"], "");
    assert_eq!(r.code, Some(0), "{}", r.err);
    assert!(
        !r.out.contains('\u{1b}') && !r.out.contains("\\u001b"),
        "{}",
        r.out
    );
    let v = r.json();
    assert_eq!(
        v["items"],
        json!([{"id": "01JMA", "at": "2026-12-18T14:10:00Z", "from": "you", "name": "Priya",
            "text": "Keep it", "kind": "message", "state": "read",
            "read_when": "2026-12-18T14:10:09Z"}])
    );
    let cursor = v["cursor"].as_str().unwrap();
    let v = w
        .coderhelm(&["talk", RUN, "--json", "--after", cursor], "")
        .json();
    assert_eq!(v["items"], json!([]));
    assert_eq!(v["cursor"], cursor);
    let t = w.coderhelm(&["talk", RUN], "").out;
    assert_eq!(t, "You: Keep it\n");
}
