//! The machine's sign-in with real `coderhelm` processes and a stand-in
//! server, in a fresh HOME:
//!
//! - commands started at the same moment never send the same refresh token
//!   twice, so a server that removes a machine for that never has to;
//! - a command killed after the server gave a new token, before it was
//!   saved, holds nobody up, and the machine goes on.
//!
//! Invented data only.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const KEY: &str = "signin-test-key";

/// The server's side: the current token, and what was sent.
#[derive(Default)]
struct Server {
    current: u32,
    /// Times a token that was already replaced came.
    replaced_again: u32,
    refreshes: u32,
    /// Take the next refresh, then never answer it.
    swallow_next: bool,
    /// The number of a replaced token taken again: its answer was lost.
    lost: Option<u32>,
    /// Refusals for now still to give for it.
    refuse: u32,
    swallowed: bool,
}

struct World {
    home: PathBuf,
    at: String,
    s: Arc<Mutex<Server>>,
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
        let head: HashMap<String, String> = text[..h]
            .lines()
            .filter_map(|l| l.split_once(':'))
            .map(|(k, v)| (k.to_ascii_lowercase(), v.trim().to_string()))
            .collect();
        let len = head
            .get("content-length")
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(0);
        if got.len() >= h + 4 + len {
            let path = text.split(' ').nth(1).unwrap_or("").to_string();
            return Some((path, text[h + 4..].to_string()));
        }
    }
}

fn answer(mut c: TcpStream, status: u16, body: &str) {
    let _ = write!(
        c,
        "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
}

fn serve(s: &Mutex<Server>, mut c: TcpStream) {
    let Some((path, body)) = request(&mut c) else {
        return;
    };
    if path != "/api/runner/token/refresh" {
        return answer(c, 200, r#"{"runs":[]}"#);
    }
    // Long enough for two commands to be inside at once, were they allowed.
    std::thread::sleep(Duration::from_millis(15));
    let sent = serde_json::from_str::<serde_json::Value>(&body)
        .ok()
        .and_then(|v| {
            v["refresh_token"]
                .as_str()?
                .strip_prefix("rt_")?
                .parse()
                .ok()
        });
    let mut g = s.lock().unwrap();
    g.refreshes += 1;
    if sent != Some(g.current) {
        if sent.is_none() || g.lost != sent {
            g.replaced_again += 1;
            return answer(
                c,
                401,
                r#"{"code":"device_revoked","message":"This machine was removed."}"#,
            );
        }
        if g.refuse > 0 {
            g.refuse -= 1;
            return answer(
                c,
                503,
                r#"{"code":"unavailable","message":"Another command on this machine is signing in."}"#,
            );
        }
        g.lost = None;
    }
    g.current += 1;
    if std::mem::take(&mut g.swallow_next) {
        g.lost = sent;
        g.swallowed = true;
        drop(g);
        // The connection stays open and nothing comes.
        std::thread::sleep(Duration::from_secs(40));
        return;
    }
    let n = g.current;
    drop(g);
    answer(
        c,
        200,
        &format!(
            r#"{{"access_token":"at_{n}","expires_in":900,"refresh_token":"rt_{n}","device_id":"dev_maple","team_id":"TEAM#l","team_name":"Larkspur","person_name":"Priya","scope":"runner"}}"#
        ),
    );
}

impl World {
    fn new(name: &str) -> World {
        let home = std::env::temp_dir().join(format!("chr-signin-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&home);
        std::fs::create_dir_all(home.join(".coderhelm")).unwrap();
        let home = std::fs::canonicalize(&home).unwrap();
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let at = format!("http://{}", l.local_addr().unwrap());
        let s = Arc::new(Mutex::new(Server::default()));
        let s2 = s.clone();
        std::thread::spawn(move || {
            for c in l.incoming().map_while(Result::ok) {
                let s = s2.clone();
                std::thread::spawn(move || serve(&s, c));
            }
        });
        let w = World { home, at, s };
        std::fs::write(
            w.home.join(".coderhelm/config.json"),
            serde_json::json!({"server": w.at, "device_id": "dev_maple", "team_id": "TEAM#l"})
                .to_string(),
        )
        .unwrap();
        w.saved(Some("rt_0"));
        w
    }

    /// The refresh token in the file keystore; writes `set` first.
    fn saved(&self, set: Option<&str>) -> Option<String> {
        static ENV: Mutex<()> = Mutex::new(());
        let _g = ENV.lock().unwrap_or_else(|e| e.into_inner());
        std::env::set_var("CODERHELM_HOME", self.home.join(".coderhelm"));
        std::env::set_var("CODERHELM_KEYSTORE", "file");
        std::env::set_var("CODERHELM_KEYSTORE_KEY", KEY);
        use coderhelm_runner::keystore;
        if let Some(t) = set {
            keystore::set(keystore::REFRESH, t).unwrap();
        }
        keystore::try_get(keystore::REFRESH).unwrap()
    }

    /// A command that asks the server something: one refresh each.
    fn runs(&self) -> Child {
        Command::new(env!("CARGO_BIN_EXE_coderhelm"))
            .args(["runs", "--json"])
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
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    }

    /// Whether the command got the server's answer.
    fn answered(&self, c: Child) -> bool {
        let o = c.wait_with_output().unwrap();
        let v: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap_or_default();
        v["team"].is_array()
    }
}

#[test]
fn commands_at_the_same_moment_never_send_a_token_twice() {
    let w = World::new("once");
    let (rounds, at_once) = (12, 4);
    for i in 0..rounds {
        let all: Vec<Child> = (0..at_once).map(|_| w.runs()).collect();
        for c in all {
            assert!(w.answered(c), "round {i}: a command got no answer");
        }
    }
    let g = w.s.lock().unwrap();
    assert_eq!(g.replaced_again, 0, "a replaced token was sent");
    assert_eq!(g.refreshes, rounds * at_once);
    let last = format!("rt_{}", g.current);
    drop(g);
    assert_eq!(w.saved(None).as_deref(), Some(last.as_str()));
}

#[test]
fn a_command_killed_before_it_saved_holds_nobody_up() {
    let w = World::new("killed");
    {
        let mut g = w.s.lock().unwrap();
        g.swallow_next = true;
        g.refuse = 1;
    }
    let mut first = w.runs();
    let since = Instant::now();
    while !w.s.lock().unwrap().swallowed {
        assert!(since.elapsed() < Duration::from_secs(30), "no refresh came");
        std::thread::sleep(Duration::from_millis(5));
    }
    // It has the turn and the server gave its new token away: gone.
    first.kill().unwrap();
    first.wait().unwrap();
    assert_eq!(w.saved(None).as_deref(), Some("rt_0"));
    // The next one is refused for now, soon, and keeps the token.
    let since = Instant::now();
    assert!(!w.answered(w.runs()));
    assert!(
        since.elapsed() < Duration::from_secs(20),
        "a killed command still held the turn"
    );
    assert_eq!(w.saved(None).as_deref(), Some("rt_0"));
    // And the one after gets a new one.
    assert!(w.answered(w.runs()));
    assert_eq!(w.saved(None).as_deref(), Some("rt_2"));
    assert_eq!(w.s.lock().unwrap().replaced_again, 0);
}
