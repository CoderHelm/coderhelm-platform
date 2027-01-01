//! The machine's sign-in with real `coderhelm` processes and a stand-in
//! server, in a fresh HOME:
//!
//! - commands one after another and at the same moment share one access
//!   token, renewed once when it is refused, and never send a refresh token
//!   twice, so a server that removes a machine for that never has to;
//! - a command killed while the server gives a new token loses nothing: the
//!   renewal is finished and saved without it;
//! - an answer that is lost on the way holds nobody up;
//! - a renewal goes on only for the machine this Mac is connected as.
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
    /// Take the next refresh, then hang up without an answer.
    swallow_next: bool,
    /// How long the next refresh takes to be answered.
    slow: Duration,
    /// Refuse this access token.
    ended: Option<String>,
    /// The number of a replaced token taken again: its answer was lost.
    lost: Option<u32>,
    /// Refusals for now still to give for it.
    refuse: u32,
    /// A refresh came and its token was replaced.
    took: bool,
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

/// The path, the access token and the body.
fn request(c: &mut TcpStream) -> Option<(String, String, String)> {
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
            let access = head.get("authorization").cloned().unwrap_or_default();
            let access = access.trim_start_matches("Bearer ").to_string();
            return Some((path, access, text[h + 4..].to_string()));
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
    let Some((path, access, body)) = request(&mut c) else {
        return;
    };
    if path != "/api/runner/token/refresh" {
        if s.lock().unwrap().ended.as_ref() == Some(&access) {
            let why = r#"{"code":"unauthorized","message":"The token isn't valid any more."}"#;
            return answer(c, 401, why);
        }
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
    g.took = true;
    if std::mem::take(&mut g.swallow_next) {
        g.lost = sent;
        return;
    }
    let n = g.current;
    let slow = std::mem::take(&mut g.slow);
    drop(g);
    std::thread::sleep(slow);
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
        use coderhelm_runner::keystore;
        self.stored(|| {
            if let Some(t) = set {
                keystore::set(keystore::REFRESH, t).unwrap();
            }
            keystore::try_get(keystore::REFRESH).unwrap()
        })
    }

    /// `f` with this home's keystore: the environment is every test's.
    fn stored<T>(&self, f: impl FnOnce() -> T) -> T {
        static ENV: Mutex<()> = Mutex::new(());
        let _g = ENV.lock().unwrap_or_else(|e| e.into_inner());
        std::env::set_var("CODERHELM_HOME", self.home.join(".coderhelm"));
        std::env::set_var("CODERHELM_KEYSTORE", "file");
        std::env::set_var("CODERHELM_KEYSTORE_KEY", KEY);
        f()
    }

    /// The access token every command shares, as it is saved.
    fn shared(&self) -> String {
        use coderhelm_runner::keystore;
        self.stored(|| keystore::get(keystore::ACCESS).unwrap_or_default())
    }

    /// A command that asks the server something.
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
fn ten_commands_renew_the_sign_in_once() {
    let w = World::new("ten");
    for i in 0..10 {
        assert!(w.answered(w.runs()), "command {i} got no answer");
    }
    assert_eq!(w.s.lock().unwrap().refreshes, 1);
    // It is kept as the refresh token is: sealed, for this person alone.
    assert!(w.shared().ends_with(" at_1"));
    let state = w.home.join(".coderhelm/state");
    for f in std::fs::read_dir(&state).unwrap().flatten() {
        let has = std::fs::read(f.path()).unwrap_or_default();
        let has = String::from_utf8_lossy(&has).to_string();
        assert!(!has.contains("at_1"), "{:?}", f.file_name());
    }
    use std::os::unix::fs::PermissionsExt;
    let file = std::fs::metadata(state.join("access_token.sealed")).unwrap();
    assert_eq!(file.permissions().mode() & 0o777, 0o600);
}

#[test]
fn a_refused_token_is_renewed_once_by_all_who_have_it() {
    let w = World::new("refused");
    assert!(w.answered(w.runs()));
    w.s.lock().unwrap().ended = Some("at_1".into());
    let all: Vec<Child> = (0..4).map(|_| w.runs()).collect();
    for c in all {
        assert!(w.answered(c));
    }
    assert_eq!(w.s.lock().unwrap().refreshes, 2);
    assert!(w.shared().ends_with(" at_2"));
    assert!(w.answered(w.runs()));
    assert_eq!(w.s.lock().unwrap().refreshes, 2);
}

#[test]
fn a_removed_machine_keeps_no_token_to_ask_with() {
    let w = World::new("removed");
    assert!(w.answered(w.runs()));
    {
        // The next refresh finds the machine gone.
        let mut g = w.s.lock().unwrap();
        g.ended = Some("at_1".into());
        g.current = 9;
    }
    assert!(!w.answered(w.runs()));
    assert_eq!(w.shared(), "");
}

#[test]
fn commands_at_the_same_moment_never_send_a_token_twice() {
    let w = World::new("once");
    for i in 1..=8 {
        let all: Vec<Child> = (0..4).map(|_| w.runs()).collect();
        for c in all {
            assert!(w.answered(c), "round {i}: a command got no answer");
        }
        let mut g = w.s.lock().unwrap();
        assert_eq!(g.replaced_again, 0, "a replaced token was sent");
        assert_eq!(g.refreshes, i);
        g.ended = Some(format!("at_{i}"));
    }
    assert_eq!(w.saved(None).as_deref(), Some("rt_8"));
}

/// Waits until `done`, for twenty seconds at most.
fn soon(what: &str, done: impl Fn() -> bool) {
    let since = Instant::now();
    while !done() {
        assert!(since.elapsed() < Duration::from_secs(20), "{what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn a_command_killed_while_it_renews_leaves_nothing_half_done() {
    let w = World::new("killed");
    w.s.lock().unwrap().slow = Duration::from_millis(700);
    let mut first = w.runs();
    soon("no refresh came", || w.s.lock().unwrap().took);
    // The server gave its new token away; the command never hears of it.
    first.kill().unwrap();
    first.wait().unwrap();
    assert_eq!(w.saved(None).as_deref(), Some("rt_0"));
    soon("the new token wasn't saved", || {
        w.saved(None).as_deref() == Some("rt_1")
    });
    assert!(w.answered(w.runs()));
    let g = w.s.lock().unwrap();
    assert_eq!((g.refreshes, g.replaced_again), (1, 0));
}

/// The Mac is `device` from now on; empty: none.
fn now_is(w: &World, device: &str) {
    let c = serde_json::json!({"server": w.at, "device_id": device, "team_id": "TEAM#l"});
    let p = w.home.join(".coderhelm/config.json");
    std::fs::write(p.with_extension("new"), c.to_string()).unwrap();
    std::fs::rename(p.with_extension("new"), p).unwrap();
}

/// CoderHelm's data was removed, or the Mac set up anew, while the server
/// took its time.
#[test]
fn a_renewal_that_ends_after_the_mac_was_set_up_anew_saves_nothing() {
    use coderhelm_runner::keystore;
    for device in ["", "dev_oak"] {
        let w = World::new(&format!("anew{device}"));
        w.s.lock().unwrap().slow = Duration::from_millis(900);
        let c = w.runs();
        soon("no refresh came", || w.s.lock().unwrap().took);
        now_is(&w, device);
        let there = (!device.is_empty()).then_some("rt_oak");
        match there {
            Some(_) => drop(w.saved(there)),
            None => w.stored(|| keystore::delete(keystore::REFRESH)),
        }
        assert!(!w.answered(c));
        assert_eq!(w.saved(None).as_deref(), there, "{device}");
        assert_eq!(w.shared(), "");
    }
}

/// It waited for its turn, and the Mac is another machine by then: nothing
/// is sent.
#[test]
fn a_renewal_whose_turn_comes_after_a_new_setup_sends_nothing() {
    use std::os::fd::AsRawFd;
    let w = World::new("turned");
    let state = w.home.join(".coderhelm/state");
    std::fs::create_dir_all(&state).unwrap();
    let turn = std::fs::File::create(state.join("signin.lock")).unwrap();
    // SAFETY: flock on a descriptor `turn` owns.
    assert_eq!(unsafe { libc::flock(turn.as_raw_fd(), libc::LOCK_EX) }, 0);
    let c = w.runs();
    std::thread::sleep(Duration::from_millis(900));
    now_is(&w, "dev_oak");
    drop(turn);
    assert!(!w.answered(c));
    assert_eq!(w.s.lock().unwrap().refreshes, 0);
    assert_eq!(w.saved(None).as_deref(), Some("rt_0"));
}

#[test]
fn an_answer_lost_on_the_way_holds_nobody_up() {
    let w = World::new("lost");
    {
        let mut g = w.s.lock().unwrap();
        g.swallow_next = true;
        g.refuse = 1;
    }
    assert!(!w.answered(w.runs()));
    assert_eq!(w.saved(None).as_deref(), Some("rt_0"));
    // The next one is refused for now, soon, and keeps the token.
    let since = Instant::now();
    assert!(!w.answered(w.runs()));
    assert!(since.elapsed() < Duration::from_secs(20));
    assert_eq!(w.saved(None).as_deref(), Some("rt_0"));
    // And the one after gets a new one.
    assert!(w.answered(w.runs()));
    assert_eq!(w.saved(None).as_deref(), Some("rt_2"));
    assert_eq!(w.s.lock().unwrap().replaced_again, 0);
}
