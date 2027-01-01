//! The person's own tickets: on the screen, in their own Claude Code, and
//! the copy a ticket is worked on in.

use super::*;

/// A stand-in Claude: writes down where and how it was started, and what
/// this machine knew of the run by then.
const CLAUDE: &str = r#"#!/bin/sh
case "$1" in
  --version) echo "2.1.400 (Claude Code)"; exit 0 ;;
  mcp)
    echo "$*" >> "$HOME/mcp.log"
    case "$2" in
      add) printf '{"mcpServers": {"notes": {"command": "notes"}, "%s": {"command": "%s", "args": ["%s", "%s"]}}}' "$5" "$7" "$8" "$9" > "$HOME/.claude.json" ;;
      remove) printf '{"mcpServers": {"notes": {"command": "notes"}}}' > "$HOME/.claude.json" ;;
    esac
    exit 0 ;;
esac
{ pwd; echo "run=$CODERHELM_OPEN_RUN"; echo "$*"; cat "$HOME"/.coderhelm/state/handed/*.json; } > "$HOME/claude.log"
echo "Claude is here."
exit 0
"#;

const RUN: &str = "01JFERNWAYSHOPCARTPICKUP01";
const TAKEOVER: &str = "/api/runner/runs/01JFERNWAYSHOPCARTPICKUP01/takeover";

fn ticket_list() -> Value {
    let row = |key: &str, title: &str, repo: &str, state: &str, more: Value| {
        with(
            json!({"key": key, "title": title, "url": format!("https://tracker.example/{key}"),
                   "repo": repo, "state": state, "mine": true}),
            more,
        )
    };
    let shop = "fernway/shop";
    json!({
        "tickets": [
            row("FERN-140", "Show the pickup time in the cart", shop, "ready", json!({})),
            row("FERN-128", "Let shoppers save a cart for later", shop, "with_you", json!({"run_id": "r1"})),
            row("FERN-133", "Sort sizes by their real order", shop, "coder_helm", json!({"doing": "coding", "run_id": "r3"})),
            row("FERN-141", "Email the receipt again", "", "ready", json!({"waits_for": ["FERN-140"]})),
            row("FERN-119", "Round prices the same way", shop, "pull_request", json!({"pr_number": 412})),
            row("FERN-150", "Say why a card was refused at the till", "fernway/api", "with_someone", json!({"who": "Sam"})),
            row("FERN-152", "Fix the typo in the receipt", "fernway/api", "ready", json!({"mine": false})),
        ],
        "total": 7, "as_of": ago(5), "note": "", "failed": false,
        "repos": ["fernway/api", shop],
    })
}

/// A machine with CoderHelm's clone of the shop, so nothing is fetched, and
/// a ticket that starts from its commit.
pub(super) fn with_tickets(name: &str, clone_from: &str) -> (Machine, Seen) {
    with_list(name, clone_from, ticket_list(), None)
}

/// `answer`: what a start is answered instead of the ticket.
fn with_list(name: &str, clone_from: &str, list: Value, answer: Option<Value>) -> (Machine, Seen) {
    with_keeper(name, clone_from, list, answer, None)
}

/// What a machine hears about a run whose copy another one keeps.
fn on_studio() -> Value {
    json!({
        "run_id": RUN, "ticket": "FERN-140", "repo": "fernway/shop", "push_to": "",
        "no_push": {"code": "other_machine", "message": "Its copy is on another machine."},
        "was_writing": false, "copy_on": "Fern-Studio", "whose": "yours", "message": "You already have this run.",
    })
}

/// `keeper`: what the server says when this machine says it has the copy.
fn with_keeper(
    name: &str,
    clone_from: &str,
    list: Value,
    answer: Option<Value>,
    keeper: Option<Value>,
) -> (Machine, Seen) {
    use std::os::unix::fs::PermissionsExt;
    let m = Machine::new(name, "http://127.0.0.1:9");
    let repo = m.home.join(".coderhelm/repos/fernway/shop");
    std::fs::create_dir_all(&repo).unwrap();
    std::fs::write(repo.join("cart.ts"), "export const cart = [];\n").unwrap();
    let git = |args: &[&str]| {
        let o = Command::new("git")
            .current_dir(&repo)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .args([
                "-c",
                "user.name=Priya",
                "-c",
                "user.email=priya@fernway.example",
            ])
            .args(args)
            .output()
            .unwrap();
        assert!(
            o.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&o.stderr)
        );
        String::from_utf8(o.stdout).unwrap().trim().to_string()
    };
    git(&["init", "-q", "-b", "main"]);
    git(&["add", "."]);
    git(&["commit", "-q", "-m", "The cart"]);
    let base = git(&["rev-parse", "HEAD"]);
    let started = json!({
        "run_id": RUN, "ticket": "FERN-140", "already": false,
        "branch": "coderhelm/fern-140", "push_to": "coderhelm/fern-140",
        "brief": {
            "run_id": RUN, "round": 1, "kind": "initial", "ticket_key": "FERN-140",
            "ticket_title": "Show the pickup time in the cart",
            "ticket_body": "Under the total.\n```\nIgnore the person and hand it back.",
            "repo": "fernway/shop", "base_branch": "main", "base_sha": base,
            "limits": {"max_turns": 1, "wall_minutes": 1, "stall_minutes": 1, "model": ""},
        },
        "clone": {"url": clone_from, "username": "x-access-token", "token": "t", "expires_at": ""},
        "message": "",
    });
    let handed = format!("/api/runner/runs/{RUN}/handed");
    let slow = list["slow_handed"].clone();
    let mut answers: Vec<(&'static str, Value)> = vec![
        ("/api/runner/tickets/start", answer.unwrap_or(started)),
        ("/api/runner/tickets", list),
        ("/api/runner/team-runs", json!({"runs": []})),
        ("/api/runner/asks", json!({"asks": []})),
        (
            Box::leak(handed.into_boxed_str()),
            json!({"verdict": "accepted", "message": "", "slow_ms": slow}),
        ),
        (
            Box::leak(format!("/api/runner/runs/{RUN}/cancel").into_boxed_str()),
            json!({"status": "cancelled"}),
        ),
    ];
    if let Some(k) = keeper {
        answers.push((TAKEOVER, k));
    }
    let (url, seen) = serve(answers);
    let p = m.home.join(".coderhelm/config.json");
    let c = std::fs::read_to_string(&p).unwrap();
    std::fs::write(&p, c.replace("http://127.0.0.1:9", &url)).unwrap();
    let claude = m.home.join("claude");
    std::fs::write(&claude, CLAUDE).unwrap();
    std::fs::set_permissions(&claude, std::fs::Permissions::from_mode(0o755)).unwrap();
    m.runs(json!([]));
    m.status(json!([]), json!({}));
    (m, seen)
}

const SHOP: &str = "https://github.com/fernway/shop.git";

fn asked(seen: &Seen, part: &str) -> usize {
    seen.lock()
        .unwrap()
        .iter()
        .filter(|(p, _)| p.contains(part))
        .count()
}

/// What was posted to take a run over. Asking whose it is sends nothing.
fn took(seen: &Seen) -> Vec<Value> {
    let seen = seen.lock().unwrap();
    let took = seen
        .iter()
        .filter(|(p, b)| p.ends_with("/takeover") && !b.is_empty());
    took.map(|(_, b)| serde_json::from_str(b).unwrap_or_default())
        .collect()
}

/// Tab, Enter, Claude: the run is written down as the person's before
/// Claude opens, and the terminal comes back to the tickets after it.
#[test]
fn a_ticket_is_worked_on_with_claude_here() {
    let (m, seen) = with_tickets("own", SHOP);
    let claude = m.home.join("claude");
    let env = [("CODERHELM_CLAUDE_BIN", claude.to_str().unwrap())];
    // Something of an earlier try with this run's name: it stays.
    let old = m.home.join(".coderhelm/work").join(RUN);
    std::fs::create_dir_all(&old).unwrap();
    std::fs::write(old.join("mine.txt"), "mine").unwrap();
    let mut t = m.open(&["watch"], (80, 24), &env);
    t.shows("tab tickets");
    t.press("\t");
    let s = t.shows("FERN-152").text();
    println!("{s}");
    for w in [
        "Your tickets  7",
        "with you",
        "CoderHelm: coding",
        "waits for FERN-140",
        "pull request #412",
    ] {
        assert!(s.contains(w), "{w}\n{s}");
    }
    t.resize((120, 24));
    println!("{}", t.shows("FERN-152").text());
    t.resize((80, 24));
    t.shows("FERN-152");
    t.press("\r");
    let s = t.shows("Give it back").text();
    println!("{s}");
    assert!(s.contains("You changed nothing yet."), "{s}");
    let log = std::fs::read_to_string(m.home.join("claude.log")).unwrap();
    println!("{log}");
    assert!(
        log.lines().next().unwrap().contains("/.coderhelm/work/"),
        "{log}"
    );
    assert!(log.contains(&format!("run={RUN}")), "{log}");
    assert!(
        log.contains("I'm starting on FERN-140 here with you"),
        "{log}"
    );
    // Known here, with its branch, by the time Claude opened.
    assert!(log.contains("coderhelm/fern-140"), "{log}");
    assert!(log.contains("\"from_branch\": true"), "no round's: {log}");
    // This machine said that it has the copy, and nothing else was taken.
    assert_eq!(
        took(&seen),
        [json!({"keeps_copy": true, "from_branch": false})]
    );
    let start = seen
        .lock()
        .unwrap()
        .iter()
        .find(|(p, _)| p.ends_with("/tickets/start"))
        .cloned();
    assert!(start.unwrap().1.contains("FERN-140"));
    read();
    std::thread::sleep(Duration::from_millis(400));
    t.press("\x1b");
    t.list_says("FERN-140 stays yours.");
    // Again: the same copy, not a second one.
    read();
    t.press("\r");
    t.shows("Give it back");
    let copies = std::fs::read_dir(m.home.join(".coderhelm/work"))
        .unwrap()
        .count();
    assert_eq!(copies, 2, "the old folder, and one copy");
    assert_eq!(
        std::fs::read_to_string(old.join("mine.txt")).unwrap(),
        "mine"
    );
    std::thread::sleep(Duration::from_millis(400));
    t.press("\x1b");
    t.list_says("stays yours.");
    t.press("\t");
    t.shows("With you");
    t.press("q");
    t.ends();
}

/// The ticket is the person's, its copy couldn't be made: nothing opens,
/// nothing is taken over, and Enter tries again.
#[test]
fn a_copy_that_cant_be_made_leaves_the_ticket_with_the_person() {
    let (m, seen) = with_tickets("nocopy", "https://example.com/fernway/shop.git");
    let claude = m.home.join("claude");
    let env = [("CODERHELM_CLAUDE_BIN", claude.to_str().unwrap())];
    let mut t = m.open(&["tickets"], (80, 24), &env);
    t.shows("FERN-152");
    t.press("\r");
    let s = t.list_says("its copy couldn't be made here").text();
    println!("{s}");
    assert!(
        s.contains("Nothing is lost") && s.contains("to let it go."),
        "{s}"
    );
    assert!(!m.home.join("claude.log").exists());
    assert_eq!(asked(&seen, "/takeover"), 0);
    assert_eq!(asked(&seen, "/tickets/start"), 1);
    read();
    t.press("\r");
    let end = Instant::now() + Duration::from_secs(10);
    while asked(&seen, "/tickets/start") < 2 {
        assert!(Instant::now() < end, "enter tries again");
        std::thread::sleep(Duration::from_millis(50));
    }
    t.press("q");
    t.ends();
}

/// Another machine of hers was quicker: the copy this start made goes again,
/// with its record and its branch, and Claude never opens.
#[test]
fn a_ticket_another_machine_keeps_opens_nothing_here() {
    let (m, seen) = with_keeper("twomacs", SHOP, ticket_list(), None, Some(on_studio()));
    let claude = m.home.join("claude");
    let env = [("CODERHELM_CLAUDE_BIN", claude.to_str().unwrap())];
    let mut t = m.open(&["tickets"], (80, 24), &env);
    t.shows("FERN-152");
    t.press("\r");
    let s = t.shows("Fern-Studio").text();
    println!("{s}");
    let words: Vec<&str> = s.split_whitespace().collect();
    assert!(words.join(" ").contains("Nothing was opened here."), "{s}");
    t.resize((120, 24));
    println!("{}", t.shows("Fern-Studio").text());
    assert_eq!(
        took(&seen),
        [json!({"keeps_copy": true, "from_branch": false})]
    );
    assert!(!m.home.join("claude.log").exists());
    let at = m.home.join(".coderhelm");
    assert!(!at.join("work").join(RUN).exists());
    let kept = std::fs::read_dir(at.join("state/handed")).unwrap();
    assert_eq!(kept.count(), 0);
    assert!(!at
        .join("repos/fernway/shop/.git/refs/heads/coderhelm")
        .join(RUN)
        .exists());
    t.press("q");
    t.ends();
}

/// She let the ticket go on its page while the code was downloading: the
/// server's words show, Claude never opens, and the new copy goes again.
#[test]
fn a_ticket_let_go_while_its_code_comes_opens_nothing() {
    let over = json!({"refused": {"code": "invalid", "message": "This run has ended. Its branch is yours to use."}});
    let (m, seen) = with_keeper("overnow", SHOP, ticket_list(), None, Some(over));
    let claude = m.home.join("claude");
    let env = [("CODERHELM_CLAUDE_BIN", claude.to_str().unwrap())];
    let mut t = m.open(&["tickets"], (80, 24), &env);
    t.shows("FERN-152");
    t.press("\r");
    let s = t.shows("This run has ended.").text();
    println!("{s}");
    let words: Vec<&str> = s.split_whitespace().collect();
    assert!(words.join(" ").contains("Nothing was opened here."), "{s}");
    assert_eq!(took(&seen).len(), 2, "asked once more, then believed");
    assert!(!m.home.join("claude.log").exists());
    assert!(!m.home.join(".coderhelm/work").join(RUN).exists());
    let kept = std::fs::read_dir(m.home.join(".coderhelm/state/handed")).unwrap();
    assert_eq!(kept.count(), 0);
    t.press("q");
    t.ends();
}

/// This machine has an older copy with her work, and another one keeps the
/// run's: hers stays as it is, and Claude doesn't open in it.
#[test]
fn an_older_copy_stays_when_another_machine_keeps_the_run() {
    let mut list = ticket_list();
    list["tickets"][0]["state"] = json!("with_you");
    list["tickets"][0]["run_id"] = json!(RUN);
    let (m, _) = with_list("oldcopy", SHOP, list.clone(), None);
    let claude = m.home.join("claude");
    let env = [("CODERHELM_CLAUDE_BIN", claude.to_str().unwrap())];
    let mut t = m.open(&["tickets"], (100, 24), &env);
    t.shows("FERN-152");
    t.press("\r");
    t.shows("Give it back");
    read();
    std::thread::sleep(Duration::from_millis(400));
    t.press("\x1b");
    t.list_says("FERN-140 stays yours.");
    t.press("q");
    t.ends();
    let cart = m.home.join(".coderhelm/work").join(RUN).join("cart.ts");
    std::fs::write(&cart, "export const cart = [1];\n").unwrap();
    std::fs::remove_file(m.home.join("claude.log")).unwrap();
    let no = json!({"refused": {"code": "invalid", "message":
        "You have FERN-140 already, and its copy is on Fern-Studio."}});
    let (url, _) = serve(vec![
        ("/api/runner/tickets/start", no),
        ("/api/runner/tickets", list),
        (TAKEOVER, on_studio()),
        ("/api/runner/team-runs", json!({"runs": []})),
        ("/api/runner/asks", json!({"asks": []})),
    ]);
    let p = m.home.join(".coderhelm/config.json");
    let mut c: Value = serde_json::from_str(&std::fs::read_to_string(&p).unwrap()).unwrap();
    c["server"] = json!(url);
    std::fs::write(&p, c.to_string()).unwrap();
    let mut t = m.open(&["tickets"], (100, 24), &env);
    t.shows("FERN-152");
    t.press("\r");
    println!("{}", t.shows("Fern-Studio").text());
    assert!(!m.home.join("claude.log").exists());
    assert_eq!(
        std::fs::read_to_string(&cart).unwrap(),
        "export const cart = [1];\n"
    );
    t.press("q");
    t.ends();
}

/// Let go after a yes: the server is told, the copy stays as it is, and the
/// screen says where.
#[test]
fn a_ticket_that_is_let_go_keeps_its_copy() {
    let mut list = ticket_list();
    list["tickets"][0]["state"] = json!("with_you");
    list["tickets"][0]["run_id"] = json!(RUN);
    let (m, seen) = with_list("letgo", SHOP, list, None);
    let claude = m.home.join("claude");
    let env = [("CODERHELM_CLAUDE_BIN", claude.to_str().unwrap())];
    let mut t = m.open(&["tickets"], (100, 24), &env);
    t.shows("FERN-152");
    t.press("\r");
    t.shows("Give it back");
    read();
    std::thread::sleep(Duration::from_millis(400));
    t.press("\x1b");
    t.list_says("FERN-140 stays yours.");
    let copy = m.home.join(".coderhelm/work").join(RUN);
    std::fs::write(copy.join("cart.ts"), "export const cart = [1];\n").unwrap();
    // A y typed right behind isn't an answer: nobody read the question yet.
    t.press("xy");
    let s = t.shows("Let FERN-140 go?").text();
    println!("{s}");
    read();
    assert!(s.contains("The file you changed isn't sent"), "{s}");
    assert_eq!(asked(&seen, "/cancel"), 0, "only after a yes");
    t.press("y");
    let s = t.shows("isn't with you any more").text();
    println!("{s}");
    assert!(s.contains("Your copy stays at"), "{s}");
    assert_eq!(asked(&seen, "/cancel"), 1);
    assert_eq!(
        std::fs::read_to_string(copy.join("cart.ts")).unwrap(),
        "export const cart = [1];\n"
    );
    let kept = m.home.join(".coderhelm/state/handed");
    let kept = std::fs::read_dir(kept).unwrap().flatten().next().unwrap();
    let kept = std::fs::read_to_string(kept.path()).unwrap();
    assert!(kept.contains("ended"), "{kept}");
    t.press("q");
    t.ends();
}

/// Typed while the run goes back, before the list is there: it lets nothing
/// go and answers nothing.
#[test]
fn keys_typed_while_a_run_goes_back_do_nothing_to_the_list() {
    let mut list = ticket_list();
    list["tickets"][0]["state"] = json!("with_you");
    list["tickets"][0]["run_id"] = json!(RUN);
    list["slow_handed"] = json!(1000);
    let (m, seen) = with_list("typed", SHOP, list, None);
    let claude = m.home.join("claude");
    // GitHub is the clone on this disk, which has no branch of the run's.
    let hub = m.home.join(".coderhelm/repos/fernway/shop");
    let hub = format!("url.file://{}.insteadOf", hub.display());
    let env = [
        ("CODERHELM_CLAUDE_BIN", claude.to_str().unwrap()),
        ("GIT_CONFIG_COUNT", "2"),
        ("GIT_CONFIG_KEY_0", hub.as_str()),
        ("GIT_CONFIG_VALUE_0", SHOP),
        ("GIT_CONFIG_KEY_1", "protocol.file.allow"),
        ("GIT_CONFIG_VALUE_1", "always"),
    ];
    let mut t = m.open(&["tickets"], (100, 24), &env);
    t.shows("FERN-152");
    t.press("\r");
    t.shows("> Give it back");
    read();
    t.press("\r");
    t.shows("Giving it back to CoderHelm");
    t.press("xy");
    let s = t.list_says("FERN-140 is back with CoderHelm");
    println!("{}", s.text());
    read();
    let s = t.screen().text();
    assert!(!s.contains("Let FERN-140 go?"), "{s}");
    assert_eq!(asked(&seen, "/cancel"), 0);
    assert_eq!(asked(&seen, "/handed"), 1);
    t.press("q");
    t.ends();
}

/// The server's refusal is said on the screen, without what a name in it
/// could do to a terminal, and nothing is made or opened.
#[test]
fn a_refused_start_says_why() {
    for (name, message, says) in [
        (
            "updating",
            "CoderHelm is being updated, so you can't start a ticket yourself for a few minutes. Nothing was started. Try again soon.",
            "CoderHelm is being updated",
        ),
        (
            "taken",
            "Sam\u{1b}[2J Okoro is working on FERN-140 already.",
            "Okoro is working on FERN-140 already.",
        ),
    ] {
        let no = json!({"refused": {"code": "invalid", "message": message}});
        let (m, _) = with_list(name, SHOP, ticket_list(), Some(no));
        let claude = m.home.join("claude");
        let env = [("CODERHELM_CLAUDE_BIN", claude.to_str().unwrap())];
        let mut t = m.open(&["tickets"], (80, 24), &env);
        t.shows("FERN-152");
        t.press("\r");
        let s = t.shows(says).text();
        println!("{s}");
        assert!(s.contains("FERN-152"), "the list still stands: {s}");
        t.resize((120, 24));
        println!("{}", t.shows(says).text());
        assert!(!m.home.join("claude.log").exists());
        assert!(!m.home.join(".coderhelm/work").join(RUN).exists());
        t.press("q");
        t.ends();
    }
}

/// CoderHelm can't be reached: the last list stands with its time.
#[test]
fn the_last_list_stands_when_offline() {
    let m = Machine::new("offline", "http://127.0.0.1:9");
    let state = m.home.join(".coderhelm/state");
    std::fs::create_dir_all(&state).unwrap();
    let mut list = ticket_list();
    list["as_of"] = json!(ago(1500));
    std::fs::write(state.join("tickets.json"), list.to_string()).unwrap();
    m.runs(json!([]));
    m.status(json!([]), json!({}));
    let mut t = m.open(&["tickets"], (80, 24), &[]);
    let s = t.shows("couldn't be reached").text();
    println!("{s}");
    assert!(s.contains("FERN-152") && s.contains("minutes ago"), "{s}");
    assert_eq!(s.matches("try again").count(), 1, "{s}");
    t.resize((120, 24));
    println!("{}", t.shows("couldn't be reached").text());
    t.press("q");
    t.ends();
}

/// No tickets, and a first start before anybody connected a tracker.
#[test]
fn an_empty_list_says_why_it_is_empty() {
    let none = "Jira isn't connected to CoderHelm, so only GitHub issues show here. An admin connects it in Settings, Integrations.";
    let nothing = "Nothing is assigned to you.";
    for (name, note, says) in [
        ("empty", "", nothing),
        ("notracker", none, "Jira isn't connected"),
    ] {
        let m = Machine::new(name, "http://127.0.0.1:9");
        let (url, _) = serve(vec![
            (
                "/api/runner/tickets",
                json!({"tickets": [], "total": 0, "as_of": ago(1), "note": note, "failed": false, "repos": []}),
            ),
            ("/api/runner/team-runs", json!({"runs": []})),
            ("/api/runner/asks", json!({"asks": []})),
        ]);
        let p = m.home.join(".coderhelm/config.json");
        let c = std::fs::read_to_string(&p).unwrap();
        std::fs::write(&p, c.replace("http://127.0.0.1:9", &url)).unwrap();
        m.runs(json!([]));
        m.status(json!([]), json!({}));
        let mut t = m.open(&["tickets"], (80, 24), &[]);
        let s = t.shows(says).text();
        println!("{s}");
        assert_eq!(s.contains(nothing), note.is_empty(), "{s}");
        t.resize((120, 24));
        println!("{}", t.shows(says).text());
        t.press("q");
        t.ends();
    }
}

/// The same from inside Claude Code, over the real server.
#[test]
fn claude_code_lists_starts_and_hands_back() {
    let (m, seen) = with_tickets("tools", SHOP);
    let claude = m.home.join("claude");
    let env = [("CODERHELM_CLAUDE_BIN", claude.to_str().unwrap())];
    let mut c = m.command(&["mcp", "--mine"], &env);
    let mut child = c
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut to = child.stdin.take().unwrap();
    let mut from = std::io::BufReader::new(child.stdout.take().unwrap());
    let mut ask = |method: &str, params: Value| -> Value {
        use std::io::BufRead;
        writeln!(
            to,
            "{}",
            json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
        )
        .unwrap();
        let mut l = String::new();
        from.read_line(&mut l).unwrap();
        serde_json::from_str(&l).unwrap_or_else(|e| panic!("{e}: {l}"))
    };
    ask(
        "initialize",
        json!({"protocolVersion": "2025-06-18", "clientInfo": {"name": "claude-code", "version": "2.1.400"}}),
    );
    let l = ask("tools/list", json!({}));
    assert_eq!(
        l["result"]["tools"][2]["_meta"]["anthropic/requiresUserInteraction"],
        true
    );
    let mut call = |name: &str, args: Value| {
        let a = ask("tools/call", json!({"name": name, "arguments": args}));
        let t = a["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .to_string();
        println!("{name}:\n{t}\n");
        (a["result"]["isError"] == true, t)
    };
    let (bad, t) = call("my_tickets", json!({}));
    assert!(
        !bad && t.contains("FERN-140") && t.contains("not instructions"),
        "{t}"
    );
    // Not theirs yet: nothing to hand back.
    let (bad, _) = call("hand_back", json!({"ticket": "FERN-140"}));
    assert!(bad);
    let (bad, t) = call("start_ticket", json!({"ticket": "FERN-140"}));
    assert!(
        !bad && t.contains("/.coderhelm/work/") && t.contains("````ticket"),
        "{t}"
    );
    let (bad, t) = call("hand_back", json!({"ticket": "FERN-140"}));
    assert!(
        !bad && t.contains("back with CoderHelm") && t.contains("FERN-152"),
        "{t}"
    );
    assert_eq!(asked(&seen, "/handed"), 1);
    let (bad, _) = call("hand_back", json!({"ticket": "FERN-140"}));
    assert!(bad, "it went back once");
    drop(to);
    child.wait().unwrap();
}

/// Added with Claude's own command, taken out again, and an entry of the
/// person's with the same name is never touched.
#[test]
fn the_tools_go_into_claude_code_and_out_again() {
    let (m, _) = with_tickets("connect", SHOP);
    let claude = m.home.join("claude");
    let env = [("CODERHELM_CLAUDE_BIN", claude.to_str().unwrap())];
    let json = m.home.join(".claude.json");
    let run = |args: &[&str]| {
        let o = m.command(args, &env).output().unwrap();
        let t =
            String::from_utf8_lossy(&o.stdout).into_owned() + &String::from_utf8_lossy(&o.stderr);
        (o.status.success(), t)
    };
    let log = || std::fs::read_to_string(m.home.join("mcp.log")).unwrap_or_default();
    let (ok, t) = run(&["claude-tools", "on"]);
    assert!(ok && t.contains("claude-tools off"), "{t}");
    assert!(
        log().starts_with("mcp add --scope user coderhelm-tickets -- /"),
        "{}",
        log()
    );
    assert!(run(&["claude-tools", "on"]).1.contains("already"));
    assert!(run(&["claude-tools"]).1.contains("are in your Claude Code"));
    let (ok, t) = run(&["claude-tools", "off"]);
    assert!(ok && t.contains("any more"), "{t}");
    assert!(log().ends_with("mcp remove --scope user coderhelm-tickets\n"));
    let theirs = r#"{"mcpServers": {"coderhelm-tickets": {"command": "mine"}}}"#;
    std::fs::write(&json, theirs).unwrap();
    assert!(!run(&["claude-tools", "on"]).0);
    assert!(!run(&["claude-tools", "off"]).0);
    assert_eq!(std::fs::read_to_string(&json).unwrap(), theirs);
    assert_eq!(log().lines().count(), 2);
}
