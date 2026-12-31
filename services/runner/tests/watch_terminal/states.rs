//! Every state `coderhelm watch` has, on a real pseudo-terminal: what each
//! one says, and pictures of them all.

use super::*;

const M: i64 = 60;
const H: i64 = 3600;

/// A plan as CoderHelm writes it: the file, what becomes of it, and more
/// than a line has room for.
fn long_plan(done: usize) -> Value {
    let all = [
        "src/cart/store.ts: [modify] Keep a `saved` list beside the cart's lines. Every place that builds a cart gets an empty one, so nothing that reads carts today changes.",
        "src/cart/saved.ts: [create] Add `saveLine` and `moveBack` (both take a line's id and return the whole cart).",
        "src/cart/session.ts: [modify] Keep saved lines after sign in; the ones of both carts come together, the newest first.",
        "src/ui/ListButton.tsx: [create] A quiet button for a line of a list, the one the wish list draws by hand today",
        "src/cart/CartLine.tsx: [modify] Save and move back buttons on each line",
        "src/cart/SavedItems.tsx: [create] Show saved items under the cart. Same row as a cart line, without the amount.",
        "src/cart/Cart.tsx: [modify] Put the saved items under the lines, also when the cart is empty",
        "src/cart/stock.ts: [modify] Say when a saved item is sold out, and when its price changed since it was saved",
        "src/cart/__tests__/saved.test.ts: [create] Cover saving, moving back, signing in with two carts and a sold out item",
        "src/cart/__tests__/SavedItems.test.tsx: [create] Cover an empty list, one item and many",
        "e2e/cart.spec.ts: [modify] Save an item, reload, move it back",
        "docs/cart.md: [modify] Describe the saved list",
    ];
    let one =
        |(i, t): (usize, &&str)| json!({"id": (i + 1).to_string(), "title": t, "done": i < done});
    Value::Array(all.iter().enumerate().map(one).collect())
}

/// Commands without words of their own, as Claude often writes them.
fn commands() -> Vec<(i64, Value)> {
    let bash = |id: &str, c: &str| calls(id, "Bash", json!({"command": c}));
    let mut v = claude();
    v.truncate(v.len() - 2);
    v.extend([
        (78, bash("b1", "sed -n 40,120p src/cart/CartLine.tsx")),
        (77, gives("b1", &"  a line\n".repeat(81), false)),
        (74, bash("b2", "grep -rn \"SavedItems\\|ListButton\" src e2e 2>/dev/null | head -20")),
        (73, gives("b2", "src/ui/index.ts:4: ListButton\nsrc/cart/Cart.tsx:9: SavedItems", false)),
        (66, bash("b3", "git log --oneline -5 -- src/cart")),
        (65, gives("b3", "a1\nb2\nc3\nd4\ne5", false)),
        (60, calls("b4", "mcp__coderhelm__ask_coderhelm", json!({
            "question": "For FERN-128 (plan-1a2b3c): does the saved list keep the amount of each line?"}))),
        (52, gives("b4", "No. It keeps the item only.", false)),
        (50, bash("b5", "npx vitest run src/cart/saved.test.ts")),
        (41, gives("b5", " RUN  cart\n Tests  2 failed | 41 passed (43)", true)),
        (38, bash("b6", "node tools/prices.js --check > /tmp/prices.txt && wc -l /tmp/prices.txt")),
        (36, gives("b6", "212 /tmp/prices.txt", false)),
        (30, says("Both failures come from a cart without a saved list. I'll give it an empty one where the cart is read.")),
        (26, calls("b7", "Edit", json!({"file_path": "/w/r1/src/cart/SavedItems.tsx",
            "old_string": "  return null;",
            "new_string": "  const saved = useSaved();\n  if (!saved.length) return null;\n  return <SavedList lines={saved} />;"}))),
        (25, gives("b7", "ok", false)),
        (14, bash("b8", "npx vitest run src/cart")),
    ]);
    v
}

fn long_run() -> Value {
    with(
        working(),
        json!({"plan": long_plan(5), "task": "6", "tasks_done": 5, "tasks_total": 12,
            "action": "Running the tests in cart", "tokens": 1_216_200, "reread": 800_000}),
    )
}

/// The runs that ended, and many more before them.
fn many() -> Vec<Value> {
    let mut all = earlier();
    let what = [
        "Remember the last size a shopper picked",
        "Show the shop's hours in the visitor's own time",
        "Stop the menu from closing while it is read",
        "Take the postcode with or without a space",
        "Say which field is wrong when an address isn't taken, next to the field itself",
        "Sort reviews by how much they helped",
    ];
    for i in 0..30i64 {
        let state = ["done", "done", "failed", "done", "stopped"][i as usize % 5];
        let title = what[i as usize % what.len()];
        let ticket = format!("FERN-{}", 104 - i);
        let id = format!("a{:02}", 50 - i);
        all.push(with(
            run(
                &id,
                &ticket,
                title,
                state,
                (54 + i * 7) * H,
                (53 + i * 7) * H,
            ),
            json!({"tokens": 40_000 + i * 31_000}),
        ));
    }
    all
}

/// What CoderHelm says, with a run that works in the cloud and one that
/// waits for this machine.
fn also(more: Vec<Value>) -> Value {
    let mut a = past();
    a["runs"].as_array_mut().unwrap().extend(more);
    a
}

fn cloud() -> Value {
    json!({"run_id": "c1", "status": "running", "step": "implement", "mine": true, "ticket": "FERN-130",
        "title": "Say when the shop is closed", "repo": "fernway/shop",
        "started_at": ago(21 * M), "updated_at": ago(M)})
}

fn cloud_talk() -> Value {
    json!({"run_id": "c1", "status": "running", "step": "implement", "ticket": "FERN-130",
        "title": "Say when the shop is closed", "repo": "fernway/shop", "working": true,
        "messages": [], "cursor": "", "notes": [
            {"at": ago(20 * M), "text": "Wrote the plan: 3 tasks"},
            {"at": ago(12 * M), "text": "Changed src/shop/hours.ts"},
            {"at": ago(M), "text": "Running the checks"}]})
}

/// A machine in the state `name`, and the ticket to pick ("" for the first).
fn state(name: &str) -> (Machine, &'static str) {
    let one = json!([held("r1", "FERN-128")]);
    let r2 = with(
        held("r2", "FERN-131"),
        json!({"total_tasks": 3, "task": "2"}),
    );
    let two = json!([held("r1", "FERN-128"), r2]);
    let second = with(
        run(
            "r2",
            "FERN-131",
            "Load the brand font from our own server",
            "running",
            310,
            0,
        ),
        json!({"tasks_done": 1, "tasks_total": 3, "action": "Reading src/fonts.css", "tokens": 88_000}),
    );
    let queued = json!({"run_id": "q1", "status": "running", "queued": true, "mine": true,
        "ticket": "FERN-140", "title": "Remember the last size a shopper picked", "repo": "fernway/shop",
        "started_at": ago(3 * H), "updated_at": ago(14 * M), "waits_since": ago(14 * M), "place": 2,
        "machine": "Priya's MacBook"});
    let older = json!({"run_id": "q0", "status": "running", "queued": true, "mine": true,
        "ticket": "FERN-139", "title": "Name the shop a gift comes from", "repo": "fernway/shop",
        "started_at": ago(M), "updated_at": ago(M), "waits_since": ago(22 * M), "place": 1,
        "machine": "Priya's MacBook"});
    let checks = json!({"run_id": "c2", "status": "awaiting_ci", "mine": true, "ticket": "FERN-136",
        "title": "Show the delivery date in the basket", "repo": "fernway/shop", "pr_number": 415,
        "pr_url": "https://github.com/fernway/shop/pull/415", "updated_at": ago(6 * M)});
    let answers = match name {
        "none" | "one" | "offline" => json!({"runs": []}),
        "two" | "cloud" => also(vec![cloud()]),
        "waits" => also(vec![queued, older, checks]),
        "answer" => also(vec![
            json!({"run_id": "c3", "status": "needs_input", "mine": true,
            "ticket": "FERN-137", "title": "Let a shopper split an order over two addresses",
            "repo": "fernway/shop", "updated_at": ago(25 * M),
            "reason": "Which address pays for the delivery when the two are in different countries?"}),
        ]),
        _ => past(),
    };
    let mut served = vec![
        ("/api/runner/team-runs", answers),
        ("/api/runner/runs/c1/conversation", cloud_talk()),
        (
            "/api/runner/runs/c3/say",
            json!({"run_id": "c3", "route": "answer", "said": "CoderHelm goes on with your answer."}),
        ),
        ("/api/runner/runs/r1/conversation", talk()),
    ];
    if name == "asks" {
        served.push(("/api/runner/asks", asks()));
    }
    let (url, _) = serve(served);
    let m = {
        // A home of its own for each: tests run beside each other.
        static N: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let n = N.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Machine::new(&format!("state-{name}-{n}"), &url)
    };
    // What went quiet did all of it before that.
    let quiet = if name == "quiet" { 350 } else { 0 };
    let before = |v: &[(i64, &'static str, &'static str)]| -> Vec<_> {
        v.iter().map(|(at, k, t)| (at + quiet, *k, *t)).collect()
    };
    m.log(
        "r1",
        &before(&[
            (762, "start", "Coding on this Mac, 12 tasks"),
            (
                748,
                "step",
                "Claude Code 2.1.400 started, model claude-opus",
            ),
            (700, "step", "Plan task 1 started"),
            (
                560,
                "step",
                "Plan task 1 done: Saved items sit beside the cart in the store",
            ),
            (300, "step", "Plan task 2 done"),
            (
                240,
                "said",
                "Priya: Use the same button we have on the wish list",
            ),
            (
                90,
                "step",
                "Plan task 5 done: Save and move back buttons on each line",
            ),
            (84, "step", "Plan task 6 started"),
        ]),
    );
    if matches!(name, "two" | "waits" | "asks") {
        m.log(
            "r2",
            &[
                (310, "start", "Coding on this Mac, 3 tasks"),
                (300, "step", "Plan task 1 started"),
                (120, "step", "Plan task 1 done"),
                (110, "step", "Plan task 2 started"),
            ],
        );
        m.stream("r2", &[
            (290, json!({"type": "system", "subtype": "init", "cwd": "/w/r2"})),
            (280, says("The font comes from another server on every page. I'll keep a copy beside our own files.")),
            (270, calls("f1", "Read", json!({"file_path": "/w/r2/src/fonts.css"}))),
            (269, gives("f1", "@import the font", false)),
        ]);
    }
    m.log(
        "r8",
        &[
            (6 * H, "start", "Coding on this Mac, 4 tasks"),
            (6 * H - 200, "step", "Edited src/product/SizeChart.tsx"),
            (
                5 * H + 900,
                "step",
                "vitest tests: 12 passed, 1 failed, 0 skipped (failed)",
            ),
            (
                5 * H + 500,
                "step",
                "vitest tests: 12 passed, 1 failed, 0 skipped (failed)",
            ),
            (
                5 * H,
                "end",
                "failed: the same test kept failing (R-SAME-FAILURE)",
            ),
        ],
    );
    m.log(
        "r6",
        &[
            (2 * H, "start", "Coding on this Mac, 3 tasks"),
            (2 * H - 300, "step", "Edited src/product/Delivery.tsx"),
            (
                81 * M,
                "step",
                "vitest tests: 88 passed, 0 failed, 0 skipped (exit 0)",
            ),
            (81 * M, "tool", "run_check: It passed."),
            (
                81 * M,
                "step",
                "Uploaded 1 commit(s): CoderHelm answered accepted",
            ),
            (80 * M, "end", "The changes were sent"),
        ],
    );
    let did: Vec<_> = commands()
        .into_iter()
        .map(|(at, v)| (at + quiet, v))
        .collect();
    m.stream("r1", &did);
    let mut runs = match name {
        "none" => Vec::new(),
        "many" => many(),
        "one" => Vec::new(),
        _ => earlier(),
    };
    let mut pick = "FERN-128";
    match name {
        "none" => pick = "",
        "one" | "inside" | "plan" => {
            m.status(one, json!({}));
            runs.insert(0, long_run());
        }
        "two" => {
            m.status(two, json!({}));
            runs.splice(0..0, [long_run(), second]);
        }
        "cloud" => pick = "FERN-130",
        "waits" => {
            m.status(two, json!({}));
            runs.splice(0..0, [long_run(), second]);
            pick = "FERN-140";
        }
        "answer" => pick = "FERN-137",
        "asks" => {
            m.status(two, json!({}));
            let r = with(
                second,
                json!({"state": "asking", "action": "Claude wants to reach fonts.example.com"}),
            );
            runs.splice(0..0, [long_run(), r]);
            pick = "FERN-131";
        }
        "interrupted" => {
            m.status(one, json!({}));
            runs.insert(
                0,
                with(long_run(), json!({"state": "interrupted", "action": ""})),
            );
        }
        "quiet" => {
            m.status(one, json!({}));
            let since = json!({"started_at": ago(762 + quiet)});
            runs.insert(0, with(long_run(), since));
            let then = std::time::SystemTime::now() - Duration::from_secs(6 * 60 + 5);
            for f in ["r1.log", "r1.stream.log"] {
                let f = std::fs::File::options()
                    .append(true)
                    .open(m.state().join("runlogs").join(f))
                    .unwrap();
                f.set_modified(then).unwrap();
            }
        }
        "failed" => pick = "FERN-117",
        "finished" => {
            // Its last round only fixed a check: no task was ticked off.
            let r6 = runs.iter_mut().find(|r| r["run_id"] == "r6").unwrap();
            let plan = long_plan(0).as_array().unwrap()[..4].to_vec();
            *r6 = with(
                r6.take(),
                json!({"plan": plan, "tasks_done": 0, "tasks_total": 4}),
            );
            pick = "FERN-121";
        }
        "offline" => {
            m.status(json!([]), json!({"connected": false}));
            pick = "";
        }
        "signed-out" => {
            m.status(json!([]), json!({"readiness": ["claude_signed_out"]}));
            pick = "";
        }
        "many" => pick = "",
        _ => panic!("{name}"),
    }
    m.runs(Value::Array(runs));
    (m, pick)
}

/// Moves the mark to `ticket`.
fn pick(t: &mut Tty, ticket: &str) {
    if ticket.is_empty() {
        return;
    }
    let until = Instant::now() + Duration::from_secs(20);
    while !mark(t).contains(ticket) {
        assert!(Instant::now() < until, "{ticket}: {}", t.screen().text());
        let was = mark(t);
        t.press("\x1b[B");
        let soon = Instant::now() + Duration::from_millis(600);
        while mark(t) == was && Instant::now() < soon {
            std::thread::sleep(Duration::from_millis(20));
        }
        if mark(t) == was {
            // At the end: from the top again.
            t.press("g");
            std::thread::sleep(Duration::from_millis(300));
        }
    }
}

const STATES: [&str; 14] = [
    "none",
    "one",
    "two",
    "cloud",
    "waits",
    "answer",
    "asks",
    "interrupted",
    "quiet",
    "failed",
    "finished",
    "offline",
    "signed-out",
    "many",
];

/// Raw terminal output of every state at four sizes:
/// `CODERHELM_SHOTS=<dir>`, and `CODERHELM_SHOTS_ONLY=<state,state>`. One
/// size of its own is `CODERHELM_SHOTS_SIZE=<columns>x<lines>`.
#[test]
#[ignore]
fn state_shots() {
    let Ok(dir) = std::env::var("CODERHELM_SHOTS") else {
        return;
    };
    let dir = PathBuf::from(dir);
    std::fs::create_dir_all(&dir).unwrap();
    let only = std::env::var("CODERHELM_SHOTS_ONLY").unwrap_or_default();
    let wanted = |s: &str| only.is_empty() || only.split(',').any(|o| o == s);
    let new = std::env::var("CODERHELM_SHOTS_OLD").is_err();
    let own = std::env::var("CODERHELM_SHOTS_SIZE").unwrap_or_default();
    let own = own
        .split_once('x')
        .map(|(w, h)| (w.parse().unwrap(), h.parse().unwrap()));
    let sizes = match own {
        Some(size) => vec![size],
        None => vec![(70, 24), (100, 30), (150, 45), (220, 60)],
    };
    for size in sizes {
        let keep = |name: &str, t: &Tty| {
            std::thread::sleep(Duration::from_millis(1300));
            let f = format!("{name}.{}x{}.ansi", size.0, size.1);
            std::fs::write(dir.join(f), &*t.bytes.lock().unwrap()).unwrap();
        };
        for name in STATES.iter().filter(|s| wanted(s)) {
            let (m, ticket) = state(name);
            let mut t = m.open(&["watch"], size, &[]);
            t.shows("CoderHelm");
            std::thread::sleep(Duration::from_millis(900));
            pick(&mut t, ticket);
            keep(name, &t);
        }
        if wanted("inside") {
            let (m, _) = state("inside");
            let mut t = m.open(&["attach", "r1"], size, &[]);
            std::thread::sleep(Duration::from_millis(700));
            keep("inside", &t);
            t.press("\x1b[A\x1b[A\x1b[A\x1b[A\x1b[A\x1b[A\r");
            keep("inside-open", &t);
            if new {
                t.press("v");
                t.shows("  Plan  ");
                keep("plan", &t);
                t.press("\r");
                keep("plan-open", &t);
            }
        }
        if wanted("typing") {
            // The cursor in the middle, in each of the places.
            let (m, _) = state("inside");
            let mut t = m.open(&["attach", "r1"], size, &[]);
            t.shows("esc back");
            t.press("sKeep the icon from the wish list, and use its label for both buttons\x1b[1;3D\x1b[1;3D");
            keep("typing", &t);
            let mut t = m.open(&["say", "r1"], size, &[]);
            t.shows("What should CoderHelm do?");
            t.press("Keep the icon from the wish list\x1b[1;3D\x1b[1;3D");
            keep("typing-say", &t);
        }
        if wanted("tickets") {
            let (m, _) = super::tickets::with_tickets("state-tickets", "");
            let mut t = m.open(&["watch"], size, &[]);
            t.shows("CoderHelm");
            t.press("\t");
            t.shows("FERN-141");
            keep("tickets", &t);
        }
        if wanted("help") {
            let (m, _) = state("one");
            let mut t = m.open(&["watch"], size, &[]);
            t.shows("CoderHelm");
            t.press("?");
            keep("help", &t);
        }
    }
}

// ── The tests ──────────────────────────────────────────────────────────

/// Each state says in words what goes on, what is waited for and what a
/// person can do.
#[test]
fn every_state_says_what_goes_on() {
    for (name, words) in [
        (
            "none",
            &[
                "is ready",
                "No tickets have run here yet",
                "+ start a ticket",
            ][..],
        ),
        (
            "one",
            &[
                "Coding for 12m",
                "5 of 12 tasks",
                "Show saved items under the cart",
                "1 run here, room for 1 more",
            ],
        ),
        (
            "two",
            &[
                "2 runs here, no room for more",
                "1 in the cloud",
                "Coding in CoderHelm's cloud",
            ],
        ),
        (
            "cloud",
            &[
                "Changed src/shop/hours.ts",
                "Running the checks",
                "in CoderHelm's cloud",
            ],
        ),
        (
            "waits",
            &[
                "Waiting",
                "2 runs going on",
                "for 14m",
                "checks of pull request #415",
                "In line after FERN-139",
                "Running before it",
            ],
        ),
        (
            "answer",
            &[
                "Needs you",
                "Which address pays for the delivery",
                "s answer",
            ],
        ),
        (
            "asks",
            &[
                "Claude wants to reach fonts.example.com",
                "no by itself in 7m",
                "y allow once",
            ],
        ),
        ("interrupted", &["Interrupted. Its work is kept", "c go on"]),
        ("quiet", &["quiet for 6m", "Running the tests  6m"]),
        (
            "failed",
            &[
                "the size chart test fails the same way each time",
                "r try again",
            ],
        ),
        (
            "finished",
            &[
                "Pull request #412",
                "p pull request",
                "Plan  4 tasks",
                "Run check: It passed.",
                "Uploaded 1 commit",
            ],
        ),
        ("offline", &["Not connected"]),
        ("signed-out", &["Claude is signed out"]),
        ("many", &["more below", "Recent"]),
    ] {
        let (m, ticket) = state(name);
        let mut t = m.open(&["watch"], (150, 45), &[]);
        t.shows("all keys");
        if !ticket.is_empty() {
            t.shows(ticket);
        }
        pick(&mut t, ticket);
        for w in words {
            t.shows(w);
        }
        t.press("q");
        assert!(t.ends().cursor, "{name}");
    }
}

/// A run that is quiet or waits doesn't look as if it worked: no mark
/// turns for it.
#[test]
fn only_what_works_turns() {
    let turning = |t: &Tty| {
        let s = t.screen().text();
        "⠋⠙⠸⠴⠦⠇⠏⠹".chars().filter(|c| s.contains(*c)).count()
    };
    for (name, turns) in [
        ("one", true),
        ("quiet", false),
        ("interrupted", false),
        ("cloud", false),
    ] {
        let (m, ticket) = state(name);
        let mut t = m.open(&["watch"], (150, 45), &[]);
        t.shows(ticket);
        pick(&mut t, ticket);
        std::thread::sleep(Duration::from_millis(500));
        assert_eq!(turning(&t) > 0, turns, "{name}: {}", t.screen().text());
    }
}

/// Commands and tasks read as words on the list, and as they are once a
/// person opens them.
#[test]
fn tasks_and_commands_read_as_words_and_open_to_the_whole_text() {
    let (m, _) = state("inside");
    let mut t = m.open(&["watch"], (150, 45), &[]);
    let s = t
        .shows("Read src/cart/CartLine.tsx, lines 40 to 120")
        .text();
    for w in [
        "Look at the git history of src/cart",
        "2 failed, 41 passed",
        "node tools/prices.js",
    ] {
        assert!(s.contains(w), "{w}: {s}");
    }
    for raw in ["sed -n", "[create]", "[modify]", "plan-1a2b3c", "`"] {
        assert!(!s.contains(raw), "{raw}: {s}");
    }
    t.press("v");
    let s = t.shows("  Plan  ").text();
    assert!(s.contains("5 of 12 tasks"), "{s}");
    t.press("\r");
    t.shows("Same row as a cart line, without the amount.");
    t.press("\x1b");
    t.shows("Latest steps");
}

/// Without the server, or with one that takes its time, what this machine
/// knows is there at once and the keys answer.
#[test]
fn a_slow_or_absent_server_holds_nothing_up() {
    let slow = json!({"slow_ms": 8000, "runs": []});
    let (url, _) = serve(vec![
        ("/api/runner/team-runs", slow.clone()),
        ("/api/runner/runs/r1/conversation", slow),
    ]);
    for (name, url) in [("slow", url.as_str()), ("absent", "http://127.0.0.1:9")] {
        let (from, _) = state("two");
        let m = Machine::new(name, url);
        for f in [
            "runs.json",
            "status.json",
            "runlogs/r1.log",
            "runlogs/r1.stream.log",
        ] {
            std::fs::copy(from.state().join(f), m.state().join(f)).unwrap();
        }
        let began = Instant::now();
        let mut t = m.open(&["watch"], (150, 45), &[]);
        t.shows("5 of 12 tasks");
        t.press("\x1b[B");
        t.until("the mark on the second", |_| mark(&t).contains("FERN-131"));
        t.press("\x1b[A\r");
        t.shows("esc back");
        t.press("\x1b");
        t.shows("Recent");
        t.press("q");
        t.ends();
        assert!(began.elapsed() < Duration::from_secs(7), "{name}");
    }
}

/// The window changes again and again while the screen draws and keys come:
/// it ends whole, at the last size.
#[test]
fn a_window_that_keeps_changing_ends_whole() {
    let (m, _) = state("two");
    let mut t = m.open(&["watch"], (150, 45), &[]);
    t.shows("Latest steps");
    for i in 0..60u16 {
        t.resize((60 + (i * 37) % 160, 12 + (i * 11) % 40));
        if i % 7 == 0 {
            t.press("\x1b[B");
        }
        std::thread::sleep(Duration::from_millis(15));
    }
    t.resize((150, 45));
    let s = t.until("the last size", |s| {
        s.rows.len() == 45 && s.text().contains("┬") && s.text().contains("q quit")
    });
    let text = s.text();
    assert_eq!(text.matches("CoderHelm  ●").count(), 1, "{text}");
    assert_eq!(text.matches("q quit").count(), 1, "{text}");
}

/// What a run had begun when it was interrupted doesn't look as if it went
/// on.
#[test]
fn an_interrupted_runs_last_step_is_stopped() {
    let (m, _) = state("interrupted");
    let t = m.open(&["watch"], (150, 45), &[]);
    let s = t.shows("– Run the tests").text();
    assert!(!s.contains("▸"), "{s}");
}

/// What anybody wrote in a title or a task can't move the terminal.
#[test]
fn control_characters_and_wide_ones_stay_text() {
    let (m, _) = state("one");
    let r = with(
        long_run(),
        json!({"title": "配送日\u{1b}[2J\u{7}を\u{202e}表示 \u{1F469}\u{200D}\u{1F467}",
            "plan": [{"id": "1", "title": "src/a.ts: [modify] Clear\u{1b}]0;x\u{7} it", "done": false}]}),
    );
    m.runs(json!([r]));
    for size in [(150, 45), (70, 24)] {
        let mut t = m.open(&["watch"], size, &[]);
        t.shows("配送日");
        t.press("q");
        t.ends();
        let raw = String::from_utf8_lossy(&t.bytes.lock().unwrap()).into_owned();
        assert!(
            !raw.contains("\u{1b}[2J\u{7}") && !raw.contains("\u{1b}]0;x"),
            "{size:?}"
        );
        assert!(!raw.contains('\u{202e}'));
    }
}

/// Where a person types: corrected in the middle, a word at a time, with a
/// paste that has a line break in it. What goes out is what stood there.
#[test]
fn a_text_is_edited_in_its_middle_wherever_one_is_typed() {
    // "Kep old icon", its first word mended, a word put in by a paste.
    const EDITS: &str = "Kep old icon\x01\x1b[C\x1b[Ce\x1b[1;3C \x1b[200~the\nvery\x1b[201~\x1b[1;5D\x15Keep the \x0b\x1b[200~old\r\nicon!\x1b[201~\x7f";
    let went = |seen: &Seen, path: &str| {
        let until = Instant::now() + Duration::from_secs(10);
        loop {
            let got = seen
                .lock()
                .unwrap()
                .iter()
                .find(|(p, _)| p.ends_with(path))
                .cloned();
            if let Some((_, b)) = got {
                return b;
            }
            assert!(Instant::now() < until, "nothing went to {path}");
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    // A word to a run, on the live screen.
    let (m, seen) = afternoon("edit-say");
    let mut t = m.open(&["attach", "r1"], (70, 24), &[]);
    t.shows("esc back");
    t.press("s");
    t.press(EDITS);
    t.shows("› Keep the old icon");
    assert!(
        !seen
            .lock()
            .unwrap()
            .iter()
            .any(|(p, _)| p.ends_with("/say")),
        "a paste sent it"
    );
    // Left alone, it comes back, and the run is read on behind it.
    t.press("\x1b");
    t.shows("Not sent.");
    std::thread::sleep(Duration::from_millis(500));
    t.press("s\r");
    assert!(went(&seen, "/r1/say").contains("\"Keep the old icon\""));
    // The next time it is one key away, and nothing goes out by itself.
    let count = || {
        seen.lock()
            .unwrap()
            .iter()
            .filter(|(p, _)| p.ends_with("/say"))
            .count()
    };
    t.shows("CoderHelm reads it at its next step");
    assert_eq!(count(), 1);
    let mut t = m.open(&["attach", "r1"], (70, 24), &[]);
    t.shows("esc back");
    t.press("sAnd the co\x1b[A");
    t.shows("› Keep the old icon");
    t.press("\x1b[B");
    t.shows("› And the co");
    t.press("\x1b[A, in both\r");
    t.shows("CoderHelm reads it at its next step");
    assert_eq!(count(), 2);
    let last = seen
        .lock()
        .unwrap()
        .iter()
        .rfind(|(p, _)| p.ends_with("/say"))
        .cloned();
    assert!(last.unwrap().1.contains("Keep the old icon, in both"));
    // A ticket to start.
    let mut t = m.open(&["watch"], (100, 30), &[]);
    t.shows("Recent");
    t.press("+FERN-10\x1b[D4\r");
    assert!(went(&seen, "/runner/start").contains("FERN-140"));
    // The question on its own, without the live screen.
    let (m, seen) = afternoon("edit-ask");
    let mut t = m.open(&["say", "r1"], (70, 24), &[]);
    t.shows("What should CoderHelm do?");
    t.press(EDITS);
    t.shows("Keep the old icon");
    assert!(
        !seen
            .lock()
            .unwrap()
            .iter()
            .any(|(p, _)| p.ends_with("/say")),
        "a paste sent it"
    );
    t.press("\r");
    assert!(went(&seen, "/r1/say").contains("\"Keep the old icon\""));
    t.ends();
}

/// A text longer than the row: the cursor and what is around it stay on the
/// screen.
#[test]
fn a_long_text_scrolls_with_its_cursor() {
    let (m, _) = afternoon("edit-long");
    let mut t = m.open(&["attach", "r1"], (70, 24), &[]);
    t.shows("esc back");
    t.press("sFirst words here, then ");
    t.press(&"many more words ".repeat(12));
    t.press("and the last ones");
    t.shows("the last ones");
    assert!(!t.screen().text().contains("First words"));
    t.press("\x1b[H");
    t.shows("› First words here");
    // The end that goes on says so, on either side.
    let field = |t: &Tty| {
        let s = t.screen().text();
        let l = s.lines().find(|l| l.contains('›')).unwrap_or_default();
        l.split_once("› ").unwrap().1.trim().to_string()
    };
    assert!(field(&t).ends_with('…') && !field(&t).starts_with('…'));
    t.press("\x05");
    t.shows("the last ones");
    assert!(field(&t).starts_with('…') && !field(&t).ends_with('…'));
    t.press(&"\x1b[D".repeat(90));
    t.shows("words many");
    assert!(field(&t).starts_with('…') && field(&t).ends_with('…'));
}

/// The time of a run stands once above its page.
#[test]
fn the_time_of_a_run_stands_once() {
    let (m, ticket) = state("one");
    let mut t = m.open(&["watch"], (150, 45), &[]);
    t.shows(ticket);
    pick(&mut t, ticket);
    t.press("\r");
    t.shows("esc back");
    t.shows("Coding for 12m");
    let head: Vec<String> = t
        .screen()
        .text()
        .lines()
        .take(4)
        .map(String::from)
        .collect();
    assert_eq!(head.join("\n").matches("12m").count(), 1, "{head:?}");
}

/// What a person answers to a run's question is for that run alone: Up never
/// brings it back, and no file here has it.
#[test]
fn an_answer_is_never_kept() {
    let (m, ticket) = state("answer");
    let mut t = m.open(&["watch"], (150, 45), &[]);
    t.shows(ticket);
    pick(&mut t, ticket);
    t.press("s");
    t.shows("esc");
    t.press("The first one pays\r");
    t.shows("CoderHelm goes on with your answer.");
    std::thread::sleep(Duration::from_millis(300));
    assert!(!m.state().join("sent.json").exists());
    std::thread::sleep(Duration::from_millis(500));
    t.press("s\x1b[A");
    std::thread::sleep(Duration::from_millis(300));
    assert!(!t.screen().text().contains("The first one pays"));
    // The field is open already when the run asks.
    let (m, seen) = afternoon("asks-meanwhile");
    let mut t = m.open(&["watch"], (150, 45), &[]);
    t.shows("FERN-128");
    pick(&mut t, "FERN-128");
    t.press("s");
    t.shows("To FERN-128");
    m.runs(json!([with(
        working(),
        json!({"state": "asking", "action": "Claude asks for the password of the test shop"})
    )]));
    t.shows("password of the test shop");
    t.press("hunter two\r");
    t.shows("CoderHelm reads it at its next step");
    assert!(said(&seen, "hunter two"));
    std::thread::sleep(Duration::from_millis(300));
    assert!(!m.state().join("sent.json").exists());
}

/// Whether `words` went to a run.
fn said(seen: &Seen, words: &str) -> bool {
    let seen = seen.lock().unwrap();
    seen.iter()
        .any(|(p, b)| p.ends_with("/say") && b.contains(words))
}

/// A paste over a slow line stays a paste, and what is too much of one is
/// dropped: no letter of either is a key.
#[test]
fn a_paste_with_a_pause_stops_nothing() {
    let (m, seen) = afternoon("slow-paste");
    let mut t = m.open(&["watch"], (150, 45), &[]);
    t.shows("FERN-128");
    pick(&mut t, "FERN-128");
    let stopped = |seen: &Seen| {
        let seen = seen.lock().unwrap();
        seen.iter().any(|(p, _)| p.contains("interrupt"))
    };
    // With no field open it goes nowhere.
    t.press("\x1b[200~the ");
    std::thread::sleep(Duration::from_millis(500));
    t.press("ixi\x1b[201~");
    std::thread::sleep(Duration::from_millis(500));
    assert!(!t.screen().text().contains("Cancel FERN-128"));
    assert!(!stopped(&seen));
    t.press("s\x1b[200~keep ");
    std::thread::sleep(Duration::from_millis(500));
    t.press("it\x1b[201~ all");
    t.shows("› keep it all");
    t.press("\x15\x1b[200~");
    let long = "i ".repeat(40 * 1024);
    for part in long.as_bytes().chunks(900) {
        t.at.write_all(part).unwrap();
    }
    t.press("\x1b[201~\x15after it");
    t.shows("› after it");
    assert!(!stopped(&seen) && !said(&seen, ""));
}

/// Told to stop while it asks, it leaves the terminal as it was.
#[test]
fn a_question_gives_the_terminal_back_when_it_is_stopped() {
    for (n, sig) in [libc::SIGTERM, libc::SIGHUP].into_iter().enumerate() {
        let (m, _) = afternoon(&format!("stopped-ask-{n}"));
        let mut c = Command::new("/bin/sh");
        c.env_clear();
        let runner = m.command(&[], &[]);
        for (k, v) in runner.get_envs() {
            c.env(k, v.unwrap_or_default());
        }
        // What starts it lives on, and says how it finds the terminal.
        c.env("CH", runner.get_program()).args([
            "-c",
            "sh -c 'echo $$ > \"$HOME/pid\"; exec \"$CH\" say r1'; stty -a > \"$HOME/left\"",
        ]);
        let size = (70, 24);
        let mut t = m.start(c, pty(size), size);
        t.shows("What should CoderHelm do?");
        t.press("half");
        assert!(!t.cooked());
        t.signal(m.pid(), sig);
        let s = t.ends();
        let left = std::fs::read_to_string(m.home.join("left")).unwrap();
        let has = |w: &str| left.split_whitespace().any(|x| x.trim_matches(';') == w);
        assert!(has("icanon") && has("echo") && has("isig"), "{sig}: {left}");
        assert!(s.cursor);
        assert_ne!(s.modes.get("?2004"), Some(&true));
    }
}
