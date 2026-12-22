//! `coderhelm watch` on a terminal: the machine and its runs, live, with
//! each run under "Running now" and "Waiting for your yes" picked with the
//! arrow keys (or j and k) and acted on with one key, the same as the
//! command each key names:
//!
//! - Enter or a: follow it live and talk to it (`coderhelm attach`)
//! - s: tell it something (`coderhelm say`)
//! - t: take it over (`coderhelm takeover`)
//! - y: start a ticket that waits for your yes (`coderhelm start`)
//! - l: its log (`coderhelm logs`)
//! - o: its page in the browser
//! - m: move it (`coderhelm move`)
//! - q, Escape or Ctrl-C: leave
//!
//! When stdout isn't a terminal, `coderhelm watch` prints one line per
//! change instead (`crate::runs::cmd_watch`).

use std::io::Write;
use std::sync::mpsc;
use std::time::Duration;

use crate::form::{Key, Keys};
use crate::runs::{machine_line, text, Row};

/// The runs a key acts on, in the order they show: running, then waiting.
pub fn pickable(rows: &[Row]) -> Vec<Row> {
    let running = rows
        .iter()
        .filter(|r| matches!(r.state.as_str(), "running" | "uploading"));
    let waiting = rows.iter().filter(|r| r.state == "awaiting_start");
    running.chain(waiting).cloned().collect()
}

fn is_waiting(r: &Row) -> bool {
    r.state == "awaiting_start"
}

/// What a key asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// Nothing to do but draw again (a move of the pick, a key that means
    /// nothing here).
    Redraw,
    Leave,
    Attach(Row),
    Say(Row),
    Takeover(Row),
    Start(Row),
    Log(Row),
    Open(Row),
    Move(Row),
    /// A key that needs a run when there is none, or `y` on a run that
    /// isn't waiting: said on the key line.
    Note(String),
}

/// One key on the list: moves the pick (`sel`, kept inside the list) or
/// names an action on the picked run.
pub fn on_key(key: Key, sel: &mut usize, runs: &[Row]) -> Action {
    if runs.is_empty() {
        *sel = 0;
    } else if *sel >= runs.len() {
        *sel = runs.len() - 1;
    }
    match key {
        Key::Char('q') | Key::Char('Q') | Key::Esc | Key::Quit => return Action::Leave,
        Key::Up | Key::Char('k') => {
            *sel = sel.saturating_sub(1);
            return Action::Redraw;
        }
        Key::Down | Key::Char('j') => {
            if *sel + 1 < runs.len() {
                *sel += 1;
            }
            return Action::Redraw;
        }
        Key::Home => {
            *sel = 0;
            return Action::Redraw;
        }
        Key::End => {
            *sel = runs.len().saturating_sub(1);
            return Action::Redraw;
        }
        _ => {}
    }
    let acts = matches!(
        key,
        Key::Enter | Key::Char('a' | 's' | 't' | 'y' | 'l' | 'o' | 'm')
    );
    let Some(r) = runs.get(*sel).cloned() else {
        return if acts {
            Action::Note("No run to act on yet.".into())
        } else {
            Action::Redraw
        };
    };
    match key {
        Key::Enter | Key::Char('a') => Action::Attach(r),
        Key::Char('s') => Action::Say(r),
        Key::Char('t') => Action::Takeover(r),
        Key::Char('y') if is_waiting(&r) => Action::Start(r),
        Key::Char('y') => Action::Note(format!("{} is already running.", r.ticket)),
        Key::Char('l') => Action::Log(r),
        Key::Char('o') => Action::Open(r),
        Key::Char('m') => Action::Move(r),
        _ => Action::Redraw,
    }
}

/// The keys, on the screen's last line.
pub const KEYS_LINE: &str = "Up/Down or j k: pick a run · Enter or a: follow live and talk · s: say · t: take over · y: start a waiting ticket · l: log · o: open the run page · m: move · q: leave";

/// The words under an empty "Running now".
pub const EMPTY_RUNNING: &str = "Nothing. A ticket shows up here as soon as it starts.";

/// The keys when there is no run to pick yet.
pub const EMPTY_KEYS: &str = "When a run starts: Enter follows it live, s tells it something, t takes it over, l shows its log, o opens its page, m moves it; y starts a ticket waiting for your yes. q leaves; CoderHelm keeps running in the background.";

/// The screen: the machine, then each part with the picked run marked
/// `>`, then the keys (and `note`, the last key's answer, when there is
/// one).
pub fn screen(
    rows: &[Row],
    status: Option<&crate::daemon::Status>,
    now: i64,
    sel: usize,
    note: &str,
) -> String {
    let mut s = format!("{}\n", machine_line(status, now));
    let runs = pickable(rows);
    let sel = sel.min(runs.len().saturating_sub(1));
    let done: Vec<&Row> = rows
        .iter()
        .filter(|r| !matches!(r.state.as_str(), "running" | "uploading" | "awaiting_start"))
        .take(5)
        .collect();
    let mut i = 0usize;
    for (title, waiting, empty) in [
        ("Running now", false, EMPTY_RUNNING),
        ("Waiting for your yes", true, "Nothing."),
    ] {
        s.push_str(&format!("\n{title}\n"));
        let part: Vec<&Row> = runs.iter().filter(|r| is_waiting(r) == waiting).collect();
        if part.is_empty() {
            s.push_str(&format!("  {empty}\n"));
        }
        for r in part {
            let mark = if i == sel { "> " } else { "  " };
            for (n, l) in text(std::slice::from_ref(r)).lines().take(3).enumerate() {
                let lead = if n == 0 { mark } else { "  " };
                s.push_str(&format!("{lead}{l}\n"));
            }
            i += 1;
        }
    }
    s.push_str("\nLately\n");
    if done.is_empty() {
        s.push_str("  No runs on this machine yet.\n");
    }
    for r in done {
        for l in text(std::slice::from_ref(r)).lines().take(3) {
            s.push_str(&format!("  {l}\n"));
        }
    }
    s.push('\n');
    s.push_str(if runs.is_empty() {
        EMPTY_KEYS
    } else {
        KEYS_LINE
    });
    s.push('\n');
    if !note.is_empty() {
        s.push_str(note);
        s.push('\n');
    }
    s
}

/// What the actions run: the CLI's own commands, or stand-ins in tests.
pub trait Act {
    fn attach(&mut self, r: &Row) -> i32;
    fn say(&mut self, r: &Row, words: &str) -> i32;
    fn takeover(&mut self, r: &Row) -> i32;
    fn start(&mut self, r: &Row) -> i32;
    fn log(&mut self, r: &Row) -> i32;
    fn open(&mut self, r: &Row);
    fn moves(&mut self, r: &Row, to: &str) -> i32;
}

/// The real commands.
pub struct Commands;

fn key_of(r: &Row) -> String {
    if r.run_id.is_empty() {
        r.ticket.clone()
    } else {
        r.run_id.clone()
    }
}

impl Act for Commands {
    fn attach(&mut self, r: &Row) -> i32 {
        crate::steer_cli::cmd_attach(&[key_of(r)])
    }
    fn say(&mut self, r: &Row, words: &str) -> i32 {
        crate::steer_cli::cmd_say(&[key_of(r), words.to_string()])
    }
    fn takeover(&mut self, r: &Row) -> i32 {
        crate::handover::cmd_takeover(std::slice::from_ref(&r.ticket))
    }
    fn start(&mut self, r: &Row) -> i32 {
        crate::cli::start(std::slice::from_ref(&r.ticket))
    }
    fn log(&mut self, r: &Row) -> i32 {
        crate::runs::cmd_logs(&r.ticket, &["--no-follow".to_string()])
    }
    fn open(&mut self, r: &Row) {
        crate::notify::open(&r.link);
    }
    fn moves(&mut self, r: &Row, to: &str) -> i32 {
        crate::moves::cmd_move(&[r.ticket.clone(), "--to".into(), to.to_string()])
    }
}

/// Carries out `a`; `line` reads one typed line (the say and move
/// prompts), `out` gets the prompts. Returns the note for the key line,
/// and whether the list waits for a key before it is drawn again (a
/// command printed something worth reading).
pub fn carry_out(
    a: &Action,
    act: &mut dyn Act,
    line: &mut dyn FnMut() -> Option<String>,
    out: &mut dyn Write,
) -> (String, bool) {
    match a {
        Action::Redraw | Action::Leave => (String::new(), false),
        Action::Note(n) => (n.clone(), false),
        Action::Attach(r) => {
            act.attach(r);
            (format!("Back from {}. The run goes on.", r.ticket), false)
        }
        Action::Say(r) => {
            let _ = write!(out, "Say to {} (Enter sends, empty cancels): ", r.ticket);
            let _ = out.flush();
            match line()
                .map(|l| l.trim().to_string())
                .filter(|l| !l.is_empty())
            {
                Some(w) => {
                    act.say(r, &w);
                    (String::new(), true)
                }
                None => ("Nothing sent.".into(), false),
            }
        }
        Action::Takeover(r) => {
            act.takeover(r);
            (String::new(), true)
        }
        Action::Start(r) => {
            act.start(r);
            (String::new(), true)
        }
        Action::Log(r) => {
            act.log(r);
            (String::new(), true)
        }
        Action::Open(r) => {
            if r.link.is_empty() {
                return (format!("{} has no page yet.", r.ticket), false);
            }
            act.open(r);
            (format!("Opened {} in your browser.", r.ticket), false)
        }
        Action::Move(r) => {
            let _ = write!(
                out,
                "Move {} to (here, mine, cloud or a machine's name; empty cancels): ",
                r.ticket
            );
            let _ = out.flush();
            match line()
                .map(|l| l.trim().to_string())
                .filter(|l| !l.is_empty())
            {
                Some(to) => {
                    act.moves(r, &to);
                    (String::new(), true)
                }
                None => ("Not moved.".into(), false),
            }
        }
    }
}

/// The live, keyed watch on a terminal. Keys come from a thread that
/// stops reading while an action has the terminal.
pub fn run_tty() -> i32 {
    let (tx, rx) = mpsc::channel::<Key>();
    let (go_tx, go_rx) = mpsc::channel::<bool>();
    let Some(mut k) = crate::form::Tty::open() else {
        return crate::runs::cmd_watch_plain();
    };
    std::thread::spawn(move || loop {
        k.begin();
        let key = k.key().unwrap_or(Key::Quit);
        k.end();
        if tx.send(key).is_err() {
            return;
        }
        // Wait until the action is done with the terminal.
        if !go_rx.recv().unwrap_or(false) {
            return;
        }
    });
    let mut act = Commands;
    let mut sel = 0usize;
    let mut note = String::new();
    let mut last = String::new();
    let mut out = std::io::stdout();
    loop {
        let rows = crate::runs::current_rows();
        let now = chrono::Utc::now().timestamp();
        let status = crate::daemon::read_status();
        let shown = screen(&rows, status.as_ref(), now, sel, &note);
        if shown != last {
            let _ = write!(out, "\x1b[2J\x1b[H{shown}");
            let _ = out.flush();
            last = shown;
        }
        let key = match rx.recv_timeout(Duration::from_secs(2)) {
            Ok(k) => k,
            Err(mpsc::RecvTimeoutError::Timeout) => continue,
            Err(_) => Key::Quit,
        };
        let runs = pickable(&rows);
        let a = on_key(key, &mut sel, &runs);
        if a == Action::Leave {
            let _ = go_tx.send(false);
            println!(
                "\nLeft the watch. CoderHelm keeps running in the background: coderhelm status"
            );
            return 0;
        }
        if !matches!(a, Action::Redraw | Action::Note(_)) {
            let _ = write!(out, "\x1b[2J\x1b[H");
            let _ = out.flush();
        }
        let mut read_line = || {
            let mut s = String::new();
            match std::io::stdin().read_line(&mut s) {
                Ok(0) | Err(_) => None,
                Ok(_) => Some(s),
            }
        };
        let (n, wait) = carry_out(&a, &mut act, &mut read_line, &mut out);
        if wait {
            let _ = write!(out, "\nPress Enter to go back to the list.");
            let _ = out.flush();
            let _ = read_line();
        }
        note = n;
        last.clear();
        if go_tx.send(true).is_err() {
            return 0;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(run: &str, ticket: &str, state: &str) -> Row {
        Row {
            run_id: run.into(),
            ticket: ticket.into(),
            title: "Show the delivery date".into(),
            repo: "fernway/shop".into(),
            state: state.into(),
            link: format!("https://app.fernway.example/runs/{run}"),
            ..Default::default()
        }
    }

    #[derive(Default)]
    struct Did(Vec<String>);

    impl Act for Did {
        fn attach(&mut self, r: &Row) -> i32 {
            self.0.push(format!("attach {}", r.run_id));
            0
        }
        fn say(&mut self, r: &Row, w: &str) -> i32 {
            self.0.push(format!("say {} {w}", r.run_id));
            0
        }
        fn takeover(&mut self, r: &Row) -> i32 {
            self.0.push(format!("takeover {}", r.ticket));
            0
        }
        fn start(&mut self, r: &Row) -> i32 {
            self.0.push(format!("start {}", r.ticket));
            0
        }
        fn log(&mut self, r: &Row) -> i32 {
            self.0.push(format!("log {}", r.ticket));
            0
        }
        fn open(&mut self, r: &Row) {
            self.0.push(format!("open {}", r.link));
        }
        fn moves(&mut self, r: &Row, to: &str) -> i32 {
            self.0.push(format!("move {} {to}", r.ticket));
            0
        }
    }

    /// Each key, run through `on_key` and `carry_out` as the watch does,
    /// with `lines` as what is typed at a prompt.
    fn press(keys: &[Key], runs: &[Row], lines: &[&str]) -> (Vec<String>, Vec<String>, usize) {
        let mut sel = 0;
        let mut did = Did::default();
        let mut notes = Vec::new();
        let mut typed: std::collections::VecDeque<String> =
            lines.iter().map(|s| s.to_string()).collect();
        for k in keys {
            let a = on_key(*k, &mut sel, runs);
            if a == Action::Leave {
                notes.push("left".into());
                break;
            }
            let mut out = Vec::new();
            let mut line = || typed.pop_front();
            let (n, _) = carry_out(&a, &mut did, &mut line, &mut out);
            if !n.is_empty() {
                notes.push(n);
            }
        }
        (did.0, notes, sel)
    }

    #[test]
    fn keys_pick_a_run_and_act_on_it() {
        let runs = vec![
            row("r1", "FERN-12", "running"),
            row("r2", "FERN-13", "running"),
            row("r3", "FERN-14", "awaiting_start"),
        ];
        let (did, _, sel) = press(&[Key::Down, Key::Char('j'), Key::Down], &runs, &[]);
        assert!(did.is_empty());
        assert_eq!(sel, 2, "the pick stays on the last run");
        let (_, _, sel) = press(&[Key::Down, Key::Up, Key::Char('k'), Key::Up], &runs, &[]);
        assert_eq!(sel, 0);

        let (did, notes, _) = press(&[Key::Enter], &runs, &[]);
        assert_eq!(did, ["attach r1"]);
        assert_eq!(notes, ["Back from FERN-12. The run goes on."]);
        let (did, _, _) = press(&[Key::Down, Key::Char('a')], &runs, &[]);
        assert_eq!(did, ["attach r2"]);
        let (did, _, _) = press(
            &[Key::Char('s')],
            &runs,
            &["Use the existing date helper\n"],
        );
        assert_eq!(did, ["say r1 Use the existing date helper"]);
        let (did, notes, _) = press(&[Key::Char('s')], &runs, &["  \n"]);
        assert!(did.is_empty());
        assert_eq!(notes, ["Nothing sent."]);
        let (did, _, _) = press(&[Key::Char('t')], &runs, &[]);
        assert_eq!(did, ["takeover FERN-12"]);
        let (did, _, _) = press(&[Key::Char('l')], &runs, &[]);
        assert_eq!(did, ["log FERN-12"]);
        let (did, notes, _) = press(&[Key::Char('o')], &runs, &[]);
        assert_eq!(did, ["open https://app.fernway.example/runs/r1"]);
        assert_eq!(notes, ["Opened FERN-12 in your browser."]);
        let (did, _, _) = press(&[Key::Char('m')], &runs, &["cloud"]);
        assert_eq!(did, ["move FERN-12 cloud"]);
        let (did, notes, _) = press(&[Key::Char('m')], &runs, &[""]);
        assert!(did.is_empty());
        assert_eq!(notes, ["Not moved."]);

        // y starts only a ticket that waits for a yes.
        let (did, notes, _) = press(&[Key::Char('y')], &runs, &[]);
        assert!(did.is_empty());
        assert_eq!(notes, ["FERN-12 is already running."]);
        let (did, _, _) = press(&[Key::End, Key::Char('y')], &runs, &[]);
        assert_eq!(did, ["start FERN-14"]);

        for k in [Key::Char('q'), Key::Esc, Key::Quit] {
            let (did, notes, _) = press(&[k, Key::Enter], &runs, &[]);
            assert!(did.is_empty());
            assert_eq!(notes, ["left"]);
        }
    }

    #[test]
    fn with_no_run_a_key_says_so_and_nothing_runs() {
        let (did, notes, sel) = press(
            &[Key::Down, Key::Enter, Key::Char('s'), Key::Char('x')],
            &[],
            &["hello"],
        );
        assert!(did.is_empty());
        assert_eq!(sel, 0);
        assert_eq!(notes, ["No run to act on yet.", "No run to act on yet."]);
    }

    const NOW: i64 = 1_800_000_000;

    #[test]
    fn the_empty_screen_lists_the_keys() {
        let s = screen(&[], None, NOW, 0, "");
        let expected = format!(
            "{}\n\nRunning now\n  {EMPTY_RUNNING}\n\nWaiting for your yes\n  Nothing.\n\nLately\n  No runs on this machine yet.\n\n{EMPTY_KEYS}\n",
            machine_line(None, NOW)
        );
        assert_eq!(s, expected);
        assert!(s.contains(
            "When a run starts: Enter follows it live, s tells it something, t takes it over"
        ));
        assert!(!s.contains('>'), "nothing picked: {s}");
    }

    #[test]
    fn a_running_run_is_picked_and_the_keys_show() {
        let rows = vec![row("r1", "FERN-12", "running")];
        let s = screen(&rows, None, NOW, 0, "");
        let one = text(&rows);
        let first = one.lines().next().unwrap();
        let mut expected = format!("{}\n\nRunning now\n> {first}\n", machine_line(None, NOW));
        for l in one.lines().skip(1).take(2) {
            expected.push_str(&format!("  {l}\n"));
        }
        expected.push_str(&format!(
            "\nWaiting for your yes\n  Nothing.\n\nLately\n  No runs on this machine yet.\n\n{KEYS_LINE}\n"
        ));
        assert_eq!(s, expected);
        assert!(s.contains("Enter or a: follow live and talk"));
        // A note from the last key comes under the keys.
        let s = screen(&rows, None, NOW, 5, "Back from FERN-12. The run goes on.");
        assert!(s.ends_with(&format!(
            "{KEYS_LINE}\nBack from FERN-12. The run goes on.\n"
        )));
        assert!(s.contains("> "), "the pick stays on the one run: {s}");
    }

    #[test]
    fn the_pick_follows_running_then_waiting() {
        let rows = vec![
            row("r3", "FERN-14", "awaiting_start"),
            row("r1", "FERN-12", "running"),
            row("r9", "FERN-9", "done"),
        ];
        let p = pickable(&rows);
        assert_eq!(
            p.iter().map(|r| r.ticket.as_str()).collect::<Vec<_>>(),
            ["FERN-12", "FERN-14"]
        );
        let s = screen(&rows, None, NOW, 1, "");
        let marked: Vec<&str> = s.lines().filter(|l| l.starts_with("> ")).collect();
        assert_eq!(marked.len(), 1);
        assert!(marked[0].contains("FERN-14"), "{s}");
        assert!(!s.contains("> FERN-9"));
    }
}
