//! The runs on this machine, for a person: `coderhelm runs` (what runs,
//! what waits for a yes, what ran lately), `coderhelm logs <ticket|run>`
//! (one run's own log, followed while it runs) and `coderhelm watch` (all
//! of it live).
//!
//! Everything here is read from this machine: the daemon's status file
//! (`daemon::read_status`), the run history it keeps (`state/runs.json`,
//! the newest [`KEEP`] runs) and each run's log (`runlog`). No network.

use std::io::{IsTerminal, Write};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::daemon::{read_status, Status};
use crate::{home, runlog};

/// How many runs the history keeps.
pub const KEEP: usize = 30;

/// One run as this machine knows it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub run_id: String,
    pub ticket: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub repo: String,
    #[serde(default)]
    pub round: u32,
    /// `awaiting_start`, `running`, `uploading`, `done`, `failed`,
    /// `stopped` or `not_ready`.
    pub state: String,
    #[serde(default)]
    pub tasks_done: u32,
    #[serde(default)]
    pub tasks_total: u32,
    #[serde(default)]
    pub started_at: String,
    #[serde(default)]
    pub ended_at: String,
    #[serde(default)]
    pub tokens: u64,
    /// How the round ended (`R-...`), when it did.
    #[serde(default)]
    pub code: String,
}

fn path() -> std::path::PathBuf {
    home::state_dir().join("runs.json")
}

pub fn list() -> Vec<Entry> {
    std::fs::read(path())
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default()
}

fn save(all: &[Entry]) {
    if let Ok(b) = serde_json::to_vec_pretty(all) {
        let _ = home::write_private(&path(), &b);
    }
}

/// Records a run (newest first), replacing what was known of it.
pub fn upsert(e: Entry) {
    let mut all = list();
    all.retain(|x| x.run_id != e.run_id);
    all.insert(0, e);
    all.truncate(KEEP);
    save(&all);
}

/// Changes what is known of a run, if it is known.
pub fn update(run_id: &str, f: impl FnOnce(&mut Entry)) {
    let mut all = list();
    if let Some(e) = all.iter_mut().find(|e| e.run_id == run_id) {
        f(e);
        save(&all);
    }
}

pub fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// What a summary means for a run's log and its row: a log line, a plan
/// task done, the tokens so far.
pub fn seen(run_id: &str, s: &runner_api::progress::Summary) {
    use runner_api::progress::{StepStatus, Summary};
    if let Some(t) = runlog::summary_line(s) {
        runlog::write(run_id, "step", &t);
    }
    match s {
        Summary::PlanTask {
            status: StepStatus::Done,
            ..
        } => update(run_id, |e| e.tasks_done += 1),
        Summary::Usage {
            input_tokens,
            output_tokens,
            ..
        } => update(run_id, |e| e.tokens = input_tokens + output_tokens),
        _ => {}
    }
}

/// A round starts on this machine.
pub fn started(run_id: &str, b: &runner_api::run::Brief) {
    let tasks = b.plan.len() as u32;
    upsert(Entry {
        run_id: run_id.to_string(),
        ticket: b.ticket_key.clone(),
        title: b.ticket_title.clone(),
        repo: b.repo.clone(),
        round: b.round,
        state: "running".into(),
        tasks_done: b.plan.iter().filter(|t| t.done).count() as u32,
        tasks_total: tasks,
        started_at: now(),
        ..Default::default()
    });
    runlog::write(
        run_id,
        "start",
        &format!(
            "Round {} of {} started on this machine ({}), {} plan tasks",
            b.round,
            b.ticket_key,
            format!("{:?}", b.kind).to_lowercase(),
            tasks
        ),
    );
    runlog::rotate();
}

/// The state a round's end leaves its row in.
pub fn end_state(outcome: runner_api::run::Outcome) -> &'static str {
    use runner_api::run::Outcome;
    match outcome {
        Outcome::Done => "done",
        Outcome::Failed => "failed",
        Outcome::NotReady => "not_ready",
        _ => "stopped",
    }
}

/// A round ended.
pub fn ended(run_id: &str, outcome: runner_api::run::Outcome, code: &str) {
    let state = end_state(outcome);
    update(run_id, |e| {
        e.state = state.into();
        e.code = code.into();
        e.ended_at = now();
    });
    runlog::write(
        run_id,
        "end",
        &format!("The round ended: {} ({code})", state_words(state)),
    );
}

/// An offer waits for the person's yes (they ask before each start).
pub fn awaiting(o: &runner_api::poll::Offer) {
    if list()
        .iter()
        .any(|e| e.run_id == o.run_id && e.state != "awaiting_start")
    {
        return;
    }
    upsert(Entry {
        run_id: o.run_id.clone(),
        ticket: o.ticket_key.clone(),
        repo: o.repo.clone(),
        round: o.round,
        state: "awaiting_start".into(),
        started_at: now(),
        ..Default::default()
    });
}

/// The dashboard's origin for an API server address: CoderHelm's cloud
/// serves the API on `api.` and the app on `app.`; a self-hosted install
/// serves both on one address.
pub fn app_origin(server: &str) -> String {
    let s = server.trim_end_matches('/');
    match s.split_once("://api.") {
        Some((scheme, rest)) => format!("{scheme}://app.{rest}"),
        None => s.to_string(),
    }
}

/// The run page, as the dashboard (and the server's notices) link it:
/// sign-in first when needed.
pub fn link(server: &str, run_id: &str) -> String {
    let id: String = run_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
        .collect();
    format!("{}/runs/detail?id={id}", app_origin(server))
}

/// One row of `coderhelm runs`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Row {
    pub run_id: String,
    pub ticket: String,
    pub title: String,
    pub repo: String,
    pub state: String,
    pub tasks_done: u32,
    pub tasks_total: u32,
    /// "3 of 7 tasks", or empty when the plan isn't known.
    pub progress: String,
    pub minutes: u64,
    pub tokens: u64,
    pub link: String,
}

fn minutes_between(from: &str, to: &str, now: i64) -> u64 {
    let start = chrono::DateTime::parse_from_rfc3339(from).map(|t| t.timestamp());
    let end = chrono::DateTime::parse_from_rfc3339(to)
        .map(|t| t.timestamp())
        .unwrap_or(now);
    match start {
        Ok(s) if end > s => ((end - s) / 60) as u64,
        _ => 0,
    }
}

/// The rows to show: the history, with what the daemon reports now for
/// runs going on (a run the daemon holds is running whatever the history
/// says), running and waiting first.
pub fn rows(history: &[Entry], status: Option<&Status>, server: &str, now: i64) -> Vec<Row> {
    let live: Vec<&crate::daemon::RunLine> = status
        .filter(|s| !crate::follow::machine_state(Some(s), now).eq("not_running"))
        .map(|s| s.runs.iter().collect())
        .unwrap_or_default();
    let mut out: Vec<Row> = history
        .iter()
        .map(|e| {
            let held = live.iter().find(|r| r.run_id == e.run_id);
            let state = match (held, e.state.as_str()) {
                (Some(_), "uploading") => "uploading".to_string(),
                (Some(_), _) => "running".to_string(),
                // The machine stopped without saying how the round ended.
                (None, "running") => "stopped".to_string(),
                (None, s) => s.to_string(),
            };
            let total = held
                .map(|r| r.total_tasks as u32)
                .filter(|t| *t > 0)
                .unwrap_or(e.tasks_total);
            let progress = if total > 0 {
                format!("{} of {total} tasks", e.tasks_done.min(total))
            } else {
                String::new()
            };
            Row {
                run_id: e.run_id.clone(),
                ticket: e.ticket.clone(),
                title: e.title.clone(),
                repo: e.repo.clone(),
                minutes: held
                    .map(|r| r.minutes)
                    .unwrap_or_else(|| minutes_between(&e.started_at, &e.ended_at, now)),
                state,
                tasks_done: e.tasks_done,
                tasks_total: total,
                progress,
                tokens: e.tokens,
                link: link(server, &e.run_id),
            }
        })
        .collect();
    let rank = |s: &str| match s {
        "running" | "uploading" => 0,
        "awaiting_start" => 1,
        _ => 2,
    };
    out.sort_by_key(|r| rank(&r.state));
    out
}

fn state_words(s: &str) -> &str {
    match s {
        "awaiting_start" => "waiting for your yes",
        "running" => "running",
        "uploading" => "uploading",
        "done" => "done, sent to CoderHelm",
        "failed" => "failed",
        "stopped" => "stopped",
        "not_ready" => "couldn't start here",
        other => other,
    }
}

fn tokens_short(n: u64) -> String {
    if n >= 1_000_000 {
        format!("{:.1}M tokens", n as f64 / 1_000_000.0)
    } else if n >= 1_000 {
        format!("{}k tokens", n / 1_000)
    } else if n > 0 {
        format!("{n} tokens")
    } else {
        String::new()
    }
}

/// The plain text of `coderhelm runs`.
pub fn text(rows: &[Row]) -> String {
    if rows.is_empty() {
        return "No runs on this machine yet.\n".into();
    }
    let mut s = String::new();
    for r in rows {
        let mut parts = vec![state_words(&r.state).to_string()];
        if !r.progress.is_empty() {
            parts.push(r.progress.clone());
        }
        if r.minutes > 0 {
            parts.push(format!("{} min", r.minutes));
        }
        let t = tokens_short(r.tokens);
        if !t.is_empty() {
            parts.push(t);
        }
        let title = if r.title.is_empty() {
            String::new()
        } else {
            format!("  {}", r.title.chars().take(60).collect::<String>())
        };
        s.push_str(&format!("{}{}\n", r.ticket, title));
        s.push_str(&format!("  {} · {}\n", r.repo, parts.join(" · ")));
        s.push_str(&format!("  {}\n", r.link));
    }
    s.push_str("\nOne run's log: coderhelm logs <ticket>. All of them live: coderhelm watch\n");
    s
}

pub fn current_rows() -> Vec<Row> {
    let cfg = home::Config::load();
    rows(
        &list(),
        read_status().as_ref(),
        &cfg.server(),
        chrono::Utc::now().timestamp(),
    )
}

/// `coderhelm runs [--json]`.
pub fn cmd_runs(args: &[String]) -> i32 {
    let rows = current_rows();
    if args.iter().any(|a| a == "--json") {
        println!("{}", serde_json::json!({ "runs": rows }));
    } else {
        print!("{}", text(&rows));
    }
    0
}

/// The run a ticket key or a run id names: the newest run of that ticket.
pub fn find(history: &[Entry], key: &str) -> Option<Entry> {
    let k = key.trim();
    history
        .iter()
        .find(|e| e.run_id == k)
        .or_else(|| history.iter().find(|e| e.ticket.eq_ignore_ascii_case(k)))
        .cloned()
}

/// `coderhelm logs <ticket|run> [-f | --no-follow] [--full]`. Follows by
/// default while the run is running.
pub fn cmd_logs(key: &str, args: &[String]) -> i32 {
    let Some(e) = find(&list(), key) else {
        eprintln!("No run of {key} on this machine. coderhelm runs lists them.");
        return 1;
    };
    if args.iter().any(|a| a == "--full") {
        match std::fs::read_to_string(runlog::stream_path(&e.run_id)) {
            Ok(s) => print!("{s}"),
            Err(_) => eprintln!("No raw stream kept for this run."),
        }
        return 0;
    }
    let running = || {
        current_rows()
            .iter()
            .any(|r| r.run_id == e.run_id && matches!(r.state.as_str(), "running" | "uploading"))
    };
    let follow = args.iter().any(|a| a == "-f" || a == "--follow")
        || (!args.iter().any(|a| a == "--no-follow") && running());
    println!(
        "{} {} · round {} · {}",
        e.ticket,
        e.title,
        e.round,
        link(&home::Config::load().server(), &e.run_id)
    );
    let mut out = std::io::stdout();
    let mut at = 0u64;
    loop {
        let (lines, next) = runlog::read_from(&e.run_id, at);
        at = next;
        for l in &lines {
            if writeln!(out, "{}", runlog::render(l)).is_err() {
                return 0;
            }
        }
        let _ = out.flush();
        if !follow || (!running() && lines.is_empty()) {
            return 0;
        }
        std::thread::sleep(Duration::from_secs(1));
    }
}

/// What `coderhelm watch` shows: the machine's state first, then what
/// runs now, what waits, and what ran lately.
// verdict: the shared machine verdict line replaces `machine_line`.
pub fn watch_text(rows: &[Row], status: Option<&Status>, now: i64) -> String {
    let mut s = format!("{}\n", machine_line(status, now));
    let running: Vec<&Row> = rows
        .iter()
        .filter(|r| matches!(r.state.as_str(), "running" | "uploading"))
        .collect();
    let waiting: Vec<&Row> = rows
        .iter()
        .filter(|r| r.state == "awaiting_start")
        .collect();
    let done: Vec<&Row> = rows
        .iter()
        .filter(|r| !matches!(r.state.as_str(), "running" | "uploading" | "awaiting_start"))
        .take(5)
        .collect();
    let section = |s: &mut String, title: &str, rows: &[&Row], empty: &str| {
        s.push_str(&format!("\n{title}\n"));
        if rows.is_empty() {
            s.push_str(&format!("  {empty}\n"));
        }
        for r in rows {
            let one: Vec<Row> = vec![(*r).clone()];
            for l in text(&one).lines().take(3) {
                s.push_str(&format!("  {l}\n"));
            }
        }
    };
    section(
        &mut s,
        "Running now",
        &running,
        "Nothing. A ticket shows up here as soon as it starts.",
    );
    section(&mut s, "Waiting for your yes", &waiting, "Nothing.");
    section(&mut s, "Lately", &done, "No runs on this machine yet.");
    s
}

/// The machine's state, as the first line of `coderhelm watch`.
pub fn machine_line(status: Option<&Status>, now: i64) -> String {
    let machine = status
        .map(|s| s.machine.clone())
        .filter(|m| !m.is_empty())
        .unwrap_or_else(|| format!("This {}", crate::repos_cli::machine_word()));
    match crate::follow::machine_state(status, now) {
        "ready" => format!("{machine}: ready, taking tickets."),
        "paused" => format!("{machine}: paused, not taking tickets. Resume: coderhelm resume"),
        "offline" => format!("{machine}: can't reach CoderHelm right now."),
        "not_ready" => format!(
            "{machine}: not taking tickets. {} Fix: coderhelm fix",
            status
                .and_then(|s| s.readiness.first())
                .map(|r| r.line())
                .unwrap_or("")
        ),
        _ => format!("{machine}: the CoderHelm service isn't running. Fix: coderhelm setup"),
    }
}

/// `coderhelm watch`: the machine's state and every run on it, live. On a
/// terminal it redraws in place until q (or Ctrl-C); otherwise it prints
/// one line per change.
pub fn cmd_watch(_args: &[String]) -> i32 {
    let tty = std::io::stdout().is_terminal();
    // q, Escape or Ctrl-C leaves (the keyboard is read raw, so q needs no
    // Enter).
    let quit = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    if tty {
        if let Some(mut k) = crate::form::Tty::open() {
            let q = quit.clone();
            std::thread::spawn(move || {
                use crate::form::{Key, Keys};
                k.begin();
                loop {
                    match k.key() {
                        Ok(Key::Char('q')) | Ok(Key::Char('Q')) | Ok(Key::Esc) | Ok(Key::Quit)
                        | Err(_) => {
                            q.store(true, std::sync::atomic::Ordering::SeqCst);
                            break;
                        }
                        _ => {}
                    }
                }
                k.end();
            });
        }
    }
    let mut last = String::new();
    loop {
        let rows = current_rows();
        let now = watch_text(
            &rows,
            read_status().as_ref(),
            chrono::Utc::now().timestamp(),
        );
        if now != last {
            if tty {
                // Clear the screen and draw again from the top.
                print!("\x1b[2J\x1b[H{now}");
                println!("\n(press q to leave; CoderHelm keeps running in the background)");
            } else {
                for line in changes(&last, &now) {
                    if writeln!(std::io::stdout(), "{line}").is_err() {
                        return 0;
                    }
                }
            }
            let _ = std::io::stdout().flush();
            last = now;
        }
        for _ in 0..10 {
            if quit.load(std::sync::atomic::Ordering::SeqCst) {
                println!(
                    "\nLeft the watch. CoderHelm keeps running in the background: coderhelm status"
                );
                return 0;
            }
            std::thread::sleep(Duration::from_millis(200));
        }
    }
}

/// The lines of `now` not in `before`, for a reader that isn't a terminal.
pub fn changes(before: &str, now: &str) -> Vec<String> {
    let old: std::collections::HashSet<&str> = before.lines().collect();
    now.lines()
        .filter(|l| !l.trim().is_empty() && !old.contains(l))
        .map(str::to_string)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon::RunLine;

    const NOW: i64 = 1_800_000_000;

    fn at(mins_ago: i64) -> String {
        chrono::DateTime::from_timestamp(NOW - mins_ago * 60, 0)
            .unwrap()
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
    }

    fn entry(run: &str, ticket: &str, state: &str) -> Entry {
        Entry {
            run_id: run.into(),
            ticket: ticket.into(),
            title: "Let shoppers save a cart for later".into(),
            repo: "acme/web".into(),
            round: 1,
            state: state.into(),
            tasks_done: 3,
            tasks_total: 7,
            started_at: at(12),
            ..Default::default()
        }
    }

    #[test]
    fn links_go_to_the_app() {
        assert_eq!(
            link("https://api.coderhelm.com", "run-1"),
            "https://app.coderhelm.com/runs/detail?id=run-1"
        );
        assert_eq!(
            link("https://coderhelm.acme.example/", "run/../x"),
            "https://coderhelm.acme.example/runs/detail?id=runx"
        );
    }

    #[test]
    fn rows_put_what_runs_first_with_progress_time_and_tokens() {
        let mut done = entry("r0", "ACME-398", "done");
        done.ended_at = at(2);
        done.tokens = 41_000;
        let history = vec![
            done,
            entry("r1", "ACME-412", "running"),
            entry("r2", "ACME-415", "awaiting_start"),
        ];
        let status = Status {
            at: at(0),
            machine: "Dana's MacBook".into(),
            connected: true,
            runs: vec![RunLine {
                ticket_key: "ACME-412".into(),
                task: "4".into(),
                minutes: 12,
                total_tasks: 7,
                run_id: "r1".into(),
                repo: "acme/web".into(),
                round: 1,
            }],
            ..Default::default()
        };
        let r = rows(&history, Some(&status), "https://api.coderhelm.com", NOW);
        let states: Vec<&str> = r.iter().map(|x| x.state.as_str()).collect();
        assert_eq!(states, ["running", "awaiting_start", "done"]);
        assert_eq!(r[0].progress, "3 of 7 tasks");
        assert_eq!(r[0].minutes, 12);
        assert_eq!(r[2].minutes, 10);
        assert_eq!(r[0].link, "https://app.coderhelm.com/runs/detail?id=r1");
        let t = text(&r);
        assert!(
            t.contains("ACME-412  Let shoppers save a cart for later"),
            "{t}"
        );
        assert!(
            t.contains("acme/web · running · 3 of 7 tasks · 12 min"),
            "{t}"
        );
        assert!(t.contains("waiting for your yes"), "{t}");
        assert!(
            t.contains("done, sent to CoderHelm · 3 of 7 tasks · 10 min · 41k tokens"),
            "{t}"
        );
    }

    #[test]
    fn a_run_the_machine_no_longer_holds_is_not_shown_running() {
        let r = rows(
            &[entry("r1", "ACME-412", "running")],
            None,
            "https://api.coderhelm.com",
            NOW,
        );
        assert_eq!(r[0].state, "stopped");
    }

    #[test]
    fn a_ticket_or_a_run_id_finds_the_newest_run() {
        let h = vec![
            entry("r2", "ACME-412", "running"),
            entry("r1", "ACME-412", "done"),
        ];
        assert_eq!(find(&h, "acme-412").unwrap().run_id, "r2");
        assert_eq!(find(&h, "r1").unwrap().run_id, "r1");
        assert!(find(&h, "ACME-9").is_none());
    }

    #[test]
    fn the_history_keeps_the_newest_runs() {
        let _h = home::testenv::home("runs-history");
        home::ensure().unwrap();
        for i in 0..(KEEP + 5) {
            upsert(entry(&format!("r{i}"), "ACME-1", "done"));
        }
        let all = list();
        assert_eq!(all.len(), KEEP);
        assert_eq!(all[0].run_id, format!("r{}", KEEP + 4));
        update(&all[0].run_id, |e| e.tasks_done = 5);
        assert_eq!(list()[0].tasks_done, 5);
        // The same run again replaces its row.
        upsert(entry(&format!("r{}", KEEP + 4), "ACME-1", "running"));
        assert_eq!(list().len(), KEEP);
        assert_eq!(list()[0].state, "running");
    }

    #[test]
    fn without_a_terminal_only_new_lines_are_printed() {
        let a = "ACME-412\n  acme/web · running\n";
        let b = "ACME-412\n  acme/web · uploading\n";
        assert_eq!(changes(a, b), vec!["  acme/web · uploading"]);
        assert!(changes(b, b).is_empty());
    }

    fn status(readiness: Vec<runner_api::Readiness>, paused: bool) -> Status {
        Status {
            at: at(0),
            machine: "Priya's MacBook".into(),
            team: "Larkspur".into(),
            readiness,
            repos: Vec::new(),
            paused,
            team_paused: false,
            runs: Vec::new(),
            connected: true,
        }
    }

    #[test]
    fn watch_starts_with_the_machine_then_running_waiting_and_lately() {
        let mut waiting = entry("r2", "ACME-402", "awaiting_start");
        waiting.title = "Show the delivery date".into();
        let history = vec![entry("r1", "ACME-401", "running"), waiting];
        let mut st = status(Vec::new(), false);
        st.runs = vec![RunLine {
            ticket_key: "ACME-401".into(),
            run_id: "r1".into(),
            minutes: 4,
            total_tasks: 7,
            ..Default::default()
        }];
        let rows = rows(&history, Some(&st), "https://api.coderhelm.com", NOW);
        let t = watch_text(&rows, Some(&st), NOW);
        let lines: Vec<&str> = t.lines().collect();
        assert_eq!(lines[0], "Priya's MacBook: ready, taking tickets.", "{t}");
        let run = t.find("Running now").unwrap();
        let wait = t.find("Waiting for your yes").unwrap();
        let late = t.find("Lately").unwrap();
        assert!(run < wait && wait < late, "{t}");
        assert!(t[run..wait].contains("ACME-401"), "{t}");
        assert!(t[wait..late].contains("ACME-402"), "{t}");
        // Nothing yet: each part says so, and the machine line says why
        // nothing would come.
        let none = watch_text(
            &[],
            Some(&status(vec![runner_api::Readiness::ClaudeSignedOut], false)),
            NOW,
        );
        assert!(
            none.starts_with("Priya's MacBook: not taking tickets. Claude is signed out"),
            "{none}"
        );
        assert!(
            none.contains("Nothing. A ticket shows up here as soon as it starts."),
            "{none}"
        );
        let paused = watch_text(&[], Some(&status(Vec::new(), true)), NOW);
        assert!(paused.contains("paused, not taking tickets"), "{paused}");
        assert!(watch_text(&[], None, NOW).contains("service isn't running"));
    }
}
