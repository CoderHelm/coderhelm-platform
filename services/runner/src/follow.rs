//! `coderhelm status --json` and `coderhelm status --follow --json`: the
//! machine's runs as JSON, for the plugin's `coderhelm-runs` monitor.
//!
//! It reads only what the daemon already wrote on this machine (its
//! status file, [`crate::daemon::read_status`]), read-only, and never
//! reaches the network. `--follow` checks the file every two seconds and
//! prints one JSON line per change: a run starting here, moving to another
//! plan task, or leaving this machine, and the machine going paused,
//! offline or ready again. `--repo owner/name` keeps only that
//! repository's runs. Each line ends with `line`, one plain sentence the
//! monitor prints as it is.

use std::io::Write;
use std::time::Duration;

use serde::Serialize;

use crate::daemon::{read_status, RunLine, Status};

/// How often `--follow` looks again.
pub const EVERY: Duration = Duration::from_secs(2);

/// A status the daemon hasn't rewritten for this long means it isn't
/// running (it writes at least once a long poll).
pub const STALE_SECS: i64 = 180;

/// One change, as one JSON line. `line` stays last: the monitor reads it
/// from the end of the line.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Change {
    pub at: String,
    pub event: &'static str,
    pub machine: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub ticket: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub run_id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub repo: String,
    #[serde(skip_serializing_if = "is_zero")]
    pub round: u32,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub task: String,
    pub line: String,
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

/// The machine's state in one word.
pub fn machine_state(s: Option<&Status>, now: i64) -> &'static str {
    match s {
        None => "not_running",
        Some(s) if stale(s, now) => "not_running",
        Some(s) if !s.connected => "offline",
        Some(s) if s.paused || s.team_paused => "paused",
        Some(s) if !s.readiness.is_empty() => "not_ready",
        Some(_) => "ready",
    }
}

/// Can this machine run tickets: the server's answer from the last poll
/// (the words Your machine shows), or this machine's own when the service
/// isn't running, can't reach CoderHelm, or the server is older.
pub fn machine_verdict(s: Option<&Status>, now: i64) -> runner_api::verdict::Verdict {
    use runner_api::verdict::{self, VerdictInput};
    let os = crate::preflight::os();
    let Some(s) = s.filter(|s| !stale(s, now)) else {
        return verdict::service_stopped(os);
    };
    let local = |online: bool| {
        verdict::verdict(&VerdictInput {
            os,
            local_runs_on: true,
            team_paused: s.team_paused,
            person_allowed: true,
            github_linked: true,
            person_off: false,
            online,
            paused: s.paused,
            readiness: &s.readiness,
            couldnt_check: &[],
            repos: &s.repos,
        })
    };
    if !s.connected {
        return local(false);
    }
    match &s.verdict {
        // This machine's own pause or problem is newer than the last poll.
        Some(v)
            if v.state == verdict::VerdictState::Ready && (s.paused || !s.readiness.is_empty()) =>
        {
            local(true)
        }
        Some(v) => v.clone(),
        None => local(true),
    }
}

fn stale(s: &Status, now: i64) -> bool {
    chrono::DateTime::parse_from_rfc3339(&s.at)
        .map(|t| now - t.timestamp() > STALE_SECS)
        .unwrap_or(true)
}

fn key(r: &RunLine) -> String {
    if r.run_id.is_empty() {
        r.ticket_key.clone()
    } else {
        r.run_id.clone()
    }
}

fn runs<'a>(s: Option<&'a Status>, repo: Option<&str>, now: i64) -> Vec<&'a RunLine> {
    let Some(s) = s.filter(|s| !stale(s, now)) else {
        return Vec::new();
    };
    s.runs
        .iter()
        .filter(|r| repo.is_none_or(|want| r.repo.is_empty() || r.repo.eq_ignore_ascii_case(want)))
        .collect()
}

fn machine_name(s: Option<&Status>) -> String {
    s.map(|s| s.machine.clone())
        .filter(|m| !m.is_empty())
        .unwrap_or_else(|| "this machine".into())
}

fn task_words(r: &RunLine) -> String {
    match (r.task.is_empty(), r.total_tasks) {
        (true, _) => String::new(),
        (false, 0) => format!("plan task {}", r.task),
        (false, n) => format!("plan task {} of {n}", r.task),
    }
}

fn change(
    at: &str,
    event: &'static str,
    machine: &str,
    r: Option<&RunLine>,
    line: String,
) -> Change {
    let r = r.cloned().unwrap_or_default();
    Change {
        at: at.to_string(),
        event,
        machine: machine.to_string(),
        ticket: r.ticket_key,
        run_id: r.run_id,
        repo: r.repo,
        round: r.round,
        task: r.task,
        line,
    }
}

/// What changed from `prev` to `cur`. With no `prev` (the first look),
/// only the runs going now are told, not the machine's state.
pub fn changes(
    prev: Option<Option<&Status>>,
    cur: Option<&Status>,
    repo: Option<&str>,
    now: i64,
) -> Vec<Change> {
    let at = chrono::DateTime::from_timestamp(now, 0)
        .unwrap_or_default()
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let machine = machine_name(cur.or(prev.flatten()));
    let mut out = Vec::new();
    let now_runs = runs(cur, repo, now);
    let Some(prev) = prev else {
        for r in now_runs {
            let t = task_words(r);
            let line = if t.is_empty() {
                format!("{} is running on {machine}.", r.ticket_key)
            } else {
                format!("{} is running on {machine}: {t}.", r.ticket_key)
            };
            out.push(change(&at, "running", &machine, Some(r), line));
        }
        return out;
    };
    let before = runs(prev, repo, now);
    for r in &now_runs {
        match before
            .iter()
            .find(|b| key(b) == key(r) && b.round == r.round)
        {
            None => out.push(change(
                &at,
                "started",
                &machine,
                Some(r),
                format!("{} started on {machine}.", r.ticket_key),
            )),
            Some(b) if b.task != r.task && !r.task.is_empty() => out.push(change(
                &at,
                "task",
                &machine,
                Some(r),
                format!("{} on {machine}: {}.", r.ticket_key, task_words(r)),
            )),
            Some(_) => {}
        }
    }
    for b in &before {
        if !now_runs
            .iter()
            .any(|r| key(r) == key(b) && r.round == b.round)
        {
            out.push(change(
                &at,
                "ended",
                &machine,
                Some(b),
                format!(
                    "{} is no longer running on {machine}. Its run page in CoderHelm says what happens next.",
                    b.ticket_key
                ),
            ));
        }
    }
    let (was, is) = (machine_state(prev, now), machine_state(cur, now));
    if was != is {
        let line = match is {
            "ready" => format!("{machine} is ready for CoderHelm runs again."),
            "paused" => format!("CoderHelm runs are paused on {machine}."),
            "offline" => format!("{machine} can't reach CoderHelm right now."),
            "not_ready" => format!("{machine} isn't ready for CoderHelm runs. Run: coderhelm fix"),
            _ => format!("The CoderHelm runner isn't running on {machine}."),
        };
        out.push(change(&at, is, &machine, None, line));
    }
    out
}

fn arg_value(args: &[String], name: &str) -> Option<String> {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1))
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

/// `coderhelm status --json [--follow] [--repo owner/name]`.
pub fn run(args: &[String]) -> i32 {
    let repo = arg_value(args, "--repo");
    let repo = repo.as_deref();
    let now = || chrono::Utc::now().timestamp();
    let mut out = std::io::stdout();
    if !args.iter().any(|a| a == "--follow") {
        let s = read_status();
        let snapshot = serde_json::json!({
            "state": machine_state(s.as_ref(), now()),
            "machine": machine_name(s.as_ref()),
            "runs": runs(s.as_ref(), repo, now()),
        });
        return match writeln!(out, "{snapshot}") {
            Ok(()) => 0,
            Err(_) => 1,
        };
    }
    let mut prev: Option<Option<Status>> = None;
    loop {
        let cur = read_status();
        for c in changes(prev.as_ref().map(Option::as_ref), cur.as_ref(), repo, now()) {
            let Ok(line) = serde_json::to_string(&c) else {
                continue;
            };
            // The reader went away: stop quietly.
            if writeln!(out, "{line}").and_then(|_| out.flush()).is_err() {
                return 0;
            }
        }
        prev = Some(cur);
        std::thread::sleep(EVERY);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_800_000_000;

    fn at(secs_ago: i64) -> String {
        chrono::DateTime::from_timestamp(NOW - secs_ago, 0)
            .unwrap()
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
    }

    fn run(ticket: &str, repo: &str, task: &str) -> RunLine {
        RunLine {
            ticket_key: ticket.into(),
            task: task.into(),
            minutes: 3,
            total_tasks: 5,
            run_id: format!("run-{ticket}"),
            repo: repo.into(),
            round: 1,
        }
    }

    fn status(runs: Vec<RunLine>) -> Status {
        Status {
            at: at(5),
            machine: "Dana's MacBook".into(),
            team: "acme".into(),
            connected: true,
            runs,
            ..Default::default()
        }
    }

    #[test]
    fn the_first_look_tells_only_what_runs_now() {
        let s = status(vec![run("ACME-412", "acme/web", "2")]);
        let c = changes(None, Some(&s), None, NOW);
        assert_eq!(c.len(), 1);
        assert_eq!(c[0].event, "running");
        assert_eq!(
            c[0].line,
            "ACME-412 is running on Dana's MacBook: plan task 2 of 5."
        );
        assert!(changes(None, Some(&status(vec![])), None, NOW).is_empty());
    }

    #[test]
    fn a_start_a_task_and_an_end_are_one_line_each() {
        let empty = status(vec![]);
        let one = status(vec![run("ACME-412", "acme/web", "")]);
        let c = changes(Some(Some(&empty)), Some(&one), None, NOW);
        assert_eq!(c[0].event, "started");
        assert_eq!(c[0].line, "ACME-412 started on Dana's MacBook.");
        let moved = status(vec![run("ACME-412", "acme/web", "3")]);
        let c = changes(Some(Some(&one)), Some(&moved), None, NOW);
        assert_eq!((c.len(), c[0].event), (1, "task"));
        assert_eq!(c[0].line, "ACME-412 on Dana's MacBook: plan task 3 of 5.");
        // Nothing changed: nothing is printed.
        assert!(changes(Some(Some(&moved)), Some(&moved), None, NOW).is_empty());
        let c = changes(Some(Some(&moved)), Some(&empty), None, NOW);
        assert_eq!(c[0].event, "ended");
        assert!(c[0]
            .line
            .starts_with("ACME-412 is no longer running on Dana's MacBook."));
    }

    #[test]
    fn a_new_round_of_the_same_run_is_a_new_start() {
        let one = status(vec![run("ACME-412", "acme/web", "")]);
        let mut next = run("ACME-412", "acme/web", "");
        next.round = 2;
        let two = status(vec![next]);
        let events: Vec<_> = changes(Some(Some(&one)), Some(&two), None, NOW)
            .iter()
            .map(|c| c.event)
            .collect();
        assert_eq!(events, vec!["started", "ended"]);
    }

    #[test]
    fn only_the_repository_asked_for() {
        let empty = status(vec![]);
        let both = status(vec![
            run("ACME-412", "acme/web", ""),
            run("ACME-500", "acme/api", ""),
        ]);
        let c = changes(Some(Some(&empty)), Some(&both), Some("acme/web"), NOW);
        assert_eq!(c.len(), 1);
        assert_eq!(c[0].ticket, "ACME-412");
        let c = changes(Some(Some(&empty)), Some(&both), Some("ACME/Web"), NOW);
        assert_eq!(c.len(), 1);
    }

    #[test]
    fn the_machine_going_paused_offline_or_stale_is_told() {
        let ready = status(vec![]);
        let mut paused = status(vec![]);
        paused.paused = true;
        let c = changes(Some(Some(&ready)), Some(&paused), None, NOW);
        assert_eq!(
            (c[0].event, c[0].line.as_str()),
            ("paused", "CoderHelm runs are paused on Dana's MacBook.")
        );
        let mut offline = status(vec![]);
        offline.connected = false;
        assert_eq!(
            changes(Some(Some(&ready)), Some(&offline), None, NOW)[0].event,
            "offline"
        );
        let mut old = status(vec![run("ACME-412", "acme/web", "")]);
        old.at = at(STALE_SECS + 60);
        let live = status(vec![run("ACME-412", "acme/web", "")]);
        let events: Vec<_> = changes(Some(Some(&live)), Some(&old), None, NOW)
            .iter()
            .map(|c| c.event)
            .collect();
        assert_eq!(events, vec!["ended", "not_running"]);
        assert_eq!(machine_state(None, NOW), "not_running");
    }

    #[test]
    fn each_change_is_one_json_line_ending_with_its_line() {
        let one = status(vec![run("ACME-412", "acme/web", "")]);
        let c = &changes(Some(Some(&status(vec![]))), Some(&one), None, NOW)[0];
        let json = serde_json::to_string(c).unwrap();
        assert!(!json.contains('\n'));
        assert!(
            json.ends_with(r#","line":"ACME-412 started on Dana's MacBook."}"#),
            "{json}"
        );
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["run_id"], "run-ACME-412");
        assert_eq!(v["repo"], "acme/web");
        assert_eq!(v["round"], 1);
    }

    #[test]
    fn an_older_status_file_without_run_ids_still_reads() {
        let old: Status = serde_json::from_str(
            r#"{"at":"2026-12-15T10:00:00Z","machine":"m","team":"t","readiness":[],"repos":[],"paused":false,"team_paused":false,"runs":[{"ticket_key":"ACME-1","task":"","minutes":1,"total_tasks":0}],"connected":true}"#,
        )
        .unwrap();
        assert_eq!(old.runs[0].run_id, "");
        assert_eq!(key(&old.runs[0]), "ACME-1");
    }
}
