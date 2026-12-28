//! One run for scripts, and the screen as lines: `coderhelm show`,
//! `coderhelm wait` and `coderhelm watch --json`. Data goes to stdout,
//! words to stderr, and every JSON object carries its version; fields are
//! only ever added.

use std::io::Write as _;
use std::time::{Duration, Instant};

use crate::home;
use crate::runs::{self, Group, Row};
use crate::steer_cli::{named, remote_of, split, Remote};
use crate::style::{self, Tone};

/// `coderhelm wait` ran out of time (the code `timeout` uses).
const OUT_OF_TIME: i32 = 124;

/// The run now: this machine's word on it and the server's, when it answers.
fn again(id: &str, remote: Option<&Remote>, server: &str) -> Option<Row> {
    let asked = remote.and_then(|r| r.runs_of(&[id.to_string()]).ok());
    let known = match &asked {
        Some(rows) => runs::learn(rows, false),
        None => runs::known(),
    };
    runs::rows_with(&known)
        .into_iter()
        .find(|r| r.run_id == id)
        .or_else(|| {
            let rows = asked?;
            let x = rows.iter().find(|x| x.run_id == id)?;
            Some(runs::elsewhere(x, server, chrono::Utc::now().timestamp()))
        })
}

/// One run as JSON: what `coderhelm runs --json` says of it, whether it
/// waits for the person, and its question.
fn json(r: &Row) -> serde_json::Value {
    let mut v = serde_json::to_value(r).unwrap_or_default();
    v["version"] = 1.into();
    v["needs_you"] = (r.group == Group::NeedsYou).into();
    v["working"] = (r.group == Group::Working).into();
    // Tokens here come from the person's own Claude plan.
    v["tokens_from"] = if r.tokens > 0 { "your_plan" } else { "" }.into();
    v
}

/// One run in lines, each with its word in front.
fn lines(r: &Row, files: Option<&str>) -> Vec<String> {
    let mut v = vec![format!("{}  {}", r.ticket, r.title)];
    let mut fact = |name: &str, what: &str| {
        if !what.is_empty() {
            v.push(format!("{:<9}{what}", format!("{name}:")));
        }
    };
    fact("state", &r.said.words);
    fact(
        if r.group == Group::NeedsYou {
            "asks"
        } else {
            "doing"
        },
        &r.action,
    );
    fact("where", &runs::place_words(&r.place));
    fact("repo", &r.repo);
    if r.tokens > 0 {
        fact(
            "used",
            &format!("{} on your Claude plan", runs::tokens_words(r.tokens)),
        );
    }
    fact("pull", &r.pr_url);
    fact("page", &r.link);
    if !r.kept.is_empty() {
        fact("kept", &runs::kept_words(&r.kept));
    }
    if !r.plan.is_empty() {
        fact("plan", &r.progress);
        for t in &r.plan {
            let mark = if t.done { "done" } else { "to do" };
            v.push(format!("  {mark:<7}{}", t.title));
        }
    }
    if let Some(f) = files {
        v.push("changed files:".into());
        v.extend(f.lines().map(|l| format!("  {}", l)));
    }
    v.iter().map(|l| style::clean(l)).collect()
}

/// git's counts as "src/cart.ts +4 -2", one file a line.
fn file_lines(numstat: &str) -> String {
    numstat
        .lines()
        .filter_map(|l| {
            let mut f = l.splitn(3, '\t');
            let (add, del, path) = (f.next()?, f.next()?, f.next()?);
            // A picture or another file without lines has no counts.
            Some(if add == "-" {
                path.to_string()
            } else {
                format!("{path} +{add} -{del}")
            })
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// `coderhelm show <run> [--json]`.
pub fn cmd_show(args: &[String]) -> i32 {
    let (key, as_json) = split(args);
    let row = match named(key, "coderhelm show FERN-12") {
        Ok(r) => r,
        Err(c) => return c,
    };
    let cfg = home::Config::load();
    let row = again(&row.run_id, remote_of(&cfg).as_ref(), &cfg.server()).unwrap_or(row);
    let files = crate::steer_cli::changed_files(&row.run_id)
        .ok()
        .map(|f| file_lines(&f));
    if as_json {
        let mut v = json(&row);
        v["changes"] = files
            .as_deref()
            .map(|f| f.lines().map(str::to_string).collect::<Vec<_>>())
            .into();
        println!("{v}");
    } else {
        for l in lines(&row, files.as_deref()) {
            println!("{l}");
        }
    }
    0
}

/// "30m", "90s", "2h", or seconds alone.
fn span(s: &str) -> Option<Duration> {
    let (n, unit) = match s.char_indices().last()? {
        (i, 's') => (&s[..i], 1),
        (i, 'm') => (&s[..i], 60),
        (i, 'h') => (&s[..i], 3600),
        _ => (s, 1),
    };
    n.parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(unit))
        .map(Duration::from_secs)
}

/// The exit code once the wait is over: 0 when what was waited for is
/// here, 1 when the run ended without it.
fn over(r: &Row, for_needs: bool) -> Option<i32> {
    let ended =
        r.group == Group::Recent && !matches!(r.status.as_str(), "running" | "pending" | "queued");
    match r.group {
        Group::NeedsYou | Group::WithYou if for_needs => Some(0),
        _ if ended && for_needs => Some(1),
        _ if ended => {
            let good = !matches!(r.said.tone, Tone::Bad)
                && !matches!(r.status.as_str(), "cancelled" | "closed" | "failed");
            Some(i32::from(!good))
        }
        _ => None,
    }
}

/// `coderhelm wait <run> [--for done|needs-me] [--timeout 30m] [--json]`:
/// comes back when the run ended, or when it needs the person.
pub fn cmd_wait(args: &[String]) -> i32 {
    let mut rest = Vec::new();
    let (mut for_needs, mut most) = (false, None);
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "--for" => match it.next().map(String::as_str) {
                Some("done") => for_needs = false,
                Some("needs-me") => for_needs = true,
                _ => {
                    eprintln!("--for done or --for needs-me");
                    return 2;
                }
            },
            "--timeout" => match it.next().and_then(|s| span(s)) {
                Some(d) => most = Some(d),
                None => {
                    eprintln!("--timeout 90s, 30m or 2h");
                    return 2;
                }
            },
            _ => rest.push(a.clone()),
        }
    }
    let (key, as_json) = split(&rest);
    let mut row = match named(key, "coderhelm wait FERN-12") {
        Ok(r) => r,
        Err(c) => return c,
    };
    let cfg = home::Config::load();
    let (server, remote) = (cfg.server(), remote_of(&cfg));
    let from = Instant::now();
    let mut asked: Option<Instant> = None;
    let mut told = String::new();
    loop {
        // This machine's files every two seconds, the server every ten.
        let ask = asked.is_none_or(|t| t.elapsed() >= Duration::from_secs(10));
        if ask {
            asked = Some(Instant::now());
        }
        if let Some(r) = again(&row.run_id, remote.as_ref().filter(|_| ask), &server) {
            row = r;
        }
        let code = match over(&row, for_needs) {
            Some(c) => c,
            None if most.is_some_and(|m| from.elapsed() >= m) => OUT_OF_TIME,
            None => {
                // It can't end while it waits for an answer: say so once.
                if row.group == Group::NeedsYou && told != row.said.words {
                    told.clone_from(&row.said.words);
                    eprintln!("{} waits for you: {told}", row.ticket);
                }
                std::thread::sleep(Duration::from_secs(2));
                continue;
            }
        };
        if as_json {
            let mut v = json(&row);
            v["timed_out"] = (code == OUT_OF_TIME).into();
            println!("{v}");
        } else if code == OUT_OF_TIME {
            eprintln!("{} still: {}", row.ticket, row.said.words);
        } else {
            println!("{}: {}", row.ticket, row.said.words);
        }
        return code;
    }
}

/// What changes in a run's JSON by itself, without anything new.
fn steady(r: &Row) -> serde_json::Value {
    let mut v = json(r);
    for k in ["seconds", "minutes", "tokens"] {
        v[k] = 0.into();
    }
    v
}

/// `coderhelm watch --json`: one object per line, each time a run changes.
pub fn cmd_watch_json() -> i32 {
    let mut last: std::collections::HashMap<String, serde_json::Value> = Default::default();
    loop {
        let mut out = std::io::stdout();
        for r in runs::current_rows() {
            let now = steady(&r);
            if last.get(&r.run_id) == Some(&now) {
                continue;
            }
            last.insert(r.run_id.clone(), now);
            let mut v = json(&r);
            v["at"] = runs::now().into();
            if writeln!(out, "{v}").is_err() {
                return 0;
            }
        }
        if out.flush().is_err() {
            return 0;
        }
        std::thread::sleep(Duration::from_secs(2));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runs::tests::{entry, status, NOW};

    fn row(state: &str) -> Row {
        runs::rows(
            &[entry("r1", "FERN-12", state)],
            Some(&status(vec![])),
            &runs::Known::new(),
            "https://api.coderhelm.com",
            NOW,
        )
        .remove(0)
    }

    #[test]
    fn a_wait_ends_with_what_it_waited_for() {
        let mut r = row("interrupted");
        r.group = Group::NeedsYou;
        assert_eq!((over(&r, true), over(&r, false)), (Some(0), None));
        r.group = Group::Working;
        assert_eq!((over(&r, true), over(&r, false)), (None, None));
        // Its round here ended and the run goes on: not the end.
        r.group = Group::Recent;
        r.status = "running".into();
        assert_eq!(over(&r, false), None);
        r.status = "merged".into();
        r.said.tone = Tone::Good;
        assert_eq!((over(&r, true), over(&r, false)), (Some(1), Some(0)));
        for s in ["cancelled", "failed"] {
            r.status = s.into();
            assert_eq!(over(&r, false), Some(1));
        }
    }

    #[test]
    fn times_are_read_as_people_write_them() {
        let s = |t| span(t).map(|d| d.as_secs());
        assert_eq!(
            (s("90s"), s("30m"), s("2h"), s("45")),
            (Some(90), Some(1800), Some(7200), Some(45))
        );
        assert_eq!((s("soon"), s("")), (None, None));
    }

    #[test]
    fn one_run_reads_in_order_and_as_json() {
        let mut r = row("done");
        r.title = "Let shoppers save a cart\x1b[2J".into();
        r.tokens = 41_000;
        let t = lines(&r, Some(&file_lines("4\t2\tsrc/cart.ts\n-\t-\tlogo.png"))).join("\n");
        assert!(
            t.starts_with("FERN-12  Let shoppers save a cart") && !t.contains('\x1b'),
            "{t}"
        );
        assert!(
            t.contains("state:") && t.contains("where:   on this machine"),
            "{t}"
        );
        assert!(t.contains("41k tokens on your Claude plan"), "{t}");
        assert!(t.contains("src/cart.ts +4 -2\n  logo.png"), "{t}");
        let v = json(&r);
        assert_eq!(
            (&v["version"], &v["ticket"], &v["tokens_from"]),
            (&1.into(), &"FERN-12".into(), &"your_plan".into())
        );
    }
}
