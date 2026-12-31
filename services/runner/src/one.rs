//! One run for scripts, and the screen as lines: `coderhelm show`,
//! `coderhelm answer`, `coderhelm wait` and `coderhelm watch --json`. Data goes to stdout,
//! words to stderr, and every JSON object carries its version; fields are
//! only ever added.

use std::io::{IsTerminal as _, Read as _, Write as _};
use std::time::{Duration, Instant};

use runner_api::steer::{AnswerPost, GivenAnswer, RunQuestion, RunRow};

use crate::form;
use crate::home;
use crate::runs::{self, Group, Row};
use crate::steer_cli::{all_named, anywhere, remote_of, split, Remote};
use crate::style::{self, Tone};

/// `coderhelm wait` ran out of time (the code `timeout` uses).
const OUT_OF_TIME: i32 = 124;

/// The run now: this machine's word on it and the server's, when it answers.
fn again(id: &str, remote: Option<&Remote>, server: &str) -> Option<Row> {
    let asked = remote.and_then(|r| r.runs_of(&[id.to_string()]).ok());
    row_from(id, asked, server)
}

/// The run's row, with what the server answered just now (`asked`).
fn row_from(id: &str, asked: Option<Vec<RunRow>>, server: &str) -> Option<Row> {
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
/// waits for the person, and its questions.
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
    if !r.questions.is_empty() {
        v.extend(question_lines(&r.questions));
        v.push(format!(
            "answer with: coderhelm answer {}{}",
            r.run_id,
            if r.questions.len() == 1 {
                " \"...\""
            } else {
                ""
            }
        ));
    }
    let mut fact = |name: &str, what: &str| {
        if !what.is_empty() {
            v.push(format!("{:<9}{what}", format!("{name}:")));
        }
    };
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

/// Each question with what the run said about it.
fn question_lines(all: &[RunQuestion]) -> Vec<String> {
    all.iter().flat_map(one_question).collect()
}

fn one_question(q: &RunQuestion) -> Vec<String> {
    let flat = |s: &str| s.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut v = vec![format!("question {}: {}", q.id, flat(&q.question))];
    let mut add = |name: &str, what: &str| {
        if !what.trim().is_empty() {
            v.push(format!("  {:<9}{}", format!("{name}:"), flat(what)));
        }
    };
    add("why", &q.why);
    add("changes", &q.changes);
    for s in &q.suggestions {
        add("maybe", s);
    }
    for c in &q.checked {
        add("checked", c);
    }
    v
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
    if as_json {
        crate::steer_cli::for_a_program();
    }
    let row = match anywhere(key, "coderhelm show FERN-12") {
        Ok(r) => r,
        Err(c) => return c,
    };
    let cfg = home::Config::load();
    let remote = remote_of(&cfg).ok_or_else(|| {
        cfg.not_connected("This machine isn't set up for CoderHelm. Run: coderhelm setup")
    });
    let id = std::slice::from_ref(&row.run_id);
    let asked = remote.as_ref().map_err(String::clone);
    let asked = asked.and_then(|r| r.runs_of(id));
    let said = asked.as_ref().ok();
    let said = said.and_then(|a| a.iter().find(|x| x.run_id == row.run_id));
    let said = said.cloned();
    let mut trouble = asked.as_ref().err().cloned();
    let row = row_from(&row.run_id, asked.ok(), &cfg.server()).unwrap_or(row);
    let files = match as_json {
        true => crate::steer_cli::changed_files_lately(&row.run_id),
        false => crate::steer_cli::changed_files(&row.run_id).ok(),
    };
    let files = files.map(|f| file_lines(&f));
    if as_json {
        let mut v = json(&row);
        // Once it didn't answer, it isn't waited for a second time.
        let view = match remote.ok().filter(|_| trouble.is_none()) {
            Some(r) => r.view(&row.run_id).unwrap_or_else(|why| {
                trouble = Some(why);
                None
            }),
            None => None,
        };
        crate::now::add_to(&mut v, &row, said.as_ref(), view);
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
    if let Some(why) = &trouble {
        eprintln!("{why}");
    }
    // This machine knows its own run without CoderHelm.
    i32::from(as_json && trouble.is_some() && !crate::now::is_here(&row))
}

const HOW_TO_ANSWER: &str = "coderhelm answer <run> \"your answer\", or with --json and \
     {\"answers\":[{\"question_id\":\"q1\",\"answer\":\"...\"}]} on standard input";

/// What a script sends: the run page's own shape.
fn posted(text: &str) -> Result<AnswerPost, String> {
    serde_json::from_str(text)
        .map_err(|e| format!("The answers couldn't be read ({e}). Use {HOW_TO_ANSWER}."))
}

/// One text for the run's one question.
fn for_the_one(questions: &[RunQuestion], text: &str) -> Result<AnswerPost, String> {
    match questions {
        [q] => Ok(AnswerPost {
            answers: vec![GivenAnswer {
                question_id: q.id.clone(),
                answer: text.to_string(),
            }],
        }),
        many => Err(format!(
            "It asks {} questions, so one answer doesn't say which. Leave the answer out to be \
             asked each one, or use --json.",
            many.len()
        )),
    }
}

const OPEN: &str = "no answer";

/// Asks each question on the terminal; Enter alone leaves one open. `None`
/// when the person leaves: then nothing goes out.
fn asked_here(
    keys: &mut dyn form::Keys,
    out: &mut dyn std::io::Write,
    look: form::Look,
    questions: &[RunQuestion],
) -> Option<AnswerPost> {
    let mut answers = Vec::new();
    for q in questions {
        for l in one_question(q) {
            let _ = writeln!(out, "{}", style::clean(&l));
        }
        let mut ui = form::Ui::new(&mut *keys, &mut *out, look);
        let said = ui.text("Your answer", "", OPEN, &|t| Ok(t.to_string()));
        let answer = said.ok()?;
        // The lines after the first of a paste answer no other question.
        keys.drain();
        if answer != OPEN {
            answers.push(GivenAnswer {
                question_id: q.id.clone(),
                answer,
            });
        }
    }
    // Not every terminal marks a paste, and then a line break in one ends an
    // answer: a look before it goes out.
    if !answers.is_empty() {
        let mut ui = form::Ui::new(keys, out, look);
        for a in &answers {
            ui.note(&format!("{}: {}", a.question_id, a.answer));
        }
        let (ask, send) = match answers.len() {
            1 => ("Send this answer?", "Send it"),
            _ => ("Send these answers?", "Send them"),
        };
        let opts = [form::Opt::new(send), form::Opt::new("Send nothing")];
        if ui.select(ask, "", &opts, 0).ok()? != 0 {
            return None;
        }
    }
    Some(AnswerPost { answers })
}

/// What was typed after `answer`: the run, the answer's words when there
/// are any, and `--json`. A word that looks like an option is one, unless
/// it comes after `--`: it must never go out as the answer.
fn typed(args: &[String]) -> Result<(Option<&String>, Option<String>, bool), String> {
    let (mut as_json, mut key, mut words, mut all) = (false, None, Vec::new(), false);
    for a in args {
        let option = (a.strip_prefix('-'))
            .is_some_and(|o| o.starts_with(|c: char| c == '-' || c.is_alphabetic()));
        match a.as_str() {
            _ if all => words.push(a.as_str()),
            "--" => all = true,
            "--json" => as_json = true,
            w if option && !w.contains(char::is_whitespace) => {
                return Err(format!(
                    "There is no option {w} here. To send it as words: coderhelm answer <run> -- \"{w}\""
                ));
            }
            _ if key.is_none() => key = Some(a),
            w => words.push(w),
        }
    }
    Ok((key, (!words.is_empty()).then(|| words.join(" ")), as_json))
}

/// The run of `key` that asks something. Several of one ticket's runs may:
/// then the person says which.
fn that_asks(key: &str) -> Result<Row, (String, i32)> {
    let mut rows = all_named(key)?;
    rows.sort_by(|a, b| b.run_id.cmp(&a.run_id));
    let asks: Vec<&Row> = rows.iter().filter(|r| !r.questions.is_empty()).collect();
    match asks[..] {
        [one] => Ok(one.clone()),
        [] => Ok(rows.remove(0)),
        _ => {
            let each = asks.iter().map(|r| format!("\n  {}  {}", r.run_id, r.repo));
            let why = format!(
                "{key} has {} runs that ask something. Name one:",
                asks.len()
            );
            Err((why + &each.collect::<String>(), 2))
        }
    }
}

/// `coderhelm answer <run> ["..."] [--json]`: answers what a run asked, as
/// this machine's person, and the work goes on in a new run.
pub fn cmd_answer(args: &[String]) -> i32 {
    answered(args).unwrap_or_else(|(why, code)| {
        // It may hold a name or a title: anybody's text.
        for l in why.lines() {
            eprintln!("{}", style::clean(l));
        }
        code
    })
}

fn answered(args: &[String]) -> Result<i32, (String, i32)> {
    let (key, text, as_json) = typed(args).map_err(|e| (e, 2))?;
    let Some(key) = key.map(|k| k.trim()) else {
        let why = "Which run? coderhelm answer FERN-12 \"...\" (coderhelm runs lists them)";
        return Err((why.into(), 2));
    };
    if text.as_ref().is_some_and(|t| t.trim().is_empty()) {
        return Err(("Write an answer.".into(), 2));
    }
    if text.is_none() && std::io::stdin().is_terminal() == as_json {
        // Nothing to read the answers from.
        return Err((format!("Use {HOW_TO_ANSWER}."), 2));
    }
    let mut sent = None;
    if text.is_none() && as_json {
        let mut s = String::new();
        let read = std::io::stdin().read_to_string(&mut s);
        let read = read.map_err(|e| e.to_string());
        sent = Some(read.and_then(|_| posted(&s)).map_err(|e| (e, 2))?);
    }
    let row = that_asks(key)?;
    let post = match (sent, &text) {
        (Some(p), _) => p,
        _ if row.questions.is_empty() => {
            let more = match row.link.is_empty() {
                true => String::new(),
                false => format!(" Its page says more: {}", row.link),
            };
            let why = format!(
                "{}: it has no question to answer from here now.{more}",
                row.ticket
            );
            return Err((why, 5));
        }
        (_, Some(t)) => {
            for_the_one(&row.questions, t).map_err(|e| (format!("{}: {e}", row.ticket), 5))?
        }
        _ => {
            let left = || ("Nothing was sent.".to_string(), 1);
            let mut tty = form::Tty::open().ok_or_else(left)?;
            let look = form::Look::detect(false, tty.width());
            let mut out = std::io::stdout();
            let said = asked_here(&mut tty, &mut out, look, &row.questions);
            // Nothing that is left reaches the shell as a command.
            form::Keys::drain(&mut tty);
            said.filter(|p| !p.answers.is_empty()).ok_or_else(left)?
        }
    };
    let cfg = home::Config::load();
    let remote = remote_of(&cfg).ok_or_else(|| ("Run: coderhelm setup".to_string(), 1))?;
    let done = remote
        .answer_questions(&row.run_id, &post)
        .map_err(|(e, code)| (format!("{}: {e}", row.ticket), code))?;
    if as_json {
        println!(
            "{}",
            serde_json::json!({"version": 1, "status": done.status, "run_id": done.run_id})
        );
    } else {
        println!(
            "Answered. {} goes on in a new run, which shows in a moment: coderhelm runs",
            row.ticket
        );
    }
    Ok(0)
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
    let mut row = match anywhere(key, "coderhelm wait FERN-12") {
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

    fn two() -> Vec<RunQuestion> {
        let q = |id: &str| RunQuestion {
            id: id.into(),
            question: "Which stores?".into(),
            ..Default::default()
        };
        vec![q("q1"), q("q2")]
    }

    /// What reaches the terminal at once, a paste of several lines too.
    struct Bursts(Vec<Vec<String>>);

    impl form::Keys for Bursts {
        fn key(&mut self) -> std::io::Result<form::Key> {
            Ok(form::Key::Quit)
        }
        fn line(&mut self) -> std::io::Result<Option<String>> {
            self.0.retain(|b| !b.is_empty());
            Ok(self.0.first_mut().map(|b| b.remove(0)))
        }
        fn drain(&mut self) {
            // The burst that was begun: the next one isn't typed yet.
            if !self.0.is_empty() {
                self.0.remove(0);
            }
        }
    }

    fn typed_in(bursts: &[&str]) -> Option<Vec<(String, String)>> {
        typed_to(&two(), bursts)
    }

    fn typed_to(asked: &[RunQuestion], bursts: &[&str]) -> Option<Vec<(String, String)>> {
        let lines = |b: &&str| b.split('\n').map(str::to_string).collect();
        let mut keys = Bursts(bursts.iter().map(lines).collect());
        let mut out = Vec::new();
        let look = form::Look::detect(true, None);
        let post = asked_here(&mut keys, &mut out, look, asked)?;
        let given = post.answers.into_iter();
        Some(given.map(|a| (a.question_id, a.answer)).collect())
    }

    #[test]
    fn typed_answers_go_out_only_once_the_person_says_so() {
        let q2 = || vec![("q2".to_string(), "Every store".to_string())];
        assert_eq!(typed_in(&["", "Every store", "1"]), Some(q2()));
        // A paste answers one question with its first line, and the look
        // shows that: its other lines neither answer nor agree.
        let one = &two()[..1];
        assert_eq!(typed_to(one, &["Online\n1"]), None);
        assert_eq!(typed_to(one, &["Online\nnot the outlet", "2"]), None);
        assert_eq!(typed_in(&["Online\nin store", "", "2"]), None);
        assert_eq!(
            typed_to(one, &["Online", "1"]),
            Some(vec![("q1".into(), "Online".into())])
        );
        assert_eq!(typed_in(&["Online", "and in store", "2"]), None);
        // Left halfway, and nothing answered.
        assert_eq!(typed_in(&["Online"]), None);
        assert_eq!(typed_in(&["", ""]), Some(vec![]));
    }

    #[test]
    fn an_option_is_never_the_answer() {
        let of = |a: &[&str]| {
            let args: Vec<String> = a.iter().map(|x| x.to_string()).collect();
            typed(&args).map(|(k, t, j)| (k.cloned().unwrap_or_default(), t, j))
        };
        for bad in ["--help", "-h", "--jsno", "-help", "-json"] {
            assert!(of(&["FERN-1", bad]).is_err(), "{bad}");
        }
        for words in ["-1", "- only online", "--json is fine"] {
            let got = of(&["FERN-1", words]).unwrap();
            assert_eq!(got, ("FERN-1".into(), Some(words.into()), false));
        }
        let got = of(&["FERN-1", "--json", "--", "--help"]).unwrap();
        assert_eq!(got, ("FERN-1".into(), Some("--help".into()), true));
    }
}
