//! What Claude does in a run, step by step, as its own screen shows it:
//! what it says, each tool as one line with what came back, its steps to
//! do. Read from the raw stream this machine keeps for the run
//! (`runlog::raw`) while it grows, or later to look at it again.
//!
//! - Every text passes the scrubber again once it is whole text: the
//!   stream was scrubbed as JSON lines.
//! - Claude's hidden thinking, the prompt and raw JSON are never shown.
//! - Nothing here is sent anywhere.

use std::collections::HashMap;
use std::io::{BufRead, Read, Seek, SeekFrom};
use std::rc::Rc;

use serde_json::Value;

use crate::runlog;

/// The most of one result that is kept, in lines.
const OUT_LINES: usize = 400;
const LINE_CHARS: usize = 600;
/// The most of a helper's steps that are kept.
const KIDS: usize = 300;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum State {
    #[default]
    Running,
    Done,
    Failed,
    /// Its round ended before it answered.
    Stopped,
    /// It ran elsewhere, and how it went isn't told.
    Told,
}

/// A line under a step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Under {
    Text(String),
    Added(String),
    Removed(String),
    /// One of its steps to do: done, being done, or neither.
    Todo(String, State, bool),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum What {
    /// Claude's own words.
    Said(String),
    Tool {
        /// "Read", "Edit", "Run"...
        verb: String,
        /// The path, the command, the search.
        on: String,
        state: State,
        /// In a few words, what came back ("120 lines").
        short: String,
        lines: Vec<Under>,
        /// The end of `lines` matters most (a command's output).
        tail: bool,
        /// Lines left out of `lines`.
        cut: usize,
        /// The command itself, where `on` is Claude's own words for it: shown
        /// once the step is open.
        full: String,
    },
    /// Something about the run itself.
    Note(State, String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Item {
    pub id: String,
    /// When, as the server writes a time; empty in an older run's stream.
    pub at: String,
    /// Which start of Claude Code it belongs to, from 1.
    pub start: usize,
    /// Where the line it was read from starts in the run's stream, and which
    /// of that line's items it is: the same however much of it is read.
    pub place: (u64, usize),
    pub what: What,
}

/// Everything read of one run's stream.
#[derive(Debug, Default)]
pub struct Work {
    pub items: Vec<Rc<Item>>,
    /// Changes whenever `items` does.
    pub version: u64,
    /// What Claude does now, in a few words, and since when.
    pub doing: String,
    pub doing_at: String,
    /// When the stream last grew, as far as it says.
    pub last_at: String,
    from: u64,
    /// Where the line that is read starts.
    line_at: u64,
    /// The first line read, when it isn't the stream's first.
    first: Option<u64>,
    starts: usize,
    cwd: String,
    tools: HashMap<String, usize>,
    /// A helper's own calls, to the item of the helper.
    helpers: HashMap<String, usize>,
    todos: Vec<(String, String, State, bool)>,
    /// Calls that add or change one of its steps to do: the subject, or
    /// the step and its new state.
    pending: HashMap<String, Value>,
    /// The calls that run tests, with the framework a command names.
    tests: HashMap<String, &'static str>,
    /// The id of Claude's newest answer.
    answer: String,
}

/// Steps of a command that are no command themselves.
pub const READS_OUTPUT: &str = "reads what a command wrote";
pub const STOPS_COMMAND: &str = "stops a command";

/// How many lines [`Work::read_end`] looks through for the copy's folder.
const FIRST_LINES: usize = 20;

fn scrub(s: &str) -> String {
    crate::secrets::scrub_text(&runner_api::scan::scrub(s))
}

/// Lines fit to keep: scrubbed, tabs as spaces, no colours, none too long.
fn lines_of(s: &str) -> Vec<String> {
    scrub(s)
        .lines()
        .map(|l| plain(l).chars().take(LINE_CHARS).collect::<String>())
        .collect()
}

/// A line without the escapes a program coloured it with.
fn plain(l: &str) -> String {
    let mut out = String::with_capacity(l.len());
    let mut c = l.chars().peekable();
    while let Some(ch) = c.next() {
        match ch {
            '\u{1b}' if c.peek() == Some(&'[') => {
                c.next();
                for e in c.by_ref() {
                    if ('@'..='~').contains(&e) {
                        break;
                    }
                }
            }
            // A progress line written over itself: only its last state.
            '\r' => out.clear(),
            '\t' => out.push_str("    "),
            ch if ch.is_control() => {}
            ch => out.push(ch),
        }
    }
    out.trim_end().to_string()
}

fn count(n: usize, one: &str) -> String {
    match n {
        1 => format!("1 {one}"),
        n => format!("{n} {one}s"),
    }
}

/// `snake_case` as words.
fn words(s: &str) -> String {
    s.replace(['_', '-'], " ").trim().to_string()
}

/// What changed between two texts, without the lines they start and end
/// with alike.
fn diff(old: &str, new: &str) -> Vec<Under> {
    let (a, b) = (lines_of(old), lines_of(new));
    let same = a.iter().zip(&b).take_while(|(x, y)| x == y).count();
    let most = a.len().min(b.len()) - same;
    let end = a
        .iter()
        .rev()
        .zip(b.iter().rev())
        .take(most)
        .take_while(|(x, y)| x == y)
        .count();
    let gone = a[same..a.len() - end].iter().cloned().map(Under::Removed);
    let come = b[same..b.len() - end].iter().cloned().map(Under::Added);
    gone.chain(come).collect()
}

fn changed(lines: &[Under]) -> String {
    let n = |f: fn(&Under) -> bool| lines.iter().filter(|l| f(l)).count();
    let (a, r) = (
        n(|l| matches!(l, Under::Added(_))),
        n(|l| matches!(l, Under::Removed(_))),
    );
    match (a, r) {
        (a, 0) => format!("+{a}"),
        (0, r) => format!("-{r}"),
        (a, r) => format!("+{a} -{r}"),
    }
}

fn result_text(c: &Value) -> String {
    match c {
        Value::String(s) => s.clone(),
        Value::Array(parts) => parts
            .iter()
            .map(|p| match p["type"].as_str() {
                Some("image") => "(a picture)",
                _ => p["text"].as_str().unwrap_or(""),
            })
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

/// A command without the change of folder in front of it.
fn past_cd(cmd: &str) -> &str {
    let t = cmd.trim_start();
    if !t.starts_with("cd ") {
        return cmd;
    }
    let end = [t.find("&& ").map(|i| i + 3), t.find("; ").map(|i| i + 2)];
    match end.into_iter().flatten().min() {
        Some(i) if !t[i..].trim().is_empty() => t[i..].trim_start(),
        _ => cmd,
    }
}

/// The most the server writes of a step in the cloud, less a character it
/// wouldn't cut in two.
const TOLD: usize = 97;

/// "a short node script" for a command whose script goes on after what is
/// told of it: its first line says nothing.
fn script(cmd: &str) -> Option<String> {
    // Where the quote opens that isn't closed, or the text for its input.
    let mut open: Option<(usize, char)> = None;
    for (i, c) in cmd.char_indices().filter(|(_, c)| matches!(c, '\'' | '"')) {
        open = match open {
            None => Some((i, c)),
            Some((_, q)) if q == c => None,
            o => o,
        };
    }
    let at = open.map(|o| o.0).or_else(|| cmd.find("<<"))?;
    let mut parts = cmd[..at].split([';', '|', '&']);
    let runs = parts.next_back()?.split_whitespace().next()?;
    ["node", "python", "python3", "bash", "sh"]
        .contains(&runs)
        .then(|| format!("a short {} script", runs.trim_end_matches('3')))
}

/// The pages a check names: the first without its scheme and query, and how
/// many more. `cut` when there can be more than is told.
fn pages(told: &str, cut: bool) -> String {
    let all: Vec<&str> = told
        .split(['"', ' ', ','])
        .filter(|u| u.starts_with("https://") || u.starts_with("http://"))
        .collect();
    let Some(first) = all.first() else {
        return "a page".into();
    };
    let first = first.split_once("://").map_or(*first, |(_, r)| r);
    let first = first.split(['?', '#']).next().unwrap_or(first);
    let first = first.trim_end_matches(['/', '…']);
    let more = match all.len() - 1 {
        0 => String::new(),
        n => format!(" +{n}"),
    };
    format!("{first}{more}{}", if cut { " …" } else { "" })
}

/// A step in CoderHelm's cloud, told as "Tool: read_file — path: src/a.ts",
/// as the same step here. None for any other note.
pub fn elsewhere(note: &str, at: &str, n: usize) -> Option<Item> {
    let told = note.strip_prefix("Tool: ")?;
    let (tool, said) = told.split_once(" — ").unwrap_or((told, ""));
    let with = said;
    // Cut by its length, or at the end of its first line inside a quote.
    let open = |q: char| with.matches(q).count() % 2 == 1;
    let cut = with.len() >= TOLD || (tool == "bash" && (open('\'') || open('"')));
    let mut with = with.trim_end_matches('…').to_string();
    if cut {
        // Its last word may be half of one.
        with.truncate(with.rfind(' ').unwrap_or(with.len()));
        with.push_str(" …");
    }
    const KEYS: [&str; 5] = ["query", "pattern", "command", "url", "host"];
    let asked = KEYS.iter().find_map(|k| {
        let first = with.strip_prefix(&format!("{k}: "));
        let after = || with.split_once(&format!(", {k}: ")).map(|(_, v)| v);
        first.or_else(|| after().filter(|_| with.starts_with("path: ")))
    });
    let path = with.strip_prefix("path: ").map(|p| {
        let end = ["start_line", "end_line"].iter().chain(&KEYS);
        end.filter_map(|k| p.find(&format!(", {k}: ")))
            .min()
            .map_or(p, |i| &p[..i])
    });
    let (path, asked) = (path.unwrap_or(""), asked.unwrap_or(""));
    let is = |verb: &str, on: String| (verb.to_string(), on, String::new());
    let (verb, on, full) = match tool {
        "read_file" | "read_file_lines" => is("Read", scrub(path)),
        "edit_file" => is("Edit", scrub(path)),
        "write_file" => is("Write", scrub(path)),
        "restore_file" => is("Put back", scrub(path)),
        "batch_write" => is("Write", "several files".into()),
        "read_tree" | "list_directory" if path.is_empty() => is("List", "the files".into()),
        "read_tree" | "list_directory" => is("List", scrub(path)),
        "get_diff" => is("Read", "what changed so far".into()),
        "run_checks" => is("Run", "the checks".into()),
        "github_history" => is("Read", "the history on GitHub".into()),
        "check_url" => is("Open", scrub(&pages(said, cut))),
        "search_code" if path.is_empty() => is("Search", scrub(asked)),
        "search_code" => is("Search", scrub(&format!("{asked} in {path}"))),
        "bash" => match crate::plain::command(asked).filter(|_| !cut) {
            Some(w) => ("Run".into(), w.does, scrub(asked)),
            None => match script(said.strip_prefix("command: ").unwrap_or(said)) {
                Some(s) => is("Run", s),
                None => is("Run", scrub(past_cd(asked))),
            },
        },
        t => {
            let (verb, on) = own_tool(t, if asked.is_empty() { path } else { asked });
            (verb, scrub(&on), String::new())
        }
    };
    Some(Item {
        id: format!("e{n} {at}"),
        at: at.to_string(),
        start: 0,
        place: (0, 0),
        what: What::Tool {
            verb,
            on,
            state: State::Told,
            short: String::new(),
            lines: Vec::new(),
            tail: false,
            cut: 0,
            full,
        },
    })
}

/// CoderHelm's own tools by what they look at, never by their names.
fn own_tool(tool: &str, arg: &str) -> (String, String) {
    let big = |s: &str| {
        let mut c = s.chars();
        c.next()
            .map(|f| f.to_uppercase().chain(c).collect::<String>())
            .unwrap_or_default()
    };
    // "pull_request" is a word for a program.
    let id = !arg.is_empty() && arg.chars().all(|c| c.is_ascii_lowercase() || c == '_');
    let arg = if id { words(arg) } else { arg.to_string() };
    let known = match tool {
        "newrelic_nrql" => "New Relic",
        "history" => {
            return (
                format!("{} history", big(arg.trim_end_matches('s')))
                    .trim()
                    .into(),
                String::new(),
            )
        }
        "ask_coderhelm" => return ("Ask CoderHelm:".into(), question(&arg)),
        "ticket_details" => "Ticket",
        "logs_search" => "Logs",
        "db_query" | "my_db_query" => "Database",
        "code_search" => "Search the code",
        "code_symbol" => "Find in the code",
        "read_file" | "search_read" => "Open",
        "get_decisions" => "Team decisions",
        "recall" => "Team memory",
        "knowledge_search" => "Team knowledge",
        "get_plan" => "The plan",
        _ => "",
    };
    if !known.is_empty() {
        return (known.into(), arg);
    }
    for (start, name) in [
        ("newrelic_", "New Relic"),
        ("map_", "App map"),
        ("aws_", "AWS"),
        ("airflow_", "Airflow"),
        ("metrics_", "Metrics"),
        ("waf_", "Firewall"),
    ] {
        if let Some(rest) = tool.strip_prefix(start) {
            let rest = words(rest);
            let on = if arg.is_empty() {
                rest
            } else {
                format!("{rest}: {arg}")
            };
            return (name.into(), on);
        }
    }
    (big(&words(tool)), arg)
}

/// A question without what only tells CoderHelm which run asks ("For FERN-1
/// (plan-1a2b): what is...").
fn question(q: &str) -> String {
    let rest = q
        .strip_prefix("For ")
        .and_then(|r| r.split_once(": "))
        .filter(|(who, _)| who.len() <= 60 && who.chars().any(|c| c.is_ascii_digit()))
        .map_or(q, |(_, r)| r);
    let mut c = rest.trim().chars();
    match c.next() {
        Some(f) => f.to_uppercase().chain(c).collect(),
        None => String::new(),
    }
}

/// A tool's answer in JSON as lines a person reads: "status: open". Any
/// other text as it is.
fn readable(text: &str) -> String {
    match serde_json::from_str::<Value>(text.trim()) {
        Ok(v @ (Value::Object(_) | Value::Array(_))) => {
            let mut out = Vec::new();
            told(&v, "", &mut out);
            out.join("\n")
        }
        _ => text.to_string(),
    }
}

fn told(v: &Value, name: &str, out: &mut Vec<String>) {
    let called = |s: &str| match name {
        "" => s.to_string(),
        n => format!("{n}: {s}"),
    };
    match v {
        Value::Null => {}
        Value::String(s) if s.trim().is_empty() => {}
        Value::String(s) => out.push(called(s.trim())),
        Value::Bool(b) => out.push(called(if *b { "yes" } else { "no" })),
        Value::Number(n) => out.push(called(&n.to_string())),
        Value::Array(a) => a.iter().for_each(|v| told(v, name, out)),
        Value::Object(o) => {
            for (k, v) in o {
                told(v, &k.replace('_', " "), out);
            }
        }
    }
}

/// CoderHelm's own tool that reports a plan task: the log has those as
/// "Task 3 done".
fn reports(name: &str) -> bool {
    name.starts_with("mcp__coderhelm__")
        && ["step", "progress", "report"]
            .iter()
            .any(|w| name.contains(w))
}

fn running(w: &What) -> bool {
    matches!(
        w,
        What::Tool {
            state: State::Running,
            ..
        }
    )
}

/// How the tests of a run went, from what they wrote: "2 failed, 41 passed".
fn tests_went(framework: &str, out: &str) -> Option<String> {
    // A long output comes with its middle left out: then a sum is wrong.
    if out.contains("truncated") {
        return None;
    }
    let framework = if framework.is_empty() {
        "vitest"
    } else {
        framework
    };
    let (passed, failed, _) = crate::stream::test_counts(framework, out)?;
    match (passed, failed) {
        (0, 0) => None,
        (p, 0) => Some(format!("{p} passed")),
        (0, f) => Some(format!("{f} failed")),
        (p, f) => Some(format!("{f} failed, {p} passed")),
    }
}

impl Work {
    /// Reads what was added to the run's stream. True when there is more
    /// to show.
    pub fn read(&mut self, run_id: &str) -> bool {
        self.read_file(&runlog::stream_path(run_id))
    }

    /// Reads only the end of the run's stream, for who shows the newest
    /// steps: at most `most` bytes, from the start of a line.
    pub fn read_end(&mut self, run_id: &str, most: u64) {
        self.end_of(&runlog::stream_path(run_id), most);
    }

    /// Reads the run's stream from the line that starts at `from` on. False
    /// when none starts there: it isn't the same stream any more.
    pub fn read_from(&mut self, run_id: &str, from: u64) -> bool {
        self.file_from(&runlog::stream_path(run_id), from)
    }

    pub(crate) fn file_from(&mut self, p: &std::path::Path, from: u64) -> bool {
        let size = std::fs::metadata(p).map_or(0, |m| m.len());
        from <= size && self.start_at(p, from) && (from == 0 || self.first == Some(from))
    }

    /// Whether what is before the first line read was left out.
    pub fn starts_late(&self) -> bool {
        self.first.is_some()
    }

    /// Where the run's stream ends now, as far as it was read.
    pub fn read_to(&self) -> u64 {
        self.from
    }

    fn end_of(&mut self, p: &std::path::Path, most: u64) {
        let size = std::fs::metadata(p).map_or(0, |m| m.len());
        self.start_at(p, size.saturating_sub(most));
    }

    /// Reads from the first line that starts at `from` or later. False when
    /// the stream can't be read there.
    fn start_at(&mut self, p: &std::path::Path, from: u64) -> bool {
        if from > 0 {
            let Ok(f) = std::fs::File::open(p) else {
                return false;
            };
            let mut f = std::io::BufReader::new(f);
            // Its first lines say where the copy is, which paths go without.
            let mut line = String::new();
            for _ in 0..FIRST_LINES {
                line.clear();
                if !f.read_line(&mut line).is_ok_and(|n| n > 0) {
                    break;
                }
                let v: Value = serde_json::from_str(&line).unwrap_or_default();
                if v["type"] == "system" && v["subtype"] == "init" {
                    self.feed(&line);
                    break;
                }
            }
            // The byte before tells whether a line starts right there.
            let mut part = Vec::new();
            if f.seek(SeekFrom::Start(from - 1)).is_err() || f.read_until(b'\n', &mut part).is_err()
            {
                return false;
            }
            self.from = from - 1 + part.len() as u64;
            self.first = Some(self.from);
        }
        self.read_file(p);
        true
    }

    fn read_file(&mut self, p: &std::path::Path) -> bool {
        let Ok(size) = std::fs::metadata(p).map(|m| m.len()) else {
            return false;
        };
        if size < self.from {
            *self = Work {
                version: self.version + 1,
                ..Default::default()
            };
        }
        if size == self.from {
            return false;
        }
        let Ok(mut f) = std::fs::File::open(p) else {
            return false;
        };
        let mut b = Vec::new();
        if f.seek(SeekFrom::Start(self.from)).is_err() || f.read_to_end(&mut b).is_err() {
            return false;
        }
        // Only whole lines: one being written stays for the next read.
        let Some(end) = b.iter().rposition(|c| *c == b'\n').map(|i| i + 1) else {
            return false;
        };
        self.line_at = self.from;
        self.from += end as u64;
        let was = (self.version, self.doing.clone());
        for l in b[..end].split_inclusive(|c| *c == b'\n') {
            self.feed(String::from_utf8_lossy(l).trim_end_matches(['\n', '\r']));
            self.line_at += l.len() as u64;
        }
        was != (self.version, self.doing.clone())
    }

    fn add(&mut self, id: String, at: &str, what: What) -> usize {
        self.version += 1;
        let place = match self.items.last() {
            Some(i) if i.place.0 == self.line_at => (self.line_at, i.place.1 + 1),
            _ => (self.line_at, 0),
        };
        self.items.push(Rc::new(Item {
            id,
            at: at.to_string(),
            start: self.starts,
            place,
            what,
        }));
        self.items.len() - 1
    }

    fn change(&mut self, i: usize, f: impl FnOnce(&mut What)) {
        if let Some(it) = self.items.get_mut(i) {
            f(&mut Rc::make_mut(it).what);
            self.version += 1;
        }
    }

    /// How many of Claude's own steps go on at once.
    pub fn at_once(&self) -> usize {
        self.tools
            .values()
            .filter(|n| self.items.get(**n).is_some_and(|i| running(&i.what)))
            .count()
    }

    /// Nothing asked for so far goes on any more: it is `to` now.
    fn settle(&mut self, to: State) {
        let on: Vec<usize> = self.tools.values().copied().collect();
        for n in on {
            if self.items.get(n).is_some_and(|i| running(&i.what)) {
                self.change(n, |w| {
                    if let What::Tool { state, .. } = w {
                        *state = to;
                    }
                });
            }
        }
    }

    fn now_does(&mut self, s: impl Into<String>, at: &str) {
        self.doing = s.into();
        self.doing_at = at.to_string();
    }

    /// A path as the run's copy names it; the person's folder as `~`.
    fn path(&self, p: &str) -> String {
        let p = scrub(p);
        if !self.cwd.is_empty() {
            if let Some(r) = p.strip_prefix(&self.cwd) {
                let r = r.trim_start_matches('/');
                return if r.is_empty() { ".".into() } else { r.into() };
            }
        }
        if p.contains("/.coderhelm/work/") {
            // The run's own copy, wherever this start of Claude stands.
            return crate::plain::short_path(&p);
        }
        let home = crate::home::user_home();
        match p.strip_prefix(&*home.to_string_lossy()) {
            Some(r) if r.starts_with('/') => format!("~{r}"),
            _ => p,
        }
    }

    /// One line of the stream.
    pub fn feed(&mut self, line: &str) {
        let Ok(v) = serde_json::from_str::<Value>(line) else {
            return;
        };
        // Claude Code says when; an older one doesn't.
        let at = [&v["timestamp"], &v["written_at"], &v["at"]]
            .iter()
            .find_map(|t| t.as_str())
            // Without a time it came after the one before it.
            .unwrap_or(&self.last_at)
            .to_string();
        self.last_at.clone_from(&at);
        let by = v["parent_tool_use_id"].as_str().unwrap_or("");
        match (
            v["type"].as_str().unwrap_or(""),
            v["subtype"].as_str().unwrap_or(""),
        ) {
            ("system", "init") => {
                self.cwd = v["cwd"].as_str().unwrap_or("").to_string();
                self.starts += 1;
                self.settle(State::Stopped);
                self.now_does("Reading the task", &at);
            }
            ("system", "api_retry") => {
                self.now_does("Waiting for Claude to answer again", &at);
            }
            ("system", "compact_boundary") => {
                let id = format!("n{}", self.items.len());
                let t = "Claude shortened what it remembers of this run".to_string();
                self.add(id, &at, What::Note(State::Done, t));
            }
            ("assistant", _) => {
                // Claude answers again only once it has every result: what
                // it asked for in the answer before is over.
                let answer = v["message"]["id"].as_str().unwrap_or("");
                if by.is_empty() && !answer.is_empty() && answer != self.answer {
                    self.settle(State::Done);
                    self.answer = answer.to_string();
                }
                for (n, b) in blocks(&v).iter().enumerate() {
                    match b["type"].as_str() {
                        Some("text") if by.is_empty() => {
                            let t = lines_of(b["text"].as_str().unwrap_or("")).join("\n");
                            if !t.trim().is_empty() {
                                let id = format!("s{}.{n}", self.items.len());
                                self.add(id, &at, What::Said(t.trim_matches('\n').to_string()));
                                self.now_does("Thinking", &at);
                            }
                        }
                        Some("thinking" | "redacted_thinking") if by.is_empty() => {
                            self.now_does("Thinking", &at)
                        }
                        Some("tool_use") => self.call(b, by, &at),
                        _ => {}
                    }
                }
            }
            ("user", _) => {
                for b in blocks(&v) {
                    if b["type"] == "tool_result" {
                        self.result(&b, &at);
                    }
                }
            }
            ("result", _) => {
                self.doing.clear();
                self.settle(State::Stopped);
                if v["is_error"].as_bool() == Some(true) {
                    let t = lines_of(v["result"].as_str().unwrap_or("")).join(" ");
                    let t = if t.trim().is_empty() {
                        "Claude Code stopped with an error".to_string()
                    } else {
                        t
                    };
                    let id = format!("n{}", self.items.len());
                    self.add(id, &at, What::Note(State::Failed, t));
                }
            }
            _ if v["kind"] == "log" => {
                let id = format!("n{}", self.items.len());
                let t = "This run's record is full: later steps aren't kept".to_string();
                self.add(id, &at, What::Note(State::Done, t));
            }
            _ => {}
        }
    }

    /// A tool Claude starts.
    fn call(&mut self, b: &Value, by: &str, at: &str) {
        let id = b["id"].as_str().unwrap_or("").to_string();
        let name = b["name"].as_str().unwrap_or("");
        let i = &b["input"];
        let s = |k: &str| i[k].as_str().unwrap_or("");
        if reports(name) {
            return;
        }
        if by.is_empty() && matches!(name, "TodoWrite" | "TaskCreate" | "TaskUpdate") {
            return self.steps(name, &id, i, at);
        }
        let file = |w: &Work| {
            let p = [s("file_path"), s("notebook_path"), s("path")];
            w.path(p.iter().find(|p| !p.is_empty()).unwrap_or(&""))
        };
        let mut lines = Vec::new();
        let mut tail = false;
        let mut full = String::new();
        let (verb, on, doing): (String, String, String) = match name {
            "Read" => ("Read".into(), file(self), format!("Reading {}", file(self))),
            "Edit" | "MultiEdit" | "NotebookEdit" => {
                lines = match i["edits"].as_array() {
                    Some(e) => e
                        .iter()
                        .flat_map(|e| {
                            let s = |k: &str| e[k].as_str().unwrap_or("");
                            diff(s("old_string"), s("new_string"))
                        })
                        .collect(),
                    None if name == "NotebookEdit" => diff("", s("new_source")),
                    None => diff(s("old_string"), s("new_string")),
                };
                ("Edit".into(), file(self), format!("Editing {}", file(self)))
            }
            "Write" => {
                lines = diff("", s("content"));
                (
                    "Write".into(),
                    file(self),
                    format!("Writing {}", file(self)),
                )
            }
            "Bash" => {
                tail = true;
                let cmd = lines_of(s("command"));
                let one = cmd.join(" ");
                let what = scrub(s("description"));
                let (class, framework) = crate::stream::classify_command(past_cd(&one));
                if class == runner_api::progress::CommandClass::Test {
                    self.tests.insert(id.clone(), framework);
                }
                if what.trim().is_empty() {
                    match crate::plain::command(&cmd.join("\n")) {
                        Some(w) => {
                            full = one;
                            ("Run".into(), w.does, w.doing)
                        }
                        // What isn't certain stays the command it is.
                        None => {
                            let one = past_cd(&one).to_string();
                            ("Run".into(), one.clone(), format!("Running {one}"))
                        }
                    }
                } else {
                    full = one;
                    ("Run".into(), what.clone(), what)
                }
            }
            "BashOutput" | "TaskOutput" => (
                "Run".into(),
                READS_OUTPUT.into(),
                "Waiting for a command".into(),
            ),
            "KillShell" | "KillBash" | "TaskStop" => (
                "Run".into(),
                STOPS_COMMAND.into(),
                "Stopping a command".into(),
            ),
            "Grep" => {
                let place = if s("path").is_empty() {
                    s("glob").to_string()
                } else {
                    self.path(s("path"))
                };
                let q = scrub(s("pattern"));
                let on = if place.is_empty() || place == "." {
                    q.clone()
                } else {
                    format!("{q} in {place}")
                };
                ("Search".into(), on, format!("Searching for {q}"))
            }
            "Glob" => {
                let q = scrub(s("pattern"));
                ("Find".into(), q.clone(), format!("Finding {q}"))
            }
            "LS" => (
                "List".into(),
                file(self),
                format!("Looking in {}", file(self)),
            ),
            "Task" | "Agent" => {
                let d = scrub(s("description"));
                self.now_does(format!("A helper works: {d}"), at);
                let n = self.add(
                    id.clone(),
                    at,
                    What::Tool {
                        verb: "Helper".into(),
                        on: d,
                        state: State::Running,
                        short: String::new(),
                        lines: Vec::new(),
                        tail: true,
                        cut: 0,
                        full: String::new(),
                    },
                );
                self.tools.insert(id.clone(), n);
                self.helpers.insert(id, n);
                return;
            }
            "WebFetch" => (
                "Read".into(),
                scrub(s("url")),
                "Reading a page on the web".into(),
            ),
            "WebSearch" => {
                let q = scrub(s("query"));
                ("Search the web".into(), q, "Searching the web".into())
            }
            "Skill" => {
                let n = [s("skill"), s("command")].concat();
                ("Skill".into(), n.clone(), format!("Using the skill {n}"))
            }
            "ToolSearch" => return,
            n if n.starts_with("mcp__") => {
                let mut p = n.trim_start_matches("mcp__").splitn(2, "__");
                let server = p.next().unwrap_or("");
                let tool = p.next().unwrap_or("");
                // The first thing it was asked, when that is text.
                let arg = i
                    .as_object()
                    .and_then(|o| o.values().find_map(Value::as_str))
                    .map(|a| lines_of(a).join(" "))
                    .unwrap_or_default();
                if server == "coderhelm" {
                    let (what, on) = own_tool(tool, &arg);
                    let doing = format!("Asking CoderHelm: {}", what.to_lowercase());
                    (what, on, doing)
                } else {
                    let (who, tool) = (words(server), words(tool));
                    let on = if arg.is_empty() {
                        tool.clone()
                    } else {
                        format!("{tool}: {arg}")
                    };
                    (who.clone(), on, format!("Asking {who}: {tool}"))
                }
            }
            n => (words(n), String::new(), format!("Using {}", words(n))),
        };
        // A helper's call is a line under the helper.
        if !by.is_empty() {
            if let Some(&n) = self.helpers.get(by) {
                self.change(n, |w| {
                    if let What::Tool { lines, short, .. } = w {
                        if lines.len() < KIDS {
                            lines.push(Under::Text(if full.is_empty() {
                                format!("{verb} {on}")
                            } else {
                                on.clone()
                            }));
                        }
                        let n = short
                            .split(' ')
                            .next()
                            .and_then(|n| n.parse::<usize>().ok())
                            .unwrap_or(0);
                        *short = count(n + 1, "step");
                    }
                });
            }
            return;
        }
        self.now_does(doing, at);
        let short = if lines.is_empty() {
            String::new()
        } else {
            changed(&lines)
        };
        let cut = lines.len().saturating_sub(OUT_LINES);
        lines.truncate(OUT_LINES);
        let n = self.add(
            id.clone(),
            at,
            What::Tool {
                verb,
                on,
                state: State::Running,
                short,
                lines,
                tail,
                cut,
                full,
            },
        );
        self.tools.insert(id, n);
    }

    /// Its list of steps to do changes: one list, where it was last told.
    fn steps(&mut self, name: &str, id: &str, i: &Value, at: &str) {
        let state = |s: &str| match s {
            "completed" => (State::Done, false),
            "in_progress" => (State::Running, true),
            _ => (State::Running, false),
        };
        match name {
            "TodoWrite" => {
                self.todos = i["todos"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .enumerate()
                    .map(|(n, t)| {
                        let (st, now) = state(t["status"].as_str().unwrap_or(""));
                        let text = scrub(t["content"].as_str().unwrap_or(""));
                        (n.to_string(), text, st, now)
                    })
                    .collect();
            }
            "TaskCreate" => {
                let t = scrub(i["subject"].as_str().unwrap_or(""));
                // Its number comes with the answer.
                self.todos
                    .push((format!("call {id}"), t, State::Running, false));
                self.pending.insert(id.to_string(), Value::Null);
            }
            _ => {
                let key = i["taskId"].as_str().unwrap_or("");
                let to = i["status"].as_str().unwrap_or("");
                if to == "deleted" {
                    self.todos.retain(|t| t.0 != key);
                } else if let Some(t) = self.todos.iter_mut().find(|t| t.0 == key) {
                    if !to.is_empty() {
                        (t.2, t.3) = state(to);
                    }
                    if let Some(s) = i["subject"].as_str() {
                        t.1 = scrub(s);
                    }
                }
            }
        }
        // The list as it is now stands once, at its newest change.
        let old = self.items.iter().position(|i| i.id == "steps");
        if let Some(n) = old {
            self.items.remove(n);
            for at in self.tools.values_mut().chain(self.helpers.values_mut()) {
                if *at > n {
                    *at -= 1;
                }
            }
        }
        let done = self.todos.iter().filter(|t| t.2 == State::Done).count();
        let lines: Vec<Under> = self
            .todos
            .iter()
            .map(|t| Under::Todo(t.1.clone(), t.2, t.3))
            .collect();
        self.add(
            "steps".into(),
            at,
            What::Tool {
                verb: "To do list".into(),
                on: String::new(),
                state: State::Done,
                short: format!("{done} of {} done", lines.len()),
                lines,
                tail: false,
                cut: 0,
                full: String::new(),
            },
        );
        self.now_does("Thinking", at);
    }

    /// What a tool answered.
    fn result(&mut self, b: &Value, at: &str) {
        let id = b["tool_use_id"].as_str().unwrap_or("");
        let text = result_text(&b["content"]);
        if self.pending.remove(id).is_some() {
            // "Task #3 created successfully: ..."
            let n: String = text
                .split('#')
                .nth(1)
                .unwrap_or("")
                .chars()
                .take_while(char::is_ascii_digit)
                .collect();
            let key = format!("call {id}");
            if let Some(t) = self.todos.iter_mut().find(|t| t.0 == key) {
                t.0 = n;
            }
            return;
        }
        let Some(&n) = self.tools.get(id) else {
            return;
        };
        let bad = b["is_error"].as_bool() == Some(true);
        // What Claude ran or read is shown as it is, JSON files too.
        let as_is = matches!(&self.items[n].what,
            What::Tool { verb, .. } if verb == "Run" || verb == "Read");
        let text = if as_is { text } else { readable(&text) };
        let went = self
            .tests
            .remove(id)
            .and_then(|framework| tests_went(framework, &text));
        let mut got = lines_of(
            text.trim()
                .trim_start_matches("<tool_use_error>")
                .trim_end_matches("</tool_use_error>"),
        );
        self.change(n, |w| {
            let What::Tool {
                verb,
                state,
                short,
                lines,
                tail,
                cut,
                ..
            } = w
            else {
                return;
            };
            *state = if bad { State::Failed } else { State::Done };
            if bad {
                // What went wrong is what there is to read.
                *tail = verb == "Run";
                *short = if *tail {
                    went.unwrap_or_else(|| "failed".into())
                } else {
                    "didn't work".into()
                };
                lines.clear();
            } else {
                match verb.as_str() {
                    // The change is shown; "file updated" says nothing.
                    "Edit" | "Write" => return,
                    "Helper" => {
                        *cut = 0;
                        lines.push(Under::Text(String::new()));
                    }
                    "Read" | "List" => *short = count(got.len(), "line"),
                    "Search" | "Find" => {
                        let none = got.iter().all(|l| l.is_empty())
                            || got[0].starts_with("No files found")
                            || got[0].starts_with("No matches found");
                        *short = if none {
                            got.clear();
                            "nothing found".into()
                        } else {
                            count(
                                got.iter().filter(|l| !l.starts_with("Found ")).count(),
                                "line",
                            )
                        };
                    }
                    "Run" if went.is_some() => *short = went.unwrap_or_default(),
                    "Run" if got.iter().all(|l| l.is_empty()) => *short = "no output".into(),
                    _ => {}
                }
            }
            if got.len() > OUT_LINES {
                *cut = got.len() - OUT_LINES;
                if *tail {
                    got.drain(..*cut);
                } else {
                    got.truncate(OUT_LINES);
                }
            }
            lines.extend(got.into_iter().map(Under::Text));
        });
        self.now_does("Thinking", at);
    }
}

fn blocks(v: &Value) -> Vec<Value> {
    v["message"]["content"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn said(w: &Work) -> Vec<String> {
        w.items
            .iter()
            .map(|i| match &i.what {
                What::Said(t) => t.clone(),
                What::Tool {
                    verb,
                    on,
                    short,
                    state,
                    ..
                } => format!("{verb} {on} [{short}] {state:?}"),
                What::Note(_, t) => format!("note {t}"),
            })
            .collect()
    }

    fn assistant(blocks: Value) -> String {
        json!({"type": "assistant", "timestamp": "2027-01-15T08:00:05.120Z", "parent_tool_use_id": null, "message": {"id": "m", "content": blocks}})
            .to_string()
    }
    fn call(id: &str, name: &str, input: Value) -> String {
        assistant(json!([{"type": "tool_use", "id": id, "name": name, "input": input}]))
    }
    fn answer(id: &str, text: &str, bad: bool) -> String {
        json!({"type": "user", "message": {"content": [
            {"type": "tool_result", "tool_use_id": id, "content": text, "is_error": bad}]}})
        .to_string()
    }

    fn work(lines: &[String]) -> Work {
        let mut w = Work::default();
        w.feed(r#"{"type":"system","subtype":"init","cwd":"/w/run-1"}"#);
        lines.iter().for_each(|l| w.feed(l));
        w
    }

    #[test]
    fn each_step_is_one_line_in_words() {
        let w = work(&[
            assistant(json!([
                {"type": "thinking", "thinking": "a hidden thought"},
                {"type": "text", "text": "I'll read the cart first."}
            ])),
            call("1", "Read", json!({"file_path": "/w/run-1/src/cart.ts"})),
            answer("1", "a\nb\nc", false),
            call(
                "2",
                "Bash",
                json!({"command": "cd /w/run-1 && npm test", "description": "Run the tests"}),
            ),
            answer("2", "1 failed", true),
            call(
                "3",
                "Grep",
                json!({"pattern": "saveCart", "path": "/w/run-1/src"}),
            ),
            answer("3", "Found 2 files\nsrc/a.ts\nsrc/b.ts", false),
            call(
                "4",
                "mcp__coderhelm__recall",
                json!({"query": "the wish list"}),
            ),
        ]);
        assert_eq!(
            said(&w),
            [
                "I'll read the cart first.",
                "Read src/cart.ts [3 lines] Done",
                "Run Run the tests [failed] Failed",
                "Search saveCart in src [2 lines] Done",
                "Team memory the wish list [] Running",
            ]
        );
        assert_eq!(w.doing, "Asking CoderHelm: team memory");
        assert_eq!(w.doing_at, "2027-01-15T08:00:05.120Z");
        assert!(!format!("{:?}", w.items).contains("hidden thought"));
    }

    #[test]
    fn commands_and_tools_are_named_in_words() {
        assert_eq!(past_cd("cd /w/a && npm test"), "npm test");
        assert_eq!(past_cd("cd web; ls; cd x"), "ls; cd x");
        assert_eq!(past_cd("cd web"), "cd web");
        let t = |tool, arg| {
            let (a, b) = own_tool(tool, arg);
            format!("{a} {b}").trim().to_string()
        };
        assert_eq!(
            t("newrelic_nrql", "SELECT count(*) FROM Log_a"),
            "New Relic SELECT count(*) FROM Log_a"
        );
        assert_eq!(t("history", "pull_request"), "Pull request history");
        assert_eq!(t("history", "commits"), "Commit history");
        assert_eq!(t("map_screen", "cart"), "App map screen: cart");
        assert_eq!(t("live_lookup", ""), "Live lookup");
    }

    #[test]
    fn an_answer_in_json_reads_as_words() {
        let got = readable(
            r#"{"ticket":{"due_date":"Friday","done":false},"tags":["cart","saved"],"x":null}"#,
        );
        let mut got: Vec<&str> = got.lines().collect();
        got.sort();
        assert_eq!(
            got,
            ["done: no", "due date: Friday", "tags: cart", "tags: saved"]
        );
        assert_eq!(readable("[not json"), "[not json");
        assert_eq!(readable("42 files"), "42 files");
    }

    #[test]
    fn an_edit_shows_only_what_changed() {
        let w = work(&[
            call(
                "1",
                "Edit",
                json!({"file_path": "/w/run-1/a.ts", "old_string": "one\ntwo\nthree", "new_string": "one\n2\nthree"}),
            ),
            answer("1", "The file has been updated.", false),
        ]);
        let What::Tool { lines, short, .. } = &w.items[0].what else {
            panic!()
        };
        assert_eq!(
            lines,
            &[Under::Removed("two".into()), Under::Added("2".into())]
        );
        assert_eq!(short, "+1 -1");
    }

    #[test]
    fn the_steps_stand_once_with_their_newest_state() {
        let todo = |a: &str, b: &str| {
            json!({"todos": [
                {"content": "Read the store", "status": a},
                {"content": "Write the list", "status": b}]})
        };
        let w = work(&[
            call("1", "TodoWrite", todo("in_progress", "pending")),
            answer("1", "ok", false),
            call("2", "Read", json!({"file_path": "x"})),
            call("3", "TodoWrite", todo("completed", "in_progress")),
            answer("2", "one", false),
        ]);
        assert_eq!(
            said(&w),
            ["Read x [1 line] Done", "To do list  [1 of 2 done] Done"]
        );
        // The same list told one task at a time.
        let w = work(&[
            call("1", "TaskCreate", json!({"subject": "Read the store"})),
            answer("1", "Task #7 created successfully: Read the store", false),
            call(
                "2",
                "TaskUpdate",
                json!({"taskId": "7", "status": "completed"}),
            ),
        ]);
        assert_eq!(said(&w), ["To do list  [1 of 1 done] Done"]);
    }

    #[test]
    fn a_helpers_steps_stay_under_the_helper() {
        let inner = json!({"type": "assistant", "parent_tool_use_id": "1", "message": {"content": [
            {"type": "text", "text": "Not Claude's own words"},
            {"type": "tool_use", "id": "9", "name": "Read", "input": {"file_path": "/w/run-1/b.ts"}}]}});
        let w = work(&[
            call("1", "Task", json!({"description": "Find the callers"})),
            inner.to_string(),
            answer("9", "x", false),
            answer("1", "Two callers.", false),
        ]);
        assert_eq!(said(&w), ["Helper Find the callers [1 step] Done"]);
        let What::Tool { lines, .. } = &w.items[0].what else {
            panic!()
        };
        assert_eq!(lines[0], Under::Text("Read b.ts".into()));
        assert_eq!(lines.last(), Some(&Under::Text("Two callers.".into())));
    }

    #[test]
    fn a_secret_split_over_lines_is_never_shown() {
        let w = work(&[
            call("1", "Bash", json!({"command": "cat notes"})),
            answer("1", "key ghp_aB3dE5fG7hJ9kL1mN3pQ5rS7tU9vW1xY3zA5", false),
        ]);
        assert!(!format!("{:?}", w.items).contains("ghp_aB3"));
    }

    #[test]
    fn a_command_without_words_of_its_own_gets_them_where_it_is_certain() {
        let w = work(&[
            call("1", "Bash", json!({"command": "sed -n 10,20p src/cart.ts"})),
            answer("1", "x", false),
            call("2", "Bash", json!({"command": "check 99"})),
            answer("2", "x", false),
            call("3", "Bash", json!({"command": "npm test -- cart"})),
            answer("3", " RUN  cart\n Tests  2 failed | 41 passed (43)", true),
            call("4", "Bash", json!({"command": "npx vitest run"})),
            answer("4", " Tests  43 passed (43)", false),
            call(
                "5",
                "mcp__coderhelm__ask_coderhelm",
                json!({"question": "For FERN-12 (plan-1a2b): which list is right?"}),
            ),
        ]);
        assert_eq!(
            said(&w),
            [
                "Run Read src/cart.ts, lines 10 to 20 [] Done",
                "Run check 99 [] Done",
                "Run Run the tests [2 failed, 41 passed] Failed",
                "Run Run the tests [43 passed] Done",
                "Ask CoderHelm: Which list is right? [] Running",
            ]
        );
        let What::Tool { full, .. } = &w.items[0].what else {
            panic!()
        };
        assert_eq!(full, "sed -n 10,20p src/cart.ts");
    }

    /// Results can come late, or never: a step before Claude's newest answer
    /// doesn't look as if it still worked.
    #[test]
    fn a_step_is_over_once_claude_goes_on_or_its_round_ends() {
        let asks = |answer: &str, id: &str| {
            json!({"type": "assistant", "message": {"id": answer, "content": [
                {"type": "tool_use", "id": id, "name": "Read", "input": {"file_path": id}}]}})
            .to_string()
        };
        let mut w = work(&[asks("m1", "a"), asks("m1", "b")]);
        assert_eq!(w.at_once(), 2);
        w.feed(&asks("m2", "c"));
        assert_eq!(
            said(&w),
            ["Read a [] Done", "Read b [] Done", "Read c [] Running"]
        );
        assert_eq!(w.at_once(), 1);
        // The round was interrupted, or began again after a restart.
        for end in [
            r#"{"type":"result","subtype":"error_during_execution"}"#,
            r#"{"type":"system","subtype":"init","cwd":"/w"}"#,
        ] {
            let mut w = work(&[asks("m1", "a")]);
            w.feed(end);
            assert_eq!(said(&w), ["Read a [] Stopped"]);
        }
    }

    /// Only the end of a long stream is read, never half a line, and paths
    /// still go without the copy's folder.
    #[test]
    fn the_newest_steps_come_from_the_end_of_the_stream() {
        let p = std::env::temp_dir().join(format!("chr-end-{:08x}", rand::random::<u32>()));
        let read = |n: usize| {
            json!({"type": "assistant", "message": {"id": format!("m{n}"), "content": [
                {"type": "tool_use", "id": format!("t{n}"), "name": "Read",
                    "input": {"file_path": format!("/w/run-1/src/{n}.ts")}}]}})
            .to_string()
        };
        let mut all = r#"{"type":"system","subtype":"init","cwd":"/w/run-1"}"#.to_string();
        for n in 0..200 {
            all.push('\n');
            all.push_str(&read(n));
        }
        all.push('\n');
        std::fs::write(&p, &all).unwrap();
        let names = |most: u64| -> Vec<String> {
            let mut w = Work::default();
            w.end_of(&p, most);
            w.items
                .iter()
                .map(|i| match &i.what {
                    What::Tool { on, .. } => on.clone(),
                    w => panic!("{w:?}"),
                })
                .collect()
        };
        let line = read(199).len() as u64 + 1;
        // From the start of a line, and from one byte into it.
        assert_eq!(names(3 * line), ["src/197.ts", "src/198.ts", "src/199.ts"]);
        assert_eq!(names(3 * line - 1), ["src/198.ts", "src/199.ts"]);
        assert_eq!(names(1 << 20).len(), 200);
        let _ = std::fs::remove_file(&p);
    }

    #[test]
    fn it_reads_on_as_the_stream_grows() {
        let _h = crate::home::testenv::home("work-grows");
        let mut w = Work::default();
        assert!(!w.read("r1"));
        runlog::raw("r1", &call("1", "Read", json!({"file_path": "a.ts"})));
        assert!(w.read("r1"));
        assert_eq!(said(&w), ["Read a.ts [] Running"]);
        assert!(!w.read("r1"));
        runlog::raw("r1", &answer("1", "x", false));
        assert!(w.read("r1"));
        assert_eq!(said(&w), ["Read a.ts [1 line] Done"]);
    }

    /// A step in the cloud reads as the same step here.
    #[test]
    fn a_step_in_the_cloud_says_what_it_does() {
        let of = |note: &str| match elsewhere(note, "2027-01-15T08:00:00Z", 3)?.what {
            What::Tool { verb, on, full, .. } => Some((format!("{verb} {on}"), full)),
            _ => None,
        };
        for (note, says) in [
            ("read_file — path: src/cart.ts", "Read src/cart.ts"),
            (
                "read_file_lines — path: src/cart.ts, start_line: 4, end_line: 9",
                "Read src/cart.ts",
            ),
            ("edit_file — path: src/cart.ts", "Edit src/cart.ts"),
            ("get_diff — {}", "Read what changed so far"),
            ("run_checks", "Run the checks"),
            ("github_history — {}", "Read the history on GitHub"),
            (
                "check_url — url: https://fernway.example/",
                "Open fernway.example",
            ),
            (
                r#"check_url — {"urls":["https://fernway.example/cart?a=1","https://fernway.example/b","https://fernway.example/c"]}"#,
                "Open fernway.example/cart +2 …",
            ),
            (
                r#"check_url — {"urls":["https://fernway.example/a","https://fernway.example/b"]}"#,
                "Open fernway.example/a +1",
            ),
            ("check_url — {}", "Open a page"),
            (
                "bash — command: cd shop && python3 - <<'EOF'",
                "Run a short python script",
            ),
            (
                r#"bash — command: node -e 'import { a } from "./a"; a("#,
                "Run a short node script",
            ),
            (
                r#"bash — command: git commit -m "Keep it; node"#,
                r#"Run git commit -m "Keep it; …"#,
            ),
            ("read_tree — {}", "List the files"),
            (
                "search_code — path: src, query: saved list, path: b",
                "Search saved list, path: b in src",
            ),
            ("search_code — query: saved list", "Search saved list"),
            ("look_around — {\"deep\":true}", "Look around "),
        ] {
            assert_eq!(of(&format!("Tool: {note}")).unwrap().0, says);
        }
        // A command in words, with the command itself once it is open.
        let cmd = "cd shop && git status";
        let (says, full) = of(&format!("Tool: bash — command: {cmd}")).unwrap();
        assert_eq!(
            says,
            format!("Run {}", crate::plain::command(cmd).unwrap().does)
        );
        assert_eq!(full, cmd);
        // One that the server cut is no command any more: what is there of
        // it, up to its last whole word.
        let long = format!(
            "command: cd shop && pnpm install && {}",
            "check ".repeat(20)
        );
        let (says, _) = of(&format!("Tool: bash — {}", &long[..100])).unwrap();
        assert!(says.starts_with("Run pnpm install && check"), "{says}");
        assert!(says.ends_with("check …"), "{says}");
        let (says, _) = of("Tool: bash — command: cd shop && node -e '").unwrap();
        assert_eq!(says, "Run a short node script");
        assert_eq!(of("Plan check: 3 of 3 planned tasks done"), None);
    }
}
