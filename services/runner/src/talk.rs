//! What was said on a run, for a program that follows it: `coderhelm talk
//! <run> --json` is what people and CoderHelm said and did, in order, and
//! `coderhelm say <run> --json` sends it a message.
//!
//! CoderHelm has the messages, the replies, the questions and the steps of
//! its cloud; what Claude says and does on this machine is in the run's own
//! record here (`crate::work`), which is never sent anywhere. Each of these
//! keeps its own order, and a mark ([`Mark`]) says how far each was told, so
//! that a reply that comes late is told too.
//!
//! A message is `read` only when its agent is known to have read it, never
//! because the run took it.

use std::collections::HashSet;
use std::io::{IsTerminal as _, Read as _};

use runner_api::steer::{Conversation, Note, Said, SayAnswer, SayPost};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::api::ApiError;
use crate::home;
use crate::runs;
use crate::steer_cli::{self, clean, q, words, Remote};
use crate::style;
use crate::work::{State, What, Work};

/// The most items of one answer.
const PAGE: usize = 200;

/// How much of the end of the run's stream is read for the newest ones.
const STREAM_END: u64 = 1024 * 1024;

/// Why a command failed, in words, and its exit code.
type Failed = (String, i32);

fn short(of: &[&str]) -> String {
    let mut h = Sha256::new();
    for o in of {
        h.update(o.as_bytes());
        h.update([0]);
    }
    hex::encode(&h.finalize()[..4])
}

/// Text of somebody as it can go to a terminal or a program: its lines
/// stay, secrets and escape codes don't.
fn text(s: &str) -> String {
    let s = crate::secrets::scrub_text(&runner_api::scan::scrub(s));
    let lines: Vec<String> = s
        .lines()
        .map(|l| style::clean(l).trim_end().into())
        .collect();
    lines.join("\n").trim().to_string()
}

fn millis(at: &str) -> Option<i64> {
    let t = chrono::DateTime::parse_from_rfc3339(at).ok()?;
    Some(t.timestamp_millis())
}

/// Where an item comes from, for the mark.
#[derive(Debug, Clone, PartialEq)]
enum From {
    Message,
    /// The reply to the message with this id.
    Reply(String),
    Note,
    Told,
    /// A line of the run's stream here, and which of its items.
    Here(u64, usize),
}

#[derive(Debug, Clone)]
struct Item {
    id: String,
    /// When, in milliseconds, or when the one before it was.
    when: i64,
    from: From,
    said: Value,
}

/// How far the run's talk was told.
#[derive(Debug, Clone, Default, PartialEq)]
struct Mark {
    /// The last message.
    message: String,
    /// The messages told without a reply yet.
    open: Vec<String>,
    /// The last note.
    note: String,
    /// The questions, answers and errors.
    told: Vec<String>,
    /// The last line of the stream here, and how many of its items.
    here: (u64, usize),
}

const VERSION: &str = "c1";

/// An id as a mark can hold it: `_` and `.` divide its parts.
fn plain(id: &str) -> String {
    let fits = |c: &char| c.is_ascii_alphanumeric() || *c == '-';
    id.chars().filter(fits).collect()
}

impl Mark {
    fn write(&self) -> String {
        format!(
            "{VERSION}_{}_{}_{}_{}_{}.{}",
            self.message,
            self.open.join("."),
            self.note,
            self.told.join("."),
            self.here.0,
            self.here.1
        )
    }

    fn read(s: &str) -> Option<Mark> {
        let p: Vec<&str> = s.split('_').collect();
        let [VERSION, message, open, note, told, here] = p[..] else {
            return None;
        };
        let list = |s: &str| {
            let all = s.split('.').filter(|x| !x.is_empty());
            all.map(str::to_string).collect()
        };
        let (line, n) = here.split_once('.')?;
        Some(Mark {
            message: message.into(),
            open: list(open),
            note: note.into(),
            told: list(told),
            here: (line.parse().ok()?, n.parse().ok()?),
        })
    }

    /// `i` is told.
    fn past(&mut self, i: &Item) {
        match &i.from {
            From::Message => {
                self.message = plain(&i.id);
                self.open.push(plain(&i.id));
            }
            From::Reply(to) => self.open.retain(|o| *o != plain(to)),
            From::Note => self.note = plain(&i.id),
            From::Told => self.told.push(short(&[&i.id])),
            From::Here(line, n) => self.here = (*line, n + 1),
        }
    }
}

fn put(v: &mut Value, k: &str, s: &str) {
    if !s.is_empty() {
        v[k] = s.into();
    }
}

fn item(id: &str, at: &str, by: &str, kind: &str, words: &str) -> Value {
    let mut v = json!({ "id": id, "from": by, "text": text(words), "kind": kind });
    if millis(at).is_some() {
        v["at"] = at.into();
    }
    v
}

/// The items of one source, in its order: one without a time, or with an
/// earlier one, is as late as the one before it.
fn in_order(all: Vec<(String, From, Value, Option<i64>)>) -> Vec<Item> {
    let mut last = i64::MIN;
    let each = all.into_iter().map(|(id, from, said, when)| {
        last = when.unwrap_or(last).max(last);
        Item {
            id,
            when: last,
            from,
            said,
        }
    });
    each.collect()
}

fn message(m: &Said) -> (String, From, Value, Option<i64>) {
    let by = if m.mine { "you" } else { "person" };
    let mut v = item(&m.id, &m.at, by, "message", &m.text);
    put(&mut v, "name", &style::clean(&m.by_name));
    v["state"] = if m.read { "read" } else { "sent" }.into();
    put(&mut v, "read_when", &m.read_at);
    (m.id.clone(), From::Message, v, millis(&m.at))
}

/// What the run answered to a message. When isn't on the record.
fn reply(m: &Said) -> (String, From, Value, Option<i64>) {
    let id = format!("{}-reply", m.id);
    let v = item(&id, "", "run", "message", &m.reply);
    let after = millis(&m.read_at)
        .or(millis(&m.picked_at))
        .or(millis(&m.at));
    (id, From::Reply(m.id.clone()), v, after)
}

fn note_id(n: &Note) -> String {
    let at = millis(&n.at).unwrap_or(0);
    format!("n{at}-{}", short(&[&n.at, &n.text]))
}

/// A line of the run's progress: a step of the cloud in words, or what the
/// run says of itself.
fn note(n: &Note) -> (String, From, Value, Option<i64>) {
    let step = n.text.starts_with("Tool: ");
    let words = runner_api::run_now::note_words(&n.text).or_else(|| {
        let i = crate::work::elsewhere(&n.text, &n.at, 0)?;
        match i.what {
            What::Tool { verb, on, .. } => Some(format!("{verb} {on}")),
            _ => None,
        }
    });
    let kind = if step { "step" } else { "message" };
    let id = note_id(n);
    let words = words.unwrap_or_else(|| n.text.replacen("Tool: ", "", 1));
    let v = item(&id, &n.at, "run", kind, &words);
    (id, From::Note, v, millis(&n.at))
}

fn told(t: &runner_api::steer::Told) -> (String, From, Value, Option<i64>) {
    let by = if t.kind == "answer" { "person" } else { "run" };
    // A run can ask, or stop, more than once.
    let id = format!("{}-{}", plain(&t.id), short(&[&t.text]));
    let mut v = item(&id, &t.at, by, &t.kind, &t.text);
    put(&mut v, "name", &style::clean(&t.by_name));
    // Why it stopped comes last: when isn't known.
    let when = millis(&t.at).or((t.kind == "error").then_some(i64::MAX));
    (id, From::Told, v, when)
}

/// What Claude said and did on this machine.
fn done_here(w: &Work, session: bool) -> Vec<(String, From, Value, Option<i64>)> {
    let each = w.items.iter().map(|i| {
        let step = crate::now::step_of(i, session);
        let id = format!("w{}-{}", i.place.0, i.place.1);
        let v = match (&i.what, step) {
            (What::Said(t), _) => item(&id, &i.at, "run", "message", t),
            (What::Note(s, t), _) => {
                let bad = *s == State::Failed;
                item(&id, &i.at, "run", if bad { "error" } else { "message" }, t)
            }
            (What::Tool { .. }, step) => {
                let step = step.unwrap_or_default();
                let mut v = item(&id, &i.at, "run", "step", &step.title);
                put(&mut v, "command", &text(&step.command));
                if !step.files.is_empty() {
                    v["files"] = step.files.iter().map(|f| text(f)).collect();
                }
                v
            }
        };
        (id, From::Here(i.place.0, i.place.1), v, millis(&i.at))
    });
    each.collect()
}

/// What this machine knows of the run.
#[derive(Debug, Default)]
struct Here {
    /// Claude works on it here now.
    session: bool,
    /// The replies that are among Claude's own words here.
    own: HashSet<String>,
    /// When its log starts and ends, in milliseconds.
    log: Option<(i64, i64)>,
}

impl Here {
    fn of(run: &str) -> Here {
        let log = crate::runlog::read_from(run, 0).0;
        let at = |l: Option<&crate::runlog::Line>| l.and_then(|l| millis(&l.at));
        let mut rows = runs::rows_with(&runs::known()).into_iter();
        let row = rows.find(|r| r.run_id == run);
        Here {
            session: row.is_some_and(|r| r.since > 0),
            log: at(log.first()).zip(at(log.last())),
            own: log
                .into_iter()
                .filter(|l| l.kind == "reply")
                .map(|l| l.text)
                .collect(),
        }
    }

    /// CoderHelm's note of something this machine did: its own record says
    /// more of it.
    fn did(&self, i: &Item) -> bool {
        let Some((from, to)) = self.log else {
            return false;
        };
        i.from == From::Note && i.when >= from && (self.session || i.when <= to)
    }
}

/// Everything the run has, each source in its order.
struct All {
    messages: Vec<Item>,
    replies: Vec<Item>,
    notes: Vec<Item>,
    told: Vec<Item>,
    here: Vec<Item>,
}

impl All {
    fn of(c: &Conversation, w: &Work, h: &Here) -> All {
        let answered = c.messages.iter().filter(|m| !m.reply.is_empty());
        let answered = answered.filter(|m| !h.own.contains(&crate::runlog::clean(&m.reply)));
        All {
            messages: in_order(c.messages.iter().map(message).collect()),
            replies: in_order(answered.map(reply).collect()),
            notes: in_order(c.notes.iter().map(note).collect()),
            told: in_order(c.told.iter().map(told).collect()),
            here: in_order(done_here(w, h.session)),
        }
    }

    /// Those in the order they were said.
    fn merged(self, h: &Here) -> Vec<Item> {
        let sources = [
            self.messages,
            self.replies,
            self.notes,
            self.here,
            self.told,
        ];
        let all = sources.into_iter().flatten();
        let mut all: Vec<Item> = all.filter(|i| !h.did(i)).collect();
        all.sort_by_key(|i| i.when);
        all
    }

    /// What isn't told yet after `m`. `None` when something `m` names isn't
    /// there: what came after it can't be told.
    fn after(mut self, m: &Mark, h: &Here) -> Option<Vec<Item>> {
        let from = |all: &[Item], id: &str| match id {
            "" => Some(0),
            id => all.iter().rposition(|i| plain(&i.id) == id).map(|n| n + 1),
        };
        self.messages.drain(..from(&self.messages, &m.message)?);
        self.notes.drain(..from(&self.notes, &m.note)?);
        let new: HashSet<String> = self.messages.iter().map(|i| plain(&i.id)).collect();
        self.replies.retain(|i| match &i.from {
            From::Reply(to) => new.contains(&plain(to)) || m.open.contains(&plain(to)),
            _ => false,
        });
        self.told.retain(|i| !m.told.contains(&short(&[&i.id])));
        self.here.retain(|i| match i.from {
            From::Here(line, n) => (line, n) >= m.here,
            _ => false,
        });
        Some(self.merged(h))
    }
}

/// One answer: some items, and how far they go.
#[derive(Debug, Default)]
struct Page {
    items: Vec<Item>,
    mark: Mark,
    /// There are older ones than these.
    earlier: bool,
    /// There are newer ones than these.
    more: bool,
}

/// The newest ones.
fn newest(mut all: Vec<Item>, read_to: u64) -> Page {
    let mut mark = Mark {
        here: (read_to, 0),
        ..Default::default()
    };
    all.iter().for_each(|i| mark.past(i));
    let cut = all.len().saturating_sub(PAGE);
    Page {
        items: all.split_off(cut),
        mark,
        earlier: cut > 0,
        more: false,
    }
}

/// The first of those that come after `mark`.
fn next(mut new: Vec<Item>, mut mark: Mark) -> Page {
    let more = new.len() > PAGE;
    new.truncate(PAGE);
    new.iter().for_each(|i| mark.past(i));
    Page {
        items: new,
        mark,
        earlier: false,
        more,
    }
}

const LOST: &str = "What came after that isn't known any more: these are the newest.";

/// What is asked for: the newest, or what comes after a cursor or an item.
enum After {
    Newest,
    Mark(Mark),
    Item(String),
    /// Nothing CoderHelm gave.
    Odd,
}

fn after_of(s: Option<&str>) -> After {
    match s.map(str::trim) {
        None | Some("") => After::Newest,
        Some(s) => match Mark::read(s) {
            Some(m) => After::Mark(m),
            None if s.contains('_') => After::Odd,
            None => After::Item(s.to_string()),
        },
    }
}

/// The page for `after` and, when it can't be the one asked for, why.
/// `ask` asks CoderHelm for the talk since a time; `stream` reads the run's
/// record here: its end, all of it, or from a line on.
fn page(
    after: After,
    h: &Here,
    ask: &mut dyn FnMut(&str) -> Result<Conversation, Failed>,
    stream: &dyn Fn(Part) -> Option<Work>,
) -> Result<(Page, Conversation, Option<&'static str>), Failed> {
    if let After::Mark(m) = &after {
        // From just before the last note on: that one has to be there still.
        let ms = m.note.strip_prefix('n').and_then(|n| n.split('-').next());
        let ms = ms.and_then(|n| n.parse::<i64>().ok());
        let since = ms.and_then(|n| chrono::DateTime::from_timestamp_millis(n - 1));
        let millis = chrono::SecondsFormat::Millis;
        let since = since.map(|t| t.to_rfc3339_opts(millis, true));
        let c = ask(&since.unwrap_or_default())?;
        if let Some(w) = stream(Part::From(m.here.0)) {
            if let Some(new) = All::of(&c, &w, h).after(m, h) {
                return Ok((next(new, m.clone()), c, None));
            }
        }
    }
    let c = ask("")?;
    if let After::Item(id) = &after {
        let part = if id.starts_with('w') {
            Part::All
        } else {
            Part::End
        };
        let w = stream(part).unwrap_or_default();
        let mut all = All::of(&c, &w, h).merged(h);
        if let Some(n) = all.iter().position(|i| i.id == *id) {
            let new = all.split_off(n + 1);
            let mut mark = Mark::default();
            all.iter().for_each(|i| mark.past(i));
            return Ok((next(new, mark), c, None));
        }
    }
    let w = stream(Part::End).unwrap_or_default();
    let cut = w.starts_late();
    let mut p = newest(All::of(&c, &w, h).merged(h), w.read_to());
    p.earlier |= cut;
    let lost = !matches!(after, After::Newest);
    Ok((p, c, lost.then_some(LOST)))
}

/// Which part of the run's record here.
#[derive(Debug, Clone, Copy)]
enum Part {
    End,
    All,
    From(u64),
}

fn stream(run: &str, part: Part) -> Option<Work> {
    let mut w = Work::default();
    match part {
        Part::End => w.read_end(run, STREAM_END),
        Part::All => {
            w.read(run);
        }
        Part::From(at) => {
            if !w.read_from(run, at) {
                return None;
            }
        }
    }
    Some(w)
}

fn answer(run: &str, p: &Page, c: &Conversation, lost: Option<&str>) -> Value {
    let mut v = json!({
        "version": 1,
        "run_id": run,
        "items": p.items.iter().map(|i| &i.said).collect::<Vec<_>>(),
        "cursor": p.mark.write(),
    });
    // Told every time: a message may be read long after it was told.
    let read = c.messages.iter().filter(|m| m.read).map(|m| {
        let mut v = json!({ "id": m.id });
        put(&mut v, "read_when", &m.read_at);
        v
    });
    v["read"] = read.collect();
    put(&mut v, "status", &c.status);
    put(&mut v, "goes_on_in", &c.continued_run_id);
    for (k, on) in [("earlier", p.earlier), ("more", p.more)] {
        if on {
            v[k] = true.into();
        }
    }
    put(&mut v, "missed", lost.unwrap_or_default());
    v
}

/// The options of `talk`: the run, `--json` and what `--after` names.
fn asked(args: &[String]) -> Result<(&str, bool, Option<&str>), String> {
    let (mut run, mut as_json, mut after) = (None, false, None);
    let mut left = args.iter();
    while let Some(a) = left.next() {
        match a.as_str() {
            "--json" => as_json = true,
            "--after" => {
                let id = left
                    .next()
                    .ok_or("--after what? The cursor, or an item's id.")?;
                after = Some(id.as_str());
            }
            w if w.starts_with("--after=") => after = w.split_once('=').map(|x| x.1),
            w if w.starts_with('-') => return Err(format!("There is no option {w} here.")),
            w if run.is_none() => run = Some(w),
            w => return Err(format!("One run, not {w} too.")),
        }
    }
    let run = run.ok_or("Which run? coderhelm talk FERN-12 --json (coderhelm runs lists them)")?;
    Ok((run.trim(), as_json, after))
}

/// The id of the run `key` names. A whole id needs no question to CoderHelm.
fn run_of(key: &str) -> Result<String, i32> {
    if key.len() == 26 && key.chars().all(|c| c.is_ascii_alphanumeric()) {
        return Ok(key.to_string());
    }
    steer_cli::anywhere(Some(&key.to_string()), "coderhelm runs").map(|r| r.run_id)
}

/// The run's row here, when this machine knows it.
fn row_here(run: &str) -> Option<runs::Row> {
    let mut rows = runs::rows_with(&runs::known()).into_iter();
    rows.find(|r| r.run_id == run)
}

fn no_run(run: &str) -> Failed {
    (format!("No run {run}. coderhelm runs lists them."), 4)
}

fn conversation(r: &Remote, run: &str, after: &str) -> Result<Conversation, Failed> {
    let path = format!(
        "/api/runner/runs/{}/conversation?after={}",
        clean(run),
        q(after)
    );
    r.api.get(&r.dev, &path).map_err(|e| match e {
        ApiError::Refused { status: 404, .. } | ApiError::Bad(404) => no_run(run),
        e => (words(e), 3),
    })
}

fn remote() -> Result<Remote, Failed> {
    let cfg = home::Config::load();
    let set_up = "This machine isn't set up for CoderHelm. Run: coderhelm setup";
    steer_cli::remote_of(&cfg).ok_or_else(|| (cfg.not_connected(set_up).to_string(), 1))
}

fn failed((why, code): Failed) -> i32 {
    for l in why.lines() {
        eprintln!("{}", style::clean(l));
    }
    code
}

/// `coderhelm talk <run> [--json] [--after <cursor or id>]`.
pub fn cmd_talk(args: &[String]) -> i32 {
    let (key, as_json, after) = match asked(args) {
        Ok(a) => a,
        Err(why) => return failed((why, 2)),
    };
    steer_cli::for_a_program();
    let run = match run_of(key) {
        Ok(r) => r,
        Err(code) => return code,
    };
    talk(&run, as_json, after).unwrap_or_else(failed)
}

fn talk(run: &str, as_json: bool, after: Option<&str>) -> Result<i32, Failed> {
    let r = remote()?;
    let (p, c, lost) = page(
        after_of(after),
        &Here::of(run),
        &mut |after| conversation(&r, run, after),
        &|part| stream(run, part),
    )?;
    let v = answer(run, &p, &c, lost);
    if as_json {
        println!("{v}");
        return Ok(0);
    }
    for i in p.items {
        let s = |k: &str| i.said[k].as_str().unwrap_or_default().to_string();
        let who = match (s("from").as_str(), s("name")) {
            ("run", _) => "CoderHelm".to_string(),
            ("you", _) => "You".into(),
            (_, name) if name.is_empty() => "A teammate".into(),
            (_, name) => name,
        };
        println!("{who}: {}", s("text"));
    }
    Ok(0)
}

/// How long a message without an outcome can be sent again as the same one.
const AGAIN: std::time::Duration = std::time::Duration::from_secs(60 * 60);

/// The key of a message that is on its way, written down before it goes: a
/// caller that heard nothing sends it again, and the run keeps it once.
struct Going {
    file: std::path::PathBuf,
    key: String,
}

impl Going {
    fn new(run: &str, text: &str) -> Going {
        let mut h = Sha256::new();
        h.update(format!("{run}\n{text}"));
        let name = hex::encode(&h.finalize()[..16]);
        let file = home::state_dir().join("saying").join(name);
        let age = std::fs::metadata(&file).and_then(|m| m.modified()).ok();
        let fresh = age.is_some_and(|t| t.elapsed().is_ok_and(|e| e < AGAIN));
        let there = std::fs::read_to_string(&file).ok().filter(|_| fresh);
        let key = there.filter(|k| k.len() == 32).unwrap_or_else(|| {
            let key = hex::encode(rand::random::<[u8; 16]>());
            let _ = home::write_private(&file, key.as_bytes());
            key
        });
        Going { file, key }
    }

    /// Its outcome is known: the same words are a new message from here on.
    fn over(self) {
        let _ = std::fs::remove_file(self.file);
    }
}

/// Sends a message. A refusal comes with the exit code: 4 when there is no
/// such run, 6 when it isn't known whether the message arrived.
fn send(r: &Remote, run: &str, post: &SayPost) -> Result<SayAnswer, Failed> {
    let path = format!("/api/runner/runs/{}/say", clean(run));
    r.api.call(&r.dev, &path, post).map_err(|e| match e {
        ApiError::Refused { status: 404, .. } | ApiError::Bad(404) => no_run(run),
        ApiError::Net(_) | ApiError::Bad(_) | ApiError::Refused { status: 500.., .. } => (
            "CoderHelm didn't say whether it got the message. Send the same words again within the hour: a run that has them already doesn't get them twice."
                .into(),
            6,
        ),
        e => (words(e), 5),
    })
}

/// `coderhelm say <run> --json`, the text on standard input or after the
/// run.
pub fn cmd_say_json(args: &[String]) -> i32 {
    let known = |a: &str| ["--json", "--now", "--"].contains(&a);
    let odd = |a: &&String| a.starts_with("--") && !known(a);
    if let Some(a) = args.iter().take_while(|a| *a != "--").find(odd) {
        return failed((format!("There is no option {a} here."), 2));
    }
    let now = args.iter().any(|a| a == "--now");
    let given = args.iter().filter(|a| !known(a));
    let given: Vec<&str> = given.map(String::as_str).collect();
    let Some((key, rest)) = given.split_first() else {
        let why = "Which run? coderhelm say FERN-12 --json, with the text on standard input";
        return failed((why.into(), 2));
    };
    let mut text = rest.join(" ");
    if rest.is_empty() {
        let mut from = std::io::stdin();
        if from.is_terminal() {
            return failed(("Say what? The text goes on standard input.".into(), 2));
        }
        if let Err(e) = from.read_to_string(&mut text) {
            return failed((format!("The text couldn't be read ({e})."), 2));
        }
    }
    let text = match runner_api::steer::check(&text) {
        Ok(t) => t,
        Err(why) => return failed((why, 2)),
    };
    let r = match remote() {
        Ok(r) => r,
        Err(e) => return failed(e),
    };
    let run = match run_of(key.trim()) {
        Ok(r) => r,
        Err(code) => return code,
    };
    let row = row_here(&run);
    let works = row.as_ref().is_some_and(|r| r.since > 0);
    if now && !works {
        let why = "It doesn't work on this machine, so it reads a message at its next step. Send it without --now.";
        return failed((why.into(), 5));
    }
    let going = Going::new(&run, &text);
    let post = SayPost {
        text,
        key: going.key.clone(),
    };
    let done = send(&r, &run, &post);
    let mut v = json!({ "version": 1, "run_id": run, "done": done.is_ok() });
    if let Some(row) = &row {
        put(&mut v, "ticket", &row.ticket);
    }
    let code = match done {
        Ok(a) => {
            // One that works here gets it straight away too.
            if let Some(m) = a.message.filter(|_| works && a.run_id == run) {
                let message = Box::new(m);
                let _ = crate::orders::give(&run, &crate::orders::Order::Say { message, now });
            }
            v["run_id"] = a.run_id.into();
            v["said"] = a.said.into();
            v["state"] = if a.read { "read" } else { "sent" }.into();
            put(&mut v, "id", &a.id);
            put(&mut v, "read_when", &a.read_at);
            put(&mut v, "goes_on_in", &a.followup_run_id);
            0
        }
        Err((why, code)) => {
            v["error"] = why.as_str().into();
            failed((why, code))
        }
    };
    println!("{v}");
    if code != 6 {
        going.over();
    }
    code
}

#[cfg(test)]
#[path = "talk_tests.rs"]
mod tests;
