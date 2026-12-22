//! `coderhelm watch` (and `coderhelm attach`) on a terminal: a full screen
//! of this machine's runs, live, where the picked one is looked into and
//! acted on with a key.
//!
//! - What it shows is [`crate::view`], how it gets on the terminal is
//!   [`crate::screen`]; this is what the keys do ([`App::on_key`], no
//!   terminal in it) and where the news comes from.
//! - This machine's own files are read once a second. What only CoderHelm
//!   knows (how a run ended, what it asks, a run's conversation) comes
//!   from a thread beside the screen, so a slow network never holds a key.
//! - Each key does what its command does: `coderhelm say`, `takeover`,
//!   `start`, `allow`, `move`; cancelling asks the server as the run page's
//!   button does.
//!
//! When stdout isn't a terminal, `coderhelm watch` prints one line per
//! change instead (`crate::runs::cmd_watch_plain`).

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::time::{Duration, Instant};

use runner_api::asks::{Ask, AskAnswer};
use runner_api::steer::Conversation;

use crate::daemon::Status;
use crate::form::Key;
use crate::orders::Order;
use crate::runs::{Group, Known, Row};
use crate::screen::{Event, Screen, Waker};
use crate::steer_cli::{Remote, Talk};
use crate::style::{Line, Paint, Tone};
use crate::view::{self, Entry, Foot, Log, Page};
use crate::{home, runlog, runs};

/// Seconds as the server writes a time.
fn utc(secs: i64) -> String {
    chrono::DateTime::from_timestamp(secs, 0)
        .unwrap_or_default()
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// How long a key's answer stays in the keys' place.
const NOTE_FOR: Duration = Duration::from_secs(6);

/// What a key asks of the world outside the screen.
#[derive(Debug, Clone, PartialEq)]
pub enum Effect {
    None,
    Leave,
    Open(String),
    Copy(String),
    /// The run's whole log, in the person's pager.
    Log(Row),
    /// To a run: the words, and whether it reads them at once.
    Say(Row, String, bool),
    /// The person interrupts it, and lets it go on.
    Interrupt(Row),
    GoOn(Row),
    Retry(Row),
    /// Starts a ticket on this machine.
    Begin(String),
    /// What it changed so far, in the person's pager.
    Diff(Row),
    Cancel(Row),
    Start(String),
    Answer(Ask, AskAnswer),
    Move(Row, &'static str),
    Takeover(Row),
    /// The run looked into changed.
    Look,
}

/// A line being typed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Typed {
    text: Vec<char>,
    at: usize,
}

impl Typed {
    fn put(&mut self, s: &str) {
        for c in s.chars() {
            let c = if c.is_control() { ' ' } else { c };
            if self.text.len() < runner_api::steer::MAX_CHARS {
                self.text.insert(self.at, c);
                self.at += 1;
            }
        }
    }
    fn string(&self) -> String {
        self.text.iter().collect()
    }
    fn on_key(&mut self, k: &Key) {
        match k {
            Key::Char(c) => self.put(&c.to_string()),
            Key::Space => self.put(" "),
            Key::Backspace if self.at > 0 => {
                self.at -= 1;
                self.text.remove(self.at);
            }
            Key::Left => self.at = self.at.saturating_sub(1),
            Key::Right => self.at = (self.at + 1).min(self.text.len()),
            Key::Home => self.at = 0,
            Key::End => self.at = self.text.len(),
            _ => {}
        }
    }
}

/// What the keys mean now.
#[derive(Debug, Clone, Default)]
enum Mode {
    #[default]
    Keys,
    Say(Row, Typed),
    /// A ticket to start.
    Begin(Typed),
    Cancel(Row),
    Takeover(Row),
    Move(Row),
}

/// What the server told of the run looked into.
#[derive(Debug, Clone, Default)]
struct Talked {
    run: String,
    last: Conversation,
    notes: Vec<Entry>,
}

impl Talked {
    fn absorb(&mut self, run: &str, c: Conversation) {
        if self.run != run {
            *self = Talked {
                run: run.to_string(),
                ..Default::default()
            };
        }
        for n in &c.notes {
            if n.at > self.last.cursor {
                self.notes.push(Entry {
                    at: n.at.clone(),
                    kind: "note".into(),
                    text: n.text.clone(),
                });
            }
        }
        let cursor = c.cursor.clone().max(self.last.cursor.clone());
        self.last = c;
        self.last.cursor = cursor;
    }
}

/// A run's lines: this machine's own log, and from CoderHelm what this
/// machine didn't do itself (its steps elsewhere, messages not read yet).
fn merge(log: &[runlog::Line], t: &Talked, here_now: bool) -> Vec<Entry> {
    let mut out: Vec<Entry> = log
        .iter()
        .map(|l| Entry {
            at: l.at.clone(),
            kind: l.kind.clone(),
            text: l.text.clone(),
        })
        .collect();
    let first = log.first().map(|l| l.at.clone());
    let last = log.last().map(|l| l.at.clone());
    let elsewhere = |at: &str| match (&first, &last) {
        (Some(a), Some(b)) => at < a.as_str() || (!here_now && at > b.as_str()),
        _ => true,
    };
    out.extend(t.notes.iter().filter(|n| elsewhere(&n.at)).cloned());
    for m in &t.last.messages {
        let who = if m.by_name.is_empty() {
            "A teammate"
        } else {
            &m.by_name
        };
        let text = runlog::clean(&format!("{who}: {}", m.text));
        let known = log.iter().any(|l| l.kind == "said" && l.text == text);
        if !known {
            out.push(Entry {
                at: m.at.clone(),
                kind: "said".into(),
                text: if m.picked_at.is_empty() {
                    format!("{text} (queued, not read yet)")
                } else {
                    format!("{text} (delivered)")
                },
            });
        }
        let reply = runlog::clean(&m.reply);
        if !reply.is_empty() && !log.iter().any(|l| l.kind == "reply" && l.text == reply) {
            out.push(Entry {
                at: m.picked_at.clone(),
                kind: "answer".into(),
                text: reply,
            });
        }
    }
    out.sort_by(|a, b| a.at.cmp(&b.at));
    out
}

/// The screen's state.
#[derive(Default)]
pub struct App {
    pub rows: Vec<Row>,
    pub status: Option<Status>,
    pub asks: Vec<Ask>,
    pub now: i64,
    picked: String,
    /// The run looked into.
    inside: Option<String>,
    help: bool,
    /// Lines scrolled down in the help.
    help_at: usize,
    mode: Mode,
    note: Option<(Tone, String, Instant)>,
    log: Vec<runlog::Line>,
    log_at: u64,
    talked: Talked,
    /// Lines up from the newest, and the most that can be.
    up: usize,
    up_most: usize,
    page: usize,
    tick: usize,
    server: String,
    /// What was written to a run and not sent.
    drafts: HashMap<String, Typed>,
    /// The questions on the screen and since when ([`App::read`]).
    seen: HashMap<String, Instant>,
    /// When the pick last left its run by itself (the run went away).
    slid: Option<Instant>,
}

/// How long a question is on the screen before a key answers it, so a key
/// pressed for something else never does.
const READ_FIRST: Duration = Duration::from_millis(400);

impl App {
    fn index(&self) -> Option<usize> {
        self.rows.iter().position(|r| r.run_id == self.picked)
    }

    /// The run the keys act on: the one looked into, else the picked one.
    fn row(&self) -> Option<Row> {
        match &self.inside {
            Some(id) => self
                .rows
                .iter()
                .find(|r| r.run_id == *id)
                .cloned()
                .or_else(|| {
                    // A run this machine never held: what the server says.
                    (self.talked.run == *id && !self.talked.last.run_id.is_empty())
                        .then(|| view::elsewhere(&self.talked.last, &self.server, self.now))
                }),
            None => self.index().map(|i| self.rows[i].clone()),
        }
    }

    /// Keeps a message that didn't go, for the next `s`.
    fn not_sent(&mut self, run: String, text: &str) {
        let mut t = Typed::default();
        t.put(text);
        self.drafts.entry(run).or_insert(t);
    }

    fn say_note(&mut self, tone: Tone, text: impl Into<String>) {
        self.note = Some((tone, text.into(), Instant::now()));
    }

    /// New rows: the pick stays on its run, or goes to its neighbour.
    pub fn set_rows(&mut self, rows: Vec<Row>) {
        let was = self.index().unwrap_or(0);
        self.rows = rows;
        if self.index().is_none() {
            if !self.picked.is_empty() {
                self.slid = Some(Instant::now());
            }
            let i = was.min(self.rows.len().saturating_sub(1));
            self.picked = self
                .rows
                .get(i)
                .map(|r| r.run_id.clone())
                .unwrap_or_default();
        }
    }

    fn pick(&mut self, i: usize) {
        if let Some(r) = self.rows.get(i) {
            self.picked = r.run_id.clone();
        }
    }

    fn look(&mut self, run: Option<String>) -> Effect {
        if self.inside != run {
            self.log.clear();
            self.log_at = 0;
            self.up = 0;
            self.talked = Talked::default();
        }
        self.inside = run;
        Effect::Look
    }

    pub fn on_paste(&mut self, s: &str) {
        if let Mode::Say(_, t) | Mode::Begin(t) = &mut self.mode {
            t.put(s.trim_end_matches(['\n', '\r']));
        }
    }

    /// The questions the keys would answer now.
    fn questions(&self) -> Vec<String> {
        match &self.mode {
            Mode::Cancel(r) => vec![format!("cancel {}", r.run_id)],
            Mode::Takeover(r) => vec![format!("takeover {}", r.run_id)],
            Mode::Move(r) => vec![format!("move {}", r.run_id)],
            Mode::Say(..) | Mode::Begin(_) => Vec::new(),
            Mode::Keys => self
                .asks
                .iter()
                .map(|a| format!("ask {}", a.ask_id))
                .chain(
                    self.rows
                        .iter()
                        .filter(|r| r.state == "awaiting_start")
                        .map(|r| format!("start {}", r.run_id)),
                )
                .collect(),
        }
    }

    /// Whether the person had the time to read `question`.
    fn read(&self, question: &str) -> bool {
        let long = |t: &Instant| t.elapsed() >= READ_FIRST;
        self.seen.get(question).is_some_and(long) && self.slid.as_ref().is_none_or(long)
    }

    /// One key.
    pub fn on_key(&mut self, k: Key) -> Effect {
        // A key typed before a question could be read isn't its answer.
        if !matches!(self.mode, Mode::Keys | Mode::Say(..) | Mode::Begin(_))
            && !matches!(k, Key::Esc | Key::Quit)
            && !self.questions().iter().all(|q| self.read(q))
        {
            return Effect::None;
        }
        // A key answers the last note; the keys come back.
        self.note = None;
        if self.help {
            match k {
                Key::Up | Key::Char('k') => {
                    self.help_at = self.help_at.saturating_sub(1);
                    return Effect::None;
                }
                Key::Down | Key::Char('j') => {
                    self.help_at += 1;
                    return Effect::None;
                }
                _ => {}
            }
            self.help = false;
            self.help_at = 0;
            return if k == Key::Quit {
                Effect::Leave
            } else {
                Effect::None
            };
        }
        match std::mem::take(&mut self.mode) {
            Mode::Keys => {}
            Mode::Say(r, mut t) => {
                match k {
                    Key::Esc | Key::Quit if t.string().trim().is_empty() => {
                        self.say_note(Tone::Dim, "Nothing sent.")
                    }
                    Key::Esc | Key::Quit => {
                        self.say_note(Tone::Dim, "Not sent. s puts back what you wrote.");
                        self.drafts.insert(r.run_id, t);
                    }
                    Key::Enter | Key::Now => match runner_api::steer::check(&t.string()) {
                        Ok(text) => return Effect::Say(r, text, k == Key::Now),
                        Err(_) if t.string().trim().is_empty() => {
                            self.say_note(Tone::Dim, "Nothing sent.")
                        }
                        Err(e) => {
                            self.say_note(Tone::Bad, e);
                            self.mode = Mode::Say(r, t);
                        }
                    },
                    k => {
                        t.on_key(&k);
                        self.mode = Mode::Say(r, t);
                    }
                }
                return Effect::None;
            }
            Mode::Begin(mut t) => {
                let ticket = t.string().trim().to_string();
                match k {
                    Key::Enter if !ticket.is_empty() => return Effect::Begin(ticket),
                    Key::Esc | Key::Quit | Key::Enter => {
                        self.say_note(Tone::Dim, "Nothing started.")
                    }
                    k => {
                        t.on_key(&k);
                        self.mode = Mode::Begin(t);
                    }
                }
                return Effect::None;
            }
            Mode::Cancel(r) => {
                return match k {
                    Key::Char('y' | 'Y') => Effect::Cancel(r),
                    _ => {
                        self.say_note(Tone::Dim, "Not cancelled.");
                        Effect::None
                    }
                }
            }
            Mode::Takeover(r) => {
                return match k {
                    Key::Char('y' | 'Y') => Effect::Takeover(r),
                    _ => {
                        self.say_note(Tone::Dim, "It goes on as it was.");
                        Effect::None
                    }
                }
            }
            Mode::Move(r) => {
                return match k {
                    Key::Char('c' | 'C') if r.place != "cloud" => Effect::Move(r, "cloud"),
                    Key::Char('h' | 'H') if r.place == "cloud" => Effect::Move(r, "here"),
                    Key::Char('a' | 'A') => Effect::Move(r, "mine"),
                    _ => {
                        self.say_note(Tone::Dim, "Not moved.");
                        Effect::None
                    }
                }
            }
        }
        match (&k, self.inside.is_some()) {
            (Key::Quit | Key::Char('q' | 'Q'), _) => return Effect::Leave,
            // People press Esc more than once to get out of something: only
            // q leaves.
            (Key::Esc, false) => {
                self.say_note(Tone::Dim, "Press q to leave. Your runs go on.");
                return Effect::None;
            }
            (Key::Esc | Key::Left | Key::Backspace, true) => return self.look(None),
            (Key::Char('+'), false) => {
                self.mode = Mode::Begin(Typed::default());
                return Effect::None;
            }
            (Key::Char('?'), _) => {
                self.help = true;
                return Effect::None;
            }
            (Key::Up | Key::Char('k'), false) => {
                let i = self.index().unwrap_or(0);
                self.pick(i.saturating_sub(1));
                return Effect::None;
            }
            (Key::Down | Key::Char('j'), false) => {
                let i = self.index().map_or(0, |i| i + 1);
                self.pick(i.min(self.rows.len().saturating_sub(1)));
                return Effect::None;
            }
            (Key::Home, false) => {
                self.pick(0);
                return Effect::None;
            }
            (Key::End, false) => {
                self.pick(self.rows.len().saturating_sub(1));
                return Effect::None;
            }
            (Key::PageUp | Key::PageDown, false) => {
                let i = self.index().unwrap_or(0);
                let to = if k == Key::PageUp {
                    i.saturating_sub(10)
                } else {
                    (i + 10).min(self.rows.len().saturating_sub(1))
                };
                self.pick(to);
                return Effect::None;
            }
            (Key::Up | Key::Char('k'), true) => {
                self.up = (self.up + 1).min(self.up_most);
                return Effect::None;
            }
            (Key::Down | Key::Char('j'), true) => {
                self.up = self.up.saturating_sub(1);
                return Effect::None;
            }
            (Key::PageUp, true) => {
                self.up = (self.up + self.page).min(self.up_most);
                return Effect::None;
            }
            (Key::PageDown | Key::Space, true) => {
                self.up = self.up.saturating_sub(self.page);
                return Effect::None;
            }
            (Key::Home, true) => {
                self.up = self.up_most;
                return Effect::None;
            }
            (Key::End, true) => {
                self.up = 0;
                return Effect::None;
            }
            _ => {}
        }
        let Some(r) = self.row() else {
            return Effect::None;
        };
        let key = match k {
            Key::Enter | Key::Right => "enter",
            Key::Char('s') => "s",
            Key::Char('i') => "i",
            Key::Char('c') => "c",
            Key::Char('r') => "r",
            Key::Char('d') => "d",
            Key::Char('t') => "t",
            Key::Char('x') => "x",
            Key::Char('o') => "o",
            Key::Char('p') => "p",
            Key::Char('l') => "l",
            Key::Char('L') => "L",
            Key::Char('m') => "m",
            Key::Char('y') => "y",
            Key::Char('w') => "w",
            Key::Char('n') => "n",
            _ => return Effect::None,
        };
        // Only the keys the footer names do something.
        if !view::keys_for(Some(&r), &self.asks)
            .iter()
            .any(|(n, _)| *n == key)
        {
            let why = match key {
                "y" if r.group == Group::Working => format!("{} is already running.", r.ticket),
                "t" => format!(
                    "{} isn't working here, so there is nothing to take over.",
                    r.ticket
                ),
                "i" if r.action == view::INTERRUPTING => {
                    format!("{} is stopping where it is.", r.ticket)
                }
                "i" if r.group == Group::Working && r.since == 0 => format!(
                    "{} works {}: only a run on this machine can be interrupted. s talks to it.",
                    r.ticket,
                    runs::place_words(&r.place)
                ),
                "i" => format!("{} has no work going on to interrupt.", r.ticket),
                "c" => format!("{} isn't interrupted.", r.ticket),
                "r" => format!("{} can't be tried again now.", r.ticket),
                "d" => format!("{} has no copy on this machine to read.", r.ticket),
                "x" => format!("{} isn't working.", r.ticket),
                "m" => format!("{} can't move any more: its coding started.", r.ticket),
                "p" => format!("{} has no pull request yet.", r.ticket),
                "l" => format!("{} has no log on this machine.", r.ticket),
                _ => format!("{} doesn't wait for an answer.", r.ticket),
            };
            self.say_note(Tone::Dim, why);
            return Effect::None;
        }
        let ask = view::ask_of(&r, &self.asks).cloned();
        if matches!(key, "y" | "w" | "n") {
            let question = match &ask {
                Some(a) => format!("ask {}", a.ask_id),
                None => format!("start {}", r.run_id),
            };
            let over = ask
                .as_ref()
                .is_some_and(|a| a.answer_at(&utc(self.now)) != AskAnswer::Pending);
            if over || !self.read(&question) {
                self.say_note(
                    Tone::Need,
                    if over {
                        "That question ran out of time, so it was denied."
                    } else {
                        "That question changed. Read it again."
                    },
                );
                return Effect::None;
            }
        }
        match (key, ask) {
            ("enter", _) if self.inside.is_none() => return self.look(Some(r.run_id)),
            ("s", _) => {
                let t = self.drafts.remove(&r.run_id).unwrap_or_default();
                self.mode = Mode::Say(r, t);
            }
            ("i", _) => return Effect::Interrupt(r),
            ("c", _) => return Effect::GoOn(r),
            ("r", _) => return Effect::Retry(r),
            ("d", _) => return Effect::Diff(r),
            ("x", _) => self.mode = Mode::Cancel(r),
            ("t", _) => self.mode = Mode::Takeover(r),
            ("m", _) => self.mode = Mode::Move(r),
            ("o", _) => return Effect::Open(r.link),
            ("p", _) => return Effect::Open(r.pr_url),
            ("l", _) => return Effect::Log(r),
            ("L", _) => return Effect::Copy(r.link),
            ("y", Some(a)) => return Effect::Answer(a, AskAnswer::Once),
            ("w", Some(a)) => return Effect::Answer(a, AskAnswer::Always),
            ("n", Some(a)) => return Effect::Answer(a, AskAnswer::Deny),
            ("y", None) => return Effect::Start(r.ticket),
            _ => {}
        }
        Effect::None
    }

    fn foot(&self) -> Foot {
        if let Some((tone, t, _)) = &self.note {
            return Foot::Note(*tone, t.clone());
        }
        match &self.mode {
            Mode::Keys => Foot::Keys,
            Mode::Say(r, t) => Foot::Input {
                ask: format!("To {}", r.ticket),
                text: t.string(),
                at: t.at,
                hints: if r.since > 0 && r.state == "interrupted" {
                    vec![("enter", "send and go on"), ("esc", "it keeps waiting")]
                } else if r.since > 0 && r.state == "running" {
                    vec![
                        ("enter", "after this step"),
                        ("ctrl-s", "now"),
                        ("esc", "don't send"),
                    ]
                } else {
                    vec![("enter", "send"), ("esc", "don't send")]
                },
            },
            Mode::Begin(t) => Foot::Input {
                ask: "Start which ticket".into(),
                text: t.string(),
                at: t.at,
                hints: vec![("enter", "start it on this machine"), ("esc", "don't start")],
            },
            Mode::Cancel(r) => Foot::Confirm {
                ask: runs::cancel_words(r),
                hints: vec![("y", "cancel the run"), ("n", "keep going")],
            },
            Mode::Takeover(r) => Foot::Confirm {
                ask: format!(
                    "Take over {}? CoderHelm stops working on it and its copy is yours to edit here.",
                    r.ticket
                ),
                hints: vec![("y", "take over"), ("n", "keep going")],
            },
            Mode::Move(r) => Foot::Confirm {
                ask: format!("Where should {} run instead?", r.ticket),
                hints: if r.place == "cloud" {
                    vec![
                        ("h", "this machine"),
                        ("a", "any of your machines"),
                        ("esc", "stay in the cloud"),
                    ]
                } else {
                    vec![
                        ("c", "CoderHelm's cloud"),
                        ("a", "another of your machines"),
                        ("esc", "stay here"),
                    ]
                },
            },
        }
    }

    /// The screen now, `w` by `h`.
    pub fn page(&mut self, w: usize, h: usize, p: Paint) -> Vec<Line> {
        if self
            .note
            .as_ref()
            .is_some_and(|(_, _, at)| at.elapsed() > NOTE_FOR)
        {
            self.note = None;
        }
        if self.help {
            self.seen.clear();
        } else {
            let now = self.questions();
            self.seen.retain(|q, _| now.contains(q));
            for q in now {
                self.seen.entry(q).or_insert_with(Instant::now);
            }
        }
        let foot = self.foot();
        let g = Page {
            status: self.status.as_ref(),
            rows: &self.rows,
            asks: &self.asks,
            now: self.now,
            picked: &self.picked,
            foot: &foot,
            tick: self.tick,
            w,
            h,
            p,
        };
        if self.help {
            return view::help_page(&g, &mut self.help_at);
        }
        let Some(id) = &self.inside else {
            return view::list_page(&g);
        };
        let r = self.row().unwrap_or_else(|| Row {
            run_id: id.clone(),
            ticket: id.clone(),
            said: crate::runs::Said {
                tone: Tone::Dim,
                words: "Reading it from CoderHelm".into(),
                short: String::new(),
            },
            link: runs::link(&self.server, id),
            ..Default::default()
        });
        let entries = merge(&self.log, &self.talked, r.since > 0);
        let (lines, most) = view::run_page(
            &g,
            &r,
            &Log {
                entries: &entries,
                up: self.up,
            },
        );
        self.up_most = most;
        self.up = self.up.min(most);
        self.page = (h / 2).max(1);
        lines
    }

    /// Reads this machine's files again.
    fn read_here(&mut self, known: &Known) {
        self.now = chrono::Utc::now().timestamp();
        self.status = crate::daemon::read_status();
        self.set_rows(runs::rows_with(known));
        if let Some(id) = &self.inside {
            let (lines, at) = runlog::read_from(id, self.log_at);
            self.log_at = at;
            self.log.extend(lines);
        }
    }
}

// ── The news from CoderHelm ────────────────────────────────────────────

/// From the thread beside the screen.
enum News {
    Known(Known),
    Asks(Vec<Ask>),
    Talk(String, Box<Conversation>),
    /// A run that can't be read: why.
    NoTalk(String, String),
    /// A key's answer.
    Did(Tone, String),
    /// A message that wasn't sent: to which run, its words, and why.
    NotSent(String, String, String),
}

/// To it.
enum Want {
    /// The run looked into.
    Look(Option<String>),
    /// Something here changed: ask again now.
    Again,
}

/// How often the server is asked while something goes on, and otherwise.
const BUSY: Duration = Duration::from_secs(20);
const IDLE: Duration = Duration::from_secs(60);
const ASKS: Duration = Duration::from_secs(4);
const TALK: Duration = Duration::from_secs(2);

#[derive(Clone)]
struct Tell {
    tx: Sender<News>,
    waker: Waker,
}

impl Tell {
    fn send(&self, n: News) -> bool {
        let ok = self.tx.send(n).is_ok();
        self.waker.wake();
        ok
    }
}

fn beside(r: Remote, rx: Receiver<Want>, tell: Tell) {
    let mut look: Option<String> = None;
    let mut cursor = String::new();
    let long_ago = Instant::now().checked_sub(Duration::from_secs(3600));
    let mut last_known: Option<Instant> = None;
    let mut last_asks: Option<Instant> = long_ago;
    let mut last_talk: Option<Instant> = None;
    let mut had_asks = false;
    let due = |at: Option<Instant>, every: Duration| at.is_none_or(|t| t.elapsed() >= every);
    let mut elsewhere = false;
    loop {
        match rx.recv_timeout(Duration::from_secs(1)) {
            Ok(Want::Look(run)) => {
                look = run;
                cursor.clear();
                last_talk = None;
            }
            Ok(Want::Again) => {
                last_known = None;
                last_asks = None;
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => return,
        }
        if let Some(run) = &look {
            if due(last_talk, TALK) {
                last_talk = Some(Instant::now());
                match r.conversation(run, &cursor) {
                    Ok(c) => {
                        if c.cursor > cursor {
                            cursor.clone_from(&c.cursor);
                        }
                        // A run that is over is read again now and then.
                        if !c.working {
                            last_talk = Instant::now().checked_add(TALK * 4);
                        }
                        tell.send(News::Talk(run.clone(), Box::new(c)));
                    }
                    Err(e) => {
                        last_talk = Instant::now().checked_add(TALK * 4);
                        tell.send(News::NoTalk(run.clone(), e));
                    }
                }
            }
        }
        let here = runs::list();
        let busy = here.iter().any(|e| {
            matches!(
                e.state.as_str(),
                "running"
                    | "uploading"
                    | "asking"
                    | "setting up"
                    | "interrupted"
                    | "awaiting_start"
            )
        }) || elsewhere;
        let asking = here.iter().any(|e| e.state == "asking");
        if (asking || had_asks) && due(last_asks, ASKS) {
            last_asks = Some(Instant::now());
            if let Ok(a) = r.asks() {
                had_asks = !a.is_empty();
                tell.send(News::Asks(a));
            }
        }
        if due(last_known, if busy { BUSY } else { IDLE }) {
            last_known = Some(Instant::now());
            let known = runs::known();
            let ids: Vec<String> = here
                .iter()
                .filter(|e| {
                    !known
                        .get(&e.run_id)
                        .is_some_and(|k| runs::settled(&k.status))
                })
                .map(|e| e.run_id.clone())
                .collect();
            if let Ok(rows) = r.runs_of(&ids) {
                elsewhere = rows.iter().any(|r| r.mine && r.status == "running");
                tell.send(News::Known(runs::learn(&rows, true)));
            }
        }
    }
}

/// Does what a key asked, on its own thread; the answer comes back as a
/// note.
fn act(r: Option<Remote>, e: Effect, tell: Tell, again: Option<Sender<Want>>) {
    std::thread::spawn(move || {
        let (tone, said) = match &e {
            Effect::Open(link) => {
                crate::notify::open(link);
                (Tone::Dim, "Opened in your browser.".to_string())
            }
            Effect::Copy(link) => match crate::notify::copy(link) {
                true => (Tone::Good, format!("Copied {link}")),
                // Nothing here copies: the link itself, to select.
                false => (Tone::Text, link.clone()),
            },
            Effect::Start(ticket) => (Tone::Good, crate::cli::say_yes(ticket)),
            _ => {
                let Some(r) = &r else {
                    tell.send(News::Did(
                        Tone::Bad,
                        "This machine isn't set up for CoderHelm. Run: coderhelm setup".into(),
                    ));
                    return;
                };
                let done = match &e {
                    Effect::Say(row, text, now) => {
                        crate::steer_cli::tell(r, &row.run_id, text, *now, row.since > 0)
                    }
                    Effect::Retry(row) => r
                        .retry(&row.run_id, "")
                        .map(|_| format!("Trying {} again.", row.ticket)),
                    Effect::Begin(ticket) => r.start(ticket).map(|a| a.said),
                    Effect::Cancel(row) => r
                        .cancel(&row.run_id)
                        .map(|_| format!("Cancelling {}.", row.ticket)),
                    Effect::Answer(ask, answer) => r.answer(ask, *answer),
                    Effect::Move(row, to) => {
                        crate::moves::move_run(r, &row.run_id, &row.ticket, to)
                    }
                    _ => return,
                };
                match done {
                    Err(why) if matches!(e, Effect::Say(..)) => {
                        if let Effect::Say(row, text, _) = e {
                            tell.send(News::NotSent(row.run_id, text, why));
                        }
                        return;
                    }
                    Ok(t) => (Tone::Good, t),
                    Err(t) => (Tone::Bad, t),
                }
            }
        };
        if let Some(a) = again {
            let _ = a.send(Want::Again);
        }
        tell.send(News::Did(tone, said));
    });
}

/// The run's whole log in the person's pager.
fn page_log(r: &Row) {
    let p = Paint::PLAIN;
    let w = crate::style::columns(usize::MAX);
    let (lines, _) = runlog::read_from(&r.run_id, 0);
    let mut text = String::new();
    for l in view::log_head(r, w, chrono::Utc::now().timestamp(), &p)
        .into_iter()
        .chain(lines.iter().flat_map(|l| view::log_line(l, &r.plan, w, &p)))
    {
        text.push_str(&l.plain());
        text.push('\n');
    }
    page(&text, &format!("coderhelm logs {}", r.ticket));
}

/// What a run changed so far in the person's pager.
fn page_diff(r: &Row) -> Result<(), String> {
    let text = crate::steer_cli::changes_text(&r.run_id, Paint::stdout().color)?;
    page(&text, &format!("coderhelm diff {}", r.ticket));
    Ok(())
}

/// `text` in `$PAGER` (or `less`), where it can be searched and copied; the
/// screen comes back after. `command` prints the same.
fn page(text: &str, command: &str) {
    use std::io::Write;
    let pager = std::env::var("PAGER").unwrap_or_default();
    let pager = if pager.trim().is_empty() {
        "less -R".to_string()
    } else {
        pager
    };
    let shown = std::process::Command::new("sh")
        .args(["-c", &pager])
        .stdin(std::process::Stdio::piped())
        .spawn()
        .and_then(|mut c| {
            if let Some(mut i) = c.stdin.take() {
                // Closed early when the person leaves before the end.
                let _ = i.write_all(text.as_bytes());
            }
            c.wait()
        });
    if !shown.is_ok_and(|s| s.success()) {
        println!("Your pager ({pager}) couldn't show it. To print it: {command}");
        println!("Press Enter to go back.");
        let _ = std::io::stdin().read_line(&mut String::new());
    }
}

/// The screen, on the list or inside `run`, until the person leaves.
/// The tab's title: how many runs wait for the person, else how many work.
fn title(rows: &[Row]) -> String {
    let n = |g: Group| rows.iter().filter(|r| r.group == g).count();
    match (n(Group::NeedsYou), n(Group::Working)) {
        (0, 0) => "CoderHelm".into(),
        (0, 1) => "1 running · CoderHelm".into(),
        (0, w) => format!("{w} running · CoderHelm"),
        (1, _) => "1 needs you · CoderHelm".into(),
        (y, _) => format!("{y} need you · CoderHelm"),
    }
}

/// Whether the person asked for less motion, here or in macOS: then no
/// mark turns.
fn still() -> bool {
    if let Some(v) = std::env::var_os("CODERHELM_REDUCE_MOTION") {
        return !v.is_empty() && v != "0";
    }
    cfg!(target_os = "macos")
        && std::process::Command::new("/usr/bin/defaults")
            .args(["read", "com.apple.universalaccess", "reduceMotion"])
            .stderr(std::process::Stdio::null())
            .output()
            .is_ok_and(|o| o.stdout.trim_ascii() == b"1")
}

pub fn run(run: Option<String>) -> i32 {
    let paint = Paint::stdout();
    let Some(mut s) = Screen::open(paint) else {
        return runs::cmd_watch_plain();
    };
    let cfg = home::Config::load();
    let remote = crate::steer_cli::remote_of(&cfg);
    let (tx, news) = mpsc::channel();
    let tell = Tell {
        tx,
        waker: s.waker(),
    };
    let want = remote.clone().map(|r| {
        let (wtx, wrx) = mpsc::channel();
        let t = tell.clone();
        std::thread::spawn(move || beside(r, wrx, t));
        wtx
    });
    let ask = |w: Want| {
        if let Some(t) = &want {
            let _ = t.send(w);
        }
    };
    let mut known = runs::known();
    let mut app = App {
        server: cfg.server(),
        ..Default::default()
    };
    app.read_here(&known);
    if let Some(id) = run {
        app.picked.clone_from(&id);
        app.look(Some(id.clone()));
        app.read_here(&known);
        ask(Want::Look(Some(id)));
    }
    let still = still();
    let mut read = Instant::now();
    let mut states: Vec<(String, String)> = Vec::new();
    loop {
        s.title(&title(&app.rows));
        let (w, h) = s.size();
        if !s.draw(&app.page(w, h, paint)) {
            break;
        }
        // The mark turns five times a second while something works; else
        // the screen sleeps until the next look at this machine's files.
        let moving = !still
            && app
                .rows
                .iter()
                .any(|r| r.group == Group::Working && r.since > 0);
        let step = Duration::from_millis(if moving { 200 } else { 1000 });
        let event = s.wait(step);
        if let (Event::Key(_) | Event::Paste(_), Some(r)) = (&event, &remote) {
            r.typed.store(true, Ordering::Relaxed);
        }
        match event {
            Event::Gone => break,
            Event::Tick => {}
            Event::Paste(t) => app.on_paste(&t),
            Event::Key(k) => match app.on_key(k) {
                Effect::None => {}
                Effect::Leave => break,
                Effect::Look => {
                    ask(Want::Look(app.inside.clone()));
                    app.read_here(&known);
                }
                Effect::Takeover(r) => {
                    s.leave();
                    crate::handover::cmd_takeover(std::slice::from_ref(&r.run_id));
                    println!("\nPress Enter to go back to coderhelm watch.");
                    let _ = std::io::stdin().read_line(&mut String::new());
                    if !s.enter() {
                        break;
                    }
                    ask(Want::Again);
                    app.read_here(&known);
                }
                Effect::Interrupt(r) => {
                    let (tone, t) = match crate::orders::give(&r.run_id, &Order::Interrupt) {
                        Ok(()) => (Tone::Text, format!("Interrupting {}.", r.ticket)),
                        Err(e) => (Tone::Bad, format!("It couldn't be interrupted: {e}")),
                    };
                    app.say_note(tone, t);
                }
                Effect::GoOn(r) => {
                    let (tone, t) = match crate::orders::give(&r.run_id, &Order::GoOn) {
                        Ok(()) => (Tone::Good, format!("{} goes on.", r.ticket)),
                        Err(e) => (Tone::Bad, format!("It couldn't go on: {e}")),
                    };
                    app.say_note(tone, t);
                }
                Effect::Diff(r) => {
                    s.leave();
                    let shown = page_diff(&r);
                    if !s.enter() {
                        break;
                    }
                    if let Err(why) = shown {
                        app.say_note(Tone::Dim, why);
                    }
                }
                Effect::Log(r) => {
                    s.leave();
                    page_log(&r);
                    if !s.enter() {
                        break;
                    }
                }
                e => {
                    if !matches!(e, Effect::Open(_) | Effect::Copy(_) | Effect::Start(_)) {
                        app.say_note(Tone::Dim, "Asking CoderHelm...");
                    }
                    act(remote.clone(), e, tell.clone(), want.clone());
                }
            },
        }
        if !still {
            app.tick = (chrono::Utc::now().timestamp_millis() / 200) as usize;
        }
        while let Ok(n) = news.try_recv() {
            match n {
                News::Known(k) => {
                    known = k;
                    app.set_rows(runs::rows_with(&known));
                }
                News::Asks(a) => app.asks = a,
                News::Talk(run, c) => {
                    if app.inside.as_deref() == Some(run.as_str()) {
                        app.talked.absorb(&run, *c);
                    }
                }
                News::NoTalk(run, why) => {
                    // A run known here still shows its log.
                    if app.inside.as_deref() == Some(run.as_str()) && app.row().is_none() {
                        app.say_note(Tone::Bad, why);
                    }
                }
                News::NotSent(run, text, why) => {
                    app.not_sent(run, &text);
                    app.say_note(Tone::Bad, format!("{why} s puts back what you wrote."));
                }
                News::Did(tone, t) => {
                    app.say_note(tone, t);
                    app.read_here(&known);
                }
            }
        }
        if read.elapsed() >= Duration::from_millis(950) {
            read = Instant::now();
            app.read_here(&known);
            // A run that changed state here may have changed there.
            let now: Vec<(String, String)> = app
                .rows
                .iter()
                .map(|r| (r.run_id.clone(), r.state.clone()))
                .collect();
            if now != states && !states.is_empty() {
                ask(Want::Again);
            }
            states = now;
        }
    }
    let on = app.rows.iter().filter(|r| r.since > 0).count();
    drop(s);
    match on {
        0 => {}
        1 => println!("1 run goes on in the background. See it: coderhelm watch"),
        n => println!("{n} runs go on in the background. See them: coderhelm watch"),
    }
    0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runs::tests::{answered, entry, held, status, NOW, SERVER};

    fn app() -> App {
        let st = status(vec![held("r1", "FERN-12")]);
        let rows = runs::rows(
            &[
                entry("r1", "FERN-12", "running"),
                entry("r2", "FERN-15", "awaiting_start"),
                entry("r3", "FERN-8", "done"),
            ],
            Some(&st),
            &answered(&[("r3", "completed", 31)]),
            SERVER,
            NOW,
        );
        let mut a = App {
            status: Some(st),
            now: NOW,
            server: SERVER.into(),
            ..Default::default()
        };
        a.set_rows(rows);
        // What needs the person is first, and picked.
        assert_eq!(a.picked, "r2");
        a.pick(1);
        a
    }

    /// The screen was drawn, and long enough ago to have been read.
    fn drawn(a: &mut App) {
        text(a);
        let then = Instant::now() - READ_FIRST * 2;
        a.seen.values_mut().for_each(|t| *t = then);
        a.slid = None;
    }

    fn typed(a: &mut App, s: &str) {
        for c in s.chars() {
            a.on_key(if c == ' ' { Key::Space } else { Key::Char(c) });
        }
    }

    fn text(a: &mut App) -> String {
        a.page(100, 30, Paint::PLAIN)
            .iter()
            .map(|l| l.plain())
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn the_pick_moves_and_stays_on_its_run() {
        let _h = home::testenv::home("watch-pick");
        let mut a = app();
        assert_eq!(a.picked, "r1");
        a.on_key(Key::Down);
        a.on_key(Key::Char('j'));
        assert_eq!(a.picked, "r3");
        a.on_key(Key::Up);
        assert_eq!(a.picked, "r1");
        // The list changes under it.
        let mut rows = a.rows.clone();
        rows.rotate_left(1);
        a.set_rows(rows);
        assert_eq!(a.picked, "r1");
        a.set_rows(vec![a.rows[1].clone()]);
        assert_eq!(a.picked, "r3");
    }

    #[test]
    fn every_key_the_footer_names_does_something() {
        let _h = home::testenv::home("watch-keys");
        for i in 0..3 {
            let mut a = app();
            a.pick(i);
            let r = a.row().unwrap();
            for (k, _) in view::keys_for(Some(&r), &a.asks) {
                let mut a = app();
                a.pick(i);
                drawn(&mut a);
                let key = match k {
                    "enter" => Key::Enter,
                    c => Key::Char(c.chars().next().unwrap()),
                };
                let e = a.on_key(key);
                assert!(
                    e != Effect::None || !matches!(a.mode, Mode::Keys),
                    "{k} does nothing on {}",
                    r.ticket
                );
            }
        }
    }

    #[test]
    fn saying_something_types_a_line_and_sends_it() {
        let _h = home::testenv::home("watch-say");
        let mut a = app();
        a.on_key(Key::Char('s'));
        typed(&mut a, "use the old helpr");
        a.on_key(Key::Left);
        typed(&mut a, "e");
        assert!(text(&mut a).contains("To FERN-12 › use the old helper"));
        a.on_paste(" first\n");
        // The letters are text here, not keys.
        assert!(text(&mut a).contains("after this step"));
        assert!(matches!(a.on_key(Key::Enter),
            Effect::Say(r, t, false) if r.run_id == "r1" && t == "use the old helpe firstr"));
        a.on_key(Key::Char('s'));
        assert_eq!(a.on_key(Key::Esc), Effect::None);
        assert!(text(&mut a).contains("Nothing sent."));
        // What was written is never lost: closed by hand, or not sent.
        a.on_key(Key::Char('s'));
        typed(&mut a, "keep the icon");
        a.on_key(Key::Quit);
        assert!(text(&mut a).contains("s puts back what you wrote"));
        a.on_key(Key::Down);
        a.on_key(Key::Char('s'));
        assert!(!text(&mut a).contains("keep the icon"), "another run");
        a.on_key(Key::Esc);
        a.on_key(Key::Up);
        a.on_key(Key::Char('s'));
        assert!(matches!(a.on_key(Key::Now),
            Effect::Say(r, t, true) if r.run_id == "r1" && t == "keep the icon"));
        a.not_sent("r1".into(), "keep the icon");
        a.on_key(Key::Char('s'));
        assert!(text(&mut a).contains("To FERN-12 › keep the icon"));
    }

    #[test]
    fn the_tab_says_what_waits() {
        let _h = home::testenv::home("watch-title");
        let mut a = app();
        for r in &mut a.rows {
            r.group = Group::Recent;
        }
        assert_eq!(title(&a.rows), "CoderHelm");
        a.rows[0].group = Group::Working;
        assert_eq!(title(&a.rows), "1 running · CoderHelm");
        a.rows[1].group = Group::NeedsYou;
        assert_eq!(title(&a.rows), "1 needs you · CoderHelm");
    }

    #[test]
    fn a_run_is_interrupted_and_goes_on() {
        let _h = home::testenv::home("watch-interrupt");
        let mut a = app();
        assert!(text(&mut a).contains("i interrupt"));
        assert!(matches!(a.on_key(Key::Char('i')), Effect::Interrupt(r) if r.run_id == "r1"));
        // Until its turn ends the key says so and sends nothing.
        let r1 = a.rows.iter_mut().find(|r| r.run_id == "r1").unwrap();
        r1.action = view::INTERRUPTING.into();
        assert_eq!(a.on_key(Key::Char('i')), Effect::None);
        assert!(text(&mut a).contains("is stopping where it is"));
        assert_eq!(a.on_key(Key::Char('c')), Effect::None);
        let st = status(vec![held("r1", "FERN-12")]);
        let rows = runs::rows(
            &[entry("r1", "FERN-12", "interrupted")],
            Some(&st),
            &answered(&[]),
            SERVER,
            NOW,
        );
        assert_eq!(rows[0].group, Group::NeedsYou);
        a.set_rows(rows);
        a.on_key(Key::Up);
        a.note = None;
        let t = text(&mut a);
        assert!(t.contains("Interrupted. Its work is kept"), "{t}");
        assert!(matches!(a.on_key(Key::Char('c')), Effect::GoOn(r) if r.run_id == "r1"));
        a.on_key(Key::Char('s'));
        typed(&mut a, "keep the icon");
        assert!(text(&mut a).contains("send and go on"));
    }

    #[test]
    fn a_ticket_starts_by_its_key_and_an_ended_run_is_tried_again() {
        let _h = home::testenv::home("watch-begin");
        let mut a = app();
        a.on_key(Key::Char('+'));
        assert_eq!(a.on_key(Key::Enter), Effect::None);
        assert!(text(&mut a).contains("Nothing started."));
        a.on_key(Key::Char('+'));
        typed(&mut a, "FERN-40");
        assert!(text(&mut a).contains("Start which ticket › FERN-40"));
        assert_eq!(a.on_key(Key::Enter), Effect::Begin("FERN-40".into()));
        a.on_key(Key::End);
        assert_eq!(a.on_key(Key::Char('r')), Effect::None);
        a.rows.last_mut().unwrap().can_retry = true;
        assert!(matches!(a.on_key(Key::Char('r')), Effect::Retry(_)));
    }

    #[test]
    fn cancelling_and_taking_over_ask_first() {
        let _h = home::testenv::home("watch-stop");
        let mut a = app();
        a.on_key(Key::Char('x'));
        assert!(text(&mut a).contains("Cancel FERN-12?"));
        // A yes typed before the question was read is no yes.
        assert_eq!(a.on_key(Key::Char('y')), Effect::None);
        assert!(text(&mut a).contains("Cancel FERN-12?"));
        drawn(&mut a);
        assert_eq!(a.on_key(Key::Char('n')), Effect::None);
        assert!(text(&mut a).contains("Not cancelled."));
        a.on_key(Key::Char('x'));
        drawn(&mut a);
        assert!(matches!(a.on_key(Key::Char('y')), Effect::Cancel(r) if r.run_id == "r1"));
        a.on_key(Key::Char('t'));
        drawn(&mut a);
        assert!(matches!(a.on_key(Key::Char('y')), Effect::Takeover(r) if r.run_id == "r1"));
    }

    #[test]
    fn a_waiting_ticket_starts_or_moves_with_one_key() {
        let _h = home::testenv::home("watch-yes");
        let mut a = app();
        // A key that means nothing for this run says so.
        assert_eq!(a.on_key(Key::Char('y')), Effect::None);
        assert!(text(&mut a).contains("FERN-12 is already running."));
        a.on_key(Key::Up);
        drawn(&mut a);
        assert_eq!(a.on_key(Key::Char('y')), Effect::Start("FERN-15".into()));
        a.on_key(Key::Char('m'));
        drawn(&mut a);
        assert!(matches!(a.on_key(Key::Char('c')), Effect::Move(r, "cloud") if r.run_id == "r2"));
    }

    #[test]
    fn an_ask_is_answered_with_one_key() {
        let _h = home::testenv::home("watch-ask");
        let mut a = app();
        let st = a.status.clone();
        a.set_rows(runs::rows(
            &[entry("r1", "FERN-12", "asking")],
            st.as_ref(),
            &Known::new(),
            SERVER,
            NOW,
        ));
        a.asks = vec![serde_json::from_value(serde_json::json!({
            "ask_id": "a1", "run_id": "r1", "repo": "fernway/shop", "device_id": "d1",
            "round": 1, "kind": "domain", "subject": "fonts.example.com",
            "can_always": true, "asked_at": "", "deadline": utc(NOW + 400)
        }))
        .unwrap()];
        let t = text(&mut a);
        assert!(t.contains("Claude wants to reach fonts.example.com"), "{t}");
        assert!(t.contains("y allow once"), "{t}");
        assert!(t.contains("no by itself in 7m"), "{t}");
        // Just drawn: the key was for something else.
        assert_eq!(a.on_key(Key::Char('y')), Effect::None);
        assert!(text(&mut a).contains("That question changed. Read it again."));
        drawn(&mut a);
        assert!(matches!(
            a.on_key(Key::Char('y')),
            Effect::Answer(_, AskAnswer::Once)
        ));
        assert!(matches!(
            a.on_key(Key::Char('w')),
            Effect::Answer(_, AskAnswer::Always)
        ));
        assert!(matches!(
            a.on_key(Key::Char('n')),
            Effect::Answer(_, AskAnswer::Deny)
        ));
        // A question for this once only has no "always".
        a.asks[0].can_always = false;
        assert!(!text(&mut a).contains("always allow"));
        drawn(&mut a);
        assert_eq!(a.on_key(Key::Char('w')), Effect::None);
        assert!(matches!(
            a.on_key(Key::Char('y')),
            Effect::Answer(_, AskAnswer::Once)
        ));
        // Past its time there is nothing to answer.
        a.now = NOW + 401;
        assert_eq!(a.on_key(Key::Char('y')), Effect::None);
        assert!(text(&mut a).contains("ran out of time"));
    }

    #[test]
    fn enter_looks_inside_and_escape_comes_back() {
        let _h = home::testenv::home("watch-inside");
        let mut a = app();
        assert_eq!(a.on_key(Key::Enter), Effect::Look);
        assert!(text(&mut a).contains("esc back"));
        assert_eq!(a.on_key(Key::Char('?')), Effect::None);
        assert!(text(&mut a).contains("always allow it in this repository"));
        a.on_key(Key::Char('z'));
        assert_eq!(a.on_key(Key::Esc), Effect::Look);
        assert!(a.inside.is_none());
        assert_eq!(a.on_key(Key::Esc), Effect::None);
        assert!(text(&mut a).contains("Press q to leave."));
        assert_eq!(a.on_key(Key::Char('q')), Effect::Leave);
        assert_eq!(a.on_key(Key::Quit), Effect::Leave);
    }

    fn conversation(cursor: &str) -> Conversation {
        serde_json::from_value(serde_json::json!({
            "run_id": "r9", "status": "running", "step": "implement",
            "ticket": "FERN-20", "title": "Sort the size filter", "repo": "fernway/shop",
            "working": true,
            "messages": [
                {"id": "m1", "at": "2027-01-15T08:00:05.000Z", "by_name": "Priya", "text": "Keep the label",
                 "picked_at": "2027-01-15T08:00:09.000Z", "reply": "I'll keep it."},
                {"id": "m2", "at": "2027-01-15T08:00:30.000Z", "by_name": "Priya", "text": "And the icon"}
            ],
            "notes": [
                {"at": "2027-01-15T08:00:01.000Z", "text": "Working on the pull request"},
                {"at": "2027-01-15T07:00:00.000Z", "text": "Wrote the plan"}
            ],
            "cursor": cursor
        }))
        .unwrap()
    }

    #[test]
    fn the_log_is_this_machines_and_what_happened_elsewhere_once() {
        let mut t = Talked::default();
        t.absorb("r9", conversation("2027-01-15T08:00:30.000Z"));
        t.absorb("r9", conversation("2027-01-15T08:00:30.000Z"));
        let l = |s: u32, kind: &str, text: &str| runlog::Line {
            at: format!("2027-01-15T08:00:{s:02}Z"),
            kind: kind.into(),
            text: text.into(),
        };
        let log = [
            l(0, "start", "Round 1 started"),
            l(6, "said", "Priya: Keep the label"),
            l(9, "reply", "I'll keep it."),
            l(40, "step", "Edited a.ts"),
        ];
        let got: Vec<String> = merge(&log, &t, true).into_iter().map(|e| e.text).collect();
        assert_eq!(
            got,
            [
                "Wrote the plan",
                "Round 1 started",
                "Priya: Keep the label",
                "I'll keep it.",
                "Priya: And the icon (queued, not read yet)",
                "Edited a.ts",
            ]
        );
    }

    #[test]
    fn a_run_this_machine_never_held_shows_what_the_server_says() {
        let _h = home::testenv::home("watch-elsewhere");
        let mut a = app();
        a.look(Some("r9".into()));
        assert!(text(&mut a).contains("Reading it from CoderHelm"));
        a.talked
            .absorb("r9", conversation("2027-01-15T08:00:30.000Z"));
        let t = text(&mut a);
        assert!(t.contains("FERN-20  Sort the size filter"), "{t}");
        assert!(t.contains("CoderHelm: I'll keep it."), "{t}");
        assert!(t.contains("Coding"), "{t}");
    }
}
