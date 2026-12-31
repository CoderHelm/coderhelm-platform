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

use std::collections::{HashMap, HashSet};
use std::rc::Rc;
use std::sync::atomic::Ordering;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::time::{Duration, Instant};

use runner_api::asks::{Ask, AskAnswer};
use runner_api::steer::{Conversation, RunRow};

use crate::daemon::Status;
use crate::field::Field;
use crate::form::Key;
use crate::orders::Order;
use crate::runs::{Group, Known, Row, Stage};
use crate::screen::{Event, Screen, Waker};
use crate::steer_cli::{Remote, Talk};
use crate::style::{Line, Paint, Tone};
use crate::view::{self, Entry, Foot, How, Laid, Page, Steps};
use crate::work::{Item, State, What, Work};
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
    /// To a run: the words, whether it reads them at once, and whether Up
    /// may bring them back (never an answer).
    Say(Row, String, bool, bool),
    /// The person interrupts it, and lets it go on.
    Interrupt(Row),
    GoOn(Row),
    Retry(Row),
    /// Starts a ticket on this machine.
    Begin(String),
    /// The person's own tickets.
    Tickets,
    /// What it changed so far, in the person's pager.
    Diff(Row),
    Cancel(Row),
    Start(String),
    Answer(Ask, AskAnswer),
    Move(Row, &'static str),
    /// Opens the run in the person's own Claude, taking it over when it
    /// isn't theirs yet.
    Takeover(Row),
    /// Asks how a run that is with the person goes back.
    GiveBack(Row),
    /// The run looked into changed.
    Look,
}

/// The messages Up and Down go through while one is written: what was sent
/// before, then what is being written now. What a person changes in one
/// stays there until the field closes.
#[derive(Debug, Clone, Default)]
struct Recall {
    texts: Vec<Field>,
    at: usize,
}

impl Recall {
    fn of(repo: &str) -> Recall {
        let mut texts: Vec<Field> = crate::sent::of(repo).iter().map(|t| Field::of(t)).collect();
        texts.push(Field::default());
        Recall {
            at: texts.len() - 1,
            texts,
        }
    }

    /// What was being written when one sent before was brought back.
    fn left(&self) -> Option<Field> {
        let last = self.texts.len().checked_sub(1)?;
        (self.at < last && !self.texts[last].is_blank()).then(|| self.texts[last].clone())
    }

    /// The message before or after the one in `now`, which is kept. At the
    /// ends it stays.
    fn step(&mut self, up: bool, now: Field) -> Field {
        let to = if up {
            self.at.checked_sub(1)
        } else {
            Some(self.at + 1).filter(|i| *i < self.texts.len())
        };
        let Some(to) = to else {
            return now;
        };
        self.texts[self.at] = now;
        self.at = to;
        self.texts[to].clone()
    }
}

/// What the keys mean now.
#[derive(Debug, Clone, Default)]
enum Mode {
    #[default]
    Keys,
    Say(Row, Field),
    /// A ticket to start.
    Begin(Field),
    Cancel(Row),
    Move(Row),
    /// Allowing what this asks for good.
    Always(Ask),
    /// A word to find in the log.
    Find(Field),
}

/// The whole log of the run looked into, over its page.
#[derive(Debug, Clone, Default)]
struct Whole {
    /// The first line shown; `None` follows the newest.
    top: Option<usize>,
    find: String,
    /// The line last found.
    hit: Option<usize>,
    /// It was opened from the list, and goes back there.
    from_list: bool,
}

/// The plan of the run looked into, over its page, and where the page
/// under it was.
#[derive(Debug, Clone, Default)]
struct Plan {
    top: Option<usize>,
    step: Option<String>,
    open: HashSet<String>,
    all: bool,
    /// It was opened from the list, and goes back there.
    from_list: bool,
}

/// What the server told of the run looked into, or of the picked one.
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
                    item: crate::work::elsewhere(&n.text, &n.at, self.notes.len()).map(Rc::new),
                });
            }
        }
        let cursor = c.cursor.clone().max(self.last.cursor.clone());
        self.last = c;
        self.last.cursor = cursor;
    }
}

/// Whether a line of the log says what Claude's own steps show better.
fn told_by_steps(l: &runlog::Line) -> bool {
    match l.kind.as_str() {
        "tool" | "reply" => true,
        "step" => ![
            "Plan task",
            "Works in",
            "Claude",
            "The Claude",
            "Local",
            "No progress",
        ]
        .iter()
        .any(|w| l.text.starts_with(w)),
        _ => false,
    }
}

/// A run's lines: Claude's steps and this machine's own log, and from
/// CoderHelm what this machine didn't do itself (its steps elsewhere,
/// messages not read yet). What was begun is stopped unless it `goes_on`.
fn merge(
    log: &[runlog::Line],
    work: &Work,
    t: &Talked,
    here_now: bool,
    goes_on: bool,
) -> Vec<Entry> {
    // A step whose time isn't known comes when its Claude Code started.
    let starts: Vec<&str> = log
        .iter()
        .filter(|l| l.kind == "step" && l.text.starts_with("Claude Code "))
        .map(|l| l.at.as_str())
        .collect();
    let mut out: Vec<Entry> = log
        .iter()
        .filter(|l| work.items.is_empty() || !told_by_steps(l))
        .map(|l| Entry {
            at: l.at.clone(),
            kind: l.kind.clone(),
            text: l.text.clone(),
            item: None,
        })
        .chain(work.items.iter().map(|i| {
            let at = if i.at.is_empty() {
                let n = i
                    .start
                    .saturating_sub(1)
                    .min(starts.len().saturating_sub(1));
                starts.get(n).map_or(String::new(), |s| s.to_string())
            } else {
                i.at.clone()
            };
            // What a run that is over left open doesn't go on.
            let item = match &i.what {
                What::Tool {
                    state: State::Running,
                    ..
                } if !goes_on => {
                    let mut i = Item::clone(i);
                    if let What::Tool { state, .. } = &mut i.what {
                        *state = State::Stopped;
                    }
                    Rc::new(i)
                }
                _ => i.clone(),
            };
            Entry {
                at,
                item: Some(item),
                ..Default::default()
            }
        }))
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
                item: None,
                text: if m.picked_at.is_empty() {
                    format!("{text} (queued, not read yet)")
                } else {
                    format!("{text} (delivered)")
                },
            });
        }
        // A reply given here is among Claude's steps.
        let reply = runlog::clean(&m.reply);
        if !reply.is_empty() && !log.iter().any(|l| l.kind == "reply" && l.text == reply) {
            out.push(Entry {
                at: m.picked_at.clone(),
                kind: "answer".into(),
                text: reply,
                item: None,
            });
        }
    }
    // To the second: the log has no more, and what comes first there does.
    let sec = |e: &Entry| e.at.get(..19).unwrap_or(&e.at).to_string();
    out.sort_by_cached_key(sec);
    out
}

/// What a layout was made from: another one makes it again.
type Made = (usize, usize, bool, u8, usize, String);
/// The same for a run's steps: the run, its log, its stream, the news.
type Merged = (String, usize, usize, usize, bool, String);

/// The screen's state.
#[derive(Default)]
pub struct App {
    /// The list: one row for each ticket, and the earlier runs of the
    /// tickets in `unfolded`.
    pub rows: Vec<Row>,
    /// Every run.
    every: Vec<Row>,
    unfolded: HashSet<String>,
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
    /// Claude's steps of the run `reads` names, with `log`.
    work: Work,
    reads: String,
    /// `work` has that run's steps too, not only its log.
    reads_work: bool,
    /// Those steps as entries, made again when `merged` changes.
    entries: Rc<Vec<Entry>>,
    merged: Option<Merged>,
    /// The first line of the steps shown; `None` follows the newest.
    top: Option<usize>,
    /// The picked step, and the ones opened ([`Entry::id`]).
    step: Option<String>,
    open: HashSet<String>,
    all: bool,
    /// The step to keep on its row while others change size.
    hold: Option<(String, usize)>,
    whole: Option<Whole>,
    plan: Option<Plan>,
    laid: Rc<Laid>,
    made: Option<Made>,
    /// Counts what else changes the steps (a word from CoderHelm).
    news: usize,
    /// Lines the steps have on the screen.
    area: usize,
    tick: usize,
    server: String,
    /// CoderHelm's row of the run looked into, when it isn't in the list.
    other: Option<RunRow>,
    /// What was sent before, while a message is written.
    recall: Recall,
    /// Texts begun or not sent, by run, and whether each is an answer.
    drafts: HashMap<String, (Field, bool)>,
    /// The open field answers its run's question, or did at any time since
    /// it opened: its text is never kept.
    private: bool,
    /// Messages CoderHelm took, and when: each is kept for Up only once
    /// rows asked for after that say that its run asks nothing.
    taken: Vec<(Row, String, Instant)>,
    /// The last key that went into a field.
    typed: Option<Instant>,
    /// The questions on the screen and since when ([`App::read`]).
    seen: HashMap<String, Instant>,
    /// When the pick last left its run by itself (the run went away).
    slid: Option<Instant>,
}

/// How long a question is on the screen before a key answers it, so a key
/// pressed for something else never does.
pub(crate) const READ_FIRST: Duration = Duration::from_millis(400);

/// Whether `k` can be part of a text, or its end.
fn of_a_text(k: &Key) -> bool {
    matches!(k, Key::Char(_) | Key::Space | Key::Enter | Key::Tab)
}

/// Whether what is said to a run answers a question of its own. That is for
/// this run alone and can be anything, so it is never kept for another.
fn answers(r: &Row) -> bool {
    !r.questions.is_empty() || (r.stage == Stage::NeedsYou && r.state != "interrupted")
}

impl App {
    fn index(&self) -> Option<usize> {
        self.rows.iter().position(|r| r.run_id == self.picked)
    }

    /// The run the keys act on: the one looked into, else the picked one.
    fn row(&self) -> Option<Row> {
        match &self.inside {
            Some(id) => self
                .every
                .iter()
                .find(|r| r.run_id == *id)
                .cloned()
                .or_else(|| {
                    // A run this machine never held: what the server says.
                    let says = self.other.as_ref().filter(|r| r.run_id == *id);
                    (self.talked.run == *id && !self.talked.last.run_id.is_empty())
                        .then(|| view::elsewhere(&self.talked.last, says, &self.server, self.now))
                }),
            None => self.index().map(|i| self.rows[i].clone()),
        }
    }

    /// Whether a text for `run` is no answer as the run stands now. One that
    /// isn't in the list any more could have asked anything.
    fn no_answer(&self, run: &str) -> bool {
        self.every
            .iter()
            .find(|r| r.run_id == run)
            .is_some_and(|r| !answers(r))
            || self.other.as_ref().is_some_and(|r| {
                r.run_id == run && r.status != "needs_input" && r.questions.is_empty()
            })
    }

    /// Holds a message for Up, unless it was an answer (`keep`, from when it
    /// went). The rows known now can be older than the run's question.
    fn sent(&mut self, r: &Row, text: &str, keep: bool, at: Instant) {
        if keep {
            self.taken.push((r.clone(), text.to_string(), at));
        }
    }

    /// CoderHelm's rows, asked for at `asked`: what was taken before that is
    /// kept, or was an answer. Without such rows nothing is kept.
    fn learned(&mut self, every: Vec<Row>, asked: Instant) {
        self.set_rows(every);
        let (known, later) = std::mem::take(&mut self.taken)
            .into_iter()
            .partition(|(_, _, at)| *at <= asked);
        self.taken = later;
        for (r, text, _) in known {
            if self.no_answer(&r.run_id) {
                crate::sent::keep(&r.repo, &text);
            }
        }
    }

    /// What a run says of itself comes before its row does: one that waits
    /// for an answer makes every text for it one.
    fn heard(&mut self, run: &str, c: Conversation) {
        if c.status == "needs_input" {
            self.private |= matches!(&self.mode, Mode::Say(r, _) if r.run_id == run);
            self.taken.retain(|(r, _, _)| r.run_id != run);
            if let Some((_, private)) = self.drafts.get_mut(run) {
                *private = true;
            }
        }
        self.talked.absorb(run, c);
        self.news += 1;
    }

    /// Keeps a message that didn't go, for the next `s`.
    fn not_sent(&mut self, r: &Row, text: &str, keep: bool, at: Instant) {
        if self.drafts.contains_key(&r.run_id) {
            // Another one is begun already: Up brings this one back.
            return self.sent(r, text, keep, at);
        }
        self.drafts
            .insert(r.run_id.clone(), (Field::of(text), !keep));
    }

    fn say_note(&mut self, tone: Tone, text: impl Into<String>) {
        self.note = Some((tone, text.into(), Instant::now()));
    }

    /// New rows: the pick stays on its run, else on its ticket, or goes to
    /// its neighbour.
    pub fn set_rows(&mut self, every: Vec<Row>) {
        self.every = every;
        if let Mode::Say(r, _) = &self.mode {
            self.private |= !self.no_answer(&r.run_id);
        }
        self.fold();
    }

    fn fold(&mut self) {
        let was = self.index().unwrap_or(0);
        self.rows = runs::by_ticket(&self.every, &self.unfolded);
        if self.index().is_none() {
            let of = |r: &&Row| r.run_id == self.picked;
            let ticket = self.every.iter().find(of).map(|r| r.ticket.clone());
            let same = |r: &&Row| {
                ticket
                    .as_ref()
                    .is_some_and(|t| r.ticket.eq_ignore_ascii_case(t))
            };
            if let Some(id) = self.rows.iter().find(same).map(|r| r.run_id.clone()) {
                self.slid = Some(Instant::now());
                self.picked = id;
            }
        }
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
            self.talked = Talked::default();
            self.top = None;
            self.step = None;
            self.open.clear();
            self.all = false;
            self.made = None;
        }
        if run.is_none() {
            self.whole = None;
            self.plan = None;
        }
        self.inside = run;
        Effect::Look
    }

    /// The first line on the screen, of the steps or of the whole log.
    fn first_line(&self) -> usize {
        let last = self.laid.lines.len().saturating_sub(self.area);
        let top = match &self.whole {
            Some(w) => w.top,
            None => self.top,
        };
        top.unwrap_or(last).min(last)
    }

    fn step_at(&self) -> Option<usize> {
        let id = self.step.as_ref()?;
        self.laid.ids.iter().position(|i| i == id)
    }

    /// Moves the mark one step, and the screen with it. Inside a step
    /// longer than the screen it moves by lines.
    fn step_by(&mut self, up: bool) {
        let laid = self.laid.clone();
        let (h, top) = (self.area.max(1), self.first_line());
        let n = laid.spans.len();
        if n == 0 {
            return;
        }
        let to = match self.step_at() {
            // The first press marks the newest step on the screen.
            None => laid.spans.iter().rposition(|s| s.0 < top + h),
            Some(i) => {
                let (a, b) = laid.spans[i];
                if up && a < top {
                    self.top = Some(top.saturating_sub(3).max(a));
                    return;
                }
                if !up && b > top + h {
                    self.top = Some((top + 3).min(b - h));
                    return;
                }
                if up {
                    Some(i.saturating_sub(1))
                } else if i + 1 < n {
                    Some(i + 1)
                } else if self.plan.is_some() {
                    return;
                } else {
                    // Past the newest: it follows again.
                    self.step = None;
                    self.top = None;
                    return;
                }
            }
        };
        let i = to.unwrap_or(n - 1);
        self.step = Some(laid.ids[i].clone());
        let (a, b) = laid.spans[i];
        self.top = Some(if a < top {
            if b - a > h {
                b - h
            } else {
                a
            }
        } else if b > top + h {
            a.min(b - h)
        } else {
            top
        });
    }

    /// Scrolls by lines; at the end it follows again.
    fn scroll(&mut self, by: isize) {
        let last = self.laid.lines.len().saturating_sub(self.area);
        let to = self.first_line().saturating_add_signed(by);
        let to = (to < last).then_some(to);
        match &mut self.whole {
            Some(w) => w.top = to,
            // A plan has no newest line to follow.
            None if self.plan.is_some() => {
                self.top = Some(to.unwrap_or(last));
                self.step = None;
            }
            None => {
                self.top = to;
                self.step = None;
            }
        }
    }

    /// Opens or closes the marked step, or the newest that opens.
    fn open_step(&mut self) {
        let laid = self.laid.clone();
        let top = self.first_line();
        let seen = |i: &usize| {
            let (a, _) = laid.spans[*i];
            laid.opens[*i] && a >= top && a < top + self.area.max(1)
        };
        let i = match self.step_at() {
            Some(i) => i,
            None => match (0..laid.spans.len()).rev().find(seen) {
                Some(i) => i,
                None => return self.say_note(Tone::Dim, "Nothing here opens."),
            },
        };
        let id = laid.ids[i].clone();
        self.step = Some(id.clone());
        if !laid.opens[i] {
            let of = if self.plan.is_some() { "task" } else { "step" };
            return self.say_note(Tone::Dim, format!("That is all there is of this {of}."));
        }
        self.hold = Some((id.clone(), laid.spans[i].0.saturating_sub(top)));
        if self.all {
            // One of many open ones: the others stay as they are.
            self.open = laid.ids.iter().cloned().collect();
            self.all = false;
        }
        if !self.open.remove(&id) {
            self.open.insert(id);
        }
    }

    fn open_all(&mut self) {
        let top = self.first_line();
        let i = self
            .step_at()
            .or_else(|| self.laid.spans.iter().position(|s| s.0 >= top));
        // What follows the newest goes on doing so.
        if let (Some(i), true) = (i, self.top.is_some()) {
            let row = self.laid.spans[i].0.saturating_sub(top);
            self.hold = Some((self.laid.ids[i].clone(), row));
        }
        self.all = !self.all;
        self.open.clear();
    }

    /// Goes to the next line of the log with the word in it.
    fn find_next(&mut self) {
        let laid = self.laid.clone();
        let (h, n) = (self.area.max(1), laid.lines.len());
        let Some(w) = &mut self.whole else { return };
        let word = w.find.to_lowercase();
        let from = w.hit.map_or(0, |i| i + 1);
        let hit = (0..n)
            .map(|i| (from + i) % n)
            .find(|i| laid.lines[*i].plain().to_lowercase().contains(&word));
        match hit {
            Some(i) => {
                w.hit = Some(i);
                w.top = Some(i.saturating_sub(h / 3).min(n.saturating_sub(h)));
            }
            None => {
                let t = format!("\"{}\" isn't in this log.", w.find);
                w.find.clear();
                self.say_note(Tone::Dim, t);
            }
        }
    }

    /// A key while the whole log is on the screen: q and Esc go back.
    fn log_key(&mut self, k: Key) -> Effect {
        let page = self.area.saturating_sub(1).max(1) as isize;
        match k {
            Key::Quit => return Effect::Leave,
            Key::Esc | Key::Char('q' | 'Q' | 'l') | Key::Left | Key::Backspace => {
                self.made = None;
                let back = self.whole.take().is_some_and(|w| w.from_list);
                if back {
                    return self.look(None);
                }
            }
            Key::Up | Key::Char('k') => self.scroll(-1),
            Key::Down | Key::Char('j') | Key::Enter => self.scroll(1),
            Key::PageUp | Key::Char('b') => self.scroll(-page),
            Key::PageDown | Key::Space => self.scroll(page),
            Key::Home | Key::Char('g') => self.scroll(isize::MIN),
            Key::End | Key::Char('G') => self.scroll(isize::MAX),
            Key::Char('/') => self.mode = Mode::Find(Field::default()),
            Key::Char('n') if self.whole.as_ref().is_some_and(|w| !w.find.is_empty()) => {
                self.find_next()
            }
            Key::Char('?') => self.help = true,
            Key::Char('L') => {
                if let Some(r) = self.row() {
                    return Effect::Copy(r.link);
                }
            }
            _ => {}
        }
        Effect::None
    }

    /// Puts the plan of the run looked into over its page.
    fn open_plan(&mut self, r: &Row, from_list: bool) {
        self.plan = Some(Plan {
            top: self.top.take(),
            step: self.step.take(),
            open: std::mem::take(&mut self.open),
            all: std::mem::take(&mut self.all),
            from_list,
        });
        self.top = Some(0);
        // It opens on the task the run is at.
        let at = r
            .plan
            .iter()
            .find(|t| !t.done && t.id == r.task)
            .or_else(|| r.plan.iter().find(|t| !t.done))
            .or(r.plan.first());
        if let Some(t) = at {
            self.step = Some(t.id.clone());
            self.hold = Some((t.id.clone(), 6));
        }
        self.made = None;
    }

    fn close_plan(&mut self) -> Effect {
        let Some(p) = self.plan.take() else {
            return Effect::None;
        };
        (self.top, self.step, self.open, self.all) = (p.top, p.step, p.open, p.all);
        self.made = None;
        if p.from_list {
            return self.look(None);
        }
        Effect::None
    }

    pub fn on_paste(&mut self, s: &str) {
        if let Mode::Say(_, t) | Mode::Begin(t) | Mode::Find(t) = &mut self.mode {
            self.typed = Some(Instant::now());
            t.put(s.trim_end_matches(['\n', '\r']));
        }
    }

    /// The questions the keys would answer now.
    fn questions(&self) -> Vec<String> {
        match &self.mode {
            Mode::Cancel(r) => vec![format!("cancel {}", r.run_id)],
            Mode::Move(r) => vec![format!("move {}", r.run_id)],
            Mode::Always(a) => vec![format!("always {}", a.ask_id)],
            Mode::Say(..) | Mode::Begin(_) | Mode::Find(_) => Vec::new(),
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
        self.seen.get(question).is_some_and(long)
            && self.slid.as_ref().is_none_or(long)
            && self.typed.as_ref().is_none_or(long)
    }

    /// One key.
    pub fn on_key(&mut self, k: Key) -> Effect {
        // A key typed before a question could be read isn't its answer.
        if !matches!(
            self.mode,
            Mode::Keys | Mode::Say(..) | Mode::Begin(_) | Mode::Find(_)
        ) && !matches!(k, Key::Esc | Key::Quit)
            && !self.questions().iter().all(|q| self.read(q))
        {
            return Effect::None;
        }
        // Letters right after a text's end belong to it: the rest of a paste
        // the terminal didn't mark, or of what was typed on.
        if matches!(self.mode, Mode::Keys)
            && of_a_text(&k)
            && self.typed.is_some_and(|t| t.elapsed() < READ_FIRST)
        {
            self.typed = Some(Instant::now());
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
                self.typed = Some(Instant::now());
                match k {
                    Key::Esc | Key::Quit if t.is_blank() && self.recall.left().is_none() => {
                        self.say_note(Tone::Dim, "Nothing sent.")
                    }
                    Key::Esc | Key::Quit => {
                        self.say_note(Tone::Dim, "Not sent. s puts back what you wrote.");
                        let t = self.recall.left().unwrap_or(t);
                        self.drafts.insert(r.run_id, (t, self.private));
                    }
                    Key::Enter | Key::Now => match runner_api::steer::check(&t.string()) {
                        Ok(text) => {
                            // An older one goes: what was begun waits for `s`.
                            if let Some(t) = self.recall.left() {
                                self.drafts.insert(r.run_id.clone(), (t, self.private));
                            }
                            let keep = !self.private && self.no_answer(&r.run_id);
                            return Effect::Say(r, text, k == Key::Now, keep);
                        }
                        Err(_) if t.string().trim().is_empty() => {
                            self.say_note(Tone::Dim, "Nothing sent.")
                        }
                        Err(e) => {
                            self.say_note(Tone::Bad, e);
                            self.mode = Mode::Say(r, t);
                        }
                    },
                    Key::Up | Key::Down => {
                        let t = self.recall.step(k == Key::Up, t);
                        self.mode = Mode::Say(r, t);
                    }
                    k => {
                        t.on_key(&k);
                        self.mode = Mode::Say(r, t);
                    }
                }
                return Effect::None;
            }
            Mode::Begin(mut t) => {
                self.typed = Some(Instant::now());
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
            Mode::Find(mut t) => {
                match k {
                    Key::Esc | Key::Quit => {}
                    Key::Enter => {
                        let word = t.string().trim().to_string();
                        if let (Some(w), false) = (&mut self.whole, word.is_empty()) {
                            w.find = word;
                            w.hit = None;
                            self.find_next();
                        }
                    }
                    k => {
                        t.on_key(&k);
                        self.mode = Mode::Find(t);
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
            Mode::Always(a) => {
                let open = self.asks.iter().any(|x| x.ask_id == a.ask_id)
                    && a.answer_at(&utc(self.now)) == AskAnswer::Pending;
                return match k {
                    Key::Char('y' | 'Y') if open => Effect::Answer(a, AskAnswer::Always),
                    Key::Char('y' | 'Y') => {
                        self.say_note(Tone::Need, "That question is over. Nothing was allowed.");
                        Effect::None
                    }
                    _ => {
                        self.say_note(Tone::Dim, "Nothing allowed. The question is still open.");
                        Effect::None
                    }
                };
            }
        }
        if self.whole.is_some() {
            return self.log_key(k);
        }
        match (&k, self.inside.is_some()) {
            (Key::Quit | Key::Char('q' | 'Q'), _) => return Effect::Leave,
            // People press Esc more than once to get out of something: only
            // q leaves.
            (Key::Esc, false) => {
                self.say_note(Tone::Dim, "Press q to leave. Your runs go on.");
                return Effect::None;
            }
            (Key::Esc | Key::Left | Key::Backspace, true) if self.plan.is_some() => {
                return self.close_plan()
            }
            (Key::Esc | Key::Left | Key::Backspace, true) => return self.look(None),
            (Key::Char('+'), false) => {
                self.mode = Mode::Begin(Field::default());
                return Effect::None;
            }
            (Key::Tab, _) => return Effect::Tickets,
            (Key::Char('?'), _) => {
                self.help = true;
                return Effect::None;
            }
            (Key::Up | Key::Char('k') | Key::Down | Key::Char('j'), false)
                if self.rows.len() == 1 =>
            {
                self.say_note(
                    Tone::Dim,
                    "This is the only run. Press enter to look inside.",
                );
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
            // On a run that is with the person, g gives it back.
            (Key::Char('g'), _) if self.row().is_some_and(|r| r.group == Group::WithYou) => {}
            (Key::Home | Key::Char('g'), false) => {
                self.pick(0);
                return Effect::None;
            }
            (Key::End | Key::Char('G'), false) => {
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
                self.step_by(true);
                return Effect::None;
            }
            (Key::Down | Key::Char('j'), true) => {
                self.step_by(false);
                return Effect::None;
            }
            (Key::Enter | Key::Right, true) => {
                self.open_step();
                return Effect::None;
            }
            (Key::Char('e'), true) => {
                self.open_all();
                return Effect::None;
            }
            (Key::PageUp, true) => {
                self.scroll(-(self.area.saturating_sub(1).max(1) as isize));
                return Effect::None;
            }
            (Key::PageDown | Key::Space, true) => {
                self.scroll(self.area.saturating_sub(1).max(1) as isize);
                return Effect::None;
            }
            (Key::Home | Key::Char('g'), true) => {
                self.scroll(isize::MIN);
                return Effect::None;
            }
            (Key::End | Key::Char('G'), true) => {
                self.scroll(isize::MAX);
                return Effect::None;
            }
            _ => {}
        }
        let Some(r) = self.row() else {
            return Effect::None;
        };
        if self.plan.is_some() {
            // The run's own keys come back with its page.
            return match k {
                Key::Char('v') => self.close_plan(),
                Key::Char('L') => Effect::Copy(r.link),
                _ => Effect::None,
            };
        }
        let key = match k {
            Key::Enter | Key::Right => "enter",
            Key::Char('e') => "e",
            Key::Char('s') => "s",
            Key::Char('i') => "i",
            Key::Char('c') => "c",
            Key::Char('r') => "r",
            Key::Char('d') => "d",
            Key::Char('t') => "t",
            Key::Char('g') => "g",
            Key::Char('x') => "x",
            Key::Char('o') => "o",
            Key::Char('p') => "p",
            Key::Char('l') => "l",
            Key::Char('v') => "v",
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
                    "{} isn't working on this machine, so it can't be taken over here.",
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
                "s" if r.group == Group::Working => {
                    format!("{} is being cancelled, so it reads nothing more.", r.ticket)
                }
                "s" => format!("{} is over: it reads no messages.", r.ticket),
                "v" => format!("{} has no plan on this machine.", r.ticket),
                "x" => format!("{} isn't working.", r.ticket),
                "m" => format!("{} can't move any more: its coding started.", r.ticket),
                "e" => format!("This is the only run {} had.", r.ticket),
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
            ("e", _) => {
                let k = r.ticket.to_lowercase();
                if !self.unfolded.remove(&k) {
                    self.unfolded.insert(k);
                }
                self.fold();
            }
            ("s", _) => {
                let (t, private) = self.drafts.remove(&r.run_id).unwrap_or_default();
                self.private = private || answers(&r) || !self.no_answer(&r.run_id);
                self.recall = Recall::of(&r.repo);
                self.mode = Mode::Say(r, t);
            }
            ("i", _) => return Effect::Interrupt(r),
            ("c", _) => return Effect::GoOn(r),
            ("r", _) => return Effect::Retry(r),
            ("d", _) => return Effect::Diff(r),
            ("x", _) => self.mode = Mode::Cancel(r),
            ("t", _) => return Effect::Takeover(r),
            ("g", _) => return Effect::GiveBack(r),
            ("m", _) => self.mode = Mode::Move(r),
            ("o", _) => return Effect::Open(r.link),
            ("p", _) => return Effect::Open(r.pr_url),
            ("l", _) => {
                let from_list = self.inside.is_none();
                let e = self.look(Some(r.run_id));
                self.whole = Some(Whole {
                    from_list,
                    ..Default::default()
                });
                self.made = None;
                return e;
            }
            ("v", _) => {
                let from_list = self.inside.is_none();
                let e = self.look(Some(r.run_id.clone()));
                self.open_plan(&r, from_list);
                return e;
            }
            ("L", _) => return Effect::Copy(r.link),
            ("y", Some(a)) => return Effect::Answer(a, AskAnswer::Once),
            ("w", Some(a)) => self.mode = Mode::Always(a),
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
                text: t.clone(),
                hints: {
                    let mut v = if r.since > 0 && r.state == "interrupted" {
                        vec![("enter", "send and go on"), ("esc", "it keeps waiting")]
                    } else if r.since > 0 && r.state == "running" {
                        vec![
                            ("enter", "after this step"),
                            ("ctrl-s", "now"),
                            ("esc", "don't send"),
                        ]
                    } else {
                        vec![("enter", "send"), ("esc", "don't send")]
                    };
                    if self.recall.texts.len() > 1 {
                        v.push(("up", "sent before"));
                    }
                    v
                },
            },
            Mode::Begin(t) => Foot::Input {
                ask: "Start which ticket".into(),
                text: t.clone(),
                hints: vec![
                    ("enter", "start it on this machine"),
                    ("esc", "don't start"),
                ],
            },
            Mode::Find(t) => Foot::Input {
                ask: "Find".into(),
                text: t.clone(),
                hints: vec![("enter", "find"), ("esc", "don't")],
            },
            Mode::Cancel(r) => Foot::Confirm {
                ask: runs::cancel_words(r),
                hints: vec![("y", "cancel the run"), ("n", "keep going")],
            },
            Mode::Always(a) => Foot::Confirm {
                ask: format!(
                    "Allow {} in every run of {} from now on?",
                    crate::style::clean(&a.subject),
                    a.repo
                ),
                hints: vec![("y", "always allow it"), ("n", "not that")],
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
        // What the picked run does, on the list too.
        let shown = self.row();
        let entries = match &shown {
            Some(r) if self.reads == r.run_id || self.talked.run == r.run_id => self.entries_of(r),
            _ => Rc::default(),
        };
        let doing = shown
            .as_ref()
            .filter(|r| self.reads == r.run_id)
            .and_then(|r| self.now_words(r));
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
            wide: 0,
            p,
            steps: &entries,
            doing: doing.as_ref(),
        };
        if self.help {
            return view::help_page(&g, &mut self.help_at);
        }
        let Some(id) = &self.inside else {
            return view::list_page(&g);
        };
        let r = shown.unwrap_or_else(|| Row {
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
        let live = r.since > 0;
        let whole = self.whole.is_some();
        let over = match (whole, &self.plan) {
            (true, _) => 1,
            // Which tasks are done changes it too.
            (_, Some(_)) => 2 + (r.tasks_done % 200) as u8,
            _ => 0,
        };
        let sw = if over > 0 {
            w.saturating_sub(1).max(1)
        } else {
            view::steps_width(w, &r)
        };
        let made: Made = (
            sw,
            self.news + self.log.len(),
            live,
            over,
            self.work.version as usize,
            format!("{}{}", self.all, self.open.len()),
        );
        if self.made.as_ref() != Some(&made) {
            let how = How {
                w: sw,
                plan: &r.plan,
                open: &self.open,
                all: self.all || whole,
                times: whole,
                live,
            };
            self.laid = Rc::new(if self.plan.is_some() {
                view::lay_plan(&r, &self.open, self.all, sw, &p)
            } else {
                view::lay(&entries, &how, &p)
            });
            self.made = Some(made);
        }
        let laid = self.laid.clone();
        if let Some((id, row)) = self.hold.take() {
            if let Some(i) = laid.ids.iter().position(|x| *x == id) {
                self.top = Some(laid.spans[i].0.saturating_sub(row));
            }
        }
        let (lines, area) = match &self.whole {
            None if self.plan.is_some() => view::plan_page(
                &g,
                &r,
                &laid,
                self.top.unwrap_or(0),
                self.step_at(),
                self.all,
            ),
            Some(l) => view::log_page(&g, &r, &laid, l.top, &l.find),
            None => view::run_page(
                &g,
                &r,
                &Steps {
                    laid: &laid,
                    top: self.top,
                    picked: self.step_at(),
                    all: self.all,
                },
            ),
        };
        self.area = area;
        lines
    }

    /// A run's steps, made again only when something new came.
    fn entries_of(&mut self, r: &Row) -> Rc<Vec<Entry>> {
        let live = r.since > 0;
        let new: Merged = (
            r.run_id.clone(),
            self.log.len(),
            self.work.version as usize,
            self.news,
            live,
            r.state.clone(),
        );
        if self.merged.as_ref() != Some(&new) {
            // What was read of another run isn't this one's.
            let (log, work): (&[runlog::Line], &Work) = if self.reads == r.run_id {
                (&self.log, &self.work)
            } else {
                (&[], &Work::default())
            };
            let nothing = Talked::default();
            let talked = if self.talked.run == r.run_id {
                &self.talked
            } else {
                &nothing
            };
            let goes_on = live && r.state != "interrupted";
            self.entries = Rc::new(merge(log, work, talked, live, goes_on));
            self.merged = Some(new);
        }
        self.entries.clone()
    }

    /// Whether the picked run is held on this machine now.
    fn works_here(&self) -> bool {
        self.row().is_some_and(|r| r.since > 0)
    }

    /// What a run here does now, and for how many seconds.
    fn now_words(&self, r: &Row) -> Option<(String, u64)> {
        if r.since == 0 || r.group != Group::Working {
            return None;
        }
        let secs = |at: &str| {
            chrono::DateTime::parse_from_rfc3339(at)
                .map_or(0, |t| (self.now - t.timestamp()).max(0) as u64)
        };
        let sec = |s: &str| s.get(..19).unwrap_or(s).to_string();
        // Before Claude starts, and after it, the runner says what it does.
        let last = self
            .log
            .iter()
            .rev()
            .find(|l| matches!(l.kind.as_str(), "prep" | "start"));
        if let Some(l) = last {
            let newer = match self.work.last_at.as_str() {
                "" => self.work.items.is_empty() && self.work.doing.is_empty(),
                at => sec(&l.at) > sec(at),
            };
            if newer {
                let what = match (l.kind.as_str(), r.action.is_empty()) {
                    // How far it has come, when the runner says.
                    ("prep", false) if r.action.starts_with(&l.text) => r.action.clone(),
                    ("prep", _) => l.text.clone(),
                    (_, false) => r.action.clone(),
                    _ => "Getting ready".to_string(),
                };
                return Some((what, secs(&l.at)));
            }
        }
        if self.work.doing.is_empty() {
            let what = if r.action.is_empty() {
                r.said.words.clone()
            } else {
                r.action.clone()
            };
            return Some((what, 0));
        }
        let mut what = self.work.doing.clone();
        if let n @ 2.. = self.work.at_once() {
            what.push_str(&format!(", and {} more at once", n - 1));
        }
        Some((what, secs(&self.work.doing_at)))
    }

    /// Reads this machine's files again.
    fn read_here(&mut self, known: &Known) {
        self.now = chrono::Utc::now().timestamp();
        self.status = crate::daemon::read_status();
        self.set_rows(runs::rows_with(known));
        self.read_steps();
    }

    /// Reads on in the run looked into, or the picked one: all of it while
    /// it works, else only its log, so the mark moves at once past a run
    /// with a long stream.
    fn read_steps(&mut self) {
        let (id, work) = match &self.inside {
            Some(id) => (id.clone(), true),
            None if self.picked.is_empty() => return,
            None => (self.picked.clone(), self.works_here()),
        };
        if self.reads != id || (work && !self.reads_work) {
            self.log.clear();
            self.log_at = 0;
            self.work = Work::default();
            self.made = None;
            self.merged = None;
            self.reads_work = work;
            self.reads.clone_from(&id);
        }
        let (lines, at) = runlog::read_from(&id, self.log_at);
        self.log_at = at;
        self.log.extend(lines);
        if self.reads_work {
            self.work.read(&id);
        }
    }
}

// ── The news from CoderHelm ────────────────────────────────────────────

/// From the thread beside the screen.
enum News {
    /// The server's rows, that of a run looked into which isn't among them,
    /// and when they were asked for.
    Known(Known, Option<Box<RunRow>>, Instant),
    Asks(Vec<Ask>),
    Talk(String, Box<Conversation>),
    /// A run that can't be read: why.
    NoTalk(String, String),
    /// A key's answer.
    Did(Tone, String),
    /// A message to a run: its words, whether they may be kept, and what
    /// CoderHelm says or why it didn't go.
    Said(Box<Row>, String, bool, Result<String, String>, Instant),
}

/// To it.
enum Want {
    /// The run looked into.
    Look(Option<String>),
    /// The picked run on the list, when it works elsewhere.
    Glance(Option<String>),
    /// Something here changed: ask again now.
    Again,
}

/// How often the server is asked while something goes on, and otherwise.
const BUSY: Duration = Duration::from_secs(20);
const IDLE: Duration = Duration::from_secs(60);
const ASKS: Duration = Duration::from_secs(4);
const TALK: Duration = Duration::from_secs(2);
const GLANCE: Duration = Duration::from_secs(5);
/// How long the mark rests on a run before CoderHelm is asked about it.
const RESTS: Duration = Duration::from_millis(400);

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
    let mut every = TALK;
    let mut had_asks = false;
    let due = |at: Option<Instant>, every: Duration| at.is_none_or(|t| t.elapsed() >= every);
    let mut elsewhere = false;
    loop {
        match rx.recv_timeout(Duration::from_secs(1)) {
            Ok(want @ (Want::Look(_) | Want::Glance(_))) => {
                (look, every) = match want {
                    Want::Glance(run) => (run, GLANCE),
                    Want::Look(run) => (run, TALK),
                    Want::Again => unreachable!("matched above"),
                };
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
            if due(last_talk, every) {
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
                    | "finishing"
                    | "reviewing"
                    | "checking"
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
            crate::handover::refresh(last_known.is_none());
            last_known = Some(Instant::now());
            let known = runs::known();
            let mut ids: Vec<String> = here
                .iter()
                .filter(|e| {
                    !known
                        .get(&e.run_id)
                        .is_some_and(|k| runs::settled(&k.status))
                })
                .map(|e| e.run_id.clone())
                .collect();
            let inside = look.as_ref().filter(|_| every == TALK);
            let other = inside.filter(|id| !here.iter().any(|e| e.run_id == **id));
            // First: only so many are answered.
            ids.splice(0..0, other.cloned());
            let asked = Instant::now();
            if let Ok(rows) = r.runs_of(&ids) {
                let other = rows.iter().find(|r| Some(&r.run_id) == other);
                elsewhere = rows
                    .iter()
                    .any(|r| (r.mine || Some(r) == other) && r.status == "running");
                let other = other.cloned().map(Box::new);
                tell.send(News::Known(runs::learn(&rows, true), other, asked));
            }
        }
    }
}

/// Whether the run waits for an answer now, also when that can't be read.
fn asks_now(r: &Remote, run: &str) -> bool {
    r.runs_of(&[run.to_string()]).map_or(true, |rows| {
        rows.iter()
            .any(|x| x.run_id == run && (x.status == "needs_input" || !x.questions.is_empty()))
    })
}

/// Does what a key asked, on its own thread; the answer comes back as a
/// note.
fn act(r: Option<Remote>, e: Effect, tell: Tell, again: Option<Sender<Want>>) {
    std::thread::spawn(move || {
        let (tone, said) = match &e {
            Effect::Open(link) => {
                if crate::notify::open(link) {
                    (Tone::Dim, "Opened in your browser.".to_string())
                } else {
                    // Nothing here opens it: the link itself, to select.
                    (Tone::Text, link.clone())
                }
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
                // Its answer can end the question, and rows read after that
                // say nothing of it: so it is asked for before, too.
                let calm = !matches!(&e, Effect::Say(row, ..) if asks_now(r, &row.run_id));
                let done = match &e {
                    Effect::Say(row, text, now, _) => {
                        crate::steer_cli::tell(r, &row.run_id, text, *now, row.since > 0)
                    }
                    Effect::Retry(row) => r
                        .retry(&row.run_id, "")
                        .map(|_| format!("Trying {} again.", row.ticket))
                        .map_err(|(why, _)| why),
                    Effect::Begin(ticket) => r.start(ticket).map(|a| a.said),
                    Effect::Cancel(row) => r
                        .cancel(&row.run_id)
                        .map(|_| format!("Cancelling {}.", row.ticket))
                        .map_err(|(why, _)| why),
                    Effect::Answer(ask, answer) => r.answer(ask, *answer),
                    Effect::Move(row, to) => {
                        crate::moves::move_run(r, &row.run_id, &row.ticket, to)
                    }
                    _ => return,
                };
                if let Effect::Say(row, text, _, keep) = e {
                    let at = Instant::now();
                    if let (Ok(_), Some(a)) = (&done, again) {
                        let _ = a.send(Want::Again);
                    }
                    tell.send(News::Said(Box::new(row), text, keep && calm, done, at));
                    return;
                }
                match done {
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
    let n = |s: Stage| rows.iter().filter(|r| r.stage == s).count();
    match (n(Stage::NeedsYou), n(Stage::Working)) {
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
    let mut rests = (String::new(), Instant::now());
    let mut glance: Option<String> = None;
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
                .any(|r| r.stage == Stage::Working && r.since > 0);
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
                e @ (Effect::Takeover(_) | Effect::GiveBack(_)) => {
                    use crate::take_session::{give_back, open, From, Outcome};
                    s.leave();
                    let (r, done) = match e {
                        Effect::GiveBack(r) => (r.clone(), give_back(&r.run_id)),
                        Effect::Takeover(r) => (r.clone(), open(&r.run_id, From::Screen)),
                        _ => continue,
                    };
                    if !s.enter() {
                        break;
                    }
                    match done {
                        Outcome::GivenBack => app.say_note(
                            Tone::Good,
                            format!(
                                "{} is back with CoderHelm. Press t on it to take it over again.",
                                r.ticket
                            ),
                        ),
                        Outcome::NotTheirs(said) => app.say_note(Tone::Text, said),
                        Outcome::Kept => {
                            app.say_note(Tone::Text, format!("{} stays yours.", r.ticket))
                        }
                        Outcome::NotOpened(why) => app.say_note(Tone::Bad, why),
                    }
                    ask(Want::Again);
                    app.read_here(&known);
                }
                Effect::Tickets => {
                    let Some(r) = &remote else {
                        app.say_note(
                            Tone::Bad,
                            "This machine isn't set up for CoderHelm. Run: coderhelm setup",
                        );
                        continue;
                    };
                    if crate::tickets_view::on(&mut s, r, "") == crate::tickets_view::Left::Quit {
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
                    if !s.enter_anew() {
                        break;
                    }
                    if let Err(why) = shown {
                        app.say_note(Tone::Dim, why);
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
        // Claude's next step shows as soon as it is written.
        app.read_steps();
        // A picked run that works elsewhere has its news at CoderHelm.
        if app.inside.is_some() {
            glance = None;
        } else {
            if rests.0 != app.picked {
                rests = (app.picked.clone(), Instant::now());
            }
            let away = app
                .row()
                .filter(|r| r.since == 0 && !matches!(r.stage, Stage::Ended | Stage::WithYou))
                .map(|r| r.run_id);
            if away != glance && (away.is_none() || rests.1.elapsed() >= RESTS) {
                glance.clone_from(&away);
                ask(Want::Glance(away));
            }
        }
        if !still {
            app.tick = (chrono::Utc::now().timestamp_millis() / 200) as usize;
        }
        while let Ok(n) = news.try_recv() {
            match n {
                News::Known(k, other, asked) => {
                    known = k;
                    app.other = other.map(|r| *r);
                    app.learned(runs::rows_with(&known), asked);
                }
                News::Asks(a) => app.asks = a,
                News::Talk(run, c) => {
                    if app.inside.as_deref() == Some(run.as_str())
                        || (app.inside.is_none() && app.picked == run)
                    {
                        app.heard(&run, *c);
                    }
                }
                News::NoTalk(run, why) => {
                    // A run known here still shows its log.
                    if app.inside.as_deref() == Some(run.as_str()) && app.row().is_none() {
                        app.say_note(Tone::Bad, why);
                    }
                }
                News::Said(r, text, keep, Ok(said), at) => {
                    app.sent(&r, &text, keep, at);
                    app.say_note(Tone::Good, said);
                    app.read_here(&known);
                }
                News::Said(r, text, keep, Err(why), at) => {
                    app.not_sent(&r, &text, keep, at);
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
                .every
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

    /// `k`, long enough after a text was closed.
    fn later(a: &mut App, k: Key) -> Effect {
        a.typed = None;
        a.on_key(k)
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
        a.set_rows(vec![a.rows[2].clone()]);
        assert_eq!(a.picked, "r3");
    }

    #[test]
    fn earlier_runs_open_under_their_ticket_and_close_again() {
        let _h = home::testenv::home("watch-earlier");
        let mut a = app();
        let mut every = a.every.clone();
        for (id, group) in [("r0", Group::Recent), ("r2b", Group::Recent)] {
            every.push(Row {
                run_id: id.into(),
                ticket: "fern-8".into(),
                group,
                status: "retried".into(),
                ..Default::default()
            });
        }
        // A ticket whose only run was started again has no row.
        every.push(Row {
            run_id: "r9".into(),
            ticket: "FERN-70".into(),
            status: "retried".into(),
            ..Default::default()
        });
        a.set_rows(every);
        let ids = |a: &App| -> Vec<String> { a.rows.iter().map(|r| r.run_id.clone()).collect() };
        assert_eq!(ids(&a), ["r2", "r1", "r3"]);
        assert_eq!(a.rows[2].runs, 3);
        a.on_key(Key::Char('e'));
        assert_eq!(ids(&a), ["r2", "r1", "r3"], "FERN-12 had one run");
        assert!(text(&mut a).contains("This is the only run FERN-12 had."));
        a.on_key(Key::End);
        a.on_key(Key::Char('e'));
        assert_eq!(ids(&a), ["r2", "r1", "r3", "r2b", "r0"]);
        a.on_key(Key::Down);
        assert_eq!(a.picked, "r2b");
        // An earlier run is looked into as any other.
        assert_eq!(a.on_key(Key::Enter), Effect::Look);
        assert_eq!(a.row().unwrap().run_id, "r2b");
        a.on_key(Key::Esc);
        a.on_key(Key::Char('e'));
        assert_eq!((ids(&a).len(), a.picked.as_str()), (3, "r3"));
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
        later(&mut a, Key::Char('s'));
        typed(&mut a, "use the old helpr");
        a.on_key(Key::Left);
        typed(&mut a, "e");
        assert!(text(&mut a).contains("To FERN-12 › use the old helper"));
        a.on_paste(" first\n");
        // The letters are text here, not keys.
        assert!(text(&mut a).contains("after this step"));
        assert!(matches!(a.on_key(Key::Enter),
            Effect::Say(r, t, false, true) if r.run_id == "r1" && t == "use the old helpe firstr"));
        later(&mut a, Key::Char('s'));
        assert_eq!(a.on_key(Key::Esc), Effect::None);
        assert!(text(&mut a).contains("Nothing sent."));
        // What was written is never lost: closed by hand, or not sent.
        later(&mut a, Key::Char('s'));
        typed(&mut a, "keep the icon");
        a.on_key(Key::Quit);
        assert!(text(&mut a).contains("s puts back what you wrote"));
        a.on_key(Key::Down);
        later(&mut a, Key::Char('s'));
        assert!(!text(&mut a).contains("keep the icon"), "another run");
        a.on_key(Key::Esc);
        a.on_key(Key::Up);
        later(&mut a, Key::Char('s'));
        assert!(matches!(a.on_key(Key::Now),
            Effect::Say(r, t, true, true) if r.run_id == "r1" && t == "keep the icon"));
        let r = a.row().unwrap();
        a.not_sent(&r, "keep the icon", true, Instant::now());
        later(&mut a, Key::Char('s'));
        assert!(text(&mut a).contains("To FERN-12 › keep the icon"));
    }

    /// A text is an answer when its run asks as it is opened, while it is
    /// written, as it goes, or as CoderHelm takes it.
    #[test]
    fn a_text_is_no_answer_only_when_the_run_never_asked() {
        let _h = home::testenv::home("watch-private");
        let keeps = |e: Effect| match e {
            Effect::Say(_, _, _, keep) => keep,
            e => panic!("{e:?}"),
        };
        let kept = || !crate::sent::of("fernway/shop").is_empty();
        let calm = app().every;
        let mut asks = calm.clone();
        let at = asks.iter().position(|r| r.run_id == "r1").unwrap();
        asks[at].stage = Stage::NeedsYou;
        let gone: Vec<Row> = calm.iter().filter(|r| r.run_id != "r1").cloned().collect();
        for (then, back) in [(&asks, true), (&asks, false), (&gone, false)] {
            let mut a = app();
            a.on_key(Key::Char('s'));
            typed(&mut a, "hunter two");
            a.set_rows(then.clone());
            if back {
                // It asks no more when it goes: it was asked all the same.
                a.set_rows(calm.clone());
            }
            assert!(!keeps(a.on_key(Key::Enter)));
        }
        // Left and taken up again it stays an answer.
        let mut a = app();
        a.on_key(Key::Char('s'));
        typed(&mut a, "hunter two");
        a.set_rows(asks.clone());
        a.on_key(Key::Esc);
        a.set_rows(calm.clone());
        later(&mut a, Key::Char('s'));
        assert!(!keeps(a.on_key(Key::Enter)));
        // It asks once the text is on its way, or the run is gone by then.
        let r = calm[at].clone();
        let now = Instant::now;
        for then in [&asks, &gone] {
            let mut a = app();
            // The rows here know nothing of the question yet.
            let before = now();
            a.sent(&r, "hunter two", true, now());
            a.not_sent(&r, "begun", true, now());
            a.not_sent(&r, "hunter two", true, now());
            assert!(!kept());
            // Rows asked for before it went say nothing of it either.
            a.learned(calm.clone(), before - READ_FIRST);
            assert!(!kept());
            a.learned(then.clone(), now());
            assert!(!kept());
            a.learned(calm.clone(), now());
            assert!(!kept());
        }
        // Its own page says that it asks before any row does.
        let mut asking = conversation("");
        (asking.run_id, asking.status) = ("r1".into(), "needs_input".into());
        let mut a = app();
        a.on_key(Key::Char('s'));
        typed(&mut a, "hunter two");
        a.heard("r1", asking.clone());
        assert!(!keeps(a.on_key(Key::Enter)));
        a.sent(&r, "hunter two", true, now());
        a.heard("r1", asking);
        a.sent(&r, "hunter two", false, now());
        a.learned(calm.clone(), now());
        assert!(!kept());
        a.sent(&r, "Keep the icon", true, now());
        assert!(!kept());
        a.learned(calm.clone(), now());
        assert_eq!(crate::sent::of("fernway/shop"), ["Keep the icon"]);
    }

    /// The rest of a paste whose first line sent the text stops nothing.
    #[test]
    fn letters_right_after_a_text_are_no_keys() {
        let _h = home::testenv::home("watch-tail");
        for end in [Key::Enter, Key::Now, Key::Esc] {
            let mut a = app();
            a.on_key(Key::Char('s'));
            typed(&mut a, "keep it");
            a.on_key(end);
            for c in "i x c+".chars() {
                let k = if c == ' ' { Key::Space } else { Key::Char(c) };
                assert_eq!(a.on_key(k), Effect::None);
                assert!(matches!(a.mode, Mode::Keys), "{c}");
            }
            assert_eq!(a.on_key(Key::Enter), Effect::None);
            // The arrows move at once, and a moment later all keys work.
            let was = a.picked.clone();
            a.on_key(Key::Down);
            assert_ne!(a.picked, was);
            a.on_key(Key::Up);
            assert!(matches!(
                later(&mut a, Key::Char('i')),
                Effect::Interrupt(_)
            ));
        }
    }

    #[test]
    fn up_brings_back_what_was_sent_and_down_what_is_written() {
        let _h = home::testenv::home("watch-recall");
        for t in ["Keep the icon", "Use the label"] {
            crate::sent::keep("fernway/shop", t);
        }
        crate::sent::keep("fernway/site", "Another repository");
        let mut a = app();
        assert_eq!(a.row().unwrap().repo, "fernway/shop");
        let now = |a: &App| match &a.mode {
            Mode::Say(_, t) => t.string(),
            _ => panic!("closed"),
        };
        later(&mut a, Key::Char('s'));
        typed(&mut a, "And the co");
        // Up past the oldest and down past the newest stay where they are.
        let mut seen = Vec::new();
        for k in [Key::Up, Key::Up, Key::Up, Key::Down, Key::Down, Key::Down] {
            assert_eq!(a.on_key(k), Effect::None);
            seen.push(now(&a));
        }
        assert_eq!(
            seen,
            [
                "Use the label",
                "Keep the icon",
                "Keep the icon",
                "Use the label",
                "And the co",
                "And the co"
            ]
        );
        // One brought back is changed and sent as any other.
        a.on_key(Key::Up);
        typed(&mut a, " too");
        a.on_key(Key::Down);
        assert_eq!(now(&a), "And the co");
        a.on_key(Key::Up);
        assert!(matches!(a.on_key(Key::Enter),
            Effect::Say(_, t, false, true) if t == "Use the label too"));
        // What was begun is there again, after that and after Esc.
        later(&mut a, Key::Char('s'));
        assert_eq!(now(&a), "And the co");
        a.on_key(Key::Up);
        a.on_key(Key::Esc);
        later(&mut a, Key::Char('s'));
        assert_eq!(now(&a), "And the co");
        a.on_key(Key::Esc);
        // With no message being written the arrows move the mark.
        let was = a.picked.clone();
        a.on_key(Key::Down);
        assert_ne!(a.picked, was);
    }

    #[test]
    fn the_tab_says_what_waits() {
        let _h = home::testenv::home("watch-title");
        let mut a = app();
        for r in &mut a.rows {
            r.stage = Stage::Ended;
        }
        assert_eq!(title(&a.rows), "CoderHelm");
        a.rows[0].stage = Stage::Working;
        assert_eq!(title(&a.rows), "1 running · CoderHelm");
        a.rows[1].stage = Stage::NeedsYou;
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
        later(&mut a, Key::Char('+'));
        typed(&mut a, "FERN-40");
        assert!(text(&mut a).contains("Start which ticket › FERN-40"));
        assert_eq!(a.on_key(Key::Enter), Effect::Begin("FERN-40".into()));
        a.on_key(Key::End);
        assert_eq!(later(&mut a, Key::Char('r')), Effect::None);
        a.rows.last_mut().unwrap().can_retry = true;
        assert!(matches!(a.on_key(Key::Char('r')), Effect::Retry(_)));
    }

    #[test]
    fn cancelling_asks_first_and_taking_over_is_one_key() {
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
        assert!(matches!(a.on_key(Key::Char('t')), Effect::Takeover(r) if r.run_id == "r1"));
        // g gives back only a run that is with the person; on another it goes
        // to the top of the list, as it always did.
        assert!(!text(&mut a).contains("give back"));
        assert_eq!(a.on_key(Key::Char('g')), Effect::None);
        assert_eq!(a.picked, "r2");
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
        // For good only after a second look, and only for this question.
        assert_eq!(a.on_key(Key::Char('w')), Effect::None);
        assert!(text(&mut a)
            .contains("Allow fonts.example.com in every run of fernway/shop from now on?"));
        drawn(&mut a);
        assert_eq!(a.on_key(Key::Enter), Effect::None);
        assert!(text(&mut a).contains("Nothing allowed."));
        drawn(&mut a);
        a.on_key(Key::Char('w'));
        // The answer to a question not read yet isn't one.
        assert_eq!(a.on_key(Key::Char('y')), Effect::None);
        drawn(&mut a);
        assert!(matches!(
            a.on_key(Key::Char('y')),
            Effect::Answer(_, AskAnswer::Always)
        ));
        drawn(&mut a);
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
        text(&mut a);
        assert_eq!(a.on_key(Key::Esc), Effect::Look);
        assert!(a.inside.is_none());
        assert_eq!(a.on_key(Key::Esc), Effect::None);
        assert!(text(&mut a).contains("Press q to leave."));
        assert_eq!(a.on_key(Key::Char('q')), Effect::Leave);
        assert_eq!(a.on_key(Key::Quit), Effect::Leave);
    }

    /// A run on this machine with `n` steps in its stream.
    fn steps(n: usize) -> App {
        for i in 0..n {
            for l in [
                serde_json::json!({"type": "assistant", "timestamp": utc(NOW - 60 + i as i64),
                    "message": {"content": [{"type": "tool_use", "id": format!("t{i}"), "name": "Bash",
                        "input": {"command": format!("echo step {i}")}}]}}),
                serde_json::json!({"type": "user", "timestamp": utc(NOW - 60 + i as i64),
                    "message": {"content": [{"type": "tool_result", "tool_use_id": format!("t{i}"),
                        "content": (0..9).map(|k| format!("out {i}.{k}\n")).collect::<String>()}]}}),
            ] {
                runlog::raw("r1", &l.to_string());
            }
        }
        let mut a = app();
        a.look(Some("r1".into()));
        a.read_steps();
        text(&mut a);
        a
    }

    fn marked(a: &mut App) -> String {
        text(a)
            .lines()
            .find(|l| l.starts_with('▎'))
            .unwrap_or_default()
            .to_string()
    }

    #[test]
    fn up_and_down_always_move_the_mark_inside_a_run() {
        // Fewer steps than the screen has lines, and many more.
        for n in [1, 3, 40] {
            let _h = home::testenv::home(&format!("watch-steps-{n}"));
            let mut a = steps(n);
            assert_eq!(marked(&mut a), "");
            a.on_key(Key::Up);
            let want = |i: usize| format!("▎✓ Run echo step {i}");
            assert!(marked(&mut a).starts_with(&want(n - 1)), "{}", text(&mut a));
            for i in (0..n - 1).rev() {
                a.on_key(Key::Up);
                assert!(
                    marked(&mut a).starts_with(&want(i)),
                    "{i}: {}",
                    text(&mut a)
                );
            }
            for i in 1..n {
                a.on_key(Key::Down);
                assert!(
                    marked(&mut a).starts_with(&want(i)),
                    "{i}: {}",
                    text(&mut a)
                );
            }
            // Past the newest it follows again.
            a.on_key(Key::Down);
            assert_eq!(marked(&mut a), "");
            assert!(a.top.is_none());
            // Down first marks something too.
            a.on_key(Key::Down);
            assert!(marked(&mut a).starts_with(&want(n - 1)));
        }
    }

    #[test]
    fn enter_opens_the_marked_step_where_it_stands() {
        let _h = home::testenv::home("watch-open");
        let mut a = steps(20);
        for _ in 0..3 {
            a.on_key(Key::Up);
            text(&mut a);
        }
        let row = |a: &mut App| text(a).lines().position(|l| l.starts_with('▎'));
        let was = row(&mut a);
        assert!(!text(&mut a).contains("out 17.0"));
        a.on_key(Key::Enter);
        assert!(text(&mut a).contains("out 17.0"), "{}", text(&mut a));
        assert_eq!(row(&mut a), was);
        a.on_key(Key::Enter);
        assert!(!text(&mut a).contains("out 17.0"));
        assert_eq!(row(&mut a), was);
        // Every step at once, and back.
        a.on_key(Key::Char('e'));
        assert!(text(&mut a).contains("close all"));
        a.on_key(Key::Char('e'));
        assert!(text(&mut a).contains("open all"));
    }

    #[test]
    fn the_whole_log_is_a_page_of_its_own_and_goes_back_where_it_came_from() {
        let _h = home::testenv::home("watch-log");
        let mut a = steps(30);
        a.look(None);
        // From the list: back to the list, with every key that says so.
        for back in [Key::Esc, Key::Char('q'), Key::Left] {
            assert_eq!(a.on_key(Key::Char('l')), Effect::Look);
            a.read_steps();
            let t = text(&mut a);
            assert!(t.contains("FERN-12  Log"), "{t}");
            assert!(t.contains("out 29.8") && t.contains("esc back"), "{t}");
            a.on_key(Key::Up);
            assert!(!text(&mut a).contains("out 29.8"));
            a.on_key(Key::Down);
            assert!(text(&mut a).contains("out 29.8"), "it follows again");
            a.on_key(Key::Home);
            assert!(text(&mut a).contains("out 0.0"));
            a.on_key(Key::PageDown);
            assert!(!text(&mut a).contains("out 0.0"));
            a.on_key(Key::Char('G'));
            assert!(text(&mut a).contains("out 29.8"));
            // A word to find.
            a.on_key(Key::Char('/'));
            typed(&mut a, "Step 1");
            a.on_key(Key::Enter);
            assert!(text(&mut a).contains("echo step 1"));
            let first = a.whole.as_ref().unwrap().hit;
            a.on_key(Key::Char('n'));
            assert!(a.whole.as_ref().unwrap().hit > first);
            a.on_key(Key::Char('/'));
            typed(&mut a, "nowhere");
            a.on_key(Key::Enter);
            assert!(text(&mut a).contains("isn't in this log"));
            assert_eq!(a.on_key(back), Effect::Look);
            assert!(a.inside.is_none() && text(&mut a).contains("q quit"));
        }
        // From inside the run: back inside it.
        a.look(Some("r1".into()));
        a.on_key(Key::Char('l'));
        assert_eq!(a.on_key(Key::Char('q')), Effect::None);
        assert!(a.inside.is_some() && a.whole.is_none());
        assert!(text(&mut a).contains("up down pick"));
    }

    #[test]
    fn before_claude_starts_each_step_says_so_with_its_time() {
        let _h = home::testenv::home("watch-start");
        let l = |ago: i64, kind: &str, t: &str| runlog::Line {
            at: utc(NOW - ago),
            kind: kind.into(),
            text: t.into(),
        };
        let mut a = app();
        a.look(Some("r1".into()));
        a.reads = "r1".into();
        a.log = vec![
            l(203, "start", "Round 0 started on this machine: planning"),
            l(202, "prep", "Getting the code from GitHub"),
            l(20, "prep", "Making this run's copy"),
        ];
        let t = text(&mut a);
        assert!(t.contains(&format!("Planning on {}", view::here())), "{t}");
        assert!(!t.contains("Round"), "{t}");
        assert!(t.contains("Getting the code from GitHub, 3m 02s"), "{t}");
        assert!(t.contains("Making this run's copy  20s"), "{t}");
        assert_eq!(t.matches("Making this run's copy").count(), 1, "{t}");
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
        let got: Vec<String> = merge(&log, &Work::default(), &t, true, true)
            .into_iter()
            .map(|e| e.text)
            .collect();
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
        a.made = None;
        let t = text(&mut a);
        assert!(t.contains("FERN-20  Sort the size filter"), "{t}");
        assert!(t.contains("CoderHelm: I'll keep it."), "{t}");
        assert!(t.contains("Coding"), "{t}");
        // Its row brings what a conversation doesn't have.
        a.other = Some(RunRow {
            run_id: "r9".into(),
            started_at: utc(NOW - 14 * 60),
            pr_number: 431,
            pr_url: "https://github.com/fernway/shop/pull/431".into(),
            ..Default::default()
        });
        a.made = None;
        let t = text(&mut a);
        assert!(t.contains("started 14m ago"), "{t}");
        let keys = view::keys_for(a.row().as_ref(), &[]);
        assert!(keys.contains(&("p", "pull request")), "{keys:?}");
    }
}
