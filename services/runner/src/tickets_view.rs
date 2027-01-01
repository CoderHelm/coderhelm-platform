//! The person's own tickets on the screen: `tab` in `coderhelm`, or
//! `coderhelm tickets`. Enter works on one with Claude here, `g` lets
//! CoderHelm do it.
//!
//! [`View::page`] turns what is known into lines and [`View::on_key`] a key
//! into what to do; only [`on`] touches the terminal.

use std::sync::mpsc;
use std::time::{Duration, Instant};

use runner_api::tickets::{TicketList, TicketRow, TicketState};

use crate::field::Field;
use crate::form::Key;
use crate::own_tickets;
use crate::screen::{Event, Screen};
use crate::steer_cli::Remote;
use crate::style::{cut, width, wrap, Line, Paint, Tone};
use crate::take_session::{self, From, Outcome};
use crate::view::{self, Foot, Hint, Page};
use crate::watch::READ_FIRST;
use crate::{give, handover};

/// How the person left.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Left {
    /// To the runs.
    Runs,
    Quit,
}

/// What a key asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Act {
    None,
    Runs,
    Quit,
    /// Reads the list again, or what a word finds.
    Read(String),
    /// Works on the ticket here, in this repository when one was picked.
    Work(Box<TicketRow>, String),
    /// Takes the run from CoderHelm.
    TakeOver(Box<TicketRow>),
    /// CoderHelm does it.
    Let(String),
    /// The person doesn't do it after all.
    Release(Box<TicketRow>),
    Browse(String),
}

#[derive(Debug, Clone, Default)]
enum Mode {
    #[default]
    Keys,
    Search(Field),
    /// Which repository a ticket's work goes to.
    Where {
        row: Box<TicketRow>,
        repos: Vec<String>,
        at: usize,
    },
    TakeOver(Box<TicketRow>),
    /// With what is said of the work in its copy.
    Release(Box<TicketRow>, String),
}

#[derive(Default)]
struct View {
    list: TicketList,
    /// It is being read for the first time.
    reading: bool,
    /// The picked ticket.
    key: String,
    word: String,
    mode: Mode,
    /// Since when a question is there.
    asked: Option<Instant>,
    note: Option<(Tone, String)>,
    now: i64,
}

/// What becomes of the work in a run's copy here when the person lets the
/// ticket go.
fn work_words(run_id: &str) -> String {
    let Some(h) = handover::mine(run_id) else {
        return String::new();
    };
    match give::count(&h) {
        Some(0) => String::new(),
        Some(1) => format!(
            "The file you changed isn't sent; it stays in {}.",
            h.worktree
        ),
        Some(n) => format!(
            "The {n} files you changed aren't sent; they stay in {}.",
            h.worktree
        ),
        None => format!("What is in {} isn't sent; it stays there.", h.worktree),
    }
}

/// What a state is called, and how it looks.
fn state_words(t: &TicketRow) -> (Tone, String) {
    match t.state {
        TicketState::WithYou => (Tone::Need, "with you".into()),
        TicketState::WithSomeone if t.who.is_empty() => (Tone::Dim, "with someone else".into()),
        TicketState::WithSomeone => (Tone::Dim, format!("with {}", t.who)),
        TicketState::CoderHelm if t.doing.is_empty() => (Tone::Run, "CoderHelm".into()),
        // The whole reason fits the column (`STATE`).
        TicketState::CoderHelm if t.doing.starts_with("waits, ") => (Tone::Run, t.doing.clone()),
        TicketState::CoderHelm => (Tone::Run, format!("CoderHelm: {}", t.doing)),
        TicketState::NeedsAnswer => (Tone::Need, "CoderHelm asks".into()),
        TicketState::PullRequest if t.pr_number == 0 => (Tone::Good, "pull request".into()),
        TicketState::PullRequest => (Tone::Good, format!("pull request #{}", t.pr_number)),
        TicketState::Done => (Tone::Dim, "done".into()),
        TicketState::Ready | TicketState::Other => match t.waits_for.as_slice() {
            [] if t.mine => (Tone::Text, "ready".into()),
            [] => (Tone::Text, "ready, unassigned".into()),
            [one] => (Tone::Dim, format!("waits for {one}")),
            [one, more @ ..] => (Tone::Dim, format!("waits for {one} +{}", more.len())),
        },
    }
}

fn repo_words(t: &TicketRow) -> String {
    match (t.repo.as_str(), t.repos.len()) {
        ("", 0) => String::new(),
        ("", n) => format!("{n} repos"),
        (r, _) => r.rsplit('/').next().unwrap_or(r).to_string(),
    }
}

fn seconds(at: &str) -> i64 {
    chrono::DateTime::parse_from_rfc3339(at).map_or(0, |d| d.timestamp())
}

/// Why the list isn't new, and from when it is.
fn from_when(l: &TicketList, now: i64) -> String {
    let at = seconds(&l.as_of);
    if !l.failed || l.tickets.is_empty() || at == 0 {
        return l.note.clone();
    }
    let ago = match (now - at).max(0) {
        s if s < 60 => "just now".to_string(),
        s => {
            let (n, unit) = match s {
                s if s < 3600 => (s / 60, "minute"),
                s if s < 86_400 => (s / 3600, "hour"),
                s => (s / 86_400, "day"),
            };
            format!("{n} {unit}{} ago", if n == 1 { "" } else { "s" })
        }
    };
    format!("{} This list is from {ago}.", l.note)
        .trim()
        .to_string()
}

fn count(l: &TicketList) -> String {
    let (n, all) = (l.tickets.len(), l.total as usize);
    if all > n {
        format!("{n} of {all}")
    } else {
        n.to_string()
    }
}

/// The widest a state gets: "waits, no build minutes left".
const STATE: usize = 28;

/// The columns' widths for `w`: key, title, repository, state.
fn columns(rows: &[TicketRow], w: usize) -> (usize, usize, usize, usize) {
    let most = |f: &dyn Fn(&TicketRow) -> usize, cap: usize| {
        rows.iter().map(f).max().unwrap_or(0).min(cap)
    };
    let key = most(&|t| width(&t.key), if w < 100 { 20 } else { 40 });
    let state = most(&|t| width(&state_words(t).1), STATE);
    let repo = if w < 60 {
        0
    } else {
        most(&|t| width(&repo_words(t)), w / 5)
    };
    let used = 3 + key + 2 + if repo > 0 { repo + 2 } else { 0 } + state + 2;
    let title = most(&|t| width(&t.title), w.saturating_sub(used));
    (key, title, repo, state)
}

fn row_line(t: &TicketRow, on: bool, c: (usize, usize, usize, usize), p: &Paint) -> Line {
    let (key, title, repo, state) = c;
    let l = Line::new().text(" ").join(view::mark(on, p)).text(" ");
    let k = cut(&t.key, key, p);
    let l = if on {
        l.strong(Tone::Run, k)
    } else {
        l.bold(k)
    };
    let mut at = 3 + key + 2;
    let mut l = l.to(at).text(cut(&t.title, title, p));
    at += title + 2;
    if repo > 0 {
        l = l.to(at).dim(cut(&repo_words(t), repo, p));
        at += repo + 2;
    }
    let (tone, words) = state_words(t);
    l.to(at).tone(tone, cut(&words, state, p))
}

/// An empty list, when nothing else says why.
const NOTHING: [&str; 2] = [
    "Nothing is assigned to you.",
    "Tickets assigned to you, and unassigned ones you can take, show up here.",
];

/// What to do then.
const NEXT: &str = "Press / to look for any other ticket, or r to read the list again.";

/// The list without a screen: a line for each ticket, and what is missing.
pub fn lines(l: &TicketList) -> Vec<String> {
    let p = Paint::PLAIN;
    let c = columns(&l.tickets, 200);
    let mut v: Vec<String> = l
        .tickets
        .iter()
        .map(|t| row_line(t, false, c, &p).plain().trim_start().to_string())
        .collect();
    if v.is_empty() && !l.failed && l.note.is_empty() {
        v.extend(NOTHING.map(String::from));
    }
    let note = from_when(l, chrono::Utc::now().timestamp());
    if !note.is_empty() {
        v.push(crate::style::clean(&note));
    }
    v
}

impl View {
    fn index(&self) -> usize {
        self.list
            .tickets
            .iter()
            .position(|t| t.key == self.key)
            .unwrap_or(0)
    }

    fn row(&self) -> Option<&TicketRow> {
        self.list.tickets.get(self.index())
    }

    fn pick(&mut self, i: usize) {
        let i = i.min(self.list.tickets.len().saturating_sub(1));
        if let Some(t) = self.list.tickets.get(i) {
            self.key.clone_from(&t.key);
        }
    }

    /// A new list; the picked ticket stays picked, or the one now in its
    /// place.
    fn take(&mut self, l: TicketList) {
        let at = self.index();
        self.list = l;
        self.reading = false;
        if !self.list.tickets.iter().any(|t| t.key == self.key) {
            self.key.clear();
            self.pick(at);
        }
    }

    fn say(&mut self, tone: Tone, t: impl Into<String>) {
        self.note = Some((tone, t.into()));
    }

    fn keys(&self) -> Vec<Hint> {
        let Some(t) = self.row() else {
            return Vec::new();
        };
        let mut v: Vec<Hint> = match t.state {
            TicketState::WithYou => {
                vec![("enter", "open Claude again"), ("x", "let it go")]
            }
            TicketState::CoderHelm | TicketState::NeedsAnswer if t.instead.is_empty() => {
                vec![("enter", "take it over")]
            }
            TicketState::PullRequest if !t.pr_url.is_empty() => {
                vec![("enter", "open its pull request")]
            }
            TicketState::CoderHelm
            | TicketState::NeedsAnswer
            | TicketState::PullRequest
            | TicketState::WithSomeone
            | TicketState::Done => vec![],
            TicketState::Ready | TicketState::Other => vec![
                ("enter", "work on it with Claude here"),
                ("g", "let CoderHelm do it"),
            ],
        };
        if !t.url.is_empty() {
            v.push(("o", "open it"));
        }
        v
    }

    fn page(&self, w: usize, h: usize, p: Paint) -> Vec<Line> {
        let foot = match (&self.mode, &self.note) {
            (Mode::Search(t), _) => Foot::Input {
                ask: "Search".into(),
                text: t.clone(),
                hints: vec![("enter", "search"), ("esc", "back")],
            },
            (Mode::TakeOver(t), _) => Foot::Confirm {
                ask: format!(
                    "CoderHelm is working on {}. Take it over? CoderHelm stops, and its work opens here with Claude.",
                    t.key
                ),
                hints: vec![("y", "take it over"), ("n", "leave it")],
            },
            (Mode::Release(t, work), _) => Foot::Confirm {
                ask: format!(
                    "Let {} go? Anyone can start it then. {work}",
                    t.key
                ),
                hints: vec![("y", "let it go"), ("n", "keep it")],
            },
            (_, Some((tone, t))) => Foot::Note(*tone, t.clone()),
            _ => Foot::Keys,
        };
        let g = &Page {
            status: None,
            rows: &[],
            asks: &[],
            now: self.now,
            picked: "",
            foot: &foot,
            tick: 0,
            w,
            h,
            wide: 0,
            p,
            steps: &[],
            doing: None,
        };
        let inner = g.inner();
        if let Mode::Where { row, repos, at } = &self.mode {
            return self.where_page(g, row, repos, *at);
        }
        let title = if self.word.is_empty() {
            Line::new().bold(" Your tickets")
        } else {
            Line::new()
                .bold(" Tickets with ")
                .bold(cut(&self.word, inner / 3, &p))
        };
        let title = if self.reading {
            title
        } else {
            title.dim(format!("  {}", count(&self.list)))
        };
        let top = Line::new()
            .bold("/")
            .dim(" search   ")
            .bold("tab")
            .dim(" runs");
        let head = vec![title.right(top, inner), Line::new()];
        let mut body = Vec::new();
        let mut see = (0, 1);
        if self.reading {
            body.push(Line::new().dim("   Reading your tickets..."));
        } else if self.list.tickets.is_empty() && !self.list.failed {
            if !self.word.is_empty() {
                body.push(Line::new().text("   No ticket has that in it."));
                body.push(
                    Line::new()
                        .text("   ")
                        .dim("Press esc for all of them, or / to try another word."),
                );
            } else if self.list.note.is_empty() {
                let [what, how] = NOTHING;
                body.push(Line::new().text("   ").text(what));
                for l in wrap(how, inner.saturating_sub(4)) {
                    body.push(Line::new().text("   ").dim(l));
                }
                body.push(Line::new());
                body.push(Line::new().text("   ").dim(NEXT));
            }
        }
        let c = columns(&self.list.tickets, inner);
        let on = self.index();
        for (i, t) in self.list.tickets.iter().enumerate() {
            if i == on {
                see = (body.len(), body.len() + 1);
            }
            body.push(row_line(t, i == on, c, &p));
        }
        let mut say: Vec<(Tone, String)> = Vec::new();
        let mut note = from_when(&self.list, self.now);
        if self.list.failed {
            // One "try again", with its key.
            note = note.replace(" Try again.", "");
            note = format!("{note} Press r to try again.").trim().to_string();
        }
        if !note.is_empty() {
            let tone = if self.list.failed {
                Tone::Need
            } else {
                Tone::Dim
            };
            say.push((tone, note));
        }
        if self.list.total as usize > self.list.tickets.len() {
            say.push((Tone::Dim, "Search finds the others.".into()));
        }
        // What the list lacks stands above the keys, whatever is scrolled.
        let mut foot = Vec::new();
        for (tone, t) in say {
            for l in wrap(&t, inner.saturating_sub(4)).into_iter().take(3) {
                foot.push(Line::new().text("   ").tone(tone, l));
            }
        }
        let last: &[Hint] = if self.word.is_empty() {
            &[("q", "quit")]
        } else {
            &[("esc", "all of them"), ("q", "quit")]
        };
        foot.extend(view::footer(g, &self.keys(), last));
        view::assemble(g, head, body, see, foot)
    }

    fn where_page(&self, g: &Page, t: &TicketRow, repos: &[String], at: usize) -> Vec<Line> {
        let p = &g.p;
        let head = vec![
            Line::new()
                .text(" ")
                .bold(&t.key)
                .text(format!("  {}", t.title)),
            Line::new(),
            Line::new().text(" Which repository is it in?"),
            Line::new(),
        ];
        let body = repos
            .iter()
            .enumerate()
            .map(|(i, r)| {
                let l = Line::new().text(" ").join(view::mark(i == at, p)).text(" ");
                if i == at {
                    l.strong(Tone::Run, r)
                } else {
                    l.text(r)
                }
            })
            .collect();
        let foot = view::footer(
            g,
            &[("up, down", "choose"), ("enter", "work on it here")],
            &[("esc", "back")],
        );
        view::assemble(g, head, body, (at, at + 1), foot)
    }

    fn enter(&mut self) -> Act {
        let Some(t) = self.row().cloned() else {
            return Act::None;
        };
        match t.state {
            TicketState::WithYou => Act::Work(Box::new(t), String::new()),
            // The server wouldn't let them take it over: what works.
            TicketState::CoderHelm | TicketState::NeedsAnswer if !t.instead.is_empty() => {
                let waits = match t.doing.starts_with("waits, ") {
                    true => format!("CoderHelm {}. ", t.doing),
                    false => String::new(),
                };
                self.say(Tone::Text, format!("{waits}{}", t.instead));
                Act::None
            }
            TicketState::CoderHelm | TicketState::NeedsAnswer => {
                self.mode = Mode::TakeOver(Box::new(t));
                self.asked = Some(Instant::now());
                Act::None
            }
            TicketState::PullRequest if !t.pr_url.is_empty() => Act::Browse(t.pr_url),
            TicketState::PullRequest => {
                self.say(
                    Tone::Text,
                    format!("{} has an open pull request already.", t.key),
                );
                Act::None
            }
            TicketState::WithSomeone => {
                let who = if t.who.is_empty() {
                    "Someone else"
                } else {
                    &t.who
                };
                self.say(Tone::Text, format!("{who} has {}.", t.key));
                Act::None
            }
            TicketState::Done => {
                self.say(Tone::Text, format!("{} is done.", t.key));
                Act::None
            }
            TicketState::Ready | TicketState::Other if t.repo.is_empty() => {
                let repos = own_tickets::repos_for(&t, &self.list.repos);
                if repos.is_empty() {
                    self.say(
                        Tone::Bad,
                        "CoderHelm has no repository you can work in yet. An admin connects them in Settings.",
                    );
                    return Act::None;
                }
                self.mode = Mode::Where {
                    row: Box::new(t),
                    repos,
                    at: 0,
                };
                Act::None
            }
            TicketState::Ready | TicketState::Other => Act::Work(Box::new(t), String::new()),
        }
    }

    fn on_key(&mut self, k: Key) -> Act {
        // A key typed before a question could be read isn't its answer.
        if matches!(self.mode, Mode::TakeOver(_) | Mode::Release(..))
            && !matches!(k, Key::Esc | Key::Quit)
            && self.asked.is_some_and(|t| t.elapsed() < READ_FIRST)
        {
            return Act::None;
        }
        self.note = None;
        if k == Key::Quit {
            return Act::Quit;
        }
        match std::mem::take(&mut self.mode) {
            Mode::Keys => {}
            Mode::Search(mut t) => match k {
                Key::Esc => return Act::None,
                Key::Enter => {
                    self.word = t.string().trim().to_string();
                    self.key.clear();
                    self.reading = true;
                    return Act::Read(self.word.clone());
                }
                k => {
                    t.on_key(&k);
                    self.mode = Mode::Search(t);
                    return Act::None;
                }
            },
            Mode::Where { row, repos, at } => {
                let last = repos.len().saturating_sub(1);
                let at = match k {
                    Key::Enter => {
                        let repo = repos.get(at).cloned().unwrap_or_default();
                        own_tickets::remember_pick(&row.key, &repo);
                        return Act::Work(row, repo);
                    }
                    Key::Esc | Key::Left => return Act::None,
                    Key::Up | Key::Char('k') => at.saturating_sub(1),
                    Key::Down | Key::Char('j') => (at + 1).min(last),
                    Key::Home | Key::PageUp => 0,
                    Key::End | Key::PageDown => last,
                    _ => at,
                };
                self.mode = Mode::Where { row, repos, at };
                return Act::None;
            }
            Mode::TakeOver(t) => {
                return match k {
                    Key::Char('y' | 'Y') => Act::TakeOver(t),
                    _ => Act::None,
                }
            }
            Mode::Release(t, _) => {
                return match k {
                    Key::Char('y' | 'Y') => Act::Release(t),
                    _ => Act::None,
                }
            }
        }
        let i = self.index();
        match k {
            Key::Char('q' | 'Q') => return Act::Quit,
            Key::Esc if !self.word.is_empty() => {
                self.word.clear();
                self.reading = true;
                return Act::Read(String::new());
            }
            Key::Tab | Key::Esc | Key::Left | Key::Backspace => return Act::Runs,
            Key::Up | Key::Char('k') => self.pick(i.saturating_sub(1)),
            Key::Down | Key::Char('j') => self.pick(i + 1),
            Key::PageUp => self.pick(i.saturating_sub(10)),
            Key::PageDown => self.pick(i + 10),
            Key::Home => self.pick(0),
            Key::End | Key::Char('G') => self.pick(usize::MAX),
            Key::Char('/') => self.mode = Mode::Search(Field::default()),
            Key::Enter => return self.enter(),
            Key::Char('r') => return Act::Read(self.word.clone()),
            Key::Char('o') => {
                if let Some(u) = self.row().map(|t| t.url.clone()) {
                    if !u.is_empty() {
                        return Act::Browse(u);
                    }
                }
            }
            Key::Char('g') => {
                if let Some(t) = self.row().cloned() {
                    match t.state {
                        TicketState::Ready | TicketState::Other => return Act::Let(t.key),
                        TicketState::WithYou => self.say(
                            Tone::Text,
                            format!(
                                "{} is with you. Press enter, then choose Give it back.",
                                t.key
                            ),
                        ),
                        _ => {}
                    }
                }
            }
            Key::Char('x') => {
                if let Some(t) = self.row().filter(|t| t.state == TicketState::WithYou) {
                    let work = work_words(&t.run_id);
                    self.mode = Mode::Release(Box::new(t.clone()), work);
                    self.asked = Some(Instant::now());
                }
            }
            _ => {}
        }
        Act::None
    }
}

/// The list on its own screen (`coderhelm tickets`).
pub fn run(r: Remote, word: &str) -> i32 {
    let Some(mut s) = Screen::open(Paint::stdout()) else {
        return 1;
    };
    let left = on(&mut s, &r, word);
    drop(s);
    match left {
        Left::Quit => 0,
        Left::Runs => crate::watch::run(None),
    }
}

enum News {
    /// What the word found; an older answer is dropped.
    List(u32, Box<TicketList>),
    Did(Tone, String),
}

/// The tickets on `s` until the person leaves them.
pub fn on(s: &mut Screen, r: &Remote, word: &str) -> Left {
    let (tx, news) = mpsc::channel();
    let waker = s.waker();
    let mut asked = 0u32;
    let read = |word: &str, asked: &mut u32| {
        *asked += 1;
        let (r, word, n) = (r.clone(), word.to_string(), *asked);
        let (tx, w) = (tx.clone(), waker.clone());
        std::thread::spawn(move || {
            let l = own_tickets::list(&r, &word);
            let _ = tx.send(News::List(n, Box::new(l)));
            w.wake();
        });
    };
    let mut v = View {
        word: word.to_string(),
        reading: true,
        ..View::default()
    };
    // The last list stands there at once, and the new one takes its place.
    if word.is_empty() {
        if let Some(l) = own_tickets::kept() {
            v.take(l);
        }
    }
    read(word, &mut asked);
    let paint = s.paint;
    loop {
        s.title("Your tickets · CoderHelm");
        v.now = chrono::Utc::now().timestamp();
        let (w, h) = s.size();
        if !s.draw(&v.page(w, h, paint)) {
            return Left::Quit;
        }
        let act = match s.wait(Duration::from_secs(20)) {
            Event::Gone => return Left::Quit,
            Event::Tick => Act::None,
            Event::Paste(t) => {
                if let Mode::Search(typed) = &mut v.mode {
                    typed.put(&t);
                }
                Act::None
            }
            Event::Key(k) => v.on_key(k),
        };
        match act {
            Act::None => {}
            Act::Runs => return Left::Runs,
            Act::Quit => return Left::Quit,
            Act::Read(word) => read(&word, &mut asked),
            Act::Browse(url) => {
                if crate::notify::open(&url) {
                    v.say(Tone::Dim, "Opened in your browser.");
                } else {
                    v.say(Tone::Text, url);
                }
            }
            Act::Let(key) => {
                v.say(Tone::Dim, "Asking CoderHelm...");
                let (r, tx, w) = (r.clone(), tx.clone(), waker.clone());
                std::thread::spawn(move || {
                    let _ = tx.send(match r.start(&key) {
                        Ok(a) => News::Did(Tone::Good, a.said),
                        Err(e) => News::Did(Tone::Bad, e),
                    });
                    w.wake();
                });
            }
            Act::Release(t) => {
                v.say(Tone::Dim, "Asking CoderHelm...");
                let (r, tx, w) = (r.clone(), tx.clone(), waker.clone());
                std::thread::spawn(move || {
                    let _ = tx.send(match own_tickets::let_go(&r, &t.key, &t.run_id) {
                        Ok(said) => News::Did(Tone::Text, said),
                        Err((e, _)) => News::Did(Tone::Bad, e),
                    });
                    w.wake();
                });
            }
            e @ (Act::Work(..) | Act::TakeOver(_)) => {
                s.leave();
                let (key, done) = match e {
                    Act::Work(t, repo) => {
                        let done = own_tickets::work_on(r, &t.key, &repo, &t.run_id);
                        (t.key, done)
                    }
                    Act::TakeOver(t) => {
                        let done = take_session::open(&t.run_id, From::Screen);
                        (t.key, done)
                    }
                    _ => continue,
                };
                if !s.enter() {
                    return Left::Quit;
                }
                match done {
                    Outcome::GivenBack => {
                        v.say(Tone::Good, format!("{key} is back with CoderHelm."))
                    }
                    Outcome::Kept => v.say(Tone::Text, format!("{key} stays yours.")),
                    Outcome::NotTheirs(why) => v.say(Tone::Text, why),
                    Outcome::NotOpened(why) => v.say(Tone::Bad, why),
                }
                let word = v.word.clone();
                read(&word, &mut asked);
            }
        }
        while let Ok(n) = news.try_recv() {
            match n {
                News::List(n, l) if n == asked => v.take(*l),
                News::List(..) => {}
                News::Did(tone, t) => {
                    v.say(tone, t);
                    let word = v.word.clone();
                    read(&word, &mut asked);
                }
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    fn row(key: &str, title: &str, repo: &str, state: TicketState) -> TicketRow {
        TicketRow {
            key: key.into(),
            title: title.into(),
            url: format!("https://tracker.example/{key}"),
            repo: repo.into(),
            state,
            mine: true,
            ..Default::default()
        }
    }

    fn some() -> TicketList {
        let shop = "fernway/shop";
        use TicketState::*;
        TicketList {
            tickets: vec![
                row("FERN-140", "Show the pickup time in the cart", shop, Ready),
                TicketRow {
                    run_id: "01YOURS".into(),
                    ..row(
                        "FERN-128",
                        "Let shoppers save a cart for later",
                        shop,
                        WithYou,
                    )
                },
                TicketRow {
                    doing: "coding".into(),
                    run_id: "01CODER".into(),
                    ..row(
                        "FERN-133",
                        "Sort sizes by their real order",
                        shop,
                        CoderHelm,
                    )
                },
                TicketRow {
                    waits_for: vec!["FERN-140".into()],
                    ..row("FERN-141", "Email the receipt again", "", Ready)
                },
                TicketRow {
                    pr_number: 412,
                    pr_url: "https://github.com/fernway/shop/pull/412".into(),
                    ..row("FERN-119", "Round prices the same way", shop, PullRequest)
                },
                TicketRow {
                    who: "Sam".into(),
                    ..row(
                        "FERN-150",
                        "Say why a card was refused at the till",
                        "fernway/api",
                        WithSomeone,
                    )
                },
                TicketRow {
                    mine: false,
                    ..row(
                        "FERN-152",
                        "Fix the typo in the receipt",
                        "fernway/api",
                        Ready,
                    )
                },
            ],
            total: 7,
            as_of: "2026-12-24T15:00:00Z".into(),
            repos: vec!["fernway/api".into(), shop.into()],
            ..Default::default()
        }
    }

    fn view() -> View {
        let mut v = View {
            now: seconds("2026-12-24T15:20:00Z"),
            ..View::default()
        };
        v.take(some());
        v
    }

    /// The question is there for a while.
    fn was_read(v: &mut View) {
        v.asked = Instant::now().checked_sub(READ_FIRST * 2);
    }

    fn text(v: &View, w: usize, h: usize) -> String {
        let p = Paint::PLAIN;
        let l = v.page(w, h, p);
        assert!(l.len() <= h, "{} lines in {h}", l.len());
        for l in &l {
            assert!(l.width() < w, "{} is wider than {w}", l.plain());
        }
        l.iter().map(|l| l.plain() + "\n").collect()
    }

    /// Prints every page: `cargo test tickets_view -- --nocapture`.
    #[test]
    fn every_page_fits_and_says_what_can_be_done() {
        let h = crate::home::testenv::home("ticketsview");
        for w in [50, 80, 120] {
            let mut v = view();
            let t = text(&v, w, 16);
            println!("{t}");
            assert!(t.contains("Your tickets") && t.contains("FERN-140"), "{t}");
            assert!(t.contains("enter work on it"), "{t}");
            // Each state has its own keys.
            for (key, said) in [
                ("FERN-128", "open Claude again"),
                ("FERN-133", "take it over"),
                ("FERN-119", "open its pull request"),
            ] {
                v.key = key.into();
                assert!(text(&v, w, 16).contains(said), "{key}");
            }
            v.key = "FERN-133".into();
            assert_eq!(v.on_key(Key::Enter), Act::None);
            println!("{}", text(&v, w, 16));
            v.on_key(Key::Esc);
            v.key = "FERN-141".into();
            assert_eq!(v.on_key(Key::Enter), Act::None);
            println!("{}", text(&v, w, 16));
        }
        let mut v = view();
        v.list.failed = true;
        v.list.note = "Your tracker didn't answer.".into();
        let t = text(&v, 80, 16);
        println!("{t}");
        assert!(t.contains("Your tracker didn't answer. This list is from 20 minutes ago."));
        v.take(TicketList::default());
        let t = text(&v, 80, 16);
        println!("{t}");
        assert!(NOTHING.iter().all(|l| t.contains(l)), "{t}");
        drop(h);
    }

    #[test]
    fn enter_does_what_fits_the_tickets_state() {
        let _h = crate::home::testenv::home("ticketsenter");
        crate::home::ensure().unwrap();
        let mut v = view();
        assert!(
            matches!(v.on_key(Key::Enter), Act::Work(t, r) if t.key == "FERN-140" && r.is_empty())
        );
        v.on_key(Key::Down);
        assert!(matches!(v.on_key(Key::Enter), Act::Work(t, _) if t.run_id == "01YOURS"));
        // One CoderHelm works on is taken only after a yes.
        v.on_key(Key::Down);
        assert_eq!(v.on_key(Key::Enter), Act::None);
        let y = Key::Char('y');
        assert_eq!(v.on_key(y), Act::None, "before it could be read");
        assert!(matches!(v.mode, Mode::TakeOver(_)), "it still asks");
        was_read(&mut v);
        assert_eq!(v.on_key(Key::Enter), Act::None, "enter is no yes");
        v.on_key(Key::Enter);
        was_read(&mut v);
        assert!(matches!(v.on_key(Key::Char('y')), Act::TakeOver(t) if t.run_id == "01CODER"));
        // One without a repository asks, and remembers.
        v.on_key(Key::Down);
        assert_eq!(v.on_key(Key::Enter), Act::None);
        v.on_key(Key::Down);
        assert!(
            matches!(v.on_key(Key::Enter), Act::Work(t, r) if t.key == "FERN-141" && r == "fernway/shop")
        );
        v.on_key(Key::Enter);
        assert!(matches!(&v.mode, Mode::Where { repos, .. } if repos[0] == "fernway/shop"));
        v.on_key(Key::Esc);
        // One the server wouldn't let them take over is never offered.
        let close = "Close it on its page to do the ticket yourself.";
        let here = format!("This run isn't on your machine. {close}");
        let answer = "Answer it on its page, or close it there to do the ticket yourself.";
        let mut no = view();
        no.key = "FERN-133".into();
        use TicketState::{CoderHelm, NeedsAnswer};
        for (state, doing, shows, instead) in [
            (
                CoderHelm,
                "waits, no runs left",
                "waits, no runs left",
                close,
            ),
            (
                CoderHelm,
                "waits, no build minutes left",
                "waits, no build minutes left",
                close,
            ),
            (CoderHelm, "coding", "CoderHelm: coding", here.as_str()),
            (NeedsAnswer, "", "CoderHelm asks", answer),
        ] {
            let l = &mut no.list.tickets[2];
            (l.state, l.doing, l.instead) = (state, doing.into(), instead.into());
            for w in [80, 120] {
                no.on_key(Key::Esc);
                let t = text(&no, w, 16);
                assert!(t.contains(shows) && !t.contains("take it over"), "{t}");
                assert_eq!(no.on_key(Key::Enter), Act::None);
                assert_eq!(no.on_key(Key::Char('y')), Act::None);
                no.on_key(Key::Enter);
                let t = text(&no, w, 16);
                println!("{t}");
                let read = t.split_whitespace().collect::<Vec<_>>().join(" ");
                assert!(read.contains(instead), "{t}");
                let why = format!("CoderHelm {doing}. ");
                assert_eq!(read.contains(&why), doing.starts_with("waits"), "{t}");
            }
        }
        // A pull request opens; somebody else's is never started.
        v.on_key(Key::Down);
        assert!(matches!(v.on_key(Key::Enter), Act::Browse(u) if u.ends_with("/412")));
        v.on_key(Key::Down);
        assert_eq!(v.on_key(Key::Enter), Act::None);
        assert!(text(&v, 80, 16).contains("Sam has FERN-150."));
        assert_eq!(v.on_key(Key::Char('g')), Act::None);
        v.on_key(Key::Down);
        assert_eq!(v.on_key(Key::Char('g')), Act::Let("FERN-152".into()));
        assert!(!text(&v, 80, 16).contains("let it go"));
        assert_eq!(v.on_key(Key::Char('x')), Act::None);
        assert!(matches!(v.mode, Mode::Keys), "only the person's own");
        v.key = "FERN-128".into();
        assert!(text(&v, 80, 16).contains("x let it go"));
        assert_eq!(v.on_key(Key::Char('x')), Act::None);
        let t = text(&v, 80, 16);
        println!("{t}");
        assert!(t.contains("Let FERN-128 go?"), "{t}");
        let y = Key::Char('y');
        assert_eq!(v.on_key(y), Act::None, "before it could be read");
        was_read(&mut v);
        assert_eq!(v.on_key(Key::Enter), Act::None, "enter is no yes");
        v.on_key(Key::Char('x'));
        was_read(&mut v);
        assert!(matches!(v.on_key(Key::Char('y')), Act::Release(t) if t.run_id == "01YOURS"));
        assert_eq!(v.on_key(Key::Tab), Act::Runs);
        assert_eq!(v.on_key(Key::Char('q')), Act::Quit);
    }

    #[test]
    fn a_search_is_typed_and_left() {
        let mut v = view();
        v.on_key(Key::Char('/'));
        for c in "cart q".chars() {
            assert_eq!(v.on_key(Key::Char(c)), Act::None);
        }
        assert_eq!(v.on_key(Key::Enter), Act::Read("cart q".into()));
        assert_eq!(v.on_key(Key::Esc), Act::Read(String::new()));
        assert_eq!(v.on_key(Key::Esc), Act::Runs);
    }

    #[test]
    fn a_tickets_words_never_reach_the_terminal_as_codes() {
        let mut v = view();
        v.list.tickets[0].title = "a\u{1b}[2J\u{202e}b".into();
        v.list.note = "x\u{1b}]0;y\u{7}".into();
        let shown = Paint {
            color: true,
            attrs: true,
            ..Paint::PLAIN
        };
        for l in v.page(80, 16, shown) {
            let l = l.render(&shown);
            assert!(!l.contains("\u{1b}[2J") && !l.contains("\u{1b}]") && !l.contains('\u{202e}'));
        }
    }
}
