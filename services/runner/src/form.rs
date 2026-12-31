//! The questions setup and `coderhelm settings` ask on a terminal: a list
//! to pick one from, a list to tick, a line to type, each with its answer
//! ready so one Enter takes it.
//!
//! Two looks. On a terminal that can redraw, arrow keys move, space ticks
//! and the question folds to its answer once taken (the look of clack and
//! Charm's huh). The plain look (`--plain`, `CODERHELM_PLAIN=1`,
//! `TERM=dumb`) never redraws: it prints numbered lines and reads a typed
//! line, for screen readers, narrow or dumb terminals and logs.
//!
//! Escape, Ctrl-C and Ctrl-D answer [`Cancelled`]: callers keep every answer
//! in memory and save only after the last one, so leaving early changes
//! nothing. Colour follows `NO_COLOR` (no-color.org) and `CLICOLOR=0`.
//!
//! Keys come through [`Keys`] and text goes to any `Write`, so every
//! question is tested with [`Script`] and a buffer instead of a terminal.

use crate::field::Field;
use std::collections::VecDeque;
use std::io::{self, BufRead, Read, Write};
use std::sync::atomic::{AtomicPtr, Ordering};

/// The person left: Escape, Ctrl-C or Ctrl-D (or the terminal went away).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cancelled;

pub type Answer<T> = Result<T, Cancelled>;

/// One key press.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Key {
    Up,
    Down,
    Left,
    Right,
    Home,
    End,
    PageUp,
    PageDown,
    Enter,
    Space,
    Tab,
    Backspace,
    Esc,
    /// Ctrl-C or Ctrl-D.
    Quit,
    /// Ctrl-S.
    Now,
    /// Option or Ctrl with left or right.
    WordLeft,
    WordRight,
    /// Ctrl-A and Ctrl-E: only a text knows them.
    LineStart,
    LineEnd,
    /// The character after the cursor (Backspace takes the one before).
    Delete,
    /// Ctrl-W, or Option with Backspace: the word before.
    CutWord,
    /// Ctrl-U and Ctrl-K: all before the cursor, all after it.
    CutBefore,
    CutAfter,
    /// Around what is pasted, where the terminal was asked to say so.
    PasteStart,
    PasteEnd,
    Char(char),
    Other,
}

/// Where answers come from.
pub trait Keys {
    /// One key (the redrawing look).
    fn key(&mut self) -> io::Result<Key>;
    /// One typed line, None at end of input (the plain look).
    fn line(&mut self) -> io::Result<Option<String>>;
    /// A question starts and ends: the real terminal goes raw between.
    fn begin(&mut self) {}
    fn end(&mut self) {}
    /// Throws away what was typed or pasted and not read yet.
    fn drain(&mut self) {}
    /// A text is typed from here on: a pasted line break is part of it.
    fn typing(&mut self) {}
}

/// Keys and lines given in advance: what tests type.
#[derive(Debug, Default)]
pub struct Script {
    pub keys: VecDeque<Key>,
    pub lines: VecDeque<String>,
}

impl Script {
    pub fn keys(keys: &[Key]) -> Script {
        Script {
            keys: keys.iter().copied().collect(),
            lines: VecDeque::new(),
        }
    }
    pub fn lines(lines: &[&str]) -> Script {
        Script {
            keys: VecDeque::new(),
            lines: lines.iter().map(|s| s.to_string()).collect(),
        }
    }
}

impl Keys for Script {
    fn key(&mut self) -> io::Result<Key> {
        // Out of keys is the terminal closing: a cancel, never a hang.
        Ok(self.keys.pop_front().unwrap_or(Key::Quit))
    }
    fn line(&mut self) -> io::Result<Option<String>> {
        Ok(self.lines.pop_front())
    }
}

/// How questions look here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Look {
    /// Numbered lines and typed answers, never a redraw.
    pub plain: bool,
    pub color: bool,
    pub unicode: bool,
    /// Columns; longer lines are cut so a redraw stays one line each.
    pub width: usize,
}

impl Look {
    /// What a test sees: the redrawing look, no colour, plain symbols.
    pub fn test() -> Look {
        Look {
            plain: false,
            color: false,
            unicode: false,
            width: 80,
        }
    }

    pub fn plain_test() -> Look {
        Look {
            plain: true,
            ..Look::test()
        }
    }

    /// From the environment and the terminal: `plain` asked for, or a
    /// terminal that can't redraw.
    pub fn detect(plain_asked: bool, width: Option<usize>) -> Look {
        let env = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
        let dumb = env("TERM").is_none_or(|t| t == "dumb");
        let plain =
            plain_asked || dumb || env("CODERHELM_PLAIN").is_some_and(|v| v != "0" && v != "false");
        let color = env("NO_COLOR").is_none() && env("CLICOLOR").as_deref() != Some("0") && !dumb;
        let unicode = ["LC_ALL", "LC_CTYPE", "LANG"]
            .iter()
            .find_map(|k| env(k))
            .is_some_and(|v| {
                let v = v.to_ascii_lowercase();
                v.contains("utf-8") || v.contains("utf8")
            });
        Look {
            plain,
            color,
            unicode,
            width: width.unwrap_or(80).clamp(20, 200),
        }
    }

    pub fn sym(&self, fancy: &'static str, ascii: &'static str) -> &'static str {
        if self.unicode {
            fancy
        } else {
            ascii
        }
    }
    pub fn paint(&self, code: &str, s: &str) -> String {
        if self.color && !s.is_empty() {
            format!("\x1b[{code}m{s}\x1b[0m")
        } else {
            s.to_string()
        }
    }
    pub fn bar(&self) -> String {
        self.paint("90", self.sym("│", "|"))
    }
    fn dim(&self, s: &str) -> String {
        self.paint("2", s)
    }
}

/// One choice in a list.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Opt {
    pub label: String,
    /// Said after the label, dimmed: a folder, a reason.
    pub hint: String,
    /// The team or the machine keeps it as it is; the reason why.
    pub locked: Option<String>,
}

impl Opt {
    pub fn new(label: impl Into<String>) -> Opt {
        Opt {
            label: label.into(),
            ..Default::default()
        }
    }
    pub fn hint(mut self, h: impl Into<String>) -> Opt {
        self.hint = h.into();
        self
    }
    pub fn locked(mut self, why: impl Into<String>) -> Opt {
        self.locked = Some(why.into());
        self
    }
}

/// Questions on one terminal.
pub struct Ui<'a> {
    pub keys: &'a mut dyn Keys,
    pub out: &'a mut dyn Write,
    pub look: Look,
    /// Lines the open question drew, to draw it again in place.
    drawn: usize,
}

/// `text` in lines of at most `w` columns, broken between words.
pub fn wrap(text: &str, w: usize) -> Vec<String> {
    crate::style::wrap(text, w)
}

impl<'a> Ui<'a> {
    pub fn new(keys: &'a mut dyn Keys, out: &'a mut dyn Write, look: Look) -> Ui<'a> {
        Ui {
            keys,
            out,
            look,
            drawn: 0,
        }
    }

    fn put(&mut self, s: &str) {
        let _ = self.out.write_all(s.as_bytes());
    }

    fn flush(&mut self) {
        let _ = self.out.flush();
    }

    /// A line under the bar, cut to the width.
    fn row(&self, text: &str) -> String {
        format!("{}  {}", self.look.bar(), self.fit(text))
    }

    /// `text` cut at a word to what fits under the bar.
    fn fit(&self, text: &str) -> String {
        // Its colours take no columns.
        let mut seen = String::new();
        let mut rest = text;
        while let Some((a, b)) = rest.split_once("\x1b[") {
            seen.push_str(a);
            rest = b.split_once('m').map_or("", |(_, r)| r);
        }
        seen.push_str(rest);
        if crate::style::width(&seen) <= self.look.width.saturating_sub(4) {
            return text.to_string();
        }
        let text = &seen;
        let p = crate::style::Paint {
            unicode: self.look.unicode,
            ..crate::style::Paint::PLAIN
        };
        crate::style::cut(text, self.look.width.saturating_sub(4), &p)
    }

    /// Lines under the bar, wrapped at the width (for notes).
    fn wrapped(&self, text: &str) -> Vec<String> {
        wrap(text, self.look.width.saturating_sub(4).max(16))
    }

    /// The first line of a flow.
    pub fn intro(&mut self, title: &str) {
        let s = format!(
            "{}  {}\n{}\n",
            self.look.paint("90", self.look.sym("┌", "+")),
            self.look.paint("1", title),
            self.look.bar()
        );
        self.put(&s);
        self.flush();
    }

    /// A step that needed no question: what was found or done.
    pub fn done(&mut self, title: &str, detail: &str) {
        let mut s = format!(
            "{}  {}\n",
            self.look.paint("32", self.look.sym("◇", "o")),
            title
        );
        for l in self.wrapped(detail) {
            if !l.is_empty() || !detail.is_empty() {
                s.push_str(&format!("{}  {}\n", self.look.bar(), self.look.dim(&l)));
            }
        }
        s.push_str(&format!("{}\n", self.look.bar()));
        self.put(&s);
        self.flush();
    }

    /// Text under the bar (wrapped), for what a step should know.
    pub fn note(&mut self, text: &str) {
        if text.is_empty() {
            let s = format!("{}\n", self.look.bar());
            self.put(&s);
            self.flush();
            return;
        }
        let mut s = String::new();
        for l in self.wrapped(text) {
            s.push_str(&format!("{}  {}\n", self.look.bar(), l));
        }
        self.put(&s);
        self.flush();
    }

    /// A warning line under the bar.
    pub fn warn(&mut self, text: &str) {
        let mark = self.look.paint("33", self.look.sym("▲", "!"));
        let mut s = String::new();
        for l in self.wrapped(text) {
            s.push_str(&format!("{mark}  {l}\n"));
        }
        self.put(&s);
        self.flush();
    }

    /// The last line of a flow.
    pub fn outro(&mut self, text: &str) {
        let s = format!(
            "{}  {}\n",
            self.look.paint("90", self.look.sym("└", "+")),
            text
        );
        self.put(&s);
        self.flush();
    }

    /// The flow ended early.
    pub fn cancelled(&mut self, text: &str) {
        let s = format!(
            "{}  {}\n",
            self.look.paint("31", self.look.sym("■", "x")),
            text
        );
        self.put(&s);
        self.flush();
    }

    /// The open question, drawn again in place.
    fn draw(&mut self, lines: &[String]) {
        let mut s = String::new();
        if self.drawn > 0 {
            s.push_str(&format!("\x1b[{}A\r\x1b[J", self.drawn));
        }
        for l in lines {
            s.push_str(l);
            s.push('\n');
        }
        self.drawn = lines.len();
        self.put(&s);
        self.flush();
    }

    /// The question folded to its answer.
    fn settle(&mut self, question: &str, answer: &str) {
        let lines = vec![
            format!(
                "{}  {}",
                self.look.paint("32", self.look.sym("◇", "o")),
                self.fit(question)
            ),
            self.row(&self.look.dim(answer)),
            self.look.bar(),
        ];
        if self.look.plain {
            // Nothing to fold: say what was taken.
            let s = format!(
                "{}\n{}\n",
                self.row(&format!("Taken: {answer}")),
                self.look.bar()
            );
            self.put(&s);
            self.flush();
        } else {
            self.draw(&lines);
            self.put("\x1b[?25h");
            self.flush();
        }
        self.drawn = 0;
    }

    fn give_up(&mut self, question: &str) -> Cancelled {
        if !self.look.plain {
            let lines = vec![
                format!(
                    "{}  {}",
                    self.look.paint("31", self.look.sym("■", "x")),
                    self.fit(question)
                ),
                self.look.bar(),
            ];
            self.draw(&lines);
            self.put("\x1b[?25h");
            self.flush();
        }
        self.drawn = 0;
        Cancelled
    }

    fn head(&self, question: &str, help: &str) -> Vec<String> {
        let mut v = vec![format!(
            "{}  {}",
            self.look.paint("36", self.look.sym("◆", "*")),
            self.fit(question)
        )];
        if !help.is_empty() {
            for l in self.wrapped(help) {
                v.push(format!("{}  {}", self.look.bar(), self.look.dim(&l)));
            }
        }
        v
    }

    fn key(&mut self) -> Answer<Key> {
        match self.keys.key() {
            Ok(Key::Quit) | Ok(Key::Esc) | Err(_) => Err(Cancelled),
            Ok(k) => Ok(k),
        }
    }

    fn line(&mut self, prompt: &str) -> Answer<String> {
        let p = format!(
            "{}  {prompt}",
            self.look.paint("36", self.look.sym("›", ">"))
        );
        self.put(&p);
        self.flush();
        match self.keys.line() {
            Ok(Some(l)) => {
                let t = l.trim().to_string();
                if t.eq_ignore_ascii_case("q") || t.eq_ignore_ascii_case("quit") {
                    Err(Cancelled)
                } else {
                    Ok(t)
                }
            }
            _ => Err(Cancelled),
        }
    }

    /// One of `opts`; Enter takes `default`. The answer is its index.
    pub fn select(
        &mut self,
        question: &str,
        help: &str,
        opts: &[Opt],
        default: usize,
    ) -> Answer<usize> {
        let default = default.min(opts.len().saturating_sub(1));
        if self.look.plain {
            return self.select_plain(question, help, opts, default);
        }
        let mut at = default;
        let w = label_width(opts);
        self.keys.begin();
        self.put("\x1b[?25l");
        let r = loop {
            let mut lines = self.head(question, help);
            for (i, o) in opts.iter().enumerate() {
                let padded = format!("{:<w$}", o.label);
                let mark = if i == at {
                    self.look.paint("36", self.look.sym("●", ">"))
                } else {
                    self.look.dim(self.look.sym("○", " "))
                };
                let label = if o.hint.is_empty() {
                    o.label.clone()
                } else {
                    padded
                };
                let label = if i == at {
                    label
                } else {
                    self.look.dim(&label)
                };
                let hint = if o.hint.is_empty() {
                    String::new()
                } else {
                    format!("  {}", self.look.dim(&o.hint))
                };
                lines.push(self.row(&format!("{mark} {label}{hint}")));
            }
            lines.push(
                self.row(
                    &self
                        .look
                        .dim("up/down to move, enter to choose, esc to leave"),
                ),
            );
            lines.push(self.look.paint("90", self.look.sym("└", "+")));
            self.draw(&lines);
            match self.key() {
                Err(c) => break Err(c),
                Ok(Key::Up) | Ok(Key::Char('k')) | Ok(Key::Left) => {
                    at = if at == 0 { opts.len() - 1 } else { at - 1 }
                }
                Ok(Key::Down) | Ok(Key::Char('j')) | Ok(Key::Tab) | Ok(Key::Right) => {
                    at = (at + 1) % opts.len()
                }
                Ok(Key::Home) => at = 0,
                Ok(Key::End) => at = opts.len() - 1,
                Ok(Key::Char(c)) if c.is_ascii_digit() => {
                    let n = c.to_digit(10).unwrap_or(0) as usize;
                    if (1..=opts.len()).contains(&n) {
                        at = n - 1;
                    }
                }
                Ok(Key::Enter) => break Ok(at),
                Ok(_) => {}
            }
        };
        self.keys.end();
        match r {
            Ok(i) => {
                self.settle(question, &opts[i].label);
                Ok(i)
            }
            Err(_) => Err(self.give_up(question)),
        }
    }

    fn select_plain(
        &mut self,
        question: &str,
        help: &str,
        opts: &[Opt],
        default: usize,
    ) -> Answer<usize> {
        let mut s = String::new();
        for l in self.head(question, help) {
            s.push_str(&l);
            s.push('\n');
        }
        for (i, o) in opts.iter().enumerate() {
            let hint = if o.hint.is_empty() {
                String::new()
            } else {
                format!(" ({})", o.hint)
            };
            s.push_str(&format!(
                "{}\n",
                self.row(&format!("{}. {}{hint}", i + 1, o.label))
            ));
        }
        self.put(&s);
        loop {
            let a = self.line(&format!(
                "Type a number, or press Enter for {}: ",
                default + 1
            ))?;
            if a.is_empty() {
                self.settle(question, &opts[default].label);
                return Ok(default);
            }
            match a.parse::<usize>() {
                Ok(n) if (1..=opts.len()).contains(&n) => {
                    self.settle(question, &opts[n - 1].label);
                    return Ok(n - 1);
                }
                _ => self.warn(&format!("Type a number from 1 to {}.", opts.len())),
            }
        }
    }

    /// Some of `opts`, ticked as in `ticked` to start; Enter takes them.
    /// A locked one keeps its tick and says why.
    pub fn multiselect(
        &mut self,
        question: &str,
        help: &str,
        opts: &[Opt],
        ticked: &[bool],
    ) -> Answer<Vec<bool>> {
        let mut on: Vec<bool> = (0..opts.len())
            .map(|i| ticked.get(i).copied().unwrap_or(false))
            .collect();
        if opts.is_empty() {
            return Ok(on);
        }
        if self.look.plain {
            return self.multiselect_plain(question, help, opts, on);
        }
        let mut at = 0usize;
        let mut said = String::new();
        let w = label_width(opts);
        self.keys.begin();
        self.put("\x1b[?25l");
        let r = loop {
            let mut lines = self.head(question, help);
            for (i, o) in opts.iter().enumerate() {
                let pointer = if i == at {
                    self.look.paint("36", self.look.sym("›", ">"))
                } else {
                    " ".into()
                };
                let bx = if on[i] { "[x]" } else { "[ ]" };
                let bx = if o.locked.is_some() {
                    self.look.dim(bx)
                } else if on[i] {
                    self.look.paint("32", bx)
                } else {
                    bx.to_string()
                };
                let hint = match (&o.locked, o.hint.is_empty()) {
                    (Some(why), _) => format!("  {}", self.look.dim(why)),
                    (None, false) => format!("  {}", self.look.dim(&o.hint)),
                    (None, true) => String::new(),
                };
                let label = if hint.is_empty() {
                    o.label.clone()
                } else {
                    format!("{:<w$}", o.label)
                };
                lines.push(self.row(&format!("{pointer} {bx} {label}{hint}")));
            }
            if !said.is_empty() {
                lines.push(format!(
                    "{}  {}",
                    self.look.paint("33", self.look.sym("▲", "!")),
                    self.fit(&said)
                ));
            }
            lines.push(
                self.row(
                    &self
                        .look
                        .dim("space ticks, a ticks all, enter to accept, esc to leave"),
                ),
            );
            lines.push(self.look.paint("90", self.look.sym("└", "+")));
            self.draw(&lines);
            said.clear();
            match self.key() {
                Err(c) => break Err(c),
                Ok(Key::Up) | Ok(Key::Char('k')) => {
                    at = if at == 0 { opts.len() - 1 } else { at - 1 }
                }
                Ok(Key::Down) | Ok(Key::Char('j')) | Ok(Key::Tab) => at = (at + 1) % opts.len(),
                Ok(Key::Home) => at = 0,
                Ok(Key::End) => at = opts.len() - 1,
                Ok(Key::Space) | Ok(Key::Char('x')) | Ok(Key::Right) | Ok(Key::Left) => {
                    match &opts[at].locked {
                        Some(why) => said = format!("{}: {why}.", opts[at].label),
                        None => on[at] = !on[at],
                    }
                }
                Ok(Key::Char('a')) => {
                    let free: Vec<usize> = (0..opts.len())
                        .filter(|i| opts[*i].locked.is_none())
                        .collect();
                    let all = free.iter().all(|i| on[*i]);
                    for i in free {
                        on[i] = !all;
                    }
                }
                Ok(Key::Enter) => break Ok(()),
                Ok(_) => {}
            }
        };
        self.keys.end();
        match r {
            Ok(()) => {
                let words = ticked_words(opts, &on);
                self.settle(question, &words);
                Ok(on)
            }
            Err(_) => Err(self.give_up(question)),
        }
    }

    fn multiselect_plain(
        &mut self,
        question: &str,
        help: &str,
        opts: &[Opt],
        mut on: Vec<bool>,
    ) -> Answer<Vec<bool>> {
        let mut s = String::new();
        for l in self.head(question, help) {
            s.push_str(&l);
            s.push('\n');
        }
        self.put(&s);
        loop {
            let mut s = String::new();
            for (i, o) in opts.iter().enumerate() {
                let extra = match &o.locked {
                    Some(why) => format!(" ({why})"),
                    None if !o.hint.is_empty() => format!(" ({})", o.hint),
                    None => String::new(),
                };
                s.push_str(&format!(
                    "{}\n",
                    self.row(&format!(
                        "{}. [{}] {}{extra}",
                        i + 1,
                        if on[i] { "x" } else { " " },
                        o.label
                    ))
                ));
            }
            self.put(&s);
            let a = self.line("Type numbers to tick or untick, or press Enter to accept: ")?;
            if a.is_empty() {
                let words = ticked_words(opts, &on);
                self.settle(question, &words);
                return Ok(on);
            }
            for tok in a
                .split(|c: char| c == ',' || c.is_whitespace())
                .filter(|t| !t.is_empty())
            {
                match tok.parse::<usize>() {
                    Ok(n) if (1..=opts.len()).contains(&n) => match &opts[n - 1].locked {
                        Some(why) => self.warn(&format!("{}: {why}.", opts[n - 1].label)),
                        None => on[n - 1] = !on[n - 1],
                    },
                    _ => self.warn(&format!(
                        "There's no {tok}: type numbers from 1 to {}.",
                        opts.len()
                    )),
                }
            }
        }
    }

    /// A typed answer; Enter on nothing takes `default`. `check` turns
    /// what was typed into what is kept, or says what's wrong.
    pub fn text(
        &mut self,
        question: &str,
        help: &str,
        default: &str,
        check: &dyn Fn(&str) -> Result<String, String>,
    ) -> Answer<String> {
        if self.look.plain {
            let mut s = String::new();
            for l in self.head(question, help) {
                s.push_str(&l);
                s.push('\n');
            }
            self.put(&s);
            loop {
                let a = self.line(&format!("Type it, or press Enter for {default}: "))?;
                let typed = if a.is_empty() { default.to_string() } else { a };
                match check(&typed) {
                    Ok(v) => {
                        self.settle(question, &v);
                        return Ok(v);
                    }
                    Err(why) => self.warn(&why),
                }
            }
        }
        let mut typed = Field::default();
        let mut said = String::new();
        self.keys.begin();
        self.keys.typing();
        let r = loop {
            let mut lines = self.head(question, help);
            let empty = typed.string().is_empty();
            let room = self.look.width.saturating_sub(5).max(4);
            let (left, (before, on, after), right) = typed.row(room);
            let before = if empty {
                let p = crate::style::Paint {
                    unicode: self.look.unicode,
                    ..crate::style::Paint::PLAIN
                };
                self.look.dim(&crate::style::cut(default, room - 1, &p))
            } else if left {
                self.look.dim(self.look.sym("…", "<")) + &before
            } else {
                before
            };
            let more = if right {
                self.look.dim(self.look.sym("…", ">"))
            } else {
                String::new()
            };
            // Without colours the cursor is a line between two letters.
            let cursor = if self.look.color {
                format!("\x1b[7m{on}\x1b[0m")
            } else if after.is_empty() && on == " " {
                "_".into()
            } else {
                format!("_{on}")
            };
            // It fits already; cut again it could lose the cursor.
            let bar = self.look.bar();
            lines.push(format!("{bar}  {before}{cursor}{after}{more}"));
            if !said.is_empty() {
                lines.push(format!(
                    "{}  {}",
                    self.look.paint("33", self.look.sym("▲", "!")),
                    self.fit(&said)
                ));
            }
            lines.push(self.row(&self.look.dim("enter to accept, esc to leave")));
            lines.push(self.look.paint("90", self.look.sym("└", "+")));
            self.draw(&lines);
            match self.key() {
                Err(c) => break Err(c),
                Ok(Key::Enter) => {
                    let t = if typed.is_blank() {
                        default.to_string()
                    } else {
                        typed.string().trim().to_string()
                    };
                    match check(&t) {
                        Ok(v) => break Ok(v),
                        Err(why) => said = why,
                    }
                }
                Ok(k) => typed.on_key(&k),
            }
        };
        self.keys.end();
        match r {
            Ok(v) => {
                self.settle(question, &v);
                Ok(v)
            }
            Err(_) => Err(self.give_up(question)),
        }
    }
}

/// The widest label, so hints line up.
fn label_width(opts: &[Opt]) -> usize {
    opts.iter()
        .map(|o| o.label.chars().count())
        .max()
        .unwrap_or(0)
}

/// The ticked labels, for the folded answer.
fn ticked_words(opts: &[Opt], on: &[bool]) -> String {
    let t: Vec<&str> = opts
        .iter()
        .zip(on)
        .filter(|(_, on)| **on)
        .map(|(o, _)| o.label.as_str())
        .collect();
    if t.is_empty() {
        "none".into()
    } else {
        t.join(", ")
    }
}

/// Lines written through it show under the bar, as they come: for what
/// another part of the runner says in the middle of a step.
pub struct Barred<'w> {
    out: &'w mut dyn Write,
    look: Look,
    line: Vec<u8>,
}

impl<'w> Barred<'w> {
    pub fn new(out: &'w mut dyn Write, look: Look) -> Barred<'w> {
        Barred {
            out,
            look,
            line: Vec::new(),
        }
    }
}

impl Write for Barred<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        for b in buf {
            if *b == b'\n' {
                let text = String::from_utf8_lossy(&self.line).into_owned();
                for l in wrap(&text, self.look.width.saturating_sub(4).max(16)) {
                    writeln!(self.out, "{}  {l}", self.look.bar())?;
                }
                self.line.clear();
            } else {
                self.line.push(*b);
            }
        }
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        self.out.flush()
    }
}

impl Drop for Barred<'_> {
    fn drop(&mut self) {
        if !self.line.is_empty() {
            let text = String::from_utf8_lossy(&self.line).into_owned();
            let _ = writeln!(self.out, "{}  {text}", self.look.bar());
        }
        let _ = self.out.flush();
    }
}

// ── The real terminal ──────────────────────────────────────────────────

/// The person's terminal: stdin when it is one, else the terminal device
/// (`curl ... | sh` leaves stdin on the download). Raw only while a
/// question waits for a key, so Ctrl-C works as usual between questions.
pub struct Tty {
    file: Option<std::fs::File>,
    fd: i32,
    saved: Option<libc::termios>,
    pending: VecDeque<u8>,
    /// A text is typed, and in it something is being pasted.
    typing: bool,
    pasting: bool,
    /// The character before was a carriage return.
    cr: bool,
}

/// The terminal to put back when the program is told to stop while a
/// question waits, which nothing else would do.
static RAW: AtomicPtr<(i32, libc::termios)> = AtomicPtr::new(std::ptr::null_mut());
const STOPS: [libc::c_int; 2] = [libc::SIGTERM, libc::SIGHUP];

extern "C" fn put_back(sig: libc::c_int) {
    let was = RAW.load(Ordering::SeqCst);
    // SAFETY: only calls a signal handler may make; what `RAW` points to is
    // never freed.
    unsafe {
        if let Some((fd, t)) = was.as_ref() {
            libc::tcsetattr(*fd, libc::TCSANOW, t);
            if libc::isatty(1) == 1 {
                let s = b"\x1b[?2004l\x1b[?25h";
                libc::write(1, s.as_ptr() as *const libc::c_void, s.len());
            }
        }
        libc::signal(sig, libc::SIG_DFL);
        libc::raise(sig);
    }
}

/// Codes for the terminal, never into a file.
fn codes(s: &[u8]) {
    // SAFETY: isatty on a standard descriptor has no preconditions.
    if unsafe { libc::isatty(1) } == 1 {
        let _ = io::stdout().write_all(s);
        let _ = io::stdout().flush();
    }
}

impl Tty {
    /// None with no terminal to ask on.
    pub fn open() -> Option<Tty> {
        // SAFETY: isatty on a standard descriptor has no preconditions.
        if unsafe { libc::isatty(0) } == 1 {
            return Some(Tty {
                file: None,
                fd: 0,
                saved: None,
                pending: VecDeque::new(),
                typing: false,
                pasting: false,
                cr: false,
            });
        }
        let f = crate::term::open_terminal()?;
        use std::os::unix::io::AsRawFd;
        let fd = f.as_raw_fd();
        Some(Tty {
            file: Some(f),
            fd,
            saved: None,
            pending: VecDeque::new(),
            typing: false,
            pasting: false,
            cr: false,
        })
    }

    /// Columns of the terminal stdout (or this one) is on.
    pub fn width(&self) -> Option<usize> {
        for fd in [1, self.fd] {
            // SAFETY: TIOCGWINSZ fills a zeroed winsize; a failed call
            // leaves it zero, which is ignored.
            let mut ws: libc::winsize = unsafe { std::mem::zeroed() };
            if unsafe { libc::ioctl(fd, libc::TIOCGWINSZ, &mut ws) } == 0 && ws.ws_col > 0 {
                return Some(ws.ws_col as usize);
            }
        }
        None
    }

    fn byte(&mut self, wait_tenths: Option<u8>) -> io::Result<Option<u8>> {
        if let Some(b) = self.pending.pop_front() {
            return Ok(Some(b));
        }
        if let (Some(t), Some(saved)) = (wait_tenths, self.saved) {
            // A short wait: after Escape, an arrow's bytes follow at once.
            let mut raw = raw_of(saved);
            raw.c_cc[libc::VMIN] = 0;
            raw.c_cc[libc::VTIME] = t;
            // SAFETY: as in `begin`.
            unsafe { libc::tcsetattr(self.fd, libc::TCSANOW, &raw) };
        }
        let mut b = [0u8; 1];
        // SAFETY: reads one byte into a one-byte buffer from our own fd.
        let n = unsafe { libc::read(self.fd, b.as_mut_ptr() as *mut libc::c_void, 1) };
        if let (Some(_), Some(saved)) = (wait_tenths, self.saved) {
            let raw = raw_of(saved);
            // SAFETY: as in `begin`.
            unsafe { libc::tcsetattr(self.fd, libc::TCSANOW, &raw) };
        }
        match n {
            1 => Ok(Some(b[0])),
            0 => Ok(None),
            _ => {
                let e = io::Error::last_os_error();
                if e.kind() == io::ErrorKind::Interrupted {
                    Ok(None)
                } else {
                    Err(e)
                }
            }
        }
    }
}

pub(crate) fn raw_of(saved: libc::termios) -> libc::termios {
    let mut raw = saved;
    raw.c_lflag &= !(libc::ICANON | libc::ECHO | libc::ISIG | libc::IEXTEN);
    raw.c_iflag &= !(libc::IXON | libc::ICRNL);
    raw.c_cc[libc::VMIN] = 1;
    raw.c_cc[libc::VTIME] = 0;
    raw
}

/// A key from the bytes a terminal sends.
pub fn parse_key(first: u8, next: &mut dyn FnMut(bool) -> Option<u8>) -> Key {
    match first {
        3 | 4 => Key::Quit,
        1 => Key::LineStart,
        5 => Key::LineEnd,
        11 => Key::CutAfter,
        19 => Key::Now,
        21 => Key::CutBefore,
        23 => Key::CutWord,
        b'\r' | b'\n' => Key::Enter,
        b'\t' => Key::Tab,
        b' ' => Key::Space,
        8 | 127 => Key::Backspace,
        27 => match next(true) {
            None => Key::Esc,
            Some(b'[') | Some(b'O') => match next(false) {
                Some(b'A') => Key::Up,
                Some(b'B') => Key::Down,
                Some(b'C') => Key::Right,
                Some(b'D') => Key::Left,
                Some(b'H') => Key::Home,
                Some(b'F') => Key::End,
                Some(d) if d.is_ascii_digit() => {
                    // `ESC [ 1 ~`, or `ESC [ 1 ; 5 A` with a modifier: read
                    // to the byte that ends it.
                    let mut seq = vec![d];
                    let last = loop {
                        match next(false) {
                            Some(b @ 0x40..=0x7e) => break b,
                            Some(b) => seq.push(b),
                            None => break 0,
                        }
                    };
                    // `1;3C`: 3 is Option, 5 Ctrl, 9 Command; Shift alone (2)
                    // changes nothing here.
                    let with = seq.iter().position(|b| *b == b';').and_then(|i| {
                        let n = std::str::from_utf8(&seq[i + 1..]).ok()?;
                        n.parse::<u8>().ok()
                    });
                    let word = with.is_some_and(|m| m.saturating_sub(1) & 0b1110 != 0);
                    match (seq.as_slice(), last) {
                        (_, b'C') if word => Key::WordRight,
                        (_, b'D') if word => Key::WordLeft,
                        (b"3", b'~') => Key::Delete,
                        // Option or Ctrl with it takes one character too.
                        ([b'3', b';', ..], b'~') => Key::Delete,
                        (b"200", b'~') => Key::PasteStart,
                        (b"201", b'~') => Key::PasteEnd,
                        (b"1" | b"7", b'~') => Key::Home,
                        (b"4" | b"8", b'~') => Key::End,
                        (b"5", b'~') => Key::PageUp,
                        (b"6", b'~') => Key::PageDown,
                        (_, b'A') => Key::Up,
                        (_, b'B') => Key::Down,
                        (_, b'C') => Key::Right,
                        (_, b'D') => Key::Left,
                        (_, b'H') => Key::Home,
                        (_, b'F') => Key::End,
                        _ => Key::Other,
                    }
                }
                _ => Key::Other,
            },
            Some(b'b') => Key::WordLeft,
            Some(b'f') => Key::WordRight,
            Some(8 | 127) => Key::CutWord,
            Some(_) => Key::Other,
        },
        b if b < 0x20 => Key::Other,
        b if b < 0x80 => Key::Char(b as char),
        b => {
            // UTF-8: the lead byte says how many follow.
            let n = if b >= 0xF0 {
                3
            } else if b >= 0xE0 {
                2
            } else {
                1
            };
            let mut buf = vec![b];
            for _ in 0..n {
                match next(false) {
                    Some(c) => buf.push(c),
                    None => break,
                }
            }
            std::str::from_utf8(&buf)
                .ok()
                .and_then(|s| s.chars().next())
                .map_or(Key::Other, Key::Char)
        }
    }
}

impl Keys for Tty {
    fn key(&mut self) -> io::Result<Key> {
        let Some(first) = self.byte(None)? else {
            return Ok(Key::Quit);
        };
        // What follows Escape comes within a tenth of a second, or Escape
        // was pressed alone.
        let mut next = |_: bool| self.byte(Some(1)).ok().flatten();
        let k = parse_key(first, &mut next);
        let cr = std::mem::replace(&mut self.cr, first == b'\r');
        match k {
            Key::PasteStart | Key::PasteEnd => {
                self.pasting = k == Key::PasteStart;
                Ok(Key::Other)
            }
            // Only a key a person presses ends the text.
            // A line break of two characters is one.
            Key::Enter if self.pasting && first == b'\n' && cr => Ok(Key::Other),
            Key::Enter | Key::Tab if self.pasting => Ok(Key::Space),
            Key::Char(_) | Key::Space | Key::Quit => Ok(k),
            _ if self.pasting => Ok(Key::Other),
            k => Ok(k),
        }
    }

    fn line(&mut self) -> io::Result<Option<String>> {
        let mut s = String::new();
        let n = match &mut self.file {
            None => io::stdin().lock().read_line(&mut s)?,
            Some(f) => {
                // Unbuffered: one byte at a time, so nothing after the
                // line is taken from the next question.
                let mut b = [0u8; 1];
                let mut bytes = Vec::new();
                loop {
                    match f.read(&mut b)? {
                        0 => break,
                        _ if b[0] == b'\n' => {
                            bytes.push(b'\n');
                            break;
                        }
                        _ => bytes.push(b[0]),
                    }
                }
                s = String::from_utf8_lossy(&bytes).into_owned();
                bytes.len()
            }
        };
        Ok((n > 0).then_some(s))
    }

    fn drain(&mut self) {
        // The rest of a long paste may still be on its way.
        std::thread::sleep(std::time::Duration::from_millis(50));
        self.pending.clear();
        // SAFETY: tcflush on our own terminal fd has no preconditions.
        unsafe { libc::tcflush(self.fd, libc::TCIFLUSH) };
    }

    fn begin(&mut self) {
        let mut t: libc::termios = unsafe { std::mem::zeroed() };
        // SAFETY: tcgetattr fills `t` from our own terminal fd; tcsetattr
        // sets a copy of it. `end` (or drop) puts the saved one back.
        if unsafe { libc::tcgetattr(self.fd, &mut t) } == 0 {
            self.saved = Some(t);
            RAW.store(Box::into_raw(Box::new((self.fd, t))), Ordering::SeqCst);
            for sig in STOPS {
                // SAFETY: a handler that only does what one may; someone
                // else's stays.
                unsafe {
                    let mut now: libc::sigaction = std::mem::zeroed();
                    libc::sigaction(sig, std::ptr::null(), &mut now);
                    if now.sa_sigaction == libc::SIG_DFL {
                        libc::signal(sig, put_back as *const () as libc::sighandler_t);
                    }
                }
            }
            let raw = raw_of(t);
            unsafe { libc::tcsetattr(self.fd, libc::TCSANOW, &raw) };
        }
    }

    fn typing(&mut self) {
        // The terminal says where a paste begins and ends.
        self.typing = true;
        codes(b"\x1b[?2004h");
    }

    fn end(&mut self) {
        if std::mem::take(&mut self.typing) {
            self.pasting = false;
            codes(b"\x1b[?2004l");
        }
        if let Some(t) = self.saved.take() {
            // SAFETY: restores what `begin` read.
            unsafe { libc::tcsetattr(self.fd, libc::TCSANOW, &t) };
            RAW.store(std::ptr::null_mut(), Ordering::SeqCst);
        }
    }
}

impl Drop for Tty {
    fn drop(&mut self) {
        self.end();
        // The cursor shows again whatever happened.
        codes(b"\x1b[?25h");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run<T>(look: Look, s: &mut Script, f: impl FnOnce(&mut Ui) -> T) -> (T, String) {
        let mut out: Vec<u8> = Vec::new();
        let r = {
            let mut ui = Ui::new(s, &mut out, look);
            f(&mut ui)
        };
        (r, String::from_utf8_lossy(&out).into_owned())
    }

    fn opts() -> Vec<Opt> {
        vec![
            Opt::new("Yes, on this Mac").hint("recommended"),
            Opt::new("No, in CoderHelm's cloud"),
        ]
    }

    #[test]
    fn one_enter_takes_the_default_and_the_question_folds_to_its_answer() {
        let (r, out) = run(Look::test(), &mut Script::keys(&[Key::Enter]), |ui| {
            ui.select("Run your tickets here?", "", &opts(), 0)
        });
        assert_eq!(r, Ok(0));
        assert!(
            out.contains("> Yes, on this Mac          recommended"),
            "{out}"
        );
        assert!(
            out.ends_with("o  Run your tickets here?\n|  Yes, on this Mac\n|\n\x1b[?25h"),
            "{out:?}"
        );
    }

    /// In colour too, a text longer than the row keeps its cursor and the
    /// words before it on the screen.
    #[test]
    fn a_long_text_keeps_its_cursor_in_colour() {
        let look = Look {
            color: true,
            ..Look::test()
        };
        let mut keys: Vec<Key> = "many words "
            .repeat(12)
            .chars()
            .chain("and the last ones".chars())
            .map(|c| if c == ' ' { Key::Space } else { Key::Char(c) })
            .collect();
        keys.push(Key::Enter);
        let (_, out) = run(look, &mut Script::keys(&keys), |ui| {
            ui.text("What should it do?", "", "", &|v| Ok(v.to_string()))
        });
        let last = "and the last ones\x1b[7m \x1b[0m\n";
        assert!(out.contains(last), "{out:?}");
        // What is measured is what is seen, not its colours.
        let mut s = Script::keys(&[]);
        let mut to = Vec::new();
        let ui = Ui::new(&mut s, &mut to, look);
        let dim = look.dim(&"a".repeat(76));
        assert_eq!(ui.fit(&dim), dim);
        assert_eq!(crate::style::width(&ui.fit(&look.dim(&"a".repeat(77)))), 76);
    }

    #[test]
    fn arrows_wrap_and_digits_jump() {
        let k = [Key::Up, Key::Enter];
        let (r, _) = run(Look::test(), &mut Script::keys(&k), |ui| {
            ui.select("Q", "", &opts(), 0)
        });
        assert_eq!(r, Ok(1));
        let k = [Key::Char('2'), Key::Down, Key::Enter];
        let (r, _) = run(Look::test(), &mut Script::keys(&k), |ui| {
            ui.select("Q", "", &opts(), 0)
        });
        assert_eq!(r, Ok(0));
    }

    #[test]
    fn escape_ctrl_c_and_a_closed_terminal_cancel() {
        for k in [Key::Esc, Key::Quit] {
            let (r, out) = run(Look::test(), &mut Script::keys(&[Key::Down, k]), |ui| {
                ui.select("Q", "", &opts(), 0)
            });
            assert_eq!(r, Err(Cancelled));
            assert!(out.contains("x  Q"), "{out}");
        }
        let (r, _) = run(Look::test(), &mut Script::keys(&[]), |ui| {
            ui.multiselect("Q", "", &opts(), &[true, true])
        });
        assert_eq!(r, Err(Cancelled));
    }

    #[test]
    fn multiselect_ticks_with_space_a_toggles_all_and_locked_rows_say_why() {
        let o = vec![
            Opt::new("larkspur/checkout").hint("~/code/checkout"),
            Opt::new("larkspur/api"),
            Opt::new("orders-db").locked("your team keeps it off"),
        ];
        let k = [Key::Down, Key::Space, Key::Enter];
        let (r, out) = run(Look::test(), &mut Script::keys(&k), |ui| {
            ui.multiselect("Which repos?", "", &o, &[true, true, false])
        });
        assert_eq!(r, Ok(vec![true, false, false]));
        assert!(
            out.contains("o  Which repos?\n|  larkspur/checkout\n"),
            "{out}"
        );
        let k = [Key::Char('a'), Key::Enter];
        let (r, _) = run(Look::test(), &mut Script::keys(&k), |ui| {
            ui.multiselect("Q", "", &o, &[true, true, false])
        });
        assert_eq!(
            r,
            Ok(vec![false, false, false]),
            "a unticks all when all are ticked"
        );
        let k = [Key::End, Key::Space, Key::Enter];
        let (r, out) = run(Look::test(), &mut Script::keys(&k), |ui| {
            ui.multiselect("Q", "", &o, &[true, true, false])
        });
        assert_eq!(r, Ok(vec![true, true, false]));
        assert!(out.contains("orders-db: your team keeps it off."), "{out}");
    }

    #[test]
    fn text_takes_the_default_checks_and_asks_again() {
        let check = |t: &str| {
            if t.starts_with('~') {
                Ok(t.to_string())
            } else {
                Err("A folder like ~/code.".to_string())
            }
        };
        let (r, _) = run(Look::test(), &mut Script::keys(&[Key::Enter]), |ui| {
            ui.text("Which folder?", "", "~/code", &check)
        });
        assert_eq!(r, Ok("~/code".into()));
        let mut k = vec![Key::Char('x'), Key::Enter, Key::Backspace];
        k.extend("~/src".chars().map(Key::Char));
        k.push(Key::Enter);
        let (r, out) = run(Look::test(), &mut Script::keys(&k), |ui| {
            ui.text("Which folder?", "", "~/code", &check)
        });
        assert_eq!(r, Ok("~/src".into()));
        assert!(out.contains("A folder like ~/code."), "{out}");
    }

    #[test]
    fn the_plain_look_numbers_lines_and_never_redraws() {
        let mut s = Script::lines(&["7", "2"]);
        let (r, out) = run(Look::plain_test(), &mut s, |ui| {
            ui.select("Run here?", "", &opts(), 0)
        });
        assert_eq!(r, Ok(1));
        assert!(!out.contains('\x1b'), "{out:?}");
        assert!(out.contains("1. Yes, on this Mac (recommended)"), "{out}");
        assert!(out.contains("Type a number from 1 to 2."), "{out}");
        assert!(out.contains("Taken: No, in CoderHelm's cloud"), "{out}");
        let mut s = Script::lines(&["1 3", ""]);
        let o = vec![
            Opt::new("a"),
            Opt::new("b"),
            Opt::new("c").locked("kept off"),
        ];
        let (r, out) = run(Look::plain_test(), &mut s, |ui| {
            ui.multiselect("Q", "", &o, &[true, true, false])
        });
        assert_eq!(r, Ok(vec![false, true, false]));
        assert!(out.contains("c: kept off."), "{out}");
        // End of input, or q, leaves.
        let (r, _) = run(Look::plain_test(), &mut Script::lines(&[]), |ui| {
            ui.select("Q", "", &opts(), 0)
        });
        assert_eq!(r, Err(Cancelled));
        let (r, _) = run(Look::plain_test(), &mut Script::lines(&["q"]), |ui| {
            ui.text("Q", "", "x", &|t| Ok(t.to_string()))
        });
        assert_eq!(r, Err(Cancelled));
    }

    #[test]
    fn long_lines_are_cut_to_the_width_so_a_redraw_stays_in_place() {
        let look = Look {
            width: 30,
            ..Look::test()
        };
        let o = vec![Opt::new("larkspur/a-very-long-repository-name").hint("~/code/x")];
        let (_, out) = run(look, &mut Script::keys(&[Key::Enter]), |ui| {
            ui.select("Q", "", &o, 0)
        });
        for l in out.lines() {
            let plain = l.replace("\x1b[?25l", "").replace("\x1b[?25h", "");
            let plain = plain.split("\x1b[J").last().unwrap_or("").to_string();
            assert!(plain.chars().count() <= 30, "{plain:?}");
        }
    }

    #[test]
    fn terminal_bytes_become_keys() {
        let key = |bytes: &[u8]| {
            let mut rest: VecDeque<u8> = bytes[1..].iter().copied().collect();
            parse_key(bytes[0], &mut |_| rest.pop_front())
        };
        assert_eq!(key(b"\x1b[A"), Key::Up);
        assert_eq!(key(b"\x1bOB"), Key::Down);
        assert_eq!(key(b"\x1b"), Key::Esc);
        assert_eq!(key(b"\x1b[2~"), Key::Other);
        assert_eq!(key(b"\x1b[1~"), Key::Home);
        assert_eq!(key(&[3]), Key::Quit);
        assert_eq!(key(&[4]), Key::Quit);
        assert_eq!(key(b"\r"), Key::Enter);
        assert_eq!(key(&[127]), Key::Backspace);
        assert_eq!(key("é".as_bytes()), Key::Char('é'));
        assert_eq!(key(b" "), Key::Space);
        for (bytes, want) in [
            // Option with an arrow, as the terminals send it.
            (&b"\x1bb"[..], Key::WordLeft),
            (b"\x1bf", Key::WordRight),
            (b"\x1b[1;3D", Key::WordLeft),
            (b"\x1b[1;3C", Key::WordRight),
            (b"\x1b[1;5D", Key::WordLeft),
            (b"\x1b[1;5C", Key::WordRight),
            (b"\x1b[1;9D", Key::WordLeft),
            // Shift alone, and the others with a modifier, stay plain.
            (b"\x1b[1;2D", Key::Left),
            (b"\x1b[1;5A", Key::Up),
            (b"\x1b[1;3B", Key::Down),
            (b"\x1b[1;5H", Key::Home),
            (b"\x1b[D", Key::Left),
            (b"\x1bOC", Key::Right),
            (b"\x1b[3~", Key::Delete),
            (b"\x1b[3;5~", Key::Delete),
            (b"\x1b\x7f", Key::CutWord),
            (b"\x17", Key::CutWord),
            (b"\x15", Key::CutBefore),
            (b"\x0b", Key::CutAfter),
            (b"\x01", Key::LineStart),
            (b"\x05", Key::LineEnd),
            (b"\x13", Key::Now),
            (b"\x1b[200~", Key::PasteStart),
            (b"\x1b[201~", Key::PasteEnd),
        ] {
            assert_eq!(key(bytes), want, "{bytes:?}");
        }
    }

    #[test]
    fn a_text_is_corrected_in_its_middle() {
        let mut k: Vec<Key> = "acme".chars().map(Key::Char).collect();
        k.extend([Key::Left, Key::Left, Key::Char('x'), Key::Home, Key::Delete]);
        k.extend([Key::End, Key::Char('!'), Key::Enter]);
        let look = Look::test();
        let (got, out) = run(look, &mut Script::keys(&k), |ui| {
            ui.text("Name", "", "", &|t| Ok(t.to_string()))
        });
        assert_eq!(got.unwrap(), "cxme!");
        assert!(out.contains("acx_me"), "{out}");
        let look = Look {
            color: true,
            ..look
        };
        let (_, out) = run(look, &mut Script::keys(&k), |ui| {
            ui.text("Name", "", "", &|t| Ok(t.to_string()))
        });
        assert!(out.contains("acx\x1b[7mm\x1b[0me"), "{out}");
    }

    #[test]
    fn no_color_and_dumb_terminals_are_respected() {
        // Detect reads the environment; only the parts that don't need it.
        let l = Look::test();
        assert_eq!(l.paint("31", "x"), "x");
        let c = Look { color: true, ..l };
        assert_eq!(c.paint("31", "x"), "\x1b[31mx\x1b[0m");
    }
}
