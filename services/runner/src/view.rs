//! What the runner's screens say, as lines ([`crate::style::Line`]) and
//! nothing else: no terminal, no clock, no files, so every state is tested
//! as text at any width.
//!
//! `coderhelm watch` is [`list_page`], [`run_page`] and [`help_page`];
//! `coderhelm runs`, `logs` and `status` print the same parts without the
//! keys.

use runner_api::asks::Ask;
use runner_api::verdict::VerdictState;
use runner_api::AuthKind;

use crate::daemon::Status;
use crate::runlog;
use crate::runs::{ago_words, repo_names, time_words, tokens_words, Group, Row, Said, Task};
use crate::style::{cut, width, wrap, Line, Paint, Tone};

/// The widest a page gets: past this a title and its outcome are too far
/// apart to read as one line.
const WIDEST: usize = 140;
/// From here a run's plan stands beside its log.
const SIDE_BY_SIDE: usize = 104;

const SPIN: [&str; 8] = ["⠋", "⠙", "⠸", "⠴", "⠦", "⠇", "⠏", "⠹"];
const SPIN_ASCII: [&str; 8] = ["|", "/", "-", "\\", "|", "/", "-", "\\"];

/// A key and what it does now.
pub type Hint = (&'static str, &'static str);

/// What the bottom of the screen shows.
#[derive(Debug, Clone, Default)]
pub enum Foot {
    #[default]
    Keys,
    /// The last key's answer.
    Note(Tone, String),
    /// A line being typed: the question, the text, the cursor (characters).
    Input {
        ask: String,
        text: String,
        at: usize,
        hints: Vec<Hint>,
    },
    /// A question answered by one key.
    Confirm { ask: String, hints: Vec<Hint> },
}

/// Everything a page reads.
pub struct Page<'a> {
    pub status: Option<&'a Status>,
    pub rows: &'a [Row],
    pub asks: &'a [Ask],
    pub now: i64,
    /// The picked run's id.
    pub picked: &'a str,
    pub foot: &'a Foot,
    /// Turns the working mark.
    pub tick: usize,
    pub w: usize,
    pub h: usize,
    pub p: Paint,
}

/// A line of a run's log, from this machine or from CoderHelm.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Entry {
    pub at: String,
    pub kind: String,
    pub text: String,
}

fn spin(tick: usize, p: &Paint) -> &'static str {
    p.sym(SPIN[tick % SPIN.len()], SPIN_ASCII[tick % SPIN.len()])
}

fn rule(w: usize, p: &Paint) -> Line {
    Line::new().dim(p.sym("─", "-").repeat(w))
}

/// Where rows end: the terminal, one column free on each side.
fn inner(w: usize) -> usize {
    w.saturating_sub(1).clamp(1, WIDEST)
}

fn clock(secs: u64) -> String {
    match secs {
        s if s < 60 => format!("{s}s"),
        s if s < 3600 => format!("{}m {:02}s", s / 60, s % 60),
        s => format!("{}h {:02}m", s / 3600, (s % 3600) / 60),
    }
}

// ── The header ─────────────────────────────────────────────────────────

/// The machine's state: its mark and word.
pub fn machine_state(status: Option<&Status>, now: i64) -> (Tone, &'static str, VerdictState) {
    let v = crate::follow::machine_verdict(status, now);
    let (tone, word) = match v.state {
        VerdictState::Ready | VerdictState::CouldntCheck => (Tone::Good, "Ready"),
        VerdictState::Paused => (Tone::Need, "Paused"),
        VerdictState::Offline => (Tone::Bad, "Not connected"),
        VerdictState::NotReady => (Tone::Bad, "Not ready"),
        VerdictState::Off => (Tone::Dim, "Off"),
    };
    (tone, word, v.state)
}

fn slots(status: Option<&Status>, busy: usize) -> (String, String) {
    let n = status.map_or(0, |s| s.slots) as usize;
    match (busy, n) {
        (0, 0) => (String::new(), String::new()),
        (b, 0) => (format!("{b} running"), format!("{b} running")),
        (0, 1) => ("1 slot free".into(), "1 free".into()),
        (0, n) => (format!("{n} slots free"), format!("{n} free")),
        (b, n) => {
            let n = n.max(b);
            (
                format!("{b} of {n} slot{} in use", if n == 1 { "" } else { "s" }),
                format!("{b} of {n}"),
            )
        }
    }
}

fn header(g: &Page) -> Vec<Line> {
    let (w, p) = (inner(g.w), &g.p);
    let (tone, word, state) = machine_state(g.status, g.now);
    let busy = g.rows.iter().filter(|r| r.since > 0).count();
    let (long, short) = slots(g.status, busy);
    let left = Line::new()
        .bold(" CoderHelm")
        .text("  ")
        .tone(tone, p.sym("● ", "* "))
        .text(word);
    let machine = g.status.map(|s| s.machine.as_str()).unwrap_or_default();
    let team = g.status.map(|s| s.team.as_str()).unwrap_or_default();
    // The most that fits, from everything to the state alone.
    let mut top = left.clone();
    for (names, right) in [
        (vec![machine, team], &long),
        (vec![machine], &long),
        (vec![machine], &short),
        (vec![], &long),
        (vec![], &short),
    ] {
        let names: Vec<&str> = names.into_iter().filter(|n| !n.is_empty()).collect();
        let l = left.clone().dim(if names.is_empty() {
            String::new()
        } else {
            format!("  {}", names.join(p.dot()))
        });
        if l.width() + 2 + width(right) <= w {
            top = l.right(Line::new().dim(right), w);
            break;
        }
    }
    let mut out = vec![top, rule(w, p)];
    // Anything but ready says why and the one step that fixes it.
    if state != VerdictState::Ready {
        let v = crate::follow::machine_verdict(g.status, g.now);
        for l in wrap(&v.headline, w.saturating_sub(2)) {
            out.push(Line::new().text(" ").tone(tone, l));
        }
        let run = if v.fix_command.is_empty() {
            Line::new()
        } else {
            Line::new().dim(" Run ").bold(&v.fix_command)
        };
        let fix = wrap(&v.fix, w.saturating_sub(2));
        match fix.as_slice() {
            // The step and its command on one line when they fit.
            [one] if width(one) + 1 + run.width() <= w => {
                out.push(Line::new().text(" ").text(one).join(run));
            }
            _ => {
                out.extend(fix.iter().map(|l| Line::new().text(" ").text(l)));
                if !run.is_empty() {
                    out.push(run);
                }
            }
        }
        out.push(rule(w, p));
    }
    out
}

// ── The keys ───────────────────────────────────────────────────────────

/// What a run does from the interrupt to the end of its turn.
pub const INTERRUPTING: &str = "interrupting";

/// The keys that do something for the picked run now, most used first.
pub fn keys_for(r: Option<&Row>, asks: &[Ask]) -> Vec<Hint> {
    let mut v: Vec<Hint> = Vec::new();
    let Some(r) = r else {
        return v;
    };
    match (r.group, r.state.as_str()) {
        (Group::NeedsYou, "awaiting_start") => {
            v.extend([("y", "start it"), ("enter", "look inside")]);
            v.extend([("m", "move"), ("x", "cancel"), ("o", "open")]);
        }
        (Group::NeedsYou, "asking") => {
            if let Some(a) = ask_of(r, asks) {
                v.push(("y", "allow once"));
                if a.can_always {
                    v.push(("w", "always allow"));
                }
                v.push(("n", "deny"));
            }
            v.extend([("enter", "look inside"), ("s", "say")]);
            v.extend([("t", "take over"), ("x", "cancel"), ("o", "open")]);
        }
        (Group::NeedsYou, "interrupted") => {
            v.extend([("s", "tell it something"), ("c", "go on")]);
            v.extend([("enter", "look inside"), ("d", "changes")]);
            v.extend([("t", "take over"), ("x", "cancel"), ("o", "open")]);
        }
        (Group::NeedsYou, _) => {
            v.extend([("s", "answer"), ("enter", "look inside"), ("o", "open")]);
        }
        (Group::Working, _) => {
            v.extend([("enter", "look inside"), ("s", "say")]);
            if r.since > 0 {
                if r.state == "running" && r.action != INTERRUPTING {
                    v.push(("i", "interrupt"));
                }
                v.push(("t", "take over"));
                v.push(("d", "changes"));
            }
            v.push(("x", "cancel"));
            if r.can_move {
                v.push(("m", "move"));
            }
            v.push(("o", "open"));
        }
        (Group::Recent, _) => {
            v.extend([("enter", "look inside"), ("s", "say"), ("o", "open")]);
            if !r.pr_url.is_empty() {
                v.push(("p", "pull request"));
            }
            if r.can_retry {
                v.push(("r", "try again"));
            }
            if r.status == "running" {
                v.push(("x", "cancel"));
            }
        }
    }
    if r.logged && r.state != "awaiting_start" {
        v.push(("l", "whole log"));
    }
    v.push(("L", "copy link"));
    v
}

/// The ask a run waits on.
pub fn ask_of<'a>(r: &Row, asks: &'a [Ask]) -> Option<&'a Ask> {
    asks.iter().find(|a| a.run_id == r.run_id && !a.learned)
}

/// An ask in one line, with the time left before it denies itself.
fn ask_words(a: &Ask, now: i64, p: &Paint) -> String {
    let left = chrono::DateTime::parse_from_rfc3339(&a.deadline)
        .ok()
        .map(|d| d.timestamp() - now)
        .filter(|s| *s > 0);
    match left {
        Some(s) => format!(
            "{}{}no by itself in {}m",
            a.line(),
            p.dot(),
            (s as u64).div_ceil(60)
        ),
        None => a.line(),
    }
}

/// Hints in one line, the first ones that fit and always the `last` ones.
fn hints(first: &[Hint], last: &[Hint], w: usize) -> Line {
    let one = |l: Line, h: &Hint| {
        let l = if l.is_empty() {
            Line::new().text(" ")
        } else {
            l.text("   ")
        };
        l.bold(h.0).dim(format!(" {}", h.1))
    };
    let mut keep = first.len();
    loop {
        let l = first[..keep].iter().chain(last).fold(Line::new(), one);
        if l.width() <= w || keep == 0 {
            return l;
        }
        keep -= 1;
    }
}

/// The last lines: a rule, then the keys, a note or a question.
fn footer(g: &Page, keys: &[Hint], last: &[Hint]) -> Vec<Line> {
    let (w, p) = (inner(g.w), &g.p);
    let mut out = vec![rule(w, p)];
    match g.foot {
        Foot::Keys => out.push(hints(keys, last, w)),
        Foot::Note(tone, t) => {
            // A note takes the keys' place for a moment; a long one wraps.
            for l in wrap(t, w.saturating_sub(2)).into_iter().take(3) {
                out.push(Line::new().text(" ").tone(*tone, l));
            }
        }
        Foot::Confirm { ask, hints: h } => {
            for l in wrap(ask, w.saturating_sub(2)).into_iter().take(3) {
                out.push(Line::new().text(" ").tone(Tone::Need, l));
            }
            out.push(hints(h, &[], w));
        }
        Foot::Input {
            ask,
            text,
            at,
            hints: h,
        } => {
            let lead = Line::new()
                .text(" ")
                .bold(cut(ask, w / 2, p))
                .tone(Tone::Run, p.sym(" › ", " > "));
            let room = w.saturating_sub(lead.width() + 1).max(4);
            // The part of the text around the cursor.
            let chars: Vec<char> = text.chars().collect();
            let at = (*at).min(chars.len());
            let mut from = at;
            let mut used = 1;
            while from > 0 {
                let c = width(&chars[from - 1].to_string());
                if used + c > room {
                    break;
                }
                used += c;
                from -= 1;
            }
            let mut to = at;
            while to < chars.len() {
                let c = width(&chars[to].to_string());
                if used + c > room + 1 {
                    break;
                }
                used += c;
                to += 1;
            }
            let s = |a: usize, b: usize| chars[a..b].iter().collect::<String>();
            let on = if at < to { s(at, at + 1) } else { " ".into() };
            out.push(lead.text(s(from, at)).cursor(&on).text(if at < to {
                s(at + 1, to)
            } else {
                String::new()
            }));
            out.push(hints(h, &[], w));
        }
    }
    out
}

/// Header, as much of `body` as fits with `see` (a range of its lines) on
/// the screen, and the footer at the bottom.
fn assemble(
    g: &Page,
    head: Vec<Line>,
    body: Vec<Line>,
    see: (usize, usize),
    foot: Vec<Line>,
) -> Vec<Line> {
    let room = g.h.saturating_sub(head.len() + foot.len());
    let mut from = 0;
    if body.len() > room {
        let (a, b) = see;
        if b > room {
            from = b - room;
        }
        from = from.min(a).min(body.len() - room);
    }
    let more_above = from > 0;
    let more_below = body.len() > from + room;
    let mut shown: Vec<Line> = body.into_iter().skip(from).take(room).collect();
    let mark = |t: &str| Line::new().dim(format!(" {} {t}", g.p.sym("…", "...")));
    if room > 4 {
        if more_above && a_free(see, from) {
            shown[0] = mark("more above");
        }
        if more_below && b_free(see, from + room) {
            let last = shown.len() - 1;
            shown[last] = mark("more below");
        }
    }
    shown.resize(room, Line::new());
    let mut out = head;
    out.extend(shown);
    out.extend(foot);
    let over = out.len().saturating_sub(g.h);
    out.drain(..over);
    out.into_iter()
        .map(|l| l.fit(g.w.saturating_sub(1).max(1), &g.p))
        .collect()
}

fn a_free(see: (usize, usize), from: usize) -> bool {
    see.0 > from
}
fn b_free(see: (usize, usize), end: usize) -> bool {
    see.1 < end
}

// ── The list ───────────────────────────────────────────────────────────

fn mark(on: bool, p: &Paint) -> Line {
    if on {
        Line::new().strong(Tone::Run, p.sym("▎", ">"))
    } else {
        Line::new().text(" ")
    }
}

/// A run's ticket and title, the ticket opening its page.
fn name(r: &Row, tw: usize, room: usize, on: bool, p: &Paint) -> Line {
    let l = Line::new().bold(cut(&r.ticket, tw, p)).link(&r.link).to(tw);
    let t = cut(
        &crate::style::clean(&r.title),
        room.saturating_sub(tw + 2),
        p,
    );
    if t.is_empty() {
        l
    } else if on {
        l.text("  ").bold(t)
    } else {
        l.text("  ").text(t)
    }
}

/// A bar of `w` columns with `done` of `total` filled.
fn bar(done: u32, total: u32, w: usize, p: &Paint) -> Line {
    let full = (done as usize * w)
        .checked_div(total as usize)
        .unwrap_or(0)
        .min(w);
    Line::new()
        .tone(Tone::Run, p.sym("━", "#").repeat(full))
        .dim(p.sym("─", "-").repeat(w - full))
}

/// The task it works on, else the first one still to do.
fn task_now(r: &Row) -> Option<&Task> {
    r.plan
        .iter()
        .find(|t| !t.done && t.id == r.task)
        .or_else(|| r.plan.iter().find(|t| !t.done))
}

fn lower_first(s: &str) -> String {
    let mut c = s.chars();
    match c.next() {
        // "CoderHelm", "CI": a name keeps its capital.
        Some(a) if !s.chars().nth(1).is_some_and(char::is_uppercase) => {
            a.to_lowercase().chain(c).collect()
        }
        _ => s.to_string(),
    }
}

fn working(r: &Row, on: bool, tw: usize, repo: &str, g: &Page) -> Vec<Line> {
    let (w, p) = (inner(g.w), &g.p);
    let secs = if r.seconds > 0 {
        clock(r.seconds)
    } else {
        String::new()
    };
    let mut out = vec![mark(on, p)
        .join(name(r, tw, w.saturating_sub(width(&secs) + 3), on, p))
        .right(Line::new().text(&secs), w)];
    let tokens = tokens_words(r.tokens);
    let mut facts = vec![repo.to_string()];
    if r.place != "here" {
        facts.insert(0, crate::runs::place_words(&r.place));
    }
    if !tokens.is_empty() {
        facts.push(tokens);
    }
    let facts = Line::new().dim(facts.join(p.dot()));
    let facts = if w >= 60 { facts } else { Line::new() };
    let lead = mark(on, p)
        .tone(
            Tone::Run,
            // It turns for work on this machine; elsewhere it only stands.
            if r.since > 0 {
                spin(g.tick, p)
            } else {
                p.sym("●", "*")
            },
        )
        .text(" ")
        .tone(r.said.tone, &r.said.words);
    let room = w.saturating_sub(lead.width() + facts.width() + 5);
    let act = lower_first(&r.action);
    let lead = if act.is_empty() || room < 8 {
        lead
    } else {
        lead.dim(p.dot()).dim(cut(&act, room, p))
    };
    out.push(lead.right(facts, w));
    if r.tasks_total > 0 {
        let done = r.tasks_done.min(r.tasks_total);
        let bw = (w / 5).clamp(10, 24);
        let l = mark(on, p)
            .join(bar(done, r.tasks_total, bw, p))
            .text(format!("  {done} of {}", r.tasks_total))
            .dim(" tasks");
        let l = match task_now(r) {
            Some(t) if w > l.width() + 14 => {
                let room = w - l.width() - 2;
                l.text("  ").text(cut(&t.title, room, p))
            }
            _ => l,
        };
        out.push(l);
    }
    out
}

fn waiting(r: &Row, on: bool, tw: usize, g: &Page) -> Vec<Line> {
    let (w, p) = (inner(g.w), &g.p);
    let since = ago_words(r.at, g.now);
    let mut out = vec![mark(on, p)
        .join(name(r, tw, w.saturating_sub(width(&since) + 3), on, p))
        .right(Line::new().dim(&since), w)];
    let words = match ask_of(r, g.asks) {
        Some(a) => ask_words(a, g.now, p),
        None => r.said.words.clone(),
    };
    let keys: Vec<Hint> = keys_for(Some(r), g.asks)
        .into_iter()
        .take_while(|(k, _)| matches!(*k, "y" | "w" | "n" | "s" | "c"))
        .collect();
    let keys = hints(&keys, &[], w / 2);
    let lead = || mark(on, p).tone(Tone::Need, "? ");
    let room = w.saturating_sub(lead().width());
    // One line with its keys when it fits; else its words, then its keys.
    if width(&words) + keys.width() + 3 <= room {
        out.push(lead().tone(Tone::Need, words).right(keys, w));
        return out;
    }
    for (i, l) in wrap(&words, room).into_iter().take(3).enumerate() {
        let lead = if i == 0 {
            lead()
        } else {
            mark(on, p).text("  ")
        };
        out.push(lead.tone(Tone::Need, l));
    }
    out.push(mark(on, p).text(" ").join(keys));
    out
}

fn sign(s: &Said, r: &Row, p: &Paint) -> Line {
    let (tone, m) = match s.tone {
        Tone::Good => (Tone::Good, p.sym("✓", "+")),
        Tone::Bad => (Tone::Bad, p.sym("✗", "x")),
        Tone::Need => (Tone::Need, "?"),
        Tone::Run if r.group == Group::Working => (Tone::Run, p.sym("●", "*")),
        Tone::Run => (Tone::Run, p.sym("○", "o")),
        Tone::Text | Tone::Dim => (Tone::Dim, p.sym("–", "-")),
    };
    Line::new().tone(tone, m)
}

/// The columns of the runs that ended (or went on elsewhere).
struct Columns {
    ticket: usize,
    title: usize,
    outcome: usize,
    /// The long words, or the short ones.
    long: bool,
    ago: bool,
    time: bool,
    tokens: bool,
    repo: usize,
    /// Where it ran, once one of them ran elsewhere.
    place: usize,
}

/// The place as a column says it.
fn place_short(place: &str) -> &str {
    match place {
        "" | "here" => "here",
        p => p,
    }
}

fn columns(rows: &[&Row], tw: usize, w: usize, now: i64, name: &dyn Fn(&str) -> String) -> Columns {
    let most = |f: &dyn Fn(&Row) -> usize| rows.iter().map(|r| f(r)).max().unwrap_or(0);
    let long = w >= 98;
    let outcome = most(&|r| width(if long { &r.said.words } else { &r.said.short }));
    let mut c = Columns {
        ticket: tw,
        title: 0,
        outcome: 0,
        long,
        ago: w >= 50 && rows.iter().any(|r| !ago_words(r.at, now).is_empty()),
        time: w >= 118 && rows.iter().any(|r| r.seconds > 0),
        tokens: w >= 74 && rows.iter().any(|r| r.tokens > 0),
        repo: 0,
        place: if w >= 86 && rows.iter().any(|r| r.place != "here") {
            most(&|r| width(place_short(&r.place))).min(16)
        } else {
            0
        },
    };
    let repos = most(&|r| width(&name(&r.repo)));
    let many = rows
        .iter()
        .any(|r| !r.repo.eq_ignore_ascii_case(&rows[0].repo));
    if many && w >= 124 {
        c.repo = repos.min(22);
    }
    let fixed = 3
        + tw
        + 2
        + 2
        + if c.ago { 10 } else { 0 }
        + if c.time { 9 } else { 0 }
        + if c.tokens { 13 } else { 0 }
        + if c.repo > 0 { c.repo + 2 } else { 0 }
        + if c.place > 0 { c.place + 2 } else { 0 };
    // The titles get what they need before a long reason does; the run's
    // own page has the reason whole.
    let room = w.saturating_sub(fixed);
    let title = most(&|r| width(&r.title));
    c.outcome = outcome.min(
        room.saturating_sub(title)
            .max(room * 2 / 5)
            .max(14.min(room)),
    );
    c.title = title.min(room - c.outcome);
    c
}

fn pad_left(s: &str, w: usize) -> String {
    format!("{}{s}", " ".repeat(w.saturating_sub(width(s))))
}

fn ended(
    r: &Row,
    on: bool,
    c: &Columns,
    now: i64,
    name: &dyn Fn(&str) -> String,
    p: &Paint,
) -> Line {
    let title = cut(&crate::style::clean(&r.title), c.title, p);
    let mut l = mark(on, p)
        .join(sign(&r.said, r, p))
        .text(" ")
        .bold(cut(&r.ticket, c.ticket, p))
        .link(&r.link)
        .to(3 + c.ticket + 2);
    l = if on { l.bold(title) } else { l.text(title) };
    let mut at = 3 + c.ticket + 2 + c.title + 2;
    if c.repo > 0 {
        l = l.to(at).dim(cut(&name(&r.repo), c.repo, p));
        at += c.repo + 2;
    }
    let words = if c.long { &r.said.words } else { &r.said.short };
    let tone = match r.said.tone {
        Tone::Bad => Tone::Bad,
        Tone::Need => Tone::Need,
        Tone::Dim => Tone::Dim,
        _ => Tone::Text,
    };
    l = l.to(at).tone(tone, cut(words, c.outcome, p));
    if !r.pr_url.is_empty() && r.said.words.starts_with("pull request") {
        l = l.link(&r.pr_url);
    }
    at += c.outcome;
    if c.place > 0 {
        l = l.to(at + 2).dim(cut(place_short(&r.place), c.place, p));
        at += 2 + c.place;
    }
    for (show, text, w) in [
        (
            c.ago,
            // How long it works so far, or when it ended.
            if r.group == Group::Working {
                time_words(r.seconds)
            } else {
                ago_words(r.at, now)
            },
            8,
        ),
        (c.time, time_words(r.seconds), 7),
        (c.tokens, tokens_words(r.tokens), 11),
    ] {
        if show {
            l = l.to(at + 2).dim(pad_left(&text, w));
            at += 2 + w;
        }
    }
    l
}

fn ticket_width(rows: &[Row]) -> usize {
    rows.iter()
        .map(|r| width(&r.ticket))
        .max()
        .unwrap_or(0)
        .clamp(4, 14)
}

/// The runs, grouped, and where each one's lines are.
fn list_body(g: &Page) -> (Vec<Line>, Vec<(usize, usize)>) {
    let (w, p) = (inner(g.w), &g.p);
    let mut out: Vec<Line> = Vec::new();
    let mut at: Vec<(usize, usize)> = Vec::new();
    if g.rows.is_empty() {
        out.push(Line::new());
        for l in wrap(
            "No tickets have run here yet. Assign one to yourself with the coderhelm label, and it shows up here as soon as it starts.",
            w.saturating_sub(2).min(76),
        ) {
            out.push(Line::new().text(" ").text(l));
        }
        return (out, at);
    }
    let tw = ticket_width(g.rows);
    let names = repo_names(g.rows);
    let of = |k: Group| g.rows.iter().filter(move |r| r.group == k);
    if of(Group::Working).next().is_none() && of(Group::NeedsYou).next().is_none() {
        out.push(Line::new());
        for l in wrap(
            "Nothing is running. The next ticket shows up here as soon as it starts.",
            w.saturating_sub(2),
        ) {
            out.push(Line::new().text(" ").text(l));
        }
    }
    let recent: Vec<&Row> = of(Group::Recent).collect();
    let cols = (!recent.is_empty()).then(|| columns(&recent, tw, w, g.now, &names));
    for (group, title, tone) in [
        (Group::NeedsYou, "Needs you", Tone::Need),
        (Group::Working, "Running", Tone::Run),
        (Group::Recent, "Recent", Tone::Text),
    ] {
        let mut first = true;
        for r in of(group) {
            if first {
                out.push(Line::new());
                let head = Line::new().text(" ").bold(title);
                out.push(if group == Group::Recent {
                    head
                } else {
                    head.tone(tone, format!("  {}", of(group).count()))
                });
            } else if group != Group::Recent {
                out.push(Line::new());
            }
            first = false;
            let on = r.run_id == g.picked;
            let from = out.len();
            match (&group, &cols) {
                (Group::Working, _) => out.extend(working(r, on, tw, &names(&r.repo), g)),
                (Group::NeedsYou, _) => out.extend(waiting(r, on, tw, g)),
                (Group::Recent, Some(c)) => out.push(ended(r, on, c, g.now, &names, p)),
                (Group::Recent, None) => {}
            }
            at.push((from, out.len()));
        }
    }
    (out, at)
}

const LIST_LAST: [Hint; 2] = [("?", "help"), ("q", "quit")];

/// `coderhelm watch`: the machine, its runs and the keys that work now.
pub fn list_page(g: &Page) -> Vec<Line> {
    let picked = g.rows.iter().position(|r| r.run_id == g.picked);
    let (body, at) = list_body(g);
    let keys = keys_for(picked.map(|i| &g.rows[i]), g.asks);
    let (head, foot) = (header(g), footer(g, &keys, &LIST_LAST));
    // The first run shows with its heading above it, when both fit.
    let first = at.first().copied().unwrap_or((0, 0));
    let see = match picked {
        Some(0) | None if first.1 + head.len() + foot.len() <= g.h => (0, first.1),
        i => at.get(i.unwrap_or(0)).copied().unwrap_or((0, 0)),
    };
    assemble(g, head, body, see, foot)
}

// ── One run ────────────────────────────────────────────────────────────

/// Whose tokens a run here uses.
pub fn whose(auth: AuthKind) -> &'static str {
    match auth {
        AuthKind::ApiKey => "on your API key",
        AuthKind::CloudProvider => "on your cloud provider",
        _ => "on your Claude plan",
    }
}

fn plan_lines(r: &Row, w: usize, most: usize, p: &Paint) -> Vec<Line> {
    if r.plan.is_empty() {
        return Vec::new();
    }
    let done = r.plan.iter().filter(|t| t.done).count();
    let mut out = vec![Line::new()
        .bold(" Plan")
        .dim(format!("  {done} of {} done", r.plan.len()))];
    let now = if r.since > 0 {
        task_now(r).map(|t| t.id.clone())
    } else {
        None
    };
    let room = most.saturating_sub(1).max(1);
    // A long plan shows the part around the task it works on.
    let here = now
        .as_ref()
        .and_then(|id| r.plan.iter().position(|t| t.id == *id))
        .unwrap_or(done.min(r.plan.len() - 1));
    let from = if r.plan.len() > room {
        here.saturating_sub(room / 2).min(r.plan.len() - room)
    } else {
        0
    };
    for t in r.plan.iter().skip(from).take(room) {
        let title = cut(&crate::style::clean(&t.title), w.saturating_sub(4), p);
        let l = Line::new().text(" ");
        out.push(if t.done {
            l.tone(Tone::Good, p.sym("✓ ", "+ ")).dim(title)
        } else if now.as_deref() == Some(t.id.as_str()) {
            l.strong(Tone::Run, p.sym("● ", "* ")).bold(title)
        } else {
            l.dim(p.sym("○ ", "o ")).text(title)
        });
    }
    out
}

/// A log line's words for a person: the mark beside it says whether it
/// passed, and a plan task is named by its title.
fn plainly(text: &str, plan: &[Task]) -> String {
    let t = text
        .replace(" (exit 0)", "")
        .replace(" (failed)", "")
        .replace(", 0 skipped", "");
    let Some((id, rest)) = t.strip_prefix("Plan task ").and_then(|r| r.split_once(' ')) else {
        return t;
    };
    match plan.iter().find(|p| p.id == id) {
        Some(p) if !rest.contains(':') => format!("Task {id} {rest}: {}", p.title),
        _ => format!("Task {id} {rest}"),
    }
}

/// How a log line reads: its mark, tone and words.
fn log_words(
    kind: &str,
    text: &str,
    plan: &[Task],
    p: &Paint,
) -> (Tone, &'static str, Tone, String) {
    let good = p.sym("✓", "+");
    let bad = p.sym("✗", "x");
    let dot = p.sym("·", "-");
    let t = plainly(text, plan);
    match kind {
        "said" => (Tone::Run, p.sym("›", ">"), Tone::Text, t),
        "answer" => (
            Tone::Run,
            p.sym("‹", "<"),
            Tone::Text,
            format!("CoderHelm: {t}"),
        ),
        "reply" => (
            Tone::Run,
            p.sym("‹", "<"),
            Tone::Text,
            format!("Claude: {t}"),
        ),
        "ask" => (Tone::Need, "?", Tone::Need, t),
        "start" => (Tone::Run, p.sym("●", "*"), Tone::Text, t),
        "end" if t.contains("failed") || t.contains("couldn't") => (Tone::Bad, bad, Tone::Bad, t),
        "end" => (Tone::Good, good, Tone::Text, t),
        "tool" => (Tone::Dim, dot, Tone::Dim, t),
        _ if text.contains("(exit 0)")
            || text.starts_with("Plan task") && text.contains(" done") =>
        {
            (Tone::Good, good, Tone::Text, t)
        }
        _ if text.contains("(failed)")
            || t.ends_with(" failed")
            || t.starts_with("Not allowed")
            || t.starts_with("Not uploaded") =>
        {
            (Tone::Bad, bad, Tone::Text, t)
        }
        _ => (Tone::Dim, dot, Tone::Text, t),
    }
}

fn hms(at: &str) -> String {
    chrono::DateTime::parse_from_rfc3339(at)
        .map(|t| {
            t.with_timezone(&chrono::Local)
                .format("%H:%M:%S")
                .to_string()
        })
        .unwrap_or_else(|_| " ".repeat(8))
}

fn entry_lines(e: &Entry, plan: &[Task], w: usize, p: &Paint) -> Vec<Line> {
    let (mt, m, tt, words) = log_words(&e.kind, &crate::style::clean(&e.text), plan, p);
    let time = if w >= 56 {
        hms(&e.at)
    } else {
        hms(&e.at)[..5].to_string()
    };
    let lead = width(&time) + 5;
    // Not a terminal: one line each, whole.
    let parts = if w == usize::MAX {
        vec![words]
    } else {
        wrap(&words, w.saturating_sub(lead).max(12))
    };
    parts
        .into_iter()
        .enumerate()
        .map(|(i, t)| {
            let l = if i == 0 {
                Line::new().text(" ").dim(&time).text(" ").tone(mt, m)
            } else {
                Line::new().to(lead - 2)
            };
            l.to(lead - 1).tone(tt, t)
        })
        .collect()
}

/// One line of a run's log, as `coderhelm logs` prints it.
pub fn log_line(l: &runlog::Line, plan: &[Task], w: usize, p: &Paint) -> Vec<Line> {
    entry_lines(
        &Entry {
            at: l.at.clone(),
            kind: l.kind.clone(),
            text: l.text.clone(),
        },
        plan,
        w,
        p,
    )
}

/// What `coderhelm logs` says first: the run, how it goes, its page.
pub fn log_head(r: &Row, w: usize, now: i64, p: &Paint) -> Vec<Line> {
    let w = w.min(WIDEST);
    let mut out = vec![Line::new()
        .text(" ")
        .bold(&r.ticket)
        .link(&r.link)
        .text("  ")
        .text(cut(
            &crate::style::clean(&r.title),
            w.saturating_sub(width(&r.ticket) + 4),
            p,
        ))];
    let mut facts = vec![format!("round {}", r.round), r.repo.clone()];
    if r.since == 0 {
        facts.push(ago_words(r.at, now));
    }
    facts.push(time_words(r.seconds));
    facts.push(tokens_words(r.tokens));
    facts.retain(|f| !f.is_empty());
    out.push(
        Line::new()
            .text(" ")
            .join(sign(&r.said, r, p))
            .text(" ")
            .tone(r.said.tone, &r.said.words)
            .dim(p.dot())
            .dim(facts.join(p.dot()))
            .fit(w, p),
    );
    if !p.links {
        out.push(Line::new().text(" ").dim(&r.link));
    }
    out.push(Line::new());
    out
}

/// The log's lines on a run's page, and how far it can scroll.
pub struct Log<'a> {
    pub entries: &'a [Entry],
    /// Lines up from the newest; 0 follows.
    pub up: usize,
}

const RUN_LAST: [Hint; 2] = [("esc", "back"), ("?", "help")];

/// One run: what it does, its plan and its log. Answers the page and the
/// most `up` can be.
pub fn run_page(g: &Page, r: &Row, log: &Log) -> (Vec<Line>, usize) {
    let (w, p) = (inner(g.w), &g.p);
    let secs = if r.since > 0 {
        clock(r.seconds)
    } else {
        time_words(r.seconds)
    };
    let mut head = vec![Line::new()
        .text(" ")
        .bold(&r.ticket)
        .link(&r.link)
        .text("  ")
        .text(cut(
            &crate::style::clean(&r.title),
            w.saturating_sub(width(&r.ticket) + width(&secs) + 6),
            p,
        ))
        .right(Line::new().text(if r.seconds > 0 { &secs } else { "" }), w)];
    let ask = ask_of(r, g.asks).map(|a| ask_words(a, g.now, p));
    let m = if r.since > 0 && r.group == Group::Working {
        Line::new().tone(Tone::Run, spin(g.tick, p))
    } else {
        sign(&r.said, r, p)
    };
    let words = ask.as_ref().unwrap_or(&r.said.words);
    let act = if ask.is_none() && r.group == Group::Working && !r.action.is_empty() {
        format!("{}{}", p.dot(), lower_first(&r.action))
    } else {
        String::new()
    };
    let room = w.saturating_sub(3);
    if width(words) + width(&act) <= room {
        head.push(
            Line::new()
                .text(" ")
                .join(m)
                .text(" ")
                .tone(r.said.tone, words)
                .dim(act),
        );
    } else {
        for (i, l) in wrap(words, room).into_iter().take(4).enumerate() {
            let lead = if i == 0 {
                Line::new().text(" ").join(m.clone()).text(" ")
            } else {
                Line::new().text("   ")
            };
            head.push(lead.tone(r.said.tone, l));
        }
        if !act.is_empty() {
            head.push(Line::new().text("   ").dim(lower_first(&r.action)));
        }
    }
    let tokens = match tokens_words(r.tokens) {
        t if t.is_empty() => t,
        t => format!(
            "{t} {}",
            whose(g.status.map(|s| s.auth).unwrap_or_default())
        ),
    };
    let mut facts: Vec<String> = Vec::new();
    if r.place != "here" {
        facts.push(crate::runs::place_words(&r.place));
    }
    if r.round > 0 {
        facts.push(format!("round {}", r.round));
    }
    facts.extend([r.repo.clone(), tokens]);
    if r.since == 0 && r.group != Group::Working {
        facts.push(ago_words(r.at, g.now));
    }
    facts.retain(|f| !f.is_empty());
    for l in wrap(&facts.join(p.dot()), room) {
        head.push(Line::new().text("   ").dim(l));
    }
    // Where links don't open from the terminal, the address to copy.
    if !p.links && width(&r.link) + 3 <= w {
        head.push(Line::new().text("   ").dim(&r.link));
    }
    head.push(rule(w, p));

    let keys: Vec<Hint> = keys_for(Some(r), g.asks)
        .into_iter()
        .filter(|(k, _)| *k != "enter")
        .collect();
    let foot = footer(g, &keys, &RUN_LAST);
    let room = g.h.saturating_sub(head.len() + foot.len());
    let side = w >= SIDE_BY_SIDE && !r.plan.is_empty();
    let left = if side { (w * 2 / 5).min(50) } else { w };
    let plan = plan_lines(
        r,
        left,
        if side {
            room
        } else {
            (r.plan.len() + 1).min((room / 2).max(3))
        },
        p,
    );
    let lw = if side { w - left - 2 } else { w };
    let lh = if side || plan.is_empty() {
        room
    } else {
        room.saturating_sub(plan.len() + 1)
    };
    let mut lines: Vec<Line> = log
        .entries
        .iter()
        .flat_map(|e| entry_lines(e, &r.plan, lw, p))
        .collect();
    let lh = lh.saturating_sub(1).max(1);
    let most = lines.len().saturating_sub(lh);
    let up = log.up.min(most);
    let title = Line::new().bold(" Log").dim(if up > 0 {
        format!("  {up} newer below, end follows again")
    } else if r.since > 0 {
        "  live".into()
    } else {
        String::new()
    });
    if lines.is_empty() {
        lines.push(Line::new().dim(if r.state == "awaiting_start" {
            " It hasn't started."
        } else if r.since > 0 {
            " Nothing yet. Each step shows here as it happens."
        } else {
            " No log is kept here for this run. Open its page to read it."
        }));
    }
    let end = lines.len() - up.min(lines.len() - 1);
    let mut logs = vec![title];
    logs.extend(lines[end.saturating_sub(lh)..end].iter().cloned());
    let body: Vec<Line> = if side {
        (0..room)
            .map(|i| {
                plan.get(i)
                    .cloned()
                    .unwrap_or_default()
                    .to(left)
                    .dim(p.sym("│", "|"))
                    .join(logs.get(i).cloned().unwrap_or_default())
            })
            .collect()
    } else {
        let gap = if plan.is_empty() {
            None
        } else {
            Some(rule(w, p))
        };
        plan.into_iter().chain(gap).chain(logs).collect()
    };
    let n = body.len();
    (assemble(g, head, body, (0, n.min(1)), foot), most)
}

// ── Help ───────────────────────────────────────────────────────────────

/// Every key, by what it is for.
pub const HELP: [(&str, &[Hint]); 3] = [
    (
        "Move",
        &[
            ("up, down", "pick a run (j and k too)"),
            ("enter", "look inside: its plan and its live log"),
            ("page up, page down", "scroll the log"),
            ("+", "start a ticket on this machine"),
            ("esc", "back to the list"),
            ("q", "leave; your runs go on"),
        ],
    ),
    (
        "The picked run",
        &[
            ("s", "say something to it; it reads it at its next step"),
            (
                "ctrl-s",
                "while you write: it reads it now, not after this step",
            ),
            ("i", "interrupt it: it stops where it is and waits for you"),
            ("c", "after an interrupt: go on without a message"),
            ("t", "take it over: its copy opens here for you"),
            ("x", "cancel it; it asks first and says what that does"),
            ("r", "try a run again that failed or was cancelled"),
            ("d", "what it changed so far"),
            ("m", "move it before its coding starts"),
            ("o", "open its page in the browser"),
            ("l", "its whole log, to search and copy"),
            ("L", "copy the link to its page"),
            ("p", "open its pull request"),
        ],
    ),
    (
        "When one needs you",
        &[
            ("y", "start the ticket, or allow what Claude asks once"),
            ("w", "always allow it in this repository"),
            ("n", "deny it"),
        ],
    ),
];

/// Every key, from line `at` on. `at` stops where the last line shows.
pub fn help_page(g: &Page, at: &mut usize) -> Vec<Line> {
    let w = inner(g.w);
    let kw = 20.min(w / 3);
    let mut body = Vec::new();
    for (title, keys) in HELP {
        body.push(Line::new());
        body.push(Line::new().text(" ").bold(title));
        for (k, what) in keys {
            let ks = wrap(k, kw.saturating_sub(1));
            let ws = wrap(what, w.saturating_sub(kw + 2));
            for i in 0..ks.len().max(ws.len()) {
                body.push(
                    Line::new()
                        .text(" ")
                        .tone(Tone::Run, ks.get(i).map_or("", String::as_str))
                        .to(kw + 1)
                        .text(ws.get(i).map_or("", String::as_str)),
                );
            }
        }
    }
    let mut foot = footer(g, &[("any key", "back")], &[]);
    let head = vec![Line::new().bold(" CoderHelm").dim("  keys"), rule(w, &g.p)];
    // On a short terminal the keys come without the empty lines.
    if body.len() + head.len() + foot.len() > g.h {
        body.retain(|l| !l.is_empty());
    }
    let most = (body.len() + head.len() + foot.len()).saturating_sub(g.h);
    if most > 0 {
        foot = footer(g, &[("up, down", "more"), ("any other key", "back")], &[]);
    }
    *at = (*at).min(most);
    body.drain(..*at);
    assemble(g, head, body, (0, 1), foot)
}

// ── `coderhelm status` ─────────────────────────────────────────────────

/// `coderhelm status` on a terminal: `lines` are what it prints to a file
/// (`Label: words`), the first one the machine's state.
pub fn status_page(tone: Tone, lines: &[String], w: usize, p: &Paint) -> Vec<Line> {
    let w = inner(w);
    let label = |l: &str| {
        let (a, b) = l.split_once(": ")?;
        (width(a) <= 14 && a.split(' ').count() <= 2 && !b.is_empty())
            .then(|| (a.to_string(), b.to_string()))
    };
    let lw = lines[1.min(lines.len())..]
        .iter()
        .filter_map(|l| label(l))
        .map(|(a, _)| width(&a))
        .max()
        .unwrap_or(0);
    let mut out = Vec::new();
    for (i, l) in lines.iter().enumerate() {
        if i == 0 {
            for (n, t) in wrap(l, w.saturating_sub(4)).into_iter().enumerate() {
                let lead = if n == 0 { p.sym("● ", "* ") } else { "  " };
                out.push(Line::new().text(" ").tone(tone, lead).bold(t));
            }
            continue;
        }
        let (a, b) = label(l).unwrap_or((String::new(), l.clone()));
        let at = if a.is_empty() { 3 } else { 3 + lw + 2 };
        for (n, t) in wrap(&b, w.saturating_sub(at).max(20))
            .into_iter()
            .enumerate()
        {
            let lead = Line::new().text("   ");
            let lead = if n == 0 { lead.dim(&a) } else { lead };
            out.push(lead.to(at).text(t));
        }
    }
    out
}

// ── `coderhelm runs` ───────────────────────────────────────────────────

/// The team's runs beside this machine's.
pub struct Team<'a> {
    pub runs: &'a [runner_api::steer::RunRow],
    pub server: &'a str,
}

/// This machine's runs, then the team's, each one line.
pub fn runs_page(rows: &[Row], team: Option<&Team>, w: usize, now: i64, p: &Paint) -> Vec<Line> {
    let w = inner(w);
    let theirs: Vec<Row> = team
        .map(|t| {
            t.runs
                .iter()
                .filter(|r| !rows.iter().any(|x| x.run_id == r.run_id))
                .map(|r| crate::runs::elsewhere(r, t.server, now))
                .collect()
        })
        .unwrap_or_default();
    let mut all: Vec<Row> = rows.to_vec();
    all.extend(theirs.iter().cloned());
    if all.is_empty() {
        return vec![Line::new().text(if team.is_some() {
            "No runs on this machine or your team yet."
        } else {
            "No runs on this machine yet."
        })];
    }
    let names = repo_names(&all);
    let tw = ticket_width(&all);
    let mut out = Vec::new();
    let here = if rows.iter().all(|r| r.place == "here") {
        "On this machine"
    } else {
        "Your runs"
    };
    for (title, part) in [(here, rows), ("Your team", theirs.as_slice())] {
        if part.is_empty() {
            continue;
        }
        if !out.is_empty() {
            out.push(Line::new());
        }
        let refs: Vec<&Row> = part.iter().collect();
        let c = columns(&refs, tw, w, now, &names);
        out.push(Line::new().text(" ").bold(title));
        for r in part {
            let l = ended(r, false, &c, now, &names, p);
            // A reader that isn't a terminal gets the address too.
            out.push(if p.attrs {
                l
            } else {
                let link = r.link.clone();
                Line::new().text(l.plain()).text("  ").text(link)
            });
        }
    }
    out.push(Line::new());
    out.push(
        Line::new()
            .dim(" Live, with keys: ")
            .text("coderhelm watch")
            .dim("   One run: ")
            .text("coderhelm attach <ticket>")
            .fit(w, p),
    );
    out
}

/// A run this machine never held, for its page (`coderhelm attach`).
pub fn elsewhere(c: &runner_api::steer::Conversation, server: &str, now: i64) -> Row {
    crate::runs::elsewhere(
        &runner_api::steer::RunRow {
            run_id: c.run_id.clone(),
            status: c.status.clone(),
            ticket: c.ticket.clone(),
            title: c.title.clone(),
            repo: c.repo.clone(),
            pr_url: c.pr_url.clone(),
            step: c.step.clone(),
            mine: true,
            ..Default::default()
        },
        server,
        now,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runs::tests::{answered, at, entry, held, status, NOW, SERVER};
    use crate::runs::{rows, Known};
    use runner_api::run::RoundKind;

    /// Every state this screen has, at one size, as text. The first
    /// argument names the picture.
    fn pages(w: usize, h: usize, p: Paint) -> Vec<(&'static str, Vec<Line>)> {
        let mut plan: Vec<Task> = [
            "Add a saved list to the cart store",
            "Keep saved items after sign in",
            "Add the save and move back buttons",
            "Show saved items under the cart",
            "Say when a saved item is sold out",
            "Cover the list with tests",
            "Describe it in the help page",
        ]
        .iter()
        .enumerate()
        .map(|(i, t)| Task {
            id: (i + 1).to_string(),
            title: t.to_string(),
            done: i < 3,
        })
        .collect();
        let mut works = entry("r1", "FERN-128", "running");
        works.plan = std::mem::take(&mut plan);
        works.task = "4".into();
        works.action = "Editing src/cart/SavedItems.tsx".into();
        works.tokens = 416_200;
        let mut asks = entry("r2", "FERN-131", "asking");
        asks.title = "Load the brand font from our own server".into();
        asks.action = "Claude wants to reach fonts.example.com".into();
        asks.started_at = at(5);
        let mut waits = entry("r3", "FERN-133", "awaiting_start");
        waits.title = "Sort sizes by their real order in the filter".into();
        waits.started_at = at(4);
        let ended = |run: &str, ticket: &str, title: &str, state: &str, mins: i64, tokens| {
            let mut e = entry(run, ticket, state);
            e.title = title.into();
            e.started_at = at(mins + 40);
            e.ended_at = at(mins);
            e.tokens = tokens;
            e
        };
        let mut planned = ended(
            "r5",
            "FERN-126",
            "Keep the gift note when an address changes",
            "done",
            3,
            58_000,
        );
        planned.kind = RoundKind::Plan;
        let mut failed = ended(
            "r8",
            "FERN-117",
            "Load the size chart without moving the page",
            "failed",
            300,
            802_000,
        );
        failed.code = "R-SAME-FAILURE".into();
        let past = vec![
            planned,
            ended(
                "r6",
                "FERN-121",
                "Show the delivery date on the product page",
                "done",
                80,
                1_240_000,
            ),
            ended(
                "r7",
                "FERN-119",
                "Round prices the same way in the cart and at checkout",
                "done",
                170,
                96_000,
            ),
            failed,
            ended(
                "r9",
                "FERN-112",
                "配送日を商品ページに表示する",
                "done",
                1_500,
                377_000,
            ),
        ];
        let mut known = answered(&[
            ("c1", "running", 0),
            ("r5", "running", 0),
            ("r6", "completed", 412),
            ("r7", "no_change", 0),
            ("r9", "merged", 398),
        ]);
        if let Some(c) = known.get_mut("c1") {
            c.mine = true;
            c.ticket = "FERN-130".into();
            c.title = "Say when the shop is closed".into();
            c.repo = "fernway/shop".into();
            c.step = "review".into();
            c.started_at = at(21);
        }
        let st = status(vec![held("r1", "FERN-128"), held("r2", "FERN-131")]);
        let mut all = vec![works, asks, waits];
        all.extend(past.clone());
        let busy = rows(&all, Some(&st), &known, SERVER, NOW);
        known.remove("c1");
        let quiet = rows(&past, None, &known, SERVER, NOW);
        let free = status(Vec::new());
        let mut out_of = status(Vec::new());
        out_of.readiness = vec![runner_api::Readiness::ClaudeSignedOut];
        let asked: Vec<Ask> = vec![serde_json::from_value(serde_json::json!({
            "ask_id": "a1", "run_id": "r2", "repo": "fernway/shop", "device_id": "d1",
            "round": 1, "kind": "domain", "subject": "fonts.example.com",
            "can_always": true, "asked_at": "",
            "deadline": chrono::DateTime::from_timestamp(NOW + 400, 0).unwrap().to_rfc3339()
        }))
        .unwrap()];
        let page = |st: &Status, rows: &[Row], picked: &str, foot: &Foot, inside: bool| {
            let g = Page {
                status: Some(st),
                rows,
                asks: &asked,
                now: NOW,
                picked,
                foot,
                tick: 0,
                w,
                h,
                p,
            };
            if !inside {
                return list_page(&g);
            }
            let r = rows.iter().find(|r| r.run_id == picked).unwrap();
            let log: Vec<Entry> = [
                ("start", "Round 1 started on this machine: coding, 7 tasks"),
                (
                    "step",
                    "vitest tests: 41 passed, 2 failed, 0 skipped (failed)",
                ),
                (
                    "step",
                    "vitest tests: 43 passed, 0 failed, 0 skipped (exit 0)",
                ),
                ("step", "Plan task 2 done"),
                (
                    "said",
                    "Priya: Use the same button we have on the wish list",
                ),
                (
                    "reply",
                    "I'll reuse the wish list button for saving and moving back.",
                ),
                ("step", "Plan task 4 started"),
            ]
            .iter()
            .map(|(k, t)| Entry {
                at: at(1),
                kind: k.to_string(),
                text: t.to_string(),
            })
            .collect();
            run_page(
                &g,
                r,
                &Log {
                    entries: if r.since > 0 { &log } else { &[] },
                    up: 0,
                },
            )
            .0
        };
        let keys = Foot::Keys;
        let typing = Foot::Input {
            ask: "To FERN-128".into(),
            text: "Use the label from the wish list".into(),
            at: 7,
            hints: vec![("enter", "send"), ("esc", "cancel")],
        };
        let cancel = Foot::Confirm {
            ask: crate::runs::cancel_words(&busy[0]),
            hints: vec![("y", "cancel the run"), ("n", "keep going")],
        };
        vec![
            ("busy", page(&st, &busy, "r1", &keys, false)),
            ("asked", page(&st, &busy, "r2", &keys, false)),
            ("quiet", page(&free, &quiet, "r6", &keys, false)),
            ("not ready", page(&out_of, &quiet, "r8", &keys, false)),
            ("nothing yet", page(&free, &[], "", &keys, false)),
            ("inside", page(&st, &busy, "r1", &keys, true)),
            ("typing", page(&st, &busy, "r1", &typing, true)),
            ("cancelling", page(&st, &busy, "r1", &cancel, false)),
            ("inside a failed run", page(&st, &busy, "r8", &keys, true)),
        ]
    }

    /// `12:34:56` in this machine's zone becomes the same everywhere.
    fn no_clock(s: &str) -> String {
        let b: Vec<char> = s.chars().collect();
        let mut out = String::new();
        let mut i = 0;
        while i < b.len() {
            let d = |n: usize| b.get(i + n).is_some_and(char::is_ascii_digit);
            let c = |n: usize| b.get(i + n) == Some(&':');
            if d(0) && d(1) && c(2) && d(3) && d(4) {
                let full = c(5) && d(6) && d(7);
                out.push_str(if full { "00:00:00" } else { "00:00" });
                i += if full { 8 } else { 5 };
            } else {
                out.push(b[i]);
                i += 1;
            }
        }
        out
    }

    /// Each state at each width against the text kept in
    /// `tests/fixtures/screens`. To write them again after a change that is
    /// meant: `UPDATE_SCREENS=1 cargo test -p coderhelm-runner screens`.
    #[test]
    fn screens_look_as_kept() {
        let _h = crate::home::testenv::home("view-screens");
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/screens");
        let ascii = Paint {
            unicode: false,
            ..Paint::PLAIN
        };
        let mut wrong = Vec::new();
        for (name, w, h, p) in [
            ("40x24", 40, 24, Paint::PLAIN),
            ("60x24", 60, 24, Paint::PLAIN),
            ("80x24", 80, 24, Paint::PLAIN),
            ("100x30", 100, 30, Paint::PLAIN),
            ("140x40", 140, 40, Paint::PLAIN),
            ("200x50", 200, 50, Paint::PLAIN),
            ("80x24-ascii", 80, 24, ascii),
        ] {
            let mut text = String::new();
            for (state, lines) in pages(w, h, p) {
                assert_eq!(lines.len(), h, "{state} at {name} fills the screen");
                text.push_str(&format!("== {state}\n"));
                for l in &lines {
                    assert!(l.width() < w, "{state} at {name}: {}", l.plain());
                    text.push_str(&no_clock(&l.plain()));
                    text.push('\n');
                }
            }
            if name.ends_with("ascii") {
                let odd: String = text
                    .chars()
                    .filter(|c| !c.is_ascii() && width(&c.to_string()) == 1)
                    .collect();
                assert_eq!(odd, "", "only ASCII marks");
            }
            let f = dir.join(format!("{name}.txt"));
            if std::env::var("UPDATE_SCREENS").is_ok() {
                std::fs::create_dir_all(&dir).unwrap();
                std::fs::write(&f, &text).unwrap();
            } else if std::fs::read_to_string(&f).unwrap_or_default() != text {
                wrong.push(format!("{name}:\n{text}"));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n\n"));
    }

    #[test]
    fn no_page_is_wider_or_taller_than_the_terminal() {
        let _h = crate::home::testenv::home("view-sizes");
        for w in (1..=210).step_by(7) {
            for h in [1, 2, 4, 9, 16, 33] {
                for (state, lines) in pages(w, h, Paint::PLAIN) {
                    assert!(lines.len() <= h, "{state} at {w}x{h}");
                    for l in &lines {
                        assert!(l.width() <= w, "{state} at {w}x{h}: {}", l.plain());
                    }
                }
            }
        }
    }

    #[test]
    fn colour_says_what_words_say_and_no_color_drops_it() {
        let _h = crate::home::testenv::home("view-colour");
        let paint = |color| Paint {
            color,
            attrs: true,
            unicode: true,
            links: true,
        };
        let all = |p: Paint| {
            pages(100, 30, p)
                .iter()
                .flat_map(|(_, l)| l)
                .map(|l| l.render(&p) + "\n")
                .collect::<String>()
        };
        let on = all(paint(true));
        for code in ["\x1b[36m", "\x1b[33m", "\x1b[32m", "\x1b[31m"] {
            assert!(on.contains(code), "{code:?}");
        }
        let off = all(paint(false));
        assert!(!off.contains("\x1b[3"), "colours with NO_COLOR");
        assert!(off.contains("\x1b[1m") && off.contains("\x1b[2m"));
        // The ticket opens its page, and no address is written out.
        assert!(on.contains("\x1b]8;;https://app.coderhelm.com/runs/detail?id=r1\x1b\\"));
        let read = pages(100, 30, paint(true))
            .iter()
            .flat_map(|(_, l)| l)
            .map(|l| l.plain())
            .collect::<String>();
        assert!(!read.contains("https://"));
    }

    #[test]
    fn the_footer_names_the_keys_that_work_now() {
        let _h = crate::home::testenv::home("view-footer");
        let last = |i: usize| pages(100, 30, Paint::PLAIN)[i].1.last().unwrap().plain();
        assert_eq!(
            last(0),
            " enter look inside   s say   i interrupt   t take over   d changes   x cancel   ? help   q quit"
        );
        assert!(last(1).contains("y allow once   w always allow   n deny"));
        assert!(last(2).contains("p pull request"));
        assert!(!last(2).contains("cancel"));
        assert_eq!(last(4), " ? help   q quit");
        assert_eq!(
            last(5),
            " s say   i interrupt   t take over   d changes   x cancel   o open   esc back   ? help"
        );
    }

    #[test]
    fn the_teams_runs_come_once_after_this_machines() {
        let _h = crate::home::testenv::home("view-runs");
        let here = rows(
            &[entry("r1", "FERN-12", "done")],
            None,
            &Known::new(),
            SERVER,
            NOW,
        );
        let team: Vec<runner_api::steer::RunRow> = [("r1", "FERN-12"), ("r2", "FERN-14")]
            .iter()
            .map(|(id, t)| runner_api::steer::RunRow {
                run_id: id.to_string(),
                ticket: t.to_string(),
                title: "Sort the size filter".into(),
                status: "running".into(),
                repo: "fernway/shop".into(),
                ..Default::default()
            })
            .collect();
        let text = runs_page(
            &here,
            Some(&Team {
                runs: &team,
                server: SERVER,
            }),
            100,
            NOW,
            &Paint::PLAIN,
        )
        .iter()
        .map(|l| l.plain() + "\n")
        .collect::<String>();
        assert_eq!(text.matches("FERN-12").count(), 1, "{text}");
        assert!(text.contains("On this machine\n"), "{text}");
        assert!(text.contains("Your team\n"), "{text}");
        assert!(text.contains("Working"), "{text}");
        assert!(text.contains("cloud"), "{text}");
        // To a file, each line ends with its address.
        assert!(
            text.contains("https://app.coderhelm.com/runs/detail?id=r2"),
            "{text}"
        );
    }

    #[test]
    fn a_log_line_reads_in_words() {
        let plan = [Task {
            id: "2".into(),
            title: "Keep saved items after sign in".into(),
            done: true,
        }];
        assert_eq!(
            plainly(
                "vitest tests: 43 passed, 0 failed, 0 skipped (exit 0)",
                &plan
            ),
            "vitest tests: 43 passed, 0 failed"
        );
        assert_eq!(
            plainly("Plan task 2 done", &plan),
            "Task 2 done: Keep saved items after sign in"
        );
        assert_eq!(
            plainly("Plan task 3 done: With both buttons", &plan),
            "Task 3 done: With both buttons"
        );
        let tone = |t: &str| log_words("step", t, &plan, &Paint::PLAIN).0;
        assert_eq!(
            tone("vitest tests: 43 passed, 0 failed, 0 skipped (exit 0)"),
            Tone::Good
        );
        assert_eq!(
            tone("vitest tests: 41 passed, 2 failed, 0 skipped (failed)"),
            Tone::Bad
        );
    }
}
