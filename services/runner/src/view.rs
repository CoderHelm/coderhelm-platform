//! What the runner's screens say, as lines ([`crate::style::Line`]) and
//! nothing else: no terminal, no clock, no files, so every state is tested
//! as text at any width.
//!
//! `coderhelm watch` is [`list_page`], [`run_page`] and [`help_page`];
//! `coderhelm runs`, `logs` and `status` print the same parts without the
//! keys.

use std::collections::HashSet;
use std::rc::Rc;

use runner_api::asks::Ask;
use runner_api::verdict::VerdictState;
use runner_api::AuthKind;

use crate::daemon::Status;
use crate::field::Field;
use crate::plain;
use crate::runlog;
use crate::runs::{ago_words, place_words, repo_names, time_words, Group, Row, Said, Stage, Task};
use crate::style::{cut, width, wrap, Line, Paint, Tone};
use crate::work::{Item, State, Under, What};

/// The widest a page gets: past this a title and its outcome are too far
/// apart to read as one line.
const WIDEST: usize = 140;
/// From here a run's plan stands beside its log.
const SIDE_BY_SIDE: usize = 104;
/// From here, and on this many lines, the picked run stands beside the list.
const TWO_PANES: (usize, usize) = (116, 16);
/// How long a run here may write nothing before the screen says so, and how
/// old CoderHelm's news of one elsewhere may get.
const QUIET: i64 = 3 * 60;
const OLD_NEWS: i64 = 10 * 60;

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
    /// A line being typed: the question and the text with its cursor.
    Input {
        ask: String,
        text: Field,
        hints: Vec<Hint>,
    },
    /// A question answered by one key.
    Confirm { ask: String, hints: Vec<Hint> },
}

/// Everything a page reads.
#[derive(Clone, Copy)]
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
    /// Columns the list wants, when its titles need more than [`WIDEST`].
    pub wide: usize,
    pub p: Paint,
    /// The picked run's steps, as far as they are known.
    pub steps: &'a [Entry],
    /// What the picked run does now, and for how many seconds.
    pub doing: Option<&'a (String, u64)>,
}

impl Page<'_> {
    pub(crate) fn inner(&self) -> usize {
        self.w.saturating_sub(1).clamp(1, WIDEST.max(self.wide))
    }
}

/// A line of a run's log, from this machine or from CoderHelm.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Entry {
    pub at: String,
    pub kind: String,
    pub text: String,
    /// A step of Claude's, read from its stream.
    pub item: Option<Rc<Item>>,
}

impl Entry {
    /// The same for the same step, however many come before it.
    pub fn id(&self) -> String {
        match &self.item {
            Some(i) => i.id.clone(),
            None => format!("{} {} {}", self.at, self.kind, self.text),
        }
    }
}

/// This computer, as a person calls it. Tests always name a Mac: the two
/// names differ in length, so lines would break at other words and the kept
/// screens would only hold on one system.
pub fn here() -> &'static str {
    if cfg!(any(target_os = "macos", test)) {
        "this Mac"
    } else {
        "this machine"
    }
}

pub fn spin(tick: usize, p: &Paint) -> &'static str {
    p.sym(SPIN[tick % SPIN.len()], SPIN_ASCII[tick % SPIN.len()])
}

pub(crate) fn rule(w: usize, p: &Paint) -> Line {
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

/// How many runs this computer has and has room for, and how many of the
/// person's work elsewhere: in full, those here alone, and short.
fn slots(g: &Page) -> [String; 3] {
    let busy = g.rows.iter().filter(|r| r.since > 0).count();
    let n = (g.status.map_or(0, |s| s.slots) as usize).max(busy);
    let away = g
        .rows
        .iter()
        .filter(|r| r.since == 0 && r.stage == Stage::Working);
    let (away, cloud) = away.fold((0, true), |(n, c), r| (n + 1, c && r.works_at == "cloud"));
    let (long, short) = match (busy, n - busy) {
        (0, 0) => (String::new(), String::new()),
        (0, 1) => ("room for 1 run".into(), "1 free".into()),
        (0, f) => (format!("room for {f} runs"), format!("{f} free")),
        (b, f) => {
            let runs = some(b, "run here", "runs here");
            let room = match f {
                0 => "no room for more".into(),
                f => format!("room for {f} more"),
            };
            (format!("{runs}, {room}"), format!("{b} here, {f} free"))
        }
    };
    let there = match (away, cloud) {
        (0, _) => String::new(),
        (n, true) => format!("{n} in the cloud"),
        (n, false) => format!("{n} elsewhere"),
    };
    let full: Vec<&str> = [long.as_str(), there.as_str()]
        .into_iter()
        .filter(|t| !t.is_empty())
        .collect();
    [full.join(g.p.dot()), long, short]
}

fn header(g: &Page) -> Vec<Line> {
    let (w, p) = (g.inner(), &g.p);
    let (tone, word, state) = machine_state(g.status, g.now);
    let [full, here, short] = slots(g);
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
        (vec![machine, team], &full),
        (vec![machine], &full),
        (vec![machine], &here),
        (vec![machine], &short),
        (vec![], &here),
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
    // Its code can come here: from the round here, or from its branch.
    let mine = r.place == "here" && !r.queued;
    match (r.group, r.state.as_str()) {
        (Group::WithYou, _) => {
            v.extend([("t", "open Claude again"), ("g", "give back")]);
            v.extend([("enter", "look inside"), ("o", "web page")]);
        }
        (Group::NeedsYou, "awaiting_start") => {
            v.extend([("y", "start it"), ("enter", "look inside")]);
            v.extend([("m", "move"), ("x", "cancel"), ("o", "web page")]);
        }
        (Group::NeedsYou, "asking") => {
            if let Some(a) = ask_of(r, asks) {
                v.push(("y", "allow once"));
                if a.may_always() {
                    v.push(("w", "always allow"));
                }
                v.push(("n", "deny"));
            }
            v.extend([("enter", "look inside"), ("s", "say")]);
            v.extend([("t", "take over"), ("x", "cancel"), ("o", "web page")]);
        }
        (Group::NeedsYou, "interrupted") => {
            v.extend([("s", "tell it something"), ("c", "go on")]);
            v.extend([("enter", "look inside"), ("d", "changes")]);
            v.extend([("t", "take over"), ("x", "cancel"), ("o", "open")]);
        }
        (Group::NeedsYou, _) => {
            v.extend([("s", "answer"), ("enter", "look inside")]);
            if mine {
                v.push(("t", "take over"));
            }
            v.push(("o", "web page"));
            if r.runs > 1 {
                v.push(("e", "earlier runs"));
            }
        }
        // It is being cancelled: nothing else can be asked of it.
        (Group::Working, _)
            if r.since > 0 && matches!(r.status.as_str(), "cancelled" | "closed") =>
        {
            v.extend([
                ("enter", "look inside"),
                ("d", "changes"),
                ("o", "web page"),
            ]);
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
            if r.runs > 1 {
                v.push(("e", "earlier runs"));
            }
            if r.can_move {
                v.push(("m", "move"));
            }
            v.push(("o", "web page"));
            if !r.pr_url.is_empty() {
                v.push(("p", "pull request"));
            }
        }
        (Group::Recent, _) => {
            v.push(("enter", "look inside"));
            if r.can_retry {
                v.push(("r", "try again"));
            }
            if !r.pr_url.is_empty() {
                v.push(("p", "pull request"));
            }
            if r.earlier {
                v.push(("e", "hide earlier runs"));
            } else if r.runs > 1 {
                v.push(("e", "earlier runs"));
            }
            // CoderHelm takes no message to these.
            if !matches!(r.status.as_str(), "" | "archived" | "retried" | "paused") {
                v.push(("s", "say"));
            }
            v.push(("o", "web page"));
            if r.status == "running" {
                if mine {
                    v.push(("t", "take over"));
                }
                v.push(("x", "cancel"));
            }
        }
    }
    if !r.plan.is_empty() {
        v.push(("v", "plan"));
    }
    if r.logged && r.state != "awaiting_start" {
        v.push(("l", "log"));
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
pub(crate) fn footer(g: &Page, keys: &[Hint], last: &[Hint]) -> Vec<Line> {
    let (w, p) = (g.inner(), &g.p);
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
            hints: h,
        } => {
            let lead = Line::new()
                .text(" ")
                .bold(cut(ask, w / 2, p))
                .tone(Tone::Run, p.sym(" › ", " > "));
            let room = w.saturating_sub(lead.width() + 1).max(4);
            out.push(lead.typed(text, room, p));
            out.push(hints(h, &[], w));
        }
    }
    out
}

/// The keys at the bottom name at most this many of the picked run; `?` has
/// them all.
const FEW: usize = 4;

/// Header, as much of `body` as fits with `see` (a range of its lines) on
/// the screen, and the footer at the bottom.
pub(crate) fn assemble(
    g: &Page,
    head: Vec<Line>,
    body: Vec<Line>,
    see: (usize, usize),
    foot: Vec<Line>,
) -> Vec<Line> {
    let room = g.h.saturating_sub(head.len() + foot.len());
    let mut out = head;
    out.extend(scrolled(body, see, room, &g.p));
    out.extend(foot);
    let over = out.len().saturating_sub(g.h);
    out.drain(..over);
    out.into_iter()
        .map(|l| l.fit(g.w.saturating_sub(1).max(1), &g.p))
        .collect()
}

/// `body` on exactly `room` lines, with `see` on them.
fn scrolled(body: Vec<Line>, see: (usize, usize), room: usize, p: &Paint) -> Vec<Line> {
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
    let mark = |t: &str| Line::new().dim(format!(" {} {t}", p.sym("…", "...")));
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
    shown
}

fn a_free(see: (usize, usize), from: usize) -> bool {
    see.0 > from
}
fn b_free(see: (usize, usize), end: usize) -> bool {
    see.1 < end
}

// ── The list ───────────────────────────────────────────────────────────

pub(crate) fn mark(on: bool, p: &Paint) -> Line {
    if on {
        Line::new().strong(Tone::Run, p.sym("▎", ">"))
    } else {
        Line::new().text(" ")
    }
}

/// A run's ticket and title, the ticket opening its page. Only the picked
/// run is bold.
fn name(r: &Row, tw: usize, room: usize, on: bool, p: &Paint) -> Line {
    let ticket = cut(&r.ticket, tw, p);
    let l = if on {
        Line::new().bold(ticket)
    } else {
        Line::new().text(ticket)
    };
    let l = l.link(&r.link).to(tw);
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

// ── How a run stands ───────────────────────────────────────────────────

/// The marks: each is another shape, so they differ without colour too.
fn good(p: &Paint) -> &'static str {
    p.sym("✓", "+")
}
fn bad(p: &Paint) -> &'static str {
    p.sym("✗", "x")
}
fn at_work(p: &Paint) -> &'static str {
    p.sym("▸", "*")
}
fn to_do(p: &Paint) -> &'static str {
    p.sym("○", "o")
}
fn stopped(p: &Paint) -> &'static str {
    p.sym("–", "-")
}
fn holds(p: &Paint) -> &'static str {
    p.sym("◇", "~")
}

/// For how many seconds a run that should work gave no sign of life, once
/// that is long enough to say.
fn quiet(r: &Row, now: i64) -> Option<u64> {
    let most = if r.since > 0 { QUIET } else { OLD_NEWS };
    let secs = now - r.heard;
    (r.stage == Stage::Working && r.heard > 0 && secs >= most).then_some(secs as u64)
}

/// How a run stands: a mark, one sentence, and what is late about it.
struct Stands {
    mark: Line,
    tone: Tone,
    words: String,
    late: Option<(Tone, String)>,
}

fn stands(r: &Row, g: &Page) -> Stands {
    let p = &g.p;
    let still = quiet(r, g.now);
    let one = |tone, m: &str| Line::new().tone(tone, m);
    let (mark, tone, words) = match r.stage {
        Stage::Working if r.since > 0 => {
            let mark = if still.is_some() {
                one(Tone::Need, holds(p))
            } else {
                one(Tone::Run, spin(g.tick, p))
            };
            let phase = (g.now - r.since).max(0) as u64;
            let words = if r.state == "running" && r.said.tone == Tone::Run {
                format!("{} for {}", r.said.words, clock(phase))
            } else {
                r.said.words.clone()
            };
            (mark, r.said.tone, words)
        }
        Stage::Working => {
            // What this machine did of it is in its words already.
            let words = if r.logged {
                upper_first(&r.said.words)
            } else {
                format!("{} {}", r.said.words, place_words(&r.works_at))
            };
            (one(Tone::Run, p.sym("●", "*")), Tone::Run, words)
        }
        Stage::Waiting => {
            let secs = g.now - r.stood;
            let words = if r.stood > 0 && secs >= 60 {
                format!("{}{}for {}", r.waits, p.dot(), time_words(secs as u64))
            } else {
                r.waits.clone()
            };
            (one(Tone::Dim, holds(p)), Tone::Text, words)
        }
        Stage::NeedsYou => {
            let words = match ask_of(r, g.asks) {
                Some(a) => ask_words(a, g.now, p),
                None => upper_first(&r.said.words),
            };
            (one(Tone::Need, "?"), Tone::Need, words)
        }
        Stage::WithYou => {
            let format = if g.now - r.at < 12 * 3600 {
                "%H:%M"
            } else {
                "%b %-d, %H:%M"
            };
            let at = chrono::DateTime::from_timestamp(r.at, 0)
                .map(|t| t.with_timezone(&chrono::Local).format(format).to_string())
                .unwrap_or_default();
            let words = format!("In your copy since {at}{}{}", p.dot(), r.said.words);
            (one(Tone::Run, p.sym("◆", "@")), Tone::Text, words)
        }
        Stage::Ended => (sign(&r.said, p), r.said.tone, upper_first(&r.said.words)),
    };
    let late = still.map(|s| {
        let t = time_words(s);
        if r.since > 0 {
            (Tone::Need, format!("quiet for {t}"))
        } else {
            (Tone::Dim, format!("last news {t} ago"))
        }
    });
    Stands {
        mark,
        tone,
        words,
        late,
    }
}

impl Stands {
    /// The sentence in full from column `at` on, its mark before it.
    fn lines(&self, at: usize, w: usize, p: &Paint) -> Vec<Line> {
        let room = w.saturating_sub(at).max(8);
        let late = self.late.as_ref().map_or(0, |(_, t)| width(t) + 3);
        let mut out: Vec<Line> = wrap(&self.words, room)
            .into_iter()
            .take(4)
            .enumerate()
            .map(|(i, l)| {
                let lead = Line::new().to(at.saturating_sub(2));
                let lead = if i == 0 {
                    lead.join(self.mark.clone())
                } else {
                    lead
                };
                lead.to(at).tone(self.tone, l)
            })
            .collect();
        if let Some((tone, t)) = &self.late {
            match out.pop() {
                Some(last) if last.width() + late <= w => {
                    out.push(last.dim(p.dot()).tone(*tone, t));
                }
                last => {
                    out.extend(last);
                    out.push(Line::new().to(at).tone(*tone, t));
                }
            }
        }
        out
    }
}

// ── A run's plan ───────────────────────────────────────────────────────

/// The most cells a bar has: a longer plan shares them.
const CELLS: usize = 20;

/// Whether the tasks' marks say anything. A run can end well without any
/// of them ticked, such as when its last round only fixed a check.
fn ticked(r: &Row) -> bool {
    r.stage != Stage::Ended || r.tasks_done > 0 || r.said.tone == Tone::Bad
}

/// How far a plan is, a cell for each task.
fn bar(r: &Row, p: &Paint) -> Line {
    let total = r.tasks_total as usize;
    if !ticked(r) {
        return Line::new().dim(some(total, "task", "tasks"));
    }
    let done = (r.tasks_done as usize).min(total);
    let cells = total.min(CELLS);
    let full = (done * cells).checked_div(total).unwrap_or(0);
    let works = r.stage == Stage::Working && full < cells;
    let l = Line::new().dim(p.sym("", "["));
    let l = l.tone(Tone::Good, p.sym("■", "#").repeat(full));
    let l = l.tone(Tone::Run, if works { p.sym("▣", "*") } else { "" });
    l.dim(p.sym("□", "-").repeat(cells - full - usize::from(works)))
        .dim(p.sym("", "]"))
        .text(format!("  {done} of {total}"))
        .dim(if total == 1 { " task" } else { " tasks" })
}

/// Whether there is a plan to say how far it is: not while it is written.
fn has_bar(r: &Row) -> bool {
    r.tasks_total > 0 && (r.tasks_done > 0 || !r.said.words.starts_with("Planning"))
}

/// The task it works on, else the first one still to do.
fn task_now(r: &Row) -> Option<usize> {
    r.plan
        .iter()
        .position(|t| !t.done && t.id == r.task)
        .or_else(|| r.plan.iter().position(|t| !t.done))
}

/// The task it works on, while it works.
fn task_works(r: &Row) -> Option<usize> {
    (r.stage == Stage::Working).then(|| task_now(r)).flatten()
}

fn titles(plan: &[Task]) -> Vec<plain::Title> {
    let mut all = plain::titles(plan.iter().map(|t| t.title.as_str()));
    for t in &mut all {
        (t.what, t.file) = (crate::style::clean(&t.what), crate::style::clean(&t.file));
    }
    all
}

/// A task in at most `most` lines of `w` columns: its mark, what it does,
/// and its file when there is room for both. `done` is None where nobody
/// ticked it off: it has no mark then, which would read as still to do.
fn task_lines(
    t: &plain::Title,
    done: Option<bool>,
    now: bool,
    w: usize,
    most: usize,
    p: &Paint,
) -> Vec<Line> {
    let lead = if done.is_none() {
        Line::new()
    } else if done == Some(true) {
        Line::new().tone(Tone::Good, good(p))
    } else if now {
        Line::new().strong(Tone::Run, at_work(p))
    } else {
        Line::new().dim(to_do(p))
    };
    let room = w.saturating_sub(2).max(4);
    let mut parts = wrap(&t.what, room);
    if parts.len() > most {
        // What there is room for, not one line of it.
        let rest = parts.split_off(most.saturating_sub(1)).join(" ");
        parts.push(cut(&rest, room, p));
    }
    let mut out: Vec<Line> = parts
        .into_iter()
        .enumerate()
        .map(|(i, l)| {
            let line = match i {
                0 if done.is_none() => lead.clone(),
                0 => lead.clone().to(2),
                _ => Line::new().to(2),
            };
            if done == Some(true) {
                line.dim(l)
            } else if now {
                line.bold(l)
            } else {
                line.text(l)
            }
        })
        .collect();
    if let Some(l) = out.pop() {
        out.push(
            if !t.file.is_empty() && l.width() + 2 + width(&t.file) <= w {
                l.dim(format!("  {}", t.file))
            } else {
                l
            },
        );
    }
    out
}

/// The plan on at most `most` lines: how far it is, and the tasks around
/// the one it works on. What isn't shown is counted.
fn plan_lines(r: &Row, w: usize, most: usize, p: &Paint) -> Vec<Line> {
    if r.plan.is_empty() || most < 2 {
        return Vec::new();
    }
    let mut out = vec![Line::new().bold(" Plan").text("  ").join(bar(r, p))];
    let (room, w) = (most - 1, w.saturating_sub(2));
    let all = titles(&r.plan);
    let now = task_works(r);
    let lay = |most: usize| -> Vec<Vec<Line>> {
        all.iter()
            .zip(&r.plan)
            .enumerate()
            .map(|(i, (t, task))| {
                task_lines(
                    t,
                    ticked(r).then_some(task.done),
                    now == Some(i),
                    w,
                    most,
                    p,
                )
            })
            .collect()
    };
    let mut lines = lay(3);
    if lines.iter().map(Vec::len).sum::<usize>() > room {
        lines = lay(1);
    }
    let n = lines.len();
    let (mut from, mut to) = (0, n);
    if lines.iter().map(Vec::len).sum::<usize>() > room {
        let at = now.or_else(|| task_now(r)).unwrap_or(n - 1);
        if room < 5 {
            from = at.saturating_sub(room / 3).min(n - room);
            to = from + room;
        } else {
            // One line says how many come before, one how many after.
            let mut show = room - 2;
            from = at.saturating_sub(show / 3);
            if from <= 1 {
                (from, show) = (0, room - 1);
            }
            to = from + show;
            if to + 1 >= n {
                (from, to) = (n - (room - 1), n);
            }
        }
    }
    let more = |n: usize, what: &str| Line::new().dim(format!(" {} {n} {what}", p.sym("…", "...")));
    let tell = room >= 5;
    if tell && from > 0 {
        let done = r.plan[..from].iter().all(|t| t.done);
        out.push(more(from, if done { "done before" } else { "more above" }));
    }
    out.extend(
        lines[from..to]
            .iter()
            .flatten()
            .map(|l| Line::new().text(" ").join(l.clone())),
    );
    if tell && to < n {
        let come = r.stage != Stage::Ended;
        out.push(more(n - to, if come { "more to come" } else { "more" }));
    }
    out
}

/// The plan's tasks for its own page, each opening to its whole text.
pub fn lay_plan(r: &Row, open: &HashSet<String>, all: bool, w: usize, p: &Paint) -> Laid {
    let mut out = Laid::default();
    let now = task_works(r);
    for (i, (t, task)) in titles(&r.plan).iter().zip(&r.plan).enumerate() {
        let from = out.lines.len();
        let lines = task_lines(
            t,
            ticked(r).then_some(task.done),
            now == Some(i),
            w.saturating_sub(2),
            3,
            p,
        );
        out.lines
            .extend(lines.into_iter().map(|l| Line::new().text(" ").join(l)));
        let raw = crate::style::clean(&task.title);
        let more = raw != t.what;
        if more && (all || open.contains(&task.id)) {
            // As the plan has it, without the marks for code and with what
            // becomes of the file beside its path.
            let text = match raw.split_once(": ") {
                Some((path, rest)) if path == t.path => {
                    let kind = rest.trim_start().strip_prefix('[');
                    let (kind, rest) = kind
                        .and_then(|r| r.split_once(']'))
                        .map_or(("", rest), |(k, r)| (k, r.trim_start()));
                    let l = Line::new().to(3).dim(path);
                    out.lines.push(if kind.is_empty() {
                        l
                    } else {
                        l.dim(p.dot()).dim(kind)
                    });
                    rest
                }
                _ => raw.as_str(),
            };
            let (_, text) = unmarked(text);
            for l in wrap(&text, w.saturating_sub(4).clamp(12, READS)) {
                out.lines.push(Line::new().to(3).text(l));
            }
            out.lines.push(Line::new());
        }
        out.spans.push((from, out.lines.len()));
        out.ids.push(task.id.clone());
        out.opens.push(more);
    }
    out
}

/// A run's plan on the whole screen. Answers the page and the lines the
/// tasks have.
pub fn plan_page(
    g: &Page,
    r: &Row,
    laid: &Laid,
    top: usize,
    picked: Option<usize>,
    all: bool,
) -> (Vec<Line>, usize) {
    let g = &Page {
        wide: g.w.saturating_sub(1),
        ..*g
    };
    let (w, p) = (g.inner(), &g.p);
    let mut keys: Vec<Hint> = vec![("up down", "pick")];
    if laid.opens.iter().any(|o| *o) {
        keys.push(("enter", "open"));
        keys.push(("e", if all { "close all" } else { "open all" }));
    }
    let foot = footer(g, &keys, &RUN_LAST);
    let far = bar(r, p);
    let title = Line::new().text(" ").bold(&r.ticket).link(&r.link);
    let room = w.saturating_sub(width(&r.ticket) + far.width() + 12);
    let head = vec![
        title
            .text("  Plan  ")
            .dim(cut(&crate::style::clean(&r.title), room, p))
            .right(far, w),
        rule(w, p),
    ];
    let h = g.h.saturating_sub(head.len() + foot.len()).max(1);
    let body = window(laid, Some(top), picked, h, p);
    (assemble(g, head, body, (0, 1), foot), h)
}

// ── The picked run ─────────────────────────────────────────────────────

/// A step in one line.
fn brief(e: &Entry, plan: &[Task], w: usize, p: &Paint) -> Line {
    let lead = |tone, m: &str| Line::new().tone(tone, m).to(2);
    let room = w.saturating_sub(2).max(4);
    match e.item.as_deref().map(|i| &i.what) {
        Some(What::Said(t)) => {
            let t = t
                .lines()
                .filter(|l| !l.trim_start().starts_with("```"))
                .map(|l| unmarked(l).1)
                .collect::<Vec<_>>()
                .join(" ");
            let t = t.split_whitespace().collect::<Vec<_>>().join(" ");
            lead(Tone::Text, p.sym("●", ":")).text(cut(&t, room, p))
        }
        Some(What::Note(s, t)) => {
            let tone = if *s == State::Failed {
                Tone::Bad
            } else {
                Tone::Dim
            };
            let m = if *s == State::Failed {
                bad(p)
            } else {
                p.sym("·", "-")
            };
            lead(tone, m).tone(tone, cut(t, room, p))
        }
        Some(What::Tool {
            verb,
            on,
            state,
            short,
            full,
            ..
        }) => {
            let (tone, m) = step_mark(*state, p);
            let words = if !full.is_empty() || on.is_empty() {
                if on.is_empty() { verb } else { on }.clone()
            } else {
                format!("{verb} {on}")
            };
            let short = cut(short, room / 2, p);
            let left = room.saturating_sub(if short.is_empty() {
                0
            } else {
                width(&short) + 2
            });
            let l = lead(tone, m).text(cut(&words, left.max(4), p));
            if short.is_empty() {
                l
            } else {
                let t = if *state == State::Failed {
                    Tone::Bad
                } else {
                    Tone::Dim
                };
                l.text("  ").tone(t, short)
            }
        }
        None => {
            let (mt, m, tt, words) = log_words(&e.kind, &crate::style::clean(&e.text), plan, p);
            lead(mt, m).tone(tt, cut(&words, room, p))
        }
    }
}

fn step_mark(s: State, p: &Paint) -> (Tone, &'static str) {
    match s {
        State::Running => (Tone::Run, at_work(p)),
        State::Done => (Tone::Good, good(p)),
        State::Failed => (Tone::Bad, bad(p)),
        State::Stopped => (Tone::Dim, stopped(p)),
        State::Told => (Tone::Dim, p.sym("·", "-")),
    }
}

/// What goes on now, and for how long. The mark only turns while there are
/// signs of life.
fn now_line(r: &Row, g: &Page, w: usize) -> Option<Line> {
    let (what, secs) = g.doing?;
    let p = &g.p;
    // Claude is asked again after a pause: that is no work.
    let (tone, m) = if quiet(r, g.now).is_some() || what.starts_with("Waiting") {
        (Tone::Need, holds(p))
    } else {
        (Tone::Run, spin(g.tick, p))
    };
    // It began before the silence, so it goes on for at least as long.
    let secs = (*secs).max(quiet(r, g.now).unwrap_or(0));
    let t = if secs > 0 { clock(secs) } else { String::new() };
    let room = w.saturating_sub(width(&t) + 4).max(8);
    let l = Line::new().tone(tone, m).to(2);
    Some(
        l.tone(tone, cut(&crate::style::clean(what), room, p))
            .dim(format!("  {t}")),
    )
}

/// The newest steps on at most `n` lines, what goes on now last.
fn latest(r: &Row, g: &Page, w: usize, n: usize) -> Vec<Line> {
    let now = now_line(r, g, w);
    let live = now.is_some();
    let shown = |e: &&Entry| {
        let (list, runs) = match e.item.as_deref().map(|i| &i.what) {
            Some(What::Tool { verb, state, .. }) => {
                (verb == "To do list", *state == State::Running)
            }
            _ => (false, false),
        };
        // What still goes on is the last line; a list says nothing without
        // what is on it, and getting ready is no step of the work.
        !list && e.kind != "prep" && !(live && runs)
    };
    let mut v: Vec<Line> = g
        .steps
        .iter()
        .rev()
        .filter(shown)
        .take(n.saturating_sub(usize::from(live)))
        .map(|e| brief(e, &r.plan, w, &g.p))
        .collect();
    v.reverse();
    // Elsewhere it shows no more than its news: how old that is.
    if r.stage == Stage::Working && r.since == 0 {
        let at = g.steps.last().map(|e| e.at.as_str()).unwrap_or_default();
        let ago = chrono::DateTime::parse_from_rfc3339(at)
            .map(|t| format!("  {}", ago_words(t.timestamp(), g.now)));
        if let (Ok(ago), Some(l)) = (ago, v.last_mut()) {
            if l.width() + width(&ago) <= w {
                *l = std::mem::take(l).dim(ago);
            }
        }
    }
    v.extend(now);
    v.truncate(n);
    v
}

/// Where it runs, on what, and what it used. The repository goes without
/// its owner where that keeps it on one line of `w`.
fn facts(r: &Row, g: &Page, w: usize) -> String {
    let tokens = match r.new_tokens() {
        t if t.is_empty() => t,
        t => format!(
            "{t} {}",
            whose(g.status.map(|s| s.auth).unwrap_or_default())
        ),
    };
    let mut v = vec![r.repo.clone()];
    match r.stage {
        Stage::Ended => {
            v.push(ago_words(r.at, g.now));
            v.push(match time_words(r.seconds) {
                t if t.is_empty() => t,
                t => format!("took {t}"),
            });
            if r.place != "here" {
                v.push(place_words(&r.place));
            }
        }
        // Its sentence says where already.
        Stage::Working if r.since == 0 => {
            if r.logged {
                v.push(place_words(&r.works_at));
            } else if r.seconds > 0 {
                v.push(format!("started {} ago", time_words(r.seconds)));
            }
        }
        _ => {}
    }
    // The model and how full its context is belong here once the runner
    // records them for a round.
    v.push(tokens);
    v.push(runs_words(r.runs));
    v.retain(|f| !f.is_empty());
    let all = v.join(g.p.dot());
    match r.repo.split_once('/') {
        Some((owner, _)) if width(&all) > w => all[owner.len() + 1..].to_string(),
        _ => all,
    }
}

/// What the person can answer now, as keys.
fn answers(r: &Row, g: &Page, w: usize) -> Option<Line> {
    let keys: Vec<Hint> = keys_for(Some(r), g.asks)
        .into_iter()
        .take_while(|(k, _)| matches!(*k, "y" | "w" | "n" | "s" | "c" | "t" | "g"))
        .take(3)
        .collect();
    let asks = matches!(r.stage, Stage::NeedsYou | Stage::WithYou);
    // All the answers, in fewer words where there is little room.
    let l = hints(&[], &keys, w);
    let few: Vec<Hint> = keys
        .iter()
        .map(|(k, what)| match *what {
            "allow once" => (*k, "once"),
            "always allow" => (*k, "always"),
            "tell it something" => (*k, "tell it"),
            _ => (*k, *what),
        })
        .collect();
    (asks && !keys.is_empty()).then(|| {
        if l.width() <= w {
            l
        } else {
            hints(&[], &few, w)
        }
    })
}

/// The questions a run asks the person: why each matters and the answers it
/// found itself.
fn asked(r: &Row, w: usize, p: &Paint) -> Vec<Line> {
    let mut out = Vec::new();
    if r.stage != Stage::NeedsYou {
        return out;
    }
    let room = w.saturating_sub(5).clamp(8, READS);
    let clean = |t: &str| crate::style::clean(t).trim().to_string();
    let says = clean(&r.said.words).to_lowercase();
    for q in &r.questions {
        let mut lines = Vec::new();
        let ask = clean(&q.question);
        // A single one is the run's own sentence already.
        if r.questions.len() > 1 || !says.contains(&ask.to_lowercase()) {
            lines.extend(
                wrap(&ask, room)
                    .into_iter()
                    .map(|l| Line::new().to(3).text(l)),
            );
        }
        for t in [clean(&q.why), clean(&q.changes)] {
            if !t.is_empty() {
                lines.extend(wrap(&t, room).into_iter().map(|l| Line::new().to(3).dim(l)));
            }
        }
        for s in &q.suggestions {
            for (i, l) in wrap(&clean(s), room - 2).into_iter().enumerate() {
                let m = if i == 0 { p.sym("·", "-") } else { "" };
                lines.push(Line::new().to(3).dim(m).to(5).text(l));
            }
        }
        if !lines.is_empty() {
            out.push(Line::new());
            out.extend(lines);
        }
    }
    out
}

/// What a run waits behind while this computer has no room: the runs that
/// have it and how far they are, and which tickets come before this one.
fn behind(r: &Row, g: &Page, w: usize) -> Vec<Line> {
    let slots = g.status.map_or(0, |s| s.slots as usize);
    let have: Vec<&Row> = g.rows.iter().filter(|h| h.since > 0).collect();
    let waits = |q: &Row| q.stage == Stage::Waiting && q.queued && q.works_at == "here";
    // Paused, offline and the like have a sentence of their own.
    let room = r.waits.contains("for room on");
    if !waits(r) || !room || slots == 0 || have.len() < slots {
        return Vec::new();
    }
    // Only CoderHelm knows the order: it passes over what can't start now.
    let mut first: Vec<&Row> = g
        .rows
        .iter()
        .filter(|q| waits(q) && q.turn > 0 && q.turn < r.turn)
        .collect();
    first.sort_by_key(|q| q.turn);
    let line = match r.turn as usize {
        0 => String::new(),
        1 => "Next in line".to_string(),
        n if first.len() == n - 1 => {
            let names: Vec<String> = first
                .iter()
                .map(|q| crate::style::clean(&q.ticket))
                .collect();
            format!("In line after {}", names.join(", "))
        }
        n => format!("In line after {}", some(n - 1, "other run", "other runs")),
    };
    let mut out: Vec<Line> = wrap(&line, w.saturating_sub(4).max(8))
        .into_iter()
        .filter(|l| !l.is_empty())
        .map(|l| Line::new().to(3).text(l))
        .collect();
    out.push(Line::new());
    out.push(Line::new().bold(" Running before it"));
    let side = &Page { w, wide: 0, ..*g };
    let tw = have.iter().map(|h| width(&h.ticket)).max().unwrap_or(0);
    let fold = Fold {
        side: true,
        more: 0,
    };
    for (i, h) in have.iter().enumerate() {
        if i > 0 {
            out.push(Line::new());
        }
        out.extend(active(h, false, tw, side, fold));
    }
    out
}

/// The picked run beside the list: how it stands, its plan, its newest
/// steps, on at most `h` lines.
fn detail(r: &Row, g: &Page, w: usize, h: usize) -> Vec<Line> {
    let p = &g.p;
    let title = crate::style::clean(&r.title);
    let name = format!("{}  {title}", crate::style::clean(&r.ticket));
    let mut out: Vec<Line> = wrap(name.trim(), w.saturating_sub(2).max(8))
        .into_iter()
        .take(3)
        .enumerate()
        .map(|(i, l)| {
            let l = Line::new().text(" ").bold(l);
            if i == 0 {
                l.link(&r.link)
            } else {
                l
            }
        })
        .collect();
    out.extend(stands(r, g).lines(3, w, p));
    if !r.reason.is_empty() && r.stage == Stage::Ended {
        let says = r.said.words.to_lowercase();
        if !says.contains(&r.reason.to_lowercase()) {
            for l in wrap(&upper_first(&r.reason), w.saturating_sub(4).max(8)) {
                out.push(Line::new().to(3).text(l));
            }
        }
    }
    for l in wrap(
        &facts(r, g, w.saturating_sub(4)),
        w.saturating_sub(4).max(8),
    ) {
        out.push(Line::new().to(3).dim(l));
    }
    if let Some(l) = answers(r, g, w.saturating_sub(2)) {
        out.push(Line::new());
        out.push(Line::new().text("  ").join(l));
    }
    out.extend(asked(r, w, p));
    out.extend(behind(r, g, w));
    let rest = h.saturating_sub(out.len() + 1);
    // The steps get a third of what is left, or all the plan leaves.
    let has_steps = !g.steps.is_empty() || g.doing.is_some();
    let least = if has_steps { (rest / 3).max(4) } else { 0 };
    let plan = plan_lines(r, w.saturating_sub(1), rest.saturating_sub(least), p);
    if !plan.is_empty() {
        out.push(Line::new());
        out.extend(plan);
    }
    let left = h.saturating_sub(out.len() + 2);
    if left == 0 {
        out.truncate(h);
        return out;
    }
    let steps = latest(r, g, w.saturating_sub(2), left);
    if !steps.is_empty() {
        out.push(Line::new());
        out.push(Line::new().bold(if r.stage == Stage::Ended {
            " Last steps"
        } else {
            " Latest steps"
        }));
        out.extend(steps.into_iter().map(|l| Line::new().text(" ").join(l)));
    } else if r.since > 0 {
        out.push(Line::new());
        out.push(Line::new().dim(" Nothing yet. Each step shows here as it happens."));
    }
    out.truncate(h);
    out
}

fn lower_first(s: &str) -> String {
    let word = s.split(' ').next().unwrap_or_default();
    let mut c = s.chars();
    match c.next() {
        // "CoderHelm", "CI": a name keeps its capital.
        Some(a) if !word.chars().skip(1).any(char::is_uppercase) => {
            a.to_lowercase().chain(c).collect()
        }
        _ => s.to_string(),
    }
}

/// How the list is laid out.
#[derive(Clone, Copy, Default)]
struct Fold {
    /// The picked run stands beside the list, in full.
    side: bool,
    /// Lines the picked run may take under its row.
    more: usize,
}

/// A run that goes on, waits or is with the person: what it is, how it
/// stands, how far it is.
fn active(r: &Row, on: bool, tw: usize, g: &Page, fold: Fold) -> Vec<Line> {
    let (w, p) = (g.inner(), &g.p);
    let s = stands(r, g);
    let time = match r.stage {
        Stage::Working if r.since > 0 => clock(r.seconds),
        Stage::Working if !r.logged => time_words(r.seconds),
        // One held here asks since it last did something.
        Stage::NeedsYou if r.since > 0 && r.heard > 0 => ago_words(r.heard, g.now),
        Stage::NeedsYou => ago_words(r.at, g.now),
        _ => String::new(),
    };
    let row = || mark(on, p);
    let mut out = vec![row()
        .join(s.mark.clone())
        .text(" ")
        .join(name(r, tw, w.saturating_sub(width(&time) + 5), on, p))
        .right(Line::new().dim(&time), w)];
    let room = w.saturating_sub(4).max(4);
    let under = |l: Line| row().to(3).join(l);
    if r.stage != Stage::Working {
        // What it waits for is never cut short of its sense.
        for l in wrap(&s.words, room).into_iter().take(3) {
            out.push(under(Line::new().tone(s.tone, l)));
        }
    } else {
        // The time stands on the row above.
        let words = if r.since > 0 { &r.said.words } else { &s.words };
        let mut l = Line::new().tone(r.said.tone, cut(words, room, p));
        if let Some((tone, t)) = &s.late {
            l = l.dim(p.dot()).tone(*tone, t);
        }
        let act = lower_first(&crate::style::clean(&r.action));
        // The newest step says it below, or beside.
        let told = on && (fold.side || fold.more > 2);
        let left = room.saturating_sub(l.width() + 3);
        if !act.is_empty() && !told && left >= 12 {
            l = l.dim(p.dot()).dim(cut(&act, left, p));
        }
        out.push(under(l.fit(room, p)));
    }
    if on && !fold.side {
        if let Some(l) = answers(r, g, room) {
            out.push(row().to(2).join(l));
        }
    }
    let open = on && !fold.side && fold.more > 2;
    if open && w >= 60 {
        let f = facts(r, g, room);
        if !f.is_empty() {
            out.push(under(Line::new().dim(cut(&f, room, p))));
        }
    }
    if has_bar(r) {
        let l = bar(r, p);
        let all = titles(&r.plan);
        let left = room.saturating_sub(l.width() + 2);
        let l = match task_now(r) {
            Some(i) if !open && !(on && fold.side) && left >= 12 => {
                l.text("  ").dim(cut(&all[i].what, left, p))
            }
            _ => l,
        };
        out.push(under(l));
        if let (true, Some(i)) = (open, task_now(r)) {
            let now = task_works(r);
            for (n, t) in all.iter().enumerate().skip(i).take(2) {
                let lines = task_lines(t, Some(r.plan[n].done), now == Some(n), room, 1, p);
                out.extend(lines.into_iter().map(under));
            }
        }
    }
    if open {
        // What the row, its facts and its two tasks left.
        let used = usize::from(w >= 60) + if has_bar(r) { 2 } else { 0 };
        let n = fold.more.saturating_sub(used + 1).min(12);
        let steps = latest(r, g, room, n);
        if n > 1 && !steps.is_empty() {
            out.push(under(Line::new().dim("Latest steps")));
        }
        out.extend(steps.into_iter().map(under));
    }
    out
}

fn sign(s: &Said, p: &Paint) -> Line {
    let (tone, m) = match s.tone {
        Tone::Good => (Tone::Good, good(p)),
        Tone::Bad => (Tone::Bad, bad(p)),
        Tone::Need => (Tone::Need, "?"),
        Tone::Run => (Tone::Run, p.sym("●", "*")),
        Tone::Text | Tone::Dim => (Tone::Dim, stopped(p)),
    };
    Line::new().tone(tone, m)
}

/// The columns of the runs that ended (or went on elsewhere): what came of
/// it, where, when, how long. Each is as wide as its widest word, 0 when it
/// isn't shown.
#[derive(Debug, Clone, Copy, Default)]
struct Columns {
    ticket: usize,
    title: usize,
    outcome: usize,
    say: Say,
    repo: usize,
    place: usize,
    ago: usize,
    time: usize,
    runs: usize,
    tokens: usize,
}

/// How much of what came of a run its row says.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Say {
    /// All of it: a list nobody picks from.
    Whole,
    /// What happened. Why comes under the picked one.
    #[default]
    Result,
    Short,
}

impl Say {
    /// The most columns a result takes before its short words do.
    const MOST: usize = 26;

    fn of(self, s: &Said) -> &str {
        let result = s.words.split(": ").next().unwrap_or_default();
        match self {
            Say::Whole => &s.words,
            Say::Result if width(result) <= Say::MOST => result,
            Say::Result | Say::Short => &s.short,
        }
    }
}

/// The place as a column says it.
fn place_short(place: &str) -> &str {
    match place {
        "" | "here" => "here",
        p => p,
    }
}

fn runs_words(n: usize) -> String {
    match n {
        0 | 1 => String::new(),
        n => format!("{n} runs"),
    }
}

/// When it ended, or how long it works so far.
fn when(r: &Row, now: i64) -> String {
    if r.group == Group::Working {
        time_words(r.seconds)
    } else {
        ago_words(r.at, now)
    }
}

fn how_long(r: &Row) -> String {
    if r.group == Group::Working {
        String::new()
    } else {
        time_words(r.seconds)
    }
}

impl Columns {
    /// What stands before the title.
    fn lead(&self) -> usize {
        3 + self.ticket + 2
    }

    /// The whole row with `title` columns for the title.
    fn row(&self, title: usize) -> usize {
        let rest = [
            self.repo,
            self.outcome,
            self.place,
            self.ago,
            self.time,
            self.runs,
            self.tokens,
        ];
        self.lead()
            + title
            + rest
                .iter()
                .filter(|c| **c > 0)
                .map(|c| c + 2)
                .sum::<usize>()
    }
}

/// Every column at the width its words need.
fn natural(rows: &[&Row], tw: usize, say: Say, now: i64, name: &dyn Fn(&str) -> String) -> Columns {
    let most = |f: &dyn Fn(&Row) -> usize| rows.iter().map(|r| f(r)).max().unwrap_or(0);
    let many = rows
        .iter()
        .any(|r| !r.repo.eq_ignore_ascii_case(&rows[0].repo));
    Columns {
        ticket: tw,
        title: most(&|r| {
            if r.earlier {
                0
            } else {
                width(&crate::style::clean(&r.title))
            }
        }),
        outcome: most(&|r| width(say.of(&r.said))),
        say,
        repo: if many {
            most(&|r| width(&name(&r.repo))).min(22)
        } else {
            0
        },
        place: most(&|r| width(place_short(&r.place))).min(16),
        ago: most(&|r| width(&when(r, now))),
        time: most(&|r| width(&how_long(r))),
        runs: most(&|r| width(&runs_words(r.runs))),
        tokens: most(&|r| width(&r.new_tokens())),
    }
}

/// The columns that fit in `w`. A title gets the room there is: the extras
/// go before it is cut much, and tokens before it is cut at all.
fn columns(
    rows: &[&Row],
    tw: usize,
    w: usize,
    say: Say,
    now: i64,
    name: &dyn Fn(&str) -> String,
) -> Columns {
    let mut c = natural(rows, tw, say, now, name);
    let title = c.title;
    if say == Say::Whole {
        c.outcome = c.outcome.min(w / 2);
    }
    if c.row(title) > w {
        c.tokens = 0;
    }
    if c.row(title) > w {
        c.repo = 0;
    }
    // "here" on every row says nothing a title wouldn't say better.
    if c.row(title) > w && rows.iter().all(|r| place_short(&r.place) == "here") {
        c.place = 0;
    }
    // Short words that leave the titles whole beat long ones that don't.
    let short = natural(rows, tw, Say::Short, now, name).outcome;
    if say == Say::Result && c.row(title) > w {
        let brief = Columns {
            outcome: short,
            say: Say::Short,
            ..c
        };
        for fits in [brief, Columns { time: 0, ..brief }] {
            if fits.row(title) <= w {
                c = fits;
                break;
            }
        }
    }
    let want = title.min((w * 2 / 5).max(24));
    if c.row(want) > w {
        c.time = 0;
    }
    if c.row(want) > w && say != Say::Short {
        if say == Say::Result {
            (c.outcome, c.say) = (short, Say::Short);
        } else {
            c.outcome = c.outcome.min(w / 3).max(short);
        }
    }
    if c.row(want) > w {
        c.place = 0;
    }
    if c.row(want) > w {
        c.runs = 0;
    }
    if c.row(want) > w {
        c.ago = 0;
    }
    // What is left on the narrowest: the ticket and what came of it.
    let least = title.min(12);
    if c.row(least) > w {
        c.outcome = c.outcome.saturating_sub(c.row(least) - w);
    }
    c.title = title.min(w.saturating_sub(c.row(0)));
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
    let mut l = mark(on, p);
    let title = if r.earlier {
        // Under its ticket's row, whose title it has.
        l = l.text("  ").to(c.lead());
        cut("earlier run", c.title, p)
    } else {
        let t = cut(&r.ticket, c.ticket, p);
        l = l.join(sign(&r.said, p)).text(" ");
        l = if on { l.bold(t) } else { l.text(t) };
        l = l.link(&r.link).to(c.lead());
        cut(&crate::style::clean(&r.title), c.title, p)
    };
    l = match (on, r.earlier) {
        (true, _) => l.bold(title),
        (_, true) => l.dim(title),
        _ => l.text(title),
    };
    let mut at = c.lead() + c.title;
    let mut col = |l: Line, w: usize| {
        let l = l.to(at + 2);
        at += 2 + w;
        l
    };
    if c.repo > 0 {
        l = col(l, c.repo).dim(cut(&name(&r.repo), c.repo, p));
    }
    if c.outcome > 0 {
        let tone = match r.said.tone {
            t @ (Tone::Bad | Tone::Need | Tone::Dim) => t,
            _ if r.earlier => Tone::Dim,
            _ => Tone::Text,
        };
        l = col(l, c.outcome).tone(tone, cut(c.say.of(&r.said), c.outcome, p));
        if !r.pr_url.is_empty() && r.said.words.starts_with("pull request") {
            l = l.link(&r.pr_url);
        }
    }
    if c.place > 0 {
        l = col(l, c.place).dim(cut(place_short(&r.place), c.place, p));
    }
    for (w, text) in [
        (c.ago, when(r, now)),
        (c.time, how_long(r)),
        (c.tokens, r.new_tokens()),
        (c.runs, runs_words(r.runs)),
    ] {
        if w > 0 {
            l = col(l, w).dim(pad_left(&text, w));
        }
    }
    l
}

/// Why the picked run ended as it did, in one line under it. Empty when its
/// row says all there is.
fn why_line(r: &Row, c: &Columns) -> String {
    let shown = c.say.of(&r.said);
    let why = if !r.reason.is_empty() {
        &r.reason
    } else if let Some((_, why)) = r.said.words.split_once(": ") {
        why
    } else if r.said.words.replace("pull request", "PR") != shown && r.said.words != shown {
        &r.said.words
    } else {
        return String::new();
    };
    if why == shown {
        return String::new();
    }
    let why = why.trim();
    match why.chars().next() {
        Some(a) => a.to_uppercase().chain(why.chars().skip(1)).collect(),
        None => String::new(),
    }
}

fn ticket_width(rows: &[Row]) -> usize {
    rows.iter()
        .map(|r| width(&r.ticket))
        .max()
        .unwrap_or(0)
        .clamp(4, 14)
}

fn some(n: usize, one: &str, more: &str) -> String {
    match n {
        1 => format!("1 {one}"),
        n => format!("{n} {more}"),
    }
}

/// With nothing running: whether this computer is ready, what waits, and
/// the key that starts a ticket.
fn idle(g: &Page) -> Vec<Line> {
    let (w, p) = (g.inner(), &g.p);
    let ready = machine_state(g.status, g.now).0 == Tone::Good;
    let of = |f: &dyn Fn(&Row) -> bool| g.rows.iter().filter(|r| !r.earlier && f(r)).count();
    let asks = of(&|r| r.stage == Stage::NeedsYou);
    let yours = of(&|r| r.stage == Stage::WithYou);
    let queued = of(&|r| r.stage == Stage::Waiting);
    let open: Vec<&Row> = g
        .rows
        .iter()
        .filter(|r| {
            !r.earlier
                && r.stage == Stage::Ended
                && !r.pr_url.is_empty()
                && matches!(r.status.as_str(), "completed" | "success")
        })
        .collect();
    let mut waits = Vec::new();
    if yours > 0 {
        waits.push(some(yours, "ticket is with you", "tickets are with you"));
    }
    if asks > 0 {
        waits.push(some(asks, "ticket needs you", "tickets need you"));
    }
    if queued > 0 {
        waits.push(some(queued, "run waits", "runs wait"));
    }
    if !open.is_empty() {
        let names: Vec<&str> = open.iter().take(3).map(|r| r.ticket.as_str()).collect();
        let more = if open.len() > 3 { " and more" } else { "" };
        waits.push(format!(
            "{}: {}{more}",
            some(
                open.len(),
                "pull request to review",
                "pull requests to review"
            ),
            names.join(", ")
        ));
    }
    let mut out = vec![Line::new()];
    let mut say = |t: &str, tone: Tone| {
        for l in wrap(t, w.saturating_sub(2)) {
            out.push(Line::new().text(" ").tone(tone, l));
        }
    };
    let first = match (ready, waits.is_empty()) {
        (true, true) => {
            let mut h = here().to_string();
            h.replace_range(..1, "T");
            format!("{h} is ready. Nothing is running and nothing waits for you.")
        }
        (true, false) => format!("Nothing is running, and {} is ready.", here()),
        (false, _) => "Nothing is running.".to_string(),
    };
    say(&first, Tone::Text);
    if !waits.is_empty() {
        say(&waits.join(p.dot()), Tone::Text);
    }
    if g.rows.is_empty() {
        say(
            "No tickets have run here yet. Assign one to yourself with the coderhelm label, or start one here.",
            Tone::Dim,
        );
    }
    if ready {
        out.push(Line::new().text(" ").bold("+").dim(" start a ticket"));
    }
    out
}

/// Whether a run has one line among the recent ones: it ended, or it is an
/// earlier one of the ticket above it.
fn over(r: &Row) -> bool {
    r.stage == Stage::Ended || r.earlier
}

/// The runs, grouped, and where each one's lines are.
fn list_body(g: &Page, fold: Fold) -> (Vec<Line>, Vec<(usize, usize)>) {
    let (w, p) = (g.inner(), &g.p);
    let mut at: Vec<(usize, usize)> = Vec::new();
    // Something works, waits or asks: that comes first.
    let mut out = if g.rows.iter().any(|r| !over(r)) {
        Vec::new()
    } else {
        idle(g)
    };
    let tw = ticket_width(g.rows);
    let names = repo_names(g.rows);
    let ends: Vec<&Row> = g.rows.iter().filter(|r| over(r)).collect();
    let cols = (!ends.is_empty()).then(|| columns(&ends, tw, w, Say::Result, g.now, &names));
    let section = |r: &Row| match r.stage {
        _ if over(r) => ("Recent", Tone::Text),
        Stage::WithYou => ("With you", Tone::Run),
        Stage::NeedsYou => ("Needs you", Tone::Need),
        Stage::Waiting => ("Waiting", Tone::Dim),
        _ => ("Running", Tone::Run),
    };
    let mut last = "";
    for r in g.rows {
        let (title, tone) = section(r);
        if !r.earlier {
            if title != last {
                out.push(Line::new());
                let head = Line::new().text(" ").bold(title);
                let n = g
                    .rows
                    .iter()
                    .filter(|x| !x.earlier && section(x).0 == title);
                out.push(if over(r) {
                    head
                } else {
                    head.tone(tone, format!("  {}", n.count()))
                });
            } else if !over(r) {
                out.push(Line::new());
            }
            last = title;
        }
        let on = r.run_id == g.picked;
        let from = out.len();
        match &cols {
            Some(c) if over(r) => {
                out.push(ended(r, on, c, g.now, &names, p));
                let why = if on && !fold.side {
                    why_line(r, c)
                } else {
                    String::new()
                };
                if !why.is_empty() {
                    let l = mark(true, p).to(c.lead());
                    let room = w.saturating_sub(c.lead());
                    out.push(l.dim(cut(&why, room, p)));
                }
            }
            _ => out.extend(active(r, on, tw, g, fold)),
        }
        at.push((from, out.len()));
    }
    (out, at)
}

/// The columns the list needs to show each title whole, tokens aside.
fn list_width(g: &Page) -> usize {
    let ends: Vec<&Row> = g.rows.iter().filter(|r| over(r)).collect();
    if ends.is_empty() {
        return 0;
    }
    let names = repo_names(g.rows);
    let mut c = natural(&ends, ticket_width(g.rows), Say::Result, g.now, &names);
    c.tokens = 0;
    c.row(c.title)
}

const LIST_LAST: [Hint; 2] = [("?", "all keys"), ("q", "quit")];

/// How wide the list is with the picked run beside it, 0 when there is only
/// room for the list.
fn list_beside(w: usize, h: usize) -> usize {
    let w = w.saturating_sub(1);
    if w >= TWO_PANES.0 && h >= TWO_PANES.1 {
        (w * 2 / 5).clamp(50, 80)
    } else {
        0
    }
}

/// A rule that meets the line between the two sides at column `at`.
fn rule_at(w: usize, at: usize, meets: &str, p: &Paint) -> Line {
    let line = p.sym("─", "-");
    Line::new().dim(format!(
        "{}{meets}{}",
        line.repeat(at),
        line.repeat(w.saturating_sub(at + 1))
    ))
}

/// `coderhelm watch`: the machine, its runs and the keys that work now. On
/// a wide window the picked run stands beside the list.
pub fn list_page(g: &Page) -> Vec<Line> {
    let picked = g.rows.iter().position(|r| r.run_id == g.picked);
    let at = match picked {
        Some(_) => list_beside(g.w, g.h),
        None => 0,
    };
    let g = &Page {
        wide: if at > 0 {
            g.w.saturating_sub(1)
        } else {
            list_width(g)
        },
        ..*g
    };
    let mut keys = keys_for(picked.map(|i| &g.rows[i]), g.asks);
    keys.truncate(FEW);
    keys.push(("tab", "tickets"));
    let (mut head, mut foot) = (header(g), footer(g, &keys, &LIST_LAST));
    let room = g.h.saturating_sub(head.len() + foot.len());
    // The first run shows with its heading above it, when both fit.
    let see = |at: &[(usize, usize)]| {
        let first = at.first().copied().unwrap_or((0, 0));
        match picked {
            Some(0) | None if first.1 <= room => (0, first.1),
            i => at.get(i.unwrap_or(0)).copied().unwrap_or((0, 0)),
        }
    };
    if let (Some(i), true) = (picked, at > 0) {
        let left = Page {
            // One column stays free before the line between them.
            w: at,
            wide: 0,
            ..*g
        };
        let fold = Fold {
            side: true,
            more: 0,
        };
        let (body, spans) = list_body(&left, fold);
        let list = scrolled(body, see(&spans), room, &g.p);
        let (w, p) = (g.inner(), &g.p);
        let run = detail(&g.rows[i], g, w.saturating_sub(at + 2), room);
        let body = list
            .into_iter()
            .enumerate()
            .map(|(i, l)| {
                l.fit(at, p)
                    .to(at)
                    .dim(p.sym("│", "|"))
                    .join(run.get(i).cloned().unwrap_or_default())
            })
            .collect();
        if let Some(l) = head.last_mut() {
            *l = rule_at(w, at, p.sym("┬", "+"), p);
        }
        foot[0] = rule_at(w, at, p.sym("┴", "+"), p);
        return assemble(g, head, body, (0, 1), foot);
    }
    let (mut body, mut spans) = list_body(g, Fold::default());
    // The picked run takes the lines the list leaves.
    let more = room.saturating_sub(body.len());
    if more > 2 {
        (body, spans) = list_body(g, Fold { side: false, more });
    }
    assemble(g, head, body, see(&spans), foot)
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

fn upper_first(s: &str) -> String {
    let mut c = s.chars();
    match c.next() {
        Some(a) => a.to_uppercase().chain(c).collect(),
        None => String::new(),
    }
}

/// "1 commit(s)" as one commit, "4 proof item(s)" as items.
fn counted(t: &str) -> String {
    let words: Vec<&str> = t.split(' ').collect();
    let one = |i: usize| {
        let before = &words[i.saturating_sub(2)..i];
        before
            .iter()
            .rfind(|w| w.parse::<u64>().is_ok())
            .is_some_and(|n| *n == "1")
    };
    let said = words.iter().enumerate();
    said.map(|(i, w)| w.replace("(s)", if one(i) { "" } else { "s" }))
        .collect::<Vec<_>>()
        .join(" ")
}

/// A word of a log line as a person says it: a moment in this computer's
/// own time, a tool by what it is called.
fn word_here(w: &str) -> String {
    if let Some(r) = w.strip_prefix("mcp__") {
        let (server, tool) = r.split_once("__").unwrap_or(("", r));
        let tool = tool.replace('_', " ");
        return match server {
            "" => tool,
            "coderhelm" => format!("CoderHelm's {tool}"),
            s => format!("{tool} of {s}"),
        };
    }
    let end = w.trim_end_matches(['.', ',', ';', ')']);
    match chrono::DateTime::parse_from_rfc3339(end) {
        Ok(t) => {
            let t = t.with_timezone(&chrono::Local).format("%b %-d, %H:%M");
            format!("{t}{}", &w[end.len()..])
        }
        Err(_) => w.to_string(),
    }
}

/// A log line's words for a person: the mark beside it says whether it
/// passed, a plan task is named by its title, and what only the runner
/// needs (which round, the reason's code) stays in the file.
fn plainly(text: &str, plan: &[Task]) -> String {
    // Nothing was counted: only that it failed is known.
    let none = ": 0 passed, 0 failed, 0 skipped (failed)";
    let mut t = text
        .trim_start()
        .replace(none, " failed")
        .replace(" (exit 0)", "")
        .replace(" (failed)", "")
        .replace(", 0 skipped", "")
        .replace(", notallowed", "")
        .replace(": CoderHelm answered accepted", "")
        .replace(" 1 files", " 1 file");
    if t.contains("(s)") {
        t = counted(&t);
    }
    if t.starts_with("tests ") {
        t = upper_first(&t);
    }
    if t.contains("mcp__") || t.contains("Z") {
        t = t.split(' ').map(word_here).collect::<Vec<_>>().join(" ");
    }
    if let Some(i) = t.rfind(" (R-") {
        if t.ends_with(')') {
            t.truncate(i);
        }
    }
    if let Some(r) = t.strip_prefix("The round ended: ") {
        return upper_first(r);
    }
    if let Some((_, r)) = t
        .strip_prefix("Round ")
        .and_then(|r| r.split_once(" started on this machine: "))
    {
        let (what, tasks) = r.split_once(',').unwrap_or((r, ""));
        let what = format!("{} on {}", upper_first(what), here());
        return if tasks.is_empty() {
            what
        } else {
            format!("{what},{tasks}")
        };
    }
    if let Some(r) = t.strip_prefix("Claude Code ") {
        if let Some((_, m)) = r.split_once(" started") {
            let m = m.trim_start_matches(", model ");
            return if m.is_empty() {
                "Claude started".into()
            } else {
                format!("Claude started ({m})")
            };
        }
    }
    let Some((id, rest)) = t.strip_prefix("Plan task ").and_then(|r| r.split_once(' ')) else {
        return t;
    };
    match plan.iter().find(|p| p.id == id) {
        Some(p) if !rest.contains(':') => {
            format!("Task {id} {rest}: {}", plain::title(&p.title).what)
        }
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
        "prep" => (Tone::Dim, dot, Tone::Dim, t),
        "start" => (Tone::Dim, dot, Tone::Text, t),
        "end" if t.contains("failed") || t.contains("couldn't") => {
            (Tone::Bad, bad, Tone::Bad, upper_first(&t))
        }
        "end" => (Tone::Good, good, Tone::Text, t),
        // "run_check: It passed": the tool's name in words.
        "tool" => {
            let named = t.split_once(": ").filter(|(n, _)| {
                n.contains('_') && n.chars().all(|c| c.is_ascii_lowercase() || c == '_')
            });
            let t = match named {
                Some((n, rest)) => {
                    let name = upper_first(&n.replace('_', " "));
                    let name = name
                        .strip_prefix("Ci ")
                        .map_or(name.clone(), |r| format!("CI {r}"));
                    format!("{name}: {rest}")
                }
                None => t,
            };
            (Tone::Dim, dot, Tone::Dim, t)
        }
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
            item: None,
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
    let mut facts = vec![r.repo.clone()];
    if r.since == 0 {
        facts.push(ago_words(r.at, now));
    }
    facts.push(time_words(r.seconds));
    facts.push(r.new_tokens());
    facts.retain(|f| !f.is_empty());
    out.push(
        Line::new()
            .text(" ")
            .join(sign(&r.said, p))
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

/// How steps are laid out.
pub struct How<'a> {
    pub w: usize,
    pub plan: &'a [Task],
    /// The steps opened by hand ([`Entry::id`]).
    pub open: &'a HashSet<String>,
    /// Every step is open.
    pub all: bool,
    /// Each step says when.
    pub times: bool,
    /// The run goes on: what is being prepared isn't over.
    pub live: bool,
}

/// Steps as lines, and where each one's are.
#[derive(Debug, Default)]
pub struct Laid {
    pub lines: Vec<Line>,
    pub spans: Vec<(usize, usize)>,
    pub ids: Vec<String>,
    /// Whether opening it shows more (or closing it, less).
    pub opens: Vec<bool>,
}

/// The widest Claude's own sentences get, to stay easy to read.
const READS: usize = 110;
/// The most lines an opened step takes.
const OPEN_LINES: usize = 200;

fn secs_between(a: &str, b: &str) -> Option<u64> {
    let t = |s: &str| chrono::DateTime::parse_from_rfc3339(s).ok();
    u64::try_from((t(b)? - t(a)?).num_seconds()).ok()
}

/// Lays `entries` out.
pub fn lay(entries: &[Entry], how: &How, p: &Paint) -> Laid {
    let mut out = Laid::default();
    let mut apart = false;
    let said = entries
        .iter()
        .rposition(|e| matches!(e.item.as_deref(), Some(i) if matches!(i.what, What::Said(_))));
    for (n, e) in entries.iter().enumerate() {
        let next = entries.get(n + 1);
        if e.kind == "prep" && next.is_none() && how.live {
            // It is what goes on now, said below the steps.
            continue;
        }
        let id = e.id();
        // A file Claude read opens only by itself: a log of whole files says
        // less than their names.
        let read = matches!(e.item.as_deref().map(|i| &i.what),
            Some(What::Tool { verb, .. }) if verb == "Read");
        let open = how.open.contains(&id) || (how.all && !read);
        let (lines, opens) = match &e.item {
            Some(i) => item_lines(i, open, said == Some(n), how, p),
            None => {
                let mut e = e.clone();
                if e.kind == "prep" {
                    let took = next.and_then(|n| secs_between(&e.at, &n.at)).unwrap_or(0);
                    if took > 0 {
                        e.text = format!("{}, {}", e.text, clock(took));
                    }
                }
                (
                    if how.times {
                        entry_lines(&e, how.plan, how.w, p)
                    } else {
                        said_here(&e, how, p)
                    },
                    false,
                )
            }
        };
        // Claude's own words stand apart from what it did.
        let talks = matches!(
            e.item.as_deref(),
            Some(Item {
                what: What::Said(_),
                ..
            })
        ) || matches!(e.kind.as_str(), "said" | "answer" | "end");
        if (talks || apart) && !out.lines.is_empty() {
            out.lines.push(Line::new());
        }
        apart = talks;
        let from = out.lines.len();
        out.lines.extend(lines);
        out.spans.push((from, out.lines.len()));
        out.ids.push(id);
        out.opens.push(opens);
    }
    out
}

/// A line of the run's own log among Claude's steps.
fn said_here(e: &Entry, how: &How, p: &Paint) -> Vec<Line> {
    let (mt, m, tt, words) = log_words(&e.kind, &crate::style::clean(&e.text), how.plan, p);
    wrap(&words, how.w.saturating_sub(4).clamp(12, READS))
        .into_iter()
        .enumerate()
        .map(|(i, t)| {
            let l = Line::new().text(" ");
            if i == 0 { l.tone(mt, m) } else { l }.to(3).tone(tt, t)
        })
        .collect()
}

/// Claude writes markdown; the marks that only style it go.
fn unmarked(l: &str) -> (bool, String) {
    let t = l.trim_start();
    let head = t.starts_with('#') && t.trim_start_matches('#').starts_with(' ');
    let t = if head {
        t.trim_start_matches('#').trim_start().to_string()
    } else {
        l.to_string()
    };
    (head, t.replace("**", "").replace('`', ""))
}

/// How many lines of a step that isn't opened show, by what it is.
fn keeps(verb: &str, state: State) -> usize {
    match (verb, state) {
        ("To do list", _) => 12,
        ("Edit", State::Running | State::Done) => 4,
        ("Write", State::Running | State::Done) => 2,
        ("Run", State::Failed) => 6,
        // What went well is said by its result.
        ("Run", State::Done | State::Stopped) => 0,
        ("Run", State::Running) => 3,
        ("Helper", _) => 3,
        (_, State::Failed) => 3,
        _ => 0,
    }
}

fn item_lines(i: &Item, open: bool, newest: bool, how: &How, p: &Paint) -> (Vec<Line>, bool) {
    // " ● words", or " 12:34:56 ● words" where each step says when.
    let time = if !how.times {
        String::new()
    } else if how.w >= 56 {
        format!("{} ", hms(&i.at))
    } else {
        format!("{} ", &hms(&i.at)[..5])
    };
    let at = 3 + width(&time);
    let room = how.w.saturating_sub(at + 1).max(8);
    let lead = |tone, m: &str| Line::new().text(" ").dim(&time).tone(tone, m).to(at);
    let more = |n: usize| {
        Line::new()
            .to(at)
            .dim(format!("{} {}", p.sym("…", "..."), count(n, "more line")))
    };
    match &i.what {
        What::Said(t) => {
            let mut out: Vec<Line> = Vec::new();
            let (mut code, mut data, mut page) = (false, false, false);
            for l in t.lines() {
                if let Some(of) = l.trim_start().strip_prefix("```") {
                    // A plan comes as documents, each whole in a fence
                    // ("```design.md"): words all the same, under its name.
                    // What a program reads beside them isn't shown.
                    let of = of.trim();
                    let doc = of.strip_suffix(".md");
                    if code || data {
                        (code, data) = (false, false);
                    } else if let Some(name) = doc {
                        if !out.is_empty() {
                            out.push(Line::new());
                        }
                        out.push(
                            if out.is_empty() {
                                lead(Tone::Text, p.sym("●", "*"))
                            } else {
                                Line::new().to(at)
                            }
                            .bold(upper_first(&name.replace('_', " "))),
                        );
                        page = true;
                    } else if of == "fix_locations" {
                        data = true;
                    } else if matches!(of, "markdown" | "md") || (of.is_empty() && out.is_empty()) {
                        page = true;
                    } else if of.is_empty() && page {
                        page = false;
                    } else {
                        code = true;
                    }
                    continue;
                }
                if data {
                    continue;
                }
                let (head, l) = if code {
                    (false, l.to_string())
                } else {
                    unmarked(l)
                };
                // What continues a list item stays under it.
                let pad = l.len() - l.trim_start().len();
                let hang = pad
                    + if l.trim_start().starts_with("- ") || l.trim_start().starts_with("* ") {
                        2
                    } else {
                        0
                    };
                let hang = hang.min(room / 3);
                let parts = wrap(l.trim_start(), room.min(READS).saturating_sub(hang).max(8));
                let parts = if parts.is_empty() {
                    vec![String::new()]
                } else {
                    parts
                };
                for (n, t) in parts.into_iter().enumerate() {
                    let line = if out.is_empty() {
                        lead(Tone::Text, p.sym("●", "*"))
                    } else {
                        Line::new().to(at)
                    };
                    let line = line.to(at + if n == 0 { pad.min(room / 3) } else { hang });
                    out.push(match (code, head) {
                        (true, _) => line.dim(t),
                        (_, true) => line.bold(t),
                        _ => line.text(t),
                    });
                }
            }
            // One empty line at most between two paragraphs.
            out.dedup_by(|a, b| a.is_empty() && b.is_empty());
            // Its newest words are what a person looks for; older ones only
            // say what they were about.
            let short = if newest { 24 } else { 6 };
            let long = out.len() > short + 2;
            if long && !open {
                let n = out.len() - short;
                out.truncate(short);
                out.push(more(n));
            }
            (out, long)
        }
        What::Note(s, t) => {
            let (tone, m) = match s {
                State::Failed => (Tone::Bad, p.sym("✗", "x")),
                _ => (Tone::Dim, p.sym("·", "-")),
            };
            let out = wrap(t, room.min(READS))
                .into_iter()
                .enumerate()
                .map(|(n, t)| {
                    if n == 0 {
                        lead(tone, m)
                    } else {
                        Line::new().to(at)
                    }
                    .tone(tone, t)
                })
                .collect();
            (out, false)
        }
        What::Tool {
            verb,
            on,
            state,
            short,
            lines,
            tail,
            cut: gone,
            full,
        } => {
            let (tone, m) = step_mark(*state, p);
            // How much there is to open, where nothing else says it.
            let count = match (verb.as_str(), *state) {
                ("Run", State::Done) if short.is_empty() && !open && !lines.is_empty() => {
                    count(lines.len() + gone, "line")
                }
                (_, State::Stopped) if short.is_empty() => "didn't finish".into(),
                _ => String::new(),
            };
            let short = if short.is_empty() { &count } else { short };
            // A command Claude put in words is those words.
            let said = !full.is_empty();
            let head = if said {
                lead(tone, m)
            } else {
                lead(tone, m)
                    .bold(verb)
                    .text(if on.is_empty() { "" } else { " " })
            };
            let left = how
                .w
                .saturating_sub(head.width() + width(short) + if short.is_empty() { 1 } else { 3 });
            let whole = width(on) <= left;
            let mut out = Vec::new();
            let on1 = cut(on, left.max(4), p);
            let first = if said { head.bold(on1) } else { head.text(on1) };
            out.push(if short.is_empty() {
                first
            } else {
                let t = if *state == State::Failed {
                    Tone::Bad
                } else {
                    Tone::Dim
                };
                first.text("  ").tone(t, short)
            });
            // The whole command, once it is open.
            if open && (said || !whole) {
                for l in wrap(if said { full } else { on }, room) {
                    out.push(Line::new().to(at).dim(l));
                }
            }
            let keep = if open {
                OPEN_LINES
            } else {
                keeps(verb, *state)
            };
            let shown: &[Under] = if lines.len() <= keep {
                lines
            } else if *tail {
                &lines[lines.len() - keep..]
            } else {
                &lines[..keep]
            };
            let hidden = lines.len() - shown.len() + if open { *gone } else { 0 };
            let hides = said || !whole || lines.len() > keep || open;
            if hidden > 0 && *tail && keep > 0 {
                out.push(more(hidden));
            }
            for l in shown {
                let l0 = Line::new().to(at);
                match l {
                    Under::Text(t) if open => {
                        // Code keeps its indents, on a wrapped line too.
                        let pad = (t.len() - t.trim_start().len()).min(room / 2);
                        let parts = wrap(t.trim_start(), room - pad);
                        out.extend(parts.into_iter().map(|t| Line::new().to(at + pad).dim(t)));
                    }
                    Under::Text(t) => out.push(l0.dim(t).fit(how.w, p)),
                    Under::Added(t) => {
                        out.push(l0.tone(Tone::Good, format!("+ {t}")).fit(how.w, p))
                    }
                    Under::Removed(t) => {
                        out.push(l0.tone(Tone::Bad, format!("- {t}")).fit(how.w, p))
                    }
                    Under::Todo(t, state, now) => {
                        let l = match (state, now) {
                            (State::Done, _) => l0.tone(Tone::Good, good(p)).text(" ").dim(t),
                            (_, true) => l0.strong(Tone::Run, at_work(p)).text(" ").bold(t),
                            _ => l0.dim(to_do(p)).text(" ").text(t),
                        };
                        out.push(l.fit(how.w, p))
                    }
                }
            }
            if hidden > 0 && !*tail && keep > 0 {
                out.push(more(hidden));
            }
            (out, hides && (!lines.is_empty() || !whole))
        }
    }
}

fn count(n: usize, one: &str) -> String {
    format!("{n} {one}{}", if n == 1 { "" } else { "s" })
}

/// A run's steps on its page.
pub struct Steps<'a> {
    pub laid: &'a Laid,
    /// The first line shown; `None` follows the newest.
    pub top: Option<usize>,
    pub picked: Option<usize>,
    pub all: bool,
}

const RUN_LAST: [Hint; 2] = [("esc", "back"), ("?", "all keys")];

/// Columns of the plan beside the steps, 0 when it is above them.
fn plan_width(w: usize, r: &Row) -> usize {
    let w = w.saturating_sub(1);
    if w >= SIDE_BY_SIDE && !r.plan.is_empty() {
        (w * 2 / 5).clamp(40, 72)
    } else {
        0
    }
}

/// How wide a run's steps are on its page.
pub fn steps_width(w: usize, r: &Row) -> usize {
    let all = w.saturating_sub(1).max(1);
    match plan_width(w, r) {
        0 => all,
        n => all - n - 2,
    }
}

/// The part of `laid` on `h` lines, with the picked step's mark.
fn window(
    laid: &Laid,
    top: Option<usize>,
    picked: Option<usize>,
    h: usize,
    p: &Paint,
) -> Vec<Line> {
    let last = laid.lines.len().saturating_sub(h);
    let top = top.unwrap_or(last).min(last);
    let on = picked.and_then(|i| laid.spans.get(i)).copied();
    laid.lines
        .iter()
        .enumerate()
        .skip(top)
        .take(h)
        .map(|(i, l)| match on {
            Some((a, b)) if (a..b).contains(&i) => l.clone().marked(mark(true, p)),
            _ => l.clone(),
        })
        .collect()
}

/// One run: what it does, step by step, and its plan. Answers the page and
/// how many lines its steps have.
pub fn run_page(g: &Page, r: &Row, s: &Steps) -> (Vec<Line>, usize) {
    let g = &Page {
        wide: g.w.saturating_sub(1),
        ..*g
    };
    let (w, p) = (g.inner(), &g.p);
    let secs = match r.stage {
        _ if r.seconds == 0 => String::new(),
        Stage::Working if r.since > 0 => clock(r.seconds),
        _ => time_words(r.seconds),
    };
    let facts = facts(r, g, w.saturating_sub(4));
    let mut how = stands(r, g).lines(3, w, p);
    // Once is enough: where its state or the facts have a time, it is that.
    let timed = r.stage == Stage::Ended
        || (r.stage == Stage::Working && r.since == 0 && !r.logged)
        || how.iter().any(|l| l.plain().contains(" for "));
    let secs = if timed { String::new() } else { secs };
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
        .right(Line::new().text(&secs), w)];
    // How it goes and, when they fit, the facts on the same line.
    match how.as_slice() {
        [one] if !facts.is_empty() && one.width() + width(&facts) + 3 <= w => {
            head.push(how.remove(0).dim(p.dot()).dim(facts));
        }
        _ => {
            head.append(&mut how);
            head.extend(
                wrap(&facts, w.saturating_sub(4).max(8))
                    .into_iter()
                    .take(2)
                    .map(|l| Line::new().to(3).dim(l)),
            );
        }
    }
    head.push(rule(w, p));

    let mut keys: Vec<Hint> = Vec::new();
    if !s.laid.spans.is_empty() {
        keys.push(("up down", "pick"));
    }
    if s.laid.opens.iter().any(|o| *o) {
        keys.push(("enter", "open"));
        keys.push(("e", if s.all { "close all" } else { "open all" }));
    }
    // A question to the person comes before how to look around.
    let of_run = keys_for(Some(r), g.asks)
        .into_iter()
        .filter(|(k, _)| *k != "enter");
    let keys: Vec<Hint> = if r.group == Group::NeedsYou {
        of_run.take(FEW).chain(keys).collect()
    } else {
        keys.into_iter().chain(of_run.take(FEW - 1)).collect()
    };
    let foot = footer(g, &keys, &RUN_LAST);
    let room = g.h.saturating_sub(head.len() + foot.len());
    let pw = plan_width(g.w, r);
    let plan = plan_lines(
        r,
        if pw > 0 { pw } else { w },
        if pw > 0 {
            room
        } else {
            (room / 3).clamp(2, 10)
        },
        p,
    );
    let above = if pw > 0 || plan.is_empty() {
        0
    } else {
        plan.len() + 1
    };
    let lw = steps_width(g.w, r);
    let area = room.saturating_sub(above);
    // What goes on now stands under the newest step, or at the bottom.
    let total = s.laid.lines.len();
    let below = |h: usize| {
        s.top
            .map_or(0, |t| total.saturating_sub(t.min(total) + h.max(1)))
    };
    let h = if g.doing.is_some() || below(area) > 0 {
        area.saturating_sub(2)
    } else {
        area
    }
    .max(1);
    // The step that goes on is the line below, not both.
    let twice = g.doing.is_some()
        && s.top.is_none()
        && s.laid.spans.last().is_some_and(|(a, b)| b - a == 1)
        && s.picked.is_none_or(|i| i + 1 != s.laid.spans.len())
        && matches!(
            g.steps.last().and_then(|e| e.item.as_deref()),
            Some(Item {
                what: What::Tool {
                    state: State::Running,
                    ..
                },
                ..
            })
        );
    let mut steps = window(s.laid, s.top, s.picked, h + usize::from(twice), p);
    if twice {
        steps.pop();
    }
    if steps.is_empty() && g.doing.is_none() {
        for l in wrap(
            if r.state == "awaiting_start" {
                "It hasn't started."
            } else if r.since > 0 {
                "Nothing yet. Each step shows here as it happens."
            } else {
                "This run's steps aren't kept here. Open its page to read them."
            },
            lw.saturating_sub(2),
        ) {
            steps.push(Line::new().text(" ").dim(l));
        }
    }
    let below = below(h);
    if g.doing.is_some() || below > 0 {
        if !steps.is_empty() {
            steps.push(Line::new());
        }
        let newer = if below > 0 {
            Line::new().dim(format!("{below} more below, G follows"))
        } else {
            Line::new()
        };
        let room = lw.saturating_sub(newer.width() + 3);
        let l = Line::new()
            .text(" ")
            .join(now_line(r, g, room).unwrap_or_default());
        steps.push(l.right(newer, lw));
    }
    let body: Vec<Line> = if pw > 0 {
        (0..room)
            .map(|i| {
                steps
                    .get(i)
                    .cloned()
                    .unwrap_or_default()
                    .fit(lw, p)
                    .to(lw)
                    .dim(p.sym("│", "|"))
                    .join(plan.get(i).cloned().unwrap_or_default())
            })
            .collect()
    } else {
        let gap = (above > 0).then(|| rule(w, p));
        plan.into_iter().chain(gap).chain(steps).collect()
    };
    let n = body.len();
    (assemble(g, head, body, (0, n.min(1)), foot), h)
}

/// A run's whole log: every step open, with its time, on the full height.
/// Answers the page and how many lines the log has on it.
pub fn log_page(
    g: &Page,
    r: &Row,
    laid: &Laid,
    top: Option<usize>,
    find: &str,
) -> (Vec<Line>, usize) {
    let (w, p) = (g.inner(), &g.p);
    let keys: Vec<Hint> = [
        ("up down", "scroll"),
        ("space", "page"),
        ("/", "find"),
        ("n", "next"),
        ("g", "first"),
        ("G", "newest"),
        ("L", "copy link"),
    ]
    .into_iter()
    .filter(|(k, _)| *k != "n" || !find.is_empty())
    .collect();
    let foot = footer(g, &keys, &[("esc", "back")]);
    let h = g.h.saturating_sub(2 + foot.len()).max(1);
    let total = laid.lines.len();
    let last = total.saturating_sub(h);
    let at = top.unwrap_or(last).min(last);
    let place = if total <= h {
        String::new()
    } else if top.is_none() && r.since > 0 {
        "live".into()
    } else {
        format!("{} to {} of {total}", at + 1, (at + h).min(total))
    };
    let title = Line::new().text(" ").bold(&r.ticket).link(&r.link);
    let head = vec![
        title
            .text("  Log")
            .dim(format!(
                "  {}",
                cut(
                    &crate::style::clean(&r.title),
                    w.saturating_sub(width(&r.ticket) + width(&place) + 12),
                    p
                )
            ))
            .right(Line::new().dim(place), w),
        rule(w, p),
    ];
    let mut body: Vec<Line> = window(laid, top, None, h, p)
        .into_iter()
        .map(|l| l.found(find))
        .collect();
    if body.is_empty() {
        body.push(Line::new().text(" ").dim("Nothing in this log yet."));
    }
    (assemble(g, head, body, (0, 1), foot), h)
}

// ── Help ───────────────────────────────────────────────────────────────

/// Every key, by what it is for.
pub const HELP: [(&str, &[Hint]); 3] = [
    (
        "Move",
        &[
            ("up, down", "pick a run, or a step inside one (j, k)"),
            ("enter", "look inside a run; open a step there"),
            (
                "e",
                "a ticket's earlier runs; inside a run, open every step",
            ),
            ("page up, page down", "scroll; g and G go to the ends"),
            ("tab, +", "your own tickets; start one on this machine"),
            ("esc", "back to the list"),
            ("q", "leave; your runs go on"),
        ],
    ),
    (
        "The picked run",
        &[
            ("s", "say something to it; it reads it at its next step"),
            (
                "ctrl-s, up",
                "while you write: it reads it now; what you sent before",
            ),
            ("i", "interrupt it: it stops where it is and waits for you"),
            ("c", "after an interrupt: go on without a message"),
            (
                "t, g",
                "take it over into your own Claude Code; g gives it back",
            ),
            ("x", "cancel it; it asks first and says what that does"),
            ("r", "try a run again that failed or was cancelled"),
            ("d", "what it changed so far"),
            ("m", "move it before its coding starts"),
            ("v", "its plan, task by task; enter opens a task"),
            ("l", "its whole log, with times; / finds a word in it"),
            ("o, L", "open its page in the browser; copy the link to it"),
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
    let w = g.inner();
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
    let one = |rows: &[Row]| crate::runs::by_ticket(rows, &HashSet::new());
    let theirs: Vec<Row> = team
        .map(|t| {
            t.runs
                .iter()
                .filter(|r| !rows.iter().any(|x| x.run_id == r.run_id))
                .map(|r| crate::runs::elsewhere(r, t.server, now))
                .collect()
        })
        .unwrap_or_default();
    let (mine, theirs) = (one(rows), one(&theirs));
    let rows = mine.as_slice();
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
        let c = columns(&refs, tw, w, Say::Whole, now, &names);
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
            if !r.kept.is_empty() {
                let said = crate::runs::kept_words(&r.kept);
                out.push(Line::new().text("   ").dim(said));
            }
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
/// `says` is its row, once CoderHelm gave it: the conversation is newer, and
/// has no time and no pull request's number.
pub fn elsewhere(
    c: &runner_api::steer::Conversation,
    says: Option<&runner_api::steer::RunRow>,
    server: &str,
    now: i64,
) -> Row {
    let says = runner_api::steer::RunRow {
        run_id: c.run_id.clone(),
        status: c.status.clone(),
        ticket: c.ticket.clone(),
        title: c.title.clone(),
        repo: c.repo.clone(),
        pr_url: match says {
            Some(s) if c.pr_url.is_empty() => s.pr_url.clone(),
            _ => c.pr_url.clone(),
        },
        step: c.step.clone(),
        mine: true,
        ..says.cloned().unwrap_or_default()
    };
    let mut r = crate::runs::elsewhere(&says, server, now);
    crate::runs::stand(&mut r, Some(&says), None, now);
    r
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::form::Key;
    use crate::runs::tests::{answered, at, entry, held, status, NOW, SERVER};
    use crate::runs::{by_ticket, rows, Known};
    use runner_api::run::RoundKind;

    /// A few of Claude's steps, as its stream gives them.
    fn claude() -> Vec<Entry> {
        use serde_json::json;
        let mut w = crate::work::Work::default();
        let call = |id: &str, name: &str, input: serde_json::Value| json!({"type": "assistant", "message": {"content": [{"type": "tool_use", "id": id, "name": name, "input": input}]}});
        let answer = |id: &str, text: &str, bad: bool| json!({"type": "user", "message": {"content": [{"type": "tool_result", "tool_use_id": id, "content": text, "is_error": bad}]}});
        for v in [
            json!({"type": "system", "subtype": "init", "cwd": "/w/r1"}),
            json!({"type": "assistant", "message": {"content": [{"type": "text",
                "text": "The saved list can use the **same row** as the cart. I'll read it, then add the list under it."}]}}),
            call("t1", "Read", json!({"file_path": "/w/r1/src/cart/CartLine.tsx"})),
            answer("t1", &"line\n".repeat(84), false),
            call("t2", "Edit", json!({"file_path": "/w/r1/src/cart/SavedItems.tsx",
                "old_string": "  return null;", "new_string": "  const items = useSaved();\n  return <SavedList items={items} />;"})),
            answer("t2", "ok", false),
            call("t3", "Bash", json!({"command": "npm test -- cart", "description": "Run the cart tests"})),
            answer("t3", "RUN  cart\n saved.test.ts\n  keeps the order\n  moves back\nTests  2 failed | 41 passed", true),
            call("t4", "Bash", json!({"command": "npm run typecheck", "description": "Check the types"})),
        ] {
            w.feed(&v.to_string());
        }
        w.items
            .iter()
            .map(|i| Entry {
                item: Some(i.clone()),
                ..Default::default()
            })
            .collect()
    }

    fn foot_is_log(f: &Foot) -> bool {
        matches!(f, Foot::Input { ask, .. } if ask == "Find")
    }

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
        works.tokens = 1_216_200;
        works.reread = 800_000;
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
        // A ticket with two runs before the one that says how it went.
        if let Some(k) = known.get_mut("r7") {
            k.reason = "The cart and checkout already round with the same helper".into();
        }
        for (id, status, mins, reason) in [
            ("c4", "retried", 400, "The sandbox didn't start"),
            ("c3", "retried", 1_600, ""),
        ] {
            known.insert(
                id.into(),
                runner_api::steer::RunRow {
                    run_id: id.into(),
                    status: status.into(),
                    ticket: "FERN-119".into(),
                    title: past[2].title.clone(),
                    repo: "fernway/shop".into(),
                    updated_at: at(mins),
                    reason: reason.into(),
                    mine: true,
                    ..Default::default()
                },
            );
        }
        let every = rows(&past, None, &known, SERVER, NOW);
        let quiet = by_ticket(&every, &HashSet::new());
        let unfolded = by_ticket(&every, &HashSet::from(["fern-119".to_string()]));
        let one: Vec<Row> = quiet
            .iter()
            .filter(|r| r.ticket == "FERN-119")
            .cloned()
            .collect();
        // One waits for its turn on this machine.
        known.insert(
            "c5".into(),
            runner_api::steer::RunRow {
                run_id: "c5".into(),
                status: "running".into(),
                queued: true,
                ticket: "FERN-140".into(),
                title: "Remember the last size a shopper picked".into(),
                repo: "fernway/shop".into(),
                started_at: at(2),
                waits_since: at(2),
                place: 1,
                machine: "Priya's MacBook".into(),
                mine: true,
                ..Default::default()
            },
        );
        let queued = rows(&past, Some(&status(Vec::new())), &known, SERVER, NOW);
        let queued = by_ticket(&queued, &HashSet::new());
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
        let own = claude();
        let page = |st: &Status, rows: &[Row], picked: &str, foot: &Foot, inside: bool| {
            // What the picked run did and does, where it works here.
            let live = rows.iter().any(|r| r.run_id == picked && r.since > 0);
            let doing = live.then(|| ("Checking the types".to_string(), 12));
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
                wide: 0,
                p,
                steps: if live { &own } else { &[] },
                doing: doing.as_ref(),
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
                item: None,
            })
            .chain(claude())
            .collect();
            let entries: &[Entry] = if r.since > 0 { &log } else { &[] };
            let laid = lay(
                entries,
                &How {
                    w: steps_width(w, r),
                    plan: &r.plan,
                    open: &HashSet::new(),
                    all: false,
                    times: false,
                    live: r.since > 0,
                },
                &p,
            );
            if foot_is_log(foot) {
                return log_page(&g, r, &laid, None, "").0;
            }
            let steps = Steps {
                laid: &laid,
                top: None,
                picked: laid.spans.len().checked_sub(3),
                all: false,
            };
            run_page(&g, r, &steps).0
        };
        let keys = Foot::Keys;
        let typing = Foot::Input {
            ask: "To FERN-128".into(),
            text: {
                let mut t = Field::of("Use the label from the wish list");
                t.on_key(&Key::Home);
                [Key::WordRight; 2].iter().for_each(|k| t.on_key(k));
                t
            },
            hints: vec![("enter", "send"), ("esc", "cancel")],
        };
        let find = Foot::Input {
            ask: "Find".into(),
            text: Field::of("saved"),
            hints: vec![("enter", "find"), ("esc", "don't")],
        };
        let cancel = Foot::Confirm {
            ask: crate::runs::cancel_words(&busy[0]),
            hints: vec![("y", "cancel the run"), ("n", "keep going")],
        };
        vec![
            ("busy", page(&st, &busy, "r1", &keys, false)),
            ("asked", page(&st, &busy, "r2", &keys, false)),
            ("quiet", page(&free, &quiet, "r6", &keys, false)),
            ("no change", page(&free, &quiet, "r7", &keys, false)),
            ("earlier runs", page(&free, &unfolded, "c4", &keys, false)),
            ("one ticket", page(&free, &one, "r7", &keys, false)),
            ("queued", page(&free, &queued, "c5", &keys, false)),
            ("not ready", page(&out_of, &quiet, "r8", &keys, false)),
            ("nothing yet", page(&free, &[], "", &keys, false)),
            ("inside", page(&st, &busy, "r1", &keys, true)),
            ("typing", page(&st, &busy, "r1", &typing, true)),
            ("the whole log", page(&st, &busy, "r1", &find, true)),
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
    fn a_plan_in_a_fence_reads_as_words_and_a_read_stays_one_line_in_the_log() {
        let item = |id: &str, what: What| Entry {
            item: Some(std::rc::Rc::new(Item {
                id: id.into(),
                at: "2027-01-15T08:00:05Z".into(),
                start: 1,
                place: (0, 0),
                what,
            })),
            ..Default::default()
        };
        let plan = "```design.md\n## Approach\nKeep **both** lists.\n```ts\nlet a = `b`;\n```\n```\n```fix_locations\n[1]\n```";
        let entries = [
            item("s1", What::Said(plan.into())),
            item(
                "t1",
                What::Tool {
                    verb: "Read".into(),
                    on: "src/a.ts".into(),
                    state: State::Done,
                    short: "2 lines".into(),
                    lines: vec![Under::Text("one".into()), Under::Text("two".into())],
                    tail: false,
                    cut: 0,
                    full: String::new(),
                },
            ),
        ];
        let shown = |open: &[&str]| {
            let open = open.iter().map(|s| s.to_string()).collect();
            let how = How {
                w: 80,
                plan: &[],
                open: &open,
                all: true,
                times: false,
                live: false,
            };
            lay(&entries, &how, &Paint::PLAIN)
                .lines
                .iter()
                .map(|l| l.plain().trim().to_string())
                .collect::<Vec<_>>()
        };
        let all = shown(&[]);
        assert!(all[0].ends_with("Design"), "{all:?}");
        assert!(all.contains(&"Approach".to_string()), "{all:?}");
        assert!(!all.contains(&"[1]".to_string()), "{all:?}");
        assert!(all.contains(&"Keep both lists.".to_string()), "{all:?}");
        assert!(all.contains(&"let a = `b`;".to_string()), "{all:?}");
        assert!(all.last().unwrap().contains("Read src/a.ts  2 lines"));
        assert_eq!(shown(&["t1"]).last().unwrap(), "two");
    }

    #[test]
    fn the_footer_names_the_keys_that_work_now() {
        let _h = crate::home::testenv::home("view-footer");
        let last = |i: usize| pages(100, 30, Paint::PLAIN)[i].1.last().unwrap().plain();
        assert_eq!(
            last(0),
            " enter look inside   s say   i interrupt   t take over   tab tickets   ? all keys   q quit"
        );
        assert!(last(1).contains("y allow once   w always allow   n deny"));
        assert!(last(2).contains("p pull request"));
        assert!(!last(2).contains("cancel"));
        assert!(last(3).contains("e earlier runs"));
        assert!(last(4).contains("e hide earlier runs"));
        assert_eq!(last(8), " tab tickets   ? all keys   q quit");
        assert_eq!(
            last(9),
            " up down pick   enter open   e open all   s say   i interrupt   t take over   esc back   ? all keys"
        );
    }

    #[test]
    fn only_the_picked_run_is_bold() {
        let _h = crate::home::testenv::home("view-bold");
        let p = Paint {
            color: true,
            attrs: true,
            unicode: true,
            links: false,
        };
        let (_, quiet) = &pages(110, 40, p)[2];
        let bold: Vec<String> = quiet
            .iter()
            .filter(|l| l.plain().contains("FERN-") && l.render(&p).contains("\x1b[1m"))
            .map(|l| l.plain())
            .collect();
        assert_eq!(bold.len(), 1, "{bold:?}");
        assert!(bold[0].contains("FERN-121"), "{bold:?}");
    }

    #[test]
    fn a_long_title_is_whole_while_there_is_room() {
        let _h = crate::home::testenv::home("view-long");
        let mut e = entry("r1", "FERN-119", "done");
        e.title = "Round prices the same way ".repeat(5).trim().to_string();
        let mut all = rows(
            &[e.clone()],
            None,
            &answered(&[("r1", "no_change", 0)]),
            SERVER,
            NOW,
        );
        all[0].runs = 3;
        let shown = |w: usize| {
            list_page(&Page {
                status: None,
                rows: &all,
                asks: &[],
                now: NOW,
                picked: "r1",
                foot: &Foot::Keys,
                tick: 0,
                w,
                h: 15,
                wide: 0,
                p: Paint::PLAIN,
                steps: &[],
                doing: None,
            })
            .iter()
            .map(|l| l.plain() + "\n")
            .collect::<String>()
        };
        assert!(shown(200).contains(&e.title), "{}", shown(200));
        assert!(shown(172).contains(&e.title), "{}", shown(172));
        let narrow = shown(80);
        assert!(
            narrow.contains("no change") && narrow.contains("3 runs"),
            "{narrow}"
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

    /// A place in line is only said where the order is certain.
    #[test]
    fn a_waiting_run_says_what_is_before_it() {
        let waits = |id: &str, turn: u32| Row {
            run_id: id.into(),
            ticket: id.to_uppercase(),
            stage: Stage::Waiting,
            queued: true,
            works_at: "here".into(),
            waits: "Waits for room on this Mac: 1 run going on".into(),
            turn,
            ..Default::default()
        };
        let works = Row {
            run_id: "w".into(),
            ticket: "FERN-1".into(),
            title: "Keep the label".into(),
            since: NOW - 60,
            stage: Stage::Working,
            ..Default::default()
        };
        let mut st = status(Vec::new());
        st.slots = 1;
        let text = |rows: &[Row], r: usize| {
            let g = Page {
                status: Some(&st),
                rows,
                asks: &[],
                now: NOW,
                picked: "",
                foot: &Foot::Keys,
                tick: 0,
                w: 150,
                h: 40,
                wide: 0,
                p: Paint::PLAIN,
                steps: &[],
                doing: None,
            };
            behind(&rows[r], &g, 80)
                .iter()
                .map(|l| l.plain() + "\n")
                .collect::<String>()
        };
        let rows = [
            works.clone(),
            waits("new", 3),
            waits("old", 2),
            waits("fix", 1),
        ];
        assert!(text(&rows, 1).contains("In line after FIX, OLD"));
        assert!(text(&rows, 1).contains("FERN-1  Keep the label"));
        assert!(text(&rows, 2).contains("In line after FIX"));
        assert!(text(&rows, 3).contains("Next in line"));
        // One before it isn't in the list here: how many, not which.
        let rows = [works.clone(), waits("new", 3), waits("old", 2)];
        assert!(text(&rows, 1).contains("In line after 2 other runs"));
        // CoderHelm says no place: neither does this.
        let rows = [works, waits("new", 0), waits("old", 1)];
        assert!(!text(&rows, 1).to_lowercase().contains("in line"));
        assert!(text(&rows, 1).contains("Running before it"));
        // With room there is nothing before it.
        assert_eq!(text(&rows[1..], 0), "");
    }

    #[test]
    fn an_ended_runs_unticked_tasks_arent_shown_as_still_to_do() {
        let mut r = Row {
            stage: Stage::Ended,
            tasks_total: 2,
            plan: vec![
                Task {
                    id: "1".into(),
                    title: "src/a.ts: [modify] Keep the label".into(),
                    done: false,
                },
                Task {
                    id: "2".into(),
                    title: "src/b.ts: [modify] Keep the icon of the wish list where the cart has one, and its own name beside it".into(),
                    done: false,
                },
            ],
            ..Default::default()
        };
        let p = Paint::PLAIN;
        let text = |r: &Row, w| {
            plan_lines(r, w, 9, &p)
                .iter()
                .map(|l| l.plain() + "\n")
                .collect::<String>()
        };
        r.said.tone = Tone::Good;
        let t = text(&r, 60);
        assert!(
            t.starts_with(" Plan  2 tasks\n Keep the label  a.ts"),
            "{t}"
        );
        // A long one keeps what there is room for.
        assert!(text(&r, 30).contains("own name"), "{}", text(&r, 30));
        r.said.tone = Tone::Bad;
        let t = text(&r, 60);
        assert!(
            t.contains("0 of 2 tasks") && t.contains("○ Keep the label"),
            "{t}"
        );
    }

    #[test]
    fn what_only_a_program_says_reads_as_words() {
        let say = |kind: &str, t: &str| log_words(kind, t, &[], &Paint::PLAIN).3;
        assert_eq!(
            say(
                "step",
                "Not allowed here: mcp__coderhelm__report_step, notallowed"
            ),
            "Not allowed here: CoderHelm's report step"
        );
        assert_eq!(
            say("tool", "run_check: It passed."),
            "Run check: It passed."
        );
        assert_eq!(
            say("step", "Uploaded 1 commit(s): CoderHelm answered accepted"),
            "Uploaded 1 commit"
        );
        assert_eq!(
            say("step", "Sent 4 proof item(s); CoderHelm took them"),
            "Sent 4 proof items; CoderHelm took them"
        );
        assert_eq!(
            say("step", "cart tests: 0 passed, 0 failed, 0 skipped (failed)"),
            "cart tests failed"
        );
        let t = say(
            "step",
            "The Claude plan hit its limit; it resets at 2027-01-15T17:00:00Z.",
        );
        assert!(
            !t.contains("2027") && t.contains("Jan 1") && t.ends_with('.'),
            "{t}"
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
        // What an older runner wrote reads the same.
        assert_eq!(
            plainly("Round 0 started on this machine: planning", &plan),
            format!("Planning on {}", here())
        );
        assert_eq!(
            plainly("Round 2 started on this machine: coding, 7 tasks", &plan),
            format!("Coding on {}, 7 tasks", here())
        );
        assert_eq!(
            plainly(
                "The round ended: stopped: it ran out of time (R-WALL-TIME)",
                &plan
            ),
            "Stopped: it ran out of time"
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
