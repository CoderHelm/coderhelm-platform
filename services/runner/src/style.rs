//! How the runner looks on a terminal: one set of colours with one meaning
//! each, text measured in columns, and lines made of styled pieces that
//! print the same everywhere (`coderhelm watch`, `runs`, `status`, `logs`,
//! `attach` and setup).
//!
//! - Colours come from the terminal's own sixteen, so they follow a light
//!   or a dark theme: cyan runs, yellow needs the person, green is done,
//!   red failed. Everything secondary is dim, never grey.
//! - `NO_COLOR` and `CLICOLOR=0` drop the colours; bold and dim stay. A
//!   pipe, a file or a dumb terminal gets plain text with no escapes.
//! - Links are terminal links (OSC 8) where the terminal opens them.
//! - Widths are columns, not characters: a wide character is two. The
//!   tables are `unicode-width`'s (MIT or Apache-2.0, no dependencies).
//!   A whole terminal library was the other choice; the runner already
//!   reads keys and needs lines, not widgets.

use std::io::IsTerminal;

use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

/// What a piece of text means.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Tone {
    #[default]
    Text,
    /// Secondary: times, hints, labels.
    Dim,
    /// Working now, and what is picked.
    Run,
    /// Waits for the person.
    Need,
    Good,
    Bad,
}

/// What the output can show.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Paint {
    pub color: bool,
    /// Bold and dim (off for a pipe and a dumb terminal).
    pub attrs: bool,
    pub unicode: bool,
    /// Terminal links open here.
    pub links: bool,
}

impl Paint {
    /// Plain text: a pipe, a file, a test.
    pub const PLAIN: Paint = Paint {
        color: false,
        attrs: false,
        unicode: true,
        links: false,
    };

    /// What stdout can show.
    pub fn stdout() -> Paint {
        let look = crate::form::Look::detect(false, None);
        if !std::io::stdout().is_terminal() || look.plain {
            return Paint {
                unicode: true,
                ..Paint::PLAIN
            };
        }
        Paint {
            color: look.color,
            attrs: true,
            unicode: look.unicode,
            links: links(&|k| std::env::var(k).ok().filter(|v| !v.is_empty())),
        }
    }

    pub fn sym(&self, fancy: &'static str, ascii: &'static str) -> &'static str {
        if self.unicode {
            fancy
        } else {
            ascii
        }
    }

    /// Between two facts on one line.
    pub fn dot(&self) -> &'static str {
        self.sym(" · ", " - ")
    }

    /// The escape that starts a style, empty when there is none to show.
    fn sgr(&self, tone: Tone, bold: bool) -> String {
        let mut codes: Vec<&str> = Vec::new();
        if self.attrs {
            // Many terminals show bold colours in their bright shade, which
            // doesn't read on white: a colour stands on its own.
            if bold && (!self.color || matches!(tone, Tone::Text | Tone::Dim)) {
                codes.push("1");
            }
            if tone == Tone::Dim {
                codes.push("2");
            }
        }
        if self.color {
            match tone {
                Tone::Run => codes.push("36"),
                Tone::Need => codes.push("33"),
                Tone::Good => codes.push("32"),
                Tone::Bad => codes.push("31"),
                Tone::Text | Tone::Dim => {}
            }
        }
        if codes.is_empty() {
            String::new()
        } else {
            format!("\x1b[{}m", codes.join(";"))
        }
    }
}

/// Whether the terminal opens OSC 8 links. The ones that don't say so
/// print nothing odd, but a person there needs the address in full.
pub fn links(env: &dyn Fn(&str) -> Option<String>) -> bool {
    if let Some(v) = env("FORCE_HYPERLINK") {
        return v != "0" && v != "false";
    }
    // tmux and screen name themselves; what is behind them isn't known.
    let term = env("TERM").unwrap_or_default();
    if term.starts_with("screen") || env("TMUX").is_some() {
        return false;
    }
    let program = env("TERM_PROGRAM").unwrap_or_default();
    matches!(
        program.as_str(),
        "iTerm.app" | "vscode" | "WezTerm" | "ghostty" | "Hyper" | "Tabby" | "rio" | "WarpTerminal"
    ) || env("VTE_VERSION")
        .and_then(|v| v.parse::<u32>().ok())
        .is_some_and(|v| v >= 5000)
        || env("WT_SESSION").is_some()
        || env("KITTY_WINDOW_ID").is_some()
        || env("KONSOLE_VERSION").is_some()
        || ["kitty", "alacritty", "ghostty", "foot", "wezterm"]
            .iter()
            .any(|t| term.contains(t))
}

/// Columns `s` takes.
pub fn width(s: &str) -> usize {
    UnicodeWidthStr::width(s)
}

/// `s` on one line with nothing a terminal would act on: control
/// characters become spaces, and marks that reorder text are dropped (a
/// ticket's title is anybody's text).
pub fn clean(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}' => {}
            c if c.is_control() => {
                if !out.ends_with(' ') {
                    out.push(' ');
                }
            }
            c => out.push(c),
        }
    }
    out
}

/// `s` in at most `w` columns, cut after a whole word with an ellipsis. A
/// single long word is cut where it must be.
pub fn cut(s: &str, w: usize, p: &Paint) -> String {
    if width(s) <= w {
        return s.to_string();
    }
    let dots = p.sym("…", "...");
    let room = w.saturating_sub(width(dots));
    if room == 0 {
        return dots.chars().take(w).collect();
    }
    let mut end = 0;
    let mut used = 0;
    for (i, c) in s.char_indices() {
        let cw = c.width().unwrap_or(0);
        if used + cw > room {
            break;
        }
        used += cw;
        end = i + c.len_utf8();
    }
    let head = &s[..end];
    // Mid-word: back to the last space, unless that loses most of it.
    let whole = s[end..].starts_with(' ') || head.ends_with(' ');
    let head = match head.rfind(' ') {
        Some(i) if !whole && width(&head[..i]) * 2 >= room => &head[..i],
        _ => head,
    };
    let head = head.trim_end_matches(|c: char| {
        c.is_whitespace() || matches!(c, ',' | ';' | ':' | '(' | '[' | '-' | '+' | '/' | '&' | '·')
    });
    format!("{head}{dots}")
}

/// `text` in lines of at most `w` columns, broken between words (a word
/// longer than a line is broken where it must be).
pub fn wrap(text: &str, w: usize) -> Vec<String> {
    let w = w.max(1);
    let mut out = Vec::new();
    for para in text.lines() {
        let mut line = String::new();
        for word in para.split(' ') {
            let mut word = word.to_string();
            if !line.is_empty() && width(&line) + 1 + width(&word) > w {
                out.push(std::mem::take(&mut line));
            }
            while width(&word) > w {
                let mut used = 0;
                let at = word
                    .char_indices()
                    .find(|(_, c)| {
                        used += c.width().unwrap_or(0);
                        used > w
                    })
                    .map(|(i, _)| i)
                    .unwrap_or(word.len())
                    .max(word.chars().next().map_or(1, char::len_utf8));
                let rest = word.split_off(at);
                out.push(std::mem::replace(&mut word, rest));
            }
            if !line.is_empty() {
                line.push(' ');
            }
            line.push_str(&word);
        }
        out.push(line);
    }
    out
}

/// One piece of a line.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Seg {
    text: String,
    tone: Tone,
    bold: bool,
    /// Shown swapped, as a cursor.
    swap: bool,
    link: String,
}

/// One line of the screen: pieces of text, each with its meaning.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Line {
    segs: Vec<Seg>,
}

impl Line {
    pub fn new() -> Line {
        Line::default()
    }

    fn add(mut self, text: &str, tone: Tone, bold: bool) -> Line {
        if !text.is_empty() {
            self.segs.push(Seg {
                text: clean(text),
                tone,
                bold,
                ..Default::default()
            });
        }
        self
    }

    pub fn text(self, t: impl AsRef<str>) -> Line {
        self.add(t.as_ref(), Tone::Text, false)
    }
    pub fn dim(self, t: impl AsRef<str>) -> Line {
        self.add(t.as_ref(), Tone::Dim, false)
    }
    pub fn bold(self, t: impl AsRef<str>) -> Line {
        self.add(t.as_ref(), Tone::Text, true)
    }
    pub fn tone(self, tone: Tone, t: impl AsRef<str>) -> Line {
        self.add(t.as_ref(), tone, false)
    }
    pub fn strong(self, tone: Tone, t: impl AsRef<str>) -> Line {
        self.add(t.as_ref(), tone, true)
    }

    /// The last piece opens `url`.
    pub fn link(mut self, url: &str) -> Line {
        if let Some(s) = self.segs.last_mut() {
            s.link = clean(url).replace(' ', "");
        }
        self
    }

    /// A text being typed on `w` columns, with its cursor; an end that is
    /// cut says so.
    pub fn typed(self, f: &crate::field::Field, w: usize, p: &Paint) -> Line {
        let (left, (before, on, after), right) = f.row(w.max(2));
        self.dim(if left { p.sym("…", "<") } else { "" })
            .text(before)
            .cursor(&on)
            .text(after)
            .dim(if right { p.sym("…", ">") } else { "" })
    }

    /// A cursor on `t`.
    pub fn cursor(mut self, t: &str) -> Line {
        self.segs.push(Seg {
            text: clean(t),
            swap: true,
            ..Default::default()
        });
        self
    }

    /// Spaces up to column `col` (at least none).
    pub fn to(mut self, col: usize) -> Line {
        let n = col.saturating_sub(self.width());
        if n > 0 {
            self.segs.push(Seg {
                text: " ".repeat(n),
                ..Default::default()
            });
        }
        self
    }

    /// `right` ending at column `w`, at least two spaces after what is
    /// here, or dropped when it doesn't fit.
    pub fn right(self, right: Line, w: usize) -> Line {
        let need = right.width();
        if need == 0 || self.width() + 2 + need > w {
            return self;
        }
        self.to(w - need).join(right)
    }

    /// `mark` in place of the empty first column.
    pub fn marked(mut self, mark: Line) -> Line {
        if let Some(s) = self.segs.first_mut() {
            if let Some(rest) = s.text.strip_prefix(' ') {
                s.text = rest.to_string();
                return mark.join(self);
            }
        }
        self
    }

    /// The same line with each `word` in it standing out.
    pub fn found(self, word: &str) -> Line {
        let word = word.to_lowercase();
        if word.is_empty() {
            return self;
        }
        let mut out = Line::new();
        for s in self.segs {
            let low = s.text.to_lowercase();
            // Lower case can be longer; then the piece stays as it is.
            if low.len() != s.text.len() || !low.contains(&word) {
                out.segs.push(s);
                continue;
            }
            let mut from = 0;
            for (i, _) in low.match_indices(&word) {
                let (a, b) = (s.text.get(from..i), s.text.get(i..i + word.len()));
                let (Some(a), Some(b)) = (a, b) else { continue };
                for (t, swap) in [(a, s.swap), (b, true)] {
                    if !t.is_empty() {
                        out.segs.push(Seg {
                            text: t.to_string(),
                            swap,
                            ..s.clone()
                        });
                    }
                }
                from = i + word.len();
            }
            if let Some(t) = s.text.get(from..).filter(|t| !t.is_empty()) {
                out.segs.push(Seg {
                    text: t.to_string(),
                    ..s.clone()
                });
            }
        }
        out
    }

    pub fn join(mut self, other: Line) -> Line {
        self.segs.extend(other.segs);
        self
    }

    pub fn width(&self) -> usize {
        self.segs.iter().map(|s| width(&s.text)).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.segs.iter().all(|s| s.text.trim().is_empty())
    }

    /// At most `w` columns: the last piece that fits is cut at a word.
    pub fn fit(self, w: usize, p: &Paint) -> Line {
        if self.width() <= w {
            return self;
        }
        let mut out = Line::new();
        let mut used = 0;
        for mut s in self.segs {
            let sw = width(&s.text);
            if used + sw <= w {
                used += sw;
                out.segs.push(s);
                continue;
            }
            s.text = cut(&s.text, w - used, p);
            out.segs.push(s);
            break;
        }
        out
    }

    /// The text alone.
    pub fn plain(&self) -> String {
        let s: String = self.segs.iter().map(|s| s.text.as_str()).collect();
        s.trim_end().to_string()
    }

    /// The line as this terminal shows it.
    pub fn render(&self, p: &Paint) -> String {
        if !p.attrs && !p.color {
            return self.plain();
        }
        let mut out = String::new();
        for s in &self.segs {
            let link = p.links && !s.link.is_empty();
            if link {
                out.push_str(&format!("\x1b]8;;{}\x1b\\", s.link));
            }
            let mut on = p.sgr(s.tone, s.bold);
            if s.swap && p.attrs {
                on.push_str("\x1b[7m");
            }
            if on.is_empty() {
                out.push_str(&s.text);
            } else {
                out.push_str(&format!("{on}{}\x1b[0m", s.text));
            }
            if link {
                out.push_str("\x1b]8;;\x1b\\");
            }
        }
        out
    }
}

/// Prints lines to stdout as it can show them. False when the reader went
/// away.
pub fn print(lines: &[Line], p: &Paint) -> bool {
    use std::io::Write;
    let mut s = String::new();
    for l in lines {
        s.push_str(&l.render(p));
        s.push('\n');
    }
    let mut o = std::io::stdout();
    o.write_all(s.as_bytes()).and_then(|_| o.flush()).is_ok()
}

/// Columns of the terminal stdout is on, or `other` when it isn't one.
pub fn columns(other: usize) -> usize {
    if !std::io::stdout().is_terminal() {
        return other;
    }
    size().map(|(w, _)| w).unwrap_or(other)
}

/// The terminal's columns and rows.
pub fn size() -> Option<(usize, usize)> {
    for fd in [1, 0, 2] {
        // SAFETY: TIOCGWINSZ fills a zeroed winsize; a failed call leaves
        // it zero, which is ignored.
        let mut ws: libc::winsize = unsafe { std::mem::zeroed() };
        if unsafe { libc::ioctl(fd, libc::TIOCGWINSZ, &mut ws) } == 0 && ws.ws_col > 0 {
            return Some((ws.ws_col as usize, (ws.ws_row as usize).max(1)));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    const P: Paint = Paint::PLAIN;
    const ASCII: Paint = Paint {
        unicode: false,
        ..Paint::PLAIN
    };

    #[test]
    fn a_title_is_cut_after_a_word() {
        let t = "Fix the delivery date on the checkout page (cache and store)";
        assert_eq!(
            cut(t, 48, &P),
            "Fix the delivery date on the checkout page…"
        );
        assert_eq!(cut(t, 200, &P), t);
        assert_eq!(cut("Fix the date", 8, &P), "Fix the…");
        assert_eq!(cut("Fix the date", 10, &ASCII), "Fix the...");
        // One long word is cut where it must be.
        assert_eq!(cut("DeliveryDateController", 10, &P), "DeliveryD…");
        for w in 0..70 {
            assert!(width(&cut(t, w, &P)) <= w, "{w}");
            assert!(width(&cut(t, w, &ASCII)) <= w, "{w}");
        }
    }

    #[test]
    fn wide_characters_are_two_columns() {
        assert_eq!(width("配送日"), 6);
        assert_eq!(cut("配送日を表示する", 9, &P), "配送日を…");
        assert_eq!(width("👩‍💻"), 2);
        assert_eq!(width("é"), 1);
        for w in 0..20 {
            assert!(width(&cut("配送日 を表示 する 👩‍💻 ok", w, &P)) <= w);
        }
        let l = Line::new().text("配送日").to(10).text("x");
        assert_eq!(l.width(), 11);
    }

    #[test]
    fn a_title_never_moves_the_cursor_or_colours_the_screen() {
        let l = Line::new().text("Fix\x1b[2J\x1b]0;x\x07 it\nnow\u{202e}");
        assert_eq!(l.plain(), "Fix [2J ]0;x  it now");
        let p = Paint {
            color: true,
            attrs: true,
            unicode: true,
            links: true,
        };
        let r = Line::new()
            .text("FERN-1")
            .link("https://x.example/\x1b]8;;evil")
            .render(&p);
        assert_eq!(r.matches('\x1b').count(), 4, "{r:?}");
    }

    #[test]
    fn colours_follow_what_the_terminal_shows() {
        let l = Line::new()
            .strong(Tone::Run, "a")
            .dim("b")
            .text("c")
            .link("https://x.example/1");
        let full = Paint {
            color: true,
            attrs: true,
            unicode: true,
            links: true,
        };
        assert_eq!(
            l.render(&full),
            "\x1b[36ma\x1b[0m\x1b[2mb\x1b[0m\x1b]8;;https://x.example/1\x1b\\c\x1b]8;;\x1b\\"
        );
        // NO_COLOR: no colour, the weight stays.
        let mono = Paint {
            color: false,
            links: false,
            ..full
        };
        assert_eq!(l.render(&mono), "\x1b[1ma\x1b[0m\x1b[2mb\x1b[0mc");
        assert_eq!(l.render(&P), "abc");
    }

    #[test]
    fn links_only_where_the_terminal_opens_them() {
        let env = |pairs: &'static [(&'static str, &'static str)]| {
            move |k: &str| {
                pairs
                    .iter()
                    .find(|(n, _)| *n == k)
                    .map(|(_, v)| v.to_string())
            }
        };
        assert!(links(&env(&[("TERM_PROGRAM", "iTerm.app")])));
        assert!(links(&env(&[("TERM_PROGRAM", "vscode")])));
        assert!(links(&env(&[("VTE_VERSION", "7600")])));
        assert!(!links(&env(&[("TERM_PROGRAM", "Apple_Terminal")])));
        assert!(!links(&env(&[
            ("TERM", "tmux-256color"),
            ("TMUX", "/tmp/t,1,0"),
            ("TERM_PROGRAM", "tmux")
        ])));
        assert!(links(&env(&[
            ("TERM_PROGRAM", "Apple_Terminal"),
            ("FORCE_HYPERLINK", "1")
        ])));
    }

    #[test]
    fn wrapping_keeps_every_word_inside_the_width() {
        assert_eq!(wrap("one two three", 7), ["one two", "three"]);
        assert_eq!(wrap("abcdefghij kl", 4), ["abcd", "efgh", "ij", "kl"]);
        for l in wrap("配送日を表示する and a_very_long_identifier_here", 9) {
            assert!(width(&l) <= 9, "{l}");
        }
    }

    #[test]
    fn the_right_side_goes_when_there_is_no_room() {
        let l = Line::new()
            .text("left")
            .right(Line::new().text("right"), 20);
        assert_eq!(l.plain(), "left           right");
        let l = Line::new()
            .text("left")
            .right(Line::new().text("right"), 10);
        assert_eq!(l.plain(), "left");
    }
}
