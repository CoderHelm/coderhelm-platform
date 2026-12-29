//! A line a person types, wherever the runner asks for one: a word to a
//! run, a ticket, a name, a note. One place knows the keys, so an arrow
//! means the same in all of them.
//!
//! The cursor moves by what a person sees as one character: an accent or an
//! emoji made of several code points goes at once.

use unicode_width::UnicodeWidthChar;

use crate::form::Key;
use crate::style::width;

/// The text and the cursor in it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Field {
    /// Each as a person sees it.
    text: Vec<String>,
    /// The cursor stands before this one.
    at: usize,
    /// The most characters it takes.
    most: usize,
    /// What was typed last didn't fit.
    pub full: bool,
}

impl Default for Field {
    fn default() -> Field {
        Field::most(runner_api::steer::MAX_CHARS)
    }
}

/// Text around the cursor: what stands before it, what it stands on (a
/// space at the end) and what comes after.
pub type Around = (String, String, String);

/// Whether `c` belongs to the character `before` it.
fn joins(before: &str, c: char) -> bool {
    let flag = |c: char| ('\u{1F1E6}'..='\u{1F1FF}').contains(&c);
    let skin = ('\u{1F3FB}'..='\u{1F3FF}').contains(&c);
    UnicodeWidthChar::width(c) == Some(0)
        || before.ends_with('\u{200D}')
        || (skin && width(before) == 2)
        || (flag(c) && before.chars().count() == 1 && before.chars().all(flag))
}

/// What a move by word keeps together.
#[derive(PartialEq, Eq, Clone, Copy)]
enum Kind {
    Space,
    Word,
    Sign,
}

fn kind(s: &str) -> Kind {
    match s.chars().next() {
        Some(c) if c.is_whitespace() => Kind::Space,
        Some(c) if c.is_alphanumeric() || matches!(c, '_' | '\'') => Kind::Word,
        _ => Kind::Sign,
    }
}

impl Field {
    /// An empty one that takes at most `most` characters.
    pub fn most(most: usize) -> Field {
        Field {
            text: Vec::new(),
            at: 0,
            most,
            full: false,
        }
    }

    /// One with `text` in it, the cursor at its end.
    pub fn of(text: &str) -> Field {
        let mut f = Field::default();
        f.put(text);
        f
    }

    pub fn string(&self) -> String {
        self.text.concat()
    }

    /// Nothing but spaces.
    pub fn is_blank(&self) -> bool {
        self.text.iter().all(|c| kind(c) == Kind::Space)
    }

    /// Puts `s` at the cursor. A line break is a space here: only Enter
    /// ends what is typed.
    pub fn put(&mut self, s: &str) {
        let mut n: usize = self.text.iter().map(|c| c.chars().count()).sum();
        let mut last = ' ';
        for c in s.chars() {
            // The two marks of one line break are one space.
            let pair = last == '\r' && c == '\n';
            last = c;
            if pair {
                continue;
            }
            let c = match c {
                c if c.is_whitespace() => ' ',
                c if c.is_control() => continue,
                c => c,
            };
            self.full = n >= self.most;
            if self.full {
                return;
            }
            n += 1;
            if self.at > 0 && joins(&self.text[self.at - 1], c) {
                self.text[self.at - 1].push(c);
            } else {
                self.text.insert(self.at, c.to_string());
                self.at += 1;
            }
        }
    }

    /// Where the word before the cursor begins.
    fn word_left(&self) -> usize {
        let mut i = self.at;
        while i > 0 && kind(&self.text[i - 1]) == Kind::Space {
            i -= 1;
        }
        let of = i.checked_sub(1).map(|i| kind(&self.text[i]));
        while i > 0 && Some(kind(&self.text[i - 1])) == of {
            i -= 1;
        }
        i
    }

    /// Where the word after the cursor ends.
    fn word_right(&self) -> usize {
        let n = self.text.len();
        let mut i = self.at;
        while i < n && kind(&self.text[i]) == Kind::Space {
            i += 1;
        }
        let of = self.text.get(i).map(|c| kind(c));
        while i < n && Some(kind(&self.text[i])) == of {
            i += 1;
        }
        i
    }

    fn cut(&mut self, from: usize, to: usize) {
        self.text.drain(from..to);
        self.at = from;
        self.full = false;
    }

    /// One key; the ones that aren't for a text do nothing.
    pub fn on_key(&mut self, k: &Key) {
        let (at, n) = (self.at, self.text.len());
        match k {
            Key::Char(c) => self.put(c.encode_utf8(&mut [0; 4])),
            Key::Space => self.put(" "),
            Key::Left => self.at = at.saturating_sub(1),
            Key::Right => self.at = (at + 1).min(n),
            Key::WordLeft => self.at = self.word_left(),
            Key::WordRight => self.at = self.word_right(),
            Key::Home | Key::LineStart => self.at = 0,
            Key::End | Key::LineEnd => self.at = n,
            Key::Backspace => self.cut(at.saturating_sub(1), at),
            Key::Delete => self.cut(at, (at + 1).min(n)),
            Key::CutWord => self.cut(self.word_left(), at),
            Key::CutBefore => self.cut(0, at),
            Key::CutAfter => self.cut(at, n),
            _ => {}
        }
    }

    fn around(&self, from: usize, to: usize) -> Around {
        let at = self.at.clamp(from, to);
        let on = if at < to { &self.text[at] } else { " " };
        (
            self.text[from..at].concat(),
            on.to_string(),
            self.text[(at + 1).min(to)..to].concat(),
        )
    }

    /// Which characters around the cursor fit in `w` columns, the cursor's
    /// own column with it.
    fn shown(&self, w: usize) -> (usize, usize) {
        let cells = |i: usize| self.text.get(i).map_or(1, |c| width(c)).max(1);
        let n = self.text.len();
        let mut used = cells(self.at);
        let (mut from, mut to) = (self.at, (self.at + 1).min(n));
        // A few characters after the cursor stay in sight on a long text.
        let ahead = w / 4;
        while to < n && used + cells(to) <= ahead {
            used += cells(to);
            to += 1;
        }
        while from > 0 && used + cells(from - 1) <= w {
            from -= 1;
            used += cells(from);
        }
        while to < n && used + cells(to) <= w {
            used += cells(to);
            to += 1;
        }
        (from, to)
    }

    /// The part around the cursor on `w` columns, and whether the text goes
    /// on before and after it: such an end leaves a column for its mark.
    pub fn row(&self, w: usize) -> (bool, Around, bool) {
        let n = self.text.len();
        let (mut from, mut to) = self.shown(w);
        // Without room for both marks beside the cursor there are none.
        if w < 8 {
            return (false, self.around(from, to), false);
        }
        for marks in 1..=2 {
            if usize::from(from > 0) + usize::from(to < n) < marks {
                break;
            }
            (from, to) = self.shown(w - marks);
        }
        (from > 0, self.around(from, to), to < n)
    }

    /// The text on rows of `w` columns, the first one `lead` shorter, at
    /// most `most` of them around the cursor. Each says whether it is the
    /// text's first, and what is on it; the one with the cursor has it.
    pub fn rows(&self, w: usize, lead: usize, most: usize) -> Vec<(bool, Around, bool)> {
        let n = self.text.len();
        // The cursor takes a column after the last character too.
        let cells = |i: usize| self.text.get(i).map_or(1, |c| width(c));
        let mut rows: Vec<(usize, usize)> = Vec::new();
        let mut from = 0;
        while from <= n {
            let room = if rows.is_empty() {
                w.saturating_sub(lead)
            } else {
                w
            }
            .max(2);
            let (mut to, mut used, mut space) = (from, 0, None);
            while to <= n && used + cells(to) <= room {
                used += cells(to);
                if self.text.get(to).is_some_and(|c| c == " ") {
                    space = Some(to + 1);
                }
                to += 1;
            }
            if to <= n {
                // Between two words where there are two.
                to = space.unwrap_or(to).max(from + 1);
            }
            rows.push((from, to.min(n)));
            if to > n {
                break;
            }
            from = to;
        }
        let last = rows.len() - 1;
        let on = rows.iter().position(|(_, b)| self.at < *b).unwrap_or(last);
        let first = (on + 1).saturating_sub(most);
        let first = first.max((last + 1).saturating_sub(most).min(on));
        rows.iter()
            .enumerate()
            .skip(first)
            .take(most.max(1))
            .map(|(i, (a, b))| {
                if i == on {
                    (i == 0, self.around(*a, *b), true)
                } else {
                    let all = self.text[*a..*b].concat();
                    (i == 0, (all, String::new(), String::new()), false)
                }
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys(f: &mut Field, all: &[Key]) {
        for k in all {
            f.on_key(k);
        }
    }

    /// The text with the cursor in it.
    fn seen(f: &Field) -> String {
        let (a, on, b) = f.around(0, f.text.len());
        format!("{a}[{on}]{b}")
    }

    #[test]
    fn every_key_moves_or_takes_what_it_says() {
        for (key, want) in [
            (Key::Left, "keep the ol[d] icon"),
            (Key::Right, "keep the old [i]con"),
            (Key::WordLeft, "keep the [o]ld icon"),
            (Key::WordRight, "keep the old icon[ ]"),
            (Key::Home, "[k]eep the old icon"),
            (Key::LineStart, "[k]eep the old icon"),
            (Key::End, "keep the old icon[ ]"),
            (Key::LineEnd, "keep the old icon[ ]"),
            (Key::Backspace, "keep the ol[ ]icon"),
            (Key::Delete, "keep the old[i]con"),
            (Key::CutWord, "keep the [ ]icon"),
            (Key::CutBefore, "[ ]icon"),
            (Key::CutAfter, "keep the old[ ]"),
            (Key::Space, "keep the old [ ]icon"),
            (Key::Char('!'), "keep the old![ ]icon"),
            (Key::Up, "keep the old[ ]icon"),
            (Key::Tab, "keep the old[ ]icon"),
        ] {
            let mut f = Field::of("keep the old icon");
            keys(&mut f, &[Key::Left; 5]);
            f.on_key(&key);
            assert_eq!(seen(&f), want, "{key:?}");
        }
        // At the ends nothing breaks.
        for key in [
            Key::Left,
            Key::Right,
            Key::WordLeft,
            Key::WordRight,
            Key::Backspace,
            Key::Delete,
            Key::CutWord,
            Key::CutBefore,
            Key::CutAfter,
        ] {
            let mut f = Field::default();
            f.on_key(&key);
            assert_eq!(seen(&f), "[ ]", "{key:?}");
        }
    }

    #[test]
    fn a_cut_end_says_so_and_the_row_stays_as_wide() {
        for text in [
            "Keep the icon from the wish list, and use its label",
            "配送日を商品ページに表示する、それから店の時間も",
        ] {
            let mut f = Field::of(text);
            for w in [8, 11, 20, 200] {
                f.on_key(&Key::End);
                loop {
                    let (left, (a, on, b), right) = f.row(w);
                    let used = width(&format!("{a}{on}{b}"));
                    assert!(used + usize::from(left) + usize::from(right) <= w);
                    let before: String = f.text[..f.at].concat();
                    assert_eq!(left, a != before, "{w}: {a}");
                    let after = f.text.get(f.at + 1..).unwrap_or_default().concat();
                    assert_eq!(right, b != after, "{w}: {b}");
                    if f.at == 0 {
                        break;
                    }
                    f.on_key(&Key::Left);
                }
            }
        }
    }

    #[test]
    fn a_character_is_what_a_person_sees() {
        // An accent of its own, a family, a flag, a skin tone, a keycap.
        for one in [
            "e\u{301}",
            "\u{1F469}\u{200D}\u{1F469}\u{200D}\u{1F467}",
            "\u{1F1F3}\u{1F1F1}",
            "\u{1F44D}\u{1F3FD}",
            "1\u{FE0F}\u{20E3}",
            "\u{2764}\u{FE0F}",
        ] {
            let mut f = Field::of(&format!("a{one}b"));
            assert_eq!(f.text.len(), 3, "{one}");
            keys(&mut f, &[Key::Left, Key::Backspace]);
            assert_eq!(f.string(), "ab", "{one}");
            let mut f = Field::of(&format!("a{one}b"));
            keys(&mut f, &[Key::Left, Key::Left, Key::Delete]);
            assert_eq!(f.string(), "ab", "{one}");
        }
        assert_eq!(
            Field::of("\u{1F1F3}\u{1F1F1}\u{1F1E7}\u{1F1EA}").text.len(),
            2
        );
    }

    #[test]
    fn words_are_taken_one_at_a_time() {
        let mut f = Field::of("see src/cart.ts \u{1F44D}  ");
        let mut left = Vec::new();
        while !f.string().is_empty() {
            f.on_key(&Key::CutWord);
            left.push(f.string());
        }
        assert_eq!(
            left,
            [
                "see src/cart.ts ",
                "see src/cart.",
                "see src/cart",
                "see src/",
                "see src",
                "see ",
                ""
            ]
        );
    }

    #[test]
    fn a_paste_is_one_line_and_stops_at_the_most() {
        let mut f = Field::of("[]");
        f.on_key(&Key::Left);
        f.put("one\r\ntwo\nthree\tfour\u{7}");
        assert_eq!(f.string(), "[one two three four]");
        let mut f = Field::most(5);
        f.put("1234567");
        assert_eq!((f.string().as_str(), f.full), ("12345", true));
        f.on_key(&Key::Backspace);
        assert!(!f.full);
    }

    #[test]
    fn the_cursor_is_always_on_the_row() {
        let text = "Use the label from the wish list 配送日 and keep the old icon \u{1F469}\u{200D}\u{1F467} there";
        for w in [2, 3, 5, 12, 30, 200] {
            let mut f = Field::of(text);
            for _ in 0..f.text.len() + 2 {
                let (_, (a, on, b), _) = f.row(w);
                assert!(width(&a) + width(&on) + width(&b) <= w, "{w}: {a}[{on}]{b}");
                assert!(!on.is_empty());
                assert!(text.contains(&a) && text.contains(&b));
                f.on_key(&Key::Left);
            }
        }
        // All of it, when it fits.
        assert_eq!(
            Field::of("abc").row(4).1,
            ("abc".into(), " ".into(), String::new())
        );
    }

    #[test]
    fn a_long_note_wraps_with_the_cursor_in_sight() {
        let text = "Use the label from the wish list and keep the old icon, but not on the checkout page where it is too much";
        for (w, lead) in [(12, 4), (20, 0), (30, 25), (60, 31)] {
            let mut f = Field::of(text);
            for _ in 0..=f.text.len() {
                let rows = f.rows(w, lead, 4);
                assert!(rows.len() <= 4);
                assert_eq!(rows.iter().filter(|r| r.2).count(), 1, "{w}");
                for (first, (a, on, b), _) in &rows {
                    let used = width(a) + width(on) + width(b);
                    assert!(used + if *first { lead } else { 0 } <= w, "{w}: {a}{on}{b}");
                }
                f.on_key(&Key::Left);
            }
            // Nothing is lost between the rows.
            let all = f.rows(w, lead, 99);
            let whole: String = all
                .iter()
                .map(|(_, (a, on, b), _)| format!("{a}{on}{b}"))
                .collect();
            assert_eq!(whole.trim_end(), text);
        }
    }
}
