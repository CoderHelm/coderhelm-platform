//! The code a check is held against: whether what it looks for is real.
//!
//! A check that misses proves something only when it looks for a text the
//! side it ran on can show ([`super::Held`]). Each side has its own: what the
//! change added is on the head alone, what it took out on the base alone.
//! Near the change that is the changed screens and the change itself; a text
//! kept anywhere else (a shared component, a file of translations) is looked
//! for in the whole repository at the commit ([`Search`]), and there only
//! where code puts text on a page: a whole string or the text between two
//! tags, never a comment, a test or a document, so that a word that happens
//! to be a name in the code is no evidence.

use std::collections::HashSet;

use super::scenario::{Step, Written};

/// Which side a text has to be on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum On {
    Head,
    Base,
}

/// The code a scenario's names come from.
#[derive(Debug, Default)]
pub struct Code<'a> {
    /// The changed screens' files on the head, cut to what the writer reads.
    pub screens: &'a [(String, String)],
    /// The same files as the base has them.
    pub before: &'a [(String, String)],
    /// The change, cut to what the writer reads.
    pub diff: &'a str,
    /// The whole of it.
    pub patches: &'a str,
    /// What the rest of the repository holds.
    pub elsewhere: Elsewhere,
}

/// The texts looked for that the rest of the repository holds.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Elsewhere {
    head: HashSet<String>,
    base: HashSet<String>,
}

impl Code<'_> {
    /// Whether `side` holds `text`.
    pub fn holds(&self, side: On, text: &str) -> bool {
        let far = match side {
            On::Head => &self.elsewhere.head,
            On::Base => &self.elsewhere.base,
        };
        far.contains(text.trim()) || Near::of(self, side).holds(text)
    }

    /// The same for many texts at once.
    pub(super) fn on(&self, side: On) -> impl Fn(&str) -> bool + '_ {
        let near = Near::of(self, side);
        let far = match side {
            On::Head => &self.elsewhere.head,
            On::Base => &self.elsewhere.base,
        };
        move |t: &str| far.contains(t.trim()) || near.holds(t)
    }

    /// Every text the scenarios name that one of the sides doesn't hold near
    /// the change: what is left to look for in the rest of the repository.
    pub fn missing(&self, written: &[Written]) -> Vec<String> {
        let (head, base) = (Near::of(self, On::Head), Near::of(self, On::Base));
        let mut out: Vec<String> = Vec::new();
        for w in written {
            let Written::Ok(s) = w else { continue };
            for t in s.steps.iter().flat_map(texts) {
                let t = t.trim().to_string();
                if !t.is_empty() && !out.contains(&t) && !(head.holds(&t) && base.holds(&t)) {
                    out.push(t);
                }
            }
        }
        out
    }
}

/// The names and texts a step looks for.
pub(super) fn texts(s: &Step) -> Vec<&str> {
    match s {
        Step::Click { target }
        | Step::Check { target }
        | Step::Fill { target, .. }
        | Step::Select { target, .. } => vec![target.text()],
        Step::Expect { target, text, .. } => vec![target.text(), text.as_str()],
        Step::ExpectUrl { contains, .. } => vec![contains.as_str()],
        Step::Goto { .. } | Step::Press { .. } => Vec::new(),
    }
}

/// One side's text near the change.
struct Near {
    raw: String,
    words: String,
}

impl Near {
    fn of(code: &Code<'_>, side: On) -> Near {
        let (files, sign) = match side {
            On::Head => (code.screens, '+'),
            On::Base => (code.before, '-'),
        };
        let mut raw = String::new();
        for (path, t) in files {
            raw.push_str(&uncommented(path, t));
            raw.push('\n');
        }
        raw.push_str(&uncommented("", &side_of(code.patches, sign)));
        let raw = plain_marks(&raw);
        Near {
            words: words(&raw).to_lowercase(),
            raw,
        }
    }

    fn holds(&self, t: &str) -> bool {
        match words(t).to_lowercase() {
            // Nothing but numbers and signs: as it is written.
            w if w.trim().is_empty() => !t.trim().is_empty() && self.raw.contains(t.trim()),
            w => self.words.contains(&w),
        }
    }
}

/// A patch as one side has it: the lines it shares and its own (`sign`).
fn side_of(patches: &str, sign: char) -> String {
    let mut out = String::new();
    for l in patches.lines() {
        // What follows a hunk's numbers, and a file's name, are on no side.
        if l.starts_with("@@") || l.starts_with("--- ") || l.starts_with("+++ ") {
            continue;
        }
        if let Some(rest) = l.strip_prefix([' ', sign]) {
            out.push_str(rest);
            out.push('\n');
        }
    }
    out
}

fn plain_marks(t: &str) -> String {
    let mut out = t.to_string();
    for mark in ["&apos;", "&#39;", "&rsquo;", "&quot;", "&amp;", "&nbsp;"] {
        out = out.replace(mark, " ");
    }
    out
}

/// The words of `t` as code and page both hold them, a space around each:
/// markup, punctuation and what is put in at run time (a number) left out.
fn words(t: &str) -> String {
    let mut out = String::from(" ");
    for w in t
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty() && !w.contains(|c: char| c.is_numeric()))
    {
        out.push_str(w);
        out.push(' ');
    }
    out
}

/// `text` without its comments: they describe a page and are printed on none.
fn uncommented(path: &str, text: &str) -> String {
    let hashes = [".py", ".rb", ".yml", ".yaml", ".sh", ".toml", ".properties"]
        .iter()
        .any(|e| path.ends_with(e));
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(c) = rest.chars().next() {
        let before = out.chars().next_back();
        let starts = before.is_none_or(|b| b.is_whitespace() || "{(};,)>".contains(b));
        let end = if rest.starts_with("<!--") {
            Some(rest.find("-->").map(|i| i + 3))
        } else if rest.starts_with("/*") && starts {
            Some(rest.find("*/").map(|i| i + 2))
        } else if (rest.starts_with("//") && before != Some(':'))
            || (hashes && c == '#' && before.is_none_or(|b| b == '\n'))
        {
            Some(rest.find('\n'))
        } else {
            None
        };
        match end {
            Some(Some(i)) => {
                rest = &rest[i..];
                out.push(' ');
            }
            Some(None) => break,
            None => {
                out.push(c);
                rest = &rest[c.len_utf8()..];
            }
        }
    }
    out
}

/// Looks for texts in the rest of the repository, one file at a time.
pub struct Search<'a> {
    wanted: Vec<(String, String)>,
    changed: &'a HashSet<String>,
    found: Elsewhere,
}

impl<'a> Search<'a> {
    /// `changed`: the files the change touches, whose text on the head says
    /// nothing of the base.
    pub fn new(wanted: Vec<String>, changed: &'a HashSet<String>) -> Self {
        Search {
            wanted: wanted
                .into_iter()
                .map(|t| (words(&plain_marks(&t)), t))
                .collect(),
            changed,
            found: Elsewhere::default(),
        }
    }

    /// Reads one file of the head.
    pub fn file(&mut self, path: &str, text: &str) {
        if self.wanted.is_empty() || !may_print(path) {
            return;
        }
        let pieces = printed(path, &plain_marks(&uncommented(path, text)));
        for (want, t) in &self.wanted {
            let held = if t.starts_with('/') {
                (routed(path) && path.contains(t.as_str()))
                    || pieces
                        .iter()
                        .any(|p| !p.contains(char::is_whitespace) && p.contains(t.as_str()))
            } else {
                !want.trim().is_empty() && pieces.iter().any(|p| prints(p, want))
            };
            if held {
                self.found.head.insert(t.trim().to_string());
                if !self.changed.contains(path) {
                    self.found.base.insert(t.trim().to_string());
                }
            }
        }
    }

    pub fn found(self) -> Elsewhere {
        self.found
    }
}

/// Whether a printed piece holds the words `want`. Few words are told from a
/// name in the code by being written the very same way.
fn prints(piece: &str, want: &str) -> bool {
    let has = words(piece);
    if !piece.trim().contains(char::is_whitespace) {
        return has == *want;
    }
    has.contains(want)
        || (want.split_whitespace().count() > 2
            && has.to_lowercase().contains(&want.to_lowercase()))
}

/// Files a page's address comes from.
fn routed(path: &str) -> bool {
    path.split('/')
        .any(|d| matches!(d, "pages" | "app" | "routes"))
}

/// A file whose text may reach a page: not a test, a document, what a tool
/// wrote, or what configures one.
fn may_print(path: &str) -> bool {
    const AWAY: &[&str] = &[
        "node_modules",
        "dist",
        "build",
        "vendor",
        "coverage",
        "docs",
        "doc",
        "test",
        "tests",
        "__tests__",
        "__mocks__",
        "__snapshots__",
        "spec",
        "e2e",
        "cypress",
        "playwright",
        "fixtures",
        "stories",
        "migrations",
    ];
    const ENDS: &[&str] = &[
        ".md", ".mdx", ".txt", ".lock", ".map", ".csv", ".snap", ".d.ts", ".log", ".sql", ".css",
        ".scss", ".less", ".sh", ".svg",
    ];
    let mut dirs = path.split('/');
    let name = dirs.next_back().unwrap_or("").to_lowercase();
    let config = name.contains("config") || name.contains("lock") || name == "package.json";
    !dirs.any(|d| d.starts_with('.') || AWAY.contains(&d))
        && !name.starts_with('.')
        && !config
        && ![".test.", ".spec.", ".stories.", "_test.", "_spec."]
            .iter()
            .any(|m| name.contains(m))
        && !ENDS.iter().any(|e| name.ends_with(e))
}

/// The longest text one piece is read to, in bytes.
const PIECE: usize = 400;

/// What a file may put on a page: its strings, and the text between its tags.
fn printed(path: &str, text: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut add = |t: &str| {
        // What is put in at run time splits nothing: its place is left out.
        let mut depth = 0u32;
        let t: String = t
            .chars()
            .filter(|c| match c {
                '{' => {
                    depth += 1;
                    false
                }
                '}' => {
                    depth = depth.saturating_sub(1);
                    false
                }
                _ => depth == 0,
            })
            .collect();
        if t.chars().any(char::is_alphabetic) {
            out.push(t.trim().to_string());
        }
    };
    let bytes = text.as_bytes();
    for (i, c) in text.char_indices() {
        let before = text[..i].chars().next_back();
        let rest = &text[i + c.len_utf8()..];
        match c {
            '"' | '\'' | '`' if !before.is_some_and(|b| b.is_alphanumeric() || b == '\\') => {
                let mut skip = false;
                let end = rest
                    .char_indices()
                    .take_while(|(k, _)| *k <= PIECE)
                    .find(|(_, x)| {
                        if skip {
                            skip = false;
                            return false;
                        }
                        skip = *x == '\\';
                        *x == c || (*x == '\n' && c != '`')
                    });
                if let Some((k, x)) = end.filter(|(_, x)| *x == c) {
                    debug_assert_eq!(x, c);
                    add(&rest[..k]);
                }
            }
            // `=>` and `->` close no tag.
            '>' if i > 0 && !matches!(bytes[i - 1], b'=' | b'-') => {
                let end = rest
                    .char_indices()
                    .take_while(|(k, _)| *k <= PIECE)
                    .find(|(_, x)| *x == '<');
                if let Some((k, _)) = end {
                    if !rest[..k].contains([';', '=']) {
                        add(&rest[..k]);
                    }
                }
            }
            _ => {}
        }
    }
    // Translations kept one on a line, with no quotes.
    let lines = [".yml", ".yaml", ".properties", ".ftl"]
        .iter()
        .any(|e| path.ends_with(e));
    for l in text.lines().filter(|_| lines) {
        if let Some((_, t)) = l.split_once([':', '=']) {
            add(t);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn found(files: &[(&str, &str)], wanted: &[&str], changed: &[&str]) -> Elsewhere {
        let changed = changed.iter().map(|c| c.to_string()).collect();
        let mut s = Search::new(wanted.iter().map(|t| t.to_string()).collect(), &changed);
        for (p, t) in files {
            s.file(p, t);
        }
        s.found()
    }

    #[test]
    fn each_side_holds_its_own_text_only() {
        let screens = [(
            "src/Cart.tsx".to_string(),
            "<h1>Your cart</h1><b>Free returns</b>".to_string(),
        )];
        let before = [(
            "src/Cart.tsx".to_string(),
            "<h1>Your cart</h1><b>Delivery is free</b>".to_string(),
        )];
        let code = Code {
            screens: &screens,
            before: &before,
            patches: "--- src/Cart.tsx\n@@ -1,2 +1,2 @@ function Basket\n <i>Shared line</i>\n-<b>Old banner</b>\n+<b>New banner</b>\n",
            ..Default::default()
        };
        for t in ["Your cart", "Shared line"] {
            assert!(code.holds(On::Head, t) && code.holds(On::Base, t), "{t}");
        }
        for t in ["Free returns", "New banner"] {
            assert!(code.holds(On::Head, t) && !code.holds(On::Base, t), "{t}");
        }
        for t in ["Delivery is free", "Old banner"] {
            assert!(!code.holds(On::Head, t) && code.holds(On::Base, t), "{t}");
        }
        // What the hunk's own line names is on neither.
        assert!(!code.holds(On::Head, "Basket") && !code.holds(On::Base, "Basket"));
    }

    #[test]
    fn a_comment_describes_a_page_and_is_printed_on_none() {
        let screens = [(
            "src/Cart.tsx".to_string(),
            "// The card has even spacing\n{/* A solid card */}<a href=\"https://fernway.example\">Open the shop</a>\n<!-- Round corners --><input accept=\"image/*\" aria-label=\"Your photo\">"
                .to_string(),
        )];
        let code = Code {
            screens: &screens,
            ..Default::default()
        };
        for t in ["Open the shop", "Your photo"] {
            assert!(code.holds(On::Head, t), "{t}");
        }
        for t in ["even spacing", "A solid card", "Round corners"] {
            assert!(!code.holds(On::Head, t), "{t}");
        }
    }

    #[test]
    fn a_text_kept_in_a_file_the_change_leaves_alone_is_found() {
        let files = [
            ("locales/en.json", "{\"order.placed\": \"Order placed\"}"),
            ("src/Total.tsx", "<p>Total {money(sum)}</p>"),
            ("config/locales/en.yml", "en:\n  pay: Pay now\n"),
            ("src/Note.tsx", "export const note = 'You can\\'t pay yet'"),
            ("src/pages/orders/[id].tsx", "export default Page"),
            ("src/Changed.tsx", "<h2>Only here now</h2>"),
        ];
        let wanted = [
            "Order placed",
            "Total $42.00",
            "Pay now",
            "/orders/",
            "Only here now",
        ];
        let e = found(&files, &wanted, &["src/Changed.tsx"]);
        for t in wanted {
            assert!(e.head.contains(t), "{t}: {e:?}");
        }
        assert!(e.base.contains("Order placed"));
        // The change's own file says nothing of the base.
        assert!(!e.base.contains("Only here now"));
    }

    /// Looking further is no lower bar: what no page prints is still nowhere.
    #[test]
    fn a_word_of_the_code_or_of_a_document_is_no_evidence() {
        let prose = "a solid card with the set radius";
        let said = format!("The note is {prose}.");
        let comment = format!("/* {prose} */ const total = sum;");
        let class = "<div className=\"total row\" data-x='close'>{x}</div>";
        let import =
            "import Total from './parts/Total'; type Sum = Map<Total, Row>; let Total = 1 <2;";
        let files = [
            ("docs/plan.html", said.as_str()),
            ("README.md", said.as_str()),
            (
                "src/Card.test.tsx",
                "screen.getByText('Get our newsletter')",
            ),
            ("e2e/cart.ts", "await see('Get our newsletter')"),
            ("src/card.ts", comment.as_str()),
            ("src/Row.tsx", class),
            ("src/Use.tsx", import),
            ("node_modules/ui/index.js", "t('Get our newsletter')"),
        ];
        let e = found(
            &files,
            &[
                prose,
                "Get our newsletter",
                "Total",
                "Close",
                "$42.00",
                "Order",
            ],
            &[],
        );
        assert_eq!(e, Elsewhere::default());
    }
}
