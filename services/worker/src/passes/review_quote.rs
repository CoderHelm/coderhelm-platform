//! A blocking finding shows the code it is about, and that code is in the
//! change.
//!
//! A review can describe a bug in code that isn't there: a line it
//! remembers from another file, a call the change never makes, a guard it
//! expected and didn't read. The finding reads as confident as a real one,
//! names a file and a line in the diff, and holds the merge until a person
//! goes to look and finds nothing.
//!
//! The reviewer now copies the line or lines a finding is about into its
//! `code` field, as they are in the file at the head, or as the diff
//! removed them when the finding is about code the change took out.
//! [`Sources::missing`] reads that quote against the file at the head and
//! the change's own patch for it. When a quoted line is in neither, the
//! finding is a note that says so (`review_discipline::judge`): it may
//! still be right, but it has not shown the code it rests on.
//!
//! Nothing is guessed: a finding with no quote, or on a file whose text and
//! patch couldn't be read, is left as it was. Whitespace never decides, and
//! a line of `...` standing for skipped code is skipped.

use super::review_agent::Finding;
use std::collections::HashMap;

/// What a quote is checked against, by file: its text at the head and the
/// change's patch for it.
#[derive(Debug, Default, Clone)]
pub struct Sources {
    head: HashMap<String, String>,
    patch: HashMap<String, String>,
}

impl Sources {
    /// The patches of the pull request's diff (GitHub's compare `files`).
    pub fn from_compare(compare: &serde_json::Value) -> Self {
        let mut s = Self::default();
        for f in compare["files"].as_array().into_iter().flatten() {
            if let (Some(path), Some(patch)) = (f["filename"].as_str(), f["patch"].as_str()) {
                s.add_patch(path, patch);
            }
        }
        s
    }

    pub fn add_patch(&mut self, path: &str, patch: &str) {
        self.patch.insert(path.to_string(), lines_of_patch(patch));
    }

    pub fn add_head(&mut self, path: &str, text: &str) {
        self.head.insert(path.to_string(), lines_of_text(text));
    }

    /// Whether the file's text at the head is already held.
    pub fn has_head(&self, path: &str) -> bool {
        self.head.contains_key(path)
    }

    /// Why a finding's quote doesn't hold, when it doesn't: the first quoted
    /// line found neither in the file at the head nor in the change's patch.
    pub fn missing(&self, f: &Finding) -> Option<String> {
        let code = f.code.as_deref().map(str::trim).filter(|c| !c.is_empty())?;
        let head = self.head.get(&f.file);
        let patch = self.patch.get(&f.file);
        if head.is_none() && patch.is_none() {
            return None;
        }
        let found = |line: &str| {
            head.is_some_and(|h| h.contains(line)) || patch.is_some_and(|p| p.contains(line))
        };
        let absent = code
            .lines()
            .filter_map(quoted_line)
            .find(|q| !found(&q.text) && !q.unmarked.as_deref().is_some_and(&found))?;
        Some(format!(
            "A note, not a block: the code it quotes (`{}`) is not in `{}` at this commit or in what the change removed.",
            common::truncate_str(&absent.text, 80),
            f.file
        ))
    }
}

/// A quoted line, whitespace collapsed; `unmarked` is the same line
/// without a leading `+` or `-` a quote copied from the diff kept.
struct Quoted {
    text: String,
    unmarked: Option<String>,
}

fn quoted_line(line: &str) -> Option<Quoted> {
    let text = squash(line);
    let bare = text.trim_matches(|c: char| c == '.' || c == '…' || c == '/' || c == '#');
    if text.is_empty() || bare.trim().is_empty() {
        return None;
    }
    let unmarked = text
        .strip_prefix(['+', '-'])
        .map(squash)
        .filter(|u| !u.is_empty());
    Some(Quoted { text, unmarked })
}

/// One line with its whitespace collapsed to single spaces.
fn squash(line: &str) -> String {
    line.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// A file's lines, each squashed, one per line, so a quoted line matches
/// within one line of the file and never across two.
fn lines_of_text(text: &str) -> String {
    text.lines().map(squash).collect::<Vec<_>>().join("\n")
}

/// A patch's added, removed and context lines without their markers.
fn lines_of_patch(patch: &str) -> String {
    patch
        .lines()
        .filter(|l| !l.starts_with("@@") && !l.starts_with("+++") && !l.starts_with("---"))
        .map(|l| squash(l.get(1..).unwrap_or("")))
        .collect::<Vec<_>>()
        .join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn finding(code: &str) -> Finding {
        serde_json::from_value(json!({
            "file": "api/orders.py", "line": 12, "severity": "blocking",
            "category": "bug", "evidence": "verified-defect",
            "title": "t", "body": "b", "code": code
        }))
        .unwrap()
    }

    const PATCH: &str = "@@ -10,4 +10,4 @@ def total(order):\n     lines = order.lines\n-    if not lines:\n-        return 0\n+    count = len(lines)\n     return sum(l.price for l in lines) / count\n";
    const HEAD: &str = "def total(order):\n    lines = order.lines\n    count = len(lines)\n    return sum(l.price for l in lines) / count\n";

    fn sources() -> Sources {
        let mut s = Sources::default();
        s.add_patch("api/orders.py", PATCH);
        s.add_head("api/orders.py", HEAD);
        s
    }

    #[test]
    fn a_quote_from_the_head_or_the_removed_lines_holds() {
        let s = sources();
        assert_eq!(s.missing(&finding("count = len(lines)")), None);
        // Indentation and spacing never decide.
        assert_eq!(
            s.missing(&finding("  return   sum(l.price for l in lines) / count")),
            None
        );
        // The guard the change removed, quoted as the diff shows it.
        assert_eq!(
            s.missing(&finding("-    if not lines:\n-        return 0")),
            None
        );
        assert_eq!(s.missing(&finding("if not lines:")), None);
        // A line of dots stands for skipped code.
        assert_eq!(
            s.missing(&finding("lines = order.lines\n...\ncount = len(lines)")),
            None
        );
    }

    #[test]
    fn a_quote_that_is_nowhere_in_the_change_is_named() {
        let s = sources();
        let why = s
            .missing(&finding("count = len(lines)\nreturn total / count"))
            .unwrap();
        assert!(why.contains("`return total / count`"), "{why}");
        assert!(why.contains("`api/orders.py`"), "{why}");
        assert!(why.starts_with("A note, not a block"), "{why}");
    }

    #[test]
    fn nothing_is_guessed_without_a_quote_or_a_source() {
        let s = sources();
        assert_eq!(s.missing(&finding("")), None);
        let mut other = finding("anything at all");
        other.file = "api/unread.py".into();
        assert_eq!(s.missing(&other), None);
        // Only the patch: the quote is checked against it alone.
        let mut p = Sources::default();
        p.add_patch("api/orders.py", PATCH);
        assert!(p.missing(&finding("return total / count")).is_some());
        assert_eq!(p.missing(&finding("count = len(lines)")), None);
    }

    #[test]
    fn a_line_never_matches_across_two_lines_of_the_file() {
        let s = sources();
        assert!(s
            .missing(&finding("lines = order.lines count = len(lines)"))
            .is_some());
    }

    #[test]
    fn the_compare_gives_each_file_its_patch() {
        let compare = json!({"files": [
            {"filename": "api/orders.py", "patch": PATCH},
            {"filename": "img/logo.png"}
        ]});
        let s = Sources::from_compare(&compare);
        assert_eq!(s.missing(&finding("if not lines:")), None);
        assert!(!s.has_head("api/orders.py"));
    }
}
