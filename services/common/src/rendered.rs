//! Text CoderHelm renders for people, held to one plain rule: nothing in it
//! is missing. A message built from parts once posted "Review of hit the
//! time budget" with the commit it was about left out; a string continued
//! over lines without its line break escape posted runs of spaces. Every
//! status a review shows (its comments, its check, its session) is held to
//! [`empty_slot`] in tests, and a reply a model rewrote that fails it falls
//! back to the text CoderHelm wrote (`reply_compose::finish`).

use std::sync::LazyLock;

use regex::Regex;

/// A word that never ends a phrase directly before a verb: "Review of hit"
/// is "Review of `a1b2c3d` hit" with the commit gone.
static DANGLING: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b(of|for|at|on)\s+(hit|hits|didn't|did|was|were|is|ran)\b").expect("regex")
});

/// A placeholder a format string left in.
static PLACEHOLDER: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\{[a-z_][a-z0-9_]*\}").expect("regex"));

/// Space before punctuation: a value that rendered as nothing.
static SPACE_BEFORE_MARK: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[^\s]\s+[,.;:!?)]").expect("regex"));

/// The prose of `text`: fenced code blocks and inline code taken out (each
/// span stands for one word, so its neighbors still read as a sentence).
fn prose(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut fenced = false;
    for line in text.lines() {
        if line.trim_start().starts_with("```") {
            fenced = !fenced;
            continue;
        }
        if fenced {
            continue;
        }
        let mut kept = String::new();
        let mut in_tick = false;
        let mut span = String::new();
        for c in line.chars() {
            if c == '`' {
                if in_tick {
                    // An empty code span is itself a slot left empty.
                    kept.push_str(if span.is_empty() { "``" } else { "CODE" });
                    span.clear();
                }
                in_tick = !in_tick;
                continue;
            }
            if in_tick {
                span.push(c);
            } else {
                kept.push(c);
            }
        }
        out.push(kept);
    }
    out
}

/// What is missing from `text`, or `None` when nothing is: an empty code
/// span, a placeholder left in, space before punctuation, a run of spaces
/// inside a line, or a word left dangling before a verb.
pub fn empty_slot(text: &str) -> Option<String> {
    for line in prose(text) {
        let body = line.trim();
        if body.is_empty() {
            continue;
        }
        if body.contains("``") {
            return Some(format!("an empty code span: {body}"));
        }
        if let Some(m) = PLACEHOLDER.find(body) {
            return Some(format!("a placeholder left in ({}): {body}", m.as_str()));
        }
        if SPACE_BEFORE_MARK.is_match(body) {
            return Some(format!("space before punctuation: {body}"));
        }
        // Leading indentation and a markdown line break are layout.
        let inner = line.trim_start().trim_end_matches("  ");
        if inner.trim_end().contains("  ") {
            return Some(format!("a run of spaces: {body}"));
        }
        if let Some(m) = DANGLING.find(body) {
            return Some(format!("a word left dangling ({}): {body}", m.as_str()));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_incident_text_is_caught() {
        assert!(empty_slot(
            "Review of hit the 780s time budget and didn't complete, no verdict yet."
        )
        .is_some());
        assert!(empty_slot("Review of `` hit the budget.").is_some());
        assert!(empty_slot("CoderHelm's review of {short} didn't finish.").is_some());
        assert!(empty_slot("The review of  didn't finish .").is_some());
        assert!(empty_slot("didn't finish, so          there's no new verdict").is_some());
    }

    #[test]
    fn whole_text_passes() {
        for ok in [
            "CoderHelm's review of `a1b2c3d` didn't finish: the model call failed.",
            "Reviewing `a1b2c3d` in 3 parts: 1 done, the next one starts now.",
            "Wait for it...",
            "- a list item\n  - a nested one",
            "```\nlet a  =  1 ;\n```\nThe code above is fine.",
            "A line with a markdown break  \nand the next line.",
            "Part 2 of 3 is the test data (`tests/fixtures/orders.json`).",
        ] {
            assert_eq!(empty_slot(ok), None, "{ok}");
        }
    }
}
