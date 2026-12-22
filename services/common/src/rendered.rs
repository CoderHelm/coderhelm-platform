//! Text CoderHelm renders for people, held to one plain rule: nothing in it
//! is missing. A message built from parts once posted "Review of hit the
//! time budget" with the commit it was about left out; a string continued
//! over lines without its line break escape posted runs of spaces. Every
//! status a review shows (its comments, its check, its session) is held to
//! [`empty_slot`] in tests, and a reply a model rewrote that fails it falls
//! back to the text CoderHelm wrote (`reply_compose::finish`).
//!
//! A status a person reads is also held to [`person_text`]: it never hands
//! them work CoderHelm does itself ("mark it ready yourself", "press
//! Resume"), never shows an internal key or a template plural, and never
//! runs clauses together. Text cut to fit is cut at a word ([`clip`]), and
//! an API error's JSON body never reaches the reader ([`without_json`]).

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

/// A list item whose name rendered as nothing: an icon, then straight to
/// the dash ("- 💬 — An acceptance line"), or an empty bold label.
static EMPTY_NAME: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[-*]\s+[^\w\s`]{1,3}\s+[—–]\s|\*\*\s*\*\*").expect("regex"));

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
        if EMPTY_NAME.is_match(body) {
            return Some(format!("a name left empty: {body}"));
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

/// Work handed to a person that CoderHelm does itself, or that names no
/// one action: "mark it ready yourself", "press Resume", "follow the
/// runbook". Each pattern is matched on the prose, case-insensitively.
const HANDOFFS: &[(&str, &str)] = &[
    ("yourself", "asks a person to do it themselves"),
    ("press resume", "CoderHelm resumes its own work"),
    ("then press retry", "a retry CoderHelm can start itself"),
    (
        "mark it ready once",
        "CoderHelm marks its own pull requests ready",
    ),
    ("re-review", "CoderHelm reviews a new head by itself"),
    ("follow the runbook", "names no one action"),
    ("update link", "a link the reader has to find"),
    ("set the repo and re-run", "names no place to do it"),
    (
        "and re-run",
        "the run starts by itself once the change is made",
    ),
    ("put it right", "names no one action"),
    (
        "doesn't know how to repair",
        "an error is typed: CoderHelm's own problem goes on by itself, never a person's step",
    ),
    (
        "an error it doesn't know",
        "an error is typed: CoderHelm's own problem goes on by itself, never a person's step",
    ),
    (
        "press update again",
        "the updater tries again by itself, or names an AWS admin's one action",
    ),
    (
        "delete the failed stack, then",
        "one action for an AWS admin, never a chore list",
    ),
    ("add pr label", "CoderHelm adds labels itself"),
    (
        "no tool that edits",
        "the description is CoderHelm's to rebuild",
    ),
    (
        "paste in the replacement",
        "the description is CoderHelm's to rebuild",
    ),
];

/// Words written for the coding model, never for a person: CoderHelm's own
/// tool arguments and the model's evidence lines. A refusal the coder reads
/// ("Put it back with `restore_file` (omit `from_ref`)") is said to a person
/// as what is wrong, never as the instruction (`habits_check::fixing_note`).
const MODEL_FACING: &[(&str, &str)] = &[
    ("(omit code)", "a tool's argument"),
    ("in your evidence", "an instruction to the coding model"),
    (
        "put it back with code",
        "a tool call the coding model makes",
    ),
];

/// A raw internal name a reader can't use: a bracketed snake_case key
/// ("[cursor_readers] ...").
static BRACKET_KEY: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\[[a-z]+(?:_[a-z0-9]+)+\]").expect("regex"));

/// Several "for: x: y: z" clauses run together in one line.
static RUN_ON: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[^:\n]{1,80}: [^:\n]{1,200}: [^:\n]{1,200}: ").expect("regex"));

/// What in `text` a person shouldn't be shown, or `None`: an empty slot
/// ([`empty_slot`]), a claim that CoderHelm can't see, open, access or
/// confirm something (`repo_reach::claim`: every repository of the team's
/// installation is readable, so with no refusal from a tool the claim is a
/// guess), a hand-off of work CoderHelm does itself, a template plural
/// ("file(s)"), a bracketed internal key, or clauses run together with
/// colons. Code spans are taken out first, so a command or a name in
/// backticks never trips it.
pub fn person_text(text: &str) -> Option<String> {
    if let Some(gap) = empty_slot(text) {
        return Some(gap);
    }
    for line in prose(text) {
        let body = line.trim();
        if body.is_empty() {
            continue;
        }
        let low = body.to_lowercase();
        for (p, why) in HANDOFFS {
            if low.contains(p) {
                return Some(format!("a hand-off (\"{p}\": {why}): {body}"));
            }
        }
        for (p, why) in MODEL_FACING {
            if low.contains(p) {
                return Some(format!("words for the model (\"{p}\": {why}): {body}"));
            }
        }
        // Every repository of the team's installation is readable, and a
        // text CoderHelm writes for a person carries no refusal from a
        // tool, so a first-person claim it can't see something is a guess.
        if let Some(c) = crate::repo_reach::claim(body) {
            return Some(format!(
                "a claim CoderHelm can't see or confirm something: {c}"
            ));
        }
        if body.contains("(s)") {
            return Some(format!("a template plural: {body}"));
        }
        if let Some(m) = BRACKET_KEY.find(body) {
            return Some(format!("an internal key ({}): {body}", m.as_str()));
        }
        if RUN_ON.is_match(body) {
            return Some(format!("clauses run together with colons: {body}"));
        }
    }
    None
}

/// Terminal color and cursor codes: a CSI sequence (`ESC [ ... final`), an
/// OSC string (`ESC ] ... BEL`), a two-byte escape, and the colour codes
/// whose escape byte was lost on the way ("[31m", "[0m", "[1;31m").
static ANSI: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"\x1b\[[0-?]*[ -/]*[@-~]|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)|\x1b[@-Z\\-_]|\[(?:[0-9]{1,3}(?:;[0-9]{1,3})*)?m",
    )
    .expect("regex")
});

/// `text` without terminal escape codes. CI and log output is written for a
/// terminal; the codes reach a person as "[31m| [0m [1m".
pub fn strip_ansi(text: &str) -> String {
    ANSI.replace_all(text, "").replace('\u{1b}', "")
}

/// Whether `text` says the run stopped on CoderHelm's own failure, not on
/// anything a person can do: an error nobody classified, a planning pass or
/// a CI fix round that got nowhere (`run_recovery::own_problem_line`,
/// `person_only::OwnProblem`). Said to nobody as a question.
pub fn is_own_failure(text: &str) -> bool {
    const MARKS: &[&str] = &[
        "doesn't know how to repair",
        "an error it doesn't know",
        "problem of coderhelm's own",
        "coderhelm_own_problem",
        "made no progress in planning",
        "changed no code",
        "coderhelm met a limit",
    ];
    let t = strip_ansi(text).to_lowercase().replace('\u{2019}', "'");
    MARKS.iter().any(|m| t.contains(m))
}

/// The first sentence of `text` on one line, cut to `max` characters at a
/// word: a reason said in a message that has more to say after it.
pub fn first_sentence(text: &str, max: usize) -> String {
    let one = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let end = one
        .match_indices(". ")
        .map(|(i, _)| i)
        .find(|i| one[i + 2..].starts_with(|c: char| c.is_uppercase()))
        .unwrap_or(one.len());
    clip(one[..end].trim_end_matches('.'), max)
}

/// `text` cut to at most `max` characters at a word boundary, ending in
/// "…" when anything was cut: never "chec..." for a word cut in half.
/// A single word longer than `max` is cut at `max - 1` characters.
pub fn clip(text: &str, max: usize) -> String {
    let text = text.trim();
    if text.chars().count() <= max {
        return text.to_string();
    }
    let room = max.saturating_sub(1);
    let at = text.char_indices().nth(room).map_or(text.len(), |(i, _)| i);
    at_word(text, at)
}

/// [`clip`] for a field bounded in bytes: at most `max` bytes, "…"
/// included, cut at a word boundary on a char boundary.
pub fn clip_bytes(text: &str, max: usize) -> String {
    let text = text.trim();
    if text.len() <= max {
        return text.to_string();
    }
    let at = crate::truncate_str(text, max.saturating_sub('…'.len_utf8())).len();
    at_word(text, at)
}

/// `text[..at]` taken back to the last whole word, plus "…".
fn at_word(text: &str, at: usize) -> String {
    let head = &text[..at];
    let inside_a_word = text[at..]
        .chars()
        .next()
        .is_some_and(|c| !c.is_whitespace());
    let cut = if inside_a_word {
        match head.rfind(char::is_whitespace) {
            Some(i) if i > 0 => &head[..i],
            _ => head,
        }
    } else {
        head
    };
    let cut = cut.trim_end_matches(|c: char| c.is_whitespace() || ",;:-(".contains(c));
    format!("{cut}…")
}

/// `text` with any raw JSON object or array taken out: an API error such as
/// `Validation Failed: {"message":"...","errors":[...]}` reads as
/// "Validation Failed". Text without JSON is returned as it was.
pub fn without_json(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut depth = 0usize;
    let mut span = String::new();
    for c in text.chars() {
        if depth == 0 && c != '{' && c != '[' {
            out.push(c);
            continue;
        }
        if c == '{' || c == '[' {
            depth += 1;
        } else if c == '}' || c == ']' {
            depth = depth.saturating_sub(1);
        }
        span.push(c);
        if depth == 0 {
            // A bracket that holds no `"key":` is prose ("[draft]"): kept.
            if !span.contains("\":") {
                out.push_str(&span);
            }
            span.clear();
        }
    }
    if !span.contains("\":") {
        out.push_str(&span);
    }
    let out = out
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .replace(" .", ".")
        .replace(" ,", ",")
        .replace(":.", ".")
        .replace(",.", ".");
    out.trim()
        .trim_end_matches(|c: char| c == ':' || c == ',' || c == ';' || c.is_whitespace())
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terminal_codes_are_stripped_even_with_the_escape_lost() {
        assert_eq!(
            strip_ansi("\u{1b}[31m| \u{1b}[0m \u{1b}[1mboom\u{1b}[0m"),
            "|  boom"
        );
        assert_eq!(strip_ansi("[31m| [0m [1m error"), "|   error");
        assert_eq!(strip_ansi("\u{1b}[1;31mred\u{1b}[K"), "red");
        assert_eq!(strip_ansi("\u{1b}]0;title\u{7}after"), "after");
        assert_eq!(
            strip_ansi("plain [draft] text, list[1]"),
            "plain [draft] text, list[1]"
        );
    }

    #[test]
    fn a_cut_is_at_a_word_never_in_one() {
        let c = clip("The check reported nothing useful about it", 20);
        assert_eq!(c, "The check reported…");
        assert!(!clip("abc defghij klm", 8).contains("defg…"));
    }

    #[test]
    fn coderhelms_own_failures_are_told_apart() {
        for own in [
            "CoderHelm met an error it doesn't know how to repair, and stopped",
            "Planning made no progress in planning after two tries",
            "2 CI fix rounds changed no code. The pull request stays a draft",
            "A problem of CoderHelm's own: its maintainers were alerted",
            "\u{1b}[31mCoderHelm met an error it doesn't know how to repair",
        ] {
            assert!(is_own_failure(own), "{own}");
        }
        assert!(!is_own_failure(
            "Which of the two payment providers should it use?"
        ));
    }

    #[test]
    fn a_handoff_or_a_raw_key_is_caught() {
        for bad in [
            "Fix them on this branch, or mark it ready yourself if they're fine.",
            "Mark it ready once that is dealt with, push a fix or comment on it.",
            "The work is saved, and Resume continues from there. Press Resume.",
            "Turn ApplyMaintenance on (the account's Update link), or follow the runbook.",
            "If the work belongs in a different repo, set the repo and re-run.",
            "CoderHelm made 1 fix attempt(s) without getting it green.",
            "Plan check: 1 left open: [cursor_readers] The plan changes a column.",
            "Reminder: still waiting after 24 hours for: Review it: The checks failed: lint",
        ] {
            assert!(person_text(bad).is_some(), "{bad}");
        }
        for ok in [
            "CoderHelm marks it ready once CI is green and its review approves.",
            "A repository admin grants the app Actions: write in GitHub's app settings.",
            "Run `npm run deploy -- --yourself` from the repo root.",
            "Still waiting after 24 hours. Review pull request #12: the lint check failed.",
            "Draft items are listed under [draft] in the description.",
        ] {
            assert_eq!(person_text(ok), None, "{ok}");
        }
    }

    /// The texts the second sweep found, each held here so it can't come
    /// back: a wait that ends in "then press Retry" or names no action, a
    /// note that quotes the coding model's instructions, a hand-off of
    /// labels or of the description, and the updater's "press Update
    /// again".
    #[test]
    fn the_second_sweeps_texts_are_caught() {
        for bad in [
            "Look at what stopped the run, put it right, then press Retry",
            "Give CoderHelm the access the run needs, then press Retry",
            "If the work belongs in a different repo, set the repo and re-run.",
            "This ticket is for acme/bookstore-docs. Turn it on in Repositories and re-run.",
            "Tests and scope check found 1 item, fixing: `package.json` was changed and is no task of the plan. Put it back with `restore_file` (omit `from_ref`), or say why in your Evidence.",
            "I have no tool that edits the PR description, so someone needs to paste in the replacement sections below.",
            "1. Add PR labels e2e:checkout and CI:E2E, sending the existing labels too.",
            "Give the app Actions: write (GitHub, Settings), or run the command yourself.",
            "AWS is still working on the install's stack; press Update again once it has finished.",
            "Open the stack's Events tab for the cause, delete the failed stack, then press Update again.",
        ] {
            assert!(person_text(bad).is_some(), "{bad}");
        }
        for ok in [
            "Write the product decision in a comment on the ticket; the run continues by itself when the comment arrives",
            "Decide whether the run goes on: press Retry on the run in CoderHelm to start it again, or leave it stopped",
            "Tests and scope check found 1 item; CoderHelm is fixing it now. `package.json` was changed and is no task of the plan.",
            "Nothing to do: CoderHelm starts it again by itself at 14:30 UTC.",
            "An AWS admin in account 111122223333 deletes the stack CoderHelmLogReaderUpdate in CloudFormation and creates it again with this page's one-click update.",
        ] {
            assert_eq!(person_text(ok), None, "{ok}");
        }
    }

    /// A review's "Additional findings" once listed a finding with no file
    /// as "💬 `` — An acceptance line…": the place rendered as nothing.
    #[test]
    fn a_finding_whose_place_or_name_rendered_as_nothing_is_caught() {
        for bad in [
            "- 💬 `` — An acceptance line the change doesn't deliver",
            "- 🛑 — An acceptance line the change doesn't deliver",
            "🛑 **** (correctness)",
        ] {
            assert!(person_text(bad).is_some(), "{bad}");
        }
        for ok in [
            "- 💬 An acceptance line the change doesn't deliver",
            "- 🛑 `modules/stock_sync/main.tf:169` — An acceptance line the change doesn't deliver",
            "- [x] 2.1 Write the sync handler — done",
        ] {
            assert_eq!(person_text(ok), None, "{ok}");
        }
    }

    #[test]
    fn clipping_never_cuts_a_word() {
        let title = "Show the gift wrap option on every order in the checkout summary";
        let c = clip(title, 50);
        assert!(c.chars().count() <= 50, "{c}");
        assert!(c.ends_with('…'), "{c}");
        let kept = c.trim_end_matches('…');
        assert!(title.starts_with(kept), "{c}");
        assert!(
            title[kept.len()..].starts_with(' '),
            "cut inside a word: {c}"
        );
        assert_eq!(clip("Short title", 50), "Short title");
        assert_eq!(clip("abcdefghij", 5), "abcd…");
        // A cut right at a space keeps the whole last word.
        assert_eq!(clip("one two three", 8), "one two…");
        let b = clip_bytes("café crème brûlée au chocolat", 16);
        assert!(b.len() <= 16, "{b}");
        assert_eq!(b, "café crème…");
    }

    #[test]
    fn json_in_an_error_is_taken_out() {
        let raw = "GitHub refused the pull request: Validation Failed: {\"message\":\"Validation Failed\",\"errors\":[{\"field\":\"title\"}],\"status\":\"422\"}.";
        assert_eq!(
            without_json(raw),
            "GitHub refused the pull request: Validation Failed."
        );
        assert_eq!(
            without_json("Checks [draft] pending"),
            "Checks [draft] pending"
        );
        assert_eq!(without_json("plain words"), "plain words");
    }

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
