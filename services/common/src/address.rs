//! How a person addresses CoderHelm in a GitHub comment, and what they ask.
//!
//! People reach CoderHelm by several names: `@coderhelm`, `@CoderHelm` (the
//! organization, which GitHub autocompletes), the app's bot account
//! `@coderhelm[bot]` and the app's slug (`@coderhelm-app`). When a rendered
//! mention is copied and pasted, GitHub's editor turns it into the link it
//! rendered: `https://github.com/CoderHelm re-review`, or a Markdown link
//! such as `[@CoderHelm](https://github.com/CoderHelm) re-review`. Every one
//! of these counts, in any case and with any punctuation around it.
//!
//! A mention counts anywhere outside quoted text and code. A link counts
//! when it opens a line and words follow it: a link alone, or one inside a
//! sentence ("thanks to https://github.com/CoderHelm"), is a reference to
//! the page, not a command. A link to a repository under the organization
//! (`https://github.com/CoderHelm/some-repo`) never addresses CoderHelm, and
//! neither does an email address.

/// A comment addressed to the reviewer, and what it asks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReviewerAsk {
    /// The exact re-review command (`re-review`, `re review`, `rereview`,
    /// `review`, `review again`, or the bare mention): a fast path that
    /// skips the worker's model classification.
    pub rereview: bool,
    /// The mention alone, with no words. On CoderHelm's own PR with work
    /// still held or unfinished it resumes that work; otherwise it is the
    /// re-review command (see `held_work`).
    pub bare: bool,
    /// Anything else, as written. What it asks for (another look, the
    /// approval, a question, a fix) is decided by the worker's model, never
    /// by keywords here.
    pub question: Option<String>,
}

/// The name every CoderHelm account starts with (the organization, the app
/// and its bot account).
const NAME: &[u8] = b"coderhelm";

/// The slash command, at the start of a comment.
pub const SLASH: &str = "/coderhelm";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Form {
    /// `@coderhelm…`, also as a Markdown link's text.
    Mention,
    /// A link to the organization's or the app's page.
    Link,
}

#[derive(Debug, Clone, Copy)]
struct Token {
    start: usize,
    end: usize,
    form: Form,
}

/// The comment without quoted lines (`> …`), fenced code blocks and inline
/// code: a mention someone quoted or pasted is not addressed to CoderHelm.
pub fn addressed_text(body: &str) -> String {
    let mut out = String::with_capacity(body.len());
    let mut in_fence = false;
    for line in body.lines() {
        let t = line.trim_start();
        if t.starts_with("```") || t.starts_with("~~~") {
            in_fence = !in_fence;
            continue;
        }
        if in_fence || t.starts_with('>') {
            continue;
        }
        // Drop `inline code` spans (every other piece between backticks).
        for (i, part) in line.split('`').enumerate() {
            if i % 2 == 0 {
                out.push_str(part);
            }
        }
        out.push('\n');
    }
    out
}

/// The comment without the lines it quotes (`> …`): those are somebody else's
/// words. Code stays, also where a line of it starts like a quote.
pub fn without_quotes(body: &str) -> String {
    let mut in_fence = false;
    let own = body.lines().filter(|line| {
        let t = line.trim_start();
        if t.starts_with("```") || t.starts_with("~~~") {
            in_fence = !in_fence;
            return true;
        }
        in_fence || !t.starts_with('>')
    });
    own.collect::<Vec<_>>().join("\n").trim().to_string()
}

fn word_byte(c: u8) -> bool {
    c.is_ascii_alphanumeric() || c == b'_'
}

/// After `coderhelm`: the rest of an account name (`-app`, `-dev`), never
/// a trailing hyphen.
fn name_rest(b: &[u8], mut j: usize) -> usize {
    while j + 1 < b.len() && b[j] == b'-' && b[j + 1].is_ascii_alphanumeric() {
        j += 1;
        while j < b.len() && b[j].is_ascii_alphanumeric() {
            j += 1;
        }
    }
    j
}

/// What follows an address may be a space, punctuation or the end, never
/// more of a word or a domain (`@coderhelm.dev`).
fn ends_cleanly(b: &[u8], j: usize) -> bool {
    match b.get(j) {
        None => true,
        Some(&c) if word_byte(c) => false,
        Some(b'.') => !b.get(j + 1).is_some_and(|c| c.is_ascii_alphanumeric()),
        Some(_) => true,
    }
}

/// `@coderhelm`, `@coderhelm[bot]`, `@coderhelm-app` at `i`.
fn mention_at(b: &[u8], i: usize) -> Option<Token> {
    if b.get(i) != Some(&b'@') || !b[i + 1..].starts_with(NAME) {
        return None;
    }
    // Part of an email address or another word: not a mention.
    if i > 0 && (word_byte(b[i - 1]) || matches!(b[i - 1], b'.' | b'-' | b'+')) {
        return None;
    }
    let mut j = name_rest(b, i + 1 + NAME.len());
    if b[j..].starts_with(b"[bot]") {
        j += b"[bot]".len();
    }
    ends_cleanly(b, j).then_some(Token {
        start: i,
        end: j,
        form: Form::Mention,
    })
}

/// A link to the organization's or the app's page at `i`:
/// `https://github.com/coderhelm`, `github.com/apps/coderhelm-app/`.
fn url_at(b: &[u8], i: usize) -> Option<Token> {
    if i > 0 && (word_byte(b[i - 1]) || matches!(b[i - 1], b'/' | b'.' | b'-' | b'@')) {
        return None;
    }
    let mut j = i;
    for scheme in [&b"https://"[..], &b"http://"[..]] {
        if b[j..].starts_with(scheme) {
            j += scheme.len();
            break;
        }
    }
    if b[j..].starts_with(b"www.") {
        j += 4;
    }
    if !b[j..].starts_with(b"github.com/") {
        return None;
    }
    j += b"github.com/".len();
    // The app's page carries its slug (`coderhelm-app`); the organization's
    // name is exactly `coderhelm`.
    let app = b[j..].starts_with(b"apps/");
    if app {
        j += b"apps/".len();
    }
    if !b[j..].starts_with(NAME) {
        return None;
    }
    j += NAME.len();
    if app {
        j = name_rest(b, j);
    }
    if b.get(j) == Some(&b'/') {
        // A repository or another page under the organization.
        if b.get(j + 1).is_some_and(|c| word_byte(*c) || *c == b'-') {
            return None;
        }
        j += 1;
    }
    if matches!(b.get(j), Some(b'-' | b'/' | b'?' | b'#')) {
        return None;
    }
    ends_cleanly(b, j).then_some(Token {
        start: i,
        end: j,
        form: Form::Link,
    })
}

/// A Markdown link to the organization's or the app's page at `i`:
/// `[@CoderHelm](https://github.com/CoderHelm)`. Its text decides its form.
fn markdown_link_at(b: &[u8], i: usize) -> Option<Token> {
    if b.get(i) != Some(&b'[') {
        return None;
    }
    let close = b[i + 1..]
        .iter()
        .take(200)
        .position(|&c| c == b']' || c == b'\n')
        .map(|p| i + 1 + p)?;
    if b[close] != b']' || b.get(close + 1) != Some(&b'(') {
        return None;
    }
    let url = url_at(b, close + 2)?;
    if b.get(url.end) != Some(&b')') {
        return None;
    }
    let text = &b[i + 1..close];
    let mentions = (0..text.len()).any(|k| mention_at(text, k).is_some());
    Some(Token {
        start: i,
        end: url.end + 1,
        form: if mentions { Form::Mention } else { Form::Link },
    })
}

/// Every address in `text`, in order.
fn tokens(text: &str) -> Vec<Token> {
    let b = text.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        let found = markdown_link_at(b, i)
            .or_else(|| mention_at(b, i))
            .or_else(|| url_at(b, i));
        match found {
            Some(t) => {
                i = t.end;
                out.push(t);
            }
            None => i += 1,
        }
    }
    out
}

/// Only spaces and punctuation (a list bullet, say) before `at` on its line.
fn opens_line(text: &str, at: usize) -> bool {
    let line_start = text[..at].rfind('\n').map(|p| p + 1).unwrap_or(0);
    text[line_start..at]
        .bytes()
        .all(|c| c.is_ascii_whitespace() || c.is_ascii_punctuation())
}

/// `text` with every address replaced by a space.
pub fn strip_address(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut at = 0;
    // ASCII lowercasing keeps byte offsets, so the tokens found in the
    // lowered copy cut the text as written.
    for t in tokens(&text.to_ascii_lowercase()) {
        out.push_str(&text[at..t.start]);
        out.push(' ');
        at = t.end;
    }
    out.push_str(&text[at..]);
    out
}

/// What a command looks like once the address is gone: no punctuation or
/// space around it, single spaces inside, lower case.
fn command_words(text: &str) -> String {
    text.trim_matches(|c: char| c.is_ascii_punctuation() || c.is_whitespace())
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

/// The exact re-review commands (after the address is stripped).
pub fn is_rereview_command(text: &str) -> bool {
    matches!(
        command_words(text).as_str(),
        "" | "re-review" | "re review" | "rereview" | "review" | "review again"
    )
}

/// Whether the comment addresses CoderHelm, and what it asks.
pub fn parse_ask(body: &str) -> Option<ReviewerAsk> {
    // Addressed only outside quotes and code. ASCII lowercasing keeps byte
    // offsets identical to the text it lowers.
    let addressed = addressed_text(body).to_ascii_lowercase();
    let slash = addressed.trim_start().starts_with(SLASH);
    let found = tokens(&addressed);
    let mention = found.iter().any(|t| t.form == Form::Mention);
    let link = found
        .iter()
        .any(|t| t.form == Form::Link && opens_line(&addressed, t.start));
    if !slash && !mention && !link {
        return None;
    }
    // The ask as written, without the quoted lines it replies to.
    let body: String = body
        .lines()
        .filter(|l| !l.trim_start().starts_with('>'))
        .collect::<Vec<_>>()
        .join("\n");
    let mut cleaned = strip_address(body.trim()).trim().to_string();
    if cleaned.to_ascii_lowercase().starts_with(SLASH) {
        cleaned = cleaned[SLASH.len()..].trim().to_string();
    }
    // Punctuation that only joined the address to the words.
    let cleaned = cleaned
        .trim_start_matches(|c: char| matches!(c, ',' | ':' | ';') || c.is_whitespace())
        .to_string();
    let bare = cleaned
        .trim_matches(|c: char| c.is_ascii_punctuation() || c.is_whitespace())
        .is_empty();
    // A link with nothing after it is a reference to the page.
    if bare && !slash && !mention {
        return None;
    }
    let rereview = is_rereview_command(&cleaned);
    Some(ReviewerAsk {
        rereview,
        bare,
        question: if rereview { None } else { Some(cleaned) },
    })
}

/// For an `edited` comment: the ask when the edit made it a command, so an
/// edit runs a command once and a typo fix to a comment that already asked
/// doesn't ask again. The edit makes it a command when the old text didn't
/// address CoderHelm, or when it turned a question into the re-review
/// command.
pub fn ask_added_by_edit(old_body: &str, new_body: &str) -> Option<ReviewerAsk> {
    let new = parse_ask(new_body)?;
    match parse_ask(old_body) {
        None => Some(new),
        Some(old) if new.rereview && !old.rereview => Some(new),
        Some(_) => None,
    }
}

/// The job key of an ask in a comment. A repeat delivery of the same comment
/// gives the same key (one job); an edit that made the comment a command
/// gets its own key from the moment GitHub stamped on that edit, so it is
/// never read as a repeat of the comment's first version.
pub fn ask_key(comment_id: u64, edited_at: Option<&str>) -> String {
    match edited_at.map(str::trim).filter(|s| !s.is_empty()) {
        Some(at) => format!("reply#{comment_id}#edit#{at}"),
        None => format!("reply#{comment_id}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rereview() -> Option<ReviewerAsk> {
        Some(ReviewerAsk {
            rereview: true,
            bare: false,
            question: None,
        })
    }

    #[test]
    fn every_name_and_case_addresses_coderhelm() {
        for body in [
            "@coderhelm re-review",
            "@CoderHelm re-review",
            "@CODERHELM re-review",
            "@coderhelm[bot] re-review",
            "@CoderHelm[bot] re-review",
            "@coderhelm-app re-review",
            "@coderhelm-app[bot] re-review",
            "(@CoderHelm) re-review",
            "@CoderHelm: re-review",
            "@CoderHelm, re-review.",
            "re-review @CoderHelm",
            "re-review, @CoderHelm!",
        ] {
            assert_eq!(parse_ask(body), rereview(), "{body}");
        }
    }

    #[test]
    fn a_pasted_link_with_a_command_addresses_coderhelm() {
        for body in [
            "https://github.com/CoderHelm re-review",
            "https://github.com/coderhelm re-review",
            "http://github.com/CoderHelm re-review",
            "https://www.github.com/CoderHelm/ re-review",
            "github.com/CoderHelm re-review",
            "https://github.com/apps/coderhelm re-review",
            "https://github.com/apps/coderhelm-app re-review",
            "<https://github.com/CoderHelm> re-review",
            "[@CoderHelm](https://github.com/CoderHelm) re-review",
            "[CoderHelm](https://github.com/apps/coderhelm) re-review",
            "[@coderhelm[bot]](https://github.com/apps/coderhelm) re-review",
            "- https://github.com/CoderHelm re-review",
            "please [@CoderHelm](https://github.com/CoderHelm) re-review",
        ] {
            let ask = parse_ask(body);
            assert!(ask.is_some(), "{body}");
        }
        assert_eq!(
            parse_ask("https://github.com/CoderHelm re-review"),
            rereview()
        );
        assert_eq!(
            parse_ask("[@CoderHelm](https://github.com/CoderHelm) re-review"),
            rereview()
        );
        assert_eq!(
            parse_ask("https://github.com/CoderHelm why does this block?"),
            Some(ReviewerAsk {
                rereview: false,
                bare: false,
                question: Some("why does this block?".into()),
            })
        );
    }

    #[test]
    fn a_link_alone_or_in_a_sentence_is_not_a_command() {
        for body in [
            "https://github.com/CoderHelm",
            "  https://github.com/CoderHelm/  ",
            "[CoderHelm](https://github.com/CoderHelm)",
            "thanks to https://github.com/CoderHelm for the review",
            "see [the app](https://github.com/apps/coderhelm) for details",
            "https://github.com/CoderHelm/coderhelm-platform re-review",
            "https://github.com/CoderHelm-fans re-review",
            "https://github.com/CoderHelm/issues re-review",
            "write to help@coderhelm.dev re-review",
            "user@coderhelm re-review",
            "@coderhelmbot re-review",
            "see coderhelm docs",
        ] {
            assert_eq!(parse_ask(body), None, "{body}");
        }
    }

    #[test]
    fn the_bare_mention_stays_the_bare_mention() {
        let bare = Some(ReviewerAsk {
            rereview: true,
            bare: true,
            question: None,
        });
        assert_eq!(parse_ask("@CoderHelm"), bare);
        assert_eq!(
            parse_ask("[@CoderHelm](https://github.com/CoderHelm)"),
            bare
        );
        assert_eq!(parse_ask("/coderhelm"), bare);
    }

    #[test]
    fn a_quote_is_not_the_writers_own_words() {
        let body = "> Make it blue\n\nMake it red\n```\n> npm test\n```\n  > or green";
        assert_eq!(without_quotes(body), "Make it red\n```\n> npm test\n```");
        assert_eq!(without_quotes("> Make it blue"), "");
    }

    #[test]
    fn quoted_and_code_addresses_are_not_addressed() {
        assert_eq!(parse_ask("> https://github.com/CoderHelm re-review"), None);
        assert_eq!(
            parse_ask("`https://github.com/CoderHelm re-review` is how"),
            None
        );
    }

    #[test]
    fn an_edit_counts_when_it_makes_the_comment_a_command() {
        assert_eq!(
            ask_added_by_edit("looks good", "https://github.com/CoderHelm re-review"),
            rereview()
        );
        assert_eq!(
            ask_added_by_edit("@coderhelm is this safe?", "@coderhelm re-review"),
            rereview()
        );
        assert_eq!(
            ask_added_by_edit("@coderhelm re-review", "@coderhelm re-review!"),
            None
        );
        assert_eq!(
            ask_added_by_edit("@coderhelm re-review", "@coderhelm also, why?"),
            None
        );
    }

    #[test]
    fn an_edit_has_its_own_key() {
        assert_eq!(ask_key(7, None), "reply#7");
        assert_eq!(ask_key(7, Some("")), "reply#7");
        assert_ne!(
            ask_key(7, Some("2030-01-01T10:00:00Z")),
            ask_key(7, Some("2030-01-01T10:05:00Z"))
        );
        assert_ne!(ask_key(7, Some("2030-01-01T10:00:00Z")), ask_key(7, None));
    }

    #[test]
    fn stripping_removes_every_address() {
        assert_eq!(
            strip_address("[@CoderHelm](https://github.com/CoderHelm) why?").trim(),
            "why?"
        );
        assert_eq!(strip_address("@coderhelm[bot] ok").trim(), "ok");
        assert_eq!(strip_address("¿@CoderHelm? 🚀").trim(), "¿ ? 🚀");
    }
}
