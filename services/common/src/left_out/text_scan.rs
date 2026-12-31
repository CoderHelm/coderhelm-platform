//! Where in a text the secrets stand.
//!
//! The kinds and patterns are the files' own (`runner_api::scan`), read the
//! way people write: a value given to a name counts anywhere in a line, in
//! backticks, in a list, a quote, a table's row or a command, and after
//! `Bearer`. A text also names commits, ids, paths and keys' names, and a
//! suggestion in it is committed as it stands, so a value made of words, a
//! uuid and a commit's hash are let through ([`plain`]). The files' own
//! check stays as strict as it is.

use std::ops::Range;
use std::sync::LazyLock;

use regex::Regex;
use runner_api::scan::{
    is_fixture_path, is_lockfile, placeholder, random_value, PRIVATE_KEY, PROVIDER, QUOTED,
    SECRET_NAME,
};

const VALUE: &str = r"[A-Za-z0-9+/=_.\-]{20,}";

fn pattern(p: &str) -> Regex {
    Regex::new(p).expect("text pattern")
}

/// `name=value` and `name: value` anywhere in a line, with the marks a text
/// puts around either of them.
static NAMED: LazyLock<Regex> = LazyLock::new(|| {
    pattern(&format!(
        r#"(?i)(?:{SECRET_NAME}|\b(?:api|access|private|auth) key)[`"'*\\]*\s*(?::=|=>|[:=])\s*[`"'*\\]*({VALUE})"#
    ))
});

/// A request's header, or how one is spoken of.
static BEARER: LazyLock<Regex> =
    LazyLock::new(|| pattern(&format!(r"(?i)\b(?:bearer|basic)\s+({VALUE})")));

/// A cell of a table that is a name and nothing else, and one that is a value.
static NAME_CELL: LazyLock<Regex> = LazyLock::new(|| {
    pattern(&format!(
        r#"(?i)^[\s`"'*]*(?:{SECRET_NAME}|(?:api|access|private|auth) key)[\s`"'*]*$"#
    ))
});
static VALUE_CELL: LazyLock<Regex> =
    LazyLock::new(|| pattern(&format!(r#"^[\s`"'*]*({VALUE})[\s`"'*]*$"#)));

static UUID: LazyLock<Regex> = LazyLock::new(|| {
    pattern(r"(?i)\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b")
});

/// The last line of a private key.
static KEY_END: LazyLock<Regex> = LazyLock::new(|| pattern(r"-----END [A-Z ]{3,40}-----"));

/// A key's body on the same line as its first: with `\n` written out, as in
/// JSON, or with the line breaks lost.
static KEY_ON_ONE_LINE: LazyLock<Regex> =
    LazyLock::new(|| pattern(r"^(?:\\+[nr]|\s)*[A-Za-z0-9+/=]{40,}(?:\\+[nr]|[A-Za-z0-9+/= ])*"));

/// The secrets of `text`, in order and apart. `path` is the file a review
/// comment stands on: a suggestion for it is read as that file is.
pub(super) fn spans(text: &str, path: Option<&str>) -> Vec<Range<usize>> {
    let mut found = Vec::new();
    for (_, re) in PROVIDER.iter() {
        let hits = re.find_iter(text).filter(|m| !placeholder(m.as_str()));
        found.extend(hits.map(|m| m.range()));
    }
    let mut named = private_keys(text);
    let mut at = 0;
    for line in text.split_inclusive('\n') {
        named.extend(
            given_a_name(line)
                .into_iter()
                .map(|r| at + r.start..at + r.end),
        );
        at += line.len();
    }
    if path.is_some_and(|p| is_fixture_path(p) || is_lockfile(p)) {
        let code = suggestions(text);
        named.retain(|r| !code.iter().any(|c| c.start <= r.start && r.end <= c.end));
    }
    found.extend(named);
    found.sort_by_key(|r| (r.start, r.end));
    let mut apart: Vec<Range<usize>> = Vec::new();
    for r in found {
        match apart.last_mut() {
            Some(last) if r.start < last.end => last.end = last.end.max(r.end),
            _ => apart.push(r),
        }
    }
    apart
}

/// The code inside the text's suggestion blocks.
fn suggestions(text: &str) -> Vec<Range<usize>> {
    let (mut blocks, mut open, mut at) = (Vec::new(), None, 0);
    for line in text.split_inclusive('\n') {
        let t = line.trim();
        let next = at + line.len();
        match open {
            None if t.starts_with("```suggestion") => open = Some(next),
            Some(from) if t.starts_with("```") => {
                blocks.push(from..at);
                open = None;
            }
            _ => {}
        }
        at = next;
    }
    blocks
}

/// The random values `line` gives to a name that says secret.
fn given_a_name(line: &str) -> Vec<Range<usize>> {
    let mut found = Vec::new();
    for c in QUOTED.captures_iter(line) {
        let (Some(whole), Some(v)) = (c.get(0), c.get(1)) else {
            continue;
        };
        if secret(&line[whole.start()..v.start()], v.as_str()) {
            found.push(v.range());
        }
    }
    for c in NAMED.captures_iter(line).chain(BEARER.captures_iter(line)) {
        let (Some(whole), Some(v)) = (c.get(0), c.get(1)) else {
            continue;
        };
        let after = &line[v.end()..];
        // A call or an index is code that reads the value from elsewhere.
        if !after.starts_with(['(', '[']) && secret(&line[whole.start()..v.start()], v.as_str()) {
            found.push(v.start()..value_end(line, v.start(), v.end()));
        }
    }
    found.extend(in_a_row(line));
    found
}

/// The end of the value at `start..end`: with the marks a password holds, and
/// without the ones that end a sentence or bold text.
fn value_end(line: &str, start: usize, end: usize) -> usize {
    let more = |c: char| c.is_ascii_alphanumeric() || "+/=_.-!@#$%^*~:?".contains(c);
    let rest = line[end..].find(|c| !more(c));
    let far = rest.map_or(line.len(), |i| end + i);
    start
        + line[start..far]
            .trim_end_matches(['.', ':', '!', '?', '*'])
            .len()
}

/// The values of a table's row that has a secret's name in a cell before them.
fn in_a_row(line: &str) -> Vec<Range<usize>> {
    let row = line.trim_start_matches(|c: char| c.is_whitespace() || c == '>');
    if !row.starts_with('|') {
        return Vec::new();
    }
    let (mut found, mut name, mut at) = (Vec::new(), None, 0);
    for cell in line.split('|') {
        if let Some(name) = name {
            let v = VALUE_CELL.captures(cell).and_then(|c| c.get(1));
            if let Some(v) = v.filter(|v| secret(name, v.as_str())) {
                found.push(at + v.start()..at + v.end());
            }
        } else if NAME_CELL.is_match(cell) {
            name = Some(cell);
        }
        at += cell.len() + 1;
    }
    found
}

fn secret(name: &str, value: &str) -> bool {
    random_value(value) && !placeholder(value) && !plain(name, value)
}

/// What a text says that is no secret whatever its name: a uuid, a resource's
/// address, words and numbers joined by marks, and a commit's or an image's
/// hash, unless the name says key or password (a generated one looks the same).
fn plain(name: &str, value: &str) -> bool {
    if value.starts_with("arn:aws") {
        return true;
    }
    let name = name.to_ascii_lowercase();
    let hash = !["secret", "passw", "pwd", "key", "credential"]
        .iter()
        .any(|w| name.contains(w));
    let value = UUID.replace_all(value, "id");
    let parts = value.split(|c: char| !c.is_ascii_alphanumeric());
    let mut short = 0;
    for part in parts.filter(|p| !p.is_empty()) {
        let hex = matches!(part.len(), 40 | 64)
            && part.chars().all(|c| matches!(c, '0'..='9' | 'a'..='f'));
        if hex && hash {
            continue;
        }
        if !word(part) {
            return false;
        }
        let digit = |c: char| c.is_ascii_digit();
        if part.len() <= 4 && part.contains(digit) && !part.chars().all(digit) {
            short += 1;
        }
    }
    short <= 2
}

/// A word or a number of a name: `checkout`, `getItem`, `auth2Service`, `v2`,
/// `2026`. Letters and digits that take turns are none.
fn word(part: &str) -> bool {
    let digit = |c: char| c.is_ascii_digit();
    if part.chars().all(digit) {
        return part.len() <= 14;
    }
    let numbers: Vec<&str> = part
        .split(|c| !digit(c))
        .filter(|n| !n.is_empty())
        .collect();
    let words: Vec<&str> = part.split(digit).filter(|w| !w.is_empty()).collect();
    if part.len() <= 4 {
        return numbers.len() <= 1 && words.iter().all(|w| humps(w) == 1);
    }
    numbers.len() <= 2
        && numbers.iter().all(|n| n.len() <= 4)
        && words.iter().all(|w| {
            let said = w.contains(|c: char| "aeiouyAEIOUY".contains(c));
            w.len() >= 3 * humps(w) && w.len() <= 40 && (w.len() < 7 || said)
        })
}

/// How many words are written together in `w`, each with a capital.
fn humps(w: &str) -> usize {
    let c: Vec<char> = w.chars().collect();
    let new = |p: &&[char]| p[0].is_ascii_lowercase() && p[1].is_ascii_uppercase();
    1 + c.windows(2).filter(new).count()
}

/// The private keys of `text`, each from its first line to its last, also
/// quoted, indented, or written on one line.
fn private_keys(text: &str) -> Vec<Range<usize>> {
    let begins: Vec<_> = PRIVATE_KEY.find_iter(text).collect();
    let mut found = Vec::new();
    for (i, begin) in begins.iter().enumerate() {
        let until = begins.get(i + 1).map_or(text.len(), |n| n.start());
        let rest = &text[begin.end()..until];
        if let Some(len) = key_length(rest) {
            found.push(begin.start()..begin.end() + len);
        }
    }
    found
}

/// How far a key's body and its end go in `rest`, the text after its first
/// line's mark. None when no body follows: the mark is only spoken of.
fn key_length(rest: &str) -> Option<usize> {
    let mut lines = rest.split_inclusive('\n');
    let first = lines.next().unwrap_or("");
    if let Some(m) = KEY_ON_ONE_LINE.find(first) {
        return Some(KEY_END.find(first).map_or(m.end(), |e| e.end()));
    }
    // The end of the body so far, whether its last line was a full one, and
    // the lines since that are none of it.
    let (mut at, mut last, mut full, mut apart) = (first.len(), None, true, 0);
    for line in lines {
        let body = key_line(line);
        let long = body.is_some_and(|b| b.len() >= 40);
        let ends =
            body.is_some_and(|b| last.is_some() && apart == 0 && (full || b.starts_with('=')));
        if long || ends {
            last = Some(at + line.trim_end().len());
            (full, apart) = (long, 0);
        } else if let Some(end) = KEY_END.find(line) {
            return last.map(|_| at + end.end());
        } else {
            // A few lines about the key may stand before its body.
            apart += 1;
            if apart > 4 {
                break;
            }
        }
        at += line.len();
    }
    last
}

/// The part of a key on this line, without what quotes or indents it.
fn key_line(line: &str) -> Option<&str> {
    let of_key = |c: char| c.is_ascii_alphanumeric() || matches!(c, '+' | '/' | '=');
    let l = line.trim();
    let l = l.trim_start_matches(|c| !of_key(c));
    // `...\n" +`, as code writes one.
    let l = l.split(['\\', '"', '\'']).next().unwrap_or("").trim_end();
    (!l.is_empty() && l.chars().all(of_key)).then_some(l)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::push_gate::outgoing::samples;

    /// `text` with an `X` where each secret is.
    fn read(text: &str) -> String {
        let (mut out, mut at) = (String::new(), 0);
        for r in spans(text, None) {
            out += &text[at..r.start];
            out.push('X');
            at = r.end;
        }
        out + &text[at..]
    }

    #[test]
    fn a_value_given_to_a_name_counts_wherever_it_stands() {
        let v = samples::random40();
        let marked = format!("{}!{}", &v[..24], &v[24..]);
        for form in [
            "- API_KEY=V",
            "> API_KEY=V",
            "> - `API_KEY=V`",
            "Set `API_KEY=V` first.",
            "Run with API_KEY=V npm start",
            "It signs in with API_KEY=V.",
            "**API_KEY**: V",
            "`API_KEY`: `V`",
            "The API key: V, for now",
            "{\\\"apiKey\\\": \\\"V\\\"}",
            "https://shop.example/hook?token=V&page=2",
            "Authorization: Bearer V",
            "curl -H 'Authorization: Basic V' https://shop.example",
            "| API_KEY | V |",
            "| `API_KEY` | the shop's key | `V` |",
            "> | db_password | V |",
        ] {
            for v in [&v, &marked] {
                if v.contains('!') && form.contains('|') {
                    continue;
                }
                assert_eq!(read(&form.replace('V', v)), form.replace('V', "X"));
            }
        }
        // Each of a line's own.
        let two = format!("A_TOKEN={v} B_TOKEN={v} npm start");
        assert_eq!(read(&two), "A_TOKEN=X B_TOKEN=X npm start");
    }

    #[test]
    fn hashes_ids_paths_and_names_are_no_secrets() {
        let sha = "5140682c224b0d3a22bfd597aa11bb22cc33dd44";
        let uuid = "550e8400-e29b-41d4-a716-446655440000";
        for text in [
            format!("token: {sha}"),
            format!("| token | {sha} |"),
            format!("\"tokenId\": \"{uuid}\""),
            format!("SECRET_ID={uuid}"),
            "secretName: shop-checkout-tls-2026".to_string(),
            "SecretId: \"prod/shop/db-credentials-v2\"".to_string(),
            "tokens: src/styles/tokens-v2.css".to_string(),
            "const TOKEN_KEY = 'checkout-session-v2-2026';".to_string(),
            "const token = this.auth2Service.getAccessToken;".to_string(),
            "const token = auth2Service.createSessionToken(user);".to_string(),
            "uses: acme/configure-credentials@v4.0.2, token: github-token-2".to_string(),
            "secretArn: \"arn:aws:secretsmanager:us-east-1:123456789012:secret:shop/db-Ab1Cd2\""
                .to_string(),
            "max_tokens: 4096 for claude-opus-5-20261001".to_string(),
            "| Token use | 2026-12-01 to 2026-12-31 |".to_string(),
            "The bearer of the news said so in december2026".to_string(),
        ] {
            assert_eq!(read(&text), text);
        }
        // The same shape under a name that says key or password is one.
        assert_eq!(read(&format!("API_SECRET={sha}")), "API_SECRET=X");
    }

    #[test]
    fn a_private_key_goes_from_its_first_line_to_its_last() {
        let key = samples::private_key();
        let quoted = format!("> {}", key.replace('\n', "\n> "));
        let as_json = key.replace('\n', "\\n");
        let as_code = key.replace('\n', "\\n\" +\n  \"");
        let pgp = {
            let (first, rest) = key.split_once('\n').unwrap();
            format!("{first}\nVersion: 1\n\n{rest}")
        };
        for key in [&key, &quoted[2..].to_string(), &as_json, &as_code, &pgp] {
            let text = format!("Here:\n{key}\n\nThanks for reading");
            assert_eq!(read(&text), "Here:\nX\n\nThanks for reading");
        }
        assert_eq!(read(&key.replace('\n', " ")), "X");
        // Spoken of only.
        let mark = key.lines().next().unwrap();
        let said = format!("It looks for `{mark}` in the file.\nThen it stops.");
        assert_eq!(read(&said), said);
    }

    /// A line is read once, however long it is and however many it holds.
    #[test]
    fn a_very_long_line_is_read_once() {
        let one = format!("word API_KEY={} ", samples::random40());
        let started = std::time::Instant::now();
        assert_eq!(spans(&one.repeat(10_000), None).len(), 10_000);
        assert!(started.elapsed().as_secs() < 20);
    }
}
