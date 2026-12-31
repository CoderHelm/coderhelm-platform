//! Text CoderHelm writes to GitHub never carries an install's ids.
//!
//! A pull request body CoderHelm wrote once linked every check to its
//! Actions job (`.../actions/runs/<run>/job/<12 digits>`) and its own run
//! page (`.../runs/detail?id=<ULID>`). In a public repository those are an
//! install's identifiers in public text, and the repository's text guard
//! (`.github/scripts/text_guard.py`) failed the pull request for them.
//!
//! Every text that leaves for GitHub (a pull request's title and body, a
//! commit or merge message, an issue, a comment, a review, a check run's
//! output, a GraphQL mutation's input) goes through [`scrub_payload`] (or
//! [`scrub`] for one string). It fails closed: whatever the guard's rules
//! would flag is taken out before the request is built, whether the writer
//! meant to put it there or not.
//!
//! - a Markdown link whose address carries an id keeps its words and loses
//!   the address (`[log](…/job/123456789012)` becomes `log`);
//! - a bare address that carries one is said in words ([`LINK_LEFT_OUT`]);
//! - any other id is replaced by [`ID_LEFT_OUT`].
//!
//! The rules mirror the guard's: a standalone 12-digit number (how an AWS
//! account id is written, and an Actions job id), the same number dashed
//! 4-4-4, a 12-digit account in an ECR host or after "account", a
//! 26-character ULID (a run id) and a `TEAM#` id, with the guard's
//! documentation placeholders and example ids allowed.
//!
//! What looks like a secret goes first, by the check the files get
//! ([`crate::left_out`]).

use serde_json::Value;

/// What stands where an id was.
pub const ID_LEFT_OUT: &str = "(id left out)";
/// What stands where an address carrying an id was.
pub const LINK_LEFT_OUT: &str = "(link left out)";

/// The JSON keys whose string values a person reads on GitHub. Every
/// object in a payload is walked, so nested ones count too (a check run's
/// `output.summary`, a review's `comments[].body`, a GraphQL `input.body`).
pub const TEXT_KEYS: &[&str] = &[
    "body",
    "title",
    "message",
    "summary",
    "text",
    "commit_title",
    "commit_message",
    "description",
    "dismissed_comment",
];

/// AWS's documentation placeholders (the guard's `PLACEHOLDER_ACCOUNTS`).
const PLACEHOLDER_ACCOUNTS: &[&str] = &[
    "123456789012",
    "111122223333",
    "000000000000",
    "012345678901",
    "999999999999",
];

/// The synthetic ids the API reference and the webhook docs use (the
/// guard's `TEAM_ALLOW` and `ULID_ALLOW`).
const TEAM_ALLOW: &[&str] = &["TEAM#7c1f0e2a", "TEAM#4817263"];
const ULID_ALLOW: &[&str] = &[
    "01JB7Z2R4T6V8X0Z2B4D6F8H0K",
    "01JB8V0K3M5P7R9T1W3Y5A7C9E",
    "01JB8W2Q7N4D6R8S0T2V4X6Z8A",
    "01JB8X6F4M2C9QZ3T7V5W1K0HA",
    "01JB8Z3N5Q7S9V1X3Z5B7D9F1H",
    "01JBENDPT4A7B0C3D6E9F2G5H8",
    "01JBENDPT4K2M8N3P5Q7R9S1T3",
    "01JBEVNT8M1N4P7Q0R3S6T9V2W",
];

/// Which of the guard's rules an id broke.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rule {
    AccountId,
    TwelveDigits,
    Ulid,
    Team,
}

impl Rule {
    /// The guard's name for the rule.
    pub fn name(self) -> &'static str {
        match self {
            Rule::AccountId => "AWS account id",
            Rule::TwelveDigits => "12-digit number",
            Rule::Ulid => "ULID run id",
            Rule::Team => "TEAM# id",
        }
    }
}

/// One id in a text: its byte range and the rule it breaks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Hit {
    pub start: usize,
    pub end: usize,
    pub rule: Rule,
}

/// The guard's `[\w.-]` around a 12-digit number.
fn word_or_dot(c: char) -> bool {
    c.is_alphanumeric() || c == '_' || c == '.' || c == '-'
}

fn before(text: &str, at: usize) -> Option<char> {
    text[..at].chars().next_back()
}

fn after(text: &str, at: usize) -> Option<char> {
    text[at..].chars().next()
}

fn placeholder(digits: &str) -> bool {
    let d: String = digits.chars().filter(|c| *c != '-').collect();
    PLACEHOLDER_ACCOUNTS.contains(&d.as_str())
}

/// Every run of ASCII digits (with the 4-4-4 dashed form joined), as byte
/// ranges.
fn number_runs(text: &str) -> Vec<(usize, usize)> {
    let b = text.as_bytes();
    let mut out = vec![];
    let mut i = 0;
    while i < b.len() {
        if !b[i].is_ascii_digit() {
            i += 1;
            continue;
        }
        let s = i;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        // `dddd-dddd-dddd`: one run.
        if i - s == 4 {
            let dashed = |at: usize| {
                at + 5 <= b.len()
                    && b[at] == b'-'
                    && b[at + 1..at + 5].iter().all(u8::is_ascii_digit)
            };
            if dashed(i) && dashed(i + 5) && !(i + 10 < b.len() && b[i + 10].is_ascii_digit()) {
                i += 10;
            }
        }
        out.push((s, i));
    }
    out
}

fn is_twelve(run: &str) -> bool {
    let digits = run.chars().filter(char::is_ascii_digit).count();
    digits == 12 && (run.len() == 12 || run.len() == 14)
}

/// Whether "account" (or "acct") stands within 30 characters before `at`,
/// with no digit or line break between (the guard's `RE_ACCOUNT`).
fn after_account(text: &str, at: usize) -> bool {
    // The word, an optional `_id`/`_number` and up to 30 characters.
    const REACH: usize = "account".len() + "_number".len() + 30;
    let start = text[..at]
        .char_indices()
        .rev()
        .nth(REACH - 1)
        .map_or(0, |(i, _)| i);
    let window = text[start..at].to_ascii_lowercase();
    ["account", "acct"].iter().any(|w| {
        window.rfind(w).is_some_and(|i| {
            let gap = &window[i + w.len()..];
            gap.chars().count() <= "_number".len() + 30
                && !gap.chars().any(|c| c.is_ascii_digit() || c == '\n')
        })
    })
}

fn twelve_hits(text: &str) -> Vec<Hit> {
    let mut out = vec![];
    for (s, e) in number_runs(text) {
        let run = &text[s..e];
        if !is_twelve(run) || placeholder(run) {
            continue;
        }
        let standalone =
            !before(text, s).is_some_and(word_or_dot) && !after(text, e).is_some_and(word_or_dot);
        let ecr = text[e..].to_ascii_lowercase().starts_with(".dkr.ecr.");
        let rule = if ecr || after_account(text, s) {
            Some(Rule::AccountId)
        } else if standalone {
            Some(Rule::TwelveDigits)
        } else {
            None
        };
        if let Some(rule) = rule {
            out.push(Hit {
                start: s,
                end: e,
                rule,
            });
        }
    }
    out
}

fn crockford(c: u8) -> bool {
    let c = c.to_ascii_uppercase();
    c.is_ascii_digit() || (c.is_ascii_uppercase() && !matches!(c, b'I' | b'L' | b'O' | b'U'))
}

fn ulid_hits(text: &str) -> Vec<Hit> {
    let b = text.as_bytes();
    let mut out = vec![];
    let mut i = 0;
    while i < b.len() {
        if !b[i].is_ascii_alphanumeric() {
            i += 1;
            continue;
        }
        let s = i;
        while i < b.len() && b[i].is_ascii_alphanumeric() {
            i += 1;
        }
        let w = &b[s..i];
        if w.len() == 26
            && (b'0'..=b'7').contains(&w[0])
            && w.iter().all(|c| crockford(*c))
            && w.iter().any(u8::is_ascii_alphabetic)
            && !ULID_ALLOW.contains(&text[s..i].to_ascii_uppercase().as_str())
        {
            out.push(Hit {
                start: s,
                end: i,
                rule: Rule::Ulid,
            });
        }
    }
    out
}

fn team_hits(text: &str) -> Vec<Hit> {
    let mut out = vec![];
    let mut from = 0;
    while let Some(i) = text[from..].find("TEAM#") {
        let s = from + i;
        let rest = &text[s + 5..];
        let first_ok = rest
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphanumeric());
        let len = rest
            .char_indices()
            .find(|(_, c)| !(c.is_ascii_alphanumeric() || *c == '_' || *c == '-'))
            .map_or(rest.len(), |(j, _)| j);
        let e = s + 5 + len;
        if first_ok && !TEAM_ALLOW.contains(&&text[s..e]) {
            out.push(Hit {
                start: s,
                end: e,
                rule: Rule::Team,
            });
        }
        from = s + 5;
    }
    out
}

/// Every id in `text` the public text guard would flag, in order.
pub fn ids_in(text: &str) -> Vec<Hit> {
    let mut out = twelve_hits(text);
    out.extend(ulid_hits(text));
    out.extend(team_hits(text));
    out.sort_by_key(|h| (h.start, h.end));
    // Overlaps (a ULID's digits): keep the first, widened.
    let mut merged: Vec<Hit> = vec![];
    for h in out {
        match merged.last_mut() {
            Some(m) if h.start < m.end => m.end = m.end.max(h.end),
            _ => merged.push(h),
        }
    }
    merged
}

/// Whether `text` carries no id the guard would flag.
pub fn is_clean(text: &str) -> bool {
    ids_in(text).is_empty()
}

/// The end of a bare address starting at `s`.
fn address_end(text: &str, s: usize) -> usize {
    text[s..]
        .char_indices()
        .find(|(_, c)| c.is_whitespace() || matches!(c, ')' | '>' | '"' | '\'' | '<' | ']' | '|'))
        .map_or(text.len(), |(j, _)| s + j)
}

/// Markdown links (`[words](address)`, images too) whose address carries
/// an id: their words, without the address.
fn unlink(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(mid) = rest.find("](") {
        let open = rest[..mid].rfind('[');
        let close = rest[mid + 2..].find(')').map(|j| mid + 2 + j);
        match (open, close) {
            (Some(o), Some(c))
                if !rest[mid + 2..c].contains(char::is_whitespace)
                    && !rest[o + 1..mid].contains('\n')
                    && !is_clean(&rest[mid + 2..c]) =>
            {
                let image = o > 0 && rest[..o].ends_with('!');
                out.push_str(&rest[..if image { o - 1 } else { o }]);
                out.push_str(&rest[o + 1..mid]);
                rest = &rest[c + 1..];
            }
            _ => {
                out.push_str(&rest[..mid + 2]);
                rest = &rest[mid + 2..];
            }
        }
    }
    out.push_str(rest);
    out
}

/// Bare addresses that carry an id, said in words.
fn drop_addresses(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    while i < text.len() {
        let here = &text[i..];
        let starts = here.starts_with("https://") || here.starts_with("http://");
        if starts && !before(text, i).is_some_and(|c| c.is_ascii_alphanumeric()) {
            let e = address_end(text, i);
            if !is_clean(&text[i..e]) {
                // An autolink's angle brackets go with it.
                if out.ends_with('<') && text[e..].starts_with('>') {
                    out.pop();
                    out.push_str(LINK_LEFT_OUT);
                    i = e + 1;
                } else {
                    out.push_str(LINK_LEFT_OUT);
                    i = e;
                }
                continue;
            }
            out.push_str(&text[i..e]);
            i = e;
            continue;
        }
        let c = here.chars().next().unwrap_or(' ');
        out.push(c);
        i += c.len_utf8();
    }
    out
}

/// Every remaining id replaced by [`ID_LEFT_OUT`].
fn drop_ids(text: &str) -> String {
    let hits = ids_in(text);
    if hits.is_empty() {
        return text.to_string();
    }
    let mut out = String::with_capacity(text.len());
    let mut at = 0;
    for h in hits {
        out.push_str(&text[at..h.start]);
        out.push_str(ID_LEFT_OUT);
        at = h.end;
    }
    out.push_str(&text[at..]);
    out
}

/// `text` as it may be written to GitHub: nothing that looks like a secret
/// and no id the public text guard would flag (see the module notes). Text
/// without either comes back as it was.
pub fn scrub(text: &str) -> String {
    scrub_on(text, None)
}

/// [`scrub`] for a review comment on the file `path`.
fn scrub_on(text: &str, path: Option<&str>) -> String {
    let text = crate::left_out::without_secrets_on(text, path);
    without_ids(&text)
}

fn without_ids(text: &str) -> String {
    if is_clean(text) {
        return text.to_string();
    }
    let out = drop_ids(&drop_addresses(&unlink(text)));
    // Fail closed: nothing the guard flags is ever returned.
    debug_assert!(is_clean(&out), "scrub left an id");
    if is_clean(&out) {
        out
    } else {
        drop_ids(&out)
    }
}

/// A request body as it may be sent to GitHub: every string under one of
/// [`TEXT_KEYS`], at any depth, scrubbed. Ids, shas, refs and file
/// contents (other keys) are left as they are.
pub fn scrub_payload(v: &Value) -> Value {
    match v {
        Value::Object(o) => Value::Object(
            o.iter()
                .map(|(k, val)| {
                    let val = match val {
                        Value::String(s) if TEXT_KEYS.contains(&k.as_str()) => {
                            Value::String(scrub_on(s, o.get("path").and_then(Value::as_str)))
                        }
                        other => scrub_payload(other),
                    };
                    (k.clone(), val)
                })
                .collect(),
        ),
        Value::Array(a) => Value::Array(a.iter().map(scrub_payload).collect()),
        other => other.clone(),
    }
}

/// Every string under [`TEXT_KEYS`] in a payload, for checks.
pub fn texts(v: &Value) -> Vec<String> {
    let mut out = vec![];
    fn walk(v: &Value, out: &mut Vec<String>) {
        match v {
            Value::Object(o) => {
                for (k, val) in o {
                    match val {
                        Value::String(s) if TEXT_KEYS.contains(&k.as_str()) => out.push(s.clone()),
                        other => walk(other, out),
                    }
                }
            }
            Value::Array(a) => a.iter().for_each(|x| walk(x, out)),
            _ => {}
        }
    }
    walk(v, &mut out);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const JOB: &str = "https://github.com/acme/web/actions/runs/31415926535/job/314159265358";
    const RUN_PAGE: &str = "https://app.example.com/runs/detail?id=01HZX3K9QW7E5R2T8Y4V6P1M0N";

    #[test]
    fn the_guard_rules_find_what_the_guard_finds() {
        let rules = |t: &str| ids_in(t).iter().map(|h| h.rule).collect::<Vec<_>>();
        assert_eq!(rules("job 314159265358 failed"), vec![Rule::TwelveDigits]);
        assert_eq!(rules("acct 1454-9833-6322"), vec![Rule::AccountId]);
        assert_eq!(
            rules("in 210987654321.dkr.ecr.us-east-1"),
            vec![Rule::AccountId]
        );
        assert_eq!(
            rules("arn:aws:iam::210987654321:role/x"),
            vec![Rule::TwelveDigits]
        );
        assert_eq!(rules("run 01HZX3K9QW7E5R2T8Y4V6P1M0N"), vec![Rule::Ulid]);
        assert_eq!(rules("team TEAM#a1b2c3"), vec![Rule::Team]);
        // Not ids: placeholders, examples, shorter or longer numbers, a
        // version, a sha, a run number.
        for clean in [
            "account 123456789012",
            "TEAM#7c1f0e2a and 01JB7Z2R4T6V8X0Z2B4D6F8H0K",
            "run 31415926535, PR #12, v1.2.314159265358",
            "sha 5140682c224b0d3a22bfd597aa11bb22cc33dd44",
            "3141592653581 is thirteen",
            "ABCDEFGHJKMNPQRSTVWXYZABCD starts past 7",
            "01234567890123456789012345 is all digits",
        ] {
            assert!(is_clean(clean), "{clean}");
        }
    }

    #[test]
    fn a_link_with_an_id_keeps_its_words() {
        let t = format!("| Lint | Failed: [log]({JOB}) |\nPlan: [the run page]({RUN_PAGE}).");
        assert_eq!(scrub(&t), "| Lint | Failed: log |\nPlan: the run page.");
        // A link without one stays.
        let ok = "[the preview](https://preview.example.com/sign-up)";
        assert_eq!(scrub(ok), ok);
    }

    #[test]
    fn a_bare_address_with_an_id_is_said_in_words() {
        assert_eq!(
            scrub(&format!("The run: {RUN_PAGE}")),
            "The run: (link left out)"
        );
        assert_eq!(scrub(&format!("see <{JOB}>.")), "see (link left out).");
    }

    #[test]
    fn any_other_id_goes() {
        assert_eq!(
            scrub("job 314159265358 in TEAM#a1b2c3"),
            "job (id left out) in (id left out)"
        );
        let clean = "Nothing to take out: PR #12, run 31415926535.";
        assert_eq!(scrub(clean), clean);
    }

    #[test]
    fn a_payload_is_scrubbed_at_every_depth_and_only_in_text() {
        let p = json!({
            "title": "Fix 314159265358",
            "body": format!("[log]({JOB})"),
            "head": "fix-314159265358",
            "sha": "314159265358",
            "content": "MTQ1NDk4MzM2MzIy",
            "comments": [{"path": "a.rs", "body": "TEAM#a1b2c3"}],
            "output": {"title": "ok", "summary": RUN_PAGE},
            "variables": {"input": {"body": "01HZX3K9QW7E5R2T8Y4V6P1M0N"}},
        });
        let s = scrub_payload(&p);
        assert_eq!(s["title"], "Fix (id left out)");
        assert_eq!(s["body"], "log");
        assert_eq!(s["head"], p["head"]);
        assert_eq!(s["sha"], p["sha"]);
        assert_eq!(s["content"], p["content"]);
        assert_eq!(s["comments"][0]["body"], ID_LEFT_OUT);
        assert_eq!(s["output"]["summary"], LINK_LEFT_OUT);
        assert_eq!(s["variables"]["input"]["body"], ID_LEFT_OUT);
        assert!(texts(&s).iter().all(|t| is_clean(t)));
    }

    /// The writers whose text reaches GitHub, fed the ids a run carries,
    /// pass the guard once sent: the pull request description (with a
    /// run page and an Actions job in it), the security advisory pull
    /// request (the path that opened one with job links), and the comment
    /// on a run that failed.
    #[test]
    fn every_body_writer_passes_the_guard() {
        let pr = crate::pr_body::render(&crate::pr_body::Body {
            run_url: RUN_PAGE.into(),
            evidence: format!("- [`Lint & Build`]({JOB}): failed"),
            ..Default::default()
        });
        // The description names the run in words, not by its address.
        assert!(
            is_clean(&pr.built) && is_clean(&pr.footer),
            "{} {}",
            pr.built,
            pr.footer
        );
        let f = crate::security_fixes::Finding {
            id: "f1".into(),
            repo: "acme/web".into(),
            ecosystem: "npm".into(),
            package: "undici".into(),
            version: "6.19.2".into(),
            fixed_version: Some("6.21.1".into()),
            ..Default::default()
        };
        let st = crate::security_fixes::FindingState::default();
        let unit = crate::security_fixes::FixUnit::default();
        let advisory_pr = crate::security_fixes::pr_body(
            &unit,
            &[(&f, &st)],
            &format!("Pins undici. CI: [log]({JOB}); run {RUN_PAGE}; TEAM#a1b2c3."),
        );
        let failed = crate::conversation::failure_comment("The build failed", RUN_PAGE, true);
        for text in [
            pr.visible.as_str(),
            &pr.evidence,
            &pr.built,
            &pr.footer,
            &advisory_pr,
            &failed,
        ] {
            let sent = scrub_payload(&json!({ "title": "t", "body": text }));
            for t in texts(&sent) {
                assert!(is_clean(&t), "{t}");
            }
        }
    }

    /// Request bodies built outside the GitHub client, in the files that
    /// write to GitHub: each goes through [`scrub_payload`] (or the client's
    /// `public_payload`), or is a `json!` literal with no text key, or is
    /// one of the text-free bodies named here. A new writer that sends text
    /// some other way fails this test.
    #[test]
    fn no_github_writer_bypasses_the_scrub() {
        // Bodies that carry no text a person reads: tokens, a GraphQL read
        // or minimize, a token broker's scope.
        const TEXT_FREE: &[(&str, &str)] = &[
            ("clients/github.rs", "&script_token_request(repos)"),
            ("conversation_io.rs", "&hide_request(&said.node_id, hidden)"),
            // The token broker's scope (repositories and permissions).
            ("auth/github_app.rs", "body"),
            // A GraphQL read of a pull request's review requests.
            ("routes/run_checks.rs", "&body"),
        ];
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let mut bad = vec![];
        let mut seen = 0;
        for krate in ["common/src", "worker/src", "gateway/src"] {
            let mut stack = vec![root.join(krate)];
            while let Some(dir) = stack.pop() {
                for e in std::fs::read_dir(&dir).unwrap().flatten() {
                    let p = e.path();
                    if p.is_dir() {
                        if !p.ends_with("incidents") {
                            stack.push(p);
                        }
                        continue;
                    }
                    let name = p.file_name().unwrap().to_string_lossy().to_string();
                    if !name.ends_with(".rs") || name.ends_with("tests.rs") {
                        continue;
                    }
                    let src = std::fs::read_to_string(&p).unwrap();
                    let src = src.split("\n#[cfg(test)]\nmod ").next().unwrap();
                    if !src.contains("api.github.com") && !src.contains("API_BASE") {
                        continue;
                    }
                    let mut from = 0;
                    while let Some(i) = src[from..].find(".json(") {
                        let open = from + i + ".json".len();
                        from = open + 1;
                        let mut depth = 0;
                        let mut end = None;
                        for (j, c) in src[open..].char_indices() {
                            match c {
                                '(' => depth += 1,
                                ')' => {
                                    depth -= 1;
                                    if depth == 0 {
                                        end = Some(open + j);
                                        break;
                                    }
                                }
                                _ => {}
                            }
                        }
                        let arg = src[open + 1..end.unwrap()].trim();
                        if arg.is_empty() {
                            continue; // reading a response
                        }
                        seen += 1;
                        let scrubbed =
                            arg.contains("scrub_payload(") || arg.contains("public_payload(");
                        let text_free_literal = arg.contains("json!(")
                            && !TEXT_KEYS.iter().any(|k| arg.contains(&format!("\"{k}\"")));
                        let flat = arg.split_whitespace().collect::<Vec<_>>().join(" ");
                        let named = TEXT_FREE
                            .iter()
                            .any(|(file, body)| p.ends_with(file) && flat == *body);
                        if !(scrubbed || text_free_literal || named) {
                            let line = src[..open].lines().count();
                            bad.push(format!("{}:{line}: .json({flat})", p.display()));
                        }
                    }
                }
            }
        }
        assert!(seen > 10, "the scan found the writers ({seen})");
        assert!(
            bad.is_empty(),
            "GitHub text sent without the scrub:\n{}",
            bad.join("\n")
        );
    }
}
