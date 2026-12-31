//! The secret scan: one set of patterns for everything that leaves a
//! machine or reaches a repository. The server's push gate
//! (`common::push_gate::outgoing`) and the local-run upload gate scan files
//! with [`secret_hits`] and [`new_secret_hits`]; the runner scans every
//! string it is about to send with [`text_hit`]. It lives in this small
//! crate so the runner, which has none of the server's dependencies, runs
//! exactly the same patterns. The patterns ship inside the signed runner
//! binary, so a server can't weaken them.
//!
//! What counts: provider tokens by their shape (everywhere), a private key
//! block, and a long random value given to a name that says secret. Lines
//! already on the branch are not the change's ([`new_secret_hits`]).
//! What never counts: lockfiles, placeholders and documented examples, and
//! in test and fixture files private keys and random values (tests keep
//! generated keys there). The words name a file, a line and a kind, never
//! the value.

use std::sync::LazyLock;

use regex::Regex;

/// One secret found: where and what kind, never the value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecretHit {
    pub path: String,
    /// 1-based.
    pub line: usize,
    pub kind: &'static str,
}

impl SecretHit {
    pub fn said(&self) -> String {
        format!("`{}` line {} ({})", self.path, self.line, self.kind)
    }
}

/// Provider tokens: their shape alone says what they are.
pub static PROVIDER: LazyLock<Vec<(&'static str, Regex)>> = LazyLock::new(|| {
    [
        (
            "an AWS access key",
            r"\b(?:AKIA|ASIA|ABIA|ACCA)[0-9A-Z]{16}\b",
        ),
        (
            "a GitHub token",
            r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{36,}\b",
        ),
        ("a GitHub token", r"\bgithub_pat_[A-Za-z0-9_]{60,}\b"),
        ("a Slack token", r"\bxox[abposr]-[A-Za-z0-9-]{10,}"),
        (
            "a Slack webhook",
            r"https://hooks\.slack\.com/services/T[A-Za-z0-9]+/B[A-Za-z0-9]+/[A-Za-z0-9]{16,}",
        ),
        ("an Anthropic API key", r"\bsk-ant-[A-Za-z0-9_-]{32,}"),
        ("a Stripe live key", r"\b(?:sk|rk)_live_[A-Za-z0-9]{20,}"),
        ("a CoderHelm token", r"\bch[rkc]_[A-Za-z0-9_-]{24,}"),
    ]
    .into_iter()
    .map(|(k, r)| (k, Regex::new(r).expect("provider pattern")))
    .collect()
});

/// The first line of a private key block.
pub static PRIVATE_KEY: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"-----BEGIN (?:RSA |EC |DSA |OPENSSH |ENCRYPTED |PGP )?PRIVATE KEY(?: BLOCK)?-----")
        .expect("private key pattern")
});

/// A line of a key's base64 body.
static KEY_BODY: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Za-z0-9+/=]{40,}$").expect("key body pattern"));

/// Words in a name that say it holds a secret.
pub const SECRET_NAME: &str = r"[A-Za-z0-9_.-]*(?:secret|token|passw(?:or)?d|pwd|api[_-]?key|apikey|access[_-]?key|private[_-]?key|credential|auth[_-]?key)[A-Za-z0-9_.-]*";

/// `name = "value"`, `name: 'value'`, `"name": "value"` in any file.
pub static QUOTED: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(&format!(
        r#"(?i)["']?{SECRET_NAME}["']?\s*(?::=|=>|[:=])\s*["'`]([^"'`\s]{{20,}})["'`]"#
    ))
    .expect("quoted pattern")
});

/// `NAME=value` and `name: value` in a dotenv, properties, ini or YAML file.
static UNQUOTED: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(&format!(
        r#"(?i)^\s*(?:export\s+)?{SECRET_NAME}\s*[:=]\s*([A-Za-z0-9+/=_.\-]{{20,}})\s*$"#
    ))
    .expect("unquoted pattern")
});

/// `name=value` anywhere in a line of text (a command, a note).
static INLINE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(&format!(
        r#"(?i){SECRET_NAME}\s*[:=]\s*["']?([A-Za-z0-9+/=_.\-]{{20,}})"#
    ))
    .expect("inline pattern")
});

/// A long unbroken token in text.
static LONG_TOKEN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[A-Za-z0-9+/=_\-]{32,}").expect("long token pattern"));

/// Lockfiles: their hashes are long random strings, never secrets.
const LOCKFILES: &[&str] = &[
    "package-lock.json",
    "npm-shrinkwrap.json",
    "yarn.lock",
    "pnpm-lock.yaml",
    "bun.lock",
    "bun.lockb",
    "Cargo.lock",
    "poetry.lock",
    "Pipfile.lock",
    "uv.lock",
    "Gemfile.lock",
    "composer.lock",
    "go.sum",
    "mix.lock",
    "pubspec.lock",
    "Podfile.lock",
    "packages.lock.json",
    "flake.lock",
    ".terraform.lock.hcl",
];

fn base_name(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

/// A lockfile, by its name.
pub fn is_lockfile(path: &str) -> bool {
    let base = base_name(path);
    LOCKFILES.contains(&base) || base.ends_with(".lock")
}

/// Folder names that hold tests and their fixtures.
const TEST_DIRS: &[&str] = &[
    "test",
    "tests",
    "__tests__",
    "spec",
    "specs",
    "fixtures",
    "__fixtures__",
    "testdata",
    "test-data",
    "test_data",
    "__mocks__",
    "mocks",
    "e2e",
];

/// A test file by its name (`a.test.ts`, `a.spec.js`, `__tests__/`).
pub fn is_test_file(path: &str) -> bool {
    let p = path.to_lowercase();
    let base = p.rsplit('/').next().unwrap_or(&p);
    base.contains(".test.") || base.contains(".spec.") || p.contains("__tests__/")
}

/// A test or a fixture, by its path.
pub fn is_fixture_path(path: &str) -> bool {
    let low = path.to_ascii_lowercase();
    let base = base_name(&low);
    let mut dirs = low.split('/').rev().skip(1);
    is_test_file(&low)
        || base.starts_with("test_")
        || base.ends_with("_test.go")
        || base.ends_with("_test.py")
        || base.ends_with("_spec.rb")
        || dirs.any(|d| TEST_DIRS.contains(&d))
}

/// A file read for `NAME=value` lines without quotes.
fn plain_config(path: &str) -> bool {
    let base = base_name(path).to_ascii_lowercase();
    base.starts_with(".env")
        || base.ends_with(".env")
        || [".properties", ".ini", ".cfg", ".conf", ".yml", ".yaml"]
            .iter()
            .any(|e| base.ends_with(e))
}

/// Words a placeholder or a documented example holds.
const PLACEHOLDER_WORDS: &[&str] = &[
    "example",
    "sample",
    "dummy",
    "fake",
    "placeholder",
    "changeme",
    "change_me",
    "your_",
    "your-",
    "yourkey",
    "redacted",
    "notreal",
    "not_real",
    "xxxx",
    "****",
    "0000000000",
    "1234567890",
    "abcdefghij",
];

/// A value that is a placeholder, a reference to somewhere else, or too
/// plain to be a secret.
pub fn placeholder(value: &str) -> bool {
    let low = value.to_ascii_lowercase();
    if PLACEHOLDER_WORDS.iter().any(|w| low.contains(w)) {
        return true;
    }
    if ["${", "{{", "<", "env.", "$"]
        .iter()
        .any(|m| value.contains(m))
    {
        return true;
    }
    let distinct: std::collections::BTreeSet<char> = value.chars().collect();
    distinct.len() < 8
}

/// Bits per character.
pub fn entropy(value: &str) -> f64 {
    let mut counts = std::collections::HashMap::new();
    for c in value.chars() {
        *counts.entry(c).or_insert(0usize) += 1;
    }
    let n = value.chars().count() as f64;
    counts
        .values()
        .map(|&c| {
            let p = c as f64 / n;
            -p * p.log2()
        })
        .sum()
}

/// A long random value: letters and digits mixed, and as random as a
/// generated key (an identifier, a path or a sentence is not).
pub fn random_value(value: &str) -> bool {
    let has_digit = value.chars().any(|c| c.is_ascii_digit());
    let has_alpha = value.chars().any(|c| c.is_ascii_alphabetic());
    let path_like = value.contains("://") || value.matches('/').count() > 2;
    value.len() >= 20 && has_digit && has_alpha && !path_like && entropy(value) >= 3.5
}

fn provider_kind(line: &str) -> Option<&'static str> {
    PROVIDER
        .iter()
        .find(|(_, re)| {
            re.find_iter(line)
                .any(|m| !placeholder(m.as_str()) && !m.as_str().contains("EXAMPLE"))
        })
        .map(|(k, _)| *k)
}

/// The secrets in `content` (a file at `path` as it would be committed).
pub fn secret_hits(path: &str, content: &str) -> Vec<SecretHit> {
    if is_lockfile(path) {
        return Vec::new();
    }
    let fixture = is_fixture_path(path);
    let plain = plain_config(path);
    let lines: Vec<&str> = content.lines().collect();
    let mut hits = Vec::new();
    for (i, line) in lines.iter().enumerate() {
        let hit = |kind| SecretHit {
            path: path.to_string(),
            line: i + 1,
            kind,
        };
        if let Some(kind) = provider_kind(line) {
            hits.push(hit(kind));
            continue;
        }
        if fixture {
            continue;
        }
        if PRIVATE_KEY.is_match(line)
            && lines
                .get(i + 1)
                .is_some_and(|next| KEY_BODY.is_match(next.trim()))
        {
            hits.push(hit("a private key"));
            continue;
        }
        let assigned = QUOTED.captures_iter(line).chain(
            plain
                .then(|| UNQUOTED.captures_iter(line))
                .into_iter()
                .flatten(),
        );
        for c in assigned {
            let value = c.get(1).map_or("", |m| m.as_str());
            if random_value(value) && !placeholder(value) {
                hits.push(hit("a secret value given to a name that says secret"));
                break;
            }
        }
    }
    hits
}

/// The secrets the change adds: [`secret_hits`] of `content` on lines that
/// `before` (the file on the branch now, `None` for a new file) doesn't
/// already hold.
pub fn new_secret_hits(path: &str, content: &str, before: Option<&str>) -> Vec<SecretHit> {
    let old: std::collections::HashSet<&str> =
        before.map(|b| b.lines().collect()).unwrap_or_default();
    let lines: Vec<&str> = content.lines().collect();
    secret_hits(path, content)
        .into_iter()
        .filter(|h| lines.get(h.line - 1).is_none_or(|l| !old.contains(l)))
        .collect()
}

/// The kind of secret an identifier holds, if any: a provider token or a
/// private key only. An id is random by design (an evidence id is `ev_` and
/// a random uuid), so "a long random value" says nothing about it; an id is
/// also shape-limited to letters, digits, `_` and `-`, so it can't carry a
/// `name=value` either.
pub fn id_hit(text: &str) -> Option<&'static str> {
    if let Some(kind) = provider_kind(text) {
        return Some(kind);
    }
    PRIVATE_KEY.is_match(text).then_some("a private key")
}

/// The kind of secret a short string (a note, a question, a path, a first
/// word) holds, if any. Stricter than the file scan: any long random token
/// counts, named or not.
pub fn text_hit(text: &str) -> Option<&'static str> {
    if let Some(kind) = provider_kind(text) {
        return Some(kind);
    }
    if PRIVATE_KEY.is_match(text) {
        return Some("a private key");
    }
    for c in INLINE.captures_iter(text) {
        let value = c.get(1).map_or("", |m| m.as_str());
        if !placeholder(value) && value.len() >= 20 {
            return Some("a secret value given to a name that says secret");
        }
    }
    if LONG_TOKEN
        .find_iter(text)
        .any(|m| random_value(m.as_str()) && entropy(m.as_str()) >= 4.0 && !placeholder(m.as_str()))
    {
        return Some("a long random value");
    }
    None
}

/// `text` with every secret-looking token replaced by `[hidden]`, for a
/// log line or a CI log sent to a machine.
pub fn scrub(text: &str) -> String {
    let mut out = text.to_string();
    for (_, re) in PROVIDER.iter() {
        out = re.replace_all(&out, "[hidden]").into_owned();
    }
    out = INLINE
        .replace_all(&out, |c: &regex::Captures| {
            let whole = c.get(0).map_or("", |m| m.as_str());
            let value = c.get(1).map_or("", |m| m.as_str());
            if placeholder(value) {
                whole.to_string()
            } else {
                whole.replace(value, "[hidden]")
            }
        })
        .into_owned();
    LONG_TOKEN
        .replace_all(&out, |c: &regex::Captures| {
            let v = c.get(0).map_or("", |m| m.as_str());
            if random_value(v) && entropy(v) >= 4.0 && !placeholder(v) {
                "[hidden]".to_string()
            } else {
                v.to_string()
            }
        })
        .into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_tokens_are_found_anywhere() {
        let hits = secret_hits(
            "src/config.ts",
            "const a = 1;\nconst k = 'AKIAQWERTYUIOPASDFGH';\n",
        );
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].line, 2);
        assert_eq!(hits[0].kind, "an AWS access key");
        assert!(!hits[0].said().contains("AKIA"));
        // In a test file too.
        assert_eq!(
            secret_hits(
                "tests/a.test.ts",
                "x = 'ghp_aB3dE5fG7hJ9kL1mN3pQ5rS7tU9vW1xY3zA5'"
            )
            .len(),
            1
        );
    }

    #[test]
    fn named_random_values_count_outside_tests_only() {
        let line = "api_key = \"q8Xr2LmZ7vNw4KpT9sYb3HcJ\"\n";
        assert_eq!(secret_hits("src/a.py", line).len(), 1);
        assert!(secret_hits("tests/fixtures/a.py", line).is_empty());
        assert!(secret_hits("src/a.py", "api_key = \"your_api_key_here_please\"\n").is_empty());
        assert!(secret_hits("package-lock.json", line).is_empty());
        // Unquoted only in config files.
        assert_eq!(
            secret_hits(".env.production", "DB_PASSWORD=q8Xr2LmZ7vNw4KpT9sYb3HcJ\n").len(),
            1
        );
    }

    #[test]
    fn a_key_block_needs_its_body() {
        let key = "-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEAu1SU1LfVLPHCozMxH2Mo4lgOEePzNm0tRgeLezV6ffAt0gun\n";
        assert_eq!(secret_hits("deploy/key.txt", key).len(), 1);
        assert!(secret_hits(
            "src/pem.ts",
            "if (s.includes('-----BEGIN RSA PRIVATE KEY-----'))"
        )
        .is_empty());
    }

    #[test]
    fn only_added_lines_are_the_change() {
        let before = "token = \"q8Xr2LmZ7vNw4KpT9sYb3HcJ\"\n";
        let after = "token = \"q8Xr2LmZ7vNw4KpT9sYb3HcJ\"\nother = 1\n";
        assert!(new_secret_hits("src/a.rb", after, Some(before)).is_empty());
        assert_eq!(new_secret_hits("src/a.rb", after, None).len(), 1);
    }

    #[test]
    fn text_is_stricter() {
        assert!(text_hit("ran the tests, 3 failed").is_none());
        assert!(text_hit("src/address/validate.ts").is_none());
        assert!(text_hit("export TOKEN=q8Xr2LmZ7vNw4KpT9sYb3HcJ").is_some());
        assert!(text_hit("value Zq8Xr2LmZ7vNw4KpT9sYb3HcJxW5eR1tY6uI").is_some());
        assert!(text_hit("sk-ant-api03-Qw7rT2yU9iO4pA6sD1fG8hJ3kL5zX0cV").is_some());
        let s = scrub("Bearer ghp_aB3dE5fG7hJ9kL1mN3pQ5rS7tU9vW1xY3zA5 then password=q8Xr2LmZ7vNw4KpT9sYb3HcJ");
        assert!(!s.contains("ghp_"));
        assert!(!s.contains("q8Xr2"));
        assert!(s.contains("password="));
    }
}
