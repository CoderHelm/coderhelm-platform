//! What CoderHelm never commits to a repository, whoever in CoderHelm
//! wrote it: the coder's own write tools, a generator or lockfile repair
//! run in the sandbox, a fix round landing, or any other pass.
//!
//! Every write to GitHub goes through the GitHub client's `write_file` and
//! `batch_write_from`, and both ask this module first:
//!
//! - **Guarded paths** ([`guarded_path`]): CI workflows and actions,
//!   CODEOWNERS and git hooks change who reviews a change or what runs on
//!   CI and on people's machines. The coder's write tools already refuse
//!   workflows; this is the same guard where every write passes, so a file
//!   a sandbox command produced can't slip one in. A write of one is
//!   refused ([`PathRefused`]). A setup pull request a person asked for
//!   (the e2e workflow) is the one writer allowed a workflow.
//! - **Secrets** ([`secret_hits`], [`new_secret_hits`]): an access key, a
//!   private key, a provider token, or a long random value given to a name
//!   that says secret. Only lines the change adds count: a line already on
//!   the branch is not this change's. A hit stops the push ([`Stopped`])
//!   and the run waits on a person. The words name the file, the line and
//!   the kind of secret, never the value.
//!
//! What is never read as a secret: lockfiles (their integrity hashes are
//! long random strings), placeholders and documented example values, and,
//! in test and fixture files, private keys and long random values (tests
//! keep generated keys there). Provider tokens count everywhere.

use std::sync::LazyLock;

use regex::Regex;

// ── Guarded paths ──────────────────────────────────────────────────────────

/// A path CoderHelm never changes on its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Guarded {
    /// `.github/workflows/` or `.github/actions/`.
    Workflow,
    /// `CODEOWNERS` where GitHub reads it.
    Codeowners,
    /// A git hook, or the config that installs hooks.
    GitHook,
}

impl Guarded {
    /// Why it is guarded, for the refusal.
    pub fn why(self) -> &'static str {
        match self {
            Guarded::Workflow => {
                "CI workflow files change what runs on CI with the repository's secrets"
            }
            Guarded::Codeowners => "CODEOWNERS decides who must review a change",
            Guarded::GitHook => "git hooks run on people's machines",
        }
    }
}

/// Where GitHub reads CODEOWNERS.
const CODEOWNERS: &[&str] = &["CODEOWNERS", ".github/CODEOWNERS", "docs/CODEOWNERS"];

/// Folders whose files are git hooks.
const HOOK_DIRS: &[&str] = &[".husky/", ".githooks/", ".git-hooks/", ".git/"];

/// Files that install git hooks.
const HOOK_CONFIGS: &[&str] = &[
    "lefthook.yml",
    "lefthook.yaml",
    ".lefthook.yml",
    ".lefthook.yaml",
    "lefthook-local.yml",
];

/// The guard a path falls under, if any.
pub fn guarded_path(path: &str) -> Option<Guarded> {
    let p = path.trim().trim_start_matches("./").trim_start_matches('/');
    let low = p.to_ascii_lowercase();
    if low.starts_with(".github/workflows/") || low.starts_with(".github/actions/") {
        return Some(Guarded::Workflow);
    }
    if CODEOWNERS.contains(&p) {
        return Some(Guarded::Codeowners);
    }
    if HOOK_DIRS.iter().any(|d| low.starts_with(d)) || HOOK_CONFIGS.contains(&low.as_str()) {
        return Some(Guarded::GitHook);
    }
    None
}

/// A write refused for its path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PathRefused {
    pub path: String,
    pub guarded: Guarded,
}

impl std::fmt::Display for PathRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Not written: CoderHelm doesn't change `{}` ({}). Leave this file as it is and \
             go on with the rest of the change.",
            self.path,
            self.guarded.why()
        )
    }
}

impl std::error::Error for PathRefused {}

// ── Secrets ────────────────────────────────────────────────────────────────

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
static PROVIDER: LazyLock<Vec<(&'static str, Regex)>> = LazyLock::new(|| {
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
    ]
    .into_iter()
    .map(|(k, r)| (k, Regex::new(r).expect("provider pattern")))
    .collect()
});

/// The first line of a private key block.
static PRIVATE_KEY: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"-----BEGIN (?:RSA |EC |DSA |OPENSSH |ENCRYPTED |PGP )?PRIVATE KEY(?: BLOCK)?-----")
        .expect("private key pattern")
});

/// A line of a key's base64 body.
static KEY_BODY: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Za-z0-9+/=]{40,}$").expect("key body pattern"));

/// Words in a name that say it holds a secret.
const SECRET_NAME: &str = r"[A-Za-z0-9_.-]*(?:secret|token|passw(?:or)?d|pwd|api[_-]?key|apikey|access[_-]?key|private[_-]?key|credential|auth[_-]?key)[A-Za-z0-9_.-]*";

/// `name = "value"`, `name: 'value'`, `"name": "value"` in any file.
static QUOTED: LazyLock<Regex> = LazyLock::new(|| {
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

/// A test or a fixture, by its path.
pub fn is_fixture_path(path: &str) -> bool {
    let low = path.to_ascii_lowercase();
    let base = base_name(&low);
    let mut dirs = low.split('/').rev().skip(1);
    super::is_test_file(&low)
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
fn placeholder(value: &str) -> bool {
    let low = value.to_ascii_lowercase();
    if PLACEHOLDER_WORDS.iter().any(|w| low.contains(w)) {
        return true;
    }
    // A reference, not a value: `${VAR}`, `{{ secrets.X }}`, `<token>`,
    // `process.env.X`, `$X`.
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
fn entropy(value: &str) -> f64 {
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
fn random_value(value: &str) -> bool {
    let has_digit = value.chars().any(|c| c.is_ascii_digit());
    let has_alpha = value.chars().any(|c| c.is_ascii_alphabetic());
    let path_like = value.contains("://") || value.matches('/').count() > 2;
    value.len() >= 20 && has_digit && has_alpha && !path_like && entropy(value) >= 3.5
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
        if let Some((kind, _)) = PROVIDER.iter().find(|(_, re)| {
            re.find_iter(line)
                .any(|m| !placeholder(m.as_str()) && !m.as_str().contains("EXAMPLE"))
        }) {
            hits.push(hit(kind));
            continue;
        }
        if fixture {
            continue;
        }
        // A key block: the header, then its body on the next line (a
        // header alone is a string some code looks for).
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
    let hits = secret_hits(path, content);
    let Some(before) = before else {
        return hits;
    };
    if hits.is_empty() {
        return hits;
    }
    let old: std::collections::HashSet<&str> = before.lines().map(str::trim).collect();
    let lines: Vec<&str> = content.lines().collect();
    hits.into_iter()
        .filter(|h| {
            lines
                .get(h.line - 1)
                .is_none_or(|l| !old.contains(l.trim()))
        })
        .collect()
}

// ── The stop ───────────────────────────────────────────────────────────────

/// How a stop for a secret starts, wherever its words are carried.
pub const STOP_LEAD: &str = "Stopped before pushing: ";

/// A push stopped because the change holds a secret.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stopped {
    pub hits: Vec<SecretHit>,
}

impl Stopped {
    /// What the person reads: where, never the value.
    pub fn detail(&self) -> String {
        let shown: Vec<String> = self.hits.iter().take(5).map(SecretHit::said).collect();
        let more = self.hits.len().saturating_sub(shown.len());
        format!(
            "the change would commit what looks like a secret at {}{}. CoderHelm never pushes \
             a credential, so nothing was pushed, and the value isn't shown here.",
            shown.join(", "),
            if more > 0 {
                format!(" and {more} more")
            } else {
                String::new()
            }
        )
    }
}

impl std::fmt::Display for Stopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{STOP_LEAD}{}", self.detail())
    }
}

impl std::error::Error for Stopped {}

/// The stop's sentence when `text` (an error's words, however it was
/// wrapped) carries one.
pub fn stopped_in(text: &str) -> Option<String> {
    let at = text.find(STOP_LEAD)?;
    let rest = &text[at + STOP_LEAD.len()..];
    let end = rest
        .find("the value isn't shown here.")
        .map_or(rest.len(), |i| i + "the value isn't shown here.".len());
    Some(rest[..end].trim().to_string())
}

/// What the person does about a stop.
pub fn stop_action() -> String {
    crate::run_wake::by_comment(
        "Check the file and line named above: if the value is a real credential, rotate it and \
         say where the code should read it from instead (an environment variable or a secret \
         store)",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    // Every token-shaped value is built at run time from its parts, so no
    // file in this repository holds one.
    fn aws_key() -> String {
        format!("{}{}", "AK", "IAQ4ZT7RWX2N6PLMV3")
    }
    fn github_token() -> String {
        format!("{}_{}", "ghp", "R8kq2ZxV7mWb4Lt9Nc3Yf6Hd1Ps5Jg0Ae8Uo")
    }
    fn slack_token() -> String {
        format!(
            "{}-{}",
            "xoxb", "2741958306-8812047731-Qk7RtZp3VwXm9Ls2Nb4Hc6Df"
        )
    }
    fn random40() -> String {
        format!("{}{}", "q7Rk2ZxV9mWb4Lt8Nc3Y", "f6Hd1Ps5Jg0Ae7Uo2Kz4")
    }

    fn kinds(path: &str, text: &str) -> Vec<&'static str> {
        secret_hits(path, text)
            .into_iter()
            .map(|h| h.kind)
            .collect()
    }

    #[test]
    fn provider_tokens_are_found_on_their_line() {
        let text = format!(
            "const region = \"us-east-1\";\nconst id = \"{}\";\nlet gh = \"{}\";\nslack = \"{}\"\n",
            aws_key(),
            github_token(),
            slack_token()
        );
        let hits = secret_hits("src/config.ts", &text);
        assert_eq!(
            hits.iter().map(|h| (h.line, h.kind)).collect::<Vec<_>>(),
            vec![
                (2, "an AWS access key"),
                (3, "a GitHub token"),
                (4, "a Slack token")
            ]
        );
    }

    #[test]
    fn a_private_key_block_is_found_but_a_header_alone_is_not() {
        let block = format!(
            "-----BEGIN {} KEY-----\n{}{}\n-----END {} KEY-----\n",
            "RSA PRIVATE",
            "MIIEowIBAAKCAQEAq7Rk2ZxV9mWb4Lt8Nc3Yf6Hd1Ps5Jg0Ae7Uo",
            "2Kz4Q9wErTyUiOpAsDfGhJkL",
            "RSA PRIVATE"
        );
        assert_eq!(kinds("deploy/key.pem", &block), vec!["a private key"]);
        // Code that looks for a key names its header.
        let code = format!(
            "if text.contains(\"-----BEGIN {} KEY-----\") {{\n    redact();\n}}\n",
            "RSA PRIVATE"
        );
        assert!(secret_hits("src/redact.rs", &code).is_empty());
    }

    #[test]
    fn a_random_value_given_to_a_secret_name_is_found() {
        let r = random40();
        for (path, line) in [
            ("src/app.py", format!("API_TOKEN = \"{r}\"")),
            ("src/app.ts", format!("const clientSecret = '{r}';")),
            ("config/app.json", format!("  \"db_password\": \"{r}\",")),
            (".env", format!("STRIPE_SECRET_KEY={r}")),
            ("deploy/values.yaml", format!("  apiKey: {r}")),
        ] {
            assert_eq!(
                kinds(path, &line),
                vec!["a secret value given to a name that says secret"],
                "{path}"
            );
        }
    }

    #[test]
    fn plain_code_and_references_are_not_secrets() {
        let r = random40();
        for (path, line) in [
            // Read from somewhere else.
            (
                "src/app.ts",
                "const token = process.env.GITHUB_TOKEN_FOR_THE_APP;".to_string(),
            ),
            (
                ".env.example",
                "API_TOKEN=${API_TOKEN_FROM_THE_VAULT_STORE}".to_string(),
            ),
            (
                "ci.yml",
                "  token: ${{ secrets.DEPLOY_TOKEN_FOR_PROD }}".to_string(),
            ),
            // A name, not a value.
            (
                "src/app.py",
                "TOKEN_HEADER = \"X-Request-Token-Header-Name\"".to_string(),
            ),
            (
                "src/app.ts",
                "const passwordField = 'input[name=password_confirm]';".to_string(),
            ),
            // Placeholders and documented examples.
            (
                ".env.example",
                "API_KEY=your_api_key_goes_here_please".to_string(),
            ),
            ("README.md", format!("AWS key: {}EXAMPLE", "AKIAIOSFODNN7")),
            (
                "src/app.py",
                "secret = \"xxxxxxxxxxxxxxxxxxxxxxxx\"".to_string(),
            ),
            // A random value under a name that says nothing about secrets.
            ("src/app.ts", format!("const buildId = \"{r}\";")),
            // An unquoted value in code is a call or a name, never read.
            ("src/app.py", format!("api_key = load_key({r})")),
        ] {
            assert!(secret_hits(path, &line).is_empty(), "{path}: {line}");
        }
    }

    #[test]
    fn lockfiles_are_never_read_as_secrets() {
        let integrity = format!(
            "      \"integrity\": \"sha512-{}{}==\",\n      \"resolved_token\": \"{}\"\n",
            random40(),
            random40(),
            random40()
        );
        for lock in [
            "package-lock.json",
            "web/yarn.lock",
            "pnpm-lock.yaml",
            "Cargo.lock",
            "go.sum",
        ] {
            assert!(secret_hits(lock, &integrity).is_empty(), "{lock}");
        }
    }

    #[test]
    fn test_fixtures_keep_generated_keys_and_random_values() {
        let key = format!(
            "-----BEGIN {} KEY-----\n{}\n",
            "PRIVATE", "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7"
        );
        let value = format!("const apiToken = \"{}\";", random40());
        for path in [
            "tests/fixtures/key.pem",
            "src/__tests__/auth.test.ts",
            "pkg/auth/auth_test.go",
            "spec/fixtures/config.yml",
            "testdata/client.json",
        ] {
            assert!(secret_hits(path, &key).is_empty(), "{path}");
            assert!(secret_hits(path, &value).is_empty(), "{path}");
        }
        // A real provider token is a leak wherever it is.
        let leaked = format!("const token = \"{}\";", github_token());
        assert_eq!(
            kinds("src/__tests__/auth.test.ts", &leaked),
            vec!["a GitHub token"]
        );
        // A fixture's fake one is not.
        let fake = "const token = \"ghp_000000000000000000000000000000000000\";";
        assert!(secret_hits("src/__tests__/auth.test.ts", fake).is_empty());
    }

    #[test]
    fn only_lines_the_change_adds_count() {
        let old = format!("const id = \"{}\";\nconst a = 1;\n", aws_key());
        let new = format!("{old}const b = 2;\n");
        assert!(new_secret_hits("src/x.ts", &new, Some(&old)).is_empty());
        let added = format!("{old}const gh = \"{}\";\n", github_token());
        let hits = new_secret_hits("src/x.ts", &added, Some(&old));
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].line, 3);
        // A new file: every line is the change's.
        assert_eq!(new_secret_hits("src/x.ts", &old, None).len(), 1);
    }

    #[test]
    fn the_stop_names_where_and_never_the_value() {
        let text = format!("let gh = \"{}\";\n", github_token());
        let stop = Stopped {
            hits: secret_hits("src/client.ts", &text),
        };
        let said = stop.to_string();
        assert!(said.starts_with(STOP_LEAD));
        assert!(said.contains("`src/client.ts` line 1 (a GitHub token)"));
        assert!(!said.contains(&github_token()));
        // Found again however the error was wrapped.
        let wrapped = format!("write_file failed: {said}: caused by something");
        let found = stopped_in(&wrapped).unwrap();
        assert!(found.contains("`src/client.ts` line 1"));
        assert!(found.ends_with("the value isn't shown here."));
        assert!(stopped_in("write_file failed: 409").is_none());
    }

    #[test]
    fn guarded_paths() {
        for (p, g) in [
            (".github/workflows/ci.yml", Guarded::Workflow),
            ("/.github/actions/setup/action.yml", Guarded::Workflow),
            ("CODEOWNERS", Guarded::Codeowners),
            (".github/CODEOWNERS", Guarded::Codeowners),
            ("docs/CODEOWNERS", Guarded::Codeowners),
            (".husky/pre-commit", Guarded::GitHook),
            (".githooks/pre-push", Guarded::GitHook),
            ("lefthook.yml", Guarded::GitHook),
        ] {
            assert_eq!(guarded_path(p), Some(g), "{p}");
        }
        for p in [
            "src/codeowners.ts",
            "docs/workflows.md",
            ".github/dependabot.yml",
            ".github/pull_request_template.md",
            "web/CODEOWNERS.md",
            "src/hooks/useAuth.ts",
        ] {
            assert_eq!(guarded_path(p), None, "{p}");
        }
        let r = PathRefused {
            path: "CODEOWNERS".into(),
            guarded: Guarded::Codeowners,
        };
        assert!(r.to_string().contains("doesn't change `CODEOWNERS`"));
    }
}
