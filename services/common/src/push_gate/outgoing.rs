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

// The scan itself is the runner's (`runner_api::scan`): one set of
// patterns for what a machine uploads and what CoderHelm pushes.
pub use runner_api::scan::{is_fixture_path, is_lockfile, new_secret_hits, secret_hits, SecretHit};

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

/// What the check finds and what it lets through, for every test of it.
#[cfg(test)]
pub(crate) mod samples {
    // Every token-shaped value is built at run time from its parts, so no
    // file in this repository holds one.
    pub(crate) fn aws_key() -> String {
        format!("{}{}", "AK", "IAQ4ZT7RWX2N6PLMV3")
    }
    pub(crate) fn github_token() -> String {
        format!("{}_{}", "ghp", "R8kq2ZxV7mWb4Lt9Nc3Yf6Hd1Ps5Jg0Ae8Uo")
    }
    pub(crate) fn slack_token() -> String {
        format!(
            "{}-{}",
            "xoxb", "2741958306-8812047731-Qk7RtZp3VwXm9Ls2Nb4Hc6Df"
        )
    }
    pub(crate) fn random40() -> String {
        format!("{}{}", "q7Rk2ZxV9mWb4Lt8Nc3Y", "f6Hd1Ps5Jg0Ae7Uo2Kz4")
    }

    pub(crate) fn private_key() -> String {
        format!(
            "-----BEGIN {k} KEY-----\n{}{}\n{}\n-----END {k} KEY-----",
            "MIIEowIBAAKCAQEAq7Rk2ZxV9mWb4Lt8Nc3Yf6Hd1Ps5Jg0Ae7Uo",
            "2Kz4Q9wErTyUiOpAsDfGhJkL",
            "q7Rk2ZxV9mWb==",
            k = "RSA PRIVATE",
        )
    }

    /// Lines (and their file) that hold no secret.
    pub(crate) fn harmless_lines() -> Vec<(&'static str, String)> {
        let r = random40();
        vec![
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
        ]
    }
}

#[cfg(test)]
mod tests {

    /// What CoderHelm never pushes on its own, a machine's upload never
    /// brings in either: the upload gate refuses every guarded path.
    #[test]
    fn every_guarded_path_is_refused_at_upload() {
        let mut paths: Vec<String> = vec![
            ".github/workflows/ci.yml".into(),
            ".github/actions/setup/action.yml".into(),
        ];
        paths.extend(CODEOWNERS.iter().map(|p| p.to_string()));
        paths.extend(HOOK_DIRS.iter().map(|d| format!("{d}pre-commit")));
        paths.extend(HOOK_CONFIGS.iter().map(|p| p.to_string()));
        for p in &paths {
            assert!(guarded_path(p).is_some(), "{p}");
            assert!(
                runner_api::paths::refused(p).is_some(),
                "{p} is guarded but an upload may bring it in"
            );
        }
    }
    use super::samples::*;
    use super::*;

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
        for (path, line) in harmless_lines() {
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
