//! Which paths a local run may name in progress, and may write in an
//! upload. Both sides apply the same rules: the runner before anything
//! leaves the machine, the server again on arrival.

/// A path as a repository-relative, normalized string, or `None` when it
/// is not one: absolute, empty, with `..`, `.` or empty segments, a
/// backslash, a NUL or control character, or longer than 400 bytes.
pub fn normal(path: &str) -> Option<String> {
    let p = path.trim();
    if p.is_empty() || p.len() > 400 || p.starts_with('/') || p.contains('\\') {
        return None;
    }
    if p.chars().any(|c| c.is_control()) {
        return None;
    }
    let p = p.strip_prefix("./").unwrap_or(p);
    let mut out = Vec::new();
    for seg in p.split('/') {
        if seg.is_empty() || seg == "." || seg == ".." {
            return None;
        }
        out.push(seg);
    }
    if out.first().is_some_and(|s| s.eq_ignore_ascii_case(".git")) {
        return None;
    }
    Some(out.join("/"))
}

fn base(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

/// A file whose name says it holds secrets: never named in progress, and
/// never shown by name on the dashboard.
pub fn secret_shaped(path: &str) -> bool {
    let b = base(path).to_ascii_lowercase();
    b.starts_with(".env")
        || b.ends_with(".pem")
        || b.ends_with(".key")
        || b.ends_with(".p12")
        || b.ends_with(".pfx")
        || b.starts_with("id_rsa")
        || b.starts_with("id_ed25519")
        || b.starts_with("id_ecdsa")
        || b.starts_with("id_dsa")
        || b == ".netrc"
        || b == ".npmrc"
        || b == ".pypirc"
        || b == "credentials"
        || b.ends_with(".kubeconfig")
}

/// Why an upload may never change a path, whatever the plan says (the
/// upload gate refuses it, naming the path).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refused {
    /// CI workflows and actions: they run with the repository's secrets.
    Workflow,
    /// CODEOWNERS: who must review a change.
    Codeowners,
    /// Git hooks and what installs them: they run on people's machines.
    GitHook,
    /// Submodules.
    Submodule,
    /// Claude Code and MCP settings, and CoderHelm's own files: they run
    /// on the next person's machine.
    AgentConfig,
    /// Files that run in a shell or point package managers elsewhere.
    ShellOrRegistry,
    /// Another CI provider's configuration.
    OtherCi,
}

impl Refused {
    pub fn code(self) -> &'static str {
        match self {
            Refused::Workflow => "workflow",
            Refused::Codeowners => "codeowners",
            Refused::GitHook => "git_hook",
            Refused::Submodule => "submodule",
            Refused::AgentConfig => "agent_config",
            Refused::ShellOrRegistry => "shell_or_registry",
            Refused::OtherCi => "other_ci",
        }
    }

    pub fn why(self) -> &'static str {
        match self {
            Refused::Workflow => {
                "CI workflow files change what runs on CI with the repository's secrets"
            }
            Refused::Codeowners => "CODEOWNERS decides who must review a change",
            Refused::GitHook => "git hooks run on people's machines",
            Refused::Submodule => "a submodule brings in code from another repository",
            Refused::AgentConfig => "agent and MCP settings run on the next person's machine",
            Refused::ShellOrRegistry => {
                "this file runs in a shell or points package managers somewhere else"
            }
            Refused::OtherCi => "CI configuration changes what runs on CI",
        }
    }
}

const CODEOWNERS: &[&str] = &["codeowners", ".github/codeowners", "docs/codeowners"];
const HOOK_DIRS: &[&str] = &[".husky/", ".githooks/", ".git-hooks/", ".git/"];
const HOOK_FILES: &[&str] = &[
    "lefthook.yml",
    "lefthook.yaml",
    ".lefthook.yml",
    ".lefthook.yaml",
    "lefthook-local.yml",
    ".pre-commit-config.yaml",
    ".pre-commit-hooks.yaml",
];
const SHELL_OR_REGISTRY: &[&str] = &[
    ".envrc",
    ".npmrc",
    ".yarnrc",
    ".yarnrc.yml",
    "pip.conf",
    ".pypirc",
    ".netrc",
];
const OTHER_CI: &[&str] = &[
    ".gitlab-ci.yml",
    "jenkinsfile",
    "azure-pipelines.yml",
    "bitbucket-pipelines.yml",
    ".travis.yml",
    "appveyor.yml",
];

/// The rule an upload breaks by changing `path` (normalized), if any.
pub fn refused(path: &str) -> Option<Refused> {
    let low = path.to_ascii_lowercase();
    let b = base(&low);
    if low.starts_with(".github/workflows/") || low.starts_with(".github/actions/") {
        return Some(Refused::Workflow);
    }
    if CODEOWNERS.contains(&low.as_str()) {
        return Some(Refused::Codeowners);
    }
    if HOOK_DIRS.iter().any(|d| low.starts_with(d)) || HOOK_FILES.contains(&low.as_str()) {
        return Some(Refused::GitHook);
    }
    if b == ".gitmodules" {
        return Some(Refused::Submodule);
    }
    if low.starts_with(".claude/")
        || low.contains("/.claude/")
        || b == ".mcp.json"
        || b.starts_with(".coderhelm")
        || low.starts_with(".coderhelm/")
        || b == "claude.local.md"
    {
        return Some(Refused::AgentConfig);
    }
    if SHELL_OR_REGISTRY.contains(&b) || b.starts_with(".yarnrc") {
        return Some(Refused::ShellOrRegistry);
    }
    if OTHER_CI.contains(&low.as_str())
        || low.starts_with(".circleci/")
        || low.starts_with(".buildkite/")
        || low.starts_with(".drone")
    {
        return Some(Refused::OtherCi);
    }
    None
}

/// Guide files: changed only when the plan names them (CoderHelm proposes
/// changes to them through its own small pull requests).
pub fn guide_file(path: &str) -> bool {
    let b = base(path).to_ascii_lowercase();
    b == "agents.md" || b == "claude.md"
}

/// Where an executable file is expected without the plan naming it.
pub fn executable_ok(path: &str) -> bool {
    let low = path.to_ascii_lowercase();
    low.starts_with("scripts/")
        || low.starts_with("bin/")
        || low.contains("/scripts/")
        || low.contains("/bin/")
}

/// A test file or folder, by its path (for the test-integrity flags).
pub fn test_path(path: &str) -> bool {
    let low = path.to_ascii_lowercase();
    let b = base(&low);
    b.contains(".test.")
        || b.contains(".spec.")
        || b.starts_with("test_")
        || b.ends_with("_test.go")
        || b.ends_with("_test.py")
        || b.ends_with("_test.rs")
        || b.ends_with("_spec.rb")
        || low
            .split('/')
            .rev()
            .skip(1)
            .any(|d| matches!(d, "test" | "tests" | "__tests__" | "spec" | "specs" | "e2e"))
}

/// Test runner configuration (for the test-integrity flags).
pub fn test_config(path: &str) -> bool {
    let b = base(&path.to_ascii_lowercase()).to_string();
    b.starts_with("jest.config")
        || b.starts_with("vitest.config")
        || b.starts_with("playwright.config")
        || b.starts_with("karma.conf")
        || b == "pytest.ini"
        || b == "tox.ini"
        || b == "conftest.py"
        || b == ".mocharc.json"
        || b == ".mocharc.yml"
        || b == "phpunit.xml"
        || b == ".nycrc"
        || b == "codecov.yml"
        || b == ".coveragerc"
}

/// Package manifests: a change to one means the lockfile is written again
/// by the server, never taken from the upload.
pub fn manifest(path: &str) -> bool {
    matches!(
        base(path),
        "package.json"
            | "Cargo.toml"
            | "pyproject.toml"
            | "Pipfile"
            | "requirements.txt"
            | "Gemfile"
            | "go.mod"
            | "composer.json"
            | "pubspec.yaml"
            | "mix.exs"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_plain_relative_paths_are_normal() {
        assert_eq!(normal("./src/a.ts").as_deref(), Some("src/a.ts"));
        for bad in [
            "/etc/passwd",
            "../x",
            "a/../../b",
            "a//b",
            "a\\b",
            "",
            ".git/config",
            "a/\u{7}b",
        ] {
            assert_eq!(normal(bad), None, "{bad}");
        }
    }

    #[test]
    fn every_listed_path_is_refused() {
        for (p, r) in [
            (".github/workflows/ci.yml", Refused::Workflow),
            (".github/actions/x/action.yml", Refused::Workflow),
            ("CODEOWNERS", Refused::Codeowners),
            (".github/CODEOWNERS", Refused::Codeowners),
            ("docs/CODEOWNERS", Refused::Codeowners),
            (".gitmodules", Refused::Submodule),
            (".husky/pre-commit", Refused::GitHook),
            (".githooks/pre-push", Refused::GitHook),
            ("lefthook.yml", Refused::GitHook),
            (".pre-commit-config.yaml", Refused::GitHook),
            (".claude/settings.json", Refused::AgentConfig),
            ("web/.claude/settings.json", Refused::AgentConfig),
            (".mcp.json", Refused::AgentConfig),
            (".coderhelm.yml", Refused::AgentConfig),
            (".envrc", Refused::ShellOrRegistry),
            (".npmrc", Refused::ShellOrRegistry),
            ("app/.yarnrc.yml", Refused::ShellOrRegistry),
            ("pip.conf", Refused::ShellOrRegistry),
            (".gitlab-ci.yml", Refused::OtherCi),
            (".circleci/config.yml", Refused::OtherCi),
            ("Jenkinsfile", Refused::OtherCi),
            (".buildkite/pipeline.yml", Refused::OtherCi),
        ] {
            assert_eq!(refused(p), Some(r), "{p}");
        }
        for ok in [
            "src/main.rs",
            "docs/guide.md",
            "github/workflows.md",
            "package.json",
        ] {
            assert_eq!(refused(ok), None, "{ok}");
        }
    }

    #[test]
    fn secret_shaped_names() {
        for p in [
            ".env",
            "config/.env.local",
            "certs/server.pem",
            "id_rsa",
            "k.key",
        ] {
            assert!(secret_shaped(p), "{p}");
        }
        assert!(!secret_shaped("src/env.ts"));
    }

    #[test]
    fn tests_and_their_config() {
        assert!(test_path("src/a.test.ts"));
        assert!(test_path("tests/unit/a.py"));
        assert!(test_path("pkg/a_test.go"));
        assert!(!test_path("src/testing.ts"));
        assert!(test_config("jest.config.js"));
        assert!(test_config("api/pytest.ini"));
    }
}
