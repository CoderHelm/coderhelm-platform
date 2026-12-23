//! The run profile: the Claude Code settings, MCP config and command line
//! for one run, built fresh per run from a template compiled into this
//! binary. The server's [`Limits`] can narrow it (fewer commands, fewer
//! turns, a model), never widen it: its commands pass the hard-deny list
//! below or are dropped, and nothing else it sends becomes a rule.
//!
//! Every flag and settings key here is from Claude Code's docs
//! (code.claude.com/docs/en: cli-reference, headless, permissions,
//! settings, settings-reference, sandboxing).

use std::path::{Path, PathBuf};

use runner_api::run::Limits;
use serde_json::{json, Value};

/// Hosts sandboxed commands may reach: package registries and GitHub, as
/// the platform's cloud sandbox (`agent_policy::DEFAULT_EGRESS`).
pub const EGRESS: &[&str] = &[
    "registry.npmjs.org",
    "registry.yarnpkg.com",
    "npm.pkg.github.com",
    "pypi.org",
    "files.pythonhosted.org",
    "crates.io",
    "static.crates.io",
    "index.crates.io",
    "proxy.golang.org",
    "sum.golang.org",
    "rubygems.org",
    "repo.maven.apache.org",
    "repo1.maven.org",
    "plugins.gradle.org",
    "services.gradle.org",
    "api.nuget.org",
    "github.com",
    "codeload.github.com",
    "objects.githubusercontent.com",
    "raw.githubusercontent.com",
    "nodejs.org",
    "releases.hashicorp.com",
    "www.hashicorp.com",
    "playwright.azureedge.net",
    "cdn.playwright.dev",
];

/// Bash rules every run denies.
pub const DENY_BASH: &[&str] = &[
    "Bash(git push)",
    "Bash(git push *)",
    "Bash(git remote *)",
    "Bash(git config *)",
    "Bash(git credential *)",
    "Bash(git submodule *)",
    "Bash(git -c *)",
    "Bash(curl)",
    "Bash(curl *)",
    "Bash(wget)",
    "Bash(wget *)",
    "Bash(gh)",
    "Bash(gh *)",
    "Bash(sudo *)",
    "Bash(su *)",
    "Bash(ssh *)",
    "Bash(scp *)",
    "Bash(sftp *)",
    "Bash(rsync *)",
    "Bash(nc *)",
    "Bash(ncat *)",
    "Bash(telnet *)",
    "Bash(security *)",
    "Bash(osascript *)",
    "Bash(launchctl *)",
    "Bash(systemctl *)",
    "Bash(crontab *)",
];

/// Shell readers that would show a brought-along `.env` file's values to
/// Claude: the file is the app's (its commands load it inside the sandbox),
/// never Claude's to read, the same as `Read(**/.env*)`.
pub const ENV_READERS: &[&str] = &[
    "cat", "head", "tail", "less", "more", "grep", "rg", "sed", "awk", "strings", "xxd", "od",
    "base64", "cut", "sort", "diff", "cp", "mv",
];

/// The deny rules for [`ENV_READERS`], and for printing the whole
/// environment.
pub fn env_read_denials() -> Vec<String> {
    let mut out = Vec::new();
    for t in ENV_READERS {
        out.push(format!("Bash({t} .env*)"));
        out.push(format!("Bash({t} *.env*)"));
        out.push(format!("Bash({t} * .env*)"));
    }
    for r in [
        "Bash(env)",
        "Bash(printenv)",
        "Bash(printenv *)",
        "Bash(export -p)",
        "Bash(set)",
    ] {
        out.push(r.into());
    }
    out
}

/// Credential places Claude's file tools may never read (home-relative).
pub const DENY_READ_HOME: &[&str] = &[
    "~/.ssh/**",
    "~/.aws/**",
    "~/.kube/**",
    "~/.config/gh/**",
    "~/.docker/**",
    "~/.npmrc",
    "~/.netrc",
    "~/.git-credentials",
    "~/.gnupg/**",
];

// The first words a server command may never start with (shared with the
// server, which refuses them in the team policy and person settings).
use runner_api::commands::HARD_DENY_FIRST_WORDS as HARD_DENY_WORDS;

/// Interpreters and runners that take arbitrary code: allowed only with a
/// fixed subcommand, never alone.
const NEEDS_SUBCOMMAND: &[&str] = &[
    "node", "python", "python3", "ruby", "perl", "bash", "sh", "zsh", "fish", "deno", "bun", "npx",
    "pnpx", "uv", "uvx", "pipx", "php", "java", "dotnet",
];

/// git subcommands a run may never be allowed.
const GIT_DENY: &[&str] = &[
    "push",
    "remote",
    "config",
    "credential",
    "submodule",
    "fetch",
    "pull",
    "clone",
    "daemon",
    "send-email",
    "filter-branch",
    "-c",
    "-C",
    "--git-dir",
    "--work-tree",
    "--exec-path",
];

/// Why a server command was dropped, or `None` when it may become a rule.
pub fn hard_denied(cmd: &str) -> Option<&'static str> {
    let c = cmd.trim();
    if c.is_empty() || c.len() > 200 {
        return Some("empty or too long");
    }
    if c.chars().any(|ch| ch.is_control()) {
        return Some("control characters");
    }
    // One plain command: no chaining, pipes, redirects, substitution,
    // globbing, variables, quoting tricks or paths into home.
    for bad in [
        ";", "&", "|", "`", "$", ">", "<", "(", ")", "{", "}", "*", "?", "[", "]", "\\", "\"", "'",
        "~", "!", "#",
    ] {
        if c.contains(bad) {
            return Some("shell syntax");
        }
    }
    let words: Vec<&str> = c.split_whitespace().collect();
    let first = words[0];
    if first.contains('/') || first.contains('=') {
        return Some("a path or an assignment as the program");
    }
    let lower = first.to_ascii_lowercase();
    if HARD_DENY_WORDS.contains(&lower.as_str()) {
        return Some("a denied program");
    }
    if NEEDS_SUBCOMMAND.contains(&lower.as_str()) && words.len() < 2 {
        return Some("an interpreter without a fixed subcommand");
    }
    if NEEDS_SUBCOMMAND.contains(&lower.as_str())
        && matches!(words[1], "-c" | "-e" | "--eval" | "-p" | "--print" | "-r")
    {
        return Some("an interpreter running inline code");
    }
    if lower == "git" && words.get(1).is_none_or(|w| GIT_DENY.contains(w)) {
        return Some("a git command only CoderHelm runs");
    }
    if words.iter().any(|w| {
        let w = w.to_ascii_lowercase();
        w.contains(".env") || w.contains(".ssh") || w.contains(".aws") || w.starts_with('/')
    }) {
        return Some("a credential or absolute path");
    }
    None
}

/// The `Bash(...)` allow rules for the server's commands: each one that
/// passes [`hard_denied`], exactly and with arguments.
pub fn command_rules(commands: &[String]) -> (Vec<String>, Vec<String>) {
    let mut rules = Vec::new();
    let mut dropped = Vec::new();
    for c in commands {
        match hard_denied(c) {
            None => {
                let c = c.split_whitespace().collect::<Vec<_>>().join(" ");
                let exact = format!("Bash({c})");
                let with_args = format!("Bash({c} *)");
                if !rules.contains(&exact) {
                    rules.push(exact);
                    rules.push(with_args);
                }
            }
            Some(_) => dropped.push(c.clone()),
        }
    }
    (rules, dropped)
}

/// The git commands Claude may run itself, to commit in its worktree.
pub const GIT_ALLOW: &[&str] = &[
    "Bash(git status)",
    "Bash(git status *)",
    "Bash(git diff)",
    "Bash(git diff *)",
    "Bash(git log *)",
    "Bash(git show *)",
    "Bash(git add *)",
    "Bash(git commit *)",
    "Bash(git rm *)",
    "Bash(git mv *)",
    "Bash(git restore *)",
];

/// The standard build, test, lint and format commands of the common
/// languages, allowed in every run without a rule of the team's. They run
/// in the sandbox (writes stay in the worktree, the network on [`EGRESS`]),
/// and [`DENY_BASH`] and the read denials still win. Every entry passes
/// [`hard_denied`] except the `./gradlew` wrapper. No shell readers (`cat`,
/// `head`, `grep`, `ls`...) and no runner of arbitrary code (`npx`, `npm
/// exec`, `uv run`): those could read the person's home folder, which the
/// sandbox doesn't hide. Claude reads files with its own tools, which stay
/// inside the copy. The repository's own scripts are added per repository;
/// anything else is asked.
pub const COMMON_DEV: &[&str] = &[
    "npm run",
    "npm test",
    "npm ci",
    "npm install",
    "pnpm run",
    "pnpm test",
    "pnpm install",
    "yarn run",
    "yarn test",
    "yarn install",
    "bun run",
    "bun test",
    "bun install",
    "pytest",
    "python -m pytest",
    "python3 -m pytest",
    "uv sync",
    "pip install -r",
    "go test",
    "go build",
    "go vet",
    "cargo build",
    "cargo test",
    "cargo check",
    "cargo clippy",
    "cargo fmt",
    "bundle exec rspec",
    "bundle exec rake",
    "bundle install",
    "rspec",
    "rake",
    "make",
    "mvn test",
    "mvn verify",
    "gradle test",
    "./gradlew test",
    "eslint",
    "prettier",
    "ruff",
    "black",
    "mypy",
    "tsc",
    "rubocop",
    "node --version",
    "python3 --version",
    "go version",
    "cargo --version",
    "git rev-parse",
    "pwd",
    "which",
];

/// The `Bash(...)` rules for [`COMMON_DEV`]: each exactly and with
/// arguments. `./gradlew` is the one path allowed, as the wrapper's own
/// name.
pub fn common_dev_rules() -> Vec<String> {
    let mut out = Vec::new();
    for c in COMMON_DEV {
        out.push(format!("Bash({c})"));
        out.push(format!("Bash({c} *)"));
    }
    out
}

/// Everything one run's profile depends on.
#[derive(Debug, Clone)]
pub struct RunProfile {
    /// The run's worktree (the working directory).
    pub worktree: PathBuf,
    /// The runner's root (`~/.coderhelm`), whose private parts are denied.
    pub root: PathBuf,
    /// The person's home folder.
    pub user_home: PathBuf,
    pub limits: Limits,
    pub keep_sessions: bool,
}

fn abs_rule(tool: &str, p: &Path, tail: &str) -> String {
    // `//path` is an absolute path in a permission rule.
    let s = p.to_string_lossy();
    let s = s.trim_end_matches('/');
    format!("{tool}(/{s}{tail})")
}

impl RunProfile {
    /// The settings JSON passed with `--settings` (and nothing else is
    /// loaded: `--setting-sources user` points at the CoderHelm folder,
    /// whose own settings.json is this same template without run rules).
    pub fn settings(&self) -> Value {
        let (cmd_rules, _) = command_rules(&self.limits.commands);
        let mut allow: Vec<String> = vec![
            abs_rule("Read", &self.worktree, "/**"),
            abs_rule("Edit", &self.worktree, "/**"),
            "mcp__coderhelm__*".into(),
        ];
        allow.extend(GIT_ALLOW.iter().map(|s| s.to_string()));
        allow.extend(common_dev_rules());
        allow.extend(cmd_rules);

        let mut deny: Vec<String> = DENY_BASH.iter().map(|s| s.to_string()).collect();
        deny.extend(env_read_denials());
        deny.push("WebFetch".into());
        deny.push("WebSearch".into());
        for p in DENY_READ_HOME {
            deny.push(format!("Read({p})"));
        }
        deny.push("Read(**/.env*)".into());
        deny.push("Read(//**/.env*)".into());
        for sub in [
            "state", "run", "logs", "reports", "bin", "repos", "claude", "kept",
        ] {
            deny.push(abs_rule("Read", &self.root.join(sub), "/**"));
        }
        deny.push(abs_rule("Read", &self.root.join("config.json"), ""));

        let mut cred_files: Vec<Value> = [
            ".ssh",
            ".aws",
            ".kube",
            ".config/gh",
            ".docker",
            ".npmrc",
            ".netrc",
            ".git-credentials",
            ".gnupg",
        ]
        .iter()
        .map(|p| json!({"path": format!("~/{p}"), "mode": "deny"}))
        .collect();
        for sub in [
            "state",
            "run",
            "logs",
            "reports",
            "bin",
            "kept",
            "config.json",
        ] {
            cred_files.push(json!({"path": self.root.join(sub).to_string_lossy(), "mode": "deny"}));
        }
        // `setup` holds the copied skills of every run going on; a run gets
        // its own back (`setup::Mirrored::apply`).
        let deny_read: Vec<String> = [
            "state",
            "run",
            "setup",
            "history",
            "logs",
            "reports",
            "bin",
            "kept",
            "config.json",
        ]
        .iter()
        .map(|s| self.root.join(s).to_string_lossy().to_string())
        .collect();

        // Git's own files, for Claude's tools and its commands alike.
        let keep: Vec<String> = crate::copies::guarded(&self.worktree)
            .iter()
            .map(|p| p.to_string_lossy().to_string())
            .collect();
        for k in &keep {
            deny.push(abs_rule("Edit", Path::new(k), ""));
            deny.push(abs_rule("Edit", Path::new(k), "/**"));
        }

        let s = json!({
            "permissions": {
                "defaultMode": "dontAsk",
                "denyInsteadOfPrompting": true,
                "disableBypassPermissionsMode": "disable",
                "blockReadsOutsideWorkingDirectories": true,
                "blockWritesOutsideWorkingDirectories": true,
                "allow": allow,
                "deny": deny,
            },
            "disableAllHooks": true,
            // Session files kept at most a week when the team keeps them;
            // otherwise `--no-session-persistence` writes none.
            "cleanupPeriodDays": if self.keep_sessions { 7 } else { 1 },
            "sandbox": {
                "enabled": true,
                "failIfUnavailable": true,
                "allowUnsandboxedCommands": false,
                // Off: the sandbox hides only CoderHelm's own folders from
                // reads, so a blanket auto-allow would let `cat` or `grep`
                // read the person's home folder (shell history, dotfiles).
                // Commands are allowed by rule (COMMON_DEV, the repo's own,
                // the person's) and anything else is denied or asked.
                "autoAllowBashIfSandboxed": false,
                "network": {
                    "allowedDomains": EGRESS,
                    "strictAllowlist": true,
                },
                "filesystem": {
                    "denyRead": deny_read,
                    "denyWrite": keep,
                },
                "credentials": {
                    "files": cred_files,
                },
            },
        });
        s
    }

    /// The MCP config: the CoderHelm stdio child, and nothing else. The
    /// socket path is passed explicitly, so the child finds the daemon's
    /// socket whatever its own environment says (Claude's environment has
    /// no `CODERHELM_HOME`).
    pub fn mcp_config(&self, runner_bin: &Path, run_id: &str, nonce: &str, socket: &Path) -> Value {
        json!({
            "mcpServers": {
                "coderhelm": {
                    "type": "stdio",
                    "command": runner_bin.to_string_lossy(),
                    "args": ["mcp", "--run", run_id, "--nonce", nonce, "--socket", socket.to_string_lossy()],
                    "env": {},
                }
            }
        })
    }

    /// `claude`'s arguments. The prompt itself goes on stdin.
    pub fn args(&self, settings_file: &Path, mcp_file: &Path, prompt_line: &str) -> Vec<String> {
        let mut a: Vec<String> = vec![
            "-p".into(),
            prompt_line.into(),
            "--output-format".into(),
            "stream-json".into(),
            "--verbose".into(),
            "--setting-sources".into(),
            "user".into(),
            "--settings".into(),
            settings_file.to_string_lossy().into(),
            "--strict-mcp-config".into(),
            "--mcp-config".into(),
            mcp_file.to_string_lossy().into(),
            "--permission-mode".into(),
            "dontAsk".into(),
            "--permission-prompts".into(),
            "none".into(),
        ];
        if !self.keep_sessions {
            a.push("--no-session-persistence".into());
        }
        if self.limits.max_turns > 0 {
            a.push("--max-turns".into());
            a.push(self.limits.max_turns.to_string());
        }
        let model = self.limits.model.trim();
        if !model.is_empty()
            && model.len() <= 80
            && model
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '.' | '_' | '[' | ']'))
        {
            a.push("--model".into());
            a.push(model.into());
        }
        a
    }
}

/// What a plan round may run: git's readers, nothing that changes a file.
pub const PLAN_ALLOW: &[&str] = &[
    "Bash(git status)",
    "Bash(git status *)",
    "Bash(git diff)",
    "Bash(git diff *)",
    "Bash(git log *)",
    "Bash(git show *)",
    "Bash(git rev-parse *)",
    "Bash(git ls-files *)",
    "Bash(git grep *)",
    "Bash(pwd)",
];

/// Tools a plan round never uses: every file writer, and leaving plan mode.
pub const PLAN_DENY: &[&str] = &[
    "Edit",
    "Write",
    "MultiEdit",
    "NotebookEdit",
    "ExitPlanMode",
    "Bash(git add *)",
    "Bash(git commit *)",
    "Bash(git rm *)",
    "Bash(git mv *)",
    "Bash(git restore *)",
    "Bash(git checkout *)",
    "Bash(git reset *)",
    "Bash(git stash *)",
    "Bash(rm *)",
    "Bash(mv *)",
    "Bash(cp *)",
    "Bash(touch *)",
    "Bash(mkdir *)",
];

impl RunProfile {
    /// A plan round's settings: the run's own template, read-only. It reads
    /// the plan folder's mirror (the working folder), never writes it or
    /// anything else, and runs only git's readers; the deny rules, the
    /// read denials and the sandbox stay as they are.
    pub fn plan_settings(&self) -> Value {
        let mut s = self.settings();
        let mut allow: Vec<String> = vec![
            abs_rule("Read", &self.worktree, "/**"),
            "mcp__coderhelm__*".into(),
        ];
        allow.extend(PLAN_ALLOW.iter().map(|r| r.to_string()));
        s["permissions"]["allow"] = json!(allow);
        if let Some(d) = s["permissions"]["deny"].as_array_mut() {
            for r in PLAN_DENY {
                d.push(json!(r));
            }
            d.push(json!(abs_rule("Edit", &self.worktree, "/**")));
        }
        if let Some(w) = s["sandbox"]["filesystem"]["denyWrite"].as_array_mut() {
            w.insert(0, json!(self.worktree.to_string_lossy()));
        }
        s
    }
}

/// Lets git in a run's copy read the copy's own git folder and the history
/// it borrows ([`crate::history`]), and nothing else kept there.
pub fn with_history(s: &mut Value, here: &crate::history::Here) {
    let fs = &mut s["sandbox"]["filesystem"];
    let mut read = fs["allowRead"].as_array().cloned().unwrap_or_default();
    for p in [&here.own, &here.objects] {
        read.push(json!(p.to_string_lossy()));
    }
    fs["allowRead"] = json!(read);
}

/// A plan round's `claude` arguments: plan mode (Claude reads and writes
/// the plan, never edits), with the person still asked what the rules
/// don't settle.
pub fn plan_args(args: Vec<String>) -> Vec<String> {
    let mut out = ask_args(args);
    if let Some(i) = out.iter().position(|a| a == "--permission-mode") {
        if let Some(v) = out.get_mut(i + 1) {
            *v = "plan".into();
        }
    }
    out
}

/// The MCP tool Claude Code puts permission prompts to: the runner's own,
/// answered by asking the person (`crate::asks`).
pub const PROMPT_TOOL: &str = "mcp__coderhelm__permission_prompt";

/// The folder in a run's `scratch` for what package managers download, made
/// now: the sandbox on Linux only opens a folder that is there when Claude
/// starts. Its real path, as the sandbox compares it.
pub fn caches(scratch: &Path) -> std::io::Result<PathBuf> {
    let dir = scratch.join("cache");
    crate::home::private_dir(scratch)?;
    crate::home::private_dir(&dir)?;
    dir.canonicalize()
}

/// Package managers keep their downloads in [`caches`]' folder, for a round
/// that installs in Claude's sandbox: the person's own caches can't be
/// written there.
pub fn cache_env(caches: &Path) -> Vec<(String, String)> {
    [
        ("npm_config_cache", "npm"),
        ("npm_config_store_dir", "pnpm"),
        ("YARN_CACHE_FOLDER", "yarn"),
        ("YARN_GLOBAL_FOLDER", "yarn-global"),
        ("PIP_CACHE_DIR", "pip"),
        ("UV_CACHE_DIR", "uv"),
        ("POETRY_CACHE_DIR", "poetry"),
        ("COMPOSER_CACHE_DIR", "composer"),
        ("BUNDLE_USER_CACHE", "bundle"),
    ]
    .iter()
    .map(|(k, d)| (k.to_string(), caches.join(d).display().to_string()))
    .collect()
}

/// The sandbox may write [`caches`]' folder.
pub fn with_caches(s: &mut Value, caches: &Path) {
    let fs = &mut s["sandbox"]["filesystem"];
    let mut w = fs["allowWrite"].as_array().cloned().unwrap_or_default();
    w.push(json!(caches.to_string_lossy()));
    fs["allowWrite"] = json!(w);
}

/// The run's settings with permission asks on: what the rules don't settle
/// goes to [`PROMPT_TOOL`] instead of being denied without a word. The
/// deny rules, the hard denials and the sandbox stay exactly as they are
/// and are decided first, so nothing they block is ever asked about. The
/// network list stays strict: Claude Code refuses a host outside it without
/// consulting the prompt tool (checked with Claude Code 2.1.347), so a
/// refused host becomes an ask for later runs instead (`crate::asks::
/// refused_hosts`); the person's own hosts for this repository are added to
/// the list. `AskUserQuestion` stays off: Claude asks through CoderHelm's
/// `ask` tool.
pub fn with_asks(mut s: Value, extra_domains: &[String]) -> Value {
    s["permissions"]["defaultMode"] = json!("default");
    s["permissions"]["denyInsteadOfPrompting"] = json!(false);
    if let Some(d) = s["permissions"]["deny"].as_array_mut() {
        d.push(json!("AskUserQuestion"));
    }
    if let Some(list) = s["sandbox"]["network"]["allowedDomains"].as_array_mut() {
        for h in extra_domains {
            let h = h.trim().to_ascii_lowercase();
            if runner_api::asks::domain_refusal(&h).is_none() && !list.contains(&json!(h)) {
                list.push(json!(h));
            }
        }
    }
    s
}

/// The run's settings with the commands the person removed denied: a
/// repository script they turned off on Your machine never runs, even
/// though a default rule (`npm run *`, `make *`) would allow it. Deny
/// rules win over allow rules.
pub fn with_removed(mut s: Value, shapes: &[String]) -> Value {
    if let Some(d) = s["permissions"]["deny"].as_array_mut() {
        for shape in shapes {
            let c = shape.trim().trim_end_matches(" *").trim();
            if c.is_empty() || hard_denied(c).is_some() {
                continue;
            }
            let c = c.split_whitespace().collect::<Vec<_>>().join(" ");
            for r in [format!("Bash({c})"), format!("Bash({c} *)")] {
                if !d.contains(&json!(r)) {
                    d.push(json!(r));
                }
            }
        }
    }
    s
}

/// `claude`'s arguments with permission asks on: Manual mode, prompts to
/// the host, and the host is [`PROMPT_TOOL`].
pub fn ask_args(args: Vec<String>) -> Vec<String> {
    let mut out = Vec::with_capacity(args.len() + 2);
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--permission-mode" => {
                out.push(args[i].clone());
                out.push("default".into());
                i += 2;
            }
            "--permission-prompts" => {
                out.push(args[i].clone());
                out.push("host".into());
                i += 2;
            }
            _ => {
                out.push(args[i].clone());
                i += 1;
            }
        }
    }
    out.push("--permission-prompt-tool".into());
    out.push(PROMPT_TOOL.into());
    out
}

/// The CoderHelm folder's own settings.json (`--setting-sources user` loads
/// it): the template's fixed part, so a session started in that folder by
/// hand gets the same denials.
pub fn base_user_settings(root: &Path, user_home: &Path) -> Value {
    let p = RunProfile {
        worktree: root.join("work"),
        root: root.to_path_buf(),
        user_home: user_home.to_path_buf(),
        limits: Limits {
            max_turns: 0,
            wall_minutes: 0,
            stall_minutes: 0,
            model: String::new(),
            commands: Vec::new(),
            fallback_models: Vec::new(),
        },
        keep_sessions: false,
    };
    let mut s = p.settings();
    // No worktree rules in the base.
    if let Some(a) = s["permissions"]["allow"].as_array_mut() {
        a.retain(|r| {
            r.as_str()
                .is_some_and(|r| !r.starts_with("Read(/") && !r.starts_with("Edit(/"))
        });
    }
    s
}

/// Settings that keep every command non-interactive: an unattended run has
/// nobody to answer a prompt, a pager or a watch mode. `CI=1` also stops
/// test runners' watch modes and makes most CLIs skip their questions.
pub const NON_INTERACTIVE: &[(&str, &str)] = &[
    ("CI", "1"),
    ("npm_config_yes", "true"),
    ("GIT_TERMINAL_PROMPT", "0"),
    ("GIT_ASKPASS", "/usr/bin/false"),
    ("SSH_ASKPASS", "/usr/bin/false"),
    ("GCM_INTERACTIVE", "never"),
    ("PAGER", "cat"),
    ("GIT_PAGER", "cat"),
    ("DEBIAN_FRONTEND", "noninteractive"),
    ("HOMEBREW_NO_AUTO_UPDATE", "1"),
    ("PYTHONUNBUFFERED", "1"),
    ("PIP_NO_INPUT", "1"),
    // The person's `claude` must not update itself mid-run: a new version
    // under a running round is a different program than the one checked.
    ("DISABLE_AUTOUPDATER", "1"),
    // A command that never ends (a dev server, a watch mode) is stopped by
    // Claude Code after this long instead of eating the run's stall time.
    ("BASH_DEFAULT_TIMEOUT_MS", "300000"),
    ("BASH_MAX_TIMEOUT_MS", "900000"),
];

/// Proxy and certificate settings the person's own shell carries, passed on
/// when `coderhelm setup` was given none: a corporate network's proxy and
/// root certificate reach Claude and its commands either way.
pub const NETWORK_PASSTHROUGH: &[&str] = &[
    "HTTPS_PROXY",
    "https_proxy",
    "HTTP_PROXY",
    "http_proxy",
    "NO_PROXY",
    "no_proxy",
    "ALL_PROXY",
    "NODE_EXTRA_CA_CERTS",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "REQUESTS_CA_BUNDLE",
    "CURL_CA_BUNDLE",
    "GIT_SSL_CAINFO",
];

/// The environment Claude starts with: the person's PATH and locale, the
/// CoderHelm config folder, the proxy and CA (the configured ones, else the
/// shell's), the non-interactive defaults, and nothing secret. The run
/// token is never here.
pub fn claude_env(cfg: &crate::home::Config) -> Vec<(String, String)> {
    claude_env_from(cfg, |k| std::env::var(k).ok())
}

/// [`claude_env`] over any environment (tests pass their own).
pub fn claude_env_from(
    cfg: &crate::home::Config,
    get: impl Fn(&str) -> Option<String>,
) -> Vec<(String, String)> {
    let mut env = Vec::new();
    for k in [
        "PATH", "HOME", "USER", "LOGNAME", "LANG", "LC_ALL", "TERM", "TMPDIR", "SHELL",
    ] {
        if let Some(v) = get(k) {
            env.push((k.to_string(), v));
        }
    }
    env.push((
        "CLAUDE_CONFIG_DIR".into(),
        crate::home::claude_dir().to_string_lossy().into(),
    ));
    for (k, v) in NON_INTERACTIVE {
        env.push((k.to_string(), v.to_string()));
    }
    let set = |env: &mut Vec<(String, String)>, k: &str, v: String| {
        env.retain(|(x, _)| x != k);
        env.push((k.to_string(), v));
    };
    for k in NETWORK_PASSTHROUGH {
        if let Some(v) = get(k).filter(|v| !v.trim().is_empty()) {
            set(&mut env, k, v);
        }
    }
    if !cfg.proxy.is_empty() {
        for k in ["HTTPS_PROXY", "HTTP_PROXY", "https_proxy", "http_proxy"] {
            set(&mut env, k, cfg.proxy.clone());
        }
    }
    if !cfg.ca.is_empty() {
        set(&mut env, "NODE_EXTRA_CA_CERTS", cfg.ca.clone());
    }
    env
}

#[cfg(test)]
mod tests {
    use super::*;

    fn profile(commands: &[&str], keep: bool) -> RunProfile {
        RunProfile {
            worktree: PathBuf::from("/Users/priya/.coderhelm/work/run_1"),
            root: PathBuf::from("/Users/priya/.coderhelm"),
            user_home: PathBuf::from("/Users/priya"),
            limits: Limits {
                max_turns: 40,
                wall_minutes: 60,
                stall_minutes: 15,
                model: "opus".into(),
                commands: commands.iter().map(|s| s.to_string()).collect(),
                fallback_models: Vec::new(),
            },
            keep_sessions: keep,
        }
    }

    fn strings(v: &Value) -> Vec<String> {
        v.as_array()
            .unwrap()
            .iter()
            .map(|x| x.as_str().unwrap().to_string())
            .collect()
    }

    #[test]
    fn a_plan_round_reads_and_never_writes() {
        let p = profile(&["npm test"], false);
        let s = p.plan_settings();
        let allow = strings(&s["permissions"]["allow"]);
        let deny = strings(&s["permissions"]["deny"]);
        assert!(allow.contains(&"Read(//Users/priya/.coderhelm/work/run_1/**)".to_string()));
        assert!(!allow.iter().any(|a| a.starts_with("Edit(")), "{allow:?}");
        assert!(!allow
            .iter()
            .any(|a| a.contains("npm") || a.contains("git commit")));
        for t in ["Edit", "Write", "MultiEdit", "NotebookEdit", "ExitPlanMode"] {
            assert!(deny.contains(&t.to_string()), "{t}");
        }
        assert!(deny.contains(&"Edit(//Users/priya/.coderhelm/work/run_1/**)".to_string()));
        assert_eq!(
            strings(&s["sandbox"]["filesystem"]["denyWrite"]),
            vec!["/Users/priya/.coderhelm/work/run_1"]
        );
        // The rest of the template stays: the network list, the read denials.
        assert_eq!(s["sandbox"]["network"]["strictAllowlist"], true);
        assert!(deny.contains(&"Read(~/.ssh/**)".to_string()));
        let a = plan_args(p.args(Path::new("/s.json"), Path::new("/m.json"), "go"));
        let i = a.iter().position(|x| x == "--permission-mode").unwrap();
        assert_eq!(a[i + 1], "plan");
        assert!(a.contains(&PROMPT_TOOL.to_string()));
        assert_eq!(a.iter().filter(|x| *x == "--permission-mode").count(), 1);
        assert!(a.windows(2).any(|w| w[0] == "--model" && w[1] == "opus"));
    }

    #[test]
    fn a_plan_reads_its_own_history_and_writes_none_of_it() {
        let p = profile(&[], false);
        let here = crate::history::Here {
            own: p.root.join("history/runs/run_1"),
            objects: p.root.join("history/ab12/objects"),
        };
        let mut s = p.plan_settings();
        with_history(&mut s, &here);
        let files = &s["sandbox"]["filesystem"];
        // Every other history stays hidden, and every way into the clone.
        assert!(strings(&files["denyRead"])
            .contains(&p.root.join("history").to_string_lossy().to_string()));
        assert_eq!(
            strings(&files["allowRead"]),
            [&here.own, &here.objects].map(|p| p.to_string_lossy().to_string())
        );
        assert!(strings(&files["allowWrite"]).is_empty());
        let deny = strings(&s["permissions"]["deny"]);
        assert!(deny.contains(&"Bash(git commit *)".to_string()));
    }

    #[test]
    fn every_allow_deny_and_sandbox_key_is_present() {
        let p = profile(&["npm test", "pnpm run lint"], false);
        let s = p.settings();
        let perm = &s["permissions"];
        assert_eq!(perm["defaultMode"], "dontAsk");
        assert_eq!(perm["blockReadsOutsideWorkingDirectories"], true);
        assert_eq!(perm["blockWritesOutsideWorkingDirectories"], true);
        assert_eq!(perm["disableBypassPermissionsMode"], "disable");
        assert_eq!(perm["denyInsteadOfPrompting"], true);
        let allow = strings(&perm["allow"]);
        for r in [
            "Read(//Users/priya/.coderhelm/work/run_1/**)",
            "Edit(//Users/priya/.coderhelm/work/run_1/**)",
            "mcp__coderhelm__*",
            "Bash(npm test)",
            "Bash(npm test *)",
            "Bash(pnpm run lint)",
            "Bash(git commit *)",
        ] {
            assert!(allow.contains(&r.to_string()), "missing allow {r}");
        }
        let deny = strings(&perm["deny"]);
        for r in [
            "Bash(git push *)",
            "Bash(curl *)",
            "Bash(wget *)",
            "Bash(gh *)",
            "Bash(sudo *)",
            "Bash(ssh *)",
            "Bash(scp *)",
            "WebFetch",
            "WebSearch",
            "Read(~/.ssh/**)",
            "Read(~/.aws/**)",
            "Read(~/.kube/**)",
            "Read(~/.config/gh/**)",
            "Read(~/.docker/**)",
            "Read(~/.npmrc)",
            "Read(**/.env*)",
            "Read(//Users/priya/.coderhelm/state/**)",
            "Read(//Users/priya/.coderhelm/run/**)",
            "Read(//Users/priya/.coderhelm/kept/**)",
        ] {
            assert!(deny.contains(&r.to_string()), "missing deny {r}");
        }
        // Nothing allowed is also denied, and no unanchored MCP allow.
        assert!(!allow.iter().any(|a| a == "mcp__*"));
        let sb = &s["sandbox"];
        assert_eq!(sb["enabled"], true);
        assert_eq!(sb["failIfUnavailable"], true);
        // Work kept from another run, for commands too.
        let kept = "/Users/priya/.coderhelm/kept";
        assert!(strings(&sb["filesystem"]["denyRead"]).contains(&kept.to_string()));
        assert!(sb["credentials"]["files"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f["path"] == kept && f["mode"] == "deny"));
        assert_eq!(sb["allowUnsandboxedCommands"], false);
        assert_eq!(sb["network"]["strictAllowlist"], true);
        assert!(sb["network"].get("allowUnixSockets").is_none());
        assert!(sb["network"].get("allowAllUnixSockets").is_none());
        let domains = strings(&sb["network"]["allowedDomains"]);
        assert!(domains.contains(&"registry.npmjs.org".to_string()));
        assert!(domains.contains(&"github.com".to_string()));
        assert_eq!(s["disableAllHooks"], true);
    }

    #[test]
    fn every_flag_is_present() {
        let p = profile(&[], false);
        let a = p.args(Path::new("/s.json"), Path::new("/m.json"), "Work the run.");
        let joined = a.join(" ");
        for f in [
            "-p Work the run.",
            "--output-format stream-json",
            "--verbose",
            "--setting-sources user",
            "--settings /s.json",
            "--strict-mcp-config",
            "--mcp-config /m.json",
            "--no-session-persistence",
            "--max-turns 40",
            "--model opus",
            "--permission-mode dontAsk",
            "--permission-prompts none",
        ] {
            assert!(joined.contains(f), "missing {f}");
        }
        let kept = profile(&[], true).args(Path::new("/s"), Path::new("/m"), "x");
        assert!(!kept.contains(&"--no-session-persistence".to_string()));
    }

    #[test]
    fn server_commands_on_the_hard_deny_list_are_dropped() {
        let cmds: Vec<String> = [
            "npm test",
            "cargo test",
            "go test ./...",
            "curl https://example.org",
            "npm test && curl x",
            "git push origin HEAD",
            "git -c core.hooksPath=x commit",
            "bash -c ls",
            "node",
            "python -c print(1)",
            "python -m pytest",
            "cat ~/.ssh/id_ed25519",
            "rm -rf /",
            "npm run *",
            "FOO=1 npm test",
            "/usr/bin/curl x",
            "gh pr create",
            "sudo make",
            "make test",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let (rules, dropped) = command_rules(&cmds);
        for ok in [
            "Bash(npm test)",
            "Bash(cargo test)",
            "Bash(go test ./...)",
            "Bash(python -m pytest)",
            "Bash(make test)",
        ] {
            assert!(rules.contains(&ok.to_string()), "missing {ok}");
        }
        assert_eq!(rules.len(), 10);
        assert_eq!(dropped.len(), 14);
        assert!(rules
            .iter()
            .all(|r| !r.contains("curl") && !r.contains("push")));
    }

    #[test]
    fn the_mcp_config_names_only_coderhelm() {
        let p = profile(&[], false);
        let nonce = hex::encode(rand::random::<[u8; 16]>());
        let m = p.mcp_config(
            Path::new("/usr/local/bin/coderhelm"),
            "run_1",
            &nonce,
            Path::new("/Users/priya/.coderhelm/run/run_1/mcp.sock"),
        );
        let servers = m["mcpServers"].as_object().unwrap();
        assert_eq!(servers.len(), 1);
        assert_eq!(servers["coderhelm"]["type"], "stdio");
        assert_eq!(
            strings(&servers["coderhelm"]["args"]),
            vec![
                "mcp",
                "--run",
                "run_1",
                "--nonce",
                nonce.as_str(),
                "--socket",
                "/Users/priya/.coderhelm/run/run_1/mcp.sock"
            ]
        );
        assert!(!m.to_string().to_lowercase().contains("token"));
    }

    /// Claude Code's rule match for a plain command: `Bash(x)` matches `x`
    /// exactly, `Bash(x *)` matches `x` followed by arguments.
    fn rule_matches(rule: &str, cmd: &str) -> bool {
        let Some(body) = rule.strip_prefix("Bash(").and_then(|r| r.strip_suffix(')')) else {
            return false;
        };
        let parts: Vec<&str> = body.split('*').collect();
        if parts.len() == 1 {
            return cmd == body;
        }
        // Each `*` matches any run of characters, in order.
        let mut rest = cmd;
        for (i, p) in parts.iter().enumerate() {
            if i == 0 {
                let Some(r) = rest.strip_prefix(p) else {
                    return false;
                };
                rest = r;
            } else if i == parts.len() - 1 {
                return p.is_empty() || rest.ends_with(p);
            } else {
                match rest.find(p) {
                    Some(at) => rest = &rest[at + p.len()..],
                    None => return false,
                }
            }
        }
        true
    }

    /// What a run does with `cmd` under its settings (deny first, as
    /// Claude Code does).
    fn verdict(s: &Value, cmd: &str) -> &'static str {
        let deny = strings(&s["permissions"]["deny"]);
        let allow = strings(&s["permissions"]["allow"]);
        if deny.iter().any(|r| rule_matches(r, cmd)) {
            "deny"
        } else if allow.iter().any(|r| rule_matches(r, cmd)) {
            "allow"
        } else {
            // dontAsk, no auto-allow: not allowed is denied.
            "not allowed"
        }
    }

    #[test]
    fn reading_home_or_env_files_never_runs_and_common_work_does() {
        let s = profile(&["npm run e2e"], false).settings();
        assert_eq!(s["sandbox"]["autoAllowBashIfSandboxed"], false);
        assert_eq!(s["sandbox"]["allowUnsandboxedCommands"], false);
        assert_eq!(s["permissions"]["defaultMode"], "dontAsk");
        for cmd in [
            "cat ~/.zsh_history",
            "cat /Users/priya/.zsh_history",
            "head -50 ~/.bash_history",
            "grep -r token /Users/priya",
            "ls ~",
            "cat .env",
            "cat .env.local",
            "cat config/.env",
            "grep SECRET .env",
            "tail .env.production",
            "printenv",
            "env",
            "curl https://example.org",
            "git push origin HEAD",
            "npx some-tool",
            "find / -name id_ed25519",
        ] {
            assert_ne!(verdict(&s, cmd), "allow", "{cmd} would run");
        }
        for cmd in [
            "cat .env",
            "cat .env.local",
            "grep SECRET .env",
            "printenv",
            "git push",
        ] {
            assert_eq!(verdict(&s, cmd), "deny", "{cmd} is not denied outright");
        }
        for cmd in [
            "pnpm run lint",
            "npm test",
            "npm ci",
            "pytest tests/unit",
            "go test ./...",
            "cargo clippy --all-targets",
            "make test",
            "bundle exec rspec spec/models",
            "eslint src",
            "npm run e2e",
            "git status",
        ] {
            assert_eq!(verdict(&s, cmd), "allow", "{cmd} is not allowed");
        }
    }

    #[test]
    fn every_denial_still_holds() {
        let s = profile(&[], false).settings();
        assert_eq!(
            s["permissions"]["blockWritesOutsideWorkingDirectories"],
            true
        );
        assert_eq!(
            s["permissions"]["blockReadsOutsideWorkingDirectories"],
            true
        );
        let deny = strings(&s["permissions"]["deny"]);
        for r in DENY_BASH {
            assert!(deny.contains(&r.to_string()), "missing {r}");
        }
        for r in [
            "Read(**/.env*)",
            "Read(~/.ssh/**)",
            "Read(~/.aws/**)",
            "Bash(cat .env*)",
            "Bash(cat *.env*)",
            "Bash(grep * .env*)",
            "Bash(printenv)",
            "Bash(env)",
        ] {
            assert!(deny.contains(&r.to_string()), "missing deny {r}");
        }
    }

    #[test]
    fn common_dev_work_is_allowed_and_never_a_denied_program() {
        let s = profile(&[], false).settings();
        let allow = strings(&s["permissions"]["allow"]);
        for r in [
            "Bash(pnpm run *)",
            "Bash(npm ci)",
            "Bash(pytest *)",
            "Bash(go test *)",
            "Bash(cargo clippy *)",
            "Bash(make *)",
            "Bash(eslint *)",
            "Bash(bundle exec rspec *)",
        ] {
            assert!(allow.contains(&r.to_string()), "missing allow {r}");
        }
        let denied_prefixes: Vec<String> = DENY_BASH
            .iter()
            .map(|r| {
                r.trim_start_matches("Bash(")
                    .trim_end_matches(')')
                    .trim_end_matches(" *")
                    .to_string()
            })
            .collect();
        for c in COMMON_DEV {
            if *c != "./gradlew test" {
                assert_eq!(hard_denied(c), None, "{c} is hard-denied");
            }
            assert!(
                !denied_prefixes.iter().any(|d| c.starts_with(d.as_str())),
                "{c} overlaps a denial"
            );
        }
        // Printing the environment is not common work: never allowed.
        assert!(!allow
            .iter()
            .any(|a| a == "Bash(env)" || a.starts_with("Bash(printenv")));
    }

    #[test]
    fn commands_never_wait_for_input_and_the_network_settings_pass_through() {
        let _h = crate::home::testenv::home("profile_env");
        let shell = |k: &str| -> Option<String> {
            match k {
                "PATH" => Some("/usr/bin:/bin".into()),
                "HTTPS_PROXY" => Some("http://proxy.corp.example:3128".into()),
                "NO_PROXY" => Some("localhost,.corp.example".into()),
                "NODE_EXTRA_CA_CERTS" => Some("/etc/corp/root.pem".into()),
                "AWS_SECRET_ACCESS_KEY" => Some("q8Xr2LmZ7vNw4KpT9sYb3HcJ".into()),
                "DATABASE_URL" => Some("postgres://app:pw@db.example.org/app".into()),
                _ => None,
            }
        };
        let cfg = crate::home::Config::default();
        let env: std::collections::HashMap<String, String> =
            claude_env_from(&cfg, shell).into_iter().collect();
        for (k, v) in NON_INTERACTIVE {
            assert_eq!(env.get(*k).map(String::as_str), Some(*v), "{k}");
        }
        assert_eq!(env["CI"], "1");
        assert_eq!(env["GIT_TERMINAL_PROMPT"], "0");
        assert_eq!(env["DISABLE_AUTOUPDATER"], "1");
        assert_eq!(env["HTTPS_PROXY"], "http://proxy.corp.example:3128");
        assert_eq!(env["NO_PROXY"], "localhost,.corp.example");
        assert_eq!(env["NODE_EXTRA_CA_CERTS"], "/etc/corp/root.pem");
        assert!(!env.contains_key("AWS_SECRET_ACCESS_KEY"));
        assert!(!env.contains_key("DATABASE_URL"));
        // What `coderhelm setup` was given wins over the shell.
        let cfg = crate::home::Config {
            proxy: "http://gw.corp.example:8080".into(),
            ca: "/opt/corp/ca.pem".into(),
            ..Default::default()
        };
        let env: std::collections::HashMap<String, String> =
            claude_env_from(&cfg, shell).into_iter().collect();
        assert_eq!(env["HTTPS_PROXY"], "http://gw.corp.example:8080");
        assert_eq!(env["https_proxy"], "http://gw.corp.example:8080");
        assert_eq!(env["NODE_EXTRA_CA_CERTS"], "/opt/corp/ca.pem");
    }

    #[test]
    fn asks_change_only_the_mode_and_the_network_list() {
        let p = profile(&["npm test"], false);
        let base = p.settings();
        let s = with_asks(
            base.clone(),
            &[
                "registry.larkspur.example".into(),
                "169.254.169.254".into(),
                "github.com".into(),
            ],
        );
        assert_eq!(s["permissions"]["defaultMode"], "default");
        assert_eq!(s["permissions"]["denyInsteadOfPrompting"], false);
        assert_eq!(s["sandbox"]["network"]["strictAllowlist"], true);
        // Every denial and every sandbox bound is still there.
        let deny = strings(&s["permissions"]["deny"]);
        for r in strings(&base["permissions"]["deny"]) {
            assert!(deny.contains(&r), "asks dropped {r}");
        }
        assert!(deny.contains(&"AskUserQuestion".to_string()));
        assert_eq!(s["permissions"]["allow"], base["permissions"]["allow"]);
        assert_eq!(s["sandbox"]["filesystem"], base["sandbox"]["filesystem"]);
        assert_eq!(s["sandbox"]["credentials"], base["sandbox"]["credentials"]);
        assert_eq!(s["sandbox"]["allowUnsandboxedCommands"], false);
        assert_eq!(s["disableAllHooks"], true);
        assert_eq!(s["permissions"]["disableBypassPermissionsMode"], "disable");
        let domains = strings(&s["sandbox"]["network"]["allowedDomains"]);
        assert!(domains.contains(&"registry.larkspur.example".to_string()));
        assert!(!domains.contains(&"169.254.169.254".to_string()));
        assert_eq!(domains.iter().filter(|d| *d == "github.com").count(), 1);

        let a = ask_args(p.args(Path::new("/s"), Path::new("/m"), "x")).join(" ");
        assert!(a.contains("--permission-mode default"));
        assert!(a.contains("--permission-prompts host"));
        assert!(a.contains(&format!("--permission-prompt-tool {PROMPT_TOOL}")));
        assert!(!a.contains("dontAsk"));
        assert!(!a.contains("--permission-prompts none"));
        assert!(!a.contains("dangerously"));
    }

    #[test]
    fn a_removed_script_is_denied_over_the_default() {
        let s = with_removed(
            profile(&[], false).settings(),
            &["pnpm run deploy *".into(), "curl x *".into()],
        );
        let deny = strings(&s["permissions"]["deny"]);
        assert!(deny.contains(&"Bash(pnpm run deploy)".to_string()));
        assert!(deny.contains(&"Bash(pnpm run deploy *)".to_string()));
        assert!(!deny.iter().any(|d| d.starts_with("Bash(curl x")));
        // The default that would allow it is still there; the deny wins.
        let allow = strings(&s["permissions"]["allow"]);
        assert!(allow.contains(&"Bash(pnpm run *)".to_string()));
    }

    #[test]
    fn a_brought_env_file_is_the_apps_never_claudes() {
        // Claude's Read tool and its shell readers are denied the file.
        let s = with_asks(profile(&[], false).settings(), &[]);
        let deny = strings(&s["permissions"]["deny"]);
        for r in [
            "Read(**/.env*)",
            "Read(//**/.env*)",
            "Bash(cat .env*)",
            "Bash(grep * .env*)",
            "Bash(printenv)",
        ] {
            assert!(deny.contains(&r.to_string()), "missing deny {r}");
        }
        // A command the app runs, in the run's copy and with the run's
        // environment, loads it as it does on the person's own machine.
        let _h = crate::home::testenv::home("env_file");
        let wt = crate::home::root().join("work").join("run_env");
        std::fs::create_dir_all(&wt).unwrap();
        std::fs::write(wt.join(".env"), "APP_DB_NAME=checkout_dev\n").unwrap();
        let out = std::process::Command::new("/bin/sh")
            .args(["-c", "set -a; . ./.env; printf %s \"$APP_DB_NAME\""])
            .current_dir(&wt)
            .env_clear()
            .envs(claude_env(&crate::home::Config::default()))
            .stdin(std::process::Stdio::null())
            .output()
            .unwrap();
        assert_eq!(String::from_utf8_lossy(&out.stdout), "checkout_dev");
    }

    #[test]
    fn a_bad_model_name_is_not_passed() {
        let mut p = profile(&[], false);
        p.limits.model = "opus --dangerously-skip-permissions".into();
        let a = p.args(Path::new("/s"), Path::new("/m"), "x");
        assert!(!a.contains(&"--model".to_string()));
    }
}

#[cfg(test)]
mod live {
    /// Writes a real profile to `CODERHELM_PROFILE_OUT` for checking it
    /// with an installed `claude` (`cargo test -- --ignored`).
    #[test]
    #[ignore]
    fn write_profile_for_a_live_check() {
        let Ok(out) = std::env::var("CODERHELM_PROFILE_OUT") else {
            return;
        };
        let out = std::path::PathBuf::from(out);
        std::fs::create_dir_all(&out).unwrap();
        let p = super::RunProfile {
            worktree: out.join("wt"),
            root: out.clone(),
            user_home: crate::home::user_home(),
            limits: runner_api::run::Limits {
                max_turns: 2,
                wall_minutes: 5,
                stall_minutes: 5,
                model: String::new(),
                commands: vec!["npm test".into()],
                fallback_models: Vec::new(),
            },
            keep_sessions: false,
        };
        std::fs::write(out.join("settings.json"), p.settings().to_string()).unwrap();
        std::fs::write(
            out.join("mcp.json"),
            p.mcp_config(
                std::path::Path::new("/bin/cat"),
                "run_1",
                "n",
                &out.join("mcp.sock"),
            )
            .to_string(),
        )
        .unwrap();
        std::fs::write(
            out.join("args"),
            p.args(
                &out.join("settings.json"),
                &out.join("mcp.json"),
                "Reply with OK.",
            )
            .join("\n"),
        )
        .unwrap();
    }
}
