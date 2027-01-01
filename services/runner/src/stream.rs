//! Reading `claude -p --output-format stream-json --verbose`, one JSON
//! object per line, in memory only (never written to disk), into progress
//! [`Summary`] records built from structured fields: tool names, file
//! paths, a command's first word and class, test counts, usage. Claude's
//! text, thinking, file contents, full commands and tool output never leave
//! this module; tool output is read only to count tests.
//!
//! Event shapes (headless.md, agent-sdk/typescript.md): `system/init`,
//! `assistant` with `tool_use` blocks, `user` with `tool_result` blocks,
//! `tool_progress` (`heartbeat: true`), `system/api_retry`,
//! `rate_limit_event`, `system/permission_denied`, and `result` with
//! `permission_denials`.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use runner_api::progress::{BlockedClass, CommandClass, Summary};
use serde_json::Value;
use sha2::{Digest, Sha256};

/// One summary the parser made, and how the outbox treats it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Item {
    pub summary: Summary,
    /// Sent at once (round start, tests, a denial, a limit).
    pub urgent: bool,
    /// Counts as progress for the stall rule (tool heartbeats don't).
    pub progress: bool,
}

/// How the round ended, from the `result` event.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ResultInfo {
    pub subtype: String,
    pub is_error: bool,
    pub turns: u32,
    /// The result reported a plan limit ("You've hit your ... limit").
    pub hit_limit: bool,
}

#[derive(Debug, Clone)]
struct ToolUse {
    name: String,
    class: CommandClass,
    first_word: String,
    path: String,
    /// The test framework named by the command, if any.
    framework: &'static str,
}

#[derive(Default)]
pub struct Parser {
    worktree: PathBuf,
    user_home: PathBuf,
    tools: HashMap<String, ToolUse>,
    denied: HashSet<String>,
    pub session_id: String,
    pub claude_version: String,
    /// Denials per class this round.
    pub denials: HashMap<BlockedClass, u32>,
    /// How often each failing-test signature was seen.
    pub fail_signatures: HashMap<String, u32>,
    /// The last plan-limit stop: `resets_at` (RFC 3339, may be empty).
    pub limit_rejected: Option<String>,
    /// Claude's credential failed mid-run.
    pub auth_failed: bool,
    pub result: Option<ResultInfo>,
    /// The result's own text, as Claude wrote it (a plan round's plan).
    pub result_text: String,
    /// The model Claude Code started on (its `init` line).
    pub model: String,
    /// Claude Code refused the model before any work (`crate::models`).
    pub model_refused: bool,
    pub input_tokens: u64,
    pub output_tokens: u64,
    /// The part of `input_tokens` read again from Claude's cache.
    pub cache_read_tokens: u64,
    /// What Claude does now, in a few words (a tool, a file of the
    /// repository, what Claude says a command is for): for this machine's
    /// own screen, never sent.
    pub doing: String,
    /// The tokens of each answer so far, by its message id: Claude Code
    /// repeats an answer's count once per block.
    answers: HashMap<String, u64>,
    /// Of those, the tokens read again from the cache.
    rereads: HashMap<String, u64>,
    /// What the session itself (not a helper of it) held at its last answer,
    /// in tokens. 0 before the first.
    pub context_used: u64,
    /// The most it can hold, as Claude Code says when it ends. 0 before.
    pub context_limit: u64,
}

/// What one tool call does, in a few words.
fn doing(t: &ToolUse, path: Option<String>) -> String {
    let file = |what: &str| match &path {
        Some(p) => format!("{what} {p}"),
        None => format!("{what} a file"),
    };
    match t.name.as_str() {
        "Edit" | "Write" | "MultiEdit" | "NotebookEdit" => file("Editing"),
        "Read" => file("Reading"),
        "Grep" | "Glob" | "LS" => "Searching the code".into(),
        "TodoWrite" => "Ordering its steps".into(),
        "Task" | "Agent" => "Working with a helper".into(),
        "WebFetch" | "WebSearch" => "Reading the web".into(),
        "Bash" => match t.class {
            CommandClass::Test if t.framework.is_empty() => "Running the tests".into(),
            CommandClass::Test => format!("Running the tests ({})", t.framework),
            CommandClass::Build => "Building".into(),
            CommandClass::Lint => "Checking the style".into(),
            CommandClass::Typecheck => "Checking the types".into(),
            CommandClass::Install => "Installing packages".into(),
            CommandClass::Git => "Looking at the changes".into(),
            CommandClass::Network | CommandClass::Other if t.first_word.is_empty() => {
                "Running a command".into()
            }
            CommandClass::Network | CommandClass::Other => format!("Running {}", t.first_word),
        },
        n if n.starts_with("mcp__coderhelm__") => "Asking CoderHelm".into(),
        n if n.starts_with("mcp__") => format!(
            "Using {}",
            n.trim_start_matches("mcp__")
                .split("__")
                .next()
                .unwrap_or("a tool")
        ),
        _ => "Thinking".into(),
    }
}

/// Every token an answer's `usage` counts.
fn usage_total(u: &Value) -> u64 {
    [
        "input_tokens",
        "cache_creation_input_tokens",
        "cache_read_input_tokens",
        "output_tokens",
    ]
    .iter()
    .map(|k| u[*k].as_u64().unwrap_or(0))
    .sum()
}

/// A command's class and the test framework it names.
pub fn classify_command(cmd: &str) -> (CommandClass, &'static str) {
    let words: Vec<&str> = cmd
        .split_whitespace()
        .skip_while(|w| w.contains('=') && !w.starts_with('-'))
        .collect();
    let w0 = words.first().copied().unwrap_or("");
    let w0 = w0.rsplit('/').next().unwrap_or(w0);
    let w1 = words.get(1).copied().unwrap_or("");
    let w2 = words.get(2).copied().unwrap_or("");
    let joined = words.join(" ");
    let has = |s: &str| joined.contains(s);
    let fw = if has("vitest") {
        "vitest"
    } else if has("jest") {
        "jest"
    } else if has("pytest") {
        "pytest"
    } else if w0 == "go" && w1 == "test" {
        "go"
    } else if w0 == "cargo" && (w1 == "test" || w1 == "nextest") {
        "cargo"
    } else if has("rspec") {
        "rspec"
    } else {
        ""
    };
    let runner = matches!(
        w0,
        "npm" | "pnpm" | "yarn" | "bun" | "make" | "just" | "task"
    );
    let script = if w1 == "run" { w2 } else { w1 };
    let class = if !fw.is_empty() || (runner && script.starts_with("test")) || w0 == "tox" {
        CommandClass::Test
    } else if matches!(w0, "tsc" | "mypy" | "pyright")
        || (runner && script.starts_with("typecheck"))
        || (runner && script == "tsc")
    {
        CommandClass::Typecheck
    } else if matches!(
        w0,
        "eslint" | "ruff" | "flake8" | "golangci-lint" | "rubocop" | "prettier" | "biome"
    ) || (w0 == "cargo" && matches!(w1, "clippy" | "fmt"))
        || (w0 == "go" && w1 == "vet")
        || (runner && (script.starts_with("lint") || script.starts_with("format")))
    {
        CommandClass::Lint
    } else if (matches!(w0, "npm" | "pnpm" | "yarn" | "bun")
        && matches!(w1, "install" | "ci" | "i" | "add"))
        || (matches!(w0, "pip" | "pip3" | "uv" | "poetry" | "bundle")
            && matches!(w1, "install" | "sync" | "add"))
        || (w0 == "go" && w1 == "mod")
        || (w0 == "cargo" && w1 == "fetch")
    {
        CommandClass::Install
    } else if (runner && script.starts_with("build"))
        || (w0 == "cargo" && matches!(w1, "build" | "check"))
        || (w0 == "go" && w1 == "build")
        || matches!(w0, "gradle" | "gradlew" | "mvn")
        || (w0 == "make" && w1.is_empty())
    {
        CommandClass::Build
    } else if w0 == "git" {
        CommandClass::Git
    } else if matches!(w0, "curl" | "wget" | "nc" | "ssh" | "scp" | "gh") {
        CommandClass::Network
    } else {
        CommandClass::Other
    };
    (class, fw)
}

/// Test counts read from a test command's output: (passed, failed,
/// skipped), when the framework's summary line is there.
pub fn test_counts(framework: &str, out: &str) -> Option<(u32, u32, u32)> {
    let num_before = |line: &str, word: &str| -> u32 {
        let mut total = 0;
        let toks: Vec<&str> = line
            .split(|c: char| {
                c.is_whitespace() || c == ',' || c == '|' || c == ';' || c == '(' || c == ')'
            })
            .filter(|t| !t.is_empty())
            .collect();
        for i in 1..toks.len() {
            if toks[i].trim_end_matches('.').starts_with(word) {
                if let Ok(n) = toks[i - 1].parse::<u32>() {
                    total += n;
                }
            }
        }
        total
    };
    match framework {
        "jest" | "vitest" => {
            let line = out.lines().rev().find(|l| {
                l.trim_start().starts_with("Tests:") || l.trim_start().starts_with("Tests ")
            })?;
            Some((
                num_before(line, "passed"),
                num_before(line, "failed"),
                num_before(line, "skipped") + num_before(line, "todo"),
            ))
        }
        "pytest" => {
            let line = out.lines().rev().find(|l| {
                (l.contains(" passed") || l.contains(" failed") || l.contains(" error"))
                    && (l.contains(" in ") || l.starts_with('='))
            })?;
            Some((
                num_before(line, "passed"),
                num_before(line, "failed") + num_before(line, "error"),
                num_before(line, "skipped") + num_before(line, "xfailed"),
            ))
        }
        "cargo" => {
            let mut seen = false;
            let (mut p, mut f, mut s) = (0, 0, 0);
            for l in out
                .lines()
                .filter(|l| l.trim_start().starts_with("test result:"))
            {
                seen = true;
                p += num_before(l, "passed");
                f += num_before(l, "failed");
                s += num_before(l, "ignored");
            }
            seen.then_some((p, f, s))
        }
        "go" => {
            let pass = out
                .lines()
                .filter(|l| l.trim_start().starts_with("--- PASS"))
                .count() as u32;
            let fail = out
                .lines()
                .filter(|l| l.trim_start().starts_with("--- FAIL"))
                .count() as u32;
            let skip = out
                .lines()
                .filter(|l| l.trim_start().starts_with("--- SKIP"))
                .count() as u32;
            if pass + fail + skip > 0 {
                return Some((pass, fail, skip));
            }
            let ok = out.lines().filter(|l| l.starts_with("ok ")).count() as u32;
            let bad = out
                .lines()
                .filter(|l| l.starts_with("FAIL\t") || l.starts_with("FAIL "))
                .count() as u32;
            (ok + bad > 0).then_some((ok, bad, 0))
        }
        "rspec" => {
            let line = out
                .lines()
                .rev()
                .find(|l| l.contains(" examples") || l.contains(" example,"))?;
            let total = num_before(line, "example");
            let failed = num_before(line, "failure");
            let pending = num_before(line, "pending");
            Some((total.saturating_sub(failed + pending), failed, pending))
        }
        _ => None,
    }
}

/// A stable signature of which tests failed (names only, hashed).
pub fn fail_signature(framework: &str, out: &str, failed: u32) -> String {
    let mut names: Vec<String> = out
        .lines()
        .map(str::trim)
        .filter(|l| {
            l.starts_with("--- FAIL")
                || l.starts_with("FAILED ")
                || l.starts_with("✕")
                || l.starts_with("● ")
                || l.starts_with("rspec ./")
                || (l.starts_with("test ") && l.ends_with("FAILED"))
                || l.starts_with("FAIL ")
        })
        .map(|l| l.chars().take(200).collect())
        .collect();
    names.sort();
    names.dedup();
    names.truncate(100);
    let mut h = Sha256::new();
    h.update(framework.as_bytes());
    h.update([0]);
    if names.is_empty() {
        h.update(failed.to_string().as_bytes());
    }
    for n in names {
        h.update(n.as_bytes());
        h.update(b"\n");
    }
    hex::encode(&h.finalize()[..12])
}

fn tool_result_text(content: &Value) -> String {
    match content {
        Value::String(s) => s.clone(),
        Value::Array(parts) => parts
            .iter()
            .filter_map(|p| p["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

impl Parser {
    pub fn new(worktree: &Path, user_home: &Path) -> Parser {
        Parser {
            worktree: worktree.to_path_buf(),
            user_home: user_home.to_path_buf(),
            ..Default::default()
        }
    }

    /// A path as the repository names it, or `None` when it is outside the
    /// worktree.
    pub fn rel(&self, p: &str) -> Option<String> {
        let path = Path::new(p);
        let rel = if path.is_absolute() {
            path.strip_prefix(&self.worktree)
                .ok()?
                .to_string_lossy()
                .to_string()
        } else {
            p.to_string()
        };
        runner_api::paths::normal(&rel)
    }

    fn deny_class(
        &self,
        tool: &str,
        t: Option<&ToolUse>,
        input: Option<&Value>,
    ) -> (BlockedClass, String) {
        let cmd = input
            .and_then(|i| i["command"].as_str())
            .map(str::to_string)
            .or_else(|| t.map(|t| t.first_word.clone()))
            .unwrap_or_default();
        let path = input
            .and_then(|i| {
                i["file_path"]
                    .as_str()
                    .or(i["path"].as_str())
                    .or(i["notebook_path"].as_str())
            })
            .map(str::to_string)
            .or_else(|| t.map(|t| t.path.clone()))
            .unwrap_or_default();
        let first = cmd
            .split_whitespace()
            .find(|w| !w.contains('='))
            .unwrap_or("")
            .rsplit('/')
            .next()
            .unwrap_or("")
            .to_string();
        let credentialish = |s: &str| {
            let l = s.to_ascii_lowercase();
            [
                ".ssh",
                ".aws",
                ".kube",
                ".config/gh",
                ".docker",
                ".npmrc",
                ".netrc",
                ".env",
                ".coderhelm",
                ".gnupg",
                "credentials",
            ]
            .iter()
            .any(|m| l.contains(m))
        };
        let class = if tool == "WebFetch" || tool == "WebSearch" {
            BlockedClass::Network
        } else if let Some(server) = tool.strip_prefix("mcp__") {
            if server.starts_with("coderhelm__") {
                BlockedClass::NotAllowed
            } else {
                BlockedClass::OtherMcp
            }
        } else if tool == "Bash" {
            let words: Vec<&str> = cmd.split_whitespace().collect();
            if first == "git" && words.contains(&"push") {
                BlockedClass::Push
            } else if matches!(
                first.as_str(),
                "curl"
                    | "wget"
                    | "nc"
                    | "ncat"
                    | "ssh"
                    | "scp"
                    | "sftp"
                    | "rsync"
                    | "gh"
                    | "telnet"
            ) {
                BlockedClass::Network
            } else if credentialish(&cmd) {
                BlockedClass::Credential
            } else {
                BlockedClass::NotAllowed
            }
        } else if !path.is_empty() {
            if credentialish(&path) || runner_api::paths::secret_shaped(&path) {
                BlockedClass::Credential
            } else if self.rel(&path).is_none()
                || path.starts_with(&*self.user_home.to_string_lossy())
                    && !path.starts_with(&*self.worktree.to_string_lossy())
            {
                BlockedClass::OutsideRepo
            } else {
                BlockedClass::NotAllowed
            }
        } else {
            BlockedClass::NotAllowed
        };
        (class, if tool == "Bash" { first } else { String::new() })
    }

    fn blocked(&mut self, tool: &str, tool_use_id: &str, input: Option<&Value>) -> Option<Item> {
        if !tool_use_id.is_empty() && !self.denied.insert(tool_use_id.to_string()) {
            return None;
        }
        let t = self.tools.get(tool_use_id).cloned();
        let (class, first_word) = self.deny_class(tool, t.as_ref(), input);
        *self.denials.entry(class).or_default() += 1;
        Some(Item {
            summary: Summary::Blocked {
                class,
                tool: tool.chars().take(40).collect(),
                first_word,
            },
            urgent: true,
            progress: false,
        })
    }

    /// Reads one line of the stream. `minutes` is the round's time so far.
    pub fn feed(&mut self, line: &str, minutes: u32) -> Vec<Item> {
        let Ok(v) = serde_json::from_str::<Value>(line) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        let typ = v["type"].as_str().unwrap_or("");
        let sub = v["subtype"].as_str().unwrap_or("");
        match (typ, sub) {
            ("system", "init") => {
                self.session_id = v["session_id"].as_str().unwrap_or("").to_string();
                self.claude_version = v["claude_code_version"].as_str().unwrap_or("").to_string();
                self.model = v["model"].as_str().unwrap_or("").to_string();
                let servers = v["mcp_servers"].as_array().cloned().unwrap_or_default();
                let only = !servers.is_empty()
                    && servers.iter().all(|s| s["name"] == "coderhelm")
                    && servers.iter().all(|s| s["status"] == "connected");
                out.push(Item {
                    summary: Summary::Started {
                        claude_version: self.claude_version.clone(),
                        model: v["model"].as_str().unwrap_or("").to_string(),
                        only_coderhelm_mcp: only,
                        requested_model: String::new(),
                        model_note: String::new(),
                    },
                    urgent: true,
                    progress: true,
                });
            }
            ("system", "api_retry") => {
                let err = v["error"].as_str().unwrap_or("unknown").to_string();
                if matches!(
                    err.as_str(),
                    "authentication_failed" | "oauth_org_not_allowed" | "account_on_hold"
                ) {
                    self.auth_failed = true;
                }
                out.push(Item {
                    summary: Summary::ApiRetry {
                        attempt: v["attempt"].as_u64().unwrap_or(0) as u32,
                        error: err,
                    },
                    urgent: false,
                    progress: false,
                });
            }
            ("system", "permission_denied") => {
                let tool = v["tool_name"].as_str().unwrap_or("").to_string();
                let id = v["tool_use_id"].as_str().unwrap_or("").to_string();
                out.extend(self.blocked(&tool, &id, None));
            }
            ("rate_limit_event", _) => {
                let info = &v["rate_limit_info"];
                let status = info["status"].as_str().unwrap_or("");
                let resets_at = info["resetsAt"]
                    .as_i64()
                    .and_then(|t| {
                        chrono::DateTime::from_timestamp(
                            if t > 10_000_000_000 { t / 1000 } else { t },
                            0,
                        )
                    })
                    .map(|d| d.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
                    .unwrap_or_default();
                let status = match status {
                    "allowed_warning" => "warning",
                    "rejected" => {
                        self.limit_rejected = Some(resets_at.clone());
                        "rejected"
                    }
                    _ => "",
                };
                if !status.is_empty() {
                    out.push(Item {
                        summary: Summary::Limit {
                            status: status.into(),
                            resets_at,
                        },
                        urgent: true,
                        progress: false,
                    });
                }
            }
            ("tool_progress", _) => {
                if v["heartbeat"].as_bool() == Some(true) && v["parent_tool_use_id"].is_null() {
                    let id = v["tool_use_id"].as_str().unwrap_or("");
                    let class = self.tools.get(id).map_or(CommandClass::Other, |t| t.class);
                    out.push(Item {
                        summary: Summary::ToolRunning {
                            class,
                            seconds: v["elapsed_time_seconds"].as_f64().unwrap_or(0.0) as u32,
                        },
                        urgent: false,
                        progress: false,
                    });
                }
            }
            ("assistant", _) => {
                let id = v["message"]["id"].as_str().unwrap_or("");
                let n = usage_total(&v["message"]["usage"]);
                let again = v["message"]["usage"]["cache_read_input_tokens"]
                    .as_u64()
                    .unwrap_or(0);
                if n > 0 && v["parent_tool_use_id"].is_null() {
                    let said = &v["message"]["usage"];
                    self.context_used = n - said["output_tokens"].as_u64().unwrap_or(0);
                }
                if !id.is_empty() && n > 0 {
                    let kept = self.rereads.entry(id.to_string()).or_default();
                    *kept = again.max(*kept);
                    let kept = self.answers.entry(id.to_string()).or_default();
                    *kept = n.max(*kept);
                }
                for block in v["message"]["content"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
                {
                    if block["type"] != "tool_use" {
                        continue;
                    }
                    let id = block["id"].as_str().unwrap_or("").to_string();
                    let name = block["name"].as_str().unwrap_or("").to_string();
                    let input = &block["input"];
                    let mut t = ToolUse {
                        name: name.clone(),
                        class: CommandClass::Other,
                        first_word: String::new(),
                        path: String::new(),
                        framework: "",
                    };
                    match name.as_str() {
                        "Bash" => {
                            let cmd = input["command"].as_str().unwrap_or("");
                            let (class, fw) = classify_command(cmd);
                            t.class = class;
                            t.framework = fw;
                            t.first_word = cmd
                                .split_whitespace()
                                .find(|w| !w.contains('='))
                                .unwrap_or("")
                                .rsplit('/')
                                .next()
                                .unwrap_or("")
                                .chars()
                                .take(40)
                                .collect();
                        }
                        "Edit" | "Write" | "MultiEdit" | "NotebookEdit" => {
                            let p = input["file_path"]
                                .as_str()
                                .or(input["notebook_path"].as_str())
                                .unwrap_or("");
                            t.path = p.to_string();
                        }
                        "Read" => {
                            t.path = input["file_path"].as_str().unwrap_or("").to_string();
                        }
                        _ => {}
                    }
                    self.doing = match input["description"].as_str().map(str::trim) {
                        // Claude says what a command is for.
                        Some(d) if name == "Bash" && !d.is_empty() => d.to_string(),
                        _ if name == "Bash" && t.class != CommandClass::Test => {
                            match crate::plain::command(input["command"].as_str().unwrap_or("")) {
                                Some(w) => w.doing,
                                None => doing(&t, None),
                            }
                        }
                        _ => doing(&t, self.rel(&t.path)),
                    };
                    self.tools.insert(id, t);
                }
            }
            ("user", _) => {
                for block in v["message"]["content"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
                {
                    if block["type"] != "tool_result" {
                        continue;
                    }
                    let id = block["tool_use_id"].as_str().unwrap_or("");
                    let Some(t) = self.tools.get(id).cloned() else {
                        continue;
                    };
                    let is_error = block["is_error"].as_bool().unwrap_or(false);
                    if self.denied.contains(id) {
                        continue;
                    }
                    match t.name.as_str() {
                        "Edit" | "Write" | "MultiEdit" | "NotebookEdit" if !is_error => {
                            if let Some(rel) = self.rel(&t.path) {
                                out.push(Item {
                                    summary: Summary::Editing {
                                        paths: vec![rel],
                                        count: 1,
                                    },
                                    urgent: false,
                                    progress: true,
                                });
                            }
                        }
                        "Bash" => {
                            let text = tool_result_text(&block["content"]);
                            match t.class {
                                CommandClass::Test => {
                                    let counts = test_counts(t.framework, &text);
                                    let (passed, failed, skipped) = counts.unwrap_or((0, 0, 0));
                                    let ok = !is_error && failed == 0;
                                    if !ok {
                                        let sig = fail_signature(t.framework, &text, failed);
                                        *self.fail_signatures.entry(sig).or_default() += 1;
                                    }
                                    out.push(Item {
                                        summary: Summary::Tests {
                                            passed,
                                            failed,
                                            skipped,
                                            framework: if counts.is_some() {
                                                t.framework.into()
                                            } else {
                                                String::new()
                                            },
                                            ok,
                                        },
                                        urgent: true,
                                        progress: true,
                                    });
                                }
                                CommandClass::Build
                                | CommandClass::Lint
                                | CommandClass::Typecheck => {
                                    out.push(Item {
                                        summary: Summary::Check {
                                            class: t.class,
                                            ok: !is_error,
                                        },
                                        urgent: false,
                                        progress: true,
                                    });
                                }
                                _ => {}
                            }
                        }
                        _ => {}
                    }
                }
            }
            ("result", _) => {
                for d in v["permission_denials"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
                {
                    let tool = d["tool_name"].as_str().unwrap_or("").to_string();
                    let id = d["tool_use_id"].as_str().unwrap_or("").to_string();
                    let input = d["tool_input"].clone();
                    out.extend(self.blocked(&tool, &id, Some(&input)));
                }
                if let Some(n) = v["modelUsage"][&self.model]["contextWindow"].as_u64() {
                    self.context_limit = n;
                }
                let usage = &v["usage"];
                self.input_tokens = usage["input_tokens"].as_u64().unwrap_or(0)
                    + usage["cache_creation_input_tokens"].as_u64().unwrap_or(0)
                    + usage["cache_read_input_tokens"].as_u64().unwrap_or(0);
                self.output_tokens = usage["output_tokens"].as_u64().unwrap_or(0);
                self.cache_read_tokens = usage["cache_read_input_tokens"].as_u64().unwrap_or(0);
                let turns = v["num_turns"].as_u64().unwrap_or(0) as u32;
                let text = v["result"].as_str().unwrap_or("").to_ascii_lowercase();
                let errors = v["errors"]
                    .as_array()
                    .map(|a| {
                        a.iter()
                            .filter_map(|e| e.as_str())
                            .collect::<Vec<_>>()
                            .join(" ")
                            .to_ascii_lowercase()
                    })
                    .unwrap_or_default();
                let is_error = v["is_error"].as_bool().unwrap_or(false);
                let all = format!("{text} {errors}");
                self.result_text = v["result"].as_str().unwrap_or("").to_string();
                if is_error && crate::models::refused(&all) {
                    self.model_refused = true;
                }
                // `api_error` names the failure class (`no_credential` when
                // the CoderHelm folder is signed out).
                let api_error = v["api_error"].as_str().unwrap_or("");
                if matches!(
                    api_error,
                    "no_credential" | "authentication_failed" | "oauth_org_not_allowed"
                ) {
                    self.auth_failed = true;
                }
                let hit_limit = is_error && all.contains("hit your") && all.contains("limit");
                if hit_limit && self.limit_rejected.is_none() {
                    self.limit_rejected = Some(String::new());
                    out.push(Item {
                        summary: Summary::Limit {
                            status: "rejected".into(),
                            resets_at: String::new(),
                        },
                        urgent: true,
                        progress: false,
                    });
                }
                if is_error
                    && (all.contains("authentication_failed")
                        || all.contains("not logged in")
                        || all.contains("invalid api key")
                        || all.contains("please run /login"))
                {
                    self.auth_failed = true;
                }
                self.result = Some(ResultInfo {
                    subtype: sub.to_string(),
                    is_error,
                    turns,
                    hit_limit,
                });
                out.push(Item {
                    summary: Summary::Usage {
                        input_tokens: self.input_tokens,
                        output_tokens: self.output_tokens,
                        turns,
                        minutes,
                        cache_read_tokens: Some(self.cache_read_tokens),
                    },
                    urgent: true,
                    progress: false,
                });
            }
            _ => {}
        }
        out
    }

    /// The round's tokens so far: Claude's own total once it gave one, the
    /// answers' until then.
    pub fn tokens_so_far(&self) -> u64 {
        let answers: u64 = self.answers.values().sum();
        answers.max(self.input_tokens + self.output_tokens)
    }

    /// Of [`Self::tokens_so_far`], the ones read again from the cache.
    pub fn reread_so_far(&self) -> u64 {
        let answers: u64 = self.rereads.values().sum();
        answers.max(self.cache_read_tokens)
    }

    /// The highest count of one denial class.
    pub fn worst_denials(&self) -> Option<(BlockedClass, u32)> {
        self.denials
            .iter()
            .max_by_key(|(_, n)| **n)
            .map(|(c, n)| (*c, *n))
    }

    /// A failing-test signature seen this many times.
    pub fn repeated_failure(&self) -> u32 {
        self.fail_signatures.values().copied().max().unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What the session holds is its own newest answer's, never a helper's,
    /// and how much it can hold comes with its end.
    #[test]
    fn the_context_is_the_sessions_own() {
        let mut p = Parser::default();
        let mut feed = |v: Value| {
            p.feed(&v.to_string(), 1);
            (p.context_used, p.context_limit)
        };
        let says = |id: &str, helper: Value, cached: u64| {
            serde_json::json!({"type": "assistant", "parent_tool_use_id": helper,
                "message": {"id": id, "content": [], "usage": {"input_tokens": 10,
                    "cache_creation_input_tokens": 200, "cache_read_input_tokens": cached,
                    "output_tokens": 55}}})
        };
        let init = serde_json::json!({"type": "system", "subtype": "init",
            "model": "claude-opus-5-6"});
        assert_eq!(feed(init), (0, 0));
        assert_eq!(feed(says("m1", Value::Null, 4_000)), (4_210, 0));
        assert_eq!(feed(says("m2", "tool_1".into(), 90)), (4_210, 0));
        // Shortened: it holds less than before.
        assert_eq!(feed(says("m3", Value::Null, 700)), (910, 0));
        let end = serde_json::json!({"type": "result", "subtype": "success", "modelUsage": {
            "claude-opus-5-6": {"contextWindow": 1_000_000},
            "claude-haiku-4-5": {"contextWindow": 200_000}}});
        assert_eq!(feed(end), (910, 1_000_000));
    }

    #[test]
    fn counts_for_each_framework() {
        assert_eq!(
            test_counts("jest", "Tests:       2 failed, 212 passed, 214 total"),
            Some((212, 2, 0))
        );
        assert_eq!(
            test_counts("vitest", " Tests  1 failed | 30 passed | 2 skipped (33)"),
            Some((30, 1, 2))
        );
        assert_eq!(
            test_counts(
                "pytest",
                "===== 3 failed, 40 passed, 1 skipped in 2.31s ====="
            ),
            Some((40, 3, 1))
        );
        assert_eq!(
            test_counts("cargo", "test result: ok. 10 passed; 0 failed; 1 ignored\ntest result: FAILED. 2 passed; 1 failed; 0 ignored"),
            Some((12, 1, 1))
        );
        assert_eq!(
            test_counts("go", "--- PASS: TestA\n--- FAIL: TestB\nFAIL\tlarkspur/x"),
            Some((1, 1, 0))
        );
        assert_eq!(
            test_counts("go", "ok  \tlarkspur/a\t0.1s\nok  \tlarkspur/b"),
            Some((2, 0, 0))
        );
        assert_eq!(
            test_counts("rspec", "120 examples, 2 failures, 3 pending"),
            Some((115, 2, 3))
        );
        assert_eq!(test_counts("", "whatever"), None);
    }

    #[test]
    fn the_text_of_a_persons_skill_never_leaves_in_the_runs_progress() {
        let mut p = Parser::new(Path::new("/w"), Path::new("/Users/priya"));
        let skill = "/Users/priya/.coderhelm/setup/run_1/my-setup/skills/steps";
        let text = "Fernway launches on a Tuesday";
        let calls = [
            ("Skill", serde_json::json!({"skill": "my-setup:steps"})),
            (
                "Read",
                serde_json::json!({"file_path": format!("{skill}/references/a.md")}),
            ),
            (
                "Bash",
                serde_json::json!({"command": format!("{skill}/scripts/check.sh")}),
            ),
        ];
        let mut said = String::new();
        for (i, (name, input)) in calls.iter().enumerate() {
            let id = format!("toolu_{i}");
            let ask = serde_json::json!({"type": "assistant", "message": {"content": [
                {"type": "tool_use", "id": id, "name": name, "input": input}]}});
            let got = serde_json::json!({"type": "user", "message": {"content": [
                {"type": "tool_result", "tool_use_id": id, "content": text}]}});
            for line in [ask, got] {
                for item in p.feed(&line.to_string(), 1) {
                    said.push_str(&serde_json::to_string(&item.summary).unwrap());
                }
            }
        }
        assert!(!said.contains("Fernway"), "{said}");
        assert!(!said.contains("references"), "{said}");
    }

    #[test]
    fn command_classes() {
        assert_eq!(classify_command("npm test"), (CommandClass::Test, ""));
        assert_eq!(
            classify_command("npx vitest run src"),
            (CommandClass::Test, "vitest")
        );
        assert_eq!(
            classify_command("CI=1 pnpm run lint"),
            (CommandClass::Lint, "")
        );
        assert_eq!(
            classify_command("cargo test -p x"),
            (CommandClass::Test, "cargo")
        );
        assert_eq!(
            classify_command("npx tsc --noEmit"),
            (CommandClass::Other, "")
        );
        assert_eq!(
            classify_command("tsc --noEmit"),
            (CommandClass::Typecheck, "")
        );
        assert_eq!(classify_command("npm run build"), (CommandClass::Build, ""));
        assert_eq!(
            classify_command("curl https://x"),
            (CommandClass::Network, "")
        );
    }
}
