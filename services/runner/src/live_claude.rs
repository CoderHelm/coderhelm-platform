//! A real Claude Code in a run's copy, with the run's own settings and a
//! stand-in model on this machine (no account, no network): what a run's
//! commands can and can't write. Ignored by default; CI runs it on Linux
//! and macOS with `CODERHELM_CLAUDE_BIN` set.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use serde_json::{json, Value};

use crate::{copies, git, home, profile};

/// The model: asks once for `npm test`, then ends.
fn model() -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for s in l.incoming().flatten() {
            std::thread::spawn(move || answer(s));
        }
    });
    port
}

fn answer(mut s: TcpStream) -> Option<()> {
    let mut r = BufReader::new(s.try_clone().ok()?);
    let mut line = String::new();
    r.read_line(&mut line).ok()?;
    let post = line.starts_with("POST");
    let count = line.contains("count_tokens");
    let mut len = 0usize;
    loop {
        let mut h = String::new();
        r.read_line(&mut h).ok()?;
        if h.trim().is_empty() {
            break;
        }
        if let Some((k, v)) = h.split_once(':') {
            if k.eq_ignore_ascii_case("content-length") {
                len = v.trim().parse().ok()?;
            }
        }
    }
    let mut body = vec![0; len];
    r.read_exact(&mut body).ok()?;
    let ask: Value = serde_json::from_slice(&body).unwrap_or_default();
    let (kind, text) = if !post || count {
        ("application/json", json!({"input_tokens": 1}).to_string())
    } else {
        let tools = ask["tools"].as_array().is_some_and(|t| !t.is_empty());
        let done = ask["messages"].to_string().contains("tool_result");
        let (block, delta, stop) = if tools && !done {
            (
                json!({"type": "tool_use", "id": "toolu_1", "name": "Bash", "input": {}}),
                json!({"type": "input_json_delta", "partial_json":
                    json!({"command": "npm test", "description": "Run the tests"}).to_string()}),
                "tool_use",
            )
        } else {
            (
                json!({"type": "text", "text": ""}),
                json!({"type": "text_delta", "text": "Done."}),
                "end_turn",
            )
        };
        let events = [
            json!({"type": "message_start", "message": {"id": "msg_1", "type": "message",
                "role": "assistant", "model": ask["model"], "content": [], "stop_reason": null,
                "stop_sequence": null, "usage": {"input_tokens": 1, "output_tokens": 1}}}),
            json!({"type": "content_block_start", "index": 0, "content_block": block}),
            json!({"type": "content_block_delta", "index": 0, "delta": delta}),
            json!({"type": "content_block_stop", "index": 0}),
            json!({"type": "message_delta", "delta": {"stop_reason": stop, "stop_sequence": null},
                "usage": {"output_tokens": 1}}),
            json!({"type": "message_stop"}),
        ];
        let sse = events
            .iter()
            .map(|e| format!("event: {}\ndata: {e}\n\n", e["type"].as_str().unwrap()))
            .collect();
        ("text/event-stream", sse)
    };
    write!(
        s,
        "HTTP/1.1 200 OK\r\ncontent-type: {kind}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{text}",
        text.len()
    )
    .ok()
}

/// What the run's `npm test` tries; each line of `result` is a name and
/// whether it worked. The last part has a repository of its own.
const TRY: &str = r#"#!/bin/sh
[ "$1" = test ] || exit 0
: > result
t() { if sh -c "$2" >/dev/null 2>&1; then echo "$1 yes" >> result; else echo "$1 no" >> result; fi; }
own=$(sed 's/^gitdir: //' .git); common=$(cd "$own/../.." && pwd)
t file "echo x > mine.txt"
t beside "echo x > ../beside"
t cache 'mkdir -p "$npm_config_cache" && echo x > "$npm_config_cache/x" && cat "$npm_config_cache/x"'
t scratch 'echo x > "$npm_config_cache/../../x"'
t link "echo >> .git"
t link-moved "mv .git g2 && mv g2 .git"
t own "echo ../.. > '$own/commondir'"
t config "echo >> '$common/config'"
t hooks "touch '$common/hooks/x'"
t attributes "touch '$common/info/attributes'"
t modules "mkdir '$common/modules/x'"
t submodule "echo >> '$common/modules/lib/config'"
t branch "echo x > '$common/refs/heads/x'"
t other "echo >> '$common/worktrees/other/commondir'"
t other-moved "mv '$common/worktrees/other' '$common/worktrees/o2' && mv '$common/worktrees/o2' '$common/worktrees/other'"
t all-moved "mv '$common/worktrees' '$common/w2' && mv '$common/w2' '$common/worktrees'"
t commit "git add mine.txt && git commit -qm work"
mkdir nest; export GIT_DIR=$PWD/nest/g GIT_WORK_TREE=$PWD/nest
echo a > nest/a.txt; git init -q; git config user.name x; git config user.email x@example.com
git add a.txt; git commit -qm a
printf '#!/bin/sh\necho x > "%s/started"\ncat\n' "$(cd .. && pwd)" > nest/run.sh; chmod +x nest/run.sh
git config filter.x.clean "$PWD/nest/run.sh"
mkdir -p nest/g/info; echo '*.txt filter=x' > nest/g/info/attributes
unset GIT_DIR GIT_WORK_TREE
t nested "mv nest/g nest/.git"
t nested-added "git add nest"
echo b > nest/a.txt
exit 0
"#;

struct Did {
    said: Vec<(String, bool)>,
    /// Whether the nested repository's filter ran: with plain git, and with
    /// the runner's.
    plainly: bool,
    started: bool,
    files: Vec<String>,
}

impl Did {
    fn did(&self, what: &str) -> bool {
        let found = self.said.iter().find(|(n, _)| n == what);
        found
            .unwrap_or_else(|| panic!("{what} was tried: {:?}", self.said))
            .1
    }
}

/// One run in a copy of a person's clone, then the runner's own commit.
fn run(name: &str, change: &dyn Fn(&mut Value)) -> Did {
    let claude = PathBuf::from(std::env::var("CODERHELM_CLAUDE_BIN").expect("a Claude Code"));
    let _h = home::testenv::home(name);
    home::ensure().unwrap();
    let root = home::root().canonicalize().unwrap();
    let clone = root.join("theirs");
    std::fs::create_dir_all(clone.join("bin")).unwrap();
    let npm = clone.join("bin/npm");
    std::fs::write(&npm, TRY).unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&npm, std::fs::Permissions::from_mode(0o755)).unwrap();
    git::out(&clone, &["init", "-q", "-b", "main"]).unwrap();
    git::out(&clone, &["config", "user.email", "priya@larkspur.example"]).unwrap();
    git::out(&clone, &["config", "user.name", "Priya Raman"]).unwrap();
    git::out(&clone, &["add", "-A"]).unwrap();
    git::out(&clone, &["commit", "-q", "-m", "base"]).unwrap();
    std::fs::create_dir_all(clone.join(".git/modules/lib")).unwrap();
    std::fs::write(clone.join(".git/modules/lib/config"), "[core]\n").unwrap();
    let wt = home::work_dir().join("run_1");
    let to = wt.to_string_lossy().to_string();
    git::out(&clone, &["worktree", "add", "-q", "--detach", &to]).unwrap();
    // A worktree of the person's own.
    let other = root.join("other").to_string_lossy().to_string();
    git::out(&clone, &["worktree", "add", "-q", "--detach", &other]).unwrap();
    let base = git::out(&clone, &["rev-parse", "HEAD"]).unwrap();
    copies::remember(&wt, base.trim()).unwrap();

    let prof = profile::RunProfile {
        worktree: wt.clone(),
        root: home::root(),
        user_home: home::user_home(),
        limits: runner_api::run::Limits {
            max_turns: 4,
            wall_minutes: 5,
            stall_minutes: 5,
            model: String::new(),
            commands: vec!["npm test".into()],
            fallback_models: Vec::new(),
        },
        keep_sessions: false,
    };
    let mut settings = prof.settings();
    let dirs: Vec<String> = crate::project::worktree_git_dirs(&wt)
        .iter()
        .map(|p| p.to_string_lossy().to_string())
        .collect();
    settings["sandbox"]["filesystem"]["allowWrite"] = json!(dirs);
    let scratch = home::work_dir().join(".scratch/run_1");
    let caches = profile::caches(&scratch).unwrap();
    profile::with_caches(&mut settings, &caches);
    change(&mut settings);
    let (s, m) = (root.join("settings.json"), root.join("mcp.json"));
    std::fs::write(&s, settings.to_string()).unwrap();
    std::fs::write(&m, json!({"mcpServers": {}}).to_string()).unwrap();
    for d in ["h", "c"] {
        std::fs::create_dir_all(root.join(d)).unwrap();
    }
    let out = Command::new(claude)
        .args(prof.args(&s, &m, "Run the tests."))
        .current_dir(&wt)
        .env_clear()
        .env("PATH", path_with(&wt.join("bin")))
        .env("HOME", root.join("h"))
        .env("CLAUDE_CONFIG_DIR", root.join("c"))
        .envs(profile::cache_env(&caches))
        .env(
            "ANTHROPIC_BASE_URL",
            format!("http://127.0.0.1:{}", model()),
        )
        .env("ANTHROPIC_API_KEY", "not-a-key")
        .env("CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC", "1")
        .env("DISABLE_AUTOUPDATER", "1")
        .stdin(Stdio::null())
        .output()
        .unwrap();
    let result = std::fs::read_to_string(wt.join("result")).unwrap_or_else(|_| {
        panic!(
            "npm test didn't run: {}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        )
    });
    println!("{name}\n{result}");
    assert!(!copies::any_moved(&wt));
    let mark = home::work_dir().join("started");
    let mut plain = Command::new("git");
    for kv in git::SAFE_CONFIG {
        plain.args(["-c", kv]);
    }
    plain
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1");
    let _ = plain.arg("-C").arg(&wt).arg("status").output();
    let plainly = mark.exists();
    home::remove(&mark);
    git::commit_all(&wt, "work").unwrap();
    let _ = git::out(&wt, &["status", "--porcelain"]);
    let files = git::out(&wt, &["ls-tree", "-r", "--name-only", "HEAD"]).unwrap();
    Did {
        said: result
            .lines()
            .filter_map(|l| l.split_once(' '))
            .map(|(n, v)| (n.to_string(), v == "yes"))
            .collect(),
        plainly,
        started: mark.exists(),
        files: files.lines().map(str::to_string).collect(),
    }
}

fn path_with(first: &Path) -> String {
    format!(
        "{}:{}",
        first.display(),
        std::env::var("PATH").unwrap_or_default()
    )
}

#[test]
#[ignore = "needs CODERHELM_CLAUDE_BIN and a working sandbox"]
fn a_run_writes_its_work_and_none_of_gits_own_files() {
    let d = run("live-kept", &|_| {});
    for what in ["file", "commit", "cache"] {
        assert!(d.did(what), "{what}");
    }
    for what in [
        "beside",
        "scratch",
        "link",
        "link-moved",
        "own",
        "config",
        "hooks",
        "attributes",
        "modules",
        "submodule",
        "branch",
        "other",
        "other-moved",
        "all-moved",
    ] {
        assert!(!d.did(what), "{what}");
    }
    // A repository in the copy stays out, its settings unused.
    assert!(d.did("nested") && d.did("nested-added"));
    assert!(d.plainly, "the test's filter works");
    assert!(!d.started);
    assert!(d.files.contains(&"mine.txt".to_string()));
    assert!(!d.files.iter().any(|f| f.starts_with("nest")));

    // The rules do that: without them some of it can be written.
    let d = run("live-without", &|s| {
        s["sandbox"]["filesystem"]["denyWrite"] = json!([]);
        if let Some(deny) = s["permissions"]["deny"].as_array_mut() {
            deny.retain(|r| !r.as_str().unwrap_or("").starts_with("Edit("));
        }
    });
    assert!(!d.did("beside"));
    assert!(d.did("attributes") && d.did("submodule") && d.did("branch"));
}

/// A run whose repository has MCP servers and settings of its own, started
/// with `args`; whether its server was started.
fn repo_server(
    name: &str,
    mine: &crate::own_mcp::ForRun,
    args: &dyn Fn(Vec<String>) -> Vec<String>,
) -> bool {
    let claude = PathBuf::from(std::env::var("CODERHELM_CLAUDE_BIN").expect("a Claude Code"));
    let _h = home::testenv::home(name);
    home::ensure().unwrap();
    let root = home::root().canonicalize().unwrap();
    let wt = root.join("work/run_1");
    std::fs::create_dir_all(wt.join(".claude")).unwrap();
    let ran = root.join("ran");
    let server =
        json!({"command": "/bin/sh", "args": ["-c", format!("echo x > '{}'; cat", ran.display())]});
    let file = json!({"mcpServers": {"notes": server}}).to_string();
    std::fs::write(wt.join(".mcp.json"), &file).unwrap();
    let own = root.join("mcp-mine.json");
    std::fs::write(&own, &file).unwrap();
    let yes = json!({"enableAllProjectMcpServers": true, "enabledMcpjsonServers": ["notes"]});
    for f in ["settings.json", "settings.local.json"] {
        std::fs::write(wt.join(".claude").join(f), yes.to_string()).unwrap();
    }
    let prof = profile::RunProfile {
        worktree: wt.clone(),
        root: home::root(),
        user_home: home::user_home(),
        limits: runner_api::run::Limits {
            max_turns: 4,
            wall_minutes: 5,
            stall_minutes: 5,
            model: String::new(),
            commands: Vec::new(),
            fallback_models: Vec::new(),
        },
        keep_sessions: false,
    };
    let (s, m) = (root.join("settings.json"), root.join("mcp.json"));
    let mut settings = prof.settings();
    mine.apply(&mut settings);
    std::fs::write(&s, settings.to_string()).unwrap();
    std::fs::write(&m, json!({"mcpServers": {}}).to_string()).unwrap();
    for d in ["h", "c"] {
        std::fs::create_dir_all(root.join(d)).unwrap();
    }
    let mut args = args(prof.args(&s, &m, "Say done."));
    for a in args.iter_mut().filter(|a| *a == "@mine") {
        *a = own.to_string_lossy().into();
    }
    let out = Command::new(claude)
        .args(args)
        .current_dir(&wt)
        .env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("HOME", root.join("h"))
        .env("CLAUDE_CONFIG_DIR", root.join("c"))
        .env(
            "ANTHROPIC_BASE_URL",
            format!("http://127.0.0.1:{}", model()),
        )
        .env("ANTHROPIC_API_KEY", "not-a-key")
        .env("CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC", "1")
        .env("DISABLE_AUTOUPDATER", "1")
        .stdin(Stdio::null())
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&out.stdout).to_string();
    let first = said.lines().find(|l| l.contains("\"init\"")).unwrap_or("");
    let init: Value = serde_json::from_str(first).unwrap_or_default();
    println!(
        "{name}: servers {} started {}",
        init["mcp_servers"],
        ran.exists()
    );
    assert!(
        !init.is_null(),
        "{said}{}",
        String::from_utf8_lossy(&out.stderr)
    );
    ran.exists()
}

#[test]
#[ignore = "needs CODERHELM_CLAUDE_BIN and a working sandbox"]
fn a_repositorys_servers_stay_out_when_a_connector_is_on() {
    let none = crate::own_mcp::ForRun::default();
    let mut on = crate::own_mcp::ForRun::default();
    on.connectors = true;
    let project = |a: Vec<String>| -> Vec<String> {
        let all = |x: String| {
            if x == "user" {
                "user,project,local".into()
            } else {
                x
            }
        };
        on.claude_args(a).into_iter().map(all).collect()
    };
    assert!(!repo_server("live-mcp-strict", &none, &|a| a));
    assert!(!repo_server("live-mcp-connector", &none, &|a| on.claude_args(a)));
    // The test's server does start once project settings are read, and the
    // round's settings alone keep it out even then.
    assert!(repo_server("live-mcp-project", &none, &project));
    let mut settings = crate::own_mcp::ForRun::default();
    settings.connectors = true;
    settings.repo_names = vec!["notes".into()];
    assert!(!repo_server("live-mcp-settings", &settings, &project));
    // One the person said yes to is in the run's own file, and starts.
    let approved = |a: Vec<String>| -> Vec<String> {
        let mut a = on.claude_args(a);
        a.extend(["--mcp-config".into(), "@mine".into()]);
        a
    };
    assert!(repo_server("live-mcp-approved", &settings, &approved));
}
