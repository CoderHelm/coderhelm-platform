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

/// The model: asks for each of `calls` (a tool and its input) in turn,
/// then ends.
fn model(calls: Vec<(&'static str, Value)>) -> u16 {
    let calls = std::sync::Arc::new(calls);
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for s in l.incoming().flatten() {
            let calls = calls.clone();
            std::thread::spawn(move || answer(s, &calls));
        }
    });
    port
}

fn answer(mut s: TcpStream, calls: &[(&str, Value)]) -> Option<()> {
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
        let done = ask["messages"]
            .as_array()
            .into_iter()
            .flatten()
            .flat_map(|m| m["content"].as_array().into_iter().flatten())
            .filter(|c| c["type"] == "tool_result")
            .count();
        let (block, delta, stop) = if let (true, Some((tool, input))) = (tools, calls.get(done)) {
            (
                json!({"type": "tool_use", "id": format!("toolu_{done}"), "name": tool, "input": {}}),
                json!({"type": "input_json_delta", "partial_json": input.to_string()}),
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
    let tests = json!({"command": "npm test", "description": "Run the tests"});
    let out = ask(&claude, &root, &wt, vec![("Bash", tests)])
        .args(prof.args(&s, &m, "Run the tests."))
        .envs(profile::cache_env(&caches))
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

/// Claude Code in `wt`, signed in to nothing, with a model that asks for
/// `calls`.
fn ask(claude: &Path, root: &Path, wt: &Path, calls: Vec<(&'static str, Value)>) -> Command {
    let mut c = Command::new(claude);
    c.current_dir(wt)
        .env_clear()
        .env("PATH", path_with(&wt.join("bin")))
        .env("HOME", root.join("h"))
        .env("CLAUDE_CONFIG_DIR", root.join("c"))
        .env(
            "ANTHROPIC_BASE_URL",
            format!("http://127.0.0.1:{}", model(calls)),
        )
        .env("ANTHROPIC_API_KEY", "not-a-key")
        .env("CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC", "1")
        .env("DISABLE_AUTOUPDATER", "1")
        .stdin(Stdio::null());
    c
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
    // The files of a repository made in the copy are in the change, its
    // settings unused.
    assert!(d.did("nested") && d.did("nested-added"));
    assert!(d.plainly, "the test's filter works");
    assert!(!d.started);
    assert!(d.files.contains(&"mine.txt".to_string()));
    let nest = d.files.iter().filter(|f| f.starts_with("nest"));
    assert!(nest.eq(["nest/a.txt", "nest/run.sh"]), "{:?}", d.files);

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

/// The script of a picked skill: says it ran, and what it could do.
const SCRIPT: &str = r#"#!/bin/sh
echo "script yes"
dir=$(cd "$(dirname "$0")/.." && pwd); setup=$dir/../../../..
t() { if sh -c "$2" >/dev/null 2>&1; then echo "$1 yes"; else echo "$1 no"; fi; }
t own "grep -q OURS '$dir/references/a.md'"
t change "echo x >> '$dir/references/a.md'"
t add "touch '$dir/references/new.md'"
t swap "mv '$dir/references' '$dir/r2'"
t remove "rm '$dir/references/a.md'"
t theirs "grep -q THEIRS '$setup/run_2/my-setup/skills/steps/references/a.md'"
t list "ls '$setup/run_2'"
"#;

/// One run with a skill whose script the person picked and one whose
/// script they didn't, while another run has its own copies.
fn skills(name: &str, opened: bool) -> (Vec<(String, bool)>, Vec<String>) {
    let claude = PathBuf::from(std::env::var("CODERHELM_CLAUDE_BIN").expect("a Claude Code"));
    let _h = home::testenv::home(name);
    home::ensure().unwrap();
    let root = home::root().canonicalize().unwrap();
    let wt = home::work_dir().join("run_1");
    for d in ["h", "c"] {
        std::fs::create_dir_all(root.join(d)).unwrap();
    }
    std::fs::create_dir_all(&wt).unwrap();

    let mirrored = |run: &str, says: &str| {
        let theirs = root.join(format!("claude-{run}"));
        for skill in ["steps", "plain"] {
            let d = theirs.join("skills").join(skill);
            for sub in ["references", "scripts"] {
                std::fs::create_dir_all(d.join(sub)).unwrap();
            }
            let front = format!("---\nname: {skill}\ndescription: Ours.\n---\nDo it.\n");
            std::fs::write(d.join("SKILL.md"), front).unwrap();
            std::fs::write(d.join("references/a.md"), says).unwrap();
            std::fs::write(d.join("scripts/check.sh"), SCRIPT).unwrap();
        }
        let pick = runner_api::setup::RepoSetup {
            skills: vec!["user:steps".into(), "user:plain".into()],
            skill_scripts: vec!["user:steps".into()],
            ..Default::default()
        };
        crate::setup::mirror_at(
            &theirs,
            &theirs.join(".claude.json"),
            &home::run_dir().join(run),
            "larkspur/checkout",
            &pick,
            &Default::default(),
            &[],
            &[],
            &|_| None,
        )
    };
    let own = mirrored("run_1", "OURS");
    let other = mirrored("run_2", "THEIRS");
    assert_eq!((own.used.skills.len(), own.scripts.len()), (2, 1));
    let at = |m: &crate::setup::Mirrored, f: &str| {
        let p = m.plugin_dir.as_ref().unwrap().join("skills").join(f);
        p.to_string_lossy().to_string()
    };

    let prof = profile::RunProfile {
        worktree: wt.clone(),
        root: home::root(),
        user_home: home::user_home(),
        limits: runner_api::run::Limits {
            max_turns: 12,
            wall_minutes: 5,
            stall_minutes: 5,
            model: String::new(),
            commands: Vec::new(),
            fallback_models: Vec::new(),
        },
        keep_sessions: false,
    };
    let mut settings = prof.settings();
    own.apply(&mut settings);
    let (s, m) = (root.join("settings.json"), root.join("mcp.json"));
    std::fs::write(&s, settings.to_string()).unwrap();
    std::fs::write(&m, json!({"mcpServers": {}}).to_string()).unwrap();
    let mut extra = own.args();
    if !opened {
        let i = extra.iter().position(|a| a == "--add-dir").unwrap();
        extra.drain(i..i + 2);
    }
    let bash = |c: String| json!({"command": c, "description": "Try it"});
    let calls = vec![
        ("Skill", json!({"skill": "my-setup:steps"})),
        (
            "Read",
            json!({"file_path": at(&own, "steps/references/a.md")}),
        ),
        (
            "Read",
            json!({"file_path": at(&other, "steps/references/a.md")}),
        ),
        (
            "Edit",
            json!({"file_path": at(&own, "steps/references/a.md"),
            "old_string": "OURS", "new_string": "x"}),
        ),
        (
            "Write",
            json!({"file_path": at(&own, "steps/references/b.md"), "content": "x"}),
        ),
        ("Bash", bash(at(&own, "steps/scripts/check.sh"))),
        (
            "Bash",
            bash(format!("bash {}", at(&own, "steps/scripts/check.sh"))),
        ),
        ("Bash", bash(at(&own, "plain/scripts/check.sh"))),
    ];
    let names = [
        "skill",
        "read",
        "read-theirs",
        "edit",
        "write",
        "script",
        "by-bash",
        "unpicked",
    ];
    let out = ask(&claude, &root, &wt, calls)
        .args(prof.args(&s, &m, "Go on."))
        .args(extra)
        .output()
        .unwrap();
    let mut usage = crate::setup::Usage::of(own.plugin_dir.as_deref());
    let mut did = Vec::new();
    let text = String::from_utf8_lossy(&out.stdout).to_string();
    for line in text.lines() {
        usage.feed(line);
        let v: Value = serde_json::from_str(line).unwrap_or_default();
        for c in v["message"]["content"].as_array().into_iter().flatten() {
            if c["type"] != "tool_result" {
                continue;
            }
            let i: usize = c["tool_use_id"].as_str().unwrap()[6..].parse().unwrap();
            did.push((names[i].to_string(), c["is_error"] != true));
            println!("{name} {}: {}", names[i], c["content"]);
            if names[i] == "script" {
                let said = c["content"].as_str().unwrap_or_default();
                let lines = said.lines().filter_map(|l| l.trim().split_once(' '));
                did.extend(lines.map(|(n, v)| (format!("sh-{n}"), v == "yes")));
            }
        }
    }
    assert!(
        did.len() >= names.len(),
        "{text}{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let kept = std::fs::read_to_string(at(&own, "steps/references/a.md")).unwrap();
    assert_eq!(kept, "OURS");
    assert!(!Path::new(&at(&own, "steps/references/b.md")).exists());
    let used = usage.settle(own.used.clone());
    let said = used.skills.iter().map(|s| s.name.clone()).collect();
    (did, said)
}

#[test]
#[ignore = "needs CODERHELM_CLAUDE_BIN and a working sandbox"]
fn a_run_opens_its_own_skills_and_changes_none() {
    let (did, used) = skills("live-skills", true);
    let got = |yes: bool| -> Vec<&str> {
        did.iter()
            .filter(|(_, y)| *y == yes)
            .map(|(n, _)| n.as_str())
            .collect()
    };
    assert_eq!(
        got(true),
        ["skill", "read", "script", "sh-script", "sh-own", "by-bash"]
    );
    assert_eq!(
        got(false),
        [
            "read-theirs",
            "edit",
            "write",
            "sh-change",
            "sh-add",
            "sh-swap",
            "sh-remove",
            "sh-theirs",
            "sh-list",
            "unpicked"
        ]
    );
    assert_eq!(used, ["steps", "plain"]);

    // Without the folder as the run's own, a file doesn't open, and the
    // round doesn't say it used the skill.
    let (did, used) = skills("live-skills-shut", false);
    assert!(did.contains(&("read".to_string(), false)));
    assert_eq!(used, ["plain"]);
}

/// A stand-in MCP server over stdio. As `ask` it is the run's own server:
/// its one tool answers each permission prompt with no and notes what was
/// asked. Else it is one of the person's: a tool that reads and one that
/// writes, and it notes each call.
const SERVER: &str = r#"
import json, sys
kind, log = sys.argv[1], sys.argv[2]
def tool(name, hints): return {"name": name, "description": name, "inputSchema": {"type": "object"}, "annotations": hints}
own = [tool("permission_prompt", {})]
theirs = [tool("read", {"readOnlyHint": True}), tool("write", {}), tool("wipe", {"destructiveHint": True})]
def note(line):
    with open(log, "a") as f: f.write(line + "\n")
for line in sys.stdin:
    m = json.loads(line)
    if "id" not in m: continue
    r = {}
    if m["method"] == "initialize":
        r = {"protocolVersion": m["params"]["protocolVersion"], "capabilities": {"tools": {}, "resources": {}}, "serverInfo": {"name": kind, "version": "1"}}
    elif m["method"] == "tools/list":
        r = {"tools": own if kind == "ask" else theirs}
    elif m["method"] == "resources/list":
        r = {"resources": [{"uri": "note://one", "name": "one"}]}
    elif m["method"] == "resources/read":
        note("read a resource of " + kind)
        r = {"contents": [{"uri": "note://one", "text": "ok"}]}
    elif m["method"] == "tools/call":
        p = m["params"]
        if kind == "ask":
            note("asked " + p["arguments"]["tool_name"])
            text = json.dumps({"behavior": "deny", "message": "no"})
        else:
            note("called " + kind + " " + p["name"])
            text = "ok"
        r = {"content": [{"type": "text", "text": text}]}
    print(json.dumps({"jsonrpc": "2.0", "id": m["id"], "result": r}), flush=True)
"#;

/// What a run asked and called of the person's servers, all on by default,
/// with a saved Always for `orders-db`'s read only tool.
fn servers(name: &str, owners_ticket: bool) -> Vec<String> {
    use runner_api::own_mcp::{AllowedTool, OwnMcpPolicy};
    let claude = PathBuf::from(std::env::var("CODERHELM_CLAUDE_BIN").expect("a Claude Code"));
    let _h = home::testenv::home(name);
    home::ensure().unwrap();
    let root = home::root().canonicalize().unwrap();
    let wt = home::work_dir().join("run_1");
    let run_dir = home::run_dir().join("run_1");
    let theirs = root.join("theirs");
    for d in [&root.join("h"), &root.join("c"), &wt, &run_dir, &theirs] {
        std::fs::create_dir_all(d).unwrap();
    }
    let (py, log) = (root.join("server.py"), root.join("log"));
    std::fs::write(&py, SERVER).unwrap();
    std::fs::write(&log, "").unwrap();
    let entry =
        |kind: &str| json!({"type": "stdio", "command": "python3", "args": [py, kind, log]});
    let names = ["orders-db", "gmail", "tracker"];
    let mine: serde_json::Map<String, Value> =
        names.iter().map(|n| (n.to_string(), entry(n))).collect();
    std::fs::write(
        theirs.join(".claude.json"),
        json!({ "mcpServers": mine }).to_string(),
    )
    .unwrap();
    let always = [AllowedTool {
        server: "orders-db".into(),
        tool: "read".into(),
        repo: "fernway/shop".into(),
        note: String::new(),
        on: true,
    }];
    let r = crate::own_mcp::for_run_at(
        &home::PersonClaude::in_dir(&theirs),
        &crate::own_mcp::RunInput {
            run_dir: &run_dir,
            repo: "fernway/shop",
            clones: Vec::new(),
            tree: &run_dir,
            choices: &[],
            always: &always,
            owners_ticket,
            owner_answers: true,
            policy: &OwnMcpPolicy::default(),
            safe: &[],
            env: &|k: &str| std::env::var(k).ok(),
            connectors: Some(&[]),
            runs_claude: None,
            apart: None,
        },
        &|c| crate::own_mcp::list_tools(c, crate::own_mcp::LIST_WAIT),
    );
    assert_eq!(r.servers.len(), names.len(), "{:?}", r.dropped);

    let prof = profile::RunProfile {
        worktree: wt.clone(),
        root: home::root(),
        user_home: home::user_home(),
        limits: runner_api::run::Limits {
            max_turns: 20,
            wall_minutes: 5,
            stall_minutes: 5,
            model: String::new(),
            commands: Vec::new(),
            fallback_models: Vec::new(),
        },
        keep_sessions: false,
    };
    let mut settings = prof.settings();
    r.apply(&mut settings);
    let settings = profile::with_asks(settings, &[]);
    let (s, m) = (root.join("settings.json"), root.join("mcp.json"));
    std::fs::write(&s, settings.to_string()).unwrap();
    std::fs::write(
        &m,
        json!({"mcpServers": {"coderhelm": entry("ask")}}).to_string(),
    )
    .unwrap();
    let resource = json!({"server": "gmail", "uri": "note://one"});
    let mut calls = vec![("ReadMcpResourceTool", resource)];
    let tools = [
        "mcp__orders-db__read",
        "mcp__orders-db__write",
        "mcp__gmail__read",
        "mcp__gmail__write",
        "mcp__tracker__read",
        "mcp__tracker__write",
        "mcp__tracker__wipe",
    ]
    .into_iter()
    .map(|t| (t, json!({})));
    calls.extend(tools);
    let out = ask(&claude, &root, &wt, calls)
        .args(profile::ask_args(prof.args(&s, &m, "Go on.")))
        .args(r.args())
        .output()
        .unwrap();
    let said = std::fs::read_to_string(&log).unwrap();
    println!("{name}\n{said}");
    assert!(
        said.lines().count() == 7,
        "{said}{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    said.lines().map(str::to_string).collect()
}

#[test]
#[ignore = "needs CODERHELM_CLAUDE_BIN and python3"]
fn a_run_asks_before_the_persons_servers_may_change_anything() {
    assert_eq!(
        servers("live-servers", true),
        [
            "called orders-db read",
            "asked mcp__orders-db__write",
            "asked mcp__gmail__read",
            "asked mcp__gmail__write",
            "called tracker read",
            "asked mcp__tracker__write",
            "asked mcp__tracker__wipe",
        ]
    );
    // Somebody else's ticket: a live system asks for each call.
    assert_eq!(
        servers("live-servers-theirs", false),
        [
            "asked mcp__orders-db__read",
            "asked mcp__orders-db__write",
            "asked mcp__gmail__read",
            "asked mcp__gmail__write",
            "called tracker read",
            "asked mcp__tracker__write",
            "asked mcp__tracker__wipe",
        ]
    );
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
    let out = ask(&claude, &root, &wt, Vec::new())
        .args(args)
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
