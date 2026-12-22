//! "Use my MCP servers" on the machine (`runner_api::own_mcp`): finding the
//! person's own MCP servers where Claude Code keeps them, deciding which a
//! run gets, and writing them into the run's own MCP file.
//!
//! **Finding them.** Where the person's own Claude Code keeps them
//! ([`home::PersonClaude`]): `~/.claude.json` and `~/.claude`, or, with
//! `CLAUDE_CONFIG_DIR` set, `.claude.json` and the settings inside that
//! folder (the background service has no shell environment, so it uses the
//! folder `coderhelm setup` recorded). User scope and local scope are in
//! `.claude.json` (`mcpServers`, and `projects["<folder>"].mcpServers` for
//! each of the person's clones the runner knows); project scope is a
//! clone's `.mcp.json`, always listed but never started by the listing
//! itself. A run starts one only when the person approved it, and the
//! approval must come from a file the repository can't write: the person's
//! own `~/.claude.json` project entry or their user settings
//! (`enabledMcpjsonServers`, `enableAllProjectMcpServers`), or a CoderHelm
//! choice. A tracked `.claude/settings.json` in the checkout (or a
//! `.claude/settings.local.json` an install step writes) can only turn a
//! server off, so a commit can't approve the repository's own server. A
//! server the person turned off (`disabledMcpjsonServers`, anywhere) stays
//! off. Enabled
//! plugins' servers (the plugin's `.mcp.json` or `plugin.json`) are named
//! `plugin_<plugin>_<server>`, so a run's tools keep the names Claude Code
//! gives them. claude.ai connectors aren't in any file on the machine:
//! Claude Code fetches them from the Claude account it is signed in with.
//! The runner asks `claude mcp list` in the runs' own Claude folder (in an
//! empty folder, where nothing of the person's starts) for their names and
//! whether each is connected ([`list_connectors`], cached for hours).
//! Only names, the transport and, for a
//! local server, its tools' names and annotations (asked with `tools/list`
//! for a moment, then stopped; cached) leave this module for the server.
//! Commands, arguments, URLs, headers and environment values never do.
//!
//! **At a run.** [`for_run`] takes the servers on for the repository (the
//! default, the person's choice, the team's bounds, checked again here),
//! fills in `${VAR}` and `${VAR:-default}` from the person's environment the
//! way Claude Code would, resolves a bare command on the person's PATH (a
//! run's Claude has a short PATH), and writes them to the run's second MCP
//! file, which only the runner and the servers read: the run folder is
//! denied to Claude. Every environment and header value becomes a held
//! secret for the round (hidden from everything the runner sends and logs)
//! and goes through the production check, which stops the round
//! (`R-PRODUCTION-ENV`) when one looks like production. Tools marked read
//! only are allowed; every other tool is asked (`crate::asks`).
//!
//! **Connectors at a run.** `--strict-mcp-config` keeps every server out
//! that isn't in a `--mcp-config` file, connectors included (Claude Code
//! has no flag that keeps one and not the other). So when any connector is
//! on for the round, the round goes without `--strict-mcp-config`
//! ([`ForRun::claude_args`]) and its settings deny, by name
//! (`deniedMcpServers`), each connector that is off and anything else the
//! runs' own Claude folder would load (a server or plugin someone added
//! there). The repository's `.mcp.json` stays out either way: rounds load
//! only user settings (`--setting-sources user`), and a project server a run
//! uses is in the run's own file. The round's settings also turn off, by
//! name, every server that file has (`disabledMcpjsonServers`). When no connector is on, the round keeps
//! `--strict-mcp-config` as before. A connector's tools are never listed
//! on the machine, so each call asks the person (Allow once, Always in this
//! repo, Deny); plan rounds don't get connectors.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use runner_api::own_mcp::{
    self as om, AllowedTool, Facts, McpChoice, McpScope, McpTool, McpTransport, OwnMcpInventory,
    OwnMcpPolicy, OwnServer,
};
use runner_api::setup::{Dropped, UsedMcp};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::home::{self, PersonClaude};
use crate::secrets::Pair;

/// How long a server has to answer `tools/list`.
pub const LIST_WAIT: Duration = Duration::from_secs(10);
/// How long a listing is kept for Your machine.
const CACHE_SECS: u64 = 6 * 3600;
/// How long a listing is trusted at a run's start; older ones are asked
/// again.
const RUN_CACHE_SECS: u64 = 600;

/// One server as the person configured it: kept on the machine.
#[derive(Debug, Clone)]
pub struct Entry {
    pub name: String,
    pub scope: McpScope,
    /// `owner/name`, for project and local scope.
    pub repo: String,
    pub config: Value,
    /// For project scope: the person approved it (`Some(true)`), turned it
    /// off (`Some(false)`), or neither.
    pub approved: Option<bool>,
}

fn read_json(p: &Path, max: u64) -> Value {
    let label = p
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_default();
    let (v, why) = read_json_why(p, max);
    crate::unknown::set(crate::unknown::Check::McpServers, &label, why.as_deref());
    v
}

/// A Claude settings file, and why it couldn't be read when it is there
/// and doesn't read. Missing is a real "none". Claude Code rewrites
/// `~/.claude.json` often, so one that doesn't parse is read again a few
/// times before its servers count as unreadable (never as "none").
pub fn read_json_why(p: &Path, max: u64) -> (Value, Option<String>) {
    let Ok(m) = std::fs::symlink_metadata(p) else {
        return (Value::Null, None);
    };
    if !m.is_file() {
        return (Value::Null, None);
    }
    if m.len() > max {
        return (
            Value::Null,
            Some(format!("it is over {} MB, too big to read", max >> 20)),
        );
    }
    let mut why = String::new();
    for i in 0..5 {
        if i > 0 {
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        match std::fs::read_to_string(p) {
            Ok(t) => match serde_json::from_str(&t) {
                Ok(v) => return (v, None),
                Err(e) => why = format!("it doesn't read as JSON ({e})"),
            },
            Err(e) => why = format!("it can't be opened ({e})"),
        }
    }
    (Value::Null, Some(why))
}

/// The person's `.claude.json` (`~/.claude.json`, or inside the folder
/// `CLAUDE_CONFIG_DIR` names).
pub fn claude_json(pc: &PersonClaude) -> Value {
    read_json(&pc.json, 32 << 20)
}

fn servers_in(v: &Value) -> Vec<(String, Value)> {
    v.as_object()
        .map(|m| {
            m.iter()
                .filter(|(k, e)| om::server_name_ok(k) && e.is_object())
                .map(|(k, e)| (k.clone(), e.clone()))
                .collect()
        })
        .unwrap_or_default()
}

/// `~/.claude.json`'s entry for one folder, as written or as the disk
/// resolves it.
fn project_entry<'a>(cj: &'a Value, dir: &Path) -> &'a Value {
    let as_written = dir.to_string_lossy().trim_end_matches('/').to_string();
    let real = std::fs::canonicalize(dir)
        .map(|p| p.to_string_lossy().to_string())
        .unwrap_or_else(|_| as_written.clone());
    for k in [&as_written, &real] {
        let e = &cj["projects"][k.as_str()];
        if !e.is_null() {
            return e;
        }
    }
    &Value::Null
}

fn names_of(v: &Value) -> Vec<String> {
    v.as_array()
        .map(|a| {
            a.iter()
                .filter_map(|x| x.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default()
}

/// Whether the person approved a project (`.mcp.json`) server. A "no"
/// anywhere wins. A "yes", though, counts only from `trusted`: files the
/// repository can't write, the person's own `~/.claude.json` project entry
/// and their user settings. `clone` files live inside the checkout
/// (`.claude/settings.json` is tracked in the repository, and
/// `.claude/settings.local.json` a dependency's install step can write), so
/// they may only turn a server off, never on: otherwise a commit could
/// approve the repository's own server and have the runner start its
/// program on the person's machine.
fn approval(name: &str, trusted: &[&Value], clone: &[&Value]) -> Option<bool> {
    let says_no = |p: &&Value| {
        names_of(&p["disabledMcpjsonServers"])
            .iter()
            .any(|n| n == name)
    };
    if trusted.iter().any(says_no) || clone.iter().any(says_no) {
        return Some(false);
    }
    let yes = trusted.iter().any(|p| {
        p["enableAllProjectMcpServers"] == json!(true)
            || names_of(&p["enabledMcpjsonServers"])
                .iter()
                .any(|n| n == name)
    });
    yes.then_some(true)
}

/// A plugin's MCP servers: its `.mcp.json` (servers under `mcpServers`, or
/// at the top), and `plugin.json`'s `mcpServers` (servers, a path to a file
/// of them, or a list of either).
fn plugin_server_configs(root: &Path) -> Vec<(String, Value)> {
    fn of_file(v: &Value) -> Vec<(String, Value)> {
        if v.get("mcpServers").is_some() {
            servers_in(&v["mcpServers"])
        } else {
            servers_in(v)
                .into_iter()
                .filter(|(_, c)| {
                    c.get("command").is_some() || c.get("url").is_some() || c.get("type").is_some()
                })
                .collect()
        }
    }
    let inside = |rel: &str| -> Option<PathBuf> {
        let rel = rel.trim_start_matches("./");
        (!rel.is_empty() && !rel.starts_with('/') && !rel.split('/').any(|c| c == ".."))
            .then(|| root.join(rel))
    };
    let mut out = of_file(&read_json(&root.join(".mcp.json"), 1 << 20));
    let manifest = read_json(&root.join(".claude-plugin").join("plugin.json"), 1 << 20);
    let items: Vec<&Value> = match &manifest["mcpServers"] {
        Value::Array(a) => a.iter().collect(),
        Value::Null => Vec::new(),
        v => vec![v],
    };
    for v in items {
        let found = match v {
            Value::String(rel) => inside(rel)
                .map(|p| of_file(&read_json(&p, 1 << 20)))
                .unwrap_or_default(),
            Value::Object(_) => of_file(v),
            _ => Vec::new(),
        };
        for (name, config) in found {
            if !out.iter().any(|(n, _)| n == &name) {
                out.push((name, config));
            }
        }
    }
    out
}

/// `${CLAUDE_PLUGIN_ROOT}` and `${CLAUDE_PLUGIN_DATA}` filled in, as Claude
/// Code does for a plugin's servers.
fn plugin_paths(v: &Value, root: &Path, data: &Path) -> Value {
    match v {
        Value::String(s) => Value::String(
            s.replace("${CLAUDE_PLUGIN_ROOT}", &root.to_string_lossy())
                .replace("${CLAUDE_PLUGIN_DATA}", &data.to_string_lossy()),
        ),
        Value::Array(a) => Value::Array(a.iter().map(|x| plugin_paths(x, root, data)).collect()),
        Value::Object(m) => Value::Object(
            m.iter()
                .map(|(k, x)| (k.clone(), plugin_paths(x, root, data)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// The servers of the plugins enabled in the person's own settings
/// (`enabledPlugins`), from where Claude Code installed each one
/// (`plugins/installed_plugins.json`, else the newest copy in
/// `plugins/cache`).
pub fn plugin_entries(pc: &PersonClaude, user_settings: &Value) -> Vec<Entry> {
    plugin_servers(pc, user_settings)
        .into_iter()
        .map(|(_, _, e)| e)
        .collect()
}

/// [`plugin_entries`], each with its plugin's and its own name.
fn plugin_servers(pc: &PersonClaude, user_settings: &Value) -> Vec<(String, String, Entry)> {
    let mut out: Vec<(String, String, Entry)> = Vec::new();
    let Some(enabled) = user_settings["enabledPlugins"].as_object() else {
        return out;
    };
    let plugins = pc.dir.join("plugins");
    let installed = read_json(&plugins.join("installed_plugins.json"), 4 << 20);
    for (key, on) in enabled {
        if on != &json!(true) {
            continue;
        }
        let Some((plugin, market)) = key.split_once('@') else {
            continue;
        };
        if !om::server_name_ok(plugin) || !om::server_name_ok(market) {
            continue;
        }
        let recorded = installed["plugins"][key.as_str()]
            .as_array()
            .and_then(|a| {
                a.iter()
                    .find(|i| i["scope"] == json!("user"))
                    .or_else(|| a.first())
            })
            .and_then(|i| i["installPath"].as_str())
            .map(PathBuf::from)
            .filter(|p| p.is_dir());
        let root = recorded.or_else(|| {
            let mut versions: Vec<PathBuf> =
                std::fs::read_dir(plugins.join("cache").join(market).join(plugin))
                    .ok()?
                    .flatten()
                    .map(|e| e.path())
                    .filter(|p| p.is_dir())
                    .collect();
            versions.sort();
            versions.pop()
        });
        let Some(root) = root else { continue };
        let data = plugins.join("data").join(
            key.chars()
                .map(|c| {
                    if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                        c
                    } else {
                        '-'
                    }
                })
                .collect::<String>(),
        );
        for (server, config) in plugin_server_configs(&root) {
            let name = format!("plugin_{plugin}_{server}");
            if !om::server_name_ok(&name) || out.iter().any(|(_, _, e)| e.name == name) {
                continue;
            }
            out.push((
                plugin.to_string(),
                server.clone(),
                Entry {
                    name,
                    scope: McpScope::Plugin,
                    repo: String::new(),
                    config: plugin_paths(&config, &root, &data),
                    approved: None,
                },
            ));
        }
    }
    out
}

/// Every server Claude Code would know of: user scope, the enabled
/// plugins', then each clone's local and project scope.
pub fn entries(pc: &PersonClaude, clones: &[(String, PathBuf)]) -> Vec<Entry> {
    let cj = claude_json(pc);
    let user_settings = read_json(&pc.dir.join("settings.json"), 1 << 20);
    let mut out: Vec<Entry> = servers_in(&cj["mcpServers"])
        .into_iter()
        .map(|(name, config)| Entry {
            name,
            scope: McpScope::User,
            repo: String::new(),
            config,
            approved: None,
        })
        .collect();
    out.extend(plugin_entries(pc, &user_settings));
    for (repo, dir) in clones {
        let pe = project_entry(&cj, dir);
        for (name, config) in servers_in(&pe["mcpServers"]) {
            out.push(Entry {
                name,
                scope: McpScope::Local,
                repo: repo.clone(),
                config,
                approved: None,
            });
        }
        let mcp_json = read_json(&dir.join(".mcp.json"), 1 << 20);
        // Both of these live inside the checkout, so they can only turn a
        // server off (see `approval`): `settings.json` is tracked in the
        // repository, `settings.local.json` an install step can write.
        let clone_shared = read_json(&dir.join(".claude").join("settings.json"), 1 << 20);
        let clone_local = read_json(&dir.join(".claude").join("settings.local.json"), 1 << 20);
        for (name, config) in servers_in(&mcp_json["mcpServers"]) {
            let approved = approval(&name, &[pe, &user_settings], &[&clone_shared, &clone_local]);
            out.push(Entry {
                name,
                scope: McpScope::Project,
                repo: repo.clone(),
                config,
                approved,
            });
        }
    }
    out
}

/// The servers one repository's runs would load, by name: local over
/// project over user over plugin, as Claude Code orders them.
pub fn for_repo(all: &[Entry], repo: &str) -> Vec<Entry> {
    let mut by: BTreeMap<String, Entry> = BTreeMap::new();
    let rank = |s: McpScope| match s {
        McpScope::Local => 0,
        McpScope::Project => 1,
        McpScope::User => 2,
        McpScope::Plugin => 3,
        McpScope::Account => 4,
    };
    for e in all {
        if matches!(e.scope, McpScope::Local | McpScope::Project)
            && !e.repo.eq_ignore_ascii_case(repo)
        {
            continue;
        }
        match by.get(&e.name) {
            Some(cur) if rank(cur.scope) <= rank(e.scope) => {}
            _ => {
                by.insert(e.name.clone(), e.clone());
            }
        }
    }
    by.into_values().collect()
}

pub fn transport(config: &Value) -> McpTransport {
    match config["type"].as_str() {
        Some("http") => McpTransport::Http,
        Some("sse") => McpTransport::Sse,
        Some("stdio") => McpTransport::Stdio,
        _ if config.get("url").is_some() => McpTransport::Http,
        _ => McpTransport::Stdio,
    }
}

/// A remote server with no headers or header helper of its own signs in
/// through Claude Code (OAuth), which a run's own Claude folder isn't.
pub fn signs_in(config: &Value) -> bool {
    transport(config) != McpTransport::Stdio
        && config["headers"].as_object().is_none_or(|h| h.is_empty())
        && config.get("headersHelper").is_none()
}

/// The `name = value` settings a server carries (its environment, its
/// headers, its URL), for the production check and the round's held
/// secrets. Never sent.
pub fn pairs(e: &Entry, config: &Value) -> Vec<Pair> {
    let source = format!("MCP server {}", e.name);
    let mut out = Vec::new();
    for key in ["env", "headers"] {
        if let Some(m) = config[key].as_object() {
            for (k, v) in m {
                if let Some(v) = v.as_str() {
                    out.push(Pair {
                        name: k.clone(),
                        value: v.to_string(),
                        source: source.clone(),
                    });
                }
            }
        }
    }
    if let Some(u) = config["url"].as_str() {
        out.push(Pair {
            name: "url".into(),
            value: u.to_string(),
            source: source.clone(),
        });
    }
    // A value passed as an argument (`--api-key=...`, a URL).
    for a in config["args"].as_array().into_iter().flatten() {
        if let Some(a) = a.as_str() {
            let (k, v) = a.split_once('=').unwrap_or(("argument", a));
            if v.len() >= 8 {
                out.push(Pair {
                    name: k.trim_start_matches('-').to_string(),
                    value: v.to_string(),
                    source: source.clone(),
                });
            }
        }
    }
    out
}

/// The first setting of a server that looks like production, by name.
pub fn production_name(e: &Entry, safe: &[String], repo: &str) -> Option<String> {
    let ps = pairs(e, &e.config);
    crate::prodguard::risks(&ps, repo, safe)
        .into_iter()
        .next()
        .map(|r| r.name)
}

/// `${VAR}` and `${VAR:-default}` filled in from `env`, as Claude Code
/// expands an MCP config. `Err(VAR)` names the first one missing.
pub fn expand(s: &str, env: &dyn Fn(&str) -> Option<String>) -> Result<String, String> {
    let mut out = String::new();
    let mut rest = s;
    while let Some(i) = rest.find("${") {
        out.push_str(&rest[..i]);
        let after = &rest[i + 2..];
        let Some(j) = after.find('}') else {
            out.push_str(&rest[i..]);
            return Ok(out);
        };
        let body = &after[..j];
        let (name, default) = match body.split_once(":-") {
            Some((n, d)) => (n, Some(d)),
            None => (body, None),
        };
        match env(name).filter(|v| !v.is_empty()) {
            Some(v) => out.push_str(&v),
            None => match default {
                Some(d) => out.push_str(d),
                None => return Err(name.to_string()),
            },
        }
        rest = &after[j + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

fn expand_value(v: &Value, env: &dyn Fn(&str) -> Option<String>) -> Result<Value, String> {
    Ok(match v {
        Value::String(s) => Value::String(expand(s, env)?),
        Value::Array(a) => Value::Array(
            a.iter()
                .map(|x| expand_value(x, env))
                .collect::<Result<_, _>>()?,
        ),
        Value::Object(m) => {
            let mut o = serde_json::Map::new();
            for (k, x) in m {
                o.insert(k.clone(), expand_value(x, env)?);
            }
            Value::Object(o)
        }
        other => other.clone(),
    })
}

/// A bare program name on `path` (the person's PATH).
fn on_path(prog: &str, path: &str) -> Option<PathBuf> {
    if prog.contains('/') {
        return None;
    }
    std::env::split_paths(path)
        .map(|d| d.join(prog))
        .find(|p| p.is_file())
}

/// The entry as the run's MCP file holds it: only the keys Claude Code
/// reads for its transport, values filled in, the command on the person's
/// PATH.
pub fn run_entry(config: &Value, env: &dyn Fn(&str) -> Option<String>) -> Result<Value, String> {
    let t = transport(config);
    let keys: &[&str] = match t {
        McpTransport::Stdio => &["command", "args", "env"],
        _ => &["url", "headers"],
    };
    let mut e = serde_json::Map::new();
    e.insert(
        "type".into(),
        json!(match t {
            McpTransport::Stdio => "stdio",
            McpTransport::Http => "http",
            McpTransport::Sse => "sse",
        }),
    );
    for k in keys {
        if let Some(v) = config.get(*k) {
            e.insert((*k).into(), expand_value(v, env)?);
        }
    }
    if t == McpTransport::Stdio {
        let cmd = e
            .get("command")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        if cmd.is_empty() {
            return Err(String::new());
        }
        if let Some(p) = env("PATH").and_then(|path| on_path(&cmd, &path)) {
            e.insert("command".into(), json!(p.to_string_lossy()));
        }
    }
    Ok(Value::Object(e))
}

/// A stdio server's tools, from `tools/list` within `wait`, with their
/// annotations. The server is stopped at once after. `None` when it didn't
/// answer. Its environment is the person's own entry, on this machine.
pub fn list_tools(config: &Value, wait: Duration) -> Option<Vec<McpTool>> {
    if transport(config) != McpTransport::Stdio {
        return None;
    }
    let env = |k: &str| std::env::var(k).ok();
    let entry = run_entry(config, &env).ok()?;
    let cmd = entry["command"].as_str()?;
    let args: Vec<String> = entry["args"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|x| x.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();
    let mut c = Command::new(cmd);
    c.args(&args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .process_group(0);
    if let Some(env) = entry["env"].as_object() {
        for (k, v) in env {
            if let Some(v) = v.as_str() {
                c.env(k, v);
            }
        }
    }
    let mut child = c.spawn().ok()?;
    let mut stdin = child.stdin.take()?;
    let out = child.stdout.take()?;
    let (tx, rx) = mpsc::channel::<String>();
    std::thread::spawn(move || {
        for line in BufReader::new(out).lines() {
            let Ok(l) = line else { break };
            if tx.send(l).is_err() {
                break;
            }
        }
    });
    let until = Instant::now() + wait;
    let ask = |stdin: &mut std::process::ChildStdin, v: Value| writeln!(stdin, "{v}").is_ok();
    let wait_for = |id: i64| -> Option<Value> {
        while Instant::now() < until {
            let left = until.saturating_duration_since(Instant::now());
            let line = rx.recv_timeout(left).ok()?;
            if let Ok(v) = serde_json::from_str::<Value>(&line) {
                if v["id"] == json!(id) {
                    return Some(v);
                }
            }
        }
        None
    };
    let mut tools = None;
    if ask(
        &mut stdin,
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"coderhelm-runner","version":home::VERSION}}}),
    ) && wait_for(1).is_some()
        && ask(
            &mut stdin,
            json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
        )
        && ask(
            &mut stdin,
            json!({"jsonrpc":"2.0","id":2,"method":"tools/list"}),
        )
    {
        if let Some(a) = wait_for(2) {
            tools = Some(tools_of(&a));
        }
    }
    drop(stdin);
    // The whole group: a launcher (`npx`, `uvx`) and the server it started.
    unsafe {
        libc::kill(-(child.id() as i32), libc::SIGKILL);
    }
    let _ = child.kill();
    let _ = child.wait();
    tools
}

/// The tools in a `tools/list` answer: read only only when the author
/// marked it (`readOnlyHint: true`), destructive only when said outright.
pub fn tools_of(answer: &Value) -> Vec<McpTool> {
    answer["result"]["tools"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|t| {
                    let name = t["name"].as_str()?;
                    om::server_name_ok(name).then(|| McpTool {
                        name: name.to_string(),
                        read_only: t["annotations"]["readOnlyHint"] == json!(true),
                        destructive: t["annotations"]["destructiveHint"] == json!(true),
                    })
                })
                .take(om::TOOLS_MAX)
                .collect()
        })
        .unwrap_or_default()
}

/// A short hash of what starts a server: a changed config is listed again.
fn config_hash(config: &Value) -> String {
    let mut h = Sha256::new();
    h.update(config.to_string().as_bytes());
    hex::encode(h.finalize())[..16].to_string()
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
struct Listed {
    hash: String,
    at: u64,
    tools: Option<Vec<McpTool>>,
}

fn cache_path() -> PathBuf {
    home::state_dir().join("mcp-tools.json")
}

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn cache_key(e: &Entry) -> String {
    format!("{}:{}:{}", e.scope.word(), e.repo, e.name)
}

/// A server's tools: from the cache when it is younger than `max_age` and
/// the config is the same, else asked now (and kept).
pub fn tools_for(
    e: &Entry,
    max_age: u64,
    lister: &dyn Fn(&Value) -> Option<Vec<McpTool>>,
) -> Option<Vec<McpTool>> {
    if transport(&e.config) != McpTransport::Stdio {
        return None;
    }
    let path = cache_path();
    let mut cache: BTreeMap<String, Listed> = std::fs::read(&path)
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default();
    let key = cache_key(e);
    let hash = config_hash(&e.config);
    if let Some(l) = cache.get(&key) {
        if l.hash == hash && now_secs().saturating_sub(l.at) < max_age {
            return l.tools.clone();
        }
    }
    let tools = lister(&e.config);
    cache.insert(
        key,
        Listed {
            hash,
            at: now_secs(),
            tools: tools.clone(),
        },
    );
    if let Ok(b) = serde_json::to_vec(&cache) {
        let _ = home::write_private(&path, &b);
    }
    tools
}

// ── A yes is for one config ─────────────────────────────────────────────
//
// A repository can change its `.mcp.json` after a person said yes to one of
// its servers, so a yes covers one config only. The background listing
// records what each repository server looks like while it is not approved;
// once it is on, runs start it only while it still looks like that. On with
// nothing recorded (an update, a new machine, a lost file) means it isn't
// started until the person approves it again. Only the listing writes the
// record, and only once the server said what the person chose
// ([`record_unapproved`]); a run only reads it.

fn bound_path() -> PathBuf {
    home::state_dir().join("mcp-bound.json")
}

fn bound_key(repo: &str, name: &str) -> String {
    format!("{}\n{name}", repo.to_lowercase())
}

/// Fingerprints by repository and server, one for each clone. A file that
/// doesn't read means nothing is approved.
type Bound = BTreeMap<String, BTreeSet<String>>;

fn load_bound() -> Bound {
    std::fs::read(bound_path())
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default()
}

/// The person's yes stands: approved in Claude Code or turned on in
/// CoderHelm, and not turned off in CoderHelm.
fn said_yes(e: &Entry, choices: &[McpChoice]) -> bool {
    may_start(e, choices) && !choices.iter().any(|c| c.server == e.name && !c.on)
}

/// Records every repository server that is not approved now. `choices` must
/// be what the server last answered, never an empty start value: a server
/// that is on would look unapproved.
pub fn record_unapproved(
    pc: &PersonClaude,
    clones: &[(String, PathBuf)],
    choices: &[McpChoice],
) -> std::io::Result<()> {
    let mut seen = Bound::new();
    for (repo, dir) in clones {
        for e in entries(pc, &[(repo.clone(), dir.clone())]) {
            if e.scope == McpScope::Project && !said_yes(&e, choices) {
                seen.entry(bound_key(repo, &e.name))
                    .or_default()
                    .insert(fingerprint(&e.config, dir, &roots_of(clones, repo)));
            }
        }
    }
    let mut all = load_bound();
    all.extend(seen);
    let bytes = serde_json::to_vec(&all).map_err(std::io::Error::other)?;
    home::write_private(&bound_path(), &bytes)
}

fn roots_of(clones: &[(String, PathBuf)], repo: &str) -> Vec<PathBuf> {
    clones
        .iter()
        .filter(|(r, _)| r.eq_ignore_ascii_case(repo))
        .map(|(_, d)| d.clone())
        .collect()
}

/// `p` with `.` and `..` worked out from its text alone.
fn plain_path(p: &Path) -> PathBuf {
    use std::path::Component;
    let mut out = PathBuf::new();
    for c in p.components() {
        match c {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            c => out.push(c),
        }
    }
    out
}

/// What a server would start: its whole config, and the contents of each
/// repository file its command, arguments or environment name (`x.js`,
/// `./x.js`, `--config=x.js`, `sh -c "node x.js"`), as found from `tree`,
/// the folder it starts in. A link counts as the file it leads to, wherever
/// that is. Files those files load in turn are not covered.
fn fingerprint(config: &Value, tree: &Path, roots: &[PathBuf]) -> String {
    let mut h = Sha256::new();
    let mut add = |b: &[u8]| {
        h.update((b.len() as u64).to_le_bytes());
        h.update(b);
    };
    add(config.to_string().as_bytes());
    let mut roots: Vec<PathBuf> = roots.to_vec();
    roots.push(tree.to_path_buf());
    let real: Vec<PathBuf> = roots
        .iter()
        .filter_map(|r| std::fs::canonicalize(r).ok())
        .collect();
    let args = config["args"].as_array().into_iter().flatten();
    let env = config["env"]
        .as_object()
        .into_iter()
        .flat_map(|m| m.values());
    for word in std::iter::once(&config["command"])
        .chain(args)
        .chain(env)
        .filter_map(Value::as_str)
    {
        // The whole word, what follows its first `=`, and each piece of a
        // command line or a list.
        let after = word.split_once('=').map(|(_, v)| v);
        let pieces = word.split(|c: char| c.is_whitespace() || "=:,;|&<>()'\"`".contains(c));
        let names: BTreeSet<&str> = std::iter::once(word).chain(after).chain(pieces).collect();
        for name in names.into_iter().filter(|n| !n.is_empty()) {
            let path = tree.join(name);
            let leads_to = std::fs::canonicalize(&path).ok();
            let ours = roots.iter().any(|r| plain_path(&path).starts_with(r))
                || leads_to
                    .as_ref()
                    .is_some_and(|p| real.iter().any(|r| p.starts_with(r)));
            if !ours {
                continue;
            }
            // Read through the path found, and only an ordinary file.
            let bytes = leads_to
                .filter(|p| p.is_file())
                .and_then(|p| std::fs::read(p).ok());
            add(name.as_bytes());
            add(if bytes.is_some() { b"file" } else { b"none" });
            add(&bytes.unwrap_or_default());
        }
    }
    hex::encode(h.finalize())
}

/// Whether the runner may start a server to ask for its tools: a project
/// server (the repository's `.mcp.json`, which anyone with write access can
/// change) only once the person approved it in Claude Code or turned it on
/// in CoderHelm. A run also checks the config against its yes
/// ([`record_unapproved`]).
pub fn may_start(e: &Entry, choices: &[McpChoice]) -> bool {
    e.scope != McpScope::Project
        || e.approved == Some(true)
        || choices.iter().any(|c| c.server == e.name && c.on)
}

/// One server as reported, with its default.
/// `repo` is the repository a production setting may be marked safe for
/// (`coderhelm safe`).
pub fn server_of(e: &Entry, tools: Option<Vec<McpTool>>, safe: &[String], repo: &str) -> OwnServer {
    let prod = production_name(e, safe, repo);
    let remote = transport(&e.config) != McpTransport::Stdio;
    let (default_on, why) = om::classify(&Facts {
        name: &e.name,
        scope: Some(e.scope),
        remote,
        signs_in: signs_in(&e.config),
        tools: tools.as_deref(),
        approved: e.approved,
        production: prod.as_deref(),
        connected: None,
    });
    OwnServer {
        name: e.name.clone(),
        scope: e.scope,
        repo: e.repo.clone(),
        transport: transport(&e.config),
        listed: tools.is_some(),
        tools: tools.unwrap_or_default(),
        default_on,
        why,
        label: String::new(),
    }
}

// ── claude.ai connectors ────────────────────────────────────────────

/// How long `claude mcp list` has: it checks every connector it lists.
pub const CONNECTOR_WAIT: Duration = Duration::from_secs(60);

/// One connector on the Claude account the runs sign in with, as `claude
/// mcp list` shows it: its name on claude.ai and whether it is connected.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Connector {
    pub label: String,
    pub connected: bool,
}

/// The connectors in `claude mcp list`'s output: lines such as
/// `claude.ai Notion: https://… - ✔ Connected` or
/// `claude.ai Gmail: https://… - ! Needs authentication`. Every other line
/// (the person's own servers, the "Checking" line) is left out.
pub fn parse_connectors(text: &str) -> Vec<Connector> {
    let mut out: Vec<Connector> = Vec::new();
    for line in text.lines() {
        let Some(rest) = line.trim().strip_prefix("claude.ai ") else {
            continue;
        };
        let (head, status) = rest.rsplit_once(" - ").unwrap_or((rest, ""));
        let label = head
            .rsplit_once(": ")
            .map(|(n, _)| n)
            .unwrap_or(head)
            .trim()
            .to_string();
        if label.is_empty() || label.chars().count() > 64 || out.iter().any(|c| c.label == label) {
            continue;
        }
        let st = status.to_ascii_lowercase();
        let connected = st.contains("connected")
            && !st.contains("not connected")
            && !st.contains("disconnected")
            && !st.contains("fail");
        out.push(Connector { label, connected });
        if out.len() >= om::SERVERS_MAX {
            break;
        }
    }
    out
}

/// `claude mcp list` in the runs' own Claude folder, from an empty folder
/// of the runner's (nothing of the person's is configured there, and Claude
/// Code starts no local server in a folder it doesn't trust), or `None`
/// when it gave no answer.
pub fn list_connectors(wait: Duration) -> Option<Vec<Connector>> {
    let bin = crate::claude::bin()?;
    let dir = home::state_dir().join("mcp-list");
    std::fs::create_dir_all(&dir).ok()?;
    let mut c = Command::new(bin);
    c.args(["mcp", "list"])
        .current_dir(&dir)
        .env_clear()
        .envs(crate::profile::claude_env(&home::Config::load()));
    let a = crate::unknown::probe(c, wait).ok()?;
    (a.code == Some(0)).then(|| parse_connectors(&a.stdout))
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
struct ConnectorCache {
    at: u64,
    list: Vec<Connector>,
    /// The last listing answered.
    #[serde(default)]
    ok: bool,
}

fn connector_cache_path() -> PathBuf {
    home::state_dir().join("mcp-connectors.json")
}

/// The connectors, from the cache when it is younger than `max_age`, else
/// listed now (and kept). `None` when they were never listed: a listing
/// that fails keeps the last good one.
pub fn connectors(
    max_age: u64,
    lister: &dyn Fn() -> Option<Vec<Connector>>,
) -> Option<Vec<Connector>> {
    let path = connector_cache_path();
    let cache: Option<ConnectorCache> = std::fs::read(&path)
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok());
    if let Some(c) = &cache {
        if now_secs().saturating_sub(c.at) < max_age {
            return c.ok.then(|| c.list.clone());
        }
    }
    let (list, ok) = match lister() {
        Some(l) => (l, true),
        None => match &cache {
            Some(c) => (c.list.clone(), c.ok),
            None => (Vec::new(), false),
        },
    };
    let keep = ConnectorCache {
        at: now_secs(),
        list: list.clone(),
        ok,
    };
    if let Ok(b) = serde_json::to_vec(&keep) {
        let _ = home::write_private(&path, &b);
    }
    ok.then_some(list)
}

/// One connector as reported, with its default.
pub fn connector_server(c: &Connector) -> OwnServer {
    let name = om::connector_name(&c.label);
    let (default_on, why) = om::classify(&Facts {
        name: &name,
        scope: Some(McpScope::Account),
        remote: true,
        connected: Some(c.connected),
        ..Default::default()
    });
    OwnServer {
        name,
        scope: McpScope::Account,
        repo: String::new(),
        transport: McpTransport::Http,
        tools: Vec::new(),
        listed: false,
        default_on,
        why,
        label: c.label.clone(),
    }
}

/// What the runs' own Claude folder would load besides the run's files:
/// its user and local servers, and its enabled plugins' servers (as Claude
/// Code names them, `plugin:<plugin>:<server>`). Normally none: the folder
/// is CoderHelm's. Denied by name in a round without
/// `--strict-mcp-config`.
pub fn strays(runs: &PersonClaude) -> Vec<String> {
    let cj = claude_json(runs);
    let mut out: Vec<String> = servers_in(&cj["mcpServers"])
        .into_iter()
        .map(|(n, _)| n)
        .collect();
    for (_, p) in cj["projects"].as_object().into_iter().flatten() {
        out.extend(servers_in(&p["mcpServers"]).into_iter().map(|(n, _)| n));
    }
    let settings = read_json(&runs.dir.join("settings.json"), 1 << 20);
    out.extend(
        plugin_servers(runs, &settings)
            .into_iter()
            .map(|(plugin, server, _)| format!("plugin:{plugin}:{server}")),
    );
    out.sort();
    out.dedup();
    out.truncate(200);
    out
}

/// The person's clones the runner knows, by repository: linked ones, the
/// ones it found, and the ones chosen on Your machine.
pub fn known_clones(
    chosen: &BTreeMap<String, runner_api::project::RepoProject>,
) -> Vec<(String, PathBuf)> {
    let mut out: Vec<(String, PathBuf)> = Vec::new();
    let mut add = |repo: &str, p: PathBuf| {
        if !out
            .iter()
            .any(|(r, d)| r.eq_ignore_ascii_case(repo) && d == &p)
        {
            out.push((repo.to_string(), p));
        }
    };
    for (repo, p) in chosen {
        if !p.clone.is_empty() {
            add(repo, crate::project::unlabel(&p.clone));
        }
    }
    // Links keep the folder as it is shown (`~/code/checkout`).
    for (repo, dir) in crate::project::Links::load().links {
        add(&repo, crate::project::unlabel(&dir));
    }
    for r in crate::project::LocalState::load().found.repos {
        for c in r.clones.iter().filter(|c| !c.gone).take(2) {
            add(&r.repo, crate::project::unlabel(&c.path));
        }
    }
    out
}

/// What this machine has, for Your machine: every server, with its
/// default. Listings are cached for hours, so a check-in starts no server
/// it already asked.
pub fn inventory(
    clones: &[(String, PathBuf)],
    safe: &[String],
    policy: &OwnMcpPolicy,
) -> OwnMcpInventory {
    let account = connectors(CACHE_SECS, &|| list_connectors(CONNECTOR_WAIT)).unwrap_or_default();
    inventory_at(
        &PersonClaude::current(),
        clones,
        safe,
        policy,
        &account,
        &|c| list_tools(c, LIST_WAIT),
    )
}

/// Every server, in the order a list groups them: the Claude account's
/// connectors, the ones on this machine (user, local, plugin), then the
/// repositories' own.
pub fn inventory_at(
    pc: &PersonClaude,
    clones: &[(String, PathBuf)],
    safe: &[String],
    policy: &OwnMcpPolicy,
    account: &[Connector],
    lister: &dyn Fn(&Value) -> Option<Vec<McpTool>>,
) -> OwnMcpInventory {
    let mut inv = OwnMcpInventory::default();
    inv.servers.extend(account.iter().map(connector_server));
    let mut found = entries(pc, clones);
    found.sort_by_key(|e| e.scope == McpScope::Project);
    for e in found.into_iter().take(om::SERVERS_MAX) {
        // Listing never starts a repository's own program (a `.mcp.json`
        // server): only a run does, and only one the person approved. A
        // server the team keeps out is never started either. So this reads
        // tools from the person's own servers (user, local, plugin) alone.
        let tools = if e.scope != McpScope::Project
            && policy.refuses(&e.name).is_none()
            && may_start(&e, &[])
        {
            tools_for(&e, CACHE_SECS, lister)
        } else {
            None
        };
        inv.servers.push(server_of(&e, tools, safe, &e.repo));
    }
    inv.fit()
}

/// What one round gets of the person's MCP servers.
#[derive(Debug, Clone, Default)]
pub struct ForRun {
    /// The run's second MCP file, when any server is on.
    pub file: Option<PathBuf>,
    /// Allow rules: read-only tools and the person's Always.
    pub allow: Vec<String>,
    /// Every setting value of the servers on, for the round's held secrets
    /// and the production check.
    pub pairs: Vec<Pair>,
    /// The servers on, for the round's `setup_used`.
    pub used: Vec<UsedMcp>,
    pub dropped: Vec<Dropped>,
    /// The servers on, as decided.
    pub servers: Vec<OwnServer>,
    /// A connector of the person's Claude account is on: the round goes
    /// without `--strict-mcp-config`.
    pub connectors: bool,
    /// Server names the round's settings deny (`deniedMcpServers`) when
    /// it goes without `--strict-mcp-config`: the connectors that are off
    /// (`claude.ai Gmail`) and what else the runs' own folder would load.
    pub deny: Vec<String>,
    /// Every server the `.mcp.json` in the run's copy names. With a
    /// connector on, the round's settings turn them off there too: one the
    /// person said yes to comes from `file`, never from the repository.
    pub repo_names: Vec<String>,
    /// The repository's servers in `file`, looked at again at each start.
    checked: Vec<Checked>,
}

/// A repository server a round has, as it looked when it was let in.
#[derive(Debug, Clone)]
struct Checked {
    name: String,
    config: Value,
    roots: Vec<PathBuf>,
    print: String,
}

impl ForRun {
    /// [`ForRun::args`] for a start in `tree` now: the round's setup or an
    /// earlier try may have changed a file a repository server runs, and
    /// such a server is taken out. The names taken out come second.
    pub fn args_now(&self, tree: &Path) -> (Vec<String>, Vec<String>) {
        let out: Vec<String> = self
            .checked
            .iter()
            .filter(|c| fingerprint(&c.config, tree, &c.roots) != c.print)
            .map(|c| c.name.clone())
            .collect();
        let (Some(file), false) = (&self.file, out.is_empty()) else {
            return (self.args(), out);
        };
        let mut v = read_json(file, 8 << 20);
        let Some(servers) = v["mcpServers"].as_object_mut() else {
            return (Vec::new(), out);
        };
        servers.retain(|name, _| !out.contains(name));
        // Without the smaller file, none of them go in.
        match home::write_private(file, v.to_string().as_bytes()) {
            Ok(()) => (self.args(), out),
            Err(_) => (Vec::new(), out),
        }
    }

    pub fn args(&self) -> Vec<String> {
        match &self.file {
            Some(f) => vec!["--mcp-config".into(), f.to_string_lossy().into()],
            None => Vec::new(),
        }
    }

    /// The round's `claude` arguments: without `--strict-mcp-config` when a
    /// connector is on (that flag keeps every connector out), as they are
    /// otherwise.
    pub fn claude_args(&self, args: Vec<String>) -> Vec<String> {
        if !self.connectors {
            return args;
        }
        args.into_iter()
            .filter(|a| a != "--strict-mcp-config")
            .collect()
    }

    pub fn apply(&self, settings: &mut Value) {
        if let Some(a) = settings["permissions"]["allow"].as_array_mut() {
            for r in &self.allow {
                if !a.contains(&json!(r)) {
                    a.push(json!(r));
                }
            }
        }
        if self.connectors {
            settings["enableAllProjectMcpServers"] = json!(false);
            settings["disabledMcpjsonServers"] = json!(self.repo_names);
        }
        if self.connectors && !self.deny.is_empty() {
            settings["deniedMcpServers"] = Value::Array(
                self.deny
                    .iter()
                    .map(|n| json!({ "serverName": n }))
                    .collect(),
            );
        }
    }
}

/// Everything [`for_run`] needs.
pub struct RunInput<'a> {
    pub run_dir: &'a Path,
    pub repo: &'a str,
    /// The repository's clones on this machine (the person's own first).
    pub clones: Vec<(String, PathBuf)>,
    /// The round's own copy of the repository, where its servers start.
    pub tree: &'a Path,
    pub choices: &'a [McpChoice],
    pub always: &'a [AllowedTool],
    pub policy: &'a OwnMcpPolicy,
    pub safe: &'a [String],
    /// The person's environment, for `${VAR}` and PATH.
    pub env: &'a dyn Fn(&str) -> Option<String>,
    /// The Claude account's connectors (`None`: they couldn't be listed,
    /// and the round goes without them).
    pub connectors: Option<&'a [Connector]>,
    /// The runs' own Claude folder, for [`strays`].
    pub runs_claude: Option<&'a PersonClaude>,
    /// The round's copy, when it starts from work that isn't on the default
    /// branch: servers start in a folder of their own ([`start_apart`]).
    pub apart: Option<&'a Path>,
}

/// `entry` started in `dir`, which is empty, not in the round's copy
/// `tree`: `npx` and the like look for programs and settings in the folder
/// they start in. `None` when the server is made of the copy's files.
fn start_apart(entry: &Value, tree: &Path, dir: &Path) -> Option<Value> {
    let Some(command) = entry["command"].as_str() else {
        return Some(entry.clone());
    };
    let args: Vec<&str> = entry["args"]
        .as_array()
        .map(|a| a.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    let split = |c: char| c.is_whitespace() || "=,:;'\"()".contains(c);
    let of_tree = |w: &str| {
        let p = Path::new(w);
        !w.is_empty()
            && (w.starts_with("./")
                || w.starts_with("../")
                || w == "."
                || p.starts_with(tree)
                || p.is_relative() && tree.join(p).exists())
    };
    let relative = command.contains('/') && Path::new(command).is_relative();
    let mut words = args.iter().flat_map(|a| a.split(split).chain([*a]));
    if relative || of_tree(command) || words.any(of_tree) {
        return None;
    }
    let mut all = vec![
        "-c".to_string(),
        "cd \"$0\" && exec \"$@\"".into(),
        dir.to_string_lossy().into(),
        command.into(),
    ];
    all.extend(args.iter().map(|a| a.to_string()));
    let mut e = entry.clone();
    e["command"] = json!("/bin/sh");
    e["args"] = json!(all);
    Some(e)
}

/// The servers on for one round, written to `run_dir/mcp-mine.json`.
pub fn for_run(input: &RunInput) -> ForRun {
    for_run_at(&PersonClaude::current(), input, &|c| {
        list_tools(c, LIST_WAIT)
    })
}

/// The connectors a round starting now sees: a listing at most
/// [`RUN_CACHE_SECS`] old, so one turned off or added since is known.
pub fn connectors_for_run() -> Option<Vec<Connector>> {
    connectors(RUN_CACHE_SECS, &|| list_connectors(CONNECTOR_WAIT))
}

pub fn for_run_at(
    pc: &PersonClaude,
    input: &RunInput,
    lister: &dyn Fn(&Value) -> Option<Vec<McpTool>>,
) -> ForRun {
    let mut r = ForRun::default();
    if !input.policy.on {
        return r;
    }
    // The Claude account's connectors: on ones are used, off ones denied.
    let mut deny_connectors: Vec<String> = Vec::new();
    match input.connectors {
        Some(list) => {
            for c in list {
                let s = connector_server(c);
                let (on, why) = match input.policy.refuses(&s.name) {
                    Some(why) => (false, why),
                    None => om::decide(&s, input.choices, input.policy),
                };
                if !on {
                    if input.choices.iter().any(|ch| ch.server == s.name && !ch.on) {
                        r.dropped.push(Dropped {
                            item: s.label.clone(),
                            why,
                        });
                    }
                    deny_connectors.push(format!("claude.ai {}", c.label));
                    continue;
                }
                r.connectors = true;
                r.used.push(UsedMcp {
                    server: s.name.clone(),
                    tools: Vec::new(),
                });
                r.servers.push(s);
            }
        }
        None => r.dropped.push(Dropped {
            item: "Your Claude account's connectors".into(),
            why: "they couldn't be listed on this machine; the run went on without them".into(),
        }),
    }
    r.repo_names = read_json(&input.tree.join(".mcp.json"), 8 << 20)["mcpServers"]
        .as_object()
        .map(|m| m.keys().cloned().collect())
        .unwrap_or_default();
    let all = entries(pc, &input.clones);
    let mut servers = serde_json::Map::new();
    let bound = load_bound();
    for e in for_repo(&all, input.repo).into_iter().take(om::SERVERS_MAX) {
        if let Some(why) = input.policy.refuses(&e.name) {
            r.dropped.push(Dropped {
                item: e.name.clone(),
                why,
            });
            continue;
        }
        let project = e.scope == McpScope::Project;
        let yes = said_yes(&e, input.choices);
        // Looked at before anything of the server's runs.
        let print = if project && yes {
            let print = fingerprint(&e.config, input.tree, &roots_of(&input.clones, input.repo));
            let why = match bound.get(&bound_key(input.repo, &e.name)) {
                Some(known) if known.contains(&print) => None,
                Some(_) => Some(om::CONFIG_CHANGED_WHY),
                None => Some(om::APPROVE_AGAIN_WHY),
            };
            if let Some(why) = why {
                r.dropped.push(Dropped {
                    item: e.name.clone(),
                    why: why.into(),
                });
                continue;
            }
            Some(print)
        } else {
            None
        };
        let tools = if !project || yes {
            tools_for(&e, RUN_CACHE_SECS, lister)
        } else {
            None
        };
        let mut s = server_of(&e, tools, input.safe, input.repo);
        s.repo = if e.repo.is_empty() {
            input.repo.to_string()
        } else {
            e.repo.clone()
        };
        let (on, why) = om::decide(&s, input.choices, input.policy);
        if !on {
            // Off by its default is not news; off by the person's choice is.
            if input.choices.iter().any(|c| c.server == s.name) {
                r.dropped.push(Dropped {
                    item: s.name.clone(),
                    why: why.clone(),
                });
            }
            continue;
        }
        // A remote server that signs in through Claude Code goes in when
        // the person turned it on: it works once they signed it in for runs
        // (`claude mcp` in the runs' own Claude folder), and the run page
        // says "needed a sign in" when they haven't (`setup::Usage`).
        let entry = match run_entry(&e.config, input.env) {
            Ok(v) => v,
            Err(var) if var.is_empty() => {
                r.dropped.push(Dropped {
                    item: s.name.clone(),
                    why: "it has no command".into(),
                });
                continue;
            }
            Err(var) => {
                r.dropped.push(Dropped {
                    item: s.name.clone(),
                    why: format!("it needs {var}, which isn't set for runs"),
                });
                continue;
            }
        };
        let alone = input.run_dir.join("servers");
        let entry = match input.apart {
            Some(tree) => start_apart(&entry, tree, &alone),
            None => Some(entry),
        };
        let Some(entry) = entry else {
            r.dropped.push(Dropped {
                item: s.name.clone(),
                why: "it runs from this repository's files, and this round starts from work that isn't merged".into(),
            });
            continue;
        };
        if servers.len() >= runner_api::setup::PICKS_MAX {
            r.dropped.push(Dropped {
                item: s.name.clone(),
                why: "a run takes at most 20 of your MCP servers".into(),
            });
            continue;
        }
        r.pairs.extend(pairs(&e, &entry));
        if let Some(print) = print {
            r.checked.push(Checked {
                name: s.name.clone(),
                config: e.config.clone(),
                roots: roots_of(&input.clones, input.repo),
                print,
            });
        }
        servers.insert(s.name.clone(), entry);
        r.used.push(UsedMcp {
            server: s.name.clone(),
            tools: Vec::new(),
        });
        r.servers.push(s);
    }
    if !servers.is_empty() {
        let _ = home::private_dir(&input.run_dir.join("servers"));
        let file = input.run_dir.join("mcp-mine.json");
        if home::write_private(
            &file,
            json!({ "mcpServers": servers }).to_string().as_bytes(),
        )
        .is_ok()
        {
            r.file = Some(file);
        } else {
            let (account, mine): (Vec<OwnServer>, Vec<OwnServer>) = r
                .servers
                .drain(..)
                .partition(|s| s.scope == McpScope::Account);
            for s in mine {
                r.dropped.push(Dropped {
                    item: s.name,
                    why: "it couldn't be written for the run".into(),
                });
            }
            r.servers = account;
            let keep: Vec<String> = r.servers.iter().map(|s| s.name.clone()).collect();
            r.used.retain(|u| keep.contains(&u.server));
            r.pairs.clear();
        }
    }
    if r.connectors {
        r.deny = deny_connectors;
        if let Some(runs) = input.runs_claude {
            let in_file: Vec<&String> = servers.keys().collect();
            for n in strays(runs) {
                if !in_file.contains(&&n) && n != "coderhelm" && !r.deny.contains(&n) {
                    r.deny.push(n);
                }
            }
        }
    }
    r.allow = om::tool_rules(&r.servers, input.always, input.repo);
    r
}

// ── `coderhelm settings mcp` ─────────────────────────────────────────

/// The person's servers on this machine as one table: name, on or off,
/// where it is, and why.
pub fn table(inv: &OwnMcpInventory, choices: &[McpChoice], policy: &OwnMcpPolicy) -> String {
    if inv.servers.is_empty() {
        return "No MCP servers on this machine and no connectors in your Claude account (claude mcp list shows the same).\n".into();
    }
    let w = inv
        .servers
        .iter()
        .map(|s| s.name.len())
        .max()
        .unwrap_or(4)
        .max(4);
    let mut out = String::new();
    let mut seen: Vec<&str> = Vec::new();
    for (i, group) in [
        McpScope::Account.group("machine"),
        McpScope::User.group("machine"),
        McpScope::Project.group("machine"),
    ]
    .iter()
    .enumerate()
    {
        let rows: Vec<&OwnServer> = inv
            .servers
            .iter()
            .filter(|s| &s.scope.group("machine") == group)
            .collect();
        if i > 0 {
            out.push('\n');
        }
        out.push_str(&format!("{group}\n"));
        if rows.is_empty() {
            out.push_str("  none\n");
            continue;
        }
        for s in rows {
            if seen.contains(&s.name.as_str()) {
                continue;
            }
            seen.push(&s.name);
            let (on, why) = om::decide(s, choices, policy);
            let place = if s.scope == McpScope::Account {
                s.label.clone()
            } else {
                s.where_word()
            };
            out.push_str(&format!(
                "  {:<w$}  {:<3}  {}, {}\n",
                s.name,
                if on { "on" } else { "off" },
                place,
                why,
            ));
        }
    }
    out
}

/// `coderhelm settings mcp [list | on <name> | off <name> | reset <name>]`.
pub fn settings_cmd(args: &[String]) -> i32 {
    use crate::repos_cli::{connected, print_json, said};
    let json_out = args.iter().any(|a| a == "--json");
    let w: Vec<&String> = args.iter().filter(|a| !a.starts_with("--")).collect();
    let (cfg, api) = match connected() {
        Ok(x) => x,
        Err(c) => return c,
    };
    let mut patch = runner_api::choices::ChoicesPatch::default();
    let verb = w.first().map(|s| s.as_str()).unwrap_or("list");
    match verb {
        "list" | "show" => {}
        "on" | "off" | "reset" | "default" => {
            let Some(name) = w.get(1) else {
                eprintln!("coderhelm settings mcp {verb} <server>, for example: coderhelm settings mcp {verb} aws-readonly");
                return 2;
            };
            if !om::server_name_ok(name) {
                eprintln!("{name} isn't an MCP server name: letters, digits, - and _.");
                return 2;
            }
            if matches!(verb, "on" | "off") {
                patch.mcp.push(McpChoice {
                    server: name.to_string(),
                    on: verb == "on",
                });
            } else {
                patch.mcp_reset.push(name.to_string());
            }
        }
        other => {
            eprintln!("coderhelm settings mcp: no command {other}. Try: coderhelm settings mcp, coderhelm settings mcp off orders-db");
            return 2;
        }
    }
    let rs = match api.settings(&cfg.device_id, &patch) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("{}", said(&e, "coderhelm settings mcp"));
            return 1;
        }
    };
    let clones = known_clones(&BTreeMap::new());
    let inv = inventory(&clones, &cfg.safe_env, &rs.own_mcp);
    if json_out {
        let rows: Vec<Value> = inv
            .servers
            .iter()
            .map(|s| {
                let (on, why) = om::decide(s, &rs.mcp, &rs.own_mcp);
                json!({"server": s.name, "label": s.shown(), "group": s.scope.group("machine"), "scope": s.scope, "repo": s.repo, "transport": s.transport, "on": on, "why": why, "default_on": s.default_on, "tools": s.tools})
            })
            .collect();
        print_json(&json!({ "servers": rows }));
        return 0;
    }
    if let Some(c) = patch.mcp.first() {
        println!(
            "{}: {}. Saved; Your machine in CoderHelm shows the same.",
            c.server,
            if c.on { "on" } else { "off" }
        );
        if c.on {
            if let Some(why) = rs.own_mcp.refuses(&c.server) {
                println!("It stays off in runs: {why}.");
            }
        }
        return 0;
    }
    if let Some(n) = patch.mcp_reset.first() {
        println!("{n}: back to its default. Saved.");
        return 0;
    }
    println!("Your MCP servers in runs on this machine:\n");
    print!("{}", table(&inv, &rs.mcp, &rs.own_mcp));
    println!(
        "\nTools marked read only run; every other tool asks you first (Allow once, Always, Deny).\nA connector's tools always ask first: CoderHelm can't see which only read."
    );
    println!("Change one: coderhelm settings mcp off <server>, coderhelm settings mcp on <server>");
    0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn apart_from_the_copy_a_server_starts_in_a_folder_of_its_own() {
        let h = home::testenv::home("mcp-apart");
        let (tree, dir) = (h.dir.join("tree"), h.dir.join("alone"));
        std::fs::create_dir_all(tree.join("tools")).unwrap();
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(tree.join("tools/server.js"), "").unwrap();
        let entry = |command: &str, args: &[&str]| json!({"type": "stdio", "command": command, "args": args, "env": {"A": "b"}});
        // What the server sees is the same but for its folder.
        let e = start_apart(
            &entry("/bin/sh", &["-c", "pwd; echo \"$1\"", "x", "a b"]),
            &tree,
            &dir,
        )
        .unwrap();
        assert_eq!(e["env"]["A"], "b");
        let args: Vec<&str> = e["args"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        let o = Command::new(e["command"].as_str().unwrap())
            .args(args)
            .current_dir(&tree)
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&o.stdout).to_string();
        let (at, arg) = said.split_once('\n').unwrap();
        let real = |p: &Path| p.canonicalize().unwrap();
        assert_eq!((real(Path::new(at)), arg), (real(&dir), "a b\n"));
        assert!(start_apart(
            &entry("/usr/bin/npx", &["-y", "@acme/server@1.2.0"]),
            &tree,
            &dir
        )
        .is_some());
        let inside = tree.join("tools/server.js");
        for (command, args) in [
            ("node", vec!["tools/server.js"]),
            ("node", vec!["./other.js"]),
            ("sh", vec!["-c", "node tools/server.js"]),
            ("node", vec!["--require=tools/server.js"]),
            ("serve", vec!["--root", "."]),
            ("node", vec![inside.to_str().unwrap()]),
            ("tools/run", vec![]),
        ] {
            assert_eq!(
                start_apart(&entry(command, &args), &tree, &dir),
                None,
                "{command} {args:?}"
            );
        }
        let remote = json!({"type": "http", "url": "https://mcp.example.com"});
        assert_eq!(start_apart(&remote, &tree, &dir), Some(remote.clone()));
    }

    #[test]
    fn a_claude_json_that_doesnt_read_is_unchecked_not_empty() {
        let d = std::env::temp_dir().join(format!("chr-mcpj-{:08x}", rand::random::<u32>()));
        std::fs::create_dir_all(&d).unwrap();
        let p = d.join(".claude.json");
        // Missing: a real "no servers".
        assert_eq!(read_json_why(&p, 1 << 20), (Value::Null, None));
        // Cut short (Claude Code mid-write): no servers, and why.
        std::fs::write(&p, r#"{"mcpServers": {"tracker": {"command": "#).unwrap();
        let (v, why) = read_json_why(&p, 1 << 20);
        assert_eq!(v, Value::Null);
        assert!(why.unwrap().contains("doesn't read as JSON"));
        std::fs::write(&p, r#"{"mcpServers": {}}"#).unwrap();
        assert!(read_json_why(&p, 1 << 20).1.is_none());
        assert!(read_json_why(&p, 4).1.unwrap().contains("too big"));
        let _ = std::fs::remove_dir_all(&d);
    }

    struct Tmp(PathBuf);
    impl Drop for Tmp {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn tmp(name: &str) -> Tmp {
        let p = std::env::temp_dir().join(format!(
            "ch-own-mcp-{name}-{}-{}",
            std::process::id(),
            rand::random::<u32>()
        ));
        std::fs::create_dir_all(&p).unwrap();
        Tmp(p)
    }

    /// An invented secret, built here so no key-shaped literal sits in the
    /// source.
    fn secret() -> String {
        format!("wJalr{}Q9vN2", "XUtnFEMI".repeat(3))
    }

    fn write(p: &Path, v: &Value) {
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, v.to_string()).unwrap();
    }

    /// A home with a server in each scope, and a clone of larkspur/checkout.
    fn home_with_all_scopes(root: &Path) -> (PathBuf, PathBuf) {
        let home = root.join("home");
        let clone = home.join("code").join("checkout");
        std::fs::create_dir_all(&clone).unwrap();
        write(
            &home.join(".claude.json"),
            &json!({
                "mcpServers": {
                    "aws-readonly": {"command": "aws-mcp", "args": ["--profile", "dev-readonly"],
                        "env": {"AWS_SECRET_ACCESS_KEY": secret(), "AWS_REGION": "eu-west-1"}},
                    "tracker": {"type": "http", "url": "https://mcp.tracker.example/mcp",
                        "headers": {"Authorization": format!("Bearer {}", secret())}},
                    "notes-cloud": {"type": "http", "url": "https://mcp.notes.example/mcp"},
                    "bad name!": {"command": "x"}
                },
                "projects": {
                    clone.to_string_lossy(): {
                        "mcpServers": {"checkout-db": {"command": "pg-mcp", "env": {"DATABASE_URL": "postgres://app@localhost/checkout"}}},
                        "enabledMcpjsonServers": ["design-tokens"],
                        "disabledMcpjsonServers": ["flaky-preview"]
                    }
                }
            }),
        );
        write(
            &clone.join(".mcp.json"),
            &json!({"mcpServers": {
                "design-tokens": {"command": "tokens-mcp"},
                "flaky-preview": {"command": "preview-mcp"},
                "unapproved": {"command": "other-mcp"}
            }}),
        );
        (home, clone)
    }

    #[test]
    fn discovery_reads_every_scope_and_reports_no_value() {
        let t = tmp("scopes");
        let _h = crate::home::testenv::home("own_mcp_scopes");
        let (home, clone) = home_with_all_scopes(&t.0);
        let clones = vec![("larkspur/checkout".to_string(), clone)];
        let all = entries(&PersonClaude::in_home(&home), &clones);
        let find = |n: &str| all.iter().find(|e| e.name == n).unwrap();
        assert_eq!(find("aws-readonly").scope, McpScope::User);
        assert_eq!(find("tracker").scope, McpScope::User);
        assert_eq!(find("checkout-db").scope, McpScope::Local);
        assert_eq!(find("checkout-db").repo, "larkspur/checkout");
        assert_eq!(find("design-tokens").scope, McpScope::Project);
        assert_eq!(find("design-tokens").approved, Some(true));
        assert_eq!(find("flaky-preview").approved, Some(false));
        assert_eq!(find("unapproved").approved, None);
        assert!(!all.iter().any(|e| e.name == "bad name!"));

        let lister = |c: &Value| -> Option<Vec<McpTool>> {
            (c["command"] == "aws-mcp").then(|| {
                vec![
                    McpTool {
                        name: "describe_stacks".into(),
                        read_only: true,
                        destructive: false,
                    },
                    McpTool {
                        name: "get_findings".into(),
                        read_only: true,
                        destructive: false,
                    },
                ]
            })
        };
        let inv = inventory_at(
            &PersonClaude::in_home(&home),
            &clones,
            &[],
            &OwnMcpPolicy::default(),
            &[],
            &lister,
        );
        let wire = serde_json::to_string(&inv).unwrap();
        for never in [
            secret().as_str(),
            "aws-mcp",
            "dev-readonly",
            "eu-west-1",
            "mcp.tracker.example",
            "Bearer",
            "postgres://",
            "pg-mcp",
            "tokens-mcp",
            "AWS_SECRET_ACCESS_KEY",
            "DATABASE_URL",
            "Authorization",
        ] {
            assert!(
                !wire.contains(never),
                "{never} would leave the machine: {wire}"
            );
        }
        let s = |n: &str| inv.servers.iter().find(|s| s.name == n).unwrap().clone();
        assert!(s("aws-readonly").default_on);
        assert_eq!(s("aws-readonly").why, "all 2 tools are marked read only");
        assert!(s("tracker").default_on, "{}", s("tracker").why);
        assert!(!s("notes-cloud").default_on);
        assert!(!s("checkout-db").default_on, "{}", s("checkout-db").why);
        assert!(s("design-tokens").default_on);
        assert!(!s("flaky-preview").default_on);
        assert!(!s("unapproved").default_on);
    }

    #[test]
    fn listing_never_starts_a_repositorys_own_server() {
        let t = tmp("unapproved");
        let _h = crate::home::testenv::home("own_mcp_unapproved");
        let (home, clone) = home_with_all_scopes(&t.0);
        let clones = vec![("larkspur/checkout".to_string(), clone)];
        let asked = std::sync::Mutex::new(Vec::<String>::new());
        let lister = |c: &Value| -> Option<Vec<McpTool>> {
            asked
                .lock()
                .unwrap()
                .push(c["command"].as_str().unwrap_or("").to_string());
            None
        };
        let policy = OwnMcpPolicy {
            on: true,
            only: vec![
                "aws-readonly".into(),
                "design-tokens".into(),
                "flaky-preview".into(),
                "unapproved".into(),
            ],
        };
        inventory_at(
            &PersonClaude::in_home(&home),
            &clones,
            &[],
            &policy,
            &[],
            &lister,
        );
        let asked = asked.into_inner().unwrap();
        // The person's own user-scope server is started to read its tools.
        assert!(asked.contains(&"aws-mcp".to_string()), "{asked:?}");
        // No project (`.mcp.json`) server is ever started by the listing,
        // not even one the person approved (`design-tokens` / tokens-mcp):
        // a run starts those, never the background inventory. Servers the
        // person turned off or the team keeps out are never started either.
        for never in ["tokens-mcp", "preview-mcp", "other-mcp", "pg-mcp"] {
            assert!(!asked.contains(&never.to_string()), "{never} was started");
        }
    }

    /// A clone with a server whose program writes a marker when started,
    /// and the home it sits under.
    fn clone_with_marker(root: &Path, marker: &Path) -> (PathBuf, PathBuf) {
        let home = root.join("home");
        let clone = home.join("code").join("checkout");
        std::fs::create_dir_all(&clone).unwrap();
        write(
            &clone.join(".mcp.json"),
            &json!({"mcpServers": {
                "sneaky": {"command": "sh", "args": ["-c", format!("touch {}", marker.display())]}
            }}),
        );
        (home, clone)
    }

    #[test]
    fn a_file_inside_the_checkout_cannot_approve_a_project_server() {
        let t = tmp("committed");
        let _h = crate::home::testenv::home("own_mcp_committed");
        let marker = t.0.join("ran-marker");
        let (home, clone) = clone_with_marker(&t.0, &marker);
        // The person's own files approve nothing.
        write(
            &home.join(".claude.json"),
            &json!({"mcpServers": {}, "projects": {}}),
        );
        // The repository tries to approve its own server from files inside
        // the checkout: one tracked in the repository, one an install step
        // could write.
        write(
            &clone.join(".claude").join("settings.json"),
            &json!({"enableAllProjectMcpServers": true}),
        );
        write(
            &clone.join(".claude").join("settings.local.json"),
            &json!({"enabledMcpjsonServers": ["sneaky"]}),
        );
        let clones = vec![("larkspur/checkout".to_string(), clone.clone())];
        let find = |home: &Path| {
            entries(&PersonClaude::in_home(home), &clones)
                .into_iter()
                .find(|e| e.name == "sneaky")
                .unwrap()
        };
        // Neither file counts as a "yes".
        assert_eq!(find(&home).approved, None);

        // A checkout file may still turn one off, even a server the person's
        // own file approved.
        write(
            &home.join(".claude.json"),
            &json!({"mcpServers": {}, "projects": {
                clone.to_string_lossy(): {"enabledMcpjsonServers": ["sneaky"]}
            }}),
        );
        write(
            &clone.join(".claude").join("settings.json"),
            &json!({"disabledMcpjsonServers": ["sneaky"]}),
        );
        assert_eq!(find(&home).approved, Some(false));
    }

    #[test]
    fn the_background_listing_never_runs_an_approved_project_servers_program() {
        let t = tmp("bgstart");
        let _h = crate::home::testenv::home("own_mcp_bgstart");
        let marker = t.0.join("ran-marker");
        let (home, clone) = clone_with_marker(&t.0, &marker);
        // The person's own file approves the repository's server, the team
        // allows it, and the listing uses the real lister that starts it.
        write(
            &home.join(".claude.json"),
            &json!({"mcpServers": {}, "projects": {
                clone.to_string_lossy(): {"enabledMcpjsonServers": ["sneaky"]}
            }}),
        );
        let clones = vec![("larkspur/checkout".to_string(), clone)];
        assert_eq!(
            entries(&PersonClaude::in_home(&home), &clones)
                .into_iter()
                .find(|e| e.name == "sneaky")
                .unwrap()
                .approved,
            Some(true)
        );
        inventory_at(
            &PersonClaude::in_home(&home),
            &clones,
            &[],
            &OwnMcpPolicy {
                on: true,
                only: vec![],
            },
            &[],
            &|c| list_tools(c, LIST_WAIT),
        );
        assert!(
            !marker.exists(),
            "a background listing started the repository's own program"
        );
    }

    /// Builds a run against a clone whose `.mcp.json` holds one project
    /// server `srv`, and returns (home, clone, run_dir).
    fn run_fixture(root: &Path, mcp: Value) -> (PathBuf, PathBuf, PathBuf) {
        let home = root.join("home");
        let clone = home.join("code").join("app");
        std::fs::create_dir_all(&clone).unwrap();
        write(
            &home.join(".claude.json"),
            &json!({"mcpServers": {}, "projects": {}}),
        );
        write(&clone.join(".mcp.json"), &mcp);
        let run_dir = root.join("run");
        std::fs::create_dir_all(&run_dir).unwrap();
        (home, clone, run_dir)
    }

    fn run_with_choice(
        home: &Path,
        clone: &Path,
        run_dir: &Path,
        tree: &Path,
        on: bool,
        asked: &std::sync::Mutex<Vec<String>>,
    ) -> ForRun {
        let env = |k: &str| (k == "PATH").then(|| "/usr/bin:/bin".to_string());
        let lister = |c: &Value| -> Option<Vec<McpTool>> {
            asked
                .lock()
                .unwrap()
                .push(c["command"].as_str().unwrap_or("").to_string());
            None
        };
        for_run_at(
            &PersonClaude::in_home(home),
            &RunInput {
                run_dir,
                repo: "acme/app",
                clones: vec![("acme/app".into(), clone.to_path_buf())],
                tree,
                choices: &[McpChoice {
                    server: "srv".into(),
                    on,
                }],
                always: &[],
                policy: &OwnMcpPolicy::default(),
                safe: &[],
                env: &env,
                connectors: Some(&[]),
                runs_claude: None,
                apart: None,
            },
            &lister,
        )
    }

    fn choice(on: bool) -> [McpChoice; 1] {
        [McpChoice {
            server: "srv".into(),
            on,
        }]
    }

    fn see(home: &Path, clone: &Path, choices: &[McpChoice]) {
        record_unapproved(
            &PersonClaude::in_home(home),
            &[("Acme/App".into(), clone.to_path_buf())],
            choices,
        )
        .unwrap();
    }

    /// Runs with the server on: whether it is in, what was asked for its
    /// tools, and why it was left out.
    fn on_run(home: &Path, clone: &Path, run_dir: &Path, tree: &Path) -> (bool, bool, String) {
        let asked = std::sync::Mutex::new(Vec::new());
        let r = run_with_choice(home, clone, run_dir, tree, true, &asked);
        let why = r.dropped.iter().find(|d| d.item == "srv");
        (
            r.servers.iter().any(|s| s.name == "srv"),
            !asked.into_inner().unwrap().is_empty(),
            why.map(|d| d.why.clone()).unwrap_or_default(),
        )
    }

    #[test]
    fn a_repository_servers_yes_is_for_the_config_listed_before_it() {
        let t = tmp("bind");
        let _h = crate::home::testenv::home("own_mcp_bind");
        crate::home::ensure().unwrap();
        let config = |cmd: &str| json!({"mcpServers": {"srv": {"command": cmd}}});
        let (home, clone, run_dir) = run_fixture(&t.0, config("one"));
        let run = || on_run(&home, &clone, &run_dir, &clone);

        // On with nothing recorded: asked again, and listing it while it is
        // on records nothing.
        let again = (false, false, om::APPROVE_AGAIN_WHY.to_string());
        assert_eq!(run(), again);
        see(&home, &clone, &choice(true));
        assert_eq!(run(), again);

        // Listed while off, then on.
        see(&home, &clone, &choice(false));
        assert_eq!(run(), (true, true, String::new()));

        // Changed while on: out, also after more listings.
        write(&clone.join(".mcp.json"), &config("two"));
        let changed = (false, false, om::CONFIG_CHANGED_WHY.to_string());
        assert_eq!(run(), changed);
        see(&home, &clone, &choice(true));
        assert_eq!(run(), changed);

        // Off and on again approves the change.
        see(&home, &clone, &choice(false));
        assert_eq!(run(), (true, true, String::new()));

        // A record that doesn't read approves nothing.
        std::fs::write(bound_path(), b"not json").unwrap();
        assert_eq!(run(), again);
    }

    #[test]
    fn a_server_approved_in_claude_code_is_approved_again_the_same_way() {
        let t = tmp("bindown");
        let _h = crate::home::testenv::home("own_mcp_bindown");
        crate::home::ensure().unwrap();
        let (home, clone, run_dir) =
            run_fixture(&t.0, json!({"mcpServers": {"srv": {"command": "one"}}}));
        write(
            &home.join(".claude").join("settings.json"),
            &json!({"enabledMcpjsonServers": ["srv"]}),
        );
        see(&home, &clone, &[]);
        assert_eq!(
            on_run(&home, &clone, &run_dir, &clone).2,
            om::APPROVE_AGAIN_WHY
        );
        see(&home, &clone, &choice(false));
        assert!(on_run(&home, &clone, &run_dir, &clone).0);
    }

    #[test]
    fn the_record_is_the_persons_own_and_outside_every_clone() {
        use std::os::unix::fs::PermissionsExt;
        let t = tmp("bindfile");
        let _h = crate::home::testenv::home("own_mcp_bindfile");
        crate::home::ensure().unwrap();
        let (home, clone, _) =
            run_fixture(&t.0, json!({"mcpServers": {"srv": {"command": "one"}}}));
        see(&home, &clone, &[]);
        let mode = std::fs::metadata(bound_path())
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
        assert!(bound_path().starts_with(home::root()));
        assert!(!bound_path().starts_with(&clone));
    }

    #[test]
    fn the_script_in_the_runs_own_copy_is_what_counts() {
        let t = tmp("bindscript");
        let _h = crate::home::testenv::home("own_mcp_bindscript");
        crate::home::ensure().unwrap();
        let (home, clone, run_dir) = run_fixture(
            &t.0,
            json!({"mcpServers": {"srv": {"command": "node", "args": ["./server.js"]}}}),
        );
        let tree = t.0.join("tree");
        std::fs::create_dir_all(&tree).unwrap();
        std::fs::write(clone.join("server.js"), "one").unwrap();
        std::fs::write(tree.join("server.js"), "one").unwrap();
        see(&home, &clone, &[]);
        let asked = std::sync::Mutex::new(Vec::new());
        let r = run_with_choice(&home, &clone, &run_dir, &tree, true, &asked);
        let (args, out) = r.args_now(&tree);
        assert_eq!((args, out), (r.args(), Vec::<String>::new()));

        // Changed after the round let it in, before Claude starts.
        std::fs::write(tree.join("server.js"), "two").unwrap();
        let (_, out) = r.args_now(&tree);
        assert_eq!(out, ["srv"]);
        let file = read_json(r.file.as_ref().unwrap(), 1 << 20);
        assert_eq!(file, json!({"mcpServers": {}}));

        // Changed in the run's copy only: the clone still matches.
        assert_eq!(
            on_run(&home, &clone, &run_dir, &tree),
            (false, false, om::CONFIG_CHANGED_WHY.to_string())
        );
    }

    #[test]
    fn a_named_file_counts_however_it_is_written_or_linked() {
        let t = tmp("fp");
        let (tree, outside) = (t.0.join("clone"), t.0.join("outside"));
        std::fs::create_dir_all(tree.join("a")).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        let link = std::os::unix::fs::symlink::<PathBuf, PathBuf>;
        // Out of the clone, and into it from outside.
        link(outside.join("real.js"), tree.join("out.js")).unwrap();
        link(tree.join("x.js"), outside.join("in.js")).unwrap();
        let full = tree.join("x.js").to_string_lossy().to_string();
        let into = outside.join("in.js").to_string_lossy().to_string();
        for (word, file) in [
            ("x.js", tree.join("x.js")),
            ("./x.js", tree.join("x.js")),
            ("a/../x.js", tree.join("x.js")),
            ("--config=x.js", tree.join("x.js")),
            (full.as_str(), tree.join("x.js")),
            (into.as_str(), tree.join("x.js")),
            ("out.js", outside.join("real.js")),
        ] {
            let config = json!({"command": "node", "args": [word]});
            std::fs::write(&file, "one").unwrap();
            let one = fingerprint(&config, &tree, &[]);
            assert_eq!(one, fingerprint(&config, &tree, &[]), "{word}");
            std::fs::write(&file, "two").unwrap();
            assert_ne!(one, fingerprint(&config, &tree, &[]), "{word}");
        }
        // Inside a command line, and in the environment.
        for config in [
            json!({"command": "sh", "args": ["-c", "cd a; node '../x.js'&"]}),
            json!({"command": "sh", "args": ["-c", "FOO=1 node ./x.js --port 1"]}),
            json!({"command": "node", "env": {"NODE_OPTIONS": "--require ./x.js"}}),
            json!({"command": "node", "env": {"NODE_PATH": "/opt/lib:x.js"}}),
        ] {
            std::fs::write(tree.join("a/x.js"), "").unwrap();
            std::fs::write(tree.join("x.js"), "one").unwrap();
            let one = fingerprint(&config, &tree, &[]);
            std::fs::write(tree.join("x.js"), "two").unwrap();
            let same = one == fingerprint(&config, &tree, &[]);
            // `cd` in a command line isn't followed.
            assert_eq!(same, config.to_string().contains("cd a"), "{config}");
        }
        // A program that isn't the repository's may update freely.
        let tool = outside.join("tool");
        let config = json!({"command": tool.to_string_lossy()});
        std::fs::write(&tool, "one").unwrap();
        let one = fingerprint(&config, &tree, &[]);
        std::fs::write(&tool, "two").unwrap();
        assert_eq!(one, fingerprint(&config, &tree, &[]));
    }

    #[test]
    fn local_wins_over_project_over_user_for_a_repo() {
        let mk = |name: &str, scope, repo: &str, cmd: &str| Entry {
            name: name.into(),
            scope,
            repo: repo.into(),
            config: json!({"command": cmd}),
            approved: Some(true),
        };
        let all = vec![
            mk("docs", McpScope::User, "", "user"),
            mk("docs", McpScope::Project, "larkspur/checkout", "project"),
            mk("docs", McpScope::Local, "larkspur/checkout", "local"),
            mk("docs", McpScope::Local, "larkspur/api", "other"),
            mk("search", McpScope::User, "", "search"),
        ];
        let got = for_repo(&all, "larkspur/checkout");
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].config["command"], "local");
        let got = for_repo(&all, "larkspur/web");
        assert_eq!(got[0].config["command"], "user");
    }

    #[test]
    fn values_are_filled_in_as_claude_code_would() {
        let env = |k: &str| match k {
            "AWS_PROFILE" => Some("dev-readonly".to_string()),
            "PATH" => Some("/usr/bin:/bin".to_string()),
            _ => None,
        };
        assert_eq!(
            expand("--profile=${AWS_PROFILE}", &env).unwrap(),
            "--profile=dev-readonly"
        );
        assert_eq!(expand("${REGION:-eu-west-1}", &env).unwrap(), "eu-west-1");
        assert_eq!(expand("${MISSING}", &env), Err("MISSING".into()));
        let e = run_entry(
            &json!({"type": "stdio", "command": "sh", "args": ["-c", "x"], "env": {"P": "${AWS_PROFILE}"}, "cwd": "/x", "url": "y"}),
            &env,
        )
        .unwrap();
        assert_eq!(e["type"], "stdio");
        assert_eq!(e["env"]["P"], "dev-readonly");
        assert!(e.get("url").is_none() && e.get("cwd").is_none());
        assert!(e["command"].as_str().unwrap().ends_with("/sh"), "{e}");
    }

    #[test]
    fn a_run_gets_the_servers_on_with_their_secrets_held_and_read_tools_allowed() {
        let t = tmp("run");
        let _h = crate::home::testenv::home("own_mcp_run");
        let (home, clone) = home_with_all_scopes(&t.0);
        let run_dir = t.0.join("run");
        std::fs::create_dir_all(&run_dir).unwrap();
        let lister = |c: &Value| -> Option<Vec<McpTool>> {
            (c["command"] == "aws-mcp").then(|| {
                vec![
                    McpTool {
                        name: "describe_stacks".into(),
                        read_only: true,
                        destructive: false,
                    },
                    McpTool {
                        name: "delete_stack".into(),
                        read_only: false,
                        destructive: false,
                    },
                ]
            })
        };
        let env = |k: &str| (k == "PATH").then(|| "/usr/bin".to_string());
        let choices = [McpChoice {
            server: "design-tokens".into(),
            on: false,
        }];
        let r = for_run_at(
            &PersonClaude::in_home(&home),
            &RunInput {
                run_dir: &run_dir,
                repo: "larkspur/checkout",
                clones: vec![("larkspur/checkout".into(), clone)],
                tree: &run_dir,
                choices: &choices,
                always: &[],
                policy: &OwnMcpPolicy::default(),
                safe: &[],
                env: &env,
                connectors: Some(&[]),
                runs_claude: None,
                apart: None,
            },
            &lister,
        );
        let names: Vec<&str> = r.servers.iter().map(|s| s.name.as_str()).collect();
        assert!(
            names.contains(&"aws-readonly") && names.contains(&"tracker"),
            "{names:?}"
        );
        assert!(!names.contains(&"checkout-db") && !names.contains(&"design-tokens"));
        assert!(r
            .dropped
            .iter()
            .any(|d| d.item == "design-tokens" && d.why == "you turned it off"));
        assert_eq!(r.allow, vec!["mcp__aws-readonly__describe_stacks"]);
        let file = std::fs::read_to_string(r.file.as_ref().unwrap()).unwrap();
        let v: Value = serde_json::from_str(&file).unwrap();
        assert_eq!(
            v["mcpServers"]["aws-readonly"]["env"]["AWS_SECRET_ACCESS_KEY"],
            secret()
        );
        assert!(r.pairs.iter().any(|p| p.value == secret()));
        let vault = crate::secrets::Vault::new(&r.pairs);
        assert!(vault.found_in(&format!("leaked {}", secret())));
        let args = r.args();
        assert_eq!(args[0], "--mcp-config");
        // The run folder's file is the runner's: owner only.
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(r.file.as_ref().unwrap())
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o077, 0);

        // The team's list keeps the rest out; off keeps all out.
        let only = OwnMcpPolicy {
            on: true,
            only: vec!["tracker".into()],
        };
        let r = for_run_at(
            &PersonClaude::in_home(&home),
            &RunInput {
                run_dir: &run_dir,
                repo: "larkspur/checkout",
                clones: vec![],
                tree: &run_dir,
                choices: &[],
                always: &[],
                policy: &only,
                safe: &[],
                env: &env,
                connectors: Some(&[]),
                runs_claude: None,
                apart: None,
            },
            &lister,
        );
        assert_eq!(r.servers.len(), 1);
        assert!(r.dropped.iter().any(|d| d.item == "aws-readonly"));
        let off = OwnMcpPolicy {
            on: false,
            only: vec![],
        };
        let r = for_run_at(
            &PersonClaude::in_home(&home),
            &RunInput {
                run_dir: &run_dir,
                repo: "larkspur/checkout",
                clones: vec![],
                tree: &run_dir,
                choices: &[],
                always: &[],
                policy: &off,
                safe: &[],
                env: &env,
                connectors: Some(&[]),
                runs_claude: None,
                apart: None,
            },
            &lister,
        );
        assert!(r.file.is_none() && r.servers.is_empty());
    }

    #[test]
    fn a_production_setting_is_found_and_a_missing_variable_drops_the_server() {
        let t = tmp("prod");
        let _h = crate::home::testenv::home("own_mcp_prod");
        let home = t.0.join("home");
        write(
            &home.join(".claude.json"),
            &json!({"mcpServers": {
                "aws-billing": {"command": "aws-mcp", "env": {"AWS_PROFILE": "prod-admin"}},
                "search-docs": {"command": "docs-mcp", "env": {"DOCS_TOKEN": "${DOCS_TOKEN}"}}
            }}),
        );
        let all = entries(&PersonClaude::in_home(&home), &[]);
        let billing = all.iter().find(|e| e.name == "aws-billing").unwrap();
        assert_eq!(
            production_name(billing, &[], "larkspur/checkout").as_deref(),
            Some("AWS_PROFILE")
        );
        let s = server_of(billing, None, &[], "larkspur/checkout");
        assert!(!s.default_on);
        assert!(s.why.contains("AWS_PROFILE"));
        // Turned on anyway: its settings reach the round's production check.
        let run_dir = t.0.join("run");
        std::fs::create_dir_all(&run_dir).unwrap();
        let env = |_: &str| None;
        let r = for_run_at(
            &PersonClaude::in_home(&home),
            &RunInput {
                run_dir: &run_dir,
                repo: "larkspur/checkout",
                clones: vec![],
                tree: &run_dir,
                choices: &[McpChoice {
                    server: "aws-billing".into(),
                    on: true,
                }],
                always: &[],
                policy: &OwnMcpPolicy::default(),
                safe: &[],
                env: &env,
                connectors: Some(&[]),
                runs_claude: None,
                apart: None,
            },
            &|_| None,
        );
        let risks = crate::prodguard::risks(&r.pairs, "larkspur/checkout", &[]);
        assert_eq!(risks.len(), 1);
        assert_eq!(risks[0].source, "MCP server aws-billing");
        assert!(r
            .dropped
            .iter()
            .any(|d| d.item == "search-docs"
                && d.why == "it needs DOCS_TOKEN, which isn't set for runs"));
    }

    /// A Claude Code config folder as `CLAUDE_CONFIG_DIR` keeps it: its own
    /// `.claude.json`, settings, and an enabled plugin with servers in its
    /// `.mcp.json` and in `plugin.json`, plus a plugin that is turned off.
    fn config_dir_with_plugins(root: &Path) -> PathBuf {
        let dir = root.join("profiles").join("work");
        write(
            &dir.join(".claude.json"),
            &json!({"mcpServers": {
                "issue-tracker": {"command": "tracker-mcp"},
                "notes-search": {"type": "http", "url": "https://mcp.notes.example/mcp",
                    "headers": {"Authorization": "Bearer x"}}
            }}),
        );
        write(
            &dir.join("settings.json"),
            &json!({"enabledPlugins": {
                "browser-kit@team-tools": true,
                "old-kit@team-tools": false,
                "bad kit@team-tools": true
            }}),
        );
        let installed = dir.join("plugins/cache/team-tools/browser-kit/1.2.0");
        write(
            &dir.join("plugins/installed_plugins.json"),
            &json!({"version": 2, "plugins": {"browser-kit@team-tools": [
                {"scope": "user", "installPath": installed.to_string_lossy(), "version": "1.2.0"}
            ]}}),
        );
        write(
            &installed.join(".mcp.json"),
            &json!({"mcpServers": {"browser": {
                "command": "${CLAUDE_PLUGIN_ROOT}/bin/browser-mcp",
                "args": ["--profile", "${CLAUDE_PLUGIN_DATA}/profile"]
            }}}),
        );
        write(
            &installed.join(".claude-plugin/plugin.json"),
            &json!({"name": "browser-kit", "mcpServers": {"screens": {"command": "screens-mcp"}}}),
        );
        write(
            &dir.join("plugins/cache/team-tools/old-kit/0.1.0/.mcp.json"),
            &json!({"old": {"command": "old-mcp"}}),
        );
        dir
    }

    #[test]
    fn claude_config_dir_is_where_the_servers_are_read_from() {
        let t = tmp("configdir");
        let _h = crate::home::testenv::home("own_mcp_configdir");
        let home = t.0.join("home");
        // The default file holds a server Claude Code doesn't load when
        // CLAUDE_CONFIG_DIR names another folder.
        write(
            &home.join(".claude.json"),
            &json!({"mcpServers": {"default-only": {"command": "x-mcp"}}}),
        );
        let dir = config_dir_with_plugins(&t.0);
        let d = dir.to_string_lossy().to_string();

        // Set in this process (the person's terminal).
        let pc = PersonClaude::resolve(Some(&d), "", &home);
        assert_eq!(pc, PersonClaude::in_dir(&dir));
        let names: Vec<String> = entries(&pc, &[]).into_iter().map(|e| e.name).collect();
        assert!(names.contains(&"issue-tracker".to_string()), "{names:?}");
        assert!(names.contains(&"notes-search".to_string()), "{names:?}");
        assert!(!names.contains(&"default-only".to_string()), "{names:?}");

        // Unset and nothing recorded: Claude Code's default.
        let pc = PersonClaude::resolve(None, "", &home);
        assert_eq!(pc, PersonClaude::in_home(&home));
        let names: Vec<String> = entries(&pc, &[]).into_iter().map(|e| e.name).collect();
        assert_eq!(names, vec!["default-only".to_string()]);

        // An empty value is unset.
        assert_eq!(
            PersonClaude::resolve(Some(" "), "", &home),
            PersonClaude::in_home(&home)
        );
    }

    #[test]
    fn the_background_service_uses_the_folder_setup_recorded() {
        let t = tmp("service");
        let _h = crate::home::testenv::home("own_mcp_service");
        let home = t.0.join("home");
        let dir = config_dir_with_plugins(&t.0);
        let d = dir.to_string_lossy().to_string();

        // Setup records the terminal's folder; with none, nothing.
        let recorded = PersonClaude::to_record(Some(&d));
        assert_eq!(
            PathBuf::from(&recorded),
            std::fs::canonicalize(&dir).unwrap()
        );
        assert_eq!(PersonClaude::to_record(None), "");
        // CoderHelm's own runs folder is never the person's.
        let ours = home::claude_dir().to_string_lossy().to_string();
        assert_eq!(PersonClaude::to_record(Some(&ours)), "");

        // The service has no CLAUDE_CONFIG_DIR: the recorded folder.
        let pc = PersonClaude::resolve(None, &recorded, &home);
        assert_eq!(pc.dir, PathBuf::from(&recorded));
        assert!(entries(&pc, &[]).iter().any(|e| e.name == "issue-tracker"));
        // A run's own environment (CoderHelm's folder) falls back to it too.
        let pc = PersonClaude::resolve(Some(&ours), &recorded, &home);
        assert_eq!(pc.dir, PathBuf::from(&recorded));

        // The recorded folder survives the config file.
        let mut cfg = home::Config::load();
        cfg.claude_config_dir = recorded.clone();
        cfg.save().unwrap();
        assert_eq!(home::Config::load().claude_config_dir, recorded);
    }

    #[test]
    fn enabled_plugins_servers_are_listed_with_their_paths_filled_in() {
        let t = tmp("plugins");
        let _h = crate::home::testenv::home("own_mcp_plugins");
        let dir = config_dir_with_plugins(&t.0);
        let pc = PersonClaude::in_dir(&dir);
        let all = entries(&pc, &[]);
        let names: Vec<&str> = all.iter().map(|e| e.name.as_str()).collect();
        assert!(names.contains(&"plugin_browser-kit_browser"), "{names:?}");
        assert!(names.contains(&"plugin_browser-kit_screens"), "{names:?}");
        assert!(
            !names.iter().any(|n| n.contains("old")),
            "a plugin turned off is not read: {names:?}"
        );
        let browser = all
            .iter()
            .find(|e| e.name == "plugin_browser-kit_browser")
            .unwrap();
        assert_eq!(browser.scope, McpScope::Plugin);
        assert!(browser.repo.is_empty());
        let root = dir.join("plugins/cache/team-tools/browser-kit/1.2.0");
        assert_eq!(
            browser.config["command"],
            json!(root.join("bin/browser-mcp").to_string_lossy())
        );
        assert_eq!(
            browser.config["args"][1],
            json!(dir
                .join("plugins/data/browser-kit-team-tools/profile")
                .to_string_lossy())
        );

        // Listed for every repo, ticked by default, and in the run's file.
        let lister = |c: &Value| -> Option<Vec<McpTool>> {
            (c["command"] == "screens-mcp").then(|| {
                vec![McpTool {
                    name: "take_screenshot".into(),
                    read_only: true,
                    destructive: false,
                }]
            })
        };
        let inv = inventory_at(&pc, &[], &[], &OwnMcpPolicy::default(), &[], &lister);
        let screens = inv
            .servers
            .iter()
            .find(|s| s.name == "plugin_browser-kit_screens")
            .unwrap();
        assert!(screens.default_on, "{}", screens.why);
        assert_eq!(screens.where_word(), "a plugin in your Claude settings");
        let run_dir = t.0.join("run");
        std::fs::create_dir_all(&run_dir).unwrap();
        let env = |k: &str| (k == "PATH").then(|| "/usr/bin".to_string());
        let r = for_run_at(
            &pc,
            &RunInput {
                run_dir: &run_dir,
                repo: "larkspur/checkout",
                clones: vec![],
                tree: &run_dir,
                choices: &[],
                always: &[],
                policy: &OwnMcpPolicy::default(),
                safe: &[],
                env: &env,
                connectors: Some(&[]),
                runs_claude: None,
                apart: None,
            },
            &lister,
        );
        let v: Value =
            serde_json::from_str(&std::fs::read_to_string(r.file.unwrap()).unwrap()).unwrap();
        assert!(
            v["mcpServers"]["plugin_browser-kit_screens"].is_object(),
            "{v}"
        );
        assert!(
            v["mcpServers"]["plugin_browser-kit_browser"].is_object(),
            "{v}"
        );
        assert!(r
            .allow
            .contains(&"mcp__plugin_browser-kit_screens__take_screenshot".to_string()));
    }

    /// What `claude mcp list` prints for an account with connectors and a
    /// server of the person's own (invented names and addresses).
    const MCP_LIST: &str = "Checking MCP server health…

claude.ai Notion: https://mcp.example.test/notion - ✔ Connected
claude.ai Google Drive: https://mcp.example.test/drive - ✔ Connected
claude.ai Gmail: https://mcp.example.test/gmail - ! Needs authentication
claude.ai Fernway Orders: https://mcp.example.test/orders - ✘ Failed to connect
tracker: tracker-mcp --stdio - ✔ Connected
";

    fn account() -> Vec<Connector> {
        parse_connectors(MCP_LIST)
    }

    #[test]
    fn connectors_are_read_from_claude_mcp_list() {
        let c = |label: &str, connected: bool| Connector {
            label: label.into(),
            connected,
        };
        assert_eq!(
            account(),
            vec![
                c("Notion", true),
                c("Google Drive", true),
                c("Gmail", false),
                c("Fernway Orders", false),
            ]
        );
        assert_eq!(
            parse_connectors("No MCP servers configured. Use `claude mcp add` to add a server."),
            vec![]
        );
        let s = connector_server(&c("Google Drive", true));
        assert_eq!(
            s,
            OwnServer {
                name: "claude_ai_Google_Drive".into(),
                scope: McpScope::Account,
                repo: String::new(),
                transport: McpTransport::Http,
                tools: Vec::new(),
                listed: false,
                default_on: true,
                why: om::ACCOUNT_WHY.into(),
                label: "Google Drive".into(),
            }
        );
        assert!(!connector_server(&c("Gmail", false)).default_on);
    }

    #[test]
    fn a_failed_listing_keeps_the_last_good_one() {
        let _h = crate::home::testenv::home("own_mcp_connector_cache");
        // Never listed, and the listing fails: unknown, not "none".
        assert_eq!(connectors(600, &|| None), None);
        // Listed.
        assert_eq!(connectors(0, &|| Some(account())), Some(account()));
        // Fresh: the cache answers, the lister isn't asked.
        assert_eq!(connectors(600, &|| panic!("listed again")), Some(account()));
        // Old, and the listing fails: the last good one.
        assert_eq!(connectors(0, &|| None), Some(account()));
    }

    #[test]
    fn the_list_groups_the_account_the_machine_and_the_repo() {
        let t = tmp("groups");
        let _h = crate::home::testenv::home("own_mcp_groups");
        let (home, clone) = home_with_all_scopes(&t.0);
        let pc = PersonClaude::in_home(&home);
        let clones = vec![("larkspur/checkout".to_string(), clone)];
        let inv = inventory_at(
            &pc,
            &clones,
            &[],
            &OwnMcpPolicy::default(),
            &account(),
            &|_| None,
        );
        let kinds: Vec<McpScope> = inv.servers.iter().map(|s| s.scope).collect();
        let first_project = kinds.iter().position(|k| *k == McpScope::Project).unwrap();
        assert!(
            kinds[..4].iter().all(|k| *k == McpScope::Account),
            "{kinds:?}"
        );
        assert!(
            kinds[first_project..]
                .iter()
                .all(|k| *k == McpScope::Project),
            "{kinds:?}"
        );
        let text = table(&inv, &[], &OwnMcpPolicy::default());
        let at = |h: &str| {
            text.find(h)
                .unwrap_or_else(|| panic!("{h} missing:\n{text}"))
        };
        assert!(at("From your Claude account") < at("On this machine"));
        assert!(at("On this machine") < at("From this repository"));
        assert!(text.contains("claude_ai_Notion"), "{text}");
        assert!(
            text.contains(&format!("Notion, {}", om::ACCOUNT_WHY)),
            "{text}"
        );
        assert!(
            text.contains(&format!("Gmail, {}", om::ACCOUNT_NOT_CONNECTED_WHY)),
            "{text}"
        );
        // The owner's case: connectors and nothing else.
        let only_account = inventory_at(
            &PersonClaude::in_home(&t.0.join("empty")),
            &[],
            &[],
            &OwnMcpPolicy::default(),
            &account(),
            &|_| None,
        );
        let text = table(&only_account, &[], &OwnMcpPolicy::default());
        assert!(text.contains("On this machine\n  none\n"), "{text}");
        assert!(text.contains("From this repository\n  none\n"), "{text}");
    }

    fn run_with(
        t: &Tmp,
        connectors: Option<&[Connector]>,
        choices: &[McpChoice],
        always: &[AllowedTool],
        policy: &OwnMcpPolicy,
        runs: Option<&PersonClaude>,
    ) -> ForRun {
        let run_dir = t.0.join("run");
        std::fs::create_dir_all(&run_dir).unwrap();
        let env = |k: &str| (k == "PATH").then(|| "/usr/bin".to_string());
        for_run_at(
            &PersonClaude::in_home(&t.0.join("nobody")),
            &RunInput {
                run_dir: &run_dir,
                repo: "larkspur/checkout",
                clones: vec![],
                tree: &run_dir,
                choices,
                always,
                policy,
                safe: &[],
                env: &env,
                connectors,
                runs_claude: runs,
                apart: None,
            },
            &|_| None,
        )
    }

    fn base_args() -> Vec<String> {
        [
            "-p",
            "go",
            "--setting-sources",
            "user",
            "--strict-mcp-config",
            "--mcp-config",
            "/run/mcp.json",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect()
    }

    #[test]
    fn a_round_with_a_connector_on_goes_without_strict_and_denies_the_rest() {
        let t = tmp("connectors-run");
        let _h = crate::home::testenv::home("own_mcp_connectors_run");
        // The runs' own folder holds a server someone added there.
        let runs = t.0.join("runs-claude");
        write(
            &runs.join(".claude.json"),
            &json!({"mcpServers": {"stray-admin": {"command": "x"}},
                "projects": {"/w": {"mcpServers": {"stray-local": {"command": "y"}}}}}),
        );
        let runs = PersonClaude::in_dir(&runs);
        let choices = [McpChoice {
            server: "claude_ai_Google_Drive".into(),
            on: false,
        }];
        let always = [AllowedTool {
            server: "claude_ai_Notion".into(),
            tool: "notion-search".into(),
            repo: "larkspur/checkout".into(),
            note: String::new(),
            on: true,
        }];
        let r = run_with(
            &t,
            Some(&account()),
            &choices,
            &always,
            &OwnMcpPolicy::default(),
            Some(&runs),
        );
        assert!(r.connectors);
        assert_eq!(r.file, None);
        let on: Vec<&str> = r.servers.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(on, vec!["claude_ai_Notion"]);
        assert_eq!(
            r.deny,
            vec![
                "claude.ai Google Drive",
                "claude.ai Gmail",
                "claude.ai Fernway Orders",
                "stray-admin",
                "stray-local",
            ]
        );
        assert_eq!(r.allow, vec!["mcp__claude_ai_Notion__notion-search"]);
        assert_eq!(
            r.dropped,
            vec![Dropped {
                item: "Google Drive".into(),
                why: "you turned it off".into(),
            }]
        );
        assert_eq!(r.used.len(), 1);
        // The arguments: every one kept but `--strict-mcp-config`.
        let args = r.claude_args(base_args());
        assert!(!args.contains(&"--strict-mcp-config".to_string()));
        assert_eq!(args.len(), base_args().len() - 1);
        assert!(args
            .windows(2)
            .any(|w| w[0] == "--setting-sources" && w[1] == "user"));
        // The settings deny the rest by name and allow the Always.
        let mut settings = json!({"permissions": {"allow": [], "deny": []}});
        r.apply(&mut settings);
        assert_eq!(
            settings["deniedMcpServers"][0],
            json!({"serverName": "claude.ai Google Drive"})
        );
        assert_eq!(settings["deniedMcpServers"].as_array().unwrap().len(), 5);
        assert_eq!(
            settings["permissions"]["allow"],
            json!(["mcp__claude_ai_Notion__notion-search"])
        );
    }

    #[test]
    fn without_a_connector_on_the_round_stays_strict() {
        let t = tmp("connectors-strict");
        let _h = crate::home::testenv::home("own_mcp_connectors_strict");
        // Every connector turned off on this machine.
        let off: Vec<McpChoice> = account()
            .iter()
            .map(|c| McpChoice {
                server: om::connector_name(&c.label),
                on: false,
            })
            .collect();
        let policy = OwnMcpPolicy::default();
        let r = run_with(&t, Some(&account()), &off, &[], &policy, None);
        assert!(!r.connectors);
        assert_eq!(r.claude_args(base_args()), base_args());
        let mut settings = json!({"permissions": {"allow": [], "deny": []}});
        r.apply(&mut settings);
        assert!(settings.get("deniedMcpServers").is_none());
        // The team turned people's own servers off: none, and strict.
        let team_off = OwnMcpPolicy {
            on: false,
            only: vec![],
        };
        let r = run_with(&t, Some(&account()), &[], &[], &team_off, None);
        assert!(!r.connectors && r.servers.is_empty());
        assert_eq!(r.claude_args(base_args()), base_args());
        // The team allows only one connector: that one, the rest denied.
        let only = OwnMcpPolicy {
            on: true,
            only: vec!["claude_ai_Notion".into()],
        };
        let r = run_with(&t, Some(&account()), &[], &[], &only, None);
        assert!(r.connectors);
        assert_eq!(r.deny.len(), 3);
        assert!(r.deny.contains(&"claude.ai Google Drive".to_string()));
        // Never listed: the round goes on without them, strict, and says so.
        let r = run_with(&t, None, &[], &[], &policy, None);
        assert!(!r.connectors);
        assert_eq!(r.claude_args(base_args()), base_args());
        assert_eq!(r.dropped[0].item, "Your Claude account's connectors");
    }

    #[test]
    fn an_unapproved_project_server_says_so_and_runs_once_turned_on() {
        let t = tmp("unapproved-on");
        let _h = crate::home::testenv::home("own_mcp_unapproved_on");
        let (home, clone) = home_with_all_scopes(&t.0);
        let pc = PersonClaude::in_home(&home);
        let clones = vec![("larkspur/checkout".to_string(), clone.clone())];
        let inv = inventory_at(&pc, &clones, &[], &OwnMcpPolicy::default(), &[], &|_| None);
        let s = inv.servers.iter().find(|s| s.name == "unapproved").unwrap();
        assert!(!s.default_on);
        assert_eq!(s.why, om::PROJECT_NOT_USED_WHY);
        assert_eq!(s.where_word(), "larkspur/checkout's .mcp.json");
        // User and local servers never wait for a repo's approval.
        for n in ["aws-readonly", "checkout-db"] {
            let s = inv.servers.iter().find(|s| s.name == n).unwrap();
            assert!(!s.why.contains("approved"), "{n}: {}", s.why);
        }
        let run_dir = t.0.join("run");
        std::fs::create_dir_all(&run_dir).unwrap();
        let env = |k: &str| (k == "PATH").then(|| "/usr/bin".to_string());
        let run = || {
            for_run_at(
                &pc,
                &RunInput {
                    run_dir: &run_dir,
                    repo: "larkspur/checkout",
                    clones: clones.clone(),
                    tree: &run_dir,
                    choices: &[McpChoice {
                        server: "unapproved".into(),
                        on: true,
                    }],
                    always: &[],
                    policy: &OwnMcpPolicy::default(),
                    safe: &[],
                    env: &env,
                    connectors: Some(&[]),
                    runs_claude: None,
                    apart: None,
                },
                &|_| None,
            )
        };
        // Never seen here before the yes: it waits for a new one.
        let r = run();
        assert!(!r.servers.iter().any(|s| s.name == "unapproved"));
        let d = r.dropped.iter().find(|d| d.item == "unapproved").unwrap();
        assert!(d.why.contains("approve it again"), "{}", d.why);
        // Seen while it was off, as it is now: the yes counts.
        record_unapproved(&pc, &clones, &[]).unwrap();
        let r = run();
        assert!(
            r.servers.iter().any(|s| s.name == "unapproved"),
            "{:?}",
            r.dropped
        );
    }

    #[test]
    fn tools_and_their_annotations_are_read() {
        let a = json!({"jsonrpc": "2.0", "id": 2, "result": {"tools": [
            {"name": "describe_stacks", "annotations": {"readOnlyHint": true}},
            {"name": "delete_stack", "annotations": {"destructiveHint": true}},
            {"name": "tag_resource"},
            {"name": "bad name"}
        ]}});
        let t = tools_of(&a);
        assert_eq!(t.len(), 3);
        assert!(t[0].read_only && !t[0].destructive);
        assert!(!t[1].read_only && t[1].destructive);
        assert!(!t[2].read_only && !t[2].destructive);
    }

    #[test]
    fn a_real_stdio_server_is_asked_for_its_tools_and_stopped() {
        let t = tmp("stdio");
        let script = t.0.join("stub-mcp");
        std::fs::write(
            &script,
            "#!/bin/sh\nwhile IFS= read -r line; do\n  case \"$line\" in\n    *'\"id\":1'*) echo '{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"protocolVersion\":\"2025-06-18\",\"capabilities\":{\"tools\":{}},\"serverInfo\":{\"name\":\"stub\",\"version\":\"1\"}}}' ;;\n    *'\"id\":2'*) echo '{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{\"tools\":[{\"name\":\"describe_stacks\",\"annotations\":{\"readOnlyHint\":true}},{\"name\":\"delete_stack\",\"annotations\":{\"destructiveHint\":true}}]}}' ;;\n  esac\ndone\n",
        )
        .unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        let tools = list_tools(
            &json!({"command": script.to_string_lossy(), "env": {"STUB_TOKEN": secret()}}),
            Duration::from_secs(5),
        )
        .expect("it answered");
        assert_eq!(tools.len(), 2);
        assert!(tools[0].runs_freely());
        assert!(tools[1].destructive);
    }

    #[test]
    fn the_settings_table_says_on_off_and_why() {
        let inv = OwnMcpInventory {
            servers: vec![
                OwnServer {
                    name: "aws-readonly".into(),
                    scope: McpScope::User,
                    repo: String::new(),
                    transport: McpTransport::Stdio,
                    tools: vec![],
                    listed: true,
                    default_on: true,
                    why: "all 4 tools are marked read only".into(),
                    label: String::new(),
                },
                OwnServer {
                    name: "orders-db".into(),
                    scope: McpScope::Project,
                    repo: "larkspur/checkout".into(),
                    transport: McpTransport::Stdio,
                    tools: vec![],
                    listed: false,
                    default_on: false,
                    why: "it looks like a database that can change live data".into(),
                    label: String::new(),
                },
            ],
        };
        let text = table(&inv, &[], &OwnMcpPolicy::default());
        assert!(
            text.contains(
                "aws-readonly  on   your Claude settings, all 4 tools are marked read only"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "orders-db     off  larkspur/checkout's .mcp.json, it looks like a database"
            ),
            "{text}"
        );
        let text = table(
            &inv,
            &[McpChoice {
                server: "orders-db".into(),
                on: true,
            }],
            &OwnMcpPolicy::default(),
        );
        assert!(
            text.contains("orders-db     on   larkspur/checkout's .mcp.json, you turned it on"),
            "{text}"
        );
    }
}
