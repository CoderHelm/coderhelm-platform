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
//! clone's `.mcp.json`, listed always and started only as Claude Code would:
//! when the person approved it (`enabledMcpjsonServers`,
//! `enableAllProjectMcpServers`) and didn't turn it off
//! (`disabledMcpjsonServers`), or turned it on in CoderHelm. Enabled
//! plugins' servers (the plugin's `.mcp.json` or `plugin.json`) are named
//! `plugin_<plugin>_<server>`, so a run's tools keep the names Claude Code
//! gives them. claude.ai connectors aren't in any file on the machine and
//! sign in through the person's claude.ai account, so runs don't get them.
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

use std::collections::BTreeMap;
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

/// Whether the person approved a project server, as Claude Code reads it:
/// a "no" anywhere wins, then a "yes" anywhere.
fn approval(name: &str, places: &[&Value]) -> Option<bool> {
    if places.iter().any(|p| {
        names_of(&p["disabledMcpjsonServers"])
            .iter()
            .any(|n| n == name)
    }) {
        return Some(false);
    }
    let yes = places.iter().any(|p| {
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
    let mut out = Vec::new();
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
            if !om::server_name_ok(&name) || out.iter().any(|e: &Entry| e.name == name) {
                continue;
            }
            out.push(Entry {
                name,
                scope: McpScope::Plugin,
                repo: String::new(),
                config: plugin_paths(&config, &root, &data),
                approved: None,
            });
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
        let local = read_json(&dir.join(".claude").join("settings.local.json"), 1 << 20);
        let shared = read_json(&dir.join(".claude").join("settings.json"), 1 << 20);
        for (name, config) in servers_in(&mcp_json["mcpServers"]) {
            let approved = approval(&name, &[pe, &local, &shared, &user_settings]);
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

/// Whether the runner may start a server to ask for its tools: a project
/// server (the repository's `.mcp.json`, which anyone with write access can
/// change) only once the person approved it in Claude Code or turned it on
/// in CoderHelm.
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
    }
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
    inventory_at(&PersonClaude::current(), clones, safe, policy, &|c| {
        list_tools(c, LIST_WAIT)
    })
}

pub fn inventory_at(
    pc: &PersonClaude,
    clones: &[(String, PathBuf)],
    safe: &[String],
    policy: &OwnMcpPolicy,
    lister: &dyn Fn(&Value) -> Option<Vec<McpTool>>,
) -> OwnMcpInventory {
    let mut inv = OwnMcpInventory::default();
    for e in entries(pc, clones).into_iter().take(om::SERVERS_MAX) {
        // A server the team keeps out, or a project server the person hasn't
        // approved in Claude Code, is listed, never started.
        let tools = if policy.refuses(&e.name).is_none() && may_start(&e, &[]) {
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
}

impl ForRun {
    pub fn args(&self) -> Vec<String> {
        match &self.file {
            Some(f) => vec!["--mcp-config".into(), f.to_string_lossy().into()],
            None => Vec::new(),
        }
    }

    pub fn apply(&self, settings: &mut Value) {
        if let Some(a) = settings["permissions"]["allow"].as_array_mut() {
            for r in &self.allow {
                if !a.contains(&json!(r)) {
                    a.push(json!(r));
                }
            }
        }
    }
}

/// Everything [`for_run`] needs.
pub struct RunInput<'a> {
    pub run_dir: &'a Path,
    pub repo: &'a str,
    /// The repository's clones on this machine (the person's own first).
    pub clones: Vec<(String, PathBuf)>,
    pub choices: &'a [McpChoice],
    pub always: &'a [AllowedTool],
    pub policy: &'a OwnMcpPolicy,
    pub safe: &'a [String],
    /// The person's environment, for `${VAR}` and PATH.
    pub env: &'a dyn Fn(&str) -> Option<String>,
}

/// The servers on for one round, written to `run_dir/mcp-mine.json`.
pub fn for_run(input: &RunInput) -> ForRun {
    for_run_at(&PersonClaude::current(), input, &|c| {
        list_tools(c, LIST_WAIT)
    })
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
    let all = entries(pc, &input.clones);
    let mut servers = serde_json::Map::new();
    for e in for_repo(&all, input.repo).into_iter().take(om::SERVERS_MAX) {
        if let Some(why) = input.policy.refuses(&e.name) {
            r.dropped.push(Dropped {
                item: e.name.clone(),
                why,
            });
            continue;
        }
        let tools = if may_start(&e, input.choices) {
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
        if servers.len() >= runner_api::setup::PICKS_MAX {
            r.dropped.push(Dropped {
                item: s.name.clone(),
                why: "a run takes at most 20 of your MCP servers".into(),
            });
            continue;
        }
        r.pairs.extend(pairs(&e, &entry));
        servers.insert(s.name.clone(), entry);
        r.used.push(UsedMcp {
            server: s.name.clone(),
            tools: Vec::new(),
        });
        r.servers.push(s);
    }
    if servers.is_empty() {
        return r;
    }
    let file = input.run_dir.join("mcp-mine.json");
    if home::write_private(
        &file,
        json!({ "mcpServers": servers }).to_string().as_bytes(),
    )
    .is_ok()
    {
        r.file = Some(file);
        r.allow = om::tool_rules(&r.servers, input.always, input.repo);
    } else {
        for s in r.servers.drain(..) {
            r.dropped.push(Dropped {
                item: s.name,
                why: "it couldn't be written for the run".into(),
            });
        }
        r.used.clear();
        r.pairs.clear();
    }
    r
}

// ── `coderhelm settings mcp` ─────────────────────────────────────────

/// The person's servers on this machine as one table: name, on or off,
/// where it is, and why.
pub fn table(inv: &OwnMcpInventory, choices: &[McpChoice], policy: &OwnMcpPolicy) -> String {
    if inv.servers.is_empty() {
        return "No MCP servers in your Claude Code settings on this machine (claude mcp list shows the same).\n".into();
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
    for s in &inv.servers {
        if seen.contains(&s.name.as_str()) {
            continue;
        }
        seen.push(&s.name);
        let (on, why) = om::decide(s, choices, policy);
        out.push_str(&format!(
            "  {:<w$}  {:<3}  {}, {}\n",
            s.name,
            if on { "on" } else { "off" },
            s.where_word(),
            why,
        ));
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
                json!({"server": s.name, "scope": s.scope, "repo": s.repo, "transport": s.transport, "on": on, "why": why, "default_on": s.default_on, "tools": s.tools})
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
        "\nTools marked read only run; every other tool asks you first (Allow once, Always, Deny)."
    );
    println!("Change one: coderhelm settings mcp off <server>, coderhelm settings mcp on <server>");
    0
}

#[cfg(test)]
mod tests {
    use super::*;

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
    fn a_project_server_the_person_hasnt_approved_is_never_started() {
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
            &lister,
        );
        let asked = asked.into_inner().unwrap();
        assert!(asked.contains(&"aws-mcp".to_string()), "{asked:?}");
        assert!(asked.contains(&"tokens-mcp".to_string()), "{asked:?}");
        // Turned off or never approved in Claude Code, or kept out by the
        // team: never started.
        for never in ["preview-mcp", "other-mcp", "pg-mcp"] {
            assert!(!asked.contains(&never.to_string()), "{never} was started");
        }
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
                choices: &choices,
                always: &[],
                policy: &OwnMcpPolicy::default(),
                safe: &[],
                env: &env,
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
                choices: &[],
                always: &[],
                policy: &only,
                safe: &[],
                env: &env,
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
                choices: &[],
                always: &[],
                policy: &off,
                safe: &[],
                env: &env,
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
                choices: &[McpChoice {
                    server: "aws-billing".into(),
                    on: true,
                }],
                always: &[],
                policy: &OwnMcpPolicy::default(),
                safe: &[],
                env: &env,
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
        let inv = inventory_at(&pc, &[], &[], &OwnMcpPolicy::default(), &lister);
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
                choices: &[],
                always: &[],
                policy: &OwnMcpPolicy::default(),
                safe: &[],
                env: &env,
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

    #[test]
    fn an_unapproved_project_server_says_so_and_runs_once_turned_on() {
        let t = tmp("unapproved-on");
        let _h = crate::home::testenv::home("own_mcp_unapproved_on");
        let (home, clone) = home_with_all_scopes(&t.0);
        let pc = PersonClaude::in_home(&home);
        let clones = vec![("larkspur/checkout".to_string(), clone.clone())];
        let inv = inventory_at(&pc, &clones, &[], &OwnMcpPolicy::default(), &|_| None);
        let s = inv.servers.iter().find(|s| s.name == "unapproved").unwrap();
        assert!(!s.default_on);
        assert_eq!(
            s.why,
            "not approved in Claude Code yet; turn it on to use it in runs"
        );
        assert_eq!(s.where_word(), "larkspur/checkout's .mcp.json");
        // User and local servers never wait for a repo's approval.
        for n in ["aws-readonly", "checkout-db"] {
            let s = inv.servers.iter().find(|s| s.name == n).unwrap();
            assert!(!s.why.contains("approved"), "{n}: {}", s.why);
        }
        let run_dir = t.0.join("run");
        std::fs::create_dir_all(&run_dir).unwrap();
        let env = |k: &str| (k == "PATH").then(|| "/usr/bin".to_string());
        let r = for_run_at(
            &pc,
            &RunInput {
                run_dir: &run_dir,
                repo: "larkspur/checkout",
                clones,
                choices: &[McpChoice {
                    server: "unapproved".into(),
                    on: true,
                }],
                always: &[],
                policy: &OwnMcpPolicy::default(),
                safe: &[],
                env: &env,
            },
            &|_| None,
        );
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
