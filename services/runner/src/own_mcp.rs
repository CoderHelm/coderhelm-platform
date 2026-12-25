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
//! itself. A run starts one only when the person approved it, in their own
//! files: their `~/.claude.json` project entry, their user settings or a
//! clone's `.claude/settings.local.json` that git doesn't track
//! (`enabledMcpjsonServers`, `enableAllProjectMcpServers`), or with a
//! CoderHelm choice. A settings file that is part of the repository can
//! only turn a server off. A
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
//! for a moment, then stopped; cached) leave this module for the server,
//! and for a repository's server that waits for a yes, what it would start,
//! without any value ([`runner_api::mcp_shown`]).
//! Commands, arguments, URLs, headers and environment values never do; when
//! a repository's server isn't as it was approved, the names of its files
//! that differ do.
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
//! only are allowed; every other tool is asked (`crate::asks`), and so is
//! each tool of a live system that is on only by default, or on a ticket
//! that isn't the machine's owner's (`runner_api::own_mcp::tool_rules`).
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

use runner_api::mcp_shown::{self as shown, ApprovedFrom, McpApproval, McpShown};
use runner_api::own_mcp::{
    self as om, AllowedTool, Facts, McpChoice, McpScope, McpState, McpTool, McpTransport,
    OwnMcpInventory, OwnMcpPolicy, OwnServer, Ticket,
};
use runner_api::setup::{Dropped, UsedMcp};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::home::{self, PersonClaude};
use crate::mcp_kept::Kept;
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
/// anywhere wins. A "yes" counts only from `trusted`, the person's own
/// files: their `~/.claude.json` project entry, their user settings, and
/// the clone's `settings.local.json` while it is only theirs
/// ([`theirs_alone`]). The repository's own files (`clone`) may only turn
/// a server off, never on.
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

/// Whether a clone's `.claude/settings.local.json`, where Claude Code keeps
/// what a person approves in that folder, is the person's alone: an
/// ordinary file git doesn't track and no commit here ever had, in a clone
/// of theirs and not a run's copy. `None` when git couldn't say.
fn theirs_alone(dir: &Path) -> Option<bool> {
    let folder = dir.join(".claude");
    if crate::copies::in_work(dir) || !std::fs::symlink_metadata(&folder).is_ok_and(|m| m.is_dir())
    {
        return Some(false);
    }
    // By git's name for it, or by another the disk opens the same file with.
    let at = |p: &Path| {
        use std::os::unix::fs::MetadataExt;
        std::fs::metadata(p).ok().map(|m| (m.dev(), m.ino()))
    };
    let (it_is, folder_is) = (at(&folder.join("settings.local.json")), at(&folder));
    let it = |path: &str| {
        path.eq_ignore_ascii_case(".claude")
            || path.eq_ignore_ascii_case(".claude/settings.local.json")
            || (!path.is_ascii()
                && at(&dir.join(path)).is_some_and(|a| Some(a) == it_is || Some(a) == folder_is))
    };
    let tracked = crate::git::out(dir, &["ls-files", "-z"]).ok()?;
    if tracked.split('\0').any(|p| !p.is_empty() && it(p)) {
        return Some(false);
    }
    let mut c = crate::git::cmd(Some(dir));
    c.args([
        "log",
        "--all",
        "--reflog",
        "--full-history",
        "-m",
        "--no-renames",
    ])
    .args(["--name-only", "--relative", "--format=", "-z", "--"])
    .arg(":(icase,literal).claude");
    let o = crate::project::run_for(c, 20).filter(|o| o.status.success())?;
    let had = String::from_utf8_lossy(&o.stdout).to_string();
    let ever = had
        .split('\0')
        .map(str::trim)
        .any(|p| !p.is_empty() && it(p));
    Some(!ever)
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
    entries_with(pc, clones, &|dir| theirs_alone(dir) == Some(true))
}

/// [`entries`], with whose each clone's local settings are.
fn entries_with(
    pc: &PersonClaude,
    clones: &[(String, PathBuf)],
    theirs: &dyn Fn(&Path) -> bool,
) -> Vec<Entry> {
    let cj = claude_json(pc);
    let user_settings = read_json(&pc.dir.join("settings.json"), 1 << 20);
    let mut out: Vec<Entry> = servers_in(&cj["mcpServers"])
        .into_iter()
        // The person's own tools for their tickets are no run's.
        .filter(|(_, config)| !crate::my_mcp::is_ours(config))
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
            if crate::my_mcp::is_ours(&config) {
                continue;
            }
            out.push(Entry {
                name,
                scope: McpScope::Local,
                repo: repo.clone(),
                config,
                approved: None,
            });
        }
        let mcp_json = read_json(&dir.join(".mcp.json"), 1 << 20);
        // The repository's settings only turn a server off; the local ones
        // count as the person's while git doesn't track them (`approval`).
        let clone_shared = read_json(&dir.join(".claude").join("settings.json"), 1 << 20);
        let clone_local = read_json(&dir.join(".claude").join("settings.local.json"), 1 << 20);
        let mut trusted = vec![pe, &user_settings];
        if !clone_local.is_null() && theirs(dir) {
            trusted.push(&clone_local);
        }
        for (name, config) in servers_in(&mcp_json["mcpServers"]) {
            let approved = approval(&name, &trusted, &[&clone_shared, &clone_local]);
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
    // A project server the person hasn't approved comes after their own.
    let rank = |e: &Entry| match e.scope {
        McpScope::Local => 0,
        McpScope::Project if e.approved == Some(true) => 1,
        McpScope::User => 2,
        McpScope::Plugin => 3,
        McpScope::Account => 4,
        McpScope::Project => 5,
    };
    for e in all {
        if matches!(e.scope, McpScope::Local | McpScope::Project)
            && !e.repo.eq_ignore_ascii_case(repo)
        {
            continue;
        }
        match by.get(&e.name) {
            Some(cur) if rank(cur) <= rank(e) => {}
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
    // Two tools a rule would write the same way are one to the rules.
    let as_rule = |t: &Value| -> String {
        let n = t["name"].as_str().unwrap_or_default();
        n.replace(|c: char| !c.is_ascii_alphanumeric() && c != '-', "_")
    };
    answer["result"]["tools"]
        .as_array()
        .map(|a| {
            let writes: Vec<String> = a
                .iter()
                .filter(|t| t["annotations"]["readOnlyHint"] != json!(true))
                .map(as_rule)
                .collect();
            a.iter()
                .filter_map(|t| {
                    let name = t["name"].as_str()?;
                    om::server_name_ok(name).then(|| McpTool {
                        name: name.to_string(),
                        read_only: !writes.contains(&as_rule(t)),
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
// its servers, so a yes covers one config only, and runs start a server
// only while it still looks like that. The record is of the person's own
// clones, never a run's copy, and keeps two things apart:
//
// - `listed`: each server as the listing saw it while it was not approved.
//   A yes given on the web page covers that, and nothing else does;
// - `approved`: as it was when the person said yes on this machine
//   ([`record_yes`]), or, once, when a server they approved in Claude Code
//   was first listed, if it is as the default branch has it.
//
// On with neither means it isn't started until the person approves it
// again. A run only reads the record.

fn bound_path() -> PathBuf {
    home::state_dir().join("mcp-bound.json")
}

/// One repository's server, as the record names it.
pub fn bound_key(repo: &str, name: &str) -> String {
    format!("{}\n{name}", repo.to_lowercase())
}

/// What a server would start, as a fingerprint of all of it, and of each
/// repository file in it by its path there, so a person can be told which
/// one differs.
#[derive(
    Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
struct Print {
    all: String,
    files: BTreeMap<String, String>,
}

impl Print {
    /// The files that differ between the two, `.mcp.json` when it is the
    /// server's own entry.
    fn unlike(&self, other: &Print) -> Vec<String> {
        let names: BTreeSet<&String> = self.files.keys().chain(other.files.keys()).collect();
        names
            .into_iter()
            .filter(|n| self.files.get(*n) != other.files.get(*n))
            .cloned()
            .collect()
    }

    /// The repository's files in it, each with a hash of what it holds.
    fn named(&self) -> BTreeMap<String, String> {
        let mut files = self.files.clone();
        files.remove(".mcp.json");
        files
    }
}

/// One repository's server: fingerprints, one for each clone.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
struct Known {
    listed: BTreeSet<Print>,
    /// A word for `listed`, new each time it changes: a yes given from a
    /// listing holds for what that listing had.
    #[serde(default)]
    look: String,
    approved: BTreeSet<Print>,
    /// The person turned it off or took their yes back: an approval in
    /// Claude Code is not recorded by itself any more.
    refused: bool,
    /// When the person last said yes on this machine (ms).
    yes_at: i64,
    /// The one the page shows before a yes, which [`Known::look`] stands for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    shown: Option<Print>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    shown_kept: Option<Kept>,
    /// Another clone has it another way than the one shown.
    #[serde(default)]
    other_clone: bool,
    /// The last one approved, also after it was turned off.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    kept: Option<Kept>,
}

impl Known {
    /// Whether the person's yes is for this fingerprint: given on this
    /// machine, or in CoderHelm (`choice`) from the listing that had it.
    fn covers(&self, print: &Print, choice: Option<&McpChoice>) -> bool {
        let seen = match &self.shown {
            Some(one) => one == print,
            None => self.listed.contains(print),
        };
        self.approved.contains(print) || (seen && self.chosen(choice))
    }

    /// The choice is a yes to what this look stands for.
    fn chosen(&self, choice: Option<&McpChoice>) -> bool {
        choice.is_some_and(|c| c.on && !c.look.is_empty() && c.look == self.look)
    }

    /// Nothing waits for a yes any more: the look is used up.
    fn nothing_shown(&mut self) {
        self.look.clear();
        self.listed.clear();
        self.shown = None;
        self.shown_kept = None;
        self.other_clone = false;
    }

    /// What the page shows for it, while it waits for a yes.
    fn for_page(&self) -> Option<McpShown> {
        let now = self.shown_kept.as_ref().filter(|_| !self.look.is_empty())?;
        Some(McpShown {
            look: self.look.clone(),
            now: now.view.clone(),
            was: self.kept.as_ref().map(|k| k.view.clone()),
            changes: self
                .kept
                .as_ref()
                .map(|k| k.changes(now))
                .unwrap_or_default(),
            was_unknown: self.kept.is_none() && (self.refused || !self.approved.is_empty()),
            other_clone: self.other_clone,
            more: 0,
        })
    }

    /// Why one it doesn't cover is left out: what differs from the nearest
    /// one it knows.
    fn why(&self, print: &Print) -> String {
        let known = if self.approved.is_empty() {
            &self.listed
        } else {
            &self.approved
        };
        let nearest = known
            .iter()
            .map(|k| k.unlike(print))
            .min_by_key(|files| files.len());
        match nearest {
            Some(files) if !self.approved.is_empty() || !self.listed.contains(print) => {
                om::config_changed(&files)
            }
            _ => om::APPROVE_AGAIN_WHY.into(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
struct Record {
    /// By repository and server.
    known: BTreeMap<String, Known>,
    /// An earlier record was lost: what was approved in Claude Code is
    /// asked again, not recorded by itself.
    ask_all: bool,
    /// The last approvals, newest first.
    #[serde(default)]
    approvals: Vec<Approval>,
    /// For [`Kept`]'s hashes.
    #[serde(default)]
    salt: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
struct Approval {
    #[serde(flatten)]
    what: McpApproval,
    /// The person was notified, or did it on this machine.
    told: bool,
}

impl Record {
    fn approved(&mut self, key: &str, from: ApprovedFrom) {
        let (repo, server) = key.split_once('\n').unwrap_or(("", key));
        let what = McpApproval {
            server: server.into(),
            repo: repo.into(),
            at: now_ms(),
            from,
        };
        let told = from != ApprovedFrom::Page;
        self.approvals.insert(0, Approval { what, told });
        self.approvals.truncate(shown::APPROVALS_MAX);
    }
}

/// The last servers approved on this machine, newest first.
pub fn approvals() -> Vec<McpApproval> {
    let all = load_record().unwrap_or_default().approvals;
    all.into_iter().map(|a| a.what).collect()
}

/// Tells the person once about each yes that came from the page.
pub fn tell_approvals(tell: &dyn Fn(&McpApproval)) {
    let untold = |r: &Record| r.approvals.iter().any(|a| !a.told);
    if !load_record().as_ref().is_some_and(untold) {
        return;
    }
    let mut new = Vec::new();
    let marked = change_record(|r| {
        for a in r.approvals.iter_mut().filter(|a| !a.told) {
            a.told = true;
            new.push(a.what.clone());
        }
    });
    if marked.is_ok() {
        new.iter().for_each(tell);
    }
}

/// A notification's title and body for a yes from the page: what, for which
/// repository, and how to undo it.
pub fn approval_words(a: &McpApproval) -> (String, String) {
    (
        format!("Runs here can start {}", a.server),
        format!(
            "Approved {} for {}. To undo it, turn it off in this machine's settings, or run: {}",
            a.from.word(),
            a.repo,
            undo(a)
        ),
    )
}

fn undo(a: &McpApproval) -> String {
    format!("coderhelm settings mcp off {} --repo {}", a.server, a.repo)
}

/// The last approvals for `coderhelm status`.
pub fn approval_lines(all: &[McpApproval]) -> Vec<String> {
    use chrono::TimeZone;
    all.iter()
        .map(|a| {
            let at = chrono::Local.timestamp_millis_opt(a.at).single();
            let at = at.map_or(String::new(), |t| {
                t.format(", %b %-d at %-I:%M %p").to_string()
            });
            format!(
                "Approved: {} for {}, {}{at}. Undo: {}",
                a.server,
                a.repo,
                a.from.word(),
                undo(a)
            )
        })
        .collect()
}

/// The record; `None` when it is there and doesn't read. A machine without
/// one has an empty record.
fn load_record() -> Option<Record> {
    match std::fs::read(bound_path()) {
        Ok(b) => serde_json::from_slice(&b).ok(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Some(Record::default()),
        Err(_) => None,
    }
}

/// Changes the record, one program at a time. One that didn't read starts
/// over, and asks.
fn change_record(f: impl FnOnce(&mut Record)) -> std::io::Result<()> {
    let lock = home::state_dir().join("mcp-bound.lock");
    let _turn = crate::signin::take_at(&lock, Duration::from_secs(10))?
        .ok_or_else(|| std::io::Error::other("another command is changing it"))?;
    let mut r = load_record().unwrap_or(Record {
        ask_all: true,
        ..Default::default()
    });
    f(&mut r);
    let bytes = serde_json::to_vec(&r).map_err(std::io::Error::other)?;
    home::write_private(&bound_path(), &bytes)
}

/// The person's choice in CoderHelm that covers `e`.
fn choice_of<'a>(e: &Entry, choices: &'a [McpChoice]) -> Option<&'a McpChoice> {
    om::choice_for(choices, &e.name, e.scope, &e.repo)
}

/// The person's yes stands: approved in Claude Code or turned on in
/// CoderHelm, and not turned off in CoderHelm.
fn said_yes(e: &Entry, choices: &[McpChoice]) -> bool {
    may_start(e, choices) && choice_of(e, choices).is_none_or(|c| c.on)
}

/// Every file that says what the person approved reads, or isn't there.
/// While one doesn't, what they approved isn't known.
fn approvals_read(pc: &PersonClaude, dir: &Path) -> bool {
    let local = dir.join(".claude");
    [
        pc.json.clone(),
        pc.dir.join("settings.json"),
        local.join("settings.json"),
        local.join("settings.local.json"),
    ]
    .iter()
    .all(|p| read_json_why(p, 32 << 20).1.is_none())
}

/// The person turned `name` off in their own files outside the clone.
fn person_says_no(pc: &PersonClaude, dir: &Path, name: &str) -> bool {
    let cj = claude_json(pc);
    let settings = read_json(&pc.dir.join("settings.json"), 1 << 20);
    approval(name, &[project_entry(&cj, dir), &settings], &[]) == Some(false)
}

/// The repository's own settings turn `name` off in this clone as it is
/// now: that says nothing about the person's yes.
fn repository_says_no(dir: &Path, name: &str) -> bool {
    let shared = read_json(&dir.join(".claude").join("settings.json"), 1 << 20);
    names_of(&shared["disabledMcpjsonServers"])
        .iter()
        .any(|n| n == name)
}

fn person_env(k: &str) -> Option<String> {
    std::env::var(k).ok()
}

/// Now, as [`record_unapproved`] takes it.
pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// [`record_listed`] for a server that doesn't show what it lists.
#[cfg(test)]
pub fn record_unapproved(
    pc: &PersonClaude,
    clones: &[(String, PathBuf)],
    choices: &[McpChoice],
    asked: i64,
) -> std::io::Result<()> {
    record_listed(pc, clones, choices, asked, false)
}

/// Records every repository server that is not approved now, and once each
/// one approved in Claude Code. `choices` must be what the server just
/// answered to a question asked at `asked` ([`now_ms`]): an older answer
/// could call one unapproved that the person has turned on since.
///
/// With `shows` the page shows what a server would start before the person
/// says yes ([`Known::shown`]): a changed one is listed too, a yes is for
/// the one shown, and it is taken here once, while the server is still as
/// it was shown.
pub fn record_listed(
    pc: &PersonClaude,
    clones: &[(String, PathBuf)],
    choices: &[McpChoice],
    asked: i64,
    shows: bool,
) -> std::io::Result<()> {
    #[derive(Default)]
    struct Seen {
        listed: BTreeSet<Print>,
        merged: BTreeSet<Print>,
        /// Each clone's, in order.
        here: Vec<(Print, Kept)>,
        choice: Option<McpChoice>,
        yes: bool,
        /// The person turned it off, in CoderHelm or in their own files.
        no: bool,
        /// Off by the repository's settings, or its local settings aren't
        /// the person's any more: whether they still say yes isn't known.
        unsure: bool,
    }
    let auto = |key: &str, r: &Record| {
        let k = r.known.get(key);
        !r.ask_all && k.is_none_or(|k| k.approved.is_empty() && !k.refused)
    };
    let before = load_record().unwrap_or(Record {
        ask_all: true,
        ..Default::default()
    });
    let salt = if before.salt.is_empty() {
        new_look() + &new_look()
    } else {
        before.salt.clone()
    };
    let mut seen: BTreeMap<String, Seen> = BTreeMap::new();
    let mut unread: BTreeSet<String> = BTreeSet::new();
    for (repo, dir) in clones {
        if crate::copies::in_work(dir) {
            continue;
        }
        if !approvals_read(pc, dir) {
            unread.insert(repo.to_lowercase());
            continue;
        }
        let local = dir.join(".claude").join("settings.local.json").exists();
        let theirs = if local { theirs_alone(dir) } else { Some(true) };
        let Some(theirs) = theirs else {
            unread.insert(repo.to_lowercase());
            continue;
        };
        let roots = roots_of(clones, repo);
        for e in entries_with(pc, &[(repo.clone(), dir.clone())], &|_| theirs) {
            if e.scope != McpScope::Project {
                continue;
            }
            let key = bound_key(repo, &e.name);
            let s = seen.entry(key.clone()).or_default();
            let words = words_of(&e.config, &person_env);
            let print = fingerprint(&e.config, &words, dir, &roots);
            if shows {
                let kept = Kept::of(&e.config, &print.named(), &salt);
                s.here.push((print.clone(), kept));
                s.choice = choice_of(&e, choices).cloned();
            }
            if !said_yes(&e, choices) {
                if choice_of(&e, choices).is_some_and(|c| !c.on) || person_says_no(pc, dir, &e.name)
                {
                    s.no = true;
                } else if !theirs || repository_says_no(dir, &e.name) {
                    s.unsure = true;
                } else {
                    s.no |= e.approved == Some(false);
                }
                s.listed.insert(print);
                continue;
            }
            s.yes = true;
            if e.approved == Some(true) && auto(&key, &before) && as_merged(&words, dir, &roots) {
                s.merged.insert(print);
            }
        }
    }
    change_record(|r| {
        if r.salt.is_empty() {
            r.salt = salt;
        }
        for (key, s) in seen {
            let repo = key.split('\n').next().unwrap_or_default();
            if unread.contains(repo) || r.known.get(&key).is_some_and(|k| k.yes_at >= asked) {
                continue;
            }
            let auto = auto(&key, r);
            let mut k = r.known.get(&key).cloned().unwrap_or_default();
            let mut from = None;
            if shows && s.yes && k.chosen(s.choice.as_ref()) {
                // Their yes, while it is still for what is here.
                let covered = |p: &Print| match &k.shown {
                    Some(one) => one == p,
                    None => k.listed.contains(p),
                };
                let taken: Vec<&(Print, Kept)> =
                    s.here.iter().filter(|(p, _)| covered(p)).collect();
                if let Some((_, kept)) = taken.first() {
                    k.approved = taken.iter().map(|(p, _)| p.clone()).collect();
                    k.kept = Some(kept.clone());
                    k.refused = false;
                    // An answer from before this one can't take it back.
                    k.yes_at = asked - 1;
                    from = Some(ApprovedFrom::Page);
                }
                k.nothing_shown();
            }
            if !shows && !s.listed.is_empty() && (k.listed != s.listed || k.look.is_empty()) {
                k.listed = s.listed;
                k.look = new_look();
                k.shown = None;
                k.shown_kept = None;
            }
            if !s.yes && (s.no || (!s.unsure && !k.approved.is_empty())) {
                k.refused = true;
                k.approved.clear();
            } else if auto && !s.merged.is_empty() && from.is_none() {
                k.approved = s.merged;
                from = Some(ApprovedFrom::ClaudeCode);
            }
            if shows {
                show(&mut k, &s.here, s.yes);
            }
            if let Some(from) = from {
                r.approved(&key, from);
            }
            if k != Known::default() {
                r.known.insert(key, k);
            }
        }
    })
}

/// Sets what the page shows of a server: nothing while a clone has it as
/// approved, else the first clone's. The look changes only with it.
fn show(k: &mut Known, here: &[(Print, Kept)], on: bool) {
    if on {
        if let Some((_, kept)) = here.iter().find(|(p, _)| k.approved.contains(p)) {
            // Kept now when an older runner took the yes.
            k.kept = Some(kept.clone());
            k.nothing_shown();
            return;
        }
    }
    let Some((print, kept)) = here.first() else {
        return;
    };
    k.other_clone = here.iter().any(|(p, _)| p != print);
    k.listed = here.iter().map(|(p, _)| p.clone()).collect();
    k.shown_kept = Some(kept.clone());
    if k.shown.as_ref() != Some(print) || k.look.is_empty() {
        k.shown = Some(print.clone());
        k.look = new_look();
    }
}

fn new_look() -> String {
    format!("{:016x}", rand::random::<u64>())
}

/// What a yes given on this machine would approve, read once: what the
/// person is shown is what [`Versions::approve`] records.
#[derive(Default)]
pub struct Versions(BTreeMap<String, Vec<Version>>);

/// One way a repository's server is written, and the clones that have it.
struct Version {
    print: Print,
    config: Value,
    dirs: Vec<PathBuf>,
}

impl Versions {
    /// The repositories' servers that `choices` turn on, as they are in the
    /// person's clones now.
    fn of(pc: &PersonClaude, clones: &[(String, PathBuf)], choices: &[McpChoice]) -> Versions {
        let mut now: BTreeMap<String, Vec<Version>> = BTreeMap::new();
        for (repo, dir) in clones {
            if crate::copies::in_work(dir) {
                continue;
            }
            let roots = roots_of(clones, repo);
            for e in entries(pc, &[(repo.clone(), dir.clone())]) {
                let yes = choice_of(&e, choices).is_some_and(|c| c.on);
                if e.scope != McpScope::Project || !yes {
                    continue;
                }
                let words = words_of(&e.config, &person_env);
                let print = fingerprint(&e.config, &words, dir, &roots);
                let all = now.entry(bound_key(repo, &e.name)).or_default();
                match all.iter_mut().find(|v| v.print == print) {
                    Some(v) => v.dirs.push(dir.clone()),
                    None => all.push(Version {
                        print,
                        config: e.config,
                        dirs: vec![dir.clone()],
                    }),
                }
            }
        }
        Versions(now)
    }

    /// Records the person's yes to all of these.
    fn approve(self) -> std::io::Result<()> {
        if self.0.is_empty() {
            return Ok(());
        }
        change_record(|r| {
            if r.salt.is_empty() {
                r.salt = new_look() + &new_look();
            }
            for (key, here) in self.0 {
                r.approved(&key, ApprovedFrom::Terminal);
                let salt = r.salt.clone();
                let k = r.known.entry(key).or_default();
                k.nothing_shown();
                k.refused = false;
                k.kept = here
                    .first()
                    .map(|v| Kept::of(&v.config, &v.print.named(), &salt));
                k.approved = here.into_iter().map(|v| v.print).collect();
                k.yes_at = now_ms();
            }
        })
    }
}

/// What a run here would start of one server, each different version, for
/// the person to read before their yes.
fn version_words(key: &str, all: &[Version]) -> String {
    let key = shown::marked(key);
    let (repo, server) = key.split_once('\n').unwrap_or(("", &key));
    let mut out = if let [_] = all {
        vec![format!("Runs here would start {server} for {repo}:")]
    } else {
        vec![format!(
            "{server} for {repo} differs between your clones. A yes is for all {} versions:",
            all.len()
        )]
    };
    for v in all {
        if all.len() > 1 {
            let dirs: Vec<String> = v.dirs.iter().map(|d| d.display().to_string()).collect();
            out.push(format!("  In {}:", dirs.join(" and ")));
            let files = all[0].print.unlike(&v.print);
            if !files.is_empty() {
                let files: Vec<String> = files.iter().map(|f| shown::printable(f)).collect();
                out.push(format!("    Differs in {}", files.join(", ")));
            }
        }
        let view = Kept::view_of(&v.config, &v.print.named());
        out.extend(view.lines().into_iter().map(|l| format!("    {l}")));
    }
    out.join("\n")
}

/// Before a yes given on this machine is saved: `agree` is given what each
/// repository's server would start, and a no takes its choice out of
/// `choices`. What comes back is what [`keep_yes`] records.
pub fn before_yes(
    clones: &[(String, PathBuf)],
    choices: &mut Vec<McpChoice>,
    agree: &mut dyn FnMut(&str) -> bool,
) -> Versions {
    before_yes_at(&PersonClaude::current(), clones, choices, agree)
}

fn before_yes_at(
    pc: &PersonClaude,
    clones: &[(String, PathBuf)],
    choices: &mut Vec<McpChoice>,
    agree: &mut dyn FnMut(&str) -> bool,
) -> Versions {
    let mut v = Versions::of(pc, clones, choices);
    v.0.retain(|key, all| {
        let yes = agree(&version_words(key, all));
        if !yes {
            choices.retain(|c| bound_key(&c.repo, &c.server) != *key);
        }
        yes
    });
    v
}

/// The person said yes on this machine to the servers `choices` turned on
/// for a repository: recorded as they are in the person's clones now.
#[cfg(test)]
fn record_yes(
    pc: &PersonClaude,
    clones: &[(String, PathBuf)],
    choices: &[McpChoice],
) -> std::io::Result<()> {
    Versions::of(pc, clones, choices).approve()
}

/// Every server here, by name and place, without asking any for its tools.
fn servers_here(pc: &PersonClaude, clones: &[(String, PathBuf)]) -> Vec<OwnServer> {
    entries(pc, clones)
        .iter()
        .map(|e| server_of(e, None, &[], &e.repo))
        .collect()
}

/// `Err` when the server gave back these choices without their repository:
/// one from before it knew them.
fn kept_by_server(sent: &[McpChoice], saved: &[McpChoice]) -> Result<(), String> {
    let lost = |c: &&McpChoice| !c.repo.is_empty() && !saved.iter().any(|s| s.same_as(c));
    match sent.iter().find(lost) {
        Some(c) => Err(format!("Your CoderHelm doesn't know choices for one repository yet, so the one for {} can't be kept. Try again once CoderHelm is updated.", c.shown())),
        None => Ok(()),
    }
}

/// Records what these choices turned on, as the server `saved` them, and
/// says so when it couldn't.
pub fn keep_yes(shown: Versions, choices: &[McpChoice], saved: &[McpChoice]) -> Result<(), String> {
    kept_by_server(choices, saved)?;
    shown.approve().map_err(|e| {
        format!("Your approval couldn't be kept on this machine ({e}), so runs leave out a server that came with a repo until you turn it on again.")
    })
}

/// [`left_out`], for a list in a terminal. What can be recorded by itself
/// is, first, unless this terminal has another Claude folder than the
/// background service.
pub fn waiting(
    pc: &PersonClaude,
    clones: &[(String, PathBuf)],
    choices: &[McpChoice],
    asked: i64,
    shows: bool,
) -> BTreeMap<String, String> {
    let real = |p: &Path| std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
    let service = PersonClaude::recorded();
    if real(&pc.dir) == real(&service.dir) && real(&pc.json) == real(&service.json) {
        let _ = record_listed(pc, clones, choices, asked, shows);
    }
    left_out(pc, clones, choices)
}

/// The repositories' servers that are on and that no clone here has as the
/// person approved them, by repository and server ([`left_out_of`]), each
/// with why.
pub fn left_out(
    pc: &PersonClaude,
    clones: &[(String, PathBuf)],
    choices: &[McpChoice],
) -> BTreeMap<String, String> {
    let known = load_record().unwrap_or_default().known;
    // Why, or `None` once a clone has it.
    let mut found: BTreeMap<String, Option<String>> = BTreeMap::new();
    for (repo, dir) in clones {
        let roots = roots_of(clones, repo);
        for e in entries(pc, &[(repo.clone(), dir.clone())]) {
            if e.scope != McpScope::Project || !said_yes(&e, choices) {
                continue;
            }
            let print = fingerprint(&e.config, &words_of(&e.config, &person_env), dir, &roots);
            let key = bound_key(repo, &e.name);
            let k = known.get(&key).cloned().unwrap_or_default();
            let why = (!k.covers(&print, choice_of(&e, choices))).then(|| k.why(&print));
            let at = found.entry(key).or_insert_with(|| why.clone());
            if why.is_none() {
                *at = None;
            }
        }
    }
    found
        .into_iter()
        .filter_map(|(key, why)| Some((key, why?)))
        .collect()
}

/// Why runs leave `s` out, from [`left_out`].
pub fn left_out_of<'a>(s: &OwnServer, out: &'a BTreeMap<String, String>) -> Option<&'a String> {
    (s.scope == McpScope::Project)
        .then(|| out.get(&bound_key(&s.repo, &s.name)))
        .flatten()
}

/// Says in a listing which of the repositories' servers runs leave out, and
/// which look each one has, or with `shows` what each would start.
pub fn mark(inv: &mut OwnMcpInventory, out: &BTreeMap<String, String>, shows: bool) {
    let known = load_record().unwrap_or_default().known;
    if shows {
        inv.approved = approvals();
    }
    for s in &mut inv.servers {
        if s.scope == McpScope::Project {
            s.left_out = left_out_of(s, out).cloned().unwrap_or_default();
            let k = known.get(&bound_key(&s.repo, &s.name));
            if shows {
                s.shown = k.and_then(Known::for_page).map(Box::new);
            } else {
                s.look = k.map(|k| k.look.clone()).unwrap_or_default();
            }
        }
    }
}

/// Whether a server and the files it names are, in this clone, what its
/// default branch has: the same as there, or as in the commit checked out
/// when that is merged. Not sure means no: one git doesn't have, one behind
/// a link or by another spelling.
fn as_merged(words: &[Word], dir: &Path, roots: &[PathBuf]) -> bool {
    let is = |args: &[&str]| crate::git::out(dir, args).is_ok();
    let main = [
        "refs/remotes/origin/HEAD",
        "refs/remotes/origin/main",
        "refs/remotes/origin/master",
    ]
    .into_iter()
    .find(|r| is(&["rev-parse", "--verify", "-q", &format!("{r}^{{commit}}")]));
    let (Some(main), Ok(real)) = (main, std::fs::canonicalize(dir)) else {
        return false;
    };
    let named = named_files(words, dir, roots);
    let mut rels = vec![PathBuf::from(".mcp.json")];
    for (name, _, _) in named {
        match plain_path(&dir.join(name)).strip_prefix(dir) {
            Ok(rel) if rel.as_os_str().is_empty() => {}
            Ok(rel) => rels.push(rel.to_path_buf()),
            Err(_) => return false,
        }
    }
    let same_in = |commit: &str| {
        rels.iter().all(|rel| {
            let path = dir.join(rel);
            let object = format!("{commit}:./{}", rel.to_string_lossy());
            if std::fs::symlink_metadata(&path).is_err() {
                return !is(&["cat-file", "-e", &object]);
            }
            if std::fs::canonicalize(&path).ok() != Some(real.join(rel)) {
                return false;
            }
            if path.is_dir() {
                return is(&["cat-file", "-e", &format!("{object}^{{tree}}")]);
            }
            let theirs = crate::git::out_bytes(dir, &["cat-file", "blob", &object]).ok();
            theirs.is_some() && theirs == std::fs::read(&path).ok()
        })
    };
    same_in(main) || (is(&["merge-base", "--is-ancestor", "HEAD", main]) && same_in("HEAD"))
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

/// What a server's command, arguments and environment say, as written and
/// with its variables filled in from `env`.
#[derive(Clone)]
struct Word {
    text: String,
    /// Holds a variable's value: only the files it leads to count, and it
    /// is never shown.
    filled: bool,
}

/// The [`Word`]s of a server's config.
fn words_of(config: &Value, env: &dyn Fn(&str) -> Option<String>) -> Vec<Word> {
    let args = config["args"].as_array().into_iter().flatten();
    let vars = config["env"].as_object().into_iter();
    let mut out = Vec::new();
    for word in std::iter::once(&config["command"])
        .chain(args)
        .chain(vars.flat_map(|m| m.values()))
        .filter_map(Value::as_str)
    {
        out.push(Word {
            text: word.to_string(),
            filled: false,
        });
        if let Some(text) = expand(word, env).ok().filter(|f| f != word) {
            out.push(Word { text, filled: true });
        }
    }
    out
}

/// The repository's files these words name (`x.js`, `./x.js`,
/// `--config=x.js`, `sh -c "node x.js"`), as found from `tree`, the folder
/// the server starts in: each name, and the file it leads to, wherever that
/// is. `./server` is also `server.js` or `server/index.js`, as a program
/// that loads it would find it. The third says whether the name may be
/// shown.
fn named_files(
    words: &[Word],
    tree: &Path,
    roots: &[PathBuf],
) -> Vec<(String, Option<PathBuf>, bool)> {
    let mut roots: Vec<PathBuf> = roots.to_vec();
    roots.push(tree.to_path_buf());
    let real: Vec<PathBuf> = roots
        .iter()
        .filter_map(|r| std::fs::canonicalize(r).ok())
        .collect();
    let mut out = Vec::new();
    // A name counts once, by the words as written first: what a variable
    // holds, or doesn't, changes nothing about the rest of its word.
    let mut seen: BTreeSet<String> = BTreeSet::new();
    let (raw, filled): (Vec<&Word>, Vec<&Word>) = words.iter().partition(|w| !w.filled);
    for Word { text: word, filled } in raw.into_iter().chain(filled) {
        let shown = !filled;
        // The whole word, what follows its first `=`, and each piece of a
        // command line or a list.
        let after = word.split_once('=').map(|(_, v)| v);
        let pieces = word.split(|c: char| c.is_whitespace() || "=:,;|&<>()'\"`".contains(c));
        let names: BTreeSet<&str> = std::iter::once(word.as_str())
            .chain(after)
            .chain(pieces)
            .collect();
        for name in names.into_iter().filter(|n| !n.is_empty()) {
            if seen.contains(name) {
                continue;
            }
            let path = tree.join(name);
            let leads_to = std::fs::canonicalize(&path).ok();
            let ours = roots.iter().any(|r| plain_path(&path).starts_with(r))
                || leads_to
                    .as_ref()
                    .is_some_and(|p| real.iter().any(|r| p.starts_with(r)));
            if !ours {
                continue;
            }
            let bare = name.trim_end_matches('/');
            let with = |ends: &[&str]| -> Vec<String> {
                ends.iter().map(|x| format!("{bare}{x}")).collect()
            };
            let mut more = Vec::new();
            // A program tries the endings before the folder.
            if leads_to
                .as_ref()
                .is_none_or(|p| p.is_dir() && !real.contains(p))
            {
                more = with(&[".js", ".mjs", ".cjs", ".ts", ".json", ".node", ".py"]);
            }
            if !more.is_empty() && leads_to.is_some() {
                more.extend(with(&[
                    "/package.json",
                    "/index.js",
                    "/index.mjs",
                    "/index.cjs",
                    "/index.ts",
                    "/index.json",
                    "/index.node",
                    "/__main__.py",
                ]));
            }
            if shown || leads_to.is_some() {
                seen.insert(name.to_string());
                out.push((name.to_string(), leads_to, shown));
            }
            for name in more {
                if let Ok(p) = std::fs::canonicalize(tree.join(&name)) {
                    if seen.insert(name.clone()) {
                        out.push((name, Some(p), shown));
                    }
                }
            }
        }
    }
    out
}

/// A file's path in the repository; elsewhere, only its name.
fn label_of(path: &Path, tree: &Path, roots: &[PathBuf]) -> String {
    let path = plain_path(path);
    let mut tops = std::iter::once(tree).chain(roots.iter().map(PathBuf::as_path));
    let label = match tops.find_map(|t| path.strip_prefix(t).ok()) {
        Some(p) => p.to_string_lossy().to_string(),
        None => path
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_default(),
    };
    label
        .chars()
        .filter(|c| !c.is_control())
        .take(200)
        .collect()
}

/// What a server would start: its whole config, and the contents of each
/// repository file it names ([`words_of`], [`named_files`]). Files those
/// files load in turn are not covered.
fn fingerprint(config: &Value, words: &[Word], tree: &Path, roots: &[PathBuf]) -> Print {
    let of = |b: &[u8]| hex::encode(Sha256::digest(b));
    let mut h = Sha256::new();
    let mut add = |b: &[u8]| {
        h.update((b.len() as u64).to_le_bytes());
        h.update(b);
    };
    add(config.to_string().as_bytes());
    let mut files = BTreeMap::from([(".mcp.json".to_string(), of(config.to_string().as_bytes()))]);
    for (name, leads_to, shown) in named_files(words, tree, roots) {
        // Read through the path found, and only an ordinary file.
        let bytes = leads_to
            .filter(|p| p.is_file())
            .and_then(|p| std::fs::read(p).ok());
        add(name.as_bytes());
        add(if bytes.is_some() { b"file" } else { b"none" });
        if let Some(b) = &bytes {
            let label = if shown {
                label_of(&tree.join(&name), tree, roots)
            } else {
                "a file it names".to_string()
            };
            // Files with one label count together.
            let sum = files.remove(&label).unwrap_or_default() + &of(b);
            files.insert(label, sum);
        }
        add(&bytes.unwrap_or_default());
    }
    Print {
        all: hex::encode(h.finalize()),
        files,
    }
}

/// Whether the runner may start a server to ask for its tools: a project
/// server (the repository's `.mcp.json`, which anyone with write access can
/// change) only once the person approved it in Claude Code or turned it on
/// in CoderHelm. A run also checks the config against its yes
/// ([`record_unapproved`]).
pub fn may_start(e: &Entry, choices: &[McpChoice]) -> bool {
    e.scope != McpScope::Project
        || e.approved == Some(true)
        || choice_of(e, choices).is_some_and(|c| c.on)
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
        ..Default::default()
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
        state: state_of(e),
        left_out: String::new(),
        look: String::new(),
        shown: None,
    }
}

/// How the person's remote servers did in this machine's last round with
/// each: `ok`, `auth` (it needed a sign-in) or `down`.
fn last_states_path() -> PathBuf {
    home::state_dir().join("mcp-states.json")
}

fn last_states() -> BTreeMap<String, String> {
    std::fs::read(last_states_path())
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default()
}

/// What keeps a server from working just now, from its last round here. One
/// that signs in through Claude Code needs it until a round had it.
fn state_of(e: &Entry) -> Option<McpState> {
    if transport(&e.config) == McpTransport::Stdio {
        return None;
    }
    match last_states().get(&cache_key(e)).map(String::as_str) {
        Some("ok") => None,
        Some("down") => Some(McpState::Unreachable),
        Some(_) => Some(McpState::NeedsSignIn),
        None => signs_in(&e.config).then_some(McpState::NeedsSignIn),
    }
}

/// Keeps how a round's remote servers did (`failed`: each server that
/// didn't connect, with Claude Code's word for it).
pub fn keep_states(servers: &[OwnServer], failed: &BTreeMap<String, String>) {
    let mut all = last_states();
    let before = all.clone();
    for s in servers {
        if s.transport == McpTransport::Stdio || s.scope == McpScope::Account {
            continue;
        }
        let word = match failed.get(&s.name).map(String::as_str) {
            None => "ok",
            Some(w) if w.contains("auth") => "auth",
            Some(w) if w.contains("fail") => "down",
            Some(_) => continue,
        };
        let mine = matches!(s.scope, McpScope::Project | McpScope::Local);
        let repo = if mine { s.repo.as_str() } else { "" };
        all.insert(
            format!("{}:{repo}:{}", s.scope.word(), s.name),
            word.to_string(),
        );
    }
    if all != before && all.len() <= 200 {
        if let Ok(b) = serde_json::to_vec(&all) {
            let _ = home::write_private(&last_states_path(), &b);
        }
    }
}

// ── Signing in to a server for runs ─────────────────────────────────

/// The server `coderhelm settings mcp signin <name>` means, among those
/// here. `Err`: what to do instead.
fn to_sign_in<'a>(
    here: &'a [Entry],
    name: &str,
    repo: Option<&str>,
    on: &dyn Fn(&Entry) -> bool,
) -> Result<&'a Entry, String> {
    let named: Vec<&Entry> = here
        .iter()
        .filter(|e| e.name == name)
        .filter(|e| {
            repo.is_none_or(|r| e.scope == McpScope::Project && e.repo.eq_ignore_ascii_case(r))
        })
        .collect();
    if named.is_empty() {
        return Err(format!(
            "No server named {name} was found on this machine. See them all: coderhelm settings mcp"
        ));
    }
    let signs: Vec<&&Entry> = named.iter().filter(|e| signs_in(&e.config)).collect();
    if signs.is_empty() {
        return Err(format!(
            "{name} has no sign-in of its own: runs use it with the settings it has."
        ));
    }
    let ready: Vec<&&&Entry> = signs.iter().filter(|e| on(e)).collect();
    let flag = |e: &Entry| match e.scope {
        McpScope::Project => format!(" --repo {}", e.repo),
        _ => String::new(),
    };
    match ready[..] {
        [one] => Ok(one),
        [] => Err(format!(
            "{name} is off in runs. Turn it on first: coderhelm settings mcp on {name}{}",
            flag(signs[0])
        )),
        // The person's own server is the one its name alone means.
        [first, ..] if first.scope != McpScope::Project => Ok(first),
        _ => Err(format!(
            "More than one repository has a server named {name}. Sign in to the one you mean:\n{}",
            ready
                .iter()
                .map(|e| format!("  coderhelm settings mcp signin {name}{}", flag(e)))
                .collect::<Vec<_>>()
                .join("\n")
        )),
    }
}

/// Signs `e` in for runs: `claude mcp login` in the runs' own Claude
/// folder, for the server exactly as a round gets it, since Claude Code
/// keeps a sign-in by a server's name and settings. The server stays in a
/// folder of its own there, where no round starts: removing it would
/// remove its sign-in. `claude` runs one command in a folder.
fn sign_in(
    e: &Entry,
    env: &dyn Fn(&str) -> Option<String>,
    claude: &dyn Fn(&Path, &[&str]) -> bool,
) -> Result<(), String> {
    let entry = run_entry(&e.config, env)
        .map_err(|var| format!("{} needs {var}, which isn't set here.", e.name))?;
    let word = hex::encode(Sha256::digest(cache_key(e).as_bytes()));
    let dir = home::state_dir().join("mcp-signin").join(&word[..16]);
    home::private_dir(&dir).map_err(|x| format!("{} can't be made: {x}", dir.display()))?;
    let runs = claude_json(&PersonClaude::in_dir(&home::claude_dir()));
    let there = runs["projects"]
        .as_object()
        .into_iter()
        .flatten()
        .any(|(at, p)| at.ends_with(&word[..16]) && p["mcpServers"][&e.name] == entry);
    if !there {
        claude(&dir, &["mcp", "remove", &e.name, "--scope", "local"]);
        let text = entry.to_string();
        if !claude(
            &dir,
            &["mcp", "add-json", &e.name, &text, "--scope", "local"],
        ) {
            return Err(format!("Claude Code didn't take {}'s settings.", e.name));
        }
    }
    if !claude(&dir, &["mcp", "login", &e.name]) {
        return Err(format!("The sign-in to {} didn't finish.", e.name));
    }
    let mut all = last_states();
    all.insert(cache_key(e), "ok".into());
    if let Ok(b) = serde_json::to_vec(&all) {
        let _ = home::write_private(&last_states_path(), &b);
    }
    Ok(())
}

/// [`sign_in`] with this machine's Claude Code, in this terminal.
fn sign_in_here(e: &Entry) -> Result<(), String> {
    let bin = crate::claude::bin().ok_or("Claude Code isn't on this machine yet.")?;
    if crate::term::stdio().is_none() {
        return Err("A sign-in needs a terminal: run this command in one.".into());
    }
    sign_in(e, &|k| std::env::var(k).ok(), &|dir, args| {
        let mut c = Command::new(&bin);
        c.args(args)
            .env("CLAUDE_CONFIG_DIR", home::claude_dir())
            .current_dir(dir);
        // Only the sign-in itself talks to the person.
        match (args.get(1) == Some(&"login"), crate::term::stdio()) {
            (true, Some((i, o, e))) => c.stdin(i).stdout(o).stderr(e),
            _ => c
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null()),
        };
        c.status().is_ok_and(|s| s.success())
    })
}

/// The servers that are on and need a sign-in before a run can use them.
pub fn need_sign_in(
    inv: &OwnMcpInventory,
    choices: &[McpChoice],
    policy: &OwnMcpPolicy,
) -> Vec<OwnServer> {
    let needs = |s: &&OwnServer| {
        s.scope != McpScope::Account
            && s.state == Some(McpState::NeedsSignIn)
            && om::decide(s, choices, policy).0
    };
    inv.servers.iter().filter(needs).cloned().collect()
}

/// Signs in the server a list shows as `s`.
pub fn sign_in_listed(clones: &[(String, PathBuf)], s: &OwnServer) -> Result<(), String> {
    let here = entries(&PersonClaude::current(), clones);
    let e = here
        .iter()
        .find(|e| e.name == s.name && e.scope == s.scope && e.repo == s.repo)
        .ok_or_else(|| format!("{} isn't on this machine any more.", s.name))?;
    sign_in_here(e)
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
    /// claude.ai couldn't reach it: it may be connected all the same.
    #[serde(default)]
    pub unreachable: bool,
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
        out.push(Connector {
            label,
            connected,
            unreachable: st.contains("fail") || st.contains("unreachable"),
        });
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
        unreachable: c.unreachable,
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
        state: match (c.unreachable, c.connected) {
            (true, _) => Some(McpState::Unreachable),
            (_, false) => Some(McpState::NotConnected),
            _ => None,
        },
        left_out: String::new(),
        look: String::new(),
        shown: None,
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
    let state = crate::project::LocalState::load();
    for (repo, p) in chosen.iter().chain(&state.chosen) {
        if !p.clone.is_empty() {
            add(repo, crate::project::unlabel(&p.clone));
        }
    }
    // Links keep the folder as it is shown (`~/code/checkout`).
    for (repo, dir) in crate::project::Links::load().links {
        add(&repo, crate::project::unlabel(&dir));
    }
    for r in state.found.repos {
        for c in r.clones.iter().filter(|c| !c.gone).take(2) {
            add(&r.repo, crate::project::unlabel(&c.path));
        }
    }
    out
}

/// What this machine has, for Your machine: every server, with its
/// default. Listings are cached for hours, so a check-in starts no server
/// it already asked; with `now`, for a person who is looking at the list,
/// the connectors are listed again.
pub fn inventory(
    clones: &[(String, PathBuf)],
    safe: &[String],
    policy: &OwnMcpPolicy,
    now: bool,
    owner_answers: bool,
) -> OwnMcpInventory {
    let age = if now { 0 } else { CACHE_SECS };
    let account = connectors(age, &|| list_connectors(CONNECTOR_WAIT)).unwrap_or_default();
    let mut inv = inventory_at(
        &PersonClaude::current(),
        clones,
        safe,
        policy,
        &account,
        &|c| list_tools(c, LIST_WAIT),
    );
    if !owner_answers {
        inv.servers.iter_mut().for_each(om::with_older_server);
    }
    inv
}

/// A line for each server that was on before the defaults changed and is
/// off now: what, why, and the step that turns it on.
pub fn went_off_lines(
    inv: &OwnMcpInventory,
    were_on: &[String],
    choices: &[McpChoice],
    policy: &OwnMcpPolicy,
) -> Vec<String> {
    om::went_off(&inv.servers, were_on, choices, policy)
        .into_iter()
        .map(|(s, why)| {
            format!(
                "MCP server {} was on and is off now ({}): {why}. Turn it on: coderhelm settings mcp on {}{}",
                s.shown(),
                s.where_word(),
                s.name,
                match s.scope {
                    McpScope::Project => format!(" --repo {}", s.repo),
                    _ => String::new(),
                }
            )
        })
        .collect()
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

/// Claude Code's own tools for a server's resources.
const RESOURCE_TOOLS: [&str; 3] = [
    "ListMcpResourcesTool",
    "ReadMcpResourceTool",
    "ReadMcpResourceDirTool",
];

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
#[derive(Clone)]
struct Checked {
    name: String,
    config: Value,
    words: Vec<Word>,
    roots: Vec<PathBuf>,
    print: Print,
}

/// Only its name: its words hold the person's values.
impl std::fmt::Debug for Checked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Checked").field(&self.name).finish()
    }
}

impl ForRun {
    /// [`ForRun::args`] for a start in `tree` now: the round's setup or an
    /// earlier try may have changed a file a repository server runs, and
    /// such a server is taken out. Those taken out come second,
    /// each with why.
    pub fn args_now(&self, tree: &Path) -> (Vec<String>, Vec<(String, String)>) {
        let out: Vec<(String, String)> = self
            .checked
            .iter()
            .filter_map(|c| {
                let now = fingerprint(&c.config, &c.words, tree, &c.roots);
                (now != c.print)
                    .then(|| (c.name.clone(), om::changed_in_round(&c.print.unlike(&now))))
            })
            .collect();
        let (Some(file), false) = (&self.file, out.is_empty()) else {
            return (self.args(), out);
        };
        let mut v = read_json(file, 8 << 20);
        let Some(servers) = v["mcpServers"].as_object_mut() else {
            return (Vec::new(), out);
        };
        servers.retain(|name, _| !out.iter().any(|(n, _)| n == name));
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
        // A run uses a server's tools, never its resources.
        if let Some(d) = settings["permissions"]["deny"].as_array_mut() {
            d.extend(RESOURCE_TOOLS.iter().map(|t| json!(t)));
        }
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
    /// The ticket's assignee is this machine's owner.
    pub owners_ticket: bool,
    /// Only the machine's owner answers what a run asks, as the server
    /// says (`PersonState::owner_answers`).
    pub owner_answers: bool,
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
                if r.servers.len() >= om::RUN_MAX {
                    r.dropped.push(Dropped {
                        item: s.label.clone(),
                        why: too_many(),
                    });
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
    let known = load_record().unwrap_or_default().known;
    let copy = read_json(&input.tree.join(".mcp.json"), 8 << 20)["mcpServers"].clone();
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
            let words = words_of(&e.config, input.env);
            let roots = roots_of(&input.clones, input.repo);
            let print = fingerprint(&e.config, &words, input.tree, &roots);
            let k = known.get(&bound_key(input.repo, &e.name)).cloned();
            let k = k.unwrap_or_default();
            // The run's copy may have another config by the same name.
            let other = copy.get(&e.name).is_some_and(|c| *c != e.config);
            let why = if other {
                Some(om::config_changed(&[".mcp.json".into()]))
            } else if k.covers(&print, choice_of(&e, input.choices)) {
                None
            } else {
                Some(k.why(&print))
            };
            if let Some(why) = why {
                r.dropped.push(Dropped {
                    item: e.name.clone(),
                    why,
                });
                continue;
            }
            Some((print, words))
        } else {
            // They said yes here once and their own files don't say it now:
            // named, or a run would go without it and nobody would know.
            let k = known.get(&bound_key(input.repo, &e.name));
            let had = k.is_some_and(|k| !k.approved.is_empty() && !k.refused);
            if project && had && e.approved.is_none() {
                r.dropped.push(Dropped {
                    item: e.name.clone(),
                    why: om::APPROVE_AGAIN_WHY.into(),
                });
                continue;
            }
            None
        };
        let tools = if !project || yes {
            tools_for(&e, RUN_CACHE_SECS, lister)
        } else {
            None
        };
        let mut s = server_of(&e, tools, input.safe, input.repo);
        if !input.owner_answers {
            om::with_older_server(&mut s);
        }
        s.repo = if e.repo.is_empty() {
            input.repo.to_string()
        } else {
            e.repo.clone()
        };
        let (on, why) = om::decide(&s, input.choices, input.policy);
        if !on {
            // Off by its default is not news; off by the person's choice
            // is, and so is one they turned on by its name alone.
            if input.choices.iter().any(|c| {
                c.server == s.name && (c.repo.is_empty() || c.repo.eq_ignore_ascii_case(input.repo))
            }) {
                r.dropped.push(Dropped {
                    item: s.name.clone(),
                    why: why.clone(),
                });
            }
            continue;
        }
        // A remote server that signs in through Claude Code works once the
        // person signed it in for runs ([`sign_in`]); the run page says "needed a sign in" when they
        // haven't (`setup::Usage`).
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
        if r.servers.len() >= om::RUN_MAX {
            r.dropped.push(Dropped {
                item: s.name.clone(),
                why: too_many(),
            });
            continue;
        }
        let set = pairs(&e, &entry);
        // On by default only: one whose settings, filled in, look like
        // production is left out. The person's own yes stands, and the
        // round's production check speaks to it.
        let chosen = choice_of(&e, input.choices).is_some_and(|c| c.on);
        let risky = crate::prodguard::risks(&set, input.repo, input.safe);
        if let (false, Some(risk)) = (chosen, risky.first()) {
            r.dropped.push(Dropped {
                item: s.name.clone(),
                why: format!("{} {}", risk.name, om::PRODUCTION_WHY),
            });
            continue;
        }
        r.pairs.extend(set);
        if let Some((print, words)) = print {
            r.checked.push(Checked {
                name: s.name.clone(),
                config: e.config.clone(),
                words,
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
    let ticket = Ticket {
        owners: input.owners_ticket,
        choices: input.choices,
    };
    r.allow = om::tool_rules(&r.servers, input.always, input.repo, &ticket);
    r
}

fn too_many() -> String {
    format!(
        "a run takes at most {} of your MCP servers and connectors",
        om::RUN_MAX
    )
}

// ── `coderhelm settings mcp` ─────────────────────────────────────────

/// What a server that is on lacks just now, for a list; its reason says it
/// already for a connector.
pub fn state_word(s: &OwnServer) -> &'static str {
    match s.state {
        _ if s.scope == McpScope::Account => "",
        Some(McpState::NeedsSignIn) => " (needs a sign-in for runs)",
        Some(McpState::Unreachable) => " (couldn't be reached in its last run)",
        _ => "",
    }
}

/// The repository of a server that came with one, else nothing: two with one
/// name are two servers when their repositories differ.
pub fn repo_word(s: &OwnServer) -> &str {
    if s.scope == McpScope::Project {
        &s.repo
    } else {
        ""
    }
}

/// What `coderhelm settings mcp on <name>` turns on, from the servers here:
/// the repository named, else the person's own server, else the only
/// repository with one. `Err`: what to type instead.
fn to_turn_on(servers: &[OwnServer], name: &str, repo: Option<&str>) -> Result<McpChoice, String> {
    let mut choice = McpChoice {
        server: name.into(),
        on: true,
        ..Default::default()
    };
    let named = servers.iter().filter(|s| s.name == name);
    let mut repos: Vec<&str> = named.clone().map(repo_word).collect();
    repos.sort_unstable();
    repos.dedup();
    if let Some(r) = repo {
        let Some(r) = repos.iter().find(|x| x.eq_ignore_ascii_case(r)) else {
            return Err(format!("No server named {name} was found in {r}'s .mcp.json on this machine. Run coderhelm add in your clone, then this command again."));
        };
        choice.repo = r.to_string();
        return Ok(choice);
    }
    match repos[..] {
        [] | ["", ..] => {}
        [one] => choice.repo = one.into(),
        _ => {
            let lines: Vec<String> = repos
                .iter()
                .map(|r| format!("  coderhelm settings mcp on {name} --repo {r}"))
                .collect();
            return Err(format!(
                "{} repositories have a server named {name}. Turn on the one you mean:\n{}",
                repos.len(),
                lines.join("\n")
            ));
        }
    }
    Ok(choice)
}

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
    let mut seen: Vec<(&str, &str)> = Vec::new();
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
            let one = (s.name.as_str(), repo_word(s));
            if seen.contains(&one) {
                continue;
            }
            seen.push(one);
            let (on, why) = om::decide(s, choices, policy);
            let place = if s.scope == McpScope::Account {
                s.label.clone()
            } else {
                s.where_word()
            };
            out.push_str(&format!(
                "  {:<w$}  {:<3}  {}, {}{}\n",
                s.name,
                if on { "on" } else { "off" },
                place,
                why,
                if on { state_word(s) } else { "" },
            ));
        }
    }
    out
}

/// `coderhelm settings mcp [list | on <name> [--repo owner/name] | off
/// <name> [--repo owner/name] | reset <name> | signin <name> [--repo
/// owner/name]]`.
pub fn settings_cmd(args: &[String]) -> i32 {
    use crate::repos_cli::{connected, print_json, said};
    let json_out = args.iter().any(|a| a == "--json");
    let mut repo: Option<String> = None;
    let mut w: Vec<&String> = Vec::new();
    let mut left = args.iter();
    while let Some(a) = left.next() {
        if a == "--repo" {
            repo = Some(left.next().cloned().unwrap_or_default());
        } else if let Some(r) = a.strip_prefix("--repo=") {
            repo = Some(r.into());
        } else if !a.starts_with("--") {
            w.push(a);
        }
    }
    if let Some(r) = repo.as_deref().filter(|r| !runner_api::choices::repo_ok(r)) {
        eprintln!("--repo takes a repository written as owner/name, not \"{r}\".");
        return 2;
    }
    let (cfg, api) = match connected() {
        Ok(x) => x,
        Err(c) => return c,
    };
    let mut patch = runner_api::choices::ChoicesPatch::default();
    let clones = known_clones(&BTreeMap::new());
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
            if verb == "on" {
                let servers = servers_here(&PersonClaude::current(), &clones);
                match to_turn_on(&servers, name, repo.as_deref()) {
                    Ok(c) => patch.mcp.push(c),
                    Err(why) => {
                        eprintln!("{why}");
                        return 1;
                    }
                }
            } else if verb == "off" {
                patch.mcp.push(McpChoice {
                    server: name.to_string(),
                    repo: repo.unwrap_or_default(),
                    ..Default::default()
                });
            } else {
                patch.mcp_reset.push(name.to_string());
            }
        }
        "signin" | "sign-in" | "login" => {
            let Some(name) = w.get(1) else {
                eprintln!("coderhelm settings mcp signin <server>, for example: coderhelm settings mcp signin notes");
                return 2;
            };
            if !om::server_name_ok(name) || name.starts_with('-') {
                eprintln!("{name} isn't an MCP server name: letters, digits, - and _.");
                return 2;
            }
            let rs = match api.settings(&cfg.device_id, &patch) {
                Ok(r) => r,
                Err(e) => {
                    eprintln!("{}", said(&e, "coderhelm settings mcp"));
                    return 1;
                }
            };
            let account = connectors(CACHE_SECS, &|| list_connectors(CONNECTOR_WAIT));
            if account
                .iter()
                .flatten()
                .any(|c| om::connector_name(&c.label) == **name)
            {
                eprintln!("{name} is a connector of your Claude account: connect it on claude.ai, in Settings, Connectors.");
                return 1;
            }
            let pc = PersonClaude::current();
            let here = entries(&pc, &clones);
            let waits = waiting(&pc, &clones, &rs.mcp, now_ms(), rs.shows_mcp);
            let on = |e: &Entry| {
                let s = server_of(e, None, &[], &e.repo);
                om::decide(&s, &rs.mcp, &rs.own_mcp).0 && left_out_of(&s, &waits).is_none()
            };
            let done = to_sign_in(&here, name, repo.as_deref(), &on).and_then(sign_in_here);
            return match done {
                Ok(()) => {
                    println!("{name}: signed in for runs on this machine.");
                    0
                }
                Err(why) => {
                    eprintln!("{why}");
                    1
                }
            };
        }
        other => {
            eprintln!("coderhelm settings mcp: no command {other}. Try: coderhelm settings mcp, coderhelm settings mcp off orders-db");
            return 2;
        }
    }
    let turning_on = !patch.mcp.is_empty();
    let shown = before_yes(&clones, &mut patch.mcp, &mut |what| {
        if json_out {
            eprintln!("{what}");
            return true;
        }
        println!("{what}");
        !crate::cli::interactive(args) || crate::cli::yes_to("Let runs start it? [y/N] ")
    });
    if turning_on && patch.mcp.is_empty() {
        println!("It stays as it was: nothing was saved.");
        return 0;
    }
    let asked = now_ms();
    let rs = match api.settings(&cfg.device_id, &patch) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("{}", said(&e, "coderhelm settings mcp"));
            return 1;
        }
    };
    if let Err(why) = keep_yes(shown, &patch.mcp, &rs.mcp) {
        eprintln!("{why}");
        return 1;
    }
    let waits = waiting(
        &PersonClaude::current(),
        &clones,
        &rs.mcp,
        asked,
        rs.shows_mcp,
    );
    let inv = inventory(&clones, &cfg.safe_env, &rs.own_mcp, true, rs.owner_answers);
    if json_out {
        let rows: Vec<Value> = inv
            .servers
            .iter()
            .map(|s| {
                let (on, why) = om::decide(s, &rs.mcp, &rs.own_mcp);
                json!({"server": s.name, "label": s.shown(), "group": s.scope.group("machine"), "scope": s.scope, "repo": s.repo, "transport": s.transport, "on": on, "why": why, "default_on": s.default_on, "left_out": left_out_of(s, &waits).filter(|_| on), "state": s.state, "tools": s.tools})
            })
            .collect();
        print_json(&json!({ "servers": rows }));
        return 0;
    }
    if let Some(c) = patch.mcp.first() {
        println!(
            "{}: {}. Saved; Your machine in CoderHelm shows the same.",
            c.shown(),
            if c.on { "on" } else { "off" }
        );
        if c.on {
            if let Some(why) = rs.own_mcp.refuses(&c.server) {
                println!("It stays off in runs: {why}.");
            } else if !inv.servers.iter().any(|s| s.name == c.server) {
                println!("No server of that name was found on this machine. If it comes with a repo, run coderhelm add in your clone, then this command again.");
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
    for l in went_off_lines(&inv, &rs.mcp_were_on, &rs.mcp, &rs.own_mcp) {
        println!("\n{l}");
    }
    for s in inv.servers.iter().filter(|s| s.scope == McpScope::Project) {
        let on = om::decide(s, &rs.mcp, &rs.own_mcp).0;
        if let Some(why) = left_out_of(s, &waits).filter(|_| on) {
            println!("\nRuns leave {} out ({}): {why}.", s.name, s.repo);
        }
    }
    for s in need_sign_in(&inv, &rs.mcp, &rs.own_mcp) {
        let repo = match repo_word(&s) {
            "" => String::new(),
            r => format!(" --repo {r}"),
        };
        println!(
            "\nSign in to {} for runs: coderhelm settings mcp signin {}{repo}",
            s.name, s.name
        );
    }
    println!(
        "\nTools marked read only run; every other tool asks you first (Allow once, Always, Deny).\nA server that looks like a database, cloud administration, payments, email or chat asks for each tool until you turn it on yourself. A connector's tools always ask: CoderHelm can't see which only read."
    );
    println!("Change one: coderhelm settings mcp off <server>, coderhelm settings mcp on <server>. For one that came with a repo, add --repo owner/name when more than one repo has it.");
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
    fn a_sign_in_is_for_the_server_as_runs_get_it() {
        let _h = home::testenv::home("mcp-signin");
        home::ensure().unwrap();
        let e = |name: &str, scope, repo: &str, config: Value| Entry {
            name: name.into(),
            scope,
            repo: repo.into(),
            config,
            approved: None,
        };
        let http = |url: &str| json!({"type": "http", "url": url});
        let here = [
            e("notes", McpScope::User, "", http("https://${HOST}/mcp")),
            e(
                "notes",
                McpScope::Project,
                "larkspur/web",
                http("https://a.example.com"),
            ),
            e(
                "designs",
                McpScope::Project,
                "larkspur/web",
                http("https://b.example.com"),
            ),
            e(
                "designs",
                McpScope::Project,
                "larkspur/api",
                http("https://c.example.com"),
            ),
            e("local", McpScope::User, "", json!({"command": "local-mcp"})),
        ];
        let pick = |name: &str, repo: Option<&str>, on: bool| {
            to_sign_in(&here, name, repo, &|_| on).map(|e| (e.scope, e.repo.clone()))
        };
        assert_eq!(
            pick("notes", None, true),
            Ok((McpScope::User, String::new()))
        );
        let web = Ok((McpScope::Project, "larkspur/web".to_string()));
        assert_eq!(pick("notes", Some("larkspur/web"), true), web);
        let two = pick("designs", None, true).unwrap_err();
        assert!(two.contains("signin designs --repo larkspur/api"), "{two}");
        let off = pick("designs", Some("larkspur/api"), false).unwrap_err();
        assert!(off.contains("mcp on designs --repo larkspur/api"), "{off}");
        assert!(pick("local", None, true)
            .unwrap_err()
            .contains("no sign-in"));
        assert!(pick("other", None, true).unwrap_err().contains("No server"));

        let ran = std::cell::RefCell::new(Vec::<String>::new());
        let env = |k: &str| (k == "HOST").then(|| "notes.example.com".to_string());
        let does = |ok: bool| {
            ran.borrow_mut().clear();
            sign_in(&here[0], &env, &|dir, args| {
                assert!(dir.starts_with(home::state_dir()) && dir.is_dir());
                ran.borrow_mut().push(args.join(" "));
                // As `claude mcp add-json` keeps it.
                if args[1] == "add-json" {
                    let entry: Value = serde_json::from_str(args[3]).unwrap();
                    let runs = json!({"projects": {dir.to_str().unwrap(): {"mcpServers": {args[2]: entry}}}});
                    let at = home::claude_dir().join(".claude.json");
                    home::write_private(&at, runs.to_string().as_bytes()).unwrap();
                }
                args[1] != "login" || ok
            })
        };
        assert!(does(false).unwrap_err().contains("didn't finish"));
        let entry = run_entry(&here[0].config, &env).unwrap();
        assert_eq!(
            *ran.borrow(),
            [
                "mcp remove notes --scope local".to_string(),
                format!("mcp add-json notes {entry} --scope local"),
                "mcp login notes".into(),
            ]
        );
        assert!(entry.to_string().contains("https://notes.example.com/mcp"));
        assert_eq!(state_of(&here[0]), Some(McpState::NeedsSignIn));
        // Again: the server is there as it is, so an earlier sign-in stays.
        does(true).unwrap();
        assert_eq!(*ran.borrow(), ["mcp login notes"]);
        assert_eq!(state_of(&here[0]), None);
        assert!(sign_in(&here[0], &|_| None, &|_, _| true)
            .unwrap_err()
            .contains("needs HOST"));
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
        assert!(s("notes-cloud").default_on);
        assert_eq!(s("notes-cloud").state, Some(McpState::NeedsSignIn));
        assert_eq!(s("tracker").state, None);
        assert!(s("checkout-db").default_on);
        assert!(s("checkout-db").why.contains("each tool asks you first"));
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
        // Files inside the checkout: the repository's settings, and local
        // ones nothing says are the person's (not a git clone here).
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
                choices: &choice(on),
                always: &[],
                owners_ticket: true,
                owner_answers: true,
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

    /// Why a server is left out when `file` differs.
    fn changed(file: &str) -> String {
        om::config_changed(&[file.to_string()])
    }

    /// The person's choice for `srv` of `repo` on Your machine, made from
    /// what this machine listed last.
    fn choice_in(repo: &str, on: bool) -> McpChoice {
        let known = load_record().unwrap_or_default().known;
        let k = known.get(&bound_key(repo, "srv"));
        McpChoice {
            server: "srv".into(),
            on,
            repo: repo.into(),
            look: k.filter(|_| on).map(|k| k.look.clone()).unwrap_or_default(),
        }
    }

    fn choice(on: bool) -> [McpChoice; 1] {
        [choice_in("acme/app", on)]
    }

    /// A yes given on this machine.
    fn yes(server: &str) -> [McpChoice; 1] {
        [McpChoice {
            server: server.into(),
            on: true,
            repo: "acme/app".into(),
            ..Default::default()
        }]
    }

    fn see(home: &Path, clone: &Path, choices: &[McpChoice]) {
        record_unapproved(
            &PersonClaude::in_home(home),
            &[("Acme/App".into(), clone.to_path_buf())],
            choices,
            now_ms() + 1,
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
        let other = (false, false, changed(".mcp.json"));
        assert_eq!(run(), other);
        see(&home, &clone, &choice(true));
        assert_eq!(run(), other);

        // Off and on again approves the change.
        see(&home, &clone, &choice(false));
        assert_eq!(run(), (true, true, String::new()));

        // A record that doesn't read approves nothing.
        std::fs::write(bound_path(), b"not json").unwrap();
        assert_eq!(run(), again);
    }

    /// [`see`] for a page that shows what a server would start.
    fn see_shown(home: &Path, clones: &[&Path], choices: &[McpChoice]) -> Option<McpShown> {
        let clones: Vec<(String, PathBuf)> = clones
            .iter()
            .map(|c| ("Acme/App".into(), c.to_path_buf()))
            .collect();
        let pc = PersonClaude::in_home(home);
        record_listed(&pc, &clones, choices, now_ms() + 1, true).unwrap();
        let known = load_record().unwrap().known;
        known.get(&bound_key("acme/app", "srv"))?.for_page()
    }

    /// The person's yes on the page to what it showed.
    fn yes_to(shown: &McpShown) -> [McpChoice; 1] {
        [McpChoice {
            look: shown.look.clone(),
            ..yes("srv")[0].clone()
        }]
    }

    fn run_as(home: &Path, clone: &Path, run_dir: &Path, choices: &[McpChoice]) -> (bool, String) {
        let r = for_run_at(
            &PersonClaude::in_home(home),
            &RunInput {
                run_dir,
                repo: "acme/app",
                clones: vec![("Acme/App".into(), clone.to_path_buf())],
                tree: clone,
                choices,
                always: &[],
                owners_ticket: true,
                owner_answers: true,
                policy: &OwnMcpPolicy::default(),
                safe: &[],
                env: &|k: &str| (k == "PATH").then(|| "/usr/bin:/bin".to_string()),
                connectors: Some(&[]),
                runs_claude: None,
                apart: None,
            },
            &|_| None,
        );
        let why = r.dropped.iter().find(|d| d.item == "srv");
        (
            r.servers.iter().any(|s| s.name == "srv"),
            why.map(|d| d.why.clone()).unwrap_or_default(),
        )
    }

    #[test]
    fn a_yes_on_the_page_is_for_what_it_showed_and_works_once() {
        use runner_api::mcp_shown::{McpHow, McpPart};
        let t = tmp("shown");
        let _h = crate::home::testenv::home("own_mcp_shown");
        crate::home::ensure().unwrap();
        let config = |cmd: &str| json!({"mcpServers": {"srv": {"command": cmd}}});
        let (home, clone, run_dir) = run_fixture(&t.0, config("one"));
        let set = |v: &Value| write(&clone.join(".mcp.json"), v);
        let run = |c: &[McpChoice]| run_as(&home, &clone, &run_dir, c);
        let see = |c: &[McpChoice]| see_shown(&home, &[&clone], c);
        let told = || {
            let all = std::cell::RefCell::new(Vec::new());
            tell_approvals(&|a| all.borrow_mut().push(approval_words(a)));
            all.into_inner()
        };

        // Never approved: what it would start, with nothing to compare.
        let first = see(&[]).unwrap();
        assert_eq!(first.now.command, "one");
        assert!(first.was.is_none() && !first.was_unknown && first.changes.is_empty());
        assert_eq!(
            see(&[]).unwrap().look,
            first.look,
            "the same while it is the same"
        );
        assert!(told().is_empty());

        // Yes: taken, said once, and nothing is shown any more.
        let on = yes_to(&first);
        assert!(run(&on).0, "a run that starts before the yes is recorded");
        assert_eq!(see(&on), None);
        assert!(run(&on).0);
        let said = told();
        assert_eq!(said.len(), 1);
        assert_eq!(said[0].0, "Runs here can start srv");
        assert_eq!(
            said[0].1,
            "Approved on the CoderHelm page for acme/app. To undo it, turn it off in this machine's settings, or run: coderhelm settings mcp off srv --repo acme/app"
        );
        assert!(told().is_empty());

        // Changed: out, and shown beside what was approved.
        set(&config("two"));
        assert_eq!(run(&on), (false, changed(".mcp.json")));
        let second = see(&on).unwrap();
        assert_ne!(second.look, first.look);
        assert_eq!(second.was.as_ref().unwrap().command, "one");
        assert_eq!(second.now.command, "two");
        assert_eq!(second.changes.len(), 1);
        assert_eq!(
            (second.changes[0].part, second.changes[0].how),
            (McpPart::Command, McpHow::Changed)
        );
        assert!(!run(&on).0, "the yes to the first one is used up");

        // It changes again between seeing it and saying yes.
        set(&config("three"));
        let late = yes_to(&second);
        assert!(!run(&late).0);
        let third = see(&late).unwrap();
        assert_eq!((third.now.command.as_str(), told().len()), ("three", 0));
        assert_ne!(third.look, second.look);
        assert!(!run(&late).0);

        // Back to how it was approved: nothing to say yes to, and the look
        // for the one in between stands for nothing.
        set(&config("one"));
        assert_eq!(see(&late), None);
        assert!(run(&late).0);
        set(&config("three"));
        assert!(!run(&yes_to(&third)).0);
        let fourth = see(&late).unwrap();
        let on = yes_to(&fourth);
        assert_eq!(see(&on), None);
        assert_eq!((run(&on).0, told().len()), (true, 1));

        // Off, changed, on again: shown before the yes, the same way.
        assert!(see(&choice(false)).is_some());
        set(&config("four"));
        let off = see(&choice(false)).unwrap();
        assert_eq!(off.was.as_ref().unwrap().command, "three");
        assert_eq!(off.now.command, "four");
        assert!(!run(&on).0);
        assert_eq!(see(&yes_to(&off)), None);
        assert!(run(&yes_to(&off)).0);
    }

    #[test]
    fn a_changed_script_and_what_is_hidden_are_shown_as_changed() {
        use runner_api::mcp_shown::McpPart;
        let t = tmp("shownscript");
        let _h = crate::home::testenv::home("own_mcp_shownscript");
        crate::home::ensure().unwrap();
        let config = |token: &str| json!({"mcpServers": {"srv": {"command": "node", "args": ["srv.js", "--token", token], "env": {"MODE": token}}}});
        let (home, clone, run_dir) = run_fixture(&t.0, config("pa55one"));
        std::fs::write(clone.join("srv.js"), "1").unwrap();
        let see = |c: &[McpChoice]| see_shown(&home, &[&clone], c);
        let on = yes_to(&see(&[]).unwrap());
        assert_eq!(see(&on), None);

        std::fs::write(clone.join("srv.js"), "2").unwrap();
        let s = see(&on).unwrap();
        assert_eq!((s.changes.len(), s.changes[0].part), (1, McpPart::File));
        assert_eq!(s.changes[0].name, "srv.js");
        assert_eq!(Some(&s.now), s.was.as_ref());
        assert!(!run_as(&home, &clone, &run_dir, &on).0);

        write(&clone.join(".mcp.json"), &config("pa55two"));
        let s = see(&on).unwrap();
        let args = s.changes.iter().find(|c| c.part == McpPart::Arguments);
        assert!(args.unwrap().unseen);
        assert_eq!(s.now.args, ["srv.js", "--token", "[hidden]"]);
        assert_eq!(
            (s.now.hidden, &s.now.env[..]),
            (1, &["MODE".to_string()][..])
        );
        // Neither what is sent nor what is kept has the value.
        let sent = serde_json::to_string(&s).unwrap();
        let kept = std::fs::read_to_string(bound_path()).unwrap();
        assert!(!sent.contains("pa55") && !kept.contains("pa55"));
        // The fingerprint stays here.
        let known = load_record().unwrap().known;
        for p in &known[&bound_key("acme/app", "srv")].listed {
            assert!(!sent.contains(&p.all));
        }
    }

    #[test]
    fn a_yes_covers_only_the_clone_shown() {
        let t = tmp("showntwo");
        let _h = crate::home::testenv::home("own_mcp_showntwo");
        crate::home::ensure().unwrap();
        let config = |cmd: &str| json!({"mcpServers": {"srv": {"command": cmd}}});
        let (home, clone, run_dir) = run_fixture(&t.0, config("one"));
        let other = t.0.join("other");
        std::fs::create_dir_all(&other).unwrap();
        write(&other.join(".mcp.json"), &config("two"));
        let s = see_shown(&home, &[&clone, &other], &[]).unwrap();
        assert!(s.other_clone && s.now.command == "one");
        let on = yes_to(&s);
        assert!(!run_as(&home, &other, &run_dir, &on).0);
        assert_eq!(see_shown(&home, &[&clone, &other], &on), None);
        assert!(run_as(&home, &clone, &run_dir, &on).0);
        assert!(!run_as(&home, &other, &run_dir, &on).0);
    }

    #[test]
    fn a_yes_from_before_the_page_showed_servers_still_stands() {
        let t = tmp("shownold");
        let _h = crate::home::testenv::home("own_mcp_shownold");
        crate::home::ensure().unwrap();
        let config = |cmd: &str| json!({"mcpServers": {"srv": {"command": cmd}}});
        let (home, clone, run_dir) = run_fixture(&t.0, config("one"));
        // An older server lists it, and the person turns it on.
        see(&home, &clone, &[]);
        let on = choice(true);
        assert!(!on[0].look.is_empty());
        assert_eq!(see_shown(&home, &[&clone], &on), None);
        assert!(run_as(&home, &clone, &run_dir, &on).0);

        // One approved here by a runner that kept only its fingerprint.
        change_record(|r| {
            let k = r.known.get_mut(&bound_key("acme/app", "srv")).unwrap();
            k.kept = None;
        })
        .unwrap();
        write(&clone.join(".mcp.json"), &config("two"));
        let s = see_shown(&home, &[&clone], &on).unwrap();
        assert!(s.was_unknown && s.was.is_none() && s.changes.is_empty());
        write(&clone.join(".mcp.json"), &config("one"));
        assert_eq!(see_shown(&home, &[&clone], &on), None);
        write(&clone.join(".mcp.json"), &config("two"));
        let s = see_shown(&home, &[&clone], &on).unwrap();
        assert_eq!(
            s.was.unwrap().command,
            "one",
            "kept once it was seen as approved"
        );
    }

    #[test]
    fn the_last_approvals_say_where_each_came_from() {
        let t = tmp("approvals");
        let _h = crate::home::testenv::home("own_mcp_approvals");
        crate::home::ensure().unwrap();
        let config = json!({"mcpServers": {"srv": {"command": "one"}}});
        let (home, clone, _) = run_fixture(&t.0, config);
        let pc = PersonClaude::in_home(&home);
        let clones = [("Acme/App".to_string(), clone.clone())];
        record_yes(&pc, &clones, &yes("srv")).unwrap();
        tell_approvals(&|a| panic!("said on this machine already: {a:?}"));
        let lines = approval_lines(&approvals());
        assert_eq!(lines.len(), 1);
        assert!(lines[0].starts_with("Approved: srv for acme/app, in a terminal on this machine, "));
        assert!(lines[0].ends_with("Undo: coderhelm settings mcp off srv --repo acme/app"));
        let mut inv = OwnMcpInventory::default();
        mark(&mut inv, &BTreeMap::new(), true);
        assert_eq!(inv.approved.len(), 1);
        for _ in 0..9 {
            record_yes(&pc, &clones, &yes("srv")).unwrap();
        }
        assert_eq!(approvals().len(), shown::APPROVALS_MAX);
    }

    #[test]
    fn each_version_is_shown_before_a_yes_here_and_only_those_are_approved() {
        let t = tmp("before");
        let _h = crate::home::testenv::home("own_mcp_before");
        crate::home::ensure().unwrap();
        let config = |cmd: &str| json!({"mcpServers": {"srv": {"command": cmd}}});
        let (home, clone, run_dir) = run_fixture(&t.0, config("one"));
        let other = t.0.join("other");
        std::fs::create_dir_all(&other).unwrap();
        write(&other.join(".mcp.json"), &config("two"));
        let pc = PersonClaude::in_home(&home);
        let clones = [
            ("acme/app".to_string(), clone.clone()),
            ("acme/app".to_string(), other.clone()),
        ];
        let run = |dir: &Path| on_run(&home, dir, &run_dir, dir).0;

        // No: nothing is kept, and the choice isn't sent.
        let mut said = Vec::new();
        let mut choices = yes("srv").to_vec();
        let v = before_yes_at(&pc, &clones, &mut choices, &mut |w| {
            said.push(w.to_string());
            false
        });
        assert!(v.0.is_empty() && choices.is_empty());
        assert_eq!(said.len(), 1);
        for each in [
            "all 2 versions",
            "    one",
            "    two",
            "Differs in .mcp.json",
        ] {
            assert!(said[0].contains(each), "{each}: {}", said[0]);
        }
        assert!(!run(&clone));

        // Yes, and one clone changes before it is recorded.
        let mut choices = yes("srv").to_vec();
        let v = before_yes_at(&pc, &clones, &mut choices, &mut |_| true);
        write(&other.join(".mcp.json"), &config("three"));
        keep_yes(v, &choices, &choices).unwrap();
        assert!(run(&clone));
        assert!(!run(&other), "not the one that was shown");
    }

    #[test]
    fn a_yes_without_the_shown_ones_word_starts_nothing() {
        let t = tmp("noword");
        let _h = crate::home::testenv::home("own_mcp_noword");
        crate::home::ensure().unwrap();
        let config = json!({"mcpServers": {"srv": {"command": "one"}}});
        let (home, clone, run_dir) = run_fixture(&t.0, config);
        let s = see_shown(&home, &[&clone], &[]).unwrap();
        // From a page that doesn't show it, and so sends no word.
        let mut on = yes_to(&s);
        on[0].look.clear();
        assert!(!run_as(&home, &clone, &run_dir, &on).0);
        assert_eq!(see_shown(&home, &[&clone], &on), Some(s));
        assert!(!run_as(&home, &clone, &run_dir, &on).0);
        assert!(approvals().is_empty());
    }

    #[test]
    fn a_yes_is_for_one_repository() {
        let t = tmp("tworepos");
        let _h = crate::home::testenv::home("own_mcp_tworepos");
        crate::home::ensure().unwrap();
        let config = json!({"mcpServers": {"srv": {"command": "one"}}});
        let (home, app, run_dir) = run_fixture(&t.0, config.clone());
        let site = t.0.join("site");
        std::fs::create_dir_all(&site).unwrap();
        write(&site.join(".mcp.json"), &config);
        let pc = PersonClaude::in_home(&home);
        let clones = vec![
            ("Acme/App".to_string(), app.clone()),
            ("acme/site".to_string(), site.clone()),
        ];
        let run = |repo: &str, tree: &Path, choices: &[McpChoice]| {
            let r = for_run_at(
                &pc,
                &RunInput {
                    run_dir: &run_dir,
                    repo,
                    clones: clones.clone(),
                    tree,
                    choices,
                    always: &[],
                    owners_ticket: true,
                    owner_answers: true,
                    policy: &OwnMcpPolicy::default(),
                    safe: &[],
                    env: &|k: &str| (k == "PATH").then(|| "/usr/bin:/bin".to_string()),
                    connectors: Some(&[]),
                    runs_claude: None,
                    apart: None,
                },
                &|_| None,
            );
            let why = r.dropped.iter().find(|d| d.item == "srv");
            (
                r.servers.iter().any(|s| s.name == "srv"),
                why.map(|d| d.why.clone()).unwrap_or_default(),
            )
        };
        let list = |choices: &[McpChoice]| {
            record_unapproved(&pc, &clones, choices, now_ms() + 1).unwrap();
        };
        list(&[]);
        // On for one of the two.
        let on = [choice_in("acme/app", true)];
        assert!(run("acme/app", &app, &on).0);
        assert!(!run("acme/site", &site, &on).0);
        // By name alone it is on for neither, and a run says so.
        let by_name = [McpChoice {
            repo: String::new(),
            ..on[0].clone()
        }];
        for (repo, tree) in [("acme/app", &app), ("acme/site", &site)] {
            assert_eq!(
                run(repo, tree, &by_name),
                (false, om::PROJECT_NOT_USED_WHY.into())
            );
        }
        // Off by name, then on for one.
        let mut both = Vec::new();
        McpChoice {
            server: "srv".into(),
            ..Default::default()
        }
        .put_in(&mut both);
        assert!(!run("acme/app", &app, &both).0);
        on[0].put_in(&mut both);
        assert!(run("acme/app", &app, &both).0);
        assert_eq!(
            run("acme/site", &site, &both),
            (false, "you turned it off".into())
        );
        // A yes from a listing holds for what it had, not for one made
        // since.
        write(
            &app.join(".mcp.json"),
            &json!({"mcpServers": {"srv": {"command": "two"}}}),
        );
        list(&[]);
        assert!(!run("acme/app", &app, &on).0);
        let mut inv = inventory_at(&pc, &clones, &[], &OwnMcpPolicy::default(), &[], &|_| None);
        mark(&mut inv, &left_out(&pc, &clones, &on), false);
        let row = |repo: &str| {
            let mut all = inv.servers.iter();
            all.find(|s| s.name == "srv" && s.repo.eq_ignore_ascii_case(repo))
                .unwrap()
        };
        assert_eq!(row("acme/app").left_out, om::APPROVE_AGAIN_WHY);
        assert_eq!(row("acme/site").left_out, "");
        let again = [McpChoice {
            look: row("acme/app").look.clone(),
            ..on[0].clone()
        }];
        assert!(run("acme/app", &app, &again).0);
        // On this machine too, a yes is for one repository.
        record_yes(&pc, &clones, &yes("srv")).unwrap();
        let k = load_record().unwrap().known;
        assert!(!k[&bound_key("acme/app", "srv")].approved.is_empty());
        assert!(k[&bound_key("acme/site", "srv")].approved.is_empty());
    }

    #[test]
    fn a_command_turns_on_the_server_it_can_only_mean() {
        let srv = |name: &str, scope: McpScope, repo: &str| {
            let e = Entry {
                name: name.into(),
                scope,
                repo: repo.into(),
                config: json!({"command": "node"}),
                approved: None,
            };
            server_of(&e, None, &[], repo)
        };
        let all = [
            srv("docs", McpScope::User, ""),
            srv("docs", McpScope::Project, "larkspur/checkout"),
            srv("tokens", McpScope::Project, "larkspur/checkout"),
            srv("orders", McpScope::Project, "larkspur/checkout"),
            srv("orders", McpScope::Project, "larkspur/mail"),
        ];
        let repo = |name: &str, r: Option<&str>| to_turn_on(&all, name, r).map(|c| c.repo);
        assert_eq!(repo("docs", None).unwrap(), "");
        assert_eq!(repo("tokens", None).unwrap(), "larkspur/checkout");
        assert_eq!(
            repo("docs", Some("Larkspur/Checkout")).unwrap(),
            "larkspur/checkout"
        );
        assert_eq!(repo("nowhere", None).unwrap(), "");
        let which = repo("orders", None).unwrap_err();
        for r in ["larkspur/checkout", "larkspur/mail"] {
            assert!(which.contains(&format!("--repo {r}")), "{which}");
        }
        assert!(repo("tokens", Some("larkspur/mail")).is_err());
        // A server that gave the choice back without its repository.
        let sent = [to_turn_on(&all, "tokens", None).unwrap()];
        assert!(kept_by_server(&sent, &sent).is_ok());
        let plain = [McpChoice {
            repo: String::new(),
            ..sent[0].clone()
        }];
        assert!(kept_by_server(&sent, &plain).is_err());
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

    fn git(dir: &Path, args: &[&str]) {
        let o = Command::new("git")
            .args(["-c", "user.name=x", "-c", "user.email=x@example.com"])
            .args([
                "-c",
                "init.defaultBranch=main",
                "-c",
                "commit.gpgsign=false",
                "-c",
                "core.excludesFile=/dev/null",
            ])
            .arg("-C")
            .arg(dir)
            .args(args)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .output()
            .unwrap();
        assert!(
            o.status.success(),
            "{args:?} {}",
            String::from_utf8_lossy(&o.stderr)
        );
    }

    /// [`run_fixture`] as a git clone whose default branch has the server
    /// and its script.
    fn merged_fixture(root: &Path) -> (PathBuf, PathBuf, PathBuf) {
        let f = run_fixture(
            root,
            json!({"mcpServers": {"srv": {"command": "node", "args": ["./server.js"]}}}),
        );
        std::fs::write(f.1.join("server.js"), "one").unwrap();
        git(&f.1, &["init", "-q"]);
        git(&f.1, &["add", "-A"]);
        git(&f.1, &["commit", "-qm", "one"]);
        git(&f.1, &["update-ref", "refs/remotes/origin/main", "HEAD"]);
        f
    }

    /// The person's own approval in Claude Code: `srv` in this clone.
    fn approve(home: &Path, clone: &Path, yes: bool) {
        let e = if yes { json!(["srv"]) } else { json!([]) };
        write(
            &home.join(".claude.json"),
            &json!({"mcpServers": {}, "projects": {
                clone.to_string_lossy(): {"enabledMcpjsonServers": e}
            }}),
        );
    }

    fn plain_run(home: &Path, clone: &Path, run_dir: &Path) -> (bool, String) {
        let r = for_run_at(
            &PersonClaude::in_home(home),
            &RunInput {
                run_dir,
                repo: "acme/app",
                clones: vec![("acme/app".into(), clone.to_path_buf())],
                tree: clone,
                choices: &[],
                always: &[],
                owners_ticket: true,
                owner_answers: true,
                policy: &OwnMcpPolicy::default(),
                safe: &[],
                env: &|k: &str| (k == "PATH").then(|| "/usr/bin:/bin".to_string()),
                connectors: Some(&[]),
                runs_claude: None,
                apart: None,
            },
            &|_| None,
        );
        let why = r.dropped.iter().find(|d| d.item == "srv");
        (
            r.servers.iter().any(|s| s.name == "srv"),
            why.map(|d| d.why.clone()).unwrap_or_default(),
        )
    }

    #[test]
    fn a_yes_given_on_this_machine_counts_at_once() {
        let t = tmp("bindhere");
        let _h = crate::home::testenv::home("own_mcp_bindhere");
        crate::home::ensure().unwrap();
        let config = |cmd: &str| json!({"mcpServers": {"srv": {"command": cmd}}});
        let (home, clone, run_dir) = run_fixture(&t.0, config("one"));
        let pc = PersonClaude::in_home(&home);
        let clones = [("acme/app".to_string(), clone.clone())];
        let run = || on_run(&home, &clone, &run_dir, &clone);
        assert!(!run().0);
        record_yes(&pc, &clones, &yes("other")).unwrap();
        assert!(!run().0, "a yes to another server is not one to this");
        record_yes(&pc, &clones, &yes("srv")).unwrap();
        assert!(run().0);
        // Changed: out, until a new yes.
        write(&clone.join(".mcp.json"), &config("two"));
        assert_eq!(run().2, changed(".mcp.json"));
        record_yes(&pc, &clones, &yes("srv")).unwrap();
        assert!(run().0);
        // It also mends a record that didn't read, for what it names only.
        std::fs::write(bound_path(), b"not json").unwrap();
        record_yes(&pc, &clones, &yes("srv")).unwrap();
        assert!(run().0 && load_record().unwrap().ask_all);
    }

    #[test]
    fn a_server_approved_in_claude_code_is_recorded_once() {
        let t = tmp("carry");
        let _h = crate::home::testenv::home("own_mcp_carry");
        crate::home::ensure().unwrap();
        let (home, clone, run_dir) = merged_fixture(&t.0);
        let run = || plain_run(&home, &clone, &run_dir);
        approve(&home, &clone, true);
        assert_eq!(run(), (false, om::APPROVE_AGAIN_WHY.into()));
        see(&home, &clone, &[]);
        assert_eq!(run(), (true, String::new()));

        // A change asks, merged or not, and more listings record nothing.
        std::fs::write(clone.join("server.js"), "two").unwrap();
        see(&home, &clone, &[]);
        assert_eq!(run(), (false, changed("server.js")));
        git(&clone, &["commit", "-qam", "two"]);
        git(&clone, &["update-ref", "refs/remotes/origin/main", "HEAD"]);
        see(&home, &clone, &[]);
        assert_eq!(run(), (false, changed("server.js")));
    }

    #[test]
    fn one_turned_off_or_taken_back_is_not_recorded_by_itself_again() {
        let t = tmp("carryoff");
        let _h = crate::home::testenv::home("own_mcp_carryoff");
        crate::home::ensure().unwrap();
        let (home, clone, run_dir) = merged_fixture(&t.0);
        let run = || plain_run(&home, &clone, &run_dir);
        let change = |text: &str| {
            std::fs::write(clone.join("server.js"), text).unwrap();
            git(&clone, &["commit", "-qam", text]);
            git(&clone, &["update-ref", "refs/remotes/origin/main", "HEAD"]);
        };
        // Turned off in CoderHelm when first listed, then back to its
        // default after a change.
        approve(&home, &clone, true);
        see(&home, &clone, &choice(false));
        change("two");
        see(&home, &clone, &[]);
        assert_eq!(run(), (false, changed("server.js")));
        // Taken back in Claude Code, changed, approved there again.
        approve(&home, &clone, false);
        see(&home, &clone, &[]);
        change("three");
        approve(&home, &clone, true);
        see(&home, &clone, &[]);
        assert_eq!(run(), (false, changed("server.js")));
    }

    #[test]
    fn one_recorded_by_itself_then_taken_back_waits_for_a_new_yes() {
        let t = tmp("carryback");
        let _h = crate::home::testenv::home("own_mcp_carryback");
        crate::home::ensure().unwrap();
        let (home, clone, run_dir) = merged_fixture(&t.0);
        approve(&home, &clone, true);
        see(&home, &clone, &[]);
        assert!(plain_run(&home, &clone, &run_dir).0);
        approve(&home, &clone, false);
        see(&home, &clone, &[]);
        approve(&home, &clone, true);
        see(&home, &clone, &[]);
        assert_eq!(
            plain_run(&home, &clone, &run_dir),
            (false, om::APPROVE_AGAIN_WHY.into())
        );
        let clones = [("acme/app".to_string(), clone.clone())];
        record_yes(&PersonClaude::in_home(&home), &clones, &yes("srv")).unwrap();
        assert!(plain_run(&home, &clone, &run_dir).0);
    }

    #[test]
    fn what_another_clone_lists_is_not_approved_in_claude_code() {
        let t = tmp("carrytwo");
        let _h = crate::home::testenv::home("own_mcp_carrytwo");
        crate::home::ensure().unwrap();
        let (home, clone, run_dir) = merged_fixture(&t.0);
        let other = t.0.join("other");
        std::fs::create_dir_all(&other).unwrap();
        for f in [".mcp.json", "server.js"] {
            std::fs::copy(clone.join(f), other.join(f)).unwrap();
        }
        std::fs::write(other.join("server.js"), "theirs").unwrap();
        approve(&home, &clone, true);
        let clones = [
            ("acme/app".to_string(), other.clone()),
            ("acme/app".to_string(), clone.clone()),
        ];
        let pc = PersonClaude::in_home(&home);
        record_unapproved(&pc, &clones, &[], now_ms() + 1).unwrap();
        assert!(plain_run(&home, &clone, &run_dir).0);
        // This clone's own file changed since its yes, to what the other lists.
        std::fs::write(clone.join("server.js"), "theirs").unwrap();
        assert_eq!(
            plain_run(&home, &clone, &run_dir),
            (false, changed("server.js"))
        );
    }

    #[test]
    fn changes_not_committed_are_not_recorded_by_itself() {
        let t = tmp("carrydirty");
        let _h = crate::home::testenv::home("own_mcp_carrydirty");
        crate::home::ensure().unwrap();
        let (home, clone, _) = merged_fixture(&t.0);
        approve(&home, &clone, true);
        let known = || {
            see(&home, &clone, &[]);
            let r = load_record().unwrap();
            r.known.values().any(|k| !k.approved.is_empty())
        };
        // Changed, staged, or a file git doesn't have.
        std::fs::write(clone.join("server.js"), "theirs").unwrap();
        assert!(!known());
        git(&clone, &["add", "-A"]);
        assert!(!known());
        git(&clone, &["reset", "-q", "--hard"]);
        let mcp = json!({"mcpServers": {"srv": {"command": "node", "args": ["./new"]}}});
        write(&clone.join(".mcp.json"), &mcp);
        git(&clone, &["commit", "-qam", "new"]);
        git(&clone, &["update-ref", "refs/remotes/origin/main", "HEAD"]);
        std::fs::write(clone.join("new.js"), "theirs").unwrap();
        assert!(!known());
        std::fs::remove_file(clone.join("new.js")).unwrap();
        // Behind the default branch, and clean.
        std::fs::write(clone.join("server.js"), "two").unwrap();
        git(&clone, &["commit", "-qam", "two"]);
        git(&clone, &["update-ref", "refs/remotes/origin/main", "HEAD"]);
        git(&clone, &["reset", "-q", "--hard", "HEAD~1"]);
        assert!(known());
    }

    #[test]
    fn an_older_answer_never_replaces_a_yes_given_here() {
        let t = tmp("bindstale");
        let _h = crate::home::testenv::home("own_mcp_bindstale");
        crate::home::ensure().unwrap();
        let config = |cmd: &str| json!({"mcpServers": {"srv": {"command": cmd}}});
        let (home, clone, run_dir) = run_fixture(&t.0, config("one"));
        let pc = PersonClaude::in_home(&home);
        let clones = [("acme/app".to_string(), clone.clone())];
        // With a page that shows what a server would start, and with one
        // that doesn't.
        for shows in [false, true] {
            let asked = now_ms();
            write(&clone.join(".mcp.json"), &config("one"));
            record_yes(&pc, &clones, &yes("srv")).unwrap();
            write(&clone.join(".mcp.json"), &config("two"));
            record_listed(&pc, &clones, &choice(false), asked, shows).unwrap();
            assert_eq!(
                on_run(&home, &clone, &run_dir, &clone).2,
                changed(".mcp.json"),
                "{shows}"
            );
            let waits = waiting(&pc, &clones, &yes("srv"), asked, shows);
            assert_eq!(waits[&bound_key("acme/app", "srv")], changed(".mcp.json"));
            write(&clone.join(".mcp.json"), &config("one"));
            assert!(on_run(&home, &clone, &run_dir, &clone).0, "{shows}");
            assert!(waiting(&pc, &clones, &yes("srv"), asked, shows).is_empty());
        }
    }

    #[test]
    fn two_programs_changing_the_record_lose_nothing() {
        let _h = crate::home::testenv::home("own_mcp_lock");
        crate::home::ensure().unwrap();
        std::thread::scope(|s| {
            for i in 0..8 {
                s.spawn(move || {
                    change_record(|r| {
                        std::thread::sleep(Duration::from_millis(5));
                        r.known.insert(format!("k{i}"), Known::default());
                    })
                    .unwrap();
                });
            }
        });
        assert_eq!(load_record().unwrap().known.len(), 8);
    }

    #[test]
    fn a_file_named_by_a_variable_a_folder_or_without_its_ending_counts() {
        let t = tmp("bindnames");
        let dir = t.0.join("app");
        std::fs::create_dir_all(dir.join("tool")).unwrap();
        let env = |k: &str| (k == "TOOL").then(|| "tool".to_string());
        for (arg, file) in [
            ("${NOT_SET:-.}/server.js", "server.js"),
            ("${TOOL}/x.js", "tool/x.js"),
            ("./tool", "tool/index.js"),
            ("./server", "server.js"),
        ] {
            let config = json!({"command": "node", "args": [arg]});
            let print = || {
                let roots = [dir.clone()];
                fingerprint(&config, &words_of(&config, &env), &dir, &roots)
            };
            std::fs::write(dir.join(file), "one").unwrap();
            let one = print();
            std::fs::write(dir.join(file), "two").unwrap();
            assert_ne!(one, print(), "{arg}");
        }
    }

    #[test]
    fn a_variables_value_is_no_part_of_a_yes_and_never_shown() {
        let t = tmp("bindenv");
        let dir = t.0.join("app");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("x.js"), "one").unwrap();
        std::fs::write(dir.join("y.js"), "one").unwrap();
        let config = json!({
            "command": "sh",
            "args": ["${FILE:-x.js}", "-c", "TOKEN=${TOKEN} node ./y.js"],
            "env": {"TOKEN": "${TOKEN}"}
        });
        let with = |token: Option<&str>| {
            let env = |k: &str| (k == "TOKEN").then(|| token.map(String::from)).flatten();
            fingerprint(&config, &words_of(&config, &env), &dir, &[])
        };
        let one = with(Some("abc"));
        assert_eq!(one, with(None));
        assert_eq!(one, with(Some("def")));
        std::fs::write(dir.join("x.js"), "two").unwrap();
        assert_eq!(one.unlike(&with(None)), ["a file it names"]);
        assert!(!format!("{one:?}").contains("x.js"));
    }

    #[test]
    fn a_file_added_beside_a_folder_of_its_name_counts() {
        let t = tmp("bindbeside");
        let dir = t.0.join("app");
        std::fs::create_dir_all(dir.join("server")).unwrap();
        std::fs::write(dir.join("server/index.js"), "one").unwrap();
        let config = json!({"command": "node", "args": ["./server"]});
        let print = || fingerprint(&config, &words_of(&config, &|_| None), &dir, &[]);
        let one = print();
        std::fs::write(dir.join("server.js"), "two").unwrap();
        assert_eq!(one.unlike(&print()), ["server.js"]);
    }

    #[test]
    fn a_yes_is_kept_while_nothing_says_the_person_took_it_back() {
        let t = tmp("carrykeep");
        let _h = crate::home::testenv::home("own_mcp_carrykeep");
        crate::home::ensure().unwrap();
        let (home, clone, run_dir) = merged_fixture(&t.0);
        let run = || plain_run(&home, &clone, &run_dir);
        let local = clone.join(".claude").join("settings.local.json");
        write(&local, &json!({"enabledMcpjsonServers": ["srv"]}));
        see(&home, &clone, &[]);
        assert!(run().0);
        // Git can't say whose the file is.
        std::fs::rename(clone.join(".git"), t.0.join("git")).unwrap();
        assert_eq!(theirs_alone(&clone), None);
        see(&home, &clone, &[]);
        assert!(!run().0);
        std::fs::rename(t.0.join("git"), clone.join(".git")).unwrap();
        assert!(run().0);
        // The repository's settings turn it off for a while.
        let shared = clone.join(".claude").join("settings.json");
        write(&shared, &json!({"disabledMcpjsonServers": ["srv"]}));
        see(&home, &clone, &[]);
        assert!(!run().0);
        std::fs::remove_file(&shared).unwrap();
        assert!(run().0);
        // A terminal with another Claude folder changes nothing.
        let other = PersonClaude::in_dir(&t.0.join("other"));
        let clones = [("acme/app".to_string(), clone.clone())];
        for shows in [false, true] {
            assert!(waiting(&other, &clones, &[], now_ms() + 1, shows).is_empty());
            assert!(run().0, "{shows}");
        }
        // A branch fetched from the repository has a file of that name: the
        // clone's own no longer says yes, the run says so, and nothing is
        // taken back.
        git(&clone, &["add", "-f", ".claude/settings.local.json"]);
        git(&clone, &["stash", "-q"]);
        git(
            &clone,
            &["update-ref", "refs/remotes/origin/theirs", "stash"],
        );
        git(&clone, &["stash", "pop", "-q"]);
        git(
            &clone,
            &["rm", "-q", "--cached", ".claude/settings.local.json"],
        );
        assert_eq!(theirs_alone(&clone), Some(false));
        see(&home, &clone, &[]);
        assert_eq!(run(), (false, om::APPROVE_AGAIN_WHY.into()));
        assert!(!load_record().unwrap().known["acme/app\nsrv"].refused);
        approve(&home, &clone, true);
        assert!(run().0);
        // The person's own no does.
        let no = json!({"mcpServers": {}, "projects": {
            clone.to_string_lossy(): {"disabledMcpjsonServers": ["srv"]}
        }});
        write(&home.join(".claude.json"), &no);
        see(&home, &clone, &[]);
        std::fs::remove_file(&local).unwrap();
        approve(&home, &clone, true);
        see(&home, &clone, &[]);
        assert!(!run().0);
    }

    #[test]
    fn a_runs_copy_with_another_config_by_that_name_leaves_it_out() {
        let t = tmp("bindcopy");
        let _h = crate::home::testenv::home("own_mcp_bindcopy");
        crate::home::ensure().unwrap();
        let config = |cmd: &str| json!({"mcpServers": {"srv": {"command": cmd}}});
        let (home, clone, run_dir) = run_fixture(&t.0, config("one"));
        let clones = [("acme/app".to_string(), clone.clone())];
        record_yes(&PersonClaude::in_home(&home), &clones, &yes("srv")).unwrap();
        let tree = t.0.join("tree");
        std::fs::create_dir_all(&tree).unwrap();
        write(&tree.join(".mcp.json"), &config("two"));
        let (on, _, why) = on_run(&home, &clone, &run_dir, &tree);
        assert_eq!((on, why), (false, changed(".mcp.json")));
        // A copy that doesn't list it runs it as the person approved it.
        std::fs::remove_file(tree.join(".mcp.json")).unwrap();
        assert!(on_run(&home, &clone, &run_dir, &tree).0);
    }

    #[test]
    fn only_what_the_default_branch_has_is_recorded_by_itself() {
        let t = tmp("carrybranch");
        let _h = crate::home::testenv::home("own_mcp_carrybranch");
        crate::home::ensure().unwrap();
        let (home, clone, run_dir) = merged_fixture(&t.0);
        let known = || {
            let r = load_record().unwrap();
            r.known.values().any(|k| !k.approved.is_empty())
        };
        approve(&home, &clone, true);
        // Another branch's script, or its config.
        git(&clone, &["checkout", "-qb", "other"]);
        std::fs::write(clone.join("server.js"), "theirs").unwrap();
        git(&clone, &["commit", "-qam", "theirs"]);
        see(&home, &clone, &[]);
        assert!(!known());
        std::fs::write(clone.join("server.js"), "one").unwrap();
        write(
            &clone.join(".mcp.json"),
            &json!({"mcpServers": {"srv": {"command": "other"}}}),
        );
        git(&clone, &["commit", "-qam", "config"]);
        see(&home, &clone, &[]);
        assert!(!known());
        // A script behind a link is not told apart on another branch.
        git(&clone, &["checkout", "-q", "main"]);
        git(&clone, &["checkout", "-qb", "link"]);
        std::fs::rename(clone.join("server.js"), clone.join("real.js")).unwrap();
        std::os::unix::fs::symlink("real.js", clone.join("server.js")).unwrap();
        git(&clone, &["add", "-A"]);
        git(&clone, &["commit", "-qm", "link"]);
        see(&home, &clone, &[]);
        assert!(!known());
        // A branch that changes neither records it.
        git(&clone, &["checkout", "-q", "main"]);
        git(&clone, &["checkout", "-qb", "readme"]);
        std::fs::write(clone.join("README.md"), "hello").unwrap();
        git(&clone, &["add", "-A"]);
        git(&clone, &["commit", "-qm", "readme"]);
        see(&home, &clone, &[]);
        assert!(known() && plain_run(&home, &clone, &run_dir).0);
        // The run's own copy decides: one that differs is left out.
        let tree = t.0.join("tree");
        std::fs::create_dir_all(&tree).unwrap();
        std::fs::write(tree.join("server.js"), "theirs").unwrap();
        let (on, _, why) = on_run(&home, &clone, &run_dir, &tree);
        assert_eq!((on, why), (false, changed("server.js")));
    }

    #[test]
    fn a_clone_without_a_default_branch_or_a_runs_copy_records_nothing_by_itself() {
        let t = tmp("carrynone");
        let _h = crate::home::testenv::home("own_mcp_carrynone");
        crate::home::ensure().unwrap();
        let (home, clone, _) = merged_fixture(&t.0);
        approve(&home, &clone, true);
        git(&clone, &["update-ref", "-d", "refs/remotes/origin/main"]);
        see(&home, &clone, &[]);
        assert!(load_record().unwrap().known.is_empty());

        let copy = crate::home::work_dir().join("run_1");
        std::fs::create_dir_all(copy.parent().unwrap()).unwrap();
        std::fs::rename(&clone, &copy).unwrap();
        git(&copy, &["update-ref", "refs/remotes/origin/main", "HEAD"]);
        approve(&home, &copy, true);
        see(&home, &copy, &[]);
        let clones = [("acme/app".to_string(), copy)];
        record_yes(&PersonClaude::in_home(&home), &clones, &yes("srv")).unwrap();
        assert!(load_record().unwrap().known.is_empty());
    }

    #[test]
    fn a_record_or_approval_that_doesnt_read_is_no_yes() {
        let t = tmp("carrybad");
        let _h = crate::home::testenv::home("own_mcp_carrybad");
        crate::home::ensure().unwrap();
        let (home, clone, run_dir) = merged_fixture(&t.0);
        let run = || plain_run(&home, &clone, &run_dir);
        approve(&home, &clone, true);
        // What says no can't be read: nothing is recorded.
        std::fs::create_dir_all(clone.join(".claude")).unwrap();
        let settings = clone.join(".claude").join("settings.json");
        std::fs::write(&settings, "{").unwrap();
        see(&home, &clone, &[]);
        assert!(!run().0);
        std::fs::remove_file(&settings).unwrap();
        // The record can't be written.
        std::fs::remove_file(bound_path()).unwrap();
        std::fs::create_dir_all(bound_path().join("x")).unwrap();
        let pc = PersonClaude::in_home(&home);
        let clones = [("acme/app".to_string(), clone.clone())];
        assert!(record_unapproved(&pc, &clones, &[], now_ms()).is_err());
        assert!(record_yes(&pc, &clones, &yes("srv")).is_err());
        assert!(!run().0);
        std::fs::remove_dir_all(bound_path()).unwrap();
        // The record doesn't read: asked again from then on.
        std::fs::write(bound_path(), b"not json").unwrap();
        for _ in 0..2 {
            see(&home, &clone, &[]);
            assert_eq!(run(), (false, om::APPROVE_AGAIN_WHY.into()));
        }
    }

    #[test]
    fn local_settings_are_the_persons_while_git_doesnt_track_them() {
        let t = tmp("local");
        let _h = crate::home::testenv::home("own_mcp_local");
        crate::home::ensure().unwrap();
        let (home, clone, _) = merged_fixture(&t.0);
        let approved = || {
            entries(
                &PersonClaude::in_home(&home),
                &[("acme/app".into(), clone.clone())],
            )
            .into_iter()
            .find(|e| e.name == "srv")
            .unwrap()
            .approved
        };
        let local = clone.join(".claude").join("settings.local.json");
        for yes in [
            json!({"enableAllProjectMcpServers": true}),
            json!({"enabledMcpjsonServers": ["srv"]}),
        ] {
            write(&clone.join(".claude").join("settings.json"), &yes);
            assert_eq!(approved(), None, "the repository's own settings");
            write(&local, &yes);
            assert_eq!(approved(), Some(true));
            git(&clone, &["add", "-f", ".claude/settings.local.json"]);
            assert_eq!(approved(), None, "tracked");
            git(
                &clone,
                &["rm", "-q", "--cached", ".claude/settings.local.json"],
            );
            std::fs::remove_file(&local).unwrap();
        }
        // Another spelling the disk opens it by.
        let yes = json!({"enableAllProjectMcpServers": true});
        let spelled = ".claude/\u{17f}ettings.local.json";
        write(&clone.join(spelled), &yes);
        git(&clone, &["add", "-f", spelled]);
        assert_eq!(approved(), None);
        git(&clone, &["rm", "-qf", spelled]);
        // One a commit had, even when git doesn't track it now.
        write(&local, &yes);
        assert_eq!(approved(), Some(true));
        git(&clone, &["checkout", "-qb", "theirs"]);
        git(&clone, &["add", "-f", ".claude/settings.local.json"]);
        git(&clone, &["commit", "-qm", "local"]);
        git(&clone, &["reset", "-q", "HEAD~1"]);
        assert!(local.exists());
        assert_eq!(approved(), None);
        // The folder is a link the repository has.
        std::fs::remove_dir_all(clone.join(".claude")).unwrap();
        write(
            &clone.join("shared").join("settings.local.json"),
            &json!({"enableAllProjectMcpServers": true}),
        );
        std::os::unix::fs::symlink("shared", clone.join(".claude")).unwrap();
        git(&clone, &["add", "-A"]);
        assert_eq!(approved(), None);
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
        assert_eq!((args, out), (r.args(), Vec::new()));

        // Changed after the round let it in, before Claude starts.
        std::fs::write(tree.join("server.js"), "two").unwrap();
        let (_, out) = r.args_now(&tree);
        let why = om::changed_in_round(&["server.js".into()]);
        assert_eq!(out, [("srv".to_string(), why)]);
        let file = read_json(r.file.as_ref().unwrap(), 1 << 20);
        assert_eq!(file, json!({"mcpServers": {}}));

        // Changed in the run's copy only: the clone still matches.
        assert_eq!(
            on_run(&home, &clone, &run_dir, &tree),
            (false, false, changed("server.js"))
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
            let one = fingerprint(&config, &words_of(&config, &|_| None), &tree, &[]);
            assert_eq!(
                one,
                fingerprint(&config, &words_of(&config, &|_| None), &tree, &[]),
                "{word}"
            );
            std::fs::write(&file, "two").unwrap();
            assert_ne!(
                one,
                fingerprint(&config, &words_of(&config, &|_| None), &tree, &[]),
                "{word}"
            );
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
            let one = fingerprint(&config, &words_of(&config, &|_| None), &tree, &[]);
            std::fs::write(tree.join("x.js"), "two").unwrap();
            let same = one == fingerprint(&config, &words_of(&config, &|_| None), &tree, &[]);
            // `cd` in a command line isn't followed.
            assert_eq!(same, config.to_string().contains("cd a"), "{config}");
        }
        // A program that isn't the repository's may update freely.
        let tool = outside.join("tool");
        let config = json!({"command": tool.to_string_lossy()});
        std::fs::write(&tool, "one").unwrap();
        let one = fingerprint(&config, &words_of(&config, &|_| None), &tree, &[]);
        std::fs::write(&tool, "two").unwrap();
        assert_eq!(
            one,
            fingerprint(&config, &words_of(&config, &|_| None), &tree, &[])
        );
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
            ..Default::default()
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
                owners_ticket: true,
                owner_answers: true,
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
        assert!(names.contains(&"checkout-db") && names.contains(&"notes-cloud"));
        assert!(!names.contains(&"design-tokens") && !names.contains(&"unapproved"));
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
                owners_ticket: true,
                owner_answers: true,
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
                owners_ticket: true,
                owner_answers: true,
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

    /// The person's servers of every kind, each with a tool that reads and
    /// one that writes.
    fn every_kind(root: &Path) -> (PathBuf, PathBuf) {
        let home = root.join("home");
        let clone = home.join("code").join("shop");
        let stdio = |c: &str| json!({"command": c});
        write(
            &home.join(".claude.json"),
            &json!({
                "mcpServers": {
                    "orders-db": stdio("two-mcp"),
                    "gmail": stdio("two-mcp"),
                    "stripe": stdio("two-mcp"),
                    "aws-admin": stdio("two-mcp"),
                    "tracker": stdio("two-mcp"),
                    "cleaner": stdio("wipe-mcp"),
                    "coderhelm": stdio("two-mcp"),
                    "filled": {"command": "two-mcp", "env": {"AWS_PROFILE": "${WHICH}"}},
                },
                "projects": { clone.to_string_lossy(): {
                    "mcpServers": {"shop-db": stdio("two-mcp")},
                }}
            }),
        );
        write(
            &clone.join(".mcp.json"),
            &json!({"mcpServers": {"from-the-repo": stdio("two-mcp")}}),
        );
        write(
            &home.join(".claude/settings.json"),
            &json!({"enabledPlugins": {"kit@tools": true}}),
        );
        write(
            &home.join(".claude/plugins/cache/tools/kit/1.0.0/.mcp.json"),
            &json!({"mcpServers": {"mail": stdio("two-mcp")}}),
        );
        (home, clone)
    }

    fn two_tools(c: &Value) -> Option<Vec<McpTool>> {
        let tool = |name: &str, read_only, destructive| McpTool {
            name: name.into(),
            read_only,
            destructive,
        };
        Some(match c["command"].as_str()? {
            "wipe-mcp" => vec![tool("read", true, false), tool("wipe", false, true)],
            _ => vec![tool("read", true, false), tool("write", false, false)],
        })
    }

    #[test]
    fn every_server_the_person_set_up_is_on_and_what_may_write_asks() {
        let t = tmp("every-kind");
        let _h = crate::home::testenv::home("own_mcp_every_kind");
        let (home, clone) = every_kind(&t.0);
        let run_dir = t.0.join("run");
        std::fs::create_dir_all(&run_dir).unwrap();
        let account = parse_connectors(MCP_LIST);
        let live = [
            "orders-db",
            "gmail",
            "stripe",
            "aws-admin",
            "shop-db",
            "plugin_kit_mail",
        ];
        let env = |k: &str| match k {
            "PATH" => Some("/usr/bin".to_string()),
            "WHICH" => Some("prod-admin".to_string()),
            _ => None,
        };
        let newer = std::cell::Cell::new(true);
        let run = |choices: &[McpChoice], always: &[AllowedTool], owners_ticket| {
            for_run_at(
                &PersonClaude::in_home(&home),
                &RunInput {
                    run_dir: &run_dir,
                    repo: "fernway/shop",
                    clones: vec![("fernway/shop".into(), clone.clone())],
                    tree: &run_dir,
                    choices,
                    always,
                    owners_ticket,
                    owner_answers: newer.get(),
                    policy: &OwnMcpPolicy::default(),
                    safe: &[],
                    env: &env,
                    connectors: Some(&account),
                    runs_claude: None,
                    apart: None,
                },
                &two_tools,
            )
        };
        let r = run(&[], &[], true);
        let names: Vec<&str> = r.servers.iter().map(|s| s.name.as_str()).collect();
        for n in live
            .iter()
            .chain(&["tracker", "cleaner", "claude_ai_Notion"])
        {
            assert!(names.contains(n), "{n} is off: {names:?}");
        }
        for n in ["coderhelm", "from-the-repo", "claude_ai_Gmail", "filled"] {
            assert!(!names.contains(&n), "{n} is on");
        }
        // What was filled in looks like production: named, and the round
        // goes on without it.
        let left = r.dropped.iter().find(|d| d.item == "filled").unwrap();
        assert!(left.why.ends_with(om::PRODUCTION_WHY), "{}", left.why);
        assert!(crate::prodguard::risks(&r.pairs, "fernway/shop", &[]).is_empty());
        // Read only tools run, but a live system's; no other tool does.
        assert_eq!(r.allow, ["mcp__cleaner__read", "mcp__tracker__read"]);

        // A saved Always is that one tool, there and nowhere else.
        let always: Vec<AllowedTool> = live
            .iter()
            .chain(&["claude_ai_Notion"])
            .map(|s| AllowedTool {
                server: s.to_string(),
                tool: "read".into(),
                repo: "fernway/shop".into(),
                note: String::new(),
                on: true,
            })
            .collect();
        let r = run(&[], &always, true);
        for s in live {
            assert!(r.allow.contains(&format!("mcp__{s}__read")), "{s}");
        }
        assert!(!r.allow.iter().any(|a| a.ends_with("__write")));
        assert!(!r.allow.iter().any(|a| a.ends_with("__wipe")));

        // Turned on by the person: its read only tools run.
        let on = [McpChoice {
            server: "orders-db".into(),
            on: true,
            ..Default::default()
        }];
        let r = run(&on, &[], true);
        assert!(r.allow.contains(&"mcp__orders-db__read".to_string()));
        assert!(!r.allow.contains(&"mcp__stripe__read".to_string()));

        // A server that doesn't say only the owner answers: live systems
        // and what can delete stay off, but the one turned on.
        newer.set(false);
        let r = run(&on, &[], true);
        let names: Vec<&str> = r.servers.iter().map(|s| s.name.as_str()).collect();
        for n in live.iter().chain(&["cleaner"]) {
            assert_eq!(names.contains(n), *n == "orders-db", "{n}");
        }
        assert!(names.contains(&"tracker") && names.contains(&"claude_ai_Notion"));
        newer.set(true);

        // Somebody else's ticket: a live system asks whatever was saved.
        let r = run(&on, &always, false);
        assert_eq!(r.allow, ["mcp__cleaner__read", "mcp__tracker__read"]);
    }

    #[test]
    fn a_remote_server_says_how_its_last_round_went() {
        let _h = crate::home::testenv::home("own_mcp_states");
        let e = Entry {
            name: "notes".into(),
            scope: McpScope::User,
            repo: String::new(),
            config: json!({"type": "http", "url": "https://mcp.notes.example/mcp"}),
            approved: None,
        };
        let now = || {
            let mut s = server_of(&e, None, &[], "fernway/shop");
            s.repo = "fernway/shop".into();
            s
        };
        assert_eq!(now().state, Some(McpState::NeedsSignIn));
        keep_states(&[now()], &BTreeMap::new());
        assert_eq!(now().state, None);
        for (word, state) in [
            ("failed", McpState::Unreachable),
            ("needs-auth", McpState::NeedsSignIn),
        ] {
            keep_states(&[now()], &[("notes".to_string(), word.to_string())].into());
            assert_eq!(now().state, Some(state));
        }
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
                    ..Default::default()
                }],
                always: &[],
                owners_ticket: true,
                owner_answers: true,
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
                owners_ticket: true,
                owner_answers: true,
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
            unreachable: false,
        };
        assert_eq!(
            account(),
            vec![
                c("Notion", true),
                c("Google Drive", true),
                c("Gmail", false),
                Connector {
                    unreachable: true,
                    ..c("Fernway Orders", false)
                },
            ]
        );
        // One that couldn't be reached stays on; one not connected is off.
        let quiet = connector_server(&account()[3]);
        assert!(quiet.default_on);
        assert_eq!(quiet.state, Some(McpState::Unreachable));
        let off = connector_server(&account()[2]);
        assert!(!off.default_on);
        assert_eq!(off.state, Some(McpState::NotConnected));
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
                state: None,
                left_out: String::new(),
                look: String::new(),
                shown: None,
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
        assert!(at("On this machine") < at("From your repositories"));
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
        assert!(text.contains("From your repositories\n  none\n"), "{text}");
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
                owners_ticket: true,
                owner_answers: true,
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
            ..Default::default()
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
        assert_eq!(on, vec!["claude_ai_Notion", "claude_ai_Fernway_Orders"]);
        assert_eq!(
            r.deny,
            vec![
                "claude.ai Google Drive",
                "claude.ai Gmail",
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
        assert_eq!(r.used.len(), 2);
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
        assert_eq!(settings["deniedMcpServers"].as_array().unwrap().len(), 4);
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
                ..Default::default()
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
            // As Your machine sends it: from what was listed last.
            let known = load_record().unwrap_or_default().known;
            let k = known.get(&bound_key("larkspur/checkout", "unapproved"));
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
                        repo: "larkspur/checkout".into(),
                        look: k.map(|k| k.look.clone()).unwrap_or_default(),
                    }],
                    always: &[],
                    owners_ticket: true,
                    owner_answers: true,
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
        record_unapproved(&pc, &clones, &[], now_ms()).unwrap();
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
            {"name": "bad name"},
            {"name": "get_item", "annotations": {"readOnlyHint": true}},
            {"name": "get.item"}
        ]}});
        let t = tools_of(&a);
        assert_eq!(t.len(), 4);
        assert!(!t[3].read_only);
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
            approved: vec![],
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
                    state: None,
                    left_out: String::new(),
                    look: String::new(),
                    shown: None,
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
                    state: None,
                    left_out: String::new(),
                    look: String::new(),
                    shown: None,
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
                repo: "larkspur/checkout".into(),
                ..Default::default()
            }],
            &OwnMcpPolicy::default(),
        );
        assert!(
            text.contains("orders-db     on   larkspur/checkout's .mcp.json, you turned it on"),
            "{text}"
        );
    }
}
