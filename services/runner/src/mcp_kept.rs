//! A repository's MCP server as this machine keeps it, to say later what
//! changed: its [`McpView`], and a salted hash of each part. The hashes
//! never leave the machine, and no value is kept.

use std::collections::{BTreeMap, BTreeSet};

use runner_api::mcp_shown::{self as shown, McpChange, McpHow, McpPart, McpView};
use runner_api::own_mcp::McpTransport;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::own_mcp::transport;

#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Kept {
    pub view: McpView,
    /// By part and name.
    sums: BTreeMap<String, String>,
}

/// Every part of a server, as its config has it.
fn parts(config: &Value) -> Vec<(McpPart, String, Value)> {
    let mut out = Vec::new();
    for (key, v) in config.as_object().into_iter().flatten() {
        let named = |part: McpPart| -> Vec<(McpPart, String, Value)> {
            let m = v.as_object().into_iter().flatten();
            m.map(|(k, v)| (part, k.clone(), v.clone())).collect()
        };
        match key.as_str() {
            "command" => out.push((McpPart::Command, String::new(), v.clone())),
            "args" => out.push((McpPart::Arguments, String::new(), v.clone())),
            "url" => out.push((McpPart::Address, String::new(), v.clone())),
            "env" if v.is_object() => out.extend(named(McpPart::Env)),
            "headers" if v.is_object() => out.extend(named(McpPart::Header)),
            _ => out.push((McpPart::Other, key.clone(), v.clone())),
        }
    }
    out
}

fn key(part: McpPart, name: &str) -> String {
    let part = match part {
        McpPart::Command => "command",
        McpPart::Arguments => "args",
        McpPart::Address => "url",
        McpPart::Env => "env",
        McpPart::Header => "header",
        McpPart::File => "file",
        McpPart::Other => "other",
    };
    format!("{part}\n{name}")
}

fn part_of(key: &str) -> (McpPart, &str) {
    let (part, name) = key.split_once('\n').unwrap_or((key, ""));
    let part = match part {
        "command" => McpPart::Command,
        "args" => McpPart::Arguments,
        "url" => McpPart::Address,
        "env" => McpPart::Env,
        "header" => McpPart::Header,
        "file" => McpPart::File,
        _ => McpPart::Other,
    };
    (part, name)
}

static NOTHING: Value = Value::Null;

/// A key of the config when its transport uses it: a program's
/// (`starts`), or an address's.
fn part_used<'a>(config: &'a Value, key: &str, starts: bool) -> &'a Value {
    if starts == matches!(key, "url" | "headers") {
        &NOTHING
    } else {
        &config[key]
    }
}

impl Kept {
    /// `files` are the repository's files it names, each with a hash of
    /// what is in it.
    pub fn of(config: &Value, files: &BTreeMap<String, String>, salt: &str) -> Kept {
        let sum = |text: &str| {
            let mut h = Sha256::new();
            h.update(salt.as_bytes());
            h.update([0]);
            h.update(text.as_bytes());
            hex::encode(h.finalize())
        };
        let mut sums = BTreeMap::new();
        for (part, name, v) in parts(config) {
            sums.insert(key(part, &name), sum(&v.to_string()));
        }
        for (name, hash) in files {
            sums.insert(key(McpPart::File, name), sum(hash));
        }
        Kept {
            view: Kept::view_of(config, files),
            sums,
        }
    }

    /// A server as its person sees it, with nothing kept to compare later.
    pub fn view_of(config: &Value, files: &BTreeMap<String, String>) -> McpView {
        // Only what a run would use: the same choice as [`crate::own_mcp::run_entry`].
        let starts = transport(config) == McpTransport::Stdio;
        let used = |k: &str| part_used(config, k, starts);
        let command = used("command").as_str().unwrap_or_default();
        // An argument that isn't text is shown as it is written.
        let args: Vec<String> = used("args")
            .as_array()
            .into_iter()
            .flatten()
            .map(|a| a.as_str().map_or_else(|| a.to_string(), String::from))
            .collect();
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        let names = |k: &str| -> Vec<String> {
            let m = used(k).as_object().into_iter().flatten();
            m.map(|(k, _)| shown::text(k)).collect()
        };
        let mut view = McpView {
            command: shown::text(command),
            args: shown::args(command, &args),
            address: shown::text(used("url").as_str().unwrap_or_default()),
            env: names("env"),
            headers: names("headers"),
            files: files.keys().map(|f| shown::printable(f)).collect(),
            downloads: shown::downloads(command, &args),
            ..Default::default()
        };
        view.hidden = [&view.command, &view.address]
            .into_iter()
            .chain(&view.args)
            .chain(&view.env)
            .chain(&view.headers)
            .map(|s| shown::hidden_in(s))
            .sum();
        view.fit()
    }

    /// What differs in `now` from this one.
    pub fn changes(&self, now: &Kept) -> Vec<McpChange> {
        let keys: BTreeSet<&String> = self.sums.keys().chain(now.sums.keys()).collect();
        keys.into_iter()
            .filter_map(|k| {
                let how = match (self.sums.get(k), now.sums.get(k)) {
                    (None, Some(_)) => McpHow::Added,
                    (Some(_), None) => McpHow::Removed,
                    (a, b) if a != b => McpHow::Changed,
                    _ => return None,
                };
                let (part, name) = part_of(k);
                let same = match part {
                    McpPart::Command => self.view.command == now.view.command,
                    McpPart::Arguments => self.view.args == now.view.args,
                    McpPart::Address => self.view.address == now.view.address,
                    _ => false,
                };
                Some(McpChange {
                    part,
                    how,
                    name: shown::text(name),
                    unseen: how == McpHow::Changed && same,
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// The two sides of a comparison share it.
    static SALT: std::sync::LazyLock<String> =
        std::sync::LazyLock::new(|| format!("{:016x}", rand::random::<u64>()));

    fn kept(config: Value, file: &str) -> Kept {
        let files = BTreeMap::from([("tools/server.js".to_string(), file.to_string())]);
        Kept::of(&config, &files, &SALT)
    }

    #[test]
    fn a_change_is_named_and_no_value_is_kept() {
        let was = kept(
            json!({"command": "node", "args": ["tools/server.js", "--token", "pa55one"],
                "env": {"MODE": "blue", "OLD": "gone"}}),
            "1",
        );
        let now = kept(
            json!({"command": "node", "args": ["tools/server.js", "--token", "pa55two"],
                "env": {"MODE": "green", "NEW": "here"}, "timeout": 5}),
            "2",
        );
        let said = |part, how, name: &str, unseen| McpChange {
            part,
            how,
            name: name.into(),
            unseen,
        };
        assert_eq!(
            was.changes(&now),
            [
                said(McpPart::Arguments, McpHow::Changed, "", true),
                said(McpPart::Env, McpHow::Changed, "MODE", false),
                said(McpPart::Env, McpHow::Added, "NEW", false),
                said(McpPart::Env, McpHow::Removed, "OLD", false),
                said(McpPart::File, McpHow::Changed, "tools/server.js", false),
                said(McpPart::Other, McpHow::Added, "timeout", false),
            ]
        );
        assert_eq!(now.view.hidden, 1);
        let all = serde_json::to_string(&[was, now]).unwrap();
        for never in ["pa55", "blue", "green", "gone", "here"] {
            assert!(!all.contains(never), "{never}: {all}");
        }
    }

    #[test]
    fn the_view_has_what_a_run_would_use() {
        let all = |kind: Value| {
            let mut c = json!({"command": "node", "args": ["x.js"], "env": {"MODE": "blue"},
                "url": "https://mcp.example.com", "headers": {"X-Team": "blue"}});
            if !kind.is_null() {
                c["type"] = kind;
            }
            let run = crate::own_mcp::run_entry(&c, &|_| None).unwrap();
            let v = kept(c, "1").view;
            assert_eq!(v.command, run["command"].as_str().unwrap_or_default());
            assert_eq!(v.address, run["url"].as_str().unwrap_or_default());
            assert_eq!(v.args.len(), run["args"].as_array().map_or(0, Vec::len));
            assert_eq!(v.env.len(), run["env"].as_object().map_or(0, |m| m.len()));
            assert_eq!(
                v.headers.len(),
                run["headers"].as_object().map_or(0, |m| m.len())
            );
            v.command
        };
        assert_eq!(all(json!("stdio")), "node");
        for kind in [json!("http"), json!("sse"), Value::Null] {
            assert_eq!(all(kind), "");
        }
    }

    #[test]
    fn the_same_server_has_no_change() {
        let a = json!({"type": "http", "url": "https://mcp.example.com", "headers": {"X": "1"}});
        assert!(kept(a.clone(), "1").changes(&kept(a, "1")).is_empty());
    }
}
