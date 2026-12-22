//! The MCP reference: every tool `/mcp` lists, and every tool a local run's
//! token lists, as data for the docs (`docs/api/mcp-tools.json`).
//!
//! The docs site reads that file at the platform commit it pins and renders
//! its MCP reference from it, so the reference is never typed by hand. Its
//! checks fail when a page names a tool that isn't here, or when a tool here
//! has no place in the docs. The test below fails when the committed file is
//! not what the registry says now:
//!
//! UPDATE_MCP_TOOLS=1 cargo test -p gateway mcp_reference
//!
//! The role a tool needs is worked out from the routes it calls, with the
//! same capability table the dashboard's routes are checked against
//! (`permissions::CAPABILITIES`), so a route moving to another capability
//! moves the docs too.

use std::collections::BTreeSet;

use serde_json::{json, Map, Value};

use crate::mcp_oauth::{self, KNOWLEDGE_SCOPE, READ_SCOPE, WRITE_SCOPE};
use crate::permissions::{self, role_level};
use crate::routes::chat_work;

/// What a tool's role is decided by.
enum Gate {
    /// The routes the tool calls: each one's capability.
    Routes(&'static [&'static str]),
    /// A capability by its key.
    Capability(&'static str),
    /// Each kind or base the call names decides on its own.
    PerKind(Vec<&'static str>),
    /// Nothing beyond being on the team.
    Anyone,
}

/// The routes behind a team lookup (`mcp_lookups`), the knowledge tools
/// (`mcp_knowledge`) and the data tools (`mcp_data`). `None` for a tool
/// this table doesn't know: the test fails until it is added.
fn lookup_gate(name: &str) -> Option<Gate> {
    use crate::mcp_lookups as ml;
    const CHAT: &[&str] = &[ml::CHAT_ROUTE];
    const MAP: &[&str] = &[ml::MAP_ROUTE];
    const RUNS: &[&str] = &["api::list_runs"];
    const PRS: &[&str] = &["reviewer::open_prs"];
    const DATA: &[&str] = &[crate::mcp_data::DATA_SOURCES_ROUTE];
    let kinds = |tools: &[&str]| {
        Gate::PerKind(
            chat_work::KINDS
                .iter()
                .filter(|k| tools.contains(&k.tool))
                .map(|k| k.handler)
                .collect(),
        )
    };
    Some(match name {
        ml::CODERHELM_DOCS => Gate::Anyone,
        ml::SEARCH | ml::FETCH | ml::LIST_BASES => Gate::PerKind(
            chat_work::KINDS
                .iter()
                .map(|k| k.handler)
                .chain([ml::CHAT_ROUTE, ml::MAP_ROUTE])
                .collect(),
        ),
        ml::FIND_TICKETS | ml::FIND_RUNS => Gate::Routes(RUNS),
        ml::FIND_PULL_REQUESTS => Gate::Routes(PRS),
        ml::FIND_FINDINGS => kinds(&[chat_work::FINDINGS, chat_work::RECORDS]),
        ml::INFRA_RESOURCES => Gate::PerKind(
            chat_work::KINDS
                .iter()
                .filter(|k| k.key == "resources")
                .map(|k| k.handler)
                .collect(),
        ),
        ml::CODE_SEARCH | ml::READ_FILE | ml::CODE_SYMBOL | ml::HISTORY => Gate::Routes(CHAT),
        n if n.starts_with("map_") => Gate::Routes(MAP),
        crate::mcp_data::DATA_SOURCES | crate::mcp_data::DATA_QUERY => Gate::Routes(DATA),
        crate::mcp_knowledge::SEARCH | crate::mcp_knowledge::LIST => Gate::Capability("brain_ask"),
        _ => return None,
    })
}

/// The lowest and highest built-in role a set of routes needs, and their
/// capabilities. A route in no capability is open to everyone on the team.
fn roles_of(handlers: &[&str]) -> (&'static str, &'static str, Vec<&'static str>) {
    let mut caps: Vec<&'static str> = Vec::new();
    let mut lo = "owner";
    let mut hi = "viewer";
    for h in handlers {
        let (key, role) = match permissions::handler_capability(h) {
            Some(c) => (Some(c.key), c.min_role),
            None => (None, "viewer"),
        };
        if let Some(k) = key {
            if !caps.contains(&k) {
                caps.push(k);
            }
        }
        if role_level(role) < role_level(lo) {
            lo = role;
        }
        if role_level(role) > role_level(hi) {
            hi = role;
        }
    }
    if handlers.is_empty() {
        lo = "viewer";
    }
    (lo, hi, caps)
}

/// A tool's role: `role` lets someone use it at all, `role_max` does every
/// part of it (they differ when the kind of work decides, as for
/// `start_fix`). For a tool that acts, the role is at least the one that
/// acts in the dashboard (member) when its routes say less.
fn role_entry(gate: &Gate) -> Value {
    let (lo, hi, caps, per_kind) = match gate {
        Gate::Routes(hs) => {
            let (lo, hi, caps) = roles_of(hs);
            (lo, hi, caps, false)
        }
        Gate::Capability(k) => {
            let c = permissions::capability(k).expect("a known capability");
            (c.min_role, c.min_role, vec![c.key], false)
        }
        Gate::PerKind(hs) => {
            let (lo, hi, caps) = roles_of(hs);
            (lo, hi, caps, true)
        }
        Gate::Anyone => ("viewer", "viewer", vec![], false),
    };
    json!({
        "role": lo,
        "role_max": hi,
        "role_by_kind": per_kind,
        "capabilities": caps,
    })
}

/// One input of a tool, from its JSON schema.
fn inputs(schema: &Value) -> Vec<Value> {
    let required: BTreeSet<&str> = schema["required"]
        .as_array()
        .map(|r| r.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    let Some(props) = schema["properties"].as_object() else {
        return Vec::new();
    };
    props
        .iter()
        .map(|(name, p)| {
            let mut o = Map::new();
            o.insert("name".into(), json!(name));
            let ty = match &p["type"] {
                Value::String(s) => s.clone(),
                Value::Array(a) => a
                    .iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join(" or "),
                _ => "any".into(),
            };
            o.insert("type".into(), json!(ty));
            o.insert("required".into(), json!(required.contains(name.as_str())));
            if let Some(d) = p["description"].as_str() {
                o.insert("description".into(), json!(d));
            }
            if let Some(e) = p["enum"].as_array() {
                o.insert("values".into(), json!(e));
            }
            Value::Object(o)
        })
        .collect()
}

fn entry(listing: &Value, write: bool, scopes: &[&str], gate: &Gate) -> Value {
    let mut t = json!({
        "name": listing["name"],
        "title": listing["title"],
        "description": listing["description"],
        "access": if write { "act" } else { "read" },
        "scopes": scopes,
        "inputs": inputs(&listing["inputSchema"]),
    });
    let role = role_entry(gate);
    for k in ["role", "role_max", "role_by_kind", "capabilities"] {
        t[k] = role[k].clone();
    }
    // Acting is a member's at least, whatever the route's own row says.
    if write && role_level(t["role"].as_str().unwrap_or("viewer")) < role_level("member") {
        t["role"] = json!("member");
        if role_level(t["role_max"].as_str().unwrap_or("viewer")) < role_level("member") {
            t["role_max"] = json!("member");
        }
    }
    t
}

/// The reference, as `docs/api/mcp-tools.json` holds it.
pub fn reference() -> Value {
    let mut tools = Vec::new();
    for t in crate::mcp_server::TOOLS {
        let scopes: Vec<&str> = if t.write {
            vec![WRITE_SCOPE]
        } else {
            vec![READ_SCOPE]
        };
        tools.push(entry(
            &t.listing(),
            t.write,
            &scopes,
            &Gate::Routes(t.handlers),
        ));
    }
    for l in crate::mcp_knowledge::listing() {
        let name = l["name"].as_str().unwrap_or_default();
        let gate = lookup_gate(name).unwrap_or(Gate::Anyone);
        tools.push(entry(&l, false, &[KNOWLEDGE_SCOPE], &gate));
    }
    for t in crate::mcp_lookups::TOOLS {
        let gate = lookup_gate(t.name).unwrap_or(Gate::Anyone);
        tools.push(entry(&t.listing(), false, t.scopes, &gate));
    }

    let run_tools: Vec<Value> = crate::routes::local_runs::mcp::tools_list()["tools"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .iter()
        .map(|l| {
            json!({
                "name": l["name"],
                "title": l["title"],
                "description": l["description"],
                "inputs": inputs(&l["inputSchema"]),
            })
        })
        .collect();
    let opt_in: Vec<&str> = runner_api::data::TEAM_DATA_TOOLS
        .iter()
        .chain(runner_api::data::INFRA_TOOLS)
        .copied()
        .chain([runner_api::data::TEAM_TOOL])
        .collect();

    let scopes: Vec<Value> = mcp_oauth::SCOPES
        .iter()
        .map(|s| {
            json!({
                "scope": s,
                "name": mcp_oauth::scope_plain(s),
                "label": mcp_oauth::scope_label(s),
                "first_sign_in": crate::mcp_server::FIRST_SCOPES.contains(s),
            })
        })
        .collect();
    let roles: Vec<Value> = permissions::ROLES
        .iter()
        .map(|r| json!({ "key": r.key, "label": r.label, "summary": r.summary }))
        .collect();

    json!({
        "$comment": "Generated from the MCP tool registry by services/gateway/src/mcp_reference.rs. Do not edit; run `UPDATE_MCP_TOOLS=1 cargo test -p gateway mcp_reference` in services/.",
        "protocol_versions": crate::mcp_server::PROTOCOL_VERSIONS,
        "calls_per_minute": crate::mcp_server::CALLS_PER_MINUTE,
        "run_calls_per_minute": crate::routes::local_runs::mcp::CALLS_PER_MINUTE,
        "scopes": scopes,
        "roles": roles,
        "tools": tools,
        "run_tools": run_tools,
        "run_tools_by_admin_switch": opt_in,
    })
}

/// The reference as the committed file holds it: pretty JSON and a newline.
pub fn reference_json() -> String {
    let mut s = serde_json::to_string_pretty(&reference()).expect("JSON");
    s.push('\n');
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    fn committed_path() -> std::path::PathBuf {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/api/mcp-tools.json")
    }

    /// Fails when the committed reference is not what the registry says.
    /// Run with UPDATE_MCP_TOOLS=1 to write it.
    #[test]
    fn mcp_reference_committed_file_matches_the_registry() {
        let generated = reference_json();
        let path = committed_path();
        if std::env::var("UPDATE_MCP_TOOLS").is_ok_and(|v| v == "1") {
            std::fs::write(&path, &generated).unwrap();
            return;
        }
        let committed = std::fs::read_to_string(&path).unwrap_or_default();
        assert!(
            committed == generated,
            "docs/api/mcp-tools.json is out of date with the MCP tool registry. Run \
             `UPDATE_MCP_TOOLS=1 cargo test -p gateway mcp_reference` in services/ and commit the result.\n{}",
            crate::doc_diff::diff(&committed, &generated)
        );
    }

    /// The reference lists exactly what a person's connection with every
    /// scope is offered, once each.
    #[test]
    fn mcp_reference_lists_every_tool_once() {
        let all: BTreeSet<&'static str> = mcp_oauth::SCOPES.iter().copied().collect();
        let listed = crate::mcp_server::tools_for(false, &all, false);
        let listed: BTreeSet<String> = listed["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap().to_string())
            .collect();
        let r = reference();
        let names: Vec<String> = r["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap().to_string())
            .collect();
        let unique: BTreeSet<String> = names.iter().cloned().collect();
        assert_eq!(unique.len(), names.len(), "a tool is listed twice");
        assert_eq!(unique, listed);
    }

    /// Every lookup, knowledge and data tool says what decides its role.
    #[test]
    fn mcp_reference_knows_every_lookup_tools_gate() {
        for t in crate::mcp_lookups::TOOLS {
            assert!(
                lookup_gate(t.name).is_some(),
                "{}: add it to lookup_gate",
                t.name
            );
        }
        for l in crate::mcp_knowledge::listing() {
            let n = l["name"].as_str().unwrap();
            assert!(lookup_gate(n).is_some(), "{n}: add it to lookup_gate");
        }
    }

    #[test]
    fn mcp_reference_roles_follow_the_capability_table() {
        let r = reference();
        let entry = |n: &str| {
            r["tools"]
                .as_array()
                .unwrap()
                .iter()
                .find(|t| t["name"] == n)
                .cloned()
                .unwrap()
        };
        assert_eq!(entry("list_runs")["role"], "viewer");
        assert_eq!(entry("list_runs")["access"], "read");
        assert_eq!(entry("start_run")["role"], "member");
        assert_eq!(entry("start_run")["access"], "act");
        assert_eq!(entry("start_run")["scopes"], json!([WRITE_SCOPE]));
        assert_eq!(entry("where_work_runs")["role"], "admin");
        assert_eq!(entry("add_team_rules")["role"], "admin");
        assert_eq!(entry("data_query")["role"], "admin");
        assert_eq!(entry("knowledge_search")["role"], "member");
        // A security fix is an admin's, an alert's fix a member's.
        assert_eq!(entry("start_fix")["role"], "member");
        assert_eq!(entry("start_fix")["role_max"], "admin");
        // Inputs come from the schema, with what is required.
        let get = entry("get_run");
        let id = get["inputs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|i| i["name"] == "run_id")
            .cloned()
            .unwrap();
        assert_eq!(id["required"], true);
        // The run token's own tools are there.
        let run: Vec<&str> = r["run_tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap())
            .collect();
        assert!(run.contains(&"report_step") && run.contains(&"ask"));
        assert!(r["run_tools_by_admin_switch"]
            .as_array()
            .unwrap()
            .contains(&json!("db_query")));
    }
}
