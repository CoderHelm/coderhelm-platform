//! The team's data sources on `/mcp`: `data_sources` lists what the
//! person's AI tool may query, `data_query` runs one read. They are the
//! reads CoderHelm's planner, coder, reviewer and Chat make: the team's
//! databases and warehouses (`db_query`), logs (`logs_search`), REST APIs
//! (`api_get`), metrics, New Relic, Airflow, WAF, the AWS reads of the
//! team's connected accounts and the team's own approved tools
//! (`tool_<name>`), whatever the worker offers today, so a read the agents
//! gain is here too without a change to this file.
//!
//! - **One path**: the worker runs them, through the same shared layer Chat
//!   uses (`lookups::worker_tools` and `lookups::worker`): the same checks
//!   (one SELECT in a read-only transaction rolled back, hidden fields
//!   replaced, the source's limits), the same rate limits and the same
//!   lookup log on the Data sources page. Nothing of a connection's key or
//!   password reaches the app.
//! - **The person's permissions**: the connection must hold `data:read`,
//!   and the person's role must open the Data sources page's lookup
//!   ([`DATA_SOURCES_ROUTE`]), the same check local runs make. A source
//!   kept to some repositories answers only for those.
//! - **Audit**: the call is in the team's log before it runs (`mcp_call`,
//!   the tool and source, never the query's words) and after
//!   (`mcp_result`), as every lookup on `/mcp` is.
//! - **Needs access**: a read the team's AWS role or the source refuses
//!   comes back as the worker words it for the agents: what is missing and
//!   who adds it. A role that doesn't open data sources is told to ask an
//!   admin or owner.

use serde_json::{json, Value};

use crate::lookups::{self, DATA_NOTE};
use crate::mcp_lookups::{Answer, Env, Fail};
use crate::mcp_oauth::DATA_SCOPE;
use crate::mcp_server::Refusal;
use crate::permissions::{resolve_access, Access, Holder};
use crate::routes::plan_chat_tools::{self, ChatScope, WorkerTools};

pub const DATA_SOURCES: &str = "data_sources";
pub const DATA_QUERY: &str = "data_query";

/// The dashboard route whose check decides who may query the team's data
/// sources: the Data sources page's lookup, as for local runs.
pub const DATA_SOURCES_ROUTE: &str = crate::routes::local_runs::data::DATA_SOURCES_ROUTE;

/// The worker's read tools that are not data sources: skills and team
/// agents (`list_skills`, `get_skill`), the code graph (`code_symbol`) and
/// history (`history`) and knowledge (`knowledge_search`) have tools of
/// their own here.
const NOT_DATA: &[&str] = &[
    "read_skill",
    "read_skill_file",
    "ask_team_agent",
    "github_history",
    "search_knowledge",
];

/// The longest answer one read gives the app (characters).
pub const ANSWER_MAX: usize = 16_000;

pub fn is_tool(name: &str) -> bool {
    name == DATA_SOURCES || name == DATA_QUERY
}

/// A worker tool that reads one of the team's data sources: a read-only
/// tool in the registry, or one of the team's approved tools, that isn't a
/// skill, the code graph, history or knowledge.
pub fn is_data_tool(name: &str) -> bool {
    if name.is_empty() || name.contains("__") || NOT_DATA.contains(&name) {
        return false;
    }
    if name.starts_with("graph_") {
        return false;
    }
    name.starts_with("tool_") || common::tool_registry::is_read_only(name)
}

/// The decision for a data read: the connection's scope, then the person's
/// role exactly as the Data sources page decides it.
pub fn decide(
    scopes: &std::collections::BTreeSet<&'static str>,
    holder: &Holder,
) -> Result<(), Refusal> {
    if !scopes.contains(DATA_SCOPE) {
        return Err(Refusal::Scope(DATA_SCOPE));
    }
    match resolve_access(holder, Some(DATA_SOURCES_ROUTE)) {
        Access::Allow { .. } => Ok(()),
        Access::Deny { capability } => Err(Refusal::Role(capability)),
    }
}

/// What a person is told when their role doesn't open data sources.
pub fn needs_access(label: &str) -> String {
    format!(
        "Your role doesn't include the team's data sources ({label}), so CoderHelm doesn't query them for you here either. Ask an admin or owner to give your role that access on Settings, Roles."
    )
}

fn refuse(r: Result<(), Refusal>) -> Result<(), Fail> {
    match r {
        Ok(()) => Ok(()),
        Err(Refusal::Scope(s)) => Err(Fail::Scope(s)),
        Err(Refusal::Role(c)) => Err(Fail::Message(needs_access(c.label))),
        Err(Refusal::NotForApps) => Err(Fail::Message("That isn't a read apps may make.".into())),
    }
}

/// The data tools of a worker setup answer, in its order.
pub fn data_tools(w: &WorkerTools) -> Vec<Value> {
    w.tools
        .iter()
        .filter(|t| is_data_tool(t["name"].as_str().unwrap_or("")))
        .map(|t| {
            json!({
                "tool": t["name"],
                "description": t["description"],
                "input_schema": t["input_schema"],
            })
        })
        .collect()
}

/// The repository a read is for: one of the team's, or none.
fn repo_of(asked: &str, repos: &[common::repo_read::RepoInfo]) -> Result<(String, String), Fail> {
    let a = asked.trim();
    if a.is_empty() {
        return Ok((String::new(), String::new()));
    }
    repos
        .iter()
        .find(|r| r.name.eq_ignore_ascii_case(a))
        .or_else(|| repos.iter().find(|r| r.short().eq_ignore_ascii_case(a)))
        .map(|r| (r.name.clone(), r.branch.clone()))
        .ok_or_else(|| Fail::Message("repo must be one of the team's repositories.".into()))
}

fn scope_for(env: &Env, repo: String, branch: String) -> ChatScope {
    ChatScope {
        team_id: env.claims.team_id.clone(),
        chat_id: plan_chat_tools::chat_id(Some(&format!("mcp-{}", env.grant_id))),
        repo,
        branch,
        first: false,
        brain: true,
        mcp: true,
    }
}

/// Pure: the answer of one read, fenced as data and cut to [`ANSWER_MAX`].
pub fn fenced(tool: &str, text: &str) -> Result<Value, Fail> {
    let t = text.trim();
    if t.contains("isn't one of the plan chat's tools") || t == "Not available here." {
        return Err(Fail::Message(format!(
            "{tool} isn't one of the data sources open here. Call data_sources for the list."
        )));
    }
    if t.starts_with("Error: that couldn't be read right now") {
        return Err(Fail::Message(
            "CoderHelm couldn't reach the team's data sources just now. Try again in a minute."
                .into(),
        ));
    }
    let cut = t.chars().count() > ANSWER_MAX;
    let body: String = t.chars().take(ANSWER_MAX).collect();
    let mut v = json!({ "tool": tool, "note": DATA_NOTE, "data": body });
    if cut {
        v["cut"] = json!(format!(
            "The answer was cut at {ANSWER_MAX} characters: narrow the read (fewer rows, a shorter window)."
        ));
    }
    Ok(v)
}

/// Runs `data_sources` or `data_query` for the person behind `env`.
pub async fn run(env: &Env, tool: &str, args: &Value) -> Result<Answer, Fail> {
    refuse(decide(&env.scopes, &env.holder))?;
    let repos = crate::routes::brain::load_repos(&env.state, &env.claims.team_id).await;
    let (repo, branch) = repo_of(args["repo"].as_str().unwrap_or(""), &repos)?;
    let scope = scope_for(env, repo, branch);
    let offered = lookups::worker_tools(&env.state, &scope).await;
    let tools = data_tools(&offered);
    match tool {
        DATA_SOURCES => Ok(Answer {
            value: json!({
                "tools": tools,
                "note": if tools.is_empty() {
                    "No data source is connected and open to this repository yet: an admin connects them on CoderHelm's Data sources page."
                } else {
                    "Call data_query with tool and input (matching its input_schema). Every read is read only, runs on CoderHelm's side with the team's connection and is on the Data sources page's lookup log."
                },
            }),
            items: Vec::new(),
            withheld: 0,
        }),
        DATA_QUERY => {
            let name = args["tool"].as_str().map(str::trim).unwrap_or("");
            if name.is_empty() {
                return Err(Fail::Message(
                    "Give tool: one of the tools data_sources lists.".into(),
                ));
            }
            if !tools.iter().any(|t| t["tool"] == name) {
                return Err(Fail::Message(format!(
                    "{name} isn't one of the data sources open here. Call data_sources for the list."
                )));
            }
            let input = match &args["input"] {
                Value::Null => json!({}),
                v @ Value::Object(_) => v.clone(),
                _ => return Err(Fail::Message("input must be an object.".into())),
            };
            let mut used = plan_chat_tools::Used::default();
            let (text, _) = lookups::worker(&env.state, &scope, &mut used, name, &input).await;
            Ok(Answer {
                value: fenced(name, &text)?,
                items: Vec::new(),
                withheld: 0,
            })
        }
        _ => Err(Fail::Message(format!("{tool} isn't a data read."))),
    }
}

/// The log line before a call: the tool, the source and the repository,
/// never the query's words.
pub fn audit_detail(tool: &str, args: &Value) -> String {
    let mut parts = vec!["Data sources".to_string()];
    if let Some(t) = args["tool"].as_str().filter(|s| !s.trim().is_empty()) {
        parts.push(format!("tool {}", common::truncate_str(t.trim(), 80)));
    }
    for k in ["source", "environment", "account"] {
        if let Some(v) = args["input"][k].as_str().filter(|s| !s.trim().is_empty()) {
            parts.push(format!("{k} {}", common::truncate_str(v.trim(), 80)));
        }
    }
    if let Some(r) = args["repo"].as_str().filter(|s| !s.trim().is_empty()) {
        parts.push(format!("repo {}", common::truncate_str(r.trim(), 120)));
    }
    if args["input"].as_object().is_some_and(|o| !o.is_empty()) {
        parts.push("input not kept".into());
    }
    format!("{tool}: {}", parts.join(", "))
}

/// The log line after a call: how many tools were listed, or how much a
/// read returned; never the rows.
pub fn result_detail(tool: &str, a: &Answer) -> String {
    match tool {
        DATA_SOURCES => format!(
            "{tool}: {} tools",
            a.value["tools"].as_array().map_or(0, Vec::len)
        ),
        _ => format!(
            "{tool}: {} read, {} characters{}",
            a.value["tool"].as_str().unwrap_or(""),
            a.value["data"].as_str().map_or(0, |s| s.chars().count()),
            if a.value["cut"].is_null() {
                ""
            } else {
                ", cut"
            }
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mcp_oauth::{CODE_SCOPE, WORK_SCOPE};
    use std::collections::BTreeSet;

    fn holder(role: &str) -> Holder {
        Holder::builtin(role)
    }

    #[test]
    fn the_agents_data_reads_are_data_tools_and_nothing_else_is() {
        for t in [
            "db_query",
            "logs_search",
            "api_get",
            "live_describe",
            "live_lookup",
            "search_read",
            "metrics_list",
            "metrics_query",
            "airflow_dags",
            "airflow_dag_runs",
            "airflow_task_log",
            "waf_sampled_requests",
            "waf_log_objects",
            "newrelic_nrql",
            "aws_identity",
            "aws_bucket_settings",
            "confluence_search",
            "tool_find_order",
        ] {
            assert!(is_data_tool(t), "{t}");
        }
        // Every AWS, WAF, metrics, Airflow and New Relic read the agents
        // have, today's and any added later (the AWS access reads), is one.
        for t in common::tool_registry::read_only_builtins().filter(|n| {
            [
                "aws_",
                "waf_",
                "metrics_",
                "airflow_",
                "newrelic_",
                "confluence_",
            ]
            .iter()
            .any(|p| n.starts_with(p))
        }) {
            assert!(is_data_tool(t), "{t}");
        }
        for t in [
            "read_skill",
            "ask_team_agent",
            "github_history",
            "search_knowledge",
            "graph_callers",
            "write_file",
            "bash",
            "release_production_deploy",
            "slack__post_message",
            "",
            "made_up",
        ] {
            assert!(!is_data_tool(t), "{t}");
        }
    }

    #[test]
    fn a_read_needs_the_scope_and_a_role_that_opens_data_sources() {
        let all: BTreeSet<&'static str> = crate::mcp_oauth::SCOPES.iter().copied().collect();
        assert!(decide(&all, &holder("admin")).is_ok());
        assert!(decide(&all, &holder("owner")).is_ok());
        // A member's role doesn't open the Data sources page: refused, with
        // the capability named.
        match decide(&all, &holder("member")) {
            Err(Refusal::Role(c)) => {
                let m = needs_access(c.label);
                assert!(m.contains("Ask an admin or owner"), "{m}");
            }
            other => panic!("{other:?}"),
        }
        // Without data:read nothing is read, whatever the role.
        let no: BTreeSet<&'static str> = [CODE_SCOPE, WORK_SCOPE].into_iter().collect();
        assert_eq!(
            decide(&no, &holder("owner")),
            Err(Refusal::Scope(DATA_SCOPE))
        );
    }

    #[test]
    fn the_listing_keeps_only_data_tools_with_their_schemas() {
        let w = plan_chat_tools::from_setup(&json!({ "tools": [
            { "description": "d", "name": "read_skill", "input_schema": {} },
            { "description": "One SELECT", "name": "db_query", "input_schema": { "type": "object" } },
            { "description": "m", "name": "metrics_query", "input_schema": {} },
            { "description": "g", "name": "graph_impact", "input_schema": {} },
            { "description": "Find order", "name": "tool_find_order", "input_schema": {} }
        ]}));
        let names: Vec<String> = data_tools(&w)
            .iter()
            .map(|t| t["tool"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(names, ["db_query", "metrics_query", "tool_find_order"]);
        assert_eq!(data_tools(&w)[0]["input_schema"]["type"], "object");
    }

    #[test]
    fn an_answer_is_fenced_and_cut_and_a_refusal_says_what_to_do() {
        let v = fenced("db_query", "id | total\n1 | 20").unwrap();
        assert_eq!(v["note"], DATA_NOTE);
        assert_eq!(v["tool"], "db_query");
        assert!(v["cut"].is_null());
        let long = "x".repeat(ANSWER_MAX + 10);
        let v = fenced("logs_search", &long).unwrap();
        assert_eq!(v["data"].as_str().unwrap().chars().count(), ANSWER_MAX);
        assert!(v["cut"].as_str().unwrap().contains("narrow"));
        match fenced("db_query", "db_query isn't one of the plan chat's tools.") {
            Err(Fail::Message(m)) => assert!(m.contains("data_sources"), "{m}"),
            other => panic!("{:?}", other.is_ok()),
        }
        match fenced(
            "db_query",
            "Error: that couldn't be read right now. Continue without it.",
        ) {
            Err(Fail::Message(m)) => assert!(m.contains("Try again"), "{m}"),
            other => panic!("{:?}", other.is_ok()),
        }
        // A refusal the worker words for the agents (the team's role lacks a
        // permission) is the answer itself: it names what is missing.
        let v = fenced(
            "metrics_query",
            "AWS refused cloudwatch:GetMetricData. An AWS admin applies the pending permission change.",
        )
        .unwrap();
        assert!(v["data"].as_str().unwrap().contains("AWS admin"));
    }

    #[test]
    fn the_log_names_the_tool_and_source_never_the_query() {
        let d = audit_detail(
            DATA_QUERY,
            &json!({ "tool": "db_query", "repo": "acme/web", "input": { "source": "orders", "sql": "SELECT email FROM users" } }),
        );
        assert!(
            d.contains("tool db_query")
                && d.contains("source orders")
                && d.contains("repo acme/web"),
            "{d}"
        );
        assert!(d.contains("input not kept"), "{d}");
        assert!(!d.contains("SELECT") && !d.contains("email"), "{d}");
        assert_eq!(
            audit_detail(DATA_SOURCES, &json!({})),
            "data_sources: Data sources"
        );
        let a = Answer {
            value: json!({ "tool": "db_query", "data": "abc" }),
            items: Vec::new(),
            withheld: 0,
        };
        assert_eq!(
            result_detail(DATA_QUERY, &a),
            "data_query: db_query read, 3 characters"
        );
        let a = Answer {
            value: json!({ "tools": [{}, {}] }),
            items: Vec::new(),
            withheld: 0,
        };
        assert_eq!(result_detail(DATA_SOURCES, &a), "data_sources: 2 tools");
    }
}
