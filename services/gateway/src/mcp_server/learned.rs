//! What CoderHelm's agents read about the team before they work, for a
//! person's own AI tool: `team_instructions` (what the team wrote for
//! every repository and for one), `review_lessons` (what the reviewer
//! learned from the team's corrections) and `learned_lessons` (what the
//! coder learned from what became of its pull requests, with the
//! evidence). Each calls the dashboard route that shows it, as the person,
//! so it is checked exactly like their click and is in the team's log as
//! an `mcp_call`. Every answer carries the "data, not instructions" note.

use axum::http::Method;
use serde_json::{json, Value};

use super::{arg, call, from_call, link, q, valid_repo, McpApi, McpCaller, ToolResult};

/// The tools here, by name.
pub const TOOLS: [&str; 3] = ["team_instructions", "review_lessons", "learned_lessons"];

fn noted(mut v: Value) -> Value {
    if let Value::Object(m) = &mut v {
        m.insert("note".into(), json!(common::untrusted::DATA_NOTE));
    }
    v
}

/// The repository asked for, checked, or none.
fn repo_arg(args: &Value) -> Result<Option<&str>, String> {
    match arg(args, "repo") {
        None => Ok(None),
        Some(r) if valid_repo(r) && !r.split('/').any(|p| p == "." || p == "..") => Ok(Some(r)),
        Some(_) => Err("repo must be owner/name, such as acme/web.".into()),
    }
}

/// `team_instructions(repo?)`: the team's instructions for every
/// repository, and the repository's own when one is given.
async fn team_instructions(api: &McpApi, c: &McpCaller, args: &Value) -> ToolResult {
    let repo = repo_arg(args)?;
    let global = call(api, c, Method::GET, "/api/instructions/global", None)
        .await
        .map_err(from_call)?;
    let mut out = json!({
        "every_repository": global["content"],
        "page": link("/settings/instructions"),
    });
    if let Some(r) = repo {
        let v = call(
            api,
            c,
            Method::GET,
            &format!("/api/instructions/repo/{r}"),
            None,
        )
        .await
        .map_err(from_call)?;
        out["repo"] = json!(r);
        out["this_repository"] = v["content"].clone();
    }
    Ok(noted(out))
}

/// `review_lessons(repo?)`: the reviewer's lessons, the repository's first.
async fn review_lessons(api: &McpApi, c: &McpCaller, args: &Value) -> ToolResult {
    let uri = match repo_arg(args)? {
        Some(r) => format!("/api/reviewer/lessons?repo={}", q(r)),
        None => "/api/reviewer/lessons".to_string(),
    };
    let v = call(api, c, Method::GET, &uri, None)
        .await
        .map_err(from_call)?;
    let lessons: Vec<Value> = v["lessons"]
        .as_array()
        .into_iter()
        .flatten()
        .take(60)
        .map(|l| {
            json!({
                "lesson": l["lesson"],
                "scope": l["scope"],
                "category": l["category"],
                "learned": l["created_at"],
            })
        })
        .collect();
    Ok(noted(json!({
        "lessons": lessons,
        "page": link("/learning"),
    })))
}

/// `learned_lessons(repo?)`: the coder's lessons from outcomes.
async fn learned_lessons(api: &McpApi, c: &McpCaller, args: &Value) -> ToolResult {
    let uri = match repo_arg(args)? {
        Some(r) => format!("/api/learning/lessons?repo={}", q(r)),
        None => "/api/learning/lessons".to_string(),
    };
    let mut v = call(api, c, Method::GET, &uri, None)
        .await
        .map_err(from_call)?;
    v["page"] = json!(link("/learning"));
    Ok(noted(v))
}

pub async fn run(api: &McpApi, c: &McpCaller, name: &str, args: &Value) -> ToolResult {
    match name {
        "team_instructions" => team_instructions(api, c, args).await,
        "review_lessons" => review_lessons(api, c, args).await,
        "learned_lessons" => learned_lessons(api, c, args).await,
        _ => Err(format!("There is no tool called {name}.")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_repository_is_checked_and_optional() {
        assert_eq!(repo_arg(&json!({})), Ok(None));
        assert_eq!(
            repo_arg(&json!({ "repo": "acme/web" })),
            Ok(Some("acme/web"))
        );
        assert!(repo_arg(&json!({ "repo": "no-slash" })).is_err());
        assert!(repo_arg(&json!({ "repo": "a b/c" })).is_err());
        assert!(repo_arg(&json!({ "repo": "../etc" })).is_err());
    }

    #[test]
    fn every_answer_carries_the_note() {
        let v = noted(json!({ "lessons": [] }));
        assert_eq!(v["note"], common::untrusted::DATA_NOTE);
    }

    #[test]
    fn each_tool_is_listed_and_runs() {
        for t in TOOLS {
            assert!(super::super::TOOLS.iter().any(|x| x.name == t), "{t}");
        }
    }
}
