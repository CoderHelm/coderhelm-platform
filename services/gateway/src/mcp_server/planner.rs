//! `ask_planner`: a question to CoderHelm's planner from a person's own AI
//! tool, answered the way the dashboard's plan chat answers it (the same
//! route, `POST /api/plans/chat`, as the person): with the team's repos,
//! instructions, skills, team agents and read-only data sources, each read
//! checked and logged as the plan chat's. The answer is data for the
//! person's tool; a plan it proposes is kept with `plan_attach` after the
//! person's yes.

use axum::http::Method;
use serde_json::{json, Value};

use super::{arg, call, from_call, McpApi, McpCaller, ToolResult};

/// Earlier turns a call may carry (the route takes 20 messages at most).
pub const HISTORY_MAX: usize = 18;
/// The longest question or turn.
pub const TEXT_MAX: usize = 8_000;

/// Pure: the plan chat's body from the tool's arguments.
pub fn body(args: &Value, grant_id: &str) -> Result<Value, String> {
    let question = arg(args, "question").ok_or("Give question: what to ask the planner.")?;
    if question.chars().count() > TEXT_MAX {
        return Err(format!("Keep question under {TEXT_MAX} characters."));
    }
    let mut messages: Vec<Value> = Vec::new();
    if let Some(h) = args["history"].as_array() {
        if h.len() > HISTORY_MAX {
            return Err(format!("Give at most {HISTORY_MAX} earlier turns."));
        }
        for t in h {
            let role = t["role"].as_str().unwrap_or("");
            let content = t["content"].as_str().unwrap_or("").trim();
            if !matches!(role, "user" | "assistant") || content.is_empty() {
                return Err(
                    "Each earlier turn is {role: user or assistant, content: its text}.".into(),
                );
            }
            messages.push(json!({
                "role": role,
                "content": common::truncate_str(content, TEXT_MAX),
            }));
        }
    }
    messages.push(json!({ "role": "user", "content": question }));
    let mut b = json!({
        "messages": messages,
        "chat_id": crate::routes::plan_chat_tools::chat_id(Some(&format!("mcp-{grant_id}"))),
    });
    if let Some(r) = arg(args, "repo") {
        if !super::valid_repo(r) {
            return Err("repo must be owner/name, such as acme/web.".into());
        }
        b["repo"] = json!(r);
    }
    Ok(b)
}

/// `ask_planner(question, history?, repo?)`.
pub async fn ask_planner(api: &McpApi, c: &McpCaller, args: &Value) -> ToolResult {
    let b = body(args, &c.grant.id)?;
    let v = call(api, c, Method::POST, "/api/plans/chat", Some(b))
        .await
        .map_err(from_call)?;
    Ok(json!({
        "answer": v["content"],
        "cards": v["cards"],
        "read": v["used"],
        "next": "To keep a plan the planner wrote for a ticket, show it to the person and, after their yes, call plan_attach with source claude.",
        "note": common::untrusted::DATA_NOTE,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_question_comes_last_after_the_earlier_turns() {
        let b = body(
            &json!({
                "question": "Which repo owns checkout?",
                "history": [
                    { "role": "user", "content": "Plan the coupon work" },
                    { "role": "assistant", "content": "Two tasks." }
                ],
                "repo": "acme/web"
            }),
            "g1",
        )
        .unwrap();
        let m = b["messages"].as_array().unwrap();
        assert_eq!(m.len(), 3);
        assert_eq!(m[2]["content"], "Which repo owns checkout?");
        assert_eq!(b["repo"], "acme/web");
        assert_eq!(b["chat_id"], "mcp-g1");
    }

    #[test]
    fn a_bad_call_says_what_to_give() {
        assert!(body(&json!({}), "g").unwrap_err().contains("question"));
        assert!(body(
            &json!({ "question": "x", "history": [{ "role": "system", "content": "y" }] }),
            "g"
        )
        .is_err());
        assert!(body(&json!({ "question": "x", "repo": "acme" }), "g").is_err());
        let many: Vec<Value> = (0..HISTORY_MAX + 1)
            .map(|_| json!({ "role": "user", "content": "a" }))
            .collect();
        assert!(body(&json!({ "question": "x", "history": many }), "g").is_err());
    }
}
