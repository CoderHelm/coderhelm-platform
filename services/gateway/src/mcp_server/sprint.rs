//! Planning the sprint from Claude: four tools, each a request to the route
//! Navigator itself uses (`routes::sprint_plan_live`), as the person.
//!
//! - `sprint_get` reads `GET /api/navigator/plan`;
//! - `sprint_propose` posts `/api/navigator/changes` (a preview, saving
//!   nothing);
//! - `sprint_apply` posts `/api/navigator/changes/:id/apply`;
//! - `sprint_undo` posts `/api/navigator/change-sets/:id/undo`.
//!
//! Changes are typed (`routes::sprint_plan::parse_change`): a ticket's text
//! can't become one. The answers are the routes' own, so they match the page.

use axum::http::Method;
use serde_json::{json, Value};

use super::{arg, call, from_call, q, McpApi, McpCaller, ToolResult};

pub(crate) async fn run(api: &McpApi, c: &McpCaller, name: &str, args: &Value) -> ToolResult {
    match name {
        "sprint_get" => sprint_get(api, c, args).await,
        "sprint_propose" => sprint_propose(api, c, args).await,
        "sprint_apply" => sprint_apply(api, c, args).await,
        "sprint_undo" => sprint_undo(api, c, args).await,
        _ => Err(format!("There is no tool called {name}.")),
    }
}

/// The log line's parts for a sprint tool: ids and counts, never words.
pub(crate) fn audit_parts(tool: &str, args: &Value, parts: &mut Vec<String>) {
    if !tool.starts_with("sprint_") {
        return;
    }
    for k in ["board", "sprint", "preview_id", "change_set_id"] {
        if let Some(v) = arg(args, k) {
            parts.push(format!("{k} {}", common::truncate_str(v, 60)));
        }
    }
    if let Some(list) = args["changes"].as_array() {
        let mut kinds: Vec<&str> = list.iter().filter_map(|c| c["kind"].as_str()).collect();
        kinds.sort_unstable();
        kinds.dedup();
        parts.push(format!(
            "{} {} ({})",
            list.len(),
            if list.len() == 1 { "change" } else { "changes" },
            kinds
                .iter()
                .map(|k| common::truncate_str(k, 12))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
}

async fn sprint_get(api: &McpApi, c: &McpCaller, args: &Value) -> ToolResult {
    let mut parts: Vec<String> = Vec::new();
    for k in ["board", "sprint"] {
        if let Some(v) = arg(args, k) {
            parts.push(format!("{k}={}", q(v)));
        }
    }
    let uri = if parts.is_empty() {
        "/api/navigator/plan".to_string()
    } else {
        format!("/api/navigator/plan?{}", parts.join("&"))
    };
    call(api, c, Method::GET, &uri, None)
        .await
        .map_err(from_call)
}

async fn sprint_propose(api: &McpApi, c: &McpCaller, args: &Value) -> ToolResult {
    let Some(changes) = args["changes"].as_array() else {
        return Err("Give changes: a list of typed changes (see the tool's description).".into());
    };
    call(
        api,
        c,
        Method::POST,
        "/api/navigator/changes",
        Some(json!({ "changes": changes })),
    )
    .await
    .map_err(from_call)
}

async fn sprint_apply(api: &McpApi, c: &McpCaller, args: &Value) -> ToolResult {
    let id = arg(args, "preview_id").ok_or("Give preview_id, from sprint_propose.")?;
    call(
        api,
        c,
        Method::POST,
        &format!("/api/navigator/changes/{}/apply", q(id)),
        None,
    )
    .await
    .map_err(from_call)
}

async fn sprint_undo(api: &McpApi, c: &McpCaller, args: &Value) -> ToolResult {
    let id = arg(args, "change_set_id").ok_or("Give change_set_id, from sprint_apply.")?;
    call(
        api,
        c,
        Method::POST,
        &format!("/api/navigator/change-sets/{}/undo", q(id)),
        None,
    )
    .await
    .map_err(from_call)
}

#[cfg(test)]
mod tests {
    use super::super::*;
    use std::collections::BTreeSet;

    fn listed(name: &str) -> &'static Tool {
        find_tool(name).unwrap_or_else(|| panic!("{name}"))
    }

    #[test]
    fn the_planning_tools_reach_only_navigators_own_planning_routes() {
        assert_eq!(listed("sprint_get").handlers, &["sprint_plan_live::plan"]);
        assert!(!listed("sprint_get").write);
        for (name, h) in [
            ("sprint_propose", "sprint_plan_live::propose"),
            ("sprint_apply", "sprint_plan_live::apply"),
            ("sprint_undo", "sprint_plan_live::undo"),
        ] {
            assert_eq!(listed(name).handlers, &[h]);
            assert!(listed(name).write, "{name} needs runs:write");
        }
        // Send and dismiss are the page's alone: a person sends sprint moves.
        for h in ["sprint_plan_live::send", "sprint_plan_live::dismiss"] {
            assert!(TOOLS.iter().all(|t| !t.handlers.contains(&h)), "{h}");
        }
    }

    #[test]
    fn a_viewer_or_a_read_only_connection_is_refused_and_a_member_may_plan() {
        let read: BTreeSet<&'static str> = [READ_SCOPE].into_iter().collect();
        let write: BTreeSet<&'static str> = [READ_SCOPE, WRITE_SCOPE].into_iter().collect();
        let viewer = permissions::Holder::builtin("viewer");
        let member = permissions::Holder::builtin("member");
        let apply = listed("sprint_apply");
        assert!(matches!(
            decide(&write, apply.handlers, &viewer, Some("sprint_plan_live::apply")),
            Err(Refusal::Role(c)) if c.key == "sprint_plan"
        ));
        assert!(matches!(
            decide(
                &read,
                apply.handlers,
                &member,
                Some("sprint_plan_live::apply")
            ),
            Err(Refusal::Scope(_))
        ));
        assert!(decide(
            &write,
            apply.handlers,
            &member,
            Some("sprint_plan_live::apply")
        )
        .is_ok());
        // A viewer still reads the sprint.
        assert!(decide(
            &read,
            listed("sprint_get").handlers,
            &viewer,
            Some("sprint_plan_live::plan")
        )
        .is_ok());
        // A tool never reaches another tool's route.
        assert!(matches!(
            decide(
                &write,
                apply.handlers,
                &member,
                Some("sprint_plan_live::send")
            ),
            Err(Refusal::NotForApps)
        ));
    }

    #[test]
    fn the_log_line_names_ids_and_counts_never_a_tickets_words() {
        let d = audit_detail(
            "sprint_propose",
            &json!({"changes": [
                {"kind": "assign", "key": "ACME-420", "to": "acct-priya"},
                {"kind": "give", "key": "ACME-412"},
                {"kind": "assign", "key": "ACME-377", "to": "acct-sam"}
            ]}),
        );
        assert_eq!(d, "sprint_propose: 3 changes (assign, give)");
        assert_eq!(
            audit_detail("sprint_apply", &json!({"preview_id": "01jfpreview"})),
            "sprint_apply: preview_id 01jfpreview"
        );
        assert_eq!(
            audit_detail("sprint_undo", &json!({"change_set_id": "01jfset"})),
            "sprint_undo: change_set_id 01jfset"
        );
    }

    #[test]
    fn a_change_in_the_schema_takes_typed_fields_only() {
        let s = (listed("sprint_propose").schema)();
        assert_eq!(s["properties"]["changes"]["maxItems"], 50);
        assert_eq!(
            s["properties"]["changes"]["items"]["additionalProperties"],
            false
        );
        let kinds = &s["properties"]["changes"]["items"]["properties"]["kind"]["enum"];
        assert_eq!(
            kinds,
            &json!(["assign", "estimate", "priority", "sprint", "give", "order"])
        );
    }
}
