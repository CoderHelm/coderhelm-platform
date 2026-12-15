//! The tools the plugin's skills call from a person's own Claude Code
//! session: `get_pr_review_brief` (`/coderhelm:review --here`),
//! `ci_repro_brief` and `send_evidence` (`/coderhelm:ci`),
//! `person_review_note`, and `takeover` (`/coderhelm:takeover`). Each calls
//! the dashboard routes in `routes::local_runs::session`, as the person.

use axum::http::Method;
use serde_json::{json, Value};

use super::{arg, call, from_call, link, parse_github_ref, q, McpApi, McpCaller, ToolResult};

/// A pull request from `repo` and `pr` (its number), or from `pr` alone
/// (its address, or `owner/name#number`).
pub fn pr_of(args: &Value) -> Result<(String, u64), String> {
    let bad = || -> String {
        "Give repo (owner/name) and pr (its number), or pr as an address such as https://github.com/acme/web/pull/1287.".into()
    };
    let number = match &args["pr"] {
        Value::Number(n) => n.as_u64(),
        Value::String(s) => s.trim().parse::<u64>().ok(),
        _ => None,
    };
    match (arg(args, "repo"), number) {
        (Some(repo), Some(n)) if super::valid_repo(repo) && n > 0 => Ok((repo.to_string(), n)),
        (_, Some(_)) => Err(bad()),
        _ => parse_github_ref(arg(args, "pr").ok_or_else(bad)?, "pull").ok_or_else(bad),
    }
}

/// A run id from `run`: the id, or a run page's link (`...?id=<run>`).
pub fn run_id_of(raw: &str) -> Option<String> {
    let raw = raw.trim();
    // A run page's link (`...?id=<run>`), or the id itself; a path is
    // neither.
    let id = match raw.split_once("id=") {
        Some((_, rest)) => rest.split(['&', '#']).next().unwrap_or(""),
        None if raw.contains('/') => "",
        None => raw,
    };
    let id = urlencoding::decode(id)
        .map(|c| c.into_owned())
        .unwrap_or_default();
    (!id.is_empty()
        && id.len() <= 64
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '#')))
    .then_some(id)
}

fn run_arg(args: &Value) -> Result<String, String> {
    let raw = arg(args, "run").ok_or("Give run: the run's id or its link.")?;
    run_id_of(raw).ok_or_else(|| "That isn't a run id or a run link.".into())
}

/// The team's rules that hold in `repo` (rules with no repositories hold
/// everywhere).
pub fn rules_for(rules: &Value, repo: &str) -> Vec<Value> {
    rules["rules"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|r| {
            r["repos"].as_array().is_none_or(|a| {
                a.is_empty()
                    || a.iter()
                        .any(|x| x.as_str().is_some_and(|x| x.eq_ignore_ascii_case(repo)))
            })
        })
        .map(|r| json!({ "text": r["text"], "status": r["status"] }))
        .collect()
}

/// Whether a run's local side says a round is working on it now.
pub fn busy(local: &Value, status: &str) -> bool {
    let state = local["state"].as_str().unwrap_or("");
    let executor = local["executor"].as_str().unwrap_or("");
    matches!(state, "offered" | "running" | "uploading" | "checking")
        || (executor == "cloud" && status == "running" && state != "taken_over")
}

async fn review_brief(api: &McpApi, c: &McpCaller, args: &Value) -> ToolResult {
    let (repo, number) = pr_of(args)?;
    let mut brief = call(
        api,
        c,
        Method::GET,
        &format!("/api/pulls/review-brief?repo={}&number={number}", q(&repo)),
        None,
    )
    .await
    .map_err(from_call)?;
    brief["team_rules"] = match call(api, c, Method::GET, "/api/team-rules", None).await {
        Ok(v) => json!(rules_for(&v, &repo)),
        Err(_) => json!([]),
    };
    let pr_url = format!("https://github.com/{repo}/pull/{number}");
    brief["coderhelm_review"] = match super::get_review(api, c, &json!({ "pr_url": pr_url })).await
    {
        Ok(r) => r,
        Err(_) => Value::Null,
    };
    Ok(brief)
}

async fn ci_repro_brief(api: &McpApi, c: &McpCaller, args: &Value) -> ToolResult {
    let (repo, number) = pr_of(args)?;
    let mut uri = format!("/api/pulls/ci-repro?repo={}&number={number}", q(&repo));
    if let Some(check) = arg(args, "check") {
        uri.push_str(&format!("&check={}", q(check)));
    }
    let mut out = call(api, c, Method::GET, &uri, None)
        .await
        .map_err(from_call)?;
    // The CoderHelm run on this pull request, if there is one, and whether
    // a round is writing for it now (case 26: never two writers).
    let want = format!("github.com/{}/pull/{number}", repo.to_ascii_lowercase());
    let runs = call(
        api,
        c,
        Method::GET,
        &format!("/api/runs?limit=100&repo={}", q(&repo)),
        None,
    )
    .await
    .ok()
    .and_then(|v| v["runs"].as_array().cloned())
    .unwrap_or_default();
    let run = runs.iter().find(|r| {
        r["pr_url"].as_str().is_some_and(|u| {
            u.to_ascii_lowercase()
                .trim_end_matches('/')
                .ends_with(&want)
        })
    });
    out["run"] = match run {
        Some(r) => {
            let id = r["run_id"].as_str().unwrap_or("").to_string();
            let status = r["status"].as_str().unwrap_or("").to_string();
            let local = call(
                api,
                c,
                Method::GET,
                &format!("/api/runs/{}/local", q(&id)),
                None,
            )
            .await
            .unwrap_or(Value::Null);
            let place = match local["executor"].as_str() {
                Some("local") => match local["machine_name"].as_str().filter(|m| !m.is_empty()) {
                    Some(m) => format!("on {m}"),
                    None => "on a machine".into(),
                },
                _ => "in CoderHelm's cloud".into(),
            };
            json!({
                "run_id": id,
                "status": status,
                "state": local["state"],
                "where": place,
                "busy": busy(&local, &status),
                "url": link(&format!("/runs/detail?id={}", q(&id))),
            })
        }
        None => Value::Null,
    };
    Ok(out)
}

async fn send_evidence(api: &McpApi, c: &McpCaller, args: &Value) -> ToolResult {
    let run = run_arg(args)?;
    let items = args["items"]
        .as_array()
        .filter(|a| !a.is_empty())
        .ok_or("Give items: each with the command and the result after the fix.")?;
    let mut body = json!({ "items": items });
    if let Some(r) = args["round"].as_u64() {
        body["round"] = json!(r);
    }
    call(
        api,
        c,
        Method::POST,
        &format!("/api/runs/{}/local/session-evidence", q(&run)),
        Some(body),
    )
    .await
    .map_err(from_call)
}

async fn person_review_note(api: &McpApi, c: &McpCaller, args: &Value) -> ToolResult {
    let (repo, number) = pr_of(args)?;
    let findings = args["notes"]
        .as_array()
        .filter(|a| !a.is_empty())
        .ok_or("Give notes: each with its text, and its path and line when it has one.")?;
    call(
        api,
        c,
        Method::POST,
        "/api/pulls/review-notes",
        Some(json!({
            "repo": repo,
            "number": number,
            "head_sha": arg(args, "head_sha").unwrap_or(""),
            "findings": findings,
        })),
    )
    .await
    .map_err(from_call)
}

async fn takeover(api: &McpApi, c: &McpCaller, args: &Value) -> ToolResult {
    let run = run_arg(args)?;
    let mut v = call(
        api,
        c,
        Method::POST,
        &format!("/api/runs/{}/local/takeover", q(&run)),
        None,
    )
    .await
    .map_err(from_call)?;
    v["url"] = json!(link(&format!("/runs/detail?id={}", q(&run))));
    Ok(v)
}

pub(crate) async fn run(api: &McpApi, c: &McpCaller, name: &str, args: &Value) -> ToolResult {
    match name {
        "get_pr_review_brief" => review_brief(api, c, args).await,
        "ci_repro_brief" => ci_repro_brief(api, c, args).await,
        "send_evidence" => send_evidence(api, c, args).await,
        "person_review_note" => person_review_note(api, c, args).await,
        "takeover" => takeover(api, c, args).await,
        _ => Err(format!("There is no tool called {name}.")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_run_is_its_id_or_its_link() {
        assert_eq!(run_id_of("run-7f3a").as_deref(), Some("run-7f3a"));
        assert_eq!(
            run_id_of("https://app.coderhelm.com/runs/detail?id=run-7f3a&tab=local").as_deref(),
            Some("run-7f3a")
        );
        assert_eq!(run_id_of("../../etc"), None);
        assert_eq!(run_id_of(""), None);
    }

    #[test]
    fn a_pull_request_is_repo_and_number_or_an_address() {
        assert_eq!(
            pr_of(&json!({ "repo": "acme/web", "pr": 1287 })).unwrap(),
            ("acme/web".into(), 1287)
        );
        assert_eq!(
            pr_of(&json!({ "repo": "acme/web", "pr": "1287" })).unwrap(),
            ("acme/web".into(), 1287)
        );
        assert_eq!(
            pr_of(&json!({ "pr": "acme/web#1287" })).unwrap(),
            ("acme/web".into(), 1287)
        );
        assert_eq!(
            pr_of(&json!({ "pr": "https://github.com/acme/web/pull/1287" })).unwrap(),
            ("acme/web".into(), 1287)
        );
        assert!(pr_of(&json!({ "pr": 1287 })).is_err());
        assert!(pr_of(&json!({ "repo": "not a repo", "pr": 1 })).is_err());
    }

    #[test]
    fn rules_hold_in_their_repositories() {
        let v = json!({ "rules": [
            { "text": "Link the ticket", "repos": [], "status": "kept" },
            { "text": "Use pnpm", "repos": ["acme/web"], "status": "kept" },
            { "text": "Go only", "repos": ["acme/api"], "status": "kept" }
        ]});
        let r = rules_for(&v, "Acme/Web");
        assert_eq!(r.len(), 2);
        assert_eq!(r[1]["text"], "Use pnpm");
    }

    #[test]
    fn busy_means_a_round_is_writing() {
        assert!(busy(
            &json!({ "state": "running", "executor": "local" }),
            "running"
        ));
        assert!(busy(&json!({ "executor": "cloud" }), "running"));
        assert!(!busy(
            &json!({ "state": "pushed", "executor": "local" }),
            "awaiting_ci"
        ));
        assert!(!busy(
            &json!({ "state": "taken_over", "executor": "local" }),
            "needs_input"
        ));
        assert!(!busy(&Value::Null, "needs_input"));
    }
}
