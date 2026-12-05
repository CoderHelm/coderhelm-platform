//! The cross-repository tools in every worker model loop.
//!
//! `provider::converse_as` is the one place a worker agent's loop starts
//! (the coder, every fix round, the reviewer, ticket replies, triage,
//! skills). There, a loop that is offered tools is also offered
//! `common::repo_reach`'s read-only tools over every repository of the
//! team's GitHub installation ([`offer`]), its system prompt says so
//! ([`prompt`]), and its calls to them run here ([`Exec`]), each refusal
//! kept. The loop's answer is then held to `repo_reach::allowed` with the
//! refusals of that same loop.

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

use common::mcp_remote::http::GuardedHttps;
use common::repo_reach::{self, Refusal};
use common::repo_read::{CodeReader, GitHubHost, RepoInfo};
use serde_json::{json, Value};

use super::llm::{ToolDefinition, ToolExecutor};

/// The transport every installation read goes through.
static HTTP: GuardedHttps = GuardedHttps;

/// How long a team's token and repository list are kept between loops.
const KEEP: Duration = Duration::from_secs(600);
/// How long a failed read of them is kept: a passing GitHub error turns the
/// tools off for a moment, not for ten minutes.
const KEEP_FAILED: Duration = Duration::from_secs(30);

/// What a team's loops read with: the installation token and every
/// repository it can read.
#[derive(Clone)]
pub struct Access {
    token: String,
    pub repos: Vec<RepoInfo>,
}

impl Access {
    /// The host the reads go to.
    pub fn host(&self) -> GitHubHost<'static> {
        GitHubHost {
            http: &HTTP,
            auth: format!("Bearer {}", self.token),
        }
    }
}

type Kept = (Instant, Result<Access, String>);

static CACHE: LazyLock<Mutex<HashMap<String, Kept>>> = LazyLock::new(Default::default);

/// The team's access, read at most every [`KEEP`]: `Err` says why there is
/// none (no installation, a refused token), as the tools then say.
pub async fn access(state: &crate::WorkerState, team: &str) -> Result<Access, String> {
    if let Some((at, a)) = CACHE
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(team)
        .cloned()
    {
        let keep = if a.is_ok() { KEEP } else { KEEP_FAILED };
        if at.elapsed() < keep {
            return a;
        }
    }
    let got = read_access(state, team).await;
    CACHE
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(team.to_string(), (Instant::now(), got.clone()));
    got
}

async fn read_access(state: &crate::WorkerState, team: &str) -> Result<Access, String> {
    let id = crate::passes::review_reminder::team_installation_id(state, team)
        .await
        .filter(|id| *id > 0)
        .ok_or("the team has no GitHub installation stored")?;
    let gh = crate::clients::github::GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        id,
        &state.http,
    )
    .map_err(|e| format!("the GitHub app couldn't be used: {e}"))?;
    let token = gh
        .installation_token()
        .await
        .map_err(|e| format!("GitHub refused the installation's token: {e}"))?;
    let mut a = Access {
        token,
        repos: Vec::new(),
    };
    a.repos = a
        .host()
        .installation_repos(repo_reach::MAX_REPOS)
        .await
        .map_err(|e| e.to_string())?;
    Ok(a)
}

/// `tools` with the cross-repository tools after them, each once. A loop
/// offered no tools is left as it is: it answers from its prompt.
pub fn offer(tools: &[ToolDefinition]) -> Vec<ToolDefinition> {
    let mut out: Vec<ToolDefinition> = tools
        .iter()
        .map(|t| ToolDefinition {
            name: t.name.clone(),
            description: t.description.clone(),
            input_schema: t.input_schema.clone(),
        })
        .collect();
    if out.is_empty() {
        return out;
    }
    for d in repo_reach::defs() {
        let name = d["name"].as_str().unwrap_or_default().to_string();
        if out.iter().any(|t| t.name == name) {
            continue;
        }
        out.push(ToolDefinition {
            name,
            description: d["description"].as_str().unwrap_or_default().to_string(),
            input_schema: d["input_schema"].clone(),
        });
    }
    out
}

/// `system` with `repo_reach::prompt` after it (once), for a loop
/// offered the tools.
pub fn prompt(system: &str) -> String {
    let words = repo_reach::prompt();
    if system.contains(&words) {
        return system.to_string();
    }
    format!("{}\n\n{words}", system.trim_end())
}

/// A loop's executor with the cross-repository tools in front of it.
pub struct Exec<'a> {
    inner: &'a dyn ToolExecutor,
    reader: Option<&'a CodeReader<'a>>,
    missing: String,
    refusals: Mutex<Vec<Refusal>>,
}

impl<'a> Exec<'a> {
    /// `reader` over the team's installation, or `missing`: why there is
    /// none.
    pub fn new(
        inner: &'a dyn ToolExecutor,
        reader: Option<&'a CodeReader<'a>>,
        missing: &str,
    ) -> Self {
        Exec {
            inner,
            reader,
            missing: missing.to_string(),
            refusals: Mutex::new(Vec::new()),
        }
    }

    /// Every refusal a call of this loop returned so far.
    pub fn refusals(&self) -> Vec<Refusal> {
        self.refusals
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn keep(&self, r: Refusal) {
        self.refusals
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(r);
    }
}

#[async_trait::async_trait]
impl ToolExecutor for Exec<'_> {
    async fn execute(
        &self,
        name: &str,
        input: &Value,
    ) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
        if repo_reach::is_reach_tool(name) {
            let out = match self.reader {
                Some(r) => repo_reach::call(r, name, input).await,
                None => repo_reach::without_access(name, &self.missing),
            };
            if let Some(r) = out.refusal {
                self.keep(r);
            }
            return Ok(json!(out.text));
        }
        let out = self.inner.execute(name, input).await;
        if let Err(e) = &out {
            if let Some(r) = repo_reach::refusal_in(name, input, &e.to_string()) {
                self.keep(r);
            }
        }
        out
    }
}

/// Whether a look-first retry's result can stand as the answer: an answer
/// with words in it, not an error and not the loop's out-of-time reply.
pub fn usable_retry(retry: &Result<String, String>) -> bool {
    matches!(retry, Ok(t) if !t.trim().is_empty() && t != super::anthropic::TIMED_OUT_REPLY)
}

/// The answer a loop gives after its guard: the retry's when it is usable
/// ([`usable_retry`]), else the first answer, which is never lost; either
/// with what still claims blindness taken out of its prose.
pub fn kept_answer(
    first: &str,
    retry: Option<Result<String, String>>,
    refusals: &[Refusal],
) -> String {
    let answer = match retry {
        Some(Ok(t)) if usable_retry(&Ok(t.clone())) => t,
        _ => first.to_string(),
    };
    repo_reach::strip(&answer, refusals)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tool(name: &str) -> ToolDefinition {
        ToolDefinition {
            name: name.into(),
            description: String::new(),
            input_schema: json!({}),
        }
    }

    #[test]
    fn every_loop_with_tools_gets_the_installation() {
        let names = |t: Vec<ToolDefinition>| t.into_iter().map(|t| t.name).collect::<Vec<_>>();
        let coder = names(offer(&[tool("read_file"), tool("edit_file")]));
        for t in repo_reach::TOOLS {
            assert_eq!(coder.iter().filter(|n| *n == t).count(), 1, "{t}");
        }
        // Offered once, even when a loop names one itself.
        let again = names(offer(&[tool(repo_reach::LIST_REPOS)]));
        assert_eq!(again.len(), 3);
        // A loop with no tools answers from its prompt.
        assert!(offer(&[]).is_empty());
        let p = prompt("You review code.");
        assert!(p.ends_with(&repo_reach::prompt()));
        assert_eq!(prompt(&p), p);
    }

    #[test]
    fn a_failed_retry_keeps_the_first_answer() {
        let first = "The label rounds months down. I can't open the helper.";
        let kept = "The label rounds months down.";
        assert_eq!(kept_answer(first, None, &[]), kept);
        assert_eq!(kept_answer(first, Some(Err("network".into())), &[]), kept);
        assert_eq!(
            kept_answer(
                first,
                Some(Ok(super::super::anthropic::TIMED_OUT_REPLY.to_string())),
                &[]
            ),
            kept
        );
        assert_eq!(kept_answer(first, Some(Ok("  ".into())), &[]), kept);
        let better = "`src/format/ages.ts` line 2 raises 0 to 1.";
        assert_eq!(kept_answer(first, Some(Ok(better.into())), &[]), better);
        // Structured output passes untouched.
        let json = r#"{"summary": "I can't open the helper."}"#;
        assert_eq!(kept_answer(json, None, &[]), json);
    }

    #[test]
    fn a_tools_404_is_a_refusal() {
        let r = repo_reach::refusal_in(
            "read_file",
            &json!({"path": "src/x.ts"}),
            "GitHub answered 404 Not Found",
        )
        .unwrap();
        assert_eq!((r.status, r.path.as_str()), (404, "src/x.ts"));
        assert_eq!(
            repo_reach::refusal_in("read_file", &json!({}), "timed out"),
            None
        );
    }
}
