//! [`World`] over the deployment's tables and queue. The gateway and the
//! worker give what each signs in with itself: GitHub and the model.

use std::collections::HashMap;

use aws_sdk_dynamodb::error::DisplayErrorContext;
use aws_sdk_dynamodb::types::AttributeValue as A;

use super::{Member, Repo, World};
use crate::log_repo::live::Judge;
use crate::messages::{TicketMessage, WorkerMessage};
use crate::plugins::kv::{Dynamo, Kv};

type Item = HashMap<String, A>;

/// GitHub through the team's installation.
#[async_trait::async_trait]
pub trait GitHub: Send + Sync {
    /// Asked now.
    async fn can_read(&self, installation: u64, login: &str, repo: &str) -> Result<bool, String>;
    /// Asked now. Only what sends an event to a task needs it (the worker);
    /// without an answer nobody can write.
    async fn can_write(
        &self,
        _installation: u64,
        _login: &str,
        _repo: &str,
    ) -> Result<bool, String> {
        Ok(false)
    }
    /// May answer from what was read some minutes ago.
    async fn readable(
        &self,
        team: &str,
        installation: u64,
        login: &str,
        repos: &[String],
    ) -> Result<Vec<String>, String>;
}

/// Whether `login` can read `repo`, in GitHub's own answer.
pub async fn ask_can_read(
    http: &reqwest::Client,
    token: &str,
    login: &str,
    repo: &str,
) -> Result<bool, String> {
    let p = ask_permission(http, token, login, repo).await?;
    Ok(matches!(p.as_str(), "admin" | "write" | "read"))
}

/// Whether `login` can write to `repo`, in GitHub's own answer.
pub async fn ask_can_write(
    http: &reqwest::Client,
    token: &str,
    login: &str,
    repo: &str,
) -> Result<bool, String> {
    let p = ask_permission(http, token, login, repo).await?;
    Ok(matches!(p.as_str(), "admin" | "write"))
}

/// `admin`, `write`, `read` or `none`, through the team's app (GitHub counts
/// maintain as write, and triage as read). `Err` when GitHub didn't say:
/// nothing is assumed then. An app's login (`name[bot]`) has none.
async fn ask_permission(
    http: &reqwest::Client,
    token: &str,
    login: &str,
    repo: &str,
) -> Result<String, String> {
    let plain = !login.is_empty()
        && login.len() <= 39
        && login
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
    if !plain {
        return Ok("none".into());
    }
    let r = http
        .get(format!(
            "https://api.github.com/repos/{repo}/collaborators/{login}/permission"
        ))
        .bearer_auth(token)
        .header("Accept", "application/vnd.github+json")
        .header("User-Agent", "coderhelm")
        .send()
        .await
        .map_err(|e| e.without_url().to_string())?;
    match r.status().as_u16() {
        // Not a collaborator, or the repository isn't the app's any more.
        404 => Ok("none".into()),
        s if (200..300).contains(&s) => {
            let v: serde_json::Value = r.json().await.map_err(|e| e.without_url().to_string())?;
            Ok(v["permission"].as_str().unwrap_or("none").to_string())
        }
        s => Err(format!("GitHub answered {s}")),
    }
}

/// Names of the tables and the queue.
#[derive(Debug, Clone, Default)]
pub struct Places {
    /// The main table (a team's `META`).
    pub main: String,
    pub users: String,
    pub repos: String,
    pub runs: String,
    pub analytics: String,
    pub settings: String,
    pub ticket_queue: String,
}

pub struct Live<'a> {
    pub dynamo: aws_sdk_dynamodb::Client,
    pub sqs: aws_sdk_sqs::Client,
    pub places: Places,
    pub github: &'a (dyn GitHub + 'a),
    /// `None`: a repository nobody named is asked for, never guessed.
    pub judge: Option<&'a (dyn Judge + 'a)>,
    kv: Dynamo,
}

fn s(v: &str) -> A {
    A::S(v.to_string())
}

fn gs(i: &Item, k: &str) -> String {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .map(|v| v.trim().to_string())
        .unwrap_or_default()
}

/// Whether a member's stored role includes starting runs: every built-in
/// role from member up, or a custom role that lists it. The gateway's
/// capability table is the rule; a test there holds this to it.
pub fn role_may_start(role: &str, custom_capabilities: &[String]) -> bool {
    match role {
        "owner" | "admin" | "billing" | "member" => true,
        r if r.starts_with("custom:") => custom_capabilities
            .iter()
            .any(|c| c == "runs" || c == "start_runs"),
        _ => false,
    }
}

impl<'a> Live<'a> {
    pub fn new(
        dynamo: aws_sdk_dynamodb::Client,
        sqs: aws_sdk_sqs::Client,
        places: Places,
        github: &'a (dyn GitHub + 'a),
        judge: Option<&'a (dyn Judge + 'a)>,
    ) -> Self {
        Self {
            kv: Dynamo {
                client: dynamo.clone(),
                table: places.settings.clone(),
            },
            dynamo,
            sqs,
            places,
            github,
            judge,
        }
    }

    async fn item(&self, table: &str, pk: &str, sk: &str) -> Result<Option<Item>, String> {
        self.dynamo
            .get_item()
            .table_name(table)
            .key("pk", s(pk))
            .key("sk", s(sk))
            .consistent_read(true)
            .send()
            .await
            .map(|o| o.item)
            .map_err(|e| DisplayErrorContext(&e).to_string())
    }

    async fn custom_capabilities(&self, team: &str, role: &str) -> Result<Vec<String>, String> {
        let Some(id) = role.strip_prefix("custom:") else {
            return Ok(Vec::new());
        };
        let item = self
            .item(&self.places.settings, team, &format!("CUSTOM_ROLE#{id}"))
            .await?;
        Ok(item
            .and_then(|i| serde_json::from_str(&gs(&i, "capabilities")).ok())
            .unwrap_or_default())
    }
}

#[async_trait::async_trait]
impl World for Live<'_> {
    fn kv(&self) -> &dyn Kv {
        &self.kv
    }

    async fn member(&self, team: &str, id: &str) -> Result<Option<Member>, String> {
        if !id.starts_with("USER#") {
            return Ok(None);
        }
        let Some(i) = self.item(&self.places.users, team, id).await? else {
            return Ok(None);
        };
        if gs(&i, "status") == "invited" {
            return Ok(None);
        }
        let role = match gs(&i, "role") {
            r if r.is_empty() => "member".to_string(),
            r => r,
        };
        let caps = self.custom_capabilities(team, &role).await?;
        Ok(Some(Member {
            id: id.to_string(),
            name: gs(&i, "name"),
            email: gs(&i, "email"),
            github_login: gs(&i, "github_login"),
            may_start: role_may_start(&role, &caps),
        }))
    }

    async fn repos(&self, team: &str) -> Result<Vec<Repo>, String> {
        let mut out = Vec::new();
        let mut from = None;
        loop {
            let r = self
                .dynamo
                .query()
                .table_name(&self.places.repos)
                .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
                .expression_attribute_values(":pk", s(team))
                .expression_attribute_values(":p", s("REPO#"))
                .set_exclusive_start_key(from.take())
                .send()
                .await
                .map_err(|e| DisplayErrorContext(&e).to_string())?;
            for i in r.items() {
                let name = gs(i, "repo_name");
                if !name.contains('/') {
                    continue;
                }
                let about = match gs(i, "description") {
                    d if d.is_empty() => gs(i, "role"),
                    d => d,
                };
                out.push(Repo {
                    name,
                    enabled: i
                        .get("enabled")
                        .and_then(|v| v.as_bool().ok())
                        .copied()
                        .unwrap_or(false),
                    about,
                    branch: gs(i, "default_branch"),
                });
            }
            match r.last_evaluated_key() {
                Some(k) if !k.is_empty() => from = Some(k.clone()),
                _ => return Ok(out),
            }
        }
    }

    async fn installation(&self, team: &str) -> Result<Option<u64>, String> {
        Ok(self
            .item(&self.places.main, team, "META")
            .await?
            .and_then(|i| i.get("github_install_id")?.as_n().ok()?.parse().ok())
            .filter(|id| *id > 0))
    }

    async fn can_read(&self, installation: u64, login: &str, repo: &str) -> Result<bool, String> {
        self.github.can_read(installation, login, repo).await
    }

    async fn can_write(&self, installation: u64, login: &str, repo: &str) -> Result<bool, String> {
        self.github.can_write(installation, login, repo).await
    }

    async fn readable(
        &self,
        team: &str,
        installation: u64,
        login: &str,
        repos: &[String],
    ) -> Result<Vec<String>, String> {
        self.github.readable(team, installation, login, repos).await
    }

    async fn over_limit(&self, team: &str) -> Result<Option<String>, String> {
        use crate::token_limits as tl;
        let limits = tl::load(&self.dynamo, &self.places.settings, team)
            .await
            .map_err(|e| e.to_string())?;
        if limits.is_empty() {
            return Ok(None);
        }
        let month = chrono::Utc::now().format("%Y-%m").to_string();
        let used = tl::load_month_usage(&self.dynamo, &self.places.analytics, team, &month)
            .await
            .map_err(|e| e.to_string())?;
        Ok(limits.reached(&used).map(|hit| over_words(&hit)))
    }

    async fn plan_reached(&self, team: &str) -> Option<String> {
        let e = crate::billing::gate::enforcing(team).await?;
        let max = e.limits.runs.filter(|max| e.usage.runs >= *max)?;
        Some(format!(
            "Your team has used the {max} runs its plan includes this month. An owner can change the plan in Settings, Billing."
        ))
    }

    async fn ask_model(&self, _team: &str, system: &str, prompt: &str) -> Option<String> {
        match self.judge?.judge(system, prompt).await {
            Ok(a) => Some(a),
            Err(e) => {
                tracing::warn!(error = %e, "Start work: the repository wasn't chosen by a model");
                None
            }
        }
    }

    async fn write_queued(&self, m: &TicketMessage, run_id: &str) -> Result<(), String> {
        let now = chrono::Utc::now().to_rfc3339();
        // A tracker's ticket whose repository the worker picks has none yet.
        let repo = match m.repo_owner.as_str() {
            "" => String::new(),
            owner => format!("{owner}/{}", m.repo_name),
        };
        let mut put = self
            .dynamo
            .put_item()
            .table_name(&self.places.runs)
            .item("team_id", s(&m.team_id))
            .item("run_id", s(run_id))
            .item("status", s("queued"))
            .item(
                "status_run_id",
                crate::run_ending::working(crate::run_ending::Working::Queued, run_id).sri_attr(),
            )
            .item("team_repo", s(&format!("{}#{repo}", m.team_id)))
            .item("ticket_source", s(m.source.as_str()))
            .item("ticket_id", s(&m.ticket_id))
            .item(
                "ticket_body",
                s(if m.source.keeps_body() { &m.body } else { "" }),
            )
            .item("issue_number", A::N(m.issue_number.to_string()))
            .item("title", s(&m.title))
            .item("repo", s(&repo))
            .item("sender", s(&m.sender))
            .item("base_branch", s(&m.base_branch))
            .item("installation_id", A::N(m.installation_id.to_string()))
            .item("route_assignee", s(m.assignee_id.as_deref().unwrap_or("")))
            .item("created_at", s(&now))
            .item("updated_at", s(&now))
            .condition_expression("attribute_not_exists(run_id)");
        for (k, v) in super::run_fields(m) {
            put = put.item(k, s(&v));
        }
        if let Some(r) = m.route_override.as_deref().filter(|r| !r.is_empty()) {
            put = put.item("route_override", s(r));
        }
        if let Some(r) = &m.requester {
            put = put.item("requester_key", s(&r.key));
            if !r.email.is_empty() {
                put = put.item("requester_email", s(&r.email));
            }
        }
        match put.send().await {
            Ok(_) => Ok(()),
            // Already there: the worker, or an earlier try, wrote it.
            Err(e)
                if e.as_service_error()
                    .is_some_and(|x| x.is_conditional_check_failed_exception()) =>
            {
                Ok(())
            }
            Err(e) => Err(DisplayErrorContext(&e).to_string()),
        }
    }

    async fn plan_first(&self, team: &str, given: &crate::foryou::Given) -> Result<(), String> {
        crate::foryou::put_given(&self.dynamo, &self.places.settings, team, given).await
    }

    async fn send(&self, message: &WorkerMessage) -> Result<(), String> {
        let body = serde_json::to_string(message).map_err(|e| e.to_string())?;
        self.sqs
            .send_message()
            .queue_url(&self.places.ticket_queue)
            .message_body(body)
            .send()
            .await
            .map(|_| ())
            .map_err(|e| aws_sdk_sqs::error::DisplayErrorContext(&e).to_string())
    }

    async fn audit(&self, team: &str, event: crate::agent_policy::audit::Event) {
        use crate::agent_policy::store::{DynamoStore, PolicyStore};
        DynamoStore::new(self.dynamo.clone(), self.places.settings.clone())
            .audit(team, event)
            .await;
    }
}

/// A reached token limit, for a person who asked for work.
fn over_words(hit: &crate::token_limits::LimitUse) -> String {
    use crate::token_limits::{short_tokens, LimitKind};
    let what = match hit.kind {
        LimitKind::Legacy { .. } => "tokens",
        k => k.label(),
    };
    format!(
        "Your team has reached this month's limit for {what} ({} of {}). An admin can raise it in Settings, Budget.",
        short_tokens(hit.used),
        short_tokens(hit.max)
    )
}
