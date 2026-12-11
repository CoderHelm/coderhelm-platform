//! What is known about a ticket's work, for judging order rules: has it
//! merged, and is the merge deployed to staging and to production.
//!
//! Merges are written down when the pull request merges (any pull request,
//! not only CoderHelm's: the ticket is read from its title and branch), and
//! older merges are read from the team's runs. Deploys are written down from
//! GitHub's deployment status events and from deploy workflow runs, of any
//! person or bot. A pull request is deployed to an environment when the
//! newest successful deploy there contains its merge commit, which GitHub's
//! compare answers once per pair of commits (kept: the answer never changes).
//!
//! What can't be told stays unknown, with the reason: a repository whose
//! deploys CoderHelm has never seen is not "not deployed".

use std::collections::{BTreeSet, HashMap};
use std::sync::Mutex;

use aws_sdk_dynamodb::types::AttributeValue;
use serde::{Deserialize, Serialize};

use crate::order_rules::{ItemState, Tri};

/// Settings-table sort key prefix of a merged pull request tied to a ticket:
/// `ORDERMERGED#<KEY>#<repo>#<number>`.
pub const MERGED_PREFIX: &str = "ORDERMERGED#";
/// The newest successful deploy of a repository to an environment:
/// `ORDERDEPLOY#<repo>#<env>`.
pub const DEPLOY_PREFIX: &str = "ORDERDEPLOY#";
/// A kept answer of "does this deployed commit contain this merge commit":
/// `ORDERCONTAINS#<repo>#<merge>#<deployed>`.
pub const CONTAINS_PREFIX: &str = "ORDERCONTAINS#";
/// How long a kept compare answer stays.
const CONTAINS_KEEP_SECS: i64 = 120 * 86_400;
/// The sprint's tickets as Navigator last read them (one row per team).
pub const SPRINT_SK: &str = "COURSE#SPRINT";
/// How long a read of the sprint is trusted by a gate. Older: the sprint is
/// not known, and a rule that needs it says so.
pub const SPRINT_FRESH_SECS: i64 = 12 * 3_600;

/// The environments order rules ask about.
pub const STAGING: &str = "staging";
pub const PRODUCTION: &str = "production";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MergedPr {
    pub key: String,
    /// `owner/name`, lower case.
    pub repo: String,
    pub number: u64,
    /// The commit the merge made; empty when GitHub didn't say.
    pub merge_sha: String,
    pub merged_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeployMark {
    pub repo: String,
    /// `staging` or `production`.
    pub env: String,
    pub sha: String,
    pub at: i64,
    /// `deployment_status` or `workflow_run`.
    pub source: String,
    #[serde(default)]
    pub run_id: u64,
}

/// The sprint's tickets as Navigator last read them, kept so a gate that has no
/// Jira of its own (a run about to start) can tell what "the rest of the
/// sprint" is.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SprintSnapshot {
    pub keys: Vec<String>,
    /// The keys Jira has as done.
    pub done: Vec<String>,
    pub read_at: i64,
}

impl SprintSnapshot {
    /// The keys, when the read is recent enough to rely on.
    pub fn fresh_keys(&self, now: i64) -> Option<&[String]> {
        (self.read_at > 0 && now - self.read_at <= SPRINT_FRESH_SECS && !self.keys.is_empty())
            .then_some(self.keys.as_slice())
    }
}

/// Where merges, deploys and kept compare answers live.
#[async_trait::async_trait]
pub trait Facts: Send + Sync {
    async fn merged_prs(&self, team: &str, key: &str) -> Result<Vec<MergedPr>, String>;
    async fn put_merged(&self, team: &str, pr: &MergedPr) -> Result<(), String>;
    async fn deploy_mark(
        &self,
        team: &str,
        repo: &str,
        env: &str,
    ) -> Result<Option<DeployMark>, String>;
    /// Whether any deploy of the repository has been recorded, in any environment.
    async fn repo_has_deploys(&self, team: &str, repo: &str) -> Result<bool, String>;
    /// Writes the mark when it is newer than the one kept; whether it was.
    async fn put_deploy_mark(&self, team: &str, mark: &DeployMark) -> Result<bool, String>;
    async fn kept_contains(
        &self,
        team: &str,
        repo: &str,
        merge: &str,
        deployed: &str,
    ) -> Result<Option<bool>, String>;
    async fn keep_contains(
        &self,
        team: &str,
        repo: &str,
        merge: &str,
        deployed: &str,
        contains: bool,
    ) -> Result<(), String>;
    async fn sprint(&self, team: &str) -> Result<Option<SprintSnapshot>, String>;
    async fn put_sprint(&self, team: &str, snap: &SprintSnapshot) -> Result<(), String>;
}

/// Asks GitHub whether `descendant` contains `ancestor` (its compare:
/// `ancestor...descendant` is `ahead` or `identical`).
#[async_trait::async_trait]
pub trait Compare: Send + Sync {
    async fn contains(&self, repo: &str, ancestor: &str, descendant: &str) -> Result<bool, String>;
}

/// The ticket keys a pull request is about: from its title and its branch
/// name (upper-cased, so `acme-12-delivery` reads as ACME-12), once each.
pub fn keys_of_pr(title: &str, head_ref: &str) -> Vec<String> {
    let mut out =
        crate::change_wait::ticket_keys(&format!("{} {}", title, head_ref.to_ascii_uppercase()));
    out.retain(|k| crate::order_rules::valid_key(k).is_some());
    out
}

/// Writes down a merged pull request for each ticket it is about.
pub async fn record_merge(
    facts: &dyn Facts,
    team: &str,
    keys: &[String],
    repo: &str,
    number: u64,
    merge_sha: &str,
    merged_at: i64,
) -> Result<usize, String> {
    let mut n = 0;
    let mut seen = BTreeSet::new();
    for k in keys {
        let Some(key) = crate::order_rules::valid_key(k) else {
            continue;
        };
        if !seen.insert(key.clone()) {
            continue;
        }
        facts
            .put_merged(
                team,
                &MergedPr {
                    key,
                    repo: repo.to_ascii_lowercase(),
                    number,
                    merge_sha: merge_sha.to_string(),
                    merged_at,
                },
            )
            .await?;
        n += 1;
    }
    Ok(n)
}

/// Which of the two environments a deploy's environment name is, if it is
/// one of them. Production counts for staging in order rules (see
/// [`crate::order_rules::evaluate`]), so a "production" deploy is only
/// written under production.
pub fn env_class(name: &str) -> Option<&'static str> {
    match crate::deploy_stats::env_of(name)? {
        crate::deploy_stats::Env::Staging => Some(STAGING),
        crate::deploy_stats::Env::Production => Some(PRODUCTION),
        _ => None,
    }
}

/// Whether `branch` is the repository's default branch (a `refs/heads/`
/// prefix is allowed). A deploy of any other ref says nothing about what the
/// default branch has shipped.
fn on_default_branch(payload: &serde_json::Value, branch: &str) -> bool {
    let default = payload["repository"]["default_branch"]
        .as_str()
        .unwrap_or("");
    !default.is_empty() && branch.strip_prefix("refs/heads/").unwrap_or(branch) == default
}

/// What a `deployment_status` event says about a deploy: `(env, sha)` when it
/// is a success to staging or production of the default branch.
pub fn deploy_from_status(payload: &serde_json::Value) -> Option<DeployMark> {
    let status = &payload["deployment_status"];
    if status["state"].as_str() != Some("success") {
        return None;
    }
    if !on_default_branch(payload, payload["deployment"]["ref"].as_str().unwrap_or("")) {
        return None;
    }
    let env = env_class(
        status["environment"]
            .as_str()
            .or_else(|| payload["deployment"]["environment"].as_str())?,
    )?;
    let sha = payload["deployment"]["sha"]
        .as_str()
        .filter(|s| !s.is_empty())?;
    let repo = payload["repository"]["full_name"].as_str()?;
    Some(DeployMark {
        repo: repo.to_ascii_lowercase(),
        env: env.to_string(),
        sha: sha.to_string(),
        at: parse_time(status["created_at"].as_str().unwrap_or("")),
        source: "deployment_status".into(),
        run_id: 0,
    })
}

/// What a finished workflow run says when it is a deploy workflow's success on
/// the default branch: the environment is the one its name says. A workflow
/// whose name says no environment is not guessed at: the deployment status
/// event, or the repository's deploy workflows setting, names it.
pub fn deploy_from_workflow_run(payload: &serde_json::Value) -> Option<DeployMark> {
    let run = &payload["workflow_run"];
    if run["conclusion"].as_str() != Some("success") {
        return None;
    }
    let name = run["name"].as_str().unwrap_or("");
    if !crate::deploy_stats::says_deploy(name) {
        return None;
    }
    if !on_default_branch(payload, run["head_branch"].as_str().unwrap_or("")) {
        return None;
    }
    let env = env_class(name)?;
    Some(DeployMark {
        repo: payload["repository"]["full_name"]
            .as_str()?
            .to_ascii_lowercase(),
        env: env.to_string(),
        sha: run["head_sha"]
            .as_str()
            .filter(|s| !s.is_empty())?
            .to_string(),
        at: parse_time(run["updated_at"].as_str().unwrap_or("")),
        source: "workflow_run".into(),
        run_id: run["id"].as_u64().unwrap_or(0),
    })
}

fn parse_time(s: &str) -> i64 {
    chrono::DateTime::parse_from_rfc3339(s)
        .map(|d| d.timestamp())
        .unwrap_or_else(|_| chrono::Utc::now().timestamp())
}

/// Whether a pull request's merge commit is in the newest deploy of its
/// repository to `env`.
async fn deployed_to(
    facts: &dyn Facts,
    cmp: &dyn Compare,
    team: &str,
    pr: &MergedPr,
    env: &str,
) -> Tri {
    let label = format!("{}#{}", pr.repo, pr.number);
    let mark = match facts.deploy_mark(team, &pr.repo, env).await {
        Ok(Some(m)) => m,
        Ok(None) => {
            let seen_any = facts
                .repo_has_deploys(team, &pr.repo)
                .await
                .unwrap_or(false);
            return Tri::Unknown(if seen_any {
                format!("no {env} deploy of {} has been recorded", pr.repo)
            } else {
                format!(
                    "deploy state unknown for {}: connect deployments so CoderHelm sees them",
                    pr.repo
                )
            });
        }
        Err(e) => return Tri::Unknown(format!("deploys couldn't be read: {e}")),
    };
    if pr.merge_sha.is_empty() {
        return Tri::Unknown(format!("the merge commit of {label} isn't known"));
    }
    if mark.sha == pr.merge_sha {
        return Tri::Yes;
    }
    // A deploy that finished before the merge can't hold it.
    if pr.merged_at > 0 && mark.at > 0 && mark.at < pr.merged_at {
        return Tri::No;
    }
    match facts
        .kept_contains(team, &pr.repo, &pr.merge_sha, &mark.sha)
        .await
    {
        Ok(Some(true)) => return Tri::Yes,
        Ok(Some(false)) => return Tri::No,
        _ => {}
    }
    match cmp.contains(&pr.repo, &pr.merge_sha, &mark.sha).await {
        Ok(c) => {
            let _ = facts
                .keep_contains(team, &pr.repo, &pr.merge_sha, &mark.sha, c)
                .await;
            if c {
                Tri::Yes
            } else {
                Tri::No
            }
        }
        Err(e) => Tri::Unknown(format!(
            "GitHub couldn't compare {label} with the deploy: {e}"
        )),
    }
}

fn all_of(parts: Vec<Tri>) -> Tri {
    let mut unknown: Option<String> = None;
    for p in parts {
        match p {
            Tri::No => return Tri::No,
            Tri::Unknown(w) => unknown = unknown.or(Some(w)),
            Tri::Yes => {}
        }
    }
    unknown.map_or(Tri::Yes, Tri::Unknown)
}

/// What is known about one ticket. `done_without_code`: Jira has it done and
/// CoderHelm knows of no code for it, so nothing waits on a merge.
pub async fn item_state(
    facts: &dyn Facts,
    cmp: &dyn Compare,
    team: &str,
    key: &str,
    done_without_code: bool,
) -> ItemState {
    let prs = match facts.merged_prs(team, key).await {
        Ok(p) => p,
        Err(e) => return ItemState::unknown(&format!("merges couldn't be read: {e}")),
    };
    if prs.is_empty() {
        return if done_without_code {
            ItemState {
                merged: Tri::Yes,
                on_staging: Tri::Yes,
                in_production: Tri::Yes,
                out: Tri::Yes,
            }
        } else {
            ItemState {
                merged: Tri::No,
                on_staging: Tri::No,
                in_production: Tri::No,
                out: Tri::No,
            }
        };
    }
    let mut staging = Vec::new();
    let mut prod = Vec::new();
    for pr in &prs {
        staging.push(deployed_to(facts, cmp, team, pr, STAGING).await);
        prod.push(deployed_to(facts, cmp, team, pr, PRODUCTION).await);
    }
    let in_production = all_of(prod);
    let out = match &in_production {
        // Merged where deploy is not known: that is as far as it can be told.
        Tri::Unknown(_) => Tri::Yes,
        other => other.clone(),
    };
    ItemState {
        merged: Tri::Yes,
        on_staging: all_of(staging),
        in_production,
        out,
    }
}

/// What is known about each of `keys`, for judging rules. `done`: the keys
/// Jira has as done (a done ticket with no merged code is finished).
pub async fn states_for(
    facts: &dyn Facts,
    cmp: &dyn Compare,
    team: &str,
    keys: &[String],
    done: &[String],
) -> HashMap<String, ItemState> {
    let mut out = HashMap::new();
    for k in keys {
        if out.contains_key(k) {
            continue;
        }
        let st = item_state(facts, cmp, team, k, done.contains(k)).await;
        out.insert(k.clone(), st);
    }
    out
}

/// The tickets a gate must read to judge the binding rules of `subject`: the
/// objects of its rules, and the whole sprint for a rule that goes after it.
pub fn keys_to_read(
    rules: &[crate::order_rules::Rule],
    subject: &str,
    sprint: &[String],
) -> Vec<String> {
    use crate::course_model::RuleKind;
    let mut out: Vec<String> = Vec::new();
    for r in rules
        .iter()
        .filter(|r| r.binding && r.subject_key == subject)
    {
        match r.kind {
            RuleKind::AfterSprintOut => {
                out.extend(sprint.iter().filter(|k| *k != subject).cloned())
            }
            _ => out.extend(r.object_key.clone()),
        }
    }
    out.sort();
    out.dedup();
    out
}

/// The rules that hold `subject`'s first run back now, judged from the team's
/// facts. The one judgment the worker's gate and the dashboard's give ask, so
/// what a person is told at the give is what the run does.
pub async fn start_blockers(
    facts: &dyn Facts,
    cmp: &dyn Compare,
    team: &str,
    rules: &[crate::order_rules::Rule],
    subject: &str,
    now: i64,
) -> Vec<crate::order_rules::Blocker> {
    use crate::order_rules::{blockers, holds_start, Ctx, Gate};
    if !rules
        .iter()
        .any(|r| r.subject_key == subject && holds_start(r))
    {
        return Vec::new();
    }
    let snap = facts.sprint(team).await.ok().flatten().unwrap_or_default();
    let sprint: Option<Vec<String>> = snap.fresh_keys(now).map(<[String]>::to_vec);
    let keys = keys_to_read(rules, subject, sprint.as_deref().unwrap_or(&[]));
    let states = states_for(facts, cmp, team, &keys, &snap.done).await;
    let state_of = |k: &str| {
        states
            .get(k)
            .cloned()
            .unwrap_or_else(|| ItemState::unknown("it wasn't read"))
    };
    let ctx = Ctx {
        state_of: &state_of,
        sprint: sprint.as_deref(),
    };
    blockers(rules, subject, Gate::Start, &ctx)
}

// ── Storage ─────────────────────────────────────────────────────────────────

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn err(e: impl std::error::Error + Send + Sync + 'static) -> String {
    aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string()
}

fn doc<T: for<'de> Deserialize<'de>>(i: &HashMap<String, AttributeValue>) -> Option<T> {
    i.get("doc")
        .and_then(|d| d.as_s().ok())
        .and_then(|d| serde_json::from_str(d).ok())
}

/// The settings table, and the runs table for merges from before the ledger.
pub struct DynamoFacts {
    pub dynamo: aws_sdk_dynamodb::Client,
    pub settings_table: String,
    pub runs_table: String,
}

#[async_trait::async_trait]
impl Facts for DynamoFacts {
    async fn merged_prs(&self, team: &str, key: &str) -> Result<Vec<MergedPr>, String> {
        let out = self
            .dynamo
            .query()
            .table_name(&self.settings_table)
            .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
            .expression_attribute_values(":pk", s(team))
            .expression_attribute_values(":p", s(&format!("{MERGED_PREFIX}{key}#")))
            .limit(50)
            .send()
            .await
            .map_err(err)?;
        let mut prs: Vec<MergedPr> = out.items().iter().filter_map(doc::<MergedPr>).collect();
        // Merges from before the ledger: the team's runs for the ticket.
        let runs = self
            .dynamo
            .query()
            .table_name(&self.runs_table)
            .index_name("ticket-index")
            .key_condition_expression("team_id = :t AND ticket_id = :k")
            .expression_attribute_values(":t", s(team))
            .expression_attribute_values(":k", s(key))
            .send()
            .await
            .map_err(err)?;
        for r in runs.items() {
            let g = |k: &str| {
                r.get(k)
                    .and_then(|v| v.as_s().ok())
                    .cloned()
                    .unwrap_or_default()
            };
            if g("pr_outcome") != "merged" {
                continue;
            }
            let number = r
                .get("pr_number")
                .and_then(|v| v.as_n().ok())
                .and_then(|n| n.parse::<u64>().ok())
                .unwrap_or(0);
            let repo = g("repo").to_ascii_lowercase();
            if number == 0
                || repo.is_empty()
                || prs.iter().any(|p| p.repo == repo && p.number == number)
            {
                continue;
            }
            prs.push(MergedPr {
                key: key.to_string(),
                repo,
                number,
                merge_sha: g("merge_commit_sha"),
                merged_at: parse_time(&g("merged_at")),
            });
        }
        Ok(prs)
    }

    async fn put_merged(&self, team: &str, pr: &MergedPr) -> Result<(), String> {
        let d = serde_json::to_string(pr).map_err(|e| e.to_string())?;
        self.dynamo
            .put_item()
            .table_name(&self.settings_table)
            .item("pk", s(team))
            .item(
                "sk",
                s(&format!(
                    "{MERGED_PREFIX}{}#{}#{:09}",
                    pr.key, pr.repo, pr.number
                )),
            )
            .item("doc", s(&d))
            .item("record_type", s("order_merged"))
            .send()
            .await
            .map_err(err)?;
        Ok(())
    }

    async fn deploy_mark(
        &self,
        team: &str,
        repo: &str,
        env: &str,
    ) -> Result<Option<DeployMark>, String> {
        let out = self
            .dynamo
            .get_item()
            .table_name(&self.settings_table)
            .key("pk", s(team))
            .key(
                "sk",
                s(&format!(
                    "{DEPLOY_PREFIX}{}#{env}",
                    repo.to_ascii_lowercase()
                )),
            )
            .consistent_read(true)
            .send()
            .await
            .map_err(err)?;
        Ok(out.item().and_then(doc::<DeployMark>))
    }

    async fn repo_has_deploys(&self, team: &str, repo: &str) -> Result<bool, String> {
        let out = self
            .dynamo
            .query()
            .table_name(&self.settings_table)
            .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
            .expression_attribute_values(":pk", s(team))
            .expression_attribute_values(
                ":p",
                s(&format!("{DEPLOY_PREFIX}{}#", repo.to_ascii_lowercase())),
            )
            .limit(1)
            .send()
            .await
            .map_err(err)?;
        Ok(!out.items().is_empty())
    }

    async fn put_deploy_mark(&self, team: &str, mark: &DeployMark) -> Result<bool, String> {
        let d = serde_json::to_string(mark).map_err(|e| e.to_string())?;
        match self
            .dynamo
            .put_item()
            .table_name(&self.settings_table)
            .item("pk", s(team))
            .item(
                "sk",
                s(&format!(
                    "{DEPLOY_PREFIX}{}#{}",
                    mark.repo.to_ascii_lowercase(),
                    mark.env
                )),
            )
            .item("doc", s(&d))
            .item("at", AttributeValue::N(mark.at.to_string()))
            .item("record_type", s("order_deploy"))
            .condition_expression("attribute_not_exists(sk) OR #at <= :at")
            .expression_attribute_names("#at", "at")
            .expression_attribute_values(":at", AttributeValue::N(mark.at.to_string()))
            .send()
            .await
        {
            Ok(_) => Ok(true),
            Err(e)
                if e.as_service_error()
                    .is_some_and(|x| x.is_conditional_check_failed_exception()) =>
            {
                Ok(false)
            }
            Err(e) => Err(err(e)),
        }
    }

    async fn kept_contains(
        &self,
        team: &str,
        repo: &str,
        merge: &str,
        deployed: &str,
    ) -> Result<Option<bool>, String> {
        let out = self
            .dynamo
            .get_item()
            .table_name(&self.settings_table)
            .key("pk", s(team))
            .key("sk", s(&contains_sk(repo, merge, deployed)))
            .send()
            .await
            .map_err(err)?;
        Ok(out
            .item()
            .and_then(|i| i.get("contains"))
            .and_then(|v| v.as_bool().ok())
            .copied())
    }

    async fn keep_contains(
        &self,
        team: &str,
        repo: &str,
        merge: &str,
        deployed: &str,
        contains: bool,
    ) -> Result<(), String> {
        self.dynamo
            .put_item()
            .table_name(&self.settings_table)
            .item("pk", s(team))
            .item("sk", s(&contains_sk(repo, merge, deployed)))
            .item("contains", AttributeValue::Bool(contains))
            .item(
                "ttl",
                AttributeValue::N(
                    (chrono::Utc::now().timestamp() + CONTAINS_KEEP_SECS).to_string(),
                ),
            )
            .send()
            .await
            .map_err(err)?;
        Ok(())
    }

    async fn sprint(&self, team: &str) -> Result<Option<SprintSnapshot>, String> {
        let out = self
            .dynamo
            .get_item()
            .table_name(&self.settings_table)
            .key("pk", s(team))
            .key("sk", s(SPRINT_SK))
            .send()
            .await
            .map_err(err)?;
        Ok(out.item().and_then(doc::<SprintSnapshot>))
    }

    async fn put_sprint(&self, team: &str, snap: &SprintSnapshot) -> Result<(), String> {
        let d = serde_json::to_string(snap).map_err(|e| e.to_string())?;
        self.dynamo
            .put_item()
            .table_name(&self.settings_table)
            .item("pk", s(team))
            .item("sk", s(SPRINT_SK))
            .item("doc", s(&d))
            .send()
            .await
            .map_err(err)?;
        Ok(())
    }
}

fn contains_sk(repo: &str, merge: &str, deployed: &str) -> String {
    format!(
        "{CONTAINS_PREFIX}{}#{merge}#{deployed}",
        repo.to_ascii_lowercase()
    )
}

/// Facts in memory (tests).
#[derive(Default)]
pub struct MemoryFacts {
    pub merged: Mutex<Vec<(String, MergedPr)>>,
    pub deploys: Mutex<HashMap<(String, String, String), DeployMark>>,
    pub kept: Mutex<HashMap<String, bool>>,
    pub sprints: Mutex<HashMap<String, SprintSnapshot>>,
}

#[async_trait::async_trait]
impl Facts for MemoryFacts {
    async fn merged_prs(&self, team: &str, key: &str) -> Result<Vec<MergedPr>, String> {
        Ok(self
            .merged
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|(t, p)| t == team && p.key == key)
            .map(|(_, p)| p.clone())
            .collect())
    }
    async fn put_merged(&self, team: &str, pr: &MergedPr) -> Result<(), String> {
        let mut g = self.merged.lock().unwrap_or_else(|e| e.into_inner());
        g.retain(|(t, p)| {
            !(t == team && p.key == pr.key && p.repo == pr.repo && p.number == pr.number)
        });
        g.push((team.to_string(), pr.clone()));
        Ok(())
    }
    async fn deploy_mark(
        &self,
        team: &str,
        repo: &str,
        env: &str,
    ) -> Result<Option<DeployMark>, String> {
        Ok(self
            .deploys
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(team.into(), repo.to_ascii_lowercase(), env.into()))
            .cloned())
    }
    async fn repo_has_deploys(&self, team: &str, repo: &str) -> Result<bool, String> {
        Ok(self
            .deploys
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .any(|(t, r, _)| t == team && *r == repo.to_ascii_lowercase()))
    }
    async fn put_deploy_mark(&self, team: &str, mark: &DeployMark) -> Result<bool, String> {
        let mut g = self.deploys.lock().unwrap_or_else(|e| e.into_inner());
        let k = (
            team.to_string(),
            mark.repo.to_ascii_lowercase(),
            mark.env.clone(),
        );
        if g.get(&k).is_some_and(|m| m.at > mark.at) {
            return Ok(false);
        }
        g.insert(k, mark.clone());
        Ok(true)
    }
    async fn kept_contains(
        &self,
        team: &str,
        repo: &str,
        merge: &str,
        deployed: &str,
    ) -> Result<Option<bool>, String> {
        Ok(self
            .kept
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&format!("{team}{}", contains_sk(repo, merge, deployed)))
            .copied())
    }
    async fn keep_contains(
        &self,
        team: &str,
        repo: &str,
        merge: &str,
        deployed: &str,
        contains: bool,
    ) -> Result<(), String> {
        self.kept.lock().unwrap_or_else(|e| e.into_inner()).insert(
            format!("{team}{}", contains_sk(repo, merge, deployed)),
            contains,
        );
        Ok(())
    }
    async fn sprint(&self, team: &str) -> Result<Option<SprintSnapshot>, String> {
        Ok(self
            .sprints
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(team)
            .cloned())
    }
    async fn put_sprint(&self, team: &str, snap: &SprintSnapshot) -> Result<(), String> {
        self.sprints
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(team.to_string(), snap.clone());
        Ok(())
    }
}

/// A compare with fixed answers (tests): `(ancestor, descendant)` pairs that
/// contain, and a count of asks.
#[derive(Default)]
pub struct FixedCompare {
    pub contains: Vec<(String, String)>,
    pub fail: bool,
    pub asked: Mutex<u32>,
}

#[async_trait::async_trait]
impl Compare for FixedCompare {
    async fn contains(&self, _repo: &str, a: &str, d: &str) -> Result<bool, String> {
        *self.asked.lock().unwrap_or_else(|e| e.into_inner()) += 1;
        if self.fail {
            return Err("GitHub answered 502".into());
        }
        Ok(self.contains.iter().any(|(x, y)| x == a && y == d))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const T: &str = "TEAM#acme";

    fn merged(key: &str, repo: &str, n: u64, sha: &str, at: i64) -> MergedPr {
        MergedPr {
            key: key.into(),
            repo: repo.into(),
            number: n,
            merge_sha: sha.into(),
            merged_at: at,
        }
    }

    fn mark(repo: &str, env: &str, sha: &str, at: i64) -> DeployMark {
        DeployMark {
            repo: repo.into(),
            env: env.into(),
            sha: sha.into(),
            at,
            source: "deployment_status".into(),
            run_id: 0,
        }
    }

    #[test]
    fn ticket_keys_come_from_the_title_and_the_branch() {
        assert_eq!(
            keys_of_pr("ACME-12: delivery windows", "feature/acme-13-api"),
            vec!["ACME-12".to_string(), "ACME-13".to_string()]
        );
        assert!(keys_of_pr("Bump the dependency", "dependabot/npm/lodash").is_empty());
    }

    #[tokio::test]
    async fn a_merge_is_written_for_each_ticket_once() {
        let f = MemoryFacts::default();
        let n = record_merge(
            &f,
            T,
            &["ACME-1".into(), "acme-1".into(), "ACME-2".into()],
            "Acme/Web",
            7,
            "aaa",
            100,
        )
        .await
        .unwrap();
        assert_eq!(n, 2);
        assert_eq!(f.merged_prs(T, "ACME-1").await.unwrap()[0].repo, "acme/web");
        assert!(f
            .merged_prs("TEAM#other", "ACME-1")
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn a_ticket_with_no_merge_is_not_merged_and_a_done_ticket_without_code_is_out() {
        let f = MemoryFacts::default();
        let c = FixedCompare::default();
        let st = item_state(&f, &c, T, "ACME-1", false).await;
        assert_eq!(st.merged, Tri::No);
        let st = item_state(&f, &c, T, "ACME-1", true).await;
        assert_eq!(st.out, Tri::Yes);
    }

    #[tokio::test]
    async fn deployed_means_the_newest_deploy_contains_the_merge_commit() {
        let f = MemoryFacts::default();
        f.put_merged(T, &merged("ACME-1", "acme/api", 5, "m1", 100))
            .await
            .unwrap();
        f.put_deploy_mark(T, &mark("acme/api", PRODUCTION, "d9", 200))
            .await
            .unwrap();
        let c = FixedCompare {
            contains: vec![("m1".into(), "d9".into())],
            ..Default::default()
        };
        let st = item_state(&f, &c, T, "ACME-1", false).await;
        assert_eq!(st.merged, Tri::Yes);
        assert_eq!(st.in_production, Tri::Yes);
        // Staging has no deploy of its own: unknown, with the reason.
        assert!(
            matches!(&st.on_staging, Tri::Unknown(w) if w.contains("no staging deploy")),
            "{st:?}"
        );
        // Asked again, the kept answer is used.
        item_state(&f, &c, T, "ACME-1", false).await;
        assert_eq!(
            *c.asked.lock().unwrap(),
            1,
            "one compare per pair of commits"
        );
    }

    #[tokio::test]
    async fn a_deploy_that_does_not_contain_the_merge_says_not_deployed() {
        let f = MemoryFacts::default();
        f.put_merged(T, &merged("ACME-1", "acme/api", 5, "m1", 100))
            .await
            .unwrap();
        f.put_deploy_mark(T, &mark("acme/api", PRODUCTION, "d1", 300))
            .await
            .unwrap();
        let st = item_state(&f, &FixedCompare::default(), T, "ACME-1", false).await;
        assert_eq!(st.in_production, Tri::No);
        // A deploy from before the merge needs no compare at all.
        f.put_deploy_mark(T, &mark("acme/api", STAGING, "d0", 50))
            .await
            .unwrap();
        let c = FixedCompare::default();
        let st = item_state(&f, &c, T, "ACME-1", false).await;
        assert_eq!(st.on_staging, Tri::No);
    }

    #[tokio::test]
    async fn a_repository_with_no_deploy_signal_stays_unknown_and_merged_counts_as_out() {
        let f = MemoryFacts::default();
        f.put_merged(T, &merged("ACME-1", "acme/web", 9, "m9", 100))
            .await
            .unwrap();
        let st = item_state(&f, &FixedCompare::default(), T, "ACME-1", false).await;
        let Tri::Unknown(why) = &st.in_production else {
            panic!("{st:?}")
        };
        assert!(why.contains("deploy state unknown for acme/web"), "{why}");
        assert_eq!(st.out, Tri::Yes, "merged where deploys are not known");
        assert_eq!(st.merged, Tri::Yes);
    }

    #[tokio::test]
    async fn a_failed_compare_is_unknown_never_deployed() {
        let f = MemoryFacts::default();
        f.put_merged(T, &merged("ACME-1", "acme/api", 5, "m1", 100))
            .await
            .unwrap();
        f.put_deploy_mark(T, &mark("acme/api", PRODUCTION, "d9", 200))
            .await
            .unwrap();
        let c = FixedCompare {
            fail: true,
            ..Default::default()
        };
        let st = item_state(&f, &c, T, "ACME-1", false).await;
        assert!(matches!(st.in_production, Tri::Unknown(_)), "{st:?}");
    }

    #[tokio::test]
    async fn a_ticket_with_two_pull_requests_is_deployed_when_both_are() {
        let f = MemoryFacts::default();
        f.put_merged(T, &merged("ACME-1", "acme/api", 5, "m1", 100))
            .await
            .unwrap();
        f.put_merged(T, &merged("ACME-1", "acme/web", 6, "m2", 100))
            .await
            .unwrap();
        f.put_deploy_mark(T, &mark("acme/api", PRODUCTION, "d9", 200))
            .await
            .unwrap();
        f.put_deploy_mark(T, &mark("acme/web", PRODUCTION, "w9", 200))
            .await
            .unwrap();
        let c = FixedCompare {
            contains: vec![("m1".into(), "d9".into())],
            ..Default::default()
        };
        let st = item_state(&f, &c, T, "ACME-1", false).await;
        assert_eq!(st.in_production, Tri::No, "the web change is not out yet");
    }

    #[tokio::test]
    async fn an_older_deploy_never_replaces_a_newer_one() {
        let f = MemoryFacts::default();
        assert!(f
            .put_deploy_mark(T, &mark("acme/api", PRODUCTION, "new", 300))
            .await
            .unwrap());
        assert!(!f
            .put_deploy_mark(T, &mark("acme/api", PRODUCTION, "old", 100))
            .await
            .unwrap());
        assert_eq!(
            f.deploy_mark(T, "acme/api", PRODUCTION)
                .await
                .unwrap()
                .unwrap()
                .sha,
            "new"
        );
    }

    #[test]
    fn deploys_are_read_from_status_events_and_deploy_workflow_runs() {
        let status = json!({
            "deployment_status": {"state": "success", "environment": "Production", "created_at": "2026-12-01T10:00:00Z"},
            "deployment": {"sha": "abc", "environment": "Production", "ref": "main"},
            "repository": {"full_name": "Acme/Api", "default_branch": "main"}
        });
        let m = deploy_from_status(&status).unwrap();
        assert_eq!(
            (m.repo.as_str(), m.env.as_str(), m.sha.as_str()),
            ("acme/api", "production", "abc")
        );
        let mut failed = status.clone();
        failed["deployment_status"]["state"] = json!("failure");
        assert!(deploy_from_status(&failed).is_none());
        let mut feature = status.clone();
        feature["deployment"]["ref"] = json!("feature/x");
        assert!(
            deploy_from_status(&feature).is_none(),
            "a feature branch's deploy is not what the default branch shipped"
        );
        feature["deployment"]["ref"] = json!("refs/heads/main");
        assert!(deploy_from_status(&feature).is_some());
        let mut preview = status.clone();
        preview["deployment_status"]["environment"] = json!("pr-42");
        assert!(
            deploy_from_status(&preview).is_none(),
            "a preview is neither environment"
        );

        let run = json!({
            "workflow_run": {"name": "Deploy to staging", "conclusion": "success", "head_branch": "main",
                "head_sha": "ddd", "updated_at": "2026-12-01T11:00:00Z", "id": 77},
            "repository": {"full_name": "acme/api", "default_branch": "main"}
        });
        let m = deploy_from_workflow_run(&run).unwrap();
        assert_eq!(
            (m.env.as_str(), m.source.as_str(), m.run_id),
            ("staging", "workflow_run", 77)
        );
        let mut other = run.clone();
        other["workflow_run"]["name"] = json!("Deploy");
        assert!(
            deploy_from_workflow_run(&other).is_none(),
            "an environment nobody named is not guessed"
        );
        let mut branch = run.clone();
        branch["workflow_run"]["head_branch"] = json!("feature/x");
        assert!(deploy_from_workflow_run(&branch).is_none());
        let mut build = run.clone();
        build["workflow_run"]["name"] = json!("Build staging");
        assert!(deploy_from_workflow_run(&build).is_none());
    }
}
