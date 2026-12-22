//! The worker's side of agent permissions: the gate every tool loop asks,
//! where approval cards are announced, and how a loop that has to stop
//! (agents paused, or an approval nobody answered) ends its run.
//!
//! Every model loop runs through [`super::anthropic::converse_tool_loop`],
//! which takes a [`Gate`] and asks it before each call; [`super::provider::converse`]
//! builds that gate from the provider's [`PolicyScope`] and the agent named
//! at the call site. A test in this module reads the worker's sources and
//! fails when a tool executor is called anywhere else.

use common::run_ending::EndWrite;
use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use std::time::{Duration, Instant};

use common::agent_policy::approvals::Approval;
use common::agent_policy::gate::{Notifier, Wait};
use common::agent_policy::links::Channel;
use common::agent_policy::store::{DynamoStore, PolicyStore};
use common::agent_policy::{Agent, Gate, GateCtx, Stop};

use super::llm::ToolDefinition;
use crate::WorkerState;

/// What a model provider is working on: the team, and the run, repository
/// and person when known. Set where the run starts; every loop on that
/// provider is gated with it.
#[derive(Debug, Clone, Default)]
pub struct PolicyScope {
    pub team: String,
    pub run_id: String,
    pub repo: String,
    pub person: String,
    pub task: String,
    /// Work that isn't a run (a pull request review): what its approvals
    /// and decisions are kept under.
    pub thread: String,
    /// The agent a run as a whole belongs to when it isn't the default for
    /// each pass: a fix run started by an alert is the alert fixer's, one
    /// started by a log finding is log auto-fix's.
    pub origin: Option<Agent>,
    /// The person's own machine thinks for this run: it plans it, on their
    /// Claude plan. The steps before and around that plan call no model
    /// here (`ModelProvider::on_machine`).
    pub on_machine: bool,
}

impl PolicyScope {
    /// The agent a call site names, or the run's own when it has one.
    pub fn agent(&self, at_call_site: Agent) -> Agent {
        match (self.origin, at_call_site) {
            // The reviewer stays the reviewer whoever started the run.
            (_, Agent::Reviewer) => Agent::Reviewer,
            (Some(o), Agent::Planner | Agent::Coder) => o,
            _ => at_call_site,
        }
    }

    pub fn ctx(&self, agent: Agent) -> GateCtx {
        GateCtx::new(&self.team, self.agent(agent))
            .repo(&self.repo)
            .run(&self.run_id)
            .person(&self.person)
            .task(&self.task)
            .thread(&self.thread)
    }
}

/// The settings-table store.
pub fn store(state: &WorkerState) -> Arc<dyn PolicyStore> {
    Arc::new(DynamoStore::new(
        state.dynamo.clone(),
        state.config.settings_table_name.clone(),
    ))
}

/// The sandbox's network allowlist for a team: the list when its network is
/// limited, None when the team opened it. When the policy can't be read the
/// default list applies (limited).
///
/// A limited list also holds what CoderHelm's own work in the sandbox needs
/// (`agent_policy::sandbox::run_allowlist`): its tooling hosts, and the
/// team's own hosts from its settings (its listed web domains, the test and
/// preview addresses it saved). An end-to-end run once failed 20 of 20
/// against the team's staging site and its preview, both refused by the
/// proxy, while `check_url` read both pages; the run then asked a person to
/// widen CoderHelm's own allowlist.
pub async fn sandbox_egress(state: &WorkerState, team: &str) -> Option<Vec<String>> {
    let team_list = match store(state).load(team).await {
        Ok(p) if !p.sandbox.limit_egress => return None,
        Ok(p) => p.sandbox.egress.clone(),
        Err(_) => common::agent_policy::model::default_egress(),
    };
    let own = own_hosts(state, team).await;
    Some(common::agent_policy::sandbox::run_allowlist(
        &team_list, &own,
    ))
}

/// The team's own hosts from its settings: its listed web domains (what
/// `check_url` reads), the test addresses in Tests settings and the preview
/// addresses in each repository's preview access.
async fn own_hosts(state: &WorkerState, team: &str) -> Vec<String> {
    let domains = crate::passes::web_check::team_domains(state, team).await;
    let mut addresses: Vec<String> = Vec::new();
    let tests = common::e2e::store::Store::new(&state.dynamo, &state.config.tests_table_name);
    if tests.enabled() {
        if let Ok(s) = tests.settings(team).await {
            addresses.extend(s.report_sources.iter().map(|r| r.target_url.clone()));
        }
    }
    let previews = state
        .dynamo
        .query()
        .table_name(&state.config.settings_table_name)
        .key_condition_expression("pk = :pk AND begins_with(sk, :sk)")
        .expression_attribute_values(":pk", AttributeValue::S(team.to_string()))
        .expression_attribute_values(":sk", AttributeValue::S("PREVIEW_ACCESS#REPO#".into()))
        .projection_expression("address")
        .send()
        .await;
    if let Ok(o) = previews {
        addresses.extend(
            o.items()
                .iter()
                .filter_map(|i| i.get("address").and_then(|v| v.as_s().ok()).cloned()),
        );
    }
    let mut own = common::agent_policy::sandbox::own_hosts(&domains, &addresses);
    // The hosts the repositories' default branches name, each kept with its
    // source when it falls under a verified domain
    // (`agent_policy::repo_hosts`); the rest wait as suggestions in Settings.
    let derived = state
        .dynamo
        .query()
        .table_name(&state.config.settings_table_name)
        .key_condition_expression("pk = :pk AND begins_with(sk, :sk)")
        .expression_attribute_values(":pk", AttributeValue::S(team.to_string()))
        .expression_attribute_values(
            ":sk",
            AttributeValue::S(common::agent_policy::repo_hosts::SK_PREFIX.into()),
        )
        .send()
        .await;
    if let Ok(o) = derived {
        let derived: Vec<common::agent_policy::repo_hosts::Derived> = o
            .items()
            .iter()
            .filter_map(|i| i.get("hosts").and_then(|v| v.as_s().ok()))
            .filter_map(|j| {
                serde_json::from_str::<common::agent_policy::repo_hosts::RepoHosts>(j).ok()
            })
            .flat_map(|r| r.derived)
            .collect();
        let (allowed, _) = common::agent_policy::repo_hosts::sort(&derived, &domains);
        for a in allowed {
            if !common::agent_policy::sandbox::domain_allowed(&own, &a.host) {
                own.push(a.host.clone());
            }
            tracing::debug!(team, host = %a.host, source = %a.source, under = %a.under, "Sandbox reaches the team's own host");
        }
    }
    own
}

/// Reads where the repository's apps are served from its default branch
/// (end-to-end config, env templates, workflow environments, the default
/// branch's deploys) and keeps it on the team's settings
/// (`agent_policy::repo_hosts`). Never a pull request's head: a change could
/// otherwise name a host for the sandbox to reach. Read again only when the
/// default branch moved.
pub async fn learn_repo_hosts(
    state: &WorkerState,
    github: &crate::clients::github::GitHubClient,
    team: &str,
    owner: &str,
    repo: &str,
) {
    use common::agent_policy::repo_hosts::{self, RepoHosts};
    let full = format!("{owner}/{repo}");
    let Ok(branch) = github.get_default_branch(owner, repo).await else {
        return;
    };
    let Ok(sha) = github.get_ref(owner, repo, &branch).await else {
        return;
    };
    let sk = repo_hosts::settings_sk(&full);
    let kept = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S(team.to_string()))
        .key("sk", AttributeValue::S(sk.clone()))
        .send()
        .await
        .ok()
        .and_then(|o| o.item().cloned())
        .and_then(|i| i.get("hosts").and_then(|v| v.as_s().ok()).cloned())
        .and_then(|j| serde_json::from_str::<RepoHosts>(&j).ok());
    if kept.as_ref().is_some_and(|k| k.sha == sha) {
        return;
    }
    let Ok(tree) = github.get_tree(owner, repo, &sha).await else {
        return;
    };
    let mut files: Vec<(String, String)> = Vec::new();
    for p in tree
        .iter()
        .map(|e| e.path.as_str())
        .filter(|p| !p.contains("node_modules/") && repo_hosts::reads(p))
        .take(16)
    {
        if let Ok(text) = github.read_file(owner, repo, p, &sha).await {
            files.push((p.to_string(), text));
        }
    }
    let mut derived = repo_hosts::from_files(&files, &branch);
    let deploys: Vec<(String, String)> = github
        .deployments_with_statuses(owner, repo, &sha)
        .await
        .unwrap_or_default()
        .iter()
        .flat_map(|(d, statuses)| {
            let name = d["environment"].as_str().unwrap_or("deploy").to_string();
            statuses
                .iter()
                .filter_map(|s| s["environment_url"].as_str())
                .filter(|u| !u.is_empty())
                .map(move |u| (u.to_string(), name.clone()))
                .collect::<Vec<_>>()
        })
        .collect();
    for d in repo_hosts::from_deploys(&deploys) {
        if !derived.iter().any(|x| x.domain == d.domain) {
            derived.push(d);
        }
    }
    let record = RepoHosts {
        repo: full.clone(),
        sha,
        derived,
        at: chrono::Utc::now().to_rfc3339(),
    };
    tracing::info!(team, repo = %full, hosts = record.derived.len(), "Read where the repository's apps are served from its default branch");
    if let Err(e) = state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", AttributeValue::S(team.to_string()))
        .item("sk", AttributeValue::S(sk))
        .item(
            "hosts",
            AttributeValue::S(serde_json::to_string(&record).unwrap_or_default()),
        )
        .send()
        .await
    {
        tracing::warn!(team, repo = %full, error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "Could not keep the repository's app hosts");
    }
}

/// How long a run waits for an answer: until two minutes before its
/// deadline (enough to wrap up), at least 30 seconds, at most 12 minutes.
pub fn wait_budget(deadline: Option<Instant>) -> Duration {
    let max = Duration::from_secs(12 * 60);
    match deadline {
        Some(d) => d
            .saturating_duration_since(Instant::now())
            .saturating_sub(Duration::from_secs(120))
            .clamp(Duration::from_secs(30), max),
        None => max,
    }
}

/// The gate for one loop.
pub fn gate(state: &WorkerState, ctx: GateCtx, deadline: Option<Instant>) -> Gate {
    let notifier = ChannelNotifier {
        dynamo: state.dynamo.clone(),
        kms: state.kms.clone(),
        http: state.http.clone(),
        table: state.config.settings_table_name.clone(),
        secret: state.secrets.jwt_secret.clone(),
        sqs: state.sqs.clone(),
        queue_url: state.config.ticket_queue_url.clone(),
    };
    Gate::new(store(state), ctx)
        .with_notifier(Arc::new(notifier))
        .with_wait(Wait::Block {
            max: wait_budget(deadline),
            poll: Duration::from_secs(4),
        })
}

/// Where a team's approval channels are kept: their own settings item,
/// separate from the alert channels (`common::alert_notify::TEAM_SETTINGS_SK`).
pub const APPROVAL_CHANNELS_SK: &str = "APPROVAL_NOTIFY";

/// Announces approval cards and sign-in prompts, with signed Approve and Deny
/// links, on the team's approval channels only. Alert channels are for
/// alerts and never receive these. Nothing is sent when the team has no
/// approval channels; the card is still on the run page and in the
/// approvals queue.
pub struct ChannelNotifier {
    pub dynamo: aws_sdk_dynamodb::Client,
    pub kms: aws_sdk_kms::Client,
    pub http: reqwest::Client,
    pub table: String,
    pub secret: String,
    pub sqs: aws_sdk_sqs::Client,
    /// The worker's own queue, where a run's approval goes to reach whose
    /// run it is (`run_notice`).
    pub queue_url: String,
}

impl ChannelNotifier {
    /// The team's approval channels, opened, when they are on. Never the
    /// alert channels.
    async fn channels(&self, team: &str) -> Option<common::notify::Channels> {
        let item = match self
            .dynamo
            .get_item()
            .table_name(&self.table)
            .key(
                "pk",
                aws_sdk_dynamodb::types::AttributeValue::S(team.to_string()),
            )
            .key(
                "sk",
                aws_sdk_dynamodb::types::AttributeValue::S(APPROVAL_CHANNELS_SK.to_string()),
            )
            .send()
            .await
        {
            Ok(r) => r.item().cloned().unwrap_or_default(),
            Err(e) => {
                tracing::warn!(team, error = %e, "Couldn't read notification channels");
                return None;
            }
        };
        let enabled = item
            .get("enabled")
            .and_then(|v| v.as_bool().ok())
            .copied()
            .unwrap_or(false);
        if !enabled {
            return None;
        }
        let cipher = common::mcp_credentials::Kms {
            client: &self.kms,
            key_id: "",
        };
        let channels = common::notify::store::open_all(&cipher, team, &item)
            .await
            .usable();
        (!channels.is_empty()).then_some(channels)
    }

    /// Posts one message to the team's channels.
    pub async fn post(&self, team: &str, msg: &common::notify::Message) {
        if let Some(channels) = self.channels(team).await {
            let poster = common::notify::Http(&self.http);
            common::notify::deliver(&poster, &channels, msg, "agent notice").await;
        }
    }
}

#[async_trait::async_trait]
impl Notifier for ChannelNotifier {
    async fn approval_needed(&self, team: &str, a: &Approval) {
        if !a.run_id.is_empty() {
            common::local_runs::send::queue_approval(&self.sqs, &self.queue_url, team, &a.id).await;
        }
        let Some(channels) = self.channels(team).await else {
            return;
        };
        let poster = common::notify::Http(&self.http);
        // Each channel's buttons are signed for that channel.
        for kind in common::notify::ChannelKind::ALL {
            let Some(url) = channels.get(kind) else {
                continue;
            };
            let channel = match kind {
                common::notify::ChannelKind::Slack => Channel::Slack,
                common::notify::ChannelKind::Teams => Channel::Teams,
            };
            let msg =
                common::agent_policy::notify::approval_message(&self.secret, team, a, channel);
            let one = common::notify::Channels {
                teams: (kind == common::notify::ChannelKind::Teams).then(|| url.to_string()),
                slack: (kind == common::notify::ChannelKind::Slack).then(|| url.to_string()),
            };
            common::notify::deliver(&poster, &one, &msg, "agent approval").await;
        }
    }
}

/// The tools to give the model: `tools` without the ones the policy denies
/// whatever the call says (see [`Gate::offerable`]). The gate is told what
/// was offered, so a call to anything else is refused as unknown.
pub async fn offerable(gate: &mut Gate, tools: &[ToolDefinition]) -> Vec<ToolDefinition> {
    let keep = gate.offerable(tools.iter().map(|t| t.name.as_str())).await;
    let offered: Vec<ToolDefinition> = tools
        .iter()
        .filter(|t| keep.contains(&t.name))
        .map(|t| ToolDefinition {
            name: t.name.clone(),
            description: t.description.clone(),
            input_schema: t.input_schema.clone(),
        })
        .collect();
    if offered.len() < tools.len() {
        tracing::info!(
            agent = %gate.ctx.agent.map(|a| a.key()).unwrap_or_default(),
            withheld = ?tools.iter().filter(|t| !keep.contains(&t.name)).map(|t| t.name.as_str()).collect::<Vec<_>>(),
            "Not offering tools the agent permissions deny"
        );
    }
    gate.set_offered(offered.iter().map(|t| t.name.clone()));
    offered
}

/// What happened to one tool call.
pub enum Gated {
    /// The gate allowed it (or a person approved it) and it ran.
    Ran(Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>>),
    /// Not run; the model reads this instead of a result.
    Refused(String),
    /// The loop must end now.
    Stop(Stop),
}

/// Asks the gate, then runs the tool only if it may. The one place a tool
/// executor is called from a model loop.
pub async fn gated_execute(
    gate: &Gate,
    executor: &dyn super::llm::ToolExecutor,
    name: &str,
    input: &serde_json::Value,
    why: &str,
) -> Gated {
    use common::agent_policy::{Outcome, Request};
    match gate
        .check(Request {
            tool: name,
            args: input,
            why,
        })
        .await
    {
        Outcome::Run { .. } => Gated::Ran(executor.execute(name, input).await),
        Outcome::Refused { message, .. } | Outcome::Pending { message, .. } => {
            Gated::Refused(message)
        }
        Outcome::Stop(stop) => {
            record_stop(&stop);
            Gated::Stop(stop)
        }
    }
}

/// Sign-in prompts for a run: each connection with tools the run could use
/// that the person it works for hasn't connected (or the team hasn't set
/// up) and that its ticket refers to, or an error tracker its ticket's
/// errors would be in (`signin::run_could_use`), once per
/// connection per run. Each is kept on the run (the run page shows it as a
/// suggestion, never as a block) and posted to the team's Slack and Teams
/// channels with a link. The run carries on without it.
pub async fn sign_in_prompts_for_run(
    state: &WorkerState,
    team: &str,
    run_id: &str,
    person: &str,
    ticket: &str,
) {
    use common::agent_policy::signin::{self, Need};
    use common::mcp_remote::store::{AuthKind, Sharing, Status};
    if run_id.is_empty() {
        return;
    }
    let table = if state.config.mcp_configs_table_name.is_empty() {
        &state.config.settings_table_name
    } else {
        &state.config.mcp_configs_table_name
    };
    let rt = common::mcp_remote::runtime::Runtime::aws(
        state.dynamo.clone(),
        table,
        state.kms.clone(),
        &state.config.secrets_key_id,
        team,
    );
    let user = (!person.is_empty()).then_some(person);
    let usable: Vec<String> = rt
        .usable(user)
        .await
        .into_iter()
        .map(|(s, _)| s.id)
        .collect();
    let servers = rt.store.list_servers(team).await.unwrap_or_default();
    let st = store(state);
    let thread = format!("run:{run_id}");
    let mut prompts = Vec::new();
    for s in servers {
        if common::mcp_remote::tools::effective(&s).is_empty()
            || usable.contains(&s.id)
            || !signin::run_could_use(ticket, &s.name, &s.catalog_id, &s.url)
        {
            continue;
        }
        let need = match (s.sharing, s.auth, s.status) {
            // Nobody known to sign in for: a personal server can't be asked about.
            (Sharing::Personal, _, _) if user.is_none() => continue,
            (Sharing::Personal, AuthKind::OAuth, _) => Need::Personal,
            (Sharing::Shared, _, Status::Connected) => continue,
            (Sharing::Shared, _, _) => Need::TeamMissing,
            _ => continue,
        };
        if !signin::should_prompt(&*st, team, &thread, &s.id).await {
            continue;
        }
        let mut p = signin::prompt(&s.id, &s.name, need, false, "use it in this run");
        if need == Need::TeamMissing {
            // A run never waits for it: no "then try again". The same
            // words for every viewer: the run page offers an admin Connect
            // and tells anyone else to ask one.
            p.message = signin::run_team_missing_message(&p.server_name);
        }
        prompts.push(p);
    }
    if prompts.is_empty() {
        return;
    }
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key(
            "team_id",
            aws_sdk_dynamodb::types::AttributeValue::S(team.to_string()),
        )
        .key(
            "run_id",
            aws_sdk_dynamodb::types::AttributeValue::S(run_id.to_string()),
        )
        .update_expression("SET sign_in_prompts = :p")
        .condition_expression("attribute_exists(run_id)")
        .expression_attribute_values(
            ":p",
            aws_sdk_dynamodb::types::AttributeValue::S(
                serde_json::to_string(&prompts).unwrap_or_default(),
            ),
        )
        .send()
        .await;
    let notifier = ChannelNotifier {
        dynamo: state.dynamo.clone(),
        kms: state.kms.clone(),
        http: state.http.clone(),
        table: state.config.settings_table_name.clone(),
        secret: state.secrets.jwt_secret.clone(),
        sqs: state.sqs.clone(),
        queue_url: state.config.ticket_queue_url.clone(),
    };
    for p in &prompts {
        notifier
            .post(
                team,
                &common::agent_policy::notify::sign_in_message(p, run_id),
            )
            .await;
    }
}

/// What a loop left for its message handler.
#[derive(Debug, Default)]
struct StopSlot {
    stop: Option<Stop>,
    /// The run the stop ended, once its failure path claimed it.
    run_id: String,
}

tokio::task_local! {
    /// Set while one worker message is handled: the stop a loop hit, if any,
    /// so the run ends with its note instead of as a failure.
    static STOPPED: Arc<std::sync::Mutex<StopSlot>>;
}

/// Runs `fut` with a place for a loop to leave its stop. Returns the stop
/// and the run it ended (empty when no run claimed it).
pub async fn watch_stops<F: std::future::Future>(fut: F) -> (F::Output, Option<(Stop, String)>) {
    let slot = Arc::new(std::sync::Mutex::new(StopSlot::default()));
    let out = STOPPED.scope(slot.clone(), fut).await;
    let left = slot
        .lock()
        .ok()
        .and_then(|mut s| s.stop.take().map(|st| (st, std::mem::take(&mut s.run_id))));
    (out, left)
}

/// A loop stopped: leave the stop for the message handler.
pub fn record_stop(stop: &Stop) {
    let _ = STOPPED.try_with(|s| {
        if let Ok(mut s) = s.lock() {
            s.stop.get_or_insert_with(|| stop.clone());
        }
    });
}

/// The stop a loop left in this message, if any.
#[cfg(test)]
pub fn current_stop() -> Option<Stop> {
    STOPPED
        .try_with(|s| s.lock().ok().and_then(|s| s.stop.clone()))
        .ok()
        .flatten()
}

/// Called where a run would be marked failed: when a loop stopped instead,
/// returns the stop (and remembers the run) so the run ends with its note.
pub fn claim_stop(run_id: &str) -> Option<Stop> {
    STOPPED
        .try_with(|s| {
            let mut s = s.lock().ok()?;
            let stop = s.stop.clone()?;
            if s.run_id.is_empty() {
                s.run_id = run_id.to_string();
            }
            Some(stop)
        })
        .ok()
        .flatten()
}

/// Keeps the work a loop stopped for an unanswered approval on its run
/// (`run_recovery::FIELD_RESUME_MESSAGE`), as the same run: the answer
/// sends it again (`gateway::routes::run_wake::approval_answered`), and the
/// one-time grant, kept for that run, lets the call through.
pub async fn keep_for_answer(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    raw: &serde_json::Value,
) {
    if run_id.is_empty() {
        return;
    }
    let again = resume_as_same_run(raw, run_id);
    let Ok(body) = serde_json::to_string(&again) else {
        return;
    };
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key(
            "team_id",
            aws_sdk_dynamodb::types::AttributeValue::S(team_id.to_string()),
        )
        .key(
            "run_id",
            aws_sdk_dynamodb::types::AttributeValue::S(run_id.to_string()),
        )
        .update_expression("SET #m = :m")
        .condition_expression("attribute_exists(run_id)")
        .expression_attribute_names("#m", common::run_recovery::FIELD_RESUME_MESSAGE)
        .expression_attribute_values(":m", aws_sdk_dynamodb::types::AttributeValue::S(body))
        .send()
        .await;
}

/// `raw` sent again as the same run: a ticket message continues `run_id`.
pub fn resume_as_same_run(raw: &serde_json::Value, run_id: &str) -> serde_json::Value {
    let mut again = raw.clone();
    if again.get("type").and_then(|t| t.as_str()) == Some("ticket") {
        again["continuation_run_id"] = serde_json::json!(run_id);
    }
    again
}

/// Ends a run a loop stopped: queued (agents paused; it resumes when the
/// pause ends) or waiting for input (an approval nobody answered), with the
/// note on the run. Never overwrites a run a person cancelled or closed.
pub async fn end_run_for_stop(state: &WorkerState, team_id: &str, run_id: &str, stop: &Stop) {
    // An approval the team's policy requires is not the run's to skip: the
    // stop is recorded as the judge's decision, without a model call.
    let judged = match stop {
        Stop::TimedOut { .. } => Some(
            crate::passes::stop_judge::cannot_proceed(
                state,
                team_id,
                &crate::passes::stop_judge::run_subject(run_id),
                crate::passes::stop_judge::Kind::Ask,
                "agent_policy",
                &stop.note(),
            )
            .await,
        ),
        Stop::Paused { .. } => None,
    };
    write_run_stop(state, team_id, run_id, stop, judged.as_ref()).await;
}

/// Writes the stop [`end_run_for_stop`] decided.
async fn write_run_stop(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    stop: &Stop,
    _judged: Option<&crate::passes::stop_judge::Judged>,
) {
    use aws_sdk_dynamodb::types::AttributeValue;
    use common::run_status::EndedValues;
    let status = match stop {
        Stop::Paused { .. } => common::run_status::QUEUED,
        Stop::TimedOut { .. } => common::run_status::NEEDS_INPUT,
    };
    let approval_id = match stop {
        Stop::TimedOut { approval } => approval.id.clone(),
        Stop::Paused { .. } => String::new(),
    };
    use common::run_wait::{NeedsInput, WaitingOn};
    let update = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", AttributeValue::S(team_id.to_string()))
        .key("run_id", AttributeValue::S(run_id.to_string()))
        .condition_expression(format!(
            "attribute_exists(run_id) AND {}",
            common::run_status::not_ended("#s")
        ))
        .expression_attribute_names("#s", "status");
    let update = match stop {
        // Waiting on a person: for the approval, by name.
        Stop::TimedOut { .. } => update
            .update_expression(
                "SET #s = :s, status_run_id = :sri, waiting_on = :wo, policy_note = :n, \
                 policy_approval = :a, updated_at = :t",
            )
            .needs_input(
                run_id,
                &WaitingOn::fixed(
                    common::run_wake::APPROVAL_ACTION,
                    &stop.note(),
                    "",
                ),
                &common::handback::HandBack::of(common::handback::HumanOnly::Approval),
            ),
        Stop::Paused { .. } => update
            .update_expression(
                "SET #s = :s, status_run_id = :sri, policy_note = :n, policy_approval = :a, updated_at = :t",
            )
            .run_status(
                ":s",
                &common::run_ending::working(common::run_ending::Working::Queued, run_id),
            ),
    };
    let r = update
        .expression_attribute_values(":n", AttributeValue::S(stop.note()))
        .expression_attribute_values(":a", AttributeValue::S(approval_id))
        .expression_attribute_values(":t", AttributeValue::S(chrono::Utc::now().to_rfc3339()))
        .ended_values()
        .send()
        .await;
    match r {
        Ok(_) => {
            crate::passes::webhooks::emit_run(state, team_id, run_id, status).await;
        }
        Err(e) => tracing::warn!(run_id, error = %e, "Couldn't record why the run stopped"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn origin_agents_take_over_planning_and_coding_but_not_review() {
        let s = PolicyScope {
            team: "TEAM#a".into(),
            origin: Some(Agent::AlertFixer),
            ..Default::default()
        };
        assert_eq!(s.agent(Agent::Coder), Agent::AlertFixer);
        assert_eq!(s.agent(Agent::Planner), Agent::AlertFixer);
        assert_eq!(s.agent(Agent::Reviewer), Agent::Reviewer);
        let plain = PolicyScope::default();
        assert_eq!(plain.agent(Agent::Coder), Agent::Coder);
    }

    #[test]
    fn the_wait_leaves_time_to_wrap_up() {
        let soon = Instant::now() + Duration::from_secs(200);
        let b = wait_budget(Some(soon));
        assert!(b <= Duration::from_secs(80) && b >= Duration::from_secs(30));
        assert_eq!(wait_budget(None), Duration::from_secs(720));
        let past = Instant::now();
        assert_eq!(wait_budget(Some(past)), Duration::from_secs(30));
    }

    #[tokio::test]
    async fn a_stop_is_seen_by_the_message_handler() {
        let stop = Stop::Paused {
            reason: "freeze".into(),
        };
        let s2 = stop.clone();
        let ((), got) = watch_stops(async move {
            record_stop(&s2);
            assert!(current_stop().unwrap().note().contains("freeze"));
            assert!(claim_stop("run-9").is_some());
        })
        .await;
        assert_eq!(got, Some((stop, "run-9".to_string())));
        // Outside a watched message nothing is kept and nothing panics.
        record_stop(&Stop::Paused {
            reason: String::new(),
        });
        assert!(current_stop().is_none());
    }

    /// The bypass test: every call to a tool executor goes through the gated
    /// loop. A `.execute(` anywhere else in the worker fails this test unless
    /// it is one executor handing a call to another inside its own
    /// `execute` (already gated by the loop that called it), a test, or one
    /// of the reviewed exceptions below.
    #[test]
    fn every_tool_call_goes_through_the_gate() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut files = Vec::new();
        collect(&root, &mut files);
        // file, and why its call is gated elsewhere.
        const REVIEWED: &[(&str, &str)] = &[
            (
                "passes/plan_chat.rs",
                "the plan chat's tool calls are gated in the gateway before it invokes the worker",
            ),
            (
                "passes/agent_tools.rs",
                "an asked team agent's executor hands its calls to the parent executor; the asked \
                 agent's own loop is gated, and so was the ask_team_agent call",
            ),
            (
                "agent/policy.rs",
                "gated_execute: the executor runs only on Outcome::Run",
            ),
        ];
        let mut bad = Vec::new();
        for f in &files {
            let rel = f
                .strip_prefix(&root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            let src = std::fs::read_to_string(f).unwrap();
            let code = src.split("#[cfg(test)]").next().unwrap_or(&src);
            for (i, line) in code.lines().enumerate() {
                let t = line.trim();
                if t.starts_with("//") {
                    continue;
                }
                let calls_executor = t.contains(".execute(name")
                    || t.contains(".execute(tool_name")
                    || t.contains("executor.execute(")
                    || (t.starts_with(".execute(") && !t.contains("sql"));
                if !calls_executor {
                    continue;
                }
                if rel == "agent/anthropic.rs" {
                    // The loop itself: must be the gated call.
                    if !code.contains("gated_execute(")
                        || t.contains("tool_executor.execute(tool_name")
                    {
                        bad.push(format!(
                            "{rel}:{} calls the executor without the gate",
                            i + 1
                        ));
                    }
                    continue;
                }
                if REVIEWED.iter().any(|(r, _)| *r == rel) {
                    continue;
                }
                // Inside an `impl ToolExecutor`'s own execute: a delegate.
                let before = &code[..code.lines().take(i).map(|l| l.len() + 1).sum::<usize>()];
                let last_impl = before.rfind("impl");
                let in_executor = last_impl
                    .map(|at| {
                        before[at..]
                            .lines()
                            .next()
                            .unwrap_or("")
                            .contains("ToolExecutor for")
                    })
                    .unwrap_or(false);
                if !in_executor {
                    bad.push(format!("{rel}:{}: {t}", i + 1));
                }
            }
        }
        assert!(
            bad.is_empty(),
            "tool calls that skip the policy gate:\n{}",
            bad.join("\n")
        );

        // And the loop asks the gate before it runs a tool.
        let anthropic = std::fs::read_to_string(root.join("agent/anthropic.rs")).unwrap();
        let body = anthropic
            .split("pub async fn converse_tool_loop(")
            .nth(1)
            .unwrap();
        let check = body
            .find("gated_execute(")
            .expect("the loop calls gated_execute");
        assert!(!body[..check].contains("tool_executor.execute("));
    }

    struct Counting(std::sync::atomic::AtomicUsize);

    #[async_trait::async_trait]
    impl super::super::llm::ToolExecutor for Counting {
        async fn execute(
            &self,
            _name: &str,
            _input: &serde_json::Value,
        ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(serde_json::json!("done"))
        }
    }

    /// A denied call never reaches the executor; an allowed one does; a
    /// pause stops the loop.
    #[tokio::test]
    async fn the_executor_runs_only_when_the_gate_allows() {
        use common::agent_policy::model::{Decision, Rule, RuleSource, Scope, TeamPolicy};
        use common::agent_policy::store::MemStore;
        let store = Arc::new(MemStore::new());
        let mut p = TeamPolicy::starting();
        p.version = 1;
        p.rules.push(Rule {
            id: "no-writes-here".into(),
            scope: Scope::Repo,
            repo: Some("acme/web".into()),
            agent: None,
            kind: None,
            server: None,
            tool: Some("write_file".into()),
            risk: None,
            command: None,
            decision: Decision::Deny,
            locked: false,
            note: String::new(),
            source: RuleSource::Manual,
            created_by: String::new(),
            created_at: String::new(),
        });
        store.save("TEAM#a", &p, 0).await.unwrap();
        let ctx = PolicyScope {
            team: "TEAM#a".into(),
            repo: "acme/web".into(),
            run_id: "r1".into(),
            ..Default::default()
        }
        .ctx(Agent::Coder);
        let gate = Gate::new(store.clone(), ctx).offering(["write_file", "read_file"]);
        let ex = Counting(Default::default());
        let input = serde_json::json!({"path": "a"});
        match gated_execute(&gate, &ex, "write_file", &input, "").await {
            Gated::Refused(m) => assert!(m.starts_with("Not allowed")),
            _ => panic!("expected refused"),
        }
        assert_eq!(ex.0.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert!(matches!(
            gated_execute(&gate, &ex, "read_file", &input, "").await,
            Gated::Ran(Ok(_))
        ));
        assert_eq!(ex.0.load(std::sync::atomic::Ordering::SeqCst), 1);
        // A tool the model wasn't offered is unknown: denied.
        assert!(matches!(
            gated_execute(&gate, &ex, "made_up", &input, "").await,
            Gated::Refused(_)
        ));

        common::agent_policy::pause::pause(&*store, "TEAM#a", "a@x.dev", "freeze", None)
            .await
            .unwrap();
        let gate = Gate::new(
            store.clone(),
            PolicyScope {
                team: "TEAM#a".into(),
                ..Default::default()
            }
            .ctx(Agent::Planner),
        );
        let (out, stop) = watch_stops(async {
            matches!(
                gated_execute(&gate, &ex, "read_file", &input, "").await,
                Gated::Stop(_)
            )
        })
        .await;
        assert!(out);
        assert!(stop.is_some());
        assert_eq!(ex.0.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    fn tool(name: &str) -> ToolDefinition {
        ToolDefinition {
            name: name.into(),
            description: String::new(),
            input_schema: serde_json::json!({ "type": "object" }),
        }
    }

    /// The model is never given a tool the policy would refuse whatever the
    /// call: unknown, a team tool with no runnable version, one a rule
    /// denies. An approved team tool and the ordinary reads are offered, and
    /// a call to a withheld tool is still refused (and logged) if the model
    /// names it anyway.
    #[tokio::test]
    async fn tools_denied_up_front_are_not_offered() {
        use common::agent_policy::model::{Decision, Rule, RuleSource, Scope, TeamPolicy};
        use common::agent_policy::registry::{register, Family, Registration};
        use common::agent_policy::store::MemStore;
        let team = "TEAM#offer";
        let store = Arc::new(MemStore::new());
        let mut p = TeamPolicy::starting();
        p.version = 1;
        p.rules.push(Rule {
            id: "planner-no-writes".into(),
            scope: Scope::Agent,
            repo: None,
            agent: Some(Agent::Planner),
            kind: None,
            server: None,
            tool: Some("write_file".into()),
            risk: None,
            command: None,
            decision: Decision::Deny,
            locked: false,
            note: String::new(),
            source: RuleSource::Manual,
            created_by: String::new(),
            created_at: String::new(),
        });
        store.save(team, &p, 0).await.unwrap();
        let reg = |name: &str, standing| Registration {
            tool: format!("tool_{name}"),
            family: Family::TeamTool,
            label: common::live::tools::label(name),
            standing,
        };
        register(
            team,
            [
                reg("find_order", Ok(common::agent_policy::Risk::Read)),
                reg(
                    "order_history",
                    Err(
                        "tool_order_history changed since it was approved, so it doesn't run. \
                         Approve the new version in Settings, Tools."
                            .into(),
                    ),
                ),
            ],
        );
        let tools: Vec<ToolDefinition> = [
            "read_file",
            "write_file",
            "tool_find_order",
            "tool_order_history",
            "made_up",
        ]
        .into_iter()
        .map(tool)
        .collect();
        let ctx = PolicyScope {
            team: team.into(),
            run_id: "r1".into(),
            ..Default::default()
        }
        .ctx(Agent::Planner);
        let mut gate = Gate::new(store.clone(), ctx);
        let offered = offerable(&mut gate, &tools).await;
        let names: Vec<&str> = offered.iter().map(|t| t.name.as_str()).collect();
        assert_eq!(names, ["read_file", "tool_find_order"]);
        assert!(store.events_for(team).is_empty(), "no call, no log line");

        let ex = Counting(Default::default());
        let input = serde_json::json!({});
        assert!(matches!(
            gated_execute(&gate, &ex, "tool_find_order", &input, "").await,
            Gated::Ran(Ok(_))
        ));
        match gated_execute(&gate, &ex, "tool_order_history", &input, "").await {
            Gated::Refused(m) => assert!(m.contains("changed since it was approved")),
            _ => panic!("expected refused"),
        }
        assert!(matches!(
            gated_execute(&gate, &ex, "write_file", &input, "").await,
            Gated::Refused(_)
        ));
        assert_eq!(ex.0.load(std::sync::atomic::Ordering::SeqCst), 1);
        // The attempted calls that were refused are on the log.
        assert_eq!(store.events_for(team).len(), 2);
    }

    fn collect(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        for e in std::fs::read_dir(dir).unwrap().flatten() {
            let p = e.path();
            if p.is_dir() {
                collect(&p, out);
            } else if p.extension().is_some_and(|x| x == "rs") {
                out.push(p);
            }
        }
    }
}

#[cfg(test)]
mod channel_tests {
    use super::*;

    #[test]
    fn approvals_never_read_the_alert_channels() {
        assert_ne!(APPROVAL_CHANNELS_SK, common::alert_notify::TEAM_SETTINGS_SK);
        let src = include_str!("policy.rs");
        let notifier = src.split("impl ChannelNotifier").nth(1).unwrap();
        let notifier = notifier.split("mod channel_tests").next().unwrap();
        assert!(!notifier.contains(concat!("alert_notify::", "TEAM_SETTINGS_SK")));
    }
}
