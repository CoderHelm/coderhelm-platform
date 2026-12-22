//! Model provider: the Anthropic API with the team's own key, or, when the
//! deployment uses Amazon Bedrock (`common::model_provider`), Bedrock with
//! the deployment's own AWS role and no key.

use tracing::info;

use crate::models::TokenUsage;

use super::anthropic::{self, AnthropicClient};
use super::llm::{ConverseOptions, ToolDefinition, ToolExecutor};

/// Team's Anthropic model provider settings.
#[derive(Debug, Clone)]
pub struct ModelProvider {
    pub api_key: String,
    pub primary_model: String,
    pub heavy_model: String,
    /// The team chose its heavy model in Settings. Then every heavy route
    /// runs on it; otherwise the routes measured to hold their quality on a
    /// lighter model (`MEASURED_LIGHT_MODEL`) run there.
    pub heavy_model_chosen: bool,
    /// Which model writes the team's pull request reviews (Settings, Model
    /// Provider, `review_model_route`). The strongest model unless the team
    /// switched to the measured route.
    pub review_route: ReviewRoute,
    /// The model the allocator's strategy picked for review writing, within
    /// what the team allows (`common::rewards::models`). Set once the
    /// review's strategy is picked; never outside the allowed set.
    pub review_override: Option<String>,
    /// The team's planning model (Settings, AI models, Planning): every pass
    /// that writes or revises a plan runs on it (`common::plan_model`).
    pub plan_model: String,
    /// For each role that follows the recommended model: that model and the
    /// one before it, run when a call on the new one is refused (the key or
    /// the Bedrock account can't use it yet).
    pub model_fallbacks: Vec<(String, String)>,
    /// Counts this team's model calls (set by `load_for_team`). Required:
    /// there is no provider, so no client, whose calls go uncounted.
    pub meter: common::usage::UsageMeter,
    /// The team, run, repository and person every loop on this provider is
    /// gated for (set by `load_for_team` and [`ModelProvider::for_run`]).
    pub scope: super::policy::PolicyScope,
}

/// The team has no model key (and the install isn't on Bedrock): a setting
/// a person hasn't made yet, never a fault. Work nobody asked for this
/// minute (an agent file sweep, onboarding a repository) skips with this
/// as its state instead of logging an error; work a person started says it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoModelKey {
    /// No model provider saved for the team.
    NotSetUp,
    /// A provider saved without a key.
    KeyEmpty,
}

impl NoModelKey {
    /// What a person reads where the work would have shown.
    pub const STATE: &'static str =
        "Waiting for a model key: add one in Settings, Model provider, and CoderHelm reads this repository.";

    /// The missing key, when this error (or one it wraps) is one.
    pub fn of(e: &(dyn std::error::Error + 'static)) -> Option<Self> {
        let mut cur = Some(e);
        while let Some(err) = cur {
            if let Some(k) = err.downcast_ref::<NoModelKey>() {
                return Some(*k);
            }
            cur = err.source();
        }
        None
    }
}

impl std::fmt::Display for NoModelKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NotSetUp => "No model provider configured. Please set up your Anthropic API key in Settings under Model Provider.",
            Self::KeyEmpty => "Anthropic API key is not configured. Please add your API key in Settings under Model Provider.",
        })
    }
}

impl std::error::Error for NoModelKey {}

impl ModelProvider {
    /// Load team's Anthropic API key and model settings from DynamoDB.
    /// Returns an error if no API key is configured — teams must set up their key first.
    pub async fn load_for_team(
        dynamo: &aws_sdk_dynamodb::Client,
        settings_table: &str,
        team_id: &str,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        // The install's provider as it is now (Settings, System, Models).
        common::model_provider::refresh(dynamo, settings_table).await;
        let result = dynamo
            .get_item()
            .table_name(settings_table)
            .key(
                "pk",
                aws_sdk_dynamodb::types::AttributeValue::S(team_id.to_string()),
            )
            .key(
                "sk",
                aws_sdk_dynamodb::types::AttributeValue::S("SETTINGS#MODEL_PROVIDER".to_string()),
            )
            .send()
            .await
            .map_err(|e| format!("Failed to load model provider settings: {e}"))?;

        let bedrock = common::model_provider::is_bedrock();
        let empty = std::collections::HashMap::new();
        let item = match result.item() {
            Some(item) => item,
            // On Bedrock a team needs no settings: the defaults apply.
            None if bedrock => &empty,
            None => return Err(Box::new(NoModelKey::NotSetUp)),
        };

        // The sealed copy on hosted (sealing a plain key in place the first
        // time); the plain field elsewhere.
        let api_key = common::model_key_seal::read_item(dynamo, settings_table, team_id, item)
            .await
            .unwrap_or_default();

        if api_key.is_empty() && !bedrock {
            return Err(Box::new(NoModelKey::KeyEmpty));
        }

        // Each role: the model a person picked (a retired id as its
        // replacement), else the recommended model, or the one before it
        // when the key refused it (`common::team_models`).
        use common::team_models as tm;
        let roles: Vec<(&str, tm::Role)> = tm::ROLES
            .iter()
            .map(|r| (*r, tm::resolve(Some(item), r)))
            .collect();
        let role = |r: &str| {
            roles
                .iter()
                .find(|(k, _)| *k == r)
                .map(|(_, v)| v.clone())
                .unwrap()
        };
        let primary_model = role(tm::PRIMARY).model;
        let heavy = role(tm::HEAVY);
        let heavy_model_chosen = !heavy.follows_default();
        let heavy_model = heavy.model;
        let plan_model = role(tm::PLAN).model;
        // A role that follows the default runs on the previous one when a
        // call on the new one is refused.
        let model_fallbacks: Vec<(String, String)> = roles
            .iter()
            .filter_map(|(r, v)| v.fallback(r).map(|f| (v.model.clone(), f.to_string())))
            .collect();
        let review_route = ReviewRoute::parse(
            item.get("review_model_route")
                .and_then(|v| v.as_s().ok())
                .map(String::as_str),
        );

        info!(team_id, "Loaded Anthropic provider");
        let analytics_table = std::env::var("ANALYTICS_TABLE_NAME").unwrap_or_default();
        if analytics_table.is_empty() {
            tracing::warn!(
                team_id,
                "ANALYTICS_TABLE_NAME unset: model usage won't be counted"
            );
        }
        Ok(Self {
            api_key,
            primary_model,
            heavy_model,
            heavy_model_chosen,
            review_route,
            review_override: None,
            plan_model,
            model_fallbacks,
            meter: common::usage::UsageMeter::dynamo(dynamo.clone(), &analytics_table, team_id),
            scope: super::policy::PolicyScope {
                team: team_id.to_string(),
                ..Default::default()
            },
        })
    }

    /// The run this provider works for: its id, repository (`owner/name`),
    /// the person who asked (when one did) and what the run is about. Every
    /// loop's decisions and approval cards are tied to it.
    pub fn for_run(mut self, run_id: &str, repo: &str, person: &str, task: &str) -> Self {
        self.scope.run_id = run_id.to_string();
        self.scope.repo = repo.to_string();
        self.scope.person = person.to_string();
        self.scope.task = task.to_string();
        self
    }

    /// The same provider, for a run a person's machine plans (or doesn't).
    pub fn planned_on_machine(mut self, yes: bool) -> Self {
        self.scope.on_machine = yes;
        self
    }

    /// Whether the person's own machine thinks for this run. A step that
    /// would ask a model only to prepare or check the plan asks this first,
    /// and uses its rule instead: the machine reads the code itself.
    pub fn on_machine(&self) -> bool {
        self.scope.on_machine
    }

    /// Work that isn't a run (a pull request review), by a stable name.
    pub fn in_thread(mut self, thread: &str) -> Self {
        self.scope.thread = thread.to_string();
        self
    }

    /// The agent a whole run belongs to (a fix started by an alert or a log
    /// finding), so switching that agent off stops its runs.
    pub fn with_origin(mut self, agent: Option<common::agent_policy::Agent>) -> Self {
        self.scope.origin = agent;
        self
    }

    /// Get the model ID for "light" tasks (analysis, feedback, etc.)
    pub fn primary_model_id(&self) -> &str {
        &self.primary_model
    }

    /// Get the model ID for "heavy" tasks (implementation)
    pub fn heavy_model_id(&self) -> &str {
        &self.heavy_model
    }

    /// The reviewer's reading and writing of a review (`generate_review`).
    /// It decides what the findings are and so what a review holds the merge
    /// on: a judgment step, on [`Self::judgment_model_id`], unless the team
    /// chose the measured route. The critic that decides which findings are
    /// kept, and so what blocks, stays on the judgment model either way.
    pub fn review_model_id(&self) -> &str {
        // A strategy never picks the review's model
        // (`rewards::models::MODEL_STRATEGIES_OFF`).
        if let Some(m) = self
            .review_override
            .as_deref()
            .filter(|_| !common::rewards::models::MODEL_STRATEGIES_OFF)
            .filter(|m| self.allows(m, true))
        {
            return m;
        }
        match self.review_route {
            ReviewRoute::Strongest => self.judgment_model_id(),
            ReviewRoute::MeasuredLight => MEASURED_LIGHT_MODEL,
        }
    }

    /// Every judgment step: the stop judge, planner decisions, the reviewer's
    /// verdicts and its severity check, done checks and question screening.
    /// The strongest configured model, always (run at
    /// `common::stop_judge::JUDGMENT_EFFORT`). Extraction, formatting and
    /// edits stay on the cheaper models. The replay suite
    /// (`passes::replay`) gates any change here.
    pub fn judgment_model_id(&self) -> &str {
        self.heavy_model_id()
    }

    /// The planning model: the team's own choice, else the best model
    /// (`common::plan_model`). Never chosen by the earned budget.
    pub fn plan_model_id(&self) -> &str {
        &self.plan_model
    }

    /// The models a plan tries in order when the key refuses one: the
    /// planning model first, never a model the team can't pick.
    pub fn plan_ladder(&self) -> Vec<String> {
        common::plan_model::ladder(&self.plan_model, &self.heavy_model)
    }

    /// What the team's settings say, for the allocator's model choice.
    pub fn team_models(&self) -> common::rewards::models::TeamModels {
        common::rewards::models::TeamModels {
            primary: self.primary_model.clone(),
            heavy: self.heavy_model.clone(),
            heavy_chosen: self.heavy_model_chosen,
            review_strongest: self.review_route == ReviewRoute::Strongest,
        }
    }

    /// Whether the team allows `model` for the review step (`review`) or the
    /// implement step: the one place a strategy's model is checked again
    /// before it runs.
    pub fn allows(&self, model: &str, review: bool) -> bool {
        use common::rewards::{event, models};
        let agent = if review {
            event::AGENT_REVIEWER
        } else {
            event::AGENT_CODER
        };
        models::guard(model, &models::allowed_models(agent, &self.team_models()))
    }

    /// The coder's model when the allocator's strategy chose one: only a
    /// model the team allows runs; anything else falls back to the route.
    pub fn implement_model_for<'a>(&'a self, chosen: Option<&'a str>, complexity: &str) -> &'a str {
        // Never a strategy's model, not even one a run recorded before model
        // strategies were turned off (`rewards::models::MODEL_STRATEGIES_OFF`).
        let chosen = chosen.filter(|_| !common::rewards::models::MODEL_STRATEGIES_OFF);
        match chosen.filter(|m| self.allows(m, false)) {
            Some(m) => m,
            None => self.implement_model_id(complexity),
        }
    }

    /// The coder's model for a ticket of this complexity: simple tickets on
    /// the primary model, medium on the measured route, complex on heavy.
    pub fn implement_model_id(&self, complexity: &str) -> &str {
        match complexity {
            "simple" => self.primary_model_id(),
            "medium" => self.heavy_route(Route::MediumImplement),
            _ => self.heavy_model_id(),
        }
    }

    /// A heavy route's model: the team's own heavy model when it chose one,
    /// else the lighter model the route was measured on.
    fn heavy_route(&self, route: Route) -> &str {
        if self.heavy_model_chosen {
            return self.heavy_model_id();
        }
        match route {
            Route::MediumImplement => MEASURED_LIGHT_MODEL,
        }
    }

    /// Get the Anthropic API key.
    pub fn api_key(&self) -> &str {
        &self.api_key
    }

    /// A client whose every response is counted for this team, on the
    /// install's provider as it is now. A run that started on Bedrock with
    /// no team key loaded keeps Bedrock after a switch to Anthropic keys, so
    /// a switch never breaks a run under way.
    pub fn client(&self) -> AnthropicClient {
        let meter = self.meter.clone();
        let bedrock = common::model_provider::any_bedrock_client();
        match pick_client(
            common::model_provider::is_bedrock(),
            bedrock.is_some(),
            !self.api_key.is_empty(),
        ) {
            ClientKind::Bedrock => match bedrock {
                Some(b) => AnthropicClient::bedrock(b.clone(), meter),
                None => AnthropicClient::new(self.api_key.clone(), meter),
            },
            ClientKind::Anthropic => AnthropicClient::new(self.api_key.clone(), meter),
        }
        .with_model_fallbacks(self.model_fallbacks.clone())
    }
}

/// The lighter model the route below runs on. The route was measured on
/// Sonnet 5.5 (`passes/model_route_eval.rs`): medium tickets passed 20/20 on
/// it and on Opus 5.5. It now runs on Sonnet 5.6, the Sonnet that replaced
/// it at the same price; `route_implement_live` is the measurement to repeat
/// on it. Review writing ran here too until it was counted a judgment step
/// (it decides what a review holds the merge on); it is back on the
/// strongest model.
pub const MEASURED_LIGHT_MODEL: &str = "claude-sonnet-5-6";

/// Which model writes a team's reviews. `MeasuredLight` (the default, and
/// what any value but `strongest` reads as) writes them on
/// [`MEASURED_LIGHT_MODEL`] with the critic on the judgment model, the
/// configuration the synthetic measurement (`passes/model_route_eval.rs`,
/// `route_review_live`) scored at the same recall at about half the cost.
/// `Strongest` keeps them on the judgment model for a team that sets it.
/// `route_review_real_live` replays a team's own past reviews to check it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReviewRoute {
    Strongest,
    #[default]
    MeasuredLight,
}

impl ReviewRoute {
    pub fn parse(v: Option<&str>) -> Self {
        match v.map(str::trim) {
            Some("strongest") => ReviewRoute::Strongest,
            _ => ReviewRoute::MeasuredLight,
        }
    }
}

/// A heavy route that may run on [`MEASURED_LIGHT_MODEL`]: writing code for
/// a medium ticket (an edit, not a judgment).
#[derive(Debug, Clone, Copy)]
enum Route {
    MediumImplement,
}

#[derive(Debug, PartialEq, Eq)]
enum ClientKind {
    Bedrock,
    Anthropic,
}

/// Which client a call gets: the provider in force, except that a run with
/// no team key stays on Bedrock (it started there before a switch).
fn pick_client(bedrock_now: bool, have_bedrock: bool, have_key: bool) -> ClientKind {
    if have_bedrock && (bedrock_now || !have_key) {
        ClientKind::Bedrock
    } else {
        ClientKind::Anthropic
    }
}

/// Converse with tool use loop via Anthropic Messages API.
#[allow(clippy::too_many_arguments)]
pub async fn converse(
    state: &crate::WorkerState,
    provider: &ModelProvider,
    agent: common::agent_policy::Agent,
    model_id: &str,
    system_prompt: &str,
    messages: &mut Vec<(String, Vec<serde_json::Value>)>,
    tools: &[ToolDefinition],
    tool_executor: &dyn ToolExecutor,
    usage: &mut TokenUsage,
    opts: ConverseOptions,
    observer: Option<&dyn super::llm::LoopObserver>,
    conversation_log: Option<&mut Vec<serde_json::Value>>,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    converse_as(
        state,
        provider,
        agent,
        model_id,
        system_prompt,
        messages,
        tools,
        tool_executor,
        usage,
        opts,
        observer,
        conversation_log,
        super::llm::AnswerForm::Auto,
    )
    .await
    .map(|a| a.text)
}

/// [`converse`] for a loop whose answer is a written document (the
/// planner's plan): a turn cut at the output limit continues the document
/// where it stopped, and the answer is the cut text and its continuation
/// together (see `llm::AnswerForm::Document`).
#[allow(clippy::too_many_arguments)]
pub async fn converse_document(
    state: &crate::WorkerState,
    provider: &ModelProvider,
    agent: common::agent_policy::Agent,
    model_id: &str,
    system_prompt: &str,
    messages: &mut Vec<(String, Vec<serde_json::Value>)>,
    tools: &[ToolDefinition],
    tool_executor: &dyn ToolExecutor,
    usage: &mut TokenUsage,
    opts: ConverseOptions,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    converse_as(
        state,
        provider,
        agent,
        model_id,
        system_prompt,
        messages,
        tools,
        tool_executor,
        usage,
        opts,
        None,
        None,
        super::llm::AnswerForm::Document,
    )
    .await
    .map(|a| a.text)
}

/// One question whose answer is used whole or not at all (the lines that
/// replace one merge hunk): no tools, one request, and the answer comes
/// back with why the model stopped writing it. A reply cut at the output
/// limit is never taken again or continued here (see
/// `llm::AnswerForm::Whole`): the caller reads `stop` and refuses it. The
/// answer is the model's text as it wrote it, never edited.
#[allow(clippy::too_many_arguments)]
pub async fn converse_whole(
    state: &crate::WorkerState,
    provider: &ModelProvider,
    agent: common::agent_policy::Agent,
    model_id: &str,
    system_prompt: &str,
    question: &str,
    usage: &mut TokenUsage,
    opts: ConverseOptions,
) -> Result<anthropic::Answer, Box<dyn std::error::Error + Send + Sync>> {
    let mut messages = vec![(
        "user".to_string(),
        vec![serde_json::json!({"type": "text", "text": question})],
    )];
    converse_as(
        state,
        provider,
        agent,
        model_id,
        system_prompt,
        &mut messages,
        &[],
        &NoTools,
        usage,
        ConverseOptions {
            max_turns: 1,
            ..opts
        },
        None,
        None,
        super::llm::AnswerForm::Whole,
    )
    .await
}

/// The executor of a loop that is offered no tool.
struct NoTools;

#[async_trait::async_trait]
impl ToolExecutor for NoTools {
    async fn execute(
        &self,
        name: &str,
        _input: &serde_json::Value,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        Err(format!("no tool is offered here ({name})").into())
    }
}

/// The turns a loop gets to look before it answers again, when its answer
/// claimed it couldn't see something.
const LOOK_FIRST_TURNS: usize = 12;

fn copy(tools: &[ToolDefinition]) -> Vec<ToolDefinition> {
    tools
        .iter()
        .map(|t| ToolDefinition {
            name: t.name.clone(),
            description: t.description.clone(),
            input_schema: t.input_schema.clone(),
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
async fn converse_as(
    state: &crate::WorkerState,
    provider: &ModelProvider,
    agent: common::agent_policy::Agent,
    model_id: &str,
    system_prompt: &str,
    messages: &mut Vec<(String, Vec<serde_json::Value>)>,
    tools: &[ToolDefinition],
    tool_executor: &dyn ToolExecutor,
    usage: &mut TokenUsage,
    opts: ConverseOptions,
    observer: Option<&dyn super::llm::LoopObserver>,
    conversation_log: Option<&mut Vec<serde_json::Value>>,
    form: super::llm::AnswerForm,
) -> Result<anthropic::Answer, Box<dyn std::error::Error + Send + Sync>> {
    // A switch in Settings, System, Models reaches the next loop.
    common::model_provider::refresh(&state.dynamo, &state.config.settings_table_name).await;
    let client = provider.client();
    // Every call this loop makes is asked of the policy gate first, and a
    // tool the policy would refuse whatever the call is never offered.
    let mut gate = super::policy::gate(state, provider.scope.ctx(agent), opts.deadline);
    // Every loop offered tools reads every repository of the team's
    // installation too, and is told so (`reach`): no agent answers from
    // one repository what another one holds.
    let reaches = !tools.is_empty() && !provider.scope.team.is_empty();
    let tools = if reaches {
        super::reach::offer(tools)
    } else {
        copy(tools)
    };
    let tools = super::policy::offerable(&mut gate, &tools).await;
    let access = if reaches {
        super::reach::access(state, &provider.scope.team).await
    } else {
        Err(String::new())
    };
    let host = access.as_ref().ok().map(super::reach::Access::host);
    let reader = host.as_ref().map(|h| {
        common::repo_read::CodeReader::new(
            h,
            access.as_ref().map(|a| a.repos.clone()).unwrap_or_default(),
        )
    });
    let missing = access.as_ref().err().cloned().unwrap_or_default();
    // A reply posted in a public repository keeps apart what it read in
    // a private one (`common::repo_reach::leak`).
    // The installation's contract index (`common::contracts`): every loop
    // can ask which repositories use what it is changing or explaining.
    let index = if reaches {
        common::contracts::team_index(
            &state.dynamo,
            &state.config.settings_table_name,
            &provider.scope.team,
        )
        .await
    } else {
        None
    };
    let exec = super::reach::Exec::new(tool_executor, reader.as_ref(), &missing)
        // Visibility fails closed: with no listing, every source is
        // private and every target public (`reach::Visibility`).
        .posting_to(
            &provider.scope.repo,
            &super::reach::Visibility::of(&access),
            match &access {
                Ok(a) => a.installation,
                Err(_) if reaches => {
                    super::reach::installation_of(state, &provider.scope.team).await
                }
                Err(_) => 0,
            },
        )
        .with_index(index, &provider.scope.repo)
        .for_run(&provider.scope.run_id);
    let mut system = if reaches {
        super::reach::prompt(system_prompt)
    } else {
        system_prompt.to_string()
    };
    // A loop that can wait on the repository's checks caches its
    // conversation for an hour where they are known to outlast the
    // five-minute cache (`loop_gaps`).
    let waits = super::loop_gaps::can_wait(&tools)
        && common::is_always_thinking_model(model_id)
        && !provider.scope.team.is_empty()
        && !provider.scope.repo.is_empty();
    if waits && super::loop_gaps::an_hour(state, &provider.scope, messages.len() <= 1).await {
        system.push_str(anthropic::CONVERSATION_FOR_AN_HOUR);
    }
    // A loop on a run whose caller keeps no log of its own is logged here,
    // under the pass the run is in, one file per call (`run_log`).
    let scope = &provider.scope;
    let mut own: Vec<serde_json::Value> = Vec::new();
    let own_log = conversation_log.is_none() && !scope.run_id.is_empty() && !scope.team.is_empty();
    let mut log = match conversation_log {
        Some(l) => Some(l),
        None if own_log => Some(&mut own),
        None => None,
    };
    let logged_before = log.as_deref().map_or(0, |l| l.len());
    let mut out = anthropic::converse_tool_loop(
        &client,
        model_id,
        &system,
        messages,
        &tools,
        &exec,
        &gate,
        usage,
        opts.max_turns,
        opts.max_tokens,
        opts.deadline,
        opts.effort,
        observer,
        log.as_deref_mut(),
        form,
    )
    .await;
    if let Some(l) = log.as_deref().filter(|_| waits) {
        let gaps = super::loop_gaps::of_log(&l[logged_before..]);
        super::loop_gaps::save(state, &provider.scope.team, &provider.scope.repo, gaps).await;
    }
    // An answer saying CoderHelm can't see or confirm something, with no
    // refusal from this loop's tools to show for it, is sent back once to
    // look first; what still says so is taken out of its prose before
    // anyone reads it (`common::repo_reach`). Structured output and code
    // are never read or edited, and a retry that fails or runs out of time
    // never replaces the answer the loop gave. An answer used whole (the
    // lines of a merge hunk) is file content, never prose about what
    // CoderHelm can see: it is not read for claims and never edited.
    let prose = form != super::llm::AnswerForm::Whole;
    if let (true, Ok(first)) = (prose, &out) {
        if let Err(sentence) = common::repo_reach::allowed(&first.text, &exec.refusals()) {
            tracing::warn!(sentence = %sentence, "An answer claimed it couldn't see something it never tried to read; asking it to look first");
            let first = first.clone();
            let mut retry = None;
            let mut retried = None;
            if reaches && form == super::llm::AnswerForm::Auto {
                let before = messages.len();
                messages.push((
                    "user".to_string(),
                    vec![serde_json::json!({"type": "text", "text": common::repo_reach::look_first(&sentence)})],
                ));
                let again = anthropic::converse_tool_loop(
                    &client,
                    model_id,
                    &system,
                    messages,
                    &tools,
                    &exec,
                    &gate,
                    usage,
                    LOOK_FIRST_TURNS,
                    opts.max_tokens,
                    opts.deadline,
                    opts.effort,
                    observer,
                    log.as_deref_mut(),
                    form,
                )
                .await
                .map_err(|e| e.to_string());
                if let Ok(a) = &again {
                    retried = Some(a.clone());
                }
                let again = again.map(|a| a.text);
                if !super::reach::usable_retry(&again) {
                    // The history goes back to the answer that is kept.
                    messages.truncate(before);
                }
                retry = Some(again);
            }
            let text = super::reach::kept_answer(&first.text, retry, &exec.refusals());
            out = Ok(anthropic::Answer {
                stop: stop_of_kept(&text, &first, retried.as_ref()),
                text,
            });
        }
    }
    // A reply posted in a public repository never carries what came from a
    // private one: no line or code of it, no private name or path. It is
    // asked once for its conclusion in plain words; what still carries it
    // is taken out. Reading stays allowed, so the answer stays right.
    if let (true, Ok(first)) = (prose, &out) {
        if let Some(why) = common::repo_reach::leak(&first.text, &exec.private_reads()) {
            tracing::warn!(why = %why, "A public reply carried private content; asking for the conclusion only");
            let first = first.clone();
            let before = messages.len();
            messages.push((
                "user".to_string(),
                vec![serde_json::json!({"type": "text", "text": common::repo_reach::conclusion_only(&why)})],
            ));
            let again = anthropic::converse_tool_loop(
                &client,
                model_id,
                &system,
                messages,
                &tools,
                &exec,
                &gate,
                usage,
                LOOK_FIRST_TURNS,
                opts.max_tokens,
                opts.deadline,
                opts.effort,
                observer,
                log,
                form,
            )
            .await
            .map_err(|e| e.to_string());
            let retried = again.as_ref().ok().cloned();
            let again = again.map(|a| a.text);
            let reads = exec.private_reads();
            let answer = super::reach::public_answer(
                &first.text,
                Some(again.clone()),
                &reads,
                &exec.refusals(),
            );
            if again.as_deref().ok() != Some(answer.as_str()) {
                messages.truncate(before);
            }
            out = Ok(anthropic::Answer {
                stop: stop_of_kept(&answer, &first, retried.as_ref()),
                text: answer,
            });
        }
    }
    if own_log {
        let step = scope.agent(agent).key();
        let pass = super::run_log::current_pass(&scope.run_id).unwrap_or_else(|| step.to_string());
        super::run_log::write(state, &scope.team, &scope.run_id, &pass, Some(step), &own).await;
    }
    // What this loop read in private repositories is in the store before
    // the step goes on, so a write in a later invocation is held to it.
    common::repo_reach::flush().await;
    out
}

/// Why the model stopped writing the answer that is kept: the second
/// loop's reason when its answer is the one kept, else the first's.
fn stop_of_kept(
    kept: &str,
    first: &anthropic::Answer,
    retried: Option<&anthropic::Answer>,
) -> anthropic::StopReason {
    match retried {
        Some(again) if again.text == kept => again.stop,
        _ => first.stop,
    }
}

/// Simple one-shot converse (no tools) via Anthropic Messages API.
pub async fn converse_simple(
    state: &crate::WorkerState,
    provider: &ModelProvider,
    model_id: &str,
    system_prompt: &str,
    user_message: &str,
    usage: &mut TokenUsage,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    common::model_provider::refresh(&state.dynamo, &state.config.settings_table_name).await;
    let client = provider.client();
    anthropic::converse_simple(&client, model_id, system_prompt, user_message, usage).await
}

#[cfg(test)]
mod client_tests {
    use super::*;

    /// A missing key reads as itself through the boxed errors passes return,
    /// so background work skips it as a state; any other failure doesn't.
    #[test]
    fn a_missing_model_key_is_known_through_the_box() {
        let e: Box<dyn std::error::Error + Send + Sync> = Box::new(NoModelKey::NotSetUp);
        assert_eq!(NoModelKey::of(&*e), Some(NoModelKey::NotSetUp));
        assert!(e.to_string().contains("No model provider configured"));
        let other: Box<dyn std::error::Error + Send + Sync> =
            "Failed to load model provider settings: throttled".into();
        assert_eq!(NoModelKey::of(&*other), None);
    }

    #[test]
    fn a_switch_never_strands_a_run() {
        // Bedrock now: Bedrock.
        assert_eq!(pick_client(true, true, false), ClientKind::Bedrock);
        assert_eq!(pick_client(true, true, true), ClientKind::Bedrock);
        // Switched to Anthropic keys: the team's key when it has one...
        assert_eq!(pick_client(false, true, true), ClientKind::Anthropic);
        // ...and a run that started on Bedrock without a key finishes there.
        assert_eq!(pick_client(false, true, false), ClientKind::Bedrock);
        // No Bedrock client at all: the Anthropic API.
        assert_eq!(pick_client(false, false, true), ClientKind::Anthropic);
    }
    fn provider(heavy: &str, chosen: bool) -> ModelProvider {
        ModelProvider {
            model_fallbacks: Vec::new(),
            api_key: String::new(),
            primary_model: "claude-haiku-4-5".into(),
            heavy_model: heavy.into(),
            heavy_model_chosen: chosen,
            review_route: ReviewRoute::Strongest,
            review_override: None,
            plan_model: common::plan_model::BEST.into(),
            meter: common::usage::UsageMeter::memory("t").0,
            scope: Default::default(),
        }
    }

    #[test]
    fn a_ticket_triaged_small_still_plans_on_the_planning_model() {
        // A small ticket codes on the primary model; its plan doesn't move.
        let p = provider("claude-opus-5-6", false);
        assert_eq!(p.implement_model_id("simple"), "claude-haiku-4-5");
        assert_eq!(p.plan_model_id(), "claude-opus-5-6");
        // Nor does a model an earned-budget strategy recorded: the code
        // runs on the team's own route, the plan on the planning model.
        assert_eq!(
            p.implement_model_for(Some("claude-sonnet-5-6"), "complex"),
            "claude-opus-5-6"
        );
        assert_eq!(p.plan_model_id(), "claude-opus-5-6");
        // The team's own planning model, with the next best behind it.
        let fable = ModelProvider {
            plan_model: "claude-fable-5-1".into(),
            ..provider("claude-opus-5-6", false)
        };
        assert_eq!(fable.plan_model_id(), "claude-fable-5-1");
        assert_eq!(
            fable.plan_ladder(),
            vec!["claude-fable-5-1", "claude-opus-5-6", "claude-sonnet-5-6"]
        );
    }

    #[test]
    fn measured_routes_run_light_unless_the_team_chose_its_heavy_model() {
        let default = provider("claude-opus-5-6", false);
        // Judgment steps are on the strongest configured model always.
        assert_eq!(default.review_model_id(), "claude-opus-5-6");
        assert_eq!(default.judgment_model_id(), "claude-opus-5-6");
        assert_eq!(default.implement_model_id("medium"), MEASURED_LIGHT_MODEL);
        // Unmeasured routes keep their models: the critic and complex
        // tickets on heavy, simple tickets on primary.
        assert_eq!(default.heavy_model_id(), "claude-opus-5-6");
        assert_eq!(default.implement_model_id("complex"), "claude-opus-5-6");
        assert_eq!(default.implement_model_id("simple"), "claude-haiku-4-5");

        // A team that set its heavy model keeps it everywhere.
        let chosen = provider("claude-opus-4-8", true);
        assert_eq!(chosen.review_model_id(), "claude-opus-4-8");
        assert_eq!(chosen.implement_model_id("medium"), "claude-opus-4-8");
        assert_eq!(chosen.implement_model_id("complex"), "claude-opus-4-8");
        assert_eq!(chosen.implement_model_id("simple"), "claude-haiku-4-5");
        // The measured model is one this release calls.
        assert!(common::model_ids::is_selectable(MEASURED_LIGHT_MODEL));
    }

    #[test]
    fn reviews_use_the_measured_model_unless_the_team_keeps_the_strongest() {
        // Nothing saved, or anything but the strongest route's name: measured.
        for saved in [
            None,
            Some(""),
            Some("measured_light"),
            Some("sonnet"),
            Some("Strongest"),
        ] {
            assert_eq!(
                ReviewRoute::parse(saved),
                ReviewRoute::MeasuredLight,
                "{saved:?}"
            );
        }
        assert_eq!(
            ReviewRoute::parse(Some("strongest")),
            ReviewRoute::Strongest
        );
        let mut p = provider("claude-opus-5-6", false);
        assert_eq!(p.review_model_id(), "claude-opus-5-6");
        p.review_route = ReviewRoute::MeasuredLight;
        // The review is written on the measured model; every judgment step,
        // the critic's included (it runs on the heavy model), stays.
        assert_eq!(p.review_model_id(), MEASURED_LIGHT_MODEL);
        assert_eq!(p.judgment_model_id(), "claude-opus-5-6");
        assert_eq!(p.heavy_model_id(), "claude-opus-5-6");
        let src = include_str!("../passes/review_agent.rs");
        assert!(src.contains("provider::converse_simple(\n        state,\n        provider,\n        provider.heavy_model_id(),"));
    }
}
