//! Anthropic Messages API client for Claude calls.
//! Teams call the Anthropic API with their own key. The same Messages
//! requests can also go through Amazon Bedrock with the caller's AWS
//! credentials (no API key): the nightly reviewer evals use that, so CI holds
//! no long-lived model key.

use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tracing::{info, warn};

use crate::models::TokenUsage;

/// The reply of a tool loop that reached its deadline before the agent
/// finished: what was done so far is on the branch, the rest is not.
pub const TIMED_OUT_REPLY: &str = "(timed out — partial implementation)";

/// The note an agent gets when its deadline is two minutes away. Every
/// write it made is already a commit on the branch; a file it finished but
/// hasn't written yet is the only work that can still be lost, so it writes
/// that one (complete, never a stub) and stops.
pub const WRAP_UP_NOTE: &str = "[SYSTEM NOTE — DEADLINE] You are almost out of time. Your \
    completed edits are ALREADY committed (each write is its own commit on the branch), so do \
    NOT start anything new. If a file you have FINISHED is not written yet, write it now, \
    complete, in one call. Never write a stub, placeholder, or half-finished file to 'save \
    progress': a partial file breaks the build and is worse than leaving it unwritten (the next \
    step picks the task up). Then output a short summary: the tasks you finished, and the tasks \
    still to do, each with where you got to and what you try next. CoderHelm's next step \
    carries them on from there; they are never left for a person. This is your LAST turn \
    in this step.";

static ANTHROPIC_VERSION: &str = "2023-06-01";

/// How long a connection to the API may take to open.
const CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// How long a reply may be silent before it counts as broken off. The API
/// sends a ping at least every 30 seconds while the model thinks. There is
/// no limit on the whole reply here: it was once five minutes, which cut any
/// longer reply off and paid for it again from the start. What bounds a
/// reply is the step's own deadline (`common::model_stream`).
const SILENCE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(300);

fn http_client(connect: std::time::Duration, silence: std::time::Duration) -> Client {
    Client::builder()
        .connect_timeout(connect)
        .read_timeout(silence)
        .build()
        .unwrap_or_else(|_| Client::new())
}

/// Reusable Anthropic client.
pub struct AnthropicClient {
    http: Client,
    api_key: String,
    /// Set when requests go through Amazon Bedrock instead of the Anthropic
    /// API (the model id is then a Bedrock model or inference profile id).
    bedrock: Option<aws_sdk_bedrockruntime::Client>,
    /// Counts every response into the team's analytics counters. Required:
    /// a client can't be built without saying where its usage goes.
    meter: common::usage::UsageMeter,
    /// Another Messages endpoint (tests: a local fake server).
    url: Option<String>,
    /// For each model a team's role follows by default: the model run in its
    /// place when a call on it is refused (`common::team_models`).
    model_fallbacks: Vec<(String, String)>,
}

impl AnthropicClient {
    pub fn new(api_key: String, meter: common::usage::UsageMeter) -> Self {
        Self {
            http: http_client(CONNECT_TIMEOUT, SILENCE_TIMEOUT),
            #[cfg(test)]
            url: crate::replay_local::model_url(&api_key),
            #[cfg(not(test))]
            url: None,
            api_key,
            bedrock: None,
            meter,
            model_fallbacks: Vec::new(),
        }
    }

    /// Calls on a model a team's role follows by default go to the model
    /// before it when the key or the Bedrock account refuses the new one.
    pub fn with_model_fallbacks(mut self, fallbacks: Vec<(String, String)>) -> Self {
        self.model_fallbacks = fallbacks;
        self
    }

    fn fallback_for(&self, model: &str) -> Option<&str> {
        self.model_fallbacks
            .iter()
            .find(|(m, _)| m == model)
            .map(|(_, f)| f.as_str())
    }

    /// The same client against another Messages endpoint (tests).
    #[cfg(test)]
    fn at(mut self, url: &str) -> Self {
        self.url = Some(url.to_string());
        self
    }

    /// The same Messages requests, sent through Amazon Bedrock with the AWS
    /// credentials of `client` (no API key).
    pub fn bedrock(
        client: aws_sdk_bedrockruntime::Client,
        meter: common::usage::UsageMeter,
    ) -> Self {
        Self {
            bedrock: Some(client),
            ..Self::new(String::new(), meter)
        }
    }
}

// --- Request/Response types ---

#[derive(Serialize, Clone)]
struct MessagesRequest {
    model: String,
    max_tokens: i32,
    system: Vec<SystemBlock>,
    messages: Vec<ApiMessage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tools: Option<Vec<ApiTool>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cache_control: Option<CacheControl>,
    /// Always-thinking models only (see `ModelFamily`): adaptive thinking with
    /// an explicit preserved-thinking binding behavior.
    #[serde(skip_serializing_if = "Option::is_none")]
    thinking: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output_config: Option<Value>,
    /// Server-side context editing — replaces client-side history edits on
    /// always-thinking models, where editing history invalidates thinking.
    #[serde(skip_serializing_if = "Option::is_none")]
    context_management: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    fallbacks: Option<Value>,
    /// `{"type":"none"}` on the one answer-now turn after the step budget is
    /// used: tools stay declared (the history has tool calls) but can't be called.
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_choice: Option<Value>,
    /// Sampling: set through [`apply_sampling`], and sent only where the
    /// model takes it ([`request_body`] drops the rest, whoever set them).
    #[serde(skip_serializing_if = "Option::is_none")]
    temperature: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    top_p: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    top_k: Option<u32>,
}

/// The sampling a call would like. What the model takes of it is the model
/// table's to say (`common::model_caps`), never the caller's.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
struct SamplingWish {
    temperature: Option<f32>,
    top_p: Option<f32>,
    top_k: Option<u32>,
}

/// Temperature 0 for a call that should answer the same way every time.
/// Models that refuse a non-default sampling value (the 5.x models, Fable,
/// Opus 4.7 and 4.8) get none, and their answer is held steady by the checks
/// after it instead.
const DETERMINISTIC: SamplingWish = SamplingWish {
    temperature: Some(0.0),
    top_p: None,
    top_k: None,
};

/// Sets the request's sampling to what it wishes and the model takes.
fn apply_sampling(request: &mut MessagesRequest, wish: SamplingWish) {
    use common::model_caps::Sampling;
    let caps = common::model_caps::caps(&request.model);
    request.temperature = wish
        .temperature
        .filter(|_| caps.accepts(Sampling::Temperature));
    request.top_p = wish.top_p.filter(|_| caps.accepts(Sampling::TopP));
    request.top_k = wish.top_k.filter(|_| caps.accepts(Sampling::TopK));
}

/// The JSON body of a request: what it holds, less any sampling parameter
/// the model doesn't take, with an output limit the model accepts
/// (`common::model_caps`). Both the Anthropic API and
/// the Bedrock path serialize through here, so a field set directly can't
/// reach a model that answers it with a 400.
fn request_body(request: &MessagesRequest) -> Result<Value, serde_json::Error> {
    let mut body = serde_json::to_value(request)?;
    let caps = common::model_caps::caps(&request.model);
    if let Some(o) = body.as_object_mut() {
        o.insert(
            "max_tokens".into(),
            json!(caps.output_limit(request.max_tokens)),
        );
        for s in common::model_caps::Sampling::ALL {
            if !caps.accepts(s) {
                o.remove(s.as_str());
            }
        }
    }
    Ok(body)
}

/// How a model must be called. `AlwaysThinking` models (Opus 5.x, Sonnet 5.x,
/// Fable) think on every request and reject `budget_tokens`, disabled thinking
/// and edited history, so they get adaptive thinking, an explicit effort and
/// server-side context editing. Everything else keeps the legacy request shape.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum ModelFamily {
    Legacy,
    AlwaysThinking,
}

impl ModelFamily {
    fn of(model_id: &str) -> Self {
        if common::is_always_thinking_model(model_id) {
            ModelFamily::AlwaysThinking
        } else {
            ModelFamily::Legacy
        }
    }
}

/// Models that accept the server-side `fallbacks: "default"` refusal fallback.
fn supports_default_fallback(model_id: &str) -> bool {
    matches!(
        model_id,
        "claude-opus-5-6"
            | "claude-sonnet-5-6"
            | "claude-opus-5-5"
            | "claude-opus-5"
            | "claude-fable-5-1"
            | "claude-sonnet-5-5"
    )
}

const BETA_PROMPT_CACHING: &str = "prompt-caching-2024-07-31";
const BETA_THINKING_BINDING: &str = "thinking-binding-controls-2026-08-01";
const BETA_CONTEXT_MANAGEMENT: &str = "context-management-2025-06-27";
const BETA_FALLBACK_DEFAULT: &str = "server-side-fallback-2026-07-01";

/// Tokens a server-side clear must remove before it happens at all. A clear
/// rewrites the cached conversation from the first cleared tool result on, so
/// with no minimum (the API default) every turn past the trigger cleared one
/// old result near the START of the history and re-wrote nearly the whole
/// context to the cache (1.25x input) instead of reading it (0.05x-0.1x).
///
/// Clears are rare and large: each one re-writes everything after the first
/// cleared result (16% of all cache writes in measured implement loops came
/// from clears at 120k), while a cleared token saves only a cache read (0.05x
/// of input) on each later turn. A clear of 100k pays for itself within a few
/// turns; one of 50k at 120k often never did.
const CLEAR_AT_LEAST_TOKENS: u64 = 100_000;
/// Input size at which old tool results start being cleared.
const CLEAR_TRIGGER_TOKENS: u64 = 200_000;
/// Most recent tool results always kept.
const CLEAR_KEEP_TOOL_USES: u64 = 4;

/// Legacy models trim history client-side; they do it once every this many turns.
const LEGACY_COMPACT_EVERY_TURNS: usize = 6;

fn clear_tool_uses_edit() -> Value {
    json!({"edits": [{
        "type": "clear_tool_uses_20250919",
        "trigger": {"type": "input_tokens", "value": CLEAR_TRIGGER_TOKENS},
        "keep": {"type": "tool_uses", "value": CLEAR_KEEP_TOOL_USES},
        "clear_at_least": {"type": "input_tokens", "value": CLEAR_AT_LEAST_TOKENS}
    }]})
}

/// The top-level (automatic) breakpoint for a tool loop turn: only when
/// another turn may read it back. Five minutes, as turns follow each other
/// within seconds, unless the loop asked for an hour
/// ([`CONVERSATION_FOR_AN_HOUR`]): a 1-hour entry may never come after a
/// 5-minute one, so then every breakpoint before it is an hour's too.
fn tail_cache(another_turn_may_follow: bool, life: PrefixLife) -> Option<CacheControl> {
    another_turn_may_follow.then(|| life.rest_cache())
}

/// In a system prompt, anywhere: this loop's whole conversation is cached
/// for an hour, because the repository's checks are known to run longer than
/// the five-minute cache lives (`super::loop_gaps`). Never reaches the
/// model.
pub(crate) const CONVERSATION_FOR_AN_HOUR: &str = "\u{1d}";

/// Where a system prompt's shared prefix ends. A caller that builds the
/// same opening for every pass of a run (the coder's rules, the repository's
/// and the team's instructions) puts this between it and what is particular
/// to the pass. The marker never reaches the model: the prompt is sent as
/// two blocks, the shared one cached for an hour, so a pass that starts
/// after a CI wait (often longer than five minutes) reads it instead of
/// writing it again (each pass wrote its own 30k-67k token opener).
pub const SHARED_PREFIX_END: &str = "\u{1f}";

/// Where a single-shot pass's shared prefix ends: the same split as
/// [`SHARED_PREFIX_END`], cached for five minutes instead of an hour. A
/// review, its critic and a reply each finish within minutes and none
/// resumes after a long wait, so the 1-hour write (2x input instead of
/// 1.25x) was paid for a read that a 5-minute entry gets as well: reviews of
/// one repository close together still share it. The 1-hour cache is kept
/// for agent loops that resume after more than five minutes (the coder and
/// the fix rounds, across a CI wait).
pub const SHORT_PREFIX_END: &str = "\u{1e}";

/// How long a prompt's shared prefix (and the tools before it) is cached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PrefixLife {
    /// No shared prefix: one block, five minutes.
    None,
    /// [`SHORT_PREFIX_END`]: a single-shot pass.
    FiveMinutes,
    /// [`SHARED_PREFIX_END`]: an agent loop that resumes after a long wait.
    OneHour,
    /// [`CONVERSATION_FOR_AN_HOUR`]: the prefix and everything after it.
    AllAnHour,
}

impl PrefixLife {
    /// The prefix lifetime a system prompt asks for by its marker.
    pub(crate) fn of(system: &str) -> Self {
        if system.contains(CONVERSATION_FOR_AN_HOUR) {
            PrefixLife::AllAnHour
        } else if system.contains(SHARED_PREFIX_END) {
            PrefixLife::OneHour
        } else if system.contains(SHORT_PREFIX_END) {
            PrefixLife::FiveMinutes
        } else {
            PrefixLife::None
        }
    }

    fn shared_cache(self) -> CacheControl {
        match self {
            PrefixLife::OneHour | PrefixLife::AllAnHour => CacheControl::one_hour(),
            _ => CacheControl::five_minutes(),
        }
    }

    /// What comes after the shared prefix: the pass's own sections and the
    /// conversation.
    fn rest_cache(self) -> CacheControl {
        match self {
            PrefixLife::AllAnHour => CacheControl::one_hour(),
            _ => CacheControl::five_minutes(),
        }
    }
}

/// The system blocks of a request: with a prefix marker, the shared prefix
/// (cached for its [`PrefixLife`]) and the rest (5-minute cache); without
/// one, one block cached for five minutes, as before.
fn system_blocks(system: &str) -> Vec<SystemBlock> {
    let life = PrefixLife::of(system);
    let system = &system.replace(CONVERSATION_FOR_AN_HOUR, "");
    let marker = match PrefixLife::of(system) {
        PrefixLife::OneHour => SHARED_PREFIX_END,
        PrefixLife::FiveMinutes => SHORT_PREFIX_END,
        PrefixLife::None | PrefixLife::AllAnHour => {
            return vec![SystemBlock::Text {
                text: system.to_string(),
                cache_control: Some(life.rest_cache()),
            }]
        }
    };
    let (shared, rest) = system.split_once(marker).unwrap_or((system, ""));
    let rest = rest
        .replace(SHARED_PREFIX_END, "")
        .replace(SHORT_PREFIX_END, "");
    let mut blocks = vec![SystemBlock::Text {
        text: shared.replace(SHORT_PREFIX_END, ""),
        cache_control: Some(life.shared_cache()),
    }];
    if !rest.trim().is_empty() {
        blocks.push(SystemBlock::Text {
            text: rest,
            cache_control: Some(life.rest_cache()),
        });
    }
    blocks
}

/// The tool definitions of a tool loop, the breakpoint on the last one. It
/// is cached for as long as the system prompt's shared prefix (tools render
/// before the system prompt, so the shared prefix is tools plus that
/// block), else for five minutes.
fn api_tools(tools: &[ToolDefinition], life: PrefixLife) -> Vec<ApiTool> {
    tools
        .iter()
        .enumerate()
        .map(|(i, t)| ApiTool {
            name: t.name.clone(),
            description: t.description.clone(),
            input_schema: t.input_schema.clone(),
            cache_control: (i == tools.len() - 1).then(|| life.shared_cache()),
        })
        .collect()
}

/// Fill the model-family fields of a request. `effort` None → "high".
fn apply_model_family(request: &mut MessagesRequest, effort: Option<&str>, tool_loop: bool) {
    if ModelFamily::of(&request.model) != ModelFamily::AlwaysThinking {
        return;
    }
    // drop_block: a history edit degrades (the API drops the stale thinking
    // blocks) instead of failing the request with a 400.
    request.thinking = Some(json!({
        "type": "adaptive",
        "block_binding": {"prefix_mismatch_behavior": "drop_block"}
    }));
    request.output_config = Some(json!({"effort": effort.unwrap_or("high")}));
    if tool_loop {
        request.context_management = Some(clear_tool_uses_edit());
    }
    if supports_default_fallback(&request.model) {
        request.fallbacks = Some(json!("default"));
    }
}

fn beta_header(request: &MessagesRequest) -> String {
    let mut betas = vec![BETA_PROMPT_CACHING];
    if request.thinking.is_some() {
        betas.push(BETA_THINKING_BINDING);
    }
    if request.context_management.is_some() {
        betas.push(BETA_CONTEXT_MANAGEMENT);
    }
    if request.fallbacks.is_some() {
        betas.push(BETA_FALLBACK_DEFAULT);
    }
    betas.join(",")
}

#[derive(Serialize, Clone)]
#[serde(tag = "type")]
enum SystemBlock {
    #[serde(rename = "text")]
    Text {
        text: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        cache_control: Option<CacheControl>,
    },
}

#[derive(Serialize, Clone)]
struct CacheControl {
    r#type: String,
    /// `"1h"` for the 1-hour cache (written at 2x input instead of 1.25x);
    /// absent for the default five minutes.
    #[serde(skip_serializing_if = "Option::is_none")]
    ttl: Option<String>,
}

impl CacheControl {
    fn five_minutes() -> Self {
        CacheControl {
            r#type: "ephemeral".to_string(),
            ttl: None,
        }
    }

    fn one_hour() -> Self {
        CacheControl {
            r#type: "ephemeral".to_string(),
            ttl: Some("1h".to_string()),
        }
    }
}

#[derive(Serialize, Clone)]
struct ApiMessage {
    role: String,
    /// Raw blocks, sent back exactly as received: thinking/fallback blocks must
    /// be echoed unchanged, so history is never round-tripped through a typed enum.
    content: Vec<Value>,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(tag = "type")]
enum ContentBlock {
    #[serde(rename = "text")]
    Text { text: String },
    #[serde(rename = "image")]
    Image { source: ImageSource },
    #[serde(rename = "tool_use")]
    ToolUse {
        id: String,
        name: String,
        input: Value,
    },
    #[serde(rename = "tool_result")]
    ToolResult {
        tool_use_id: String,
        content: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        is_error: Option<bool>,
    },
}

#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(tag = "type")]
enum ImageSource {
    #[serde(rename = "base64")]
    Base64 { media_type: String, data: String },
}

#[derive(Clone, Serialize)]
struct ApiTool {
    name: String,
    description: String,
    input_schema: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    cache_control: Option<CacheControl>,
}

#[derive(Deserialize, Debug)]
struct MessagesResponse {
    /// Raw blocks — includes `thinking` / `fallback` blocks the typed
    /// `ContentBlock` doesn't model; see `blocks()` for the typed view.
    content: Vec<Value>,
    stop_reason: Option<String>,
    #[serde(default)]
    stop_details: Option<Value>,
    usage: ApiUsage,
}

impl MessagesResponse {
    /// Typed view of the blocks the loop acts on (text, tool_use); other block
    /// types are skipped here but kept verbatim in `content`.
    fn blocks(&self) -> Vec<ContentBlock> {
        self.content
            .iter()
            .filter_map(|b| serde_json::from_value(b.clone()).ok())
            .collect()
    }

    /// A safety-classifier decline (HTTP 200, `stop_reason: "refusal"`).
    fn refusal(&self) -> Option<String> {
        if self.stop_reason.as_deref() != Some("refusal") {
            return None;
        }
        let category = self
            .stop_details
            .as_ref()
            .and_then(|d| d.get("category"))
            .and_then(|c| c.as_str())
            .unwrap_or("unspecified");
        Some(format!(
            "The model declined this request (refusal, category: {category})."
        ))
    }

    /// Why the model stopped writing this reply.
    fn stop(&self) -> StopReason {
        StopReason::of(self.stop_reason.as_deref())
    }
}

/// Why the model stopped writing a reply (the API's `stop_reason`), as a
/// value a caller decides on. It used to be a line in the log: a reply cut
/// at the output limit read like any other answer, and its caller checked
/// the half it got and asked again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopReason {
    /// It finished (`end_turn`).
    EndTurn,
    /// It reached the request's output limit (`max_tokens`): the end of the
    /// reply is missing.
    MaxTokens,
    /// It wrote one of the request's stop sequences (`stop_sequence`).
    StopSequence,
    /// It asked for a tool (`tool_use`).
    ToolUse,
    /// It paused a long turn that can be resumed (`pause_turn`).
    PauseTurn,
    /// It declined the request (`refusal`).
    Refusal,
    /// It reached the model's context window
    /// (`model_context_window_exceeded`): the end of the reply is missing.
    ContextWindow,
    /// The reply could not be made to match the request's JSON schema
    /// (`schema_enforcement_failed`): nothing in it can be used, not its
    /// text and not its tool calls. `common::model_stream` drops such a
    /// reply and asks again, so a caller sees the typed error, never this.
    SchemaFailed,
    /// None was given, or one this release doesn't name.
    Unknown,
}

impl StopReason {
    /// The typed reason for the API's word.
    pub fn of(raw: Option<&str>) -> StopReason {
        match raw {
            Some("end_turn") => StopReason::EndTurn,
            Some("max_tokens") => StopReason::MaxTokens,
            Some("stop_sequence") => StopReason::StopSequence,
            Some("tool_use") => StopReason::ToolUse,
            Some("pause_turn") => StopReason::PauseTurn,
            Some("refusal") => StopReason::Refusal,
            Some("model_context_window_exceeded") => StopReason::ContextWindow,
            Some(common::model_stream::SCHEMA_FAILED) => StopReason::SchemaFailed,
            _ => StopReason::Unknown,
        }
    }

    /// The reply was cut before its end: at the request's output limit or
    /// the model's context window.
    pub fn cut(self) -> bool {
        matches!(self, StopReason::MaxTokens | StopReason::ContextWindow)
    }
}

/// A tool loop's answer, with why the model stopped writing its last reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Answer {
    pub text: String,
    pub stop: StopReason,
}

/// The usage a response carries, for logs. What is counted (the team's
/// counters and the run's totals) comes from the stream, per attempt
/// (`common::model_stream`), never from here.
#[derive(Deserialize, Debug)]
struct ApiUsage {
    /// Uncached input only.
    input_tokens: u64,
    /// Thinking included (billed as output).
    output_tokens: u64,
    #[serde(default)]
    cache_creation_input_tokens: u64,
    #[serde(default)]
    cache_read_input_tokens: u64,
}

// --- Public API ---

use super::llm::ToolDefinition;

/// One-shot converse call (no tool loop). Equivalent to `converse_with_retry` for Bedrock.
pub async fn converse_simple(
    client: &AnthropicClient,
    model_id: &str,
    system: &str,
    user_message: &str,
    usage: &mut crate::models::TokenUsage,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    converse_simple_at(client, model_id, None, system, user_message, usage).await
}

/// [`converse_simple`] at a named effort (`None`: the default, high).
pub(crate) async fn converse_simple_at(
    client: &AnthropicClient,
    model_id: &str,
    effort: Option<&str>,
    system: &str,
    user_message: &str,
    usage: &mut crate::models::TokenUsage,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let mut request = MessagesRequest {
        model: model_id.to_string(),
        max_tokens: 16384,
        system: vec![SystemBlock::Text {
            text: system.to_string(),
            cache_control: Some(CacheControl::five_minutes()),
        }],
        messages: vec![ApiMessage {
            role: "user".to_string(),
            content: vec![json!({
                "type": "text",
                "text": user_message,
            })],
        }],
        tools: None,
        cache_control: None,
        thinking: None,
        output_config: None,
        context_management: None,
        fallbacks: None,
        tool_choice: None,
        temperature: None,
        top_p: None,
        top_k: None,
    };
    apply_model_family(&mut request, effort, false);

    let resp = send_request(client, &request, usage).await?;
    if let Some(refusal) = resp.refusal() {
        return Err(refusal.into());
    }
    extract_text(&resp.blocks())
}

/// The model check's test call: one token out, recorded on the client's
/// meter like any call. `Ok` when the model answered (a reply cut at the
/// one-token limit is an answer).
pub async fn probe(
    client: &AnthropicClient,
    model_id: &str,
    usage: &mut crate::models::TokenUsage,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let request = MessagesRequest {
        model: model_id.to_string(),
        max_tokens: 1,
        system: vec![],
        messages: vec![ApiMessage {
            role: "user".to_string(),
            content: vec![json!({ "type": "text", "text": "Reply with OK." })],
        }],
        tools: None,
        cache_control: None,
        thinking: None,
        output_config: None,
        context_management: None,
        fallbacks: None,
        tool_choice: None,
        temperature: None,
        top_p: None,
        top_k: None,
    };
    send_request(client, &request, usage).await.map(|_| ())
}

/// One call whose answer is a JSON object matching `schema`, parsed. With
/// `constrained`, the API holds the answer to the schema (structured
/// outputs); without, the schema is in the instructions and the answer's
/// JSON object is parsed from its text. No tools. Counted like every other
/// call.
#[allow(clippy::too_many_arguments)]
pub async fn converse_json(
    client: &AnthropicClient,
    model_id: &str,
    system: &str,
    user_message: &str,
    schema: &Value,
    constrained: bool,
    effort: &str,
    max_tokens: i32,
    usage: &mut crate::models::TokenUsage,
) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
    converse_json_shared(
        client,
        model_id,
        system,
        "",
        user_message,
        schema,
        constrained,
        effort,
        max_tokens,
        usage,
    )
    .await
}

/// [`converse_json`] for one of many calls that open their user message the
/// same way (`shared`: an inventory or catalogue that is the same for every
/// call of a batch). `shared` goes first with its own cache breakpoint and
/// `user_message`, this call's own text, after it, so every call after the
/// first reads the system prompt, the schema and `shared` from the cache.
#[allow(clippy::too_many_arguments)]
pub async fn converse_json_shared(
    client: &AnthropicClient,
    model_id: &str,
    system: &str,
    shared: &str,
    user_message: &str,
    schema: &Value,
    constrained: bool,
    effort: &str,
    max_tokens: i32,
    usage: &mut crate::models::TokenUsage,
) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
    let request = json_request(
        model_id,
        system,
        shared,
        user_message,
        schema,
        constrained,
        effort,
        max_tokens,
    );
    let resp = send_request(client, &request, usage).await?;
    let kinds: Vec<&str> = resp
        .content
        .iter()
        .filter_map(|b| b.get("type").and_then(|t| t.as_str()))
        .collect();
    info!(
        model = model_id,
        stop_reason = resp.stop_reason.as_deref().unwrap_or(""),
        blocks = ?kinds,
        output_tokens = resp.usage.output_tokens,
        "Structured answer received"
    );
    use common::model_retry::{ModelCallError, ModelErrorKind};
    if let Some(refusal) = resp.refusal() {
        return Err(Box::new(ModelCallError::new(
            ModelErrorKind::Refusal,
            refusal,
        )));
    }
    if resp.stop().cut() {
        return Err(Box::new(ModelCallError::new(
            ModelErrorKind::Truncated,
            "the answer was cut off before it finished",
        )));
    }
    let text = last_text(&resp.blocks());
    serde_json::from_str(json_object(&text)).map_err(|e| {
        Box::new(ModelCallError::new(
            ModelErrorKind::BadOutput,
            format!("the answer wasn't valid JSON: {e}"),
        )) as Box<dyn std::error::Error + Send + Sync>
    })
}

/// The request [`converse_json_shared`] sends. Everything up to the second
/// cache breakpoint (the system prompt with the schema, then `shared`) is
/// the same bytes for every call with the same `system`, `shared`, schema
/// and settings; only `user` differs, after it. With no `shared`, the user
/// message is one block and only the system prompt is cached.
#[allow(clippy::too_many_arguments)]
fn json_request(
    model_id: &str,
    system: &str,
    shared: &str,
    user: &str,
    schema: &Value,
    constrained: bool,
    effort: &str,
    max_tokens: i32,
) -> MessagesRequest {
    let mut content = Vec::new();
    if !shared.is_empty() {
        content.push(json!({
            "type": "text",
            "text": shared,
            "cache_control": { "type": "ephemeral" },
        }));
    }
    content.push(json!({ "type": "text", "text": user }));
    let system = if constrained {
        system.to_string()
    } else {
        format!(
            "{system}\n\nAnswer with only one JSON object that matches this JSON schema, \
             and nothing before or after it:\n{schema}"
        )
    };
    let mut request = MessagesRequest {
        model: model_id.to_string(),
        max_tokens,
        system: vec![SystemBlock::Text {
            text: system,
            cache_control: Some(CacheControl::five_minutes()),
        }],
        messages: vec![ApiMessage {
            role: "user".to_string(),
            content,
        }],
        tools: None,
        cache_control: None,
        thinking: None,
        output_config: None,
        context_management: None,
        fallbacks: None,
        tool_choice: None,
        temperature: None,
        top_p: None,
        top_k: None,
    };
    apply_model_family(&mut request, Some(effort), false);
    apply_sampling(&mut request, DETERMINISTIC);
    if constrained {
        request.output_config = Some(json_output_config(request.output_config.take(), schema));
    }
    debug_assert_eq!(
        common::model_schema::problems(schema),
        Vec::<String>::new(),
        "the API answers this schema with a 400"
    );
    // A decline is an error to see, not an answer from another model.
    request.fallbacks = None;
    request
}

/// The body [`converse_json_shared`] sends, byte for byte, for tests of
/// what is cached.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) fn json_request_body(
    model_id: &str,
    system: &str,
    shared: &str,
    user: &str,
    schema: &Value,
    constrained: bool,
    effort: &str,
    max_tokens: i32,
) -> String {
    let request = json_request(
        model_id,
        system,
        shared,
        user,
        schema,
        constrained,
        effort,
        max_tokens,
    );
    serde_json::to_string(&request).expect("a request serializes")
}

/// The last text block of a reply: where a structured answer is. Text the
/// model wrote before it is not part of the answer.
fn last_text(blocks: &[ContentBlock]) -> String {
    blocks
        .iter()
        .rev()
        .find_map(|b| match b {
            ContentBlock::Text { text } if !text.trim().is_empty() => Some(text.clone()),
            _ => None,
        })
        .unwrap_or_default()
}

/// The JSON object in an answer: from its first `{` to its last `}`, so a
/// code fence or a stray line around it doesn't matter.
fn json_object(text: &str) -> &str {
    match (text.find('{'), text.rfind('}')) {
        (Some(a), Some(b)) if b > a => &text[a..=b],
        _ => text.trim(),
    }
}

/// `output_config` with the JSON schema format added to whatever the model
/// family set (its effort).
fn json_output_config(base: Option<Value>, schema: &Value) -> Value {
    let mut cfg = base.unwrap_or_else(|| json!({}));
    cfg["format"] = json!({ "type": "json_schema", "schema": schema });
    cfg
}

/// Agentic tool-use loop. Equivalent to `converse_with_opts` for Bedrock.
/// The answer comes with why the model stopped writing its last reply
/// ([`Answer`]): a caller whose answer must be whole reads it.
#[allow(clippy::too_many_arguments)]
pub async fn converse_tool_loop(
    client: &AnthropicClient,
    model_id: &str,
    system_prompt: &str,
    messages: &mut Vec<(String, Vec<Value>)>, // (role, content blocks as JSON)
    tools: &[ToolDefinition],
    tool_executor: &dyn super::llm::ToolExecutor,
    gate: &common::agent_policy::Gate,
    usage: &mut TokenUsage,
    max_turns: usize,
    max_tokens: i32,
    deadline: Option<std::time::Instant>,
    effort: Option<&str>,
    observer: Option<&dyn super::llm::LoopObserver>,
    mut conversation_log: Option<&mut Vec<Value>>,
    form: super::llm::AnswerForm,
) -> Result<Answer, Box<dyn std::error::Error + Send + Sync>> {
    let family = ModelFamily::of(model_id);
    // Cache breakpoint on the last tool: caches the tool definitions, which
    // render before the system prompt.
    let api_tools = api_tools(tools, PrefixLife::of(system_prompt));

    let mut turns: usize = 0;
    let mut deadline_warned = false;
    // Which model call of the log this is: turns start again at 1 in each.
    let call = conversation_log.as_deref().map_or(1, |l| call_index(l));
    if let Some(log) = conversation_log.as_deref_mut() {
        log.push(json!({
            "role": "call_started",
            "call": call,
            "turn": 0,
            "started_at": common::agent_log::now(),
            "model": model_id,
            "max_turns": max_turns,
        }));
    }
    // Set once the step budget is used: one more turn, with tools off, in
    // which the agent must answer from what it already learned. Without it,
    // everything a planner read was thrown away the moment it ran out.
    let mut answer_now = false;
    // A turn cut at the output limit before any tool call is not an
    // answer: one security run spent nine model calls and $11 thinking to the
    // limit, each read as the coder's final word, and another coder did the
    // same nine times on one README table. The turn is taken again with one
    // step less thinking and a note to act in small steps, up to
    // [`MAX_CUT_RETRIES`] times.
    let mut effort = effort;
    let mut cut_retries: u32 = 0;
    // What a cut turn is told depends on the work: a coder acts in small
    // edits, a planner continues its document where it stopped (the
    // planner was once told to make "small edit_file calls" it doesn't
    // have, wrote only its last block again, and the run lost its plan).
    let work = loop_work(form, tools);
    // A document's text written before a cut: the answer is that text and
    // its continuation, never the continuation alone.
    let mut written = String::new();
    // A command of the last turn was slow and the model is told so before
    // its next one. A conversation that goes on in a second loop may have
    // had the note a moment ago.
    let mut slow = SlowNotes {
        due: false,
        told: messages
            .iter()
            .any(|(role, _)| role == "system")
            .then(std::time::Instant::now),
    };

    loop {
        // A person cancelled the run (`common::run_stop`): no next turn.
        common::run_stop::check()?;
        turns += 1;
        if turns > max_turns {
            if answer_now || tools.is_empty() {
                warn!("Hit max turn limit ({max_turns}) and the final answer turn, giving up");
                return Err(format!(
                    "Reached the maximum number of steps ({max_turns}) without finishing. \
                     The issue may need more detail or a narrower scope."
                )
                .into());
            }
            answer_now = true;
            warn!("Hit max turn limit ({max_turns}), asking for the final answer with tools off");
            log_note(
                conversation_log.as_deref_mut(),
                call,
                turns,
                common::agent_log::NoteKind::ToolsOff,
                TOOLS_OFF_NOTE,
            );
            messages.push((
                "user".to_string(),
                vec![json!({"type": "text", "text": TOOLS_OFF_NOTE})],
            ));
        }

        // Deadline check — if <120s remain, tell the LLM to wrap up
        if let Some(dl) = deadline {
            let now = std::time::Instant::now();
            let remaining = if dl > now { (dl - now).as_secs() } else { 0 };
            if remaining < 30 {
                // Hard stop — not enough time even for one more API call
                warn!("Deadline imminent (<30s), forcing exit");
                return Ok(Answer {
                    text: TIMED_OUT_REPLY.to_string(),
                    stop: StopReason::Unknown,
                });
            } else if remaining < 120 && !deadline_warned {
                deadline_warned = true;
                warn!(
                    remaining,
                    "Approaching deadline — injecting wrap-up message"
                );
                log_note(
                    conversation_log.as_deref_mut(),
                    call,
                    turns,
                    common::agent_log::NoteKind::WrapUp,
                    WRAP_UP_NOTE,
                );
                messages.push((
                    "user".to_string(),
                    vec![json!({"type": "text", "text":
                        WRAP_UP_NOTE
                    })],
                ));
            }
        }

        // Progress note every 10 turns
        if turns > 1 && (turns.is_multiple_of(5) || turns == max_turns.saturating_sub(2)) {
            info!(turns, "Injecting progress note at turn {turns}");
            let remaining = max_turns.saturating_sub(turns);
            let note = format!(
                "[SYSTEM NOTE] You have used {turns} of {max_turns} tool-use turns. \
                 {remaining} turns remaining. Focus on completing the task efficiently."
            );
            log_note(
                conversation_log.as_deref_mut(),
                call,
                turns,
                common::agent_log::NoteKind::TurnBudget,
                &note,
            );
            messages.push((
                "user".to_string(),
                vec![json!({"type": "text", "text": note})],
            ));
        }

        // The used and left line of the work's earned budget, before every
        // step (the brief promises it wherever a budget is bound), and one
        // note at nine tenths to finish what is in hand and say what is left.
        if let Some(line) = common::usage::earned_line() {
            let text = match common::usage::earned_wrap_up() {
                Some(wrap) => format!("[SYSTEM NOTE] {line} {wrap}"),
                None => format!("[SYSTEM NOTE] {line}"),
            };
            log_note(
                conversation_log.as_deref_mut(),
                call,
                turns,
                common::agent_log::NoteKind::TurnBudget,
                &text,
            );
            messages.push((
                "user".to_string(),
                vec![json!({"type": "text", "text": text})],
            ));
        }

        // A person's message to the run (the run page, the CLI, their
        // editor), read before the turn that acts: the agent changes
        // course at this step, without starting again (`common::steer`).
        if !tools.is_empty() && !answer_now {
            if let Some(text) = common::steer::check().await {
                info!(turns, "A person's message to the run is read at this turn");
                log_note(
                    conversation_log.as_deref_mut(),
                    call,
                    turns,
                    common::agent_log::NoteKind::Steer,
                    &text,
                );
                messages.push((
                    "user".to_string(),
                    vec![json!({"type": "text", "text": text})],
                ));
            }
        }

        // Last, right before the request: a system message goes after a
        // user turn and nothing but the model's reply may follow it.
        if slow.take(std::time::Instant::now()) && !answer_now {
            log_note(
                conversation_log.as_deref_mut(),
                call,
                turns,
                common::agent_log::NoteKind::SlowCommand,
                SLOW_COMMAND_NOTE,
            );
            messages.push((
                "system".to_string(),
                vec![json!({"type": "text", "text": SLOW_COMMAND_NOTE})],
            ));
        }

        // A reply that can't end before the step does is lost whole.
        let max_tokens = turn_limit(max_tokens, time_for_a_reply(deadline));
        let request = tool_loop_request(
            model_id,
            max_tokens,
            system_prompt,
            messages,
            &api_tools,
            answer_now,
            effort,
        );

        let asked_at = common::agent_log::now();
        let response = match send_request(client, &request, usage).await {
            Ok(r) => match r.refusal() {
                Some(refusal) => Err(refusal.into()),
                None => Ok(r),
            },
            Err(e) => Err(e),
        };
        let response = match response {
            Ok(r) => r,
            Err(e) => {
                // No reply follows the note, and a caller that goes on
                // with this conversation adds a user turn: it goes.
                if messages.last().is_some_and(|(role, _)| role == "system") {
                    messages.pop();
                }
                return Err(e);
            }
        };
        let answered_at = common::agent_log::now();

        // Context compaction — aggressively clear old tool results every turn.
        // The model has already consumed them; keeping them in history is pure token waste.
        // Keep the last `keep_recent` turn-pairs uncompacted so the model has recent context.
        // Always-thinking models: history must stay append-only (an edit
        // invalidates every later thinking block), so the server clears old
        // tool results instead (`context_management` in apply_model_family).
        // Batched: each compaction edits history and so re-writes the cache
        // from the first edited block on. Compacting every turn re-wrote the
        // last ~8 messages on every turn; every 6th turn writes them once.
        let keep_recent = 4; // keep last 4 turn-pairs (~8 messages)
        if family == ModelFamily::Legacy && turns.is_multiple_of(LEGACY_COMPACT_EVERY_TURNS) {
            compact_messages(messages, keep_recent);
        }

        // Emergency compaction: if context is huge despite per-turn compaction, drop more
        let input_tokens = response.usage.input_tokens;
        let model_limit: u64 = 200_000;
        let context_pct = input_tokens as f64 / model_limit as f64;
        if family == ModelFamily::AlwaysThinking {
            // server-side context editing owns trimming
        } else if context_pct > 0.60 {
            info!(
                "Context at {:.0}%, emergency compaction",
                context_pct * 100.0
            );
            compact_messages(messages, 2);
        } else if context_pct > 0.40 {
            info!(
                "Context at {:.0}%, aggressive compaction",
                context_pct * 100.0
            );
            compact_messages(messages, 3);
        }

        // Keep the response blocks verbatim (thinking signatures must round-trip).
        messages.push(("assistant".to_string(), response.content.clone()));

        // Extract tool uses
        let blocks = response.blocks();
        // The first words after a person's message are its reply on the run.
        common::steer::replied(&text_of(&blocks)).await;
        let tool_uses: Vec<_> = blocks
            .iter()
            .filter_map(|b| match b {
                ContentBlock::ToolUse { id, name, input } => {
                    Some((id.clone(), name.clone(), input.clone()))
                }
                _ => None,
            })
            .collect();

        // An answer that is used whole or not at all (`AnswerForm::Whole`)
        // and was cut is never taken again and never continued: it goes
        // back as it stopped, with why, and its caller refuses it.
        if form == super::llm::AnswerForm::Whole && response.stop().cut() {
            warn!(
                max_tokens,
                output_tokens = response.usage.output_tokens,
                "A whole answer stopped at the output limit: returned as cut, not taken again"
            );
            log_answer(
                conversation_log.as_deref_mut(),
                (turns, call),
                (&asked_at, &answered_at),
                &response,
            );
            return Ok(Answer {
                text: text_of(&blocks),
                stop: response.stop(),
            });
        }

        if let Some(cut) = cut_before_acting(
            &blocks,
            response.stop_reason.as_deref(),
            !tool_uses.is_empty(),
            can_continue(work, tools),
            answer_now,
            cut_retries,
        ) {
            cut_retries += 1;
            effort = Some(lower_effort(effort));
            let note = take_cut(work, cut, &blocks, &mut written);
            warn!(
                max_tokens,
                retry = cut_retries,
                output_tokens = response.usage.output_tokens,
                effort = effort.unwrap_or(""),
                kept = cut == CutTurn::SaidSomething,
                "A turn reached the output limit before any tool call: taking it again with less thinking"
            );
            log_note(
                conversation_log.as_deref_mut(),
                call,
                turns,
                common::agent_log::NoteKind::OutputLimit,
                note,
            );
            if cut == CutTurn::ThinkingOnly {
                // A reply that only thought is dropped: its thinking was cut
                // before it could be signed, and an assistant turn with no
                // text or call can't be sent back. Dropping the last turn
                // leaves the history before it untouched, so every earlier
                // thinking block still round-trips. The note goes on the
                // last user turn instead. A system message sent with this
                // request comes off and goes with the next: a user turn may
                // not follow it.
                messages.pop();
                if messages.last().is_some_and(|(role, _)| role == "system") {
                    messages.pop();
                    slow = SlowNotes {
                        due: true,
                        told: None,
                    };
                }
                match messages.last_mut() {
                    Some((role, content)) if role == "user" => {
                        content.push(json!({"type": "text", "text": note}));
                    }
                    _ => messages.push((
                        "user".to_string(),
                        vec![json!({"type": "text", "text": note})],
                    )),
                }
            } else {
                // What it said stays in history: the model sees where it was cut.
                messages.push((
                    "user".to_string(),
                    vec![json!({"type": "text", "text": note})],
                ));
            }
            continue;
        }

        if tool_uses.is_empty() || response.stop_reason.as_deref() == Some("end_turn") {
            // An answer cut at the output limit loses whatever it was to
            // end with (a planner's decision block comes last): say so.
            if response.stop_reason.as_deref() == Some("max_tokens") {
                warn!(
                    max_tokens,
                    output_tokens = response.usage.output_tokens,
                    caller = %caller_of(system_prompt),
                    run_id = %common::usage::current_run(),
                    "Final answer stopped at the output limit; its end is missing"
                );
            }
            // Log the final assistant response
            log_answer(
                conversation_log.as_deref_mut(),
                (turns, call),
                (&asked_at, &answered_at),
                &response,
            );
            let text = extract_text(&blocks)?;
            return Ok(Answer {
                text: super::llm::stitch(&written, &text),
                stop: response.stop(),
            });
        }

        // What the agent said before its calls: the "why" on an approval card.
        let why: String = blocks
            .iter()
            .filter_map(|b| match b {
                ContentBlock::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join(" ");
        if let Some(o) = observer {
            // The blocks joined by line, so a heading stays on its own line.
            let written: Vec<&str> = blocks
                .iter()
                .filter_map(|b| match b {
                    ContentBlock::Text { text } if !text.trim().is_empty() => Some(text.as_str()),
                    _ => None,
                })
                .collect();
            if !written.is_empty() {
                o.on_text(&written.join("\n"));
            }
        }

        // Execute tools, each only after the policy gate allows it.
        let mut tool_results: Vec<Value> = Vec::new();
        // The same results as the log keeps them: with when each call
        // started, how long it took and how it ended. Never sent to the
        // model (the API takes only its own fields).
        let mut logged: Vec<Value> = Vec::new();
        let results_started_at = common::agent_log::now();
        // Set once GitHub refused a call for a while (its rate limit, a
        // 5xx): the calls after it in this turn aren't run, and the loop
        // ends after this turn so the run can wait (`common::github_wait`).
        let mut paused: Option<crate::clients::github::GitHubPaused> = None;
        // Set once the executor says this worker step is over (a skill run
        // goes on in its next step): the calls after it wait for that step.
        let mut step_ended = false;
        for (tool_id, tool_name, tool_input) in &tool_uses {
            let started_at = common::agent_log::now();
            if paused.is_some() || step_ended {
                let content = match &paused {
                    Some(p) => common::github_wait::not_run(p.cause, p.until),
                    None => super::llm::STEP_ENDS_NOTE.to_string(),
                };
                let outcome = common::agent_log::ToolOutcome::refused("not run: GitHub is paused");
                logged.push(logged_result(
                    tool_id,
                    tool_name,
                    &content,
                    true,
                    &started_at,
                    0,
                    &outcome,
                ));
                tool_results.push(json!({
                    "type": "tool_result",
                    "tool_use_id": tool_id,
                    "content": content,
                    "is_error": true
                }));
                continue;
            }
            // A name models are trained on (`bash`, `Edit`, `str_replace_based_edit_tool`)
            // runs as the offered tool that does the same job, or is answered
            // with what to use instead (`common::tool_aliases`).
            let called_as = tool_name;
            let (tool_name, tool_input) = match common::tool_aliases::resolve(
                called_as,
                tool_input,
                &|n: &str| tools.iter().any(|t| t.name == n),
            ) {
                Some(common::tool_aliases::Resolution::Run { tool, input }) => {
                    info!(called_as = %called_as, tool = %tool, "Running a well known tool name as its equivalent");
                    (
                        std::borrow::Cow::Owned(tool),
                        std::borrow::Cow::Owned(input),
                    )
                }
                Some(common::tool_aliases::Resolution::Answer(text)) => {
                    let outcome = common::agent_log::ToolOutcome::refused(format!(
                        "not run: no {called_as} here, told what to use instead"
                    ));
                    if let Some(o) = observer {
                        o.on_tool_ended(&super::llm::ToolEnded {
                            name: called_as,
                            input: tool_input,
                            tool_use_id: tool_id,
                            started_at: &started_at,
                            duration_ms: 0,
                            is_error: true,
                            outcome: &outcome,
                            result: &text,
                        });
                    }
                    logged.push(logged_result(
                        tool_id,
                        called_as,
                        &text,
                        true,
                        &started_at,
                        0,
                        &outcome,
                    ));
                    tool_results.push(json!({
                        "type": "tool_result",
                        "tool_use_id": tool_id,
                        "content": text,
                        "is_error": true
                    }));
                    continue;
                }
                None => (
                    std::borrow::Cow::Borrowed(called_as.as_str()),
                    std::borrow::Cow::Borrowed(tool_input),
                ),
            };
            let aliased = tool_name.as_ref() != called_as.as_str();
            let tool_name: &str = tool_name.as_ref();
            let tool_input: &Value = tool_input.as_ref();
            let tool_start = std::time::Instant::now();
            // Cancelled while the model answered: its tool calls never run.
            common::run_stop::check()?;
            info!(tool = %tool_name, "Executing tool");

            let (gated, noted, remarks) =
                super::tool_outcome::capture(super::policy::gated_execute(
                    gate,
                    tool_executor,
                    tool_name,
                    tool_input,
                    common::truncate_str(why.trim(), 500),
                ))
                .await;
            let ran = match gated {
                super::policy::Gated::Ran(r) => r,
                super::policy::Gated::Refused(message) => {
                    let outcome = common::agent_log::ToolOutcome::refused(
                        "the agent policy did not allow it",
                    );
                    if let Some(o) = observer {
                        o.on_tool_ended(&super::llm::ToolEnded {
                            name: tool_name,
                            input: tool_input,
                            tool_use_id: tool_id,
                            started_at: &started_at,
                            duration_ms: 0,
                            is_error: true,
                            outcome: &outcome,
                            result: &message,
                        });
                    }
                    info!(tool = %tool_name, "Tool not run: the policy gate said no");
                    logged.push(logged_result(
                        tool_id,
                        tool_name,
                        &message,
                        true,
                        &started_at,
                        0,
                        &outcome,
                    ));
                    tool_results.push(json!({
                        "type": "tool_result",
                        "tool_use_id": tool_id,
                        "content": message,
                        "is_error": true
                    }));
                    continue;
                }
                super::policy::Gated::Stop(stop) => {
                    warn!(tool = %tool_name, "Agent loop stopped by the policy gate");
                    return Err(Box::new(common::agent_policy::AgentStopped(stop)));
                }
            };
            let duration_ms = tool_start.elapsed().as_millis() as u64;
            usage.record_tool_call(tool_name, duration_ms);
            slow.due |= wants_slow_note(model_id, tool_name, duration_ms);
            let (content, is_error) = match ran {
                Ok(result) => {
                    info!(tool = %tool_name, duration_ms, "Tool completed");
                    (serde_json::to_string(&result)?, false)
                }
                Err(e) if e.downcast_ref::<super::llm::StepEnds>().is_some() => {
                    step_ended = true;
                    (super::llm::STEP_ENDS_NOTE.to_string(), true)
                }
                // The push gate stopped a write that holds a secret: the
                // agent doesn't get to try another way, the run waits on a
                // person (`push_gate::outgoing`).
                Err(e) if common::push_gate::outgoing::stopped_in(&e.to_string()).is_some() => {
                    warn!(tool = %tool_name, "The push gate stopped a write; the agent loop ends");
                    return Err(e);
                }
                // The run moved to a machine before its coding started: the
                // loop ends, and the step stops as for a cancel.
                Err(e) if common::local_runs::move_run::is_moved(&e.to_string()) => {
                    info!(tool = %tool_name, "The run moved to a machine; the agent loop ends");
                    return Err(e);
                }
                Err(e) => {
                    warn!(tool = %tool_name, error = %e, duration_ms, "Tool execution failed");
                    // GitHub refusing for a while is not an answer to retry:
                    // the model is told the run pauses, and the loop ends.
                    let content = match crate::clients::github::outside_wait(&*e) {
                        Some((cause, wait)) => {
                            let p = crate::clients::github::GitHubPaused::after(cause, wait);
                            warn!(
                                tool = %tool_name,
                                until = p.until,
                                ?cause,
                                "github_paused: GitHub refused a tool call; the pass ends and the run waits"
                            );
                            let text = common::github_wait::tool_result(p.cause, p.until);
                            paused = Some(p);
                            text
                        }
                        None => format!("Error: {e}"),
                    };
                    (content, true)
                }
            };
            // The tool's own word on how it went, else how it returned.
            let outcome = match noted {
                Some(o) if !is_error => o,
                Some(o) if o.status == common::agent_log::OutcomeStatus::Error => o,
                _ => common::agent_log::ToolOutcome::default_for(is_error),
            }
            .with_remarks(&remarks);
            if let Some(o) = observer {
                o.on_tool_ended(&super::llm::ToolEnded {
                    name: tool_name,
                    input: tool_input,
                    tool_use_id: tool_id,
                    started_at: &started_at,
                    duration_ms,
                    is_error,
                    outcome: &outcome,
                    result: &content,
                });
            }
            let mut entry = logged_result(
                tool_id,
                tool_name,
                &content,
                is_error,
                &started_at,
                duration_ms,
                &outcome,
            );
            if aliased {
                // The call as it ran: the log shows the tool that did the
                // work, with the input it took, and the name the model used.
                entry["called_as"] = json!(called_as);
                entry["input"] = tool_input.clone();
            }
            logged.push(entry);
            tool_results.push(if is_error {
                json!({
                    "type": "tool_result",
                    "tool_use_id": tool_id,
                    "content": content,
                    "is_error": true
                })
            } else {
                json!({
                    "type": "tool_result",
                    "tool_use_id": tool_id,
                    "content": content
                })
            });
        }

        // Log this turn to the conversation log (before compaction loses it)
        if let Some(ref mut log) = conversation_log {
            // Log assistant response with tool calls
            log.push(json!({
                "turn": turns,
                "call": call,
                "role": "assistant",
                "started_at": asked_at,
                "ended_at": answered_at,
                "content": response.content,
                "usage": {
                    "input_tokens": response.usage.input_tokens,
                    "output_tokens": response.usage.output_tokens,
                    "cache_read": response.usage.cache_read_input_tokens,
                    "cache_write": response.usage.cache_creation_input_tokens
                }
            }));
            log.push(json!({
                "turn": turns,
                "call": call,
                "role": "tool_results",
                "started_at": results_started_at,
                "ended_at": common::agent_log::now(),
                "content": logged
            }));
        }

        messages.push(("user".to_string(), tool_results));
        if let Some(p) = paused {
            return Err(Box::new(p));
        }
        if step_ended {
            return Err(Box::new(super::llm::StepEnds));
        }
    }
}

/// A command that runs longer than this is slow.
const SLOW_COMMAND_MS: u64 = 15_000;

/// The least time between two notes about slow commands.
const SLOW_NOTE_EVERY: std::time::Duration = std::time::Duration::from_secs(60);

/// The tools that run the repository's own commands.
const COMMAND_TOOLS: &[&str] = &[
    "bash",
    "run_checks",
    "run_codegen",
    common::host_steps::RUN_SCRIPT,
];

/// Anthropic's note about slow commands, word for word (Prompting Claude
/// Opus 5.6, "Speed up slow commands"). It asks for faster commands, never
/// for fewer checks.
pub(crate) const SLOW_COMMAND_NOTE: &str = "One of your commands was slow. From now on, make slow \
    commands finish sooner. Still run every test and check you normally would, just as often, \
    including the slow ones. Split slow commands, such as test suites, into parts that don't \
    depend on each other and run them at the same time in one tool call. When you write a script \
    to check or measure something, make it finish in about a minute, unless you need a longer run \
    to get a reliable answer. Don't save time in a way that could overload the computer, damage \
    the user's project, or make the results less reliable. Before deleting something you didn't \
    create, look at what it contains, and ask first if it holds anything the user didn't mention. \
    Still ask for authorization when you normally would, and keep working if the user asked you \
    to.";

/// Whether a tool call that took `ms` is a slow command the model is told
/// about: only a model whose own guide has the note is (`common::model_caps`).
fn wants_slow_note(model_id: &str, tool: &str, ms: u64) -> bool {
    ms > slow_after_ms()
        && COMMAND_TOOLS.contains(&tool)
        && common::model_caps::caps(model_id).slow_command_reminder
}

#[cfg(test)]
tokio::task_local! {
    /// What counts as slow in a test that can't wait fifteen seconds.
    static SLOW_AFTER_MS: u64;
}

fn slow_after_ms() -> u64 {
    #[cfg(test)]
    if let Ok(ms) = SLOW_AFTER_MS.try_with(|v| *v) {
        return ms;
    }
    SLOW_COMMAND_MS
}

/// When a loop's model is told about a slow command.
#[derive(Default)]
struct SlowNotes {
    /// A command of the last turn was slow.
    due: bool,
    told: Option<std::time::Instant>,
}

impl SlowNotes {
    /// Whether the note goes with the request sent `now`: a command was slow
    /// and the last note is [`SLOW_NOTE_EVERY`] old. Within that time the
    /// slow command goes without one.
    fn take(&mut self, now: std::time::Instant) -> bool {
        let go = std::mem::take(&mut self.due)
            && self
                .told
                .is_none_or(|t| now.saturating_duration_since(t) >= SLOW_NOTE_EVERY);
        if go {
            self.told = Some(now);
        }
        go
    }
}

/// The output a model can be counted on to write in a second. Measured
/// replies ran at 90 to 100 with everything around them; a slower minute
/// must still end in time.
const TOKENS_PER_SECOND: u64 = 60;

/// Kept free after a reply: its tool calls still run in this step.
const AFTER_A_REPLY: std::time::Duration = std::time::Duration::from_secs(120);

/// The time a reply may take: to the loop's deadline or the step's own end,
/// whichever is first. `None` with neither.
fn time_for_a_reply(deadline: Option<std::time::Instant>) -> Option<std::time::Duration> {
    let own = deadline.map(|d| d.saturating_duration_since(std::time::Instant::now()));
    match (own, common::model_stream::time_left()) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// One turn's output limit: the loop's, less what could not be written in
/// the time left, and never under the limit every loop had before the long
/// one ([`common::model_caps::REPLY_TOKENS`]). A reply still being written
/// when the step ends is lost and billed; one that stops at its limit is
/// kept and taken further.
fn turn_limit(max_tokens: i32, left: Option<std::time::Duration>) -> i32 {
    let Some(left) = left else {
        return max_tokens;
    };
    let fits = left.saturating_sub(AFTER_A_REPLY).as_secs() * TOKENS_PER_SECOND;
    let fits = i32::try_from(fits).unwrap_or(i32::MAX);
    max_tokens.min(fits.max(common::model_caps::REPLY_TOKENS))
}

/// The note the loop sends when every tool step is used.
pub(crate) const TOOLS_OFF_NOTE: &str =
    "[SYSTEM NOTE] You have used every tool step. Tools are now off. \
     Write your final answer NOW, in exactly the format you were asked for, using what you have \
     already learned. Where something is still unknown, say so in the answer instead of guessing.";

/// A call's last assistant reply, as the conversation log keeps it: its
/// turn and call, when it was asked and answered, and its stop reason.
fn log_answer(
    log: Option<&mut Vec<Value>>,
    (turn, call): (usize, usize),
    (asked_at, answered_at): (&str, &str),
    response: &MessagesResponse,
) {
    let Some(log) = log else {
        return;
    };
    log.push(json!({
        "turn": turn,
        "call": call,
        "role": "assistant",
        "started_at": asked_at,
        "ended_at": answered_at,
        "content": response.content,
        "usage": {
            "input_tokens": response.usage.input_tokens,
            "output_tokens": response.usage.output_tokens,
            "cache_read": response.usage.cache_read_input_tokens,
            "cache_write": response.usage.cache_creation_input_tokens
        },
        "stop_reason": response.stop_reason
    }));
}

/// The 1-based index of the model call about to start in `log`: one more
/// than the calls already in it.
fn call_index(log: &[Value]) -> usize {
    log.iter()
        .filter(|e| e.get("role").and_then(|r| r.as_str()) == Some("call_started"))
        .count()
        + 1
}

/// Logs a message the loop put into the conversation itself.
fn log_note(
    log: Option<&mut Vec<Value>>,
    call: usize,
    turn: usize,
    kind: common::agent_log::NoteKind,
    text: &str,
) {
    if let Some(log) = log {
        log.push(json!({
            "role": "system_note",
            "call": call,
            "turn": turn,
            "kind": kind.as_str(),
            "text": text,
            "started_at": common::agent_log::now(),
        }));
    }
}

/// One tool result as the log keeps it: the content the model saw (cut to
/// the log's cap), how it is encoded, the tool, when it started, how long
/// it took and how it ended.
#[allow(clippy::too_many_arguments)]
fn logged_result(
    tool_use_id: &str,
    tool: &str,
    content: &str,
    is_error: bool,
    started_at: &str,
    duration_ms: u64,
    outcome: &common::agent_log::ToolOutcome,
) -> Value {
    let mut r = json!({
        "type": "tool_result",
        "tool_use_id": tool_use_id,
        "tool": tool,
        "content": common::agent_log::cap_result(content),
        "content_encoding": common::agent_log::content_encoding(content),
        "started_at": started_at,
        "duration_ms": duration_ms,
        "outcome": outcome.to_value(),
    });
    if is_error {
        r["is_error"] = json!(true);
    }
    r
}

/// One turn's request of the tool loop. Rendered in the order tools,
/// system, messages: the tools and the system prompt's shared prefix are the
/// same bytes on every turn and every pass that shares them; what changes
/// (the conversation) comes after the last of their breakpoints. History is
/// only ever appended to here.
fn tool_loop_request(
    model_id: &str,
    max_tokens: i32,
    system_prompt: &str,
    messages: &[(String, Vec<Value>)],
    api_tools: &[ApiTool],
    answer_now: bool,
    effort: Option<&str>,
) -> MessagesRequest {
    let api_messages: Vec<ApiMessage> = messages
        .iter()
        .map(|(role, content)| ApiMessage {
            role: role.clone(),
            content: content.clone(),
        })
        .collect();
    let mut request = MessagesRequest {
        model: model_id.to_string(),
        max_tokens,
        system: system_blocks(system_prompt),
        messages: api_messages,
        tools: if api_tools.is_empty() {
            None
        } else {
            Some(api_tools.to_vec())
        },
        // Auto-cache: caches the entire prefix (tools + system + messages)
        // up to the last cacheable block, so turn N+1 reads turns 1..N.
        // Only when a turn N+1 can follow: on a call that is the last
        // (no tools, or the answer-now turn) the tail would be written
        // at 1.25x input and never read. The system and tool breakpoints
        // still cache what other calls share.
        cache_control: tail_cache(
            !api_tools.is_empty() && !answer_now,
            PrefixLife::of(system_prompt),
        ),
        thinking: None,
        output_config: None,
        context_management: None,
        fallbacks: None,
        tool_choice: answer_now.then(|| json!({"type": "none"})),
        temperature: None,
        top_p: None,
        top_k: None,
    };
    apply_model_family(&mut request, effort, true);
    request
}

/// The serialized bytes of a tool loop request's shared prefix: the tool
/// definitions and the system prompt's first block. Two passes that share
/// a prefix send these identically.
#[cfg(test)]
pub(crate) fn shared_prefix_bytes(
    model_id: &str,
    system_prompt: &str,
    first_user_message: &str,
    tools: &[ToolDefinition],
) -> (String, String) {
    let messages = vec![(
        "user".to_string(),
        vec![json!({"type": "text", "text": first_user_message})],
    )];
    let request = tool_loop_request(
        model_id,
        16384,
        system_prompt,
        &messages,
        &api_tools(tools, PrefixLife::of(system_prompt)),
        false,
        None,
    );
    let v = serde_json::to_value(&request).expect("a request serializes");
    (
        serde_json::to_string(&v["tools"]).unwrap(),
        serde_json::to_string(&v["system"][0]).unwrap(),
    )
}

// --- Internal helpers ---

/// Sends one Messages request, streamed, and counts it: every attempt into
/// the team's counters as it happens (`common::model_stream`, a reply that
/// broke off and was retried included), and into the run's own totals
/// (`usage`). Transient failures (any 5xx including the Cloudflare 520-524
/// errors, 408, 429, 529 overloaded, requests that got no response, and
/// replies cut off mid-stream) are retried with backoff by status, not by
/// error text; the error returned after that is final for this call.
async fn send_request(
    client: &AnthropicClient,
    request: &MessagesRequest,
    usage: &mut TokenUsage,
) -> Result<MessagesResponse, Box<dyn std::error::Error + Send + Sync>> {
    match send_once(client, request, usage).await {
        Err(e) if common::plan_model::refuses_model(&e.to_string()) => {
            let Some(fallback) = client.fallback_for(&request.model) else {
                return Err(e);
            };
            tracing::warn!(
                model = %request.model,
                fallback,
                error = %e,
                "The recommended model was refused; this call runs on the one before it"
            );
            let mut again = request.clone();
            again.model = fallback.to_string();
            send_once(client, &again, usage).await
        }
        other => other,
    }
}

async fn send_once(
    client: &AnthropicClient,
    request: &MessagesRequest,
    usage: &mut TokenUsage,
) -> Result<MessagesResponse, Box<dyn std::error::Error + Send + Sync>> {
    if let Some(bedrock) = &client.bedrock {
        return send_bedrock(client, bedrock, request, usage).await;
    }
    let mut body = request_body(request)?;
    body["stream"] = json!(true);
    let body = serde_json::to_vec(&body)?;
    let url = client
        .url
        .as_deref()
        .unwrap_or(common::model_stream::MESSAGES_URL);
    let streamed = common::model_stream::send_metered(
        || {
            client
                .http
                .post(url)
                .header("x-api-key", &client.api_key)
                .header("anthropic-version", ANTHROPIC_VERSION)
                .header("anthropic-beta", beta_header(request))
                .header("content-type", "application/json")
                .body(body.clone())
        },
        &common::model_retry::WORKER_BACKOFF_SECS,
        &request.model,
        &client.meter,
        &request.model,
        body.len() as u64,
    )
    .await
    .map_err(model_err)?;
    for broken in &streamed.retried {
        usage.add_call(&request.model, broken);
    }
    usage.add_call(&request.model, &streamed.usage);
    read_message(streamed.message)
}

/// The Bedrock body for a Messages request: the same fields, with the model
/// in the URL instead of the body, Bedrock's version marker, and the betas
/// Bedrock needs (prompt caching needs none there).
fn bedrock_body(request: &MessagesRequest) -> Result<Value, serde_json::Error> {
    let mut body = request_body(request)?;
    if let Some(o) = body.as_object_mut() {
        o.remove("model");
        // Bedrock has no server-side refusal fallback: it refuses the
        // request ("fallbacks: Extra inputs are not permitted").
        o.remove("fallbacks");
        o.insert("anthropic_version".into(), json!("bedrock-2023-05-31"));
        let header = beta_header(request);
        let betas: Vec<&str> = header
            .split(',')
            .filter(|b| !b.is_empty() && *b != BETA_PROMPT_CACHING && *b != BETA_FALLBACK_DEFAULT)
            .collect();
        if !betas.is_empty() {
            o.insert("anthropic_beta".into(), json!(betas));
        }
    }
    Ok(body)
}

/// One Messages request through Amazon Bedrock with the deployment's own
/// role: streamed and metered per attempt exactly like the Anthropic API
/// path (`common::model_stream::send_bedrock_metered`), the limit asked
/// before each attempt. Every Bedrock install's runs go through here.
async fn send_bedrock(
    client: &AnthropicClient,
    bedrock: &aws_sdk_bedrockruntime::Client,
    request: &MessagesRequest,
    usage: &mut TokenUsage,
) -> Result<MessagesResponse, Box<dyn std::error::Error + Send + Sync>> {
    let body = serde_json::to_vec(&bedrock_body(request)?)?;
    let streamed = common::model_stream::send_bedrock_metered(
        bedrock,
        &common::model_provider::bedrock_model_id(&request.model),
        &body,
        &common::model_retry::WORKER_BACKOFF_SECS,
        &client.meter,
        &request.model,
    )
    .await
    .map_err(model_err)?;
    for broken in &streamed.retried {
        usage.add_call(&request.model, broken);
    }
    usage.add_call(&request.model, &streamed.usage);
    read_message(streamed.message)
}

/// Who asked for a model call, for a log line that needs to say: the
/// feature the work is counted under and the first line of the system prompt
/// (each caller's own role), cut short.
fn caller_of(system_prompt: &str) -> String {
    let role: String = system_prompt
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or_default()
        .chars()
        .take(80)
        .collect();
    format!("{}: {role}", common::usage::current_feature())
}

/// A model call failure as the boxed error callers get, the failure itself
/// in the box (`.map_err(Box::new)?` boxed it twice, so
/// `model_retry::model_error` could not find its kind: a transient 5xx read
/// as final, a refused key as unreachable).
fn model_err(e: common::model_retry::ModelCallError) -> Box<dyn std::error::Error + Send + Sync> {
    Box::new(e)
}

fn read_message(
    message: Value,
) -> Result<MessagesResponse, Box<dyn std::error::Error + Send + Sync>> {
    serde_json::from_value(message).map_err(|e| {
        Box::new(common::model_retry::ModelCallError::new(
            common::model_retry::ModelErrorKind::Network,
            format!("the response couldn't be read: {e}"),
        )) as Box<dyn std::error::Error + Send + Sync>
    })
}

/// Turns cut at the output limit before any tool call that are taken again
/// before the loop reads the cut as the answer.
const MAX_CUT_RETRIES: u32 = 3;

/// What a loop that edits files (the coder, the feedback and fix rounds)
/// reads after a turn cut at the output limit before any tool call.
const EDIT_CUT_NOTE: &str = "[SYSTEM NOTE] Your last turn reached the output limit before \
    you made any tool call, so nothing was done. Think briefly, then act now: make the next tool \
    call, and make a change in small edit_file calls (a few lines each), one call per turn if \
    needed. If the task is not needed, say so in one sentence; otherwise give your final answer.";

/// What a loop that writes a document (the planner) reads after a turn
/// that wrote part of it and was cut at the output limit.
const DOCUMENT_CUT_NOTE: &str = "[SYSTEM NOTE] Your last answer reached the output limit and \
    was cut off mid-way. Continue it exactly where it stopped: start with the next characters of \
    the cut text, repeat nothing already written, and finish every file and block that is still \
    open, closing each fence. Keep it short: the files before the cut are kept as they are.";

/// What a loop that writes a document reads after a turn that only
/// thought, up to the output limit, and wrote nothing.
const DOCUMENT_THOUGHT_NOTE: &str = "[SYSTEM NOTE] Your last turn reached the output limit while \
    thinking, before it wrote anything. Think briefly, then act now: make the next lookup you \
    need, or write the document, each file whole in its own fence and kept short.";

/// What any other loop (a reviewer, a check, a question screen) reads after
/// a turn cut at the output limit before any tool call.
const ANSWER_CUT_NOTE: &str = "[SYSTEM NOTE] Your last turn reached the output limit before \
    you made any tool call or finished your answer, so nothing was done. Think briefly, then act \
    now: make the next tool call you need, or give your final answer, shorter than before.";

/// The work a loop's cut turn is told to get on with. A loop with no tools
/// (a reviewer's or a check's verdict, a screen's answer) that writes text
/// is cut mid-answer, not before acting: it continues its answer where it
/// stopped, as a document does, instead of the cut being read as the whole
/// answer and the call made again from the start.
fn loop_work(form: super::llm::AnswerForm, tools: &[ToolDefinition]) -> super::llm::CutWork {
    match form.work(tools) {
        super::llm::CutWork::Answer if tools.is_empty() => super::llm::CutWork::Document,
        w => w,
    }
}

/// Whether a cut turn that said something is taken again: with tools on (it
/// goes on to act) or when the loop continues its text (`loop_work`).
fn can_continue(work: super::llm::CutWork, tools: &[ToolDefinition]) -> bool {
    !tools.is_empty() || work == super::llm::CutWork::Document
}

/// One cut turn taken again: the note it reads, with a document's cut text
/// kept in `written` (the answer is stitched from it).
fn take_cut(
    work: super::llm::CutWork,
    cut: CutTurn,
    blocks: &[ContentBlock],
    written: &mut String,
) -> &'static str {
    if work == super::llm::CutWork::Document && cut == CutTurn::SaidSomething {
        *written = super::llm::stitch(written, &text_of(blocks));
    }
    cut_note(work, cut)
}

fn text_of(blocks: &[ContentBlock]) -> String {
    blocks
        .iter()
        .filter_map(|b| match b {
            ContentBlock::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// The loop's handling of turns that made no tool call, replayed without a
/// model: each turn as (its text, empty for one that only thought; its stop
/// reason). The notes the model read, and the answer the loop returns.
#[cfg(test)]
pub(crate) fn replay_cut_turns(
    form: super::llm::AnswerForm,
    tools: &[ToolDefinition],
    turns: &[(&str, &str)],
) -> (Vec<&'static str>, String) {
    let work = loop_work(form, tools);
    let mut written = String::new();
    let mut notes = Vec::new();
    let mut retries = 0;
    for (text, stop) in turns {
        let blocks = if text.is_empty() {
            Vec::new()
        } else {
            vec![ContentBlock::Text {
                text: text.to_string(),
            }]
        };
        match cut_before_acting(
            &blocks,
            Some(stop),
            false,
            can_continue(work, tools),
            false,
            retries,
        ) {
            Some(cut) => {
                retries += 1;
                notes.push(take_cut(work, cut, &blocks, &mut written));
            }
            None => return (notes, super::llm::stitch(&written, &text_of(&blocks))),
        }
    }
    (notes, written)
}

/// The note a cut turn reads, for the work its loop does.
fn cut_note(work: super::llm::CutWork, cut: CutTurn) -> &'static str {
    match (work, cut) {
        (super::llm::CutWork::Edits, _) => EDIT_CUT_NOTE,
        (super::llm::CutWork::Document, CutTurn::SaidSomething) => DOCUMENT_CUT_NOTE,
        (super::llm::CutWork::Document, CutTurn::ThinkingOnly) => DOCUMENT_THOUGHT_NOTE,
        (super::llm::CutWork::Answer, _) => ANSWER_CUT_NOTE,
    }
}

/// A turn cut at the output limit before any tool call.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum CutTurn {
    /// No text and no call: its whole output went on thinking.
    ThinkingOnly,
    /// It wrote text and was cut before its call.
    SaidSomething,
}

/// Whether a turn that made no tool call is taken again instead of read as
/// the answer: it was cut at the output limit, the loop isn't on its
/// tools-off answer turn, and the retries aren't used up. A cut that said
/// something is taken again only when tools are on (with none, its text is
/// the answer); one that only thought always is, as it says nothing at all.
fn cut_before_acting(
    blocks: &[ContentBlock],
    stop_reason: Option<&str>,
    called_tools: bool,
    tools_on: bool,
    answer_now: bool,
    retries: u32,
) -> Option<CutTurn> {
    if stop_reason != Some("max_tokens") || called_tools || answer_now || retries >= MAX_CUT_RETRIES
    {
        return None;
    }
    let said = blocks.iter().any(|b| match b {
        ContentBlock::Text { text } => !text.trim().is_empty(),
        _ => false,
    });
    match (said, tools_on) {
        (false, _) => Some(CutTurn::ThinkingOnly),
        (true, true) => Some(CutTurn::SaidSomething),
        (true, false) => None,
    }
}

/// One step less thinking.
fn lower_effort(effort: Option<&str>) -> &'static str {
    match effort {
        Some("max") | Some("xhigh") => "high",
        Some("high") | None => "medium",
        _ => "low",
    }
}

fn extract_text(
    content: &[ContentBlock],
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let text = content
        .iter()
        .filter_map(|b| match b {
            ContentBlock::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    Ok(text)
}

/// Compact old tool results to reclaim context space.
fn compact_messages(messages: &mut [(String, Vec<Value>)], keep_last: usize) {
    let total = messages.len();
    if total <= keep_last * 2 {
        return;
    }
    let cutoff = total.saturating_sub(keep_last * 2);

    for (role, content) in messages[..cutoff].iter_mut() {
        if role != "user" {
            continue;
        }
        for block in content.iter_mut() {
            if block.get("type").and_then(|t| t.as_str()) == Some("tool_result") {
                if let Some(c) = block.get("content").and_then(|c| c.as_str()) {
                    if c.len() > 150 {
                        // Preserve a brief hint of what was in the result
                        let hint = common::truncate_str(c, 60);
                        block["content"] = json!(format!(
                            "[Cleared — {len} chars: {hint}…]",
                            len = c.len(),
                            hint = hint
                        ));
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    /// A verdict from a loop with no tools, cut at the output limit mid-answer,
    /// is continued where it stopped and stitched: the call isn't made again
    /// from the start, and the end of the answer isn't missing.
    #[test]
    fn a_toolless_answer_cut_mid_way_is_continued_not_redone() {
        let cut = "{\"verdict\": \"REQUEST_CHANGES\", \"items\": [\"a\", \"b";
        let rest = "\", \"c\"]}";
        let (notes, answer) = super::replay_cut_turns(
            super::super::llm::AnswerForm::Auto,
            &[],
            &[(cut, "max_tokens"), (rest, "end_turn")],
        );
        assert_eq!(notes.len(), 1);
        assert!(notes[0].contains("Continue it exactly where it stopped"));
        assert_eq!(answer, format!("{cut}{rest}"));
        assert!(serde_json::from_str::<serde_json::Value>(&answer).is_ok());
        // Taken again only up to the limit, then the cut is what there is.
        let turns: Vec<(&str, &str)> = vec![(cut, "max_tokens"); 6];
        let (notes, _) = super::replay_cut_turns(super::super::llm::AnswerForm::Auto, &[], &turns);
        assert_eq!(notes.len() as u32, super::MAX_CUT_RETRIES);
        // A loop with tools keeps its own note: it acts, it does not stitch.
        let reader = [super::ToolDefinition {
            name: "read_file".into(),
            description: String::new(),
            input_schema: serde_json::json!({}),
        }];
        let (notes, answer) = super::replay_cut_turns(
            super::super::llm::AnswerForm::Auto,
            &reader,
            &[("Looking at it", "max_tokens"), ("done", "end_turn")],
        );
        assert!(notes[0].contains("act now"));
        assert_eq!(answer, "done");
    }

    #[test]
    fn bedrock_body_moves_the_model_out_and_marks_the_version() {
        let request = MessagesRequest {
            model: "us.anthropic.claude-haiku-4-5-20251001-v1:0".into(),
            max_tokens: 64,
            system: vec![],
            messages: vec![],
            tools: None,
            cache_control: None,
            thinking: None,
            output_config: Some(json!({"format": {"type": "json_schema", "schema": {}}})),
            context_management: None,
            fallbacks: None,
            tool_choice: None,
            temperature: Some(0.0),
            top_p: None,
            top_k: None,
        };
        let body = super::bedrock_body(&request).unwrap();
        assert!(body.get("model").is_none());
        assert_eq!(body["anthropic_version"], "bedrock-2023-05-31");
        assert_eq!(body["output_config"]["format"]["type"], "json_schema");
        // Prompt caching needs no beta on Bedrock.
        assert!(body.get("anthropic_beta").is_none());
        // Bedrock refuses the server-side refusal fallback, so a Sonnet or
        // Opus 5.5 request goes without it (and without its beta).
        let mut r = request;
        r.model = "claude-sonnet-5-5".into();
        super::apply_model_family(&mut r, None, false);
        assert_eq!(r.fallbacks, Some(json!("default")));
        let body = super::bedrock_body(&r).unwrap();
        assert!(body.get("fallbacks").is_none());
        assert!(
            !body["anthropic_beta"].to_string().contains("fallback"),
            "{}",
            body["anthropic_beta"]
        );
    }

    /// A security run's coder spent nine replies thinking to the output
    /// limit with no tool call, each read as its final answer; another coder
    /// did the same nine times on one README table.
    #[test]
    fn a_turn_cut_before_any_call_is_taken_again_not_read_as_the_answer() {
        let thought: Vec<ContentBlock> = vec![];
        let cut = |b: &[ContentBlock], stop, called, tools_on, answer_now, n| {
            cut_before_acting(b, stop, called, tools_on, answer_now, n)
        };
        let max = Some("max_tokens");
        assert_eq!(
            cut(&thought, max, false, true, false, 0),
            Some(CutTurn::ThinkingOnly)
        );
        let blank = vec![ContentBlock::Text { text: "  ".into() }];
        assert_eq!(
            cut(&blank, max, false, true, false, 0),
            Some(CutTurn::ThinkingOnly)
        );
        let said = vec![ContentBlock::Text {
            text: "Now the README table:".into(),
        }];
        assert_eq!(
            cut(&said, max, false, true, false, 0),
            Some(CutTurn::SaidSomething)
        );
        // Taken again up to the limit, then the cut is the answer.
        assert!(cut(&thought, max, false, true, false, MAX_CUT_RETRIES - 1).is_some());
        assert_eq!(
            cut(&thought, max, false, true, false, MAX_CUT_RETRIES),
            None
        );
        // A call was made, it simply ended, or it is the tools-off answer turn.
        assert_eq!(cut(&thought, max, true, true, false, 0), None);
        assert_eq!(cut(&thought, Some("end_turn"), false, true, false, 0), None);
        assert_eq!(cut(&thought, max, false, true, true, 0), None);
        // With no tools, text is the answer; a reply that only thought isn't.
        assert_eq!(cut(&said, max, false, false, false, 0), None);
        assert_eq!(
            cut(&thought, max, false, false, false, 0),
            Some(CutTurn::ThinkingOnly)
        );
        // Each loop reads the note for its own work: only a loop that can
        // edit files is told to make edit_file calls.
        use super::super::llm::CutWork;
        for c in [CutTurn::ThinkingOnly, CutTurn::SaidSomething] {
            assert!(cut_note(CutWork::Edits, c).contains("small edit_file calls"));
            assert!(!cut_note(CutWork::Document, c).contains("edit_file"));
            assert!(!cut_note(CutWork::Answer, c).contains("edit_file"));
        }
        assert!(cut_note(CutWork::Document, CutTurn::SaidSomething)
            .contains("Continue it exactly where it stopped"));
        assert_eq!(lower_effort(Some("high")), "medium");
        assert_eq!(lower_effort(Some("medium")), "low");
        assert_eq!(lower_effort(Some("low")), "low");
        assert_eq!(lower_effort(Some("max")), "high");
    }

    use super::*;

    #[test]
    fn the_json_object_is_found_inside_a_fence() {
        assert_eq!(
            json_object("```json\n{\"a\": {\"b\": 1}}\n```"),
            "{\"a\": {\"b\": 1}}"
        );
        assert_eq!(json_object(" {} "), "{}");
        assert_eq!(json_object(" nothing "), "nothing");
        let cfg = json_output_config(
            Some(json!({"effort": "medium"})),
            &json!({"type": "object"}),
        );
        assert_eq!(cfg["effort"], "medium");
        assert_eq!(cfg["format"]["type"], "json_schema");
    }

    fn request(model: &str) -> MessagesRequest {
        MessagesRequest {
            model: model.to_string(),
            max_tokens: 1024,
            system: vec![],
            messages: vec![],
            tools: None,
            cache_control: None,
            thinking: None,
            output_config: None,
            context_management: None,
            fallbacks: None,
            tool_choice: None,
            temperature: None,
            top_p: None,
            top_k: None,
        }
    }

    /// Every way a model id reaches a request: as the team saved it, and as
    /// Bedrock names it.
    fn ids_of(prefix: &str) -> Vec<String> {
        let base = if prefix.ends_with('-') {
            format!("{prefix}5")
        } else {
            prefix.to_string()
        };
        vec![
            base.clone(),
            format!("{base}-5"),
            format!("us.anthropic.{base}"),
            format!("global.anthropic.{base}-v1:0"),
            format!("{base}[1m]"),
        ]
    }

    #[test]
    fn no_model_in_the_table_is_sent_a_sampling_value_it_rejects() {
        use common::model_caps::{caps, table, Sampling};
        let all = SamplingWish {
            temperature: Some(0.0),
            top_p: Some(0.9),
            top_k: Some(5),
        };
        for row in table() {
            for id in ids_of(&row.prefix) {
                let c = caps(&id);
                // Through the builder: what the model takes of the wish.
                let mut r = request(&id);
                apply_sampling(&mut r, all);
                // Set directly, past the builder: the body still drops it.
                let mut direct = request(&id);
                direct.temperature = Some(0.0);
                direct.top_p = Some(0.9);
                direct.top_k = Some(5);
                for body in [
                    request_body(&r).unwrap(),
                    request_body(&direct).unwrap(),
                    bedrock_body(&r).unwrap(),
                    bedrock_body(&direct).unwrap(),
                ] {
                    for s in Sampling::ALL {
                        assert_eq!(
                            body.get(s.as_str()).is_some(),
                            c.accepts(s),
                            "{id}: {}",
                            s.as_str()
                        );
                    }
                }
            }
        }
        // The stop judge's model when a team picks Opus 4.8: no temperature.
        let j = json_request(
            "claude-opus-4-8",
            "s",
            "",
            "u",
            &json!({}),
            true,
            "high",
            100,
        );
        assert!(request_body(&j).unwrap().get("temperature").is_none());
        // A model that takes it still gets temperature 0.
        let j = json_request(
            "claude-haiku-4-5",
            "s",
            "",
            "u",
            &json!({}),
            true,
            "high",
            100,
        );
        assert_eq!(request_body(&j).unwrap()["temperature"], 0.0);
        // A model the table doesn't know gets none.
        let j = json_request(
            "claude-newmodel-9",
            "s",
            "",
            "u",
            &json!({}),
            true,
            "high",
            100,
        );
        assert!(request_body(&j).unwrap().get("temperature").is_none());
    }

    #[test]
    fn the_answer_now_turn_keeps_tools_declared_but_off() {
        let mut r = request("claude-opus-5-5");
        let plain = serde_json::to_value(&r).unwrap();
        assert!(plain.get("tool_choice").is_none());
        r.tool_choice = Some(json!({"type": "none"}));
        let v = serde_json::to_value(&r).unwrap();
        assert_eq!(v["tool_choice"], json!({"type": "none"}));
    }

    #[test]
    fn model_family_by_id() {
        for m in [
            "claude-opus-5-5",
            "claude-sonnet-5-5",
            "claude-fable-5-1",
            "claude-opus-5",
        ] {
            assert_eq!(ModelFamily::of(m), ModelFamily::AlwaysThinking, "{m}");
        }
        for m in ["claude-opus-4-8", "claude-sonnet-4-6", "claude-haiku-4-5"] {
            assert_eq!(ModelFamily::of(m), ModelFamily::Legacy, "{m}");
        }
    }

    #[test]
    fn legacy_models_keep_the_old_request_shape() {
        let mut r = request("claude-opus-4-8");
        apply_model_family(&mut r, None, true);
        let v = serde_json::to_value(&r).unwrap();
        for k in [
            "thinking",
            "output_config",
            "context_management",
            "fallbacks",
        ] {
            assert!(v.get(k).is_none(), "{k} must not be sent to a legacy model");
        }
        assert_eq!(beta_header(&r), BETA_PROMPT_CACHING);
    }

    #[test]
    fn thinking_models_get_adaptive_binding_effort_and_server_trimming() {
        let mut r = request("claude-opus-5-5");
        apply_model_family(&mut r, None, true);
        let v = serde_json::to_value(&r).unwrap();
        assert_eq!(v["thinking"]["type"], "adaptive");
        assert_eq!(
            v["thinking"]["block_binding"]["prefix_mismatch_behavior"],
            "drop_block"
        );
        assert_eq!(v["output_config"]["effort"], "high");
        let edit = &v["context_management"]["edits"][0];
        assert_eq!(edit["type"], "clear_tool_uses_20250919");
        // Clears happen in large batches, so the cache isn't re-written every turn.
        assert_eq!(edit["clear_at_least"]["type"], "input_tokens");
        assert!(edit["clear_at_least"]["value"].as_u64().unwrap() >= 20_000);
        assert!(edit["trigger"]["value"].as_u64().unwrap() >= 100_000);
        assert_eq!(v["fallbacks"], "default");
        assert!(v.get("temperature").is_none());
        let betas = beta_header(&r);
        for b in [
            BETA_THINKING_BINDING,
            BETA_CONTEXT_MANAGEMENT,
            BETA_FALLBACK_DEFAULT,
        ] {
            assert!(betas.contains(b), "missing beta {b}");
        }
    }

    #[test]
    fn one_shot_calls_skip_context_editing_and_honor_effort() {
        let mut r = request("claude-sonnet-5-5");
        apply_model_family(&mut r, Some("low"), false);
        assert!(r.context_management.is_none());
        assert_eq!(r.output_config.unwrap()["effort"], "low");
    }

    #[test]
    fn response_keeps_thinking_blocks_verbatim() {
        let raw = json!({
            "content": [
                {"type": "thinking", "thinking": "", "signature": "sig=="},
                {"type": "text", "text": "hi"},
                {"type": "tool_use", "id": "t1", "name": "read_file", "input": {"path": "a"}}
            ],
            "stop_reason": "tool_use",
            "usage": {"input_tokens": 1, "output_tokens": 1}
        });
        let resp: MessagesResponse = serde_json::from_value(raw.clone()).unwrap();
        // History echo is byte-identical, thinking signature included.
        assert_eq!(Value::Array(resp.content.clone()), raw["content"]);
        let blocks = resp.blocks();
        assert_eq!(blocks.len(), 2);
        assert!(matches!(blocks[1], ContentBlock::ToolUse { .. }));
        assert_eq!(extract_text(&blocks).unwrap(), "hi");
        assert!(resp.refusal().is_none());
    }

    /// A whole streamed reply: "hello", with every usage part.
    fn whole_reply() -> String {
        [
            json!({"type":"message_start","message":{"id":"m","type":"message","role":"assistant","model":"x","content":[],"stop_reason":null,
                "usage":{"input_tokens":7,"output_tokens":1,"cache_read_input_tokens":9000,"cache_creation_input_tokens":1200,
                "cache_creation":{"ephemeral_5m_input_tokens":1000,"ephemeral_1h_input_tokens":200}}}}),
            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hello"}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":300}}),
            json!({"type":"message_stop"}),
        ]
        .iter()
        .map(|e| format!("event: {}\ndata: {e}\n\n", e["type"].as_str().unwrap()))
        .collect()
    }

    /// A fake Messages endpoint: each request gets the next streamed body
    /// (the last repeats), and the connection closes after it.
    async fn sse_server(bodies: Vec<String>) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let mut n = 0;
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let body = bodies.get(n).or(bodies.last()).unwrap().clone();
                n += 1;
                let mut buf = vec![0u8; 1 << 16];
                let _ = sock.read(&mut buf).await;
                let head = "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n";
                let _ = sock.write_all(head.as_bytes()).await;
                let _ = sock.write_all(body.as_bytes()).await;
                let _ = sock.shutdown().await;
            }
        });
        format!("http://{addr}/v1/messages")
    }

    #[tokio::test]
    async fn a_broken_reply_retried_counts_both_attempts_in_the_run_and_the_team() {
        let broken = whole_reply()
            .split("event: content_block_stop")
            .next()
            .unwrap()
            .to_string();
        let url = sse_server(vec![broken, whole_reply()]).await;
        let (meter, calls) = common::usage::UsageMeter::memory("team-1");
        let client = AnthropicClient::new("k".into(), meter).at(&url);
        let mut usage = TokenUsage::default();
        let mut request = request("claude-opus-5-5");
        request.max_tokens = 100;
        // The worker's backoff waits 2s before the retry.
        let resp = send_request(&client, &request, &mut usage).await.unwrap();
        assert_eq!(resp.stop_reason.as_deref(), Some("end_turn"));
        let got = calls.lock().unwrap().clone();
        assert_eq!(got.len(), 2);
        assert!(got[0].estimated);
        // "hello" is 5 bytes: 2 tokens estimated.
        assert_eq!(got[0].usage.output, 2);
        let team_total: u64 = got.iter().map(|c| c.usage.total()).sum();
        assert_eq!(team_total, usage.total_tokens());
    }

    #[tokio::test]
    async fn each_response_reaches_the_run_and_the_team_counters_exactly_once() {
        let url = sse_server(vec![whole_reply()]).await;
        let (meter, calls) = common::usage::UsageMeter::memory("team-1");
        let client = AnthropicClient::new("k".into(), meter).at(&url);
        let mut usage = TokenUsage::default();
        common::usage::with_feature(common::usage::feature::RUN, async {
            for model in ["claude-opus-5-5", "claude-sonnet-5-5"] {
                let text = converse_simple(&client, model, "sys", "hi", &mut usage)
                    .await
                    .unwrap();
                assert_eq!(text, "hello");
            }
        })
        .await;
        let got = calls.lock().unwrap().clone();
        assert_eq!(got.len(), 2, "one team record per response");
        let team_total: u64 = got.iter().map(|c| c.usage.total()).sum();
        assert_eq!(team_total, usage.total_tokens());
        assert_eq!(usage.total_tokens(), 2 * (7 + 300 + 9000 + 1200));
        assert_eq!(usage.cache_write_1h_tokens, 400);
        let team_cost: f64 = got.iter().map(|c| c.usage.cost_usd(&c.model)).sum();
        assert!((team_cost - usage.cost_usd).abs() < 1e-12);
        assert!(got
            .iter()
            .all(|c| c.feature == "run" && c.team_id == "team-1"));
    }

    #[test]
    fn refusal_is_an_error_not_empty_text() {
        let resp: MessagesResponse = serde_json::from_value(json!({
            "content": [],
            "stop_reason": "refusal",
            "stop_details": {"type": "refusal", "category": "cyber"},
            "usage": {"input_tokens": 1, "output_tokens": 0}
        }))
        .unwrap();
        assert!(resp.refusal().unwrap().contains("cyber"));
    }
}

/// What a team is billed and what CoderHelm counts, reconciled end to end
/// on a fake Messages endpoint: a tool loop's every attempt (a broken one
/// retried included), parallel calls, the limit checked before each call,
/// and where the cache breakpoints go.
#[cfg(test)]
mod accounting_tests {
    use super::*;
    use common::model_retry::{ModelCallError, ModelErrorKind};
    use common::usage::{
        record_expression, CallRecord, LimitCheck, RecordedCall, UsageMeter, UsageTotals,
    };
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    fn sse(events: &[Value]) -> String {
        events
            .iter()
            .map(|e| format!("event: {}\ndata: {e}\n\n", e["type"].as_str().unwrap()))
            .collect()
    }

    fn start(input: u64, read: u64, w5: u64, w1: u64) -> Value {
        json!({"type":"message_start","message":{"id":"m","type":"message","role":"assistant","model":"x","content":[],"stop_reason":null,
            "usage":{"input_tokens":input,"output_tokens":1,"cache_read_input_tokens":read,"cache_creation_input_tokens":w5 + w1,
            "cache_creation":{"ephemeral_5m_input_tokens":w5,"ephemeral_1h_input_tokens":w1}}}})
    }

    /// A turn that calls `read_file` (stop reason `tool_use`).
    fn tool_turn(read: u64, write: u64) -> String {
        sse(&[
            start(5, read, write, 0),
            json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":format!("tu{read}"),"name":"read_file","input":{}}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"path\":\"a.rs\"}"}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":40}}),
            json!({"type":"message_stop"}),
        ])
    }

    /// The final answer.
    fn answer_turn(read: u64, write: u64) -> String {
        sse(&[
            start(3, read, write, 0),
            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"done"}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":120}}),
            json!({"type":"message_stop"}),
        ])
    }

    /// A fake endpoint that keeps every request body; each request gets the
    /// next reply (the last repeats).
    async fn server(replies: Vec<String>) -> (String, Arc<Mutex<Vec<Value>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let bodies = Arc::new(Mutex::new(Vec::new()));
        let seen = bodies.clone();
        tokio::spawn(async move {
            let mut n = 0;
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let reply = replies.get(n).or(replies.last()).unwrap().clone();
                n += 1;
                // Read the head, then the body by its length.
                let mut buf = Vec::new();
                let mut chunk = vec![0u8; 1 << 16];
                while let Ok(k) = sock.read(&mut chunk).await {
                    if k == 0 {
                        break;
                    }
                    buf.extend_from_slice(&chunk[..k]);
                    let text = String::from_utf8_lossy(&buf).to_string();
                    if let Some(h) = text.find("\r\n\r\n") {
                        let len = text[..h]
                            .lines()
                            .find_map(|l| {
                                let l = l.to_ascii_lowercase();
                                l.strip_prefix("content-length:")
                                    .and_then(|v| v.trim().parse::<usize>().ok())
                            })
                            .unwrap_or(0);
                        if buf.len() >= h + 4 + len {
                            if let Ok(v) = serde_json::from_slice::<Value>(&buf[h + 4..h + 4 + len])
                            {
                                seen.lock().unwrap().push(v);
                            }
                            break;
                        }
                    }
                }
                let head = "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n";
                let _ = sock.write_all(head.as_bytes()).await;
                let _ = sock.write_all(reply.as_bytes()).await;
                let _ = sock.shutdown().await;
            }
        });
        (format!("http://{addr}/v1/messages"), bodies)
    }

    struct Files;

    #[async_trait::async_trait]
    impl super::super::llm::ToolExecutor for Files {
        async fn execute(
            &self,
            _name: &str,
            _input: &Value,
        ) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
            Ok(json!("fn main() {}"))
        }
    }

    /// Every call is refused the way GitHub refused the incident's writes.
    struct Limited(std::sync::atomic::AtomicUsize);

    #[async_trait::async_trait]
    impl super::super::llm::ToolExecutor for Limited {
        async fn execute(
            &self,
            _name: &str,
            _input: &Value,
        ) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err("HTTP status client error (403 Forbidden) for url \
                 (https://api.github.com/repos/o/r/git/trees): API rate limit exceeded for \
                 installation ID 1."
                .into())
        }
    }

    /// Says how its call went, the way the build tools do.
    struct NotingFiles;

    #[async_trait::async_trait]
    impl super::super::llm::ToolExecutor for NotingFiles {
        async fn execute(
            &self,
            _name: &str,
            _input: &Value,
        ) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
            crate::agent::tool_outcome::note(common::agent_log::ToolOutcome::soft_fail(
                "no edits applied: 1 of 1 did not match",
            ));
            Ok(json!("NO edits applied to a.rs"))
        }
    }

    /// Records what the loop tells an observer about each call.
    #[derive(Default)]
    struct Ended(Mutex<Vec<(String, String, String)>>);

    impl super::super::llm::LoopObserver for Ended {
        fn on_tool_call(&self, _: &str, _: &Value, _: u64, _: bool) {}
        fn on_tool_ended(&self, call: &super::super::llm::ToolEnded<'_>) {
            self.0.lock().unwrap().push((
                call.tool_use_id.to_string(),
                call.started_at.to_string(),
                serde_json::to_string(call.outcome).unwrap(),
            ));
        }
    }

    async fn logged_loop(
        replies: Vec<String>,
        max_turns: usize,
        executor: &dyn super::super::llm::ToolExecutor,
        log: &mut Vec<Value>,
        observer: Option<&dyn super::super::llm::LoopObserver>,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let (url, _) = server(replies).await;
        let (meter, _) = UsageMeter::memory("team-1");
        let client = AnthropicClient::new("k".into(), meter).at(&url);
        let tools = crate::passes::review_agent::review_tools();
        let gate = common::agent_policy::Gate::new(
            Arc::new(common::agent_policy::store::MemStore::new()),
            common::agent_policy::GateCtx::new("t", common::agent_policy::Agent::Reviewer),
        )
        .offering(tools.iter().map(|t| t.name.clone()));
        let mut messages = vec![(
            "user".to_string(),
            vec![json!({"type":"text","text":"review"})],
        )];
        let mut usage = TokenUsage::default();
        converse_tool_loop(
            &client,
            "claude-opus-5-5",
            "You review code.",
            &mut messages,
            &tools,
            executor,
            &gate,
            &mut usage,
            max_turns,
            1024,
            None,
            None,
            observer,
            Some(log),
            super::super::llm::AnswerForm::Auto,
        )
        .await
        .map(|a| a.text)
    }

    fn roles(log: &[Value]) -> Vec<String> {
        log.iter()
            .map(|e| e["role"].as_str().unwrap_or("").to_string())
            .collect()
    }

    /// Every entry is timed and belongs to a call; each tool result has its
    /// id, start, duration, encoding and the outcome its tool noted; the
    /// observer gets the same id, start and outcome.
    #[tokio::test]
    async fn the_log_times_every_entry_and_keeps_tool_outcomes() {
        let mut log = Vec::new();
        let seen = Ended::default();
        let out = logged_loop(
            vec![tool_turn(0, 0), answer_turn(0, 0)],
            10,
            &NotingFiles,
            &mut log,
            Some(&seen),
        )
        .await
        .unwrap();
        assert_eq!(out, "done");
        assert_eq!(
            roles(&log),
            vec!["call_started", "assistant", "tool_results", "assistant"]
        );
        assert_eq!(log[0]["call"], 1);
        assert_eq!(log[0]["model"], "claude-opus-5-5");
        assert_eq!(log[0]["max_turns"], 10);
        for e in &log[1..] {
            assert_eq!(e["call"], 1, "{e}");
            assert!(e["started_at"].as_str().is_some(), "{e}");
        }
        for a in [&log[1], &log[3]] {
            let (start, end) = (
                a["started_at"].as_str().unwrap(),
                a["ended_at"].as_str().unwrap(),
            );
            assert!(start <= end);
        }
        assert_eq!(log[3]["stop_reason"], "end_turn");
        let r = &log[2]["content"][0];
        assert_eq!(r["tool_use_id"], "tu0");
        assert_eq!(r["tool"], "read_file");
        assert_eq!(r["content_encoding"], "json");
        assert!(r["duration_ms"].as_u64().is_some());
        assert!(r["started_at"].as_str().is_some());
        assert_eq!(r["outcome"]["status"], "soft_fail");
        assert_eq!(
            r["outcome"]["summary"],
            "no edits applied: 1 of 1 did not match"
        );
        assert!(r.get("is_error").is_none());
        let seen = seen.0.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].0, "tu0");
        assert_eq!(seen[0].1, r["started_at"].as_str().unwrap());
        assert!(seen[0].2.contains("soft_fail"));
    }

    /// A turn that calls `name` with `input` (raw JSON).
    fn named_turn(id: &str, name: &str, input: &str) -> String {
        sse(&[
            start(5, 0, 0, 0),
            json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":id,"name":name,"input":{}}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":input}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":40}}),
            json!({"type":"message_stop"}),
        ])
    }

    /// A call to another agent's tool name runs as the offered tool that
    /// does the same job, logged as that tool with the name the model used;
    /// a shell command that never runs here is answered with what to use,
    /// and the executor never sees it.
    #[tokio::test]
    async fn a_well_known_tool_name_runs_as_its_equivalent() {
        #[derive(Default)]
        struct Seen(Mutex<Vec<(String, Value)>>);
        #[async_trait::async_trait]
        impl super::super::llm::ToolExecutor for Seen {
            async fn execute(
                &self,
                name: &str,
                input: &Value,
            ) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
                self.0
                    .lock()
                    .unwrap()
                    .push((name.to_string(), input.clone()));
                Ok(json!("fn main() {}"))
            }
        }
        let seen = Seen::default();
        let mut log = Vec::new();
        logged_loop(
            vec![
                named_turn("tu1", "Read", r#"{"file_path": "./src/a.rs"}"#),
                named_turn("tu2", "bash", r#"{"command": "git push origin HEAD"}"#),
                answer_turn(0, 0),
            ],
            10,
            &seen,
            &mut log,
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            *seen.0.lock().unwrap(),
            vec![("read_file".to_string(), json!({"path": "src/a.rs"}))]
        );
        let results: Vec<&Value> = log
            .iter()
            .filter(|e| e["role"] == "tool_results")
            .flat_map(|e| e["content"].as_array().unwrap())
            .collect();
        assert_eq!(results[0]["tool"], "read_file");
        assert_eq!(results[0]["called_as"], "Read");
        assert_eq!(results[0]["input"], json!({"path": "src/a.rs"}));
        assert_eq!(results[1]["tool"], "bash");
        assert_eq!(results[1]["is_error"], true);
        assert_eq!(results[1]["outcome"]["status"], "refused");
        assert!(results[1]["content"]
            .as_str()
            .unwrap()
            .contains("CoderHelm pushes"));
    }

    /// A tool that says nothing is `ok`; a failed call is `error` with plain
    /// text content.
    #[tokio::test]
    async fn outcomes_default_from_how_the_call_returned() {
        let mut log = Vec::new();
        logged_loop(
            vec![tool_turn(0, 0), answer_turn(0, 0)],
            10,
            &Files,
            &mut log,
            None,
        )
        .await
        .unwrap();
        assert_eq!(log[2]["content"][0]["outcome"], json!({"status": "ok"}));

        struct Failing;
        #[async_trait::async_trait]
        impl super::super::llm::ToolExecutor for Failing {
            async fn execute(
                &self,
                _: &str,
                _: &Value,
            ) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
                Err("Missing path".into())
            }
        }
        let mut log = Vec::new();
        logged_loop(
            vec![tool_turn(0, 0), answer_turn(0, 0)],
            10,
            &Failing,
            &mut log,
            None,
        )
        .await
        .unwrap();
        let r = &log[2]["content"][0];
        assert_eq!(r["outcome"]["status"], "error");
        assert_eq!(r["is_error"], true);
        assert_eq!(r["content"], "Error: Missing path");
        assert_eq!(r["content_encoding"], "text");
    }

    /// A second call into the same log is call 2, with its own marker, so
    /// turns starting again at 1 are told apart.
    #[tokio::test]
    async fn a_second_call_is_marked_and_numbered() {
        let mut log = Vec::new();
        logged_loop(vec![answer_turn(0, 0)], 10, &Files, &mut log, None)
            .await
            .unwrap();
        logged_loop(vec![answer_turn(0, 0)], 10, &Files, &mut log, None)
            .await
            .unwrap();
        assert_eq!(
            roles(&log),
            vec!["call_started", "assistant", "call_started", "assistant"]
        );
        assert_eq!(log[2]["call"], 2);
        assert_eq!(log[3]["call"], 2);
        assert_eq!(log[3]["turn"], 1);
    }

    /// The notes the loop puts in the conversation are logged as
    /// `system_note` entries, in order, with their kind and text.
    #[tokio::test]
    async fn injected_notes_are_logged() {
        // The turn budget note: at turn max_turns - 2.
        let mut log = Vec::new();
        logged_loop(
            vec![tool_turn(0, 0), tool_turn(1, 0), answer_turn(0, 0)],
            4,
            &Files,
            &mut log,
            None,
        )
        .await
        .unwrap();
        let notes: Vec<&Value> = log.iter().filter(|e| e["role"] == "system_note").collect();
        assert_eq!(notes.len(), 1, "{log:?}");
        assert_eq!(notes[0]["kind"], "turn_budget");
        assert_eq!(notes[0]["turn"], 2);
        assert!(notes[0]["text"]
            .as_str()
            .unwrap()
            .contains("You have used 2 of 4 tool-use turns"));
        let at = log.iter().position(|e| e["role"] == "system_note").unwrap();
        assert_eq!(log[at + 1]["role"], "assistant");
        assert_eq!(log[at + 1]["turn"], 2);

        // Every step used: tools are off, answer now.
        let mut log = Vec::new();
        logged_loop(
            vec![tool_turn(0, 0), answer_turn(0, 0)],
            1,
            &Files,
            &mut log,
            None,
        )
        .await
        .unwrap();
        let note = log.iter().find(|e| e["role"] == "system_note").unwrap();
        assert_eq!(note["kind"], "tools_off");
        assert_eq!(note["text"], TOOLS_OFF_NOTE);
    }

    /// A tool call GitHub refused for its limit ends the loop with a pause
    /// (no more model turns, no more calls), and the model's last tool
    /// result says the run continues at the reset, not the raw 403.
    #[tokio::test]
    async fn a_rate_limited_tool_call_ends_the_loop_with_a_pause() {
        let (url, bodies) = server(vec![tool_turn(0, 100), answer_turn(0, 0)]).await;
        let (meter, _) = UsageMeter::memory("team-1");
        let client = AnthropicClient::new("k".into(), meter).at(&url);
        let tools = crate::passes::review_agent::review_tools();
        let gate = common::agent_policy::Gate::new(
            Arc::new(common::agent_policy::store::MemStore::new()),
            common::agent_policy::GateCtx::new("t", common::agent_policy::Agent::Reviewer),
        )
        .offering(tools.iter().map(|t| t.name.clone()));
        let mut messages = vec![(
            "user".to_string(),
            vec![json!({"type":"text","text":"fix it"})],
        )];
        let ex = Limited(Default::default());
        let mut usage = TokenUsage::default();
        let out = converse_tool_loop(
            &client,
            "claude-opus-5-5",
            "You write code.",
            &mut messages,
            &tools,
            &ex,
            &gate,
            &mut usage,
            10,
            1024,
            None,
            None,
            None,
            None,
            super::super::llm::AnswerForm::Auto,
        )
        .await;
        let err = out.expect_err("the loop pauses");
        let paused = err
            .downcast_ref::<crate::clients::github::GitHubPaused>()
            .expect("a typed pause");
        assert_eq!(paused.cause, common::github_wait::Cause::RateLimit);
        assert_eq!(ex.0.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(bodies.lock().unwrap().len(), 1, "no model turn after it");
        let last = &messages.last().unwrap().1[0];
        let said = last["content"].as_str().unwrap();
        assert!(
            said.starts_with("GitHub's rate limit is reached; the run will pause and continue at"),
            "{said}"
        );
        assert!(said.contains("Do not retry"));
        assert!(!said.contains("403"));
    }

    async fn run_loop(
        client: &AnthropicClient,
        tools: &[ToolDefinition],
        usage: &mut TokenUsage,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let gate = common::agent_policy::Gate::new(
            Arc::new(common::agent_policy::store::MemStore::new()),
            common::agent_policy::GateCtx::new("t", common::agent_policy::Agent::Reviewer),
        )
        .offering(tools.iter().map(|t| t.name.clone()));
        let mut messages = vec![(
            "user".to_string(),
            vec![json!({"type":"text","text":"review"})],
        )];
        converse_tool_loop(
            client,
            "claude-opus-5-5",
            "You review code.",
            &mut messages,
            tools,
            &Files,
            &gate,
            usage,
            10,
            1024,
            None,
            None,
            None,
            None,
            super::super::llm::AnswerForm::Auto,
        )
        .await
        .map(|a| a.text)
    }

    /// A model writing the lines of one merge hunk, as `pr`'s hunk merge
    /// asks: no tools, one turn, an answer used whole or not at all.
    async fn whole_answer(
        replies: Vec<String>,
    ) -> (
        Result<Answer, Box<dyn std::error::Error + Send + Sync>>,
        usize,
    ) {
        let (url, bodies) = server(replies).await;
        let (meter, _) = UsageMeter::memory("team-1");
        let client = AnthropicClient::new("k".into(), meter).at(&url);
        let gate = common::agent_policy::Gate::new(
            Arc::new(common::agent_policy::store::MemStore::new()),
            common::agent_policy::GateCtx::new("t", common::agent_policy::Agent::Coder),
        );
        let mut messages = vec![(
            "user".to_string(),
            vec![json!({"type":"text","text":"merge this hunk"})],
        )];
        let mut usage = TokenUsage::default();
        let out = converse_tool_loop(
            &client,
            "claude-opus-5-5",
            "You resolve one merge conflict.",
            &mut messages,
            &[],
            &Files,
            &gate,
            &mut usage,
            1,
            64,
            None,
            None,
            None,
            None,
            super::super::llm::AnswerForm::Whole,
        )
        .await;
        let asked = bodies.lock().unwrap().len();
        (out, asked)
    }

    /// A reply of `text` that stopped for `stop`.
    fn text_turn(text: &str, stop: &str) -> String {
        let mut events = vec![start(900, 0, 0, 0)];
        if !text.is_empty() {
            events.extend([
                json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
                json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":text}}),
                json!({"type":"content_block_stop","index":0}),
            ]);
        }
        events.extend([
            json!({"type":"message_delta","delta":{"stop_reason":stop},"usage":{"output_tokens":64}}),
            json!({"type":"message_stop"}),
        ]);
        sse(&events)
    }

    /// The stop reason reaches the caller as a value, for every word the
    /// API has for it.
    #[test]
    fn the_stop_reason_is_a_typed_value() {
        for (raw, typed, cut) in [
            ("end_turn", StopReason::EndTurn, false),
            ("max_tokens", StopReason::MaxTokens, true),
            ("stop_sequence", StopReason::StopSequence, false),
            ("tool_use", StopReason::ToolUse, false),
            ("pause_turn", StopReason::PauseTurn, false),
            ("refusal", StopReason::Refusal, false),
            (
                "model_context_window_exceeded",
                StopReason::ContextWindow,
                true,
            ),
            ("schema_enforcement_failed", StopReason::SchemaFailed, false),
            ("something_new", StopReason::Unknown, false),
        ] {
            assert_eq!(StopReason::of(Some(raw)), typed, "{raw}");
            assert_eq!(typed.cut(), cut, "{raw}");
        }
        assert_eq!(StopReason::of(None), StopReason::Unknown);
        // A response carries it from the API's own field.
        let cut: MessagesResponse = serde_json::from_value(json!({
            "content": [], "stop_reason": "max_tokens",
            "usage": {"input_tokens": 1, "output_tokens": 1}
        }))
        .unwrap();
        assert_eq!(cut.stop(), StopReason::MaxTokens);
    }

    /// A loop's answer says why its last reply stopped, and an answer that
    /// must be whole comes back cut after one request: never taken again,
    /// never continued, whatever it had written.
    #[tokio::test]
    async fn a_whole_answer_cut_at_the_output_limit_comes_back_typed_after_one_request() {
        let (out, asked) = whole_answer(vec![text_turn("line one\nline tw", "max_tokens")]).await;
        let answer = out.expect("an answer, typed");
        assert_eq!(answer.stop, StopReason::MaxTokens);
        assert!(answer.stop.cut());
        assert_eq!(answer.text, "line one\nline tw");
        assert_eq!(asked, 1, "a cut whole answer was asked for again");

        // One that only thought to the limit wrote nothing: still one
        // request, still cut.
        let (out, asked) = whole_answer(vec![text_turn("", "max_tokens")]).await;
        let answer = out.expect("an answer, typed");
        assert_eq!(
            (answer.text.as_str(), answer.stop),
            ("", StopReason::MaxTokens)
        );
        assert_eq!(asked, 1);

        // A finished reply is whole.
        let (out, asked) = whole_answer(vec![text_turn("line one\n", "end_turn")]).await;
        let answer = out.expect("an answer");
        assert_eq!(answer.stop, StopReason::EndTurn);
        assert!(!answer.stop.cut());
        assert_eq!((answer.text.as_str(), asked), ("line one\n", 1));
    }

    /// The analytics month item after these calls: each record's ADD
    /// expression applied, as DynamoDB would.
    fn month_item(
        recs: &[RecordedCall],
    ) -> HashMap<String, aws_sdk_dynamodb::types::AttributeValue> {
        let mut item: HashMap<String, f64> = HashMap::new();
        for r in recs {
            let rec = CallRecord {
                call_id: r.call_id.clone(),
                team_id: r.team_id.clone(),
                at_ms: 0,
                feature: r.feature.clone(),
                model: r.model.clone(),
                billed_to: r.billed_to,
                estimated: r.estimated,
                usage: r.usage,
                tag: String::new(),
                run_id: String::new(),
                subject: String::new(),
            };
            let (expr, names, values) = record_expression(&rec, false);
            for part in expr.trim_start_matches("ADD ").split(", ") {
                let (n, v) = part.split_once(' ').unwrap();
                let v: f64 = values[v].as_n().unwrap().parse().unwrap();
                *item.entry(names[n].clone()).or_default() += v;
            }
        }
        item.into_iter()
            .map(|(k, v)| (k, aws_sdk_dynamodb::types::AttributeValue::N(v.to_string())))
            .collect()
    }

    #[tokio::test]
    async fn a_runs_totals_equal_the_teams_counters_call_for_call() {
        // Turn 1: a tool call; turn 2 breaks off mid-reply and is sent
        // again (both attempts billed); turn 3 answers.
        let broken = tool_turn(20_000, 2_000)
            .split("event: content_block_stop")
            .next()
            .unwrap()
            .to_string();
        let (url, _) = server(vec![
            tool_turn(0, 12_000),
            broken,
            tool_turn(12_000, 900),
            answer_turn(12_900, 300),
        ])
        .await;
        let (meter, calls) = UsageMeter::memory("team-1");
        let client = AnthropicClient::new("k".into(), meter).at(&url);
        let mut run = TokenUsage::default();
        let tools = crate::passes::review_agent::review_tools();
        let text = common::usage::with_feature(
            common::usage::feature::REVIEW,
            run_loop(&client, &tools, &mut run),
        )
        .await
        .unwrap();
        assert_eq!(text, "done");
        let recs = calls.lock().unwrap().clone();
        assert_eq!(recs.len(), 4, "every attempt is a recorded call");
        assert_eq!(recs.iter().filter(|r| r.estimated).count(), 1);
        // The run's own totals (what the run item stores) ...
        let sum = |f: fn(&RecordedCall) -> u64| recs.iter().map(f).sum::<u64>();
        assert_eq!(run.input_tokens, sum(|r| r.usage.uncached_input));
        assert_eq!(run.cache_read_tokens, sum(|r| r.usage.cache_read));
        assert_eq!(run.cache_write_tokens, sum(|r| r.usage.cache_write()));
        assert_eq!(run.output_tokens, sum(|r| r.usage.output));
        // ... equal the team's month counters, part by part, and the
        // feature and model breakdowns add up to the same totals.
        let item = month_item(&recs);
        let month = UsageTotals::from_item(Some(&item));
        assert_eq!(month.tokens_in_uncached, run.input_tokens);
        assert_eq!(month.cache_read, run.cache_read_tokens);
        assert_eq!(month.cache_write, run.cache_write_tokens);
        assert_eq!(month.tokens_out, run.output_tokens);
        let by_feature = common::usage::feature_totals(Some(&item));
        assert_eq!(by_feature.len(), 1);
        assert_eq!(by_feature[0].0, "review");
        assert_eq!(by_feature[0].1, month);
        let n = |k: &str| item[k].as_n().unwrap().parse::<f64>().unwrap();
        assert!((n("total_cost_usd") - run.cost_usd).abs() < 1e-6);
        assert!((n("feature#review#cost_usd") - run.cost_usd).abs() < 1e-6);
        assert!((n("model#claude-opus-5-5#cost_usd") - run.cost_usd).abs() < 1e-6);
        assert_eq!(n("model_calls") as usize, recs.len());
        assert_eq!(
            n("feature#review#cache_write_5m") + n("feature#review#cache_write_1h"),
            n("feature#review#cache_write")
        );
        // Cache reads are never input and writes never reads: each part at
        // its own Opus 5.5 rate, once.
        let want = (run.input_tokens as f64 * 4.0
            + run.cache_read_tokens as f64 * 0.20
            + run.cache_write_tokens as f64 * 5.0
            + run.output_tokens as f64 * 20.0)
            / 1e6;
        assert!(
            (run.cost_usd - want).abs() < 1e-9,
            "{} vs {want}",
            run.cost_usd
        );
    }

    #[tokio::test]
    async fn an_api_error_keeps_its_kind_for_the_caller() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = vec![0u8; 1 << 16];
                let _ = sock.read(&mut buf).await;
                let body = r#"{"type":"error","error":{"type":"permission_error","message":"no"}}"#;
                let head = format!(
                    "HTTP/1.1 403 Forbidden\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    body.len()
                );
                let _ = sock.write_all(head.as_bytes()).await;
                let _ = sock.write_all(body.as_bytes()).await;
                let _ = sock.shutdown().await;
            }
        });
        let (meter, calls) = UsageMeter::memory("team-1");
        let client =
            AnthropicClient::new("k".into(), meter).at(&format!("http://{addr}/v1/messages"));
        let err = converse_simple(
            &client,
            "claude-opus-5-5",
            "s",
            "u",
            &mut TokenUsage::default(),
        )
        .await
        .unwrap_err();
        // Found by the callers that decide retry vs give up by kind.
        let m = err
            .downcast_ref::<common::model_retry::ModelCallError>()
            .expect("the failure itself, boxed once");
        assert_eq!(m.kind, common::model_retry::ModelErrorKind::Status(403));
        assert!(
            calls.lock().unwrap().is_empty(),
            "a refused request is not billed"
        );
    }

    /// A key that can't use the recommended model: a role that follows it
    /// runs the call on the model before it, and the answer comes back.
    #[tokio::test]
    async fn a_refused_recommended_model_runs_on_the_one_before_it() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let asked = Arc::new(Mutex::new(Vec::<String>::new()));
        let seen = asked.clone();
        let ok = answer_turn(0, 0);
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = Vec::new();
                let mut chunk = vec![0u8; 1 << 16];
                let model = loop {
                    let Ok(k) = sock.read(&mut chunk).await else {
                        break String::new();
                    };
                    if k == 0 {
                        break String::new();
                    }
                    buf.extend_from_slice(&chunk[..k]);
                    let text = String::from_utf8_lossy(&buf).to_string();
                    if let Some(i) = text.find("\"model\":\"") {
                        let rest = &text[i + 9..];
                        if let Some(j) = rest.find('"') {
                            break rest[..j].to_string();
                        }
                    }
                };
                seen.lock().unwrap().push(model.clone());
                if model == "claude-opus-5-6" {
                    let body = r#"{"type":"error","error":{"type":"not_found_error","message":"model: claude-opus-5-6"}}"#;
                    let head = format!(
                        "HTTP/1.1 404 Not Found\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = sock.write_all(head.as_bytes()).await;
                    let _ = sock.write_all(body.as_bytes()).await;
                } else {
                    let head = "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n";
                    let _ = sock.write_all(head.as_bytes()).await;
                    let _ = sock.write_all(ok.as_bytes()).await;
                }
                let _ = sock.shutdown().await;
            }
        });
        let url = format!("http://{addr}/v1/messages");
        let fallbacks = vec![("claude-opus-5-6".to_string(), "claude-opus-5-5".to_string())];
        let (meter, _) = UsageMeter::memory("team-1");
        let client = AnthropicClient::new("k".into(), meter)
            .at(&url)
            .with_model_fallbacks(fallbacks);
        let text = converse_simple(
            &client,
            "claude-opus-5-6",
            "s",
            "u",
            &mut TokenUsage::default(),
        )
        .await
        .unwrap();
        assert_eq!(text, "done");
        assert_eq!(
            *asked.lock().unwrap(),
            vec!["claude-opus-5-6".to_string(), "claude-opus-5-5".to_string()]
        );
        // A model a person picked has no fall back: its refusal stands.
        let (meter, _) = UsageMeter::memory("team-1");
        let picked = AnthropicClient::new("k".into(), meter).at(&url);
        assert!(converse_simple(
            &picked,
            "claude-opus-5-6",
            "s",
            "u",
            &mut TokenUsage::default()
        )
        .await
        .is_err());
    }

    #[tokio::test]
    async fn parallel_calls_are_each_counted_once() {
        let (url, _) = server(vec![answer_turn(0, 1_500)]).await;
        let (meter, calls) = UsageMeter::memory("team-1");
        let client = AnthropicClient::new("k".into(), meter).at(&url);
        let (mut a, mut b, mut c) = Default::default();
        let (ra, rb, rc) = tokio::join!(
            converse_simple(&client, "claude-sonnet-5-5", "s", "a", &mut a),
            converse_simple(&client, "claude-sonnet-5-5", "s", "b", &mut b),
            converse_simple(&client, "claude-sonnet-5-5", "s", "c", &mut c),
        );
        assert!(ra.is_ok() && rb.is_ok() && rc.is_ok());
        let recs = calls.lock().unwrap().clone();
        assert_eq!(recs.len(), 3);
        let team: u64 = recs.iter().map(|r| r.usage.total()).sum();
        let runs: TokenUsage = [a, b, c].iter().fold(TokenUsage::default(), |mut t, u| {
            t.merge(u);
            t
        });
        assert_eq!(team, runs.total_tokens());
    }

    /// A limit on everything the team has spent so far in this meter.
    struct Spent {
        calls: Arc<Mutex<Vec<RecordedCall>>>,
        max: u64,
    }

    #[async_trait::async_trait]
    impl LimitCheck for Spent {
        async fn reached(&self, _team: &str) -> Option<String> {
            let used: u64 = self
                .calls
                .lock()
                .unwrap()
                .iter()
                .map(|c| c.usage.total())
                .sum();
            (used >= self.max)
                .then(|| format!("Monthly token limit reached ({used} of {})", self.max))
        }
    }

    #[tokio::test]
    async fn a_runaway_loop_stops_at_the_limit_one_call_past_it_at_most() {
        // A loop that would call tools forever (10 turns).
        let (url, bodies) = server(vec![tool_turn(10_000, 500)]).await;
        let (meter, calls) = UsageMeter::memory("team-1");
        // Each turn is 10_000 + 500 + 5 + 40 = 10_545 tokens.
        let meter = meter.with_limits(Arc::new(Spent {
            calls: calls.clone(),
            max: 15_000,
        }));
        let client = AnthropicClient::new("k".into(), meter).at(&url);
        let mut run = TokenUsage::default();
        let tools = crate::passes::review_agent::review_tools();
        let err = run_loop(&client, &tools, &mut run).await.unwrap_err();
        let e = common::model_retry::model_error(err.as_ref())
            .unwrap_or_else(|| panic!("a model call error: {err}"));
        assert_eq!(e.kind, common::model_retry::ModelErrorKind::LimitReached);
        assert!(!e.is_transient(), "never retried");
        // Call 1 (10.5K) was under the limit, call 2 crossed it, call 3 was
        // never sent.
        assert_eq!(bodies.lock().unwrap().len(), 2);
        assert_eq!(calls.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn the_conversation_tail_is_cached_only_when_another_turn_can_read_it() {
        let (url, bodies) = server(vec![tool_turn(0, 4_000), answer_turn(4_000, 100)]).await;
        let (meter, _) = UsageMeter::memory("team-1");
        let client = AnthropicClient::new("k".into(), meter).at(&url);
        let tools = crate::passes::review_agent::review_tools();
        run_loop(&client, &tools, &mut TokenUsage::default())
            .await
            .unwrap();
        // A loop with tools: the tail breakpoint on every turn, after the
        // tools and system ones, which are the same bytes on every turn.
        let b = bodies.lock().unwrap().clone();
        assert_eq!(b.len(), 2);
        for body in &b {
            assert_eq!(body["cache_control"]["type"], "ephemeral");
            assert_eq!(body["system"][0]["cache_control"]["type"], "ephemeral");
            let tools = body["tools"].as_array().unwrap();
            assert!(tools.last().unwrap().get("cache_control").is_some());
            assert_eq!(
                tools
                    .iter()
                    .filter(|t| t.get("cache_control").is_some())
                    .count(),
                1
            );
        }
        assert_eq!(
            b[0]["tools"], b[1]["tools"],
            "tool order is the same on every turn"
        );
        assert_eq!(b[0]["system"], b[1]["system"]);
        // A one-shot loop (no tools): its only call is its last, so its
        // unique tail is not written to the cache; the system prompt still is.
        let (url, bodies) = server(vec![answer_turn(0, 100)]).await;
        let (meter, _) = UsageMeter::memory("team-1");
        let client = AnthropicClient::new("k".into(), meter).at(&url);
        run_loop(&client, &[], &mut TokenUsage::default())
            .await
            .unwrap();
        let b = bodies.lock().unwrap().clone();
        assert_eq!(b.len(), 1);
        assert!(b[0].get("cache_control").is_none(), "{}", b[0]);
        assert_eq!(b[0]["system"][0]["cache_control"]["type"], "ephemeral");
    }

    /// Runs a command for a moment, and counts its calls.
    #[derive(Default)]
    struct Command(std::sync::atomic::AtomicUsize);

    #[async_trait::async_trait]
    impl super::super::llm::ToolExecutor for Command {
        async fn execute(
            &self,
            _name: &str,
            _input: &Value,
        ) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            Ok(json!("all tests pass"))
        }
    }

    type Said = Result<String, Box<dyn std::error::Error + Send + Sync>>;
    type Talk = Vec<(String, Vec<Value>)>;

    /// One coder's loop with `run_checks`, held to so many turns and output
    /// tokens, where a command is slow after a millisecond: what it came to,
    /// the conversation it left, and the requests it sent.
    async fn coder_loop(
        model: &str,
        (max_turns, max_tokens): (usize, i32),
        replies: Vec<String>,
        executor: &Command,
    ) -> (Said, Talk, Vec<Value>, TokenUsage) {
        let (url, bodies) = server(replies).await;
        let (meter, _) = UsageMeter::memory("team-1");
        let client = AnthropicClient::new("k".into(), meter).at(&url);
        let tools = vec![ToolDefinition {
            name: "run_checks".into(),
            description: "Runs the checks.".into(),
            input_schema: json!({"type": "object", "properties": {}}),
        }];
        let gate = common::agent_policy::Gate::new(
            Arc::new(common::agent_policy::store::MemStore::new()),
            common::agent_policy::GateCtx::new("t", common::agent_policy::Agent::Coder),
        )
        .offering(tools.iter().map(|t| t.name.clone()));
        let mut messages = vec![(
            "user".to_string(),
            vec![json!({"type":"text","text":"build it"})],
        )];
        let mut usage = TokenUsage::default();
        let out = SLOW_AFTER_MS
            .scope(
                1,
                converse_tool_loop(
                    &client,
                    model,
                    "You write code.",
                    &mut messages,
                    &tools,
                    executor,
                    &gate,
                    &mut usage,
                    max_turns,
                    max_tokens,
                    None,
                    None,
                    None,
                    None,
                    super::super::llm::AnswerForm::Auto,
                ),
            )
            .await
            .map(|a| a.text);
        let sent = bodies.lock().unwrap().clone();
        (out, messages, sent, usage)
    }

    fn sent_roles(body: &Value) -> Vec<&str> {
        body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["role"].as_str().unwrap())
            .collect()
    }

    fn check_turn(id: &str) -> String {
        named_turn(id, "run_checks", "{}")
    }

    /// The note goes right after the results of the slow command and before
    /// the model's next turn, stays where it was put, and isn't said again
    /// within the minute.
    #[tokio::test]
    async fn a_slow_command_is_answered_with_the_note_once_a_minute() {
        let (out, _, sent, _) = coder_loop(
            "claude-opus-5-6",
            (10, 1024),
            vec![
                check_turn("a"),
                check_turn("b"),
                text_turn("done", "end_turn"),
            ],
            &Command::default(),
        )
        .await;
        assert_eq!(out.unwrap(), "done");
        assert_eq!(sent.len(), 3);
        assert_eq!(sent_roles(&sent[0]), ["user"]);
        assert_eq!(
            sent_roles(&sent[1]),
            ["user", "assistant", "user", "system"]
        );
        let results = sent[1]["messages"][2].to_string();
        assert!(results.contains("tool_result"), "{results}");
        let note = &sent[1]["messages"][3];
        assert_eq!(note["content"][0]["text"], SLOW_COMMAND_NOTE);
        // A second slow command in the same minute: the first note is still
        // where it was, and there is no other.
        assert_eq!(
            sent_roles(&sent[2]),
            ["user", "assistant", "user", "system", "assistant", "user"]
        );
        assert_eq!(&sent[2]["messages"][3], note);
        // Everything sent before is sent again as it was: only added to.
        assert_eq!(sent[1]["system"], sent[2]["system"]);
    }

    #[tokio::test]
    async fn a_model_whose_guide_has_no_such_note_is_never_sent_it() {
        for model in ["claude-opus-5-5", "claude-sonnet-5-6", "claude-haiku-4-5"] {
            let (out, _, sent, _) = coder_loop(
                model,
                (10, 1024),
                vec![check_turn("a"), text_turn("done", "end_turn")],
                &Command::default(),
            )
            .await;
            assert!(out.is_ok(), "{model}");
            assert_eq!(
                sent_roles(&sent[1]),
                ["user", "assistant", "user"],
                "{model}"
            );
        }
    }

    #[test]
    fn a_command_is_slow_after_fifteen_seconds_and_told_once_a_minute() {
        let slow = |tool: &str, ms| wants_slow_note("claude-opus-5-6", tool, ms);
        for tool in ["bash", "run_checks", "run_codegen"] {
            assert!(!slow(tool, 15_000), "{tool}");
            assert!(slow(tool, 15_001), "{tool}");
        }
        assert!(!slow("search_code", 60_000), "not a command");
        let t0 = std::time::Instant::now();
        let at = |s| t0 + std::time::Duration::from_secs(s);
        let mut n = SlowNotes::default();
        assert!(!n.take(at(0)), "nothing was slow");
        n.due = true;
        assert!(n.take(at(1)));
        assert!(!n.take(at(90)), "one slow command, one note");
        n.due = true;
        assert!(n.take(at(91)));
        n.due = true;
        assert!(!n.take(at(150)), "within the minute");
        assert!(!n.take(at(200)), "and not kept for later");
        n.due = true;
        assert!(n.take(at(201)));
    }

    /// A request that failed or was refused leaves no note at the end of the
    /// conversation: the caller's next message is a user's, and the API
    /// refuses one right after a system message.
    #[tokio::test]
    async fn a_failed_turn_leaves_a_conversation_that_can_go_on() {
        let (out, messages, sent, _) = coder_loop(
            "claude-opus-5-6",
            (10, 1024),
            vec![check_turn("a"), text_turn("", "refusal")],
            &Command::default(),
        )
        .await;
        assert!(out.is_err());
        assert_eq!(sent_roles(&sent[1]).last(), Some(&"system"));
        assert_eq!(messages.last().unwrap().0, "user");
    }

    /// A turn that only thought to its limit after a slow command: the note
    /// that asks for less joins the results, and whatever the next turn adds
    /// goes before the system message, which must stay last.
    #[tokio::test]
    async fn a_cut_turn_after_the_note_adds_nothing_behind_it() {
        let (out, _, sent, _) = coder_loop(
            "claude-opus-5-6",
            (5, 1024),
            vec![
                check_turn("a"),
                text_turn("", "max_tokens"),
                text_turn("done", "end_turn"),
            ],
            &Command::default(),
        )
        .await;
        assert_eq!(out.unwrap(), "done");
        assert_eq!(
            sent_roles(&sent[2]),
            ["user", "assistant", "user", "user", "system"],
            "the note on turns left goes before it"
        );
        let told = sent[2]["messages"].to_string();
        assert_eq!(told.matches("One of your commands was slow").count(), 1);
    }

    /// The API's own words for a reply that broke its schema: its tool call
    /// never runs, it is in no later request, and its tokens are counted.
    #[tokio::test]
    async fn a_reply_that_failed_its_schema_runs_no_tool_and_leaves_no_trace() {
        let broken = check_turn("broken").replace(
            "\"stop_reason\":\"tool_use\"",
            "\"stop_reason\":\"schema_enforcement_failed\"",
        );
        assert!(broken.contains("schema_enforcement_failed"));
        let ran = Command::default();
        let (out, messages, sent, usage) = coder_loop(
            "claude-opus-5-5",
            (10, 1024),
            vec![broken.clone(), text_turn("done", "end_turn")],
            &ran,
        )
        .await;
        assert_eq!(out.unwrap(), "done");
        assert_eq!(ran.0.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[0], sent[1], "asked again as it was");
        assert!(!serde_json::to_string(&messages).unwrap().contains("broken"));
        assert_eq!(usage.output_tokens, 40 + 64);

        // Every time: an error with its kind, after a bounded number.
        let (out, _, sent, _) = coder_loop("claude-opus-5-5", (10, 1024), vec![broken], &ran).await;
        let e = out.unwrap_err();
        let e = e.downcast_ref::<ModelCallError>().expect("a typed error");
        assert_eq!(e.kind, ModelErrorKind::BadOutput);
        assert_eq!(sent.len(), common::model_stream::SCHEMA_RETRIES + 1);
        assert_eq!(ran.0.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    async fn json_answer(replies: Vec<String>) -> Result<Value, ModelErrorKind> {
        let (url, _) = server(replies).await;
        let (meter, _) = UsageMeter::memory("team-1");
        let client = AnthropicClient::new("k".into(), meter).at(&url);
        let schema = json!({"type": "object", "properties": {"ok": {"type": "boolean"}},
            "required": ["ok"], "additionalProperties": false});
        converse_json(
            &client,
            "claude-opus-5-6",
            "Judge.",
            "Is it?",
            &schema,
            true,
            "high",
            1024,
            &mut TokenUsage::default(),
        )
        .await
        .map_err(|e| e.downcast_ref::<ModelCallError>().expect("typed").kind)
    }

    /// A structured answer is read from the last text of a finished reply.
    #[tokio::test]
    async fn a_structured_answer_is_the_last_text_of_a_whole_reply() {
        let block = |i: u8, t: &str| {
            [
                json!({"type":"content_block_start","index":i,"content_block":{"type":"text","text":""}}),
                json!({"type":"content_block_delta","index":i,"delta":{"type":"text_delta","text":t}}),
                json!({"type":"content_block_stop","index":i}),
            ]
        };
        let mut events = vec![start(9, 0, 0, 0)];
        events.extend(block(0, "First thought: {\"ok\": false}"));
        events.extend(block(1, "{\"ok\": true}"));
        events.extend([
            json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":9}}),
            json!({"type":"message_stop"}),
        ]);
        assert_eq!(
            json_answer(vec![sse(&events)]).await,
            Ok(json!({"ok": true}))
        );
        // Cut by either limit: an error, though what is there would parse.
        for cut in ["max_tokens", "model_context_window_exceeded"] {
            assert_eq!(
                json_answer(vec![text_turn("{\"ok\": true}", cut)]).await,
                Err(ModelErrorKind::Truncated),
                "{cut}"
            );
        }
        assert_eq!(
            json_answer(vec![text_turn(
                "{\"ok\": true}",
                "schema_enforcement_failed"
            )])
            .await,
            Err(ModelErrorKind::BadOutput)
        );
    }

    /// The limit asked for is the one the model accepts, streamed.
    #[tokio::test]
    async fn a_long_reply_is_asked_for_up_to_what_the_model_accepts() {
        for (model, sent) in [
            ("claude-opus-5-6", 128_000),
            ("claude-opus-5-5", 128_000),
            ("claude-sonnet-4-5", 64_000),
            ("claude-opus-4-1", 32_000),
        ] {
            let (_, _, bodies, _) = coder_loop(
                model,
                (10, 256_000),
                vec![text_turn("done", "end_turn")],
                &Command::default(),
            )
            .await;
            assert_eq!(bodies[0]["max_tokens"], sent, "{model}");
            assert_eq!(bodies[0]["stream"], true, "{model}");
        }
        // Bedrock's request is held to the same limit.
        let mut r = tool_loop_request("claude-opus-4-1", 128_000, "s", &[], &[], false, None);
        assert_eq!(request_body(&r).unwrap()["max_tokens"], 32_000);
        r.max_tokens = 1_000;
        assert_eq!(request_body(&r).unwrap()["max_tokens"], 1_000);
    }

    #[test]
    fn a_turn_asks_for_what_can_be_written_before_the_step_ends() {
        let left = |s| Some(std::time::Duration::from_secs(s));
        assert_eq!(turn_limit(128_000, None), 128_000);
        assert_eq!(turn_limit(128_000, left(3_600)), 128_000);
        // A whole 15 minute step: 13 minutes of writing.
        assert_eq!(turn_limit(128_000, left(900)), 46_800);
        // Never under what every loop had.
        assert_eq!(turn_limit(128_000, left(130)), 16_384);
        assert_eq!(turn_limit(128_000, left(0)), 16_384);
        // Nor over what the loop asked for.
        assert_eq!(turn_limit(8_192, left(900)), 8_192);
    }

    /// A long reply is never cut for being long, only for going silent.
    #[tokio::test]
    async fn a_reply_may_take_long_but_not_be_silent() {
        use tokio::io::AsyncWriteExt;
        let ms = std::time::Duration::from_millis;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        tokio::spawn(async move {
            for pings in [8, 1] {
                let (mut sock, _) = listener.accept().await.unwrap();
                tokio::spawn(async move {
                    let _ = sock
                        .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 8\r\n\r\n")
                        .await;
                    for _ in 0..pings {
                        let _ = sock.write_all(b"p").await;
                        tokio::time::sleep(ms(150)).await;
                    }
                    tokio::time::sleep(ms(5_000)).await;
                });
            }
        });
        let http = http_client(ms(1_000), ms(600));
        let long = http.get(&url).send().await.unwrap().text().await;
        assert_eq!(long.unwrap(), "pppppppp", "twice the silence allowed");
        let silent = http.get(&url).send().await.unwrap().text().await;
        assert!(silent.is_err());
    }
}

#[cfg(test)]
mod shared_prefix_tests {
    use super::*;

    fn tool(name: &str) -> ToolDefinition {
        ToolDefinition {
            name: name.into(),
            description: format!("{name} a file"),
            input_schema: json!({"type": "object", "properties": {"path": {"type": "string"}}}),
        }
    }

    /// Every pass of a run (first implement, a review fix, a CI fix) opens
    /// with the same tools and the same coder prompt; only the pass's own
    /// sections and its first message differ. The bytes up to the shared
    /// prefix's breakpoint must be identical, or each pass writes its
    /// opener to the cache again.
    #[test]
    fn the_shared_prefix_is_the_same_bytes_in_every_pass() {
        let core = crate::passes::implement::coder_system(
            "acme",
            "shop",
            "## Rules\n- Keep handlers small",
            "Use the acme style guide.",
            "",
        );
        let tools = vec![tool("read_file"), tool("write_file"), tool("run_checks")];
        let first = format!("{core}{SHARED_PREFIX_END}\n## Web\nhosts: shop.acme.test");
        let fix = format!("{core}{SHARED_PREFIX_END}\n## Web\nhosts: api.acme.test");
        let a = shared_prefix_bytes("claude-opus-5-5", &first, "Implement the plan.", &tools);
        let b = shared_prefix_bytes(
            "claude-opus-5-5",
            &fix,
            "Fix the review findings: the cursor skips rows.",
            &tools,
        );
        assert_eq!(a, b);
        // The marker never reaches the model.
        assert!(!a.1.contains(SHARED_PREFIX_END));
    }

    #[test]
    fn the_shared_prefix_is_cached_for_an_hour_and_the_rest_for_five_minutes() {
        let tools = vec![tool("read_file"), tool("write_file")];
        let system = format!("core rules{SHARED_PREFIX_END}pass sections");
        let messages = vec![(
            "user".to_string(),
            vec![json!({"type": "text", "text": "go"})],
        )];
        let r = tool_loop_request(
            "claude-opus-5-5",
            1024,
            &system,
            &messages,
            &api_tools(&tools, PrefixLife::OneHour),
            false,
            None,
        );
        let v = serde_json::to_value(&r).unwrap();
        // Tools render first, then the system blocks, then the messages:
        // 1-hour entries come before every 5-minute one.
        assert!(v["tools"][0].get("cache_control").is_none());
        assert_eq!(
            v["tools"][1]["cache_control"],
            json!({"type": "ephemeral", "ttl": "1h"})
        );
        assert_eq!(v["system"][0]["text"], "core rules");
        assert_eq!(
            v["system"][0]["cache_control"],
            json!({"type": "ephemeral", "ttl": "1h"})
        );
        assert_eq!(v["system"][1]["text"], "pass sections");
        assert_eq!(
            v["system"][1]["cache_control"],
            json!({"type": "ephemeral"})
        );
        assert_eq!(v["cache_control"], json!({"type": "ephemeral"}));
        // At most four breakpoints.
        let s = v.to_string();
        assert!(s.matches("\"cache_control\"").count() <= 4);

        // A caller without a shared prefix keeps one five-minute block.
        let plain = tool_loop_request(
            "claude-opus-5-5",
            1024,
            "one prompt",
            &messages,
            &api_tools(&tools, PrefixLife::None),
            false,
            None,
        );
        let v = serde_json::to_value(&plain).unwrap();
        assert_eq!(v["system"].as_array().unwrap().len(), 1);
        assert_eq!(
            v["system"][0]["cache_control"],
            json!({"type": "ephemeral"})
        );
        assert_eq!(v["tools"][1]["cache_control"], json!({"type": "ephemeral"}));
    }

    /// A loop that waits on long checks: every breakpoint is an hour's, so
    /// none of an hour's comes after a five-minute one, and the mark that
    /// asked for it never reaches the model.
    #[test]
    fn a_conversation_for_an_hour_is_an_hour_from_the_first_breakpoint() {
        let tools = vec![tool("read_file"), tool("run_checks")];
        let messages = vec![(
            "user".to_string(),
            vec![json!({"type": "text", "text": "go"})],
        )];
        let hour = json!({"type": "ephemeral", "ttl": "1h"});
        for (system, blocks) in [
            (format!("core{SHARED_PREFIX_END}pass"), 2),
            ("one prompt".to_string(), 1),
        ] {
            let system = format!("{system}{CONVERSATION_FOR_AN_HOUR}");
            let life = PrefixLife::of(&system);
            let r = tool_loop_request(
                "claude-opus-5-6",
                1024,
                &system,
                &messages,
                &api_tools(&tools, life),
                false,
                None,
            );
            let v = serde_json::to_value(&r).unwrap();
            assert_eq!(v["tools"][1]["cache_control"], hour);
            assert_eq!(v["system"].as_array().unwrap().len(), blocks);
            for b in v["system"].as_array().unwrap() {
                assert_eq!(b["cache_control"], hour);
                assert!(!b["text"].as_str().unwrap().contains('\u{1d}'));
            }
            assert_eq!(v["cache_control"], hour);
        }
    }

    /// The texts of the system blocks a prompt is sent as.
    fn system_texts(system_prompt: &str) -> Vec<String> {
        system_blocks(system_prompt)
            .into_iter()
            .map(|SystemBlock::Text { text, .. }| text)
            .collect()
    }

    /// Two reviews of different pull requests in one repository: the tools
    /// and the system prompt up to the per-PR part (examples, prompt variant,
    /// recalled memories) are the same bytes, so the second review reads them
    /// from the cache. The model still reads the same text as before: the
    /// blocks joined are the prompt without the marker.
    #[test]
    fn two_reviews_in_a_repository_share_their_prefix() {
        use crate::passes::{review_agent, review_pr};
        let repo_wide = "\n\n## Repository instructions\n- Handlers stay small\n\
                         ## Team rules\n- Every migration is reversible";
        let pr_a =
            "\n## Examples\n- Good: names the caller\n## Memory\n- PR #12: retries are idempotent";
        let pr_b =
            "\n## Prompt variant\nBe brief.\n## Memory\n- PR #40: the cache key has the tenant";
        let tools = review_agent::review_tools();
        let prompt = |this_pr: &str| {
            review_agent::review_system_prompt(
                "acme",
                "web",
                &review_pr::review_instructions_block(repo_wide, this_pr),
                true,
            )
        };
        let (a, b) = (prompt(pr_a), prompt(pr_b));
        let pa = shared_prefix_bytes(
            "claude-opus-5-5",
            &a,
            "PR: Fix the cursor\n(diff a)",
            &tools,
        );
        let pb = shared_prefix_bytes("claude-opus-5-5", &b, "PR: Add a cache\n(diff b)", &tools);
        assert_eq!(pa, pb, "tools and the repository's prompt are identical");
        // A review is one pass: its prefix is cached for five minutes, never
        // written at the 1-hour price.
        assert!(
            !pa.0.contains("\"ttl\"") && pa.0.contains("ephemeral"),
            "the tools are cached for five minutes"
        );
        assert!(!pa.1.contains("\"ttl\"") && pa.1.contains("ephemeral"));
        assert!(pa.1.contains("Every migration is reversible"));
        for part in [pr_a, pr_b, "When done exploring"] {
            assert!(
                !pa.1.contains(part.trim()),
                "{part} is after the shared prefix"
            );
        }
        assert!(!pa.1.contains(SHARED_PREFIX_END) && !pa.1.contains(SHORT_PREFIX_END));
        // The text the model reads is what it read before the split.
        for this_pr in [pr_a, pr_b] {
            let before = review_agent::review_system_prompt(
                "acme",
                "web",
                &format!("{repo_wide}{this_pr}"),
                true,
            );
            assert_eq!(system_texts(&prompt(this_pr)).concat(), before);
        }
    }

    /// Two feedback rounds whose recalled memories differ share the tools
    /// and the role, voice, team and rules part of the system prompt.
    #[test]
    fn two_feedback_rounds_share_their_prefix() {
        use crate::passes::feedback::feedback_system_prompt;
        let tools = vec![tool("read_file"), tool("edit_file"), tool("write_file")];
        let round = |memory: &str| {
            feedback_system_prompt(
                "acme",
                "web",
                " Match the team's voice: short.",
                "\n## Team rules\n- Reversible migrations",
                "",
                memory,
            ) + "\n\n## Web\nhosts: shop.acme.test"
        };
        let a = round("\n## Memory\n- tests run with make test");
        let b = round("\n## Memory\n- the API retries twice");
        let pa = shared_prefix_bytes(
            "claude-sonnet-5-5",
            &a,
            "A reviewer left comments on PR #3",
            &tools,
        );
        let pb = shared_prefix_bytes(
            "claude-sonnet-5-5",
            &b,
            "A reviewer left comments on PR #9",
            &tools,
        );
        assert_eq!(pa, pb);
        assert!(pa.1.contains("Reversible migrations") && !pa.1.contains("Memory"));
        // Joined, the blocks are the prompt as it was before the marker.
        assert_eq!(system_texts(&a).concat(), a.replace(SHARED_PREFIX_END, ""),);
        assert_eq!(a.matches(SHARED_PREFIX_END).count(), 1);
    }

    /// The cache lifetime of each pass: one hour only for the loops that
    /// resume after a long wait (the coder, the fix rounds); five minutes for
    /// single-shot passes (the review, its critic, a reply).
    #[test]
    fn each_pass_caches_its_prefix_for_as_long_as_it_is_read() {
        use crate::passes::{feedback::feedback_system_prompt, review_pr};
        let review = review_pr::review_instructions_block("repo rules", "this PR");
        assert_eq!(PrefixLife::of(&review), PrefixLife::FiveMinutes);
        let fix_round = feedback_system_prompt("acme", "web", "", "", "", "memory");
        assert_eq!(PrefixLife::of(&fix_round), PrefixLife::OneHour);
        assert_eq!(PrefixLife::of("a critic's one prompt"), PrefixLife::None);
        let blocks = |p: &str| serde_json::to_value(system_blocks(p)).unwrap();
        assert_eq!(
            blocks(&review)[0]["cache_control"],
            json!({"type": "ephemeral"})
        );
        assert_eq!(blocks(&review)[0]["text"], "repo rules");
        assert_eq!(
            blocks(&fix_round)[0]["cache_control"],
            json!({"type": "ephemeral", "ttl": "1h"})
        );
        let tools = vec![tool("read_file")];
        let t = serde_json::to_value(api_tools(&tools, PrefixLife::of(&review))).unwrap();
        assert_eq!(t[0]["cache_control"], json!({"type": "ephemeral"}));
        // The coder's loop keeps the hour: it resumes after a CI wait.
        let src = include_str!("../passes/implement.rs");
        assert!(src.contains("crate::agent::anthropic::SHARED_PREFIX_END"));
    }

    /// The review and feedback passes build their prompts through the
    /// functions the tests above check.
    #[test]
    fn reviews_and_feedback_mark_their_shared_prefix() {
        let review = include_str!("../passes/review_pr.rs");
        assert!(review.contains("let instructions_block = review_instructions_block("));
        let feedback = include_str!("../passes/feedback.rs");
        assert!(feedback.contains("let system = feedback_system_prompt("));
    }

    #[test]
    fn server_side_clearing_is_rare_and_large() {
        let edit = clear_tool_uses_edit();
        let e = &edit["edits"][0];
        assert_eq!(e["trigger"]["value"], 200_000);
        assert_eq!(e["clear_at_least"]["value"], 100_000);
    }

    #[test]
    fn the_coder_marks_its_shared_prefix() {
        let src = include_str!("../passes/implement.rs");
        assert!(src.contains(
            "let mut full_system = format!(\"{system}{}\", crate::agent::anthropic::SHARED_PREFIX_END);"
        ));
    }
}
