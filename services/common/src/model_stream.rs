//! Anthropic Messages calls read as a stream (SSE), metered per attempt.
//!
//! A non-streaming call that dies after Anthropic started work (a timeout, a
//! dropped connection, the Lambda's time running out) is billed by Anthropic
//! and was recorded as nothing. Streamed, the usage arrives as the call runs:
//! `message_start` carries the input, cache-read and cache-write tokens at
//! once, and `message_delta` carries the output count. So:
//!
//! - every attempt that got a reply is recorded, each as its own call,
//!   retried ones included;
//! - an attempt that broke off is recorded with what arrived; if the final
//!   output count never came, the output is estimated from the bytes of
//!   text, thinking and tool input received ([`BYTES_PER_OUTPUT_TOKEN`]) and
//!   the record is marked `estimated`;
//! - before the Lambda's time runs out ([`set_deadline_epoch_ms`]) an
//!   in-flight call is cancelled through the same path, so its usage is
//!   recorded too, and a call dropped by its caller (an outer timeout) records
//!   itself on the way out ([`settle_dropped_calls`] waits for those writes).
//!
//! A reply the model stopped because it could not match the request's JSON
//! schema ([`SCHEMA_FAILED`]) is never an answer: it is recorded, dropped
//! and asked again here ([`SCHEMA_RETRIES`] times), so no caller sees it,
//! runs its tool calls or keeps it in a conversation.
//!
//! [`Accumulator`] rebuilds the final message (every block verbatim, thinking
//! signatures included), the same JSON the non-streaming API returns.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Mutex, OnceLock};

use futures::StreamExt;
use serde_json::{json, Map, Value};
use tracing::warn;

use crate::model_retry::{backoff, is_transient_error, is_transient_status};
use crate::model_retry::{ModelCallError, ModelErrorKind};
use crate::usage::{current_feature, CacheTtl, CallRecord, CallUsage, UsageMeter};

/// Bytes of streamed text, thinking or tool-input JSON per output token,
/// for estimating the output of a reply that broke off before its final
/// count. Claude's tokenizer averages about 3.5 characters per token on
/// English prose and fewer on code and JSON; 3 errs toward counting more,
/// never less, so a broken reply is not undercounted.
pub const BYTES_PER_OUTPUT_TOKEN: u64 = 3;

/// Bytes of request body per input token, used only when a reply broke off
/// before `message_start` (the input count never arrived). The body is
/// JSON, so this overcounts a little; such a record is marked estimated.
pub const BYTES_PER_INPUT_TOKEN: u64 = 4;

// ── SSE parsing ─────────────────────────────────────────────────────────────

/// Splits an SSE byte stream into the JSON of its `data:` lines. Bytes are
/// kept until a whole line is in, so a UTF-8 character split across chunks
/// is never mangled.
#[derive(Default)]
pub struct SseParser {
    buf: Vec<u8>,
}

impl SseParser {
    pub fn push(&mut self, chunk: &[u8]) -> Vec<Value> {
        self.buf.extend_from_slice(chunk);
        let mut out = Vec::new();
        while let Some(i) = self.buf.iter().position(|b| *b == b'\n') {
            let line: Vec<u8> = self.buf.drain(..=i).collect();
            let line = String::from_utf8_lossy(&line);
            let line = line.trim();
            if let Some(data) = line.strip_prefix("data:") {
                if let Ok(v) = serde_json::from_str::<Value>(data.trim()) {
                    out.push(v);
                }
            }
        }
        out
    }
}

// ── Rebuilding the message ──────────────────────────────────────────────────

/// Append one `content_block_delta` to its block. Tool input JSON is kept
/// raw in `partial_json` until the block stops.
pub fn accumulate_delta(block: &mut Value, delta: &Value, partial_json: &mut String) {
    let append = |block: &mut Value, field: &str, piece: &str| {
        let cur = block[field].as_str().unwrap_or("").to_string();
        block[field] = Value::String(cur + piece);
    };
    match delta["type"].as_str() {
        Some("text_delta") => append(block, "text", delta["text"].as_str().unwrap_or("")),
        Some("thinking_delta") => {
            append(block, "thinking", delta["thinking"].as_str().unwrap_or(""))
        }
        Some("signature_delta") => {
            block["signature"] = delta["signature"].clone();
        }
        Some("input_json_delta") => {
            partial_json.push_str(delta["partial_json"].as_str().unwrap_or(""));
        }
        _ => {}
    }
}

/// The bytes of model output in one delta (text, thinking, tool input).
fn output_bytes(delta: &Value) -> u64 {
    let s = match delta["type"].as_str() {
        Some("text_delta") => delta["text"].as_str(),
        Some("thinking_delta") => delta["thinking"].as_str(),
        Some("input_json_delta") => delta["partial_json"].as_str(),
        _ => None,
    };
    s.map_or(0, |s| s.len() as u64)
}

/// One streamed reply, rebuilt event by event.
#[derive(Default, Debug)]
pub struct Accumulator {
    /// `message_start` arrived (the input counts are known).
    started: bool,
    /// The final `message_delta` (with its stop reason) arrived.
    finished: bool,
    head: Map<String, Value>,
    blocks: BTreeMap<u64, Value>,
    block_json: HashMap<u64, String>,
    stop_reason: Option<String>,
    stop_details: Option<Value>,
    usage: Map<String, Value>,
    /// The latest cumulative output count from a `message_delta`.
    delta_output: Option<u64>,
    received_bytes: u64,
    /// An `error` event in the stream (e.g. `overloaded_error`).
    error: Option<Value>,
}

impl Accumulator {
    pub fn feed(&mut self, ev: &Value) {
        match ev["type"].as_str() {
            Some("message_start") => {
                self.started = true;
                if let Some(m) = ev["message"].as_object() {
                    for (k, v) in m {
                        match k.as_str() {
                            "usage" => {
                                if let Some(u) = v.as_object() {
                                    self.usage = u.clone();
                                }
                            }
                            "content" | "stop_reason" | "stop_sequence" => {}
                            _ => {
                                self.head.insert(k.clone(), v.clone());
                            }
                        }
                    }
                }
            }
            Some("content_block_start") => {
                let idx = ev["index"].as_u64().unwrap_or(0);
                self.blocks
                    .insert(idx, ev.get("content_block").cloned().unwrap_or(json!({})));
            }
            Some("content_block_delta") => {
                let idx = ev["index"].as_u64().unwrap_or(0);
                let delta = &ev["delta"];
                self.received_bytes += output_bytes(delta);
                if let Some(block) = self.blocks.get_mut(&idx) {
                    accumulate_delta(block, delta, self.block_json.entry(idx).or_default());
                }
            }
            Some("content_block_stop") => {
                let idx = ev["index"].as_u64().unwrap_or(0);
                self.close_block(idx);
            }
            Some("message_delta") => {
                if let Some(sr) = ev["delta"]["stop_reason"].as_str() {
                    self.stop_reason = Some(sr.to_string());
                    self.finished = true;
                }
                if let Some(d) = ev["delta"].get("stop_details").filter(|d| !d.is_null()) {
                    self.stop_details = Some(d.clone());
                }
                // Counts here are cumulative for the message: take the latest
                // value of each, never add them up.
                if let Some(u) = ev["usage"].as_object() {
                    for (k, v) in u {
                        if !v.is_null() {
                            self.usage.insert(k.clone(), v.clone());
                        }
                    }
                    if let Some(o) = u.get("output_tokens").and_then(|v| v.as_u64()) {
                        self.delta_output = Some(o);
                    }
                }
            }
            Some("error") => self.error = Some(ev["error"].clone()),
            _ => {}
        }
    }

    fn close_block(&mut self, idx: u64) {
        if let (Some(block), Some(raw)) = (self.blocks.get_mut(&idx), self.block_json.get(&idx)) {
            if block["type"].as_str() == Some("tool_use") {
                block["input"] = serde_json::from_str(raw).unwrap_or(json!({}));
            }
        }
    }

    pub fn started(&self) -> bool {
        self.started
    }

    /// The reply ended with its final usage.
    pub fn finished(&self) -> bool {
        self.finished
    }

    /// The `error` event the stream carried, if any.
    pub fn stream_error(&self) -> Option<&Value> {
        self.error.as_ref()
    }

    /// Bytes of output received so far.
    pub fn received_bytes(&self) -> u64 {
        self.received_bytes
    }

    /// The text received so far (text blocks only).
    pub fn text(&self) -> String {
        self.blocks
            .values()
            .filter(|b| b["type"] == "text")
            .filter_map(|b| b["text"].as_str())
            .collect()
    }

    /// The usage to record, and whether it is an estimate. With the final
    /// `message_delta`: exactly what Anthropic reported. Without: the input
    /// parts from `message_start` (or, if even that never came, estimated
    /// from `request_bytes`), and the output as the larger of the last
    /// cumulative count and the bytes received ÷ [`BYTES_PER_OUTPUT_TOKEN`].
    /// `message_start`'s own output count is a placeholder and never used.
    pub fn usage(&self, request_bytes: u64) -> (CallUsage, bool) {
        let v = Value::Object(self.usage.clone());
        let reported = CallUsage::from_api(&v, CacheTtl::FiveMinutes);
        if self.finished {
            return (reported, false);
        }
        let estimate = self.received_bytes.div_ceil(BYTES_PER_OUTPUT_TOKEN);
        let output = self.delta_output.unwrap_or(0).max(estimate);
        let mut u = CallUsage { output, ..reported };
        if !self.started {
            u = CallUsage {
                uncached_input: request_bytes.div_ceil(BYTES_PER_INPUT_TOKEN),
                output,
                ..Default::default()
            };
        }
        (u, true)
    }

    /// The message as the non-streaming API returns it. Blocks still open
    /// are closed as they stand.
    pub fn into_message(mut self) -> Value {
        let open: Vec<u64> = self.block_json.keys().copied().collect();
        for idx in open {
            if self
                .blocks
                .get(&idx)
                .is_some_and(|b| b["input"].is_null() || b["input"] == json!({}))
            {
                self.close_block(idx);
            }
        }
        let mut m = self.head;
        m.insert(
            "content".into(),
            Value::Array(self.blocks.into_values().collect()),
        );
        m.insert("stop_reason".into(), json!(self.stop_reason));
        if let Some(d) = self.stop_details {
            m.insert("stop_details".into(), d);
        }
        m.insert("usage".into(), Value::Object(self.usage));
        Value::Object(m)
    }
}

// ── The deadline ────────────────────────────────────────────────────────────

static DEADLINE_MS: AtomicI64 = AtomicI64::new(0);

tokio::task_local! {
    static TASK_DEADLINE: tokio::time::Instant;
}

/// The time (ms since the epoch) by which in-flight model calls are
/// cancelled and recorded: the Lambda's deadline less a margin for the
/// writes. `None` clears it. One event at a time runs in a Lambda, so this
/// is per process.
pub fn set_deadline_epoch_ms(ms: Option<i64>) {
    DEADLINE_MS.store(ms.unwrap_or(0), Ordering::SeqCst);
}

/// Run `fut` with its own deadline (tests, and callers with a tighter one).
pub async fn with_deadline<F: std::future::Future>(at: tokio::time::Instant, fut: F) -> F::Output {
    TASK_DEADLINE.scope(at, fut).await
}

fn deadline() -> Option<tokio::time::Instant> {
    let task = TASK_DEADLINE.try_with(|d| *d).ok();
    let global = match DEADLINE_MS.load(Ordering::SeqCst) {
        0 => None,
        ms => {
            let left = ms - chrono::Utc::now().timestamp_millis();
            let now = tokio::time::Instant::now();
            Some(if left <= 0 {
                now
            } else {
                now + std::time::Duration::from_millis(left as u64)
            })
        }
    };
    match (task, global) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// Time left before the deadline (the Lambda's, less the margin), or
/// `None` when there is none (tests, local runs).
pub fn time_left() -> Option<std::time::Duration> {
    deadline().map(|d| d.saturating_duration_since(tokio::time::Instant::now()))
}

/// Resolves at the deadline, or when a person cancels the run this call
/// works for (`run_stop`): a call under way is dropped and recorded the same
/// way either way.
async fn until(d: Option<tokio::time::Instant>) {
    let deadline = async {
        match d {
            Some(d) => tokio::time::sleep_until(d).await,
            None => std::future::pending::<()>().await,
        }
    };
    tokio::select! {
        _ = deadline => {}
        _ = crate::run_stop::until_stopped() => {}
    }
}

/// Past the deadline, or the run was cancelled: no new attempt starts.
fn past(d: Option<tokio::time::Instant>) -> bool {
    crate::run_stop::stopped() || d.is_some_and(|d| tokio::time::Instant::now() >= d)
}

fn deadline_error() -> ModelCallError {
    if crate::run_stop::stopped() {
        // The words every `cancelled by user` check reads as a cancel.
        return ModelCallError::new(ModelErrorKind::Network, crate::run_stop::STOPPED_TEXT);
    }
    ModelCallError::new(
        ModelErrorKind::Network,
        "stopped before the Lambda's time ran out",
    )
}

// ── Recording a dropped call ────────────────────────────────────────────────

fn dropped_writes() -> &'static Mutex<Vec<tokio::task::JoinHandle<()>>> {
    static W: OnceLock<Mutex<Vec<tokio::task::JoinHandle<()>>>> = OnceLock::new();
    W.get_or_init(|| Mutex::new(Vec::new()))
}

/// Wait for the usage writes of calls dropped by their callers (an outer
/// timeout dropped the future mid-stream). The worker calls this before it
/// returns, so the Lambda isn't frozen with a write in flight.
pub async fn settle_dropped_calls() {
    let handles: Vec<_> = dropped_writes()
        .lock()
        .map(|mut v| std::mem::take(&mut *v))
        .unwrap_or_default();
    for h in handles {
        let _ = h.await;
    }
}

/// One attempt's reply as it streams in. Recorded exactly once: by
/// [`InFlight::finish`], or, if the future is dropped first, on drop.
pub struct InFlight {
    meter: UsageMeter,
    template: CallRecord,
    request_bytes: u64,
    pub acc: Accumulator,
    done: bool,
}

impl InFlight {
    pub fn new(
        meter: &UsageMeter,
        model_id: &str,
        request_id: Option<String>,
        request_bytes: u64,
    ) -> Self {
        let mut template = CallRecord::now(
            &meter.team_id,
            current_feature(),
            model_id,
            CallUsage::default(),
        );
        if let Some(id) = request_id.filter(|s| !s.is_empty()) {
            template.call_id = id;
        }
        // Never a person's problem: the build's checks (`model_call_sites`)
        // missed a path, and this names it.
        if template.feature == crate::usage::feature::OTHER {
            warn!(
                event = "model_call_unnamed",
                team_id = %template.team_id,
                call_id = %template.call_id,
                model = %template.model,
                "A model call was made outside any feature"
            );
        }
        Self {
            meter: meter.clone(),
            template,
            request_bytes,
            acc: Accumulator::default(),
            done: false,
        }
    }

    fn record(&mut self) -> CallRecord {
        self.done = true;
        let (usage, estimated) = self.acc.usage(self.request_bytes);
        CallRecord {
            usage,
            estimated,
            ..self.template.clone()
        }
    }

    /// Record this attempt (final or broken off) and return its usage.
    pub async fn finish(&mut self) -> (CallUsage, bool) {
        let rec = self.record();
        let out = (rec.usage, rec.estimated);
        if rec.estimated {
            warn!(model = %rec.model, call_id = %rec.call_id, output = rec.usage.output,
                received_bytes = self.acc.received_bytes(),
                "Model reply broke off; recording its usage with the output estimated");
        }
        self.meter.record_call(rec).await;
        out
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        let rec = self.record();
        let meter = self.meter.clone();
        warn!(model = %rec.model, call_id = %rec.call_id,
            "Model call dropped mid-reply; recording its usage with the output estimated");
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            let h = rt.spawn(async move { meter.record_call(rec).await });
            if let Ok(mut v) = dropped_writes().lock() {
                v.push(h);
            }
        }
    }
}

// ── One metered call ────────────────────────────────────────────────────────

/// A finished call: the rebuilt message and the usage of every attempt.
#[derive(Debug)]
pub struct Streamed {
    pub message: Value,
    pub request_id: Option<String>,
    /// The successful attempt's usage.
    pub usage: CallUsage,
    /// Attempts that broke off and were sent again, each already recorded.
    pub retried: Vec<CallUsage>,
}

fn api_error_text(body: &str) -> String {
    match serde_json::from_str::<Value>(body) {
        Ok(v) if v["error"]["type"].is_string() => format!(
            "{}: {}",
            v["error"]["type"].as_str().unwrap_or(""),
            v["error"]["message"].as_str().unwrap_or("")
        ),
        _ => body.to_string(),
    }
}

/// The `stop_reason` of a reply that could not be made to match the
/// request's JSON schema: HTTP 200, with content that may be empty or cut.
pub const SCHEMA_FAILED: &str = "schema_enforcement_failed";

/// How often a reply that failed its schema is asked for again before the
/// call fails with a typed error. Each one is billed.
pub const SCHEMA_RETRIES: usize = 2;

/// What Bedrock says instead of [`SCHEMA_FAILED`], in a 400 or in an error
/// that ends the stream.
const BEDROCK_SCHEMA_FAILED: &str = "could not be completed to match the schema";

/// The failure of a call whose every reply failed its schema.
fn schema_error(model_id: &str) -> ModelCallError {
    ModelCallError::new(
        ModelErrorKind::BadOutput,
        format!(
            "the model's reply did not match the JSON schema it was asked for, {} times",
            SCHEMA_RETRIES + 1
        ),
    )
    .for_model(model_id)
}

/// What one round of attempts came to, for [`until_schema_holds`].
enum Asked {
    /// An answer.
    Reply(Streamed),
    /// It failed its schema: the usage of every attempt, to count.
    SchemaFailed(Vec<CallUsage>),
}

fn asked(got: Result<Streamed, ModelCallError>) -> Result<Asked, ModelCallError> {
    match got {
        Ok(s) if s.message["stop_reason"] == SCHEMA_FAILED => {
            let mut spent = s.retried;
            spent.push(s.usage);
            Ok(Asked::SchemaFailed(spent))
        }
        Ok(s) => Ok(Asked::Reply(s)),
        Err(e) if e.message.contains(BEDROCK_SCHEMA_FAILED) => Ok(Asked::SchemaFailed(Vec::new())),
        Err(e) => Err(e),
    }
}

/// The failure an `error` event in the stream stands for.
fn stream_error_kind(err: &Value) -> ModelCallError {
    let t = err["type"].as_str().unwrap_or("");
    // Never sent again as a broken reply is: it has its own bounded retry.
    if err["message"]
        .as_str()
        .is_some_and(|m| m.contains(BEDROCK_SCHEMA_FAILED))
    {
        return ModelCallError::new(
            ModelErrorKind::BadOutput,
            err["message"].as_str().unwrap_or(""),
        );
    }
    let status = match t {
        "overloaded_error" => 529,
        "rate_limit_error" => 429,
        "api_error" => 500,
        "timeout_error" => 504,
        _ => 0,
    };
    let message = format!("{t}: {}", err["message"].as_str().unwrap_or(""));
    if status == 0 {
        ModelCallError::new(ModelErrorKind::Network, message)
    } else {
        ModelCallError::new(ModelErrorKind::Status(status), message)
    }
}

/// Send a Messages request with `"stream": true` (the caller's builder sets
/// it), read the reply as it arrives, and record every attempt's usage on
/// `meter`. Transient failures are retried on `schedule` like
/// [`crate::model_retry::send`], and so is a reply that broke off; each
/// attempt that got a reply is its own recorded call. `request_bytes` is the
/// body size, for the rare estimate when no `message_start` arrived. A
/// reply that failed its JSON schema is asked for again ([`SCHEMA_RETRIES`]).
pub async fn send_metered<F>(
    build: F,
    schedule: &[u64],
    label: &str,
    meter: &UsageMeter,
    model_id: &str,
    request_bytes: u64,
) -> Result<Streamed, ModelCallError>
where
    F: Fn() -> reqwest::RequestBuilder,
{
    let mut spent = Vec::new();
    for ask in 0..=SCHEMA_RETRIES {
        match asked(send_attempts(&build, schedule, label, meter, model_id, request_bytes).await)? {
            Asked::Reply(mut s) => {
                spent.append(&mut s.retried);
                s.retried = spent;
                return Ok(s);
            }
            Asked::SchemaFailed(mut used) => spent.append(&mut used),
        }
        warn!(
            caller = label,
            model = model_id,
            ask = ask + 1,
            "The reply did not match its JSON schema: dropped"
        );
    }
    Err(schema_error(model_id))
}

/// [`send_metered`]'s attempts at one reply.
async fn send_attempts<F>(
    build: &F,
    schedule: &[u64],
    label: &str,
    meter: &UsageMeter,
    model_id: &str,
    request_bytes: u64,
) -> Result<Streamed, ModelCallError>
where
    F: Fn() -> reqwest::RequestBuilder,
{
    let attempts = schedule.len() + 1;
    let mut retried = Vec::new();
    for attempt in 0..attempts {
        let last = attempt + 1 == attempts;
        let d = deadline();
        if past(d) {
            return Err(deadline_error());
        }
        // Every attempt is a billed call: each one asks the limit first.
        meter.admit().await?;
        let sent = tokio::select! {
            r = build().send() => r,
            _ = until(d) => return Err(deadline_error()),
        };
        let resp = match sent {
            Err(e) => {
                if last || !is_transient_error(&e) {
                    return Err(e.into());
                }
                warn!(caller = label, error = %e, attempt = attempt + 1, "Model API request failed, retrying");
                tokio::time::sleep(backoff(schedule, attempt, None)).await;
                continue;
            }
            Ok(r) => r,
        };
        let status = resp.status().as_u16();
        if !resp.status().is_success() {
            let retry_after = resp
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.trim().parse::<u64>().ok());
            let body = resp.text().await.unwrap_or_default();
            if last || !is_transient_status(status) {
                return Err(ModelCallError::new(
                    ModelErrorKind::Status(status),
                    api_error_text(&body),
                )
                .for_model(model_id));
            }
            warn!(
                caller = label,
                status,
                attempt = attempt + 1,
                "Model API transient status, retrying"
            );
            tokio::time::sleep(backoff(schedule, attempt, retry_after)).await;
            continue;
        }
        let request_id = resp
            .headers()
            .get("request-id")
            .and_then(|v| v.to_str().ok())
            .map(String::from);
        let mut flight = InFlight::new(meter, model_id, request_id.clone(), request_bytes);
        let mut parser = SseParser::default();
        let mut stream = resp.bytes_stream();
        let mut broke: Option<ModelCallError> = None;
        loop {
            let next = tokio::select! {
                n = stream.next() => n,
                _ = until(d) => {
                    broke = Some(deadline_error());
                    break;
                }
            };
            match next {
                None => break,
                Some(Err(e)) => {
                    broke = Some(e.into());
                    break;
                }
                Some(Ok(chunk)) => {
                    for ev in parser.push(&chunk) {
                        flight.acc.feed(&ev);
                    }
                    if flight.acc.stream_error().is_some() {
                        break;
                    }
                }
            }
        }
        let (usage, estimated) = flight.finish().await;
        if !estimated && flight.acc.stream_error().is_none() {
            let acc = std::mem::take(&mut flight.acc);
            return Ok(Streamed {
                message: acc.into_message(),
                request_id,
                usage,
                retried,
            });
        }
        let err = match (broke, flight.acc.stream_error()) {
            (_, Some(e)) => stream_error_kind(e),
            (Some(e), None) => e,
            (None, None) => ModelCallError::new(
                ModelErrorKind::Network,
                "the reply ended before its final usage",
            ),
        };
        if last || !err.is_transient() || past(deadline()) {
            return Err(err);
        }
        retried.push(usage);
        warn!(caller = label, error = %err, attempt = attempt + 1, "Model reply broke off, retrying");
        tokio::time::sleep(backoff(schedule, attempt, None)).await;
    }
    unreachable!("the last attempt always returns")
}

// ── Amazon Bedrock, the same way ────────────────────────────────────────────

/// The Anthropic Messages endpoint. The only place its address is written:
/// every call to it goes through [`send_metered`] or [`open_metered`].
pub const MESSAGES_URL: &str = "https://api.anthropic.com/v1/messages";

/// A reply's bytes as Anthropic SSE text (Bedrock's events are framed the
/// same way), for callers that relay a stream as it arrives.
pub type ReplyBytes =
    std::pin::Pin<Box<dyn futures::Stream<Item = Result<Vec<u8>, String>> + Send>>;

/// Open an Anthropic Messages stream for the caller to read event by event.
/// The limit is asked first, the request is retried by status until a stream
/// starts (a stream already flowing is never resent), and the returned
/// [`InFlight`] must see every event (`flight.acc.feed`); it is recorded by
/// `flight.finish().await`, or on drop if the caller stops reading.
pub async fn open_metered<F>(
    build: F,
    schedule: &[u64],
    label: &str,
    meter: &UsageMeter,
    model_id: &str,
    request_bytes: u64,
) -> Result<(ReplyBytes, InFlight), ModelCallError>
where
    F: Fn() -> reqwest::RequestBuilder,
{
    if crate::run_stop::stopped() {
        return Err(deadline_error());
    }
    meter.admit().await?;
    let resp = crate::model_retry::send_streaming(build, schedule, label).await?;
    let request_id = resp
        .headers()
        .get("request-id")
        .and_then(|v| v.to_str().ok())
        .map(String::from);
    let flight = InFlight::new(meter, model_id, request_id, request_bytes);
    let stream = resp
        .bytes_stream()
        .map(|r| r.map(|b| b.to_vec()).map_err(|e| e.to_string()));
    Ok((Box::pin(stream), flight))
}

/// One attempt to start a Bedrock stream: the limit asked, the deadline
/// kept. `body` is already in Bedrock's shape (see
/// `model_provider::bedrock_body`).
async fn start_bedrock(
    client: &aws_sdk_bedrockruntime::Client,
    bedrock_id: &str,
    body: &[u8],
    meter: &UsageMeter,
    model_id: &str,
) -> Result<(ReplyBytes, InFlight), ModelCallError> {
    use aws_sdk_bedrockruntime::operation::RequestId;
    use aws_sdk_bedrockruntime::types::ResponseStream;
    let d = deadline();
    if past(d) {
        return Err(deadline_error());
    }
    meter.admit().await?;
    let sent = tokio::select! {
        r = client
            .invoke_model_with_response_stream()
            .model_id(bedrock_id)
            .content_type("application/json")
            .accept("application/json")
            .body(aws_smithy_types::Blob::new(body.to_vec()))
            .send() => r,
        _ = until(d) => return Err(deadline_error()),
    };
    let out = match sent {
        Ok(out) => out,
        Err(e) => {
            let status = e.raw_response().map(|r| r.status().as_u16());
            let text = aws_sdk_bedrockruntime::error::DisplayErrorContext(&e).to_string();
            return Err(ModelCallError::new(
                status.map_or(ModelErrorKind::Network, ModelErrorKind::Status),
                text,
            ));
        }
    };
    let request_id = out.request_id().map(String::from);
    let flight = InFlight::new(meter, model_id, request_id, body.len() as u64);
    let events = futures::stream::unfold(Some(out.body), |rx| async move {
        let mut rx = rx?;
        match rx.recv().await {
            Ok(Some(ResponseStream::Chunk(part))) => {
                let raw = part.bytes.map(|b| b.into_inner()).unwrap_or_default();
                Some((Ok(crate::model_provider::sse_frame(&raw)), Some(rx)))
            }
            Ok(Some(_)) => Some((Ok(Vec::new()), Some(rx))),
            Ok(None) => None,
            Err(e) => Some((
                Err(aws_sdk_bedrockruntime::error::DisplayErrorContext(&e).to_string()),
                None,
            )),
        }
    });
    Ok((Box::pin(events), flight))
}

/// [`open_metered`] on Bedrock: retried by status until a stream starts.
pub async fn open_bedrock_metered(
    client: &aws_sdk_bedrockruntime::Client,
    bedrock_id: &str,
    body: &[u8],
    schedule: &[u64],
    meter: &UsageMeter,
    model_id: &str,
) -> Result<(ReplyBytes, InFlight), ModelCallError> {
    let attempts = schedule.len() + 1;
    for attempt in 0..attempts {
        match start_bedrock(client, bedrock_id, body, meter, model_id).await {
            Ok(x) => return Ok(x),
            Err(e) if attempt + 1 == attempts || !e.is_transient() || past(deadline()) => {
                return Err(e)
            }
            Err(e) => {
                warn!(model = %bedrock_id, attempt, error = %e, "Bedrock stream failed to start, retrying");
                tokio::time::sleep(backoff(schedule, attempt, None)).await;
            }
        }
    }
    unreachable!("the last attempt always returns")
}

/// [`send_metered`] on Bedrock: one Messages request through Bedrock's
/// streaming call, read whole, every attempt recorded (a reply that broke off
/// with its output estimated, a dropped call on drop), retried on transient
/// failures and broken replies. A non-streaming InvokeModel that died after
/// Bedrock started work was billed and recorded as nothing; this path can't
/// lose it.
///
/// Bedrock takes a request's whole output limit from the account's tokens
/// per minute when it starts, whatever the reply comes to. An account with a
/// small quota can refuse a request for a long reply however often it is
/// sent, so after a 429 it is sent with [`REPLY_TOKENS`] instead.
///
/// [`REPLY_TOKENS`]: crate::model_caps::REPLY_TOKENS
pub async fn send_bedrock_metered(
    client: &aws_sdk_bedrockruntime::Client,
    bedrock_id: &str,
    body: &[u8],
    schedule: &[u64],
    meter: &UsageMeter,
    model_id: &str,
) -> Result<Streamed, ModelCallError> {
    let mut spent = Vec::new();
    for ask in 0..=SCHEMA_RETRIES {
        let got = send_bedrock_attempts(client, bedrock_id, body, schedule, meter, model_id).await;
        match asked(got)? {
            Asked::Reply(mut s) => {
                spent.append(&mut s.retried);
                s.retried = spent;
                return Ok(s);
            }
            Asked::SchemaFailed(mut used) => spent.append(&mut used),
        }
        warn!(
            model = bedrock_id,
            ask = ask + 1,
            "The Bedrock reply did not match its JSON schema: dropped"
        );
    }
    Err(schema_error(model_id))
}

/// `body` asking for no more than [`crate::model_caps::REPLY_TOKENS`] of
/// output, or `None` when it already does.
fn with_a_shorter_reply(body: &[u8]) -> Option<Vec<u8>> {
    let mut v: Value = serde_json::from_slice(body).ok()?;
    let limit = i64::from(crate::model_caps::REPLY_TOKENS);
    if v["max_tokens"].as_i64()? <= limit {
        return None;
    }
    v["max_tokens"] = json!(limit);
    serde_json::to_vec(&v).ok()
}

/// [`send_bedrock_metered`]'s attempts at one reply.
async fn send_bedrock_attempts(
    client: &aws_sdk_bedrockruntime::Client,
    bedrock_id: &str,
    body: &[u8],
    schedule: &[u64],
    meter: &UsageMeter,
    model_id: &str,
) -> Result<Streamed, ModelCallError> {
    let attempts = schedule.len() + 1;
    let mut retried = Vec::new();
    let mut shorter: Option<Vec<u8>> = None;
    for attempt in 0..attempts {
        let last = attempt + 1 == attempts;
        let (mut stream, mut flight) = match start_bedrock(
            client,
            bedrock_id,
            shorter.as_deref().unwrap_or(body),
            meter,
            model_id,
        )
        .await
        {
            Ok(x) => x,
            Err(e) => {
                if last || !e.is_transient() || past(deadline()) {
                    return Err(e);
                }
                if e.status() == Some(429) && shorter.is_none() {
                    shorter = with_a_shorter_reply(body);
                }
                warn!(model = %bedrock_id, attempt, shorter = shorter.is_some(), error = %e, "Bedrock call failed, retrying");
                tokio::time::sleep(backoff(schedule, attempt, None)).await;
                continue;
            }
        };
        let (usage, estimated, broke) = read_whole(&mut stream, &mut flight).await;
        if !estimated && flight.acc.stream_error().is_none() {
            let acc = std::mem::take(&mut flight.acc);
            return Ok(Streamed {
                message: acc.into_message(),
                request_id: None,
                usage,
                retried,
            });
        }
        let err = match (broke, flight.acc.stream_error()) {
            (_, Some(e)) => stream_error_kind(e),
            (Some(e), None) => e,
            (None, None) => ModelCallError::new(
                ModelErrorKind::Network,
                "the Bedrock reply ended before its final usage",
            ),
        };
        if last || !err.is_transient() || past(deadline()) {
            return Err(err);
        }
        retried.push(usage);
        warn!(model = %bedrock_id, error = %err, attempt = attempt + 1, "Bedrock reply broke off, retrying");
        tokio::time::sleep(backoff(schedule, attempt, None)).await;
    }
    unreachable!("the last attempt always returns")
}

/// Read a reply to its end (or the deadline, or an error), feeding every
/// event, then record it. Returns its usage, whether that is an estimate,
/// and the transport error if the stream broke.
async fn read_whole(
    stream: &mut ReplyBytes,
    flight: &mut InFlight,
) -> (CallUsage, bool, Option<ModelCallError>) {
    let d = deadline();
    let mut parser = SseParser::default();
    let mut broke = None;
    loop {
        let next = tokio::select! {
            n = stream.next() => n,
            _ = until(d) => {
                broke = Some(deadline_error());
                break;
            }
        };
        match next {
            None => break,
            Some(Err(e)) => {
                broke = Some(ModelCallError::new(ModelErrorKind::Network, e));
                break;
            }
            Some(Ok(chunk)) => {
                for ev in parser.push(&chunk) {
                    flight.acc.feed(&ev);
                }
                if flight.acc.stream_error().is_some() {
                    break;
                }
            }
        }
    }
    let (usage, estimated) = flight.finish().await;
    (usage, estimated, broke)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::usage::{MemoryFallback, MemoryStore, UsageMeter};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn ev(v: Value) -> String {
        format!("event: {}\ndata: {}\n\n", v["type"].as_str().unwrap(), v)
    }

    fn start(input: u64, read: u64, write: u64) -> String {
        ev(
            json!({"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant","model":"claude-opus-5-5","content":[],"stop_reason":null,
            "usage":{"input_tokens":input,"cache_read_input_tokens":read,"cache_creation_input_tokens":write,"output_tokens":1}}}),
        )
    }

    fn text_block(text: &str) -> String {
        ev(
            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
        ) + &ev(
            json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":text}}),
        )
    }

    fn end(output: u64) -> String {
        ev(json!({"type":"content_block_stop","index":0}))
            + &ev(
                json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":output}}),
            )
            + &ev(json!({"type":"message_stop"}))
    }

    /// What the server does on each request, in order (the last repeats).
    #[derive(Clone)]
    enum Reply {
        /// A 200 stream with this body, then close.
        Stream(String),
        /// A 200 stream with this body, then hang (never close).
        Hang(String),
    }

    async fn server(replies: Vec<Reply>) -> (String, Arc<AtomicUsize>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let h = hits.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let n = h.fetch_add(1, Ordering::SeqCst);
                let reply = replies.get(n).or(replies.last()).unwrap().clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 65536];
                    let _ = sock.read(&mut buf).await;
                    let head = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nrequest-id: req_{n}\r\nconnection: close\r\n\r\n"
                    );
                    let _ = sock.write_all(head.as_bytes()).await;
                    match reply {
                        Reply::Stream(body) => {
                            let _ = sock.write_all(body.as_bytes()).await;
                            let _ = sock.shutdown().await;
                        }
                        Reply::Hang(body) => {
                            let _ = sock.write_all(body.as_bytes()).await;
                            let _ = sock.flush().await;
                            tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                        }
                    }
                });
            }
        });
        (format!("http://{addr}/v1/messages"), hits)
    }

    async fn call(
        url: &str,
        schedule: &[u64],
        meter: &UsageMeter,
    ) -> Result<Streamed, ModelCallError> {
        let http = reqwest::Client::new();
        send_metered(
            || http.post(url).body("{\"stream\":true}"),
            schedule,
            "test",
            meter,
            "claude-opus-5-5",
            400,
        )
        .await
    }

    #[tokio::test]
    async fn a_team_over_its_limit_sends_nothing_and_each_attempt_asks_again() {
        use crate::usage::FixedLimit;
        let body = start(10, 2000, 300) + &text_block("hello") + &end(42);
        let (url, hits) = server(vec![Reply::Stream(body.clone())]).await;
        let limit = Arc::new(FixedLimit::default());
        *limit.reason.lock().unwrap() = Some("Monthly new tokens limit reached".into());
        let (meter, calls) = UsageMeter::memory("t1");
        let meter = meter.with_limits(limit.clone());
        let err = call(&url, &[0, 0], &meter).await.unwrap_err();
        assert_eq!(err.kind, ModelErrorKind::LimitReached);
        assert!(!err.is_transient());
        assert_eq!(hits.load(Ordering::SeqCst), 0, "nothing was sent");
        assert!(calls.lock().unwrap().is_empty());
        assert_eq!(limit.asked.load(Ordering::SeqCst), 1, "not retried");
        // Under the limit: asked before the attempt, then sent.
        *limit.reason.lock().unwrap() = None;
        call(&url, &[0, 0], &meter).await.unwrap();
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        assert_eq!(limit.asked.load(Ordering::SeqCst), 2);
        // A retried attempt asks again: a broken reply, then the limit.
        let (url, hits) = server(vec![Reply::Stream(start(10, 0, 0)), Reply::Stream(body)]).await;
        struct AfterOne(std::sync::atomic::AtomicUsize);
        #[async_trait::async_trait]
        impl crate::usage::LimitCheck for AfterOne {
            async fn reached(&self, _t: &str) -> Option<String> {
                (self.0.fetch_add(1, Ordering::SeqCst) >= 1).then(|| "limit".to_string())
            }
        }
        let (meter, calls) = UsageMeter::memory("t1");
        let meter = meter.with_limits(Arc::new(AfterOne(Default::default())));
        let err = call(&url, &[0, 0], &meter).await.unwrap_err();
        assert_eq!(err.kind, ModelErrorKind::LimitReached);
        assert_eq!(hits.load(Ordering::SeqCst), 1, "the retry was not sent");
        assert_eq!(
            calls.lock().unwrap().len(),
            1,
            "the broken attempt is counted"
        );
    }

    #[tokio::test]
    async fn a_meter_without_a_team_is_never_limited() {
        use crate::usage::FixedLimit;
        let limit = Arc::new(FixedLimit::default());
        *limit.reason.lock().unwrap() = Some("x".into());
        let (meter, _) = UsageMeter::memory("");
        assert!(meter.with_limits(limit.clone()).admit().await.is_ok());
        assert_eq!(limit.asked.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn a_whole_reply_is_rebuilt_and_recorded_once_with_its_request_id() {
        let body = start(10, 2000, 300) + &text_block("hello") + &end(42);
        let (url, _) = server(vec![Reply::Stream(body)]).await;
        let (meter, calls) = UsageMeter::memory("t1");
        let out = call(&url, &[], &meter).await.unwrap();
        assert_eq!(out.message["content"][0]["text"], "hello");
        assert_eq!(out.message["stop_reason"], "end_turn");
        assert_eq!(out.message["usage"]["output_tokens"], 42);
        let got = calls.lock().unwrap().clone();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].call_id, "req_0");
        assert!(!got[0].estimated);
        assert_eq!(
            got[0].usage,
            CallUsage {
                uncached_input: 10,
                cache_read: 2000,
                cache_write_5m: 300,
                cache_write_1h: 0,
                output: 42
            }
        );
    }

    #[tokio::test]
    async fn a_drop_after_message_start_records_the_input_and_estimates_the_output() {
        let (url, _) = server(vec![Reply::Stream(start(10, 2000, 300))]).await;
        let (meter, calls) = UsageMeter::memory("t1");
        let err = call(&url, &[], &meter).await.unwrap_err();
        assert!(err.is_transient());
        let got = calls.lock().unwrap().clone();
        assert_eq!(got.len(), 1);
        assert!(got[0].estimated);
        assert_eq!(got[0].usage.uncached_input, 10);
        assert_eq!(got[0].usage.cache_read, 2000);
        assert_eq!(got[0].usage.cache_write_5m, 300);
        // Never message_start's placeholder output of 1.
        assert_eq!(got[0].usage.output, 0);
    }

    #[tokio::test]
    async fn a_drop_after_some_deltas_estimates_the_output_from_the_bytes() {
        let text = "x".repeat(300);
        let (url, _) = server(vec![Reply::Stream(start(10, 0, 0) + &text_block(&text))]).await;
        let (meter, calls) = UsageMeter::memory("t1");
        call(&url, &[], &meter).await.unwrap_err();
        let got = calls.lock().unwrap().clone();
        assert!(got[0].estimated);
        assert_eq!(got[0].usage.output, 300 / BYTES_PER_OUTPUT_TOKEN);
    }

    #[test]
    fn a_cumulative_output_count_wins_over_a_smaller_estimate() {
        let mut acc = Accumulator::default();
        let mut p = SseParser::default();
        let body = start(5, 0, 0)
            + &text_block("abc")
            + &ev(json!({"type":"message_delta","delta":{},"usage":{"output_tokens":900}}));
        for e in p.push(body.as_bytes()) {
            acc.feed(&e);
        }
        let (u, est) = acc.usage(0);
        assert!(est);
        assert_eq!(u.output, 900);
        assert_eq!(u.uncached_input, 5);
    }

    #[tokio::test]
    async fn every_attempt_is_counted_when_a_broken_reply_is_retried() {
        let ok = start(10, 0, 0) + &text_block("done") + &end(7);
        let (url, hits) = server(vec![
            Reply::Stream(start(10, 0, 0) + &text_block("partial")),
            Reply::Stream(ok),
        ])
        .await;
        let (meter, calls) = UsageMeter::memory("t1");
        let out = call(&url, &[0], &meter).await.unwrap();
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        assert_eq!(out.retried.len(), 1);
        let got = calls.lock().unwrap().clone();
        assert_eq!(got.len(), 2, "both attempts are billed, both are counted");
        assert!(got[0].estimated && !got[1].estimated);
        assert_ne!(got[0].call_id, got[1].call_id);
        assert_eq!(got[1].usage.output, 7);
    }

    #[tokio::test]
    async fn the_deadline_cancels_an_in_flight_call_and_records_it() {
        let (url, _) = server(vec![Reply::Hang(
            start(10, 500, 0) + &text_block("thinking about it"),
        )])
        .await;
        let (meter, calls) = UsageMeter::memory("t1");
        let at = tokio::time::Instant::now() + std::time::Duration::from_millis(300);
        let began = std::time::Instant::now();
        let err = with_deadline(at, call(&url, &[0, 0], &meter))
            .await
            .unwrap_err();
        assert!(began.elapsed() < std::time::Duration::from_secs(5));
        assert!(err.message.contains("time ran out"), "{err}");
        let got = calls.lock().unwrap().clone();
        assert_eq!(
            got.len(),
            1,
            "cancelled once, not retried past the deadline"
        );
        assert!(got[0].estimated);
        assert_eq!(got[0].usage.uncached_input, 10);
        assert_eq!(got[0].usage.cache_read, 500);
        assert_eq!(
            got[0].usage.output,
            "thinking about it".len() as u64 / BYTES_PER_OUTPUT_TOKEN + 1
        );
    }

    #[tokio::test]
    async fn a_cancel_drops_a_call_under_way_and_records_it_and_starts_no_other() {
        // A cancel in the middle of a model call: before run_stop, the call
        // ran on until its reply ended (here, never).
        let (url, _) = server(vec![Reply::Hang(
            start(10, 500, 0) + &text_block("thinking about it"),
        )])
        .await;
        let (meter, calls) = UsageMeter::memory("t1");
        let stop = crate::run_stop::Stop::new("run-1", 0);
        let firing = std::sync::Arc::clone(&stop);
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            firing.fire();
        });
        let began = std::time::Instant::now();
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            crate::run_stop::scope(std::sync::Arc::clone(&stop), call(&url, &[0, 0], &meter)),
        )
        .await
        .expect("the cancel dropped the call; it didn't run on")
        .unwrap_err();
        assert!(began.elapsed() < std::time::Duration::from_secs(5));
        assert!(err.message.contains("cancelled by user"), "{err}");
        let got = calls.lock().unwrap().clone();
        assert_eq!(got.len(), 1, "dropped once, never retried after the cancel");
        assert!(got[0].estimated);
        assert_eq!(got[0].usage.cache_read, 500);
        // After the stop, no new call starts.
        let again = crate::run_stop::scope(stop, call(&url, &[], &meter)).await;
        assert!(again.unwrap_err().message.contains("cancelled by user"));
        assert_eq!(calls.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_call_dropped_by_its_caller_still_records_its_usage() {
        let (url, _) = server(vec![Reply::Hang(start(10, 0, 0) + &text_block("abcdef"))]).await;
        let (meter, calls) = UsageMeter::memory("t1");
        let r = tokio::time::timeout(
            std::time::Duration::from_millis(300),
            call(&url, &[], &meter),
        )
        .await;
        assert!(r.is_err(), "the outer timeout dropped the call");
        settle_dropped_calls().await;
        let got = calls.lock().unwrap().clone();
        assert_eq!(got.len(), 1);
        assert!(got[0].estimated);
        assert_eq!(got[0].usage.uncached_input, 10);
        assert_eq!(got[0].usage.output, 2);
    }

    #[tokio::test]
    async fn an_error_event_mid_stream_is_recorded_and_retryable() {
        let body = start(10, 0, 0)
            + &ev(
                json!({"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}),
            );
        let (url, _) = server(vec![Reply::Stream(body)]).await;
        let (meter, calls) = UsageMeter::memory("t1");
        let err = call(&url, &[], &meter).await.unwrap_err();
        assert_eq!(err.kind, ModelErrorKind::Status(529));
        assert_eq!(calls.lock().unwrap().len(), 1);
    }

    fn schema_failed(text: &str, output: u64) -> String {
        start(10, 0, 0)
            + &text_block(text)
            + &ev(json!({"type":"content_block_stop","index":0}))
            + &ev(
                json!({"type":"message_delta","delta":{"stop_reason":"schema_enforcement_failed","stop_details":null},"usage":{"output_tokens":output}}),
            )
            + &ev(json!({"type":"message_stop"}))
    }

    #[tokio::test]
    async fn a_reply_that_failed_its_schema_is_dropped_and_asked_again() {
        let ok = start(10, 0, 0) + &text_block("{\"a\":1}") + &end(7);
        let (url, hits) = server(vec![
            Reply::Stream(schema_failed("{\"a\":", 90)),
            Reply::Stream(ok),
        ])
        .await;
        let (meter, calls) = UsageMeter::memory("t1");
        // No schedule: this retry is its own, never the network's.
        let out = call(&url, &[], &meter).await.unwrap();
        assert_eq!(out.message["content"][0]["text"], "{\"a\":1}");
        assert_eq!(out.message["stop_reason"], "end_turn");
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        // The dropped reply was billed: the run and the team count it.
        assert_eq!(out.retried.len(), 1);
        assert_eq!(out.retried[0].output, 90);
        let got = calls.lock().unwrap().clone();
        assert_eq!(got.len(), 2);
        assert!(!got[0].estimated);
    }

    #[tokio::test]
    async fn a_schema_no_reply_matches_is_a_typed_error_after_a_bounded_number_of_asks() {
        let (url, hits) = server(vec![Reply::Stream(schema_failed("", 5))]).await;
        let (meter, calls) = UsageMeter::memory("t1");
        let err = call(&url, &[0, 0, 0, 0, 0], &meter).await.unwrap_err();
        assert_eq!(err.kind, ModelErrorKind::BadOutput);
        assert!(!err.is_transient(), "no caller sends it round again");
        assert_eq!(hits.load(Ordering::SeqCst), SCHEMA_RETRIES + 1);
        assert_eq!(calls.lock().unwrap().len(), SCHEMA_RETRIES + 1);
    }

    #[test]
    fn bedrocks_words_for_a_failed_schema_are_the_same_failure() {
        let said = "The response could not be completed to match the schema. Try again.";
        let refused = ModelCallError::new(ModelErrorKind::Status(400), said);
        assert!(matches!(asked(Err(refused)), Ok(Asked::SchemaFailed(_))));
        // In a stream's error event: not a broken reply to send five times.
        let e = stream_error_kind(&json!({"type": "invalid_request_error", "message": said}));
        assert!(!e.is_transient());
        assert!(matches!(asked(Err(e)), Ok(Asked::SchemaFailed(_))));
        // Any other 400 stays what it is.
        let other = ModelCallError::new(ModelErrorKind::Status(400), "messages: too long");
        assert!(asked(Err(other)).is_err());
    }

    #[test]
    fn a_throttled_long_reply_is_asked_for_shorter_with_nothing_else_changed() {
        let body = json!({"max_tokens": 128000, "messages": [{"role": "user", "content": "x"}],
            "output_config": {"effort": "high"}});
        let got: Value = serde_json::from_slice(
            &with_a_shorter_reply(&serde_json::to_vec(&body).unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(got["max_tokens"], 16384);
        assert_eq!(got["messages"], body["messages"]);
        assert_eq!(got["output_config"], body["output_config"]);
        for small in [
            json!({"max_tokens": 16384}),
            json!({"max_tokens": 1}),
            json!({}),
        ] {
            assert!(with_a_shorter_reply(&serde_json::to_vec(&small).unwrap()).is_none());
        }
    }

    #[tokio::test]
    async fn a_failed_write_goes_to_the_fallback_and_replays_once() {
        let store = Arc::new(MemoryStore::default());
        store.failing.store(true, Ordering::SeqCst);
        let fallback = Arc::new(MemoryFallback::default());
        let meter = UsageMeter::with_store("t1", store.clone())
            .with_fallback(fallback.clone())
            .without_waits();
        let body = start(10, 0, 0) + &text_block("hi") + &end(3);
        let (url, _) = server(vec![Reply::Stream(body)]).await;
        call(&url, &[], &meter).await.unwrap();
        assert!(store.attempts.load(Ordering::SeqCst) >= 3, "retried first");
        assert!(store.calls.lock().unwrap().is_empty());
        let held = fallback.held.lock().unwrap().clone();
        assert_eq!(held.len(), 1);
        assert_eq!(held[0].call_id, "req_0");
        // The table is back; the queued message is delivered twice.
        store.failing.store(false, Ordering::SeqCst);
        let first = crate::usage::replay(&*store, &held[0]).await.unwrap();
        let again = crate::usage::replay(&*store, &held[0]).await.unwrap();
        assert_eq!(first, crate::usage::Added::Counted);
        assert_eq!(again, crate::usage::Added::AlreadyCounted);
        let got = store.calls.lock().unwrap().clone();
        assert_eq!(got.len(), 1, "added once");
        assert!(got[0].recovered);
        assert_eq!(got[0].usage.output, 3);
    }

    #[test]
    fn utf8_split_across_chunks_survives() {
        let line = ev(
            json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"héllo"}}),
        );
        let bytes = line.as_bytes();
        let cut = line.find('é').unwrap() + 1; // inside the two-byte é
        let mut p = SseParser::default();
        assert!(p.push(&bytes[..cut]).is_empty());
        let evs = p.push(&bytes[cut..]);
        assert_eq!(evs[0]["delta"]["text"], "héllo");
    }

    #[test]
    fn tool_use_and_thinking_blocks_are_rebuilt_verbatim() {
        let mut acc = Accumulator::default();
        let body = start(1, 0, 0)
            + &ev(
                json!({"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":"","signature":""}}),
            )
            + &ev(
                json!({"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"hmm"}}),
            )
            + &ev(
                json!({"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"sig"}}),
            )
            + &ev(json!({"type":"content_block_stop","index":0}))
            + &ev(
                json!({"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"tu1","name":"read","input":{}}}),
            )
            + &ev(
                json!({"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"pa"}}),
            )
            + &ev(
                json!({"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"th\":\"a\"}"}}),
            )
            + &ev(json!({"type":"content_block_stop","index":1}))
            + &ev(
                json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":20}}),
            );
        for e in SseParser::default().push(body.as_bytes()) {
            acc.feed(&e);
        }
        assert!(acc.finished());
        let m = acc.into_message();
        assert_eq!(
            m["content"][0],
            json!({"type":"thinking","thinking":"hmm","signature":"sig"})
        );
        assert_eq!(m["content"][1]["input"], json!({"path":"a"}));
        assert_eq!(m["stop_reason"], "tool_use");
        assert_eq!(m["id"], "msg_1");
    }
}
