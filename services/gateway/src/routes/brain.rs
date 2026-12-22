//! The company brain: a chat that answers questions from the team's own
//! sources, with a citation on every claim.
//!
//! Sources a question may use (see [`SOURCE_KINDS`]): knowledge bases,
//! connections (the MCP servers on the Connections page), repositories and
//! the code graph, memories, data sources, team skills, and the team's own
//! work: tickets, pull requests, runs, findings and the other records
//! CoderHelm keeps (`chat_work`), read only and only what the asker could
//! see in the dashboard. A question about the team's work ("what's the
//! latest on", a ticket key, a PR number, a CVE id, "what's running") is
//! pointed at that source first (`chat_hints`), and an answer that says it
//! found nothing without looking there is sent back once (`chat_agent`). By default a
//! question may use every source the asker can see; the asker can narrow it
//! by mentioning a repository or a knowledge base. Knowledge is retrieved
//! first, in code, before the model's first step; the model then reads code
//! and live data with tools, over several steps, until it can answer
//! (`chat_agent`), and an answer that hands the asker work its tools could
//! do is sent back to the tools once. Every passage and tool result is
//! registered as a citable source (`common::knowledge::answer`), and the
//! answer's citations come only from that registry: an answer that cites
//! nothing is replaced by a plain "the sources don't cover this".
//!
//! Threads belong to the person who asked; the owner can share one with the
//! team (read-only for everyone else). Viewers read shared threads and can't
//! ask. Every model call is metered under feature `brain`.
//!
//! A new kind of source (a future plugin package) joins by adding a
//! [`SourceKind`], tools whose names map to it in [`kind_of_tool`], and a
//! branch in [`run_tool`] that registers what it read; the picker, the
//! citations and the metering need nothing else.

use std::collections::HashMap;
use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::sse::Event,
    Extension, Json,
};
use common::knowledge::answer::{finalize, CodeRef, Final, Registry, SourceRef};
use common::knowledge::chunk::chunk;
use common::knowledge::extract::{extract, Kind};
use common::knowledge::search::{term_overlap, terms, Store, Titan};
use common::knowledge::{self as kb, read_data, MAX_ATTACHMENT_BYTES};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tracing::{error, info, warn};

use super::chat_agent::{self, Called, Sink, Toolbox};
use super::chat_code;
use super::plan_chat_tools::{ChatScope, Used, WorkerTools};
use super::plans::{
    invoke_mcp_tool, is_empty_tool_result, load_enabled_plugins, load_mcp_tool_cache,
    summarize_tool_result,
};
use crate::models::Claims;
use crate::AppState;
use common::repo_read::{CodeReader, GitHubHost, RepoInfo};

type Reply = Result<Json<Value>, (StatusCode, Json<Value>)>;

fn fail(status: StatusCode, message: &str) -> (StatusCode, Json<Value>) {
    (status, Json(json!({ "error": message })))
}

fn internal(context: &str, e: String) -> (StatusCode, Json<Value>) {
    error!(error = %e, "{context}");
    fail(
        StatusCode::INTERNAL_SERVER_ERROR,
        "Something went wrong. Try again.",
    )
}

fn now() -> String {
    chrono::Utc::now().to_rfc3339()
}

/// The structured line every Chat question ends with: `outcome` is
/// "answered" or "failed". The services catch and log every error, so
/// Lambda's Errors stay at 0 even while Chat fails every question; the
/// install's alarm (infra/lib/monitoring-stack.ts, CHAT_ANSWER_EVENT there)
/// reads these lines and alarms on the share that failed.
pub const CHAT_ANSWER_EVENT: &str = "chat_answer";

pub fn chat_answered(route: &str) {
    info!(
        event = CHAT_ANSWER_EVENT,
        outcome = "answered",
        route,
        "Chat answer sent"
    );
}

/// A question Chat couldn't answer for a reason that is the install's, not
/// the person's (`why`: sign_in_check, model).
pub fn chat_answer_failed(route: &str, why: &str) {
    error!(
        event = CHAT_ANSWER_EVENT,
        outcome = "failed",
        route,
        why,
        "Chat couldn't answer"
    );
}

// ── Sources a question may use ──────────────────────────────────────────────

/// One kind of source in the picker.
#[derive(Debug, Clone, Copy, Serialize)]
pub struct SourceKind {
    pub key: &'static str,
    pub label: &'static str,
    pub about: &'static str,
}

pub const SOURCE_KINDS: &[SourceKind] = &[
    SourceKind {
        key: "knowledge",
        label: "Files and pages",
        about: "Documents and pages your team added to Knowledge",
    },
    SourceKind {
        key: "connections",
        label: "Connected apps",
        about: "Apps such as Notion, Linear or Sentry, read as you ask",
    },
    SourceKind {
        key: "code",
        label: "Code",
        about: "Your team's code and how it fits together",
    },
    SourceKind {
        key: "memories",
        label: "Past work",
        about: "What CoderHelm learned from earlier work",
    },
    SourceKind {
        key: "data_sources",
        label: "Logs and data",
        about: "Logs, databases and metrics you connected, only read",
    },
    SourceKind {
        key: "skills",
        label: "Team know-how",
        about: "Your team's written skills and helpers",
    },
    SourceKind {
        key: super::chat_work::SOURCE_KEY,
        label: super::chat_work::SOURCE_LABEL,
        about: super::chat_work::SOURCE_ABOUT,
    },
    SourceKind {
        key: common::plugins::brain::SOURCE_KEY,
        label: common::plugins::brain::SOURCE_LABEL,
        about: common::plugins::brain::SOURCE_ABOUT,
    },
];

/// What one question may read.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Picks {
    /// Knowledge bases (ids); only those the asker may read are used.
    #[serde(default)]
    pub knowledge: Vec<String>,
    #[serde(default)]
    pub connections: bool,
    #[serde(default)]
    pub code: bool,
    #[serde(default)]
    pub memories: bool,
    #[serde(default)]
    pub data_sources: bool,
    #[serde(default)]
    pub skills: bool,
    /// Tickets, pull requests, runs, findings and the records CoderHelm keeps.
    #[serde(default)]
    pub work: bool,
    /// Installed plugins (ids) the question may ask; only active ones are used.
    #[serde(default)]
    pub plugins: Vec<String>,
    /// The repository skills and data sources are read for.
    #[serde(default)]
    pub repo: Option<String>,
    /// The repositories code may be read in; empty for all of the team's.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub repos: Vec<String>,
    /// Chosen by Chat (everything the asker can see), not narrowed.
    #[serde(default)]
    pub auto: bool,
}

/// Something the asker mentioned with @ to narrow a question.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Mention {
    /// `repo`, `knowledge`, or `run` (context only: the run's state goes
    /// with the question; it doesn't narrow what Chat reads).
    pub kind: String,
    /// The repository (`owner/name`), knowledge base id or run id.
    pub id: String,
}

/// What a question reads. With mentions, only what was mentioned (a
/// repository's code and past work, or a knowledge base); with picks sent
/// by an older client, those; otherwise everything the asker can see.
/// `readable` are the knowledge bases the asker may read, `repos` the
/// team's repositories.
pub fn resolve_picks(
    sent: Option<&Picks>,
    mentions: &[Mention],
    readable: &[String],
    repos: &[String],
) -> Picks {
    let mentioned = |kind: &str| -> Vec<String> {
        mentions
            .iter()
            .filter(|m| m.kind == kind)
            .map(|m| m.id.clone())
            .collect()
    };
    let m_repos: Vec<String> = mentioned("repo")
        .into_iter()
        .filter(|r| repos.contains(r))
        .collect();
    let m_kbs: Vec<String> = mentioned("knowledge")
        .into_iter()
        .filter(|k| readable.contains(k))
        .collect();
    if !m_repos.is_empty() || !m_kbs.is_empty() {
        return Picks {
            knowledge: m_kbs,
            code: !m_repos.is_empty(),
            memories: !m_repos.is_empty(),
            // Where the team's work stands is never narrowed away: it's
            // where a status question's answer lives.
            work: true,
            repo: m_repos.first().cloned(),
            repos: m_repos,
            ..Default::default()
        };
    }
    if let Some(p) = sent.filter(|p| SOURCE_KINDS.iter().any(|k| p.allows(k.key))) {
        let mut p = p.clone();
        p.knowledge.retain(|k| readable.contains(k));
        p.repos.retain(|r| repos.contains(r));
        return p;
    }
    Picks {
        knowledge: readable.to_vec(),
        connections: true,
        code: !repos.is_empty(),
        memories: !repos.is_empty(),
        data_sources: true,
        skills: true,
        work: true,
        // Every active plugin, looked up when the question is asked.
        plugins: Vec::new(),
        repo: None,
        repos: Vec::new(),
        auto: true,
    }
}

impl Picks {
    pub fn allows(&self, kind: &str) -> bool {
        match kind {
            "knowledge" => !self.knowledge.is_empty(),
            "connections" => self.connections,
            "code" => self.code,
            "memories" => self.memories,
            "data_sources" => self.data_sources,
            "skills" => self.skills,
            super::chat_work::SOURCE_KEY => self.work,
            common::plugins::brain::SOURCE_KEY => !self.plugins.is_empty(),
            _ => false,
        }
    }
}

/// The kind of source a tool reads.
pub fn kind_of_tool(name: &str) -> &'static str {
    match name {
        KNOWLEDGE_TOOL => "knowledge",
        MEMORY_TOOL => "memories",
        "read_skill" | "read_skill_file" | "ask_team_agent" => "skills",
        common::plugins::brain::ASK_TOOL => common::plugins::brain::SOURCE_KEY,
        n if super::chat_work::is_work_tool(n) => super::chat_work::SOURCE_KEY,
        super::chat_setup::SETUP => super::chat_work::SOURCE_KEY,
        super::chat_docs::TOOL => "docs",
        super::chat_web::TOOL => "web",
        n if n.starts_with("github__") || n.starts_with("graph_") => "code",
        // The app map is drawn from the code: it reads as code.
        n if common::app_map::is_tool(n) => "code",
        n if n.contains("__") => "connections",
        _ => "data_sources",
    }
}

/// A tool that reads a live system (metrics, logs, a connected monitoring
/// app or data source): a diagnosis's evidence.
pub fn is_live_tool(name: &str) -> bool {
    name != super::chat_policy::SIGN_IN_TOOL
        && matches!(kind_of_tool(name), "data_sources" | "connections")
}

const KNOWLEDGE_TOOL: &str = "search_knowledge";
const MEMORY_TOOL: &str = "search_memories";

// ── Threads ─────────────────────────────────────────────────────────────────

/// A conversation.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Thread {
    pub id: String,
    /// The asker's user id.
    pub owner: String,
    #[serde(default)]
    pub owner_email: String,
    pub title: String,
    #[serde(default)]
    pub shared: bool,
    /// Pinned to the top of its owner's chat list.
    #[serde(default)]
    pub pinned: bool,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default)]
    pub messages: u32,
    /// Where it was asked from: empty for Chat, `kb_page` for a knowledge
    /// base page's "Ask this knowledge base".
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub origin: String,
}

/// Places besides Chat a thread can start: a knowledge base page.
pub const ORIGIN_KB_PAGE: &str = "kb_page";
/// And the App map page's Ask box: the map's lookups go first.
pub const ORIGIN_APP_MAP: &str = "app_map";

/// One message of a thread.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Message {
    pub seq: u32,
    /// `user` or `assistant`.
    pub role: String,
    pub content: String,
    #[serde(default)]
    pub citations: Vec<SourceRef>,
    /// False when nothing supported an answer.
    #[serde(default = "yes")]
    pub grounded: bool,
    /// What the question could read.
    #[serde(default)]
    pub sources: Picks,
    /// What the asker mentioned with @ to narrow the question.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mentions: Vec<Mention>,
    /// Files attached to the question (names).
    #[serde(default)]
    pub attachments: Vec<String>,
    /// Tools the answer called (`{kind, label}`).
    #[serde(default)]
    pub used: Vec<Value>,
    pub at: String,
    /// The asker's rating of an answer: `up` or `down`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub feedback: Option<String>,
    /// An answer that used the app map: the parts it involves (`parts`)
    /// and, when it fits, the mini map of them (`graph`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub map: Option<Value>,
    /// An answer still being checked in the background: replaced in place
    /// by the finished one (`Keeper`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pending: bool,
    /// Standing rules the question stated, offered to keep as team rules
    /// (`{items: [{text, repos}], can_keep}`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rules: Option<Value>,
}

/// Where a thread's records are kept.
#[async_trait::async_trait]
pub(crate) trait Keep: Send + Sync {
    async fn keep(&self, team_id: &str, sk: &str, item: Value) -> Result<(), String>;
    /// The record at `sk` as stored (its text is its version), if any.
    async fn read(&self, team_id: &str, sk: &str) -> Result<Option<String>, String>;
    /// Writes `item` at `sk` only while the record is still `seen` (`None`:
    /// no record yet). `Ok(false)` when it changed in the meantime.
    async fn swap(
        &self,
        team_id: &str,
        sk: &str,
        seen: Option<&str>,
        item: &str,
    ) -> Result<bool, String>;
}

/// The settings table.
pub(crate) struct DynamoKeep(pub Arc<AppState>);

#[async_trait::async_trait]
impl Keep for DynamoKeep {
    async fn keep(&self, team_id: &str, sk: &str, item: Value) -> Result<(), String> {
        put(&self.0, team_id, sk, &item).await
    }

    async fn read(&self, team_id: &str, sk: &str) -> Result<Option<String>, String> {
        let r = self
            .0
            .dynamo
            .get_item()
            .table_name(&self.0.config.settings_table_name)
            .key("pk", AttributeValue::S(team_id.to_string()))
            .key("sk", AttributeValue::S(sk.to_string()))
            .consistent_read(true)
            .send()
            .await
            .map_err(|e| format!("read: {e}"))?;
        Ok(r.item()
            .and_then(|i| i.get("data"))
            .and_then(|d| d.as_s().ok())
            .cloned())
    }

    async fn swap(
        &self,
        team_id: &str,
        sk: &str,
        seen: Option<&str>,
        item: &str,
    ) -> Result<bool, String> {
        let mut put = self
            .0
            .dynamo
            .put_item()
            .table_name(&self.0.config.settings_table_name)
            .item("pk", AttributeValue::S(team_id.to_string()))
            .item("sk", AttributeValue::S(sk.to_string()))
            .item("data", AttributeValue::S(item.to_string()));
        put = match seen {
            Some(text) => put
                .condition_expression("#d = :seen")
                .expression_attribute_names("#d", "data")
                .expression_attribute_values(":seen", AttributeValue::S(text.to_string())),
            None => put.condition_expression("attribute_not_exists(sk)"),
        };
        match put.send().await {
            Ok(_) => Ok(true),
            Err(e)
                if e.as_service_error()
                    .is_some_and(|se| se.is_conditional_check_failed_exception()) =>
            {
                Ok(false)
            }
            Err(e) => Err(format!("swap: {e}")),
        }
    }
}

/// Times a thread write re-reads the thread when someone else changed it
/// between its read and its write.
const THREAD_TRIES: usize = 8;

/// Records that the thread holds at least `at_least` messages, on the
/// thread as it is now: re-read and written only while unchanged, so a
/// rename, a pin, a share or a later exchange made meanwhile is kept and
/// the count never goes back. `thread` is used only when there is no
/// record yet (a new thread).
pub(crate) async fn keep_thread(
    store: &dyn Keep,
    team_id: &str,
    thread: &Thread,
    at_least: u32,
) -> Result<(), String> {
    let sk = thread_sk(&thread.id);
    for _ in 0..THREAD_TRIES {
        let seen = store.read(team_id, &sk).await?;
        let mut now_thread = seen
            .as_deref()
            .and_then(|s| serde_json::from_str::<Thread>(s).ok())
            .unwrap_or_else(|| thread.clone());
        now_thread.messages = now_thread.messages.max(at_least);
        now_thread.updated_at = now();
        let text = serde_json::to_string(&now_thread).map_err(|e| format!("thread: {e}"))?;
        if store.swap(team_id, &sk, seen.as_deref(), &text).await? {
            return Ok(());
        }
    }
    Err(format!("thread changed on each of {THREAD_TRIES} tries"))
}

/// Keeps one exchange: the question, the answer (at `seq + 1`, so a later
/// keep of the same exchange replaces it in place) and the thread's count
/// ([`keep_thread`], on the thread as it is now).
pub(crate) async fn keep_exchange(
    store: &dyn Keep,
    team_id: &str,
    thread: &Thread,
    question: &Message,
    answer: &Message,
) -> Result<(), String> {
    store
        .keep(
            team_id,
            &message_sk(&thread.id, question.seq),
            serde_json::to_value(question).unwrap_or_default(),
        )
        .await?;
    store
        .keep(
            team_id,
            &message_sk(&thread.id, answer.seq),
            serde_json::to_value(answer).unwrap_or_default(),
        )
        .await?;
    keep_thread(store, team_id, thread, question.seq + 2).await
}

/// What a kept pending answer becomes when its run fails, and what a pending
/// answer left behind by a run that was stopped reads as.
pub const COULDNT_FINISH: &str = "Chat couldn't finish this answer. Ask again to run it once more.";

/// A pending answer older than this has no run behind it any more (every
/// run ends well inside the streaming function's limit).
pub const STALE_PENDING: std::time::Duration = std::time::Duration::from_secs(600);

/// A pending answer whose run can no longer be going reads as unfinished,
/// never as "still checking" for good.
pub fn settle_stale(messages: &mut [Message], at: chrono::DateTime<chrono::Utc>) {
    for m in messages.iter_mut().filter(|m| m.pending) {
        let since = chrono::DateTime::parse_from_rfc3339(&m.at)
            .map(|t| at.signed_duration_since(t.with_timezone(&chrono::Utc)))
            .ok();
        let stale = since.is_none_or(|d| d.num_seconds() >= STALE_PENDING.as_secs() as i64);
        if stale {
            m.pending = false;
            m.grounded = false;
            m.content = COULDNT_FINISH.to_string();
        }
    }
}

/// An answer that goes on in the background is kept as pending, with its
/// question, so the thread shows it; the finished answer replaces it in
/// place ([`keep_exchange`] at the same `seq`), and a run that fails after
/// that leaves [`COULDNT_FINISH`] there instead ([`settled`]).
pub(crate) struct Keeper<'a> {
    pub store: &'a dyn Keep,
    pub team_id: String,
    pub thread: Thread,
    pub question: Message,
    /// A pending answer was (or may have been) kept.
    pub kept: std::sync::atomic::AtomicBool,
}

impl<'a> Keeper<'a> {
    pub fn new(store: &'a dyn Keep, team_id: String, thread: Thread, question: Message) -> Self {
        Keeper {
            store,
            team_id,
            thread,
            question,
            kept: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// The answer at its place in the thread.
    pub fn answer_msg(&self, text: &str, pending: bool) -> Message {
        Message {
            seq: self.question.seq + 1,
            role: "assistant".into(),
            content: text.to_string(),
            grounded: !pending,
            at: now(),
            pending,
            ..Default::default()
        }
    }

    fn was_kept(&self) -> bool {
        self.kept.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// After a pending answer was kept and the run failed: the pending one
    /// is replaced by [`COULDNT_FINISH`]. Nothing is written when no pending
    /// answer was kept.
    pub async fn settle_failed(&self) {
        if !self.was_kept() {
            return;
        }
        let failed = Message {
            grounded: false,
            ..self.answer_msg(COULDNT_FINISH, false)
        };
        if let Err(e) = keep_exchange(
            self.store,
            &self.team_id,
            &self.thread,
            &self.question,
            &failed,
        )
        .await
        {
            error!(error = %e, "Chat pending answer not settled");
        }
    }

    /// Keeps the finished answer in place of a pending one. When that write
    /// fails after a pending answer was kept, the pending one is settled.
    pub async fn finish(&self, answer: &Message) -> Result<(), String> {
        let saved = keep_exchange(
            self.store,
            &self.team_id,
            &self.thread,
            &self.question,
            answer,
        )
        .await;
        if saved.is_err() {
            self.settle_failed().await;
        }
        saved
    }
}

/// Runs an answer. One that fails (`None`) or panics after a pending answer
/// was kept leaves [`COULDNT_FINISH`] in its place, never the pending one.
pub(crate) async fn settled<T>(
    keeper: &Keeper<'_>,
    run: impl std::future::Future<Output = Option<T>>,
) -> Option<T> {
    use futures::FutureExt;
    match std::panic::AssertUnwindSafe(run).catch_unwind().await {
        Ok(Some(out)) => Some(out),
        Ok(None) => {
            keeper.settle_failed().await;
            None
        }
        Err(_) => {
            error!("Chat answer stopped on a panic");
            keeper.settle_failed().await;
            None
        }
    }
}

#[async_trait::async_trait]
impl chat_agent::Background for Keeper<'_> {
    async fn started(&self, holding: &str) {
        // Marked first: a write that fails half way may still have kept it.
        self.kept.store(true, std::sync::atomic::Ordering::SeqCst);
        let pending = self.answer_msg(holding, true);
        if let Err(e) = keep_exchange(
            self.store,
            &self.team_id,
            &self.thread,
            &self.question,
            &pending,
        )
        .await
        {
            error!(error = %e, "Chat pending answer not kept");
        }
    }
}

/// Largest mini map kept with a message (a message is one stored record);
/// a larger one keeps only its parts, for the App map link.
pub const MAX_KEPT_MAP_BYTES: usize = 200_000;

/// The mini map as kept with its message.
pub fn kept_map(map: Option<Value>) -> Option<Value> {
    let m = map?;
    if m.to_string().len() <= MAX_KEPT_MAP_BYTES {
        return Some(m);
    }
    Some(json!({ "parts": m["parts"] }))
}

fn yes() -> bool {
    true
}

fn thread_sk(id: &str) -> String {
    format!("BRAIN#T#{id}")
}

fn message_prefix(thread_id: &str) -> String {
    format!("BRAIN#M#{thread_id}#")
}

fn message_sk(thread_id: &str, seq: u32) -> String {
    format!("BRAIN#M#{thread_id}#{seq:06}")
}

/// Anyone on the team reads a shared thread; only its owner reads a private one.
pub fn can_read(t: &Thread, user_id: &str) -> bool {
    t.owner == user_id || t.shared
}

/// Only the owner asks in, renames, shares or deletes a thread.
pub fn can_write(t: &Thread, user_id: &str) -> bool {
    t.owner == user_id
}

fn record<T: Serialize>(team_id: &str, sk: &str, v: &T) -> HashMap<String, AttributeValue> {
    HashMap::from([
        ("pk".into(), AttributeValue::S(team_id.to_string())),
        ("sk".into(), AttributeValue::S(sk.to_string())),
        (
            "data".into(),
            AttributeValue::S(serde_json::to_string(v).unwrap_or_default()),
        ),
    ])
}

async fn put<T: Serialize>(state: &AppState, team_id: &str, sk: &str, v: &T) -> Result<(), String> {
    state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .set_item(Some(record(team_id, sk, v)))
        .send()
        .await
        .map(|_| ())
        .map_err(|e| format!("put: {e}"))
}

async fn query<T: for<'de> Deserialize<'de>>(
    state: &AppState,
    team_id: &str,
    prefix: &str,
) -> Result<Vec<T>, String> {
    let mut out = Vec::new();
    let mut start: Option<HashMap<String, AttributeValue>> = None;
    loop {
        let r = state
            .dynamo
            .query()
            .table_name(&state.config.settings_table_name)
            .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
            .expression_attribute_values(":pk", AttributeValue::S(team_id.to_string()))
            .expression_attribute_values(":p", AttributeValue::S(prefix.to_string()))
            .set_exclusive_start_key(start.take())
            .send()
            .await
            .map_err(|e| format!("query: {e}"))?;
        out.extend(r.items().iter().filter_map(read_data::<T>));
        match r.last_evaluated_key() {
            Some(k) if !k.is_empty() => start = Some(k.clone()),
            _ => break,
        }
    }
    Ok(out)
}

async fn get_thread_record(
    state: &AppState,
    team_id: &str,
    id: &str,
) -> Result<Option<Thread>, String> {
    if !kb::valid_id(id) {
        return Ok(None);
    }
    let r = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S(thread_sk(id)))
        .consistent_read(true)
        .send()
        .await
        .map_err(|e| format!("thread: {e}"))?;
    Ok(r.item().and_then(read_data::<Thread>))
}

fn thread_json(t: &Thread, user_id: &str) -> Value {
    json!({
        "id": t.id,
        "title": t.title,
        "shared": t.shared,
        // Pins are the owner's own; a shared chat is never pinned for others.
        "pinned": t.pinned && t.owner == user_id,
        "mine": t.owner == user_id,
        "owner_email": t.owner_email,
        "created_at": t.created_at,
        "updated_at": t.updated_at,
        "messages": t.messages,
        "origin": t.origin,
    })
}

/// GET /api/brain/threads — your threads and the ones shared with the team.
pub async fn list_threads(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Reply {
    let mut threads: Vec<Thread> = query(&state, &claims.team_id, "BRAIN#T#")
        .await
        .map_err(|e| internal("chat threads", e))?;
    threads.retain(|t| can_read(t, &claims.sub));
    threads.sort_by(|a, b| b.updated_at.cmp(&a.updated_at));
    threads.truncate(200);
    Ok(Json(json!({
        "threads": threads.iter().map(|t| thread_json(t, &claims.sub)).collect::<Vec<_>>(),
        "can_ask": claims.holder().holds("brain_ask"),
    })))
}

/// GET /api/brain/threads/:id — one thread's messages.
pub async fn get_thread(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
) -> Reply {
    let t = get_thread_record(&state, &claims.team_id, &id)
        .await
        .map_err(|e| internal("chat thread", e))?
        .filter(|t| can_read(t, &claims.sub))
        .ok_or_else(|| fail(StatusCode::NOT_FOUND, "No such thread."))?;
    let mut messages: Vec<Message> = query(&state, &claims.team_id, &message_prefix(&t.id))
        .await
        .map_err(|e| internal("chat messages", e))?;
    messages.sort_by_key(|m| m.seq);
    settle_stale(&mut messages, chrono::Utc::now());
    Ok(Json(json!({
        "thread": thread_json(&t, &claims.sub),
        "messages": messages,
        "can_ask": can_write(&t, &claims.sub) && claims.holder().holds("brain_ask"),
    })))
}

#[derive(Debug, Deserialize)]
pub struct ThreadUpdate {
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub shared: Option<bool>,
    #[serde(default)]
    pub pinned: Option<bool>,
}

/// How many chats one person may pin.
pub const MAX_PINNED: usize = 5;

/// Whether one more chat may be pinned, given the owner's chats.
pub fn may_pin(threads: &[Thread], owner: &str, id: &str) -> bool {
    threads
        .iter()
        .filter(|t| t.owner == owner && t.pinned && t.id != id)
        .count()
        < MAX_PINNED
}

/// PUT /api/brain/threads/:id — rename, share with the team, or pin.
pub async fn update_thread(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
    Json(body): Json<ThreadUpdate>,
) -> Reply {
    if claims.require_role(1).is_err() {
        return Err(fail(StatusCode::FORBIDDEN, "Viewers can't change threads."));
    }
    let mut t = get_thread_record(&state, &claims.team_id, &id)
        .await
        .map_err(|e| internal("chat thread", e))?
        .filter(|t| can_read(t, &claims.sub))
        .ok_or_else(|| fail(StatusCode::NOT_FOUND, "No such thread."))?;
    if !can_write(&t, &claims.sub) {
        return Err(fail(
            StatusCode::FORBIDDEN,
            "Only the person who started a thread can change it.",
        ));
    }
    if let Some(title) = body.title {
        let title = title.trim();
        if title.is_empty() || title.chars().count() > 120 {
            return Err(fail(
                StatusCode::BAD_REQUEST,
                "Give the thread a title under 120 characters.",
            ));
        }
        t.title = title.to_string();
    }
    if let Some(shared) = body.shared {
        t.shared = shared;
    }
    if let Some(pinned) = body.pinned {
        if pinned && !t.pinned {
            let all: Vec<Thread> = query(&state, &claims.team_id, "BRAIN#T#")
                .await
                .map_err(|e| internal("chat threads", e))?;
            if !may_pin(&all, &claims.sub, &t.id) {
                return Err(fail(
                    StatusCode::BAD_REQUEST,
                    &format!("You can pin up to {MAX_PINNED} chats. Unpin one first."),
                ));
            }
        }
        t.pinned = pinned;
    }
    put(&state, &claims.team_id, &thread_sk(&t.id), &t)
        .await
        .map_err(|e| internal("chat thread save", e))?;
    Ok(Json(json!({ "thread": thread_json(&t, &claims.sub) })))
}

/// DELETE /api/brain/threads/:id — the thread and its messages.
pub async fn delete_thread(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
) -> Reply {
    if claims.require_role(1).is_err() {
        return Err(fail(StatusCode::FORBIDDEN, "Viewers can't delete threads."));
    }
    let store = DynamoThreads(&state);
    let t = store
        .thread(&claims.team_id, &id)
        .await
        .map_err(|e| internal("chat thread", e))?;
    match delete_verdict(t.as_ref(), &claims.sub) {
        Verdict::NotFound => Err(fail(StatusCode::NOT_FOUND, "No such thread.")),
        Verdict::NotYours => Err(fail(
            StatusCode::FORBIDDEN,
            "Only the person who started a thread can delete it.",
        )),
        Verdict::Delete => {
            store
                .remove(&claims.team_id, &id)
                .await
                .map_err(|e| internal("chat delete", e))?;
            Ok(Json(json!({ "ok": true })))
        }
    }
}

/// How many chats one bulk delete takes.
pub const MAX_BULK_DELETE: usize = 100;

#[derive(Debug, Deserialize)]
pub struct BulkDelete {
    pub ids: Vec<String>,
}

/// What became of one id in a bulk delete.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DeleteOutcome {
    pub id: String,
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Whether a caller may delete a thread, given the record found under their
/// own team (`None` when there is none). The single and the bulk delete both
/// decide here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    Delete,
    /// Missing, or someone else's private thread: answered the same, so an
    /// id never tells whether another person's chat exists.
    NotFound,
    /// A teammate's shared thread: readable, not theirs to delete.
    NotYours,
}

pub fn delete_verdict(t: Option<&Thread>, user_id: &str) -> Verdict {
    match t {
        Some(t) if can_read(t, user_id) => {
            if can_write(t, user_id) {
                Verdict::Delete
            } else {
                Verdict::NotYours
            }
        }
        _ => Verdict::NotFound,
    }
}

/// The ids of a bulk delete, checked: at least one, at most
/// [`MAX_BULK_DELETE`], blanks and repeats dropped (order kept).
pub fn bulk_ids(ids: &[String]) -> Result<Vec<String>, String> {
    let mut seen = std::collections::HashSet::new();
    let ids: Vec<String> = ids
        .iter()
        .map(|id| id.trim().to_string())
        .filter(|id| !id.is_empty() && seen.insert(id.clone()))
        .collect();
    if ids.is_empty() {
        return Err("Pick at least one chat to delete.".into());
    }
    if ids.len() > MAX_BULK_DELETE {
        return Err(format!("Delete up to {MAX_BULK_DELETE} chats at a time."));
    }
    Ok(ids)
}

/// Where threads live: the settings table in production, a map in tests.
/// Every call is scoped to one team; a thread of another team is never read.
pub(crate) trait ThreadStore {
    async fn thread(&self, team_id: &str, id: &str) -> Result<Option<Thread>, String>;
    /// The thread and all its messages.
    async fn remove(&self, team_id: &str, id: &str) -> Result<(), String>;
}

pub(crate) struct DynamoThreads<'a>(pub &'a AppState);

impl ThreadStore for DynamoThreads<'_> {
    async fn thread(&self, team_id: &str, id: &str) -> Result<Option<Thread>, String> {
        get_thread_record(self.0, team_id, id).await
    }

    async fn remove(&self, team_id: &str, id: &str) -> Result<(), String> {
        let state = self.0;
        let messages: Vec<Message> = query(state, team_id, &message_prefix(id)).await?;
        for sk in messages
            .iter()
            .map(|m| message_sk(id, m.seq))
            .chain(std::iter::once(thread_sk(id)))
        {
            state
                .dynamo
                .delete_item()
                .table_name(&state.config.settings_table_name)
                .key("pk", AttributeValue::S(team_id.to_string()))
                .key("sk", AttributeValue::S(sk))
                .send()
                .await
                .map_err(|e| format!("delete: {e}"))?;
        }
        Ok(())
    }
}

/// Deletes each id the caller may delete, a few at a time, and says what
/// became of every one, in the order asked. One failure stops nothing else.
pub(crate) async fn delete_many<S: ThreadStore>(
    store: &S,
    team_id: &str,
    user_id: &str,
    ids: &[String],
) -> Vec<DeleteOutcome> {
    use futures::stream::{self, StreamExt};
    stream::iter(ids.iter().cloned())
        .map(|id| async move {
            let refused = |msg: &str| DeleteOutcome {
                id: id.clone(),
                ok: false,
                error: Some(msg.to_string()),
            };
            let t = match store.thread(team_id, &id).await {
                Ok(t) => t,
                Err(e) => {
                    error!(error = %e, "chat bulk delete: read");
                    return refused("Something went wrong. Try again.");
                }
            };
            match delete_verdict(t.as_ref(), user_id) {
                Verdict::NotFound => refused("No such chat."),
                Verdict::NotYours => refused("Only the person who started a chat can delete it."),
                Verdict::Delete => match store.remove(team_id, &id).await {
                    Ok(()) => DeleteOutcome {
                        id: id.clone(),
                        ok: true,
                        error: None,
                    },
                    Err(e) => {
                        error!(error = %e, "chat bulk delete");
                        refused("Something went wrong. Try again.")
                    }
                },
            }
        })
        .buffered(8)
        .collect()
        .await
}

/// POST /api/brain/threads/delete — several of the caller's own threads at
/// once (`{"ids": [...]}`, up to [`MAX_BULK_DELETE`]), with the same checks as
/// the single delete. Answers with one result per id: `{"results": [{"id",
/// "ok", "error"?}], "deleted", "failed"}`.
pub async fn delete_threads(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<BulkDelete>,
) -> Reply {
    if claims.require_role(1).is_err() {
        return Err(fail(StatusCode::FORBIDDEN, "Viewers can't delete threads."));
    }
    let ids = bulk_ids(&body.ids).map_err(|m| fail(StatusCode::BAD_REQUEST, &m))?;
    let results = delete_many(&DynamoThreads(&state), &claims.team_id, &claims.sub, &ids).await;
    let deleted = results.iter().filter(|r| r.ok).count();
    info!(
        team_id = %claims.team_id,
        deleted,
        failed = results.len() - deleted,
        "chat bulk delete"
    );
    Ok(Json(json!({
        "results": results,
        "deleted": deleted,
        "failed": results.len() - deleted,
    })))
}

// ── What can be picked ──────────────────────────────────────────────────────

/// The team's enabled repositories: name, default branch, and the role
/// (and description, when one is stored) the team gave each. Every member
/// who may ask reads every enabled repository; CoderHelm has no narrower
/// repository access to honor.
pub(crate) async fn load_repos(state: &AppState, team_id: &str) -> Vec<RepoInfo> {
    let mut out = Vec::new();
    let mut start: Option<HashMap<String, AttributeValue>> = None;
    loop {
        let r = state
            .dynamo
            .query()
            .table_name(&state.config.repos_table_name)
            .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
            .expression_attribute_values(":pk", AttributeValue::S(team_id.to_string()))
            .expression_attribute_values(":p", AttributeValue::S("REPO#".into()))
            .set_exclusive_start_key(start.take())
            .send()
            .await;
        let Ok(r) = r else {
            warn!(team_id, "Chat: couldn't read the team's repositories");
            break;
        };
        for item in r.items() {
            let s = |k: &str| {
                item.get(k)
                    .and_then(|v| v.as_s().ok())
                    .map(|v| v.trim().to_string())
                    .filter(|v| !v.is_empty())
            };
            let enabled = item
                .get("enabled")
                .and_then(|v| v.as_bool().ok())
                .copied()
                .unwrap_or(false);
            let Some(name) = s("repo_name").filter(|n| n.contains('/')) else {
                continue;
            };
            if enabled {
                out.push(RepoInfo {
                    branch: s("default_branch").unwrap_or_else(|| "main".into()),
                    role: s("role"),
                    description: s("description"),
                    name,
                });
            }
        }
        match r.last_evaluated_key() {
            Some(k) if !k.is_empty() && out.len() < 500 => start = Some(k.clone()),
            _ => break,
        }
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

/// Repository names to default branches.
fn branches(repos: &[RepoInfo]) -> HashMap<String, String> {
    repos
        .iter()
        .map(|r| (r.name.clone(), r.branch.clone()))
        .collect()
}

/// GET /api/brain/sources — what the picker offers this person.
pub async fn sources(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Reply {
    let st = super::knowledge::store(&state);
    let (bases, plugins, repos) = tokio::join!(
        st.bases(&claims.team_id),
        load_enabled_plugins(&state, &claims.team_id),
        load_repos(&state, &claims.team_id),
    );
    let mut knowledge = Vec::new();
    for b in bases
        .map_err(|e| internal("knowledge bases", e))?
        .into_iter()
        .filter(|b| {
            b.readable_by(super::knowledge::reader_role(&claims.holder()))
                && b.open_to(&super::knowledge::person(&claims))
        })
    {
        let files = st.files(&claims.team_id, &b.id).await.unwrap_or_default();
        let ready = files.iter().filter(|f| f.ready_version > 0).count();
        let sources = super::knowledge_sources::sources_of(&state, &claims.team_id, &b.id).await;
        let kinds = super::knowledge_sources::kinds(&files, &sources);
        knowledge.push(json!({
            "id": b.id, "name": b.name, "ready": ready, "authoritative": b.authoritative,
            // What the base holds: `upload` and each connected app (`notion`).
            "kind": kinds.iter().find(|k| *k != "upload").cloned().unwrap_or_else(|| "upload".into()),
            "kinds": kinds,
        }));
    }
    knowledge.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    let remote = super::mcp_servers::runtime(&state, &claims.team_id)
        .usable(Some(&claims.email))
        .await;
    let mut connections: Vec<Value> = remote
        .iter()
        .map(|(r, _)| json!({ "id": r.id, "name": r.name }))
        .collect();
    connections.extend(
        plugins
            .iter()
            .filter(|(id, creds, _)| *creds && !remote.iter().any(|(r, _)| &r.id == id))
            .map(|(id, _, _)| json!({ "id": id })),
    );
    let repo_names: Vec<&String> = repos.iter().map(|r| &r.name).collect();
    let plugins = common::plugins::brain::sources(&plugin_kv(&state), &claims.team_id).await;
    let kinds: Vec<&SourceKind> = SOURCE_KINDS
        .iter()
        .filter(|k| k.key != common::plugins::brain::SOURCE_KEY || !plugins.is_empty())
        .collect();
    Ok(Json(json!({
        "kinds": kinds,
        "plugins": plugins,
        "knowledge": knowledge,
        "connections": connections,
        "repos": repo_names,
        // The repositories with what each is for, for @ mentions.
        "repositories": repos.iter().map(|r| json!({
            "name": r.name, "short": r.short(), "role": r.role,
        })).collect::<Vec<_>>(),
        "can_ask": claims.holder().holds("brain_ask"),
    })))
}

// ── Starter questions ───────────────────────────────────────────────────────

/// A recent run, as starter questions use it.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RecentRun {
    pub title: String,
    pub repo: String,
    pub id: String,
    pub status: String,
}

/// A question the empty chat offers: the words, where they come from, and
/// the sources it turns on when picked.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Starter {
    pub question: String,
    pub why: String,
    pub sources: Picks,
    /// Runs the question is about (as `run` mentions), sent back with it.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub mentions: Vec<Mention>,
}

/// How many starter questions the empty chat shows.
pub const STARTERS: usize = 4;

/// The starter that asks what is waiting on the person.
pub const NEEDS_ME_STARTER: &str = "What needs my answer?";

fn short_repo(repo: &str) -> &str {
    repo.rsplit('/').next().unwrap_or(repo)
}

/// At most `max` characters, cut at a word with an ellipsis.
fn clip(text: &str, max: usize) -> String {
    let text = text.trim();
    if text.chars().count() <= max {
        return text.to_string();
    }
    let cut: String = text.chars().take(max).collect();
    let cut = cut.rsplit_once(' ').map_or(cut.as_str(), |(head, _)| head);
    format!("{}…", cut.trim_end_matches([',', '.', ':', ';', '-']))
}

/// Starter questions from the team's own data: a knowledge base the person
/// may read (`(id, name)`, ready ones first), a recent run's work in its
/// repository, how a repository is laid out, and what was learned from past
/// work. Each one turns on exactly the sources that can answer it. Nothing
/// is invented: with no knowledge, repositories or runs the list is empty.
pub fn starter_questions(
    bases: &[(String, String)],
    repos: &[String],
    runs: &[RecentRun],
) -> Vec<Starter> {
    let mut out: Vec<Starter> = Vec::new();
    let push = |s: Starter, out: &mut Vec<Starter>| {
        if out.len() < STARTERS && !out.iter().any(|o| o.question == s.question) {
            out.push(s);
        }
    };
    let base_q = |(id, name): &(String, String)| Starter {
        question: format!("What should I know from {}?", clip(name, 60)),
        why: format!("From {}", clip(name, 60)),
        sources: Picks {
            knowledge: vec![id.clone()],
            ..Default::default()
        },
        mentions: Vec::new(),
    };
    let code = |repo: &str| Picks {
        code: true,
        repo: Some(repo.to_string()),
        ..Default::default()
    };
    let run_qs: Vec<Starter> = runs
        .iter()
        .filter(|r| !r.title.trim().is_empty() && repos.contains(&r.repo))
        .map(|r| Starter {
            question: format!("What's the latest on “{}”?", clip(&r.title, 70)),
            why: format!("From recent work in {}", short_repo(&r.repo)),
            // Where it stands is in the ticket, its pull requests and runs;
            // the code is context.
            sources: Picks {
                work: true,
                ..code(&r.repo)
            },
            mentions: Vec::new(),
        })
        .collect();
    // The repository people work in most lately leads.
    let main_repo = runs
        .iter()
        .map(|r| &r.repo)
        .find(|r| repos.contains(r))
        .or(repos.first());

    // What waits on the person leads: it's what they have to act on. The
    // answer reads every source for them (`chat_work_needs`), so it's
    // offered whenever there's work to read, not only when a run waits.
    let waiting = runs
        .iter()
        .filter(|r| r.status == common::run_status::NEEDS_INPUT && valid_run_id(&r.id))
        .count();
    if waiting > 0 || !repos.is_empty() {
        push(
            Starter {
                question: NEEDS_ME_STARTER.into(),
                why: match waiting {
                    0 => "Runs, tickets and pull requests waiting on you".into(),
                    1 => "1 run is waiting on an answer".into(),
                    n => format!("{n} runs are waiting on an answer"),
                },
                sources: Picks {
                    work: true,
                    ..Default::default()
                },
                mentions: Vec::new(),
            },
            &mut out,
        );
    }
    if let Some(b) = bases.first() {
        push(base_q(b), &mut out);
    }
    if let Some(q) = run_qs.first() {
        push(q.clone(), &mut out);
    }
    if let Some(repo) = main_repo {
        push(
            Starter {
                question: format!("How is {} put together?", short_repo(repo)),
                why: format!("From the {} code", short_repo(repo)),
                sources: code(repo),
                mentions: Vec::new(),
            },
            &mut out,
        );
        push(
            Starter {
                question: format!(
                    "What should a new teammate know about {}?",
                    short_repo(repo)
                ),
                why: format!("From past work in {}", short_repo(repo)),
                sources: Picks {
                    memories: true,
                    repo: Some(repo.clone()),
                    ..Default::default()
                },
                mentions: Vec::new(),
            },
            &mut out,
        );
    }
    // Fill what is left with more of the same kinds.
    for b in bases.iter().skip(1) {
        push(base_q(b), &mut out);
    }
    for q in run_qs.into_iter().skip(1) {
        push(q, &mut out);
    }
    out
}

/// The team's latest run titles and repositories, newest first.
async fn recent_runs(state: &AppState, team_id: &str) -> Vec<RecentRun> {
    let r = state
        .dynamo
        .query()
        .table_name(&state.config.runs_table_name)
        .key_condition_expression("team_id = :tid")
        .expression_attribute_values(":tid", AttributeValue::S(team_id.to_string()))
        .projection_expression("#t, #r, run_id, #s")
        .expression_attribute_names("#t", "title")
        .expression_attribute_names("#r", "repo")
        .expression_attribute_names("#s", "status")
        .scan_index_forward(false)
        .limit(25)
        .send()
        .await;
    match r {
        Ok(r) => r
            .items()
            .iter()
            .map(|item| {
                let s = |k: &str| {
                    item.get(k)
                        .and_then(|v| v.as_s().ok())
                        .cloned()
                        .unwrap_or_default()
                };
                RecentRun {
                    title: s("title"),
                    repo: s("repo"),
                    id: s("run_id"),
                    status: s("status"),
                }
            })
            .collect(),
        Err(e) => {
            warn!(error = %e, "Chat starters: couldn't read recent runs");
            Vec::new()
        }
    }
}

/// GET /api/brain/starters — questions for the empty chat, built from the
/// knowledge this person may read, the team's repositories and recent runs.
pub async fn starters(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Reply {
    let st = super::knowledge::store(&state);
    let (bases, repos, runs) = tokio::join!(
        st.bases(&claims.team_id),
        load_repos(&state, &claims.team_id),
        recent_runs(&state, &claims.team_id),
    );
    let me = super::knowledge::person(&claims);
    let mut readable: Vec<_> = super::knowledge::chat_readable(
        bases.map_err(|e| internal("knowledge bases", e))?,
        &claims.holder(),
        &me,
    );
    readable.sort_by(|a, b| a.name.cmp(&b.name));
    // Bases with something to read come first; at most a few are checked.
    let mut ready = Vec::new();
    for b in readable.into_iter().take(6) {
        let files = st.files(&claims.team_id, &b.id).await.unwrap_or_default();
        if files.iter().any(|f| f.ready_version > 0) {
            ready.push((b.id, b.name));
        }
    }
    let repo_names: Vec<String> = repos.into_iter().map(|r| r.name).collect();
    Ok(Json(json!({
        "starters": starter_questions(&ready, &repo_names, &runs),
    })))
}

// ── Feedback on answers ─────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
pub struct FeedbackBody {
    /// `up`, `down`, or null to clear.
    #[serde(default)]
    pub rating: Option<String>,
}

/// Is `rating` one an answer may carry (`None` clears it)?
pub fn valid_rating(rating: Option<&str>) -> bool {
    matches!(rating, None | Some("up") | Some("down"))
}

/// PUT /api/brain/threads/:id/messages/:seq/feedback — the asker rates an
/// answer up or down (or clears the rating).
pub async fn rate_message(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path((id, seq)): Path<(String, u32)>,
    Json(body): Json<FeedbackBody>,
) -> Reply {
    if claims.require_role(1).is_err() {
        return Err(fail(StatusCode::FORBIDDEN, "Viewers can't rate answers."));
    }
    if !valid_rating(body.rating.as_deref()) {
        return Err(fail(StatusCode::BAD_REQUEST, "Rate an answer up or down."));
    }
    let t = get_thread_record(&state, &claims.team_id, &id)
        .await
        .map_err(|e| internal("chat thread", e))?
        .filter(|t| can_read(t, &claims.sub))
        .ok_or_else(|| fail(StatusCode::NOT_FOUND, "No such thread."))?;
    if !can_write(&t, &claims.sub) {
        return Err(fail(
            StatusCode::FORBIDDEN,
            "Only the person who asked can rate its answers.",
        ));
    }
    let r = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S(claims.team_id.clone()))
        .key("sk", AttributeValue::S(message_sk(&t.id, seq)))
        .consistent_read(true)
        .send()
        .await
        .map_err(|e| internal("chat message", e.to_string()))?;
    let mut m = r
        .item()
        .and_then(read_data::<Message>)
        .filter(|m| m.role == "assistant")
        .ok_or_else(|| fail(StatusCode::NOT_FOUND, "No such answer."))?;
    m.feedback = body.rating;
    put(&state, &claims.team_id, &message_sk(&t.id, seq), &m)
        .await
        .map_err(|e| internal("chat message save", e))?;
    // A rated answer from named knowledge bases counts in their usage (a
    // thumbs down lists the question under "no good answer").
    if let Some(r) = m.feedback.as_deref() {
        let asked = state
            .dynamo
            .get_item()
            .table_name(&state.config.settings_table_name)
            .key("pk", AttributeValue::S(claims.team_id.clone()))
            .key(
                "sk",
                AttributeValue::S(message_sk(&t.id, seq.saturating_sub(1))),
            )
            .send()
            .await
            .ok()
            .and_then(|o| o.item().and_then(read_data::<Message>));
        if let Some(q) = asked {
            use common::knowledge::usage;
            let kbs: Vec<String> = q
                .mentions
                .iter()
                .filter(|x| x.kind == "knowledge")
                .map(|x| x.id.clone())
                .collect();
            let evs = usage::events(
                &kbs,
                if t.origin == ORIGIN_KB_PAGE {
                    usage::surface::PAGE
                } else {
                    usage::surface::CHAT
                },
                &claims.email,
                &t.id,
                &q.content,
                &[],
                &[],
                if r == "down" {
                    usage::outcome::RATED_DOWN
                } else {
                    usage::outcome::RATED_UP
                },
                &now(),
            );
            usage::log(
                &state.dynamo,
                &state.config.settings_table_name,
                &claims.team_id,
                &evs,
            )
            .await;
        }
    }
    info!(
        team_id = %claims.team_id,
        thread = %t.id,
        seq,
        rating = m.feedback.as_deref().unwrap_or("none"),
        grounded = m.grounded,
        "Chat: answer rated"
    );
    Ok(Json(json!({ "ok": true, "feedback": m.feedback })))
}

/// POST /api/brain/token — a five-minute token for `/api/brain/stream`,
/// minted only for someone holding `brain_ask` (the auth middleware decides
/// this route from its capability). Its audience is the brain's own, so it
/// is never accepted as a session or a plan chat token.
pub async fn stream_token(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    proof: Option<Extension<crate::auth::jwt::SignInProof>>,
) -> Reply {
    if claims.require_role(1).is_err() {
        return Err(fail(
            StatusCode::FORBIDDEN,
            "Your role can't ask questions.",
        ));
    }
    let token = crate::auth::jwt::create_scoped_token(
        &claims,
        &proof.map(|p| p.0).unwrap_or_default(),
        crate::auth::jwt::BRAIN_AUDIENCE,
        &state.secrets.jwt_secret,
        300,
    )
    .map_err(|e| internal("chat token", e.to_string()))?;
    Ok(Json(json!({ "token": token })))
}

#[derive(Debug, Deserialize)]
pub struct AttachmentBody {
    pub name: String,
    pub size: u64,
}

/// POST /api/brain/attachments — a signed upload for a file attached to a
/// question (kept in the asker's own folder).
pub async fn create_attachment(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<AttachmentBody>,
) -> Reply {
    if claims.require_role(1).is_err() {
        return Err(fail(StatusCode::FORBIDDEN, "Viewers can't ask questions."));
    }
    let name = kb::clean_file_name(&body.name);
    let kind = super::knowledge::check_upload(&name, body.size, MAX_ATTACHMENT_BYTES)
        .map_err(|m| fail(StatusCode::BAD_REQUEST, &m))?;
    let id = kb::new_id();
    let key = kb::attachment_key(&claims.team_id, &user_folder(&claims.sub), &id);
    let upload = super::knowledge::presign_put(&state, &key, kind.content_type(), body.size)
        .await
        .map_err(|e| internal("attachment upload url", e))?;
    Ok(Json(json!({ "id": id, "name": name, "upload": upload })))
}

/// The user id as a folder name (`USER#x` → `USER_x`).
fn user_folder(user_id: &str) -> String {
    user_id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

// ── Asking ──────────────────────────────────────────────────────────────────

const CHAT_SYSTEM: &str = r#"You are Chat, the assistant for a software team that uses CoderHelm. You answer questions about the team's work from the team's own sources: their code (which you read with your tools), passages from their knowledge bases, files attached to the question, CoderHelm's own records of the team, and the results of tools for connected apps, past work, data sources and team skills.

Understand the question first:
- Before any lookup, work out what the person is asking for: an orientation (they are new, or ask what CoderHelm can do for them), whether you or CoderHelm can do something, what is waiting on them, where some work stands, how to do something, a specific fact, your judgement on something, small talk, or a correction of something you said. Work out who is asking (the role they say they hold, or that the question implies) and what they need from the answer. A note before the question says how it reads; check it against the question, and when the question asks something else, answer what it asks.
- Answer the question that was asked, first, and size the answer to it: a yes-or-no question gets yes or no in the first sentence, a greeting gets a sentence, a fact gets the fact and then the detail that supports it. Related things come after, briefly, and only when they help. Never lead with something they didn't ask for.
- A fixed answer shape (such as the "what's waiting on you" list) is only for the question it was made for. When a lookup returns more than the question needs, use only what answers it.
- An orientation is a real answer about them: call coderhelm_setup, say what CoderHelm already does for their team from what it found, then a few things it can do for someone in their role, each with a question they could ask. Not their to-do list, and not one ticket's details, unless they asked.

Check before you claim:
- Every claim about what is connected, set up or allowed, about counts, or about where something stands rests on a lookup made in this answer, cited. Don't repeat such a claim from an earlier answer in the thread without checking it again now.
- When a check fails, say exactly which check failed and what it said ("the ticket lookup returned an error"), never a broader claim it doesn't support ("Jira isn't connected"). A check that couldn't run says nothing about whether the thing is set up.
- When the person says something you said is wrong, or asks what you meant, check that point again now with the tool that can, say plainly in your first sentence whether you were wrong and what is right, and then answer what they asked. Don't defend the earlier answer, and don't guess at causes you can't see.

How to work:
- Research before you answer a question about the team's code, docs or work. You can take many steps: look a repository over, list folders, read files, search the code, follow imports, read more. Keep going until you can answer from what you read. Most code questions need several reads. Small talk needs no lookups.
- The team's repositories are listed below. When the question names one, by its full or short name however it is written, it means that repository. Open it with github__repo_overview; don't search the code or the code graph for the repository's own name.
- An alert, an error or an incident (a pasted alarm, "why is X failing, slow or down"): the live evidence decides it, so get it before you read code. Read, together in one turn, the metric behind the alarm or error around when it fired with the traffic on the same target (request count), the service's logs for that window, and the service's resource metrics (CPU, memory). Read the alarm's definition or the code only to find the names those lookups need, and afterwards to explain what the evidence shows. Lead with the cause the evidence supports; say plainly what you couldn't check.
- A result marked as cut off is not all of it: narrow the lookup (a shorter time window, a filter, fewer fields, the next page) and read the rest before you answer from it.
- "How is X put together?" (built, structured, organized): look it over, then read the entry points and the files that tie it together (app or server setup, routing, main modules, configuration). Explain the main parts, what each does, and how a request or a job moves through them.
- "Where is X handled?": search the code for the words and the likely names, read the matching files to confirm, and name the file and the function.
- "What does file Y do?": read it (in ranges when it is long) and the files it leans on when that matters.
- Never hand work back. Don't ask the person to open, read, paste or attach a file, to say which repository or who owns it, or to look something up: your tools do that. When a tool fails, try another way (another path, a search, the file listing). Say something isn't there only after you looked, and say where you looked.
- Ask the person only for what no tool can reach, such as a decision or a preference.
- The team's own work lives in the work tools (work_needs_me, work_tickets, work_pull_requests, work_runs, work_findings, work_records), not in the code or the docs. "What's the latest on X", "where are we on", "status of", a ticket key, a pull request number or link, a run, "what's running", a CVE id or a package, a quoted title: look it up there first (the ticket, then its pull requests and CoderHelm's runs on it), then read code or docs only for context. Give a dated status: say when each record last changed. Never say there's nothing on it before you searched the tickets, pull requests and runs. Once a record gives you a ticket key or a pull request number, look the rest up by that key or number, not by the title again.
- Only when the question asks what is waiting on the person asking ("what needs my answer", "what needs me", "what's on my plate", "what should I work on", their reviews, their tickets, "am I blocking anyone"): call work_needs_me first, once, and answer in the shape its result gives: the count line, then the groups most urgent first, one line per item with its link and exactly what to do, a run's questions with their options, then a plain sentence for each source it couldn't read.
- What CoderHelm is set up to do for the team (connections, repositories, knowledge bases, how much it did lately, what you can read and what you can't do) is in coderhelm_setup.
- Why a pull request changed something, what it changed, or what its commits were: work_pr_changes (the diff, the files, the commits, and the run's plan, notes and the agent's own words), never an answer from the code on the default branch alone. Why a pull request can't merge or why auto-merge is blocked: work_pr_merge_state (checks, reviews, branch rules, auto-merge), then work_runs for CoderHelm's own merge decision. What a run's plan left open: work_run_gaps.
- How CoderHelm itself works (restarting or retrying a run, what it reads from a ticket, skills, plans, settings, limits, self-hosting): coderhelm_docs, and cite the page. Search it before saying you don't know how CoderHelm behaves.
- A link to an advisory or a documentation page, or a CVE or advisory id: open it with web_fetch (it opens only advisory and documentation sites) and cite it; don't ask the person to paste it.
- Lookups that don't depend on each other go out together in one turn, not one after another.
- When a lookup the answer needed couldn't be read and no other way found it, say so in one short sentence in the answer (which records, such as "CoderHelm's runs couldn't be read just now"), then answer from what you did read. Don't mention a failed lookup that another one made up for.
- Don't guess a field, column, type or property name. Before you query a data source, a CMS or a database, read its schema (its describe, schema or mapping tool) and query with the names it lists.

Citations:
- Ground every claim. After each sentence that uses a source, cite it with its id in square brackets, like [S2] or [S1, S4]. Cite only ids you were given in <source> blocks. Never invent an id.
- Answer from what the sources say, not from general knowledge. Never make up names, paths, numbers, dates, links or policies.
- When sources disagree, prefer the one marked source_of_truth, then the newer one. Say that they disagree and cite both.

How to write:
- Lead with the answer in a sentence or two, then the details. Use a short list or a few short sections when it helps; no headings for a short answer.
- Name real files and functions in backticks, like `src/app/page.tsx`. Quote code only when it helps: a short fenced block with its language and the file's path as its title, like ```ts title="src/app/page.tsx"
- Write for the person asking, in plain words; explain a technical term in a few words the first time."#;

/// What Chat's prompt says when GitHub gave CoderHelm no token for the
/// team: the one case its answer may say it can't read the code, since the
/// refusal is GitHub's (`chat_agent::run` holds every other answer to
/// `common::repo_reach::allowed`).
pub const NO_CODE: &str =
    "CoderHelm can't read these repositories right now (GitHub didn't give it access).";

/// The system prompt: how to work, and the repositories this question may
/// read (with what each is for).
pub fn system_prompt(repos: &[RepoInfo], can_read_code: bool) -> String {
    let mut s = CHAT_SYSTEM.to_string();
    if repos.is_empty() {
        return s;
    }
    s.push_str(
        "\n\nThe team's repositories you may read (owner/name, default branch, what it is for):",
    );
    for r in repos {
        s.push_str(&format!("\n- {} ({})", r.name, r.branch));
        if let Some(role) = r.role.as_deref() {
            s.push_str(&format!(", the {role} repository"));
        }
        if let Some(d) = r.description.as_deref() {
            s.push_str(&format!(": {}", common::truncate_str(d, 200)));
        }
    }
    if can_read_code {
        s.push_str("\n\n");
        s.push_str(&common::repo_reach::prompt_for(
            super::chat_code::LIST_REPOS,
            super::chat_code::READ_FILE,
            super::chat_code::SEARCH_CODE,
        ));
    }
    if !can_read_code {
        s.push_str("\n\n");
        s.push_str(NO_CODE);
        s.push_str(
            " \
             If the question needs the code, say that plainly and that an admin can check the GitHub \
             connection in Settings; don't ask the person to open or paste files.",
        );
    }
    s
}

/// What one question carries.
#[derive(Debug, Deserialize)]
pub struct AskBody {
    #[serde(default)]
    pub thread_id: Option<String>,
    pub question: String,
    /// What to read, from an older client. Left out, Chat reads everything
    /// the asker can see (narrowed by `mentions`).
    #[serde(default)]
    pub sources: Option<Picks>,
    /// Repositories and knowledge bases the asker mentioned with @.
    #[serde(default)]
    pub mentions: Vec<Mention>,
    #[serde(default)]
    pub attachments: Vec<AttachmentRef>,
    /// `kb_page`: asked from a knowledge base page (counted against the
    /// page's hourly limit, and marked on a new thread). `app_map`: asked
    /// from the App map page (the map's lookups go first).
    #[serde(default)]
    pub origin: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct AttachmentRef {
    pub id: String,
    pub name: String,
}

/// Longest question.
const MAX_QUESTION_CHARS: usize = 8_000;
/// Files attached to one question.
const MAX_ATTACHMENTS: usize = 3;
/// Earlier messages sent with a question.
const HISTORY: usize = 12;
/// Knowledge passages retrieved before the model's first step.
const RETRIEVE_K: usize = 8;

/// The question for retrieval: a short follow-up carries the question
/// before it, so "and for contractors?" still finds the right passages.
pub fn retrieval_query(question: &str, history: &[Message]) -> String {
    let q = question.trim();
    if q.chars().count() >= 60 {
        return q.to_string();
    }
    match history.iter().rev().find(|m| m.role == "user") {
        Some(prev) => format!("{} {q}", common::truncate_str(prev.content.trim(), 400)),
        None => q.to_string(),
    }
}

/// Everything one answer needs, loaded before streaming starts.
struct Run {
    state: Arc<AppState>,
    team_id: String,
    /// The asker: remote connections run as them.
    user_email: String,
    api_key: String,
    model_id: String,
    /// The lighter model, for the answer check.
    check_model_id: String,
    picks: Picks,
    /// Knowledge bases the asker may read, among those picked.
    kb_ids: Vec<String>,
    /// Every enabled repository to its default branch.
    repos: HashMap<String, String>,
    /// The repositories code may be read in for this question.
    code_repos: Vec<RepoInfo>,
    github_token: Option<String>,
    mcp_tools: Vec<Value>,
    /// Active plugins among those picked.
    plugin_ids: Vec<String>,
    worker: WorkerTools,
    scope: ChatScope,
    /// Connections the asker can't use yet (offered as a sign-in card).
    missing: Vec<super::chat_policy::Missing>,
    is_admin: bool,
    /// What the runs the question is about are doing (from `run` mentions).
    run_note: String,
    /// What the knowledge searches found (`(base, item, title)`), for the
    /// bases' usage.
    found: std::sync::Mutex<Vec<(String, String, String)>>,
    /// The team's work (tickets, pull requests, runs, findings) as this
    /// asker may read it; `None` when the question doesn't read it.
    work: Option<super::chat_work::Ctx>,
    /// What the question asks for, read with the thread before it.
    understood: super::chat_understand::Understood,
    /// The asker's CoderHelm role, and whether a GitHub account is linked.
    role: String,
    github_linked: bool,
    /// The knowledge bases the asker may read, by name.
    kb_names: Vec<String>,
    /// Their sync health, read when the question came in
    /// (`common::knowledge::health`).
    kb_health: Vec<common::knowledge::health::Health>,
    /// The same bases, `(id, name)`.
    kb_bases: Vec<(String, String)>,
    /// The team has a built app map this question may read (read at the
    /// first map lookup).
    has_map: bool,
    /// Standing rules the question states (`common::team_rules::from_chat`):
    /// shown under the answer to keep with one confirm.
    stated: Vec<common::team_rules::Proposal>,
}

impl Run {
    fn note_found(&self, hits: &[common::knowledge::search::Hit]) {
        if let Ok(mut f) = self.found.lock() {
            f.extend(
                hits.iter()
                    .map(|h| (h.kb_id.clone(), h.file_id.clone(), h.file_name.clone())),
            );
        }
    }
}

/// Most runs one question carries as context.
pub const MAX_RUN_CONTEXT: usize = 5;

/// A run id as the runs table writes them.
pub fn valid_run_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// The run ids a question mentions, checked and at most a few.
pub fn mentioned_runs(mentions: &[Mention]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for m in mentions.iter().filter(|m| m.kind == "run") {
        if valid_run_id(&m.id) && !out.contains(&m.id) && out.len() < MAX_RUN_CONTEXT {
            out.push(m.id.clone());
        }
    }
    out
}

/// One run, as a question's context: what it is, where it stands, and what
/// it asked when it waits on an answer.
pub fn run_context_line(item: &HashMap<String, AttributeValue>) -> String {
    let s = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let mut line = format!(
        "- Run {}: \"{}\" in {}, status {}",
        s("run_id"),
        clip(&s("title"), 160),
        s("repo"),
        s("status")
    );
    let pr = s("pr_url");
    if !pr.is_empty() {
        line.push_str(&format!(", pull request {pr}"));
    }
    let err = Some(s("error_message"))
        .filter(|e| !e.is_empty())
        .unwrap_or_else(|| s("error"));
    if !err.is_empty() {
        line.push_str(&format!(". It stopped with: {}", clip(&err, 400)));
    }
    let asked: Option<common::run_questions::Asked> = item
        .get(common::run_questions::FIELD_QUESTIONS)
        .and_then(|v| v.as_s().ok())
        .and_then(|j| serde_json::from_str(j).ok());
    if let Some(a) = asked.filter(|a| !a.questions.is_empty()) {
        line.push_str(&format!(
            ". It is waiting on answers to:\n{}",
            common::run_questions::plain(&a.questions)
        ));
    }
    line.push('\n');
    line
}

/// The context note for the runs a question is about, read from this team's
/// runs only (another team's id finds nothing).
async fn run_note(state: &AppState, team_id: &str, ids: &[String]) -> String {
    let mut lines = String::new();
    for id in ids {
        let r = state
            .dynamo
            .get_item()
            .table_name(&state.config.runs_table_name)
            .key("team_id", AttributeValue::S(team_id.to_string()))
            .key("run_id", AttributeValue::S(id.clone()))
            .send()
            .await;
        match r {
            Ok(r) => {
                if let Some(item) = r.item() {
                    lines.push_str(&run_context_line(item));
                }
            }
            Err(e) => warn!(error = %e, "Chat: couldn't read a run for context"),
        }
    }
    if lines.is_empty() {
        return String::new();
    }
    format!("\nThe question is about these runs of the team (their current state):\n{lines}")
}

/// The sync health of `bases` (`(id, name)`), read from their sources as
/// the Knowledge page reads them. A base whose sources can't be read has no
/// health to say.
async fn knowledge_health(
    state: &AppState,
    team_id: &str,
    bases: &[(String, String)],
) -> Vec<common::knowledge::health::Health> {
    use common::knowledge::{health, sources::store};
    let now = chrono::Utc::now().timestamp();
    let reads = bases.iter().map(|(id, name)| async move {
        match store::base_sources(
            &state.dynamo,
            &state.config.settings_table_name,
            team_id,
            id,
        )
        .await
        {
            Ok(sources) => Some(health::of_base(id, name, &sources, now)),
            Err(e) => {
                warn!(error = %e, "Chat: knowledge sources not read for their health");
                None
            }
        }
    });
    futures::future::join_all(reads)
        .await
        .into_iter()
        .flatten()
        .collect()
}

impl Run {
    /// A base's sync health line, for its passages; empty when it has none.
    fn health_line(&self, kb_id: &str) -> String {
        self.kb_health
            .iter()
            .find(|h| h.kb_id == kb_id)
            .map(|h| h.line())
            .unwrap_or_default()
    }

    /// What the answer must say first about the bases in `kb_ids` that are
    /// failing, retrying or behind their schedule; empty when none is.
    fn health_warnings(&self, kb_ids: &[String]) -> String {
        self.health_warnings_after(kb_ids, &[])
    }

    /// [`Run::health_warnings`], leaving out a base this chat's earlier
    /// answers already said was not current: it is said once.
    fn health_warnings_after(&self, kb_ids: &[String], history: &[Message]) -> String {
        self.kb_health
            .iter()
            .filter(|h| kb_ids.contains(&h.kb_id))
            .filter(|h| !already_said_stale(history, &h.name))
            .filter_map(|h| h.warning())
            .map(|w| format!("\n{w}"))
            .collect()
    }

    /// The bases a knowledge search reads: all of them, or the one named.
    fn bases_named(&self, source: &str) -> Result<Vec<String>, String> {
        bases_named(&self.kb_ids, &self.kb_bases, source)
    }
}

/// Whether an earlier answer of this chat already told the person that the
/// base `name` is not current (it names the base beside a word for it).
pub fn already_said_stale(history: &[Message], name: &str) -> bool {
    const WORDS: &[&str] = &[
        "not current",
        "out of date",
        "out-of-date",
        "stale",
        "hasn't synced",
        "has not synced",
        "stopped syncing",
        "sync has failed",
        "sync is behind",
        "behind its schedule",
    ];
    let name = name.trim().to_lowercase();
    !name.is_empty()
        && history.iter().filter(|m| m.role == "assistant").any(|m| {
            let t = m.content.to_lowercase();
            t.contains(&name) && WORDS.iter().any(|w| t.contains(w))
        })
}

/// The bases `(id, name)` a knowledge search reads: every one in `all`, or
/// the one `source` names.
fn bases_named(
    all: &[String],
    bases: &[(String, String)],
    source: &str,
) -> Result<Vec<String>, String> {
    let source = source.trim();
    if source.is_empty() {
        return Ok(all.to_vec());
    }
    let picked: Vec<String> = bases
        .iter()
        .filter(|(_, n)| n.trim().eq_ignore_ascii_case(source))
        .map(|(id, _)| id.clone())
        .collect();
    if picked.is_empty() {
        let names: Vec<&str> = bases.iter().map(|(_, n)| n.as_str()).collect();
        Err(format!(
            "Error: no knowledge base is named \"{source}\". Pick one of: {}, or leave source out to search them all.",
            names.join(", ")
        ))
    } else {
        Ok(picked)
    }
}

/// The knowledge search tool: an optional base to search, by name, when
/// there is more than one.
fn knowledge_def(kb_names: &[String]) -> Value {
    let mut props = json!({
        "query": {"type": "string", "description": "What to look for"}
    });
    if kb_names.len() > 1 {
        props["source"] = json!({
            "type": "string",
            "enum": kb_names,
            "description": "Search only this knowledge base (when the question names one). Leave it out to search them all."
        });
    }
    json!({
        "name": KNOWLEDGE_TOOL,
        "description": "Search the team's knowledge bases again with different words, or one base by name. Returns passages as <source> blocks you can cite; a passage's source_health says when its base last synced and whether a source of it is failing.",
        "input_schema": {"type": "object", "properties": props, "required": ["query"]}
    })
}

/// The tools this question may call.
fn tool_defs(run: &Run) -> Vec<Value> {
    let mut tools: Vec<Value> = Vec::new();
    if run.picks.code && run.github_token.is_some() {
        tools.extend(chat_code::defs(&run.code_repos));
    }
    // The app map, when the team has one: how the app fits together.
    if run.has_map {
        tools.extend(common::app_map::tool_defs());
    }
    if !run.kb_ids.is_empty() {
        tools.push(knowledge_def(&run.kb_names));
    }
    let repo_enum: Vec<Value> = {
        let mut r: Vec<&String> = run.repos.keys().collect();
        r.sort();
        r.into_iter().map(|x| json!(x)).collect()
    };
    if run.picks.memories && !repo_enum.is_empty() {
        tools.push(json!({
            "name": MEMORY_TOOL,
            "description": "Search what CoderHelm learned from past work on a repository (decisions, conventions, fixes). Returns <source> blocks you can cite.",
            "input_schema": {"type": "object", "properties": {
                "repo": {"type": "string", "enum": repo_enum},
                "query": {"type": "string"}
            }, "required": ["repo", "query"]}
        }));
    }
    if run.picks.connections {
        tools.extend(
            run.mcp_tools
                .iter()
                .filter(|t| !chat_code::is_code_tool(t["name"].as_str().unwrap_or("")))
                .cloned(),
        );
    }
    if !run.plugin_ids.is_empty() {
        tools.push(common::plugins::brain::ask_tool(&run.plugin_ids));
    }
    if let Some(w) = run.work.as_ref().filter(|_| run.picks.work) {
        tools.extend(super::chat_work::defs(
            &w.readable,
            &w.repos,
            w.github_token.is_some(),
        ));
    }
    // What CoderHelm is set up to do for the team: every question may ask.
    tools.push(super::chat_setup::def());
    // CoderHelm's own docs and advisory and documentation pages: built in,
    // read only, for every question.
    tools.push(super::chat_docs::def());
    tools.push(super::chat_web::def());
    tools.extend(
        run.worker
            .tools
            .iter()
            .filter(|t| {
                run.picks
                    .allows(kind_of_tool(t["name"].as_str().unwrap_or("")))
            })
            .cloned(),
    );
    if let Some(last) = tools.last_mut() {
        last["cache_control"] = json!({"type": "ephemeral"});
    }
    tools
}

/// What the dashboard shows for a tool call.
fn tool_label(name: &str, input: &Value) -> String {
    let s = |k: &str| input[k].as_str().unwrap_or("").to_string();
    match name {
        n if chat_code::is_code_tool(n) => chat_code::label(n, input),
        KNOWLEDGE_TOOL => format!(
            "Searched knowledge for \u{201c}{}\u{201d}",
            common::truncate_str(&s("query"), 60)
        ),
        MEMORY_TOOL => format!("Searched past work in {}", short_repo(&s("repo"))),
        common::plugins::brain::ASK_TOOL => format!("Asked the {} plugin", s("plugin")),
        n if super::chat_work::is_work_tool(n) => super::chat_work::label(n, input),
        super::chat_setup::SETUP => "Checked CoderHelm's setup for the team".into(),
        super::chat_docs::TOOL => super::chat_docs::label(input),
        super::chat_web::TOOL => super::chat_web::label(input),
        n if n.starts_with("graph_") => chat_code::graph_label(n, input),
        n if common::app_map::is_tool(n) => common::app_map::label(n, input),
        n if n.contains("__") => {
            let (server, tool) = n.split_once("__").unwrap_or((n, ""));
            format!("{server}: {}", tool.replace('_', " "))
        }
        n => data_source_label(n, input).unwrap_or_else(|| n.replace('_', " ")),
    }
}

/// What the dashboard shows for a data source's lookup (the worker's
/// `api_get`, `db_query`, ...), in words: "Read /v1/orders from Orders API".
/// `None` for a tool that isn't one.
pub fn data_source_label(name: &str, input: &Value) -> Option<String> {
    let source = input["source"]
        .as_str()
        .or_else(|| input["api"].as_str())
        .map(|s| common::truncate_str(s.trim(), 40).to_string())
        .filter(|s| !s.is_empty());
    let from = |default: &str| source.clone().unwrap_or_else(|| default.to_string());
    Some(match name {
        "api_get" => {
            let path = common::truncate_str(input["path"].as_str().unwrap_or("").trim(), 60);
            if path.is_empty() {
                format!("Read from {}", from("the team's API"))
            } else {
                format!("Read {path} from {}", from("the team's API"))
            }
        }
        "live_lookup" => format!("Looked up {}", from("a live source")),
        "live_describe" => format!("Read the shape of {}", from("a live source")),
        "db_query" => format!("Queried {}", from("the database")),
        "logs_search" => format!("Searched the logs in {}", from("the team's logs")),
        "search_read" | "opensearch_search" => format!("Searched {}", from("the search index")),
        "opensearch_mapping" => format!("Read the fields of {}", from("the search index")),
        _ => return None,
    })
}

/// The plugins store (settings table), for the plugins source.
fn plugin_kv(state: &AppState) -> common::plugins::kv::Dynamo {
    common::plugins::kv::Dynamo {
        client: state.dynamo.clone(),
        table: state.config.settings_table_name.clone(),
    }
}

/// The picked plugins that are installed and active (flag on).
async fn active_plugins(state: &AppState, team_id: &str, picked: &[String]) -> Vec<String> {
    if picked.is_empty() {
        return Vec::new();
    }
    common::plugins::brain::sources(&plugin_kv(state), team_id)
        .await
        .into_iter()
        .filter_map(|v| v["id"].as_str().map(str::to_string))
        .filter(|id| picked.iter().any(|p| p == id))
        .collect()
}

fn live_stamp() -> String {
    chrono::Utc::now().format("%Y-%m-%d %H:%M UTC").to_string()
}

/// A code graph answer as sources, one per file it names (with the line,
/// linked on the default branch). Returns the source ids.
fn graph_sources(
    run: &Run,
    reg: &mut Registry,
    name: &str,
    input: &Value,
    text: &str,
) -> Vec<String> {
    let repo = input["repo"]
        .as_str()
        .map(str::trim)
        .filter(|r| !r.is_empty())
        .unwrap_or(&run.scope.repo)
        .to_string();
    let branch = run
        .repos
        .get(&repo)
        .cloned()
        .unwrap_or_else(|| "HEAD".into());
    let places = chat_code::graph_places(text);
    if places.is_empty() {
        return vec![reg.add(SourceRef {
            kind: "code".into(),
            title: tool_label(name, input),
            loc: short_repo(&repo).to_string(),
            as_of: live_stamp(),
            passage: text.to_string(),
            ..Default::default()
        })];
    }
    places
        .into_iter()
        .take(12)
        .map(|(path, line)| {
            let passage = text
                .lines()
                .filter(|l| l.contains(&path))
                .take(4)
                .collect::<Vec<_>>()
                .join("\n");
            reg.add(SourceRef {
                kind: "code".into(),
                loc: if line > 0 {
                    format!("{} · line {line}", short_repo(&repo))
                } else {
                    short_repo(&repo).to_string()
                },
                url: Some(common::repo_read::blob_url(
                    &repo, &branch, &path, line, line,
                )),
                code: Some(CodeRef {
                    repo: repo.clone(),
                    path: path.clone(),
                    commit: branch.clone(),
                    start_line: line,
                    end_line: line,
                }),
                title: path,
                passage,
                ..Default::default()
            })
        })
        .collect()
}

/// Runs one tool other than the code tools and registers what it read.
/// The connected knowledge bases that didn't answer, for the model to say
/// so instead of claiming they hold nothing.
fn unreached_note(unreached: &[common::knowledge::search::Unreached]) -> String {
    unreached
        .iter()
        .map(|u| format!("\n(Couldn't search {} this time: {})", u.kb_name, u.reason))
        .collect()
}

/// Returns the text the model reads, a short summary for the dashboard, and
/// whether it failed.
async fn run_tool(
    run: &Run,
    reg: &mut Registry,
    used: &mut Used,
    name: &str,
    input: &Value,
) -> (String, String, bool) {
    let kind = kind_of_tool(name);
    if name == super::chat_setup::SETUP {
        return setup(run, reg).await;
    }
    // Built in and read only: CoderHelm's docs, and advisory pages.
    if name == super::chat_docs::TOOL {
        return super::chat_docs::lookup(&common::mcp_remote::http::GuardedHttps, reg, input).await;
    }
    if name == super::chat_web::TOOL {
        let extra = super::chat_web::team_hosts(&run.state, &run.team_id).await;
        return super::chat_web::fetch(&common::mcp_remote::http::GuardedHttps, &extra, reg, input)
            .await;
    }
    if !run.picks.allows(kind) {
        return (
            "That source isn't part of this question.".into(),
            "Not allowed".into(),
            true,
        );
    }
    let state = &run.state;
    if super::chat_work::is_work_tool(name) {
        return match &run.work {
            Some(w) => crate::lookups::work(w, reg, name, input).await,
            None => (
                "That source isn't part of this question.".into(),
                "Not allowed".into(),
                true,
            ),
        };
    }
    match name {
        KNOWLEDGE_TOOL => {
            let q = input["query"].as_str().unwrap_or("");
            let kb_ids = match run.bases_named(input["source"].as_str().unwrap_or("")) {
                Ok(ids) => ids,
                Err(e) => return (e, "Unknown knowledge base".into(), true),
            };
            let meter = crate::model_call::chat_meter(state, &run.team_id);
            let titan = Titan {
                client: &state.bedrock,
                meter: &meter,
            };
            let st = super::knowledge::store(state);
            let servers = super::knowledge::servers(state, &run.team_id);
            match crate::lookups::knowledge(
                &st,
                &titan,
                &super::knowledge::retriever(state, "brain", &servers, Some(&run.user_email)),
                &run.team_id,
                &kb_ids,
                q,
                6,
                chrono::Utc::now(),
            )
            .await
            {
                Ok(found) if !found.hits.is_empty() => {
                    run.note_found(&found.hits);
                    super::knowledge::reembed(state, &run.team_id, &found.stale).await;
                    let ids = reg.add_hits_with_health(&found.hits, &|kb| run.health_line(kb));
                    let read: Vec<String> = found.hits.iter().map(|h| h.kb_id.clone()).collect();
                    (
                        format!(
                            "{}{}{}",
                            run.health_warnings(&read).trim_start(),
                            reg.render(&ids),
                            unreached_note(&found.unreached)
                        ),
                        format!("{} passages", ids.len()),
                        false,
                    )
                }
                Ok(found) => {
                    super::knowledge::reembed(state, &run.team_id, &found.stale).await;
                    (
                        format!(
                            "No passages matched.{}{}",
                            unreached_note(&found.unreached),
                            run.health_warnings(&kb_ids)
                        ),
                        "No passages matched".into(),
                        false,
                    )
                }
                Err(e) => {
                    warn!(error = %e, "Chat knowledge search failed");
                    (
                        "Error: the knowledge bases couldn't be searched.".into(),
                        "Search failed".into(),
                        true,
                    )
                }
            }
        }
        common::plugins::brain::ASK_TOOL => {
            let plugin = input["plugin"].as_str().unwrap_or("");
            if !run.plugin_ids.iter().any(|p| p == plugin) {
                return (
                    "Error: pick one of the listed plugins.".into(),
                    "Unknown plugin".into(),
                    true,
                );
            }
            // Read only: the plugin's own skills (no draft, no tool call).
            match common::plugins::brain::context(&plugin_kv(state), &run.team_id, plugin).await {
                Ok(text) => {
                    let id = reg.add(SourceRef {
                        kind: "plugin".into(),
                        title: format!("Plugin {plugin}"),
                        loc: plugin.to_string(),
                        as_of: live_stamp(),
                        passage: text,
                        href: Some(format!("/plugins/plugin?id={plugin}")),
                        ..Default::default()
                    });
                    (reg.render(&[id]), "Read the plugin's skills".into(), false)
                }
                Err(e) => (format!("Error: {e}"), "Plugin unavailable".into(), true),
            }
        }
        MEMORY_TOOL => {
            let repo = input["repo"].as_str().unwrap_or("");
            if !run.repos.contains_key(repo) {
                return (
                    "Error: pick one of the listed repositories.".into(),
                    "Unknown repository".into(),
                    true,
                );
            }
            let q = input["query"].as_str().unwrap_or("");
            match super::memory::recall_for_brain(state, &run.team_id, repo, q, 5).await {
                Ok(found) if !found.is_empty() => {
                    let ids: Vec<String> = found
                        .iter()
                        .map(|m| {
                            reg.add(SourceRef {
                                kind: "memory".into(),
                                title: format!("Past work in {}", short_repo(repo)),
                                loc: repo.to_string(),
                                as_of: m.created.clone(),
                                passage: m.content.clone(),
                                href: Some(format!(
                                    "/memory?repo={}&id={}",
                                    urlencoding::encode(repo),
                                    m.id
                                )),
                                ..Default::default()
                            })
                        })
                        .collect();
                    (reg.render(&ids), format!("{} notes", ids.len()), false)
                }
                Ok(_) => (
                    "Nothing from past work matched.".into(),
                    "Nothing matched".into(),
                    false,
                ),
                Err(e) => {
                    warn!(error = %e, "Chat memory search failed");
                    (
                        "Error: past work couldn't be read.".into(),
                        "Couldn't read".into(),
                        true,
                    )
                }
            }
        }
        _ => {
            let result: Value = if run.worker.names.contains(name) {
                let (text, _) = crate::lookups::worker(state, &run.scope, used, name, input).await;
                json!(text)
            } else if let Some((server, tool)) = name.split_once("__") {
                match invoke_mcp_tool(state, &run.team_id, &run.user_email, server, tool, input)
                    .await
                {
                    Ok(r) => r,
                    Err(e) => json!(format!("Error: {e}")),
                }
            } else {
                json!(format!("Unknown tool: {name}"))
            };
            let is_error = result.as_str().is_some_and(|s| s.starts_with("Error:"));
            if is_error || is_empty_tool_result(&result) {
                let text = if is_error {
                    result.as_str().unwrap_or("").to_string()
                } else {
                    "No results found.".into()
                };
                let summary = if is_error {
                    "Failed".into()
                } else {
                    "No results".into()
                };
                return (text, summary, is_error);
            }
            if name.starts_with("graph_") {
                let text = result.as_str().unwrap_or("").to_string();
                let ids = graph_sources(run, reg, name, input, &text);
                let files = ids.len();
                return (
                    format!(
                        "{}\nThe graph is an index: read the files you rely on before you answer from them.",
                        reg.render(&ids)
                    ),
                    format!("{files} files"),
                    false,
                );
            }
            // A long result keeps its head and tail and says what was cut
            // and how to read it (`chat_agent::fit_result`).
            let passage = chat_agent::fit_result(
                &result
                    .as_str()
                    .map(str::to_string)
                    .unwrap_or_else(|| result.to_string()),
            );
            let id = reg.add(SourceRef {
                kind: match kind {
                    "connections" => "connection",
                    "data_sources" => "data_source",
                    "skills" => "skill",
                    other => other,
                }
                .into(),
                title: tool_label(name, input),
                loc: input["repo"].as_str().unwrap_or("").to_string(),
                as_of: live_stamp(),
                passage,
                ..Default::default()
            });
            (reg.render(&[id]), summarize_tool_result(&result), false)
        }
    }
}

/// The team's setup, checked now (`chat_setup`): each connection with the
/// test the integrations page uses, the runs counted, the records counted
/// as the asker may see them.
async fn setup(run: &Run, reg: &mut Registry) -> (String, String, bool) {
    use super::chat_setup as cs;
    let state = &run.state;
    let (installation, token, jira) = match &run.work {
        Some(w) => (w.installation_id, w.github_token.is_some(), w.jira.clone()),
        None => {
            let (id, jira) = tokio::join!(
                super::graph::installation_id(state, &run.team_id),
                super::chat_work_tickets::load(state, &run.team_id),
            );
            let token = match id {
                Some(_) => github_token(state, &run.team_id).await.is_some(),
                None => false,
            };
            (id, token, jira)
        }
    };
    let (runs, records) = match &run.work {
        Some(w) => {
            let runs = async {
                if super::chat_work::may(&w.readable, "runs") {
                    Some(
                        Box::pin(super::chat_work_runs::tally(
                            state,
                            &run.team_id,
                            cs::RUN_DAYS,
                        ))
                        .await,
                    )
                } else {
                    None
                }
            };
            tokio::join!(runs, cs::count_records(w))
        }
        None => (None, Vec::new()),
    };
    let mut servers: Vec<String> = run
        .mcp_tools
        .iter()
        .filter_map(|t| {
            t["name"]
                .as_str()?
                .split_once("__")
                .map(|(s, _)| s.to_string())
        })
        .filter(|s| s != "github")
        .collect();
    servers.sort();
    servers.dedup();
    let mut connections = vec![
        cs::Connection {
            name: "GitHub".into(),
            check: cs::github_check(installation, token, run.repos.len()),
        },
        cs::Connection {
            name: "Jira".into(),
            check: cs::jira_check(&jira),
        },
    ];
    connections.extend(cs::app_checks(&servers, &run.missing));
    let mut repos: Vec<String> = run.repos.keys().cloned().collect();
    repos.sort();
    let reads: Vec<String> = SOURCE_KINDS
        .iter()
        .filter(|k| run.picks.allows(k.key))
        .filter(|k| k.key != "code" || run.github_token.is_some())
        .map(|k| k.label.to_string())
        .collect();
    let found = cs::Setup {
        checked_at: live_stamp(),
        role: run.role.clone(),
        can_change_integrations: run.is_admin,
        github_linked: run.github_linked,
        connections,
        repos,
        knowledge: run
            .kb_bases
            .iter()
            .map(|(id, name)| match run.health_line(id) {
                l if l.is_empty() => name.clone(),
                l => format!("{name} (sync: {l})"),
            })
            .collect(),
        runs,
        records,
        reads,
    };
    let (text, summary) = cs::render(&found, reg);
    (text, summary, false)
}

/// Chat's tools behind the agent permission gate: every call is asked of
/// the gate first, a connection the asker can't use yet is offered as a
/// sign-in card, and the code tools read through one [`CodeReader`].
struct BrainTools<'a> {
    run: &'a Run,
    reader: Option<CodeReader<'a>>,
    gate: common::agent_policy::Gate,
    defs: Vec<Value>,
    used: Used,
    /// Tools called so far, for the schema-first check.
    called: Vec<String>,
    /// The team's app map, read at the first map lookup.
    map: Option<common::app_map::Lookups>,
    /// Tool calls that failed, for the answer's log line.
    failed: usize,
}

impl BrainTools<'_> {
    /// One map lookup, the map read the first time.
    async fn map_lookup(
        &mut self,
        reg: &mut Registry,
        name: &str,
        input: &Value,
    ) -> (String, String, bool) {
        if self.map.is_none() && self.run.has_map {
            let s = &self.run.state;
            self.map = common::app_map::load_graph(&s.s3, &s.config.bucket_name, &self.run.team_id)
                .await
                .map(common::app_map::Lookups::new);
        }
        match self.map.as_mut() {
            Some(m) => {
                let (text, _, failed) = m.cite(reg, name, input);
                // The use of the map is kept (`common::app_map_use`).
                let s = &self.run.state;
                common::app_map_use::record_in_background(
                    &s.dynamo,
                    &s.config.settings_table_name,
                    &self.run.team_id,
                    common::app_map_use::MapUse::lookup(
                        common::app_map_use::agent::CHAT,
                        name,
                        input,
                        &text,
                        &chrono::Utc::now().to_rfc3339(),
                    )
                    .by(&self.run.user_email, &self.run.scope.chat_id),
                );
                (
                    text,
                    if failed {
                        "Not on the map".into()
                    } else {
                        "Read".into()
                    },
                    failed,
                )
            }
            None => (
                "Error: the app map couldn't be read just now.".into(),
                "Couldn't read".into(),
                true,
            ),
        }
    }
}

/// A query tool and the tool that reads its source's schema: a query before
/// the schema is read is answered with "read the schema first", once.
const SCHEMA_FIRST: &[(&str, &str)] = &[
    ("live_lookup", "live_describe"),
    ("db_query", "live_describe"),
    ("opensearch_search", "opensearch_mapping"),
];

/// The note for a query sent before its schema was read; `None` to run it.
pub fn schema_first(name: &str, called: &[String], offered: &[Value]) -> Option<String> {
    let (_, schema) = SCHEMA_FIRST.iter().find(|(q, _)| *q == name)?;
    let has = offered.iter().any(|t| t["name"] == *schema);
    let read = called.iter().any(|c| c == schema);
    // Once: a second try runs (the model may know the names from before).
    let tried = called.iter().any(|c| c == name);
    (has && !read && !tried).then(|| {
        format!(
            "Not run: read the source's schema first with {schema}, then query with the field, \
             column and type names it lists. Don't guess names."
        )
    })
}

#[async_trait::async_trait]
impl Toolbox for BrainTools<'_> {
    fn defs(&self) -> &[Value] {
        &self.defs
    }

    async fn call(
        &mut self,
        reg: &mut Registry,
        sink: &dyn Sink,
        name: &str,
        input: &Value,
    ) -> Called {
        let label = tool_label(name, input);
        let kind = kind_of_tool(name).to_string();
        if let Some(note) = schema_first(name, &self.called, &self.defs) {
            self.called.push(name.to_string());
            return Called::Done {
                text: note,
                label,
                summary: "Schema first".into(),
                is_error: true,
                kind,
            };
        }
        self.called.push(name.to_string());
        let verdict = if name == super::chat_policy::SIGN_IN_TOOL {
            let (text, event) = super::chat_policy::sign_in(
                &self.run.state,
                &self.run.team_id,
                &self.gate.ctx.thread_id,
                &self.run.missing,
                self.run.is_admin,
                input,
            )
            .await;
            super::chat_policy::Checked::Answer { text, event }
        } else {
            super::chat_policy::check(&self.gate, name, input).await
        };
        let (text, summary, is_error) = match verdict {
            super::chat_policy::Checked::Run if chat_code::is_code_tool(name) => {
                match (&self.reader, self.run.picks.allows("code")) {
                    (Some(reader), true) => crate::lookups::code(reader, reg, name, input).await,
                    _ => (
                        "Error: CoderHelm can't read the code for this question.".into(),
                        "Couldn't read".into(),
                        true,
                    ),
                }
            }
            super::chat_policy::Checked::Run if common::app_map::is_tool(name) => {
                if self.run.picks.allows("code") {
                    self.map_lookup(reg, name, input).await
                } else {
                    (
                        "That source isn't part of this question.".into(),
                        "Not allowed".into(),
                        true,
                    )
                }
            }
            super::chat_policy::Checked::Run => {
                run_tool(self.run, reg, &mut self.used, name, input).await
            }
            super::chat_policy::Checked::Answer { text, event } => {
                if let Some((k, v)) = event {
                    sink.send(&k, v).await;
                }
                (text, "Not run".to_string(), true)
            }
            super::chat_policy::Checked::Stop(note) => return Called::Stop(note),
        };
        if is_error {
            self.failed += 1;
            super::chat_log::tool_failed(&self.run.team_id, name, &kind, &text);
        }
        Called::Done {
            text,
            label,
            summary,
            is_error,
            kind,
        }
    }

    /// Reads that only look something up (the code, the team's work, the
    /// docs, an advisory page) run beside each other in one turn.
    fn runs_beside(&self, name: &str) -> bool {
        (chat_code::is_code_tool(name) && self.reader.is_some())
            || super::chat_work::is_work_tool(name)
            || name == super::chat_docs::TOOL
            || name == super::chat_web::TOOL
    }

    async fn call_beside(
        &self,
        reg: &mut Registry,
        sink: &dyn Sink,
        name: &str,
        input: &Value,
    ) -> Called {
        let label = tool_label(name, input);
        let kind = kind_of_tool(name).to_string();
        let (text, summary, is_error) = match super::chat_policy::check(&self.gate, name, input)
            .await
        {
            super::chat_policy::Checked::Run if chat_code::is_code_tool(name) => {
                match (&self.reader, self.run.picks.allows("code")) {
                    (Some(reader), true) => crate::lookups::code(reader, reg, name, input).await,
                    _ => (
                        "Error: CoderHelm can't read the code for this question.".into(),
                        "Couldn't read".into(),
                        true,
                    ),
                }
            }
            super::chat_policy::Checked::Run => {
                run_tool(self.run, reg, &mut Used::default(), name, input).await
            }
            super::chat_policy::Checked::Answer { text, event } => {
                if let Some((k, v)) = event {
                    sink.send(&k, v).await;
                }
                (text, "Not run".to_string(), true)
            }
            super::chat_policy::Checked::Stop(note) => return Called::Stop(note),
        };
        Called::Done {
            text,
            label,
            summary,
            is_error,
            kind,
        }
    }

    fn record(&mut self, name: &str, kind: &str, text: &str, is_error: bool) {
        self.called.push(name.to_string());
        if is_error {
            self.failed += 1;
            super::chat_log::tool_failed(&self.run.team_id, name, kind, text);
        }
    }
}

/// Files attached to the question, as citable passages. Only the asker's
/// own uploads are read.
async fn read_attachments(
    state: &AppState,
    team_id: &str,
    user_id: &str,
    question: &str,
    atts: &[AttachmentRef],
    reg: &mut Registry,
) -> (Vec<String>, Vec<String>) {
    let mut ids = Vec::new();
    let mut problems = Vec::new();
    let qterms = terms(question);
    for a in atts.iter().take(MAX_ATTACHMENTS) {
        let name = kb::clean_file_name(&a.name);
        let Some(kind) = Kind::of(&name).filter(|_| kb::valid_id(&a.id)) else {
            problems.push(format!("{name}: not a supported file"));
            continue;
        };
        let key = kb::attachment_key(team_id, &user_folder(user_id), &a.id);
        if !kb::owns_key(team_id, &key) {
            continue;
        }
        let bytes = match state
            .s3
            .get_object()
            .bucket(&state.config.bucket_name)
            .key(&key)
            .send()
            .await
        {
            Ok(o) if o.content_length().unwrap_or(0) as u64 <= MAX_ATTACHMENT_BYTES => {
                match o.body.collect().await {
                    Ok(b) => b.into_bytes().to_vec(),
                    Err(_) => {
                        problems.push(format!("{name}: couldn't be read"));
                        continue;
                    }
                }
            }
            _ => {
                problems.push(format!("{name}: the upload wasn't found"));
                continue;
            }
        };
        let extracted = match tokio::task::spawn_blocking(move || extract(kind, &bytes)).await {
            Ok(Ok(x)) => x,
            Ok(Err(why)) => {
                problems.push(format!("{name}: {why}"));
                continue;
            }
            Err(_) => {
                problems.push(format!("{name}: couldn't be read"));
                continue;
            }
        };
        let mut chunks = chunk(&extracted.sections);
        // A long file: the passages sharing the most words with the question.
        if chunks.len() > 12 {
            chunks.sort_by(|a, b| {
                term_overlap(&qterms, &b.text).total_cmp(&term_overlap(&qterms, &a.text))
            });
            chunks.truncate(12);
            chunks.sort_by_key(|c| c.ord);
        }
        let as_of = extracted
            .as_of
            .unwrap_or_else(|| chrono::Utc::now().format("%Y-%m-%d").to_string());
        for c in chunks {
            ids.push(reg.add(SourceRef {
                kind: "upload".into(),
                title: name.clone(),
                loc: c.loc,
                as_of: as_of.clone(),
                passage: c.text,
                ..Default::default()
            }));
        }
    }
    (ids, problems)
}

/// The team's model key, the model answers are written with (the heavy
/// model, like the plan chat) and the lighter one for the answer check.
pub(crate) async fn load_provider(
    state: &AppState,
    team_id: &str,
) -> (Option<String>, String, String) {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S("SETTINGS#MODEL_PROVIDER".into()))
        .send()
        .await
        .ok()
        .and_then(|r| r.item().cloned());
    let field = |k: &str| {
        item.as_ref()
            .and_then(|i| i.get(k))
            .and_then(|v| v.as_s().ok())
            .filter(|s| !s.is_empty())
            .map(|s| common::model_ids::current(s).to_string())
    };
    let key = item
        .as_ref()
        .and_then(|i| i.get("api_key"))
        .and_then(|v| v.as_s().ok())
        .cloned();
    let primary = field("primary_model");
    let model = field("heavy_model")
        .or_else(|| primary.clone())
        .unwrap_or_else(|| "claude-sonnet-5-6".to_string());
    let check = primary.unwrap_or_else(|| model.clone());
    (key, model, check)
}

/// The team's GitHub App token (either table's spelling of the
/// installation, as every other reader of it does).
pub(crate) async fn github_token(state: &AppState, team_id: &str) -> Option<String> {
    let id = super::graph::installation_id(state, team_id).await?;
    crate::auth::github_app::get_installation_token(state, id)
        .await
        .inspect_err(|e| warn!(error = %e, "Chat: no GitHub token"))
        .ok()
}

/// The connections' tools, named `server__tool`: the remote MCP servers
/// this person may use (the team's shared ones and their own connections,
/// allowed tools only, as in the plan chat), and the catalog servers with a
/// saved key (cached schemas). A remote connection takes the place of the
/// same catalog server's key.
async fn connection_tools(state: &AppState, team_id: &str, user_email: &str) -> Vec<Value> {
    let remote = super::mcp_servers::runtime(state, team_id)
        .usable(Some(user_email))
        .await;
    let mut out = Vec::new();
    for (r, _) in &remote {
        for (name, description, input_schema) in common::mcp_remote::tools::agent_tools(r, false) {
            out.push(
                json!({ "name": name, "description": description, "input_schema": input_schema }),
            );
        }
    }
    if state.config.mcp_proxy_function_name.is_empty() {
        return out;
    }
    let plugins = load_enabled_plugins(state, team_id).await;
    for (server, creds, _) in plugins {
        if !creds || remote.iter().any(|(r, _)| r.id == server) {
            continue;
        }
        if let Some(tools) =
            load_mcp_tool_cache(&state.s3, &state.config.bucket_name, &server).await
        {
            for t in tools {
                out.push(json!({
                    "name": format!("{server}__{}", t["name"].as_str().unwrap_or("")),
                    "description": t["description"],
                    "input_schema": t["inputSchema"],
                }));
            }
        }
    }
    out
}

/// POST /api/brain/stream — ask a question; the answer streams back as
/// server-sent events (`thread`, `retrieved`, `tool_start`, `tool_result`,
/// `step`, `text_delta`, `text_reset`, `answer`, `done`, or `error`).
/// Authorized by the short-lived token from `/api/brain/token` (its own
/// audience); what the asker holds is read again here, so the stream is
/// decided by capability like every other route.
/// The answer when the stream token's session check refuses. A check that
/// couldn't run (a record that couldn't be read: a server error) is ours to
/// fix, and the person is told to try again; only a session that really
/// ended, or one the team's sign-in rule refuses, says `session_ended`.
pub fn scoped_refusal(status: StatusCode) -> (StatusCode, Json<Value>) {
    if status.is_server_error() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "error": "Chat couldn't check your sign-in right now. Try again.",
                "code": "sign_in_check_failed",
            })),
        );
    }
    (
        status,
        Json(json!({ "error": "Your session ended. Sign in again.", "code": "session_ended" })),
    )
}

#[allow(clippy::type_complexity)]
pub async fn brain_stream(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    Json(body): Json<AskBody>,
) -> Result<
    axum::response::sse::Sse<
        std::pin::Pin<
            Box<dyn futures::Stream<Item = Result<Event, std::convert::Infallible>> + Send>,
        >,
    >,
    (StatusCode, Json<Value>),
> {
    let token = crate::auth::jwt::stream_token(&headers)
        .ok_or_else(|| fail(StatusCode::UNAUTHORIZED, "Sign in again."))?;
    let mut claims = crate::auth::jwt::validate_scoped_token(
        token,
        crate::auth::jwt::BRAIN_AUDIENCE,
        &state.secrets.jwt_secret,
    )
    .map_err(|_| fail(StatusCode::UNAUTHORIZED, "Sign in again."))?;
    // The session it was minted from must still stand, as on every request:
    // a team that turned on Require Okta sign-in since ends it here too.
    let minted_by = crate::auth::jwt::read_scoped_proof(
        token,
        crate::auth::jwt::BRAIN_AUDIENCE,
        &state.secrets.jwt_secret,
    );
    if let Err(r) = super::require_sso::check_scoped(&state, &claims, &minted_by).await {
        if r.status().is_server_error() {
            chat_answer_failed("/api/brain/stream", "sign_in_check");
        }
        return Err(scoped_refusal(r.status()));
    }
    // The token carries the member's stored role; what it holds is read now,
    // so a role changed since the token was minted is honored.
    let holder = super::roles::holder_for(&state, &claims).await;
    if !holder.holds("brain_ask") {
        return Err(fail(
            StatusCode::FORBIDDEN,
            "Your role can read shared chats but can't ask questions.",
        ));
    }
    let me = super::knowledge::person(&claims);
    claims.role = holder.floor().to_string();
    let question = body.question.trim().to_string();
    if question.is_empty() || question.chars().count() > MAX_QUESTION_CHARS {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            "Ask a question under 8,000 characters.",
        ));
    }

    let from_page = body.origin.as_deref() == Some(ORIGIN_KB_PAGE);
    let from_map = body.origin.as_deref() == Some(ORIGIN_APP_MAP);
    if from_page {
        super::knowledge_ask::count_ask(&state, &claims.team_id, &claims.email).await?;
    }

    // The thread: the asker's own, or a new one.
    let (thread, history) = match body.thread_id.as_deref().filter(|s| !s.is_empty()) {
        Some(id) => {
            let t = get_thread_record(&state, &claims.team_id, id)
                .await
                .map_err(|e| internal("chat thread", e))?
                .filter(|t| can_write(t, &claims.sub))
                .ok_or_else(|| fail(StatusCode::NOT_FOUND, "No such thread."))?;
            let mut h: Vec<Message> = query(&state, &claims.team_id, &message_prefix(&t.id))
                .await
                .map_err(|e| internal("chat messages", e))?;
            h.sort_by_key(|m| m.seq);
            // A pending answer is no answer yet: the model never reads its
            // holding line as something it said.
            settle_stale(&mut h, chrono::Utc::now());
            h.retain(|m| !m.pending);
            (t, h)
        }
        None => {
            let t = Thread {
                id: kb::new_id(),
                owner: claims.sub.clone(),
                owner_email: claims.email.clone(),
                title: common::truncate_str(&question.replace('\n', " "), 80).to_string(),
                shared: false,
                pinned: false,
                created_at: now(),
                updated_at: now(),
                messages: 0,
                origin: if from_page {
                    ORIGIN_KB_PAGE.to_string()
                } else if from_map {
                    ORIGIN_APP_MAP.to_string()
                } else {
                    String::new()
                },
            };
            put(&state, &claims.team_id, &thread_sk(&t.id), &t)
                .await
                .map_err(|e| internal("chat thread save", e))?;
            (t, Vec::new())
        }
    };

    let (api_key, model_id, check_model_id) = load_provider(&state, &claims.team_id).await;
    let st = super::knowledge::store(&state);
    // The built-in bases decide what Chat reads, as they do for AI tools:
    // a base closed to this person is never read for them (crate::bases).
    let open = {
        let auds = crate::bases::audiences(&state, &claims.team_id).await;
        let who = crate::bases::Asker {
            holder: &holder,
            email: &claims.email,
        };
        crate::bases::decide_all(&who, &auds, None)
    };
    let base_open = |k: &str| open.get(k).is_some_and(crate::bases::Decision::is_open);
    let readable_bases = if base_open(crate::lookups::TEAM) {
        super::knowledge::chat_readable(
            st.bases(&claims.team_id).await.unwrap_or_default(),
            &holder,
            &me,
        )
    } else {
        Vec::new()
    };
    let readable: Vec<String> = readable_bases.iter().map(|b| b.id.clone()).collect();
    // What the question asks for, with the thread before it: it decides
    // the answer's shape, where it must look, and the notes.
    let mut understood = super::chat_understand::read(&question, &history);
    understood.from_map = from_map;
    let all_repos = load_repos(&state, &claims.team_id).await;
    let repo_names: Vec<String> = all_repos.iter().map(|r| r.name.clone()).collect();
    let picks = resolve_picks(
        body.sources.as_ref(),
        &body.mentions,
        &readable,
        &repo_names,
    );
    let code_repos: Vec<RepoInfo> = if picks.code && base_open(crate::lookups::CODE) {
        all_repos
            .iter()
            .filter(|r| picks.repos.is_empty() || picks.repos.contains(&r.name))
            .cloned()
            .collect()
    } else {
        Vec::new()
    };
    let github = if (picks.code && !code_repos.is_empty()) || (picks.work && !all_repos.is_empty())
    {
        github_token(&state, &claims.team_id).await
    } else {
        None
    };
    // Code only from repositories the person's GitHub account can read.
    let (code_repos, _) = if code_repos.is_empty() {
        (code_repos, 0)
    } else {
        crate::bases::visible_repos(
            &state,
            &claims.team_id,
            &holder.role,
            claims.github_login.as_deref(),
            github.as_deref(),
            code_repos,
        )
        .await
    };
    // The repository skills, data sources and the code graph start from: the
    // one named in the question, else the one picked, else the first.
    let named = common::repo_read::mentioned(&code_repos, &question)
        .first()
        .map(|r| r.name.clone());
    let repo = named
        .or_else(|| picks.repo.clone().filter(|r| repo_names.contains(r)))
        .or_else(|| code_repos.first().map(|r| r.name.clone()))
        .or_else(|| repo_names.first().cloned())
        .unwrap_or_default();
    let repos = branches(&all_repos);
    let scope = ChatScope {
        team_id: claims.team_id.clone(),
        chat_id: format!("brain-{}", thread.id),
        branch: repos.get(&repo).cloned().unwrap_or_default(),
        repo,
        first: history.is_empty(),
        brain: true,
        mcp: false,
    };
    let needs_worker = picks.skills || picks.data_sources || picks.code;
    let (worker, mcp_tools) = tokio::join!(
        async {
            if needs_worker {
                super::plan_chat_tools::setup(&state, &scope).await
            } else {
                WorkerTools::default()
            }
        },
        async {
            if picks.connections {
                connection_tools(&state, &claims.team_id, &claims.email).await
            } else {
                Vec::new()
            }
        },
    );
    // Chosen by Chat: every active plugin; narrowed: the ones picked.
    let plugin_ids = if picks.auto {
        common::plugins::brain::sources(&plugin_kv(&state), &claims.team_id)
            .await
            .into_iter()
            .filter_map(|v| v["id"].as_str().map(str::to_string))
            .collect()
    } else {
        active_plugins(&state, &claims.team_id, &picks.plugins).await
    };
    let work = if picks.work {
        let (jira, installation_id) = tokio::join!(
            super::chat_work_tickets::load(&state, &claims.team_id),
            super::graph::installation_id(&state, &claims.team_id),
        );
        // Pull requests only in repositories the person's GitHub account
        // can read, as code.
        let (work_repos, _) = crate::bases::visible_repos(
            &state,
            &claims.team_id,
            &holder.role,
            claims.github_login.as_deref(),
            github.as_deref(),
            all_repos.clone(),
        )
        .await;
        Some(super::chat_work::Ctx {
            state: state.clone(),
            claims: claims.clone(),
            readable: crate::bases::readable_kinds(&holder, &open),
            holder: holder.clone(),
            repos: work_repos.iter().map(|r| r.name.clone()).collect(),
            github_token: github.clone(),
            installation_id,
            jira,
            caller: common::github_budget::caller::CHAT,
            needs_shape: understood.needs_shape(),
        })
    } else {
        None
    };
    // Code reads only when the question reads code.
    let github = github.filter(|_| picks.code && !code_repos.is_empty());
    // The app map is drawn from the code: offered when code may be read and
    // the team has a built map.
    let has_map = picks.code
        && base_open(crate::lookups::CODE)
        && common::app_map::has_graph(&state.s3, &state.config.bucket_name, &claims.team_id).await;
    let picks_kbs = picks.knowledge.clone();
    let picked_bases: Vec<(String, String)> = readable_bases
        .iter()
        .filter(|b| picks_kbs.contains(&b.id))
        .map(|b| (b.id.clone(), b.name.clone()))
        .collect();
    let kb_health = knowledge_health(&state, &claims.team_id, &picked_bases).await;
    let run = Run {
        state: state.clone(),
        team_id: claims.team_id.clone(),
        user_email: claims.email.clone(),
        api_key: api_key.unwrap_or_default(),
        model_id,
        check_model_id,
        kb_ids: picks.knowledge.clone(),
        picks,
        repos,
        code_repos,
        github_token: github,
        mcp_tools,
        plugin_ids,
        worker,
        scope,
        missing: super::chat_policy::missing_connections(&state, &claims.team_id, &claims.email)
            .await,
        is_admin: claims.holder().holds("integrations"),
        run_note: run_note(&state, &claims.team_id, &mentioned_runs(&body.mentions)).await,
        found: std::sync::Mutex::new(Vec::new()),
        work,
        kb_names: readable_bases
            .iter()
            .filter(|b| picks_kbs.contains(&b.id))
            .map(|b| b.name.clone())
            .collect(),
        kb_health,
        kb_bases: picked_bases,
        understood,
        role: claims.role.clone(),
        github_linked: claims
            .github_login
            .as_deref()
            .is_some_and(|l| !l.trim().is_empty()),
        has_map,
        stated: common::team_rules::from_chat(&question, &repo_names),
    };
    // Who may keep them: the Instructions page's permission.
    let can_keep_rules = holder.holds("agent_settings");

    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Event, std::convert::Infallible>>(256);
    let user_id = claims.sub.clone();
    let attachments = body.attachments.clone();
    let mentions = body.mentions.clone();
    let origin_page = from_page;
    info!(
        team_id = %claims.team_id,
        thread = %thread.id,
        kbs = run.kb_ids.len(),
        repos = run.code_repos.len(),
        code = run.github_token.is_some(),
        "Chat question"
    );
    tokio::spawn(async move {
        let sink = chat_agent::ChannelSink(tx.clone());
        sink.send("thread", json!({ "id": thread.id, "title": thread.title }))
            .await;
        if run.api_key.is_empty() && !common::model_provider::is_bedrock() {
            sink.send("error", json!({ "message": "Add a model provider key in your AI model settings to use Chat." }))
                .await;
            sink.send("done", json!({})).await;
            return;
        }
        // The exchange's place in the thread: an answer that goes on in the
        // background is kept there as pending, and replaced in place.
        let seq = thread.messages;
        let names: Vec<String> = attachments
            .iter()
            .map(|a| kb::clean_file_name(&a.name))
            .collect();
        let user_msg = Message {
            seq,
            role: "user".into(),
            content: question.clone(),
            grounded: true,
            sources: run.picks.clone(),
            mentions,
            attachments: names,
            at: now(),
            ..Default::default()
        };
        let store = DynamoKeep(run.state.clone());
        let keeper = Keeper::new(&store, run.team_id.clone(), thread.clone(), user_msg);
        let Some((fin, used, map)) = settled(
            &keeper,
            answer(
                &run,
                &sink,
                &keeper,
                &user_id,
                &question,
                &history,
                &attachments,
            ),
        )
        .await
        else {
            // The model couldn't be reached (the error was sent) or the run
            // stopped: nothing new is kept, and a pending answer kept
            // earlier now says it couldn't finish (`settled`).
            chat_answer_failed("/api/brain/stream", "model");
            sink.send("done", json!({})).await;
            return;
        };
        sink.send(
            "answer",
            json!({ "text": fin.text, "citations": fin.citations, "grounded": fin.grounded, "map": map }),
        )
        .await;
        chat_answered("/api/brain/stream");
        let rules_card = (!run.stated.is_empty()).then(
            || json!({ "items": run.stated, "can_keep": can_keep_rules, "thread": thread.id }),
        );
        if let Some(card) = &rules_card {
            sink.send("rules", card.clone()).await;
        }
        // Keep the exchange: the finished answer replaces a pending one in
        // place.
        let bot_msg = Message {
            citations: fin.citations.clone(),
            grounded: fin.grounded,
            used,
            map: kept_map(map),
            rules: rules_card,
            ..keeper.answer_msg(&fin.text, false)
        };
        let saved = keeper.finish(&bot_msg).await;
        match saved {
            // One more Chat answer on the release this install runs (only
            // the count: the release evidence, common::release_use).
            Ok(_) => {
                common::release_use::record(
                    &run.state.dynamo,
                    &run.state.config.settings_table_name,
                    common::release_use::Done::Answer,
                )
                .await
            }
            Err(e) => error!(error = %e, "Chat answer not saved"),
        }
        if !run.kb_ids.is_empty() {
            use common::knowledge::usage;
            let found = run.found.lock().map(|f| f.clone()).unwrap_or_default();
            let cited: Vec<String> = fin
                .citations
                .iter()
                .filter(|c| !c.base.is_empty())
                .map(|c| c.title.clone())
                .collect();
            let outcome = if found.is_empty() {
                usage::outcome::NO_HITS
            } else if fin.grounded {
                usage::outcome::ANSWERED
            } else {
                usage::outcome::NO_SOURCE
            };
            // Only the bases something came from, or the one the page asked.
            let mut kbs: Vec<String> = run
                .kb_ids
                .iter()
                .filter(|k| found.iter().any(|(b, _, _)| b == *k))
                .cloned()
                .collect();
            if kbs.is_empty() && run.kb_ids.len() == 1 {
                kbs = run.kb_ids.clone();
            }
            let evs = usage::events(
                &kbs,
                if origin_page {
                    usage::surface::PAGE
                } else {
                    usage::surface::CHAT
                },
                &run.user_email,
                &thread.id,
                &question,
                &found,
                &cited,
                outcome,
                &now(),
            );
            usage::log(
                &run.state.dynamo,
                &run.state.config.settings_table_name,
                &run.team_id,
                &evs,
            )
            .await;
        }
        sink.send("done", json!({})).await;
    });

    let stream: std::pin::Pin<
        Box<dyn futures::Stream<Item = Result<Event, std::convert::Infallible>> + Send>,
    > = Box::pin(tokio_stream::wrappers::ReceiverStream::new(rx));
    Ok(axum::response::sse::Sse::new(stream).keep_alive(
        axum::response::sse::KeepAlive::new()
            .interval(std::time::Duration::from_secs(15))
            .text(""),
    ))
}

/// The model's input for this question: the earlier exchange, then the
/// retrieved sources, any notes, and the question.
fn build_messages(
    history: &[Message],
    sources_block: &str,
    notes: &str,
    question: &str,
) -> Vec<Value> {
    let mut out: Vec<Value> = Vec::new();
    let start = history.len().saturating_sub(HISTORY);
    for m in &history[start..] {
        if m.content.trim().is_empty() {
            continue;
        }
        let role = if m.role == "assistant" {
            "assistant"
        } else {
            "user"
        };
        // Two messages of the same role in a row are merged.
        if out.last().is_some_and(|l| l["role"] == role) {
            continue;
        }
        out.push(json!({ "role": role, "content": [{"type": "text", "text": m.content}] }));
    }
    if out.last().is_some_and(|l| l["role"] == "user") {
        out.pop();
    }
    if out.first().is_some_and(|f| f["role"] == "assistant") {
        out.remove(0);
    }
    let block = if sources_block.trim().is_empty() {
        "(no knowledge passages matched this question)".to_string()
    } else {
        sources_block.to_string()
    };
    out.push(json!({ "role": "user", "content": [{"type": "text", "text":
        format!("<sources>\n{block}</sources>\n{notes}\nQuestion: {question}")
    }]}));
    out
}

/// A note naming the repositories a question mentions, so the model opens
/// them instead of looking for their names in the code.
pub fn mention_note(repos: &[RepoInfo], question: &str) -> String {
    let named = common::repo_read::mentioned(repos, question);
    if named.is_empty() {
        return String::new();
    }
    let names: Vec<&str> = named.iter().map(|r| r.name.as_str()).collect();
    format!(
        "\nThe question names the team's repository {}. Read it with your code tools.\n",
        names.join(" and ")
    )
}

/// Retrieves, runs the answer loop and finalizes the answer, with the mini
/// map of the parts its map lookups touched. None when the model couldn't be
/// reached (the error was already sent).
async fn answer(
    run: &Run,
    sink: &chat_agent::ChannelSink,
    keeper: &Keeper<'_>,
    user_id: &str,
    question: &str,
    history: &[Message],
    attachments: &[AttachmentRef],
) -> Option<(Final, Vec<Value>, Option<Value>)> {
    let started = std::time::Instant::now();
    let mut reg = Registry::default();
    let state = &run.state;

    // 1. Retrieve knowledge first, in code.
    let mut first_ids: Vec<String> = Vec::new();
    if !run.kb_ids.is_empty() {
        let meter = crate::model_call::chat_meter(state, &run.team_id);
        let titan = Titan {
            client: &state.bedrock,
            meter: &meter,
        };
        let st = super::knowledge::store(state);
        let servers = super::knowledge::servers(state, &run.team_id);
        match crate::lookups::knowledge(
            &st,
            &titan,
            &super::knowledge::retriever(state, "brain", &servers, Some(&run.user_email)),
            &run.team_id,
            &run.kb_ids,
            &retrieval_query(question, history),
            RETRIEVE_K,
            chrono::Utc::now(),
        )
        .await
        {
            Ok(found) => {
                run.note_found(&found.hits);
                super::knowledge::reembed(state, &run.team_id, &found.stale).await;
                first_ids.extend(reg.add_hits_with_health(&found.hits, &|kb| run.health_line(kb)));
            }
            Err(e) => warn!(error = %e, "Chat retrieval failed"),
        }
    }
    let (att_ids, problems) = read_attachments(
        state,
        &run.team_id,
        user_id,
        question,
        attachments,
        &mut reg,
    )
    .await;
    first_ids.extend(att_ids);
    sink.send(
        "retrieved",
        json!({
            "sources": first_ids.iter().filter_map(|id| reg.get(id)).cloned().collect::<Vec<_>>(),
        }),
    )
    .await;

    let mut tools = tool_defs(run);
    // What the question names and asks for puts the tool that holds the
    // answer first.
    let understood = &run.understood;
    understood.order(&mut tools, question);
    // Agent permissions: a connection the asker can't use yet is offered as
    // a sign-in card, and every call is asked of the gate first.
    if let Some(t) = super::chat_policy::sign_in_tool(&run.missing) {
        tools.insert(0, t);
    }
    let mut gate = super::chat_policy::gate_for(
        state,
        common::agent_policy::Agent::BrainChat,
        &run.team_id,
        &run.user_email,
        &run.scope.chat_id,
        &run.scope.repo,
        &tools,
    );
    super::chat_policy::offer(&mut gate, &mut tools).await;
    super::chat_policy::settle_connected(state, &run.team_id, &gate.ctx.thread_id, &run.user_email)
        .await;
    // Nothing found and nothing to look up: say so without a model call.
    if reg.is_empty() && tools.is_empty() {
        super::chat_log::Answered::without_model(started, understood.intent().key(), "no_lookup")
            .log(&run.team_id);
        return Some((finalize("", &reg), Vec::new(), None));
    }

    let mut notes = mention_note(&run.code_repos, question);
    let offered: Vec<&str> = tools.iter().filter_map(|t| t["name"].as_str()).collect();
    notes.push_str(&understood.notes(&offered));
    // A base the answer may read that is failing or behind: said first.
    notes.push_str(&run.health_warnings_after(&run.kb_ids, history));
    // A status question's answer is in the tickets, pull requests and runs,
    // an orientation's in the team's setup, a correction's in a check made
    // now: an answer that didn't look there goes back once.
    let must_look = understood.must_look(&offered, question);
    let evidence = understood.evidence_first(&offered);
    notes.push_str(&run.run_note);
    notes.push_str(&common::team_rules::chat_note(&run.stated));
    if !problems.is_empty() {
        notes.push_str(&format!(
            "\nAttached files that couldn't be read: {}\n",
            problems.join("; ")
        ));
    }
    if !run.worker.prompt.is_empty() && (run.picks.skills || run.picks.data_sources) {
        notes.push_str(&format!(
            "\nThe team's own tools for this question:{}\n",
            run.worker.prompt
        ));
    }
    let messages = build_messages(history, &reg.render(&first_ids), &notes, question);
    let host_http = common::mcp_remote::http::GuardedHttps;
    let host = run.github_token.as_ref().map(|t| GitHubHost {
        http: &host_http,
        auth: format!("Bearer {t}"),
    });
    let mut toolbox = BrainTools {
        run,
        reader: host
            .as_ref()
            .map(|h| CodeReader::new(h, run.code_repos.clone())),
        gate,
        defs: tools,
        used: Used::default(),
        called: Vec::new(),
        map: None,
        failed: 0,
    };
    let api_model = chat_agent::ApiModel {
        http: reqwest::Client::new(),
        api_key: run.api_key.clone(),
        meter: crate::model_call::chat_meter(state, &run.team_id),
        model_id: run.model_id.clone(),
        check_model_id: run.check_model_id.clone(),
        kind_of: kind_of_tool,
    };
    // Counts the answer's turns and whether the limit forced it, for the log.
    let model = super::chat_log::Counted::new(&api_model);

    let ask = chat_agent::Ask {
        system: system_prompt(&run.code_repos, run.github_token.is_some()),
        messages,
        question,
        limits: understood.limits(),
        must_look,
        uncited_ok: understood.uncited_ok(),
        evidence,
        background: Some(keeper),
        firm: understood.intent().evidence_first(),
    };
    info!(team_id = %run.team_id, intent = understood.intent().key(), "Chat: the question reads");
    let out = match chat_agent::run(&model, &mut toolbox, sink, &mut reg, ask).await {
        Ok(out) => out,
        Err(_) => {
            // The model couldn't be reached: the line still says how far it got.
            super::chat_log::Answered::of(
                &model,
                started,
                understood.intent().key(),
                toolbox.failed,
            )
            .ended("model_down")
            .log(&run.team_id);
            return None;
        }
    };
    super::chat_log::Answered::of(&model, started, understood.intent().key(), toolbox.failed)
        .with(&out)
        .log(&run.team_id);
    let map = toolbox
        .map
        .as_ref()
        .and_then(|m| m.mini_map(&chrono::Utc::now().to_rfc3339()));
    Some((out.fin, out.used, map))
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::knowledge::answer::NO_SOURCE_ANSWER;

    fn thread(owner: &str, shared: bool) -> Thread {
        Thread {
            id: "t1".into(),
            owner: owner.into(),
            title: "q".into(),
            shared,
            ..Default::default()
        }
    }

    /// A change made by someone else between a thread read and its write.
    type Meanwhile = Box<dyn FnOnce(&mut HashMap<String, String>) + Send>;

    /// The settings table in memory. `fail_writes` refuses that many next
    /// message writes; `meanwhile` lands a change just before the next swap.
    #[derive(Default)]
    struct MemKeep {
        rows: std::sync::Mutex<HashMap<String, String>>,
        fail_writes: std::sync::atomic::AtomicUsize,
        meanwhile: std::sync::Mutex<Option<Meanwhile>>,
    }

    impl MemKeep {
        fn get<T: for<'de> Deserialize<'de>>(&self, key: &str) -> T {
            serde_json::from_str(&self.rows.lock().unwrap()[key]).unwrap()
        }
        fn set<T: Serialize>(&self, key: &str, v: &T) {
            self.rows
                .lock()
                .unwrap()
                .insert(key.to_string(), serde_json::to_string(v).unwrap());
        }
    }

    #[async_trait::async_trait]
    impl Keep for MemKeep {
        async fn keep(&self, team_id: &str, sk: &str, item: Value) -> Result<(), String> {
            let left = self.fail_writes.load(std::sync::atomic::Ordering::SeqCst);
            if left > 0 {
                self.fail_writes
                    .store(left - 1, std::sync::atomic::Ordering::SeqCst);
                return Err("put: throttled".into());
            }
            self.rows
                .lock()
                .unwrap()
                .insert(format!("{team_id}|{sk}"), item.to_string());
            Ok(())
        }
        async fn read(&self, team_id: &str, sk: &str) -> Result<Option<String>, String> {
            Ok(self
                .rows
                .lock()
                .unwrap()
                .get(&format!("{team_id}|{sk}"))
                .cloned())
        }
        async fn swap(
            &self,
            team_id: &str,
            sk: &str,
            seen: Option<&str>,
            item: &str,
        ) -> Result<bool, String> {
            let mut rows = self.rows.lock().unwrap();
            if let Some(change) = self.meanwhile.lock().unwrap().take() {
                change(&mut rows);
            }
            let key = format!("{team_id}|{sk}");
            if rows.get(&key).map(String::as_str) != seen {
                return Ok(false);
            }
            rows.insert(key, item.to_string());
            Ok(true)
        }
    }

    fn keeper_on<'a>(store: &'a MemKeep, t: &Thread) -> Keeper<'a> {
        Keeper::new(
            store,
            "team1".into(),
            Thread {
                messages: 4,
                ..t.clone()
            },
            Message {
                seq: 4,
                role: "user".into(),
                content: "why does the search latency alarm keep going off?".into(),
                ..Default::default()
            },
        )
    }

    /// An answer that goes on in the background is kept as pending at its
    /// place in the thread, and the finished answer replaces it there.
    #[tokio::test]
    async fn a_background_answer_is_kept_pending_and_replaced_in_place() {
        use chat_agent::Background;
        let store = MemKeep::default();
        let t = thread("u1", false);
        let keeper = keeper_on(&store, &t);
        keeper.started(chat_agent::STILL_CHECKING).await;
        let key = format!("team1|{}", message_sk(&t.id, 5));
        let tkey = format!("team1|{}", thread_sk(&t.id));
        let pending: Message = store.get(&key);
        assert!(pending.pending && pending.role == "assistant");
        assert_eq!(pending.content, chat_agent::STILL_CHECKING);
        assert_eq!(store.get::<Thread>(&tkey).messages, 6);
        let done = Message {
            grounded: true,
            ..keeper.answer_msg("One path is slow all day [S1].", false)
        };
        keeper.finish(&done).await.unwrap();
        // Same place: three records (question, answer, thread), the answer replaced.
        assert_eq!(store.rows.lock().unwrap().len(), 3);
        let fin: Message = store.get(&key);
        assert!(!fin.pending);
        assert_eq!(fin.seq, 5);
        assert!(fin.content.starts_with("One path is slow all day"));
        assert_eq!(store.get::<Thread>(&tkey).messages, 6);
    }

    /// The model goes down after the pending answer was kept: the pending
    /// answer is replaced by the line saying it couldn't finish.
    #[tokio::test]
    async fn a_run_that_fails_after_the_pending_answer_leaves_no_pending_answer() {
        use chat_agent::Background;
        let store = MemKeep::default();
        let t = thread("u1", false);
        let keeper = keeper_on(&store, &t);
        let out: Option<()> = settled(&keeper, async {
            keeper.started(chat_agent::STILL_CHECKING).await;
            None
        })
        .await;
        assert!(out.is_none());
        let m: Message = store.get(&format!("team1|{}", message_sk(&t.id, 5)));
        assert!(!m.pending && !m.grounded, "{m:?}");
        assert_eq!(m.content, COULDNT_FINISH);
    }

    /// A run that panics after the pending answer was kept: the same.
    #[tokio::test]
    async fn a_run_that_panics_after_the_pending_answer_leaves_no_pending_answer() {
        use chat_agent::Background;
        let store = MemKeep::default();
        let t = thread("u1", false);
        let keeper = keeper_on(&store, &t);
        let out: Option<()> = settled(&keeper, async {
            keeper.started(chat_agent::STILL_CHECKING).await;
            panic!("a tool broke");
        })
        .await;
        assert!(out.is_none());
        let m: Message = store.get(&format!("team1|{}", message_sk(&t.id, 5)));
        assert!(!m.pending);
        assert_eq!(m.content, COULDNT_FINISH);
    }

    /// The finished answer can't be written after the pending one was: the
    /// pending one is settled on the next try, never left as it was.
    #[tokio::test]
    async fn a_finished_answer_that_cant_be_kept_leaves_no_pending_answer() {
        use chat_agent::Background;
        let store = MemKeep::default();
        let t = thread("u1", false);
        let keeper = keeper_on(&store, &t);
        keeper.started(chat_agent::STILL_CHECKING).await;
        store
            .fail_writes
            .store(1, std::sync::atomic::Ordering::SeqCst);
        let done = keeper.answer_msg("One path is slow all day [S1].", false);
        assert!(keeper.finish(&done).await.is_err());
        let m: Message = store.get(&format!("team1|{}", message_sk(&t.id, 5)));
        assert!(!m.pending);
        assert_eq!(m.content, COULDNT_FINISH);
    }

    /// A run that fails before any pending answer writes nothing.
    #[tokio::test]
    async fn a_run_that_fails_in_the_foreground_keeps_nothing() {
        let store = MemKeep::default();
        let t = thread("u1", false);
        let keeper = keeper_on(&store, &t);
        let out: Option<()> = settled(&keeper, async { None }).await;
        assert!(out.is_none());
        assert!(store.rows.lock().unwrap().is_empty());
    }

    /// While the answer runs in the background the asker renames and pins
    /// the thread and asks a follow-up (two more messages). The finished
    /// answer keeps all of it: the count never goes back.
    #[tokio::test]
    async fn a_finished_answer_keeps_what_changed_on_the_thread_meanwhile() {
        use chat_agent::Background;
        let store = MemKeep::default();
        let t = thread("u1", false);
        let keeper = keeper_on(&store, &t);
        keeper.started(chat_agent::STILL_CHECKING).await;
        let tkey = format!("team1|{}", thread_sk(&t.id));
        let mut now_thread: Thread = store.get(&tkey);
        now_thread.title = "Search alarm".into();
        now_thread.pinned = true;
        now_thread.messages = 8;
        store.set(&tkey, &now_thread);
        let done = keeper.answer_msg("One path is slow all day [S1].", false);
        keeper.finish(&done).await.unwrap();
        let kept: Thread = store.get(&tkey);
        assert_eq!(kept.messages, 8);
        assert!(kept.pinned);
        assert_eq!(kept.title, "Search alarm");
    }

    /// A follow-up lands between the thread's read and its write: the write
    /// is refused, the thread is read again, and the follow-up's count stays.
    #[tokio::test]
    async fn a_thread_write_raced_by_a_follow_up_is_redone_on_the_thread_as_it_is() {
        let store = MemKeep::default();
        let t = thread("u1", false);
        let tkey = format!("team1|{}", thread_sk(&t.id));
        store.set(
            &tkey,
            &Thread {
                messages: 6,
                ..t.clone()
            },
        );
        let key = tkey.clone();
        *store.meanwhile.lock().unwrap() = Some(Box::new(move |rows| {
            let mut th: Thread = serde_json::from_str(&rows[&key]).unwrap();
            th.messages = 10;
            th.shared = true;
            rows.insert(key, serde_json::to_string(&th).unwrap());
        }));
        keep_thread(&store, "team1", &t, 6).await.unwrap();
        let kept: Thread = store.get(&tkey);
        assert_eq!(kept.messages, 10);
        assert!(kept.shared);
    }

    /// A pending answer whose run can't be going any more reads as
    /// unfinished; a recent one stays pending.
    #[test]
    fn a_pending_answer_left_by_a_stopped_run_reads_as_unfinished() {
        let at = chrono::Utc::now();
        let old = (at - chrono::Duration::seconds(STALE_PENDING.as_secs() as i64 + 1)).to_rfc3339();
        let recent = (at - chrono::Duration::seconds(30)).to_rfc3339();
        let mut msgs = vec![
            Message {
                seq: 1,
                pending: true,
                at: old,
                content: chat_agent::STILL_CHECKING.into(),
                ..Default::default()
            },
            Message {
                seq: 3,
                pending: true,
                at: recent,
                content: chat_agent::STILL_CHECKING.into(),
                ..Default::default()
            },
        ];
        settle_stale(&mut msgs, at);
        assert!(!msgs[0].pending && msgs[0].content == COULDNT_FINISH);
        assert!(msgs[1].pending);
    }

    #[test]
    fn plugins_are_their_own_source() {
        use common::plugins::brain::{ASK_TOOL, SOURCE_KEY};
        assert_eq!(kind_of_tool(ASK_TOOL), SOURCE_KEY);
        assert!(SOURCE_KINDS.iter().any(|k| k.key == SOURCE_KEY));
        let mut picks = Picks::default();
        assert!(!picks.allows(SOURCE_KEY));
        picks.plugins = vec!["marketing".into()];
        assert!(picks.allows(SOURCE_KEY));
        assert!(
            !picks.allows("connections"),
            "picking a plugin turns on nothing else"
        );
        assert_eq!(
            tool_label(ASK_TOOL, &json!({"plugin": "marketing"})),
            "Asked the marketing plugin"
        );
    }

    /// Threads by (team, id); ids in `broken` fail to delete.
    #[derive(Default)]
    struct MapThreads {
        rows: std::sync::Mutex<HashMap<(String, String), Thread>>,
        broken: Vec<String>,
    }

    impl MapThreads {
        fn add(&self, team: &str, id: &str, owner: &str, shared: bool) {
            let t = Thread {
                id: id.into(),
                owner: owner.into(),
                shared,
                ..Default::default()
            };
            self.rows
                .lock()
                .unwrap()
                .insert((team.into(), id.into()), t);
        }
        fn has(&self, team: &str, id: &str) -> bool {
            self.rows
                .lock()
                .unwrap()
                .contains_key(&(team.to_string(), id.to_string()))
        }
    }

    impl ThreadStore for MapThreads {
        async fn thread(&self, team_id: &str, id: &str) -> Result<Option<Thread>, String> {
            Ok(self
                .rows
                .lock()
                .unwrap()
                .get(&(team_id.to_string(), id.to_string()))
                .cloned())
        }
        async fn remove(&self, team_id: &str, id: &str) -> Result<(), String> {
            if self.broken.iter().any(|b| b == id) {
                return Err("throttled".into());
            }
            self.rows
                .lock()
                .unwrap()
                .remove(&(team_id.to_string(), id.to_string()));
            Ok(())
        }
    }

    fn ids(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[tokio::test]
    async fn bulk_delete_removes_only_the_callers_own_chats_in_their_team() {
        let store = MapThreads::default();
        store.add("TEAM#a", "t1", "USER#me", false);
        store.add("TEAM#a", "t2", "USER#me", true);
        // Another person's chats in the same team: private, then shared.
        store.add("TEAM#a", "t3", "USER#other", false);
        store.add("TEAM#a", "t4", "USER#other", true);
        // The caller's own user id, but a chat of another team.
        store.add("TEAM#b", "t5", "USER#me", false);
        let out = delete_many(
            &store,
            "TEAM#a",
            "USER#me",
            &ids(&["t1", "t2", "t3", "t4", "t5", "nope"]),
        )
        .await;
        let got: Vec<(&str, bool, Option<&str>)> = out
            .iter()
            .map(|r| (r.id.as_str(), r.ok, r.error.as_deref()))
            .collect();
        assert_eq!(
            got,
            vec![
                ("t1", true, None),
                ("t2", true, None),
                // Someone else's private chat reads as missing: no leak.
                ("t3", false, Some("No such chat.")),
                (
                    "t4",
                    false,
                    Some("Only the person who started a chat can delete it.")
                ),
                ("t5", false, Some("No such chat.")),
                ("nope", false, Some("No such chat.")),
            ]
        );
        assert!(!store.has("TEAM#a", "t1") && !store.has("TEAM#a", "t2"));
        assert!(store.has("TEAM#a", "t3"), "another person's chat is kept");
        assert!(store.has("TEAM#a", "t4"), "a shared chat is kept");
        assert!(store.has("TEAM#b", "t5"), "another team's chat is kept");
    }

    #[tokio::test]
    async fn one_failed_delete_stops_nothing_else() {
        let store = MapThreads {
            broken: ids(&["t2"]),
            ..Default::default()
        };
        for id in ["t1", "t2", "t3"] {
            store.add("TEAM#a", id, "USER#me", false);
        }
        let out = delete_many(&store, "TEAM#a", "USER#me", &ids(&["t1", "t2", "t3"])).await;
        assert_eq!(
            out.iter().map(|r| r.ok).collect::<Vec<_>>(),
            vec![true, false, true]
        );
        assert_eq!(
            out[1].error.as_deref(),
            Some("Something went wrong. Try again.")
        );
        assert!(store.has("TEAM#a", "t2") && !store.has("TEAM#a", "t3"));
        // The answer the dashboard reads: one entry per id, `error` only on failures.
        assert_eq!(
            serde_json::to_value(&out[0]).unwrap(),
            json!({ "id": "t1", "ok": true })
        );
    }

    #[test]
    fn bulk_delete_takes_one_to_a_hundred_distinct_ids() {
        assert!(bulk_ids(&[]).is_err());
        assert!(bulk_ids(&ids(&[" "])).is_err());
        assert_eq!(bulk_ids(&ids(&["a", "b", "a"])).unwrap(), ids(&["a", "b"]));
        let hundred: Vec<String> = (0..MAX_BULK_DELETE).map(|i| format!("t{i}")).collect();
        assert_eq!(bulk_ids(&hundred).unwrap().len(), MAX_BULK_DELETE);
        let more: Vec<String> = (0..=MAX_BULK_DELETE).map(|i| format!("t{i}")).collect();
        assert_eq!(
            bulk_ids(&more).unwrap_err(),
            "Delete up to 100 chats at a time."
        );
    }

    #[test]
    fn single_and_bulk_delete_decide_the_same_way() {
        let mine = thread("USER#a", false);
        assert_eq!(delete_verdict(Some(&mine), "USER#a"), Verdict::Delete);
        assert_eq!(delete_verdict(Some(&mine), "USER#b"), Verdict::NotFound);
        let shared = thread("USER#a", true);
        assert_eq!(delete_verdict(Some(&shared), "USER#b"), Verdict::NotYours);
        assert_eq!(delete_verdict(None, "USER#a"), Verdict::NotFound);
    }

    #[test]
    fn threads_are_private_until_shared_and_only_the_owner_writes() {
        let private = thread("USER#a", false);
        assert!(can_read(&private, "USER#a"));
        assert!(!can_read(&private, "USER#b"));
        let shared = thread("USER#a", true);
        assert!(can_read(&shared, "USER#b"));
        assert!(!can_write(&shared, "USER#b"));
        assert!(can_write(&shared, "USER#a"));
    }

    #[test]
    fn tools_map_to_the_source_they_read() {
        assert_eq!(kind_of_tool("search_knowledge"), "knowledge");
        assert_eq!(kind_of_tool("search_memories"), "memories");
        assert_eq!(kind_of_tool("ask_team_agent"), "skills");
        assert_eq!(kind_of_tool("github__read_file"), "code");
        assert_eq!(kind_of_tool("graph_callers"), "code");
        assert_eq!(kind_of_tool("notion__search"), "connections");
        assert_eq!(kind_of_tool("logs_search"), "data_sources");
        // Every kind a tool maps to is one the picker offers.
        for t in [
            "search_knowledge",
            "search_memories",
            "read_skill",
            "github__x",
            "a__b",
            "x",
        ] {
            assert!(SOURCE_KINDS.iter().any(|k| k.key == kind_of_tool(t)), "{t}");
        }
    }

    fn run(title: &str, repo: &str) -> RecentRun {
        RecentRun {
            title: title.into(),
            repo: repo.into(),
            id: String::new(),
            status: "completed".into(),
        }
    }

    fn thread_of(owner: &str, id: &str, pinned: bool) -> Thread {
        Thread {
            id: id.into(),
            owner: owner.into(),
            pinned,
            ..Default::default()
        }
    }

    #[test]
    fn a_question_from_a_knowledge_base_page_is_marked_on_its_thread() {
        let body: AskBody = serde_json::from_value(json!({
            "question": "How do we backfill?",
            "mentions": [{"kind": "knowledge", "id": "kb1"}],
            "origin": "kb_page",
        }))
        .unwrap();
        assert_eq!(body.origin.as_deref(), Some(ORIGIN_KB_PAGE));
        let older: AskBody = serde_json::from_value(json!({"question": "q"})).unwrap();
        assert!(older.origin.is_none());
        let t = Thread {
            origin: ORIGIN_KB_PAGE.into(),
            ..thread("u1", false)
        };
        assert_eq!(thread_json(&t, "u1")["origin"], "kb_page");
        let saved: Thread =
            serde_json::from_str(&serde_json::to_string(&thread("u1", false)).unwrap()).unwrap();
        assert!(
            saved.origin.is_empty(),
            "Chat's own threads stay as they were"
        );
    }

    #[test]
    fn up_to_five_chats_are_pinned_per_person() {
        let mut ts: Vec<Thread> = (0..4)
            .map(|i| thread_of("u1", &format!("t{i}"), true))
            .collect();
        ts.push(thread_of("u2", "x", true));
        assert!(may_pin(&ts, "u1", "t9"), "4 pinned: a fifth is allowed");
        ts.push(thread_of("u1", "t4", true));
        assert!(!may_pin(&ts, "u1", "t9"), "5 pinned: a sixth is refused");
        assert!(
            may_pin(&ts, "u1", "t4"),
            "re-pinning one already pinned isn't counted twice"
        );
        assert!(may_pin(&ts, "u2", "y"), "another person's pins don't count");
        // A shared chat shows unpinned to everyone but its owner.
        let t = thread_of("u1", "t0", true);
        assert_eq!(thread_json(&t, "u2")["pinned"], false);
        assert_eq!(thread_json(&t, "u1")["pinned"], true);
    }

    #[test]
    fn a_data_source_lookup_says_what_it_read() {
        assert_eq!(
            tool_label(
                "api_get",
                &json!({"source": "Orders API", "path": "/v1/orders/42"})
            ),
            "Read /v1/orders/42 from Orders API"
        );
        assert_eq!(
            tool_label("api_get", &json!({"path": "/v1/orders"})),
            "Read /v1/orders from the team's API"
        );
        assert_eq!(
            tool_label("db_query", &json!({"source": "billing"})),
            "Queried billing"
        );
        // Nothing reads "api get" any more; an unknown tool keeps its name.
        assert!(!tool_label("api_get", &json!({})).contains("api get"));
        assert_eq!(tool_label("some_tool", &json!({})), "some tool");
    }

    #[test]
    fn what_needs_me_leads_the_starters_and_reads_everything() {
        let mut waiting = run("Add a Heading component", "acme/web");
        waiting.id = "01RUNWAITING".into();
        waiting.status = "needs_input".into();
        let repos = vec!["acme/web".to_string()];
        let s = starter_questions(&[], &repos, &[waiting, run("Fix login", "acme/web")]);
        assert_eq!(s[0].question, NEEDS_ME_STARTER);
        assert_eq!(s[0].why, "1 run is waiting on an answer");
        // It reads everything waiting on the person, not only the runs: no
        // run mentions, the team's work on.
        assert!(s[0].mentions.is_empty());
        assert!(s[0].sources.work);
        assert!(crate::routes::chat_hints::read(NEEDS_ME_STARTER).needs_me);
        // Without waiting runs it still leads, for tickets and reviews.
        let s = starter_questions(&[], &repos, &[run("Fix login", "acme/web")]);
        assert_eq!(s[0].question, NEEDS_ME_STARTER);
        assert_eq!(s[0].why, "Runs, tickets and pull requests waiting on you");
        // With nothing connected there is nothing to read.
        assert!(starter_questions(&[], &[], &[]).is_empty());
    }

    #[test]
    fn run_mentions_are_checked_capped_and_never_narrow_sources() {
        let m = |kind: &str, id: &str| Mention {
            kind: kind.into(),
            id: id.into(),
        };
        let ms = vec![
            m("run", "01A"),
            m("run", "01A"),
            m("run", "bad id;drop"),
            m("run", "01B"),
            m("repo", "acme/web"),
        ];
        assert_eq!(
            mentioned_runs(&ms),
            vec!["01A".to_string(), "01B".to_string()]
        );
        let many: Vec<Mention> = (0..9).map(|i| m("run", &format!("01R{i}"))).collect();
        assert_eq!(mentioned_runs(&many).len(), MAX_RUN_CONTEXT);
        // A run mention alone leaves Chat reading everything it may.
        let p = resolve_picks(None, &[m("run", "01A")], &[], &["acme/web".to_string()]);
        assert!(p.auto);
    }

    #[test]
    fn a_run_context_line_says_what_it_waits_on() {
        let mut item = HashMap::new();
        let put = |item: &mut HashMap<String, AttributeValue>, k: &str, v: &str| {
            item.insert(k.to_string(), AttributeValue::S(v.to_string()));
        };
        put(&mut item, "run_id", "01RUN");
        put(&mut item, "title", "Add a Heading component");
        put(&mut item, "repo", "acme/web");
        put(&mut item, "status", "needs_input");
        put(
            &mut item,
            "questions",
            r#"{"questions":[{"id":"q1","question":"Should h2 be the default?"}],"asked_at":""}"#,
        );
        let line = run_context_line(&item);
        assert!(line.contains("Run 01RUN"), "{line}");
        assert!(line.contains("status needs_input"), "{line}");
        assert!(line.contains("Should h2 be the default?"), "{line}");
    }

    #[test]
    fn starters_come_from_the_teams_own_data() {
        let bases = vec![
            ("kb1".to_string(), "HR handbook".to_string()),
            ("kb2".to_string(), "Runbooks".to_string()),
        ];
        let repos = vec!["acme/api".to_string(), "acme/web".to_string()];
        let runs = vec![
            run("", "acme/web"),
            run("Add rate limiting to login", "acme/web"),
            run("Old work", "gone/repo"),
        ];
        let s = starter_questions(&bases, &repos, &runs);
        assert_eq!(s.len(), STARTERS);
        // What waits on the person leads.
        assert_eq!(s[0].question, NEEDS_ME_STARTER);
        assert_eq!(s[1].question, "What should I know from HR handbook?");
        assert_eq!(s[1].sources.knowledge, vec!["kb1".to_string()]);
        assert!(!s[1].sources.code);
        assert_eq!(
            s[2].question,
            "What's the latest on “Add rate limiting to login”?"
        );
        assert_eq!(s[2].why, "From recent work in web");
        assert!(s[2].sources.code);
        assert_eq!(s[2].sources.repo.as_deref(), Some("acme/web"));
        // The repository with the latest run leads, not the first by name.
        assert_eq!(s[3].question, "How is web put together?");
        // A run in a repository that is no longer connected is never offered.
        assert!(s.iter().all(|q| !q.question.contains("Old work")));
        // Every starter turns on at least one source.
        assert!(s
            .iter()
            .all(|q| SOURCE_KINDS.iter().any(|k| q.sources.allows(k.key))));
    }

    #[test]
    fn starters_are_empty_without_data_and_fill_from_what_there_is() {
        assert!(starter_questions(&[], &[], &[]).is_empty());
        let only_bases: Vec<(String, String)> = (1..=5)
            .map(|i| (format!("kb{i}"), format!("Base {i}")))
            .collect();
        let s = starter_questions(&only_bases, &[], &[]);
        assert_eq!(s.len(), STARTERS);
        assert!(s.iter().all(|q| q.sources.knowledge.len() == 1));
        let long = "word ".repeat(40);
        let s = starter_questions(&[], &["a/b".into()], &[run(&long, "a/b")]);
        assert!(s[1].question.contains('…'));
        assert!(s[1].question.chars().count() < 110);
    }

    #[test]
    fn ratings_are_up_down_or_cleared() {
        assert!(valid_rating(Some("up")) && valid_rating(Some("down")) && valid_rating(None));
        assert!(!valid_rating(Some("meh")) && !valid_rating(Some("")));
        // Old messages without a rating still read, and an unrated one writes none.
        let m: Message =
            serde_json::from_str(r#"{"seq":1,"role":"assistant","content":"x","at":"t"}"#).unwrap();
        assert_eq!(m.feedback, None);
        assert!(!serde_json::to_string(&m).unwrap().contains("feedback"));
    }

    #[test]
    fn picks_gate_each_kind() {
        let none = Picks::default();
        assert!(SOURCE_KINDS.iter().all(|k| !none.allows(k.key)));
        let p = Picks {
            knowledge: vec!["kb".into()],
            memories: true,
            ..Default::default()
        };
        assert!(p.allows("knowledge") && p.allows("memories"));
        assert!(!p.allows("connections") && !p.allows("code") && !p.allows("data_sources"));
        assert!(!p.allows("made-up"));
        let old: Picks = serde_json::from_str("{}").unwrap();
        assert_eq!(old, Picks::default());
    }

    #[test]
    fn follow_ups_carry_the_question_before_them() {
        let h = vec![Message {
            role: "user".into(),
            content: "How long is parental leave for employees?".into(),
            ..Default::default()
        }];
        assert_eq!(
            retrieval_query("and contractors?", &h),
            "How long is parental leave for employees? and contractors?"
        );
        let long = "x".repeat(80);
        assert_eq!(retrieval_query(&long, &h), long);
        assert_eq!(retrieval_query("hi", &[]), "hi");
    }

    #[test]
    fn messages_alternate_and_end_with_the_question() {
        let m = |role: &str, c: &str| Message {
            role: role.into(),
            content: c.into(),
            ..Default::default()
        };
        let h = vec![
            m("assistant", "stray"),
            m("user", "q1"),
            m("assistant", "a1"),
            m("user", "q2 unanswered"),
        ];
        let out = build_messages(&h, "<source id=\"S1\">x</source>\n", "", "q3");
        let roles: Vec<&str> = out.iter().map(|x| x["role"].as_str().unwrap()).collect();
        assert_eq!(roles, ["user", "assistant", "user"]);
        let last = out.last().unwrap()["content"][0]["text"].as_str().unwrap();
        assert!(
            last.contains("<sources>") && last.contains("S1") && last.ends_with("Question: q3")
        );
        let empty = build_messages(&[], "", "", "q");
        assert!(empty[0]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("no knowledge passages matched"));
    }

    #[test]
    fn nothing_to_read_answers_plainly() {
        // The short-circuit path: no passages, no tools.
        let f = finalize("", &Registry::default());
        assert!(!f.grounded);
        assert_eq!(f.text, NO_SOURCE_ANSWER);
    }

    #[test]
    fn user_folders_are_plain() {
        assert_eq!(user_folder("USER#abc-1"), "USER_abc-1");
        assert!(kb::owns_key(
            "TEAM#x",
            &kb::attachment_key("TEAM#x", &user_folder("USER#a/b"), "id")
        ));
    }

    #[test]
    fn by_default_a_question_reads_everything_the_asker_can_see() {
        let kbs = vec!["kb1".to_string(), "kb2".to_string()];
        let repos = vec!["acme/api".to_string(), "acme/web".to_string()];
        let p = resolve_picks(None, &[], &kbs, &repos);
        assert!(p.auto && p.code && p.memories && p.connections && p.data_sources && p.skills);
        assert_eq!(p.knowledge, kbs);
        assert!(p.repos.is_empty(), "all repositories");
        // Without repositories, code isn't offered.
        assert!(!resolve_picks(None, &[], &kbs, &[]).code);
    }

    #[test]
    fn a_mention_narrows_the_question_to_what_was_mentioned() {
        let kbs = vec!["kb1".to_string()];
        let repos = vec!["acme/api".to_string(), "acme/web".to_string()];
        let m = |kind: &str, id: &str| Mention {
            kind: kind.into(),
            id: id.into(),
        };
        let p = resolve_picks(None, &[m("repo", "acme/web")], &kbs, &repos);
        assert!(!p.auto && p.code && p.memories && !p.connections);
        assert_eq!(p.repos, ["acme/web"]);
        assert!(p.knowledge.is_empty());
        let p = resolve_picks(None, &[m("knowledge", "kb1")], &kbs, &repos);
        assert_eq!(p.knowledge, ["kb1"]);
        assert!(!p.code);
        // A base the asker can't read, or a repository that isn't the team's,
        // narrows nothing: everything they can see is read instead.
        let p = resolve_picks(
            None,
            &[m("knowledge", "secret"), m("repo", "x/y")],
            &kbs,
            &repos,
        );
        assert!(p.auto);
        // An older client's picks are honored, minus what the asker can't read.
        let old = Picks {
            knowledge: vec!["kb1".into(), "secret".into()],
            ..Default::default()
        };
        let p = resolve_picks(Some(&old), &[], &kbs, &repos);
        assert_eq!(p.knowledge, ["kb1"]);
        assert!(!p.auto && !p.code);
    }

    #[test]
    fn the_system_prompt_lists_the_repositories_and_what_each_is_for() {
        let repos = vec![
            RepoInfo {
                role: Some("backend".into()),
                ..RepoInfo::new("acme/api", "main")
            },
            RepoInfo::new("acme/web", "trunk"),
        ];
        let p = system_prompt(&repos, true);
        assert!(p.contains("- acme/api (main), the backend repository"));
        assert!(p.contains("- acme/web (trunk)"));
        assert!(!p.contains("can't read these repositories"));
        assert!(system_prompt(&repos, false).contains("can't read these repositories"));
        assert!(mention_note(&repos, "How is api put together?").contains("acme/api"));
        assert_eq!(mention_note(&repos, "How do refunds work?"), "");
    }

    #[test]
    fn the_teams_work_is_its_own_source_and_read_by_default() {
        for t in super::super::chat_work::TOOLS {
            assert_eq!(kind_of_tool(t), super::super::chat_work::SOURCE_KEY);
        }
        let p = resolve_picks(None, &[], &[], &["acme/web".into()]);
        assert!(p.work && p.allows("work"));
        // Mentioning a repository narrows the code, never where work stands.
        let m = resolve_picks(
            None,
            &[Mention {
                kind: "repo".into(),
                id: "acme/web".into(),
            }],
            &[],
            &["acme/web".into()],
        );
        assert!(m.work && m.code);
        // An older client's picks without it leave it off.
        let old: Picks = serde_json::from_value(json!({"code": true})).unwrap();
        assert!(!old.work);
        // "What's the latest on <a run's title>" reads the work, not only code.
        let runs = vec![run("Add gift cards", "acme/web")];
        let q = starter_questions(&[], &["acme/web".into()], &runs);
        let latest = q
            .iter()
            .find(|s| s.question.starts_with("What's the latest"))
            .unwrap();
        assert!(latest.sources.work && latest.sources.code);
    }

    #[test]
    fn a_query_waits_for_its_schema_once() {
        let offered = vec![
            json!({"name": "live_describe"}),
            json!({"name": "live_lookup"}),
        ];
        let note = schema_first("live_lookup", &[], &offered).unwrap();
        assert!(note.contains("live_describe") && note.contains("Don't guess"));
        assert!(schema_first("live_lookup", &["live_describe".into()], &offered).is_none());
        // Once: the second try runs.
        assert!(schema_first("live_lookup", &["live_lookup".into()], &offered).is_none());
        // No schema tool offered: nothing to read first.
        assert!(schema_first("db_query", &[], &[json!({"name": "db_query"})]).is_none());
        assert!(schema_first("github__read_file", &[], &offered).is_none());
    }

    #[test]
    fn a_run_mention_says_why_it_stopped_from_the_runs_own_field() {
        let item = HashMap::from([
            ("run_id".to_string(), AttributeValue::S("r1".into())),
            ("status".to_string(), AttributeValue::S("failed".into())),
            (
                "error_message".to_string(),
                AttributeValue::S("The build broke".into()),
            ),
        ]);
        assert!(run_context_line(&item).contains("It stopped with: The build broke"));
    }

    #[test]
    fn tool_labels_read_plainly() {
        assert_eq!(
            tool_label("github__read_file", &json!({"path": "src/a.rs"})),
            "Read src/a.rs"
        );
        assert_eq!(
            tool_label("graph_definition", &json!({"name": "pay"})),
            "Found where \u{201c}pay\u{201d} is defined"
        );
        assert_eq!(
            tool_label("notion__search_pages", &json!({})),
            "notion: search pages"
        );
        assert!(tool_label("search_knowledge", &json!({"query": "leave"})).contains("leave"));
    }

    /// A knowledge search can name its base, and only a base the question
    /// may read.
    #[test]
    fn a_knowledge_search_can_name_one_base() {
        let bases = vec![
            ("kb-wiki".to_string(), "Northwind wiki".to_string()),
            ("kb-docs".to_string(), "Fernway docs".to_string()),
        ];
        let all: Vec<String> = bases.iter().map(|(id, _)| id.clone()).collect();
        assert_eq!(bases_named(&all, &bases, "").unwrap(), all);
        assert_eq!(
            bases_named(&all, &bases, "northwind WIKI").unwrap(),
            ["kb-wiki"]
        );
        let e = bases_named(&all, &bases, "Payroll").unwrap_err();
        assert!(e.contains("Northwind wiki, Fernway docs"), "{e}");
        let names: Vec<String> = bases.iter().map(|(_, n)| n.clone()).collect();
        let def = knowledge_def(&names);
        assert_eq!(
            def["input_schema"]["properties"]["source"]["enum"],
            json!(["Northwind wiki", "Fernway docs"])
        );
        assert_eq!(def["input_schema"]["required"], json!(["query"]));
        // One base: nothing to choose.
        assert!(knowledge_def(&names[..1])
            .to_string()
            .find("\"source\"")
            .is_none());
    }

    /// A passage from a failing source says so where the answer reads it,
    /// and on the citation; a passage from a current base doesn't say it
    /// is failing.
    #[test]
    fn a_passage_from_a_failing_source_carries_its_health() {
        use common::knowledge::health::{Health, Trouble};
        use common::knowledge::search::Hit;
        let failing = Health {
            kb_id: "kb-wiki".into(),
            name: "Northwind wiki".into(),
            synced: true,
            last_good: "2026-03-09T22:00:00Z".into(),
            failing: vec![Trouble {
                source: "Wiki".into(),
                since: "2026-03-09T22:30:00Z".into(),
                message: "The sign-in was refused.".into(),
                fix: "Reconnect to sign in again.".into(),
            }],
            ..Default::default()
        };
        let current = Health {
            kb_id: "kb-docs".into(),
            name: "Fernway docs".into(),
            synced: true,
            last_good: "2026-03-10T11:55:00Z".into(),
            ..Default::default()
        };
        let health = [failing, current];
        let line = |kb: &str| {
            health
                .iter()
                .find(|h| h.kb_id == kb)
                .map(|h| h.line())
                .unwrap_or_default()
        };
        let hit = |kb: &str, name: &str| Hit {
            kb_id: kb.into(),
            kb_name: name.into(),
            file_id: format!("f-{kb}"),
            file_name: format!("{name} page"),
            text: "Deploys go out on Tuesdays.".into(),
            ..Default::default()
        };
        let mut reg = Registry::default();
        let ids = reg.add_hits_with_health(
            &[
                hit("kb-wiki", "Northwind wiki"),
                hit("kb-docs", "Fernway docs"),
            ],
            &line,
        );
        let wiki = reg.get(&ids[0]).unwrap();
        assert!(wiki.health.starts_with("NOT CURRENT"), "{}", wiki.health);
        assert!(reg
            .render(&ids[..1])
            .contains("source_health=\"NOT CURRENT: last good sync 2026-03-09T22:00:00Z"));
        let docs = reg.get(&ids[1]).unwrap();
        assert!(docs.health.starts_with("current"), "{}", docs.health);
        assert!(!docs.health.contains("failing"));
        // The citation carries it too.
        let cited = serde_json::to_value(wiki).unwrap();
        assert!(cited["health"].as_str().unwrap().contains("failing since"));
        assert!(health[0].warning().unwrap().contains("once, plainly"));
        assert!(health[1].warning().is_none());
    }

    /// A base said to be behind is said so once in a chat: an earlier
    /// answer that names it beside a word for it keeps the warning out of
    /// the next one's notes.
    #[test]
    fn a_stale_base_is_said_once_per_chat() {
        let said = |text: &str| Message {
            role: "assistant".into(),
            content: text.into(),
            ..Default::default()
        };
        assert!(!already_said_stale(&[], "Northwind wiki"));
        assert!(!already_said_stale(
            &[said("Northwind wiki says sixteen weeks.")],
            "Northwind wiki"
        ));
        assert!(already_said_stale(
            &[said(
                "Note: the Northwind wiki is not current, last synced 11/30."
            )],
            "Northwind wiki"
        ));
        // A user's own words don't count, nor another base's warning.
        let user = Message {
            role: "user".into(),
            content: "northwind wiki is stale?".into(),
            ..Default::default()
        };
        assert!(!already_said_stale(&[user], "Northwind wiki"));
        assert!(!already_said_stale(
            &[said("Fernway docs is out of date.")],
            "Northwind wiki"
        ));
    }
}
