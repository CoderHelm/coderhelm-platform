use std::collections::HashMap;
use std::path::PathBuf;

use aws_sdk_dynamodb::types::AttributeValue;
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::{Extension, Json};
use memory_store::{Place, Store, Trouble};
use mentedb::MenteDb;
use mentedb_core::memory::MemoryType;
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use crate::models::Claims;
use crate::AppState;

fn local_dir(team_id: &str, repo_owner: &str, repo_name: &str) -> PathBuf {
    PathBuf::from(format!(
        "/tmp/mentedb-gw/{team_id}/{repo_owner}/{repo_name}"
    ))
}

#[derive(Serialize)]
struct MemoryItem {
    id: String,
    content: String,
    memory_type: String,
    tags: Vec<String>,
    confidence: f32,
    created_at: u64,
    accessed_at: u64,
    access_count: u32,
    /// What it is about (a tag from `memory_meta::TOPICS`) and its label.
    topic: String,
    topic_label: String,
    /// Reaches the agents on every ticket.
    pinned: bool,
    /// Where it came from: a run (and its ticket) or a person.
    origin: common::memory_meta::Origin,
    /// How many tickets it was handed to, and the last one.
    uses: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_used: Option<LastUse>,
    /// Set when a review found the code contradicts it: possibly out of
    /// date, for a person to edit or forget.
    #[serde(skip_serializing_if = "Option::is_none")]
    flagged: Option<Flagged>,
}

#[derive(Serialize, Clone, Default)]
struct LastUse {
    at: String,
    run_id: String,
    title: String,
    /// The agent it was handed to last (`memory_meta::AGENTS`).
    #[serde(skip_serializing_if = "String::is_empty")]
    agent: String,
}

#[derive(Serialize, Clone, Default, Debug, PartialEq)]
struct Flagged {
    at: String,
    note: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    link: String,
}

/// What the usage items say about one memory.
#[derive(Clone, Default)]
struct Usage {
    uses: u64,
    last: LastUse,
    flagged: Option<Flagged>,
}

fn item_from(
    id: String,
    node: &mentedb_core::memory::MemoryNode,
    usage: &HashMap<String, Usage>,
) -> MemoryItem {
    let meta = common::memory_meta::parse(&node.tags);
    let u = usage.get(&id).cloned();
    let uses = u.as_ref().map(|u| u.uses).unwrap_or(0);
    let flagged = u.as_ref().and_then(|u| u.flagged.clone());
    let last = u.filter(|u| u.uses > 0).map(|u| u.last);
    MemoryItem {
        content: node.content.clone(),
        memory_type: memory_type_str(&node.memory_type).to_string(),
        tags: node.tags.clone(),
        confidence: node.confidence,
        created_at: node.created_at,
        accessed_at: node.accessed_at,
        access_count: node.access_count,
        topic_label: common::memory_meta::topic_label(&meta.topic).to_string(),
        topic: meta.topic,
        pinned: meta.pinned,
        origin: meta.origin,
        uses,
        last_used: last,
        flagged,
        id,
    }
}

/// How often each memory of a repo was handed to an agent (written by the
/// worker on every recall).
async fn load_usage(
    state: &AppState,
    team_id: &str,
    owner: &str,
    name: &str,
) -> HashMap<String, Usage> {
    let prefix = common::memory_meta::usage_prefix(owner, name);
    let mut out = HashMap::new();
    let mut start: Option<HashMap<String, AttributeValue>> = None;
    loop {
        let r = state
            .dynamo
            .query()
            .table_name(&state.config.settings_table_name)
            .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
            .expression_attribute_values(":pk", AttributeValue::S(team_id.into()))
            .expression_attribute_values(":p", AttributeValue::S(prefix.clone()))
            .set_exclusive_start_key(start.take())
            .send()
            .await;
        let Ok(r) = r else { break };
        for i in r.items() {
            let s = |k: &str| {
                i.get(k)
                    .and_then(|v| v.as_s().ok())
                    .cloned()
                    .unwrap_or_default()
            };
            let id = s("sk").strip_prefix(&prefix).unwrap_or("").to_string();
            let uses = i
                .get("uses")
                .and_then(|v| v.as_n().ok())
                .and_then(|n| n.parse().ok())
                .unwrap_or(0);
            let flagged = Some(s("conflict_at"))
                .filter(|a| !a.is_empty())
                .map(|at| Flagged {
                    at,
                    note: s("conflict_note"),
                    link: s("conflict_link"),
                });
            out.insert(
                id,
                Usage {
                    uses,
                    last: LastUse {
                        at: s("last_used_at"),
                        run_id: s("last_run_id"),
                        title: s("last_title"),
                        agent: s("last_agent"),
                    },
                    flagged,
                },
            );
        }
        match r.last_evaluated_key() {
            Some(k) => start = Some(k.clone()),
            None => break,
        }
    }
    out
}

#[derive(Serialize)]
struct MemoryListResponse {
    memories: Vec<MemoryItem>,
    total: usize,
    page: usize,
    page_size: usize,
}

#[derive(Deserialize)]
pub struct ListQuery {
    repo: String, // "owner/name"
    #[serde(default = "default_page")]
    page: usize,
    #[serde(default = "default_page_size")]
    page_size: usize,
    #[serde(default)]
    search: Option<String>,
    #[serde(default)]
    memory_type: Option<String>,
    /// `run` or `person`.
    #[serde(default)]
    source: Option<String>,
    #[serde(default)]
    topic: Option<String>,
    #[serde(default)]
    pinned: Option<bool>,
    /// `newest` (default) or `most_used`.
    #[serde(default)]
    sort: Option<String>,
}

fn default_page() -> usize {
    1
}
fn default_page_size() -> usize {
    50
}

fn memory_type_str(t: &MemoryType) -> &'static str {
    match t {
        MemoryType::Episodic => "episodic",
        MemoryType::Semantic => "semantic",
        MemoryType::Procedural => "procedural",
        MemoryType::AntiPattern => "anti_pattern",
        MemoryType::Correction => "correction",
        MemoryType::Reasoning => "reasoning",
    }
}

fn parse_repo(repo: &str) -> Result<(&str, &str), (StatusCode, String)> {
    repo.split_once('/')
        .ok_or((StatusCode::BAD_REQUEST, "repo must be owner/name".into()))
}

/// The memories a run would be given for `text`, in its order: the same
/// floor and the same rule on age as the worker's `memory::select`. Each with
/// the engine's score, which only orders them.
fn recall_as_a_run(
    db: &MenteDb,
    embedding: &[f32],
    text: &str,
    k: usize,
) -> Vec<(mentedb_core::memory::MemoryNode, f32)> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as u64;
    let nodes: Vec<_> = db
        .recall_hybrid_at(embedding, Some(text), k, now, None, None, None)
        .unwrap_or_default()
        .into_iter()
        .filter(|(_, score)| *score >= RECALL_FLOOR)
        .filter_map(|(id, score)| Some((db.get_memory(id).ok()?, score)))
        .collect();
    let ages: Vec<(u64, &[f32])> = nodes
        .iter()
        .map(|(n, _)| (n.created_at, n.embedding.as_slice()))
        .collect();
    common::memory_meta::newer_first(embedding, &ages)
        .into_iter()
        .map(|i| nodes[i].clone())
        .collect()
}

fn place(
    s3: &aws_sdk_s3::Client,
    bucket: &str,
    team_id: &str,
    repo_owner: &str,
    repo_name: &str,
) -> Place {
    Place::new(s3, bucket, team_id, repo_owner, repo_name)
}

/// The repository's memories, for reading only (no lock needed).
async fn open_db(
    s3: &aws_sdk_s3::Client,
    bucket: &str,
    team_id: &str,
    repo_owner: &str,
    repo_name: &str,
) -> Result<(MenteDb, PathBuf), (StatusCode, String)> {
    let dir = local_dir(team_id, repo_owner, repo_name);
    let read = async {
        match place(s3, bucket, team_id, repo_owner, repo_name)
            .read(&dir)
            .await?
        {
            Some(db) => Ok(db),
            // No memories yet: an empty store.
            None => memory_store::open_files(&dir).map_err(|e| Trouble::Failed(e.to_string())),
        }
    };
    match read.await {
        Ok(db) => Ok((db, dir)),
        Err(e) => {
            cleanup(&dir);
            Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Couldn't read the repository's memories: {e}"),
            ))
        }
    }
}

fn cleanup(dir: &PathBuf) {
    if dir.exists() {
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// Said while a store waits for its next try (`common::memory_move`).
const NOT_MOVED: &str = "CoderHelm couldn't update this repo's memory yet, so it can be read but not changed. It tries again once a day.";

/// What a person is told when their change could not be made, by why.
fn not_changed(e: &Trouble) -> (StatusCode, String) {
    match e {
        Trouble::Behind => (
            StatusCode::CONFLICT,
            "This repo's memory is being updated. Try again in a minute.".into(),
        ),
        Trouble::Changed => (
            StatusCode::CONFLICT,
            "This repo's memory changed at the same moment. Try again.".into(),
        ),
        Trouble::Unreachable(e) | Trouble::Failed(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Couldn't change the repository's memory: {e}"),
        ),
    }
}

/// Asks the worker to bring the store up to date (`memory_store::Trouble`'s
/// `Behind`): that takes more time and memory than a request here has.
async fn ask_for_move(state: &AppState, team_id: &str, owner: &str, name: &str) {
    let msg = common::messages::WorkerMessage::MemoryMove(common::messages::MemoryMoveMessage {
        team_id: team_id.to_string(),
        repo_owner: owner.to_string(),
        repo_name: name.to_string(),
    });
    if let Err(e) =
        super::github_webhook::send_to_queue(state, &state.config.ticket_queue_url, &msg).await
    {
        warn!(team_id, status = ?e, "Could not ask for the memory move");
    }
}

/// GET /api/memories?repo=owner/name&page=1&page_size=50&search=...&memory_type=...
pub async fn list_memories(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<ListQuery>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let (owner, name) = parse_repo(&q.repo)?;
    let (db, dir) = open_db(
        &state.s3,
        &state.config.bucket_name,
        &claims.team_id,
        owner,
        name,
    )
    .await?;

    let ids = db.memory_ids();
    let usage = load_usage(&state, &claims.team_id, owner, name).await;

    // Collect all memories, apply filters
    let mut items: Vec<MemoryItem> = Vec::new();
    for id in ids {
        if let Ok(node) = db.get_memory(id) {
            // Type filter
            if let Some(ref type_filter) = q.memory_type {
                if memory_type_str(&node.memory_type) != type_filter.as_str() {
                    continue;
                }
            }
            // Text search filter
            if let Some(ref search) = q.search {
                let s = search.to_lowercase();
                let content_match = node.content.to_lowercase().contains(&s);
                let tag_match = node.tags.iter().any(|t| t.to_lowercase().contains(&s));
                if !content_match && !tag_match {
                    continue;
                }
            }
            let item = item_from(id.to_string(), &node, &usage);
            if q.source.as_deref().is_some_and(|s| s != item.origin.source)
                || q.topic.as_deref().is_some_and(|t| t != item.topic)
                || q.pinned.is_some_and(|p| p != item.pinned)
            {
                continue;
            }
            items.push(item);
        }
    }

    if q.sort.as_deref() == Some("most_used") {
        items.sort_by_key(|item| {
            (
                std::cmp::Reverse(item.uses),
                std::cmp::Reverse(item.created_at),
            )
        });
    } else {
        items.sort_by_key(|item| std::cmp::Reverse(item.created_at));
    }

    let filtered_total = items.len();
    let page = q.page.max(1);
    let page_size = q.page_size.clamp(1, 100);
    let start = (page - 1) * page_size;
    let paged: Vec<MemoryItem> = items.into_iter().skip(start).take(page_size).collect();

    let _ = db.close();
    cleanup(&dir);

    Ok(Json(MemoryListResponse {
        memories: paged,
        total: filtered_total,
        page,
        page_size,
    }))
}

/// DELETE /api/memories/:memory_id?repo=owner/name
#[derive(Deserialize)]
pub struct DeleteQuery {
    repo: String,
}

pub async fn delete_memory(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(memory_id): Path<String>,
    Query(q): Query<DeleteQuery>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    if claims.require_role(3).is_err() {
        return Err((StatusCode::FORBIDDEN, "Admin+ required".into()));
    }
    let (owner, name) = parse_repo(&q.repo)?;

    let id = memory_id
        .parse()
        .map_err(|_| (StatusCode::BAD_REQUEST, "Invalid memory ID".to_string()))?;
    let name_of = memory_id.clone();
    // Under the lock worker runs hold: a run saving at the same time would
    // bring the memory back.
    with_locked_memory(
        &state,
        &claims.team_id,
        owner,
        name,
        move |mut store| async move {
            // An older release's file first, while there is one: if the rest
            // fails, the deletion is found there and finished.
            store
                .change_old(&name_of, None)
                .await
                .map_err(|e| not_changed(&e))?;
            // A real error is told, never a false "deleted": the memory would
            // still reach the agents.
            store.db.forget(id).map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("Delete failed: {e}"),
                )
            })?;
            Ok((store, ()))
        },
    )
    .await?;
    info!(memory_id = %memory_id, "Deleted memory via dashboard");
    Ok(Json(serde_json::json!({"deleted": memory_id})))
}

/// GET /api/memories/stats?repo=owner/name
#[derive(Deserialize)]
pub struct StatsQuery {
    repo: String,
}

#[derive(Serialize)]
struct MemoryStats {
    total: usize,
    by_type: std::collections::HashMap<String, usize>,
}

pub async fn memory_stats(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<StatsQuery>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let (owner, name) = parse_repo(&q.repo)?;
    let (db, dir) = open_db(
        &state.s3,
        &state.config.bucket_name,
        &claims.team_id,
        owner,
        name,
    )
    .await?;

    let ids = db.memory_ids();
    let total = ids.len();
    let mut by_type = std::collections::HashMap::new();

    for id in ids {
        if let Ok(node) = db.get_memory(id) {
            *by_type
                .entry(memory_type_str(&node.memory_type).to_string())
                .or_insert(0) += 1;
        }
    }

    let _ = db.close();
    cleanup(&dir);

    Ok(Json(MemoryStats { total, by_type }))
}

// ── Teaching, editing and pinning ───────────────────────────────────────────

/// Longest memory a person can write: memories are short, single facts.
const MAX_MEMORY_CHARS: usize = 1_000;

/// The Titan embedding of `text`, metered for `team_id` as CoderHelm's own
/// cost (`common::embed`).
async fn embed(
    state: &AppState,
    team_id: &str,
    text: &str,
) -> Result<Vec<f32>, (StatusCode, String)> {
    let meter = common::usage::UsageMeter::dynamo(
        state.dynamo.clone(),
        &state.config.analytics_table_name,
        team_id,
    );
    common::embed::titan_embed(&state.bedrock, &meter, text)
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_GATEWAY,
                format!("Couldn't read the memory's meaning: {e}"),
            )
        })
}

fn type_for_topic(topic: &str) -> MemoryType {
    match common::memory_meta::topic_tag(topic) {
        "procedure" => MemoryType::Procedural,
        "anti-pattern" => MemoryType::AntiPattern,
        "correction" => MemoryType::Correction,
        _ => MemoryType::Semantic,
    }
}

fn clean_content(raw: &str) -> Result<String, (StatusCode, String)> {
    let c = raw.trim();
    if c.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            "Write what CoderHelm should remember.".into(),
        ));
    }
    if c.chars().count() > MAX_MEMORY_CHARS {
        return Err((
            StatusCode::BAD_REQUEST,
            format!(
                "Keep a memory under {MAX_MEMORY_CHARS} characters: one fact or rule per memory."
            ),
        ));
    }
    Ok(c.to_string())
}

/// Runs `f` on the repo's memory with the same lock worker runs hold, uploads
/// the result, and always releases the lock and cleans up.
async fn with_locked_memory<T, F, Fut>(
    state: &AppState,
    team_id: &str,
    owner: &str,
    name: &str,
    f: F,
) -> Result<T, (StatusCode, String)>
where
    F: FnOnce(Store) -> Fut,
    Fut: std::future::Future<Output = Result<(Store, T), (StatusCode, String)>>,
{
    let token = match common::memlock::acquire_lock(
        &state.dynamo,
        &state.config.table_name,
        team_id,
        owner,
        name,
    )
    .await
    {
        Ok(Some(t)) => t,
        Ok(None) => {
            return Err((
                StatusCode::CONFLICT,
                "A run is using this repo's memory right now. Try again in a few minutes.".into(),
            ))
        }
        Err(e) => {
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Memory lock error: {e}"),
            ))
        }
    };
    let mut behind = false;
    let result = async {
        let place = place(&state.s3, &state.config.bucket_name, team_id, owner, name);
        let store = match place.open(&local_dir(team_id, owner, name)).await {
            Ok(s) => s,
            Err(e) => {
                behind = matches!(e, Trouble::Behind);
                return Err(not_changed(&e));
            }
        };
        let (store, out) = f(store).await?;
        store.save().await.map_err(|e| not_changed(&e))?;
        Ok(out)
    }
    .await;
    common::memlock::release_lock(
        &state.dynamo,
        &state.config.table_name,
        team_id,
        owner,
        name,
        Some(&token),
    )
    .await;
    cleanup(&local_dir(team_id, owner, name));
    // Asked once the lock is free: the worker takes it.
    if behind {
        let repo = (team_id, owner, name);
        let table = &state.config.settings_table_name;
        let tries = common::memory_move::tries(&state.dynamo, table, repo).await;
        if tries.may_try(chrono::Utc::now().timestamp()) {
            ask_for_move(state, team_id, owner, name).await;
        }
        if tries.stuck() {
            return Err((StatusCode::CONFLICT, NOT_MOVED.into()));
        }
    }
    result
}

#[derive(Deserialize)]
pub struct CreateBody {
    repo: String,
    content: String,
    #[serde(default)]
    topic: String,
    #[serde(default)]
    pinned: bool,
}

/// POST /api/memories  { repo, content, topic?, pinned? } — a person teaches
/// CoderHelm something about this repo.
pub async fn create_memory(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<CreateBody>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    if claims.require_role(3).is_err() {
        return Err((
            StatusCode::FORBIDDEN,
            "Only admins can change what CoderHelm remembers.".into(),
        ));
    }
    let (owner, name) = parse_repo(&body.repo)?;
    let content = clean_content(&body.content)?;
    let embedding = embed(&state, &claims.team_id, &content).await?;
    let mut tags = common::memory_meta::person_tags(&body.topic, &claims.email, body.pinned);
    tags.push(format!("repo:{owner}/{name}"));
    let memory_type = type_for_topic(&body.topic);
    let node_content = content.clone();
    let id = with_locked_memory(
        &state,
        &claims.team_id,
        owner,
        name,
        move |store| async move {
            let mut node = mentedb_core::memory::MemoryNode::new(
                mentedb_core::types::AgentId::nil(),
                memory_type,
                node_content,
                embedding,
            );
            node.tags = tags;
            node.confidence = 1.0;
            let new_id = node.id;
            let outcome = store.db.store_with_outcome(node).map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("Save failed: {e}"),
                )
            })?;
            // A near-verbatim copy of an existing memory is not stored again;
            // hand back the memory that already says it, since `new_id` does not
            // exist.
            let id = match outcome {
                mentedb::StoreOutcome::Stored => new_id,
                mentedb::StoreOutcome::Duplicate { of } => of,
            };
            Ok((store, id.to_string()))
        },
    )
    .await?;
    info!(memory_id = %id, "Memory added via dashboard");
    Ok(Json(serde_json::json!({ "id": id })))
}

/// Writes a memory a local run proposed, once it is promoted on outcomes
/// or an admin keeps it (`routes::memory_proposals`): under the memory
/// lock, tagged as learned on its run, never pinned. A near-verbatim copy
/// of a memory that exists is that memory.
pub(crate) async fn store_proposed(
    state: &AppState,
    team_id: &str,
    p: &common::local_runs::proposals::Proposal,
) -> Result<String, (StatusCode, String)> {
    let (owner, name) = parse_repo(&p.repo)?;
    let content = clean_content(&p.text)?;
    let embedding = embed(state, team_id, &content).await?;
    let topic = match p.kind.as_str() {
        "build_needs" => "procedure",
        "flaky" => "anti-pattern",
        _ => "learned",
    };
    let mut tags = common::memory_meta::run_tags(topic, &p.run_id, &p.ticket, "");
    tags.push(format!("repo:{owner}/{name}"));
    tags.push("proposal:local".into());
    let memory_type = type_for_topic(topic);
    let node_content = content.clone();
    let id = with_locked_memory(state, team_id, owner, name, move |store| async move {
        let mut node = mentedb_core::memory::MemoryNode::new(
            mentedb_core::types::AgentId::nil(),
            memory_type,
            node_content,
            embedding,
        );
        node.tags = tags;
        node.confidence = 0.9;
        let new_id = node.id;
        let outcome = store.db.store_with_outcome(node).map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Save failed: {e}"),
            )
        })?;
        let id = match outcome {
            mentedb::StoreOutcome::Stored => new_id,
            mentedb::StoreOutcome::Duplicate { of } => of,
        };
        Ok((store, id.to_string()))
    })
    .await?;
    Ok(id)
}

#[derive(Deserialize)]
pub struct UpdateBody {
    repo: String,
    #[serde(default)]
    content: Option<String>,
    #[serde(default)]
    topic: Option<String>,
    #[serde(default)]
    pinned: Option<bool>,
}

/// PUT /api/memories/:id  { repo, content?, topic?, pinned? } — edit, re-file
/// or pin a memory. Where it came from is kept; who edited it is recorded.
pub async fn update_memory(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(memory_id): Path<String>,
    Json(body): Json<UpdateBody>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    if claims.require_role(3).is_err() {
        return Err((
            StatusCode::FORBIDDEN,
            "Only admins can change what CoderHelm remembers.".into(),
        ));
    }
    let (owner, name) = parse_repo(&body.repo)?;
    let id: mentedb_core::types::MemoryId = memory_id
        .parse()
        .map_err(|_| (StatusCode::BAD_REQUEST, "Invalid memory ID".to_string()))?;
    let content = body.content.as_deref().map(clean_content).transpose()?;
    // Embed before taking the lock, so a slow embedding never holds it.
    let embedding = match &content {
        Some(c) => Some(embed(&state, &claims.team_id, c).await?),
        None => None,
    };
    let editor = claims.email.clone();
    let topic = body.topic.clone();
    let pinned = body.pinned;
    let name_of = memory_id.clone();
    with_locked_memory(
        &state,
        &claims.team_id,
        owner,
        name,
        move |mut store| async move {
            let mut node = store.db.get_memory(id).map_err(|_| {
                (
                    StatusCode::NOT_FOUND,
                    "That memory no longer exists.".to_string(),
                )
            })?;
            if let (Some(c), Some(e)) = (content, embedding) {
                node.content = c;
                node.embedding = e;
            }
            if let Some(t) = topic.as_deref() {
                node.memory_type = type_for_topic(t);
            }
            node.tags = common::memory_meta::retag(&node.tags, topic.as_deref(), pinned, &editor);
            // An older release's file first, as for a delete.
            store
                .change_old(&name_of, Some(&node))
                .await
                .map_err(|e| not_changed(&e))?;
            // Forget, then store the same id again.
            store.db.forget(id).map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("Edit failed: {e}"),
                )
            })?;
            store.db.store(node).map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("Edit failed: {e}"),
                )
            })?;
            Ok((store, ()))
        },
    )
    .await?;
    info!(memory_id = %memory_id, "Memory edited via dashboard");
    Ok(Json(serde_json::json!({ "updated": memory_id })))
}

// ── What a ticket would recall ──────────────────────────────────────────────

#[derive(Deserialize)]
pub struct PreviewBody {
    repo: String,
    text: String,
}

/// POST /api/memories/preview  { repo, text } — the memories the planner and
/// coding agent would get for a ticket like this, the same way a run recalls
/// them: everything pinned, plus the five most relevant above the floor.
pub async fn preview_recall(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<PreviewBody>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let (owner, name) = parse_repo(&body.repo)?;
    let text = body.text.trim();
    if text.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            "Describe a ticket to see what CoderHelm would remember.".into(),
        ));
    }
    let text = common::truncate_str(text, 4_000).to_string();
    let embedding = embed(&state, &claims.team_id, &text).await?;
    let usage = load_usage(&state, &claims.team_id, owner, name).await;
    let (db, dir) = open_db(
        &state.s3,
        &state.config.bucket_name,
        &claims.team_id,
        owner,
        name,
    )
    .await?;
    let mut pinned = Vec::new();
    for id in db.memory_ids() {
        if let Ok(node) = db.get_memory(id) {
            if node.tags.iter().any(|t| t == common::memory_meta::PINNED) {
                pinned.push(item_from(id.to_string(), &node, &usage));
            }
        }
    }
    let mut recalled = Vec::new();
    for (node, score) in recall_as_a_run(&db, &embedding, &text, 5) {
        if node.tags.iter().any(|t| t == common::memory_meta::PINNED) {
            continue;
        }
        // How close it is to the text, 0 to 1: the number a run is told.
        let near = common::memory_meta::similarity(&node.embedding, &embedding).max(0.0);
        recalled.push(serde_json::json!({ "memory": item_from(node.id.to_string(), &node, &usage), "score": score, "similarity": near }));
    }
    let _ = db.close();
    cleanup(&dir);
    Ok(Json(
        serde_json::json!({ "pinned": pinned, "recalled": recalled }),
    ))
}

/// Matches the worker's MIN_RELEVANCE.
const RECALL_FLOOR: f32 = 0.02;

/// One memory the brain chat recalled: its text and when it was learned.
pub(crate) struct Recalled {
    pub content: String,
    pub created: String,
    pub id: String,
}

/// The team's memories of `repo` closest to `text` (at most `k`), for the
/// brain chat. Read-only: the snapshot is opened and closed, never written.
pub(crate) async fn recall_for_brain(
    state: &AppState,
    team_id: &str,
    repo: &str,
    text: &str,
    k: usize,
) -> Result<Vec<Recalled>, String> {
    let (owner, name) = parse_repo(repo).map_err(|(_, m)| m)?;
    let text = common::truncate_str(text.trim(), 4_000).to_string();
    let embedding = embed(state, team_id, &text).await.map_err(|(_, m)| m)?;
    let (db, dir) = open_db(&state.s3, &state.config.bucket_name, team_id, owner, name)
        .await
        .map_err(|(_, m)| m)?;
    let mut out = Vec::new();
    for (node, _) in recall_as_a_run(&db, &embedding, &text, k) {
        let created = chrono::DateTime::from_timestamp_micros(node.created_at as i64)
            .map(|t| t.format("%Y-%m-%d").to_string())
            .unwrap_or_default();
        out.push(Recalled {
            content: node.content.clone(),
            created,
            id: node.id.to_string(),
        });
    }
    let _ = db.close();
    cleanup(&dir);
    Ok(out)
}

// ── Agent profiles ──────────────────────────────────────────────────────────

/// One line in "what it knows".
#[derive(Serialize, Debug, Clone, PartialEq)]
struct Knows {
    label: String,
    detail: String,
}

/// Something an agent learned, with where it came from.
#[derive(Serialize, Debug, Clone, PartialEq)]
struct Lesson {
    text: String,
    source: String,
    at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    link: Option<String>,
}

#[derive(Serialize, Debug, Clone, PartialEq)]
struct RecentWork {
    title: String,
    at: String,
    outcome: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    link: Option<String>,
}

#[derive(Serialize, Debug, Clone, PartialEq)]
struct Profile {
    id: &'static str,
    name: &'static str,
    role: &'static str,
    uses_repo_memory: bool,
    /// Memories it was handed in the last [`DAYS`] days, and how many
    /// times it read them (`memory_meta::agent_use_sk`).
    memory_uses: u64,
    memory_reads: u64,
    knows: Vec<Knows>,
    learned: Vec<Lesson>,
    activity_label: String,
    activity_count: usize,
    recent: Vec<RecentWork>,
}

fn s_of(i: &HashMap<String, AttributeValue>, k: &str) -> String {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

fn within_days(at: &str, days: i64) -> bool {
    chrono::DateTime::parse_from_rfc3339(at)
        .map(|t| {
            chrono::Utc::now()
                .signed_duration_since(t.with_timezone(&chrono::Utc))
                .num_days()
                < days
        })
        .unwrap_or(false)
}

/// The facts the profiles are built from, gathered once.
#[derive(Default)]
struct Facts {
    repo: String,
    memories: usize,
    pinned: usize,
    from_people: usize,
    recent_learned: Vec<Lesson>,
    most_used: Vec<Lesson>,
    repo_rules: String,
    team_rules: String,
    sources: Vec<String>,
    reviews: Vec<HashMap<String, AttributeValue>>,
    runs: Vec<HashMap<String, AttributeValue>>,
    /// What each agent read in the last [`DAYS`] days.
    agent_uses: HashMap<String, common::memory_meta::AgentUse>,
    /// Memories the feedback agent learned from what people asked for.
    feedback_learned: Vec<Lesson>,
}

const DAYS: i64 = 30;

fn rules_line(label: &str, text: &str) -> Option<Knows> {
    let t = text.trim();
    (!t.is_empty()).then(|| Knows {
        label: label.into(),
        detail: common::truncate_str(&t.split_whitespace().collect::<Vec<_>>().join(" "), 400)
            .to_string(),
    })
}

/// What the repo's memories are to one agent: how many there are and when
/// it reads them (`when`, e.g. "on each ticket").
fn memory_line(f: &Facts, when: &str) -> Knows {
    Knows {
        label: "Memories about this repo".into(),
        detail: if f.memories == 0 {
            "None yet. They are learned as tickets and pull requests are finished, or a person adds them.".into()
        } else {
            format!(
                "{} in all: {} pinned (always used), {} added by people. The pinned ones and the most relevant come along {when}.",
                f.memories, f.pinned, f.from_people
            )
        },
    }
}

fn agent_use(f: &Facts, id: &str) -> common::memory_meta::AgentUse {
    f.agent_uses.get(id).copied().unwrap_or_default()
}

fn sources_line(f: &Facts) -> Knows {
    Knows {
        label: "Systems it can look things up in".into(),
        detail: if f.sources.is_empty() {
            "None connected for this repo.".into()
        } else {
            f.sources.join(", ")
        },
    }
}

fn pr_link(repo: &str, pr: &str) -> Option<String> {
    (!pr.is_empty() && pr != "0").then(|| format!("https://github.com/{repo}/pull/{pr}"))
}

/// Pure: the four profiles from the gathered facts.
fn build_profiles(f: &Facts) -> Vec<Profile> {
    // Reviewer: rules people wrote and lessons from ratings.
    let mut lessons = Vec::new();
    let mut reviews_recent = 0;
    let mut approve = 0;
    let mut changes = 0;
    let mut recent_reviews = Vec::new();
    for r in &f.reviews {
        let at = s_of(r, "created_at");
        let pr = r
            .get("pr_number")
            .and_then(|v| v.as_n().ok().or(v.as_s().ok()))
            .cloned()
            .unwrap_or_default();
        let verdict = s_of(r, "verdict");
        if within_days(&at, DAYS) && verdict != "QUESTION" {
            reviews_recent += 1;
            match verdict.as_str() {
                "APPROVE" => approve += 1,
                "REQUEST_CHANGES" => changes += 1,
                _ => {}
            }
        }
        if recent_reviews.len() < 5 && verdict != "QUESTION" {
            recent_reviews.push(RecentWork {
                title: format!("PR #{pr}"),
                at: at.clone(),
                outcome: if verdict == "APPROVE" {
                    "Approved".into()
                } else {
                    "Asked for changes".into()
                },
                link: pr_link(&f.repo, &pr),
            });
        }
        for c in r
            .get("rating_comments")
            .and_then(|v| v.as_l().ok())
            .cloned()
            .unwrap_or_default()
        {
            let Ok(raw) = c.as_s() else { continue };
            let Ok(v) = serde_json::from_str::<serde_json::Value>(raw) else {
                continue;
            };
            let text = v["text"].as_str().unwrap_or("").trim();
            if text.is_empty() || lessons.len() >= 8 {
                continue;
            }
            lessons.push(Lesson {
                text: common::truncate_str(text, 600).to_string(),
                source: format!("A rating on PR #{pr}"),
                at: v["at"].as_str().unwrap_or(&at).to_string(),
                link: pr_link(&f.repo, &pr),
            });
        }
    }
    let mut reviewer_knows: Vec<Knows> = [
        rules_line("Review rules for this repo", &f.repo_rules),
        rules_line("Review rules for every repo", &f.team_rules),
    ]
    .into_iter()
    .flatten()
    .collect();
    reviewer_knows.push(Knows {
        label: "Lessons from ratings".into(),
        detail: if lessons.is_empty() {
            "None yet. A 👎 or a note on a review becomes a lesson for the next ones.".into()
        } else {
            format!(
                "{} note{} people left on its reviews; it reads them before every review.",
                lessons.len(),
                if lessons.len() == 1 { "" } else { "s" }
            )
        },
    });
    reviewer_knows.push(memory_line(f, "on each review"));
    reviewer_knows.push(Knows {
        label: "How it treats a memory".into(),
        detail: "It uses them to choose where to look and to leave settled points alone. A memory never blocks a pull request on its own: a blocking comment points at the code. A memory the code contradicts is flagged here instead of followed.".into(),
    });
    reviewer_knows.push(Knows {
        label: "The repo's own instructions".into(),
        detail: "AGENTS.md, CLAUDE.md and similar files, read at the PR's commit on every review."
            .into(),
    });
    reviewer_knows.push(sources_line(f));

    // Planner and coding agent: the repo's memory.
    let mut planned = 0;
    let mut merged = 0;
    let mut fixes = 0;
    let mut recent_runs = Vec::new();
    let mut recent_fixes = Vec::new();
    for r in &f.runs {
        let at = s_of(r, "created_at");
        let status = s_of(r, "status");
        let title = s_of(r, "title");
        let pushes: u64 = r
            .get("auto_fix_pushes")
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse().ok())
            .unwrap_or(0);
        let link = Some(s_of(r, "pr_url")).filter(|u| !u.is_empty());
        if within_days(&at, DAYS) {
            planned += 1;
            if status == "merged" {
                merged += 1;
            }
            if pushes > 0 {
                fixes += 1;
            }
        }
        if recent_runs.len() < 5 {
            recent_runs.push(RecentWork {
                title: title.clone(),
                at: at.clone(),
                outcome: status.clone(),
                link: link.clone(),
            });
        }
        if pushes > 0 && recent_fixes.len() < 5 {
            recent_fixes.push(RecentWork {
                title,
                at,
                outcome: format!("{pushes} fix{} pushed", if pushes == 1 { "" } else { "es" }),
                link,
            });
        }
    }
    let coder_learned = if f.recent_learned.is_empty() {
        f.most_used.clone()
    } else {
        f.recent_learned.clone()
    };

    vec![
        Profile {
            id: "reviewer",
            name: "Reviewer",
            role: "Reviews pull requests, comments on the exact lines, and approves when nothing is left to change.",
            uses_repo_memory: true,
            memory_uses: agent_use(f, "reviewer").memories,
            memory_reads: agent_use(f, "reviewer").reads,
            knows: reviewer_knows,
            learned: lessons,
            activity_label: format!("reviews in the last {DAYS} days ({approve} approved, {changes} asked for changes)"),
            activity_count: reviews_recent,
            recent: recent_reviews,
        },
        Profile {
            id: "planner",
            name: "Planner",
            role: "Reads a ticket, works out the root cause and writes the plan the coding agent follows.",
            uses_repo_memory: true,
            memory_uses: agent_use(f, "planner").memories,
            memory_reads: agent_use(f, "planner").reads,
            knows: vec![memory_line(f, "on each ticket"), sources_line(f)],
            learned: f.most_used.clone(),
            activity_label: format!("tickets planned in the last {DAYS} days"),
            activity_count: planned,
            recent: recent_runs.clone(),
        },
        Profile {
            id: "coder",
            name: "Coding agent",
            role: "Writes the change, runs the checks and opens the pull request. After each ticket it saves what it learned.",
            uses_repo_memory: true,
            memory_uses: agent_use(f, "coder").memories,
            memory_reads: agent_use(f, "coder").reads,
            knows: vec![memory_line(f, "on each ticket"), sources_line(f)],
            learned: coder_learned,
            activity_label: format!("pull requests merged in the last {DAYS} days"),
            activity_count: merged,
            recent: recent_runs,
        },
        Profile {
            id: "feedback",
            name: "Feedback agent",
            role: "Answers review comments on CoderHelm's pull requests and fixes the CI it broke.",
            uses_repo_memory: true,
            memory_uses: agent_use(f, "feedback").memories,
            memory_reads: agent_use(f, "feedback").reads,
            knows: vec![
                Knows {
                    label: "The pull request's conversation".into(),
                    detail: "Every comment and review thread on the PR, and the CI results.".into(),
                },
                memory_line(f, "on each round of fixes"),
                sources_line(f),
            ],
            learned: f.feedback_learned.clone(),
            activity_label: format!("pull requests it pushed fixes to in the last {DAYS} days"),
            activity_count: fixes,
            recent: recent_fixes,
        },
        Profile {
            id: "stop_judge",
            name: "Stop judge",
            role: "Decides whether a run goes on, asks a person, or stops, before anything costly happens.",
            uses_repo_memory: true,
            memory_uses: agent_use(f, "stop_judge").memories,
            memory_reads: agent_use(f, "stop_judge").reads,
            knows: vec![
                Knows {
                    label: "The run's evidence".into(),
                    detail: "The ticket, the plan, the diff, CI results and the open threads.".into(),
                },
                memory_line(f, "with each decision, as context it weighs against the evidence"),
                Knows {
                    label: "Decisions people overturned".into(),
                    detail: "Its recent holds and questions that people's actions showed weren't needed.".into(),
                },
            ],
            learned: Vec::new(),
            activity_label: format!("decisions that read this repo's memories in the last {DAYS} days"),
            activity_count: agent_use(f, "stop_judge").reads as usize,
            recent: Vec::new(),
        },
    ]
}

async fn query_prefix(
    state: &AppState,
    table: &str,
    pk: &str,
    prefix: &str,
    limit: i32,
) -> Vec<HashMap<String, AttributeValue>> {
    state
        .dynamo
        .query()
        .table_name(table)
        .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
        .expression_attribute_values(":pk", AttributeValue::S(pk.into()))
        .expression_attribute_values(":p", AttributeValue::S(prefix.into()))
        .scan_index_forward(false)
        .limit(limit)
        .send()
        .await
        .map(|r| r.items().to_vec())
        .unwrap_or_default()
}

async fn instructions(state: &AppState, team_id: &str, sk: &str) -> String {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S(team_id.into()))
        .key("sk", AttributeValue::S(sk.into()))
        .send()
        .await
        .ok()
        .and_then(|o| o.item().map(|i| s_of(i, "instructions")))
        .unwrap_or_default()
}

/// What each agent read of a repo's memories in the last [`DAYS`] days.
async fn load_agent_uses(
    state: &AppState,
    team_id: &str,
    owner: &str,
    name: &str,
) -> HashMap<String, common::memory_meta::AgentUse> {
    let prefix = common::memory_meta::agent_use_prefix(owner, name);
    let mut items: Vec<(String, u64, u64)> = Vec::new();
    let mut start: Option<HashMap<String, AttributeValue>> = None;
    let n = |i: &HashMap<String, AttributeValue>, k: &str| -> u64 {
        i.get(k)
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse().ok())
            .unwrap_or(0)
    };
    loop {
        let Ok(r) = state
            .dynamo
            .query()
            .table_name(&state.config.settings_table_name)
            .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
            .expression_attribute_values(":pk", AttributeValue::S(team_id.into()))
            .expression_attribute_values(":p", AttributeValue::S(prefix.clone()))
            .set_exclusive_start_key(start.take())
            .send()
            .await
        else {
            break;
        };
        for i in r.items() {
            items.push((s_of(i, "sk"), n(i, "reads"), n(i, "memories")));
        }
        match r.last_evaluated_key() {
            Some(k) => start = Some(k.clone()),
            None => break,
        }
    }
    let since = (chrono::Utc::now() - chrono::Duration::days(DAYS - 1))
        .format("%Y-%m-%d")
        .to_string();
    common::memory_meta::agent_uses_since(&prefix, &items, &since)
}

/// GET /api/memories/agents?repo=owner/name — what each agent knows about
/// this repo, what it learned and from where, and what it did lately.
pub async fn agent_profiles(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<StatsQuery>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let (owner, name) = parse_repo(&q.repo)?;
    let repo = format!("{owner}/{name}");
    let team = claims.team_id.as_str();
    let settings = state.config.settings_table_name.clone();
    let usage = load_usage(&state, team, owner, name).await;

    let mut f = Facts {
        repo: repo.clone(),
        ..Default::default()
    };
    let (db, dir) = open_db(&state.s3, &state.config.bucket_name, team, owner, name).await?;
    let mut items = Vec::new();
    for id in db.memory_ids() {
        if let Ok(node) = db.get_memory(id) {
            items.push(item_from(id.to_string(), &node, &usage));
        }
    }
    let _ = db.close();
    cleanup(&dir);
    f.memories = items.len();
    f.pinned = items.iter().filter(|i| i.pinned).count();
    f.from_people = items.iter().filter(|i| i.origin.source == "person").count();
    let lesson = |i: &MemoryItem| Lesson {
        text: i.content.clone(),
        source: if i.origin.title.is_empty() {
            if i.origin.source == "person" {
                format!("Added by {}", i.origin.added_by)
            } else {
                "Learned on a ticket".into()
            }
        } else {
            format!("Learned on \"{}\"", i.origin.title)
        },
        at: chrono::DateTime::from_timestamp_micros(i.created_at as i64)
            .map(|d| d.to_rfc3339())
            .unwrap_or_default(),
        link: None,
    };
    let mut by_new: Vec<&MemoryItem> = items.iter().filter(|i| i.origin.source == "run").collect();
    by_new.sort_by_key(|i| std::cmp::Reverse(i.created_at));
    f.recent_learned = by_new.iter().take(5).map(|i| lesson(i)).collect();
    let mut by_use: Vec<&MemoryItem> = items.iter().filter(|i| i.uses > 0).collect();
    by_use.sort_by_key(|i| std::cmp::Reverse(i.uses));
    let mut by_feedback: Vec<&MemoryItem> = items
        .iter()
        .filter(|i| i.origin.learned_by == "feedback")
        .collect();
    by_feedback.sort_by_key(|i| std::cmp::Reverse(i.created_at));
    f.feedback_learned = by_feedback
        .iter()
        .take(5)
        .map(|i| {
            let mut l = lesson(i);
            l.source = if i.origin.title.is_empty() {
                "Learned from a change a person asked for".into()
            } else {
                format!("Learned from a change asked for on \"{}\"", i.origin.title)
            };
            l
        })
        .collect();
    f.agent_uses = load_agent_uses(&state, team, owner, name).await;
    f.most_used = by_use
        .iter()
        .take(5)
        .map(|i| {
            let mut l = lesson(i);
            l.source = format!(
                "{} · used on {} ticket{}",
                l.source,
                i.uses,
                if i.uses == 1 { "" } else { "s" }
            );
            l
        })
        .collect();

    f.repo_rules = instructions(&state, team, &format!("REVIEW_CONFIG#REPO#{repo}")).await;
    f.team_rules = instructions(&state, team, "REVIEW_CONFIG#GLOBAL").await;
    f.reviews = query_prefix(&state, &settings, team, &format!("REVIEW#{repo}#"), 200).await;
    f.runs = state
        .dynamo
        .query()
        .table_name(&state.config.runs_table_name)
        .index_name("repo-index")
        .key_condition_expression("team_repo = :tr")
        .expression_attribute_values(":tr", AttributeValue::S(format!("{team}#{repo}")))
        .scan_index_forward(false)
        .limit(200)
        .send()
        .await
        .map(|r| r.items().to_vec())
        .unwrap_or_default();
    f.sources = common::live::store::list_sources(&state.dynamo, &settings, team)
        .await
        .unwrap_or_default()
        .into_iter()
        .filter(|s| s.usable_for(&repo))
        .map(|s| s.name)
        .collect();

    Ok(Json(
        serde_json::json!({ "repo": repo, "profiles": build_profiles(&f) }),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(v: &str) -> AttributeValue {
        AttributeValue::S(v.into())
    }

    fn facts() -> Facts {
        let now = chrono::Utc::now().to_rfc3339();
        let rating = serde_json::json!({"at": now, "rating": "down", "text": "Ask for a flow test, not one per function."}).to_string();
        Facts {
            repo: "acme/web".into(),
            memories: 3,
            pinned: 1,
            from_people: 1,
            repo_rules: "  Prefer small PRs.\n  Flag missing migrations. ".into(),
            sources: vec!["Production database".into()],
            reviews: vec![
                HashMap::from([
                    ("created_at".into(), s(&now)),
                    ("verdict".into(), s("APPROVE")),
                    ("pr_number".into(), AttributeValue::N("12".into())),
                    (
                        "rating_comments".into(),
                        AttributeValue::L(vec![s(&rating)]),
                    ),
                ]),
                HashMap::from([
                    ("created_at".into(), s(&now)),
                    ("verdict".into(), s("REQUEST_CHANGES")),
                    ("pr_number".into(), AttributeValue::N("13".into())),
                ]),
            ],
            runs: vec![HashMap::from([
                ("created_at".into(), s(&now)),
                ("status".into(), s("merged")),
                ("title".into(), s("Fix login")),
                ("auto_fix_pushes".into(), AttributeValue::N("2".into())),
                ("pr_url".into(), s("https://github.com/acme/web/pull/14")),
            ])],
            ..Default::default()
        }
    }

    #[test]
    fn every_agent_uses_the_repos_memories_and_says_how_many() {
        let mut f = facts();
        f.agent_uses = HashMap::from([
            (
                "reviewer".to_string(),
                common::memory_meta::AgentUse {
                    reads: 12,
                    memories: 40,
                },
            ),
            (
                "stop_judge".to_string(),
                common::memory_meta::AgentUse {
                    reads: 3,
                    memories: 6,
                },
            ),
        ]);
        let p = build_profiles(&f);
        let ids: Vec<&str> = p.iter().map(|x| x.id).collect();
        // Every agent the worker records memory reads for is listed.
        assert_eq!(
            ids,
            common::memory_meta::AGENTS
                .iter()
                .map(|(id, _)| *id)
                .collect::<Vec<_>>()
        );
        for (x, (_, name)) in p.iter().zip(common::memory_meta::AGENTS) {
            assert_eq!(x.name, *name);
            assert!(x.uses_repo_memory, "{} uses them", x.id);
            assert!(
                x.knows
                    .iter()
                    .any(|k| k.label == "Memories about this repo"),
                "{} says what it knows of them",
                x.id
            );
        }
        assert_eq!((p[0].memory_uses, p[0].memory_reads), (40, 12));
        assert_eq!((p[4].memory_uses, p[4].memory_reads), (6, 3));
        assert_eq!(p[4].activity_count, 3);
        assert_eq!((p[3].memory_uses, p[3].memory_reads), (0, 0));
        // The reviewer says a memory never blocks on its own.
        assert!(p[0]
            .knows
            .iter()
            .any(|k| k.detail.contains("never blocks a pull request on its own")));
        let reviewer = &p[0];
        assert_eq!(reviewer.activity_count, 2);
        assert!(reviewer
            .activity_label
            .contains("1 approved, 1 asked for changes"));
        assert_eq!(
            reviewer.knows[0],
            Knows {
                label: "Review rules for this repo".into(),
                detail: "Prefer small PRs. Flag missing migrations.".into()
            }
        );
        assert_eq!(reviewer.learned.len(), 1);
        assert_eq!(
            reviewer.learned[0].link.as_deref(),
            Some("https://github.com/acme/web/pull/12")
        );
        let coder = &p[2];
        assert_eq!(coder.activity_count, 1);
        assert!(coder.knows[0].detail.contains("1 pinned"));
        let feedback = &p[3];
        assert_eq!(feedback.activity_count, 1);
        assert!(feedback.learned.is_empty());
        assert_eq!(feedback.recent[0].outcome, "2 fixes pushed");
        assert_eq!(p[1].knows[1].detail, "Production database");
    }

    #[test]
    fn empty_facts_give_honest_empty_profiles() {
        let p = build_profiles(&Facts {
            repo: "acme/web".into(),
            ..Default::default()
        });
        assert!(p[1].knows[0].detail.starts_with("None yet."));
        assert_eq!(p[1].knows[1].detail, "None connected for this repo.");
        assert!(p[0].learned.is_empty());
        assert!(p.iter().all(|x| x.activity_count == 0));
    }

    #[test]
    fn written_memories_are_checked() {
        assert!(clean_content("   ").is_err());
        assert!(clean_content(&"a".repeat(MAX_MEMORY_CHARS + 1)).is_err());
        assert_eq!(
            clean_content("  Use pnpm, not npm. ").unwrap(),
            "Use pnpm, not npm."
        );
        assert!(matches!(
            type_for_topic("anti-pattern"),
            MemoryType::AntiPattern
        ));
        assert!(matches!(type_for_topic("whatever"), MemoryType::Semantic));
    }

    #[test]
    fn an_edit_keeps_the_same_memory_id() {
        // The edit path relies on forget-then-store with the same id.
        let dir = std::env::temp_dir().join(format!("mentedb-edit-{}", ulid::Ulid::new()));
        let db = MenteDb::open(&dir).unwrap();
        let mut node = mentedb_core::memory::MemoryNode::new(
            mentedb_core::types::AgentId::nil(),
            MemoryType::Semantic,
            "Use npm.".into(),
            vec![0.1; 1024],
        );
        node.tags = common::memory_meta::person_tags("procedure", "a@example.com", false);
        let id = node.id;
        db.store(node).unwrap();
        let mut edited = db.get_memory(id).unwrap();
        edited.content = "Use pnpm, not npm.".into();
        edited.tags = common::memory_meta::retag(&edited.tags, None, Some(true), "b@example.com");
        db.forget(id).unwrap();
        db.store(edited).unwrap();
        let back = db.get_memory(id).unwrap();
        assert_eq!(back.content, "Use pnpm, not npm.");
        assert!(common::memory_meta::parse(&back.tags).pinned);
        assert_eq!(db.memory_ids().len(), 1);
        let _ = db.close();
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Changing the memory of a repository an older release still knows, with
/// real stores of both engines and the AWS stand-in. All of it is invented.
#[cfg(test)]
mod move_tests {
    use super::*;
    use crate::fake_aws::{self, Fake};

    fn claims() -> Claims {
        Claims {
            sub: "u1".into(),
            team_id: "t1".into(),
            email: "dana@example.com".into(),
            role: "owner".into(),
            github_login: None,
            aud: "coderhelm-dashboard".into(),
            exp: 0,
            iat: 0,
            support_view: None,
            custom: None,
            api_key: None,
            held: false,
            via_okta: false,
            okta_sub: None,
            entra: None,
        }
    }

    struct Repo {
        fake: Fake,
        state: Arc<AppState>,
        repo: String,
    }

    impl Repo {
        async fn new() -> Self {
            let fake = fake_aws::start().await;
            Repo {
                state: crate::fake_aws_state::state(&fake.url),
                fake,
                // Its own: the handlers work in /tmp by its name.
                repo: format!("r{}", uuid::Uuid::new_v4().simple()),
            }
        }

        fn place(&self) -> Place {
            place(&self.state.s3, "bucket", "t1", "acme", &self.repo)
        }

        fn scratch(&self) -> PathBuf {
            std::env::temp_dir().join(format!("coderhelm-gw-{}", uuid::Uuid::new_v4()))
        }

        /// Learnings an older release stored: its engine, its file.
        fn older_release(&self, texts: &[&str]) -> Vec<String> {
            let dir = self.scratch();
            let config = mentedb_v1::CognitiveConfig {
                calibration_enabled: false,
                ..Default::default()
            };
            let db = mentedb_v1::MenteDb::open_with_config(&dir, config).unwrap();
            let mut ids = Vec::new();
            for (i, t) in texts.iter().enumerate() {
                let n = mentedb_core_v1::MemoryNode::new(
                    mentedb_core_v1::types::AgentId::nil(),
                    mentedb_core_v1::memory::MemoryType::Semantic,
                    t.to_string(),
                    vector(i),
                );
                ids.push(n.id.to_string());
                db.store(n).unwrap();
            }
            db.flush().unwrap();
            db.close().unwrap();
            let gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
            let mut tar = tar::Builder::new(gz);
            tar.append_dir_all(".", &dir).unwrap();
            let body = tar.into_inner().unwrap().finish().unwrap();
            let key = self.place().old_key();
            self.fake.store.put_object("bucket", &key, body);
            let _ = std::fs::remove_dir_all(dir);
            ids
        }

        async fn worker_moves_it(&self) -> memory_store::Settled {
            let dir = self.scratch();
            let now = std::time::Instant::now();
            let done = self.place().settle(&dir, now).await.unwrap();
            let _ = std::fs::remove_dir_all(dir);
            done
        }

        async fn delete(&self, id: &str) -> Result<(), (StatusCode, String)> {
            let q = DeleteQuery {
                repo: format!("acme/{}", self.repo),
            };
            let (state, path) = (State(self.state.clone()), Path(id.to_string()));
            delete_memory(state, Extension(claims()), path, Query(q))
                .await
                .map(|_| ())
        }

        async fn pin(&self, id: &str) -> Result<(), (StatusCode, String)> {
            let body = UpdateBody {
                repo: format!("acme/{}", self.repo),
                content: None,
                topic: None,
                pinned: Some(true),
            };
            let (state, path) = (State(self.state.clone()), Path(id.to_string()));
            update_memory(state, Extension(claims()), path, Json(body))
                .await
                .map(|_| ())
        }

        /// What the Memory page lists: id and whether it is pinned.
        async fn listed(&self) -> HashMap<String, bool> {
            let (db, dir) = open_db(&self.state.s3, "bucket", "t1", "acme", &self.repo)
                .await
                .unwrap();
            let all = db.memory_ids().into_iter().map(|id| {
                let n = db.get_memory(id).unwrap();
                (id.to_string(), common::memory_meta::parse(&n.tags).pinned)
            });
            let all = all.collect();
            let _ = db.close();
            cleanup(&dir);
            all
        }
    }

    fn vector(i: usize) -> Vec<f32> {
        let mut v = vec![0.0; 64];
        v[i] = 1.0;
        v
    }

    #[tokio::test]
    async fn a_change_before_the_move_asks_for_it_and_one_after_reaches_both_files() {
        let r = Repo::new().await;
        let ids = r.older_release(&["Goes.", "Pinned.", "Stays."]);
        assert_eq!(r.listed().await.len(), 3, "readable before the move");

        let (code, text) = r.delete(&ids[0]).await.unwrap_err();
        assert_eq!(code, StatusCode::CONFLICT);
        assert!(text.contains("Try again in a minute"), "{text}");
        let sent: serde_json::Value = serde_json::from_str(&r.fake.store.sent()[0]).unwrap();
        assert_eq!(sent["type"], "memory_move");
        assert_eq!(sent["repo_name"], r.repo.as_str());
        assert_eq!(r.listed().await.len(), 3);

        r.worker_moves_it().await;
        r.delete(&ids[0]).await.unwrap();
        r.pin(&ids[1]).await.unwrap();
        let want = HashMap::from([(ids[1].clone(), true), (ids[2].clone(), false)]);
        assert_eq!(r.listed().await, want);
        // The older release's file has the same, so nothing is taken over.
        assert_eq!(r.worker_moves_it().await.what, "nothing");
    }

    /// One person on two teams, each with a repository of the same name: a
    /// team's memories are read, changed and deleted from that team alone,
    /// even by someone who knows their ids.
    #[tokio::test]
    async fn a_team_never_reaches_another_teams_memories() {
        let r = Repo::new().await;
        let ids = r.older_release(&["Dana's team ships on Fridays.", "Stays."]);
        r.worker_moves_it().await;
        let before = r.listed().await;
        assert_eq!(before.len(), 2);
        let kept = || {
            r.fake
                .store
                .object("bucket", &r.place().key())
                .unwrap()
                .body
        };
        let file = kept();

        let repo = format!("acme/{}", r.repo);
        let as_team = |team: &str| Claims {
            team_id: team.into(),
            ..claims()
        };
        let list = |team: &str| {
            let q = serde_json::from_value(serde_json::json!({ "repo": repo })).unwrap();
            let asked = list_memories(
                State(r.state.clone()),
                Extension(as_team(team)),
                Query::<ListQuery>(q),
            );
            async move {
                let res = asked.await.unwrap().into_response();
                let body = axum::body::to_bytes(res.into_body(), 1 << 20)
                    .await
                    .unwrap();
                String::from_utf8(body.to_vec()).unwrap()
            }
        };
        assert!(list("t1").await.contains("ships on Fridays"));
        assert!(!list("t2").await.contains("ships on Fridays"));

        for id in &ids {
            let q = Query(DeleteQuery { repo: repo.clone() });
            let state = State(r.state.clone());
            let _ = delete_memory(state, Extension(as_team("t2")), Path(id.clone()), q).await;
            let body = Json(UpdateBody {
                repo: repo.clone(),
                content: None,
                topic: None,
                pinned: Some(true),
            });
            let state = State(r.state.clone());
            let r = update_memory(state, Extension(as_team("t2")), Path(id.clone()), body).await;
            assert!(r.is_err(), "nothing of that id on this team");
        }
        assert_eq!(r.listed().await, before);
        assert!(file == kept(), "the other team's file wasn't written");
        assert!(!list("t2").await.contains("ships on Fridays"));
    }

    #[tokio::test]
    async fn a_store_that_waits_for_its_daily_try_is_told_as_it_is() {
        let r = Repo::new().await;
        let ids = r.older_release(&["Goes."]);
        let repo = ("t1", "acme", r.repo.as_str());
        let now = chrono::Utc::now().timestamp();
        for (last, asked) in [(now, 0), (now - common::memory_move::AGAIN_SECS, 1)] {
            let t = common::memory_move::Tries {
                count: common::memory_move::MAX_TRIES,
                last,
            };
            assert!(common::memory_move::keep(&r.state.dynamo, "settings", repo, t).await);
            let (code, text) = r.delete(&ids[0]).await.unwrap_err();
            assert_eq!((code, text.as_str()), (StatusCode::CONFLICT, NOT_MOVED));
            assert_eq!(r.fake.store.sent().len(), asked);
        }
        assert_eq!(r.listed().await.len(), 1, "still readable");
    }

    #[tokio::test]
    async fn a_deletion_that_fails_halfway_is_told_and_never_comes_back() {
        let r = Repo::new().await;
        let ids = r.older_release(&["Goes.", "Stays."]);
        r.worker_moves_it().await;
        r.fake.store.fail_puts(Some("memory-v2.tar.gz"));
        let (code, _) = r.delete(&ids[0]).await.unwrap_err();
        assert_eq!(code, StatusCode::INTERNAL_SERVER_ERROR);
        r.fake.store.fail_puts(None);
        // Trying again asks for the rest to be finished, and it is.
        let (code, _) = r.delete(&ids[0]).await.unwrap_err();
        assert_eq!(code, StatusCode::CONFLICT);
        assert_eq!(r.worker_moves_it().await.removed, 1);
        assert_eq!(
            r.listed().await.into_keys().collect::<Vec<_>>(),
            [ids[1].clone()]
        );
    }

    #[tokio::test]
    async fn a_long_memory_is_kept_whole_with_no_embedder_in_the_engine() {
        let r = Repo::new().await;
        let long = "Deploy the invented billing service in this order. ".repeat(60);
        let text = long.clone();
        let id = with_locked_memory(&r.state, "t1", "acme", &r.repo, |store| async move {
            assert_eq!(store.db.embed_text("anything").unwrap(), None);
            let n = mentedb_core::memory::MemoryNode::new(
                mentedb_core::types::AgentId::nil(),
                MemoryType::Procedural,
                text,
                vector(9),
            );
            let id = n.id;
            store.db.store(n).unwrap();
            Ok((store, id))
        })
        .await
        .unwrap();
        let (db, dir) = open_db(&r.state.s3, "bucket", "t1", "acme", &r.repo)
            .await
            .unwrap();
        assert_eq!(db.embed_text("anything").unwrap(), None);
        let got = recall_as_a_run(&db, &vector(9), "how to deploy", 5);
        assert_eq!((got[0].0.id, &got[0].0.content), (id, &long));
        let _ = db.close();
        cleanup(&dir);
    }
}
