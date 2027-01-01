pub mod embedder;
pub mod lock;
pub mod moving;
#[cfg(test)]
mod moving_tests;
pub mod recall;
pub mod s3_sync;

use crate::WorkerState;
use mentedb::MenteDb;
use mentedb_core::memory::{MemoryNode, MemoryType};
use mentedb_core::types::AgentId;
use std::path::PathBuf;
use std::time::Instant;
use tracing::{info, warn};

use self::embedder::embed_async;

/// Wraps a MenteDB instance with S3 sync and DynamoDB locking.
/// Provides a simple API for worker passes to store and recall memories.
/// Most pinned memories handed to an agent on one ticket.
const MAX_PINNED: usize = 10;

/// Floor on the engine's recall score; see [`select`] for what it can drop.
const MIN_RELEVANCE: f32 = 0.02;

pub struct AgentMemory {
    store: memory_store::Store,
    bedrock: aws_sdk_bedrockruntime::Client,
    /// Meters this team's Titan embeddings (billed to CoderHelm).
    embed_meter: common::usage::UsageMeter,
    local_dir: PathBuf,
    team_id: String,
    repo_owner: String,
    repo_name: String,
    lock_token: Option<String>,
    dirty: bool,
    /// Ids of the memories the last recall handed to an agent, pinned ones
    /// included, so the run can count their use.
    pub last_recalled: Vec<String>,
    /// The memories the last recall chose, for the coding agent's own block
    /// (see [`recall::block`]).
    pub last_picked: Vec<Picked>,
}

/// Pinned memories (id, content), at most [`MAX_PINNED`], found through the
/// engine's tag index instead of loading every memory. The tag is checked
/// again on the loaded memory in case the index lags a write.
#[cfg(test)]
fn pinned_memories(db: &MenteDb) -> Vec<(String, String)> {
    pinned_nodes(db)
        .into_iter()
        .map(|n| (n.id.to_string(), n.content))
        .collect()
}

/// The pinned memories themselves (see [`pinned_memories`]).
fn pinned_nodes(db: &MenteDb) -> Vec<MemoryNode> {
    // Oldest first, so which ten reach the agent does not change run to run.
    let mut pinned: Vec<MemoryNode> = db
        .memory_ids_with_tag(common::memory_meta::PINNED)
        .into_iter()
        .filter_map(|id| db.get_memory(id).ok())
        .filter(|n| n.tags.iter().any(|t| t == common::memory_meta::PINNED))
        .collect();
    pinned.sort_by_key(|n| (n.created_at, n.id.to_string()));
    pinned.truncate(MAX_PINNED);
    pinned
}

/// Tag on a lesson about where a fix belonged (see [`AgentMemory::store_lesson`]).
pub const LESSON_TAG: &str = "fix-location-lesson";

/// Most lessons handed to the planner on one ticket.
const MAX_LESSONS: usize = 3;

/// Tags for a lesson: learned on a run, a correction, about this repo.
pub fn lesson_tags(origin: &LearningOrigin, repo_owner: &str, repo_name: &str) -> Vec<String> {
    let mut tags = common::memory_meta::run_tags(
        "correction",
        &origin.run_id,
        &origin.ticket_id,
        &origin.title,
    );
    tags.push(LESSON_TAG.to_string());
    tags.push(format!("repo:{repo_owner}/{repo_name}"));
    tags
}

/// Why a memory reached the agent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PickKind {
    /// A person pinned it: it reaches every agent on every task.
    Pinned,
    /// A team lesson on where a similar fix belonged.
    Lesson,
    /// Relevant to this task by recall.
    Learned,
}

/// One memory chosen for a task.
#[derive(Debug, Clone, PartialEq)]
pub struct Picked {
    pub id: String,
    pub content: String,
    pub kind: PickKind,
    pub memory_type: MemoryType,
    /// How close it is to the task: the similarity of the two texts, 0 to 1
    /// (0 for pinned ones, which are given whatever the task).
    pub score: f32,
    /// When it was learned (UTC), to the minute.
    pub learned: String,
}

/// Said beside learnings that carry a date.
const LATER_WINS: &str = "Where two of these disagree, follow the one learned later.\n";

impl Picked {
    /// `text` with when it was learned before it, so an agent given two that
    /// disagree can tell which is newer. A pinned one always applies and has
    /// no date.
    pub fn dated(&self, text: &str) -> String {
        if self.kind == PickKind::Pinned || self.learned.is_empty() {
            return text.to_string();
        }
        format!("(learned {}) {text}", self.learned)
    }
}

/// [`LATER_WINS`] when at least two of `picked` carry a date.
fn later_wins(picked: &[Picked]) -> &'static str {
    let dated = |p: &&Picked| p.kind != PickKind::Pinned && !p.learned.is_empty();
    if picked.iter().filter(dated).count() > 1 {
        LATER_WINS
    } else {
        ""
    }
}

fn learned_at(n: &MemoryNode) -> String {
    chrono::DateTime::from_timestamp_micros(n.created_at as i64)
        .map(|t| t.format("%Y-%m-%d %H:%M").to_string())
        .unwrap_or_default()
}

/// The memories for a task: pinned ones, then the team's lessons on where
/// similar fixes belonged, then other relevant learnings, each once. The
/// one selection every agent's memory block is made from.
pub fn select(
    db: &MenteDb,
    embedding: &[f32],
    query: &str,
    k: usize,
    now_micros: u64,
) -> Vec<Picked> {
    // Hybrid (vector and BM25): tickets name exact code identifiers
    // (function names, crate names, file paths) that pure vector recall
    // ranks poorly, and the keyword arm catches them.
    //
    // The engine's score only orders the hits: it is measured against the
    // best hit of this search, so the best scores near 1 whatever the task,
    // and `MIN_RELEVANCE` drops only learnings far behind it. What agents are
    // told is the similarity itself.
    let recall = |k: usize, tags: Option<&[&str]>| -> Vec<(MemoryNode, f32)> {
        let hits =
            match db.recall_hybrid_at(embedding, Some(query), k, now_micros, tags, None, None) {
                Ok(r) => r,
                Err(e) => {
                    warn!(error = %e, "Failed to recall memories");
                    return Vec::new();
                }
            };
        let nodes: Vec<(MemoryNode, f32)> = hits
            .into_iter()
            .filter(|(_, score)| *score >= MIN_RELEVANCE)
            .filter_map(|(id, _)| {
                let node = db.get_memory(id).ok()?;
                let near = common::memory_meta::similarity(&node.embedding, embedding).max(0.0);
                Some((node, near))
            })
            .collect();
        let ages: Vec<(u64, &[f32])> = nodes
            .iter()
            .map(|(n, _)| (n.created_at, n.embedding.as_slice()))
            .collect();
        common::memory_meta::newer_first(embedding, &ages)
            .into_iter()
            .map(|i| nodes[i].clone())
            .collect()
    };
    // Lessons are recalled on their own, so other learnings can't crowd out
    // what the team said about where this kind of fix belongs.
    let lessons = recall(MAX_LESSONS, Some(&[LESSON_TAG]));
    let results = recall(k, None);
    let mut out: Vec<Picked> = Vec::new();
    let is_pinned = |n: &MemoryNode| n.tags.iter().any(|t| t == common::memory_meta::PINNED);

    // Pinned memories reach the agent on every task: a person decided
    // they always apply.
    for n in pinned_nodes(db) {
        out.push(Picked {
            id: n.id.to_string(),
            learned: learned_at(&n),
            content: n.content,
            kind: PickKind::Pinned,
            memory_type: n.memory_type,
            score: 0.0,
        });
    }
    for (kind, list) in [(PickKind::Lesson, &lessons), (PickKind::Learned, &results)] {
        for (node, score) in list {
            let sid = node.id.to_string();
            if is_pinned(node) || out.iter().any(|p| p.id == sid) {
                continue;
            }
            out.push(Picked {
                id: sid,
                content: node.content.clone(),
                kind,
                memory_type: node.memory_type,
                score: *score,
                learned: learned_at(node),
            });
        }
    }
    out
}

fn type_label(t: MemoryType) -> &'static str {
    match t {
        MemoryType::AntiPattern => "⚠️ Anti-pattern",
        MemoryType::Semantic => "📋 Finding",
        MemoryType::Procedural => "🔧 Procedure",
        MemoryType::Correction => "✏️ Correction",
        MemoryType::Episodic => "📝 Note",
        MemoryType::Reasoning => "💡 Reasoning",
    }
}

/// The planner's memory context (the triage summary it plans from): the
/// chosen memories under their headings. Returns the context and the ids it
/// handed over.
pub fn planner_context(picked: &[Picked]) -> (String, Vec<String>) {
    let mut recalled: Vec<String> = Vec::new();
    if picked.is_empty() {
        return (String::new(), recalled);
    }
    let mut context = String::from("## Agent Memory\n");
    let of = |k: PickKind| picked.iter().filter(move |p| p.kind == k);
    if of(PickKind::Pinned).next().is_some() {
        context.push_str("Always follow these; your team pinned them for this repository:\n\n");
        for p in of(PickKind::Pinned) {
            context.push_str(&format!("- {}\n", p.content));
            recalled.push(p.id.clone());
        }
        context.push('\n');
    }
    if of(PickKind::Lesson).next().is_some() {
        context.push_str(
            "Where similar fixes belonged before (your team's lessons for this repository; \
             check these first, before planning code):\n\n",
        );
        for p in of(PickKind::Lesson) {
            context.push_str(&format!("- {}\n", p.dated(&p.content)));
            recalled.push(p.id.clone());
        }
        context.push('\n');
    }
    if of(PickKind::Learned).next().is_some() {
        context.push_str("Relevant learnings from past runs on this repository:\n\n");
        for p in of(PickKind::Learned) {
            context.push_str(&format!(
                "- **{}** (relevance: {:.2}): {}\n",
                type_label(p.memory_type),
                p.score,
                p.dated(&p.content)
            ));
            recalled.push(p.id.clone());
        }
    }
    context.push_str(later_wins(picked));
    (context, recalled)
}

/// The memory context for a ticket (see [`select`] and [`planner_context`]).
#[cfg(test)]
fn recall_with(
    db: &MenteDb,
    embedding: &[f32],
    query: &str,
    k: usize,
    now_micros: u64,
) -> (String, Vec<String>) {
    planner_context(&select(db, embedding, query, k, now_micros))
}

/// Where a learning came from: the run and ticket it was learned on.
#[derive(Debug, Clone, Default)]
pub struct LearningOrigin {
    pub run_id: String,
    pub ticket_id: String,
    pub title: String,
}

impl AgentMemory {
    /// Open agent memory for a specific team+repo.
    /// Acquires a DynamoDB lock, downloads the snapshot from S3, and opens MenteDB.
    /// Returns None if memory is disabled or the lock is held by another invocation.
    pub async fn open(
        state: &WorkerState,
        team_id: &str,
        repo_owner: &str,
        repo_name: &str,
    ) -> Option<Self> {
        // Check feature flag
        if std::env::var("MEMORY_ENABLED").unwrap_or_default() != "true" {
            return None;
        }

        // Acquire lock (fencing token — see lock.rs)
        let lock_token = match lock::acquire_lock(
            &state.dynamo,
            &state.config.table_name,
            team_id,
            repo_owner,
            repo_name,
        )
        .await
        {
            Ok(token) => token,
            Err(e) => {
                warn!(error = %e, "Failed to acquire memory lock, running stateless");
                None
            }
        };

        let lock_token = lock_token?;

        let taken = Instant::now();
        let local_dir = s3_sync::local_dir(team_id, repo_owner, repo_name);
        let place = s3_sync::place(state, team_id, repo_owner, repo_name);
        let repo = (team_id, repo_owner, repo_name);
        match moving::open(state, &place, repo, &local_dir, taken).await {
            Ok(store) => {
                info!(
                    memories = store.db.memory_count(),
                    "Opened agent memory for {repo_owner}/{repo_name}"
                );
                Some(Self {
                    store,
                    bedrock: state.bedrock.clone(),
                    embed_meter: common::usage::UsageMeter::dynamo(
                        state.dynamo.clone(),
                        &state.config.analytics_table_name,
                        team_id,
                    ),
                    local_dir,
                    team_id: team_id.to_string(),
                    repo_owner: repo_owner.to_string(),
                    repo_name: repo_name.to_string(),
                    lock_token: Some(lock_token),
                    dirty: false,
                    last_recalled: Vec::new(),
                    last_picked: Vec::new(),
                })
            }
            Err(e) => {
                warn!(error = %e, "Failed to open team memory, running stateless");
                lock::release_lock(
                    &state.dynamo,
                    &state.config.table_name,
                    team_id,
                    repo_owner,
                    repo_name,
                    Some(&lock_token),
                )
                .await;
                s3_sync::cleanup_local(&local_dir);
                None
            }
        }
    }

    /// Recall relevant memories for a given query text.
    /// Returns formatted context suitable for injection into prompts.
    pub async fn recall_context(&mut self, query: &str, k: usize) -> String {
        let embedding = match embed_async(&self.bedrock, &self.embed_meter, query).await {
            Ok(emb) => emb,
            Err(e) => {
                warn!(error = %e, "Failed to embed recall query");
                return String::new();
            }
        };
        let now_micros = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_micros() as u64;
        let picked = select(&self.store.db, &embedding, query, k, now_micros);
        let (context, recalled) = planner_context(&picked);
        self.last_recalled = recalled;
        self.last_picked = picked;
        context
    }

    /// Store a team lesson about where a fix belonged (learned when a person
    /// said the fix was elsewhere, or closed CoderHelm's PR). It is recalled
    /// on its own for similar tickets, ahead of the other learnings.
    pub async fn store_lesson(&mut self, lesson: &str, origin: &LearningOrigin) {
        let tags = lesson_tags(origin, &self.repo_owner, &self.repo_name);
        self.store_learning(lesson, MemoryType::Correction, tags)
            .await;
    }

    /// Store a new learning from this run.
    pub async fn store_learning(
        &mut self,
        content: &str,
        memory_type: MemoryType,
        tags: Vec<String>,
    ) {
        // Generate embedding via async Bedrock call
        let embedding = match embed_async(&self.bedrock, &self.embed_meter, content).await {
            Ok(emb) => emb,
            Err(e) => {
                warn!(error = %e, "Failed to embed memory content");
                return;
            }
        };

        let mut node = MemoryNode::new(AgentId::nil(), memory_type, content.to_string(), embedding);
        node.tags = tags;
        node.confidence = 0.9;

        match self.store.db.store_with_outcome(node) {
            Ok(mentedb::StoreOutcome::Stored) => self.dirty = true,
            Ok(mentedb::StoreOutcome::Duplicate { of }) => {
                info!(existing = %of, "Learning already remembered, not stored again");
            }
            Err(e) => warn!(error = %e, "Failed to store memory"),
        }
    }

    /// Store an anti-pattern (something that went wrong).
    pub async fn store_anti_pattern(&mut self, description: &str) {
        self.store_learning(
            description,
            MemoryType::AntiPattern,
            vec![
                "anti-pattern".to_string(),
                format!("repo:{}/{}", self.repo_owner, self.repo_name),
            ],
        )
        .await;
    }

    /// Extract and store learnings from a conversation log using a lightweight LLM call.
    /// Extracts code style preferences, patterns, anti-patterns, and corrections.
    /// Uses Haiku for speed/cost; called once at end of a successful run.
    pub async fn extract_learnings_from_conversation(
        &mut self,
        conversation_json: &[serde_json::Value],
        provider: &crate::agent::provider::ModelProvider,
        origin: &LearningOrigin,
    ) {
        let api_key = provider.api_key();
        if conversation_json.is_empty()
            || (api_key.is_empty() && !common::model_provider::is_bedrock())
        {
            return;
        }

        // Build a compact summary of the conversation (tool results + assistant text)
        let mut summary = String::new();
        let max_summary = 12_000; // keep extraction prompt small
        for turn in conversation_json {
            if summary.len() > max_summary {
                break;
            }
            let role = turn["role"].as_str().unwrap_or("");
            if role == "assistant" {
                // Extract text blocks from assistant
                if let Some(content) = turn["content"].as_array() {
                    for block in content {
                        if block["type"].as_str() == Some("text") {
                            if let Some(text) = block["text"].as_str() {
                                let truncated = common::truncate_str(text, 500);
                                summary.push_str(&format!("[Assistant]: {truncated}\n"));
                            }
                        }
                        if block["type"].as_str() == Some("tool_use") {
                            let name = block["name"].as_str().unwrap_or("?");
                            summary.push_str(&format!("[Tool call: {name}]\n"));
                        }
                    }
                }
            }
        }

        if summary.len() < 200 {
            return; // too little content to extract from
        }
        self.extract_and_store(
            &summary,
            provider,
            origin,
            "Analyze this AI coding agent conversation and extract ONLY genuinely useful learnings about this repository.",
            &[],
        )
        .await;
    }

    /// The extraction behind every learned memory: a model call turns
    /// `summary` into at most five specific, reusable learnings (or none),
    /// stored with their topic, origin and `extra_tags`. A near-verbatim
    /// repeat of a stored one is skipped by the engine.
    pub async fn extract_and_store(
        &mut self,
        summary: &str,
        provider: &crate::agent::provider::ModelProvider,
        origin: &LearningOrigin,
        task: &str,
        extra_tags: &[String],
    ) {
        let api_key = provider.api_key();
        let model_id = provider.primary_model_id();
        if summary.trim().is_empty()
            || (api_key.is_empty() && !common::model_provider::is_bedrock())
        {
            return;
        }
        let instructions = format!("{task} \
             Output a JSON array of objects with \"type\" and \"content\" fields.\n\n\
             Types:\n\
             - \"style\": Code style preferences (naming conventions, formatting, patterns used)\n\
             - \"architecture\": Architecture patterns (how modules are organized, key abstractions)\n\
             - \"procedure\": Build/test/deploy procedures discovered\n\
             - \"anti_pattern\": Things that went wrong or should be avoided\n\
             - \"correction\": Wrong assumptions that were corrected during the conversation\n\n\
             Rules:\n\
             - Only extract SPECIFIC, ACTIONABLE learnings (not vague observations)\n\
             - Each learning must be useful for future runs on this same repo\n\
             - Max 5 learnings. Quality over quantity. Return [] if nothing worth remembering.\n\
             - Content should be concise (1-2 sentences max)\n\n\
             Answer with only the JSON array.");
        let conversation = format!("Conversation:\n{summary}\n\nJSON array:");

        // Through the team's metered client (team-configured model; counted
        // under `memory` in the team's counters, not the run's totals).
        let mut scratch = crate::models::TokenUsage::default();
        let text = match common::usage::with_feature(
            common::usage::feature::MEMORY,
            crate::agent::anthropic::converse_simple(
                &provider.client(),
                model_id,
                &instructions,
                &conversation,
                &mut scratch,
            ),
        )
        .await
        {
            Ok(t) => t,
            Err(e) => {
                warn!(error = %e, "Memory extraction call failed");
                return;
            }
        };

        // Parse the JSON array from the response (handle markdown fences)
        let clean = text
            .trim()
            .trim_start_matches("```json")
            .trim_start_matches("```")
            .trim_end_matches("```")
            .trim();

        let learnings: Vec<serde_json::Value> = match serde_json::from_str(clean) {
            Ok(v) => v,
            Err(e) => {
                warn!(error = %e, raw = %clean, "Failed to parse extraction JSON");
                return;
            }
        };

        let repo_tag = format!("repo:{}/{}", self.repo_owner, self.repo_name);
        let mut stored = 0;
        for learning in learnings.iter().take(5) {
            let ltype = learning["type"].as_str().unwrap_or("semantic");
            let content = match learning["content"].as_str() {
                Some(c) if !c.is_empty() => c,
                _ => continue,
            };
            // An example is not a learning: a sample ticket key or a
            // template mark is never kept as how this repository works.
            if common::placeholders::has(content, &[]) {
                warn!(content, "A learning held a placeholder; it was not kept");
                continue;
            }

            let (memory_type, tag) = match ltype {
                "style" => (MemoryType::Semantic, "code-style"),
                "architecture" => (MemoryType::Semantic, "architecture"),
                "procedure" => (MemoryType::Procedural, "procedure"),
                "anti_pattern" => (MemoryType::AntiPattern, "anti-pattern"),
                "correction" => (MemoryType::Correction, "correction"),
                _ => (MemoryType::Semantic, "learned"),
            };

            let mut tags = common::memory_meta::run_tags(
                tag,
                &origin.run_id,
                &origin.ticket_id,
                &origin.title,
            );
            tags.push(repo_tag.clone());
            tags.extend(extra_tags.iter().cloned());
            self.store_learning(content, memory_type, tags).await;
            stored += 1;
        }

        if stored > 0 {
            info!(
                count = stored,
                "Extracted and stored learnings from conversation"
            );
        }
    }

    /// Flush, close, upload to S3, and release the lock.
    pub async fn close_and_upload(
        self,
        state: &WorkerState,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let memory_count = self.store.db.memory_count();

        // Saving can fail: the outcome is kept instead of returned early, so
        // the lock is released and /tmp cleaned below either way. A save that
        // comes after the lock ran out and somebody else saved is refused.
        // Only a store that something was added to is saved.
        let result: Result<(), Box<dyn std::error::Error + Send + Sync>> = if self.dirty {
            self.store.save().await.map_err(Into::into)
        } else {
            self.store.db.close().map_err(Into::into)
        };
        if self.dirty && result.is_ok() {
            info!(memories = memory_count, "Persisted agent memory to S3");
        }

        // Release lock (fenced by our token) — always, success or not.
        if let Some(ref token) = self.lock_token {
            lock::release_lock(
                &state.dynamo,
                &state.config.table_name,
                &self.team_id,
                &self.repo_owner,
                &self.repo_name,
                Some(token),
            )
            .await;
        }

        // Clean up local files — always.
        s3_sync::cleanup_local(&self.local_dir);

        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use memory_store::open_files;
    use std::path::PathBuf;

    /// A snapshot written by the engine this worker ran before 0.40.0
    /// (git rev b4db444, release 0.24.4), in the exact tar.gz shape
    /// `s3_sync::upload_memory` puts in S3. It holds 24 worker-shaped learnings
    /// (`Fixture learning number {i}: ...`, embedding `fixture_vector(i)`, run
    /// and topic tags, every 7th pinned), then number 5 deleted and number 6
    /// edited and pinned through the dashboard's forget-then-store path.
    const OLD_SNAPSHOT: &[u8] = include_bytes!("testdata/snapshot-mentedb-0.24.4.tar.gz");

    /// The embedding the fixture gave learning `i`: four 0.5 entries.
    fn fixture_vector(i: usize) -> Vec<f32> {
        let mut v = vec![0.0f32; 1024];
        for k in 0..4 {
            v[(i * 37 + k * 251) % 1024] = 0.5;
        }
        v
    }

    fn unpack_old_snapshot() -> PathBuf {
        let dir = std::env::temp_dir().join(format!("mentedb-compat-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        tar::Archive::new(flate2::read::GzDecoder::new(OLD_SNAPSHOT))
            .unpack(&dir)
            .unwrap();
        dir
    }

    fn find(db: &MenteDb, i: usize) -> Option<MemoryNode> {
        let prefix = format!("Fixture learning number {i}:");
        db.memory_ids()
            .into_iter()
            .filter_map(|id| db.get_memory(id).ok())
            .find(|n| n.content.starts_with(&prefix))
    }

    fn recall(
        db: &MenteDb,
        embedding: &[f32],
        text: &str,
    ) -> Vec<(mentedb_core::types::MemoryId, f32)> {
        db.recall_hybrid_at(embedding, Some(text), 5, now_micros(), None, None, None)
            .unwrap()
    }

    fn now_micros() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros() as u64
    }

    fn check_old_learnings(db: &MenteDb) {
        // The old engine stored the edited learning (6) by deleting it and
        // storing it again under the same id, which left its vector out of
        // the index. The engine heals that on open, so it is its own best
        // match like every other learning.
        let edited = find(db, 6).expect("the edited learning survives");
        let hits = recall(db, &edited.embedding, &edited.content);
        assert_eq!(hits[0].0, edited.id, "the edited learning is recalled");
        assert!(
            hits[0].1 >= MIN_RELEVANCE,
            "the edited learning clears the relevance floor, scored {}",
            hits[0].1
        );

        for i in (0..24).filter(|i| *i != 5 && *i != 6) {
            let node = find(db, i).unwrap_or_else(|| panic!("learning {i} lost"));
            assert_eq!(node.embedding, fixture_vector(i), "learning {i} embedding");
            assert!(
                node.tags.iter().any(|t| t == "source:run"),
                "learning {i} tags"
            );
            let hits = recall(db, &fixture_vector(i), &node.content);
            assert_eq!(hits[0].0, node.id, "learning {i} is its own best match");
            assert!(
                hits[0].1 >= MIN_RELEVANCE,
                "learning {i} clears the relevance floor, scored {}",
                hits[0].1
            );
        }
    }

    #[test]
    fn a_snapshot_from_the_previous_engine_opens_and_recalls() {
        let dir = unpack_old_snapshot();
        let db = open_files(&dir).unwrap();
        assert!(db.calibration().is_none(), "calibration stays off");

        assert_eq!(db.memory_count(), 23, "24 stored, one deleted");
        assert!(find(&db, 5).is_none(), "the deleted learning stays deleted");
        let edited = find(&db, 6).expect("the edited learning survives");
        assert!(edited.content.ends_with("(edited)"));
        check_old_learnings(&db);

        // Pinned ones come from the tag index: 0, 7, 14, 21 and the edited 6.
        let pinned = pinned_memories(&db);
        assert_eq!(pinned.len(), 5);
        assert!(pinned.iter().any(|(id, _)| *id == edited.id.to_string()));
        assert!(pinned.iter().all(|(_, c)| [
            "number 0:",
            "number 6:",
            "number 7:",
            "number 14:",
            "number 21:"
        ]
        .iter()
        .any(|n| c.contains(n))));

        // A run on the new engine adds a learning and uploads; the next run
        // opens that snapshot and finds old and new learnings alike.
        let mut node = MemoryNode::new(
            AgentId::nil(),
            MemoryType::Procedural,
            "Run the service tests from the services directory.".into(),
            fixture_vector(500),
        );
        node.tags = vec!["topic:procedure".into(), "source:run".into()];
        let new_id = node.id;
        assert!(matches!(
            db.store_with_outcome(node).unwrap(),
            mentedb::StoreOutcome::Stored
        ));
        db.flush().unwrap();
        db.close().unwrap();
        drop(db);

        let db = open_files(&dir).unwrap();
        assert_eq!(db.memory_count(), 24);
        check_old_learnings(&db);
        let hits = recall(
            &db,
            &fixture_vector(500),
            "Run the service tests from the services directory.",
        );
        assert_eq!(hits[0].0, new_id);
        db.close().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A stand-in for the embedder: words hashed into the vector, so texts
    /// that share words point the same way.
    fn words_vector(text: &str) -> Vec<f32> {
        let mut v = vec![0.0f32; 1024];
        for w in text
            .to_lowercase()
            .split(|c: char| !c.is_alphanumeric())
            .filter(|w| w.len() > 2)
        {
            let h = w.bytes().fold(1469598103934665603u64, |h, b| {
                (h ^ b as u64).wrapping_mul(1099511628211)
            });
            v[(h % 1024) as usize] += 1.0;
        }
        let n = v.iter().map(|x| x * x).sum::<f32>().sqrt().max(1e-6);
        v.iter().map(|x| x / n).collect()
    }

    #[test]
    fn a_lesson_from_a_closed_pr_is_recalled_first_for_a_similar_ticket() {
        let dir = std::env::temp_dir().join(format!("mentedb-lesson-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = open_files(&dir).unwrap();

        // Ordinary learnings, enough to fill a recall on their own.
        for i in 0..12 {
            let text = format!(
                "Sync job learning {i}: categories and collections are loaded by the nightly sync from the site tables."
            );
            let mut n = MemoryNode::new(
                AgentId::nil(),
                MemoryType::Semantic,
                text.clone(),
                words_vector(&text),
            );
            n.tags = common::memory_meta::run_tags("architecture", "run-0", "T-1", "older");
            db.store_with_outcome(n).unwrap();
        }
        // The lesson stored when CoderHelm's PR was closed unmerged.
        let lesson = "Books missing from the store are often because their edition is marked \
                      out of print in the supplier's feed; check that flag first.";
        let origin = LearningOrigin {
            run_id: "run-1".into(),
            ticket_id: "T-2".into(),
            title: "Paperback missing".into(),
        };
        let mut n = MemoryNode::new(
            AgentId::nil(),
            MemoryType::Correction,
            lesson.into(),
            words_vector(lesson),
        );
        n.tags = lesson_tags(&origin, "acme", "data-sync");
        assert!(n.tags.iter().any(|t| t == LESSON_TAG));
        assert!(n.tags.iter().any(|t| t == "repo:acme/data-sync"));
        assert!(n.tags.iter().any(|t| t == "correction"));
        let lesson_id = n.id.to_string();
        db.store_with_outcome(n).unwrap();
        db.flush().unwrap();

        // A later, similar ticket on the same repository.
        let ticket = "Paperback missing from the store: the paperback of title 55 \
                      is not showing in the store";
        let (context, recalled) = recall_with(&db, &words_vector(ticket), ticket, 5, now_micros());
        assert!(recalled.contains(&lesson_id), "the lesson is recalled");
        let lessons_at = context
            .find("Where similar fixes belonged before")
            .expect("lessons have their own section");
        let lesson_at = context.find("Books missing from the store").unwrap();
        assert!(lesson_at > lessons_at, "the lesson is in that section");
        if let Some(learned_at) = context.find("Relevant learnings from past runs") {
            assert!(
                lessons_at < learned_at,
                "lessons come before other learnings"
            );
        }
        assert_eq!(
            context.matches("Books missing from the store").count(),
            1,
            "never listed twice"
        );
        db.close().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn every_agent_is_handed_the_memories_relevant_to_its_work() {
        use super::recall::{block, Agent};
        let dir = std::env::temp_dir().join(format!("mentedb-agents-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = open_files(&dir).unwrap();
        let store = |text: &str, tags: Vec<String>| {
            let mut n = MemoryNode::new(
                AgentId::nil(),
                MemoryType::Semantic,
                text.into(),
                words_vector(text),
            );
            n.tags = tags;
            db.store_with_outcome(n).unwrap();
        };
        let run = |topic: &str| common::memory_meta::run_tags(topic, "run-0", "T-1", "older");
        store(
            "Retry calls to the billing gateway with the shared retry helper in billing/retry.rs, never a hand-written loop.",
            run("code-style"),
        );
        store(
            "Run the billing tests with make test-billing; plain cargo test skips the gateway fixtures.",
            run("procedure"),
        );
        let mut pinned = common::memory_meta::person_tags("procedure", "a@example.com", true);
        pinned.push("repo:acme/shop".into());
        store(
            "Every handler returns a typed error, never a bare string.",
            pinned,
        );
        // Unrelated learnings, enough to fill a recall on their own.
        for i in 0..12 {
            store(
                &format!("Marketing page note {i}: hero images are served from the media bucket."),
                run("architecture"),
            );
        }
        db.flush().unwrap();

        // What each agent reads with: the PR, the comments and failing
        // checks, the decision.
        let cases = [
            (
                Agent::Reviewer,
                "Retry the billing gateway call\nbilling/client.rs\nbilling/retry.rs",
                "shared retry helper",
            ),
            (
                Agent::Feedback,
                "CI failed: billing tests, gateway fixtures missing under cargo test",
                "make test-billing",
            ),
            (
                Agent::Coder,
                "Billing gateway calls time out; add a retry to the billing client",
                "shared retry helper",
            ),
            (
                Agent::StopJudge,
                "Billing tests fail in the sandbox: gateway fixtures not found",
                "make test-billing",
            ),
        ];
        for (agent, query, expect) in cases {
            let picked = select(&db, &words_vector(query), query, 5, now_micros());
            let b = block(agent, &picked);
            let all = b.lines.join("\n");
            assert!(all.contains(expect), "{agent:?} missed {expect:?}: {all}");
            // Ranked ahead of anything unrelated to the work.
            let at = |t: &str| b.lines.iter().position(|l| l.contains(t));
            if let Some(unrelated) = at("Marketing page note") {
                assert!(at(expect).unwrap() < unrelated, "{agent:?}: {all}");
            }
            // The pinned memory always comes along, first.
            assert!(b.lines[0].starts_with("Every handler returns a typed error"));
            // Only what clears the relevance floor, inside the budget.
            assert!(b.labels.len() <= 1 + MAX_LESSONS + 5, "{agent:?}");
            assert!(b.text.len() <= agent.budget() + 2_000, "{agent:?}");
            if agent != Agent::StopJudge {
                assert!(b.text.contains(&format!("[{}]", b.labels[0].0)));
            }
        }
        db.close().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    const DAY: u64 = 86_400_000_000;

    /// Stores a learning made `days` ago.
    fn learned(db: &MenteDb, text: &str, kind: MemoryType, days: u64, tags: &[&str]) -> String {
        let mut n = MemoryNode::new(AgentId::nil(), kind, text.into(), words_vector(text));
        n.created_at = now_micros() - days * DAY;
        n.accessed_at = n.created_at;
        n.tags = tags.iter().map(|t| t.to_string()).collect();
        let id = n.id.to_string();
        assert!(matches!(
            db.store_with_outcome(n).unwrap(),
            mentedb::StoreOutcome::Stored
        ));
        id
    }

    fn empty_store() -> (MenteDb, PathBuf) {
        let dir = std::env::temp_dir().join(format!("mentedb-age-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        (open_files(&dir).unwrap(), dir)
    }

    /// Learnings on other subjects, `days(i)` old.
    fn others(db: &MenteDb, n: usize, days: impl Fn(usize) -> u64) {
        for i in 0..n {
            let text = format!(
                "Learning {i}: the {} worker keeps its {} handler and the tests run from folder{i}.",
                ["orders", "search", "email", "sync", "billing"][i % 5],
                ["web", "queue", "nightly", "ledger"][i % 4]
            );
            learned(db, &text, MemoryType::Semantic, days(i), &["source:run"]);
        }
    }

    #[test]
    fn an_old_learning_that_answers_the_task_beats_recent_ones_that_do_not() {
        let (db, dir) = empty_store();
        let right = learned(
            &db,
            "Refund emails are sent by the billing worker after the ledger entry is written, \
             never by the web handler.",
            MemoryType::Semantic,
            60,
            &["source:run"],
        );
        // Twelve from today, twelve older than the right one.
        others(&db, 24, |i| if i < 12 { 0 } else { 61 + i as u64 });
        let task = "Refund emails are sent twice: the web handler and the billing worker both \
                    send them";
        let picked = select(&db, &words_vector(task), task, 5, now_micros());
        assert_eq!(picked.len(), 5);
        assert_eq!(picked[0].id, right, "{picked:?}");
        db.close().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_newer_correction_beats_the_learning_it_replaces() {
        let old = "Checkout totals are rounded in the web handler before the order is saved.";
        let task = "Round checkout totals correctly: the web handler shows a wrong order total \
                    before the order is saved";
        let value = "Checkout totals are rounded in the billing worker before the order is saved.";
        let reworded = "Do not round checkout totals in the web handler: the billing worker \
                        rounds them when the order is saved.";
        // (the newer one, its kind, whether the engine stops recalling the
        // older one: only for a correction. Two sentences that differ in one
        // value can both be true, so both are recalled, the newer first.)
        for (new, kind, replaced) in [
            (value, MemoryType::Semantic, false),
            (value, MemoryType::Correction, true),
            (reworded, MemoryType::Correction, true),
            (reworded, MemoryType::Semantic, false),
        ] {
            let (db, dir) = empty_store();
            others(&db, 20, |i| 30 + i as u64);
            let older = learned(&db, old, MemoryType::Semantic, 60, &["source:run"]);
            let newer = learned(&db, new, kind, 1, &["source:person"]);
            let picked = select(&db, &words_vector(task), task, 5, now_micros());
            let at = |id: &str| picked.iter().position(|p| p.id == id);
            assert_eq!(at(&newer), Some(0), "{new} as {kind:?}: {picked:?}");
            assert_eq!(
                at(&older).is_none(),
                replaced,
                "{new} as {kind:?}: {picked:?}"
            );
            if !replaced {
                // Both are given: every agent is told when each was learned
                // and that the later one counts.
                let day = |ago: u64| {
                    let t =
                        chrono::DateTime::from_timestamp_micros((now_micros() - ago * DAY) as i64);
                    t.unwrap().format("(learned %Y-%m-%d ").to_string()
                };
                let said = |text: &str, what: &str, ago: u64| {
                    let line = text.lines().find(|l| l.contains(what));
                    assert!(line.is_some_and(|l| l.contains(&day(ago))), "{text}");
                    assert!(text.contains(LATER_WINS), "{text}");
                };
                use super::recall::{block, Agent};
                for text in [
                    planner_context(&picked).0,
                    block(Agent::Coder, &picked).text,
                    block(Agent::Reviewer, &picked).text,
                    block(Agent::Feedback, &picked).text,
                ] {
                    said(&text, new, 1);
                    said(&text, old, 60);
                }
                let judge = block(Agent::StopJudge, &picked).lines;
                assert!(judge[0].starts_with(&day(1)), "{judge:?}");
            }
            db.close().unwrap();
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn age_changes_nothing_for_pinned_learnings_and_lessons() {
        let (db, dir) = empty_store();
        let pinned = learned(
            &db,
            "Every handler returns a typed error, never a bare string.",
            MemoryType::Semantic,
            300,
            &[common::memory_meta::PINNED, "source:person"],
        );
        let lesson = learned(
            &db,
            "Refund emails come from the billing worker; the fix never belongs in the web handler.",
            MemoryType::Correction,
            200,
            &[LESSON_TAG, "source:run"],
        );
        others(&db, 24, |_| 0);
        let task = "Refund emails are sent twice by the billing worker";
        let picked = select(&db, &words_vector(task), task, 5, now_micros());
        assert_eq!(
            (picked[0].id.as_str(), picked[0].kind),
            (pinned.as_str(), PickKind::Pinned)
        );
        assert_eq!(
            (picked[1].id.as_str(), picked[1].kind),
            (lesson.as_str(), PickKind::Lesson)
        );
        db.close().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_verbatim_repeat_is_not_stored_twice_but_a_one_word_change_is() {
        let dir = unpack_old_snapshot();
        let db = open_files(&dir).unwrap();
        let existing = find(&db, 3).unwrap();

        let repeat = MemoryNode::new(
            AgentId::nil(),
            existing.memory_type,
            existing.content.clone(),
            existing.embedding.clone(),
        );
        assert!(matches!(
            db.store_with_outcome(repeat).unwrap(),
            mentedb::StoreOutcome::Duplicate { of } if of == existing.id
        ));

        // One word swapped in a long learning keeps token overlap above the
        // engine's 0.85 gate; at the 0.97 cosine threshold it is still stored,
        // so a correction is never dropped as a duplicate.
        let mut near = existing.embedding.clone();
        near[1] = 0.3;
        let correction = MemoryNode::new(
            AgentId::nil(),
            existing.memory_type,
            existing.content.replace("handlers", "routes"),
            near,
        );
        assert!(matches!(
            db.store_with_outcome(correction).unwrap(),
            mentedb::StoreOutcome::Stored
        ));
        db.close().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
