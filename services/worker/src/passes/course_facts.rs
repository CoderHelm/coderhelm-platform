//! Reads a sprint's plans and pull requests for what each adds and uses, for
//! Navigator (`common::course_facts`).
//!
//! One message carries a batch of items. For each, the plan (the run's
//! `tasks.md` and `design.md`) and the pull request are read separately, each
//! cached by its head: a plan by a hash of its text, a pull request by its
//! head commit. The head is compared before anything is fetched or asked, so
//! an unchanged pull request costs no GitHub call and no model call.
//!
//! A pull request's patches are read by patterns first (routes, events,
//! variables, SQL migrations); a model then reads the added lines for what
//! patterns cannot see, on the light model the platform already uses for
//! cheap structured answers (`LIGHT_MODEL_ID`, `converse_json`), counted on
//! the team's usage. The model's reply is checked against the text it was
//! given: a fact it cannot quote is dropped. Files one import hop from each
//! item's own are read from the code graph, so a pair can be shown independent
//! only when the graph was there to say so.
//!
//! A failure on one item is logged and leaves that item's older facts as they
//! were; the rest go on.

use std::collections::BTreeMap;

use aws_sdk_dynamodb::types::AttributeValue;
use common::course_facts::{
    self as cf, ChangeFacts, DynamoFacts, FileRef, Input, Source, MAX_FILES,
};
use common::messages::{CourseFactsItem, CourseFactsMessage};
use tracing::{info, warn};

use crate::clients::github::GitHubClient;
use crate::models::TokenUsage;
use crate::WorkerState;

/// Items one message reads at most.
pub const MAX_ITEMS: usize = 60;
/// Files whose import neighbors are read, per repository and item.
const MAX_NEIGHBOR_FILES: usize = 30;
/// Longest the model's answer may be.
const MAX_TOKENS: i32 = 4_000;

/// What a batch did, for the log.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Report {
    pub read: usize,
    pub cached: usize,
    pub failed: usize,
    pub dropped_facts: usize,
}

pub async fn run(state: &WorkerState, msg: CourseFactsMessage) -> Report {
    let mut report = Report::default();
    if msg.team_id.is_empty() {
        return report;
    }
    let table = &state.config.settings_table_name;
    let store = DynamoFacts {
        client: &state.dynamo,
        table,
    };
    let provider = match crate::agent::provider::ModelProvider::load_for_team(
        &state.dynamo,
        table,
        &msg.team_id,
    )
    .await
    {
        Ok(p) => p,
        Err(e) => {
            warn!(team_id = %msg.team_id, error = %e, "Navigator facts: no model provider");
            report.failed = msg.items.len();
            return report;
        }
    };
    let github = if msg.items.iter().any(|i| i.pr_number > 0) {
        GitHubClient::new(
            &state.secrets.github_app_id,
            &state.secrets.github_private_key,
            msg.installation_id,
            &state.http,
        )
        .ok()
    } else {
        None
    };
    for item in msg.items.iter().take(MAX_ITEMS) {
        if item.key.is_empty() {
            continue;
        }
        if item.plan {
            step(
                read_plan(state, &store, &provider, &msg.team_id, item).await,
                &mut report,
                &item.key,
                "plan",
            );
        }
        if item.pr_number > 0 && !item.pr_head_sha.is_empty() {
            step(
                read_diff(
                    state,
                    &store,
                    &provider,
                    github.as_ref(),
                    &msg.team_id,
                    item,
                )
                .await,
                &mut report,
                &item.key,
                "diff",
            );
        }
    }
    info!(
        team_id = %msg.team_id,
        read = report.read,
        cached = report.cached,
        failed = report.failed,
        dropped = report.dropped_facts,
        "Navigator facts read"
    );
    report
}

fn step(r: Result<Outcome, String>, report: &mut Report, key: &str, what: &str) {
    match r {
        Ok(Outcome::Cached) => report.cached += 1,
        Ok(Outcome::Read { dropped }) => {
            report.read += 1;
            report.dropped_facts += dropped;
        }
        Ok(Outcome::Nothing) => {}
        Err(e) => {
            report.failed += 1;
            warn!(item = key, source = what, error = %e, "Navigator facts: item not read");
        }
    }
}

enum Outcome {
    /// The cache was current: nothing fetched, nothing asked.
    Cached,
    Read {
        dropped: usize,
    },
    /// There was nothing to read (no plan written yet).
    Nothing,
}

/// The plan's `tasks.md` and `design.md`, from the bucket.
async fn plan_text(state: &WorkerState, team: &str, item: &CourseFactsItem) -> (String, String) {
    for prefix in cf::openspec_prefixes(team, &item.key, &item.repo) {
        let get = |name: &'static str| {
            let key = format!("{prefix}/{name}");
            async move {
                let out = state
                    .s3
                    .get_object()
                    .bucket(&state.config.bucket_name)
                    .key(&key)
                    .send()
                    .await
                    .ok()?;
                let bytes = out.body.collect().await.ok()?.into_bytes();
                String::from_utf8(bytes.to_vec()).ok()
            }
        };
        let (tasks, design) = tokio::join!(get("tasks.md"), get("design.md"));
        if tasks.as_deref().is_some_and(|t| !t.trim().is_empty()) {
            return (tasks.unwrap_or_default(), design.unwrap_or_default());
        }
    }
    (String::new(), String::new())
}

async fn read_plan(
    state: &WorkerState,
    store: &DynamoFacts<'_>,
    provider: &crate::agent::provider::ModelProvider,
    team: &str,
    item: &CourseFactsItem,
) -> Result<Outcome, String> {
    let (tasks, design) = plan_text(state, team, item).await;
    if tasks.trim().is_empty() {
        return Ok(Outcome::Nothing);
    }
    let head = cf::plan_head(&tasks, &design);
    let cached = store.get(team, &item.key, Source::Plan).await;
    let mut dropped = 0;
    let done = cf::refresh(cached, &head, || async {
        let input = Input::for_plan(&item.key, &item.repo, &tasks, &design);
        let mut facts = ask(state, provider, &input, &mut dropped).await?;
        neighbors(state, team, &mut facts).await;
        Ok(facts)
    })
    .await?;
    if !done.ran {
        return Ok(Outcome::Cached);
    }
    store
        .put(team, &done.facts, chrono::Utc::now().timestamp())
        .await?;
    Ok(Outcome::Read { dropped })
}

async fn read_diff(
    state: &WorkerState,
    store: &DynamoFacts<'_>,
    provider: &crate::agent::provider::ModelProvider,
    github: Option<&GitHubClient>,
    team: &str,
    item: &CourseFactsItem,
) -> Result<Outcome, String> {
    let cached = store.get(team, &item.key, Source::Diff).await;
    // Checked before GitHub is asked for anything.
    if cf::is_fresh(cached.as_ref(), &item.pr_head_sha) {
        return Ok(Outcome::Cached);
    }
    let Some(github) = github else {
        return Err("GitHub is not reachable for this team".into());
    };
    let (owner, name) = item
        .pr_repo
        .split_once('/')
        .ok_or_else(|| "the pull request has no repository".to_string())?;
    let mut dropped = 0;
    let done = cf::refresh(cached, &item.pr_head_sha, || async {
        let patches = github
            .list_pull_files(owner, name, item.pr_number)
            .await
            .map_err(|e| e.to_string())?;
        let mut facts = cf::facts_from_patches(&item.pr_repo, &patches);
        facts.item = item.key.clone();
        facts.head = item.pr_head_sha.clone();
        facts.read_at = chrono::Utc::now().timestamp();
        let input = Input::for_diff(&item.key, &item.pr_repo, &item.pr_head_sha, &patches);
        if !input.text.trim().is_empty() {
            // A model that cannot answer leaves what the patterns found.
            if let Ok(read) = ask(state, provider, &input, &mut dropped).await {
                facts = merge_read(facts, read);
            }
        }
        neighbors(state, team, &mut facts).await;
        Ok(facts)
    })
    .await?;
    if !done.ran {
        return Ok(Outcome::Cached);
    }
    store
        .put(team, &done.facts, chrono::Utc::now().timestamp())
        .await?;
    Ok(Outcome::Read { dropped })
}

/// What the patterns found, with the model's facts added where they say
/// something new.
fn merge_read(found: ChangeFacts, read: ChangeFacts) -> ChangeFacts {
    let mut out = ChangeFacts::merge(&read, &found);
    out.head = found.head;
    out.item = found.item;
    out.source = Source::Diff;
    out.read_at = found.read_at;
    out
}

/// One structured call on the light model, checked against the text.
async fn ask(
    state: &WorkerState,
    provider: &crate::agent::provider::ModelProvider,
    input: &Input,
    dropped: &mut usize,
) -> Result<ChangeFacts, String> {
    let mut usage = TokenUsage::default();
    let answer = crate::agent::anthropic::converse_json(
        &provider.client(),
        &state.config.light_model_id,
        cf::SYSTEM,
        &cf::prompt(input),
        &cf::output_schema(),
        // The API holds the answer to the schema; its content is checked in
        // `parse_reply`.
        true,
        "low",
        MAX_TOKENS,
        &mut usage,
    )
    .await
    .map_err(|e| e.to_string())?;
    let parsed = cf::parse_reply(&answer.to_string(), input, chrono::Utc::now().timestamp())
        .ok_or_else(|| "the answer held no facts object".to_string())?;
    *dropped += parsed.dropped;
    info!(
        item = %input.item,
        source = input.source.code(),
        adds = parsed.facts.adds.len(),
        uses = parsed.facts.uses.len(),
        dropped = parsed.dropped,
        input_tokens = usage.input_tokens,
        output_tokens = usage.output_tokens,
        "Navigator facts answer read"
    );
    Ok(parsed.facts)
}

fn attr_str(item: &std::collections::HashMap<String, AttributeValue>, k: &str) -> String {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

/// Files one import hop from the item's own, from the code graph rows
/// (`CG#<team>#<repo>`: `I#<file>#<imported>` and `RI#<file>#<importer>`).
/// `graph_read` is set only when every repository the item touches has a
/// built graph.
async fn neighbors(state: &WorkerState, team: &str, facts: &mut ChangeFacts) {
    let table = &state.config.settings_table_name;
    let mut by_repo: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for f in facts.files.iter().take(MAX_FILES) {
        if !f.repo.is_empty() {
            by_repo
                .entry(f.repo.clone())
                .or_default()
                .push(f.path.clone());
        }
    }
    let mut all_read = !by_repo.is_empty();
    let mut found: Vec<FileRef> = Vec::new();
    for (repo, paths) in &by_repo {
        let pk = format!("CG#{team}#{repo}");
        let built = state
            .dynamo
            .get_item()
            .table_name(table)
            .key("pk", AttributeValue::S(pk.clone()))
            .key("sk", AttributeValue::S("META".into()))
            .send()
            .await
            .ok()
            .and_then(|o| o.item().cloned())
            .is_some();
        if !built {
            all_read = false;
            continue;
        }
        for path in paths.iter().take(MAX_NEIGHBOR_FILES) {
            for prefix in ["I#", "RI#"] {
                let lead = format!("{prefix}{path}#");
                let rows = state
                    .dynamo
                    .query()
                    .table_name(table)
                    .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
                    .expression_attribute_values(":pk", AttributeValue::S(pk.clone()))
                    .expression_attribute_values(":p", AttributeValue::S(lead.clone()))
                    .limit(40)
                    .send()
                    .await;
                let Ok(rows) = rows else {
                    all_read = false;
                    continue;
                };
                // A page that stopped at the limit may have more neighbors:
                // the graph was not read in full, so no pair is shown apart.
                if rows.last_evaluated_key().is_some() {
                    all_read = false;
                }
                for r in rows.items() {
                    if let Some(other) = attr_str(r, "sk").strip_prefix(&lead) {
                        found.push(FileRef {
                            repo: repo.clone(),
                            path: other.to_string(),
                        });
                    }
                }
            }
        }
    }
    facts.neighbors = found;
    facts.neighbors.sort();
    facts.neighbors.dedup();
    facts.graph_read = all_read;
}
