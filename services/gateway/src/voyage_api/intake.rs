//! Voyages intake: starting one from an idea, files, links or tickets; the
//! idea conversation; reading the sources with the code and App map; the
//! problems the reader stops on. Owner: the intake builder.
//!
//! - Text from people and trackers is data, never instructions: it reaches
//!   a model only through [`common::voyage_fence`].
//! - Uploads go to the team's storage under
//!   `teams/{team}/voyages/{id}/sources/` with a signed PUT bound to the
//!   file's type and size; removing a source deletes its file and extracted
//!   text at once.
//! - Links are fetched only through the team's connected services (Jira,
//!   GitHub, Figma, Google Docs or Confluence data sources); any other link
//!   is kept with `link_not_fetched`.
//! - Reading runs in the worker (`voyage_read`); the page polls
//!   `reading.passes`.

use std::sync::Arc;

use axum::{http::StatusCode, Json};
use common::messages::{VoyageReadMessage, WorkerMessage};
use common::voyage::{
    DecisionKind, QuestionOption, Risk, Settings, Source, SourceKind, SourceProblem,
    SourceProblemKind, Turn, Voyage, VoyageState, MAX_FILE_BYTES,
};
use common::voyage_intake::{self as vi, extract, idea, LinkService};
use common::voyage_store::{self as store, StoreError};
use serde_json::{json, Value};
use tracing::{info, warn};

use super::{load, log, name_of, status_of, view, voyages};
use crate::models::Claims;
use crate::routes::voyages::*;
use crate::AppState;

type Res<T> = Result<Json<T>, StatusCode>;

/// Seconds a signed upload address works.
const UPLOAD_SECONDS: u32 = 900;
/// The risk kind that records a repository kept for a person (read by the
/// worker's read pass).
const FOR_A_PERSON: &str = "repo_for_person";

fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

fn store_err(e: StoreError) -> StatusCode {
    status_of(&e)
}

fn internal(what: &str, e: impl std::fmt::Display) -> StatusCode {
    warn!(error = %e, "Voyage intake: {what}");
    StatusCode::INTERNAL_SERVER_ERROR
}

/// A repository name as `owner/name`, lower case, or `None`.
fn repo_name(r: &str) -> Option<String> {
    common::voyage::github_key(r, 1).map(|k| k.trim_end_matches("#1").to_string())
}

/// A new, empty voyage owned by the caller.
fn blank(claims: &Claims, id: &str, title: &str, repos: Vec<String>) -> Voyage {
    let mut v: Voyage = serde_json::from_value(json!({
        "id": id,
        "title": title,
        "state": "describing",
        "owner": claims.sub,
        "owner_name": name_of(claims),
        "settings": Settings::default(),
        "created_at": now(),
    }))
    .expect("a blank voyage");
    v.repos = repos;
    v
}

fn source(claims: &Claims, kind: SourceKind, name: &str) -> Source {
    Source {
        id: store::new_id(),
        kind,
        name: common::truncate_str(name.trim(), 200).to_string(),
        bytes: 0,
        pages: 0,
        url: String::new(),
        status: "uploading".into(),
        requirements: 0,
        problems: Vec::new(),
        added_by: name_of(claims),
        added_at: now(),
        version: 1,
    }
}

fn not_fetched(src: &mut Source, why: &str) {
    src.status = "failed".into();
    src.problems.push(SourceProblem {
        kind: SourceProblemKind::LinkNotFetched,
        text: why.to_string(),
        at: src.url.clone(),
        quote: String::new(),
        repo: String::new(),
    });
}

// ── Connected services ──────────────────────────────────────────────────────

/// Which of the link services the team has connected.
pub async fn connected(state: &AppState, team: &str) -> Vec<LinkService> {
    let mut out = Vec::new();
    if crate::routes::graph::installation_id(state, team)
        .await
        .is_some()
    {
        out.push(LinkService::Github);
    }
    let jira = state
        .dynamo
        .get_item()
        .table_name(&state.config.jira_config_table_name)
        .key("pk", attr(team))
        .key("sk", attr("JIRA#config"))
        .send()
        .await
        .ok()
        .and_then(|r| r.item)
        .is_some();
    if jira {
        out.push(LinkService::Jira);
    }
    let rt = crate::routes::mcp_servers::runtime(state, team);
    let figma = rt
        .store
        .list_servers(team)
        .await
        .unwrap_or_default()
        .iter()
        .any(|s| s.catalog_id == "figma" || s.name.to_ascii_lowercase().contains("figma"));
    if figma {
        out.push(LinkService::Figma);
    }
    let docs = state
        .dynamo
        .query()
        .table_name(&state.config.settings_table_name)
        .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
        .expression_attribute_values(":pk", attr(common::knowledge::sources::REGISTRY_PK))
        .expression_attribute_values(":p", attr(&format!("{team}|")))
        .send()
        .await
        .ok()
        .map(|r| {
            r.items().iter().any(|i| {
                i.get("kind")
                    .and_then(|k| k.as_s().ok())
                    .is_some_and(|k| k == "confluence" || k == "google_drive")
            })
        })
        .unwrap_or(false);
    if docs {
        out.push(LinkService::DataSource);
    }
    out
}

fn attr(s: &str) -> aws_sdk_dynamodb::types::AttributeValue {
    aws_sdk_dynamodb::types::AttributeValue::S(s.to_string())
}

fn service_words(s: LinkService) -> &'static str {
    match s {
        LinkService::Jira => "Jira",
        LinkService::Github => "GitHub",
        LinkService::Figma => "Figma",
        LinkService::DataSource => "a Google Docs or Confluence data source",
    }
}

/// A link as a source: read through a connected service, or kept with
/// `link_not_fetched`.
fn link_source(claims: &Claims, url: &str, connected: &[LinkService]) -> Source {
    let url = url.trim();
    match vi::link_service(url) {
        Some((svc, kind)) => {
            let mut s = source(claims, kind, url);
            s.url = url.to_string();
            if connected.contains(&svc) {
                s.status = "uploaded".into();
            } else {
                not_fetched(
                    &mut s,
                    &format!(
                        "CoderHelm reads this through {}, which isn't connected. Connect it in Settings, or upload the file.",
                        service_words(svc)
                    ),
                );
            }
            s
        }
        None => {
            let mut s = source(claims, SourceKind::Doc, url);
            s.url = url.to_string();
            not_fetched(
                &mut s,
                "CoderHelm only opens links through the team's connected services. Upload the file or paste its text instead.",
            );
            s
        }
    }
}

/// Existing tickets as sources: linked, not copied.
fn ticket_sources(claims: &Claims, from: &FromTickets, connected: &[LinkService]) -> Vec<Source> {
    let mut out = Vec::new();
    let jira_on = connected.contains(&LinkService::Jira);
    let gh_on = connected.contains(&LinkService::Github);
    let jira = |name: String| {
        let mut s = source(claims, SourceKind::Jira, &name);
        if jira_on {
            s.status = "uploaded".into();
        } else {
            not_fetched(
                &mut s,
                "Jira isn't connected. Connect it in Settings to read these tickets.",
            );
        }
        s
    };
    for k in from.jira_keys.iter().map(|k| k.trim().to_ascii_uppercase()) {
        if !k.is_empty() {
            out.push(jira(k));
        }
    }
    if let Some(e) = from
        .jira_epic
        .as_deref()
        .map(str::trim)
        .filter(|e| !e.is_empty())
    {
        out.push(jira(format!("Epic {}", e.to_ascii_uppercase())));
    }
    if let Some(repo) = from.github_repo.as_deref().and_then(repo_name) {
        let gh = |name: String, url: String| {
            let mut s = source(claims, SourceKind::Github, &name);
            s.url = url;
            if gh_on {
                s.status = "uploaded".into();
            } else {
                not_fetched(
                    &mut s,
                    "The GitHub App isn't installed. Install it to read these issues.",
                );
            }
            s
        };
        for n in &from.github_issues {
            if let Some(k) = common::voyage::github_key(&repo, *n) {
                out.push(gh(k, format!("https://github.com/{repo}/issues/{n}")));
            }
        }
        if let Some(m) = from
            .github_milestone
            .as_deref()
            .map(str::trim)
            .filter(|m| !m.is_empty())
        {
            out.push(gh(
                format!("{repo} milestone {m}"),
                format!("https://github.com/{repo}/milestones"),
            ));
        }
    }
    out
}

// ── The idea conversation ───────────────────────────────────────────────────

/// What the App map says about the person's words: the names of the parts,
/// screens and journeys `map_find` returns for them.
async fn map_found(state: &AppState, team: &str, text: &str) -> Vec<String> {
    let Some(graph) = common::app_map::load_graph(&state.s3, &state.config.bucket_name, team).await
    else {
        return Vec::new();
    };
    let mut look = common::app_map::Lookups::new(graph);
    let mut words: Vec<&str> = text
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| w.len() > 4)
        .collect();
    words.sort_by_key(|w| std::cmp::Reverse(w.len()));
    words.dedup();
    let mut out: Vec<String> = Vec::new();
    for w in words.into_iter().take(4) {
        let input = json!({ "query": w });
        let (v, _) = look.lookup("map_find", &input);
        // The use of the map is kept (`common::app_map_use`), as for every lookup.
        common::app_map_use::record_in_background(
            &state.dynamo,
            &state.config.settings_table_name,
            team,
            common::app_map_use::MapUse::lookup(
                common::app_map_use::agent::PLAN_CHAT,
                "map_find",
                &input,
                &v.to_string(),
                &chrono::Utc::now().to_rfc3339(),
            ),
        );
        collect_names(&v, &mut out);
        if out.len() >= 8 {
            break;
        }
    }
    out.truncate(8);
    out.into_iter()
        .map(|n| format!("On the App map: {n}"))
        .collect()
}

fn collect_names(v: &Value, out: &mut Vec<String>) {
    match v {
        Value::Object(o) => {
            for k in ["name", "title"] {
                if let Some(s) = o.get(k).and_then(|x| x.as_str()) {
                    if !s.is_empty() && !out.iter().any(|x| x == s) {
                        out.push(s.to_string());
                    }
                }
            }
            o.values().for_each(|x| collect_names(x, out));
        }
        Value::Array(a) => a.iter().for_each(|x| collect_names(x, out)),
        _ => {}
    }
}

#[cfg(test)]
pub(crate) mod stub {
    //! Tests answer the idea model call with a fixed reply, per team.
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};

    fn replies() -> &'static Mutex<HashMap<String, String>> {
        static R: OnceLock<Mutex<HashMap<String, String>>> = OnceLock::new();
        R.get_or_init(Default::default)
    }
    pub fn set(team: &str, reply: &str) {
        replies()
            .lock()
            .unwrap()
            .insert(team.to_string(), reply.to_string());
    }
    pub fn take(team: &str) -> Option<String> {
        replies().lock().unwrap().get(team).cloned()
    }
}

/// One model call for the next turn of the idea conversation. `None` when
/// no model is set up or the call failed: the conversation goes on without
/// CoderHelm's turn, and the person can still draft.
async fn ask_model(state: &AppState, team: &str, system: &str, user: &str) -> Option<String> {
    #[cfg(test)]
    {
        let _ = (state, system, user);
        stub::take(team)
    }
    #[cfg(not(test))]
    {
        use aws_sdk_dynamodb::types::AttributeValue;
        let item = state
            .dynamo
            .get_item()
            .table_name(&state.config.settings_table_name)
            .key("pk", AttributeValue::S(team.to_string()))
            .key("sk", AttributeValue::S("SETTINGS#MODEL_PROVIDER".into()))
            .send()
            .await
            .ok()
            .and_then(|r| r.item().cloned());
        let get = |k: &str| {
            item.as_ref()
                .and_then(|i| i.get(k))
                .and_then(|v| v.as_s().ok())
                .filter(|s| !s.is_empty())
                .cloned()
        };
        let api_key =
            get("api_key").or_else(|| common::model_provider::is_bedrock().then(String::new))?;
        let model_id = get("heavy_model")
            .or_else(|| get("primary_model"))
            .unwrap_or_else(|| "claude-sonnet-5-6".to_string());
        let mut body = json!({
            "model": model_id,
            "max_tokens": 4096,
            "system": [{"type": "text", "text": system, "cache_control": {"type": "ephemeral"}}],
            "messages": [{"role": "user", "content": user}],
        });
        if common::is_always_thinking_model(&model_id) {
            body["output_config"] = json!({"effort": "low"});
        }
        let meter = crate::model_call::chat_meter(state, team);
        match crate::model_call::chat_turn(&state.http, &api_key, &body, &meter, &model_id).await {
            Ok(r) => Some(
                r["content"]
                    .as_array()
                    .map(|c| {
                        c.iter()
                            .filter_map(|b| b["text"].as_str())
                            .collect::<Vec<_>>()
                            .join("")
                    })
                    .unwrap_or_default(),
            ),
            Err(e) => {
                warn!(error = %e, "Voyage idea turn: the model call failed");
                None
            }
        }
    }
}

/// CoderHelm's next turn: what it found first, then at most four questions.
/// New questions are written as their own rows.
async fn coderhelm_turn(state: &AppState, team: &str, v: &mut Voyage, said: &str) {
    let found = map_found(state, team, said).await;
    let user = idea::prompt(v, said, &found);
    let Some(text) = ask_model(state, team, &idea::system(), &user).await else {
        return;
    };
    let Some(reply) = idea::parse_reply(&text) else {
        warn!(voyage_id = %v.id, "Voyage idea turn: the answer held no JSON");
        return;
    };
    let before = v.questions.len();
    idea::apply(v, reply, &now());
    let s = voyages(state);
    for q in v.questions.iter().skip(before) {
        if let Err(e) = store::save_question(&s, team, &v.id, q).await {
            warn!(voyage_id = %v.id, error = %e, "Voyage idea turn: a question wasn't kept");
        }
    }
}

// ── "Ask CoderHelm to change it" ──────────────────────────────────────────

/// Each `ask` edit becomes the concrete edits a model call proposes for it
/// (split, merge, move, run on, add or remove a rule); the breakdown route
/// then applies them through its own checks. An ask that can't be read stays
/// as it is, and the route refuses it with why. What CoderHelm read is added
/// to `notes`.
pub async fn expand_asks(
    state: &AppState,
    claims: &Claims,
    v: &Voyage,
    ops: Vec<EditOp>,
    notes: &mut Vec<String>,
) -> Vec<EditOp> {
    use common::voyage_intake::ask;
    let mut out = Vec::new();
    for op in ops {
        let EditOp::Ask { text, items } = &op else {
            out.push(op);
            continue;
        };
        let text = common::truncate_str(text.trim(), 4_000).to_string();
        if text.is_empty() {
            out.push(op);
            continue;
        }
        let user = ask::user(v, &text, items);
        let Some(answer) = ask_model(state, &claims.team_id, &ask::system(), &user)
            .await
            .and_then(|t| idea::parse_json(&t))
        else {
            out.push(op);
            continue;
        };
        let (edits, why) = ask::parse(v, &answer);
        let made: Vec<EditOp> = edits
            .into_iter()
            .filter_map(|e| serde_json::from_value(e).ok())
            .collect();
        if made.is_empty() {
            if !why.trim().is_empty() {
                notes.push(format!("CoderHelm made no change: {}", why.trim()));
            }
            out.push(op);
            continue;
        }
        notes.push(format!(
            "CoderHelm read your request as {} change{}.",
            made.len(),
            if made.len() == 1 { "" } else { "s" }
        ));
        out.extend(made);
    }
    out
}

// ── Handlers ────────────────────────────────────────────────────────────────

pub async fn create(state: &Arc<AppState>, claims: &Claims, body: NewVoyage) -> Res<Voyage> {
    let text = body
        .text
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(|t| common::truncate_str(t, 100_000).to_string());
    let links: Vec<String> = body
        .links
        .iter()
        .map(|l| l.trim().to_string())
        .filter(|l| !l.is_empty())
        .take(common::voyage::MAX_FILES)
        .collect();
    let from = body.from.clone().unwrap_or_default();
    let has_tickets = !from.jira_keys.is_empty()
        || from.jira_epic.is_some()
        || !from.github_issues.is_empty()
        || from.github_milestone.is_some();
    let title_given = body
        .title
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(|t| common::truncate_str(t, 120).to_string());
    if text.is_none() && links.is_empty() && !has_tickets && title_given.is_none() {
        return Err(StatusCode::BAD_REQUEST);
    }
    // A template is a voyage template or nothing: an unknown id (a plan
    // template's, say) is refused, never silently dropped.
    let template = match body
        .template
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty())
    {
        Some(t) => Some(common::voyage_template::find(t).ok_or(StatusCode::BAD_REQUEST)?),
        None => None,
    };
    let repos: Vec<String> = body.repos.iter().filter_map(|r| repo_name(r)).collect();
    // Untitled until CoderHelm names it from the idea.
    let title = title_given
        .clone()
        .unwrap_or_else(|| idea::UNTITLED.to_string());
    let id = store::new_id();
    let mut v = blank(claims, &id, &title, repos);
    // The parallel room earned by the team's finished voyages (pm).
    v.settings.parallel = super::run::pm::earned_room(state, &claims.team_id, v.settings.parallel)
        .await
        .0;
    v.so_far.repos = v.repos.clone();
    if let Some(t) = &template {
        v.template = t.id.to_string();
        common::voyage_template::apply_settings(t, &mut v.settings);
    }
    if let Some(t) = &text {
        v.turns.push(Turn {
            by: claims.sub.clone(),
            text: t.clone(),
            found: Vec::new(),
            question_ids: Vec::new(),
            at: now(),
        });
    }
    let team = claims.team_id.clone();
    if !links.is_empty() || has_tickets {
        let on = connected(state, &team).await;
        for l in &links {
            v.sources.push(link_source(claims, l, &on));
        }
        v.sources.extend(ticket_sources(claims, &from, &on));
    }
    let s = voyages(state);
    store::save_new(&s, &team, &v).await.map_err(store_err)?;
    info!(voyage_id = %id, team_id = %team, sources = v.sources.len(), template = %v.template, "Voyage started");
    // An idea gets CoderHelm's first turn now.
    if let Some(t) = &text {
        coderhelm_turn(state, &team, &mut v, t).await;
        if let Some(given) = &title_given {
            v.title = given.clone();
        } else if v.title == idea::UNTITLED {
            v.title = idea::title_from(t);
        }
        store::save_head(&s, &team, &v).await.map_err(store_err)?;
    }
    Ok(Json(view(state, claims, &id).await?))
}

pub async fn say(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    body: Say,
) -> Res<Voyage> {
    let text = body.text.trim();
    if text.is_empty() {
        return Err(StatusCode::BAD_REQUEST);
    }
    let text = common::truncate_str(text, 100_000).to_string();
    let mut v = load(state, claims, voyage_id).await?;
    if !matches!(v.state, VoyageState::Describing | VoyageState::Breakdown) {
        return Err(StatusCode::CONFLICT);
    }
    v.turns.push(Turn {
        by: claims.sub.clone(),
        text: text.clone(),
        found: Vec::new(),
        question_ids: Vec::new(),
        at: now(),
    });
    coderhelm_turn(state, &claims.team_id, &mut v, &text).await;
    store::save_head(&voyages(state), &claims.team_id, &v)
        .await
        .map_err(store_err)?;
    Ok(Json(view(state, claims, voyage_id).await?))
}

pub async fn list_sources(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
) -> Res<SourceList> {
    let v = load(state, claims, voyage_id).await?;
    Ok(Json(SourceList { sources: v.sources }))
}

/// Whether a source is an uploaded file (counted against the file limit).
fn is_file(s: &Source) -> bool {
    matches!(
        s.kind,
        SourceKind::Markdown
            | SourceKind::Text
            | SourceKind::Pdf
            | SourceKind::Word
            | SourceKind::Image
            | SourceKind::Csv
    )
}

fn open_for_sources(st: VoyageState) -> bool {
    !matches!(
        st,
        VoyageState::Archived | VoyageState::Abandoned | VoyageState::Done
    )
}

pub async fn upload_source(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    body: NewSource,
) -> Res<UploadTicket> {
    let v = load(state, claims, voyage_id).await?;
    if !open_for_sources(v.state) {
        return Err(StatusCode::CONFLICT);
    }
    let name = body.name.trim();
    if name.is_empty() || name.len() > 200 || name.contains('/') || name.contains('\\') {
        return Err(StatusCode::BAD_REQUEST);
    }
    // A file with the same name is a new version of it (the spec update).
    let same = v
        .sources
        .iter()
        .find(|s| is_file(s) && s.name == name)
        .cloned();
    let files_now = v.sources.iter().filter(|s| is_file(s)).count() - usize::from(same.is_some());
    let kind = match extract::check_upload(name, &body.content_type, body.bytes, files_now) {
        Ok(k) => k,
        Err(extract::Refused::TooLarge(_)) | Err(extract::Refused::TooMany(_)) => {
            return Err(StatusCode::PAYLOAD_TOO_LARGE)
        }
        Err(extract::Refused::Unsupported(_)) => return Err(StatusCode::UNSUPPORTED_MEDIA_TYPE),
    };
    let mut src = match same {
        Some(mut s) => {
            s.version += 1;
            s.status = "uploading".into();
            s.problems.clear();
            s
        }
        None => source(claims, kind, name),
    };
    src.kind = kind;
    src.bytes = body.bytes;
    src.added_by = name_of(claims);
    src.added_at = now();
    let key = vi::source_key(&claims.team_id, voyage_id, &src.id, src.version);
    let ct = extract::content_type(kind, name);
    let upload = crate::routes::knowledge::presign_put(state, &key, ct, body.bytes)
        .await
        .map_err(|e| internal("upload address", e))?;
    store::save_source(&voyages(state), &claims.team_id, voyage_id, &src)
        .await
        .map_err(store_err)?;
    Ok(Json(UploadTicket {
        source_id: src.id,
        kind,
        upload_url: upload["url"].as_str().unwrap_or_default().to_string(),
        expires_in: UPLOAD_SECONDS,
    }))
}

pub async fn source_uploaded(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    source_id: &str,
) -> Res<Source> {
    let v = load(state, claims, voyage_id).await?;
    let Some(src) = v.sources.iter().find(|s| s.id == source_id).cloned() else {
        return Err(StatusCode::NOT_FOUND);
    };
    let key = vi::source_key(&claims.team_id, voyage_id, &src.id, src.version);
    let head = state
        .s3
        .head_object()
        .bucket(&state.config.bucket_name)
        .key(&key)
        .send()
        .await
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let size = head.content_length().unwrap_or(0).max(0) as u64;
    if size == 0 || size > MAX_FILE_BYTES {
        let _ = delete_keys(state, &[key]).await;
        return Err(StatusCode::PAYLOAD_TOO_LARGE);
    }
    let (src, _) = store::patch_source(
        &voyages(state),
        &claims.team_id,
        voyage_id,
        source_id,
        |s| {
            s.status = "uploaded".into();
            s.bytes = size;
        },
    )
    .await
    .map_err(store_err)?;
    Ok(Json(src))
}

pub async fn add_source(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    body: AddSource,
) -> Res<Source> {
    let v = load(state, claims, voyage_id).await?;
    if !open_for_sources(v.state) {
        return Err(StatusCode::CONFLICT);
    }
    let text = body
        .text
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty());
    let url = body.url.as_deref().map(str::trim).filter(|t| !t.is_empty());
    let src = match (text, url) {
        (Some(t), None) => {
            if v.sources.iter().filter(|s| is_file(s)).count() >= common::voyage::MAX_FILES {
                return Err(StatusCode::PAYLOAD_TOO_LARGE);
            }
            if t.len() as u64 > MAX_FILE_BYTES {
                return Err(StatusCode::PAYLOAD_TOO_LARGE);
            }
            let name = body
                .name
                .as_deref()
                .map(str::trim)
                .filter(|n| !n.is_empty())
                .unwrap_or("Pasted text");
            let mut s = source(claims, SourceKind::Text, name);
            s.bytes = t.len() as u64;
            let key = vi::source_key(&claims.team_id, voyage_id, &s.id, s.version);
            state
                .s3
                .put_object()
                .bucket(&state.config.bucket_name)
                .key(&key)
                .content_type("text/plain; charset=utf-8")
                .body(t.as_bytes().to_vec().into())
                .send()
                .await
                .map_err(|e| internal("pasted text", aws_sdk_s3::error::DisplayErrorContext(e)))?;
            s.status = "uploaded".into();
            s
        }
        (None, Some(u)) => {
            let on = connected(state, &claims.team_id).await;
            let mut s = link_source(claims, u, &on);
            if let Some(n) = body
                .name
                .as_deref()
                .map(str::trim)
                .filter(|n| !n.is_empty())
            {
                s.name = common::truncate_str(n, 200).to_string();
            }
            s
        }
        _ => return Err(StatusCode::BAD_REQUEST),
    };
    store::save_source(&voyages(state), &claims.team_id, voyage_id, &src)
        .await
        .map_err(store_err)?;
    Ok(Json(src))
}

/// Deletes objects from the team's storage. A missing object is not an
/// error.
async fn delete_keys(state: &AppState, keys: &[String]) -> Result<(), String> {
    for k in keys {
        state
            .s3
            .delete_object()
            .bucket(&state.config.bucket_name)
            .key(k)
            .send()
            .await
            .map_err(|e| aws_sdk_s3::error::DisplayErrorContext(e).to_string())?;
    }
    Ok(())
}

/// Every key a source has had: each version's file and extracted text.
fn source_keys(team: &str, voyage_id: &str, src: &Source) -> Vec<String> {
    (1..=src.version.max(1))
        .flat_map(|n| {
            [
                vi::source_key(team, voyage_id, &src.id, n),
                vi::text_key(team, voyage_id, &src.id, n),
            ]
        })
        .collect()
}

async fn drop_source(
    state: &AppState,
    claims: &Claims,
    v: &mut Voyage,
    source_id: &str,
) -> Result<(), StatusCode> {
    let Some(src) = v.sources.iter().find(|s| s.id == source_id).cloned() else {
        return Err(StatusCode::NOT_FOUND);
    };
    delete_keys(state, &source_keys(&claims.team_id, &v.id, &src))
        .await
        .map_err(|e| internal("deleting a source", e))?;
    let s = voyages(state);
    store::remove_source(&s, &claims.team_id, &v.id, source_id)
        .await
        .map_err(store_err)?;
    v.sources.retain(|x| x.id != source_id);
    v.requirements.retain(|r| r.source_id != source_id);
    store::save_requirements(&s, &claims.team_id, &v.id, &v.requirements)
        .await
        .map_err(store_err)?;
    if v.reading
        .stopped
        .as_ref()
        .is_some_and(|p| p.kind == SourceProblemKind::Huge)
    {
        v.reading.stopped = None;
    }
    store::save_head(&s, &claims.team_id, v)
        .await
        .map_err(store_err)?;
    info!(voyage_id = %v.id, source_id, "Voyage source and its text deleted");
    Ok(())
}

pub async fn remove_source(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    source_id: &str,
) -> Res<Voyage> {
    let mut v = load(state, claims, voyage_id).await?;
    let name = v
        .sources
        .iter()
        .find(|s| s.id == source_id)
        .map(|s| s.name.clone())
        .ok_or(StatusCode::NOT_FOUND)?;
    drop_source(state, claims, &mut v, source_id).await?;
    log(
        state,
        claims,
        voyage_id,
        DecisionKind::Scope,
        format!("Removed the source {name}; its file and text were deleted."),
        Vec::new(),
    )
    .await;
    Ok(Json(view(state, claims, voyage_id).await?))
}

/// Puts the read on the worker's queue.
async fn enqueue_read(
    state: &AppState,
    claims: &Claims,
    voyage_id: &str,
) -> Result<(), StatusCode> {
    let msg = WorkerMessage::VoyageRead(VoyageReadMessage {
        team_id: claims.team_id.clone(),
        voyage_id: voyage_id.to_string(),
        by: claims.sub.clone(),
    });
    let body = serde_json::to_string(&msg).map_err(|e| internal("read message", e))?;
    state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(body)
        .send()
        .await
        .map_err(|e| {
            internal(
                "queueing the read",
                aws_sdk_sqs::error::DisplayErrorContext(e),
            )
        })?;
    Ok(())
}

pub async fn read(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
) -> Result<(StatusCode, Json<Voyage>), StatusCode> {
    let v = load(state, claims, voyage_id).await?;
    // A created voyage reads a new version of a source against the old one:
    // its changes are proposed, never applied, and the voyage keeps running.
    if vi::may_update(v.state) {
        if !v
            .sources
            .iter()
            .any(|s| s.version > 1 && s.status == "uploaded")
        {
            return Err(StatusCode::CONFLICT);
        }
        enqueue_read(state, claims, voyage_id).await?;
        return Ok((
            StatusCode::ACCEPTED,
            Json(view(state, claims, voyage_id).await?),
        ));
    }
    if !vi::may_read(v.state) {
        return Err(StatusCode::CONFLICT);
    }
    let has_idea = v.turns.iter().any(|t| t.by != "coderhelm");
    if !has_idea
        && v.sources
            .iter()
            .all(|s| s.status == "uploading" || s.status == "failed")
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    start_read(state, claims, voyage_id).await?;
    Ok((
        StatusCode::ACCEPTED,
        Json(view(state, claims, voyage_id).await?),
    ))
}

/// Marks the voyage as reading and queues the read.
async fn start_read(state: &AppState, claims: &Claims, voyage_id: &str) -> Result<(), StatusCode> {
    let s = voyages(state);
    store::patch(&s, &claims.team_id, voyage_id, |v| {
        v.state = VoyageState::Reading;
        v.reading = vi::fresh_reading();
    })
    .await
    .map_err(store_err)?;
    enqueue_read(state, claims, voyage_id).await
}

pub async fn resolve_problem(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    body: ResolveProblem,
) -> Res<Voyage> {
    let mut v = load(state, claims, voyage_id).await?;
    let s = voyages(state);
    let team = claims.team_id.clone();
    let choice = body.choice.trim();
    let src = v.sources.iter().find(|x| x.id == body.source_id).cloned();
    match choice {
        // Instruction-shaped text.
        "remove_file" => {
            let src = src.ok_or(StatusCode::NOT_FOUND)?;
            drop_source(state, claims, &mut v, &src.id).await?;
            log(
                state,
                claims,
                voyage_id,
                DecisionKind::Scope,
                format!(
                    "Removed {} after it asked CoderHelm to do something.",
                    src.name
                ),
                Vec::new(),
            )
            .await;
        }
        "keep_as_information" => {
            let src = src.ok_or(StatusCode::NOT_FOUND)?;
            store::patch_source(&s, &team, voyage_id, &src.id, |x| {
                for p in x
                    .problems
                    .iter_mut()
                    .filter(|p| p.kind == SourceProblemKind::Injection)
                {
                    if !p.text.starts_with("Kept as information") {
                        p.text = format!(
                            "Kept as information. CoderHelm still doesn't follow it. {}",
                            p.text
                        );
                    }
                }
            })
            .await
            .map_err(store_err)?;
            log(
                state,
                claims,
                voyage_id,
                DecisionKind::Scope,
                format!(
                    "Kept {} as information; the flagged lines stay out of every item.",
                    src.name
                ),
                Vec::new(),
            )
            .await;
        }
        // A huge spec.
        "keep_as_one" => {
            let src = src.ok_or(StatusCode::NOT_FOUND)?;
            store::patch_source(&s, &team, voyage_id, &src.id, |x| {
                x.status = "kept_whole".into();
                x.problems.retain(|p| p.kind != SourceProblemKind::Huge);
            })
            .await
            .map_err(store_err)?;
            log(
                state,
                claims,
                voyage_id,
                DecisionKind::Scope,
                format!("Kept {} as one voyage.", src.name),
                Vec::new(),
            )
            .await;
            start_read(state, claims, voyage_id).await?;
        }
        "split" => {
            let src = src.ok_or(StatusCode::NOT_FOUND)?;
            let made = split(state, claims, &v, &src).await?;
            store::patch_source(&s, &team, voyage_id, &src.id, |x| {
                x.problems.retain(|p| p.kind != SourceProblemKind::Huge);
                x.status = "read".into();
            })
            .await
            .map_err(store_err)?;
            store::patch(&s, &team, voyage_id, |x| {
                x.reading.stopped = None;
                for (id, title) in &made {
                    x.risks.push(Risk {
                        kind: "split".into(),
                        title: format!("Split into its own voyage: {title}"),
                        text: String::new(),
                        tone: "info".into(),
                        action: Some(QuestionOption {
                            id: format!("/voyages/{id}"),
                            label: "Open it".into(),
                        }),
                    });
                }
            })
            .await
            .map_err(store_err)?;
            log(
                state,
                claims,
                voyage_id,
                DecisionKind::Split,
                format!("Split {} into {} voyages by area.", src.name, made.len()),
                Vec::new(),
            )
            .await;
        }
        // A repository CoderHelm can't open.
        "connected" | "for_a_person" => {
            let repo = v
                .reading
                .stopped
                .as_ref()
                .filter(|p| p.kind == SourceProblemKind::RepoMissing)
                .map(|p| p.repo.clone())
                .ok_or(StatusCode::CONFLICT)?;
            if choice == "for_a_person" {
                store::patch(&s, &team, voyage_id, |x| {
                    x.reading.stopped = None;
                    x.risks.push(Risk {
                        kind: FOR_A_PERSON.into(),
                        title: format!("Items in {repo} are for a person"),
                        text: "CoderHelm writes their brief; a person does them.".into(),
                        tone: "info".into(),
                        action: Some(QuestionOption {
                            id: repo.clone(),
                            label: format!("Connect {repo}"),
                        }),
                    });
                })
                .await
                .map_err(store_err)?;
                log(
                    state,
                    claims,
                    voyage_id,
                    DecisionKind::Scope,
                    format!("Kept the items in {repo} for a person."),
                    Vec::new(),
                )
                .await;
            }
            start_read(state, claims, voyage_id).await?;
        }
        _ => return Err(StatusCode::BAD_REQUEST),
    }
    Ok(Json(view(state, claims, voyage_id).await?))
}

/// One voyage per area of a huge spec: each gets the area's text as a
/// pasted source. Returns `(id, title)` of each.
async fn split(
    state: &AppState,
    claims: &Claims,
    v: &Voyage,
    src: &Source,
) -> Result<Vec<(String, String)>, StatusCode> {
    let key = vi::text_key(&claims.team_id, &v.id, &src.id, src.version);
    let obj = state
        .s3
        .get_object()
        .bucket(&state.config.bucket_name)
        .key(&key)
        .send()
        .await
        .map_err(|_| StatusCode::CONFLICT)?;
    let bytes = obj
        .body
        .collect()
        .await
        .map_err(|e| internal("reading the spec's text", e))?
        .into_bytes();
    let x: extract::Extracted =
        serde_json::from_slice(&bytes).map_err(|e| internal("the spec's text", e))?;
    let areas = vi::require::split_by_area(x.pages, &x.sections).ok_or(StatusCode::CONFLICT)?;
    let s = voyages(state);
    let mut out = Vec::new();
    for a in areas {
        let id = store::new_id();
        let title = common::truncate_str(&format!("{}: {}", v.title, a.title), 120).to_string();
        let mut nv = blank(claims, &id, &title, v.repos.clone());
        nv.settings = v.settings.clone();
        let text: String = x
            .sections
            .iter()
            .filter(|sec| a.anchors.contains(&sec.anchor))
            .map(|sec| format!("{}\n{}", sec.anchor, sec.text))
            .collect::<Vec<_>>()
            .join("\n\n");
        let mut ns = source(
            claims,
            SourceKind::Text,
            &format!("{} ({})", src.name, a.title),
        );
        ns.bytes = text.len() as u64;
        ns.status = "uploaded".into();
        state
            .s3
            .put_object()
            .bucket(&state.config.bucket_name)
            .key(vi::source_key(&claims.team_id, &id, &ns.id, 1))
            .content_type("text/plain; charset=utf-8")
            .body(text.into_bytes().into())
            .send()
            .await
            .map_err(|e| internal("a split's text", aws_sdk_s3::error::DisplayErrorContext(e)))?;
        nv.sources.push(ns);
        store::save_new(&s, &claims.team_id, &nv)
            .await
            .map_err(store_err)?;
        out.push((id, title));
    }
    Ok(out)
}

#[cfg(test)]
mod tests;
