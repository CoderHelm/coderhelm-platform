//! Talking to a run (`common::steer`): `POST /api/runs/:run_id/messages`
//! sends it a message, `GET /api/runs/:run_id/messages` reads the
//! conversation and the run's progress since a time. The run page, the
//! runner's `coderhelm say` and `coderhelm attach` (through
//! `local_runs::steer`) and the MCP tools `message_run` and `run_progress`
//! all come here, so every surface is one path.
//!
//! Sending:
//!
//! 1. checks the person may start work (members and up, as Retry), the
//!    text, and where the run is ([`common::steer::route_for`]); a run that
//!    another run continued sends the message on to that run;
//! 2. keeps the message on the run, in order, and writes one line in the
//!    team's audit log (`run_message`, never the words);
//! 3. a working run reads it at its next step (the cloud worker's tool loop,
//!    or the machine's runner with its lease); a run whose pull request is
//!    open starts a feedback round on it, the round a PR comment starts; a
//!    run that ended with nothing to work on starts its ticket again as
//!    Retry does, taking up its plan and branch when Retry would, with the
//!    message as the person's direction.
//!
//! A message is direction, never permission: nothing here changes a gate,
//! a rule or a permission of the run.

use std::collections::HashMap;
use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    Extension, Json,
};
use common::run_ending::EndWrite;
use common::steer::{self, Message, Route, Source};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tracing::{error, info, warn};

use crate::models::{Claims, FeedbackMessage, WorkerMessage};
use crate::AppState;

type Item = HashMap<String, AttributeValue>;
pub type Refusal = (StatusCode, Json<Value>);

/// The audit log's word.
pub const AUDIT_ACTION: &str = "run_message";

/// A message to a run.
#[derive(Debug, Deserialize, utoipa::ToSchema)]
pub struct Say {
    /// What CoderHelm should do, in plain words. At most 4000 characters.
    #[schema(example = "Don't touch the migration; use the existing parse_postcode helper.")]
    pub text: String,
    /// Where it was written: `page`, `cli`, `mcp` or `api` (default).
    #[serde(default)]
    pub source: Option<String>,
}

/// What sending did.
#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct Said {
    /// The run that keeps the message (the one asked, or the run that
    /// continued it).
    #[schema(example = "01JB8X6F4M2C9QZ3T7V5W1K0HA")]
    pub run_id: String,
    /// `live`: the working run reads it at its next step. `fix_round`: a
    /// round on the run's pull request starts with it. `retry`: the ticket
    /// starts again with it, as `followup_run_id`.
    #[schema(example = "live")]
    pub route: String,
    /// The run that goes on with it, for `retry`.
    #[serde(skip_serializing_if = "String::is_empty")]
    #[schema(example = "")]
    pub followup_run_id: String,
    /// What happens next, in one sentence.
    #[schema(example = "CoderHelm reads it at its next step and replies here.")]
    pub said: String,
    /// The message as the run keeps it.
    pub message: Message,
}

/// `?after=` for the conversation.
#[derive(Debug, Default, Deserialize)]
pub struct After {
    /// Only what happened after this time (RFC 3339).
    #[serde(default)]
    pub after: Option<String>,
}

/// One line of the run's progress.
#[derive(Debug, Clone, Serialize, utoipa::ToSchema)]
pub struct Note {
    /// When the run wrote it (RFC 3339, UTC, milliseconds).
    #[schema(example = "2026-12-18T15:04:09.000Z")]
    pub at: String,
    /// The note's first line.
    #[schema(example = "Editing src/address/Form.tsx")]
    pub text: String,
}

/// A run's conversation and progress.
#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct Conversation {
    /// The run's id.
    #[schema(example = "01JB8X6F4M2C9QZ3T7V5W1K0HA")]
    pub run_id: String,
    /// The run's status (`running`, `completed`, ...).
    #[schema(example = "running")]
    pub status: String,
    /// The step it is in (`implement`, `feedback`, ...).
    #[schema(example = "implement")]
    pub step: String,
    /// The ticket's key or number.
    #[schema(example = "WEB-42")]
    pub ticket: String,
    /// The ticket's title.
    #[schema(example = "Keep the postcode on the address form")]
    pub title: String,
    /// The repository, `owner/name`.
    #[schema(example = "acme/web")]
    pub repo: String,
    /// The run's pull request, when it opened one.
    #[serde(skip_serializing_if = "String::is_empty")]
    #[schema(example = "https://github.com/acme/web/pull/318")]
    pub pr_url: String,
    /// The run that continued this one, when there is one.
    #[serde(skip_serializing_if = "String::is_empty")]
    #[schema(example = "")]
    pub continued_run_id: String,
    /// Whether the run still works (a message is read live).
    #[schema(example = true)]
    pub working: bool,
    /// Every message, oldest first.
    pub messages: Vec<Message>,
    /// Progress notes after `after` (all kept ones without it), oldest first.
    pub notes: Vec<Note>,
    /// The newest time in this answer: the next `after`.
    #[schema(example = "2026-12-18T15:04:09.000Z")]
    pub cursor: String,
}

pub fn refuse(status: StatusCode, message: &str) -> Refusal {
    (
        status,
        Json(json!({ "error": message, "code": crate::openapi::default_code(status) })),
    )
}

fn s(item: &Item, key: &str) -> String {
    item.get(key)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

fn n(item: &Item, key: &str) -> u64 {
    item.get(key)
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse().ok())
        .unwrap_or(0)
}

fn attr(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

pub(super) async fn read_run(state: &AppState, team: &str, run_id: &str) -> Result<Item, Refusal> {
    if run_id.is_empty() || run_id.len() > 64 {
        return Err(refuse(
            StatusCode::NOT_FOUND,
            "No run with this id in the team.",
        ));
    }
    state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr(team))
        .key("run_id", attr(run_id))
        .consistent_read(true)
        .send()
        .await
        .map_err(|e| {
            error!(run_id, error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "messages: could not read the run");
            refuse(
                StatusCode::INTERNAL_SERVER_ERROR,
                "The run couldn't be read. Try again.",
            )
        })?
        .item
        .ok_or_else(|| refuse(StatusCode::NOT_FOUND, "No run with this id in the team."))
}

/// POST /api/runs/:run_id/messages — tell a run something.
#[utoipa::path(
    post,
    path = "/api/runs/{run_id}/messages",
    tag = "Runs",
    operation_id = "messageRun",
    summary = "Send a run a message",
    description = "Tells a run what to do differently, in plain words. A working run reads it at \
        its next step and goes on from there without starting again; a finished run whose pull \
        request is open starts a round on that pull request with it; a run that ended with \
        nothing to work on starts its ticket again with it, as Retry does. The message never \
        changes a permission, a rule or a check of the run. Members and up.",
    params(("run_id" = String, Path, description = "The run's id.", example = "01JB8X6F4M2C9QZ3T7V5W1K0HA")),
    request_body = Say,
    responses(
        (status = 200, description = "Where the message went.", body = Said),
        (status = 400, description = "No text, or text too long.", body = crate::openapi::ErrorBody),
        (status = 403, description = "Viewers can't send runs messages.", body = crate::openapi::ErrorBody),
        (status = 404, description = "No run with this id in the team.", body = crate::openapi::ErrorBody),
        (status = 409, description = "The run can't take a message (archived, or it holds the most messages a run keeps).", body = crate::openapi::ErrorBody),
        (status = 429, description = "The team's token limit is reached, so no round can start.", body = crate::openapi::ErrorBody),
    ),
    security(("api_key" = ["runs"])),
)]
pub async fn post_message(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    chat: Option<Extension<super::chat_apps::caller::ChatCaller>>,
    Path(run_id): Path<String>,
    Json(body): Json<Say>,
) -> Result<Json<Said>, Refusal> {
    // Members and up, as Retry (checked again in `say`).
    claims.require_role(1).map_err(|code| {
        refuse(
            code,
            "Only members can send a run a message. Ask an admin for member access.",
        )
    })?;
    let source = body
        .source
        .as_deref()
        .and_then(Source::parse)
        .unwrap_or(Source::Api);
    // A chat's own key comes with the gateway's request, never from a body.
    let (source, key) = match chat {
        Some(Extension(c)) => (c.source, c.key),
        None => (source, String::new()),
    };
    say_once(&state, &claims, &run_id, &body.text, source, &key)
        .await
        .map(Json)
}

/// GET /api/runs/:run_id/messages — the run's conversation and progress.
#[utoipa::path(
    get,
    path = "/api/runs/{run_id}/messages",
    tag = "Runs",
    operation_id = "runConversation",
    summary = "A run's conversation and progress",
    description = "Every message people sent the run, with when and how it read each one and \
        its reply, and the run's progress notes after `after`. Poll with the answer's `cursor` \
        as the next `after` to follow a run live.",
    params(
        ("run_id" = String, Path, description = "The run's id."),
        ("after" = Option<String>, Query, description = "Only progress after this time (RFC 3339).")
    ),
    responses(
        (status = 200, description = "The conversation.", body = Conversation),
        (status = 404, description = "No run with this id in the team.", body = crate::openapi::ErrorBody),
    ),
    security(("api_key" = ["view"])),
)]
pub async fn get_messages(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(run_id): Path<String>,
    Query(q): Query<After>,
) -> Result<Json<Conversation>, Refusal> {
    conversation(&state, &claims.team_id, &run_id, q.after.as_deref())
        .await
        .map(Json)
}

/// A run's conversation, read for anyone on its team.
pub async fn conversation(
    state: &AppState,
    team: &str,
    run_id: &str,
    after: Option<&str>,
) -> Result<Conversation, Refusal> {
    let item = read_run(state, team, run_id).await?;
    Ok(conversation_of(run_id, &item, after))
}

/// The conversation from a run record (pure).
pub fn conversation_of(run_id: &str, item: &Item, after: Option<&str>) -> Conversation {
    let after = after
        .and_then(super::run_activity::norm)
        .unwrap_or_default();
    let mut notes: Vec<Note> = item
        .get("progress_notes")
        .and_then(|v| v.as_l().ok())
        .map(|l| {
            l.iter()
                .filter_map(|v| v.as_m().ok())
                .filter_map(|m| {
                    let at = m.get("timestamp")?.as_s().ok()?;
                    let text = m.get("message")?.as_s().ok()?;
                    let norm = super::run_activity::norm(at)?;
                    (norm > after).then(|| Note {
                        at: norm,
                        text: text.lines().next().unwrap_or("").trim().to_string(),
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    notes.sort_by(|a, b| a.at.cmp(&b.at));
    let mut messages = steer::of_item(item);
    messages.retain(|m| !m.is_own() && !m.is_quiet());
    messages.iter_mut().for_each(|m| m.key.clear());
    let mut cursor = after.clone();
    for t in notes
        .iter()
        .map(|n| n.at.clone())
        .chain(
            messages
                .iter()
                .filter_map(|m| super::run_activity::norm(&m.at)),
        )
        .chain(
            messages
                .iter()
                .filter_map(|m| super::run_activity::norm(&m.picked_at)),
        )
    {
        if t > cursor {
            cursor = t;
        }
    }
    let status = s(item, "status");
    let working = matches!(steer::route_for(&status, 0), Ok(Route::Live));
    Conversation {
        run_id: run_id.to_string(),
        status,
        step: s(item, "current_pass"),
        ticket: s(item, "ticket_id"),
        title: s(item, "title"),
        repo: s(item, "repo"),
        pr_url: s(item, "pr_url"),
        continued_run_id: s(item, "continued_run_id"),
        working,
        messages,
        notes,
        cursor,
    }
}

/// The longest key a sender gives a message.
const KEY_CHARS: usize = 64;

/// The answer about a message the run has already ([`steer::sent_before`]).
fn had(run_id: String, mut message: Message) -> Said {
    message.key.clear();
    Said {
        run_id,
        route: message.route.clone(),
        followup_run_id: message.followup_run.clone(),
        said: "CoderHelm has this message already. It wasn't sent again.".into(),
        message,
    }
}

/// The handler's work, for every surface: the run page, the runner's
/// routes, the MCP tools and the chats. `key` is the sender's own for the
/// message, or empty: sent again with the same key and words, it is the
/// message the run has, and nothing starts.
pub async fn say_once(
    state: &AppState,
    claims: &Claims,
    run_id: &str,
    text: &str,
    source: Source,
    key: &str,
) -> Result<Said, Refusal> {
    claims.require_role(1).map_err(|code| {
        refuse(
            code,
            "Only members can send a run a message. Ask an admin for member access.",
        )
    })?;
    let text = steer::check_text(text).map_err(|e| refuse(StatusCode::BAD_REQUEST, &e))?;
    let mut run_id = run_id.to_string();
    if key.len() > KEY_CHARS || !key.is_ascii() {
        return Err(refuse(
            StatusCode::BAD_REQUEST,
            "A message's key is at most 64 plain letters, digits and signs.",
        ));
    }
    let mut item = read_run(state, &claims.team_id, &run_id).await?;
    let mut message = Message::new(&claims.sub, "", source, &text, Route::Live);
    message.key = key.to_string();
    let mine = message.clone();
    let before = |i: &Item| steer::sent_before(&steer::of_item(i), &mine).cloned();
    let continued = |i: &Item| s(i, "status") == common::run_status::RETRIED;
    // A run another run continued: the message goes on to that run (a
    // chain is followed a few links at most).
    for _ in 0..3 {
        let next = s(&item, "continued_run_id");
        if !continued(&item) || next.is_empty() {
            break;
        }
        if let Some(m) = before(&item).filter(|m| !m.unstarted()) {
            return Ok(had(run_id, m));
        }
        item = read_run(state, &claims.team_id, &next).await?;
        run_id = next;
    }
    let status = s(&item, "status");
    let pr_number = n(&item, "pr_number");
    let to = steer::route_for(&status, pr_number);
    // Kept, but what it asked for never started, or the run ended before
    // its agent took it: that is what sending it again is for.
    let kept = before(&item);
    if let Some(m) = &kept {
        let works = matches!(to, Ok(Route::Live));
        // Its own round may be starting, or the run works on something else.
        if m.unstarted() && works {
            return Err(refuse(
                StatusCode::SERVICE_UNAVAILABLE,
                "The run has your message. Whether it works on it isn't known yet: send it again in a moment.",
            ));
        }
        let begun = !m.unstarted() && (continued(&item) || !m.waiting());
        if begun || works {
            return Ok(had(run_id, m.clone()));
        }
    }
    let route = to.map_err(|e| refuse(StatusCode::CONFLICT, &e))?;
    if route != Route::Live
        && super::github_webhook::check_run_budget(state, &claims.team_id)
            .await
            .is_some()
    {
        return Err(refuse(
            StatusCode::TOO_MANY_REQUESTS,
            "The monthly token limit is reached, so no new round can start. Send it again when the limit is raised or the month is over.",
        ));
    }

    let profile = super::run_close::profile_name(state, claims).await;
    let person = super::run_close::closer(claims, profile.as_deref());
    message.by_name.clone_from(&person.name);
    message.route = route.as_str().to_string();
    let again = kept.is_some();
    let table = &state.config.runs_table_name;
    let there = match kept {
        Some(m) => {
            let (db, run) = (
                (&state.dynamo, table.as_str()),
                (&*claims.team_id, &*run_id),
            );
            let asked = steer::ask_again(db, run, &m, route).await;
            asked.map(|(m, begins)| {
                message = m.clone();
                (!begins).then_some(m)
            })
        }
        None => steer::append_once(&state.dynamo, table, &claims.team_id, &run_id, &message).await,
    };
    let there = there.map_err(|e| match e {
        steer::AppendError::NoRun => {
            refuse(StatusCode::NOT_FOUND, "No run with this id in the team.")
        }
        steer::AppendError::Full => refuse(
            StatusCode::CONFLICT,
            "This run holds the most messages a run keeps. Retry it to talk to a fresh run.",
        ),
        steer::AppendError::Store(e) => {
            error!(run_id, error = %e, "messages: could not keep the message");
            refuse(
                StatusCode::INTERNAL_SERVER_ERROR,
                "The message couldn't be sent. Try again.",
            )
        }
    })?;
    if let Some(m) = there {
        return Ok(had(run_id, m));
    }
    if !again {
        audit(state, claims, &run_id, route, source).await;
    }

    let mut followup = String::new();
    let said = match route {
        Route::Live | Route::PrRound | Route::Carried => {
            if status == common::run_status::AWAITING_SETUP
                || status == common::run_status::AWAITING_CHANGE
            {
                "Kept: CoderHelm reads it when the run goes on.".to_string()
            } else {
                "CoderHelm reads it at its next step and replies here.".to_string()
            }
        }
        Route::FixRound => {
            fix_round(state, claims, &run_id, &item, pr_number, &message, &person).await?;
            format!(
                "CoderHelm starts a round on pull request #{pr_number} with it and replies here."
            )
        }
        Route::Retry => {
            followup = retry(
                state,
                claims,
                &run_id,
                &item,
                &status,
                &message,
                &person.name,
            )
            .await?;
            said_of_retry(&item).to_string()
        }
    };
    info!(
        run_id,
        route = route.as_str(),
        source = source.as_str(),
        "A person sent a run a message"
    );
    message.key.clear();
    Ok(Said {
        run_id,
        route: route.as_str().to_string(),
        followup_run_id: followup,
        said,
        message,
    })
}

async fn audit(state: &AppState, claims: &Claims, run_id: &str, route: Route, source: Source) {
    if let Err(e) = super::roles::record(
        state,
        claims,
        super::roles::AuditEntry {
            action: AUDIT_ACTION,
            role_id: "",
            role_name: "",
            detail: format!(
                "Sent run {run_id} a message {} ({})",
                Source::words(source.as_str()),
                route.as_str()
            ),
        },
    )
    .await
    {
        warn!(run_id, error = ?e, "Run message audit line not written");
    }
}

/// A feedback round on the run's open pull request, with the message as
/// its ask: the round a PR comment starts, on the same branch.
async fn fix_round(
    state: &AppState,
    claims: &Claims,
    run_id: &str,
    item: &Item,
    pr_number: u64,
    message: &Message,
    person: &super::run_close::Closer,
) -> Result<(), Refusal> {
    if let Some(why) = super::run_answer::person_has(item) {
        return Err(refuse(
            StatusCode::CONFLICT,
            &format!("{why} Your message is kept on the run."),
        ));
    }
    let repo = s(item, "repo");
    let Some((owner, name)) = repo.split_once('/') else {
        return Err(refuse(
            StatusCode::CONFLICT,
            "This run has no repository to work in.",
        ));
    };
    let mut installation_id = n(item, "installation_id");
    if installation_id == 0 {
        installation_id = super::api::get_team_installation_id(state, &claims.team_id)
            .await
            .map_err(|code| refuse(code, "The team's GitHub app couldn't be read. Try again."))?;
    }
    let ask = format!(
        "{} wrote {}:\n{}",
        if person.public.is_empty() {
            "A teammate"
        } else {
            &person.public
        },
        Source::words(&message.source),
        message.text
    );
    let feedback = WorkerMessage::Feedback(FeedbackMessage {
        team_id: claims.team_id.clone(),
        installation_id,
        run_id: run_id.to_string(),
        repo_owner: owner.to_string(),
        repo_name: name.to_string(),
        pr_number,
        review_id: 0,
        review_body: ask,
        comments: vec![],
        // Not a GitHub comment: the reply is on the run.
        trigger_author: String::new(),
        asked: vec![message.id.clone()],
        ..Default::default()
    });
    let body = serde_json::to_string(&feedback).map_err(|_| {
        refuse(
            StatusCode::INTERNAL_SERVER_ERROR,
            "The round couldn't be started. Try again.",
        )
    })?;
    // Running before the round is queued, so its guard for ended runs
    // doesn't skip it (as a re-review). Only while it is as it was read and
    // nobody took it over.
    let now = chrono::Utc::now().to_rfc3339();
    let was = s(item, "status");
    let marked = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr(&claims.team_id))
        .key("run_id", attr(run_id))
        .update_expression(
            "SET #s = :s, status_run_id = :sri, updated_at = :t, current_pass = :p \
             REMOVE error_message, #err",
        )
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#err", "error")
        .expression_attribute_values(":s", attr(common::run_status::RUNNING))
        .expression_attribute_values(
            ":sri",
            common::run_ending::working(common::run_ending::Working::Running, run_id).sri_attr(),
        )
        .expression_attribute_values(":t", attr(&now))
        .expression_attribute_values(":p", attr("feedback"))
        .condition_expression(format!(
            "#s = :was AND {}",
            common::local_runs::store::NOT_TAKEN
        ))
        .expression_attribute_values(":taken", attr(common::local_runs::store::TAKEN))
        .expression_attribute_values(":was", attr(&was))
        .send()
        .await;
    if let Err(e) = marked {
        if common::run_fail::is_condition_failed(&e) {
            return Err(refuse(
                StatusCode::CONFLICT,
                "This run moved on while you were writing. Refresh to see where it is; your message is kept on it.",
            ));
        }
        error!(run_id, error = %common::run_fail::error_text(&e), "messages: could not start the round");
        return Err(refuse(
            StatusCode::INTERNAL_SERVER_ERROR,
            "The round couldn't be started. Try again.",
        ));
    }
    let queued = state
        .sqs
        .send_message()
        .queue_url(&state.config.feedback_queue_url)
        .message_body(&body)
        .send()
        .await;
    if let Err(e) = queued {
        error!(run_id, error = %e, "messages: could not queue the round");
        put_back(state, &claims.team_id, run_id, item, &now).await;
        return Err(refuse(
            StatusCode::INTERNAL_SERVER_ERROR,
            "The round couldn't be started. Try again.",
        ));
    }
    steer::mark_taken(
        &state.dynamo,
        &state.config.runs_table_name,
        &claims.team_id,
        run_id,
        &message.id,
        "fix_round",
        "",
    )
    .await;
    Ok(())
}

/// The run is `item` again, as it was before a round marked it running at
/// `at`: nothing works on it. Only while that mark is the last change to it,
/// and nobody took the run over.
pub(super) async fn put_back(state: &AppState, team: &str, run_id: &str, item: &Item, at: &str) {
    let was = s(item, "status");
    let (mut set, mut gone) = ("SET #s = :s, status_run_id = :sri".to_string(), Vec::new());
    let mut q = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr(team))
        .key("run_id", attr(run_id))
        .condition_expression(format!(
            "#s = :running AND updated_at = :at AND {}",
            common::local_runs::store::NOT_TAKEN
        ))
        .expression_attribute_values(":taken", attr(common::local_runs::store::TAKEN))
        .expression_attribute_names("#s", "status")
        .expression_attribute_values(":s", attr(&was))
        .expression_attribute_values(":sri", common::run_ending::restored_sri(&was, run_id))
        .expression_attribute_values(":running", attr(common::run_status::RUNNING))
        .expression_attribute_values(":at", attr(at));
    for (n, field) in ["current_pass", "error_message", "error"]
        .iter()
        .enumerate()
    {
        q = q.expression_attribute_names(format!("#f{n}"), *field);
        match item.get(*field) {
            Some(v) => {
                set.push_str(&format!(", #f{n} = :f{n}"));
                q = q.expression_attribute_values(format!(":f{n}"), v.clone());
            }
            None => gone.push(format!("#f{n}")),
        }
    }
    if !gone.is_empty() {
        set.push_str(&format!(" REMOVE {}", gone.join(", ")));
    }
    if let Err(e) = q.update_expression(set).send().await {
        error!(run_id, error = %common::run_fail::error_text(&e), "messages: the run wasn't put back");
    }
}

/// Whether a message to the run `item` starts one that goes on with its plan.
/// A plan that waits for a yes is final: the message is for a new one.
fn goes_on_with_plan(item: &Item) -> bool {
    let error = format!("{} {}", s(item, "error_message"), s(item, "error"));
    !super::run_wake::waits_for_plan_yes(item)
        && common::run_status::retry_resumes_stop(
            &s(item, "current_pass"),
            &s(item, common::run_recovery::FIELD_ERROR_KIND),
            &error,
        )
}

/// What becomes of a message that started the ticket again, in words for who
/// wrote it.
fn said_of_retry(item: &Item) -> &'static str {
    let given: Vec<common::run_questions::Answer> =
        serde_json::from_str(&s(item, common::run_questions::FIELD_ANSWERS)).unwrap_or_default();
    let approved = s(item, "plan_yes") == "given" || common::foryou::plan_approved(&given);
    match (goes_on_with_plan(item), approved) {
        (false, _) => "CoderHelm plans again in a new run, with what you wrote.",
        (true, true) => {
            "CoderHelm goes on in a new run. If your message changes what gets built, it asks you \
             about a new plan first. If not, it codes the approved plan with what you wrote."
        }
        (true, false) => {
            "CoderHelm goes on in a new run from where this one stopped, and codes the plan with \
             what you wrote."
        }
    }
}

/// The ticket again, as Retry, with the message as the person's direction.
/// The run is marked continued in one conditional write first, so a Retry
/// or a second message racing this one is refused, never doubled.
async fn retry(
    state: &AppState,
    claims: &Claims,
    run_id: &str,
    item: &Item,
    status: &str,
    message: &Message,
    by: &str,
) -> Result<String, Refusal> {
    if let Some(why) = super::run_answer::person_has(item) {
        return Err(refuse(
            StatusCode::CONFLICT,
            &format!("{why} Your message is kept on the run."),
        ));
    }
    match super::trigger_gate::person_on_ticket_of(state, &claims.team_id, item).await {
        Ok(None) => {}
        Ok(Some((_, why))) => {
            return Err(refuse(
                StatusCode::CONFLICT,
                &format!("{why} Your message is kept on the run."),
            ))
        }
        Err(e) => {
            error!(run_id, error = %e, "messages: the ticket's runs weren't read");
            return Err(refuse(
                StatusCode::INTERNAL_SERVER_ERROR,
                "The run couldn't be started again. Try again.",
            ));
        }
    }
    let mut ticket = super::api::retry_message(state, claims, item)
        .await
        .map_err(|code| refuse(code, "The run's ticket couldn't be read. Try again."))?;
    super::api::retry_route(state, claims, item, &mut ticket, None)
        .await
        .map_err(|code| refuse(code, "Where the run goes on couldn't be decided."))?;
    if goes_on_with_plan(item) {
        ticket.resume_from = Some(run_id.to_string());
    } else {
        // The run plans again, and its planner reads the message.
        let id = format!("run-message-{}", message.id);
        let told = common::ticket_comments::told(&id, by, &message.text, &message.at);
        ticket.answers.push(told);
    }
    ticket.words.push(message.carried());
    if status == common::run_status::MERGED {
        ticket.after_merge = true;
    }
    ticket.person_direction = Some(format!(
        "{}: {}",
        if by.is_empty() { "A teammate" } else { by },
        message.text
    ));
    let new_run_id = ulid::Ulid::new().to_string();
    ticket.new_run_id = Some(new_run_id.clone());

    let now = chrono::Utc::now().to_rfc3339();
    let claimed = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr(&claims.team_id))
        .key("run_id", attr(run_id))
        .update_expression(
            "SET #status = :s, status_run_id = :sri, updated_at = :t, continued_run_id = :nr",
        )
        .condition_expression(format!(
            "#status = :was AND {}",
            common::local_runs::store::NOT_TAKEN
        ))
        .expression_attribute_values(":taken", attr(common::local_runs::store::taken_in(status)))
        .expression_attribute_names("#status", "status")
        .expression_attribute_values(":t", attr(&now))
        .expression_attribute_values(":nr", attr(&new_run_id))
        .expression_attribute_values(":was", attr(status))
        .run_status(
            ":s",
            &common::run_ending::gate(run_id, &common::run_ending::superseded(&new_run_id)),
        )
        .send()
        .await;
    if let Err(e) = claimed {
        let raced = e
            .as_service_error()
            .is_some_and(|se| se.is_conditional_check_failed_exception());
        if !raced {
            error!(run_id, error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "messages: could not mark the run continued");
        }
        return Err(refuse(
            if raced { StatusCode::CONFLICT } else { StatusCode::INTERNAL_SERVER_ERROR },
            "This run moved on while you were writing. Refresh to see where it is; your message is kept on it.",
        ));
    }
    super::api::delete_ticket_lock(state, &claims.team_id, &ticket.ticket_id).await;
    let queued = match serde_json::to_string(&WorkerMessage::Ticket(ticket)) {
        Ok(body) => state
            .sqs
            .send_message()
            .queue_url(&state.config.ticket_queue_url)
            .message_body(body)
            .send()
            .await
            .map(|_| ())
            .map_err(|e| e.to_string()),
        Err(e) => Err(e.to_string()),
    };
    if let Err(e) = queued {
        error!(run_id, error = %e, "messages: could not queue the ticket again");
        // Put the run back as it was, so Retry still works.
        let _ = state
            .dynamo
            .update_item()
            .table_name(&state.config.runs_table_name)
            .key("team_id", attr(&claims.team_id))
            .key("run_id", attr(run_id))
            .update_expression("SET #status = :was REMOVE continued_run_id")
            .expression_attribute_names("#status", "status")
            .expression_attribute_values(":was", attr(status))
            .send()
            .await;
        return Err(refuse(
            StatusCode::INTERNAL_SERVER_ERROR,
            "The run couldn't be started again. Try again.",
        ));
    }
    steer::mark_taken(
        &state.dynamo,
        &state.config.runs_table_name,
        &claims.team_id,
        run_id,
        &message.id,
        "retry",
        &new_run_id,
    )
    .await;
    common::decision_log::on_run_acted(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
        run_id,
        common::decision_log::Outcome::Retried,
    )
    .await;
    Ok(new_run_id)
}

/// A pull request comment that mentions CoderHelm, kept in the run's
/// conversation. Its own feedback round carries it, so it is kept as taken.
/// Answers with its id there.
pub async fn keep_pr_comment(
    state: &AppState,
    team: &str,
    run_id: &str,
    user: &serde_json::Value,
    body: &str,
) -> Option<String> {
    let login = user["login"].as_str().unwrap_or("");
    let text = common::address::without_quotes(body);
    let text: String = text.chars().take(steer::MAX_CHARS).collect();
    if text.is_empty() {
        return None;
    }
    let mut m = Message::new(
        login,
        &format!("@{login}"),
        Source::PrComment,
        &text,
        Route::PrRound,
    );
    m.picked_at.clone_from(&m.at);
    m.picked_by = "pr_round".into();
    m.by_bot = !common::standing::is_persons(user);
    if let Err(e) = steer::append(
        &state.dynamo,
        &state.config.runs_table_name,
        team,
        run_id,
        &m,
    )
    .await
    {
        warn!(run_id, error = ?e, "PR comment not kept in the run's conversation");
        return None;
    }
    Some(m.id)
}

/// What somebody asked for on the pull request without a word to CoderHelm: a
/// review's text, or a comment beside it. A round does it, and the rounds
/// after it read it with the run's other requests; the conversation people
/// read doesn't show it. `id` is GitHub's, `at` when it was written. Only a
/// person's is kept: what an app wrote (`user`) is its own round's alone.
pub async fn keep_pr_request(
    state: &AppState,
    (team, run_id): (&str, &str),
    user: &serde_json::Value,
    body: &str,
    id: &str,
    at: &str,
) -> Option<String> {
    let body = common::address::without_quotes(body);
    if body.is_empty() || !common::standing::is_persons(user) {
        return None;
    }
    let login = user["login"].as_str().unwrap_or("");
    let (source, route) = (Source::Review, Route::PrRound);
    let mut m = Message::new(login, &format!("@{login}"), source, &body, route);
    m.id = id.to_string();
    if !at.is_empty() {
        m.at = at.to_string();
    }
    m.picked_at.clone_from(&m.at);
    m.picked_by = route.as_str().into();
    let db = (&state.dynamo, state.config.runs_table_name.as_str());
    if let Err(e) = steer::keep_review(db, (team, run_id), std::slice::from_ref(&m)).await {
        warn!(run_id, error = ?e, "A request on the pull request wasn't kept on the run");
        return None;
    }
    Some(m.id)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(pairs: &[(&str, AttributeValue)]) -> Item {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    }

    #[test]
    fn the_conversation_reads_messages_and_only_newer_notes() {
        let note = |at: &str, m: &str| {
            AttributeValue::M(HashMap::from([
                ("timestamp".to_string(), attr(at)),
                ("message".to_string(), attr(m)),
            ]))
        };
        let mut msg = Message::new(
            "u1",
            "Priya Raman",
            Source::Cli,
            "Use the helper",
            Route::Live,
        );
        msg.at = "2026-12-18T10:00:05Z".into();
        let it = item(&[
            ("status", attr("running")),
            ("current_pass", attr("implement")),
            (
                "progress_notes",
                AttributeValue::L(vec![
                    note("2026-12-18T10:00:00Z", "Planned 3 tasks"),
                    note("2026-12-18T10:00:10Z", "Editing src/address/Form.tsx\nmore"),
                ]),
            ),
            (
                "steer",
                attr(&serde_json::to_string(&vec![msg.clone()]).unwrap()),
            ),
        ]);
        let c = conversation_of("run-1", &it, Some("2026-12-18T10:00:01Z"));
        assert!(c.working);
        assert_eq!(c.notes.len(), 1);
        assert_eq!(c.notes[0].text, "Editing src/address/Form.tsx");
        assert_eq!(c.messages.len(), 1);
        assert_eq!(c.cursor, "2026-12-18T10:00:10.000Z");
        let all = conversation_of("run-1", &it, None);
        assert_eq!(all.notes.len(), 2);
    }
}
