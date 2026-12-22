//! A cloud run's terminal: what its sandbox commands print, a few seconds
//! behind while it works and the same view afterwards ([`common::terminal`]
//! keeps it; the worker writes it).
//!
//! - `GET /api/runs/:run_id/terminal?after=`: a page of it, for a finished
//!   run, and for a page that can't hold a stream open.
//! - `POST /api/runs/terminal/token`: a short-lived token for the stream.
//! - `POST /api/runs/terminal/stream`: new output as server-sent events,
//!   from the streaming function: `pieces`, then `end` once the run stopped
//!   working and everything was sent, `again` when the caller should connect
//!   again from its last piece, or `refused` when its session ended.
//!
//! Who may read it: whoever may open the run (`view`), read again for every
//! stream and every [`RECHECK`] while one is open. The team is always the
//! session's own, so a run of another team is not found. A person whose role
//! changed or whose session ended is cut off within that time.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::sse::{Event, KeepAlive, Sse},
    Extension, Json,
};
use common::steer::{self, Route};
use common::terminal::{self, Page, Store};
use futures::StreamExt;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::time::Instant;
use tracing::{error, warn};

use super::plans::sse_event;
use crate::auth::jwt::{self, SignInProof, TERMINAL_AUDIENCE};
use crate::models::Claims;
use crate::AppState;

type Fault = (StatusCode, Json<Value>);
type Events =
    std::pin::Pin<Box<dyn futures::Stream<Item = Result<Event, std::convert::Infallible>> + Send>>;

/// The most pieces in one answer or event.
const PAGE: i32 = 100;
/// How often an open stream looks for new output.
const LOOK: Duration = Duration::from_millis(1500);
/// How often it reads whether the run still works.
const STATUS: Duration = Duration::from_secs(6);
/// How often it checks the person may still read the run.
const RECHECK: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 30 });
/// How long a stream stays open before the page connects again: under the
/// streaming function's five minutes, so it is never cut mid answer.
const OPEN_FOR: Duration = Duration::from_secs(240);

fn fail(status: StatusCode, message: &str) -> Fault {
    (status, Json(json!({ "error": message })))
}

fn not_found() -> Fault {
    fail(StatusCode::NOT_FOUND, "No run with this id in the team.")
}

fn unread(run_id: &str, e: &str) -> Fault {
    error!(run_id, error = %e, "terminal: could not be read");
    fail(
        StatusCode::INTERNAL_SERVER_ERROR,
        "The terminal couldn't be read. Try again.",
    )
}

/// Whether the team's run still works; not found for any other run.
async fn working(state: &AppState, team: &str, run_id: &str) -> Result<bool, Fault> {
    if run_id.is_empty()
        || run_id.len() > 64
        || !run_id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Err(not_found());
    }
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr(team))
        .key("run_id", attr(run_id))
        .projection_expression("run_id, #s")
        .expression_attribute_names("#s", "status")
        .send()
        .await
        .map_err(|e| {
            unread(
                run_id,
                &aws_sdk_dynamodb::error::DisplayErrorContext(e).to_string(),
            )
        })?
        .item
        .ok_or_else(not_found)?;
    let status = item
        .get("status")
        .and_then(|v| v.as_s().ok())
        .map(String::as_str)
        .unwrap_or("");
    Ok(matches!(steer::route_for(status, 0), Ok(Route::Live)))
}

fn store(state: &AppState, team: &str, run_id: &str) -> Store {
    Store {
        dynamo: state.dynamo.clone(),
        table: state.config.traces_table_name.clone(),
        team: team.to_string(),
        run: run_id.to_string(),
    }
}

fn attr(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

/// Where to read from: the start, or the id of a piece.
fn cursor(after: Option<&str>) -> Result<String, Fault> {
    match after.map(str::trim).filter(|a| !a.is_empty()) {
        None => Ok(String::new()),
        Some(a) if terminal::valid_id(a) => Ok(a.to_string()),
        Some(_) => Err(fail(
            StatusCode::BAD_REQUEST,
            "\"after\" is the id of a piece of this terminal.",
        )),
    }
}

/// The last piece sent, or where the page already was: a piece kept late is
/// sent, but never moves the place back.
fn moved(at: &str, page: &Page) -> String {
    page.pieces
        .iter()
        .map(|p| p.id.as_str())
        .chain([at])
        .max()
        .unwrap_or(at)
        .to_string()
}

#[derive(Debug, Deserialize)]
pub struct After {
    after: Option<String>,
}

/// GET /api/runs/:run_id/terminal?after= — the run's terminal, oldest first.
/// A piece already read can come again (one kept late has an earlier id than
/// the last one read): a reader keeps each id once.
pub async fn terminal(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(run_id): Path<String>,
    Query(q): Query<After>,
) -> Result<Json<Value>, Fault> {
    let at = cursor(q.after.as_deref())?;
    // Before the pieces: a run seen as finished has nothing after them.
    let working = working(&state, &claims.team_id, &run_id).await?;
    let page = store(&state, &claims.team_id, &run_id)
        .follow(&at, PAGE)
        .await
        .map_err(|e| unread(&run_id, &e))?;
    Ok(Json(json!({
        "cursor": moved(&at, &page),
        "pieces": page.pieces,
        "more": page.more,
        "working": working,
        "kept_days": terminal::KEEP_DAYS,
    })))
}

/// POST /api/runs/terminal/token — a five-minute token for the stream,
/// accepted nowhere else. What it opens is decided when it is used.
pub async fn stream_token(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    proof: Option<Extension<SignInProof>>,
) -> Result<Json<Value>, Fault> {
    let token = jwt::create_scoped_token(
        &claims,
        &proof.map(|p| p.0).unwrap_or_default(),
        TERMINAL_AUDIENCE,
        &state.secrets.jwt_secret,
        300,
    )
    .map_err(|e| {
        error!(error = %e, "terminal: no stream token");
        fail(
            StatusCode::INTERNAL_SERVER_ERROR,
            "The terminal couldn't be opened. Try again.",
        )
    })?;
    Ok(Json(json!({ "token": token })))
}

/// Whether the person of a stream token may still read the team's runs.
async fn allowed(state: &AppState, claims: &Claims, minted_by: &SignInProof) -> Result<(), Fault> {
    if let Err(r) = super::require_sso::check_scoped(state, claims, minted_by).await {
        return Err(if r.status().is_server_error() {
            fail(
                StatusCode::SERVICE_UNAVAILABLE,
                "Your sign-in couldn't be checked right now. Try again.",
            )
        } else {
            (
                r.status(),
                Json(
                    json!({ "error": "Your session ended. Sign in again.", "code": "session_ended" }),
                ),
            )
        });
    }
    let holder = super::roles::holder_for(state, claims).await;
    if !holder.holds("view") {
        return Err(fail(StatusCode::FORBIDDEN, "Your role can't see runs."));
    }
    Ok(())
}

#[derive(Debug, Deserialize)]
pub struct Watch {
    run_id: String,
    after: Option<String>,
}

/// POST /api/runs/terminal/stream — the run's new output as it is kept.
pub async fn stream(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    Json(body): Json<Watch>,
) -> Result<Sse<Events>, Fault> {
    let ended = || fail(StatusCode::UNAUTHORIZED, "Sign in again.");
    let token = jwt::stream_token(&headers).ok_or_else(ended)?;
    let secret = &state.secrets.jwt_secret;
    let claims =
        jwt::validate_scoped_token(token, TERMINAL_AUDIENCE, secret).map_err(|_| ended())?;
    let minted_by = jwt::read_scoped_proof(token, TERMINAL_AUDIENCE, secret);
    allowed(&state, &claims, &minted_by).await?;
    let at = cursor(body.after.as_deref())?;
    let run_id = body.run_id;
    let works = working(&state, &claims.team_id, &run_id).await?;

    let (tx, rx) = tokio::sync::mpsc::channel(8);
    let work = async move {
        let last = follow(&state, &claims, &minted_by, &run_id, at, works, &tx).await;
        // Nobody left to tell is fine.
        let _ = tx.send(sse_event(last, json!({}))).await;
    };
    // Part of the answer: it runs only while somebody reads, and is gone
    // with them.
    let events: Events = Box::pin(futures::stream::select(
        tokio_stream::wrappers::ReceiverStream::new(rx),
        futures::stream::once(work).filter_map(|()| std::future::ready(None)),
    ));
    Ok(Sse::new(events).keep_alive(KeepAlive::new().interval(Duration::from_secs(15)).text("")))
}

type Sender = tokio::sync::mpsc::Sender<Result<Event, std::convert::Infallible>>;

/// Sends what the terminal gains until the stream is over; the name of its
/// last event.
async fn follow(
    state: &AppState,
    claims: &Claims,
    minted_by: &SignInProof,
    run_id: &str,
    mut at: String,
    mut works: bool,
    tx: &Sender,
) -> &'static str {
    let store = store(state, &claims.team_id, run_id);
    let until = Instant::now() + OPEN_FOR;
    let mut checked = Instant::now();
    let mut status_at = Instant::now();
    let mut sent: HashSet<String> = HashSet::new();
    let mut failed = 0;
    loop {
        if tx.is_closed() || Instant::now() >= until {
            return "again";
        }
        if checked.elapsed() >= RECHECK {
            checked = Instant::now();
            if let Err((code, _)) = allowed(state, claims, minted_by).await {
                return if code.is_server_error() {
                    "again"
                } else {
                    "refused"
                };
            }
        }
        if works && status_at.elapsed() >= STATUS {
            status_at = Instant::now();
            match working(state, &claims.team_id, run_id).await {
                Ok(w) => works = w,
                Err((StatusCode::NOT_FOUND, _)) => return "end",
                Err(_) => return "again",
            }
        }
        // Read after the status: nothing is left once a stopped run is empty.
        let mut page = match store.follow(&at, PAGE).await {
            Ok(p) => p,
            Err(e) => {
                warn!(run_id, error = %e, "terminal: a stream's read failed");
                failed += 1;
                if failed >= 3 {
                    return "again";
                }
                tokio::time::sleep(LOOK * failed).await;
                continue;
            }
        };
        failed = 0;
        at = moved(&at, &page);
        page.pieces.retain(|p| sent.insert(p.id.clone()));
        if !page.pieces.is_empty()
            && tx
                .send(sse_event(
                    "pieces",
                    json!({ "pieces": page.pieces, "cursor": at }),
                ))
                .await
                .is_err()
        {
            return "again";
        }
        if page.more {
            continue;
        }
        if !works {
            return "end";
        }
        tokio::time::sleep(LOOK).await;
    }
}

#[cfg(test)]
#[path = "run_terminal_flows.rs"]
mod flows;
