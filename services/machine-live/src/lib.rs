//! What a person who holds a cloud machine sees of it.
//!
//! - `GET /output?after=<n>`: the shell's output from byte `n` on, as it is
//!   printed. `x-from` says where the answer starts: later than asked when
//!   that much is no longer kept. `x-to` says how much was printed so far.
//! - `POST /input` (`x-id`): bytes typed into the shell, each `x-id` once.
//!   Answers with the lines they ended, for the record of what was typed.
//! - `POST /size?cols=&rows=`
//! - `GET /ports`: the ports programs in the machine listen on.
//! - `GET /changes`: what differs from the commit the machine started at,
//!   untracked files included, ignored ones left out.
//!
//! The shell starts with the first request that needs it and starts again
//! when it was left. It keeps running while nobody watches.
//!
//! Nothing here decides who may do what: a machine answers only to a token
//! CoderHelm makes, and the gateway checks the person, records what they
//! type and scrubs what is shown. Everything in the machine runs as the
//! same user as this program, so none of its answers is trusted there.

pub mod changes;
pub mod ports;
pub mod shell;

use std::path::PathBuf;
use std::sync::Arc;

use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;

/// The most one request types.
const MAX_INPUT: usize = 64 * 1024;

#[derive(Clone)]
struct Live {
    repo: PathBuf,
    shell: Arc<shell::Shell>,
}

pub fn app(repo: PathBuf) -> Router {
    let live = Live {
        shell: Arc::new(shell::Shell::new(repo.clone())),
        repo,
    };
    Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/output", get(output))
        .route("/input", post(input))
        .route("/size", post(size))
        .route("/ports", get(|| async { Json(ports::listening()) }))
        .route("/changes", get(changed))
        .layer(DefaultBodyLimit::max(MAX_INPUT))
        .with_state(live)
}

fn broken(e: std::io::Error) -> Response {
    (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response()
}

#[derive(Deserialize)]
struct After {
    #[serde(default)]
    after: u64,
}

async fn output(State(l): State<Live>, Query(q): Query<After>) -> Response {
    if let Err(e) = l.shell.ensure() {
        return broken(e);
    }
    let shell = l.shell.clone();
    let from = shell.first(q.after);
    let to = shell.first(u64::MAX);
    let body = futures::stream::unfold((shell, from), |(shell, at)| async move {
        let (bytes, at) = shell.next(at).await;
        Some((Ok::<_, std::convert::Infallible>(bytes), (shell, at)))
    });
    let places = [("x-from", from.to_string()), ("x-to", to.to_string())];
    (places, Body::from_stream(body)).into_response()
}

async fn input(State(l): State<Live>, headers: HeaderMap, body: Bytes) -> Response {
    let id = headers
        .get("x-id")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    // A full pseudo terminal blocks the writer: not on the server's threads.
    let done = tokio::task::spawn_blocking(move || {
        l.shell.ensure()?;
        l.shell.write(&id, &body)
    })
    .await;
    match done {
        Ok(Ok(lines)) => Json(lines).into_response(),
        Ok(Err(e)) => broken(e),
        Err(e) => broken(std::io::Error::other(e)),
    }
}

#[derive(Deserialize)]
struct Size {
    cols: u16,
    rows: u16,
}

async fn size(State(l): State<Live>, Query(s): Query<Size>) -> Response {
    match l.shell.ensure().and_then(|_| l.shell.size(s.cols, s.rows)) {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => broken(e),
    }
}

async fn changed(State(l): State<Live>) -> Response {
    match changes::of(&l.repo).await {
        Ok(c) => Json(c).into_response(),
        Err(e) => broken(e),
    }
}
