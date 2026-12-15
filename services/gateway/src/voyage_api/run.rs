//! Voyages running: approvals, pause and resume, start next, replan and the
//! one-click actions; and the project manager's parts of a voyage (forecast,
//! needs you, lanes, since yesterday, risks, capacity) through [`enrich`] and
//! [`capacity`]. Owner: the run builder.

#![allow(unused_variables, unused_imports)]

use std::sync::Arc;

use axum::{http::StatusCode, Json};
use common::voyage::{Settings, Source, Voyage};

use crate::models::Claims;
use crate::routes::voyages::*;
use crate::AppState;

type Res<T> = Result<Json<T>, StatusCode>;

pub async fn get_approval(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
) -> Res<PlanToApprove> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn approve(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    body: Approve,
) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn pause(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    note: Note,
) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn resume(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    note: Note,
) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn start_next(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    note: Note,
) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn replan_view(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    item_id: &str,
) -> Res<ReplanView> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn replan(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    item_id: &str,
    body: Replan,
) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn act(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    item_id: &str,
    body: Replan,
) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

/// Fills the project manager's parts of a loaded voyage: forecast, needs you,
/// lanes, since yesterday, risks, scope and sync. `get` calls it.
pub async fn enrich(state: &Arc<AppState>, claims: &Claims, voyage: &mut Voyage) {}

/// The capacity strip of the list: the cloud, each laptop, people, tokens.
pub async fn capacity(state: &Arc<AppState>, claims: &Claims) -> Vec<CapacityTile> {
    Vec::new()
}
