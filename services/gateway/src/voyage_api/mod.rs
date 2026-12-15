//! Voyages: what each API route does (model, store, list, edits, settings,
//! decisions, items). Owner: the model builder. The routes and their types are
//! in [`crate::routes::voyages`]; the MCP tools and Chat call these same
//! functions.

#![allow(unused_variables, unused_imports)]

pub mod intake;
pub mod run;
pub mod tickets;

use std::sync::Arc;

use axum::{http::StatusCode, Json};
use common::voyage::{Settings, Source, Voyage};

use crate::models::Claims;
use crate::routes::voyages::*;
use crate::AppState;

type Res<T> = Result<Json<T>, StatusCode>;

pub async fn list(state: &Arc<AppState>, claims: &Claims, q: ListQuery) -> Res<VoyageList> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn templates(state: &Arc<AppState>, claims: &Claims) -> Res<TemplateList> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn set_priority(
    state: &Arc<AppState>,
    claims: &Claims,
    body: PriorityOrder,
) -> Res<VoyageList> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn get(state: &Arc<AppState>, claims: &Claims, voyage_id: &str) -> Res<Voyage> {
    // Load the voyage from the store, then: run::enrich(state, claims, &mut voyage).await;
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn answer(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    body: Answer,
) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn edit(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    body: Edits,
) -> Res<EditResult> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn update_settings(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    body: Settings,
) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn archive(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    note: Note,
) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn abandon(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    note: Note,
) -> Res<AbandonResult> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn set_health(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    body: SetHealth,
) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn decisions(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    q: DecisionsQuery,
) -> Res<DecisionList> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn item(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    item_id: &str,
) -> Res<ItemDetail> {
    Err(StatusCode::NOT_IMPLEMENTED)
}
