//! Voyages: what each API route does. The routes and their types are in
//! [`crate::routes::voyages`]; this file holds the work, so the MCP tools and
//! Chat call the same functions the routes do.

#![allow(unused_variables)]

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

pub async fn set_priority(state: &Arc<AppState>, claims: &Claims, body: PriorityOrder) -> Res<VoyageList> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn create(state: &Arc<AppState>, claims: &Claims, body: NewVoyage) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn get(state: &Arc<AppState>, claims: &Claims, voyage_id: &str) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn say(state: &Arc<AppState>, claims: &Claims, voyage_id: &str, body: Say) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn answer(state: &Arc<AppState>, claims: &Claims, voyage_id: &str, body: Answer) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn list_sources(state: &Arc<AppState>, claims: &Claims, voyage_id: &str) -> Res<SourceList> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn upload_source(state: &Arc<AppState>, claims: &Claims, voyage_id: &str, body: NewSource) -> Res<UploadTicket> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn source_uploaded(state: &Arc<AppState>, claims: &Claims, voyage_id: &str, source_id: &str) -> Res<Source> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn add_source(state: &Arc<AppState>, claims: &Claims, voyage_id: &str, body: AddSource) -> Res<Source> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn remove_source(state: &Arc<AppState>, claims: &Claims, voyage_id: &str, source_id: &str) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn resolve_problem(state: &Arc<AppState>, claims: &Claims, voyage_id: &str, body: ResolveProblem) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn edit(state: &Arc<AppState>, claims: &Claims, voyage_id: &str, body: Edits) -> Res<EditResult> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn create_tickets(state: &Arc<AppState>, claims: &Claims, voyage_id: &str, body: CreateRequest) -> Res<CreateResult> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn update_settings(state: &Arc<AppState>, claims: &Claims, voyage_id: &str, body: Settings) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn switch_tracker(state: &Arc<AppState>, claims: &Claims, voyage_id: &str, body: SwitchTracker) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn get_approval(state: &Arc<AppState>, claims: &Claims, voyage_id: &str) -> Res<PlanToApprove> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn approve(state: &Arc<AppState>, claims: &Claims, voyage_id: &str, body: Approve) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn pause(state: &Arc<AppState>, claims: &Claims, voyage_id: &str, note: Note) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn resume(state: &Arc<AppState>, claims: &Claims, voyage_id: &str, note: Note) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn start_next(state: &Arc<AppState>, claims: &Claims, voyage_id: &str, note: Note) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn archive(state: &Arc<AppState>, claims: &Claims, voyage_id: &str, note: Note) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn abandon(state: &Arc<AppState>, claims: &Claims, voyage_id: &str, note: Note) -> Res<AbandonResult> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn set_health(state: &Arc<AppState>, claims: &Claims, voyage_id: &str, body: SetHealth) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn decisions(state: &Arc<AppState>, claims: &Claims, voyage_id: &str, q: DecisionsQuery) -> Res<DecisionList> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn item(state: &Arc<AppState>, claims: &Claims, voyage_id: &str, item_id: &str) -> Res<ItemDetail> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn replan_view(state: &Arc<AppState>, claims: &Claims, voyage_id: &str, item_id: &str) -> Res<ReplanView> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn replan(state: &Arc<AppState>, claims: &Claims, voyage_id: &str, item_id: &str, body: Replan) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn act(state: &Arc<AppState>, claims: &Claims, voyage_id: &str, item_id: &str, body: Replan) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn read(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
) -> Result<(StatusCode, Json<Voyage>), StatusCode> {
    Err(StatusCode::NOT_IMPLEMENTED)
}
