//! Voyages intake: starting one from an idea, files, links or tickets; the
//! idea conversation; reading the sources with the code and App map; the
//! problems the reader stops on. Owner: the intake builder.

#![allow(unused_variables, unused_imports)]

use std::sync::Arc;

use axum::{http::StatusCode, Json};
use common::voyage::{Settings, Source, Voyage};

use crate::models::Claims;
use crate::routes::voyages::*;
use crate::AppState;

type Res<T> = Result<Json<T>, StatusCode>;

pub async fn create(state: &Arc<AppState>, claims: &Claims, body: NewVoyage) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn say(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    body: Say,
) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn list_sources(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
) -> Res<SourceList> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn upload_source(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    body: NewSource,
) -> Res<UploadTicket> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn source_uploaded(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    source_id: &str,
) -> Res<Source> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn add_source(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    body: AddSource,
) -> Res<Source> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn remove_source(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    source_id: &str,
) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn read(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
) -> Result<(StatusCode, Json<Voyage>), StatusCode> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn resolve_problem(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    body: ResolveProblem,
) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}
