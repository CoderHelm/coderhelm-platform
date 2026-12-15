//! Voyages tickets: Create (Jira, GitHub Issues, both or neither) with its dry
//! run and partial-failure retry, linking existing tickets, switching trackers.
//! Owner: the sync builder.

#![allow(unused_variables, unused_imports)]

use std::sync::Arc;

use axum::{http::StatusCode, Json};
use common::voyage::{Settings, Source, Voyage};

use crate::models::Claims;
use crate::routes::voyages::*;
use crate::AppState;

type Res<T> = Result<Json<T>, StatusCode>;

pub async fn create_tickets(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    body: CreateRequest,
) -> Res<CreateResult> {
    Err(StatusCode::NOT_IMPLEMENTED)
}

pub async fn switch_tracker(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    body: SwitchTracker,
) -> Res<Voyage> {
    Err(StatusCode::NOT_IMPLEMENTED)
}
