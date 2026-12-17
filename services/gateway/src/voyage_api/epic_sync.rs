//! A voyage synced with a Jira epic: linking and unlinking, "Sync now",
//! keeping one side of a conflict, and the Jira events of a synced epic's
//! children. The decisions are [`common::voyage_sync::epic`]; this file
//! wires them to the team's Jira app and stores, and makes the tickets of
//! items added in CoderHelm.

use std::sync::Arc;

use axum::{http::StatusCode, Json};
use common::voyage::{ItemState, Voyage};
use common::voyage_sync::epic::Source;
use common::voyage_sync::epic_run::{self, Ports, Refused};
use serde_json::Value;
use tracing::{info, warn};

use super::tickets::{create_with, Ctx};
use crate::models::Claims;
use crate::routes::voyages::{CreateRequest, EpicSync};
use crate::AppState;

fn ports<'a>(ctx: &'a Ctx) -> Ports<'a> {
    Ports {
        team: &ctx.team,
        rows: ctx.rows.as_ref(),
        sync: ctx.sync.as_ref(),
        jira: ctx.jira.as_ref(),
        jira_off: &ctx.jira_off,
        by: &ctx.user,
        by_name: &ctx.user_name,
        now: ctx.now,
    }
}

/// What a refusal says to the caller: 404, 409 (another voyage has the
/// epic) or 400 with the words in the `error` body.
fn refused(r: Refused) -> (StatusCode, String) {
    match r {
        Refused::NotFound => (StatusCode::NOT_FOUND, "No such voyage.".into()),
        Refused::Taken(t) => (StatusCode::CONFLICT, t),
        Refused::Bad(t) => (StatusCode::BAD_REQUEST, t),
    }
}

/// The epic sync action, as the route asks it, on a request's context.
/// Returns the run to stop when Jira's side was kept on a running item.
pub async fn act_with(
    ctx: &Ctx,
    voyage_id: &str,
    body: &EpicSync,
) -> Result<Option<String>, (StatusCode, String)> {
    let mut stop = None;
    let p = ports(ctx);
    match body.action.as_str() {
        "link" => {
            let key = body.epic.as_deref().unwrap_or("").trim();
            epic_run::link(&p, voyage_id, key).await.map_err(refused)?;
            make_missing(ctx, voyage_id).await;
        }
        "unlink" => epic_run::unlink(&p, voyage_id, None)
            .await
            .map_err(refused)?,
        "sync_now" => {
            let src = Source {
                trigger: "sync_now".into(),
                ..Source::default()
            };
            // A failing read is said on the voyage (its sync state), not as
            // an error: the page shows why and when it tries again.
            if let Err(e) = epic_run::reconcile(&p, voyage_id, &src, false).await {
                info!(voyage_id, "epic sync now: {e}");
            }
            make_missing(ctx, voyage_id).await;
        }
        "keep" => {
            let which = body.conflict.as_deref().unwrap_or("");
            let side = body.keep.as_deref().unwrap_or("");
            let k = epic_run::keep(&p, voyage_id, which, side)
                .await
                .map_err(refused)?;
            stop = k.stop_run;
        }
        _ => {
            return Err((
                StatusCode::BAD_REQUEST,
                "Use link, unlink, sync_now or keep.".into(),
            ))
        }
    }
    Ok(stop)
}

/// POST /api/voyages/:id/epic-sync
pub async fn act(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    body: EpicSync,
) -> Result<Json<Voyage>, (StatusCode, Json<Value>)> {
    let ctx = super::tickets::ctx_for(state, claims).await;
    let ctx = Ctx {
        user_name: display_name(state, claims).await,
        ..ctx
    };
    let stop = act_with(&ctx, voyage_id, &body)
        .await
        .map_err(|(s, t)| (s, Json(serde_json::json!({ "error": t }))))?;
    if let Some(run) = stop {
        stop_run(state, claims, &run).await;
    }
    super::get(state, claims, voyage_id).await.map_err(|s| {
        (
            s,
            Json(serde_json::json!({ "error": "The voyage couldn't be read." })),
        )
    })
}

async fn display_name(state: &AppState, claims: &Claims) -> String {
    let _ = state;
    claims
        .github_login
        .clone()
        .filter(|l| !l.is_empty())
        .unwrap_or_else(|| claims.email.split('@').next().unwrap_or("").to_string())
}

/// Items added in CoderHelm (by hand, a split, an accepted proposal) after
/// the epic was linked get their stories under it. Proposals waiting for a
/// yes and dropped items don't.
pub async fn make_missing(ctx: &Ctx, voyage_id: &str) {
    let Ok(Some(v)) = ctx.rows.load(&ctx.team, voyage_id).await else {
        return;
    };
    if v.settings.tracker.jira_epic.is_none() || !v.settings.tracker.jira {
        return;
    }
    let ids: Vec<String> = v
        .items
        .iter()
        .filter(|i| i.ticket.is_none())
        .filter(|i| !matches!(i.state, ItemState::Draft | ItemState::Dropped))
        .map(|i| i.id.clone())
        .collect();
    if ids.is_empty() {
        return;
    }
    let req = CreateRequest {
        items: ids,
        ..CreateRequest::default()
    };
    let note = match create_with(ctx, voyage_id, req).await {
        Ok(r) if (r.made.is_empty() && !r.not_made.is_empty()) || r_blocked(&r) => {
            let why: Vec<String> = r
                .checks
                .iter()
                .filter(|c| !c.ok && !c.why.is_empty())
                .map(|c| c.why.clone())
                .chain(
                    r.not_made
                        .iter()
                        .map(|n| format!("{}: {}", n.title, n.reason)),
                )
                .collect();
            Some(format!(
                "Stories for the items added in CoderHelm weren't made: {} Press Create on the voyage to give what Jira asks for.",
                why.join(" ")
            ))
        }
        Ok(_) => None,
        Err(s) => {
            warn!(voyage_id, status = %s, "epic sync: new items' stories not made");
            None
        }
    };
    if let Some(n) = note {
        if let Ok(Some(v)) = ctx.rows.load(&ctx.team, voyage_id).await {
            let mut s = v.sync.clone();
            s.reason = if s.reason.is_empty() {
                n
            } else {
                format!("{} {n}", s.reason)
            };
            let _ = ctx.rows.save_sync(&ctx.team, voyage_id, &s).await;
        }
    }
}

fn r_blocked(r: &crate::routes::voyages::CreateResult) -> bool {
    r.made.is_empty() && r.checks.iter().any(|c| !c.ok)
}

/// Stops a run the usual way (it ends at its next checkpoint as cancelled
/// by the person who kept Jira's side).
pub async fn stop_run(state: &Arc<AppState>, claims: &Claims, run_id: &str) {
    let r = crate::routes::api::cancel_run(
        axum::extract::State(state.clone()),
        axum::Extension(claims.clone()),
        axum::extract::Path(run_id.to_string()),
    )
    .await;
    if let Err(s) = r {
        info!(run_id, status = %s, "epic sync: the run had ended already");
    }
}

/// A Jira event for a voyage synced with an epic: the event's issue is a
/// child (known or new) or the epic. `None` when no synced voyage cares.
pub async fn on_jira_event(ctx: &Ctx, payload: &Value) -> Option<super::tickets::Hook> {
    let key = payload["issue"]["key"].as_str()?.to_string();
    // The epic itself.
    let mut voyage = ctx
        .rows
        .find_by_epic(&ctx.team, &key)
        .await
        .ok()
        .and_then(|v| v.into_iter().next());
    // A known child.
    if voyage.is_none() {
        if let Ok(Some((vid, _))) = ctx.rows.find_by_ticket(&ctx.team, &key).await {
            if let Ok(Some(v)) = ctx.rows.load(&ctx.team, &vid).await {
                if v.settings.tracker.jira && v.settings.tracker.jira_epic.is_some() {
                    voyage = Some(vid);
                }
            }
        }
    }
    // A new child: its parent is a synced epic.
    if voyage.is_none() {
        if let Some(parent) = common::voyage_sync::epic::event_parent(payload) {
            voyage = ctx
                .rows
                .find_by_epic(&ctx.team, &parent)
                .await
                .ok()
                .and_then(|v| v.into_iter().next());
        }
    }
    let vid = voyage?;
    let p = ports(ctx);
    if let Err(e) = epic_run::on_event(&p, &vid, payload).await {
        info!(voyage = %vid, key, "epic sync event: {e}");
    }
    // A released item's trigger label still starts its run the usual way.
    let label_added = payload["changelog"]["items"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|i| i["field"] == "labels");
    Some(if label_added {
        super::tickets::Hook::Continue
    } else {
        super::tickets::Hook::Stop
    })
}

#[cfg(test)]
#[path = "epic_sync_tests.rs"]
mod tests;
