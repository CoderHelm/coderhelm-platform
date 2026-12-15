//! The Memory page's review list: what local runs (and people in their own
//! sessions) proposed for the team's memory (`common::local_runs::proposals`).
//!
//! - `GET /api/memories/proposals?repo=owner/name`: the proposals, newest
//!   first, with who proposed each, from which run, what it waits for, and
//!   whether the caller may decide. Listing first promotes every proposal
//!   whose outcomes now back it ([`promote_backed`]): its own run's pull
//!   request merged and stayed, and a second run that merged and stayed
//!   proposed the same. Only outcomes the server recorded count.
//! - `POST /api/memories/proposals/:id/keep` and `/dismiss` with
//!   `{repo}`: an admin keeps one (it becomes a memory now) or dismisses it.
//!   The same role as editing memories (`permissions`, capability `memory`).

use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use common::local_runs::proposals::{self, state, Proposal};
use serde::Deserialize;
use serde_json::{json, Value};
use tracing::{info, warn};

use crate::models::Claims;
use crate::AppState;

type Reply = Result<Json<Value>, (StatusCode, Json<Value>)>;

fn fail(status: StatusCode, message: &str) -> (StatusCode, Json<Value>) {
    (status, Json(json!({ "error": message })))
}

/// What a proposal waits for, in words for the page.
pub fn waiting_for(p: &Proposal, own: proposals::Outcome) -> String {
    match p.state.as_str() {
        state::PROMOTED => "Backed by outcomes: it is a memory now.".into(),
        state::KEPT => "Kept by an admin: it is a memory now.".into(),
        state::DISMISSED => "Dismissed.".into(),
        _ if p.run_id.is_empty() => {
            "Suggested from a person's own session: an admin decides.".into()
        }
        _ if own.reverted => "Its pull request was reverted: it won't be promoted.".into(),
        _ if !own.merged => {
            let t = if p.ticket.is_empty() {
                "the run"
            } else {
                &p.ticket
            };
            format!("Waits for {t}'s pull request to merge.")
        }
        _ => "Waits for a second run to find the same.".into(),
    }
}

fn kind_label(kind: &str) -> &'static str {
    match kind {
        "lesson" => "Lesson",
        "flaky" => "Flaky test",
        "build_needs" => "Build needs",
        "fix_location" => "Where a fix belongs",
        _ => "Note",
    }
}

/// One proposal as the page shows it.
pub fn view(p: &Proposal, own: proposals::Outcome) -> Value {
    json!({
        "id": p.id,
        "repo": p.repo,
        "kind": p.kind,
        "kind_label": kind_label(&p.kind),
        "text": p.text,
        "files": p.files,
        "run_id": p.run_id,
        "round": p.round,
        "ticket": p.ticket,
        "proposed_by": p.person_name,
        "via": p.via,
        "created_at": p.created_at,
        "state": p.state,
        "agreeing_runs": p.agreeing_runs,
        "memory_id": p.memory_id,
        "decided_by": p.decided_by,
        "decided_at": p.decided_at,
        "waiting_for": waiting_for(p, own),
    })
}

async fn outcomes(
    state: &AppState,
    team: &str,
) -> std::collections::HashMap<String, proposals::Outcome> {
    let since = (chrono::Utc::now() - chrono::Duration::days(proposals::KEEP_DAYS)).to_rfc3339();
    let store =
        common::rewards::store::Store::new(&state.dynamo, &state.config.settings_table_name);
    match store.events_since(team, &since).await {
        Ok(ev) => proposals::outcomes_of(&ev),
        Err(e) => {
            warn!(error = %e, "Outcomes not read for memory proposals");
            Default::default()
        }
    }
}

/// Promotes every listed proposal its outcomes now back: writes the memory,
/// then marks it promoted with the runs that agreed. One that can't be
/// written stays proposed and is tried at the next listing.
pub async fn promote_backed(
    state: &AppState,
    team: &str,
    all: &mut [Proposal],
    seen: &std::collections::HashMap<String, proposals::Outcome>,
) {
    let snapshot: Vec<Proposal> = all.to_vec();
    for p in all.iter_mut() {
        let Some(runs) = proposals::promotable(p, seen, &snapshot) else {
            continue;
        };
        match super::memory::store_proposed(state, team, p).await {
            Ok(id) => {
                let mut next = p.clone();
                next.state = state::PROMOTED.into();
                next.agreeing_runs = runs;
                next.memory_id = id;
                next.decided_by = "outcomes".into();
                next.decided_at = chrono::Utc::now().to_rfc3339();
                match proposals::decide(
                    &state.dynamo,
                    &state.config.settings_table_name,
                    team,
                    &next,
                    state::PROMOTED,
                )
                .await
                {
                    Ok(true) => {
                        info!(proposal = %p.id, "A memory proposal was promoted on outcomes");
                        *p = next;
                    }
                    Ok(false) => {}
                    Err(e) => warn!(error = %e, "Promotion not recorded"),
                }
            }
            Err((_, e)) => warn!(error = %e, "A promoted proposal wasn't written to memory"),
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct ListQuery {
    #[serde(default)]
    pub repo: Option<String>,
    /// `open` (default): waiting ones; `all`.
    #[serde(default)]
    pub show: Option<String>,
}

/// GET /api/memories/proposals
pub async fn list_proposals(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<ListQuery>,
) -> Reply {
    let repo = q.repo.as_deref().map(str::trim).filter(|r| !r.is_empty());
    let mut all = proposals::list(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
        repo,
    )
    .await
    .map_err(|e| {
        warn!(error = %e, "Memory proposals not listed");
        fail(
            StatusCode::SERVICE_UNAVAILABLE,
            "Proposals couldn't be read just now.",
        )
    })?;
    let seen = outcomes(&state, &claims.team_id).await;
    promote_backed(&state, &claims.team_id, &mut all, &seen).await;
    let open_only = q.show.as_deref() != Some("all");
    let shown: Vec<Value> = all
        .iter()
        .filter(|p| !open_only || p.state == state::PROPOSED)
        .take(200)
        .map(|p| view(p, seen.get(&p.run_id).copied().unwrap_or_default()))
        .collect();
    let waiting = all.iter().filter(|p| p.state == state::PROPOSED).count();
    Ok(Json(json!({
        "proposals": shown,
        "waiting": waiting,
        // Admins decide (the `memory` capability); everyone may read.
        "can_decide": claims.role_level() >= 3,
    })))
}

#[derive(Debug, Deserialize)]
pub struct ProposeBody {
    pub repo: String,
    pub kind: String,
    pub text: String,
    #[serde(default)]
    pub files: Vec<String>,
}

/// POST /api/memories/proposals: "Suggest this to my team" from a person's
/// own session (the MCP tool `propose_memory`). The same checks as a run's
/// proposal; it waits for an admin, since no run's outcome backs it.
pub async fn propose(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<ProposeBody>,
) -> Reply {
    if claims.require_role(1).is_err() {
        return Err(fail(
            StatusCode::FORBIDDEN,
            "Your role can't suggest memories.",
        ));
    }
    let repo = body.repo.trim().to_ascii_lowercase();
    if !runner_api::brain::valid_repo(&repo) {
        return Err(fail(StatusCode::BAD_REQUEST, "repo is owner/name."));
    }
    let text = runner_api::scan::scrub(body.text.trim());
    let files: Vec<String> = body
        .files
        .iter()
        .filter_map(|f| runner_api::paths::normal(f))
        .take(10)
        .collect();
    if let Err(r) = proposals::check(body.kind.trim(), &text, &files, &[]) {
        return Err(fail(StatusCode::BAD_REQUEST, &r.message()));
    }
    match proposals::count_day(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
        &claims.sub,
    )
    .await
    {
        Ok(true) => {}
        Ok(false) => {
            return Err(fail(
                StatusCode::TOO_MANY_REQUESTS,
                "You've suggested the most memories for a day. More tomorrow.",
            ))
        }
        Err(e) => {
            warn!(error = %e, "Proposal count not kept");
            return Err(fail(
                StatusCode::SERVICE_UNAVAILABLE,
                "That couldn't be kept just now.",
            ));
        }
    }
    let p = Proposal {
        id: uuid::Uuid::new_v4().simple().to_string()[..16].to_string(),
        repo,
        kind: body.kind.trim().to_string(),
        text,
        files,
        person_id: claims.sub.clone(),
        person_name: claims.email.clone(),
        via: "session".into(),
        created_at: chrono::Utc::now().to_rfc3339(),
        state: state::PROPOSED.into(),
        ..Default::default()
    };
    proposals::put(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
        &p,
    )
    .await
    .map_err(|e| {
        warn!(error = %e, "Proposal not kept");
        fail(
            StatusCode::SERVICE_UNAVAILABLE,
            "That couldn't be kept just now.",
        )
    })?;
    Ok(Json(
        json!({ "kept_as": "proposal", "id": p.id, "state": p.state }),
    ))
}

#[derive(Debug, Deserialize)]
pub struct DecideBody {
    pub repo: String,
}

async fn find(
    state: &AppState,
    team: &str,
    repo: &str,
    id: &str,
) -> Result<Proposal, (StatusCode, Json<Value>)> {
    proposals::list(
        &state.dynamo,
        &state.config.settings_table_name,
        team,
        Some(repo),
    )
    .await
    .map_err(|_| {
        fail(
            StatusCode::SERVICE_UNAVAILABLE,
            "Proposals couldn't be read just now.",
        )
    })?
    .into_iter()
    .find(|p| p.id == id)
    .ok_or_else(|| fail(StatusCode::NOT_FOUND, "No such proposal."))
}

fn admin(claims: &Claims) -> Result<(), (StatusCode, Json<Value>)> {
    claims.require_role(3).map_err(|_| {
        fail(
            StatusCode::FORBIDDEN,
            "Only admins can change what CoderHelm remembers.",
        )
    })
}

/// POST /api/memories/proposals/:id/keep: it becomes a memory now.
pub async fn keep_proposal(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
    Json(body): Json<DecideBody>,
) -> Reply {
    admin(&claims)?;
    let p = find(&state, &claims.team_id, &body.repo, &id).await?;
    if p.state != state::PROPOSED {
        return Err(fail(StatusCode::CONFLICT, "Someone already decided on it."));
    }
    let memory_id = super::memory::store_proposed(&state, &claims.team_id, &p)
        .await
        .map_err(|(s, m)| fail(s, &m))?;
    let mut next = p.clone();
    next.state = state::KEPT.into();
    next.memory_id = memory_id.clone();
    next.decided_by = claims.email.clone();
    next.decided_at = chrono::Utc::now().to_rfc3339();
    match proposals::decide(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
        &next,
        state::KEPT,
    )
    .await
    {
        Ok(true) => Ok(Json(
            json!({ "state": state::KEPT, "memory_id": memory_id }),
        )),
        Ok(false) => Err(fail(StatusCode::CONFLICT, "Someone already decided on it.")),
        Err(e) => {
            warn!(error = %e, "Kept proposal not recorded");
            Err(fail(
                StatusCode::SERVICE_UNAVAILABLE,
                "That couldn't be saved just now.",
            ))
        }
    }
}

/// POST /api/memories/proposals/:id/dismiss.
pub async fn dismiss_proposal(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
    Json(body): Json<DecideBody>,
) -> Reply {
    admin(&claims)?;
    let p = find(&state, &claims.team_id, &body.repo, &id).await?;
    let mut next = p.clone();
    next.state = state::DISMISSED.into();
    next.decided_by = claims.email.clone();
    next.decided_at = chrono::Utc::now().to_rfc3339();
    match proposals::decide(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
        &next,
        state::DISMISSED,
    )
    .await
    {
        Ok(true) => Ok(Json(json!({ "state": state::DISMISSED }))),
        Ok(false) => Err(fail(StatusCode::CONFLICT, "Someone already decided on it.")),
        Err(e) => {
            warn!(error = %e, "Dismissal not recorded");
            Err(fail(
                StatusCode::SERVICE_UNAVAILABLE,
                "That couldn't be saved just now.",
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(run: &str, st: &str) -> Proposal {
        Proposal {
            id: "p1".into(),
            repo: "acme/web".into(),
            kind: "flaky".into(),
            text: "`SaveForLater.test.tsx` failed once and passed twice".into(),
            run_id: run.into(),
            ticket: "ACME-412".into(),
            person_name: "Dana Ortiz".into(),
            state: st.into(),
            ..Default::default()
        }
    }

    #[test]
    fn the_page_says_what_each_proposal_waits_for() {
        let none = proposals::Outcome::default();
        let merged = proposals::Outcome {
            merged: true,
            reverted: false,
        };
        assert_eq!(
            waiting_for(&p("RUN1", state::PROPOSED), none),
            "Waits for ACME-412's pull request to merge."
        );
        assert_eq!(
            waiting_for(&p("RUN1", state::PROPOSED), merged),
            "Waits for a second run to find the same."
        );
        assert!(waiting_for(&p("", state::PROPOSED), none).contains("an admin decides"));
        assert!(waiting_for(
            &p("RUN1", state::PROPOSED),
            proposals::Outcome {
                merged: true,
                reverted: true
            }
        )
        .contains("reverted"));
        let v = view(&p("RUN1", state::PROPOSED), none);
        assert_eq!(v["proposed_by"], "Dana Ortiz");
        assert_eq!(v["kind_label"], "Flaky test");
        assert_eq!(v["run_id"], "RUN1");
    }
}
