//! Handing a run between CoderHelm and the person, both ways
//! (`runner_api::handed`).
//!
//! - `POST /api/runner/runs/{run_id}/takeover`: the machine's person takes
//!   their run over from the terminal (`coderhelm takeover`), as their own
//!   click would (`session::takeover_as`).
//! - `POST /api/runner/runs/{run_id}/handed`: the copy a machine kept at a
//!   takeover ([`HandedKind::Copy`]), or the person's changes given back
//!   ([`HandedKind::GiveBack`]). Only while the run is taken over by the
//!   machine's own person; the gate checks it like any upload (secrets and
//!   refused paths refuse it; the person's own files are never held as out
//!   of the plan). A give-back keeps it as the run's checkpoint, ends the
//!   takeover and moves the run on from it.
//! - `POST /api/runs/{run_id}/local/giveback`: "Give it back" on the run
//!   page. When a machine keeps the copy, it is told in its next poll
//!   (`give_back`) and sends it; with no copy anywhere the run goes on from
//!   its branch as it is.

use std::collections::BTreeSet;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::{Extension, Json};
use common::local_runs::gate;
use common::local_runs::store::{Accepted, RunRecord, Tables};
use runner_api::handed::{HandedAnswer, HandedKind, HandedPost};
use runner_api::machines::LocalState;
use runner_api::run::Brief;
use runner_api::upload::{UploadKind, UploadRequest, Verdict};
use runner_api::{ErrorBody, ErrorCode};
use serde_json::json;

use super::runner::{caller, to_accepted};
use super::{fail, ok, tables, unavailable, Shared};
use crate::models::Claims;
use crate::AppState;

/// The audit log's words.
pub const HANDED_COPY: &str = "local_run_copy_kept";
pub const GIVEN_BACK: &str = "local_run_given_back";

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

/// A run's own text field; empty when unset or not read.
async fn field(state: &AppState, team: &str, run: &str, k: &str) -> String {
    try_field(state, team, run, k).await.unwrap_or_default()
}

/// A run's own text field, empty when unset, or the read's error (a failed
/// read is never "no machine keeps a copy" or "nothing kept").
async fn try_field(state: &AppState, team: &str, run: &str, k: &str) -> Result<String, String> {
    let o = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", s(team))
        .key("run_id", s(run))
        .consistent_read(true)
        .send()
        .await
        .map_err(|e| e.to_string())?;
    Ok(o.item()
        .and_then(|i| i.get(k))
        .and_then(|v| v.as_s().ok().cloned())
        .unwrap_or_default())
}

/// Whether `rec` is taken over by `person`, read with the takeover's own
/// fields.
async fn taken_by(state: &AppState, team: &str, rec: &RunRecord, person: &str) -> bool {
    rec.state == Some(LocalState::TakenOver)
        && field(state, team, &rec.run_id, "local_taken_over_by").await == person
}

/// `POST /api/runner/runs/{run_id}/takeover`.
#[utoipa::path(post, path = "/api/runner/runs/{run_id}/takeover", tag = "Runner",
    params(("run_id" = String, Path)),
    responses((status = 200, body = runner_api::handed::TakeoverAnswer),
        (status = 403, body = ErrorBody), (status = 404, body = ErrorBody), (status = 409, body = ErrorBody)))]
pub async fn runner_takeover(
    State(state): State<Shared>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    super::dash::by_hand(&state, &c.device.team_id, &c.device.person_id).await;
    super::session::takeover_as(&state, &c.member, &run_id).await
}

/// The words a give-back answers.
fn back_words(changed: bool) -> String {
    if changed {
        "CoderHelm has your changes and goes on from them.".into()
    } else {
        "Nothing changed in the copy; CoderHelm goes on from the run's branch.".into()
    }
}

/// `POST /api/runner/runs/{run_id}/handed`.
#[utoipa::path(post, path = "/api/runner/runs/{run_id}/handed", tag = "Runner", request_body = HandedPost,
    params(("run_id" = String, Path)),
    responses((status = 200, body = HandedAnswer), (status = 403, body = ErrorBody), (status = 409, body = ErrorBody)))]
pub async fn handed(
    State(state): State<Shared>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
    Json(req): Json<HandedPost>,
) -> Response {
    let c = match caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let team_id = c.device.team_id.clone();
    let person = c.device.person_id.clone();
    let t = tables(&state);
    let rec = match t.run_local(&team_id, &run_id).await {
        Ok(Some(r)) => r,
        Ok(None) => {
            return fail(
                StatusCode::NOT_FOUND,
                ErrorCode::Invalid,
                "There's no such run on your team.",
            )
        }
        Err(e) => return unavailable("Run not read for a hand-off", e),
    };
    if !taken_by(&state, &team_id, &rec, &person).await {
        return fail(
            StatusCode::CONFLICT,
            ErrorCode::EpochMoved,
            "This run isn't taken over by you now, so there is nothing to hand back.",
        );
    }
    if req.kind == HandedKind::Copy
        && field(&state, &team_id, &run_id, "local_handed_device").await != c.device.device_id
    {
        return fail(
            StatusCode::CONFLICT,
            ErrorCode::EpochMoved,
            "This machine wasn't working the run when it was taken over.",
        );
    }
    let brief: Option<Brief> = t
        .blob(&Tables::blob_key(&team_id, &run_id, req.round, "brief"))
        .await
        .unwrap_or(None);
    let Some(brief) = brief else {
        return fail(
            StatusCode::CONFLICT,
            ErrorCode::Invalid,
            "That round isn't this run's.",
        );
    };
    if brief.base_sha != req.base_sha
        || req.diff_hash != runner_api::upload::diff_hash(&req.commits)
    {
        return fail(
            StatusCode::BAD_REQUEST,
            ErrorCode::Invalid,
            "The copy doesn't match its round's start.",
        );
    }
    let changed: BTreeSet<String> = req
        .commits
        .iter()
        .flat_map(|c| c.files.iter().map(|f| f.path.clone()))
        .filter_map(|p| runner_api::paths::normal(&p))
        .collect();
    let mut key = String::new();
    if !req.commits.is_empty() {
        let team = match super::team(&state, &team_id).await {
            Ok(t) => t,
            Err(e) => return unavailable("Team policy not read for a hand-off", e),
        };
        let Some(installation) = super::session::team_installation(&state, &team_id).await else {
            return unavailable("GitHub installation not read for a hand-off", "missing");
        };
        let login = c.member.github_login.clone().unwrap_or_default();
        match super::github_permission(&state, installation, &rec.repo, &login).await {
            Ok(p) if super::can_read(&p) => {}
            Ok(_) => {
                return fail(
                    StatusCode::FORBIDDEN,
                    ErrorCode::NotYours,
                    "You can't read this repository on GitHub any more.",
                )
            }
            Err(e) => return unavailable("GitHub access not checked", e),
        }
        let before = match super::runner::before_texts(
            &state,
            installation,
            &rec.repo,
            &brief.base_sha,
            &changed,
        )
        .await
        {
            Ok(b) => b,
            Err(e) => return unavailable("Base files not read for a hand-off", e),
        };
        let up = UploadRequest {
            round: req.round,
            epoch: rec.lease.epoch,
            kind: UploadKind::Checkpoint,
            base_sha: req.base_sha.clone(),
            diff_hash: req.diff_hash.clone(),
            commits: req.commits.clone(),
            repo: String::new(),
            recheck: None,
        };
        // The person's own changes: every file they touched is in scope.
        let scope: Vec<String> = changed.iter().cloned().collect();
        let outcome = gate::check(
            &up,
            &gate::Context {
                repo: &rec.repo,
                base_sha: &brief.base_sha,
                posted_hash: None,
                plan_files: &scope,
                scope: &scope,
                policy: &team.policy.local_runs,
                before: &before,
            },
        );
        if outcome.verdict == Verdict::Refused {
            return ok(HandedAnswer {
                verdict: Verdict::Refused,
                notes: outcome.notes,
                message: "CoderHelm didn't take the copy; nothing changed on the run.".into(),
            });
        }
        let name = match req.kind {
            HandedKind::Copy => "handed-copy",
            HandedKind::GiveBack => "given-back",
        };
        key = Tables::blob_key(&team_id, &run_id, req.round, name);
        let kept = Accepted {
            base_sha: brief.base_sha.clone(),
            repo: rec.repo.clone(),
            installation_id: installation,
            person_id: person.clone(),
            commits: to_accepted(&outcome),
            recheck: None,
            lockfiles: Default::default(),
        };
        if let Err(e) = t.put_blob(&key, &kept).await {
            return unavailable("Hand-off copy not kept", e);
        }
    }
    match req.kind {
        HandedKind::Copy => {
            if !key.is_empty() {
                let _ = t
                    .set_run(&team_id, &run_id, &[("local_checkpoint", s(&key))])
                    .await;
            }
            t.audit(
                &team_id,
                &format!("runner:{}", c.device.device_id),
                HANDED_COPY,
                &run_id,
                &format!("{} files", changed.len()),
            )
            .await;
            ok(HandedAnswer {
                verdict: Verdict::Accepted,
                notes: Vec::new(),
                message: "CoderHelm has the work so far; the copy is yours.".into(),
            })
        }
        HandedKind::GiveBack => {
            if let Err(r) = resume(&state, &team_id, &run_id, &rec, &key, &c.member.email).await {
                return r;
            }
            ok(HandedAnswer {
                verdict: Verdict::Accepted,
                notes: Vec::new(),
                message: back_words(!key.is_empty()),
            })
        }
    }
}

/// Ends the takeover and moves the run on: from `checkpoint` (the person's
/// changes) when there is one, else from its branch as it is.
async fn resume(
    state: &AppState,
    team: &str,
    run_id: &str,
    rec: &RunRecord,
    checkpoint: &str,
    actor: &str,
) -> Result<(), Response> {
    let t = tables(state);
    // Only while still taken over: a second give-back finds it done.
    let r = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", s(team))
        .key("run_id", s(run_id))
        .update_expression(
            "SET local_state = :running, local_checkpoint = :cp, local_give_back_at = :e, local_handed_device = :e, #s = :st, status_run_id = :sri, updated_at = :t REMOVE waiting_on",
        )
        .condition_expression("local_state = :taken")
        .expression_attribute_names("#s", "status")
        .expression_attribute_values(":running", s("running"))
        .expression_attribute_values(":taken", s("taken_over"))
        .expression_attribute_values(":cp", s(checkpoint))
        .expression_attribute_values(":e", s(""))
        .expression_attribute_values(":st", s(common::run_status::RUNNING))
        .expression_attribute_values(
            ":sri",
            common::run_ending::restored_sri(common::run_status::RUNNING, run_id),
        )
        .expression_attribute_values(":t", s(&chrono::Utc::now().to_rfc3339()))
        .send()
        .await;
    if let Err(e) = r {
        let done = matches!(
            e.as_service_error(),
            Some(aws_sdk_dynamodb::operation::update_item::UpdateItemError::ConditionalCheckFailedException(_))
        );
        return Err(if done {
            fail(
                StatusCode::CONFLICT,
                ErrorCode::EpochMoved,
                "This run was already given back.",
            )
        } else {
            unavailable(
                "Run not given back",
                aws_sdk_dynamodb::error::DisplayErrorContext(&e),
            )
        });
    }
    if let Err(e) = super::send_to_cloud(
        state,
        team,
        run_id,
        rec.round,
        runner_api::machines::RouteReason::HandedBack.as_str(),
    )
    .await
    {
        return Err(unavailable("Given-back run not moved on", e));
    }
    t.audit(
        team,
        actor,
        GIVEN_BACK,
        run_id,
        if checkpoint.is_empty() {
            "from_branch"
        } else {
            "with_changes"
        },
    )
    .await;
    Ok(())
}

/// `POST /api/runs/{run_id}/local/giveback`.
#[utoipa::path(post, path = "/api/runs/{run_id}/local/giveback", tag = "Local runs",
    params(("run_id" = String, Path)),
    responses((status = 200, description = "`waiting_for` names the machine that sends the copy; empty when the run already went on", body = Object),
        (status = 403, body = ErrorBody), (status = 409, body = ErrorBody)))]
pub async fn give_back(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    Path(run_id): Path<String>,
) -> Response {
    if claims.require_role(1).is_err() {
        return fail(
            StatusCode::FORBIDDEN,
            ErrorCode::NotYours,
            "Your role can't do that.",
        );
    }
    let team = claims.team_id.clone();
    let t = tables(&state);
    let rec = match t.run_local(&team, &run_id).await {
        Ok(Some(r)) => r,
        Ok(None) => {
            return fail(
                StatusCode::NOT_FOUND,
                ErrorCode::Invalid,
                "There's no such run on your team.",
            )
        }
        Err(e) => return unavailable("Run not read", e),
    };
    if !taken_by(&state, &team, &rec, &claims.sub).await {
        return fail(
            StatusCode::CONFLICT,
            ErrorCode::Invalid,
            "Only the person who took this run over can give it back.",
        );
    }
    let device = match try_field(&state, &team, &run_id, "local_handed_device").await {
        Ok(d) => d,
        Err(e) => return unavailable("Run's machine not read for a give-back", e),
    };
    let machine = if device.is_empty() {
        None
    } else {
        match t.device(&team, &device).await {
            Ok(d) => d,
            Err(e) => return unavailable("Machine not read for a give-back", e),
        }
    };
    match machine.filter(|d| d.state == "active") {
        Some(d) => {
            // The machine keeps the copy: it sends it at its next poll.
            let at = chrono::Utc::now().to_rfc3339();
            if let Err(e) = t
                .set_run(&team, &run_id, &[("local_give_back_at", s(&at))])
                .await
            {
                return unavailable("Give-back not recorded", e);
            }
            ok(json!({
                "waiting_for": d.machine_name,
                "message": format!("{} sends your changes when it's next online; the run goes on from them.", d.machine_name),
            }))
        }
        None => {
            // No machine keeps a copy: the run goes on from its branch and
            // the last work CoderHelm kept for it.
            let kept = match try_field(&state, &team, &run_id, "local_checkpoint").await {
                Ok(k) => k,
                Err(e) => return unavailable("Kept work not read for a give-back", e),
            };
            match resume(&state, &team, &run_id, &rec, &kept, &claims.email).await {
                Ok(()) => ok(json!({ "waiting_for": "", "message": back_words(!kept.is_empty()) })),
                Err(r) => r,
            }
        }
    }
}

/// The runs among `handed` (the copies a machine keeps) the person gave
/// back on the run page: the poll's `give_back`.
pub async fn asked_back(
    state: &AppState,
    team: &str,
    device: &str,
    handed: &[String],
) -> Vec<String> {
    let mut out = Vec::new();
    for run in handed.iter().take(10) {
        if field(state, team, run, "local_give_back_at")
            .await
            .is_empty()
        {
            continue;
        }
        if field(state, team, run, "local_handed_device").await == device {
            out.push(run.clone());
        }
    }
    out
}
