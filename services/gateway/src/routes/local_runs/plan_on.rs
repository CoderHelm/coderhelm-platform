//! Where a run's plan is written (`runner_api::plan_here`): the plan a
//! machine sends back, the run page's choice before the plan starts, and
//! the facts the run page shows (which model planned and coded, where the
//! plan was written and why).

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use common::local_runs::store::{action, RunRecord, Tables};
use runner_api::plan_here::{
    PlanOn, PlanReason, PlanReview, PlanReviewOutcome, PlanSubmit, PlanTaken, PLAN_MAX_BYTES,
    PLAN_REVIEWS_MAX, PLAN_REVIEW_MAX_BYTES, PLAN_ROUND,
};
use runner_api::run::RoundKind;
use runner_api::{ErrorBody, ErrorCode};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tracing::warn;

use super::{fail, now, ok, tables, unavailable, Shared};
use crate::models::Claims;
use crate::AppState;

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

/// The team's models a person's machine runs on: `(planning, coding)`.
pub async fn team_models(state: &AppState, team: &str) -> (String, String) {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s(team))
        .key("sk", s("SETTINGS#MODEL_PROVIDER"))
        .send()
        .await
        .ok()
        .and_then(|r| r.item().cloned());
    common::plan_model::team_local_models(item.as_ref())
}

/// The blob a machine's plan is kept in, as the worker reads it
/// (`worker::passes::local_run::plan_here::Draft`).
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Draft {
    text: String,
    folder: String,
    model: String,
    #[serde(default)]
    reviews: Vec<PlanReview>,
}

/// The reviews as they are kept: capped, and one that holds what looks like
/// a secret counts as one that gave no answer.
fn kept_reviews(sent: Vec<PlanReview>) -> Vec<PlanReview> {
    let cut = |t: &str, n: usize| common::truncate_str(t.trim(), n).to_string();
    sent.into_iter()
        .take(PLAN_REVIEWS_MAX)
        .map(|r| {
            let mut kept = PlanReview {
                name: cut(&r.name, 120),
                repo: cut(&r.repo, 200),
                path: cut(&r.path, 400),
                outcome: r.outcome,
                answer: cut(&r.answer, PLAN_REVIEW_MAX_BYTES),
            };
            let usable = !kept.answer.is_empty()
                && runner_api::scan::secret_hits("review.md", &kept.answer).is_empty();
            if kept.outcome != PlanReviewOutcome::Answered {
                kept.answer = String::new();
            } else if !usable {
                kept.outcome = PlanReviewOutcome::Failed;
                kept.answer = String::new();
            }
            kept
        })
        .collect()
}

/// `POST /api/runner/runs/{run_id}/plan`: the plan a plan round wrote. The
/// round's lease must still be this machine's; the text is scanned for
/// secrets and capped. The machine then finishes the round as `done`, and
/// the run goes on from this plan.
#[utoipa::path(post, path = "/api/runner/runs/{run_id}/plan", tag = "Runner",
    params(("run_id" = String, Path)), request_body = PlanSubmit,
    responses((status = 200, body = PlanTaken), (status = 400, body = ErrorBody), (status = 409, body = ErrorBody)))]
pub async fn plan(
    State(state): State<Shared>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
    Json(req): Json<PlanSubmit>,
) -> Response {
    let c = match super::runner::caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let rec = match super::runner::held_run(&state, &c, &run_id, req.round, req.epoch).await {
        Ok(r) => r,
        Err(r) => return r,
    };
    if rec.kind != RoundKind::Plan || req.round != PLAN_ROUND {
        return fail(
            StatusCode::CONFLICT,
            ErrorCode::Invalid,
            "This round doesn't write a plan.",
        );
    }
    if req.text.trim().is_empty() || req.text.len() > PLAN_MAX_BYTES {
        return fail(
            StatusCode::BAD_REQUEST,
            ErrorCode::Invalid,
            "A plan is some text, at most 200 KB.",
        );
    }
    // What a machine sends is scanned as any upload is: a plan that holds
    // a secret is refused, never kept.
    if !runner_api::scan::secret_hits("plan.md", &req.text).is_empty() {
        return fail(
            StatusCode::BAD_REQUEST,
            ErrorCode::UploadRefused,
            "The plan holds what looks like a secret; it wasn't kept.",
        );
    }
    let team = c.device.team_id.clone();
    let t = tables(&state);
    let folder = common::truncate_str(req.folder.trim(), 200).to_string();
    let model = common::truncate_str(req.model.trim(), 80).to_string();
    let draft = Draft {
        text: req.text,
        folder: folder.clone(),
        model: model.clone(),
        reviews: kept_reviews(req.reviews),
    };
    if let Err(e) = t
        .put_blob(
            &Tables::blob_key(&team, &run_id, PLAN_ROUND, "plan"),
            &draft,
        )
        .await
    {
        return unavailable("Plan not kept", e);
    }
    let mut sets = vec![("plan_folder", s(&folder)), ("plan_state", s("done"))];
    if !model.is_empty() {
        sets.push(("planned_with", s(&model)));
    }
    let _ = t.set_run(&team, &run_id, &sets).await;
    t.audit(
        &team,
        &format!("runner:{}", c.device.device_id),
        action::LOCAL_RUN_FINISHED,
        &run_id,
        "plan",
    )
    .await;
    ok(PlanTaken { taken: true })
}

/// `{ "on": "mac" | "cloud" }`.
#[derive(Debug, Deserialize, utoipa::ToSchema)]
pub struct PlanOnBody {
    pub on: String,
}

/// What a choice did: where the plan is written now, and its state.
#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct PlanOnAnswer {
    pub on: String,
    pub state: String,
}

/// Where a run's plan stands, read from its record.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PlanFacts {
    pub on: String,
    pub reason: String,
    pub state: String,
    pub choice: String,
    pub current_pass: String,
    pub status: String,
    pub planned_with: String,
}

impl PlanFacts {
    pub fn of(item: &HashMap<String, AttributeValue>) -> Self {
        let g = |k: &str| {
            item.get(k)
                .and_then(|v| v.as_s().ok())
                .cloned()
                .unwrap_or_default()
        };
        PlanFacts {
            on: g("plan_on"),
            reason: g("plan_reason"),
            state: g("plan_state"),
            choice: g("plan_choice"),
            current_pass: g("current_pass"),
            status: g("status"),
            planned_with: g("planned_with"),
        }
    }

    /// Whether the plan can still move: not written yet, not being written
    /// on a machine, not under way in the cloud.
    pub fn can_move(&self) -> Result<(), &'static str> {
        let ended = matches!(
            self.status.as_str(),
            "completed" | "failed" | "cancelled" | "closed" | "stopped"
        );
        if ended || !self.planned_with.is_empty() || self.state == "running" || self.state == "done"
        {
            return Err("The plan has started.");
        }
        let past_plan = !matches!(
            self.current_pass.as_str(),
            "" | "triage" | "planner" | "plan"
        );
        let planning_here = self.on == PlanOn::Cloud.as_str() && self.current_pass == "plan";
        if past_plan || planning_here {
            return Err("The plan has started.");
        }
        Ok(())
    }
}

/// `POST /api/runs/{run_id}/local/plan-on`: "Plan on CoderHelm instead" or
/// "Plan on my Mac instead", before the plan starts or while it waits for
/// the Mac. The Mac only for the run's assignee, and only while one of
/// their machines is online: otherwise it says so and offers CoderHelm.
#[utoipa::path(post, path = "/api/runs/{run_id}/local/plan-on", tag = "Local runs",
    params(("run_id" = String, Path)), request_body = PlanOnBody,
    responses((status = 200, body = PlanOnAnswer), (status = 403, body = ErrorBody), (status = 409, body = ErrorBody)))]
pub async fn run_plan_on(
    State(state): State<Shared>,
    Extension(claims): Extension<Claims>,
    Path(run_id): Path<String>,
    Json(body): Json<PlanOnBody>,
) -> Response {
    if claims.require_role(1).is_err() {
        return fail(
            StatusCode::FORBIDDEN,
            ErrorCode::NotYours,
            "Your role can't do that.",
        );
    }
    let Some(on) = PlanOn::parse(&body.on) else {
        return fail(
            StatusCode::BAD_REQUEST,
            ErrorCode::Invalid,
            "Plan on is mac or cloud.",
        );
    };
    let team = claims.team_id.clone();
    let item = match state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", s(&team))
        .key("run_id", s(&run_id))
        .consistent_read(true)
        .send()
        .await
    {
        Ok(r) => match r.item() {
            Some(i) => i.clone(),
            None => return fail(StatusCode::NOT_FOUND, ErrorCode::Invalid, "No such run."),
        },
        Err(e) => return unavailable("Run not read", e),
    };
    let facts = PlanFacts::of(&item);
    if let Err(why) = facts.can_move() {
        return fail(StatusCode::CONFLICT, ErrorCode::Invalid, why);
    }
    let rec = RunRecord::from_item(&item);
    let t = tables(&state);
    let assignee = if rec.assignee_id.is_empty() {
        rec.person.clone()
    } else {
        rec.assignee_id.clone()
    };
    let waiting_on_mac = facts.on == PlanOn::Mac.as_str() && facts.state == "waiting";
    match on {
        PlanOn::Cloud => {
            if waiting_on_mac {
                // The round waiting for the Mac goes; the cloud plans it.
                if let Err(e) = super::send_to_cloud(
                    &state,
                    &team,
                    &run_id,
                    PLAN_ROUND,
                    runner_api::machines::RouteReason::OverrideCloud.as_str(),
                )
                .await
                {
                    return unavailable("Plan not moved to the cloud", e);
                }
            }
            let _ = t
                .set_run(&team, &run_id, &[("plan_choice", s("cloud"))])
                .await;
        }
        PlanOn::Mac => {
            if !assignee.is_empty() && assignee != claims.sub {
                return fail(
                    StatusCode::FORBIDDEN,
                    ErrorCode::NotYours,
                    "Only the person it's assigned to can plan it on their Mac.",
                );
            }
            if !waiting_on_mac {
                let online = match mac_online(&t, &team, &claims.sub).await {
                    Ok(o) => o,
                    Err(e) => return unavailable("Machines not read for planning on a Mac", e),
                };
                if !online {
                    return (
                        StatusCode::CONFLICT,
                        Json(json!({
                            "code": "invalid",
                            "message": "Your Mac is offline.",
                            "offer": "cloud",
                        })),
                    )
                        .into_response();
                }
            }
            let _ = t
                .set_run(&team, &run_id, &[("plan_choice", s("mac"))])
                .await;
        }
    }
    t.audit(
        &team,
        &claims.email,
        action::WHERE_CHOSEN,
        &run_id,
        &format!("plan on {}", on.as_str()),
    )
    .await;
    let state_now = match on {
        PlanOn::Cloud if waiting_on_mac => "",
        _ => facts.state.as_str(),
    };
    ok(PlanOnAnswer {
        on: on.as_str().into(),
        state: state_now.into(),
    })
}

/// One of the person's machines was heard from just now and isn't paused;
/// or why the machines couldn't be read (never "offline" from a failed
/// read).
async fn mac_online(t: &Tables, team: &str, person: &str) -> Result<bool, String> {
    let devices = t.devices(team).await?;
    let n = now();
    Ok(devices.iter().any(|d| {
        d.person_id == person
            && d.active()
            && !d.paused
            && n - d.last_seen <= common::local_runs::route::ONLINE_SECS
    }))
}

/// Which models a run's plan and code ran on, and why when one isn't the
/// model asked for. Each empty until known.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, utoipa::ToSchema)]
pub struct RunModels {
    /// The model that wrote the plan, such as `claude-opus-5-6`.
    #[schema(example = "claude-opus-5-6")]
    pub planned_with: String,
    /// Why the plan ran on another model than the one set, in a sentence.
    #[schema(example = "")]
    pub plan_model_note: String,
    /// The model that wrote the code.
    #[schema(example = "claude-opus-5-6")]
    pub coded_with: String,
    /// Why the code ran on another model than the one set.
    #[schema(example = "")]
    pub code_model_note: String,
}

/// Where a run's plan is written, and why.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, utoipa::ToSchema)]
pub struct PlanWhere {
    /// `mac` (the assignee's own machine), `cloud`, or empty before it is
    /// decided.
    #[schema(example = "mac")]
    pub on: String,
    /// Why: `mac_setting`, `chose_mac`, `chose_cloud`, `setting_off`,
    /// `not_local`, `mac_offline`, `mac_busy`, `mac_not_ready` or
    /// `mac_stopped`.
    #[schema(example = "mac_setting")]
    pub reason: String,
    /// The reason in a few words.
    #[schema(example = "Plan on this Mac too is on")]
    pub reason_words: String,
    /// The machine writing it, as its person named it.
    #[schema(example = "MacBook Pro")]
    pub machine: String,
    /// The plan folder on that machine, as `~/code`.
    #[schema(example = "~/code")]
    pub folder: String,
    /// A one-off choice for this run: `mac`, `cloud` or empty.
    #[schema(example = "")]
    pub choice: String,
    /// `waiting` (for the machine), `running`, `done`, or empty.
    #[schema(example = "running")]
    pub state: String,
}

/// Why the cloud planned a run with no assignee, after "Planned in
/// CoderHelm's cloud: ".
pub fn no_assignee_words(ticket: &str, source: &str) -> String {
    let tracker = match source {
        "jira" => " in Jira",
        "github" => " on GitHub",
        _ => "",
    };
    if ticket.trim().is_empty() {
        return PlanReason::NoAssignee.words().to_string();
    }
    format!("no assignee was found for {}{tracker}", ticket.trim())
}

/// The run page's facts about its models and its plan's place
/// (`GET /api/runs/{run_id}`).
pub fn run_facts(item: &HashMap<String, AttributeValue>) -> (RunModels, PlanWhere) {
    let g = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let reason = g("plan_reason");
    let reason_words = match PlanReason::parse(&reason) {
        Some(PlanReason::NoAssignee) => no_assignee_words(&g("ticket_id"), &g("ticket_source")),
        Some(r) => r.words().to_string(),
        None => String::new(),
    };
    (
        RunModels {
            planned_with: g("planned_with"),
            plan_model_note: g("plan_model_note"),
            coded_with: g("coded_with"),
            code_model_note: g("code_model_note"),
        },
        PlanWhere {
            on: g("plan_on"),
            reason,
            reason_words,
            machine: g("plan_machine"),
            folder: g("plan_folder"),
            choice: g("plan_choice"),
            state: g("plan_state"),
        },
    )
}

/// Records which model a round on a machine ran on (its first progress
/// summary), as the plan's or the code's.
pub async fn record_round_model(
    t: &Tables,
    team: &str,
    run_id: &str,
    kind: RoundKind,
    model: &str,
    note: &str,
) {
    if model.trim().is_empty() {
        return;
    }
    let (m, n) = if kind == RoundKind::Plan {
        ("planned_with", "plan_model_note")
    } else {
        ("coded_with", "code_model_note")
    };
    if let Err(e) = t
        .set_run(team, run_id, &[(m, s(model)), (n, s(note))])
        .await
    {
        warn!(error = %e, "Which model ran wasn't kept");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_review_with_no_answer_is_never_kept_as_one() {
        let r = |answer: &str| PlanReview {
            name: "Payments".into(),
            outcome: PlanReviewOutcome::Answered,
            answer: answer.into(),
            ..Default::default()
        };
        let kept = kept_reviews(vec![r("none"), r("  "), r("a"), r("b"), r("c")]);
        assert_eq!(kept.len(), PLAN_REVIEWS_MAX);
        assert_eq!(kept[0].outcome, PlanReviewOutcome::Answered);
        assert_eq!(kept[1].outcome, PlanReviewOutcome::Failed);
    }

    fn facts(on: &str, state: &str, pass: &str) -> PlanFacts {
        PlanFacts {
            on: on.into(),
            state: state.into(),
            current_pass: pass.into(),
            status: "running".into(),
            ..Default::default()
        }
    }

    #[test]
    fn the_plan_moves_before_it_starts_or_while_it_waits_for_the_mac() {
        assert_eq!(facts("", "", "triage").can_move(), Ok(()));
        assert_eq!(facts("mac", "waiting", "plan").can_move(), Ok(()));
        assert!(facts("mac", "running", "plan").can_move().is_err());
        assert!(facts("cloud", "", "plan").can_move().is_err());
        assert!(facts("", "", "implement").can_move().is_err());
        let mut done = facts("", "", "triage");
        done.planned_with = "claude-opus-5-5".into();
        assert!(done.can_move().is_err());
    }

    #[test]
    fn a_run_with_no_assignee_says_so_on_the_run_page() {
        let item: HashMap<String, AttributeValue> = [
            ("plan_on", "cloud"),
            ("plan_reason", "no_assignee"),
            ("plan_state", "done"),
            ("ticket_id", "SHOP-412"),
            ("ticket_source", "jira"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), AttributeValue::S(v.into())))
        .collect();
        let (_, w) = run_facts(&item);
        assert_eq!(w.reason, "no_assignee");
        assert_eq!(w.reason_words, "no assignee was found for SHOP-412 in Jira");
        assert_eq!(
            super::no_assignee_words("GH-7", "github"),
            "no assignee was found for GH-7 on GitHub"
        );
    }

    #[test]
    fn the_run_page_reads_both_models_and_where_the_plan_was_written() {
        let item: HashMap<String, AttributeValue> = [
            ("planned_with", "claude-sonnet-5-5"),
            (
                "plan_model_note",
                "Sonnet 5.5: your Claude plan doesn't include Opus 5.5",
            ),
            ("coded_with", "claude-opus-5-5"),
            ("plan_on", "cloud"),
            ("plan_reason", "mac_offline"),
            ("plan_folder", "~/code"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), s(v)))
        .collect();
        assert_eq!(
            run_facts(&item),
            (
                RunModels {
                    planned_with: "claude-sonnet-5-5".into(),
                    plan_model_note: "Sonnet 5.5: your Claude plan doesn't include Opus 5.5".into(),
                    coded_with: "claude-opus-5-5".into(),
                    code_model_note: String::new(),
                },
                PlanWhere {
                    on: "cloud".into(),
                    reason: "mac_offline".into(),
                    reason_words: "your Mac was offline".into(),
                    folder: "~/code".into(),
                    ..Default::default()
                }
            )
        );
    }
}
