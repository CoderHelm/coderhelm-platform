//! `GET /api/foryou/plan?run=<id>`: a run's real plan, read from the files
//! the planner wrote (`common::plan_view`): its steps per repo with what is
//! done, the files it names and its test steps. For you shows it in two
//! places: the plan a "Draft a plan first" run waits on (with the question
//! to answer to approve it), and the step checklist of a run at work.
//!
//! Same reach as the run page's plan (`GET /api/runs/:id/openspec`): a run
//! of the caller's team, under "view".

use std::sync::Arc;

use axum::{
    extract::{Query, State},
    http::StatusCode,
    Extension, Json,
};
use common::foryou;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::models::Claims;
use crate::AppState;

#[derive(Deserialize)]
pub struct PlanQuery {
    pub run: String,
}

/// The run's plan, and whether it waits for an OK.
pub async fn plan(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<PlanQuery>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let run = q.run.trim();
    if run.is_empty() || run.len() > 64 || !run.chars().all(|c| c.is_ascii_alphanumeric()) {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "That isn't a run id."})),
        ));
    }
    let (files, item) = super::api::read_run_openspec(&state, &claims.team_id, run)
        .await
        .map_err(|c| {
            (
                c,
                Json(json!({"error": "No run with this id in the team."})),
            )
        })?;
    let text = |k: &str| files.get(k).and_then(Value::as_str).unwrap_or_default();
    let view = common::plan_view::parse(text("tasks"), text("design"));
    let st = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let status = st("status");
    let asked = super::api::run_asked(&item);
    Ok(Json(shape(
        run,
        &status,
        &st("ticket_id"),
        asked.as_ref(),
        &view,
    )))
}

/// The answer body: the plan, and the question to answer when the run waits
/// on the plan's OK.
pub fn shape(
    run: &str,
    status: &str,
    ticket: &str,
    asked: Option<&common::run_questions::Asked>,
    view: &common::plan_view::PlanView,
) -> Value {
    let question = asked
        .filter(|_| status == common::run_status::NEEDS_INPUT)
        .and_then(|a| {
            a.questions
                .iter()
                .find(|q| q.question.trim() == foryou::PLAN_QUESTION)
        });
    json!({
        "run_id": run,
        "ticket": (!ticket.is_empty()).then_some(ticket),
        "status": status,
        "ready": !view.is_empty(),
        "awaiting_ok": question.map(|q| json!({
            "question_id": q.id,
            "approve": foryou::PLAN_APPROVE,
            "change": foryou::PLAN_CHANGE,
        })),
        "plan": view,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::run_questions::{Asked, Question};

    fn asked(q: &str) -> Asked {
        Asked {
            questions: vec![Question {
                id: "q1".into(),
                question: q.into(),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    #[test]
    fn a_plan_waiting_for_its_ok_names_the_question_to_answer() {
        let view = common::plan_view::parse("## acme/web\n- [ ] Add the note field", "");
        let a = asked(foryou::PLAN_QUESTION);
        let out = shape(
            "01RUN",
            common::run_status::NEEDS_INPUT,
            "BOOK-112",
            Some(&a),
            &view,
        );
        assert_eq!(out["awaiting_ok"]["question_id"], "q1");
        assert_eq!(out["awaiting_ok"]["approve"], foryou::PLAN_APPROVE);
        assert_eq!(out["plan"]["repos"][0]["repo"], "acme/web");
        assert_eq!(out["ready"], true);
    }

    #[test]
    fn another_question_or_a_running_run_waits_on_no_ok() {
        let view = common::plan_view::parse("- [x] One", "");
        let other = asked("Which coupon wins?");
        let out = shape(
            "01RUN",
            common::run_status::NEEDS_INPUT,
            "",
            Some(&other),
            &view,
        );
        assert!(out["awaiting_ok"].is_null());
        let plan_q = asked(foryou::PLAN_QUESTION);
        let out = shape("01RUN", "running", "", Some(&plan_q), &view);
        assert!(out["awaiting_ok"].is_null());
        assert_eq!(out["plan"]["done"], 1);
    }
}
