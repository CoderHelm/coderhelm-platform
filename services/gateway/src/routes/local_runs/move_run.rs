//! Moving a run the hand-off sent to CoderHelm's cloud to a machine before
//! its coding starts (`common::local_runs::move_run`), from the run page
//! (`POST /api/runs/{run_id}/local/where`), the MCP (`move_run`) and the
//! terminal (`coderhelm move`, `POST /api/runner/runs/{run_id}/move`).
//!
//! The assignee may take it to their own machines ("Run it on my machine
//! instead"); a machine of the team may be picked by an admin or by the
//! machine's owner, where its owner allows that kind of work (the same
//! check as "Run on", `team_route::one_off`). The ask is kept on the run
//! only while the cloud hasn't written any code, an Activity line says who
//! asked for where, and the worker routes the run again (`Tick::Move`).

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::Json;
use common::local_runs::move_run::{self as mv, MoveAsk, MoveTo};
use common::local_runs::store::{action, RunRecord, Write};
use common::local_runs::team_route::{self, TeamMachine};
use runner_api::machines::{Where, WhereRequest};
use runner_api::{ErrorBody, ErrorCode};

use super::{fail, now, tables, unavailable, Shared};
use crate::models::Claims;
use crate::AppState;

type Item = HashMap<String, AttributeValue>;

fn gs(i: &Item, k: &str) -> String {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

fn conflict(msg: &str) -> Response {
    fail(StatusCode::CONFLICT, ErrorCode::Invalid, msg)
}
fn forbidden(msg: &str) -> Response {
    fail(StatusCode::FORBIDDEN, ErrorCode::NotYours, msg)
}
fn invalid(msg: &str) -> Response {
    fail(StatusCode::BAD_REQUEST, ErrorCode::Invalid, msg)
}

/// Whether `where` asks to move a run that is in CoderHelm's cloud (and
/// never went to a machine) to a machine.
pub fn is_move(rec: &RunRecord, to: Where) -> bool {
    to != Where::Cloud
        && rec.executor == runner_api::machines::Executor::Cloud
        && rec.state.is_none()
}

/// The machine `asked` names, by its id, else by its name when exactly one
/// machine the person may pick has it.
pub fn machine_named<'a>(machines: &'a [TeamMachine], asked: &str) -> Option<&'a TeamMachine> {
    let asked = asked.trim();
    if asked.is_empty() {
        return None;
    }
    let live = machines.iter().filter(|m| m.live);
    if let Some(m) = live.clone().find(|m| m.device_id == asked) {
        return Some(m);
    }
    let mut named = live.filter(|m| m.machine_name.eq_ignore_ascii_case(asked));
    match (named.next(), named.next()) {
        (Some(m), None) => Some(m),
        _ => None,
    }
}

/// Where the move goes, checked: the ask kept on the run.
#[allow(clippy::too_many_arguments)]
pub fn ask_for(
    rec: &RunRecord,
    status: &str,
    to: Where,
    machine: Option<&TeamMachine>,
    kind: runner_api::team_work::WorkKind,
    caller_id: &str,
    caller_name: &str,
    caller_is_admin: bool,
    at: i64,
) -> Result<MoveAsk, (StatusCode, String)> {
    let refuse = |c: StatusCode, m: &str| (c, m.to_string());
    match to {
        Where::Cloud => Err(refuse(
            StatusCode::CONFLICT,
            "It already runs in CoderHelm's cloud.",
        )),
        Where::Local | Where::WaitForMachine => {
            let assignee = if rec.assignee_id.is_empty() {
                rec.route_assignee.clone().unwrap_or_default()
            } else {
                rec.assignee_id.clone()
            };
            if assignee.is_empty() || assignee != caller_id {
                return Err(refuse(
                    StatusCode::FORBIDDEN,
                    "Only the person it's assigned to can run it on their machine.",
                ));
            }
            mv::may_move(rec, status, MoveTo::Assignee)
                .map_err(|r| refuse(StatusCode::CONFLICT, r.0))?;
            let first = team_route::first_name(caller_name);
            Ok(MoveAsk {
                to: "local".into(),
                label: if first.is_empty() {
                    "the assignee's machine".into()
                } else {
                    format!("{first}'s machine")
                },
                by: caller_id.into(),
                by_name: caller_name.into(),
                route: String::new(),
                at,
            })
        }
        Where::Machine => {
            let Some(m) = machine else {
                return Err(refuse(
                    StatusCode::BAD_REQUEST,
                    "Name a machine of the team: its id, or its name.",
                ));
            };
            mv::may_move(rec, status, MoveTo::Machine(&m.device_id))
                .map_err(|r| refuse(StatusCode::CONFLICT, r.0))?;
            let route = team_route::one_off(
                std::slice::from_ref(m),
                &m.device_id,
                kind,
                caller_id,
                caller_name,
                caller_is_admin,
            )
            .map_err(|e| refuse(StatusCode::FORBIDDEN, &e))?;
            Ok(MoveAsk {
                to: format!("machine:{}", m.device_id),
                label: team_route::machine_words(&m.person_name, &m.machine_name),
                by: caller_id.into(),
                by_name: caller_name.into(),
                route,
                at,
            })
        }
    }
}

/// Asks the move for `claims`: kept on the run, said in its Activity, and
/// the worker told. Answers the run as the page reads it.
pub async fn ask(
    state: &AppState,
    claims: &Claims,
    item: &Item,
    rec: &RunRecord,
    body: &WhereRequest,
) -> Response {
    let team = &claims.team_id;
    let status = gs(item, "status");
    let machines = if body.to == Where::Machine {
        match super::dash::team_machines(state, team).await {
            Ok(m) => m,
            Err(r) => return r,
        }
    } else {
        Vec::new()
    };
    let machine = body
        .machine
        .as_deref()
        .and_then(|asked| machine_named(&machines, asked));
    if body.to == Where::Machine && machine.is_none() {
        return invalid("That machine isn't one of the team's. Name it by its id or its name.");
    }
    let assignee = rec
        .route_assignee
        .clone()
        .filter(|a| !a.is_empty())
        .unwrap_or_else(|| rec.assignee_id.clone());
    let kind = super::placement::kind_of(item, rec, &assignee);
    let name = super::dash::caller_name(state, claims).await;
    let a = match ask_for(
        rec,
        &status,
        body.to,
        machine,
        kind,
        &claims.sub,
        &name,
        super::dash::is_admin(claims),
        now(),
    ) {
        Ok(a) => a,
        Err((StatusCode::FORBIDDEN, m)) => return forbidden(&m),
        Err((StatusCode::BAD_REQUEST, m)) => return invalid(&m),
        Err((_, m)) => return conflict(&m),
    };
    let t = tables(state);
    match t.ask_move(team, &rec.run_id, &a).await {
        Ok(Write::Done) => {}
        Ok(Write::Refused) => {
            return conflict(
                "Coding already started in CoderHelm's cloud, or a move is already on its way.",
            )
        }
        Err(e) => return unavailable("Move not kept", e),
    }
    let _ = t
        .note(team, &rec.run_id, &mv::asked_note(&a.label, &a.by_name))
        .await;
    t.audit(team, &claims.email, action::MOVE_ASKED, &rec.run_id, &a.to)
        .await;
    let tick = common::messages::WorkerMessage::LocalTick(common::local_runs::TickMessage {
        team_id: team.clone(),
        run_id: rec.run_id.clone(),
        round: 0,
        tick: common::local_runs::Tick::Move,
    });
    if let Err(e) = super::to_worker(state, &tick).await {
        // Nothing moves: the cloud goes on as it was.
        let _ = t.settle_move(team, &rec.run_id).await;
        return unavailable("Move not queued", e);
    }
    super::dash::run_answer_response(state, claims, &rec.run_id).await
}

/// `POST /api/runner/runs/{run_id}/move`: `coderhelm move` from the
/// terminal, as the machine's person ("here" is this machine). The same
/// path as the run page's choice.
#[utoipa::path(post, path = "/api/runner/runs/{run_id}/move", tag = "Runner",
    params(("run_id" = String, Path)), request_body = WhereRequest,
    responses((status = 200, body = runner_api::machines::RunLocal),
        (status = 400, body = ErrorBody), (status = 403, body = ErrorBody),
        (status = 404, body = ErrorBody), (status = 409, body = ErrorBody)))]
pub async fn runner_move(
    State(state): State<Shared>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
    Json(body): Json<WhereRequest>,
) -> Response {
    let c = match super::runner::caller(&state, &headers).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    super::dash::by_hand(&state, &c.device.team_id, &c.device.person_id).await;
    super::dash::where_as(&state, &c.member, &run_id, body).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use runner_api::machines::{Executor, LocalState, RouteReason};
    use runner_api::team_work::WorkKind;

    const AT: i64 = 1_800_000_000;

    fn cloud_run() -> RunRecord {
        RunRecord {
            run_id: "run_412".into(),
            executor: Executor::Cloud,
            route_reason: Some(RouteReason::NoRunner),
            assignee_id: "USER#priya".into(),
            can_move: mv::CAN_ANY.into(),
            ..Default::default()
        }
    }

    fn studio(owner: &str, consent: Vec<WorkKind>) -> TeamMachine {
        TeamMachine {
            device_id: "dev-studio".into(),
            machine_name: "Mac Studio".into(),
            person_id: owner.into(),
            person_name: if owner == "USER#priya" {
                "Priya Raman".into()
            } else {
                "Sam Lee".into()
            },
            live: true,
            consent,
        }
    }

    #[test]
    fn the_assignee_moves_their_own_run_to_their_machines() {
        let a = ask_for(
            &cloud_run(),
            "running",
            Where::Local,
            None,
            WorkKind::Assigned,
            "USER#priya",
            "Priya Raman",
            false,
            AT,
        )
        .unwrap();
        assert_eq!(a.to, "local");
        assert_eq!(a.label, "Priya's machine");
        assert_eq!(a.by_name, "Priya Raman");
        // Someone else's "my machine" is refused.
        let not_theirs = ask_for(
            &cloud_run(),
            "running",
            Where::Local,
            None,
            WorkKind::Assigned,
            "USER#sam",
            "Sam Lee",
            true,
            AT,
        );
        assert_eq!(not_theirs.unwrap_err().0, StatusCode::FORBIDDEN);
    }

    #[test]
    fn a_move_is_refused_once_coding_started_and_without_the_owners_consent() {
        let started = RunRecord {
            cloud_code_started_at: AT - 10,
            ..cloud_run()
        };
        let r = ask_for(
            &started,
            "running",
            Where::Local,
            None,
            WorkKind::Assigned,
            "USER#priya",
            "Priya Raman",
            false,
            AT,
        )
        .unwrap_err();
        assert_eq!(r.0, StatusCode::CONFLICT);
        assert!(r.1.contains("already started"), "{}", r.1);
        // An admin picks Sam's machine; Sam hasn't allowed this kind there.
        let sams = studio("USER#sam", vec![]);
        let r = ask_for(
            &cloud_run(),
            "running",
            Where::Machine,
            Some(&sams),
            WorkKind::Assigned,
            "USER#alex",
            "Alex Kim",
            true,
            AT,
        )
        .unwrap_err();
        assert_eq!(r.0, StatusCode::FORBIDDEN);
        assert!(r.1.contains("hasn't allowed"), "{}", r.1);
        // A member can't send work to someone else's machine at all.
        let allowed = studio("USER#sam", vec![WorkKind::Assigned]);
        let r = ask_for(
            &cloud_run(),
            "running",
            Where::Machine,
            Some(&allowed),
            WorkKind::Assigned,
            "USER#priya",
            "Priya Raman",
            false,
            AT,
        )
        .unwrap_err();
        assert_eq!(r.0, StatusCode::FORBIDDEN);
    }

    #[test]
    fn a_machine_its_owner_allows_takes_the_move_with_a_one_off_route() {
        let allowed = studio("USER#sam", vec![WorkKind::Assigned]);
        let a = ask_for(
            &cloud_run(),
            "running",
            Where::Machine,
            Some(&allowed),
            WorkKind::Assigned,
            "USER#alex",
            "Alex Kim",
            true,
            AT,
        )
        .unwrap();
        assert_eq!(a.to, "machine:dev-studio");
        assert_eq!(a.label, "Sam's Mac Studio");
        assert_eq!(
            team_route::machine_of(&a.route),
            Some(("dev-studio", "Alex Kim"))
        );
        // Her own machine, no consent needed; the team's Activity still
        // says whose machine it is.
        let own = studio("USER#priya", vec![]);
        let a = ask_for(
            &cloud_run(),
            "running",
            Where::Machine,
            Some(&own),
            WorkKind::Assigned,
            "USER#priya",
            "Priya Raman",
            false,
            AT,
        )
        .unwrap();
        assert_eq!(a.label, "Priya's Mac Studio");
    }

    #[test]
    fn a_machine_is_named_by_its_id_or_its_one_name() {
        let a = studio("USER#priya", vec![]);
        let mut b = studio("USER#sam", vec![]);
        b.device_id = "dev-two".into();
        let both = vec![a.clone(), b.clone()];
        assert_eq!(
            machine_named(&both, "dev-two").map(|m| m.device_id.as_str()),
            Some("dev-two")
        );
        // Two of that name: ambiguous.
        assert!(machine_named(&both, "mac studio").is_none());
        assert_eq!(
            machine_named(&[a], "mac studio").map(|m| m.device_id.as_str()),
            Some("dev-studio")
        );
        let mut gone = b;
        gone.live = false;
        assert!(machine_named(&[gone], "dev-two").is_none());
    }

    #[test]
    fn only_a_cloud_run_that_never_went_to_a_machine_moves() {
        assert!(is_move(&cloud_run(), Where::Local));
        assert!(is_move(&cloud_run(), Where::Machine));
        assert!(!is_move(&cloud_run(), Where::Cloud));
        let back = RunRecord {
            state: Some(LocalState::MovedToCloud),
            ..cloud_run()
        };
        assert!(!is_move(&back, Where::Local));
    }
}
