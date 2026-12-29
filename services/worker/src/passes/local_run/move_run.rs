//! A run the hand-off sent to the cloud, moved to a machine before its
//! coding starts (`Tick::Move`, `common::local_runs::move_run`).
//!
//! The gateway kept the person's ask on the run (`move_ask`) only while the
//! cloud hadn't written any code; from then the cloud's coder stops at its
//! next checkpoint or before its first write. Here the run routes again
//! with the person's choice, from the plan it already made, and the round
//! is offered as at the hand-off. When the machine can't take it, or coding
//! had started after all, Activity says why and the cloud goes on.

use common::local_runs::api::machines::{Executor, RouteReason, WhereWhy};
use common::local_runs::move_run::{self as mv, MoveAsk};
use common::local_runs::store::{RunRecord, Tables, Write};
use tracing::{info, warn};

use super::hand_off::{self, HandOff, Only};
use super::{now, s, tables};
use crate::models::TicketMessage;
use crate::WorkerState;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// What a move's handler does with the run as it reads now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Next {
    /// Nothing: the ask is gone (settled) or the machine has the run.
    Drop,
    /// Coding had already started in the cloud: it goes on there.
    Started,
    /// Route again and offer the round.
    Route,
}

/// The decision, from the run record alone.
pub(crate) fn next(rec: &RunRecord) -> Next {
    if rec.move_ask.is_none() || rec.executor == Executor::Local {
        return Next::Drop;
    }
    if rec.cloud_code_started_at > 0 {
        return Next::Started;
    }
    Next::Route
}

/// The run's ticket message as the hand-off reads it for the move: the
/// person's choice in the give's place (`local` for the assignee's own
/// machines, else the one-off route to the chosen machine).
pub(crate) fn with_choice(mut msg: TicketMessage, ask: &MoveAsk) -> TicketMessage {
    msg.route_override = Some(if ask.device().is_some() && !ask.route.is_empty() {
        ask.route.clone()
    } else {
        "local".to_string()
    });
    msg
}

/// `Tick::Move`.
pub(crate) async fn run(state: &WorkerState, team: &str, run_id: &str) -> Result<(), BoxError> {
    let t = tables(state);
    let Some(rec) = t.run_local(team, run_id).await? else {
        return Ok(());
    };
    let Some(ask) = rec.move_ask.clone() else {
        return Ok(());
    };
    let ticket: Option<TicketMessage> = t
        .blob(&Tables::blob_key(team, run_id, 0, "ticket"))
        .await
        .ok()
        .flatten();
    match next(&rec) {
        Next::Drop => return Ok(()),
        Next::Started => {
            let _ = t.note(team, run_id, &mv::started_note(&ask.label)).await;
            settle(state, &t, team, run_id, ticket.as_ref()).await;
            return Ok(());
        }
        Next::Route => {}
    }
    let Some(ticket) = ticket else {
        warn!(
            run_id,
            "Local runs: the move can't route the run, its ticket isn't kept"
        );
        let _ = t
            .note(
                team,
                run_id,
                &mv::kept_note(&ask.label, "what it started from isn't kept"),
            )
            .await;
        settle(state, &t, team, run_id, None).await;
        return Ok(());
    };
    let msg = with_choice(ticket.clone(), &ask);
    let Some(own) = crate::passes::load_run_plan(state, &msg, run_id).await else {
        let _ = t
            .note(
                team,
                run_id,
                &mv::kept_note(&ask.label, "its plan isn't kept"),
            )
            .await;
        settle(state, &t, team, run_id, Some(&ticket)).await;
        return Ok(());
    };
    let branch = super::land::rec_text(state, team, run_id, "local_branch").await;
    let github = match crate::clients::github::GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        msg.installation_id,
        &state.http,
    ) {
        Ok(g) => g,
        Err(e) => {
            warn!(run_id, error = %e, "Local runs: the move couldn't reach GitHub");
            let _ = t
                .note(
                    team,
                    run_id,
                    &mv::kept_note(&ask.label, "GitHub couldn't be reached"),
                )
                .await;
            settle(state, &t, team, run_id, Some(&ticket)).await;
            return Ok(());
        }
    };
    // The page's own choice goes first at the hand-off: the move's here.
    let (choice, by) = match ask.device() {
        Some(_) => ("", ""),
        None => ("local", ask.by.as_str()),
    };
    let _ = t
        .set_run(
            team,
            run_id,
            &[("route_choice", s(choice)), ("route_choice_by", s(by))],
        )
        .await;
    let only = Only {
        team_rows_only: rec.can_move == mv::CAN_MACHINE,
        mechanical: false,
        moving: true,
    };
    let to = hand_off::at_plan(state, &msg, run_id, &github, &own.plan, &branch, only).await;
    match to {
        HandOff::Local => {
            // The machine's first claim says where the run started.
            let _ = t.forget_origin(team, run_id).await;
            let _ = t
                .set_run(
                    team,
                    run_id,
                    &[("moved_by", s(&ask.by_name)), ("moved_at", super::n(now()))],
                )
                .await;
            let _ = t
                .note(team, run_id, &mv::moved_note(&ask.label, &ask.by_name))
                .await;
            t.audit(
                team,
                &ask.by,
                common::local_runs::store::action::MOVE_ASKED,
                run_id,
                &format!("moved before coding to {}", ask.to),
            )
            .await;
            info!(run_id, to = %ask.to, "Local runs: moved to a machine before coding");
        }
        HandOff::Cloud => {
            let now = t.run_local(team, run_id).await.ok().flatten();
            let route = now.as_ref().and_then(|r| r.route_reason);
            let why = now.and_then(|r| r.route_why);
            let words = if why == Some(WhereWhy::ChoseCloud) {
                "someone chose CoderHelm's cloud for it"
            } else if (route, why) == (Some(RouteReason::RoundCloudOnly), Some(WhereWhy::Other)) {
                "its branch may hold commits CoderHelm didn't make"
            } else {
                mv::why_words(why)
            };
            let _ = t
                .note(team, run_id, &mv::kept_note(&ask.label, words))
                .await;
            settle(state, &t, team, run_id, Some(&ticket)).await;
        }
    }
    Ok(())
}

/// The move didn't happen: the ask goes, and when the cloud step already
/// stopped for it, the cloud goes on from where it stood.
async fn settle(
    state: &WorkerState,
    t: &Tables,
    team: &str,
    run_id: &str,
    ticket: Option<&TicketMessage>,
) {
    match t.settle_move(team, run_id).await {
        Ok(true) => match ticket {
            Some(m) => go_on(state, m, run_id).await,
            None => warn!(
                run_id,
                "Local runs: the cloud can't go on, its ticket isn't kept"
            ),
        },
        Ok(false) => {}
        Err(e) => warn!(run_id, error = %e, "Local runs: the move wasn't settled"),
    }
}

async fn go_on(state: &WorkerState, msg: &TicketMessage, run_id: &str) {
    match crate::passes::send_next_step(
        state,
        msg,
        run_id,
        "The move to a machine didn't happen; CoderHelm's cloud goes on",
        crate::passes::run_guard::NextStep::Moved,
        5,
    )
    .await
    {
        crate::passes::Handoff::Continued => {}
        crate::passes::Handoff::Stopped(reason) => {
            warn!(run_id, reason = %reason, "Local runs: the cloud couldn't go on after the move")
        }
    }
}

/// The cloud step stopped for a move (`move_run::MOVED`): it holds while
/// the machine has the run, or will; when the move was settled first
/// without happening, the cloud goes on.
pub(crate) async fn cloud_stopped(state: &WorkerState, msg: &TicketMessage, run_id: &str) {
    let t = tables(state);
    match t.move_stopped(&msg.team_id, run_id, now()).await {
        Ok(Write::Done) => {
            info!(run_id, "The cloud step stopped: the run moved to a machine");
        }
        Ok(Write::Refused) => go_on(state, msg, run_id).await,
        Err(e) => warn!(run_id, error = %e, "Local runs: the move's stop wasn't recorded"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::local_runs::api::machines::{LocalState, RouteReason};

    fn cloud_with_ask() -> RunRecord {
        RunRecord {
            executor: Executor::Cloud,
            route_reason: Some(RouteReason::NoRunner),
            can_move: mv::CAN_ANY.into(),
            move_ask: Some(MoveAsk {
                to: "local".into(),
                label: "your machine".into(),
                by: "USER#priya".into(),
                by_name: "Priya Raman".into(),
                route: String::new(),
                at: 1,
            }),
            ..Default::default()
        }
    }

    #[test]
    fn a_move_routes_only_while_asked_in_the_cloud_and_before_coding() {
        assert_eq!(next(&cloud_with_ask()), Next::Route);
        let settled = RunRecord {
            move_ask: None,
            ..cloud_with_ask()
        };
        assert_eq!(next(&settled), Next::Drop);
        // A redelivered move after the machine has it.
        let took = RunRecord {
            executor: Executor::Local,
            state: Some(LocalState::Queued),
            ..cloud_with_ask()
        };
        assert_eq!(next(&took), Next::Drop);
        let started = RunRecord {
            cloud_code_started_at: 1_800_000_000,
            ..cloud_with_ask()
        };
        assert_eq!(next(&started), Next::Started);
    }

    #[test]
    fn the_hand_off_reads_the_persons_choice_in_the_gives_place() {
        let m: TicketMessage = serde_json::from_value(serde_json::json!({
            "team_id": "TEAM#larkspur", "installation_id": 1, "source": "github",
            "ticket_id": "SHOP-412", "title": "t", "body": "b",
            "repo_owner": "larkspur", "repo_name": "checkout", "issue_number": 0,
            "sender": "priya", "route_override": "cloud_assigned:Alex"
        }))
        .unwrap();
        let mine = with_choice(m.clone(), &cloud_with_ask().move_ask.unwrap());
        assert_eq!(mine.route_override.as_deref(), Some("local"));
        let route = common::local_runs::team_route::machine_route("dev-9", "Alex Kim");
        let one = MoveAsk {
            to: "machine:dev-9".into(),
            route: route.clone(),
            ..Default::default()
        };
        let theirs = with_choice(m, &one);
        assert_eq!(theirs.route_override.as_deref(), Some(route.as_str()));
        assert_eq!(
            super::super::team::run_choice(&theirs),
            common::local_runs::team_route::RunChoice::Machine {
                device: "dev-9",
                by: "Alex Kim"
            }
        );
    }
}
