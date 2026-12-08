//! The gate every fix round passes before it starts: the two stops that
//! keep a run from taking round after round that change nothing.
//!
//! - The same findings on the same commit: CoderHelm's own review and a fix
//!   round can trade places without end, each round given a fresh budget and
//!   none of them pushing anything that resolves the findings. A round
//!   started again on the same commit for the same findings is counted
//!   (`common::run_limits::RoundGuard`); after two the run goes to a person
//!   and no round starts again, whoever asks (a webhook, the pull request
//!   watch, the self-heal sweep, a delayed resume).
//! - An old pull request: a run whose pull request no person has touched for
//!   the team's number of days starts no new work on its own. A person's
//!   comment (a feedback round) or Retry is what starts it again.
//!
//! Both end the run the way the token ceiling does: `needs_input`, waiting on
//! a person, with the reason in plain words on the run page, and
//! `guard_open` set so nothing else re-arms it.

use common::run_limits::{self, RoundGuard, RoundStop};
use common::run_round::{Kind, Round};
use tracing::{info, warn};

use super::{attr_s, run_ceiling};
use crate::WorkerState;

/// What the run record says about the round gate.
#[derive(Debug, Default)]
struct Seen {
    created_at: String,
    human_at: String,
    guard: RoundGuard,
}

async fn read(state: &WorkerState, team_id: &str, run_id: &str) -> Seen {
    let out = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("created_at, human_at, round_guard")
        .consistent_read(true)
        .send()
        .await;
    let Ok(out) = out else {
        return Seen::default();
    };
    let Some(item) = out.item() else {
        return Seen::default();
    };
    let s = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    Seen {
        created_at: s("created_at"),
        human_at: s("human_at"),
        guard: serde_json::from_str(&s("round_guard")).unwrap_or_default(),
    }
}

/// Whether `round` may start. `true` when it was stopped: the run is handed
/// to a person, the round is cleared, and the caller starts nothing.
pub(crate) async fn stopped(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    round: &Round,
) -> bool {
    let seen = read(state, team_id, run_id).await;
    let now = chrono::Utc::now().to_rfc3339();
    // A round a person asked for: their word is the latest on the pull
    // request, and the round runs.
    let by_person = round.kind == Kind::Feedback || !round.scoped;
    if by_person {
        stamp(state, team_id, run_id, "SET human_at = :v", &now).await;
        return false;
    }
    let limits = run_ceiling::load_limits(state, team_id).await;
    let last_person = if seen.human_at.is_empty() {
        &seen.created_at
    } else {
        &seen.human_at
    };
    let mut guard = seen.guard.clone();
    let key = run_limits::fingerprint(round.kind.as_str(), &round.base_sha, &round.feedback);
    let stop = run_limits::old_pr(false, last_person, &now, limits.stale_days)
        .or_else(|| guard.admit(&key, round.number));
    if guard != seen.guard {
        if let Ok(json) = serde_json::to_string(&guard) {
            stamp(state, team_id, run_id, "SET round_guard = :v", &json).await;
        }
    }
    let Some(stop) = stop else {
        return false;
    };
    stop_run(state, team_id, run_id, &stop).await;
    true
}

/// Ends the run on `stop`: waiting on a person, never re-armed.
async fn stop_run(state: &WorkerState, team_id: &str, run_id: &str, stop: &RoundStop) {
    let reason = stop.reason();
    info!(
        team_id,
        run_id,
        code = stop.code(),
        "A round does not start: {reason}"
    );
    super::run_guard::record_stop(state, team_id, run_id, stop.code(), &reason).await;
    // The judge's rule path (no model call): going on is not progress.
    let judged = super::stop_judge::cannot_proceed(
        state,
        team_id,
        &super::stop_judge::run_subject(run_id),
        super::stop_judge::Kind::Stop,
        "round_gate",
        &reason,
    )
    .await;
    super::stop_judge::hand_to_person_at_ceiling(state, team_id, run_id, &reason, &judged).await;
    super::round::clear(state, team_id, run_id).await;
}

async fn stamp(state: &WorkerState, team_id: &str, run_id: &str, expr: &str, value: &str) {
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(expr)
        .condition_expression("attribute_exists(run_id)")
        .expression_attribute_values(":v", attr_s(value))
        .send()
        .await
    {
        warn!(run_id, error = %e, "Round gate: could not write the run's record");
    }
}
