//! The end of a round the cloud has, in the run's list of rounds
//! (`common::local_runs::rounds`). It ends with the step that worked on it,
//! wherever that step ends, so it is written once, after the step.

use common::local_runs::rounds;
use common::local_runs::store::RunRecord;
use tracing::warn;

use super::s;
use crate::passes::token_room;
use crate::WorkerState;

/// After a step of the run that began at `began` (Unix seconds).
pub(crate) async fn after_step(state: &WorkerState, team: &str, run_id: &str, began: i64) {
    if run_id.is_empty() {
        return;
    }
    if let Err(e) = settle(state, team, run_id, began).await {
        warn!(run_id, error = %e, "The end of the run's round wasn't written");
    }
}

async fn settle(state: &WorkerState, team: &str, run_id: &str, began: i64) -> Result<(), String> {
    let item = token_room::run_item(state, team, run_id).await?;
    let rec = RunRecord::from_item(&item);
    // A round that came to the cloud during the step has a step to come.
    let since = |at: &str| chrono::DateTime::parse_from_rfc3339(at).map(|t| t.timestamp());
    let newest = rec.rounds.last().and_then(|r| since(&r.started_at).ok());
    if newest.is_none_or(|at| at > began) {
        return Ok(());
    }
    let waits = item.contains_key(common::run_round::FIELD);
    let Some((field, list)) = rounds::settled(&rec, waits) else {
        return Ok(());
    };
    let done = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", s(team))
        .key("run_id", s(run_id))
        .update_expression("SET #rounds = :list")
        // Another round began meanwhile: its list is the newer one.
        .condition_expression("#rounds = :read")
        .expression_attribute_names("#rounds", field)
        .expression_attribute_values(":list", list)
        .expression_attribute_values(":read", s(&rec.rounds_read))
        .send()
        .await;
    match done {
        Err(e) if !common::run_fail::is_condition_failed(&e) => {
            Err(aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())
        }
        _ => Ok(()),
    }
}
