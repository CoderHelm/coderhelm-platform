//! The sweep that settles waits a run no longer has (`common::wait_model`).
//!
//! Finished runs still named checks as running, and
//! holds outlived the run or pull request they were for: only a wait that
//! ended in its own code path was ever cleared. This sweep reads every
//! run that carries a check wait (`ci_wait`) or a draft hold and removes
//! what no longer applies ([`common::wait_model::stale_waits`]) through
//! conditional writes, so it is idempotent and never touches a wait a
//! live run still keeps. It reads and writes the runs table only (no
//! GitHub), runs in the periodic sweep (every 15 minutes and on the first
//! pass after a release), and counts what it released.

use aws_sdk_dynamodb::types::AttributeValue;
use common::wait_model::{stale_waits, RunWaits, StaleWait};
use tracing::{info, warn};

use super::attr_s;
use super::team_runs::{Filter, Item};
use crate::WorkerState;

/// What one sweep released.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Report {
    pub looked_at: usize,
    pub ci_waits: usize,
    pub holds: usize,
}

const FILTER: &str = "attribute_exists(ci_wait) OR attribute_exists(draft_hold)";

fn text(item: &Item, k: &str) -> String {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

/// The waits a run record keeps, as [`stale_waits`] reads them.
pub fn waits_of(item: &Item) -> RunWaits {
    let updated = chrono::DateTime::parse_from_rfc3339(&text(item, "updated_at"))
        .map(|t| t.timestamp())
        .unwrap_or(0);
    RunWaits {
        status: text(item, "status"),
        ci_last: text(item, "ci_last"),
        updated,
        ci_wait: common::ci_watch::from_json(&text(item, common::ci_watch::FIELD)),
        has_hold: item.contains_key(common::draft_hold::FIELD),
        settled: item.contains_key(common::draft_hold::FIELD_SETTLED),
    }
}

/// Settle every run's stale waits.
pub async fn sweep(state: &WorkerState) -> Report {
    let mut report = Report::default();
    let filter = Filter {
        expr: FILTER,
        names: vec![],
        values: vec![],
        projection: Some(
            "team_id, run_id, #s, ci_last, updated_at, ci_wait, draft_hold, draft_settled",
        ),
    };
    let filter = Filter {
        names: vec![("#s", "status")],
        ..filter
    };
    for item in super::team_runs::matching(state, "Wait settle", &filter).await {
        report.looked_at += 1;
        let (team, run) = (text(&item, "team_id"), text(&item, "run_id"));
        for stale in stale_waits(&waits_of(&item)) {
            let done = match &stale {
                StaleWait::CiWait(_) => clear_ci_wait(state, &team, &run).await,
                StaleWait::Hold(why) => settle_hold(state, &team, &run, why).await,
            };
            match (done, &stale) {
                (true, StaleWait::CiWait(why)) => {
                    report.ci_waits += 1;
                    info!(run_id = %run, why, "Released a check wait the run no longer has");
                }
                (true, StaleWait::Hold(why)) => {
                    report.holds += 1;
                    info!(run_id = %run, why, "Released a draft hold the run no longer has");
                }
                (false, _) => {}
            }
        }
    }
    info!(
        looked_at = report.looked_at,
        ci_waits = report.ci_waits,
        holds = report.holds,
        "Wait settle sweep done"
    );
    report
}

/// Remove a run's check wait and its due check. False when it was gone
/// already or the write failed (the next sweep tries again).
pub async fn clear_ci_wait(state: &WorkerState, team: &str, run: &str) -> bool {
    state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team))
        .key("run_id", attr_s(run))
        .update_expression("REMOVE #w, #d")
        .condition_expression("attribute_exists(#w)")
        .expression_attribute_names("#w", common::ci_watch::FIELD)
        .expression_attribute_names("#d", common::ci_watch::DUE_FIELD)
        .send()
        .await
        .map_err(|e| {
            let msg = aws_sdk_dynamodb::error::DisplayErrorContext(e).to_string();
            if !msg.contains("ConditionalCheckFailed") {
                warn!(run_id = run, error = %msg, "Could not clear a check wait");
            }
        })
        .is_ok()
}

/// Remove a run's draft hold and say how it ended.
async fn settle_hold(state: &WorkerState, team: &str, run: &str, why: &str) -> bool {
    state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team))
        .key("run_id", attr_s(run))
        .update_expression("REMOVE #h SET #s = :s")
        .condition_expression("attribute_exists(#h)")
        .expression_attribute_names("#h", common::draft_hold::FIELD)
        .expression_attribute_names("#s", common::draft_hold::FIELD_SETTLED)
        .expression_attribute_values(":s", AttributeValue::S(format!("run_ended: {why}")))
        .send()
        .await
        .map_err(|e| {
            let msg = aws_sdk_dynamodb::error::DisplayErrorContext(e).to_string();
            if !msg.contains("ConditionalCheckFailed") {
                warn!(run_id = run, error = %msg, "Could not settle a draft hold");
            }
        })
        .is_ok()
}
