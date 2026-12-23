//! What every way a person ends a run writes after its status (Cancel,
//! Close, Stop on a kept pull request, "stop" on the ticket): one path, so
//! each stops the work the same way (`run_stop`).
//!
//! - The run's cancel epoch moves on and the time it was asked is kept: the
//!   work under way stops within a few seconds, and stays stopped even if a
//!   Retry sets the status back to running before it looked.
//! - A run held by a person's machine moves its lease epoch on, so the
//!   machine's next beat is answered Stop and nothing it sends later lands.
//! - A run no worker and no machine holds has nothing to stop: it reads as
//!   stopped at once (`cancel_stopped_at`). Otherwise the work writes that
//!   when it stopped, or the sweep does after `run_stop::SETTLE_AFTER_SECS`.

use aws_sdk_dynamodb::types::AttributeValue;
use tracing::warn;

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn n(v: i64) -> AttributeValue {
    AttributeValue::N(v.to_string())
}

/// After the status write that ended `run` (`now` in epoch seconds).
pub async fn after_cancel(
    dynamo: &aws_sdk_dynamodb::Client,
    runs_table: &str,
    team: &str,
    run: &str,
    now: i64,
) {
    let key = |q: aws_sdk_dynamodb::operation::update_item::builders::UpdateItemFluentBuilder| {
        q.table_name(runs_table)
            .key("team_id", s(team))
            .key("run_id", s(run))
    };
    // This life of the run ends. A stop recorded for an earlier cancel
    // (before a Retry) is cleared, so the page reads Cancelling again
    // until this cancel's work has stopped.
    let r = key(dynamo.update_item())
        .update_expression(format!(
            "SET {} REMOVE cancel_stopped_at ADD {}",
            crate::run_stop::CANCEL_SET,
            crate::run_stop::CANCEL_ADD
        ))
        .condition_expression("attribute_exists(run_id)")
        .expression_attribute_values(":cancel_at", n(now))
        .expression_attribute_values(":cancel_one", n(1))
        .send()
        .await;
    if let Err(e) = r {
        if !crate::run_fail::is_condition_failed(&e) {
            warn!(run_id = run, error = %e, "Cancel epoch not moved; the status still stops the work");
        }
    }
    // A machine holding it: its lease moves on.
    let r = key(dynamo.update_item())
        .update_expression("ADD lease_epoch :one")
        .condition_expression("attribute_exists(lease_epoch) AND lease_holder <> :empty")
        .expression_attribute_values(":one", n(1))
        .expression_attribute_values(":empty", s(""))
        .send()
        .await;
    if let Err(e) = r {
        if !crate::run_fail::is_condition_failed(&e) {
            warn!(run_id = run, error = %e, "A machine's lease not moved at a cancel");
        }
    }
    settle_if_idle(dynamo, runs_table, team, run, now).await;
}

/// A cancelled run no worker and no machine holds any more reads as
/// stopped (`cancel_stopped_at`), once.
pub async fn settle_if_idle(
    dynamo: &aws_sdk_dynamodb::Client,
    runs_table: &str,
    team: &str,
    run: &str,
    now: i64,
) {
    let r = dynamo
        .update_item()
        .table_name(runs_table)
        .key("team_id", s(team))
        .key("run_id", s(run))
        .update_expression("SET cancel_stopped_at = :now")
        .condition_expression(
            "attribute_exists(cancel_asked_at) AND attribute_not_exists(cancel_stopped_at) \
             AND (attribute_not_exists(writer_until) OR writer_until < :now) \
             AND (attribute_not_exists(lease_until) OR lease_until < :now)",
        )
        .expression_attribute_values(":now", n(now))
        .send()
        .await;
    if let Err(e) = r {
        if !crate::run_fail::is_condition_failed(&e) {
            warn!(run_id = run, error = %e, "A cancel's stop not recorded");
        }
    }
}
