//! Give the sprint to CoderHelm, in the order hold (`common::give_queue`).
//!
//! A queue's tickets are given at once, each held by the order rule "starts
//! after the one before it merges". This is the queue's part of that same
//! hold, read wherever the hold is read (a run about to start, and every
//! waiting run on each pull request event, deploy and the 15-minute sweep):
//!
//! - a queue rule on a ticket whose run ended without merging (failed,
//!   stopped, given back) is removed, so the next ticket starts, and that
//!   ticket is flagged on the queue;
//! - a paused queue holds its tickets with one more line on the run page;
//!   the team's token limit and the starter's live role pause it, and the
//!   pause lifts itself when they no longer hold.
//!
//! The queue can't be read: it holds nothing (CoderHelm's own trouble never
//! stops a person's ticket).

use aws_sdk_dynamodb::types::AttributeValue;
use common::give_queue::{self, DynamoQueues, Gate, Live, QueueStore, StoreError};
use common::order_rules::{self, Blocker, Rule, RuleError, Tri};
use tracing::{info, warn};

use crate::WorkerState;

fn store(state: &WorkerState) -> DynamoQueues {
    DynamoQueues {
        dynamo: state.dynamo.clone(),
        table: state.config.settings_table_name.clone(),
    }
}

/// `held` (what the order rules hold `ticket` on now) with the queue's say:
/// its own rules on a ticket that ended dropped, and a pause added.
pub async fn gate(
    state: &WorkerState,
    team_id: &str,
    ticket: &str,
    rules: &[Rule],
    held: Vec<Blocker>,
) -> Vec<Blocker> {
    let open = match store(state).open(team_id).await {
        Ok(q) => q,
        Err(e) => {
            warn!(team_id, ticket, error = ?e, "Give-all queues couldn't be read: not holding the run");
            return held;
        }
    };
    let Some(mut q) = open.into_iter().find(|q| {
        q.entries
            .iter()
            .any(|e| e.key.eq_ignore_ascii_case(ticket) && e.state == give_queue::EntryState::Given)
    }) else {
        return held;
    };
    let now = chrono::Utc::now().timestamp();
    let by = q.rule_by();
    let mut changed = false;
    let mut kept: Vec<Blocker> = Vec::new();
    for b in held {
        let ours = rules
            .iter()
            .any(|r| r.id == b.rule_id && r.created_by == by);
        let gone = match (ours, b.object_key.as_deref()) {
            (true, Some(o)) => {
                give_queue::moves_on(&object_live(state, team_id, o, q.started_at).await)
                    .map(|why| (o.to_string(), why))
            }
            _ => None,
        };
        let Some((object, why)) = gone else {
            kept.push(b);
            continue;
        };
        match order_rules::remove(&super::order_gate::rules(state), team_id, &b.rule_id).await {
            Ok(_) | Err(RuleError::NotFound) => {
                info!(team_id, ticket, object = %object, "Give-all: moved on past a ticket that ended");
                give_queue::flag(&mut q, &object, &why, now);
                changed = true;
            }
            Err(e) => {
                warn!(team_id, ticket, error = %e.message(), "Give-all: the rule on an ended ticket wasn't removed");
                kept.push(b);
            }
        }
    }
    let limit = super::check_budget_exceeded(state, team_id).await;
    let giver = giver(state, team_id, &q.started_by, &q.started_by_name).await;
    let (g, paused) = give_queue::gate(
        &mut q,
        limit.as_deref(),
        giver.as_ref().map(|_| ()).map_err(String::as_str),
        now,
    );
    if changed || paused {
        match store(state).put(team_id, &q).await {
            Ok(_) | Err(StoreError::Conflict) => {}
            Err(e) => warn!(team_id, error = ?e, "Give-all: the queue wasn't written"),
        }
    }
    if let Gate::Hold { line, waits_for } = g {
        kept.push(Blocker {
            rule_id: format!("{}{}", give_queue::SK_PREFIX, q.sprint),
            text: line,
            object_key: None,
            waits_for,
            met: Tri::No,
        });
    }
    kept
}

/// Whether the person who started the queue may still give tickets, by
/// their record now: `Err` with the words when not.
async fn giver(state: &WorkerState, team_id: &str, user: &str, name: &str) -> Result<(), String> {
    let who = if name.is_empty() {
        "The person who started it"
    } else {
        name
    };
    let r = state
        .dynamo
        .get_item()
        .table_name(&state.config.users_table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S(user.to_string()))
        .send()
        .await;
    let item = match r {
        Ok(o) => o.item,
        // Not read: CoderHelm's trouble doesn't pause a person's queue.
        Err(_) => return Ok(()),
    };
    let get = |k: &str| {
        item.as_ref()
            .and_then(|i| i.get(k))
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    if item.is_none() || get("status") == "invited" {
        return Err(format!("{who} is no longer on the team"));
    }
    if get("role") == "viewer" {
        return Err(format!("{who} can no longer give tickets"));
    }
    Ok(())
}

/// Where `ticket`'s newest run since the queue started stands, for whether
/// the queue moves on past it (a run from before the give says nothing
/// about it).
async fn object_live(state: &WorkerState, team_id: &str, ticket: &str, since: i64) -> Live {
    let out = state
        .dynamo
        .query()
        .table_name(&state.config.runs_table_name)
        .index_name("ticket-index")
        .key_condition_expression("team_id = :t AND ticket_id = :k")
        .expression_attribute_values(":t", AttributeValue::S(team_id.to_string()))
        .expression_attribute_values(":k", AttributeValue::S(ticket.to_string()))
        .send()
        .await;
    let Ok(out) = out else {
        return Live::Unknown;
    };
    let s = |i: &std::collections::HashMap<String, AttributeValue>, k: &str| {
        i.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let newest = out
        .items()
        .iter()
        .filter(|i| {
            !matches!(
                s(i, "status").as_str(),
                common::run_status::RETRIED | common::run_status::ARCHIVED
            )
        })
        .filter(|i| {
            chrono::DateTime::parse_from_rfc3339(&s(i, "created_at"))
                .map_or(true, |t| t.timestamp() >= since - 120)
        })
        .max_by_key(|i| s(i, "run_id"));
    match newest.map(|i| s(i, "status")) {
        None => Live::Open,
        Some(st) => live_of_status(&st),
    }
}

/// A run's status, as the queue reads it.
pub fn live_of_status(status: &str) -> Live {
    use common::run_status as rs;
    match status {
        rs::FAILED => Live::Ended("Its run failed".into()),
        rs::CANCELLED | rs::CLOSED => Live::Ended("Its run was stopped".into()),
        rs::MERGED => Live::Done,
        rs::AWAITING_CHANGE => Live::Held,
        _ => Live::Working,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_run_that_ended_without_merging_lets_the_queue_move_on() {
        use common::run_status as rs;
        let moves = |s: &str| give_queue::moves_on(&live_of_status(s));
        assert_eq!(moves(rs::FAILED), Some("Its run failed".into()));
        assert_eq!(moves(rs::CANCELLED), Some("Its run was stopped".into()));
        assert_eq!(moves(rs::CLOSED), Some("Its run was stopped".into()));
        // At work, waiting its turn, a pull request open, or merged: the
        // order holds as written (a merge releases it the usual way).
        for s in [
            rs::RUNNING,
            rs::AWAITING_CI,
            rs::AWAITING_CHANGE,
            rs::NEEDS_INPUT,
            rs::COMPLETED,
            rs::MERGED,
        ] {
            assert_eq!(moves(s), None, "{s}");
        }
    }
}
