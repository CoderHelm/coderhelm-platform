//! The worker's side of `common::run_stop`: the stop each run's work
//! carries, the watch that reads the run every few seconds, and what the run
//! records once its work has stopped.

use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use common::run_stop::{self, Seen, Stop};
use tracing::{info, warn};

use crate::WorkerState;

/// Read what the watch decides on. A missing record (a fresh run not yet
/// written) reads as a running run under epoch 0.
pub(crate) async fn read(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team: &str,
    run: &str,
) -> Result<Seen, String> {
    let out = dynamo
        .get_item()
        .table_name(table)
        .key("team_id", AttributeValue::S(team.to_string()))
        .key("run_id", AttributeValue::S(run.to_string()))
        .consistent_read(true)
        .projection_expression("#s, cancel_epoch")
        .expression_attribute_names("#s", "status")
        .send()
        .await
        .map_err(|e| e.to_string())?;
    let Some(item) = out.item() else {
        return Ok(Seen::default());
    };
    Ok(Seen {
        status: item
            .get("status")
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default(),
        cancel_epoch: item
            .get("cancel_epoch")
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse().ok())
            .unwrap_or(0),
    })
}

/// Name the run of the stop the work runs under, and start its watch. A
/// run a person had already ended when this work began is watched for a
/// newer cancel only: the work that follows an ending (releasing what the
/// run held, its last notes) goes on.
pub(crate) async fn attach(state: &WorkerState, team: &str, run: &str) {
    let Some(stop) = run_stop::current() else {
        return;
    };
    if run.is_empty() || !stop.run_id().is_empty() {
        return;
    }
    let table = state.config.runs_table_name.clone();
    let start = read(&state.dynamo, &table, team, run).await;
    let (epoch, ended_before) = match &start {
        Ok(s) => (
            s.cancel_epoch,
            common::run_status::ended_by_person(&s.status),
        ),
        // Unread: watch from epoch 0, a cancel still stops it.
        Err(_) => (0, false),
    };
    if !stop.bind(run, epoch) {
        return;
    }
    let (dynamo, team, run) = (state.dynamo.clone(), team.to_string(), run.to_string());
    tokio::spawn(run_stop::watch(
        Arc::downgrade(&stop),
        move || {
            let (dynamo, table, team, run) =
                (dynamo.clone(), table.clone(), team.clone(), run.clone());
            async move {
                let mut seen = read(&dynamo, &table, &team, &run).await?;
                if ended_before {
                    seen.status.clear();
                }
                Ok::<_, String>(seen)
            }
        },
        run_stop::LOOK_EVERY,
    ));
}

/// Run one event's work for a run under its stop, and when the stop fired,
/// record that the work stopped and what didn't go out.
pub(crate) async fn watched<F: std::future::Future<Output = ()>>(
    state: &WorkerState,
    run: Option<(String, String)>,
    work: F,
) {
    let stop = Stop::pending();
    run_stop::for_process(&stop);
    if let Some((team, run)) = run.as_ref().filter(|(_, r)| !r.is_empty()) {
        run_stop::scope(Arc::clone(&stop), attach(state, team, run)).await;
    }
    run_stop::scope(Arc::clone(&stop), work).await;
    run_stop::clear_process();
    let run_id = stop.run_id().to_string();
    if run_id.is_empty() {
        return;
    }
    let team = match &run {
        Some((t, _)) => t.clone(),
        None => return,
    };
    if stop.fired() {
        stopped(state, &team, &run_id, &stop.held()).await;
        settle(state, &team, &run_id).await;
    }
    Box::pin(say_left_out(state, &team, &run_id, &stop)).await;
}

/// The run's page says, once, that something was left out of a text because
/// it looked like a secret (`common::left_out`), never what.
pub(crate) async fn say_left_out(state: &WorkerState, team: &str, run: &str, stop: &Stop) {
    let table = &state.config.runs_table_name;
    if stop.left_out() && common::left_out::first_time(&state.dynamo, table, team, run).await {
        super::add_progress_note(state, team, run, common::left_out::PAGE_LINE).await;
    }
}

/// The run says its work stopped, and what it didn't send.
async fn stopped(state: &WorkerState, team: &str, run: &str, held: &[String]) {
    let note = held_note(held);
    info!(
        run_id = run,
        held = held.len(),
        "The run's work stopped at a cancel"
    );
    super::add_progress_note(state, team, run, &note).await;
}

/// The note's words: what the cancel kept from going out.
pub(crate) fn held_note(held: &[String]) -> String {
    if held.is_empty() {
        return "Stopped at the cancel: nothing was sent after it.".to_string();
    }
    let what: Vec<String> = held.iter().map(|w| held_words(w)).collect();
    format!(
        "Stopped at the cancel. Not sent after it: {}. What was sent before the cancel stays.",
        what.join("; ")
    )
}

/// One refused write in plain words.
fn held_words(write: &str) -> String {
    let (method, path) = write.split_once(' ').unwrap_or(("", write));
    let tail = path.trim_start_matches('/');
    if tail.contains("/git/refs/") || tail.contains("/git/ref/") {
        let branch = tail.rsplit("heads/").next().unwrap_or(tail);
        format!("the push to {branch}")
    } else if tail.ends_with("/merge") {
        "the merge".to_string()
    } else if tail.contains("/comments") || tail.contains("/reviews") {
        "a comment".to_string()
    } else {
        format!("{} {}", method.to_ascii_lowercase(), tail)
    }
}

/// Write `cancel_stopped_at` once, for a cancel asked and not yet settled.
pub(crate) async fn settle(state: &WorkerState, team: &str, run: &str) {
    let now = chrono::Utc::now().timestamp();
    let r = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", AttributeValue::S(team.to_string()))
        .key("run_id", AttributeValue::S(run.to_string()))
        .update_expression("SET cancel_stopped_at = :now")
        .condition_expression(
            "attribute_exists(cancel_asked_at) AND attribute_not_exists(cancel_stopped_at)",
        )
        .expression_attribute_values(":now", AttributeValue::N(now.to_string()))
        .send()
        .await;
    if let Err(e) = r {
        let text = format!("{e:?}");
        if !text.contains("ConditionalCheckFailed") {
            warn!(run_id = run, error = %e, "Cancel's stop not recorded");
        }
    }
}

/// The sweep: a cancel whose work never said it stopped (its worker died
/// or was frozen) is recorded as stopped once `SETTLE_AFTER_SECS` passed.
/// The page already reads such a cancel as stopped by then; this keeps the
/// record the same. Returns how many it settled.
pub(crate) async fn sweep(state: &WorkerState) -> usize {
    let now = chrono::Utc::now().timestamp();
    let cut = now - run_stop::SETTLE_AFTER_SECS;
    let mut settled = 0;
    let mut start: Option<std::collections::HashMap<String, AttributeValue>> = None;
    // A bounded number of pages each sweep: the next sweep goes on.
    for _ in 0..20 {
        let out = state
            .dynamo
            .scan()
            .table_name(&state.config.runs_table_name)
            .filter_expression(
                "attribute_exists(cancel_asked_at) AND attribute_not_exists(cancel_stopped_at) AND cancel_asked_at <= :cut",
            )
            .projection_expression("team_id, run_id, cancel_asked_at")
            .expression_attribute_values(":cut", AttributeValue::N(cut.to_string()))
            .set_exclusive_start_key(start.take())
            .send()
            .await;
        let out = match out {
            Ok(o) => o,
            Err(e) => {
                warn!(error = %e, "Cancel sweep could not read the runs");
                return settled;
            }
        };
        for item in out.items() {
            let get = |k: &str| item.get(k).and_then(|v| v.as_s().ok()).cloned();
            let asked = item
                .get("cancel_asked_at")
                .and_then(|v| v.as_n().ok())
                .and_then(|n| n.parse().ok());
            if let (Some(team), Some(run)) = (get("team_id"), get("run_id")) {
                if run_stop::settle_due(asked, None, now) {
                    settle(state, &team, &run).await;
                    settled += 1;
                }
            }
        }
        match out.last_evaluated_key() {
            Some(k) => start = Some(k.clone()),
            None => break,
        }
    }
    settled
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_note_says_what_did_and_didnt_go_out() {
        assert_eq!(
            held_note(&[]),
            "Stopped at the cancel: nothing was sent after it."
        );
        let n = held_note(&[
            "PATCH /repos/o/r/git/refs/heads/coderhelm/fix-1".into(),
            "POST /repos/o/r/issues/7/comments".into(),
        ]);
        assert!(n.contains("the push to coderhelm/fix-1"), "{n}");
        assert!(n.contains("a comment"), "{n}");
        assert!(n.contains("sent before the cancel stays"), "{n}");
    }
}
