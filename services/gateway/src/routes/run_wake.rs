//! Runs that wait on a person, started again by themselves when what they
//! wait for arrives (`common::run_wake`).
//!
//! - A comment or reply on the ticket: the webhooks send it to the worker
//!   with [`comment_wakes`] (the run waits for it) and a ticket run that
//!   takes up the waiting run's plan and branch ([`resumed_from`]), the way
//!   Retry does. The worker reads the comment and starts that run.
//! - Access granted on GitHub (a repository added to the app's
//!   installation, a permission accepted, the app installed again) or a
//!   repository turned on for runs: [`wake_team`] with `Wake::Access`.
//! - The team's usage limit raised or cleared: [`wake_team`] with
//!   `Wake::Limit`.
//!
//! - The approval an agent policy asked for answered: the same run goes on
//!   with the work it kept ([`approval_answered`]), so the one-time grant
//!   applies.
//! - An alert run (no ticket thread): the alert firing again resumes its
//!   waiting run, and the alert clearing closes it ([`alert_delivery`]).
//!
//! A woken run is the same start as a person's Retry: the ticket again,
//! with the waiting run's plan and branch when its plan wasn't what stopped
//! it, and the waiting run marked as superseded by the new one. Only a run
//! still waiting is woken (a conditional write), so two events never start
//! two runs. A run whose new run couldn't be queued is put back to waiting
//! (`common::run_wake::put_back`), so a later event or a Retry starts it.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use common::run_ending::EndWrite;
use common::run_wait::WaitingOn;
use common::run_wake::{self, Wake};
use serde_json::Value;
use tracing::{info, warn};

use crate::models::WorkerMessage;
use crate::AppState;

type Item = HashMap<String, AttributeValue>;

fn text<'a>(item: &'a Item, k: &str) -> &'a str {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .map(|s| s.as_str())
        .unwrap_or("")
}

/// Whether a comment on the ticket of the run `item` resumes it, and what
/// the run waits for (its wait's action), for the worker's reading of the
/// comment.
pub fn comment_wakes(item: &Item) -> (bool, String) {
    if super::run_answer::person_has(item).is_some() {
        return (false, String::new());
    }
    let wait = WaitingOn::of_item(item).unwrap_or_default();
    let resumes = run_wake::wakes_run(text(item, "status"), &wait.handback, Wake::Comment);
    (resumes, if resumes { wait.action } else { String::new() })
}

/// Whether the run waits for a yes to its plan, which only the run page takes.
pub fn waits_for_plan_yes(item: &Item) -> bool {
    let asked = text(item, common::run_questions::FIELD_QUESTIONS);
    super::run_answer::person_has(item).is_none()
        && common::foryou::waits_for_plan_yes(text(item, "status"), asked)
}

/// The run a ticket run started for a waiting run takes up (its plan and
/// branch), as Retry does: unless the plan was what stopped it
/// (`run_status::retry_resumes_stop`).
pub fn resumed_from(item: &Item) -> Option<String> {
    let run_id = text(item, "run_id");
    let error = format!("{} {}", text(item, "error_message"), text(item, "error"));
    (!run_id.is_empty()
        && common::run_status::retry_resumes_stop(
            text(item, "current_pass"),
            text(item, common::run_recovery::FIELD_ERROR_KIND),
            &error,
        ))
    .then(|| run_id.to_string())
}

/// What GitHub's installation event grants: the repositories added (`Some`
/// with their full names), or access without a list (a permission
/// accepted, the app installed again or unsuspended: `Some` and empty).
/// `None` for an event that grants nothing.
pub fn access_granted(event_type: &str, payload: &Value) -> Option<Vec<String>> {
    let action = payload["action"].as_str().unwrap_or("");
    match (event_type, action) {
        ("installation_repositories", "added") => Some(
            payload["repositories_added"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|r| r["full_name"].as_str().map(str::to_string))
                .collect::<Vec<_>>(),
        )
        .filter(|v| !v.is_empty()),
        ("installation", "created" | "new_permissions_accepted" | "unsuspend") => Some(Vec::new()),
        _ => None,
    }
}

/// The waiting runs of a team that `wake` starts again: waiting on a person
/// for what `wake` brings, and (for access) for one of `added` when it
/// names repositories.
pub fn woken<'a>(runs: &'a [Item], wake: Wake, added: &[String]) -> Vec<&'a Item> {
    runs.iter()
        .filter(|i| {
            let wait = WaitingOn::of_item(i).unwrap_or_default();
            // A run waiting on the token limit goes on in place, from its
            // checkpoint, by the worker's limit wake (`token_room`): never
            // superseded by a new run here.
            run_wake::wakes_run(text(i, "status"), &wait.handback, wake)
                && !(wake == Wake::Limit && common::token_room::waits_on_limit(i))
                // A run waiting for AWS access goes on only when that
                // access is granted (`wake_aws_access`), never on GitHub's.
                && !(wake == Wake::Access && run_wake::aws_grant_of(i).is_some())
                && wake != Wake::AwsAccess
                && (wake != Wake::Access
                    || run_wake::access_reaches(
                        text(i, "repo"),
                        &format!("{} {}", wait.action, wait.detail),
                        added,
                    ))
        })
        .collect()
}

/// Most waiting runs one event starts again.
const MAX_WOKEN: usize = 25;

/// The team's runs that wait on a person, newest first.
async fn waiting_runs(state: &AppState, team_id: &str) -> Vec<Item> {
    let mut out: Vec<Item> = Vec::new();
    let mut start: Option<Item> = None;
    for _ in 0..10 {
        let page = state
            .dynamo
            .query()
            .table_name(&state.config.runs_table_name)
            .index_name("status-index")
            .key_condition_expression("team_id = :tid AND begins_with(status_run_id, :p)")
            .expression_attribute_values(":tid", AttributeValue::S(team_id.to_string()))
            .expression_attribute_values(":p", AttributeValue::S(format!("{}#", run_wake::WAITING)))
            .scan_index_forward(false)
            .limit(100)
            .set_exclusive_start_key(start.take())
            .send()
            .await;
        let page = match page {
            Ok(p) => p,
            Err(e) => {
                warn!(team_id, error = %e, "Could not read the team's waiting runs");
                break;
            }
        };
        out.extend(page.items().iter().cloned());
        match page.last_evaluated_key() {
            Some(k) => start = Some(k.clone()),
            None => break,
        }
    }
    out
}

/// Starts again every run of `team_id` that waits for what `wake` brings
/// (`added`: the repositories access was granted to, empty for access
/// without a list). `what`: what arrived, for the waiting run's ending.
/// Returns how many runs were started.
pub async fn wake_team(
    state: &AppState,
    team_id: &str,
    wake: Wake,
    added: &[String],
    what: &str,
) -> usize {
    let runs = waiting_runs(state, team_id).await;
    let mut started = 0;
    for item in woken(&runs, wake, added).into_iter().take(MAX_WOKEN) {
        if wake_one(state, team_id, item, what).await {
            started += 1;
        }
    }
    if started > 0 {
        info!(team_id, wake = ?wake, started, what, "Waiting runs started again by themselves");
    }
    started
}

/// Starts the team's runs waiting for AWS access in `account` that what
/// the account's access stack now holds (`applied`) grants. Returns how
/// many started.
pub async fn wake_aws_access(
    state: &AppState,
    team_id: &str,
    account: &str,
    applied: &common::aws_access::Access,
) -> usize {
    let runs = waiting_runs(state, team_id).await;
    let what = format!("AWS access was granted in account {account}");
    let mut started = 0;
    for item in runs.iter().filter(|i| {
        let wait = WaitingOn::of_item(i).unwrap_or_default();
        run_wake::aws_access_wakes(
            text(i, "status"),
            &wait.handback,
            run_wake::aws_grant_of(i).as_ref(),
            account,
            |n| common::aws_access::covers(applied, n),
        )
    }) {
        if started >= MAX_WOKEN {
            break;
        }
        if wake_one(state, team_id, item, &what).await {
            started += 1;
        }
    }
    if started > 0 {
        info!(
            team_id,
            account, started, "Runs waiting for AWS access started again"
        );
    }
    started
}

/// Starts the waiting run `item` again as a person's Retry would, after the
/// run is marked superseded (only while it still waits): a security fix
/// run as a new request for its unit's findings as they stand now (the
/// Retry's own decision, `security::retry_event`), any other run as its
/// ticket again. When the new run can't be queued, the waiting run is put
/// back to waiting (`common::run_wake::put_back`).
async fn wake_one(state: &AppState, team_id: &str, item: &Item, what: &str) -> bool {
    // Its person has it: it goes on when they give it back.
    if super::run_answer::person_has(item).is_some() {
        return false;
    }
    let run_id = text(item, "run_id").to_string();
    let ticket_id = text(item, "ticket_id").to_string();
    let start = match super::security::retry_event(state, team_id, &ticket_id, "CoderHelm").await {
        Some(event) => Start::Security(Box::new(event)),
        None => {
            let mut ticket = match super::api::retry_message_as(
                state,
                team_id,
                "CoderHelm".to_string(),
                None,
                item,
            )
            .await
            {
                Ok(t) => t,
                Err(_) => {
                    warn!(
                        run_id,
                        "A waiting run's ticket couldn't be read to start it again"
                    );
                    return false;
                }
            };
            ticket.resume_from = resumed_from(item);
            match serde_json::to_string(&WorkerMessage::Ticket(ticket)) {
                Ok(b) => Start::Ticket(b),
                Err(e) => {
                    warn!(run_id, error = %e, "Could not serialize the woken run's ticket");
                    return false;
                }
            }
        }
    };
    let woken = common::run_ending::gate(
        &run_id,
        &common::run_ending::superseded(&format!(
            "the run CoderHelm started by itself when {what}"
        )),
    );
    let woken_at = chrono::Utc::now().to_rfc3339();
    // Only a run still waiting: a second event, or a person's Retry
    // meanwhile, already started it.
    let ended = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", AttributeValue::S(team_id.to_string()))
        .key("run_id", AttributeValue::S(run_id.clone()))
        .update_expression("SET #status = :s, status_run_id = :sri, updated_at = :t")
        .condition_expression(format!(
            "#status = :waiting AND {}",
            common::local_runs::store::NOT_TAKEN
        ))
        .expression_attribute_values(
            ":taken",
            AttributeValue::S(common::local_runs::store::TAKEN.into()),
        )
        .expression_attribute_names("#status", "status")
        .run_status(":s", &woken)
        .expression_attribute_values(":waiting", AttributeValue::S(run_wake::WAITING.into()))
        .expression_attribute_values(":t", AttributeValue::S(woken_at.clone()))
        .send()
        .await;
    if ended.is_err() {
        info!(run_id, "Waiting run already moved on — not started again");
        return false;
    }
    let queued = match start {
        Start::Security(event) => super::security::queue_retry(state, *event).await.is_ok(),
        Start::Ticket(body) => {
            super::api::delete_ticket_lock(state, team_id, &ticket_id).await;
            match state
                .sqs
                .send_message()
                .queue_url(&state.config.ticket_queue_url)
                .message_body(body)
                .send()
                .await
            {
                Ok(_) => true,
                Err(e) => {
                    warn!(run_id, error = %e, "Could not queue the woken run's ticket");
                    false
                }
            }
        }
    };
    if queued {
        info!(run_id, what, "Waiting run started again by itself");
        return true;
    }
    // Back to waiting, so the next event or a Retry starts it.
    run_wake::put_back(
        &state.dynamo,
        &state.config.runs_table_name,
        item,
        woken.sri_attr(),
        &woken_at,
    )
    .await;
    false
}

/// What a woken run is started again with.
enum Start {
    /// A security fix run's new request for its unit's findings.
    Security(Box<crate::models::SecurityEventMessage>),
    /// The ticket message, serialized for the queue.
    Ticket(String),
}

/// A run of the team by id.
async fn run_item(state: &AppState, team_id: &str, run_id: &str) -> Option<Item> {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", AttributeValue::S(team_id.to_string()))
        .key("run_id", AttributeValue::S(run_id.to_string()))
        .consistent_read(true)
        .send()
        .await
        .ok()?
        .item
}

/// The newest run of `ticket_id`, whatever its status.
async fn newest_of_ticket(state: &AppState, team_id: &str, ticket_id: &str) -> Option<Item> {
    run_wake::newest_of_ticket(
        &state.dynamo,
        &state.config.runs_table_name,
        team_id,
        ticket_id,
    )
    .await
}

/// The answer to approval `approval_id` sends the run that waited for it
/// on: the work it kept, as the same run, after the run is marked working
/// again (only while it still waits for this approval). A run that kept no
/// work starts again as Retry would. `true` when the run went on.
pub async fn approval_answered(
    state: &AppState,
    team_id: &str,
    run_id: &str,
    approval_id: &str,
) -> bool {
    if run_id.is_empty() {
        return false;
    }
    let Some(item) = run_item(state, team_id, run_id).await else {
        return false;
    };
    let wait = WaitingOn::of_item(&item).unwrap_or_default();
    if !run_wake::approval_resumes(
        text(&item, "status"),
        &wait.handback,
        text(&item, "policy_approval"),
        approval_id,
    ) {
        return false;
    }
    let kept = text(&item, common::run_recovery::FIELD_RESUME_MESSAGE).to_string();
    if kept.is_empty() {
        return wake_one(
            state,
            team_id,
            &item,
            "the approval it waited for was answered",
        )
        .await;
    }
    let back = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", AttributeValue::S(team_id.to_string()))
        .key("run_id", AttributeValue::S(run_id.to_string()))
        .update_expression(
            "SET #status = :s, status_run_id = :sri, updated_at = :t REMOVE waiting_on",
        )
        .condition_expression(format!(
            "#status = :waiting AND policy_approval = :a AND {}",
            common::local_runs::store::NOT_TAKEN
        ))
        .expression_attribute_values(
            ":taken",
            AttributeValue::S(common::local_runs::store::TAKEN.into()),
        )
        .expression_attribute_names("#status", "status")
        .run_status(
            ":s",
            &common::run_ending::working(common::run_ending::Working::Queued, run_id),
        )
        .expression_attribute_values(":waiting", AttributeValue::S(run_wake::WAITING.into()))
        .expression_attribute_values(":a", AttributeValue::S(approval_id.to_string()))
        .expression_attribute_values(":t", AttributeValue::S(chrono::Utc::now().to_rfc3339()))
        .send()
        .await;
    if back.is_err() {
        return false;
    }
    match state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(kept)
        .send()
        .await
    {
        Ok(_) => {
            info!(run_id, approval_id, "Approval answered: the run goes on");
            true
        }
        Err(e) => {
            warn!(run_id, error = %e, "Could not send the approved run on");
            false
        }
    }
}

/// An alert delivery for the alert whose run's ticket is `ticket_id`:
/// firing again (`cleared` false) resumes its waiting run as Retry would;
/// clearing closes it, since nothing is left to fix. `true` when the run
/// moved (a firing then starts no second run).
pub async fn alert_delivery(
    state: &AppState,
    team_id: &str,
    ticket_id: &str,
    cleared: bool,
) -> bool {
    // A clear takes the one path every recovery takes, whether it posts at
    // once or after the route's quiet window (`run_wake::alert_cleared`).
    if cleared {
        return run_wake::alert_cleared(
            &state.dynamo,
            &state.config.runs_table_name,
            team_id,
            ticket_id,
        )
        .await;
    }
    let Some(item) = newest_of_ticket(state, team_id, ticket_id).await else {
        return false;
    };
    let wait = WaitingOn::of_item(&item).unwrap_or_default();
    match run_wake::alert_wake(text(&item, "status"), &wait.handback, false) {
        Some(run_wake::AlertWake::Resume) => {
            wake_one(state, team_id, &item, "its alert fired again").await
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn run(id: &str, status: &str, handback: &str, repo: &str, action: &str) -> Item {
        let wait = WaitingOn {
            action: action.into(),
            handback: handback.into(),
            ..Default::default()
        };
        HashMap::from([
            ("run_id".to_string(), AttributeValue::S(id.into())),
            ("status".to_string(), AttributeValue::S(status.into())),
            ("repo".to_string(), AttributeValue::S(repo.into())),
            (
                "current_pass".to_string(),
                AttributeValue::S("implement".into()),
            ),
            (
                common::run_wait::FIELD_WAITING_ON.to_string(),
                wait.to_attr(),
            ),
        ])
    }

    #[test]
    fn a_comment_resumes_a_run_waiting_on_its_answer() {
        let r = run(
            "01A",
            "needs_input",
            "product_decision",
            "acme/bookstore-web",
            "Write the product decision in a comment on the ticket",
        );
        let (resumes, waiting_for) = comment_wakes(&r);
        assert!(resumes);
        assert!(waiting_for.starts_with("Write the product decision"));
        // Retry's rule: the plan and branch are taken up after planning.
        assert_eq!(resumed_from(&r).as_deref(), Some("01A"));
        let limit = run("01B", "needs_input", "usage_limit", "", "Raise the limit");
        assert_eq!(comment_wakes(&limit), (false, String::new()));
        let done = run("01C", "completed", "", "", "x");
        assert!(!comment_wakes(&done).0);
    }

    #[test]
    fn access_granted_wakes_the_runs_waiting_for_it() {
        let runs = vec![
            run(
                "01A",
                "needs_input",
                "missing_access",
                "acme/bookstore-web",
                "Give access",
            ),
            run(
                "01B",
                "needs_input",
                "missing_access",
                "acme/bookstore-api",
                "Give access",
            ),
            run(
                "01C",
                "needs_input",
                "product_decision",
                "acme/bookstore-web",
                "Decide",
            ),
            run(
                "01D",
                "needs_input",
                "usage_limit",
                "acme/bookstore-web",
                "Raise",
            ),
        ];
        let added = vec!["acme/bookstore-web".to_string()];
        let ids = |v: Vec<&Item>| {
            v.iter()
                .map(|i| text(i, "run_id").to_string())
                .collect::<Vec<_>>()
        };
        assert_eq!(ids(woken(&runs, Wake::Access, &added)), vec!["01A"]);
        assert_eq!(ids(woken(&runs, Wake::Access, &[])), vec!["01A", "01B"]);
        // A wait on the token limit goes on in place, from its checkpoint,
        // by the worker's limit wake: it is never superseded here.
        assert!(ids(woken(&runs, Wake::Limit, &[])).is_empty());
    }

    #[test]
    fn githubs_installation_events_say_what_access_they_grant() {
        let added =
            json!({"action": "added", "repositories_added": [{"full_name": "acme/bookstore-web"}]});
        assert_eq!(
            access_granted("installation_repositories", &added),
            Some(vec!["acme/bookstore-web".to_string()])
        );
        let removed = json!({"action": "removed", "repositories_removed": [{"full_name": "acme/bookstore-web"}]});
        assert_eq!(access_granted("installation_repositories", &removed), None);
        for action in ["created", "new_permissions_accepted", "unsuspend"] {
            assert_eq!(
                access_granted("installation", &json!({ "action": action })),
                Some(vec![])
            );
        }
        assert_eq!(
            access_granted("installation", &json!({"action": "deleted"})),
            None
        );
    }
}
