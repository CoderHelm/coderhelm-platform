//! The worker's side of `common::run_wake`: runs waiting on the team's
//! usage limit go on by themselves once the limit allows runs again,
//! whether a person raised it or a new month reset it.
//!
//! The 15-minute sweep (`recover::self_heal_sweep`) reads every run waiting
//! on the usage limit, asks each team's limit once, and starts every such
//! run of a team whose limit allows runs again, the way Retry does: the
//! ticket again, taking up the waiting run's plan and branch, with the
//! waiting run marked superseded by one conditional write (only while it
//! still waits), so two sweeps never start two runs. A run whose new run
//! couldn't be queued is put back to waiting (`run_wake::put_back`), so the
//! next sweep starts it.

use std::collections::{HashMap, HashSet};

use aws_sdk_dynamodb::types::AttributeValue;
use common::run_ending::EndWrite;
use common::run_wait::WaitingOn;
use common::run_wake::{self, Wake};
use tracing::{info, warn};

use super::attr_s;
use crate::models::{TicketMessage, TicketSource, WorkerMessage};
use crate::WorkerState;

type Item = HashMap<String, AttributeValue>;

fn s<'a>(item: &'a Item, k: &str) -> &'a str {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .map(|x| x.as_str())
        .unwrap_or("")
}

fn n(item: &Item, k: &str) -> u64 {
    item.get(k)
        .and_then(|v| v.as_n().ok())
        .and_then(|x| x.parse().ok())
        .unwrap_or(0)
}

/// Most waiting runs one sweep starts again.
const MAX_WOKEN: usize = 50;

/// The runs in `items` that wait on the usage limit, by team: a wait on
/// the limit, a typed pause on the token limit, or a run an older release
/// stopped on a refused call as an unknown error (its stored words name
/// the refusal: `token_room::is_token_wait`).
pub fn limit_waits(items: &[Item]) -> HashMap<String, Vec<&Item>> {
    let mut out: HashMap<String, Vec<&Item>> = HashMap::new();
    for i in items {
        let wait = WaitingOn::of_item(i).unwrap_or_default();
        if run_wake::wakes_run(s(i, "status"), &wait.handback, Wake::Limit)
            || super::token_room::is_token_wait(i)
        {
            out.entry(s(i, "team_id").to_string()).or_default().push(i);
        }
    }
    out
}

/// The ticket a waiting run starts again with, from its record, as a
/// person's Retry builds it: the same ticket, the waiting run's plan and
/// branch taken up unless the plan was what stopped it, and the repository
/// picked again for a Jira ticket.
pub fn retry_ticket(item: &Item) -> Option<TicketMessage> {
    let run_id = s(item, "run_id");
    let (owner, name) = s(item, "repo").split_once('/')?;
    let source = TicketSource::parse(s(item, "ticket_source"));
    let (owner, name) = if matches!(source, TicketSource::Jira) {
        (String::new(), String::new())
    } else {
        (owner.to_string(), name.to_string())
    };
    let error = format!("{} {}", s(item, "error_message"), s(item, "error"));
    Some(TicketMessage {
        team_id: s(item, "team_id").to_string(),
        installation_id: n(item, "installation_id"),
        ticket_id: s(item, "ticket_id").to_string(),
        title: s(item, "title").to_string(),
        body: if matches!(source, TicketSource::Github) {
            String::new()
        } else {
            s(item, "ticket_body").to_string()
        },
        source,
        repo_owner: owner,
        repo_name: name,
        issue_number: n(item, "issue_number"),
        sender: "CoderHelm".to_string(),
        resume_from: common::run_status::retry_resumes_stop(
            s(item, "current_pass"),
            s(item, common::run_recovery::FIELD_ERROR_KIND),
            &error,
        )
        .then(|| run_id.to_string()),
        voyage_item: common::voyage_run::voyage_item_of(item),
        words: common::steer::left_over(item),
        ..Default::default()
    })
}

/// Starts the waiting run `item` again (see [`retry_ticket`]), after it is
/// marked superseded while it still waits. `what`: what arrived.
pub async fn wake_item(state: &WorkerState, item: &Item, what: &str) -> bool {
    let team_id = s(item, "team_id");
    let run_id = s(item, "run_id");
    let Some(ticket) = retry_ticket(item) else {
        return false;
    };
    let ticket_id = ticket.ticket_id.clone();
    let Ok(body) = serde_json::to_string(&WorkerMessage::Ticket(ticket)) else {
        return false;
    };
    let woken = common::run_ending::gate(
        run_id,
        &common::run_ending::superseded(&format!(
            "the run CoderHelm started by itself when {what}"
        )),
    );
    let woken_at = chrono::Utc::now().to_rfc3339();
    let ended = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET #s = :s, status_run_id = :sri, updated_at = :t")
        .condition_expression(format!(
            "#s = :waiting AND {}",
            common::local_runs::store::NOT_TAKEN
        ))
        .expression_attribute_values(":taken", attr_s(common::local_runs::store::TAKEN))
        .expression_attribute_names("#s", "status")
        .run_status(":s", &woken)
        .expression_attribute_values(":waiting", attr_s(run_wake::WAITING))
        .expression_attribute_values(":t", attr_s(&woken_at))
        .send()
        .await;
    if ended.is_err() {
        return false;
    }
    super::release_ticket_lock(state, team_id, &ticket_id).await;
    match state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(body)
        .send()
        .await
    {
        Ok(_) => {
            info!(run_id, what, "Waiting run started again by itself");
            true
        }
        Err(e) => {
            warn!(run_id, error = %e, "Could not queue the woken run");
            // Back to waiting, so the next sweep starts it.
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
    }
}

/// Every run waiting on the usage limit whose team's limit now allows runs
/// (raised, cleared, or reset by a new month) starts again. Returns how
/// many started.
pub async fn wake_limit_waits(state: &WorkerState) -> usize {
    let filter = super::team_runs::Filter {
        expr: "#s = :w",
        names: vec![("#s", "status")],
        values: vec![(":w", attr_s(run_wake::WAITING))],
        projection: None,
    };
    let items = super::team_runs::matching(state, "Runs waiting on the usage limit", &filter).await;
    let mut started = 0;
    let mut full: HashSet<String> = HashSet::new();
    for (team, runs) in limit_waits(&items) {
        // Runs waiting on the hosted plan or a model key are the plan's to
        // wake (`plan_wake`), never the token limit's.
        let (plan, runs): (Vec<&Item>, Vec<&Item>) = runs
            .into_iter()
            .partition(|i| super::plan_wake::billing_pause(i).is_some());
        if !plan.is_empty() {
            let plan: Vec<Item> = plan.into_iter().cloned().collect();
            started += super::plan_wake::wake_team(state, &team, Some(plan)).await;
        }
        // Runs waiting on the token limit resume in place, from their
        // checkpoint: runs paused half way first, then new runs while room
        // is left (`token_room::wake_team`).
        let (token, other): (Vec<&Item>, Vec<&Item>) = runs
            .into_iter()
            .partition(|i| super::token_room::is_token_wait(i));
        started += super::token_room::wake_team(state, &team, &token).await;
        if other.is_empty() {
            continue;
        }
        let runs = other;
        if super::check_budget_exceeded(state, &team).await.is_some() {
            full.insert(team);
            continue;
        }
        for item in runs {
            if started >= MAX_WOKEN {
                break;
            }
            if wake_item(state, item, "the team's usage limit allowed runs again").await {
                started += 1;
            }
        }
    }
    // Teams whose skipped reviews (or runs) wait for this month's turn.
    started += super::plan_wake::wake_due_at_turn(state).await;
    if started > 0 || !full.is_empty() {
        info!(
            started,
            still_over = full.len(),
            "Runs waiting on the usage limit read"
        );
    }
    started
}

/// The runs in `items` that wait for AWS access their question asked
/// for, by team and account.
pub fn aws_access_waits(items: &[Item]) -> HashMap<(String, String), Vec<&Item>> {
    let mut out: HashMap<(String, String), Vec<&Item>> = HashMap::new();
    for i in items {
        let wait = WaitingOn::of_item(i).unwrap_or_default();
        let Some(g) = run_wake::aws_grant_of(i) else {
            continue;
        };
        if run_wake::wakes_run(s(i, "status"), &wait.handback, Wake::AwsAccess) {
            out.entry((s(i, "team_id").to_string(), g.account.clone()))
                .or_default()
                .push(i);
        }
    }
    out
}

/// Every run waiting for AWS access whose account now grants it starts
/// again: the account's access stack is read as the team's role (and kept
/// on the account), and what it holds is checked against what each run
/// asked for; a read the stack doesn't hold is put to IAM's simulator on
/// the role, for access granted another way. Returns how many started.
pub async fn wake_aws_access_waits(state: &WorkerState) -> usize {
    let filter = super::team_runs::Filter {
        expr: "#s = :w",
        names: vec![("#s", "status")],
        values: vec![(":w", attr_s(run_wake::WAITING))],
        projection: None,
    };
    let items = super::team_runs::matching(state, "Runs waiting for AWS access", &filter).await;
    let mut started = 0;
    for ((team, account), runs) in aws_access_waits(&items) {
        if started >= MAX_WOKEN {
            break;
        }
        let Some(check) = super::aws_access::recheck(state, &team, &account).await else {
            continue;
        };
        for item in runs {
            let wait = WaitingOn::of_item(item).unwrap_or_default();
            let grant = run_wake::aws_grant_of(item);
            let mut granted = Vec::new();
            for n in grant.iter().flat_map(|g| g.needs.iter()) {
                granted.push((n.clone(), check.granted(n).await));
            }
            let ok = run_wake::aws_access_wakes(
                s(item, "status"),
                &wait.handback,
                grant.as_ref(),
                &account,
                |n| granted.iter().any(|(g, ok)| g == n && *ok),
            );
            if ok
                && wake_item(
                    state,
                    item,
                    &format!("AWS access was granted in account {account}"),
                )
                .await
            {
                started += 1;
            }
        }
    }
    if started > 0 {
        info!(started, "Runs waiting for AWS access started again");
    }
    started
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(team: &str, id: &str, status: &str, handback: &str, source: &str) -> Item {
        let wait = WaitingOn {
            action: "Raise or clear the team's usage limit in Settings".into(),
            handback: handback.into(),
            ..Default::default()
        };
        HashMap::from([
            ("team_id".into(), attr_s(team)),
            ("run_id".into(), attr_s(id)),
            ("status".into(), attr_s(status)),
            ("repo".into(), attr_s("acme/bookstore-web")),
            ("ticket_id".into(), attr_s("WEB-7")),
            ("ticket_source".into(), attr_s(source)),
            ("ticket_body".into(), attr_s("Show the cover image")),
            ("current_pass".into(), attr_s("implement")),
            (common::run_wait::FIELD_WAITING_ON.into(), wait.to_attr()),
        ])
    }

    #[test]
    fn only_runs_waiting_on_the_limit_are_read_by_team() {
        let items = vec![
            run("T1", "01A", "needs_input", "usage_limit", "jira"),
            run("T1", "01B", "needs_input", "product_decision", "jira"),
            run("T2", "01C", "needs_input", "usage_limit", "github"),
            run("T2", "01D", "completed", "usage_limit", "github"),
        ];
        let by_team = limit_waits(&items);
        let ids = |t: &str| -> Vec<&str> { by_team[t].iter().map(|i| s(i, "run_id")).collect() };
        assert_eq!(ids("T1"), vec!["01A"]);
        assert_eq!(ids("T2"), vec!["01C"]);
    }

    #[test]
    fn runs_waiting_for_aws_access_are_read_by_team_and_account() {
        let need =
            common::aws_access::need_for("123456789012", "securityhub:GetFindings", "").unwrap();
        let g = common::aws_access::Grant::of(&[need]).unwrap();
        let q = common::stop_judge::aws_access_ask(g);
        let asked = common::run_questions::Asked {
            questions: vec![common::run_questions::Question {
                id: "q1".into(),
                question: q.question.clone(),
                aws_grant: q.aws_grant.clone(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut aws = run("T1", "01A", "needs_input", "missing_access", "jira");
        aws.insert(
            common::run_questions::FIELD_QUESTIONS.into(),
            attr_s(&serde_json::to_string(&asked).unwrap()),
        );
        let other = run("T1", "01B", "needs_input", "missing_access", "jira");
        let items = vec![aws, other];
        let by = aws_access_waits(&items);
        assert_eq!(by.len(), 1);
        let ids: Vec<&str> = by[&("T1".to_string(), "123456789012".to_string())]
            .iter()
            .map(|i| s(i, "run_id"))
            .collect();
        assert_eq!(ids, vec!["01A"], "only the run that asked for AWS access");
    }

    #[test]
    fn a_woken_run_starts_as_retry_would() {
        let t = retry_ticket(&run("T1", "01A", "needs_input", "usage_limit", "jira")).unwrap();
        assert_eq!(t.ticket_id, "WEB-7");
        assert_eq!(t.resume_from.as_deref(), Some("01A"));
        assert!(
            t.repo_owner.is_empty(),
            "a Jira ticket picks its repo again"
        );
        assert_eq!(t.body, "Show the cover image");
        let g = retry_ticket(&run("T1", "01B", "needs_input", "usage_limit", "github")).unwrap();
        assert_eq!(
            (g.repo_owner.as_str(), g.repo_name.as_str()),
            ("acme", "bookstore-web")
        );
        assert!(g.body.is_empty(), "GitHub reads the issue again");
    }
}
