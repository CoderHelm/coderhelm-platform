//! Whether the self-heal sweep may start a failed run again, read from its
//! ticket as it is now. A run that stopped days ago may have a ticket that
//! is done, went to someone else, or got its change another way: starting it
//! would build what nobody waits for.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use common::local_runs::assignee::{self, Lookup};

use crate::clients::github::GitHubClient;
use crate::models::{TicketMessage, TicketSource};
use crate::WorkerState;

/// Stopped runs (see [`stopped`]) one sweep starts at most. The rest wait
/// for the next sweep, minutes later.
pub const STOPPED_PER_SWEEP: usize = 3;

/// The ticket as its tracker has it now.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Ticket {
    pub done: bool,
    /// It was for one person when the run started and isn't now.
    pub moved: bool,
    /// An open pull request that names it (`owner/name#n`), not the run's.
    pub covered_by: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Gate {
    Start,
    /// Not in this sweep: asked again in the next one.
    Later,
    /// Never by itself: the run page says why.
    Leave(String),
}

/// Whether this run's steps made no progress or its guard ended them:
/// starting it again builds for real, so it is held to more than a run that
/// met an outage.
pub fn stopped(item: &HashMap<String, AttributeValue>) -> bool {
    matches!(
        super::run_guard::hold_of(item),
        super::run_guard::Hold::Lifts { .. }
    ) || super::recover::failed_run_error(item).stalled()
}

/// Whether the run started within `days`. A run whose record doesn't say is
/// not recent.
pub fn recent(created_at: &str, now: chrono::DateTime<chrono::Utc>, days: i64) -> bool {
    chrono::DateTime::parse_from_rfc3339(created_at)
        .is_ok_and(|t| now.signed_duration_since(t) <= chrono::Duration::days(days))
}

/// Pure: may the run start again. `ticket` is `None` when the tracker or
/// GitHub couldn't be read: a stopped run then waits, and a run that met an
/// outage goes on as it always did.
pub fn decide(stopped: bool, over_limit: bool, ticket: Option<&Ticket>) -> Gate {
    if over_limit {
        return Gate::Later;
    }
    let Some(t) = ticket else {
        return if stopped { Gate::Later } else { Gate::Start };
    };
    let why = if t.done {
        "its ticket is done".to_string()
    } else if t.moved {
        "its ticket is no longer assigned to the person it was for".to_string()
    } else if let Some(pr) = &t.covered_by {
        format!("its ticket already has an open pull request, {pr}")
    } else {
        return Gate::Start;
    };
    Gate::Leave(why)
}

/// The run page's line for [`Gate::Leave`].
pub fn left_line(why: &str) -> String {
    format!("CoderHelm doesn't start this run again by itself: {why}. Retry starts it.")
}

/// A Jira issue as the team's app reads it: done, and moved away from
/// `was` (the account the run was for; empty when nobody was recorded).
pub fn jira_ticket(issue: &serde_json::Value, was: &str) -> Option<Ticket> {
    let done = issue["status_category"].as_str()? == "done";
    let now = assignee::assignee_of_issue(issue);
    Some(Ticket {
        done,
        moved: !was.is_empty() && now.is_some_and(|a| a != was),
        covered_by: None,
    })
}

/// Reads the ticket of `msg` now. `None` when it couldn't be read.
pub async fn read(
    state: &WorkerState,
    github: &GitHubClient,
    item: &HashMap<String, AttributeValue>,
    msg: &TicketMessage,
) -> Option<Ticket> {
    let text = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .map(String::as_str)
            .unwrap_or("")
    };
    // With its own pull request open the ticket often moves on to whoever
    // reviews it: only a done ticket says the work isn't wanted, and a run
    // that met an outage goes on as it did.
    let own_pr = matches!(
        super::recover::resend_for(item),
        Some(super::recover::Resend::Resume { .. })
    );
    if own_pr && !stopped(item) {
        return None;
    }
    let http = common::mcp_remote::http::GuardedHttps;
    let l: Lookup<'_> = super::local_run::assignee::lookup(state, &http);
    let mut ticket = match msg.source {
        TicketSource::Jira if msg.voyage_item.is_none() => {
            let issue = assignee::jira_issue_now(&l, &msg.team_id, &msg.ticket_id).await?;
            jira_ticket(
                &issue,
                text(common::local_runs::route::FIELD_ASSIGNEE_ACCOUNT),
            )?
        }
        TicketSource::Github if msg.issue_number > 0 => {
            let issue = github
                .get_issue(&msg.repo_owner, &msg.repo_name, msg.issue_number)
                .await
                .ok()?;
            let was = text("assignee_id");
            let logins: Vec<String> = issue["assignees"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|a| a["login"].as_str().map(str::to_string))
                .collect();
            let now = assignee::member_of_logins(&l, &msg.team_id, &logins)
                .await
                .ok()?;
            Ticket {
                done: issue["state"].as_str()? == "closed",
                moved: !was.is_empty() && now.as_deref() != Some(was),
                covered_by: None,
            }
        }
        // An alert or a task CoderHelm made has no tracker to ask.
        _ => Ticket::default(),
    };
    ticket.moved &= !own_pr;
    // The other attempt of a pair is no reason to stop this one.
    let pair = msg.attempt.is_some() || common::two_attempts::link_of_item(item).is_some();
    let look = !own_pr && !pair;
    if look && !ticket.done && !ticket.moved && !msg.ticket_id.trim().is_empty() {
        let branch = text("branch");
        let prs = github
            .list_open_pulls(&msg.repo_owner, &msg.repo_name)
            .await
            .ok()?;
        ticket.covered_by = super::naming_pr(&prs, &msg.ticket_id, branch)
            .map(|n| format!("{}/{}#{n}", msg.repo_owner, msg.repo_name));
    }
    Some(ticket)
}
