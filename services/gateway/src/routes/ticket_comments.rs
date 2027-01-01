//! A person's comment on a ticket, taken in one way whatever the ticket's
//! source (see `common::ticket_comments`).
//!
//! The webhooks used to drop a comment that arrived while a run was
//! working ("Ignoring Jira comment — run already in progress", "Skipping
//! slash command — run already in flight", and a comment on a GitHub issue
//! that didn't mention CoderHelm). They now call [`receive`]:
//!
//! 1. the comment is kept, once per comment id (a webhook delivered twice
//!    is one comment);
//! 2. the first time it is seen while a run works, it is acknowledged on
//!    the ticket: a reaction on GitHub, one short reply in Jira. Never for
//!    CoderHelm's own comments or another bot's;
//! 3. the run page gets a note with what the person wrote;
//! 4. the worker is told at once, so a comment that says to stop is read
//!    now, not at the run's next step.
//!
//! A comment on a ticket no run is working on is kept ([`keep`], with no
//! acknowledgement) only when CoderHelm has something to do with the
//! ticket: it carries the team's trigger label or is assigned to
//! CoderHelm. Comments on every other ticket are never stored. When a run
//! starts on such a ticket, the event that starts it brings the ticket's
//! comments ([`keep_jira_existing`]), and a GitHub run reads the issue's.

use crate::models::{JiraCommentMessage, WorkerMessage};
use crate::AppState;
use aws_sdk_dynamodb::types::AttributeValue;
use axum::http::StatusCode;
use common::ticket_comments::{self as tc, Ack, Comment, Source, Store};
use serde_json::{json, Value};
use tracing::{info, warn};

/// A comment as a webhook delivered it.
#[derive(Debug, Clone, Default)]
pub struct Incoming<'a> {
    pub team_id: &'a str,
    pub installation_id: u64,
    pub source: Source,
    pub ticket_id: &'a str,
    /// The tracker's id for the comment.
    pub comment_id: &'a str,
    pub author: &'a str,
    /// The tracker's account type for the author (`Bot`, `app`, ...).
    pub author_kind: &'a str,
    /// The tracker's id of the author (Jira's account id), for a mention
    /// in a reply to the comment.
    pub author_id: &'a str,
    /// The comment it replies to, when it is a reply in a Jira thread.
    pub parent_id: &'a str,
    pub text: &'a str,
    pub title: &'a str,
    /// The ticket's latest run and its status; empty when it has none.
    pub run_id: &'a str,
    pub run_status: &'a str,
    pub pr_number: u64,
    pub repo_owner: &'a str,
    pub repo_name: &'a str,
}

/// What became of an incoming comment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Received {
    /// CoderHelm's own comment or another bot's: nothing is kept.
    NotAPerson,
    /// Already kept (the same delivery again): nothing more happens.
    Duplicate,
    /// Kept now, with how it is acknowledged.
    Kept(Box<Comment>, Ack),
}

/// Keeps the comment and says how it is acknowledged. No side effect
/// beyond the store: [`receive`] does the acknowledgement.
pub async fn take(store: &dyn Store, inc: &Incoming<'_>) -> Result<Received, String> {
    if !tc::is_person(inc.source, inc.author, inc.author_kind, inc.text) {
        return Ok(Received::NotAPerson);
    }
    let working = tc::run_working(inc.run_status) && !inc.run_id.is_empty();
    let comment = Comment {
        ticket_id: inc.ticket_id.to_string(),
        source: inc.source,
        comment_id: tc::comment_id(inc.comment_id, inc.author, inc.text),
        author: inc.author.trim().to_string(),
        author_id: inc.author_id.trim().to_string(),
        parent_id: inc.parent_id.trim().to_string(),
        text: common::truncate_str(inc.text.trim(), tc::MAX_TEXT_CHARS).to_string(),
        at: chrono::Utc::now().to_rfc3339(),
        run_id: if working {
            inc.run_id.to_string()
        } else {
            String::new()
        },
        ..Default::default()
    };
    let new = store.record(inc.team_id, &comment).await?;
    if !new {
        return Ok(Received::Duplicate);
    }
    let ack = tc::ack_for(inc.source, true, new, working);
    Ok(Received::Kept(Box::new(comment), ack))
}

fn store(state: &AppState) -> tc::Dynamo<'_> {
    tc::Dynamo {
        client: &state.dynamo,
        table: &state.config.settings_table_name,
    }
}

/// A comment on a ticket a run is working on: kept, acknowledged, shown on
/// the run, and sent to the worker to read. Returns what became of it.
pub async fn receive(state: &AppState, inc: &Incoming<'_>) -> Result<Received, StatusCode> {
    let received = take(&store(state), inc).await.map_err(|e| {
        // The webhook is delivered again: the comment is never lost here.
        warn!(ticket_id = inc.ticket_id, error = %e, "Could not keep the ticket comment");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    let Received::Kept(comment, ack) = &received else {
        info!(
            ticket_id = inc.ticket_id,
            outcome = ?received,
            "Ticket comment not taken again"
        );
        return Ok(received);
    };
    info!(
        team_id = inc.team_id,
        ticket_id = inc.ticket_id,
        run_id = inc.run_id,
        run_status = inc.run_status,
        ack = ?ack,
        "Ticket comment kept for the run working on the ticket"
    );
    match ack {
        Ack::Reaction => react(state, inc).await,
        Ack::Reply => reply(state, inc).await,
        Ack::None => {}
    }
    if !comment.run_id.is_empty() {
        note(
            state,
            inc.team_id,
            &comment.run_id,
            &tc::received_note(comment, *ack),
        )
        .await;
        // The worker reads it now: a comment that says to stop ends the run
        // at once, and a run that just finished gets it as a round.
        let message = WorkerMessage::JiraComment(JiraCommentMessage {
            team_id: inc.team_id.to_string(),
            installation_id: inc.installation_id,
            ticket_id: inc.ticket_id.to_string(),
            title: inc.title.to_string(),
            run_id: inc.run_id.to_string(),
            run_status: inc.run_status.to_string(),
            pr_number: inc.pr_number,
            repo_owner: inc.repo_owner.to_string(),
            repo_name: inc.repo_name.to_string(),
            author: comment.author.clone(),
            comment: comment.text.clone(),
            context_hash: String::new(),
            action: None,
            ..Default::default()
        });
        match serde_json::to_string(&message) {
            Ok(body) => {
                if let Err(e) = state
                    .sqs
                    .send_message()
                    .queue_url(&state.config.ticket_queue_url)
                    .message_body(body)
                    .send()
                    .await
                {
                    // Kept all the same: the run reads it at its next step.
                    warn!(ticket_id = inc.ticket_id, error = %e, "Could not send the ticket comment to the worker");
                }
            }
            Err(e) => warn!(error = %e, "Could not serialize the ticket comment"),
        }
    }
    Ok(received)
}

/// Keeps a comment written while no run works on the ticket, as context
/// for the run that starts on it. No acknowledgement and no note.
pub async fn keep(state: &AppState, inc: &Incoming<'_>) {
    let quiet = Incoming {
        run_id: "",
        run_status: "",
        ..inc.clone()
    };
    match take(&store(state), &quiet).await {
        Ok(Received::Kept(..)) => info!(
            ticket_id = inc.ticket_id,
            "Ticket comment kept for the run that starts on the ticket"
        ),
        Ok(_) => {}
        Err(e) => {
            warn!(ticket_id = inc.ticket_id, error = %e, "Could not keep the ticket comment")
        }
    }
}

/// The comments a Jira event carries with the ticket (`comments`: id,
/// author, body), kept as context for the run the event starts: this is
/// how a run reads what people wrote on a ticket whose comments were
/// never stored. The ticket's record says whether the event carried them,
/// so a run started by an older Jira app says they were not read.
pub async fn keep_jira_existing(state: &AppState, team_id: &str, ticket_id: &str, payload: &Value) {
    let kept = keep_existing_in(&store(state), team_id, ticket_id, payload).await;
    let marker = event_comments_marker(payload);
    info!(
        ticket_id,
        marker, kept, "The ticket's existing comments, from the event that starts the run"
    );
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S(common::ticket_state::sk(ticket_id)))
        .update_expression("SET #f = :v, updated_at = :t")
        .expression_attribute_names("#f", tc::FIELD_EVENT_COMMENTS)
        .expression_attribute_values(":v", AttributeValue::S(marker.to_string()))
        .expression_attribute_values(":t", AttributeValue::S(chrono::Utc::now().to_rfc3339()))
        .send()
        .await
    {
        warn!(ticket_id, error = %e, "Could not note whether the event carried the ticket's comments");
    }
}

/// Whether a Jira event carries the ticket's comments at all (an empty
/// list is a ticket without comments; a missing one is an app version
/// that does not send them).
pub fn event_carries_comments(payload: &Value) -> bool {
    payload["comments"].is_array()
}

/// Whether a Jira event came from CoderHelm's Jira app (which names the
/// team, or on older installs the installation, and its secret) and not
/// from a plain Jira webhook the team pointed at CoderHelm.
pub fn from_jira_app(payload: &Value) -> bool {
    ["team_id", "installation_id", "forge_secret"]
        .iter()
        .any(|k| payload["coderhelm"].get(k).is_some_and(|v| !v.is_null()))
}

/// What the ticket's record keeps about the event that starts a run: its
/// comments came with it, or they did not, and by which way it arrived
/// (the run's note differs: only an app has a version to update).
pub fn event_comments_marker(payload: &Value) -> &'static str {
    if event_carries_comments(payload) {
        tc::EVENT_COMMENTS_SENT
    } else if from_jira_app(payload) {
        tc::EVENT_COMMENTS_NOT_SENT
    } else {
        tc::EVENT_COMMENTS_NOT_SENT_WEBHOOK
    }
}

/// Keeps the people's comments an event carries, as context (no run was
/// working). Returns how many were newly kept.
pub async fn keep_existing_in(
    store: &dyn Store,
    team_id: &str,
    ticket_id: &str,
    payload: &Value,
) -> usize {
    let mut kept = 0;
    for c in existing_jira_comments(payload) {
        let inc = Incoming {
            team_id,
            source: Source::Jira,
            ticket_id,
            comment_id: &c.id,
            author: &c.author,
            author_kind: &c.kind,
            parent_id: &c.parent_id,
            text: &c.text,
            ..Default::default()
        };
        match take(store, &inc).await {
            Ok(Received::Kept(..)) => kept += 1,
            Ok(_) => {}
            Err(e) => warn!(ticket_id, error = %e, "Could not keep a ticket comment"),
        }
    }
    kept
}

/// One comment a Jira event carries with its ticket.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Existing {
    pub id: String,
    pub author: String,
    pub kind: String,
    /// The comment it replies to, when it is a reply in a Jira thread.
    pub parent_id: String,
    pub text: String,
}

/// A Jira comment's `parentId` (a number or a string; Jira's REST docs don't
/// list it): the comment it replies to, or empty when it is not a reply.
pub fn jira_parent_id(comment: &Value) -> String {
    let id = match &comment["parentId"] {
        Value::String(s) => s.trim().to_string(),
        Value::Number(n) => n.to_string(),
        _ => String::new(),
    };
    if matches!(id.as_str(), "0" | "-1") {
        String::new()
    } else {
        id
    }
}

/// Most comments read from a ticket when a run starts on it (the newest).
pub const MAX_EXISTING: usize = 20;

/// The ticket's comments in a Jira event, oldest first: the `comments`
/// list the app sends with the ticket, with a body and an id.
pub fn existing_jira_comments(payload: &Value) -> Vec<Existing> {
    let all: Vec<Existing> = payload["comments"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|c| {
            let id = match &c["id"] {
                Value::String(s) => s.clone(),
                Value::Number(n) => n.to_string(),
                _ => return None,
            };
            let text = common::jira_text::body_text(&c["body"]);
            if text.trim().is_empty() {
                return None;
            }
            Some(Existing {
                id,
                author: c["author"]["displayName"]
                    .as_str()
                    .unwrap_or("")
                    .to_string(),
                kind: c["author"]["accountType"]
                    .as_str()
                    .unwrap_or("")
                    .to_string(),
                parent_id: jira_parent_id(c),
                text,
            })
        })
        .collect();
    let skip = all.len().saturating_sub(MAX_EXISTING);
    all.into_iter().skip(skip).collect()
}

/// A comment on a GitHub issue (not a pull request) whose ticket has a run
/// working on it: taken for that run. `false` when no run is working on
/// the issue in this repository, or the commenter has no standing.
pub async fn on_github_issue_comment(
    state: &AppState,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
) -> bool {
    if payload["action"].as_str() != Some("created") || payload["issue"]["pull_request"].is_object()
    {
        return false;
    }
    let number = payload["issue"]["number"].as_u64().unwrap_or(0);
    if number == 0 {
        return false;
    }
    let owner = payload["repository"]["owner"]["login"]
        .as_str()
        .unwrap_or("");
    let name = payload["repository"]["name"].as_str().unwrap_or("");
    let ticket_id = format!("GH-{number}");
    let Some(run) = working_run(state, team_id, &ticket_id).await else {
        // No run works on the issue: one that waits on a person for this
        // answer goes on by itself (`run_wake`).
        return answer_waiting_run(state, payload, installation_id, team_id, &ticket_id).await;
    };
    if !run.repo.eq_ignore_ascii_case(&format!("{owner}/{name}")) {
        return false;
    }
    let user = &payload["comment"]["user"];
    let author = user["login"].as_str().unwrap_or("");
    let kind = user["type"].as_str().unwrap_or("");
    let text = payload["comment"]["body"].as_str().unwrap_or("");
    if !tc::is_person(Source::Github, author, kind, text) {
        return false;
    }
    // Only a person with standing in the repository or on the team may
    // direct a run, as for any comment that starts work.
    if !super::github_webhook::may_start_work(
        state,
        team_id,
        installation_id,
        payload,
        &payload["comment"],
        "comment",
    )
    .await
    {
        return false;
    }
    let id = payload["comment"]["id"]
        .as_u64()
        .map(|i| i.to_string())
        .unwrap_or_default();
    receive(
        state,
        &Incoming {
            team_id,
            installation_id,
            source: Source::Github,
            ticket_id: &ticket_id,
            comment_id: &id,
            author,
            author_kind: kind,
            author_id: "",
            parent_id: "",
            text,
            title: payload["issue"]["title"].as_str().unwrap_or(""),
            run_id: &run.run_id,
            run_status: &run.status,
            pr_number: run.pr_number,
            repo_owner: owner,
            repo_name: name,
        },
    )
    .await
    .is_ok()
}

/// A command to CoderHelm on an issue whose newest run waits for a yes to its
/// plan: read like any other comment there, so a yes starts no second run.
/// `false` when no run waits so.
pub async fn on_plan_that_waits(
    state: &AppState,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
) -> bool {
    let issue = &payload["issue"];
    if issue["pull_request"].is_object() {
        return false;
    }
    let ticket_id = format!("GH-{}", issue["number"].as_u64().unwrap_or(0));
    let repo = payload["repository"]["full_name"].as_str().unwrap_or("");
    let run = newest_run(state, team_id, &ticket_id, repo).await;
    if !run.is_some_and(|r| super::run_wake::waits_for_plan_yes(&r)) {
        return false;
    }
    answer_waiting_run(state, payload, installation_id, team_id, &ticket_id).await
}

/// A person's comment on a GitHub issue whose newest run waits on a person
/// for it: kept, and sent to the worker with the issue's run that takes up
/// the waiting run (its plan and branch, as Retry does), so the run goes on
/// by itself. `false` when the issue's newest run doesn't wait for a
/// comment, or the commenter has no standing.
async fn answer_waiting_run(
    state: &AppState,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
    ticket_id: &str,
) -> bool {
    let owner = payload["repository"]["owner"]["login"]
        .as_str()
        .unwrap_or("");
    let name = payload["repository"]["name"].as_str().unwrap_or("");
    let Some(item) = newest_run(state, team_id, ticket_id, &format!("{owner}/{name}")).await else {
        return false;
    };
    let (resumes, waiting_for) = super::run_wake::comment_wakes(&item);
    // A plan that waits for a yes: the worker says where to give it, or
    // starts the issue again with what the comment asks to change.
    let plan_waits = super::run_wake::waits_for_plan_yes(&item);
    if !resumes && !plan_waits {
        return false;
    }
    let user = &payload["comment"]["user"];
    let author = user["login"].as_str().unwrap_or("");
    let kind = user["type"].as_str().unwrap_or("");
    let text = payload["comment"]["body"].as_str().unwrap_or("");
    if !tc::is_person(Source::Github, author, kind, text) {
        return false;
    }
    if !super::github_webhook::may_start_work(
        state,
        team_id,
        installation_id,
        payload,
        &payload["comment"],
        "comment",
    )
    .await
    {
        return false;
    }
    let id = payload["comment"]["id"]
        .as_u64()
        .map(|i| i.to_string())
        .unwrap_or_default();
    let issue = &payload["issue"];
    let field = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let run_id = field("run_id");
    // Kept as context for the run it starts, which reads the issue's
    // comments; the worker reads this one first.
    if resumes {
        keep(
            state,
            &Incoming {
                team_id,
                installation_id,
                source: Source::Github,
                ticket_id,
                comment_id: &id,
                author,
                author_kind: kind,
                text,
                ..Default::default()
            },
        )
        .await;
    }
    let message = WorkerMessage::JiraComment(JiraCommentMessage {
        team_id: team_id.to_string(),
        installation_id,
        ticket_id: ticket_id.to_string(),
        title: issue["title"].as_str().unwrap_or("").to_string(),
        run_id: run_id.clone(),
        run_status: field("status"),
        pr_number: 0,
        repo_owner: owner.to_string(),
        repo_name: name.to_string(),
        author: author.to_string(),
        comment: text.to_string(),
        comment_id: id,
        context_hash: String::new(),
        action: Some(Box::new(WorkerMessage::Ticket(answer_run(
            team_id,
            installation_id,
            payload,
            resumes
                .then(|| super::run_wake::resumed_from(&item))
                .flatten(),
        )))),
        resumes: Some(resumes),
        waiting_for,
        model_retries: 0,
    });
    let body = match serde_json::to_string(&message) {
        Ok(b) => b,
        Err(e) => {
            warn!(error = %e, "Could not serialize the answer to a waiting run");
            return false;
        }
    };
    match state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(body)
        .send()
        .await
    {
        Ok(_) => {
            info!(
                ticket_id,
                run_id, "Comment on a waiting run's issue: the run goes on"
            );
            true
        }
        Err(e) => {
            warn!(ticket_id, error = %e, "Could not send the answer to a waiting run");
            false
        }
    }
}

/// The issue's run an answer to its waiting run starts: the issue as a
/// ticket, its commenter as the one asking, and the waiting run to take up.
pub fn answer_run(
    team_id: &str,
    installation_id: u64,
    payload: &Value,
    resume_from: Option<String>,
) -> crate::models::TicketMessage {
    let issue = &payload["issue"];
    let repo = &payload["repository"];
    let login = payload["comment"]["user"]["login"].as_str().unwrap_or("");
    crate::models::TicketMessage {
        team_id: team_id.to_string(),
        installation_id,
        source: crate::models::TicketSource::Github,
        ticket_id: format!("GH-{}", issue["number"].as_u64().unwrap_or(0)),
        title: issue["title"].as_str().unwrap_or("").to_string(),
        body: issue["body"].as_str().unwrap_or("").to_string(),
        repo_owner: repo["owner"]["login"].as_str().unwrap_or("").to_string(),
        repo_name: repo["name"].as_str().unwrap_or("").to_string(),
        issue_number: issue["number"].as_u64().unwrap_or(0),
        sender: login.to_string(),
        requester: common::requester::Requester::github(login),
        ticket_type: common::messages::ticket_type_of_github(issue),
        resume_from,
        ..Default::default()
    }
}

/// The issue's newest run in `repo`, whatever its status.
async fn newest_run(
    state: &AppState,
    team_id: &str,
    ticket_id: &str,
    repo: &str,
) -> Option<std::collections::HashMap<String, AttributeValue>> {
    let out = state
        .dynamo
        .query()
        .table_name(&state.config.runs_table_name)
        .index_name("ticket-index")
        .key_condition_expression("team_id = :tid AND ticket_id = :ticket")
        .expression_attribute_values(":tid", AttributeValue::S(team_id.to_string()))
        .expression_attribute_values(":ticket", AttributeValue::S(ticket_id.to_string()))
        .send()
        .await
        .map_err(|e| warn!(ticket_id, error = %e, "Could not look up the issue's runs"))
        .ok()?;
    let s = |i: &std::collections::HashMap<String, AttributeValue>, k: &str| {
        i.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    out.items()
        .iter()
        .filter(|i| s(i, "repo").eq_ignore_ascii_case(repo))
        .max_by_key(|i| s(i, "run_id"))
        .cloned()
}

/// The ticket's run that is working now.
struct WorkingRun {
    run_id: String,
    status: String,
    repo: String,
    pr_number: u64,
}

async fn working_run(state: &AppState, team_id: &str, ticket_id: &str) -> Option<WorkingRun> {
    let out = state
        .dynamo
        .query()
        .table_name(&state.config.runs_table_name)
        .index_name("ticket-index")
        .key_condition_expression("team_id = :tid AND ticket_id = :ticket")
        .expression_attribute_values(":tid", AttributeValue::S(team_id.to_string()))
        .expression_attribute_values(":ticket", AttributeValue::S(ticket_id.to_string()))
        .send()
        .await
        .map_err(|e| warn!(ticket_id, error = %e, "Could not look up the ticket's runs"))
        .ok()?;
    let text = |i: &std::collections::HashMap<String, AttributeValue>, k: &str| {
        i.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    out.items()
        .iter()
        .filter(|i| tc::run_working(&text(i, "status")))
        .max_by_key(|i| text(i, "run_id"))
        .map(|i| WorkingRun {
            run_id: text(i, "run_id"),
            status: text(i, "status"),
            repo: text(i, "repo"),
            pr_number: i
                .get("pr_number")
                .and_then(|v| v.as_n().ok())
                .and_then(|n| n.parse().ok())
                .unwrap_or(0),
        })
}

/// The reaction on a GitHub comment: seen, and being read.
async fn react(state: &AppState, inc: &Incoming<'_>) {
    if inc.comment_id.is_empty() || inc.repo_owner.is_empty() || inc.repo_name.is_empty() {
        return;
    }
    let token = match crate::auth::github_app::get_installation_token(state, inc.installation_id)
        .await
    {
        Ok(t) => t,
        Err(e) => {
            warn!(ticket_id = inc.ticket_id, error = %e, "No GitHub token to acknowledge the comment");
            return;
        }
    };
    let url = format!(
        "https://api.github.com/repos/{}/{}/issues/comments/{}/reactions",
        inc.repo_owner, inc.repo_name, inc.comment_id
    );
    super::merge_control::gh_post(state, &token, &url, &json!({ "content": "eyes" })).await;
}

/// The one short reply on a Jira ticket, through the team's Jira app.
async fn reply(state: &AppState, inc: &Incoming<'_>) {
    let config = state
        .dynamo
        .get_item()
        .table_name(&state.config.jira_config_table_name)
        .key("pk", AttributeValue::S(inc.team_id.to_string()))
        .key("sk", AttributeValue::S("JIRA#config".into()))
        .send()
        .await
        .ok()
        .and_then(|o| o.item);
    let Some(url) = config
        .as_ref()
        .and_then(|c| c.get("add_comment_url"))
        .and_then(|v| v.as_s().ok())
        .filter(|u| !u.is_empty())
    else {
        warn!(
            ticket_id = inc.ticket_id,
            "No Jira comment address to acknowledge the comment"
        );
        return;
    };
    // Through the conversation layer: the comment that just arrived is
    // acknowledged by name and quote, and a second one before CoderHelm
    // spoke again is named in the same reply.
    let say = common::conversation::Say::status("comment-received", tc::ack_reply());
    // What the run is doing now: the reply says how the comment is taken
    // up (an instruction acknowledged with when it is applied).
    let mut facts = common::reply_compose::Facts::default()
        .ticket(
            format!("{} {}", inc.ticket_id, inc.title)
                .trim()
                .to_string(),
            "",
        )
        .state(format!(
            "a run is {} on this ticket; it reads this comment at its next step and acts on it",
            match inc.run_status {
                "awaiting_ci" => "waiting for checks",
                "queued" => "queued",
                _ => "working",
            }
        ));
    if inc.pr_number > 0 && !inc.repo_owner.is_empty() {
        facts = facts.github_pr(
            &format!("{}/{}", inc.repo_owner, inc.repo_name),
            inc.pr_number,
            "",
            "open",
        );
    }
    let reply = Box::pin(super::conversation::reply_jira_at(
        state,
        inc.team_id,
        url,
        inc.ticket_id,
        say,
        &facts,
        "info",
        "Comment received",
    ));
    if let Err(e) = writing_for(state, inc.team_id, inc.run_id, reply).await {
        warn!(ticket_id = inc.ticket_id, error = %e, "Jira acknowledgement failed");
    }
}

/// Most progress notes a run record holds (the worker moves older ones off
/// the record; see its `run_lists`).
const MAX_RUN_NOTES: usize = 250;

/// Runs `writes`, which writes about a run on GitHub or its ticket. The run's
/// page says when something was left out of it (`common::left_out`).
pub(crate) async fn writing_for<F: std::future::Future>(
    state: &AppState,
    team_id: &str,
    run_id: &str,
    writes: F,
) -> F::Output {
    let stop = common::run_stop::Stop::new(run_id, 0);
    let out = common::run_stop::scope(stop.clone(), writes).await;
    let table = &state.config.runs_table_name;
    if stop.left_out() && common::left_out::first_time(&state.dynamo, table, team_id, run_id).await
    {
        note(state, team_id, run_id, common::left_out::PAGE_LINE).await;
    }
    out
}

/// Adds a note to the run page's activity.
pub(crate) async fn note(state: &AppState, team_id: &str, run_id: &str, message: &str) {
    let now = chrono::Utc::now().to_rfc3339();
    let entry = AttributeValue::M(std::collections::HashMap::from([
        (
            "message".to_string(),
            AttributeValue::S(common::truncate_str(message, 1000).to_string()),
        ),
        ("timestamp".to_string(), AttributeValue::S(now.clone())),
    ]));
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", AttributeValue::S(team_id.to_string()))
        .key("run_id", AttributeValue::S(run_id.to_string()))
        .update_expression(
            "SET progress_notes = list_append(if_not_exists(progress_notes, :empty), :n)",
        )
        .condition_expression(
            "attribute_exists(run_id) AND (attribute_not_exists(progress_notes) OR size(progress_notes) < :max)",
        )
        .expression_attribute_values(":empty", AttributeValue::L(vec![]))
        .expression_attribute_values(":n", AttributeValue::L(vec![entry]))
        .expression_attribute_values(":max", AttributeValue::N(MAX_RUN_NOTES.to_string()))
        .send()
        .await
    {
        warn!(run_id, error = %e, "Could not add a note to the run");
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_jira_reply_carries_the_comment_it_replies_to() {
        assert_eq!(
            jira_parent_id(&json!({"id": "2", "parentId": 10001})),
            "10001"
        );
        assert_eq!(
            jira_parent_id(&json!({"id": "2", "parentId": "10001"})),
            "10001"
        );
        assert_eq!(jira_parent_id(&json!({"id": "2", "parentId": null})), "");
        assert_eq!(jira_parent_id(&json!({"id": "2", "parentId": 0})), "");
        assert_eq!(jira_parent_id(&json!({"id": "2"})), "");
        let got = existing_jira_comments(&json!({"comments": [
            {"id": "10001", "author": {"displayName": "Coderhelm", "accountType": "app"}, "body": "Keep the old column?"},
            {"id": "10002", "parentId": "10001", "author": {"displayName": "Pat Doe", "accountType": "atlassian"}, "body": "Yes, keep it."}
        ]}));
        assert_eq!(got[0].parent_id, "");
        assert_eq!(got[1].parent_id, "10001");
    }

    #[test]
    fn the_jira_comment_event_reads_the_parent() {
        let src = include_str!("jira_webhook.rs");
        assert!(src.contains(".map(super::ticket_comments::jira_parent_id)"));
        assert_eq!(src.matches("parent_id: &comment_parent,").count(), 2);
    }

    use super::*;
    use common::ticket_comments::Memory;

    fn incoming<'a>(id: &'a str, author: &'a str, kind: &'a str, text: &'a str) -> Incoming<'a> {
        Incoming {
            team_id: "TEAM#1",
            installation_id: 7,
            source: Source::Jira,
            ticket_id: "ABC-1",
            comment_id: id,
            author,
            author_kind: kind,
            text,
            title: "Add the flag",
            run_id: "01RUN",
            run_status: "running",
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn a_comment_during_a_run_is_kept_and_acknowledged_once() {
        let store = Memory::default();
        let inc = incoming("10042", "Pat Doe", "atlassian", "Production only.");
        let Received::Kept(c, ack) = take(&store, &inc).await.unwrap() else {
            panic!("the comment was not kept")
        };
        assert_eq!(ack, Ack::Reply, "Jira: one short reply");
        assert_eq!(c.run_id, "01RUN");
        assert_eq!(c.text, "Production only.");
        // The webhook delivers it again (and again): one record, and no
        // second acknowledgement, note or message.
        for _ in 0..3 {
            assert_eq!(take(&store, &inc).await.unwrap(), Received::Duplicate);
        }
        assert_eq!(store.all("TEAM#1", "ABC-1").len(), 1);
    }

    #[tokio::test]
    async fn github_gets_a_reaction_and_every_working_status_counts() {
        let store = Memory::default();
        for (i, status) in ["running", "queued", "awaiting_ci"].into_iter().enumerate() {
            let id = format!("{i}");
            let inc = Incoming {
                source: Source::Github,
                ticket_id: "GH-12",
                run_status: status,
                ..incoming(&id, "pat-doe", "User", "Production only.")
            };
            let Received::Kept(_, ack) = take(&store, &inc).await.unwrap() else {
                panic!("not kept at {status}")
            };
            assert_eq!(ack, Ack::Reaction, "at {status}");
        }
    }

    #[tokio::test]
    async fn coderhelms_own_comments_and_bots_are_never_taken() {
        let store = Memory::default();
        let own_reply = tc::ack_reply();
        for (author, kind, text) in [
            ("CoderHelm", "app", "Questions only a person can answer"),
            (
                "Coderhelm", // brand-spelling: allow: Jira's name for the app
                "",
                "I'm building the rest of the plan meanwhile",
            ),
            // The acknowledgement itself, whatever name the tracker shows.
            ("Some App", "", own_reply.as_str()),
            ("Automation for Jira", "app", "Moved to In Progress"),
        ] {
            let inc = incoming("1", author, kind, text);
            assert_eq!(take(&store, &inc).await.unwrap(), Received::NotAPerson);
        }
        let gh = Incoming {
            source: Source::Github,
            ..incoming("2", "coderhelm[bot]", "Bot", "Working on it")
        };
        assert_eq!(take(&store, &gh).await.unwrap(), Received::NotAPerson);
        assert!(
            store.all("TEAM#1", "ABC-1").is_empty(),
            "nothing kept, so nothing can come back"
        );
    }

    #[tokio::test]
    async fn a_comment_with_no_run_working_is_kept_without_an_acknowledgement() {
        let store = Memory::default();
        for status in [
            "",
            "completed",
            "failed",
            "needs_input",
            "cancelled",
            "closed",
        ] {
            let id = format!("c-{status}");
            let inc = Incoming {
                run_status: status,
                ..incoming(&id, "Pat Doe", "", "Context for whoever picks this up.")
            };
            let Received::Kept(c, ack) = take(&store, &inc).await.unwrap() else {
                panic!("not kept at {status:?}")
            };
            assert_eq!(ack, Ack::None, "at {status:?}");
            assert!(!c.during_run(), "context, never a stop: {status:?}");
        }
    }

    #[test]
    fn the_tickets_existing_comments_are_read_from_the_event() {
        let payload = json!({"comments": [
            {"id": "1", "author": {"displayName": "Pat Doe", "accountType": "atlassian"},
             "body": "Production only."},
            {"id": 2, "author": {"displayName": "CoderHelm", "accountType": "app"},
             "body": "Questions only a person can answer"},
            {"id": "3", "author": {"displayName": "Sam Roe"}, "body": "  "},
            {"author": {"displayName": "No Id"}, "body": "x"}
        ]});
        let got = existing_jira_comments(&payload);
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].id, "1");
        assert_eq!(got[0].text, "Production only.");
        assert_eq!(got[1].kind, "app");
        // An event without the list (an older app) reads as none.
        assert!(existing_jira_comments(&json!({"issue": {}})).is_empty());
        // Only the newest are read.
        let many: Vec<Value> = (0..50)
            .map(|i| json!({"id": i.to_string(), "author": {"displayName": "Pat"}, "body": "x"}))
            .collect();
        let got = existing_jira_comments(&json!({ "comments": many }));
        assert_eq!(got.len(), MAX_EXISTING);
        assert_eq!(got.last().unwrap().id, "49");
    }

    #[tokio::test]
    async fn a_ticket_whose_comments_were_never_stored_gets_them_from_the_event_that_starts_the_run(
    ) {
        // People wrote on a ticket CoderHelm had nothing to do with: none
        // of it was stored. The ticket is then assigned to CoderHelm, and
        // the event that starts the run carries the comments.
        let store = Memory::default();
        assert!(store.all("TEAM#1", "ABC-1").is_empty());
        let event = json!({"comments": [
            {"id": "1", "author": {"displayName": "Pat Doe", "accountType": "atlassian"},
             "body": "Production only."},
            {"id": "2", "author": {"displayName": "Sam Roe", "accountType": "atlassian"},
             "body": "Use the existing export helper."},
            {"id": "3", "author": {"displayName": "CoderHelm", "accountType": "app"},
             "body": "An earlier note of its own"}
        ]});
        assert!(event_carries_comments(&event));
        assert_eq!(keep_existing_in(&store, "TEAM#1", "ABC-1", &event).await, 2);
        // Kept as context for the run: open, never a stop, no run named.
        let open = tc::open(store.all("TEAM#1", "ABC-1"));
        assert_eq!(open.len(), 2);
        assert!(open.iter().all(|c| !c.during_run()));
        // The run reads them at its first boundary, while it plans.
        let s = tc::settle_open(&store, "TEAM#1", "01RUN", &open, tc::Stage::Planning, None).await;
        assert_eq!(s.with(tc::Action::Fold).len(), 2);
        // The same comments with a later event are not taken again.
        assert_eq!(keep_existing_in(&store, "TEAM#1", "ABC-1", &event).await, 0);
        assert!(tc::open(store.all("TEAM#1", "ABC-1")).is_empty());
    }

    #[test]
    fn an_event_from_an_older_jira_app_is_told_apart_from_a_ticket_without_comments() {
        // The app sends the list, empty for a ticket nobody commented on.
        assert!(event_carries_comments(
            &json!({"issue": {}, "comments": []})
        ));
        // An older app (or a plain Jira webhook) sends no list at all.
        assert!(!event_carries_comments(&json!({"issue": {}})));
        assert!(!event_carries_comments(&json!({"comments": null})));
    }

    #[test]
    fn an_older_jira_app_and_a_plain_webhook_get_their_own_note() {
        // The Jira app, a version that sends no comments: by team, by the
        // installation older installs name, and as the relay forwards it
        // (its secret taken out).
        for app in [
            json!({"issue": {}, "coderhelm": {"team_id": "T1", "forge_secret": "s"}}),
            json!({"issue": {}, "coderhelm": {"installation_id": 7}}),
            json!({"issue": {}, "coderhelm": {"team_id": "T1"}}),
        ] {
            assert!(from_jira_app(&app));
            let marker = event_comments_marker(&app);
            assert_eq!(marker, tc::EVENT_COMMENTS_NOT_SENT);
            let note = tc::unread_earlier_note(Some(marker)).unwrap();
            assert!(note.contains("Updating the Jira app"));
        }
        // A plain Jira webhook, with or without a repository named.
        for hook in [
            json!({"webhookEvent": "jira:issue_updated", "issue": {}}),
            json!({"issue": {}, "coderhelm": {"repo_owner": "acme", "repo_name": "web"}}),
            json!({"issue": {}, "coderhelm": {"team_id": null}}),
        ] {
            assert!(!from_jira_app(&hook));
            let marker = event_comments_marker(&hook);
            assert_eq!(marker, tc::EVENT_COMMENTS_NOT_SENT_WEBHOOK);
            let note = tc::unread_earlier_note(Some(marker)).unwrap();
            assert!(note.contains("came from a Jira webhook"));
            assert!(!note.to_lowercase().contains("app"));
        }
        // The current app: the comments came, and the run notes nothing.
        let sent = json!({"issue": {}, "comments": [], "coderhelm": {"team_id": "T1"}});
        assert_eq!(event_comments_marker(&sent), tc::EVENT_COMMENTS_SENT);
        assert_eq!(
            tc::unread_earlier_note(Some(event_comments_marker(&sent))),
            None
        );
        // The webhook path holds an address and a signing secret, nothing
        // that reads a Jira site: there is nothing to fetch with.
        let jira = include_str!("jira_webhook.rs");
        let handle = &jira[jira.find("pub async fn handle(").unwrap()
            ..jira.find("pub async fn process_relayed(").unwrap()];
        assert!(handle.contains("\"webhook_secret\""));
        for access in [
            "api_token",
            "access_token",
            "refresh_token",
            "Authorization",
        ] {
            assert!(!handle.contains(access), "{access}");
        }
    }

    #[test]
    fn a_comment_before_a_run_is_stored_only_for_a_ticket_coderhelm_works() {
        let jira = include_str!("jira_webhook.rs");
        let branch = &jira[jira
            .find("let Some(run_item) = run_item_found.as_ref() else {")
            .unwrap()..];
        let branch = &branch[..branch.find("let run_status = run_item").unwrap()];
        // The store is reached only through the trigger check.
        let gate = branch
            .find("stores_before_run(false, has_label, is_assigned)")
            .unwrap();
        assert!(gate < branch.find("super::ticket_comments::keep(").unwrap());
        // The same trigger rule that starts a run.
        assert!(
            jira.matches("ticket_triggers(issue, &trigger_label)")
                .count()
                >= 2
        );
    }

    #[test]
    fn the_webhooks_no_longer_drop_a_comment_for_a_run_in_progress() {
        let jira = include_str!("jira_webhook.rs");
        assert!(!jira.contains("Ignoring Jira comment"));
        assert!(!jira.contains("\"comment_skipped\""));
        assert!(jira.contains("super::ticket_comments::receive("));
        assert!(jira.contains("super::ticket_comments::keep("));
        let github = include_str!("github_webhook.rs");
        assert!(github.contains("super::ticket_comments::on_github_issue_comment("));
    }
}
