//! A person's comment on a ticket CoderHelm worked on, read before anything
//! runs.
//!
//! Every comment used to start work: a new run on a ticket without an open
//! PR, feedback (often a code change) on one with. A comment that only says
//! "fixed this in the supplier's system" or "moved to QA" started the same run
//! again. The model now reads the comment first (structured output, metered
//! as feedback) as one of [`Intent`]:
//!
//! - `new_requirement`: the work the gateway prepared goes ahead.
//! - `question`: answered on the open PR (feedback); never a new code run.
//! - `fix_elsewhere_info`: the lesson is recorded and the ticket is marked
//!   done for CoderHelm — no run. With an open PR, feedback reads it and
//!   closes that PR.
//! - `status_only` / `other`: nothing runs.
//!
//! Every comment read is kept on the ticket's record, so the next plan sees
//! what people wrote.
//!
//! A comment on a run that waits on a person is that person's answer
//! (`common::run_wake`): it resumes the run, whatever words it uses, unless
//! it only reports status or says the work is done elsewhere. A question
//! back is read by the resumed run, which asks again only if it must.
//!
//! A run that waits for a yes to its plan gets it on the run page only: a
//! comment that asks for a change to the plan starts the ticket again with
//! it, and any other is told where to approve ([`where_to_approve`]).

use crate::agent::provider::ModelProvider;
use crate::models::{JiraCommentMessage, TokenUsage, WorkerMessage};
use crate::passes::attr_s;
use crate::passes::comes_back::NotKept;
use crate::WorkerState;
use common::ticket_comments as tc;
use common::ticket_state::{self, Intent, Note};
use serde_json::json;
use tracing::{info, warn};

/// What the comment leads to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Act {
    /// Send the prepared action (run or feedback).
    Dispatch,
    /// The fix was made or belongs elsewhere: record it and mark the ticket
    /// done; `and_feedback` also sends the feedback (an open PR to close).
    Elsewhere {
        and_feedback: bool,
    },
    Nothing,
}

/// What the prepared action is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActionKind {
    Feedback,
    Run,
    None,
}

fn action_kind(a: Option<&WorkerMessage>) -> ActionKind {
    match a {
        Some(WorkerMessage::Feedback(_)) => ActionKind::Feedback,
        Some(WorkerMessage::Ticket(_)) => ActionKind::Run,
        _ => ActionKind::None,
    }
}

/// Whether the comment answers a run that waits for it: the gateway says so
/// for a run that waits on a person (`common::run_wake::wakes`); a message
/// that doesn't say takes a `needs_input` or `failed` run as waiting.
pub fn waits_for_answer(resumes: Option<bool>, run_status: &str) -> bool {
    resumes.unwrap_or(matches!(run_status, "needs_input" | "failed"))
}

/// Whether a comment that starts a run is a person's direction for it: it
/// asks for the work, or it answers a waiting run (whatever words it uses).
pub fn is_direction(intent: Option<Intent>, waiting: bool, run_status: &str) -> bool {
    let waiting_for_answer = waiting || run_status == "needs_outside_change";
    match intent {
        Some(Intent::NewRequirement) => true,
        None | Some(Intent::Other | Intent::Question) => waiting_for_answer,
        _ => false,
    }
}

/// The decision for a run with `run_status` (see [`decide_waiting`]).
#[cfg(test)]
pub fn decide(intent: Option<Intent>, run_status: &str, action: ActionKind) -> Act {
    decide_waiting(intent, waits_for_answer(None, run_status), action)
}

/// The decision. `intent` is `None` when the model couldn't read the comment:
/// feedback on an open PR (which reads it again) and an answer to a waiting
/// run still go ahead; nothing else starts a run. `waiting`: the run waits
/// for this person's answer, so any reply but a status report or "done
/// elsewhere" resumes it.
pub fn decide_waiting(intent: Option<Intent>, waiting: bool, action: ActionKind) -> Act {
    let waiting_for_answer = waiting;
    match (intent, action) {
        (_, ActionKind::None) => match intent {
            Some(Intent::FixElsewhereInfo) => Act::Elsewhere {
                and_feedback: false,
            },
            _ => Act::Nothing,
        },
        (None, ActionKind::Feedback) => Act::Dispatch,
        (None, ActionKind::Run) if waiting_for_answer => Act::Dispatch,
        (None, ActionKind::Run) => Act::Nothing,
        (Some(Intent::NewRequirement), _) => Act::Dispatch,
        (Some(Intent::Question | Intent::Other), ActionKind::Run) if waiting_for_answer => {
            Act::Dispatch
        }
        (Some(Intent::Question), ActionKind::Feedback) => Act::Dispatch,
        (Some(Intent::Question), _) => Act::Nothing,
        (Some(Intent::FixElsewhereInfo), kind) => Act::Elsewhere {
            and_feedback: kind == ActionKind::Feedback,
        },
        (Some(Intent::StatusOnly | Intent::Other), _) => Act::Nothing,
    }
}

pub const SYSTEM: &str = "You read one comment a person wrote on a ticket that an automated \
     coding agent (CoderHelm) already worked on, and say what the comment is. \
     new_requirement: it asks for new or different work in the code, answers the agent's \
     question with details it needs to do the work, or says the person did what the agent was \
     waiting for (granted access, added a credential, restored a branch, made the decision). \
     fix_elsewhere_info: it says the issue was fixed, or belongs, somewhere other than the code \
     (a setting or data in another system, a manual change), or that it is resolved or no longer \
     needed. \
     question: it asks something. \
     status_only: it only reports progress or status (\"looking into it\", \"moved to QA\"). \
     other: anything else (thanks, a mention, an unrelated note). \
     Judge the comment as a whole; a comment that says the fix was made elsewhere AND asks for a \
     code change is new_requirement.";

pub fn schema() -> serde_json::Value {
    json!({
        "type": "object",
        "properties": {
            "intent": {"type": "string", "enum": ["new_requirement", "fix_elsewhere_info", "question", "status_only", "other"]},
            "reason": {"type": "string"}
        },
        "required": ["intent", "reason"],
        "additionalProperties": false
    })
}

pub fn prompt(msg: &JiraCommentMessage) -> String {
    let waiting_for;
    let state = match msg.run_status.as_str() {
        "needs_input" if !msg.waiting_for.trim().is_empty() => {
            waiting_for = format!(
                "CoderHelm's run is waiting on a person for this: {}",
                common::truncate_str(msg.waiting_for.trim(), 600)
            );
            waiting_for.as_str()
        }
        "needs_input" => "CoderHelm asked a question on the ticket and is waiting for an answer.",
        "failed" => "CoderHelm's last run on the ticket failed.",
        "needs_outside_change" => {
            "CoderHelm reported that the fix is a change outside the code and opened no PR."
        }
        "no_change" => {
            "CoderHelm found that the code already does what the ticket asks, said why, and \
             opened no PR."
        }
        "covered_by_pr" => {
            "CoderHelm found an open pull request that already does this work, linked it, and \
             built no second fix."
        }
        "completed" | "success" if msg.pr_number > 0 => {
            "CoderHelm opened a pull request for the ticket."
        }
        "merged" => "CoderHelm's pull request for the ticket was merged.",
        "cancelled" => "CoderHelm's work on the ticket was stopped (or its PR closed).",
        "closed" => {
            "A person closed CoderHelm's run on the ticket: they stopped its work on purpose."
        }
        _ => "CoderHelm finished its last run on the ticket.",
    };
    format!(
        "## Ticket\n{}\n\n## CoderHelm's state\n{state}\n\n## The comment (by {})\n{}\n",
        msg.title.trim(),
        if msg.author.trim().is_empty() {
            "a person"
        } else {
            msg.author.trim()
        },
        common::truncate_str(msg.comment.trim(), 4000)
    )
}

/// The model's reading of the comment; `None` when it couldn't be read.
async fn classify(
    _state: &WorkerState,
    provider: &ModelProvider,
    msg: &JiraCommentMessage,
    usage: &mut TokenUsage,
) -> Option<Intent> {
    match crate::agent::anthropic::converse_json(
        &provider.client(),
        provider.judgment_model_id(),
        SYSTEM,
        &prompt(msg),
        &schema(),
        true,
        common::stop_judge::JUDGMENT_EFFORT,
        4096,
        usage,
    )
    .await
    {
        Ok(v) => {
            let intent = Intent::parse(v["intent"].as_str().unwrap_or(""));
            info!(
                ticket_id = %msg.ticket_id,
                intent = intent.as_str(),
                reason = v["reason"].as_str().unwrap_or(""),
                "Read the ticket comment"
            );
            Some(intent)
        }
        Err(e) => {
            warn!(ticket_id = %msg.ticket_id, error = %e, "Could not read the ticket comment");
            None
        }
    }
}

/// Keeps the comment on the ticket's record (and marks it done, when
/// `done_reason` is set).
async fn record(
    state: &WorkerState,
    msg: &JiraCommentMessage,
    note: Note,
    done_reason: Option<&str>,
) {
    record_notes(
        state,
        &msg.team_id,
        &msg.ticket_id,
        vec![note],
        done_reason.map(|r| (r, msg.context_hash.as_str())),
    )
    .await;
}

/// Adds comments to the ticket's record, so the next plan on the ticket
/// reads them. `done`: also marks the ticket done, with the reason and the
/// ticket's content hash now.
pub(crate) async fn record_notes(
    state: &WorkerState,
    team_id: &str,
    ticket_id: &str,
    new: Vec<Note>,
    done: Option<(&str, &str)>,
) {
    if new.is_empty() && done.is_none() {
        return;
    }
    let sk = ticket_state::sk(ticket_id);
    let table = &state.config.settings_table_name;
    let mut notes = state
        .dynamo
        .get_item()
        .table_name(table)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s(&sk))
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
        .and_then(|i| {
            i.get(ticket_state::FIELD_NOTES)
                .and_then(|v| v.as_s().ok())
                .cloned()
        })
        .map(|j| ticket_state::parse_notes(&j))
        .unwrap_or_default();
    notes.extend(new);
    if notes.len() > ticket_state::MAX_NOTES {
        let drop = notes.len() - ticket_state::MAX_NOTES;
        notes.drain(..drop);
    }
    let now = chrono::Utc::now().to_rfc3339();
    let mut up = state
        .dynamo
        .update_item()
        .table_name(table)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s(&sk))
        .expression_attribute_names("#n", ticket_state::FIELD_NOTES)
        .expression_attribute_values(
            ":n",
            attr_s(&serde_json::to_string(&notes).unwrap_or_default()),
        )
        .expression_attribute_values(":t", attr_s(&now));
    up = match done {
        Some((reason, context_hash)) => up
            .update_expression("SET #n = :n, updated_at = :t, #s = :s, #r = :r, #h = :h")
            .expression_attribute_names("#s", ticket_state::FIELD_STATE)
            .expression_attribute_names("#r", ticket_state::FIELD_DONE_REASON)
            .expression_attribute_names("#h", ticket_state::FIELD_DONE_HASH)
            .expression_attribute_values(":s", attr_s(ticket_state::STATE_DONE))
            .expression_attribute_values(":r", attr_s(reason))
            .expression_attribute_values(":h", attr_s(context_hash)),
        None => up.update_expression("SET #n = :n, updated_at = :t"),
    };
    if let Err(e) = up.send().await {
        warn!(ticket_id, error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "Could not record the ticket comment");
    }
}

/// Sends the prepared action: a run (under the ticket lock, so two
/// comments can't start two runs) or feedback on the open PR.
/// The comment's action as the ticket run it starts: the person's
/// direction when there is one (see `TicketMessage::person_direction`), and
/// what the run the comment answers carries
/// (`common::merged_ticket::Carried`: the after-merge override only when
/// that run ended on the merge, and its "build only the rest" note). `None`
/// when the action isn't a ticket run.
fn with_direction(
    action: &WorkerMessage,
    direction: Option<String>,
    carried: &common::merged_ticket::Carried,
) -> Option<WorkerMessage> {
    match action {
        WorkerMessage::Ticket(t) => {
            let mut t = t.clone();
            if direction.is_some() {
                t.person_direction = direction;
            }
            t.after_merge = carried.after_merge;
            if carried.note.is_some() {
                t.merged_note = carried.note.clone();
            }
            Some(WorkerMessage::Ticket(t))
        }
        _ => None,
    }
}

/// What the run a comment starts brings along: what the run before it left
/// undone, and the comment itself when it is `direction`.
async fn words_of(
    state: &WorkerState,
    msg: &JiraCommentMessage,
    direction: bool,
) -> Result<Vec<common::steer::Message>, NotKept> {
    use common::steer::{self, Message, Route, Source};
    let table = &state.config.runs_table_name;
    let mut words = match msg.run_id.as_str() {
        "" => Vec::new(),
        run => {
            let left = steer::left_over_of(&state.dynamo, table, (&msg.team_id, run), false).await;
            left.map_err(comes_again)?
        }
    };
    if direction {
        let text = common::truncate_str(msg.comment.trim(), tc::MAX_TEXT_CHARS);
        let mut word = Message::new("", msg.author.trim(), Source::Ticket, text, Route::Carried);
        // The same comment twice is one message.
        word.id = tc::comment_id(&msg.comment_id, &msg.author, &msg.comment);
        words.push(word);
    }
    Ok(words)
}

async fn dispatch(state: &WorkerState, msg: &JiraCommentMessage, action: &WorkerMessage) -> bool {
    let queue = match action {
        WorkerMessage::Feedback(_) => &state.config.feedback_queue_url,
        _ => {
            if !super::acquire_ticket_lock(state, &msg.team_id, &msg.ticket_id).await {
                info!(ticket_id = %msg.ticket_id, "Ticket lock held — not starting another run");
                return false;
            }
            &state.config.ticket_queue_url
        }
    };
    if queue.is_empty() {
        warn!(ticket_id = %msg.ticket_id, "No queue configured for the comment's action");
        return false;
    }
    let body = match serde_json::to_string(action) {
        Ok(b) => b,
        Err(e) => {
            warn!(error = %e, "Could not serialize the comment's action");
            return false;
        }
    };
    match state
        .sqs
        .send_message()
        .queue_url(queue)
        .message_body(body)
        .send()
        .await
    {
        Ok(_) => true,
        Err(e) => {
            warn!(ticket_id = %msg.ticket_id, error = %aws_sdk_sqs::error::DisplayErrorContext(&e), "Could not send the comment's action");
            false
        }
    }
}

/// What the model is told of a run that waits for a yes to its plan.
const PLAN_WAITS: &str = "a yes to the plan it wrote, which can only be given on the run page. \
     A comment that approves the plan or tells CoderHelm to go ahead with it is `other`; one that \
     asks for something else in the plan is `new_requirement`.";

/// Whether the ticket's run waits for a yes to its plan.
async fn waits_for_plan_yes(state: &WorkerState, msg: &JiraCommentMessage) -> Result<bool, String> {
    if msg.run_id.is_empty() {
        return Ok(false);
    }
    let (table, run) = (
        &state.config.runs_table_name,
        (msg.team_id.as_str(), msg.run_id.as_str()),
    );
    common::foryou::run_waits_for_plan_yes(&state.dynamo, table, run, &msg.run_status).await
}

/// Whether a comment on such a run is told where to approve: it isn't work
/// for the plan, nor only a word on how things stand. One the model couldn't
/// read is told too.
fn told_where(intent: Option<Intent>, act: Act) -> bool {
    act == Act::Nothing && matches!(intent, None | Some(Intent::Other | Intent::Question))
}

/// When a run's ticket was last told where its plan is approved.
const TOLD_WHERE_AT: &str = "told_where_at";
/// How long that answer stands for the comments that follow it.
const TOLD_FOR_SECS: i64 = 3600;

/// Takes the answer for this comment: `None` when the ticket was told a
/// short while ago. The time it is kept under names the answer.
async fn take_the_answer(state: &WorkerState, msg: &JiraCommentMessage) -> Option<i64> {
    use aws_sdk_dynamodb::types::AttributeValue::N;
    let now = chrono::Utc::now().timestamp();
    let took = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(&msg.run_id))
        .update_expression("SET #at = :now")
        .condition_expression(
            "attribute_exists(run_id) AND (attribute_not_exists(#at) OR #at < :old)",
        )
        .expression_attribute_names("#at", TOLD_WHERE_AT)
        .expression_attribute_values(":now", N(now.to_string()))
        .expression_attribute_values(":old", N((now - TOLD_FOR_SECS).to_string()))
        .send()
        .await;
    match took {
        Ok(_) => Some(now),
        Err(e) => {
            info!(ticket_id = %msg.ticket_id, error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "Not told again where the plan is approved");
            None
        }
    }
}

/// The answer wasn't written: the next comment gets it.
async fn give_the_answer_back(state: &WorkerState, msg: &JiraCommentMessage, at: i64) {
    use aws_sdk_dynamodb::types::AttributeValue::N;
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(&msg.run_id))
        .update_expression("REMOVE #at")
        .condition_expression("#at = :at")
        .expression_attribute_names("#at", TOLD_WHERE_AT)
        .expression_attribute_values(":at", N(at.to_string()))
        .send()
        .await;
}

/// Answers a comment on the ticket with where the plan is approved, in a
/// comment of its own. Comments in the hour after it get no second one,
/// except one nobody could read (`unread`): it may ask for a change.
async fn where_to_approve(state: &WorkerState, msg: &JiraCommentMessage, unread: bool) {
    let Some(WorkerMessage::Ticket(t)) = msg.action.as_deref() else {
        return;
    };
    let at = if unread {
        None
    } else {
        match take_the_answer(state, msg).await {
            Some(at) => Some(at),
            None => return,
        }
    };
    let replier = super::conversation::Replier::new(state, &msg.team_id);
    let facts = common::reply_compose::Facts::default().as_written();
    let on_github = matches!(t.source, crate::models::TicketSource::Github);
    let page = if on_github {
        common::start_work::find_the_issues_run()
    } else {
        common::start_work::run_url(&msg.run_id)
    };
    let line = format!(
        "The plan is approved on the run's page in CoderHelm, and coding starts from there. To \
         change it, say here what should be different. To approve it: {page}"
    );
    let named = at.unwrap_or_else(|| chrono::Utc::now().timestamp_millis());
    let slot = format!("approve-plan-{}-{named}", msg.run_id);
    let say = common::conversation::Say::reply_all(&slot, line);
    let said = if on_github {
        let secrets = &state.secrets;
        let (id, key) = (&secrets.github_app_id, &secrets.github_private_key);
        match crate::clients::github::GitHubClient::new(id, key, msg.installation_id, &state.http) {
            Ok(gh) => {
                let (owner, name, number) = (&t.repo_owner, &t.repo_name, t.issue_number);
                super::conversation::reply_github(&replier, &gh, owner, name, number, say, &facts)
                    .await
                    .map(|_| ())
                    .map_err(|e| e.to_string())
            }
            Err(e) => Err(e.to_string()),
        }
    } else {
        let title = "Approve the plan on the run page";
        super::conversation::reply_jira(&replier, &msg.ticket_id, say, &facts, "info", title)
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
    };
    if let Err(e) = said {
        warn!(ticket_id = %msg.ticket_id, error = %e, "Could not say where the plan is approved");
        if let Some(at) = at {
            give_the_answer_back(state, msg, at).await;
        }
    }
}

/// The model couldn't read the comment: sends it again after a while, as
/// often as the one policy for model errors says (`model_retry`). `again`: the
/// message as it came. Whether it comes again.
async fn read_again_later(
    state: &WorkerState,
    msg: &JiraCommentMessage,
    mut again: serde_json::Value,
) -> bool {
    let Some(delay) = common::model_retry::requeue_delay(msg.model_retries) else {
        return false;
    };
    again["type"] = "jira_comment".into();
    again["model_retries"] = (msg.model_retries + 1).into();
    let sent = state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(again.to_string())
        .delay_seconds(delay as i32)
        .send()
        .await;
    match sent {
        Ok(_) => {
            info!(ticket_id = %msg.ticket_id, delay, "The comment is read again later");
            true
        }
        Err(e) => {
            warn!(ticket_id = %msg.ticket_id, error = %aws_sdk_sqs::error::DisplayErrorContext(&e), "The comment couldn't be sent again");
            false
        }
    }
}

/// What the comment is for couldn't be read, or it couldn't be kept: the
/// queue delivers it again.
fn comes_again(why: String) -> NotKept {
    NotKept::new(format!("a ticket comment wasn't handled ({why})"))
}

/// A comment that is sent again is read minutes later: it is for the
/// ticket's newest run as that one is now, as a comment written now would
/// be. `false` when that run reads it by itself.
async fn as_written_now(
    state: &WorkerState,
    msg: &mut JiraCommentMessage,
) -> Result<bool, NotKept> {
    let Some(WorkerMessage::Ticket(start)) = msg.action.as_deref_mut() else {
        return Ok(true);
    };
    let source = if matches!(start.source, crate::models::TicketSource::Github) {
        tc::Source::Github
    } else {
        tc::Source::Jira
    };
    let repo = match source {
        tc::Source::Github => format!("{}/{}", start.repo_owner, start.repo_name),
        tc::Source::Jira => String::new(),
    };
    let ticket = (msg.team_id.as_str(), msg.ticket_id.as_str());
    let table = &state.config.runs_table_name;
    let newest = common::run_wake::newest_in(&state.dynamo, table, ticket, &repo).await;
    let newest = newest.map_err(comes_again)?;
    let Some(run) = newest else {
        return Ok(true);
    };
    let field = |k: &str| {
        let v = run.get(k).and_then(|v| v.as_s().ok());
        v.cloned().unwrap_or_default()
    };
    msg.run_id = field("run_id");
    msg.run_status = field("status");
    let pr = run.get("pr_number").and_then(|v| v.as_n().ok());
    msg.pr_number = pr.and_then(|n| n.parse().ok()).unwrap_or(0);
    if let Some((owner, name)) = field("repo").split_once('/') {
        (msg.repo_owner, msg.repo_name) = (owner.into(), name.into());
    }
    let status = msg.run_status.as_str();
    let working = tc::run_working(status);
    // One that was started again has a newer run on its way.
    if working || status == common::run_status::RETRIED {
        let comment = tc::Comment {
            ticket_id: msg.ticket_id.clone(),
            source,
            comment_id: tc::comment_id(&msg.comment_id, &msg.author, &msg.comment),
            author: msg.author.trim().to_string(),
            text: common::truncate_str(msg.comment.trim(), tc::MAX_TEXT_CHARS).to_string(),
            at: chrono::Utc::now().to_rfc3339(),
            run_id: if working {
                msg.run_id.clone()
            } else {
                String::new()
            },
            ..Default::default()
        };
        let store = tc::Dynamo {
            client: &state.dynamo,
            table: &state.config.settings_table_name,
        };
        let new = tc::Store::record(&store, &msg.team_id, &comment).await;
        let new = new.map_err(comes_again)?;
        if working && new {
            let note = tc::received_note(&comment, tc::Ack::None);
            super::add_progress_note(state, &msg.team_id, &msg.run_id, &note).await;
        }
        if working {
            super::ticket_comments::on_comment(state, msg).await;
        }
        info!(ticket_id = %msg.ticket_id, run_id = %msg.run_id, "The comment is kept for the run that goes on");
        return Ok(false);
    }
    let pr_open = msg.pr_number > 0
        && matches!(status, "completed" | "success")
        && !matches!(field("pr_outcome").as_str(), "closed" | "merged");
    if pr_open {
        let round = crate::models::FeedbackMessage {
            team_id: msg.team_id.clone(),
            installation_id: msg.installation_id,
            run_id: msg.run_id.clone(),
            repo_owner: msg.repo_owner.clone(),
            repo_name: msg.repo_name.clone(),
            pr_number: msg.pr_number,
            review_body: format!("Comment on the ticket by {}: {}", msg.author, msg.comment),
            said: vec![common::messages::Said::comment(&msg.author, &msg.comment)],
            ..Default::default()
        };
        msg.action = Some(Box::new(WorkerMessage::Feedback(round)));
        return Ok(true);
    }
    let (resumes, waiting_for) = common::run_wake::comment_wakes(&run);
    start.resume_from = if resumes {
        common::run_wake::resumed_from(&run)
    } else {
        None
    };
    (msg.resumes, msg.waiting_for) = (Some(resumes), waiting_for);
    Ok(true)
}

pub async fn run(
    state: &WorkerState,
    mut msg: JiraCommentMessage,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let as_it_came = serde_json::to_value(&msg)?;
    if msg.model_retries > 0 && !as_written_now(state, &mut msg).await? {
        return Ok(());
    }
    // Comments kept while a run worked on the ticket (see
    // `ticket_comments`) are read first: a request to stop ends the run
    // now, and what a run that has ended never read is acted on here.
    super::ticket_comments::on_comment(state, &msg).await;
    if msg.action.is_none() {
        // The comment itself is one of those: nothing else to start.
        return Ok(());
    }
    let provider = ModelProvider::load_for_team(
        &state.dynamo,
        &state.config.settings_table_name,
        &msg.team_id,
    )
    .await?;
    let mut usage = TokenUsage::default();
    let kind = action_kind(msg.action.as_deref());
    let plan_waits = match kind {
        ActionKind::Run => match waits_for_plan_yes(state, &msg).await {
            Ok(waits) => waits,
            // Sent again rather than left to the queue: a message sent again
            // is read for the run as it is then.
            Err(why) => {
                if read_again_later(state, &msg, as_it_came).await {
                    return Ok(());
                }
                return Err(comes_again(why).into());
            }
        },
        _ => false,
    };
    if plan_waits {
        msg.waiting_for = PLAN_WAITS.to_string();
        msg.resumes = Some(false);
    }
    let intent = classify(state, &provider, &msg, &mut usage).await;
    let waiting = waits_for_answer(msg.resumes, &msg.run_status);
    let act = decide_waiting(intent, waiting, kind);
    info!(
        ticket_id = %msg.ticket_id,
        run_status = %msg.run_status,
        intent = intent.map(Intent::as_str).unwrap_or("unread"),
        act = ?act,
        "Ticket comment decision"
    );
    let note = Note {
        author: msg.author.clone(),
        text: common::truncate_str(msg.comment.trim(), 2000).to_string(),
        intent: intent.unwrap_or(Intent::Other),
        at: chrono::Utc::now().to_rfc3339(),
    };
    let direction = is_direction(intent, waiting, &msg.run_status)
        .then(|| format!("{}: {}", note.author, common::truncate_str(&note.text, 600)));
    if plan_waits && told_where(intent, act) {
        // It may ask for a change: read again later, told only when that
        // keeps failing.
        if intent.is_none() && read_again_later(state, &msg, as_it_came).await {
            return Ok(());
        }
        where_to_approve(state, &msg, intent.is_none()).await;
    }
    match act {
        Act::Dispatch => {
            record(state, &msg, note, None).await;
            if let Some(a) = msg.action.as_deref() {
                let carried = if matches!(a, WorkerMessage::Ticket(_)) {
                    super::carried_from_run(state, &msg.team_id, &msg.run_id).await
                } else {
                    Default::default()
                };
                let mut directed = with_direction(a, direction, &carried);
                if let Some(WorkerMessage::Ticket(t)) = directed.as_mut() {
                    t.words = words_of(state, &msg, t.person_direction.is_some()).await?;
                }
                dispatch(state, &msg, directed.as_ref().unwrap_or(a)).await;
            }
        }
        Act::Elsewhere { and_feedback } => {
            record(
                state,
                &msg,
                note,
                Some("A person wrote that the fix was made, or belongs, outside the code"),
            )
            .await;
            if and_feedback {
                // Feedback reads it on the open PR: lesson, then the PR closes.
                if let Some(a) = msg.action.as_deref() {
                    dispatch(state, &msg, a).await;
                }
            } else {
                super::lessons::learn_from_ticket_comment(state, &provider, &msg, &mut usage).await;
            }
        }
        Act::Nothing => record(state, &msg, note, None).await,
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A reply on a Jira ticket whose run built only what a merged PR didn't
    /// and then ended waiting: the new run keeps the note and still gets the
    /// merged-ticket check. A reply after the run ended on the merge asks for
    /// the work anyway.
    #[test]
    fn a_jira_reply_carries_the_override_only_after_a_merge() {
        let action = WorkerMessage::Ticket(crate::models::TicketMessage {
            ticket_id: "WEB-42".into(),
            ..Default::default()
        });
        let partial = common::merged_ticket::Carried {
            after_merge: false,
            note: Some("## Already merged for this ticket\n- the CSV export".into()),
        };
        let Some(WorkerMessage::Ticket(t)) =
            with_direction(&action, Some("pat: use v2".into()), &partial)
        else {
            panic!("a ticket run");
        };
        assert_eq!(t.person_direction.as_deref(), Some("pat: use v2"));
        assert!(!t.after_merge);
        assert_eq!(t.merged_note, partial.note);
        let ended = common::merged_ticket::Carried {
            after_merge: true,
            note: None,
        };
        let Some(WorkerMessage::Ticket(t)) = with_direction(&action, None, &ended) else {
            panic!("a ticket run");
        };
        assert!(t.after_merge);
        assert_eq!(t.person_direction, None);
    }

    #[test]
    fn an_informational_comment_never_starts_a_run() {
        // "Fixed it in the supplier's system" on a ticket without an open PR.
        for status in [
            "completed",
            "needs_outside_change",
            "cancelled",
            "closed",
            "needs_input",
        ] {
            assert_eq!(
                decide(Some(Intent::FixElsewhereInfo), status, ActionKind::Run),
                Act::Elsewhere {
                    and_feedback: false
                }
            );
        }
        // With CoderHelm's PR open, feedback reads it and closes the PR.
        assert_eq!(
            decide(
                Some(Intent::FixElsewhereInfo),
                "completed",
                ActionKind::Feedback
            ),
            Act::Elsewhere { and_feedback: true }
        );
    }

    #[test]
    fn status_and_chatter_start_nothing() {
        for kind in [ActionKind::Run, ActionKind::Feedback] {
            assert_eq!(
                decide(Some(Intent::StatusOnly), "completed", kind),
                Act::Nothing
            );
            assert_eq!(decide(Some(Intent::Other), "completed", kind), Act::Nothing);
            assert_eq!(
                decide(Some(Intent::StatusOnly), "needs_input", kind),
                Act::Nothing
            );
        }
        assert_eq!(
            decide(Some(Intent::Question), "completed", ActionKind::Run),
            Act::Nothing
        );
    }

    #[test]
    fn real_work_still_goes_ahead() {
        assert_eq!(
            decide(Some(Intent::NewRequirement), "completed", ActionKind::Run),
            Act::Dispatch
        );
        assert_eq!(
            decide(Some(Intent::Question), "completed", ActionKind::Feedback),
            Act::Dispatch
        );
        // The model couldn't read it: an answer to CoderHelm's question and
        // PR feedback still go ahead; nothing else starts a code run.
        assert_eq!(decide(None, "needs_input", ActionKind::Run), Act::Dispatch);
        assert_eq!(
            decide(None, "completed", ActionKind::Feedback),
            Act::Dispatch
        );
        assert_eq!(decide(None, "completed", ActionKind::Run), Act::Nothing);
    }

    #[test]
    fn the_message_round_trips_with_its_action() {
        let v = serde_json::json!({
            "type": "jira_comment",
            "team_id": "TEAM#1", "installation_id": 7, "ticket_id": "ABC-1",
            "title": "Class missing", "run_id": "01A", "run_status": "completed",
            "pr_number": 0, "repo_owner": "acme", "repo_name": "pipelines",
            "author": "a person", "comment": "Fixed in the supplier's system.",
            "context_hash": "h1",
            "action": {"type": "ticket", "team_id": "TEAM#1", "installation_id": 7,
                "source": "jira", "ticket_id": "ABC-1", "title": "Class missing",
                "body": "b", "repo_owner": "", "repo_name": "", "issue_number": 0,
                "sender": "a person", "image_attachments": []}
        });
        let m: WorkerMessage = serde_json::from_value(v).unwrap();
        let WorkerMessage::JiraComment(c) = m else {
            panic!("not a jira comment")
        };
        assert_eq!(action_kind(c.action.as_deref()), ActionKind::Run);
        assert!(prompt(&c).contains("Fixed in the supplier's system."));
    }
}

#[cfg(test)]
mod direction_tests {
    use super::*;

    #[test]
    fn an_answer_to_a_waiting_run_is_a_direction() {
        assert!(is_direction(
            Some(Intent::NewRequirement),
            false,
            "completed"
        ));
        assert!(
            is_direction(None, true, "needs_input"),
            "unread answer to our question"
        );
        assert!(is_direction(
            Some(Intent::Other),
            false,
            "needs_outside_change"
        ));
        assert!(!is_direction(None, false, "completed"));
        assert!(is_direction(Some(Intent::Question), true, "needs_input"));
        assert!(!is_direction(Some(Intent::StatusOnly), true, "needs_input"));
        assert!(!is_direction(
            Some(Intent::FixElsewhereInfo),
            true,
            "needs_input"
        ));
    }

    /// A run waiting on a person: the person's reply resumes it, whatever
    /// its words ("done, access granted", "use the second reading", a
    /// question back). A wait a comment can't answer (the usage limit, an
    /// approval) isn't resumed by one.
    #[test]
    fn a_reply_to_a_waiting_run_resumes_it() {
        for intent in [
            None,
            Some(Intent::NewRequirement),
            Some(Intent::Other),
            Some(Intent::Question),
        ] {
            assert_eq!(
                decide_waiting(intent, true, ActionKind::Run),
                Act::Dispatch,
                "{intent:?}"
            );
        }
        assert_eq!(
            decide_waiting(Some(Intent::StatusOnly), true, ActionKind::Run),
            Act::Nothing
        );
        assert!(waits_for_answer(Some(true), "needs_input"));
        assert!(!waits_for_answer(Some(false), "needs_input"));
        assert!(waits_for_answer(None, "needs_input"));
        assert!(!waits_for_answer(None, "completed"));
        assert_eq!(
            decide_waiting(Some(Intent::Other), false, ActionKind::Run),
            Act::Nothing
        );
    }

    /// A comment on a plan that waits for a yes is answered also when the
    /// model couldn't read it, never one that only reports status.
    #[test]
    fn a_comment_nobody_could_read_is_told_where_to_approve() {
        let told = |i| told_where(i, decide_waiting(i, false, ActionKind::Run));
        assert!(told(None));
        assert!(told(Some(Intent::Question)) && told(Some(Intent::Other)));
        assert!(!told(Some(Intent::StatusOnly)) && !told(Some(Intent::NewRequirement)));
    }
}
