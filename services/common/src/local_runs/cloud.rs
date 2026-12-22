//! Runs in CoderHelm's cloud tell a person the way runs on their machine
//! do: through [`super::send::tell`], so the bell, the desktop, the phone,
//! email, quiet hours, the digest and the person's choices are the same.
//!
//! - **When.** The run asks a question, needs an approval or names another
//!   step only a person can take; it stopped and CoderHelm won't go on by
//!   itself; its pull request is ready. Read from the run's own record at
//!   the moment of telling ([`event_of`]), so a run that moved on (answered,
//!   retried, merged) tells nobody.
//! - **Who.** As For you decides whose a run is ([`people`]): the person the
//!   ticket was given to, alone; otherwise who started the run and the
//!   ticket's assignee. Members of the run's team only. A run nobody owns
//!   tells nobody.
//! - **Once.** An event's version comes from what it says ([`version_of`]):
//!   a redelivered message or a reminder of the same wait is the same event.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use runner_api::notify::Moment;
use sha2::{Digest as _, Sha256};
use tracing::warn;

use super::send::{self, Ctx, Tell, Told};
use crate::run_questions::{Asked, FIELD_QUESTIONS};
use crate::run_status as rs;
use crate::run_wait::WaitingOn;

type Item = HashMap<String, AttributeValue>;

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn gs<'a>(i: &'a Item, k: &str) -> &'a str {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .map(String::as_str)
        .unwrap_or("")
}

fn gn(i: &Item, k: &str) -> u64 {
    i.get(k)
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse().ok())
        .unwrap_or(0)
}

/// Something of a run a person is told about.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Event {
    pub moment: Moment,
    /// The fixed words' code (`runner_api::notify::KINDS`).
    pub kind: &'static str,
    /// What makes it this event and no other: the questions, the approval,
    /// the error.
    pub what: String,
}

/// The event of an approval, asked while the run works or left waiting.
fn approval(id: &str) -> Event {
    Event {
        moment: Moment::NeedsAnswer,
        kind: "needs_approval",
        what: format!("approval {id}"),
    }
}

/// Pure: what the run's record says a person should hear now, if anything.
/// `goes_on`: CoderHelm resumes this failed run by itself.
pub fn event_of(run: &Item, goes_on: bool) -> Option<Event> {
    match gs(run, "status") {
        rs::NEEDS_INPUT => waiting(run),
        rs::NEEDS_OUTSIDE_CHANGE => Some(Event {
            moment: Moment::NeedsAnswer,
            kind: "needs_you",
            what: gs(run, "error_message").to_string(),
        }),
        // Each try that fails is its own event; the same try told twice
        // isn't.
        rs::FAILED if !goes_on => Some(Event {
            moment: Moment::Failed,
            kind: "failed",
            what: format!("{} {}", gn(run, "run_step"), gs(run, "error_message")),
        }),
        rs::COMPLETED | rs::SUCCESS => pr_ready(run),
        _ => None,
    }
}

fn waiting(run: &Item) -> Option<Event> {
    let wait = WaitingOn::of_item(run);
    // Paused on the token limit: it goes on by itself.
    if wait.as_ref().is_some_and(|w| w.pause.is_some()) {
        return None;
    }
    let policy = gs(run, "policy_approval");
    if !policy.is_empty()
        && wait
            .as_ref()
            .is_some_and(|w| w.action == crate::run_wake::APPROVAL_ACTION)
    {
        return Some(approval(policy));
    }
    let asked: Vec<String> = serde_json::from_str::<Asked>(gs(run, FIELD_QUESTIONS))
        .map(|a| a.questions.into_iter().map(|q| q.question).collect())
        .unwrap_or_default();
    if asked.iter().any(|q| !q.trim().is_empty()) {
        return Some(Event {
            moment: Moment::NeedsAnswer,
            kind: "needs_answer",
            what: asked.join("\n"),
        });
    }
    let w = wait?;
    if w.action.starts_with("Review pull request")
        || w.action.starts_with("Review the pull request")
    {
        return pr_ready_event(run);
    }
    Some(Event {
        moment: Moment::NeedsAnswer,
        kind: if w.action.starts_with("Approve") {
            "needs_approval"
        } else {
            "needs_you"
        },
        what: w.action,
    })
}

/// The finished run's pull request is a person's now: open, its own (not
/// one that already covered the ticket), and not held as a draft.
fn pr_ready(run: &Item) -> Option<Event> {
    if run.contains_key("draft_hold") || run.contains_key("covered_by") {
        return None;
    }
    pr_ready_event(run)
}

fn pr_ready_event(run: &Item) -> Option<Event> {
    let number = gn(run, "pr_number");
    let over = matches!(gs(run, "pr_outcome"), "merged" | "closed");
    // The machine's work was told as it landed ("finished").
    let told = run
        .get("local_landed")
        .and_then(|v| v.as_bool().ok())
        .copied()
        .unwrap_or(false);
    (number > 0 && !over && !told).then(|| Event {
        moment: Moment::PrReady,
        kind: "pr_ready_cloud",
        what: format!("pull request {number}"),
    })
}

/// The event's version for one person: the same event for the same person
/// is the same number, whatever message brought it.
pub fn version_of(e: &Event, person: &str) -> u64 {
    let d = Sha256::digest(format!("{}\n{person}\n{}", e.kind, e.what));
    u64::from_be_bytes(d[..8].try_into().unwrap_or_default())
}

// ── Who ──────────────────────────────────────────────────────────────────

struct Member {
    id: String,
    email: String,
    github: String,
}

/// The team's active members, every page.
async fn members(ctx: &Ctx<'_>, team: &str) -> Result<Vec<Member>, String> {
    let items = super::notify::query_all(ctx.dynamo, ctx.users_table, team, "USER#", None).await?;
    Ok(items
        .iter()
        .filter(|i| matches!(gs(i, "status"), "" | "active"))
        .map(|i| Member {
            id: gs(i, "sk").to_string(),
            email: gs(i, "email").to_string(),
            github: gs(i, "github_login").to_string(),
        })
        .collect())
}

/// Whose the run is, as members of its team: the person the ticket was
/// given to, alone; otherwise who started it and the ticket's assignee.
/// Someone without a linked account is nobody's guess: no one is told for
/// them.
pub async fn people(ctx: &Ctx<'_>, team: &str, run: &Item) -> Result<Vec<String>, String> {
    let all = members(ctx, team).await?;
    let is_member = |id: &str| all.iter().any(|m| m.id == id);
    let ticket = gs(run, "ticket_id");
    if !ticket.is_empty() {
        let given = crate::foryou::read_given(ctx.dynamo, ctx.table, team, ticket).await;
        if let Some(g) = given.filter(|g| !g.owner.is_empty()) {
            return Ok(Some(g.owner).filter(|o| is_member(o)).into_iter().collect());
        }
    }
    let links = crate::identity::Reader {
        dynamo: ctx.dynamo,
        settings: ctx.table,
        users: ctx.users_table,
    };
    let mut out: Vec<String> = Vec::new();
    let mut add = |id: Option<String>| {
        if let Some(id) = id.filter(|id| is_member(id) && !out.contains(id)) {
            out.push(id);
        }
    };
    let by = crate::requester::Requester::from_run(
        gs(run, "requester_key"),
        gs(run, "requester_name"),
        gs(run, "requester_email"),
        gs(run, "sender"),
    );
    if let Some(r) = by.filter(|r| !r.is_coderhelm()) {
        let mut who = None;
        if let Some(account) = r.jira_id() {
            who = crate::identity::member_of_jira_account(&links, team, account).await;
        } else if let Some(login) = r.key.strip_prefix("github:") {
            who = all
                .iter()
                .find(|m| !m.github.is_empty() && m.github.eq_ignore_ascii_case(login))
                .map(|m| m.id.clone());
        }
        let email = r.key.strip_prefix("email:").unwrap_or(&r.email);
        if who.is_none() && !email.is_empty() {
            who = all
                .iter()
                .find(|m| m.email.eq_ignore_ascii_case(email))
                .map(|m| m.id.clone());
        }
        add(who);
    }
    let assignee = [super::route::FIELD_ASSIGNEE, "assignee_id"]
        .into_iter()
        .map(|k| gs(run, k))
        .find(|v| !v.is_empty());
    match assignee {
        Some(id) => add(Some(id.to_string())),
        None => {
            let account = gs(run, super::route::FIELD_ASSIGNEE_ACCOUNT);
            if !account.is_empty() {
                add(crate::identity::member_of_jira_account(&links, team, account).await);
            }
        }
    }
    Ok(out)
}

// ── Telling ──────────────────────────────────────────────────────────────

/// The run as it stands now.
pub(super) async fn read_run(ctx: &Ctx<'_>, team: &str, run_id: &str) -> Result<Item, String> {
    ctx.dynamo
        .get_item()
        .table_name(ctx.runs_table)
        .key("team_id", s(team))
        .key("run_id", s(run_id))
        .consistent_read(true)
        .send()
        .await
        .map(|r| r.item.unwrap_or_default())
        .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(e).to_string())
}

/// The run's status just changed, or was found changed: tells whoever it
/// is for. Each person told, with what was sent.
pub async fn on_run(
    ctx: &Ctx<'_>,
    team: &str,
    run_id: &str,
    goes_on: impl Fn(&Item) -> bool,
) -> Vec<(String, Told)> {
    let run = match read_run(ctx, team, run_id).await {
        Ok(r) => r,
        Err(e) => {
            warn!(run_id, error = %e, "The run wasn't read, so nobody was told about it");
            return Vec::new();
        }
    };
    let Some(e) = event_of(&run, goes_on(&run)) else {
        return Vec::new();
    };
    tell_all(ctx, team, run_id, &run, &e).await
}

/// The queued side of an approval ([`send::NoticeCheck::Approval`]): read
/// again, so one answered in the meantime tells nobody.
pub async fn approval_asked(ctx: &Ctx<'_>, team: &str, id: &str) {
    use crate::agent_policy::store::{DynamoStore, PolicyStore};
    let store = DynamoStore::new(ctx.dynamo.clone(), ctx.table.to_string());
    match store.get_approval(team, id).await {
        Ok(Some(a)) => {
            on_approval(ctx, team, &a).await;
        }
        Ok(None) => {}
        Err(e) => warn!(approval = id, error = %e, "The approval wasn't read, so nobody was told"),
    }
}

/// Pure: the run is over, so nothing it asked needs an answer.
pub(super) fn over(run: &Item) -> bool {
    send::over(gs(run, "status"))
}

/// Whether a card of the run still waits for a yes or no.
pub(super) async fn approval_open(ctx: &Ctx<'_>, team: &str, run_id: &str) -> bool {
    use crate::agent_policy::store::{DynamoStore, PolicyStore};
    let store = DynamoStore::new(ctx.dynamo.clone(), ctx.table.to_string());
    store
        .list_approvals(team, true)
        .await
        .is_ok_and(|all| all.iter().any(|a| a.run_id == run_id))
}

/// An approval a working run waits for, still unanswered.
pub async fn on_approval(
    ctx: &Ctx<'_>,
    team: &str,
    a: &crate::agent_policy::approvals::Approval,
) -> Vec<(String, Told)> {
    use crate::agent_policy::approvals::Status;
    if a.run_id.is_empty() || a.status != Status::Pending {
        return Vec::new();
    }
    match read_run(ctx, team, &a.run_id).await {
        Ok(run) if !over(&run) => tell_all(ctx, team, &a.run_id, &run, &approval(&a.id)).await,
        Ok(_) => Vec::new(),
        Err(e) => {
            warn!(run_id = %a.run_id, error = %e, "The run wasn't read, so nobody was told about its approval");
            Vec::new()
        }
    }
}

async fn tell_all(
    ctx: &Ctx<'_>,
    team: &str,
    run_id: &str,
    run: &Item,
    e: &Event,
) -> Vec<(String, Told)> {
    let who = match people(ctx, team, run).await {
        Ok(p) => p,
        Err(e) => {
            warn!(run_id, error = %e, "The team's members weren't read, so nobody was told about the run");
            return Vec::new();
        }
    };
    let mut out = Vec::new();
    for person in who {
        let told = send::tell(
            ctx,
            &Tell {
                team,
                person: &person,
                moment: e.moment,
                kind: e.kind,
                ticket_key: gs(run, "ticket_id"),
                run_id,
                round: 0,
                version: version_of(e, &person),
            },
        )
        .await;
        out.push((person, told));
    }
    out
}
