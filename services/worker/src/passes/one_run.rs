//! The claim every fresh run of a ticket takes before it writes anything
//! (`common::one_run`): one run per ticket, whatever carried it in.

use aws_sdk_dynamodb::types::AttributeValue;
use common::local_runs::store;
use common::one_run::{self, Claim, Holder};
use common::run_ending::EndWrite;
use tracing::{info, warn};

use crate::models::TicketMessage;
use crate::WorkerState;

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

/// The ticket a GitHub issue was opened for, from the stored link from the
/// issue to the plan task that opened it (`plan_execute`).
async fn linked_ticket(state: &WorkerState, msg: &TicketMessage) -> Option<String> {
    if msg.issue_number == 0 || state.config.settings_table_name.is_empty() {
        return None;
    }
    let repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s(&msg.team_id))
        .key(
            "sk",
            s(&common::plan_dependents::github_link_sk(
                &repo,
                msg.issue_number,
            )),
        )
        .projection_expression("source_ticket")
        .send()
        .await
        .ok()?
        .item?;
    item.get("source_ticket")
        .and_then(|v| v.as_s().ok())
        .filter(|k| !k.is_empty())
        .cloned()
}

/// The canonical key of the ticket `msg` is for.
pub async fn ticket_key(state: &WorkerState, msg: &TicketMessage) -> String {
    let linked = match msg.source {
        common::messages::TicketSource::Github => linked_ticket(state, msg).await,
        _ => None,
    };
    one_run::canonical(
        &msg.source,
        &msg.ticket_id,
        &format!("{}/{}", msg.repo_owner, msg.repo_name),
        &msg.body,
        linked.as_deref(),
    )
}

/// Who holds the claim, read as it stands now. An error when it can't be
/// read: nobody may take it for free then.
async fn holder(state: &WorkerState, team_id: &str, sk: &str) -> Result<Option<Holder>, String> {
    let read = state
        .dynamo
        .get_item()
        .table_name(&state.config.teams_table_name)
        .key("team_id", s(team_id))
        .key("sk", s(sk))
        .consistent_read(true)
        .send()
        .await
        .map_err(said)?;
    let Some(item) = read.item else {
        return Ok(None);
    };
    let get = |i: &std::collections::HashMap<String, AttributeValue>, k: &str| {
        i.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let run_id = get(&item, "run_id");
    let now = chrono::Utc::now();
    let age = |t: &str| {
        chrono::DateTime::parse_from_rfc3339(t)
            .ok()
            .map(|t| now.signed_duration_since(t))
    };
    let claim_secs = age(&get(&item, "claimed_at")).map_or(i64::MAX, |d| d.num_seconds());
    let run = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", s(team_id))
        .key("run_id", s(&run_id))
        .projection_expression("#s, updated_at, local_state, runner_person_name")
        .expression_attribute_names("#s", "status")
        .consistent_read(true)
        .send()
        .await
        .map_err(said)?
        .item;
    Ok(Some(Holder {
        person: run.as_ref().and_then(store::person_of),
        status: run.as_ref().map(|r| get(r, "status")),
        idle_hours: run
            .as_ref()
            .and_then(|r| age(&get(r, "updated_at")))
            .map_or(i64::MAX, |d| d.num_hours()),
        claim_secs,
        run_id,
    }))
}

fn said<E: std::error::Error>(e: E) -> String {
    aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string()
}

/// Why a fresh run doesn't start.
#[derive(Debug)]
pub enum Refused {
    /// This run holds the ticket.
    HeldBy(String),
    /// Whether a person has a run of the ticket couldn't be read.
    Unread(String),
}

type Item = std::collections::HashMap<String, AttributeValue>;

fn field(i: &Item, k: &str) -> String {
    let v = i.get(k).and_then(|v| v.as_s().ok());
    v.cloned().unwrap_or_default()
}

/// Whether the run `i` is of the ticket of `msg`: a GitHub issue's number is
/// unique only in its repository.
pub fn same_ticket(msg: &TicketMessage, i: &Item) -> bool {
    let issue = matches!(msg.source, common::messages::TicketSource::Github);
    let repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
    !issue || field(i, "repo").eq_ignore_ascii_case(&repo)
}

/// The ticket's other runs: for a GitHub issue, whose number is unique only
/// in its repository, those of its repository.
async fn other_runs(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
) -> Result<Vec<Item>, String> {
    let mut out: Vec<Item> = Vec::new();
    let mut start = None;
    loop {
        let page = state
            .dynamo
            .query()
            .table_name(&state.config.runs_table_name)
            .index_name("ticket-index")
            .key_condition_expression("team_id = :tid AND ticket_id = :ticket")
            .projection_expression("run_id, #s, repo, local_state, runner_person_name")
            .expression_attribute_names("#s", "status")
            .expression_attribute_values(":tid", s(&msg.team_id))
            .expression_attribute_values(":ticket", s(&msg.ticket_id))
            .set_exclusive_start_key(start)
            .send()
            .await
            .map_err(said)?;
        start = page.last_evaluated_key.filter(|k| !k.is_empty());
        out.extend(page.items.unwrap_or_default());
        if start.is_none() {
            break;
        }
    }
    out.retain(|i| field(i, "run_id") != run_id && same_ticket(msg, i));
    Ok(out)
}

/// The note on the run `live`, once, that its ticket came in again while
/// `who` has it.
async fn say_taken(state: &WorkerState, team_id: &str, live: &str, who: &str) {
    let line = one_run::taken_note(who);
    super::add_progress_note_once(state, team_id, live, "ticket_again_line", &line).await;
}

/// Writes the claim: new, or over `from` (a run that ended). False when
/// another writer got there first.
async fn write(
    state: &WorkerState,
    team_id: &str,
    sk: &str,
    run_id: &str,
    from: Option<&str>,
) -> Result<bool, String> {
    let put = state
        .dynamo
        .put_item()
        .table_name(&state.config.teams_table_name)
        .item("team_id", s(team_id))
        .item("sk", s(sk))
        .item("run_id", s(run_id))
        .item("claimed_at", s(&chrono::Utc::now().to_rfc3339()));
    let put = match from {
        None => put.condition_expression("attribute_not_exists(sk) OR run_id = :me"),
        Some(old) => put
            .condition_expression("run_id = :old OR run_id = :me")
            .expression_attribute_values(":old", s(old)),
    }
    .expression_attribute_values(":me", s(run_id));
    match put.send().await {
        Ok(_) => Ok(true),
        Err(e)
            if e.as_service_error()
                .is_some_and(|x| x.is_conditional_check_failed_exception()) =>
        {
            Ok(false)
        }
        Err(e) => Err(aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string()),
    }
}

/// Gives up the claim `run_id` just took: back to the run that had it, or
/// free. Only while it is still `run_id`'s.
async fn let_go(state: &WorkerState, team_id: &str, sk: &str, run_id: &str, had: Option<&str>) {
    let gone = match had {
        Some(old) => write(state, team_id, sk, old, Some(run_id))
            .await
            .map(|_| ()),
        None => state
            .dynamo
            .delete_item()
            .table_name(&state.config.teams_table_name)
            .key("team_id", s(team_id))
            .key("sk", s(sk))
            .condition_expression("run_id = :me")
            .expression_attribute_values(":me", s(run_id))
            .send()
            .await
            .map(|_| ())
            .map_err(said),
    };
    if let Err(e) = gone {
        warn!(run_id, error = %e, "The ticket's claim wasn't given up");
    }
}

/// Takes the ticket's claim for fresh run `run_id`. `Err(run)` when a live
/// run holds the ticket: this trigger starts nothing, and that run's page
/// says the ticket arrived again. A run a person has holds its ticket too,
/// with or without the claim: a second run would work on their branch beside
/// them. Fails open when the claim can't be written, like the ticket lock,
/// but never when it can't be read who has the ticket.
pub async fn claim(state: &WorkerState, msg: &TicketMessage, run_id: &str) -> Result<(), Refused> {
    if state.config.teams_table_name.is_empty() {
        return Ok(());
    }
    let others = other_runs(state, msg, run_id).await;
    for run in others.map_err(Refused::Unread)? {
        if let Some(who) = store::person_of(&run) {
            let live = field(&run, "run_id");
            say_taken(state, &msg.team_id, &live, &who).await;
            return Err(Refused::HeldBy(live));
        }
    }
    let key = ticket_key(state, msg).await;
    let sk = one_run::claim_sk(&key);
    let mut from: Option<String> = None;
    // A lost race is read again once; past that the live holder decides.
    for _ in 0..3 {
        match write(state, &msg.team_id, &sk, run_id, from.as_deref()).await {
            Ok(true) => {
                info!(run_id, ticket = %key, "The run holds its ticket");
                let theirs = match end_earlier_waits(state, msg, run_id).await {
                    Ok(None) => return Ok(()),
                    Ok(Some(theirs)) => theirs,
                    // It doesn't start now, so the ticket isn't its own.
                    Err(e) => {
                        let_go(state, &msg.team_id, &sk, run_id, from.as_deref()).await;
                        return Err(e);
                    }
                };
                // Somebody took it over just now: the ticket is theirs.
                if let Err(e) = write(state, &msg.team_id, &sk, &theirs, Some(run_id)).await {
                    warn!(run_id, ticket = %key, error = %e, "The ticket's claim wasn't given back");
                }
                return Err(Refused::HeldBy(theirs));
            }
            Ok(false) => {}
            Err(e) => {
                warn!(run_id, ticket = %key, error = %e, "Ticket claim failed: allowing the run");
                return Ok(());
            }
        }
        let h = holder(state, &msg.team_id, &sk)
            .await
            .map_err(Refused::Unread)?;
        match one_run::decide(run_id, h.as_ref()) {
            Claim::Take => from = None,
            Claim::TakeOver(old) => from = Some(old),
            Claim::Held(live) => {
                warn!(run_id, live = %live, ticket = %key, ticket_id = %msg.ticket_id, "A live run holds this ticket: no second run");
                if let Some(who) = h.and_then(|h| h.person) {
                    say_taken(state, &msg.team_id, &live, &who).await;
                    return Err(Refused::HeldBy(live));
                }
                super::add_progress_note(
                    state,
                    &msg.team_id,
                    &live,
                    &one_run::held_note(&msg.ticket_id, &msg.source),
                )
                .await;
                return Err(Refused::HeldBy(live));
            }
        }
    }
    warn!(run_id, ticket = %key, "Ticket claim kept changing hands: allowing the run");
    Ok(())
}

/// The ticket's earlier runs still waiting on a person stop waiting once
/// fresh run `run_id` holds the ticket (`one_run::earlier_waits`): each
/// becomes `retried`, replaced by this run, so one ticket has one current
/// run and no old question goes on being reminded. Only while each still
/// waits and nobody took it over. Gives the run somebody did take over
/// meanwhile: `run_id` doesn't start beside them.
async fn end_earlier_waits(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
) -> Result<Option<String>, Refused> {
    let items = other_runs(state, msg, run_id).await;
    let items = items.map_err(Refused::Unread)?;
    let runs: Vec<(String, String, String)> = items
        .iter()
        .map(|i| (field(i, "run_id"), field(i, "status"), field(i, "repo")))
        .collect();
    let repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
    let now = chrono::Utc::now().to_rfc3339();
    for old in one_run::earlier_waits(run_id, &repo, &runs) {
        let ended = state
            .dynamo
            .update_item()
            .table_name(&state.config.runs_table_name)
            .key("team_id", s(&msg.team_id))
            .key("run_id", s(old))
            .update_expression(
                "SET #s = :r, status_run_id = :sri, retried_as = :n, updated_at = :t",
            )
            .condition_expression(format!("#s = :ni AND {}", store::NOT_TAKEN))
            .expression_attribute_values(":taken", s(store::TAKEN))
            .expression_attribute_names("#s", "status")
            .run_status(
                ":r",
                &common::run_ending::gate(old, &common::run_ending::superseded(run_id)),
            )
            .expression_attribute_values(":n", s(run_id))
            .expression_attribute_values(":t", s(&now))
            .expression_attribute_values(":ni", s(common::run_status::NEEDS_INPUT))
            .send()
            .await;
        let Err(e) = ended else {
            info!(run_id, old, ticket_id = %msg.ticket_id, "An earlier waiting run of the ticket no longer waits");
            super::add_progress_note(state, &msg.team_id, old, &one_run::ended_wait_note(run_id))
                .await;
            continue;
        };
        // It moved on, or somebody took it over since it was listed.
        warn!(run_id, old, error = %said(e), "An earlier waiting run wasn't ended");
        let now = super::local_run::land::read_text(state, &msg.team_id, old, "local_state").await;
        if now.map_err(Refused::Unread)? == store::TAKEN {
            return Ok(Some(old.to_string()));
        }
    }
    Ok(None)
}

/// Ends the record its start left for `run_id`, still queued, when it
/// doesn't start because the run `live` has its ticket: `retried`, with a
/// note that links the other. When that can't be written, the message comes
/// again, and so it does when its sender hasn't written the record yet.
pub async fn end_queued(state: &WorkerState, msg: &TicketMessage, run_id: &str, live: &str) {
    if live == run_id {
        return;
    }
    let mut waits = RECORD_SOON_MS.into_iter();
    let why = loop {
        let e = match end_once(state, &msg.team_id, run_id, live).await {
            Ok(()) => return,
            Err(e) => e,
        };
        if !common::run_fail::is_condition_failed(&e) {
            break said(e);
        }
        // None was to be written: nothing to end.
        if !msg.recorded {
            return;
        }
        let why = match super::status_of(state, msg, run_id).await {
            Ok(now) if now.is_empty() => "its record isn't there yet".to_string(),
            Ok(now) if now == common::run_status::QUEUED => "it was recorded just now".into(),
            // It isn't queued any more.
            Ok(_) => return,
            Err(e) => break e,
        };
        let Some(ms) = waits.next() else { break why };
        tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
    };
    let e = super::comes_back::NotKept::new(why);
    warn!(run_id, live, error = %e, "A run that doesn't start wasn't ended: its message comes again");
}

/// How long to wait for a record its sender writes right after the message.
const RECORD_SOON_MS: [u64; 2] = [300, 600];

type EndError =
    aws_sdk_dynamodb::error::SdkError<aws_sdk_dynamodb::operation::update_item::UpdateItemError>;

/// The write of [`end_queued`], and its note.
async fn end_once(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    live: &str,
) -> Result<(), EndError> {
    state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", s(team_id))
        .key("run_id", s(run_id))
        .update_expression("SET #s = :r, status_run_id = :sri, retried_as = :n, updated_at = :t")
        .condition_expression("#s = :queued")
        .expression_attribute_names("#s", "status")
        .run_status(
            ":r",
            &common::run_ending::gate(run_id, &common::run_ending::superseded(live)),
        )
        .expression_attribute_values(":n", s(live))
        .expression_attribute_values(":t", s(&chrono::Utc::now().to_rfc3339()))
        .expression_attribute_values(":queued", s(common::run_status::QUEUED))
        .send()
        .await?;
    let at = common::public_urls::app_url(&state.config.stage);
    let note = one_run::not_started_note(&format!("{at}/runs/detail?id={live}"));
    super::add_progress_note(state, team_id, run_id, &note).await;
    Ok(())
}

/// Whether the ticket of `run_id` went on to a later run
/// (`one_run::passed_on`).
pub async fn passed_on(state: &WorkerState, msg: &TicketMessage, run_id: &str) -> bool {
    if state.config.teams_table_name.is_empty() || msg.ticket_id.trim().is_empty() {
        return false;
    }
    let sk = one_run::claim_sk(&ticket_key(state, msg).await);
    let held = holder(state, &msg.team_id, &sk).await.ok().flatten();
    one_run::passed_on(run_id, held.as_ref())
}

/// The live run that holds the ticket named `key` (seen from `repo`), if any:
/// its claim, or for a run that started before claims were kept, a live run
/// carrying that ticket id.
pub async fn live_run(state: &WorkerState, team_id: &str, key: &str, repo: &str) -> Option<String> {
    let canonical = one_run::canonical(
        &common::messages::TicketSource::Jira,
        key,
        repo,
        "",
        Some(key),
    );
    let held = holder(state, team_id, &one_run::claim_sk(&canonical)).await;
    if let Some(h) = held.ok().flatten() {
        if h.live() {
            return Some(h.run_id);
        }
    }
    let out = state
        .dynamo
        .query()
        .table_name(&state.config.runs_table_name)
        .index_name("ticket-index")
        .key_condition_expression("team_id = :tid AND ticket_id = :ticket")
        .expression_attribute_values(":tid", s(team_id))
        .expression_attribute_values(":ticket", s(&key.to_ascii_uppercase()))
        .send()
        .await
        .ok()?;
    let now = chrono::Utc::now();
    out.items().iter().find_map(|item| {
        let get = |k: &str| item.get(k).and_then(|v| v.as_s().ok()).cloned();
        let idle_hours = get("updated_at")
            .and_then(|t| chrono::DateTime::parse_from_rfc3339(&t).ok())
            .map_or(i64::MAX, |t| now.signed_duration_since(t).num_hours());
        let h = Holder {
            run_id: get("run_id")?,
            status: get("status"),
            idle_hours,
            claim_secs: i64::MAX,
            person: store::person_of(item),
        };
        h.live().then_some(h.run_id)
    })
}
