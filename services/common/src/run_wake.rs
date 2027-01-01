//! A run that waits on a person goes on by itself once the person's input
//! arrives.
//!
//! A run that stopped for a person used to say "... then press Retry", and
//! a comment on its ticket was only kept as context for some later run. The
//! person answered and the run went on waiting. Now what the run waits for
//! wakes it, the way a person's Retry would (`POST /api/runs/{id}/retry`):
//!
//! - [`Wake::Comment`]: a person's comment or reply on the run's ticket
//!   (a Jira comment, or a comment on the GitHub issue);
//! - [`Wake::Access`]: GitHub reports access granted to the CoderHelm app
//!   (a repository added to its installation, a permission accepted, the
//!   app installed again);
//! - [`Wake::Limit`]: the team's usage limit raised or cleared so runs may
//!   start again, or a new month that resets it (the worker's 15-minute
//!   sweep reads each waiting team's limit: `passes::run_wake`);
//! - [`Wake::Approval`]: the approval the run's agent policy asked for was
//!   answered: the same run goes on, so the one-time grant (kept for that
//!   run) applies ([`approval_resumes`]);
//! - [`Wake::AwsAccess`]: the AWS access a run's question asked for
//!   (`aws_access::Grant`) is granted: the account's access stack holds it,
//!   or IAM's simulator says the role may take it ([`aws_grant_of`]);
//! - an alert run (no ticket thread): the alert firing again resumes it,
//!   and the alert clearing closes it ([`alert_wake`], [`for_alert`]).
//!
//! Every wait names one of these in its action ([`CONTINUES`]), so what a
//! person reads is what happens. Only a decision a person makes about the
//! run itself (an approval its policy asks for, or a person's own stop or
//! draft of it) waits for that decision, where it is made: a comment never
//! restarts a run a person stopped.
//!
//! A wake marks the waiting run superseded before it queues the new run. If
//! the queue refuses, [`put_back`] writes the run back to waiting (only
//! while it still holds that wake's write), so the next event, sweep or
//! Retry finds it again instead of a superseded run with no successor.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;

use crate::handback::HumanOnly;

/// What a waiting run's action ends with: the run goes on by itself.
pub const CONTINUES: &str = "the run continues by itself when the comment arrives";

/// The action of a wait a comment on the ticket answers: `what` a person
/// does, then that a comment says so, then that the run goes on by itself.
pub fn by_comment(what: &str) -> String {
    format!(
        "{}, then say so in a comment on the ticket; {CONTINUES}",
        what.trim().trim_end_matches('.')
    )
}

/// What wakes a waiting run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Wake {
    /// A person's comment or reply on the run's ticket.
    Comment,
    /// Access granted to the CoderHelm GitHub app.
    Access,
    /// The team's usage limit raised or cleared, or reset by a new month.
    Limit,
    /// The approval the run waited for was answered.
    Approval,
    /// The AWS access the run's question asked for was granted.
    AwsAccess,
}

/// What a run waiting on its agent policy's approval asks. The answer
/// resumes the same run by itself (the grant is kept for that run).
pub const APPROVAL_ACTION: &str = "Answer the approval request this run is waiting on (Agents, \
    Approvals, or the link sent with it); the run goes on by itself once it is answered";

/// The status of a run that waits on a person.
pub const WAITING: &str = "needs_input";

/// Whether `wake` starts a run that waits on a person for `why` (the wait's
/// `handback`; `None` when the wait names none). A comment answers every
/// wait but the three a comment can't settle: the usage limit (only the
/// setting lifts it), an approval the team's policy asks for (answered
/// where the policy asks), and a person's own action on the run (a stop, a
/// PR put back to draft: only that person's Retry or ready undoes it).
pub fn wakes(why: Option<HumanOnly>, wake: Wake) -> bool {
    match wake {
        Wake::Comment => !matches!(
            why,
            Some(HumanOnly::UsageLimit | HumanOnly::Approval | HumanOnly::PersonAction)
        ),
        Wake::Access | Wake::AwsAccess => {
            matches!(why, Some(HumanOnly::MissingAccess | HumanOnly::Credential))
        }
        Wake::Limit => why == Some(HumanOnly::UsageLimit),
        Wake::Approval => why == Some(HumanOnly::Approval),
    }
}

/// Whether the answer to approval `approval_id` resumes the run with
/// `status` that waited on `handback` for `waited_for` (its
/// `policy_approval`): only that run, only while it still waits.
pub fn approval_resumes(status: &str, handback: &str, waited_for: &str, approval_id: &str) -> bool {
    !approval_id.is_empty()
        && waited_for == approval_id
        && wakes_run(status, handback, Wake::Approval)
}

/// What an alert's delivery does to its run that waits on a person.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AlertWake {
    /// The alert fired again: the run goes on, as Retry would.
    Resume,
    /// The alert cleared by itself: nothing is left to fix, the run closes.
    Close,
}

/// [`AlertWake`] for a run with `status` waiting on `handback`, when its
/// alert fires again (`cleared` false) or clears. `None` for a run that
/// doesn't wait, or waits on the usage limit or an approval (only those
/// lift it; a clear still closes it).
pub fn alert_wake(status: &str, handback: &str, cleared: bool) -> Option<AlertWake> {
    if status != WAITING {
        return None;
    }
    if cleared {
        return Some(AlertWake::Close);
    }
    wakes(HumanOnly::from_code(handback), Wake::Comment).then_some(AlertWake::Resume)
}

/// What an alert run's wait asks: an alert has no ticket thread, so a
/// comment can't answer it. The person does what `action` names, then
/// presses Retry on the run page; the run also goes on by itself when the
/// alert fires again, and closes by itself when it clears.
pub fn for_alert(action: &str) -> String {
    format!(
        "{}. Once that is done, press Retry on the run page; the run also goes on by itself \
         when the alert fires again, and closes by itself when it clears",
        without_a_thread(action)
    )
}

/// What the wait of a run with no ticket asks, for its source: an alert's
/// ([`for_alert`]), or a task's (`start_work`), whose page is where it is
/// answered and retried.
pub fn without_ticket(source: &crate::messages::TicketSource, action: &str) -> String {
    match source {
        crate::messages::TicketSource::Task => format!(
            "{}. Once that is done, answer or press Retry on the run page",
            without_a_thread(action)
        ),
        _ => for_alert(action),
    }
}

/// `action` with no ticket to comment on.
fn without_a_thread(action: &str) -> String {
    let what = match action.find(", then say so in a comment on the ticket") {
        Some(i) => &action[..i],
        None => match action.find("; the run continues by itself") {
            Some(i) => &action[..i],
            None => action,
        },
    };
    // No thread to comment on: the decision is the person's to act on.
    let what = what
        .replace("Say in a comment on the ticket ", "Decide ")
        .replace(" in a comment on the ticket", "");
    what.trim().trim_end_matches('.').to_string()
}

/// The AWS access a waiting run's question asked for, from its stored
/// questions (`run_questions::Asked`).
pub fn aws_grant_of(item: &HashMap<String, AttributeValue>) -> Option<crate::aws_access::Grant> {
    item.get(crate::run_questions::FIELD_QUESTIONS)
        .and_then(|v| v.as_s().ok())
        .and_then(|s| serde_json::from_str::<crate::run_questions::Asked>(s).ok())?
        .questions
        .into_iter()
        .find_map(|q| q.aws_grant)
}

/// Whether access granted in `account` wakes the run with `status`,
/// waiting on `handback` for `grant`: it waits for that account, and
/// `granted` says every read it asked for is granted now. A GitHub access
/// event ([`Wake::Access`]) never wakes it.
pub fn aws_access_wakes(
    status: &str,
    handback: &str,
    grant: Option<&crate::aws_access::Grant>,
    account: &str,
    granted: impl Fn(&crate::aws_access::Need) -> bool,
) -> bool {
    let Some(g) = grant else {
        return false;
    };
    wakes_run(status, handback, Wake::AwsAccess)
        && g.account == account
        && !g.needs.is_empty()
        && g.needs.iter().all(granted)
}

/// [`wakes`] for a run with `status` whose wait recorded `handback` (its
/// code, `HumanOnly::code`): only a run that waits on a person is woken.
pub fn wakes_run(status: &str, handback: &str, wake: Wake) -> bool {
    status == WAITING && wakes(HumanOnly::from_code(handback), wake)
}

/// Whether a run waiting for access in `repo` (`owner/name`, the run's own;
/// empty when it has none) is the one access granted to `added` repositories
/// wakes: its own repository was added, or its wait names one that was.
/// Access granted without a repository list (a permission accepted, the app
/// installed again) wakes every run waiting for access.
pub fn access_reaches(repo: &str, wait_text: &str, added: &[String]) -> bool {
    if added.is_empty() {
        return true;
    }
    let text = wait_text.to_ascii_lowercase();
    added.iter().any(|a| {
        let a = a.trim().to_ascii_lowercase();
        !a.is_empty() && (repo.eq_ignore_ascii_case(&a) || text.contains(&a))
    })
}

/// The write that undoes a wake whose new run couldn't be queued: the run
/// `item` (as read before the wake) goes back to waiting with the status
/// key ([`crate::run_ending::restored_sri`]) and ending it had, only while it still holds the wake's own write
/// (`woken_sri`, the status key it set, and `woken_at`, its `updated_at`).
#[derive(Debug, Clone, PartialEq)]
pub struct PutBack {
    pub update: String,
    pub condition: &'static str,
    pub values: Vec<(&'static str, AttributeValue)>,
}

/// [`PutBack`] for `item` after a wake that wrote `woken_sri` at `woken_at`.
pub fn put_back_write(
    item: &HashMap<String, AttributeValue>,
    woken_sri: AttributeValue,
    woken_at: &str,
) -> PutBack {
    let run_id = item
        .get("run_id")
        .and_then(|v| v.as_s().ok())
        .map(String::as_str)
        .unwrap_or("");
    // Only a waiting run is woken, so its key was the waiting one.
    let mut values = vec![
        (":waiting", AttributeValue::S(WAITING.into())),
        (":sri", crate::run_ending::restored_sri(WAITING, run_id)),
        (":woken_sri", woken_sri),
        (":woken_at", AttributeValue::S(woken_at.into())),
        (":now", AttributeValue::S(chrono::Utc::now().to_rfc3339())),
    ];
    let ending = crate::run_ending::FIELD_ENDING;
    let update = match item.get(ending) {
        Some(e) => {
            values.push((":ending", e.clone()));
            format!(
                "SET #s = :waiting, status_run_id = :sri, updated_at = :now, {ending} = :ending"
            )
        }
        None => {
            format!("SET #s = :waiting, status_run_id = :sri, updated_at = :now REMOVE {ending}")
        }
    };
    PutBack {
        update,
        condition: "status_run_id = :woken_sri AND updated_at = :woken_at",
        values,
    }
}

/// Puts the woken run `item` back to waiting after its new run couldn't be
/// queued ([`put_back_write`]). Returns whether it was put back; `false`
/// when something else moved it meanwhile (a Retry, another wake).
pub async fn put_back(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    item: &HashMap<String, AttributeValue>,
    woken_sri: AttributeValue,
    woken_at: &str,
) -> bool {
    let key = |k: &str| {
        item.get(k)
            .cloned()
            .unwrap_or_else(|| AttributeValue::S(String::new()))
    };
    let w = put_back_write(item, woken_sri, woken_at);
    let mut req = dynamo
        .update_item()
        .table_name(table)
        .key("team_id", key("team_id"))
        .key("run_id", key("run_id"))
        .update_expression(w.update)
        .condition_expression(w.condition)
        .expression_attribute_names("#s", "status");
    for (k, v) in w.values {
        req = req.expression_attribute_values(k, v);
    }
    match req.send().await {
        Ok(_) => true,
        Err(e) => {
            tracing::warn!(error = %e, "A woken run couldn't be put back to waiting");
            false
        }
    }
}

/// The ticket id of an alert's runs for its fingerprint (stable across
/// repeats), as the gateway gives it when the alert starts a run.
pub fn alert_ticket_id(fingerprint: &str) -> String {
    format!(
        "ALERT-{}",
        crate::content_hash(fingerprint)[..8].to_uppercase()
    )
}

fn text<'a>(item: &'a HashMap<String, AttributeValue>, k: &str) -> &'a str {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .map(String::as_str)
        .unwrap_or("")
}

/// Whether a comment on the ticket of the run `item` resumes it, and what
/// the run waits for (its wait's action), for the worker's reading of the
/// comment.
pub fn comment_wakes(item: &HashMap<String, AttributeValue>) -> (bool, String) {
    if crate::local_runs::store::person_of(item).is_some() {
        return (false, String::new());
    }
    let wait = crate::run_wait::WaitingOn::of_item(item).unwrap_or_default();
    let resumes = wakes_run(text(item, "status"), &wait.handback, Wake::Comment);
    (resumes, if resumes { wait.action } else { String::new() })
}

/// The run a ticket run started for a waiting run takes up (its plan and
/// branch), as Retry does: unless the plan was what stopped it
/// (`run_status::retry_resumes_stop`).
pub fn resumed_from(item: &HashMap<String, AttributeValue>) -> Option<String> {
    let run_id = text(item, "run_id");
    let error = format!("{} {}", text(item, "error_message"), text(item, "error"));
    (!run_id.is_empty()
        && crate::run_status::retry_resumes_stop(
            text(item, "current_pass"),
            text(item, crate::run_recovery::FIELD_ERROR_KIND),
            &error,
        ))
    .then(|| run_id.to_string())
}

/// The newest run of `ticket_id` for the team.
pub async fn newest_of_ticket(
    dynamo: &aws_sdk_dynamodb::Client,
    runs_table: &str,
    team_id: &str,
    ticket_id: &str,
) -> Option<HashMap<String, AttributeValue>> {
    let newest = newest_in(dynamo, runs_table, (team_id, ticket_id), "").await;
    newest.ok().flatten()
}

/// The newest run of the team's ticket, as its own record says now; in
/// `repo` only, when it names one (an issue's number is one per repository).
pub async fn newest_in(
    dynamo: &aws_sdk_dynamodb::Client,
    runs_table: &str,
    (team_id, ticket_id): (&str, &str),
    repo: &str,
) -> Result<Option<HashMap<String, AttributeValue>>, String> {
    let said =
        |e: &dyn std::error::Error| aws_sdk_dynamodb::error::DisplayErrorContext(e).to_string();
    let runs = dynamo
        .query()
        .table_name(runs_table)
        .index_name("ticket-index")
        .key_condition_expression("team_id = :tid AND ticket_id = :ticket")
        .expression_attribute_values(":tid", AttributeValue::S(team_id.to_string()))
        .expression_attribute_values(":ticket", AttributeValue::S(ticket_id.to_string()))
        .into_paginator()
        .items()
        .send()
        .try_collect()
        .await
        .map_err(|e| said(&e))?;
    let there = |i: &&HashMap<String, AttributeValue>| {
        repo.is_empty() || text(i, "repo").eq_ignore_ascii_case(repo)
    };
    let newest = runs.iter().filter(there).map(|i| text(i, "run_id")).max();
    let Some(newest) = newest else {
        return Ok(None);
    };
    // The index follows a little later.
    let read = dynamo
        .get_item()
        .table_name(runs_table)
        .key("team_id", AttributeValue::S(team_id.to_string()))
        .key("run_id", AttributeValue::S(newest.to_string()))
        .consistent_read(true)
        .send()
        .await
        .map_err(|e| said(&e))?;
    Ok(read.item)
}

/// Why a waiting alert run closes when its alert cleared.
pub const ALERT_CLEARED_WHY: &str = "the alert cleared by itself, so nothing is left to fix";

/// Closes the waiting alert run `item` whose alert cleared by itself (only
/// while it still waits). Returns whether it closed.
pub async fn close_cleared(
    dynamo: &aws_sdk_dynamodb::Client,
    runs_table: &str,
    team_id: &str,
    item: &HashMap<String, AttributeValue>,
) -> bool {
    use crate::run_ending::EndWrite;
    let run_id = text(item, "run_id").to_string();
    let why = ALERT_CLEARED_WHY;
    let now = chrono::Utc::now().to_rfc3339();
    let closed = dynamo
        .update_item()
        .table_name(runs_table)
        .key("team_id", AttributeValue::S(team_id.to_string()))
        .key("run_id", AttributeValue::S(run_id.clone()))
        .update_expression(
            "SET #status = :s, status_run_id = :sri, updated_at = :t, \
             progress_notes = list_append(if_not_exists(progress_notes, :empty), :n)",
        )
        .condition_expression("#status = :waiting")
        .expression_attribute_names("#status", "status")
        .run_status(
            ":s",
            &crate::run_ending::gate(
                &run_id,
                &crate::run_ending::RunEnd::Stopped(crate::run_ending::Stopped {
                    reason: crate::run_ending::Stop::ClosedBy {
                        who: "CoderHelm".into(),
                        why: why.into(),
                    },
                    tried: Default::default(),
                }),
            ),
        )
        .expression_attribute_values(":waiting", AttributeValue::S(WAITING.into()))
        .expression_attribute_values(":empty", AttributeValue::L(vec![]))
        .expression_attribute_values(
            ":n",
            AttributeValue::L(vec![AttributeValue::M(HashMap::from([
                (
                    "message".to_string(),
                    AttributeValue::S(format!("Closed: {why}.")),
                ),
                ("timestamp".to_string(), AttributeValue::S(now.clone())),
            ]))]),
        )
        .expression_attribute_values(":t", AttributeValue::S(now))
        .send()
        .await;
    if closed.is_ok() {
        tracing::info!(run_id, "Alert cleared: its waiting run closed");
    }
    closed.is_ok()
}

/// The alert whose runs' ticket is `ticket_id` cleared: its newest run, when
/// it waits on a person, closes ([`alert_wake`] with `cleared`, then
/// [`close_cleared`]). The one path every recovery takes, whether it posts
/// at once or after a route's quiet window. Returns whether a run closed.
pub async fn alert_cleared(
    dynamo: &aws_sdk_dynamodb::Client,
    runs_table: &str,
    team_id: &str,
    ticket_id: &str,
) -> bool {
    let Some(item) = newest_of_ticket(dynamo, runs_table, team_id, ticket_id).await else {
        return false;
    };
    let wait = crate::run_wait::WaitingOn::of_item(&item).unwrap_or_default();
    match alert_wake(text(&item, "status"), &wait.handback, true) {
        Some(AlertWake::Close) => close_cleared(dynamo, runs_table, team_id, &item).await,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_comment_wakes_every_wait_a_comment_can_answer() {
        for why in [
            HumanOnly::ProductDecision,
            HumanOnly::AmbiguousTicket,
            HumanOnly::Credential,
            HumanOnly::MissingAccess,
            HumanOnly::HeldByAnother,
            HumanOnly::Unrepaired,
        ] {
            assert!(wakes(Some(why), Wake::Comment), "{why:?}");
        }
        assert!(wakes(None, Wake::Comment));
        assert!(!wakes(Some(HumanOnly::UsageLimit), Wake::Comment));
        assert!(!wakes(Some(HumanOnly::Approval), Wake::Comment));
    }

    #[test]
    fn a_comment_never_restarts_a_run_a_person_stopped_or_drafted() {
        assert!(!wakes(Some(HumanOnly::PersonAction), Wake::Comment));
        assert!(!wakes_run("needs_input", "person_action", Wake::Comment));
        assert_eq!(alert_wake("needs_input", "person_action", false), None);
        assert_eq!(
            alert_wake("needs_input", "person_action", true),
            Some(AlertWake::Close)
        );
    }

    /// A recovery closes its waiting run whatever the run waits on, and
    /// whichever way it posts (at once, or after the route's quiet window):
    /// both find the run by the same ticket.
    #[test]
    fn a_cleared_alert_closes_its_waiting_run_however_the_recovery_posts() {
        for why in crate::handback::HUMAN_ONLY {
            assert_eq!(
                alert_wake(WAITING, why.code(), true),
                Some(AlertWake::Close),
                "{why:?}"
            );
        }
        assert_eq!(alert_wake(WAITING, "", true), Some(AlertWake::Close));
        // Only a run that waits: a finished or running one is left alone.
        assert_eq!(alert_wake("completed", "", true), None);
        assert_eq!(alert_wake("running", "", true), None);
        let fp = "cloudwatch:example-alarm:eu-west-1";
        let t = alert_ticket_id(fp);
        assert!(t.starts_with("ALERT-") && t.len() == 14, "{t}");
        assert_eq!(t, alert_ticket_id(fp));
        assert_ne!(t, alert_ticket_id("cloudwatch:other-alarm:eu-west-1"));
        assert_eq!(crate::rendered::person_text(ALERT_CLEARED_WHY), None);
    }

    #[test]
    fn a_wake_whose_run_was_not_queued_goes_back_to_waiting() {
        let s = |v: &str| AttributeValue::S(v.into());
        let ending = AttributeValue::M(HashMap::from([("kind".to_string(), s("waiting"))]));
        let item = HashMap::from([
            ("team_id".to_string(), s("T1")),
            ("run_id".to_string(), s("01A")),
            ("status".to_string(), s("needs_input")),
            ("status_run_id".to_string(), s("needs_input#01A")),
            (crate::run_ending::FIELD_ENDING.to_string(), ending.clone()),
        ]);
        let w = put_back_write(&item, s("superseded#01A"), "2026-03-02T10:00:00Z");
        let val = |k: &str| {
            w.values
                .iter()
                .find(|(n, _)| *n == k)
                .map(|(_, v)| v.clone())
        };
        assert_eq!(val(":waiting"), Some(s(WAITING)));
        assert_eq!(val(":sri"), Some(s("needs_input#01A")), "the key it had");
        assert_eq!(val(":ending"), Some(ending), "the ending it had");
        assert_eq!(val(":woken_sri"), Some(s("superseded#01A")));
        assert!(w
            .update
            .starts_with("SET #s = :waiting, status_run_id = :sri"));
        // Only the wake's own write is undone: a Retry or another wake that
        // moved the run meanwhile wrote another key or time.
        assert!(w.condition.contains("status_run_id = :woken_sri"));
        assert!(w.condition.contains("updated_at = :woken_at"));

        let mut bare = item.clone();
        bare.remove(crate::run_ending::FIELD_ENDING);
        bare.remove("status_run_id");
        let w = put_back_write(&bare, s("superseded#01A"), "t");
        assert!(w.update.ends_with("REMOVE run_ending"), "{}", w.update);
        assert!(w
            .values
            .iter()
            .any(|(n, v)| *n == ":sri" && *v == s("needs_input#01A")));
    }

    #[test]
    fn access_and_the_limit_wake_only_their_own_waits() {
        assert!(wakes(Some(HumanOnly::MissingAccess), Wake::Access));
        assert!(wakes(Some(HumanOnly::Credential), Wake::Access));
        assert!(!wakes(Some(HumanOnly::ProductDecision), Wake::Access));
        assert!(wakes(Some(HumanOnly::UsageLimit), Wake::Limit));
        assert!(!wakes(Some(HumanOnly::MissingAccess), Wake::Limit));
        assert!(wakes_run("needs_input", "usage_limit", Wake::Limit));
        assert!(!wakes_run("completed", "usage_limit", Wake::Limit));
        assert!(wakes_run("needs_input", "", Wake::Comment));
    }

    #[test]
    fn access_to_a_repository_wakes_the_runs_that_wait_for_it() {
        let added = vec!["acme/bookstore-web".to_string()];
        assert!(access_reaches("acme/bookstore-web", "", &added));
        assert!(access_reaches(
            "",
            "This ticket is for acme/bookstore-web, which isn't connected",
            &added
        ));
        assert!(!access_reaches("acme/bookstore-api", "", &added));
        assert!(access_reaches("acme/bookstore-api", "", &[]));
    }

    #[test]
    fn an_answer_resumes_only_the_run_that_waited_for_it() {
        assert!(approval_resumes("needs_input", "approval", "ap1", "ap1"));
        assert!(!approval_resumes("needs_input", "approval", "ap1", "ap2"));
        assert!(!approval_resumes("completed", "approval", "ap1", "ap1"));
        assert!(!approval_resumes(
            "needs_input",
            "product_decision",
            "ap1",
            "ap1"
        ));
        assert!(!approval_resumes("needs_input", "approval", "", ""));
    }

    #[test]
    fn an_alert_firing_again_resumes_and_clearing_closes() {
        let w = "needs_input";
        assert_eq!(
            alert_wake(w, "unrepaired_error", false),
            Some(AlertWake::Resume)
        );
        assert_eq!(alert_wake(w, "usage_limit", false), None);
        assert_eq!(alert_wake(w, "usage_limit", true), Some(AlertWake::Close));
        assert_eq!(alert_wake("running", "", true), None);
        let a = for_alert(&by_comment(
            "Restore the branch `main` in acme/bookstore-ops",
        ));
        assert_eq!(
            a,
            "Restore the branch `main` in acme/bookstore-ops. Once that is done, press Retry on \
             the run page; the run also goes on by itself when the alert fires again, and closes \
             by itself when it clears"
        );
        assert_eq!(crate::rendered::person_text(&a), None, "{a}");
        let c = for_alert("Say in a comment on the ticket which reading is meant; the run continues by itself when the comment arrives");
        assert!(
            c.starts_with("Decide which reading is meant. Once that is done"),
            "{c}"
        );
        assert!(!c.contains("comment"), "{c}");
        let b = for_alert("Raise or clear the team's usage limit in Settings; the run continues by itself once the new limit is saved and allows it");
        assert!(
            b.starts_with("Raise or clear the team's usage limit in Settings. Once"),
            "{b}"
        );
    }

    #[test]
    fn the_action_says_the_run_goes_on_by_itself() {
        let a = by_comment("Restore the branch `main` in acme/bookstore-web.");
        assert_eq!(
            a,
            "Restore the branch `main` in acme/bookstore-web, then say so in a comment on the \
             ticket; the run continues by itself when the comment arrives"
        );
        assert_eq!(crate::rendered::person_text(&a), None, "{a}");
    }
}

#[cfg(test)]
mod aws_access_tests {
    use super::*;
    use crate::aws_access::{need_for, Access, Grant};

    fn waiting_item(grant: &Grant) -> HashMap<String, AttributeValue> {
        let q = crate::stop_judge::aws_access_ask(grant.clone());
        let asked = crate::run_questions::Asked {
            questions: vec![crate::run_questions::Question {
                id: "q1".into(),
                question: q.question.clone(),
                suggestions: q.options.clone(),
                aws_grant: q.aws_grant.clone(),
                ..Default::default()
            }],
            ..Default::default()
        };
        HashMap::from([
            ("status".to_string(), AttributeValue::S(WAITING.into())),
            (
                crate::run_questions::FIELD_QUESTIONS.to_string(),
                AttributeValue::S(serde_json::to_string(&asked).unwrap()),
            ),
        ])
    }

    #[test]
    fn a_run_waiting_for_aws_access_goes_on_once_its_account_grants_it() {
        let need = need_for(
            "123456789012",
            "apigateway:GET",
            "arn:aws:apigateway:us-east-1::/apis",
        )
        .unwrap();
        let grant = Grant::of(&[need]).unwrap();
        let item = waiting_item(&grant);
        let found = aws_grant_of(&item).expect("the question keeps what it asked for");
        assert_eq!(found, grant);
        let handback = HumanOnly::MissingAccess.code();
        let none = Access::default();
        let api = Access {
            scopes: vec!["apigateway".into()],
            ..Default::default()
        };
        let by = |a: &Access, status: &str, account: &str| {
            aws_access_wakes(status, handback, Some(&found), account, |n| {
                crate::aws_access::covers(a, n)
            })
        };
        // Not granted yet: it keeps waiting.
        assert!(!by(&none, WAITING, "123456789012"));
        // Granted in another account: not this run.
        assert!(!by(&api, WAITING, "210987654321"));
        // Granted here: it goes on.
        assert!(by(&api, WAITING, "123456789012"));
        // A run no longer waiting is never woken twice.
        assert!(!by(&api, "running", "123456789012"));
        assert!(wakes(Some(HumanOnly::MissingAccess), Wake::AwsAccess));
        assert!(!wakes(Some(HumanOnly::UsageLimit), Wake::AwsAccess));
    }
}
