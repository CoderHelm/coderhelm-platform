//! Central gate for "should this ticket event start a new run?".
//!
//! Both webhook sources route through here so the dedup semantics are
//! uniform (they used to differ per path, and the underlying queries were
//! broken — DynamoDB applies Limit before FilterExpression, so the old
//! team-partition scans only ever inspected the 5 oldest runs):
//!
//! - a run in flight (running / queued / awaiting_ci) always blocks — a new
//!   run would force-reset the branch out from under the active one
//! - a run waiting for the install's "AWS role reads" item
//!   (`awaiting_setup`) blocks too: it goes on by itself once the role reads
//! - a run its person took over blocks until they give it back or it ends
//!   ([`TicketGate::WithPerson`]): another run would work on their branch
//!   beside them. It holds back explicit starts too
//! - a completed latest run whose PR is still open (auto-merge armed
//!   included) has handled the ticket: no new run starts. An edit that
//!   changes the ticket's CONTENT goes to that PR's feedback path
//!   ([`TicketGate::OpenPr`]); any other edit is ignored. A Jira edit one
//!   second before the merge used to start a whole duplicate run
//! - after a merged latest run, a status change out of done (a reopen) or
//!   an edit that changes the ticket's CONTENT starts a run; any other event
//!   starts nothing. That run doesn't rebuild the merged work: the worker
//!   gives the merged PR the same coverage verdict as an open one
//!   (`common::merged_ticket`) and ends the run as covered by it, or builds
//!   only what the ticket now asks that it didn't do (new acceptance
//!   criteria). A fresh run used to rebuild it from scratch as a second PR
//!   (people closed five of those in one afternoon)
//! - after the PR closed without merging, a new run starts when the ticket is
//!   reopened or its content changed since CoderHelm last saw it (an edit
//!   already sent to the open PR doesn't count again)
//! - a ticket CoderHelm already handled (its latest run completed, asked a
//!   question, reported a change outside the code, or was cancelled — its PR
//!   closed without merging included) starts a new run only when the ticket
//!   CONTENT changed: a status or field change alone never starts one. The
//!   run on a cancelled ticket used to re-run on any edit and open the same
//!   PR again
//! - a run a person closed from the dashboard (`closed`) never restarts
//!   itself: a status or field change starts nothing and an edit never goes
//!   to its PR; reopening the ticket or changing its content starts a fresh
//!   run, and the closed run stays as history
//! - a ticket a person marked done on the ticket itself ("fixed in the
//!   billing system") stays done until its content changes
//! - a run that ended covered by a merged PR, or waiting because the
//!   worker couldn't tell whether the merged PR does the work, is a handled
//!   ticket like any other: only a content change starts another run
//! - a failed / retried latest run doesn't block, until
//!   [`MAX_FAILED_RUNS_IN_A_ROW`] runs in a row ended failed (a run a
//!   person retried is passed over: it neither counts nor ends the streak):
//!   then an event that leaves the ticket unchanged starts nothing (a field
//!   or status change used to start the same failing run every time; no
//!   status change skips the cap, a reopen included). A content change, a
//!   person's Retry or command, or a person's retry gesture still starts
//!   one: on GitHub adding the trigger label or assigning CoderHelm, on
//!   Jira re-adding the trigger label or re-assigning to CoderHelm. Retry,
//!   commands and those gestures are never blocked by the cap
//! - an alert firing again is the alert reopening, never an edit
//!   ([`alert_firing`]): while its run waits on a person, reports a change
//!   outside the code or has its PR open, it starts nothing. Each firing's
//!   own values (the datapoint, the time) used to read as a changed ticket,
//!   and every firing started a run beside the one already asking
//! - explicit human triggers (slash commands, comment retries) skip the
//!   content check but still respect in-flight blocking

use aws_sdk_dynamodb::types::AttributeValue;
use tracing::{info, warn};

use crate::AppState;

pub enum TicketGate {
    Enqueue,
    SkipInFlight,
    /// A person took the ticket's run over and has it now: nothing starts
    /// beside them. Why, in words for whoever asked; their run says that the
    /// ticket came in again.
    WithPerson(String),
    SkipUnchanged,
    /// The ticket's PR is open and its content changed: the change goes to
    /// that PR's feedback path, never a new run. The gate has already
    /// recorded the new content as seen.
    OpenPr(OpenPr),
}

/// The latest run's open PR, for sending a ticket edit to it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenPr {
    pub run_id: String,
    pub run_status: String,
    pub repo_owner: String,
    pub repo_name: String,
    pub pr_number: u64,
    /// The ticket text the run worked from.
    pub previous_title: String,
    pub previous_body: String,
}

/// What the latest run shows, as the gate reads it.
#[derive(Debug, Default, Clone, Copy)]
struct LatestRun<'a> {
    status: &'a str,
    pr_number: u64,
    pr_outcome: &'a str,
    /// The ticket's hash when the run started.
    context_hash: Option<&'a str>,
    /// The hash of the newest edit already sent to the run's open PR.
    seen_hash: Option<&'a str>,
    /// Runs in a row, newest first, that ended failed; runs a person
    /// retried are passed over (they neither count nor end the streak).
    failed_in_a_row: usize,
    /// The event is a person's retry gesture ([`github_retry_gesture`],
    /// [`jira_retry_gesture`]), which the cap never blocks.
    retry_gesture: bool,
}

impl LatestRun<'_> {
    /// Its PR is still open (an armed auto-merge hasn't landed yet).
    fn pr_open(&self) -> bool {
        self.pr_number > 0
            && matches!(self.status, "completed" | "success")
            && !matches!(self.pr_outcome, "closed" | "merged")
    }

    fn merged(&self) -> bool {
        self.status == "merged" || self.pr_outcome == "merged"
    }

    /// Its PR closed without merging. A cancelled run's PR was closed by a
    /// person (that is how most runs get cancelled); a closed run's PR may
    /// still be open, so only its recorded outcome counts.
    fn pr_closed(&self) -> bool {
        self.pr_number > 0
            && (self.pr_outcome == "closed" || self.status == common::run_status::CANCELLED)
    }

    /// A person closed the run on purpose.
    fn closed_by_person(&self) -> bool {
        self.status == common::run_status::CLOSED
    }

    /// The content changed since CoderHelm last saw it.
    fn changed(&self, new_hash: Option<&str>) -> bool {
        match (new_hash, self.seen_hash.or(self.context_hash)) {
            (Some(new), Some(seen)) => new != seen,
            // Unknown content or a legacy record: treated as unchanged.
            _ => false,
        }
    }
}

/// The gate's call on a non-explicit trigger, from the latest run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Decision {
    Enqueue,
    /// Handled; the edit starts nothing. Carries the reason, for the log.
    Skip(&'static str),
    /// Send the edit to the open PR.
    ToOpenPr,
}

/// Failed runs in a row on one ticket after which an event that leaves the
/// ticket unchanged starts no further run.
pub const MAX_FAILED_RUNS_IN_A_ROW: usize = 3;

fn decide(latest: &LatestRun, new_hash: Option<&str>, reopened: bool) -> Decision {
    if !handled(latest.status) {
        // failed / retried: allow a retry, up to the cap while unchanged
        if latest.failed_in_a_row >= MAX_FAILED_RUNS_IN_A_ROW
            && !latest.retry_gesture
            && !latest.changed(new_hash)
        {
            return Decision::Skip(
                "the ticket's last runs failed and it is unchanged; changing the ticket, \
                 or a person's explicit Retry or command starts another",
            );
        }
        return Decision::Enqueue;
    }
    if latest.pr_open() {
        return if latest.changed(new_hash) {
            Decision::ToOpenPr
        } else {
            Decision::Skip("its PR is open and the ticket is unchanged")
        };
    }
    if latest.merged() {
        // The worker checks the merged PR against the ticket before it
        // builds anything (`common::merged_ticket`).
        return if reopened || latest.changed(new_hash) {
            Decision::Enqueue
        } else {
            Decision::Skip("its PR merged and the ticket is unchanged and wasn't reopened")
        };
    }
    if (latest.pr_closed() || latest.closed_by_person()) && reopened {
        return Decision::Enqueue;
    }
    if latest.changed(new_hash) {
        Decision::Enqueue
    } else {
        Decision::Skip("handled and unchanged")
    }
}

/// What an alert's firing gives the gate: no content hash, and `reopened`.
///
/// An alert has no edits. Each firing carries its own values (the datapoint,
/// the time the alarm changed), and the gate hashed the alert's text while the
/// run keeps the hash of the ticket text the worker reads, so the two never
/// matched: every firing past the alert's repeat window read as an edited
/// ticket and started a new run beside the one already waiting on a person
/// for the same alarm. A firing is the alert opening again. While its run
/// waits on a person, reports a change outside the code, or has its pull
/// request open, it starts nothing; after its fix merged, or a person closed
/// the run, it starts one (the fix didn't hold); a failed run is tried again
/// up to [`MAX_FAILED_RUNS_IN_A_ROW`].
pub fn alert_firing() -> (Option<&'static str>, bool) {
    (None, true)
}

/// A person's retry gesture on a GitHub issue: adding the `coderhelm` label,
/// or assigning the issue to CoderHelm. These are the only issue events that
/// start runs, so the failed-run cap never applies to one.
pub fn github_retry_gesture(payload: &serde_json::Value) -> bool {
    let action = payload["action"].as_str().unwrap_or("");
    let labeled = action == "labeled"
        && payload["label"]["name"]
            .as_str()
            .is_some_and(|l| l.eq_ignore_ascii_case("coderhelm"));
    let assigned = action == "assigned"
        && payload["assignee"]["login"]
            .as_str()
            .is_some_and(|l| l.contains("coderhelm"));
    labeled || assigned
}

/// Whether `label` is the team's trigger label: the label itself (case
/// ignored), or the label with a repository pinned after it
/// (`coderhelm:acme/web`). One rule for the Jira trigger and for
/// [`jira_retry_gesture`]. A follow-up label (`coderhelm:followup:ABC-1`,
/// `coderhelm-followup`) is never a trigger.
pub fn is_trigger_label(label: &str, trigger_label: &str) -> bool {
    common::followup_tickets::is_trigger_label(label, trigger_label)
}

/// A person's retry gesture on a Jira ticket, read from the event's
/// changelog like [`jira_reopened`]: the team's trigger label added (in the
/// new labels, not the old), or the ticket assigned to CoderHelm (from
/// someone else). Other field and status changes stay under the failed-run
/// cap.
pub fn jira_retry_gesture(payload: &serde_json::Value, trigger_label: &str) -> bool {
    let has_label = |list: Option<&str>| {
        list.unwrap_or("")
            .split_whitespace()
            .any(|l| is_trigger_label(l, trigger_label))
    };
    let names_bot = |v: Option<&str>| v.unwrap_or("").to_ascii_lowercase().contains("coderhelm");
    payload
        .pointer("/changelog/items")
        .and_then(|v| v.as_array())
        .is_some_and(|items| {
            items.iter().any(|i| {
                let field = i.get("field").and_then(|f| f.as_str()).unwrap_or("");
                let from = i.get("fromString").and_then(|f| f.as_str());
                let to = i.get("toString").and_then(|f| f.as_str());
                (field.eq_ignore_ascii_case("labels") && has_label(to) && !has_label(from))
                    || (field.eq_ignore_ascii_case("assignee") && names_bot(to) && !names_bot(from))
            })
        })
}

/// A Jira update that moved the ticket back to an open status: its changelog
/// changed the status, and the status is now outside the "done" category.
pub fn jira_reopened(payload: &serde_json::Value) -> bool {
    let status_changed = payload
        .pointer("/changelog/items")
        .and_then(|v| v.as_array())
        .is_some_and(|items| {
            items.iter().any(|i| {
                i.get("field")
                    .and_then(|f| f.as_str())
                    .is_some_and(|f| f.eq_ignore_ascii_case("status"))
            })
        });
    let category = payload
        .pointer("/issue/fields/status/statusCategory/key")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    status_changed && !category.is_empty() && category != "done"
}

fn attr_s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

/// The ticket's runs, any order.
pub(super) async fn ticket_runs(
    state: &AppState,
    team_id: &str,
    ticket_id: &str,
) -> Result<Vec<Item>, String> {
    // A run without a ticket shares it with no other, and an index has no
    // empty key to ask for.
    if ticket_id.is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    let mut start = None;
    loop {
        let page = state
            .dynamo
            .query()
            .table_name(&state.config.runs_table_name)
            .index_name("ticket-index")
            .key_condition_expression("team_id = :tid AND ticket_id = :ticket")
            .expression_attribute_values(":tid", attr_s(team_id))
            .expression_attribute_values(":ticket", attr_s(ticket_id))
            .set_exclusive_start_key(start)
            .send()
            .await
            .map_err(|e| e.to_string())?;
        out.extend(page.items.unwrap_or_default());
        start = page.last_evaluated_key.filter(|k| !k.is_empty());
        if start.is_none() {
            return Ok(out);
        }
    }
}

pub(super) type Item = std::collections::HashMap<String, AttributeValue>;

/// Whether the newest of a GitHub issue's runs in `repo` (`owner/name`; an
/// issue number names an issue only within its repository) ended on a
/// merge: its pull request merged, or the merged-ticket check ended it
/// (`common::merged_ticket`: covered by a merged pull request, or waiting
/// because it couldn't tell). A person's explicit start on that issue (a
/// command, the dashboard) then asks for the work anyway and carries
/// `after_merge`.
pub fn latest_ended_on_merge(items: Vec<Item>, repo: &str) -> bool {
    latest_run(&own_runs(items, Some(repo))).is_some_and(ended_on_merge)
}

/// The run merged, or the merged-ticket check ended it.
pub fn ended_on_merge(i: &Item) -> bool {
    common::merged_ticket::item_ended_on_merge(i)
}

/// What already merged for the ticket, carried to a retry of the run
/// (`common::merged_ticket::note_of`): only when the run didn't end on a
/// merge, since that merge did the rest and the note is out of date.
pub fn retry_note(i: &Item) -> Option<String> {
    common::merged_ticket::carried_note(i)
}

pub(super) fn field<'a>(i: &'a Item, k: &str) -> &'a str {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .map(|v| v.as_str())
        .unwrap_or("")
}

/// The ticket's runs in `repo` (`owner/name`), for a GitHub issue (its
/// number names it only within its repository); all of them otherwise.
fn own_runs(items: Vec<Item>, repo: Option<&str>) -> Vec<Item> {
    items
        .into_iter()
        .filter(|i| repo.is_none_or(|r| field(i, "repo").eq_ignore_ascii_case(r)))
        .collect()
}

/// The earlier run that had the ticket when `i` was to start: `i` never
/// started, and the ticket is still that one's.
pub(super) fn gave_way_to(i: &Item) -> Option<&str> {
    let to = field(i, "retried_as");
    let earlier = !to.is_empty() && to < field(i, "run_id");
    (earlier && field(i, "status") == common::run_status::RETRIED).then_some(to)
}

/// The newest run that started (ULIDs sort lexicographically by creation
/// time).
fn latest_run(items: &[Item]) -> Option<&Item> {
    items
        .iter()
        .filter(|i| gave_way_to(i).is_none())
        .max_by(|a, b| field(a, "run_id").cmp(field(b, "run_id")))
}

/// [`latest_ended_on_merge`] for the GitHub issue `ticket_id` in `repo`,
/// read now. False when the runs can't be read: the worker then checks the
/// merged pull request against the issue as for any run.
pub async fn github_issue_ended_on_merge(
    state: &AppState,
    team_id: &str,
    ticket_id: &str,
    repo: &str,
) -> bool {
    match ticket_runs(state, team_id, ticket_id).await {
        Ok(items) => latest_ended_on_merge(items, repo),
        Err(e) => {
            warn!(team_id, ticket_id, error = %e, "Could not read the issue's runs");
            false
        }
    }
}

/// The run among `items` a person has now, and who.
fn with_person(items: &[Item]) -> Option<(&Item, String)> {
    let person = common::local_runs::store::person_of;
    items.iter().find_map(|i| person(i).map(|who| (i, who)))
}

/// Why nothing starts on a ticket whose run `who` has.
fn theirs(who: &str) -> String {
    format!("{who} is working on this ticket. Its run goes on when they give it back.")
}

/// Whether the run's notes say `line` already.
fn noted(run: &Item, line: &str) -> bool {
    let notes = run.get("progress_notes").and_then(|v| v.as_l().ok());
    notes.into_iter().flatten().any(|n| {
        let said = n.as_m().ok().and_then(|m| m.get("message"));
        said.and_then(|v| v.as_s().ok()).is_some_and(|s| s == line)
    })
}

/// The runs of `item`'s ticket: a GitHub issue's in its own repository.
pub(super) async fn runs_of(
    state: &AppState,
    team_id: &str,
    item: &Item,
) -> Result<Vec<Item>, String> {
    let runs = ticket_runs(state, team_id, field(item, "ticket_id")).await?;
    let issue = field(item, "ticket_source") == "github";
    Ok(own_runs(runs, issue.then(|| field(item, "repo"))))
}

/// Whether the newest run of `item`'s ticket went on in one that isn't
/// recorded yet. `item` is as its record says now, `runs` may lag behind.
pub(super) fn next_is_due(runs: &[Item], item: &Item) -> bool {
    let newest = latest_run(runs).filter(|r| field(r, "run_id") > field(item, "run_id"));
    field(newest.unwrap_or(item), "status") == common::run_status::RETRIED
}

/// The run of `item`'s ticket a person has, and why nothing starts beside it.
pub(crate) async fn person_on_ticket_of(
    state: &AppState,
    team_id: &str,
    item: &Item,
) -> Result<Option<(String, String)>, String> {
    let runs = runs_of(state, team_id, item).await?;
    Ok(with_person(&runs).map(|(run, who)| (field(run, "run_id").to_string(), theirs(&who))))
}

/// The run of `item`'s ticket to go to instead of starting `item` again, and
/// why: a person has it, it works or waits, or it is a later one that waits
/// for an answer.
pub(crate) async fn other_run_of(
    state: &AppState,
    team_id: &str,
    item: &Item,
) -> Result<Option<(String, String)>, String> {
    Ok(beside(&runs_of(state, team_id, item).await?, item))
}

/// [`other_run_of`] among runs that were `read` already, of any ticket.
pub(crate) fn other_run_among(read: &[Item], item: &Item) -> Option<(String, String)> {
    let ticket = field(item, "ticket_id");
    if ticket.is_empty() {
        return None;
    }
    let same = |r: &&Item| field(r, "ticket_id") == ticket;
    let issue = field(item, "ticket_source") == "github";
    let runs = read.iter().filter(same).cloned().collect();
    beside(&own_runs(runs, issue.then(|| field(item, "repo"))), item)
}

/// The run among a ticket's `runs` to go to instead of `item`, and why.
fn beside(runs: &[Item], item: &Item) -> Option<(String, String)> {
    let id = |r: &Item| field(r, "run_id").to_string();
    if let Some((run, who)) = with_person(runs) {
        return Some((id(run), theirs(&who)));
    }
    at_work(runs, field(item, "run_id"), chrono::Utc::now()).map(|(r, why)| (id(r), why))
}

/// The run among `runs`, other than `mine`, that works or waits, and why
/// `mine` isn't started again beside it.
fn at_work<'a>(
    runs: &'a [Item],
    mine: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Option<(&'a Item, String)> {
    use common::local_runs::store::{idle_hours, waits_for};
    let others = || {
        runs.iter()
            .filter(|r| field(r, "run_id") != mine && gave_way_to(r).is_none())
    };
    if let Some(r) = others().find(|r| in_flight(field(r, "status"), idle_hours(r, now))) {
        let does = match waits_for(r, now.timestamp()) {
            Some(w) => format!("This ticket has another run. {}", w.said()),
            None => "Another run works on this ticket now.".to_string(),
        };
        return Some((r, format!("{does} Go on with that one.")));
    }
    let asks = latest_run(runs).filter(|r| {
        field(r, "run_id") > mine && field(r, "status") == common::run_status::NEEDS_INPUT
    })?;
    let paused = common::run_wait::WaitingOn::of_item(asks).is_some_and(|w| w.pause.is_some());
    let why = match paused {
        true => "This ticket has a newer run that waits and goes on by itself.",
        false => "This ticket has a newer run that waits for a person. Answer it, or close it to retry this one.",
    };
    Some((asks, why.to_string()))
}

/// A run of `item`'s ticket later than `item` that its branch may matter to
/// ([`branch_counts`]): `item` isn't started over then.
pub(crate) async fn later_run_counts(
    state: &AppState,
    team_id: &str,
    item: &Item,
) -> Result<Option<String>, String> {
    let runs = runs_of(state, team_id, item).await?;
    let mine = field(item, "run_id");
    let mut later = runs.iter().filter(|r| field(r, "run_id") > mine);
    Ok(later
        .find(|r| branch_counts(r))
        .map(|r| field(r, "run_id").to_string()))
}

/// Whether the branch of the run `i` still matters: always, until the run
/// failed, was cancelled, closed or archived, or went on in another run, and
/// after that while a person's commits may be on it.
fn branch_counts(i: &Item) -> bool {
    use common::run_status::{ARCHIVED, CANCELLED, CLOSED, FAILED, RETRIED};
    let over = [FAILED, CANCELLED, CLOSED, RETRIED, ARCHIVED].contains(&field(i, "status"));
    let persons = !field(i, "local_taken_over_by").is_empty()
        || !field(i, common::local_runs::given::BRANCH).is_empty()
        // The worker writes "-" when it looked and found none.
        || !["", "-"].contains(&field(i, "kept_branch"));
    !over || persons
}

/// Why an older run isn't reopened or started over.
pub(crate) fn has_newer(later: &str) -> String {
    format!("The ticket has a newer run ({later}). Go on with that one.")
}

/// The newest run of `item`'s ticket when that is a later one than `item`.
pub(crate) async fn later_run(
    state: &AppState,
    team_id: &str,
    item: &Item,
) -> Result<Option<String>, String> {
    let runs = runs_of(state, team_id, item).await?;
    let newest = latest_run(&runs).map(|r| field(r, "run_id").to_string());
    Ok(newest.filter(|id| id.as_str() > field(item, "run_id")))
}

/// Whether a run with this status, last changed `h` hours ago, is still
/// working on its ticket.
pub fn in_flight(status: &str, h: i64) -> bool {
    match status {
        "running" | "queued" => h < 2,
        "awaiting_ci" => h < 26,
        // Waiting for the role's reads goes on by itself (`role_wait`);
        // a second run would wait for the same item.
        "awaiting_setup" => h < 24 * 14,
        // Waiting for another change to merge goes on by itself
        // (`change_wait`).
        "awaiting_change" => h < 24 * 30,
        _ => false,
    }
}

/// Decide whether a ticket trigger should enqueue a new run.
///
/// `new_context_hash`: `common::ticket_context_hash` of the incoming ticket
/// content; pass `None` when the caller cannot compute it (treated as
/// unchanged for completed tickets). `explicit` marks direct human commands,
/// which bypass the content check. `reopened`: the event moved the ticket
/// back to an open status ([`jira_reopened`]). `repo` (`owner/name`): a
/// GitHub issue's repository, so only its own runs count; `None` for any
/// other ticket. `retry_gesture`: a person's deliberate retry
/// ([`github_retry_gesture`], [`jira_retry_gesture`]: the trigger label
/// added, or the ticket assigned to CoderHelm), which the failed-run cap
/// never blocks.
///
/// Fails open on query errors — the worker's own active-run guard is the
/// backstop, and dropping webhooks during a DynamoDB blip is worse than a
/// rare duplicate.
#[allow(clippy::too_many_arguments)]
pub async fn gate_ticket_trigger(
    state: &AppState,
    team_id: &str,
    ticket_id: &str,
    new_context_hash: Option<&str>,
    explicit: bool,
    reopened: bool,
    repo: Option<&str>,
    retry_gesture: bool,
) -> TicketGate {
    let items = match ticket_runs(state, team_id, ticket_id).await {
        Ok(items) => own_runs(items, repo),
        Err(e) => {
            warn!(team_id, ticket_id, error = %e, "Trigger gate query failed — allowing run");
            return TicketGate::Enqueue;
        }
    };

    let status_of = |item: &std::collections::HashMap<String, AttributeValue>| {
        item.get("status")
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };

    // In-flight only counts while plausibly ALIVE: a run stuck in "running"
    // (worker crashed pre-terminal) or an abandoned awaiting_ci would
    // otherwise block the ticket forever. Bounds: running/queued can't
    // outlive a 15-min Lambda by much (2h is generous across retries);
    // awaiting_ci is finalized by the 24h wall cap (26h adds slack). One that
    // waits for a machine is alive until that wait is over.
    let now = chrono::Utc::now();
    let age_hours = |i: &Item| common::local_runs::store::idle_hours(i, now);
    if items.iter().any(|i| in_flight(&status_of(i), age_hours(i))) {
        info!(team_id, ticket_id, "Trigger gate: run in flight — skipping");
        return TicketGate::SkipInFlight;
    }

    if let Some((run, who)) = with_person(&items) {
        let line = common::one_run::taken_note(&who);
        if !noted(run, &line) {
            super::ticket_comments::note(state, team_id, field(run, "run_id"), &line).await;
        }
        info!(
            team_id,
            ticket_id, "Trigger gate: a person has the ticket's run, skipping"
        );
        return TicketGate::WithPerson(theirs(&who));
    }

    if explicit {
        return TicketGate::Enqueue;
    }

    let Some(latest) = latest_run(&items) else {
        return TicketGate::Enqueue;
    };

    // A person marked the ticket done on the ticket itself.
    if let Some(item) = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s(&common::ticket_state::sk(ticket_id)))
        .send()
        .await
        .ok()
        .and_then(|o| o.item)
    {
        let field = |k: &str| item.get(k).and_then(|v| v.as_s().ok()).map(|s| s.as_str());
        if common::ticket_state::done_blocks_run(
            field(common::ticket_state::FIELD_STATE),
            field(common::ticket_state::FIELD_DONE_HASH),
            new_context_hash,
        ) {
            info!(
                team_id,
                ticket_id, "Trigger gate: ticket marked done and unchanged — skipping"
            );
            return TicketGate::SkipUnchanged;
        }
    }

    // "success" is a legacy terminal status from an old resume path.
    let s = |k: &str| {
        latest
            .get(k)
            .and_then(|v| v.as_s().ok())
            .map(|v| v.as_str())
    };
    let latest_status = status_of(latest);
    let run = LatestRun {
        status: &latest_status,
        pr_number: latest
            .get("pr_number")
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse().ok())
            .unwrap_or(0),
        pr_outcome: s("pr_outcome").unwrap_or(""),
        context_hash: s("context_hash"),
        seen_hash: s(SEEN_HASH_FIELD),
        failed_in_a_row: failed_in_a_row(
            items
                .iter()
                .map(|i| {
                    let id = i.get("run_id").and_then(|v| v.as_s().ok()).cloned();
                    (id.unwrap_or_default(), status_of(i))
                })
                .collect(),
        ),
        retry_gesture,
    };
    match decide(&run, new_context_hash, reopened) {
        Decision::Enqueue => {
            info!(
                team_id,
                ticket_id,
                status = %latest_status,
                reopened,
                "Trigger gate: content changed or ticket reopened — allowing a run"
            );
            TicketGate::Enqueue
        }
        // Humans can still force a run via comment, slash command, or the
        // dashboard retry.
        Decision::Skip(why) => {
            info!(team_id, ticket_id, status = %latest_status, why, "Trigger gate: skipping");
            TicketGate::SkipUnchanged
        }
        Decision::ToOpenPr => {
            let run_id = s("run_id").unwrap_or("").to_string();
            let (owner, name) = s("repo")
                .and_then(|r| r.split_once('/'))
                .unwrap_or(("", ""));
            if run_id.is_empty() || owner.is_empty() || name.is_empty() {
                info!(
                    team_id,
                    ticket_id, "Trigger gate: PR open but its run lacks a repo — ignoring the edit"
                );
                return TicketGate::SkipUnchanged;
            }
            // The edit is CoderHelm's now (the PR answers it): after the PR
            // closes, only a later change starts a run.
            if let Some(new) = new_context_hash {
                if let Err(e) = state
                    .dynamo
                    .update_item()
                    .table_name(&state.config.runs_table_name)
                    .key("team_id", attr_s(team_id))
                    .key("run_id", attr_s(&run_id))
                    .update_expression("SET #seen = :h")
                    .expression_attribute_names("#seen", SEEN_HASH_FIELD)
                    .expression_attribute_values(":h", attr_s(new))
                    .send()
                    .await
                {
                    warn!(team_id, ticket_id, error = %e, "Could not record the edit as seen");
                }
            }
            info!(
                team_id,
                ticket_id,
                run_id,
                pr = run.pr_number,
                "Trigger gate: PR open and the ticket changed — sending the edit to that PR"
            );
            TicketGate::OpenPr(OpenPr {
                run_id,
                run_status: latest_status.clone(),
                repo_owner: owner.to_string(),
                repo_name: name.to_string(),
                pr_number: run.pr_number,
                previous_title: s("title").unwrap_or("").to_string(),
                previous_body: s("body").unwrap_or("").to_string(),
            })
        }
    }
}

/// How many of the ticket's runs in a row, newest first, ended failed,
/// from `(run_id, status)` in any order. A run a person retried (`retried`,
/// whatever it ended as) is passed over: it neither counts nor ends the
/// streak. Run ids are ULIDs, which sort by creation time.
fn failed_in_a_row(mut runs: Vec<(String, String)>) -> usize {
    runs.sort_by(|a, b| b.0.cmp(&a.0));
    runs.iter()
        .filter(|(_, status)| status != common::run_status::RETRIED)
        .take_while(|(_, status)| status == common::run_status::FAILED)
        .count()
}

/// The run record's field holding the hash of the newest ticket edit sent
/// to its open PR.
const SEEN_HASH_FIELD: &str = "seen_context_hash";

/// The latest run left the ticket handled: only a change to the ticket's
/// content starts another run. "covered_by_pr": a pull request (open, or
/// already merged) already does the work; a ticket edit asking for a
/// separate change starts one. "no_change": the code already does what the
/// ticket asks; a ticket edit asking for something more starts one.
/// "needs_outside_change": the fix is a change in
/// another system. "needs_input": CoderHelm asked; people answer by comment
/// or by editing the ticket. "cancelled": a person stopped it, or closed its
/// PR without merging. "closed": a person closed the run on purpose; it never
/// resumes, and only a reopened ticket or new content starts a fresh run.
/// Only a failed (or retried) run re-runs on any event.
fn handled(status: &str) -> bool {
    matches!(
        status,
        "completed"
            | "success"
            | "merged"
            | "needs_outside_change"
            | "covered_by_pr"
            | "no_change"
            | "needs_input"
            | "cancelled"
            | "closed"
    )
}

/// What a ticket edit says to the run's open PR: the text the run worked
/// from and the text now, for the worker's reader to judge.
pub fn edit_note(pr: &OpenPr, title: &str, body: &str) -> String {
    let cut = |s: &str| common::truncate_str(s.trim(), 6000).to_string();
    let mut out = format!(
        "The ticket was edited while CoderHelm's pull request #{} is open.\n\nTitle now: {}\n",
        pr.pr_number,
        title.trim()
    );
    if !pr.previous_title.trim().is_empty() && pr.previous_title.trim() != title.trim() {
        out.push_str(&format!("Title before: {}\n", pr.previous_title.trim()));
    }
    out.push_str(&format!("\nDescription now:\n{}\n", cut(body)));
    if !pr.previous_body.trim().is_empty() && pr.previous_body.trim() != body.trim() {
        out.push_str(&format!(
            "\nDescription before:\n{}\n",
            cut(&pr.previous_body)
        ));
    }
    out
}

/// Compute the S3 keys the Jira attachment upload will produce, WITHOUT
/// uploading. Must mirror `upload_image_attachments` exactly — the worker
/// hashes the uploaded keys and stores that on the run record, so the gate's
/// hash has to match.
pub fn expected_attachment_keys(
    team_id: &str,
    ticket_key: &str,
    payload: &serde_json::Value,
) -> Vec<String> {
    let safe_team = team_id.replace('#', "_");
    payload
        .get("image_attachments")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter(|att| att["data_base64"].as_str().is_some())
                .map(|att| {
                    let filename = att["filename"].as_str().unwrap_or("image.png");
                    format!("attachments/{safe_team}/{ticket_key}/{filename}")
                })
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::{
        alert_firing, decide, edit_note, failed_in_a_row, field, github_retry_gesture, handled,
        is_trigger_label, jira_reopened, jira_retry_gesture, latest_ended_on_merge, latest_run,
        own_runs, retry_note, Decision, Item, LatestRun, OpenPr, MAX_FAILED_RUNS_IN_A_ROW,
    };
    use aws_sdk_dynamodb::types::AttributeValue;

    fn item(run_id: &str, repo: &str, stop_kind: &str) -> Item {
        let mut i = Item::new();
        i.insert("run_id".into(), AttributeValue::S(run_id.into()));
        i.insert("repo".into(), AttributeValue::S(repo.into()));
        if !stop_kind.is_empty() {
            i.insert("stop_kind".into(), AttributeValue::S(stop_kind.into()));
        }
        i
    }

    fn with(mut i: Item, k: &str, v: &str) -> Item {
        i.insert(k.into(), AttributeValue::S(v.into()));
        i
    }

    /// R2 built only what #12 left (A, B) and its own PR merged: a Retry on
    /// R2 must not tell the new run to build A and B again. A retry of a run
    /// that didn't end on a merge keeps building only the rest.
    #[test]
    fn a_retry_carries_what_merged_only_when_the_run_did_not_merge() {
        let note = "## Already merged for this ticket\n\nStill to do:\n- A\n- B";
        let partial = with(
            item("01R2", "acme/app", ""),
            common::merged_ticket::FIELD_MERGED_NOTE,
            note,
        );
        assert_eq!(retry_note(&partial).as_deref(), Some(note));
        assert_eq!(retry_note(&with(partial.clone(), "status", "merged")), None);
        assert_eq!(
            retry_note(&with(partial.clone(), "pr_outcome", "merged")),
            None
        );
        assert_eq!(retry_note(&item("01R1", "acme/app", "")), None);
    }

    /// WEB-42's PR merged into `develop` while the ticket stayed open; the
    /// team then moved it In Review -> QA (or added acceptance criteria).
    /// The event reaches the worker, which checks the merged PR against the
    /// ticket instead of rebuilding it. Once that run ended covered by the
    /// merged PR, the next status move starts nothing; only new content does.
    #[test]
    fn after_a_merge_a_status_move_or_an_edit_reaches_the_merged_check() {
        let to_qa = serde_json::json!({
            "changelog": {"items": [
                {"field": "status", "fromString": "In Review", "toString": "QA"}
            ]},
            "issue": {"fields": {"status": {"statusCategory": {"key": "indeterminate"}}}}
        });
        let moved = jira_reopened(&to_qa);
        let merged = run("merged", 12, "merged", "h1");
        assert_eq!(decide(&merged, Some("h1"), moved), Decision::Enqueue);
        assert_eq!(decide(&merged, Some("h2"), false), Decision::Enqueue);
        assert!(matches!(
            decide(&merged, Some("h1"), false),
            Decision::Skip(_)
        ));
        let covered = run("covered_by_pr", 0, "", "h1");
        assert!(matches!(
            decide(&covered, Some("h1"), moved),
            Decision::Skip(_)
        ));
        assert_eq!(decide(&covered, Some("h2"), false), Decision::Enqueue);
    }

    /// A person's command or dashboard start on a GitHub issue asks for the
    /// work after a merge only when that issue's own newest run (in its own
    /// repository: acme/api#42 is also `GH-42`) ended on a merge: it merged,
    /// or the merged-ticket check ended it.
    #[test]
    fn only_the_issues_own_newest_run_ending_on_a_merge_counts() {
        let stop = common::merged_ticket::STOP_KIND;
        let runs = vec![
            item("01A", "acme/web", stop),
            item("01B", "acme/web", ""),
            item("01C", "acme/api", stop),
            with(item("01D", "acme/app", ""), "status", "merged"),
            with(item("01E", "acme/ops", ""), "pr_outcome", "merged"),
        ];
        assert!(latest_ended_on_merge(runs.clone(), "acme/api"));
        assert!(latest_ended_on_merge(runs.clone(), "ACME/API"));
        assert!(latest_ended_on_merge(runs.clone(), "acme/app"));
        assert!(latest_ended_on_merge(runs.clone(), "acme/ops"));
        // acme/web's newest run (01B) didn't end on a merge.
        assert!(!latest_ended_on_merge(runs.clone(), "acme/web"));
        assert!(!latest_ended_on_merge(runs, "acme/other"));
        assert!(!latest_ended_on_merge(vec![], "acme/api"));
    }

    /// acme/web#42's run stopped because its PR had merged; acme/api#42 is
    /// also `GH-42`. Labelling acme/api#42 sees none of acme/web's runs, so
    /// it starts (the gate enqueues a ticket with no run), while acme/web's
    /// own next event still meets its stopped run and starts nothing.
    #[test]
    fn a_github_issue_is_gated_only_by_its_own_repositorys_runs() {
        let runs = vec![
            item("01A", "acme/web", ""),
            item("01B", "acme/web", common::merged_ticket::STOP_KIND),
        ];
        assert!(latest_run(&own_runs(runs.clone(), Some("acme/api"))).is_none());
        let web = own_runs(runs.clone(), Some("acme/web"));
        assert_eq!(latest_run(&web).map(|i| field(i, "run_id")), Some("01B"));
        // A Jira key is one ticket across the team's repositories.
        assert_eq!(own_runs(runs, None).len(), 2);
    }

    fn run<'a>(status: &'a str, pr: u64, outcome: &'a str, hash: &'a str) -> LatestRun<'a> {
        LatestRun {
            status,
            pr_number: pr,
            pr_outcome: outcome,
            context_hash: Some(hash),
            seen_hash: None,
            failed_in_a_row: 0,
            retry_gesture: false,
        }
    }

    /// The same failing run used to start on every field or status change.
    #[test]
    fn failed_runs_in_a_row_stop_restarting_on_an_unchanged_ticket() {
        let below = LatestRun {
            failed_in_a_row: MAX_FAILED_RUNS_IN_A_ROW - 1,
            ..run("failed", 0, "", "h1")
        };
        assert_eq!(decide(&below, Some("h1"), false), Decision::Enqueue);
        let capped = LatestRun {
            failed_in_a_row: MAX_FAILED_RUNS_IN_A_ROW,
            ..run("failed", 0, "", "h1")
        };
        assert!(matches!(
            decide(&capped, Some("h1"), false),
            Decision::Skip(_)
        ));
        assert!(matches!(decide(&capped, None, false), Decision::Skip(_)));
        // New content starts one.
        assert_eq!(decide(&capped, Some("h2"), false), Decision::Enqueue);
        assert_eq!(decide(&capped, Some("h2"), true), Decision::Enqueue);
        // No status move skips the cap: To Do -> In Progress, or Done -> To Do.
        let status_move = |cat: &str| {
            jira_reopened(&serde_json::json!({
                "changelog": {"items": [{"field": "status"}]},
                "issue": {"fields": {"status": {"statusCategory": {"key": cat}}}}
            }))
        };
        for cat in ["indeterminate", "new"] {
            assert!(matches!(
                decide(&capped, Some("h1"), status_move(cat)),
                Decision::Skip(_)
            ));
        }
        // A person adding the trigger label retries anyway.
        let labeled = LatestRun {
            retry_gesture: true,
            ..capped
        };
        assert_eq!(decide(&labeled, Some("h1"), false), Decision::Enqueue);
        assert_eq!(decide(&labeled, None, false), Decision::Enqueue);
    }

    #[test]
    fn failures_in_a_row_count_from_the_newest_run() {
        let r = |id: &str, s: &str| (id.to_string(), s.to_string());
        // Out of order on purpose: ids sort by creation time.
        assert_eq!(
            failed_in_a_row(vec![
                r("01C", "failed"),
                r("01A", "failed"),
                r("01D", "failed"),
                r("01B", "completed"),
            ]),
            2
        );
        // Two runs that asked a question and a person retried, then one
        // failure: one failed run, not three.
        assert_eq!(
            failed_in_a_row(vec![
                r("01A", "retried"),
                r("01B", "retried"),
                r("01C", "failed"),
            ]),
            1
        );
        // A retried run between failures doesn't end the streak.
        assert_eq!(
            failed_in_a_row(vec![
                r("01A", "failed"),
                r("01B", "retried"),
                r("01C", "failed"),
                r("01D", "failed"),
            ]),
            3
        );
        assert_eq!(failed_in_a_row(vec![r("01A", "completed")]), 0);
        assert_eq!(failed_in_a_row(vec![]), 0);
    }

    /// The prod duplicate: a Jira edit one second before the merge, while
    /// auto-merge was armed, started a whole new run.
    #[test]
    fn an_edit_while_the_pr_is_open_goes_to_that_pr_never_a_new_run() {
        let open = run("completed", 12, "", "h1");
        assert_eq!(decide(&open, Some("h2"), false), Decision::ToOpenPr);
        assert!(matches!(
            decide(&open, Some("h1"), false),
            Decision::Skip(_)
        ));
        assert!(matches!(decide(&open, Some("h1"), true), Decision::Skip(_)));
        assert!(matches!(decide(&open, None, false), Decision::Skip(_)));
        // The same edit, already sent to the PR, isn't sent again.
        let seen = LatestRun {
            seen_hash: Some("h2"),
            ..open
        };
        assert!(matches!(
            decide(&seen, Some("h2"), false),
            Decision::Skip(_)
        ));
    }

    /// After a merge, new content or a reopen starts a run (the worker
    /// checks the merged PR against the ticket); a field change alone
    /// doesn't.
    #[test]
    fn after_a_merge_new_content_or_a_reopen_starts_work() {
        let merged = run("merged", 12, "merged", "h1");
        assert_eq!(decide(&merged, Some("h2"), false), Decision::Enqueue);
        assert_eq!(decide(&merged, Some("h1"), true), Decision::Enqueue);
        assert!(matches!(
            decide(&merged, Some("h1"), false),
            Decision::Skip(_)
        ));
    }

    #[test]
    fn after_a_close_a_later_change_or_reopen_starts_work() {
        let closed = run("completed", 12, "closed", "h1");
        assert_eq!(decide(&closed, Some("h2"), false), Decision::Enqueue);
        assert_eq!(decide(&closed, Some("h1"), true), Decision::Enqueue);
        assert!(matches!(
            decide(&closed, Some("h1"), false),
            Decision::Skip(_)
        ));
        // An edit sent to the PR before it closed is not a later change.
        let seen = LatestRun {
            seen_hash: Some("h2"),
            ..closed
        };
        assert!(matches!(
            decide(&seen, Some("h2"), false),
            Decision::Skip(_)
        ));
        assert_eq!(decide(&seen, Some("h3"), false), Decision::Enqueue);
    }

    #[test]
    fn a_closed_run_never_restarts_itself() {
        // A person closed the run; its PR is still open (they kept it).
        let closed = run("closed", 12, "", "h1");
        assert!(handled("closed"));
        // A status or field change alone starts nothing, and an edit never
        // goes to the closed run's PR.
        assert!(matches!(
            decide(&closed, Some("h1"), false),
            Decision::Skip(_)
        ));
        assert!(matches!(decide(&closed, None, false), Decision::Skip(_)));
        // A reopened ticket, or new content, starts a fresh run.
        assert_eq!(decide(&closed, Some("h1"), true), Decision::Enqueue);
        assert_eq!(decide(&closed, Some("h2"), false), Decision::Enqueue);
        // Without a PR too.
        let no_pr = run("closed", 0, "", "h1");
        assert!(matches!(
            decide(&no_pr, Some("h1"), false),
            Decision::Skip(_)
        ));
        assert_eq!(decide(&no_pr, Some("h1"), true), Decision::Enqueue);
    }

    #[test]
    fn handled_without_a_pr_needs_a_content_change_and_failures_retry() {
        let asked = run("needs_input", 0, "", "h1");
        assert_eq!(decide(&asked, Some("h2"), false), Decision::Enqueue);
        assert!(matches!(
            decide(&asked, Some("h1"), false),
            Decision::Skip(_)
        ));
        assert_eq!(
            decide(&run("failed", 0, "", "h1"), Some("h1"), false),
            Decision::Enqueue
        );
    }

    /// Every GitHub issue event that starts a run is a person's retry
    /// gesture, so the failed-run cap never blocks one.
    #[test]
    fn github_label_adds_and_bot_assigns_are_retry_gestures() {
        let ev = |action: &str, label: &str, assignee: &str| {
            serde_json::json!({
                "action": action,
                "label": {"name": label},
                "assignee": {"login": assignee}
            })
        };
        assert!(github_retry_gesture(&ev("labeled", "CoderHelm", "")));
        assert!(github_retry_gesture(&ev("assigned", "", "coderhelm[bot]")));
        assert!(!github_retry_gesture(&ev("labeled", "bug", "")));
        assert!(!github_retry_gesture(&ev("assigned", "", "pat")));
        assert!(!github_retry_gesture(&ev("edited", "coderhelm", "")));
    }

    /// On Jira, re-adding the trigger label or re-assigning to CoderHelm is
    /// a retry; a field or status change isn't.
    #[test]
    fn jira_relabels_and_reassigns_are_retry_gestures() {
        let ev = |field: &str, from: &str, to: &str| {
            serde_json::json!({"changelog": {"items": [
                {"field": field, "fromString": from, "toString": to}
            ]}})
        };
        assert!(jira_retry_gesture(
            &ev("labels", "backend", "backend coderhelm"),
            "coderhelm"
        ));
        assert!(jira_retry_gesture(&ev("labels", "", "AI"), "ai"));
        assert!(jira_retry_gesture(
            &ev("assignee", "Pat Doe", "CoderHelm"),
            "coderhelm"
        ));
        // The repo-pinned form of the trigger label counts too.
        assert!(jira_retry_gesture(
            &ev("labels", "backend", "backend coderhelm:acme/web"),
            "coderhelm"
        ));
        assert!(!jira_retry_gesture(
            &ev("labels", "coderhelm:acme/web", "coderhelm:acme/web backend"),
            "coderhelm"
        ));
        assert!(is_trigger_label("CoderHelm", "coderhelm"));
        assert!(is_trigger_label("coderhelm:acme/web", "coderhelm"));
        assert!(!is_trigger_label("coderhelmish", "coderhelm"));
        // Still labelled, or still assigned: no new gesture.
        assert!(!jira_retry_gesture(
            &ev("labels", "coderhelm", "coderhelm backend"),
            "coderhelm"
        ));
        assert!(!jira_retry_gesture(
            &ev("assignee", "CoderHelm", "CoderHelm"),
            "coderhelm"
        ));
        // Label removed, another field, a status move: capped.
        assert!(!jira_retry_gesture(
            &ev("labels", "coderhelm", ""),
            "coderhelm"
        ));
        assert!(!jira_retry_gesture(
            &ev("priority", "Low", "High"),
            "coderhelm"
        ));
        assert!(!jira_retry_gesture(
            &ev("status", "To Do", "In Progress"),
            "coderhelm"
        ));
        assert!(!jira_retry_gesture(&serde_json::json!({}), "coderhelm"));
    }

    #[test]
    fn a_reopen_is_a_status_change_out_of_done() {
        let ev = |cat: &str, field: &str| {
            serde_json::json!({
                "changelog": {"items": [{"field": field}]},
                "issue": {"fields": {"status": {"statusCategory": {"key": cat}}}}
            })
        };
        assert!(jira_reopened(&ev("indeterminate", "status")));
        assert!(jira_reopened(&ev("new", "Status")));
        assert!(!jira_reopened(&ev("done", "status")));
        assert!(!jira_reopened(&ev("new", "description")));
        assert!(!jira_reopened(&serde_json::json!({})));
    }

    #[test]
    fn the_edit_note_shows_before_and_after() {
        let pr = OpenPr {
            run_id: "01A".into(),
            run_status: "completed".into(),
            repo_owner: "acme".into(),
            repo_name: "api".into(),
            pr_number: 12,
            previous_title: "Fix totals".into(),
            previous_body: "Totals are wrong.".into(),
        };
        let n = edit_note(&pr, "Fix totals", "Totals are wrong on the invoice page.");
        assert!(n.contains("#12"), "{n}");
        assert!(n.contains("Description now:\nTotals are wrong on the invoice page."));
        assert!(n.contains("Description before:\nTotals are wrong."));
        assert!(!n.contains("Title before"), "{n}");
    }

    /// One alarm on a made-up bookstore's stock sync fired several times in
    /// a day. Each firing past the alert's repeat window started a new run
    /// beside the one already waiting on a person's answer, and each asked
    /// the same question again: the gate read every firing as an edited
    /// ticket. A firing is the alert opening again, never an edit.
    #[test]
    fn an_alert_firing_again_while_its_run_waits_starts_nothing() {
        let firing = |value: &str, at: &str| {
            let msg = serde_json::json!({
                "AlarmName": "acme-stock-sync-lag",
                "AlarmArn": "arn:aws:cloudwatch:us-east-1:111122223333:alarm:acme-stock-sync-lag",
                "NewStateValue": "ALARM",
                "OldStateValue": "OK",
                "NewStateReason": format!(
                    "Threshold Crossed: 1 datapoint [{value}] was greater than the threshold (500.0)."
                ),
                "StateChangeTime": at,
                "Region": "US East (N. Virginia)",
            });
            crate::routes::alerts::normalize(None, &msg.to_string())
        };
        let first = firing("510.0", "2030-01-05T03:00:00.000+0000");
        let again = firing("511.0", "2030-01-05T09:00:00.000+0000");
        assert_eq!(first.fingerprint, again.fingerprint);
        // What the run keeps as its ticket's hash: the text the worker reads.
        let kept = common::ticket_context_hash(
            &first.title,
            &crate::routes::alerts::ticket_body("arn:aws:sns:us-east-1:1:acme", &first, ""),
            &[],
        );
        let (hash, reopened) = alert_firing();
        for waiting in [
            run("needs_input", 0, "", &kept),
            run("needs_outside_change", 0, "", &kept),
            run("completed", 0, "", &kept),
            run("completed", 7, "", &kept),
        ] {
            assert!(
                matches!(decide(&waiting, hash, reopened), Decision::Skip(_)),
                "{} started a second run",
                waiting.status
            );
        }
        // After its fix merged, the alarm firing again is news: the fix didn't hold.
        assert_eq!(
            decide(&run("merged", 7, "merged", &kept), hash, reopened),
            Decision::Enqueue
        );
        // A failed run is tried again, up to the cap.
        assert_eq!(
            decide(&run("failed", 0, "", &kept), hash, reopened),
            Decision::Enqueue
        );
        let capped = LatestRun {
            failed_in_a_row: MAX_FAILED_RUNS_IN_A_ROW,
            ..run("failed", 0, "", &kept)
        };
        assert!(matches!(decide(&capped, hash, reopened), Decision::Skip(_)));
    }

    #[test]
    fn a_handled_ticket_needs_a_content_change_to_run_again() {
        // The cancelled run whose PR a person closed: a status change on the
        // ticket started the same PR again.
        assert!(handled("cancelled"));
        assert!(handled("needs_outside_change"));
        assert!(handled("covered_by_pr"));
        assert!(handled("no_change"));
        assert!(handled("needs_input"));
        assert!(handled("completed"));
        assert!(!handled("failed"));
        assert!(!handled("retried"));
    }
}
