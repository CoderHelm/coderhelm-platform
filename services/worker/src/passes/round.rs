//! The worker's side of fix rounds (see `common::run_round`): each round on
//! an open pull request runs inside its own budget, is written on the run
//! record while it works, continues in a fresh invocation when it runs out
//! of time, and when it can't finish leaves the run completed with the pull
//! request open and a plain account of what the round pushed.

use common::run_ending::EndWrite;
use std::time::{Duration, Instant};

use common::run_round::{self, Incomplete, Kind, Round};
use common::run_status::EndedValues;
use tracing::{info, warn};

use super::attr_s;
use crate::clients::github::{FileOp, GitHubClient};
use crate::WorkerState;

/// When a round that starts in an invocation begun at `invocation_start`
/// must wrap up: its own budget, never the run's age.
pub(crate) fn deadline(invocation_start: Instant) -> Instant {
    invocation_start + Duration::from_secs(run_round::BUDGET_SECS)
}

/// Seconds left before that deadline.
pub(crate) fn secs_left(invocation_start: Instant, now: Instant) -> u64 {
    deadline(invocation_start)
        .saturating_duration_since(now)
        .as_secs()
}

/// Whether a round may start now, or should be parked for a fresh
/// invocation with its whole budget.
pub(crate) fn may_start(invocation_start: Instant, now: Instant) -> bool {
    secs_left(invocation_start, now) >= run_round::MIN_START_SECS
}

/// What a push needs of the invocation: the push gate's reads, the one
/// commit, and the run's record and status after it.
pub(crate) const PUSH_SECS: u64 = 120;

/// Whether the invocation begun at `invocation_start` still has time to
/// push now. The round's own deadline keeps time after it for exactly this
/// (`run_round::BUDGET_SECS`), so a step that ended at its deadline may
/// still push.
pub(crate) fn may_push(invocation_start: Instant, now: Instant) -> bool {
    (invocation_start + Duration::from_secs(run_round::WORKER_LIMIT_SECS))
        .saturating_duration_since(now)
        .as_secs()
        >= PUSH_SECS
}

/// How a round's step ended, as [`time_up`] reads it.
#[derive(Debug, Clone, Default)]
pub(crate) struct Ended {
    /// The files the round's WIP branch changes, whichever step wrote them.
    pub files: Vec<String>,
    /// What the step was too short to start (`ImplementResult::owed`).
    pub owed: Vec<String>,
    /// Its checks didn't run on its last edit: refused for time, or edits
    /// after the last run (`SandboxRecord::refused_for_time`).
    pub unchecked: bool,
    /// The coder closed the step with its own account, not cut off by the
    /// loop's deadline (`ImplementResult::ended_by_itself`).
    pub by_itself: bool,
    /// Another step of the round may run (`Round::may_continue`).
    pub may_continue: bool,
    /// The round may still take a step for the checks and the push alone,
    /// with no model call (`held_fix::HeldFix::checks_owed`): the code as
    /// it is now hasn't had one yet.
    pub check_left: bool,
}

/// What a round does with a step that ended at its time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TimeUp {
    /// Its work is whole: it goes to the push gate now like any finished
    /// step, and the gate's own rules decide (a red, held or stale-test fix
    /// is still held there).
    Gate,
    /// Cut short mid-work with steps left: a fresh step goes on from the
    /// WIP branch.
    GoOn,
    /// Written, its checks not run on its last edit, and no model step
    /// left for it: one step runs the checks and the push alone, with no
    /// new model attempt.
    Check,
    /// Written and not pushed, and why: kept on the WIP branch, and the
    /// run says so; Retry goes on from it.
    Keep(String),
    /// Cut short before it had a fix, with no step left: nothing written.
    Nothing,
}

/// Pure: the one decision every round makes about a step that ended in or
/// past its wrap-up window. A step that finished its work is never dropped
/// or called "nothing to change" because the clock ran down while it said
/// so.
pub(crate) fn time_up(e: &Ended) -> TimeUp {
    let cut = !e.by_itself;
    if e.files.is_empty() {
        // Closed by itself with no edits: a finished step that found
        // nothing to change, read as one (the gate has nothing to hold).
        return match (cut, e.may_continue) {
            (false, _) => TimeUp::Gate,
            (true, true) => TimeUp::GoOn,
            (true, false) => TimeUp::Nothing,
        };
    }
    let checked = e.owed.is_empty() && !e.unchecked;
    if cut && e.may_continue {
        return TimeUp::GoOn;
    }
    if checked {
        return TimeUp::Gate;
    }
    if e.check_left {
        return TimeUp::Check;
    }
    let what = if e.owed.is_empty() {
        "its checks hadn't run on its last edit".to_string()
    } else {
        format!(
            "it ran out of time before {}",
            e.owed
                .iter()
                .map(|c| format!("`{c}`"))
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    TimeUp::Keep(what)
}

/// The branch head, for what a round pushes after it ("" when unknown).
pub(crate) async fn branch_head(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    branch: &str,
) -> String {
    github
        .get_ref(owner, repo, branch)
        .await
        .unwrap_or_default()
}

/// Folds away CoderHelm's own commits on `branch` that changed a file and
/// put it back (`GitHubClient::fold_own_churn`), best effort: a failure
/// leaves the history as it is.
pub(crate) async fn fold_churn(github: &GitHubClient, owner: &str, repo: &str, branch: &str) {
    match github.fold_own_churn(owner, repo, branch).await {
        Ok(Some(note)) => info!(branch, note = %note, "folded churn commits"),
        Ok(None) => {}
        Err(e) => warn!(branch, error = %e, "could not fold churn commits; history left as it is"),
    }
}

/// Writes the round on the run record. A new round also clears an earlier
/// round's "didn't finish": it is being worked again. False when it isn't on
/// the record: the run ended meanwhile, so no round follows.
pub(crate) async fn record(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    round: &Round,
) -> bool {
    write_round(state, team_id, run_id, round, false).await
}

/// [`record`], but never over a round that is on the run: one between two of
/// its steps has its work on a branch only the record names.
pub(crate) async fn record_where_none(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    round: &Round,
) -> bool {
    write_round(state, team_id, run_id, round, true).await
}

async fn write_round(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    round: &Round,
    where_none: bool,
) -> bool {
    let first = round.attempt <= 1;
    // A round for planned work is the one a look owed.
    let pays = round.kind == Kind::PlannedWork;
    let expr = match (first, pays) {
        (true, true) => "SET #round = :r, updated_at = :t REMOVE #inc, #owed, #tried",
        (true, false) => "SET #round = :r, updated_at = :t REMOVE #inc",
        (false, true) => "SET #round = :r, updated_at = :t REMOVE #owed, #tried",
        (false, false) => "SET #round = :r, updated_at = :t",
    };
    let not_ended = common::run_status::not_ended("#s");
    let condition = if where_none {
        format!("{not_ended} AND attribute_not_exists(#round)")
    } else {
        not_ended.to_string()
    };
    let mut req = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(expr)
        .condition_expression(condition)
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#round", run_round::FIELD)
        .expression_attribute_values(":r", round.to_attr())
        .expression_attribute_values(":t", attr_s(&chrono::Utc::now().to_rfc3339()))
        .ended_values();
    if first {
        req = req.expression_attribute_names("#inc", run_round::INCOMPLETE_FIELD);
    }
    if pays {
        req = req
            .expression_attribute_names("#owed", super::proof::OWED_FIELD)
            .expression_attribute_names("#tried", super::proof::TRIED_FIELD);
    }
    match req.send().await {
        Ok(_) => true,
        Err(e) => {
            if !common::run_fail::is_condition_failed(&e) {
                warn!(run_id, error = %e, "Could not record the fix round");
            }
            false
        }
    }
}

/// Removes the round from the run record: it finished.
pub(crate) async fn clear(state: &WorkerState, team_id: &str, run_id: &str) {
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("REMOVE #round")
        .expression_attribute_names("#round", run_round::FIELD)
        .send()
        .await;
}

/// What the round pushed since it started, read from the branch.
async fn pushed(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    base_sha: &str,
    branch: &str,
) -> Option<(Vec<run_round::Pushed>, Vec<String>)> {
    if base_sha.is_empty() {
        return None;
    }
    match github.get_diff(owner, repo, base_sha, branch).await {
        Ok(compare) => Some(run_round::pushed_from_compare(&compare)),
        // No WIP branch: the round saved nothing.
        Err(e) if crate::clients::github::is_not_found(&*e) => Some(Default::default()),
        Err(e) => {
            warn!(error = %e, "Could not read what the round pushed");
            None
        }
    }
}

/// Where a round's pull request is.
pub(crate) struct Pr<'a> {
    pub state: &'a WorkerState,
    /// The run it is of: the team and the run.
    pub run: (&'a str, &'a str),
    pub github: &'a GitHubClient,
    pub owner: &'a str,
    pub repo: &'a str,
    pub branch: &'a str,
}

/// Leaves the run completed with its pull request open, saying the round
/// didn't finish, why, and the commits it pushed. Never a failed run: the
/// pull request is there and Resume runs the round again.
pub(crate) async fn finish_incomplete(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    pr: &Pr<'_>,
    round: &Round,
    reason: &str,
) -> Incomplete {
    let now = chrono::Utc::now().to_rfc3339();
    let mut inc = Incomplete::of(round, reason, &now);
    // What it saved is on its WIP branch; the pull request is untouched.
    let wip = if round.wip_branch.is_empty() {
        pr.branch
    } else {
        round.wip_branch.as_str()
    };
    let saved = pushed(pr.github, pr.owner, pr.repo, &round.base_sha, wip).await;
    let unread = saved.is_none();
    (inc.pushed, inc.files) = saved.unwrap_or_default();
    let note = if unread {
        format!("What it saved is kept on branch `{wip}`.")
    } else {
        run_round::pushed_note(&inc.pushed, &inc.files, wip)
    };
    // The caller completes the run (with its usage) and says so.
    write_incomplete(state, team_id, run_id, &inc).await;
    super::add_progress_note(
        state,
        team_id,
        run_id,
        &format!("{} {note}", inc.status_line()),
    )
    .await;
    warn!(
        run_id,
        reason, "Fix round didn't finish; the pull request stays open"
    );
    inc
}

/// A round that stops at a dead end (`run_round::out_of_time`): the work it
/// finished lands on the pull request as one commit, through the same
/// landing as a finished round ([`land_agreeing`]), and the run is
/// completed saying what it couldn't do. Work the landing refuses stays on
/// the WIP branch with why ([`finish_incomplete`]). Returns the files that
/// landed.
pub(crate) async fn stop_landing(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    pr: &Pr<'_>,
    round: &Round,
    reason: &str,
    (message, number, account): (&str, u64, &str),
) -> usize {
    match land_agreeing(
        pr,
        &round.wip_branch,
        &round.base_sha,
        message,
        number,
        account,
        "",
    )
    .await
    {
        Landed::Pushed { files } => {
            let now = chrono::Utc::now().to_rfc3339();
            let mut inc = Incomplete::of(round, reason, &now);
            // Nothing is left on a WIP branch: the work is on the pull
            // request.
            inc.wip_branch = String::new();
            let landed = pushed(pr.github, pr.owner, pr.repo, &round.base_sha, pr.branch).await;
            (inc.pushed, inc.files) = landed.unwrap_or_default();
            write_incomplete(state, team_id, run_id, &inc).await;
            super::add_progress_note(
                state,
                team_id,
                run_id,
                &format!("{} {}", inc.status_line(), run_round::landed_note(files)),
            )
            .await;
            info!(
                run_id,
                files, "Fix round stopped at a dead end; what it finished is on the pull request"
            );
            files
        }
        Landed::Nothing => {
            finish_incomplete(state, team_id, run_id, pr, round, reason).await;
            0
        }
        Landed::Refused(why) => {
            finish_incomplete(
                state,
                team_id,
                run_id,
                pr,
                round,
                &format!("{reason}; its work couldn't land: {why}"),
            )
            .await;
            0
        }
    }
}

/// A round whose work is done but held from landing by CoderHelm's checks:
/// on the run record (`round_incomplete`, held), with its WIP branch, where
/// it started and what it was asked, so a mention on the pull request or
/// Resume picks it up first (common::held_work). The caller completes the
/// run as usual; the record stays until the work lands.
pub(crate) async fn hold(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    round: &Round,
    reason: &str,
) {
    let now = chrono::Utc::now().to_rfc3339();
    let inc = Incomplete::held(round, reason, &now);
    let res = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET #inc = :inc, updated_at = :t")
        .condition_expression(common::run_status::not_ended("#s"))
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#inc", run_round::INCOMPLETE_FIELD)
        .expression_attribute_values(":inc", inc.to_attr())
        .expression_attribute_values(":t", attr_s(&now))
        .ended_values()
        .send()
        .await;
    if let Err(e) = res {
        if !common::run_fail::is_condition_failed(&e) {
            warn!(run_id, error = %e, "Could not record the held round");
        }
    }
}

/// The write: completed, with the round that didn't finish, never over a
/// run a person ended.
async fn write_incomplete(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    inc: &Incomplete,
) -> bool {
    let res = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(
            "SET #s = :s, status_run_id = :sri, #inc = :inc, current_pass = :cp, updated_at = :t \
             REMOVE #round, error_message, #err",
        )
        .condition_expression(common::run_status::not_ended("#s"))
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#inc", run_round::INCOMPLETE_FIELD)
        .expression_attribute_names("#round", run_round::FIELD)
        .expression_attribute_names("#err", "error")
        .run_status(
            ":s",
            &super::resume::delivered_now(state, team_id, run_id).await,
        )
        .expression_attribute_values(":inc", inc.to_attr())
        .expression_attribute_values(":cp", attr_s("done"))
        .expression_attribute_values(":t", attr_s(&inc.at))
        .ended_values()
        .send()
        .await;
    match res {
        Ok(_) => true,
        Err(e) if common::run_fail::is_condition_failed(&e) => {
            info!(run_id, "Run was ended by a person — leaving it");
            false
        }
        Err(e) => {
            warn!(run_id, error = %e, "Could not record the unfinished round");
            false
        }
    }
}

/// Planned-work rounds stopped without progress: the run keeps its status
/// (`needs_input`, set by the caller) and says which round stopped and why;
/// the round leaves the record.
pub(crate) async fn stopped(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    round: &Round,
    reason: &str,
) {
    let now = chrono::Utc::now().to_rfc3339();
    let inc = Incomplete::of(round, reason, &now);
    let res = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET #inc = :inc, updated_at = :t REMOVE #round")
        .condition_expression(common::run_status::not_ended("#s"))
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#inc", run_round::INCOMPLETE_FIELD)
        .expression_attribute_names("#round", run_round::FIELD)
        .expression_attribute_values(":inc", inc.to_attr())
        .expression_attribute_values(":t", attr_s(&now))
        .ended_values()
        .send()
        .await;
    if let Err(e) = res {
        if !common::run_fail::is_condition_failed(&e) {
            warn!(run_id, error = %e, "Could not record why the planned work stopped");
        }
    }
}

/// The unfinished round's request went on with a round that keeps it: the run
/// no longer says that it waits. Only the one that ended `at`: another may
/// have ended since.
pub(crate) async fn taken_up(state: &WorkerState, team_id: &str, run_id: &str, at: &str) {
    let gone = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("REMOVE #inc")
        .condition_expression("#inc.#at = :at")
        .expression_attribute_names("#inc", run_round::INCOMPLETE_FIELD)
        .expression_attribute_names("#at", "at")
        .expression_attribute_values(":at", attr_s(at))
        .send()
        .await;
    match gone {
        Ok(_) => {}
        Err(e) if common::run_fail::is_condition_failed(&e) => {}
        Err(e) => warn!(run_id, error = %e, "The unfinished round is still on the run"),
    }
}

/// Whether `text` has `what` as lines of its own.
pub(crate) fn says(text: &str, what: &str) -> bool {
    let (text, what) = (text.trim(), what.trim());
    !what.is_empty() && format!("\n{text}\n").contains(&format!("\n{what}\n"))
}

/// The unfinished round a run is left with when its step failed: the round on
/// the record, else the earlier one that waits there (`before`) with its work
/// and its request. What a comment (`asked`) said and neither has yet goes
/// with it, so Resume has it when the step failed before its own round was on
/// the record.
fn left_by(
    round: Option<&Round>,
    before: Option<Incomplete>,
    kind: Kind,
    error: &str,
    asked: Option<&crate::models::FeedbackMessage>,
    now: &str,
) -> Incomplete {
    let mut inc = match (round, before) {
        (Some(r), _) => Incomplete::of(r, &run_round::errored(r.kind, error), now),
        (None, Some(old)) => Incomplete {
            reason: run_round::errored(kind, error),
            at: now.to_string(),
            ..old
        },
        (None, None) => {
            let none = Round::start(kind, 0, "", "", true, chrono::Utc::now());
            Incomplete::of(&none, &run_round::errored(kind, error), now)
        }
    };
    let Some(msg) = asked else {
        return inc;
    };
    let ask = super::feedback::ask_of(msg, &inc.feedback);
    if !ask.is_empty() {
        inc.feedback = match inc.feedback.trim() {
            // Asked nothing in words before.
            "" => ask,
            _ if inc.scoped && inc.kind == Some(Kind::Feedback) => ask,
            had => format!("{had}\n\n{ask}"),
        };
        // A person's comments are what Resume goes on with.
        inc.took_up = inc.hands_on();
        inc.kind = Some(Kind::Feedback);
        inc.scoped = false;
    }
    for id in &msg.asked {
        if !inc.asked.contains(id) {
            inc.asked.push(id.clone());
        }
    }
    inc
}

/// After a round's worker failed outright (an error the pass returned):
/// when the run has an open pull request, it is left completed with the
/// round named as not finished instead of failed. Returns false when the
/// run has no pull request (a real failure, for the caller to record) or
/// was ended already. `asked`: the comment whose round failed; without one
/// only a run that is running ends here.
pub(crate) async fn end_unfinished(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    kind: Kind,
    error: &str,
    asked: Option<&crate::models::FeedbackMessage>,
) -> bool {
    leaves_unfinished(state, team_id, run_id, kind, error, asked)
        .await
        .is_some()
}

/// [`end_unfinished`]: whether the run has the unfinished round now, and with
/// it what was asked. `None` where that returns false.
pub(crate) async fn leaves_unfinished(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    kind: Kind,
    error: &str,
    asked: Option<&crate::models::FeedbackMessage>,
) -> Option<bool> {
    let item = match state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .consistent_read(true)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .send()
        .await
    {
        Ok(r) => r.item.unwrap_or_default(),
        Err(_) => return None,
    };
    let num = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse::<u64>().ok())
            .unwrap_or(0)
    };
    let status = item
        .get("status")
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default();
    if num("pr_number") == 0
        || (asked.is_none() && status != common::run_status::RUNNING)
        || matches!(
            status.as_str(),
            "merged" | "cancelled" | "closed" | "retried" | "archived" | "failed"
        )
    {
        return None;
    }
    let now = chrono::Utc::now().to_rfc3339();
    let round = Round::from_item(&item);
    let before = Incomplete::from_item(&item);
    let said = before.as_ref().map(Incomplete::status_line);
    let inc = left_by(round.as_ref(), before, kind, error, asked, &now);
    let wrote = write_incomplete(state, team_id, run_id, &inc).await;
    if wrote {
        super::webhooks::emit_run(state, team_id, run_id, "completed").await;
    }
    // The run says it already when the same message comes again.
    let line = inc.status_line();
    if said.as_ref() != Some(&line) {
        super::add_progress_note(state, team_id, run_id, &line).await;
    }
    Some(wrote)
}

/// Whether a leftover WIP branch is unlanded work on the pull request's
/// head as it is now: from a compare of the pull request's branch with it,
/// the WIP branch is that head plus commits, none missing. A round that
/// ran out of its time budget leaves exactly that ("Resume continues from
/// there"); a new round that reset the branch to the head threw those
/// checkpoints away and did the same work again in the same budget.
pub(crate) fn picks_up(compare: &serde_json::Value) -> bool {
    compare["behind_by"].as_u64() == Some(0)
        && compare["ahead_by"].as_u64().unwrap_or(0) > 0
        && compare["status"].as_str() == Some("ahead")
}

/// The WIP branch a new round on `pr_branch` goes on from, when one is
/// left there with unlanded work on the head ([`picks_up`]); "" for a
/// fresh one. A head that moved since (a person's push, a landed round)
/// starts fresh: that work was written on an older head.
///
/// A compare GitHub refuses is read another way, from the WIP branch's own
/// commits. `Err`: GitHub said neither. That is never "nothing is left there":
/// a fresh round resets the branch, so the caller counts and claims nothing
/// and looks again later.
pub(crate) async fn carried(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    pr_branch: &str,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let wip = run_round::wip_branch(pr_branch);
    let goes_on = match github.get_diff(owner, repo, pr_branch, &wip).await {
        Ok(c) => picks_up(&c),
        Err(e) => {
            warn!(wip, error = %e, "Compare refused; reading the WIP branch's commits");
            let head = github.get_ref(owner, repo, pr_branch).await?;
            match github.recent_commits(owner, repo, &wip, 100).await {
                // A branch that is there has commits.
                Ok(commits) if commits.is_empty() => {
                    return Err("the WIP branch's commits couldn't be read".into())
                }
                Ok(commits) => stands_on(&commits, &head),
                Err(e) if crate::clients::github::is_not_found(&*e) => false,
                Err(e) => return Err(e),
            }
        }
    };
    if !goes_on {
        return Ok(String::new());
    }
    info!(wip, "Going on from the unfinished round's WIP branch");
    Ok(wip)
}

/// [`carried`], asked again for half a minute: a look put off would pay for
/// the review before it once more.
pub(crate) async fn carried_or_asks_again(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    pr_branch: &str,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    for wait in [3, 9, 18] {
        match carried(github, owner, repo, pr_branch).await {
            Err(e) => warn!(error = %e, "Whether an earlier fix is left is asked again"),
            read => return read,
        }
        tokio::time::sleep(Duration::from_secs(wait)).await;
    }
    carried(github, owner, repo, pr_branch).await
}

/// [`picks_up`] from a branch's commits, newest first: `head` is one of them
/// and not the newest.
pub(crate) fn stands_on(commits: &[serde_json::Value], head: &str) -> bool {
    let at = commits.iter().position(|c| c["sha"].as_str() == Some(head));
    !head.is_empty() && at.is_some_and(|at| at > 0)
}

/// What a round that picks up an earlier one's work is told first.
pub(crate) const CONTINUING: &str =
    "## CONTINUING THIS ROUND\nAn earlier step of this round stopped before it \
     finished; everything it wrote is already committed on this branch. Read the files you \
     need first, then finish only what is left.";

/// The round's WIP branch, ready to write to: the one it already has when
/// it continues (`reuse`), else a fresh one at the pull request's head.
/// Returns its name.
pub(crate) async fn open_wip(
    pr: &Pr<'_>,
    reuse: &str,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let (github, owner, repo) = (pr.github, pr.owner, pr.repo);
    super::local_run::land::knows_own_commits(pr.state, github, pr.run).await;
    // Only a branch that isn't there is made again: a failed read must not
    // reset the one with the round's work.
    if !reuse.is_empty() && github.ref_exists(owner, repo, reuse).await? {
        return Ok(reuse.to_string());
    }
    let wip = run_round::wip_branch(pr.branch);
    // A leftover WIP branch has no pull request, so this resets it to the
    // pull request's head. One with a machine's work goes first: it has its
    // person's commits, and such a branch is never reset. Other work that
    // isn't on the pull request gets a branch of its own before.
    make_room(pr, &wip, &[]).await?;
    let mut kept = leftover_aside(pr, &wip).await;
    for secs in super::local_run::land::TRY_AGAIN_SECS {
        if kept.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_secs(secs)).await;
        kept = leftover_aside(pr, &wip).await;
    }
    kept.map_err(|e| format!("{NO_ROOM}`{wip}` ({e})"))?;
    github.create_branch(owner, repo, &wip, pr.branch).await?;
    Ok(wip)
}

/// Work of an earlier round on `wip` that isn't on the pull request gets a
/// branch of its own, and the run names it. `Err`: that can't be told or done
/// now, and `wip` has to stay.
async fn leftover_aside(
    pr: &Pr<'_>,
    wip: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (github, owner, repo) = (pr.github, pr.owner, pr.repo);
    if !github.ref_exists(owner, repo, wip).await? {
        return Ok(());
    }
    let head = github.get_ref(owner, repo, wip).await?;
    let isnt = match github.get_diff(owner, repo, pr.branch, &head).await {
        Ok(c) if !adds_work(&c) || is_there(pr, &head, &c).await => return Ok(()),
        Ok(_) => "isn't",
        Err(e) => {
            warn!(wip, error = %e, "What the earlier round left can't be compared; it is kept");
            "may not be"
        }
    };
    // The short name may be taken by something else.
    let short = head.get(..7).unwrap_or(&head);
    for name in [short, head.as_str()] {
        let aside = format!("{wip}-kept-{name}");
        if github.new_branch_at(owner, repo, &aside, &head).await? {
            let line = format!(
                "An earlier round left work that {isnt} on the pull request. It is on branch `{aside}` now, as another round begins."
            );
            super::add_progress_note(pr.state, pr.run.0, pr.run.1, &line).await;
            return Ok(());
        }
        // There from an earlier try, which named it on the run. A person may
        // have pushed to it since: the work is still in it.
        if github.get_ref(owner, repo, &aside).await? == head {
            return Ok(());
        }
        let on = github.compare_status(owner, repo, &head, &aside).await;
        if on.is_ok_and(|s| s == "ahead" || s == "identical") {
            return Ok(());
        }
    }
    Err(format!("`{wip}-kept-{head}` has something else").into())
}

/// Whether every file that `compare` names is on the pull request as it is at
/// `head`: the work landed, and only its branch was left. When that can't be
/// read, or GitHub may not have named all of them, it isn't.
async fn is_there(pr: &Pr<'_>, head: &str, compare: &serde_json::Value) -> bool {
    let changed = changed_from_compare(compare);
    if changed.len() >= crate::clients::github::COMPARE_FILES_PAGE {
        return false;
    }
    let (ours, theirs) = (
        blobs(pr.github, pr.owner, pr.repo, head).await,
        blobs(pr.github, pr.owner, pr.repo, pr.branch).await,
    );
    let (Ok(ours), Ok(theirs)) = (ours, theirs) else {
        return false;
    };
    let at = |files: &[(String, String)], path: &str| {
        files
            .iter()
            .find(|(p, _)| p == path)
            .map(|(_, sha)| sha.clone())
    };
    changed
        .iter()
        .flat_map(|c| std::iter::once(&c.path).chain(c.previous.iter()))
        .all(|p| at(&ours, p) == at(&theirs, p))
}

/// Deletes the round's work branch `wip`: the only way one goes. Work of a
/// person's machine on it gets a branch of its own first; when that can't be
/// made, CoderHelm still has the work as it was sent, and the run keeps it.
pub(crate) async fn drop_wip(pr: &Pr<'_>, wip: &str) {
    if let Err(e) = goes(pr, wip).await {
        warn!(run_id = pr.run.1, wip, error = %e, "The round's branch stays for now");
    }
}

/// The team's token limit refused the round's model calls. A round with work
/// on its branch stays on the run, parked as it was: what it saved, or a
/// machine sent, is what it goes on from once the limit allows it. So does one
/// that a look at the pull request wouldn't ask for again. Any other begins
/// again from the pull request as it is then. Whether it stays.
pub(crate) async fn waits_for_the_limit(pr: &Pr<'_>, round: &Round) -> bool {
    let (team, run_id) = pr.run;
    let only_here = matches!(round.kind, Kind::SecurityFix | Kind::PlannedWork);
    if only_here || has_work(pr, &round.wip_branch).await {
        record(pr.state, team, run_id, &round.parked(false)).await;
        return true;
    }
    drop_wip(pr, &round.wip_branch).await;
    clear(pr.state, team, run_id).await;
    false
}

/// Whether the run `item` has a parked fix that goes on by itself: a comment
/// waits for it, as its own round would begin on the fix's branch and in the
/// fix's place on the run. A comment's own round isn't waited for.
pub(crate) fn a_fix_goes_first(
    item: &std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>,
) -> bool {
    use common::run_status::{AWAITING_CI, PENDING, QUEUED, RUNNING};
    let parked = Round::from_item(item).is_some_and(|r| {
        let only_here = matches!(r.kind, Kind::SecurityFix | Kind::PlannedWork);
        r.state == run_round::State::Pending
            && r.kind != Kind::Feedback
            && (only_here || !r.wip_branch.is_empty())
    });
    let status = item.get("status").and_then(|v| v.as_s().ok());
    let goes_on = status
        .is_some_and(|s| [AWAITING_CI, PENDING, QUEUED, RUNNING].contains(&s.as_str()))
        || super::token_room::is_token_wait(item);
    parked && goes_on
}

/// Whether a compare with the pull request has commits that change something.
fn adds_work(compare: &serde_json::Value) -> bool {
    let files = compare["files"].as_array();
    compare["ahead_by"].as_u64() != Some(0) && files.is_none_or(|f| !f.is_empty())
}

/// Whether `wip` has changes that the pull request doesn't. One that can't be
/// read may have.
pub(crate) async fn has_work(pr: &Pr<'_>, wip: &str) -> bool {
    if wip.is_empty() || wip == pr.branch {
        return false;
    }
    match pr.github.get_diff(pr.owner, pr.repo, pr.branch, wip).await {
        Ok(c) => adds_work(&c),
        Err(e) => !crate::clients::github::is_not_found(&*e),
    }
}

/// A compare of the pull request's branch with `wip`. One GitHub refuses is put
/// together from the two branches' commits and trees: `None` when the last
/// hundred of each have none in common.
pub(crate) async fn compared(
    pr: &Pr<'_>,
    wip: &str,
) -> Result<Option<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
    let (github, owner, repo) = (pr.github, pr.owner, pr.repo);
    match github.get_diff(owner, repo, pr.branch, wip).await {
        Ok(c) => return Ok(Some(c)),
        Err(e) if crate::clients::github::is_not_found(&*e) => return Err(e),
        Err(e) => warn!(wip, error = %e, "Compare refused; reading both branches' commits"),
    }
    let theirs = github.recent_commits(owner, repo, pr.branch, 100).await?;
    let ours = github.recent_commits(owner, repo, wip, 100).await?;
    // A branch that is there has commits.
    if theirs.is_empty() || ours.is_empty() {
        return Err("the branches' commits couldn't be read".into());
    }
    let sha = |c: &serde_json::Value| c["sha"].as_str().unwrap_or_default().to_string();
    let known: std::collections::HashSet<String> = theirs.iter().map(sha).collect();
    let Some(ahead) = ours.iter().position(|c| known.contains(&sha(c))) else {
        return Ok(None);
    };
    let met = sha(&ours[ahead]);
    let changed = between_trees(github, owner, repo, &met, wip).await?;
    let files: Vec<serde_json::Value> = changed
        .iter()
        .map(|c| {
            let status = if c.removed { "removed" } else { "modified" };
            serde_json::json!({"filename": c.path, "status": status})
        })
        .collect();
    let commits: Vec<&serde_json::Value> = ours[..ahead].iter().rev().collect();
    Ok(Some(serde_json::json!({
        "ahead_by": ahead, "commits": commits, "files": files,
        "merge_base_commit": {"sha": met},
    })))
}

/// Whether the planned work the run owes waits for what an earlier round left
/// on `wip`, which the run then says. Work that landed, with only its branch
/// left, holds nothing up. Neither does a branch nobody can compare: the next
/// round keeps it aside (`open_wip`).
pub(crate) async fn planned_work_waits(pr: &Pr<'_>, wip: &str) -> bool {
    if wip.is_empty() || wip == pr.branch {
        return false;
    }
    let Ok(Some(compare)) = compared(pr, wip).await else {
        return false;
    };
    if !adds_work(&compare) || is_there(pr, wip, &compare).await {
        return false;
    }
    let line = format!(
        "The pull request still lists planned work. It waits for what an earlier round left on branch `{wip}`: a comment on the pull request goes on with that first."
    );
    // Each look finds it waiting; the run says it once.
    super::add_progress_note_once(pr.state, pr.run.0, pr.run.1, "planned_waits_line", &line).await;
    true
}

async fn goes(pr: &Pr<'_>, wip: &str) -> Result<(), String> {
    use super::local_run::sent_work;
    if wip.is_empty() || wip == pr.branch {
        return Ok(());
    }
    let last = sent_work::before_it_goes(pr, wip).await?;
    if let Err(e) = pr.github.delete_branch(pr.owner, pr.repo, wip).await {
        // It may never have been there, or somebody deleted it.
        let there = pr.github.ref_exists(pr.owner, pr.repo, wip).await;
        if there.unwrap_or(true) {
            return Err(e.to_string());
        }
    }
    sent_work::it_went(pr, wip, last.as_deref()).await
}

/// How the errors of [`make_room`] start.
const NO_ROOM: &str = "an earlier round's work is still on ";

/// Before something else begins on `wip`: work of a machine that isn't in it
/// (`has`: the work that is, by its keys) goes, and `wip` with it. Its
/// person's commits would keep the branch from being used for anything else.
/// `Err`: that can't be done now, in three tries, and nothing may begin.
pub(crate) async fn make_room(pr: &Pr<'_>, wip: &str, has: &[&str]) -> Result<(), String> {
    use super::local_run::{land::TRY_AGAIN_SECS, sent_work};
    let once = || async {
        match sent_work::is_in_the_way(pr, wip, has).await? {
            true => goes(pr, wip).await,
            false => Ok(()),
        }
    };
    let mut made = once().await;
    for secs in TRY_AGAIN_SECS {
        if made.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_secs(secs)).await;
        made = once().await;
    }
    made.map_err(|e| format!("{NO_ROOM}`{wip}` ({e})"))?;
    sent_work::others_aside(pr, has).await;
    Ok(())
}

/// The run's line when a machine's finished round failed because [`make_room`]
/// did; `None` for any other `why`.
pub(crate) fn no_room(why: &str) -> Option<String> {
    let (_, what) = why.split_once(NO_ROOM)?;
    Some(format!("The machine's finished work isn't on the pull request yet: an earlier round's work couldn't be moved off {what}. CoderHelm keeps both, and the round goes on in its cloud."))
}

/// One file the round changed, from a compare of its start and its WIP head.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Changed {
    pub path: String,
    pub removed: bool,
    /// The old path of a renamed file.
    pub previous: Option<String>,
}

/// The files a compare (`base...wip`) says the round changed.
pub(crate) fn changed_from_compare(compare: &serde_json::Value) -> Vec<Changed> {
    compare["files"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|f| {
                    let path = f["filename"].as_str()?.to_string();
                    let status = f["status"].as_str().unwrap_or("");
                    Some(Changed {
                        path,
                        removed: status == "removed",
                        previous: (status == "renamed")
                            .then(|| f["previous_filename"].as_str().map(String::from))
                            .flatten(),
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Every file the round changes: what this step wrote (`wrote`) and what
/// the earlier steps of it left on the WIP branch since `base_sha`, read as
/// [`land`] reads it. `Err`: GitHub didn't say, which is never "it changes
/// nothing".
pub(crate) async fn round_files(
    pr: &Pr<'_>,
    wip: &str,
    base_sha: &str,
    wrote: &[String],
) -> Result<Vec<String>, String> {
    let mut files = wrote.to_vec();
    if wip.is_empty() || base_sha.is_empty() {
        return Ok(files);
    }
    let changes = round_changes(pr, wip, base_sha).await?;
    for c in changes.map(|c| c.files).unwrap_or_default() {
        if !files.contains(&c.path) {
            files.push(c.path);
        }
    }
    Ok(files)
}

/// Files the pull request changed since the round started (someone else's
/// push) that the round changed too: landing would overwrite them.
pub(crate) fn overlap(ours: &[Changed], theirs: &[String]) -> Vec<String> {
    ours.iter()
        .flat_map(|c| std::iter::once(&c.path).chain(c.previous.iter()))
        .filter(|p| theirs.contains(p))
        .cloned()
        .collect()
}

/// How landing a round went.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Landed {
    /// One commit on the pull request carries the round's changes.
    Pushed { files: usize },
    /// The round changed nothing.
    Nothing,
    /// Not landed (the WIP branch is kept): why.
    Refused(String),
}

impl Landed {
    /// Whether what the round was asked for is done: its work is on the pull
    /// request, or there was nothing to change. A round that `wrote` files
    /// none of which got there did nothing.
    pub(crate) fn followed(&self, wrote: bool) -> bool {
        match self {
            Landed::Pushed { .. } => true,
            Landed::Nothing => !wrote,
            Landed::Refused(_) => false,
        }
    }
}

/// What stopped a fix round from inside. The class decides the way around
/// it ([`way_around`]); none of them ends the round or the run by itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Fault {
    /// The round's WIP branch isn't there (never made, or already cleaned
    /// up): the round saved nothing.
    WipMissing,
    /// The round's changes couldn't be read (a compare GitHub refused).
    Unreadable,
    /// GitHub refused the one commit (the head moved, a 409 or 422).
    PushRejected,
    /// The pull request changed the same files while the round worked.
    Clash,
    /// GitHub is refusing for a while (its limit, a 5xx, no answer).
    GitHubBusy,
    /// The sandbox or one of its tools failed.
    Sandbox,
    /// The landing refused the work itself: it takes back a fix, or its
    /// person pushed to their own branch meanwhile.
    Refused,
    /// Anything else.
    Other,
}

/// How a landing starts that a push of the branch's own person stopped.
const THEY_PUSHED: &str = "Not pushed: someone pushed to the branch";

/// What a landing says when it refuses the work itself ([`Fault::Refused`]).
const REFUSALS: [&str; 4] = [
    THEY_PUSHED,
    super::round_agree::UNDO_MARK,
    super::green_fix::GREEN_MARK,
    super::green_fix::LOOSEN_MARK,
];

/// The class of an error met inside a fix round, from its text.
pub(crate) fn fault_of(error: &str) -> Fault {
    let e = error.to_ascii_lowercase();
    let has = |needles: &[&str]| needles.iter().any(|n| e.contains(n));
    if has(&["changed the same files meanwhile"]) {
        Fault::Clash
    } else if REFUSALS.iter().any(|r| error.contains(r)) {
        Fault::Refused
    } else if has(&["/contents/", "couldn't be read from the wip branch"]) {
        // One file of the round's that GitHub wouldn't give back: the
        // branch is there and holds the work, so it is kept and read again,
        // never deleted as a branch that "saved nothing".
        Fault::Unreadable
    } else if has(&["no wip branch"])
        || (e.contains("404") && has(&["coderhelm-wip/", "wip branch", "/git/ref"]))
    {
        Fault::WipMissing
    } else if has(&[
        "(409",
        "(422",
        "not a fast forward",
        "not a fast-forward",
        "reference update failed",
        "couldn't be pushed",
        "update is not a fast",
    ]) {
        Fault::PushRejected
    } else if has(&[
        "rate limit",
        // The pause as the run words it (`common::github_wait::waiting_text`):
        // read as anything else, the round threw its work away and spent an
        // attempt on GitHub's limit.
        "hourly limit",
        "waiting for github",
        "(500",
        "(502",
        "(503",
        "(504",
        "timed out",
        "timeout",
        "connection reset",
        "error sending request",
    ]) {
        Fault::GitHubBusy
    } else if has(&["sandbox", "codebuild", "snapshot"]) {
        Fault::Sandbox
    } else if has(&["couldn't be read", "/compare/", "(404"]) {
        Fault::Unreadable
    } else {
        Fault::Other
    }
}

/// The way around a fault, as the round takes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WayAround {
    /// Make the WIP branch again at the pull request's head and go on: the
    /// round saved nothing, so nothing is lost.
    ReopenWip,
    /// Read the round's changes from the two trees instead of a compare.
    ReadFromTrees,
    /// Read the pull request's head again and push the one commit again.
    PushAgain,
    /// Start the round's work again from the pull request's new head.
    RestartFromHead,
    /// Wait for GitHub and go on as the same run.
    WaitForGitHub,
    /// Go on without the sandbox: CI on the pull request is the check.
    WithoutSandbox,
    /// Run the round again on what it saved.
    RunAgain,
}

pub(crate) fn way_around(f: Fault) -> WayAround {
    match f {
        Fault::WipMissing => WayAround::ReopenWip,
        Fault::Unreadable => WayAround::ReadFromTrees,
        Fault::PushRejected => WayAround::PushAgain,
        Fault::Clash | Fault::Refused => WayAround::RestartFromHead,
        Fault::GitHubBusy => WayAround::WaitForGitHub,
        Fault::Sandbox => WayAround::WithoutSandbox,
        Fault::Other => WayAround::RunAgain,
    }
}

/// How many times a round whose attempts all met a fault is run again in a
/// fresh invocation before the supervisor's ending takes over.
pub(crate) const MAX_REDRIVES: u32 = 1;

/// What a round does after an attempt met a fault it couldn't get around
/// inside the attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AfterFault {
    /// Another attempt in this invocation.
    RetryClean,
    /// A fresh invocation runs the round again from the start.
    Redrive,
    /// Every way around is spent: the supervisor's ending (take out what
    /// broke the checks, else end with the exact cause).
    Supervisor,
}

/// The catch-all: an attempt that met a fault is followed by another one
/// while the round has attempts and time, then by one fresh invocation,
/// and only then by the supervisor's ending. Never by a dead round.
pub(crate) fn after_fault(
    attempt: usize,
    max_attempts: usize,
    has_time: bool,
    redrives: u32,
) -> AfterFault {
    if attempt < max_attempts && has_time {
        AfterFault::RetryClean
    } else if redrives < MAX_REDRIVES {
        AfterFault::Redrive
    } else {
        AfterFault::Supervisor
    }
}

/// [`after_fault`] for a round that makes one attempt per invocation (a
/// review fix, a person's feedback, a security fix, planned work): it runs
/// again in a fresh invocation while it may continue, and only then is
/// left as the round that didn't finish.
pub(crate) fn after_fault_parked(may_continue: bool) -> AfterFault {
    after_fault(1, 1, false, if may_continue { 0 } else { MAX_REDRIVES })
}

/// The wait a round takes when GitHub refuses for a while, from the fault's
/// text and what this process knows of the installation's limit (`known`:
/// the cause and the seconds left). `None` for any other fault, and for a
/// GitHub fault with no limit or outage to wait out (a lone timeout): those
/// take the fault's usual way.
///
/// A round that waits is the same round afterwards: its work branch and
/// its attempt are kept (`resume::wait_round_for_github`). It used to be
/// read as "an error": the work branch was deleted, an attempt was spent,
/// and the next try started five seconds later, inside the same limit.
pub(crate) fn github_wait_of(
    error: &str,
    known: Option<(common::github_wait::Cause, u64)>,
) -> Option<(common::github_wait::Cause, u64)> {
    use common::github_wait::Cause;
    if fault_of(error) != Fault::GitHubBusy {
        return None;
    }
    if known.is_some() {
        return known;
    }
    let e = error.to_ascii_lowercase();
    let wait = crate::clients::github::OUTAGE_WAIT_SECS;
    if e.contains("rate limit") || e.contains("hourly limit") || e.contains("(429") {
        Some((Cause::RateLimit, wait))
    } else if e.contains("waiting for github")
        || ["(500", "(502", "(503", "(504"]
            .iter()
            .any(|c| e.contains(c))
    {
        Some((Cause::Outage, wait))
    } else {
        None
    }
}

/// The same for a read of GitHub that failed (`error`): there a timeout is no
/// answer from GitHub, and is waited out as an outage.
pub(crate) fn read_wait_of(
    error: &str,
    known: Option<(common::github_wait::Cause, u64)>,
) -> Option<(common::github_wait::Cause, u64)> {
    let outage = (
        common::github_wait::Cause::Outage,
        crate::clients::github::OUTAGE_WAIT_SECS,
    );
    github_wait_of(error, known)
        .or_else(|| (fault_of(error) == Fault::GitHubBusy).then_some(outage))
}

/// Whether a round GitHub refused may wait for it again
/// (`common::github_wait::may_wait`): an outage a few times, its rate limit
/// for as long as two days of hourly limits.
pub(crate) fn may_wait_for_github(cause: common::github_wait::Cause, waits: u32) -> bool {
    common::github_wait::may_wait(cause, waits)
}

/// Whether a round's "didn't finish" reason is GitHub's rate limit: the
/// round was ended by the limit, not by its work, so it is run again once
/// the budget allows (`pr_watch`). The reason is the error's first line cut
/// short, so the status and the API path it names are read too: a 403 on a
/// read CoderHelm makes with its own token all run long is the limit.
pub(crate) fn ended_by_limit(reason: &str) -> bool {
    let r = reason.to_ascii_lowercase();
    r.contains("rate limit")
        || r.contains("hourly limit")
        || r.contains("(429")
        || (r.contains("(403 forbidden)") && r.contains("api.github.com"))
}

/// Whether a round's "didn't finish" is one the pull request watch runs
/// again by itself, with nobody pressing Resume: GitHub's limit ended it
/// ([`ended_by_limit`]), or an older reader stopped it after a fixed count
/// of steps that ran out of time (`run_round::ended_on_step_count`), which
/// is never a dead end. A round at a dead end says what it couldn't do and
/// is not run again on its own.
pub(crate) fn runs_again(reason: &str) -> bool {
    ended_by_limit(reason) || run_round::ended_on_step_count(reason)
}

/// Whether the round's work branch is kept for the next try. What broke
/// around the work (GitHub, the sandbox, a step that ended in an error) says
/// nothing against it, so it is kept. Only work that can't land starts again
/// from the pull request's head: a clash was written on an older head, a
/// refusal is of the work itself; and a branch that isn't there has none.
pub(crate) fn keeps_work(f: Fault) -> bool {
    !matches!(f, Fault::Clash | Fault::Refused | Fault::WipMissing)
}

/// What a round does about a fault it met: its class, what comes next and
/// the line for the run page. The one decision every kind of round takes
/// (`resume`'s CI fix loop, `run_fix_round`, the feedback pass).
pub(crate) struct FaultPlan {
    pub class: Fault,
    pub next: AfterFault,
    pub note: String,
    /// The work branch goes, and the next try starts from the pull
    /// request's head.
    pub clean: bool,
}

pub(crate) fn plan_for_fault(kind: Kind, error: &str, next: AfterFault) -> FaultPlan {
    let class = fault_of(error);
    FaultPlan {
        class,
        note: fault_note(kind, class, error, &next),
        clean: !keeps_work(class),
        next,
    }
}

/// A clean state for a round's next try: its work branch goes, and the
/// round starts from the pull request's head as it is now.
pub(crate) async fn start_clean(pr: &Pr<'_>, round: &mut Round) {
    drop_wip(pr, &round.wip_branch).await;
    round.wip_branch = String::new();
    round.base_sha = branch_head(pr.github, pr.owner, pr.repo, pr.branch).await;
}

/// What a fault and its way around read like on the run page.
pub(crate) fn fault_note(kind: Kind, f: Fault, error: &str, next: &AfterFault) -> String {
    let what = match f {
        Fault::WipMissing => "its work branch wasn't there, so it had saved nothing",
        Fault::Unreadable => "its changes couldn't be read from GitHub",
        Fault::PushRejected => "GitHub refused its commit",
        Fault::Clash => "the pull request changed the same files while it worked",
        Fault::GitHubBusy => "GitHub didn't answer",
        Fault::Sandbox => "the sandbox gave no result",
        Fault::Refused => "it can't go on the pull request as it is",
        Fault::Other => "it met an error",
    };
    let then = match next {
        AfterFault::RetryClean if keeps_work(f) => "CoderHelm runs it again now, on what it saved",
        AfterFault::RetryClean => "CoderHelm runs it again now from the pull request's head",
        AfterFault::Redrive => "CoderHelm runs it again in a fresh step",
        AfterFault::Supervisor => "its attempts are used",
    };
    format!(
        "The {} didn't land: {what} ({}). {then}.",
        kind.label(),
        common::truncate_str(error.trim(), 200)
    )
}

/// The files that differ between two trees (`before`, `after`: path and
/// blob sha): the round's changes read without a compare.
pub(crate) fn changed_from_trees(
    before: &[(String, String)],
    after: &[(String, String)],
) -> Vec<Changed> {
    let was: std::collections::HashMap<&str, &str> = before
        .iter()
        .map(|(p, s)| (p.as_str(), s.as_str()))
        .collect();
    let now: std::collections::HashMap<&str, &str> = after
        .iter()
        .map(|(p, s)| (p.as_str(), s.as_str()))
        .collect();
    let mut out: Vec<Changed> = after
        .iter()
        .filter(|(p, s)| was.get(p.as_str()) != Some(&s.as_str()))
        .map(|(p, _)| Changed {
            path: p.clone(),
            removed: false,
            previous: None,
        })
        .collect();
    out.extend(
        before
            .iter()
            .filter(|(p, _)| !now.contains_key(p.as_str()))
            .map(|(p, _)| Changed {
                path: p.clone(),
                removed: true,
                previous: None,
            }),
    );
    out.sort_by(|a, b| a.path.cmp(&b.path));
    out
}

/// Whether two commits hold the same files. One that can't be read may not.
async fn same_files(github: &GitHubClient, owner: &str, repo: &str, a: &str, b: &str) -> bool {
    match (
        github.get_tree_sha(owner, repo, a).await,
        github.get_tree_sha(owner, repo, b).await,
    ) {
        (Ok(a), Ok(b)) => !a.is_empty() && a == b,
        _ => false,
    }
}

/// Every file at `git_ref` with its blob. A list GitHub cut short is an error:
/// a file missing from it, or without its blob, would read as unchanged.
async fn blobs(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    git_ref: &str,
) -> Result<Vec<(String, String)>, Box<dyn std::error::Error + Send + Sync>> {
    let all = github
        .tree_all(owner, repo, git_ref)
        .await?
        .ok_or("the repository is too large to list in one read")?;
    let mut files: Vec<(String, String)> = all
        .into_iter()
        .filter(|(_, e)| e.kind == "blob")
        .map(|(path, e)| (path, e.sha))
        .collect();
    files.sort();
    Ok(files)
}

/// What a round changed on its WIP branch.
pub(crate) struct Changes {
    pub files: Vec<Changed>,
    /// Each file's counts and patch, when the compare gave them: the commit
    /// message is checked against them (`common::push_gate::true_message`).
    pub counts: Vec<common::push_gate::FileChange>,
    /// The messages of its commits, when GitHub gave them.
    pub messages: Vec<String>,
}

/// What a round changed on its WIP branch since `base_sha`. `Ok(None)`
/// when the WIP branch isn't there (the round saved nothing). A compare
/// GitHub refuses, or cuts short, is read another way: the two trees, file by
/// file.
pub(crate) async fn round_changes(
    pr: &Pr<'_>,
    wip: &str,
    base_sha: &str,
) -> Result<Option<Changes>, String> {
    let (github, owner, repo) = (pr.github, pr.owner, pr.repo);
    let mut messages = Vec::new();
    let said = |c: &serde_json::Value| -> Vec<String> {
        let commits = c["commits"].as_array().into_iter().flatten();
        let said = commits.filter_map(|m| m["commit"]["message"].as_str());
        said.map(String::from).collect()
    };
    let first = match github.get_diff(owner, repo, base_sha, wip).await {
        // As many files as GitHub lists at most: there may be more.
        Ok(c)
            if c["files"].as_array().map_or(0, Vec::len)
                >= crate::clients::github::COMPARE_FILES_PAGE =>
        {
            messages = said(&c);
            "the compare lists only some of the files".into()
        }
        Ok(c) => {
            return Ok(Some(Changes {
                files: changed_from_compare(&c),
                counts: common::push_gate::changes_of(&c),
                messages: said(&c),
            }))
        }
        Err(e) => e,
    };
    if let Err(e) = github.get_ref(owner, repo, wip).await {
        if crate::clients::github::is_not_found(&*e) {
            info!(wip, "The round's WIP branch isn't there: it saved nothing");
            return Ok(None);
        }
    }
    warn!(wip, error = %first, "Compare refused; reading the round's changes from the trees");
    match between_trees(github, owner, repo, base_sha, wip).await {
        Ok(files) => Ok(Some(Changes {
            files,
            counts: Vec::new(),
            messages,
        })),
        Err(e) => Err(format!(
            "its changes couldn't be read ({first}; reading the trees: {e})"
        )),
    }
}

/// Every file that isn't the same in two commits.
async fn between_trees(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    from: &str,
    to: &str,
) -> Result<Vec<Changed>, String> {
    let before = blobs(github, owner, repo, from).await;
    let after = blobs(github, owner, repo, to).await;
    match (before, after) {
        (Ok(before), Ok(after)) => Ok(changed_from_trees(&before, &after)),
        (Err(e), _) | (_, Err(e)) => Err(e.to_string()),
    }
}

/// [`land`], after checking that the round undoes no earlier review fix
/// (nor CI fix, for any round but a CI fix) on pull request `number`
/// without saying why in its `account`
/// (`round_agree::undoes`). A round that would is refused with what it
/// takes back; its work stays on the WIP branch.
///
/// `broken` is what CI said a CI fix round is for (empty for any other
/// round): in a file CI names there, the review fix is what failed, and
/// changing it is the fix.
pub(crate) async fn land_agreeing(
    pr: &Pr<'_>,
    wip: &str,
    base_sha: &str,
    message: &str,
    number: u64,
    account: &str,
    broken: &str,
) -> Landed {
    if number > 0 && !wip.is_empty() && !base_sha.is_empty() {
        // A CI fix round may revise an earlier CI fix (CI decides); every
        // other round keeps the CI fixes as it keeps the review's.
        let with_checks = !super::round_agree::fixes_checks(message);
        let fixes =
            super::round_agree::review_fixes(pr.github, pr.owner, pr.repo, number, with_checks)
                .await;
        let own = super::green_fix::own_round(message);
        if !fixes.is_empty() || own {
            let changes = match round_changes(pr, wip, base_sha).await {
                Ok(changes) => changes,
                Err(why) => return Landed::Refused(why),
            };
            if let Some(changes) = changes {
                let counts = changes.counts;
                let ours: Vec<(String, String)> =
                    counts.into_iter().map(|c| (c.path, c.patch)).collect();
                // A fix the checks passed with stays whatever the account
                // says, and the round takes no check out of a test.
                let on = (pr.owner, pr.repo, number);
                if let Some(why) =
                    super::green_fix::refuses(pr.github, on, base_sha, message, &ours).await
                {
                    return Landed::Refused(why);
                }
                let unsaid: Vec<super::round_agree::Undo> =
                    super::round_agree::undoes(&fixes, &ours)
                        .into_iter()
                        .filter(|u| {
                            !super::round_agree::says_why(account, &u.sha)
                                && !super::round_agree::named_by(broken, &u.path)
                        })
                        .collect();
                if !unsaid.is_empty() {
                    return Landed::Refused(super::round_agree::undo_refusal(&unsaid));
                }
            }
        }
    }
    land(pr, wip, base_sha, message).await
}

/// The pull request's head, when a round that began at `base_sha` and changed
/// `ours` can be written on it; else why not.
async fn writable_head(pr: &Pr<'_>, ours: &[Changed], base_sha: &str) -> Result<String, String> {
    let (github, owner, repo) = (pr.github, pr.owner, pr.repo);
    let head = github
        .get_ref(owner, repo, pr.branch)
        .await
        .map_err(|e| format!("the pull request's head couldn't be read ({e})"))?;
    if head == base_sha {
        return Ok(head);
    }
    // A person's own branch: their push is read before anything lands.
    if github.keeps(owner, repo, pr.branch) {
        return Err(format!("{THEY_PUSHED}, so CoderHelm reads it again first."));
    }
    // A run that ended made its commits one: another head, the same files.
    // Nobody changed anything the round could clash with.
    if same_files(github, owner, repo, &head, base_sha).await {
        return Ok(head);
    }
    // Not known is never "nobody changed anything": the fix is written as
    // whole files, over whatever stands in them.
    let unread =
        |why: &str| format!("what the pull request changed meanwhile couldn't be read ({why})");
    // A compare lists what a head added since the two parted: one that went
    // back, or came from elsewhere, is read from the trees.
    let status = github
        .compare_status(owner, repo, base_sha, &head)
        .await
        .unwrap_or_default();
    let changes = if status == "ahead" {
        round_changes(pr, &head, base_sha)
            .await
            .map(|c| c.map(|c| c.files))
    } else {
        between_trees(github, owner, repo, base_sha, &head)
            .await
            .map(Some)
    }
    .map_err(|why| unread(&why))?
    .ok_or_else(|| unread("its head isn't there"))?;
    let theirs: Vec<String> = changes
        .into_iter()
        .flat_map(|c| std::iter::once(c.path).chain(c.previous))
        .collect();
    let clash = overlap(ours, &theirs);
    if !clash.is_empty() {
        return Err(format!(
            "the pull request changed the same files meanwhile ({})",
            clash.join(", ")
        ));
    }
    Ok(head)
}

/// Lands a finished round on the pull request: everything it changed on its
/// WIP branch since `base_sha`, as ONE commit with `message`, in one push.
/// Refuses (keeping the WIP branch) when the pull request changed the same
/// files meanwhile. The WIP branch is deleted once landed.
///
/// A WIP branch that isn't there is a round that saved nothing
/// ([`Landed::Nothing`]), never a refusal. A compare GitHub refuses is read
/// from the trees, and a commit GitHub refuses is pushed once more on the
/// pull request's head as it is then.
pub(crate) async fn land(pr: &Pr<'_>, wip: &str, base_sha: &str, message: &str) -> Landed {
    let (github, owner, repo) = (pr.github, pr.owner, pr.repo);
    super::local_run::land::knows_own_commits(pr.state, github, pr.run).await;
    if wip.is_empty() || wip == pr.branch || base_sha.is_empty() {
        return Landed::Refused("the round has no WIP branch to land".into());
    }
    let (ours, counts) = match round_changes(pr, wip, base_sha).await {
        Ok(Some(c)) => (c.files, c.counts),
        Ok(None) => return Landed::Nothing,
        Err(why) => return Landed::Refused(why),
    };
    if ours.is_empty() {
        drop_wip(pr, wip).await;
        return Landed::Nothing;
    }
    let mut head = match writable_head(pr, &ours, base_sha).await {
        Ok(head) => head,
        Err(why) => return Landed::Refused(why),
    };
    let mut ops = Vec::new();
    for c in &ours {
        if let Some(prev) = &c.previous {
            ops.push(FileOp::Delete { path: prev.clone() });
        }
        if c.removed {
            ops.push(FileOp::Delete {
                path: c.path.clone(),
            });
            continue;
        }
        match github.read_file_live(owner, repo, &c.path, wip).await {
            Ok(content) => ops.push(FileOp::Write {
                path: c.path.clone(),
                content,
            }),
            Err(e) => {
                return Landed::Refused(format!(
                    "`{}` couldn't be read from the WIP branch ({e})",
                    c.path
                ))
            }
        }
    }
    // The message says what the diff does: one that says revert and adds
    // test lines, or names a file the commit doesn't touch, is rewritten
    // from the diff (`common::push_gate::true_message`).
    let checked;
    let message = if counts.is_empty() {
        message
    } else {
        checked = common::push_gate::true_message(message, &counts);
        if checked != message {
            warn!(
                wip,
                "The round's commit message didn't match its diff; rewritten from it"
            );
        }
        checked.as_str()
    };
    // A refused commit is pushed once more, on the pull request's head as it
    // is then, looked at like the first.
    let mut pushed = github
        .batch_write_since(owner, repo, pr.branch, message, &ops, &head)
        .await;
    if let Err(e) = &pushed {
        warn!(wip, error = %e, "The round's commit was refused; pushing once more on the current head");
        tokio::time::sleep(Duration::from_secs(2)).await;
        head = match writable_head(pr, &ours, base_sha).await {
            Ok(head) => head,
            Err(why) => return Landed::Refused(why),
        };
        pushed = github
            .batch_write_since(owner, repo, pr.branch, message, &ops, &head)
            .await;
    }
    match pushed {
        Ok(_) => {
            // What a machine sent of it is on the pull request now.
            super::local_run::sent_work::landed(pr, wip).await;
            drop_wip(pr, wip).await;
            super::local_run::sent_work::others_aside(pr, &[]).await;
            Landed::Pushed { files: ours.len() }
        }
        Err(e) => Landed::Refused(format!("the one commit couldn't be pushed ({e})")),
    }
}

/// The one commit message a round lands with, in the team's commit style.
pub(crate) async fn round_message(
    state: &WorkerState,
    team_id: &str,
    ticket: &crate::models::TicketMessage,
    round: &Round,
) -> String {
    let summary = match round.kind {
        Kind::CiFix => "Fix the failing checks",
        Kind::ReviewFix => "Address the review",
        Kind::Feedback => "Address the review comments",
        Kind::SecurityFix => "Fix the security issues the check found",
        Kind::Conflict => "Merge the base branch and resolve the conflicts",
        Kind::PlannedWork => "Finish the planned work still not done",
    };
    // On a person's pull request the commit names the checks it fixes.
    let named = crate::clients::kept::current()
        .filter(|k| round.kind == Kind::CiFix && !k.red.is_empty())
        .map(|k| format!("Fix {}", common::pr_care::names(&k.red).replace('`', "")));
    let conventions = super::load_git_conventions(state, team_id, &ticket.ticket_id).await;
    conventions.commit_message(
        &super::ticket_tokens(ticket),
        named.as_deref().unwrap_or(summary),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ended(files: &[&str]) -> Ended {
        Ended {
            files: files.iter().map(|f| f.to_string()).collect(),
            by_itself: true,
            check_left: true,
            ..Default::default()
        }
    }

    /// A comment whose step failed stays on the run for Resume, beside what an
    /// earlier round left there.
    #[test]
    fn a_failed_step_leaves_what_it_was_asked() {
        let msg = crate::models::FeedbackMessage {
            review_body: "Say it shorter.".into(),
            asked: vec!["m2".into()],
            ..Default::default()
        };
        let (kind, why, at) = (Kind::Feedback, "no branch", "2030-01-02T00:00:00Z");
        let first = left_by(None, None, kind, why, Some(&msg), at);
        assert!(first.feedback.contains("Say it shorter."));
        assert_eq!((first.kind, first.scoped), (Some(kind), false));
        assert_eq!(first.asked, ["m2"]);
        // Resume says nothing new, and failing again takes nothing away.
        let resume = crate::models::FeedbackMessage::default();
        let again = left_by(None, Some(first.clone()), kind, why, Some(&resume), at);
        assert_eq!(again.feedback, first.feedback);
        assert_eq!(again.asked, first.asked);
        // Work that waits on its branch keeps its place, with both asks.
        let mut round = Round::start(kind, 1, "abc", "Name it.", false, chrono::Utc::now());
        round.wip_branch = "coderhelm-wip/x".into();
        let held = Incomplete::held(&round, "a check failed", at);
        let both = left_by(None, Some(held.clone()), kind, why, Some(&msg), at);
        assert!(both.held && both.wip_branch == held.wip_branch && both.base_sha == "abc");
        assert!(both.feedback.contains("Name it.") && both.feedback.contains("Say it shorter."));
        // The round on the record already has the comment.
        round.feedback = first.feedback.clone();
        let own = left_by(Some(&round), None, kind, why, Some(&msg), at);
        assert_eq!(own.feedback, first.feedback);
        // A look at the checks that fails leaves the held fix as it was.
        let looked = left_by(None, Some(held.clone()), Kind::ReviewFix, why, None, at);
        assert_eq!((looked.feedback, looked.kind), (held.feedback, held.kind));
    }

    /// What a round was asked for isn't done while its files aren't there.
    #[test]
    fn a_round_followed_what_it_was_asked_once_its_work_is_there() {
        assert!(Landed::Pushed { files: 1 }.followed(true));
        assert!(Landed::Nothing.followed(false));
        assert!(!Landed::Nothing.followed(true));
        assert!(!Landed::Refused("the head moved".into()).followed(true));
        assert!(!Landed::Refused("the head moved".into()).followed(false));
    }

    /// A step that closed by itself in its wrap-up window with its checks
    /// green on its last edit goes to the push gate, whether steps remain
    /// or not; cut short mid-work with steps left, a fresh step goes on.
    #[test]
    fn a_finished_step_at_its_time_goes_to_the_push_gate() {
        let done = ended(&["src/cart.ts"]);
        assert_eq!(time_up(&done), TimeUp::Gate);
        let left = Ended {
            may_continue: true,
            ..done.clone()
        };
        assert_eq!(time_up(&left), TimeUp::Gate);
        let cut = Ended {
            by_itself: false,
            ..left.clone()
        };
        assert_eq!(time_up(&cut), TimeUp::GoOn);
        // Cut short with no step left: a checked state still goes to the gate.
        let last = Ended {
            by_itself: false,
            ..done
        };
        assert_eq!(time_up(&last), TimeUp::Gate);
    }

    /// Written but unchecked: one step for the checks and the push, with
    /// no model call; once that is spent, the fix is kept and said as
    /// what it is. Nothing written is never a kept fix.
    #[test]
    fn an_unchecked_fix_gets_a_check_step_then_is_kept() {
        let unchecked = Ended {
            unchecked: true,
            ..ended(&["src/cart.ts"])
        };
        assert_eq!(time_up(&unchecked), TimeUp::Check);
        let owed = Ended {
            owed: vec!["run_checks (the repository's checks)".into()],
            check_left: false,
            ..ended(&["src/cart.ts"])
        };
        match time_up(&owed) {
            TimeUp::Keep(why) => assert!(why.contains("ran out of time before"), "{why}"),
            other => panic!("{other:?}"),
        }
        // Closed by itself with no edits: finished, found nothing to change.
        assert_eq!(time_up(&ended(&[])), TimeUp::Gate);
        let short = Ended {
            by_itself: false,
            ..ended(&[])
        };
        assert_eq!(time_up(&short), TimeUp::Nothing);
        let cut = Ended {
            by_itself: false,
            may_continue: true,
            ..ended(&[])
        };
        assert_eq!(time_up(&cut), TimeUp::GoOn);
    }

    #[test]
    fn a_push_needs_time_left_in_the_invocation() {
        let start = Instant::now();
        assert!(may_push(
            start,
            start + Duration::from_secs(run_round::BUDGET_SECS)
        ));
        assert!(!may_push(
            start,
            start + Duration::from_secs(run_round::WORKER_LIMIT_SECS - 60)
        ));
    }

    /// GitHub's hourly limit, as every place words it, is GitHub being
    /// busy: the round's work is kept, and the round waits for the reset
    /// instead of spending an attempt.
    #[test]
    fn githubs_limit_is_a_wait_that_keeps_the_rounds_work() {
        use common::github_wait::{waiting_text, Cause};
        let paused = waiting_text(Cause::RateLimit, 1_793_999_100);
        let raw = "HTTP status client error (403 Forbidden) for url \
                   (https://api.github.com/repos/acme/site/git/ref/heads/coderhelm/gh-41): API \
                   rate limit exceeded for installation ID 41.";
        for text in [paused.as_str(), raw] {
            assert_eq!(fault_of(text), Fault::GitHubBusy, "{text}");
            assert!(keeps_work(fault_of(text)));
            let plan = plan_for_fault(Kind::PlannedWork, text, after_fault_parked(true));
            assert!(!plan.clean, "the work branch is kept: {text}");
            assert!(!plan.note.contains("it met an error"), "{}", plan.note);
        }
        // The reset this process knows is the wait; without one, a minute.
        assert_eq!(
            github_wait_of(&paused, Some((Cause::RateLimit, 2_400))),
            Some((Cause::RateLimit, 2_400))
        );
        assert_eq!(
            github_wait_of(raw, None),
            Some((Cause::RateLimit, crate::clients::github::OUTAGE_WAIT_SECS))
        );
        assert_eq!(
            github_wait_of(&waiting_text(Cause::Outage, 1_793_999_100), None),
            Some((Cause::Outage, crate::clients::github::OUTAGE_WAIT_SECS))
        );
        // Any other fault is no wait, whatever is known of GitHub; a lone
        // timeout has nothing to wait out.
        let known = Some((Cause::RateLimit, 2_400));
        assert_eq!(github_wait_of("the model returned no text", known), None);
        assert_eq!(
            github_wait_of("(409 Conflict) reference update failed", known),
            None
        );
        assert_eq!(github_wait_of("operation timed out", None), None);
        // A read of GitHub that timed out has.
        let outage = Some((Cause::Outage, crate::clients::github::OUTAGE_WAIT_SECS));
        assert_eq!(read_wait_of("operation timed out", None), outage);
        assert_eq!(read_wait_of("(502 Bad Gateway) for url", None), outage);
        assert_eq!(read_wait_of("(400 Bad Request) for url", known), None);
        // Bounded: an outage is waited out MAX_WAITS times, the limit far
        // longer (a limit never ends a round inside a day).
        use common::github_wait::{MAX_LIMIT_WAITS, MAX_WAITS};
        assert!(may_wait_for_github(Cause::Outage, MAX_WAITS - 1));
        assert!(!may_wait_for_github(Cause::Outage, MAX_WAITS));
        assert!(may_wait_for_github(Cause::RateLimit, MAX_WAITS));
        assert!(!may_wait_for_github(Cause::RateLimit, MAX_LIMIT_WAITS));
        // A round the limit ended, as its record words it.
        assert!(ended_by_limit(&common::run_round::errored(
            Kind::ReviewFix,
            raw
        )));
        assert!(ended_by_limit(
            "the review fix round hit an error (HTTP status client error (403 Forbidden) for url \
             (https://api.github.com/repos/acme/site/git/ref/heads/coderhelm/gh-41))"
        ));
        assert!(!ended_by_limit(
            "the review fix round ran out of its time budget 3 times in a row"
        ));
        assert!(!ended_by_limit(
            "the review fix round hit an error (the model returned no text)"
        ));
    }

    #[test]
    fn a_rounds_changes_are_read_from_its_wip_compare() {
        let compare = serde_json::json!({"files": [
            {"filename": "src/tabs.tsx", "status": "added"},
            {"filename": "src/old.ts", "status": "removed"},
            {"filename": "src/new.ts", "status": "renamed", "previous_filename": "src/was.ts"},
            {"filename": "src/a.ts", "status": "modified"}
        ]});
        let c = changed_from_compare(&compare);
        assert_eq!(c.len(), 4);
        assert!(c[1].removed);
        assert_eq!(c[2].previous.as_deref(), Some("src/was.ts"));
        // Someone pushed to the PR meanwhile: only the same files block.
        assert!(overlap(&c, &["README.md".to_string()]).is_empty());
        assert_eq!(overlap(&c, &["src/a.ts".to_string()]), vec!["src/a.ts"]);
        assert_eq!(overlap(&c, &["src/was.ts".to_string()]), vec!["src/was.ts"]);
    }

    #[test]
    fn every_fault_inside_a_round_has_a_way_around_and_none_is_a_dead_round() {
        // The run's own errors, as GitHub returned them (names invented).
        let compare_404 = "HTTP status client error (404 Not Found) for url (https://api.github.com/repos/acme/site/compare/abc123...coderhelm-wip/coderhelm/gh-41-card-block): {\"message\":\"Not Found\"}";
        let ref_404 = "HTTP status client error (404 Not Found) for url (https://api.github.com/repos/acme/site/git/ref/heads/coderhelm-wip/coderhelm/gh-41-card-block)";
        for (error, fault, way) in [
            (compare_404, Fault::WipMissing, WayAround::ReopenWip),
            (ref_404, Fault::WipMissing, WayAround::ReopenWip),
            (
                "its changes couldn't be read (HTTP status client error (404 Not Found) for url (https://api.github.com/repos/acme/site/compare/abc...def))",
                Fault::Unreadable,
                WayAround::ReadFromTrees,
            ),
            (
                "the one commit couldn't be pushed (HTTP status client error (422 Unprocessable Entity): Update is not a fast forward)",
                Fault::PushRejected,
                WayAround::PushAgain,
            ),
            (
                "HTTP status client error (409 Conflict) for url (https://api.github.com/repos/acme/site/git/refs/heads/x)",
                Fault::PushRejected,
                WayAround::PushAgain,
            ),
            (
                "the pull request changed the same files meanwhile (package.json)",
                Fault::Clash,
                WayAround::RestartFromHead,
            ),
            (
                "HTTP status server error (502 Bad Gateway) for url (https://api.github.com/repos/acme/site/git/trees)",
                Fault::GitHubBusy,
                WayAround::WaitForGitHub,
            ),
            (
                "the sandbox build didn't start: CodeBuild AccountLimitExceededException",
                Fault::Sandbox,
                WayAround::WithoutSandbox,
            ),
            ("model reply had no content", Fault::Other, WayAround::RunAgain),
        ] {
            assert_eq!(fault_of(error), fault, "{error}");
            assert_eq!(way_around(fault), way, "{error}");
        }
        // The catch-all: a clean attempt while the round has attempts and
        // time, then one fresh invocation, then the supervisor's ending.
        assert_eq!(after_fault(1, 3, true, 0), AfterFault::RetryClean);
        assert_eq!(after_fault(2, 3, true, 0), AfterFault::RetryClean);
        assert_eq!(after_fault(3, 3, true, 0), AfterFault::Redrive);
        assert_eq!(after_fault(1, 3, false, 0), AfterFault::Redrive);
        assert_eq!(
            after_fault(3, 3, true, MAX_REDRIVES),
            AfterFault::Supervisor
        );
        let note = fault_note(
            Kind::CiFix,
            Fault::WipMissing,
            ref_404,
            &AfterFault::RetryClean,
        );
        assert!(
            note.contains("saved nothing") && note.contains("runs it again now"),
            "{note}"
        );
        assert!(!note.contains("didn't finish"), "{note}");
    }

    #[test]
    fn a_rounds_changes_are_read_from_the_trees_when_the_compare_is_refused() {
        let t = |v: &[(&str, &str)]| -> Vec<(String, String)> {
            v.iter()
                .map(|(p, s)| (p.to_string(), s.to_string()))
                .collect()
        };
        let before = t(&[
            ("package.json", "a1"),
            ("pnpm-lock.yaml", "b1"),
            ("old.ts", "c1"),
        ]);
        let after = t(&[
            ("package.json", "a1"),
            ("pnpm-lock.yaml", "b2"),
            ("new.ts", "d1"),
        ]);
        let c = changed_from_trees(&before, &after);
        let paths: Vec<(&str, bool)> = c.iter().map(|c| (c.path.as_str(), c.removed)).collect();
        assert_eq!(
            paths,
            vec![
                ("new.ts", false),
                ("old.ts", true),
                ("pnpm-lock.yaml", false)
            ]
        );
        assert!(changed_from_trees(&before, &before).is_empty());
    }

    #[test]
    fn a_round_starts_only_with_enough_of_its_budget_left() {
        let start = Instant::now();
        assert!(may_start(start, start));
        assert_eq!(secs_left(start, start), run_round::BUDGET_SECS);
        // After the review used most of the invocation, the fix round is
        // parked for a fresh one instead of being killed half way.
        let late = start + Duration::from_secs(run_round::BUDGET_SECS - 60);
        assert!(!may_start(start, late));
        let edge = start + Duration::from_secs(run_round::BUDGET_SECS - run_round::MIN_START_SECS);
        assert!(may_start(start, edge));
        // Past the deadline: nothing left, never a wrap-around.
        assert_eq!(secs_left(start, start + Duration::from_secs(5_000)), 0);
    }
}
