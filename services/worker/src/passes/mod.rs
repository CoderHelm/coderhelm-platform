use common::run_ending::EndWrite;
use common::run_status::EndedValues;
use common::run_wait::{NeedsInput, WaitingOn};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::RwLock;

/// Maximum Lambda execution time (15 min). We use this to skip expensive
/// remediation cycles when we're running low on time.
const LAMBDA_TIMEOUT_SECS: u64 = 900;
/// Minimum seconds remaining before we'll start a new implement cycle.
const MIN_TIME_FOR_REMEDIATION_SECS: u64 = 240; // 4 minutes

/// Before opening the pull request, at least this much of the step must be
/// left (conflict resolution and the description are model calls); with
/// less, the run continues in a fresh step at the pull request.
const MIN_TIME_FOR_PR_SECS: u64 = 150;
/// Least time left in a step for the coder to start in it (it stops 150s
/// before the end): less, and it starts in a fresh step instead.
const MIN_TIME_FOR_IMPLEMENT_SECS: u64 = 480;
// Past the PR buffer and the coder's wrap-up window, with minutes to build.
const _: () = assert!(MIN_TIME_FOR_IMPLEMENT_SECS >= 150 + 120 + 180);

/// The pass the checks on the open pull request run under.
pub(crate) const PASS_CHECKS: &str = "review";
/// The run field that says whether the plan it codes has a person's yes
/// ([`PlanYes`]).
const PLAN_YES: &str = "plan_yes";
/// The run field with the branch whose code the run's plan was made on top
/// of, kept with the plan as [`PLAN_YES`] is.
const PLAN_ON: &str = "plan_on_branch";

/// The yes a run's plan has. It is kept with the plan: a run that takes up an
/// earlier run's plan takes this up as well ([`PlanYes::taken_up`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PlanYes {
    /// Nothing was said: nobody asked to see it, or the run is older than
    /// this field.
    Unsaid,
    /// A person said yes to this plan.
    Given,
    /// This plan waits for a yes, whatever was said to an earlier one.
    Waits,
    /// The same, made because the plan the yes was to is gone.
    Gone,
    /// The same, made because a person's message changes what the approved
    /// plan builds.
    Changed,
}

impl PlanYes {
    fn parse(kept: &str) -> PlanYes {
        match kept {
            "given" => PlanYes::Given,
            "waits" => PlanYes::Waits,
            "gone" => PlanYes::Gone,
            "changed" => PlanYes::Changed,
            _ => PlanYes::Unsaid,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            PlanYes::Unsaid => "",
            PlanYes::Given => "given",
            PlanYes::Waits => "waits",
            PlanYes::Gone => "gone",
            PlanYes::Changed => "changed",
        }
    }

    fn waits(self) -> bool {
        matches!(self, PlanYes::Waits | PlanYes::Gone | PlanYes::Changed)
    }

    /// What a run that takes up the plan of a run with `self` starts from.
    /// `yes`: a person said yes to that very plan, with this run's message or
    /// on that run's own question. `before`: the ticket has a yes at all,
    /// which counts only where the earlier run says nothing of its own.
    fn taken_up(self, yes: bool, before: bool) -> PlanYes {
        match self {
            _ if yes => PlanYes::Given,
            PlanYes::Given => PlanYes::Given,
            PlanYes::Waits | PlanYes::Gone | PlanYes::Changed => PlanYes::Waits,
            PlanYes::Unsaid if before => PlanYes::Given,
            PlanYes::Unsaid => PlanYes::Unsaid,
        }
    }

    async fn of_run(state: &WorkerState, team: &str, run: &str) -> Result<PlanYes, String> {
        let kept = local_run::land::read_text(state, team, run, PLAN_YES).await?;
        Ok(PlanYes::parse(&kept))
    }

    /// Whether `run`'s own question about its plan was answered with a yes.
    async fn answered(state: &WorkerState, team: &str, run: &str) -> Result<bool, String> {
        let field = common::run_questions::FIELD_ANSWERS;
        let kept = local_run::land::read_text(state, team, run, field).await?;
        let given: Vec<common::run_questions::Answer> =
            serde_json::from_str(&kept).unwrap_or_default();
        Ok(common::foryou::plan_approved(&given))
    }

    async fn keep(self, state: &WorkerState, team: &str, run: &str) -> Result<(), String> {
        let sets = [(PLAN_YES, attr_s(self.as_str()))];
        local_run::tables(state).set_run(team, run, &sets).await
    }
}

/// Other repos of the same owner that an agent tried to read or edit, by the
/// paths it passed (`owner/other-repo/path/to/file`): a sign the ticket's
/// files live in a repo other than the one the run is in.
fn repos_reached_for(log: &[serde_json::Value], owner: &str, repo: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let prefix = format!("{owner}/");
    let mut visit = |v: &serde_json::Value| {
        if let Some(blocks) = v["content"].as_array() {
            for b in blocks {
                if b["type"] != "tool_use" {
                    continue;
                }
                let name = b["name"].as_str().unwrap_or("");
                if !matches!(
                    name,
                    "read_file" | "read_file_lines" | "edit_file" | "write_file"
                ) {
                    continue;
                }
                let Some(path) = b["input"]["path"].as_str() else {
                    continue;
                };
                let Some(rest) = path.strip_prefix(&prefix) else {
                    continue;
                };
                let Some((other, file)) = rest.split_once('/') else {
                    continue;
                };
                if other != repo && !other.is_empty() && !file.is_empty() {
                    let full = format!("{owner}/{other}");
                    if !out.contains(&full) {
                        out.push(full);
                    }
                }
            }
        }
    };
    log.iter().for_each(&mut visit);
    out
}

/// The agent-loop error emitted when the step budget is exhausted
/// (anthropic.rs: "Reached the maximum number of steps (N) without finishing").
/// This means "needs more turns", NOT a real failure — treated like the
/// wall-clock timeout and auto-continued rather than stopped with a
/// half-finished draft. Substring match is the same error-classification idiom as
/// the `cancelled by user` check. Coupled to the message in
/// `agent::anthropic::converse_tool_loop`.
fn is_budget_exhausted(err_msg: &str) -> bool {
    err_msg.contains("maximum number of steps")
}

/// Sends a ticket run again after a transient model error, keeping its
/// run_id, per [`common::model_retry::requeue_delay`]. False once the policy
/// is spent or the queue is missing (the run then fails as before).
async fn requeue_after_model_error(state: &WorkerState, msg: &TicketMessage, run_id: &str) -> bool {
    let Some(delay) = common::model_retry::requeue_delay(msg.model_retries) else {
        return false;
    };
    if state.config.ticket_queue_url.is_empty() {
        return false;
    }
    let mut next = msg.clone();
    next.model_retries = msg.model_retries + 1;
    next.continuation_run_id = Some(run_id.to_string());
    let Ok(body) = serde_json::to_string(&crate::models::WorkerMessage::Ticket(next)) else {
        return false;
    };
    match state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(body)
        .delay_seconds(delay as i32)
        .send()
        .await
    {
        Ok(_) => {
            warn!(
                run_id,
                retry = msg.model_retries + 1,
                delay,
                "model_error_requeued: run sent again after a transient model error"
            );
            true
        }
        Err(e) => {
            warn!(run_id, error = %e, "Could not requeue the run after a model error");
            false
        }
    }
}

/// Sends this ticket message again after `delay` seconds (at most one SQS
/// delay).
async fn send_ticket_after(state: &WorkerState, msg: &TicketMessage, delay: u64) -> bool {
    if state.config.ticket_queue_url.is_empty() {
        return false;
    }
    let Ok(body) = serde_json::to_string(&crate::models::WorkerMessage::Ticket(msg.clone())) else {
        return false;
    };
    match state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(body)
        .delay_seconds(delay.min(common::github_wait::MAX_HOP_SECS) as i32)
        .send()
        .await
    {
        Ok(_) => true,
        Err(e) => {
            warn!(error = %e, "Could not send the ticket message on");
            false
        }
    }
}

/// Said on a ticket whose runs couldn't be read, time after time.
pub(crate) const RUNS_UNREAD: &str = "CoderHelm couldn't check whether somebody is working on this \
    ticket's run, so it didn't start a new one. Nothing was changed. Start it again in a few minutes.";

/// Whether a person has a run of this ticket couldn't be read, so none
/// starts now: the message is sent again a few times
/// ([`common::model_retry::requeue_delay`]). False once the last one was
/// tried: the run ends then ([`RUNS_UNREAD`]).
async fn starts_once_read(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    why: &str,
) -> bool {
    let Some(delay) = common::model_retry::requeue_delay(msg.model_retries) else {
        error!(run_id, ticket_id = %msg.ticket_id, why, "Not started: who has the ticket's runs was never read");
        return false;
    };
    let mut next = msg.clone();
    next.model_retries += 1;
    if send_ticket_after(state, &next, delay).await {
        warn!(run_id, ticket_id = %msg.ticket_id, why, delay, "Who has the ticket's runs wasn't read: it starts later");
        return true;
    }
    let e = comes_back::NotKept::new(format!("who has the ticket's runs wasn't read ({why})"));
    warn!(run_id, error = %e, "This ticket's message comes again");
    true
}

/// The GitHub wait a run's error calls for, if any: the error is GitHub
/// refusing for a while (its rate limit, a 5xx, no answer), or GitHub is
/// refusing this installation right now and the error came from a read or
/// write that failed under it. A stop by a person, the policy or the run
/// guard is never a wait.
pub(crate) fn github_pause_of(
    e: &(dyn std::error::Error + Send + Sync + 'static),
    installation_id: u64,
) -> Option<crate::clients::github::GitHubPaused> {
    use crate::clients::github::{outside_for, outside_wait, GitHubPaused};
    if let Some((cause, wait)) = outside_wait(e) {
        return Some(GitHubPaused::after(cause, wait));
    }
    let stopped = e
        .downcast_ref::<common::agent_policy::AgentStopped>()
        .is_some()
        || e.downcast_ref::<run_guard::LoopStopped>().is_some()
        || e.downcast_ref::<stack::Refused>().is_some()
        || is_budget_exhausted(&e.to_string())
        || e.to_string().contains("cancelled by user")
        || common::local_runs::move_run::is_moved(&e.to_string());
    if stopped {
        return None;
    }
    outside_for(installation_id).map(|(cause, secs)| GitHubPaused::after(cause, secs))
}

/// Says on the run page that the run waits for GitHub (`text`, from
/// `common::github_wait::waiting_text`): the `github_wait` line and a note.
pub(crate) async fn note_github_wait(state: &WorkerState, team_id: &str, run_id: &str, text: &str) {
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET github_wait = :w")
        .condition_expression(format!(
            "attribute_exists(run_id) AND {}",
            common::run_status::not_ended("#s")
        ))
        .expression_attribute_names("#s", "status")
        .ended_values()
        .expression_attribute_values(":w", attr_s(text))
        .send()
        .await;
    add_progress_note(state, team_id, run_id, text).await;
}

/// The wait is over: the run page stops saying it waits for GitHub.
pub(crate) async fn clear_github_wait(state: &WorkerState, team_id: &str, run_id: &str) {
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("REMOVE github_wait")
        .condition_expression("attribute_exists(github_wait)")
        .send()
        .await;
}

/// The message that carries a run's wait for GitHub, and its first SQS
/// delay: the same run (its run_id and step), one more wait, the pass it was
/// in. None once the run has taken every wait it may
/// (`common::github_wait::may_wait`).
pub(crate) fn github_wait_message(
    msg: &TicketMessage,
    run_id: &str,
    paused: &crate::clients::github::GitHubPaused,
    pass: &str,
    now: u64,
) -> Option<(TicketMessage, u64)> {
    if !common::github_wait::may_wait(paused.cause, msg.github_wait.waits) {
        return None;
    }
    // GitHub's reset, and never sooner than the pace of a limit that keeps
    // answering "in a minute".
    let until = paused
        .until
        .max(now + common::github_wait::paced(paused.cause, 1, msg.github_wait.waits));
    let paused = &crate::clients::github::GitHubPaused {
        cause: paused.cause,
        until,
    };
    let mut next = msg.clone();
    next.continuation_run_id = Some(run_id.to_string());
    next.github_wait = Box::new(common::github_wait::GitHubWait {
        until: paused.until,
        waits: msg.github_wait.waits + 1,
        pass: pass.to_string(),
        cause: paused.cause,
        looks: msg.github_wait.looks,
    });
    // At least a moment, even for a reset that already passed.
    let first = common::github_wait::hop(paused.until, now)
        .unwrap_or(common::github_wait::RESET_SLACK_SECS + 1);
    Some((next, first))
}

/// What a run's wait for GitHub came to.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum GitHubWaited {
    /// No wait: the error wasn't GitHub's.
    No,
    /// The run waits; its next message is queued.
    Queued,
    /// GitHub's, but the run can't wait (every wait taken, or the queue
    /// refused): it stops with this reason, which names GitHub.
    Stopped(String),
}

/// The run waits for GitHub: its next message is queued for GitHub's reset,
/// the run page says so, and this step's tokens are recorded. The wait adds
/// no step, no pass and no worked time; the step's checkpoint, the plan and
/// the branch are what the run goes on from.
async fn wait_for_github(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    paused: &crate::clients::github::GitHubPaused,
    usage: &mut TokenUsage,
) -> GitHubWaited {
    let current = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("current_pass")
        .send()
        .await
        .ok()
        .and_then(|o| {
            o.item()
                .and_then(|i| i.get("current_pass").and_then(|v| v.as_s().ok()).cloned())
        })
        .unwrap_or_default();
    let now = chrono::Utc::now().timestamp().max(0) as u64;
    let Some((next, first)) = github_wait_message(msg, run_id, paused, &current, now) else {
        return GitHubWaited::Stopped(common::github_wait::gave_up_reason(
            paused.cause,
            msg.github_wait.waits,
        ));
    };
    if !send_ticket_after(state, &next, first).await {
        return GitHubWaited::Stopped(format!(
            "{}, but the run couldn't be queued to wait. Nothing was wrong with the work, which \
             is kept on the branch: Retry goes on from it.",
            common::github_wait::waiting_text(paused.cause, paused.until)
                .split(';')
                .next()
                .unwrap_or("Waiting for GitHub")
        ));
    }
    let text = common::github_wait::waiting_text(paused.cause, paused.until);
    warn!(
        run_id,
        until = paused.until,
        waits = next.github_wait.waits,
        cause = ?paused.cause,
        "github_wait: the run waits for GitHub and goes on by itself"
    );
    let delta = usage.unrecorded();
    let wrote = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(
            "SET github_wait = :w, updated_at = :t, \
             tokens_in = if_not_exists(tokens_in, :uzero) + :ti, tokens_out = if_not_exists(tokens_out, :uzero) + :to, \
             cache_read_tokens = if_not_exists(cache_read_tokens, :uzero) + :crt, cache_write_tokens = if_not_exists(cache_write_tokens, :uzero) + :cwt, \
             cost_usd = if_not_exists(cost_usd, :uzero) + :c",
        )
        .expression_attribute_names("#s", "status")
        .condition_expression(common::run_status::not_ended("#s"))
        .ended_values()
        .usage_values(&delta)
        .expression_attribute_values(":w", attr_s(&text))
        .expression_attribute_values(":t", attr_s(&chrono::Utc::now().to_rfc3339()))
        .send()
        .await
        .is_ok();
    if wrote {
        usage.mark_recorded(&delta);
    }
    add_progress_note(state, &msg.team_id, run_id, &text).await;
    // Last write: the stuck-run sweep reads a queued time after the last
    // update as "a step is waiting", not stuck. The step number is the same:
    // a wait is not a step.
    steps::mark_queued(
        state,
        &msg.team_id,
        run_id,
        steps::step_number(msg.continuation),
    )
    .await;
    GitHubWaited::Queued
}

/// Parks a run GitHub can't be reached for, at the step it is in. The same
/// run and step come back after a wait (`common::github_wait::look`: no
/// sooner than the token broker is asked again, at most one SQS delay), and
/// before any step starts the run asks whether GitHub can be reached again
/// (`orchestrate_ticket`): still unreachable, it is parked again; reachable,
/// it goes on with the pass it was in. The run page says so, and the record
/// keeps the continuation.
///
/// A look is not a step, a pass, worked time or a wait for a reset: it adds
/// nothing to the run's progress guard, its ceiling or its GitHub waits.
/// False when the run couldn't be parked (no queue, the queue refused it,
/// or it looked `common::github_wait::MAX_LOOKS` times).
pub(crate) async fn park_unreachable(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    why: &str,
) -> bool {
    let clock = chrono::Utc::now();
    let now = clock.timestamp().max(0) as u64;
    let current = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("current_pass")
        .send()
        .await
        .ok()
        .and_then(|o| {
            o.item()
                .and_then(|i| i.get("current_pass").and_then(|v| v.as_s().ok()).cloned())
        })
        .unwrap_or_default();
    // Never before the broker is asked again: a look inside its hold would
    // only read the held error back.
    let retry_in = recover::retry_not_before(
        common::hybrid::client::token_backoff_at(msg.installation_id, clock.timestamp()).as_ref(),
        clock.timestamp(),
    ) as u64;
    let Some(wait) = common::github_wait::look(&msg.github_wait, &current, retry_in, now) else {
        return false;
    };
    let first_look = msg.github_wait.looks == 0;
    let delay = wait.until.saturating_sub(now);
    let next = look_message(msg, run_id, wait);
    if !send_ticket_after(state, &next, delay).await {
        return false;
    }
    let line = run_guard::unreachable_line(why, 0);
    // The page's line, and the record touched: a parked run is a live one
    // to whatever reads how long ago it last moved.
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET github_wait = :w, updated_at = :t")
        .condition_expression(format!(
            "attribute_exists(run_id) AND {}",
            common::run_status::not_ended("#s")
        ))
        .expression_attribute_names("#s", "status")
        .ended_values()
        .expression_attribute_values(":w", attr_s(&line))
        .expression_attribute_values(":t", attr_s(&clock.to_rfc3339()))
        .send()
        .await;
    if first_look {
        recover::keep_resume_message(state, msg, run_id).await;
        add_progress_note(state, &msg.team_id, run_id, &line).await;
    }
    info!(
        run_id,
        looks = next.github_wait.looks,
        delay,
        "GitHub can't be reached: the run is parked and looks again"
    );
    // Last write: the stuck-run sweep reads a queued time after the last
    // update as "a step is waiting". The step number is the same: a look
    // is not a step.
    steps::mark_queued(
        state,
        &msg.team_id,
        run_id,
        steps::step_number(msg.continuation),
    )
    .await;
    true
}

/// The message that carries a parked run's next look ([`park_unreachable`]):
/// the same run and step, carrying the look's wait. It is read as the same
/// run (`TicketMessage::same_run`) whatever step the run was parked in, its
/// first included: read as a new ticket, a look was dropped as a duplicate
/// of the run it belongs to, and the run was left running with nothing to
/// go on with.
pub(crate) fn look_message(
    msg: &TicketMessage,
    run_id: &str,
    wait: common::github_wait::GitHubWait,
) -> TicketMessage {
    let mut next = msg.clone();
    next.continuation_run_id = Some(run_id.to_string());
    *next.github_wait = wait;
    next
}

/// What asking for the next step came to.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Handoff {
    /// The next step is queued.
    Continued,
    /// No next step, and why (no work committed, the team's usage limit,
    /// the runaway ceiling, or the queue refused it).
    Stopped(String),
}

impl Handoff {
    fn continued(&self) -> bool {
        matches!(self, Handoff::Continued)
    }
}

/// Continue a run in a fresh step (its own invocation, its own time) from
/// the work already committed to its branch: a NEW queue message for the
/// same run_id, one step on, so every step starts with a receive count of 1
/// (never a retry of this message, never a timeout redelivery). The run
/// keeps going as long as its steps make progress (checked when the next
/// step starts, see `steps`); only the team's usage limit, a person
/// cancelling and the runaway ceiling stop it here. `why` is what the run
/// page reads ("... continuing in step N").
#[allow(clippy::too_many_arguments)]
async fn try_auto_continue(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    checkpoint: &Option<(String, String, u8)>,
    continuable_passes: &[&str],
    planning: bool,
    why: &str,
    // Why the next step is asked for: the run's own work, a step it asks
    // for by design, or a retry after an error that passes by itself. Only
    // its own work counts against its progress (`run_guard::NextStep`).
    step: run_guard::NextStep,
) -> Handoff {
    // Gate on the checkpoint's pass IDENTITY, not just on there being a branch.
    // The wall-clock-timeout arm passes the broad set (any late pass with work
    // committed is worth resuming); the step-budget arm passes only
    // ["implement_started"] so a step-limit raised by some OTHER pass sharing the
    // agent loop (security/test) can never resume from a stale implement
    // checkpoint. Callers own this invariant; don't widen it here.
    // Planning commits nothing, so it continues from its own state on the
    // checkpoint instead (`planning`: the run is at `steps::Gate::Plan`).
    let has_partial = planning
        || matches!(checkpoint, Some((lp, br, _))
        if !br.is_empty() && continuable_passes.contains(&lp.as_str()));
    if !has_partial {
        return Handoff::Stopped("no work is committed to continue from".into());
    }
    if state.config.ticket_queue_url.is_empty() {
        return Handoff::Stopped("no queue to continue on".into());
    }
    // A run that comes to the cloud waits for the limit at its step's start.
    if step != run_guard::NextStep::Moved {
        if let Some(reason) = over_limit(state, &msg.team_id, run_id).await {
            return Handoff::Stopped(reason);
        }
    }
    if !steps::under_ceiling(msg.continuation) {
        return Handoff::Stopped(format!(
            "the run reached the safety ceiling of {} steps",
            steps::MAX_RUN_STEPS
        ));
    }
    let scope = format!("{}/{}", msg.repo_owner, msg.repo_name);
    if let Some(reason) =
        run_guard::on_continuation(state, &msg.team_id, run_id, &scope, step).await
    {
        return Handoff::Stopped(reason);
    }
    let now_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;
    let first_ms = if msg.first_attempt_ms > 0 {
        msg.first_attempt_ms
    } else {
        now_ms
    };
    let next = steps::next_message(msg, run_id, first_ms);
    let next_step = steps::step_number(next.continuation);
    let body = match serde_json::to_string(&crate::models::WorkerMessage::Ticket(next)) {
        Ok(b) => b,
        Err(e) => {
            warn!(run_id, error = %e, "Continuation serialize failed");
            return Handoff::Stopped(format!("the next step couldn't be written ({e})"));
        }
    };
    match state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(body)
        .delay_seconds(steps::STEP_DELAY_SECS.max(msg.retry_after_secs.min(900) as i32))
        .send()
        .await
    {
        Ok(_) => {
            info!(run_id, next_step, "Continuing in a fresh step");
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &format!("{why}: continuing in step {next_step} with its own time budget"),
            )
            .await;
            // Last write to the run in this step: the sweep reads a queued
            // time after the last update as "a step is waiting".
            steps::mark_queued(state, &msg.team_id, run_id, next_step).await;
            Handoff::Continued
        }
        Err(e) => {
            warn!(run_id, error = %e, "Continuation enqueue failed");
            Handoff::Stopped(format!("the next step couldn't be queued ({e})"))
        }
    }
}

/// Sends the run's next step (the same run, its own triage, plan and
/// checkpoint) after `delay_secs`, from wherever the run stands, within
/// [`try_auto_continue`]'s ceilings: the team's usage, the step ceiling and
/// the run guard.
pub(crate) async fn send_next_step(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    why: &str,
    step: run_guard::NextStep,
    delay_secs: i32,
) -> Handoff {
    let mut m = msg.clone();
    m.retry_after_secs = delay_secs.max(0) as u32;
    try_auto_continue(state, &m, run_id, &None, &[], true, why, step).await
}

/// The cap on how many times the automated post-PR loops (CI-fix,
/// review-fix, feedback) push a fix to a PR. Past it, rounds go on only
/// while they make progress, up to twice it (`claim_auto_fix_round`,
/// `supervisor::next_round`); then the run ends with what fails and why. This is the backstop for thrash that (a) mutating-error
/// stall detection can't catch (each cycle emits different errors, so the
/// signature never repeats) and (b) a dropped resume ("run already running")
/// lets bypass the per-cycle counter while the uncapped feedback loop keeps
/// pushing. Durable on the run record so it survives every Lambda invocation and
/// is shared across all three loops. High enough for a PR that legitimately
/// iterates across several distinct CI stages (lint → types → tests → a review
/// round), low enough to stop an hour-long churn fast (the real incident ran 16+
/// cycles). Human-driven feedback is NOT gated by this (see feedback.rs).
pub(crate) const MAX_AUTO_FIX_PUSHES: u32 = 8;

/// Atomically claim one automated-fix slot for the run: increment the durable
/// counter IFF it is still under MAX_AUTO_FIX_PUSHES — the check and the
/// increment are ONE conditional write, so concurrent invocations (feedback is
/// unserialized: several webhooks for one run can run at once) can never
/// overshoot the cap. Returns true if a slot was claimed (proceed with the fix),
/// false if the budget is spent (no round). Fails CLOSED: a
/// non-ConditionalCheckFailed error also returns false, because the feedback
/// path has NO other cap (no per-cycle counter, no wall-clock) and failing open
/// there would resurrect the exact unbounded churn this prevents. A transient
/// DynamoDB blip therefore skips a round — strictly safer than thrash.
pub(crate) async fn claim_auto_fix_slot(state: &WorkerState, team_id: &str, run_id: &str) -> bool {
    claim_auto_fix_slot_upto(state, team_id, run_id, MAX_AUTO_FIX_PUSHES).await
}

/// [`claim_auto_fix_slot`] up to `max` pushes: a caller that already
/// decided, by the supervisor's rule, that rounds past the cap make progress
/// claims up to [`supervisor::ceiling`].
pub(crate) async fn claim_auto_fix_slot_upto(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    max: u32,
) -> bool {
    match state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("ADD auto_fix_pushes :one")
        .condition_expression("attribute_not_exists(auto_fix_pushes) OR auto_fix_pushes < :max")
        .expression_attribute_values(":one", attr_n(1))
        .expression_attribute_values(":max", attr_n(u64::from(max)))
        .send()
        .await
    {
        Ok(_) => true,
        Err(e) => {
            if !format!("{e:?}").contains("ConditionalCheckFailed") {
                warn!(run_id, error = %e, "auto-fix slot claim errored — failing closed (no round)");
            }
            false
        }
    }
}

/// What the supervisor's rule gives a CI fix round outside the run's own CI
/// loop (the CI-only rounds on a finished run's pull request, an E2E
/// failure sent back to the run).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AutoFix {
    /// Take the round, with this rung's approach.
    Round(supervisor::Rung),
    /// The rounds are over (`supervisor::RoundStep::End`): the run ends with
    /// what fails and why.
    End(String),
    /// Another invocation is taking a round now, or the record couldn't be
    /// read: no round from this one, and nothing ends.
    Busy,
}

/// The supervisor's rule for the next CI fix round after the run's own CI
/// loop: `rounds` pushes taken, `before` the checks failing at the last
/// round, `failing` those failing now, `stalled` rounds in a row without
/// progress, `spent` the run's spend.
pub(crate) fn auto_fix_step(
    rounds: u32,
    before: &[String],
    failing: &[String],
    stalled: u32,
    spent: f64,
) -> supervisor::RoundStep {
    supervisor::next_round(&supervisor::RoundFacts {
        rounds,
        cap: MAX_AUTO_FIX_PUSHES,
        progressed: supervisor::ci_progress(before, failing),
        stalled,
        core: true,
        spent_usd: spent,
        cap_usd: run_ceiling::MAX_RUN_SPEND_USD,
    })
}

/// Claims a CI fix round by the supervisor's rule (`supervisor::next_round`
/// over the run's automatic pushes, `MAX_AUTO_FIX_PUSHES` as the cap):
/// rounds go on while checks that were red turn green (`failing` is what
/// fails now, compared with what failed at the last round), up to twice the
/// cap and below the run's spend ceiling, and a round without progress
/// climbs the ladder. The read and the write are one compare-and-set on the
/// push count, so concurrent invocations can't both take the same round.
pub(crate) async fn claim_auto_fix_round(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    failing: &[String],
) -> AutoFix {
    let spent = run_ceiling::load(state, team_id, run_id)
        .await
        .map(|t| t.spend_usd)
        .unwrap_or(0.0);
    for _ in 0..2 {
        let item = match state
            .dynamo
            .get_item()
            .table_name(&state.config.runs_table_name)
            .key("team_id", attr_s(team_id))
            .key("run_id", attr_s(run_id))
            .projection_expression("auto_fix_pushes, auto_fix_failing, auto_fix_stalled")
            .consistent_read(true)
            .send()
            .await
        {
            Ok(o) => o.item.unwrap_or_default(),
            Err(e) => {
                warn!(run_id, error = %e, "Could not read the run's fix rounds — no round now");
                return AutoFix::Busy;
            }
        };
        let n = |k: &str| {
            item.get(k)
                .and_then(|v| v.as_n().ok())
                .and_then(|v| v.parse::<u32>().ok())
                .unwrap_or(0)
        };
        let rounds = n("auto_fix_pushes");
        let before: Vec<String> = item
            .get("auto_fix_failing")
            .and_then(|v| v.as_s().ok())
            .and_then(|s| serde_json::from_str(s).ok())
            .unwrap_or_default();
        let step = auto_fix_step(rounds, &before, failing, n("auto_fix_stalled"), spent);
        let (rung, stalled) = match step {
            supervisor::RoundStep::End { why } => return AutoFix::End(why),
            supervisor::RoundStep::Round { rung, stalled } => (rung, stalled),
        };
        let seen = if rounds == 0 {
            "(attribute_not_exists(auto_fix_pushes) OR auto_fix_pushes = :seen)"
        } else {
            "auto_fix_pushes = :seen"
        };
        let wrote = state
            .dynamo
            .update_item()
            .table_name(&state.config.runs_table_name)
            .key("team_id", attr_s(team_id))
            .key("run_id", attr_s(run_id))
            .update_expression(
                "SET auto_fix_failing = :f, auto_fix_stalled = :s ADD auto_fix_pushes :one",
            )
            .condition_expression(seen)
            .expression_attribute_values(
                ":f",
                attr_s(&serde_json::to_string(failing).unwrap_or_default()),
            )
            .expression_attribute_values(":s", attr_n(u64::from(stalled)))
            .expression_attribute_values(":one", attr_n(1))
            .expression_attribute_values(":seen", attr_n(u64::from(rounds)))
            .send()
            .await;
        match wrote {
            Ok(_) => return AutoFix::Round(rung),
            Err(e) if format!("{e:?}").contains("ConditionalCheckFailed") => continue,
            Err(e) => {
                warn!(run_id, error = %e, "Could not claim a fix round — no round now");
                return AutoFix::Busy;
            }
        }
    }
    AutoFix::Busy
}

/// TTL for the per-run WRITER slot, in seconds. Slightly past the 960s
/// stale-run reset so a crashed holder never blocks a post-reset retry for
/// more than ~1 minute after the reset fires.
pub(crate) const RUN_WRITER_TTL_SECS: i64 = 1020;

/// Acquire the run's exclusive WRITER slot. Feedback and resume both write the
/// same PR branch; resume serializes against other resumes via the status
/// claim, but feedback historically took NO claim at all — so a feedback pass
/// and a resume pass could interleave writes on one branch and clobber each
/// other (and force-squash under a broken single-writer assumption). This slot
/// makes "I am the only platform writer on this run's branch" explicit: one
/// conditional write, re-entrant for the same holder, self-expiring via TTL so
/// a crashed holder can't wedge the run. Returns true when the slot is held.
pub(crate) async fn acquire_run_writer_slot(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    holder: &str,
) -> bool {
    let now = chrono::Utc::now().timestamp();
    let until = now + RUN_WRITER_TTL_SECS;
    match state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET writer_until = :until, writer_holder = :h")
        .condition_expression(
            "attribute_not_exists(writer_until) OR writer_until < :now OR writer_holder = :h",
        )
        .expression_attribute_values(":until", attr_n(until as u64))
        .expression_attribute_values(":now", attr_n(now as u64))
        .expression_attribute_values(":h", attr_s(holder))
        .send()
        .await
    {
        Ok(_) => true,
        Err(e) => {
            if !format!("{e:?}").contains("ConditionalCheckFailed") {
                warn!(run_id, error = %e, "writer-slot acquire errored — treating as busy");
            }
            false
        }
    }
}

/// RAII handle for the writer slot: releases on drop (any exit path,
/// including `?` errors), with the TTL as the backstop for hard crashes.
pub(crate) struct RunWriterGuard {
    dynamo: aws_sdk_dynamodb::Client,
    table: String,
    team_id: String,
    run_id: String,
    holder: String,
}

impl Drop for RunWriterGuard {
    fn drop(&mut self) {
        let dynamo = self.dynamo.clone();
        let table = self.table.clone();
        let team_id = self.team_id.clone();
        let run_id = self.run_id.clone();
        let holder = self.holder.clone();
        // Release only OUR slot (holder-guarded) so a late release can never
        // steal a successor's slot.
        let release = async move {
            let _ = dynamo
                .update_item()
                .table_name(&table)
                .key("team_id", attr_s(&team_id))
                .key("run_id", attr_s(&run_id))
                .update_expression("SET writer_until = :zero")
                .condition_expression("writer_holder = :h")
                .expression_attribute_values(":zero", attr_n(0))
                .expression_attribute_values(":h", attr_s(&holder))
                .send()
                .await;
        };
        // Drive the release to completion SYNCHRONOUSLY. A bare tokio::spawn
        // here is unreliable on Lambda: the execution environment freezes the
        // instant the handler future resolves, so a detached release task
        // typically never runs and the slot then sits until its TTL (~17 min),
        // stalling the next writer on the run. `#[tokio::main]` gives a
        // multi-thread runtime, so block_in_place lets us block this worker on
        // the release (without wedging the scheduler) so it lands before we
        // return. Falls back to spawn only if dropped outside a runtime
        // (best-effort; TTL still backstops).
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => tokio::task::block_in_place(move || handle.block_on(release)),
            Err(_) => {
                tokio::spawn(release);
            }
        }
    }
}

/// Acquire the writer slot and wrap it in a self-releasing guard.
pub(crate) async fn acquire_run_writer_guard(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    holder: &str,
) -> Option<RunWriterGuard> {
    if acquire_run_writer_slot(state, team_id, run_id, holder).await {
        Some(RunWriterGuard {
            dynamo: state.dynamo.clone(),
            table: state.config.runs_table_name.clone(),
            team_id: team_id.to_string(),
            run_id: run_id.to_string(),
            holder: holder.to_string(),
        })
    } else {
        None
    }
}

#[cfg(test)]
mod continuation_tests {
    use super::is_budget_exhausted;

    #[test]
    fn budget_exhausted_classifies_step_limit() {
        // The exact message agent::anthropic emits when the step budget is hit.
        assert!(is_budget_exhausted(
            "Reached the maximum number of steps (60) without finishing. \
             The issue may need more detail or a narrower scope."
        ));
        // Genuine failures must NOT be treated as continuable.
        assert!(!is_budget_exhausted(
            "not_found_error: model does not exist"
        ));
        assert!(!is_budget_exhausted("cancelled by user"));
        assert!(!is_budget_exhausted("GitHub API 404: issue not found"));
    }

    /// A run's error is a wait for GitHub when GitHub refused it for a
    /// while, or when GitHub refuses the installation right now; a stop by
    /// the guard, a person or the step budget never is.
    #[test]
    fn a_run_error_is_a_wait_for_github_only_when_github_refused() {
        use super::{github_pause_of, github_wait_message, GitHubWaited};
        use crate::clients::github::{mark_limited, GitHubPaused};
        use common::github_wait::{Cause, MAX_WAITS};
        let limited: Box<dyn std::error::Error + Send + Sync> =
            "HTTP status client error (403 Forbidden) for url \
             (https://api.github.com/repos/o/r/compare/main...x): API rate limit exceeded"
                .into();
        let p = github_pause_of(&*limited, 888_000_001).expect("a wait");
        assert_eq!(p.cause, Cause::RateLimit);
        let real: Box<dyn std::error::Error + Send + Sync> =
            "No files modified in o/r, and its plan names no file to change.".into();
        assert_eq!(github_pause_of(&*real, 888_000_002), None);
        // Any failure while GitHub refuses this installation is read as that.
        let now = chrono::Utc::now().timestamp() as u64;
        mark_limited(888_000_003, now + 1_200);
        let under = github_pause_of(&*real, 888_000_003).expect("GitHub is refusing");
        assert!(under.until >= now + 1_200);
        // Never a stop that isn't GitHub's.
        let stopped: Box<dyn std::error::Error + Send + Sync> =
            Box::new(super::run_guard::LoopStopped("handed to you".into()));
        assert_eq!(github_pause_of(&*stopped, 888_000_003), None);
        let steps: Box<dyn std::error::Error + Send + Sync> =
            "Reached the maximum number of steps (60) without finishing.".into();
        assert_eq!(github_pause_of(&*steps, 888_000_003), None);

        // The wait's message is the same run and step; the waits are bounded.
        let mut msg = crate::models::TicketMessage {
            team_id: "T".into(),
            ..Default::default()
        };
        let paused = GitHubPaused {
            cause: Cause::RateLimit,
            until: 10_000,
        };
        let (next, hop) = github_wait_message(&msg, "R", &paused, "implement", 9_000).unwrap();
        assert_eq!(hop, 900);
        assert_eq!(next.continuation, 0);
        assert_eq!(next.continuation_run_id.as_deref(), Some("R"));
        assert!(
            next.same_run(),
            "the first wait of a first step is the same run"
        );
        // A reset already past still goes on after a moment, never at once.
        let (_, hop) = github_wait_message(&msg, "R", &paused, "implement", 10_500).unwrap();
        assert!(hop > 0);
        // An outage is waited out MAX_WAITS times; the rate limit far
        // longer, and never sooner than its pace.
        msg.github_wait.waits = MAX_WAITS;
        let outage = GitHubPaused {
            cause: Cause::Outage,
            until: 10_000,
        };
        assert!(github_wait_message(&msg, "R", &outage, "implement", 9_000).is_none());
        let (next, _) = github_wait_message(&msg, "R", &paused, "implement", 9_990).unwrap();
        assert_eq!(
            next.github_wait.until,
            9_990 + 900,
            "paced, not ten seconds"
        );
        msg.github_wait.waits = common::github_wait::MAX_LIMIT_WAITS;
        assert!(github_wait_message(&msg, "R", &paused, "implement", 9_000).is_none());
        assert_ne!(GitHubWaited::Queued, GitHubWaited::No);
    }

    fn run_passes_src() -> &'static str {
        let src = include_str!("mod.rs");
        let start = src.find("\nasync fn run_passes(").unwrap();
        let end = src.find("\nasync fn hand_off_at(").unwrap();
        &src[start..end]
    }

    /// The generator gate without time for its build hands the run to a
    /// fresh step at that gate; the checks and the PR do the same.
    #[test]
    fn a_gate_that_lacks_time_schedules_a_continuation_at_that_gate() {
        let rp = run_passes_src();
        let needs = rp
            .find("Err(generators::GateStop::NeedsTime) => {")
            .unwrap();
        let after = &rp[needs..needs + 600];
        assert!(after.contains("hand_off_at("));
        assert!(after.contains("steps::Gate::Generators"));
        for why in [
            "The proof check needs more time",
            "The link and redirect check needs more time",
            "The failing-test rules need more time",
            "The new-feature rules need more time",
            "Running the changed tests with and without the change needs a step of its own",
        ] {
            assert!(rp.contains(why), "no hand-off for: {why}");
        }
        // The checks' hand-offs resume at the checks; the pull request's at it.
        let m = rp.find("macro_rules! hand_off_unless_time_for").unwrap();
        assert!(rp[m..m + 700].contains("steps::Gate::Checks"));
        let at = rp.find("opening the pull request needs more time").unwrap();
        assert!(rp[at - 400..at].contains("steps::Gate::Pr"));
        assert!(!rp.contains("not enough time left"));
        // A hand-off that can't continue says why, never a bare timeout.
        let src = include_str!("mod.rs");
        let h = &src[src.find("\nasync fn hand_off_at(").unwrap()..];
        let h = &h[..h.find("\n}\n").unwrap()];
        assert!(h.contains("steps::save_gate("));
        assert!(h.contains("try_auto_continue("));
        assert!(h.contains("couldn't continue in a"));
    }

    /// A run whose planning used 11 of its 15 minutes started the coder with
    /// 80 seconds; it wrote nothing and the run ended as "made no write".
    /// The coder starts in a fresh step when the step's time is short, and
    /// a coder that ran out of time before writing continues, never stops.
    #[test]
    fn the_coder_never_starts_or_ends_on_a_spent_step() {
        let rp = run_passes_src();
        let check = rp
            .find("if remaining_secs(start) < MIN_TIME_FOR_IMPLEMENT_SECS {")
            .expect("a time check before the coder starts");
        // The coder's first call (a dependency run's driver comes first in
        // the same place, and only the coder's call sites use the model).
        let first_run = rp
            .find("let mut result = if let Some(run) = dep_run.take() {")
            .unwrap();
        assert!(rp[first_run..first_run + 4000].contains("implement::run("));
        assert!(check < first_run);
        assert!(rp[check..first_run].contains("try_auto_continue("));
        let judged = rp.find("let mut verdict = run_end::judge(").unwrap();
        let timed = rp[judged..]
            .find("if result.timed_out")
            .expect("a timed-out coder continues")
            + judged;
        let again = rp.find("let again = implement::run(").unwrap();
        assert!(timed < again);
        assert!(rp[timed..again].contains("try_auto_continue("));
    }

    /// A continuation resumes at the gate the last step handed off at: the
    /// hand-off's checkpoint ("implement") is one a step resumes from
    /// without implementing again, and the gate decides which stages run.
    #[test]
    fn a_continuation_resumes_at_the_gate() {
        let rp = run_passes_src();
        let skip = rp.find("let can_skip_implement").unwrap();
        assert!(rp[skip..skip + 300].contains("\"implement\""));
        assert!(rp.contains("let resume_gate = if can_skip_implement {"));
        assert!(rp.contains("step_state.gate.map(|g| match g {"));
        assert!(rp.contains("let coverage = if resume_gate.is_some() {"));
        assert!(rp.contains("let run_verify = steps::Gate::Verify.runs_from(resume_gate);"));
        assert!(rp.contains("if steps::Gate::Generators.runs_from(resume_gate) {"));
        // The security verdict a resumed step skips comes from the carry.
        assert!(rp.contains("step_state.carry.clone().filter(|_| !run_verify)"));
        // And the worker's own generator run comes before test and security.
        let gen = rp.find("generators::after_step(&gen_work)").unwrap();
        let test = rp.find("// --- Adversarial Test").unwrap();
        let sec = rp.find("// --- Security Audit").unwrap();
        assert!(gen < test && test < sec);
    }

    /// A finished run always ends with a pull request: planned work the
    /// proof check still finds after its fix round opens the PR as a draft
    /// with it at the top (single and multi repository), and the generator
    /// check's settled outputs reach the proof check.
    #[test]
    fn unfinished_planned_work_opens_a_draft_not_a_failure() {
        // Literals split so this test doesn't count itself.
        let src = include_str!("mod.rs");
        assert!(!src.contains(concat!("proof::unfinished", "_reason(")));
        let count = |a: &str, b: &str| src.matches(&format!("{a}{b}")).count();
        assert_eq!(
            count("let unfinished = proof::", "unfinished_section(&gaps);"),
            2
        );
        assert_eq!(count("unfinished: ", "&unfinished,"), 2);
        // On the description of the pull request already open, not a new one.
        assert_eq!(count("pr::apply_", "checks("), 2);
        assert_eq!(count("generated: ", "&settled_generated,"), 2);
        let rp = run_passes_src();
        assert!(rp.contains(concat!("plan_coverage::", "settle_generated(")));
    }

    /// Tokens on a person's machine count toward no limit, so no limit stops
    /// the run they are for once the machine has it.
    #[test]
    fn a_run_on_a_machine_is_not_paused_by_the_clouds_limit() {
        use common::local_runs::api::machines::Executor;
        use common::local_runs::store::RunRecord;
        let mut r = RunRecord::default();
        // Offered, not started: like any run.
        assert!(!super::on_a_machine(&r, "mac"));
        r.lease.epoch = 1;
        r.kind = common::local_runs::api::run::RoundKind::Plan;
        assert!(super::on_a_machine(&r, "mac"));
        assert!(!super::on_a_machine(&r, "cloud"));
        // Its code round moved to the cloud, which hasn't begun.
        r.kind = common::local_runs::api::run::RoundKind::Initial;
        assert!(!super::on_a_machine(&r, "mac"));
        r.kind = common::local_runs::api::run::RoundKind::Plan;
        // Its code went to the cloud.
        r.cloud_code_started_at = 1;
        assert!(!super::on_a_machine(&r, "mac"));
        r.executor = Executor::Local;
        assert!(super::on_a_machine(&r, "cloud"));
    }

    /// The team's usage limit stops a run between steps: the next step is
    /// never queued once the meter says so (and a queued one is refused by
    /// the budget gate every step starts with).
    #[test]
    fn the_usage_limit_stops_a_run_between_steps() {
        let src = include_str!("mod.rs");
        let start = src.find("\nasync fn try_auto_continue(").unwrap();
        let body = &src[start..start + src[start..].find("\n}\n").unwrap()];
        let budget = body
            .find("over_limit(state, &msg.team_id, run_id)")
            .unwrap();
        let send = body.find(".send_message()").unwrap();
        assert!(
            budget < send,
            "the usage check comes before the next step is sent"
        );
        assert!(body.contains("return Handoff::Stopped(reason);"));
        let rp = src.find("\nasync fn run_passes(").unwrap();
        let gate = src[rp..]
            .find("over_limit(state, &msg.team_id, run_id)")
            .unwrap();
        let first_pass = src[rp..].find("update_pass(").unwrap();
        assert!(gate < first_pass, "every step starts with the usage check");
    }
}

use crate::agent::mcp;
use crate::agent::{llm, provider};
use crate::clients::email;
use crate::clients::github::GitHubClient;
use crate::memory::AgentMemory;
use crate::models::{TicketMessage, TicketSource, TokenUsage};
use crate::WorkerState;
use aws_sdk_dynamodb::types::AttributeValue;
use tracing::{error, info, warn};

/// Download an image from S3 and return as base64 string.
pub(crate) async fn download_image_as_base64(
    s3: &aws_sdk_s3::Client,
    bucket: &str,
    key: &str,
) -> Option<String> {
    use base64::Engine;
    match s3.get_object().bucket(bucket).key(key).send().await {
        Ok(resp) => match resp.body.collect().await {
            Ok(bytes) => {
                let data = bytes.into_bytes();
                Some(base64::engine::general_purpose::STANDARD.encode(&data))
            }
            Err(e) => {
                warn!(key, error = %e, "Failed to read S3 image body");
                None
            }
        },
        Err(e) => {
            warn!(key, error = %e, "Failed to download image from S3");
            None
        }
    }
}

/// In-memory file read cache shared across passes within a single run.
/// Avoids re-fetching the same files from GitHub when review/security
/// re-reads files that implement already loaded.
#[derive(Clone, Default)]
pub struct FileCache {
    inner: Arc<RwLock<HashMap<String, String>>>,
}

/// Result of a per-repo implement→security→PR cycle (multi-repo support).
struct RepoPrResult {
    /// The repository's owner and name.
    repo: (String, String),
    branch: String,
    /// The branch its pull request merges into.
    base: String,
    pr_number: u64,
    pr_url: String,
}

impl FileCache {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub async fn get(&self, key: &str) -> Option<String> {
        self.inner.read().await.get(key).cloned()
    }

    pub async fn insert(&self, key: String, value: String) {
        self.inner.write().await.insert(key, value);
    }

    pub async fn remove(&self, key: &str) {
        self.inner.write().await.remove(key);
    }
}

/// S3 prefix for a ticket's cached openspec plan, scoped to the repo the
/// plan was generated against. The old ticket-only key silently reused a
/// plan generated for repo A (its file paths and all) when the same ticket
/// re-ran in repo B.
pub(crate) fn openspec_prefix(team_id: &str, ticket_id: &str, owner: &str, repo: &str) -> String {
    format!(
        "teams/{team_id}/runs/{}/openspec/{owner}__{repo}",
        ticket_id.to_lowercase()
    )
}

/// Line diff of two ticket texts: unchanged lines prefixed "  ", removed
/// "- ", added "+ ". Plain LCS over lines; when the texts are too large for
/// the quadratic table it falls back to the full old and new text.
pub(crate) fn ticket_text_diff(old: &str, new: &str) -> String {
    let a: Vec<&str> = old.lines().collect();
    let b: Vec<&str> = new.lines().collect();
    if a.len().saturating_mul(b.len()) > 4_000_000 {
        return format!("### Previous ticket\n{old}\n\n### Updated ticket\n{new}");
    }
    // lcs[i][j] = LCS length of a[i..] and b[j..]
    let mut lcs = vec![vec![0u32; b.len() + 1]; a.len() + 1];
    for i in (0..a.len()).rev() {
        for j in (0..b.len()).rev() {
            lcs[i][j] = if a[i] == b[j] {
                lcs[i + 1][j + 1] + 1
            } else {
                lcs[i + 1][j].max(lcs[i][j + 1])
            };
        }
    }
    let (mut i, mut j) = (0, 0);
    let mut out = Vec::with_capacity(a.len() + b.len());
    while i < a.len() || j < b.len() {
        if i < a.len() && j < b.len() && a[i] == b[j] {
            out.push(format!("  {}", a[i]));
            i += 1;
            j += 1;
        } else if j < b.len() && (i == a.len() || lcs[i][j + 1] >= lcs[i + 1][j]) {
            out.push(format!("+ {}", b[j]));
            j += 1;
        } else {
            out.push(format!("- {}", a[i]));
            i += 1;
        }
    }
    out.join("\n")
}

/// Render a GitHub compare response as a unified-style diff, bounded to
/// `max_bytes` (head and tail kept).
pub(crate) fn format_compare_diff(compare: &serde_json::Value, max_bytes: usize) -> String {
    let mut out = String::new();
    for f in compare["files"].as_array().into_iter().flatten() {
        let name = f["filename"].as_str().unwrap_or("(unknown)");
        let status = f["status"].as_str().unwrap_or("modified");
        out.push_str(&format!("--- {name} ({status})\n"));
        match f["patch"].as_str() {
            Some(p) => out.push_str(p),
            None => out.push_str("(no textual patch — binary or too large)"),
        }
        out.push_str("\n\n");
    }
    if out.len() > max_bytes {
        common::head_tail_str(&out, max_bytes)
    } else {
        out
    }
}

/// Instruction given to the implement agent when the ticket changed under an
/// open PR: update the existing implementation to match, don't start over.
pub(crate) fn ticket_update_note(
    pr_number: u64,
    previous_ticket: Option<&str>,
    current_ticket: &str,
    pr_diff: &str,
) -> String {
    let ticket_change = match previous_ticket {
        Some(old) => format!(
            "### What changed in the ticket (- old, + new)\n```diff\n{}\n```",
            common::head_tail_str(&ticket_text_diff(old, current_ticket), 16_000)
        ),
        None => "### What changed in the ticket\nThe previous ticket text was not saved; \
                 compare the updated ticket (below, under \"Original issue\") with the \
                 existing PR diff to see what is different."
            .to_string(),
    };
    let diff_block = if pr_diff.trim().is_empty() {
        "(the PR diff could not be loaded — read the changed files on this branch)".to_string()
    } else {
        format!("```diff\n{pr_diff}\n```")
    };
    format!(
        "\n## TICKET UPDATED — UPDATE THE EXISTING PR #{pr_number}\n\
         This branch already holds PR #{pr_number}, built from an EARLIER version of the ticket. \
         The ticket has since changed. Update the existing implementation so it matches the \
         UPDATED ticket: change what the edit changed, remove what it dropped, add what it added. \
         Keep the parts that still match. Do NOT start over and do NOT add a second, parallel \
         implementation next to the existing one.\n\
         If the branch already satisfies the updated ticket, make no edits and say \
         \"PR already matches the updated ticket\".\n\n\
         {ticket_change}\n\n\
         ### Current PR diff (against the base branch)\n{diff_block}\n"
    )
}

/// Persist and unlock agent memory at an early exit. Without this, the
/// no-changes / clarification / needs_input / blocked-plan returns leaked the
/// memory lock for its full 15-minute TTL, forcing subsequent runs on the
/// repo to start stateless.
/// Counts the planner's use of each recalled memory, and the coding agent's
/// of the ones in its own block, so people can see which memories the
/// agents actually lean on (`memory::recall::record`). Best effort: a failed
/// count never fails a run.
async fn record_memory_use(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    mem: &crate::memory::AgentMemory,
) -> crate::memory::recall::Block {
    use crate::memory::recall::{self, Agent};
    let (team, owner, name) = (&msg.team_id, &msg.repo_owner, &msg.repo_name);
    recall::record(
        state,
        Agent::Planner,
        team,
        owner,
        name,
        run_id,
        &msg.title,
        &mem.last_recalled,
    )
    .await;
    // The coder's own block is counted once the coder has it
    // ([`record_coder_memory_use`]): a run that goes to a person's machine
    // hands its memories over in the machine's brief, counted when the
    // machine takes it.
    recall::block(Agent::Coder, &mem.last_picked)
}

/// Counts the coding agent's use of the memories in its block, once the
/// cloud's coder is the one that reads them.
async fn record_coder_memory_use(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    ids: &[String],
) {
    use crate::memory::recall::{self, Agent};
    recall::record(
        state,
        Agent::Coder,
        &msg.team_id,
        &msg.repo_owner,
        &msg.repo_name,
        run_id,
        &msg.title,
        ids,
    )
    .await;
}

async fn close_memory(state: &WorkerState, mem: Option<crate::memory::AgentMemory>) {
    if let Some(mem) = mem {
        if let Err(e) = mem.close_and_upload(state).await {
            warn!(error = %e, "Failed to persist agent memory at early exit");
        }
    }
}

/// Strip internal model IDs and service names from error messages
/// so they are safe to display to users.
fn sanitize_error(msg: &str) -> String {
    let mut s = msg.to_string();
    // Remove (model=claude-...) patterns
    while let Some(start) = s.find("(model=") {
        if let Some(end) = s[start..].find(')') {
            s.replace_range(start..start + end + 1, "");
        } else {
            break;
        }
    }
    // Remove model IDs — any `claude-…` token, so new models never leak,
    // including Bedrock ids (`us.anthropic.claude-…-v1:0`).
    s = s
        .split(' ')
        .filter(|w| {
            let w = w.trim_matches(|c: char| !c.is_alphanumeric() && c != '-');
            !common::usage::normalize_model(w).starts_with("claude-")
        })
        .collect::<Vec<_>>()
        .join(" ");
    s = s.replace("Anthropic API error", "An error occurred during processing");
    // Collapse extra whitespace
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Returns seconds remaining before the Lambda timeout.
fn remaining_secs(start: &Instant) -> u64 {
    LAMBDA_TIMEOUT_SECS.saturating_sub(start.elapsed().as_secs())
}

/// Whether there's enough time left for an expensive remediation cycle.
fn has_time_for_remediation(start: &Instant) -> bool {
    remaining_secs(start) >= MIN_TIME_FOR_REMEDIATION_SECS
}

pub(crate) mod after_deploy;
pub mod agent_file;
pub mod agent_tools;
pub mod alert_episodes;
/// The team's app map: Floorplan (vendor/floorplan) run in the sandbox (`common::app_map`).
pub mod app_map;
/// The app map's journeys: the light model picks and orders the sandbox's candidates, a checker keeps only cited steps.
pub mod app_map_flows;
/// The app map's journeys, traced through the code by the light model with read-only tools.
pub mod app_map_trace;
pub mod approval_risk;
pub mod await_merge;
pub mod aws_access;
pub mod aws_permissions;
/// Whether a base that moved past an approved head can change what it builds.
pub mod base_change;
pub mod base_images;
pub mod bedrock_sync;
pub mod billing_events;
pub mod billing_sweep;
mod branch_update;
/// A run waiting for another change to merge (`common::change_wait`).
pub mod change_wait;
pub mod chat_turn;
mod check_plan;
pub(crate) mod checks;
pub(crate) mod ci_repro;
pub(crate) mod ci_shell;
pub mod code_graph;
/// The repository's code map: brought to the base before planning, given
/// to the planner and the coder (`common::code_map`).
pub(crate) mod code_map;
pub(crate) mod comes_back;
pub(crate) mod completeness;
pub mod conventions;
pub mod conversation;
/// Navigator: what each sprint item's plan and pull request add and use.
pub mod course_facts;
mod covering;
mod cross_repo;
pub mod customer_guard;
pub mod dead_base;
pub mod dep_fix;
pub(crate) mod deploy_failure;
/// The repository's deploy label, read for the preview of CoderHelm's own
/// pull request and the auto-merge gate (`common::deploy_label`).
pub mod deploy_label;
pub(crate) mod deploy_revert;
pub mod deploy_stats;
pub mod description;
#[cfg(test)]
pub mod description_eval;
pub mod description_facts;
pub mod dlq_cleanup;
pub mod e2e;
pub mod e2e_attribution;
/// Each ticket criterion's end-to-end test run on staging and on the
/// preview before the pull request is called done.
pub(crate) mod e2e_proof;
pub mod e2e_reads;
pub mod e2e_screens;
pub mod e2e_setup;
pub mod earned;
pub mod email_events;
mod explore_guard;
pub mod feature;
pub mod feedback;
pub mod file_claims;
pub(crate) mod finish_planned;
pub mod fix_location;
pub(crate) mod flaky;
pub mod followup_dedupe;
pub mod followups;
pub(crate) mod format_fix;
pub mod formatter;
pub(crate) mod foryou_revert;
pub(crate) mod generators;
pub mod github_admission;
pub mod github_history;
pub mod give_queue;
pub(crate) mod green_fix;
pub mod guide_pr;
pub mod habits;
pub mod habits_check;
pub mod health_check;
pub(crate) mod held_fix;
pub mod hidden_suggest;
mod host_steps_readers;
/// Hosted side of hybrid: forward a held event to a self-hosted install again.
pub mod hybrid_name_check;
pub(crate) mod implement;
#[cfg(test)]
mod incidents;
pub mod infra_analyze;
pub mod infra_feeds;
pub mod infra_findings;
pub mod infra_inventory;
mod infra_repo;
pub mod jira_comment;
pub(crate) mod kept_work;
pub mod knowledge;
pub mod knowledge_sync;
pub mod learning_wait;
pub mod lesson_cleanup;
pub mod lessons;
pub mod line_count;
mod link_checks;
/// Selectors on another company's page come from a probe of it; a write carries
/// only the lines the change needs.
pub mod live_guard;
pub mod live_sources;
pub(crate) mod local_run;
pub mod log_autofix;
pub mod log_evidence;
mod log_fix_checks;
#[cfg(test)]
mod log_fix_eval;
pub mod log_look;
pub mod merge3;
pub mod minimal_change;
pub mod mode_repair;
pub mod model_check;
#[cfg(test)]
mod model_route_eval;
pub(crate) mod move_gate;
pub mod no_change;
pub mod onboard;
pub mod one_run;
pub mod open_pr_choice;
pub mod ops_tools;
/// A run about to start, under the team's order rules (Navigator).
pub mod order_gate;
pub mod outcome;
pub mod outcome_learning;
pub mod outside_exec;
/// A red check that waits on something outside the code: kept, told once
/// and run again.
pub(crate) mod outside_wait;
pub mod outside_work;
pub(crate) mod own_problems;
pub mod own_review;
pub mod own_review_ledger;
pub mod ownership;
pub(crate) mod person_gate;
pub(crate) mod plan;
pub mod plan_chat;
pub mod plan_continue;
pub(crate) mod plan_coverage;
pub mod plan_execute;
mod plan_judge;
pub(crate) mod plan_sections;
mod plan_shape;
pub mod plan_sync;
/// A plan across repositories stays whole while its tasks are ticked.
mod plan_whole;
pub mod planned_cases;
/// Plugin runs, publishing, source sync and results.
pub mod plugins;
pub(crate) mod pr;
pub mod pr_care;
pub(crate) mod pr_holder;
pub mod pr_notify;
pub mod pr_outcomes;
pub mod pr_records;
pub mod pr_rest_fill;
mod pr_risk;
pub mod pr_watch;
pub mod preview;
pub(crate) mod proof;
pub(crate) mod proof_routes;
pub(crate) mod pull_ended;
mod push_checks;
pub mod push_stop;
pub mod quarantine;
pub mod quarantine_work;
/// Whether a finished run's pull request leaves draft, decided in one place.
pub mod ready;
pub mod recheck;
/// One recovery path for every pass error: retry, repair and resume, or
/// hand to a person in plain words (`common::run_recovery`).
pub mod recover;
pub mod related;
pub mod relay_retry;
pub mod release_notes;
pub mod release_plan;
pub mod release_publisher;
pub mod release_run;
pub mod remote_mcp;
#[cfg(test)]
mod replay;
#[cfg(test)]
mod reply_eval;
pub(crate) mod repo_part;
pub(crate) mod repo_pick;
/// The planner reproduces a bug on the base before it plans code.
mod reproduce;
mod resolve;
mod resolved;
pub mod restack;
pub mod restart_gate;
pub mod resume;
mod review;
pub mod review_acceptance;
pub mod review_actions;
pub mod review_activity;
pub mod review_agent;
pub mod review_build;
pub mod review_ci;
pub mod review_configs;
pub mod review_directives;
pub mod review_discipline;
#[cfg(test)]
mod review_eval;
pub mod review_evidence;
pub(crate) mod review_feasible;
pub(crate) mod review_fingerprint;
pub mod review_fix;
pub mod review_gate;
pub mod review_labels;
pub mod review_lessons;
pub mod review_marks;
pub mod review_one_verdict;
pub mod review_policy;
#[cfg(test)]
mod review_policy_eval;
pub mod review_pr;
pub mod review_probe;
pub mod review_quote;
pub mod review_reminder;
pub mod review_risk;
pub mod review_rules;
pub mod review_scope;
pub(crate) mod review_session;
pub mod review_severity;
pub mod review_standards;
pub mod review_visible;
pub mod second_reading;
pub mod ticket_approach;
pub(crate) mod ui_proof;
pub(crate) mod ui_proof_expo;
pub mod voyage_digest;
pub mod voyage_epic_sync;
pub(crate) mod voyage_run;
pub(crate) mod voyage_run_live;
pub(crate) mod words;
// Compiled by `build.rs` for the stamp; here only for its tests.
pub mod auto_task;
pub mod map_use;
pub mod plan_wake;
#[cfg(test)]
mod review_stamp;
pub mod review_sweep;
pub mod review_thread_reply;
pub mod review_tidy;
pub mod review_verdict;
pub mod review_verify;
mod reviewer_guide;
pub mod rewards;
pub mod role_wait;
pub(crate) mod round;
pub(crate) mod round_agree;
pub mod round_gate;
pub(crate) mod round_step;
pub mod run_ceiling;
mod run_end;
pub(crate) mod run_files;
pub mod run_guard;
pub(crate) mod run_lists;
pub mod run_map;
pub mod run_notice;
pub mod run_stop;
pub mod run_wake;
pub(crate) mod scope_ledger;
pub(crate) mod security;
pub mod security_fixes;
#[cfg(test)]
mod selfhost_links;
mod series;
pub(crate) mod settle;
pub mod setup;
pub(crate) mod shared_branch;
pub mod skill_compat;
pub mod skill_run;
pub mod skill_schedule;
pub mod skill_suggest;
pub mod skills;
pub mod skipped_checks;
pub mod stack;
pub mod stale_prs;
pub(crate) mod steps;
pub(crate) mod stop_gate;
pub mod stop_judge;
pub mod stop_pr;
pub mod supervisor;
pub mod support_sync;
pub mod syntax_check;
pub mod team_runs;
pub(crate) mod terraform;
#[allow(dead_code)]
mod test;
pub mod test_bug;
pub mod test_fix;
pub(crate) mod test_setup;
pub mod ticket_base;
pub mod ticket_comments;
pub mod ticket_history;
pub mod token_room;
pub mod token_watch;
pub mod tool_proposals;
mod triage;
pub mod two_attempts;
pub mod upgrade_notes;
pub mod upgrade_quality;
pub mod usage_reconcile;
pub mod voyage_read;
pub mod wait_deadline;
pub mod wait_replay;
pub mod wait_settle;
pub mod web_check;
pub mod webhooks;
pub mod weekly_summary;
pub mod write_guard;
pub mod xrepo;

/// The email of the person a run is for, when the ticket names one: their
/// own connections to personal MCP servers are used for the run.
pub fn requester_email(msg: &TicketMessage) -> Option<&str> {
    msg.requester
        .as_ref()
        .map(|r| r.email.trim())
        .filter(|e| e.contains('@'))
}

/// Main orchestration: run all passes for a new ticket.
pub async fn orchestrate_ticket(
    state: &WorkerState,
    mut msg: TicketMessage,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // A continuation reuses its original run_id (so it's ONE run, not a
    // duplicate); a fresh ticket mints a new one.
    let is_continuation = msg.same_run()
        && msg
            .continuation_run_id
            .as_deref()
            .map(|s| !s.is_empty())
            .unwrap_or(false);
    // A fresh run takes the id its sender named, when it is a ULID (an
    // answer on the dashboard links the asking run to this one).
    let run_id = msg
        .continuation_run_id
        .clone()
        .filter(|s| !s.is_empty())
        .or_else(|| {
            msg.new_run_id
                .clone()
                .filter(|s| ulid::Ulid::from_string(s).is_ok())
        })
        .unwrap_or_else(|| ulid::Ulid::new().to_string());
    // A cancel stops this run's work at once from here (`run_stop`).
    run_stop::attach(state, &msg.team_id, &run_id).await;
    let mut usage = TokenUsage::default();
    let start = std::time::Instant::now();

    // A run waiting for GitHub longer than one SQS delay is sent on in hops;
    // a hop touches nothing on the run (see `common::github_wait`).
    if is_continuation {
        // Its person took it over: the run goes on when they give it back,
        // with a step of its own.
        match local_run::fix_route::taken_over(state, &msg.team_id, &run_id).await {
            Ok(false) => {}
            Ok(true) => {
                info!(run_id, "The run is its person's: this step doesn't start");
                return Ok(());
            }
            Err(e) => {
                warn!(run_id, error = %e, "Whose the run is couldn't be read: this step comes again");
                if send_ticket_after(state, &msg, 60).await {
                    return Ok(());
                }
                // The queue delivers this message again (`comes_back`): the
                // run hasn't failed, so this isn't one of its errors.
                let e = comes_back::NotKept::new("a run's step couldn't be sent again");
                warn!(run_id, error = %e, "This step's message comes again");
                return Ok(());
            }
        }
        let now = chrono::Utc::now().timestamp().max(0) as u64;
        if let Some(hop) = common::github_wait::hop(msg.github_wait.until, now) {
            if send_ticket_after(state, &msg, hop).await {
                info!(
                    run_id,
                    hop,
                    until = msg.github_wait.until,
                    "Still waiting for GitHub"
                );
                return Ok(());
            }
            warn!(
                run_id,
                "Could not send the GitHub wait on; the run goes on now"
            );
        }
        // A run parked because GitHub couldn't be reached looks again
        // before any step starts. A run a person ended meanwhile is left as
        // they left it. Still unreachable, it stays parked (a look touches
        // nothing but the page's line). Reachable, it goes on from where it
        // stopped: a run its guard stopped was parked opening the stop's
        // pull request, so that ending is what runs now (the guard holds
        // the pass, and the step would be refused); any other run goes on
        // with the pass it was in.
        if msg.github_wait.looks > 0 {
            if !recover::still_running(state, &msg.team_id, &run_id).await {
                info!(
                    run_id,
                    "A parked run is no longer running: its look ends here"
                );
                return Ok(());
            }
            match recover::unreachable_now(state, msg.installation_id).await {
                Some(outage) => {
                    if park_unreachable(state, &msg, &run_id, &outage.message).await {
                        return Ok(());
                    }
                    warn!(
                        run_id,
                        "A parked run couldn't be parked again; its step starts now"
                    );
                }
                None => {
                    clear_github_wait(state, &msg.team_id, &run_id).await;
                    let checkpoint = load_checkpoint(state, &msg.team_id, &run_id).await;
                    if run_guard::end_if_stopped(
                        state,
                        &msg,
                        &run_id,
                        checkpoint.as_ref().map(|c| c.1.as_str()),
                    )
                    .await
                    {
                        info!(
                            run_id,
                            "GitHub answers again: the guard's stop takes its ending now"
                        );
                        return Ok(());
                    }
                }
            }
        }
        // Going on with the pass the wait interrupted is not a new pass.
        if (msg.github_wait.waits > 0 || msg.github_wait.looks > 0)
            && !msg.github_wait.pass.is_empty()
        {
            run_guard::forgive_reentry(&run_id, &msg.github_wait.pass);
        }
    }

    info!(run_id, ticket_id = %msg.ticket_id, continuation = msg.continuation, "Orchestration started");

    // Dedup only FRESH runs — a continuation legitimately reuses its own run_id
    // and would otherwise see itself as "already running" and drop.
    // The second attempt of a pair is the ticket's own work beside its
    // first (`common::two_attempts`): the one-run guards never take it for a
    // duplicate, and a run that is not the pair's named second attempt never
    // passes as one.
    let second_attempt = !is_continuation && msg.attempt.as_ref().is_some_and(|l| l.is_second());
    if !is_continuation && !second_attempt {
        if let Some(live) = run_already_on(state, &msg, &run_id).await {
            warn!(
                run_id,
                live = %live,
                ticket_id = %msg.ticket_id,
                "Skipping duplicate: another run for this ticket is already active"
            );
            one_run::end_queued(state, &msg, &run_id, &live).await;
            return Ok(());
        }
    }
    // One ticket, one run, from any source: the claim on the ticket's
    // canonical key (`common::one_run`). A second trigger for a ticket a live
    // run holds (its tracker and an issue CoderHelm opened for it) starts
    // nothing; the live run's page says it arrived.
    if second_attempt {
        if let Err(why) = two_attempts::admit(state, &msg, &run_id).await {
            warn!(run_id, ticket_id = %msg.ticket_id, why = %why, "Not started: not the second attempt of an open pair");
            return Ok(());
        }
    } else if !is_continuation {
        if let Err(why) = one_run::claim(state, &msg, &run_id).await {
            let live = match why {
                one_run::Refused::HeldBy(live) => live,
                // It may be somebody's now: it starts when that can be read.
                one_run::Refused::Unread(e) => {
                    if starts_once_read(state, &msg, &run_id, &e).await {
                        return Ok(());
                    }
                    // It ends instead, and its ticket hears why once.
                    local_run::assignee::settle(state, &mut msg).await;
                    let mut wrote =
                        create_run_record(state, &msg, &run_id, RecordDetail::Full).await;
                    if let Some(e) = wrote.as_ref().err().filter(|e| !record_is_there(&***e)) {
                        warn!(run_id, error = %common::run_fail::error_text(&**e), "Run record write failed");
                        wrote =
                            create_run_record(state, &msg, &run_id, RecordDetail::Minimal).await;
                    }
                    let now = match wrote {
                        Ok(()) => Ok(common::run_status::QUEUED.to_string()),
                        Err(e) if record_is_there(&*e) => status_of(state, &msg, &run_id).await,
                        Err(e) => Err(common::run_fail::error_text(&*e)),
                    };
                    match now {
                        Ok(s) if s == common::run_status::QUEUED => {}
                        // Cancelled while it waited, or it runs: not this
                        // message's to end, and nothing to tell.
                        Ok(s) => {
                            left_as_it_is(state, &msg, &run_id, &s).await;
                            return Ok(());
                        }
                        Err(e) => {
                            let e = comes_back::NotKept::new(e);
                            warn!(run_id, error = %e, "This run's end wasn't kept: its message comes again");
                            return Ok(());
                        }
                    }
                    let stop = common::run_ending::Stopped {
                        reason: common::run_ending::Stop::Guard {
                            why: RUNS_UNREAD.into(),
                        },
                        tried: common::run_ending::Tried::default(),
                    };
                    stop_run(state, &msg, &run_id, RUNS_UNREAD, stop, &usage, 0).await;
                    // Nothing else looks at a queued run.
                    let now = status_of(state, &msg, &run_id).await;
                    if now.is_ok_and(|s| s == common::run_status::QUEUED) {
                        let e = comes_back::NotKept::new("a queued run's end wasn't written");
                        warn!(run_id, error = %e, "This run's message comes again");
                    }
                    release_ticket_lock(state, &msg.team_id, &msg.ticket_id).await;
                    return Ok(());
                }
            };
            info!(
                run_id,
                live = %live,
                ticket_id = %msg.ticket_id,
                "Skipping duplicate: a live run holds this ticket"
            );
            one_run::end_queued(state, &msg, &run_id, &live).await;
            return Ok(());
        }
        // The waits before it could start (`starts_once_read`) aren't the run's.
        msg.model_retries = 0;
    }

    // Who the run is for, settled once by the one step every new run of a
    // ticket passes (`common::local_runs::assignee`): the tracker now, then
    // what the message carried, then the ticket's earlier runs, then nobody.
    // A continuation keeps the placement its run started with.
    if !is_continuation {
        local_run::assignee::settle(state, &mut msg).await;
    }

    if is_continuation {
        // Reuse the existing run record — but ONLY if it isn't cancelled. This
        // is the hard guard that prevents auto-continuation from ever
        // resurrecting a run the user cancelled.
        if !resume_run_to_running(state, &msg.team_id, &run_id).await {
            info!(
                run_id,
                "Continuation aborted — run is cancelled or no longer exists"
            );
            return Ok(());
        }
        local_run::land::step_began(state, &msg.team_id, &run_id).await;
    } else if let Err(e) = create_run_record(state, &msg, &run_id, RecordDetail::Full).await {
        // Cancelled while its message waited: it doesn't start.
        if record_is_there(&*e) {
            let now = status_of(state, &msg, &run_id).await.unwrap_or_default();
            left_as_it_is(state, &msg, &run_id, &now).await;
            return Ok(());
        }
        // Left alone, a record that was written would sit in "running" with
        // no pass until the stuck-run sweep called it a timeout "during
        // unknown pass", and a record that wasn't would leave the ticket with
        // no answer at all. Fail it now, plainly, with the cause.
        let reason = start_failure_reason(&common::run_fail::error_text(&*e));
        error!(run_id, error = %reason, "Run record write failed");
        if !run_record_exists(state, &msg.team_id, &run_id).await {
            // The full record was refused (too large a ticket, a bad
            // value): keep a small one so the run page can say why.
            if let Err(e2) = create_run_record(state, &msg, &run_id, RecordDetail::Minimal).await {
                warn!(run_id, error = %common::run_fail::error_text(&*e2), "Minimal run record write failed too");
            }
        }
        if run_record_exists(state, &msg.team_id, &run_id).await {
            fail_run(state, &msg, &run_id, &reason, &usage, 0).await;
        } else {
            // No record to fail: the ticket still hears why.
            notify_ticket_failed(state, &msg, &run_id, &reason, None).await;
        }
        release_ticket_lock(state, &msg.team_id, &msg.ticket_id).await;
        return Err(reason.into());
    }

    // The record is there: from here every model call of this message is
    // added to it as the call is counted (`common::usage::DynamoStore`).
    common::usage::bind_run(&run_id);

    // The team's order rules (Navigator): a ticket that starts after another
    // change waits like any run waiting on a change, and goes on by itself.
    if !is_continuation && order_gate::hold(state, &msg, &run_id, &usage).await {
        return Ok(());
    }

    match tokio::time::timeout(
        std::time::Duration::from_secs(LAMBDA_TIMEOUT_SECS - 30), // 30s buffer for cleanup
        // A panic must fail the run with a reason like any other error: left
        // to the runtime, SQS delivered the ticket again, the duplicate check
        // dropped it, and the run sat "running" until the stuck-run sweep.
        async {
            use futures::FutureExt;
            std::panic::AssertUnwindSafe(run_passes(state, &mut msg, &run_id, &mut usage, &start))
                .catch_unwind()
                .await
                .unwrap_or_else(|p| Err(panic_reason(p.as_ref()).into()))
        },
    )
    .await
    {
        Ok(Ok(_)) => {
            let duration = start.elapsed().as_secs();
            info!(run_id, duration, "Orchestration complete");
        }
        Ok(Err(e)) => {
            let duration = start.elapsed().as_secs();
            let err_msg = e.to_string();
            let moved = common::local_runs::move_run::is_moved(&err_msg);
            if err_msg.contains("cancelled by user") || moved {
                info!(
                    run_id,
                    duration, moved, "Run cancelled or moved to a machine — preserving tokens"
                );
                // Update token counts but keep status as cancelled
                let delta = usage.unrecorded();
                let res = state
                    .dynamo
                    .update_item()
                    .table_name(&state.config.runs_table_name)
                    .key("team_id", attr_s(&msg.team_id))
                    .key("run_id", attr_s(&run_id))
                    .update_expression("SET tokens_in = if_not_exists(tokens_in, :uzero) + :ti, tokens_out = if_not_exists(tokens_out, :uzero) + :to, \
             cache_read_tokens = if_not_exists(cache_read_tokens, :uzero) + :crt, cache_write_tokens = if_not_exists(cache_write_tokens, :uzero) + :cwt, \
             cost_usd = if_not_exists(cost_usd, :uzero) + :c, duration_s = :d, updated_at = :t")
                    .usage_values(&delta)
                    .expression_attribute_values(":d", attr_n(duration))
                    .expression_attribute_values(":t", attr_s(&chrono::Utc::now().to_rfc3339()))
                    .send()
                    .await;
                if res.is_ok() {
                    usage.mark_recorded(&delta);
                }
                // The team's counters already have these tokens: each model
                // call is counted as it happens (common::usage).
                if moved {
                    local_run::move_run::cloud_stopped(state, &msg, &run_id).await;
                }
            } else {
                let checkpoint = load_checkpoint(state, &msg.team_id, &run_id).await;
                // The run guard fired: one ending, always (see `run_guard`).
                let guard_ended = run_guard::end_if_stopped(
                    state,
                    &msg,
                    &run_id,
                    checkpoint.as_ref().map(|c| c.1.as_str()),
                )
                .await;
                // GitHub refused the run for a while (its rate limit, a 5xx,
                // no answer): never a failure and never the coder's. The run
                // waits until GitHub's reset and goes on by itself, from its
                // checkpoint, plan and branch (`common::github_wait`).
                let paused = (!guard_ended)
                    .then(|| github_pause_of(&*e, msg.installation_id))
                    .flatten();
                let waited = match &paused {
                    Some(p) => wait_for_github(state, &msg, &run_id, p, &mut usage).await,
                    None => GitHubWaited::No,
                };
                if let GitHubWaited::No = waited {
                    error!(run_id, error = %e, "Orchestration failed");
                } else {
                    info!(run_id, error = %e, waited = ?waited, "Orchestration paused for GitHub");
                }
                // Budget exhausted (hit the step limit) with committed partial
                // work is "needs more turns", not a real failure — auto-continue
                // (bounded) from the branch instead of stopping with a
                // half-finished draft. Identical treatment to the wall-clock
                // timeout arm; only THIS error class continues, other failures
                // get the held draft or fail below.
                // Only a genuine mid-implement step-budget death continues (the
                // held draft below uses the same "implement_started" signal). This
                // stays correct even if a future non-implement pass propagates the
                // same step-limit message — it won't match this checkpoint.
                let continued = !guard_ended
                    && paused.is_none()
                    && is_budget_exhausted(&err_msg)
                    && try_auto_continue(
                        state,
                        &msg,
                        &run_id,
                        &checkpoint,
                        // Any pass after the work started: a step limit in a
                        // late pass is the same "needs more turns".
                        &["implement", "implement_started", "security"],
                        false,
                        "The coder used this step's turns with work left",
                        run_guard::NextStep::Work,
                    )
                    .await
                    .continued();
                // A transient model failure (5xx incl. 520-524, 429, 529, no
                // response) that outlasted the client's own retries is not the
                // ticket's fault: the run is sent again later (same run_id), by
                // the one requeue policy every pass uses. Decided from the
                // error's kind, never its text.
                let continued = continued
                    || paused.is_some()
                    || !guard_ended && {
                        let err: &(dyn std::error::Error + 'static) = &*e;
                        common::model_retry::is_transient_model_error(err)
                            && requeue_after_model_error(state, &msg, &run_id).await
                    };
                // Every other pass error takes the one recovery path before
                // anything is marked failed (`recover`): transient errors try
                // again after a backoff, a state CoderHelm can repair is
                // repaired and the same pass resumes from its checkpoint,
                // the same error again with no progress takes another
                // strategy, and only what a person must do stops the run, as
                // "needs you" in plain words. An unclassified error is
                // CoderHelm's own: tried again with longer waits, then parked
                // for the self-heal sweep. A refusal by the token limit
                // pauses the run with its continuation kept.
                let mut needs_you: Option<common::run_recovery::NeedsYou> = None;
                let mut parked = false;
                let mut not_handled = false;
                let continued = continued
                    || !guard_ended
                        && e.downcast_ref::<stack::Refused>().is_none()
                        && crate::agent::policy::claim_stop(&run_id).is_none()
                        && match recover::after_error(state, &msg, &run_id, &*e, &checkpoint).await
                        {
                            recover::AfterError::Continued => true,
                            recover::AfterError::NeedsYou(n) => {
                                needs_you = Some(n);
                                false
                            }
                            recover::AfterError::Parked => {
                                parked = true;
                                false
                            }
                            recover::AfterError::NotHandled => {
                                not_handled = true;
                                false
                            }
                        };
                // The run guard can fire on the very step recovery tried to
                // queue: its one ending applies (the draft pull request with
                // the work on the branch), never a plain failure that says
                // the run goes on by itself while the guard holds it.
                let guard_ended = guard_ended
                    || (not_handled
                        && run_guard::end_if_stopped(
                            state,
                            &msg,
                            &run_id,
                            checkpoint.as_ref().map(|c| c.1.as_str()),
                        )
                        .await);
                // The service that gives the run GitHub is in an outage (by
                // the error's type or what the broker's client holds,
                // `recover::unreachable`), and the run isn't going on in a
                // retry: nothing ends on that, and no person is asked to
                // watch CoderHelm's servers. With its pull request on the
                // record the run waits on it; without one it is parked at
                // its step and looks again by itself. A stop for a reason
                // of its own (a person's step, the token limit) keeps it.
                let no_other_reason = needs_you.as_ref().is_none_or(|n| {
                    n.pause.is_none() && n.why == common::handback::HumanOnly::Unrepaired
                });
                let waited_out = !continued
                    && !guard_ended
                    && no_other_reason
                    && match recover::unreachable(
                        &*e,
                        msg.installation_id,
                        chrono::Utc::now().timestamp(),
                    ) {
                        Some(outage) => {
                            run_guard::wait_out_unreachable(state, &msg, &run_id, &outage.message)
                                .await
                                != run_guard::Waited::No
                        }
                        None => false,
                    };
                if waited_out {
                    // The step's tokens, which no ending will write now.
                    resume::record_usage(state, &msg.team_id, &run_id, &usage).await;
                }
                // A pause on the token limit, or CoderHelm's own problem
                // parked for the self-heal sweep, goes on from its
                // checkpoint: never a stopped draft.
                let goes_on = parked || needs_you.as_ref().is_some_and(|n| n.pause.is_some());
                // So does a run that waits out an outage.
                let goes_on = goes_on || waited_out;
                // A run stopped after its work started (mid-implement or by a
                // check after it) with work on its branch gets the standard
                // held draft (`stop_pr`): its ticket line, what is done and
                // left, and the recorded reason. One path, never a separate
                // "partial" pull request.
                let salvaged = if continued || guard_ended || goes_on {
                    false
                } else if let Some((ref last_pass, ref branch, _)) = checkpoint {
                    if !branch.is_empty()
                        && stop_pr::opens_pr(last_pass)
                        && e.downcast_ref::<stack::Refused>().is_none()
                        && crate::agent::policy::claim_stop(&run_id).is_none()
                        // A push the gate stopped for a secret opens nothing:
                        // a person looks at the line first.
                        && common::push_gate::outgoing::stopped_in(&err_msg).is_none()
                    {
                        let why = needs_you
                            .as_ref()
                            .map(|n| format!("{} {}.", n.detail, n.action))
                            .unwrap_or_else(|| sanitize_error(&err_msg));
                        match stop_pr::open(state, &msg, &run_id, branch, &why).await {
                            // Named only when GitHub gave it a number: a
                            // refused pull request waits on a person with
                            // GitHub's reason, and is never logged as opened.
                            Ok(stopped) => {
                                match &stopped {
                                    stop_pr::Stopped::Opened { number, url } => info!(
                                        run_id,
                                        pr_number = number,
                                        pr_url = %url,
                                        "{} (stopped after its work)",
                                        stop_pr::stop_line(&stopped)
                                    ),
                                    stop_pr::Stopped::Refused { .. } => {
                                        warn!(run_id, "{}", stop_pr::stop_line(&stopped))
                                    }
                                }
                                true
                            }
                            Err(e) => {
                                warn!(run_id, error = %e, "No draft PR for the stopped run");
                                // GitHub couldn't be reached to open it:
                                // the run waits or is parked, never ended.
                                matches!(e, stop_pr::OpenError::Unreachable(_))
                                    && run_guard::wait_out_unreachable(
                                        state,
                                        &msg,
                                        &run_id,
                                        &e.to_string(),
                                    )
                                    .await
                                        != run_guard::Waited::No
                            }
                        }
                    } else {
                        false
                    }
                } else {
                    false
                };
                if !continued && !salvaged && !guard_ended && !waited_out {
                    match &needs_you {
                        Some(n) => {
                            recover::stop_for_person(state, &msg, &run_id, n, &usage, duration)
                                .await
                        }
                        None => {
                            let sanitized = sanitize_error(&err_msg);
                            fail_run(state, &msg, &run_id, &sanitized, &usage, duration).await;
                        }
                    }
                }
                // A wait that couldn't be taken still names GitHub, never the
                // coder.
                if let GitHubWaited::Stopped(reason) = &waited {
                    fail_run(state, &msg, &run_id, reason, &usage, duration).await;
                }
                // `?` failure paths inside run_passes bypass close_memory —
                // release the repo's memory lock so the next run isn't
                // stateless for the lock's full 15-minute TTL.
                crate::memory::lock::release_lock(
                    &state.dynamo,
                    &state.config.table_name,
                    &msg.team_id,
                    &msg.repo_owner,
                    &msg.repo_name,
                    None, // tokenless: only clears an EXPIRED lock
                )
                .await;
            }
        }
        Err(_elapsed) => {
            let duration = start.elapsed().as_secs();
            warn!(
                run_id,
                duration, "Orchestration timed out — Lambda limit approaching"
            );
            // The step's sandbox builds end with it: left running, a check
            // build ran on to CodeBuild's own limit with nobody to read it.
            // The step that resumes the run starts a fresh build or reads a
            // finished result (`SandboxClient::run_checks_at`).
            let stopped = crate::clients::sandbox::stop_in_flight(state).await;
            if stopped > 0 {
                info!(
                    run_id,
                    stopped, "Stopped the step's sandbox builds at its time limit"
                );
            }

            let checkpoint = load_checkpoint(state, &msg.team_id, &run_id).await;
            // A step that ran out of time while planning continues planning
            // in the next step from how far it got (see `steps::PlanState`).
            let planning = steps::load(state, &msg.team_id, &run_id)
                .await
                .planning()
                .is_some();

            // Prefer AUTO-CONTINUATION over a partial PR: re-enqueue to resume
            // from the already-committed partial work (bounded — see helper). A
            // wall-clock timeout can strand real work in any late pass, so the
            // full continuable set applies here.
            let handoff = try_auto_continue(
                state,
                &msg,
                &run_id,
                &checkpoint,
                &["implement", "implement_started", "security"],
                planning,
                if planning {
                    "This step reached its time limit while planning"
                } else {
                    "This step reached its time limit with work left"
                },
                run_guard::NextStep::Work,
            )
            .await;

            // Fallback (the usage limit, no work committed, no queue, or the
            // enqueue failed): the standard held draft for the work on the
            // branch (`stop_pr`), else fail with why.
            if let Handoff::Stopped(why) = handoff {
                let guard_ended = run_guard::end_if_stopped(
                    state,
                    &msg,
                    &run_id,
                    checkpoint.as_ref().map(|c| c.1.as_str()),
                )
                .await;
                let salvaged = if guard_ended {
                    true
                } else if let Some((ref last_pass, ref branch, _)) = checkpoint {
                    if !branch.is_empty()
                        && matches!(
                            last_pass.as_str(),
                            "implement" | "implement_started" | "security"
                        )
                    {
                        // The standard held draft, with the recorded reason:
                        // the step's time limit and why no fresh step took over.
                        let reason = format!(
                            "The step reached its time limit and the run couldn't continue in a fresh step: {why}."
                        );
                        match stop_pr::open(state, &msg, &run_id, branch, &reason).await {
                            Ok(stopped) => {
                                match &stopped {
                                    stop_pr::Stopped::Opened { number, url } => info!(
                                        run_id,
                                        pr_number = number,
                                        pr_url = %url,
                                        "{} (stopped at its time limit)",
                                        stop_pr::stop_line(&stopped)
                                    ),
                                    stop_pr::Stopped::Refused { .. } => {
                                        warn!(run_id, "{}", stop_pr::stop_line(&stopped))
                                    }
                                }
                                true
                            }
                            Err(e) => {
                                warn!(run_id, error = %e, "No draft PR for the stopped run");
                                // GitHub couldn't be reached to open it:
                                // the run waits or is parked, never ended.
                                matches!(e, stop_pr::OpenError::Unreachable(_))
                                    && run_guard::wait_out_unreachable(
                                        state,
                                        &msg,
                                        &run_id,
                                        &e.to_string(),
                                    )
                                    .await
                                        != run_guard::Waited::No
                            }
                        }
                    } else {
                        false
                    }
                } else {
                    false
                };

                if !salvaged {
                    fail_run(
                        state,
                        &msg,
                        &run_id,
                        &format!(
                            "The step reached its time limit and the run couldn't continue in a fresh step: {why}."
                        ),
                        &usage,
                        duration,
                    )
                    .await;
                }
            }
        }
    }

    // Release or extend the ticket lock based on final run status.
    // If the run went to awaiting_ci, extend the lock (CI may take a while).
    // Otherwise, release it so new runs can proceed.
    let is_awaiting_ci = match state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(&run_id))
        .projection_expression("#s")
        .expression_attribute_names("#s", "status")
        .send()
        .await
    {
        Ok(out) => out
            .item()
            .and_then(|i| i.get("status").and_then(|v| v.as_s().ok().cloned()))
            .map(|s| s == "awaiting_ci")
            .unwrap_or(false),
        Err(_) => false,
    };

    if is_awaiting_ci {
        info!(run_id, ticket_id = %msg.ticket_id, "Extending ticket lock for CI wait");
        extend_ticket_lock(state, &msg.team_id, &msg.ticket_id, 30).await;
    } else {
        release_ticket_lock(state, &msg.team_id, &msg.ticket_id).await;
    }

    // The step is over. What people wrote on the ticket meanwhile is never
    // left behind: with the pull request open it becomes a round on it, a
    // run that ended waiting or failed starts the ticket again with it, a
    // run a person stopped keeps it for the next run, and a run that goes
    // on in a fresh step reads it there.
    ticket_comments::after_step(state, &msg, &run_id).await;

    Ok(())
}

/// A step boundary: the run reads what people wrote on its ticket (all of
/// it together) before it spends more work. Answers and instructions go
/// into the plan while it is being made; once the plan is final they are
/// kept for a round on the pull request; a person saying to stop ends the
/// run here, the way a cancel from the dashboard does.
async fn read_ticket_comments(
    state: &WorkerState,
    msg: &mut TicketMessage,
    run_id: &str,
    usage: &mut TokenUsage,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let read = ticket_comments::at_boundary(state, msg, run_id, usage).await;
    common::run_questions::merge(&mut msg.answers, &read.folded);
    // Before the next build or round and before any description: the
    // ticket's answers are decisions, never pending items.
    msg.answers = ticket_comments::know_decisions(
        state,
        msg.installation_id,
        &msg.team_id,
        &msg.ticket_id,
        &format!("{}/{}", msg.repo_owner, msg.repo_name),
        &msg.body,
        &msg.answers,
    )
    .await;
    if read.stopped {
        // The text `orchestrate_ticket` reads as a person's cancel.
        return Err("Run cancelled by user".into());
    }
    Ok(())
}

/// Turns the account's WAF log group on and keeps what a WAF alarm run
/// found (best effort): the account's update link carries them from then on.
async fn remember_waf_logs(
    state: &WorkerState,
    team_id: &str,
    account: &str,
    got: &common::alarm_evidence::Gathered,
) {
    use common::live::aws_account;
    let table = &state.config.aws_insights_table_name;
    let stored = aws_account::list(&state.dynamo, table, team_id)
        .await
        .unwrap_or_default()
        .into_iter()
        .find(|a| a.account == account);
    let Some(stored) = stored else { return };
    let (results, key) = aws_account::waf_logs_after(
        &stored.waf_log_results,
        &stored.waf_log_key,
        &got.waf_log_results,
        &got.waf_log_key,
    );
    let same = stored.waf_logs && results == stored.waf_log_results && key == stored.waf_log_key;
    if same {
        return;
    }
    if let Err(e) =
        aws_account::save_waf_logs(&state.dynamo, table, team_id, account, &results, &key).await
    {
        warn!(team_id, account, error = %e, "Could not save the account's WAF log settings");
    }
}

/// The evidence a run an alert rule started (it has the rule's repo) reads
/// before planning, when its alarm is an AWS WAF alarm: through the team's
/// read-only connection to the alarm's account (the alert's topic is in it).
/// None for any other run, or when it is already in the ticket (a later step
/// of the same run).
async fn alarm_evidence_for_run(state: &WorkerState, msg: &TicketMessage) -> Option<String> {
    use common::alarm_evidence as ae;
    if !matches!(msg.source, TicketSource::Alert)
        || msg.sender != "alert"
        || msg.repo_owner.is_empty()
        || msg.repo_name.is_empty()
        || msg.body.contains(ae::HEADING)
    {
        return None;
    }
    let alarm = ae::waf_alarm(&msg.body)?;
    let topic = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(&msg.team_id))
        .key("sk", attr_s(&format!("ALERT_TICKET#{}", msg.ticket_id)))
        .send()
        .await
        .ok()?
        .item()?
        .get("topic_arn")?
        .as_s()
        .ok()?
        .clone();
    let account = topic.split(':').nth(4).unwrap_or_default().to_string();
    let session = common::log_findings::session_for(
        &state.dynamo,
        &state.sts,
        &state.config.aws_insights_table_name,
        &msg.team_id,
        &account,
    )
    .await;
    Some(match session {
        Ok(Some(s)) => {
            let got = ae::gather(&s, &alarm, chrono::Utc::now()).await;
            // The web ACL logs to S3: the account's role stack keeps its
            // WAF log group on from now on, with the results location and
            // key this run found, so every later update link carries them.
            if got.logs_to_s3 {
                remember_waf_logs(state, &msg.team_id, &account, &got).await;
            }
            // A refused read is the install's setup item, recorded once for
            // the account; a read that works again clears it.
            let table = &state.config.settings_table_name;
            if got.refused.is_empty() {
                common::aws_role_reads::clear(&state.dynamo, table, &msg.team_id, &account).await;
                // The role reads again: runs waiting for it check now.
                role_wait::wake(state, &msg.team_id, Some(&account)).await;
            } else {
                let role_arn = common::log_findings::connection_role(
                    &state.dynamo,
                    &state.config.aws_insights_table_name,
                    &msg.team_id,
                    &account,
                )
                .await;
                if let Some(gap) = common::aws_role_reads::gap(
                    &account,
                    &role_arn,
                    &got.refused,
                    "an AWS WAF alarm's evidence",
                    &chrono::Utc::now().to_rfc3339(),
                )
                .map(|g| common::aws_role_reads::Gap {
                    waf_log_results: got.waf_log_results.clone(),
                    waf_log_key: got.waf_log_key.clone(),
                    ..g
                }) {
                    common::aws_role_reads::record(&state.dynamo, table, &msg.team_id, &gap).await;
                }
                info!(team_id = %msg.team_id, account = %account, refused = ?got.refused, "AWS role lacks reads an alert route needs: install setup item");
            }
            got.text
        }
        Ok(None) => ae::render(
            &alarm,
            &[format!(
                "No AWS connection for account {account}, so the requests the rule matched weren't read."
            )],
        ),
        Err(e) => ae::render(
            &alarm,
            &[format!(
                "CoderHelm's AWS role for account {account} couldn't be taken on: {e}"
            )],
        ),
    })
}

/// The agent a ticket run belongs to as a whole, when it isn't the planner
/// and coder: a fix started by a log finding is log auto-fix's, one started
/// by an alert is the alert fixer's.
fn run_origin_agent(msg: &TicketMessage) -> Option<common::agent_policy::Agent> {
    match msg.source {
        // A voyage item with no ticket is ordinary planner and coder work.
        crate::models::TicketSource::Alert if common::voyage_run::is_voyage_run(msg) => None,
        crate::models::TicketSource::Alert if msg.sender == "log finding" => {
            Some(common::agent_policy::Agent::LogAutofix)
        }
        crate::models::TicketSource::Alert => Some(common::agent_policy::Agent::AlertFixer),
        _ => None,
    }
}

async fn run_passes(
    state: &WorkerState,
    msg: &mut TicketMessage,
    run_id: &str,
    usage: &mut TokenUsage,
    start: &std::time::Instant,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Read before the answers of the ticket's earlier runs are added below.
    let yes_here = common::foryou::plan_approved(&msg.answers);
    let yes_here = *msg.plan_yes.get_or_insert(yes_here);
    // Resolve installation_id: if 0 (e.g. Jira-sourced tickets), look it up from team META
    if msg.installation_id == 0 {
        msg.installation_id = lookup_team_installation_id(state, &msg.team_id).await?;
        info!(
            run_id,
            installation_id = msg.installation_id,
            "Resolved installation_id from team META"
        );
    }

    // --- Planning that ran out of time continues here ---
    // A step that handed off while planning (see `steps::PlanState`)
    // resumes in the repository planning settled on, from its last plan. It
    // first checks that the step before made progress: a new plan revision
    // or fewer open gaps. A final plan (its checks done) is never a planning
    // step: the steps after it build it. Two planning steps in a row without
    // progress change the approach: the plan in hand is built as it stands,
    // its open gaps going to the pull request as assumptions
    // (`steps::settle_plan_stall`); only a run with no plan at all stops.
    // What people wrote is the run's before it can wait or stop: a run that
    // goes on after it finds it there.
    words::arrived(state, msg, run_id).await;
    // A step that only waits for the token limit is no planning step without
    // progress.
    let limited = over_limit(state, &msg.team_id, run_id).await;
    let plan_resume = if msg.same_run() {
        let st = steps::load(state, &msg.team_id, run_id).await;
        let mut resume = st.planning();
        let step = steps::step_number(msg.continuation);
        if let Some(ps) = resume
            .as_mut()
            .filter(|_| limited.is_none())
            .filter(|p| msg.continuation > 0 && st.mark_step != step && !p.checked)
        {
            let stalled = steps::plan_stalled_after(st.mark.as_deref(), ps, st.stalled);
            steps::save_mark(state, &msg.team_id, run_id, &ps.mark(), stalled, step).await;
            if steps::stops_for_stall(stalled) {
                let Some(note) = steps::settle_plan_stall(ps) else {
                    return Err(steps::plan_stall_reason(step, ps).into());
                };
                steps::save_plan(state, &msg.team_id, run_id, ps).await;
                info!(
                    run_id,
                    step,
                    revision = ps.revision,
                    gaps = ps.open_gaps.len(),
                    "Planning stalled: building the plan in hand"
                );
                add_progress_note(state, &msg.team_id, run_id, &note).await;
            } else {
                info!(
                    run_id,
                    step,
                    stalled,
                    revision = ps.revision,
                    gaps = ps.open_gaps.len(),
                    "Continuing planning in this step"
                );
            }
        }
        resume
    } else {
        None
    };
    if let Some(ps) = plan_resume.as_ref() {
        if let Some((owner, name)) = ps.owner_name() {
            if owner != msg.repo_owner || name != msg.repo_name {
                msg.repo_owner = owner.to_string();
                msg.repo_name = name.to_string();
                if !ps.base_branch.is_empty() {
                    msg.base_branch = ps.base_branch.clone();
                }
            }
        }
    }

    // The hosted plan's gate (only while billing is enforced): a new run
    // waits, its continuation kept, when the team has no model key, or its
    // Free plan's build minutes or runs are used up. It goes on by itself
    // (`plan_wake`). The run is counted here, once, when it starts; one its
    // person started, when CoderHelm goes on with it.
    let given = plan_wake::uncounted(state, &msg.team_id, run_id).await;
    if !msg.same_run() || given {
        if let Some(p) = plan_wake::start_gate(state, msg, run_id).await {
            info!(run_id, team_id = %msg.team_id, line = %p.line, "Run waits on the plan");
            let duration = start.elapsed().as_secs();
            let needs = common::run_recovery::paused(p);
            token_room::pause(state, msg, run_id, &needs, usage, duration).await;
            return Ok(());
        }
        if given {
            plan_wake::counted(state, &msg.team_id, run_id).await;
        }
    }

    // Load team's Anthropic API key (required). Every agent loop in the run
    // is gated for this run, its repository and the person who asked.
    let provider = crate::agent::provider::ModelProvider::load_for_team(
        &state.dynamo,
        &state.config.settings_table_name,
        &msg.team_id,
    )
    .await?
    .for_run(
        run_id,
        &format!("{}/{}", msg.repo_owner, msg.repo_name),
        msg.requester.as_ref().map_or("", |r| r.email.as_str()),
        &msg.title,
    )
    .with_origin(run_origin_agent(msg));
    // Connections the ticket refers to that its person hasn't made: a
    // sign-in suggestion on the run page and in Slack or Teams (the run goes
    // on without). One the ticket never mentions is not raised.
    crate::agent::policy::sign_in_prompts_for_run(
        state,
        &msg.team_id,
        run_id,
        msg.requester.as_ref().map_or("", |r| r.email.as_str()),
        &format!("{}\n{}", msg.title, msg.body),
    )
    .await;

    // File read cache shared across passes to avoid redundant GitHub fetches
    let file_cache = FileCache::new();

    // Deadline for the implement pass — leave 150s buffer for PR creation + cleanup
    let implement_deadline =
        Some(*start + std::time::Duration::from_secs(LAMBDA_TIMEOUT_SECS.saturating_sub(150)));

    // Pre-run budget gate: a reached monthly token limit pauses the run
    // (its continuation kept), and it goes on by itself when the month
    // turns or the limit is raised (`token_room`). The ending is written
    // here, once: nothing is returned for the error path to end again.
    if let Some(reason) = limited {
        info!(run_id, team_id = %msg.team_id, %reason, "Run paused: the token limit is reached");
        let duration = start.elapsed().as_secs();
        let _ = end_at_usage_limit(state, msg, run_id, &reason, usage, duration).await;
        return Ok(());
    }
    // A new run waits for room instead of starting and dying half way:
    // what is left of the month's limit, after what the runs in progress
    // still need, against what a run of its kind takes.
    if !msg.same_run() {
        if let Some(p) = token_room::start_room(state, msg, run_id).await {
            info!(run_id, team_id = %msg.team_id, line = %p.line, "Run waits for token room");
            let duration = start.elapsed().as_secs();
            let needs = common::run_recovery::paused(p);
            token_room::pause(state, msg, run_id, &needs, usage, duration).await;
            return Ok(());
        }
    }

    // Initialize GitHub client for this team
    let github = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        msg.installation_id,
        &state.http,
    )?;
    local_run::land::knows_own_commits(state, &github, (&msg.team_id, run_id)).await;

    // Load must-rules (global + repo-specific)
    let rules = load_rules(state, msg).await;

    // Load voice instructions from DynamoDB (repo-specific falls back to global)
    let voice = {
        let repo_voice = load_content(
            state,
            &msg.team_id,
            &format!("VOICE#REPO#{}/{}", msg.repo_owner, msg.repo_name),
        )
        .await;
        if repo_voice.is_empty() {
            load_content(state, &msg.team_id, "VOICE#GLOBAL").await
        } else {
            repo_voice
        }
    };

    // Load repo-level instruction files (AGENTS.md, CLAUDE.md, copilot-instructions, etc.)
    let mut repo_instructions =
        load_repo_instructions(&github, &msg.repo_owner, &msg.repo_name).await;
    // The team's own instructions, loaded once: every agent in the run that
    // plans, writes, proves or describes the change gets them from `msg`.
    msg.team_instructions = run_team_instructions(state, msg).await;
    // A retried run that carries what already merged for its ticket keeps it
    // on its own record too, for its pull request's fix rounds.
    if !msg.same_run() {
        if let Some(note) = msg.merged_note.clone() {
            save_merged_note(state, &msg.team_id, run_id, Some(&note)).await;
        }
    }

    // Progress is status for nobody: it is on the run page, never a comment
    // (the layer drops a "run" status an earlier attempt left on the issue).
    let mut progress_comment_id: Option<u64> = None;
    if matches!(msg.source, TicketSource::Github) && msg.issue_number > 0 {
        crate::passes::conversation::github(
            &github,
            &msg.repo_owner,
            &msg.repo_name,
            msg.issue_number,
            common::conversation::Say::status("run", format_progress("triage", run_id))
                .for_nobody(),
        )
        .await?;
        progress_comment_id = Some(msg.issue_number);
    }

    // The ticket's history with CoderHelm: earlier runs, how their PRs
    // ended, lessons, what people wrote on the ticket. Read before the repo
    // is chosen (a ticket whose PR is already in a repo stays there), and
    // the planner is shown it and held to it below.
    let mut history = ticket_history::load(state, &msg.team_id, &msg.ticket_id, run_id).await;
    ticket_history::add_pr_comments(&mut history, &github).await;
    // Answers people gave in CoderHelm on any earlier stop of this ticket
    // count for this run too: triage and the planner read them, and they
    // are not asked again.
    for r in &history.runs {
        common::run_questions::merge(&mut msg.answers, &r.answers);
    }
    // So do the choices people made on CoderHelm's notices (an open pull
    // request: work on it, or open CoderHelm's own), as settled questions.
    let decided: Vec<common::run_questions::Answer> = history
        .decisions
        .iter()
        .map(common::ticket_state::decision_answer)
        .collect();
    common::run_questions::merge(&mut msg.answers, &decided);
    // And every answer people wrote on the ticket itself, whichever earlier
    // run handled it: an answer handled by the run before this one is
    // still the answer (a new run once built what an answer had ruled out
    // and listed it as pending).
    let earlier = ticket_comments::earlier_answers(state, &msg.team_id, &msg.ticket_id).await;
    common::run_questions::merge(&mut msg.answers, &earlier);
    // The linked tickets' acceptance criteria are this run's too: kept so
    // the pull request is checked against them before it is called ready.
    related::keep(state, &msg.team_id, run_id, &msg.related).await;
    // What people wrote on the ticket itself: before this run started
    // (context for the plan) and since its last step. Read here, before
    // the run spends more work, and again at each boundary below.
    ticket_comments::keep_existing_github(state, msg, &github).await;
    ticket_comments::note_unread_earlier(state, msg, run_id).await;
    read_ticket_comments(state, msg, run_id, usage).await?;
    // Every pull request for the ticket in the team's repositories (this
    // repo first; CoderHelm's or anyone's), read in full with how it ended:
    // an earlier attempt often holds the design, and its close event says
    // who closed it and when.
    if !is_internal_ticket(&msg.ticket_id) {
        let mut repos: Vec<String> = Vec::new();
        if !msg.repo_owner.is_empty() && !msg.repo_name.is_empty() {
            repos.push(format!("{}/{}", msg.repo_owner, msg.repo_name));
        }
        for r in plan::fetch_team_repo_list(state, &msg.team_id).await {
            if !repos.contains(&r.full_name) {
                repos.push(r.full_name);
            }
        }
        let own_repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
        let issue = (matches!(msg.source, TicketSource::Github) && msg.issue_number > 0)
            .then_some((own_repo.as_str(), msg.issue_number));
        ticket_history::add_earlier_prs(&mut history, &github, &repos, &msg.ticket_id, issue).await;
    }
    // The other attempt's pull request is the pair's, never this run's own
    // earlier work to continue on or close.
    if let Some(link) = msg.attempt.as_ref() {
        let conv = load_git_conventions(state, &msg.team_id, &msg.ticket_id).await;
        let toks = ticket_tokens(msg);
        history.prs.retain(|p| {
            !common::two_attempts::is_pair_branch(&p.branch, &conv, &toks, "", Some(link))
        });
    }

    // --- Resolve repo for Jira tickets ---
    // For Jira: explicit pin on the message > the repo the ticket names as
    // its own (`repo_pick::ticket_named_repo`: a `Repo:` line, or a title
    // naming one connected repo) > the repo of the ticket's own
    // pull request (CoderHelm's, merged or open, or one that names the
    // ticket) > project mapping > LLM select_repo > single repo. A repo the
    // ticket names (pinned, or plainly
    // written in the ticket) that is connected but not turned on for runs is
    // never swapped for another repo: the run stops as needs_input and says
    // so. validate_plan is the final safety net (tech-stack + plan-text checks).
    // Set when CoderHelm chose the repo itself (repo, why), so a no-changes
    // result can say where it looked.
    let mut auto_pick: Option<(String, String)> = None;
    // The repo the ticket names as its own, read once: routing starts there,
    // and no repo switch later in the run ever leaves it
    // (`repo_pick::switch_blocked`).
    let mut named_repo: Option<String> = None;
    if matches!(msg.source, TicketSource::Jira) {
        let team_repos = plan::fetch_team_repo_list(state, &msg.team_id).await;
        named_repo = repo_pick::ticket_named_repo(&msg.title, &msg.body, &team_repos);
        // A ticket that names several of the team's repositories will
        // likely change them all: the run page says it chooses
        // repositories, and which ones once its plan says so.
        let several =
            repo_pick::ticket_names_several(&format!("{}\n{}", msg.title, msg.body), &team_repos);
        if several.len() > 1 {
            let _ = local_run::tables(state)
                .set_run(
                    &msg.team_id,
                    run_id,
                    &[("run_repos", local_run::s(&several.join(",")))],
                )
                .await;
        }
        let repos: Vec<String> = team_repos
            .iter()
            .filter(|r| r.enabled)
            .map(|r| r.full_name.clone())
            .collect();
        let disabled: Vec<String> = team_repos
            .iter()
            .filter(|r| !r.enabled)
            .map(|r| r.full_name.clone())
            .collect();

        let mut resolved: Option<String> = None;
        let mut stop: Option<String> = None;

        // The planner on a person's machine may have been left to say which
        // repository the work is in (`local_run::pick_here`).
        match local_run::pick_here::settled(state, msg, run_id).await {
            local_run::pick_here::Settled::Stays => {}
            local_run::pick_here::Settled::ChooseHere => {
                msg.repo_owner.clear();
                msg.repo_name.clear();
            }
            local_run::pick_here::Settled::Moves { repo: r, planned } => {
                match repo_pick::pin_state(&r, &team_repos) {
                    repo_pick::PinState::Enabled(r) => {
                        add_progress_note(
                            state,
                            &msg.team_id,
                            run_id,
                            &format!(
                                "The planner found the work belongs in {r}: the run moves there"
                            ),
                        )
                        .await;
                        if !planned {
                            if let Some(next) =
                                local_run::pick_here::plan_there(state, msg, run_id).await
                            {
                                *msg = next;
                            }
                        }
                        let why = "the planner found the work belongs there.".to_string();
                        auto_pick = Some((r.clone(), why));
                        let (owner, name) = r.split_once('/').unwrap_or(("", ""));
                        msg.repo_owner = owner.to_string();
                        msg.repo_name = name.to_string();
                        // Its instructions were loaded for the first one.
                        repo_instructions =
                            load_repo_instructions(&github, &msg.repo_owner, &msg.repo_name).await;
                        msg.team_instructions = run_team_instructions(state, msg).await;
                    }
                    repo_pick::PinState::Disabled(r) => {
                        stop = Some(repo_pick::not_enabled_message(&r));
                    }
                    // Not one of the team's: the plan stays where it is.
                    repo_pick::PinState::NotListed => {
                        warn!(run_id, repo = %r, "The planner named a repository the team doesn't have");
                    }
                }
            }
        }

        // A retry or an explicit pin names the repo outright.
        if stop.is_none() && !msg.repo_owner.is_empty() && !msg.repo_name.is_empty() {
            let pin = format!("{}/{}", msg.repo_owner, msg.repo_name);
            match repo_pick::pin_state(&pin, &team_repos) {
                repo_pick::PinState::Enabled(r) => {
                    info!(run_id, repo = %r, "Repo pinned on the ticket message");
                    resolved = Some(r);
                }
                repo_pick::PinState::Disabled(r) => {
                    warn!(run_id, repo = %r, "Pinned repo is connected but not turned on for runs");
                    stop = Some(repo_pick::not_enabled_message(&r));
                }
                repo_pick::PinState::NotListed => {
                    match github.get_repo_info(&msg.repo_owner, &msg.repo_name).await {
                        Ok(_) => {
                            warn!(run_id, repo = %pin, "Pinned repo is visible to the app but not set up for runs");
                            stop = Some(repo_pick::not_enabled_message(&pin));
                        }
                        Err(e) if e.to_string().contains("client error") => {
                            warn!(run_id, repo = %pin, error = %e, "Pinned repo is not visible to the app");
                            stop = Some(repo_pick::not_connected_message(&pin));
                        }
                        Err(e) => {
                            return Err(format!(
                                "Could not check whether {pin} is connected (GitHub error: {e}). Retry the run."
                            )
                            .into());
                        }
                    }
                }
            }
        }

        if resolved.is_none() && stop.is_none() {
            if let Some(r) = named_repo.clone() {
                // The ticket says which repo it is for: that wins over the
                // project's default and over the model's pick.
                info!(run_id, repo = %r, "Repo named on the ticket itself");
                auto_pick = Some((r.clone(), "the ticket names it as its repo.".to_string()));
                resolved = Some(r);
            }
        }

        if resolved.is_none() && stop.is_none() {
            if repos.is_empty() {
                // Nothing is turned on; say so plainly when the ticket names a
                // connected repo, otherwise keep the existing failure.
                let text = format!("{}\n{}", msg.title, msg.body);
                match repo_pick::ticket_names_only_disabled(&text, &team_repos) {
                    Some(r) => stop = Some(repo_pick::not_enabled_message(&r)),
                    None => {
                        return Err("No enabled repos found for team — cannot auto-pick repo".into())
                    }
                }
            } else if let Some((repo, why)) =
                repo_of_ticket_pr(&history, &repos, &github, &msg.ticket_id).await
            {
                // The ticket's work already lives in a repo: its pull request
                // is there. Planning anywhere else only to switch back was
                // three wasted plans on one ticket.
                info!(run_id, repo = %repo, why = %why, "Repo from the ticket's own pull request");
                auto_pick = Some((repo.clone(), why));
                resolved = Some(repo);
            } else {
                // Check for explicit Jira project → repo mapping
                let project_key = msg.ticket_id.split('-').next().unwrap_or("");
                let mapped_repo = if !project_key.is_empty() {
                    lookup_jira_project_repo(state, &msg.team_id, project_key).await
                } else {
                    None
                };
                if let Some(repo) = mapped_repo.filter(|m| repos.iter().any(|r| r == m)) {
                    info!(run_id, repo = %repo, project_key, "Repo from Jira project mapping");
                    resolved = Some(repo);
                }
            }
        }

        if resolved.is_none() && stop.is_none() {
            let text = format!("{}\n{}", msg.title, msg.body);
            if let Some(r) = repo_pick::ticket_names_only_disabled(&text, &team_repos) {
                // Deterministic: the ticket names exactly one connected repo,
                // by its exact name, and it isn't turned on.
                warn!(run_id, repo = %r, "Ticket names a repo that isn't turned on for runs");
                stop = Some(repo_pick::not_enabled_message(&r));
            } else if repos.len() == 1 && !repo_pick::mentions_disabled_repo(&text, &disabled) {
                // Only one repo and nothing hints at another — no need for LLM
                info!(run_id, repo = %repos[0], "Single repo available");
                auto_pick = Some((
                    repos[0].clone(),
                    "it is the only repo turned on for runs.".to_string(),
                ));
                resolved = Some(repos[0].clone());
            } else if let Some((repo, why)) =
                local_run::pick_here::pick(state, msg, run_id, &repos, &disabled, &github).await
            {
                // The plan is written on a person's machine: its planner
                // settles the repository, and no model is asked here.
                auto_pick = Some((repo.clone(), why));
                resolved = Some(repo);
            } else {
                // Ask the LLM to pick based on ticket content; it also judges
                // whether the ticket belongs in a repo that isn't turned on.
                match triage::select_repo(state, msg, &repos, &disabled, &github, &provider, usage)
                    .await
                {
                    Ok(repo_pick::RepoPick::Repo { repo, why }) => {
                        info!(run_id, repo = %repo, "LLM selected repo for Jira ticket");
                        auto_pick = Some((repo.clone(), why));
                        resolved = Some(repo);
                    }
                    Ok(repo_pick::RepoPick::NotEnabled(r)) => {
                        warn!(run_id, repo = %r, "Model judged the ticket belongs in a repo that isn't turned on");
                        stop = Some(repo_pick::not_enabled_message(&r));
                    }
                    Err(e) => {
                        // Fall back to first repo if LLM fails
                        warn!(run_id, error = %e, repo = %repos[0], "LLM repo selection failed, using first repo");
                        auto_pick = Some((
                            repos[0].clone(),
                            "the repo picker failed, so the first enabled repo was used."
                                .to_string(),
                        ));
                        resolved = Some(repos[0].clone());
                    }
                }
            }
        }

        if let Some(message) = stop {
            stop_run_repo_not_enabled(state, msg, run_id, usage, start, &message).await;
            return Ok(());
        }
        let repo = resolved.ok_or("Could not resolve a repo for this Jira ticket")?;
        let (owner, name) = repo.split_once('/').unwrap_or(("", ""));
        let changed = msg.repo_owner != owner || msg.repo_name != name;
        msg.repo_owner = owner.to_string();
        msg.repo_name = name.to_string();
        if changed {
            // Loaded above before the repo was known: the repo's own
            // instructions join the team-wide ones now.
            repo_instructions =
                load_repo_instructions(&github, &msg.repo_owner, &msg.repo_name).await;
            msg.team_instructions = run_team_instructions(state, msg).await;
        }
    } else if matches!(msg.source, TicketSource::Task) {
        // A task's repository was named by the member, or chosen among the
        // ones they can read, and checked against their access before the
        // run was queued (`common::start_work`): the run never leaves it.
        named_repo = Some(format!("{}/{}", msg.repo_owner, msg.repo_name));
    } else if msg.repo_owner.is_empty() || msg.repo_name.is_empty() {
        return Err("repo_owner and repo_name are required for GitHub tickets".into());
    }

    // The run record was written before a Jira ticket's repo was known (as
    // "/"); record the repo now, so the run shows under it in Runs, by-repo
    // analytics and the repo index.
    let repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET #repo = :r, team_repo = :tr")
        .condition_expression(
            "attribute_exists(run_id) AND (attribute_not_exists(#repo) OR #repo <> :r)",
        )
        .expression_attribute_names("#repo", "repo")
        .expression_attribute_values(":r", attr_s(&repo))
        .expression_attribute_values(":tr", attr_s(&format!("{}#{}", msg.team_id, repo)))
        .send()
        .await
    {
        let unchanged = e
            .as_service_error()
            .map(|se| se.is_conditional_check_failed_exception())
            .unwrap_or(false);
        if !unchanged {
            warn!(run_id, error = %e, "Could not record the run's repo");
        }
    }

    // --- A Retry of a run that worked in another repo starts over here ---
    // A person's Retry (`resume_from`) takes up the earlier run's plan,
    // branch and finished work only when that run worked in this run's repo.
    // One that ended up in another repo than the one the ticket names left
    // a plan made for that repo: taken up as final, it skipped the repo
    // check, its files moved the run back there, and the run went on with
    // the earlier pull request. This run plans again here instead, and
    // CoderHelm's own pull request the earlier run left in the other repo is
    // closed with a note (`repo_pick::retry_start`).
    let mut retry_started_over = false;
    if let Some(prev) = msg
        .resume_from
        .clone()
        .filter(|r| !msg.same_run() && !r.is_empty() && r != run_id)
    {
        let earlier = history.run_repo(&prev).to_string();
        if let repo_pick::RetryStart::StartOver { close_in } =
            repo_pick::retry_start(&earlier, &repo, named_repo.as_deref())
        {
            info!(run_id, retried = %prev, earlier = %earlier, repo = %repo, "Retry: the earlier run worked in another repo — starting over here");
            msg.resume_from = None;
            retry_started_over = true;
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &format!(
                    "Retry: the earlier run worked in {earlier}; this run starts over in {repo} with a new plan"
                ),
            )
            .await;
            if let Some(left) = close_in {
                for line in close_left_repo_prs(
                    state,
                    &provider,
                    &github,
                    &mut history,
                    &prev,
                    &left,
                    &repo,
                )
                .await
                {
                    add_progress_note(state, &msg.team_id, run_id, &line).await;
                }
            }
        }
    }

    // Look up the repo's default branch (main, master, develop, etc.)
    let default_branch = match github
        .get_default_branch(&msg.repo_owner, &msg.repo_name)
        .await
    {
        Ok(branch) => {
            info!(run_id, branch = %branch, "Resolved default branch");
            branch
        }
        Err(e) => {
            // Check the repos table for a cached default_branch before giving up
            let cached = state
                .dynamo
                .get_item()
                .table_name(&state.config.repos_table_name)
                .key("pk", attr_s(&msg.team_id))
                .key(
                    "sk",
                    attr_s(&format!("REPO#{}/{}", msg.repo_owner, msg.repo_name)),
                )
                .projection_expression("default_branch")
                .send()
                .await
                .ok()
                .and_then(|r| r.item)
                .and_then(|item| {
                    item.get("default_branch")
                        .and_then(|v| v.as_s().ok())
                        .cloned()
                })
                .filter(|s| !s.is_empty());
            match cached {
                Some(branch) => {
                    warn!(run_id, error = %e, branch = %branch, "GitHub API failed, using cached default_branch");
                    branch
                }
                None => {
                    return Err(format!(
                        "Cannot resolve default branch for {}/{}: {e}. Check GitHub installation permissions.",
                        msg.repo_owner, msg.repo_name
                    ).into());
                }
            }
        }
    };
    let incoming_base = std::mem::replace(&mut msg.base_branch, default_branch);
    // A later step of the same run keeps the open pull request branch an
    // earlier step stacked it on (`stack::kept`).
    let kept_stack = if stack::keeps_base(msg.same_run(), &incoming_base, &msg.base_branch) {
        stack::kept(&github, &msg.repo_owner, &msg.repo_name, &incoming_base).await
    } else {
        None
    };
    if let Some(d) = &kept_stack {
        info!(run_id, base = %d.branch, pr = d.number, "Continuation: keeping the stacked base");
        msg.base_branch = d.branch.clone();
    }
    // The base branch the ticket itself asks for ("open the PR against
    // `release-2`"), when the repository has it: a long-lived feature or
    // release branch with no open pull request, which `stack` never sees.
    if kept_stack.is_none() && !is_internal_ticket(&msg.ticket_id) {
        let outcome = ticket_base::for_ticket(
            &github,
            &msg.repo_owner,
            &msg.repo_name,
            &msg.title,
            &msg.body,
            &msg.base_branch,
        )
        .await;
        if !msg.same_run() {
            if let Some(note) = outcome.note(&msg.base_branch) {
                add_progress_note(state, &msg.team_id, run_id, &note).await;
            }
        }
        if let ticket_base::Outcome::Use(branch) = outcome {
            info!(run_id, base = %branch, "The ticket names its base branch");
            msg.base_branch = branch;
        }
    }

    // create_run_record() ran BEFORE run_passes and persisted the UNRESOLVED
    // incoming base_branch, which defaults to `main`. Now that the repo's real
    // default is resolved (e.g. `develop`), write it back so the stored record
    // matches the branch the PR will actually target. A stale `main` on the record
    // is precisely what let a `develop`-based PR's fix loop merge `main` and churn
    // out-of-scope files endlessly. Best-effort — the fix loop also resolves the
    // base from the live PR directly, so this is defence in depth, not the only
    // guard.
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET base_branch = :b")
        .expression_attribute_values(":b", attr_s(&msg.base_branch))
        .send()
        .await
    {
        warn!(run_id, error = %e, "Failed to persist resolved base_branch to run record");
    }

    // --- One writer per pull request branch, across runs of the ticket ---
    // CoderHelm's own open pull request for the ticket (an earlier run's):
    // while that run still works on it, this run stops before writing; once
    // it is done, this run continues it as its update and holds its writer
    // slot, so the earlier run's feedback or CI pass waits instead of
    // writing the same branch.
    let mut pr_writer_guards: Vec<RunWriterGuard> = Vec::new();
    let mut claimed_pr: Option<u64> = None;
    if !is_internal_ticket(&msg.ticket_id) {
        let repo_full = format!("{}/{}", msg.repo_owner, msg.repo_name);
        if let Some(own) = history.own_open_pr(&repo_full) {
            let (number, url, title, branch) = (
                own.number,
                pr_url_of(&repo_full, own.number),
                own.title.clone(),
                own.branch.clone(),
            );
            let earlier = pr_holder::holder_runs(&history, &repo_full, number);
            match pr_holder::claim(state, &msg.team_id, run_id, &earlier).await {
                pr_holder::Claim::Busy {
                    run_id: holder,
                    why,
                } => {
                    pr_holder::stop_busy(
                        state,
                        msg,
                        run_id,
                        usage,
                        start,
                        (&repo_full, number, &url, &title),
                        &holder,
                        &why,
                    )
                    .await;
                    return Ok(());
                }
                pr_holder::Claim::Free(guards) => {
                    if !msg.same_run() {
                        add_progress_note(
                            state,
                            &msg.team_id,
                            run_id,
                            &pr_holder::continue_note(number, &earlier),
                        )
                        .await;
                    }
                    pr_writer_guards.extend(guards);
                    claimed_pr = Some(number);
                    // Before anything reads or writes the branch: a check's
                    // fix an earlier round took back comes back, and every
                    // agent of the run is told which fixes stay.
                    let on = (run_id, number, branch.as_str());
                    let stays = green_fix::at_start(state, &github, msg, on).await;
                    if !stays.is_empty() {
                        msg.team_instructions =
                            format!("{stays}\n\n{}", msg.team_instructions.trim());
                    }
                }
            }
        }
    }

    // Load enabled MCP plugins once for this run
    let mcp_table = if state.config.mcp_configs_table_name.is_empty() {
        &state.config.settings_table_name
    } else {
        &state.config.mcp_configs_table_name
    };
    let mcp_plugins = mcp::merge_plugins(
        mcp::load_team_plugins(
            &state.dynamo,
            &state.kms,
            mcp_table,
            &state.config.secrets_key_id,
            &msg.team_id,
        )
        .await,
        mcp::load_remote_plugins(
            &state.dynamo,
            &state.kms,
            &msg.team_id,
            &mcp::RemoteScope {
                table: mcp_table,
                key_id: &state.config.secrets_key_id,
                user: requester_email(msg),
                actor: format!("resolver, run {run_id}"),
                read_only: true,
            },
        )
        .await,
    );
    let mcp_server_ids: Vec<String> = mcp_plugins.iter().map(|p| p.server_id.clone()).collect();
    if !mcp_server_ids.is_empty() {
        info!(run_id, servers = ?mcp_server_ids, "MCP servers active for run");
    }

    // --- Checkpoint Resume: skip expensive passes if we've already completed them ---
    let checkpoint = load_checkpoint(state, &msg.team_id, run_id).await;
    // Whose work the run that is retried has, before anything of it is taken
    // up here.
    if let Some(prev) = msg.resume_from.as_deref() {
        if !msg.same_run() && !prev.is_empty() && prev != run_id {
            let t = local_run::tables(state);
            local_run::theirs::goes_on_from(&t, (&msg.team_id, run_id), prev).await?;
        }
    }
    // A person's Retry of a run that finished its work (implemented, its
    // branch kept, stopped after: the pull request GitHub refused, a check)
    // goes on from that work: the earlier run's checkpoint becomes this
    // run's, so the retry opens the pull request from the branch without
    // implementing again. Only with the earlier plan, which the retry takes
    // up below.
    let checkpoint = match checkpoint {
        Some(c) => Some(c),
        None => inherited_checkpoint(state, msg, run_id, &github, usage).await,
    };
    // A checkpoint's branch is this run's work only when it is in the run's
    // repository. One that isn't (another repository's branch from a
    // multi-repo step, or a branch never pushed) goes back to the plan: the
    // pass starts again on this repository's own branch, created before
    // any compare, and is never planned again.
    let checkpoint = match checkpoint {
        Some((pass, branch, cycle))
            if !branch.is_empty()
                && recover::branch_missing(&github, &msg.repo_owner, &msg.repo_name, &branch)
                    .await =>
        {
            warn!(run_id, branch = %branch, "The checkpoint's branch isn't in the run's repository: back to the plan");
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &recover::stale_checkpoint_note(&branch, &msg.repo_owner, &msg.repo_name),
            )
            .await;
            checkpoint_back_to_plan(state, &msg.team_id, run_id).await;
            let _ = pass;
            Some(("plan".to_string(), String::new(), cycle))
        }
        other => other,
    };
    let can_skip_implement = checkpoint.as_ref().is_some_and(|(last_pass, branch, _)| {
        !branch.is_empty()
            && matches!(
                last_pass.as_str(),
                "implement" | "security" | "pr" | "test" | "review"
            )
    });

    if let Some((ref last_pass, ref branch, ref cycle)) = checkpoint {
        info!(run_id, last_pass, branch, cycle, "Found checkpoint for run");
    }

    // --- Open agent memory (non-blocking: falls back to stateless if unavailable) ---
    let mut agent_memory =
        AgentMemory::open(state, &msg.team_id, &msg.repo_owner, &msg.repo_name).await;
    let memory_context = match agent_memory.as_mut() {
        Some(mem) => {
            let ctx = mem
                .recall_context(&format!("{} {} {}", msg.title, msg.body, msg.repo_name), 5)
                .await;
            let coder = record_memory_use(state, msg, run_id, mem).await;
            let ids = coder.ids();
            (ctx, coder.text, ids)
        }
        None => (String::new(), String::new(), Vec::new()),
    };
    // The coder's memories, counted once the cloud's coder has them (not
    // when the run goes to a person's machine: see `local_run::brain`).
    let (memory_context, coder_memory, mut coder_memory_ids) = memory_context;
    // What outcomes taught the coder in this repository: changes merged as
    // written and ones closed, rewritten or reverted, and evidence-backed
    // lessons, for the planner; the lessons and the prompt variant the
    // coder's bandit picked, for the coder itself.
    // The agent the run's strategy and outcomes are kept under: runs an
    // alert started are the alert-fix agent's; the rest are the coder's.
    let earned_agent = earned::agent_for_ticket(msg);
    let coder_learned = rewards::coder_learning_as(
        state,
        &msg.team_id,
        &format!("{}/{}", msg.repo_owner, msg.repo_name),
        run_id,
        &format!("{} {}", msg.title, common::truncate_str(&msg.body, 1500)),
        earned_agent,
        "",
    )
    .await;
    // The coding agent reads the repository's memories itself too (a
    // dependency fix run has no planner to pass them on).
    msg.coder_learning = format!("{}{coder_memory}", coder_learned.implement);
    let memory_context = format!("{memory_context}{}", coder_learned.context);

    // --- A continuation of this same run (Lambda time limit, step budget,
    // a transient model error) picks up this run's own triage and plan: the
    // work on the branch was made against them. Triaging and planning again
    // gave a different plan (memory and history read differently a few
    // minutes later) for a branch built on the first one.
    let same_run = msg.same_run();
    // A person's Retry of an earlier run (`resume_from`) takes up that
    // run's plan the same way, and keeps the commits on its branch (below);
    // the plan becomes this run's own, so a continuation of this run reuses
    // it too.
    let retried_from = msg
        .resume_from
        .clone()
        .filter(|r| !same_run && !r.is_empty() && r != run_id);
    let mut own_plan = if same_run {
        load_run_plan(state, msg, run_id).await
    } else {
        None
    };
    // Whether the plan this run codes has a person's yes. The ticket's
    // answers hold every yes it ever got; a plan has only the one that was
    // given to it.
    let ticket_yes = common::foryou::plan_approved(&msg.answers);
    let mut plan_yes = if same_run {
        PlanYes::of_run(state, &msg.team_id, run_id).await?
    } else {
        PlanYes::Unsaid
    };
    // The run's first step may have ended before it took the earlier plan up:
    // a later step does then.
    let said = ticket_yes || plan_yes != PlanYes::Unsaid || !msg.words.is_empty();
    // What people wrote before this run started and no pull request has yet.
    let words = words::open(state, msg, run_id).await?;
    let takes_up = if same_run {
        let from = msg.resume_from.clone();
        // A plan that was put aside for a new one isn't taken up again.
        let aside = plan_yes == PlanYes::Changed;
        from.filter(|r| own_plan.is_none() && said && !aside && !r.is_empty() && r != run_id)
    } else {
        retried_from.clone()
    };
    let mut plan_on = local_run::land::read_text(state, &msg.team_id, run_id, PLAN_ON).await?;
    let mut aside = false;
    if let Some(prev) = &takes_up {
        let mut taken = load_run_plan(state, msg, prev).await;
        let theirs = PlanYes::of_run(state, &msg.team_id, prev).await?;
        if taken.is_none() {
            // It stopped before its new plan was there: the code that plan
            // was to be made on stays, and so does why there is a new one.
            let on = local_run::land::read_text(state, &msg.team_id, prev, PLAN_ON).await?;
            if !on.is_empty() {
                plan_on = on;
            }
            if theirs == PlanYes::Changed {
                plan_yes = PlanYes::Changed;
            }
            let sets = [
                (PLAN_ON, attr_s(&plan_on)),
                (PLAN_YES, attr_s(plan_yes.as_str())),
            ];
            local_run::tables(state)
                .set_run(&msg.team_id, run_id, &sets)
                .await?;
        }
        if let Some(p) = &taken {
            // Before the plan is this run's: a step that ends here leaves no
            // plan that nothing is said of.
            let yes = yes_here || PlanYes::answered(state, &msg.team_id, prev).await?;
            plan_yes = theirs.taken_up(yes, ticket_yes);
            plan_yes.keep(state, &msg.team_id, run_id).await?;
            let yes = (plan_yes.waits(), plan_yes == PlanYes::Given);
            aside = words::needs_new_plan(&provider, msg, &p.plan, yes, &words, usage).await?;
            if aside {
                // The code there is stays, and the new plan is made on it.
                let coded = checkpoint.as_ref().map(|(_, b, _)| b.clone());
                if let Some(b) = coded.filter(|b| !b.is_empty()) {
                    plan_on = b;
                }
                if plan_yes == PlanYes::Given {
                    plan_yes = PlanYes::Changed;
                }
                info!(run_id, retried = %prev, "Retry: what was written since asks for a new plan");
                let line = "Planning again, because of what was written after the plan was made";
                add_progress_note(state, &msg.team_id, run_id, line).await;
            } else {
                plan_on = local_run::land::read_text(state, &msg.team_id, prev, PLAN_ON).await?;
            }
            let sets = [
                (PLAN_ON, attr_s(&plan_on)),
                (PLAN_YES, attr_s(plan_yes.as_str())),
            ];
            local_run::tables(state)
                .set_run(&msg.team_id, run_id, &sets)
                .await?;
            if !aside {
                // What the plan still owes comes with it: this run isn't done
                // either while a repository of it has no pull request.
                plan_continue::take_over(state, &msg.team_id, prev, run_id).await;
                plan::mark_plan_run(state, msg, run_id).await;
                save_run_triage(state, msg, run_id, &p.triage, &p.used_mcp_ids, false).await;
                info!(run_id, retried = %prev, "Retry: taking up the earlier run's plan");
            }
        }
        if aside {
            taken = None;
        }
        own_plan = taken;
    }
    // The planner reads them, or the coder and the checks after it do.
    common::steer::give(&mut msg.answers, &words, own_plan.is_none());
    // Finished code is taken up again until a coder's work with them was
    // taken; a new plan starts before any code. That is written down before
    // anything else happens, and the cloud does it: a machine starts from
    // the base, and this code is on the run's branch.
    let checkpoint = match checkpoint {
        Some(_) if aside => {
            checkpoint_back_to_plan(state, &msg.team_id, run_id).await;
            Some(("plan".to_string(), String::new(), 0))
        }
        Some((_, branch, cycle))
            if can_skip_implement && own_plan.is_some() && words::unread(&words) =>
        {
            let started = "implement_started";
            plan_on.clone_from(&branch);
            local_run::tables(state)
                .set_run(&msg.team_id, run_id, &[(PLAN_ON, attr_s(&plan_on))])
                .await?;
            save_checkpoint(state, &msg.team_id, run_id, started, &branch, cycle, usage).await;
            Some((started.to_string(), branch, cycle))
        }
        other => other,
    };
    let can_skip_implement = can_skip_implement
        && checkpoint
            .as_ref()
            .is_some_and(|(last, ..)| !matches!(last.as_str(), "plan" | "implement_started"));
    let resumed_plan = own_plan.is_some();
    if same_run && !resumed_plan {
        // Its plan is gone: this run ends by what it finds now.
        plan_continue::forget(state, &msg.team_id, run_id).await;
    }
    // There is a yes, but its plan isn't there: what this run plans now is a
    // plan nobody has seen. Kept on the run, whose plan may come from a
    // machine or a later step.
    if !resumed_plan && !plan_yes.waits() && (ticket_yes || plan_yes == PlanYes::Given) {
        plan_yes = if yes_here {
            PlanYes::Gone
        } else {
            PlanYes::Waits
        };
        plan_yes.keep(state, &msg.team_id, run_id).await?;
    }
    // The retry takes up the earlier run's branch only with its plan: the
    // commits there were made against it.
    let retry_keeps_branch = retried_from.is_some() && resumed_plan;
    if retry_keeps_branch {
        msg.retry_of_run = true;
    }
    // Where the plan is written, before anything is read for it: a run a
    // person's machine plans calls no model here to triage it, to read the
    // code for context or to compare it with other work. The machine's
    // planner does all of it in the clone (`plan_here::BEFORE_PLANNING`).
    let provider = provider.planned_on_machine(
        local_run::plan_here::goes_to_machine(state, msg, run_id, &github).await,
    );
    // Planning that ran out of time before its first plan keeps this run's
    // own triage (and what it resolved and recalled).
    let own_triage = if own_plan.is_none() && plan_resume.is_some() {
        load_run_triage(state, msg, run_id).await
    } else {
        None
    };
    // The machine didn't plan it after all: what was left to it is read now.
    let reads_now = !provider.on_machine() && own_triage.as_ref().is_some_and(|t| t.for_machine);
    let own_triage = own_triage.filter(|_| !reads_now);

    let mut used_mcp_ids: Vec<String> = Vec::new();
    let (mut triage_result, own_plan) = match (own_plan, own_triage) {
        (Some(saved), _) => {
            info!(
                run_id,
                "Continuation: reusing this run's own triage and plan"
            );
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                "Continued with this run's own plan",
            )
            .await;
            used_mcp_ids = saved.used_mcp_ids;
            (saved.triage, Some(saved.plan))
        }
        (None, Some(saved)) => {
            info!(
                run_id,
                "Continuation: planning again from this run's own triage"
            );
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                "Continued planning with this run's own triage",
            )
            .await;
            used_mcp_ids = saved.used_mcp_ids;
            (saved.triage, None)
        }
        (None, None) => {
            // --- Pass 1: Triage ---
            check_cancelled(state, &msg.team_id, run_id).await?;
            update_pass(state, &msg.team_id, run_id, "triage").await?;
            let pass_start = std::time::Instant::now();
            let usage_before = usage.clone();
            let mut triage_result = if provider.on_machine() {
                triage::by_rule(msg)
            } else {
                triage::run(state, msg, &github, &provider, usage).await?
            };
            write_pass_trace(
                state,
                &msg.team_id,
                run_id,
                "triage",
                pass_start,
                &usage_before,
                usage,
                None,
            )
            .await;
            save_checkpoint(state, &msg.team_id, run_id, "triage", "", 0, usage).await;
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &if provider.on_machine() {
                    "Read the ticket. The person's machine reads the code and plans".to_string()
                } else {
                    format!("Triaged as {} complexity", triage_result.complexity)
                },
            )
            .await;
            info!(run_id, "Triage complete");

            // --- Resolve external references via MCP tools ---
            if !provider.on_machine()
                && !mcp_plugins.is_empty()
                && !state.config.mcp_proxy_function_name.is_empty()
            {
                let external_context =
                    resolve::run(state, msg, &mcp_plugins, &provider, usage).await;
                if !external_context.is_empty() {
                    triage_result.summary.push_str(&external_context);
                    used_mcp_ids = mcp_server_ids.clone();
                    info!(run_id, "Resolved external references via MCP");
                }
            }

            // Inject agent memory context into triage summary
            if !memory_context.is_empty() {
                triage_result.summary.push_str("\n\n");
                triage_result.summary.push_str(&memory_context);
                info!(run_id, "Injected agent memory context");
            }
            save_run_triage(
                state,
                msg,
                run_id,
                &triage_result,
                &used_mcp_ids,
                provider.on_machine(),
            )
            .await;
            (triage_result, None)
        }
    };
    // The kind of work the run is, once triage has read it: the strategy
    // was picked before, and its outcomes are kept per kind from here.
    if !msg.same_run() {
        earned::note_work(state, &msg.team_id, run_id, &triage_result.complexity).await;
    }
    // A risky ticket the allocator's record says two lighter attempts pay
    // for is tried twice: the second attempt starts as its own run, and this
    // one keeps its half of the budget (`passes::two_attempts`).
    if two_attempts::maybe_pair(
        state,
        msg,
        run_id,
        &triage_result.complexity,
        history
            .own_open_pr(&format!("{}/{}", msg.repo_owner, msg.repo_name))
            .is_some(),
    )
    .await
    {
        msg.coder_learning = format!(
            "{}{coder_memory}",
            rewards::coder_learning_as(
                state,
                &msg.team_id,
                &format!("{}/{}", msg.repo_owner, msg.repo_name),
                run_id,
                &format!("{} {}", msg.title, common::truncate_str(&msg.body, 1500)),
                earned_agent,
                "",
            )
            .await
            .implement
        );
    }
    // May be upgraded by the plan-size valve below — triage classifies blind.
    let mut effective_complexity = triage_result.complexity.clone();
    update_progress_comment(
        &github,
        &msg.repo_owner,
        &msg.repo_name,
        progress_comment_id,
        "plan",
        run_id,
    )
    .await;

    // --- Evidence: a run started from a log finding reads the logs and the
    // ECS service behind them before planning, and every agent gets it ---
    let mut log_ev = log_evidence::gather_for_run(state, msg).await;
    // --- Evidence: a run an alert rule started for an AWS WAF alarm reads
    // the requests the alarm's rule matched (sampled requests, TLS
    // fingerprints from the web ACL's logs) before planning; it joins the
    // ticket as data ---
    if let Some(ev) = alarm_evidence_for_run(state, msg).await {
        let note = if ev.contains(common::aws_role_reads::ITEM_LABEL) {
            format!(
                "Read what the alarm's WAF rule matched that the AWS role allows; the rest is the \
                 install's setup item \"{}\", not a question on this run.",
                common::aws_role_reads::ITEM_LABEL
            )
        } else {
            "Read the requests the alarm's WAF rule matched (sampled requests and the web ACL's logs)."
                .to_string()
        };
        add_progress_note(state, &msg.team_id, run_id, &note).await;
        msg.body = common::alarm_evidence::with_evidence(&msg.body, &ev);
    }
    if let Some(ev) = log_ev.as_ref() {
        log_evidence::save(state, &msg.team_id, run_id, ev).await;
        add_progress_note(state, &msg.team_id, run_id, &log_evidence::summary_note(ev)).await;
        msg.team_instructions = log_evidence::with_instructions(&msg.team_instructions, ev);
    }
    // --- Evidence: a ticket about a failing or flaky test (the model reads
    // it) gets the failing run's report read now, while it is still kept,
    // and its pass counts; every agent gets them with the rules ---
    let test_ev = test_fix::for_run(state, msg, &github, &provider, usage, run_id).await;
    if let Some(ev) = test_ev.as_ref() {
        msg.team_instructions = test_fix::with_instructions(&msg.team_instructions, ev);
    }
    // --- The ticket's own diagnosis: a ticket that states its root cause,
    // a fix plan and acceptance criteria is followed, and a stop must quote
    // evidence that contradicts it (see stop_gate) ---
    let thread: String = history
        .notes
        .iter()
        .map(|n| format!("{}: {}", n.author, n.text))
        .collect::<Vec<_>>()
        .join("\n");
    let diagnosis = stop_gate::diagnosis(state, &provider, msg, run_id, &thread, usage).await;
    msg.team_instructions = stop_gate::with_diagnosis(&msg.team_instructions, &diagnosis);
    if diagnosis.complete() {
        add_progress_note(
            state,
            &msg.team_id,
            run_id,
            "The ticket states its root cause, fix plan and acceptance criteria: following them",
        )
        .await;
    }
    // --- Existing work: an open pull request (anyone's) that already fixes
    // this ends the run as covered by it, before any work starts. CoderHelm's
    // own one that lacks part of the ticket doesn't: the run builds what it
    // lacks on its branch and carries it there (see `covering`) ---
    let mut continue_in: Option<(covering::Remembered, stack::Dependency)> = None;
    if !resumed_plan && (plan_resume.is_none() || reads_now) {
        // A retry on a ticket an earlier run ended as covered keeps that
        // decision while its pull request is open and nobody wrote since:
        // decided here, before anything is built, never by building a
        // duplicate and finding out when the pull request is about to open.
        if let Some(rec) = covered_retry(state, msg, &github, &history).await {
            let mut rec = rec;
            rec.note = common::stop_rules::covering::retried_note(&rec);
            covering::finish(state, msg, run_id, &github, &rec, usage, start).await;
            close_memory(state, agent_memory.take()).await;
            return Ok(());
        }
        // A pull request for the ticket that already merged gets the same
        // verdict as an open one (`common::merged_ticket`): all of the work
        // ends the run as covered by it, part of it leaves only the rest to
        // build.
        if let MergedWork::Ended = merged_work(
            state, msg, run_id, &github, &provider, &history, &diagnosis, usage, start,
        )
        .await
        {
            close_memory(state, agent_memory.take()).await;
            return Ok(());
        }
        let (tests, specs, failure) = existing_work_inputs(test_ev.as_ref());
        if let Some(covered) = stop_gate::existing_work(
            state,
            &provider,
            usage,
            msg,
            &github,
            run_id,
            "",
            &own_pr_numbers(&history, &msg.repo_owner, &msg.repo_name),
            &decided_prs(&history),
            &tests,
            &specs,
            &[],
            &failure,
        )
        .await
        {
            match covering::builds_on(state, msg, &github, &covered).await {
                Some(dep) => {
                    add_progress_note(
                        state,
                        &msg.team_id,
                        run_id,
                        &covering::builds_on_note(&covered, &dep),
                    )
                    .await;
                    continue_in = Some((covering::Remembered::of(&covered), dep));
                }
                None => {
                    let repo_full = format!("{}/{}", msg.repo_owner, msg.repo_name);
                    let inputs = covering::Inputs {
                        ticket: msg.ticket_id.clone(),
                        ticket_line: covering::ticket_line(msg),
                        run_branch: None,
                        unfinished: Vec::new(),
                        earlier: history.own_open_pr(&repo_full).map(|p| p.number),
                    };
                    match covering::run(
                        state, msg, &github, &provider, usage, run_id, start, &covered, &inputs,
                    )
                    .await?
                    {
                        covering::Next::Ended => {
                            close_memory(state, agent_memory.take()).await;
                            return Ok(());
                        }
                        covering::Next::Normal => {}
                    }
                }
            }
        }
    }

    // A security ticket whose bumps go through a JavaScript lockfile is a
    // dependency fix run (`dep_fix`): the rules plan it (no planner, never a
    // documentation task), the sandbox verifies every bump with the
    // repository's own checks before anything is pushed, and the coder only
    // changes the call sites of a major the run must fix.
    let mut dep_run = dep_fix::start(state, msg, &github, run_id).await;
    let mut dep_mechanical = false;
    if let Some(run) = &dep_run {
        info!(
            run_id,
            bumps = run.plan.bumps.len(),
            deferred = run.plan.deferred.len(),
            "Dependency fix run: planned by the rules"
        );
    }

    // --- Pass 2: Plan ---
    check_cancelled(state, &msg.team_id, run_id).await?;
    read_ticket_comments(state, msg, run_id, usage).await?;
    // How far planning got: saved from here on, so a step that runs out of
    // time while planning continues in a fresh step (see `steps::Gate::Plan`)
    // instead of failing with nothing committed. A continuation past
    // planning (its own plan, no planning state) has a final plan, and plans
    // nothing: the run page shows the pass the run is really on.
    let plan_final = resumed_plan && plan_resume.as_ref().is_none_or(|p| p.checked);
    if !plan_final {
        update_pass(state, &msg.team_id, run_id, "plan").await?;
    }
    let mut ps = plan_resume.clone().unwrap_or_else(|| {
        steps::PlanState::new(&msg.repo_owner, &msg.repo_name, &msg.base_branch)
    });
    if !resumed_plan {
        ps.plans_from(chrono::Utc::now().timestamp_millis());
    }
    if !plan_final {
        steps::save_plan(state, &msg.team_id, run_id, &ps).await;
    }
    // A plan made in a repository that is already settled (after a switch)
    // checks its files in its own one send-back.
    let settled_repo = ps.switched;
    let pass_start = std::time::Instant::now();
    let usage_before = usage.clone();

    // Compute context hash to detect ticket changes (body, images)
    let context_hash = plan::compute_ticket_context_hash(msg);

    // Earlier attempts at the same feature in the run's repository (pull
    // requests and branches for the ticket, the tickets it names, similar
    // titles), read before planning; the run's branch always starts from
    // the default branch, never from one of them (see feature::prior).
    if !is_internal_ticket(&msg.ticket_id) && msg.continuation == 0 {
        history.prior = feature::find_attempts(&github, msg, "", &history.prs).await;
        if history
            .prior
            .attempts
            .iter()
            .any(|a| a.branch == msg.base_branch)
        {
            let default_branch = github
                .get_default_branch(&msg.repo_owner, &msg.repo_name)
                .await
                .unwrap_or_default();
            let base = feature::prior::fresh_base(
                &msg.base_branch,
                &default_branch,
                &history.prior.attempts,
            )
            .to_string();
            msg.base_branch = base;
        }
    }
    // A ticket that depends on another open pull request builds on its
    // branch (stacked), on every attempt, never copying its commits.
    let mut stacked_on = if is_internal_ticket(&msg.ticket_id) {
        None
    } else {
        let own: Vec<String> = history
            .prior
            .attempts
            .iter()
            .map(|a| a.branch.clone())
            .collect();
        stack::for_ticket(&github, msg, &own).await
    };
    if stacked_on.is_none() {
        stacked_on = kept_stack.filter(|d| d.branch == msg.base_branch);
    }
    // Building what CoderHelm's own covering pull request lacks: on its
    // branch, so the work goes onto it without copying anything.
    if let Some((_, dep)) = &continue_in {
        msg.base_branch = dep.branch.clone();
        stacked_on = Some(dep.clone());
    }
    if let Some(d) = &stacked_on {
        let repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
        let run = (msg.team_id.as_str(), run_id);
        local_run::theirs::builds_on(&local_run::tables(state), run, (&repo, d.number)).await?;
    }

    // The ticket's history (read before the repo was chosen) goes to the
    // planner.
    if !history.prior.is_empty() {
        info!(
            run_id,
            attempts = history.prior.attempts.len(),
            "Earlier attempts at this feature — the planner gets them"
        );
    }
    if !history.is_empty() || !history.prior.is_empty() {
        msg.ticket_history_note = Some(format!(
            "{}{}",
            history.planner_note(),
            history.prior.note()
        ));
        info!(
            run_id,
            earlier_runs = history.runs.len(),
            closed_unmerged = history.closed_unmerged().len(),
            earlier_prs = history.prs.len(),
            notes = history.notes.len(),
            "Ticket has history — the planner gets it"
        );
    }
    // Commits somebody made on an earlier run's branch: the plan builds on
    // them and the code goes on top of them (`kept_work`). Work this run
    // has on a branch already is found by its checkpoint.
    let coding_on = checkpoint.as_ref().is_some_and(|(_, b, _)| !b.is_empty());
    let kept_work =
        if coding_on || dep_run.is_some() || common::security_fixes::is_ticket(&msg.ticket_id) {
            None
        } else {
            let own = match plan_on.as_str() {
                "" => None,
                on => kept_work::own(state, msg, run_id, &github, on).await?,
            };
            match own {
                Some(k) => Some(k),
                None => kept_work::find(state, msg, run_id, &github, &history).await?,
            }
        };
    if let Some(k) = &kept_work {
        let note = msg.ticket_history_note.get_or_insert_default();
        let changes = k.branch == plan_on;
        note.push_str(&if changes {
            k.note_to_change()
        } else {
            k.note()
        });
    }
    // The cached plan is reused only when nothing that can change it has
    // changed: the ticket, what memory recalled (lessons), the history, and
    // the planner itself, and the team agents that review plans.
    let review_key = skills::plan_review_key(state, &msg.team_id).await;
    // A starting approach the person saw changes the plan too.
    let approach_key = plan::approach_digest(state, msg).await;
    let plan_key = plan::plan_cache_key(
        &context_hash,
        &memory_context,
        &format!(
            "{}{}{approach_key}{}",
            history.digest(),
            common::run_questions::digest(&msg.answers),
            kept_work.as_ref().map_or("", |k| k.head.as_str())
        ),
        &msg.team_instructions,
        &review_key,
    );
    msg.plan_cache_key = Some(plan_key.clone());

    // Try to reuse existing plan from S3 (same ticket, repo, and content).
    // A continuation already has its own plan and never looks it up by key.
    let lookup = if resumed_plan {
        PlanLookup {
            plan: None,
            hash_changed: false,
            previous_ticket_text: None,
        }
    } else {
        load_existing_plan(
            state,
            &msg.team_id,
            &msg.ticket_id,
            &msg.repo_owner,
            &msg.repo_name,
            &context_hash,
            &plan_key,
        )
        .await
    };
    // The ticket changed ONLY when a stored hash exists and differs. A missing
    // plan (first run) or a finished plan (no unchecked tasks) is not a ticket
    // change; treating it as one sent untouched re-runs down the "ticket
    // updated" path.
    let context_changed = lookup.hash_changed;
    let previous_ticket_text = lookup.previous_ticket_text;
    // An earlier run's plan that was the ticket's deliverable (findings,
    // with the follow-up tickets they call for) is taken up again by a new
    // run of the unchanged ticket, whatever else its key says (history,
    // lessons): the findings stand, and the new run files what is left of
    // its drafts instead of planning again and drafting them anew.
    let findings_plan = if !resumed_plan
        && words.is_empty()
        && !msg.same_run()
        && !context_changed
        && dep_run.is_none()
        && kept_work.is_none()
        && lookup
            .plan
            .as_ref()
            .is_none_or(|p| !p.tasks.contains("- [ ]"))
    {
        let prefix = openspec_prefix(
            &msg.team_id,
            &msg.ticket_id,
            &msg.repo_owner,
            &msg.repo_name,
        );
        match lookup.plan.clone() {
            Some(p) => Some(p),
            None if saved_plan_dropped(state, &msg.team_id, &prefix).await => None,
            None => load_cached_plan_files(state, &prefix, None).await,
        }
        .filter(followups::reusable_findings)
    } else {
        None
    };
    let mut plan_was_reused = false;
    // AWS reads refused from here on are the plan's (`plan_aws_ask`), and
    // those since it was started when an earlier step wrote it.
    let plan_started_ms = match ps.started_ms {
        0 => chrono::Utc::now().timestamp_millis(),
        since => since,
    };
    let mut plan_result = if let Some(run) = dep_run.as_ref() {
        // The bump list is the plan: one task per lockfile, kept as this
        // run's own so a continuation reads the same one. It comes first: a
        // retry of a run planned the old way never takes up that plan.
        let plan = dep_fix::plan_result(run, false);
        dep_fix::save_plan_files(state, msg, run_id, &plan).await;
        add_progress_note(
            state,
            &msg.team_id,
            run_id,
            &format!(
                "Dependency fix: {} bump(s) in {} risk batch(es); {} deferred by the rules",
                run.plan.bumps.len(),
                run.plan.batches().len(),
                run.plan.deferred.len()
            ),
        )
        .await;
        plan
    } else if let Some(plan) = own_plan {
        plan_was_reused = true;
        plan
    } else if let Some(plan) = findings_plan {
        plan_was_reused = true;
        info!(
            run_id,
            "Taking up the earlier run's findings: filing its follow-ups instead of planning again"
        );
        add_progress_note(
            state,
            &msg.team_id,
            run_id,
            "Took up the earlier run's findings and follow-up drafts instead of planning again",
        )
        .await;
        plan::mark_plan_run(state, msg, run_id).await;
        plan
    } else if let Some(plan) = lookup.plan {
        // Reuse if plan has content AND has unchecked tasks (not a completed plan from a previous run)
        let has_unchecked = plan.tasks.contains("- [ ]");
        if !plan.tasks.is_empty() && !plan.design.is_empty() && has_unchecked {
            plan_was_reused = true;
            info!(run_id, "Reusing existing plan from S3 — ticket unchanged");
            add_progress_note(state, &msg.team_id, run_id, "Reused existing plan").await;
            // A continuation of this run picks this plan up as its own.
            plan::mark_plan_run(state, msg, run_id).await;
            plan
        } else {
            match plan::run(
                state,
                msg,
                &github,
                &triage_result,
                &repo_instructions,
                &provider,
                usage,
                run_id,
                &history,
                settled_repo,
            )
            .await
            {
                Ok(p) => p,
                // The person's machine writes the plan: this step ends here.
                Err(e) if local_run::plan_here::offered(e.as_ref()) => {
                    close_memory(state, agent_memory.take()).await;
                    return Ok(());
                }
                Err(e) => return Err(e),
            }
        }
    } else {
        match plan::run(
            state,
            msg,
            &github,
            &triage_result,
            &repo_instructions,
            &provider,
            usage,
            run_id,
            &history,
            settled_repo,
        )
        .await
        {
            Ok(p) => p,
            // The person's machine writes the plan: this step ends here.
            Err(e) if local_run::plan_here::offered(e.as_ref()) => {
                close_memory(state, agent_memory.take()).await;
                return Ok(());
            }
            Err(e) => return Err(e),
        }
    };
    // Planned for this run: a plan written again in this step (a switch
    // of repository, a file mismatch) is written here, never offered to a
    // machine again (`local_run::plan_here`).
    msg.plan_on = Some(local_run::plan_here::PLANNED.to_string());
    if !resumed_plan {
        write_pass_trace(
            state,
            &msg.team_id,
            run_id,
            "plan",
            pass_start,
            &usage_before,
            usage,
            None,
        )
        .await;
        // A continuation keeps the checkpoint it resumed from (its branch):
        // overwriting it with "plan" would strand the work if it timed out
        // again before implement saved a new one.
        save_checkpoint(state, &msg.team_id, run_id, "plan", "", 0, usage).await;
        add_progress_note(state, &msg.team_id, run_id, "Plan generated").await;
        // Scope is decided once, here, from the ticket's criteria and the
        // plan, before any code; every later round is held to it.
        scope_ledger::load_or_seed(
            state,
            &msg.team_id,
            run_id,
            msg,
            &plan_result,
            &scope_ledger::people(msg, &[]),
        )
        .await;
    }
    if !plan_final {
        if !plan_was_reused {
            ps.planned(&open_gaps_of(&plan_result));
        }
        steps::save_plan(state, &msg.team_id, run_id, &ps).await;
    }
    if !resumed_plan && !words.is_empty() {
        words::planned(state, msg, run_id).await?;
    }
    info!(run_id, "Plan complete");
    update_progress_comment(
        &github,
        &msg.repo_owner,
        &msg.repo_name,
        progress_comment_id,
        "implement",
        run_id,
    )
    .await;

    // A plan with no decision (one saved before the planner settled every
    // missing decision itself) decides from its own tasks; never by asking
    // a person where the fix belongs.
    if plan_result.fix.is_none() {
        plan_result.fix = fix_location::fallback(
            triage_result.intent,
            &plan_result.tasks,
            no_decision_reason(dep_run.is_some()),
        );
    }
    // A machine's planner settled what kind of work this is
    // (`triage::as_planned`): the later passes hold the change to that.
    if let Some(d) = plan_result.fix.as_ref().filter(|_| provider.on_machine()) {
        triage_result.intent = d.intent;
    }

    // --- Repo check, before anything is decided on this plan ---
    // A plan written against the wrong repo (its files live in another
    // one) is planned again in the right repo before its decision counts or
    // a branch is made; a plan naming files that don't exist is planned
    // again once, and never implemented while they still don't.
    // A continuation's plan passed this check when the run first made it
    // (unless the run handed off while planning: then the checks it hadn't
    // done yet run now). The checks re-plan at most once in all
    // (`steps::MAX_PLAN_REPLANS`): a switch plans once in the new repository,
    // with the file check in that plan's one send-back, and a file mismatch
    // plans once more only when no switch did.
    let mut early_validation: Option<PlanValidation> = None;
    if !plan_final && !plan_result.tasks.trim().is_empty() {
        let team_repos = plan::fetch_team_repos(state, &msg.team_id).await;
        let mut v = validate_plan(
            &plan_result,
            &github,
            &msg.repo_owner,
            &msg.repo_name,
            &msg.base_branch,
            state,
            &msg.team_id,
            &team_repos,
            &provider,
            usage,
        )
        .await;
        // A person's machine planned with the repository open, and codes in
        // it: neither a switch nor a file tag is planned again here.
        let switch_to = v.switch_repo.take().filter(|_| !provider.on_machine());
        // The repo the ticket names as its own is never left for one the
        // plan merely mentions more: work the plan puts in another repo
        // goes there as a linked pull request (`infra_repo::link_named_change`).
        let blocked = switch_to
            .as_deref()
            .and_then(|to| repo_pick::switch_blocked(named_repo.as_deref(), to));
        if let (Some(named), Some(to)) = (blocked, switch_to.as_deref()) {
            stay_in_named_repo(state, msg, run_id, named, to, &v.switch_reason).await;
        } else if let Some(again) = switch_to
            .as_ref()
            .filter(|_| ps.switched || !ps.may_replan())
        {
            warn!(run_id, suggested = %again, "Repo check suggests switching again — staying");
        } else if let Some(better_repo) = switch_to {
            if switch_run_repo(
                state,
                msg,
                run_id,
                &github,
                &better_repo,
                &v.switch_reason,
                named_repo.as_deref(),
            )
            .await
            {
                ps.switched = true;
                ps.replans = ps.replans.saturating_add(1);
                ps.repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
                ps.base_branch = msg.base_branch.clone();
                steps::save_plan(state, &msg.team_id, run_id, &ps).await;
                plan_was_reused = false;
                // The repo the run uses now is the one CoderHelm picked; a
                // note naming the repo it left would point people at the
                // wrong place.
                auto_pick = Some(repo_pick::switched_pick(&better_repo, &v.switch_reason));
                // The new repo's own instructions and memory (its lessons)
                // go into the plan made there.
                repo_instructions =
                    load_repo_instructions(&github, &msg.repo_owner, &msg.repo_name).await;
                msg.coder_learning = rewards::coder_learning_as(
                    state,
                    &msg.team_id,
                    &format!("{}/{}", msg.repo_owner, msg.repo_name),
                    run_id,
                    &format!("{} {}", msg.title, common::truncate_str(&msg.body, 1500)),
                    earned_agent,
                    "",
                )
                .await
                .implement;
                msg.team_instructions = run_team_instructions(state, msg).await;
                if let Some(ev) = log_ev.as_ref() {
                    msg.team_instructions =
                        log_evidence::with_instructions(&msg.team_instructions, ev);
                }
                if let Some(ev) = test_ev.as_ref() {
                    msg.team_instructions = test_fix::with_instructions(&msg.team_instructions, ev);
                }
                msg.team_instructions =
                    stop_gate::with_diagnosis(&msg.team_instructions, &diagnosis);
                close_memory(state, agent_memory.take()).await;
                agent_memory =
                    AgentMemory::open(state, &msg.team_id, &msg.repo_owner, &msg.repo_name).await;
                if let Some(mem) = agent_memory.as_mut() {
                    let ctx = mem
                        .recall_context(&format!("{} {} {}", msg.title, msg.body, msg.repo_name), 5)
                        .await;
                    let coder = record_memory_use(state, msg, run_id, mem).await;
                    msg.coder_learning.push_str(&coder.text);
                    coder_memory_ids = coder.ids();
                    if !ctx.is_empty() {
                        triage_result.summary.push_str("\n\n");
                        triage_result.summary.push_str(&ctx);
                    }
                    msg.plan_cache_key = Some(plan::plan_cache_key(
                        &context_hash,
                        &format!("{memory_context}{ctx}"),
                        &format!(
                            "{}{}{approach_key}",
                            history.digest(),
                            common::run_questions::digest(&msg.answers)
                        ),
                        &msg.team_instructions,
                        &review_key,
                    ));
                }
                plan_result = plan::run(
                    state,
                    msg,
                    &github,
                    &triage_result,
                    &repo_instructions,
                    &provider,
                    usage,
                    run_id,
                    &history,
                    true,
                )
                .await?;
                ps.planned(&open_gaps_of(&plan_result));
                steps::save_plan(state, &msg.team_id, run_id, &ps).await;
                v = validate_plan(
                    &plan_result,
                    &github,
                    &msg.repo_owner,
                    &msg.repo_name,
                    &msg.base_branch,
                    state,
                    &msg.team_id,
                    &team_repos,
                    &provider,
                    usage,
                )
                .await;
                if let Some(again) = v.switch_repo.take() {
                    warn!(run_id, suggested = %again, "Repo check suggests switching again — staying");
                }
            }
        }
        let codes = !provider.on_machine()
            && !plan_result.tasks.starts_with("NO_CHANGES_NEEDED:")
            && !plan_result.tasks.starts_with("CLARIFICATION_NEEDED:")
            && matches!(
                fix_location::route_for_plan(plan_result.fix.as_ref(), &plan_result.tasks),
                fix_location::Route::Code | fix_location::Route::CodeAndOutside
            );
        if codes && (!v.missing_files.is_empty() || !v.file_problems.is_empty()) && ps.may_replan()
        {
            info!(
                run_id,
                missing = ?v.missing_files,
                tags = ?v.file_problems,
                "Plan names files that don't match the repository — planning again"
            );
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &format!(
                    "Plan named {} files that don't match {}/{} (missing, or new files that already exist) — planning again",
                    v.missing_files.len() + v.file_problems.len(),
                    msg.repo_owner,
                    msg.repo_name
                ),
            )
            .await;
            let mut corrected = msg.clone();
            corrected.body.push_str(&feature::plan_files::replan_note(
                &v.missing_files,
                &v.file_problems,
                &format!("{}/{}", msg.repo_owner, msg.repo_name),
            ));
            plan_was_reused = false;
            plan_result = plan::run(
                state,
                &corrected,
                &github,
                &triage_result,
                &repo_instructions,
                &provider,
                usage,
                run_id,
                &history,
                true,
            )
            .await?;
            // Counted once it finished: a step that runs out of time during
            // it resumes by making this re-plan, not by skipping it.
            ps.replans = ps.replans.saturating_add(1);
            ps.planned(&open_gaps_of(&plan_result));
            steps::save_plan(state, &msg.team_id, run_id, &ps).await;
            restore_plan_hash(state, msg, &context_hash).await;
            v = validate_plan(
                &plan_result,
                &github,
                &msg.repo_owner,
                &msg.repo_name,
                &msg.base_branch,
                state,
                &msg.team_id,
                &team_repos,
                &provider,
                usage,
            )
            .await;
            v.switch_repo = None;
        }
        // Files that still don't match after the one re-plan (this check's,
        // or the switch's, whose one send-back carried the file check) are
        // never implemented.
        if codes && (!v.missing_files.is_empty() || !v.file_problems.is_empty()) {
            warn!(run_id, missing = ?v.missing_files, tags = ?v.file_problems, "Plan still names files that don't match the repository — not implementing");
            let decision = fix_location::FixDecision {
                fix_location: fix_location::FixLocation::Unknown,
                cause: format!(
                    "The plan for this ticket names files that don't match {}/{} ({}), \
                         even after planning again, so I stopped before changing any code. \
                         The ticket may belong in another repository.",
                    msg.repo_owner,
                    msg.repo_name,
                    v.missing_files
                        .iter()
                        .cloned()
                        .chain(
                            v.file_problems
                                .iter()
                                .map(feature::plan_files::Problem::line)
                        )
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
                ..Default::default()
            };
            let proposed = unknown_fix_questions(&decision, &msg.answers, &plan_result.tasks);
            let mut picture =
                stop_judge::ask_picture("plan_files", &decision.cause, msg, &proposed);
            picture.plan = plan_result.tasks.clone();
            let judged = stop_judge::decide(
                state,
                &provider,
                usage,
                &msg.team_id,
                &stop_judge::run_subject(run_id),
                "",
                picture,
            )
            .await;
            if !judged.proceeds() {
                // An ask (`Route::Ask` with a judged stop): never the
                // outside path, so it always ends here.
                let _ = finish_without_code(
                    state,
                    msg,
                    run_id,
                    &github,
                    &decision,
                    fix_location::Route::Ask,
                    &plan_result.tasks,
                    usage,
                    start,
                    &used_mcp_ids,
                    Some(&judged),
                )
                .await;
                close_memory(state, agent_memory.take()).await;
                return Ok(());
            }
            info!(
                run_id,
                "Stop judge: code the plan's files on an assumption instead of asking"
            );
        }
        early_validation = Some(v);
    }
    if resumed_plan && !plan_was_reused {
        // Planned anew: what the earlier plan owed is gone.
        plan_continue::forget(state, &msg.team_id, run_id).await;
    }
    if !plan_final {
        // The plan is final: a step that runs out of time from here resumes
        // from it without checking it again.
        ps.checked = true;
        steps::save_plan(state, &msg.team_id, run_id, &ps).await;
    }
    // The run's own budget is for building the plan: it starts here.
    earned::building_starts(state, &msg.team_id, run_id).await;

    // --- Guard: a malformed/truncated plan must not proceed to implement ---
    // parse_openspec_files returns empty strings for any fence the model
    // omitted; an empty task list used to flow straight into implement and
    // produce a guaranteed zero-change run.
    // Where the fix belongs, as the planner decided it from what it looked up.
    let mut fix_route = fix_location::route_for_plan(plan_result.fix.as_ref(), &plan_result.tasks);
    // The ticket's history holds the plan: no second pull request after
    // CoderHelm learned the fix is outside the code, or after its PR was
    // closed unmerged, unless the plan answers why (see ticket_history).
    if !plan_result.tasks.starts_with("NO_CHANGES_NEEDED:")
        && !plan_result.tasks.starts_with("CLARIFICATION_NEEDED:")
    {
        if let ticket_history::Guard::Stop {
            route,
            decision,
            why,
        } = history.guard(plan_result.fix.as_ref(), &context_hash)
        {
            info!(run_id, why = %why, "Ticket history holds the plan — no code change");
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &format!("No new pull request: {why}"),
            )
            .await;
            plan_result.fix = Some(*decision);
            fix_route = route;
        }
    }
    // A missing decision is not a directive: a plan with no decision and
    // no tasks is a malformed plan (a planner failure), never a question.
    let plan_is_directive = plan_result.tasks.starts_with("NO_CHANGES_NEEDED:")
        || plan_result.tasks.starts_with("CLARIFICATION_NEEDED:")
        || (plan_result.fix.is_some()
            && matches!(
                fix_route,
                fix_location::Route::OutsideOnly | fix_location::Route::Ask
            ));
    // A plan the planner couldn't complete, even after it was asked for
    // just the missing files (see `plan_sections`), is planned again in a
    // fresh step, and only then reported, as CoderHelm's own failure.
    if let Some(why) = plan_sections::unusable(&plan_result).filter(|_| !plan_is_directive) {
        warn!(run_id, why = %why, "Plan not usable after its repairs");
        close_memory(state, agent_memory.take()).await;
        return plan_again_or_stop(state, msg, run_id, &mut ps, &why).await;
    }

    // Follow-up tickets the ticket's deliverable asks for are CoderHelm's,
    // and a plan step that asks a person to connect a system CoderHelm
    // reaches becomes CoderHelm's. They are read here and filed only once
    // the plan is final: when the run ends with it (below), or right before
    // it is implemented (`followups_due` at the implement pass). A plan a
    // later check sends back files nothing, so planning again never files
    // twice; and filing reads what is already filed for the ticket first,
    // so a retry never files a topic twice either.
    let mut followups_due: Option<followups::Due> = None;
    if !plan_result.tasks.starts_with("NO_CHANGES_NEEDED:")
        && !plan_result.tasks.starts_with("CLARIFICATION_NEEDED:")
    {
        let proposal = plan_result.proposal.clone();
        if let Some(decision) = plan_result.fix.as_mut() {
            followups_due = followups::prepare(state, msg, run_id, decision, &proposal).await;
            // A plan whose deliverable is its findings (an audit, a
            // question, follow-ups with nothing left for a person) is
            // final and ends here, delivered: the follow-ups filed, the
            // findings on the ticket. It never asks, and never plans again.
            if matches!(
                fix_route,
                fix_location::Route::OutsideOnly | fix_location::Route::Ask
            ) && followups::delivers_findings(
                decision,
                &plan_result.tasks,
                &msg.answers,
                followups_due.is_some(),
            ) {
                let settled = match followups_due.take() {
                    Some(due) => Some(
                        followups::file(
                            state,
                            &github,
                            msg,
                            run_id,
                            decision,
                            due,
                            Some(followups::Judge {
                                provider: &provider,
                                usage,
                            }),
                        )
                        .await,
                    ),
                    None => None,
                };
                followups::finish_delivered(
                    state,
                    msg,
                    run_id,
                    decision,
                    &proposal,
                    settled.as_ref(),
                    usage,
                    start,
                    &used_mcp_ids,
                )
                .await;
                close_memory(state, agent_memory.take()).await;
                return Ok(());
            }
        }
    }

    // Not knowing where the fix belongs is a question only when a person
    // alone can answer it: the stop judge decides first, on the whole
    // picture. A proceed codes what the plan's tasks name, on a written
    // assumption; with nothing to code it reports what was found.
    let mut fix_judged: Option<stop_judge::Judged> = None;
    if fix_route == fix_location::Route::Ask
        && !plan_result.tasks.starts_with("NO_CHANGES_NEEDED:")
        && !plan_result.tasks.starts_with("CLARIFICATION_NEEDED:")
    {
        if let Some(decision) = plan_result.fix.as_ref() {
            let proposed = unknown_fix_questions(decision, &msg.answers, &plan_result.tasks);
            let mut picture = stop_judge::ask_picture(
                "fix_location",
                &format!(
                    "the plan doesn't settle where the fix belongs: {}",
                    decision.cause.trim()
                ),
                msg,
                &proposed,
            );
            picture.plan = plan_result.tasks.clone();
            let judged = stop_judge::decide(
                state,
                &provider,
                usage,
                &msg.team_id,
                &stop_judge::run_subject(run_id),
                "",
                picture,
            )
            .await;
            if judged.proceeds() {
                let codes = !plan_result.tasks.trim().is_empty()
                    && !plan_result
                        .tasks
                        .trim_start()
                        .starts_with(fix_location::NO_CODE_CHANGE);
                fix_route = if codes {
                    fix_location::Route::Code
                } else {
                    fix_location::Route::OutsideOnly
                };
                info!(run_id, route = ?fix_route, "Stop judge: proceed instead of asking where the fix belongs");
            }
            fix_judged = Some(judged);
        }
    }

    // --- Check: is the fix outside the code? ---
    // The code works as designed and the outcome comes from data or settings
    // in another system: report the change to make there, open no PR. Not
    // sure which: report what was found and ask, rather than code around it.
    if !plan_result.tasks.starts_with("NO_CHANGES_NEEDED:")
        && !plan_result.tasks.starts_with("CLARIFICATION_NEEDED:")
        && matches!(
            fix_route,
            fix_location::Route::OutsideOnly | fix_location::Route::Ask
        )
    {
        // A plan with no decision even after the planner was asked again
        // and the plan's own tasks gave nothing to decide from is a planner
        // failure: never a question to a person about where the fix goes.
        let Some(mut decision) = plan_result.fix.clone() else {
            warn!(
                run_id,
                "Plan has no decision and nothing to decide from — planner failure"
            );
            close_memory(state, agent_memory.take()).await;
            return plan_again_or_stop(
                state,
                msg,
                run_id,
                &mut ps,
                "the plan carried no decision on where the fix belongs and its tasks name no \
                 files to decide from",
            )
            .await;
        };
        if decision.cause.trim().is_empty() {
            // A plan that codes nothing but wrote no decision: its one line
            // is what it found.
            decision.cause = plan_result
                .tasks
                .trim_start()
                .strip_prefix(fix_location::NO_CODE_CHANGE)
                .unwrap_or("")
                .trim()
                .to_string();
        }
        let ended = finish_without_code(
            state,
            msg,
            run_id,
            &github,
            &decision,
            fix_route,
            &plan_result.tasks,
            usage,
            start,
            &used_mcp_ids,
            fix_judged.as_ref(),
        )
        .await;
        match ended {
            // Sent back: this plan files nothing.
            NoCodeEnd::PlanAgain(why) => {
                close_memory(state, agent_memory.take()).await;
                return plan_again_or_stop(state, msg, run_id, &mut ps, &why).await;
            }
            // The run ends with this plan: it is final, so its follow-ups
            // are filed now, once.
            NoCodeEnd::Ended => {
                if let Some(due) = followups_due.take() {
                    followups::file(
                        state,
                        &github,
                        msg,
                        run_id,
                        &mut decision,
                        due,
                        Some(followups::Judge {
                            provider: &provider,
                            usage,
                        }),
                    )
                    .await;
                }
            }
            NoCodeEnd::Delivered => {
                let settled = match followups_due.take() {
                    Some(due) => Some(
                        followups::file(
                            state,
                            &github,
                            msg,
                            run_id,
                            &mut decision,
                            due,
                            Some(followups::Judge {
                                provider: &provider,
                                usage,
                            }),
                        )
                        .await,
                    ),
                    None => None,
                };
                followups::finish_delivered(
                    state,
                    msg,
                    run_id,
                    &decision,
                    &plan_result.proposal,
                    settled.as_ref(),
                    usage,
                    start,
                    &used_mcp_ids,
                )
                .await;
            }
        }
        close_memory(state, agent_memory.take()).await;
        return Ok(());
    }

    // A code change AND a change outside the code: the ticket hears about the
    // outside part now (the PR body carries it too), so a person can make it
    // while the code is written.
    // A fix from a log finding that also needs a change in another connected
    // repository (the infrastructure code that defines the task): that
    // repository gets its own linked pull request, when one defines the
    // resource and the team's permissions allow it.
    let mut approved_repos: Vec<String> = Vec::new();
    // Any other run whose plan puts part of the change in another connected
    // repository (an `other_repo` step, or the outside change naming that
    // repository) opens that pull request too, never a note that it "has to
    // be made there" with stand-in work in this one.
    // A code plan whose end-to-end list gives another repository a step is
    // the same: that repository gets its pull request in this run.
    let step_elsewhere = fix_route == fix_location::Route::Code
        && plan_result.fix.as_ref().is_some_and(|d| {
            let primary = format!("{}/{}", msg.repo_owner, msg.repo_name);
            d.end_to_end.iter().any(|s| {
                s.by == "other_repo"
                    && !s.repo.trim().is_empty()
                    && !s.repo.trim().eq_ignore_ascii_case(&primary)
            })
        });
    if (fix_route == fix_location::Route::CodeAndOutside || step_elsewhere)
        && plan_result.repo_tasks.is_empty()
    {
        let linked = match log_ev.as_ref().filter(|_| !step_elsewhere) {
            Some(ev) => {
                infra_repo::link_outside_change(
                    state,
                    &github,
                    &provider,
                    msg,
                    run_id,
                    &mut plan_result,
                    ev,
                    implement_deadline,
                )
                .await
            }
            None => {
                infra_repo::link_named_change(
                    state,
                    &provider,
                    msg,
                    run_id,
                    &mut plan_result,
                    implement_deadline,
                )
                .await
            }
        };
        if linked {
            fix_route = fix_location::Route::Code;
            if let Some(r) = plan_result.repo_tasks.get(1) {
                approved_repos.push(format!("{}/{}", r.owner, r.name).to_ascii_lowercase());
            }
        }
    }
    if fix_route == fix_location::Route::CodeAndOutside {
        // A note with steps CoderHelm does after the pull request opens is
        // posted once, then, with their results (see after_pr_outside_work).
        if let Some(decision) = plan_result.fix.as_ref().filter(|d| !has_coderhelm_steps(d)) {
            report_also_outside(state, msg, run_id, &github, decision).await;
        }
    } else if fix_route == fix_location::Route::Code {
        // The reviewer reads what the planner found when it judges the PR.
        if let Some(decision) = plan_result.fix.as_ref() {
            let _ = state
                .dynamo
                .update_item()
                .table_name(&state.config.runs_table_name)
                .key("team_id", attr_s(&msg.team_id))
                .key("run_id", attr_s(run_id))
                .update_expression("SET fix_location = :fl, fix_decision = :fd")
                .expression_attribute_values(":fl", attr_s(decision.effective_location().as_str()))
                .expression_attribute_values(
                    ":fd",
                    attr_s(&serde_json::to_string(decision).unwrap_or_default()),
                )
                .send()
                .await;
        }
    }
    // What only a person can answer goes to the ticket now (the PR carries
    // it too), so the answers can come while the code is written.
    if matches!(
        fix_route,
        fix_location::Route::Code | fix_location::Route::CodeAndOutside
    ) {
        if let Some(decision) = plan_result.fix.as_ref() {
            report_questions(state, msg, run_id, &github, decision).await;
        }
    }

    // --- A repository of the plan without a file to change ---
    // Asked once, for that repository only: its files, or why it needs no
    // change (`repo_part`). Before the machine or the cloud takes the plan,
    // so both build the same repositories.
    if plan_result.repo_tasks.iter().any(repo_part::needs_files)
        && Box::pin(repo_part::settle(
            &github,
            &provider,
            run_id,
            &mut plan_result,
            usage,
        ))
        .await
    {
        // A plan with nothing left anywhere ends just below with its reasons.
        if !plan_result.repo_tasks.is_empty() {
            save_checked_tasks(state, msg, run_id, &plan_result.tasks).await;
            let said = repo_part::ticket_note(&plan_result.repo_tasks);
            if !said.is_empty() {
                add_progress_note(state, &msg.team_id, run_id, &said).await;
                post_ticket_notice(
                    state,
                    msg,
                    run_id,
                    &github,
                    NOTICE_REPO_LEFT_OUT,
                    &said,
                    &said,
                    "A repository of the plan",
                    &[],
                )
                .await;
            }
        }
    }

    // --- Check: already done? ---
    // The code already does what was asked: its own visible outcome, with
    // the plan's reason on the run page, the open pull request this run was
    // continuing decided, and the alert or ticket answered (`no_change`).
    if plan_result.tasks.starts_with(no_change::SENTINEL) {
        // Nothing is left to do in any repository of the plan.
        plan_continue::forget(state, &msg.team_id, run_id).await;
        no_change::finish(
            no_change::Run {
                state,
                msg,
                run_id,
                github: &github,
                provider: &provider,
                voice: &voice,
                history: &history,
                auto_pick: auto_pick.as_ref(),
                start,
                mcp_ids: &used_mcp_ids,
            },
            &plan_result,
            usage,
        )
        .await;
        close_memory(state, agent_memory.take()).await;
        return Ok(());
    }

    // An AWS read the planner was refused is asked up front, before any
    // code, when the plan can't be built as written without it: the run
    // waits on one plain question with a grant button, never the coder
    // hitting the same refusal halfway. A finished plan that doesn't depend on the read
    // is built, and the read is one line in the run's notes. The stop judge
    // decides which, with the plan in view; when it gave no answer, a plan
    // with its fix decided and nothing open is built and any other asks.
    // Decided once for a plan, whichever step takes it up.
    let mut refused: Vec<common::aws_access::Need> = Vec::new();
    if !plan_result.tasks.starts_with("CLARIFICATION_NEEDED:")
        && !run_id.is_empty()
        && !ps.reads_settled
    {
        let needs = common::aws_access::store::needs_since(
            &state.dynamo,
            &state.config.settings_table_name,
            &msg.team_id,
            run_id,
            plan_started_ms,
        )
        .await;
        if let Some(ask) = plan_aws_ask(&needs, &msg.answers) {
            let picture = stop_judge::aws_reads_picture(
                &stop_judge::Work {
                    step: stop_judge::AWS_READS,
                    what: "plan",
                    title: &msg.title,
                    body: &msg.body,
                    written: &plan_in_short(&plan_result),
                },
                &needs,
            );
            if stop_judge::needs_aws_reads(
                state,
                &provider,
                usage,
                &msg.team_id,
                run_id,
                picture,
                !fix_is_decided(&plan_result),
            )
            .await
            {
                info!(
                    run_id,
                    "The plan needs an AWS read the role lacks: asking first"
                );
                // Written without the read: the run the grant starts plans
                // again with it, never builds this one.
                plan::drop_saved_plan(state, msg, run_id).await;
                plan_result.tasks = ask;
                refused = needs;
            } else {
                info!(run_id, "The plan doesn't need the AWS read it was refused");
                let note = stop_judge::aws_reads_note(
                    "plan",
                    &needs,
                    common::public_urls::app_url(&state.config.stage),
                );
                add_progress_note(state, &msg.team_id, run_id, &note).await;
            }
        }
    }

    // --- Check: clarification needed? ---
    // The planner's questions go to the stop judge first: it proceeds on a
    // written assumption unless only a person has the answer. A proceed
    // plans again once with the assumption as the answer; a plan that still
    // asks after that is a planner failure, never a question. A decision that
    // doesn't proceed is the one the run waits on: decided a second time, on a
    // picture without the question, it lost the grant the first one carried,
    // and granting the read never started the run again.
    let mut stops: Option<stop_judge::Judged> = None;
    if plan_result.tasks.starts_with("CLARIFICATION_NEEDED:") {
        let detail = plan_result
            .tasks
            .strip_prefix("CLARIFICATION_NEEDED:")
            .unwrap_or("")
            .trim()
            .to_string();
        let proposed = clarification_questions(&detail, &msg.answers);
        let mut picture = stop_judge::ask_picture(
            "plan",
            &format!("the planner asks before it can plan: {detail}"),
            msg,
            &proposed,
        );
        picture.plan = plan_result.design.clone();
        // The reads this plan was refused, not the run's earlier ones: they
        // choose the account the grant is for.
        picture.aws_needs = refused;
        let judged = stop_judge::decide(
            state,
            &provider,
            usage,
            &msg.team_id,
            &stop_judge::run_subject(run_id),
            "",
            picture,
        )
        .await;
        if judged.proceeds() {
            let assumed = stop_judge::assumed_answers(&judged, &proposed);
            info!(
                run_id,
                "Stop judge: plan on an assumption instead of asking"
            );
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &format!(
                    "Planning on an assumption instead of asking: {}",
                    judged.assumption().unwrap_or("")
                ),
            )
            .await;
            common::run_questions::merge(&mut msg.answers, &assumed);
            plan_result = plan::run(
                state,
                msg,
                &github,
                &triage_result,
                &repo_instructions,
                &provider,
                usage,
                run_id,
                &history,
                true,
            )
            .await?;
            if plan_result.tasks.starts_with("CLARIFICATION_NEEDED:") {
                close_memory(state, agent_memory.take()).await;
                let why = format!(
                    "the plan asked again after planning on the assumption \"{}\"",
                    judged.assumption().unwrap_or("")
                );
                return plan_again_or_stop(state, msg, run_id, &mut ps, &why).await;
            }
        } else {
            stops = Some(judged);
        }
    }
    if let Some(judged) = stops {
        let detail = plan_result
            .tasks
            .strip_prefix("CLARIFICATION_NEEDED:")
            .unwrap_or("")
            .trim();
        info!(
            run_id,
            detail, "Plan needs clarification from the ticket author"
        );

        // The judge's question (options, a default and a deadline), else
        // the planner's, one by one: on the ticket, and kept on the run so
        // its page lists them and takes answers.
        let questions =
            stop_judge::questions_for(&judged, &clarification_questions(detail, &msg.answers));
        // Stop rule 1, at the point the questions would be asked: one that
        // quotes the run's own tooling failing is never a question.
        if let Some(f) = questions.iter().find_map(|q| {
            common::stop_rules::tooling::from_text(&format!("{}\n{}", q.question, q.why))
        }) {
            close_memory(state, agent_memory.take()).await;
            return Err(f.reason().into());
        }
        let list_md = stop_judge::stop_text(&judged, &common::run_questions::markdown(&questions));
        let list_plain = stop_judge::stop_text(&judged, &common::run_questions::plain(&questions));
        let raw_github = format!(
            "❓ **Clarification needed**\n\n{list_md}\n\nReply here, or answer on the run page in \
             CoderHelm, and a new run starts with your answer."
        );
        let github_comment =
            formatter::format_with_voice(state, &voice, &raw_github, &provider, usage).await;
        let raw_jira = format!(
            "{list_plain}\n\nReply here, or answer on the run page in CoderHelm, and a new run starts with your answer."
        );
        let jira_comment =
            formatter::format_with_voice(state, &voice, &raw_jira, &provider, usage).await;
        ask_on_ticket(
            state,
            msg,
            run_id,
            &github,
            &questions,
            &github_comment,
            &jira_comment,
            "Clarification needed",
            &judged,
        )
        .await;

        // Mark the run as needs_input so a comment can re-trigger it
        let wait = if judged.hold().is_some() {
            stop_judge::wait_for(&judged, &questions, None, &ticket_url(msg))
        } else {
            wait_on_ticket(msg, &questions, detail)
        };
        mark_run_needs_input(
            state,
            msg,
            run_id,
            usage,
            start,
            &used_mcp_ids,
            &wait,
            &judged,
            supervisor::HumanOnly::AmbiguousTicket,
        )
        .await;

        close_memory(state, agent_memory.take()).await;
        return Ok(());
    }
    // The plan goes on, also when nothing was refused while it was made. A
    // read the coder is refused later is never the plan's: a run across
    // repositories keeps its planning state while it codes them.
    if ps.started_ms > 0 && !ps.reads_settled {
        ps.reads_settled = true;
        steps::save_plan(state, &msg.team_id, run_id, &ps).await;
    }

    // Given from For you with "Draft a plan first" (`common::foryou`): the
    // plan is shown and the run waits for the person's OK before any code.
    // Their own ask, so the judge settles it by rule: no default, no
    // deadline. An approval on the run page starts the next run, which
    // codes.
    //
    // A voyage item's plan waits the same way when the voyage's plan
    // approval asks for it (`voyage_run::plan_written`): no timer approves
    // it, and the voyage's approve page answers this run's question.
    // An approval is for the plan the person saw, never for a new one:
    // that one waits also when the ticket's plan was approved once.
    let unseen = plan_yes.waits();
    let because = match plan_yes {
        PlanYes::Gone => common::foryou::PLAN_GONE,
        PlanYes::Changed => common::foryou::PLAN_CHANGED,
        _ => "",
    };
    let approved = plan_yes == PlanYes::Given || (ticket_yes && !unseen);
    let given = common::foryou::read_given(
        &state.dynamo,
        &state.config.settings_table_name,
        &msg.team_id,
        &msg.ticket_id,
    )
    .await
    .filter(|g| g.plan_first && (!approved || g.approved_at == 0));
    let voyage_owner = if given.is_none() && !approved {
        voyage_run_live::plan_hold(state, msg, run_id, &plan_result, unseen).await
    } else {
        None
    };
    let for_voyage = voyage_owner.is_some();
    let hold_for = given
        .as_ref()
        .map(|g| g.owner_name.clone())
        .or(voyage_owner)
        // Nobody left to name: the question is asked all the same.
        .or(unseen.then(String::new));
    if let Some(owner_name) = hold_for {
        if approved {
            if let Some(mut given) = given {
                given.approved_at = chrono::Utc::now().timestamp();
                if let Err(e) = common::foryou::put_given(
                    &state.dynamo,
                    &state.config.settings_table_name,
                    &msg.team_id,
                    &given,
                )
                .await
                {
                    warn!(run_id, error = %e, "Plan approval not recorded on the give");
                }
            }
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                "The plan was approved: coding starts.",
            )
            .await;
        } else {
            let steps = plan_result
                .tasks
                .lines()
                .filter(|l| l.trim_start().starts_with("- ["))
                .count();
            let mut picture = stop_judge::Picture::new(
                stop_judge::Kind::Ask,
                "plan_first",
                &format!("{steps} planned steps for {}", msg.ticket_id),
            );
            picture.plan_first_for = if !owner_name.trim().is_empty() {
                owner_name.clone()
            } else if for_voyage {
                "The voyage's owner".into()
            } else {
                "The person who gave the ticket".into()
            };
            picture.plan = plan_result.design.clone();
            let judged = stop_judge::decide(
                state,
                &provider,
                usage,
                &msg.team_id,
                &stop_judge::run_subject(run_id),
                "",
                picture,
            )
            .await;
            let mut questions = stop_judge::questions_for(&judged, &[]);
            if let Some(q) = questions.first_mut().filter(|_| !because.is_empty()) {
                q.why = because.to_string();
            }
            // A comment shows a few lines only: the question and where to
            // answer it. The plan and the rest are on the run's page.
            let asked = match questions.first() {
                Some(q) => q.question.clone(),
                None => stop_judge::stop_text(&judged, common::foryou::PLAN_QUESTION),
            };
            let why = match because {
                "" => String::new(),
                b => format!("{b}\n\n"),
            };
            let page = common::start_work::run_url(run_id);
            let find = common::start_work::find_the_issues_run();
            let github_comment = format!(
                "**Plan ready for your OK**\n\n{why}{asked}\n\nApprove it on the run's page in \
                 CoderHelm, and I'll start coding: {find}."
            );
            let jira_comment = format!(
                "{why}{asked}\n\nApprove it on the run page, and I'll start coding: {page}"
            );
            // A Retry of this run takes its plan up, and asks for the yes too.
            if !unseen {
                PlanYes::Waits.keep(state, &msg.team_id, run_id).await?;
            }
            if !because.is_empty() {
                add_progress_note(state, &msg.team_id, run_id, because).await;
            }
            // Each run's plan is its own question, whatever was asked about
            // the ticket's earlier plans.
            let about = format!("plan:{run_id}");
            let unheard = ask_on_ticket_keyed(
                state,
                msg,
                run_id,
                &github,
                &questions,
                &github_comment,
                &jira_comment,
                "Plan ready for your OK",
                &about,
                &judged,
            )
            .await;
            if unheard {
                say_plan_is_ready(state, msg, run_id, &github).await;
            }
            let wait = WaitingOn::answer_or(
                &questions,
                None,
                WaitingOn::fixed(
                    "Approve the plan on the run page",
                    if for_voyage {
                        "The voyage asks for a yes on this plan before any code."
                    } else {
                        "You asked to see the plan before any code."
                    },
                    &ticket_url(msg),
                ),
            );
            mark_run_needs_input(
                state,
                msg,
                run_id,
                usage,
                start,
                &used_mcp_ids,
                &wait,
                &judged,
                supervisor::HumanOnly::Approval,
            )
            .await;
            close_memory(state, agent_memory.take()).await;
            return Ok(());
        }
    }

    // The plan passed every check and is the one implemented: its
    // follow-ups are filed now, once.
    if let (Some(due), Some(decision)) = (followups_due.take(), plan_result.fix.as_mut()) {
        followups::file(
            state,
            &github,
            msg,
            run_id,
            decision,
            due,
            Some(followups::Judge {
                provider: &provider,
                usage,
            }),
        )
        .await;
    }

    // --- Pass 3: Implement ---
    // The team's branch/commit/PR title templates, read once for the run.
    let conventions = load_git_conventions(state, &msg.team_id, &msg.ticket_id).await;
    let tokens = ticket_tokens(msg);
    // A pull request someone else opened for this ticket: what a person
    // decided about it (their replies to CoderHelm's notice, read newest
    // first and recorded on the ticket, so every later run honours them).
    // `own`: open CoderHelm's own and leave the other one as it is.
    // `existing`: work on the other one's branch. Undecided: the guard below
    // stops and asks, once.
    let mut open_pr_settled = msg.person_direction.is_some();
    let mut other_open_pr: Option<open_pr_choice::OtherPr> = None;
    // CoderHelm's own pull request for this ticket that an earlier run
    // opened and is still open in this repo: the re-run continues on it
    // (its branch, its PR) instead of opening another one.
    let own_open = history
        .own_open_pr(&format!("{}/{}", msg.repo_owner, msg.repo_name))
        .map(|p| (p.number, p.branch.clone()));
    // A run goes on where its own work is, also when a person's commits are
    // there: picking the branch again would take it for a teammate's.
    let kept_branch = checkpoint
        .as_ref()
        .filter(|(pass, branch, _)| {
            can_skip_implement || (pass == "implement_started" && !branch.is_empty())
        })
        .map(|(_, branch, _)| branch.clone())
        .or_else(|| {
            let here = kept_work.as_ref();
            here.filter(|k| k.is_in(&msg.repo_owner, &msg.repo_name))
                .map(|k| k.branch.clone())
        });
    // A Retry still asks about a pull request somebody else opened for the
    // ticket since; a later step of the same run was told already.
    let ask_open_pr = kept_branch.is_none() || (!can_skip_implement && !msg.same_run());
    let own_branch = if let Some(branch) = kept_branch {
        branch
    } else {
        match &own_open {
            Some((number, branch)) => {
                // Said already, with the earlier run, when it was claimed.
                if claimed_pr != Some(*number) {
                    add_progress_note(
                        state,
                        &msg.team_id,
                        run_id,
                        &format!("Continuing on my open pull request #{number} for this ticket"),
                    )
                    .await;
                }
                branch.clone()
            }
            // A security fix's branch is named by its plan
            // (`coderhelm/security-<pkg>-<version>`).
            None => match common::security_fixes::branch_in_body(&msg.ticket_id, &msg.body) {
                Some(b) => b,
                None => {
                    let (b, left) = resolve_run_branch(
                        &github,
                        &msg.repo_owner,
                        &msg.repo_name,
                        &msg.ticket_id,
                        &conventions,
                        &tokens,
                        "",
                        &msg.base_branch,
                        msg.attempt.as_ref(),
                    )
                    .await;
                    if let Some(l) = left.filter(|l| l.first) {
                        say_left_branch(state, msg, run_id, &github, &l).await;
                    }
                    b
                }
            },
        }
    };
    let mut branch_name = if !ask_open_pr {
        own_branch
    } else {
        let pair_heads = match msg.attempt.as_ref() {
            Some(_) => two_attempts_heads(&conventions, &tokens, ""),
            None => Vec::new(),
        };
        match open_pr_for_ticket(
            &github,
            &msg.repo_owner,
            &msg.repo_name,
            &msg.ticket_id,
            &own_branch,
            &pair_heads,
        )
        .await
        {
            Some(other) if !open_pr_settled => {
                match open_pr_choice::decide(state, &provider, msg, &github, &other, usage).await {
                    open_pr_choice::Choice::Own => {
                        open_pr_settled = true;
                        add_progress_note(
                            state,
                            &msg.team_id,
                            run_id,
                            &format!(
                                "Opening my own pull request, as a person said; #{} stays open as it is.",
                                other.number
                            ),
                        )
                        .await;
                        own_branch
                    }
                    open_pr_choice::Choice::Existing if other.same_repo => {
                        open_pr_settled = true;
                        add_progress_note(
                            state,
                            &msg.team_id,
                            run_id,
                            &format!("Working on #{}, as a person said.", other.number),
                        )
                        .await;
                        other.head.clone()
                    }
                    _ => {
                        other_open_pr = Some(other);
                        own_branch
                    }
                }
            }
            _ => own_branch,
        }
    };

    // --- Where the run goes: the assignee's machine or the cloud ---
    // Decided once, after the plan and before any code (`local_run`). A
    // machine takes the run from here: this step ends, and the cloud goes
    // on only if the machine doesn't.
    // Security fixes and dependency bumps go to a machine only when the
    // team routes their kind to one ("Where work runs"); a bump the rules
    // planned stays on the server, as mechanical rounds do.
    // A machine starts from the base, and this plan rests on code that is on
    // the run's branch.
    let on_code = !plan_on.is_empty() && branch_name == plan_on;
    let routable = !can_skip_implement && plan_result.repo_tasks.is_empty() && !on_code;
    let only = local_run::hand_off::Only {
        team_rows_only: dep_run.is_some() || common::security_fixes::is_ticket(&msg.ticket_id),
        mechanical: dep_run.is_some(),
        moving: false,
    };
    // A plan across several repositories goes to the assignee's machine
    // only when it is ready for every one of them (`local_run::multi`).
    let across = if !can_skip_implement && dep_run.is_none() && !on_code {
        repos_with_planned_files(plan_result.repo_tasks.clone()).0
    } else {
        Vec::new()
    };
    if across.len() > 1 {
        let mut parts = Vec::new();
        for rt in &across {
            // The part whose branch holds somebody's commits is offered with
            // that branch, never beside it.
            let kept = kept_work.as_ref().filter(|k| k.is_in(&rt.owner, &rt.name));
            let branch = match kept {
                Some(k) => k.branch.clone(),
                None => {
                    resolve_run_branch(
                        &github,
                        &rt.owner,
                        &rt.name,
                        &msg.ticket_id,
                        &conventions,
                        &tokens,
                        &rt.name.to_lowercase(),
                        "",
                        msg.attempt.as_ref(),
                    )
                    .await
                    .0
                }
            };
            parts.push(local_run::multi::Planned {
                owner: rt.owner.clone(),
                name: rt.name.clone(),
                tasks: rt.tasks.clone(),
                branch,
            });
        }
        if local_run::multi::at_plan(state, msg, run_id, &github, &plan_result, &parts, only).await
            == local_run::hand_off::HandOff::Local
        {
            close_memory(state, agent_memory.take()).await;
            return Ok(());
        }
    } else if !routable {
        // The run page says this coding step never goes to a machine.
        local_run::hand_off::record_cloud_only(state, &msg.team_id, run_id).await;
    } else if local_run::hand_off::at_plan(
        state,
        msg,
        run_id,
        &github,
        &plan_result,
        &branch_name,
        only,
    )
    .await
        == local_run::hand_off::HandOff::Local
    {
        close_memory(state, agent_memory.take()).await;
        return Ok(());
    } else {
        // In the cloud: a person may still move it to a machine until the
        // cloud's coder first writes (`local_run::move_run`).
        local_run::hand_off::keep_for_move(state, msg, run_id, &branch_name, only).await;
    }
    // A machine planned it and the cloud writes its code: the limit, which
    // didn't hold the plan, holds the run from here.
    if !can_skip_implement {
        if let Some(reason) = limit_after_a_machines_plan(state, &msg.team_id, run_id).await {
            info!(run_id, team_id = %msg.team_id, %reason, "Run paused before its code: the token limit is reached");
            close_memory(state, agent_memory.take()).await;
            let duration = start.elapsed().as_secs();
            let _ = end_at_usage_limit(state, msg, run_id, &reason, usage, duration).await;
            return Ok(());
        }
    }
    record_coder_memory_use(state, msg, run_id, &coder_memory_ids).await;

    // --- Steps: a run continues while its steps make progress ---
    // A step resumes where the last one handed off (a gate after implement,
    // when it named one). It first compares where the run stands with
    // where the last step started: the head moved or the run reached a
    // later gate, or else that step made no progress; two in a row stop the
    // run with what was stuck. A redelivery or model retry of this same
    // step is not a new step (the mark carries its step number).
    let step = steps::step_number(msg.continuation);
    let step_state = if same_run {
        steps::load(state, &msg.team_id, run_id).await
    } else {
        steps::StepState::default()
    };
    // What the checks found and the pull request the run opened, from the
    // steps before this one.
    let checks_scope = format!("{}/{}", msg.repo_owner, msg.repo_name);
    let ledger = if same_run {
        run_guard::LedgerCell::load(state, &msg.team_id, run_id, &checks_scope).await
    } else {
        run_guard::LedgerCell::new(&checks_scope, Default::default())
    };
    ledger.update(|l| l.on_step_start());
    // Results another version of the checks wrote run again on this head.
    if ledger.update(|l| l.for_checks_version(proof::checks_version())) {
        info!(
            run_id,
            "The checks' code changed since their last results: they run again"
        );
    }
    if let Some((remembered, _)) = &continue_in {
        ledger.update(|l| l.covering = Some(remembered.clone()));
    }
    let pr_is_open = ledger.update(|l| l.opened.is_some());
    let resume_gate = if can_skip_implement {
        // A run that stopped at the checks when they came first has no pull
        // request yet: that comes first now.
        step_state.gate.map(|g| match g {
            steps::Gate::Checks if !pr_is_open => steps::Gate::Pr,
            g => g,
        })
    } else {
        None
    };
    // Steps in a row that changed nothing, after this one started: each
    // one climbs the supervisor's ladder (`continuation_feedback`).
    let mut stall_rung = supervisor::Rung::Continue;
    // A multi-repository plan's work is on each repository's own branch,
    // never the run branch measured here: its steps' progress is the plan's
    // task count across them (`run_guard`), and the ladder never defers a
    // task by measuring a branch that doesn't hold it.
    if msg.continuation > 0 && step_state.mark_step != step && plan_result.repo_tasks.is_empty() {
        let at = resume_gate
            .map(|g| g.as_str().to_string())
            .or_else(|| checkpoint.as_ref().map(|c| c.0.clone()))
            .unwrap_or_default();
        let head = github
            .get_ref(&msg.repo_owner, &msg.repo_name, &branch_name)
            .await
            .unwrap_or_default();
        // A dependency run moves without a commit while it verifies: its
        // probes are progress too.
        let at = match &dep_run {
            Some(r) => format!("{at}|{}", r.progress()),
            None => at,
        };
        let mark = steps::progress_mark(&head, &at);
        let stalled = if head.is_empty() {
            0
        } else {
            steps::stalled_after(step_state.mark.as_deref(), &mark, step_state.stalled)
        };
        steps::save_mark(state, &msg.team_id, run_id, &mark, stalled, step).await;
        // A security fix never ends by handing its unfinished work to a
        // person, and it ships at the stall limit instead of climbing the
        // ladder: its bumps are verified batch by batch, so a stalled coder
        // step has nothing left a stronger approach would add. What is on
        // the branch goes on to its checks and pull request (a draft naming
        // the failing check when CI is red), the tasks left deferred with
        // their reason.
        let ship_now = steps::stops_for_stall(stalled)
            && common::security_fixes::is_ticket(&msg.ticket_id)
            && at.starts_with("implement");
        // A step that changed nothing changes approach; it never stops the
        // run (`supervisor`): one task, then fresh context and edits in
        // place, then a re-split, then the strongest model, then the stuck
        // task is deferred with its reason, and finally what is done ships.
        if stalled > 0 {
            let (rung, settled) = supervise_stall(
                state,
                run_id,
                &github,
                msg,
                &mut plan_result,
                &branch_name,
                stalled,
                ship_now,
            )
            .await;
            stall_rung = rung;
            if settled {
                // A task deferred is a task settled: the next step starts
                // from a clean count.
                steps::save_mark(state, &msg.team_id, run_id, &mark, 0, step).await;
            }
            info!(
                run_id,
                step,
                stalled,
                rung = rung.as_str(),
                "A step changed nothing: the supervisor changes approach"
            );
        }
        if ship_now {
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                "Two steps made no progress on the planned tasks: the run goes on with what the branch holds",
            )
            .await;
            close_memory(state, agent_memory.take()).await;
            return hand_off_at(
                state,
                msg,
                &github,
                run_id,
                &branch_name,
                steps::Gate::Verify,
                None,
                "The remaining planned tasks made no progress; the run goes on with the work on the branch",
                usage,
false,
)
            .await;
        }
        info!(run_id, step, stalled, at = %at, "Continuing the run in this step");
    }
    let impl_result = if can_skip_implement {
        // Resume: reconstruct impl_result from the existing branch diff
        // Nothing is implemented in this step, so the run page keeps the pass
        // the run is really on.
        info!(run_id, branch = %branch_name, "Checkpoint resume: skipping implement pass");

        let diff_json = github
            .get_diff(
                &msg.repo_owner,
                &msg.repo_name,
                &msg.base_branch,
                &branch_name,
            )
            .await?;
        let files_modified: Vec<String> = diff_json["files"]
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|f| f["filename"].as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default();

        info!(
            run_id,
            files = files_modified.len(),
            "Reconstructed files_modified from branch diff"
        );
        // What CI runs on the PR is read again: it doesn't depend on the
        // first attempt.
        let ci_commands =
            checks::detect_ci(&github, &msg.repo_owner, &msg.repo_name, &msg.base_branch).await;
        implement::ImplementResult {
            files_modified,
            timed_out: false,
            ended_by_itself: true,
            conversation_log: vec![],
            writes: Default::default(),
            outside_plan: Vec::new(),
            refused: Vec::new(),
            guarded: Vec::new(),
            owed: Vec::new(),
            description_rebuild: false,
            // The first attempt's lookups weren't kept; the proof check's
            // fix round can make them again.
            evidence: proof::RunEvidence {
                notes: "(This run resumed from a checkpoint: the first attempt's lookups and \
                        notes are not available.)"
                    .to_string(),
                ci_gates: checks::kinds_from(&ci_commands),
                ci_commands,
                ..Default::default()
            },
        }
    } else {
        check_cancelled(state, &msg.team_id, run_id).await?;
        // The costly step: a run whose rest wouldn't fit in what is left of
        // the month's limit waits here, between steps, with its plan kept,
        // instead of meeting the limit half way through building.
        if let Some(p) = token_room::step_room(state, msg, run_id).await {
            info!(run_id, line = %p.line, "Run waits for token room before building");
            let duration = start.elapsed().as_secs();
            let needs = common::run_recovery::paused(p);
            token_room::pause(state, msg, run_id, &needs, usage, duration).await;
            return Ok(());
        }
        update_pass(state, &msg.team_id, run_id, "implement").await?;
        // The plan is final from here: a comment read now is applied as a
        // round on the pull request when this step ends.
        read_ticket_comments(state, msg, run_id, usage).await?;

        // --- Re-run detection: check if branch already has an open PR ---
        // If an open PR exists, we always try to fix it rather than starting fresh.
        // Previous retries may have force-reset the branch to base, so we also check
        // for prior runs of the same ticket that were awaiting_ci (evidence of CI failures).
        // Track whether the PR lookup actually SUCCEEDED. A transient API
        // failure used to collapse to `None` (indistinguishable from "no PR"),
        // which then flipped skip_branch_reset=false → force-reset the branch
        // to base, wiping any real work on it. On a failed lookup we must NOT
        // reset.
        let mut pr_lookup_failed = false;
        let existing_pr = match github
            .find_open_pr_for_branch(&msg.repo_owner, &msg.repo_name, &branch_name)
            .await
        {
            Ok(pr) => {
                info!(run_id, branch = %branch_name, found = pr.is_some(), "Re-run detection: checked for open PR");
                pr
            }
            Err(e) => {
                warn!(run_id, branch = %branch_name, error = %e, "Re-run detection: failed to check for open PR — will NOT reset branch");
                pr_lookup_failed = true;
                None
            }
        };
        // The branch's open pull request is an earlier run's of this ticket
        // (found by the branch name, not by the ticket's own-PR lookup):
        // the same one-writer rule as at the start of the run.
        if let Some(number) = existing_pr
            .as_ref()
            .and_then(|p| p["number"].as_u64())
            .filter(|n| claimed_pr != Some(*n))
        {
            let repo_full = format!("{}/{}", msg.repo_owner, msg.repo_name);
            let earlier = pr_holder::holder_runs(&history, &repo_full, number);
            if !earlier.is_empty() {
                match pr_holder::claim(state, &msg.team_id, run_id, &earlier).await {
                    pr_holder::Claim::Busy {
                        run_id: holder,
                        why,
                    } => {
                        let pr = existing_pr.as_ref().unwrap_or(&serde_json::Value::Null);
                        pr_holder::stop_busy(
                            state,
                            msg,
                            run_id,
                            usage,
                            start,
                            (
                                &repo_full,
                                number,
                                pr["html_url"].as_str().unwrap_or(""),
                                pr["title"].as_str().unwrap_or(""),
                            ),
                            &holder,
                            &why,
                        )
                        .await;
                        close_memory(state, agent_memory.take()).await;
                        return Ok(());
                    }
                    pr_holder::Claim::Free(guards) => {
                        if !msg.same_run() {
                            add_progress_note(
                                state,
                                &msg.team_id,
                                run_id,
                                &pr_holder::continue_note(number, &earlier),
                            )
                            .await;
                        }
                        pr_writer_guards.extend(guards);
                    }
                }
            }
        }

        // Someone else's open pull request for this ticket (a person's, or an
        // earlier run's on another branch), and nobody has said what to do
        // about it: don't open a second one; ask (once).
        if existing_pr.is_none() && !open_pr_settled {
            if let Some(other) = other_open_pr.as_ref() {
                if stop_for_open_pr(state, msg, &github, run_id, usage, start, other).await {
                    close_memory(state, agent_memory.take()).await;
                    return Ok(());
                }
            }
        }

        if let Some(ref pr) = existing_pr {
            let pr_number = pr["number"].as_u64().unwrap_or(0);
            let pr_url = pr["html_url"].as_str().unwrap_or("").to_string();
            let pr_head_sha = pr["head"]["sha"].as_str().unwrap_or("").to_string();
            let base_sha = pr["base"]["sha"].as_str().unwrap_or("").to_string();
            let check_ref = if pr_head_sha.is_empty() {
                branch_name.clone()
            } else {
                pr_head_sha.clone()
            };

            // Detect if the branch was force-reset to base (no diff from base = previous retry wiped it)
            let branch_is_reset =
                !pr_head_sha.is_empty() && !base_sha.is_empty() && pr_head_sha == base_sha;

            // Check CI status on the PR's head commit
            let checks = github
                .list_ci_for_ref(&msg.repo_owner, &msg.repo_name, &check_ref)
                .await
                .unwrap_or_default();
            let failed_conclusions = ["failure", "action_required", "timed_out", "startup_failure"];
            let has_ci_failure = checks["check_runs"]
                .as_array()
                .map(|runs| {
                    runs.iter().any(|r| {
                        r["conclusion"]
                            .as_str()
                            .is_some_and(|c| failed_conclusions.contains(&c))
                    })
                })
                .unwrap_or(false);

            // Check for pending review comments on the PR
            let review_comments = github
                .get_review_comments(&msg.repo_owner, &msg.repo_name, pr_number)
                .await
                .unwrap_or_default();
            let pending_reviews: Vec<&serde_json::Value> = review_comments
                .iter()
                .filter(|c| {
                    let author = c["user"]["login"].as_str().unwrap_or("");
                    !author.contains("[bot]") && !author.contains("coderhelm")
                })
                .collect();
            let has_review_feedback = !pending_reviews.is_empty();

            info!(
                run_id, pr_number, has_ci_failure, has_review_feedback,
                review_count = pending_reviews.len(),
                check_ref = %check_ref,
                branch_is_reset,
                "Re-run detection: PR status"
            );

            // A dependency fix run never patches an earlier attempt's pull
            // request with a model: it rebuilds the change from the plan the
            // rules just made (`dep_fix::drive`: the branch goes back to the
            // base's files, each bump is applied and its lockfile written by
            // the package manager in the sandbox, only verified sets are
            // committed). A person's review comments still get their round.
            let dep_rebuilds = rebuilds_by_plan(dep_run.is_some(), has_review_feedback);
            if dep_rebuilds && has_ci_failure && !context_changed {
                info!(
                    run_id,
                    pr_number,
                    "Re-run detected: the open PR's checks fail; the dependency run rebuilds it from its plan"
                );
                add_progress_note(
                    state,
                    &msg.team_id,
                    run_id,
                    &format!(
                        "Pull request #{pr_number} has failing checks. This run rebuilds its change on the same branch from the base branch: each bump applied and each lockfile written by its package manager in the sandbox, only verified sets committed."
                    ),
                )
                .await;
            }

            if (has_ci_failure || has_review_feedback) && !context_changed && !dep_rebuilds {
                // Build combined feedback from CI failures and review comments
                let mut feedback_parts: Vec<String> = Vec::new();

                if has_ci_failure {
                    add_progress_note(
                        state,
                        &msg.team_id,
                        run_id,
                        &format!("Existing PR #{pr_number} has CI failures — fixing"),
                    )
                    .await;

                    // Get the failed workflow run logs
                    let failed_run_id = checks["check_runs"]
                        .as_array()
                        .and_then(|runs| {
                            runs.iter()
                                .filter(|r| {
                                    r["conclusion"]
                                        .as_str()
                                        .is_some_and(|c| failed_conclusions.contains(&c))
                                })
                                .filter_map(common::commit_ci::actions_run_id)
                                .next_back()
                        })
                        .unwrap_or(0);

                    let logs = if failed_run_id > 0 {
                        match github
                            .get_workflow_run_logs(&msg.repo_owner, &msg.repo_name, failed_run_id)
                            .await
                        {
                            Ok(l) => l,
                            Err(_) => {
                                // Fallback: check run annotations (uses checks:read, not actions:read)
                                github
                                    .get_check_run_annotations(
                                        &msg.repo_owner,
                                        &msg.repo_name,
                                        &branch_name,
                                    )
                                    .await
                                    .unwrap_or_else(|_| "(failed to download logs)".to_string())
                            }
                        }
                    } else {
                        let job_id = checks["check_runs"]
                            .as_array()
                            .and_then(|runs| {
                                runs.iter()
                                    .find(|r| {
                                        r["conclusion"]
                                            .as_str()
                                            .is_some_and(|c| failed_conclusions.contains(&c))
                                    })
                                    .and_then(|r| r["id"].as_u64())
                            })
                            .unwrap_or(0);
                        if job_id > 0 {
                            github
                                .get_check_run_logs(&msg.repo_owner, &msg.repo_name, job_id)
                                .await
                                .unwrap_or_else(|_| "(failed to download logs)".to_string())
                        } else {
                            // CI outside Actions (commit statuses): what
                            // each said and where its log is.
                            let failed: Vec<&serde_json::Value> = checks["check_runs"]
                                .as_array()
                                .map(|a| a.as_slice())
                                .unwrap_or(&[])
                                .iter()
                                .filter(|r| {
                                    r["conclusion"]
                                        .as_str()
                                        .is_some_and(|c| failed_conclusions.contains(&c))
                                })
                                .collect();
                            if failed.is_empty() {
                                "(no failed check runs found)".to_string()
                            } else {
                                feedback::failed_check_lines(&failed)
                            }
                        }
                    };

                    let max_log = 15_000;
                    let trimmed_logs = if logs.len() > max_log {
                        common::head_tail_str(&logs, max_log)
                    } else {
                        logs
                    };

                    feedback_parts.push(format!(
                        "CI workflow failed on PR #{pr_number} (branch: {branch_name}). Fix the failures.\n\n\
                         {rules}{logs}",
                        rules = resume::CI_FIX_RULES.trim_end(),
                        logs = common::run_round::logs_part(&trimmed_logs)
                    ));
                }

                if has_review_feedback {
                    add_progress_note(
                        state,
                        &msg.team_id,
                        run_id,
                        &format!(
                            "Existing PR #{pr_number} has {} review comment(s) — addressing",
                            pending_reviews.len()
                        ),
                    )
                    .await;

                    let mut review_text = format!(
                        "PR #{pr_number} has review comments that need to be addressed. \
                         Fix each comment by making the requested changes.\n\n"
                    );
                    for (i, comment) in pending_reviews.iter().enumerate().take(20) {
                        let path = comment["path"].as_str().unwrap_or("(unknown file)");
                        let line = comment["line"].as_u64().unwrap_or(0);
                        let body = comment["body"].as_str().unwrap_or("");
                        let author = comment["user"]["login"].as_str().unwrap_or("reviewer");
                        review_text.push_str(&format!(
                            "Comment {} by @{author} on `{path}`:{line}:\n{body}\n\n",
                            i + 1
                        ));
                    }
                    feedback_parts.push(review_text);
                }

                let feedback = feedback_parts.join("\n---\n\n");

                info!(
                    run_id,
                    pr_number,
                    has_ci_failure,
                    has_review_feedback,
                    "Re-run detected: existing PR needs fixes — entering fix mode"
                );

                let file_cache = FileCache::default();
                let pass_start = std::time::Instant::now();
                let usage_before = usage.clone();

                // A fix round on an open PR: checkpoints go to its own WIP
                // branch, and the PR gets one commit (one push) at the end.
                // A lockfile out of sync with its manifest is repaired by
                // code before any model round, for any ticket: the package
                // managers write the lockfiles in the sandbox, one commit.
                // With nothing else asked (no review comments), that is the
                // whole fix and CI decides.
                let mut fixed_by_code = false;
                // A coder still has to do what was written to the run.
                let for_a_coder = has_review_feedback || words::unread(&words);
                if let Some(cause) =
                    common::lockfile_sync::cause(&common::lockfile_sync::mismatches(&feedback))
                {
                    let repair = generators::repair_lockfiles(
                        &plan_coverage::Work {
                            state,
                            msg,
                            github: &github,
                            plan: &plan_result,
                            branch: &branch_name,
                            rules: &[],
                            repo_instructions: "",
                            provider: &provider,
                            file_cache: &file_cache,
                            run_id,
                            deadline: implement_deadline,
                        },
                        0,
                    )
                    .await;
                    add_progress_note(
                        state,
                        &msg.team_id,
                        run_id,
                        &resume::lock_repair_note(&cause, &repair),
                    )
                    .await;
                    fixed_by_code = !repair.written.is_empty() && !for_a_coder;
                } else if let Some(cause) = format_fix::cause(&feedback) {
                    let done = format_fix::repair(
                        &generators::LockWork {
                            state,
                            msg,
                            github: &github,
                            branch: &branch_name,
                            run_id,
                            deadline: implement_deadline,
                            provider: &provider,
                        },
                        0,
                    )
                    .await;
                    add_progress_note(
                        state,
                        &msg.team_id,
                        run_id,
                        &format_fix::repair_note(&cause, &done),
                    )
                    .await;
                    fixed_by_code = !done.written.is_empty() && !for_a_coder;
                }
                let fix_base =
                    round::branch_head(&github, &msg.repo_owner, &msg.repo_name, &branch_name)
                        .await;
                let fix_pr = round::Pr {
                    state,
                    run: (&msg.team_id, run_id),
                    github: &github,
                    owner: &msg.repo_owner,
                    repo: &msg.repo_name,
                    branch: &branch_name,
                };
                let fix_wip = round::open_wip(&fix_pr, "").await?;

                let ran = if fixed_by_code {
                    Ok(None)
                } else {
                    implement::run(
                        state,
                        msg,
                        &github,
                        &plan_result,
                        &fix_wip,
                        &[],
                        "",
                        Some(&feedback),
                        "medium",
                        &provider,
                        usage,
                        &file_cache,
                        Some(run_id),
                        implement_deadline,
                        // Bot-driven fix cycle. Human review comments riding along
                        // in the feedback mean the human's ask wins (no boundary).
                        write_guard::RoundFor::CiFix.unless_person(has_review_feedback),
                    )
                    .await
                    .and_then(|r| {
                        // Partial work never reaches the PR: it stays on the WIP
                        // branch, and the run starts over below. A step that
                        // finished in its wrap-up window, checked green on its
                        // last edit, isn't partial (`round::time_up`).
                        let finished = !r.files_modified.is_empty()
                            && round::time_up(&round::Ended {
                                files: r.files_modified.clone(),
                                owed: r.owed.clone(),
                                unchecked: r.evidence.sandbox.refused_for_time,
                                by_itself: r.ended_by_itself,
                                ..Default::default()
                            }) == round::TimeUp::Gate;
                        if r.timed_out && !finished {
                            Err(format!("ran out of time; its work is kept on `{fix_wip}`").into())
                        } else {
                            Ok(Some(r))
                        }
                    })
                };
                match ran {
                    Ok(result) => {
                        let landed = round::land(
                            &fix_pr,
                            &fix_wip,
                            &fix_base,
                            &conventions.commit_message(
                                &tokens,
                                "Fix the pull request's checks and review comments",
                            ),
                        )
                        .await;
                        if let round::Landed::Refused(why) = &landed {
                            warn!(
                                run_id,
                                why,
                                "Fix on re-run didn't land; its work is kept on the WIP branch"
                            );
                            add_progress_note(
                                state,
                                &msg.team_id,
                                run_id,
                                &format!("The fix for PR #{pr_number} didn't land ({why}); its work is kept on `{fix_wip}`"),
                            )
                            .await;
                        }
                        // On the pull request, or nothing had to change: only
                        // now were they followed. A round whose files never
                        // got there followed nothing.
                        let followed = result
                            .as_ref()
                            .is_some_and(|r| landed.followed(!r.files_modified.is_empty()));
                        if followed {
                            words::coded(state, &msg.team_id, run_id).await;
                            words::done(state, &msg.team_id, run_id, pr_number).await;
                        }
                        write_pass_trace(
                            state,
                            &msg.team_id,
                            run_id,
                            "ci_fix",
                            pass_start,
                            &usage_before,
                            usage,
                            None,
                        )
                        .await;
                        if let Some(result) = &result {
                            write_conversation_log(
                                state,
                                &msg.team_id,
                                run_id,
                                "ci_fix",
                                &result.conversation_log,
                            )
                            .await;
                        }
                        info!(
                            run_id,
                            files = result.as_ref().map_or(0, |r| r.files_modified.len()),
                            by_code = fixed_by_code,
                            "Fix implemented on re-run"
                        );

                        // Store PR info on run record and go to awaiting_ci
                        let now = chrono::Utc::now().to_rfc3339();
                        let delta = usage.unrecorded();
                        let duration = start.elapsed().as_secs();
                        let usage_res = state.dynamo.update_item()
                            .table_name(&state.config.runs_table_name)
                            .key("team_id", attr_s(&msg.team_id))
                            .key("run_id", attr_s(run_id))
                            .update_expression(
                                "SET #s = :s, status_run_id = :sri, current_pass = :cp, \
                                 pr_number = :pn, pr_url = :pu, branch = :b, \
                                 repo = :repo, team_repo = :tr, \
                                 tokens_in = if_not_exists(tokens_in, :uzero) + :ti, tokens_out = if_not_exists(tokens_out, :uzero) + :to, \
             cache_read_tokens = if_not_exists(cache_read_tokens, :uzero) + :crt, cache_write_tokens = if_not_exists(cache_write_tokens, :uzero) + :cwt, \
             cost_usd = if_not_exists(cost_usd, :uzero) + :c, duration_s = :d, updated_at = :t"
                            )
                            .expression_attribute_names("#s", "status")
                            // Never resurrect a cancelled run: if the user cancelled
                            // mid-cycle, this terminal write must be a no-op rather
                            // than flip the run back to awaiting_ci and re-trigger the
                            // loop. (This was the resurrection hole — a re-run fix
                            // cycle finished after a cancel and clobbered it.)
                            .condition_expression(common::run_status::not_ended("#s"))
                            .ended_values()
                            .expression_attribute_values(":s", attr_s("awaiting_ci"))
                            .expression_attribute_values(":sri", common::run_ending::working(common::run_ending::Working::AwaitingCi, run_id).sri_attr())
                            .expression_attribute_values(":cp", attr_s("awaiting_ci"))
                            .expression_attribute_values(":pn", attr_n(pr_number))
                            .expression_attribute_values(":pu", attr_s(&pr_url))
                            .expression_attribute_values(":b", attr_s(&branch_name))
                            .expression_attribute_values(":repo", attr_s(&format!("{}/{}", msg.repo_owner, msg.repo_name)))
                            .expression_attribute_values(":tr", attr_s(&format!("{}#{}/{}", msg.team_id, msg.repo_owner, msg.repo_name)))
                            .expression_attribute_values(":t", attr_s(&now))
                            .usage_values(&delta)
                            .expression_attribute_values(":d", attr_n(duration))
                            .send()
                            .await;
                        match usage_res {
                            Ok(_) => usage.mark_recorded(&delta),
                            Err(_) => {
                                resume::record_usage(state, &msg.team_id, run_id, usage).await
                            }
                        }
                        run_files::record_for(state, &github, msg, run_id, &branch_name).await;

                        save_checkpoint(state, &msg.team_id, run_id, "pr", &branch_name, 1, usage)
                            .await;
                        close_memory(state, agent_memory.take()).await;
                        return Ok(());
                    }
                    Err(e) => {
                        warn!(run_id, error = %e, "Fix on re-run failed, falling through to fresh start");
                        // Fall through to reset branch and start fresh
                    }
                }
            }
        }

        // Set when the ticket changed under an open PR: this run updates that
        // PR in place instead of starting over.
        let mut ticket_update_pr: Option<u64> = None;
        // Track whether to skip branch creation (PR exists, just needs fresh implementation)
        let skip_branch_reset = if pr_lookup_failed {
            // Couldn't confirm PR state — never force-reset (would risk wiping
            // real work on the branch on a transient API error).
            info!(
                run_id,
                "PR lookup failed — skipping branch reset to protect existing work"
            );
            true
        } else if context_changed && existing_pr.is_some() {
            // The ticket changed while a PR is open. A branch with an open PR
            // is never reset to base (create_branch keeps its head so GitHub
            // doesn't auto-close the PR), so "resetting" here only pretended:
            // the agent then found the old work on the branch and made no
            // edits, or stacked a second implementation. Treat it as what it
            // is: update the existing PR to match the new ticket.
            let pr_number = existing_pr
                .as_ref()
                .and_then(|p| p["number"].as_u64())
                .unwrap_or(0);
            info!(
                run_id,
                pr_number, "Ticket changed with an open PR — updating the PR to match"
            );
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &format!("Ticket updated — updating PR #{pr_number} to match"),
            )
            .await;
            let pr_diff = match github
                .get_diff(
                    &msg.repo_owner,
                    &msg.repo_name,
                    &msg.base_branch,
                    &branch_name,
                )
                .await
            {
                Ok(compare) => format_compare_diff(&compare, 20_000),
                Err(e) => {
                    warn!(run_id, error = %e, "Could not load the open PR's diff for the ticket update");
                    String::new()
                }
            };
            msg.ticket_update_note = Some(ticket_update_note(
                pr_number,
                previous_ticket_text.as_deref(),
                &plan::ticket_text(&msg.title, &msg.body),
                &pr_diff,
            ));
            ticket_update_pr = Some(pr_number);
            true
        } else {
            existing_pr.as_ref().is_some_and(|pr| {
                let pr_head = pr["head"]["sha"].as_str().unwrap_or("");
                let base = pr["base"]["sha"].as_str().unwrap_or("");
                // Branch was reset to base by a previous retry — don't reset again
                !pr_head.is_empty() && !base.is_empty() && pr_head == base
            })
        };

        // A continuation of this same run (out of time, a model error) keeps
        // the commits its earlier attempt pushed: resetting the branch to its
        // base here threw that work away before the continuation could build
        // on it. That holds with an open pull request on the branch too: the
        // continuation used to go through create_branch there, which kept the
        // head but said "Created branch" in every step.
        // A retry that started over here (the earlier run worked in another
        // repo) keeps the ticket's branch already in this repo: commits an
        // earlier attempt made here are picked up, never reset or made twice.
        let on_kept_work = kept_work
            .as_ref()
            .is_some_and(|k| k.is_in(&msg.repo_owner, &msg.repo_name) && k.branch == branch_name);
        let keep_own_branch =
            (same_run || retry_keeps_branch || retry_started_over || on_kept_work)
                && !skip_branch_reset
                && ticket_update_pr.is_none()
                && github
                    .get_ref(&msg.repo_owner, &msg.repo_name, &branch_name)
                    .await
                    .is_ok();
        if ticket_update_pr.is_some() {
            // Progress note already posted; the branch keeps the PR's head.
        } else if keep_own_branch {
            // The coder is told the branch holds earlier work to finish.
            msg.retry_of_run = true;
            info!(run_id, branch = %branch_name, "Continuation: keeping the earlier attempt's commits");
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &format!("Continuing on {branch_name} from the earlier attempt's commits"),
            )
            .await;
        } else if skip_branch_reset {
            let pr_number = existing_pr
                .as_ref()
                .and_then(|p| p["number"].as_u64())
                .unwrap_or(0);
            info!(run_id, pr_number, branch = %branch_name, "Skipping branch reset — PR exists, branch already at base");
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &format!("PR #{pr_number} exists — re-implementing on existing branch"),
            )
            .await;
        } else {
            // Create working branch (or reset a leftover one to base; a
            // branch with an open pull request keeps its head). The note
            // says which, never "created" over kept work.
            let (_, started) = github
                .start_branch(
                    &msg.repo_owner,
                    &msg.repo_name,
                    &branch_name,
                    &msg.base_branch,
                )
                .await?;
            info!(run_id, branch = %branch_name, ?started, "Working branch ready");
            let mut note = started.note(&branch_name, &msg.base_branch);
            if let Some(d) = stacked_on.as_ref().filter(|d| d.branch == msg.base_branch) {
                note.push_str(&format!(
                    " (#{}'s branch: the open pull request this ticket builds on)",
                    d.number
                ));
            }
            add_progress_note(state, &msg.team_id, run_id, &note).await;

            // The reset wiped any commits from a previous partial run, so a
            // reused plan's `- [x]` checkmarks no longer reflect reality —
            // implement is told to skip checked tasks, which silently dropped
            // the wiped work. Reset every task to unchecked.
            if started != crate::clients::github::BranchStart::KeptOpenPr
                && plan_was_reused
                && plan_result.tasks.contains("- [x]")
            {
                plan_result.tasks = plan_result.tasks.replace("- [x]", "- [ ]");
                let tasks_key = format!(
                    "{}/tasks.md",
                    openspec_prefix(
                        &msg.team_id,
                        &msg.ticket_id,
                        &msg.repo_owner,
                        &msg.repo_name
                    )
                );
                if let Err(e) = state
                    .s3
                    .put_object()
                    .bucket(&state.config.bucket_name)
                    .key(&tasks_key)
                    .body(plan_result.tasks.as_bytes().to_vec().into())
                    .content_type("text/markdown")
                    .send()
                    .await
                {
                    warn!(run_id, error = %e, "Failed to reset task checkmarks after branch reset");
                }
                info!(
                    run_id,
                    "Branch reset — reused plan's task checkmarks cleared"
                );
            }
        }

        // A branch kept from an earlier attempt (or a retry) can carry
        // copies of another open pull request's commits (that branch was
        // rebased since): its own change is rebuilt on that branch now,
        // file by file, before any implementation, and the run stacks on it.
        if !pr_lookup_failed && !is_internal_ticket(&msg.ticket_id) {
            if let Some(d) = stack::at_start(
                state,
                &github,
                msg,
                &branch_name,
                &provider,
                usage,
                stacked_on.is_some(),
            )
            .await
            {
                add_progress_note(
                    state,
                    &msg.team_id,
                    run_id,
                    &format!(
                        "Rebuilt this branch's own change on #{}'s branch `{}` without its copies of #{}'s commits",
                        d.number, d.branch, d.number
                    ),
                )
                .await;
                let repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
                let run = (msg.team_id.as_str(), run_id);
                local_run::theirs::builds_on(&local_run::tables(state), run, (&repo, d.number))
                    .await?;
                stacked_on = Some(d);
            }
        }

        // Commit the plan to the repo branch if enabled (default: off), as
        // an OpenSpec change folder (`openspec/changes/<ticket>/`).
        let commit_openspec = load_workflow_setting(state, &msg.team_id, "commit_openspec").await;
        // The files are on GitHub then: no message is passed on in them.
        let told = match commit_openspec {
            true => words::told(state, &msg.team_id, run_id).await,
            false => common::steer::Told::Unread,
        };
        let cant_tell = told == common::steer::Told::Unread;
        if commit_openspec && cant_tell {
            let note = "The plan's files aren't on the branch: what was written to this run \
                        couldn't be read, so CoderHelm can't tell whether they repeat it.";
            add_progress_note(state, &msg.team_id, run_id, note).await;
        }
        if commit_openspec && !cant_tell {
            let spec_files: Vec<crate::clients::github::FileOp> =
                common::openspec_change::change_files(
                    &msg.ticket_id,
                    &plan_result.proposal,
                    &plan_result.design,
                    &plan_result.tasks,
                    &plan_result.spec,
                )
                .into_iter()
                .map(|(path, content)| {
                    let content = told.clean(&content, "");
                    crate::clients::github::FileOp::Write { path, content }
                })
                .collect();

            if !spec_files.is_empty() {
                if let Err(e) = github
                    .batch_write(
                        &msg.repo_owner,
                        &msg.repo_name,
                        &branch_name,
                        &conventions.commit_message(
                            &tokens,
                            &format!("Add openspec for {}", msg.ticket_id),
                        ),
                        &spec_files,
                    )
                    .await
                {
                    warn!(run_id, error = %e, "Failed to commit openspec to branch");
                }
            }
        }

        // --- Plan Validation (deterministic, no LLM) ---
        let team_repos = plan::fetch_team_repos(state, &msg.team_id).await;
        // Already validated (and the repo settled) right after planning.
        let plan_warnings = match early_validation.take() {
            Some(v) => v,
            None => {
                validate_plan(
                    &plan_result,
                    &github,
                    &msg.repo_owner,
                    &msg.repo_name,
                    &msg.base_branch,
                    state,
                    &msg.team_id,
                    &team_repos,
                    &provider,
                    usage,
                )
                .await
            }
        };
        // Complexity upgrade valve: triage classifies with zero codebase
        // knowledge, and a wrong "simple" verdict silently strips the
        // implement agent's model tier, exploration tools, and design
        // context. If the plan itself references several files, the ticket
        // is not simple — upgrade before implement. (Never downgrades.)
        if triage_result.complexity == "simple" && plan_warnings.mentioned_file_count >= 4 {
            info!(
                run_id,
                files = plan_warnings.mentioned_file_count,
                "Plan touches multiple files — upgrading complexity simple to medium"
            );
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &format!(
                    "Upgraded to medium complexity (plan references {} files)",
                    plan_warnings.mentioned_file_count
                ),
            )
            .await;
            effective_complexity = "medium".to_string();
        }

        // If plan files exist in a different repo, switch before implement,
        // unless the ticket names the repo the run is in: a plan taken up
        // as final (a continuation, a retry) never moves the run off it.
        let leaves_named = plan_warnings
            .switch_repo
            .as_deref()
            .and_then(|to| repo_pick::switch_blocked(named_repo.as_deref(), to));
        if let (Some(named), Some(to)) = (leaves_named, plan_warnings.switch_repo.as_deref()) {
            stay_in_named_repo(state, msg, run_id, named, to, &plan_warnings.switch_reason).await;
        } else if let Some(ref better_repo) = plan_warnings.switch_repo {
            let (new_owner, new_name) = better_repo.split_once('/').unwrap_or(("", ""));
            if !new_owner.is_empty() && !new_name.is_empty() {
                warn!(
                    run_id,
                    from = %format!("{}/{}", msg.repo_owner, msg.repo_name),
                    to = %better_repo,
                    "Switching repo — plan files found in different repo"
                );
                // Keep the openspec cache coherent: copy it to the new
                // repo's prefix BEFORE mutating msg (computing the old prefix
                // after the mutation made this a self-copy no-op).
                let old_prefix = openspec_prefix(
                    &msg.team_id,
                    &msg.ticket_id,
                    &msg.repo_owner,
                    &msg.repo_name,
                );
                let new_prefix = openspec_prefix(&msg.team_id, &msg.ticket_id, new_owner, new_name);
                msg.repo_owner = new_owner.to_string();
                msg.repo_name = new_name.to_string();
                for name in [
                    "proposal.md",
                    "design.md",
                    "tasks.md",
                    "spec.md",
                    "context_hash.txt",
                    plan::PLAN_RUN_FILE,
                ] {
                    let _ = state
                        .s3
                        .copy_object()
                        .bucket(&state.config.bucket_name)
                        .copy_source(format!(
                            "{}/{}/{}",
                            state.config.bucket_name, old_prefix, name
                        ))
                        .key(format!("{new_prefix}/{name}"))
                        .send()
                        .await;
                }

                // Re-resolve default branch for new repo
                msg.base_branch = github
                    .get_default_branch(&msg.repo_owner, &msg.repo_name)
                    .await
                    .unwrap_or_else(|_| "main".to_string());

                // The branch there: the one this run already works on, never
                // started again over its own commits; else one that holds
                // nobody else's, as in the repository the run started in.
                let earlier = checkpoint
                    .as_ref()
                    .map(|(_, b, _)| b.clone())
                    .filter(|b| msg.same_run() && !b.is_empty());
                let there = match &earlier {
                    Some(b) => {
                        !recover::branch_missing(&github, &msg.repo_owner, &msg.repo_name, b).await
                    }
                    None => false,
                };
                if let Some(b) = earlier.filter(|_| there) {
                    add_progress_note(
                        state,
                        &msg.team_id,
                        run_id,
                        &format!(
                            "Continuing on {b} in {}/{} from this run's earlier steps; nothing reset",
                            msg.repo_owner, msg.repo_name
                        ),
                    )
                    .await;
                    branch_name = b;
                } else {
                    let (b, left) = resolve_run_branch(
                        &github,
                        &msg.repo_owner,
                        &msg.repo_name,
                        &msg.ticket_id,
                        &conventions,
                        &tokens,
                        "",
                        &msg.base_branch,
                        msg.attempt.as_ref(),
                    )
                    .await;
                    if let Some(l) = left.filter(|l| l.first) {
                        say_left_branch(state, msg, run_id, &github, &l).await;
                    }
                    branch_name = b;
                    // The error keeps its type: GitHub not answering is a
                    // wait, never a failed switch.
                    github
                        .create_branch(
                            &msg.repo_owner,
                            &msg.repo_name,
                            &branch_name,
                            &msg.base_branch,
                        )
                        .await?;
                }

                // Update run record
                let resolved_repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
                let _ = state
                    .dynamo
                    .update_item()
                    .table_name(&state.config.runs_table_name)
                    .key("team_id", attr_s(&msg.team_id))
                    .key("run_id", attr_s(run_id))
                    .update_expression("SET repo = :r, team_repo = :tr")
                    .expression_attribute_values(":r", attr_s(&resolved_repo))
                    .expression_attribute_values(
                        ":tr",
                        attr_s(&format!("{}#{}", msg.team_id, resolved_repo)),
                    )
                    .send()
                    .await;

                add_progress_note(
                    state,
                    &msg.team_id,
                    run_id,
                    &format!(
                        "Switched to {} ({})",
                        resolved_repo,
                        if plan_warnings.switch_reason.is_empty() {
                            "repo routing"
                        } else {
                            &plan_warnings.switch_reason
                        }
                    ),
                )
                .await;
            }
        }

        if !plan_warnings.warnings.is_empty() {
            for w in &plan_warnings.warnings {
                warn!(run_id, warning = %w, "Plan validation warning");
            }
        }

        // --- Multi-repo path ---
        // A repository whose part of the plan names no file to change is
        // left out of the run before any step is spent on it: its coder has
        // nothing to build, and the run would owe it forever. Its tasks are
        // named on the run page.
        let unchanged_repos = repo_part::unchanged(&plan_result.repo_tasks);
        let unnamed_repos = repo_part::unnamed(&plan_result.repo_tasks);
        let told_repos: Vec<String> = plan_result
            .repo_tasks
            .iter()
            .filter(|rt| repo_part::asked(&rt.tasks))
            .map(|rt| format!("{}/{}", rt.owner, rt.name))
            .collect();
        if !plan_result.repo_tasks.is_empty() {
            let (kept, dropped) =
                repos_with_planned_files(std::mem::take(&mut plan_result.repo_tasks));
            plan_result.repo_tasks = kept;
            for d in &dropped {
                info!(run_id, repo = %d.repo, "Multi-repo plan: a repository with no planned file is left out");
                // What the planner answered about it was said then.
                if !told_repos.contains(&d.repo) {
                    add_progress_note(state, &msg.team_id, run_id, &d.note()).await;
                }
            }
        }
        // The run recorded more repositories than its plan has now, and the
        // whole plan couldn't be put back: it names them, and never goes on
        // as a run of one repository.
        if plan_result.repo_tasks.is_empty() && plan_was_reused {
            let recorded = plan_continue::repos_of(state, &msg.team_id, run_id).await;
            if let Some(left) = recorded.map(|r| r.owed()).filter(|o| !o.is_empty()) {
                let why = format!(
                    "The saved plan no longer has the tasks of every repository it was made for. \
                     Still without a pull request: {}. Start the ticket over to plan them again.",
                    left.join(" and ")
                );
                stop_run(
                    state,
                    msg,
                    run_id,
                    &why,
                    common::run_ending::Stopped {
                        reason: common::run_ending::Stop::Guard { why: why.clone() },
                        tried: common::run_ending::Tried::default(),
                    },
                    usage,
                    start.elapsed().as_secs(),
                )
                .await;
                close_memory(state, agent_memory.take()).await;
                return Ok(());
            }
        }
        if !plan_result.repo_tasks.is_empty() {
            info!(
                run_id,
                repo_count = plan_result.repo_tasks.len(),
                "Multi-repo plan detected, running per-repo pipeline"
            );
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &format!("Multi-repo plan: {} repos", plan_result.repo_tasks.len()),
            )
            .await;

            let mut pr_results: Vec<RepoPrResult> = Vec::new();
            // The plan, repository by repository: what each part built, and
            // what the run still owes (`common::plan_repos`). Kept on the
            // run, where the end gate reads it: the run never ends while it
            // owes a repository CoderHelm can write to.
            let mut plan_repos = common::plan_repos::PlanRepos {
                plan_repo: format!("{}/{}", msg.repo_owner, msg.repo_name),
                parts: plan_result
                    .repo_tasks
                    .iter()
                    .map(|rt| {
                        let (done, tasks) = common::plan_repos::count_tasks(&rt.tasks);
                        common::plan_repos::Part {
                            repo: format!("{}/{}", rt.owner, rt.name),
                            tasks,
                            done,
                            ..Default::default()
                        }
                    })
                    .collect(),
            };

            // Each repo's branch: the team's pattern plus `-{repo}`, or the
            // branch of the PR already open there for this ticket.
            let mut repo_branches: Vec<String> = Vec::new();
            for repo_task in &plan_result.repo_tasks {
                if let Some(b) =
                    repo_branch_of_run(state, msg, run_id, &repo_task.owner, &repo_task.name).await
                {
                    repo_branches.push(b);
                    continue;
                }
                // The part whose branch holds somebody's commits goes on
                // from them, as a later step goes on from this run's own.
                if let Some(k) = kept_work
                    .as_ref()
                    .filter(|k| k.is_in(&repo_task.owner, &repo_task.name))
                {
                    save_repo_checkpoint(
                        state,
                        &msg.team_id,
                        run_id,
                        &repo_task.owner,
                        &repo_task.name,
                        "implement_started",
                        &k.branch,
                        usage,
                    )
                    .await;
                    repo_branches.push(k.branch.clone());
                    continue;
                }
                let (b, left) = resolve_run_branch(
                    &github,
                    &repo_task.owner,
                    &repo_task.name,
                    &msg.ticket_id,
                    &conventions,
                    &tokens,
                    &repo_task.name.to_lowercase(),
                    "",
                    msg.attempt.as_ref(),
                )
                .await;
                if let Some(l) = left.filter(|l| l.first) {
                    say_left_branch(state, msg, run_id, &github, &l).await;
                }
                repo_branches.push(b);
            }

            // A pull request for this ticket already open in any of the repos
            // (a person's, or an earlier run's): none is opened twice, unless
            // a person said to open CoderHelm's own. A question about it
            // holds that repository only: the rest of the plan is built, and
            // the question is asked once nothing else is left.
            let mut asked: Vec<AskedPr> = Vec::new();
            let held_before = if msg.same_run() {
                plan_continue::held(state, &msg.team_id, run_id).await
            } else {
                Vec::new()
            };
            // A repository whose pull request is merged is done, in this
            // run or the one a Retry follows. When all of them are, the
            // person who asked again wants more than what was merged.
            let before = plan_continue::repos_of(state, &msg.team_id, run_id).await;
            let before = before.map(|r| r.parts).unwrap_or_default();
            let merged = plan_continue::merged(&github, &before).await;
            if merged.len() < plan_repos.parts.len() {
                for (repo, number) in &merged {
                    if let Some(part) = plan_repos.part_mut(repo) {
                        part.pr = *number;
                        part.done = part.tasks;
                        let done = format!("{repo} is done: its pull request #{number} is merged.");
                        add_progress_note(state, &msg.team_id, run_id, &done).await;
                    }
                }
            }
            // A repository an earlier step left out stays out: its tasks
            // carry their reason in the plan.
            for (repo, held) in &held_before {
                if held == common::plan_repos::LEFT_OUT {
                    if let Some(part) = plan_repos.part_mut(repo) {
                        part.held = held.clone();
                    }
                }
            }
            for (repo_task, branch) in plan_result.repo_tasks.iter().zip(&mut repo_branches) {
                let full = format!("{}/{}", repo_task.owner, repo_task.name);
                if plan_repos.part_mut(&full).is_some_and(|p| p.pr > 0) {
                    continue;
                }
                let pair_heads = match msg.attempt.as_ref() {
                    Some(_) => {
                        two_attempts_heads(&conventions, &tokens, &repo_task.name.to_lowercase())
                    }
                    None => Vec::new(),
                };
                let Some(other) = open_pr_for_ticket(
                    &github,
                    &repo_task.owner,
                    &repo_task.name,
                    &msg.ticket_id,
                    branch,
                    &pair_heads,
                )
                .await
                else {
                    continue;
                };
                match open_pr_choice::decide(state, &provider, msg, &github, &other, usage).await {
                    open_pr_choice::Choice::Own => continue,
                    open_pr_choice::Choice::Existing if other.same_repo => {
                        *branch = other.head.clone();
                        add_progress_note(
                            state,
                            &msg.team_id,
                            run_id,
                            &format!(
                                "Working on #{} in {}, as a person said.",
                                other.number, other.repo
                            ),
                        )
                        .await;
                        continue;
                    }
                    _ if msg.person_direction.is_some() => continue,
                    _ => {}
                }
                // An earlier step of this run judged it already.
                let judged = if held_before.iter().any(|(_, h)| *h == other.key()) {
                    None
                } else {
                    match judge_open_pr(state, msg, run_id, usage, &other).await {
                        Some(j) => Some(j),
                        None => continue,
                    }
                };
                if let Some(part) =
                    plan_repos.part_mut(&format!("{}/{}", repo_task.owner, repo_task.name))
                {
                    part.held = other.key();
                }
                asked.push(AskedPr { pr: other, judged });
            }

            // Ticks that aren't of the branch a repository is built on (an
            // earlier attempt's) go before anything counts them: the run
            // guard's first count is where its progress starts.
            for (rt, branch) in plan_result.repo_tasks.iter_mut().zip(&repo_branches) {
                let full = format!("{}/{}", rt.owner, rt.name);
                let Some(part) = plan_repos.part_mut(&full) else {
                    continue;
                };
                if part.done == 0 || part.pr > 0 || !part.held.is_empty() {
                    continue;
                }
                let does = first_start_does(state, &msg.team_id, run_id, &github, rt, branch);
                let Some(cov) = does.await else {
                    continue;
                };
                rt.tasks = plan_whole::ticked_as(&rt.tasks, &cov);
                part.done = common::plan_repos::count_tasks(&rt.tasks).0;
                plan_result.tasks = plan_whole::with_since(&plan_result.tasks, &full, &rt.tasks);
                let mut of_repo = msg.clone();
                of_repo.repo_owner = rt.owner.clone();
                of_repo.repo_name = rt.name.clone();
                plan_whole::rewrite_part(state, &of_repo, run_id, |l| {
                    plan_whole::ticked_as(l, &cov)
                })
                .await;
            }

            // Known before any repository is coded: a step that is cut short
            // leaves a run that still owes them.
            let known = plan_repos
                .clone()
                .with_prs(before.iter().map(|p| (p.repo.as_str(), p.pr)));
            plan_continue::record(state, &msg.team_id, run_id, &known).await;

            // The first error of a repository that didn't open its pull
            // request: what the run says when none did.
            let mut first_error: Option<Box<dyn std::error::Error + Send + Sync>> = None;
            // An error that isn't about one repository: no other one is
            // tried under it.
            let mut whole_run: Option<Box<dyn std::error::Error + Send + Sync>> = None;
            for (mut repo_task, repo_branch) in plan_result
                .repo_tasks
                .clone()
                .into_iter()
                .zip(repo_branches)
            {
                let full = format!("{}/{}", repo_task.owner, repo_task.name);
                if plan_repos
                    .part_mut(&full)
                    .is_some_and(|p| p.pr > 0 || !p.held.is_empty())
                {
                    continue;
                }
                // Each repository's coder starts with a step's full time, as
                // the single-repository coder does: planning (or the
                // repositories before this one) can use most of a step, and
                // a coder started with a minute left writes nothing. The
                // next step resumes here from each repository's own
                // checkpoint, never planning again.
                if remaining_secs(start) < MIN_TIME_FOR_IMPLEMENT_SECS {
                    let handoff = send_next_step(
                        state,
                        msg,
                        run_id,
                        "This step has too little time left for the next repository's coder; it starts in a fresh one",
                        run_guard::NextStep::Work,
                        steps::STEP_DELAY_SECS,
                    )
                    .await;
                    if handoff.continued() {
                        close_memory(state, agent_memory.take()).await;
                        return Ok(());
                    }
                }
                // A pull request in a repository other than the ticket's asks
                // the team's agent permissions first.
                let own =
                    full.eq_ignore_ascii_case(&format!("{}/{}", msg.repo_owner, msg.repo_name));
                if !own && !approved_repos.contains(&full.to_ascii_lowercase()) {
                    if let Err(why) =
                        infra_repo::may_open_pr(state, &provider, &full, implement_deadline).await
                    {
                        // The one reason a person is needed for this part:
                        // the team's agent permissions, named
                        // (`plan_repos::Part::person_only`).
                        if let Some(part) = plan_repos.part_mut(&full) {
                            part.no_access = format!(
                                "Allow CoderHelm's coder to open a pull request in {full} in the team's agent permissions ({why})"
                            );
                            part.grantor = "team_admin".into();
                        }
                        add_progress_note(
                            state,
                            &msg.team_id,
                            run_id,
                            &format!("No pull request in {full}: the team's agent permissions didn't allow it ({why})"),
                        )
                        .await;
                        continue;
                    }
                }
                // Override msg repo for this iteration
                let mut repo_msg = msg.clone();
                repo_msg.retry_of_run |= kept_work
                    .as_ref()
                    .is_some_and(|k| k.is_in(&repo_task.owner, &repo_task.name));
                repo_msg.repo_owner = repo_task.owner.clone();
                repo_msg.repo_name = repo_task.name.clone();

                // Resolve base branch for this repo
                repo_msg.base_branch = github
                    .get_default_branch(&repo_task.owner, &repo_task.name)
                    .await
                    .unwrap_or_else(|_| "main".to_string());

                // Load repo-specific instructions
                let repo_instr =
                    load_repo_instructions(&github, &repo_task.owner, &repo_task.name).await;
                repo_msg.team_instructions = run_team_instructions(state, &repo_msg).await;
                if let Some(ev) = log_ev.as_ref() {
                    repo_msg.team_instructions =
                        log_evidence::with_instructions(&repo_msg.team_instructions, ev);
                }
                if let Some(ev) = test_ev.as_ref() {
                    repo_msg.team_instructions =
                        test_fix::with_instructions(&repo_msg.team_instructions, ev);
                }

                // A step that changed nothing here changes approach, as in a
                // run with one repository.
                let stall = repo_stall(
                    state,
                    msg,
                    &repo_msg,
                    run_id,
                    &github,
                    &mut plan_result.tasks,
                    &mut repo_task.tasks,
                    &repo_branch,
                )
                .await;
                if stall.nothing_left {
                    if let Some(part) = plan_repos.part_mut(&full) {
                        part.held = common::plan_repos::LEFT_OUT.into();
                    }
                    add_progress_note(
                        state,
                        &msg.team_id,
                        run_id,
                        &format!(
                            "Nothing could be built in {full} with any approach, so the rest of the plan ships without it."
                        ),
                    )
                    .await;
                    continue;
                }
                let complexity = if stall.rung == supervisor::Rung::Escalate {
                    "complex".to_string()
                } else {
                    effective_complexity.to_string()
                };
                let piped = run_repo_pipeline(
                    state,
                    &repo_msg,
                    &github,
                    &plan_result,
                    &repo_task.tasks,
                    &repo_branch,
                    &repo_msg.base_branch,
                    &rules,
                    &repo_instr,
                    &complexity,
                    &voice,
                    &provider,
                    usage,
                    &file_cache,
                    start,
                    run_id,
                    &mut agent_memory,
                    implement_deadline,
                    log_ev.as_ref(),
                    stall.rung,
                )
                .await;
                // What this repository's branch does of its tasks, whatever
                // the pipeline ended with: the plan's record and the run
                // guard read real progress, so a step that built tasks is
                // never counted as a step that built nothing.
                if let Some(cov) = repo_tasks_done(
                    &github,
                    &repo_task.owner,
                    &repo_task.name,
                    &repo_msg.base_branch,
                    &repo_branch,
                    &repo_task.tasks,
                )
                .await
                {
                    if let Some(part) = plan_repos.part_mut(&full) {
                        part.done = part.done.max(cov.done.len() as u32);
                    }
                    // The plan's one list says the same of this repository.
                    // A branch that shows nothing done may not be shown yet:
                    // it unticks nothing.
                    if !cov.done.is_empty() {
                        plan_whole::rewrite_part(state, &repo_msg, run_id, |l| {
                            plan_coverage::checked_tasks_md(l, &cov)
                        })
                        .await;
                    }
                    // The whole plan's count, across its repositories: one
                    // number, so one repository's smaller count never reads
                    // as work lost. Reported before any hand-off below.
                    run_guard::progress(
                        state,
                        &msg.team_id,
                        run_id,
                        run_guard::Progress::TasksDone(plan_repos.counts().0 as usize),
                    )
                    .await;
                }
                match piped {
                    Ok(pr) => pr_results.push(pr),
                    // GitHub or CoderHelm's servers not answering, a model
                    // that is down, the token limit, a stop: every other
                    // repository would meet it too. It goes to the run's one
                    // error path as it is, which waits for it and goes on.
                    Err(e) if stops_every_repository(&*e, msg.installation_id) => {
                        info!(run_id, repo = %full, error = %e, "The run stops on this error in every repository");
                        // The try it cut short says nothing about the task.
                        stall.take_back(state, &msg.team_id).await;
                        whole_run = Some(e);
                        break;
                    }
                    Err(e) => {
                        warn!(
                            run_id,
                            repo = %format!("{}/{}", repo_task.owner, repo_task.name),
                            error = %e,
                            "Repo pipeline failed, continuing with other repos"
                        );
                        add_progress_note(
                            state,
                            &msg.team_id,
                            run_id,
                            &format!("Failed for {}/{}: {}", repo_task.owner, repo_task.name, e),
                        )
                        .await;
                        first_error.get_or_insert(e);
                    }
                }
            }

            // A repository that didn't open its pull request (its plan check
            // said unfinished, its step ran out, an error) is still owed:
            // never "a failed repository" the run finishes without.
            let mut plan_repos = plan_repos.with_prs(
                pr_results
                    .iter()
                    .map(|p| (format!("{}/{}", p.repo.0, p.repo.1), p.pr_number))
                    .collect::<Vec<_>>()
                    .iter()
                    .map(|(r, n)| (r.as_str(), *n)),
            );
            plan_continue::record(state, &msg.team_id, run_id, &plan_repos).await;
            if let Some(e) = whole_run {
                close_memory(state, agent_memory.take()).await;
                return Err(e);
            }
            let mut no_step = String::new();
            if let common::plan_repos::Next::Build(owed) = plan_repos.next() {
                let handoff = send_next_step(
                    state,
                    msg,
                    run_id,
                    &format!(
                        "The plan still has tasks in {}: the next step builds them",
                        owed.join(" and ")
                    ),
                    run_guard::NextStep::Work,
                    steps::STEP_DELAY_SECS,
                )
                .await;
                if handoff.continued() {
                    close_memory(state, agent_memory.take()).await;
                    return Ok(());
                }
                // No step could be queued (the usage limit, the step
                // ceiling): the run is never written as done or waiting
                // while it owes them (`run_ending::PLAN_GATE`); the plan
                // sweep starts it again (`plan_continue::sweep`).
                warn!(run_id, owed = ?owed, "The plan still owes repositories and no step could be queued");
                if let Handoff::Stopped(why) = handoff {
                    no_step = why;
                }
            }

            // Everything that waits for nobody is built: now the question.
            // The pull requests opened stay as they are, and the answer
            // starts the run that finds them by their branches.
            if plan_repos.owed().is_empty() {
                if let Some(q) = asked.first() {
                    if !pr_results.is_empty() {
                        let opened: Vec<String> = pr_results
                            .iter()
                            .map(|p| format!("#{} in {}/{}", p.pr_number, p.repo.0, p.repo.1))
                            .collect();
                        add_progress_note(
                            state,
                            &msg.team_id,
                            run_id,
                            &format!(
                                "The rest of the plan is built: {}. One question is left, about {}.",
                                opened.join(" and "),
                                q.pr.repo
                            ),
                        )
                        .await;
                    }
                    let again = match &q.judged {
                        Some(_) => None,
                        None => judge_open_pr(state, msg, run_id, usage, &q.pr).await,
                    };
                    let judged = q.judged.as_ref().or(again.as_ref());
                    match judged {
                        Some(j) => {
                            ask_about_open_pr(state, msg, &github, run_id, usage, start, &q.pr, j)
                                .await;
                            close_memory(state, agent_memory.take()).await;
                            return Ok(());
                        }
                        // Judged again, it needs no answer: that repository
                        // is the next step's to build.
                        None => {
                            if let Some(part) = plan_repos.part_mut(&q.pr.repo) {
                                part.held.clear();
                            }
                            plan_continue::record(state, &msg.team_id, run_id, &plan_repos).await;
                            let handoff = send_next_step(
                                state,
                                msg,
                                run_id,
                                &format!("The next step builds the plan's part in {}", q.pr.repo),
                                run_guard::NextStep::Work,
                                steps::STEP_DELAY_SECS,
                            )
                            .await;
                            if handoff.continued() {
                                close_memory(state, agent_memory.take()).await;
                                return Ok(());
                            }
                        }
                    }
                }
            }

            if pr_results.is_empty()
                && plan_repos
                    .parts
                    .iter()
                    .all(|p| p.held == common::plan_repos::LEFT_OUT)
            {
                let why = "Stopped without a pull request: CoderHelm tried several different \
                           approaches in every repository of the plan and could build none of its \
                           tasks. Each task names its reason in the plan.";
                stop_run(
                    state,
                    msg,
                    run_id,
                    why,
                    common::run_ending::Stopped {
                        reason: common::run_ending::Stop::Guard { why: why.into() },
                        tried: common::run_ending::Tried::default(),
                    },
                    usage,
                    start.elapsed().as_secs(),
                )
                .await;
                close_memory(state, agent_memory.take()).await;
                return Ok(());
            }
            if pr_results.is_empty() {
                close_memory(state, agent_memory.take()).await;
                return Err(no_pull_request_error(first_error, &no_step, &plan_repos));
            }

            // Each PR names its siblings, which part of the plan it is
            // ("part 1 of 2") and the order they merge in (the plan's
            // repository order), once every part has its pull request.
            let mut siblings: Vec<(String, String, u64)> = pr_results
                .iter()
                .map(|p| (p.repo.0.clone(), p.repo.1.clone(), p.pr_number))
                .collect();
            let order = |o: &str, n: &str| {
                plan_repos
                    .parts
                    .iter()
                    .position(|p| p.repo.eq_ignore_ascii_case(&format!("{o}/{n}")))
                    .unwrap_or(usize::MAX)
            };
            siblings.sort_by_key(|(o, n, _)| order(o, n));
            pr::link_siblings(&github, &siblings, &unchanged_repos).await;
            // A repository nobody could name a file for isn't done: the pull
            // request says so at its top and stays a draft.
            infra_repo::write_elsewhere(&github, &siblings, &unnamed_repos).await;

            // Followed once every repository's part is in its pull request.
            let first = pr_results.first().map_or(0, |p| p.pr_number);
            let run = (msg.team_id.as_str(), run_id);
            words::followed_in_all(state, run, &plan_repos, first, &merged).await;

            // Save checkpoint + set awaiting_ci with all PRs. The run's own
            // checkpoint names a branch of the run's repository only: the
            // others' are on their own checkpoints.
            if let Some(own) = pr_results.iter().find(|p| {
                format!("{}/{}", p.repo.0, p.repo.1)
                    .eq_ignore_ascii_case(&format!("{}/{}", msg.repo_owner, msg.repo_name))
            }) {
                save_checkpoint(state, &msg.team_id, run_id, "pr", &own.branch, 0, usage).await;
            }

            let duration = start.elapsed().as_secs();
            let now = chrono::Utc::now().to_rfc3339();
            let delta = usage.unrecorded();

            // Each pull request with its own repository; the record's repo,
            // number, branch and URL all come from one of them (the one in
            // the run's repo when there is one), never mixed across repos.
            let run_prs: Vec<common::run_prs::RunPr> = pr_results
                .iter()
                .map(|p| common::run_prs::RunPr {
                    repo: format!("{}/{}", p.repo.0, p.repo.1),
                    pr_number: p.pr_number,
                    branch: p.branch.clone(),
                    url: p.pr_url.clone(),
                    outcome: String::new(),
                })
                .collect();
            let run_repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
            let primary = common::run_prs::primary(&run_prs, &run_repo)
                .cloned()
                .unwrap_or_default();

            let (prs_clause, prs_values) = common::run_prs::set_clause(&run_prs);
            let mut multi = state
                .dynamo
                .update_item()
                .table_name(&state.config.runs_table_name)
                .key("team_id", attr_s(&msg.team_id))
                .key("run_id", attr_s(run_id))
                .update_expression(format!(
                    "SET #status = :s, pr_url = :pr, pr_number = :pn, branch = :b, {prs_clause}, \
                     repo = :repo, team_repo = :tr, \
                     tokens_in = if_not_exists(tokens_in, :uzero) + :ti, tokens_out = if_not_exists(tokens_out, :uzero) + :to, \
             cache_read_tokens = if_not_exists(cache_read_tokens, :uzero) + :crt, cache_write_tokens = if_not_exists(cache_write_tokens, :uzero) + :cwt, \
             cost_usd = if_not_exists(cost_usd, :uzero) + :c, duration_s = :d, updated_at = :t, current_pass = :cp, \
                     status_run_id = :sri, mcp_servers = :mcp",
                ))
                .expression_attribute_names("#status", "status")
                // Never resurrect a cancelled run (mirrors the single-repo guard).
                .condition_expression(common::run_status::not_ended("#status"))
                .ended_values()
                .expression_attribute_values(":s", attr_s("awaiting_ci"))
                .expression_attribute_values(":pr", attr_s(&primary.url))
                .expression_attribute_values(":pn", attr_n(primary.pr_number))
                .expression_attribute_values(":b", attr_s(&primary.branch))
                .expression_attribute_values(":repo", attr_s(&primary.repo))
                .expression_attribute_values(":tr", attr_s(&format!("{}#{}", msg.team_id, primary.repo)))
                .usage_values(&delta)
                .expression_attribute_values(":d", attr_n(duration))
                .expression_attribute_values(":t", attr_s(&now))
                .expression_attribute_values(":cp", attr_s("awaiting_ci"))
                .expression_attribute_values(":sri", common::run_ending::working(common::run_ending::Working::AwaitingCi, run_id).sri_attr())
                .expression_attribute_values(
                    ":mcp",
                    AttributeValue::L(used_mcp_ids.iter().map(|id| attr_s(id)).collect()),
                );
            for (name, value) in prs_values {
                multi = multi.expression_attribute_values(name, value);
            }
            let multi_res = multi.send().await;
            if let Err(e) = multi_res {
                if format!("{e:?}").contains("ConditionalCheckFailed") {
                    info!(
                        run_id,
                        "Multi-repo run cancelled during orchestration — not setting awaiting_ci"
                    );
                    resume::record_usage(state, &msg.team_id, run_id, usage).await;
                    return Ok(());
                }
                return Err(e.into());
            }
            usage.mark_recorded(&delta);
            let branches: Vec<run_files::Branch> = pr_results
                .iter()
                .map(|p| run_files::Branch {
                    owner: &p.repo.0,
                    repo: &p.repo.1,
                    base: &p.base,
                    branch: &p.branch,
                })
                .collect();
            run_files::record(
                state,
                &github,
                &msg.team_id,
                run_id,
                &msg.ticket_id,
                &branches,
            )
            .await;

            info!(
                run_id,
                pr_count = pr_results.len(),
                "Multi-repo run set to awaiting_ci"
            );
            let repos: Vec<String> = run_prs.iter().map(|p| p.repo.clone()).collect();
            supersede_moved_prs(state, &provider, &github, &history, &repos, &primary.url).await;

            // Schedule a safety-net resume
            if !state.config.ci_fix_queue_url.is_empty() {
                let resume_body = serde_json::json!({
                    "type": "resume",
                    "team_id": msg.team_id,
                    "run_id": run_id,
                    "installation_id": msg.installation_id,
                });
                let _ = state
                    .sqs
                    .send_message()
                    .queue_url(&state.config.ci_fix_queue_url)
                    .message_body(resume_body.to_string())
                    .delay_seconds(120)
                    .send()
                    .await;
            }

            if let Some(mem) = agent_memory {
                if let Err(e) = mem.close_and_upload(state).await {
                    warn!(run_id, error = %e, "Failed to persist agent memory");
                }
            }

            return Ok(());
        }

        // --- Single-repo path (existing) ---

        // Write final repo to run record (after validate_plan may have switched it)
        let final_repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
        let _ = state
            .dynamo
            .update_item()
            .table_name(&state.config.runs_table_name)
            .key("team_id", attr_s(&msg.team_id))
            .key("run_id", attr_s(run_id))
            .update_expression("SET repo = :r, team_repo = :tr")
            .expression_attribute_values(":r", attr_s(&final_repo))
            .expression_attribute_values(":tr", attr_s(&format!("{}#{}", msg.team_id, final_repo)))
            .send()
            .await;

        // Record the branch BEFORE implement runs: if implement dies mid-way
        // (turn exhaustion, API failure), salvage needs the branch name, and
        // the last successful checkpoint ("plan") doesn't carry one. The
        // distinct pass name keeps can_skip_implement from treating an
        // unfinished implement as done on SQS redelivery.
        save_checkpoint(
            state,
            &msg.team_id,
            run_id,
            "implement_started",
            &branch_name,
            0,
            usage,
        )
        .await;
        // Planning (and a re-plan) can use most of a step: the coder never
        // starts with a few seconds left, writes nothing and ends the run as
        // "made no write". It starts in a fresh step with its full time.
        if remaining_secs(start) < MIN_TIME_FOR_IMPLEMENT_SECS {
            let resume_from = Some(("implement_started".to_string(), branch_name.clone(), 0u8));
            let handoff = try_auto_continue(
                state,
                msg,
                run_id,
                &resume_from,
                &["implement_started"],
                false,
                "Planning used most of this step; the coder starts in a fresh one",
                run_guard::NextStep::Work,
            )
            .await;
            if handoff.continued() {
                close_memory(state, agent_memory.take()).await;
                return Ok(());
            }
        }
        // A continuation picks up the planned tasks the branch doesn't do yet.
        let still_to_do = if msg.continuation > 0 {
            continuation_feedback(
                state,
                run_id,
                &github,
                msg,
                &plan_result,
                &branch_name,
                stall_rung,
                true,
            )
            .await
        } else {
            None
        };
        // The strongest model for a core task that resisted the other rungs.
        let effective_complexity = if stall_rung == supervisor::Rung::Escalate {
            "complex".to_string()
        } else {
            effective_complexity.to_string()
        };
        let pass_start = std::time::Instant::now();
        let usage_before = usage.clone();
        let mut result = if let Some(run) = dep_run.take() {
            let work = dep_fix::Work {
                state,
                msg,
                github: &github,
                run_id,
                branch: &branch_name,
                deadline: implement_deadline,
                rules: &rules,
                repo_instructions: &repo_instructions,
                provider: &provider,
                file_cache: &file_cache,
            };
            let run = match dep_fix::drive(&work, run, usage).await? {
                dep_fix::Driven::Done(run) => run,
                dep_fix::Driven::Handoff(mut run) => {
                    let resume_from =
                        Some(("implement_started".to_string(), branch_name.clone(), 0u8));
                    let handoff = try_auto_continue(
                        state,
                        msg,
                        run_id,
                        &resume_from,
                        &["implement_started"],
                        false,
                        "The dependency checks continue in a fresh step",
                        run_guard::NextStep::Work,
                    )
                    .await;
                    if handoff.continued() {
                        close_memory(state, agent_memory.take()).await;
                        return Ok(());
                    }
                    // No next step: what is verified ships, the rest waits.
                    run.finish_now("not verified: the run had no step left to verify it");
                    dep_fix::save(state, msg, run_id, &run).await;
                    run
                }
            };
            dep_fix::settle(state, msg, &run).await;
            plan_result = dep_fix::plan_result(&run, true);
            dep_mechanical = run.code_fixes == 0;
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &format!(
                    "Dependency fix: {} bump(s) applied and verified, {} deferred with their reasons",
                    run.applied.len(),
                    run.all_deferred().len()
                ),
            )
            .await;
            if run.applied.is_empty() {
                // Nothing could ship safely: the run says why and ends,
                // never a question.
                dep_fix::complete_without_pr(state, msg, run_id, usage, start, &run).await;
                close_memory(state, agent_memory.take()).await;
                return Ok(());
            }
            dep_fix::implement_result(&github, msg, &branch_name, &run).await
        } else {
            implement::run(
                state,
                msg,
                &github,
                &plan_result,
                &branch_name,
                &rules,
                &repo_instructions,
                still_to_do.as_deref(),
                &effective_complexity,
                &provider,
                usage,
                &file_cache,
                Some(run_id),
                implement_deadline,
                write_guard::RoundFor::PlanTasks,
            )
            .await?
        };
        // The run's own tooling failing is never a question (stop rule 1):
        // a pass that changed nothing after a command failed for want of a
        // dependency or tool gets that package's dependencies installed with
        // its own manager and the command retried; fixed, the pass runs once
        // more; still failing, the run ends as a tooling failure naming the
        // exact command and error.
        if result.files_modified.is_empty() && ticket_update_pr.is_none() {
            let outputs = common::stop_rules::tooling::tool_outputs(&result.conversation_log);
            let failure = common::stop_rules::tooling::from_check_lines(
                &result.evidence.checks,
                &outputs.join("\n"),
            )
            .or_else(|| common::stop_rules::tooling::from_text(&result.evidence.notes));
            // The sandbox itself gave no result: nothing to install, and
            // still never a question.
            let sandbox = result.evidence.sandbox.failure.as_deref().map(|why| {
                common::stop_rules::tooling::ToolingFailure::new(
                    common::truncate_str(&result.evidence.checks.join("; "), 300),
                    &format!("the sandbox gave no result: {why}"),
                )
            });
            if let (None, Some(f)) = (&failure, sandbox) {
                close_memory(state, agent_memory.take()).await;
                return Err(f.reason().into());
            }
            if let Some(f) = failure {
                warn!(run_id, command = %f.command, error = %f.error, "No change after a tooling failure");
                match stop_gate::repair(state, &github, msg, &provider, run_id, &branch_name, &f)
                    .await
                {
                    common::stop_rules::tooling::Repair::Fixed { tried } => {
                        add_progress_note(
                            state,
                            &msg.team_id,
                            run_id,
                            &format!(
                                "Tooling repaired (`{}` passes after {}); implementing again",
                                f.command,
                                tried.join("; ")
                            ),
                        )
                        .await;
                        let note = format!(
                            "Your last attempt changed nothing after `{}` failed with: {}. That \
                             was CoderHelm's own environment, not the ticket: the package's \
                             dependencies are installed now and the command passes. Make the \
                             change the plan describes.",
                            f.command, f.error
                        );
                        result = implement::run(
                            state,
                            msg,
                            &github,
                            &plan_result,
                            &branch_name,
                            &rules,
                            &repo_instructions,
                            Some(&note),
                            &effective_complexity,
                            &provider,
                            usage,
                            &file_cache,
                            Some(run_id),
                            implement_deadline,
                            write_guard::RoundFor::PlanTasks,
                        )
                        .await?;
                    }
                    common::stop_rules::tooling::Repair::Failed(f) => {
                        close_memory(state, agent_memory.take()).await;
                        return Err(f.reason().into());
                    }
                }
            }
        }
        // The ticket-update note is for the main implement only; later fix
        // passes (test/security) must not read "make no edits if it matches".
        msg.ticket_update_note = None;
        write_pass_trace(
            state,
            &msg.team_id,
            run_id,
            "implement",
            pass_start,
            &usage_before,
            usage,
            None,
        )
        .await;
        words::coded(state, &msg.team_id, run_id).await;
        save_checkpoint(
            state,
            &msg.team_id,
            run_id,
            "implement",
            &branch_name,
            0,
            usage,
        )
        .await;
        info!(
            run_id,
            files = result.files_modified.len(),
            "Implement complete"
        );

        // Save conversation log to S3
        write_conversation_log(
            state,
            &msg.team_id,
            run_id,
            "implement",
            &result.conversation_log,
        )
        .await;

        add_progress_note(
            state,
            &msg.team_id,
            run_id,
            &format!(
                "Implemented changes across {} file(s)",
                result.files_modified.len()
            ),
        )
        .await;

        // If no files were changed, comment on the issue and stop — don't open
        // an empty PR. This is a needs_input outcome (mirroring the plan-pass
        // clarification branch): the ticket lacks detail, a reply re-triggers.
        // It used to `return Err`, which routed through fail_run — marking the
        // run failed AND posting a second, generic failure comment on top of
        // the clarification comment.
        // Ticket update on an open PR where the agent found the branch already
        // matches the new ticket: that is a finished run, not a request for
        // more detail. Keep the PR and complete.
        if let (true, Some(pr_number)) = (result.files_modified.is_empty(), ticket_update_pr) {
            info!(
                run_id,
                pr_number, "Ticket update: PR already matches the updated ticket"
            );
            let note = format!("PR #{pr_number} already matches the updated ticket");
            add_progress_note(state, &msg.team_id, run_id, &note).await;
            let pr_url = existing_pr
                .as_ref()
                .and_then(|p| p["html_url"].as_str())
                .unwrap_or("")
                .to_string();
            let duration = start.elapsed().as_secs();
            let delta = usage.unrecorded();
            let now = chrono::Utc::now().to_rfc3339();
            let wrote = state
                .dynamo
                .update_item()
                .table_name(&state.config.runs_table_name)
                .key("team_id", attr_s(&msg.team_id))
                .key("run_id", attr_s(run_id))
                .update_expression(
                    "SET #status = :s, status_run_id = :sri, pr_number = :pn, pr_url = :pu, \
                     branch = :b, tokens_in = if_not_exists(tokens_in, :uzero) + :ti, tokens_out = if_not_exists(tokens_out, :uzero) + :to, \
             cache_read_tokens = if_not_exists(cache_read_tokens, :uzero) + :crt, cache_write_tokens = if_not_exists(cache_write_tokens, :uzero) + :cwt, \
             cost_usd = if_not_exists(cost_usd, :uzero) + :c, duration_s = :d, updated_at = :t, \
                     current_pass = :cp",
                )
                .expression_attribute_names("#status", "status")
                .condition_expression(common::run_status::not_ended("#status"))
                .ended_values()
                // Delivered on the pull request that already matches
                // (`common::run_ending`).
                .run_status(
                    ":s",
                    &common::run_ending::gate(
                        run_id,
                        &common::run_ending::delivered(
                            common::run_status::COMPLETED,
                            pr_number,
                            &pr_url,
                        ),
                    ),
                )
                .expression_attribute_values(":pn", attr_n(pr_number))
                .expression_attribute_values(":pu", attr_s(&pr_url))
                .expression_attribute_values(":b", attr_s(&branch_name))
                .usage_values(&delta)
                .expression_attribute_values(":d", attr_n(duration))
                .expression_attribute_values(":t", attr_s(&now))
                .expression_attribute_values(":cp", attr_s("done"))
                .send()
                .await
                .is_ok();
            if wrote {
                usage.mark_recorded(&delta);
                self::webhooks::emit_run(state, &msg.team_id, run_id, "completed").await;
            }
            close_memory(state, agent_memory.take()).await;
            return Ok(());
        }

        // A step that wrote no file is judged on the run's whole work: the
        // branch's diff against its base, summed over every step (a
        // continuation's earlier steps, or the open pull request it
        // continues). Only a branch with none of the work, and a ticket that
        // names no file, ever reaches the "add more detail" ending below.
        if result.files_modified.is_empty() {
            let work = plan_coverage::changed_files(
                &github,
                &msg.repo_owner,
                &msg.repo_name,
                &msg.base_branch,
                &branch_name,
            )
            .await
            .map(|c| run_end::work_files(&c, &msg.ticket_id));
            let tasks = plan_coverage::tasks_for(
                &github,
                &msg.repo_owner,
                &msg.repo_name,
                &branch_name,
                &plan_result.tasks,
            )
            .await;
            let ticket_names_files =
                run_end::ticket_names_files(&format!("{}\n{}", msg.title, msg.body));
            // Writes GitHub refused for a while, or GitHub refusing right
            // now, are a wait: never "the coder wrote no file".
            let outside = github.outside().map(|p| (p.cause, p.until));
            let mut verdict = run_end::judge(
                work.as_deref(),
                &tasks,
                &run_end::coder_questions(&result.evidence.notes),
                ticket_names_files,
                &result.writes,
                outside,
            );
            // The coder ran out of this step's time before writing: that is
            // never "made no write" or a question. It builds in a fresh step.
            if result.timed_out
                && matches!(
                    verdict,
                    run_end::Empty::Unbuilt(_) | run_end::Empty::Ask(_) | run_end::Empty::Generic
                )
            {
                let resume_from = Some(("implement_started".to_string(), branch_name.clone(), 0u8));
                let handoff = try_auto_continue(
                    state,
                    msg,
                    run_id,
                    &resume_from,
                    &["implement_started"],
                    false,
                    "The coder ran out of this step's time before writing a file",
                    run_guard::NextStep::Work,
                )
                .await;
                if handoff.continued() {
                    close_memory(state, agent_memory.take()).await;
                    return Ok(());
                }
            }
            // Nothing on the branch, and the plan says what to build: one
            // more build, told every task, before anything is asked.
            if matches!(verdict, run_end::Empty::Unbuilt(_))
                && tasks.iter().any(|t| !t.optional && !t.generated)
                && has_time_for_remediation(start)
            {
                add_progress_note(
                    state,
                    &msg.team_id,
                    run_id,
                    "The coder wrote no file and the branch has none of the change: building again, told every planned task",
                )
                .await;
                let again = implement::run(
                    state,
                    msg,
                    &github,
                    &plan_result,
                    &branch_name,
                    &rules,
                    &repo_instructions,
                    Some(&run_end::build_round_feedback(&tasks)),
                    &effective_complexity,
                    &provider,
                    usage,
                    &file_cache,
                    Some(run_id),
                    implement_deadline,
                    write_guard::RoundFor::PlanTasks,
                )
                .await?;
                if again.files_modified.is_empty() {
                    let mut evidence = std::mem::take(&mut result.evidence);
                    evidence.merge(again.evidence);
                    result.writes.merge(again.writes);
                    verdict = run_end::judge(
                        work.as_deref(),
                        &tasks,
                        &run_end::coder_questions(&evidence.notes),
                        ticket_names_files,
                        &result.writes,
                        github.outside().map(|p| (p.cause, p.until)),
                    );
                    result.evidence = evidence;
                } else {
                    verdict = run_end::Empty::Carry(again.files_modified.clone());
                    result.evidence.merge(again.evidence);
                    result.conversation_log.extend(again.conversation_log);
                }
            }
            match verdict {
                run_end::Empty::Carry(files) => {
                    add_progress_note(
                        state,
                        &msg.team_id,
                        run_id,
                        &format!(
                            "This step wrote no new file; the branch holds the run's work on {} file(s): checking it against the plan",
                            files.len()
                        ),
                    )
                    .await;
                    result.files_modified = files;
                }
                run_end::Empty::Ask(qs) => {
                    let proposed = run_end::questions_from(&qs);
                    let judged = stop_judge::decide(
                        state,
                        &provider,
                        usage,
                        &msg.team_id,
                        &stop_judge::run_subject(run_id),
                        "",
                        stop_judge::ask_picture(
                            "implement",
                            "the coder built what it could and asks for a decision",
                            msg,
                            &proposed,
                        ),
                    )
                    .await;
                    if judged.proceeds() {
                        // Nothing to commit and nothing to ask: a failure the
                        // run page names (Retry carries the assumption on).
                        close_memory(state, agent_memory.take()).await;
                        return Err(format!(
                            "The coder made no change and asked for a decision; the stop judge \
                             found it isn't one only a person has. Assumed: {}. Retry to build \
                             on that.",
                            judged.assumption().unwrap_or("")
                        )
                        .into());
                    }
                    let asked = stop_judge::questions_for(&judged, &proposed);
                    let text = format!(
                        "I built what I could and need a decision before I go on:\n\n{}",
                        stop_judge::stop_text(
                            &judged,
                            &qs.iter()
                                .map(|q| format!("- {q}"))
                                .collect::<Vec<_>>()
                                .join("\n")
                        )
                    );
                    ask_on_ticket(
                        state,
                        msg,
                        run_id,
                        &github,
                        &asked,
                        &text,
                        &text,
                        "A decision is needed",
                        &judged,
                    )
                    .await;
                    let wait = stop_judge::wait_for(&judged, &asked, None, &ticket_url(msg));
                    mark_run_needs_input(
                        state,
                        msg,
                        run_id,
                        usage,
                        start,
                        &used_mcp_ids,
                        &wait,
                        &judged,
                        supervisor::HumanOnly::ProductDecision,
                    )
                    .await;
                    close_memory(state, agent_memory.take()).await;
                    return Ok(());
                }
                run_end::Empty::Unbuilt(reason) | run_end::Empty::Rejected(reason) => {
                    close_memory(state, agent_memory.take()).await;
                    return Err(reason.into());
                }
                // GitHub refused the writes (or the diff) for a while: the
                // run waits and goes on by itself (`orchestrate_ticket`).
                run_end::Empty::Wait(cause, until) => {
                    close_memory(state, agent_memory.take()).await;
                    return Err(Box::new(crate::clients::github::GitHubPaused {
                        cause,
                        until,
                    }));
                }
                run_end::Empty::Generic => {}
            }
        }

        if result.files_modified.is_empty() {
            warn!(run_id, "Implement pass produced zero file changes");
            // The files it went for were in a different repo of the org (one
            // this team hasn't turned on), so it could look but not change.
            // Saying that is the useful answer; "add more detail" is not.
            let elsewhere =
                repos_reached_for(&result.conversation_log, &msg.repo_owner, &msg.repo_name);
            let elsewhere_note = (!elsewhere.is_empty()).then(|| {
                format!(
                    "The file(s) this ticket changes look like they're in {}, not {}/{}, so I could \
                     read them but not change them. Turn that repo on for CoderHelm (Repos page) and \
                     re-run, or move the ticket to it.",
                    elsewhere.iter().map(|r| format!("`{r}`")).collect::<Vec<_>>().join(", "),
                    msg.repo_owner,
                    msg.repo_name
                )
            });
            let raw_clarification = elsewhere_note.as_deref().unwrap_or(
                "I made no file changes for this ticket, after a second attempt with a different \
                 approach: the ticket doesn't say what to change in a way I can act on. One answer \
                 lets me finish it:\n\
                 - Which file(s) or component(s) should change?\n\
                 - The expected vs. current behavior, or the exact values/content to use?",
            );
            let clarification =
                formatter::format_with_voice(state, &voice, raw_clarification, &provider, usage)
                    .await;
            // With no other repo to point at, the two things a person can
            // add are asked one by one, so the run page takes the answers.
            let questions = if elsewhere_note.is_some() {
                Vec::new()
            } else {
                empty_change_questions()
            };
            // A repository the team hasn't turned on is access only a person
            // can give; anything else goes to the stop judge, and a proceed
            // is a failure to retry, never generic questions.
            let judged = match elsewhere_note.as_deref() {
                Some(note) => {
                    stop_judge::cannot_proceed(
                        state,
                        &msg.team_id,
                        &stop_judge::run_subject(run_id),
                        stop_judge::Kind::Ask,
                        "implement",
                        note,
                    )
                    .await
                }
                None => {
                    stop_judge::decide(
                        state,
                        &provider,
                        usage,
                        &msg.team_id,
                        &stop_judge::run_subject(run_id),
                        "",
                        stop_judge::ask_picture(
                            "implement",
                            "the coder produced no file changes",
                            msg,
                            &questions,
                        ),
                    )
                    .await
                }
            };
            if judged.proceeds() {
                close_memory(state, agent_memory.take()).await;
                return Err(format!(
                    "The coder produced no file changes. Nothing was asked of a person: the stop \
                     judge found the ticket answers it. Assumed: {}. Retry the run.",
                    judged.assumption().unwrap_or("")
                )
                .into());
            }
            let questions = stop_judge::questions_for(&judged, &questions);
            ask_on_ticket(
                state,
                msg,
                run_id,
                &github,
                &questions,
                &clarification,
                &clarification,
                "More detail needed",
                &judged,
            )
            .await;

            let wait = if judged.hold().is_some() {
                stop_judge::wait_for(&judged, &questions, None, &ticket_url(msg))
            } else {
                wait_on_ticket(msg, &questions, raw_clarification)
            };
            mark_unbuilt_needs_input(
                state,
                msg,
                run_id,
                usage,
                start,
                &wait,
                raw_clarification,
                &judged,
            )
            .await;
            close_memory(state, agent_memory.take()).await;
            return Ok(());
        }

        result
    };

    // --- Plan check: the plan is done, task by task, before the PR ---
    // What the implement pass changed is compared with the plan's checklist;
    // tasks not done get rounds aimed at them, then a fresh invocation, and a
    // pull request never opens with planned work missing.
    check_cancelled(state, &msg.team_id, run_id).await?;
    let mut impl_result = impl_result;
    let mut plan_optional: Vec<proof::Finding> = Vec::new();
    // A step resuming at a gate passed the plan check in an earlier step.
    let coverage = if resume_gate.is_some() {
        plan_optional = resumed_optional(&github, msg, &plan_result, &branch_name).await;
        None
    } else {
        plan_coverage::close_gaps(
            &plan_coverage::Work {
                state,
                msg,
                github: &github,
                plan: &plan_result,
                branch: &branch_name,
                rules: &rules,
                repo_instructions: &repo_instructions,
                provider: &provider,
                file_cache: &file_cache,
                run_id,
                deadline: implement_deadline,
            },
            &mut impl_result.evidence,
            usage,
            || has_time_for_remediation(start),
        )
        .await
    };
    if let Some(mut cov) = coverage {
        let dropped = plan_coverage::drop_non_core(&mut cov, &msg.body);
        if !dropped.is_empty() {
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &format!(
                    "Dropped {} planned task(s) not core to the ticket (documentation it doesn't name), named under Open items: {}",
                    dropped.len(),
                    dropped
                        .iter()
                        .map(|t| format!("`{}`", t.path))
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
            )
            .await;
        }
        run_guard::progress(
            state,
            &msg.team_id,
            run_id,
            run_guard::Progress::TasksDone(cov.done.len()),
        )
        .await;
        // Only the tasks the branch did are checked off, so the run page and
        // a later attempt see the truth.
        // A task the coder settled without a change says so on its line,
        // so a later step reads it as optional, never asks for it again.
        save_checked_tasks(
            state,
            msg,
            run_id,
            &plan_coverage::with_declined(
                &plan_coverage::checked_tasks_md(&plan_result.tasks, &cov),
                &cov.missing,
            ),
        )
        .await;
        add_progress_note(
            state,
            &msg.team_id,
            run_id,
            &plan_coverage::progress_note(&cov),
        )
        .await;
        let generated = cov.generated_missing();
        if !generated.is_empty() {
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &format!(
                    "Generated file(s) the plan names are left to the generator check, which runs their generator before the pull request: {}",
                    generated
                        .iter()
                        .map(|t| format!("`{}`", t.path))
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
            )
            .await;
        }
        match plan_coverage::next(&cov, plan_coverage::MAX_ROUNDS, false) {
            plan_coverage::Next::Complete => {
                run_guard::progress(state, &msg.team_id, run_id, run_guard::Progress::WorkDone)
                    .await;
            }
            plan_coverage::Next::OpenWithOptional => {
                run_guard::progress(state, &msg.team_id, run_id, run_guard::Progress::WorkDone)
                    .await;
                plan_optional = plan_coverage::optional_findings(&cov);
            }
            plan_coverage::Next::Round | plan_coverage::Next::Unfinished => {
                // A step whose work and rounds moved nothing is not stopped
                // here: the next step sees no progress, and two such steps
                // in a row stop the run with what was stuck (see `steps`).
                // A fresh invocation, with its own time, continues from this
                // branch (bounded); the continuation is told what's left.
                save_checkpoint(
                    state,
                    &msg.team_id,
                    run_id,
                    "implement_started",
                    &branch_name,
                    0,
                    usage,
                )
                .await;
                let resume_from = Some(("implement_started".to_string(), branch_name.clone(), 0u8));
                let handoff = try_auto_continue(
                    state,
                    msg,
                    run_id,
                    &resume_from,
                    &["implement_started"],
                    false,
                    &format!(
                        "{} planned task(s) not done yet",
                        cov.required_missing().len()
                    ),
                    run_guard::NextStep::Work,
                )
                .await;
                if handoff.continued() {
                    close_memory(state, agent_memory.take()).await;
                    return Ok(());
                }
                // No next step (the usage limit): stop without a pull
                // request, the work kept on a branch a later run won't reset.
                save_checkpoint(
                    state,
                    &msg.team_id,
                    run_id,
                    "implement",
                    &branch_name,
                    0,
                    usage,
                )
                .await;
                let kept =
                    keep_wip_branch(&github, &msg.repo_owner, &msg.repo_name, &branch_name).await;
                close_memory(state, agent_memory.take()).await;
                return Err(plan_coverage::stop_reason(&cov, &kept).into());
            }
        }
    }

    // --- After the implement work: generators, test, security ---
    // Never started without the time to finish: a fresh step with its own
    // budget picks the run up here.
    let run_verify = steps::Gate::Verify.runs_from(resume_gate);
    if run_verify && !has_time_for_remediation(start) {
        close_memory(state, agent_memory.take()).await;
        return hand_off_at(
            state,
            msg,
            &github,
            run_id,
            &branch_name,
            steps::Gate::Verify,
            None,
            "The work is built; its test and security audit need more time than this step has left",
            usage,
            false,
        )
        .await;
    }
    // The generators whose inputs the work changed run now, by the worker,
    // and their output is committed with it: never left to the coder
    // calling run_codegen. The generator check later only verifies.
    let mut generated_at: Option<String> = None;
    if run_verify {
        let gen_work = plan_coverage::Work {
            state,
            msg,
            github: &github,
            plan: &plan_result,
            branch: &branch_name,
            rules: &rules,
            repo_instructions: &repo_instructions,
            provider: &provider,
            file_cache: &file_cache,
            run_id,
            deadline: implement_deadline,
        };
        match generators::after_step(&gen_work).await {
            generators::AfterStep::NotNeeded => {}
            generators::AfterStep::Fresh(head, notes) => {
                for n in notes {
                    add_progress_note(state, &msg.team_id, run_id, &n).await;
                }
                generated_at = Some(head);
            }
            generators::AfterStep::Left(notes) => {
                for n in notes {
                    add_progress_note(state, &msg.team_id, run_id, &n).await;
                }
            }
            generators::AfterStep::OutOfTime => {
                close_memory(state, agent_memory.take()).await;
                return hand_off_at(
                    state,
                    msg,
                    &github,
                    run_id,
                    &branch_name,
                    steps::Gate::Verify,
                    None,
                    "The work changed files a code generator reads and this step has too little time left for the generator's build",
                    usage,
false,
)
                .await;
            }
        }
    }

    // --- Adversarial Test (multi-repo path) ---
    check_cancelled(state, &msg.team_id, run_id).await?;
    read_ticket_comments(state, msg, run_id, usage).await?;
    let tested_at = github
        .get_ref(&msg.repo_owner, &msg.repo_name, &branch_name)
        .await
        .unwrap_or_default();
    let already_tested = !tested_at.is_empty() && ledger.update(|l| l.tested_head == tested_at);
    // A dependency run that changed only manifests and lockfiles, each set
    // verified with the repository's own checks in the sandbox, has no code
    // for the model's test writer or audit to read: both are skipped.
    let dep_mechanical = dep_mechanical
        || (common::security_fixes::is_ticket(&msg.ticket_id)
            && dep_fix::mechanical(state, msg, &github, run_id, &branch_name).await);
    if dep_mechanical && run_verify {
        add_progress_note(
            state,
            &msg.team_id,
            run_id,
            "Dependency fix: only manifests and lockfiles changed, each set verified in the sandbox; the model's test writer and audit are skipped",
        )
        .await;
    }
    if run_verify && !already_tested && !dep_mechanical && has_time_for_remediation(start) {
        update_pass(state, &msg.team_id, run_id, "test").await?;
        let pass_start = std::time::Instant::now();
        let usage_before = usage.clone();
        let test_issues = adversarial_test(
            state,
            msg,
            &github,
            &plan_result,
            &branch_name,
            &provider,
            usage,
            &file_cache,
            &impl_result.files_modified,
            run_id,
        )
        .await;
        write_pass_trace(
            state,
            &msg.team_id,
            run_id,
            "test",
            pass_start,
            &usage_before,
            usage,
            None,
        )
        .await;

        if !test_issues.is_empty() {
            warn!(run_id, "Adversarial test found issues — running auto-fix");
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                "Test found issues — auto-fixing",
            )
            .await;

            let fix_plan = plan::PlanResult {
                proposal: String::new(),
                tasks: String::new(),
                spec: String::new(),
                design: String::new(),
                repo_tasks: vec![],
                fix: None,
            };
            let fix_cache = FileCache::default();
            // Fixer gets the same rules/conventions as the original implement
            // — it used to run with empty rules and instructions, free to
            // violate every must-rule while "fixing".
            if let Err(e) = implement::run(
                state,
                msg,
                &github,
                &fix_plan,
                &branch_name,
                &rules,
                &repo_instructions,
                Some(&test_issues),
                "simple",
                &provider,
                usage,
                &fix_cache,
                Some(run_id),
                // Stops at the step deadline, never relying on the
                // invocation being cut off.
                implement_deadline,
                write_guard::RoundFor::TestFix,
            )
            .await
            {
                warn!(run_id, error = %e, "Test auto-fix failed, proceeding anyway");
            }
        }
        ledger.update(|l| l.tested_head = tested_at.clone());
        ledger.save(state, &msg.team_id, run_id).await;
    }

    // A step resuming at a later gate has the audit's verdict from the
    // step that ran it.
    let (security_verdict, security_round) = if let Some(c) =
        step_state.carry.clone().filter(|_| !run_verify)
    {
        (c.security, c.security_round)
    } else if dep_mechanical
        || local_run::machine_checks::load(state, &msg.team_id, run_id)
            .await
            .is_some()
    {
        // A change its machine checked was reviewed there, for security too;
        // one it didn't review is an open item (`machine_checks`).
        (security::Verdict::Passed, None)
    } else {
        // --- Security Audit (before PR — ensures only security-clean code is published) ---
        check_cancelled(state, &msg.team_id, run_id).await?;
        update_pass(state, &msg.team_id, run_id, "security").await?;
        let pass_start = std::time::Instant::now();
        let usage_before = usage.clone();
        let mut security_verdict = security::Verdict::of(
            security::run(
                state,
                msg,
                &github,
                &plan_result,
                &branch_name,
                &repo_instructions,
                &provider,
                usage,
                &file_cache,
                Some(run_id),
            )
            .await,
        );
        if let security::Verdict::NotChecked(e) = &security_verdict {
            warn!(run_id, error = %e, "Security pass errored: the PR opens as a draft with it under Open items");
        }
        write_pass_trace(
            state,
            &msg.team_id,
            run_id,
            "security",
            pass_start,
            &usage_before,
            usage,
            None,
        )
        .await;
        save_checkpoint(
            state,
            &msg.team_id,
            run_id,
            "security",
            &branch_name,
            0,
            usage,
        )
        .await;
        info!(
            run_id,
            passed = security_verdict.passed(),
            "Security audit complete"
        );
        add_progress_note(
        state,
        &msg.team_id,
        run_id,
        match &security_verdict {
            security::Verdict::Passed => "Security audit passed",
            security::Verdict::Findings(_) => "Security issues found, fixing",
            security::Verdict::NotChecked(_) => {
                "The security check couldn't run; the pull request stays a draft with that under Open items"
            }
        },
    )
    .await;

        // What a security round on the PR is told, when the fix (or the check)
        // continues in a fresh invocation after the PR opens.
        let mut security_round: Option<String> = None;
        if let security::Verdict::NotChecked(why) = &security_verdict {
            security_round = Some(security::recheck_feedback(why));
        }
        if let security::Verdict::Findings(summary) = security_verdict.clone() {
            if !has_time_for_remediation(start) {
                // Too little of this invocation is left to fix them here: the fix
                // is a round of its own on the pull request, with its own budget,
                // and the PR stays a draft with the issues under Open items until
                // it's done. Never skipped.
                warn!(
                run_id,
                remaining_secs = remaining_secs(start),
                "Security issues found with little time left: the fix continues in a fresh step"
            );
                add_progress_note(
                state,
                &msg.team_id,
                run_id,
                "Security issues found with too little time left in this step: the fix continues in a fresh step on the pull request, which stays a draft until they're fixed",
            )
            .await;
                security_round = Some(security::fix_feedback(&summary));
            } else {
                info!(run_id, "Security issues found, running remediation cycle");
                check_cancelled(state, &msg.team_id, run_id).await?;
                update_pass(state, &msg.team_id, run_id, "implement").await?;
                let sec_fix_result = implement::run(
                    state,
                    msg,
                    &github,
                    &plan_result,
                    &branch_name,
                    &rules,
                    &repo_instructions,
                    Some(&security::fix_feedback(&summary)),
                    &effective_complexity,
                    &provider,
                    usage,
                    &file_cache,
                    Some(run_id),
                    // Stops at the step deadline, never relying on the
                    // invocation being cut off.
                    implement_deadline,
                    write_guard::RoundFor::SecurityFix,
                )
                .await?;
                write_conversation_log(
                    state,
                    &msg.team_id,
                    run_id,
                    "security_fix",
                    &sec_fix_result.conversation_log,
                )
                .await;

                check_cancelled(state, &msg.team_id, run_id).await?;
                update_pass(state, &msg.team_id, run_id, "security").await?;
                security_verdict = security::Verdict::of(
                    security::run(
                        state,
                        msg,
                        &github,
                        &plan_result,
                        &branch_name,
                        &repo_instructions,
                        &provider,
                        usage,
                        &file_cache,
                        Some(run_id),
                    )
                    .await,
                );
                if !security_verdict.passed() {
                    warn!(
                    run_id,
                    "Security issues remain after remediation (or the re-check didn't run): they go under Open items and the PR stays a draft"
                );
                }
                // A re-check that didn't run runs again on the PR.
                if let security::Verdict::NotChecked(why) = &security_verdict {
                    security_round = Some(security::recheck_feedback(why));
                }
            }
        }
        (security_verdict, security_round)
    };
    // What is still open goes under Open items, marked: the PR stays a draft
    // while any is listed.
    let security_items = security::open_items(&security_verdict, security_round.is_some());
    // Generated outputs their generator settled: from the generator check
    // below, or the step that ran it.
    let mut settled_generated: Vec<String> = step_state
        .carry
        .as_ref()
        .map(|c| c.generated.clone())
        .unwrap_or_default();
    let mut carry = steps::Carry {
        security: security_verdict.clone(),
        security_round: security_round.clone(),
        generated: settled_generated.clone(),
    };

    // Security issues not fixed (or a check that didn't run) are the PR's
    // Open items, marked so it stays a draft; the full audit text is not
    // copied into long-term memory.

    check_cancelled(state, &msg.team_id, run_id).await?;
    // --- Generated files: regenerated with the change, or the PR waits ---
    if steps::Gate::Generators.runs_from(resume_gate) {
        // A redelivery of this step, or the next one, resumes here.
        steps::save_gate(
            state,
            &msg.team_id,
            run_id,
            steps::Gate::Generators,
            Some(&carry),
        )
        .await;
        match generators::gate(
            &plan_coverage::Work {
                state,
                msg,
                github: &github,
                plan: &plan_result,
                branch: &branch_name,
                rules: &rules,
                repo_instructions: &repo_instructions,
                provider: &provider,
                file_cache: &file_cache,
                run_id,
                deadline: implement_deadline,
            },
            usage,
            generated_at.as_deref(),
        )
        .await
        {
            Ok(ok) => {
                for n in ok.notes {
                    add_progress_note(state, &msg.team_id, run_id, &n).await;
                }
                // A generated task the generator settled is done: the plan
                // check's record says so too.
                if !ok.settled.is_empty() {
                    settled_generated = ok.settled;
                    carry.generated = settled_generated.clone();
                    let tasks = plan_coverage::tasks_for(
                        &github,
                        &msg.repo_owner,
                        &msg.repo_name,
                        &branch_name,
                        &plan_result.tasks,
                    )
                    .await;
                    if let Some(changes) = plan_coverage::plan_changes(
                        &github,
                        &msg.repo_owner,
                        &msg.repo_name,
                        &msg.base_branch,
                        &branch_name,
                    )
                    .await
                    {
                        let cov = plan_coverage::settle_generated(
                            changes.coverage(&tasks),
                            &settled_generated,
                        );
                        save_checked_tasks(
                            state,
                            msg,
                            run_id,
                            &plan_coverage::checked_tasks_md(&plan_result.tasks, &cov),
                        )
                        .await;
                    }
                }
            }
            Err(generators::GateStop::NeedsTime) => {
                close_memory(state, agent_memory.take()).await;
                return hand_off_at(
                    state,
                    msg,
                    &github,
                    run_id,
                    &branch_name,
                    steps::Gate::Generators,
                    Some(&carry),
                    "The generator check needs a sandbox build and this step has too little time left for one",
                    usage,
false,
)
                .await;
            }
            Err(generators::GateStop::Blocked(why)) => {
                let kept =
                    keep_wip_branch(&github, &msg.repo_owner, &msg.repo_name, &branch_name).await;
                close_memory(state, agent_memory.take()).await;
                return Err(stopped_keeping(&why, &kept).into());
            }
        }
        // CI checks formatting: the changed files are formatted by its own
        // formatter before the pull request opens, never by a fix round
        // after CI is red.
        let format_work = plan_coverage::Work {
            state,
            msg,
            github: &github,
            plan: &plan_result,
            branch: &branch_name,
            rules: &rules,
            repo_instructions: &repo_instructions,
            provider: &provider,
            file_cache: &file_cache,
            run_id,
            deadline: implement_deadline,
        };
        if let Some(n) = format_fix::before_pr(&format_work).await {
            add_progress_note(state, &msg.team_id, run_id, &n).await;
        }
    }
    // What is open whatever the checks find: tasks the plan marks optional and
    // the change left out, what the ticket needs that this run didn't do (a
    // person's step, with why and how to grant it, or one handed out with no
    // reason), and security issues not fixed yet or a check that didn't run.
    let outside_open = plan_coverage::outside_findings(plan_result.fix.as_ref());
    let mut known_open: Vec<proof::Finding> = plan_optional;
    known_open.extend(outside_open.iter().cloned());
    known_open.extend(security_items);
    // The machine's own checks, when it made them (`machine_checks`): what
    // failed there, what no CI job covers, and planned files it left alone.
    let checked_there = local_run::machine_checks::load(state, &msg.team_id, run_id).await;
    if let Some(k) = &checked_there {
        known_open.extend(local_run::machine_checks::open_items(k));
        known_open.extend(
            covering::unfinished_tasks(&github, msg, &branch_name, &plan_result.tasks)
                .await
                .into_iter()
                .map(|t| proof::Finding {
                    point: "optional_task".into(),
                    detail: format!("Planned and not in the change: {t}"),
                    ..Default::default()
                }),
        );
    }

    // --- The draft pull request, as soon as the work is built ---
    // It opens before the proof check, the rules and the review: they work on
    // it, and can't hold it back. A step resuming after this never comes here.
    let opened = ledger.update(|l| l.opened.clone());
    let pr_result = if let Some(o) = opened {
        info!(
            run_id,
            pr_number = o.number,
            "The pull request is open: on to its checks"
        );
        pr::PrResult {
            pr_number: o.number,
            pr_url: o.url,
            branch: branch_name.clone(),
            draft: true,
            node_id: o.node_id,
        }
    } else {
        steps::save_gate(state, &msg.team_id, run_id, steps::Gate::Pr, Some(&carry)).await;
        if !outside_open.is_empty() {
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &plan_coverage::outside_note(plan_result.fix.as_ref()),
            )
            .await;
        }
        // --- Existing work: now that the change's own files are known, an open
        // pull request (anyone's, opened while this run worked or touching the
        // same files) that already does this ends the run as covered by it; the
        // work stays on a branch. Once a head: a step that comes back here on
        // the same code has its answer ---
        let at_head = github
            .get_ref(&msg.repo_owner, &msg.repo_name, &branch_name)
            .await
            .unwrap_or_default();
        // CoderHelm's own covering pull request the run chose to build on
        // before it started: carried there now, without asking again.
        let remembered = ledger.update(|l| l.covering.clone());
        if remembered.is_some()
            || at_head.is_empty()
            || ledger.update(|l| l.existing_work_head != at_head)
        {
            let repo_full = format!("{}/{}", msg.repo_owner, msg.repo_name);
            let found = match &remembered {
                Some(r) => Some(r.covered(&repo_full)),
                None => {
                    let (tests, specs, failure) = existing_work_inputs(test_ev.as_ref());
                    stop_gate::existing_work(
                        state,
                        &provider,
                        usage,
                        msg,
                        &github,
                        run_id,
                        &branch_name,
                        &own_pr_numbers(&history, &msg.repo_owner, &msg.repo_name),
                        &decided_prs(&history),
                        &tests,
                        &specs,
                        &impl_result.files_modified,
                        &failure,
                    )
                    .await
                }
            };
            if let Some(covered) = found {
                let unfinished =
                    covering::unfinished_tasks(&github, msg, &branch_name, &plan_result.tasks)
                        .await;
                let inputs = covering::Inputs {
                    ticket: msg.ticket_id.clone(),
                    ticket_line: covering::ticket_line(msg),
                    run_branch: Some((branch_name.clone(), msg.base_branch.clone())),
                    unfinished,
                    earlier: history
                        .own_open_pr(&repo_full)
                        .map(|p| p.number)
                        .or(claimed_pr),
                };
                match covering::run(
                    state, msg, &github, &provider, usage, run_id, start, &covered, &inputs,
                )
                .await?
                {
                    covering::Next::Ended => {
                        let kept =
                            keep_wip_branch(&github, &msg.repo_owner, &msg.repo_name, &branch_name)
                                .await;
                        add_progress_note(
                            state,
                            &msg.team_id,
                            run_id,
                            &format!("No second pull request; this run's branch `{kept}` is kept."),
                        )
                        .await;
                        close_memory(state, agent_memory.take()).await;
                        return Ok(());
                    }
                    covering::Next::Normal => {
                        ledger.update(|l| l.covering = None);
                    }
                }
            }
            ledger.update(|l| l.existing_work_head = at_head.clone());
            ledger.save(state, &msg.team_id, run_id).await;
        }

        check_cancelled(state, &msg.team_id, run_id).await?;
        read_ticket_comments(state, msg, run_id, usage).await?;
        if remaining_secs(start) < MIN_TIME_FOR_PR_SECS {
            close_memory(state, agent_memory.take()).await;
            return hand_off_at(
                state,
                msg,
                &github,
                run_id,
                &branch_name,
                steps::Gate::Pr,
                Some(&carry),
                "The work is built; opening the pull request needs more time than this step has left",
                usage,
false,
)
            .await;
        }
        update_pass(state, &msg.team_id, run_id, "pr").await?;

        // Resolve conflicts with main before PR
        match pr::resolve_conflicts(
            state,
            msg,
            &github,
            &branch_name,
            &provider,
            usage,
            overlap_of(checked_there.is_some()),
        )
        .await
        {
            Ok(true) => info!(run_id, "Resolved merge conflicts with main"),
            Ok(false) => {}
            Err(e) => warn!(run_id, error = %e, "Conflict resolution failed, proceeding"),
        }

        // How production starts the container, read from this branch, for the
        // description's start-path check.
        if let Some(ev) = log_ev.as_mut() {
            let files = log_evidence::GithubFiles {
                github: &github,
                owner: &msg.repo_owner,
                repo: &msg.repo_name,
                git_ref: &branch_name,
            };
            ev.start = Some(log_evidence::resolve_start(&files, ev).await);
            log_evidence::save(state, &msg.team_id, run_id, ev).await;
        }
        // Never another open pull request's commits under new hashes: the
        // copies are dropped and the pull request stacks on it.
        let stacked_on = stack::before_pr(
            state,
            &github,
            msg,
            &branch_name,
            stacked_on,
            &provider,
            usage,
        )
        .await?;
        if let Some(d) = &stacked_on {
            let repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
            let run = (msg.team_id.as_str(), run_id);
            local_run::theirs::builds_on(&local_run::tables(state), run, (&repo, d.number)).await?;
        }
        let pass_start = std::time::Instant::now();
        let usage_before = usage.clone();
        let opening_evidence = impl_result.evidence.clone();
        let pr_result = pr::run(
            state,
            msg,
            &github,
            &branch_name,
            &plan_result,
            &voice,
            &pr::Proof {
                evidence: &opening_evidence.for_pr(),
                gaps: &proof::gaps_section(&known_open),
                settled: "",
                unfinished: "",
                manual: "",
                ci: &opening_evidence.ci_commands,
                mirrors: &completeness::parse_mirrors(&opening_evidence.notes),
                log: log_ev.as_ref(),
                links: "",
                test_fix: None,
                feature: None,
                habits: None,
                keep_commits: stacked_on
                    .as_ref()
                    .is_some_and(|d| !d.unresolved.is_empty()),
            },
            &provider,
            usage,
            run_id,
        )
        .await?;
        write_pass_trace(
            state,
            &msg.team_id,
            run_id,
            "pr",
            pass_start,
            &usage_before,
            usage,
            None,
        )
        .await;
        info!(run_id, pr_url = %pr_result.pr_url, "Draft PR created");
        // From here a continuation resumes at the checks, on this pull request.
        ledger.update(|l| {
            l.opened = Some(run_guard::OpenedPr {
                number: pr_result.pr_number,
                url: pr_result.pr_url.clone(),
                node_id: pr_result.node_id.clone(),
            });
        });
        ledger.save(state, &msg.team_id, run_id).await;
        steps::save_gate(
            state,
            &msg.team_id,
            run_id,
            steps::Gate::Checks,
            Some(&carry),
        )
        .await;
        record_open_pr(state, msg, run_id, &branch_name, &pr_result).await;
        // The run is linked to it now: the description shows what the
        // person's machine ran on the change, before CI has an answer.
        if checked_there.is_some() {
            description::rebuild_run(
                state,
                &github,
                &msg.team_id,
                run_id,
                &msg.repo_owner,
                &msg.repo_name,
                pr_result.pr_number,
            )
            .await;
        }
        two_attempts::label_pr(state, &github, msg, run_id, pr_result.pr_number).await;
        run_guard::progress(state, &msg.team_id, run_id, run_guard::Progress::PrOpen).await;
        // The outside steps CoderHelm does itself (a deploy, the end-to-end
        // run, the confirm query) run now; the ticket and the PR report results.
        if fix_route == fix_location::Route::CodeAndOutside {
            if let Some(decision) = plan_result.fix.as_mut() {
                after_pr_outside_work(
                    state,
                    msg,
                    run_id,
                    &github,
                    decision,
                    &branch_name,
                    pr_result.pr_number,
                    outside_until(start),
                )
                .await;
            }
        }
        if let Some(d) = &stacked_on {
            stack::note_pr(
                &github,
                &msg.repo_owner,
                &msg.repo_name,
                pr_result.pr_number,
                d,
            )
            .await;
        }
        // A data migration's release steps: CoderHelm runs them from here on.
        release_run::after_pr(
            state,
            msg,
            run_id,
            &github,
            &plan_result,
            &branch_name,
            pr_result.pr_number,
        )
        .await;
        // The plan moved the change out of a repo an earlier run of this ticket
        // opened a PR in: that PR is closed with a note naming this one.
        supersede_moved_prs(
            state,
            &provider,
            &github,
            &history,
            &[format!("{}/{}", msg.repo_owner, msg.repo_name)],
            &pr_result.pr_url,
        )
        .await;
        self::webhooks::emit_pr_opened(
            state,
            msg,
            run_id,
            &format!("{}/{}", msg.repo_owner, msg.repo_name),
            &pr_result,
        )
        .await;
        add_progress_note(
            state,
            &msg.team_id,
            run_id,
            &format!("Draft PR created: #{}", pr_result.pr_number),
        )
        .await;
        pr_result
    };

    // --- The checks, on the open pull request ---
    // Each runs once on a head and keeps its result and its fix rounds in the
    // run's ledger, so a fresh step takes up what the last one didn't reach and
    // repeats nothing. What they leave goes under Open items: nothing here can
    // stop the pull request, which is already there.
    update_pass(state, &msg.team_id, run_id, PASS_CHECKS).await?;
    // The person's machine checked the change in a fresh copy, reviewed it
    // and ran its tests without it (`machine_checks`): nothing here asks a
    // model or starts a sandbox for it again. The repository's CI decides.
    let unfinished = if checked_there.is_some() {
        String::new()
    } else {
        let mut evidence = impl_result.evidence.clone();
        let work = proof::Work {
            state,
            msg,
            github: &github,
            plan: &plan_result,
            branch: &branch_name,
            rules: &rules,
            repo_instructions: &repo_instructions,
            provider: &provider,
            file_cache: &file_cache,
            run_id,
            deadline: implement_deadline,
            generated: &settled_generated,
            ledger: &ledger,
        };
        let has_time = || has_time_for_remediation(start);
        // A check not yet run on this head needs time for its fix round: without
        // it, a fresh step takes it from there.
        macro_rules! hand_off_unless_time_for {
            ($record:ident, $why:expr) => {
                let head = work.head().await;
                if !has_time() && !ledger.update(|l| l.$record.unchanged(&head)) {
                    close_memory(state, agent_memory.take()).await;
                    return hand_off_at(
                        state,
                        msg,
                        &github,
                        run_id,
                        &branch_name,
                        steps::Gate::Checks,
                        Some(&carry),
                        $why,
                        usage,
                        false,
                    )
                    .await;
                }
            };
        }
        // Sandbox runs a step owed this one run first, with its whole budget,
        // never after the other checks spent it.
        habits_check::run_owed(&work, || remaining_secs(start)).await;
        hand_off_unless_time_for!(
            proof,
            "The proof check needs more time than this step has left"
        );
        let mut gaps = proof::prove(&work, &mut evidence, usage, has_time).await;
        // A sentence the run wrote into a file that says a check passes stays
        // only on a recorded passing result.
        let unproven_claims =
            file_claims::settle(state, msg, &github, work.branch, &evidence).await;
        if !unproven_claims.is_empty() {
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &file_claims::note(&unproven_claims),
            )
            .await;
        }
        // Planned work the check found not done is never an Open item: it goes at
        // the top of the pull request, which stays a draft until it's done.
        if !proof::planned_work(&gaps).is_empty() {
            add_progress_note(
            state,
            &msg.team_id,
            run_id,
            &format!(
                "{} planned task(s) still not done after the fix rounds: they are listed at the top of the pull request, which stays a draft",
                proof::planned_work(&gaps).len()
            ),
        )
        .await;
        }
        let unfinished = proof::unfinished_section(&gaps);
        gaps.extend(known_open);
        // Every redirect and link the change adds or changes, checked live.
        hand_off_unless_time_for!(
            links,
            "The link and redirect check needs more time than this step has left"
        );
        let links = match link_checks::gate(&work, &mut evidence, usage, has_time).await {
            Ok(l) => l,
            Err(why) => {
                gaps.push(proof::check_item("The link and redirect check", &why));
                String::new()
            }
        };
        // A failing- or flaky-test fix: no waits without evidence, no helper
        // that walks every row, test packages checked where they live.
        hand_off_unless_time_for!(
            test_fix,
            "The failing-test rules need more time than this step has left"
        );
        let test_pr = match test_fix::gate(&work, &mut evidence, usage, has_time).await {
            Ok(t) => t,
            Err(why) => {
                gaps.push(proof::check_item("The failing-test rules", &why));
                None
            }
        };
        // New-feature rules: nothing carried over from an earlier attempt,
        // every registration, reuse, staging content, the verification
        // checklist and open product questions (see feature).
        hand_off_unless_time_for!(
            rules,
            "The new-feature rules need more time than this step has left"
        );
        let feature_pr = match feature::gate(
            &work,
            &mut evidence,
            usage,
            triage_result.intent,
            &history.prior,
            has_time,
        )
        .await
        {
            Ok(f) => f,
            Err(why) => {
                gaps.push(proof::check_item("The new-feature rules", &why));
                None
            }
        };
        if let Some(f) = &feature_pr {
            gaps.extend(feature::open_findings(f));
        }
        // Each new or changed test run with and without the change, and the
        // changed files held to the plan (see habits_check). Its sandbox runs
        // take a step of their own when this one is short.
        let habits_pr = match habits_check::gate(&work, &mut evidence, usage, has_time, || {
            remaining_secs(start)
        })
        .await
        {
            Ok(h) => h,
            Err(habits_check::GateStop::NeedsTime) => {
                close_memory(state, agent_memory.take()).await;
                return hand_off_at(
                    state,
                    msg,
                    &github,
                    run_id,
                    &branch_name,
                    steps::Gate::Checks,
                    Some(&carry),
                    "Running the changed tests with and without the change needs a step of its own",
                    usage,
                    true,
                )
                .await;
            }
            Err(habits_check::GateStop::Why(why)) => {
                gaps.push(proof::check_item("The tests and scope check", &why));
                None
            }
        };
        if let Some(h) = &habits_pr {
            gaps.extend(habits_check::open_findings(h, &plan_result));
        }
        // What the stop judge proceeded on: through the settle stage's person
        // gate, a note with what settled or decided it, a person's item only
        // for a listed reason (`common::person_gate`).
        gaps.extend(stop_judge::assumptions(state, &msg.team_id, run_id).await);
        // --- Settle: what CoderHelm can run itself is run, never listed ---
        // A check an item waits on, the package manager's audit after a change
        // to the dependencies, a check the coder's step had no time for: each
        // runs in the sandbox with a full window, in a fresh step when this one
        // has too little left. Only what a result didn't settle is written.
        let (gaps, settled) = match settle::run(
            &work,
            &gaps,
            triage_result.intent,
            pr_result.pr_number,
            &mut evidence,
            usage,
            has_time,
        )
        .await
        {
            settle::Ran::Settled(s, rec) => (s.open.clone(), settle::settled_section(&s, &rec)),
            settle::Ran::Again(why) => {
                match settle_in_fresh_step(state, msg, run_id, &branch_name, &carry, &why, usage)
                    .await
                {
                    Handoff::Continued => {
                        close_memory(state, agent_memory.take()).await;
                        return Ok(());
                    }
                    Handoff::Stopped(reason) => {
                        warn!(run_id, reason = %reason, "Settle: the run couldn't go on in a fresh step; what is open is written as it stands");
                        let (s, rec) =
                            settle::finish(&work, &gaps, triage_result.intent, &mut evidence).await;
                        (s.open.clone(), settle::settled_section(&s, &rec))
                    }
                }
            }
        };
        let items_head = work.head().await;
        pr::apply_checks(
            state,
            msg,
            &github,
            run_id,
            &plan_result,
            pr_result.pr_number,
            &pr::Proof {
                evidence: &evidence.for_pr(),
                gaps: &settle::stamp(&proof::gaps_section(&gaps), &items_head),
                settled: &settled,
                unfinished: &unfinished,
                manual: &proof::manual_steps(&gaps),
                ci: &evidence.ci_commands,
                mirrors: &completeness::parse_mirrors(&evidence.notes),
                log: log_ev.as_ref(),
                links: &links,
                test_fix: test_pr.as_ref(),
                feature: feature_pr.as_ref(),
                habits: habits_pr.as_ref(),
                keep_commits: false,
            },
        )
        .await;
        unfinished
    };
    // Every change the plan puts in another connected repository has its
    // pull request in this run; one that has none is said at the top and
    // keeps this one a draft (`infra_repo::check_planned_repos`).
    infra_repo::check_planned_repos(
        state,
        &github,
        msg,
        run_id,
        &plan_result,
        pr_result.pr_number,
        &[format!("{}/{}", msg.repo_owner, msg.repo_name)],
    )
    .await;
    // A round the guard refused shows up only as that round's failure.
    run_guard::check(state, &msg.team_id, run_id).await?;

    // Planned work still not done is finished by CoderHelm, in rounds of its
    // own on the pull request (`finish_planned`): the first is parked for
    // the resume that follows. A parked security round goes first; the
    // planned-work round starts after it.
    let mut planned_now = 0;
    let planned_round = if security_round.is_none() {
        // Work that needs another open change waits for it instead
        // (`change_wait::hold_at_end`).
        let (build, _) =
            change_wait::split_planned(state, msg, run_id, &finish_planned::listed(&unfinished))
                .await;
        planned_now = build.len();
        finish_planned::first_round_of(&build, chrono::Utc::now())
    } else {
        None
    };
    if let Some(round) = &planned_round {
        if round::record(state, &msg.team_id, run_id, round).await {
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &format!(
                    "{} planned task(s) are still not done: CoderHelm keeps working them on the pull request in rounds of its own",
                    planned_now
                ),
            )
            .await;
        }
    }

    // The security fix there wasn't time for: a round of its own on the PR,
    // parked for the resume that follows (a fresh invocation, its own budget).
    if let Some(feedback) = &security_round {
        let round = common::run_round::Round::start(
            common::run_round::Kind::SecurityFix,
            1,
            "",
            feedback,
            true,
            chrono::Utc::now(),
        )
        .parked(false);
        round::record(state, &msg.team_id, run_id, &round).await;
    }

    // Save checkpoint and set awaiting_ci — Lambda returns here.
    // The webhook-driven resume flow handles CI results and review.
    save_checkpoint(state, &msg.team_id, run_id, "pr", &branch_name, 0, usage).await;

    // Update run record with PR info + awaiting_ci status
    let duration = start.elapsed().as_secs();
    let now = chrono::Utc::now().to_rfc3339();
    let delta = usage.unrecorded();

    let awaiting_res = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(
            "SET #status = :s, pr_url = :pr, pr_number = :pn, branch = :b, \
             tokens_in = if_not_exists(tokens_in, :uzero) + :ti, tokens_out = if_not_exists(tokens_out, :uzero) + :to, \
             cache_read_tokens = if_not_exists(cache_read_tokens, :uzero) + :crt, cache_write_tokens = if_not_exists(cache_write_tokens, :uzero) + :cwt, \
             cost_usd = if_not_exists(cost_usd, :uzero) + :c, \
             duration_s = :d, updated_at = :t, current_pass = :cp, \
             status_run_id = :sri, \
             repo = :repo, team_repo = :tr, mcp_servers = :mcp",
        )
        .expression_attribute_names("#status", "status")
        // Never flip a run that ended meanwhile (cancelled, closed, merged)
        // back to awaiting_ci: a late check result would resume it.
        .condition_expression(common::run_status::not_ended("#status"))
        .ended_values()
        .expression_attribute_values(":s", attr_s("awaiting_ci"))
        .expression_attribute_values(":pr", attr_s(&pr_result.pr_url))
        .expression_attribute_values(":pn", attr_n(pr_result.pr_number))
        .expression_attribute_values(
            ":repo",
            attr_s(&format!("{}/{}", msg.repo_owner, msg.repo_name)),
        )
        .expression_attribute_values(
            ":tr",
            attr_s(&format!(
                "{}#{}/{}",
                msg.team_id, msg.repo_owner, msg.repo_name
            )),
        )
        .expression_attribute_values(":b", attr_s(&branch_name))
        .usage_values(&delta)
        .expression_attribute_values(":d", attr_n(duration))
        .expression_attribute_values(":t", attr_s(&now))
        .expression_attribute_values(":cp", attr_s("awaiting_ci"))
        .expression_attribute_values(":sri", common::run_ending::working(common::run_ending::Working::AwaitingCi, run_id).sri_attr())
        .expression_attribute_values(
            ":mcp",
            AttributeValue::L(
                used_mcp_ids
                    .iter()
                    .map(|id| attr_s(id))
                    .collect(),
            ),
        )
        .send()
        .await;
    if let Err(e) = awaiting_res {
        if format!("{e:?}").contains("ConditionalCheckFailed") {
            info!(
                run_id,
                "Run cancelled, closed or merged during orchestration — not setting awaiting_ci"
            );
            resume::record_usage(state, &msg.team_id, run_id, usage).await;
            return Ok(());
        }
        return Err(e.into());
    }
    usage.mark_recorded(&delta);
    run_files::record_for(state, &github, msg, run_id, &branch_name).await;

    info!(
        run_id,
        pr_number = pr_result.pr_number,
        "Run set to awaiting_ci — Lambda returning, webhook will trigger resume"
    );

    // Schedule a safety-net resume in case CI webhook is missed or repo has no CI
    if !state.config.ci_fix_queue_url.is_empty() {
        let resume_body = serde_json::json!({
            "type": "resume",
            "team_id": msg.team_id,
            "run_id": run_id,
            "installation_id": msg.installation_id,
        });
        let _ = state
            .sqs
            .send_message()
            .queue_url(&state.config.ci_fix_queue_url)
            .message_body(resume_body.to_string())
            // A parked round (a security fix, planned work) starts as soon
            // as this invocation ends.
            .delay_seconds(if security_round.is_some() || planned_round.is_some() {
                5
            } else {
                120
            })
            .send()
            .await;
    }

    // Persist agent memory (extract learnings first)
    if let Some(mut mem) = agent_memory {
        mem.extract_learnings_from_conversation(
            &impl_result.conversation_log,
            &provider,
            &crate::memory::LearningOrigin {
                run_id: run_id.to_string(),
                ticket_id: msg.ticket_id.clone(),
                title: msg.title.clone(),
            },
        )
        .await;
        if let Err(e) = mem.close_and_upload(state).await {
            warn!(run_id, error = %e, "Failed to persist agent memory");
        }
    }

    Ok(())
}

/// The pull request on the run record as soon as it exists: the run page shows
/// it while the checks run, and the run still is `running`.
async fn record_open_pr(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    branch: &str,
    pr: &pr::PrResult,
) {
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET pr_url = :pr, pr_number = :pn, branch = :b, updated_at = :t")
        .condition_expression("attribute_exists(run_id)")
        .expression_attribute_values(":pr", attr_s(&pr.pr_url))
        .expression_attribute_values(":pn", attr_n(pr.pr_number))
        .expression_attribute_values(":b", attr_s(branch))
        .expression_attribute_values(":t", attr_s(&chrono::Utc::now().to_rfc3339()))
        .send()
        .await
    {
        warn!(run_id, error = %e, "Could not record the pull request on the run");
    }
}

/// The run's error when a gate stops it (a tooling failure, a value only a
/// person can set): the gate's own reason, and where the work is kept.
fn stopped_keeping(why: &str, kept: &str) -> String {
    format!("{why} The work so far is kept on branch `{kept}`.")
}

/// A plan that is not usable (see `plan_sections::unusable`) after the
/// planner was asked for its missing files: planning starts again in a
/// fresh step, up to `steps::MAX_PLAN_RETRIES` times, from nothing but
/// the ticket. After that, or when no step can be queued, the run ends on
/// CoderHelm's own failure, saying what the plan lacked; never on an
/// instruction to a person.
async fn plan_again_or_stop(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    ps: &mut steps::PlanState,
    why: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if !ps.may_plan_again() {
        return Err(plan_failure(why, None).into());
    }
    ps.plan_retries = ps.plan_retries.saturating_add(1);
    ps.checked = false;
    ps.started_ms = 0;
    ps.reads_settled = false;
    steps::save_plan(state, &msg.team_id, run_id, ps).await;
    plan::unmark_plan_run(state, msg).await;
    // A plan a person's machine wrote is asked of that machine again.
    let again = local_run::plan_here::start_over(state, msg, run_id).await;
    match try_auto_continue(
        state,
        again.as_ref().unwrap_or(msg),
        run_id,
        &None,
        &[],
        true,
        &format!("Plan check (format): {why}; planning again"),
        run_guard::NextStep::Work,
    )
    .await
    {
        Handoff::Continued => Ok(()),
        Handoff::Stopped(reason) => Err(plan_failure(why, Some(&reason)).into()),
    }
}

/// The run's error when it has no usable plan: what the plan lacked and
/// what CoderHelm already did about it, as CoderHelm's own failure.
pub(crate) fn plan_failure(why: &str, no_step: Option<&str>) -> String {
    let no_step = no_step
        .map(|reason| format!(" It couldn't plan again ({reason})."))
        .unwrap_or_default();
    let why = why.trim().trim_end_matches('.');
    format!(
        "CoderHelm couldn't write a usable plan for this ticket: {why}.{no_step} This is \
         CoderHelm's own failure, not the ticket's."
    )
}

/// Continue the run in a fresh step at `gate`, with the branch as it is:
/// the checkpoint names the gate (and what the skipped stages carry), and a
/// new message starts the next step. Only a run that can't continue (the
/// team's usage limit, the runaway ceiling, a queue error) stops here, with
/// that reason.
#[allow(clippy::too_many_arguments)]
async fn hand_off_at(
    state: &WorkerState,
    msg: &TicketMessage,
    github: &GitHubClient,
    run_id: &str,
    branch: &str,
    gate: steps::Gate,
    carry: Option<&steps::Carry>,
    why: &str,
    usage: &TokenUsage,
    // The run asks for this step by design (the changed tests' sandbox
    // runs need a whole one): the run guard doesn't count it.
    owed: bool,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    save_checkpoint(state, &msg.team_id, run_id, "implement", branch, 0, usage).await;
    steps::save_gate(state, &msg.team_id, run_id, gate, carry).await;
    let from = Some(("implement".to_string(), branch.to_string(), 0u8));
    let step = if owed {
        run_guard::NextStep::Owed
    } else {
        run_guard::NextStep::Work
    };
    match try_auto_continue(state, msg, run_id, &from, &["implement"], false, why, step).await {
        Handoff::Continued => Ok(()),
        Handoff::Stopped(reason) => {
            let kept = keep_wip_branch(github, &msg.repo_owner, &msg.repo_name, branch).await;
            Err(format!(
                "Stopped before opening a pull request: {why}, and the run couldn't continue in a \
                 fresh step ({reason}). The work so far is kept on branch `{kept}`."
            )
            .into())
        }
    }
}

/// The settle stage goes on in a fresh step at the checks: the checkpoint
/// names the gate, and the step's mark starts over (a step that waited for
/// a sandbox window is not one that made no progress). Never an error: a
/// run that can't continue writes its open items as they stand.
async fn settle_in_fresh_step(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    branch: &str,
    carry: &steps::Carry,
    why: &str,
    usage: &TokenUsage,
) -> Handoff {
    save_checkpoint(state, &msg.team_id, run_id, "implement", branch, 0, usage).await;
    steps::save_gate(
        state,
        &msg.team_id,
        run_id,
        steps::Gate::Checks,
        Some(carry),
    )
    .await;
    steps::save_mark(state, &msg.team_id, run_id, "", 0, 0).await;
    let from = Some(("implement".to_string(), branch.to_string(), 0u8));
    // Owed: the settle stage's own steps are bounded (`settle::MAX_STEPS`)
    // and wait for a sandbox window, which is no sign of a loop.
    try_auto_continue(
        state,
        msg,
        run_id,
        &from,
        &["implement"],
        false,
        why,
        run_guard::NextStep::Owed,
    )
    .await
}

/// A finished run's checks, again, in a fresh step of the run that resumes
/// at [`steps::Gate::Checks`] on its open pull request (see `recheck`):
/// the checks run on the head and the Open items are written from what they
/// find now. `msg` is the run's last step's message. It is not a
/// continuation of work that stalled, so the step guard starts fresh and
/// the run guard doesn't count it; the team's usage limit and the runaway
/// ceiling still stop it.
pub(crate) async fn recheck_at_checks(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    branch: &str,
    carry: Option<&steps::Carry>,
    why: &str,
) -> Handoff {
    if branch.is_empty() {
        return Handoff::Stopped("the run has no branch".into());
    }
    if state.config.ticket_queue_url.is_empty() {
        return Handoff::Stopped("no queue to continue on".into());
    }
    if let Some(reason) = over_limit(state, &msg.team_id, run_id).await {
        return Handoff::Stopped(reason);
    }
    if !steps::under_ceiling(msg.continuation) {
        return Handoff::Stopped(format!(
            "the run reached the safety ceiling of {} steps",
            steps::MAX_RUN_STEPS
        ));
    }
    save_checkpoint(
        state,
        &msg.team_id,
        run_id,
        "implement",
        branch,
        0,
        &TokenUsage::default(),
    )
    .await;
    steps::save_gate(state, &msg.team_id, run_id, steps::Gate::Checks, carry).await;
    // New code checking the same head is not a step that made no progress.
    steps::save_mark(state, &msg.team_id, run_id, "", 0, 0).await;
    let now_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;
    let next = steps::next_message(msg, run_id, now_ms);
    let step = steps::step_number(next.continuation);
    if !send_ticket_after(state, &next, steps::STEP_DELAY_SECS as u64).await {
        return Handoff::Stopped("the step couldn't be queued".into());
    }
    info!(
        run_id,
        step, "Checking the pull request again in a fresh step"
    );
    add_progress_note(
        state,
        &msg.team_id,
        run_id,
        &format!("{why}: checking it again in step {step}"),
    )
    .await;
    steps::mark_queued(state, &msg.team_id, run_id, step).await;
    Handoff::Continued
}

/// For a step resuming at a gate: the optional tasks the plan check left
/// out, read again from the branch (they go in the PR's Open items).
async fn resumed_optional(
    github: &GitHubClient,
    msg: &TicketMessage,
    plan: &plan::PlanResult,
    branch: &str,
) -> Vec<proof::Finding> {
    let tasks =
        plan_coverage::tasks_for(github, &msg.repo_owner, &msg.repo_name, branch, &plan.tasks)
            .await;
    let Some(changes) = plan_coverage::plan_changes(
        github,
        &msg.repo_owner,
        &msg.repo_name,
        &msg.base_branch,
        branch,
    )
    .await
    else {
        return Vec::new();
    };
    plan_coverage::optional_findings(&changes.coverage(&tasks))
}

/// What a plan without a `fix_location` decision is recorded as. A plan
/// the rules wrote (a dependency fix run: no planner ran) is no planner
/// failure; any other plan without one is, and says so.
pub(crate) fn no_decision_reason(planned_by_rules: bool) -> &'static str {
    if planned_by_rules {
        ""
    } else {
        "the plan carried no fix_location decision; decided from its tasks"
    }
}

/// Whether a re-run that finds its open pull request red rebuilds the
/// change from its plan instead of patching the pull request with a model:
/// a dependency fix run does (its bumps and lockfiles are written by code
/// and verified in the sandbox), unless a person's review comments wait on
/// the pull request, which get their fix round first.
pub(crate) fn rebuilds_by_plan(dep_run: bool, has_review_feedback: bool) -> bool {
    dep_run && !has_review_feedback
}

/// Keeps a branch's commits on `coderhelm-wip/<branch>` when a run stops before its
/// pull request: a later run of the ticket resets the run branch to its
/// base, and the work must survive that. Returns the branch the work is on
/// (the run branch itself when the copy can't be made).
///
/// `coderhelm-wip/<branch>` is also where a fix round on that branch's pull
/// request keeps its checkpoints. A WIP branch holding commits the run
/// branch doesn't have (a round's, or an earlier stop's) is never moved:
/// the work is kept on a branch of its own instead.
async fn keep_wip_branch(github: &GitHubClient, owner: &str, repo: &str, branch: &str) -> String {
    let mut wip = common::run_round::wip_branch(branch);
    if github.get_ref(owner, repo, &wip).await.is_ok() {
        let holds_other_work = match github.get_diff(owner, repo, branch, &wip).await {
            Ok(compare) => wip_holds_other_work(&compare),
            // Can't tell: never move it.
            Err(_) => true,
        };
        if holds_other_work {
            wip = format!("{wip}-kept-{}", chrono::Utc::now().format("%Y%m%d%H%M%S"));
        }
    }
    match github.create_branch(owner, repo, &wip, branch).await {
        Ok(_) => wip,
        Err(e) => {
            warn!(branch, error = %e, "Could not keep the work on a WIP branch");
            branch.to_string()
        }
    }
}

/// Whether a repository's coder is skipped in this step: only when an
/// earlier step built the work (`implemented_before`), this step kept that
/// branch as it was (`kept_own`), and the plan check finds no task left
/// on it (`tasks_left` false). A branch that is gone and started again
/// holds none of the work whatever its checkpoint says, so its coder runs
/// with every task.
pub(crate) fn skips_coder(implemented_before: bool, kept_own: bool, tasks_left: bool) -> bool {
    implemented_before && kept_own && !tasks_left
}

/// Whether a multi-repository run's step keeps a repository's branch as it
/// is: a later step of the same run (`same_run`) whose own checkpoint for
/// that repository names the branch (`own_pass`: any pass, from the first
/// start on), while the branch is still there. Such a branch holds this
/// run's commits; only a first start resets a leftover branch.
pub(crate) fn keeps_repo_branch(
    same_run: bool,
    own_pass: Option<&str>,
    branch_there: bool,
) -> bool {
    same_run && own_pass.is_some_and(|p| !p.is_empty()) && branch_there
}

/// Whether an error one repository's work met stops the run in all of them:
/// GitHub, CoderHelm's servers or the model not answering, the team's token
/// limit, or a stop. A repository's own verdict (its tasks aren't done, its
/// step's turns are used) never does, whatever words its tasks carry. Such
/// errors were once kept as a repository's failure and counted as steps
/// without progress, until the run guard ended the run.
pub(crate) fn stops_every_repository(
    e: &(dyn std::error::Error + Send + Sync + 'static),
    installation_id: u64,
) -> bool {
    use common::run_recovery::Kind;
    let err: &(dyn std::error::Error + 'static) = e;
    if e.downcast_ref::<common::agent_policy::AgentStopped>()
        .is_some()
        || e.downcast_ref::<run_guard::LoopStopped>().is_some()
        || e.to_string().contains("cancelled by user")
        || common::local_runs::move_run::is_moved(&e.to_string())
        || common::model_retry::is_transient_model_error(err)
        || recover::unreachable(err, installation_id, chrono::Utc::now().timestamp()).is_some()
        || github_pause_of(e, installation_id).is_some()
    {
        return true;
    }
    let text = common::run_fail::error_text(err);
    if is_budget_exhausted(&text)
        || text.contains("Stopped before opening a pull request")
        || text.contains("Stopped without a pull request")
        || text.contains("No files modified in")
    {
        return false;
    }
    matches!(
        common::run_recovery::classify(&text).kind,
        Kind::Transient | Kind::TokenLimit
    )
}

/// Why no repository of the plan has its pull request: the token limit that
/// kept the next step back, else the first repository's own error, else why
/// no step could follow. Never a line that hides the cause: the recovery
/// path reads it.
pub(crate) fn no_pull_request_error(
    first: Option<Box<dyn std::error::Error + Send + Sync>>,
    no_step: &str,
    plan: &common::plan_repos::PlanRepos,
) -> Box<dyn std::error::Error + Send + Sync> {
    use common::run_recovery::{classify, Kind};
    if !no_step.is_empty() && classify(no_step).kind == Kind::TokenLimit {
        return no_step.into();
    }
    if let Some(e) = first {
        return e;
    }
    if !no_step.is_empty() {
        return no_step.into();
    }
    match plan.next() {
        common::plan_repos::Next::Person(p) => p.line().into(),
        _ => "No repository of the plan has a pull request".into(),
    }
}

/// A repository a multi-repository plan names with no file to change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DroppedRepo {
    /// `owner/name`.
    pub repo: String,
    /// Its task lines as the plan wrote them.
    pub tasks: Vec<String>,
}

impl DroppedRepo {
    /// The run page's line: why the repository is left out, and what its
    /// part of the plan said.
    pub fn note(&self) -> String {
        let said = if self.tasks.is_empty() {
            "it had no tasks".to_string()
        } else {
            format!(
                "its tasks were: {}",
                common::truncate_str(&self.tasks.join("; "), 600)
            )
        };
        format!(
            "Left {} out of this run: its part of the plan names no file to change, so its coder \
             would have nothing to build ({said}).",
            self.repo
        )
    }
}

/// Splits a multi-repository plan into the repositories whose part names
/// at least one file to change (the plan check's own measure,
/// `plan_coverage::plan_tasks`) and the ones whose part names none. A run
/// once spent a step's coder on a repository with no planned file, which
/// ended "No files modified, and its plan names no file to change", and the
/// plan kept owing it.
///
/// A repository the planner said needs no change (`repo_part::reason`) is
/// always left out. When no other repository names a file, those stay: the
/// plan goes on as a whole, as before, and a plan with no file task is judged once
/// there (`run_end`), never by dropping every part.
pub(crate) fn repos_with_planned_files(
    repo_tasks: Vec<plan::RepoTasks>,
) -> (Vec<plan::RepoTasks>, Vec<DroppedRepo>) {
    let open = |rt: &plan::RepoTasks| repo_part::reason(&rt.tasks).is_none();
    let none_named = repo_tasks
        .iter()
        .filter(|rt| open(rt))
        .all(|rt| plan_coverage::plan_tasks(&rt.tasks).is_empty());
    let mut kept = Vec::new();
    let mut dropped = Vec::new();
    for rt in repo_tasks {
        if !open(&rt) || (!none_named && plan_coverage::plan_tasks(&rt.tasks).is_empty()) {
            dropped.push(DroppedRepo {
                repo: format!("{}/{}", rt.owner, rt.name),
                tasks: rt
                    .tasks
                    .lines()
                    .map(str::trim)
                    .filter(|l| l.starts_with("- ") || l.starts_with("* ["))
                    .map(str::to_string)
                    .collect(),
            });
        } else {
            kept.push(rt);
        }
    }
    (kept, dropped)
}

/// Which of a repository's planned tasks its branch does, by the plan
/// check's measure. `None` when the plan has no file tasks or GitHub
/// couldn't show the branch.
async fn repo_tasks_done(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    base: &str,
    branch: &str,
    tasks_md: &str,
) -> Option<plan_coverage::Coverage> {
    let tasks = plan_coverage::tasks_for(github, owner, repo, branch, tasks_md).await;
    if tasks.is_empty() {
        return None;
    }
    let changes = plan_coverage::plan_changes(github, owner, repo, base, branch).await?;
    Some(changes.coverage(&tasks))
}

/// What `branch` does of a repository's tasks when this run starts on it:
/// nothing on a branch that starts over, and what its commits show on one
/// kept for its open pull request. `None` for a branch the run works on
/// already, whose ticks are its own, or when GitHub couldn't say or shows
/// nothing done on a kept one.
pub(crate) async fn first_start_does(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    github: &GitHubClient,
    rt: &plan::RepoTasks,
    branch: &str,
) -> Option<plan_coverage::Coverage> {
    let (owner, repo) = (rt.owner.as_str(), rt.name.as_str());
    let own = load_repo_checkpoint(state, team_id, run_id, owner, repo).await;
    if own.is_some_and(|(_, b, _)| b == branch)
        && !recover::branch_missing(github, owner, repo, branch).await
    {
        return None;
    }
    match github.find_open_pr_for_branch(owner, repo, branch).await {
        Ok(None) => Some(Default::default()),
        Ok(Some(_)) => {
            let base = github.get_default_branch(owner, repo).await.ok()?;
            // A branch that shows nothing done may not be shown yet: it
            // unticks nothing.
            repo_tasks_done(github, owner, repo, &base, branch, &rt.tasks)
                .await
                .filter(|c| !c.done.is_empty())
        }
        Err(e) => {
            warn!(run_id, owner, repo, branch, error = %e, "Couldn't tell whether the branch starts over");
            None
        }
    }
}

/// A compare of `<run branch>...<WIP branch>` says the WIP branch has
/// commits the run branch doesn't: moving it would lose them.
fn wip_holds_other_work(compare: &serde_json::Value) -> bool {
    compare["ahead_by"].as_u64().unwrap_or(1) > 0
}

/// The plan's checklist with only the done tasks checked, written where the
/// run page and a later attempt read it.
pub(crate) async fn save_checked_tasks(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    md: &str,
) {
    let tasks_key = format!(
        "{}/tasks.md",
        openspec_prefix(
            &msg.team_id,
            &msg.ticket_id,
            &msg.repo_owner,
            &msg.repo_name
        )
    );
    if let Err(e) = state
        .s3
        .put_object()
        .bucket(&state.config.bucket_name)
        .key(&tasks_key)
        .body(md.as_bytes().to_vec().into())
        .content_type("text/markdown")
        .send()
        .await
    {
        warn!(run_id, error = %e, "Failed to update tasks.md with checked items");
    }
}

/// The supervisor's answer to a step that changed nothing on `branch`.
struct StallAnswer {
    rung: supervisor::Rung,
    /// The tasks deferred now: each path with its reason.
    defer: Vec<(String, String)>,
    /// With those deferred nothing is left to build, and the branch does
    /// none of the plan's tasks.
    nothing_left: bool,
}

/// The rung for the stuck task (core or not, with the run's spend), and for
/// [`supervisor::Rung::Defer`] and [`supervisor::Rung::Ship`] the task (or
/// every task left) to defer with its reason. `ship_now` takes the last
/// rung at once.
#[allow(clippy::too_many_arguments)]
async fn stall_answer(
    state: &WorkerState,
    run_id: &str,
    github: &GitHubClient,
    msg: &TicketMessage,
    tasks_md: &str,
    branch: &str,
    stalled: u32,
    ship_now: bool,
) -> StallAnswer {
    let only = |rung| StallAnswer {
        rung,
        defer: Vec::new(),
        nothing_left: false,
    };
    let tasks =
        plan_coverage::tasks_for(github, &msg.repo_owner, &msg.repo_name, branch, tasks_md).await;
    let Some(changes) = plan_coverage::plan_changes(
        github,
        &msg.repo_owner,
        &msg.repo_name,
        &msg.base_branch,
        branch,
    )
    .await
    else {
        return only(supervisor::next_rung(stalled, true));
    };
    let cov = changes.coverage(&tasks);
    let missing = cov.required_missing();
    let Some(first) = missing.first() else {
        return only(supervisor::Rung::Continue);
    };
    let core = supervisor::is_core(&first.path, &first.task, first.optional);
    let spent = run_ceiling::load(state, &msg.team_id, run_id)
        .await
        .map(|t| t.spend_usd)
        .unwrap_or(0.0);
    let rung = if ship_now {
        supervisor::Rung::Ship
    } else {
        supervisor::rung_for(stalled, core, spent, run_ceiling::MAX_RUN_SPEND_USD)
    };
    let defer: Vec<(String, String)> = match rung {
        supervisor::Rung::Defer => vec![(
            first.path.clone(),
            supervisor::defer_reason(stalled, first.task.trim(), core),
        )],
        supervisor::Rung::Ship => missing
            .iter()
            .map(|t| {
                (
                    t.path.clone(),
                    supervisor::defer_reason(
                        stalled,
                        t.task.trim(),
                        supervisor::is_core(&t.path, &t.task, t.optional),
                    ),
                )
            })
            .collect(),
        _ => return only(rung),
    };
    StallAnswer {
        rung,
        nothing_left: cov.done.is_empty()
            && missing
                .iter()
                .all(|t| defer.iter().any(|(p, _)| *p == t.path)),
        defer,
    }
}

/// [`stall_answer`] carried out for a run with one repository: the deferred
/// tasks go on the run's checklist with their reason, so the plan check and
/// the pull request read them as settled. Returns the rung and whether a
/// task was settled.
#[allow(clippy::too_many_arguments)]
async fn supervise_stall(
    state: &WorkerState,
    run_id: &str,
    github: &GitHubClient,
    msg: &TicketMessage,
    plan: &mut plan::PlanResult,
    branch: &str,
    stalled: u32,
    ship_now: bool,
) -> (supervisor::Rung, bool) {
    let a = stall_answer(
        state,
        run_id,
        github,
        msg,
        &plan.tasks,
        branch,
        stalled,
        ship_now,
    )
    .await;
    if a.defer.is_empty() {
        return (a.rung, false);
    }
    plan.tasks = plan_coverage::with_deferred(&plan.tasks, &a.defer);
    save_checked_tasks(state, msg, run_id, &plan.tasks).await;
    for (path, why) in &a.defer {
        add_progress_note(state, &msg.team_id, run_id, &format!("`{path}` {why}")).await;
    }
    (a.rung, true)
}

/// Where one repository of a run stands at the start of a step.
struct RepoStall {
    rung: supervisor::Rung,
    nothing_left: bool,
    /// Its checkpoint's key and what it held before this step, to put back
    /// when an outage cuts the step short.
    before: Option<(String, steps::StepState)>,
}

impl RepoStall {
    async fn take_back(&self, state: &WorkerState, team_id: &str) {
        if let Some((sk, was)) = &self.before {
            steps::save_mark_at(
                state,
                team_id,
                attr_s(sk),
                was.mark.as_deref().unwrap_or(""),
                was.stalled,
                was.mark_step,
            )
            .await;
        }
    }
}

/// The ladder for one repository of a plan across several: its branch as
/// the last try left it against the one before. A try that changed nothing
/// changes the approach ([`supervisor::next_rung`]), and the task that
/// resists them all is deferred on the plan (`plan_tasks`, and `repo_tasks`,
/// this repository's part) with its reason. The first try is measured from
/// the base.
#[allow(clippy::too_many_arguments)]
async fn repo_stall(
    state: &WorkerState,
    msg: &TicketMessage,
    repo_msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    plan_tasks: &mut String,
    repo_tasks: &mut String,
    branch: &str,
) -> RepoStall {
    let mut out = RepoStall {
        rung: supervisor::Rung::Continue,
        nothing_left: false,
        before: None,
    };
    let (owner, repo) = (&repo_msg.repo_owner, &repo_msg.repo_name);
    let own = load_repo_checkpoint(state, &msg.team_id, run_id, owner, repo)
        .await
        .filter(|(_, b, _)| b == branch);
    // Its pull request is open: there is nothing left to try.
    if own.as_ref().is_some_and(|(pass, _, _)| pass == "pr") {
        return out;
    }
    let started = msg.same_run() && own.is_some();
    let at = if started {
        branch
    } else {
        &repo_msg.base_branch
    };
    let Some(head) = github
        .get_ref(owner, repo, at)
        .await
        .ok()
        .filter(|h| !h.is_empty())
    else {
        return out;
    };
    let sk = repo_checkpoint_key(run_id, owner, repo);
    let was = steps::load_at(state, &msg.team_id, attr_s(&sk)).await;
    let step = steps::step_number(msg.continuation);
    // The same step delivered again tried nothing new.
    if was.mark_step == step {
        return out;
    }
    let mark = steps::progress_mark(&head, "repository");
    let stalled = if started {
        steps::stalled_after(was.mark.as_deref(), &mark, was.stalled)
    } else {
        0
    };
    steps::save_mark_at(state, &msg.team_id, attr_s(&sk), &mark, stalled, step).await;
    out.before = Some((sk.clone(), was));
    if stalled == 0 {
        return out;
    }
    let a = stall_answer(
        state, run_id, github, repo_msg, repo_tasks, branch, stalled, false,
    )
    .await;
    info!(run_id, repo = %format!("{owner}/{repo}"), stalled, rung = a.rung.as_str(), "A try in this repository changed nothing: the approach changes");
    out.rung = a.rung;
    out.nothing_left = a.nothing_left;
    if !a.defer.is_empty() {
        // The list as saved now: this step's coders ticked it since.
        let key = openspec_prefix(
            &msg.team_id,
            &msg.ticket_id,
            &msg.repo_owner,
            &msg.repo_name,
        );
        let now = read_s3_text(state, &format!("{key}/tasks.md")).await;
        if let Some(now) = now.filter(|t| !t.trim().is_empty()) {
            *plan_tasks = now;
        }
        *plan_tasks =
            plan_coverage::with_deferred_in(plan_tasks, &format!("{owner}/{repo}"), &a.defer);
        *repo_tasks = plan_coverage::with_deferred(repo_tasks, &a.defer);
        // The plan is kept under the repository it was made in.
        save_checked_tasks(state, msg, run_id, plan_tasks).await;
        for (path, why) in &a.defer {
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &format!("`{path}` in {owner}/{repo} {why}"),
            )
            .await;
        }
        steps::save_mark_at(state, &msg.team_id, attr_s(&sk), &mark, 0, step).await;
        // Outage or not, what was deferred stays deferred.
        out.before = None;
    }
    out
}

/// For a continuation: the planned tasks its branch doesn't do yet, as the
/// implement pass's instructions. `None` when all are done or it can't tell.
/// After a step that changed nothing (`stalled` > 0) the approach changes:
/// one task, the branch's files so far, and the two ways to finish it
/// (`plan_coverage::narrowed_feedback`), never the same ask again.
/// `guard`: report the count to the run guard (a single-repository run; a
/// multi-repository run reports the whole plan's count itself).
#[allow(clippy::too_many_arguments)]
async fn continuation_feedback(
    state: &WorkerState,
    run_id: &str,
    github: &GitHubClient,
    msg: &TicketMessage,
    plan: &plan::PlanResult,
    branch: &str,
    rung: supervisor::Rung,
    guard: bool,
) -> Option<String> {
    let tasks =
        plan_coverage::tasks_for(github, &msg.repo_owner, &msg.repo_name, branch, &plan.tasks)
            .await;
    if tasks.is_empty() {
        return None;
    }
    // The same measure as every other plan check (`close_gaps`): a branch
    // stacked on another pull request's branch has the files that branch
    // changes done there. Measured on the branch's own diff alone, a stacked
    // run read 23 of 38 tasks at the start of every step and 37 of 38 after
    // it, and told its coder 14 tasks were missing that weren't.
    let changes = plan_coverage::plan_changes(
        github,
        &msg.repo_owner,
        &msg.repo_name,
        &msg.base_branch,
        branch,
    )
    .await?;
    let cov = changes.coverage(&tasks);
    if guard {
        run_guard::progress(
            state,
            &msg.team_id,
            run_id,
            run_guard::Progress::TasksDone(cov.done.len()),
        )
        .await;
    }
    if cov.required_missing().is_empty() {
        return None;
    }
    if rung != supervisor::Rung::Continue {
        let files = plan_coverage::changed_files(
            github,
            &msg.repo_owner,
            &msg.repo_name,
            &msg.base_branch,
            branch,
        )
        .await
        .unwrap_or_default();
        info!(
            run_id,
            rung = rung.as_str(),
            "The last step changed nothing: this one takes one task, a different approach"
        );
        let narrowed = plan_coverage::narrowed_feedback(&cov, &files)?;
        let first = cov.required_missing().into_iter().next()?;
        let extra = supervisor::rung_instruction(rung, first.task.trim(), &first.path);
        return Some(if extra.is_empty() || rung == supervisor::Rung::Narrow {
            narrowed
        } else {
            format!("{narrowed}\n\n{extra}")
        });
    }
    Some(plan_coverage::round_feedback(&cov))
}

/// Run implement → security → PR for a single repo.
/// Returns a RepoPrResult with the created PR info.
#[allow(clippy::too_many_arguments)]
async fn run_repo_pipeline(
    state: &WorkerState,
    msg: &TicketMessage,
    github: &GitHubClient,
    plan_result: &plan::PlanResult,
    repo_tasks: &str,
    branch_name: &str,
    base_branch: &str,
    rules: &[String],
    repo_instructions: &str,
    complexity: &str,
    voice: &str,
    provider: &crate::agent::provider::ModelProvider,
    usage: &mut TokenUsage,
    file_cache: &FileCache,
    start: &Instant,
    run_id: &str,
    _agent_memory: &mut Option<AgentMemory>,
    implement_deadline: Option<std::time::Instant>,
    log_ev: Option<&log_evidence::LogEvidence>,
    rung: supervisor::Rung,
) -> Result<RepoPrResult, Box<dyn std::error::Error + Send + Sync>> {
    let repo_owner = &msg.repo_owner;
    let repo_name = &msg.repo_name;
    let mut repo_tasks = repo_tasks.to_string();

    // This repository's own checkpoint (never the run's: that one is the
    // run repository's). A repository whose pull request is open already is
    // done; one whose work is on its branch goes on from it.
    let own = load_repo_checkpoint(state, &msg.team_id, run_id, repo_owner, repo_name)
        .await
        .filter(|(_, b, _)| b == branch_name);
    if let Some((pass, _, _)) = &own {
        if pass == "pr" {
            if let Ok(Some(pr)) = github
                .find_open_pr_for_branch(repo_owner, repo_name, branch_name)
                .await
            {
                let number = pr["number"].as_u64().unwrap_or(0);
                if number > 0 {
                    add_progress_note(
                        state,
                        &msg.team_id,
                        run_id,
                        &format!("{repo_owner}/{repo_name}: pull request #{number} is open already; nothing to redo"),
                    )
                    .await;
                    return Ok(RepoPrResult {
                        repo: (repo_owner.to_string(), repo_name.to_string()),
                        branch: branch_name.to_string(),
                        base: base_branch.to_string(),
                        pr_number: number,
                        pr_url: pr["html_url"].as_str().unwrap_or("").to_string(),
                    });
                }
            }
        }
    }
    let implemented_before = own
        .as_ref()
        .is_some_and(|(pass, _, _)| matches!(pass.as_str(), "implement" | "security" | "pr"))
        // Its stuck tasks were just deferred: what is on the branch ships.
        || matches!(rung, supervisor::Rung::Defer | supervisor::Rung::Ship);

    // A later step of this run keeps the branch this run already started
    // here (its own checkpoint names it): the branch holds this run's
    // commits. Starting it again reset it to its base whenever it had no
    // pull request yet, and a run once lost 15 built files that way and then
    // stopped "the coder made no write". Only a first start (or a branch
    // that is gone) goes through `start_branch`, which resets a leftover of
    // an earlier run.
    // Only GitHub saying the branch isn't there counts as gone: a lookup
    // that fails for a while never resets the branch it protects.
    // In the run's first step only `kept_work` has saved one: somebody's
    // commits this run goes on from.
    let later = msg.same_run() || own.is_some();
    let branch_there =
        own.is_some() && !recover::branch_missing(github, repo_owner, repo_name, branch_name).await;
    let kept_own = keeps_repo_branch(
        later,
        own.as_ref().map(|(p, _, _)| p.as_str()),
        branch_there,
    );
    if kept_own {
        info!(run_id, repo = %format!("{repo_owner}/{repo_name}"), branch = %branch_name, "Continuation: keeping this repository's branch and its commits");
        add_progress_note(
            state,
            &msg.team_id,
            run_id,
            &format!(
                "Continuing on {branch_name} in {repo_owner}/{repo_name} from this run's earlier steps; nothing reset"
            ),
        )
        .await;
    } else {
        // Create working branch (a branch with an open pull request keeps
        // its head; the note says which). It is made before anything
        // compares it.
        let (_, started) = github
            .start_branch(repo_owner, repo_name, branch_name, base_branch)
            .await?;
        info!(run_id, repo = %format!("{repo_owner}/{repo_name}"), branch = %branch_name, ?started, "Working branch ready");
        add_progress_note(
            state,
            &msg.team_id,
            run_id,
            &format!(
                "{} in {repo_owner}/{repo_name}",
                started.note(branch_name, base_branch)
            ),
        )
        .await;
        // Nothing of an earlier attempt is on it: its ticks go, or the
        // coder would skip those tasks.
        if started != crate::clients::github::BranchStart::KeptOpenPr {
            repo_tasks = plan_whole::unticked(&repo_tasks);
            plan_whole::rewrite_part(state, msg, run_id, plan_whole::unticked).await;
        }
        // From here the branch is this run's: a step that runs out of time
        // while building keeps it (see above), never resets it.
        save_repo_checkpoint(
            state,
            &msg.team_id,
            run_id,
            repo_owner,
            repo_name,
            "implement_started",
            branch_name,
            usage,
        )
        .await;
    }

    // The person's machine built this repository's part, checked it in a
    // fresh copy and reviewed it (`machine_checks`): nothing below asks a
    // model or starts a sandbox for it again.
    let checked_there = local_run::machine_checks::load_in(
        state,
        &msg.team_id,
        run_id,
        &format!("{repo_owner}/{repo_name}"),
    )
    .await
    .filter(|_| kept_own && implemented_before);

    // Build a per-repo plan with overridden tasks
    let mut repo_plan = plan::PlanResult {
        proposal: plan_result.proposal.clone(),
        design: plan_result.design.clone(),
        tasks: repo_tasks,
        spec: plan_result.spec.clone(),
        repo_tasks: vec![],
        fix: plan_result.fix.clone(),
    };

    // --- Implement ---
    check_cancelled(state, &msg.team_id, run_id).await?;
    update_pass(state, &msg.team_id, run_id, "implement").await?;

    let pass_start = std::time::Instant::now();
    let usage_before = usage.clone();
    // A kept branch is measured against the plan first: the coder of this
    // step is told exactly the tasks the branch doesn't do yet, and gets a
    // full step for them. The checkpoint alone ("implemented") is never
    // taken as the work being done: a run once skipped its coder on that
    // word over a branch that held none of the work.
    let resume_feedback = if kept_own && checked_there.is_none() {
        continuation_feedback(
            state,
            run_id,
            github,
            msg,
            &repo_plan,
            branch_name,
            rung,
            false,
        )
        .await
    } else {
        None
    };
    let impl_result = if skips_coder(implemented_before, kept_own, resume_feedback.is_some()) {
        // Its work is on its branch from an earlier step: what the branch
        // holds is the work (a compare of a branch not pushed yet is no
        // diff, never an error).
        let diff = github
            .get_diff(repo_owner, repo_name, base_branch, branch_name)
            .await?;
        let files_modified: Vec<String> = diff["files"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|f| f["filename"].as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default();
        let ci_commands = checks::detect_ci(github, repo_owner, repo_name, base_branch).await;
        implement::ImplementResult {
            files_modified,
            timed_out: false,
            ended_by_itself: true,
            conversation_log: vec![],
            writes: Default::default(),
            outside_plan: Vec::new(),
            refused: Vec::new(),
            guarded: Vec::new(),
            owed: Vec::new(),
            description_rebuild: false,
            evidence: proof::RunEvidence {
                ci_gates: checks::kinds_from(&ci_commands),
                ci_commands,
                ..Default::default()
            },
        }
    } else {
        let work = implement::run(
            state,
            msg,
            github,
            &repo_plan,
            branch_name,
            rules,
            repo_instructions,
            resume_feedback.as_deref(),
            complexity,
            provider,
            usage,
            file_cache,
            Some(run_id),
            implement_deadline,
            write_guard::RoundFor::PlanTasks,
        )
        .await?;
        let full = format!("{repo_owner}/{repo_name}");
        words::had_in(state, &msg.team_id, run_id, &full).await;
        work
    };
    write_pass_trace(
        state,
        &msg.team_id,
        run_id,
        "implement",
        pass_start,
        &usage_before,
        usage,
        None,
    )
    .await;
    write_conversation_log(
        state,
        &msg.team_id,
        run_id,
        &format!("implement_{repo_owner}_{repo_name}"),
        &impl_result.conversation_log,
    )
    .await;

    info!(
        run_id,
        repo = %format!("{repo_owner}/{repo_name}"),
        files = impl_result.files_modified.len(),
        "Implement complete"
    );
    add_progress_note(
        state,
        &msg.team_id,
        run_id,
        &format!(
            "Implemented {} file(s) in {}/{}",
            impl_result.files_modified.len(),
            repo_owner,
            repo_name
        ),
    )
    .await;

    // --- Plan check: this repository's tasks are done before its PR ---
    let mut impl_result = impl_result;
    // A pass that wrote nothing is judged on the branch's whole work (an
    // open pull request it continues may already hold it), never on the
    // pass alone; with none, the reason names the planned tasks.
    if impl_result.files_modified.is_empty() {
        let work =
            plan_coverage::changed_files(github, repo_owner, repo_name, base_branch, branch_name)
                .await
                .map(|c| run_end::work_files(&c, &msg.ticket_id));
        let tasks =
            plan_coverage::tasks_for(github, repo_owner, repo_name, branch_name, &repo_plan.tasks)
                .await;
        let outside = github.outside().map(|p| (p.cause, p.until));
        match run_end::judge(
            work.as_deref(),
            &tasks,
            &[],
            false,
            &impl_result.writes,
            outside,
        ) {
            run_end::Empty::Carry(files) => impl_result.files_modified = files,
            run_end::Empty::Unbuilt(reason) | run_end::Empty::Rejected(reason) => {
                return Err(format!("{repo_owner}/{repo_name}: {reason}").into())
            }
            run_end::Empty::Wait(cause, until) => {
                return Err(Box::new(crate::clients::github::GitHubPaused {
                    cause,
                    until,
                }))
            }
            _ => {
                return Err(format!(
                    "No files modified in {repo_owner}/{repo_name}, and its plan names no file to change."
                )
                .into())
            }
        }
    }
    // Only work that is on the branch is a checkpoint, and only this
    // repository's: a coder that wrote nothing leaves none, so the next
    // step builds it again instead of resuming from an empty branch.
    save_repo_checkpoint(
        state,
        &msg.team_id,
        run_id,
        repo_owner,
        repo_name,
        "implement",
        branch_name,
        usage,
    )
    .await;
    let mut plan_optional: Vec<proof::Finding> = Vec::new();
    if let Some(k) = &checked_there {
        plan_optional.extend(local_run::machine_checks::open_items(k));
        plan_optional.extend(
            covering::unfinished_tasks(github, msg, branch_name, &repo_plan.tasks)
                .await
                .into_iter()
                .map(|t| proof::Finding {
                    point: "optional_task".into(),
                    detail: format!("Planned and not in the change: {t}"),
                    ..Default::default()
                }),
        );
    } else if let Some(cov) = plan_coverage::close_gaps(
        &plan_coverage::Work {
            state,
            msg,
            github,
            plan: &repo_plan,
            branch: branch_name,
            rules,
            repo_instructions,
            provider,
            file_cache,
            run_id,
            deadline: implement_deadline,
        },
        &mut impl_result.evidence,
        usage,
        || has_time_for_remediation(start),
    )
    .await
    {
        add_progress_note(
            state,
            &msg.team_id,
            run_id,
            &plan_coverage::progress_note(&cov),
        )
        .await;
        match plan_coverage::next(&cov, plan_coverage::MAX_ROUNDS, false) {
            plan_coverage::Next::Complete => {}
            plan_coverage::Next::OpenWithOptional => {
                plan_optional = plan_coverage::optional_findings(&cov);
            }
            plan_coverage::Next::Round | plan_coverage::Next::Unfinished => {
                let kept = keep_wip_branch(github, repo_owner, repo_name, branch_name).await;
                return Err(plan_coverage::stop_reason(&cov, &kept).into());
            }
        }
    }

    // --- Adversarial Test (catches bugs before security/PR) ---
    check_cancelled(state, &msg.team_id, run_id).await?;
    if checked_there.is_none() && has_time_for_remediation(start) {
        update_pass(state, &msg.team_id, run_id, "test").await?;
        let pass_start = std::time::Instant::now();
        let usage_before = usage.clone();
        let test_issues = adversarial_test(
            state,
            msg,
            github,
            &repo_plan,
            branch_name,
            provider,
            usage,
            file_cache,
            &impl_result.files_modified,
            run_id,
        )
        .await;
        write_pass_trace(
            state,
            &msg.team_id,
            run_id,
            "test",
            pass_start,
            &usage_before,
            usage,
            None,
        )
        .await;

        if !test_issues.is_empty() {
            warn!(run_id, "Adversarial test found issues — running auto-fix");
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                "Test found issues — auto-fixing",
            )
            .await;

            let fix_plan = plan::PlanResult {
                proposal: String::new(),
                tasks: String::new(),
                spec: String::new(),
                design: String::new(),
                repo_tasks: vec![],
                fix: None,
            };
            let fix_cache = FileCache::default();
            // Same rules/conventions as the original implement (see the
            // single-repo auto-fix above).
            if let Err(e) = implement::run(
                state,
                msg,
                github,
                &fix_plan,
                branch_name,
                rules,
                repo_instructions,
                Some(&test_issues),
                "simple",
                provider,
                usage,
                &fix_cache,
                Some(run_id),
                None,
                write_guard::RoundFor::TestFix,
            )
            .await
            {
                warn!(run_id, error = %e, "Test auto-fix failed, proceeding anyway");
            }
        }
    }

    // --- Security Audit ---
    check_cancelled(state, &msg.team_id, run_id).await?;
    update_pass(state, &msg.team_id, run_id, "security").await?;
    let pass_start = std::time::Instant::now();
    let usage_before = usage.clone();
    let reviewed_there = checked_there.as_ref().filter(|k| k.recheck.reviewed);
    let mut security_verdict = if reviewed_there.is_some() {
        security::Verdict::Passed
    } else {
        security::Verdict::of(
            security::run(
                state,
                msg,
                github,
                &repo_plan,
                branch_name,
                repo_instructions,
                provider,
                usage,
                file_cache,
                Some(run_id),
            )
            .await,
        )
    };
    if let security::Verdict::NotChecked(e) = &security_verdict {
        warn!(run_id, error = %e, "Security pass errored: the PR opens as a draft with it under Open items");
    }
    write_pass_trace(
        state,
        &msg.team_id,
        run_id,
        "security",
        pass_start,
        &usage_before,
        usage,
        None,
    )
    .await;
    save_repo_checkpoint(
        state,
        &msg.team_id,
        run_id,
        repo_owner,
        repo_name,
        "security",
        branch_name,
        usage,
    )
    .await;

    info!(run_id, repo = %format!("{repo_owner}/{repo_name}"), passed = security_verdict.passed(), "Security audit complete");
    add_progress_note(
        state,
        &msg.team_id,
        run_id,
        match &security_verdict {
            security::Verdict::Passed if reviewed_there.is_some() => {
                "Reviewed on the person's machine, for security too"
            }
            security::Verdict::Passed => "Security audit passed",
            security::Verdict::Findings(_) => "Security issues found, fixing",
            security::Verdict::NotChecked(_) => {
                "The security check couldn't run; the pull request stays a draft with that under Open items"
            }
        },
    )
    .await;

    // Security remediation. A multi-repo run's pull requests have no fix
    // rounds of their own, so findings there wasn't time to fix stay under
    // the PR's Open items and hold it a draft.
    if let security::Verdict::Findings(summary) = security_verdict.clone() {
        if has_time_for_remediation(start) {
            info!(run_id, "Running security remediation");
            check_cancelled(state, &msg.team_id, run_id).await?;
            let sec_fix = implement::run(
                state,
                msg,
                github,
                &repo_plan,
                branch_name,
                rules,
                repo_instructions,
                Some(&security::fix_feedback(&summary)),
                complexity,
                provider,
                usage,
                file_cache,
                Some(run_id),
                None,
                write_guard::RoundFor::SecurityFix,
            )
            .await?;
            write_conversation_log(
                state,
                &msg.team_id,
                run_id,
                &format!("security_fix_{}", branch_name),
                &sec_fix.conversation_log,
            )
            .await;
            check_cancelled(state, &msg.team_id, run_id).await?;
            security_verdict = security::Verdict::of(
                security::run(
                    state,
                    msg,
                    github,
                    &repo_plan,
                    branch_name,
                    repo_instructions,
                    provider,
                    usage,
                    file_cache,
                    Some(run_id),
                )
                .await,
            );
        } else {
            warn!(run_id, "No time for security remediation: the findings go under Open items and the PR stays a draft");
        }
    }
    let security_items = security::open_items(&security_verdict, false);

    // Security issues not fixed (or a check that didn't run) are the PR's
    // Open items, marked so it stays a draft; the full audit text is not
    // copied into long-term memory.

    // --- Proof check ---
    check_cancelled(state, &msg.team_id, run_id).await?;
    // Generated files: regenerated with the change, or this repo's PR waits.
    let settled_generated = match generators::gate(
        &plan_coverage::Work {
            state,
            msg,
            github,
            plan: &repo_plan,
            branch: branch_name,
            rules,
            repo_instructions,
            provider,
            file_cache,
            run_id,
            deadline: implement_deadline,
        },
        usage,
        None,
    )
    .await
    {
        Ok(ok) => {
            for n in ok.notes {
                add_progress_note(state, &msg.team_id, run_id, &n).await;
            }
            ok.settled
        }
        Err(generators::GateStop::Blocked(why)) => {
            let kept = keep_wip_branch(github, repo_owner, repo_name, branch_name).await;
            return Err(stopped_keeping(&why, &kept).into());
        }
        Err(generators::GateStop::NeedsTime) => {
            // A multi-repo run has no fresh steps yet: say exactly that.
            let kept = keep_wip_branch(github, repo_owner, repo_name, branch_name).await;
            return Err(format!(
                "Stopped before opening a pull request in {repo_owner}/{repo_name}: its generator \
                 needs a sandbox build and this step has too little time left, and a run across \
                 several repositories can't continue in a fresh step yet. The work so far is kept \
                 on branch `{kept}`."
            )
            .into());
        }
    };
    // Formatting, by the formatter CI checks with (see the path above).
    let format_work = plan_coverage::Work {
        state,
        msg,
        github,
        plan: &repo_plan,
        branch: branch_name,
        rules,
        repo_instructions,
        provider,
        file_cache,
        run_id,
        deadline: implement_deadline,
    };
    if let Some(n) = format_fix::before_pr(&format_work).await {
        add_progress_note(state, &msg.team_id, run_id, &n).await;
    }
    // What is open whatever the checks find. What the ticket needs outside the
    // code is counted once: in the pull request of the repository its steps act
    // on (the same plan check the single-repository path makes).
    let mut known_open: Vec<proof::Finding> = plan_optional;
    let owns_outside = outside_owner(plan_result, repo_owner, repo_name);
    if owns_outside {
        let outside_open = plan_coverage::outside_findings(plan_result.fix.as_ref());
        if !outside_open.is_empty() {
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &plan_coverage::outside_note(plan_result.fix.as_ref()),
            )
            .await;
        }
        known_open.extend(outside_open);
    }
    known_open.extend(security_items);
    let ledger = run_guard::LedgerCell::load(
        state,
        &msg.team_id,
        run_id,
        &format!("{repo_owner}/{repo_name}"),
    )
    .await;
    ledger.update(|l| l.on_step_start());
    // Results another version of the checks wrote run again on this head.
    if ledger.update(|l| l.for_checks_version(proof::checks_version())) {
        info!(
            run_id,
            "The checks' code changed since their last results: they run again"
        );
    }
    let already_open = ledger.update(|l| l.opened.clone());

    // --- The draft pull request, before the checks (see the single-repository
    // path) ---
    check_cancelled(state, &msg.team_id, run_id).await?;
    if already_open.is_none() {
        update_pass(state, &msg.team_id, run_id, "pr").await?;
    }

    match pr::resolve_conflicts(
        state,
        msg,
        github,
        branch_name,
        provider,
        usage,
        overlap_of(checked_there.is_some()),
    )
    .await
    {
        Ok(true) => info!(run_id, "Resolved merge conflicts"),
        Ok(false) => {}
        Err(e) => warn!(run_id, error = %e, "Conflict resolution failed, proceeding"),
    }

    let pass_start = std::time::Instant::now();
    let usage_before = usage.clone();
    // How production starts the container, read from this repository's
    // branch, for the description's start-path check.
    let repo_ev = match log_ev {
        Some(ev) => {
            let mut ev = ev.clone();
            let files = log_evidence::GithubFiles {
                github,
                owner: repo_owner,
                repo: repo_name,
                git_ref: branch_name,
            };
            ev.start = Some(log_evidence::resolve_start(&files, &ev).await);
            Some(ev)
        }
        None => None,
    };
    let pr_result = if let Some(o) = already_open {
        pr::PrResult {
            pr_number: o.number,
            pr_url: o.url,
            branch: branch_name.to_string(),
            draft: true,
            node_id: o.node_id,
        }
    } else {
        let opening_evidence = impl_result.evidence.clone();
        let pr_result = pr::run(
            state,
            msg,
            github,
            branch_name,
            &repo_plan,
            voice,
            &pr::Proof {
                evidence: &opening_evidence.for_pr(),
                gaps: &proof::gaps_section(&known_open),
                settled: "",
                unfinished: "",
                manual: "",
                ci: &opening_evidence.ci_commands,
                mirrors: &completeness::parse_mirrors(&opening_evidence.notes),
                log: repo_ev.as_ref(),
                links: "",
                test_fix: None,
                // Multi-repo runs: the new-feature rules check single-repo runs.
                feature: None,
                habits: None,
                keep_commits: false,
            },
            provider,
            usage,
            run_id,
        )
        .await?;
        write_pass_trace(
            state,
            &msg.team_id,
            run_id,
            "pr",
            pass_start,
            &usage_before,
            usage,
            None,
        )
        .await;
        info!(run_id, repo = %format!("{repo_owner}/{repo_name}"), pr_url = %pr_result.pr_url, "Draft PR created");
        ledger.update(|l| {
            l.opened = Some(run_guard::OpenedPr {
                number: pr_result.pr_number,
                url: pr_result.pr_url.clone(),
                node_id: pr_result.node_id.clone(),
            });
        });
        ledger.save(state, &msg.team_id, run_id).await;
        run_guard::progress(state, &msg.team_id, run_id, run_guard::Progress::PrOpen).await;
        self::webhooks::emit_pr_opened(
            state,
            msg,
            run_id,
            &format!("{repo_owner}/{repo_name}"),
            &pr_result,
        )
        .await;
        add_progress_note(
            state,
            &msg.team_id,
            run_id,
            &format!(
                "Draft PR #{} created for {}/{}",
                pr_result.pr_number, repo_owner, repo_name
            ),
        )
        .await;
        pr_result
    };

    if checked_there.is_none() {
        // --- The checks, on the open pull request. What they leave goes under
        // Open items: nothing here can stop it ---
        update_pass(state, &msg.team_id, run_id, PASS_CHECKS).await?;
        let mut evidence = impl_result.evidence.clone();
        let work = proof::Work {
            state,
            msg,
            github,
            plan: &repo_plan,
            branch: branch_name,
            rules,
            repo_instructions,
            provider,
            file_cache,
            run_id,
            deadline: implement_deadline,
            generated: &settled_generated,
            ledger: &ledger,
        };
        let mut gaps = proof::prove(&work, &mut evidence, usage, || {
            has_time_for_remediation(start)
        })
        .await;
        let unproven_claims = file_claims::settle(state, msg, github, work.branch, &evidence).await;
        if !unproven_claims.is_empty() {
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &file_claims::note(&unproven_claims),
            )
            .await;
        }
        // Planned work still not done after the fix rounds: this repository's
        // pull request stays a draft with it listed at the top.
        let unfinished = proof::unfinished_section(&gaps);
        gaps.extend(known_open);
        let links = match link_checks::gate(&work, &mut evidence, usage, || {
            has_time_for_remediation(start)
        })
        .await
        {
            Ok(l) => l,
            Err(why) => {
                gaps.push(proof::check_item("The link and redirect check", &why));
                String::new()
            }
        };
        // A failing- or flaky-test fix: no waits without evidence, no helper
        // that walks every row, test packages checked where they live.
        let test_pr = match test_fix::gate(&work, &mut evidence, usage, || {
            has_time_for_remediation(start)
        })
        .await
        {
            Ok(t) => t,
            Err(why) => {
                gaps.push(proof::check_item("The failing-test rules", &why));
                None
            }
        };
        // This path has no step of its own to give: with too little time the
        // tests are recorded as not run, with why.
        ledger.update(|l| l.no_proof_step = true);
        let habits_pr = match habits_check::gate(
            &work,
            &mut evidence,
            usage,
            || has_time_for_remediation(start),
            || remaining_secs(start),
        )
        .await
        {
            Ok(h) => h,
            Err(habits_check::GateStop::NeedsTime) => None,
            Err(habits_check::GateStop::Why(why)) => {
                gaps.push(proof::check_item("The tests and scope check", &why));
                None
            }
        };
        if let Some(h) = &habits_pr {
            gaps.extend(habits_check::open_findings(h, &repo_plan));
        }
        gaps.extend(stop_judge::assumptions(state, &msg.team_id, run_id).await);
        // Settle, as the single-repository path does. A run across repositories
        // has no step that resumes one repository at its checks, so what needs
        // a fresh step is written as it stands.
        let triage_intent = repo_plan.fix.as_ref().map(|d| d.intent).unwrap_or_default();
        let (s, rec) = match settle::run(
            &work,
            &gaps,
            triage_intent,
            pr_result.pr_number,
            &mut evidence,
            usage,
            || has_time_for_remediation(start),
        )
        .await
        {
            settle::Ran::Settled(s, rec) => (*s, rec),
            settle::Ran::Again(_) => {
                let (s, rec) = settle::finish(&work, &gaps, triage_intent, &mut evidence).await;
                (*s, rec)
            }
        };
        let (mut gaps, settled) = (s.open.clone(), settle::settled_section(&s, &rec));
        // Nothing looks at this repository's change again, so its pull
        // request says that it wasn't judged, beside a list it kept too.
        if ledger.update(|l| l.proof_unjudged) {
            gaps.push(proof::not_judged());
        }
        let items_head = work.head().await;
        pr::apply_checks(
            state,
            msg,
            github,
            run_id,
            &repo_plan,
            pr_result.pr_number,
            &pr::Proof {
                evidence: &evidence.for_pr(),
                gaps: &settle::stamp(&proof::gaps_section(&gaps), &items_head),
                settled: &settled,
                unfinished: &unfinished,
                manual: &proof::manual_steps(&gaps),
                ci: &evidence.ci_commands,
                mirrors: &completeness::parse_mirrors(&evidence.notes),
                log: repo_ev.as_ref(),
                links: &links,
                test_fix: test_pr.as_ref(),
                feature: None,
                habits: habits_pr.as_ref(),
                keep_commits: false,
            },
        )
        .await;
    }
    // The outside steps CoderHelm does itself, on this repository's pull
    // request, as the single-repository path does them.
    if owns_outside
        && repo_plan
            .fix
            .as_ref()
            .is_some_and(|d| d.effective_location() == fix_location::FixLocation::Both)
    {
        if let Some(decision) = repo_plan.fix.as_mut() {
            after_pr_outside_work(
                state,
                msg,
                run_id,
                github,
                decision,
                branch_name,
                pr_result.pr_number,
                outside_until(start),
            )
            .await;
        }
    }

    // This repository is done: a later step finds its pull request open
    // and redoes nothing.
    save_repo_checkpoint(
        state,
        &msg.team_id,
        run_id,
        repo_owner,
        repo_name,
        "pr",
        branch_name,
        usage,
    )
    .await;
    Ok(RepoPrResult {
        repo: (repo_owner.to_string(), repo_name.to_string()),
        branch: branch_name.to_string(),
        base: base_branch.to_string(),
        pr_number: pr_result.pr_number,
        pr_url: pr_result.pr_url,
    })
}

/// Who settles a conflict with the base as the pull request opens: for a
/// machine's work nobody yet. It opens as it is, and its conflict round
/// goes to the machine (`resume::run_conflict_round`).
fn overlap_of<'a>(on_a_machine: bool) -> pr::Overlap<'a> {
    if on_a_machine {
        pr::Overlap::Leave
    } else {
        pr::Overlap::Model
    }
}

/// Flip a continuation's existing run back to "running" — but ONLY if it still
/// exists and is NOT cancelled. Returns false (→ abort the continuation)
/// otherwise. This is the guard that stops auto-continuation from ever
/// resurrecting a run the user cancelled.
async fn resume_run_to_running(state: &WorkerState, team_id: &str, run_id: &str) -> bool {
    let now = chrono::Utc::now().to_rfc3339();
    state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET #s = :r, status_run_id = :sri, updated_at = :t REMOVE github_wait")
        // Nor a run the guard stopped: a step already queued doesn't undo it.
        .condition_expression(format!(
            "attribute_exists(run_id) AND attribute_not_exists(guard_open) AND {} AND {}",
            common::run_status::not_ended("#s"),
            common::local_runs::store::NOT_TAKEN
        ))
        .expression_attribute_values(":taken", attr_s(common::local_runs::store::TAKEN))
        .expression_attribute_names("#s", "status")
        .expression_attribute_values(":r", attr_s("running"))
        .expression_attribute_values(
            ":sri",
            common::run_ending::working(common::run_ending::Working::Running, run_id).sri_attr(),
        )
        .expression_attribute_values(":t", attr_s(&now))
        .ended_values()
        .send()
        .await
        .is_ok()
}

/// The reason a run that panicked gives.
fn panic_reason(p: &(dyn std::any::Any + Send)) -> String {
    let what = p
        .downcast_ref::<&str>()
        .map(|s| s.to_string())
        .or_else(|| p.downcast_ref::<String>().cloned())
        .unwrap_or_default();
    if what.trim().is_empty() {
        "CoderHelm stopped on an internal error.".to_string()
    } else {
        format!("CoderHelm stopped on an internal error: {}", what.trim())
    }
}

/// How much of the ticket a new run record carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RecordDetail {
    /// Written only while there is no record, or the one its start left is
    /// still queued: never over a run that was cancelled or went on.
    Full,
    /// No ticket body or images: written when the full record was refused,
    /// so a run that can't start still has a record that says why. Never
    /// over a record that is there: that one has the ticket's text.
    Minimal,
}

/// Whether a run's record wasn't written because one it may not replace is
/// there ([`RecordDetail`]).
fn record_is_there(e: &(dyn std::error::Error + Send + Sync + 'static)) -> bool {
    use aws_sdk_dynamodb::{error::SdkError, operation::put_item::PutItemError};
    e.downcast_ref::<SdkError<PutItemError>>()
        .is_some_and(common::run_fail::is_condition_failed)
}

/// The run's status as it stands now; `""` when it has no record.
async fn status_of(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
) -> Result<String, String> {
    let read = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("#s")
        .expression_attribute_names("#s", "status")
        .consistent_read(true)
        .send()
        .await
        .map_err(|e| common::run_fail::error_text(&e))?;
    let status = read
        .item
        .and_then(|i| i.get("status")?.as_s().ok().cloned());
    Ok(status.unwrap_or_default())
}

/// A run that ended or went on (`status`) while a message to start it
/// waited: nothing is written on it. An ended one's ticket is free again.
async fn left_as_it_is(state: &WorkerState, msg: &TicketMessage, run_id: &str, status: &str) {
    info!(
        run_id,
        status, "Not started: its run was ended or went on meanwhile"
    );
    use common::run_status::{ended_by_person, FAILED, OVER};
    if ended_by_person(status) || status == FAILED || OVER.contains(&status) {
        release_ticket_lock(state, &msg.team_id, &msg.ticket_id).await;
    }
}

/// The reason a run that could not start gives, in plain words, with the
/// cause underneath (the SDK's own text is only "service error").
fn start_failure_reason(cause: &str) -> String {
    let cause = cause.trim();
    if cause.is_empty() {
        "CoderHelm could not start this run: saving the run failed.".to_string()
    } else {
        format!("CoderHelm could not start this run: saving the run failed ({cause}).")
    }
}

async fn run_record_exists(state: &WorkerState, team_id: &str, run_id: &str) -> bool {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("run_id")
        .consistent_read(true)
        .send()
        .await
        .map(|o| o.item().is_some())
        .unwrap_or(false)
}

async fn create_run_record(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    detail: RecordDetail,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let full = detail == RecordDetail::Full;
    let now = chrono::Utc::now().to_rfc3339();
    let repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
    let mut put = state
        .dynamo
        .put_item()
        .table_name(&state.config.runs_table_name)
        .item("team_id", attr_s(&msg.team_id))
        .item("run_id", attr_s(run_id))
        .item("status", attr_s("running"))
        // Composite SK for status-index GSI: "running#<run_id>" for efficient status queries
        .item(
            "status_run_id",
            common::run_ending::working(common::run_ending::Working::Running, run_id).sri_attr(),
        )
        // Composite key for repo-index GSI
        .item("team_repo", attr_s(&format!("{}#{}", msg.team_id, repo)))
        .item("ticket_source", attr_s(msg.source.as_str()))
        .item("ticket_id", attr_s(&msg.ticket_id))
        // Who asked for the work, for per-person analytics.
        .item("sender", attr_s(&msg.sender))
        .item("title", attr_s(&msg.title))
        .item("repo", attr_s(&repo))
        .item("installation_id", attr_n(msg.installation_id))
        .item("issue_number", attr_n(msg.issue_number))
        .item("base_branch", attr_s(&msg.base_branch))
        // Store the body where nothing else keeps it, so a retry can re-use
        // it (GitHub re-fetches from the API)
        .item(
            "ticket_body",
            attr_s(if full && msg.source.keeps_body() {
                &msg.body
            } else {
                ""
            }),
        )
        .item(
            "image_attachments",
            AttributeValue::S(if full {
                serde_json::to_string(&msg.image_attachments).unwrap_or_default()
            } else {
                "[]".to_string()
            }),
        )
        .item("tokens_in", attr_n(0))
        .item("tokens_out", attr_n(0))
        .item("cost_usd", attr_n(0))
        // Content hash of title+body+images: the gateway's webhook gate
        // compares against this to skip re-triggers where nothing changed.
        .item(
            "context_hash",
            attr_s(&plan::compute_ticket_context_hash(msg)),
        )
        .item("created_at", attr_s(&now))
        .item("updated_at", attr_s(&now));
    put = match detail {
        // Or this very write, sent twice because its answer was lost.
        RecordDetail::Full => put
            .condition_expression(
                "attribute_not_exists(run_id) OR #s = :queued OR (#s = :running AND created_at = :now)",
            )
            .expression_attribute_names("#s", "status")
            .expression_attribute_values(":queued", attr_s(common::run_status::QUEUED))
            .expression_attribute_values(":running", attr_s(common::run_status::RUNNING))
            .expression_attribute_values(":now", attr_s(&now)),
        RecordDetail::Minimal => put.condition_expression("attribute_not_exists(run_id)"),
    };
    for (k, v) in common::start_work::run_fields(msg) {
        put = put.item(k, attr_s(&v));
    }
    // One of two attempts at the ticket: the link, the half of the budget
    // and the branch the run works on are its own.
    if let Some(link) = &msg.attempt {
        for (k, v) in link.run_fields() {
            put = put.item(k, v);
        }
    }
    // The same person, however each source names them (see common::requester).
    if let Some(r) = &msg.requester {
        put = put.item("requester_key", attr_s(&r.key));
        if !r.name.is_empty() {
            put = put.item("requester_name", attr_s(&r.name));
        }
        if !r.email.is_empty() {
            put = put.item("requester_email", attr_s(&r.email));
        }
    }
    // A ticket a plan's task opened: the run says which plan (see
    // plan_execute::link_ticket_to_plan, which also covers a run that
    // starts before the link is written).
    let plan_ticket = match msg.source {
        TicketSource::Github if msg.issue_number > 0 => Some(plan_execute::PlanTicket::Github {
            repo: &repo,
            issue_number: msg.issue_number,
        }),
        TicketSource::Jira if !msg.ticket_id.is_empty() => {
            Some(plan_execute::PlanTicket::Jira(&msg.ticket_id))
        }
        TicketSource::Alert if common::voyage_run::is_voyage_run(msg) => {
            Some(plan_execute::PlanTicket::Helm(&msg.ticket_id))
        }
        _ => None,
    };
    if let Some(v) = msg.voyage_item.as_deref().filter(|v| !v.is_empty()) {
        put = put.item(common::voyage_run::FIELD_VOYAGE_ITEM, attr_s(v));
    }
    // Who the ticket is assigned to and the give's one-off route, as the
    // run started: the run page says where its coding step will go (and
    // why) while it plans, from the same inputs the hand-off reads.
    put = put.item(
        "route_assignee",
        attr_s(msg.assignee_id.as_deref().unwrap_or("")),
    );
    if let Some(a) = msg.assignee_account.as_deref().filter(|a| !a.is_empty()) {
        put = put.item("route_assignee_account", attr_s(a));
    }
    if let Some(r) = msg.route_override.as_deref().filter(|r| !r.is_empty()) {
        put = put.item("route_override", attr_s(r));
    }
    if let Some(l) = msg.assignee_link.as_deref().filter(|l| !l.is_empty()) {
        put = put.item(common::local_runs::route::FIELD_ASSIGNEE_LINK, attr_s(l));
    }
    if let Some(r) = msg.route_from {
        put = put.item(
            common::local_runs::assignee::FIELD_ROUTE_FROM,
            attr_s(r.as_str()),
        );
    }
    if let Some(ticket) = plan_ticket {
        if let Some((plan_id, title, by, task_id)) =
            plan_execute::plan_of_ticket(state, &msg.team_id, &ticket).await
        {
            put = put.item("plan_id", attr_s(&plan_id));
            if !task_id.is_empty() {
                put = put.item("plan_task_id", attr_s(&task_id));
            }
            if !title.is_empty() {
                put = put.item("plan_title", attr_s(&title));
            }
            if !by.is_empty() {
                put = put.item("plan_by", attr_s(&by));
            }
        }
    }
    put.send().await?;
    self::webhooks::emit_run(state, &msg.team_id, run_id, "running").await;

    // Count the run on the team's month and all-time items, once per run id
    // (a redelivered message writes the record again but is not a new run).
    // Best effort: a counter must never stop a run whose record is written.
    let counts = common::team_counts::DynamoCounts {
        dynamo: state.dynamo.clone(),
        table: state.config.analytics_table_name.clone(),
    };
    if let Err(e) =
        common::team_counts::count_run_started(&counts, &msg.team_id, run_id, &now).await
    {
        warn!(run_id, error = %e, "Could not count the run");
    }

    Ok(())
}

pub(crate) async fn update_pass(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    pass: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // The agent log files this pass's model calls under its name.
    crate::agent::run_log::set_pass(run_id, pass);
    let now = chrono::Utc::now().to_rfc3339();
    let entry = aws_sdk_dynamodb::types::AttributeValue::M(std::collections::HashMap::from([
        ("pass".to_string(), attr_s(pass)),
        ("started_at".to_string(), attr_s(&now)),
    ]));
    // Bounded: a run of many steps never grows its record past DynamoDB's
    // item limit (see run_lists).
    run_lists::append(
        &run_lists::Target {
            dynamo: &state.dynamo,
            table: &state.config.runs_table_name,
            team_id,
            run_id,
            archive: None,
        },
        "pass_history",
        entry,
        &now,
        run_lists::MAX_PASSES,
        run_lists::KEEP_PASSES,
        Some(("current_pass = :p", ":p", attr_s(pass))),
    )
    .await?;
    chat_turn::on_run(state, team_id, run_id).await;
    // Going on with the pass a wait for GitHub interrupted is not a new pass
    // (the wait is GitHub's, not the run's): only the guard's stop holds.
    if run_guard::take_reentry(run_id, pass) {
        return run_guard::check(state, team_id, run_id).await;
    }
    // Every pass goes through here, so a pass added later is counted too.
    run_guard::on_pass(state, team_id, run_id).await
}

/// Why CoderHelm stopped trying to get CI green and left the PR to a person.
/// Stored as `ci_end`; the analytics page groups the runs that ended red by it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GaveUp {
    /// The run's fix attempts were used up.
    Budget,
    /// The same failure came back after a fix.
    Stalled,
    /// A fix attempt found nothing to change.
    NoChange,
    /// Fixes stopped changing the code.
    NoProgress,
    /// A fix was made and the push gate held it: its own checks fail.
    Held,
    /// The fix attempt itself errored.
    FixError,
    /// Every failing check fails on the base branch too.
    RedOnBase,
    /// Every failing end-to-end test fails for a reason outside the change
    /// and is fixed in a separate pull request.
    UnrelatedTest,
    /// A failing test waits on the change's own content step that
    /// CoderHelm can't run (`common::content_gap`): listed before merge.
    AwaitsContent,
    /// The red check waits on a change outside the repository
    /// (`common::red_reach`): named before merge.
    NeedsOutside,
    /// The red check needs a GitHub permission the app lacks
    /// (`common::red_reach`): named once before merge.
    NeedsPermission,
}

impl GaveUp {
    /// Every way the CI fix loop ends: each is in `common::endings`.
    #[cfg(test)]
    pub(crate) const ALL: [GaveUp; 11] = [
        GaveUp::Budget,
        GaveUp::Stalled,
        GaveUp::NoChange,
        GaveUp::NoProgress,
        GaveUp::Held,
        GaveUp::FixError,
        GaveUp::RedOnBase,
        GaveUp::UnrelatedTest,
        GaveUp::AwaitsContent,
        GaveUp::NeedsOutside,
        GaveUp::NeedsPermission,
    ];

    /// The ending as CoderHelm's own problem, typed: its fix count, a dead
    /// end (the same failure, fixes that change nothing) or its own fault.
    /// `None` for an ending a reason outside CoderHelm owns (the base, an
    /// unrelated test, content, a change outside the repository, a
    /// permission): those are typed where they are read.
    pub(crate) fn own_problem(self, text: &str) -> Option<common::person_only::OwnProblem> {
        use common::person_only::{OwnProblem, OwnSubject};
        let subject = match self {
            GaveUp::Budget => OwnSubject::Budget,
            GaveUp::Stalled | GaveUp::NoChange | GaveUp::NoProgress | GaveUp::Held => {
                OwnSubject::Unnamed
            }
            GaveUp::FixError => OwnSubject::Tooling,
            GaveUp::RedOnBase
            | GaveUp::UnrelatedTest
            | GaveUp::AwaitsContent
            | GaveUp::NeedsOutside
            | GaveUp::NeedsPermission => return None,
        };
        Some(OwnProblem {
            subject,
            text: format!("CI fix loop ended ({}): {text}", self.as_str()),
        })
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            GaveUp::Budget => "budget",
            GaveUp::Stalled => "stalled",
            GaveUp::NoChange => "no_change",
            GaveUp::NoProgress => "no_progress",
            GaveUp::Held => "fix_held",
            GaveUp::FixError => "fix_error",
            GaveUp::RedOnBase => "red_on_base",
            GaveUp::UnrelatedTest => "unrelated_test",
            GaveUp::AwaitsContent => common::content_gap::CI_END,
            GaveUp::NeedsOutside => common::red_reach::CI_END_OUTSIDE,
            GaveUp::NeedsPermission => common::red_reach::CI_END_PERMISSION,
        }
    }
}

/// A CI result worth counting on the run record, for analytics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CiOutcome {
    /// CI was red and CoderHelm started a fix cycle.
    FixAttempt,
    /// A fix cycle changed code and pushed it. Also keeps when, so a week's
    /// fixes can be counted whenever the run started.
    FixCommitted,
    /// CI came back green.
    Passed,
    /// CI came back green after a re-run of the failed jobs on a head that
    /// had failed: the failure was flaky.
    PassedAfterRerun,
    /// The failed jobs of this head were re-run once instead of spending a
    /// fix attempt on them.
    Rerun(String),
    /// These failing checks also fail on the base branch.
    RedOnBase(Vec<String>),
    /// CoderHelm could not get CI green and left the PR to a person; the
    /// first hand-off's time is kept, and the latest reason.
    HandedOff(GaveUp),
}

impl CiOutcome {
    fn update_expression(&self) -> &'static str {
        match self {
            CiOutcome::FixAttempt => "ADD ci_fix_attempts :one SET ci_last = :failed",
            CiOutcome::FixCommitted => {
                "ADD ci_fix_commits :one SET ci_fixes_at = list_append(if_not_exists(ci_fixes_at, :empty), :at)"
            }
            CiOutcome::Passed => "SET ci_last = :passed",
            CiOutcome::PassedAfterRerun => "SET ci_last = :passed, ci_flaky = :yes",
            CiOutcome::Rerun(_) => {
                "ADD ci_reruns :one SET ci_rerun_heads = list_append(if_not_exists(ci_rerun_heads, :empty), :head)"
            }
            CiOutcome::RedOnBase(_) => "SET ci_red_on_base = :names, ci_last = :failed",
            CiOutcome::HandedOff(_) => {
                "SET handed_off_at = if_not_exists(handed_off_at, :now), ci_end = :why"
            }
        }
    }
}

/// Counts a CI result on the run record. Never fails the run: analytics are
/// best effort.
pub(crate) async fn record_ci_outcome(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    outcome: CiOutcome,
) {
    if matches!(outcome, CiOutcome::Passed | CiOutcome::PassedAfterRerun) {
        run_guard::progress(state, team_id, run_id, run_guard::Progress::CiGreen).await;
    }
    let mut req = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(outcome.update_expression());
    req = match outcome {
        CiOutcome::FixAttempt => req
            .expression_attribute_values(":one", attr_n(1))
            .expression_attribute_values(":failed", attr_s("failed")),
        CiOutcome::PassedAfterRerun => req
            .expression_attribute_values(":passed", attr_s("passed"))
            .expression_attribute_values(":yes", AttributeValue::Bool(true)),
        CiOutcome::Rerun(head) => req
            .expression_attribute_values(":one", attr_n(1))
            .expression_attribute_values(":head", AttributeValue::L(vec![attr_s(&head)]))
            .expression_attribute_values(":empty", AttributeValue::L(vec![])),
        CiOutcome::RedOnBase(names) => req
            .expression_attribute_values(
                ":names",
                AttributeValue::L(names.iter().map(|n| attr_s(n)).collect()),
            )
            .expression_attribute_values(":failed", attr_s("failed")),
        CiOutcome::FixCommitted => {
            let now = chrono::Utc::now().to_rfc3339();
            req.expression_attribute_values(":one", attr_n(1))
                .expression_attribute_values(
                    ":at",
                    aws_sdk_dynamodb::types::AttributeValue::L(vec![attr_s(&now)]),
                )
                .expression_attribute_values(
                    ":empty",
                    aws_sdk_dynamodb::types::AttributeValue::L(vec![]),
                )
        }
        CiOutcome::Passed => req.expression_attribute_values(":passed", attr_s("passed")),
        CiOutcome::HandedOff(why) => req
            .expression_attribute_values(":now", attr_s(&chrono::Utc::now().to_rfc3339()))
            .expression_attribute_values(":why", attr_s(why.as_str())),
    };
    if let Err(e) = req.send().await {
        warn!(run_id, error = %e, "Failed to record CI outcome (non-fatal)");
    }
}

/// How [`finish_without_code`] ended the run.
#[derive(Debug, Clone, PartialEq, Eq)]
enum NoCodeEnd {
    /// Reported and recorded: `needs_outside_change`, `needs_input` or
    /// `awaiting_setup`.
    Ended,
    /// Nothing was left for a person and nothing to wait for: a report
    /// would have said "Needed from you: Nothing" under a status that says
    /// a person must act. The plan is CoderHelm's to make again, for this
    /// reason.
    PlanAgain(String),
    /// Nothing was left for a person because the plan's deliverable is its
    /// findings (`followups::delivers_findings`): nothing was posted yet,
    /// and the run ends delivered (`followups::finish_delivered`), never
    /// planning again.
    Delivered,
}

/// When the run started (RFC 3339): its first attempt when the message
/// says, else when this step started.
fn run_started_at(msg: &TicketMessage, start: &std::time::Instant) -> String {
    if msg.first_attempt_ms > 0 {
        if let Some(t) = chrono::DateTime::from_timestamp_millis(msg.first_attempt_ms as i64) {
            return t.to_rfc3339();
        }
    }
    (chrono::Utc::now() - chrono::Duration::from_std(start.elapsed()).unwrap_or_default())
        .to_rfc3339()
}

/// Ends a run whose fix is not (or not yet known to be) in the code: posts
/// the findings on the ticket the run came from and records them on the run,
/// with no branch and no pull request. A change outside the code ends the run
/// as `needs_outside_change` when a person has an item in it; with nothing
/// for a person, a run the team's AWS role was refused reads waits for the
/// install's setup item "AWS role reads" (`awaiting_setup`, going on by
/// itself once the role reads, `role_wait`), and any other run plans again
/// ([`NoCodeEnd::PlanAgain`]). Not knowing where the fix belongs ends it as
/// `needs_input`, so a reply picks it up again.
#[allow(clippy::too_many_arguments)]
async fn finish_without_code(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    decision: &fix_location::FixDecision,
    route: fix_location::Route,
    tasks: &str,
    usage: &TokenUsage,
    start: &std::time::Instant,
    mcp_ids: &[String],
    judged: Option<&stop_judge::Judged>,
) -> NoCodeEnd {
    // Asking needs a judged ask or hold; without one the run reports what it
    // found and asks nothing.
    let judged = judged.filter(|j| !j.proceeds());
    let outside = route == fix_location::Route::OutsideOnly || judged.is_none();
    // A change outside the code waits on a person only for an item the
    // final check leaves them; with none, the run waits for the role's
    // reads it was refused, or plans again.
    let mut waiting: Option<common::role_wait::Waiting> = None;
    // What the ticket changes may not exist yet because another ticket's
    // change makes it: that is something to wait for, never "waits for
    // nothing". The run waits for that change (one note on the ticket) and
    // goes on by itself once it merges (`change_wait`).
    if outside {
        if let Some(dep) = change_wait::dependency_for(
            state,
            msg,
            run_id,
            decision.cause.trim(),
            &decision.waits_for,
        )
        .await
        {
            change_wait::begin(state, msg, run_id, dep, usage).await;
            return NoCodeEnd::Ended;
        }
    }
    if outside {
        let report = fix_location::outside_report(decision, false);
        let left =
            common::person_gate::sink(&format!("**Needs a change outside the code**\n\n{report}"));
        let gaps = common::aws_role_reads::list(
            &state.dynamo,
            &state.config.settings_table_name,
            &msg.team_id,
        )
        .await;
        let refused = common::role_wait::refused_this_run(&gaps, &run_started_at(msg, start));
        let went_on = common::role_wait::went_on(
            &state.dynamo,
            &state.config.settings_table_name,
            &msg.team_id,
            run_id,
        )
        .await;
        match common::role_wait::ending_after(&left.human, refused, went_on.as_ref()) {
            common::role_wait::Ending::Person => {}
            common::role_wait::Ending::OwnFailure(actions) => {
                let line = common::role_wait::own_failure_line(&actions);
                error!(run_id, actions = ?actions, "{line}");
                add_progress_note(state, &msg.team_id, run_id, &line).await;
                return NoCodeEnd::PlanAgain(format!(
                    "the plan stopped on reads the re-check had read as the team's role ({})",
                    actions.join(", ")
                ));
            }
            common::role_wait::Ending::AwaitRole(gaps) => {
                waiting = Some(common::role_wait::Waiting::of(
                    run_id,
                    &gaps,
                    &chrono::Utc::now().to_rfc3339(),
                ));
            }
            // Findings are a deliverable, not a plan that stopped short.
            common::role_wait::Ending::PlanAgain
                if followups::delivers_findings(
                    decision,
                    tasks,
                    &msg.answers,
                    followups::asks_to_file(decision),
                ) =>
            {
                return NoCodeEnd::Delivered;
            }
            common::role_wait::Ending::PlanAgain => {
                return NoCodeEnd::PlanAgain(format!(
                    "the plan stopped on a change outside the code that leaves nothing for a \
                     person and waits for nothing ({})",
                    common::rendered::first_sentence(&decision.cause, 200)
                ));
            }
        }
    }
    let (report, jira_title, jira_type) = if let Some(w) = &waiting {
        (
            format!(
                "{}\n\n{}",
                fix_location::outside_report(decision, false),
                common::role_wait::waiting_note(w)
            ),
            "Waiting for the AWS role's reads",
            "clarification",
        )
    } else if outside {
        (
            fix_location::outside_report(decision, false),
            "Needs a change outside the code",
            "clarification",
        )
    } else {
        (
            fix_location::unknown_report(decision, false),
            fix_location::ask_title(decision),
            "clarification",
        )
    };
    let heading = format!("**{jira_title}**\n\n");
    info!(
        run_id,
        fix_location = decision.effective_location().as_str(),
        "Fix is not in the code — reporting instead of opening a PR"
    );
    add_progress_note(state, &msg.team_id, run_id, jira_title).await;

    let github_body = format!("{heading}{report}");
    let jira_body = fix_location::jira_text(&report);
    if outside {
        if matches!(msg.source, TicketSource::Github) && msg.issue_number > 0 {
            if let Err(e) = crate::passes::conversation::github(
                github,
                &msg.repo_owner,
                &msg.repo_name,
                msg.issue_number,
                common::conversation::Say::status("run", &github_body),
            )
            .await
            {
                warn!(run_id, error = %e, "Could not post the outside-the-code report on the issue");
            }
        } else if matches!(msg.source, TicketSource::Jira) && !msg.ticket_id.is_empty() {
            if let Err(e) = crate::passes::conversation::jira(
                state,
                &msg.team_id,
                &msg.ticket_id,
                common::conversation::Say::status("run", &jira_body),
                jira_type,
                jira_title,
            )
            .await
            .map(|_| ())
            {
                warn!(run_id, error = %e, "Could not post the outside-the-code report on the ticket");
            }
        }
    } else if let Some(judged) = judged {
        // The judge let it ask (a fact only a person has) or named what
        // blocks: the run page lists the question and takes the answer.
        let questions = stop_judge::questions_for(
            judged,
            &unknown_fix_questions(decision, &msg.answers, tasks),
        );
        let github_body = format!("{github_body}\n\n{}", stop_judge::stop_text(judged, ""));
        let jira_body = format!("{jira_body}\n\n{}", stop_judge::stop_text(judged, ""));
        ask_on_ticket(
            state,
            msg,
            run_id,
            github,
            &questions,
            &github_body,
            &jira_body,
            jira_title,
            judged,
        )
        .await;
        let wait = if judged.hold().is_some() {
            stop_judge::wait_for(judged, &questions, None, &ticket_url(msg))
        } else {
            wait_on_ticket(msg, &questions, &report)
        };
        mark_run_needs_input(
            state,
            msg,
            run_id,
            usage,
            start,
            mcp_ids,
            &wait,
            judged,
            supervisor::HumanOnly::MissingAccess,
        )
        .await;
    }
    let status = if waiting.is_some() {
        common::run_status::AWAITING_SETUP
    } else if outside {
        fix_location::STATUS_OUTSIDE
    } else {
        "needs_input"
    };
    let duration = start.elapsed().as_secs();
    let now = chrono::Utc::now().to_rfc3339();
    let decision_json = serde_json::to_string(decision).unwrap_or_default();
    // After mark_run_needs_input: only what it didn't already add.
    let delta = usage.unrecorded();
    let usage_res = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(
            "SET #status = :s, tokens_in = if_not_exists(tokens_in, :uzero) + :ti, tokens_out = if_not_exists(tokens_out, :uzero) + :to, \
             cache_read_tokens = if_not_exists(cache_read_tokens, :uzero) + :crt, cache_write_tokens = if_not_exists(cache_write_tokens, :uzero) + :cwt, \
             cost_usd = if_not_exists(cost_usd, :uzero) + :c, duration_s = :d, updated_at = :t, \
             current_pass = :cp, status_run_id = :sri, mcp_servers = :mcp, \
             fix_location = :fl, fix_decision = :fd, outside_change_report = :rep",
        )
        .expression_attribute_names("#status", "status")
        // Waiting on the role's reads, on the change outside the code
        // (named), or on the person `mark_run_needs_input` already named
        // (its status kept): through the one gate (`common::run_ending`).
        .run_status(
            ":s",
            &if waiting.is_some() {
                common::run_ending::working(common::run_ending::Working::AwaitingSetup, run_id)
            } else if outside {
                common::run_ending::gate(
                    run_id,
                    &common::run_ending::RunEnd::Waiting(common::run_ending::Waiting {
                        on: common::run_ending::WaitOn::OutsideChange {
                            what: common::truncate_str(report.trim(), 300).to_string(),
                        },
                        evidence: report.to_string(),
                    }),
                )
            } else {
                common::run_ending::restored(status, run_id)
                    .unwrap_or_else(|| common::run_ending::working(common::run_ending::Working::Running, run_id))
            },
        )
        .usage_values(&delta)
        .expression_attribute_values(":d", attr_n(duration))
        .expression_attribute_values(":t", attr_s(&now))
        .expression_attribute_values(":cp", attr_s("done"))
        .expression_attribute_values(
            ":mcp",
            AttributeValue::L(mcp_ids.iter().map(|s| attr_s(s)).collect()),
        )
        .expression_attribute_values(":fl", attr_s(decision.effective_location().as_str()))
        .expression_attribute_values(":fd", attr_s(&decision_json))
        .expression_attribute_values(
            ":rep",
            attr_s(&common::person_gate::sink(&format!("{heading}{report}")).text),
        )
        .send()
        .await;
    if usage_res.is_ok() {
        usage.mark_recorded(&delta);
    }
    if let Some(w) = &waiting {
        info!(run_id, actions = ?w.actions, "Waiting for the AWS role's reads: re-checks armed");
        role_wait::arm(state, &msg.team_id, w).await;
        return NoCodeEnd::Ended;
    }

    if outside {
        let analytics_month = chrono::Utc::now().format("%Y-%m").to_string();
        for period in &[analytics_month.as_str(), "ALL_TIME"] {
            let _ = state
                .dynamo
                .update_item()
                .table_name(&state.config.analytics_table_name)
                .key("team_id", attr_s(&msg.team_id))
                .key("period", attr_s(period))
                .update_expression("ADD completed :one, outside_code :one")
                .expression_attribute_values(":one", attr_n(1))
                .send()
                .await;
        }
    }
    NoCodeEnd::Ended
}

/// Tells the ticket about the part of the fix that has to be made outside the
/// code when the run also changes code, and records it on the run.
async fn report_also_outside(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    decision: &fix_location::FixDecision,
) {
    let section = fix_location::also_outside_section(Some(decision));
    if section.is_empty() {
        return;
    }
    let report = section
        .trim()
        .replacen("## Also needed outside the code", "", 1)
        .trim()
        .replace(
            "This pull request does not make that change",
            "The pull request for this ticket does not make that change",
        );
    let title = "Also needed outside the code";
    add_progress_note(state, &msg.team_id, run_id, title).await;
    // What the gate made of every step is what the run counts as handed
    // over: the hand-off analytics read these.
    if let Some(c) = decision.outside_change.as_ref() {
        person_gate::record_counts(state, &msg.team_id, run_id, &outside_work::counts(c)).await;
        // The team's hand-offs by reason, and CoderHelm's own problems the
        // steps named (each an internal alert): `own_problems`.
        let mut asks: Vec<common::person_gate::Ask> = outside_work::steps_now(c, true)
            .iter()
            .map(|s| s.ask())
            .collect();
        asks.extend(outside_work::person_checks(c).iter().map(|s| s.ask()));
        let gated = common::person_gate::gate(asks, &common::person_gate::Context::default());
        own_problems::record_handoffs(state, &msg.team_id, run_id, &gated).await;
    }
    // The ticket gets only what a person must do; with nothing for anyone
    // the comment says nothing (the conversation layer drops it from the
    // status comment), and the full report stays on the run page and the
    // pull request.
    let ticket = decision
        .outside_change
        .as_ref()
        .filter(|c| !c.steps.is_empty())
        .map(outside_work::ticket_note)
        .unwrap_or_else(|| report.clone());
    let ticket = sink_for_person(state, &msg.team_id, run_id, &ticket).await;
    let report = sink_for_person(state, &msg.team_id, run_id, &report).await;
    post_ticket_notice(
        state,
        msg,
        run_id,
        github,
        NOTICE_ALSO_OUTSIDE,
        &ticket,
        &fix_location::jira_text(&ticket),
        title,
        &[],
    )
    .await;
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(
            "SET fix_location = :fl, fix_decision = :fd, outside_change_report = :rep",
        )
        .expression_attribute_values(":fl", attr_s(decision.effective_location().as_str()))
        .expression_attribute_values(
            ":fd",
            attr_s(&serde_json::to_string(decision).unwrap_or_default()),
        )
        .expression_attribute_values(":rep", attr_s(&format!("**{title}**\n\n{report}")))
        .send()
        .await;
}

/// The sink check for a text the run is about to show people (the ticket,
/// the run page's outside report): an item a person was not to get is
/// taken out, logged as a defect, and noted on the run as CoderHelm's work.
async fn sink_for_person(state: &WorkerState, team_id: &str, run_id: &str, text: &str) -> String {
    let sunk = common::person_gate::sink(text);
    if sunk.defect() {
        error!(
            run_id,
            taken_out = sunk.sent_back.len(),
            "person gate defect: the outside report handed people work CoderHelm can do"
        );
        add_progress_note(
            state,
            team_id,
            run_id,
            &format!(
                "Kept as CoderHelm's own work (never shown to a person): {}",
                sunk.sent_back.join("; ")
            ),
        )
        .await;
    }
    sunk.text
}

/// How long the outside steps may wait in this invocation (for an approval
/// card's answer or a started workflow): the time left, less the PR and
/// wrap-up margin, at most four minutes. What outlasts it, the CI resume
/// carries on (`outside_exec::on_resume`).
fn outside_until(start: &Instant) -> Instant {
    Instant::now()
        + std::time::Duration::from_secs(remaining_secs(start).saturating_sub(180).min(240))
}

/// Whether this repository's pull request carries the ticket's outside
/// steps in a multi-repository run (see `outside_work::outside_repo`).
fn outside_owner(plan: &plan::PlanResult, owner: &str, name: &str) -> bool {
    let repos: Vec<String> = plan
        .repo_tasks
        .iter()
        .map(|t| format!("{}/{}", t.owner, t.name))
        .collect();
    match plan.fix.as_ref().and_then(|d| d.outside_change.as_ref()) {
        Some(c) => outside_work::outside_repo(c, &repos)
            .is_none_or(|r| r.eq_ignore_ascii_case(&format!("{owner}/{name}"))),
        None => false,
    }
}

/// Whether the decision's outside note has steps CoderHelm does itself.
fn has_coderhelm_steps(d: &fix_location::FixDecision) -> bool {
    d.outside_change.as_ref().is_some_and(|c| {
        c.steps
            .iter()
            .any(|s| s.doer() == outside_work::Doer::CoderHelm)
    })
}

/// After the pull request opens: does the outside steps that are
/// CoderHelm's through the generic executor (`outside_exec`: the team's
/// agent permissions, then wait and verify), reports their results once on
/// the ticket and the PR, and puts what is not done (with the access to
/// grant) at the top of both. A step still waiting on an approval or a
/// workflow is carried on by the CI resume.
#[allow(clippy::too_many_arguments)]
async fn after_pr_outside_work(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    decision: &mut fix_location::FixDecision,
    branch: &str,
    pr_number: u64,
    until: Instant,
) {
    let Some(c) = decision.outside_change.as_mut() else {
        return;
    };
    if c.steps
        .iter()
        .all(|s| s.doer() == outside_work::Doer::ThisPr)
    {
        return;
    }
    let ours = has_coderhelm_steps(decision);
    if ours {
        let repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
        let env = load_codegen_env(state, &msg.team_id, &msg.repo_owner, &msg.repo_name).await;
        let staging_write = feature::load_connection(state, &msg.team_id, &repo)
            .await
            .is_some();
        let abilities = outside_work::load(
            github,
            &msg.repo_owner,
            &msg.repo_name,
            branch,
            &env,
            staging_write,
        )
        .await;
        let cx = outside_exec::Ctx {
            state,
            github,
            team_id: &msg.team_id,
            run_id,
            owner: &msg.repo_owner,
            repo: &msg.repo_name,
            branch,
            pr_number,
        };
        if let Some(c) = decision.outside_change.as_mut() {
            let p = outside_exec::execute(&cx, &abilities, c, until).await;
            let ended = |s: &&outside_work::NoteStep| {
                s.doer() == outside_work::Doer::CoderHelm && !outside_work::under_way(s)
            };
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &format!(
                    "Outside steps CoderHelm did after the PR opened: {} of {} done{}",
                    c.steps.iter().filter(|s| s.done).count(),
                    c.steps
                        .iter()
                        .filter(|s| s.doer() == outside_work::Doer::CoderHelm)
                        .count(),
                    if p.waiting {
                        "; one waits on an approval or a workflow run, and the run carries it on"
                    } else if c.steps.iter().filter(ended).any(|s| !s.done) {
                        "; the rest are reported as not done"
                    } else {
                        ""
                    }
                ),
            )
            .await;
            if let Some(f) = &p.failed_e2e {
                outside_exec::record_failed(state, &msg.team_id, run_id, f).await;
            }
            outside_exec::report_problems(state, &msg.team_id, run_id, &p).await;
        }
        report_also_outside(state, msg, run_id, github, decision).await;
    }
    outside_exec::save(state, &msg.team_id, run_id, decision).await;
    outside_exec::refresh_pr(github, &msg.repo_owner, &msg.repo_name, pr_number, decision).await;
}

/// Notice key: the part of the fix outside the code, one comment per ticket.
const NOTICE_ALSO_OUTSIDE: &str = "also_outside";
/// A repository of the plan that isn't built, with why.
const NOTICE_REPO_LEFT_OUT: &str = "repo_left_out";
/// Notice key prefix: one question the plan asks, by its compared text.
const NOTICE_QUESTION: &str = "question:";

/// The notice key of one question.
fn question_key(question: &str) -> String {
    format!(
        "{NOTICE_QUESTION}{}",
        &common::sha256_hex(&[&common::ticket_state::notice_text(question)])[..16]
    )
}

/// The questions not asked on the ticket before (by any run), in order.
fn new_questions<'a>(
    questions: &'a [String],
    notices: &[common::ticket_state::Notice],
) -> Vec<&'a String> {
    questions
        .iter()
        .filter(|q| !q.trim().is_empty())
        .filter(|q| {
            let key = question_key(q);
            !notices.iter().any(|n| n.key == key)
        })
        .collect()
}

/// Posts a notice on the ticket once: the same text (in any run, whatever
/// its dates or run links) is never posted again, and new text about the
/// same thing edits the earlier GitHub comment instead of adding another.
/// A Jira comment can't be edited here, so only changed text is posted.
/// Returns the comment's address when one was posted or edited.
#[allow(clippy::too_many_arguments)]
async fn post_ticket_notice(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    key: &str,
    github_body: &str,
    jira_body: &str,
    jira_title: &str,
    asks: &[String],
) -> Option<String> {
    use common::ticket_state::{notice_action, notice_hash, Notice, NoticeAction};
    let github_ticket = matches!(msg.source, TicketSource::Github) && msg.issue_number > 0;
    let jira_ticket = matches!(msg.source, TicketSource::Jira) && !msg.ticket_id.is_empty();
    if !github_ticket && !jira_ticket {
        return None;
    }
    // One of two attempts: the ticket hears from one voice, and the pair
    // speaks for it (`common::two_attempts::PairRecord::muted`).
    if let Some(link) = msg.attempt.as_ref() {
        if two_attempts::muted(state, &msg.team_id, &link.pair, run_id).await {
            info!(
                run_id,
                key, "One of two attempts: the notice is left to the pair"
            );
            return None;
        }
    }
    let text_hash = notice_hash(key, github_body);
    let rec = open_pr_choice::load_record(state, &msg.team_id, &msg.ticket_id).await;
    let action = notice_action(&rec.notices, key, &text_hash);
    let (url, comment_id) = match (action, github_ticket) {
        (NoticeAction::Skip(earlier), _) => {
            info!(
                run_id,
                key, "Same notice already on the ticket — not posted again"
            );
            return (!earlier.url.is_empty()).then(|| earlier.url.clone());
        }
        (NoticeAction::Edit(earlier), true) => {
            match conversation::edit_own_asking(
                github,
                &msg.repo_owner,
                &msg.repo_name,
                msg.issue_number,
                key,
                github_body,
                asks,
            )
            .await
            {
                Ok(_) => {
                    info!(run_id, key, "Edited the earlier notice on the issue");
                    (earlier.url.clone(), earlier.comment_id)
                }
                Err(e) => {
                    warn!(run_id, key, error = %e, "Could not edit the earlier notice on the issue");
                    return None;
                }
            }
        }
        (_, true) => match crate::passes::conversation::github(
            github,
            &msg.repo_owner,
            &msg.repo_name,
            msg.issue_number,
            common::conversation::Say::status(key, github_body).asks(asks.to_vec()),
        )
        .await
        {
            Ok(c) => (
                c["html_url"].as_str().unwrap_or("").to_string(),
                c["id"].as_u64().unwrap_or(0),
            ),
            Err(e) => {
                warn!(run_id, key, error = %e, "Could not post the notice on the issue");
                return None;
            }
        },
        (_, false) => match crate::passes::conversation::jira(
            state,
            &msg.team_id,
            &msg.ticket_id,
            common::conversation::Say::status(key, jira_body).asks(asks.to_vec()),
            "clarification",
            jira_title,
        )
        .await
        .map(|(_, link)| link)
        {
            Ok(link) => (link.unwrap_or_default(), 0),
            Err(e) => {
                warn!(run_id, key, error = %e, "Could not post the notice on the ticket");
                return None;
            }
        },
    };
    open_pr_choice::record_notice(
        state,
        &msg.team_id,
        &msg.ticket_id,
        Notice {
            key: key.to_string(),
            text_hash,
            url: url.clone(),
            at: chrono::Utc::now().to_rfc3339(),
            comment_id,
        },
    )
    .await;
    (!url.is_empty()).then_some(url)
}

/// Tells the ticket the plan's questions only a person can answer when the
/// run goes on to write code: each question once per ticket, whatever run
/// asks it again; the run never waits on them. Nothing when the plan has
/// none, or every one was asked before.
async fn report_questions(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    decision: &fix_location::FixDecision,
) {
    // Kept on the run, so a comment that answers one is read as its answer.
    ticket_comments::keep_asked(state, &msg.team_id, run_id, &decision.questions).await;
    let rec = open_pr_choice::load_record(state, &msg.team_id, &msg.ticket_id).await;
    let fresh = new_questions(&decision.questions, &rec.notices);
    let earlier = decision
        .questions
        .iter()
        .filter(|q| !q.trim().is_empty())
        .count()
        - fresh.len();
    if earlier > 0 {
        add_progress_note(
            state,
            &msg.team_id,
            run_id,
            &format!(
                "{earlier} question(s) already asked on the ticket — not asked again; the run builds its defaults and applies an answer when one is written on the ticket"
            ),
        )
        .await;
    }
    if fresh.is_empty() {
        return;
    }
    // Asked as sentences to the person, the same question worded twice
    // asked once, plain text (no warning panel, no heading).
    let fresh_text: Vec<String> = fresh.iter().map(|q| q.to_string()).collect();
    let report = common::conversation::ask_text(&fresh_text, true);
    if report.is_empty() {
        return;
    }
    let title = "Questions for the ticket";
    add_progress_note(state, &msg.team_id, run_id, title).await;
    let key = fresh
        .iter()
        .map(|q| question_key(q))
        .collect::<Vec<_>>()
        .join(",");
    let url = post_ticket_notice(
        state,
        msg,
        run_id,
        github,
        &key,
        &report,
        &fix_location::jira_text(&report),
        title,
        &fresh_text,
    )
    .await;
    // Each question is kept as asked, so no later run asks it again.
    for q in &fresh {
        open_pr_choice::record_notice(
            state,
            &msg.team_id,
            &msg.ticket_id,
            common::ticket_state::Notice {
                key: question_key(q),
                text_hash: common::ticket_state::notice_hash(&question_key(q), q),
                url: url.clone().unwrap_or_default(),
                at: chrono::Utc::now().to_rfc3339(),
                comment_id: 0,
            },
        )
        .await;
    }
}

/// What a run that asked on its ticket waits for: the questions it asked,
/// else the missing detail on the ticket (`what`: what it said there).
/// A run that built nothing waits on the judged question or blocker, with
/// what it found as its error message.
#[allow(clippy::too_many_arguments)]
async fn mark_unbuilt_needs_input(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    usage: &TokenUsage,
    start: &std::time::Instant,
    wait: &WaitingOn,
    error: &str,
    judged: &stop_judge::Judged,
) {
    // A run that built nothing waits only for what only a person has: the
    // judge's question or blocker, else the detail the ticket is missing.
    let hand_back = supervisor::HandBack::of_judged(judged).unwrap_or_else(|| {
        supervisor::HandBack::new(supervisor::HumanOnly::AmbiguousTicket, &wait.line()).unwrap_or(
            supervisor::HandBack::of(supervisor::HumanOnly::AmbiguousTicket),
        )
    });
    let duration = start.elapsed().as_secs();
    let delta = usage.unrecorded();
    let now = chrono::Utc::now().to_rfc3339();
    let usage_res = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(
            "SET #status = :s, status_run_id = :sri, waiting_on = :wo, error_message = :em, \
             tokens_in = if_not_exists(tokens_in, :uzero) + :ti, tokens_out = if_not_exists(tokens_out, :uzero) + :to, \
             cache_read_tokens = if_not_exists(cache_read_tokens, :uzero) + :crt, cache_write_tokens = if_not_exists(cache_write_tokens, :uzero) + :cwt, \
             cost_usd = if_not_exists(cost_usd, :uzero) + :c, duration_s = :d, updated_at = :t, current_pass = :cp",
        )
        .expression_attribute_names("#status", "status")
        .needs_input(run_id, wait, &hand_back)
        .expression_attribute_values(":em", attr_s(error))
        .usage_values(&delta)
        .expression_attribute_values(":d", attr_n(duration))
        .expression_attribute_values(":t", attr_s(&now))
        .expression_attribute_values(":cp", attr_s("done"))
        .send()
        .await;
    if usage_res.is_ok() {
        usage.mark_recorded(&delta);
    }
    self::webhooks::emit_run(state, &msg.team_id, run_id, "needs_input").await;
    release_blocked_pr(state, msg).await;
}

/// The ticket's address, when it is a GitHub issue (empty otherwise).
fn ticket_url(msg: &TicketMessage) -> String {
    if matches!(msg.source, TicketSource::Github) && msg.issue_number > 0 {
        format!(
            "https://github.com/{}/{}/issues/{}",
            msg.repo_owner, msg.repo_name, msg.issue_number
        )
    } else {
        String::new()
    }
}

fn wait_on_ticket(
    msg: &TicketMessage,
    questions: &[common::run_questions::Question],
    what: &str,
) -> WaitingOn {
    let ticket = ticket_url(msg);
    WaitingOn::answer_or(
        questions,
        None,
        WaitingOn::fixed(
            "Add the missing detail to the ticket, or write it in a comment there; the run continues by itself when the ticket changes or the comment arrives",
            what,
            &ticket,
        ),
    )
}

/// Mark a run `needs_input` (a comment or re-run can pick it up again) and
/// count it in the analytics, the way every needs_input stop is recorded.
#[allow(clippy::too_many_arguments)]
async fn mark_run_needs_input(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    usage: &TokenUsage,
    start: &std::time::Instant,
    mcp_ids: &[String],
    wait: &WaitingOn,
    judged: &stop_judge::Judged,
    asked_for: supervisor::HumanOnly,
) {
    // Waiting on a person is only for what only a person has: the judge's
    // question or blocker when it names one, else what this stop asks for
    // (a question about the ticket, a decision, access, a pull request
    // someone else holds).
    // An alert run has no ticket thread: its wait says what to do first,
    // then Retry on the run page (`run_wake::for_alert`).
    // Neither has a task's.
    let alerted;
    let wait = if msg.source.no_thread() {
        alerted = WaitingOn {
            action: common::run_wake::without_ticket(&msg.source, &wait.action),
            ..wait.clone()
        };
        &alerted
    } else {
        wait
    };
    let hand_back = supervisor::HandBack::of_judged(judged).unwrap_or_else(|| {
        supervisor::HandBack::new(asked_for, &wait.line())
            .unwrap_or(supervisor::HandBack::of(asked_for))
    });
    let duration = start.elapsed().as_secs();
    let delta = usage.unrecorded();
    let now = chrono::Utc::now().to_rfc3339();
    let usage_res = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(run_id))
        .update_expression(
            "SET #status = :s, waiting_on = :wo, tokens_in = if_not_exists(tokens_in, :uzero) + :ti, tokens_out = if_not_exists(tokens_out, :uzero) + :to, \
             cache_read_tokens = if_not_exists(cache_read_tokens, :uzero) + :crt, cache_write_tokens = if_not_exists(cache_write_tokens, :uzero) + :cwt, \
             cost_usd = if_not_exists(cost_usd, :uzero) + :c, \
             duration_s = :d, updated_at = :t, current_pass = :cp, \
             status_run_id = :sri, mcp_servers = :mcp",
        )
        .expression_attribute_names("#status", "status")
        .needs_input(run_id, wait, &hand_back)
        .usage_values(&delta)
        .expression_attribute_values(":d", attr_n(duration))
        .expression_attribute_values(":t", attr_s(&now))
        .expression_attribute_values(":cp", attr_s("done"))
        .expression_attribute_values(
            ":mcp",
            AttributeValue::L(mcp_ids.iter().map(|s| attr_s(s)).collect()),
        )
        .send()
        .await;
    if usage_res.is_ok() {
        usage.mark_recorded(&delta);
    }
    self::webhooks::emit_run(state, &msg.team_id, run_id, "needs_input").await;
    release_blocked_pr(state, msg).await;

    // Update analytics counters
    let analytics_month = chrono::Utc::now().format("%Y-%m").to_string();
    for period in &[analytics_month.as_str(), "ALL_TIME"] {
        let _ = state
            .dynamo
            .update_item()
            .table_name(&state.config.analytics_table_name)
            .key("team_id", attr_s(&msg.team_id))
            .key("period", attr_s(period))
            .update_expression("ADD completed :one")
            .expression_attribute_values(":one", attr_n(1))
            .send()
            .await;
    }
}

/// A run the guard stopped with nothing to open a pull request from: there
/// is no work to ship and nothing only a person has is missing, so the run
/// ends `failed` with the guard's reason (`common::run_fail`), never as a
/// wait on a person. A blocker on the human-only list waits as one.
pub(crate) async fn mark_run_stopped_by_guard(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    reason: &str,
    judged: &stop_judge::Judged,
) {
    if let Some(hand_back) = supervisor::hand_back_for(judged, reason) {
        if let Err(e) = state
            .dynamo
            .update_item()
            .table_name(&state.config.runs_table_name)
            .key("team_id", attr_s(&msg.team_id))
            .key("run_id", attr_s(run_id))
            .update_expression(
                "SET #s = :s, status_run_id = :sri, waiting_on = :wo, error_message = :em, \
                 updated_at = :t, current_pass = :cp",
            )
            .condition_expression(common::run_status::not_ended("#s"))
            .ended_values()
            .expression_attribute_names("#s", "status")
            .needs_input(
                run_id,
                &WaitingOn::fixed(
                    "Give CoderHelm what the reason below names, then say so in a comment on the ticket; the run continues by itself when the comment arrives",
                    reason,
                    "",
                ),
                &hand_back,
            )
            .expression_attribute_values(":em", attr_s(reason))
            .expression_attribute_values(":t", attr_s(&chrono::Utc::now().to_rfc3339()))
            .expression_attribute_values(":cp", attr_s("done"))
            .send()
            .await
        {
            warn!(run_id, error = %e, "Could not record what the stopped run needs");
        }
        self::webhooks::emit_run(state, &msg.team_id, run_id, "needs_input").await;
    } else {
        stop_run(
            state,
            msg,
            run_id,
            reason,
            common::run_ending::Stopped {
                reason: common::run_ending::Stop::Guard {
                    why: reason.to_string(),
                },
                tried: common::run_ending::Tried::default(),
            },
            &TokenUsage::default(),
            0,
        )
        .await;
    }
    release_blocked_pr(state, msg).await;
}

/// Stop a Jira run whose ticket belongs in a repo that isn't connected or
/// isn't turned on for runs: tell the ticket (and the run notes) in plain
/// words, and leave the run needs_input instead of re-routing it.
async fn stop_run_repo_not_enabled(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    usage: &TokenUsage,
    start: &std::time::Instant,
    message: &str,
) {
    info!(
        run_id,
        message, "Run stopped: ticket's repo is not available for runs"
    );
    add_progress_note(state, &msg.team_id, run_id, message).await;
    if matches!(msg.source, TicketSource::Jira) && !msg.ticket_id.is_empty() {
        if let Err(e) = crate::passes::conversation::jira(
            state,
            &msg.team_id,
            &msg.ticket_id,
            common::conversation::Say::status("run", message),
            "clarification",
            "Repo not turned on",
        )
        .await
        .map(|_| ())
        {
            warn!(run_id, error = %e, "Could not post the repo-not-turned-on Jira comment");
        }
    }
    let wait = WaitingOn::fixed(
        "Turn the repository on for runs in CoderHelm's Repositories page; the run continues by itself once it is on",
        message,
        "",
    );
    // Access only a person can give: recorded as the judge's decision, no
    // model call.
    let judged = stop_judge::cannot_proceed(
        state,
        &msg.team_id,
        &stop_judge::run_subject(run_id),
        stop_judge::Kind::Stop,
        "repo_access",
        message,
    )
    .await;
    mark_run_needs_input(
        state,
        msg,
        run_id,
        usage,
        start,
        &[],
        &wait,
        &judged,
        supervisor::HumanOnly::MissingAccess,
    )
    .await;
}

/// A person asked for this run after the merge (`after_merge`), so it skips
/// the merged-ticket check. An answer on the ticket alone (`person_direction`)
/// doesn't: it carries the override only when the run it answers ended on
/// the merge (`common::merged_ticket::Carried`).
fn skips_merged_check(msg: &TicketMessage) -> bool {
    msg.after_merge
}

/// What the run that ended carries into a run started again from a person's
/// answer on its ticket (`common::merged_ticket::Carried`), from its record.
/// Nothing when the record can't be read.
pub(crate) async fn carried_from_run(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
) -> common::merged_ticket::Carried {
    match state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("stop_kind, #s, pr_outcome, #mn")
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#mn", common::merged_ticket::FIELD_MERGED_NOTE)
        .send()
        .await
    {
        Ok(out) => out
            .item()
            .map(common::merged_ticket::carried_from)
            .unwrap_or_default(),
        Err(e) => {
            warn!(run_id, error = %e, "Could not read what the ended run carries");
            Default::default()
        }
    }
}

/// What [`merged_work`] left the run to do.
enum MergedWork {
    /// The run ended: covered by the merged pull request, or waiting on a
    /// person because the verdict couldn't be read.
    Ended,
    /// The run goes on (with a note on what merged, when it did part).
    GoOn,
}

/// The merged-ticket check (`common::merged_ticket`) for a fresh run on a
/// person's ticket, after its triage and diagnosis: the ticket's merged
/// pull requests since its last revert get, together, the coverage verdict
/// open pull requests get (asked once more when it can't be read). All of
/// the work ends the run as covered by the newest; part of it tells every
/// agent, in every step, what merged and what is left; anything else
/// changes nothing. A
/// person who asked for the run after the merge skips the check, and the
/// run records it so its retries and later runs on the ticket skip it too.
#[allow(clippy::too_many_arguments)]
async fn merged_work(
    state: &WorkerState,
    msg: &mut TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    provider: &crate::agent::provider::ModelProvider,
    history: &ticket_history::TicketHistory,
    diagnosis: &common::stop_rules::screen::TicketDiagnosis,
    usage: &mut TokenUsage,
    start: &std::time::Instant,
) -> MergedWork {
    use common::merged_ticket as mt;
    if msg.same_run() || !mt::guards(&msg.source, &msg.ticket_id) {
        return MergedWork::GoOn;
    }
    let repo = format!("{}/{}", msg.repo_owner, msg.repo_name);
    let prs = history.blocking_merge(&msg.source, &repo);
    let Some(pr) = prs.first() else {
        return MergedWork::GoOn;
    };
    if skips_merged_check(msg) {
        info!(run_id, pr = %pr.subject(), "The ticket's pull request merged; a person asked for this run anyway");
        if let Err(e) = state
            .dynamo
            .update_item()
            .table_name(&state.config.runs_table_name)
            .key("team_id", attr_s(&msg.team_id))
            .key("run_id", attr_s(run_id))
            .update_expression("SET #am = :t")
            .expression_attribute_names("#am", mt::FIELD_AFTER_MERGE)
            .expression_attribute_values(":t", AttributeValue::Bool(true))
            .send()
            .await
        {
            warn!(run_id, error = %e, "Could not record that a person asked for the run after the merge");
        }
        add_progress_note(
            state,
            &msg.team_id,
            run_id,
            &format!(
                "{} already merged for this ticket; a person asked for this run anyway, so it goes on",
                pr.subject()
            ),
        )
        .await;
        return MergedWork::GoOn;
    }
    if diagnosis.asks_separate_change() {
        info!(run_id, pr = %pr.subject(), "The ticket asks for a separate change: the merged PR isn't checked");
        return MergedWork::GoOn;
    }
    // The planner on the person's machine reads what merged in the branch
    // itself: the ticket's history names it in the request.
    if provider.on_machine() {
        return MergedWork::GoOn;
    }
    let mut tries = 0;
    let verdict = loop {
        tries += 1;
        let verdict =
            stop_gate::merged_verdict(provider, usage, msg, github, run_id, &prs, history).await;
        if verdict.is_some() || !mt::ask_again(tries) {
            break verdict;
        }
        warn!(
            run_id,
            tries, "The merged PRs' verdict couldn't be read: asking again"
        );
    };
    let earlier = history
        .prs
        .iter()
        .find(|p| p.number == pr.number && p.repo.eq_ignore_ascii_case(&pr.repo));
    let merged = prs
        .iter()
        .map(|p| p.subject())
        .collect::<Vec<_>>()
        .join(", ");
    match mt::check(verdict.as_ref()) {
        mt::Check::Covers { reason } => {
            let own = earlier.is_some_and(|e| is_own_login(&e.author))
                || history.runs.iter().any(|r| {
                    r.pr_list
                        .iter()
                        .any(|p| p.pr_number == pr.number && p.repo.eq_ignore_ascii_case(&pr.repo))
                });
            let note = mt::covered_note(&msg.source, &msg.ticket_id, &prs, &reason);
            let rec = common::stop_rules::covering::Record {
                repo: pr.repo.clone(),
                number: pr.number,
                url: format!("https://github.com/{}/pull/{}", pr.repo, pr.number),
                title: earlier.map(|e| e.title.clone()).unwrap_or_default(),
                author: earlier.map(|e| e.author.clone()).unwrap_or_default(),
                reason,
                signals: vec!["names the ticket".to_string()],
                own,
                outcome: common::stop_rules::covering::Outcome::Merged
                    .as_str()
                    .to_string(),
                note,
                ..Default::default()
            };
            set_stop_kind(state, msg, run_id).await;
            covering::finish(state, msg, run_id, github, &rec, usage, start).await;
            MergedWork::Ended
        }
        mt::Check::Partly { reason, missing } => {
            info!(run_id, pr = %pr.subject(), merged = prs.len(), missing = missing.len(), "The merged PRs did part of the ticket: building the rest");
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &format!(
                    "{} already merged part of this ticket; this run builds only what is still to do: {}",
                    merged,
                    missing.join("; ")
                ),
            )
            .await;
            let section = mt::partial_note(&prs, &reason, &missing);
            msg.team_instructions = mt::replace_note(
                &msg.team_instructions,
                msg.merged_note.as_deref(),
                Some(&section),
            );
            save_merged_note(state, &msg.team_id, run_id, Some(&section)).await;
            msg.merged_note = Some(section);
            MergedWork::GoOn
        }
        mt::Check::Unrelated { reason } => {
            info!(run_id, pr = %pr.subject(), reason = %reason, "The merged PR doesn't do this ticket's work");
            add_progress_note(
                state,
                &msg.team_id,
                run_id,
                &format!(
                    "{} merged for this ticket but {} what it asks, so the run goes on",
                    merged,
                    if prs.len() > 1 {
                        "don't do"
                    } else {
                        "doesn't do"
                    }
                ),
            )
            .await;
            if let Some(carried) = msg.merged_note.take() {
                msg.team_instructions =
                    mt::replace_note(&msg.team_instructions, Some(&carried), None);
                save_merged_note(state, &msg.team_id, run_id, None).await;
            }
            MergedWork::GoOn
        }
        mt::Check::Unsure => {
            let message = mt::unsure_note(&msg.source, &msg.ticket_id, &prs);
            stop_run_already_merged(state, msg, run_id, github, usage, start, pr, &message).await;
            MergedWork::Ended
        }
    }
}

/// Keeps the "Already merged for this ticket" section on the run record
/// (`common::merged_ticket::FIELD_MERGED_NOTE`), so Retry and the pull
/// request's fix rounds re-apply it; `None` removes it.
async fn save_merged_note(state: &WorkerState, team_id: &str, run_id: &str, note: Option<&str>) {
    let update = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .expression_attribute_names("#mn", common::merged_ticket::FIELD_MERGED_NOTE);
    let update = match note {
        Some(n) => update
            .update_expression("SET #mn = :n")
            .expression_attribute_values(":n", attr_s(n)),
        None => update.update_expression("REMOVE #mn"),
    };
    if let Err(e) = update.send().await {
        warn!(run_id, error = %e, "Could not keep what already merged on the run");
    }
}

/// The run's saved "Already merged for this ticket" section, if it has one.
pub(crate) async fn run_merged_note(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
) -> Option<String> {
    let out = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("#mn")
        .expression_attribute_names("#mn", common::merged_ticket::FIELD_MERGED_NOTE)
        .send()
        .await
        .ok()?;
    common::merged_ticket::note_of(out.item()?)
}

/// Records on the run that the merged-ticket check ended it
/// ([`common::merged_ticket::STOP_KIND`]): Retry, an `@coderhelm` command or
/// a dashboard start on it is a person asking for the run anyway.
async fn set_stop_kind(state: &WorkerState, msg: &TicketMessage, run_id: &str) {
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET stop_kind = :k")
        .expression_attribute_values(":k", attr_s(common::merged_ticket::STOP_KIND))
        .send()
        .await
    {
        warn!(run_id, error = %e, "Could not record why the run ended");
    }
}

/// Stops a run whose merged pull request couldn't be compared with the
/// ticket (the verdict couldn't be read): the reason on the run and the
/// ticket, `stop_kind` on the record, and the run waiting on a person, the
/// one case the merged-ticket check asks one.
#[allow(clippy::too_many_arguments)]
async fn stop_run_already_merged(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    usage: &TokenUsage,
    start: &std::time::Instant,
    pr: &common::merged_ticket::MergedPr,
    message: &str,
) {
    use common::merged_ticket as mt;
    info!(run_id, ticket_id = %msg.ticket_id, pr = %pr.subject(), "Run stopped: couldn't tell whether the merged PR does the ticket's work");
    add_progress_note(state, &msg.team_id, run_id, message).await;
    set_stop_kind(state, msg, run_id).await;
    match msg.source {
        TicketSource::Jira => {
            if let Err(e) = crate::passes::conversation::jira(
                state,
                &msg.team_id,
                &msg.ticket_id,
                common::conversation::Say::status("run", message),
                "clarification",
                "Already merged",
            )
            .await
            .map(|_| ())
            {
                warn!(run_id, error = %e, "Could not post the already-merged Jira comment");
            }
        }
        TicketSource::Github if msg.issue_number > 0 => {
            if let Err(e) = crate::passes::conversation::github(
                github,
                &msg.repo_owner,
                &msg.repo_name,
                msg.issue_number,
                common::conversation::Say::status("run", message),
            )
            .await
            {
                warn!(run_id, error = %e, "Could not post the already-merged issue comment");
            }
        }
        _ => {}
    }
    let wait = WaitingOn::fixed(mt::wait_action(&msg.source), message, "");
    // Whether more work is due after a merge is a person's decision:
    // recorded as the judge's, no model call.
    let judged = stop_judge::cannot_proceed(
        state,
        &msg.team_id,
        &stop_judge::run_subject(run_id),
        stop_judge::Kind::Stop,
        mt::STOP_KIND,
        message,
    )
    .await;
    mark_run_needs_input(
        state,
        msg,
        run_id,
        usage,
        start,
        &[],
        &wait,
        &judged,
        supervisor::HumanOnly::ProductDecision,
    )
    .await;
}

/// Append a timestamped progress note to the run record for live activity display.
pub(crate) async fn add_progress_note(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    message: &str,
) {
    // A note is read by people: "1 lookup", "3 files", never "file(s)". A
    // tool call's trace keeps the model's own words.
    let written;
    let message = if message.starts_with("Tool:") || !message.contains("(s)") {
        message
    } else {
        written = common::comment_style::fix_plurals(message);
        written.as_str()
    };
    run_lists::append_note(
        &run_lists::Target {
            dynamo: &state.dynamo,
            table: &state.config.runs_table_name,
            team_id,
            run_id,
            archive: Some((&state.s3, &state.config.bucket_name)),
        },
        message,
    )
    .await;
}

/// [`add_progress_note`] for a fact that holds from one step to the next:
/// said the first time, and again only when its words change. `field` is the
/// run's attribute that keeps what was said.
pub(crate) async fn add_progress_note_once(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    field: &str,
    message: &str,
) -> bool {
    let new = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", AttributeValue::S(team_id.to_string()))
        .key("run_id", AttributeValue::S(run_id.to_string()))
        .update_expression("SET #f = :m")
        .condition_expression("attribute_not_exists(#f) OR #f <> :m")
        .expression_attribute_names("#f", field)
        .expression_attribute_values(":m", AttributeValue::S(message.to_string()))
        .send()
        .await
        .is_ok();
    if new {
        add_progress_note(state, team_id, run_id, message).await;
    }
    new
}

/// Write a conversation log to S3 for the agent log viewer: a new file per
/// call, so a later round of the same pass never replaces this one.
async fn write_conversation_log(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    pass_name: &str,
    log: &[serde_json::Value],
) {
    crate::agent::run_log::write(state, team_id, run_id, pass_name, None, log).await;
}

/// Check if a person ended the run from the dashboard (cancelled or closed
/// it). The error text is the one `cancelled by user` checks for. A run a
/// person moved to a machine before its coding started stops the same way
/// (`common::local_runs::move_run::MOVED`): the machine codes it.
async fn check_cancelled(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let result = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression("#s, move_ask, cloud_code_started_at")
        .expression_attribute_names("#s", "status")
        .send()
        .await?;

    if let Some(item) = result.item() {
        if let Some(status) = item.get("status").and_then(|v| v.as_s().ok()) {
            if common::run_status::ended_by_person(status) {
                return Err("Run cancelled by user".into());
            }
        }
        if moved_before_coding(item) {
            return Err(common::local_runs::move_run::MOVED.into());
        }
    }
    Ok(())
}

/// A move to a machine was asked and the cloud hasn't written any code.
fn moved_before_coding(item: &HashMap<String, AttributeValue>) -> bool {
    item.contains_key("move_ask") && !item.contains_key("cloud_code_started_at")
}

/// Check if the team has reached any of its monthly token limits (new
/// tokens, cache read, cache write, or the old single limit), each on its own.
/// Returns Some(reason) naming the limit reached, None if within every limit
/// or none is set.
pub(crate) async fn check_budget_exceeded(state: &WorkerState, team_id: &str) -> Option<String> {
    let limits =
        common::token_limits::load(&state.dynamo, &state.config.settings_table_name, team_id)
            .await
            .ok()?;
    if limits.is_empty() {
        return None; // No limit configured
    }
    let month = chrono::Utc::now().format("%Y-%m").to_string();
    // A failed usage read counts as no usage, as before.
    let totals = common::token_limits::load_month_usage(
        &state.dynamo,
        &state.config.analytics_table_name,
        team_id,
        &month,
    )
    .await
    .unwrap_or_default();
    limits.reached(&totals).map(|hit| budget_reason(&hit))
}

/// [`check_budget_exceeded`] for one run. A run a person's machine is doing
/// is never paused by it: the machine uses that person's Claude plan, and the
/// limit is on the cloud's tokens. A run whose code moved to the cloud is
/// held to it again.
async fn over_limit(state: &WorkerState, team_id: &str, run_id: &str) -> Option<String> {
    let reason = check_budget_exceeded(state, team_id).await?;
    let rec = local_run::tables(state).run_local(team_id, run_id).await;
    let plan_on = local_run::land::rec_text(state, team_id, run_id, "plan_on").await;
    if rec
        .ok()
        .flatten()
        .is_some_and(|r| on_a_machine(&r, &plan_on))
    {
        info!(
            run_id,
            team_id, "The token limit is reached; the run goes on, on a person's machine"
        );
        return None;
    }
    Some(reason)
}

/// The refusal for a run that a machine planned and the cloud is to code.
async fn limit_after_a_machines_plan(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
) -> Option<String> {
    let plan_on = local_run::land::rec_text(state, team_id, run_id, "plan_on").await;
    if plan_on != common::local_runs::api::plan_here::PlanOn::Mac.as_str() {
        return None;
    }
    check_budget_exceeded(state, team_id).await
}

/// Whether a person's machine is doing the run: it codes there, or its plan
/// was the last thing done and the cloud hasn't started its code. A run whose
/// code round moved, or was given back, is the cloud's.
fn on_a_machine(r: &common::local_runs::store::RunRecord, plan_on: &str) -> bool {
    use common::local_runs::api::machines::Executor;
    r.executor == Executor::Local
        || (plan_on == common::local_runs::api::plan_here::PlanOn::Mac.as_str()
            && r.kind == common::local_runs::api::run::RoundKind::Plan
            && r.cloud_code_started_at == 0
            && r.lease.epoch > 0)
}

/// The run failure reason for a reached limit, naming which one.
fn budget_reason(hit: &common::token_limits::LimitUse) -> String {
    use common::token_limits::LimitKind;
    match hit.kind {
        LimitKind::Legacy { .. } => format!(
            "Monthly token limit exceeded ({} / {} tokens). Increase your limit in Settings under Token Limit.",
            hit.used, hit.max
        ),
        kind => format!(
            "Monthly {label} limit exceeded ({} / {} {label}). Raise or clear that limit in Settings under Token Limit.",
            hit.used,
            hit.max,
            label = kind.label(),
        ),
    }
}

/// A separate test fix that ended without a pull request releases the pull
/// request it was blocking (see `e2e_attribution::fix_ended_without_pr`).
async fn release_blocked_pr(state: &WorkerState, msg: &TicketMessage) {
    if msg.ticket_id.starts_with(e2e_attribution::FIX_PREFIX) {
        e2e_attribution::fix_ended_without_pr(state, &msg.team_id, &msg.ticket_id).await;
    }
}

/// Ends the run for an error a pass raised (its text with its causes,
/// `run_fail::error_text`): read by the error classifier, the only ending
/// that is. A stop whose reason the pass knows goes through [`stop_run`].
pub(crate) async fn fail_run(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    error_msg: &str,
    usage: &TokenUsage,
    duration: u64,
) {
    end_with(
        state,
        msg,
        run_id,
        common::run_fail::Cause::Error(error_msg),
        usage,
        duration,
    )
    .await
}

/// Ends the run for a stop whose reason the pass knows, typed: `reason` is
/// its sentence for a person, `stop` what stopped it and what was tried.
/// Never read back by the error classifier.
pub(crate) async fn stop_run(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    reason: &str,
    stop: common::run_ending::Stopped,
    usage: &TokenUsage,
    duration: u64,
) {
    end_with(
        state,
        msg,
        run_id,
        common::run_fail::Cause::Stopped { reason, stop },
        usage,
        duration,
    )
    .await
}

/// The run waits on the team's usage limit (`run_recovery::usage_limit`):
/// the one ending every run at the limit takes, before its first pass or
/// when a round's model calls are refused.
pub(crate) async fn end_at_usage_limit(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    reason: &str,
    usage: &TokenUsage,
    duration: u64,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let needs = common::run_recovery::usage_limit(reason);
    end_with(
        state,
        msg,
        run_id,
        common::run_fail::Cause::NeedsYou {
            reason,
            needs: &needs,
        },
        usage,
        duration,
    )
    .await;
    Ok(())
}

async fn end_with(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    cause: common::run_fail::Cause<'_>,
    usage: &TokenUsage,
    duration: u64,
) {
    // A loop stopped (agents paused, or an approval nobody answered): the
    // run ends with that note instead of failing.
    if let Some(stop) = crate::agent::policy::claim_stop(run_id) {
        crate::agent::policy::end_run_for_stop(state, &msg.team_id, run_id, &stop).await;
        return;
    }
    let delta = usage.unrecorded();

    // The team's model provider refused its key or stayed busy (hosted,
    // while billing is enforced): the run pauses with the provider's words
    // and goes on by itself (`plan_wake`), never failing on the team's own
    // Anthropic account.
    let provider_wait = match &cause {
        common::run_fail::Cause::Error(e) => {
            plan_wake::provider_pause(state, &msg.team_id, run_id, e).await
        }
        _ => None,
    };
    let cause = match &provider_wait {
        Some(needs) => common::run_fail::Cause::NeedsYou {
            reason: cause.reason(),
            needs,
        },
        None => cause,
    };

    // Steps that stopped making progress after every try an update gives:
    // the end says so, and promises no further try.
    let spent = match &cause {
        common::run_fail::Cause::Error(e) => {
            let c = common::run_recovery::classify(e);
            recover::stall_spent(state, &msg.team_id, run_id, &c).await
        }
        _ => None,
    };
    let cause = match &spent {
        Some(why) => {
            own_problems::alert(state, &msg.team_id, run_id, "run_stalled", why).await;
            common::run_fail::Cause::Stopped {
                reason: why,
                stop: common::run_ending::Stopped {
                    reason: common::run_ending::Stop::Guard { why: why.clone() },
                    tried: common::run_ending::Tried::default(),
                },
            }
        }
        None => cause,
    };

    // The one failed-status write: reason, and the pass the record names.
    // A tooling failure (the run's own environment) also records its kind
    // and the exact command and error, for the run page.
    let mut extra = vec![("duration_s", attr_n(duration))];
    if let common::run_fail::Cause::Error(e) = &cause {
        extra.extend(stop_gate::tooling_fields(e));
    }
    let failure = common::run_fail::RunFailure {
        cause,
        pass: None,
        only_from: None,
        extra,
        add: usage_adds(&delta),
        alert: matches!(msg.source, TicketSource::Alert),
        task: matches!(msg.source, TicketSource::Task),
    };
    // The ending is decided once (`common::run_fail::update`): only an
    // error the self-heal sweep resumes is parked as `failed` with its
    // resume message; a typed stop is written as itself; a wait names what
    // a person does. The ticket hears the plain words, never the raw error.
    let decided = common::run_fail::update(run_id, &failure, "");
    let ended_as = decided.status;
    // A pause on the token limit is woken with its continuation too.
    let paused = match &failure.cause {
        common::run_fail::Cause::NeedsYou { needs, .. } => needs.pause.is_some(),
        common::run_fail::Cause::Error(e) => {
            common::run_recovery::classify(e).kind == common::run_recovery::Kind::TokenLimit
        }
        common::run_fail::Cause::Stopped { .. } => false,
    };
    // An error nobody classified is CoderHelm's own problem: an internal
    // alert for its maintainers (`own_problems`), and the run goes on by
    // itself; never a person's step.
    if let common::run_fail::Cause::Error(e) = &failure.cause {
        let c = common::run_recovery::classify(e);
        if c.kind == common::run_recovery::Kind::Unknown {
            own_problems::alert(state, &msg.team_id, run_id, "unclassified_error", &c.plain).await;
        } else if c.repair == Some(common::run_recovery::Repair::Stalled) {
            // Classified, and still CoderHelm's own: its steps stopped
            // making progress after the repair changed where it resumes.
            own_problems::alert(state, &msg.team_id, run_id, "run_stalled", &c.plain).await;
        }
    }
    if decided.resumable || paused {
        // The continuation the self-heal sweep sends: the same run, from
        // its checkpoint and its own plan.
        recover::keep_resume_message(state, msg, run_id).await;
    }
    match common::run_fail::fail_run(
        &state.dynamo,
        &state.config.runs_table_name,
        &msg.team_id,
        run_id,
        &failure,
    )
    .await
    {
        Ok(true) => {
            usage.mark_recorded(&delta);
            if ended_as == common::run_fail::STATUS {
                self::webhooks::emit_run(state, &msg.team_id, run_id, "failed").await;
            } else {
                self::webhooks::emit_run(state, &msg.team_id, run_id, "needs_input").await;
            }
            release_blocked_pr(state, msg).await
        }
        // Cancelled or merged meanwhile: nothing failed, so nothing to tell.
        Ok(false) => return,
        Err(e) => warn!(run_id, error = %e, "Could not mark the run failed"),
    }

    // Update analytics counters (include tokens so billing stays accurate)
    if ended_as == common::run_fail::STATUS {
        let month = chrono::Utc::now().format("%Y-%m").to_string();
        for period in &[month.as_str(), "ALL_TIME"] {
            let _ = state
                .dynamo
                .update_item()
                .table_name(&state.config.analytics_table_name)
                .key("team_id", attr_s(&msg.team_id))
                .key("period", attr_s(period))
                .update_expression("ADD failed :one")
                .expression_attribute_values(":one", attr_n(1))
                .send()
                .await;
        }
    }

    // Check token usage against limit and send warning if needed
    check_token_usage_warning(state, &msg.team_id, usage).await;

    notify_ticket_failed(state, msg, run_id, &decided.said, decided.waits.as_deref()).await;
}

/// Tells the ticket the run failed and why: a GitHub issue comment or a Jira
/// comment, with a link to the run. `waits`: said instead for a run that only
/// waits and goes on by itself.
async fn notify_ticket_failed(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    error_msg: &str,
    waits: Option<&str>,
) {
    // One live comment per ticket for the run: the failure rewrites the
    // run's earlier comment (saying what it said before), says what
    // happened in plain words, and gives the one next step for its cause.
    use common::conversation::{cause_of, failure_comment, waiting_comment, Say};
    let run_url = format!(
        "{}/runs/detail?id={run_id}",
        common::public_urls::app_url(&state.config.stage)
    );
    let say = |markdown: bool| match waits {
        // The same wait again changes nothing on the ticket.
        Some(words) => Say::status("run", waiting_comment(words, &run_url, markdown))
            .meaning(format!("waits {words}")),
        None => Say::status("run", failure_comment(error_msg, &run_url, markdown))
            .meaning(format!("failed {:?} {error_msg}", cause_of(error_msg))),
    };
    // Someone who asked since (a retry, "why did it stop?") is answered
    // with the recorded reason; with nobody asking, the status stands.
    let replier = conversation::Replier::new(state, &msg.team_id);
    let facts = common::reply_compose::Facts::default()
        .ticket(
            format!("{} {}", msg.ticket_id, msg.title)
                .trim()
                .to_string(),
            common::truncate_str(msg.body.trim(), 1_500).to_string(),
        )
        .link(&run_url);
    let facts = match waits {
        Some(words) => facts.state(format!("the run waits and goes on by itself: {words}")),
        None => facts
            .state("the run failed and stopped")
            .stopped(common::truncate_str(error_msg, 1_200))
            .decision(common::conversation::next_step(cause_of(error_msg))),
    };
    if matches!(msg.source, TicketSource::Github) && msg.issue_number > 0 {
        if let Ok(gh) = GitHubClient::new(
            &state.secrets.github_app_id,
            &state.secrets.github_private_key,
            msg.installation_id,
            &state.http,
        ) {
            if let Err(e) = Box::pin(conversation::reply_github(
                &replier,
                &gh,
                &msg.repo_owner,
                &msg.repo_name,
                msg.issue_number,
                say(true),
                &facts,
            ))
            .await
            {
                error!("Failed to comment on issue about run failure: {e}");
            }
        }
    } else if matches!(msg.source, TicketSource::Jira) && !msg.ticket_id.is_empty() {
        let (look, title) = match waits {
            Some(_) => ("status", "Waiting"),
            None => ("error", "Run failed"),
        };
        if let Err(e) = Box::pin(conversation::reply_jira(
            &replier,
            &msg.ticket_id,
            say(false),
            &facts,
            look,
            title,
        ))
        .await
        {
            error!("Failed to comment on Jira ticket about run failure: {e}");
        }
    }
}

/// Coding-agent instructions for repos with "Require tests" on: the agent writes
/// the tests the reviewer will look for, following the repo's own conventions.
pub(crate) const TESTS_REQUIRED_CODER_SECTION: &str = "\n\n## Tests are required in this repo\n\
Every change that adds or changes behavior must ship with tests in this same branch:\n\
- New behavior (a feature, endpoint, UI state, option, job): add tests that exercise it.\n\
- Changed or fixed behavior: update the existing tests that cover that code so they assert the \
new behavior. A bug fix gets a test that fails without the fix.\n\
- Shell scripts, CI steps and workflow helpers are behavior too: test the script itself with \
stub commands first on PATH (a fake `aws`, `gh` or `curl` that prints a fixture and records its \
arguments) and fixtures beside the test, then assert on its output, exit code and the recorded \
calls. Never hand such a test back as something only a person can run.\n\
- Follow the repo's own testing conventions exactly: framework, where tests live and how they're \
named, helpers and fixtures, how mocks are done, which command runs them. They are in AGENTS.md / \
CLAUDE.md and in nested ones next to the code (e.g. `e2e/CLAUDE.md`, a package's CLAUDE.md): read \
them with your tools BEFORE writing tests, then copy the pattern of the nearest existing test for \
the same code (search the test directories for the changed symbols or files).\n\
- If the repo documents end-to-end coverage rules (e.g. a test map or spec index that new flows \
must be added to), follow those too.\n\
- No tests needed for pure refactors with no behavior change, docs, comments, copy, styling, \
config values, dependency bumps or generated files.\n\
- Never weaken, skip, or delete an existing test to make it pass; fix the code, or update the \
test only when the behavior change is intended.\n";

/// Coding-agent instructions in every repository: a change a person sees in
/// the browser, in a repository with an end-to-end suite, carries a spec.
/// The rule is enforced in code (the Tests and scope check, the reviewer's
/// required finding and the ready decision, all from
/// `common::preview::e2e_need`); this tells the coder before it is asked.
pub(crate) const E2E_CODER_SECTION: &str = "\n\n## End-to-end tests for what a person sees\n\
When the change alters what a person sees or does in the browser (a page, a form, a message, a \
flow) and the repository has an end-to-end suite (a Playwright or Cypress config), write or update \
an end-to-end spec in that suite for the new behaviour, in this same branch. Follow the suite's own \
conventions: its folder, page objects and fixtures, tags and area labels, its test map, and the \
AGENTS.md / CLAUDE.md files next to it. The spec must fail without the change and pass with it; \
CoderHelm runs it on the pull request's preview. Unit tests alone don't cover a change a person sees. \
Assert what the person sees. Before writing or keeping selectors or reading JSON of a page another company \
serves (a payment form, a sign-in widget, a portal in a frame), probe it with `probe_page` (on the preview or \
the vendor's URL, with `clicks` that reach each state a branch of the spec reads); the record is committed for \
you, the pull request quotes it, and a write using test ids no probe saw is not made. A branch on the page's \
state (enabled or not, visible or not) that no run has taken is unverified, and the pull request says so.\n";

pub(crate) fn attr_s(val: &str) -> aws_sdk_dynamodb::types::AttributeValue {
    aws_sdk_dynamodb::types::AttributeValue::S(val.to_string())
}

pub(crate) fn attr_n(val: impl std::fmt::Display) -> aws_sdk_dynamodb::types::AttributeValue {
    aws_sdk_dynamodb::types::AttributeValue::N(val.to_string())
}

/// Adds the values a run write's token and cost fields name (`:ti`, `:to`,
/// `:crt`, `:cwt`, `:c`, `:uzero`). Those fields are always ADDed
/// (`tokens_in = if_not_exists(tokens_in, :uzero) + :ti`): an invocation
/// knows only its own calls, so a SET wiped what earlier ones recorded once
/// the checkpoint holding the running total expired. Mark the delta with
/// [`TokenUsage::mark_recorded`] once the write succeeds.
pub(crate) trait RunUsageValues {
    fn usage_values(self, d: &crate::models::UsageDelta) -> Self;
}

/// The values [`RunUsageValues::usage_values`] gives, by placeholder.
fn usage_value_pairs(
    d: &crate::models::UsageDelta,
) -> [(&'static str, aws_sdk_dynamodb::types::AttributeValue); 6] {
    [
        (":ti", attr_n(d.input_tokens)),
        (":to", attr_n(d.output_tokens)),
        (":crt", attr_n(d.cache_read_tokens)),
        (":cwt", attr_n(d.cache_write_tokens)),
        (":c", attr_n(format!("{:.6}", d.cost_usd))),
        (":uzero", attr_n(0)),
    ]
}

impl RunUsageValues
    for aws_sdk_dynamodb::operation::update_item::builders::UpdateItemFluentBuilder
{
    fn usage_values(self, d: &crate::models::UsageDelta) -> Self {
        usage_value_pairs(d)
            .into_iter()
            .fold(self, |b, (k, v)| b.expression_attribute_values(k, v))
    }
}

/// A status update takes them after its status write, like any value
/// (`common::run_ending::StatusUpdate`).
impl RunUsageValues for common::run_ending::StatusUpdate {
    fn usage_values(self, d: &crate::models::UsageDelta) -> Self {
        usage_value_pairs(d)
            .into_iter()
            .fold(self, |b, (k, v)| b.expression_attribute_values(k, v))
    }
}

/// The run record's token and cost fields for a failure: added, never set.
pub(crate) fn usage_adds(
    d: &crate::models::UsageDelta,
) -> Vec<(&'static str, aws_sdk_dynamodb::types::AttributeValue)> {
    vec![
        ("tokens_in", attr_n(d.input_tokens)),
        ("tokens_out", attr_n(d.output_tokens)),
        ("cache_read_tokens", attr_n(d.cache_read_tokens)),
        ("cache_write_tokens", attr_n(d.cache_write_tokens)),
        ("cost_usd", attr_n(format!("{:.6}", d.cost_usd))),
    ]
}

/// Takes the ticket lock the gateway takes before it starts a run (same
/// record), so a run started from the worker can't run twice. Fails
/// closed: a DynamoDB error is tried again, and one that stays never lets
/// the run start (`common::ticket_lock`).
pub(crate) async fn acquire_ticket_lock(
    state: &WorkerState,
    team_id: &str,
    ticket_id: &str,
) -> bool {
    common::ticket_lock::acquire_in_dynamo(
        &state.dynamo,
        &state.config.teams_table_name,
        team_id,
        ticket_id,
        "worker",
    )
    .await
    .acquired()
}

/// Release a ticket-level lock after a run completes (any terminal state).
pub(crate) async fn release_ticket_lock(state: &WorkerState, team_id: &str, ticket_id: &str) {
    let sk = format!("TICKET_LOCK#{ticket_id}");
    let _ = state
        .dynamo
        .delete_item()
        .table_name(&state.config.teams_table_name)
        .key("team_id", attr_s(team_id))
        .key("sk", attr_s(&sk))
        .send()
        .await;
}

/// Extend a ticket lock (e.g. when waiting for CI, extend to 30 min).
async fn extend_ticket_lock(state: &WorkerState, team_id: &str, ticket_id: &str, minutes: i64) {
    let sk = format!("TICKET_LOCK#{ticket_id}");
    let locked_until = (chrono::Utc::now() + chrono::Duration::minutes(minutes)).to_rfc3339();
    let now = chrono::Utc::now().to_rfc3339();
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.teams_table_name)
        .key("team_id", attr_s(team_id))
        .key("sk", attr_s(&sk))
        .update_expression("SET locked_until = :lu, updated_at = :t")
        .expression_attribute_values(":lu", attr_s(&locked_until))
        .expression_attribute_values(":t", attr_s(&now))
        .send()
        .await;
}

/// Look up the GitHub App installation_id from the team META record.
async fn lookup_team_installation_id(
    state: &WorkerState,
    team_id: &str,
) -> Result<u64, Box<dyn std::error::Error + Send + Sync>> {
    let result = state
        .dynamo
        .get_item()
        .table_name(&state.config.table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s("META"))
        .projection_expression("github_install_id")
        .send()
        .await?;

    result
        .item()
        .and_then(|i| i.get("github_install_id"))
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u64>().ok())
        .filter(|&id| id > 0)
        .ok_or_else(|| {
            format!(
                "GitHub App is not installed for this team. Install it from {}/settings/integrations/github/",
                common::public_urls::app_url_from_env()
            )
            .into()
        })
}

/// Post a comment on a Jira ticket via the Forge web trigger.
/// Whether `text` names the ticket key `key` (case-insensitive, as a whole
/// token: `ABC-12` isn't `ABC-123`).
fn mentions_ticket(text: &str, key: &str) -> bool {
    if key.is_empty() {
        return false;
    }
    let t = text.to_ascii_lowercase();
    let k = key.to_ascii_lowercase();
    let mut from = 0;
    while let Some(i) = t[from..].find(&k) {
        let at = from + i;
        let before = t[..at].chars().next_back();
        let after = t[at + k.len()..].chars().next();
        let edge = |c: Option<char>| c.is_none_or(|c| !c.is_ascii_alphanumeric());
        if edge(before) && edge(after) {
            return true;
        }
        from = at + k.len();
    }
    false
}

/// The team's git conventions (branch, commit and PR title templates). The
/// defaults when the team set none, the record can't be read, or the ticket
/// is CoderHelm's own E2E work, whose branches and titles the E2E loop reads
/// back by their fixed shape.
pub async fn load_git_conventions(
    state: &WorkerState,
    team_id: &str,
    ticket_id: &str,
) -> common::git_conventions::GitConventions {
    use common::git_conventions as gc;
    if is_internal_ticket(ticket_id) {
        return gc::GitConventions::default();
    }
    state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s(gc::SETTINGS_SK))
        .send()
        .await
        .ok()
        .and_then(|o| o.item.map(|i| gc::GitConventions::from_item(&i)))
        .unwrap_or_default()
}

/// CoderHelm's own E2E tickets (a fix for a failing test, a generated test,
/// the removal of a quarantined one).
fn is_internal_ticket(ticket_id: &str) -> bool {
    ticket_id.starts_with(e2e::FIX_TICKET_PREFIX)
        || ticket_id.starts_with(e2e::GEN_TICKET_PREFIX)
        || ticket_id.starts_with(e2e::REMOVE_TICKET_PREFIX)
}

/// The template tokens for this run's ticket. `{ticket}` is written the way
/// the PR title always wrote it (`#42` for a GitHub issue).
pub fn ticket_tokens(msg: &TicketMessage) -> common::git_conventions::Tokens {
    let reference = match msg.source {
        TicketSource::Github if msg.issue_number > 0 => format!("#{}", msg.issue_number),
        _ => msg.ticket_id.clone(),
    };
    common::git_conventions::Tokens::new(&reference, &msg.ticket_id, &msg.title)
}

/// The branch this run works on in `owner/name`. A pull request already open
/// for the ticket keeps its branch whatever the pattern is now: first the
/// team's pattern and the default, then any open pull request CoderHelm
/// opened for the ticket (an earlier pattern, an earlier title's slug). Only
/// when there is none is a new branch named from the team's pattern.
/// `suffix` is a multi-repo run's repository name. A new branch whose name
/// a teammate's work already holds (their commits, no open pull request)
/// is never touched and never stops the run: the run takes the next free
/// `<branch>-N` instead, and says so once (`LeftBranch`). `base` is the
/// branch the run starts from (the repository's default when empty).
#[allow(clippy::too_many_arguments)]
async fn resolve_run_branch(
    github: &GitHubClient,
    owner: &str,
    name: &str,
    ticket_id: &str,
    conventions: &common::git_conventions::GitConventions,
    tokens: &common::git_conventions::Tokens,
    suffix: &str,
    base: &str,
    attempt: Option<&common::two_attempts::Link>,
) -> (String, Option<crate::clients::github::LeftBranch>) {
    // One of two attempts has its own branch (`-a2` for the second) and
    // never takes over the other's open pull request.
    let suffix = common::two_attempts::suffix_for(attempt, suffix);
    let candidates = conventions.branch_candidates(tokens, &suffix);
    for c in &candidates {
        if let Ok(Some(_)) = github.find_open_pr_for_branch(owner, name, c).await {
            return (c.clone(), None);
        }
    }
    if attempt.is_none() {
        if let Ok(prs) = github.list_open_pulls(owner, name).await {
            if let Some(b) = own_pr_branch_for_ticket(&prs, ticket_id) {
                return (b, None);
            }
        }
    }
    let branch = candidates[0].clone();
    match github
        .branch_clear_of_others(owner, name, &branch, base)
        .await
    {
        Ok(Some(left)) => (left.used.clone(), Some(left)),
        Ok(None) => (branch, None),
        Err(e) => {
            // The branch start reads it again and never resets a person's
            // commits.
            warn!(branch = %branch, error = %e, "Couldn't read whose work the branch holds");
            (branch, None)
        }
    }
}

/// A branch with nothing on it for a person who takes over a run that is
/// still planned, and so starts from the base: the one the run would code on,
/// or the next free name beside it. `None` when the run goes on somewhere
/// else than on a branch it is given back with ([`kept_work::find`]).
pub(crate) async fn unused_branch(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
) -> Option<String> {
    let codes_on = read_checkpoint(state, &msg.team_id, run_id).await.ok()?;
    if msg.attempt.is_some()
        || common::security_fixes::is_ticket(&msg.ticket_id)
        || codes_on.is_some_and(|(_, b, _)| !b.is_empty())
    {
        return None;
    }
    let conventions = load_git_conventions(state, &msg.team_id, &msg.ticket_id).await;
    let (owner, name) = (&msg.repo_owner, &msg.repo_name);
    let (branch, _) = resolve_run_branch(
        github,
        owner,
        name,
        &msg.ticket_id,
        &conventions,
        &ticket_tokens(msg),
        "",
        &msg.base_branch,
        None,
    )
    .await;
    if !github.ref_exists(owner, name, &branch).await.ok()? {
        return Some(branch);
    }
    // An open pull request is where the run goes on.
    let open = github.find_open_pr_for_branch(owner, name, &branch).await;
    if open.ok()?.is_some() {
        return None;
    }
    for n in 2..=crate::clients::github::MAX_ALTERNATE_BRANCH {
        let next = format!("{branch}-{n}");
        if !github.ref_exists(owner, name, &next).await.ok()? {
            return Some(next);
        }
    }
    None
}

/// Says once, on the run page and the ticket, that a teammate's branch was
/// left as it is and which branch the run works on. Not a hand-off and not
/// a failure: the run goes on.
async fn say_left_branch(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    left: &crate::clients::github::LeftBranch,
) {
    let line = left.line();
    info!(run_id, left = %left.left, used = %left.used, "A teammate's branch was left as it is");
    add_progress_note(state, &msg.team_id, run_id, &line).await;
    post_ticket_notice(
        state,
        msg,
        run_id,
        github,
        &format!("branch_left:{}", left.left),
        &line,
        &line,
        "Branch left as it is",
        &[],
    )
    .await;
}

/// The branch of an open pull request CoderHelm opened (its author is the
/// app) that names the ticket in its branch or title.
fn own_pr_branch_for_ticket(prs: &serde_json::Value, ticket_id: &str) -> Option<String> {
    prs.as_array()?.iter().find_map(|p| {
        let head = p["head"]["ref"].as_str().unwrap_or("");
        let title = p["title"].as_str().unwrap_or("");
        let author = p["user"]["login"].as_str().unwrap_or("");
        (is_own_login(author)
            && !head.is_empty()
            && (mentions_ticket(head, ticket_id) || mentions_ticket(title, ticket_id)))
        .then(|| head.to_string())
    })
}

/// Closes CoderHelm's own open pull requests for this ticket in repositories
/// the plan no longer changes, each with a note naming where the change is
/// now. A PR in a repository the run still changes is never closed: the
/// re-run continues on it.
async fn supersede_moved_prs(
    state: &WorkerState,
    provider: &crate::agent::provider::ModelProvider,
    github: &GitHubClient,
    history: &ticket_history::TicketHistory,
    repos: &[String],
    now_at: &str,
) {
    for p in history.own_open_prs_elsewhere(repos) {
        let note = format!(
            "Superseded by {now_at}: the plan for this ticket now changes {} instead of `{}`, \
             so this pull request is closed. Its branch `{}` is kept.",
            repos
                .iter()
                .map(|r| format!("`{r}`"))
                .collect::<Vec<_>>()
                .join(", "),
            p.repo,
            p.branch
        );
        if let Err(e) = close_own_pr(state, provider, github, p, &note).await {
            warn!(repo = %p.repo, pr = p.number, why = %e, "Superseded PR left open");
        }
    }
}

/// The agent-permission check for CoderHelm closing its own pull request
/// `number` in `repo` (`close_pull_request`, a write). Never waits on a
/// card: a close the gate refuses or asks about leaves the pull request
/// open, and `Err` says why.
pub(crate) async fn may_close_own_pr(
    state: &WorkerState,
    provider: &crate::agent::provider::ModelProvider,
    repo: &str,
    number: u64,
) -> Result<(), String> {
    use common::agent_policy::{Agent, Outcome, Request, Wait};
    if let Some(why) = pr_holder::person_on(state, &provider.scope.team, repo, number).await {
        return Err(why);
    }
    let ctx = provider.scope.ctx(Agent::Coder).repo(repo);
    let gate = crate::agent::policy::gate(state, ctx, None).with_wait(Wait::Return);
    let args = serde_json::json!({ "repo": repo, "number": number });
    match gate
        .check(Request {
            tool: "close_pull_request",
            args: &args,
            why: "close CoderHelm's own pull request for this ticket that the work left",
        })
        .await
    {
        Outcome::Run { .. } => Ok(()),
        Outcome::Refused { message, .. } | Outcome::Pending { message, .. } => Err(message),
        Outcome::Stop(stop) => {
            crate::agent::policy::record_stop(&stop);
            Err("agents are stopped".into())
        }
    }
}

/// Closes CoderHelm's own pull request `p`, after the agent-permission
/// check, with `note` posted first (once: the note has its own slot on the
/// pull request). A note that can't be posted leaves it open. The branch is
/// kept.
pub(crate) async fn close_own_pr(
    state: &WorkerState,
    provider: &crate::agent::provider::ModelProvider,
    github: &GitHubClient,
    p: &ticket_history::EarlierPr,
    note: &str,
) -> Result<(), String> {
    let Some((owner, name)) = p.repo.split_once('/') else {
        return Err(format!("`{}` is not owner/name", p.repo));
    };
    may_close_own_pr(state, provider, &p.repo, p.number).await?;
    crate::passes::conversation::github(
        github,
        owner,
        name,
        p.number,
        common::conversation::Say::note("superseded", note),
    )
    .await
    .map_err(|e| format!("could not post the note: {e}"))?;
    github
        .close_pull_request(owner, name, p.number)
        .await
        .map(|_| ())
        .map_err(|e| format!("could not close it: {e}"))
}

/// A person's Retry of a run that worked in another repo than the one the
/// ticket names (`repo_pick::RetryStart::StartOver`): CoderHelm's own pull
/// requests that run left open there are closed, each with a short note
/// naming the ticket's repo. Recorded closed in `history`, so the run's later
/// supersede step never notes or closes them again. Returns what the run
/// page says.
async fn close_left_repo_prs(
    state: &WorkerState,
    provider: &crate::agent::provider::ModelProvider,
    github: &GitHubClient,
    history: &mut ticket_history::TicketHistory,
    retried: &str,
    left: &str,
    named: &str,
) -> Vec<String> {
    let mut said = Vec::new();
    for p in history.own_open_prs_of_run(retried, left) {
        let note = repo_pick::left_repo_note(named, &p.repo, &p.branch);
        match close_own_pr(state, provider, github, &p, &note).await {
            Ok(()) => {
                history.mark_closed(&p.repo, p.number);
                said.push(format!(
                    "Closed my pull request #{} in {}: the ticket names {named}",
                    p.number, p.repo
                ));
            }
            Err(why) => {
                warn!(repo = %p.repo, pr = p.number, why = %why, "Left the earlier run's PR open");
                said.push(format!(
                    "Left my pull request #{} in {} open: {why}",
                    p.number, p.repo
                ));
            }
        }
    }
    said
}

/// Whether a GitHub login is CoderHelm's app (it opens CoderHelm's PRs).
pub fn is_own_login(login: &str) -> bool {
    login.to_ascii_lowercase().contains("coderhelm")
}

/// An open pull request in `owner/name` that already names the ticket (in
/// its title, branch or description), other than the one on `own_branch`.
/// A failed lookup finds none.
async fn open_pr_for_ticket(
    github: &GitHubClient,
    owner: &str,
    name: &str,
    ticket: &str,
    own_branch: &str,
    siblings: &[String],
) -> Option<open_pr_choice::OtherPr> {
    let prs = github.list_open_pulls(owner, name).await.ok()?;
    let repo = format!("{owner}/{name}");
    prs.as_array()?.iter().find_map(|p| {
        let head = p["head"]["ref"].as_str().unwrap_or("");
        let title = p["title"].as_str().unwrap_or("");
        let body = p["body"].as_str().unwrap_or("");
        (head != own_branch
            && !siblings.iter().any(|s| s == head)
            && (mentions_ticket(title, ticket)
                || mentions_ticket(head, ticket)
                || mentions_ticket(body, ticket)))
        .then(|| open_pr_choice::OtherPr {
            repo: repo.clone(),
            number: p["number"].as_u64().unwrap_or(0),
            title: title.to_string(),
            author: p["user"]["login"].as_str().unwrap_or("").to_string(),
            head: head.to_string(),
            same_repo: p["head"]["repo"]["full_name"]
                .as_str()
                .is_some_and(|f| f.eq_ignore_ascii_case(&repo)),
        })
    })
}

/// The number of an open pull request in `prs` that names the ticket and
/// isn't on one of the run's own branches (`own_branch`, or that name with a
/// repository's suffix).
pub(crate) fn naming_pr(prs: &serde_json::Value, ticket: &str, own_branch: &str) -> Option<u64> {
    prs.as_array()?.iter().find_map(|p| {
        let text = |v: &serde_json::Value| v.as_str().unwrap_or("").to_string();
        let head = text(&p["head"]["ref"]);
        let own = !own_branch.is_empty() && head.starts_with(own_branch);
        (!own
            && [&head, &text(&p["title"]), &text(&p["body"])]
                .iter()
                .any(|t| mentions_ticket(t, ticket)))
        .then(|| p["number"].as_u64())
        .flatten()
    })
}

/// Both attempts' branch names for a ticket: neither is another run's
/// duplicate pull request.
fn two_attempts_heads(
    conventions: &common::git_conventions::GitConventions,
    tokens: &common::git_conventions::Tokens,
    suffix: &str,
) -> Vec<String> {
    common::two_attempts::pair_branches(conventions, tokens, suffix).to_vec()
}

/// What the existing-work check looks for from a failing-test run's
/// evidence: the failing tests' names, their spec files, and the error.
fn existing_work_inputs(ev: Option<&test_fix::Evidence>) -> (Vec<String>, Vec<String>, String) {
    let Some(ev) = ev else {
        return (Vec::new(), Vec::new(), String::new());
    };
    let mut tests: Vec<String> = ev.read.tests.clone();
    let mut specs: Vec<String> = ev.spec_files.clone();
    for f in &ev.failures {
        if !f.test.is_empty() && !tests.contains(&f.test) {
            tests.push(f.test.clone());
        }
        if !f.file.is_empty() && !specs.contains(&f.file) {
            specs.push(f.file.clone());
        }
    }
    // A name that is a file is a spec file, not a title.
    let (files, names): (Vec<String>, Vec<String>) =
        tests.into_iter().partition(|t| looks_like_path(t));
    for f in files {
        if !specs.contains(&f) {
            specs.push(f);
        }
    }
    (names, specs, ev.observed_error().unwrap_or("").to_string())
}

fn looks_like_path(t: &str) -> bool {
    !t.contains(' ') && t.contains('.') && t.contains('/')
}

/// A pull request's address on GitHub.
fn pr_url_of(repo: &str, number: u64) -> String {
    format!("https://github.com/{repo}/pull/{number}")
}

/// CoderHelm's own pull requests for the ticket in this repository, from
/// its earlier runs: never "existing work" for itself.
fn own_pr_numbers(history: &ticket_history::TicketHistory, owner: &str, name: &str) -> Vec<u64> {
    let repo = format!("{owner}/{name}");
    history
        .runs
        .iter()
        .filter(|r| r.pr_number > 0 && (r.repo.is_empty() || r.repo.eq_ignore_ascii_case(&repo)))
        .map(|r| r.pr_number)
        .collect()
}

/// The covered decision a retry keeps (see
/// `common::stop_rules::covering::on_retry`): the latest earlier run on the
/// ticket ended as covered, its pull request is still open, and no person
/// wrote on the ticket since (no direction with the retry, no unread ticket
/// comment).
async fn covered_retry(
    state: &WorkerState,
    msg: &TicketMessage,
    github: &GitHubClient,
    history: &ticket_history::TicketHistory,
) -> Option<common::stop_rules::covering::Record> {
    use common::stop_rules::covering::{on_retry, Retry};
    let last = history.runs.iter().rev().find(|r| {
        matches!(
            r.status.as_str(),
            common::run_status::COVERED_BY_PR | "failed" | "completed" | "needs_input"
        )
    })?;
    let earlier = last.covered_by.as_ref()?;
    let (owner, repo) = earlier.repo.split_once('/')?;
    let still_open = github
        .get_pull_request(owner, repo, earlier.number)
        .await
        .ok()
        .is_some_and(|v| v["state"].as_str() == Some("open"));
    let unread = {
        use common::ticket_comments::Store;
        let store = common::ticket_comments::Dynamo {
            client: &state.dynamo,
            table: &state.config.settings_table_name,
        };
        store
            .of_ticket(&msg.team_id, &msg.ticket_id)
            .await
            .map(|c| !common::ticket_comments::open(c).is_empty())
            .unwrap_or(false)
    };
    let person_spoke = msg.person_direction.is_some() || unread;
    match on_retry(Some(earlier), still_open, person_spoke) {
        Retry::Same(r) => Some(*r),
        Retry::Decide => None,
    }
}

/// Pull requests a person already decided about on the ticket (work on it,
/// or open CoderHelm's own), as `owner/name#n`.
fn decided_prs(history: &ticket_history::TicketHistory) -> Vec<String> {
    history
        .decisions
        .iter()
        .filter(|d| d.kind == common::ticket_state::KIND_OPEN_PR)
        .map(|d| d.subject.clone())
        .collect()
}

/// The repo a Jira ticket's work already lives in, among the `enabled`
/// repos, with why: CoderHelm's own pull request for the ticket (merged or
/// open, from the ticket's history), else an open pull request in exactly
/// one enabled repo that names the ticket (a linked PR). None when neither
/// settles it; the usual pick runs then.
async fn repo_of_ticket_pr(
    history: &ticket_history::TicketHistory,
    enabled: &[String],
    github: &GitHubClient,
    ticket_id: &str,
) -> Option<(String, String)> {
    if let Some((repo, pr, state)) = repo_pick::repo_of_own_pr(&history.runs, enabled) {
        return Some((repo, repo_pick::ticket_pr_why(pr, state, true)));
    }
    // Bounded like the picker's code search: one list call per repo.
    if ticket_id.is_empty() || enabled.len() > 10 {
        return None;
    }
    let mut found: Vec<(String, u64)> = Vec::new();
    for r in enabled {
        let Some((owner, name)) = r.split_once('/') else {
            continue;
        };
        if let Some(pr) = open_pr_for_ticket(github, owner, name, ticket_id, "", &[]).await {
            found.push((r.clone(), pr.number));
        }
    }
    match found.as_slice() {
        [(repo, number)] => Some((
            repo.clone(),
            repo_pick::ticket_pr_why(*number, "open", false),
        )),
        _ => None,
    }
}

/// Stops a run because a pull request for its ticket is already open and
/// nobody has said what to do about it: posts the notice on the ticket
/// (once: a notice already posted and not answered is linked, never
/// repeated) and leaves the choice on the run page as a question.
#[allow(clippy::too_many_arguments)]
async fn stop_for_open_pr(
    state: &WorkerState,
    msg: &TicketMessage,
    github: &GitHubClient,
    run_id: &str,
    usage: &mut TokenUsage,
    start: &std::time::Instant,
    pr: &open_pr_choice::OtherPr,
) -> bool {
    let Some(judged) = judge_open_pr(state, msg, run_id, usage, pr).await else {
        return false;
    };
    ask_about_open_pr(state, msg, github, run_id, usage, start, pr, &judged).await;
    true
}

/// A pull request someone else has open in one of the plan's repositories,
/// that a person hasn't said what to do about.
struct AskedPr {
    pr: open_pr_choice::OtherPr,
    /// The stop judge's decision to ask; `None` when an earlier step of the
    /// run made it.
    judged: Option<stop_judge::Judged>,
}

/// Whether the pull request `pr` is a question for a person: the stop
/// judge's decision, or `None` when CoderHelm opens its own beside it.
async fn judge_open_pr(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    usage: &mut TokenUsage,
    pr: &open_pr_choice::OtherPr,
) -> Option<stop_judge::Judged> {
    let note = open_pr_choice::notice_text(&msg.ticket_id, pr);
    info!(
        run_id,
        repo = %pr.repo,
        pr = pr.number,
        "Open pull request for the ticket exists — not opening another"
    );
    add_progress_note(state, &msg.team_id, run_id, &note).await;
    let question = open_pr_choice::notice_question(pr);
    // Opening CoderHelm's own draft beside it is reversible and leaves the
    // other pull request as it is: the stop judge decides whether this is a
    // question only a person can answer.
    let mut picture =
        stop_judge::ask_picture("open_pr", &note, msg, std::slice::from_ref(&question));
    picture.related = vec![stop_judge::Related {
        ticket: msg.ticket_id.clone(),
        summary: pr.title.clone(),
        pr: format!("{}#{}", pr.repo, pr.number),
        pr_state: "open".into(),
    }];
    let judged = stop_judge::decide_for_team(
        state,
        usage,
        &msg.team_id,
        &stop_judge::run_subject(run_id),
        "",
        picture,
    )
    .await;
    if judged.proceeds() {
        add_progress_note(
            state,
            &msg.team_id,
            run_id,
            &format!(
                "Opening my own pull request beside #{} instead of asking: {}",
                pr.number,
                judged.assumption().unwrap_or("")
            ),
        )
        .await;
        return None;
    }
    Some(judged)
}

/// Asks about `pr` on the ticket and the run page, and leaves the run
/// waiting for the answer.
#[allow(clippy::too_many_arguments)]
async fn ask_about_open_pr(
    state: &WorkerState,
    msg: &TicketMessage,
    github: &GitHubClient,
    run_id: &str,
    usage: &mut TokenUsage,
    start: &std::time::Instant,
    pr: &open_pr_choice::OtherPr,
    judged: &stop_judge::Judged,
) {
    let note = open_pr_choice::notice_text(&msg.ticket_id, pr);
    let question = open_pr_choice::notice_question(pr);
    let question = stop_judge::questions_for(judged, std::slice::from_ref(&question))
        .into_iter()
        .next()
        .unwrap_or(question);
    ask_on_ticket_keyed(
        state,
        msg,
        run_id,
        github,
        std::slice::from_ref(&question),
        &note,
        &note,
        "A pull request is already open",
        &pr.key(),
        judged,
    )
    .await;
    let wait = wait_on_ticket(msg, std::slice::from_ref(&question), &note);
    mark_run_needs_input(
        state,
        msg,
        run_id,
        usage,
        start,
        &[],
        &wait,
        judged,
        supervisor::HumanOnly::HeldByAnother,
    )
    .await;
}

/// Posts a run's questions on the ticket it came from (`github_body` on a
/// GitHub issue, `jira_body` under `jira_title` on a Jira ticket) and keeps
/// them on the run with the comment's address, so the run page lists them
/// and takes answers. Best effort: a comment that fails is logged, and the
/// questions are kept anyway.
#[allow(clippy::too_many_arguments)]
async fn ask_on_ticket(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    questions: &[common::run_questions::Question],
    github_body: &str,
    jira_body: &str,
    jira_title: &str,
    judged: &stop_judge::Judged,
) {
    ask_on_ticket_keyed(
        state,
        msg,
        run_id,
        github,
        questions,
        github_body,
        jira_body,
        jira_title,
        "",
        judged,
    )
    .await;
}

/// Says in a comment of its own that a plan waits for a yes: a tracker tells
/// nobody when an earlier comment is rewritten or left as it is. Best effort.
async fn say_plan_is_ready(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
) {
    use crate::passes::conversation;
    let replier = conversation::Replier::new(state, &msg.team_id);
    let facts = common::reply_compose::Facts::default().as_written();
    let on_github = matches!(msg.source, TicketSource::Github);
    let at = if on_github {
        common::start_work::find_the_issues_run()
    } else {
        common::start_work::run_url(run_id)
    };
    let line = format!("The plan is ready for your OK on the run's page: {at}");
    let say = common::conversation::Say::reply_all(&format!("plan-ready-{run_id}"), line);
    let said = if on_github {
        let (owner, name) = (&msg.repo_owner, &msg.repo_name);
        let number = msg.issue_number;
        conversation::reply_github(&replier, github, owner, name, number, say, &facts)
            .await
            .map(|_| ())
    } else {
        let title = "Plan ready for your OK";
        conversation::reply_jira(&replier, &msg.ticket_id, say, &facts, "info", title)
            .await
            .map(|_| ())
    };
    if let Err(e) = said {
        warn!(run_id, error = %e, "Could not say on the ticket that the new plan is ready");
    }
}

/// [`ask_on_ticket`], for a notice about `key` (a decision key, or empty):
/// one already posted with the same text, or about the same key and not
/// decided since, is linked instead of posted again. `true` when the
/// ticket got no new comment for it: CoderHelm's earlier one was rewritten, or
/// already said the same.
#[allow(clippy::too_many_arguments)]
async fn ask_on_ticket_keyed(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    questions: &[common::run_questions::Question],
    github_body: &str,
    jira_body: &str,
    jira_title: &str,
    key: &str,
    judged: &stop_judge::Judged,
) -> bool {
    stop_judge::keep_ask_deadline(state, &msg.team_id, run_id, judged).await;
    let text_hash = common::sha256_hex(&[
        &questions
            .iter()
            .map(|q| q.question.as_str())
            .collect::<Vec<_>>()
            .join("\n"),
        key,
    ]);
    let rec = open_pr_choice::load_record(state, &msg.team_id, &msg.ticket_id).await;
    let decided = common::ticket_state::decision_on(&rec.decisions, key).is_some();
    if let Some(earlier) =
        common::ticket_state::posted_before(&rec.notices, key, &text_hash, decided)
    {
        info!(
            run_id,
            key, "Same notice posted before — linking it instead of posting again"
        );
        add_progress_note(
            state,
            &msg.team_id,
            run_id,
            &if earlier.url.is_empty() {
                "Still waiting on the answer to my earlier comment on the ticket.".to_string()
            } else {
                format!(
                    "Still waiting on the answer to my earlier comment: {}",
                    earlier.url
                )
            },
        )
        .await;
        let url = (!earlier.url.is_empty()).then(|| earlier.url.clone());
        record_questions(state, &msg.team_id, run_id, questions, url, judged).await;
        return false;
    }
    let mut comment_url = None;
    let mut posted = false;
    let mut unheard = false;
    if matches!(msg.source, TicketSource::Github) && msg.issue_number > 0 {
        match crate::passes::conversation::github(
            github,
            &msg.repo_owner,
            &msg.repo_name,
            msg.issue_number,
            common::conversation::Say::status("questions", github_body),
        )
        .await
        {
            Ok(c) => {
                posted = true;
                unheard = c["spoke"] != "posted";
                comment_url = c["html_url"]
                    .as_str()
                    .filter(|u| !u.is_empty())
                    .map(str::to_string)
            }
            Err(e) => warn!(run_id, error = %e, "Could not post the run's questions on the issue"),
        }
    } else if matches!(msg.source, TicketSource::Jira) && !msg.ticket_id.is_empty() {
        match crate::passes::conversation::jira(
            state,
            &msg.team_id,
            &msg.ticket_id,
            common::conversation::Say::status("questions", jira_body),
            "clarification",
            jira_title,
        )
        .await
        {
            Ok((spoke, link)) => {
                posted = true;
                unheard = !matches!(spoke, common::conversation::Spoke::Posted(_));
                comment_url = link
            }
            Err(e) => warn!(run_id, error = %e, "Could not post the run's questions on the ticket"),
        }
    }
    if posted && !questions.is_empty() {
        open_pr_choice::record_notice(
            state,
            &msg.team_id,
            &msg.ticket_id,
            common::ticket_state::Notice {
                key: key.to_string(),
                text_hash,
                url: comment_url.clone().unwrap_or_default(),
                at: chrono::Utc::now().to_rfc3339(),
                comment_id: 0,
            },
        )
        .await;
    }
    record_questions(state, &msg.team_id, run_id, questions, comment_url, judged).await;
    unheard
}

/// What a run asks when it wrote no change and the ticket names no other
/// repository: the files, and the behaviour or values.
fn empty_change_questions() -> Vec<common::run_questions::Question> {
    let why = "I ran but made no file changes. If the ticket already says this, Retry: it is \
               usually a one-off miss.";
    vec![
        common::run_questions::Question {
            id: "q1".to_string(),
            question: "Which files or components should change?".to_string(),
            why: why.to_string(),
            suggestions: Vec::new(),
            decision: String::new(),
            evidence: Vec::new(),
            ..Default::default()
        },
        common::run_questions::Question {
            id: "q2".to_string(),
            question: "What should happen instead: the expected behaviour, or the exact values or \
                       text to use?"
                .to_string(),
            why: "Without it I can't tell what the finished change looks like.".to_string(),
            suggestions: Vec::new(),
            decision: String::new(),
            evidence: Vec::new(),
            ..Default::default()
        },
    ]
}

/// What a run asks when it stops without a fix: the plan's own questions
/// not answered already and fit to ask, else one concrete question with the
/// options the run considered (see `fix_location::person_questions`). Never
/// an open "where does the fix belong".
fn unknown_fix_questions(
    decision: &fix_location::FixDecision,
    answers: &[common::run_questions::Answer],
    tasks: &str,
) -> Vec<common::run_questions::Question> {
    fix_location::person_questions(decision, answers, tasks)
}

/// Keeps what a run asked on its record (see `common::run_questions`).
async fn record_questions(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    questions: &[common::run_questions::Question],
    comment_url: Option<String>,
    _judged: &stop_judge::Judged,
) {
    if questions.is_empty() {
        return;
    }
    let asked = common::run_questions::Asked {
        questions: questions.to_vec(),
        asked_at: chrono::Utc::now().to_rfc3339(),
        comment_url,
    };
    let Ok(json) = serde_json::to_string(&asked) else {
        return;
    };
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET #q = :q")
        .expression_attribute_names("#q", common::run_questions::FIELD_QUESTIONS)
        .expression_attribute_values(":q", attr_s(&json))
        .send()
        .await
    {
        warn!(run_id, error = %e, "Could not keep the run's questions on its record");
    }
}

/// Whether the planner itself settled where the fix goes, left nothing open
/// and wrote code tasks for it. A location CoderHelm worked out from the
/// tasks, because the plan carried no decision that reads, isn't one.
fn fix_is_decided(plan: &plan::PlanResult) -> bool {
    let none = |lines: &[String]| lines.iter().all(|l| l.trim().is_empty());
    plan.fix.as_ref().is_some_and(|d| {
        d.planner_failure.trim().is_empty()
            && none(&d.open_gaps)
            && none(&d.questions)
            && d.effective_location() != fix_location::FixLocation::Unknown
    }) && fix_location::plans_code(&plan.tasks)
}

/// The plan as the stop judge reads it: where the fix goes and why, what is
/// still open, the tasks and the design.
fn plan_in_short(plan: &plan::PlanResult) -> String {
    let mut s = String::new();
    if let Some(d) = &plan.fix {
        s.push_str(&format!(
            "Where the fix goes: {}\nCause: {}\n",
            d.effective_location().as_str(),
            stop_judge::cut(&d.cause, 600)
        ));
        for (head, lines) in [
            ("Looked up", &d.evidence.looked_up),
            ("Still open", &d.open_gaps),
            ("Question for a person", &d.questions),
        ] {
            for l in lines.iter().take(6) {
                s.push_str(&format!("{head}: {}\n", stop_judge::cut(l, 200)));
            }
            if lines.len() > 6 {
                s.push_str(&format!("{head}: {} more, not shown\n", lines.len() - 6));
            }
        }
    }
    s.push_str(&format!(
        "\nTasks:\n{}\n\nDesign:\n{}",
        stop_judge::cut(&plan.tasks, 2200),
        stop_judge::cut(&plan.design, 1200)
    ));
    s
}

/// The plan's `CLARIFICATION_NEEDED:` for the AWS reads it was refused,
/// unless a person already answered that question (the export instead).
fn plan_aws_ask(
    needs: &[common::aws_access::Need],
    answers: &[common::run_questions::Answer],
) -> Option<String> {
    let g = common::aws_access::Grant::of(needs)?;
    let question = g.question();
    if answers
        .iter()
        .any(|a| a.question.trim() == question.trim() && !a.answer.trim().is_empty())
    {
        return None;
    }
    Some(format!(
        "CLARIFICATION_NEEDED:\n- question: {question}\n- why: {}",
        g.refused().join("; ")
    ))
}

/// The questions a plan's `CLARIFICATION_NEEDED:` text asks, less those
/// people answered already. When it asks only answered ones, one question
/// says the answers didn't settle it.
fn clarification_questions(
    detail: &str,
    answers: &[common::run_questions::Answer],
) -> Vec<common::run_questions::Question> {
    let asked = common::run_questions::parse(detail);
    let left = common::run_questions::unanswered(asked.clone(), answers);
    if !left.is_empty() || asked.is_empty() {
        return left;
    }
    vec![common::run_questions::Question {
        id: "q1".to_string(),
        question:
            "The answers so far didn't settle it. What else should I know to make this change?"
                .to_string(),
        why: common::truncate_str(
            &detail.split_whitespace().collect::<Vec<_>>().join(" "),
            600,
        )
        .to_string(),
        suggestions: Vec::new(),
        decision: String::new(),
        evidence: Vec::new(),
        ..Default::default()
    }]
}

/// Check if there is already an active run for this ticket. "Active" means
/// running, queued, or awaiting_ci — an awaiting_ci run owns its branch/PR
/// (the resume loop is mid-flight on it), so a fresh run starting then would
/// force-reset that branch out from under it.
///
/// Uses the ticket-index GSI. The old status-index version applied Limit(1)
/// before its ticket filter, so any OTHER ticket's running run made this
/// ticket look idle — the guard silently never worked for busy teams.
async fn run_already_on(state: &WorkerState, msg: &TicketMessage, me: &str) -> Option<String> {
    let result = state
        .dynamo
        .query()
        .table_name(&state.config.runs_table_name)
        .index_name("ticket-index")
        .key_condition_expression("team_id = :tid AND ticket_id = :ticket")
        .expression_attribute_values(":tid", attr_s(&msg.team_id))
        .expression_attribute_values(":ticket", attr_s(&msg.ticket_id))
        .send()
        .await;

    match result {
        Ok(out) => out.items().iter().find_map(|item| {
            let id = item.get("run_id").and_then(|v| v.as_s().ok())?;
            let status = item
                .get("status")
                .and_then(|v| v.as_s().ok())
                .map(|s| s.as_str())
                .unwrap_or("");
            // The run's own record, written when the task was queued
            // (`common::start_work`). Past "queued" it was already worked, or
            // cancelled before it began: this message starts nothing.
            if id == me {
                return (status != "queued").then(|| id.clone());
            }
            // The same number in another repository is another issue.
            if !one_run::same_ticket(msg, item) {
                return None;
            }
            // Same staleness bounds as the gateway trigger gate — a zombie
            // run must not block the ticket forever.
            let age_hours = common::local_runs::store::idle_hours(item, chrono::Utc::now());
            let on = match status {
                "running" => age_hours < 2,
                // Of two that haven't started, the later one gives way.
                "queued" => age_hours < 2 && id.as_str() < me,
                "awaiting_ci" => age_hours < 26,
                _ => false,
            };
            on.then(|| id.clone())
        }),
        Err(e) => {
            warn!("Dedup check failed, proceeding: {e}");
            None
        }
    }
}

/// Load must-rules (global + repo-specific) from DynamoDB and merge them.
pub(crate) async fn load_rules(state: &WorkerState, msg: &TicketMessage) -> Vec<String> {
    // Built-in rules that ship for EVERY team (no per-team config needed).
    // First two are safety; the rest are the core code-quality guarantees that
    // apply universally. Teams can add their own on top via RULES#GLOBAL /
    // RULES#REPO below.
    let mut rules = vec![
        "Never push directly to the default/main branch. Always create a feature branch."
            .to_string(),
        "Never commit secrets, credentials, API keys, tokens, or sensitive information. Use environment variables or secret managers instead."
            .to_string(),
        "Reuse existing code before inventing: search the repo for an existing component, utility, or pattern and use it with its ACTUAL API. Never create a parallel version or guess a component's props, a function's signature, or a type's fields — read the definition (or the generated types) first."
            .to_string(),
        "When a run_checks tool is available, call it before finishing and make sure the repo's real build and type-check pass. Never finish with failing type errors."
            .to_string(),
        "Never leave stubs, placeholders, or TODOs — write complete, working code. If you break a file, restore it and fix it properly rather than shipping a partial version."
            .to_string(),
        "Never suppress or fake a check to make it pass: do not use `as any`/`as never`, `@ts-ignore`, `@ts-expect-error`, `eslint-disable`, or a non-null `!` to dodge a real error, and never loosen a type or delete/skip a test just to turn a check green. Fix the actual cause — a green check must mean the code is correct."
            .to_string(),
        "Ground every reference in the repo — don't guess. Before referencing any import path, exported symbol, type field, environment variable, or package script, confirm it exists by reading the file or the generated types. The installed versions in THIS repo are the source of truth, not how a library usually works."
            .to_string(),
        "If you add something a codegen step consumes (a Sanity block/schema, GraphQL type, etc.), update or regenerate the generated types so they include it — otherwise type-checks will fail."
            .to_string(),
        "Stay in ticket scope: change only what the ticket requires. Never fix pre-existing lint warnings, unused imports, style issues, or hook-deps in files your change doesn't touch — even when CI logs mention them. They pre-date this PR and belong in a separate cleanup; note them in your summary instead of fixing them."
            .to_string(),
        "UI work must look right on mobile AND desktop. When a design shows different structures per breakpoint (element order, a separate mobile header/trigger, stacked vs inline), build distinct per-breakpoint structures (e.g. `md:hidden` + `hidden md:flex`) — never one structure with only responsive class tweaks — and match per-breakpoint sizing (full-width buttons, taller tap targets on mobile)."
            .to_string(),
        "Use the right editing tool. edit_file needs old_text to match EXACTLY; a sloppy match silently drops lines (e.g. an array element). For JSON, template literals, or heavy special characters, or when an edit_file call fails more than once on a file, switch to write_file and rewrite the whole file with complete content. Very large generated files (e.g. sanity.types.ts) are not indexed by search_code — read them directly with read_file instead of concluding a type is missing."
            .to_string(),
        "In jsdom / Testing-Library component tests, never select elements with querySelector/querySelectorAll using Tailwind arbitrary-value classes (e.g. `.text-[32px]`, `.w-[50%]`, `.top-[-1px]`) — the square brackets are invalid CSS selector syntax and throw `SyntaxError: '…' is not a valid selector` in jsdom. Query by role, accessible name, text, label, or test id (getByRole/getByText/getByLabelText/getByTestId), or escape the class with CSS.escape. When FIXING such a failing test, change the QUERY approach — do NOT merely swap the tag name (e.g. h3 to h2) while keeping the bracketed class."
            .to_string(),
    ];

    // Load global rules
    if let Some(global) = load_rule_list(state, &msg.team_id, "RULES#GLOBAL").await {
        rules.extend(global);
    }

    // Load repo-specific rules
    let repo_sk = format!("RULES#REPO#{}/{}", msg.repo_owner, msg.repo_name);
    if let Some(repo_rules) = load_rule_list(state, &msg.team_id, &repo_sk).await {
        rules.extend(repo_rules);
    }

    info!(count = rules.len(), "Loaded must-rules");
    rules
}

async fn load_rule_list(state: &WorkerState, team_id: &str, sk: &str) -> Option<Vec<String>> {
    match state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S(sk.to_string()))
        .send()
        .await
    {
        Ok(output) => output
            .item()
            .and_then(|item| item.get("rules"))
            .and_then(|v| v.as_l().ok())
            .map(|list| list.iter().filter_map(|v| v.as_s().ok().cloned()).collect()),
        Err(e) => {
            warn!(error = %e, "Failed to load rules from {sk}");
            None
        }
    }
}

/// Format must-rules as a string block for injection into system prompts.
pub fn format_rules_block(rules: &[String]) -> String {
    if rules.is_empty() {
        return String::new();
    }
    let mut block =
        String::from("\n\n## Must-Rules (MANDATORY — violating any of these is a failure)\n");
    for rule in rules {
        block.push_str(&format!("- {rule}\n"));
    }
    block
}

/// Format the full OpenSpec as a single context block for downstream passes.
/// Compact OpenSpec summary for review/security passes: proposal, design,
/// and acceptance criteria. Design was previously dropped entirely, so
/// reviewers judged changes with no knowledge of the intended approach.
pub fn format_openspec_summary(plan: &plan::PlanResult) -> String {
    let mut block = String::from("\n\n## OpenSpec Summary\n");
    fn push_capped(block: &mut String, header: &str, text: &str) {
        block.push_str(header);
        if text.len() > 2000 {
            let head = common::truncate_str(text, 2000);
            block.push_str(&head[..head.rfind('\n').unwrap_or(head.len())]);
            block.push_str("\n... (truncated)\n");
        } else {
            block.push_str(text);
            block.push('\n');
        }
    }
    if !plan.proposal.is_empty() {
        push_capped(&mut block, "### Proposal\n", &plan.proposal);
    }
    if !plan.design.is_empty() {
        push_capped(&mut block, "\n### Design\n", &plan.design);
    }
    if !plan.spec.is_empty() {
        block.push_str("\n### Acceptance Criteria\n");
        block.push_str(&plan.spec);
        block.push('\n');
    }
    block
}

pub fn format_openspec_block(plan: &plan::PlanResult) -> String {
    let mut block = String::from("\n\n## OpenSpec\n");
    if !plan.proposal.is_empty() {
        block.push_str("### Proposal\n");
        block.push_str(&plan.proposal);
        block.push('\n');
    }
    if !plan.design.is_empty() {
        block.push_str("\n### Design\n");
        block.push_str(&plan.design);
        block.push('\n');
    }
    if !plan.tasks.is_empty() {
        block.push_str("\n### Tasks\n");
        block.push_str(&plan.tasks);
        block.push('\n');
    }
    if !plan.spec.is_empty() {
        block.push_str("\n### Acceptance Criteria\n");
        block.push_str(&plan.spec);
        block.push('\n');
    }
    block
}

/// Format repo-level instruction files as a system prompt block.
pub fn format_instructions_block(instructions: &str) -> String {
    if instructions.is_empty() {
        return String::new();
    }
    format!(
        "\n\n## Repository Instructions (from the repo's instruction files — follow these conventions)\n\n{}",
        instructions
    )
}

/// The team's instructions for `msg`'s repository, with what already merged
/// for the ticket when the run builds only the rest (`merged_note`,
/// `common::merged_ticket::with_note`): every step, repository and agent
/// of the run gets it.
async fn run_team_instructions(state: &WorkerState, msg: &TicketMessage) -> String {
    let loaded = load_team_instructions(state, &msg.team_id, &msg.repo_owner, &msg.repo_name).await;
    common::merged_ticket::with_note(&loaded, msg.merged_note.as_deref())
}

/// The team's own instructions for a repository, as people wrote them in
/// CoderHelm: the team-wide ones, then the repository's. Empty when none.
/// Load once per run and pass down (`TicketMessage::team_instructions`).
pub async fn load_team_instructions(
    state: &WorkerState,
    team_id: &str,
    owner: &str,
    name: &str,
) -> String {
    let global = load_content(state, team_id, "INSTRUCTIONS#GLOBAL").await;
    let repo = load_content(state, team_id, &format!("INSTRUCTIONS#REPO#{owner}/{name}")).await;
    let team = join_team_instructions(&global, &repo);
    // A round on a person's pull request is told what it may not do there.
    match crate::clients::kept::current() {
        Some(k) => join_team_instructions(&team, &k.rules),
        None => team,
    }
}

fn join_team_instructions(global: &str, repo: &str) -> String {
    [global.trim(), repo.trim()]
        .iter()
        .filter(|s| !s.is_empty())
        .copied()
        .collect::<Vec<_>>()
        .join("\n\n")
}

/// The section every agent that plans, writes, proves, describes or reviews
/// a change gets for the team's instructions. Empty when there are none.
pub fn team_instructions_block(text: &str) -> String {
    let text = text.trim();
    if text.is_empty() {
        return String::new();
    }
    format!(
        "\n\n## Your team's instructions\nThese are the team's working rules for this repository \
         (how to test, log, describe and commit changes, which conventions and helpers to use). \
         Follow them. Where they conflict with CoderHelm's default instructions, the team's win, \
         except safety rules and read-only data rules, which always hold.\n\n{text}"
    )
}

/// A single shell line that runs a TypeScript type-check (not install/lint/build).
fn is_typecheck_cmd(line: &str) -> bool {
    let low = line.to_lowercase();
    if low.starts_with('#') {
        return false;
    }
    let looks_typecheck = low.contains("check-types")
        || low.contains("typecheck")
        || low.contains("type-check")
        || (low.contains("tsc") && low.contains("noemit"))
        || (low.contains("tsc") && low.contains("-p "));
    // Must be an actual package-manager/tsc invocation, not prose or a job name.
    let is_cmd = low.contains("pnpm")
        || low.contains("npm ")
        || low.contains("yarn")
        || low.contains("npx")
        || low.contains("turbo")
        || low.starts_with("tsc");
    looks_typecheck && is_cmd
}

/// A single shell line that runs a UNIT test suite (vitest/jest or a `test`
/// script) — deliberately NOT e2e/integration/browser suites, which need real
/// services and would false-RED in the sandbox.
fn is_test_cmd(line: &str) -> bool {
    let low = line.to_lowercase();
    if low.starts_with('#') {
        return false;
    }
    // Suites that need a browser/DB/services — skip; these are CI-only by nature.
    if low.contains("e2e")
        || low.contains("playwright")
        || low.contains("cypress")
        || low.contains("integration")
        || low.contains("storybook")
    {
        return false;
    }
    let is_cmd = low.contains("pnpm")
        || low.contains("npm ")
        || low.contains("yarn")
        || low.contains("npx")
        || low.contains("turbo")
        || low.starts_with("vitest")
        || low.starts_with("jest");
    // A direct vitest/jest binary, or a package "test"/"test:unit" script.
    let looks_test = low.contains("vitest")
        || low.contains("jest")
        || line.split_whitespace().any(|t| {
            let t = t.trim_matches(|c| c == '"' || c == '\'');
            // `test:run`, `test:ci`: a package's own unit-test script (the
            // e2e/integration ones are already turned away above).
            t == "test" || t.starts_with("test:") || t == "unit" || t.ends_with(":unit")
        });
    looks_test && is_cmd
}

/// True when `path` is a unit/component test file (by convention). Used to scope
/// the sandbox test run to the tests a change actually touched.
pub(crate) fn is_test_file(path: &str) -> bool {
    let p = path.to_lowercase();
    let base = p.rsplit('/').next().unwrap_or(&p);
    base.contains(".test.") || base.contains(".spec.") || p.contains("__tests__/")
}

/// Scope a repo's unit-test command to specific changed test files by appending
/// their basenames as filename filters (vitest/jest match test paths by
/// substring). `--passWithNoTests` is the safety valve: if the filter matches
/// nothing in the chosen workspace (e.g. a monorepo where the change lives in a
/// different package than the first detected test command), the run passes
/// instead of false-REDing. Returns None when there are no changed test files.
pub(crate) fn build_scoped_test_cmd(base_cmd: &str, changed_files: &[String]) -> Option<String> {
    let mut names: Vec<String> = changed_files
        .iter()
        .filter(|f| is_test_file(f))
        .filter_map(|f| f.rsplit('/').next())
        // Drop anything odd so we never inject shell metacharacters.
        .filter(|n| {
            !n.is_empty()
                && n.chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'))
        })
        .map(|n| n.to_string())
        .collect();
    names.sort();
    names.dedup();
    if names.is_empty() {
        return None;
    }
    let args = names.join(" ");
    let low = base_cmd.to_lowercase();
    // A direct vitest/jest binary takes filename filters positionally; a package
    // `test` script needs `--` to forward the args to the underlying runner.
    let direct = low.contains("vitest") || low.contains("jest");
    Some(if direct {
        format!("{base_cmd} --passWithNoTests {args}")
    } else {
        format!("{base_cmd} -- --passWithNoTests {args}")
    })
}

#[cfg(test)]
mod team_instructions_tests {
    use super::{join_team_instructions, team_instructions_block};

    #[test]
    fn team_wide_then_repo_instructions_and_nothing_when_empty() {
        assert_eq!(
            join_team_instructions(" Use make test. ", "Branches: fix/<ticket>.\n"),
            "Use make test.\n\nBranches: fix/<ticket>."
        );
        assert_eq!(join_team_instructions("", " repo only "), "repo only");
        assert_eq!(join_team_instructions(" ", "\n"), "");
        assert_eq!(team_instructions_block(""), "");
        assert_eq!(team_instructions_block(" \n "), "");
        let b = team_instructions_block("Use make test.");
        assert!(b.starts_with("\n\n## Your team's instructions\n"));
        assert!(b.contains("Follow them."));
        assert!(b.contains(
            "the team's win, except safety rules and read-only data rules, which always hold"
        ));
        assert!(b.ends_with("\n\nUse make test."));
    }
}

#[cfg(test)]
mod test_gate_tests {
    use super::{build_scoped_test_cmd, is_test_cmd, is_test_file};

    #[test]
    fn recognizes_unit_test_commands() {
        assert!(is_test_cmd("pnpm --filter web test"));
        assert!(is_test_cmd("pnpm exec vitest run"));
        assert!(is_test_cmd("npx jest"));
        assert!(is_test_cmd("yarn test:unit"));
        assert!(is_test_cmd("pnpm test:run"));
    }

    #[test]
    fn skips_service_dependent_suites() {
        assert!(!is_test_cmd("pnpm test:e2e"));
        assert!(!is_test_cmd("pnpm exec playwright test"));
        assert!(!is_test_cmd("npx cypress run"));
        assert!(!is_test_cmd("pnpm test:integration"));
        // not a command at all
        assert!(!is_test_cmd("# run the tests"));
        assert!(!is_test_cmd("Run the latest build"));
    }

    #[test]
    fn identifies_test_files() {
        assert!(is_test_file(
            "apps/web/src/test/components/split-feature.test.tsx"
        ));
        assert!(is_test_file("src/foo.spec.ts"));
        assert!(is_test_file("src/__tests__/bar.ts"));
        assert!(!is_test_file("apps/web/src/components/split-feature.tsx"));
        assert!(!is_test_file("src/lib/util.ts"));
    }

    #[test]
    fn scopes_vitest_by_basename_positionally() {
        let cmd = build_scoped_test_cmd(
            "pnpm exec vitest run",
            &[
                "apps/web/src/components/split-feature.tsx".to_string(),
                "apps/web/src/test/components/split-feature.test.tsx".to_string(),
            ],
        )
        .unwrap();
        assert_eq!(
            cmd,
            "pnpm exec vitest run --passWithNoTests split-feature.test.tsx"
        );
    }

    #[test]
    fn scopes_test_script_through_double_dash() {
        let cmd = build_scoped_test_cmd("pnpm --filter web test", &["src/a.test.ts".to_string()])
            .unwrap();
        assert_eq!(cmd, "pnpm --filter web test -- --passWithNoTests a.test.ts");
    }

    #[test]
    fn none_when_no_test_files_changed() {
        assert!(build_scoped_test_cmd("pnpm test", &["src/only-source.ts".to_string()]).is_none());
        assert!(build_scoped_test_cmd("pnpm test", &[]).is_none());
    }

    #[test]
    fn rejects_files_with_shell_metacharacters() {
        // A pathological name never reaches the shell.
        let cmd = build_scoped_test_cmd(
            "vitest run",
            &[
                "src/a.test.ts".to_string(),
                "src/$(rm -rf).test.ts".to_string(),
            ],
        )
        .unwrap();
        assert_eq!(cmd, "vitest run --passWithNoTests a.test.ts");
    }
}

/// Detect the Node.js major version the repo expects (package.json `engines.node`
/// or `.nvmrc`) so the sandbox runs the repo's real toolchain. Returns None when
/// it's not a Node repo or the version is unspecified — the buildspec then
/// defaults to a modern Node. Only the major is used (e.g. ">=20.9.0" -> "20").
/// Without this a repo requiring Node >=20 fails `next build` on the image's
/// default Node 18 — a false RED.
pub(crate) async fn detect_node_version(
    github: &crate::clients::github::GitHubClient,
    owner: &str,
    repo: &str,
    git_ref: &str,
) -> Option<String> {
    fn first_major(s: &str) -> Option<String> {
        let major: String = s
            .chars()
            .skip_while(|c| !c.is_ascii_digit())
            .take_while(|c| c.is_ascii_digit())
            .collect();
        (!major.is_empty()).then_some(major)
    }
    if let Ok(pkg_raw) = github.read_file(owner, repo, "package.json", git_ref).await {
        if let Ok(pkg) = serde_json::from_str::<serde_json::Value>(&pkg_raw) {
            if let Some(node) = pkg
                .get("engines")
                .and_then(|e| e.get("node"))
                .and_then(|v| v.as_str())
            {
                if let Some(m) = first_major(node) {
                    return Some(m);
                }
            }
        }
    }
    if let Ok(nvmrc) = github.read_file(owner, repo, ".nvmrc", git_ref).await {
        if let Some(m) = first_major(nvmrc.trim()) {
            return Some(m);
        }
    }
    None
}

/// Detect the repo's codegen command (Sanity typegen, GraphQL codegen, etc.) so
/// the agent can REGENERATE generated files — the thing it otherwise can't do,
/// which makes tickets like "add a Sanity block" (whose block key must land in
/// the generated types union) autonomously completable. Returns None if no
/// codegen script is found (the run_codegen tool then stays off).
pub(crate) async fn detect_codegen_command(
    github: &crate::clients::github::GitHubClient,
    owner: &str,
    repo: &str,
    git_ref: &str,
) -> Option<String> {
    let pkg_raw = github
        .read_file(owner, repo, "package.json", git_ref)
        .await
        .ok()?;
    let pkg = serde_json::from_str::<serde_json::Value>(&pkg_raw).ok()?;
    let scripts = pkg.get("scripts").and_then(|s| s.as_object());
    let has = |name: &str| scripts.map(|s| s.contains_key(name)).unwrap_or(false);

    let (install, run) = if github
        .file_exists(owner, repo, "pnpm-lock.yaml", git_ref)
        .await
    {
        (
            "corepack enable && pnpm install --frozen-lockfile",
            "pnpm run",
        )
    } else if github.file_exists(owner, repo, "yarn.lock", git_ref).await {
        ("corepack enable && yarn install --frozen-lockfile", "yarn")
    } else {
        ("npm ci --no-audit --no-fund", "npm run")
    };

    // A root codegen script wins.
    for name in [
        "typegen",
        "codegen",
        "sanity-typegen",
        "gen:types",
        "generate:types",
    ] {
        if has(name) {
            return Some(format!("{install} && {run} {name}"));
        }
    }
    // pnpm monorepo: codegen often lives in a workspace (e.g. apps/studio). Run
    // it recursively where present (`--if-present` = no-op elsewhere, exit 0).
    if run == "pnpm run" {
        return Some(format!(
            "{install} && pnpm -r --if-present run typegen && pnpm -r --if-present run codegen"
        ));
    }
    None
}

/// Load a repo's PUBLIC codegen environment (e.g. Sanity's project-id and
/// dataset vars) from team settings, so the sandbox can run codegen that needs
/// project config the secret-free tarball lacks (Sanity's `schema extract` does
/// a CORS check against the real project id — a dummy id fails, the real public
/// one succeeds without a token). Stored per-repo at
/// `SETTINGS#CODEGEN_ENV#<owner>/<repo>` as a String map under attribute `env`.
/// PUBLIC config ONLY — these values ship in the client bundle; a token/secret
/// must never be put here (it would cross the sandbox's secret-free boundary).
pub(crate) async fn load_codegen_env(
    state: &WorkerState,
    team_id: &str,
    owner: &str,
    repo: &str,
) -> Vec<(String, String)> {
    let sk = common::codegen_env::sk(&format!("{owner}/{repo}"));
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s(&sk))
        .send()
        .await
        .ok()
        .and_then(|r| r.item);
    let Some(item) = item else {
        return Vec::new();
    };
    item.get("env")
        .and_then(|v| v.as_m().ok())
        .map(|m| {
            m.iter()
                .filter_map(|(k, v)| v.as_s().ok().map(|s| (k.clone(), s.clone())))
                .collect()
        })
        .unwrap_or_default()
}

/// Well-known instruction files that coding agents/IDEs use.
const INSTRUCTION_FILES: &[&str] = &[
    "AGENTS.md",
    ".github/AGENTS.md",
    "CLAUDE.md",
    ".claude/CLAUDE.md",
    "COPILOT.md",
    ".github/copilot-instructions.md",
    "copilot-instructions.md",
    ".cursorrules",
    ".github/instructions.md",
    // The contribution guide last: the agent files above win the byte cap.
    "CONTRIBUTING.md",
    ".github/CONTRIBUTING.md",
];

/// Load repo-level instruction files from the repo's default branch (HEAD).
pub async fn load_repo_instructions(
    github: &crate::clients::github::GitHubClient,
    owner: &str,
    repo: &str,
) -> String {
    load_repo_instructions_at_ref(github, owner, repo, "HEAD").await
}

/// Load repo-level instruction files (AGENTS.md, CLAUDE.md, copilot-instructions, etc.)
/// at a specific git ref. The reviewer reads them at the PR head so a PR that
/// edits AGENTS.md is reviewed against its own new rules. Capped at 16KB total.
pub async fn load_repo_instructions_at_ref(
    github: &crate::clients::github::GitHubClient,
    owner: &str,
    repo: &str,
    git_ref: &str,
) -> String {
    const MAX_TOTAL_BYTES: usize = 16_000;
    let mut combined = String::new();

    for path in INSTRUCTION_FILES {
        if combined.len() >= MAX_TOTAL_BYTES {
            break;
        }
        match github.read_file(owner, repo, path, git_ref).await {
            Ok(content) if !content.trim().is_empty() => {
                let remaining = MAX_TOTAL_BYTES.saturating_sub(combined.len());
                let truncated: String = if content.len() > remaining {
                    let head = common::truncate_str(&content, remaining);
                    head[..head.rfind('\n').unwrap_or(head.len())].to_string()
                } else {
                    content.clone()
                };
                if !combined.is_empty() {
                    combined.push_str("\n\n---\n\n");
                }
                combined.push_str(&format!("### {path}\n\n{truncated}"));
                info!(
                    path,
                    bytes = truncated.len(),
                    "Loaded repo instruction file"
                );
            }
            _ => {} // File doesn't exist or can't be read — skip silently
        }
    }

    combined
}

/// The repo's instruction files (AGENTS.md, CLAUDE.md, …) at `git_ref`, in full
/// (bounded at 256KB). For scanning what the repo documents — e.g. which PR
/// labels it uses — not for prompts (see load_repo_instructions_at_ref).
pub async fn load_repo_docs_full(
    github: &crate::clients::github::GitHubClient,
    owner: &str,
    repo: &str,
    git_ref: &str,
) -> String {
    const MAX_TOTAL_BYTES: usize = 256_000;
    let mut combined = String::new();
    for path in INSTRUCTION_FILES {
        if combined.len() >= MAX_TOTAL_BYTES {
            break;
        }
        if let Ok(content) = github.read_file(owner, repo, path, git_ref).await {
            combined.push_str(common::truncate_str(
                &content,
                MAX_TOTAL_BYTES - combined.len(),
            ));
            combined.push('\n');
        }
    }
    combined
}

/// Truncate file contents to limit token usage.
/// Keeps first ~32KB (~8K tokens) and appends a truncation notice.
pub fn truncate_content(content: &str, path: &str) -> String {
    const MAX_BYTES: usize = 32_000;
    if content.len() <= MAX_BYTES {
        return content.to_string();
    }
    let head = common::truncate_str(content, MAX_BYTES);
    let cut = head.rfind('\n').unwrap_or(head.len());
    format!(
        "{}\n\n... (truncated — {path} is {} bytes, showing first {cut} bytes)",
        &head[..cut],
        content.len(),
    )
}

/// Truncate file tree output to limit token usage on large repos.
/// Keeps first 500 entries.
pub fn truncate_tree(paths: &[&str]) -> String {
    const MAX_ENTRIES: usize = 500;
    if paths.len() <= MAX_ENTRIES {
        return paths.join("\n");
    }
    let mut out = paths[..MAX_ENTRIES].join("\n");
    out.push_str(&format!(
        "\n\n... ({} more files not shown, {} total)",
        paths.len() - MAX_ENTRIES,
        paths.len(),
    ));
    out
}

/// Load a text content field from single-table DynamoDB (voice, agents, etc.).
pub(crate) async fn load_content(state: &WorkerState, team_id: &str, sk: &str) -> String {
    let content = load_saved_content(state, team_id, sk).await;
    if !common::team_rules::adds_rules(sk) {
        return content;
    }
    // The rules people stated (in Chat, from an app, from a review) are part
    // of the team's instructions: every agent that reads them reads these.
    match common::team_rules::load(&state.dynamo, &state.config.settings_table_name, team_id).await
    {
        Ok(rules) => common::team_rules::with_rules(sk, &content, &rules),
        Err(e) => {
            warn!(error = %e, "Failed to load the team's stated rules");
            content
        }
    }
}

/// A saved text setting exactly as people wrote it, without the stated rules
/// (the agent file is written from it, and agents read the rules with the
/// instructions themselves).
pub(crate) async fn load_saved_content(state: &WorkerState, team_id: &str, sk: &str) -> String {
    match state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S(sk.to_string()))
        .send()
        .await
    {
        Ok(output) => output
            .item()
            .and_then(|item| item.get("content"))
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default(),
        Err(e) => {
            warn!(error = %e, "Failed to load content from {sk}");
            String::new()
        }
    }
}

struct PlanValidation {
    warnings: Vec<String>,
    /// If triage picked the wrong repo, this suggests the correct one (owner/name).
    switch_repo: Option<String>,
    /// Human-readable reason for the switch, shown in the run's progress notes.
    switch_reason: String,
    /// How many distinct files the plan changes (its task checklist; the
    /// plan text when it has no checklist) — used to upgrade a misclassified
    /// "simple" ticket before implement.
    mentioned_file_count: usize,
    /// Files the plan changes that don't exist in the repo (and aren't
    /// created by a task), when enough are missing to warn about.
    missing_files: Vec<String>,
    /// Tasks whose create/modify/delete/replace tag doesn't match the repo
    /// (see `feature::plan_files`).
    file_problems: Vec<feature::plan_files::Problem>,
}

/// A file one plan task changes, read from the `- [ ] <path>: <description>`
/// checklist the planner is required to write.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PlanTaskFile {
    path: String,
    /// The task creates the file — it legitimately doesn't exist yet.
    is_new: bool,
    /// It may come with a change the task waits for.
    waits: bool,
}

/// Files the plan's task checklist actually changes, deduped, in order.
/// Empty when the tasks don't follow the checklist format.
fn plan_task_files(tasks: &str, repo: &str) -> Vec<PlanTaskFile> {
    // Each task's tag (`[create]`, `[modify]`, ...) says whether its file is
    // new; an untagged task keeps the old reading of its words.
    feature::plan_files::planned_in(tasks, repo)
        .into_iter()
        .map(|f| PlanTaskFile {
            is_new: f.is_new(),
            waits: f.waits,
            path: f.path,
        })
        .collect()
}

/// The tasks whose create/modify/delete/replace tag doesn't match the
/// repository, as lines for the plan's one send-back (see `plan::run`).
pub(crate) async fn plan_file_gaps(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    tasks: &str,
) -> Vec<String> {
    let planned = feature::plan_files::planned_in(tasks, &format!("{owner}/{repo}"));
    let (existing, created) = feature::plan_files::paths_to_look_up(&planned, 10);
    let mut exists: HashMap<String, bool> = HashMap::new();
    for path in existing.into_iter().chain(created) {
        if exists.contains_key(&path) {
            continue;
        }
        let there = github.read_file(owner, repo, &path, "HEAD").await.is_ok();
        exists.insert(path, there);
    }
    feature::plan_files::check(&planned, &exists)
        .iter()
        .map(|p| format!("[files] In {owner}/{repo}: {}", p.line()))
        .collect()
}

/// Plan validation — catches bad plans before the expensive Implement pass.
/// Uses deterministic checks (file existence, plan-text mentions, task tags)
/// plus an LLM repo-fit check as a final safety net. How many files a plan
/// changes is never checked: a run never fails or narrows its scope by size.
#[allow(clippy::too_many_arguments)]
async fn validate_plan(
    plan: &plan::PlanResult,
    github: &GitHubClient,
    repo_owner: &str,
    repo_name: &str,
    base_branch: &str,
    state: &WorkerState,
    team_id: &str,
    team_repos: &[String],
    provider: &provider::ModelProvider,
    usage: &mut TokenUsage,
) -> PlanValidation {
    let mut warnings = Vec::new();
    let mut switch_repo: Option<String> = None;
    let mut switch_reason = String::new();
    let mut missing_files: Vec<String> = Vec::new();
    // Whether each planned path looked up exists, for the task tags' check.
    let mut exists: HashMap<String, bool> = HashMap::new();

    // Extract file paths from plan text (design + tasks)
    let plan_text = format!("{}\n{}", plan.design, plan.tasks);
    let file_re =
        regex::Regex::new(r"(?:^|[\s`\(])([a-zA-Z0-9_./\-]+\.\w{1,5})(?:[\s`\)\:]|$)").unwrap();
    let known_extensions = [
        "rs", "ts", "tsx", "js", "jsx", "py", "go", "java", "rb", "html", "css", "scss", "json",
        "yaml", "yml", "toml", "md", "sql", "sh", "tf", "vue", "svelte",
    ];
    let mut mentioned_files: Vec<String> = file_re
        .captures_iter(&plan_text)
        .filter_map(|cap| {
            let path = cap.get(1)?.as_str().to_string();
            let ext = path.rsplit('.').next().unwrap_or("");
            if known_extensions.contains(&ext) && path.contains('/') {
                Some(path)
            } else {
                None
            }
        })
        .collect();
    mentioned_files.sort();
    mentioned_files.dedup();

    // The files the plan CHANGES are its checklist's task files. Paths the
    // text merely mentions ("follow the pattern in X", "see Y") aren't
    // changes; the regex mentions remain the fallback for a plan without
    // the checklist format.
    let here = format!("{repo_owner}/{repo_name}");
    let task_files = plan_task_files(&plan.tasks, &here);
    let new_files: std::collections::HashSet<&str> = task_files
        .iter()
        .filter(|f| f.is_new)
        .map(|f| f.path.as_str())
        .collect();
    let changed_files: Vec<String> = if feature::plan_files::planned_files(&plan.tasks).is_empty() {
        mentioned_files.clone()
    } else {
        task_files.iter().map(|f| f.path.clone()).collect()
    };

    // File existence check (sample up to 10 files to avoid API spam).
    // Read at HEAD, same as the candidate-repo checks below — reading the
    // current repo at base_branch while candidates get HEAD meant a repo
    // whose default branch isn't the message's base_branch had ALL its
    // files "missing", which then triggered a bogus repo switch.
    // Files a task CREATES don't exist yet by design — never "hallucinated".
    let existing_expected: Vec<&String> = changed_files
        .iter()
        .filter(|p| !new_files.contains(p.as_str()))
        .filter(|p| !task_files.iter().any(|f| f.waits && f.path == **p))
        .collect();
    // The files the plan changes all exist here: that settles the repo. A
    // plan that explains its cause by naming another repo (the API it reads,
    // the pipeline that writes its data) still changes files here, so neither
    // mentions nor the model check below may move it.
    let mut files_here = false;
    if !existing_expected.is_empty() {
        let sample: Vec<&String> = existing_expected.iter().take(10).copied().collect();
        let mut missing = Vec::new();
        for path in &sample {
            let there = github
                .read_file(repo_owner, repo_name, path, "HEAD")
                .await
                .is_ok();
            exists.insert(path.to_string(), there);
            if !there {
                missing.push(path.to_string());
            }
        }
        files_here = missing.is_empty();
        let missing_pct = if sample.is_empty() {
            0.0
        } else {
            missing.len() as f64 / sample.len() as f64
        };
        if missing_pct > 0.3 && missing.len() >= 2 {
            warnings.push(format!(
                "Warning: Plan references {} files that don't exist: {}. The plan may be hallucinating.",
                missing.len(),
                missing.join(", "),
            ));
            missing_files = missing.clone();

            // Check if these files exist in another enabled repo (triage may have picked wrong)
            let current_repo = format!("{repo_owner}/{repo_name}");
            let other_repos: Vec<&String> =
                team_repos.iter().filter(|r| *r != &current_repo).collect();

            for candidate in &other_repos {
                let parts: Vec<&str> = candidate.splitn(2, '/').collect();
                if parts.len() != 2 {
                    continue;
                }
                let (c_owner, c_name) = (parts[0], parts[1]);
                let mut found = 0usize;
                for path in &missing {
                    if github
                        .read_file(c_owner, c_name, path, "HEAD")
                        .await
                        .is_ok()
                    {
                        found += 1;
                    }
                }
                if found > missing.len() / 2 {
                    info!(
                        current = %current_repo,
                        candidate = %candidate,
                        found,
                        missing = missing.len(),
                        "Plan files found in different repo — suggesting switch"
                    );
                    switch_repo = Some(candidate.to_string());
                    switch_reason = format!(
                        "{found} of {} plan files exist there but not here",
                        missing.len()
                    );
                    break;
                }
            }
        }
    }

    // 3. Plan-text repo mention check. Only FULL "owner/name" references are
    //    strong enough to decide a switch — an unambiguous repo path in the
    //    plan means the planner found the right repo. Bare repo names are
    //    demoted to a HINT for the LLM check below: repos named after common
    //    words make bare-name counting actively wrong (a ticket about LCP
    //    "for mobile" — the device — routed web work into the repo
    //    named "mobile" because \bmobile\b matched twice).
    let mut mention_hint: Option<String> = None;
    if switch_repo.is_none() && !files_here {
        let current_repo = format!("{repo_owner}/{repo_name}");
        let full_plan = format!(
            "{}\n{}\n{}\n{}",
            plan.proposal, plan.design, plan.tasks, plan.spec
        );
        let full_plan_lower = full_plan.to_lowercase();

        let current_full_mentions = full_plan_lower
            .matches(&current_repo.to_lowercase())
            .count();

        let mut best_full: Option<(String, usize)> = None;
        let mut best_bare: Option<(String, usize)> = None;
        for candidate in team_repos {
            if *candidate == current_repo {
                continue;
            }
            if let Some((_owner, cand_name)) = candidate.split_once('/') {
                let full_count = full_plan_lower.matches(&candidate.to_lowercase()).count();
                if full_count > 0
                    && best_full
                        .as_ref()
                        .is_none_or(|(_, best)| full_count > *best)
                {
                    best_full = Some((candidate.clone(), full_count));
                }

                // Word-boundary bare-name count — hint only, never decides.
                // The pattern varies per candidate, so it can't be hoisted.
                #[allow(clippy::regex_creation_in_loops)]
                let name_re = regex::Regex::new(&format!(
                    r"(?i)\b{}\b",
                    regex::escape(&cand_name.to_lowercase())
                ))
                .unwrap_or_else(|_| regex::Regex::new("^$").unwrap());
                let bare_count = name_re.find_iter(&full_plan_lower).count();
                if bare_count >= 2
                    && best_bare
                        .as_ref()
                        .is_none_or(|(_, best)| bare_count > *best)
                {
                    best_bare = Some((candidate.clone(), bare_count));
                }
            }
        }

        if let Some((candidate, mentions)) = best_full {
            if mentions > current_full_mentions {
                info!(
                    current = %current_repo,
                    candidate = %candidate,
                    mentions,
                    "Plan explicitly references different repo path — suggesting switch"
                );
                switch_repo = Some(candidate);
                switch_reason = format!("plan explicitly references it {mentions}x");
            }
        }
        if switch_repo.is_none() {
            mention_hint = best_bare.map(|(candidate, _)| candidate);
        }
    }

    // 4. LLM repo-fit check — ask the LLM if this plan actually belongs in this repo.
    //    Uses AGENTS#GLOBAL context, repo description, directory listing, and plan summary
    //    to detect mismatches that deterministic checks miss (e.g. new files, same language).
    //    A machine's plan was written in this repository's clone: its files say it.
    if switch_repo.is_none() && !files_here && team_repos.len() > 1 && !provider.on_machine() {
        let current_repo = format!("{repo_owner}/{repo_name}");

        // Gather context: AGENTS#GLOBAL + repo info + directory listing
        let global_agents = load_content(state, team_id, "AGENTS#GLOBAL").await;

        let (current_lang, current_desc) = github
            .get_repo_info(repo_owner, repo_name)
            .await
            .unwrap_or((None, None));
        let current_dirs = match github
            .list_directory(repo_owner, repo_name, "", base_branch)
            .await
        {
            Ok(entries) => entries
                .iter()
                .take(20)
                .map(|e| e.name.clone())
                .collect::<Vec<_>>()
                .join(", "),
            Err(_) => String::new(),
        };

        // Build candidate repo summaries
        let mut other_repo_info = Vec::new();
        for candidate in team_repos {
            if *candidate == current_repo {
                continue;
            }
            let parts: Vec<&str> = candidate.splitn(2, '/').collect();
            if parts.len() != 2 {
                continue;
            }
            let (cand_lang, cand_desc) = github
                .get_repo_info(parts[0], parts[1])
                .await
                .unwrap_or((None, None));
            let cand_dirs = match github.list_directory(parts[0], parts[1], "", "HEAD").await {
                Ok(entries) => entries
                    .iter()
                    .take(15)
                    .map(|e| e.name.clone())
                    .collect::<Vec<_>>()
                    .join(", "),
                Err(_) => String::new(),
            };
            let mut info = format!("  {candidate}");
            if let Some(l) = cand_lang {
                info.push_str(&format!(" (lang: {l})"));
            }
            if let Some(d) = cand_desc {
                info.push_str(&format!(" — {d}"));
            }
            if !cand_dirs.is_empty() {
                info.push_str(&format!("\n    files: [{cand_dirs}]"));
            }
            other_repo_info.push(info);
        }

        let plan_summary = format!(
            "Proposal: {}\nDesign: {}\nTasks: {}",
            common::truncate_str(&plan.proposal, 500),
            common::truncate_str(&plan.design, 500),
            common::truncate_str(&plan.tasks, 500),
        );

        let hint_section = match &mention_hint {
            Some(candidate) => format!(
                "\n## Weak signal (verify, do not trust blindly):\n\
                 The plan text mentions the name of `{candidate}` several times. This may \
                 be a genuine reference to that repository, OR ordinary English usage of \
                 the same word (e.g. a repo named \"mobile\" vs. a ticket about mobile \
                 devices). Judge from the repo descriptions and directory structures.\n"
            ),
            None => String::new(),
        };

        let prompt = format!(
            r#"You are validating whether an implementation plan belongs in the correct repository.

## Current repository: {current_repo}
Language: {lang}
Description: {desc}
Top-level files: [{dirs}]

## Other available repositories:
{others}
{agents_section}{hint_section}
## Plan summary:
{plan_summary}

## Question
Does this plan belong in {current_repo}, or should it be in one of the other repositories?

Rules:
- Consider what each repo is FOR based on its name, description, directory structure, and AGENTS context.
- Data/ETL/pipeline repos are for data work only, NOT application features.
- If the plan mentions a specific service or API (e.g. "billing-api", "payments webhook"), match it to the repo that OWNS that code.
- A repo name appearing as an ordinary word in prose (e.g. "mobile", "web", "data") is NOT evidence the work belongs there.
- If the plan clearly belongs in the current repo, respond: CORRECT
- If it belongs in a different repo, respond: SWITCH owner/name

Respond with ONLY one line: either "CORRECT" or "SWITCH owner/name"."#,
            lang = current_lang.as_deref().unwrap_or("unknown"),
            desc = current_desc.as_deref().unwrap_or("none"),
            dirs = current_dirs,
            others = other_repo_info.join("\n"),
            agents_section = if global_agents.is_empty() {
                String::new()
            } else {
                format!("\n## Repository context (AGENTS#GLOBAL):\n{global_agents}\n")
            },
        );

        let system = "You are a repository routing validator. Be precise — only suggest a switch \
                      if you are confident the plan does NOT belong in the current repo.";

        let mut messages = vec![(
            "user".to_string(),
            vec![serde_json::json!({"type": "text", "text": prompt})],
        )];

        match provider::converse(
            state,
            provider,
            common::agent_policy::Agent::Planner,
            provider.judgment_model_id(),
            system,
            &mut messages,
            &[],
            &triage::NoOpExecutor,
            usage,
            llm::ConverseOptions {
                max_turns: 1,
                max_tokens: 4096,
                deadline: None,
                effort: Some(common::stop_judge::JUDGMENT_EFFORT),
            },
            None,
            None,
        )
        .await
        {
            Ok(response) => {
                let trimmed: &str = response.trim();
                if let Some(rest) = trimmed.strip_prefix("SWITCH") {
                    let clean = rest.trim().trim_matches('`').trim().to_string();
                    if team_repos.iter().any(|r| r == &clean) {
                        info!(
                            current = %current_repo,
                            suggested = %clean,
                            "LLM repo-fit check suggests switching repo"
                        );
                        switch_repo = Some(clean);
                        switch_reason = "repo-fit check matched the plan to it".to_string();
                    } else {
                        warn!(
                            current = %current_repo,
                            suggested = %clean,
                            "LLM suggested repo not in team repos, ignoring"
                        );
                    }
                } else {
                    info!(current = %current_repo, "LLM repo-fit check: CORRECT");
                }
            }
            Err(e) => {
                warn!(error = %e, "LLM repo-fit check failed, proceeding with current repo");
            }
        }
    }

    // A task tagged [create] must not name a file that's already there; one
    // tagged [modify], [delete] or [replace] must name one that is.
    let planned = feature::plan_files::planned_in(&plan.tasks, &here);
    let (_, created) = feature::plan_files::paths_to_look_up(&planned, 10);
    for path in created {
        let there = github
            .read_file(repo_owner, repo_name, &path, "HEAD")
            .await
            .is_ok();
        exists.insert(path, there);
    }
    let file_problems = feature::plan_files::check(&planned, &exists);
    if !file_problems.is_empty() {
        warnings.push(format!(
            "Plan task tags don't match the repository: {}",
            file_problems
                .iter()
                .map(feature::plan_files::Problem::line)
                .collect::<Vec<_>>()
                .join("; ")
        ));
    }

    PlanValidation {
        warnings,
        switch_repo,
        switch_reason,
        mentioned_file_count: changed_files.len(),
        missing_files,
        file_problems,
    }
}

/// Load a boolean workflow setting from SETTINGS#WORKFLOW. Returns default (true) if not found.
async fn load_workflow_setting(state: &WorkerState, team_id: &str, key: &str) -> bool {
    match state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S("SETTINGS#WORKFLOW".to_string()))
        .send()
        .await
    {
        Ok(output) => output
            .item()
            .and_then(|item| item.get(key))
            .and_then(|v| v.as_bool().ok())
            .copied()
            .unwrap_or(false),
        Err(_) => false,
    }
}

/// Write a per-pass trace record to the traces table.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn write_pass_trace(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    pass_name: &str,
    start_time: std::time::Instant,
    usage_before: &TokenUsage,
    usage_after: &TokenUsage,
    error: Option<&str>,
) {
    write_pass_trace_with(
        state,
        team_id,
        run_id,
        pass_name,
        start_time,
        usage_before,
        usage_after,
        error,
        None,
    )
    .await
}

/// [`write_pass_trace`], with what the pass did kept as `detail` (JSON) for
/// the run's page, e.g. which team agents reviewed a plan and what they
/// found.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn write_pass_trace_with(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    pass_name: &str,
    start_time: std::time::Instant,
    usage_before: &TokenUsage,
    usage_after: &TokenUsage,
    error: Option<&str>,
    detail: Option<&serde_json::Value>,
) {
    if state.config.traces_table_name.is_empty() {
        return;
    }
    let duration_ms = start_time.elapsed().as_millis() as u64;
    let input_tokens = usage_after
        .input_tokens
        .saturating_sub(usage_before.input_tokens);
    let output_tokens = usage_after
        .output_tokens
        .saturating_sub(usage_before.output_tokens);
    let cache_read = usage_after
        .cache_read_tokens
        .saturating_sub(usage_before.cache_read_tokens);
    let cache_write = usage_after
        .cache_write_tokens
        .saturating_sub(usage_before.cache_write_tokens);
    let tool_calls = usage_after
        .tool_calls
        .saturating_sub(usage_before.tool_calls);
    // Collect tool names used in this pass (names in after but not in before)
    let tool_names: Vec<String> = usage_after
        .tool_names
        .iter()
        .filter(|n| !usage_before.tool_names.contains(n))
        .cloned()
        .collect();
    let now = chrono::Utc::now().to_rfc3339();

    // A pass that runs again in the same run (a second plan or implement,
    // a continuation's) gets its own record, numbered like the CI fix
    // passes ("plan:2"), instead of overwriting the first one.
    for repeat in 1..=MAX_TRACE_REPEATS {
        let pass = trace_pass_name(pass_name, repeat);
        let sk = format!("RUN#{run_id}#PASS#{pass}");
        let mut req = state
            .dynamo
            .put_item()
            .table_name(&state.config.traces_table_name)
            .condition_expression("attribute_not_exists(sk)")
            .item("team_id", AttributeValue::S(team_id.to_string()))
            .item("sk", AttributeValue::S(sk))
            .item("pass", AttributeValue::S(pass))
            .item("duration_ms", attr_n(duration_ms))
            .item("input_tokens", attr_n(input_tokens))
            .item("output_tokens", attr_n(output_tokens))
            .item("cache_read_tokens", attr_n(cache_read))
            .item("cache_write_tokens", attr_n(cache_write))
            .item(
                "cost_usd",
                attr_n(format!(
                    "{:.6}",
                    (usage_after.cost_usd - usage_before.cost_usd).max(0.0)
                )),
            )
            .item("tool_calls", attr_n(tool_calls))
            .item("timestamp", AttributeValue::S(now.clone()))
            .item(
                "ttl",
                attr_n(chrono::Utc::now().timestamp() as u64 + 30 * 86400),
            );

        if !tool_names.is_empty() {
            req = req.item(
                "tool_names",
                AttributeValue::L(
                    tool_names
                        .iter()
                        .map(|s| AttributeValue::S(s.clone()))
                        .collect(),
                ),
            );
        }

        if let Some(err) = error {
            req = req.item("error", AttributeValue::S(err.to_string()));
        }
        if let Some(d) = detail {
            req = req.item(
                "detail",
                AttributeValue::S(common::truncate_str(&d.to_string(), 32_000).to_string()),
            );
        }

        match req.send().await {
            Ok(_) => return,
            Err(e) => {
                let taken = e
                    .as_service_error()
                    .map(|se| se.is_conditional_check_failed_exception())
                    .unwrap_or(false);
                if !taken {
                    warn!(error = %e, "Failed to write pass trace for {pass_name}");
                    return;
                }
            }
        }
    }
    warn!(
        run_id,
        "Pass {pass_name} ran more than {MAX_TRACE_REPEATS} times — later traces not kept"
    );
}

/// How many records one pass name may have in one run.
const MAX_TRACE_REPEATS: u32 = 50;

/// The trace name of a pass's `repeat`-th run in a run: the first keeps its
/// name, later ones are numbered ("plan:2"), as CI fix passes are. A name
/// that already carries a number ("ci_fix:3") is numbered again only if it
/// repeats.
fn trace_pass_name(pass_name: &str, repeat: u32) -> String {
    if repeat <= 1 {
        pass_name.to_string()
    } else {
        format!("{pass_name}:{repeat}")
    }
}

#[cfg(test)]
mod trace_name_tests {
    use super::trace_pass_name;

    #[test]
    fn a_repeated_pass_gets_its_own_numbered_trace() {
        assert_eq!(trace_pass_name("plan", 1), "plan");
        assert_eq!(trace_pass_name("plan", 2), "plan:2");
        assert_eq!(trace_pass_name("implement", 3), "implement:3");
        // Readers group by the name before ':' (analytics, the run page).
        assert_eq!(trace_pass_name("plan", 2).split(':').next(), Some("plan"));
    }
}

/// The run's own checkpoint item.
fn run_checkpoint_key(run_id: &str) -> String {
    format!("RUN#{run_id}")
}

/// The checkpoint of one repository's pipeline in a multi-repo run: kept
/// apart from the run's own, so the run's resume never takes another
/// repository's branch for its own (a compare of that branch in the run's
/// repository is a 404: the branch was only ever made in the other one).
pub(crate) fn repo_checkpoint_key(run_id: &str, owner: &str, repo: &str) -> String {
    format!(
        "RUN#{run_id}#REPO#{}/{}",
        owner.to_lowercase(),
        repo.to_lowercase()
    )
}

/// Save a checkpoint after a pass completes so runs can resume on Lambda timeout.
pub(crate) async fn save_checkpoint(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    last_pass: &str,
    branch: &str,
    review_cycle: u8,
    usage: &TokenUsage,
) {
    save_checkpoint_at(
        state,
        team_id,
        &run_checkpoint_key(run_id),
        last_pass,
        branch,
        review_cycle,
        usage,
    )
    .await
}

/// One repository's pipeline checkpoint in a multi-repo run
/// ([`repo_checkpoint_key`]).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn save_repo_checkpoint(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    owner: &str,
    repo: &str,
    last_pass: &str,
    branch: &str,
    usage: &TokenUsage,
) {
    save_checkpoint_at(
        state,
        team_id,
        &repo_checkpoint_key(run_id, owner, repo),
        last_pass,
        branch,
        0,
        usage,
    )
    .await
}

/// [`save_repo_checkpoint`]'s checkpoint, when there is one.
pub(crate) async fn load_repo_checkpoint(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    owner: &str,
    repo: &str,
) -> Option<(String, String, u8)> {
    load_checkpoint_at(state, team_id, &repo_checkpoint_key(run_id, owner, repo)).await
}

/// The branch this run already works on in one of its repositories, whoever
/// its commits name: what the person's machine wrote is theirs by author,
/// and the run's own work all the same. `None` in a run's first step there.
pub(crate) async fn repo_branch_of_run(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    owner: &str,
    repo: &str,
) -> Option<String> {
    if !msg.same_run() {
        return None;
    }
    load_repo_checkpoint(state, &msg.team_id, run_id, owner, repo)
        .await
        .map(|(_, branch, _)| branch)
        .filter(|b| !b.is_empty())
}

/// The run's checkpoint goes back to its plan (recovery): the next step
/// starts the pass again from the plan it already has, never planning
/// again. Its token counts and step marks are kept.
pub(crate) async fn checkpoint_back_to_plan(state: &WorkerState, team_id: &str, run_id: &str) {
    if state.config.checkpoints_table_name.is_empty() {
        return;
    }
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.checkpoints_table_name)
        .key("team_id", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S(run_checkpoint_key(run_id)))
        .update_expression("SET last_pass = :lp, branch = :b REMOVE gate, gate_carry")
        .expression_attribute_values(":lp", AttributeValue::S("plan".into()))
        .expression_attribute_values(":b", AttributeValue::S(String::new()))
        .send()
        .await
    {
        warn!(run_id, error = %e, "Could not move the checkpoint back to the plan");
    }
}

async fn save_checkpoint_at(
    state: &WorkerState,
    team_id: &str,
    sk: &str,
    last_pass: &str,
    branch: &str,
    review_cycle: u8,
    usage: &TokenUsage,
) {
    if state.config.checkpoints_table_name.is_empty() {
        return;
    }
    let now = chrono::Utc::now().timestamp() as u64;
    let ttl = now + 7 * 86400; // 7 day TTL

    // An update, not a put: the step's progress mark lives on this item
    // too (see `steps`). The gate a fresh step resumes at survives only the
    // passes it follows (implement, security); any other pass (a new
    // implement start, the PR) clears it.
    let keeps_gate = matches!(last_pass, "implement" | "security");
    let expr = format!(
        "SET last_pass = :lp, branch = :b, review_cycle = :rc, #tin = :ti, \
         #tout = :to, cache_read = :cr, cache_write = :cw, #cost = :c, \
         updated_at = :u, #ttl = :ttl{}",
        if keeps_gate {
            ""
        } else {
            " REMOVE gate, gate_carry, plan_state"
        }
    );
    if let Err(e) = state
        .dynamo
        .update_item()
        .table_name(&state.config.checkpoints_table_name)
        .key("team_id", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S(sk.to_string()))
        .update_expression(expr)
        .expression_attribute_names("#ttl", "ttl")
        .expression_attribute_names("#tin", "tokens_in")
        .expression_attribute_names("#tout", "tokens_out")
        .expression_attribute_names("#cost", "cost_usd")
        .expression_attribute_values(":lp", AttributeValue::S(last_pass.to_string()))
        .expression_attribute_values(":b", AttributeValue::S(branch.to_string()))
        .expression_attribute_values(":rc", attr_n(review_cycle as u64))
        .expression_attribute_values(":ti", attr_n(usage.input_tokens))
        .expression_attribute_values(":to", attr_n(usage.output_tokens))
        .expression_attribute_values(":cr", attr_n(usage.cache_read_tokens))
        .expression_attribute_values(":cw", attr_n(usage.cache_write_tokens))
        .expression_attribute_values(":c", attr_n(format!("{:.6}", usage.estimated_cost())))
        .expression_attribute_values(":u", attr_n(now))
        .expression_attribute_values(":ttl", attr_n(ttl))
        .send()
        .await
    {
        warn!(error = %e, "Failed to save checkpoint after {last_pass}");
    }
}

/// The checkpoint a Retry takes up from the run it retries: one that has
/// work on a branch. A run stopped before its work finished implements on,
/// on that branch, also when a person's commits are there.
pub(crate) fn retry_checkpoint(prev: Option<(String, String, u8)>) -> Option<(String, String, u8)> {
    prev.filter(|(last, branch, _)| {
        !branch.is_empty()
            && matches!(
                last.as_str(),
                "implement_started" | "implement" | "security" | "pr" | "test" | "review"
            )
    })
}

/// How the pull request with the branch's commits ended, when nothing goes on
/// from them: merged, or closed when it isn't CoderHelm's own. `head` is the
/// branch's commit: an older pull request says nothing about newer ones.
fn branch_is_over(closed: &[serde_json::Value], head: &str) -> Option<&'static str> {
    let mut of = closed
        .iter()
        .filter(|p| !head.is_empty() && p["head"]["sha"] == head);
    if of.clone().any(|p| p["merged_at"].is_string()) {
        return Some("merged");
    }
    let own = |p: &serde_json::Value| is_own_login(p["user"]["login"].as_str().unwrap_or(""));
    of.any(|p| !own(p)).then_some("closed")
}

/// [`branch_is_over`] as GitHub says now. A branch with an open pull request
/// isn't over, and one GitHub says nothing about is kept.
async fn how_it_ended(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    branch: &str,
) -> Option<&'static str> {
    let read = async {
        if github
            .find_open_pr_for_branch(owner, repo, branch)
            .await?
            .is_some()
        {
            return Ok(None);
        }
        let head = github.get_ref(owner, repo, branch).await?;
        let closed = github.closed_pulls_from(owner, repo, branch).await?;
        Ok(branch_is_over(&closed, &head))
    };
    let read: Result<_, Box<dyn std::error::Error + Send + Sync>> = read.await;
    read.unwrap_or_else(|e| {
        warn!(branch, error = %e, "Retry: the branch's pull requests couldn't be read; its work is kept");
        None
    })
}

/// A Retry (`resume_from`) of a run that has work on a branch: that run's
/// checkpoint, saved as this run's (so a continuation of this run keeps
/// it), when the earlier plan and the branch are still there.
async fn inherited_checkpoint(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    usage: &TokenUsage,
) -> Option<(String, String, u8)> {
    let prev = msg
        .resume_from
        .as_deref()
        .filter(|r| !msg.same_run() && !r.is_empty() && *r != run_id)?;
    let (last, branch, cycle) = retry_checkpoint(load_checkpoint(state, &msg.team_id, prev).await)?;
    // The plan the work was made against, and the branch holding it.
    load_run_plan(state, msg, prev).await?;
    // Only a branch GitHub says is gone is left: a read that failed is no
    // reason to leave the work on it.
    if recover::branch_missing(github, &msg.repo_owner, &msg.repo_name, &branch).await {
        return None;
    }
    // What was coded on it is in the base already, or its owner put it away.
    if last == "implement_started" {
        if let Some(how) = how_it_ended(github, &msg.repo_owner, &msg.repo_name, &branch).await {
            let line = format!(
                "Retry: the pull request from `{branch}` was {how}, so this run doesn't go on from it."
            );
            add_progress_note(state, &msg.team_id, run_id, &line).await;
            return None;
        }
    }
    save_checkpoint(state, &msg.team_id, run_id, &last, &branch, cycle, usage).await;
    info!(run_id, retried = %prev, last_pass = %last, branch = %branch, "Retry: going on from the earlier run's finished work");
    let line = match last.as_str() {
        "implement_started" => format!("Retry: going on from the work on `{branch}`"),
        _ => format!(
            "Retry: the work on `{branch}` is done; going on from it to the checks and the pull request"
        ),
    };
    add_progress_note(state, &msg.team_id, run_id, &line).await;
    Some((last, branch, cycle))
}

/// Load an existing checkpoint for a run (if any).
pub(crate) async fn load_checkpoint(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
) -> Option<(String, String, u8)> {
    load_checkpoint_at(state, team_id, &run_checkpoint_key(run_id)).await
}

async fn load_checkpoint_at(
    state: &WorkerState,
    team_id: &str,
    sk: &str,
) -> Option<(String, String, u8)> {
    read_checkpoint_at(state, team_id, sk).await.ok().flatten()
}

/// A run's checkpoint, told apart from one that couldn't be read.
pub(crate) async fn read_checkpoint(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
) -> Result<Option<(String, String, u8)>, String> {
    read_checkpoint_at(state, team_id, &run_checkpoint_key(run_id)).await
}

async fn read_checkpoint_at(
    state: &WorkerState,
    team_id: &str,
    sk: &str,
) -> Result<Option<(String, String, u8)>, String> {
    if state.config.checkpoints_table_name.is_empty() {
        return Ok(None);
    }
    let read = state
        .dynamo
        .get_item()
        .table_name(&state.config.checkpoints_table_name)
        .key("team_id", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S(sk.to_string()))
        .send()
        .await
        .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())?;
    let text = |k: &str| {
        let v = read.item().and_then(|i| i.get(k));
        v.and_then(|v| v.as_s().ok()).cloned()
    };
    let (Some(last_pass), Some(branch)) = (text("last_pass"), text("branch")) else {
        return Ok(None);
    };
    let review_cycle = read
        .item()
        .and_then(|i| i.get("review_cycle"))
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<u8>().ok())
        .unwrap_or(0);
    Ok(Some((last_pass, branch, review_cycle)))
}

/// Build the progress comment body for the GitHub issue.
fn format_progress(current_phase: &str, run_id: &str) -> String {
    let phases = ["triage", "plan", "implement", "test", "security", "pr"];
    let labels = ["Triage", "Plan", "Implement", "Test", "Security", "PR"];
    let current_idx = phases.iter().position(|p| *p == current_phase);

    let mut rows = String::new();
    for (i, label) in labels.iter().enumerate() {
        let status = match current_idx {
            Some(ci) if i < ci => "✅ Done",
            Some(ci) if i == ci => "🔄 In progress",
            _ => "⏳ Pending",
        };
        rows.push_str(&format!("| {label} | {status} |\n"));
    }

    let app = common::public_urls::app_url_from_env();
    format!(
        "🔄 **CoderHelm is working on this**\n\n| Step | Status |\n|-------|--------|\n{rows}\n[View the run]({app}/runs/detail?id={run_id})"
    )
}

/// Progress on a GitHub issue (`issue`): status for nobody, so the layer
/// keeps it off the thread (and drops an earlier one).
async fn update_progress_comment(
    github: &crate::clients::github::GitHubClient,
    owner: &str,
    repo: &str,
    issue: Option<u64>,
    phase: &str,
    run_id: &str,
) {
    if let Some(n) = issue {
        let say =
            common::conversation::Say::status("run", format_progress(phase, run_id)).for_nobody();
        if let Err(e) = crate::passes::conversation::github(github, owner, repo, n, say).await {
            tracing::warn!(error = %e, "Failed to update progress on the issue");
        }
    }
}

/// After a run: for each set limit on its own, email the team once a month
/// when it passes 80% and once when it reaches 100%.
async fn check_token_usage_warning(state: &WorkerState, team_id: &str, _usage: &TokenUsage) {
    use common::token_limits::{warning_level, warning_sk};

    check_daily_usage_alarm(state, team_id).await;

    let Ok(limits) =
        common::token_limits::load(&state.dynamo, &state.config.settings_table_name, team_id).await
    else {
        return;
    };
    if limits.is_empty() {
        return;
    }

    let month = chrono::Utc::now().format("%Y-%m").to_string();
    let Ok(totals) = common::token_limits::load_month_usage(
        &state.dynamo,
        &state.config.analytics_table_name,
        team_id,
        &month,
    )
    .await
    else {
        return;
    };

    for u in limits.uses(&totals) {
        let Some(level) = warning_level(&u) else {
            continue;
        };
        // Once per limit, level and month (prevents spamming).
        let warning_sk = warning_sk(&month, u.kind, level);
        let already_sent = state
            .dynamo
            .get_item()
            .table_name(&state.config.settings_table_name)
            .key(
                "pk",
                aws_sdk_dynamodb::types::AttributeValue::S(team_id.to_string()),
            )
            .key(
                "sk",
                aws_sdk_dynamodb::types::AttributeValue::S(warning_sk.clone()),
            )
            .send()
            .await
            .ok()
            .and_then(|r| r.item().cloned())
            .is_some();
        if already_sent {
            continue;
        }

        let Some(event) = token_warning_event(&month, &u, chrono::Utc::now()) else {
            continue;
        };

        // Mark warning as sent
        let _ = state
            .dynamo
            .put_item()
            .table_name(&state.config.settings_table_name)
            .item(
                "pk",
                aws_sdk_dynamodb::types::AttributeValue::S(team_id.to_string()),
            )
            .item("sk", aws_sdk_dynamodb::types::AttributeValue::S(warning_sk))
            .item(
                "sent_at",
                aws_sdk_dynamodb::types::AttributeValue::S(chrono::Utc::now().to_rfc3339()),
            )
            .send()
            .await;

        if let Err(e) = email::send_notification(state, team_id, event).await {
            error!("Failed to send token warning email: {e}");
        }
    }
}

/// The day's new tokens (uncached input plus output) in a team's analytics
/// item for `day` (`YYYY-MM-DD`).
async fn day_new_tokens(state: &WorkerState, team_id: &str, day: &str) -> Option<u64> {
    let out = state
        .dynamo
        .get_item()
        .table_name(&state.config.analytics_table_name)
        .key("team_id", attr_s(team_id))
        .key("period", attr_s(&format!("DAY#{day}")))
        .send()
        .await
        .ok()?;
    let t = common::usage::UsageTotals::from_item(out.item());
    Some(t.tokens_in_uncached + t.tokens_out)
}

/// A team's day that is several times its normal one: a warning in the log
/// and one email to the team's admins and owners, once a day. Checked after every run; the first
/// read is the day's marker, so a quiet day costs one read.
async fn check_daily_usage_alarm(state: &WorkerState, team_id: &str) {
    use common::run_limits::{usage_alarm, ALARM_DAYS, ALARM_FLOOR_TOKENS};
    let now = chrono::Utc::now();
    let day = now.format("%Y-%m-%d").to_string();
    let marker = format!("USAGE_ALARM#{day}");
    let sent = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s(&marker))
        .send()
        .await
        .ok()
        .is_some_and(|r| r.item().is_some());
    if sent {
        return;
    }
    let Some(today) = day_new_tokens(state, team_id, &day).await else {
        return;
    };
    if today < ALARM_FLOOR_TOKENS {
        return;
    }
    let mut earlier = Vec::with_capacity(ALARM_DAYS);
    for back in 1..=ALARM_DAYS as i64 {
        let d = (now - chrono::Duration::days(back))
            .format("%Y-%m-%d")
            .to_string();
        earlier.push(day_new_tokens(state, team_id, &d).await.unwrap_or(0));
    }
    let Some(median) = usage_alarm(today, &earlier) else {
        return;
    };
    // Once a day: the marker first, so two runs ending together send one.
    let ttl = (now + chrono::Duration::days(3)).timestamp();
    let first = state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", attr_s(team_id))
        .item("sk", attr_s(&marker))
        .item("sent_at", attr_s(&now.to_rfc3339()))
        .item(
            "ttl",
            aws_sdk_dynamodb::types::AttributeValue::N(ttl.to_string()),
        )
        .condition_expression("attribute_not_exists(sk)")
        .send()
        .await
        .is_ok();
    if !first {
        return;
    }
    warn!(
        team_id,
        today,
        median,
        marker = "TEAM_DAY_USAGE_ALARM",
        "A team's day usage is several times its normal"
    );
    let event = crate::clients::email::EmailEvent::TokenSpend {
        headline: "Today's token use is several times a normal day's".to_string(),
        detail: format!(
            "{} new tokens so far today; a normal day uses {}. A run may be looping; runs that \
             use too much stop and wait.",
            format_tokens(today),
            format_tokens(median)
        ),
    };
    if let Err(e) = email::send_notification(state, team_id, event).await {
        error!("Failed to send the daily usage alarm email: {e}");
    }
}

fn format_tokens(n: u64) -> String {
    if n >= 1_000_000 {
        format!("{:.1}M", n as f64 / 1_000_000.0)
    } else if n >= 1_000 {
        format!("{:.1}K", n as f64 / 1_000.0)
    } else {
        n.to_string()
    }
}

/// The email for one limit at its warning level (100% reached, or 95% or
/// 80% with the day it runs out at this month's pace), each once a month.
fn token_warning_event(
    month: &str,
    u: &common::token_limits::LimitUse,
    now: chrono::DateTime<chrono::Utc>,
) -> Option<crate::clients::email::EmailEvent> {
    use crate::clients::email::EmailEvent;
    let limit_name = match u.kind {
        common::token_limits::LimitKind::Legacy { .. } => "token".to_string(),
        k => k.label().to_string(),
    };
    match common::token_limits::warning_level(u)? {
        100 => Some(EmailEvent::TokenLimitReached {
            month: month.to_string(),
            limit_name,
            used_tokens: format_tokens(u.used),
            limit_tokens: format_tokens(u.max),
        }),
        _ => Some(EmailEvent::TokenWarning80 {
            month: month.to_string(),
            limit_name,
            used_tokens: format_tokens(u.used),
            limit_tokens: format_tokens(u.max),
            usage_pct: u.pct().min(99) as u8,
            pace: common::token_room::pace_line(u.used, u.max, now),
        }),
    }
}

#[cfg(test)]
mod token_limit_tests {
    use super::{budget_reason, token_warning_event};
    use crate::clients::email::EmailEvent;
    use common::token_limits::{LimitKind, LimitUse};

    fn at(kind: LimitKind, used: u64, max: u64) -> LimitUse {
        LimitUse { kind, max, used }
    }

    fn now() -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339("2026-10-21T00:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc)
    }

    /// 80% and 95% each warn once, with the day the limit runs out at this
    /// month's pace.
    #[test]
    fn warnings_at_80_and_95_say_when_the_limit_runs_out() {
        // 80% in 20 days: out on the 26th.
        match token_warning_event(
            "2026-10",
            &at(LimitKind::NewTokens, 32_000_000, 40_000_000),
            now(),
        ) {
            Some(EmailEvent::TokenWarning80 {
                usage_pct, pace, ..
            }) => {
                assert_eq!(usage_pct, 80);
                assert!(pace.contains("runs out on Oct 26, 00:00 UTC"), "{pace}");
            }
            _ => panic!("expected an 80% warning"),
        }
        match token_warning_event(
            "2026-10",
            &at(LimitKind::NewTokens, 38_200_000, 40_000_000),
            now(),
        ) {
            Some(EmailEvent::TokenWarning80 {
                usage_pct, pace, ..
            }) => {
                assert_eq!(usage_pct, 95);
                assert!(pace.contains("runs out on Oct 21"), "{pace}");
            }
            _ => panic!("expected a 95% warning"),
        }
        assert_ne!(
            common::token_limits::warning_sk("2026-10", LimitKind::NewTokens, 80),
            common::token_limits::warning_sk("2026-10", LimitKind::NewTokens, 95)
        );
    }

    #[test]
    fn the_reason_names_the_limit_reached() {
        let r = budget_reason(&at(LimitKind::CacheRead, 60, 50));
        assert!(
            r.starts_with("Monthly cache read tokens limit exceeded (60 / 50"),
            "{r}"
        );
        let r = budget_reason(&at(LimitKind::NewTokens, 9, 9));
        assert!(r.contains("new tokens limit"), "{r}");
        // The old single limit keeps its wording.
        let r = budget_reason(&at(
            LimitKind::Legacy {
                counts_cache: false,
            },
            12,
            10,
        ));
        assert!(
            r.starts_with("Monthly token limit exceeded (12 / 10 tokens)."),
            "{r}"
        );
    }

    #[test]
    fn warnings_go_out_per_limit_at_80_and_100() {
        assert!(
            token_warning_event("2026-10", &at(LimitKind::CacheWrite, 79, 100), now()).is_none()
        );
        match token_warning_event("2026-10", &at(LimitKind::CacheWrite, 85, 100), now()) {
            Some(EmailEvent::TokenWarning80 {
                limit_name,
                usage_pct,
                ..
            }) => {
                assert_eq!(limit_name, "cache write tokens");
                assert_eq!(usage_pct, 85);
            }
            _ => panic!("expected an 80% warning"),
        }
        match token_warning_event(
            "2026-10",
            &at(LimitKind::NewTokens, 3_000_000, 2_000_000),
            now(),
        ) {
            Some(EmailEvent::TokenLimitReached {
                limit_name,
                used_tokens,
                limit_tokens,
                ..
            }) => {
                assert_eq!(limit_name, "new tokens");
                assert_eq!(used_tokens, "3.0M");
                assert_eq!(limit_tokens, "2.0M");
            }
            _ => panic!("expected a limit-reached email"),
        }
        match token_warning_event(
            "2026-10",
            &at(LimitKind::Legacy { counts_cache: true }, 100, 100),
            now(),
        ) {
            Some(EmailEvent::TokenLimitReached { limit_name, .. }) => {
                assert_eq!(limit_name, "token")
            }
            _ => panic!("expected a limit-reached email"),
        }
    }
}

/// Look up Jira project → repo mapping from DynamoDB.
async fn lookup_jira_project_repo(
    state: &WorkerState,
    team_id: &str,
    project_key: &str,
) -> Option<String> {
    let result = state
        .dynamo
        .get_item()
        .table_name(&state.config.jira_config_table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s(&format!("JIRA#PROJECT#{project_key}")))
        .send()
        .await
        .ok()?
        .item?;

    result
        .get("repo")
        .and_then(|v| v.as_s().ok())
        .filter(|s| !s.is_empty())
        .cloned()
}

/// Result of looking up the cached plan for a ticket.
struct PlanLookup {
    /// The cached plan, when the ticket is unchanged and every file exists.
    plan: Option<plan::PlanResult>,
    /// True only when a stored context hash exists AND differs from the
    /// current ticket's hash: a real ticket edit.
    hash_changed: bool,
    /// The ticket text (title + body) the cached plan was built from, when
    /// the ticket changed and that text was saved.
    previous_ticket_text: Option<String>,
}

/// The text kept at `key`. A read that fails is tried again: what is there
/// isn't taken for gone.
async fn read_s3_text(state: &WorkerState, key: &str) -> Option<String> {
    read_saved(state, key).await.ok().flatten()
}

/// A saved file: `None` when there is none, an error when it couldn't be
/// read, tried three times.
async fn read_saved(state: &WorkerState, key: &str) -> Result<Option<String>, ()> {
    for tries_left in (0..3).rev() {
        let read = state.s3.get_object();
        let read = read.bucket(&state.config.bucket_name).key(key).send().await;
        let failed = match read {
            Ok(there) => match there.body.collect().await {
                Ok(bytes) => return Ok(String::from_utf8(bytes.to_vec()).ok()),
                Err(e) => e.to_string(),
            },
            Err(e) => {
                let status = e.raw_response().map(|r| r.status().as_u16());
                if status == Some(403) {
                    warn!(key, "A saved file is missing or not allowed");
                }
                if matches!(status, Some(403 | 404)) {
                    return Ok(None);
                }
                aws_sdk_s3::error::DisplayErrorContext(&e).to_string()
            }
        };
        warn!(key, tries_left, error = %failed, "A saved file couldn't be read");
        if tries_left > 0 {
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        }
    }
    Err(())
}

/// Load an existing plan from S3 if one was already generated for this ticket.
/// `plan` is None if no plan exists, any file is missing, or the ticket changed.
async fn load_existing_plan(
    state: &WorkerState,
    team_id: &str,
    ticket_id: &str,
    repo_owner: &str,
    repo_name: &str,
    context_hash: &str,
    plan_key: &str,
) -> PlanLookup {
    let prefix = openspec_prefix(team_id, ticket_id, repo_owner, repo_name);

    // Check if ticket context has changed (body, images, etc.)
    let hash_key = format!("{prefix}/context_hash.txt");
    if let Some(stored_hash) = read_s3_text(state, &hash_key).await {
        if stored_hash.trim() != context_hash {
            info!("Ticket context changed (hash mismatch) — forcing re-plan");
            let previous_ticket_text =
                read_s3_text(state, &format!("{prefix}/{}", plan::TICKET_TEXT_FILE))
                    .await
                    .filter(|t| !t.trim().is_empty());
            return PlanLookup {
                plan: None,
                hash_changed: true,
                previous_ticket_text,
            };
        }
    }

    // Reused only when the plan was made under the same key (same ticket,
    // lessons, history and planner) AND carries the decision on where the
    // fix belongs that plans must now have.
    let stored_key = read_s3_text(state, &format!("{prefix}/{}", plan::PLAN_KEY_FILE)).await;
    let plan = match stored_key {
        Some(_) if saved_plan_dropped(state, team_id, &prefix).await => {
            info!("Cached plan was dropped — re-planning");
            None
        }
        Some(k) if k.trim() == plan_key => load_cached_plan_files(state, &prefix, None)
            .await
            .filter(|p| {
                let decided = p.fix.is_some();
                if !decided {
                    info!("Cached plan has no decision on where the fix belongs — re-planning");
                }
                decided
            }),
        Some(_) => {
            info!("Cached plan was made under a different key (lessons, history or planner changed) — re-planning");
            None
        }
        None => None,
    };
    PlanLookup {
        plan,
        hash_changed: false,
        previous_ticket_text: None,
    }
}

/// Whether the plan saved under `prefix` is not to be taken up again
/// (`plan::is_dropped`). One from before the run file existed is.
async fn saved_plan_dropped(state: &WorkerState, team_id: &str, prefix: &str) -> bool {
    match read_s3_text(state, &format!("{prefix}/{}", plan::PLAN_RUN_FILE)).await {
        Some(owner) => plan::is_dropped(state, team_id, &owner).await,
        None => false,
    }
}

/// One run's triage, kept so a continuation of the run carries on with it.
#[derive(serde::Serialize, serde::Deserialize)]
struct RunTriage {
    triage: triage::TriageResult,
    /// Read by rule because a person's machine was to plan the run: the
    /// cloud reads the ticket properly before it plans in its place.
    #[serde(default)]
    for_machine: bool,
    #[serde(default)]
    used_mcp_ids: Vec<String>,
}

/// A run's own triage and plan, for its continuation.
pub(crate) struct OwnPlan {
    triage: triage::TriageResult,
    used_mcp_ids: Vec<String>,
    pub(crate) plan: plan::PlanResult,
}

/// Where a run's triage is kept: per run, so another run of the ticket
/// never reads it.
fn run_triage_key(team_id: &str, ticket_id: &str, run_id: &str) -> String {
    format!(
        "teams/{team_id}/runs/{}/run_state/{run_id}/triage.json",
        ticket_id.to_lowercase()
    )
}

async fn save_run_triage(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    triage: &triage::TriageResult,
    used_mcp_ids: &[String],
    for_machine: bool,
) {
    let Ok(json) = serde_json::to_string(&serde_json::json!({
        "triage": triage,
        "for_machine": for_machine,
        "used_mcp_ids": used_mcp_ids,
    })) else {
        return;
    };
    if let Err(e) = state
        .s3
        .put_object()
        .bucket(&state.config.bucket_name)
        .key(run_triage_key(&msg.team_id, &msg.ticket_id, run_id))
        .body(json.into_bytes().into())
        .content_type("application/json")
        .send()
        .await
    {
        warn!(run_id, error = %e, "Could not keep the run's triage for a continuation");
    }
}

/// The plan check's gaps still open on a plan's decision.
fn open_gaps_of(plan: &plan::PlanResult) -> Vec<String> {
    plan.fix
        .as_ref()
        .map(|d| d.open_gaps.clone())
        .unwrap_or_default()
}

/// This run's own triage, as the run kept it for a continuation.
async fn load_run_triage(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
) -> Option<RunTriage> {
    serde_json::from_str(
        &read_s3_text(state, &run_triage_key(&msg.team_id, &msg.ticket_id, run_id)).await?,
    )
    .ok()
}

/// This run's own triage and plan, when the cached plan files in the run's
/// repo were written (or taken up) by this very run. None otherwise: the
/// continuation then triages and plans as a fresh run would.
pub(crate) async fn load_run_plan(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
) -> Option<OwnPlan> {
    let saved = load_run_triage(state, msg, run_id).await?;
    let prefix = openspec_prefix(
        &msg.team_id,
        &msg.ticket_id,
        &msg.repo_owner,
        &msg.repo_name,
    );
    let owner = read_s3_text(state, &format!("{prefix}/{}", plan::PLAN_RUN_FILE)).await?;
    if owner.trim() != run_id {
        info!(run_id, plan_run = %owner.trim(), "Cached plan belongs to another run — planning again");
        return None;
    }
    if plan::is_dropped(state, &msg.team_id, run_id).await {
        info!(run_id, "The run dropped its plan — planning again");
        return None;
    }
    let had = plan_continue::repos_of(state, &msg.team_id, run_id).await;
    let plan = load_cached_plan_files(state, &prefix, had.as_ref()).await?;
    if plan.tasks.trim().is_empty() {
        return None;
    }
    Some(OwnPlan {
        triage: saved.triage,
        used_mcp_ids: saved.used_mcp_ids,
        plan,
    })
}

/// Puts the real ticket's context hash back on the cached plan after a
/// re-plan whose ticket text carried a planning note.
async fn restore_plan_hash(state: &WorkerState, msg: &TicketMessage, context_hash: &str) {
    let prefix = openspec_prefix(
        &msg.team_id,
        &msg.ticket_id,
        &msg.repo_owner,
        &msg.repo_name,
    );
    let _ = state
        .s3
        .put_object()
        .bucket(&state.config.bucket_name)
        .key(format!("{prefix}/context_hash.txt"))
        .body(context_hash.as_bytes().to_vec().into())
        .content_type("text/plain")
        .send()
        .await;
}

/// A repo switch the ticket's named repo refused
/// (`repo_pick::switch_blocked`): the run stays, and its page says so.
async fn stay_in_named_repo(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    named: &str,
    suggested: &str,
    reason: &str,
) {
    let here = format!("{}/{}", msg.repo_owner, msg.repo_name);
    warn!(
        run_id,
        suggested = %suggested,
        repo = %here,
        named = %named,
        "Repo check suggests another repo, but the ticket names this one — staying"
    );
    add_progress_note(
        state,
        &msg.team_id,
        run_id,
        &format!(
            "Stayed in {here}: the ticket names {named} as its repo ({} only suggested {suggested})",
            if reason.is_empty() {
                "the repo check"
            } else {
                reason
            },
        ),
    )
    .await;
}

/// Moves the run to `repo` before anything is built: the message, its
/// default branch and the run record. No branch is made here. False when
/// `repo` isn't `owner/name`, or when the move would leave the repo the
/// ticket names (`named`).
async fn switch_run_repo(
    state: &WorkerState,
    msg: &mut TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    repo: &str,
    reason: &str,
    named: Option<&str>,
) -> bool {
    let Some((owner, name)) = repo
        .split_once('/')
        .filter(|(o, n)| !o.is_empty() && !n.is_empty())
    else {
        return false;
    };
    if let Some(named) = repo_pick::switch_blocked(named, repo) {
        stay_in_named_repo(state, msg, run_id, named, repo, reason).await;
        return false;
    }
    warn!(
        run_id,
        from = %format!("{}/{}", msg.repo_owner, msg.repo_name),
        to = %repo,
        "Plan belongs in another repo — switching before planning is final"
    );
    msg.repo_owner = owner.to_string();
    msg.repo_name = name.to_string();
    msg.base_branch = github
        .get_default_branch(owner, name)
        .await
        .unwrap_or_else(|_| "main".to_string());
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(&msg.team_id))
        .key("run_id", attr_s(run_id))
        .update_expression("SET repo = :r, team_repo = :tr, base_branch = :b")
        .expression_attribute_values(":r", attr_s(repo))
        .expression_attribute_values(":tr", attr_s(&format!("{}#{repo}", msg.team_id)))
        .expression_attribute_values(":b", attr_s(&msg.base_branch))
        .send()
        .await;
    add_progress_note(
        state,
        &msg.team_id,
        run_id,
        &format!(
            "Switched to {repo} ({}) — planning again there",
            if reason.is_empty() {
                "repo routing"
            } else {
                reason
            }
        ),
    )
    .await;
    true
}

/// The plan files cached for a run's ticket and repository (for a round on
/// its pull request, which judges the branch against the plan again).
pub(crate) async fn run_plan_files(
    state: &WorkerState,
    msg: &TicketMessage,
) -> Option<plan::PlanResult> {
    plan_files_of(
        state,
        &msg.team_id,
        &msg.ticket_id,
        &msg.repo_owner,
        &msg.repo_name,
    )
    .await
}

/// The plan files cached for a ticket and repository, by their names: for a
/// round that has the run's record and no ticket message. `None` when the
/// ticket is unknown or no plan with tasks is cached.
pub(crate) async fn plan_files_of(
    state: &WorkerState,
    team_id: &str,
    ticket_id: &str,
    owner: &str,
    repo: &str,
) -> Option<plan::PlanResult> {
    if ticket_id.trim().is_empty() {
        return None;
    }
    let prefix = openspec_prefix(team_id, ticket_id, owner, repo);
    load_cached_plan_files(state, &prefix, None)
        .await
        .filter(|p| !p.tasks.trim().is_empty())
}

/// Whether a cached plan file may be empty and the plan still whole: a plan
/// that codes nothing (an audit, findings) writes no spec, and may write no
/// design. Only the proposal and the tasks make a plan. A plan once held
/// eight follow-up drafts in its proposal and an empty spec.md; every read
/// of it came back "no plan", so a Retry planned again and filed the drafts
/// a second time in other words.
fn may_be_empty(name: &str) -> bool {
    matches!(name, "spec.md" | "design.md")
}

/// `had`: the repositories the plan's run recorded, for a saved list that
/// lost them (`plan_whole`).
async fn load_cached_plan_files(
    state: &WorkerState,
    prefix: &str,
    had: Option<&common::plan_repos::PlanRepos>,
) -> Option<plan::PlanResult> {
    let mut files = std::collections::HashMap::new();
    for name in &["proposal.md", "design.md", "tasks.md", "spec.md"] {
        let text = read_s3_text(state, &format!("{prefix}/{name}")).await?;
        if text.trim().is_empty() && !may_be_empty(name) {
            return None;
        }
        files.insert(*name, text);
    }

    let mut tasks = files.remove("tasks.md").unwrap_or_default();
    let proposal = files.remove("proposal.md").unwrap_or_default();
    if let Some(whole) = plan_whole::whole_again(state, prefix, &proposal, &tasks, had).await {
        tasks = whole;
    }
    Some(plan::PlanResult {
        proposal,
        design: files.remove("design.md").unwrap_or_default(),
        // A plan across repositories is one after it is read back too: a
        // later step that lost them worked in one repository only.
        repo_tasks: plan::repo_tasks_of(&tasks),
        tasks,
        spec: files.remove("spec.md").unwrap_or_default(),
        fix: read_s3_text(state, &format!("{prefix}/{}", fix_location::FILE))
            .await
            .and_then(|t| serde_json::from_str(&t).ok()),
    })
}

/// Adversarial test pass — an LLM reads the diff and modified files looking for
/// bugs, broken syntax, missing error handling, and destructive deletions.
/// Returns empty string if clean, or a description of issues for the implement agent to fix.
#[allow(clippy::too_many_arguments)]
async fn adversarial_test(
    state: &WorkerState,
    msg: &TicketMessage,
    github: &crate::clients::github::GitHubClient,
    plan: &plan::PlanResult,
    branch: &str,
    provider: &crate::agent::provider::ModelProvider,
    usage: &mut TokenUsage,
    file_cache: &FileCache,
    files_modified: &[String],
    run_id: &str,
) -> String {
    use crate::agent::llm;
    use crate::agent::provider;

    let files_list = files_modified.join(", ");
    let openspec_block = format_openspec_summary(plan);

    let system = format!(
        "You are an adversarial code tester for {owner}/{repo}. \
         Your job is to find REAL bugs that would break the build or cause runtime errors. \
         You are READ-ONLY — you cannot modify files. You report issues for another agent to fix.",
        owner = msg.repo_owner,
        repo = msg.repo_name,
    );

    let prompt = format!(
        r#"An implementation agent just modified these files: {files_list}
{openspec}
Your job: find bugs that WILL break this code. Use `get_diff` to see all changes, then `read_file` on each modified file to verify the FULL file is correct.

Check for:
1. **Syntax errors** — unbalanced braces/brackets/parens, orphaned catch/else blocks, unclosed strings or template literals
2. **Broken imports** — importing symbols that don't exist or were renamed
3. **Type errors** — wrong argument types, missing required properties, calling methods that don't exist on the type
4. **Destructive deletions** — code that was REMOVED but not replaced with equivalent functionality (e.g. exported functions, API endpoints, event handlers that vanished)
5. **Unreachable code** — code after return/throw statements
6. **Missing error handling** — try without catch, async without await, unhandled promise rejections

Do NOT report:
- Style/formatting issues
- Performance suggestions
- Missing tests
- Anything that's a preference not a bug

Read EVERY modified file in full. Do not skip any.

If you find issues, respond with "ISSUES_FOUND:" followed by a detailed list with file paths and line numbers.
If everything is clean, respond with "CLEAN" and nothing else."#,
        files_list = files_list,
        openspec = openspec_block,
    );

    let tools = review::review_tools();
    let executor = review::ReviewToolExecutor {
        github,
        owner: &msg.repo_owner,
        repo: &msg.repo_name,
        branch,
        base_branch: &msg.base_branch,
        file_cache,
    };

    let mut messages = vec![(
        "user".to_string(),
        vec![serde_json::json!({"type": "text", "text": prompt})],
    )];

    let model_id = provider.primary_model_id();
    let response = match provider::converse(
        state,
        provider,
        common::agent_policy::Agent::Reviewer,
        model_id,
        &system,
        &mut messages,
        &tools,
        &executor,
        usage,
        llm::ConverseOptions {
            max_turns: 15,
            max_tokens: 8192,
            deadline: None,
            effort: None,
        },
        None,
        None,
    )
    .await
    {
        Ok(r) => r,
        Err(e) => {
            tracing::warn!(run_id, error = %e, "Adversarial test errored — skipping");
            return String::new();
        }
    };

    tracing::info!(
        run_id,
        "Adversarial test result: {}",
        common::truncate_str(&response, 200)
    );

    // Fail-closed: unparseable output cannot vouch for the diff.
    if common::parse_verdict(&response, "CLEAN", "ISSUES_FOUND") == common::Verdict::Pass {
        String::new()
    } else {
        format!(
            "CRITICAL: An adversarial tester found the following bugs in your implementation. \
             Read each file mentioned, verify the issue, and fix it. \
             Do NOT remove existing functionality — only fix what's broken.\n\n{}",
            response
        )
    }
}

#[cfg(test)]
mod sanitize_error_tests {
    use super::sanitize_error;

    #[test]
    fn strips_any_model_id() {
        let out = sanitize_error("Anthropic API error 400 (model=claude-opus-5-5): bad model claude-fable-5-1, try claude-sonnet-5-5.");
        assert!(!out.contains("claude-"), "{out}");
        assert!(
            out.starts_with("An error occurred during processing"),
            "{out}"
        );
    }

    #[test]
    fn strips_bedrock_model_ids() {
        let out = sanitize_error(
            "Bedrock error on us.anthropic.claude-opus-5-5, fell back from \
             global.anthropic.claude-haiku-4-5-20251001-v1:0.",
        );
        assert!(!out.contains("claude-"), "{out}");
        assert!(!out.contains("anthropic."), "{out}");
    }
}

#[cfg(test)]
mod ci_outcome_tests {
    use super::CiOutcome;

    #[test]
    fn each_outcome_updates_only_its_own_fields() {
        assert_eq!(
            CiOutcome::FixAttempt.update_expression(),
            "ADD ci_fix_attempts :one SET ci_last = :failed"
        );
        assert_eq!(
            CiOutcome::FixCommitted.update_expression(),
            "ADD ci_fix_commits :one SET ci_fixes_at = list_append(if_not_exists(ci_fixes_at, :empty), :at)"
        );
        assert_eq!(
            CiOutcome::Passed.update_expression(),
            "SET ci_last = :passed"
        );
        assert_eq!(
            CiOutcome::HandedOff(super::GaveUp::Budget).update_expression(),
            "SET handed_off_at = if_not_exists(handed_off_at, :now), ci_end = :why"
        );
        assert_eq!(
            CiOutcome::PassedAfterRerun.update_expression(),
            "SET ci_last = :passed, ci_flaky = :yes"
        );
        assert_eq!(
            CiOutcome::Rerun("h".into()).update_expression(),
            "ADD ci_reruns :one SET ci_rerun_heads = list_append(if_not_exists(ci_rerun_heads, :empty), :head)"
        );
        assert_eq!(
            CiOutcome::RedOnBase(vec![]).update_expression(),
            "SET ci_red_on_base = :names, ci_last = :failed"
        );
    }

    #[test]
    fn every_hand_off_reason_has_a_stored_name() {
        use super::GaveUp::*;
        let names: Vec<&str> = [Budget, Stalled, NoChange, NoProgress, FixError, RedOnBase]
            .iter()
            .map(|g| g.as_str())
            .collect();
        // The gateway's analytics read these names (routes/analytics.rs).
        assert_eq!(
            names,
            [
                "budget",
                "stalled",
                "no_change",
                "no_progress",
                "fix_error",
                "red_on_base"
            ]
        );
    }
}

#[cfg(test)]
mod branch_keep_tests {
    use super::wip_holds_other_work;
    use crate::clients::github::BranchStart;

    #[test]
    fn a_wip_branch_with_commits_of_its_own_is_never_moved() {
        assert!(wip_holds_other_work(
            &serde_json::json!({"ahead_by": 2, "behind_by": 0})
        ));
        assert!(!wip_holds_other_work(
            &serde_json::json!({"ahead_by": 0, "behind_by": 5})
        ));
        // A compare that doesn't say: never moved.
        assert!(wip_holds_other_work(&serde_json::json!({})));
    }

    /// The observed run said "Created branch" in each of its four steps
    /// while the branch kept an open pull request's commits.
    #[test]
    fn the_branch_note_says_what_happened() {
        assert_eq!(
            BranchStart::Created.note("feature/a", "main"),
            "Created branch feature/a from main"
        );
        let reset = BranchStart::Reset.note("feature/a", "main");
        assert!(reset.starts_with("Restarted branch feature/a from main"));
        assert!(reset.contains("no open pull request"));
        assert!(reset.contains("its commits were dropped"));
        let kept = BranchStart::KeptOpenPr.note("feature/a", "main");
        assert!(kept.contains("continuing from its head, nothing reset"));
        assert!(!kept.contains("Created"));
    }
}

#[cfg(test)]
mod repos_reached_for_tests {
    use super::repos_reached_for;
    use serde_json::json;

    #[test]
    fn a_path_into_another_repo_of_the_org_is_noticed() {
        let log = vec![json!({"role": "assistant", "content": [
            {"type": "tool_use", "name": "read_file", "input": {"path": "acme/tools/skills/debug/SKILL.md"}},
            {"type": "tool_use", "name": "read_file", "input": {"path": "src/app.ts"}},
            {"type": "tool_use", "name": "search_code", "input": {"query": "acme/other/x"}},
            {"type": "tool_use", "name": "read_file", "input": {"path": "acme/api/src/main.rs"}}
        ]})];
        assert_eq!(
            repos_reached_for(&log, "acme", "api"),
            vec!["acme/tools".to_string()]
        );
        assert!(repos_reached_for(&[], "acme", "api").is_empty());
    }
}

#[cfg(test)]
mod ticket_update_tests {
    use super::{format_compare_diff, ticket_text_diff, ticket_update_note};
    use serde_json::json;

    #[test]
    fn diff_marks_removed_added_and_kept_lines() {
        let old = "# Title\n\nShow the badge in red\nKeep footer";
        let new = "# Title\n\nShow the badge in green\nKeep footer\nAdd tooltip";
        let d = ticket_text_diff(old, new);
        assert!(d.contains("- Show the badge in red"));
        assert!(d.contains("+ Show the badge in green"));
        assert!(d.contains("  Keep footer"));
        assert!(d.contains("+ Add tooltip"));
        assert!(!d.contains("- Keep footer"));
    }

    #[test]
    fn diff_of_identical_texts_has_no_changes() {
        assert_eq!(ticket_text_diff("a\nb", "a\nb"), "  a\n  b");
    }

    #[test]
    fn compare_diff_lists_each_file_and_is_bounded() {
        let compare = json!({"files": [
            {"filename": "src/a.rs", "status": "modified", "patch": "@@ -1 +1 @@\n-x\n+y"},
            {"filename": "img.png", "status": "added"}
        ]});
        let d = format_compare_diff(&compare, 10_000);
        assert!(d.contains("--- src/a.rs (modified)"));
        assert!(d.contains("+y"));
        assert!(d.contains("--- img.png (added)"));
        let big = json!({"files": [{"filename": "f", "patch": "x".repeat(50_000)}]});
        assert!(format_compare_diff(&big, 1_000).len() <= 1_100);
    }

    #[test]
    fn update_note_tells_agent_to_update_existing_pr() {
        let n = ticket_update_note(42, Some("# T\n\nold line"), "# T\n\nnew line", "+code");
        assert!(n.contains("UPDATE THE EXISTING PR #42"));
        assert!(n.contains("- old line"));
        assert!(n.contains("+ new line"));
        assert!(n.contains("+code"));
        assert!(n.contains("PR already matches the updated ticket"));
        // Missing previous text still yields a usable note.
        let n = ticket_update_note(7, None, "# T", "");
        assert!(n.contains("previous ticket text was not saved"));
        assert!(n.contains("could not be loaded"));
    }
}

#[cfg(test)]
mod plan_cap_tests {
    use super::*;

    #[test]
    fn counts_only_checklist_task_files() {
        let tasks = "- [ ] src/a.ts: Change the handler (see src/ref.ts for the pattern)\n\
                     - [x] `src/b.ts`: Update import\n\
                     - [ ] src/a.ts: Also add the export\n\
                     Some prose mentioning docs/guide.md\n\
                     - [ ] Verify: nothing";
        let files = plan_task_files(tasks, "acme/web");
        let paths: Vec<&str> = files.iter().map(|f| f.path.as_str()).collect();
        assert_eq!(paths, vec!["src/a.ts", "src/b.ts"]);
    }

    #[test]
    fn created_files_are_marked_new() {
        let tasks = "- [ ] src/new_widget.tsx: Create the widget component\n\
                     - [ ] src/index.ts: Export the widget\n\
                     - [ ] test/widget.test.tsx: New test for the widget";
        let files = plan_task_files(tasks, "acme/web");
        assert!(files[0].is_new);
        assert!(!files[1].is_new);
        assert!(files[2].is_new);
    }

    #[test]
    fn plans_without_a_checklist_fall_back() {
        assert!(
            plan_task_files("Update the handler in src/a.ts and src/b.ts", "acme/web").is_empty()
        );
        assert!(plan_task_files("NO_CHANGES_NEEDED: already done", "acme/web").is_empty());
    }

    #[test]
    fn a_forty_file_plan_is_read_in_full() {
        // Every file a large mechanical ticket needs stays in the plan:
        // nothing caps, trims or narrows it by count.
        let tasks: String = (0..40)
            .map(|i| format!("- [ ] src/blocks/block_{i:02}.ts: [modify] Add the new field\n"))
            .collect();
        let files = plan_task_files(&tasks, "acme/web");
        assert_eq!(files.len(), 40);
        assert!(files.iter().all(|f| !f.is_new));
    }

    #[test]
    fn plans_are_never_limited_by_file_count() {
        // No file-count cap, no narrowed re-plan, no "split the ticket"
        // warning, and the old plan-files workflow setting is never
        // read (stored values are ignored). Built from pieces so this test
        // doesn't match itself.
        let src = include_str!("mod.rs");
        for gone in [
            ["max_plan", "_files"].concat(),
            ["narrow_scope", "_note"].concat(),
            ["over", "_cap"].concat(),
            ["smaller", " tickets"].concat(),
            ["hard cap", " of"].concat(),
            ["Plan scope", " too large"].concat(),
            ["Plan validation", " blocked"].concat(),
        ] {
            assert!(!src.contains(&gone), "{gone} is back in passes/mod.rs");
        }
        let plan_src = include_str!("plan.rs");
        assert!(!plan_src.contains(&["tasks", " maximum"].concat()));
    }
}

#[cfg(test)]
mod git_conventions_tests {
    use super::{is_internal_ticket, is_own_login, own_pr_branch_for_ticket, ticket_tokens};
    use crate::models::{TicketMessage, TicketSource};
    use serde_json::json;

    fn pr(head: &str, title: &str, author: &str) -> serde_json::Value {
        json!({"head": {"ref": head}, "title": title, "user": {"login": author}})
    }

    /// A PR CoderHelm opened under the old default branch, or under an
    /// earlier template (another slug), is found and its branch kept; a
    /// person's PR naming the ticket is not taken for CoderHelm's.
    #[test]
    fn a_rerun_keeps_the_branch_of_its_open_pr_whatever_the_pattern_was() {
        let prs = json!([
            pr(
                "feature/ABC-12-old-title",
                "ABC-12: Old title",
                "coderhelm[bot]"
            ),
            pr("someone/abc-12", "ABC-12 by hand", "a-person"),
        ]);
        assert_eq!(
            own_pr_branch_for_ticket(&prs, "ABC-12").as_deref(),
            Some("feature/ABC-12-old-title")
        );
        let old_default = json!([pr("coderhelm/abc-12", "ABC-12: Fix", "coderhelm[bot]")]);
        assert_eq!(
            own_pr_branch_for_ticket(&old_default, "ABC-12").as_deref(),
            Some("coderhelm/abc-12")
        );
        let human_only = json!([pr("someone/abc-12", "ABC-12 by hand", "a-person")]);
        assert_eq!(own_pr_branch_for_ticket(&human_only, "ABC-12"), None);
        let other_ticket = json!([pr("fix/abc-13", "ABC-13: Other", "coderhelm[bot]")]);
        assert_eq!(own_pr_branch_for_ticket(&other_ticket, "ABC-12"), None);
    }

    #[test]
    fn coderhelm_is_known_by_its_app_login() {
        assert!(is_own_login("coderhelm[bot]"));
        assert!(is_own_login("CoderHelm-dev[bot]"));
        assert!(!is_own_login("a-person"));
        assert!(!is_own_login(""));
    }

    #[test]
    fn e2e_tickets_keep_the_default_shapes_the_e2e_loop_reads_back() {
        assert!(is_internal_ticket("E2E-FIX-abc"));
        assert!(is_internal_ticket("E2E-GEN-abc"));
        assert!(is_internal_ticket("E2E-RM-abc"));
        assert!(!is_internal_ticket("ABC-12"));
    }

    #[test]
    fn a_github_issue_is_written_as_hash_number() {
        let mut msg: TicketMessage = serde_json::from_value(json!({
            "team_id": "t", "installation_id": 1, "source": "github",
            "ticket_id": "GH-42", "title": "Fix the drawer", "body": "",
            "repo_owner": "acme", "repo_name": "web", "issue_number": 42,
            "sender": "", "base_branch": "main"
        }))
        .unwrap();
        let t = ticket_tokens(&msg);
        assert_eq!(
            (t.ticket.as_str(), t.ticket_lower.as_str()),
            ("#42", "gh-42")
        );
        msg.source = TicketSource::Jira;
        msg.ticket_id = "ABC-7".into();
        msg.issue_number = 0;
        assert_eq!(ticket_tokens(&msg).ticket, "ABC-7");
    }
}

#[cfg(test)]
mod open_pr_tests {
    use super::mentions_ticket;

    #[test]
    fn a_ticket_key_is_matched_as_a_whole_token() {
        assert!(mentions_ticket("ABC-12: fix the drawer", "ABC-12"));
        assert!(mentions_ticket("coderhelm/abc-12-api", "ABC-12"));
        assert!(mentions_ticket("Fixes [ABC-12]", "abc-12"));
        assert!(!mentions_ticket("ABC-123 something else", "ABC-12"));
        assert!(!mentions_ticket("XABC-12", "ABC-12"));
        assert!(!mentions_ticket("anything", ""));
    }
}

#[cfg(test)]
mod ticket_notice_tests {
    use super::{new_questions, question_key};
    use common::ticket_state::Notice;

    /// A question asked by one run is not asked again by the next, however
    /// its spacing or emphasis changes; a new question still is.
    #[test]
    fn a_question_is_asked_on_the_ticket_once() {
        let asked = vec![Notice {
            key: question_key("Does this replace the earlier pull request #12?"),
            ..Default::default()
        }];
        let next_run = vec![
            "Does this  replace the earlier pull request **#12**?".to_string(),
            "Who sees the block?".to_string(),
        ];
        let fresh = new_questions(&next_run, &asked);
        assert_eq!(fresh, vec![&next_run[1]]);
        assert!(new_questions(&next_run[..1], &asked).is_empty());
        assert_ne!(question_key("Who sees it?"), question_key("Who edits it?"));
    }
}

#[cfg(test)]
mod asking_tests {
    use super::{clarification_questions, plan_aws_ask, unknown_fix_questions};
    use crate::passes::fix_location::{FixDecision, FixLocation, TicketIntent};
    use common::run_questions::Answer;
    use serde_json::Value;

    fn answered(q: &str, a: &str) -> Answer {
        Answer {
            question_id: "q1".into(),
            question: q.into(),
            answer: a.into(),
            author: "Pat Doe".into(),
            answered_at: "2026-10-27T10:00:00Z".into(),
            decision: String::new(),
        }
    }

    /// An AWS read the planner was refused becomes the plan's one question
    /// (the judge settles it as the grant), until a person answers it.
    #[test]
    fn a_refused_aws_read_in_planning_is_asked_before_any_code() {
        assert!(plan_aws_ask(&[], &[]).is_none());
        let needs =
            vec![
                common::aws_access::need_for("123456789012", "securityhub:GetFindings", "")
                    .unwrap(),
            ];
        let ask = plan_aws_ask(&needs, &[]).unwrap();
        assert!(ask.starts_with("CLARIFICATION_NEEDED:"));
        let qs = clarification_questions(ask.strip_prefix("CLARIFICATION_NEEDED:").unwrap(), &[]);
        assert_eq!(qs.len(), 1);
        let g = common::aws_access::Grant::of(&needs).unwrap();
        assert_eq!(qs[0].question, g.question());
        // The judge settles that question as the grant, before the coder.
        let mut p = common::stop_judge::Picture::new(
            common::stop_judge::Kind::Ask,
            "plan",
            "the planner asks before it can plan",
        );
        p.question = Some(common::stop_judge::ProposedQuestion {
            question: qs[0].question.clone(),
            tried: vec![],
            options: vec![],
        });
        p.aws_needs = needs.clone();
        struct NoModel;
        impl common::stop_judge::JudgeModel for NoModel {
            async fn answer(&self, _: &str, _: &str, _: &Value) -> Result<Value, String> {
                panic!("settled by rule");
            }
        }
        let j = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(common::stop_judge::judge(&NoModel, p));
        assert!(j.question().unwrap().aws_grant.is_some());
        // Answered (the export instead): never asked again.
        assert!(plan_aws_ask(
            &needs,
            &[answered(&g.question(), "I'll attach an export instead")]
        )
        .is_none());
    }

    /// The plan's questions are kept one by one, with why and options.
    #[test]
    fn a_clarification_becomes_questions() {
        let qs = clarification_questions(
            "- question: Which environments get the new limit?\n  why: One value per \
             environment.\n  options: Production only | Every environment\n- question: What is \
             the new limit?",
            &[],
        );
        assert_eq!(qs.len(), 2);
        assert_eq!(qs[0].why, "One value per environment.");
        assert_eq!(qs[0].suggestions.len(), 2);
    }

    /// A question people answered in CoderHelm is not asked again; one
    /// still open is.
    #[test]
    fn an_answered_question_is_not_asked_again() {
        let answers = [answered(
            "Which environments get the new rate limit?",
            "Production only",
        )];
        let qs = clarification_questions(
            "- question: Which environments should get the new rate limit?\n- question: What \
             should the error message say?",
            &answers,
        );
        assert_eq!(qs.len(), 1);
        assert_eq!(qs[0].question, "What should the error message say?");

        // Asking only answered questions again: one question says the
        // answers didn't settle it, never the same question.
        let qs = clarification_questions(
            "- question: Which environments should get the new rate limit?",
            &answers,
        );
        assert_eq!(qs.len(), 1);
        assert!(qs[0]
            .question
            .starts_with("The answers so far didn't settle it"));
        assert!(!qs[0].question.contains("environments"));
    }

    #[test]
    fn not_knowing_where_the_fix_goes_asks_the_plans_questions() {
        let d = FixDecision {
            fix_location: FixLocation::Unknown,
            cause: "Two jobs write the same table.".into(),
            intent: TicketIntent::Bug,
            questions: vec![
                "Which job should own the table?".into(),
                "Is the nightly job still needed?".into(),
            ],
            ..Default::default()
        };
        let qs = unknown_fix_questions(
            &d,
            &[answered(
                "Which job should own the table?",
                "The hourly one",
            )],
            "",
        );
        assert_eq!(qs.len(), 1);
        assert_eq!(qs[0].question, "Is the nightly job still needed?");
        // No questions of its own: one concrete question with options and
        // a recommendation, the cause as why; never an open "where does
        // the fix belong".
        let bare = FixDecision {
            questions: vec![],
            ..d
        };
        let qs = unknown_fix_questions(&bare, &[], "");
        assert_eq!(qs.len(), 1);
        assert!(!qs[0].question.contains("Where does the fix belong"));
        assert_eq!(common::run_questions::too_open(&qs[0]), None);
        assert!(qs[0].suggestions.len() >= 2);
        assert_eq!(qs[0].why, "Two jobs write the same table.");
    }

    #[test]
    fn a_jira_comment_link_needs_the_site() {
        assert_eq!(
            super::conversation::jira_link(
                Some("https://example.atlassian.net/"),
                "ABC-7",
                Some("10001")
            )
            .as_deref(),
            Some("https://example.atlassian.net/browse/ABC-7?focusedCommentId=10001")
        );
        assert_eq!(
            super::conversation::jira_link(None, "ABC-7", Some("1")),
            None
        );
    }
}

#[cfg(test)]
mod run_usage_tests {
    /// A run's tokens and cost are only ever added to. An invocation knows its
    /// own calls; a SET of its total over the record wiped what earlier
    /// invocations recorded (a resume after the checkpoint expired wrote a
    /// near-zero cost over the run). This reads the worker's sources for a SET
    /// of those fields. The review record (REVIEW#, one write per review) is
    /// not a run record.
    #[test]
    fn run_records_never_set_tokens_or_cost() {
        let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut offenders = Vec::new();
        let mut stack = vec![src];
        while let Some(dir) = stack.pop() {
            for entry in std::fs::read_dir(&dir).unwrap().flatten() {
                let p = entry.path();
                if p.is_dir() {
                    stack.push(p);
                    continue;
                }
                if p.extension().and_then(|e| e.to_str()) != Some("rs")
                    || p.ends_with("passes/review_pr.rs")
                {
                    continue;
                }
                let text = std::fs::read_to_string(&p).unwrap_or_default();
                for (i, line) in text.lines().enumerate() {
                    for field in [
                        "tokens_in",
                        "tokens_out",
                        "cache_read_tokens",
                        "cache_write_tokens",
                        "cost_usd",
                    ] {
                        if line.contains(&format!("{field} = :")) {
                            offenders.push(format!("{}:{}", p.display(), i + 1));
                        }
                    }
                }
            }
        }
        assert!(
            offenders.is_empty(),
            "add run usage with if_not_exists(field, :uzero) + :v: {offenders:?}"
        );
    }
}

#[cfg(test)]
mod start_failure_tests {
    use super::{panic_reason, start_failure_reason};

    /// A run that can't start says so plainly and keeps the cause the SDK
    /// hides behind "service error".
    #[test]
    fn a_start_failure_is_plain_and_keeps_the_cause() {
        let r = start_failure_reason(
            "service error: ValidationException: Item size has exceeded the maximum allowed size",
        );
        assert!(r.starts_with("CoderHelm could not start this run"));
        assert!(r.contains("ValidationException: Item size has exceeded"));
        assert_eq!(
            start_failure_reason("  "),
            "CoderHelm could not start this run: saving the run failed."
        );
    }

    #[test]
    fn a_panic_becomes_a_reason() {
        let p: Box<dyn std::any::Any + Send> = Box::new("index out of bounds");
        assert_eq!(
            panic_reason(p.as_ref()),
            "CoderHelm stopped on an internal error: index out of bounds"
        );
        let p: Box<dyn std::any::Any + Send> = Box::new(String::from("boom"));
        assert!(panic_reason(p.as_ref()).ends_with("boom"));
        let p: Box<dyn std::any::Any + Send> = Box::new(7u8);
        assert_eq!(
            panic_reason(p.as_ref()),
            "CoderHelm stopped on an internal error."
        );
    }

    /// Every way a ticket run ends in error fails the run itself: the worker
    /// only logs what orchestrate_ticket returns, so each `return Err` in it
    /// must come after a failed-status write or a ticket notice.
    #[test]
    fn orchestrate_ticket_fails_the_run_before_returning_an_error() {
        let src = include_str!("mod.rs");
        let start = src.find("pub async fn orchestrate_ticket(").unwrap();
        let end = start + src[start..].find("\n}\n").unwrap();
        let body = &src[start..end];
        let returns = body.matches("return Err(").count();
        assert_eq!(returns, 1, "a new error return must fail the run first");
        let before = &body[..body.find("return Err(").unwrap()];
        assert!(before.contains("fail_run(") && before.contains("notify_ticket_failed("));
        assert!(
            !body.contains(".await?"),
            "a `?` in orchestrate_ticket skips the failure"
        );
    }
}

#[cfg(test)]
mod retry_resume_tests {
    /// A person's Retry takes up the earlier run's plan and the commits on
    /// its branch: the plan is loaded from that run and made this run's own,
    /// the branch isn't reset, and the coder is told it continues.
    #[test]
    fn a_retry_takes_up_the_earlier_runs_plan_and_branch() {
        let src = include_str!("mod.rs");
        assert!(src.contains("let taken = load_run_plan(state, msg, prev).await;"));
        assert!(src.contains("plan::mark_plan_run(state, msg, run_id).await;"));
        assert!(src.contains("let keep_own_branch = (same_run || retry_keeps_branch)"));
        assert!(include_str!("implement.rs")
            .contains("} else if msg.continuation > 0 || msg.retry_of_run {"));
        // The message carries it and serializes only when set.
        let mut m = crate::models::TicketMessage::default();
        assert!(!serde_json::to_string(&m).unwrap().contains("resume_from"));
        m.resume_from = Some("01RUN".into());
        let back: crate::models::TicketMessage =
            serde_json::from_str(&serde_json::to_string(&m).unwrap()).unwrap();
        assert_eq!(back.resume_from.as_deref(), Some("01RUN"));
        assert!(!back.retry_of_run);
    }

    #[test]
    fn a_branch_is_over_when_merged_or_when_its_owner_closed_it() {
        use super::branch_is_over;
        use serde_json::json;
        let pull = |login: &str, merged: Option<&str>, head: &str| json!({"user": {"login": login}, "merged_at": merged, "head": {"sha": head}});
        let at = Some("2030-01-02T00:00:00Z");
        assert_eq!(branch_is_over(&[], "a1"), None);
        let own = "coderhelm[bot]";
        assert_eq!(branch_is_over(&[pull(own, None, "a1")], "a1"), None);
        assert_eq!(branch_is_over(&[pull(own, at, "a1")], "a1"), Some("merged"));
        let theirs = pull("bo-lindqvist", None, "a1");
        assert_eq!(
            branch_is_over(std::slice::from_ref(&theirs), "a1"),
            Some("closed")
        );
        // Commits that came after them aren't in either.
        assert_eq!(branch_is_over(&[pull(own, at, "a1"), theirs], "b2"), None);
        assert_eq!(branch_is_over(&[pull(own, at, "")], ""), None);
    }

    /// The run that did all 24 tasks and stopped when GitHub refused its
    /// pull request: Retry goes on from its checkpoint (the work, the
    /// branch) to the checks and the pull request, never implementing
    /// again. A run stopped before its work finished implements again.
    #[test]
    fn a_retry_of_finished_work_opens_the_pull_request_from_the_branch() {
        use super::retry_checkpoint;
        let branch = "coderhelm/security-updates-2026-11-12-abc123".to_string();
        // The run record's error: Retry takes up that run (not a plan error).
        let error = "HTTP status client error (422 Unprocessable Entity) for url \
                     (https://api.github.com/repos/acme/api/pulls): body is too long";
        assert!(common::run_status::retry_resumes("done", error));
        for last in [
            "implement_started",
            "implement",
            "security",
            "pr",
            "test",
            "review",
        ] {
            assert_eq!(
                retry_checkpoint(Some((last.into(), branch.clone(), 0))),
                Some((last.into(), branch.clone(), 0)),
                "{last}"
            );
        }
        for last in ["plan", "triage", ""] {
            assert_eq!(
                retry_checkpoint(Some((last.into(), branch.clone(), 0))),
                None,
                "{last}"
            );
        }
        assert_eq!(
            retry_checkpoint(Some(("implement".into(), String::new(), 0))),
            None
        );
        assert_eq!(retry_checkpoint(None), None);
        // The run uses it before deciding whether to implement, and the
        // pull request pass finds the branch's open pull request (the
        // stopped run's draft) and writes its description in place.
        let src = include_str!("mod.rs");
        let run = &src[src.find("async fn run_passes(").unwrap()..];
        let inherit = run
            .find("None => inherited_checkpoint(state, msg, run_id, &github, usage).await")
            .expect("Retry takes up the checkpoint");
        let skip = run.find("let can_skip_implement = checkpoint").unwrap();
        assert!(inherit < skip);
        let pr = include_str!("pr.rs");
        assert!(pr.contains(".find_open_pr_for_branch(&msg.repo_owner, &msg.repo_name, branch)"));
        assert!(pr.contains(
            "super::security_fixes::on_pr_opened(state, github, msg, number, &url).await;\n        }\n        (number, url, nid)"
        ));
    }
}

#[cfg(test)]
mod merged_check_tests {
    use super::skips_merged_check;
    use crate::models::TicketMessage;

    /// A partial run ended waiting and a person answered on the ticket: the
    /// new run starts with their direction but still gets the merged-ticket
    /// check. Only a person asking after the merge skips it.
    #[test]
    fn an_answer_alone_doesnt_skip_the_merged_check() {
        let answered = TicketMessage {
            person_direction: Some("pat: use the v2 endpoint".into()),
            merged_note: Some("## Already merged for this ticket\n- the CSV export".into()),
            attempt: None,
            ..Default::default()
        };
        assert!(!skips_merged_check(&answered));
        let asked_anyway = TicketMessage {
            after_merge: true,
            ..answered
        };
        assert!(skips_merged_check(&asked_anyway));
    }
}
