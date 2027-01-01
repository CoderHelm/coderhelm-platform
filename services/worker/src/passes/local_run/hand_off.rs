//! Where a started run goes, decided once at the hand-off after the plan
//! and before any code: the assignee's machine (`route::decide`), or the
//! cloud as today. Every run records its executor and the reason.
//!
//! A local run writes what the machine works from (the brief), keeps the
//! ticket message so the cloud can go on later, puts a waiting round for
//! the person's machines and ends the step: the machine takes it, or the
//! cloud does when the wait is over (`super::tick`).

use common::local_runs::api::machines::{Executor, LocalState, RouteReason, WhereWhy};
use common::local_runs::api::run::{Brief, Limits, PlanTask, RoundKind};
use common::local_runs::route::{Decision, Override};
use common::local_runs::store::{action, Tables, Work, Write};
use common::local_runs::{Tick, TickMessage};
use tracing::{info, warn};

use super::{n, now, s, tables};
use crate::clients::github::GitHubClient;
use crate::models::TicketMessage;
use crate::passes::plan::PlanResult;
use crate::WorkerState;

/// The first round of a run on a machine.
pub(crate) const FIRST_ROUND: u32 = 1;

/// What the hand-off decided.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum HandOff {
    /// The cloud goes on, as today.
    Cloud,
    /// A machine takes the run: the step ends here.
    Local,
}

/// The ticket's assignee and the one-off override the message carries.
pub(crate) fn assignee_of(msg: &TicketMessage) -> (String, Option<Override>) {
    let id = msg.assignee_id.clone().unwrap_or_default();
    let over = common::local_runs::route::run_override(
        "",
        "",
        msg.route_override.as_deref().unwrap_or(""),
        &id,
    );
    (id, over)
}

/// The plan's tasks as the brief carries them: one per checklist line.
pub(crate) fn plan_tasks(tasks: &str) -> Vec<PlanTask> {
    let mut out = Vec::new();
    for line in tasks.lines() {
        let t = line.trim();
        let Some(rest) = t
            .strip_prefix("- [ ]")
            .or_else(|| t.strip_prefix("- [x]"))
            .or_else(|| t.strip_prefix("- [X]"))
        else {
            continue;
        };
        let title = rest.trim();
        if title.is_empty() {
            continue;
        }
        let files = crate::passes::feature::plan_files::planned_files(t)
            .into_iter()
            .map(|f| f.path)
            .collect();
        out.push(PlanTask {
            id: format!("t{}", out.len() + 1),
            title: common::truncate_str(title, 400).to_string(),
            detail: String::new(),
            files,
            done: t.starts_with("- [x]") || t.starts_with("- [X]"),
        });
    }
    out
}

/// `tasks` numbered on after the `before` tasks of the plan's repositories
/// that come first: a number stands for one task of the whole plan.
pub(crate) fn numbered_after(mut tasks: Vec<PlanTask>, before: usize) -> Vec<PlanTask> {
    for (n, t) in tasks.iter_mut().enumerate() {
        t.id = format!("t{}", before + n + 1);
    }
    tasks
}

/// The files the brief lets the round change: every file the plan names.
pub(crate) fn plan_scope(tasks: &[PlanTask]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for f in tasks.iter().flat_map(|t| t.files.iter()) {
        if !out.contains(f) {
            out.push(f.clone());
        }
    }
    out
}

/// The round limits from the team's policy, with the repository's own check
/// commands.
pub(crate) fn limits(
    p: &common::local_runs::api::policy::LocalRunsPolicy,
    commands: Vec<String>,
) -> Limits {
    Limits {
        max_turns: p.max_turns,
        wall_minutes: p.wall_minutes,
        stall_minutes: p.stall_minutes,
        model: String::new(),
        fallback_models: Vec::new(),
        commands,
    }
}

/// When the cloud takes a waiting round: `(fallback_at, hold_until)`.
/// A wait of minutes ends then; `wait` (no minutes) holds up to the team's
/// longest hold.
pub(crate) fn wait_until(d: &Decision, max_hold_hours: u32, now: i64) -> (i64, i64) {
    match d.wait_minutes {
        Some(Some(m)) => (now + i64::from(m) * 60, 0),
        Some(None) => Work::longest_wait(max_hold_hours, now),
        // A ready machine: offered now, and the team's default wait for
        // it to claim.
        None => (now + 10 * 60, 0),
    }
}

/// The moment the round's wait for a machine ends.
pub(crate) fn due_at(w: &Work) -> i64 {
    w.due_at()
}

/// What else the hand-off knows about the run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct Only {
    /// Only the team's "Where work runs" row may send it to a machine (a
    /// security fix, a dependency bump): never the assignee rule.
    pub team_rows_only: bool,
    /// The rules planned it (a dependency bump): it stays on the server,
    /// with the reason, even when its kind is routed to a machine.
    pub mechanical: bool,
    /// A person moved the run, routed to the cloud, to a machine before
    /// its coding started (`super::move_run`): it routes again, once more.
    pub moving: bool,
}

/// The hand-off: decides, records the route, and for a local run writes
/// the brief, the ticket and the waiting round. `Cloud` on anything that
/// can't be written (the cloud goes on).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn at_plan(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    plan: &PlanResult,
    branch: &str,
    only: Only,
) -> HandOff {
    let t = tables(state);
    // Decided once per run: a continuation (the cloud after a machine, or
    // a later step) never routes again.
    let rec = match super::read_again!(t.run_local(&msg.team_id, run_id)) {
        Ok(Some(r)) if r.route_reason.is_some() && !only.moving => return HandOff::Cloud,
        Ok(r) => r.unwrap_or_default(),
        Err(e) => {
            warn!(run_id, error = %e, "Local runs: the run wasn't read; the cloud goes on");
            return HandOff::Cloud;
        }
    };
    // Work someone else gave to CoderHelm for the assignee runs in the
    // cloud until the assignee takes it: never on their machine unasked.
    if let Some(by) = msg
        .route_override
        .as_deref()
        .and_then(common::local_runs::route::assigned_by)
    {
        super::record_route(
            state,
            &msg.team_id,
            run_id,
            Executor::Cloud,
            RouteReason::AssignedByOther,
            None,
        )
        .await;
        record_why(&t, &msg.team_id, run_id, WhereWhy::AssignedByOther).await;
        if !by.is_empty() {
            let _ = t
                .set_run(&msg.team_id, run_id, &[("assigned_by", s(by))])
                .await;
        }
        return HandOff::Cloud;
    }
    let (mut assignee_id, _) = assignee_of(msg);
    // The tracker's assignee linked their Jira account after the run
    // started: they are the assignee now.
    if assignee_id.is_empty() && !rec.route_assignee_account.is_empty() {
        if let Some(m) = t
            .member_of_jira_account(&msg.team_id, &rec.route_assignee_account)
            .await
        {
            assignee_id = m;
        }
    }
    // A choice made on the run page while it planned goes before the
    // give's: the cloud from anyone, the machine only from the assignee.
    let over = common::local_runs::route::run_override(
        &rec.route_choice,
        &rec.route_choice_by,
        msg.route_override.as_deref().unwrap_or(""),
        &assignee_id,
    );
    // "Where work runs": the team's row for this kind of work, or a
    // person's choice of one machine for this run. `None`: the assignee
    // rule below, as before.
    if let Some(h) = super::team::at_plan(
        state,
        msg,
        run_id,
        github,
        plan,
        branch,
        only.mechanical,
        over,
    )
    .await
    {
        return h;
    }
    if only.team_rows_only {
        record_cloud_only(state, &msg.team_id, run_id).await;
        return HandOff::Cloud;
    }
    let a = super::assign(
        state,
        github,
        &msg.team_id,
        &msg.repo_owner,
        &msg.repo_name,
        &assignee_id,
        "",
        msg.assignee_link.as_deref(),
        over,
        over == Some(Override::Local),
    )
    .await;
    if let Some(m) = &a.member {
        let _ = t
            .set_run(&msg.team_id, run_id, &[("assignee_id", s(&m.user_id))])
            .await;
    }
    let mut d = a.decision.clone();
    let (Some(policy), Some(person)) = (a.policy.as_ref(), a.member.as_ref()) else {
        super::record_route(state, &msg.team_id, run_id, Executor::Cloud, d.reason, None).await;
        record_why(&t, &msg.team_id, run_id, d.why).await;
        return HandOff::Cloud;
    };
    if d.executor == Executor::Local {
        let waiting = a
            .works
            .iter()
            .filter(|w| w.person_id == person.user_id && w.state == "queued")
            .count() as u32;
        let free: u32 = super::machines_of(&a.devices, &a.works, &person.user_id)
            .iter()
            .map(|m| m.free_slots.saturating_sub(m.busy))
            .sum();
        let p = &policy.local_runs;
        if super::queue_spill(p.queue, p.queue_cap, waiting, free) {
            d = Decision::cloud(RouteReason::RoundCap, WhereWhy::TooManyWaiting);
        }
    }
    record_why(&t, &msg.team_id, run_id, d.why).await;
    if d.executor == Executor::Cloud {
        super::record_route(state, &msg.team_id, run_id, Executor::Cloud, d.reason, None).await;
        return HandOff::Cloud;
    }
    match offer(
        state, msg, run_id, github, plan, branch, &d, policy, person, None,
    )
    .await
    {
        Ok(()) => HandOff::Local,
        Err(e) => {
            warn!(run_id, error = %e, "Local runs: the round couldn't be offered; the cloud goes on");
            if others_work_there(state, &msg.team_id, run_id, &e).await {
                return HandOff::Cloud;
            }
            super::record_route(
                state,
                &msg.team_id,
                run_id,
                Executor::Cloud,
                RouteReason::RunnerNotReady,
                None,
            )
            .await;
            record_why(&t, &msg.team_id, run_id, WhereWhy::MachineNotReady).await;
            HandOff::Cloud
        }
    }
}

/// A run the hand-off sent to the cloud keeps what a move to a machine
/// before coding needs (`super::move_run`): its ticket message, its branch,
/// and where it may still go (`can_move`).
pub(crate) async fn keep_for_move(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    branch: &str,
    only: Only,
) {
    if only.mechanical {
        return;
    }
    let t = tables(state);
    let can = if only.team_rows_only {
        common::local_runs::move_run::CAN_MACHINE
    } else {
        common::local_runs::move_run::CAN_ANY
    };
    if let Err(e) = keep_ticket(&t, msg, run_id).await {
        warn!(run_id, error = %e, "Local runs: the run can't move to a machine (its ticket wasn't kept)");
        return;
    }
    let _ = t
        .set_run(
            &msg.team_id,
            run_id,
            &[("local_branch", s(branch)), ("can_move", s(can))],
        )
        .await;
}

/// Keeps the run's ticket message, which every later step of the run reads
/// to know the repository its work lands in. One without a repository is
/// refused: that work could never land.
pub(crate) async fn keep_ticket(
    t: &Tables,
    msg: &TicketMessage,
    run_id: &str,
) -> Result<(), String> {
    if msg.repo_owner.is_empty() || msg.repo_name.is_empty() {
        return Err("the run's ticket has no repository yet".into());
    }
    t.put_blob(&Tables::blob_key(&msg.team_id, run_id, 0, "ticket"), msg)
        .await
}

/// Keep why the run codes where it does, for the run page.
pub(crate) async fn record_why(t: &Tables, team: &str, run_id: &str, why: WhereWhy) {
    if let Err(e) = t
        .set_run(team, run_id, &[("route_why", s(why.as_str()))])
        .await
    {
        warn!(run_id, error = %e, "Local runs: why it codes where it does wasn't recorded");
    }
}

/// A run whose coding step never goes to a machine (more than one
/// repository, a dependency run, a security fix, nothing to change): the
/// run page says so. Kept only before any route was recorded.
pub(crate) async fn record_cloud_only(state: &WorkerState, team: &str, run_id: &str) {
    let r = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", s(team))
        .key("run_id", s(run_id))
        .update_expression("SET route_why = :w")
        .condition_expression("attribute_exists(run_id) AND attribute_not_exists(route_reason)")
        .expression_attribute_values(":w", s(WhereWhy::CloudOnlyWork.as_str()))
        .send()
        .await;
    if let Err(e) = r {
        let e = aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string();
        if !e.contains("ConditionalCheckFailed") {
            warn!(run_id, error = %e, "Local runs: the cloud-only note wasn't recorded");
        }
    }
}

/// The round wasn't offered, for `why`: when that is somebody else's commits
/// on the branch, or too many to tell, the run says so in place of blaming the machine.
pub(super) async fn others_work_there(
    state: &WorkerState,
    team: &str,
    run_id: &str,
    why: &str,
) -> bool {
    use crate::clients::github::{NOT_OWN, TOO_MANY};
    if !(why.contains(NOT_OWN) || why.contains(TOO_MANY)) {
        return false;
    }
    let reason = RouteReason::RoundCloudOnly;
    super::record_route(state, team, run_id, Executor::Cloud, reason, None).await;
    record_why(&tables(state), team, run_id, WhereWhy::Other).await;
    let note = format!("{why}, so CoderHelm's cloud goes on from them and no machine was asked.");
    crate::passes::add_progress_note(state, team, run_id, &note).await;
    true
}

/// Where the run's branch was when its round was offered: CoderHelm's own
/// commits there are what the round's work takes the place of ("" when there
/// was no branch).
pub(crate) const OFFERED_HEAD: &str = "local_branch_head";

#[allow(clippy::too_many_arguments)]
pub(crate) async fn offer(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    github: &GitHubClient,
    plan: &PlanResult,
    branch: &str,
    d: &Decision,
    policy: &common::agent_policy::TeamPolicy,
    person: &super::Member,
    team_work: Option<&super::team::TeamTag>,
) -> Result<(), String> {
    let t = tables(state);
    let (owner, repo) = (&msg.repo_owner, &msg.repo_name);
    let base_sha = github
        .get_ref(owner, repo, &msg.base_branch)
        .await
        .map_err(|e| format!("the base branch's head wasn't read ({e})"))?;
    // The machine starts from the base, so somebody else's commits on the
    // branch would be left out of its work: the cloud goes on from those.
    let head = match branch {
        "" => String::new(),
        b => github
            .own_head(owner, repo, b, &base_sha)
            .await
            .map_err(|e| e.to_string())?,
    };
    let tasks = plan_tasks(&plan.tasks);
    let probe =
        crate::passes::dep_fix::probe_steps(github, msg, &base_sha, plan_scope(&tasks)).await;
    let commands: Vec<String> = probe.steps.iter().map(|s| s.cmd.clone()).collect();
    let rules = super::fix_brief::team_rules(state, msg).await;
    // A run that picks up answers to an earlier run's questions is offered
    // as the answer's round, with the answers in its brief.
    let kind = if msg.answers.is_empty() {
        RoundKind::Initial
    } else {
        RoundKind::Answer
    };
    let mut brief = Brief {
        run_id: run_id.to_string(),
        round: FIRST_ROUND,
        kind,
        ticket_key: msg.ticket_id.clone(),
        ticket_title: msg.title.clone(),
        ticket_body: msg.body.clone(),
        repo: format!("{owner}/{repo}"),
        base_branch: msg.base_branch.clone(),
        base_sha: base_sha.clone(),
        plan_summary: common::steer::plan_summary(
            &msg.answers,
            common::truncate_str(&plan.proposal, 4000),
        ),
        scope: plan_scope(&tasks),
        plan: tasks,
        fix: None,
        answers: msg
            .answers
            .iter()
            .map(|a| common::local_runs::api::run::Answered {
                question: a.question.clone(),
                answer: a.answer.clone(),
            })
            .collect(),
        team_rules: rules,
        limits: limits(&policy.local_runs, commands),
        brain: Default::default(),
        // Set at claim time, from the team's data block and the person's
        // choice for the machine that claims it.
        my_db: None,
        plan_prompt: None,
        parts: Vec::new(),
        recheck: super::machine_checks::of(&probe),
        check_only: None,
    };
    // What the round knows of the brain: the plan's reasons from the
    // planner's own words, lessons, skills, the map and memories.
    super::brain::fill(
        state,
        &t,
        msg,
        run_id,
        &mut brief,
        &person.github_login,
        Some(&super::brain::PlanWords::of(plan)),
    )
    .await;
    write_round(
        state, &t, msg, run_id, &brief, d, policy, person, kind, None, team_work,
    )
    .await?;
    let _ = t
        .set_run(
            &msg.team_id,
            run_id,
            &[
                ("local_branch", s(branch)),
                (OFFERED_HEAD, s(&head)),
                // What an earlier try said of its tasks isn't this one's.
                (common::run_state::TASKS_FIELD, s("")),
                (super::land::LEFT_ALONE, s("")),
                ("assignee_id", s(&person.user_id)),
            ],
        )
        .await;
    info!(run_id, person = %person.user_id, "Local runs: the run waits for the assignee's machine");
    super::notice(
        state,
        &msg.team_id,
        &person.user_id,
        common::local_runs::api::machines::Moment::PlanReady,
        "plan_ready",
        &msg.ticket_id,
        run_id,
        FIRST_ROUND,
        0,
    )
    .await;
    let note = match team_work {
        Some(tw) => format!(
            "Planned. {}. {}'s machine writes the code with their Claude account; CoderHelm checks it again before anything is pushed.",
            tw.line(),
            super::person_label(person)
        ),
        None => format!(
            "Planned. {}'s machine writes the code with their Claude account; CoderHelm checks it again before anything is pushed.",
            super::person_label(person)
        ),
    };
    crate::passes::add_progress_note(state, &msg.team_id, run_id, &note).await;
    Ok(())
}

/// What makes a waiting round a follow-up (sticky follow-through): the
/// machine it goes to, the reason recorded when its wait ends, what started
/// it and what it is for.
#[derive(Debug, Clone)]
pub(crate) struct FollowWork {
    pub target_device: String,
    pub late_reason: RouteReason,
    pub triggers: Vec<String>,
    pub what: Vec<String>,
    /// The person's yes to the round before it holds for this one.
    pub approved: bool,
    /// The row it was decided on, which it takes the place of; `None` when
    /// it goes there whatever stands there.
    pub there: Option<Option<Work>>,
}

/// Another round took the place of the one a new round was decided on.
pub(crate) const MOVED_ON: &str = "another round took its place meanwhile";

/// Writes a round for the person's machines: the brief, the message the
/// cloud goes on from, the waiting round, the route and the first check.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn write_round(
    state: &WorkerState,
    t: &Tables,
    msg: &TicketMessage,
    run_id: &str,
    brief: &Brief,
    d: &Decision,
    policy: &common::agent_policy::TeamPolicy,
    person: &super::Member,
    kind: RoundKind,
    follow: Option<&FollowWork>,
    team_work: Option<&super::team::TeamTag>,
) -> Result<(), String> {
    let team = &msg.team_id;
    // A round written without the brain (a follow-up round) gets it here:
    // the plan's parts from the first round, the rest read fresh.
    let filled;
    let brief = if brief.brain.is_empty() {
        let mut b = brief.clone();
        super::brain::fill(state, t, msg, run_id, &mut b, &person.github_login, None).await;
        filled = b;
        &filled
    } else {
        brief
    };
    t.put_blob(&Tables::blob_key(team, run_id, brief.round, "brief"), brief)
        .await?;
    // The run's own ticket message, kept once for the cloud to go on from
    // (a fix round's is a smaller one, never kept over it).
    if !matches!(
        kind,
        RoundKind::ReviewFix | RoundKind::HumanReview | RoundKind::CiFix | RoundKind::Conflict
    ) {
        keep_ticket(t, msg, run_id).await?;
    }
    let at = now();
    let (fallback_at, hold_until) = wait_until(d, policy.local_runs.max_hold_hours, at);
    // Retry may have started another run in this one's place, with the pull
    // request still open: the round is this run's all the same.
    let since_retry = follow.is_some()
        && (t.run_local(team, run_id).await?)
            .is_some_and(|r| r.status == common::run_status::RETRIED);
    let w = Work {
        since_retry,
        team_id: team.clone(),
        person_id: person.user_id.clone(),
        run_id: run_id.to_string(),
        round: brief.round,
        kind: Some(kind),
        repo: brief.repo.clone(),
        ticket_key: msg.ticket_id.clone(),
        installation_id: msg.installation_id,
        state: "queued".into(),
        created_at: chrono::Utc::now().to_rfc3339(),
        fallback_at,
        hold_until,
        follow_up: follow.is_some(),
        target_device: follow.map(|f| f.target_device.clone()).unwrap_or_default(),
        late_reason: follow.map(|f| f.late_reason),
        triggers: follow.map(|f| f.triggers.clone()).unwrap_or_default(),
        what: follow.map(|f| f.what.clone()).unwrap_or_default(),
        start_approved: follow.is_some_and(|f| f.approved),
        checks: brief.check_only.is_some(),
        ..Default::default()
    };
    // Team work goes only to the machine it was routed to, as that kind.
    let w = match team_work {
        Some(tw) => super::team::tag_work(w, tw),
        None => w,
    };
    match follow.and_then(|f| f.there.as_ref()) {
        Some(there) => {
            if t.replace_work(&w, there.as_ref()).await? == Write::Refused {
                return Err(MOVED_ON.into());
            }
        }
        None => t.put_work(&w).await?,
    }
    let st = if waits_for_machine(d) {
        LocalState::WaitingForMachine
    } else {
        LocalState::Queued
    };
    let offered = match brief.check_only {
        Some(_) => t.set_route_to_check(team, run_id, d.reason, st).await,
        None => {
            t.set_route(team, run_id, Executor::Local, d.reason, Some(st))
                .await
        }
    };
    if let Err(e) = offered {
        // Nobody's to offer: its person has the run, or its work lands.
        let _ = t.delete_work(team, &person.user_id, run_id).await;
        return Err(e);
    }
    if let Some(tw) = team_work {
        super::team::record(t, team, run_id, tw).await;
    }
    t.set_run(
        team,
        run_id,
        &[
            ("local_fallback_at", n(due_at(&w))),
            ("runner_person", s(&person.user_id)),
            ("runner_person_name", s(&super::person_label(person))),
        ],
    )
    .await?;
    t.audit(
        team,
        "system",
        action::LOCAL_RUN_OFFERED,
        run_id,
        &format!("round {} {}", brief.round, kind.as_str()),
    )
    .await;
    let epoch = t
        .run_local(team, run_id)
        .await
        .ok()
        .flatten()
        .map(|r| r.lease.epoch)
        .unwrap_or(0);
    let tick = TickMessage {
        team_id: team.clone(),
        run_id: run_id.to_string(),
        round: brief.round,
        tick: Tick::Check { epoch },
    };
    super::send_tick(state, &tick, super::next_check_delay(due_at(&w), at)).await;
    tell_round(state, msg, run_id, brief, d, person, kind, epoch).await;
    Ok(())
}

/// The round waits for a machine that can't take it now: no machine is
/// ready, or the team's machine it is routed to is off, busy, paused or not
/// ready.
pub(crate) fn waits_for_machine(d: &Decision) -> bool {
    d.device.is_none()
        || matches!(
            d.why,
            WhereWhy::MachineOffline
                | WhereWhy::MachineBusy
                | WhereWhy::MachinePaused
                | WhereWhy::MachineNotReady
        )
}

/// The notification kind of a round waiting for the person's machine,
/// with why (`runner_api::notify::words` says it).
pub(crate) fn waiting_kind(
    why: WhereWhy,
    code: Option<common::local_runs::api::Readiness>,
) -> String {
    match why {
        WhereWhy::MachineBusy => "waiting_busy".into(),
        WhereWhy::MachinePaused => "waiting_paused".into(),
        WhereWhy::MachineNotReady => match code
            .and_then(|c| serde_json::to_value(c).ok())
            .and_then(|v| v.as_str().map(str::to_string))
        {
            Some(c) => format!("waiting_not_ready:{c}"),
            None => "waiting_not_ready".into(),
        },
        _ => "waiting_off".into(),
    }
}

/// What the person hears about a round offered to their machines: a fix
/// round's cause, and when no machine of theirs is on, that work waits.
#[allow(clippy::too_many_arguments)]
async fn tell_round(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    brief: &Brief,
    d: &Decision,
    person: &super::Member,
    kind: RoundKind,
    epoch: u64,
) {
    use common::local_runs::api::machines::Moment;
    let cause = match kind {
        RoundKind::ReviewFix | RoundKind::HumanReview => {
            Some((Moment::ReviewFindings, "review_findings_local"))
        }
        RoundKind::CiFix => Some((Moment::CiFailed, "ci_failed_local")),
        _ => None,
    };
    // Waiting for the machine: one notification when the wait starts, with
    // why (asleep or off, busy, paused, or not ready and what is missing).
    let waiting = if waits_for_machine(d) {
        let code = if d.why == WhereWhy::MachineNotReady {
            tables(state)
                .devices(&msg.team_id)
                .await
                .unwrap_or_default()
                .into_iter()
                .filter(|v| v.person_id == person.user_id && v.state != "removed")
                .find_map(|v| v.beat.and_then(|b| b.readiness.first().copied()))
        } else {
            None
        };
        Some(waiting_kind(d.why, code))
    } else {
        None
    };
    let off = waiting.as_deref().map(|k| (Moment::MachineOff, k));
    for (moment, words) in cause.into_iter().chain(off) {
        super::notice(
            state,
            &msg.team_id,
            &person.user_id,
            moment,
            words,
            &msg.ticket_id,
            run_id,
            brief.round,
            epoch,
        )
        .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PLAN: &str = "## Tasks\n\
        - [ ] [modify] src/cart/total.ts: round the total once\n\
        - [x] [create] src/cart/total.test.ts: cover the rounding\n\
        Some prose that is not a task.\n";

    /// The second repository's tasks go on where the first one's end, as they
    /// do in the plan's one list.
    #[test]
    fn a_number_stands_for_one_task_of_the_whole_plan() {
        let first = plan_tasks(PLAN);
        let second = numbered_after(plan_tasks(PLAN), first.len());
        let ids: Vec<&str> = first.iter().chain(&second).map(|t| &*t.id).collect();
        assert_eq!(ids, ["t1", "t2", "t3", "t4"]);
        assert!(!common::local_runs::api::run::numbers_repeat(ids));
    }

    #[test]
    fn the_brief_carries_one_task_per_checklist_line_and_its_files() {
        let tasks = plan_tasks(PLAN);
        assert_eq!(tasks.len(), 2);
        assert_eq!(tasks[0].id, "t1");
        assert_eq!(tasks[0].files, vec!["src/cart/total.ts".to_string()]);
        assert!(!tasks[0].done);
        assert!(tasks[1].done);
        assert_eq!(
            plan_scope(&tasks),
            vec![
                "src/cart/total.ts".to_string(),
                "src/cart/total.test.ts".to_string()
            ]
        );
    }

    #[test]
    fn the_waiting_notification_says_why() {
        use common::local_runs::api::notify::words;
        use common::local_runs::api::Readiness;
        assert_eq!(waiting_kind(WhereWhy::MachineOffline, None), "waiting_off");
        assert_eq!(waiting_kind(WhereWhy::MachineBusy, None), "waiting_busy");
        assert_eq!(
            waiting_kind(WhereWhy::MachinePaused, None),
            "waiting_paused"
        );
        let k = waiting_kind(WhereWhy::MachineNotReady, Some(Readiness::DiskNotEncrypted));
        assert_eq!(k, "waiting_not_ready:disk_not_encrypted");
        assert_eq!(
            words(&k, "SHOP-412"),
            (
                "SHOP-412 is waiting for your machine: not ready".to_string(),
                "Your team requires disk encryption. It waits for it. On the run page: Run in the cloud now, or Pick another machine.".to_string()
            )
        );
        assert_eq!(
            common::local_runs::api::notify::moment_of(&k),
            Some(common::local_runs::api::machines::Moment::MachineOff)
        );
        // A team machine that is off waits too; a ready one doesn't.
        let team_off = Decision {
            executor: Executor::Local,
            reason: RouteReason::TeamMachine,
            device: Some("desk".into()),
            wait_minutes: Some(None),
            why: WhereWhy::MachineOffline,
        };
        assert!(waits_for_machine(&team_off));
        assert!(!waits_for_machine(&Decision {
            why: WhereWhy::MachineReady,
            ..team_off.clone()
        }));
    }

    #[test]
    fn the_wait_is_minutes_a_hold_or_the_default_for_a_ready_machine() {
        let d = |w: Option<Option<u32>>| Decision {
            executor: Executor::Local,
            reason: RouteReason::AssigneeRunner,
            device: None,
            wait_minutes: w,
            why: WhereWhy::MachineOffline,
        };
        assert_eq!(wait_until(&d(Some(Some(10))), 16, 1000), (1600, 0));
        assert_eq!(wait_until(&d(Some(None)), 16, 1000), (0, 1000 + 16 * 3600));
        assert_eq!(wait_until(&d(None), 16, 1000), (1600, 0));
        let w = Work {
            fallback_at: 0,
            hold_until: 77,
            ..Default::default()
        };
        assert_eq!(due_at(&w), 77);
    }

    #[test]
    fn the_override_and_the_assignee_come_from_the_message() {
        let mut m: TicketMessage = serde_json::from_value(serde_json::json!({
            "team_id": "TEAM#larkspur", "installation_id": 1, "source": "github",
            "ticket_id": "SHOP-412", "title": "t", "body": "b",
            "repo_owner": "larkspur", "repo_name": "checkout", "issue_number": 0,
            "sender": "priya"
        }))
        .unwrap();
        assert_eq!(assignee_of(&m), (String::new(), None));
        m.assignee_id = Some("USER#priya".into());
        m.route_override = Some("cloud".into());
        assert_eq!(
            assignee_of(&m),
            ("USER#priya".to_string(), Some(Override::Cloud))
        );
    }
}
