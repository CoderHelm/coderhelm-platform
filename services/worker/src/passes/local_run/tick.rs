//! The wait for a machine, and the move to the cloud
//! (`WorkerMessage::LocalTick`).
//!
//! `Check { epoch }` runs when a round's wait may be over: a round no
//! machine claimed by its fallback time, or a claimed round whose lease
//! lapsed and stayed lapsed through the team's wait, goes to the cloud. A
//! lease the machine renewed (it woke up in time) or a round still within
//! its wait is checked again later. A check for an epoch that moved on is
//! dropped: the claim that moved it scheduled its own.
//!
//! `ToCloud` moves the run at once. The cloud takes the lease
//! (the epoch moves on, so the machine is fenced out), picks up the
//! round's last accepted checkpoint if there is one, and goes on as the
//! same run from its plan, or runs the fix round itself.

use common::local_runs::api::machines::{Executor, LocalState, Moment, RouteReason};
use common::local_runs::api::run::RoundKind;
use common::local_runs::given::PutKept;
use common::local_runs::lease::cloud_holder;
use common::local_runs::store::{action, state_str, RunRecord, Tables, Work, Write};
use common::local_runs::{LandMessage, Tick, TickMessage};
use tracing::{info, warn};

use super::{n, now, s, tables};
use crate::models::TicketMessage;
use crate::WorkerState;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// What a check decides.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Due {
    /// Nothing to do: the check is stale, or the round ended.
    Drop,
    /// Check again in this many seconds.
    Later(i64),
    /// Move the run to the cloud now, for this reason.
    Cloud(RouteReason),
}

/// Minutes the team waits for a lapsed machine before the cloud.
pub(crate) fn lapse_wait_secs(p: &common::local_runs::api::policy::LocalRunsPolicy) -> i64 {
    match p.wait_minutes() {
        Some(m) => i64::from(m) * 60,
        None => i64::from(p.max_hold_hours.max(1)) * 3600,
    }
}

/// The decision of a `Check { epoch }` for round `round`.
pub(crate) fn decide(
    rec: &RunRecord,
    work: Option<&Work>,
    epoch: u64,
    round: u32,
    lapse_wait: i64,
    now: i64,
) -> Due {
    if rec.executor != Executor::Local || rec.lease.epoch != epoch {
        return Due::Drop;
    }
    // Taken over: the person has it (and the copy, on their machine) until
    // they give it back; nothing moves it to the cloud meanwhile.
    if rec.state == Some(LocalState::TakenOver) {
        return Due::Drop;
    }
    let Some(w) = work else {
        return Due::Drop;
    };
    if w.round != round {
        return Due::Drop;
    }
    let claimed = w.state == "claimed" && !rec.lease.holder.is_empty();
    if !claimed {
        let due = super::hand_off::due_at(w);
        if due > 0 && now >= due {
            // A follow-up says why it waited: the machine was off, or busy
            // with another ticket past the team's wait.
            return Due::Cloud(w.late_reason.unwrap_or(RouteReason::AssigneeOfflineWaited));
        }
        return Due::Later(super::next_check_delay(due.max(now + 60), now).max(60));
    }
    if rec.lease.until >= now {
        // Live: look again just after it should have been renewed.
        return Due::Later(super::next_check_delay(rec.lease.until + 30, now).max(30));
    }
    let over = rec.lease.until + lapse_wait;
    if now >= over {
        Due::Cloud(RouteReason::AssigneeOfflineWaited)
    } else {
        Due::Later(super::next_check_delay(over, now).max(30))
    }
}

/// The route reason a `ToCloud` names.
pub(crate) fn reason_of(word: &str) -> RouteReason {
    RouteReason::parse(word).unwrap_or(match word {
        "policy_denied" => RouteReason::PolicyDenied,
        _ => RouteReason::RunnerNotReady,
    })
}

/// `LocalTick`.
pub(crate) async fn run(state: &WorkerState, m: TickMessage) -> Result<(), BoxError> {
    let t = tables(state);
    let rec = match t.run_local(&m.team_id, &m.run_id).await {
        Ok(Some(rec)) => rec,
        Ok(None) => return Ok(()),
        // Nobody else looks at what waits for the run's person.
        Err(e) if matches!(m.tick, Tick::GivenBack) => {
            warn!(run_id = %m.run_id, error = %e, "Local runs: the run couldn't be read; it is looked at again");
            super::fix_route::look_soon(state, &m.team_id, &m.run_id, m.round).await;
            return Ok(());
        }
        // Nor at a move to the cloud.
        Err(e) if matches!(m.tick, Tick::ToCloud { .. } | Tick::Check { .. }) => {
            warn!(run_id = %m.run_id, error = %e, "Local runs: the run couldn't be read");
            later(state, &m, "the run couldn't be read").await;
            return Ok(());
        }
        Err(e) => return Err(e.into()),
    };
    // A person cancelled or closed it: nothing takes it further, wherever
    // its machine is, and its waiting round goes.
    if common::run_status::ended_by_person(&rec.status) {
        let gone = t.delete_work(&m.team_id, &rec.person, &m.run_id).await;
        super::fix_route::release_or_later(state, &m.team_id, &m.run_id, rec.round).await;
        gone?;
        return Ok(());
    }
    // Given back with work on its branch: whatever moves the run goes on
    // from there.
    if !rec.given_branch.is_empty()
        && rec.state != Some(LocalState::TakenOver)
        && matches!(
            rec.status.as_str(),
            common::run_status::RUNNING | common::run_status::AWAITING_CI
        )
    {
        return given_back(state, &t, &m, &rec).await;
    }
    match &m.tick {
        // The run went on already, or ended: what was said while its person
        // had it is looked at once no step of it works.
        Tick::GivenBack => {
            super::fix_route::release_or_later(state, &m.team_id, &m.run_id, rec.round).await;
        }
        Tick::ToCloud { reason, epoch } => {
            if rec.executor == Executor::Local {
                move_or_later(state, &m, reason_of(reason), *epoch).await;
            }
        }
        Tick::Move => {
            super::move_run::run(state, &m.team_id, &m.run_id).await?;
        }
        Tick::Check { epoch } => {
            let work = match t.work(&m.team_id, &rec.person, &m.run_id).await {
                Ok(work) => work,
                Err(e) => {
                    warn!(run_id = %m.run_id, error = %e, "Local runs: the run's round couldn't be read");
                    later(state, &m, "the run's round couldn't be read").await;
                    return Ok(());
                }
            };
            let lapse = match super::team_policy(state, &m.team_id).await {
                Some(p) => lapse_wait_secs(&p.local_runs),
                None => 600,
            };
            // Only checks are left, and nobody's work waits on the machine.
            let (team, run_id) = (m.team_id.as_str(), m.run_id.as_str());
            let only_checks = match super::check_there::read_first(&t, team, run_id, m.round).await
            {
                Ok(first) => first,
                Err(e) => {
                    warn!(run_id, error = %e, "Local runs: whether finished work waits couldn't be read");
                    later(state, &m, "the round's finished work couldn't be read").await;
                    return Ok(());
                }
            };
            // A move of it that stopped halfway goes on.
            if only_checks.is_some() && super::check_there::begun(&rec, *epoch) {
                move_or_later(state, &m, RouteReason::AssigneeOfflineWaited, None).await;
                return Ok(());
            }
            let lapse = match only_checks {
                Some(_) => lapse.min(super::check_there::WAIT_SECS),
                None => lapse,
            };
            match decide(&rec, work.as_ref(), *epoch, m.round, lapse, now()) {
                Due::Drop => {}
                Due::Later(secs) => {
                    super::send_tick(state, &m, secs).await;
                }
                Due::Cloud(reason) => {
                    move_or_later(state, &m, reason, None).await;
                }
            }
        }
    }
    Ok(())
}

/// Whether a run goes on, and why not.
pub(crate) enum Went {
    On,
    Stopped(String),
    /// Nothing went to the cloud, because something couldn't be read or
    /// written just now: the same move is asked for again. `begun`: the
    /// machine lost the round already, so a `Check` finds nothing to move.
    Later {
        why: String,
        begun: bool,
    },
}

/// The move, asked for again by a tick of its own.
fn moves(team: &str, run_id: &str, round: u32, reason: RouteReason) -> TickMessage {
    TickMessage {
        team_id: team.into(),
        run_id: run_id.into(),
        round,
        tick: Tick::ToCloud {
            reason: reason.as_str().into(),
            epoch: None,
        },
    }
}

/// Moves the run, or has this tick come again when it couldn't be now.
async fn move_or_later(
    state: &WorkerState,
    m: &TickMessage,
    reason: RouteReason,
    epoch: Option<u64>,
) {
    let moved = to_cloud_at(state, &m.team_id, &m.run_id, reason, None, epoch).await;
    if let Went::Later { why, begun } = moved {
        let again = match begun {
            true => moves(&m.team_id, &m.run_id, m.round, reason),
            false => m.clone(),
        };
        later(state, &again, &why).await;
    }
}

/// Looks again in a minute; when that can't be queued either, the message
/// being handled comes again (`comes_back`).
async fn later(state: &WorkerState, m: &TickMessage, why: &str) {
    warn!(run_id = %m.run_id, why, "Local runs: the move to the cloud is tried again");
    if !super::send_tick(state, m, 60).await {
        let e = crate::passes::comes_back::NotKept::new("the next look couldn't be queued");
        warn!(run_id = %m.run_id, error = %e, "Local runs: this message comes again");
    }
}

/// The run moves to the cloud after a landing that failed its checks, or is
/// moved by a tick of its own when it couldn't be now.
pub(crate) async fn to_cloud_after(state: &WorkerState, m: &LandMessage) {
    let reason = RouteReason::RunnerNotReady;
    let moved = to_cloud(state, &m.team_id, &m.run_id, reason, Some(m)).await;
    if let Went::Later { why, .. } = moved {
        let again = moves(&m.team_id, &m.run_id, m.round, reason);
        later(state, &again, &why).await;
    }
}

fn stopped(why: &str) -> Went {
    Went::Stopped(why.to_string())
}

/// A person gave the run back with their work on its branch
/// (`common::local_runs::given`): the run goes on from it in the cloud. The
/// branch stays kept until it does, so an error here only means that the
/// message comes again.
async fn given_back(
    state: &WorkerState,
    t: &Tables,
    m: &TickMessage,
    rec: &RunRecord,
) -> Result<(), BoxError> {
    let (team, run_id) = (m.team_id.as_str(), m.run_id.as_str());
    let branch = rec.given_branch.as_str();
    let begun = now();
    if t.begin_given(team, run_id, branch, begun).await? == Write::Refused {
        info!(run_id, "Local runs: the given-back run goes on already");
        return Ok(());
    }
    // A start before this one queued the run's step and got no further.
    let queued = super::land::rec_text(state, team, run_id, "step_queued_at").await;
    let queued = chrono::DateTime::parse_from_rfc3339(&queued).map_or(0, |q| q.timestamp());
    let started = rec.given_start_at > 0 && queued >= rec.given_start_at;
    if !started {
        // What the machine finished before the takeover: the person had it
        // in their copy, and what they pushed takes its place.
        super::check_there::settled(t, team, run_id, rec.round).await;
        // A fix round goes on from its pull request's branch by itself.
        // Work that was finished on that branch before is not coded again,
        // but everything after the coding runs on what is there now.
        if !is_fix(rec.kind) {
            use crate::passes::steps;
            let done = crate::passes::load_checkpoint(state, team, run_id)
                .await
                .filter(|(pass, on, _)| pass != "implement_started" && on == branch);
            let done = crate::passes::retry_checkpoint(done).is_some();
            let at = match done {
                true => "implement",
                false => "implement_started",
            };
            let usage = crate::models::TokenUsage::default();
            crate::passes::save_checkpoint(state, team, run_id, at, branch, 0, &usage).await;
            let kept = crate::passes::load_checkpoint(state, team, run_id).await;
            if !kept.is_some_and(|(pass, on, _)| pass == at && on == branch) {
                return Err("the given-back branch wasn't kept as the run's".into());
            }
            if done {
                let from = steps::Gate::Verify;
                steps::save_gate(state, team, run_id, from, None).await;
                if steps::load(state, team, run_id).await.gate != Some(from) {
                    return Err("the given-back run's checks weren't set to run again".into());
                }
            }
        }
        let why = RouteReason::HandedBack;
        let went_on = if rec.executor == Executor::Local {
            to_cloud(state, team, run_id, why, None).await
        } else if is_fix(rec.kind) {
            // It moved before, and that is said and told: only its start is
            // left.
            match super::fix_route::send_round(state, t, team, run_id, rec.round).await {
                true => Went::On,
                false => stopped(NOT_SENT),
            }
        } else if let Err(e) = t.set_run(team, run_id, &[("local_trust", s(""))]).await {
            // It moved before, so no move sets aside what the machine
            // checked: that isn't what the person pushed.
            warn!(run_id, error = %e, "Local runs: the machine's checks still count for the run");
            stopped("the machine's checks couldn't be set aside")
        } else {
            continue_run(state, t, team, run_id, rec, None, why).await
        };
        if let Went::Stopped(why) | Went::Later { why, .. } = went_on {
            // Said at the first try only: the later ones are the same.
            if rec.given_start_at == 0 && why != TAKEN {
                let line = format!("CoderHelm couldn't go on with this run yet: {why}. It tries again by itself. The work you gave back is on `{branch}`.");
                crate::passes::add_progress_note(state, team, run_id, &line).await;
            }
            return Err(format!("the given-back run didn't go on: {why}").into());
        }
    }
    t.end_given(team, run_id, begun).await?;
    // What was said while the person had the run comes after its step.
    super::fix_route::release_or_later(state, team, run_id, rec.round).await;
    Ok(())
}

const TAKEN: &str = "a person has the run";
const WENT_ON: &str = "the run went on since";
const NOT_SENT: &str = "the round couldn't be sent";

/// A round on an open pull request.
pub(super) fn is_fix(kind: RoundKind) -> bool {
    use RoundKind::{CiFix, Conflict, HumanReview, ReviewFix};
    matches!(kind, ReviewFix | HumanReview | CiFix | Conflict)
}

/// Whether the run may go to the cloud for this reason. One its person took
/// over stays with them, also when the move was decided before they did;
/// only somebody's own choice of the cloud moves it.
fn may_move(rec: &RunRecord, reason: RouteReason) -> bool {
    rec.state != Some(LocalState::TakenOver) || reason == RouteReason::OverrideCloud
}

/// Moves the run to the cloud now: the cloud takes the lease, the waiting
/// round goes, the person's machine is told, and the run goes on in the
/// cloud. `landing`: the round's landing that failed its checks (its work
/// goes on the run's branch for the cloud to go on from). Whether the run
/// goes on.
pub(crate) async fn to_cloud(
    state: &WorkerState,
    team: &str,
    run_id: &str,
    reason: RouteReason,
    landing: Option<&LandMessage>,
) -> Went {
    to_cloud_at(state, team, run_id, reason, landing, None).await
}

/// The same. With `epoch`, only while the run is as it was read then.
async fn to_cloud_at(
    state: &WorkerState,
    team: &str,
    run_id: &str,
    reason: RouteReason,
    landing: Option<&LandMessage>,
    epoch: Option<u64>,
) -> Went {
    let t = tables(state);
    let not_now = |why: &str, begun: bool| Went::Later {
        why: why.into(),
        begun,
    };
    let mut rec = match t.run_local(team, run_id).await {
        Ok(Some(rec)) => rec,
        Ok(None) => return stopped("the run is gone"),
        Err(e) => {
            warn!(run_id, error = %e, "Local runs: the run couldn't be read to move it");
            return not_now("the run couldn't be read", false);
        }
    };
    let taken = || {
        info!(
            run_id,
            "Local runs: a person took the run over; it stays with them"
        );
        stopped(TAKEN)
    };
    // Before anything is changed: a round that checks is its person's too.
    if !may_move(&rec, reason) {
        return taken();
    }
    // The round that waits: taken for none, what started it would be lost.
    let work = match t.work(team, &rec.person, run_id).await {
        Ok(work) => work,
        Err(e) => {
            warn!(run_id, error = %e, "Local runs: the run's round couldn't be read to move it");
            return not_now("the run's round couldn't be read", false);
        }
    };
    // Finished work its machine was to check again only lands.
    let mut back = None;
    let round = work.as_ref().map_or(rec.round, |w| w.round);
    let moved_on = epoch.is_some_and(|e| rec.lease.epoch != e);
    let begun = epoch.is_some_and(|e| super::check_there::begun(&rec, e));
    if moved_on && !begun {
        info!(
            run_id,
            "Local runs: the run went on since this move was asked for"
        );
        return stopped(WENT_ON);
    }
    if landing.is_none() {
        use super::check_there;
        let first = match check_there::read_first(&t, team, run_id, round).await {
            Ok(first) => first,
            Err(e) => {
                warn!(run_id, error = %e, "Local runs: whether finished work waits couldn't be read");
                return not_now("the round's finished work couldn't be read", false);
            }
        };
        // This move took it back before, and its landing is on its way.
        if moved_on && first.is_none() {
            return stopped(WENT_ON);
        }
        if let Some(first) = first {
            let work = work.as_ref();
            let b = match check_there::to_cloud(state, &t, team, &rec, work, first, reason).await {
                Ok(()) => return Went::On,
                Err(b) => b,
            };
            // The landing was taken back, or that couldn't be written: the
            // move goes on from the run as it is now.
            let now = match t.run_local(team, run_id).await {
                Ok(Some(now)) => now,
                Ok(None) => return stopped("the run is gone"),
                Err(e) => {
                    warn!(run_id, error = %e, "Local runs: the run couldn't be read again to move it");
                    return not_now("the run couldn't be read again", true);
                }
            };
            if !may_move(&now, reason) {
                return taken();
            }
            if !check_there::still_ours(&now, &rec, &b) {
                info!(run_id, "Local runs: someone else moved the run first");
                return stopped("something else moved the run first");
            }
            rec = now;
            back = Some(b.landing);
        }
    }
    let taken_back = back.is_some();
    let landing = landing.or(back.as_ref());
    let kind = work.as_ref().map(Work::kind).unwrap_or(rec.kind);
    let holder = cloud_holder("worker");
    let mut sets = vec![
        ("executor", s("cloud")),
        ("route_reason", s(reason.as_str())),
        ("local_state", s(state_str(LocalState::MovedToCloud))),
    ];
    // The cloud codes from here on: what the machine checked isn't what the
    // pull request will hold. With the move itself, so a run never moves
    // with it.
    if kind != RoundKind::Plan && !is_fix(kind) {
        sets.push(("local_trust", s("")));
    }
    // A round no machine claimed is named only where it waits: the run says
    // which one the cloud has, or its message would not be found.
    if let Some(w) = &work {
        sets.push(("local_round", n(w.round)));
        sets.push(("local_round_kind", s(kind.as_str())));
    }
    match t
        .take_over(team, run_id, rec.lease.epoch, &holder, now(), &sets)
        .await
    {
        Ok(Write::Done) => {}
        Ok(Write::Refused) => {
            info!(run_id, "Local runs: someone else moved the run first");
            return stopped("something else moved the run first");
        }
        Err(e) => {
            warn!(run_id, error = %e, "Local runs: the run couldn't be moved to the cloud");
            return not_now("the run couldn't be moved to the cloud", landing.is_some());
        }
    }
    let _ = t
        .release(team, run_id, &holder, rec.lease.epoch + 1, &[])
        .await;
    if taken_back {
        super::check_there::settled(&t, team, run_id, round).await;
    }
    // A move before coding is over once the cloud has the run again: its
    // coder writes from here on.
    if rec.move_ask.is_some() {
        let _ = t.settle_move(team, run_id).await;
    }
    let _ = t.delete_work(team, &rec.person, run_id).await;
    t.audit(
        team,
        "system",
        action::LOCAL_RUN_FELL_BACK,
        run_id,
        reason.as_str(),
    )
    .await;
    // A plan round that ends is not a move: its plan goes on in the run.
    if kind != RoundKind::Plan {
        super::notice(
            state,
            team,
            &rec.person,
            Moment::MovedToCloud,
            "moved_to_cloud",
            &rec.ticket_key,
            run_id,
            rec.round,
            // The machine's epoch: the runner's own "moved" notice, on the
            // lease it lost, has the same key.
            rec.lease.epoch,
        )
        .await;
    }
    match kind {
        // A plan round: the run goes on from the machine's plan, or the
        // cloud plans it (`plan_here`).
        RoundKind::Plan => {
            super::plan_here::after_round(state, &t, team, run_id, &rec, reason).await;
            super::fix_route::release_or_later(state, team, run_id, rec.round).await;
            Went::On
        }
        k if is_fix(k) => match super::fix_route::to_cloud(state, team, run_id, reason).await {
            true => Went::On,
            false => stopped(NOT_SENT),
        },
        _ => {
            // A run no machine ever claimed started in the cloud.
            let _ = t.set_origin(team, run_id, Executor::Cloud, "").await;
            let went = continue_run(state, &t, team, run_id, &rec, landing, reason).await;
            if matches!(went, Went::On) {
                super::fix_route::release_or_later(state, team, run_id, rec.round).await;
            }
            went
        }
    }
}

/// The run goes on in the cloud as the same run, from its plan, with the
/// round's last accepted work on its branch when there is some.
async fn continue_run(
    state: &WorkerState,
    t: &Tables,
    team: &str,
    run_id: &str,
    rec: &RunRecord,
    landing: Option<&LandMessage>,
    reason: RouteReason,
) -> Went {
    let ticket: TicketMessage = match t.blob(&Tables::blob_key(team, run_id, 0, "ticket")).await {
        Ok(Some(m)) => m,
        _ => {
            warn!(
                run_id,
                "Local runs: the run's ticket is gone; it can't go on in the cloud"
            );
            crate::passes::add_progress_note(
                state,
                team,
                run_id,
                "The run couldn't go on in CoderHelm's cloud: what it started from is gone. Start it again from the ticket.",
            )
            .await;
            return stopped("what the run started from is gone");
        }
    };
    // The work so far: the failed landing's upload, else the round's last
    // checkpoint.
    let key = match landing {
        Some(l) => l.upload_key.clone(),
        None => super::land::rec_text(state, team, run_id, "local_checkpoint").await,
    };
    let branch = super::land::rec_text(state, team, run_id, "local_branch").await;
    let mut resumed = false;
    if !key.is_empty() && !branch.is_empty() {
        let (owner, name) = (&ticket.repo_owner, &ticket.repo_name);
        let on = (owner.as_str(), name.as_str(), branch.as_str());
        match carry_work(
            state,
            t,
            &ticket.team_id,
            ticket.installation_id,
            run_id,
            &key,
            on,
            rec.kind,
            false,
        )
        .await
        {
            Ok(true) => {
                crate::passes::save_checkpoint(
                    state,
                    team,
                    run_id,
                    "implement_started",
                    &branch,
                    0,
                    &crate::models::TokenUsage::default(),
                )
                .await;
                resumed = true;
            }
            Ok(false) => {}
            Err(e) => {
                warn!(run_id, error = %e, "Local runs: the machine's work so far wasn't carried over");
                if let Some(line) = super::land::left_alone(&e) {
                    super::land::say_left_alone(state, team, run_id, &line).await;
                }
            }
        }
    }
    let who = if rec.person_name.is_empty() {
        "The assignee".to_string()
    } else {
        rec.person_name.clone()
    };
    let why = match (landing.is_some(), resumed) {
        _ if reason == RouteReason::HandedBack => {
            format!("{who} gave the run back; CoderHelm's cloud goes on from its branch")
        }
        (true, true) => {
            format!("{who}'s machine finished; CoderHelm's cloud goes on from its work")
        }
        (true, false) => {
            format!("{who}'s machine finished; CoderHelm's cloud goes on from the branch")
        }
        (false, true) => {
            format!("{who}'s machine didn't finish; CoderHelm's cloud goes on from its work so far")
        }
        (false, false) => format!("{who}'s machine didn't take the run; CoderHelm's cloud runs it"),
    };
    match crate::passes::send_next_step(
        state,
        &ticket,
        run_id,
        &why,
        crate::passes::run_guard::NextStep::Owed,
        5,
    )
    .await
    {
        crate::passes::Handoff::Continued => Went::On,
        crate::passes::Handoff::Stopped(reason) => {
            warn!(run_id, reason = %reason, "Local runs: the cloud couldn't go on");
            Went::Stopped(reason)
        }
    }
}

/// Puts the work CoderHelm keeps of a run its person took over on a branch
/// (`given::PutKept`), while they wait for their copy or their answer. The
/// answer: `on`, whether it is there now. Nothing kept is let go of unless it
/// is on the run's own branch.
pub(crate) async fn put_kept(state: &WorkerState, m: &PutKept) -> Result<bool, String> {
    let t = tables(state);
    let (team, run) = (m.team_id.as_str(), m.run_id.as_str());
    let rec = t.run_local(team, run).await?.ok_or("no such run")?;
    let kept = super::land::read_text(state, team, run, "local_checkpoint").await?;
    if rec.state != Some(LocalState::TakenOver) || kept.is_empty() || kept != m.key {
        return Ok(false);
    }
    let Some(acc) = t.blob::<super::land::Accepted>(&kept).await? else {
        return Ok(false);
    };
    let (owner, name) = acc
        .repo
        .split_once('/')
        .ok_or("the work names no repository")?;
    let on = (owner, name, m.branch.as_str());
    let app = acc.installation_id;
    if !carry_work(state, &t, team, app, run, &kept, on, rec.kind, true).await? {
        return Ok(false);
    }
    if m.own {
        t.kept_is_on_branch(team, run, &kept).await?;
    }
    Ok(true)
}

/// What [`carry_work`] said it left out of the work.
const LEFT_OUT: &str = "local_carry_left_out";

/// The accepted work at `key` written on the run's branch (from the base
/// it was made on), with the person as its author. `false` when there was
/// nothing to carry. `kind`: the round it was made in. `theirs`: only while
/// the run is still with the person who took it over, and keeps this work.
#[allow(clippy::too_many_arguments)]
async fn carry_work(
    state: &WorkerState,
    t: &Tables,
    team: &str,
    installation_id: u64,
    run_id: &str,
    key: &str,
    on: (&str, &str, &str),
    kind: RoundKind,
    theirs: bool,
) -> Result<bool, String> {
    let Some(acc) = t.blob::<super::land::Accepted>(key).await? else {
        return Ok(false);
    };
    if acc.commits.is_empty() || acc.base_sha.is_empty() {
        return Ok(false);
    }
    let github = crate::clients::github::GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        installation_id,
        &state.http,
    )
    .map_err(|e| e.to_string())?;
    // Its landing wrote it already, lockfiles and all.
    let sha = match super::land::written(state, team, run_id, key).await {
        Some(sha) => sha,
        None => {
            let person = super::member(state, team, &acc.person_id)
                .await
                .ok_or("the person is no longer a member")?;
            let author = super::land::person_identity(&github, &person).await?;
            let committer = super::land::bot_identity(&github).await?;
            let who = (&author, &committer);
            let base = &acc.base_sha;
            let made = super::land::rebuild_kept(&github, kind, on, base, &acc.commits, who);
            let (sha, left) = made.await?;
            if !left.is_empty() {
                crate::passes::add_progress_note_once(state, team, run_id, LEFT_OUT, &left).await;
            }
            sha
        }
    };
    let offered = super::hand_off::OFFERED_HEAD;
    let offered = super::land::rec_text(state, team, run_id, offered).await;
    let paths = super::land::touched(&acc.commits);
    // A fix round's branch is its pull request's: what came there since stays.
    let earlier = match is_fix(kind) {
        true => super::land::Earlier::Nothing,
        false => super::land::Earlier::UpTo(&offered),
    };
    // It may have gone back to CoderHelm while this was made.
    if theirs {
        let rec = t.run_local(team, run_id).await?.ok_or("no such run")?;
        let kept = super::land::read_text(state, team, run_id, "local_checkpoint").await?;
        if rec.state != Some(LocalState::TakenOver) || kept != key {
            return Ok(false);
        }
    }
    super::land::put_on_branch(&github, on, &sha, earlier, &paths).await?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::local_runs::lease::Lease;

    const NOW: i64 = 1_800_000_000;

    fn rec(epoch: u64, holder: &str, until: i64) -> RunRecord {
        RunRecord {
            executor: Executor::Local,
            round: 1,
            lease: Lease {
                epoch,
                holder: holder.into(),
                until,
            },
            ..Default::default()
        }
    }

    fn work(state: &str, fallback_at: i64) -> Work {
        Work {
            round: 1,
            state: state.into(),
            fallback_at,
            ..Default::default()
        }
    }

    #[test]
    fn an_unclaimed_round_goes_to_the_cloud_only_when_due() {
        let r = rec(0, "", 0);
        let w = work("queued", NOW + 300);
        assert_eq!(decide(&r, Some(&w), 0, 1, 600, NOW), Due::Later(300));
        assert_eq!(
            decide(&r, Some(&w), 0, 1, 600, NOW + 300),
            Due::Cloud(RouteReason::AssigneeOfflineWaited)
        );
        // A long wait hops.
        let far = work("offered", NOW + 4 * 3600);
        assert_eq!(decide(&r, Some(&far), 0, 1, 600, NOW), Due::Later(900));
    }

    #[test]
    fn only_a_persons_choice_moves_a_run_somebody_took_over() {
        let mut r = rec(2, "user:priya", NOW - 500);
        assert!(may_move(&r, RouteReason::AssigneeOfflineWaited));
        r.state = Some(LocalState::TakenOver);
        assert!(!may_move(&r, RouteReason::AssigneeOfflineWaited));
        assert!(!may_move(&r, RouteReason::RunnerNotReady));
        assert!(may_move(&r, RouteReason::OverrideCloud));
    }

    #[test]
    fn a_check_for_a_moved_epoch_or_another_round_is_dropped() {
        let r = rec(3, "local:desk", NOW + 90);
        let w = work("claimed", 0);
        assert_eq!(decide(&r, Some(&w), 2, 1, 600, NOW), Due::Drop);
        assert_eq!(decide(&r, Some(&w), 3, 2, 600, NOW), Due::Drop);
        assert_eq!(decide(&r, None, 3, 1, 600, NOW), Due::Drop);
        let mut cloud = r.clone();
        cloud.executor = Executor::Cloud;
        assert_eq!(decide(&cloud, Some(&w), 3, 1, 600, NOW), Due::Drop);
    }

    #[test]
    fn a_live_lease_is_checked_again_and_a_lapse_waits_for_the_team() {
        let w = work("claimed", 0);
        let live = rec(3, "local:desk", NOW + 90);
        assert_eq!(decide(&live, Some(&w), 3, 1, 600, NOW), Due::Later(120));
        let lapsed = rec(3, "local:desk", NOW - 100);
        assert_eq!(decide(&lapsed, Some(&w), 3, 1, 600, NOW), Due::Later(500));
        assert_eq!(
            decide(&lapsed, Some(&w), 3, 1, 600, NOW + 500),
            Due::Cloud(RouteReason::AssigneeOfflineWaited)
        );
    }

    #[test]
    fn a_taken_over_run_never_goes_to_the_cloud_by_itself() {
        // The person's takeover moved the lease to them; it lapses after
        // three minutes, and the run still waits for them.
        let mut r = rec(4, "person:USER#priya", NOW - 3600);
        r.state = Some(LocalState::TakenOver);
        let w = work("claimed", NOW - 60);
        assert_eq!(decide(&r, Some(&w), 4, 1, 600, NOW), Due::Drop);
        assert_eq!(decide(&r, None, 4, 1, 600, NOW + 86_400), Due::Drop);
        assert_eq!(reason_of("handed_back"), RouteReason::HandedBack);
    }

    #[test]
    fn to_cloud_reasons_read_as_route_reasons() {
        assert_eq!(reason_of("runner_not_ready"), RouteReason::RunnerNotReady);
        assert_eq!(reason_of("policy_denied"), RouteReason::PolicyDenied);
        assert_eq!(reason_of("plan_limit"), RouteReason::RunnerNotReady);
        assert_eq!(reason_of("override_cloud"), RouteReason::OverrideCloud);
    }

    #[test]
    fn the_lapse_wait_follows_the_policy() {
        use common::local_runs::api::policy::{Fallback, LocalRunsPolicy};
        // Nobody chose: wait for the machine, up to the longest hold.
        let p = LocalRunsPolicy::default();
        assert_eq!(lapse_wait_secs(&p), 16 * 3600);
        let hold = LocalRunsPolicy {
            fallback: Fallback::Wait,
            max_hold_hours: 2,
            ..Default::default()
        };
        assert_eq!(lapse_wait_secs(&hold), 7200);
        // The team's saved 10 minutes is kept.
        let ten = LocalRunsPolicy {
            fallback: Fallback::WaitThenCloud,
            ..Default::default()
        };
        assert_eq!(lapse_wait_secs(&ten), 600);
    }
}
