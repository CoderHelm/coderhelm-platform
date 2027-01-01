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
use common::local_runs::landing;
use common::local_runs::rounds;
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

pub(crate) use common::local_runs::store::lapse_wait_secs;

/// When the cloud takes a round whose machine went quiet. `None`: a machine
/// has it, or none has claimed it.
fn quiet_until(rec: &RunRecord, work: Option<&Work>, lapse_wait: i64, now: i64) -> Option<i64> {
    let claimed = work.is_some_and(|w| w.state == "claimed") && !rec.lease.holder.is_empty();
    (claimed && rec.lease.until < now).then_some(rec.lease.until + lapse_wait)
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
        super::sent_work::run_ended(state, &m.team_id, &m.run_id, false).await;
        return Ok(());
    }
    if matches!(m.tick, Tick::PullClosed) {
        super::sent_work::run_ended(state, &m.team_id, &m.run_id, true).await;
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
    if matches!(m.tick, Tick::ToCloud { .. } | Tick::Check { .. }) && half_moved(&rec) {
        move_on(state, &t, &m, &rec).await;
        return Ok(());
    }
    match &m.tick {
        // The run went on already, or ended: what was said while its person
        // had it is looked at once no step of it works.
        Tick::GivenBack => {
            super::fix_route::release_or_later(state, &m.team_id, &m.run_id, rec.round).await;
        }
        Tick::ToCloud { reason, epoch } => {
            if rec.executor == Executor::Local {
                let why = reason_of(reason);
                let stayed = move_or_later(state, &m, why, *epoch).await;
                if stayed && why == RouteReason::OverrideCloud {
                    say_who_has_it(state, &t, &m).await;
                }
            }
        }
        Tick::Move => {
            super::move_run::run(state, &m.team_id, &m.run_id).await?;
        }
        Tick::PullClosed => {}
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
                    // Its page names the time, and until then nothing takes
                    // the run for one that died.
                    if let Some(at) = quiet_until(&rec, work.as_ref(), lapse, now())
                        .filter(|at| *at != rec.fallback_at)
                    {
                        let sets = [("local_fallback_at", n(at))];
                        if let Err(e) = t.set_run(team, run_id, &sets).await {
                            warn!(run_id, error = %e, "Local runs: when the cloud takes the run wasn't kept");
                        }
                    }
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

/// How often a fix round's move that stopped halfway goes on.
const MOVE_MOST: u32 = 10;
const MOVE_TRIES: &str = "local_move_tries";

/// Whether the cloud took a fix round and its worker stopped before the round
/// was sent.
fn half_moved(rec: &RunRecord) -> bool {
    rec.executor == Executor::Cloud
        && rec.state == Some(LocalState::MovedToCloud)
        && rec.lease.holder == landing::MOVER
        && rec.landing.is_none()
        && is_fix(rec.kind)
}

/// Goes on with such a move once whoever began it is gone.
async fn move_on(state: &WorkerState, t: &Tables, m: &TickMessage, rec: &RunRecord) {
    let (team, run_id) = (m.team_id.as_str(), m.run_id.as_str());
    if rec.lease.until >= now() {
        return later(state, m, "another worker may still move it").await;
    }
    let tries = match super::land::read_text(state, team, run_id, MOVE_TRIES).await {
        Ok(n) => n.parse::<u32>().unwrap_or(0) + 1,
        Err(e) => return later(state, m, &e).await,
    };
    if tries > MOVE_MOST {
        let by = (landing::MOVER, rec.lease.epoch);
        super::land::end_as(t, team, run_id, by, &[]).await;
        let line = "This round couldn't be started in CoderHelm's cloud. Nothing was removed. A new comment on the pull request starts a new round.";
        crate::passes::add_progress_note(state, team, run_id, line).await;
        super::fix_route::release_after_fix(state, team, run_id, rec.round).await;
        return;
    }
    let seen = rec.lease.epoch;
    let sets = [(MOVE_TRIES, s(&tries.to_string()))];
    let took = t.take_over(team, run_id, seen, landing::MOVER, now(), &sets);
    match took.await {
        Ok(Write::Done) => {}
        Ok(Write::Refused) => return,
        Err(e) => return later(state, m, &e).await,
    }
    let mv = Moving {
        team,
        run_id,
        rec,
        reason: rec.route_reason.unwrap_or(RouteReason::RunnerNotReady),
        kind: rec.kind,
        landing: None,
        epoch: seen + 1,
    };
    if let Went::Later { why, .. } = go_on(state, t, mv).await {
        later(state, m, &why).await;
    }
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

/// A person asked for the cloud and the run didn't move, because it went on
/// first: its page says who has it and what works now.
async fn say_who_has_it(state: &WorkerState, t: &Tables, m: &TickMessage) {
    let rec = match t.run_local(&m.team_id, &m.run_id).await {
        Ok(Some(rec)) => rec,
        Ok(None) => return,
        Err(e) => {
            warn!(run_id = %m.run_id, error = %e, "Local runs: who has the run wasn't read");
            return;
        }
    };
    if let Some(line) = who_has_it(&rec, now()) {
        crate::passes::add_progress_note(state, &m.team_id, &m.run_id, &line).await;
    }
}

/// [`say_who_has_it`] in words. `None`: the cloud has it, as they asked.
fn who_has_it(rec: &RunRecord, now: i64) -> Option<String> {
    if rec.executor != Executor::Local {
        return None;
    }
    let name = |n: &str, none: &str| match n.trim() {
        "" => none.to_string(),
        n => n.to_string(),
    };
    let why = match rec.state {
        Some(LocalState::TakenOver) => format!(
            "{} had just taken it over. It goes on when they give it back.",
            name(&rec.person_name, "a teammate")
        ),
        Some(LocalState::Pushed) => {
            "the machine had finished, and its work is on the branch already.".into()
        }
        Some(LocalState::Uploading | LocalState::Checking) => {
            "the machine had finished, and CoderHelm checks its work now.".into()
        }
        _ if rec.lease.holder.is_empty() || rec.lease.until < now => {
            "it changed at the same moment. Send it to the cloud again to move it.".into()
        }
        _ => format!(
            "{} had just started on it, and works on it now. Send it to the cloud again to move it all the same.",
            name(&rec.machine_name, "a machine")
        ),
    };
    Some(format!("This run didn't move to CoderHelm's cloud: {why}"))
}

/// Moves the run, or has this tick come again when it couldn't be now. True
/// when it stays where it is, because it went on first.
async fn move_or_later(
    state: &WorkerState,
    m: &TickMessage,
    reason: RouteReason,
    epoch: Option<u64>,
) -> bool {
    let moved = to_cloud_at(state, &m.team_id, &m.run_id, reason, None, epoch).await;
    if let Went::Later { why, begun } = &moved {
        let again = match *begun {
            true => moves(&m.team_id, &m.run_id, m.round, reason),
            false => m.clone(),
        };
        later(state, &again, why).await;
        return false;
    }
    matches!(moved, Went::Stopped(why) if why == WENT_ON || why == MOVED_FIRST)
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

pub(super) fn stopped(why: &str) -> Went {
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
        if rec.kind == RoundKind::Plan {
            // Nothing is planned yet, and the plan builds on their commits.
            use crate::passes::kept_work::{FIELD, HEAD};
            let kept = [(FIELD, s(branch)), (HEAD, s(""))];
            t.set_run(team, run_id, &kept).await?;
        } else if !is_fix(rec.kind) {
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
                Ok(true) => {
                    super::fix_route::move_over(t, team, run_id, rec).await;
                    Went::On
                }
                Ok(false) => stopped(NOT_SENT),
                Err(e) => {
                    warn!(run_id, error = %e, "Local runs: the given-back round wasn't sent");
                    stopped(NOT_SENT)
                }
            }
        } else if rec.kind == RoundKind::Plan {
            match super::plan_here::after_round(state, t, team, run_id, rec, why).await {
                Ok(()) => Went::On,
                Err(why) => Went::Stopped(why),
            }
        } else if let Err(e) = t.set_run(team, run_id, &[("local_trust", s(""))]).await {
            // It moved before, so no move sets aside what the machine
            // checked: that isn't what the person pushed.
            warn!(run_id, error = %e, "Local runs: the machine's checks still count for the run");
            stopped("the machine's checks couldn't be set aside")
        } else {
            let mv = Moving {
                team,
                run_id,
                rec,
                reason: why,
                kind: rec.kind,
                landing: None,
                epoch: rec.lease.epoch,
            };
            continue_run(state, t, &mv).await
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

pub(super) const TAKEN: &str = "a person has the run";
pub(super) const MOVED_FIRST: &str = "something else moved the run first";
pub(super) const NOT_SENT: &str = "the round couldn't be sent";
const WENT_ON: &str = "the run went on since";

/// A round on an open pull request.
pub(super) fn is_fix(kind: RoundKind) -> bool {
    use RoundKind::{CiFix, Conflict, HumanReview, ReviewFix};
    matches!(kind, ReviewFix | HumanReview | CiFix | Conflict)
}

/// A round of the ticket's own code, which the cloud goes on with.
fn codes(kind: RoundKind) -> bool {
    kind != RoundKind::Plan && !is_fix(kind)
}

/// Whether the run may go to the cloud for this reason. One its person took
/// over stays with them, also when the move was decided before they did;
/// only somebody's own choice of the cloud moves it.
pub(super) fn may_move(rec: &RunRecord, reason: RouteReason) -> bool {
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
        Ok(work) => work.or_else(|| rec.ended_round.as_deref().cloned()),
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
    // Its work landed after the move was asked for: no round is left to move.
    let landed = rec.state == Some(LocalState::Pushed) && rec.landing.is_none() && work.is_none();
    if epoch.is_some() && landed {
        info!(run_id, "Local runs: the round's work is on its branch");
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
                return stopped(MOVED_FIRST);
            }
            rec = now;
            back = Some(b.landing);
        }
    }
    let taken_back = back.is_some();
    let landing = landing.or(back.as_ref());
    let kind = work.as_ref().map(Work::kind).unwrap_or(rec.kind);
    // The work goes with the run: kept on it until it is on the branch and
    // the cloud has gone on.
    let kept = landing
        .cloned()
        .or_else(|| rec.landing.clone())
        .or_else(|| checkpoint_landing(team, run_id, &rec, kind));
    let mut sets = vec![
        ("executor", s("cloud")),
        ("route_reason", s(reason.as_str())),
        ("local_state", s(state_str(LocalState::MovedToCloud))),
    ];
    let epoch = rec.lease.epoch + 1;
    match &kept {
        Some(k) if rec.landing.as_ref().map(|l| &l.upload_key) == Some(&k.upload_key) => {
            sets.push(landing::taken_along(epoch))
        }
        Some(k) => sets.extend(landing::keep_at(k, epoch, now())),
        None => sets.extend(landing::done()),
    }
    // The cloud codes from here on: what the machine checked isn't what the
    // pull request will hold. With the move itself, so a run never moves
    // with it.
    if codes(kind) {
        sets.push(("local_trust", s("")));
        // No machine goes on from it after the cloud did. A fix round's is
        // put where the cloud finds it first (`sent_work`).
        sets.push((common::local_runs::store::WORK_WENT, s(&rec.checkpoint)));
    }
    sets.push((MOVE_TRIES, s("")));
    // A round no machine claimed is named only where it waits: the run says
    // which one the cloud has, or its message would not be found.
    if let Some(w) = &work {
        sets.push(("local_round", n(w.round)));
        sets.push(("local_round_kind", s(kind.as_str())));
    }
    let of = work.as_ref().map_or(rec.round, |w| w.round);
    sets.extend(rounds::moved(&rec, of, kind, reason, now()));
    match t
        .take_over(team, run_id, rec.lease.epoch, landing::MOVER, now(), &sets)
        .await
    {
        Ok(Write::Done) => {}
        Ok(Write::Refused) => {
            info!(run_id, "Local runs: someone else moved the run first");
            return stopped(MOVED_FIRST);
        }
        Err(e) => {
            warn!(run_id, error = %e, "Local runs: the run couldn't be moved to the cloud");
            return not_now("the run couldn't be moved to the cloud", landing.is_some());
        }
    }
    if taken_back {
        super::check_there::settled(&t, team, run_id, round).await;
    }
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
    let mv = Moving {
        team,
        run_id,
        rec: &rec,
        reason,
        kind,
        landing: kept.as_ref(),
        epoch,
    };
    go_on(state, &t, mv).await
}

/// The machine's last accepted work as a landing, for a round of coding that
/// moves before it finished.
fn checkpoint_landing(
    team: &str,
    run_id: &str,
    rec: &RunRecord,
    kind: RoundKind,
) -> Option<LandMessage> {
    (codes(kind) && !rec.checkpoint.is_empty()).then(|| LandMessage {
        team_id: team.to_string(),
        run_id: run_id.to_string(),
        round: rec.round,
        epoch: rec.lease.epoch,
        upload_key: rec.checkpoint.clone(),
        regenerate: Vec::new(),
        flags: Vec::new(),
        cloud: String::new(),
        tries: 0,
    })
}

/// Whether the machine sent it as its finished work, by the name the gateway
/// keeps it under. A landing that failed names it as the run's checkpoint
/// too, so that doesn't tell.
fn is_final(l: &LandMessage) -> bool {
    let name = l.upload_key.rsplit('/').next();
    name.is_some_and(|n| n.starts_with("upload-"))
}

/// A move to the cloud that has the run's lease.
struct Moving<'a> {
    team: &'a str,
    run_id: &'a str,
    /// The run as it was when the move took it.
    rec: &'a RunRecord,
    reason: RouteReason,
    kind: RoundKind,
    /// The work that goes with it.
    landing: Option<&'a LandMessage>,
    epoch: u64,
}

/// The rest of a move whose worker stopped halfway: its work is still kept
/// on the run.
pub(super) async fn go_on_moving(state: &WorkerState, m: &LandMessage) {
    let t = tables(state);
    let (team, run_id) = (m.team_id.as_str(), m.run_id.as_str());
    let Ok(Some(rec)) = t.run_local(team, run_id).await else {
        return;
    };
    if landing::pickup(&rec, m, now()) != landing::Pickup::Move {
        return;
    }
    let seen = rec.lease.epoch;
    let mut sets = vec![
        ("local_state", s(state_str(LocalState::MovedToCloud))),
        landing::taken_along(seen + 1),
    ];
    if codes(rec.kind) {
        sets.push(("local_trust", s("")));
    }
    match t
        .take_over(team, run_id, seen, landing::MOVER, now(), &sets)
        .await
    {
        Ok(Write::Done) => {}
        Ok(Write::Refused) => return,
        Err(e) => {
            warn!(run_id, error = %e, "Local runs: the move to the cloud didn't go on");
            return;
        }
    }
    info!(
        run_id,
        "Local runs: going on with a move that stopped halfway"
    );
    let mv = Moving {
        team,
        run_id,
        rec: &rec,
        reason: rec.route_reason.unwrap_or(RouteReason::RunnerNotReady),
        kind: rec.kind,
        landing: Some(m),
        epoch: seen + 1,
    };
    go_on(state, &t, mv).await;
}

/// The move itself, once the cloud has the run. Work that couldn't be put on
/// its branch stays on the run, and the stuck run sweep sends it again.
async fn go_on(state: &WorkerState, t: &Tables, mv: Moving<'_>) -> Went {
    let (team, run_id, rec) = (mv.team, mv.run_id, mv.rec);
    // Nothing to keep: the lease is over at once. A fix round's is over when
    // the round was sent (`fix_route::to_cloud`).
    if mv.landing.is_none() && !is_fix(mv.kind) {
        let _ = t.release(team, run_id, landing::MOVER, mv.epoch, &[]).await;
    }
    // A move before coding is over once the cloud has the run again: its
    // coder writes from here on.
    if rec.move_ask.is_some() {
        let _ = t.settle_move(team, run_id).await;
    }
    let _ = t.delete_work(team, &rec.person, run_id).await;
    let went = match mv.kind {
        // A plan round: the run goes on from the machine's plan, or the
        // cloud plans it (`plan_here`).
        RoundKind::Plan => {
            let went = super::plan_here::after_round(state, t, team, run_id, rec, mv.reason).await;
            // Its given-back start comes again, and what waited after it.
            if went.is_ok() || rec.given_branch.is_empty() {
                super::fix_route::release_or_later(state, team, run_id, rec.round).await;
            }
            match went {
                Ok(()) => Went::On,
                Err(why) => Went::Stopped(why),
            }
        }
        // It sends what waited for the round itself.
        k if is_fix(k) => match super::fix_route::to_cloud(state, team, run_id, mv.reason).await {
            Ok(true) => Went::On,
            // The next event runs it, unless its person waits for it.
            Ok(false) if mv.reason != RouteReason::HandedBack => Went::On,
            Ok(false) => stopped(NOT_SENT),
            // Finished work on its way is asked for again by itself.
            Err(why) if mv.landing.is_some() => Went::Stopped(why),
            Err(why) => Went::Later { why, begun: true },
        },
        _ => {
            // A run no machine ever claimed started in the cloud.
            let _ = t.set_origin(team, run_id, Executor::Cloud, "").await;
            let went = continue_run(state, t, &mv).await;
            if matches!(went, Went::On) {
                super::fix_route::release_or_later(state, team, run_id, rec.round).await;
            }
            went
        }
    };
    if let Went::Stopped(why) | Went::Later { why, .. } = &went {
        warn!(run_id, why = %why, "Local runs: the move to the cloud didn't end");
    }
    if mv.landing.is_some() {
        let sets = match &went {
            Went::On => landing::done(),
            Went::Stopped(_) | Went::Later { .. } => Vec::new(),
        };
        super::land::end_as(t, team, run_id, (landing::MOVER, mv.epoch), &sets).await;
    }
    went
}

/// [`next_step`], and whether the run goes on.
async fn continue_run(state: &WorkerState, t: &Tables, mv: &Moving<'_>) -> Went {
    match next_step(state, t, mv).await {
        Ok(()) => Went::On,
        Err(why) => Went::Stopped(why),
    }
}

/// The run goes on in the cloud as the same run, from its plan, with the
/// round's last accepted work on its branch when there is some.
///
/// `Err` when it can't go on now: its work couldn't be carried over, or the
/// next step wasn't queued.
async fn next_step(state: &WorkerState, t: &Tables, mv: &Moving<'_>) -> Result<(), String> {
    let (team, run_id, rec) = (mv.team, mv.run_id, mv.rec);
    let ticket: Option<TicketMessage> = t
        .blob(&Tables::blob_key(team, run_id, 0, "ticket"))
        .await
        .or_else(|e| match mv.landing {
            Some(_) => Err(e),
            None => Ok(None),
        })?;
    let Some(ticket) = ticket else {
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
        // Its person gave it back: it ends with where their work is.
        return match mv.reason {
            RouteReason::HandedBack => Err("what the run started from is gone".into()),
            _ => Ok(()),
        };
    };
    // The work so far: the failed landing's upload, else the round's last
    // checkpoint.
    let branch = match mv.landing {
        Some(_) => super::land::read_text(state, team, run_id, "local_branch").await?,
        None => String::new(),
    };
    let resumed = match mv.landing {
        Some(l) if !branch.is_empty() => carry(state, t, &ticket, mv, l, &branch).await?,
        _ => false,
    };
    let who = if rec.person_name.is_empty() {
        "The assignee".to_string()
    } else {
        rec.person_name.clone()
    };
    let finished = mv.landing.is_some_and(is_final);
    let why = match (finished, resumed) {
        _ if mv.reason == RouteReason::HandedBack => {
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
        crate::passes::run_guard::NextStep::Moved,
        5,
    )
    .await
    {
        crate::passes::Handoff::Continued => Ok(()),
        crate::passes::Handoff::Stopped(reason) => Err(reason),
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
    let Some(mut acc) = t.blob::<super::land::Accepted>(&kept).await? else {
        return Ok(false);
    };
    super::land::in_own_words(state, team, run, &mut acc).await;
    let (owner, name) = acc
        .repo
        .split_once('/')
        .ok_or("the work names no repository")?;
    let on = (owner, name, m.branch.as_str());
    if !write_kept(state, &t, &rec, team, &kept, &acc, on).await? {
        return Ok(false);
    }
    if m.own {
        t.kept_is_on_branch(team, run, &kept, &m.branch).await?;
    }
    Ok(true)
}

/// The accepted work `acc`, kept at `key`, written on the run's branch
/// (from the base it was made on), with the person as its author. `false`
/// when there is nothing to write, or when the run isn't with the person who
/// took it over any more. The run's lease is theirs, so the run keeps only
/// that the commit is CoderHelm's, when a machine made the work.
async fn write_kept(
    state: &WorkerState,
    t: &Tables,
    rec: &RunRecord,
    team: &str,
    key: &str,
    acc: &super::land::Accepted,
    on: (&str, &str, &str),
) -> Result<bool, String> {
    use super::land;
    let run_id = rec.run_id.as_str();
    if acc.commits.is_empty() || acc.base_sha.is_empty() {
        return Ok(false);
    }
    let github = crate::clients::github::GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        acc.installation_id,
        &state.http,
    )
    .map_err(|e| e.to_string())?;
    // The landing of this very work may have written it, lockfiles and all.
    let landed = rec.landing.as_ref().is_some_and(|l| l.upload_key == key);
    let written = match landed {
        true => land::built(state, team, run_id).await?.remove(&acc.repo),
        false => None,
    };
    let sha = match written {
        Some(b) => b.sha,
        None => {
            let person = super::member(state, team, &acc.person_id)
                .await
                .ok_or("the person is no longer a member")?;
            let author = land::person_identity(&github, &person).await?;
            let committer = land::bot_identity(&github).await?;
            let who = (&author, &committer);
            let made = land::rebuild_kept(&github, rec.kind, on, &acc.base_sha, &acc.commits, who);
            let (sha, left) = made.await?;
            if !left.is_empty() {
                crate::passes::add_progress_note_once(state, team, run_id, LEFT_OUT, &left).await;
            }
            let made = land::Built {
                sha: sha.clone(),
                base: acc.base_sha.clone(),
                ..Default::default()
            };
            let own = land::own_commit(t, (team, run_id), key, &acc.repo, &made).await?;
            if let Some(own) = own {
                t.set_run(team, run_id, &[own]).await?;
            }
            sha
        }
    };
    let offered = land::read_text(state, team, run_id, super::hand_off::OFFERED_HEAD).await?;
    let paths = land::touched(&acc.commits);
    // It may have gone back to CoderHelm while this was made.
    let now = t.run_local(team, run_id).await?.ok_or("no such run")?;
    let kept = land::read_text(state, team, run_id, "local_checkpoint").await?;
    if now.state != Some(LocalState::TakenOver) || kept != key {
        return Ok(false);
    }
    let theirs = super::theirs::mark(t, (team, run_id), &acc.person_id).await?;
    land::put_on_branch(
        &github,
        &theirs,
        on,
        &sha,
        earlier(rec.kind, &offered),
        &paths,
    )
    .await?;
    Ok(true)
}

/// Which commits on its branch the kept work of a round takes the place of.
/// A fix round's branch is its pull request's: what came there stays.
fn earlier(kind: RoundKind, offered: &str) -> super::land::Earlier<'_> {
    match is_fix(kind) {
        true => super::land::Earlier::Nothing,
        false => super::land::Earlier::UpTo(offered),
    }
}

/// What [`write_kept`] said it left out of the work.
const LEFT_OUT: &str = "local_carry_left_out";

/// What became of a machine's work in one repository when its run moved.
enum Carried {
    /// `there`: it was on the branch before.
    OnBranch { there: bool },
    /// There was none.
    Nothing,
    /// It clashes with what somebody put on the branch (`why`), so it is on
    /// a branch of its own.
    Aside { why: String, on: String },
    /// CoderHelm doesn't write it, and why.
    Never(String),
}

/// A machine's accepted work in one of the run's repositories, and where it
/// goes.
struct Part {
    /// The run's message for that repository.
    msg: TicketMessage,
    branch: String,
    /// Where the branch was when the round was offered.
    offered: String,
    work: super::land::Accepted,
}

impl Part {
    fn repo(&self) -> String {
        format!("{}/{}", self.msg.repo_owner, self.msg.repo_name)
    }
}

/// The accepted work that goes with `l`: the ticket's repository's, or each
/// repository's in a round across several. Whether there are several.
async fn parts_of(
    state: &WorkerState,
    t: &Tables,
    ticket: &TicketMessage,
    l: &LandMessage,
    branch: &str,
) -> Result<(Vec<Part>, bool), String> {
    use common::local_runs::api::run::Brief;
    use common::local_runs::store::PartUpload;
    let (team, run_id) = (l.team_id.as_str(), l.run_id.as_str());
    let own: Option<super::land::Accepted> = t.blob(&l.upload_key).await?;
    let brief: Option<Brief> = t
        .blob(&Tables::blob_key(team, run_id, l.round, "brief"))
        .await?;
    let others = brief.map(|b| b.parts).unwrap_or_default();
    if others.is_empty() {
        let offered = super::hand_off::OFFERED_HEAD;
        let offered = super::land::read_text(state, team, run_id, offered).await?;
        let one = own.map(|work| Part {
            msg: ticket.clone(),
            branch: branch.to_string(),
            offered,
            work,
        });
        return Ok((one.into_iter().collect(), false));
    }
    let landings: Vec<super::multi::Landing> = t
        .blob(&super::multi::landings_key(team, run_id, l.round))
        .await?
        .ok_or("where each repository lands is gone")?;
    let mut works: Vec<super::land::Accepted> = own.into_iter().collect();
    for p in &others {
        let key = Tables::part_key(team, run_id, l.round, &p.repo);
        works.extend(t.blob::<PartUpload>(&key).await?.map(|up| up.accepted));
    }
    let mut parts = Vec::new();
    for work in works.into_iter().filter(|w| !w.commits.is_empty()) {
        let to = landings
            .iter()
            .find(|l| l.repo.eq_ignore_ascii_case(&work.repo))
            .and_then(|l| Some((l, l.repo.split_once('/')?)));
        let Some((to, (owner, name))) = to else {
            return Err(format!("{} isn't a repository of this run", work.repo));
        };
        parts.push(Part {
            msg: super::multi::for_repo(ticket, owner, name, &to.base_branch),
            branch: to.branch.clone(),
            offered: to.head.clone(),
            work,
        });
    }
    Ok((parts, true))
}

/// Carries the machine's work over, in each of the run's repositories:
/// whether any of it is on the run's branch. `Err` when one couldn't be
/// written yet. The others are tried all the same, and the next try finds
/// them there.
async fn carry(
    state: &WorkerState,
    t: &Tables,
    ticket: &TicketMessage,
    mv: &Moving<'_>,
    l: &LandMessage,
    branch: &str,
) -> Result<bool, String> {
    let (team, run_id) = (mv.team, mv.run_id);
    let (mut parts, several) = parts_of(state, t, ticket, l, branch).await?;
    for part in &mut parts {
        super::land::in_own_words(state, team, run_id, &mut part.work).await;
    }
    let mut resumed = false;
    let mut everywhere = true;
    let mut failed: Option<String> = None;
    // The clashes, and what else there is to say.
    let (mut clashes, mut notes) = (Vec::new(), Vec::new());
    for part in &parts {
        let repo = part.repo();
        // As the landing names a repository of several (`land::land_parts`).
        let named = |why: String| match several {
            true => format!("in {repo}, {why}"),
            false => why,
        };
        let work = match several {
            true => format!("The machine's work in {repo}"),
            false => "The machine's work".to_string(),
        };
        let mut carried = carry_work(state, t, mv, l, part).await;
        for secs in super::land::TRY_AGAIN_SECS {
            let Err(e) = &carried else { break };
            warn!(run_id, repo, error = %e, "Local runs: the machine's work wasn't carried over; trying again");
            tokio::time::sleep(std::time::Duration::from_secs(secs)).await;
            carried = carry_work(state, t, mv, l, part).await;
        }
        match carried {
            Ok(Carried::OnBranch { there }) => {
                start_there(state, mv, part, several, there).await;
                resumed = true;
            }
            Ok(Carried::Nothing) => {}
            Ok(Carried::Aside { why, on }) => {
                clashes.extend(super::land::left_alone(&named(why)));
                notes.push(format!("{work} is on `{on}`."));
            }
            // It would be refused every time: the cloud writes it itself.
            Ok(Carried::Never(why)) => {
                everywhere = false;
                notes.push(format!("{work} isn't carried over: {why}."));
            }
            Err(e) => {
                failed.get_or_insert(named(e));
            }
        }
    }
    if let Some(e) = failed {
        let line = super::land::left_alone(&e).unwrap_or_else(|| "The machine's work couldn't be put on the run's branch yet. It is kept, and CoderHelm tries again.".into());
        super::land::say_left_alone(state, team, run_id, &line).await;
        return Err(e);
    }
    for line in &clashes {
        super::land::say_left_alone(state, team, run_id, line).await;
    }
    for note in &notes {
        crate::passes::add_progress_note(state, team, run_id, note).await;
    }
    // Every part of it is on a branch: no later round needs what is kept.
    if everywhere {
        super::sent_work::stays_on(t, team, run_id, branch, &l.upload_key).await;
    }
    Ok(resumed)
}

/// The cloud goes on with `part` from its branch. One of several repositories
/// whose work landed there before keeps how far it came.
async fn start_there(
    state: &WorkerState,
    mv: &Moving<'_>,
    part: &Part,
    several: bool,
    there: bool,
) {
    let (team, run_id, on) = (mv.team, mv.run_id, part.branch.as_str());
    let (at, usage) = ("implement_started", crate::models::TokenUsage::default());
    if !several {
        crate::passes::save_checkpoint(state, team, run_id, at, on, 0, &usage).await;
        return;
    }
    let (owner, name) = (&part.msg.repo_owner, &part.msg.repo_name);
    let was = crate::passes::load_repo_checkpoint(state, team, run_id, owner, name).await;
    if there && was.is_some_and(|(pass, b, _)| pass == "implement" && b == on) {
        return;
    }
    crate::passes::save_repo_checkpoint(state, team, run_id, owner, name, at, on, &usage).await;
}

/// The accepted work of `part` written on the run's branch (from the base it
/// was made on), with the person as its author. Written once: a second try
/// goes on with the same commits, and what is on the branch by then stays.
async fn carry_work(
    state: &WorkerState,
    t: &Tables,
    mv: &Moving<'_>,
    l: &LandMessage,
    part: &Part,
) -> Result<Carried, String> {
    use super::land;
    let (ticket, branch, acc) = (&part.msg, part.branch.as_str(), &part.work);
    if acc.commits.is_empty() || acc.base_sha.is_empty() {
        return Ok(Carried::Nothing);
    }
    let github = crate::clients::github::GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        ticket.installation_id,
        &state.http,
    )
    .map_err(|e| e.to_string())?;
    let (owner, name) = (&ticket.repo_owner, &ticket.repo_name);
    let on = (owner.as_str(), name.as_str(), branch);
    let full = part.repo();
    let mut built = land::built(state, mv.team, mv.run_id).await?;
    let known = built.get(&full).map(|b| b.sha.clone());
    let sha = match &known {
        Some(sha) => sha.clone(),
        None => {
            let Some(person) = super::find_member(state, &ticket.team_id, &acc.person_id).await?
            else {
                return Ok(Carried::Never("its author left the team".into()));
            };
            if person.github_login.is_empty() {
                return Ok(Carried::Never(
                    "its author has no linked GitHub login".into(),
                ));
            }
            for c in &acc.commits {
                if let Err(why) = land::decode(&c.files) {
                    return Ok(Carried::Never(why));
                }
            }
            let author = land::person_identity(&github, &person).await?;
            let committer = land::bot_identity(&github).await?;
            let who = (&author, &committer);
            let (kind, base) = (mv.kind, &acc.base_sha);
            let made = land::rebuild_kept(&github, kind, on, base, &acc.commits, who).await;
            let (sha, left) = match made {
                Ok(x) => x,
                Err(e) if e.starts_with(common::push_gate::outgoing::STOP_LEAD) => {
                    return Ok(Carried::Never(e))
                }
                Err(e) => return Err(e),
            };
            if !left.is_empty() {
                crate::passes::add_progress_note(state, &ticket.team_id, mv.run_id, &left).await;
            }
            let made = land::Built {
                sha: sha.clone(),
                base: base.clone(),
                left,
                ..Default::default()
            };
            let run = (mv.team, mv.run_id);
            let own = match mv.reason {
                RouteReason::HandedBack => None,
                _ => land::own_commit(t, run, &l.upload_key, &full, &made).await?,
            };
            built.insert(full, made);
            let text = serde_json::to_string(&built).unwrap_or_default();
            let mut sets = vec![(landing::BUILT, s(&text))];
            sets.extend(own);
            let by = (landing::MOVER, mv.epoch);
            match t
                .fenced(mv.team, mv.run_id, by.0, by.1, &sets, None)
                .await?
            {
                Write::Done => {}
                Write::Refused => return Err("the run moved on".into()),
            }
            sha
        }
    };
    let paths = land::touched(&acc.commits);
    let theirs = super::theirs::mark(t, (mv.team, mv.run_id), &acc.person_id).await?;
    match land::put_on_branch(
        &github,
        &theirs,
        on,
        &sha,
        earlier(mv.kind, &part.offered),
        &paths,
    )
    .await
    {
        Err(why) if land::clashed(&why) => {
            let aside = format!("{branch}-machine-{}", l.round);
            // Refused when an earlier try made it.
            github
                .new_branch_at(owner, name, &aside, &sha)
                .await
                .map_err(|e| format!("`{aside}` wasn't created ({e})"))?;
            Ok(Carried::Aside { why, on: aside })
        }
        put => put.map(|put| Carried::OnBranch {
            there: matches!(put, land::Put::There(_)),
        }),
    }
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
    fn a_quiet_machine_has_a_time_at_which_the_cloud_takes_its_round() {
        let claimed = work("claimed", 0);
        let quiet = rec(2, "device:mbp", NOW - 60);
        let at = |r: &RunRecord, w: &Work| quiet_until(r, Some(w), 600, NOW);
        assert_eq!(at(&quiet, &claimed), Some(NOW + 540));
        assert_eq!(at(&rec(2, "device:mbp", NOW + 60), &claimed), None);
        assert_eq!(at(&quiet, &work("queued", 0)), None);
        assert_eq!(quiet_until(&quiet, None, 600, NOW), None);
    }

    #[test]
    fn a_run_that_stayed_says_who_has_it() {
        let says = |state, until| {
            let mut r = rec(2, "device:mbp", until);
            r.state = Some(state);
            r.machine_name = "Priya's MacBook".into();
            r.person_name = "Priya".into();
            who_has_it(&r, NOW).unwrap()
        };
        for (state, until, part) in [
            (LocalState::Running, 60, "Priya's MacBook had just started"),
            (LocalState::Offered, -60, "Send it to the cloud again"),
            (LocalState::Checking, 60, "checks its work now"),
            (LocalState::Pushed, -60, "on the branch already"),
            (LocalState::TakenOver, -60, "Priya had just taken it over"),
        ] {
            let said = says(state, NOW + until);
            assert!(said.contains(part), "{state:?}: {said}");
        }
        let cloud = RunRecord::default();
        assert_eq!(cloud.executor, Executor::Cloud);
        assert_eq!(who_has_it(&cloud, NOW), None);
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
