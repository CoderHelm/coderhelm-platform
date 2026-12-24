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
//! `ToCloud { reason }` moves the run at once. The cloud takes the lease
//! (the epoch moves on, so the machine is fenced out), picks up the
//! round's last accepted checkpoint if there is one, and goes on as the
//! same run from its plan, or runs the fix round itself.

use common::local_runs::api::machines::{Executor, LocalState, Moment, RouteReason};
use common::local_runs::api::run::RoundKind;
use common::local_runs::landing;
use common::local_runs::store::{action, state_str, RunRecord, Tables, Work, Write};
use common::local_runs::{LandMessage, Tick, TickMessage};
use tracing::{info, warn};

use super::{now, s, tables};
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
    let Some(rec) = t.run_local(&m.team_id, &m.run_id).await? else {
        return Ok(());
    };
    // A person cancelled or closed it: nothing takes it further, wherever
    // its machine is, and its waiting round goes.
    if common::run_status::ended_by_person(&rec.status) {
        t.delete_work(&m.team_id, &rec.person, &m.run_id).await?;
        return Ok(());
    }
    match &m.tick {
        Tick::ToCloud { reason } => {
            if rec.executor == Executor::Local {
                to_cloud(state, &m.team_id, &m.run_id, reason_of(reason), None).await;
            }
        }
        Tick::Move => {
            super::move_run::run(state, &m.team_id, &m.run_id).await?;
        }
        Tick::Check { epoch } => {
            let work = t.work(&m.team_id, &rec.person, &m.run_id).await?;
            let lapse = match super::team_policy(state, &m.team_id).await {
                Some(p) => lapse_wait_secs(&p.local_runs),
                None => 600,
            };
            // Only checks are left, and nobody's work waits on the machine.
            let only_checks =
                super::check_there::first_landing(&t, &m.team_id, &m.run_id, m.round).await;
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
                    to_cloud(state, &m.team_id, &m.run_id, reason, None).await;
                }
            }
        }
    }
    Ok(())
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
/// goes on the run's branch for the cloud to go on from).
pub(crate) async fn to_cloud(
    state: &WorkerState,
    team: &str,
    run_id: &str,
    reason: RouteReason,
    landing: Option<&LandMessage>,
) {
    let t = tables(state);
    // Finished work its machine was to check again only lands.
    let first;
    let landing = match landing {
        Some(l) => Some(l),
        None => match super::check_there::to_cloud(state, &t, team, run_id, reason).await {
            Ok(()) => return,
            Err(l) => {
                first = l;
                first.as_ref()
            }
        },
    };
    let Ok(Some(rec)) = t.run_local(team, run_id).await else {
        return;
    };
    if !may_move(&rec, reason) {
        info!(
            run_id,
            "Local runs: a person took the run over; it stays with them"
        );
        return;
    }
    let work = t.work(team, &rec.person, run_id).await.ok().flatten();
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
    match t
        .take_over(team, run_id, rec.lease.epoch, landing::MOVER, now(), &sets)
        .await
    {
        Ok(Write::Done) => {}
        Ok(Write::Refused) => {
            info!(run_id, "Local runs: someone else moved the run first");
            return;
        }
        Err(e) => {
            warn!(run_id, error = %e, "Local runs: the run couldn't be moved to the cloud");
            return;
        }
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
    go_on(state, &t, mv).await;
}

/// The machine's last accepted work as a landing, for a round of coding that
/// moves before it finished.
fn checkpoint_landing(
    team: &str,
    run_id: &str,
    rec: &RunRecord,
    kind: RoundKind,
) -> Option<LandMessage> {
    let coding = !matches!(
        kind,
        RoundKind::Plan
            | RoundKind::ReviewFix
            | RoundKind::HumanReview
            | RoundKind::CiFix
            | RoundKind::Conflict
    );
    (coding && !rec.checkpoint.is_empty()).then(|| LandMessage {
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
    let sets = [
        ("local_state", s(state_str(LocalState::MovedToCloud))),
        landing::taken_along(seen + 1),
    ];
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
async fn go_on(state: &WorkerState, t: &Tables, mv: Moving<'_>) {
    let (team, run_id, rec) = (mv.team, mv.run_id, mv.rec);
    // Nothing to keep: the lease is over at once.
    if mv.landing.is_none() {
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
            super::plan_here::after_round(state, t, team, run_id, rec, mv.reason).await;
            Ok(())
        }
        RoundKind::ReviewFix | RoundKind::HumanReview | RoundKind::CiFix | RoundKind::Conflict => {
            super::fix_route::to_cloud(state, team, run_id, mv.reason).await
        }
        _ => {
            // A run no machine ever claimed started in the cloud.
            let _ = t.set_origin(team, run_id, Executor::Cloud, "").await;
            continue_run(state, t, &mv).await
        }
    };
    if let Err(why) = &went {
        warn!(run_id, why = %why, "Local runs: the move to the cloud didn't end");
    }
    if mv.landing.is_some() {
        let sets = match &went {
            Ok(()) => landing::done(),
            Err(_) => Vec::new(),
        };
        super::land::end_as(t, team, run_id, (landing::MOVER, mv.epoch), &sets).await;
    }
}

/// The run goes on in the cloud as the same run, from its plan, with the
/// round's last accepted work on its branch when there is some.
///
/// `Err` when it can't go on now: its work couldn't be carried over, or the
/// next step wasn't queued.
async fn continue_run(state: &WorkerState, t: &Tables, mv: &Moving<'_>) -> Result<(), String> {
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
        return Ok(());
    };
    // The work so far: the failed landing's upload, else the round's last
    // checkpoint.
    let branch = match mv.landing {
        Some(_) => super::land::try_text(state, team, run_id, "local_branch").await?,
        None => String::new(),
    };
    let mut resumed = false;
    if let (Some(l), false) = (mv.landing, branch.is_empty()) {
        let mut carried = carry_work(state, t, &ticket, mv, l, &branch).await;
        for secs in super::land::TRY_AGAIN_SECS {
            let Err(e) = &carried else { break };
            warn!(run_id, error = %e, "Local runs: the machine's work wasn't carried over; trying again");
            tokio::time::sleep(std::time::Duration::from_secs(secs)).await;
            carried = carry_work(state, t, &ticket, mv, l, &branch).await;
        }
        match carried {
            Ok(Carried::OnBranch) => {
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
            Ok(Carried::Nothing) => {}
            Ok(Carried::Aside { why, on }) => {
                if let Some(line) = super::land::left_alone(&why) {
                    super::land::say_left_alone(state, team, run_id, &line).await;
                }
                let note = format!("The machine's work is on `{on}`.");
                crate::passes::add_progress_note(state, team, run_id, &note).await;
            }
            // It would be refused every time: the cloud writes it itself.
            Ok(Carried::Never(why)) => {
                let note = format!("The machine's work isn't carried over: {why}.");
                crate::passes::add_progress_note(state, team, run_id, &note).await;
            }
            Err(e) => {
                let line = super::land::left_alone(&e).unwrap_or_else(|| "The machine's work couldn't be put on the run's branch yet. It is kept, and CoderHelm tries again.".into());
                super::land::say_left_alone(state, team, run_id, &line).await;
                return Err(e);
            }
        }
    }
    let who = if rec.person_name.is_empty() {
        "The assignee".to_string()
    } else {
        rec.person_name.clone()
    };
    // The cloud writes from here on: what the machine checked isn't what the
    // pull request will hold.
    let _ = t.set_run(team, run_id, &[("local_trust", s(""))]).await;
    let finished = mv.landing.is_some_and(|l| l.upload_key != rec.checkpoint);
    let why = match (finished, resumed) {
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
        crate::passes::Handoff::Continued => Ok(()),
        crate::passes::Handoff::Stopped(reason) => Err(reason),
    }
}

/// What became of a machine's work when its run moved.
enum Carried {
    OnBranch,
    /// There was none.
    Nothing,
    /// It clashes with what somebody put on the branch (`why`), so it is on
    /// a branch of its own.
    Aside {
        why: String,
        on: String,
    },
    /// CoderHelm doesn't write it, and why.
    Never(String),
}

/// The accepted work of `l` written on the run's branch (from the base it
/// was made on), with the person as its author. Written once: a second try
/// goes on with the same commits, and what is on the branch by then stays.
async fn carry_work(
    state: &WorkerState,
    t: &Tables,
    ticket: &TicketMessage,
    mv: &Moving<'_>,
    l: &LandMessage,
    branch: &str,
) -> Result<Carried, String> {
    use super::land;
    let Some(acc) = t.blob::<land::Accepted>(&l.upload_key).await? else {
        return Ok(Carried::Nothing);
    };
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
    let full = format!("{owner}/{name}");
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
            let (kind, base) = (RoundKind::Continue, &acc.base_sha);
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
            built.insert(
                full,
                land::Built {
                    sha: sha.clone(),
                    left,
                    ..Default::default()
                },
            );
            let text = serde_json::to_string(&built).unwrap_or_default();
            let sets = [(landing::BUILT, s(&text))];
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
    let offered = super::hand_off::OFFERED_HEAD;
    let offered = land::try_text(state, mv.team, mv.run_id, offered).await?;
    let paths = land::touched(&acc.commits);
    match land::put_on_branch(&github, on, &sha, land::Earlier::UpTo(&offered), &paths).await {
        Err(why) if land::clashed(&why) => {
            let aside = format!("{branch}-machine-{}", l.round);
            // Refused when an earlier try made it.
            github
                .new_branch_at(owner, name, &aside, &sha)
                .await
                .map_err(|e| format!("`{aside}` wasn't created ({e})"))?;
            Ok(Carried::Aside { why, on: aside })
        }
        put => put.map(|_| Carried::OnBranch),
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
