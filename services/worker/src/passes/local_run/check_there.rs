//! Checking landed work again on the machine that wrote it.
//!
//! A landing can leave some of a machine's changes out
//! (`super::land::rebuild_kept`). What the machine found is then about other
//! code, so it is never used. The same machine checks the code that lands
//! first, when it is still connected and free: one more round of the same
//! kind that starts from that code and writes only what the checks show is
//! wrong (`Brief::check_only`). The cloud's sandbox runs the checks when
//! the machine can't, at once or after [`WAIT_MINUTES`].

use common::local_runs::api::machines::{Executor, LocalState, RouteReason, WhereWhy};
use common::local_runs::api::run::{Brief, CheckOnly, CHECK_ONLY_RUNNER};
use common::local_runs::route::{ready_for, Decision, Machine, ONLINE_SECS};
use common::local_runs::sent;
use common::local_runs::store::{state_str, RunRecord, Tables, Write};
use common::local_runs::LandMessage;
use tracing::warn;

use super::{n, now, s};
use crate::models::TicketMessage;
use crate::WorkerState;

/// How long the machine has to take the round, and to come back when it
/// went away in the middle of it, whatever the team waits for its work.
const WAIT_MINUTES: u32 = 5;
pub(crate) const WAIT_SECS: i64 = WAIT_MINUTES as i64 * 60;
/// The landing a round that only checks came from, kept beside its brief.
const FIRST: &str = common::local_runs::check_again::FIRST_LANDING;

/// The code that lands and that nobody has checked yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Ask {
    pub commit: String,
    pub description: String,
    /// Every file the accepted work touches.
    pub files: Vec<String>,
    /// The machine that takes it.
    pub device: String,
}

/// What a ticket across several repositories lands without the machine.
pub(crate) const SEVERAL: &str =
    "a ticket across several repositories isn't checked again on the machine";

/// Why the machine can't take a round that only checks now, as the run's log
/// says it. Its last beat still counted the round that just ended, so that
/// slot is free too.
fn cant(
    m: &Machine,
    repo: &str,
    policy: &common::local_runs::api::policy::LocalRunsPolicy,
    now: i64,
) -> Option<&'static str> {
    let mut m = m.clone();
    m.free_slots += 1;
    if m.removed {
        Some("it was removed")
    } else if now - m.last_seen > ONLINE_SECS {
        Some("it was asleep or off")
    } else if m.paused {
        Some("it was paused")
    } else if !common::local_runs::api::at_least(&m.runner_version, CHECK_ONLY_RUNNER) {
        Some("its runner is too old to check again, which an update changes")
    } else if m.free_slots <= m.busy {
        Some("it was busy with another run")
    } else if !ready_for(&m, repo, policy, now) {
        Some("it wasn't ready for this repository any more")
    } else {
        None
    }
}

/// The machine the round came from, when it can check the code now, or why
/// it can't.
pub(crate) async fn machine(
    state: &WorkerState,
    t: &Tables,
    team: &str,
    rec: &RunRecord,
    brief: &Brief,
) -> Result<String, &'static str> {
    const UNREAD: &str = "whether it was free couldn't be read";
    if brief.check_only.is_some() {
        return Err("it had checked again once already");
    }
    if !brief.parts.is_empty() {
        return Err(SEVERAL);
    }
    let id = match rec.device.is_empty() {
        true => &rec.origin_device,
        false => &rec.device,
    };
    let policy = super::team_policy(state, team).await.ok_or(UNREAD)?;
    let devices = t.devices(team).await.map_err(|_| UNREAD)?;
    let mut works = t.team_works(team).await.map_err(|_| UNREAD)?;
    works.retain(|w| w.run_id != rec.run_id);
    let device = devices.into_iter().find(|d| d.device_id == *id);
    let device = device.ok_or("it was removed")?;
    let person = device.person_id.clone();
    let found = super::machines_of(&[device], &works, &person);
    let m = found.first().ok_or(UNREAD)?;
    match cant(m, &brief.repo, &policy.local_runs, now()) {
        Some(why) => Err(why),
        None => Ok(id.clone()),
    }
}

/// Offers the round, for the landing that holds the run's lease at `epoch`.
/// An error leaves the checks to the cloud.
pub(crate) async fn offer(
    state: &WorkerState,
    t: &Tables,
    m: &LandMessage,
    rec: &RunRecord,
    ask: &Ask,
    epoch: u64,
) -> Result<(), String> {
    let (team, run_id) = (m.team_id.as_str(), m.run_id.as_str());
    let key = |round, name| Tables::blob_key(team, run_id, round, name);
    let ticket: TicketMessage = t
        .blob(&key(0, "ticket"))
        .await?
        .ok_or("the run's ticket is gone")?;
    let mut brief: Brief = t
        .blob(&key(m.round, "brief"))
        .await?
        .ok_or("the round's brief is gone")?;
    let policy = super::team_policy(state, team)
        .await
        .ok_or("the team's settings couldn't be read")?;
    let person = super::member(state, team, &rec.person)
        .await
        .ok_or("the person is no longer a member")?;
    let round = m.round + 1;
    // What the gate took once is in scope: nobody is asked about it again.
    let planned = brief.plan.iter().any(|p| !p.files.is_empty());
    if planned || !brief.scope.is_empty() {
        for f in &ask.files {
            if !brief.scope.contains(f) {
                brief.scope.push(f.clone());
            }
        }
    }
    brief.round = round;
    brief.check_only = Some(CheckOnly {
        commit: ask.commit.clone(),
        description: ask.description.clone(),
    });
    t.put_blob(&key(round, FIRST), m).await?;
    // Before anyone can take the round: what it has, nobody says later.
    let has = sent::checks(rec, round, &m.upload_key);
    let holder = common::local_runs::landing::HOLDER;
    match t.fenced(team, run_id, holder, epoch, &has, None).await? {
        Write::Done => {}
        Write::Refused => return Err("the landing is somebody else's now".into()),
    }
    // What a fix round goes on from in the cloud.
    for name in ["message", "parts"] {
        if let Some(v) = t.blob::<serde_json::Value>(&key(m.round, name)).await? {
            t.put_blob(&key(round, name), &v).await?;
        }
    }
    let d = Decision {
        executor: Executor::Local,
        reason: rec.route_reason.unwrap_or(RouteReason::AssigneeRunner),
        device: Some(ask.device.clone()),
        wait_minutes: Some(Some(WAIT_MINUTES)),
        why: WhereWhy::MachineReady,
    };
    let follow = super::hand_off::FollowWork {
        target_device: ask.device.clone(),
        late_reason: RouteReason::AssigneeOfflineWaited,
        triggers: Vec::new(),
        what: vec!["checking the code that lands".into()],
        approved: true,
        there: None,
    };
    let tag = rec.team_kind.map(|kind| super::team::TeamTag {
        kind,
        what: rec.team_what.clone(),
        by: rec.team_by.clone(),
        by_id: rec.team_by_id.clone(),
        device: ask.device.clone(),
    });
    super::hand_off::write_round(
        state,
        t,
        &ticket,
        run_id,
        &brief,
        &d,
        &policy,
        &person,
        brief.kind,
        Some(&follow),
        tag.as_ref(),
    )
    .await?;
    let line = format!(
        "Some of the machine's changes were left out, so {}'s machine checks the code that lands.",
        super::person_label(&person)
    );
    crate::passes::add_progress_note(state, team, run_id, &line).await;
    Ok(())
}

/// The landing `round` checks again, when it is a round that only checks.
pub(crate) async fn first_landing(
    t: &Tables,
    team: &str,
    run_id: &str,
    round: u32,
) -> Option<LandMessage> {
    let read = read_first(t, team, run_id, round).await;
    read.ok().flatten()
}

/// The same, or that it couldn't be read.
pub(crate) async fn read_first(
    t: &Tables,
    team: &str,
    run_id: &str,
    round: u32,
) -> Result<Option<LandMessage>, String> {
    t.blob(&Tables::blob_key(team, run_id, round, FIRST)).await
}

/// The landing is settled: nothing waits for the machine any more.
pub(crate) async fn settled(t: &Tables, team: &str, run_id: &str, round: u32) {
    t.delete_blob(&Tables::blob_key(team, run_id, round, FIRST))
        .await;
}

/// Why the machine, asked to check again, didn't: `work` is the waiting
/// round's state, gone once the machine ended it.
fn ended(work: Option<&str>, reason: RouteReason) -> &'static str {
    let waited = reason == RouteReason::AssigneeOfflineWaited;
    match (work, waited) {
        (Some("claimed"), true) => {
            "it took the new checks but went to sleep or offline before they ended"
        }
        (Some("claimed") | None, _) => "it took the new checks but didn't finish them",
        (Some(_), true) => "it didn't take the new checks within five minutes",
        (Some(_), false) => "the run moved to the cloud before it took the new checks",
    }
}

/// Who holds a run while its first landing is taken back; each try adds a
/// name of its own.
const HOLDER: &str = "cloud:check-there:";

/// The landing of a try that didn't get it queued, and the try's holder.
pub(crate) struct Back {
    pub landing: LandMessage,
    holder: String,
}

/// Whether `rec`, read after the try `back` gave up, is the run as `before`
/// had it, or as that very try left it: nobody else moved it meanwhile.
pub(crate) fn still_ours(rec: &RunRecord, before: &RunRecord, back: &Back) -> bool {
    rec.lease.epoch == before.lease.epoch
        || (begun(rec, before.lease.epoch) && rec.lease.holder == back.holder)
}

/// Whether a try took the first landing back from the machine's `epoch`, or
/// from an earlier try's, and got no further.
pub(crate) fn begun(rec: &RunRecord, epoch: u64) -> bool {
    rec.executor == Executor::Local
        && rec.lease.epoch > epoch
        && rec.state == Some(LocalState::Checking)
        && rec.lease.holder.starts_with(HOLDER)
}

/// The run moves to the cloud while its machine was to check finished
/// work: `first` lands with the cloud's checks, and nothing is written
/// again. `Ok` when that is on its way, `Err` when the run moves as any
/// other does, from the landing given back. Then the run may have changed:
/// it is read again ([`still_ours`]).
pub(crate) async fn to_cloud(
    state: &WorkerState,
    t: &Tables,
    team: &str,
    rec: &RunRecord,
    work: Option<&common::local_runs::store::Work>,
    first: LandMessage,
    reason: RouteReason,
) -> Result<(), Back> {
    let run_id = rec.run_id.as_str();
    let holder = format!("{HOLDER}{}", ulid::Ulid::new());
    let round = work.map_or(rec.round, |w| w.round);
    let epoch = rec.lease.epoch + 1;
    let landing = LandMessage {
        epoch,
        cloud: ended(work.map(|w| w.state.as_str()), reason).into(),
        ..first.clone()
    };
    let mut sets = vec![
        ("local_state", s(state_str(LocalState::Checking))),
        // Its work stays the run's, whatever fails.
        sent::sent_now(now()),
        // The round goes from the queue below: only the run names it then.
        ("local_round", n(round)),
    ];
    sets.extend(sent::goes_on_from(rec, &first.upload_key));
    sets.extend(common::local_runs::landing::keep(&landing, now()));
    match t
        .take_over(team, run_id, rec.lease.epoch, &holder, now(), &sets)
        .await
    {
        Ok(Write::Done) => {}
        // Someone else moved the run, or this very write was sent twice.
        Ok(Write::Refused) => {
            return Err(Back {
                landing: first,
                holder,
            })
        }
        Err(e) => {
            warn!(run_id, error = %e, "Local runs: the landing couldn't be taken back");
            return Err(Back {
                landing: first,
                holder,
            });
        }
    }
    let _ = t.delete_work(team, &rec.person, run_id).await;
    // Not queued: the work is kept on the run, and the sweep sends it.
    let msg = crate::models::WorkerMessage::LocalLand(landing);
    super::send_later(state, run_id, &msg, 0).await;
    settled(t, team, run_id, round).await;
    let _ = t.release(team, run_id, &holder, epoch, &[]).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_800_000_000;

    fn laptop(runner: &str) -> Machine {
        Machine {
            device_id: "mbp".into(),
            last_seen: NOW - 5,
            ready_repos: vec!["fernway/shop".into()],
            claude_version: "2.1.345".into(),
            runner_version: runner.into(),
            auth: common::local_runs::api::AuthKind::OrgPlan,
            ..Default::default()
        }
    }

    #[test]
    fn only_a_connected_free_and_new_enough_machine_checks_again() {
        let p = common::local_runs::api::policy::LocalRunsPolicy::default();
        let says = |m: &Machine| cant(m, "fernway/shop", &p, NOW).unwrap_or("");
        // Its last beat still counts the round that ended.
        assert_eq!(says(&laptop(CHECK_ONLY_RUNNER)), "");
        assert!(says(&laptop("0.1.22")).contains("too old"));
        let mut busy = laptop(CHECK_ONLY_RUNNER);
        busy.busy = 1;
        assert!(says(&busy).contains("busy"));
        let mut asleep = laptop(CHECK_ONLY_RUNNER);
        asleep.last_seen = NOW - 600;
        assert!(says(&asleep).contains("asleep"));
        let mut paused = laptop(CHECK_ONLY_RUNNER);
        paused.paused = true;
        assert!(says(&paused).contains("paused"));
    }

    #[test]
    fn the_log_says_how_the_machine_missed_the_checks() {
        let waited = RouteReason::AssigneeOfflineWaited;
        let other = RouteReason::RunnerNotReady;
        assert!(ended(Some("queued"), waited).contains("didn't take"));
        assert!(ended(Some("offered"), waited).contains("didn't take"));
        assert!(ended(Some("claimed"), waited).contains("sleep"));
        assert!(ended(None, other).contains("didn't finish"));
        assert!(ended(Some("queued"), other).contains("moved to the cloud"));
    }
}
