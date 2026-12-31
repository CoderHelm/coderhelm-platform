//! The rounds of a run (`local_rounds`), as its page lists them: who had each
//! one, since when and how it ended. One entry a round: when it moves to the
//! cloud, the entry is the cloud's from then on. Every write goes with the
//! one that claims, moves or ends the round, so the list never says more than
//! the run does.

use aws_sdk_dynamodb::types::AttributeValue;
use runner_api::machines::{Executor, RoundView, RouteReason};
use runner_api::run::RoundKind;

use super::store::RunRecord;

pub const FIELD: &str = "local_rounds";
/// The newest rounds that are kept.
const MOST: usize = 40;

const WORKING: &str = "working";
const DONE: &str = "done";

type Set = (&'static str, AttributeValue);

fn set(mut list: Vec<RoundView>) -> Set {
    let old = list.len().saturating_sub(MOST);
    list.drain(..old);
    let text = serde_json::to_string(&list).unwrap_or_else(|_| "[]".into());
    (FIELD, AttributeValue::S(text))
}

/// A machine takes `round` at `at`, which only `checks` finished work or
/// writes some. Taken again, it keeps its first start.
pub fn began(rec: &RunRecord, round: u32, kind: RoundKind, checks: bool, at: i64) -> Set {
    let reason = rec.route_reason.unwrap_or(RouteReason::AssigneeRunner);
    let mut now = view(round, kind, Executor::Local, reason, at);
    now.checks = checks;
    let mut list = rec.rounds.clone();
    if let Some(i) = place(&list, round, kind) {
        let was = list.remove(i);
        if was.executor == Executor::Local && !was.started_at.is_empty() {
            now.started_at = was.started_at;
        }
    }
    list.push(now);
    set(list)
}

/// `round` goes on in the cloud from `at`. The run's first code is carried on
/// there when a machine had it; any other round stays what it is. A plan or a
/// fix that is done stays as it is: nothing to write.
pub fn moved(
    rec: &RunRecord,
    round: u32,
    kind: RoundKind,
    reason: RouteReason,
    at: i64,
) -> Option<Set> {
    let mut list = rec.rounds.clone();
    let mut now = view(round, kind, Executor::Cloud, reason, at);
    if let Some(i) = place(&list, round, kind) {
        let first = matches!(kind, RoundKind::Initial | RoundKind::Continue);
        let was = &list[i];
        if first && (was.executor == Executor::Local || was.kind == RoundKind::Continue) {
            now.kind = RoundKind::Continue;
        }
        match was.state == DONE {
            true if !first => return None,
            true => {}
            false => {
                list.remove(i);
            }
        }
    }
    list.push(now);
    Some(set(list))
}

/// `round` is done. Nothing to write when the list doesn't have it (a run
/// from before the list was kept).
pub fn done(rec: &RunRecord, round: u32) -> Option<Set> {
    let mut list = rec.rounds.clone();
    let r = list.iter_mut().rev().find(|r| r.round == round)?;
    r.state = DONE.into();
    Some(set(list))
}

/// The cloud's rounds whose step is over, written down as done after it: the
/// run's next step may be of no round, and none of them works again then.
pub fn settled(rec: &RunRecord, waits: bool) -> Option<Set> {
    use crate::run_status::{AWAITING_CI, COMPLETED, OVER};
    let status = rec.status.as_str();
    // Any other end may be a stop in the middle, which goes on later.
    if ![AWAITING_CI, COMPLETED].contains(&status) && !OVER.contains(&status) {
        return None;
    }
    let mut list = rec.rounds.clone();
    let mut any = false;
    for (r, now) in list.iter_mut().zip(shown(rec, waits)) {
        if r.executor == Executor::Cloud && r.state != now.state {
            (r.state, any) = (now.state, true);
        }
    }
    any.then(|| set(list))
}

/// The list as the run's page has it. The cloud's rounds end with a step of
/// the run, which has no write of its own for it: one is over when no step
/// works and no fix `waits` on the run. A run that is over has none at work.
pub fn shown(rec: &RunRecord, waits: bool) -> Vec<RoundView> {
    use crate::run_status::{PENDING, QUEUED, RUNNING};
    let status = rec.status.as_str();
    let ended = super::place::over(status);
    let steps = waits || [PENDING, QUEUED, RUNNING].contains(&status);
    let mut list = rec.rounds.clone();
    for r in list.iter_mut().filter(|r| r.state == WORKING) {
        let cloud = r.executor == Executor::Cloud;
        if ended || r.round < rec.round || (cloud && !steps) {
            r.state = DONE.into();
        }
    }
    list
}

/// Where `round` is in the list. The plan has a number of its own, whatever
/// the round after it is called.
fn place(list: &[RoundView], round: u32, kind: RoundKind) -> Option<usize> {
    let plan = kind == RoundKind::Plan;
    let same = |r: &RoundView| r.round == round && (r.kind == RoundKind::Plan) == plan;
    list.iter().rposition(same)
}

fn view(
    round: u32,
    kind: RoundKind,
    executor: Executor,
    route_reason: RouteReason,
    at: i64,
) -> RoundView {
    let at = chrono::DateTime::from_timestamp(at, 0);
    RoundView {
        round,
        kind,
        executor,
        route_reason,
        state: WORKING.into(),
        started_at: at.map(|t| t.to_rfc3339()).unwrap_or_default(),
        checks: false,
    }
}

/// Whether a round answers what somebody or something found in the pull
/// request: what Learning counts as a fix round. One that only checks what
/// the round before it wrote is part of that one.
pub fn fixes(r: &RoundView) -> bool {
    use RoundKind::*;
    !r.checks && matches!(r.kind, ReviewFix | HumanReview | CiFix | Conflict)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn after(rec: &RunRecord, (field, v): Set) -> RunRecord {
        assert_eq!(field, FIELD);
        let list = serde_json::from_str(v.as_s().unwrap()).unwrap();
        RunRecord {
            rounds: list,
            ..rec.clone()
        }
    }

    fn told(rec: &RunRecord) -> Vec<(u32, RoundKind, Executor, String)> {
        let of = |r: &RoundView| (r.round, r.kind, r.executor, r.state.clone());
        rec.rounds.iter().map(of).collect()
    }

    #[test]
    fn a_run_lists_each_round_once_with_who_has_it() {
        use Executor::{Cloud, Local};
        let rec = RunRecord::default();
        assert!(done(&rec, 1).is_none(), "nothing is made up");
        let rec = after(&rec, began(&rec, 0, RoundKind::Plan, false, 100));
        let rec = after(&rec, done(&rec, 0).unwrap());
        let rec = after(&rec, began(&rec, 1, RoundKind::Initial, false, 200));
        // Taken again after a restart: the same round, the same start.
        let rec = after(&rec, began(&rec, 1, RoundKind::Initial, false, 300));
        assert_eq!(rec.rounds[1].started_at, "1970-01-01T00:03:20+00:00");
        let why = RouteReason::AssigneeOfflineWaited;
        let rec = after(&rec, moved(&rec, 1, RoundKind::Initial, why, 400).unwrap());
        assert_eq!(rec.rounds[1].started_at, "1970-01-01T00:06:40+00:00");
        assert_eq!(rec.rounds[1].route_reason, why);
        let rec = after(&rec, began(&rec, 2, RoundKind::CiFix, false, 500));
        let rec = after(&rec, done(&rec, 2).unwrap());
        let s = |v: &str| v.to_string();
        let want = [
            (0, RoundKind::Plan, Local, s("done")),
            (1, RoundKind::Continue, Cloud, s("working")),
            (2, RoundKind::CiFix, Local, s("done")),
        ];
        assert_eq!(told(&rec), want);
    }

    #[test]
    fn a_round_in_the_cloud_is_over_with_its_step() {
        let run = |status: &str| RunRecord {
            status: status.into(),
            round: 2,
            ..Default::default()
        };
        let why = RouteReason::HandedBack;
        let at = |status: &str, waits: bool| {
            let rec = run(status);
            let rec = after(&rec, moved(&rec, 2, RoundKind::CiFix, why, 100).unwrap());
            shown(&rec, waits)[0].state.clone()
        };
        assert_eq!(at("running", false), "working");
        assert_eq!(at("awaiting_ci", true), "working");
        assert_eq!(at("awaiting_ci", false), "done");
        assert_eq!(at("completed", true), "done");
        let rec = run("awaiting_ci");
        let rec = after(&rec, began(&rec, 2, RoundKind::CiFix, false, 100));
        assert_eq!(shown(&rec, false)[0].state, "working", "a machine has it");
        for over in ["closed", "failed", "cancelled", "completed", "no_change"] {
            let rec = RunRecord {
                status: over.into(),
                ..rec.clone()
            };
            assert_eq!(shown(&rec, false)[0].state, "done", "{over}");
        }
    }

    #[test]
    fn a_plan_that_is_done_stays_done_when_the_run_goes_on() {
        let why = RouteReason::HandedBack;
        let plan = RoundKind::Plan;
        let rec = RunRecord::default();
        let rec = after(&rec, began(&rec, 0, plan, false, 100));
        let cloud = after(&rec, moved(&rec, 0, plan, why, 200).unwrap());
        assert_eq!(cloud.rounds[0].executor, Executor::Cloud, "not done yet");
        let rec = after(&rec, done(&rec, 0).unwrap());
        assert!(moved(&rec, 0, plan, why, 200).is_none());
    }

    #[test]
    fn code_no_machine_had_is_the_first_in_the_cloud() {
        let why = RouteReason::NoRunner;
        let rec = RunRecord::default();
        let rec = after(&rec, moved(&rec, 1, RoundKind::Initial, why, 100).unwrap());
        assert_eq!(rec.rounds[0].kind, RoundKind::Initial);
        let rec = after(&rec, moved(&rec, 1, RoundKind::Initial, why, 200).unwrap());
        assert_eq!(told(&rec).len(), 1);
        assert_eq!(rec.rounds[0].kind, RoundKind::Initial, "asked for twice");
    }

    #[test]
    fn a_round_in_the_cloud_doesnt_work_again_with_a_later_step() {
        let why = RouteReason::HandedBack;
        let mut rec = RunRecord {
            status: "running".into(),
            round: 2,
            ..Default::default()
        };
        rec = after(&rec, moved(&rec, 2, RoundKind::CiFix, why, 100).unwrap());
        assert!(settled(&rec, false).is_none(), "its step works");
        for stopped in ["needs_input", "failed"] {
            rec.status = stopped.into();
            assert!(settled(&rec, false).is_none(), "{stopped}: it may go on");
        }
        rec.status = "awaiting_ci".into();
        assert!(settled(&rec, true).is_none(), "a fix waits");
        let over = settled(&rec, false);
        assert!(over.is_some(), "its round is over");
        rec = after(&rec, over.unwrap());
        assert!(settled(&rec, false).is_none(), "once");
        rec.status = "running".into();
        assert_eq!(shown(&rec, true)[0].state, "done");
    }

    #[test]
    fn a_machines_round_is_over_with_the_next() {
        let rec = RunRecord {
            status: "awaiting_ci".into(),
            round: 2,
            ..Default::default()
        };
        let rec = after(&rec, began(&rec, 1, RoundKind::CiFix, false, 100));
        let rec = after(&rec, began(&rec, 2, RoundKind::CiFix, true, 200));
        let states: Vec<_> = shown(&rec, false).into_iter().map(|r| r.state).collect();
        assert_eq!(states, ["done", "working"]);
        let counted = rec.rounds.iter().filter(|r| fixes(r)).count();
        assert_eq!(counted, 1, "the second only checks the first");
    }

    #[test]
    fn only_the_newest_rounds_are_kept() {
        let mut rec = RunRecord::default();
        for round in 1..=60 {
            rec = after(&rec, began(&rec, round, RoundKind::CiFix, false, 100));
        }
        assert_eq!(rec.rounds.len(), MOST);
        assert_eq!(rec.rounds[0].round, 21);
    }
}
