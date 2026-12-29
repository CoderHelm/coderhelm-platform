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

type Set = (&'static str, AttributeValue);

fn set(mut list: Vec<RoundView>) -> Set {
    let old = list.len().saturating_sub(MOST);
    list.drain(..old);
    let text = serde_json::to_string(&list).unwrap_or_else(|_| "[]".into());
    (FIELD, AttributeValue::S(text))
}

/// A machine takes `round` at `at`. Taken again, it keeps its first start.
pub fn began(rec: &RunRecord, round: u32, kind: RoundKind, at: i64) -> Set {
    let reason = rec.route_reason.unwrap_or(RouteReason::AssigneeRunner);
    let mut now = view(round, kind, Executor::Local, reason, at);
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

/// `round` goes on in the cloud from `at`. A round that wrote the run's first
/// code is carried on there; any other stays what it is.
pub fn moved(rec: &RunRecord, round: u32, kind: RoundKind, reason: RouteReason, at: i64) -> Set {
    let mut list = rec.rounds.clone();
    if let Some(i) = place(&list, round, kind) {
        list.remove(i);
    }
    let kind = match kind {
        RoundKind::Initial => RoundKind::Continue,
        k => k,
    };
    list.push(view(round, kind, Executor::Cloud, reason, at));
    set(list)
}

/// `round` is done. Nothing to write when the list doesn't have it (a run
/// from before the list was kept).
pub fn done(rec: &RunRecord, round: u32) -> Option<Set> {
    let mut list = rec.rounds.clone();
    let r = list.iter_mut().rev().find(|r| r.round == round)?;
    r.state = "done".into();
    Some(set(list))
}

/// The list as the run's page has it. The cloud's rounds end with a step of
/// the run, which has no write of its own for it: one is over when no step
/// works and no fix `waits` on the run. A run that is over has none at work.
pub fn shown(rec: &RunRecord, waits: bool) -> Vec<RoundView> {
    use crate::run_status::{COMPLETED, OVER, PENDING, QUEUED, RUNNING};
    let status = rec.status.as_str();
    let ended = OVER.contains(&status) || status == COMPLETED;
    let steps = waits || [PENDING, QUEUED, RUNNING].contains(&status);
    let mut list = rec.rounds.clone();
    for r in list.iter_mut().filter(|r| r.state == WORKING) {
        let over = match r.executor {
            Executor::Cloud => ended || !steps || r.round < rec.round,
            Executor::Local => ended,
        };
        if over {
            r.state = "done".into();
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
    }
}

/// Whether a round answers what somebody or something found in the pull
/// request: what Learning counts as a fix round.
pub fn fixes(kind: RoundKind) -> bool {
    use RoundKind::*;
    matches!(kind, ReviewFix | HumanReview | CiFix | Conflict)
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
        let rec = after(&rec, began(&rec, 0, RoundKind::Plan, 100));
        let rec = after(&rec, done(&rec, 0).unwrap());
        let rec = after(&rec, began(&rec, 1, RoundKind::Initial, 200));
        // Taken again after a restart: the same round, the same start.
        let rec = after(&rec, began(&rec, 1, RoundKind::Initial, 300));
        assert_eq!(rec.rounds[1].started_at, "1970-01-01T00:03:20+00:00");
        let why = RouteReason::AssigneeOfflineWaited;
        let rec = after(&rec, moved(&rec, 1, RoundKind::Initial, why, 400));
        assert_eq!(rec.rounds[1].started_at, "1970-01-01T00:06:40+00:00");
        assert_eq!(rec.rounds[1].route_reason, why);
        let rec = after(&rec, began(&rec, 2, RoundKind::CiFix, 500));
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
            let rec = after(&rec, moved(&rec, 2, RoundKind::CiFix, why, 100));
            shown(&rec, waits)[0].state.clone()
        };
        assert_eq!(at("running", false), "working");
        assert_eq!(at("awaiting_ci", true), "working");
        assert_eq!(at("awaiting_ci", false), "done");
        assert_eq!(at("completed", true), "done");
        let rec = run("awaiting_ci");
        let rec = after(&rec, began(&rec, 2, RoundKind::CiFix, 100));
        assert_eq!(shown(&rec, false)[0].state, "working", "a machine has it");
    }

    #[test]
    fn only_the_newest_rounds_are_kept() {
        let mut rec = RunRecord::default();
        for round in 1..=60 {
            rec = after(&rec, began(&rec, round, RoundKind::CiFix, 100));
        }
        assert_eq!(rec.rounds.len(), MOST);
        assert_eq!(rec.rounds[0].round, 21);
    }
}
