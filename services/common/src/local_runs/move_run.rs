//! A run the hand-off sent to CoderHelm's cloud, moved to a machine before
//! its coding starts.
//!
//! The hand-off after the plan decides once where the coding step goes. A
//! person may still say "run it on my machine instead" (the assignee), or
//! pick one machine of the team (an admin, or the machine's owner where it
//! allows that kind of work), until the cloud's coder first writes to the
//! run's branch. Three fields on the run record keep the two sides apart:
//!
//! - `move_ask` ([`MoveAsk`]): who asked for which place. Written by the
//!   gateway only while the cloud hasn't started coding ([`Tables::ask_move`]).
//! - `cloud_code_started_at`: the cloud coder's first write. Taken only
//!   while no move is asked ([`Tables::coding_starts`]): one conditional
//!   write each side, so a move and the cloud's first commit never both win.
//! - `move_stopped_at`: the cloud step stopped for the move. With
//!   [`Tables::settle_move`] it tells whoever comes second to send the
//!   cloud on when the move didn't happen.
//!
//! The worker routes the run again with the person's choice (`Tick::Move`)
//! and offers the round as the hand-off does, or says why it stays in the
//! cloud and the cloud goes on.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::{AttributeValue, ReturnValue};
use serde::{Deserialize, Serialize};

use super::store::{RunRecord, Tables, Write};
use runner_api::machines::{Executor, RouteReason, WhereWhy};

/// The error a cloud step stops with when its run moved to a machine: read
/// like a person's cancel (tokens kept, never a failure).
pub const MOVED: &str = "Run moved to a machine before coding started";

/// Whether an error is the stop for a move ([`MOVED`]).
pub fn is_moved(err: &str) -> bool {
    err.contains(MOVED)
}

/// Run statuses a move may happen in: the run is going on.
pub const MOVABLE_STATUSES: &[&str] = &["running", "queued", "pending"];

/// `can_move` for a run any place may take before coding.
pub const CAN_ANY: &str = "any";
/// `can_move` for team work: only a chosen machine (never the assignee's).
pub const CAN_MACHINE: &str = "machine";

/// A move a person asked for, kept on the run as `move_ask` (JSON).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct MoveAsk {
    /// `local` (the assignee's own machines, as the router picks), or
    /// `machine:<device id>`.
    pub to: String,
    /// The place in words: "your machine", "Priya's Mac Studio".
    pub label: String,
    /// Who asked (`USER#...`) and their name.
    pub by: String,
    pub by_name: String,
    /// The one-off route the run takes to a chosen machine
    /// (`team_route::machine_route`); empty for `local`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub route: String,
    /// Unix seconds.
    pub at: i64,
}

impl MoveAsk {
    /// The device of a move to one machine.
    pub fn device(&self) -> Option<&str> {
        self.to.strip_prefix("machine:").filter(|d| !d.is_empty())
    }
}

/// Where a move goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MoveTo<'a> {
    /// The assignee's own machines ("Run it on my machine instead").
    Assignee,
    /// One machine of the team.
    Machine(&'a str),
}

/// Why a move can't be made now, in the words the person reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refused(pub &'static str);

/// Whether the run may move to `to` now, from its record and status alone
/// (who may ask is checked by the caller).
pub fn may_move(rec: &RunRecord, status: &str, to: MoveTo<'_>) -> Result<(), Refused> {
    if !MOVABLE_STATUSES.contains(&status) {
        return Err(Refused("This run has ended; there is nothing to move."));
    }
    if rec.executor == Executor::Local || rec.state.is_some() || rec.round > 0 {
        return Err(Refused("It already went to a machine."));
    }
    if rec.cloud_code_started_at > 0 {
        return Err(Refused(
            "Coding already started in CoderHelm's cloud, so it stays there.",
        ));
    }
    if rec.route_reason.is_none() || rec.can_move.is_empty() {
        return Err(Refused(
            "This run can't move to a machine: it isn't past its plan, or its work always runs in the cloud.",
        ));
    }
    if rec.route_reason == Some(RouteReason::RoundCloudOnly)
        || rec.route_why == Some(WhereWhy::CloudOnlyWork)
    {
        return Err(Refused("This work always runs in CoderHelm's cloud."));
    }
    if rec.move_ask.is_some() {
        return Err(Refused("A move is already on its way."));
    }
    if to == MoveTo::Assignee && rec.can_move != CAN_ANY {
        return Err(Refused(
            "This is team work: pick one machine for it instead.",
        ));
    }
    Ok(())
}

/// The run page's line when the move is asked.
pub fn asked_note(label: &str, by_name: &str) -> String {
    let by = if by_name.trim().is_empty() {
        "a teammate"
    } else {
        by_name.trim()
    };
    format!("Moving to {label} before coding starts, asked by {by}.")
}

/// The line when the machine has the round.
pub fn moved_note(label: &str, by_name: &str) -> String {
    let by = if by_name.trim().is_empty() {
        "a teammate"
    } else {
        by_name.trim()
    };
    format!("Moved to {label} before coding started, as {by} asked. The cloud's coder stopped before writing anything.")
}

/// The line when coding had already started.
pub fn started_note(label: &str) -> String {
    format!("Not moved to {label}: coding had already started in CoderHelm's cloud, so it goes on there.")
}

/// The line when the machine can't take it now (`why`: the router's words).
pub fn kept_note(label: &str, why: &str) -> String {
    format!("Not moved to {label}: {why}. It goes on in CoderHelm's cloud.")
}

/// The router's reason a machine can't take a run, in words.
pub fn why_words(why: Option<WhereWhy>) -> &'static str {
    use WhereWhy as W;
    match why {
        Some(W::MachineOffline) => "the machine is offline",
        Some(W::MachineBusy) => "the machine is busy with another ticket",
        Some(W::MachinePaused) => "the machine is paused",
        Some(W::MachineNotReady) => "the machine reported a problem",
        Some(W::NotSetUp) => "no machine is set up",
        Some(W::SwitchedOff) => "runs on that machine are switched off",
        Some(W::RepoNotPicked) => "the repo isn't picked on that machine",
        Some(W::GithubNotLinked) => "the GitHub account isn't linked",
        Some(W::NoRepoAccess) => "the GitHub account can't read this repo",
        Some(W::TeamCloudRepo) | Some(W::TeamCloudPerson) => "the team keeps it in the cloud",
        Some(W::LocalRunsOff) => "runs on machines are off for the team",
        Some(W::LocalRunsPaused) => "an admin paused runs on people's machines",
        Some(W::TooManyWaiting) => "too many tickets wait for that machine",
        _ => "the machine can't take it now",
    }
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn failed<E: std::fmt::Debug>(e: &aws_sdk_dynamodb::error::SdkError<E>) -> bool {
    format!("{e:?}").contains("ConditionalCheckFailed")
}

fn err<E: std::error::Error + 'static>(
    e: aws_sdk_dynamodb::error::SdkError<E, aws_sdk_dynamodb::config::http::HttpResponse>,
) -> String {
    aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string()
}

impl Tables {
    /// Keeps the move on the run, only while the run is in the cloud, its
    /// coding hasn't started and no other move is on its way.
    pub async fn ask_move(&self, team: &str, run: &str, ask: &MoveAsk) -> Result<Write, String> {
        let v = serde_json::to_string(ask).map_err(|e| e.to_string())?;
        let r = self
            .dynamo
            .update_item()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .update_expression("SET move_ask = :a REMOVE move_stopped_at")
            .condition_expression(
                "attribute_exists(run_id) AND attribute_not_exists(move_ask) \
                 AND attribute_not_exists(cloud_code_started_at) \
                 AND (attribute_not_exists(executor) OR executor = :cloud)",
            )
            .expression_attribute_values(":a", s(&v))
            .expression_attribute_values(":cloud", s("cloud"))
            .send()
            .await;
        match r {
            Ok(_) => Ok(Write::Done),
            Err(e) if failed(&e) => Ok(Write::Refused),
            Err(e) => Err(err(e)),
        }
    }

    /// The cloud's coder is about to write to the branch: the run's coding
    /// starts in the cloud. `Refused` when a move to a machine came first
    /// (the coder stops, writing nothing).
    pub async fn coding_starts(&self, team: &str, run: &str, at: i64) -> Result<Write, String> {
        let r = self
            .dynamo
            .update_item()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .update_expression(
                "SET cloud_code_started_at = if_not_exists(cloud_code_started_at, :t)",
            )
            .condition_expression(
                "attribute_exists(run_id) AND (attribute_exists(cloud_code_started_at) \
                 OR attribute_not_exists(move_ask))",
            )
            .expression_attribute_values(":t", AttributeValue::N(at.to_string()))
            .send()
            .await;
        match r {
            Ok(_) => Ok(Write::Done),
            Err(e) if failed(&e) => {
                // No such run (a pass under another table's id) is no move.
                match self.run_local(team, run).await? {
                    Some(rec) if rec.move_ask.is_some() => Ok(Write::Refused),
                    _ => Ok(Write::Done),
                }
            }
            Err(e) => Err(err(e)),
        }
    }

    /// The cloud step stopped for the move. `Done` while the move still
    /// holds (the machine has it, or will); `Refused` when the move was
    /// settled first without happening: the caller sends the cloud on.
    pub async fn move_stopped(&self, team: &str, run: &str, at: i64) -> Result<Write, String> {
        let r = self
            .dynamo
            .update_item()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .update_expression("SET move_stopped_at = :t")
            .condition_expression("attribute_exists(run_id) AND attribute_exists(move_ask)")
            .expression_attribute_values(":t", AttributeValue::N(at.to_string()))
            .send()
            .await;
        match r {
            Ok(_) => Ok(Write::Done),
            Err(e) if failed(&e) => Ok(Write::Refused),
            Err(e) => Err(err(e)),
        }
    }

    /// The move is over without the machine taking the run (refused, or the
    /// cloud took the run back): the ask goes. `true` when the cloud step
    /// had already stopped for it, so the caller sends the cloud on.
    pub async fn settle_move(&self, team: &str, run: &str) -> Result<bool, String> {
        let r = self
            .dynamo
            .update_item()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .update_expression("REMOVE move_ask, move_stopped_at")
            .condition_expression("attribute_exists(run_id)")
            .return_values(ReturnValue::AllOld)
            .send()
            .await;
        match r {
            Ok(o) => {
                let old: HashMap<String, AttributeValue> = o.attributes.unwrap_or_default();
                Ok(old.contains_key("move_ask") && old.contains_key("move_stopped_at"))
            }
            Err(e) if failed(&e) => Ok(false),
            Err(e) => Err(err(e)),
        }
    }

    /// Where the run started is said again by the machine's first claim
    /// (the hand-off had kept the cloud).
    pub async fn forget_origin(&self, team: &str, run: &str) -> Result<(), String> {
        self.dynamo
            .update_item()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .update_expression("REMOVE origin_executor, origin_device")
            .condition_expression("attribute_exists(run_id)")
            .send()
            .await
            .map(|_| ())
            .map_err(err)
    }

    /// One line in the run's Activity.
    pub async fn note(&self, team: &str, run: &str, message: &str) -> Result<(), String> {
        let entry = AttributeValue::M(HashMap::from([
            ("message".to_string(), s(crate::truncate_str(message, 1000))),
            ("timestamp".to_string(), s(&chrono::Utc::now().to_rfc3339())),
        ]));
        self.dynamo
            .update_item()
            .table_name(&self.runs)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .update_expression(
                "SET progress_notes = list_append(if_not_exists(progress_notes, :empty), :n)",
            )
            .condition_expression(
                "attribute_exists(run_id) AND (attribute_not_exists(progress_notes) OR size(progress_notes) < :max)",
            )
            .expression_attribute_values(":empty", AttributeValue::L(vec![]))
            .expression_attribute_values(":n", AttributeValue::L(vec![entry]))
            .expression_attribute_values(":max", AttributeValue::N("250".into()))
            .send()
            .await
            .map(|_| ())
            .map_err(err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use runner_api::machines::LocalState;

    fn routed_cloud() -> RunRecord {
        RunRecord {
            run_id: "run_412".into(),
            status: "running".into(),
            executor: Executor::Cloud,
            route_reason: Some(RouteReason::NoRunner),
            route_why: Some(WhereWhy::MachineOffline),
            can_move: CAN_ANY.into(),
            ..Default::default()
        }
    }

    #[test]
    fn a_routed_cloud_run_moves_until_its_coding_starts() {
        let r = routed_cloud();
        assert_eq!(may_move(&r, "running", MoveTo::Assignee), Ok(()));
        assert_eq!(may_move(&r, "running", MoveTo::Machine("dev-1")), Ok(()));
        let started = RunRecord {
            cloud_code_started_at: 1_800_000_000,
            ..r.clone()
        };
        assert_eq!(
            may_move(&started, "running", MoveTo::Assignee),
            Err(Refused(
                "Coding already started in CoderHelm's cloud, so it stays there."
            ))
        );
    }

    #[test]
    fn a_run_not_routed_yet_ended_or_already_local_never_moves() {
        let r = routed_cloud();
        assert!(may_move(&r, "completed", MoveTo::Assignee).is_err());
        assert!(may_move(&r, "cancelled", MoveTo::Assignee).is_err());
        let planning = RunRecord {
            route_reason: None,
            ..r.clone()
        };
        assert!(may_move(&planning, "running", MoveTo::Assignee).is_err());
        let local = RunRecord {
            executor: Executor::Local,
            state: Some(LocalState::Queued),
            ..r.clone()
        };
        assert_eq!(
            may_move(&local, "running", MoveTo::Assignee),
            Err(Refused("It already went to a machine."))
        );
        // Back in the cloud after a machine: its work may be on the branch.
        let fell_back = RunRecord {
            state: Some(LocalState::MovedToCloud),
            round: 1,
            ..r.clone()
        };
        assert!(may_move(&fell_back, "running", MoveTo::Machine("dev-1")).is_err());
        // Never kept as movable at the hand-off (a dependency bump, more
        // than one repository).
        let fixed = RunRecord {
            can_move: String::new(),
            ..r.clone()
        };
        assert!(may_move(&fixed, "running", MoveTo::Assignee).is_err());
        let cloud_only = RunRecord {
            route_reason: Some(RouteReason::RoundCloudOnly),
            ..r
        };
        assert!(may_move(&cloud_only, "running", MoveTo::Machine("dev-1")).is_err());
    }

    #[test]
    fn one_move_at_a_time_and_team_work_only_to_a_chosen_machine() {
        let asked = RunRecord {
            move_ask: Some(MoveAsk {
                to: "local".into(),
                ..Default::default()
            }),
            ..routed_cloud()
        };
        assert_eq!(
            may_move(&asked, "running", MoveTo::Machine("dev-1")),
            Err(Refused("A move is already on its way."))
        );
        let team = RunRecord {
            can_move: CAN_MACHINE.into(),
            ..routed_cloud()
        };
        assert!(may_move(&team, "running", MoveTo::Assignee).is_err());
        assert_eq!(may_move(&team, "running", MoveTo::Machine("dev-1")), Ok(()));
    }

    #[test]
    fn the_stop_reads_as_a_move_and_the_ask_names_its_machine() {
        assert!(is_moved(&format!("x: {MOVED}")));
        assert!(!is_moved("Run cancelled by user"));
        let a = MoveAsk {
            to: "machine:dev-9".into(),
            ..Default::default()
        };
        assert_eq!(a.device(), Some("dev-9"));
        assert_eq!(MoveAsk::default().device(), None);
        let back: MoveAsk = serde_json::from_str(&serde_json::to_string(&a).unwrap()).unwrap();
        assert_eq!(back, a);
    }

    #[test]
    fn the_notes_say_where_who_and_why() {
        assert_eq!(
            asked_note("Priya's Mac Studio", "Priya Raman"),
            "Moving to Priya's Mac Studio before coding starts, asked by Priya Raman."
        );
        assert!(asked_note("your machine", "").ends_with("asked by a teammate."));
        assert!(kept_note(
            "Priya's Mac Studio",
            why_words(Some(WhereWhy::MachineOffline))
        )
        .contains("the machine is offline"));
        assert!(started_note("Priya's Mac Studio").contains("already started"));
    }
}
