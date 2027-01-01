//! Where a run runs, for its row in a list: a person's machine or
//! CoderHelm's cloud, read from the run record alone (the machines are read
//! once for the whole list, only for their kind).
//!
//! A run that works says where the step it is on runs; a run that is over
//! says where its code was written. Nothing is said while nothing is
//! decided: "the cloud" is never a guess. A run from before places were
//! kept is in the cloud only when it wrote code, because every round on a
//! machine leaves its own mark on the record.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use runner_api::machines::{Executor, LocalState, PlaceStep, RunPlace, WhereWhy};
use runner_api::run::RoundKind;
use serde::{Deserialize, Serialize};

use super::store::{Device, RunRecord};
use crate::run_status as st;

type Item = HashMap<String, AttributeValue>;

/// The run record's fields [`facts`] and [`Placed`] read, for a list's
/// projection.
pub const ATTRS: &[&str] = &[
    "status",
    "current_pass",
    "ticket_source",
    "pr_number",
    "pr_url",
    "plan_on",
    "executor",
    "route_reason",
    "route_why",
    "local_state",
    "local_round_kind",
    "origin_executor",
    "cloud_code_started_at",
    "move_ask",
    "assignee_id",
    "runner_device",
    "runner_person",
    "runner_person_name",
    "runner_machine",
];

/// What the record alone says.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Facts {
    pub place: Executor,
    pub step: PlaceStep,
    pub waits: bool,
    pub moved_from: Option<Executor>,
}

fn gs<'a>(i: &'a Item, k: &str) -> &'a str {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .map(String::as_str)
        .unwrap_or("")
}

/// Statuses after which no step of the run runs.
pub(super) fn over(status: &str) -> bool {
    st::OVER.contains(&status)
        || matches!(
            status,
            st::CLOSED
                | st::COMPLETED
                | st::SUCCESS
                | st::FAILED
                | st::COVERED_BY_PR
                | st::NO_CHANGE
        )
}

/// The run reached a step that only follows written code, or has a pull
/// request.
fn wrote_code(i: &Item) -> bool {
    matches!(
        gs(i, "current_pass"),
        "implement" | "test" | "security" | "review" | "pr" | "ci_fix" | "feedback"
    ) || !gs(i, "pr_url").is_empty()
        || i.get("pr_number")
            .and_then(|v| v.as_n().ok())
            .is_some_and(|n| n != "0")
}

/// Where the run runs, by its record; `None` while that isn't decided or
/// can't be known.
pub fn facts(i: &Item) -> Option<Facts> {
    use LocalState as L;
    let rec = RunRecord::from_item(i);
    let status = gs(i, "status");
    let over = over(status);
    let working = crate::pr_view::RUN_ACTIVE.contains(&status);
    let was_local = rec.origin_executor == "local";
    let planning = rec.kind == RoundKind::Plan;
    let writes = if over {
        PlaceStep::Done
    } else {
        PlaceStep::Coding
    };
    let at = |place, step, moved_from| {
        Some(Facts {
            place,
            step,
            waits: false,
            moved_from,
        })
    };
    if rec.executor == Executor::Local {
        // Handed over before the coding: the cloud had it first.
        let came =
            (rec.origin_executor == "cloud" || rec.move_ask.is_some()).then_some(Executor::Cloud);
        return match rec.state {
            // The machine gave it back; the cloud is taking it.
            Some(L::MovedToCloud) => at(Executor::Cloud, writes, Some(Executor::Local)),
            // No machine ever took it: nothing was written anywhere.
            _ if over && rec.origin_executor.is_empty() => None,
            _ if over => at(Executor::Local, PlaceStep::Done, came),
            // The plan is in: CoderHelm checks it, as it checks any plan.
            Some(L::Uploading | L::Checking) if planning => {
                at(Executor::Cloud, PlaceStep::Planning, None)
            }
            Some(L::Uploading | L::Checking) => at(Executor::Cloud, PlaceStep::Checking, None),
            Some(L::Pushed) if working => at(Executor::Cloud, PlaceStep::Checking, None),
            Some(L::Pushed) => at(Executor::Local, PlaceStep::Done, came),
            s => Some(Facts {
                place: Executor::Local,
                step: if planning {
                    PlaceStep::Planning
                } else {
                    PlaceStep::Coding
                },
                waits: matches!(s, Some(L::WaitingForMachine | L::StoppedReporting)),
                moved_from: came,
            }),
        };
    }
    let decided = rec.route_reason.is_some()
        || rec.route_why == Some(WhereWhy::CloudOnlyWork)
        || rec.origin_executor == "cloud"
        || rec.cloud_code_started_at > 0
        // Plugins only ever run in the cloud.
        || gs(i, "ticket_source") == "plugin"
        || wrote_code(i);
    if decided {
        let left = was_local || rec.state == Some(L::MovedToCloud);
        return at(Executor::Cloud, writes, left.then_some(Executor::Local));
    }
    // Before its hand-off only the plan's own place is known, and only once
    // it was decided.
    if !over && gs(i, "plan_on") == "cloud" {
        return at(Executor::Cloud, PlaceStep::Planning, None);
    }
    None
}

/// A machine has a part in what the row says.
pub fn uses_machine(f: &Facts) -> bool {
    f.place == Executor::Local
        || f.step == PlaceStep::Checking
        || f.moved_from == Some(Executor::Local)
}

/// A run's place with whose machine it was: what a shared read keeps, before
/// anyone looks at it. Never sent as it is ([`Placed::seen_by`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Placed {
    pub facts: Facts,
    /// The machine's owner, else the assignee whose machine it waits for.
    #[serde(default)]
    pub person: String,
    #[serde(default)]
    pub person_name: String,
    #[serde(default)]
    pub device: String,
    #[serde(default)]
    pub machine_name: String,
}

impl Placed {
    pub fn of_item(i: &Item) -> Option<Self> {
        let facts = facts(i)?;
        let mut out = Placed {
            facts,
            person: String::new(),
            person_name: String::new(),
            device: String::new(),
            machine_name: String::new(),
        };
        if uses_machine(&facts) {
            let rec = RunRecord::from_item(i);
            out.person = if rec.person.is_empty() {
                rec.assignee_id
            } else {
                rec.person
            };
            out.person_name = rec.person_name;
            out.device = rec.device;
            out.machine_name = rec.machine_name;
        }
        Some(out)
    }

    /// The place as `viewer` may see it (`admin`: sees every machine's
    /// name). `devices`: the team's machines, read once for the list.
    pub fn seen_by(&self, devices: &[Device], viewer: &str, admin: bool) -> RunPlace {
        let mut out = RunPlace {
            place: self.facts.place,
            step: self.facts.step,
            mine: false,
            person_name: String::new(),
            machine_name: String::new(),
            machine_os: None,
            waits: self.facts.waits,
            moved_from: self.facts.moved_from,
        };
        if !uses_machine(&self.facts) {
            return out;
        }
        let device = if self.device.is_empty() {
            // Not on a machine yet: the one its person used last.
            devices
                .iter()
                .filter(|d| d.person_id == self.person && d.active())
                .max_by_key(|d| d.last_seen)
        } else {
            devices.iter().find(|d| d.device_id == self.device)
        };
        let or = |mine: &str, theirs: Option<&String>| {
            if mine.is_empty() {
                theirs.cloned().unwrap_or_default()
            } else {
                mine.to_string()
            }
        };
        out.mine = !self.person.is_empty() && self.person == viewer;
        out.person_name = or(&self.person_name, device.map(|d| &d.person_name));
        out.machine_os = device.map(|d| d.os);
        if out.mine || admin {
            out.machine_name = or(&self.machine_name, device.map(|d| &d.machine_name));
        }
        out
    }
}

/// What runs now, by place, for the line above a list. A run that waits for
/// a machine doesn't run; one whose place isn't decided isn't counted.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct RunningNow {
    /// On the caller's own machines.
    #[schema(example = 2)]
    pub mine: u32,
    /// On people's machines, the caller's included.
    #[schema(example = 3)]
    pub local: u32,
    /// In CoderHelm's cloud.
    #[schema(example = 1)]
    pub cloud: u32,
    /// Waiting for a machine that is off.
    #[schema(example = 0)]
    pub waiting: u32,
    /// Those that wait for the caller's own machine.
    #[schema(example = 0)]
    pub waiting_mine: u32,
    /// Every machine of the team is a Mac, so a page can say "Mac".
    #[schema(example = true)]
    pub macs: bool,
    /// Every machine of the caller's is a Mac, so it can say "your Mac".
    #[schema(example = true)]
    pub my_macs: bool,
}

impl RunningNow {
    pub fn count<'a>(
        places: impl IntoIterator<Item = &'a Placed>,
        devices: &[Device],
        viewer: &str,
    ) -> Self {
        let all_macs = |mine: bool| {
            devices
                .iter()
                .filter(|d| d.active() && (!mine || d.person_id == viewer))
                .all(|d| d.os == runner_api::Os::Macos)
        };
        let mut out = RunningNow {
            macs: all_macs(false),
            my_macs: all_macs(true),
            ..Default::default()
        };
        for p in places {
            let mine = u32::from(!p.person.is_empty() && p.person == viewer);
            match (p.facts.place, p.facts.waits) {
                (Executor::Cloud, _) => out.cloud += 1,
                (Executor::Local, false) => {
                    out.local += 1;
                    out.mine += mine;
                }
                (Executor::Local, true) => {
                    out.waiting += 1;
                    out.waiting_mine += mine;
                }
            }
        }
        out
    }
}

#[cfg(test)]
#[path = "place_tests.rs"]
mod tests;
