//! Local runs: tickets that run on their assignee's own machine.
//!
//! The pieces, server side:
//! - [`route`]: where a started run goes (the assignee decides).
//! - [`fix_router`]: where each round after the pull request goes.
//! - [`follow`]: sticky follow-through, a round goes where its run started.
//! - [`move_run`]: a cloud-routed run moved to a machine before coding.
//! - [`lease`]: the fenced lease every write under a run carries.
//! - [`gate`]: the upload gate.
//! - [`store`]: where it is all kept.
//! - [`notify`], [`send`], [`links`]: telling the person, once per change;
//!   [`inbox`]: every moment told, for the dashboard's bell; [`cloud`]: the
//!   same for runs in the cloud; [`seen`]: who has the run's page open.
//! - [`given`]: a run given back with its person's work on the branch.
//! - [`trust`]: how far landed work was checked.
//! - [`repro`]: the repro brief a CI fix round reproduces the check from.
//! - [`evidence`]: typed evidence a machine sent back: where it is kept and
//!   the words it becomes (never a pass).
//!
//! The wire types and the rules shared with the runner are in the
//! `runner-api` crate, re-exported here as [`api`].

pub mod assignee;
pub mod check_again;
pub mod cloud;
pub mod evidence;
pub mod fix_router;
pub mod follow;
pub mod gate;
pub mod given;
pub mod inbox;
pub mod landing;
pub mod learning;
pub mod lease;
pub mod links;
pub mod lock_check;
pub mod move_run;
pub mod notify;
pub mod place;
pub mod proposals;
pub mod push;
pub mod repro;
pub mod rounds;
pub mod route;
pub mod seen;
pub mod send;
pub mod sent;
pub mod store;
pub mod team_route;
pub mod trust;
pub mod wrote;
pub mod wrote_runs;

pub use runner_api as api;

use serde::{Deserialize, Serialize};

/// The gate took a round's final upload: the worker rebuilds its commits as
/// the bot with the person as author, checks them in its sandbox, and
/// pushes them (`worker::passes::local_land`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LandMessage {
    pub team_id: String,
    pub run_id: String,
    pub round: u32,
    /// The machine's epoch the upload was made under.
    pub epoch: u64,
    /// Where the gate's accepted commits are (`store::Tables::blob_key`).
    pub upload_key: String,
    /// Folders whose lockfile the server writes again.
    #[serde(default)]
    pub regenerate: Vec<String>,
    /// The gate's flags: the pull request is never merged by CoderHelm on
    /// its own when any is set.
    #[serde(default)]
    pub flags: Vec<runner_api::upload::GateNote>,
    /// Why the machine couldn't check the code that lands: the checks run
    /// in the cloud. Empty while it still may.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub cloud: String,
    /// How often in a row it couldn't even start.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub tries: u32,
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

/// Something about a local run that the worker acts on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "what", rename_all = "snake_case")]
pub enum Tick {
    /// Move the run to the cloud now (from its last checkpoint), for
    /// `reason` (a route reason's string). With `epoch`, only the run as it
    /// was read then: once a machine took it, or another move did, this one
    /// does nothing.
    ToCloud {
        reason: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        epoch: Option<u64>,
    },
    /// The person who took the run over gave it back with their work on its
    /// branch, which the run keeps ([`given`]): the run goes on from there.
    GivenBack,
    /// The round's wait for a machine may be over: if it is still not
    /// claimed (or its lease lapsed), move it to the cloud; otherwise check
    /// again later. Self-scheduled.
    Check { epoch: u64 },
    /// A person asked to move the cloud-routed run to a machine before its
    /// coding starts (the run's `move_ask`): route it again and offer the
    /// round, or say why it stays in the cloud (`move_run`).
    Move,
    /// The run's pull request was merged or closed while work of its machine
    /// was kept: no round goes on from it any more.
    PullClosed,
}

/// `WorkerMessage::LocalTick`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TickMessage {
    pub team_id: String,
    pub run_id: String,
    pub round: u32,
    pub tick: Tick,
}
