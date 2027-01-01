//! A run its person gave back with their work on its branch: what the run
//! keeps until the worker has gone on from it. The gateway writes it in the
//! same write that ends the takeover, and the worker clears it once the run
//! goes on, so a lost message never leaves the run with nobody. The stuck
//! run sweep (`lambda/stuck-run-cleanup`) reads the same fields and sends
//! `Tick::GivenBack` again.

/// The branch to go on from; empty once the run went on.
pub const BRANCH: &str = "local_given_branch";
/// When the message was last sent (epoch seconds), and how many times the
/// sweep sent it again.
pub const SENT_AT: &str = "local_given_sent_at";
pub const SENDS: &str = "local_given_sends";

/// When a worker last began to go on from it (epoch seconds, 0 for never):
/// of two messages at once only one starts the run.
pub const START_AT: &str = "local_given_start_at";
/// A start this old has ended, whatever became of its worker: longer than
/// a worker's longest life.
pub const START_SECS: i64 = 16 * 60;

/// What the worker is asked, by a direct call, to put on a branch: the
/// half-done work CoderHelm keeps of a run its person took over
/// (`local_checkpoint`), so that a copy made from the branch has it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PutKept {
    pub team_id: String,
    pub run_id: String,
    /// The kept work, as the run names it.
    pub key: String,
    /// The run's own branch, or a new one beside it.
    pub branch: String,
    /// It is the run's own: nothing is kept apart once the work is on it.
    pub own: bool,
}

/// The call that carries [`PutKept`]. An older worker fails it.
pub const PUT_KEPT: &str = "put_kept";
/// The kept work the person was asked about in this takeover, and that a
/// copy was made without.
pub const KEPT_TOLD: &str = "local_kept_told";
pub const KEPT_LEFT_OUT: &str = "local_kept_left_out";

/// The branch a person's work goes on when they take the run over while it is
/// planned, named with the offer: a new one, or the one whose commits the
/// plan builds on. Empty when the run can't be given back that way. The
/// round's own, so it says nothing of where the run codes.
pub const PLAN_BRANCH: &str = "local_plan_branch";

/// The worker's word, in its health answer's `takes`, that it goes on from
/// a given-back branch.
pub const TAKES: &str = "given_back";
