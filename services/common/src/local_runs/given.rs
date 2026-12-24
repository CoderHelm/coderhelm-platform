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

/// The worker's word, in its health answer's `takes`, that it goes on from
/// a given-back branch.
pub const TAKES: &str = "given_back";
