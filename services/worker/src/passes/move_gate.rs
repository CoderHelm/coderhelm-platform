//! The cloud coder's side of a move before coding
//! (`common::local_runs::move_run`): its first write to the run's branch is
//! the moment coding starts in the cloud, taken only while no move to a
//! machine was asked; and while it hasn't written, it looks now and then
//! whether the run moved, so it stops without spending more.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use common::local_runs::move_run::MOVED;
use common::local_runs::store::Write;
use tracing::{info, warn};

use crate::WorkerState;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// How often an unwritten coder looks whether its run moved.
const LOOK_EVERY: Duration = Duration::from_secs(20);

/// One coder's gate for its run (none for a pass without a run).
#[derive(Default)]
pub(crate) struct MoveGate {
    run: Option<(String, String)>,
    started: AtomicBool,
    looked: Mutex<Option<Instant>>,
}

impl MoveGate {
    pub(crate) fn new(team: &str, run_id: Option<&str>) -> MoveGate {
        MoveGate {
            run: run_id
                .filter(|r| !r.is_empty())
                .map(|r| (team.to_string(), r.to_string())),
            ..Default::default()
        }
    }

    /// Before a call that writes to the branch: the run's coding starts in
    /// the cloud, or the run moved and the coder stops ([`MOVED`]).
    pub(crate) async fn before_write(&self, state: &WorkerState) -> Result<(), BoxError> {
        let Some((team, run)) = &self.run else {
            return Ok(());
        };
        if self.started.load(Ordering::SeqCst) {
            return Ok(());
        }
        let t = super::local_run::tables(state);
        match t.coding_starts(team, run, super::local_run::now()).await {
            Ok(Write::Done) => {
                self.started.store(true, Ordering::SeqCst);
                Ok(())
            }
            Ok(Write::Refused) => {
                info!(run_id = %run, "The run moved to a machine; the cloud's coder stops before writing");
                Err(MOVED.into())
            }
            Err(e) => {
                // An unreadable record never holds the coder up.
                warn!(run_id = %run, error = %e, "Coding start not recorded");
                self.started.store(true, Ordering::SeqCst);
                Ok(())
            }
        }
    }

    /// Before any other call, at most every [`LOOK_EVERY`] until the first
    /// write: the coder stops when its run moved.
    pub(crate) async fn look(&self, state: &WorkerState) -> Result<(), BoxError> {
        let Some((team, run)) = &self.run else {
            return Ok(());
        };
        if self.started.load(Ordering::SeqCst) || !due(&self.looked, Instant::now()) {
            return Ok(());
        }
        let t = super::local_run::tables(state);
        match t.run_local(team, run).await {
            Ok(Some(rec)) if rec.move_ask.is_some() && rec.cloud_code_started_at == 0 => {
                info!(run_id = %run, "The run moved to a machine; the cloud's coder stops");
                Err(MOVED.into())
            }
            _ => Ok(()),
        }
    }
}

/// Whether it is time to look again; marks the look.
fn due(looked: &Mutex<Option<Instant>>, now: Instant) -> bool {
    let mut l = looked.lock().unwrap_or_else(|p| p.into_inner());
    match *l {
        Some(at) if now.duration_since(at) < LOOK_EVERY => false,
        _ => {
            *l = Some(now);
            true
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unwritten_coder_looks_at_most_every_twenty_seconds() {
        let l = Mutex::new(None);
        let t0 = Instant::now();
        assert!(due(&l, t0));
        assert!(!due(&l, t0 + Duration::from_secs(5)));
        assert!(due(&l, t0 + Duration::from_secs(21)));
    }

    #[test]
    fn a_pass_without_a_run_has_no_gate() {
        assert!(MoveGate::new("TEAM#larkspur", None).run.is_none());
        assert!(MoveGate::new("TEAM#larkspur", Some("")).run.is_none());
        assert!(MoveGate::new("TEAM#larkspur", Some("run_412"))
            .run
            .is_some());
    }

    /// Every write the coder makes to the branch goes through the gate, and
    /// the agent loop ends on the stop instead of telling the model.
    #[test]
    fn the_coder_and_its_loop_read_the_stop() {
        let implement = include_str!("implement.rs");
        let at = implement
            .find("impl<'a> ToolExecutor for WriteToolExecutor<'a>")
            .unwrap();
        let body = &implement[at..at + 1500];
        assert!(body.contains("move_gate.before_write"), "{body}");
        assert!(body.contains("move_gate.look"), "{body}");
        let probe = &implement[implement.find("async fn commit_probe").unwrap()..];
        assert!(probe[..600].contains("move_gate.before_write"));
        let agent = include_str!("../agent/anthropic.rs");
        assert!(agent.contains("move_run::is_moved(&e.to_string())"));
    }
}
