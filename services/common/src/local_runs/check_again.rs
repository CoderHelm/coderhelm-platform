//! Finished work its machine is asked to check once more before it lands: a
//! round that only checks. Until that is over, the work is neither on the
//! branch nor in a copy. The worker offers the round
//! (`passes/local_run/check_there.rs`); a takeover waits for it.

use super::lease::Lease;
use super::store::{RunRecord, Tables, Work};
use runner_api::machines::LocalState;

/// The blob of such a round: the landing its machine checks again.
pub const FIRST_LANDING: &str = "first-landing";

/// How long the machine has to take the round, and to come back when it went
/// away in the middle of it, whatever the team waits for its work.
pub const WAIT_MINUTES: u32 = 5;

/// How far the check is that a machine was asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Asked {
    /// The machine still has time to take it.
    Waits,
    /// It had its time, however long somebody chose to wait since, or
    /// nothing asks it any more.
    Late,
}

/// Whether a machine writes for the run now. It has the work in its copy.
fn on_a_machine(lease: &Lease) -> bool {
    lease.holder.starts_with("local:")
}

fn asked(waiting: Option<&Work>, now: i64) -> Asked {
    let since = waiting.and_then(|w| chrono::DateTime::parse_from_rfc3339(&w.created_at).ok());
    match since {
        Some(at) if now < at.timestamp() + i64::from(WAIT_MINUTES) * 60 => Asked::Waits,
        _ => Asked::Late,
    }
}

impl Tables {
    /// Whether finished work of `rec`'s run waits for its machine's check
    /// while no machine has it. `waiting` is the run's round in the queue:
    /// one that no machine took yet is named only there, not on the run.
    pub async fn check_asked(
        &self,
        team: &str,
        rec: &RunRecord,
        waiting: Option<&Work>,
        now: i64,
    ) -> Result<Option<Asked>, String> {
        let landed = waiting.is_none() && rec.state == Some(LocalState::Pushed);
        if on_a_machine(&rec.lease) || landed {
            return Ok(None);
        }
        let round = waiting.map_or(rec.round, |w| w.round);
        let first = Self::blob_key(team, &rec.run_id, round, FIRST_LANDING);
        let first = self.blob::<serde_json::Value>(&first).await?;
        Ok(first.map(|_| asked(waiting, now)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_longer_wait_does_not_make_the_check_wait_longer() {
        let work = Work {
            created_at: "2026-03-02T10:00:00Z".into(),
            fallback_at: i64::MAX,
            ..Work::default()
        };
        let at = chrono::DateTime::parse_from_rfc3339(&work.created_at).unwrap();
        let after = |secs| asked(Some(&work), at.timestamp() + secs);
        assert_eq!((after(0), after(299)), (Asked::Waits, Asked::Waits));
        assert_eq!(after(300), Asked::Late);
        // Nothing asks the machine: it would wait for ever.
        assert_eq!(asked(None, at.timestamp()), Asked::Late);
        assert_eq!(asked(Some(&Work::default()), 0), Asked::Late);
    }
}
