//! Finished work its machine is asked to check once more before it lands: a
//! round that only checks. Until that is over, the work is neither on the
//! branch nor in a copy. The worker offers the round
//! (`passes/local_run/check_there.rs`); a takeover waits for it.

use super::lease::Lease;
use super::store::{RunRecord, Tables, Work};
use runner_api::machines::LocalState;

/// The blob of such a round: the landing its machine checks again.
pub const FIRST_LANDING: &str = "first-landing";

/// How far the check is that a machine was asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Asked {
    /// The machine has until then to take it.
    Until(i64),
    /// Its time is over, or nothing asks it any more.
    Late,
}

/// Whether a machine writes for the run now. It has the work in its copy.
fn on_a_machine(lease: &Lease) -> bool {
    lease.holder.starts_with("local:")
}

fn asked(waiting: Option<&Work>, now: i64) -> Asked {
    match waiting.map_or(0, Work::due_at) {
        due if due > now => Asked::Until(due),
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
    fn the_wait_is_over_when_the_round_says_so() {
        let of = |fallback_at, hold_until| Work {
            fallback_at,
            hold_until,
            ..Work::default()
        };
        assert_eq!(asked(Some(&of(300, 0)), 299), Asked::Until(300));
        assert_eq!(asked(Some(&of(300, 0)), 300), Asked::Late);
        assert_eq!(asked(Some(&of(0, 900)), 300), Asked::Until(900));
        assert_eq!(asked(Some(&of(300, 900)), 300), Asked::Late);
        // A wait's end holds no machine back; a plan's reset does.
        assert_eq!((of(0, 900).not_before(), of(300, 0).not_before()), (0, 0));
        assert_eq!(of(300, 200).not_before(), 200);
        let waits = |fallback_at, hold_until| {
            let mut w = of(fallback_at, hold_until);
            w.wait_longer(2, 1000);
            (w.fallback_at, w.hold_until)
        };
        assert_eq!(waits(0, 9000), (8200, 0));
        assert_eq!(waits(9500, 9000), (16_200, 9000), "from the reset");
        // Nobody says how long, or nothing asks the machine: that would wait
        // for ever.
        assert_eq!(asked(Some(&of(0, 0)), 300), Asked::Late);
        assert_eq!(asked(None, 300), Asked::Late);
    }
}
