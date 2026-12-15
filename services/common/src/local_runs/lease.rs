//! The fenced lease on a run: who may write for it now.
//!
//! The run record carries `lease_epoch`, a number that only goes up, with
//! `lease_holder` (`local:<device>` or `cloud:<worker>`) and `lease_until`
//! (epoch seconds). Each round claims a new lease: the epoch goes up by
//! one, so whatever held the run before is refused from that moment, even
//! a laptop that wakes up later still sure it holds the run. Every write
//! made under the lease (progress, uploads, questions, finish, the landing
//! of the round's commits) is conditional on `lease_epoch = :e` and
//! `lease_holder = :h` ([`fence_condition`]); a refused condition is
//! answered `epoch_moved`.
//!
//! A machine renews by heartbeat ([`runner_api::HEARTBEAT_SECS`]); three
//! missed renewals and the lease lapses ([`runner_api::LEASE_SECS`]). A
//! lapsed lease keeps its epoch while the team's wait runs (a laptop that
//! wakes in time renews and goes on); when the wait is over the cloud
//! claims the next epoch ([`Lease::take_over`]).
//!
//! This module holds the rules as plain functions on a [`Lease`], tested
//! without DynamoDB; `super::store` writes them as conditional updates.

/// A run's lease as stored on the run record.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Lease {
    pub epoch: u64,
    /// Empty when nobody holds it.
    pub holder: String,
    /// Epoch seconds; 0 when nobody holds it.
    pub until: i64,
}

/// The holder string of a machine.
pub fn local_holder(device_id: &str) -> String {
    format!("local:{device_id}")
}

/// The holder string of the cloud.
pub fn cloud_holder(worker: &str) -> String {
    format!("cloud:{worker}")
}

/// What a claim attempt gets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Claim {
    /// Claimed: the new lease.
    Got(Lease),
    /// Someone holds a live lease.
    Held,
}

/// Why a write under a lease was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// The epoch moved on, or another holder has it.
    EpochMoved,
}

impl Lease {
    /// Nobody holds it at `now`: never held, released, or lapsed.
    pub fn free(&self, now: i64) -> bool {
        self.holder.is_empty() || self.until < now
    }

    /// Held by `holder` at `epoch` (lapsed or not: the wait keeps a lapsed
    /// lease's epoch valid until the cloud takes over).
    pub fn is(&self, holder: &str, epoch: u64) -> bool {
        self.epoch == epoch && self.holder == holder
    }

    /// Lapsed: held, but not renewed in time.
    pub fn lapsed(&self, now: i64) -> bool {
        !self.holder.is_empty() && self.until < now
    }

    /// A new round's claim by `holder`: only when free.
    pub fn claim(&self, holder: &str, now: i64) -> Claim {
        if !self.free(now) {
            return Claim::Held;
        }
        Claim::Got(Lease {
            epoch: self.epoch + 1,
            holder: holder.to_string(),
            until: now + runner_api::LEASE_SECS,
        })
    }

    /// A heartbeat's renewal by the holder at `epoch`.
    pub fn renew(&self, holder: &str, epoch: u64, now: i64) -> Result<Lease, Refusal> {
        if !self.is(holder, epoch) {
            return Err(Refusal::EpochMoved);
        }
        Ok(Lease {
            until: now + runner_api::LEASE_SECS,
            ..self.clone()
        })
    }

    /// A write (progress, upload, finish) by the holder at `epoch`.
    pub fn write(&self, holder: &str, epoch: u64) -> Result<(), Refusal> {
        if self.is(holder, epoch) {
            Ok(())
        } else {
            Err(Refusal::EpochMoved)
        }
    }

    /// The holder gives the lease back (finish): the epoch stays, so its
    /// token and anything still in flight are refused from now on by
    /// holder, and the next claim moves the epoch on.
    pub fn release(&self, holder: &str, epoch: u64) -> Result<Lease, Refusal> {
        self.write(holder, epoch)?;
        Ok(Lease {
            epoch: self.epoch,
            holder: String::new(),
            until: 0,
        })
    }

    /// The cloud (or a removal, the kill switch, a person's "Run in cloud
    /// now") takes the run whatever its state: the epoch moves on, which
    /// fences out the machine at once.
    pub fn take_over(&self, holder: &str, now: i64) -> Lease {
        Lease {
            epoch: self.epoch + 1,
            holder: holder.to_string(),
            until: now + runner_api::LEASE_SECS,
        }
    }
}

/// The condition every write under the lease carries, with its values
/// (`:lease_e` as a number, `:lease_h` as a string).
pub const FENCE_CONDITION: &str = "lease_epoch = :lease_e AND lease_holder = :lease_h";

/// The values for [`FENCE_CONDITION`].
pub fn fence_condition(
    holder: &str,
    epoch: u64,
) -> [(&'static str, aws_sdk_dynamodb::types::AttributeValue); 2] {
    use aws_sdk_dynamodb::types::AttributeValue;
    [
        (":lease_e", AttributeValue::N(epoch.to_string())),
        (":lease_h", AttributeValue::S(holder.to_string())),
    ]
}

/// Progress `seq` numbers taken: those above the last one taken, each once,
/// in order. Returns the ones to keep and the new last.
pub fn take_seqs(last: u64, posted: &[u64]) -> (Vec<u64>, u64) {
    let mut keep: Vec<u64> = posted.iter().copied().filter(|s| *s > last).collect();
    keep.sort_unstable();
    keep.dedup();
    let new_last = keep.last().copied().unwrap_or(last);
    (keep, new_last)
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_800_000_000;

    #[test]
    fn a_claim_moves_the_epoch_and_fences_the_old_holder() {
        let l = Lease::default();
        let Claim::Got(mine) = l.claim("local:d1", NOW) else {
            panic!()
        };
        assert_eq!(mine.epoch, 1);
        assert_eq!(mine.until, NOW + 180);
        assert!(mine.write("local:d1", 1).is_ok());
        // A second machine can't claim a live lease.
        assert_eq!(mine.claim("local:d2", NOW + 10), Claim::Held);
        // The cloud takes over: the machine is refused everywhere.
        let cloud = mine.take_over("cloud:w", NOW + 20);
        assert_eq!(cloud.epoch, 2);
        assert_eq!(cloud.write("local:d1", 1), Err(Refusal::EpochMoved));
        assert_eq!(
            cloud.renew("local:d1", 1, NOW + 30),
            Err(Refusal::EpochMoved)
        );
        assert!(cloud.release("local:d1", 1).is_err());
    }

    #[test]
    fn a_lapsed_lease_keeps_its_epoch_until_taken() {
        let l = Lease {
            epoch: 4,
            holder: "local:d1".into(),
            until: NOW,
        };
        assert!(l.lapsed(NOW + 1));
        // The laptop wakes within the wait and renews.
        let renewed = l.renew("local:d1", 4, NOW + 300).unwrap();
        assert_eq!(renewed.epoch, 4);
        assert!(!renewed.lapsed(NOW + 301));
        // A lapsed lease is free to claim: the claim moves the epoch.
        let Claim::Got(next) = l.claim("cloud:w", NOW + 1) else {
            panic!()
        };
        assert_eq!(next.epoch, 5);
    }

    #[test]
    fn same_epoch_other_holder_is_refused() {
        let l = Lease {
            epoch: 3,
            holder: "local:d1".into(),
            until: NOW + 100,
        };
        assert_eq!(l.write("local:d2", 3), Err(Refusal::EpochMoved));
        assert_eq!(l.write("local:d1", 2), Err(Refusal::EpochMoved));
        let released = l.release("local:d1", 3).unwrap();
        assert!(released.free(NOW));
        // After release the old holder's writes are refused.
        assert_eq!(released.write("local:d1", 3), Err(Refusal::EpochMoved));
        let Claim::Got(n) = released.claim("local:d1", NOW) else {
            panic!()
        };
        assert_eq!(n.epoch, 4);
    }

    #[test]
    fn seqs_are_taken_once_in_order() {
        assert_eq!(take_seqs(5, &[3, 7, 6, 7, 9]), (vec![6, 7, 9], 9));
        assert_eq!(take_seqs(9, &[1, 2]), (vec![], 9));
        // Gaps are fine (debounce on the machine).
        assert_eq!(take_seqs(0, &[2, 10]), (vec![2, 10], 10));
    }
}
