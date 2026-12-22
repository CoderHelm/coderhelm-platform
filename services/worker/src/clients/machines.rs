//! The cloud machines this install can start (`common::machine`).

use common::machine::Machines;

use crate::WorkerState;

/// None while this install has no client for them: a takeover isn't offered,
/// and one already asked for is given back with the reason.
pub fn of(_state: &WorkerState) -> Option<Box<dyn Machines>> {
    None
}
