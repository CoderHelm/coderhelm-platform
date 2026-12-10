//! The team's app map, kept for Navigator's order reading.
//!
//! The map is read from the bucket at most once in [`KEEP_SECS`] per team
//! (a missing map is remembered for [`MISSING_SECS`]), by one reader at a
//! time per team, and given to Navigator as a shared handle: nothing reads
//! the bucket per request. A read that is slow or fails is never kept, and
//! never holds up the answer: Navigator orders from plans and pull requests
//! alone and says so.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use common::course_map::{AppMapState, STALE_SECS};

use crate::AppState;

/// How long a map read stays good.
const KEEP_SECS: i64 = 600;
/// How long "no map" stays good.
const MISSING_SECS: i64 = 120;
/// The longest one read may take before Navigator goes on without the map.
const READ_LIMIT: Duration = Duration::from_secs(4);
/// Teams kept at once: the newest only, a map is large.
const MAX_TEAMS: usize = 6;

#[derive(Clone)]
struct Kept {
    at: i64,
    state: AppMapState,
}

type Slot = Arc<tokio::sync::Mutex<Option<Kept>>>;

fn slots() -> &'static Mutex<HashMap<String, Slot>> {
    static S: OnceLock<Mutex<HashMap<String, Slot>>> = OnceLock::new();
    S.get_or_init(Default::default)
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

fn slot_of(team: &str) -> Slot {
    let mut m = slots().lock().unwrap_or_else(|p| p.into_inner());
    if !m.contains_key(team) && m.len() >= MAX_TEAMS {
        // Drop a team whose slot nobody holds.
        if let Some(k) = m
            .iter()
            .find(|(_, s)| Arc::strong_count(s) == 1)
            .map(|(k, _)| k.clone())
        {
            m.remove(&k);
        }
    }
    m.entry(team.to_string()).or_default().clone()
}

fn fresh_for(k: &Kept, at: i64) -> bool {
    let ttl = match k.state {
        AppMapState::Fresh(_) | AppMapState::Stale => KEEP_SECS,
        _ => MISSING_SECS,
    };
    at - k.at < ttl
}

/// The team's map for Navigator: kept, read once at a time, never slow.
pub async fn of(state: &AppState, team: &str) -> AppMapState {
    let slot = slot_of(team);
    let mut held = slot.lock().await;
    if let Some(k) = held.as_ref().filter(|k| fresh_for(k, now())) {
        return k.state.clone();
    }
    let read = tokio::time::timeout(
        READ_LIMIT,
        common::app_map::load_graph_dated(&state.s3, &state.config.bucket_name, team),
    )
    .await;
    let state_now = match read {
        Err(_) => {
            tracing::warn!(
                team,
                "Navigator: the app map was slow to read; going on without it"
            );
            return AppMapState::Unread;
        }
        Ok(None) => AppMapState::Missing,
        Ok(Some((graph, at))) => {
            if at > 0 && now() - at > STALE_SECS {
                AppMapState::Stale
            } else {
                AppMapState::Fresh(Arc::new(graph))
            }
        }
    };
    *held = Some(Kept {
        at: now(),
        state: state_now.clone(),
    });
    state_now
}

/// Forgets a team's kept map (a new map was built).
#[allow(dead_code)]
pub fn forget(team: &str) {
    slots()
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .remove(team);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_map_is_kept_longer_than_a_missing_one_and_each_team_has_its_own_slot() {
        let map = Kept {
            at: 1_000,
            state: AppMapState::Fresh(Arc::new(serde_json::json!({}))),
        };
        let none = Kept {
            at: 1_000,
            state: AppMapState::Missing,
        };
        assert!(fresh_for(&map, 1_000 + KEEP_SECS - 1));
        assert!(!fresh_for(&map, 1_000 + KEEP_SECS));
        assert!(fresh_for(&none, 1_000 + MISSING_SECS - 1));
        assert!(!fresh_for(&none, 1_000 + MISSING_SECS));
        assert!(!Arc::ptr_eq(&slot_of("team-a"), &slot_of("team-b")));
        assert!(Arc::ptr_eq(&slot_of("team-a"), &slot_of("team-a")));
    }
}
