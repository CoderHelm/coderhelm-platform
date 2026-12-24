//! Moves each repository's team memory out of the file an older release
//! wrote (`memory_store::Place::settle`), by itself.
//!
//! The maintenance tick finds the stores still to be moved, or changed by an
//! older release since, and sends one small job for each. A run that needs a
//! store before its job came moves it itself. Both hold the store's lock.
//! A move that fails changes nothing: the old file stays in use for reading.
//! After [`memory_move::MAX_TRIES`] CoderHelm's maintainers are alerted, and
//! it is tried once a day.

use common::claim::{self, Claim};
use common::memory_move::{self, sk, Repo, Tries};
use common::messages::{MemoryMoveMessage, WorkerMessage};
use memory_store::{Place, Store, Trouble};
use std::path::Path;
use std::time::Instant;
use tracing::{info, warn};

use super::{lock, s3_sync};
use crate::WorkerState;

/// The maintainers are alerted about the same store again after this long.
const ALERT_SECS: u64 = 30 * 24 * 3600;
/// Jobs sent per look, and how often it looks.
const SENT_PER_LOOK: usize = 20;
const LOOK_EVERY_SECS: u64 = 600;
/// A job is not sent again for this long.
const JOB_SECS: u64 = 1800;
/// How often a store whose old file is only waiting to go is looked at,
/// until its job has said how long that is.
const KEPT_SECS: u64 = 24 * 3600;

/// Counts a try as it starts, so one that stops the whole process counts
/// too. Returns the count before it; none when it isn't time for a try.
async fn begin(state: &WorkerState, repo: Repo<'_>) -> Option<Tries> {
    let (dynamo, table) = (&state.dynamo, &state.config.settings_table_name);
    let now = chrono::Utc::now().timestamp();
    let before = memory_move::tries(dynamo, table, repo).await;
    let this = Tries {
        count: before.count + 1,
        last: now,
    };
    let go = before.may_try(now) && memory_move::keep(dynamo, table, repo, this).await;
    go.then_some(before)
}

/// Alerts the maintainers about a store that had its tries, once.
async fn give_up(state: &WorkerState, repo: Repo<'_>, why: &str) {
    let table = &state.config.settings_table_name;
    let won = claim::claim(&state.dynamo, table, repo.0, &sk("alert", repo), ALERT_SECS).await;
    if matches!(won, Claim::Won) {
        let text = format!(
            "The team memory of {}/{} could not be moved to the new engine: {why}",
            repo.1, repo.2
        );
        crate::passes::own_problems::alert(state, repo.0, "", "memory_move", &text).await;
    }
}

/// Moves a store, or takes over what an older release changed, under its
/// lock (taken at `since`). True when it can be opened for changing.
pub async fn settle(
    state: &WorkerState,
    place: &Place,
    repo: Repo<'_>,
    dir: &Path,
    since: Instant,
) -> bool {
    let Some(before) = begin(state, repo).await else {
        return false;
    };
    let done = place.settle(dir, since).await;
    s3_sync::cleanup_local(dir);
    match done {
        Ok(d) => {
            info!(
                team_id = repo.0,
                repo = %format!("{}/{}", repo.1, repo.2),
                result = d.what,
                learnings = d.learnings,
                findable_before = d.findable.0,
                findable_after = d.findable.1,
                findable_of = d.findable.2,
                added = d.added,
                taken = d.taken,
                removed = d.removed,
                secs = since.elapsed().as_secs(),
                "Team memory moved"
            );
            let table = &state.config.settings_table_name;
            for what in ["tries", "alert"] {
                claim::release(&state.dynamo, table, repo.0, &sk(what, repo)).await;
            }
            true
        }
        Err(e) => {
            warn!(
                team_id = repo.0,
                repo = %format!("{}/{}", repo.1, repo.2),
                error = %e,
                "Team memory not moved; the old file stays in use"
            );
            if e.passes() {
                let table = &state.config.settings_table_name;
                memory_move::keep(&state.dynamo, table, repo, before).await;
            } else if before.count + 1 >= memory_move::MAX_TRIES {
                give_up(state, repo, &e.to_string()).await;
            }
            false
        }
    }
}

/// Opens a store for a run, under its lock (taken at `since`). One still in
/// an older release's file, or changed there since, is brought over first.
pub async fn open(
    state: &WorkerState,
    place: &Place,
    repo: Repo<'_>,
    dir: &Path,
    since: Instant,
) -> Result<Store, Trouble> {
    match place.open(dir).await {
        Err(Trouble::Behind) => {}
        r => return r,
    }
    settle(state, place, repo, dir, since).await;
    // Also when that failed: somebody else may have moved it in between.
    match place.open(dir).await {
        // What was learned still helps the run; what the run learns can't be
        // saved.
        Err(Trouble::Behind) => place.open_to_read(dir).await,
        r => r,
    }
}

/// One store's job.
pub async fn run(state: &WorkerState, msg: &MemoryMoveMessage) {
    let repo = (
        msg.team_id.as_str(),
        msg.repo_owner.as_str(),
        msg.repo_name.as_str(),
    );
    let (main, settings) = (&state.config.table_name, &state.config.settings_table_name);
    let token = match lock::acquire_lock(&state.dynamo, main, repo.0, repo.1, repo.2).await {
        Ok(Some(t)) => t,
        // A run has it, and moves it itself; a later look sends this again.
        _ => return,
    };
    let since = Instant::now();
    let place = s3_sync::place(state, repo.0, repo.1, repo.2);
    let dir = s3_sync::local_dir(repo.0, repo.1, repo.2);
    if settle(state, &place, repo, &dir, since).await {
        match place.retire(&dir, chrono::Utc::now().timestamp()).await {
            Ok(0) => {}
            Ok(left) => {
                let kept = sk("kept", repo);
                claim::extend(&state.dynamo, settings, repo.0, &kept, left as u64).await;
            }
            Err(e) => warn!(team_id = repo.0, error = %e, "Old team memory file not removed yet"),
        }
        s3_sync::cleanup_local(&dir);
    }
    lock::release_lock(&state.dynamo, main, repo.0, repo.1, repo.2, Some(&token)).await;
}

/// A team's memory files and when each was written; none when they could not
/// all be read.
async fn files(state: &WorkerState, team: &str) -> Option<Vec<(String, i64)>> {
    let mut out = Vec::new();
    let mut token = None;
    loop {
        let page = state
            .s3
            .list_objects_v2()
            .bucket(&state.config.bucket_name)
            .prefix(memory_store::stores_prefix(team))
            .set_continuation_token(token.take())
            .send()
            .await
            .map_err(|e| warn!(team_id = team, error = %e, "Could not list team memory"))
            .ok()?;
        out.extend(page.contents().iter().filter_map(|o| {
            let at = o.last_modified().map_or(0, |t| t.secs());
            Some((o.key()?.to_string(), at))
        }));
        match page.next_continuation_token() {
            Some(t) if page.is_truncated() == Some(true) => token = Some(t.to_string()),
            _ => return Some(out),
        }
    }
}

/// Sends a job for each store that needs one. Returns how many were sent.
pub async fn sweep(state: &WorkerState) -> usize {
    if std::env::var("MEMORY_ENABLED").unwrap_or_default() != "true" {
        return 0;
    }
    look(state).await
}

pub(super) async fn look(state: &WorkerState) -> usize {
    let table = &state.config.settings_table_name;
    let sk_look = "MEMORYMOVE#look";
    let won = claim::claim(&state.dynamo, table, "SYSTEM", sk_look, LOOK_EVERY_SECS).await;
    if !matches!(won, Claim::Won) {
        return 0;
    }
    let mut sent = 0;
    for team in crate::passes::learning_wait::teams(state).await {
        let Some(files) = files(state, &team).await else {
            continue;
        };
        for d in memory_store::due(&team, &files) {
            if sent == SENT_PER_LOOK {
                return sent;
            }
            let repo = (team.as_str(), d.owner.as_str(), d.repo.as_str());
            if d.now {
                let tries = memory_move::tries(&state.dynamo, table, repo).await;
                // Its last try may have stopped the process before it could
                // say so.
                if tries.stuck() {
                    give_up(state, repo, "every try failed").await;
                }
                if !tries.may_try(chrono::Utc::now().timestamp()) {
                    continue;
                }
            }
            let (what, secs) = if d.now {
                ("job", JOB_SECS)
            } else {
                ("kept", KEPT_SECS)
            };
            let job = sk(what, repo);
            let won = claim::claim(&state.dynamo, table, &team, &job, secs).await;
            if !matches!(won, Claim::Won) {
                continue;
            }
            let msg = WorkerMessage::MemoryMove(MemoryMoveMessage {
                team_id: team.clone(),
                repo_owner: d.owner.clone(),
                repo_name: d.repo.clone(),
            });
            if crate::passes::learning_wait::send(state, msg, 0).await {
                sent += 1;
            } else {
                claim::release(&state.dynamo, table, &team, &job).await;
            }
        }
    }
    if sent > 0 {
        info!(sent, "Team memory to be moved");
    }
    sent
}
