//! The worker's scratch copies of a repository's team memory. Where it is kept
//! and how it is saved is `memory_store`.

use crate::WorkerState;
use memory_store::Place;
use std::path::{Path, PathBuf};
use tracing::warn;

/// Where the run that holds a repository's memory works on it.
pub fn local_dir(team_id: &str, repo_owner: &str, repo_name: &str) -> PathBuf {
    PathBuf::from(format!("/tmp/mentedb/{team_id}/{repo_owner}/{repo_name}"))
}

pub fn place(state: &WorkerState, team_id: &str, repo_owner: &str, repo_name: &str) -> Place {
    Place::new(
        &state.s3,
        &state.config.bucket_name,
        team_id,
        repo_owner,
        repo_name,
    )
}

/// Clean up local memory files from /tmp.
pub fn cleanup_local(local_dir: &Path) {
    if local_dir.exists() {
        if let Err(e) = std::fs::remove_dir_all(local_dir) {
            warn!(path = %local_dir.display(), error = %e, "Failed to clean up local memory files");
        }
    }
}
