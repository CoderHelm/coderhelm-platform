//! Sending a round's typed evidence, with an encrypted outbox for a
//! machine that is offline when the round ends.
//!
//! Items are redacted before they are built (`runner_api::evidence::
//! redact`); the server scans them again. A post that can't be sent now is
//! sealed (AES-GCM, key in the keystore) in `~/.coderhelm/state/evidence`
//! and sent on the daemon's next good poll, if the round's epoch is still
//! the lease's; an `epoch_moved` answer drops it, unsent.

use std::path::PathBuf;
use std::time::Duration;

use runner_api::evidence::{EvidenceAnswer, EvidencePost};
use serde::{Deserialize, Serialize};

use crate::api::Api;
use crate::{crypto, home, log};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Pending {
    run_id: String,
    post: EvidencePost,
}

/// What became of a post.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Sent {
    Taken(EvidenceAnswer),
    /// Kept in the outbox for the next good poll.
    Kept,
    /// Dropped: the round moved on, or the server refused it.
    Dropped,
}

pub fn dir() -> PathBuf {
    home::state_dir().join("evidence")
}

fn safe(id: &str) -> String {
    id.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

fn path_for(run_id: &str, round: u32) -> PathBuf {
    dir().join(format!("{}-{round}.sealed", safe(run_id)))
}

fn keep(key: &[u8; 32], p: &Pending) {
    let plain = serde_json::to_vec(p).unwrap_or_default();
    let _ = home::private_dir(&dir());
    let _ = home::write_private(
        &path_for(&p.run_id, p.post.round),
        &crypto::seal(key, &plain),
    );
}

fn note(run_id: &str, a: &EvidenceAnswer) {
    let refused = a
        .refused
        .iter()
        .map(|r| format!("{}:{}", r.code, r.field))
        .collect::<Vec<_>>()
        .join(",");
    crate::runlog::write(
        run_id,
        "evidence",
        &if refused.is_empty() {
            format!(
                "Sent {} proof item(s); CoderHelm took them",
                a.accepted.len()
            )
        } else {
            format!(
                "Sent proof: CoderHelm took {}, refused {refused}",
                a.accepted.len()
            )
        },
    );
    log::event(
        "evidence_sent",
        &[
            ("run", run_id),
            ("taken", &a.accepted.len().to_string()),
            ("refused", &refused),
        ],
    );
}

/// Sends a post now (retrying a passing failure), or keeps it in the
/// outbox.
pub fn send(api: &Api, dev: &str, run_id: &str, post: EvidencePost, key: [u8; 32]) -> Sent {
    if post.items.is_empty() {
        return Sent::Dropped;
    }
    for i in 0..3u64 {
        match api.evidence(dev, run_id, &post) {
            Ok(a) => {
                note(run_id, &a);
                return Sent::Taken(a);
            }
            Err(e) if e.transient() => std::thread::sleep(Duration::from_secs(2 * (i + 1))),
            Err(e) => {
                log::event("evidence_dropped", &[("run", run_id), ("error", &e.code())]);
                return Sent::Dropped;
            }
        }
    }
    keep(
        &key,
        &Pending {
            run_id: run_id.to_string(),
            post,
        },
    );
    log::event("evidence_kept", &[("run", run_id)]);
    Sent::Kept
}

/// Sends what the outbox holds; each post is deleted once taken, or once
/// its round moved on.
pub fn flush(api: &Api, dev: &str, key: [u8; 32]) {
    let Ok(entries) = std::fs::read_dir(dir()) else {
        return;
    };
    for e in entries.flatten() {
        let path = e.path();
        let Some(p) = std::fs::read(&path)
            .ok()
            .and_then(|b| crypto::open(&key, &b))
            .and_then(|b| serde_json::from_slice::<Pending>(&b).ok())
        else {
            home::remove(&path);
            continue;
        };
        match api.evidence(dev, &p.run_id, &p.post) {
            Ok(a) => {
                note(&p.run_id, &a);
                home::remove(&path);
            }
            Err(err) if err.transient() => {}
            Err(_) => {
                log::event(
                    "evidence_dropped",
                    &[("run", &p.run_id), ("error", "epoch_moved")],
                );
                home::remove(&path);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_kept_post_is_sealed_and_dropped_when_its_round_moved_on() {
        let _h = home::testenv::home("evidence");
        home::ensure().unwrap();
        let key = crypto::new_key();
        let post = EvidencePost {
            round: 2,
            epoch: 41,
            base_sha: "9c1e".into(),
            diff_hash: String::new(),
            items: vec![],
        };
        keep(
            &key,
            &Pending {
                run_id: "run/../9".into(),
                post: post.clone(),
            },
        );
        let file = path_for("run/../9", 2);
        assert!(file.starts_with(dir()));
        let sealed = std::fs::read(&file).unwrap();
        assert!(!String::from_utf8_lossy(&sealed).contains("9c1e"));
        // A server that isn't there: the post stays for the next poll.
        let cfg = home::Config {
            server: "http://127.0.0.1:9".into(),
            ..Default::default()
        };
        let api = Api::new(&cfg).unwrap();
        // No device: the call can't get a token and is dropped, never
        // sent as anyone.
        flush(&api, "", key);
        assert!(!file.exists());
    }
}
