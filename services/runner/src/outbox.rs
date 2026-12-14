//! Progress posts for one run: redaction, `seq`, coalescing and the
//! encrypted offline buffer.
//!
//! - Every summary is redacted (`runner_api::progress::redact`) and checked
//!   against the schema (`check`) before it is buffered or sent.
//! - Summaries coalesce for 5 seconds and post at most once every 10
//!   seconds; the key moments (round start, tests, a denial, a limit, a
//!   question, the end) post at once.
//! - Each post names `round` and `epoch`; each summary a `seq` that only
//!   goes up.
//! - Unacknowledged summaries live in an encrypted buffer on disk (AES-GCM,
//!   key in the keystore), at most 500 per run, replayed in order; an
//!   `epoch_moved` answer deletes it.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use runner_api::progress::{self, Event, EventsAck, EventsPost, Summary, BUFFER_MAX, MAX_EVENTS};
use serde::{Deserialize, Serialize};

use crate::api::ApiError;
use crate::{crypto, home};

pub const COALESCE: Duration = Duration::from_secs(5);
pub const MIN_GAP: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
struct Stored {
    round: u32,
    epoch: u64,
    next_seq: u64,
    events: Vec<Event>,
}

/// The encrypted buffer file of one run.
pub struct Buffer {
    path: PathBuf,
    key: [u8; 32],
    data: Stored,
}

impl Buffer {
    pub fn path_for(run_id: &str) -> PathBuf {
        home::runs_state_dir().join(run_id).join("buffer.sealed")
    }

    /// Opens (or starts) the buffer of `run_id` for this round and epoch.
    /// A buffer left from another round or epoch is dropped.
    pub fn open(run_id: &str, round: u32, epoch: u64, key: [u8; 32]) -> Buffer {
        let path = Self::path_for(run_id);
        let data = std::fs::read(&path)
            .ok()
            .and_then(|b| crypto::open(&key, &b))
            .and_then(|p| serde_json::from_slice::<Stored>(&p).ok())
            .filter(|d| d.round == round && d.epoch == epoch)
            .unwrap_or(Stored {
                round,
                epoch,
                next_seq: 1,
                events: Vec::new(),
            });
        Buffer { path, key, data }
    }

    fn save(&self) {
        let plain = serde_json::to_vec(&self.data).unwrap_or_default();
        let _ = home::write_private(&self.path, &crypto::seal(&self.key, &plain));
    }

    /// Adds summaries with the next `seq` numbers; past [`BUFFER_MAX`] the
    /// oldest go.
    pub fn push(&mut self, summaries: Vec<Summary>) {
        let at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        for s in summaries {
            let e = Event {
                seq: self.data.next_seq,
                at: at.clone(),
                summary: s,
            };
            if progress::check(&e).is_some() {
                continue;
            }
            self.data.next_seq += 1;
            self.data.events.push(e);
        }
        let over = self.data.events.len().saturating_sub(BUFFER_MAX);
        self.data.events.drain(..over);
        self.save();
    }

    pub fn len(&self) -> usize {
        self.data.events.len()
    }

    pub fn is_empty(&self) -> bool {
        self.data.events.is_empty()
    }

    pub fn events(&self) -> &[Event] {
        &self.data.events
    }

    /// Forgets what the server acknowledged.
    pub fn ack(&mut self, acked_seq: u64) {
        self.data.events.retain(|e| e.seq > acked_seq);
        self.save();
    }

    /// Deletes the buffer file (finished, or the lease moved).
    pub fn delete(&mut self) {
        self.data.events.clear();
        home::remove(&self.path);
    }
}

pub struct Outbox {
    pub round: u32,
    pub epoch: u64,
    pending: Vec<Summary>,
    urgent: bool,
    first_pending: Option<Instant>,
    last_post: Option<Instant>,
    pub buffer: Buffer,
    pub acked_seq: u64,
    /// The last diff hash posted (the upload must match it).
    pub last_diff: Option<String>,
}

impl Outbox {
    pub fn new(buffer: Buffer, round: u32, epoch: u64) -> Outbox {
        Outbox {
            round,
            epoch,
            pending: Vec::new(),
            urgent: false,
            first_pending: None,
            last_post: None,
            buffer,
            acked_seq: 0,
            last_diff: None,
        }
    }

    /// Takes a summary (redacted here). Consecutive edits merge.
    pub fn push(&mut self, mut s: Summary, urgent: bool) {
        progress::redact(&mut s);
        if let Summary::Diff { hash, .. } = &s {
            self.last_diff = Some(hash.clone());
        }
        let merged = match (self.pending.last(), &s) {
            (
                Some(Summary::Editing { paths, count }),
                Summary::Editing {
                    paths: p2,
                    count: c2,
                },
            ) => {
                let mut all = paths.clone();
                for p in p2 {
                    if !all.contains(p) {
                        all.push(p.clone());
                    }
                }
                let mut m = Summary::Editing {
                    paths: all,
                    count: count + c2,
                };
                progress::redact(&mut m);
                Some(m)
            }
            _ => None,
        };
        match merged {
            Some(m) => {
                self.pending.pop();
                self.pending.push(m);
            }
            None => self.pending.push(s),
        }
        self.urgent |= urgent;
        self.first_pending.get_or_insert_with(Instant::now);
    }

    /// Whether a post is due now.
    pub fn due(&self, now: Instant) -> bool {
        if self.pending.is_empty() && self.buffer.is_empty() {
            return false;
        }
        if self.urgent {
            return true;
        }
        let gap_ok = self
            .last_post
            .is_none_or(|t| now.duration_since(t) >= MIN_GAP);
        let waited = self
            .first_pending
            .is_some_and(|t| now.duration_since(t) >= COALESCE);
        gap_ok && (waited || (self.pending.is_empty() && !self.buffer.is_empty()))
    }

    /// Buffers what is pending and posts the buffer in order, in posts of
    /// at most 50. A network failure keeps everything for the next try;
    /// `epoch_moved` deletes the buffer and is returned.
    pub fn flush(
        &mut self,
        mut post: impl FnMut(&EventsPost) -> Result<EventsAck, ApiError>,
    ) -> Result<(), ApiError> {
        if !self.pending.is_empty() {
            let p = std::mem::take(&mut self.pending);
            self.buffer.push(p);
        }
        self.urgent = false;
        self.first_pending = None;
        self.last_post = Some(Instant::now());
        while !self.buffer.is_empty() {
            let events: Vec<Event> = self
                .buffer
                .events()
                .iter()
                .take(MAX_EVENTS)
                .cloned()
                .collect();
            let last = events.last().map_or(0, |e| e.seq);
            let body = EventsPost {
                round: self.round,
                epoch: self.epoch,
                events,
            };
            match post(&body) {
                Ok(ack) => {
                    self.acked_seq = self.acked_seq.max(ack.acked_seq);
                    // The server holds everything up to what we sent (it
                    // drops duplicates and keeps gaps).
                    self.buffer.ack(ack.acked_seq.max(last));
                }
                Err(ApiError::EpochMoved) => {
                    self.buffer.delete();
                    return Err(ApiError::EpochMoved);
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use runner_api::progress::StepStatus;

    /// One random key per test process (never a constant).
    fn key() -> [u8; 32] {
        static KEY: std::sync::OnceLock<[u8; 32]> = std::sync::OnceLock::new();
        *KEY.get_or_init(crate::crypto::new_key)
    }

    #[test]
    fn the_buffer_is_encrypted_replayed_in_order_and_capped() {
        let _h = home::testenv::home("buffer");
        home::ensure().unwrap();
        let mut b = Buffer::open("run_1", 1, 3, key());
        b.push((0..600).map(|i| Summary::Stall { minutes: i }).collect());
        assert_eq!(b.len(), BUFFER_MAX);
        let raw = std::fs::read(Buffer::path_for("run_1")).unwrap();
        assert!(!String::from_utf8_lossy(&raw).contains("stall"));
        // Reopened (after a restart): the same events, oldest first.
        let b2 = Buffer::open("run_1", 1, 3, key());
        let seqs: Vec<u64> = b2.events().iter().map(|e| e.seq).collect();
        assert_eq!(seqs.first(), Some(&101));
        assert!(seqs.windows(2).all(|w| w[0] < w[1]));
        // Another epoch starts empty.
        assert!(Buffer::open("run_1", 1, 4, key()).is_empty());

        let mut ob = Outbox::new(b2, 1, 3);
        let mut seen = Vec::new();
        let r = ob.flush(|p| {
            assert_eq!(p.epoch, 3);
            assert!(p.events.len() <= MAX_EVENTS);
            seen.extend(p.events.iter().map(|e| e.seq));
            Ok(EventsAck {
                acked_seq: p.events.last().unwrap().seq,
                taken: p.events.len() as u32,
            })
        });
        assert!(r.is_ok());
        assert_eq!(seen.len(), BUFFER_MAX);
        assert!(seen.windows(2).all(|w| w[0] < w[1]));
        assert!(ob.buffer.is_empty());
    }

    #[test]
    fn offline_keeps_and_epoch_moved_wipes() {
        let _h = home::testenv::home("buffer2");
        home::ensure().unwrap();
        let mut ob = Outbox::new(Buffer::open("run_2", 1, 1, key()), 1, 1);
        ob.push(
            Summary::PlanTask {
                task_id: "t1".into(),
                status: StepStatus::Done,
                note: "done".into(),
            },
            true,
        );
        assert!(ob.due(Instant::now()));
        let r = ob.flush(|_| Err(ApiError::Net("offline".into())));
        assert!(r.is_err());
        assert_eq!(ob.buffer.len(), 1);
        assert!(Buffer::path_for("run_2").exists());
        let r = ob.flush(|_| Err(ApiError::EpochMoved));
        assert_eq!(r, Err(ApiError::EpochMoved));
        assert!(!Buffer::path_for("run_2").exists());
    }

    #[test]
    fn coalescing_and_merge() {
        let _h = home::testenv::home("buffer3");
        home::ensure().unwrap();
        let mut ob = Outbox::new(Buffer::open("run_3", 1, 1, key()), 1, 1);
        ob.push(
            Summary::Editing {
                paths: vec!["a.ts".into()],
                count: 1,
            },
            false,
        );
        ob.push(
            Summary::Editing {
                paths: vec!["b.ts".into()],
                count: 1,
            },
            false,
        );
        assert!(!ob.due(Instant::now()));
        assert!(ob.due(Instant::now() + COALESCE));
        let mut got = None;
        ob.flush(|p| {
            got = Some(p.events.clone());
            Ok(EventsAck {
                acked_seq: 1,
                taken: 1,
            })
        })
        .unwrap();
        let ev = got.unwrap();
        assert_eq!(ev.len(), 1);
        assert_eq!(
            ev[0].summary,
            Summary::Editing {
                paths: vec!["a.ts".into(), "b.ts".into()],
                count: 2
            }
        );
        // Within 10 s of a post nothing non-urgent is due.
        ob.push(Summary::Stall { minutes: 1 }, false);
        assert!(!ob.due(Instant::now() + COALESCE));
    }
}
