//! The reads of GitHub every worker made, kept where all of them see them.
//!
//! `github_cache` keeps a read's validator in the process that made it. A
//! worker is many processes at once, and a sweep on a timer lands on any of
//! them: on an idle installation the sweeps' reads were asked whole again on
//! almost every cycle, because the process that ran the cycle was rarely the
//! one that kept the read. Each counted against GitHub's hour, so every
//! sweep reached its own hourly cap every hour while nothing it read had
//! changed.
//!
//! So a read made for a run's own steps or for a sweep (anything nobody is
//! waiting on: `common::github_budget::Priority::Run` and `Background`) is
//! also kept here, with its validator and body, for every process:
//!
//! - **A process that doesn't hold a read asks here first**, then asks
//!   GitHub conditionally with the validator found. GitHub answers 304 when
//!   nothing changed (not counted against the hour) and the caller reads the
//!   body kept here. A changed read comes back whole and replaces it.
//! - **Nothing is ever served without asking GitHub**, except a read that
//!   can't change (`github_cache::immutable`), so a read is never stale.
//! - **Kept per installation, URL and media type** under a digest of the
//!   key, compressed, for [`KEEP_SECS`]. A body too large to keep here is
//!   kept only in the process, as before.
//!
//! Work a person waits on (a review, a chat) reads only the process's own,
//! so a lookup here never adds to their wait.

#[cfg(test)]
use std::collections::HashMap;
use std::future::Future;
use std::io::{Read, Write};
use std::pin::Pin;
#[cfg(test)]
use std::sync::Mutex;
use std::sync::{Arc, LazyLock, RwLock};

use aws_sdk_dynamodb::primitives::Blob;
use aws_sdk_dynamodb::types::AttributeValue;

use super::github_cache::Kept;

/// How long a kept read stays (seconds): long enough for every sweep cycle
/// of a quiet week to ask conditionally.
pub const KEEP_SECS: u64 = 7 * 24 * 3600;

/// The largest compressed body kept here (a DynamoDB item holds 400 KB).
pub const MAX_STORED_BYTES: usize = 300 * 1024;

type Fut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Where the shared reads are kept.
pub trait SharedReads: Send + Sync {
    fn get<'a>(&'a self, installation_id: u64, key: &'a str) -> Fut<'a, Option<Kept>>;
    fn put<'a>(&'a self, installation_id: u64, key: &'a str, kept: &'a Kept) -> Fut<'a, ()>;
}

static STORE: LazyLock<RwLock<Option<Arc<dyn SharedReads>>>> = LazyLock::new(|| RwLock::new(None));

/// Sets where the shared reads are kept (the worker's start).
pub fn set_store(store: Arc<dyn SharedReads>) {
    if let Ok(mut s) = STORE.write() {
        *s = Some(store);
    }
}

fn store() -> Option<Arc<dyn SharedReads>> {
    let set = STORE.read().ok().and_then(|s| s.clone());
    #[cfg(test)]
    if set.is_none() {
        return Some(MEMORY.clone());
    }
    set
}

/// Whether the current task's reads are kept for every process: work
/// nobody is waiting on.
pub fn shares(caller: &str) -> bool {
    !matches!(
        common::github_budget::priority(caller),
        common::github_budget::Priority::Foreground
    )
}

/// The read another process kept under `key`, when there is one.
pub async fn get(installation_id: u64, key: &str) -> Option<Kept> {
    store()?.get(installation_id, key).await
}

/// Keeps a read for every process. Best effort.
pub async fn put(installation_id: u64, key: &str, kept: &Kept) {
    if let Some(s) = store() {
        s.put(installation_id, key, kept).await;
    }
}

/// The record's sort key: a digest of the read's key (a URL can be longer
/// than a key may be).
pub fn period(key: &str) -> String {
    format!("READ#{}", &common::sha256_hex(&[key])[..32])
}

/// The record's partition: the installation's reads.
pub fn partition(installation_id: u64) -> String {
    format!("GHREAD#{installation_id}")
}

/// A kept read as stored: the validator, the headers and the compressed
/// body. None when it is too large to keep here.
pub fn pack(kept: &Kept) -> Option<(String, String, Vec<u8>)> {
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    gz.write_all(&kept.body).ok()?;
    let body = gz.finish().ok()?;
    if body.len() > MAX_STORED_BYTES {
        return None;
    }
    let headers = serde_json::to_string(&kept.headers).ok()?;
    Some((kept.etag.clone(), headers, body))
}

/// A stored read back as it was kept.
pub fn unpack(etag: &str, headers: &str, body: &[u8]) -> Option<Kept> {
    let mut out = Vec::new();
    flate2::read::GzDecoder::new(body)
        .read_to_end(&mut out)
        .ok()?;
    Some(Kept {
        etag: etag.to_string(),
        headers: serde_json::from_str(headers).ok()?,
        body: out,
    })
}

/// The shared reads on the analytics table.
pub struct DynamoReads {
    pub dynamo: aws_sdk_dynamodb::Client,
    pub table: String,
}

impl SharedReads for DynamoReads {
    fn get<'a>(&'a self, installation_id: u64, key: &'a str) -> Fut<'a, Option<Kept>> {
        Box::pin(async move {
            if self.table.is_empty() {
                return None;
            }
            let item = self
                .dynamo
                .get_item()
                .table_name(&self.table)
                .key("team_id", AttributeValue::S(partition(installation_id)))
                .key("period", AttributeValue::S(period(key)))
                .send()
                .await
                .ok()?
                .item?;
            let s = |k: &str| item.get(k).and_then(|v| v.as_s().ok()).cloned();
            // The digest names the key; the key itself says it is this read.
            if s("key").as_deref() != Some(key) {
                return None;
            }
            let body = item.get("body")?.as_b().ok()?.as_ref().to_vec();
            unpack(&s("etag")?, &s("headers")?, &body)
        })
    }

    fn put<'a>(&'a self, installation_id: u64, key: &'a str, kept: &'a Kept) -> Fut<'a, ()> {
        Box::pin(async move {
            let Some((etag, headers, body)) = pack(kept).filter(|_| !self.table.is_empty()) else {
                return;
            };
            let now = chrono::Utc::now().timestamp().max(0) as u64;
            let res = self
                .dynamo
                .put_item()
                .table_name(&self.table)
                .item("team_id", AttributeValue::S(partition(installation_id)))
                .item("period", AttributeValue::S(period(key)))
                .item("key", AttributeValue::S(key.to_string()))
                .item("etag", AttributeValue::S(etag))
                .item("headers", AttributeValue::S(headers))
                .item("body", AttributeValue::B(Blob::new(body)))
                .item(
                    "expires_at",
                    AttributeValue::N((now + KEEP_SECS).to_string()),
                )
                .send()
                .await;
            if let Err(e) = res {
                tracing::debug!(error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "Could not keep a GitHub read for the other workers");
            }
        })
    }
}

/// A stored read: its validator, headers and compressed body.
#[cfg(test)]
type Packed = (String, String, Vec<u8>);

/// Shared reads in memory: what tests stand in for the table with.
#[cfg(test)]
#[derive(Default)]
pub struct MemoryReads {
    reads: Mutex<HashMap<(u64, String), Packed>>,
}

#[cfg(test)]
impl SharedReads for MemoryReads {
    fn get<'a>(&'a self, installation_id: u64, key: &'a str) -> Fut<'a, Option<Kept>> {
        Box::pin(async move {
            let (etag, headers, body) = self
                .reads
                .lock()
                .ok()?
                .get(&(installation_id, key.to_string()))?
                .clone();
            unpack(&etag, &headers, &body)
        })
    }

    fn put<'a>(&'a self, installation_id: u64, key: &'a str, kept: &'a Kept) -> Fut<'a, ()> {
        Box::pin(async move {
            if let (Some(packed), Ok(mut r)) = (pack(kept), self.reads.lock()) {
                r.insert((installation_id, key.to_string()), packed);
            }
        })
    }
}

#[cfg(test)]
static MEMORY: LazyLock<Arc<MemoryReads>> = LazyLock::new(|| Arc::new(MemoryReads::default()));

#[cfg(test)]
mod tests {
    use super::*;

    fn kept(body: &[u8]) -> Kept {
        Kept {
            etag: "W/\"abc\"".into(),
            headers: vec![
                ("content-type".into(), "application/json".into()),
                ("link".into(), "<https://x/?page=2>; rel=\"next\"".into()),
            ],
            body: body.to_vec(),
        }
    }

    #[test]
    fn a_read_is_stored_compressed_and_comes_back_as_it_was() {
        let k = kept(&br#"{"state":"open"}"#.repeat(200));
        let (etag, headers, body) = pack(&k).unwrap();
        assert!(body.len() < k.body.len() / 10, "compressed");
        assert_eq!(unpack(&etag, &headers, &body).unwrap(), k);
        // A body too large for one record is kept only in its process.
        let mut noise = Vec::with_capacity(MAX_STORED_BYTES * 2);
        let mut x: u32 = 7;
        for _ in 0..MAX_STORED_BYTES * 2 {
            x = x.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            noise.push((x >> 16) as u8);
        }
        assert!(pack(&kept(&noise)).is_none());
    }

    #[test]
    fn a_record_is_named_by_installation_and_a_digest_of_the_read() {
        let a = super::super::github_cache::key(1, "https://api.github.com/repos/o/r/pulls/7", "");
        let b = super::super::github_cache::key(1, "https://api.github.com/repos/o/r/pulls/8", "");
        assert_ne!(period(&a), period(&b));
        assert_eq!(period(&a), period(&a));
        assert_eq!(period(&a).len(), "READ#".len() + 32);
        assert_eq!(partition(7), "GHREAD#7");
    }

    #[test]
    fn only_work_nobody_waits_on_shares_its_reads() {
        use common::github_budget::caller as who;
        for c in [
            who::SWEEP_REVIEW,
            who::SWEEP_PR_WATCH,
            who::RUN,
            who::CI,
            who::MERGE,
        ] {
            assert!(shares(c), "{c}");
        }
        for c in [who::REVIEW, who::CHAT, who::FIX_ROUND, who::MCP] {
            assert!(!shares(c), "{c}");
        }
    }

    #[tokio::test]
    async fn the_memory_store_keeps_by_installation() {
        let m = MemoryReads::default();
        let k = kept(b"{}");
        m.put(1, "k", &k).await;
        assert_eq!(m.get(1, "k").await, Some(k));
        assert_eq!(m.get(2, "k").await, None);
    }
}
