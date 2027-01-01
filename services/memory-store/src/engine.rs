//! Opening a store's files with one of the two engines, and packing them.

use crate::carry::{checksum, List};
use flate2::{read::GzDecoder, write::GzEncoder, Compression};
use mentedb::MenteDb;
use mentedb_core::MemoryNode;
use std::path::Path;

/// Most learnings looked for by their own vector when a store is moved.
const SAMPLE: usize = 200;

pub(crate) type Res<T> = Result<T, String>;

fn text(e: impl std::fmt::Display) -> String {
    e.to_string()
}

/// How team memory opens a store, everywhere.
///
/// The engine is given no embedder: whoever stores a learning brings its
/// vector. An embedder would be called from inside the engine, where the
/// worker can't wait for a model without stopping the whole process.
/// `passages` (a vector for each part of a long text, made by the engine) and
/// `calibration` need one, so both are off.
///
/// Freshness stays out of the recall score (`decay_on_recall`): it adds up to
/// 0.3 for a learning stored lately, so new learnings on anything went ahead
/// of the old one that answers the task. Age only orders learnings about the
/// same subject (`common::memory_meta::newer_first`).
fn config() -> mentedb::CognitiveConfig {
    mentedb::CognitiveConfig {
        calibration_enabled: false,
        decay_on_recall: false,
        passages: mentedb::PassageConfig {
            max: 0,
            ..Default::default()
        },
        ..Default::default()
    }
}

pub fn open(dir: &Path) -> mentedb_core::error::MenteResult<MenteDb> {
    MenteDb::open_with_config(dir, config())
}

/// The same store, taking each learning exactly as given: none is skipped as
/// a repeat, and storing one changes no other.
pub(crate) fn open_exact(dir: &Path) -> Res<MenteDb> {
    let c = mentedb::CognitiveConfig {
        write_inference: false,
        memory_dedup: false,
        always_dedup: false,
        ..config()
    };
    MenteDb::open_with_config(dir, c).map_err(text)
}

/// The engine that writes the old copy.
pub(crate) fn open_v1(dir: &Path) -> Res<mentedb_v1::MenteDb> {
    let c = mentedb_v1::CognitiveConfig {
        calibration_enabled: false,
        decay_on_recall: false,
        write_inference: false,
        memory_dedup: false,
        always_dedup: false,
        ..Default::default()
    };
    mentedb_v1::MenteDb::open_with_config(dir, c).map_err(text)
}

pub fn sum(n: &MemoryNode) -> String {
    let kind = format!("{:?}", n.memory_type);
    checksum(
        &n.content,
        &n.tags,
        &kind,
        n.created_at,
        n.valid_until,
        &n.embedding,
    )
}

pub(crate) fn sum_v1(n: &mentedb_core_v1::MemoryNode) -> String {
    let kind = format!("{:?}", n.memory_type);
    checksum(
        &n.content,
        &n.tags,
        &kind,
        n.created_at,
        n.valid_until,
        &n.embedding,
    )
}

pub fn list(db: &MenteDb) -> Res<List> {
    db.memory_ids()
        .into_iter()
        .map(|id| Ok((id.to_string(), sum(&db.get_memory(id).map_err(text)?))))
        .collect()
}

pub(crate) fn list_v1(db: &mentedb_v1::MenteDb) -> Res<List> {
    db.memory_ids()
        .into_iter()
        .map(|id| Ok((id.to_string(), sum_v1(&db.get_memory(id).map_err(text)?))))
        .collect()
}

/// What searches find of a store.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct Found {
    /// Learnings a search with their own vector returns among five.
    pub near: usize,
    /// The same among [`FAR`]: whether the index has them at all, however
    /// many others are worded like them.
    pub far: usize,
    /// Learnings looked for: at most [`SAMPLE`], spread over all.
    pub of: usize,
}

const FAR: usize = 100;

macro_rules! found {
    ($db:expr, $of:expr, $id:ty) => {{
        let step = $of.len().div_ceil(SAMPLE).max(1);
        let now = chrono::Utc::now().timestamp_micros() as u64;
        let mut found = Found::default();
        for id in $of.keys().step_by(step) {
            let id: $id = id.parse().map_err(text)?;
            let n = $db.get_memory(id).map_err(text)?;
            if n.embedding.is_empty() || n.valid_until.is_some() {
                continue;
            }
            let among = |k: usize| -> Res<bool> {
                let hits = $db.recall_hybrid_at(&n.embedding, None, k, now, None, None, None);
                Ok(hits.map_err(text)?.iter().any(|h| h.0 == id))
            };
            found.of += 1;
            if among(5)? {
                found.near += 1;
                found.far += 1;
            } else if among(FAR)? {
                found.far += 1;
            }
        }
        found
    }};
}

/// The learnings the old engine reads in its files. One it can't read is an
/// error.
pub(crate) fn read_v1(dir: &Path) -> Res<List> {
    let db = open_v1(dir)?;
    let l = list_v1(&db)?;
    db.close().map_err(text)?;
    Ok(l)
}

/// What the old engine reads in a store: its learnings, and how many of a
/// sample it finds.
pub(crate) fn look_v1(dir: &Path) -> Res<(List, Found)> {
    let db = open_v1(dir)?;
    let l = list_v1(&db)?;
    let f = found!(db, l, mentedb_core_v1::types::MemoryId);
    db.close().map_err(text)?;
    Ok((l, f))
}

pub(crate) fn look(dir: &Path) -> Res<(List, Found)> {
    let db = open(dir).map_err(text)?;
    let l = list(&db)?;
    let f = found!(db, l, mentedb_core::types::MemoryId);
    db.close().map_err(text)?;
    Ok((l, f))
}

/// Turns the old engine's files in `dir` into this engine's. The search
/// index is made again from the learnings, as the old engine's could have
/// lost some of them.
pub(crate) fn convert(dir: &Path) -> Res<()> {
    let index = dir.join("indexes");
    if index.exists() {
        std::fs::remove_dir_all(index).map_err(text)?;
    }
    let db = open(dir).map_err(text)?;
    db.close().map_err(text)?;
    drop_old_files(dir)
}

/// The engine keeps the files it converted, with `.v1` at the end. They are
/// no copy to go back to, so they are not kept.
fn drop_old_files(dir: &Path) -> Res<()> {
    for e in std::fs::read_dir(dir).map_err(text)? {
        let p = e.map_err(text)?.path();
        if p.extension().is_some_and(|x| x == "v1") {
            std::fs::remove_file(p).map_err(text)?;
        }
    }
    Ok(())
}

pub(crate) fn empty_dir(dir: &Path) -> Res<()> {
    if dir.exists() {
        std::fs::remove_dir_all(dir).map_err(text)?;
    }
    std::fs::create_dir_all(dir).map_err(text)
}

pub(crate) fn unpack(body: &[u8], dir: &Path) -> Res<()> {
    empty_dir(dir)?;
    tar::Archive::new(GzDecoder::new(body))
        .unpack(dir)
        .map_err(text)
}

pub(crate) fn pack(dir: &Path) -> Res<Vec<u8>> {
    let mut tar = tar::Builder::new(GzEncoder::new(Vec::new(), Compression::fast()));
    tar.append_dir_all(".", dir).map_err(text)?;
    tar.into_inner().map_err(text)?.finish().map_err(text)
}
