//! Team memory moving out of an older release's file, with real stores of
//! both engines and the AWS stand-in. Every learning here is invented.

use super::moving;
use super::s3_sync;
use crate::fake_aws::{self, Store as Aws};
use common::memory_move::{self, Tries, AGAIN_SECS, MAX_TRIES};
use common::messages::MemoryMoveMessage;
use memory_store::{open_files, Place, Store, Trouble};
use mentedb_core::memory::{MemoryNode, MemoryType};
use mentedb_core::types::AgentId;
use mentedb_core_v1::MemoryNode as OldNode;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

const DAY: i64 = 24 * 3600;

struct World {
    /// Checks, when it is dropped, that everything asked of it was understood.
    _fake: fake_aws::Fake,
    aws: Arc<Aws>,
    state: crate::WorkerState,
    repo: String,
    n: std::cell::Cell<usize>,
}

/// Removes a test's folder when it ends, however it ends.
struct Dir(PathBuf);
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn scratch(what: &str) -> Dir {
    let id = uuid::Uuid::new_v4();
    Dir(std::env::temp_dir().join(format!("coderhelm-move-{what}-{id}")))
}

async fn world() -> World {
    let fake = fake_aws::start().await;
    // A repository of its own: the job works in /tmp by its name.
    World {
        state: crate::fake_aws_state::state(&fake.url),
        aws: fake.store.clone(),
        _fake: fake,
        repo: format!("r{}", uuid::Uuid::new_v4().simple()),
        n: Default::default(),
    }
}

impl World {
    fn place(&self) -> Place {
        s3_sync::place(&self.state, "t1", "acme", &self.repo)
    }

    /// What the bucket holds under a key.
    fn file(&self, key: &str) -> Option<Vec<u8>> {
        self.aws.object("bucket", key).map(|o| o.body)
    }

    /// Does what a server on the older release does: its own engine on its
    /// own file, saved whatever is there.
    fn old_server<T>(&self, f: impl FnOnce(&mentedb_v1::MenteDb) -> T) -> T {
        self.old_server_with(Default::default(), f)
    }

    fn old_server_with<T>(
        &self,
        config: mentedb_v1::CognitiveConfig,
        f: impl FnOnce(&mentedb_v1::MenteDb) -> T,
    ) -> T {
        let dir = scratch("old");
        std::fs::create_dir_all(&dir.0).unwrap();
        let key = self.place().old_key();
        if let Some(b) = self.file(&key) {
            tar::Archive::new(flate2::read::GzDecoder::new(b.as_slice()))
                .unpack(&dir.0)
                .unwrap();
        }
        let c = mentedb_v1::CognitiveConfig {
            calibration_enabled: false,
            decay_on_recall: false,
            ..config
        };
        let db = mentedb_v1::MenteDb::open_with_config(&dir.0, c).unwrap();
        let out = f(&db);
        db.flush().unwrap();
        db.close().unwrap();
        drop(db);
        let gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        let mut tar = tar::Builder::new(gz);
        tar.append_dir_all(".", &dir.0).unwrap();
        let body = tar.into_inner().unwrap().finish().unwrap();
        self.aws.put_object("bucket", &key, body);
        out
    }

    /// Runs `f` on the store as a run on this release does, and saves it.
    async fn new_server(&self, f: impl FnOnce(&Store)) -> Result<(), Trouble> {
        let dir = scratch("new");
        let s = self.place().open(&dir.0).await?;
        f(&s);
        s.save().await
    }

    async fn settle(&self) -> Result<memory_store::Settled, Trouble> {
        let dir = scratch("settle");
        self.place().settle(&dir.0, Instant::now()).await
    }

    /// The job the maintenance tick sends.
    async fn job(&self) {
        let msg = MemoryMoveMessage {
            team_id: "t1".into(),
            repo_owner: "acme".into(),
            repo_name: self.repo.clone(),
        };
        moving::run(&self.state, &msg).await;
    }

    async fn tries(&self) -> Tries {
        let repo = ("t1", "acme", self.repo.as_str());
        memory_move::tries(&self.state.dynamo, "settings", repo).await
    }

    /// Lets `secs` go by since the last try.
    async fn wait(&self, secs: i64) {
        let mut t = self.tries().await;
        t.last -= secs;
        let repo = ("t1", "acme", self.repo.as_str());
        assert!(memory_move::keep(&self.state.dynamo, "settings", repo, t).await);
    }

    /// The learnings this release reads: text and tags by id.
    async fn learnings(&self) -> BTreeMap<String, (String, Vec<String>)> {
        let dir = scratch("read");
        let Some(db) = self.place().read(&dir.0).await.unwrap() else {
            return BTreeMap::new();
        };
        let all = db.memory_ids().into_iter().map(|id| {
            let n = db.get_memory(id).unwrap();
            (id.to_string(), (n.content, n.tags))
        });
        let all = all.collect();
        db.close().unwrap();
        all
    }

    /// The same, as the older release reads its file.
    fn old_learnings(&self) -> BTreeMap<String, String> {
        self.old_server(|db| {
            db.memory_ids()
                .into_iter()
                .map(|id| (id.to_string(), db.get_memory(id).unwrap().content))
                .collect()
        })
    }

    fn vector(&self) -> Vec<f32> {
        self.n.set(self.n.get() + 1);
        vector(self.n.get())
    }
}

/// A direction of its own for each number.
fn vector(i: usize) -> Vec<f32> {
    let mut x = (i as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let v: Vec<f32> = (0..64)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 40) as f32 / (1u64 << 24) as f32 - 0.5
        })
        .collect();
    unit(v)
}

fn unit(v: Vec<f32>) -> Vec<f32> {
    let n = v.iter().map(|x| x * x).sum::<f32>().sqrt();
    v.into_iter().map(|x| x / n).collect()
}

fn old_node(text: &str, v: Vec<f32>) -> OldNode {
    let mut n = OldNode::new(
        mentedb_core_v1::types::AgentId::nil(),
        mentedb_core_v1::memory::MemoryType::Procedural,
        text.into(),
        v,
    );
    n.tags = vec!["topic:procedure".into(), "source:run".into()];
    n
}

fn node(text: &str, v: Vec<f32>) -> MemoryNode {
    let mut n = MemoryNode::new(AgentId::nil(), MemoryType::Procedural, text.into(), v);
    n.tags = vec!["topic:procedure".into(), "source:run".into()];
    n
}

/// Stores learnings on an old server; returns their ids.
fn teach(w: &World, texts: &[&str]) -> Vec<String> {
    let vs: Vec<_> = texts.iter().map(|_| w.vector()).collect();
    w.old_server(|db| {
        texts
            .iter()
            .zip(vs)
            .map(|(t, v)| {
                let n = old_node(t, v);
                let id = n.id.to_string();
                db.store(n).unwrap();
                id
            })
            .collect()
    })
}

fn old_edit(w: &World, id: &str, text: &str) {
    w.old_server(|db| {
        let id = id.parse().unwrap();
        let mut n = db.get_memory(id).unwrap();
        n.content = text.into();
        db.forget(id).unwrap();
        db.store(n).unwrap();
    });
}

fn old_delete(w: &World, id: &str) {
    w.old_server(|db| db.forget(id.parse().unwrap()).unwrap());
}

fn edit(s: &Store, id: &str, text: &str) {
    let id = id.parse().unwrap();
    let mut n = s.db.get_memory(id).unwrap();
    n.content = text.into();
    s.db.forget(id).unwrap();
    s.db.store(n).unwrap();
}

fn now() -> u64 {
    chrono::Utc::now().timestamp_micros() as u64
}

/// A store the older engine made, of 300 learnings with a vector and three
/// without one. Four in ten are on one subject: that engine loses its way to
/// some of them.
async fn crowded() -> World {
    let w = world().await;
    let base = vector(9_999);
    w.old_server(|db| {
        for i in 0..300 {
            let of = if i % 10 < 4 { 0 } else { i % 12 + 1 };
            let (s, x) = (vector(5_000 + of), vector(i));
            let v = (0..64).map(|k| base[k] * 0.4 + s[k] * 0.7 + x[k] * 0.6);
            db.store(old_node(
                &format!("Learning word{i}q on part {of}."),
                unit(v.collect()),
            ))
            .unwrap();
        }
        // Without a vector, only words find it.
        for i in 0..3 {
            db.store(old_node(
                &format!("Kept without a vector: plain{i}z."),
                vec![],
            ))
            .unwrap();
        }
    });
    w
}

#[tokio::test]
async fn a_damaged_store_is_whole_again() {
    // The older engine draws the level of each learning in its index at
    // random, so now and then it finds them all and nothing is damaged.
    let mut whole = Vec::new();
    let (w, old_file, before) = loop {
        let w = crowded().await;
        let old_file = w.file(&w.place().old_key());
        let before = w.old_learnings();
        assert_eq!(before.len(), 303);
        // Reading as the old server saves it again: put back what was there.
        w.aws
            .put_object("bucket", &w.place().old_key(), old_file.clone().unwrap());

        let done = w.settle().await.unwrap();
        assert_eq!((done.what, done.learnings), ("moved", 303));
        let (was, is, of) = done.findable;
        assert_eq!(is, of, "every learning is found again");
        if was < of {
            break (w, old_file, before);
        }
        whole.push((was, of));
        assert!(
            whole.len() < 20,
            "the older engine finds them all, nothing tested: {whole:?}"
        );
    };

    assert_eq!(w.file(&w.place().old_key()), old_file, "the old file stays");
    let after = w.learnings().await;
    assert_eq!(after.len(), 303);
    assert!(before.iter().all(|(id, text)| after[id].0 == *text));
    let dir = scratch("open");
    let s = w.place().open(&dir.0).await.unwrap();
    for i in 0..3 {
        let word = format!("plain{i}z");
        let hits =
            s.db.recall_hybrid_at(&vector(1), Some(&word), 5, now(), None, None, None)
                .unwrap();
        let found = |h: &(_, f32)| s.db.get_memory(h.0).unwrap().content.contains(&word);
        assert!(hits.iter().any(found), "{word}");
    }
    let names = std::fs::read_dir(&dir.0).unwrap();
    for n in names {
        let n = n.unwrap().file_name().into_string().unwrap();
        assert!(!n.ends_with(".v1"), "{n} was saved too");
    }
}

/// A store written by engine 0.24.4 (see the parent module's test).
#[tokio::test]
async fn a_store_from_a_much_older_release_moves_too() {
    let w = world().await;
    let snapshot = include_bytes!("testdata/snapshot-mentedb-0.24.4.tar.gz").to_vec();
    w.aws.put_object("bucket", &w.place().old_key(), snapshot);
    let done = w.settle().await.unwrap();
    assert_eq!((done.what, done.learnings), ("moved", 23));
    assert_eq!(w.learnings().await.len(), 23);
}

#[tokio::test]
async fn a_run_that_needs_a_store_moves_it_and_saves_to_the_new_file() {
    let w = world().await;
    teach(&w, &["Run make lint before pushing."]);
    let old = w.file(&w.place().old_key());
    let (dir, repo) = (scratch("run"), ("t1", "acme", w.repo.as_str()));
    let s = moving::open(&w.state, &w.place(), repo, &dir.0, Instant::now())
        .await
        .unwrap();
    s.db.store(node("Use tabs in the Makefile.", w.vector()))
        .unwrap();
    s.save().await.unwrap();
    assert_eq!(w.learnings().await.len(), 2);
    assert_eq!(w.file(&w.place().old_key()), old);
}

#[tokio::test]
async fn a_store_that_cannot_be_moved_stays_as_it_was_and_is_told_once() {
    let w = world().await;
    let ids = teach(&w, &["Run make lint before pushing."]);
    let old = w.file(&w.place().old_key());
    w.aws.fail_puts(Some("memory-v2.tar.gz"));
    let alerts = || {
        w.aws
            .rows("settings")
            .iter()
            .filter(|r| r["kind"] == "memory_move")
            .count()
    };
    for i in 1..=MAX_TRIES + 2 {
        w.job().await;
        assert_eq!(w.file(&w.place().key()), None);
        assert_eq!(w.file(&w.place().old_key()), old);
        assert_eq!(alerts(), (i >= MAX_TRIES) as usize, "after try {i}");
    }
    // Runs still read it; what they add is not saved anywhere.
    let (dir, repo) = (scratch("run"), ("t1", "acme", w.repo.as_str()));
    let s = moving::open(&w.state, &w.place(), repo, &dir.0, Instant::now())
        .await
        .unwrap();
    assert!(s.db.get_memory(ids[0].parse().unwrap()).is_ok());
    w.aws.fail_puts(None);
    assert!(matches!(s.save().await, Err(Trouble::Behind)));
    assert_eq!(w.file(&w.place().key()), None);
}

#[tokio::test]
async fn a_store_that_had_its_tries_is_tried_again_each_day() {
    let w = world().await;
    teach(&w, &["Run make lint before pushing."]);
    w.aws.fail_puts(Some("memory-v2.tar.gz"));
    for _ in 0..MAX_TRIES {
        w.job().await;
    }
    w.aws.fail_puts(None);
    w.wait(AGAIN_SECS - 60).await;
    w.job().await;
    assert_eq!(w.file(&w.place().key()), None, "not a day yet");
    // A day after, and what the run learns is kept from then on.
    w.wait(60).await;
    let (dir, repo) = (scratch("run"), ("t1", "acme", w.repo.as_str()));
    let s = moving::open(&w.state, &w.place(), repo, &dir.0, Instant::now())
        .await
        .unwrap();
    s.db.store(node("Use tabs in the Makefile.", w.vector()))
        .unwrap();
    s.save().await.unwrap();
    assert_eq!(w.learnings().await.len(), 2);
    assert_eq!(w.tries().await, Tries::default());
}

#[tokio::test]
async fn a_short_fault_of_the_bucket_and_a_count_past_its_time_are_no_tries() {
    let w = world().await;
    teach(&w, &["Run make lint before pushing."]);
    w.aws.slow_down_puts("memory-v2.tar.gz");
    for _ in 0..=MAX_TRIES {
        w.job().await;
        assert_eq!(w.tries().await.count, 0);
    }
    w.aws.fail_puts(None);
    // DynamoDB deletes a row some time after its `ttl`, not at once.
    w.aws.put(
        "settings",
        &[
            ("pk", serde_json::json!("t1")),
            (
                "sk",
                serde_json::json!(format!("MEMORYMOVE#tries#acme/{}", w.repo)),
            ),
            ("tries", serde_json::json!(MAX_TRIES)),
            (
                "tried_at",
                serde_json::json!(chrono::Utc::now().timestamp()),
            ),
            ("ttl", serde_json::json!(1)),
        ],
    );
    w.job().await;
    assert!(w.file(&w.place().key()).is_some());
}

/// Of learnings that differ only in their last word, this engine puts every
/// newer one ahead of an older one before it cuts to five, however near the
/// vectors are. So of eight, the three oldest are never among the five for
/// their own vector. That is no reason to keep a whole store from being moved.
#[tokio::test]
async fn a_small_store_with_many_alike_is_moved() {
    let w = world().await;
    let base = vector(9_999);
    let names = [
        "heron", "osprey", "plover", "curlew", "dunlin", "godwit", "avocet", "bittern",
    ];
    // All are kept as they come, none taken for a new value of another.
    let config = mentedb_v1::CognitiveConfig {
        write_inference: false,
        memory_dedup: false,
        ..Default::default()
    };
    w.old_server_with(config, |db| {
        for (i, name) in names.iter().enumerate() {
            let x = vector(i);
            let v = (0..64).map(|k| base[k] + x[k] * 0.05).collect();
            let text = format!("The staging database is called {name}.");
            let mut n = old_node(&text, unit(v));
            n.created_at = now() - (names.len() - i) as u64 * 60_000_000;
            db.store(n).unwrap();
        }
    });
    assert_eq!(w.old_learnings().len(), 8);
    let done = w.settle().await.unwrap();
    assert_eq!((done.what, done.learnings), ("moved", 8));
    assert_eq!(done.findable, (8, 5, 8), "before, after, looked for");
    assert_eq!(w.learnings().await.len(), 8);
}

/// This engine leaves out what it can't read when it converts a file. A
/// learning left out must not count as one somebody deleted.
#[tokio::test]
async fn a_learning_the_old_file_can_no_longer_read_is_not_deleted_here() {
    let w = world().await;
    let ids = teach(&w, &["Goes bad.", "Stays."]);
    w.settle().await.unwrap();
    teach(&w, &["Learned on the old one."]);
    let dir = scratch("damage");
    let key = w.place().old_key();
    tar::Archive::new(flate2::read::GzDecoder::new(&w.file(&key).unwrap()[..]))
        .unpack(&dir.0)
        .unwrap();
    let pages = dir.0.join("pages.db");
    let mut b = std::fs::read(&pages).unwrap();
    let text = b"Goes bad.";
    let at: Vec<usize> = (0..b.len() - text.len())
        .filter(|&i| b[i..].starts_with(text))
        .collect();
    assert!(!at.is_empty());
    for i in at {
        b[i] ^= 0xff;
    }
    std::fs::write(&pages, b).unwrap();
    let gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    let mut tar = tar::Builder::new(gz);
    tar.append_dir_all(".", &dir.0).unwrap();
    let body = tar.into_inner().unwrap().finish().unwrap();
    w.aws.put_object("bucket", &key, body);

    let was = w.file(&w.place().key());
    let e = w.settle().await.unwrap_err();
    assert!(matches!(e, Trouble::Failed(_)) && !e.passes(), "{e}");
    assert_eq!(w.file(&w.place().key()), was);
    assert!(w.learnings().await.contains_key(&ids[0]));
}

#[tokio::test]
async fn a_file_that_does_not_open_is_left_alone() {
    let w = world().await;
    w.aws
        .put_object("bucket", &w.place().old_key(), b"not a store".to_vec());
    assert!(matches!(w.settle().await, Err(Trouble::Failed(_))));
    assert_eq!(w.file(&w.place().key()), None);
}

#[tokio::test]
async fn a_move_stopped_at_any_moment_leaves_the_old_file_or_a_whole_new_one() {
    let w = world().await;
    let texts: Vec<String> = (0..40).map(|i| format!("Invented rule {i}.")).collect();
    let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
    teach(&w, &texts);
    let old = w.file(&w.place().old_key());
    // Each call to the bucket takes 20 ms, so the stops fall between steps.
    w.aws.hold_calls(20);
    let mut kept = vec![];
    for ms in [0, 10, 30, 50, 70, 90, 120, 160, 220, 300, 450, 700] {
        let dir = scratch("stopped");
        let stop = std::time::Duration::from_millis(ms);
        let place = w.place();
        let _ = tokio::time::timeout(stop, place.settle(&dir.0, Instant::now())).await;
        kept.push(dir);
        assert_eq!(w.file(&w.place().old_key()), old, "stopped at {ms} ms");
        assert_eq!(w.learnings().await.len(), 40, "stopped at {ms} ms");
    }
    let _ = w.settle().await;
    assert!(w.file(&w.place().key()).is_some());
    assert_eq!(w.learnings().await.len(), 40);
    // The work of a stopped one goes on in its own folder: let it end.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
}

#[tokio::test]
async fn two_workers_at_once_move_a_store_once() {
    let w = world().await;
    teach(&w, &["Run make lint before pushing."]);
    // With the lock: the second finds it held and leaves.
    let held = super::lock::acquire_lock(&w.state.dynamo, "main", "t1", "acme", &w.repo).await;
    let held = held.unwrap().unwrap();
    w.job().await;
    assert_eq!(w.file(&w.place().key()), None);
    super::lock::release_lock(&w.state.dynamo, "main", "t1", "acme", &w.repo, Some(&held)).await;
    // Even if the lock ran out under one: only one save is taken.
    let (a, b) = tokio::join!(w.settle(), w.settle());
    let saved =
        |r: &Result<memory_store::Settled, Trouble>| r.as_ref().is_ok_and(|d| d.what == "moved");
    assert_eq!(saved(&a) as u8 + saved(&b) as u8, 1, "{a:?} {b:?}");
    let file = w.file(&w.place().key());
    w.job().await;
    assert_eq!(w.file(&w.place().key()), file, "nothing left to do");
    assert_eq!(w.learnings().await.len(), 1);
}

#[tokio::test]
async fn a_late_save_is_refused() {
    let w = world().await;
    let (a, b) = (scratch("late"), scratch("newer"));
    // Two runs on a repository with nothing yet, one after its lock ran out.
    let late = w.place().open(&a.0).await.unwrap();
    let newer = w.place().open(&b.0).await.unwrap();
    late.db.store(node("Late.", vector(1))).unwrap();
    newer.db.store(node("Newer.", vector(2))).unwrap();
    newer.save().await.unwrap();
    assert!(matches!(late.save().await, Err(Trouble::Changed)));
    // And on one with learnings.
    let late = w.place().open(&a.0).await.unwrap();
    w.new_server(|s| s.db.store(node("Third.", vector(3))).unwrap())
        .await
        .unwrap();
    late.db.store(node("Late.", vector(1))).unwrap();
    assert!(matches!(late.save().await, Err(Trouble::Changed)));
    let mut texts: Vec<_> = w.learnings().await.into_values().map(|l| l.0).collect();
    texts.sort();
    assert_eq!(texts, ["Newer.", "Third."]);
}

/// Each row of the table in `memory_store::carry`, with both engines.
#[tokio::test]
async fn what_an_old_server_changes_is_taken_over_once() {
    let w = world().await;
    let ids = teach(
        &w,
        &[
            "Same on both.",
            "Edited on the old one.",
            "Edited on both.",
            "Deleted on the old one.",
            "Deleted on the new one.",
        ],
    );
    let [same, edited, both, gone_old, gone_new] = &ids[..] else {
        unreachable!()
    };
    w.settle().await.unwrap();
    let added_here = node("Learned on the new one.", w.vector());
    let here = added_here.id.to_string();
    w.new_server(|s| {
        edit(s, both, "Edited on the new one.");
        s.db.forget(gone_new.parse().unwrap()).unwrap();
        s.db.store(added_here).unwrap();
    })
    .await
    .unwrap();

    old_edit(&w, edited, "Changed by the old one.");
    old_edit(&w, both, "Changed by the old one too.");
    old_delete(&w, gone_old);
    let there = teach(&w, &["Learned on the old one."]).remove(0);

    // Not opened for changing until that is taken over.
    let dir = scratch("open");
    assert!(matches!(w.place().open(&dir.0).await, Err(Trouble::Behind)));

    // The first try does the work and can't save it; the second does it all
    // again.
    w.aws.fail_puts(Some("memory-v2.tar.gz"));
    assert!(w.settle().await.is_err());
    w.aws.fail_puts(None);
    let done = w.settle().await.unwrap();
    assert_eq!(done.what, "carried");
    assert_eq!((done.added, done.taken, done.removed), (1, 1, 1));

    let want = BTreeMap::from([
        (same.clone(), "Same on both."),
        (edited.clone(), "Changed by the old one."),
        (both.clone(), "Edited on the new one."),
        (here, "Learned on the new one."),
        (there, "Learned on the old one."),
    ]);
    let check = |got: BTreeMap<String, (String, Vec<String>)>| {
        let got: BTreeMap<_, _> = got.into_iter().map(|(k, v)| (k, v.0)).collect();
        let want: BTreeMap<_, _> = want
            .iter()
            .map(|(k, v)| (k.clone(), v.to_string()))
            .collect();
        assert_eq!(got, want);
    };
    check(w.learnings().await);

    // Again: nothing to do, and nothing changes.
    let file = w.file(&w.place().key());
    assert_eq!(w.settle().await.unwrap().what, "nothing");
    assert_eq!(w.file(&w.place().key()), file);
    // And when the old one only saves its file again, as it was.
    w.old_server(|_| ());
    let done = w.settle().await.unwrap();
    assert_eq!((done.added, done.taken, done.removed), (0, 0, 0));
    check(w.learnings().await);
}

#[tokio::test]
async fn stepping_back_and_forward_loses_nothing_before_or_after_the_old_file_goes() {
    let w = world().await;
    let first = teach(&w, &["From before the move."]).remove(0);
    w.settle().await.unwrap();
    w.new_server(|s| s.db.store(node("After the move.", vector(70))).unwrap())
        .await
        .unwrap();
    // Back to the older release: it has everything up to the move.
    assert_eq!(w.old_learnings().len(), 1);
    teach(&w, &["While stepped back."]);
    w.settle().await.unwrap();
    assert_eq!(w.learnings().await.len(), 3);

    // Kept for 30 days after that, then removed.
    let (dir, now) = (scratch("retire"), chrono::Utc::now().timestamp());
    let left = w.place().retire(&dir.0, now + 29 * DAY).await.unwrap();
    assert!((DAY - 60..=DAY + 60).contains(&left), "{left}");
    assert!(w.file(&w.place().old_key()).is_some());
    assert_eq!(w.place().retire(&dir.0, now + 31 * DAY).await.unwrap(), 0);
    assert_eq!(w.file(&w.place().old_key()), None);
    assert_eq!(w.learnings().await.len(), 3);
    assert_eq!(w.settle().await.unwrap().what, "nothing");

    // Back again: it starts from nothing. That deletes nothing here.
    teach(&w, &["Learned from nothing."]);
    let done = w.settle().await.unwrap();
    assert_eq!((done.added, done.removed), (1, 0));
    let all = w.learnings().await;
    assert_eq!(all.len(), 4);
    assert!(all.contains_key(&first));
}

#[tokio::test]
async fn a_learning_deleted_or_edited_here_is_so_in_both_files() {
    let w = world().await;
    let ids = teach(&w, &["Goes.", "Changes.", "Stays."]);
    w.settle().await.unwrap();
    let dir = scratch("both");
    let mut s = w.place().open(&dir.0).await.unwrap();
    s.change_old(&ids[0], None).await.unwrap();
    s.db.forget(ids[0].parse().unwrap()).unwrap();
    let mut n = s.db.get_memory(ids[1].parse().unwrap()).unwrap();
    n.content = "Changed.".into();
    n.tags.push("pinned".into());
    s.change_old(&ids[1], Some(&n)).await.unwrap();
    s.db.forget(n.id).unwrap();
    s.db.store(n).unwrap();
    // One only this release has changes nothing in the old file.
    let only_here = node("Only here.", vector(80));
    let id = only_here.id.to_string();
    s.db.store(only_here).unwrap();
    s.change_old(&id, None).await.unwrap();
    s.save().await.unwrap();

    // Both are up to date with each other: nothing to take over.
    assert_eq!(w.settle().await.unwrap().what, "nothing");
    let here = w.learnings().await;
    assert_eq!(here.len(), 3);
    assert_eq!(here[&ids[1]].0, "Changed.");
    assert!(here[&ids[1]].1.contains(&"pinned".to_string()));
    let there = w.old_learnings();
    assert_eq!(there.len(), 2);
    assert_eq!(there[&ids[1]], "Changed.");
    // The older release saves its file: still nothing comes back.
    let done = w.settle().await.unwrap();
    assert_eq!((done.added, done.taken, done.removed), (0, 0, 0));
    assert_eq!(w.learnings().await, here);
}

#[tokio::test]
async fn a_deletion_whose_second_save_fails_is_finished_later() {
    let w = world().await;
    let ids = teach(&w, &["Goes.", "Stays."]);
    w.settle().await.unwrap();
    let dir = scratch("half");
    let mut s = w.place().open(&dir.0).await.unwrap();
    s.change_old(&ids[0], None).await.unwrap();
    s.db.forget(ids[0].parse().unwrap()).unwrap();
    w.aws.fail_puts(Some("memory-v2.tar.gz"));
    assert!(s.save().await.is_err());
    w.aws.fail_puts(None);
    let done = w.settle().await.unwrap();
    assert_eq!((done.what, done.removed), ("carried", 1));
    assert_eq!(w.learnings().await.keys().collect::<Vec<_>>(), [&ids[1]]);
}

#[tokio::test]
async fn the_tick_sends_a_job_for_each_store_once_and_the_old_file_goes_in_time() {
    let w = world().await;
    w.aws.put(
        "teams",
        &[
            ("team_id", serde_json::json!("t1")),
            ("sk", serde_json::json!("META")),
        ],
    );
    teach(&w, &["Run make lint before pushing."]);
    let again = |w: &World| {
        // The next look, without waiting for it.
        w.aws.put(
            "settings",
            &[
                ("pk", serde_json::json!("SYSTEM")),
                ("sk", serde_json::json!("MEMORYMOVE#look")),
                ("ttl", serde_json::json!(1)),
            ],
        );
    };
    assert_eq!(moving::look(&w.state).await, 1);
    assert_eq!(moving::look(&w.state).await, 0, "looked a moment ago");
    again(&w);
    assert_eq!(moving::look(&w.state).await, 0, "its job is on its way");
    let sent: serde_json::Value = serde_json::from_str(&w.aws.sent()[0]).unwrap();
    assert_eq!(sent["type"], "memory_move");
    assert_eq!(sent["repo_name"], w.repo.as_str());

    w.job().await;
    assert_eq!(w.learnings().await.len(), 1);
    again(&w);
    assert_eq!(
        moving::look(&w.state).await,
        0,
        "moved, and the old file is kept"
    );
    let kept = format!("MEMORYMOVE#kept#acme/{}", w.repo);
    let kept = w.aws.get("settings", "t1", &kept).unwrap()["ttl"].clone();
    let left = kept.as_i64().unwrap() - chrono::Utc::now().timestamp();
    assert!((29 * DAY..=30 * DAY).contains(&left), "{left}");

    // An older release writes its file again: that one is due at once.
    teach(&w, &["Learned after stepping back."]);
    let later = chrono::Utc::now().timestamp() + 60;
    w.aws.date_object("bucket", &w.place().old_key(), later);
    w.aws.put(
        "settings",
        &[
            ("pk", serde_json::json!("t1")),
            (
                "sk",
                serde_json::json!(format!("MEMORYMOVE#job#acme/{}", w.repo)),
            ),
            ("ttl", serde_json::json!(1)),
        ],
    );
    again(&w);
    assert_eq!(moving::look(&w.state).await, 1);
}

/// The engine would ask an embedder for a vector of each part of a text over
/// 768 bytes, from inside itself: in the worker that stops the process. It
/// is given none, so there is nothing in the process it could ask.
#[tokio::test]
async fn a_long_learning_is_kept_whole_and_found_by_its_own_vector() {
    let w = world().await;
    let long = "Deploy the invented billing service in this order. ".repeat(60);
    assert!(long.len() > 768 * 3);
    for i in 0..20 {
        teach(&w, &[&format!("Something else {i}.")]);
    }
    w.settle().await.unwrap();
    let n = node(&long, vector(400));
    let id = n.id;
    w.new_server(|s| {
        assert_eq!(s.db.embed_text("anything").unwrap(), None, "no embedder");
        s.db.store(n).unwrap();
    })
    .await
    .unwrap();

    let dir = scratch("long");
    let db = w.place().read(&dir.0).await.unwrap().unwrap();
    assert_eq!(db.embed_text("anything").unwrap(), None, "no embedder");
    assert_eq!(db.get_memory(id).unwrap().content, long);
    let hits = db.recall_hybrid_at(&vector(400), None, 5, now(), None, None, None);
    assert_eq!(hits.unwrap()[0].0, id);
    let picked = super::select(&db, &vector(400), "how to deploy", 5, now());
    assert_eq!(picked[0].content, long);

    let dir = scratch("files");
    std::fs::create_dir_all(&dir.0).unwrap();
    let db = open_files(&dir.0).unwrap();
    assert_eq!(db.embed_text("anything").unwrap(), None);
}
