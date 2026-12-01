//! A review sized to fit its time, read in parts across as many worker
//! invocations as it needs, with one verdict at the end.
//!
//! One review job runs inside one worker invocation, which has a fixed
//! budget ([`BUDGET_SECS`]). A review used to read the whole pull request in
//! one pass. On a large change the pass ran past the budget; the job counted
//! that as a service error, was retried into the same wall, and ended with
//! no verdict and a note that asked a person to start it again.
//!
//! Now the work is sized before the reading starts ([`plan`]): every changed
//! file is classed by what it is ([`kind_of`]), costed ([`estimate_secs`]),
//! and packed into parts that each fit [`PART_SECS`]. Code gets the full
//! pass; test data, fixtures, docs and generated files get a lighter one
//! ([`Depth::Light`]). A pull request that fits one part is reviewed exactly
//! as before, in one pass over the whole diff.
//!
//! Parts are read in order. What each finished part answered is kept in an
//! [`AnswerStore`], keyed by the head commit and the part's files; the
//! [`Checkpoint`] the review job carries holds only those keys and counts, so
//! the queue message stays small however many parts there are
//! ([`MAX_MESSAGE_BYTES`]). When the time left in the
//! invocation is too short for the next part ([`next_step`]), or a part runs
//! out of time while it reads ([`Checkpoint::stalled`]), the job sends itself
//! on with the checkpoint and the next invocation goes on at the first part
//! not done, on the same head commit. When every part is done their answers
//! are merged into one review, and the review gets one verdict.
//!
//! Time is never a failure: only a real error is, and the job retries that
//! with backoff, resuming from its checkpoint, before it says once, as its
//! own problem, that the review didn't finish.
//!
//! Every review reads the whole pull request; what keeps a re-review's cost
//! down is reuse, never a narrower scope. A part's answers are also kept by
//! what it read ([`Part::content_key`]: each file's blob sha and patch, the
//! part's depth, and the reviewer build and pull request text the caller
//! adds to the key). A later review of the same pull request whose part reads
//! byte for byte the same files takes those answers instead of reading them
//! again ([`Checkpoint::reuse_unchanged`]), without the earlier findings'
//! status: at least one part is always read fresh, and it checks every
//! earlier finding at the new head.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// How long one review job may run: below the worker's 15 minute Lambda
/// timeout, so a job past it ends on its own terms and is never killed.
pub const BUDGET_SECS: u64 = 13 * 60;

/// Time kept for what follows the reading in the same invocation: the
/// critic, the checks on the findings, and posting the review.
pub const AFTER_READING_SECS: u64 = 210;

/// The estimated time one part may take: two parts, or one and everything
/// after the reading, fit one invocation.
pub const PART_SECS: u64 = 300;

/// A part isn't started with less time than this left in its invocation.
pub const MIN_START_SECS: u64 = 90;

/// Invocations one try of a review may take before it counts as a failure
/// (each is a fresh [`BUDGET_SECS`]).
pub const MAX_STEPS: u32 = 8;

/// Tool steps the lighter pass has (the full pass has the reviewer's own).
pub const LIGHT_TURNS: usize = 8;

/// Times one file alone may run out of time before the review counts it as
/// a failure: once with the full pass, then twice with the lighter one.
pub const MAX_STALLS: u32 = 3;

/// The queue's limit on one message body. A review job carrying its
/// checkpoint stays well under it: the checkpoint holds file paths, keys and
/// counts, never the answers themselves.
pub const MAX_MESSAGE_BYTES: usize = 256 * 1024;

/// What a changed file is, for how closely it is read.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    /// Code: anything not named below. Gets the full pass.
    Logic,
    /// A test's own code.
    Test,
    /// Test data: fixtures, golden files, recorded responses.
    Fixture,
    /// Prose: docs, changelogs, readmes.
    Docs,
    /// What a tool writes: lockfiles, snapshots, generated code.
    Generated,
}

impl Kind {
    /// Read with the lighter pass.
    pub fn light(self) -> bool {
        self != Kind::Logic
    }

    pub fn label(self) -> &'static str {
        match self {
            Kind::Logic => "code",
            Kind::Test => "tests",
            Kind::Fixture => "test data",
            Kind::Docs => "docs",
            Kind::Generated => "generated files",
        }
    }
}

const FIXTURE_DIRS: &[&str] = &[
    "fixtures",
    "fixture",
    "__fixtures__",
    "testdata",
    "test_data",
    "test-data",
    "golden",
    "goldens",
    "__mocks__",
    "mocks",
    "cassettes",
    "recordings",
    "snapshots",
];

const TEST_DIRS: &[&str] = &["test", "tests", "__tests__", "spec", "specs", "e2e"];

const DATA_EXTS: &[&str] = &[
    "json", "yaml", "yml", "csv", "tsv", "xml", "txt", "html", "sql", "ndjson", "jsonl", "snap",
    "golden", "har",
];

/// What the file at `path` is.
pub fn kind_of(path: &str) -> Kind {
    let p = path.to_ascii_lowercase();
    let name = p.rsplit('/').next().unwrap_or(&p);
    let dirs: Vec<&str> = p.split('/').rev().skip(1).collect();
    let ext = name.rsplit_once('.').map(|(_, e)| e).unwrap_or("");
    if crate::pr_facts::is_generated(&p) || name.ends_with(".map") || p.contains("__generated__") {
        return Kind::Generated;
    }
    if dirs.iter().any(|d| FIXTURE_DIRS.contains(d)) {
        return Kind::Fixture;
    }
    let in_tests = dirs.iter().any(|d| TEST_DIRS.contains(d));
    if in_tests && DATA_EXTS.contains(&ext) {
        return Kind::Fixture;
    }
    let test_name = name.contains(".test.")
        || name.contains(".spec.")
        || name.contains("_test.")
        || name.starts_with("test_")
        || ["Test.java", "Tests.java", "Test.kt", "Tests.cs"]
            .iter()
            .any(|t| path.ends_with(t))
        || name.ends_with("_spec.rb");
    if in_tests || test_name {
        return Kind::Test;
    }
    if crate::dep_fix::is_doc_path(&p) || name == "readme" || name.starts_with("readme.") {
        return Kind::Docs;
    }
    Kind::Logic
}

/// One changed file, as the compare lists it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Changed {
    pub path: String,
    pub additions: u64,
    pub deletions: u64,
}

impl Changed {
    /// The changed files of a GitHub compare, in its order.
    pub fn from_compare(compare: &Value) -> Vec<Changed> {
        compare["files"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or(&[])
            .iter()
            .filter_map(|f| {
                Some(Changed {
                    path: f["filename"].as_str()?.to_string(),
                    additions: f["additions"].as_u64().unwrap_or(0),
                    deletions: f["deletions"].as_u64().unwrap_or(0),
                })
            })
            .collect()
    }

    fn lines(&self) -> u64 {
        self.additions + self.deletions
    }
}

/// How closely a part is read.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum Depth {
    /// The reviewer's whole pass: every tool step it has.
    #[default]
    Full,
    /// [`LIGHT_TURNS`] tool steps, told what the files are and what to
    /// look for in them.
    Light,
}

/// The estimated seconds a pass of `depth` over `files` takes: a base for
/// the model call, plus each file it opens and each changed line it reads.
pub fn estimate_secs(files: &[&Changed], depth: Depth) -> u64 {
    let n = files.len() as u64;
    let lines: u64 = files.iter().map(|f| f.lines()).sum();
    match depth {
        Depth::Full => 45 + 12 * n + lines * 6 / 10,
        Depth::Light => 20 + 2 * n + lines / 20,
    }
}

/// One part of a review: its files, how closely they are read, and, once
/// it is done, what the model answered for it.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Default)]
pub struct Part {
    pub files: Vec<String>,
    #[serde(default)]
    pub depth: Depth,
    #[serde(default)]
    pub est_secs: u64,
    /// Times this part ran out of time while it read.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub stalls: u32,
    /// The model's answers for this part, in order (a pass that ran out of
    /// tool steps goes on in a second one); set once it is done. Held in
    /// memory only: they never travel in the queue message.
    #[serde(skip)]
    pub answers: Option<Vec<Value>>,
    /// Where the answers are kept once the part is done ([`AnswerStore`]):
    /// what the queue message carries in their place.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kept: Option<Kept>,
    /// The key of what this part reads ([`Part::content_key`]), when every
    /// file has a blob sha: its answers are kept under it too, for a later
    /// review of the same files.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<String>,
    /// Its answers came from an earlier review of the same files
    /// ([`Checkpoint::reuse_unchanged`]), not from a reading at this head.
    #[serde(default, skip_serializing_if = "is_false")]
    pub reused: bool,
}

fn is_false(b: &bool) -> bool {
    !*b
}

/// What each changed file of a compare is at its head: its blob sha and a
/// hash of its patch (a file the same at the head but against another base
/// reads differently), by path. A file without a blob sha is left out, and
/// a part holding one is never reused.
pub fn file_contents(compare: &Value) -> std::collections::HashMap<String, String> {
    use sha2::{Digest, Sha256};
    compare["files"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(&[])
        .iter()
        .filter_map(|f| {
            let path = f["filename"].as_str()?;
            let blob = f["sha"].as_str().filter(|b| !b.is_empty())?;
            let patch = Sha256::digest(f["patch"].as_str().unwrap_or("").as_bytes());
            Some((
                path.to_string(),
                format!("{blob}:{}", &hex::encode(patch)[..16]),
            ))
        })
        .collect()
}

/// A finished part's answers in the [`AnswerStore`]: the key and how many
/// answers it holds.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Kept {
    pub key: String,
    pub answers: usize,
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

impl Part {
    fn of(files: &[&Changed], depth: Depth) -> Part {
        Part {
            files: files.iter().map(|f| f.path.clone()).collect(),
            depth,
            est_secs: estimate_secs(files, depth),
            stalls: 0,
            answers: None,
            kept: None,
            content: None,
            reused: false,
        }
    }

    /// The key of what this part reads, whatever the head: its depth, each
    /// file's path and content ([`file_contents`]) and `basis` (the reviewer
    /// build and the pull request's own text). `None` when a file's content
    /// isn't known.
    pub fn content_key(
        &self,
        contents: &std::collections::HashMap<String, String>,
        basis: &str,
    ) -> Option<String> {
        use sha2::{Digest, Sha256};
        let mut h = Sha256::new();
        h.update(basis.as_bytes());
        h.update(format!("\n{:?}\n", self.depth));
        for f in &self.files {
            h.update(f.as_bytes());
            h.update(b"=");
            h.update(contents.get(f)?.as_bytes());
            h.update(b"\n");
        }
        Some(format!("content#{}", &hex::encode(h.finalize())[..32]))
    }

    /// Read: its answers are here, or kept in the store.
    pub fn done(&self) -> bool {
        self.answers.is_some() || self.kept.is_some()
    }

    /// The key this part's answers are kept under on `head`: the commit and
    /// what the part reads, so a part planned differently never takes
    /// another's answers.
    pub fn store_key(&self, head: &str) -> String {
        use sha2::{Digest, Sha256};
        let mut h = Sha256::new();
        h.update(format!("{:?}\n", self.depth));
        for f in &self.files {
            h.update(f.as_bytes());
            h.update(b"\n");
        }
        format!("{head}#{}", &hex::encode(h.finalize())[..16])
    }
}

/// Where finished parts' answers are kept between invocations, so the queue
/// message carries only their keys ([`Kept`]). Kept answers outlive the
/// review job by a while and then expire.
#[async_trait::async_trait]
pub trait AnswerStore: Send + Sync {
    async fn put(&self, key: &str, answers: &[Value]) -> Result<(), String>;
    /// `None` when nothing is kept under `key` (never written, or expired).
    async fn get(&self, key: &str) -> Result<Option<Vec<Value>>, String>;
}

/// An [`AnswerStore`] in memory: for tests.
#[derive(Default)]
pub struct MemoryAnswers(std::sync::Mutex<std::collections::HashMap<String, Vec<Value>>>);

impl MemoryAnswers {
    pub fn len(&self) -> usize {
        self.0.lock().map(|m| m.len()).unwrap_or(0)
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// Forget everything, as an expired store would.
    pub fn clear(&self) {
        if let Ok(mut m) = self.0.lock() {
            m.clear();
        }
    }
}

#[async_trait::async_trait]
impl AnswerStore for MemoryAnswers {
    async fn put(&self, key: &str, answers: &[Value]) -> Result<(), String> {
        self.0
            .lock()
            .map_err(|e| e.to_string())?
            .insert(key.to_string(), answers.to_vec());
        Ok(())
    }
    async fn get(&self, key: &str) -> Result<Option<Vec<Value>>, String> {
        Ok(self.0.lock().map_err(|e| e.to_string())?.get(key).cloned())
    }
}

/// Files packed in order into parts of `depth` that each fit [`PART_SECS`];
/// a file too big for any part is a part of its own.
fn pack(files: &[&Changed], depth: Depth) -> Vec<Part> {
    let mut parts = Vec::new();
    let mut cur: Vec<&Changed> = Vec::new();
    for f in files {
        let mut with = cur.clone();
        with.push(f);
        if !cur.is_empty() && estimate_secs(&with, depth) > PART_SECS {
            parts.push(Part::of(&cur, depth));
            cur = vec![f];
        } else {
            cur = with;
        }
    }
    if !cur.is_empty() {
        parts.push(Part::of(&cur, depth));
    }
    parts
}

/// The parts a review of `files` is read in. One part over everything at
/// the full depth when the whole change fits [`PART_SECS`] (the review as it
/// always was); otherwise the code in full parts first, then the rest in
/// light ones. Files stay in path order, so a directory reads together.
pub fn plan(files: &[Changed]) -> Vec<Part> {
    let all: Vec<&Changed> = files.iter().collect();
    if estimate_secs(&all, Depth::Full) <= PART_SECS {
        return vec![Part::of(&all, Depth::Full)];
    }
    let mut sorted = all.clone();
    sorted.sort_by(|a, b| a.path.cmp(&b.path));
    let (code, bulk): (Vec<&Changed>, Vec<&Changed>) =
        sorted.into_iter().partition(|f| !kind_of(&f.path).light());
    let mut parts = pack(&code, Depth::Full);
    parts.extend(pack(&bulk, Depth::Light));
    parts
}

/// Where a review read in parts is: carried by the review job from one
/// invocation to the next.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Default)]
pub struct Checkpoint {
    /// The commit every part reads; a checkpoint for another commit is not
    /// used.
    pub head_sha: String,
    pub parts: Vec<Part>,
    /// Invocations this try of the review has run in, this one included.
    #[serde(default)]
    pub steps: u32,
}

/// What a review job does next with its parts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Next {
    /// Read part `index`, within `secs` seconds.
    Read { index: usize, secs: u64 },
    /// Too little time is left here: send the review on to a new
    /// invocation, which goes on from this part.
    Continue,
    /// Every part is read.
    Done,
}

impl Checkpoint {
    pub fn new(head_sha: &str, parts: Vec<Part>) -> Self {
        Checkpoint {
            head_sha: head_sha.to_string(),
            parts,
            steps: 1,
        }
    }

    /// One part over the whole change: the review as it always was.
    pub fn whole(&self) -> bool {
        self.parts.len() <= 1
    }

    pub fn total(&self) -> usize {
        self.parts.len()
    }

    pub fn done(&self) -> usize {
        self.parts.iter().filter(|p| p.done()).count()
    }

    /// The first part not read yet.
    pub fn next(&self) -> Option<usize> {
        self.parts.iter().position(|p| !p.done())
    }

    /// Part `index` is read: what the model answered for it.
    pub fn finish(&mut self, index: usize, answers: Vec<Value>) {
        if let Some(p) = self.parts.get_mut(index) {
            p.answers = Some(answers);
        }
    }

    /// Keep part `index`'s answers in `store`, so the checkpoint can carry
    /// only their key. When the store refuses them, the part stays done in
    /// this invocation (its answers are here) but a checkpoint sent on reads
    /// it again, rather than carrying the answers.
    pub async fn keep(&mut self, index: usize, store: &dyn AnswerStore) -> Result<(), String> {
        let head = self.head_sha.clone();
        let Some(p) = self.parts.get_mut(index) else {
            return Ok(());
        };
        let Some(answers) = p.answers.as_ref() else {
            return Ok(());
        };
        let key = p.store_key(&head);
        store.put(&key, answers).await?;
        // A reading at this head is kept by what it read too, for a later
        // review of the same files; a reused one is already there.
        if let (Some(content), false) = (p.content.as_ref(), p.reused) {
            if let Err(e) = store.put(content, answers).await {
                tracing::warn!(key = %content, error = %e, "A part's answers couldn't be kept by content; a later review reads those files again");
            }
        }
        p.kept = Some(Kept {
            key,
            answers: answers.len(),
        });
        Ok(())
    }

    /// Before reading: give every part its content key ([`Part::content_key`])
    /// and take, for each part not read yet whose files an earlier review of
    /// the pull request read byte for byte, that reading's answers, without
    /// the earlier findings' status (`prior`, `change_of_mind`), which only a
    /// reading at this head can give. A review in one part is always read,
    /// and at least one part of every review is read fresh at this head. How
    /// many parts were taken.
    pub async fn reuse_unchanged(
        &mut self,
        store: &dyn AnswerStore,
        contents: &std::collections::HashMap<String, String>,
        basis: &str,
    ) -> usize {
        if self.whole() {
            return 0;
        }
        for p in &mut self.parts {
            p.content = p.content_key(contents, basis);
        }
        let mut found: Vec<(usize, Vec<Value>)> = Vec::new();
        for (i, p) in self.parts.iter().enumerate() {
            let (false, Some(key)) = (p.done(), p.content.as_ref()) else {
                continue;
            };
            match store.get(key).await {
                Ok(Some(a)) if !a.is_empty() => found.push((i, a)),
                Ok(_) => {}
                Err(e) => {
                    tracing::warn!(key = %key, error = %e, "An earlier reading of a part couldn't be read; the part is read again");
                }
            }
        }
        // One part at least is a reading at this head.
        let fresh = self
            .parts
            .iter()
            .enumerate()
            .filter(|(i, p)| !p.reused && !found.iter().any(|(j, _)| j == i))
            .count();
        if fresh == 0 {
            found.pop();
        }
        let n = found.len();
        for (i, mut answers) in found {
            for a in &mut answers {
                if let Some(o) = a.as_object_mut() {
                    o.remove("prior");
                    o.remove("change_of_mind");
                }
            }
            self.parts[i].answers = Some(answers);
            self.parts[i].reused = true;
            if let Err(e) = self.keep(i, store).await {
                tracing::warn!(part = i, error = %e, "A reused part couldn't be kept for the next step; it is read again there");
            }
        }
        n
    }

    /// Bring back the answers of every part read in an earlier invocation.
    /// A part whose answers can't be read back whole (expired, or the store
    /// failed) is read again: it is no longer done. How many are.
    pub async fn restore(&mut self, store: &dyn AnswerStore) -> usize {
        let mut again = 0;
        for p in &mut self.parts {
            let Some(kept) = p.kept.clone() else {
                continue;
            };
            if p.answers.is_some() {
                continue;
            }
            match store.get(&kept.key).await {
                Ok(Some(a)) if a.len() == kept.answers => p.answers = Some(a),
                got => {
                    if let Err(e) = got {
                        tracing::warn!(key = %kept.key, error = %e, "A part's kept answers couldn't be read; it is read again");
                    }
                    p.kept = None;
                    again += 1;
                }
            }
        }
        again
    }

    /// Every answer of every part read, in part order.
    pub fn answers(&self) -> Vec<&Value> {
        self.parts
            .iter()
            .filter_map(|p| p.answers.as_ref())
            .flatten()
            .collect()
    }

    /// The checkpoint is for this commit and this change: the same files.
    pub fn fits(&self, head_sha: &str, files: &[Changed]) -> bool {
        if self.head_sha != head_sha || self.parts.is_empty() {
            return false;
        }
        let mut mine: Vec<&str> = self
            .parts
            .iter()
            .flat_map(|p| p.files.iter().map(String::as_str))
            .collect();
        let mut theirs: Vec<&str> = files.iter().map(|f| f.path.as_str()).collect();
        mine.sort_unstable();
        theirs.sort_unstable();
        mine == theirs
    }

    /// Part `index` ran out of time while it read. It is made smaller for
    /// the next invocation: split in two, or a single file read lightly. A
    /// single file that keeps running out of time is a real failure: why.
    pub fn stalled(&mut self, index: usize, files: &[Changed]) -> Result<(), String> {
        let Some(part) = self.parts.get(index).cloned() else {
            return Ok(());
        };
        let of = |paths: &[String]| -> Vec<&Changed> {
            paths
                .iter()
                .filter_map(|p| files.iter().find(|f| &f.path == p))
                .collect()
        };
        if part.files.len() > 1 {
            let half = part.files.len().div_ceil(2);
            let mut first = Part::of(&of(&part.files[..half]), part.depth);
            let mut second = Part::of(&of(&part.files[half..]), part.depth);
            first.stalls = part.stalls;
            second.stalls = part.stalls;
            self.parts.splice(index..=index, [first, second]);
            return Ok(());
        }
        let stalls = part.stalls + 1;
        if stalls >= MAX_STALLS {
            let what = part
                .files
                .first()
                .map(|f| format!("`{f}`"))
                .unwrap_or_else(|| "the change".to_string());
            return Err(format!(
                "the model didn't finish reading {what} in {stalls} tries of up to {PART_SECS}s"
            ));
        }
        let p = &mut self.parts[index];
        p.stalls = stalls;
        p.depth = Depth::Light;
        p.est_secs = estimate_secs(&of(&p.files), Depth::Light);
        Ok(())
    }

    /// The checkpoint the next invocation starts from, or why this try of
    /// the review has taken too many.
    pub fn step_on(mut self) -> Result<Checkpoint, String> {
        self.steps += 1;
        if self.steps > MAX_STEPS {
            return Err(format!(
                "the review didn't finish in {MAX_STEPS} steps of {BUDGET_SECS}s each"
            ));
        }
        Ok(self)
    }

    /// "part 2 of 5" for part `index`.
    pub fn label(&self, index: usize) -> String {
        format!("part {} of {}", index + 1, self.total())
    }
}

/// What to do next, with `left_secs` until the reading must stop in this
/// invocation and `read_here` parts already read in it. A part starts when
/// its estimate (and a quarter more) fits; the first part of an invocation
/// starts with any reasonable time left, since a later one has no more.
pub fn next_step(ck: &Checkpoint, left_secs: u64, read_here: usize) -> Next {
    let Some(index) = ck.next() else {
        return Next::Done;
    };
    let need = ck.parts[index].est_secs + ck.parts[index].est_secs / 4;
    if left_secs < MIN_START_SECS || (read_here > 0 && left_secs < need) {
        return Next::Continue;
    }
    Next::Read {
        index,
        secs: left_secs,
    }
}

/// How one part's read went.
#[derive(Debug, Clone, PartialEq)]
pub enum PartRead {
    /// Read: what the model answered.
    Read(Vec<Value>),
    /// It ran out of the time it had.
    OutOfTime,
    /// A real error (the model call failed, its answer couldn't be read).
    Failed(String),
}

/// How the reading ended in this invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reading {
    /// Every part is read: merge them into one review.
    Done,
    /// The rest goes on in the next invocation, from the checkpoint.
    Continue,
}

/// Where the reading is, kept by the job while it reads: a job stopped from
/// outside at its budget goes on from here ([`after_timeout`]).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Progress {
    pub checkpoint: Checkpoint,
    /// The part being read when it stopped.
    pub reading: Option<usize>,
    pub files: Vec<Changed>,
}

/// What reads the parts: the reviewer's pass, or a test's fake.
#[async_trait::async_trait]
pub trait PartReader: Send {
    /// Seconds until the reading must stop in this invocation.
    fn left_secs(&self) -> u64;
    /// The checkpoint as it stands, and the part being read now.
    fn progress(&mut self, ck: &Checkpoint, reading: Option<usize>);
    /// Read part `index` of `ck`.
    async fn read(&mut self, ck: &Checkpoint, index: usize) -> PartRead;
}

/// Read the parts of `ck` not read yet, in order, for as long as this
/// invocation has time ([`next_step`]); each part runs under the time it was
/// given, and the first part of an invocation that runs out of it is made
/// smaller for the next one ([`Checkpoint::stalled`]). The answers of parts
/// read before come back from `store` first, and each part read here is kept
/// there before the reading goes on. `Err` only for a real error.
pub async fn read_parts<R: PartReader + ?Sized>(
    ck: &mut Checkpoint,
    files: &[Changed],
    reader: &mut R,
    store: &dyn AnswerStore,
) -> Result<Reading, String> {
    ck.restore(store).await;
    let mut read_here = 0;
    loop {
        match next_step(ck, reader.left_secs(), read_here) {
            Next::Done => {
                reader.progress(ck, None);
                return Ok(Reading::Done);
            }
            Next::Continue => {
                reader.progress(ck, None);
                return Ok(Reading::Continue);
            }
            Next::Read { index, secs } => {
                reader.progress(ck, Some(index));
                let limit = std::time::Duration::from_secs(secs);
                let got = tokio::time::timeout(limit, reader.read(ck, index))
                    .await
                    .unwrap_or(PartRead::OutOfTime);
                match got {
                    PartRead::Read(answers) => {
                        ck.finish(index, answers);
                        if let Err(e) = ck.keep(index, store).await {
                            tracing::warn!(part = index, error = %e, "A part's answers couldn't be kept; a later step reads it again");
                        }
                        read_here += 1;
                        reader.progress(ck, None);
                    }
                    // Made smaller only when it had the invocation's whole
                    // time: one started late just goes on in the next.
                    PartRead::OutOfTime => {
                        if read_here == 0 {
                            ck.stalled(index, files)?;
                        }
                        reader.progress(ck, None);
                        return Ok(Reading::Continue);
                    }
                    PartRead::Failed(why) => {
                        reader.progress(ck, None);
                        return Err(why);
                    }
                }
            }
        }
    }
}

/// The checkpoint a job stopped at its budget from outside goes on from:
/// what it had read ([`Progress`], the part in flight made smaller), or the
/// checkpoint it started with, or a fresh start on `head`. `Err` when this
/// try of the review has taken too many invocations.
pub fn after_timeout(
    progress: Option<Progress>,
    carried: Option<&Checkpoint>,
    head: &str,
) -> Result<Checkpoint, String> {
    let ck = match progress {
        Some(p) => {
            let mut ck = p.checkpoint;
            if let Some(i) = p.reading {
                ck.stalled(i, &p.files)?;
            }
            ck
        }
        None => carried
            .filter(|c| c.head_sha == head)
            .cloned()
            .unwrap_or_else(|| Checkpoint::new(head, Vec::new())),
    };
    ck.step_on()
}

/// The checkpoint a job starts from on `head` with `files`: the one it
/// carries when it fits, else a new plan (keeping the count of steps taken
/// on this head, so a review can't start over forever).
pub fn resume_or_plan(carried: Option<&Checkpoint>, head: &str, files: &[Changed]) -> Checkpoint {
    match carried {
        Some(c) if c.fits(head, files) => c.clone(),
        prev => {
            let mut ck = Checkpoint::new(head, plan(files));
            if let Some(p) = prev.filter(|p| p.head_sha == head) {
                ck.steps = p.steps.max(1);
            }
            ck
        }
    }
}

/// What the lighter pass is told about its files.
pub const LIGHT_NOTE: &str = "These files are tests, test data, docs or generated files, so \
     this part is a lighter pass: check that each still agrees with the code it exercises or \
     describes (a fixture that no longer matches the schema or the type it stands for, a test \
     that asserts nothing or asserts the wrong thing, a doc that contradicts the code, a \
     generated file edited by hand) and report only real defects. Open other files only when a \
     finding needs it.";

/// The note on top of part `index`'s diff: which part it is, what the
/// other parts cover, and how closely to read it.
pub fn part_note(ck: &Checkpoint, index: usize) -> String {
    let Some(part) = ck.parts.get(index) else {
        return String::new();
    };
    let others: Vec<String> = ck
        .parts
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != index)
        .flat_map(|(_, p)| p.files.iter().map(|f| format!("`{f}`")))
        .collect();
    let shown = 40;
    let mut list = others
        .iter()
        .take(shown)
        .cloned()
        .collect::<Vec<_>>()
        .join(", ");
    if others.len() > shown {
        list.push_str(&format!(" and {} more", others.len() - shown));
    }
    let mut note = format!(
        "(This review is read in {} parts so each fits its time, and the parts make one \
         review with one verdict. This is {}: review the changes to the files below. The other \
         parts cover {}. Read any of those with the tools when a finding here needs it.)",
        ck.total(),
        ck.label(index),
        if list.is_empty() {
            "nothing else".to_string()
        } else {
            list
        },
    );
    if part.depth == Depth::Light {
        note.push(' ');
        note.push_str(LIGHT_NOTE);
    }
    note
}

/// The check's title while the review goes on in its next invocation.
pub fn continuing_title(head: &str, ck: &Checkpoint) -> String {
    format!(
        "Reviewing {} in {} parts: {} done, the next one starts now",
        crate::review_check::short(head),
        ck.total(),
        ck.done()
    )
}

/// The check's summary while the review goes on in its next invocation.
pub fn continuing_summary(head: &str, ck: &Checkpoint) -> String {
    let short = crate::review_check::short(head);
    let (code, light): (Vec<&Part>, Vec<&Part>) =
        ck.parts.iter().partition(|p| p.depth == Depth::Full);
    format!(
        "This pull request is larger than one review step, so CoderHelm reviews `{short}` in {} \
         parts ({} of code, {} of tests, test data, docs or generated files, read more lightly) \
         and posts one verdict when the last part is done. {} of {} are done; the next part \
         starts now, in this check.",
        ck.total(),
        code.len(),
        light.len(),
        ck.done(),
        ck.total(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(path: &str, adds: u64) -> Changed {
        Changed {
            path: path.into(),
            additions: adds,
            deletions: 0,
        }
    }

    #[test]
    fn files_are_classed_by_what_they_are() {
        for (path, kind) in [
            ("src/orders/checkout.ts", Kind::Logic),
            ("services/catalog/src/price.rs", Kind::Logic),
            ("tests/fixtures/orders.json", Kind::Fixture),
            ("src/catalog/__fixtures__/shelf.ts", Kind::Fixture),
            ("api/testdata/books.golden", Kind::Fixture),
            ("tests/data/authors.yaml", Kind::Fixture),
            ("src/cart/cart.test.ts", Kind::Test),
            ("tests/checkout_flow.rs", Kind::Test),
            ("store/test_pricing.py", Kind::Test),
            ("src/main/java/acme/ShelfTest.java", Kind::Test),
            ("src/main/java/acme/Latest.java", Kind::Logic),
            ("docs/shipping.md", Kind::Docs),
            ("README.md", Kind::Docs),
            ("package-lock.json", Kind::Generated),
            ("src/__snapshots__/cart.test.ts.snap", Kind::Generated),
        ] {
            assert_eq!(kind_of(path), kind, "{path}");
        }
    }

    #[test]
    fn a_small_change_is_one_whole_part_as_before() {
        let files = vec![file("src/a.ts", 40), file("tests/fixtures/a.json", 30)];
        let parts = plan(&files);
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].depth, Depth::Full);
        assert_eq!(parts[0].files.len(), 2);
        assert!(Checkpoint::new("h", parts).whole());
    }

    #[test]
    fn a_big_change_splits_code_from_bulk_and_every_part_fits() {
        let mut files: Vec<Changed> = (0..12)
            .map(|i| file(&format!("src/shelf/s{i}.ts"), 40))
            .collect();
        files.extend((0..40).map(|i| file(&format!("tests/fixtures/book{i}.json"), 20)));
        let parts = plan(&files);
        assert!(parts.len() > 1);
        let full: Vec<&Part> = parts.iter().filter(|p| p.depth == Depth::Full).collect();
        let light: Vec<&Part> = parts.iter().filter(|p| p.depth == Depth::Light).collect();
        assert!(full
            .iter()
            .all(|p| p.files.iter().all(|f| f.starts_with("src/"))));
        assert!(light
            .iter()
            .all(|p| p.files.iter().all(|f| f.starts_with("tests/"))));
        assert_eq!(light.len(), 1, "forty fixtures are one light part");
        for p in &parts {
            assert!(p.est_secs <= PART_SECS, "{p:?}");
        }
        // Code first: its findings are what the verdict rests on.
        assert_eq!(parts[0].depth, Depth::Full);
        let n: usize = parts.iter().map(|p| p.files.len()).sum();
        assert_eq!(n, files.len(), "every file is in one part");
    }

    #[test]
    fn time_decides_whether_the_next_part_starts_here() {
        let files: Vec<Changed> = (0..30).map(|i| file(&format!("src/s{i}.ts"), 30)).collect();
        let mut ck = Checkpoint::new("h", plan(&files));
        assert!(ck.total() > 1);
        let est = ck.parts[0].est_secs;
        assert_eq!(
            next_step(&ck, 500, 0),
            Next::Read {
                index: 0,
                secs: 500
            }
        );
        ck.finish(0, vec![serde_json::json!({"findings": []})]);
        assert_eq!(next_step(&ck, est, 1), Next::Continue, "no headroom");
        assert!(matches!(
            next_step(&ck, est * 2, 1),
            Next::Read { index: 1, .. }
        ));
        assert_eq!(next_step(&ck, 30, 0), Next::Continue, "too little to start");
        for i in 0..ck.total() {
            ck.finish(i, vec![]);
        }
        assert_eq!(next_step(&ck, 500, 0), Next::Done);
    }

    #[test]
    fn a_stalled_part_gets_smaller_then_lighter_then_fails() {
        let files: Vec<Changed> = (0..4).map(|i| file(&format!("src/s{i}.ts"), 50)).collect();
        let mut ck = Checkpoint::new("h", plan(&files));
        let before = ck.total();
        ck.stalled(0, &files).unwrap();
        assert_eq!(ck.total(), before + 1, "split in two");
        assert!(ck.fits("h", &files), "still every file, once");
        let mut one = Checkpoint::new("h", vec![Part::of(&[&files[0]], Depth::Full)]);
        one.stalled(0, &files).unwrap();
        assert_eq!(one.parts[0].depth, Depth::Light);
        one.stalled(0, &files).unwrap();
        let err = one.stalled(0, &files).unwrap_err();
        assert!(err.contains("`src/s0.ts`"), "{err}");
    }

    #[tokio::test]
    async fn steps_are_bounded_and_the_checkpoint_survives_the_queue() {
        let store = MemoryAnswers::default();
        let mut ck = Checkpoint::new("h", plan(&[file("a.rs", 1)]));
        ck.finish(0, vec![serde_json::json!({"summary": "ok"})]);
        ck.keep(0, &store).await.unwrap();
        let body = serde_json::to_string(&ck).unwrap();
        assert!(
            !body.contains("\"summary\""),
            "no answer in the message: {body}"
        );
        let mut back: Checkpoint = serde_json::from_str(&body).unwrap();
        assert_eq!(back.done(), 1);
        assert_eq!(back.restore(&store).await, 0);
        assert_eq!(back, ck);
        assert_eq!(back.answers().len(), 1);
        // Answers the store no longer has are read again, never lost.
        let mut lost: Checkpoint = serde_json::from_str(&body).unwrap();
        store.clear();
        assert_eq!(lost.restore(&store).await, 1);
        assert_eq!(lost.done(), 0);
        let mut c = Checkpoint::new("h", vec![]);
        for _ in 1..MAX_STEPS {
            c = c.step_on().unwrap();
        }
        assert!(c.step_on().unwrap_err().contains("8 steps"));
        assert!(!Checkpoint::new("other", plan(&[file("a.rs", 1)])).fits("h", &[file("a.rs", 1)]));
    }

    #[test]
    fn the_status_texts_name_the_commit_and_leave_nothing_empty() {
        let files: Vec<Changed> = (0..30)
            .map(|i| file(&format!("src/s{i}.ts"), 30))
            .chain((0..20).map(|i| file(&format!("tests/fixtures/f{i}.json"), 10)))
            .collect();
        let mut ck = Checkpoint::new("9fceb02d0ae598e9", plan(&files));
        ck.finish(0, vec![]);
        let head = "9fceb02d0ae598e9";
        for text in [
            continuing_title(head, &ck),
            continuing_summary(head, &ck),
            part_note(&ck, 0),
            part_note(&ck, ck.total() - 1),
        ] {
            assert_eq!(crate::rendered::empty_slot(&text), None, "{text}");
            assert!(!text.contains("re-review"), "{text}");
        }
        assert!(continuing_title(head, &ck).contains("9fceb02"));
        assert!(part_note(&ck, ck.total() - 1).contains(LIGHT_NOTE));
    }
}
