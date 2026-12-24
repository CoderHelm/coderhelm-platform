//! Where a repository's team memory is kept, and how it is read and saved.
//!
//! A store is one file in the data bucket. It was `memory.tar.gz`, written by
//! engine 0.41.0; it is `memory-v2.tar.gz` now. The old engine opens the new
//! engine's files as an empty store without an error, so nothing this engine
//! wrote is ever saved under the old name.
//!
//! The old file stays for [`KEEP_DAYS`] days after the last change an old
//! server made to it. While it is there, old and new servers can work side by
//! side (during a release, or after a step back): a server on this engine
//! takes over what an old one changed ([`carry`]), and what a person deletes
//! or edits is changed in both files, the old one first.
//!
//! Whoever saves holds the store's lock (`common::memlock`), which old and
//! new servers share. A save also names the version it read, so one that
//! comes after its lock ran out is refused.

pub mod carry;
pub mod engine;

use aws_sdk_s3::error::SdkError;
use aws_sdk_s3::Client;
use carry::List;
use engine::Res;
use mentedb::MenteDb;
use mentedb_core::MemoryNode;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tracing::warn;

pub use engine::open as open_files;

/// How long the old file is kept after an old server last changed it.
pub const KEEP_DAYS: i64 = 30;

/// A move not saved this long after its lock was taken isn't saved: the lock
/// runs out at 15 minutes.
const TIME_TO_SAVE: Duration = Duration::from_secs(10 * 60);

const NOTE: &str = "coderhelm.json";

/// Why a store could not be opened or saved.
#[derive(Debug)]
pub enum Trouble {
    /// The old file has something this one doesn't: [`Place::settle`] first.
    Behind,
    /// Somebody else saved in between; nothing was written.
    Changed,
    /// The bucket didn't answer just now.
    Unreachable(String),
    Failed(String),
}

impl Trouble {
    /// Says nothing about the store itself: the next try can go through.
    pub fn passes(&self) -> bool {
        matches!(self, Trouble::Changed | Trouble::Unreachable(_))
    }
}

impl std::fmt::Display for Trouble {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Trouble::Behind => write!(f, "the old file has changes that were not taken over yet"),
            Trouble::Changed => write!(f, "the store was saved by somebody else in between"),
            Trouble::Unreachable(e) | Trouble::Failed(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for Trouble {}

impl From<String> for Trouble {
    fn from(e: String) -> Self {
        Trouble::Failed(e)
    }
}

/// Saved with the learnings, in the same file.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct Note {
    /// The version of the old file that was last read; none when there was
    /// none, or it was removed.
    #[serde(default)]
    old: Option<String>,
    /// When it was read (seconds).
    #[serde(default)]
    read_at: i64,
    /// Its learnings then.
    #[serde(default)]
    learnings: List,
}

impl Note {
    fn new(old: &str, learnings: List) -> Self {
        Note {
            old: Some(old.to_string()),
            read_at: chrono::Utc::now().timestamp(),
            learnings,
        }
    }

    fn read(dir: &Path) -> Res<Self> {
        match std::fs::read(dir.join(NOTE)) {
            Ok(b) => serde_json::from_slice(&b).map_err(|e| format!("{NOTE}: {e}")),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Note::default()),
            Err(e) => Err(format!("{NOTE}: {e}")),
        }
    }

    fn write(&self, dir: &Path) -> Res<()> {
        let b = serde_json::to_vec(self).map_err(|e| e.to_string())?;
        std::fs::write(dir.join(NOTE), b).map_err(|e| format!("{NOTE}: {e}"))
    }
}

/// A file as it was read: its bytes, its ETag (what a save names) and its
/// version (what the note names).
struct Got {
    body: Vec<u8>,
    etag: String,
    version: String,
}

/// What [`Place::settle`] did.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
pub struct Settled {
    /// `nothing`, `moved` or `carried`.
    pub what: &'static str,
    pub learnings: usize,
    /// Found among five by their own vector before and after, of how many
    /// looked for.
    pub findable: (usize, usize, usize),
    pub added: usize,
    pub taken: usize,
    pub removed: usize,
}

/// Runs work that keeps a processor busy off the async threads.
async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, Trouble> + Send + 'static,
) -> Result<T, Trouble> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| Trouble::Failed(e.to_string()))?
}

/// One repository's store in the data bucket.
#[derive(Clone)]
pub struct Place {
    s3: Client,
    bucket: String,
    prefix: String,
}

/// An open store, to be saved under the lock it was opened with.
pub struct Store {
    pub db: MenteDb,
    place: Place,
    dir: PathBuf,
    note: Note,
    /// The version it was read from; none when there was no file.
    etag: Option<String>,
    read_only: bool,
}

impl Place {
    pub fn new(s3: &Client, bucket: &str, team_id: &str, owner: &str, repo: &str) -> Self {
        Place {
            s3: s3.clone(),
            bucket: bucket.to_string(),
            prefix: format!("{}{owner}/{repo}/", stores_prefix(team_id)),
        }
    }

    pub fn old_key(&self) -> String {
        format!("{}{OLD}", self.prefix)
    }

    pub fn key(&self) -> String {
        format!("{}{NEW}", self.prefix)
    }

    async fn get(&self, key: &str) -> Result<Option<Got>, Trouble> {
        let sent = self.s3.get_object().bucket(&self.bucket).key(key).send();
        let r = match sent.await {
            Ok(r) => r,
            Err(e) if e.as_service_error().is_some_and(|x| x.is_no_such_key()) => return Ok(None),
            Err(e) => return Err(failed("read", key, e)),
        };
        let etag = r.e_tag().unwrap_or_default().to_string();
        let version = r.version_id().unwrap_or(&etag).to_string();
        let body = r
            .body
            .collect()
            .await
            .map_err(|e| Trouble::Unreachable(format!("read {key}: {e}")))?;
        Ok(Some(Got {
            body: body.to_vec(),
            etag,
            version,
        }))
    }

    /// The old file's version now.
    async fn old_version(&self) -> Result<Option<String>, Trouble> {
        let key = self.old_key();
        match self
            .s3
            .head_object()
            .bucket(&self.bucket)
            .key(&key)
            .send()
            .await
        {
            Ok(r) => Ok(r.version_id().or(r.e_tag()).map(str::to_string)),
            Err(e) if e.as_service_error().is_some_and(|x| x.is_not_found()) => Ok(None),
            Err(e) => Err(failed("look at", &key, e)),
        }
    }

    /// Saves `body` if the file is still the version `read` (none: if there
    /// is still no file). Returns the new version.
    async fn put(&self, key: &str, body: Vec<u8>, read: Option<&str>) -> Result<String, Trouble> {
        let req = self
            .s3
            .put_object()
            .bucket(&self.bucket)
            .key(key)
            .body(body.into())
            .content_type("application/gzip");
        let req = match read {
            Some(etag) => req.if_match(etag),
            None => req.if_none_match("*"),
        };
        match req.send().await {
            Ok(r) => Ok(r.version_id().or(r.e_tag()).unwrap_or_default().to_string()),
            // 412: not the version named. 409: another save at that moment.
            // 404: the version named is gone.
            Err(e)
                if e.raw_response()
                    .is_some_and(|r| matches!(r.status().as_u16(), 404 | 409 | 412)) =>
            {
                Err(Trouble::Changed)
            }
            Err(e) => Err(failed("save", key, e)),
        }
    }

    /// The store for reading only, in `dir`: no lock is needed and nothing is
    /// saved. A store that was not moved yet is read from the old file.
    pub async fn read(&self, dir: &Path) -> Result<Option<MenteDb>, Trouble> {
        let got = match self.get(&self.key()).await? {
            Some(g) => g,
            None => match self.get(&self.old_key()).await? {
                Some(g) => g,
                None => return Ok(None),
            },
        };
        let dir = dir.to_path_buf();
        blocking(move || {
            engine::unpack(&got.body, &dir)?;
            drop(got);
            Ok(Some(open_db(&dir)?))
        })
        .await
    }

    /// The store for changing, in `dir`, under its lock.
    pub async fn open(&self, dir: &Path) -> Result<Store, Trouble> {
        let old = self.old_version().await?;
        let got = self.get(&self.key()).await?;
        if got.is_none() && old.is_some() {
            return Err(Trouble::Behind);
        }
        let (place, dir) = (self.clone(), dir.to_path_buf());
        blocking(move || {
            let (note, etag) = match got {
                Some(g) => {
                    engine::unpack(&g.body, &dir)?;
                    (Note::read(&dir)?, Some(g.etag))
                }
                None => {
                    engine::empty_dir(&dir)?;
                    (Note::default(), None)
                }
            };
            if old.is_some() && old != note.old {
                return Err(Trouble::Behind);
            }
            Ok(Store {
                db: open_db(&dir)?,
                place,
                dir,
                // The old file is gone: nothing to compare with any more.
                note: if old.is_none() { Note::default() } else { note },
                etag,
                read_only: false,
            })
        })
        .await
    }

    /// The store as [`Self::read`] gives it, for a run whose store could not
    /// be moved: it can be added to, and saving it is refused.
    pub async fn open_to_read(&self, dir: &Path) -> Result<Store, Trouble> {
        Ok(Store {
            db: self.read(dir).await?.ok_or(Trouble::Behind)?,
            place: self.clone(),
            dir: dir.to_path_buf(),
            note: Note::default(),
            etag: None,
            read_only: true,
        })
    }

    /// Moves a store from the old file, or takes over what an old server
    /// changed there since. Under the store's lock, taken at `since`.
    /// The one save at the end is all that changes anything: a worker that
    /// stops before it leaves only files in `dir`.
    pub async fn settle(&self, dir: &Path, since: Instant) -> Result<Settled, Trouble> {
        let nothing = Settled {
            what: "nothing",
            ..Default::default()
        };
        let Some(old) = self.old_version().await? else {
            return Ok(nothing);
        };
        let new = self.get(&self.key()).await?;
        let dir = dir.to_path_buf();
        let etag = new.as_ref().map(|n| n.etag.clone());
        let note = {
            let (new, dir) = (new, dir.join("new"));
            blocking(move || match new {
                Some(n) => {
                    engine::unpack(&n.body, &dir)?;
                    Ok(Some(Note::read(&dir)?))
                }
                None => Ok(None),
            })
            .await?
        };
        if note.as_ref().is_some_and(|n| n.old.as_ref() == Some(&old)) {
            return Ok(nothing);
        }
        let Some(old) = self.get(&self.old_key()).await? else {
            return Ok(nothing);
        };
        let (done, body) = blocking(move || {
            let r = match note {
                None => move_over(&dir, old),
                Some(n) => take_over(&dir, old, n),
            };
            let _ = std::fs::remove_dir_all(&dir);
            r
        })
        .await?;
        if since.elapsed() > TIME_TO_SAVE {
            return Err(Trouble::Failed("took too long; nothing was saved".into()));
        }
        self.put(&self.key(), body, etag.as_deref()).await?;
        Ok(done)
    }

    /// Removes the old file once it has been kept long enough at `now`, under the
    /// lock. Returns the seconds still to go, 0 when there is none left.
    pub async fn retire(&self, dir: &Path, now: i64) -> Result<i64, Trouble> {
        let mut store = self.open(dir).await?;
        if store.note.old.is_none() {
            return Ok(0);
        }
        let left = store.note.read_at + KEEP_DAYS * 24 * 3600 - now;
        if left > 0 {
            return Ok(left);
        }
        let key = self.old_key();
        self.s3
            .delete_object()
            .bucket(&self.bucket)
            .key(&key)
            .send()
            .await
            .map_err(|e| failed("remove", &key, e))?;
        store.note = Note::default();
        store.save().await?;
        Ok(0)
    }
}

impl Store {
    /// Changes a learning in the old file too, while there is one: `edited`
    /// replaces it, none deletes it. Called before the same change is made in
    /// [`Self::db`]: if saving the store fails after this, the next
    /// [`Place::settle`] finds the change in the old file.
    pub async fn change_old(
        &mut self,
        id: &str,
        edited: Option<&MemoryNode>,
    ) -> Result<(), Trouble> {
        if self.note.old.is_none() || !self.note.learnings.contains_key(id) {
            return Ok(());
        }
        let key = self.place.old_key();
        let old = match self.place.get(&key).await? {
            Some(g) if self.note.old.as_ref() == Some(&g.version) => g,
            _ => return Err(Trouble::Behind),
        };
        let mut dir = self.dir.clone().into_os_string();
        dir.push("-old");
        let (dir, name) = (PathBuf::from(dir), id.to_string());
        let edit = edited.cloned();
        let (body, sum, etag) = blocking(move || {
            let r = change_v1(&dir, &old.body, &name, edit);
            let _ = std::fs::remove_dir_all(&dir);
            let (body, sum) = r?;
            Ok((body, sum, old.etag))
        })
        .await?;
        let version = self.place.put(&key, body, Some(&etag)).await?;
        self.note.old = Some(version);
        match sum {
            Some(s) => self.note.learnings.insert(id.to_string(), s),
            None => self.note.learnings.remove(id),
        };
        Ok(())
    }

    /// Closes the store and saves it.
    pub async fn save(self) -> Result<(), Trouble> {
        let Store {
            db,
            place,
            dir,
            note,
            etag,
            read_only,
        } = self;
        if read_only {
            return Err(Trouble::Behind);
        }
        let body = blocking(move || Ok(close_and_pack(db, &dir, &note)?)).await?;
        place.put(&place.key(), body, etag.as_deref()).await?;
        Ok(())
    }
}

fn failed<E>(what: &str, key: &str, e: SdkError<E>) -> Trouble
where
    E: std::error::Error + Send + Sync + 'static,
{
    let passes = match &e {
        SdkError::TimeoutError(_) | SdkError::DispatchFailure(_) => true,
        e => e
            .raw_response()
            .is_some_and(|r| matches!(r.status().as_u16(), 429 | 500 | 502 | 503 | 504)),
    };
    let shown = aws_sdk_s3::error::DisplayErrorContext(&e);
    let text = format!("{what} {key}: {shown}");
    if passes {
        Trouble::Unreachable(text)
    } else {
        Trouble::Failed(text)
    }
}

fn id_of(id: &str) -> Res<mentedb_core::types::MemoryId> {
    id.parse().map_err(|e| format!("not an id: {id}: {e}"))
}

fn open_db(dir: &Path) -> Res<MenteDb> {
    engine::open(dir).map_err(|e| format!("open the store: {e}"))
}

fn close_and_pack(db: MenteDb, dir: &Path, note: &Note) -> Res<Vec<u8>> {
    db.flush().map_err(|e| format!("flush: {e}"))?;
    db.close().map_err(|e| format!("close: {e}"))?;
    drop(db);
    note.write(dir)?;
    engine::pack(dir)
}

/// The first move. What the old engine reads in the old file is compared,
/// learning by learning, with what this one reads after converting it.
fn move_over(dir: &Path, old: Got) -> Result<(Settled, Vec<u8>), Trouble> {
    let (a, b) = (dir.join("old"), dir.join("new"));
    engine::unpack(&old.body, &a)?;
    let (before, found_before) = engine::look_v1(&a)?;
    engine::empty_dir(&a)?;
    engine::unpack(&old.body, &b)?;
    engine::convert(&b)?;
    let (after, found_after) = engine::look(&b)?;
    same(&before, &after)?;
    // Every learning is there. This engine puts the newer of two alike first,
    // so an older one can miss the first five in a store that is whole; only
    // an index that doesn't work is a reason to stop.
    if found_after.far * 2 < found_before.far {
        return Err(Trouble::Failed(format!(
            "the new search index doesn't work: it finds {} of {}, the old one {}",
            found_after.far, found_after.of, found_before.far
        )));
    }
    if found_after.near < found_before.near {
        warn!(
            before = found_before.near,
            after = found_after.near,
            of = found_after.of,
            "Fewer learnings are among the first five for their own vector than before the move"
        );
    }
    let done = Settled {
        what: "moved",
        learnings: after.len(),
        findable: (found_before.near, found_after.near, found_after.of),
        ..Default::default()
    };
    Note::new(&old.version, before).write(&b)?;
    Ok((done, engine::pack(&b)?))
}

/// Every learning there, none more, none different.
fn same(before: &List, after: &List) -> Res<()> {
    let gone = before.keys().filter(|k| !after.contains_key(*k)).count();
    let more = after.keys().filter(|k| !before.contains_key(*k)).count();
    let changed = before
        .iter()
        .filter(|(k, v)| after.get(*k).is_some_and(|x| x != *v))
        .count();
    if gone + more + changed == 0 {
        return Ok(());
    }
    Err(format!(
        "not the same learnings: {gone} missing, {more} more, {changed} changed, of {}",
        before.len()
    ))
}

/// Takes over what an old server changed (see [`carry`]).
fn take_over(dir: &Path, old: Got, noted: Note) -> Result<(Settled, Vec<u8>), Trouble> {
    let (a, b) = (dir.join("old"), dir.join("new"));
    engine::unpack(&old.body, &a)?;
    let told = engine::read_v1(&a)?;
    engine::unpack(&old.body, &a)?;
    engine::convert(&a)?;
    let from = open_db(&a)?;
    let theirs = engine::list(&from)?;
    // Converting leaves out what it can't read. Missing here, that would
    // count as deleted there.
    same(&told, &theirs)?;
    // As given: a changed learning replaces the one with its id, whatever
    // else is worded like it.
    let db = engine::open_exact(&b)?;
    let plan = carry::plan(&noted.learnings, &theirs, &engine::list(&db)?);
    let node =
        |id: &String| -> Res<MemoryNode> { from.get_memory(id_of(id)?).map_err(|e| e.to_string()) };
    for id in &plan.remove {
        db.forget(id_of(id)?).map_err(|e| e.to_string())?;
    }
    for id in &plan.take {
        db.store(node(id)?).map_err(|e| e.to_string())?;
    }
    let now = engine::list(&db)?;
    let wrong = plan.remove.iter().filter(|i| now.contains_key(*i)).count()
        + plan
            .take
            .iter()
            .filter(|i| now.get(*i) != theirs.get(*i))
            .count();
    if wrong > 0 {
        return Err(Trouble::Failed(format!(
            "{wrong} changes from the old file did not take"
        )));
    }
    db.close().map_err(|e| e.to_string())?;
    drop(db);
    // New ones go in as any new learning does, so a repeat of one learned
    // here is not added.
    let db = open_db(&b)?;
    let mut add = plan.add.iter().map(node).collect::<Res<Vec<_>>>()?;
    add.sort_by_key(|n| n.created_at);
    for n in add {
        db.store(n).map_err(|e| e.to_string())?;
    }
    let done = Settled {
        what: "carried",
        learnings: db.memory_count(),
        added: plan.add.len(),
        taken: plan.take.len(),
        removed: plan.remove.len(),
        ..Default::default()
    };
    let _ = from.close();
    let body = close_and_pack(db, &b, &Note::new(&old.version, theirs))?;
    Ok((done, body))
}

/// Deletes or edits one learning with the old engine. Returns the file, and
/// the edited learning's checksum.
fn change_v1(
    dir: &Path,
    body: &[u8],
    id: &str,
    edited: Option<MemoryNode>,
) -> Res<(Vec<u8>, Option<String>)> {
    engine::unpack(body, dir)?;
    let db = engine::open_v1(dir)?;
    let id: mentedb_core_v1::types::MemoryId =
        id.parse().map_err(|e| format!("not an id: {id}: {e}"))?;
    let now = db.get_memory(id).map_err(|e| e.to_string())?;
    db.forget(id).map_err(|e| e.to_string())?;
    let sum = match edited {
        Some(n) => {
            let to = mentedb_core_v1::MemoryNode {
                memory_type: kind_v1(n.memory_type),
                content: n.content,
                tags: n.tags,
                embedding: n.embedding,
                valid_until: n.valid_until,
                ..now
            };
            let sum = engine::sum_v1(&to);
            db.store(to).map_err(|e| e.to_string())?;
            Some(sum)
        }
        None => None,
    };
    db.flush().map_err(|e| e.to_string())?;
    db.close().map_err(|e| e.to_string())?;
    drop(db);
    Ok((engine::pack(dir)?, sum))
}

fn kind_v1(t: mentedb_core::memory::MemoryType) -> mentedb_core_v1::memory::MemoryType {
    use mentedb_core::memory::MemoryType as New;
    use mentedb_core_v1::memory::MemoryType as Old;
    match t {
        New::Episodic => Old::Episodic,
        New::Semantic => Old::Semantic,
        New::Procedural => Old::Procedural,
        New::AntiPattern => Old::AntiPattern,
        New::Reasoning => Old::Reasoning,
        New::Correction => Old::Correction,
    }
}

const OLD: &str = "memory.tar.gz";
const NEW: &str = "memory-v2.tar.gz";

/// Where a team's stores are: `<prefix>owner/repo/<file>`.
pub fn stores_prefix(team_id: &str) -> String {
    format!("{team_id}/teams/")
}

/// A repository with an old file, and what is to be done about it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Due {
    pub owner: String,
    pub repo: String,
    /// Not moved, or changed by an old server since; otherwise the old file
    /// is only waiting to be removed.
    pub now: bool,
}

/// A team's repositories that still have an old file, from its files' names
/// and times (key, seconds).
pub fn due(team_id: &str, files: &[(String, i64)]) -> Vec<Due> {
    let prefix = stores_prefix(team_id);
    let at = |key: &str| files.iter().find(|(k, _)| k == key).map(|(_, t)| *t);
    files
        .iter()
        .filter_map(|(key, old_at)| {
            let base = key.strip_suffix(OLD)?;
            let (owner, repo) = base
                .strip_prefix(&prefix)?
                .strip_suffix('/')?
                .split_once('/')?;
            Some(Due {
                owner: owner.to_string(),
                repo: repo.to_string(),
                now: at(&format!("{base}{NEW}")).is_none_or(|new_at| *old_at > new_at),
            })
        })
        .filter(|d| !d.repo.contains('/'))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_move_goes_on_only_with_the_same_learnings() {
        let l = |x: &[(&str, &str)]| -> List {
            x.iter()
                .map(|(a, b)| (a.to_string(), b.to_string()))
                .collect()
        };
        let before = l(&[("a", "1"), ("b", "1")]);
        assert!(same(&before, &before).is_ok());
        for after in [
            l(&[("a", "1")]),
            l(&[("a", "1"), ("b", "2")]),
            l(&[("a", "1"), ("b", "1"), ("c", "1")]),
            l(&[]),
        ] {
            assert!(same(&before, &after).is_err(), "{after:?}");
        }
    }

    #[test]
    fn a_store_is_due_until_it_is_moved_and_when_an_old_server_wrote_later() {
        let f = |k: &str, t| (format!("t1/teams/{k}"), t);
        let files = [
            f("acme/fresh/memory-v2.tar.gz", 5),
            f("acme/moved/memory-v2.tar.gz", 5),
            f("acme/moved/memory.tar.gz", 4),
            f("acme/old/memory.tar.gz", 4),
            f("acme/stepped-back/memory-v2.tar.gz", 5),
            f("acme/stepped-back/memory.tar.gz", 6),
            f("acme/other/file.json", 6),
            ("t2/teams/acme/old/memory.tar.gz".into(), 4),
        ];
        let got = due("t1", &files);
        let got: Vec<_> = got.iter().map(|d| (d.repo.as_str(), d.now)).collect();
        assert_eq!(
            got,
            [("moved", false), ("old", true), ("stepped-back", true)]
        );
    }
}
