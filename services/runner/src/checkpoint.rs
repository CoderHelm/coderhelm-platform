//! Never losing a round's work to a sleeping, rebooting or offline laptop.
//!
//! - While Claude works, a checkpoint goes up every [`EVERY`] and at once
//!   after the machine wakes: a snapshot commit of the worktree (made
//!   through a temporary index, so Claude's HEAD, branch and index stay as
//!   they are), its `diff` summary, then a `checkpoint` upload. Whoever
//!   goes on with the run (this machine after a restart, or the cloud)
//!   starts from the last one.
//! - A round the runner couldn't finish (a crash, a reboot, an upload or
//!   finish that met no network) keeps its worktree and journal. The
//!   daemon salvages it at start and after each poll that goes through:
//!   the work goes up (a checkpoint, or the final upload it was about to
//!   send), then the round finishes. A lease that moved on means the
//!   cloud has it: the copy goes. No network keeps it for the next try;
//!   after [`KEEP_DAYS`] it goes too.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use runner_api::progress::Summary;
use runner_api::run::{FinishRequest, Outcome};
use runner_api::upload::{UploadKind, Verdict};
use serde::{Deserialize, Serialize};

use crate::api::{Api, ApiError};
use crate::outbox::{Buffer, Outbox};
use crate::run::Journal;
use crate::{git, home, log, upload};

/// How often a running round checkpoints.
pub const EVERY: Duration = Duration::from_secs(10 * 60);
/// How soon a checkpoint that met no network is tried again.
pub const RETRY: Duration = Duration::from_secs(60);
/// How long a round no one could finish is kept for salvage.
pub const KEEP_DAYS: i64 = 7;

/// When the next checkpoint is due.
#[derive(Debug, Clone)]
pub struct Clock {
    next: Instant,
}

impl Clock {
    pub fn new(now: Instant) -> Clock {
        Clock { next: now + EVERY }
    }
    /// Due now: the time came, or the machine just woke.
    pub fn due(&self, now: Instant, woke: bool) -> bool {
        woke || now >= self.next
    }
    /// After a try: the next in [`EVERY`], or in [`RETRY`] when the
    /// network failed.
    pub fn tried(&mut self, now: Instant, net_failed: bool) {
        self.next = now + if net_failed { RETRY } else { EVERY };
    }
}

/// What a round still has to send, kept in its journal when it couldn't.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pending {
    pub kind: UploadKind,
    pub outcome: Outcome,
    pub code: String,
}

/// A checkpoint now. `Ok(true)` when one went up; `Ok(false)` when there
/// was nothing new or the gate refused it.
#[allow(clippy::too_many_arguments)]
pub fn send(
    api: &Api,
    dev: &str,
    run_id: &str,
    repo: &str,
    round: u32,
    epoch: u64,
    base_sha: &str,
    ticket_key: &str,
    worktree: &Path,
    ob: &mut Outbox,
    kind: UploadKind,
) -> Result<Option<Verdict>, ApiError> {
    // Half a merge is of no use to whoever goes on.
    if kind == UploadKind::Checkpoint && crate::conflict::started(worktree).is_some() {
        return Ok(None);
    }
    let msg = format!("{ticket_key}: checkpoint");
    let tip = match kind {
        UploadKind::Checkpoint => {
            match git::snapshot(worktree, &home::run_dir().join(run_id), &msg) {
                Ok(t) => t,
                Err(_) => return Ok(None),
            }
        }
        UploadKind::Final => "HEAD".to_string(),
    };
    // The person's brought files never upload (`crate::project`).
    let commits = upload::commits_to_without(
        worktree,
        base_sha,
        &tip,
        &crate::project::brought_of(run_id),
    )
    .unwrap_or_default();
    if commits.is_empty()
        || ob.last_diff.as_deref() == Some(&runner_api::upload::diff_hash(&commits))
            && kind == UploadKind::Checkpoint
    {
        return Ok(None);
    }
    let req = upload::request(round, epoch, kind, base_sha, commits);
    ob.push(
        Summary::Diff {
            hash: req.diff_hash.clone(),
            files: upload::file_count(&req.commits),
        },
        true,
    );
    ob.flush(|p| api.events(dev, run_id, p))?;
    let a = api.upload(dev, run_id, &req)?;
    if a.verdict != Verdict::Refused {
        crate::kept::sent(run_id, repo, worktree, &tip);
        if kind == UploadKind::Final {
            crate::kept::all_sent(run_id);
        }
    }
    crate::runlog::write(
        run_id,
        "upload",
        &format!(
            "{} {} commit(s): CoderHelm answered {}",
            match kind {
                UploadKind::Checkpoint => "Checkpoint of",
                UploadKind::Final => "Uploaded",
            },
            req.commits.len(),
            format!("{:?}", a.verdict).to_lowercase()
        ),
    );
    log::event(
        "checkpoint",
        &[
            ("run", run_id),
            ("verdict", &format!("{:?}", a.verdict).to_lowercase()),
        ],
    );
    Ok(Some(a.verdict))
}

/// What salvage does with a kept round.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Next {
    /// Done with it (finished, moved on, or too old): delete the copy.
    Delete,
    /// No network, or not signed in: keep it for the next try.
    Keep,
    /// Finished, but the copy stays on this machine: the change held a
    /// value from its local files and was never sent (`crate::secrets`).
    Leave,
}

/// After the upload: go on to finish with this outcome and code, or stop
/// here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AfterUpload {
    Finish(Outcome, String),
    Stop(Next),
}

/// What an upload's answer means for a kept round.
pub fn after_upload(
    r: &Result<Option<Verdict>, ApiError>,
    pending: Option<&Pending>,
    interrupted: bool,
) -> AfterUpload {
    let (outcome, code) = match pending {
        Some(p) => (p.outcome, p.code.clone()),
        // It waited for its person, and still does.
        None if interrupted => (Outcome::Stopped, "R-INTERRUPTED".to_string()),
        None => (Outcome::NotReady, "R-RUNNER-RESTARTED".to_string()),
    };
    match r {
        Err(ApiError::EpochMoved) | Err(ApiError::Wipe(_)) => AfterUpload::Stop(Next::Delete),
        Err(e) if e.keeps_work() => AfterUpload::Stop(Next::Keep),
        Err(ApiError::SecretInChange(_)) => {
            AfterUpload::Finish(Outcome::Failed, SECRET_CODE.into())
        }
        Ok(Some(Verdict::Refused)) if pending.is_some_and(|p| p.kind == UploadKind::Final) => {
            AfterUpload::Finish(Outcome::Failed, "R-UPLOAD-REFUSED".into())
        }
        Ok(None) if pending.is_some_and(|p| p.kind == UploadKind::Final) => {
            AfterUpload::Finish(Outcome::Failed, "R-NO-CHANGES".into())
        }
        // Sent (or nothing to send, or a refusal the cloud will meet
        // again): the round ends.
        _ => AfterUpload::Finish(outcome, code),
    }
}

/// What a finish's answer means for a kept round.
pub fn after_finish<T>(r: &Result<T, ApiError>) -> Next {
    match r {
        Err(e) if e.keeps_work() => Next::Keep,
        _ => Next::Delete,
    }
}

/// Kept past [`KEEP_DAYS`].
pub fn too_old(j: &Journal, now: i64) -> bool {
    j.written > 0 && now - j.written > KEEP_DAYS * 86_400
}

/// The finish code of a round whose change held a local value.
pub const SECRET_CODE: &str = "R-SECRET-IN-CHANGE";

/// Holds back the values of a kept copy's local files while its work is
/// sent: after a restart the round's own hold is gone, so the copy's
/// gitignored config files are read again (`crate::secrets`).
pub fn hold_copy(j: &Journal) -> crate::secrets::Held {
    crate::secrets::Held::new(
        &j.run_id,
        crate::secrets::collect(Path::new(&j.worktree), &[]),
    )
}

/// Whether the person has the run now. Then what the round left is theirs.
fn taken_over(api: &Api, dev: &str, j: &Journal) -> bool {
    let said = crate::handover::whose(api, dev, &j.run_id);
    let Some(said) = said.ok().flatten().filter(|s| s.whose == "yours") else {
        return false;
    };
    let worktree = PathBuf::from(&j.worktree);
    if !worktree.is_dir() || crate::handover::keeps(&worktree) {
        return false;
    }
    let left = crate::handover::Left {
        worktree,
        base: j.base_sha.clone(),
        round: j.round,
    };
    // One they work in already stays the one they give back.
    let theirs = crate::handover::mine(&j.run_id);
    if theirs.is_some_and(|mut h| crate::handover::note_whose(&mut h, &said)) {
        crate::handover::set_aside(&j.run_id, &j.ticket_key, &j.repo, &left);
    } else {
        // Sent back under this round's own number, which the server compares.
        let h = crate::handover::adopt(&j.run_id, &j.ticket_key, &j.repo, &left, j.round);
        crate::handover::save(&crate::handover::Handed {
            taken_at: said.taken_at,
            ..h
        });
    }
    log::event("salvage", &[("run", &j.run_id), ("result", "taken_over")]);
    true
}

/// Writes down whose work the copies of `j` have, when an older runner made
/// them: they go only by `kept::let_go`. `false` when that can't be written.
fn whose_copies(j: &Journal) -> bool {
    let own = (j.repo.as_str(), j.worktree.as_str(), j.base_sha.as_str());
    let parts = j.parts.iter();
    let parts = parts.map(|p| (p.repo.as_str(), p.worktree.as_str(), p.base_sha.as_str()));
    std::iter::once(own).chain(parts).all(|(repo, copy, base)| {
        crate::kept::is_of(&j.run_id, &j.ticket_key, (repo, Path::new(copy), base))
    })
}

/// Salvages one kept round; answers what became of it.
pub fn salvage(api: &Api, dev: &str, j: &Journal, key: Option<[u8; 32]>) -> Next {
    let now = chrono::Utc::now().timestamp();
    let copy = Path::new(&j.worktree);
    if copy.is_dir() && crate::handover::keeps(copy) {
        // A person has it: nothing is committed there, sent or removed.
        return Next::Leave;
    }
    if too_old(j, now) {
        if taken_over(api, dev, j) {
            return Next::Leave;
        }
        log::event("salvage_expired", &[("run", &j.run_id)]);
        return Next::Delete;
    }
    let worktree = Path::new(&j.worktree);
    let pending = j.pending.as_ref();
    let _held = hold_copy(j);
    let mut unsaved = false;
    let uploaded: Result<Option<Verdict>, ApiError> =
        match (key, worktree.is_dir() && !j.base_sha.is_empty()) {
            (Some(k), true) => {
                let mut ob = Outbox::new(
                    Buffer::open(&j.run_id, j.round, j.epoch, k),
                    j.round,
                    j.epoch,
                );
                let kind = pending.map_or(UploadKind::Checkpoint, |p| p.kind);
                if kind == UploadKind::Final {
                    // Anything Claude left after the round's commit.
                    let message = format!("{}: finish the round", j.ticket_key);
                    unsaved = git::commit_all(worktree, &message).is_err();
                }
                if unsaved {
                    // Part of the work would land as all of it.
                    crate::runlog::write(&j.run_id, "error", crate::run::NOT_SAVED);
                    Ok(None)
                } else {
                    send(
                        api,
                        dev,
                        &j.run_id,
                        &j.repo,
                        j.round,
                        j.epoch,
                        &j.base_sha,
                        &j.ticket_key,
                        worktree,
                        &mut ob,
                        kind,
                    )
                }
            }
            _ => Ok(None),
        };
    let (outcome, code) = match after_upload(&uploaded, pending, j.interrupted) {
        AfterUpload::Stop(n) => {
            log::event(
                "salvage",
                &[
                    ("run", &j.run_id),
                    (
                        "result",
                        if n == Next::Keep {
                            "offline"
                        } else {
                            "moved_on"
                        },
                    ),
                ],
            );
            // "Try again" is also what a run its person took over answers.
            let reached = matches!(uploaded, Err(ApiError::Refused { .. } | ApiError::Bad(_)));
            if n == Next::Keep && reached && taken_over(api, dev, j) {
                return Next::Leave;
            }
            return n;
        }
        AfterUpload::Finish(o, _) if unsaved => (o, "R-NOT-SAVED".into()),
        AfterUpload::Finish(o, c) => (o, c),
    };
    let r = api.finish(
        dev,
        &j.run_id,
        &FinishRequest {
            round: j.round,
            epoch: j.epoch,
            outcome,
            code: code.clone(),
            resets_at: String::new(),
            readiness: None,
        },
    );
    let mut n = after_finish(&r);
    let reached = matches!(r, Err(ApiError::Refused { .. } | ApiError::Bad(_)));
    if n == Next::Keep && reached && taken_over(api, dev, j) {
        return Next::Leave;
    }
    if code == SECRET_CODE && n == Next::Delete {
        crate::runlog::write(
            &j.run_id,
            "upload",
            &format!(
                "Not uploaded: {}. The run's copy is kept at {}.",
                match &uploaded {
                    Err(ApiError::SecretInChange(w)) => w.as_str(),
                    _ => "the change holds a value from this machine's local files",
                },
                j.worktree
            ),
        );
        n = Next::Leave;
    }
    log::event(
        "salvage",
        &[
            ("run", &j.run_id),
            ("code", &code),
            (
                "result",
                if n == Next::Keep {
                    "offline"
                } else {
                    "finished"
                },
            ),
        ],
    );
    n
}

/// Forgets a kept round (its buffer and journal) and leaves its copy.
pub fn forget(j: &Journal) {
    if !whose_copies(j) {
        return;
    }
    crate::run::clean_session(&j.session_id);
    home::remove(&home::runs_state_dir().join(&j.run_id));
    home::remove_run_files(&j.run_id);
}

/// Deletes a kept round's copy, buffer and journal. Work in a copy that
/// CoderHelm doesn't have stays on this machine (`kept::let_go`).
pub fn delete(j: &Journal) {
    if !whose_copies(j) {
        // The next look tries it again.
        return;
    }
    // From the clone the copy belongs to (the person's or CoderHelm's).
    let wt = Path::new(&j.worktree);
    crate::project::remove_worktree_of(
        &crate::project::owner_clone(wt).unwrap_or_else(|| home::clone_dir(&j.repo)),
        wt,
    );
    // The copies of a round across repositories, and the folder they were in.
    for p in &j.parts {
        let copy = Path::new(&p.worktree);
        let clone = crate::project::owner_clone(copy);
        let clone = clone.unwrap_or_else(|| home::clone_dir(&p.repo));
        crate::project::remove_worktree_of(&clone, copy);
    }
    if let Some(folder) = wt.parent().filter(|_| !j.parts.is_empty()) {
        // Only when nothing is left in it.
        let _ = std::fs::remove_dir(folder);
    }
    crate::run::clean_session(&j.session_id);
    home::remove(&home::runs_state_dir().join(&j.run_id));
    home::remove_run_files(&j.run_id);
}

/// The kept rounds on this machine, except those named in `skip` (held
/// now).
pub fn kept(skip: &[String]) -> Vec<Journal> {
    let Ok(rd) = std::fs::read_dir(home::runs_state_dir()) else {
        return Vec::new();
    };
    rd.flatten()
        .filter_map(|e| std::fs::read(e.path().join("journal.json")).ok())
        .filter_map(|b| serde_json::from_slice::<Journal>(&b).ok())
        .filter(|j| !skip.contains(&j.run_id))
        .collect()
}

/// Salvages every kept round: stops what's left of its Claude, sends the
/// work, finishes. `restart`: the daemon just started, so no round is
/// alive and every journal is a leftover; otherwise only rounds that
/// handed themselves over (`pending`) are touched, never one going now.
pub fn salvage_all(api: &Api, dev: &str, skip: &[String], restart: bool) {
    let key = crate::keystore::buffer_key().ok();
    for j in kept(skip)
        .into_iter()
        .filter(|j| restart || j.pending.is_some())
    {
        if restart && j.pgid > 1 {
            // SAFETY: signalling a process group the journal recorded as ours.
            unsafe {
                libc::kill(-j.pgid, libc::SIGTERM);
            }
        }
        match salvage(api, dev, &j, key) {
            Next::Delete => delete(&j),
            Next::Leave => forget(&j),
            Next::Keep => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use runner_api::{ErrorBody, ErrorCode};

    fn pending(kind: UploadKind) -> Pending {
        Pending {
            kind,
            outcome: Outcome::Done,
            code: String::new(),
        }
    }

    #[test]
    fn work_waits_while_the_sign_in_is_missing() {
        let up: Result<Option<Verdict>, ApiError> = Err(ApiError::NotEnrolled);
        for p in [None, Some(pending(UploadKind::Final))] {
            for interrupted in [false, true] {
                assert_eq!(
                    after_upload(&up, p.as_ref(), interrupted),
                    AfterUpload::Stop(Next::Keep)
                );
            }
        }
        assert_eq!(after_finish::<()>(&Err(ApiError::NotEnrolled)), Next::Keep);
        assert_eq!(after_finish::<()>(&Err(ApiError::EpochMoved)), Next::Delete);
    }

    #[test]
    fn a_change_holding_a_local_value_finishes_and_leaves_the_copy() {
        let r: Result<Option<Verdict>, ApiError> =
            Err(ApiError::SecretInChange("`src/a.ts` line 2".into()));
        assert_eq!(
            after_upload(&r, Some(&pending(UploadKind::Final)), false),
            AfterUpload::Finish(Outcome::Failed, SECRET_CODE.into())
        );
        assert_eq!(
            after_upload(&r, None, false),
            AfterUpload::Finish(Outcome::Failed, SECRET_CODE.into())
        );
    }

    #[test]
    fn a_kept_copy_s_local_values_are_held_while_it_is_sent() {
        let _h = home::testenv::home("salvsec");
        home::ensure().unwrap();
        let repo = home::root().join("copy");
        std::fs::create_dir_all(&repo).unwrap();
        git::out(&repo, &["init", "-q", "-b", "main"]).unwrap();
        git::out(&repo, &["config", "user.email", "priya@larkspur.example"]).unwrap();
        git::out(&repo, &["config", "user.name", "Priya Raman"]).unwrap();
        std::fs::write(repo.join(".gitignore"), ".env.local\n").unwrap();
        git::commit_all(&repo, "base").unwrap();
        let base = git::out(&repo, &["rev-parse", "HEAD"])
            .unwrap()
            .trim()
            .to_string();
        // Brought along by the person's setup, then copied into code.
        std::fs::write(
            repo.join(".env.local"),
            "PAYMENTS_TOKEN=fernway-violet-4271\n",
        )
        .unwrap();
        std::fs::write(
            repo.join("pay.ts"),
            "export const t = 'fernway-violet-4271';\n",
        )
        .unwrap();
        git::commit_all(&repo, "work").unwrap();
        let j = Journal {
            run_id: "run_salvage_secret".into(),
            round: 1,
            epoch: 1,
            repo: "larkspur/web".into(),
            worktree: repo.to_string_lossy().into(),
            session_id: String::new(),
            pgid: 0,
            base_sha: base.clone(),
            ticket_key: "SHOP-412".into(),
            written: 0,
            interrupted: false,
            pending: None,
            parts: Vec::new(),
        };
        let commits = upload::commits(&repo, &base).unwrap();
        assert!(
            crate::secrets::upload_hit(&commits).is_none(),
            "nothing held yet"
        );
        {
            let _held = hold_copy(&j);
            let hit = crate::secrets::upload_hit(&commits).expect("the copy's value is held");
            assert_eq!(hit.path, "pay.ts");
        }
        assert!(
            crate::secrets::upload_hit(&commits).is_none(),
            "released after"
        );
    }

    #[test]
    fn what_an_upload_answer_means() {
        let net: Result<Option<Verdict>, ApiError> = Err(ApiError::Net("down".into()));
        assert_eq!(
            after_upload(&net, None, false),
            AfterUpload::Stop(Next::Keep)
        );
        let moved: Result<Option<Verdict>, ApiError> = Err(ApiError::EpochMoved);
        assert_eq!(
            after_upload(&moved, None, false),
            AfterUpload::Stop(Next::Delete)
        );
        assert_eq!(
            after_upload(&Ok(Some(Verdict::Accepted)), None, false),
            AfterUpload::Finish(Outcome::NotReady, "R-RUNNER-RESTARTED".into())
        );
        assert_eq!(
            after_upload(&Ok(None), None, false),
            AfterUpload::Finish(Outcome::NotReady, "R-RUNNER-RESTARTED".into())
        );
        assert_eq!(
            after_upload(&Ok(Some(Verdict::Accepted)), None, true),
            AfterUpload::Finish(Outcome::Stopped, "R-INTERRUPTED".into())
        );
        let fin = pending(UploadKind::Final);
        assert_eq!(
            after_upload(&Ok(Some(Verdict::Accepted)), Some(&fin), false),
            AfterUpload::Finish(Outcome::Done, String::new())
        );
        assert_eq!(
            after_upload(&Ok(Some(Verdict::Refused)), Some(&fin), false),
            AfterUpload::Finish(Outcome::Failed, "R-UPLOAD-REFUSED".into())
        );
        assert_eq!(
            after_upload(&Ok(None), Some(&fin), false),
            AfterUpload::Finish(Outcome::Failed, "R-NO-CHANGES".into())
        );
        let refused: Result<Option<Verdict>, ApiError> = Err(ApiError::Refused {
            status: 400,
            body: ErrorBody::new(ErrorCode::Invalid, "x"),
        });
        assert!(matches!(
            after_upload(&refused, None, false),
            AfterUpload::Finish(..)
        ));
    }

    #[test]
    fn what_a_finish_answer_means() {
        assert_eq!(after_finish::<()>(&Ok(())), Next::Delete);
        assert_eq!(
            after_finish::<()>(&Err(ApiError::Net("x".into()))),
            Next::Keep
        );
        assert_eq!(after_finish::<()>(&Err(ApiError::EpochMoved)), Next::Delete);
    }

    #[test]
    fn a_kept_round_goes_after_a_week() {
        let mut j = Journal {
            run_id: "run_1".into(),
            round: 1,
            epoch: 1,
            repo: "larkspur/checkout".into(),
            worktree: "/w".into(),
            session_id: String::new(),
            pgid: 0,
            base_sha: String::new(),
            ticket_key: "SHOP-12".into(),
            written: 1_000_000,
            interrupted: false,
            pending: None,
            parts: Vec::new(),
        };
        assert!(!too_old(&j, 1_000_000 + 6 * 86_400));
        assert!(too_old(&j, 1_000_000 + 8 * 86_400));
        j.written = 0;
        assert!(!too_old(&j, i64::MAX / 2));
    }

    #[test]
    fn the_clock_runs_every_ten_minutes_and_after_a_wake() {
        let t = Instant::now();
        let mut c = Clock::new(t);
        assert!(!c.due(t + Duration::from_secs(60), false));
        assert!(c.due(t + Duration::from_secs(60), true));
        assert!(c.due(t + EVERY, false));
        c.tried(t + EVERY, true);
        assert!(c.due(t + EVERY + RETRY, false));
        c.tried(t + EVERY, false);
        assert!(!c.due(t + EVERY + RETRY, false));
    }

    #[test]
    fn a_snapshot_leaves_head_the_index_and_the_files_alone() {
        let _h = home::testenv::home("snapshot");
        home::ensure().unwrap();
        let repo = home::root().join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        git::out(&repo, &["init", "-q", "-b", "main"]).unwrap();
        git::out(&repo, &["config", "user.email", "priya@larkspur.example"]).unwrap();
        git::out(&repo, &["config", "user.name", "Priya Raman"]).unwrap();
        std::fs::write(repo.join(".gitignore"), "node_modules/\n").unwrap();
        std::fs::write(repo.join("a.ts"), "export const a = 1;\n").unwrap();
        git::commit_all(&repo, "base").unwrap();
        let base = git::out(&repo, &["rev-parse", "HEAD"])
            .unwrap()
            .trim()
            .to_string();
        // Nothing new: the snapshot is HEAD.
        let idx = home::run_dir().join("run_1");
        assert_eq!(git::snapshot(&repo, &idx, "cp").unwrap(), base);

        // Claude's work: one change staged, one not, a new file, an
        // ignored folder.
        std::fs::write(repo.join("a.ts"), "export const a = 2;\n").unwrap();
        git::out(&repo, &["add", "a.ts"]).unwrap();
        std::fs::write(repo.join("b.ts"), "export const b = 1;\n").unwrap();
        std::fs::create_dir_all(repo.join("node_modules/x")).unwrap();
        std::fs::write(repo.join("node_modules/x/i.js"), "x\n").unwrap();
        let status_before = git::out(&repo, &["status", "--porcelain"]).unwrap();
        let staged_before = git::out(&repo, &["diff", "--cached", "--name-only"]).unwrap();

        let tip = git::snapshot(&repo, &idx, "SHOP-12: checkpoint").unwrap();
        assert_ne!(tip, base);
        assert_eq!(
            git::out(&repo, &["rev-parse", "HEAD"]).unwrap().trim(),
            base
        );
        assert_eq!(
            git::out(&repo, &["status", "--porcelain"]).unwrap(),
            status_before
        );
        assert_eq!(
            git::out(&repo, &["diff", "--cached", "--name-only"]).unwrap(),
            staged_before
        );
        assert_eq!(
            git::out(&repo, &["rev-parse", "--abbrev-ref", "HEAD"])
                .unwrap()
                .trim(),
            "main"
        );
        // The snapshot holds the work, not what's ignored.
        let c = upload::commits_to(&repo, &base, &tip).unwrap();
        assert_eq!(c.len(), 1);
        let mut paths: Vec<&str> = c[0].files.iter().map(|f| f.path.as_str()).collect();
        paths.sort();
        assert_eq!(paths, vec!["a.ts", "b.ts"]);
        assert_eq!(c[0].message, "SHOP-12: checkpoint");
        // No temporary index left behind.
        assert!(std::fs::read_dir(&idx).unwrap().next().is_none());
    }
}
