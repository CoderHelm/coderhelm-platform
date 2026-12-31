//! Cancel stops a run at once: the stop a worker's work carries while it
//! works on one run.
//!
//! A person's Cancel (and Close, and "stop" written on the ticket) writes the
//! run's status and moves its cancel epoch on ([`CANCEL_SET`],
//! [`CANCEL_ADD`]). Each step used to read the status itself, mostly between
//! passes: a model call under way, a sandbox command and a GitHub write went
//! on for minutes after a cancel.
//!
//! Now the work of one run carries a [`Stop`] ([`scope`]), and one watch per
//! run ([`watch`]) reads the record every [`LOOK_EVERY`], never per token.
//! Once the record shows the run ended by a person, or a cancel epoch newer
//! than the one this work started under, the stop fires and never un-fires:
//!
//! - no new model call starts, and one under way is dropped
//!   (`model_stream`);
//! - the agent loop ends before its next turn or tool call;
//! - a running sandbox command is stopped, its output so far kept;
//! - every GitHub write is refused quietly ([`write_allowed`]), except the
//!   few that must still go out: ending our own check run, and the note that
//!   says the run was cancelled ([`still_allowed`]).
//!
//! The epoch is what ties the stop to this life of the run: a Retry right
//! after a Cancel sets the status back to running, but the epoch stays
//! moved, so the old worker stays stopped. A record that can't be read is
//! never a cancel: the watch reads again.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use tokio::sync::Notify;

/// What a stopped step returns: the words every `cancelled by user` check
/// already reads as a person's cancel (a quiet stop, never a failure).
pub const STOPPED_TEXT: &str = "Run cancelled by user";

/// How often the watch reads the run's record.
pub const LOOK_EVERY: Duration = Duration::from_secs(3);

/// After this long, a cancel whose worker never said it stopped is read as
/// stopped: the worker died or was frozen, and nothing of it runs on. The
/// sweep writes `cancel_stopped_at` then too.
pub const SETTLE_AFTER_SECS: i64 = 120;

/// The cancel's part of the run's update, with `:cancel_at` (epoch seconds):
/// when it was asked.
pub const CANCEL_SET: &str = "cancel_asked_at = :cancel_at";
/// The cancel's `ADD` part, with `:cancel_one` (1): this life of the run
/// ends, whatever its status reads later.
pub const CANCEL_ADD: &str = "cancel_epoch :cancel_one";

/// The error a stopped step ends with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunStopped;

impl std::fmt::Display for RunStopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(STOPPED_TEXT)
    }
}

impl std::error::Error for RunStopped {}

/// Whether an error is a stop (the typed one, or its words).
pub fn is_stop(e: &(dyn std::error::Error + 'static)) -> bool {
    e.downcast_ref::<RunStopped>().is_some() || e.to_string().contains("cancelled by user")
}

/// What the watch read of the run.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Seen {
    pub status: String,
    pub cancel_epoch: u64,
}

/// Whether the record ends the life of the run that started under
/// `start_epoch`: a person ended it, or a cancel came after it started
/// (even if a Retry has set the status back to running since).
pub fn ends(start_epoch: u64, seen: &Seen) -> bool {
    crate::run_status::ended_by_person(&seen.status) || seen.cancel_epoch > start_epoch
}

/// One run's stop, for the work of one life of the run.
pub struct Stop {
    /// The run and the cancel epoch its work started under; set once (a
    /// fresh ticket learns its run id after its work began).
    run: OnceLock<(String, u64)>,
    fired: AtomicBool,
    notify: Notify,
    held: Mutex<Vec<String>>,
    left_out: AtomicBool,
}

impl Stop {
    /// The stop of `run_id`'s work, started under cancel epoch `epoch`.
    pub fn new(run_id: &str, epoch: u64) -> Arc<Stop> {
        let s = Stop::pending();
        s.bind(run_id, epoch);
        s
    }

    /// A stop whose run isn't known yet ([`Stop::bind`]).
    pub fn pending() -> Arc<Stop> {
        Arc::new(Stop {
            run: OnceLock::new(),
            fired: AtomicBool::new(false),
            notify: Notify::new(),
            held: Mutex::new(Vec::new()),
            left_out: AtomicBool::new(false),
        })
    }

    /// Name the run, once. `false` when it was named already.
    pub fn bind(&self, run_id: &str, epoch: u64) -> bool {
        self.run.set((run_id.to_string(), epoch)).is_ok()
    }

    pub fn run_id(&self) -> &str {
        self.run.get().map_or("", |r| r.0.as_str())
    }

    pub fn epoch(&self) -> u64 {
        self.run.get().map_or(0, |r| r.1)
    }

    /// Stop the work. Once fired it stays fired.
    pub fn fire(&self) {
        if !self.fired.swap(true, Ordering::SeqCst) {
            self.notify.notify_waiters();
        }
    }

    pub fn fired(&self) -> bool {
        self.fired.load(Ordering::SeqCst)
    }

    /// Wait until the stop fires.
    pub async fn wait(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.fired() {
                return;
            }
            notified.await;
        }
    }

    /// A write refused after the stop: the run says what didn't go out.
    pub fn held_back(&self, what: &str) {
        if let Ok(mut v) = self.held.lock() {
            if !v.iter().any(|w| w == what) {
                v.push(what.to_string());
            }
        }
    }

    /// The writes refused after the stop, in order.
    pub fn held(&self) -> Vec<String> {
        self.held.lock().map(|v| v.clone()).unwrap_or_default()
    }

    /// A text of this run was sent without something that looked like a
    /// secret (`left_out`): the run says so, never what it was.
    pub fn text_left_out(&self) {
        self.left_out.store(true, Ordering::SeqCst);
    }

    pub fn left_out(&self) -> bool {
        self.left_out.load(Ordering::SeqCst)
    }
}

tokio::task_local! {
    static CURRENT: Arc<Stop>;
    static PASS: ();
}

/// Run `fut` as the work of the run `stop` belongs to.
pub async fn scope<F: Future>(stop: Arc<Stop>, fut: F) -> F::Output {
    CURRENT.scope(stop, fut).await
}

/// The worker's one event at a time: tasks its work spawns (which a task
/// local doesn't reach) see the event's stop through this.
fn process() -> &'static Mutex<Option<Weak<Stop>>> {
    static P: OnceLock<Mutex<Option<Weak<Stop>>>> = OnceLock::new();
    P.get_or_init(|| Mutex::new(None))
}

/// Make `stop` the stop of everything this process runs until
/// [`clear_process`]: only the worker's event loop, one event at a time.
pub fn for_process(stop: &Arc<Stop>) {
    if let Ok(mut p) = process().lock() {
        *p = Some(Arc::downgrade(stop));
    }
}

pub fn clear_process() {
    if let Ok(mut p) = process().lock() {
        *p = None;
    }
}

/// The stop of the work running now, if it is a run's.
pub fn current() -> Option<Arc<Stop>> {
    CURRENT
        .try_with(Arc::clone)
        .ok()
        .or_else(|| process().lock().ok()?.as_ref()?.upgrade())
}

/// Whether the work running now was stopped.
pub fn stopped() -> bool {
    current().is_some_and(|s| s.fired())
}

/// `Err(RunStopped)` once the work running now was stopped.
pub fn check() -> Result<(), RunStopped> {
    if stopped() {
        Err(RunStopped)
    } else {
        Ok(())
    }
}

/// Resolves when the work running now is stopped; never, outside a run.
pub async fn until_stopped() {
    match current() {
        Some(s) => s.wait().await,
        None => std::future::pending::<()>().await,
    }
}

/// Run `fut` with its writes allowed after a stop: only the note that says
/// the run was cancelled goes through here.
pub async fn still_allowed<F: Future>(fut: F) -> F::Output {
    PASS.scope((), fut).await
}

/// Whether a request may leave now: everything before a stop; after it,
/// reads, the end of our own check run (`PATCH .../check-runs/{id}`) and
/// what runs in [`still_allowed`]. A refused write is recorded on the stop.
pub fn write_allowed(method: &str, path: &str) -> bool {
    let Some(stop) = current().filter(|s| s.fired()) else {
        return true;
    };
    let method = method.to_ascii_uppercase();
    if matches!(method.as_str(), "GET" | "HEAD" | "OPTIONS") || PASS.try_with(|_| ()).is_ok() {
        return true;
    }
    if method == "PATCH" && path.contains("/check-runs/") {
        return true;
    }
    stop.held_back(&format!("{method} {path}"));
    false
}

/// Read the run every `every` until the stop fires or nobody holds it any
/// more. A read that fails is not a cancel: the next one decides.
pub async fn watch<R, Fut, E>(stop: Weak<Stop>, mut read: R, every: Duration)
where
    R: FnMut() -> Fut,
    Fut: Future<Output = Result<Seen, E>>,
{
    loop {
        tokio::time::sleep(every).await;
        match stop.upgrade() {
            Some(s) if !s.fired() => {}
            _ => return,
        }
        let Ok(seen) = read().await else {
            continue;
        };
        let Some(s) = stop.upgrade() else {
            return;
        };
        if ends(s.epoch(), &seen) {
            s.fire();
            return;
        }
    }
}

/// What the run page says of a run a person ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum CancelState {
    // Asked, and its work hasn't said it stopped yet.
    Cancelling,
    // Its work has stopped.
    Cancelled,
}

/// The cancel's state from the record (epoch seconds), or `None` for a run
/// no person ended. A cancel from before these fields, and one asked
/// [`SETTLE_AFTER_SECS`] ago, read as stopped.
pub fn cancel_state(
    status: &str,
    asked_at: Option<i64>,
    stopped_at: Option<i64>,
    now: i64,
) -> Option<CancelState> {
    if !crate::run_status::ended_by_person(status) {
        return None;
    }
    Some(match (asked_at, stopped_at) {
        (_, Some(_)) | (None, None) => CancelState::Cancelled,
        (Some(at), None) if now - at >= SETTLE_AFTER_SECS => CancelState::Cancelled,
        _ => CancelState::Cancelling,
    })
}

/// A sweep writes `cancel_stopped_at` on a cancel left past
/// [`SETTLE_AFTER_SECS`] with nothing saying it stopped.
pub fn settle_due(asked_at: Option<i64>, stopped_at: Option<i64>, now: i64) -> bool {
    matches!((asked_at, stopped_at), (Some(at), None) if now - at >= SETTLE_AFTER_SECS)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    fn seen(status: &str, epoch: u64) -> Seen {
        Seen {
            status: status.into(),
            cancel_epoch: epoch,
        }
    }

    #[test]
    fn a_cancel_or_a_newer_epoch_ends_the_life_and_nothing_else_does() {
        assert!(!ends(0, &seen("running", 0)));
        assert!(ends(0, &seen("cancelled", 0)));
        // Retry set the status back to running, but the cancel came after
        // this work started: it stays stopped.
        assert!(ends(0, &seen("running", 1)));
        // The new life started under the moved epoch: it runs.
        assert!(!ends(1, &seen("running", 1)));
    }

    #[tokio::test(start_paused = true)]
    async fn an_unreadable_record_is_not_a_cancel_and_the_next_read_decides() {
        let stop = Stop::new("r", 0);
        let reads = Arc::new(AtomicUsize::new(0));
        let r = Arc::clone(&reads);
        let w = tokio::spawn(watch(
            Arc::downgrade(&stop),
            move || {
                let n = r.fetch_add(1, Ordering::SeqCst);
                async move {
                    match n {
                        0 | 1 => Err("throttled"),
                        2 => Ok(seen("running", 0)),
                        _ => Ok(seen("cancelled", 0)),
                    }
                }
            },
            LOOK_EVERY,
        ));
        tokio::time::sleep(LOOK_EVERY * 3 + Duration::from_millis(10)).await;
        assert!(
            !stop.fired(),
            "two failed reads and a running one stop nothing"
        );
        tokio::time::sleep(LOOK_EVERY).await;
        assert!(stop.fired());
        w.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn retry_within_the_look_keeps_the_old_work_stopped_for_good() {
        // Cancel, then Retry before the watch's next read: the status reads
        // running again, the epoch has moved.
        let stop = Stop::new("r", 4);
        let w = tokio::spawn(watch(
            Arc::downgrade(&stop),
            || async { Ok::<_, ()>(seen("running", 5)) },
            LOOK_EVERY,
        ));
        tokio::time::sleep(LOOK_EVERY + Duration::from_millis(10)).await;
        assert!(stop.fired());
        w.await.unwrap();
        // Never un-fires.
        stop.fire();
        assert!(stop.fired());
        // The new life's work, started under epoch 5, runs.
        let next = Stop::new("r", 5);
        let w = tokio::spawn(watch(
            Arc::downgrade(&next),
            || async { Ok::<_, ()>(seen("running", 5)) },
            LOOK_EVERY,
        ));
        tokio::time::sleep(LOOK_EVERY * 4).await;
        assert!(!next.fired());
        drop(next);
        tokio::time::sleep(LOOK_EVERY * 2).await;
        w.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn the_stop_is_seen_within_one_look() {
        let stop = Stop::new("r", 0);
        tokio::spawn(watch(
            Arc::downgrade(&stop),
            || async { Ok::<_, ()>(seen("cancelled", 1)) },
            LOOK_EVERY,
        ));
        let s = Arc::clone(&stop);
        let started = tokio::time::Instant::now();
        scope(stop, async move {
            until_stopped().await;
            assert!(s.fired());
        })
        .await;
        assert!(started.elapsed() <= Duration::from_secs(5));
    }

    #[test]
    fn a_fresh_run_is_named_once_after_its_work_began() {
        let s = Stop::pending();
        assert_eq!((s.run_id(), s.epoch()), ("", 0));
        assert!(s.bind("r1", 2));
        assert!(!s.bind("r2", 9));
        assert_eq!((s.run_id(), s.epoch()), ("r1", 2));
    }

    #[tokio::test]
    async fn after_a_stop_only_reads_our_check_run_and_the_cancel_note_go_out() {
        // Outside a run, and before a stop, everything goes.
        assert!(write_allowed("PUT", "/repos/o/r/contents/a"));
        let stop = Stop::new("r", 0);
        let s = Arc::clone(&stop);
        scope(stop, async move {
            assert!(write_allowed("PATCH", "/repos/o/r/git/refs/heads/b"));
            s.fire();
            assert!(check().is_err());
            assert!(write_allowed("GET", "/repos/o/r/pulls/1"));
            assert!(write_allowed("PATCH", "/repos/o/r/check-runs/9"));
            assert!(!write_allowed("PATCH", "/repos/o/r/git/refs/heads/b"));
            assert!(!write_allowed("POST", "/repos/o/r/issues/1/comments"));
            assert!(!write_allowed("PUT", "/repos/o/r/pulls/1/merge"));
            assert!(
                still_allowed(async { write_allowed("POST", "/repos/o/r/issues/1/comments") })
                    .await
            );
            assert_eq!(
                s.held(),
                vec![
                    "PATCH /repos/o/r/git/refs/heads/b".to_string(),
                    "POST /repos/o/r/issues/1/comments".to_string(),
                    "PUT /repos/o/r/pulls/1/merge".to_string(),
                ]
            );
        })
        .await;
    }

    #[test]
    fn the_page_says_cancelling_until_the_work_stopped_and_never_for_ever() {
        assert_eq!(cancel_state("running", Some(0), None, 10), None);
        assert_eq!(
            cancel_state("cancelled", Some(100), None, 103),
            Some(CancelState::Cancelling)
        );
        assert_eq!(
            cancel_state("cancelled", Some(100), Some(104), 105),
            Some(CancelState::Cancelled)
        );
        // The worker died: bounded.
        assert_eq!(
            cancel_state("cancelled", Some(100), None, 100 + SETTLE_AFTER_SECS),
            Some(CancelState::Cancelled)
        );
        assert!(settle_due(Some(100), None, 100 + SETTLE_AFTER_SECS));
        assert!(!settle_due(Some(100), Some(101), 1000));
        // A cancel from before these fields.
        assert_eq!(
            cancel_state("cancelled", None, None, 5),
            Some(CancelState::Cancelled)
        );
    }

    #[test]
    fn a_stop_reads_as_a_cancel_everywhere_one_is_checked() {
        let e: Box<dyn std::error::Error + Send + Sync> = Box::new(RunStopped);
        assert!(is_stop(&*e));
        assert!(e.to_string().contains("cancelled by user"));
    }
}
