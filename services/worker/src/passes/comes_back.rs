//! A message the queue has to deliver again.
//!
//! A handled message is deleted from its queue, whatever its work came to:
//! a step that fails says so on its run. A message that couldn't be worked
//! on at all, and couldn't be kept or sent on either, is not handled: its
//! handler returns [`NotKept`], nothing is written on the run, and the
//! event fails, so the queue delivers the message again and in the end
//! keeps it with its dead letters.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

tokio::task_local! {
    /// Set while one message is handled: whether it has to come again.
    static AGAIN: Arc<AtomicBool>;
}

/// The message wasn't handled and nothing else holds it.
#[derive(Debug)]
pub(crate) struct NotKept(String);

impl NotKept {
    /// The message being handled comes again, however its handler ends.
    pub(crate) fn new(why: impl Into<String>) -> NotKept {
        let _ = AGAIN.try_with(|a| a.store(true, Ordering::SeqCst));
        NotKept(why.into())
    }
}

impl std::fmt::Display for NotKept {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for NotKept {}

/// Whether the message being handled has to come again: nothing about it is
/// written on its run.
pub(crate) fn asked() -> bool {
    AGAIN
        .try_with(|a| a.load(Ordering::SeqCst))
        .unwrap_or(false)
}

/// Handles one message; whether the queue has to deliver it again.
pub(crate) async fn watched<F: std::future::Future>(work: F) -> (F::Output, bool) {
    let again = Arc::new(AtomicBool::new(false));
    let out = AGAIN.scope(Arc::clone(&again), work).await;
    (out, again.load(Ordering::SeqCst))
}
