//! The ticket lock (`TICKET_LOCK#<ticket>` on the team's record): one run
//! starts on a ticket at a time. The gateway takes it before it queues a
//! ticket run, and the worker before a run it starts itself (a comment that
//! starts the ticket again).
//!
//! It fails closed. A DynamoDB error that isn't "already held" is tried
//! again a few times with a short wait ([`RETRY_WAITS_MS`]); if the lock
//! still can't be written, the run is not started ([`Lock::Unavailable`]).
//! Letting it through would start a second run on a ticket whose lock
//! nobody could read.

use std::future::Future;

use aws_sdk_dynamodb::types::AttributeValue;

/// How long a taken lock holds, in minutes.
pub const HOLD_MINUTES: i64 = 15;

/// The waits between tries when DynamoDB errors, in milliseconds.
pub const RETRY_WAITS_MS: &[u64] = &[100, 400, 1200];

/// The lock's sort key.
pub fn sort_key(ticket_id: &str) -> String {
    format!("TICKET_LOCK#{ticket_id}")
}

/// One try at the lock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Attempt {
    Acquired,
    /// Another run holds it (the conditional write failed).
    Held,
    /// DynamoDB didn't answer the write, with its error.
    Error(String),
}

/// What became of taking the lock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Lock {
    Acquired,
    Held,
    /// Every try failed with an error: the run is not started.
    Unavailable(String),
}

impl Lock {
    /// Whether the run may start: only when the lock was taken.
    pub fn acquired(&self) -> bool {
        matches!(self, Lock::Acquired)
    }
}

/// Takes the lock with `try_once`, trying again after each of `waits` when
/// it errors. Held is final; an error on every try is
/// [`Lock::Unavailable`], never a pass.
pub async fn acquire<F, Fut>(mut try_once: F, waits: &[u64]) -> Lock
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Attempt>,
{
    let mut last = String::new();
    for i in 0..=waits.len() {
        match try_once().await {
            Attempt::Acquired => return Lock::Acquired,
            Attempt::Held => return Lock::Held,
            Attempt::Error(e) => last = e,
        }
        if let Some(ms) = waits.get(i) {
            tokio::time::sleep(std::time::Duration::from_millis(*ms)).await;
        }
    }
    Lock::Unavailable(last)
}

/// One conditional write of the lock in `table` (the teams table): taken
/// when there is none or the last one ran out.
pub async fn put_once(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team_id: &str,
    ticket_id: &str,
    locked_by: &str,
) -> Attempt {
    let s = |v: &str| AttributeValue::S(v.to_string());
    let now = chrono::Utc::now();
    let now_str = now.to_rfc3339();
    let result = dynamo
        .put_item()
        .table_name(table)
        .item("team_id", s(team_id))
        .item("sk", s(&sort_key(ticket_id)))
        .item("locked_by", s(locked_by))
        .item(
            "locked_until",
            s(&(now + chrono::Duration::minutes(HOLD_MINUTES)).to_rfc3339()),
        )
        .item("created_at", s(&now_str))
        .condition_expression("attribute_not_exists(sk) OR locked_until < :now")
        .expression_attribute_values(":now", s(&now_str))
        .send()
        .await;
    match result {
        Ok(_) => Attempt::Acquired,
        // Display for a service error is only "service error": the typed
        // error says whether the condition failed.
        Err(e)
            if e.as_service_error()
                .is_some_and(|s| s.is_conditional_check_failed_exception()) =>
        {
            Attempt::Held
        }
        Err(e) => Attempt::Error(format!(
            "{}",
            aws_sdk_dynamodb::error::DisplayErrorContext(&e)
        )),
    }
}

/// Takes the ticket's lock in DynamoDB, failing closed ([`acquire`]).
pub async fn acquire_in_dynamo(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    team_id: &str,
    ticket_id: &str,
    locked_by: &str,
) -> Lock {
    let lock = acquire(
        || put_once(dynamo, table, team_id, ticket_id, locked_by),
        RETRY_WAITS_MS,
    )
    .await;
    if let Lock::Unavailable(e) = &lock {
        tracing::error!(
            team_id,
            ticket_id,
            error = %e,
            "Ticket lock couldn't be written after retries; the run is not started"
        );
    }
    lock
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A lock that answers each try with the next of `answers` (the last
    /// again once they run out), counting tries.
    async fn take(answers: &[Attempt], waits: &[u64]) -> (Lock, usize) {
        let tries = AtomicUsize::new(0);
        let lock = acquire(
            || {
                let n = tries.fetch_add(1, Ordering::SeqCst);
                let a = answers[n.min(answers.len() - 1)].clone();
                async move { a }
            },
            waits,
        )
        .await;
        (lock, tries.load(Ordering::SeqCst))
    }

    #[tokio::test]
    async fn a_dynamodb_error_never_lets_a_run_through() {
        let (lock, tries) = take(&[Attempt::Error("throttled".into())], &[0, 0, 0]).await;
        assert_eq!(lock, Lock::Unavailable("throttled".into()));
        assert!(!lock.acquired());
        assert_eq!(tries, 4, "one try and one per wait");
    }

    #[tokio::test]
    async fn an_error_that_passes_is_tried_again_and_takes_the_lock() {
        let (lock, tries) = take(
            &[
                Attempt::Error("throttled".into()),
                Attempt::Error("timeout".into()),
                Attempt::Acquired,
            ],
            &[0, 0, 0],
        )
        .await;
        assert!(lock.acquired());
        assert_eq!(tries, 3);
    }

    #[tokio::test]
    async fn two_runs_on_one_ticket_never_both_start() {
        // The first run takes it; the second meets an error, then finds it
        // held: it doesn't start.
        let (first, _) = take(&[Attempt::Acquired], RETRY_WAITS_MS).await;
        let (second, tries) = take(
            &[Attempt::Error("timeout".into()), Attempt::Held],
            &[0, 0, 0],
        )
        .await;
        assert!(first.acquired());
        assert_eq!(second, Lock::Held);
        assert!(!second.acquired());
        assert_eq!(tries, 2);
    }

    #[tokio::test]
    async fn held_is_final_and_not_tried_again() {
        let (lock, tries) = take(&[Attempt::Held], &[0, 0, 0]).await;
        assert_eq!(lock, Lock::Held);
        assert_eq!(tries, 1);
    }

    #[test]
    fn the_sort_key_is_the_one_every_reader_uses() {
        assert_eq!(sort_key("WEB-42"), "TICKET_LOCK#WEB-42");
    }
}
