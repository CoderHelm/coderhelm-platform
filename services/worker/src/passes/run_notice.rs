//! Tells whoever a run in the cloud is for that it asks something, stopped,
//! or its pull request is ready: the sender runs on a person's machine use
//! (`common::local_runs::cloud`), called where a run's status changes.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use common::run_status as rs;

use crate::WorkerState;

/// A run the sweep finds failed is news for this long: the stuck-run
/// cleanup marks a run failed without a message to this service.
const LEFT_FAILED_SECS: i64 = 60 * 60;

/// Statuses a person may hear about; the rest read nothing.
fn may_tell(status: &str) -> bool {
    matches!(
        status,
        rs::NEEDS_INPUT | rs::NEEDS_OUTSIDE_CHANGE | rs::FAILED | rs::COMPLETED | rs::SUCCESS
    )
}

/// The run's status was just written as `status`.
pub async fn on_run(state: &WorkerState, team_id: &str, run_id: &str, status: &str) {
    if !may_tell(status) || run_id.is_empty() {
        return;
    }
    let version = super::proof::checks_version();
    common::local_runs::cloud::on_run(
        &super::local_run::send_ctx(state),
        team_id,
        run_id,
        // A run the self-heal sweep resumes hasn't stopped for a person.
        |run| {
            super::recover::sweep_wants(run, version)
                || super::recover::waits_for_another_change(run, version)
        },
    )
    .await;
}

/// Pure: failed lately enough to be news.
fn is_news(updated_at: &str, now: chrono::DateTime<chrono::Utc>) -> bool {
    chrono::DateTime::parse_from_rfc3339(updated_at)
        .is_ok_and(|t| (now - t.with_timezone(&chrono::Utc)).num_seconds() <= LEFT_FAILED_SECS)
}

/// The self-heal sweep leaves this failed run as it is.
pub async fn on_left_failed(state: &WorkerState, run: &HashMap<String, AttributeValue>) {
    let g = |k: &str| {
        run.get(k)
            .and_then(|v| v.as_s().ok())
            .map(String::as_str)
            .unwrap_or("")
    };
    if is_news(g("updated_at"), chrono::Utc::now()) {
        on_run(state, g("team_id"), g("run_id"), rs::FAILED).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_status_that_may_need_a_person_reads_the_run() {
        for s in [rs::RUNNING, rs::QUEUED, rs::AWAITING_CI, rs::NO_CHANGE] {
            assert!(!may_tell(s), "{s}");
        }
        // Over, or ended by a person: closed and cancelled alike.
        for s in rs::OVER.iter().chain(&rs::ENDED_BY_PERSON) {
            assert!(!may_tell(s), "{s}");
        }
        for s in ["needs_input", "failed", "completed", "success"] {
            assert!(may_tell(s), "{s}");
        }
    }

    #[test]
    fn an_old_failure_is_no_news() {
        let now = chrono::DateTime::parse_from_rfc3339("2026-12-14T12:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        assert!(is_news("2026-12-14T11:20:00+00:00", now));
        assert!(!is_news("2026-12-14T10:20:00+00:00", now));
        assert!(!is_news("", now));
    }

    /// Every place that writes a status a person may need hears it through
    /// `emit_run`; the ones that don't emit call `run_notice` themselves.
    #[test]
    fn the_places_without_an_event_tell_too() {
        let ready = include_str!("ready.rs");
        let settled = ready.split("async fn record_settled(").nth(1).unwrap();
        let settled = settled.split("\n}\n").next().unwrap();
        assert_eq!(settled.matches("run_notice::on_run(").count(), 2);
        assert!(include_str!("recover.rs").contains("run_notice::on_left_failed(state, &item)"));
        let emit = include_str!("webhooks.rs");
        let emit = emit.split("pub async fn emit_run(").nth(1).unwrap();
        assert!(emit
            .split("\n}\n")
            .next()
            .unwrap()
            .contains("run_notice::on_run("));
    }
}
