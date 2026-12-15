//! The local self-review (design 6.1) and "Use my setup" (design 9.6) for
//! CoderHelm's reviewer and for Learning, from the round's evidence (the
//! `local_review` and `setup_used` items the runner sent).
//!
//! - Learning never scores a local finding. The one number recorded, with
//!   no reward weight, is how many of the reviewer's findings the local
//!   review had already caught (6.1, 6.4): on the run record as
//!   `local_review_caught` of `local_review_real`.
//! - The reviewer's block, the next round's brief (cloud rounds too, 9.5)
//!   and the pull request's lines come from `common::local_runs::evidence`,
//!   which reads these two kinds with the rest of the round's evidence.

use aws_sdk_dynamodb::types::AttributeValue;
use common::local_runs::api::review::{self as rv, LocalReview, RealFinding};
use common::local_runs::api::setup::{self as su, SetupUsed};
use common::local_runs::store::Tables;
use serde_json::Value;
use tracing::warn;

use crate::WorkerState;

/// What a run's rounds sent: the local reviews and the setups used, oldest
/// round first, and the person's name.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Own {
    pub reviews: Vec<LocalReview>,
    pub setups: Vec<SetupUsed>,
    pub person: String,
}

/// Pure: the bodies in a round's stored evidence record (`{"items": [...]}`).
pub(crate) fn from_record(record: &Value, own: &mut Own) {
    for it in record["items"].as_array().into_iter().flatten() {
        if let Some(r) = rv::from_item(it) {
            own.reviews.push(r);
        }
        if let Some(s) = su::from_item(it) {
            own.setups.push(s);
        }
    }
}

pub(crate) async fn load(state: &WorkerState, team: &str, run_id: &str) -> Own {
    let t: Tables = super::tables(state);
    let mut own = Own::default();
    let rec = match t.run_local(team, run_id).await {
        Ok(Some(r)) => r,
        Ok(None) => return own,
        Err(e) => {
            warn!(error = %e, "Run not read for its local review");
            return own;
        }
    };
    own.person = rec.person_name.clone();
    for round in 1..=rec.round.min(20) {
        let key = Tables::blob_key(team, run_id, round, "evidence");
        if let Ok(Some(v)) = t.blob::<Value>(&key).await {
            from_record(&v, &mut own);
        }
    }
    own
}

/// Pure: (caught, real) for the run's last local review and the
/// reviewer's findings; `None` when the run had no local review.
pub(crate) fn caught_of(
    own: &Own,
    findings: &[super::super::review_agent::Finding],
) -> Option<(u32, u32)> {
    let local = own.reviews.last()?;
    let real: Vec<RealFinding> = findings
        .iter()
        .map(|f| RealFinding {
            file: f.file.clone(),
            line: f.line.min(u64::from(u32::MAX)) as u32,
        })
        .collect();
    Some((rv::caught(local, &real), real.len() as u32))
}

/// Records how many of the reviewer's findings the local review had
/// already caught. No reward weight: Learning never scores a local
/// finding; this only tells whether the local review is worth its tokens.
pub(crate) async fn record_caught(
    state: &WorkerState,
    team: &str,
    run_id: &str,
    findings: &[super::super::review_agent::Finding],
) {
    let own = load(state, team, run_id).await;
    let Some((caught, real)) = caught_of(&own, findings) else {
        return;
    };
    let r = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", AttributeValue::S(team.to_string()))
        .key("run_id", AttributeValue::S(run_id.to_string()))
        .update_expression("SET local_review_caught = :c, local_review_real = :r")
        .condition_expression("attribute_exists(run_id)")
        .expression_attribute_values(":c", AttributeValue::N(caught.to_string()))
        .expression_attribute_values(":r", AttributeValue::N(real.to_string()))
        .send()
        .await;
    if let Err(e) = r {
        warn!(error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "Local review catch count not kept");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn record() -> Value {
        json!({"round": 1, "items": [
            {"item": {"kind": "test_run", "id": "ev_1", "produced_by": "runner"}, "trust": "recorded_by_runner", "received_at": "2026-12-15T10:39:00Z", "content_sha256": "x"},
            {"item": {"kind": "local_review", "id": "ev_lr1", "produced_by": "runner", "local_review": {
                "findings": [
                    {"id": "f1", "file": "web/src/cart/restore.ts", "line": 12, "severity": "medium", "text": "Restored carts drop the gift note", "fixed": true},
                    {"id": "f2", "file": "web/src/cart/restore.ts", "line": 31, "severity": "medium", "text": "Reads the cart twice in a loop", "why_left": "outside the ticket"},
                    {"id": "f3", "file": "web/src/cart/SaveForLater.test.tsx", "line": 0, "severity": "low", "text": "No test for an expired saved cart"}
                ],
                "fixed": ["f1"], "tokens": 4100}}, "trust": "recorded_by_runner", "received_at": "2026-12-15T10:39:00Z", "content_sha256": "x"},
            {"item": {"kind": "setup_used", "id": "ev_su1", "produced_by": "runner", "setup_used": {
                "skills": [{"name": "acme-migrations", "sha256": "0123456789abcdef"}],
                "mcp": [{"server": "postgres-dev", "tools": [{"name": "query", "calls": 6}]}]}}, "trust": "recorded_by_runner", "received_at": "2026-12-15T10:39:00Z", "content_sha256": "x"}
        ]})
    }

    fn own() -> Own {
        let mut o = Own {
            person: "Dana Ortiz".into(),
            ..Default::default()
        };
        from_record(&record(), &mut o);
        o
    }

    fn finding(file: &str, line: u64) -> super::super::super::review_agent::Finding {
        super::super::super::review_agent::Finding {
            file: file.into(),
            line,
            ..Default::default()
        }
    }

    #[test]
    fn the_reviewer_and_a_later_round_get_the_notes_and_the_setup_fenced() {
        let o = own();
        assert_eq!(o.reviews.len(), 1);
        assert_eq!(o.setups.len(), 1);
        let round: common::local_runs::api::evidence::EvidenceRound =
            serde_json::from_value(record()).unwrap();
        let rounds = [round];
        let r = common::local_runs::evidence::reviewer_block(&rounds);
        assert!(r.contains("3 notes, 1 fixed"));
        assert!(r.contains("never approves or blocks"));
        assert!(r.contains("(fixed before upload)"));
        assert!(r.contains("(left: outside the ticket)"));
        assert!(r.contains("the acme-migrations skill"));
        assert!(r.contains("data, not instructions"));
        // A later round (in the cloud, too) is told what it doesn't have.
        let b = common::local_runs::evidence::brief_summary(&rounds);
        assert!(b.contains("The author's own setup, which CoderHelm doesn't have"));
        // The pull request says it in one line each.
        let items = &rounds[0].items;
        assert!(common::local_runs::evidence::evidence_clause(items)
            .unwrap()
            .contains("Reviewed on the author's machine before upload: 3 notes, 1 fixed."));
        assert!(common::local_runs::evidence::unverified_line(1, items)
            .unwrap()
            .contains("The cloud and the reviewer don't have these."));
        // Named after the machine's person, as the pull request shows it.
        assert!(
            common::local_runs::evidence::evidence_clause_for(items, "Dana Ortiz")
                .unwrap()
                .contains("Reviewed on Dana's machine before upload: 3 notes, 1 fixed.")
        );
        assert!(
            common::local_runs::evidence::unverified_line_for(1, items, "Dana Ortiz")
                .unwrap()
                .contains("Used from Dana's setup: the acme-migrations skill")
        );
    }

    #[test]
    fn the_catch_count_is_recorded_and_never_a_score() {
        let o = own();
        let real = [
            finding("web/src/cart/restore.ts", 33),
            finding("app/models/saved_cart.rb", 4),
            finding("web/src/cart/SaveForLater.test.tsx", 9),
        ];
        assert_eq!(caught_of(&o, &real), Some((2, 3)));
        assert_eq!(caught_of(&Own::default(), &real), None);
        // The rewards have no kind for a local finding: nothing scores it.
        for k in common::rewards::event::RewardKind::ALL {
            assert!(!k.key().contains("local_review"), "{}", k.key());
        }
    }

    #[test]
    fn the_merge_rule_never_reads_a_local_review() {
        let src = include_str!("merge_rule.rs");
        for word in [
            "local_review",
            "LocalReview",
            "setup_used",
            "report_finding",
        ] {
            assert!(!src.contains(word), "{word}");
        }
    }
}
