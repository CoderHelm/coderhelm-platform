//! A verified Stripe event for one team (`common::billing::events`): the
//! team is reconciled from Stripe's current objects and its outbox drained.
//! A failed try is sent again with a growing delay, up to 6 tries; the daily
//! sweep reconciles every team regardless, so nothing is lost after that.

use std::sync::Arc;

use common::billing::webhook::BillingEventMessage;

use crate::WorkerState;

const MAX_TRIES: u32 = 6;

/// The delay before try `attempt + 1` (SQS allows at most 15 minutes).
pub fn retry_delay_secs(attempt: u32) -> i32 {
    (30i32 << attempt.min(5)).min(900)
}

pub async fn run(state: &Arc<WorkerState>, msg: BillingEventMessage) -> Result<(), String> {
    common::billing::refresh_config().await;
    let Some(rec) = common::billing::runtime().and_then(|rt| rt.reconciler()) else {
        // Not hosted, or no Stripe config: nothing to reconcile against.
        return Ok(());
    };
    match common::billing::events::handle(&rec, &msg).await {
        Ok(()) => Ok(()),
        Err(e) => {
            let next = msg.attempt + 1;
            if next < MAX_TRIES && !state.config.ticket_queue_url.is_empty() {
                let again = common::messages::WorkerMessage::BillingEvent(BillingEventMessage {
                    attempt: next,
                    ..msg.clone()
                });
                let body = serde_json::to_string(&again).map_err(|e| e.to_string())?;
                state
                    .sqs
                    .send_message()
                    .queue_url(&state.config.ticket_queue_url)
                    .message_body(body)
                    .delay_seconds(retry_delay_secs(msg.attempt))
                    .send()
                    .await
                    .map_err(|e| aws_sdk_sqs::error::DisplayErrorContext(&e).to_string())?;
            }
            Err(e.to_string())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retries_back_off_to_the_sqs_limit() {
        assert_eq!(retry_delay_secs(0), 30);
        assert_eq!(retry_delay_secs(1), 60);
        assert_eq!(retry_delay_secs(4), 480);
        assert_eq!(retry_delay_secs(5), 900);
        assert_eq!(retry_delay_secs(9), 900);
    }

    #[test]
    fn the_message_reads_back_with_its_type() {
        let m = common::messages::WorkerMessage::BillingEvent(BillingEventMessage {
            event_id: "evt_TEST_0001".into(),
            team_id: "TEAM#acme".into(),
            event_type: "invoice.paid".into(),
            object_id: "in_TEST_0001".into(),
            attempt: 0,
        });
        let v = serde_json::to_value(&m).unwrap();
        assert_eq!(v["type"], "billing_event");
        let back: common::messages::WorkerMessage = serde_json::from_value(v).unwrap();
        assert!(matches!(
            back,
            common::messages::WorkerMessage::BillingEvent(_)
        ));
        let sweep: common::messages::WorkerMessage =
            serde_json::from_value(serde_json::json!({"type": "billing_sweep"})).unwrap();
        assert!(matches!(
            sweep,
            common::messages::WorkerMessage::BillingSweep
        ));
    }
}
