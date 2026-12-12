//! `POST /webhooks/stripe`: Stripe's events for hosted billing.
//!
//! Verifies the signature on the raw body, takes the event marker, finds
//! the team and queues the event for the worker, then answers (spec 10.3,
//! 10.4; `common::billing::webhook`). It never reads the payload's state:
//! the worker reconciles from Stripe's current objects. A self-hosted
//! install, or a hosted one without its Stripe config, answers 404.

use axum::body::Bytes;
use axum::http::{HeaderMap, StatusCode};

pub async fn handle(headers: HeaderMap, body: Bytes) -> StatusCode {
    if common::billing::self_hosted() {
        return StatusCode::NOT_FOUND;
    }
    common::billing::refresh_config().await;
    let Some(intake) = common::billing::runtime().and_then(|rt| rt.intake()) else {
        return StatusCode::NOT_FOUND;
    };
    let signature = headers
        .get("Stripe-Signature")
        .and_then(|v| v.to_str().ok());
    let answer = intake.handle(signature, &body, chrono::Utc::now()).await;
    tracing::info!(
        outcome = answer.outcome,
        status = answer.status,
        "stripe webhook"
    );
    StatusCode::from_u16(answer.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn self_hosted_answers_404() {
        // Tests run without DEPLOYMENT_KIND=hosted: a self-hosted install.
        if !common::billing::self_hosted() {
            return;
        }
        let r = handle(HeaderMap::new(), Bytes::from_static(b"{}")).await;
        assert_eq!(r, StatusCode::NOT_FOUND);
    }
}
