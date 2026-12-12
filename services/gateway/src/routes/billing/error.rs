//! The billing API's errors: `{code, message}` with the codes of spec 13.3
//! (and a few of the routes' own), never Stripe's text.

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use common::billing::stripe::StripeError;
use serde_json::{json, Value};

#[derive(Debug, Clone, PartialEq)]
pub struct ApiError {
    pub status: u16,
    pub code: &'static str,
    pub message: String,
    /// More fields for the body (`total`, `preview`, `by`).
    pub extra: Option<Value>,
}

impl ApiError {
    pub fn new(status: u16, code: &'static str, message: impl Into<String>) -> Self {
        ApiError {
            status,
            code,
            message: message.into(),
            extra: None,
        }
    }

    pub fn with(mut self, extra: Value) -> Self {
        self.extra = Some(extra);
        self
    }

    pub fn not_found() -> Self {
        Self::new(404, "not_found", "Not found")
    }

    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(400, "bad_request", message)
    }

    pub fn forbidden() -> Self {
        Self::new(
            403,
            "billing_forbidden",
            "Only people who can manage billing can do this. Ask an owner or admin.",
        )
    }

    pub fn internal_team() -> Self {
        Self::new(
            409,
            "internal_team",
            "This team is internal: it isn't billed.",
        )
    }

    pub fn dispute_block() -> Self {
        Self::new(
            409,
            "dispute_block",
            "This team's billing needs a word with support before it can change.",
        )
    }

    pub fn stale() -> Self {
        Self::new(
            409,
            "stale",
            "Billing changed a moment ago. Here's the latest.",
        )
    }

    pub fn unavailable() -> Self {
        Self::new(
            503,
            "stripe_unavailable",
            "We couldn't reach our payment provider. Nothing changed. Try again in a minute.",
        )
    }

    pub fn store(e: impl std::fmt::Display) -> Self {
        tracing::error!(error = %e, "billing store error");
        Self::new(
            500,
            "internal_error",
            "Billing couldn't be read just now. Try again in a minute.",
        )
    }

    pub fn wrong_state(message: impl Into<String>) -> Self {
        Self::new(409, "wrong_state", message)
    }
}

impl From<StripeError> for ApiError {
    fn from(e: StripeError) -> Self {
        super::ctx::note_stripe_result(&e);
        match &e {
            StripeError::Unavailable => ApiError::unavailable(),
            StripeError::InternalTeam => ApiError::internal_team(),
            StripeError::ModeMismatch | StripeError::NotConfigured => {
                tracing::error!(error = %e, "billing call refused");
                ApiError::new(
                    409,
                    "mode_mismatch",
                    "This team's billing was set up in another payment mode. Contact support.",
                )
            }
            StripeError::Api {
                status,
                code,
                decline_code,
                ..
            } => {
                let code_s = code.as_deref();
                if *status == 402 || code_s == Some("card_declined") {
                    let key =
                        common::billing::decline::message_key(code_s, decline_code.as_deref());
                    return ApiError::new(402, "payment_failed", "The payment didn't go through.")
                        .with(json!({ "message_key": key }));
                }
                tracing::warn!(status, code = ?code_s, "stripe refused a billing call");
                ApiError::new(
                    422,
                    "payment_provider_refused",
                    "Our payment provider couldn't do that. Check the details and try again.",
                )
                .with(json!({ "stripe_code": code_s }))
            }
            StripeError::Decode(_) => {
                tracing::error!(error = %e, "stripe answer unreadable");
                ApiError::new(
                    502,
                    "stripe_unavailable",
                    "We couldn't read our payment provider's answer. Try again in a minute.",
                )
            }
        }
    }
}

impl From<common::billing::store::StoreError> for ApiError {
    fn from(e: common::billing::store::StoreError) -> Self {
        match e {
            common::billing::store::StoreError::Conflict => ApiError::stale(),
            other => ApiError::store(other),
        }
    }
}

impl From<common::billing::reconcile::ReconcileError> for ApiError {
    fn from(e: common::billing::reconcile::ReconcileError) -> Self {
        use common::billing::reconcile::ReconcileError as R;
        match e {
            R::Stripe(s) => s.into(),
            R::Contended => ApiError::stale(),
            R::Store(s) => ApiError::store(s),
        }
    }
}

impl ApiError {
    pub fn body(&self) -> Value {
        let mut v = json!({ "code": self.code, "message": self.message });
        if let (Some(Value::Object(extra)), Value::Object(m)) = (&self.extra, &mut v) {
            for (k, x) in extra {
                m.insert(k.clone(), x.clone());
            }
        }
        v
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = StatusCode::from_u16(self.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        (status, Json(self.body())).into_response()
    }
}
