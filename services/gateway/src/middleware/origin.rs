//! Did this request come through the front door?
//!
//! CloudFront stands in front of the API, and the firewall stands there. It
//! adds a key to every request it forwards ([`HEADER`]). This layer reads it,
//! before anything else looks at the request:
//!
//! - the key is right: the request came through CloudFront, so the address
//!   CloudFront wrote down is the caller's ([`Via::FrontDoor`]);
//! - it isn't, and every distribution is confirmed to be sending the key
//!   right now: the request was sent straight to an AWS address
//!   ([`Via::Direct`]). `observe` logs it, `enforce` refuses it;
//! - it isn't, and that can't be confirmed: the request goes on. A
//!   deployment, a rollback or a hand-made change can take the key off a
//!   distribution, and that must never lock an install's people out.
//!
//! The settings are the install's own parameters (`<prefix>/origin/key` and
//! `mode`); with no `mode` this layer does nothing. The confirmation comes
//! from the front door function (lambda/front-door), which reads the live
//! distributions. The key is taken off the request here: no handler, log or
//! stored webhook sees it.

use std::sync::OnceLock;
use std::time::Duration;

use axum::{
    async_trait,
    extract::Request,
    http::{HeaderMap, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::json;
use subtle::ConstantTimeEq;
use tokio::sync::Mutex;
use tokio::time::Instant;

/// Also `ORIGIN_KEY_HEADER` (infra/lib/edge/front-door.ts) and `HEADER` (lambda/front-door).
pub const HEADER: &str = "x-coderhelm-origin-key";

/// Settings are read again after this long.
const SETTINGS_FOR: Duration = Duration::from_secs(60);
/// An install with no key set up is asked about less often.
const NO_SETTINGS_FOR: Duration = Duration::from_secs(300);
/// A confirmation counts this long: the front door is asked at most this
/// often per instance, however many requests come without the key.
const CONFIRMED_FOR: Duration = Duration::from_secs(15);
/// No answer in this long is no confirmation.
const ASK_FOR: Duration = Duration::from_secs(4);

/// How a request reached the gateway, when that is known (request extension).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Via {
    FrontDoor,
    Direct,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Off,
    Observe,
    Enforce,
}

#[derive(Clone)]
pub struct Settings {
    pub key: Option<String>,
    pub mode: Mode,
}

/// Where the settings and the confirmation come from (AWS, or a test's fake).
#[async_trait]
pub trait Source: Send + Sync {
    async fn settings(&self) -> Result<Settings, String>;
    async fn door_sends_the_key(&self) -> Result<bool, String>;
}

type Kept<T> = Mutex<Option<(Instant, T)>>;

pub struct OriginLock {
    source: Box<dyn Source>,
    settings: Kept<Option<Settings>>,
    confirmed: Kept<bool>,
}

impl OriginLock {
    pub fn new(source: Box<dyn Source>) -> Self {
        Self {
            source,
            settings: Mutex::new(None),
            confirmed: Mutex::new(None),
        }
    }

    async fn settings(&self) -> Option<Settings> {
        let mut kept = self.settings.lock().await;
        if let Some((at, s)) = kept.as_ref() {
            let on = s.as_ref().is_some_and(|s| s.mode != Mode::Off);
            let keep = if on { SETTINGS_FOR } else { NO_SETTINGS_FOR };
            if at.elapsed() < keep {
                return s.clone();
            }
        }
        let read = match in_time(self.source.settings()).await {
            Ok(s) => Some(s),
            // The last ones read stay in force.
            Err(error) => {
                tracing::warn!(%error, "Front door: settings unavailable");
                kept.take().and_then(|(_, s)| s)
            }
        };
        *kept = Some((Instant::now(), read.clone()));
        read
    }

    async fn confirmed(&self) -> bool {
        let mut kept = self.confirmed.lock().await;
        if let Some((at, yes)) = *kept {
            if at.elapsed() < CONFIRMED_FOR {
                return yes;
            }
        }
        let yes = match in_time(self.source.door_sends_the_key()).await {
            Ok(yes) => yes,
            Err(error) => {
                tracing::warn!(%error, "Front door: not confirmed, requests without the key go on");
                false
            }
        };
        *kept = Some((Instant::now(), yes));
        yes
    }

    async fn judge(&self, headers: &HeaderMap) -> (Option<Via>, Mode) {
        let Some(Settings {
            key: Some(key),
            mode,
        }) = self.settings().await
        else {
            return (None, Mode::Off);
        };
        if mode == Mode::Off || key.is_empty() {
            return (None, Mode::Off);
        }
        let sent = headers.get(HEADER).map(|v| v.as_bytes()).unwrap_or(b"");
        if bool::from(sent.ct_eq(key.as_bytes())) {
            return (Some(Via::FrontDoor), mode);
        }
        if self.confirmed().await {
            (Some(Via::Direct), mode)
        } else {
            (None, mode)
        }
    }

    pub async fn run(&self, mut req: Request, next: Next) -> Response {
        // The streaming function's own readiness check, inside the function.
        if req.uri().path() == "/" {
            return next.run(req).await;
        }
        let (via, mode) = self.judge(req.headers()).await;
        req.headers_mut().remove(HEADER);
        if via == Some(Via::Direct) {
            let refused = mode == Mode::Enforce;
            tracing::warn!(
                method = %req.method(),
                area = area(req.uri().path()),
                refused,
                "Request didn't come through the front door"
            );
            if refused {
                return (
                    StatusCode::FORBIDDEN,
                    Json(json!({"error": "This address doesn't take requests. Use the address people open."})),
                )
                    .into_response();
            }
        }
        if let Some(via) = via {
            req.extensions_mut().insert(via);
        }
        next.run(req).await
    }
}

/// An answer within [`ASK_FOR`], or why there is none.
async fn in_time<T>(
    answer: impl std::future::Future<Output = Result<T, String>>,
) -> Result<T, String> {
    match tokio::time::timeout(ASK_FOR, answer).await {
        Ok(r) => r,
        Err(_) => Err("no answer in time".to_string()),
    }
}

/// The part of the API a path is in: some paths hold a token, so a log line
/// never has the path.
fn area(path: &str) -> &'static str {
    const AREAS: [&str; 9] = [
        "api",
        "auth",
        "oauth",
        "webhooks",
        "mcp",
        "hybrid",
        "email",
        "agent-approvals",
        "plugins",
    ];
    let first = path.trim_start_matches('/').split('/').next().unwrap_or("");
    AREAS.into_iter().find(|a| *a == first).unwrap_or("other")
}

static LOCK: OnceLock<OriginLock> = OnceLock::new();

/// Call once at start. Does nothing where the front door isn't set up.
pub fn init(ssm: common::public_urls::ssm::Client, lambda: aws_sdk_lambda::Client) {
    let var = |n: &str| std::env::var(n).ok().filter(|v| !v.is_empty());
    if let (Some(parameters), Some(function), Some(scope)) = (
        var("ORIGIN_PARAMETERS"),
        var("FRONT_DOOR_FUNCTION_NAME"),
        var("ORIGIN_SCOPE"),
    ) {
        let _ = LOCK.set(OriginLock::new(Box::new(Aws {
            ssm,
            lambda,
            parameters,
            function,
            scope,
        })));
    }
}

pub async fn guard(req: Request, next: Next) -> Response {
    match LOCK.get() {
        Some(lock) => lock.run(req, next).await,
        None => next.run(req).await,
    }
}

struct Aws {
    ssm: common::public_urls::ssm::Client,
    lambda: aws_sdk_lambda::Client,
    parameters: String,
    function: String,
    scope: String,
}

#[async_trait]
impl Source for Aws {
    async fn settings(&self) -> Result<Settings, String> {
        let out = self
            .ssm
            .get_parameters()
            .names(format!("{}key", self.parameters))
            .names(format!("{}mode", self.parameters))
            .with_decryption(true)
            .send()
            .await
            .map_err(|e| aws_sdk_lambda::error::DisplayErrorContext(&e).to_string())?;
        let value = |end: &str| {
            out.parameters()
                .iter()
                .find(|p| p.name().is_some_and(|n| n.ends_with(end)))
                .and_then(|p| p.value())
                .map(str::to_string)
        };
        Ok(Settings {
            key: value("/key"),
            mode: match value("/mode").as_deref() {
                Some("observe") => Mode::Observe,
                Some("enforce") => Mode::Enforce,
                _ => Mode::Off,
            },
        })
    }

    async fn door_sends_the_key(&self) -> Result<bool, String> {
        let out = self
            .lambda
            .invoke()
            .function_name(&self.function)
            .payload(aws_sdk_lambda::primitives::Blob::new(
                json!({"scope": self.scope}).to_string(),
            ))
            .send()
            .await
            .map_err(|e| aws_sdk_lambda::error::DisplayErrorContext(&e).to_string())?;
        if let Some(e) = out.function_error() {
            return Err(format!("the front door function failed: {e}"));
        }
        let body = out.payload().map(|b| b.as_ref()).unwrap_or(b"");
        serde_json::from_slice::<serde_json::Value>(body)
            .ok()
            .and_then(|v| v["carries"].as_bool())
            .ok_or_else(|| "the front door function gave no answer".to_string())
    }
}

#[cfg(test)]
#[path = "origin_tests.rs"]
mod tests;
