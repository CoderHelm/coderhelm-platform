//! The gateway's side of the billing routes: the context for a request
//! (the hosted runtime, or a test's), the caller from the session, the
//! mutation headers, and the team directory over the gateway's tables. The
//! routes themselves are `common::billing::routes`, shared with the clock
//! suite.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::{json, Value};

pub use common::billing::routes::ctx::*;
use common::billing::routes::error::ApiError;

use super::IntoResp;
use crate::models::Claims;
use crate::AppState;

#[cfg(test)]
tokio::task_local! {
    /// A test's context: `None` plays a self-hosted install.
    pub static TEST_CTX: Option<Arc<Ctx>>;
}

/// The context for this request: 404 on a self-hosted install, or on a
/// hosted one whose Stripe config isn't loaded.
pub async fn ctx(state: &Arc<AppState>) -> Result<Arc<Ctx>, ApiError> {
    #[cfg(test)]
    if let Ok(c) = TEST_CTX.try_with(|c| c.clone()) {
        return c.ok_or_else(ApiError::not_found);
    }
    if common::billing::self_hosted() {
        return Err(ApiError::not_found());
    }
    common::billing::refresh_config().await;
    let rt = common::billing::runtime().ok_or_else(ApiError::not_found)?;
    let cfg = common::billing::config::current().ok_or_else(ApiError::not_found)?;
    let stripe = rt.stripe().ok_or_else(ApiError::not_found)?;
    Ok(Arc::new(Ctx {
        table: rt.table.clone(),
        usage: rt.usage.clone(),
        stripe,
        prices: cfg.prices.clone(),
        publishable_key: cfg.publishable_key.clone(),
        mode: cfg.mode,
        effects: rt.effects(),
        clock: Arc::new(common::billing::reconcile::SystemClock),
        dir: Arc::new(LiveDirectory {
            state: state.clone(),
        }),
        relay: Arc::new(StoredRelayKeep(rt.table.clone())),
    }))
}

/// The caller from the session: a manager only with `billing.manage`, and
/// never in a support view, with an API key or as a connected app.
pub fn caller(claims: &Claims) -> Caller {
    let read_only = claims.support_view.is_some() || claims.api_key.is_some();
    Caller {
        team: claims.team_id.clone(),
        sub: claims.sub.clone(),
        name: claims.display_name(),
        email: claims.email.clone(),
        manages: !read_only && claims.holder().holds(crate::permissions::BILLING_MANAGE),
        read_only,
    }
}

fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

/// The request's `Idempotency-Key`, or empty (the mutation refuses it).
pub fn client_key(headers: &HeaderMap) -> String {
    idempotency_key(header(headers, "Idempotency-Key")).unwrap_or_default()
}

/// The test clock the request names, when it may have one.
pub async fn test_clock(ctx: &Ctx, headers: &HeaderMap) -> Option<String> {
    ctx.test_clock(header(headers, common::billing::config::TEST_CLOCK_HEADER))
        .await
}

/// Runs a mutation once per `Idempotency-Key`; `check_version: false` for
/// the staff routes (they name another team).
pub async fn mutate<F>(
    ctx: &Ctx,
    team: &str,
    headers: &HeaderMap,
    route: &str,
    body: &Value,
    check_version: bool,
    work: F,
) -> Response
where
    F: Future<Output = Result<Reply, ApiError>>,
{
    let h = MutationHeaders {
        idempotency_key: header(headers, "Idempotency-Key"),
        if_match: check_version.then(|| header(headers, "If-Match")),
    };
    match run_once(ctx, team, h, route, body, work).await {
        Ok(r) => r.into_response(),
        Err(e) => e.into_response(),
    }
}

/// A support ticket from this person; its id (the refund request).
pub async fn open_ticket(
    state: &Arc<AppState>,
    claims: &Claims,
    subject: &str,
    body: &str,
) -> Result<String, String> {
    let req: crate::routes::support::NewTicket = serde_json::from_value(json!({
        "subject": subject, "body": body, "page": "/settings/billing",
    }))
    .map_err(|e| e.to_string())?;
    let out = crate::routes::support::create_handler(
        axum::extract::State(state.clone()),
        axum::Extension(claims.clone()),
        HeaderMap::new(),
        Json(req),
    )
    .await;
    let resp = IntoResponse::into_response(out);
    if !resp.status().is_success() {
        return Err(format!("ticket refused: {}", resp.status()));
    }
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .map_err(|e| e.to_string())?;
    let v: Value = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
    v.pointer("/ticket/id")
        .or_else(|| v.get("id"))
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| "ticket id missing".to_string())
}

// ── The live directory ──────────────────────────────────────────────────────

pub struct LiveDirectory {
    pub state: Arc<AppState>,
}

fn attr(i: &HashMap<String, aws_sdk_dynamodb::types::AttributeValue>, k: &str) -> String {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

#[async_trait::async_trait]
impl Directory for LiveDirectory {
    async fn team_name(&self, team: &str) -> String {
        let r = self
            .state
            .dynamo
            .get_item()
            .table_name(&self.state.config.table_name)
            .key(
                "pk",
                aws_sdk_dynamodb::types::AttributeValue::S(team.into()),
            )
            .key(
                "sk",
                aws_sdk_dynamodb::types::AttributeValue::S("META".into()),
            )
            .send()
            .await;
        r.ok()
            .and_then(|o| o.item)
            .map(|i| {
                [attr(&i, "name"), attr(&i, "github_org")]
                    .into_iter()
                    .find(|s| !s.is_empty())
                    .unwrap_or_default()
            })
            .unwrap_or_default()
    }

    async fn install_info(
        &self,
        install: &str,
    ) -> Option<common::billing::routes::ctx::InstallInfo> {
        let r = self
            .state
            .dynamo
            .get_item()
            .table_name(&self.state.config.settings_table_name)
            .key(
                "pk",
                aws_sdk_dynamodb::types::AttributeValue::S(format!("HYBRID#{install}")),
            )
            .key(
                "sk",
                aws_sdk_dynamodb::types::AttributeValue::S("INSTALL".into()),
            )
            .send()
            .await
            .ok()?;
        let i = r.item?;
        let name = attr(&i, "name");
        Some(common::billing::routes::ctx::InstallInfo {
            address: if name.is_empty() {
                String::new()
            } else {
                common::hybrid::names::hostname(&name)
            },
            cloudfront: attr(&i, "cloudfront"),
            version: attr(&i, "version"),
        })
    }

    async fn members(&self, team: &str) -> Result<Vec<Member>, String> {
        let items = crate::routes::users::team_items(&self.state, team)
            .await
            .map_err(|_| "members not read".to_string())?;
        let mut out = Vec::new();
        for i in items {
            if attr(&i, "status") == "invited" {
                continue;
            }
            let role = match attr(&i, "role") {
                r if r.is_empty() => "member".to_string(),
                r => r,
            };
            let holder = crate::routes::roles::holder_for_role(&self.state, team, &role).await;
            let email = attr(&i, "email");
            let name = [attr(&i, "name"), attr(&i, "github_login"), email.clone()]
                .into_iter()
                .find(|s| !s.is_empty())
                .unwrap_or_default();
            out.push(Member {
                id: attr(&i, "sk"),
                name,
                email,
                manages: holder.holds(crate::permissions::BILLING_MANAGE),
            });
        }
        Ok(out)
    }

    async fn repos(&self, team: &str) -> Vec<String> {
        let r = self
            .state
            .dynamo
            .query()
            .table_name(&self.state.config.repos_table_name)
            .key_condition_expression("pk = :pk AND begins_with(sk, :prefix)")
            .expression_attribute_values(
                ":pk",
                aws_sdk_dynamodb::types::AttributeValue::S(team.into()),
            )
            .expression_attribute_values(
                ":prefix",
                aws_sdk_dynamodb::types::AttributeValue::S("REPO#".into()),
            )
            .send()
            .await;
        match r {
            Ok(out) => out.items().iter().map(|i| attr(i, "sk")).collect(),
            Err(_) => Vec::new(),
        }
    }

    async fn active_repos(&self, team: &str) -> u64 {
        let r = self
            .state
            .dynamo
            .query()
            .table_name(&self.state.config.repos_table_name)
            .key_condition_expression("pk = :pk AND begins_with(sk, :prefix)")
            .expression_attribute_values(
                ":pk",
                aws_sdk_dynamodb::types::AttributeValue::S(team.into()),
            )
            .expression_attribute_values(
                ":prefix",
                aws_sdk_dynamodb::types::AttributeValue::S("REPO#".into()),
            )
            .send()
            .await;
        match r {
            Ok(out) => out
                .items()
                .iter()
                .filter(|i| {
                    i.get("enabled")
                        .and_then(|v| v.as_bool().ok())
                        .copied()
                        .unwrap_or(false)
                })
                .count() as u64,
            Err(_) => 0,
        }
    }

    async fn fetch(&self, url: &str) -> Result<Vec<u8>, String> {
        let ok = url.starts_with("https://") && url.contains(".stripe.com/");
        if !ok {
            return Err("not a Stripe file".into());
        }
        let r = self
            .state
            .http
            .get(url)
            .timeout(Duration::from_secs(20))
            .send()
            .await
            .map_err(|e| e.without_url().to_string())?;
        if !r.status().is_success() {
            return Err(format!("file answered {}", r.status()));
        }
        r.bytes()
            .await
            .map(|b| b.to_vec())
            .map_err(|e| e.without_url().to_string())
    }

    async fn put_private(
        &self,
        key: &str,
        bytes: Vec<u8>,
        content_type: &str,
    ) -> Result<(), String> {
        self.state
            .s3
            .put_object()
            .bucket(&self.state.config.bucket_name)
            .key(key)
            .content_type(content_type)
            .server_side_encryption(aws_sdk_s3::types::ServerSideEncryption::AwsKms)
            .body(bytes.into())
            .send()
            .await
            .map(|_| ())
            .map_err(|e| aws_sdk_s3::error::DisplayErrorContext(&e).to_string())
    }

    async fn signed_url(&self, key: &str, secs: u64) -> Result<String, String> {
        let cfg = aws_sdk_s3::presigning::PresigningConfig::expires_in(Duration::from_secs(secs))
            .map_err(|e| e.to_string())?;
        let req = self
            .state
            .s3
            .get_object()
            .bucket(&self.state.config.bucket_name)
            .key(key)
            .presigned(cfg)
            .await
            .map_err(|e| e.to_string())?;
        Ok(req.uri().to_string())
    }
}
