//! The hosted side of CoderHelm's mail relay (`/hybrid/email*`, CoderHelm's
//! own deployment only; 404 everywhere else).
//!
//! An install that chose "Send email through CoderHelm" signs each request
//! with its registration secret, as for every hybrid call. The rules
//! (templates, recipients, limits, pausing) are in `common::mail`; this file
//! loads what they need and writes what they decide. Records live under the
//! install's `HYBRID#<install>` partition on the settings table: listed
//! addresses as salted hashes (`EMAILTO#`), suppressed ones (`EMAILSUPPRESS#`),
//! used request ids (`EMAILREQ#`, short TTL), counters (`EMAILDAY#`,
//! `EMAILMIN#`), the pause (`EMAILPAUSE`) and delivery records with the
//! template id, a redacted address and the status (3-day TTL). Nothing
//! keeps a rendered email or a parameter.

use std::collections::HashMap;
use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::{
    body::Bytes,
    extract::{OriginalUri, Path, State},
    http::{HeaderMap, Method, StatusCode},
    Extension, Json,
};
use common::deliveries::{self, Delivery, Direction, Status};
use common::hybrid::relay as hybrid_relay;
use common::mail::{relay, stats, templates, whats_new};
use serde_json::{json, Value};
use tracing::{info, warn};

use super::hybrid::{audit, fail, master, not_here, operator, signed, Install};
use crate::models::Claims;
use crate::AppState;

type Reply = Result<Json<Value>, (StatusCode, Json<Value>)>;

fn not_admin(c: StatusCode) -> (StatusCode, Json<Value>) {
    fail(c, "forbidden", "Platform admins only.")
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn n(v: i64) -> AttributeValue {
    AttributeValue::N(v.to_string())
}

fn epoch() -> i64 {
    chrono::Utc::now().timestamp()
}

fn refuse(r: relay::Refusal) -> (StatusCode, Json<Value>) {
    fail(
        StatusCode::from_u16(r.status()).unwrap_or(StatusCode::FORBIDDEN),
        r.code(),
        r.message(),
    )
}

fn unavailable() -> (StatusCode, Json<Value>) {
    fail(
        StatusCode::SERVICE_UNAVAILABLE,
        "store_unavailable",
        "Try again in a minute.",
    )
}

/// The relay's sender (`HYBRID_EMAIL_FROM`), set only on the hosted side.
fn relay_from() -> Option<String> {
    std::env::var("HYBRID_EMAIL_FROM")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| relay::valid_address(v))
}

/// The hosts an install's links may point at: its CloudFront address and
/// its CoderHelm name, both verified.
pub fn own_hosts(i: &Install) -> Vec<String> {
    i.origins()
        .iter()
        .map(|o| o.trim_start_matches("https://").to_string())
        .collect()
}

/// The install's address for the body and footer: its own domain while
/// the relay's proof on it is fresh, else its CoderHelm name, else (only
/// then) its CloudFront address, where its links go. Never the From line
/// ([`relay::sender_label`]).
pub fn install_host(i: &Install, domain: Option<&relay::CustomDomain>, now: i64) -> String {
    if let Some(d) = domain.and_then(|d| relay::fresh_domain(d, now)) {
        return d;
    }
    if i.name.is_empty() {
        i.cloudfront.clone()
    } else {
        common::hybrid::names::hostname(&i.name)
    }
}

fn name_host(i: &Install) -> Option<String> {
    (!i.name.is_empty()).then(|| common::hybrid::names::hostname(&i.name))
}

/// The install's daily quota, lower while it is new.
fn day_quota(i: &Install) -> u64 {
    let verified = chrono::DateTime::parse_from_rfc3339(&i.verified_at)
        .ok()
        .map(|t| t.timestamp());
    relay::day_quota(verified, epoch())
}

/// Whether an install may send through the relay: a CoderHelm operator
/// approved it, or a hosted team linked a GitHub organization to it (a team
/// that installed CoderHelm's GitHub App and chose this install). A bare
/// registration (anyone with a CloudFront address can make one) never can.
async fn relay_allowed<F, Fut>(install: &Install, links: F) -> bool
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Vec<common::hybrid::broker::GithubLink>>,
{
    install.relay_approved || !links().await.is_empty()
}

/// A day's counter shared by every install (`RELAY#ALL`), atomically capped.
async fn count_all(
    state: &AppState,
    sk: &str,
    max: u64,
) -> Result<bool, (StatusCode, Json<Value>)> {
    let u = state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s("RELAY#ALL"))
        .key("sk", s(sk))
        .update_expression("ADD #f :one SET #t = if_not_exists(#t, :ttl)")
        .expression_attribute_names("#f", "sent")
        .expression_attribute_names("#t", "ttl")
        .expression_attribute_values(":one", AttributeValue::N("1".into()))
        .expression_attribute_values(":ttl", n(epoch() + 2 * 86_400))
        .condition_expression("attribute_not_exists(#f) OR #f <= :room")
        .expression_attribute_values(
            ":room",
            AttributeValue::N(max.saturating_sub(1).to_string()),
        )
        .send()
        .await;
    match u {
        Ok(_) => Ok(true),
        Err(e) => {
            let text = aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string();
            if text.contains("ConditionalCheckFailed") {
                Ok(false)
            } else {
                warn!(error = %text, "email relay: shared counter failed");
                Err(unavailable())
            }
        }
    }
}

/// An address's key for the relay-wide per-address counter: keyed with the
/// hosted master secret (never a plain hash anyone could reverse with a
/// list of addresses), and only the first 32 hex characters.
fn address_key(state: &AppState, to: &str) -> Option<String> {
    use hmac::Mac;
    let master = super::hybrid::master(state)?;
    let mut m = hmac::Hmac::<sha2::Sha256>::new_from_slice(master.as_bytes()).ok()?;
    m.update(b"relay-recipient:");
    m.update(relay::normalize(to).as_bytes());
    Some(hex::encode(m.finalize().into_bytes())[..32].to_string())
}

/// A verified, active install that signed the request, and its relay sender.
async fn verified(
    state: &AppState,
    headers: &HeaderMap,
    method: &Method,
    uri: &OriginalUri,
    body: &[u8],
) -> Result<(Install, String), (StatusCode, Json<Value>)> {
    let install = signed(state, headers, method, uri, body).await?;
    let from = relay_from().ok_or_else(not_here)?;
    if !install.verified() {
        return Err(refuse(relay::Refusal::NotVerified));
    }
    if !relay_allowed(&install, || super::hybrid::github_links(state, &install.id)).await {
        return Err(refuse(relay::Refusal::NotApproved));
    }
    Ok((install, from))
}

/// Remembers a request id once; a second use is refused.
async fn first_use(
    state: &AppState,
    install: &str,
    id: &str,
) -> Result<(), (StatusCode, Json<Value>)> {
    if !relay::valid_request_id(id) {
        return Err(refuse(relay::Refusal::BadRequest));
    }
    let put = state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", s(&hybrid_relay::install_pk(install)))
        .item("sk", s(&relay::request_sk(id)))
        .item("ttl", n(epoch() + relay::REPLAY_TTL_SECS))
        .condition_expression("attribute_not_exists(pk)")
        .send()
        .await;
    match put {
        Ok(_) => Ok(()),
        Err(e) => {
            let text = aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string();
            if text.contains("ConditionalCheckFailed") {
                Err(refuse(relay::Refusal::Replayed))
            } else {
                warn!(error = %text, "email relay: replay record failed");
                Err(unavailable())
            }
        }
    }
}

async fn get(
    state: &AppState,
    install: &str,
    sk: &str,
) -> Result<Option<HashMap<String, AttributeValue>>, (StatusCode, Json<Value>)> {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s(&hybrid_relay::install_pk(install)))
        .key("sk", s(sk))
        .consistent_read(true)
        .send()
        .await
        .map(|r| r.item().cloned())
        .map_err(|e| {
            warn!(error = %e, "email relay: read failed");
            unavailable()
        })
}

fn kind_of(item: Option<&HashMap<String, AttributeValue>>) -> Option<relay::RecipientKind> {
    item?
        .get("kind")
        .and_then(|v| v.as_s().ok())
        .and_then(|k| relay::RecipientKind::parse(k))
}

/// Adds one to a counter unless it already reached `max`.
async fn count_up(
    state: &AppState,
    install: &str,
    sk: &str,
    field: &str,
    by: u64,
    max: Option<u64>,
    ttl_secs: i64,
) -> Result<bool, (StatusCode, Json<Value>)> {
    let mut u = state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s(&hybrid_relay::install_pk(install)))
        .key("sk", s(sk))
        .update_expression("ADD #f :by SET #t = if_not_exists(#t, :ttl)")
        .expression_attribute_names("#f", field)
        .expression_attribute_names("#t", "ttl")
        .expression_attribute_values(":by", AttributeValue::N(by.to_string()))
        .expression_attribute_values(":ttl", n(epoch() + ttl_secs));
    if let Some(max) = max {
        u = u
            .condition_expression("attribute_not_exists(#f) OR #f <= :room")
            .expression_attribute_values(
                ":room",
                AttributeValue::N(max.saturating_sub(by).to_string()),
            );
    }
    match u.send().await {
        Ok(_) => Ok(true),
        Err(e) => {
            let text = aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string();
            if text.contains("ConditionalCheckFailed") {
                Ok(false)
            } else {
                warn!(error = %text, "email relay: counter failed");
                Err(unavailable())
            }
        }
    }
}

fn today() -> String {
    chrono::Utc::now().format("%Y-%m-%d").to_string()
}

fn this_minute() -> String {
    chrono::Utc::now().format("%Y%m%d%H%M").to_string()
}

async fn record(state: &AppState, install: &str, d: &Delivery) {
    // Delivery metadata only, kept a short while.
    let mut item = deliveries::to_item(&hybrid_relay::install_pk(install), d, epoch());
    item.insert("ttl".into(), n(epoch() + relay::DELIVERY_TTL_SECS));
    let _ = state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .set_item(Some(item))
        .send()
        .await
        .map_err(|e| warn!(error = %e, "email relay: delivery record failed"));
}

/// The delivery record for one relayed email: template id, redacted
/// address, status. Never a parameter. Timed from `received`, when the
/// install's request arrived, to sent or refused.
pub fn relay_delivery(
    template: &str,
    to: &str,
    outcome: Result<(), &str>,
    received: deliveries::Clock,
) -> Delivery {
    let mut d = Delivery::new(
        Direction::Outbound,
        "email_relay",
        &format!("email.{template}"),
        &relay::redact(to),
    )
    .since(received);
    match outcome {
        Ok(()) => d.finish(Status::Handled, "Sent", ""),
        Err(code) => d.finish(Status::Failed, "Not sent", code),
    }
    d
}

/// POST /hybrid/email (signed): one email from a template.
pub async fn send(
    State(state): State<Arc<AppState>>,
    method: Method,
    uri: OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> Reply {
    let received = deliveries::Clock::start();
    let (install, from) = verified(&state, &headers, &method, &uri, &body).await?;
    // Email through CoderHelm is a billed part of the relay (spec 8.5).
    super::hybrid_billing::gate(&state, &headers, &install).await?;
    let req: relay::SendRequest =
        serde_json::from_slice(&body).map_err(|_| refuse(relay::Refusal::BadRequest))?;
    let fail_with = |code: &str| relay_delivery(&req.template, &req.to, Err(code), received);
    let domain = custom_domain(&state, &install.id).await?;
    let hosts = relay::link_hosts(&own_hosts(&install), domain.as_ref(), epoch());
    let (template, values) = match templates::check(&req.template, &req.params, &hosts, true) {
        Ok(v) => v,
        Err(r) => {
            record(&state, &install.id, &fail_with(r.code())).await;
            return Err(fail(StatusCode::BAD_REQUEST, r.code(), &r.message()));
        }
    };
    // "What's new": every word comes from the release's own notes, which
    // the relay reads itself; the install names only which ones.
    let mut values = values;
    if template.id == "whats_new" {
        let app = format!(
            "https://{}",
            install_host(&install, domain.as_ref(), epoch())
        );
        let found = match whats_new::fetch(&state.http, values.get("version")).await {
            Some(notes) => whats_new::fill(&mut values, &notes, &app, false),
            None => 0,
        };
        if found == 0 {
            record(&state, &install.id, &fail_with("nothing_new")).await;
            return Err(fail(
                StatusCode::UNPROCESSABLE_ENTITY,
                "nothing_new",
                "None of these changes are in that release's notes, or its notes can't be read.",
            ));
        }
    }
    first_use(&state, &install.id, &req.request_id).await?;
    let hash = relay::recipient_hash(&install.id, &req.to);
    let listing = relay::Listing {
        recipient: kind_of(
            get(&state, &install.id, &relay::recipient_sk(&hash))
                .await?
                .as_ref(),
        ),
        suppressed: get(&state, &install.id, &relay::suppressed_sk(&hash))
            .await?
            .is_some(),
    };
    let paused = get(&state, &install.id, relay::PAUSE_SK).await?.is_some();
    if let Err(r) = relay::may_send(&req.to, &listing, paused) {
        record(&state, &install.id, &fail_with(r.code())).await;
        return Err(refuse(r));
    }
    if !count_up(
        &state,
        &install.id,
        &relay::minute_sk(&this_minute()),
        "sent",
        1,
        Some(relay::PER_MINUTE),
        300,
    )
    .await?
    {
        record(
            &state,
            &install.id,
            &fail_with(relay::Refusal::RateLimited.code()),
        )
        .await;
        return Err(refuse(relay::Refusal::RateLimited));
    }
    if !count_up(
        &state,
        &install.id,
        &relay::day_sk(&today()),
        "sent",
        1,
        Some(day_quota(&install)),
        40 * 86_400,
    )
    .await?
    {
        record(
            &state,
            &install.id,
            &fail_with(relay::Refusal::QuotaReached.code()),
        )
        .await;
        return Err(refuse(relay::Refusal::QuotaReached));
    }
    // Per address: from this install, and from every install together; and
    // the relay's own day across every install.
    let per_address = count_up(
        &state,
        &install.id,
        &format!("EMAILRCPT#{}#{}", today(), &hash[..32]),
        "sent",
        1,
        Some(relay::PER_RECIPIENT_PER_DAY),
        2 * 86_400,
    )
    .await?;
    let all_address = match address_key(&state, &req.to) {
        Some(k) => {
            count_all(
                &state,
                &format!("RCPT#{}#{k}", today()),
                relay::PER_RECIPIENT_ALL_PER_DAY,
            )
            .await?
        }
        None => false,
    };
    if !per_address || !all_address {
        record(
            &state,
            &install.id,
            &fail_with(relay::Refusal::RecipientLimit.code()),
        )
        .await;
        return Err(refuse(relay::Refusal::RecipientLimit));
    }
    if !count_all(&state, &format!("DAY#{}", today()), relay::ALL_PER_DAY).await? {
        warn!("email relay: the relay-wide daily cap was reached");
        record(
            &state,
            &install.id,
            &fail_with(relay::Refusal::QuotaReached.code()),
        )
        .await;
        return Err(refuse(relay::Refusal::QuotaReached));
    }
    // The footer names an install admin only when they are a listed admin.
    let contact = match req.contact.as_deref().filter(|c| relay::valid_address(c)) {
        Some(c) => {
            let k = kind_of(
                get(
                    &state,
                    &install.id,
                    &relay::recipient_sk(&relay::recipient_hash(&install.id, c)),
                )
                .await?
                .as_ref(),
            );
            (k == Some(relay::RecipientKind::Admin)).then(|| relay::normalize(c))
        }
        None => None,
    };
    let host = install_host(&install, domain.as_ref(), epoch());
    let label = relay::sender_label(
        req.org.as_deref(),
        domain.as_ref(),
        name_host(&install).as_deref(),
        epoch(),
    );
    let email = templates::render(
        template,
        &values,
        &host,
        contact.as_deref(),
        label.as_deref(),
    );
    let display = relay::display_name(label.as_deref());
    let sender = RelaySender {
        from: &from,
        display: &display,
        reply_to: contact.as_deref(),
    };
    let sent = send_ses(&state, &sender, &req.to, &email, &install.id, template.id).await;
    let d = relay_delivery(
        template.id,
        &req.to,
        sent.as_ref().map(|_| ()).map_err(|_| "email_failed"),
        received,
    );
    record(&state, &install.id, &d).await;
    match sent {
        Ok(()) => {
            info!(install = %install.id, template = template.id, "email relay: sent");
            Ok(Json(json!({ "ok": true, "delivery_id": d.id })))
        }
        Err(e) => {
            warn!(install = %install.id, template = template.id, error = %e, "email relay: SES refused");
            Err(fail(
                StatusCode::BAD_GATEWAY,
                "email_failed",
                "CoderHelm's mail service couldn't send it. Try again later.",
            ))
        }
    }
}

/// Sends a written email from the relay's sender, tagged with the install
/// so bounces and complaints find their way back.
/// Who a relayed email is from, and where replies go.
pub struct RelaySender<'a> {
    pub from: &'a str,
    pub display: &'a str,
    pub reply_to: Option<&'a str>,
}

pub async fn send_ses(
    state: &AppState,
    sender: &RelaySender<'_>,
    to: &str,
    email: &templates::Rendered,
    install_id: &str,
    template: &str,
) -> Result<(), String> {
    use aws_sdk_sesv2::types::{Body, Content, Destination, EmailContent, Message, MessageTag};
    let c = |v: &str| {
        Content::builder()
            .data(v)
            .charset("UTF-8")
            .build()
            .map_err(|e| e.to_string())
    };
    let message = Message::builder()
        .subject(c(&email.subject)?)
        .body(
            Body::builder()
                .text(c(&email.text)?)
                .html(c(&email.html)?)
                .build(),
        )
        .build();
    let tag = |k: &str, v: &str| {
        MessageTag::builder()
            .name(k)
            .value(v)
            .build()
            .map_err(|e| e.to_string())
    };
    let mut req = state
        .ses
        .send_email()
        .from_email_address(relay::from_header(sender.display, sender.from))
        .destination(Destination::builder().to_addresses(to).build())
        .content(EmailContent::builder().simple(message).build())
        .email_tags(tag(relay::INSTALL_TAG, install_id)?)
        .email_tags(tag(relay::TEMPLATE_TAG, template)?);
    // Replies reach the install's admin, a person, not the relay's
    // no-reply sender. Only a listed admin of the install (checked above).
    if let Some(r) = sender.reply_to.filter(|r| relay::valid_address(r)) {
        req = req.reply_to_addresses(r);
    }
    if let Ok(set) = std::env::var("HYBRID_EMAIL_CONFIG_SET") {
        if !set.trim().is_empty() {
            req = req.configuration_set_name(set.trim());
        }
    }
    req.send()
        .await
        .map(|_| ())
        .map_err(|e| aws_sdk_sesv2::error::DisplayErrorContext(&e).to_string())
}

/// POST /hybrid/email/recipients (signed): list or unlist addresses.
pub async fn recipients(
    State(state): State<Arc<AppState>>,
    method: Method,
    uri: OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> Reply {
    let (install, _) = verified(&state, &headers, &method, &uri, &body).await?;
    let req: relay::RecipientsRequest =
        serde_json::from_slice(&body).map_err(|_| refuse(relay::Refusal::BadRequest))?;
    first_use(&state, &install.id, &req.request_id).await?;
    let by_hash = relay::recipient_hash(&install.id, &req.by);
    let by_kind = kind_of(
        get(&state, &install.id, &relay::recipient_sk(&by_hash))
            .await?
            .as_ref(),
    );
    let list_meta = get(&state, &install.id, LIST_SK).await?;
    let spent = bootstrap_spent(list_meta.as_ref());
    let day = get(&state, &install.id, &relay::day_sk(&today())).await?;
    let new_today = day
        .as_ref()
        .and_then(|i| i.get("new_recipients"))
        .and_then(|v| v.as_n().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    let verified_at = chrono::DateTime::parse_from_rfc3339(&install.verified_at)
        .ok()
        .map(|t| t.timestamp());
    let new_install = relay::is_new_install(verified_at, epoch());
    relay::may_list(&req, by_kind, spent, new_today, new_install).map_err(|r| {
        // Logged, so a refusal can be found from this side too (no address).
        info!(install = %install.id, code = r.code(), "email relay: listing refused");
        refuse(r)
    })?;
    let mut bootstrap = !spent && relay::bootstrap_request(&req);
    if bootstrap && !claim_bootstrap(&state, &install.id).await? {
        // Another request took the first listing meanwhile: this one is an
        // ordinary listing.
        relay::may_list(&req, by_kind, true, new_today, new_install).map_err(refuse)?;
        bootstrap = false;
    }
    // How many of these addresses are new, counted against today's limit in
    // one conditional write before anything is listed: parallel requests
    // can't each slot under it (the check above read the count earlier).
    let mut fresh = 0u64;
    for r in &req.add {
        let hash = relay::recipient_hash(&install.id, &r.email);
        if get(&state, &install.id, &relay::recipient_sk(&hash))
            .await?
            .is_none()
        {
            fresh += 1;
        }
    }
    if fresh > 0 {
        let limit = if bootstrap {
            if new_install {
                relay::NEW_INSTALL_BOOTSTRAP as u64
            } else {
                relay::BOOTSTRAP_RECIPIENTS as u64
            }
        } else {
            relay::NEW_RECIPIENTS_PER_DAY
        };
        if !count_up(
            &state,
            &install.id,
            &relay::day_sk(&today()),
            "new_recipients",
            fresh,
            Some(limit),
            40 * 86_400,
        )
        .await?
        {
            return Err(refuse(relay::Refusal::TooManyNew));
        }
    }

    let cipher = common::mcp_credentials::Kms {
        client: &state.kms,
        key_id: &state.config.secrets_key_id,
    };
    let (mut added, mut admins) = (0u64, 0i64);
    for r in &req.add {
        let hash = relay::recipient_hash(&install.id, &r.email);
        let existing = kind_of(
            get(&state, &install.id, &relay::recipient_sk(&hash))
                .await?
                .as_ref(),
        );
        // An admin stays an admin; an invite becomes a member.
        let kind = match (existing, r.kind) {
            (Some(relay::RecipientKind::Admin), _) => relay::RecipientKind::Admin,
            (_, k) => k,
        };
        let mut put = state
            .dynamo
            .put_item()
            .table_name(&state.config.settings_table_name)
            .item("pk", s(&hybrid_relay::install_pk(&install.id)))
            .item("sk", s(&relay::recipient_sk(&hash)))
            .item("kind", s(kind.as_str()))
            .item("added_at", s(&chrono::Utc::now().to_rfc3339()));
        if kind == relay::RecipientKind::Admin {
            // Admins' addresses are kept sealed, only to tell them when
            // the relay pauses.
            if let Ok(sealed) = seal_admin(&cipher, &install.id, &r.email).await {
                put = put.item("sealed", s(&sealed));
            }
            if existing != Some(relay::RecipientKind::Admin) {
                admins += 1;
            }
        }
        put.send().await.map_err(|e| {
            warn!(error = %e, "email relay: list write failed");
            unavailable()
        })?;
        if existing.is_none() {
            added += 1;
        }
    }
    let mut removed = 0u64;
    for e in &req.remove {
        let hash = relay::recipient_hash(&install.id, e);
        if kind_of(
            get(&state, &install.id, &relay::recipient_sk(&hash))
                .await?
                .as_ref(),
        ) == Some(relay::RecipientKind::Admin)
        {
            admins -= 1;
        }
        let _ = state
            .dynamo
            .delete_item()
            .table_name(&state.config.settings_table_name)
            .key("pk", s(&hybrid_relay::install_pk(&install.id)))
            .key("sk", s(&relay::recipient_sk(&hash)))
            .send()
            .await;
        removed += 1;
    }
    if admins != 0 {
        let _ = state
            .dynamo
            .update_item()
            .table_name(&state.config.settings_table_name)
            .key("pk", s(&hybrid_relay::install_pk(&install.id)))
            .key("sk", s(LIST_SK))
            .update_expression("ADD admins :d SET opted_in_at = if_not_exists(opted_in_at, :now)")
            .expression_attribute_values(":d", n(admins))
            .expression_attribute_values(":now", s(&chrono::Utc::now().to_rfc3339()))
            .send()
            .await;
    }
    // Counts and a hash of who stood behind it; never an address.
    audit(
        &state,
        &install.id,
        "email_recipients",
        json!({ "by": &by_hash[..16], "added": added, "removed": removed }),
    )
    .await;
    Ok(Json(
        json!({ "ok": true, "added": added, "removed": removed }),
    ))
}

/// POST /hybrid/email/admins (signed): the install's admins, in full. Each
/// becomes a listed admin; a listed admin it no longer names becomes a
/// member. New addresses count against the day's new-address limit.
pub async fn admins(
    State(state): State<Arc<AppState>>,
    method: Method,
    uri: OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> Reply {
    let (install, _) = verified(&state, &headers, &method, &uri, &body).await?;
    let req: relay::AdminsRequest =
        serde_json::from_slice(&body).map_err(|_| refuse(relay::Refusal::BadRequest))?;
    first_use(&state, &install.id, &req.request_id).await?;
    let list_meta = get(&state, &install.id, LIST_SK).await?;
    relay::may_sync_admins(&req, bootstrap_spent(list_meta.as_ref())).map_err(|r| {
        info!(install = %install.id, code = r.code(), "email relay: admin sync refused");
        refuse(r)
    })?;
    let mut named: Vec<(String, String)> = req
        .admins
        .iter()
        .map(|a| (relay::recipient_hash(&install.id, a), relay::normalize(a)))
        .collect();
    named.sort();
    named.dedup_by(|a, b| a.0 == b.0);

    // What is listed now, in one pass over the install's list.
    let listed = listed_kinds(&state, &install.id).await?;
    let fresh = named
        .iter()
        .filter(|(h, _)| !listed.contains_key(h))
        .count() as u64;
    if fresh > 0
        && !count_up(
            &state,
            &install.id,
            &relay::day_sk(&today()),
            "new_recipients",
            fresh,
            Some(relay::NEW_RECIPIENTS_PER_DAY),
            40 * 86_400,
        )
        .await?
    {
        return Err(refuse(relay::Refusal::TooManyNew));
    }

    let cipher = common::mcp_credentials::Kms {
        client: &state.kms,
        key_id: &state.config.secrets_key_id,
    };
    let mut promoted = 0u64;
    for (hash, email) in &named {
        if listed.get(hash) == Some(&relay::RecipientKind::Admin) {
            continue;
        }
        let mut put = state
            .dynamo
            .put_item()
            .table_name(&state.config.settings_table_name)
            .item("pk", s(&hybrid_relay::install_pk(&install.id)))
            .item("sk", s(&relay::recipient_sk(hash)))
            .item("kind", s(relay::RecipientKind::Admin.as_str()))
            .item("added_at", s(&chrono::Utc::now().to_rfc3339()));
        if let Ok(sealed) = seal_admin(&cipher, &install.id, email).await {
            put = put.item("sealed", s(&sealed));
        }
        put.send().await.map_err(|e| {
            warn!(error = %e, "email relay: admin write failed");
            unavailable()
        })?;
        promoted += 1;
    }
    let listed_admins: Vec<String> = listed
        .iter()
        .filter(|(_, k)| **k == relay::RecipientKind::Admin)
        .map(|(h, _)| h.clone())
        .collect();
    let hashes: Vec<String> = named.iter().map(|(h, _)| h.clone()).collect();
    let demote = relay::admins_to_demote(&listed_admins, &hashes);
    for hash in &demote {
        state
            .dynamo
            .update_item()
            .table_name(&state.config.settings_table_name)
            .key("pk", s(&hybrid_relay::install_pk(&install.id)))
            .key("sk", s(&relay::recipient_sk(hash)))
            .update_expression("SET kind = :m REMOVE sealed")
            .expression_attribute_values(":m", s(relay::RecipientKind::Member.as_str()))
            .send()
            .await
            .map_err(|e| {
                warn!(error = %e, "email relay: admin demote failed");
                unavailable()
            })?;
    }
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s(&hybrid_relay::install_pk(&install.id)))
        .key("sk", s(LIST_SK))
        .update_expression("SET admins = :n")
        .expression_attribute_values(":n", n(named.len() as i64))
        .send()
        .await;
    audit(
        &state,
        &install.id,
        "email_admins",
        json!({ "admins": named.len(), "promoted": promoted, "demoted": demote.len() }),
    )
    .await;
    Ok(Json(json!({
        "ok": true,
        "admins": named.len(),
        "promoted": promoted,
        "demoted": demote.len(),
    })))
}

/// Every listed address's kind, by hash.
async fn listed_kinds(
    state: &AppState,
    install: &str,
) -> Result<HashMap<String, relay::RecipientKind>, (StatusCode, Json<Value>)> {
    let mut out = HashMap::new();
    let mut start = None;
    loop {
        let r = state
            .dynamo
            .query()
            .table_name(&state.config.settings_table_name)
            .key_condition_expression("pk = :p AND begins_with(sk, :s)")
            .expression_attribute_values(":p", s(&hybrid_relay::install_pk(install)))
            .expression_attribute_values(":s", s(&relay::recipient_sk("")))
            .consistent_read(true)
            .set_exclusive_start_key(start.take())
            .send()
            .await
            .map_err(|e| {
                warn!(error = %e, "email relay: list read failed");
                unavailable()
            })?;
        for i in r.items() {
            let hash = i
                .get("sk")
                .and_then(|v| v.as_s().ok())
                .and_then(|sk| sk.strip_prefix(&relay::recipient_sk("")))
                .map(str::to_string);
            if let (Some(h), Some(k)) = (hash, kind_of(Some(i))) {
                out.insert(h, k);
            }
        }
        match r.last_evaluated_key() {
            Some(k) => start = Some(k.clone()),
            None => break,
        }
    }
    Ok(out)
}

/// The install's list record: admin count, when it opted in, and when its
/// one first listing happened.
const LIST_SK: &str = "EMAILLIST";

/// Whether the install already had its first listing. `bootstrapped_at` is
/// written once and never removed; installs from before it count as having
/// had it once they ever listed an admin (`opted_in_at`, also never removed).
pub fn bootstrap_spent(list: Option<&HashMap<String, AttributeValue>>) -> bool {
    list.is_some_and(|i| {
        i.contains_key("bootstrapped_at")
            || i.contains_key("opted_in_at")
            || i.get("admins")
                .and_then(|v| v.as_n().ok())
                .and_then(|v| v.parse::<i64>().ok())
                .is_some_and(|n| n > 0)
    })
}

/// Takes the install's one first listing. False when it was already taken.
async fn claim_bootstrap(
    state: &AppState,
    install: &str,
) -> Result<bool, (StatusCode, Json<Value>)> {
    let r = state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s(&hybrid_relay::install_pk(install)))
        .key("sk", s(LIST_SK))
        .update_expression("SET bootstrapped_at = :now")
        .condition_expression("attribute_not_exists(bootstrapped_at)")
        .expression_attribute_values(":now", s(&chrono::Utc::now().to_rfc3339()))
        .send()
        .await;
    match r {
        Ok(_) => Ok(true),
        Err(e) => {
            let text = aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string();
            if text.contains("ConditionalCheckFailed") {
                Ok(false)
            } else {
                warn!(error = %text, "email relay: first listing claim failed");
                Err(unavailable())
            }
        }
    }
}

async fn seal_admin(
    cipher: &dyn common::mcp_credentials::Cipher,
    install: &str,
    email: &str,
) -> Result<String, String> {
    use base64::Engine;
    let ctx = relay::admin_context(install);
    let blob = cipher
        .encrypt(ctx, relay::normalize(email).as_bytes())
        .await?;
    Ok(base64::engine::general_purpose::STANDARD.encode(blob))
}

/// The install's own domain, as last asked for and proved.
async fn custom_domain(
    state: &AppState,
    install: &str,
) -> Result<Option<relay::CustomDomain>, (StatusCode, Json<Value>)> {
    Ok(get(state, install, relay::DOMAIN_SK).await?.and_then(|i| {
        let hostname = i.get("hostname")?.as_s().ok()?.clone();
        let verified_at = i
            .get("verified_at")
            .and_then(|v| v.as_n().ok())
            .and_then(|v| v.parse().ok());
        Some(relay::CustomDomain {
            hostname,
            verified_at,
        })
    }))
}

/// Whether the install answers its own proof on `host` over HTTPS: the
/// name resolves to it (public addresses only, connected to the address
/// checked) and its certificate is valid. Never a redirect, at most a small
/// answer.
async fn proves_on(master: &str, install: &Install, host: &str) -> bool {
    let Ok(client) =
        hybrid_relay::pinned_client(&common::webhooks::deliver::SystemDns, host, 443).await
    else {
        return false;
    };
    let challenge = common::hybrid::broker::new_handle("ch");
    let url = format!("https://{host}/webhooks/relay/proof?challenge={challenge}");
    let Ok(r) = client
        .get(&url)
        .timeout(std::time::Duration::from_secs(6))
        .send()
        .await
    else {
        return false;
    };
    if !r.status().is_success() {
        return false;
    }
    let v: Value = serde_json::from_slice(&hybrid_relay::read_capped(r).await).unwrap_or_default();
    v["install_id"].as_str() == Some(install.id.as_str())
        && common::hybrid::sign::check_proof(
            &common::hybrid::sign::install_secret(master, &install.id),
            &challenge,
            v["proof"].as_str().unwrap_or(""),
        )
}

/// POST /hybrid/email/domain (signed) `{hostname}`: let relayed emails link
/// to the install's own domain. The relay proves it first, over HTTPS on
/// that name, the same proof as the CloudFront address; until then (and
/// once the proof is a week old) links there are refused.
pub async fn domain(
    State(state): State<Arc<AppState>>,
    method: Method,
    uri: OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> Reply {
    let (install, _) = verified(&state, &headers, &method, &uri, &body).await?;
    let master = master(&state).ok_or_else(not_here)?.to_string();
    // Each request fetches from the install's domain: limited per install,
    // across instances.
    crate::middleware::rate_limit::allow_shared(
        &state,
        "hybrid-email-domain",
        &install.id,
        20,
        3600,
    )
    .await
    .map_err(|_| refuse(relay::Refusal::RateLimited))?;
    let host = serde_json::from_slice::<Value>(&body).unwrap_or_default()["hostname"]
        .as_str()
        .unwrap_or("")
        .trim()
        .trim_end_matches('.')
        .to_ascii_lowercase();
    if !relay::custom_domain_ok(&host) {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            "bad_domain",
            "Send the install's own domain, such as coderhelm.example.com.",
        ));
    }
    let ok = proves_on(&master, &install, &host).await;
    let mut put = state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", s(&hybrid_relay::install_pk(&install.id)))
        .item("sk", s(relay::DOMAIN_SK))
        .item("hostname", s(&host));
    if ok {
        put = put.item("verified_at", n(epoch()));
    }
    put.send().await.map_err(|e| {
        warn!(error = %e, "email relay: domain write failed");
        unavailable()
    })?;
    audit(
        &state,
        &install.id,
        "email_domain",
        json!({ "hostname": host, "verified": ok }),
    )
    .await;
    if !ok {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            "domain_not_proved",
            "CoderHelm couldn't reach this install over HTTPS on that domain. Check its DNS records and certificate in Settings, System, Domain.",
        ));
    }
    Ok(Json(json!({ "ok": true, "hostname": host })))
}

/// GET /hybrid/email/status (signed): what the install's Settings, Emails
/// and Setup checks show.
pub async fn status(
    State(state): State<Arc<AppState>>,
    method: Method,
    uri: OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> Reply {
    let install = signed(&state, &headers, &method, &uri, &body).await?;
    relay_from().ok_or_else(not_here)?;
    let pause = get(&state, &install.id, relay::PAUSE_SK).await?;
    let day = get(&state, &install.id, &relay::day_sk(&today())).await?;
    let domain = custom_domain(&state, &install.id).await?;
    let num = |i: &Option<HashMap<String, AttributeValue>>, k: &str| {
        i.as_ref()
            .and_then(|i| i.get(k))
            .and_then(|v| v.as_n().ok())
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0)
    };
    let text = |i: &Option<HashMap<String, AttributeValue>>, k: &str| {
        i.as_ref()
            .and_then(|i| i.get(k))
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let pk = hybrid_relay::install_pk(&install.id);
    let (last, sender) = tokio::join!(
        stats::read_last(&state.dynamo, &state.config.settings_table_name, &pk),
        relay_sender(&state),
    );
    Ok(Json(json!({
        "verified": install.verified(),
        "stats": last.ok().map(|s| stats::to_json(&s)),
        "sender": sender,
        "paused": pause.as_ref().map(|_| json!({ "reason": text(&pause, "reason"), "at": text(&pause, "at") })),
        "sent_today": num(&day, "sent"),
        "quota": day_quota(&install),
        "per_minute": relay::PER_MINUTE,
        "new_recipients_today": num(&day, "new_recipients"),
        "new_recipients_per_day": relay::NEW_RECIPIENTS_PER_DAY,
        "from": relay_from(),
        // Without the organization (a status read carries none); the
        // install puts its own in front (email_settings).
        "display_name": relay::display_name(
            relay::sender_label(None, domain.as_ref(), name_host(&install).as_deref(), epoch()).as_deref()
        ),
    })))
}

/// The relay's own sending domain as SES and DNS see it: verified, DKIM,
/// the custom MAIL FROM (SPF), DMARC, and the account's production access.
/// Read at most once every 10 minutes.
async fn relay_sender(state: &AppState) -> Value {
    static CACHE: std::sync::Mutex<Option<(std::time::Instant, Value)>> =
        std::sync::Mutex::new(None);
    if let Some((at, v)) = CACHE.lock().ok().and_then(|g| g.clone()) {
        if at.elapsed() < std::time::Duration::from_secs(600) {
            return v;
        }
    }
    let Some(from) = relay_from() else {
        return Value::Null;
    };
    let domain = from
        .rsplit_once('@')
        .map(|(_, d)| d)
        .unwrap_or("")
        .to_string();
    let dmarc_name = format!("_dmarc.{domain}");
    let (id, acct, dmarc) = tokio::join!(
        state
            .ses
            .get_email_identity()
            .email_identity(&domain)
            .send(),
        state.ses.get_account().send(),
        common::dns_txt::lookup(&dmarc_name),
    );
    let id = id.ok();
    let v = json!({
        "domain": domain,
        "verified": id.as_ref().map(|o| o.verified_for_sending_status()),
        "dkim": id.as_ref().and_then(|o| o.dkim_attributes()).and_then(|d| d.status()).map(|s| s.as_str().to_string()),
        "mail_from": id.as_ref().and_then(|o| o.mail_from_attributes()).map(|m| m.mail_from_domain_status().as_str().to_string()),
        "dmarc": dmarc.ok().and_then(|r| common::dns_txt::dmarc_policy(&r)),
        "production": acct.ok().map(|a| a.production_access_enabled()),
    });
    if let Ok(mut g) = CACHE.lock() {
        *g = Some((std::time::Instant::now(), v.clone()));
    }
    v
}

/// A stats range: `from` on or before `to`, at most the days counts are kept.
pub fn stats_range_ok(from: &str, to: &str) -> bool {
    let p = |d: &str| chrono::NaiveDate::parse_from_str(d, "%Y-%m-%d").ok();
    match (p(from), p(to)) {
        (Some(a), Some(b)) => a <= b && (b - a).num_days() < stats::DAY_RETENTION_DAYS,
        _ => false,
    }
}

/// POST /hybrid/email/stats (signed) `{from, to}`: this install's email
/// through the relay, by kind, per UTC day from `from` to `to` (inclusive,
/// at most 120 days), from SES's own events.
pub async fn stats_route(
    State(state): State<Arc<AppState>>,
    method: Method,
    uri: OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> Reply {
    let install = signed(&state, &headers, &method, &uri, &body).await?;
    relay_from().ok_or_else(not_here)?;
    let b: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let day = |k: &str| {
        b[k].as_str()
            .filter(|d| chrono::NaiveDate::parse_from_str(d, "%Y-%m-%d").is_ok())
            .map(str::to_string)
    };
    let (Some(from), Some(to)) = (day("from"), day("to")) else {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            "bad_request",
            "Send {from, to} as yyyy-mm-dd.",
        ));
    };
    if !stats_range_ok(&from, &to) {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            "bad_request",
            "from must be on or before to, at most 120 days apart.",
        ));
    }
    let s = stats::read(
        &state.dynamo,
        &state.config.settings_table_name,
        &hybrid_relay::install_pk(&install.id),
        &from,
        &to,
    )
    .await
    .map_err(|_| unavailable())?;
    Ok(Json(stats::to_json(&s)))
}

/// POST /api/admin/hybrid/:install_id/email/pause `{paused, reason}`:
/// pause or resume the mail relay for one install (platform admins).
pub async fn admin_pause(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
    Json(body): Json<Value>,
) -> Reply {
    claims.require_role(3).map_err(not_admin)?;
    operator(&claims)?;
    master(&state).ok_or_else(not_here)?;
    if !common::hybrid::sign::is_install_id(&id) {
        return Err(fail(StatusCode::NOT_FOUND, "not_found", "No such install."));
    }
    let paused = body["paused"].as_bool().unwrap_or(true);
    let reason = body["reason"]
        .as_str()
        .unwrap_or("")
        .chars()
        .take(200)
        .collect::<String>();
    let table = &state.config.settings_table_name;
    let pk = s(&hybrid_relay::install_pk(&id));
    let r = if paused {
        state
            .dynamo
            .put_item()
            .table_name(table)
            .item("pk", pk)
            .item("sk", s(relay::PAUSE_SK))
            .item("reason", s("operator"))
            .item("at", s(&chrono::Utc::now().to_rfc3339()))
            .send()
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
    } else {
        state
            .dynamo
            .delete_item()
            .table_name(table)
            .key("pk", pk)
            .key("sk", s(relay::PAUSE_SK))
            .send()
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
    };
    r.map_err(|e| {
        warn!(error = %e, "email relay: pause write failed");
        unavailable()
    })?;
    audit(
        &state,
        &id,
        if paused {
            "email_pause"
        } else {
            "email_resume"
        },
        json!({ "by": claims.email, "reason": reason }),
    )
    .await;
    Ok(Json(json!({ "ok": true, "paused": paused })))
}

#[cfg(test)]
mod stats_range_tests {
    use super::stats_range_ok;

    #[test]
    fn a_stats_range_is_ordered_and_bounded() {
        assert!(stats_range_ok("2026-10-24", "2026-10-30"));
        assert!(stats_range_ok("2026-10-30", "2026-10-30"));
        assert!(!stats_range_ok("2026-10-30", "2026-10-24"));
        assert!(!stats_range_ok("2026-01-01", "2026-10-30"));
        assert!(!stats_range_ok("nope", "2026-10-30"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn install(name: &str) -> Install {
        Install {
            id: "ins_abcdefghijklmnopqrstuvwx".into(),
            status: "active".into(),
            cloudfront: "d1abcdef234567.cloudfront.net".into(),
            verified_at: "2026-10-25T00:00:00Z".into(),
            name: name.into(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn a_bare_registration_may_not_use_the_relay() {
        use common::hybrid::broker::GithubLink;
        let bare = install("acme");
        // Registered and verified, but no GitHub link and not approved.
        assert!(!relay_allowed(&bare, || async { Vec::<GithubLink>::new() }).await);
        // A hosted team linked a GitHub organization to it.
        let link: GithubLink = serde_json::from_value(serde_json::json!({
            "installation_id": 42, "account": "acme"
        }))
        .unwrap();
        assert!(relay_allowed(&bare, || async move { vec![link] }).await);
        // Or an operator approved it.
        let mut approved = install("acme");
        approved.relay_approved = true;
        assert!(relay_allowed(&approved, || async { Vec::<GithubLink>::new() }).await);
    }

    #[test]
    fn the_relay_wide_caps_sit_above_one_install_and_below_abuse() {
        // One address can't be mailed past the per-install limit, and every
        // install together can't exceed the relay-wide one.
        const {
            assert!(relay::PER_RECIPIENT_PER_DAY < relay::PER_RECIPIENT_ALL_PER_DAY);
            assert!(relay::PER_DAY < relay::ALL_PER_DAY);
            assert!(relay::NEW_INSTALL_BOOTSTRAP <= 10);
        }
    }

    #[test]
    fn links_may_point_only_at_the_installs_own_hosts() {
        let i = install("acme");
        assert_eq!(
            own_hosts(&i),
            vec!["d1abcdef234567.cloudfront.net", "acme.coderhelm.com"]
        );
        assert_eq!(install_host(&i, None, 0), "acme.coderhelm.com");
        assert_eq!(
            install_host(&install(""), None, 0),
            "d1abcdef234567.cloudfront.net"
        );
        let proved = relay::CustomDomain {
            hostname: "helm.example.org".into(),
            verified_at: Some(100),
        };
        assert_eq!(
            install_host(&install(""), Some(&proved), 160),
            "helm.example.org"
        );
        // The From line never carries the CloudFront address.
        let label = relay::sender_label(None, None, name_host(&install("")).as_deref(), 0);
        assert_eq!(relay::display_name(label.as_deref()), "CoderHelm");
        let label = relay::sender_label(Some("Acme"), None, name_host(&i).as_deref(), 0);
        assert_eq!(relay::display_name(label.as_deref()), "Acme CoderHelm");
        assert_eq!(
            own_hosts(&install("")),
            vec!["d1abcdef234567.cloudfront.net"]
        );
    }

    #[test]
    fn the_first_listing_happens_once_per_install_ever() {
        let item = |pairs: &[(&str, AttributeValue)]| -> HashMap<String, AttributeValue> {
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect()
        };
        assert!(!bootstrap_spent(None));
        assert!(!bootstrap_spent(Some(&item(&[("admins", n(0))]))));
        assert!(bootstrap_spent(Some(&item(&[("admins", n(1))]))));
        assert!(bootstrap_spent(Some(&item(&[(
            "bootstrapped_at",
            s("2026-10-27T00:00:00Z")
        )]))));
        // Every admin removed again: still spent.
        assert!(bootstrap_spent(Some(&item(&[
            ("admins", n(0)),
            ("opted_in_at", s("2026-10-01T00:00:00Z")),
        ]))));
    }

    #[test]
    fn a_relay_delivery_keeps_no_address_and_no_parameter() {
        let d = relay_delivery(
            "plugin_approval",
            "Dev@Example.com",
            Ok(()),
            deliveries::Clock::start(),
        );
        let all = serde_json::to_string(&d).unwrap();
        assert_eq!(d.target, "d***@example.com");
        assert!(!all.contains("Dev@"));
        assert!(d.payload_preview.is_empty());
        let f = relay_delivery(
            "welcome",
            "x@y.com",
            Err("recipient_not_listed"),
            deliveries::Clock::start(),
        );
        assert_eq!(f.reason, "recipient_not_listed");
        assert!(f.duration_ms >= 1, "timed from the request");
    }

    #[test]
    fn admin_addresses_are_sealed_per_install() {
        let a = relay::admin_context("ins_a");
        assert_eq!(a["install"], "ins_a");
        assert_ne!(a, relay::admin_context("ins_b"));
    }
}
