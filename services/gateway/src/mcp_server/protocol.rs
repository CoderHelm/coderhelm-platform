//! Which revision of MCP a request to `/mcp` speaks, the checks revision
//! 2026-07-28 asks of every request, and what it adds to every answer.
//!
//! Two eras share the one endpoint, as the specification allows a server
//! that speaks both:
//!
//! - **Legacy** (2025-11-25, 2025-06-18, 2025-03-26): the client opens with
//!   `initialize`, and later requests carry the agreed version in
//!   `MCP-Protocol-Version` (or no header at all, read as 2025-03-26).
//! - **Modern** (2026-07-28): there is no handshake. Every request carries
//!   its version and the client's capabilities in `params._meta`, and the
//!   version, method and tool name again in the `MCP-Protocol-Version`,
//!   `Mcp-Method` and `Mcp-Name` headers, which must match the body.
//!
//! A modern request that fails a check is refused with `400` and a JSON-RPC
//! error a modern client recognizes (`HeaderMismatch`, `-32020`;
//! `UnsupportedProtocolVersion`, `-32022`, with the versions this server
//! speaks; or invalid params, `-32602`), so a client that tries a version
//! this server lacks retries with one it has instead of falling back to the
//! legacy handshake. A modern answer carries `resultType`, the server's
//! identity in `_meta`, and caching hints on `server/discover` and
//! `tools/list`; a method this server lacks is `404` with `-32601`.
//! A legacy request is answered exactly as before.

use axum::{
    body::Body,
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use base64::Engine;
use serde_json::{json, Map, Value};

/// The revisions that send their version on every request, newest first.
pub const MODERN_VERSIONS: &[&str] = &["2026-07-28"];
/// The revisions that open with `initialize`, newest first.
pub const LEGACY_VERSIONS: &[&str] = &["2025-11-25", "2025-06-18", "2025-03-26"];

pub const VERSION_META: &str = "io.modelcontextprotocol/protocolVersion";
pub const CAPABILITIES_META: &str = "io.modelcontextprotocol/clientCapabilities";
pub const SERVER_INFO_META: &str = "io.modelcontextprotocol/serverInfo";

/// The headers or their values don't match the body, or a required one is
/// missing or malformed.
pub const HEADER_MISMATCH: i64 = -32020;
/// The request's protocol version is one this server doesn't speak.
pub const UNSUPPORTED_PROTOCOL_VERSION: i64 = -32022;
pub const INVALID_PARAMS: i64 = -32602;
pub const METHOD_NOT_FOUND: i64 = -32601;

/// How long a client may keep `server/discover` and `tools/list` answers:
/// five minutes. Both depend on the connection (a knowledge key sees other
/// tools than a person, and a person's scopes decide theirs), so they are
/// private to it.
pub const CACHE_TTL_MS: u64 = 300_000;

/// Methods revision 2026-07-28 removed. A modern request for one is a
/// method this server doesn't have for that revision.
const REMOVED_IN_MODERN: &[&str] = &[
    "ping",
    "logging/setLevel",
    "resources/subscribe",
    "resources/unsubscribe",
];

/// Every version this server speaks, newest first.
pub fn supported_versions() -> Vec<&'static str> {
    super::PROTOCOL_VERSIONS.to_vec()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Era {
    Legacy,
    Modern(&'static str),
}

impl Era {
    pub fn is_modern(self) -> bool {
        matches!(self, Era::Modern(_))
    }
}

/// A JSON-RPC request that passed its era's checks.
#[derive(Debug)]
pub struct Checked {
    pub id: Value,
    pub method: String,
    pub params: Value,
    pub era: Era,
}

/// What a POST to `/mcp` turned out to be.
#[derive(Debug)]
pub enum Message {
    /// A notification or a response from the client: answered `202`.
    Notification,
    Request(Checked),
}

/// A request turned away before it ran: the answer, and the reason for the
/// log line (`mcp_server::refused`).
pub struct Refusal {
    pub response: Response,
    pub reason: &'static str,
}

impl std::fmt::Debug for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Refusal({}, {})", self.response.status(), self.reason)
    }
}

fn error_body(id: &Value, code: i64, message: &str, data: Option<Value>) -> Value {
    let mut error = json!({ "code": code, "message": message });
    if let Some(d) = data {
        error["data"] = d;
    }
    json!({ "jsonrpc": "2.0", "id": id, "error": error })
}

fn refuse(
    status: StatusCode,
    id: &Value,
    code: i64,
    message: &str,
    data: Option<Value>,
    reason: &'static str,
) -> Refusal {
    Refusal {
        response: (status, Json(error_body(id, code, message, data))).into_response(),
        reason,
    }
}

fn mismatch(id: &Value, message: &str, reason: &'static str) -> Refusal {
    refuse(
        StatusCode::BAD_REQUEST,
        id,
        HEADER_MISMATCH,
        &format!("Header mismatch: {message}"),
        None,
        reason,
    )
}

/// A header's value as text, `Err` when it holds bytes a header value may
/// not (anything outside visible ASCII, space and tab).
fn header_text<'a>(headers: &'a HeaderMap, name: &str) -> Result<Option<&'a str>, ()> {
    match headers.get(name) {
        None => Ok(None),
        Some(v) => v.to_str().map(Some).map_err(|_| ()),
    }
}

/// A header value as the client meant it: the Base64 form
/// (`=?base64?...?=`) decoded, a plain value as is. `None` when the Base64
/// form doesn't decode to UTF-8 text.
pub fn decode_header_value(raw: &str) -> Option<String> {
    match raw
        .strip_prefix("=?base64?")
        .and_then(|r| r.strip_suffix("?="))
    {
        Some(b64) => base64::engine::general_purpose::STANDARD
            .decode(b64)
            .ok()
            .and_then(|b| String::from_utf8(b).ok()),
        None => Some(raw.to_string()),
    }
}

/// The body field `Mcp-Name` mirrors for a method, if it has one.
fn name_field(method: &str) -> Option<&'static str> {
    match method {
        "tools/call" | "prompts/get" => Some("name"),
        "resources/read" => Some("uri"),
        _ => None,
    }
}

/// Reads one POST to `/mcp` and checks it against its revision.
pub fn check(headers: &HeaderMap, body: &[u8]) -> Result<Message, Refusal> {
    let msg: Value = serde_json::from_slice(body).map_err(|_| {
        refuse(
            StatusCode::BAD_REQUEST,
            &Value::Null,
            -32700,
            "The body isn't JSON.",
            None,
            "the body isn't JSON",
        )
    })?;
    if msg.is_array() {
        return Err(refuse(
            StatusCode::BAD_REQUEST,
            &Value::Null,
            -32600,
            "Send one JSON-RPC message per request.",
            None,
            "a batch of messages",
        ));
    }
    // A response or a notification: nothing to answer, and this revision
    // sets no header rules for notifications.
    let (Some(method), Some(id)) = (msg.get("method").and_then(Value::as_str), msg.get("id"))
    else {
        return Ok(Message::Notification);
    };
    let id = id.clone();
    let method = method.to_string();
    let params = msg.get("params").cloned().unwrap_or(Value::Null);
    let request = |era| {
        Ok(Message::Request(Checked {
            id: id.clone(),
            method: method.clone(),
            params: params.clone(),
            era,
        }))
    };
    // The legacy handshake, whatever version its header names: the version
    // is agreed in its body.
    if method == "initialize" {
        return request(Era::Legacy);
    }
    let Ok(header_version) = header_text(headers, "mcp-protocol-version") else {
        return Err(mismatch(
            &id,
            "MCP-Protocol-Version holds characters a header can't.",
            "a malformed version header",
        ));
    };
    let meta = params.get("_meta").and_then(Value::as_object);
    let meta_version = match meta.and_then(|m| m.get(VERSION_META)) {
        None => None,
        Some(Value::String(s)) => Some(s.as_str()),
        Some(_) => {
            return Err(refuse(
                StatusCode::BAD_REQUEST,
                &id,
                INVALID_PARAMS,
                &format!("_meta[\"{VERSION_META}\"] must be a string."),
                None,
                "a version in _meta that isn't text",
            ))
        }
    };
    if let (Some(h), Some(m)) = (header_version, meta_version) {
        if h != m {
            return Err(mismatch(
                &id,
                &format!(
                    "MCP-Protocol-Version header value '{h}' does not match body value '{m}'."
                ),
                "a version header that differs from _meta",
            ));
        }
    }
    // No version anywhere: a client of 2025-03-26, which had no header.
    let Some(requested) = meta_version.or(header_version) else {
        return request(Era::Legacy);
    };
    let supported = supported_versions();
    let Some(version) = supported.iter().copied().find(|v| *v == requested) else {
        return Err(refuse(
            StatusCode::BAD_REQUEST,
            &id,
            UNSUPPORTED_PROTOCOL_VERSION,
            "Unsupported protocol version",
            Some(json!({ "supported": supported, "requested": requested })),
            "an unsupported protocol version",
        ));
    };
    if !MODERN_VERSIONS.contains(&version) {
        return request(Era::Legacy);
    }

    // Revision 2026-07-28: the request carries everything about itself.
    if meta_version.is_none() {
        return Err(refuse(
            StatusCode::BAD_REQUEST,
            &id,
            INVALID_PARAMS,
            &format!(
                "Protocol version {version} needs _meta[\"{VERSION_META}\"] on every request."
            ),
            None,
            "a modern request without its version in _meta",
        ));
    }
    if header_version.is_none() {
        return Err(mismatch(
            &id,
            "the MCP-Protocol-Version header is missing.",
            "a modern request without its version header",
        ));
    }
    if !meta
        .and_then(|m| m.get(CAPABILITIES_META))
        .is_some_and(Value::is_object)
    {
        return Err(refuse(
            StatusCode::BAD_REQUEST,
            &id,
            INVALID_PARAMS,
            &format!("_meta[\"{CAPABILITIES_META}\"] is required, an object."),
            None,
            "a modern request without its client capabilities",
        ));
    }
    match header_text(headers, "mcp-method") {
        Err(()) => {
            return Err(mismatch(
                &id,
                "Mcp-Method holds characters a header can't.",
                "a malformed Mcp-Method header",
            ))
        }
        Ok(None) => {
            return Err(mismatch(
                &id,
                "the Mcp-Method header is missing.",
                "a modern request without Mcp-Method",
            ))
        }
        Ok(Some(h)) if h != method => {
            return Err(mismatch(
                &id,
                &format!("Mcp-Method header value '{h}' does not match body value '{method}'."),
                "an Mcp-Method header that differs from the body",
            ))
        }
        Ok(Some(_)) => {}
    }
    if let Some(field) = name_field(&method) {
        let body_name = params.get(field).and_then(Value::as_str).unwrap_or("");
        let header_name = match header_text(headers, "mcp-name") {
            Err(()) => None,
            Ok(None) => {
                return Err(mismatch(
                    &id,
                    "the Mcp-Name header is missing.",
                    "a modern request without Mcp-Name",
                ))
            }
            Ok(Some(raw)) => decode_header_value(raw),
        };
        let Some(header_name) = header_name else {
            return Err(mismatch(
                &id,
                "Mcp-Name isn't a header value or Base64 text.",
                "a malformed Mcp-Name header",
            ));
        };
        if header_name != body_name {
            return Err(mismatch(
                &id,
                &format!("Mcp-Name header value '{header_name}' does not match body value '{body_name}'."),
                "an Mcp-Name header that differs from the body",
            ));
        }
    }
    if REMOVED_IN_MODERN.contains(&method.as_str()) {
        return Err(refuse(
            StatusCode::NOT_FOUND,
            &id,
            METHOD_NOT_FOUND,
            &format!("{method} isn't part of protocol version {version}."),
            None,
            "a method this revision removed",
        ));
    }
    request(Era::Modern(version))
}

/// The server's identity, as `serverInfo` (legacy `initialize`) and
/// `_meta["io.modelcontextprotocol/serverInfo"]` (every modern answer).
pub fn server_info(name: &str, title: &str) -> Value {
    json!({ "name": name, "title": title, "version": env!("CARGO_PKG_VERSION") })
}

/// `server/discover`: the versions this server speaks, what it offers, and
/// how to use it.
pub fn discover_result(instructions: &str) -> Value {
    json!({
        "supportedVersions": supported_versions(),
        "capabilities": { "tools": { "listChanged": false } },
        "instructions": instructions,
    })
}

/// A modern answer as revision 2026-07-28 shapes it: `resultType`, the
/// server's identity in `_meta` and, on `server/discover` and `tools/list`,
/// caching hints. A method this server lacks is `404`. A legacy answer,
/// and anything that isn't a JSON-RPC answer (a `401` asking the client to
/// sign in, a `429`), is returned as it is.
pub async fn finish(era: Era, method: &str, server: &Value, res: Response) -> Response {
    if !era.is_modern() || res.status() != StatusCode::OK {
        return res;
    }
    let (mut parts, body) = res.into_parts();
    let bytes = match axum::body::to_bytes(body, usize::MAX).await {
        Ok(b) => b,
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };
    let Ok(mut msg) = serde_json::from_slice::<Value>(&bytes) else {
        return Response::from_parts(parts, Body::from(bytes));
    };
    if let Some(result) = msg.get_mut("result").and_then(Value::as_object_mut) {
        shape_result(method, server, result);
    } else if msg["error"]["code"].as_i64() == Some(METHOD_NOT_FOUND) {
        parts.status = StatusCode::NOT_FOUND;
    }
    let body = serde_json::to_vec(&msg).unwrap_or_default();
    parts.headers.remove(header::CONTENT_LENGTH);
    parts.headers.insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/json"),
    );
    Response::from_parts(parts, Body::from(body))
}

/// The fields revision 2026-07-28 adds to a result.
pub fn shape_result(method: &str, server: &Value, result: &mut Map<String, Value>) {
    result
        .entry("resultType")
        .or_insert_with(|| json!("complete"));
    let meta = result
        .entry("_meta")
        .or_insert_with(|| Value::Object(Map::new()));
    if let Some(m) = meta.as_object_mut() {
        m.insert(SERVER_INFO_META.to_string(), server.clone());
    }
    if matches!(method, "server/discover" | "tools/list") {
        result.entry("ttlMs").or_insert_with(|| json!(CACHE_TTL_MS));
        result
            .entry("cacheScope")
            .or_insert_with(|| json!("private"));
    }
}
