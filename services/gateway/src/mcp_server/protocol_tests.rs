//! Conformance of `/mcp` to the protocol revisions it speaks: 2026-07-28
//! (no handshake, the version and capabilities on every request, headers
//! that must match the body, `server/discover`) and the earlier revisions
//! that open with `initialize`. The HTTP tests send each request through
//! the gateway's whole router, as a client would, with a real access token
//! for a connection stored in the stand-in DynamoDB (`fake_aws`).

use super::protocol::{self, check, decode_header_value, Era, Message};
use crate::fake_aws;
use crate::mcp_oauth::{self, OAuthStore, StoredGrant, READ_SCOPE};
use axum::response::IntoResponse;
use axum::{
    body::Body,
    http::{header, HeaderMap, Method, Request, StatusCode},
    Router,
};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use tower::ServiceExt;

const MODERN: &str = "2026-07-28";

fn meta() -> Value {
    json!({
        "io.modelcontextprotocol/protocolVersion": MODERN,
        "io.modelcontextprotocol/clientInfo": { "name": "fernway-client", "version": "1.0.0" },
        "io.modelcontextprotocol/clientCapabilities": {},
    })
}

/// A request as a 2026-07-28 client sends it: `_meta` in the body, the
/// version, method and name in headers.
fn modern(method: &str, mut params: Value) -> (HeaderMap, Value) {
    params["_meta"] = meta();
    let mut h = HeaderMap::new();
    h.insert("mcp-protocol-version", MODERN.parse().unwrap());
    h.insert("mcp-method", method.parse().unwrap());
    if let Some(n) = params.get("name").and_then(Value::as_str) {
        h.insert("mcp-name", n.parse().unwrap());
    }
    let body = json!({ "jsonrpc": "2.0", "id": 7, "method": method, "params": params });
    (h, body)
}

fn checked(h: &HeaderMap, body: &Value) -> Result<protocol::Checked, StatusCode> {
    match check(h, body.to_string().as_bytes()) {
        Ok(Message::Request(c)) => Ok(c),
        Ok(Message::Notification) => panic!("a request read as a notification"),
        Err(r) => Err(r.response.status()),
    }
}

async fn refusal(h: &HeaderMap, body: &Value) -> (StatusCode, Value) {
    let r = check(h, body.to_string().as_bytes()).expect_err("refused");
    let status = r.response.status();
    let bytes = axum::body::to_bytes(r.response.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

#[test]
fn a_modern_request_with_matching_headers_is_served_as_2026_07_28() {
    let (h, b) = modern(
        "tools/call",
        json!({ "name": "list_runs", "arguments": {} }),
    );
    let c = checked(&h, &b).unwrap();
    assert_eq!(c.era, Era::Modern(MODERN));
    assert_eq!(c.method, "tools/call");
    let (h, b) = modern("server/discover", json!({}));
    assert_eq!(checked(&h, &b).unwrap().era, Era::Modern(MODERN));
}

#[test]
fn the_versions_spoken_here_are_the_modern_then_the_legacy_ones() {
    let both: Vec<&str> = protocol::MODERN_VERSIONS
        .iter()
        .chain(protocol::LEGACY_VERSIONS)
        .copied()
        .collect();
    assert_eq!(protocol::supported_versions(), both);
}

/// Edits a modern request's headers or body.
type Edit = Box<dyn Fn(&mut HeaderMap, &mut Value)>;

#[test]
fn legacy_requests_are_served_as_before() {
    // initialize, whatever its header says.
    let mut h = HeaderMap::new();
    h.insert("mcp-protocol-version", MODERN.parse().unwrap());
    let b = json!({"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":"2025-11-25"}});
    assert_eq!(checked(&h, &b).unwrap().era, Era::Legacy);
    // A later request with the agreed version, and no Mcp-Method.
    for v in protocol::LEGACY_VERSIONS {
        let mut h = HeaderMap::new();
        h.insert("mcp-protocol-version", v.parse().unwrap());
        let b = json!({"jsonrpc":"2.0","id":1,"method":"tools/list"});
        assert_eq!(checked(&h, &b).unwrap().era, Era::Legacy, "{v}");
    }
    // No header at all: 2025-03-26, which had none.
    let b = json!({"jsonrpc":"2.0","id":1,"method":"ping"});
    assert_eq!(checked(&HeaderMap::new(), &b).unwrap().era, Era::Legacy);
}

#[test]
fn notifications_and_responses_are_accepted_without_checks() {
    for b in [
        json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
        json!({"jsonrpc":"2.0","id":3,"result":{}}),
    ] {
        let mut h = HeaderMap::new();
        h.insert("mcp-protocol-version", "1999-01-01".parse().unwrap());
        assert!(matches!(
            check(&h, b.to_string().as_bytes()),
            Ok(Message::Notification)
        ));
    }
}

#[tokio::test]
async fn an_unsupported_version_names_the_versions_spoken_here() {
    let (mut h, mut b) = modern("tools/list", json!({}));
    h.insert("mcp-protocol-version", "2099-01-01".parse().unwrap());
    b["params"]["_meta"]["io.modelcontextprotocol/protocolVersion"] = json!("2099-01-01");
    let (status, v) = refusal(&h, &b).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(v["id"], 7);
    assert_eq!(v["error"]["code"], -32022);
    assert_eq!(v["error"]["data"]["requested"], "2099-01-01");
    assert_eq!(
        v["error"]["data"]["supported"],
        json!(["2026-07-28", "2025-11-25", "2025-06-18", "2025-03-26"])
    );
    // A header alone naming a version this server lacks: the same answer.
    let mut h = HeaderMap::new();
    h.insert("mcp-protocol-version", "2099-01-01".parse().unwrap());
    let (status, v) = refusal(&h, &json!({"jsonrpc":"2.0","id":1,"method":"tools/list"})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(v["error"]["code"], -32022);
}

#[tokio::test]
async fn headers_that_differ_from_the_body_are_a_header_mismatch() {
    let cases: Vec<(&str, Edit)> = vec![
        (
            "version header differs",
            Box::new(|h, _| {
                h.insert("mcp-protocol-version", "2025-11-25".parse().unwrap());
            }),
        ),
        (
            "version header missing",
            Box::new(|h, _| {
                h.remove("mcp-protocol-version");
            }),
        ),
        (
            "method header missing",
            Box::new(|h, _| {
                h.remove("mcp-method");
            }),
        ),
        (
            "method header differs",
            Box::new(|h, _| {
                h.insert("mcp-method", "tools/list".parse().unwrap());
            }),
        ),
        (
            "name header missing",
            Box::new(|h, _| {
                h.remove("mcp-name");
            }),
        ),
        (
            "name header differs",
            Box::new(|h, _| {
                h.insert("mcp-name", "start_run".parse().unwrap());
            }),
        ),
        (
            "name header not Base64",
            Box::new(|h, _| {
                h.insert("mcp-name", "=?base64?***?=".parse().unwrap());
            }),
        ),
        (
            "name header with bytes a header can't hold",
            Box::new(|h, _| {
                h.insert(
                    "mcp-name",
                    axum::http::HeaderValue::from_bytes(b"list\xffruns").unwrap(),
                );
            }),
        ),
    ];
    for (what, edit) in cases {
        let (mut h, mut b) = modern(
            "tools/call",
            json!({ "name": "list_runs", "arguments": {} }),
        );
        edit(&mut h, &mut b);
        let (status, v) = refusal(&h, &b).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{what}");
        assert_eq!(v["error"]["code"], -32020, "{what}: {v}");
        assert_eq!(v["id"], 7, "{what}");
        assert!(
            v["error"]["message"]
                .as_str()
                .unwrap()
                .starts_with("Header mismatch"),
            "{what}"
        );
    }
}

#[tokio::test]
async fn a_name_header_in_base64_is_decoded_before_it_is_compared() {
    // The specification's own example, and a name outside plain ASCII.
    assert_eq!(
        decode_header_value("=?base64?SGVsbG8sIOS4lueVjA==?=").as_deref(),
        Some("Hello, 世界")
    );
    assert_eq!(
        decode_header_value("list_runs").as_deref(),
        Some("list_runs")
    );
    let (mut h, b) = modern(
        "tools/call",
        json!({ "name": "list_runs", "arguments": {} }),
    );
    h.insert("mcp-name", "=?base64?bGlzdF9ydW5z?=".parse().unwrap());
    assert_eq!(checked(&h, &b).unwrap().era, Era::Modern(MODERN));
}

#[tokio::test]
async fn a_modern_request_missing_its_meta_is_invalid_params() {
    // The version header says 2026-07-28 but the body has no _meta.
    let (h, mut b) = modern("tools/list", json!({}));
    b["params"].as_object_mut().unwrap().remove("_meta");
    let (status, v) = refusal(&h, &b).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(v["error"]["code"], -32602);
    // No client capabilities.
    let (h, mut b) = modern("tools/list", json!({}));
    b["params"]["_meta"]
        .as_object_mut()
        .unwrap()
        .remove("io.modelcontextprotocol/clientCapabilities");
    let (status, v) = refusal(&h, &b).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(v["error"]["code"], -32602);
    // A version that isn't text.
    let (h, mut b) = modern("tools/list", json!({}));
    b["params"]["_meta"]["io.modelcontextprotocol/protocolVersion"] = json!(2026);
    let (status, v) = refusal(&h, &b).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(v["error"]["code"], -32602);
}

#[tokio::test]
async fn ping_is_not_part_of_2026_07_28() {
    let (h, b) = modern("ping", json!({}));
    let (status, v) = refusal(&h, &b).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(v["error"]["code"], -32601);
}

#[tokio::test]
async fn a_modern_answer_carries_result_type_server_info_and_cache_hints() {
    let server = super::server_info();
    let ok = |result: Value| {
        axum::Json(json!({ "jsonrpc": "2.0", "id": 1, "result": result })).into_response()
    };
    let read = |r: axum::response::Response| async move {
        let status = r.status();
        let b = axum::body::to_bytes(r.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice::<Value>(&b).unwrap())
    };
    let m = Era::Modern(MODERN);
    let (_, v) =
        read(protocol::finish(m, "tools/list", &server, ok(json!({"tools": []}))).await).await;
    assert_eq!(v["result"]["resultType"], "complete");
    assert_eq!(v["result"]["ttlMs"], protocol::CACHE_TTL_MS);
    assert_eq!(v["result"]["cacheScope"], "private");
    assert_eq!(
        v["result"]["_meta"]["io.modelcontextprotocol/serverInfo"]["name"],
        "coderhelm"
    );
    let (_, v) = read(
        protocol::finish(
            m,
            "tools/call",
            &server,
            ok(json!({"content": [], "isError": false})),
        )
        .await,
    )
    .await;
    assert_eq!(v["result"]["resultType"], "complete");
    assert!(v["result"].get("ttlMs").is_none());
    // A method this server lacks is 404 in 2026-07-28.
    let missing =
        axum::Json(json!({"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"no"}}))
            .into_response();
    let (status, _) = read(protocol::finish(m, "resources/list", &server, missing).await).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    // A legacy answer is left as it was.
    let (status, v) =
        read(protocol::finish(Era::Legacy, "tools/list", &server, ok(json!({"tools": []}))).await)
            .await;
    assert_eq!(status, StatusCode::OK);
    assert!(v["result"].get("resultType").is_none());
}

// ── Over HTTP, through the gateway's whole router ────────────────────

/// The gateway's router, with a stored connection (read scope) and an
/// access token for it.
pub(crate) async fn served() -> (fake_aws::Fake, Router, String) {
    let f = fake_aws::start().await;
    let state = fake_aws::state_all_tables(&f.url);
    let g = StoredGrant {
        id: "01jbgrant00000000000000077".into(),
        team_id: "TEAM#fernway".into(),
        user_id: "USER#dana".into(),
        email: "dana@fernway.example".into(),
        client_id: "mcpc_fernway".into(),
        client_name: "Fernway client".into(),
        redirect_host: "localhost".into(),
        scopes: vec![READ_SCOPE.into()],
        created_at: "2026-12-21T10:00:00Z".into(),
        created_at_secs: 1,
        mfa: false,
        via: None,
        okta_sub: None,
        entra: None,
        auth_time: None,
        refresh_hash: "h".into(),
        prev_refresh_hash: None,
        refresh_expires_at: "2027-01-20T10:00:00Z".into(),
        last_used_at: None,
        revoked_at: None,
        revoked_by: None,
    };
    mcp_oauth::store(&state).create_grant(&g).await.unwrap();
    let token = mcp_oauth::issue_access(
        &g,
        &BTreeSet::from([READ_SCOPE]),
        "https://api.fernway.example",
        &state.secrets.jwt_secret,
        chrono::Utc::now().timestamp() as u64,
    )
    .unwrap();
    (f, crate::build_app(state), token)
}

async fn send(
    app: &Router,
    token: &str,
    h: HeaderMap,
    body: &Value,
) -> (StatusCode, HeaderMap, Value) {
    let mut b = Request::builder()
        .method(Method::POST)
        .uri("/mcp")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ACCEPT, "application/json, text/event-stream")
        .header(header::AUTHORIZATION, format!("Bearer {token}"));
    for (k, v) in h.iter() {
        b = b.header(k, v);
    }
    let r = app
        .clone()
        .oneshot(b.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = r.status();
    let headers = r.headers().clone();
    let bytes = axum::body::to_bytes(r.into_body(), usize::MAX)
        .await
        .unwrap();
    let v = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or(Value::Null)
    };
    (status, headers, v)
}

#[tokio::test]
async fn a_2026_07_28_client_discovers_lists_and_calls_with_no_handshake() {
    let (_f, app, token) = served().await;
    // server/discover, with no initialize before it.
    let (h, b) = modern("server/discover", json!({}));
    let (status, headers, v) = send(&app, &token, h, &b).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert!(headers[header::CONTENT_TYPE]
        .to_str()
        .unwrap()
        .starts_with("application/json"));
    assert!(headers.get("mcp-session-id").is_none());
    let r = &v["result"];
    assert_eq!(r["resultType"], "complete");
    assert_eq!(r["supportedVersions"][0], MODERN);
    assert!(r["supportedVersions"]
        .as_array()
        .unwrap()
        .contains(&json!("2025-11-25")));
    assert!(r["capabilities"]["tools"].is_object());
    assert!(r["instructions"].as_str().unwrap().contains("CoderHelm"));
    assert_eq!(r["cacheScope"], "private");
    assert!(r["ttlMs"].as_u64().is_some());
    assert_eq!(
        r["_meta"]["io.modelcontextprotocol/serverInfo"]["name"],
        "coderhelm"
    );
    assert!(r["_meta"]["io.modelcontextprotocol/serverInfo"]["version"].is_string());

    // tools/list: the connection's tools, with the 2026-07-28 fields.
    let (h, b) = modern("tools/list", json!({}));
    let (status, _, v) = send(&app, &token, h, &b).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    let tools = v["result"]["tools"].as_array().unwrap();
    assert!(tools.iter().any(|t| t["name"] == "list_runs"));
    assert_eq!(v["result"]["resultType"], "complete");
    assert_eq!(v["result"]["cacheScope"], "private");

    // tools/call of a tool that doesn't exist: invalid params, as before.
    let (h, b) = modern(
        "tools/call",
        json!({ "name": "no_such_tool", "arguments": {} }),
    );
    let (status, _, v) = send(&app, &token, h, &b).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["error"]["code"], -32602);

    // A method this server lacks: 404 with Method not found.
    let (h, b) = modern("prompts/list", json!({}));
    let (status, _, v) = send(&app, &token, h, &b).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(v["error"]["code"], -32601);

    // A version this server lacks: a modern error a client retries from.
    let (mut h, mut b) = modern("tools/list", json!({}));
    h.insert("mcp-protocol-version", "2099-01-01".parse().unwrap());
    b["params"]["_meta"]["io.modelcontextprotocol/protocolVersion"] = json!("2099-01-01");
    let (status, _, v) = send(&app, &token, h, &b).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(v["error"]["code"], -32022);
    assert_eq!(v["error"]["data"]["supported"][0], MODERN);
}

#[tokio::test]
async fn a_2026_07_28_request_still_needs_a_good_token() {
    let (_f, app, _) = served().await;
    let (h, b) = modern("server/discover", json!({}));
    let (status, headers, _) = send(&app, "nope", h, &b).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert!(headers[header::WWW_AUTHENTICATE]
        .to_str()
        .unwrap()
        .contains("resource_metadata="));
}

#[tokio::test]
async fn a_2025_11_25_client_initializes_and_lists_as_before() {
    let (_f, app, token) = served().await;
    let init = json!({"jsonrpc":"2.0","id":0,"method":"initialize","params":{
        "protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"fernway-client","version":"1.0.0"}}});
    let (status, _, v) = send(&app, &token, HeaderMap::new(), &init).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["result"]["protocolVersion"], "2025-11-25");
    assert_eq!(v["result"]["serverInfo"]["name"], "coderhelm");
    assert!(v["result"].get("resultType").is_none());
    let mut h = HeaderMap::new();
    h.insert("mcp-protocol-version", "2025-11-25".parse().unwrap());
    let note = json!({"jsonrpc":"2.0","method":"notifications/initialized"});
    let (status, _, _) = send(&app, &token, h.clone(), &note).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let (status, _, v) = send(
        &app,
        &token,
        h.clone(),
        &json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(v["result"]["tools"].as_array().unwrap().len() > 10);
    assert!(v["result"].get("resultType").is_none());
    let (status, _, v) = send(
        &app,
        &token,
        h.clone(),
        &json!({"jsonrpc":"2.0","id":2,"method":"ping"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["result"], json!({}));
    // A method this server lacks stays a 200 with -32601 for legacy clients.
    let (status, _, v) = send(
        &app,
        &token,
        h,
        &json!({"jsonrpc":"2.0","id":3,"method":"prompts/list"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["error"]["code"], -32601);
}

#[tokio::test]
async fn a_dual_era_client_asking_2026_07_28_first_stays_modern() {
    // The probe that used to get a bare 400 (and sent such clients back to
    // initialize) is answered.
    let (_f, app, token) = served().await;
    let (h, b) = modern("server/discover", json!({}));
    let (status, _, v) = send(&app, &token, h, &b).await;
    assert_eq!(status, StatusCode::OK);
    assert!(v["result"]["supportedVersions"]
        .as_array()
        .unwrap()
        .contains(&json!(MODERN)));
}

#[tokio::test]
async fn a_browser_client_may_send_the_2026_07_28_headers() {
    let (_f, app, _) = served().await;
    let r = app
        .oneshot(
            Request::builder()
                .method(Method::OPTIONS)
                .uri("/mcp")
                .header(header::ORIGIN, "https://inspector.fernway.example")
                .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
                .header(
                    header::ACCESS_CONTROL_REQUEST_HEADERS,
                    "authorization, content-type, mcp-protocol-version, mcp-method, mcp-name",
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let allowed = r.headers()[header::ACCESS_CONTROL_ALLOW_HEADERS]
        .to_str()
        .unwrap()
        .to_ascii_lowercase();
    for h in [
        "mcp-protocol-version",
        "mcp-method",
        "mcp-name",
        "authorization",
    ] {
        assert!(allowed.contains(h), "{h} in {allowed}");
    }
}

/// Serves the gateway on a local port for MCP clients run by hand (the
/// official SDKs and the Inspector), with a stored connection and its
/// access token written to `MCP_SERVE_OUT` as `<url> <token>`. Runs for
/// `MCP_SERVE_SECS` seconds (default 600).
///
/// `MCP_SERVE_OUT=/path/out cargo test -p gateway serve_mcp_for_clients -- --ignored`
#[tokio::test]
#[ignore]
async fn serve_mcp_for_clients() {
    let (_f, app, token) = served().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let out = std::env::var("MCP_SERVE_OUT").expect("MCP_SERVE_OUT");
    std::fs::write(&out, format!("{url} {token}\n")).unwrap();
    let secs: u64 = std::env::var("MCP_SERVE_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(600);
    let _ = tokio::time::timeout(
        std::time::Duration::from_secs(secs),
        axum::serve(listener, app),
    )
    .await;
}
