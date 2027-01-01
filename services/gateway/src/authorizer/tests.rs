use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

const SECRET: &str = "test-secret-at-least-thirty-two-bytes!";

/// Key records in memory, counting reads.
#[derive(Default)]
struct Records {
    api: HashMap<String, String>,
    knowledge: HashMap<String, String>,
    reads: AtomicUsize,
    broken: bool,
}

impl KeyRecords for Records {
    async fn api_key_hash(&self, id: &str) -> Result<Option<String>, String> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        if self.broken {
            return Err("throttled".into());
        }
        Ok(self.api.get(id).cloned())
    }
    async fn knowledge_key_hash(&self, id: &str) -> Result<Option<String>, String> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        if self.broken {
            return Err("throttled".into());
        }
        Ok(self.knowledge.get(id).cloned())
    }
}

fn authorizer(records: Records) -> Authorizer<Records> {
    Authorizer::new(SECRET.to_string(), records)
}

fn ask(route_key: &str, headers: &[(&str, &str)], cookies: &[&str]) -> Ask {
    Ask {
        route_key: route_key.to_string(),
        headers: headers
            .iter()
            .map(|(k, v)| (k.to_ascii_lowercase(), v.to_string()))
            .collect(),
        cookies: cookies.iter().map(|c| c.to_string()).collect(),
    }
}

fn session(secret: &str, ttl: i64) -> String {
    // A session as the gateway mints it, or (ttl < 0) one that has expired.
    if ttl > 0 {
        return crate::auth::jwt::create_token(
            "USER#u-1",
            "TEAM#t-1",
            "dev@example.org",
            "member",
            None,
            secret,
            ttl as u64,
        )
        .unwrap();
    }
    let now = chrono::Utc::now().timestamp();
    jsonwebtoken::encode(
        &jsonwebtoken::Header::default(),
        &json!({ "sub": "USER#u-1", "team_id": "TEAM#t-1", "aud": "coderhelm-dashboard", "iat": now - 900_000, "exp": now + ttl }),
        &jsonwebtoken::EncodingKey::from_secret(secret.as_bytes()),
    )
    .unwrap()
}

fn cookie(token: &str) -> String {
    format!("{SESSION_COOKIE}={token}")
}

#[test]
fn the_route_table_is_whole() {
    let all = routes();
    assert!(all.len() >= 30, "the table parsed");
    let mut seen = HashSet::new();
    for r in all {
        assert!(r.path.starts_with('/'), "{}", r.path);
        assert!(!r.methods.is_empty(), "{}", r.path);
        for m in &r.methods {
            assert!(
                ["GET", "POST", "PUT", "DELETE", "OPTIONS"].contains(&m.as_str()),
                "{m} {}",
                r.path
            );
            // One rule per route key within a layout.
            assert!(
                seen.insert((m.clone(), r.path.clone(), r.only.clone())),
                "{m} {} twice",
                r.path
            );
        }
        match r.auth {
            Auth::Public | Auth::CredentialOrNone => assert!(
                r.why.as_deref().is_some_and(|w| w.len() > 20),
                "{} needs its reason",
                r.path
            ),
            Auth::Signature => {
                assert!(r.signature.is_some(), "{}", r.path)
            }
            _ => {}
        }
        if let Some(o) = &r.only {
            assert!(
                ["hosted", "self_hosted", "hybrid"].contains(&o.as_str()),
                "{o}"
            );
        }
    }
    // Preflights never carry credentials: OPTIONS is public wherever it is.
    for r in all
        .iter()
        .filter(|r| r.methods.iter().any(|m| m == "OPTIONS"))
    {
        assert_eq!(r.auth, Auth::Public, "OPTIONS {}", r.path);
    }
    assert_eq!(
        route_for("GET /api/{proxy+}").unwrap().auth,
        Auth::Credential
    );
    assert_eq!(
        route_for("GET /api/me").unwrap().auth,
        Auth::CredentialOrNone
    );
    assert_eq!(route_for("POST /mcp").unwrap().auth, Auth::Mcp);
    assert_eq!(route_for("OPTIONS /mcp").unwrap().auth, Auth::Public);
    assert!(route_for("PATCH /api/{proxy+}").is_none());
}

#[test]
fn a_signature_header_names_the_route_and_its_check() {
    for (path, sig, header) in [
        ("/webhooks/github", Signature::Github, "x-hub-signature-256"),
        ("/webhooks/stripe", Signature::Stripe, "stripe-signature"),
        (
            "/webhooks/relay",
            Signature::Relay,
            common::hybrid::sign::RELAY_HEADER,
        ),
        (
            "/webhooks/alerts/sns",
            Signature::Sns,
            "x-amz-sns-message-type",
        ),
        (
            "/webhooks/tasks/{hook}",
            Signature::Task,
            common::webhooks::sign::SIGNATURE_HEADER,
        ),
    ] {
        let r = route_for(&format!("POST {path}")).unwrap();
        assert_eq!(r.signature, Some(sig));
        // API Gateway's identity source is the header the check reads, so a
        // request without it is answered 401 before the authorizer runs.
        assert_eq!(r.header.as_deref().unwrap().to_ascii_lowercase(), header);
    }
}

#[tokio::test]
async fn an_api_route_takes_a_session_this_install_signed() {
    let a = authorizer(Records::default());
    let good = session(SECRET, 3600);
    assert_eq!(
        a.decide(&ask("GET /api/{proxy+}", &[], &[&cookie(&good)]))
            .await,
        Ok(())
    );
    // Expired, but signed here: on to the gateway's 401 (sign in again).
    let expired = session(SECRET, -60);
    assert_eq!(
        a.decide(&ask("POST /api/{proxy+}", &[], &[&cookie(&expired)]))
            .await,
        Ok(())
    );
    // Signed with another secret, or not a token at all: refused.
    let forged = session("another-secret-at-least-thirty-two!!", 3600);
    for bad in [forged.as_str(), "not-a-token", "a.b.c"] {
        assert_eq!(
            a.decide(&ask("GET /api/{proxy+}", &[], &[&cookie(bad)]))
                .await,
            Err(Refusal::NotIssuedHere),
            "{bad}"
        );
    }
    // An unsigned token (alg none) is never one of the install's.
    let none = format!(
        "{}.{}.",
        base64_url(r#"{"alg":"none","typ":"JWT"}"#),
        base64_url(r#"{"sub":"USER#u-1","aud":"coderhelm-dashboard","exp":9999999999}"#)
    );
    assert_eq!(
        a.decide(&ask("GET /api/{proxy+}", &[], &[&cookie(&none)]))
            .await,
        Err(Refusal::NotIssuedHere)
    );
}

fn base64_url(s: &str) -> String {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(s)
}

#[tokio::test]
async fn an_api_route_without_a_credential_is_refused_but_the_health_read_goes_on() {
    let a = authorizer(Records::default());
    assert_eq!(
        a.decide(&ask("GET /api/{proxy+}", &[], &[])).await,
        Err(Refusal::NoCredential)
    );
    // Other cookies are no credential.
    assert_eq!(
        a.decide(&ask("DELETE /api/{proxy+}", &[], &["theme=dark"]))
            .await,
        Err(Refusal::NoCredential)
    );
    // GET /api/me: the gateway's 401 is what the dashboard and the health
    // checks read.
    assert_eq!(a.decide(&ask("GET /api/me", &[], &[])).await, Ok(()));
    // A credential that isn't the install's is still refused there.
    assert_eq!(
        a.decide(&ask("GET /api/me", &[], &[&cookie("forged")]))
            .await,
        Err(Refusal::NotIssuedHere)
    );
}

#[tokio::test]
async fn runner_stream_and_mcp_tokens_are_the_installs_own() {
    let a = authorizer(Records::default());
    let runner = crate::routes::local_runs::token::issue_runner(
        "USER#u-1", "TEAM#t-1", "dev1", "", SECRET, 1,
    );
    assert_eq!(
        a.decide(&ask(
            "POST /api/{proxy+}",
            &[("Authorization", &format!("Bearer {runner}"))],
            &[]
        ))
        .await,
        Ok(()),
        "a runner token from long ago: the gateway answers 401 and the runner refreshes"
    );
    let stream = session(SECRET, 60);
    assert_eq!(
        a.decide(&ask(
            "POST /api/{proxy+}",
            &[(crate::auth::jwt::STREAM_TOKEN_HEADER, &stream)],
            &[]
        ))
        .await,
        Ok(())
    );
    // A cookie that is good wins over a stray Authorization header.
    assert_eq!(
        a.decide(&ask(
            "GET /api/{proxy+}",
            &[("Authorization", "Bearer junk")],
            &[&cookie(&stream)]
        ))
        .await,
        Ok(())
    );
    assert_eq!(
        a.decide(&ask(
            "GET /api/{proxy+}",
            &[("Authorization", "Basic dXNlcjpwYXNz")],
            &[]
        ))
        .await,
        Err(Refusal::NoCredential)
    );
}

fn api_key() -> (String, String, String) {
    let k = api_keys::generate();
    (k.id, k.token, k.hash)
}

#[tokio::test]
async fn an_api_key_counts_when_its_hash_is_on_record_and_is_read_once_a_minute() {
    let (id, token, hash) = api_key();
    let mut r = Records::default();
    r.api.insert(id, hash);
    let a = authorizer(r);
    let with = |t: &str| {
        ask(
            "GET /api/{proxy+}",
            &[("authorization", &format!("Bearer {t}"))],
            &[],
        )
    };
    assert_eq!(a.decide(&with(&token)).await, Ok(()));
    assert_eq!(a.decide(&with(&token)).await, Ok(()));
    assert_eq!(
        a.keys.reads.load(Ordering::SeqCst),
        1,
        "the second was remembered"
    );

    // Another key, a key shaped wrong, a known id with the wrong secret.
    let (_, other, _) = api_key();
    let wrong_secret = format!("{}{}", &token[..token.len() - 4], "AAAA");
    for bad in [other.as_str(), "chk_short", wrong_secret.as_str()] {
        assert_eq!(
            a.decide(&with(bad)).await,
            Err(Refusal::NotIssuedHere),
            "{bad}"
        );
    }
    // An API key never counts on /mcp.
    assert_eq!(
        a.decide(&ask(
            "POST /mcp",
            &[("authorization", &format!("Bearer {token}"))],
            &[]
        ))
        .await,
        Err(Refusal::NotIssuedHere)
    );
}

#[tokio::test]
async fn a_key_record_that_cannot_be_read_refuses() {
    let (_, token, _) = api_key();
    let a = authorizer(Records {
        broken: true,
        ..Default::default()
    });
    assert_eq!(
        a.decide(&ask(
            "GET /api/{proxy+}",
            &[("authorization", &format!("Bearer {token}"))],
            &[]
        ))
        .await,
        Err(Refusal::NotIssuedHere)
    );
}

#[tokio::test]
async fn mcp_lets_the_sign_in_challenge_through_and_checks_any_credential() {
    let k = knowledge_keys::generate();
    let mut r = Records::default();
    r.knowledge.insert(k.id.clone(), k.hash.clone());
    let a = authorizer(r);
    // No credential: the gateway answers 401 with where to sign in.
    for m in ["POST", "GET", "DELETE"] {
        assert_eq!(a.decide(&ask(&format!("{m} /mcp"), &[], &[])).await, Ok(()));
    }
    let access = session(SECRET, 3600);
    assert_eq!(
        a.decide(&ask(
            "POST /mcp",
            &[("Authorization", &format!("Bearer {access}"))],
            &[]
        ))
        .await,
        Ok(())
    );
    // A knowledge key, as a bearer token or in X-Api-Key (AgentCore Gateway).
    for h in [
        ("Authorization", format!("Bearer {}", k.token)),
        ("X-Api-Key", k.token.clone()),
    ] {
        assert_eq!(
            a.decide(&ask("POST /mcp", &[(h.0, &h.1)], &[])).await,
            Ok(()),
            "{}",
            h.0
        );
    }
    let forged = session("another-secret-at-least-thirty-two!!", 3600);
    assert_eq!(
        a.decide(&ask(
            "POST /mcp",
            &[("Authorization", &format!("Bearer {forged}"))],
            &[]
        ))
        .await,
        Err(Refusal::NotIssuedHere)
    );
    let unknown = knowledge_keys::generate().token;
    assert_eq!(
        a.decide(&ask("POST /mcp", &[("x-api-key", &unknown)], &[]))
            .await,
        Err(Refusal::NotIssuedHere)
    );
}

#[tokio::test]
async fn webhooks_need_their_signature_header_well_formed() {
    let a = authorizer(Records::default());
    let hex = "a".repeat(64);
    let good: [(&str, (&str, String)); 4] = [
        (
            "POST /webhooks/github",
            ("X-Hub-Signature-256", format!("sha256={hex}")),
        ),
        (
            "POST /webhooks/stripe",
            (
                "Stripe-Signature",
                format!("t=1761436800,v1={hex},v1={hex},v0=ignored"),
            ),
        ),
        (
            "POST /webhooks/relay",
            (
                "X-CoderHelm-Relay-Signature",
                format!("t=1761436800,d=72d3162e-cc78-11e3-81ab-4c9367dc0958,v1={hex},v2={hex}"),
            ),
        ),
        (
            "POST /webhooks/alerts/sns",
            ("x-amz-sns-message-type", "Notification".to_string()),
        ),
    ];
    let topic = (
        "x-amz-sns-topic-arn",
        "arn:aws:sns:us-east-1:111122223333:alerts",
    );
    for (route, (h, v)) in &good {
        assert_eq!(
            a.decide(&ask(route, &[(h, v), topic], &[])).await,
            Ok(()),
            "{route}"
        );
    }
    let bad: [(&str, (&str, &str)); 9] = [
        (
            "POST /webhooks/github",
            ("X-Hub-Signature-256", "sha256=xyz"),
        ),
        ("POST /webhooks/github", ("X-Hub-Signature-256", "sha1=abc")),
        ("POST /webhooks/github", ("X-Other", "sha256=abc")),
        ("POST /webhooks/stripe", ("Stripe-Signature", "v1=abc")),
        ("POST /webhooks/stripe", ("Stripe-Signature", "garbage")),
        (
            "POST /webhooks/relay",
            ("X-CoderHelm-Relay-Signature", "t=1,v1=abc"),
        ),
        ("POST /webhooks/relay", ("X-CoderHelm-Relay-Signature", "")),
        (
            "POST /webhooks/alerts/sns",
            ("x-amz-sns-message-type", "Hello"),
        ),
        ("POST /webhooks/alerts/sns", ("x-other", "Notification")),
    ];
    for (route, (h, v)) in bad {
        assert_eq!(
            a.decide(&ask(route, &[(h, v), topic], &[])).await,
            Err(Refusal::BadSignatureHeader),
            "{route} {h}: {v}"
        );
    }
    // SNS without its topic header.
    assert_eq!(
        a.decide(&ask(
            "POST /webhooks/alerts/sns",
            &[("x-amz-sns-message-type", "Notification")],
            &[]
        ))
        .await,
        Err(Refusal::BadSignatureHeader)
    );
}

#[tokio::test]
async fn a_route_it_does_not_guard_is_refused() {
    let a = authorizer(Records::default());
    let good = session(SECRET, 3600);
    for route in [
        "GET /nowhere",
        "",
        "POST /auth/{proxy+}",
        "POST /webhooks/ci/{proxy+}",
    ] {
        assert!(
            a.decide(&ask(route, &[], &[&cookie(&good)])).await.is_err(),
            "{route}"
        );
    }
}

#[tokio::test]
async fn the_answer_reads_api_gateways_event() {
    let a = authorizer(Records::default());
    let good = session(SECRET, 3600);
    // Payload 2.0, as API Gateway sends it: cookies apart from the headers.
    let event = json!({
        "version": "2.0",
        "type": "REQUEST",
        "routeArn": "arn:aws:execute-api:us-east-1:111122223333:abcdef1234/$default/GET/api/runs",
        "identitySource": null,
        "routeKey": "GET /api/{proxy+}",
        "rawPath": "/api/runs",
        "cookies": ["theme=dark", cookie(&good)],
        "headers": { "accept": "application/json" },
        "requestContext": { "http": { "method": "GET", "path": "/api/runs" } }
    });
    assert_eq!(a.answer(&event).await, json!({ "isAuthorized": true }));
    let mut refused = event.clone();
    refused["cookies"] = json!(["theme=dark"]);
    assert_eq!(a.answer(&refused).await, json!({ "isAuthorized": false }));
    // A Cookie header left in place counts as well.
    let mut header = refused.clone();
    header["headers"]["cookie"] = json!(format!("theme=dark; {}", cookie(&good)));
    assert_eq!(a.answer(&header).await, json!({ "isAuthorized": true }));
}

#[test]
fn an_empty_secret_signs_nothing() {
    let t = session(SECRET, 3600);
    assert!(signed_here(&t, SECRET));
    assert!(!signed_here(&t, ""));
}

/// A task's signed call: its three headers, as the caller's library sends
/// them. The gateway checks the signature itself.
#[tokio::test]
async fn a_tasks_call_needs_its_three_headers() {
    use common::webhooks::sign;
    let a = authorizer(Records::default());
    let secret = sign::new_secret();
    let signed = sign::header(&[&secret], "msg_1", 1761436800, b"{}").unwrap();
    let route = "POST /webhooks/tasks/{hook}";
    let id = (sign::ID_HEADER, "msg_1");
    let at = (sign::TIMESTAMP_HEADER, "1761436800");
    let sig = (sign::SIGNATURE_HEADER, signed.as_str());
    let two = format!("v2,other {signed}");
    for good in [[id, at, sig], [id, at, (sign::SIGNATURE_HEADER, &two)]] {
        assert_eq!(a.decide(&ask(route, &good, &[])).await, Ok(()));
    }
    let bad: [&[(&str, &str)]; 6] = [
        &[at, sig],
        &[id, sig],
        &[id, at],
        &[id, (sign::TIMESTAMP_HEADER, "today"), sig],
        &[id, at, (sign::SIGNATURE_HEADER, "v1,c2hvcnQ=")],
        &[id, at, (sign::SIGNATURE_HEADER, "garbage")],
    ];
    for headers in bad {
        assert_eq!(
            a.decide(&ask(route, headers, &[])).await,
            Err(Refusal::BadSignatureHeader),
            "{headers:?}"
        );
    }
}

/// The chat routes name no header in the table, so the function alone
/// refuses a request whose sender's header is missing or malformed.
#[tokio::test]
async fn a_chat_call_needs_its_senders_header() {
    let a = authorizer(Records::default());
    let hex = "a".repeat(64);
    let v0 = format!("v0={hex}");
    let at = ("x-slack-request-timestamp", "1761436800");
    let sig = ("x-slack-signature", v0.as_str());
    let own = format!("t=1761436800,v1={hex}");
    let turn = common::chat_apps::turn::SIGNATURE_HEADER;
    let events = "POST /webhooks/slack/events";
    let actions = "POST /webhooks/slack/actions";
    let teams = "POST /webhooks/teams/messages";
    let chat = "POST /webhooks/chat/turn";
    let good: [(&str, &[(&str, &str)]); 4] = [
        (events, &[at, sig]),
        (actions, &[at, sig]),
        (teams, &[("authorization", "Bearer aa.bb.cc")]),
        (chat, &[(turn, &own)]),
    ];
    for (route, headers) in good {
        assert!(route_for(route).unwrap().header.is_none(), "{route}");
        assert_eq!(a.decide(&ask(route, headers, &[])).await, Ok(()), "{route}");
    }
    let session = cookie(&session(SECRET, 3600));
    let bad: [(&str, &[(&str, &str)]); 11] = [
        (events, &[]),
        (events, &[at]),
        (events, &[sig]),
        (events, &[at, ("x-slack-signature", &hex)]),
        (actions, &[]),
        (actions, &[("x-slack-request-timestamp", "today"), sig]),
        (teams, &[]),
        (teams, &[("authorization", "Bearer aa.bb")]),
        (teams, &[("authorization", "HMAC aa.bb.cc")]),
        (chat, &[]),
        (chat, &[(turn, "t=1761436800,v1=abc")]),
    ];
    for (route, headers) in bad {
        // A session is no substitute for the sender's signature.
        assert_eq!(
            a.decide(&ask(route, headers, &[&session])).await,
            Err(Refusal::BadSignatureHeader),
            "{route} {headers:?}"
        );
    }
}

/// Closed on purpose: a message from Slack or Teams must come from a linked
/// member before it can start a run, and these two don't ask who sent it.
/// Any other new address goes in api-routes.json.
const CLOSED: [&str; 2] = [
    "POST /webhooks/slack/plugins",
    "POST /webhooks/teams/plugins/:token",
];

/// Every webhook the gateway serves is let through, except [`CLOSED`].
///
/// API Gateway answers 404 for a path that isn't in the table, before the
/// gateway runs: a webhook it serves and the table misses works in every
/// test and on no install.
#[test]
fn every_webhook_the_gateway_serves_is_let_through() {
    let main = include_str!("../main.rs");
    let from = main.find("let webhook_routes = Router::new()").unwrap();
    let part = &main[from..from + main[from..].find("let auth_routes").unwrap()];
    let let_through = |method: &str, path: &str| {
        let parts: Vec<&str> = path.split('/').collect();
        routes().iter().any(|r| {
            let rule: Vec<&str> = r.path.split('/').collect();
            let greedy = rule.last().is_some_and(|l| l.ends_with("+}"));
            let fits = if greedy {
                parts.len() >= rule.len()
            } else {
                parts.len() == rule.len()
            };
            r.only.is_none()
                && r.methods.iter().any(|m| m == method)
                && fits
                && rule
                    .iter()
                    .zip(&parts)
                    .all(|(want, got)| want.starts_with('{') || want == got)
        })
    };
    let (mut seen, mut missing) = (0, Vec::new());
    for call in part.split(".route(").skip(1) {
        let path = call.split('"').nth(1).unwrap();
        for (word, method) in [
            (" get(", "GET"),
            (" post(", "POST"),
            (" put(", "PUT"),
            (" delete(", "DELETE"),
        ] {
            if call.contains(word) {
                seen += 1;
                let path = format!("/webhooks{path}");
                if !let_through(method, &path) {
                    missing.push(format!("{method} {path}"));
                }
            }
        }
    }
    assert!(seen >= 14, "only {seen} webhook routes read");
    missing.sort();
    assert_eq!(
        missing, CLOSED,
        "a new address goes in api-routes.json; the closed two wait for a linked sender"
    );
}
