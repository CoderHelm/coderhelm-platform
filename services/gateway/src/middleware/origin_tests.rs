use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use axum::{body::Body, routing::post, Router};
use tower::ServiceExt;

const KEY: &str = "0123456789abcdef0123456789abcdef";

struct Fake {
    settings: std::sync::Mutex<Result<Settings, String>>,
    door: std::sync::Mutex<Result<bool, String>>,
    asked: AtomicUsize,
}

#[async_trait]
impl Source for Arc<Fake> {
    async fn settings(&self) -> Result<Settings, String> {
        self.settings.lock().unwrap().clone()
    }
    async fn door_sends_the_key(&self) -> Result<bool, String> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        self.door.lock().unwrap().clone()
    }
}

fn fake(mode: Mode, door: Result<bool, String>) -> (Arc<Fake>, Arc<OriginLock>) {
    let f = Arc::new(Fake {
        settings: std::sync::Mutex::new(Ok(Settings {
            key: Some(KEY.into()),
            mode,
        })),
        door: std::sync::Mutex::new(door),
        asked: AtomicUsize::new(0),
    });
    let lock = Arc::new(OriginLock::new(Box::new(f.clone())));
    (f, lock)
}

/// As if what is kept was read `by` earlier.
async fn age<T>(kept: &Kept<T>, by: Duration) {
    if let Some((at, _)) = kept.lock().await.as_mut() {
        *at = at.checked_sub(by).expect("a clock older than a minute");
    }
}

/// Answers with what the handler saw: how the request came, and whether the key was still on it.
async fn ask(lock: &Arc<OriginLock>, key: Option<&str>) -> (StatusCode, String) {
    let l = lock.clone();
    let app = Router::new()
        .route(
            "/webhooks/github",
            post(|req: Request| async move {
                format!(
                    "{:?} {}",
                    req.extensions().get::<Via>(),
                    req.headers().contains_key(HEADER)
                )
            }),
        )
        .layer(axum::middleware::from_fn(
            move |req: Request, next: Next| {
                let l = l.clone();
                async move { l.run(req, next).await }
            },
        ));
    let mut req = axum::http::Request::post("/webhooks/github");
    if let Some(k) = key {
        req = req.header(HEADER, k);
    }
    let res = app.oneshot(req.body(Body::empty()).unwrap()).await.unwrap();
    let status = res.status();
    let body = axum::body::to_bytes(res.into_body(), 4096).await.unwrap();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

#[tokio::test]
async fn a_request_with_the_key_came_through_the_front_door_and_loses_the_key() {
    let (f, lock) = fake(Mode::Enforce, Ok(true));
    let (status, saw) = ask(&lock, Some(KEY)).await;
    assert_eq!(
        (status, saw.as_str()),
        (StatusCode::OK, "Some(FrontDoor) false")
    );
    assert_eq!(f.asked.load(Ordering::SeqCst), 0, "nothing to confirm");
}

#[tokio::test]
async fn without_the_key_it_is_refused_only_when_enforcing() {
    for key in [None, Some("wrong"), Some(""), Some(&KEY[..31])] {
        let (_, lock) = fake(Mode::Enforce, Ok(true));
        assert_eq!(ask(&lock, key).await.0, StatusCode::FORBIDDEN, "{key:?}");
        let (_, lock) = fake(Mode::Observe, Ok(true));
        assert_eq!(
            ask(&lock, key).await,
            (StatusCode::OK, "Some(Direct) false".into())
        );
    }
}

#[tokio::test]
async fn a_distribution_that_stopped_sending_the_key_locks_nobody_out() {
    for door in [Ok(false), Err("throttled".to_string())] {
        let (_, lock) = fake(Mode::Enforce, door);
        assert_eq!(
            ask(&lock, None).await,
            (StatusCode::OK, "None false".into())
        );
    }
}

#[tokio::test]
async fn a_rollback_is_noticed_within_seconds() {
    let (f, lock) = fake(Mode::Enforce, Ok(true));
    assert_eq!(ask(&lock, None).await.0, StatusCode::FORBIDDEN);
    *f.door.lock().unwrap() = Ok(false);
    age(&lock.confirmed, CONFIRMED_FOR).await;
    assert_eq!(ask(&lock, None).await.0, StatusCode::OK);
}

#[tokio::test]
async fn many_direct_requests_ask_the_front_door_once() {
    let (f, lock) = fake(Mode::Enforce, Ok(true));
    for _ in 0..50 {
        ask(&lock, None).await;
    }
    assert_eq!(f.asked.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn settings_that_cant_be_read_keep_the_last_ones_and_none_does_nothing() {
    let (f, lock) = fake(Mode::Enforce, Ok(true));
    assert_eq!(ask(&lock, None).await.0, StatusCode::FORBIDDEN);
    *f.settings.lock().unwrap() = Err("throttled".into());
    age(&lock.settings, SETTINGS_FOR).await;
    assert_eq!(ask(&lock, None).await.0, StatusCode::FORBIDDEN);

    let (f, lock) = fake(Mode::Off, Ok(true));
    assert_eq!(ask(&lock, None).await.0, StatusCode::OK);
    assert_eq!(f.asked.load(Ordering::SeqCst), 0);
    let (f, lock) = fake(Mode::Enforce, Ok(true));
    *f.settings.lock().unwrap() = Ok(Settings {
        key: None,
        mode: Mode::Enforce,
    });
    assert_eq!(ask(&lock, None).await.0, StatusCode::OK);
}

/// Observing refuses nothing, whatever the key, the confirmation or the
/// settings do, before and after they go wrong.
#[tokio::test]
async fn observe_never_refuses() {
    for door in [Ok(true), Ok(false), Err("throttled".to_string())] {
        for key in [None, Some(""), Some("wrong"), Some(KEY)] {
            let (f, lock) = fake(Mode::Observe, door.clone());
            assert_eq!(ask(&lock, key).await.0, StatusCode::OK);
            *f.settings.lock().unwrap() = Err("throttled".into());
            age(&lock.settings, SETTINGS_FOR).await;
            age(&lock.confirmed, CONFIRMED_FOR).await;
            assert_eq!(ask(&lock, key).await.0, StatusCode::OK);
        }
    }
}

#[derive(Clone, Default)]
struct Lines(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Lines {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Neither the key nor what a caller sent in its place is in a log line or
/// an answer.
#[tokio::test]
async fn the_key_is_in_no_log_line_and_no_answer() {
    let lines = Lines::default();
    let w = lines.clone();
    let _log = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .json()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(move || w.clone())
            .finish(),
    );
    let sent = "what-a-caller-sent";
    for mode in [Mode::Observe, Mode::Enforce] {
        for door in [Ok(true), Ok(false), Err("throttled".to_string())] {
            for key in [None, Some(sent), Some(KEY)] {
                let (_, lock) = fake(mode, door.clone());
                let (_, answer) = ask(&lock, key).await;
                assert!(!answer.contains(KEY) && !answer.contains(sent));
            }
        }
    }
    let log = String::from_utf8(lines.0.lock().unwrap().clone()).unwrap();
    assert!(log.contains("Request didn't come through the front door"));
    assert!(log.contains("not confirmed"));
    assert!(!log.contains(KEY) && !log.contains(sent), "{log}");
}

#[test]
fn a_log_line_names_the_area_never_a_path_with_a_token() {
    assert_eq!(area("/webhooks/jira/tok_secret"), "webhooks");
    assert_eq!(area("/tok_secret"), "other");
}

/// API Gateway's event for a webhook CloudFront forwarded: the hop CloudFront
/// added, the headers it adds, the key, and the body as API Gateway sends it
/// (text as text, anything else in base64).
fn through_cloudfront(
    body: &[u8],
    signature: &str,
    base64_body: bool,
) -> axum::http::Request<lambda_http::Body> {
    use base64::Engine;
    let sent = if base64_body {
        base64::engine::general_purpose::STANDARD.encode(body)
    } else {
        String::from_utf8(body.to_vec()).unwrap()
    };
    let event = json!({
        "version": "2.0",
        "routeKey": "POST /webhooks/github",
        "rawPath": "/webhooks/github",
        "rawQueryString": "",
        "headers": {
            "content-type": "application/json",
            "content-length": body.len().to_string(),
            "x-github-event": "ping",
            "x-hub-signature-256": signature,
            "x-forwarded-for": "198.51.100.7, 64.252.1.1",
            "via": "2.0 abc.cloudfront.net (CloudFront)",
            "x-amz-cf-id": "abc",
            HEADER: KEY,
        },
        "requestContext": {
            "accountId": "111122223333",
            "apiId": "abc",
            "domainName": "abc.execute-api.us-east-1.amazonaws.com",
            "http": {
                "method": "POST",
                "path": "/webhooks/github",
                "protocol": "HTTP/1.1",
                "sourceIp": "64.252.1.1",
            },
            "requestId": "r",
            "stage": "$default",
            "timeEpoch": 0,
        },
        "body": sent,
        "isBase64Encoded": base64_body,
    });
    lambda_http::request::from_str(&event.to_string()).unwrap()
}

fn github_signature(body: &[u8]) -> String {
    use hmac::Mac;
    let mut mac = hmac::Hmac::<sha2::Sha256>::new_from_slice(b"ws").unwrap();
    mac.update(body);
    format!("sha256={}", hex::encode(mac.finalize().into_bytes()))
}

/// Bodies whose bytes would change if anything on the way decoded, trimmed
/// or re-encoded them.
fn bodies() -> Vec<Vec<u8>> {
    vec![
        "{\"zen\":\"ünïcode \u{1F680}\",  \"a\" : 1.0}\r\n"
            .as_bytes()
            .to_vec(),
        b"{\"diff\":\"--- a\\n+++ b\\n; DROP TABLE users; $(curl x) <script>\"}".to_vec(),
        b" {\"spaces\":\"kept\"}\n\n".to_vec(),
    ]
}

/// The whole gateway: a webhook signed over its raw body verifies after
/// CloudFront, and one changed byte is still refused. (A signed ping names no
/// installation, so past the signature it is a 400.)
#[tokio::test]
async fn a_signed_webhook_still_verifies_through_cloudfront() {
    let state = || {
        crate::tests::state_with_secrets(json!({
            "jwt_secret": "test",
            "github_webhook_secret": "ws",
        }))
    };
    for body in bodies() {
        for base64_body in [false, true] {
            let (_, lock) = fake(Mode::Enforce, Ok(true));
            let app = |lock: Arc<OriginLock>| {
                crate::build_app(state()).layer(axum::middleware::from_fn(
                    move |req: Request, next: Next| {
                        let l = lock.clone();
                        async move { l.run(req, next).await }
                    },
                ))
            };
            let good = through_cloudfront(&body, &github_signature(&body), base64_body);
            let res = app(lock.clone()).oneshot(good).await.unwrap();
            assert_eq!(res.status(), StatusCode::BAD_REQUEST);

            let mut changed = body.clone();
            changed.push(b' ');
            let bad = through_cloudfront(&changed, &github_signature(&body), base64_body);
            let res = app(lock).oneshot(bad).await.unwrap();
            assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
        }
    }
}

/// Every provider's signature is over these bytes; and the caller's address
/// is the one CloudFront saw, not CloudFront's own.
#[tokio::test]
async fn the_body_arrives_byte_for_byte_with_the_callers_address() {
    use crate::middleware::rate_limit::ClientIp;
    for body in bodies() {
        for base64_body in [false, true] {
            let (_, lock) = fake(Mode::Observe, Ok(true));
            let app = Router::new()
                .route(
                    "/webhooks/github",
                    post(|ip: ClientIp, b: axum::body::Bytes| async move {
                        assert_eq!(ip.0, "198.51.100.7");
                        b
                    }),
                )
                .layer(axum::middleware::from_fn(
                    move |req: Request, next: Next| {
                        let l = lock.clone();
                        async move { l.run(req, next).await }
                    },
                ));
            let res = app
                .oneshot(through_cloudfront(&body, "", base64_body))
                .await
                .unwrap();
            let got = axum::body::to_bytes(res.into_body(), 4096).await.unwrap();
            assert_eq!(&got[..], &body[..]);
        }
    }
}
