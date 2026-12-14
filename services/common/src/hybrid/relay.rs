//! The hosted event relay: forward one event to a linked install, re-signed,
//! and record each attempt on the delivery.
//!
//! The gateway forwards right away when an event arrives; a failure is
//! retried by the worker (a `relay_retry` job on the tickets queue, delayed
//! by [`crate::deliveries::next_retry_secs`]) for about 24 hours. The event's
//! body is held in the data bucket ([`payload_key`]) only while it may still
//! be retried, and deleted when it is delivered or given up on (the bucket's
//! lifecycle rule removes anything left after two days).

use std::time::Instant;

use crate::deliveries::{self, Attempt, Delivery, Status};

use super::{hosted_sig, sign};

/// The install's relay intake, from its origin (`https://…`).
pub fn target(origin: &str) -> String {
    format!("{}/webhooks/relay", origin.trim_end_matches('/'))
}

/// Where a held event body lives in the data bucket.
pub fn payload_key(delivery_id: &str) -> String {
    format!("relay/{delivery_id}.json")
}

/// The settings-table partition for an install's records on the hosted side.
pub fn install_pk(install_id: &str) -> String {
    format!("HYBRID#{install_id}")
}

/// The Deliveries source of a relay forward, by provider: `relay` for
/// GitHub (as it has always been), `relay_jira` for Jira. Kept apart so the
/// overview counts, filters and times each provider on its own.
pub fn source_for(provider: &str) -> &'static str {
    match provider {
        "jira" => "relay_jira",
        _ => "relay",
    }
}

/// The provider a relay record forwards for (`github` or `jira`), or None
/// for a record that isn't a relay forward.
pub fn provider_of(source: &str) -> Option<&'static str> {
    match source {
        "relay" => Some("github"),
        "relay_jira" => Some("jira"),
        _ => None,
    }
}

/// Whether a Deliveries source is a relay forward (any provider).
pub fn is_relay_source(source: &str) -> bool {
    provider_of(source).is_some()
}

/// The source and event headers a held relay record is sent again with:
/// the provider, and the event without the record's `jira.` prefix or
/// GitHub's `.action` suffix.
pub fn resend_route(d: &Delivery) -> (&'static str, String) {
    match provider_of(&d.source) {
        Some("jira") => (
            "jira",
            d.event
                .strip_prefix("jira.")
                .unwrap_or(&d.event)
                .to_string(),
        ),
        _ => (
            "github",
            d.event.split('.').next().unwrap_or("").to_string(),
        ),
    }
}

/// The sort key of an install's last-forward times for one provider.
pub fn last_sk(provider: &str) -> String {
    format!("RELAYLAST#{provider}")
}

/// Notes when a provider's forward last went through, or last failed for
/// good, on the install's partition (what Deliveries shows as "last
/// delivered"). A record still retrying changes nothing.
pub async fn note_last(
    dynamo: &aws_sdk_dynamodb::Client,
    table: &str,
    install_id: &str,
    d: &Delivery,
) {
    use aws_sdk_dynamodb::types::AttributeValue;
    let Some(provider) = provider_of(&d.source) else {
        return;
    };
    let field = match d.status {
        s if s.is_ok() => "last_ok_at",
        Status::Failed => "last_failed_at",
        _ => return,
    };
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let _ = dynamo
        .update_item()
        .table_name(table)
        .key("pk", AttributeValue::S(install_pk(install_id)))
        .key("sk", AttributeValue::S(last_sk(provider)))
        .update_expression("SET #f = :t")
        .expression_attribute_names("#f", field)
        .expression_attribute_values(":t", AttributeValue::S(now))
        .send()
        .await;
}

/// One forward to send.
pub struct Forward<'a> {
    pub origin: &'a str,
    /// The install the event is for (CoderHelm's signature names it).
    pub install_id: &'a str,
    pub relay_key: &'a str,
    pub source: &'a str,
    pub event: &'a str,
    /// The id the install uses to refuse replays (GitHub's delivery id, or ours).
    pub delivery_id: &'a str,
    pub body: &'a [u8],
}

/// The HTTP client for every request the hosted side makes to an install's
/// address (relayed events and ownership proofs). It never follows a
/// redirect: the install's CloudFront is the only place these requests may
/// go, and a redirect from it (to the Lambda runtime API, a metadata address
/// or anything else inside AWS) is answered as the redirect status itself.
pub fn install_client() -> &'static reqwest::Client {
    static C: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    C.get_or_init(|| {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .user_agent("coderhelm-relay")
            .build()
            .expect("a client with no redirects")
    })
}

/// A client for requests to a name an install chose itself (its own
/// domain), which could point anywhere: the name is resolved first, every
/// address it answers with must be public (no private, loopback,
/// link-local, metadata or unique-local address, IPv4-mapped ones
/// included; the outbound webhook sender's rule), and the connection goes
/// to the checked address only, so a second lookup can't move it. No
/// redirects, no proxy.
pub async fn pinned_client(
    dns: &dyn crate::webhooks::deliver::Resolve,
    host: &str,
    port: u16,
) -> Result<reqwest::Client, String> {
    let addrs = dns.lookup(host, port).await?;
    let addr = crate::webhooks::deliver::pick_address(&addrs)?;
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .user_agent("coderhelm-relay")
        .resolve(host, addr)
        .no_proxy()
        .build()
        .map_err(|e| e.to_string())
}

/// How much of an install's answer is ever read (the rest is dropped).
pub const MAX_ANSWER_BYTES: usize = 16 * 1024;

/// Reads at most [`MAX_ANSWER_BYTES`] of an answer.
pub async fn read_capped(mut resp: reqwest::Response) -> Vec<u8> {
    let mut out = Vec::new();
    while let Ok(Some(chunk)) = resp.chunk().await {
        let room = MAX_ANSWER_BYTES - out.len();
        out.extend_from_slice(&chunk[..chunk.len().min(room)]);
        if out.len() >= MAX_ANSWER_BYTES {
            break;
        }
    }
    out
}

/// Sends one forward and returns the attempt (with the HTTP status when the
/// install answered).
pub async fn send(f: &Forward<'_>) -> Attempt {
    let ts = chrono::Utc::now().timestamp();
    let started = Instant::now();
    let mut req = install_client()
        .post(target(f.origin))
        .timeout(std::time::Duration::from_secs(8))
        .header("content-type", "application/json")
        .header(
            sign::RELAY_HEADER,
            sign::sign_relay_routed(f.relay_key, ts, f.delivery_id, f.source, f.event, f.body),
        )
        .header(sign::RELAY_SOURCE_HEADER, f.source)
        .header(sign::RELAY_EVENT_HEADER, f.event);
    // CoderHelm's own signature: an install whose release pins CoderHelm's
    // keys refuses the event without it, so a signing failure is a failed
    // attempt the retries pick up, not a send without it.
    if let Some(signer) = hosted_sig::signer() {
        let m = hosted_sig::Message {
            install_id: f.install_id,
            ts,
            delivery_id: f.delivery_id,
            source: f.source,
            event: f.event,
            body: f.body,
        };
        match signer.sign(&m).await {
            Ok(h) => req = req.header(hosted_sig::HOSTED_HEADER, h),
            Err(e) => {
                tracing::error!(error = %e, metric = "HybridSignError", "hybrid: CoderHelm's signature failed");
                return Attempt {
                    at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                    code: None,
                    duration_ms: started.elapsed().as_millis() as u64,
                    error: "CoderHelm couldn't sign the event; it is retried".into(),
                };
            }
        }
    }
    let r = req.body(f.body.to_vec()).send().await;
    let duration_ms = started.elapsed().as_millis() as u64;
    let at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    match r {
        Ok(resp) => {
            let code = resp.status().as_u16();
            let error = if resp.status().is_success() {
                String::new()
            } else if resp.status().is_redirection() {
                "answered with a redirect, which the relay never follows".into()
            } else {
                let text = String::from_utf8_lossy(&read_capped(resp).await).to_string();
                let v: serde_json::Value = serde_json::from_str(&text).unwrap_or_default();
                v["error"]
                    .as_str()
                    .map(str::to_string)
                    .unwrap_or(text)
                    .chars()
                    .take(200)
                    .collect()
            };
            Attempt {
                at,
                code: Some(code),
                duration_ms,
                error,
            }
        }
        Err(e) => Attempt {
            at,
            code: None,
            duration_ms,
            error: if e.is_timeout() {
                "timed out after 8 seconds".into()
            } else {
                "could not connect".into()
            },
        },
    }
}

/// What to do after an attempt: done, retry in N seconds, or give up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Next {
    Delivered,
    /// The install already had it (a replay refusal means the first copy landed).
    AlreadyDelivered,
    RetryIn(i64),
    GiveUp,
}

/// Applies an attempt to the delivery record and decides what comes next.
pub fn apply(d: &mut Delivery, a: Attempt) -> Next {
    let code = a.code;
    d.push_attempt(a);
    let n = d.attempts.len();
    match code {
        Some(c) if (200..300).contains(&c) => {
            d.finish(Status::Handled, "Forwarded to the install", "");
            d.next_retry_at = None;
            Next::Delivered
        }
        Some(409) => {
            d.finish(Status::Handled, "The install already had it", "");
            d.next_retry_at = None;
            Next::AlreadyDelivered
        }
        // A refusal that won't change on its own (bad request, unknown event)
        // stops early; signature and server errors are retried.
        Some(c) if (400..500).contains(&c) && c != 401 && c != 403 && c != 408 && c != 429 => {
            d.finish(
                Status::Failed,
                "Refused by the install",
                deliveries::reason_for_http("relay", code),
            );
            d.next_retry_at = None;
            Next::GiveUp
        }
        _ => match deliveries::next_retry_secs(n) {
            Some(secs) => {
                d.finish(
                    Status::Pending,
                    "Retrying",
                    deliveries::reason_for_http("relay", code),
                );
                d.next_retry_at = Some(
                    (chrono::Utc::now() + chrono::Duration::seconds(secs))
                        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                );
                Next::RetryIn(secs)
            }
            None => {
                d.finish(Status::Failed, "Gave up after 24 hours", "relay_gave_up");
                d.next_retry_at = None;
                Next::GiveUp
            }
        },
    }
}

// ── Events held while the relay isn't paid (spec 8.5) ────────────────────

/// The sort-key prefix of an event held for an install whose relay isn't
/// paid: `HYBRID#<install>` / `RELAYHELD#<received at>#<delivery id>`, so
/// a query reads them oldest first.
pub const HELD_PREFIX: &str = "RELAYHELD#";

/// How long a held event waits for the relay to be paid again.
pub const HOLD_HOURS: i64 = 24;

/// A held event's sort key.
pub fn held_sk(received_at: &str, delivery_id: &str) -> String {
    format!("{HELD_PREFIX}{received_at}#{delivery_id}")
}

/// One event held for an install, as its item keeps it (the body is in the
/// data bucket at [`payload_key`] of `delivery_id`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Held {
    /// The relay's delivery record.
    pub delivery_id: String,
    /// The id the install refuses replays by (GitHub's delivery id).
    pub relay_delivery_id: String,
    /// `github` or `jira`.
    pub source: String,
    pub event: String,
    /// When it arrived (RFC 3339): the order it is replayed in.
    pub held_at: String,
}

impl Held {
    pub fn sk(&self) -> String {
        held_sk(&self.held_at, &self.delivery_id)
    }
}

/// The held events of one install split for a replay: the ones to send, in
/// the order they arrived, and the ones held past [`HOLD_HOURS`] (dropped).
pub fn replay_order(
    mut held: Vec<Held>,
    now: chrono::DateTime<chrono::Utc>,
) -> (Vec<Held>, Vec<Held>) {
    held.sort_by(|a, b| {
        a.held_at
            .cmp(&b.held_at)
            .then(a.delivery_id.cmp(&b.delivery_id))
    });
    let cutoff = now - chrono::Duration::hours(HOLD_HOURS);
    held.into_iter().partition(|h| {
        chrono::DateTime::parse_from_rfc3339(&h.held_at)
            .map(|t| t.with_timezone(&chrono::Utc) > cutoff)
            .unwrap_or(false)
    })
}

/// A held event's record while it waits: pending, saying why.
pub fn mark_held(d: &mut Delivery) {
    d.finish(
        Status::Pending,
        "Held for up to 24 hours: CoderHelm's relay isn't paid for this install",
        "relay_unpaid",
    );
    d.next_retry_at = None;
}

/// A held event that waited its 24 hours: dropped, saying why.
pub fn mark_dropped(d: &mut Delivery) {
    d.finish(
        Status::Failed,
        "Held 24 hours and dropped: CoderHelm's relay wasn't paid for this install",
        "relay_unpaid",
    );
    d.next_retry_at = None;
}

#[cfg(test)]
mod tests {
    use super::*;

    struct FakeDns(Vec<&'static str>);

    #[async_trait::async_trait]
    impl crate::webhooks::deliver::Resolve for FakeDns {
        async fn lookup(
            &self,
            _host: &str,
            port: u16,
        ) -> Result<Vec<std::net::SocketAddr>, String> {
            Ok(self
                .0
                .iter()
                .map(|ip| std::net::SocketAddr::new(ip.parse().unwrap(), port))
                .collect())
        }
    }

    /// An install's own domain is fetched only when every address it
    /// resolves to is public.
    #[tokio::test]
    async fn a_domain_proof_never_reaches_inside_a_network() {
        for inside in [
            vec!["10.0.0.5"],
            vec!["127.0.0.1"],
            vec!["169.254.169.254"],
            vec!["fd00:ec2::254"],
            vec!["::ffff:10.0.0.1"],
            vec!["fe80::1"],
            vec!["93.184.216.34", "192.168.1.1"],
            vec![],
        ] {
            assert!(
                pinned_client(&FakeDns(inside.clone()), "helm.example.org", 443)
                    .await
                    .is_err(),
                "{inside:?}"
            );
        }
        assert!(
            pinned_client(&FakeDns(vec!["93.184.216.34"]), "helm.example.org", 443)
                .await
                .is_ok()
        );
    }
    use crate::deliveries::Direction;

    fn att(code: Option<u16>) -> Attempt {
        Attempt {
            at: "t".into(),
            code,
            duration_ms: 12,
            error: String::new(),
        }
    }

    #[test]
    fn targets_and_keys() {
        assert_eq!(
            target("https://d1abcdef234567.cloudfront.net/"),
            "https://d1abcdef234567.cloudfront.net/webhooks/relay"
        );
        assert_eq!(payload_key("abc"), "relay/abc.json");
        assert_eq!(install_pk("ins_x"), "HYBRID#ins_x");
    }

    #[test]
    fn a_success_finishes_the_delivery() {
        let mut d = Delivery::new(Direction::Outbound, "relay", "push", "ins_x");
        assert_eq!(apply(&mut d, att(Some(202))), Next::Delivered);
        assert_eq!(d.status, Status::Handled);
        assert_eq!(d.attempts.len(), 1);
        assert!(d.next_retry_at.is_none());
    }

    #[test]
    fn a_replay_refusal_means_it_already_landed() {
        let mut d = Delivery::new(Direction::Outbound, "relay", "push", "ins_x");
        assert_eq!(apply(&mut d, att(Some(409))), Next::AlreadyDelivered);
        assert!(d.status.is_ok());
    }

    #[test]
    fn unreachable_and_server_errors_retry_with_backoff_then_give_up() {
        let mut d = Delivery::new(Direction::Outbound, "relay", "push", "ins_x");
        assert_eq!(apply(&mut d, att(None)), Next::RetryIn(30));
        assert_eq!(d.status, Status::Pending);
        assert_eq!(d.reason, "relay_unreachable");
        assert!(d.next_retry_at.is_some());
        assert_eq!(apply(&mut d, att(Some(503))), Next::RetryIn(120));
        assert_eq!(d.reason, "relay_server_error");
        assert_eq!(apply(&mut d, att(Some(401))), Next::RetryIn(600));
        assert_eq!(d.reason, "relay_signature");
        let mut last = Next::Delivered;
        for _ in 0..20 {
            last = apply(&mut d, att(None));
            if last == Next::GiveUp {
                break;
            }
        }
        assert_eq!(last, Next::GiveUp);
        assert_eq!(d.status, Status::Failed);
        assert_eq!(d.reason, "relay_gave_up");
    }

    #[test]
    fn each_provider_has_its_own_source_and_resend_route() {
        assert_eq!(source_for("github"), "relay");
        assert_eq!(source_for("jira"), "relay_jira");
        assert_eq!(provider_of("relay"), Some("github"));
        assert_eq!(provider_of("relay_jira"), Some("jira"));
        assert_eq!(provider_of("broker"), None);
        assert!(!is_relay_source("github"));
        let gh = Delivery::new(Direction::Outbound, "relay", "pull_request.opened", "ins_x");
        assert_eq!(resend_route(&gh), ("github", "pull_request".to_string()));
        let jira = Delivery::new(Direction::Outbound, "relay_jira", "jira.site", "ins_x");
        assert_eq!(resend_route(&jira), ("jira", "site".to_string()));
        assert_eq!(last_sk("jira"), "RELAYLAST#jira");
    }

    #[test]
    fn a_lasting_refusal_stops_early() {
        let mut d = Delivery::new(Direction::Outbound, "relay", "push", "ins_x");
        assert_eq!(apply(&mut d, att(Some(422))), Next::GiveUp);
        assert_eq!(d.reason, "relay_refused");
        let mut d = Delivery::new(Direction::Outbound, "relay", "push", "ins_x");
        assert!(matches!(apply(&mut d, att(Some(429))), Next::RetryIn(_)));
    }
}

#[cfg(test)]
mod redirect_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A one-route HTTP server that answers every request with `answer` and
    /// counts how many connections it took.
    async fn serve(answer: String) -> (String, Arc<AtomicUsize>) {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", l.local_addr().unwrap());
        let hits = Arc::new(AtomicUsize::new(0));
        let h = hits.clone();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = l.accept().await {
                h.fetch_add(1, Ordering::SeqCst);
                let mut buf = vec![0u8; 8192];
                let _ = s.read(&mut buf).await;
                let _ = s.write_all(answer.as_bytes()).await;
                let _ = s.shutdown().await;
            }
        });
        (addr, hits)
    }

    /// An install's CloudFront answers with a redirect to an internal
    /// address: the relay must never follow it (no request to anything but
    /// the install's own verified address).
    #[tokio::test]
    async fn the_relay_never_follows_a_redirect() {
        let (internal, internal_hits) = serve(
            "HTTP/1.1 500 Internal\r\ncontent-length: 21\r\nconnection: close\r\n\r\n{\"error\":\"internal\"}"
                .to_string(),
        )
        .await;
        for code in [301, 302, 303, 307, 308] {
            let (install, _) = serve(format!(
                "HTTP/1.1 {code} Moved\r\nlocation: {internal}/2018-06-01/runtime/invocation/next\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
            ))
            .await;
            let a = send(&Forward {
                origin: &install,
                install_id: "ins_abcdefghijklmnopqrstuvwx",
                relay_key: "k",
                source: "github",
                event: "push",
                delivery_id: "d1",
                body: b"{}",
            })
            .await;
            assert_eq!(a.code, Some(code), "{code}");
            assert!(!a.error.contains("internal"), "{code}: {}", a.error);
        }
        assert_eq!(internal_hits.load(Ordering::SeqCst), 0);
    }

    /// A huge error answer is cut, never read whole.
    #[tokio::test]
    async fn a_large_error_answer_is_cut() {
        let big = "x".repeat(200_000);
        let (install, _) = serve(format!(
            "HTTP/1.1 400 Bad\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{big}",
            big.len()
        ))
        .await;
        let a = send(&Forward {
            origin: &install,
            install_id: "ins_abcdefghijklmnopqrstuvwx",
            relay_key: "k",
            source: "github",
            event: "push",
            delivery_id: "d1",
            body: b"{}",
        })
        .await;
        assert_eq!(a.code, Some(400));
        assert!(a.error.chars().count() <= 200);
    }
}

#[cfg(test)]
mod held_tests {
    use super::*;

    fn h(id: &str, at: &str) -> Held {
        Held {
            delivery_id: id.into(),
            relay_delivery_id: format!("gh-{id}"),
            source: "github".into(),
            event: "push".into(),
            held_at: at.into(),
        }
    }

    #[test]
    fn held_events_replay_in_the_order_they_came_and_only_within_a_day() {
        let now = chrono::DateTime::parse_from_rfc3339("2026-12-13T12:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let (send, dropped) = replay_order(
            vec![
                h("c", "2026-12-13T11:00:00.000Z"),
                h("a", "2026-12-12T13:00:00.000Z"),
                h("old", "2026-12-12T11:59:59.000Z"),
                h("b", "2026-12-13T09:00:00.000Z"),
            ],
            now,
        );
        let ids: Vec<&str> = send.iter().map(|h| h.delivery_id.as_str()).collect();
        assert_eq!(ids, vec!["a", "b", "c"]);
        assert_eq!(dropped, vec![h("old", "2026-12-12T11:59:59.000Z")]);
        // The sort key reads them oldest first too.
        assert!(send[0].sk() < send[1].sk() && send[1].sk() < send[2].sk());
        assert!(send[0].sk().starts_with(HELD_PREFIX));
    }

    #[test]
    fn a_held_record_waits_and_a_dropped_one_says_why() {
        let mut d = Delivery::new(
            crate::deliveries::Direction::Outbound,
            "relay",
            "push",
            "i1",
        );
        mark_held(&mut d);
        assert_eq!(d.status, Status::Pending);
        assert_eq!(d.reason, "relay_unpaid");
        mark_dropped(&mut d);
        assert_eq!(d.status, Status::Failed);
        assert_eq!(d.reason, "relay_unpaid");
    }
}
