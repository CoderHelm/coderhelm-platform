//! Handing chat turns back to the gateway (`common::chat_apps::turn`): what
//! someone wrote or pressed in a chat, and a run that moved whose thread may
//! have something new to show. The gateway does the work; this only carries
//! the turn there, signed, and tries again when it couldn't be taken.

use std::time::Duration;

use aws_sdk_dynamodb::types::AttributeValue;
use common::chat_apps::turn::{self, Turn, What};
use common::messages::WorkerMessage;
use tracing::{error, info, warn};

use crate::WorkerState;

/// Times a turn goes back on the queue before it is let go.
const MAX_TRIES: u32 = 6;

/// What became of one try.
#[derive(Debug, PartialEq, Eq)]
enum Sent {
    Taken,
    /// The gateway will never take it.
    Refused(u16),
    Later,
}

async fn send(http: &reqwest::Client, api: &str, secret: &str, body: &str) -> Sent {
    let at = chrono::Utc::now().timestamp();
    let r = http
        .post(format!("{}{}", api.trim_end_matches('/'), turn::PATH))
        .timeout(Duration::from_secs(29))
        .header("content-type", "application/json")
        .header(
            turn::SIGNATURE_HEADER,
            turn::sign(secret, at, body.as_bytes()),
        )
        .body(body.to_string())
        .send()
        .await;
    match r.map(|r| r.status()) {
        Ok(s) if s.is_success() => Sent::Taken,
        Ok(s) if s.is_server_error() || s.as_u16() == 429 => Sent::Later,
        Ok(s) => Sent::Refused(s.as_u16()),
        Err(_) => Sent::Later,
    }
}

/// `chat_turn`: the gateway takes it, now or after a wait.
pub async fn hand_over(state: &WorkerState, t: Turn) {
    let api = common::public_urls::api_url(&state.config.stage);
    if let Some(again) = deliver(&state.http, api, &state.secrets.jwt_secret, t, 2).await {
        let delay = 30 * again.tries as i32;
        queue(state, again, delay).await;
    }
}

/// Tries now, twice with a short wait between; the turn to queue again when
/// it still couldn't be taken.
async fn deliver(
    http: &reqwest::Client,
    api: &str,
    secret: &str,
    t: Turn,
    wait: u64,
) -> Option<Turn> {
    let body = serde_json::to_string(&t).ok()?;
    for i in 0..3 {
        if i > 0 {
            tokio::time::sleep(Duration::from_secs(wait * i)).await;
        }
        match send(http, api, secret, &body).await {
            Sent::Taken => return None,
            Sent::Refused(status) => {
                error!(team_id = %t.team_id, status, "The gateway refused a chat turn");
                return None;
            }
            Sent::Later => {}
        }
    }
    if t.tries >= MAX_TRIES {
        error!(team_id = %t.team_id, "A chat turn was never taken");
        return None;
    }
    info!(team_id = %t.team_id, tries = t.tries, "Chat turn waits for the gateway");
    Some(Turn {
        tries: t.tries + 1,
        ..t
    })
}

async fn queue(state: &WorkerState, t: Turn, delay: i32) {
    if state.config.webhook_queue_url.is_empty() {
        return;
    }
    let Ok(body) = serde_json::to_string(&WorkerMessage::ChatTurn(t)) else {
        return;
    };
    let r = state
        .sqs
        .send_message()
        .queue_url(&state.config.webhook_queue_url)
        .message_body(body)
        .delay_seconds(delay.clamp(0, 900))
        .send()
        .await;
    if let Err(e) = r {
        warn!(error = %aws_sdk_sqs::error::DisplayErrorContext(&e), "Chat turn not queued");
    }
}

/// A run was written: when it was asked for in a chat, its thread follows.
pub async fn on_run(state: &WorkerState, team: &str, run: &str) {
    if state.config.webhook_queue_url.is_empty() {
        return;
    }
    let read = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", AttributeValue::S(team.into()))
        .key("run_id", AttributeValue::S(run.into()))
        .projection_expression("ticket_id")
        .send();
    let item = match tokio::time::timeout(Duration::from_secs(3), read).await {
        Ok(Ok(r)) => r.item,
        _ => None,
    };
    let ticket = item
        .as_ref()
        .and_then(|i| i.get("ticket_id"))
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default();
    // Only a task in someone's own words is asked for in a chat.
    if !common::chat_apps::may_have_a_thread(&ticket) {
        return;
    }
    let kv = common::plugins::kv::Dynamo {
        client: state.dynamo.clone(),
        table: state.config.settings_table_name.clone(),
    };
    match common::chat_apps::store::thread_of_ticket(&kv, team, &ticket).await {
        Ok(Some(_)) => {
            let what = What::Run {
                ticket,
                run: run.to_string(),
            };
            let t = Turn {
                team_id: team.to_string(),
                what,
                tries: 0,
            };
            queue(state, t, 0).await;
        }
        Ok(None) => {}
        Err(e) => warn!(run_id = run, error = %e, "Chat thread of a run not read"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn a_turn(tries: u32) -> Turn {
        Turn {
            team_id: "TEAM#fernway".into(),
            what: What::Run {
                ticket: "ASK-1".into(),
                run: "R1".into(),
            },
            tries,
        }
    }

    /// A gateway that answers `codes` in turn, and counts what it was sent
    /// with a good signature.
    async fn gateway(codes: &'static [u16]) -> (String, Arc<AtomicU32>) {
        let n = Arc::new(AtomicU32::new(0));
        let seen = n.clone();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", l.local_addr().unwrap());
        tokio::spawn(async move {
            loop {
                let (mut c, _) = l.accept().await.unwrap();
                let mut got = Vec::new();
                let (head, body) = loop {
                    let mut buf = [0u8; 4096];
                    let k = c.read(&mut buf).await.unwrap();
                    got.extend_from_slice(&buf[..k]);
                    let text = String::from_utf8_lossy(&got).to_string();
                    let Some((h, b)) = text.split_once("\r\n\r\n") else {
                        continue;
                    };
                    let field = |name: &str| {
                        h.lines().find_map(|l| {
                            let (k, v) = l.split_once(": ")?;
                            k.eq_ignore_ascii_case(name).then(|| v.to_string())
                        })
                    };
                    let len: usize = field("content-length").unwrap().parse().unwrap();
                    if b.len() >= len {
                        break (field(turn::SIGNATURE_HEADER).unwrap(), b.to_string());
                    }
                };
                let now = chrono::Utc::now().timestamp();
                assert!(turn::verify("secret", &head, body.as_bytes(), now));
                let i = seen.fetch_add(1, Ordering::SeqCst) as usize;
                let code = codes.get(i).unwrap_or(codes.last().unwrap());
                let answer =
                    format!("HTTP/1.1 {code} X\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
                c.write_all(answer.as_bytes()).await.unwrap();
            }
        });
        (url, n)
    }

    #[tokio::test]
    async fn a_turn_is_tried_until_the_gateway_takes_it() {
        let http = reqwest::Client::new();
        let (url, n) = gateway(&[503, 200]).await;
        assert_eq!(deliver(&http, &url, "secret", a_turn(0), 0).await, None);
        assert_eq!(n.load(Ordering::SeqCst), 2);

        let (url, _) = gateway(&[503]).await;
        let again = deliver(&http, &url, "secret", a_turn(0), 0).await.unwrap();
        assert_eq!(again.tries, 1);
        assert_eq!(
            deliver(&http, &url, "secret", a_turn(MAX_TRIES), 0).await,
            None
        );
    }

    #[tokio::test]
    async fn a_refused_turn_is_not_sent_again() {
        let (url, n) = gateway(&[401]).await;
        let http = reqwest::Client::new();
        assert_eq!(deliver(&http, &url, "secret", a_turn(0), 0).await, None);
        assert_eq!(n.load(Ordering::SeqCst), 1);
    }
}
