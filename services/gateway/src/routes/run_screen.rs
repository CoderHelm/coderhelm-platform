//! The screen of a machine a person holds, sent on to everybody who watches
//! the run, over the run's terminal stream (`run_terminal`): `screen` events
//! while it is held.
//!
//! Each watcher has a connection of its own to the machine. What the machine
//! prints is read from the first byte it still has, so a page that connects
//! again from any place never gets what is masked before it
//! ([`common::terminal::LiveScreen`]). The machine is not trusted: what it
//! says is text for a terminal, and its length is limited.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use common::hold::{self, Hold};
use common::machine::{Machines, LIVE_PORT};
use common::terminal::LiveScreen;
use serde_json::json;
use tokio::time::Instant;

use super::plans::sse_event;
use super::run_terminal::Sender;
use crate::AppState;

/// Nothing printed for this long: the line so far is sent.
const QUIET: Duration = Duration::from_millis(120);
/// A line that keeps changing is sent at least this often.
const AT_LEAST: Duration = Duration::from_millis(500);

/// A number the machine's program answers in a header.
fn header(res: &reqwest::Response, name: &str) -> u64 {
    res.headers()
        .get(name)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

/// Sends the machine's screen on until it stops or nobody listens. `place`
/// is where the page is, kept up to date so the next connection goes on.
pub(super) async fn relay(
    state: &AppState,
    machines: &dyn Machines,
    team: &str,
    h: &Hold,
    place: &Arc<AtomicU64>,
    tx: &Sender,
) -> Result<(), String> {
    let token = super::run_takeover::token(machines, team, &h.machine)
        .await
        .map_err(|e| e.to_string())?;
    let ask = hold::request(
        &state.http,
        reqwest::Method::GET,
        &h.endpoint,
        LIVE_PORT,
        &token,
        "/output?after=0",
    );
    let answer = tokio::time::timeout(Duration::from_secs(15), ask.send()).await;
    let mut res = answer
        .map_err(|_| "the machine didn't answer")?
        .map_err(|e| e.without_url().to_string())?;
    if !res.status().is_success() {
        return Err(format!("the machine answered {}", res.status().as_u16()));
    }
    let first = header(&res, "x-from");
    let mut at = first;
    let mut screen = LiveScreen::from(first);
    let mut had = place.load(Ordering::Relaxed);
    // Not a place on this screen: from its start.
    let mut fresh = had == 0 || had < first || had > header(&res, "x-to");
    if fresh {
        had = first;
    }
    let mut begin = true;
    let mut sent_at = Instant::now();
    loop {
        let (text, over) = match tokio::time::timeout(QUIET, res.chunk()).await {
            Ok(Ok(Some(bytes))) => {
                let past = had.saturating_sub(at).min(bytes.len() as u64) as usize;
                at += bytes.len() as u64;
                screen.skip(&bytes[..past]);
                let mut text = screen.read(&bytes[past..]);
                if sent_at.elapsed() >= AT_LEAST {
                    text.push_str(&screen.quiet());
                }
                (text, false)
            }
            Ok(Ok(None)) => (screen.quiet(), true),
            Ok(Err(e)) => return Err(e.without_url().to_string()),
            Err(_) => (screen.quiet(), false),
        };
        if !text.is_empty() {
            let event = sse_event(
                "screen",
                json!({
                    "hold": h.id,
                    "text": text,
                    "at": screen.place(),
                    // The page clears its screen, or only its last line.
                    "fresh": fresh,
                    "again": begin && !fresh,
                }),
            );
            if tx.send(event).await.is_err() {
                return Ok(());
            }
            place.store(screen.place(), Ordering::Relaxed);
            (fresh, begin) = (false, false);
            sent_at = Instant::now();
        }
        if over {
            return Ok(());
        }
        if tx.is_closed() {
            return Ok(());
        }
    }
}
