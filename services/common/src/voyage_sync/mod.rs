//! Voyages' tickets: making an item's Jira story or GitHub issue, keeping it
//! in step both ways, and releasing it when its order is met.
//!
//! - [`plan`]: what Create makes, for a voyage and a request (pure): the
//!   targets per item and tracker, the "blocks" links, the summary sentence,
//!   the ticket text, the public-repo warning, titles that exist already.
//! - [`jira`]: the Jira side, through the CoderHelm app on the team's Jira
//!   site (its `create_ticket` trigger with a `voyage` operation; see
//!   `coderhelm-jira/src/voyage.js`): permissions as the app and as the
//!   person, createmeta-driven required fields, create with `parent`,
//!   "blocks" links made after creation, transitions at run milestones.
//! - [`github`]: the GitHub side over the REST API with the team's
//!   installation token: issues without the trigger label, a parent issue
//!   with sub-issues, "blocked by" dependencies, a milestone, labels, the
//!   progress comment, and [`github::release_item`].
//! - [`sync`]: what an edit in the tracker does to the item (pure): text and
//!   title edits, scope changes as proposals, conflicts, deletions, the
//!   early trigger label.
//! - [`store`]: what this module reads and writes: the voyage's rows (the
//!   model's store, behind [`store::VoyageRows`]) and its own rows
//!   ([`store::SyncRows`]: one claim per item and tracker, the last synced
//!   text, the needs-you entries it raised).
//!
//! Every ticket is made once: the claim for `(voyage, item, tracker)` is
//! taken before the tracker is asked, and a ticket also carries a marker
//! ([`marker`]) so a claim left in flight by a crash is settled by finding
//! the ticket, never by making a second one.
//!
//! Nothing here writes the word "voyage" into Jira: there the epic is just
//! an epic.

pub mod dynamo;
pub mod epic;
pub mod epic_discover;
pub mod epic_run;
pub mod github;
pub mod jira;
pub mod plan;
pub mod store;
pub mod sync;

use sha2::{Digest, Sha256};

/// The tracker names on [`crate::voyage::TicketLink::tracker`].
pub const JIRA: &str = "jira";
pub const GITHUB: &str = "github";

/// The item id the voyage's own parent (the epic, the parent issue) is
/// claimed under.
pub const PARENT: &str = "_parent";

/// The idempotency key of one item's ticket in one tracker.
pub fn claim_key(voyage_id: &str, item_id: &str, tracker: &str) -> String {
    format!("{voyage_id}#{item_id}#{tracker}")
}

/// The marker a ticket carries: a Jira label and a hidden line in a GitHub
/// issue body. Short, stable for `(voyage, item, tracker)`, never the
/// trigger label (it isn't `coderhelm` and doesn't start with `coderhelm:`).
pub fn marker(voyage_id: &str, item_id: &str, tracker: &str) -> String {
    let h = Sha256::digest(claim_key(voyage_id, item_id, tracker).as_bytes());
    format!("ch-item-{}", &hex::encode(h)[..12])
}

/// Why a tracker refused, in its own words.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrackerError {
    /// The tracker's HTTP status (0 when it couldn't be reached).
    pub status: u16,
    /// The tracker's own reason ("Component \"Jobs\" doesn't exist in ACME.").
    pub reason: String,
}

impl TrackerError {
    pub fn new(status: u16, reason: impl Into<String>) -> Self {
        TrackerError {
            status,
            reason: reason.into(),
        }
    }
    /// Worth trying again later as it is: a rate limit, a timeout or the
    /// tracker's own failure.
    pub fn retryable(&self) -> bool {
        matches!(self.status, 0 | 408 | 429) || self.status >= 500
    }
}

impl std::fmt::Display for TrackerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.reason)
    }
}

/// One HTTP request to a tracker's API.
#[derive(Clone, PartialEq)]
pub struct Req {
    pub method: &'static str,
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub body: Option<serde_json::Value>,
}

// By hand: headers carry tokens.
impl std::fmt::Debug for Req {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Req")
            .field("method", &self.method)
            .field("url", &self.url)
            .finish_non_exhaustive()
    }
}

/// A tracker's answer: the status and the JSON body (`Null` when none).
#[derive(Debug, Clone, PartialEq)]
pub struct Resp {
    pub status: u16,
    pub body: serde_json::Value,
    /// `Retry-After`, seconds, when sent.
    pub retry_after: Option<u64>,
}

/// How requests reach GitHub. Tests put their own in.
#[async_trait::async_trait]
pub trait Transport: Send + Sync {
    async fn call(&self, req: Req) -> Result<Resp, String>;
}

/// The real transport (reqwest, 20 seconds per call).
pub struct Reqwest(pub reqwest::Client);

impl Default for Reqwest {
    fn default() -> Self {
        Reqwest(
            reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(20))
                .build()
                .unwrap_or_default(),
        )
    }
}

#[async_trait::async_trait]
impl Transport for Reqwest {
    async fn call(&self, req: Req) -> Result<Resp, String> {
        let method =
            reqwest::Method::from_bytes(req.method.as_bytes()).map_err(|e| e.to_string())?;
        let mut b = self.0.request(method, &req.url);
        for (k, v) in &req.headers {
            b = b.header(k, v);
        }
        if let Some(body) = &req.body {
            b = b.json(body);
        }
        let r = b.send().await.map_err(|e| e.to_string())?;
        let status = r.status().as_u16();
        let retry_after = r
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.trim().parse().ok());
        let text = r.text().await.unwrap_or_default();
        Ok(Resp {
            status,
            body: serde_json::from_str(&text).unwrap_or(serde_json::Value::Null),
            retry_after,
        })
    }
}

/// Text cut to `max` characters on a character boundary.
pub(crate) fn cut(s: &str, max: usize) -> String {
    s.chars().take(max).collect()
}

/// Text compared loosely: lower case, letters and digits, single spaces.
pub fn loose(s: &str) -> String {
    s.to_lowercase()
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

/// A short stable hash of text, compared loosely.
pub fn text_hash(s: &str) -> String {
    hex::encode(&Sha256::digest(loose(s).as_bytes())[..8])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn claim_keys_and_markers_are_per_voyage_item_and_tracker() {
        assert_eq!(claim_key("v1", "i1", JIRA), "v1#i1#jira");
        let a = marker("v1", "i1", JIRA);
        assert!(a.starts_with("ch-item-") && a.len() == 20, "{a}");
        assert_eq!(a, marker("v1", "i1", JIRA));
        assert_ne!(a, marker("v1", "i1", GITHUB));
        assert_ne!(a, marker("v1", "i2", JIRA));
        assert_ne!(a, marker("v2", "i1", JIRA));
        assert!(!crate::followup_tickets::is_trigger_label(&a, "coderhelm"));
        assert!(!a.contains("voyage"));
    }

    #[test]
    fn errors_that_are_worth_a_retry() {
        assert!(TrackerError::new(429, "rate limit").retryable());
        assert!(TrackerError::new(503, "down").retryable());
        assert!(TrackerError::new(0, "unreachable").retryable());
        assert!(!TrackerError::new(400, "Field \"Team\" is required.").retryable());
        assert!(!TrackerError::new(403, "no permission").retryable());
    }

    #[test]
    fn loose_text() {
        assert_eq!(
            loose("  Saved   Addresses, at checkout! "),
            "saved addresses at checkout"
        );
        assert_eq!(text_hash("A b"), text_hash("a  B."));
    }
}
