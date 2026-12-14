//! Once-only markers for emails and other "once per X" actions:
//! `pk=TEAM#<id>`, `sk=NOTICE#<template>#<key>`, TTL 400 days (spec 17.1).
//!
//! A marker is claimed (`sending`) before the email goes, marked `sent`
//! after it went, and released when the send fails. A claim left at
//! `sending` longer than [`STALE_AFTER_MINUTES`] (the process died between
//! the claim and the send) is taken over by the next drain, so a crash never
//! loses the email; a `sent` marker never lets it go twice.

use chrono::{DateTime, Duration, Utc};
use serde_json::{json, Value};

use super::store::{Cond, Item, StoreError, Table};

pub const NOTICE_TTL_DAYS: i64 = 400;
/// A `sending` claim older than this is a crashed send.
pub const STALE_AFTER_MINUTES: i64 = 15;

pub fn notice_sk(template: &str, key: &str) -> String {
    format!("NOTICE#{template}#{key}")
}

fn fmt(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

fn sending(team: &str, sk: &str, now: DateTime<Utc>) -> Item {
    match json!({
        "pk": team,
        "sk": sk,
        "status": "sending",
        "at": fmt(now),
        "ttl": now.timestamp() + NOTICE_TTL_DAYS * 86_400,
    }) {
        Value::Object(m) => m,
        _ => Item::new(),
    }
}

/// What a claim found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Claim {
    /// This call holds it now: send.
    Claimed,
    /// Sent before: nothing to do, ever.
    Sent,
    /// Another drain claimed it moments ago: try again later.
    InFlight,
}

/// `true` when this call claimed the marker: nobody sent it, or an earlier
/// claim is stale (its send never finished).
pub async fn claim(
    t: &dyn Table,
    team: &str,
    template: &str,
    key: &str,
    now: DateTime<Utc>,
) -> Result<bool, StoreError> {
    Ok(claim_state(t, team, template, key, now).await? == Claim::Claimed)
}

/// [`claim`], saying why when it isn't this call's.
pub async fn claim_state(
    t: &dyn Table,
    team: &str,
    template: &str,
    key: &str,
    now: DateTime<Utc>,
) -> Result<Claim, StoreError> {
    let sk = notice_sk(template, key);
    match t.put(sending(team, &sk, now), Cond::Absent).await {
        Ok(()) => return Ok(Claim::Claimed),
        Err(StoreError::Conflict) => {}
        Err(e) => return Err(e),
    }
    let Some(existing) = t.get(team, &sk).await? else {
        // Released in between: try once more.
        return match t.put(sending(team, &sk, now), Cond::Absent).await {
            Ok(()) => Ok(Claim::Claimed),
            Err(StoreError::Conflict) => Ok(Claim::InFlight),
            Err(e) => Err(e),
        };
    };
    let status = existing.get("status").and_then(Value::as_str);
    let at = existing
        .get("at")
        .and_then(Value::as_str)
        .and_then(super::derive::parse_time);
    let stale = status == Some("sending")
        && at
            .map(|a| now - a >= Duration::minutes(STALE_AFTER_MINUTES))
            .unwrap_or(true);
    if status != Some("sending") {
        return Ok(Claim::Sent);
    }
    if !stale {
        return Ok(Claim::InFlight);
    }
    let cond = Cond::Eq(vec![
        ("status".into(), json!("sending")),
        (
            "at".into(),
            existing.get("at").cloned().unwrap_or(Value::Null),
        ),
    ]);
    match t.put(sending(team, &sk, now), cond).await {
        Ok(()) => Ok(Claim::Claimed),
        Err(StoreError::Conflict) => Ok(Claim::InFlight),
        Err(e) => Err(e),
    }
}

/// The email went: the marker holds for good.
pub async fn mark_sent(
    t: &dyn Table,
    team: &str,
    template: &str,
    key: &str,
    now: DateTime<Utc>,
) -> Result<(), StoreError> {
    let mut item = sending(team, &notice_sk(template, key), now);
    item.insert("status".into(), json!("sent"));
    t.put(item, Cond::Any).await
}

/// When the marker was marked sent, if it was (a claim still `sending`
/// isn't sent).
pub async fn sent_at(
    t: &dyn Table,
    team: &str,
    template: &str,
    key: &str,
) -> Result<Option<DateTime<Utc>>, StoreError> {
    let Some(item) = t.get(team, &notice_sk(template, key)).await? else {
        return Ok(None);
    };
    if item.get("status").and_then(Value::as_str) != Some("sent") {
        return Ok(None);
    }
    Ok(item
        .get("at")
        .and_then(Value::as_str)
        .and_then(super::derive::parse_time))
}

/// The send failed: the marker goes, so the next drain tries again.
pub async fn release(
    t: &dyn Table,
    team: &str,
    template: &str,
    key: &str,
) -> Result<(), StoreError> {
    t.delete(team, &notice_sk(template, key)).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::billing::store::Memory;

    fn at(s: &str) -> DateTime<Utc> {
        crate::billing::derive::parse_time(s).unwrap()
    }

    #[tokio::test]
    async fn a_notice_is_claimed_once_and_can_be_released() {
        let m = Memory::new();
        let now = at("2026-12-11T12:00:00Z");
        let c = |k: &'static str| claim(&m, "TEAM#t1", "payment_failed", k, now);
        assert!(c("in_TEST_0001:1").await.unwrap());
        assert!(!c("in_TEST_0001:1").await.unwrap());
        assert!(c("in_TEST_0001:2").await.unwrap());
        // Claimed is not sent.
        assert_eq!(
            sent_at(&m, "TEAM#t1", "payment_failed", "in_TEST_0001:2")
                .await
                .unwrap(),
            None
        );
        release(&m, "TEAM#t1", "payment_failed", "in_TEST_0001:1")
            .await
            .unwrap();
        assert!(c("in_TEST_0001:1").await.unwrap());
    }

    #[tokio::test]
    async fn a_claim_left_by_a_crash_is_taken_over_and_a_sent_one_never_is() {
        let m = Memory::new();
        let t0 = at("2026-12-11T12:00:00Z");
        // Claimed, then the process died before sending.
        assert!(claim(&m, "TEAM#t1", "team_restricted", "k", t0)
            .await
            .unwrap());
        // Another drain a minute later: still somebody's.
        let soon = at("2026-12-11T12:01:00Z");
        assert!(!claim(&m, "TEAM#t1", "team_restricted", "k", soon)
            .await
            .unwrap());
        // Past the stale mark: taken over, once.
        let later = at("2026-12-11T12:16:00Z");
        assert!(claim(&m, "TEAM#t1", "team_restricted", "k", later)
            .await
            .unwrap());
        assert!(!claim(&m, "TEAM#t1", "team_restricted", "k", later)
            .await
            .unwrap());
        mark_sent(&m, "TEAM#t1", "team_restricted", "k", later)
            .await
            .unwrap();
        assert_eq!(
            sent_at(&m, "TEAM#t1", "team_restricted", "k")
                .await
                .unwrap(),
            Some(later)
        );
        let much_later = at("2026-12-12T12:00:00Z");
        assert!(!claim(&m, "TEAM#t1", "team_restricted", "k", much_later)
            .await
            .unwrap());
    }
}
