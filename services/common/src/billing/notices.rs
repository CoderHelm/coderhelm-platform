//! Once-only markers for emails and other "once per X" actions:
//! `pk=TEAM#<id>`, `sk=NOTICE#<template>#<key>`, TTL 400 days (spec 17.1).
//!
//! A marker is claimed (`sending`) before the email goes and released when
//! the send fails, so a failed send is retried and a sent one never repeats.

use serde_json::{json, Value};

use super::store::{Cond, StoreError, Table};

pub const NOTICE_TTL_DAYS: i64 = 400;

pub fn notice_sk(template: &str, key: &str) -> String {
    format!("NOTICE#{template}#{key}")
}

/// `true` when this call claimed the marker (nobody sent it before).
pub async fn claim(
    t: &dyn Table,
    team: &str,
    template: &str,
    key: &str,
    now: &str,
) -> Result<bool, StoreError> {
    let ttl = chrono::Utc::now().timestamp() + NOTICE_TTL_DAYS * 86_400;
    let item = json!({
        "pk": team,
        "sk": notice_sk(template, key),
        "status": "sending",
        "at": now,
        "ttl": ttl,
    });
    let Value::Object(item) = item else {
        return Err(StoreError::Other("notice item".into()));
    };
    match t.put(item, Cond::Absent).await {
        Ok(()) => Ok(true),
        Err(StoreError::Conflict) => Ok(false),
        Err(e) => Err(e),
    }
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

    #[tokio::test]
    async fn a_notice_is_claimed_once_and_can_be_released() {
        let m = Memory::new();
        assert!(
            claim(&m, "TEAM#t1", "payment_failed", "in_TEST_0001:1", "now")
                .await
                .unwrap()
        );
        assert!(
            !claim(&m, "TEAM#t1", "payment_failed", "in_TEST_0001:1", "now")
                .await
                .unwrap()
        );
        assert!(
            claim(&m, "TEAM#t1", "payment_failed", "in_TEST_0001:2", "now")
                .await
                .unwrap()
        );
        release(&m, "TEAM#t1", "payment_failed", "in_TEST_0001:1")
            .await
            .unwrap();
        assert!(
            claim(&m, "TEAM#t1", "payment_failed", "in_TEST_0001:1", "now")
                .await
                .unwrap()
        );
    }
}
