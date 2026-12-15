//! Telling a person about their local runs: which channels a moment goes
//! to (their grid, quiet hours in their time zone, the digest), and the
//! records the other channels read.
//!
//! Settings table, under the team's key:
//! - `LOCAL_NOTICE#<person>#<id>`: a desktop notice waiting for one of the
//!   person's machines; the runner's poll takes it once (`data` is a
//!   [`runner_api::machines::Notice`]).
//! - `LOCAL_PENDING#<person>#<id>`: a moment held for the person's daily
//!   digest, or for push (the platform has no push sender yet; the record
//!   waits for one). `data` is a [`Pending`]; `ttl` drops it after 3 days.
//!   The worker's daily digest reads them with [`pending`] and deletes what
//!   it sent with [`delete_pending`].

use aws_sdk_dynamodb::types::AttributeValue;
use aws_sdk_dynamodb::Client;
use chrono::{DateTime, Timelike, Utc};
use runner_api::machines::{Channel, LocalNotify, Moment, Notice};
use serde::{Deserialize, Serialize};

pub const NOTICE_PREFIX: &str = "LOCAL_NOTICE#";
pub const PENDING_PREFIX: &str = "LOCAL_PENDING#";
/// A person's notification choices (`LocalNotify`).
pub const NOTIFY_PREFIX: &str = "LOCAL_NOTIFY#";
/// How long a pending record waits for its digest.
pub const PENDING_DAYS: i64 = 3;

/// A moment kept for the digest (or for push).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pending {
    pub id: String,
    /// `USER#...`.
    pub person_id: String,
    pub moment: Moment,
    /// `digest` or `push`.
    pub channel: Channel,
    /// The fixed phrase's code (`needs_answer`, `limit`, `upload_refused`).
    pub kind: String,
    pub ticket_key: String,
    pub run_id: String,
    /// The run page.
    pub link: String,
    /// Epoch seconds.
    pub at: i64,
}

/// `HH:MM` as minutes after midnight.
fn minutes(hm: &str) -> Option<u32> {
    let (h, m) = hm.split_once(':')?;
    let (h, m): (u32, u32) = (h.parse().ok()?, m.parse().ok()?);
    (h < 24 && m < 60).then_some(h * 60 + m)
}

/// The person's local time of day, in minutes, at `now`.
pub fn local_minutes(time_zone: &str, now: DateTime<Utc>) -> u32 {
    match time_zone.parse::<chrono_tz::Tz>() {
        Ok(tz) => {
            let t = now.with_timezone(&tz);
            t.hour() * 60 + t.minute()
        }
        Err(_) => now.hour() * 60 + now.minute(),
    }
}

/// An IANA time zone CoderHelm knows (`Europe/Madrid`).
pub fn known_zone(time_zone: &str) -> bool {
    time_zone.parse::<chrono_tz::Tz>().is_ok()
}

/// In quiet hours at `local` (minutes after midnight); the span may cross
/// midnight (19:00 to 08:00).
pub fn quiet_now(n: &LocalNotify, local: u32) -> bool {
    if !n.quiet.on {
        return false;
    }
    let (Some(from), Some(to)) = (minutes(&n.quiet.from), minutes(&n.quiet.to)) else {
        return false;
    };
    if from == to {
        return false;
    }
    if from < to {
        local >= from && local < to
    } else {
        local >= from || local < to
    }
}

/// Where moment `m` goes now. Quiet hours hold back desktop, push and email
/// (urgent moments still come through when the person lets them); what
/// is held goes to the digest when the digest is on. The digest only takes
/// what the person asked for it, or what quiet hours held.
pub fn channels(n: &LocalNotify, m: Moment, now: DateTime<Utc>) -> Vec<Channel> {
    let quiet =
        quiet_now(n, local_minutes(&n.time_zone, now)) && !(m.urgent() && n.quiet.urgent_through);
    let mut out = Vec::new();
    let mut held = false;
    for c in [Channel::Desktop, Channel::Push, Channel::Email] {
        if n.wants(m, c) {
            if quiet {
                held = true;
            } else {
                out.push(c);
            }
        }
    }
    if n.digest.on && (n.wants(m, Channel::Digest) || held) {
        out.push(Channel::Digest);
    }
    out
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

/// Write a desktop notice for the person's machines.
pub async fn put_notice(
    dynamo: &Client,
    table: &str,
    team: &str,
    person: &str,
    n: &Notice,
) -> Result<(), String> {
    let data = serde_json::to_string(n).map_err(|e| e.to_string())?;
    dynamo
        .put_item()
        .table_name(table)
        .item("pk", s(team))
        .item("sk", s(&format!("{NOTICE_PREFIX}{person}#{}", n.id)))
        .item("data", s(&data))
        .item(
            "ttl",
            AttributeValue::N((Utc::now().timestamp() + 86_400).to_string()),
        )
        .send()
        .await
        .map(|_| ())
        .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())
}

/// Keep a moment for the digest (or push).
pub async fn put_pending(
    dynamo: &Client,
    table: &str,
    team: &str,
    p: &Pending,
) -> Result<(), String> {
    let data = serde_json::to_string(p).map_err(|e| e.to_string())?;
    dynamo
        .put_item()
        .table_name(table)
        .item("pk", s(team))
        .item(
            "sk",
            s(&format!("{PENDING_PREFIX}{}#{}", p.person_id, p.id)),
        )
        .item("data", s(&data))
        .item(
            "ttl",
            AttributeValue::N((p.at + PENDING_DAYS * 86_400).to_string()),
        )
        .send()
        .await
        .map(|_| ())
        .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())
}

/// A person's pending moments, oldest first (ids are ULIDs).
pub async fn pending(
    dynamo: &Client,
    table: &str,
    team: &str,
    person: &str,
) -> Result<Vec<Pending>, String> {
    let mut out = Vec::new();
    let mut start = None;
    loop {
        let r = dynamo
            .query()
            .table_name(table)
            .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
            .expression_attribute_values(":pk", s(team))
            .expression_attribute_values(":p", s(&format!("{PENDING_PREFIX}{person}#")))
            .set_exclusive_start_key(start)
            .send()
            .await
            .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())?;
        for i in r.items() {
            if let Some(p) = i
                .get("data")
                .and_then(|v| v.as_s().ok())
                .and_then(|d| serde_json::from_str::<Pending>(d).ok())
            {
                out.push(p);
            }
        }
        start = r.last_evaluated_key().cloned();
        if start.is_none() {
            break;
        }
    }
    Ok(out)
}

pub async fn delete_pending(dynamo: &Client, table: &str, team: &str, p: &Pending) {
    let _ = dynamo
        .delete_item()
        .table_name(table)
        .key("pk", s(team))
        .key(
            "sk",
            s(&format!("{PENDING_PREFIX}{}#{}", p.person_id, p.id)),
        )
        .send()
        .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn quiet_hours_hold_all_but_urgent_moments_in_the_persons_zone() {
        let mut n = LocalNotify::defaults(16);
        n.time_zone = "Europe/Madrid".into();
        // 21:30 in Madrid (20:30 UTC in winter): quiet.
        let night = Utc.with_ymd_and_hms(2026, 12, 14, 20, 30, 0).unwrap();
        let c = channels(&n, Moment::PrReady, night);
        assert_eq!(c, vec![Channel::Digest]);
        // Urgent comes through.
        let c = channels(&n, Moment::NeedsAnswer, night);
        assert!(c.contains(&Channel::Desktop) && c.contains(&Channel::Email));
        n.quiet.urgent_through = false;
        assert_eq!(
            channels(&n, Moment::NeedsAnswer, night),
            vec![Channel::Digest]
        );
        // 11:00 in Madrid: as the grid says.
        let day = Utc.with_ymd_and_hms(2026, 12, 14, 10, 0, 0).unwrap();
        let c = channels(&n, Moment::PrReady, day);
        assert_eq!(c, vec![Channel::Desktop, Channel::Digest]);
        // No digest: nothing kept.
        n.digest.on = false;
        assert!(channels(&n, Moment::PrReady, night).is_empty());
    }

    #[test]
    fn spans_cross_midnight() {
        let mut n = LocalNotify::defaults(16);
        assert!(quiet_now(&n, 23 * 60));
        assert!(quiet_now(&n, 7 * 60));
        assert!(!quiet_now(&n, 12 * 60));
        n.quiet.from = "09:00".into();
        n.quiet.to = "17:00".into();
        assert!(quiet_now(&n, 12 * 60));
        assert!(!quiet_now(&n, 18 * 60));
    }
}
