//! The person's notifications inbox: the bell in the dashboard's top bar.
//!
//! [`super::send::tell`] keeps one line here for every moment it tells,
//! before it looks at the person's channels, so the inbox holds the same
//! moments the desktop, the phone and email get, from the same record, and
//! nothing depends on a machine being on or an OS permission. A line is
//! `LOCAL_INBOX#<person>#<ulid>` (newest last in key order), kept
//! [`INBOX_DAYS`], with the fixed words a desktop notification shows and
//! the dashboard page it opens. Reading it never sends anything.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use aws_sdk_dynamodb::Client;
use chrono::Utc;
use runner_api::notify::{self as wire, Inbox, InboxItem, Moment, INBOX_DAYS, INBOX_SHOWN};
use serde::{Deserialize, Serialize};

use super::notify::query_all;

pub const INBOX_PREFIX: &str = "LOCAL_INBOX#";

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn sk(person: &str, id: &str) -> String {
    format!("{INBOX_PREFIX}{person}#{id}")
}

/// One line as kept.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Line {
    /// The moment's dedupe key (`runner_api::notify::key`).
    pub key: String,
    pub kind: String,
    #[serde(default)]
    pub moment: Option<Moment>,
    pub ticket_key: String,
    #[serde(default)]
    pub run_id: String,
    /// The dashboard page (a path).
    pub link: String,
    /// Epoch seconds.
    pub at: i64,
}

/// Keeps one line for the person. Errors are the caller's to log: the
/// other channels go on.
pub async fn keep(
    dynamo: &Client,
    table: &str,
    team: &str,
    person: &str,
    line: &Line,
) -> Result<(), String> {
    let id = ulid::Ulid::new().to_string();
    let data = serde_json::to_string(line).map_err(|e| e.to_string())?;
    dynamo
        .put_item()
        .table_name(table)
        .item("pk", s(team))
        .item("sk", s(&sk(person, &id)))
        .item("data", s(&data))
        .item(
            "ttl",
            AttributeValue::N((line.at + INBOX_DAYS * 86_400).to_string()),
        )
        .send()
        .await
        .map(|_| ())
        .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(e).to_string())
}

fn rfc(t: i64) -> String {
    chrono::DateTime::from_timestamp(t, 0)
        .unwrap_or_default()
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// A kept line as the dashboard reads it.
fn item_of(person: &str, i: &HashMap<String, AttributeValue>) -> Option<InboxItem> {
    let id = i
        .get("sk")?
        .as_s()
        .ok()?
        .strip_prefix(&format!("{INBOX_PREFIX}{person}#"))?
        .to_string();
    let l: Line = serde_json::from_str(i.get("data")?.as_s().ok()?).ok()?;
    // A line past its time that DynamoDB hasn't removed yet is gone.
    if l.at + INBOX_DAYS * 86_400 < Utc::now().timestamp() {
        return None;
    }
    let (title, body) = wire::words(&l.kind, &l.ticket_key);
    Some(InboxItem {
        id,
        kind: l.kind,
        moment: l.moment,
        ticket_key: wire::shown_key(&l.ticket_key),
        run_id: l.run_id,
        title,
        body,
        link: l.link,
        at: rfc(l.at),
        read: i.contains_key("read_at"),
    })
}

/// Every line kept for the person, newest first.
async fn all(
    dynamo: &Client,
    table: &str,
    team: &str,
    person: &str,
) -> Result<Vec<InboxItem>, String> {
    let mut items: Vec<InboxItem> = query_all(
        dynamo,
        table,
        team,
        &format!("{INBOX_PREFIX}{person}#"),
        None,
    )
    .await?
    .iter()
    .filter_map(|i| item_of(person, i))
    .collect();
    // ULIDs sort by time; newest first.
    items.sort_by(|a, b| b.id.cmp(&a.id));
    Ok(items)
}

/// The moments ([`Line::key`]) the person marked read.
pub async fn read_keys(
    dynamo: &Client,
    table: &str,
    team: &str,
    person: &str,
) -> Result<std::collections::HashSet<String>, String> {
    let prefix = format!("{INBOX_PREFIX}{person}#");
    Ok(query_all(dynamo, table, team, &prefix, None)
        .await?
        .iter()
        .filter(|i| i.contains_key("read_at"))
        .filter_map(|i| serde_json::from_str::<Line>(i.get("data")?.as_s().ok()?).ok())
        .map(|l| l.key)
        .collect())
}

/// The person's inbox: the newest [`INBOX_SHOWN`] lines and the unread
/// count of all of them. `on` is the team's local runs switch.
pub async fn read(
    dynamo: &Client,
    table: &str,
    team: &str,
    person: &str,
    on: bool,
) -> Result<Inbox, String> {
    let items = all(dynamo, table, team, person).await?;
    Ok(page(items, on))
}

/// Pure: the answer from every line, newest first.
pub fn page(mut items: Vec<InboxItem>, on: bool) -> Inbox {
    let unread = items.iter().filter(|i| !i.read).count() as u32;
    items.truncate(INBOX_SHOWN);
    Inbox {
        items,
        unread,
        on,
        verdict: None,
    }
}

/// Marks lines read (`ids` empty: every unread line). Answers the inbox
/// after. A line that isn't the person's is skipped.
pub async fn mark_read(
    dynamo: &Client,
    table: &str,
    team: &str,
    person: &str,
    ids: &[String],
    on: bool,
) -> Result<Inbox, String> {
    let mut items = all(dynamo, table, team, person).await?;
    let now = Utc::now().timestamp().to_string();
    for it in items
        .iter_mut()
        .filter(|i| !i.read && (ids.is_empty() || ids.contains(&i.id)))
    {
        dynamo
            .update_item()
            .table_name(table)
            .key("pk", s(team))
            .key("sk", s(&sk(person, &it.id)))
            .update_expression("SET read_at = :t")
            .condition_expression("attribute_exists(sk)")
            .expression_attribute_values(":t", AttributeValue::N(now.clone()))
            .send()
            .await
            .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(e).to_string())?;
        it.read = true;
    }
    Ok(page(items, on))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(id: &str, read: bool) -> InboxItem {
        InboxItem {
            id: id.into(),
            kind: "pr_ready".into(),
            moment: Some(Moment::PrReady),
            ticket_key: "ACME-412".into(),
            run_id: "r".into(),
            title: "ACME-412: pull request open".into(),
            body: String::new(),
            link: "/runs/detail?id=r".into(),
            at: rfc(0),
            read,
        }
    }

    #[test]
    fn the_count_is_every_unread_line_not_only_those_shown() {
        let items: Vec<InboxItem> = (0..INBOX_SHOWN + 5)
            .map(|i| item(&format!("{i:04}"), i % 2 == 0))
            .collect();
        let p = page(items, true);
        assert_eq!(p.items.len(), INBOX_SHOWN);
        assert_eq!(p.unread as usize, (INBOX_SHOWN + 5) / 2);
    }

    #[test]
    fn a_line_reads_back_with_the_desktop_words() {
        let line = Line {
            key: "r:1:needs_answer:2".into(),
            kind: "needs_answer".into(),
            moment: Some(Moment::NeedsAnswer),
            ticket_key: "ACME-412".into(),
            run_id: "r".into(),
            link: "/foryou/answer?run=r".into(),
            at: Utc::now().timestamp(),
        };
        let mut i = HashMap::new();
        i.insert("sk".into(), s(&sk("USER#p", "01J0")));
        i.insert("data".into(), s(&serde_json::to_string(&line).unwrap()));
        let got = item_of("USER#p", &i).unwrap();
        assert_eq!(got.id, "01J0");
        assert_eq!(got.title, "ACME-412 needs your answer");
        assert!(!got.read);
        assert!(item_of("USER#q", &i).is_none(), "another person's line");
        i.insert("read_at".into(), AttributeValue::N("1".into()));
        assert!(item_of("USER#p", &i).unwrap().read);
    }
}
