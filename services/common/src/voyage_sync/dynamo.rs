//! The sync's own rows on the plans table ([`super::store::SyncRows`]),
//! shared by the gateway and the worker.

use std::collections::BTreeMap;

use aws_sdk_dynamodb::types::AttributeValue;

use super::store::{Claim, Snapshot, SyncRows};
use crate::voyage::{NeedsYou, TicketLink};

/// [`SyncRows`] on the plans table (pk = team):
///
/// - `VOYAGE#<id>#SYNC#CLAIM#<item>#<tracker>`: `state` (`in_flight` or
///   `made`), `since` (unix seconds), `link` (the ticket, JSON);
/// - `VOYAGE#<id>#SYNC#SNAP#<item>`: the text last synced (JSON `doc`);
/// - `VOYAGE#<id>#SYNC#NEED#<item>#<kind>`: one open needs-you entry.
pub struct DynamoSync {
    pub dynamo: aws_sdk_dynamodb::Client,
    pub table: String,
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

/// `(voyage, item, tracker)` of a claim key.
/// `(voyage, item, tracker)` of a claim key.
pub fn split_claim(key: &str) -> Option<(&str, &str, &str)> {
    let mut p = key.splitn(3, '#');
    Some((p.next()?, p.next()?, p.next()?))
}

fn claim_sk(key: &str) -> Result<String, String> {
    let (v, i, t) = split_claim(key).ok_or("not a claim key")?;
    Ok(format!("VOYAGE#{v}#SYNC#CLAIM#{i}#{t}"))
}

fn conditional_failed<E: std::fmt::Debug>(e: &aws_sdk_dynamodb::error::SdkError<E>) -> bool {
    format!("{e:?}").contains("ConditionalCheckFailed")
}

impl DynamoSync {
    async fn get(
        &self,
        team: &str,
        sk: &str,
    ) -> Result<Option<std::collections::HashMap<String, AttributeValue>>, String> {
        self.dynamo
            .get_item()
            .table_name(&self.table)
            .key("pk", s(team))
            .key("sk", s(sk))
            .consistent_read(true)
            .send()
            .await
            .map(|r| r.item)
            .map_err(|e| format!("{e:?}"))
    }
    async fn put_doc(&self, team: &str, sk: &str, doc: String) -> Result<(), String> {
        self.dynamo
            .put_item()
            .table_name(&self.table)
            .item("pk", s(team))
            .item("sk", s(sk))
            .item("doc", s(&doc))
            .send()
            .await
            .map(|_| ())
            .map_err(|e| format!("{e:?}"))
    }
    async fn prefix(
        &self,
        team: &str,
        prefix: &str,
    ) -> Result<Vec<std::collections::HashMap<String, AttributeValue>>, String> {
        let mut out = Vec::new();
        let mut start = None;
        loop {
            let r = self
                .dynamo
                .query()
                .table_name(&self.table)
                .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
                .expression_attribute_values(":pk", s(team))
                .expression_attribute_values(":p", s(prefix))
                .set_exclusive_start_key(start)
                .send()
                .await
                .map_err(|e| format!("{e:?}"))?;
            out.extend(r.items.unwrap_or_default());
            start = r.last_evaluated_key;
            if start.is_none() {
                return Ok(out);
            }
        }
    }
}

fn attr(i: &std::collections::HashMap<String, AttributeValue>, k: &str) -> String {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

fn claim_of(i: &std::collections::HashMap<String, AttributeValue>) -> Claim {
    if attr(i, "state") == "made" {
        if let Ok(link) = serde_json::from_str(&attr(i, "link")) {
            return Claim::Made { link };
        }
    }
    Claim::InFlight {
        since: i
            .get("since")
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse().ok())
            .unwrap_or(0),
    }
}

#[async_trait::async_trait]
impl SyncRows for DynamoSync {
    async fn claim(&self, team: &str, key: &str, now: i64) -> Result<Claim, String> {
        let sk = claim_sk(key)?;
        let r = self
            .dynamo
            .put_item()
            .table_name(&self.table)
            .item("pk", s(team))
            .item("sk", s(&sk))
            .item("state", s("in_flight"))
            .item("since", AttributeValue::N(now.to_string()))
            .condition_expression("attribute_not_exists(sk)")
            .send()
            .await;
        match r {
            Ok(_) => Ok(Claim::New),
            Err(e) if conditional_failed(&e) => Ok(self
                .get(team, &sk)
                .await?
                .map(|i| claim_of(&i))
                .unwrap_or(Claim::InFlight { since: now })),
            Err(e) => Err(format!("{e:?}")),
        }
    }
    async fn retake(&self, team: &str, key: &str, since: i64, now: i64) -> Result<bool, String> {
        let r = self
            .dynamo
            .update_item()
            .table_name(&self.table)
            .key("pk", s(team))
            .key("sk", s(&claim_sk(key)?))
            .update_expression("SET since = :now")
            .condition_expression("#st = :inf AND since = :old")
            .expression_attribute_names("#st", "state")
            .expression_attribute_values(":now", AttributeValue::N(now.to_string()))
            .expression_attribute_values(":old", AttributeValue::N(since.to_string()))
            .expression_attribute_values(":inf", s("in_flight"))
            .send()
            .await;
        match r {
            Ok(_) => Ok(true),
            Err(e) if conditional_failed(&e) => Ok(false),
            Err(e) => Err(format!("{e:?}")),
        }
    }
    async fn made(&self, team: &str, key: &str, link: &TicketLink) -> Result<(), String> {
        self.dynamo
            .put_item()
            .table_name(&self.table)
            .item("pk", s(team))
            .item("sk", s(&claim_sk(key)?))
            .item("state", s("made"))
            .item(
                "link",
                s(&serde_json::to_string(link).map_err(|e| e.to_string())?),
            )
            .send()
            .await
            .map(|_| ())
            .map_err(|e| format!("{e:?}"))
    }
    async fn release(&self, team: &str, key: &str) -> Result<(), String> {
        let r = self
            .dynamo
            .delete_item()
            .table_name(&self.table)
            .key("pk", s(team))
            .key("sk", s(&claim_sk(key)?))
            .condition_expression("#st = :inf")
            .expression_attribute_names("#st", "state")
            .expression_attribute_values(":inf", s("in_flight"))
            .send()
            .await;
        match r {
            Ok(_) => Ok(()),
            Err(e) if conditional_failed(&e) => Ok(()),
            Err(e) => Err(format!("{e:?}")),
        }
    }
    async fn forget(&self, team: &str, key: &str) -> Result<(), String> {
        self.dynamo
            .delete_item()
            .table_name(&self.table)
            .key("pk", s(team))
            .key("sk", s(&claim_sk(key)?))
            .send()
            .await
            .map(|_| ())
            .map_err(|e| format!("{e:?}"))
    }
    async fn made_for(
        &self,
        team: &str,
        voyage_id: &str,
    ) -> Result<BTreeMap<String, TicketLink>, String> {
        let p = format!("VOYAGE#{voyage_id}#SYNC#CLAIM#");
        Ok(self
            .prefix(team, &p)
            .await?
            .iter()
            .filter_map(|i| {
                let Claim::Made { link } = claim_of(i) else {
                    return None;
                };
                let rest = attr(i, "sk").strip_prefix(&p)?.to_string();
                let (item, tracker) = rest.rsplit_once('#')?;
                Some((super::claim_key(voyage_id, item, tracker), link))
            })
            .collect())
    }
    async fn snapshot(
        &self,
        team: &str,
        voyage_id: &str,
        item_id: &str,
    ) -> Result<Option<Snapshot>, String> {
        Ok(self
            .get(team, &format!("VOYAGE#{voyage_id}#SYNC#SNAP#{item_id}"))
            .await?
            .and_then(|i| serde_json::from_str(&attr(&i, "doc")).ok()))
    }
    async fn put_snapshot(
        &self,
        team: &str,
        voyage_id: &str,
        item_id: &str,
        snap: &Snapshot,
    ) -> Result<(), String> {
        let doc = serde_json::to_string(snap).map_err(|e| e.to_string())?;
        self.put_doc(
            team,
            &format!("VOYAGE#{voyage_id}#SYNC#SNAP#{item_id}"),
            doc,
        )
        .await
    }
    async fn add_needs(&self, team: &str, voyage_id: &str, n: &NeedsYou) -> Result<(), String> {
        let doc = serde_json::to_string(n).map_err(|e| e.to_string())?;
        self.put_doc(
            team,
            &format!("VOYAGE#{voyage_id}#SYNC#NEED#{}#{}", n.item_id, n.kind),
            doc,
        )
        .await
    }
    async fn needs(&self, team: &str, voyage_id: &str) -> Result<Vec<NeedsYou>, String> {
        Ok(self
            .prefix(team, &format!("VOYAGE#{voyage_id}#SYNC#NEED#"))
            .await?
            .iter()
            .filter_map(|i| serde_json::from_str(&attr(i, "doc")).ok())
            .collect())
    }
    async fn clear_needs(&self, team: &str, voyage_id: &str, item_id: &str) -> Result<(), String> {
        let p = format!("VOYAGE#{voyage_id}#SYNC#NEED#{item_id}#");
        for row in self.prefix(team, &p).await? {
            self.dynamo
                .delete_item()
                .table_name(&self.table)
                .key("pk", s(team))
                .key("sk", s(&attr(&row, "sk")))
                .send()
                .await
                .map_err(|e| format!("{e:?}"))?;
        }
        Ok(())
    }
}
