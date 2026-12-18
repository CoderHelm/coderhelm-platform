//! Per-run records in the settings table: what a run needs granted
//! (`AWS_NEED#<run>#...`), and every AWS read it made (`AWS_READ#<run>#...`),
//! which the run page lists ("Read 29 routes from API Gateway").

use aws_sdk_dynamodb::types::AttributeValue;
use aws_sdk_dynamodb::Client as DynamoClient;
use serde::{Deserialize, Serialize};

use super::Need;

const NEED_PREFIX: &str = "AWS_NEED#";
const READ_PREFIX: &str = "AWS_READ#";
/// Kept as long as a run's other records are worth reading.
const KEEP_DAYS: i64 = 45;
/// Most reads listed for one run.
pub const MAX_READS: usize = 300;

/// One AWS read a run made.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Read {
    pub at: String,
    pub account: String,
    /// What was read, in one plain line ("Read 29 routes from API Gateway").
    pub summary: String,
    /// `ok`, `refused` (the role lacks it) or `failed`.
    pub outcome: String,
    /// The IAM action a refusal named, when there was one.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub refused: String,
}

fn attr(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn ttl() -> AttributeValue {
    AttributeValue::N(
        (chrono::Utc::now() + chrono::Duration::days(KEEP_DAYS))
            .timestamp()
            .to_string(),
    )
}

fn need_key(n: &Need) -> String {
    let what = if n.scope.is_empty() {
        n.custom
            .as_ref()
            .map(|c| c.actions.join(","))
            .unwrap_or_else(|| n.action.clone())
    } else {
        n.scope.clone()
    };
    crate::truncate_str(&what, 400).to_string()
}

/// Records what run `run_id` needs granted (once per account and grant).
pub async fn record_need(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    run_id: &str,
    need: &Need,
) -> Result<(), String> {
    if run_id.is_empty() || table.is_empty() {
        return Ok(());
    }
    let j = serde_json::to_string(need).map_err(|e| e.to_string())?;
    dynamo
        .put_item()
        .table_name(table)
        .item("pk", attr(team_id))
        .item(
            "sk",
            attr(&format!(
                "{NEED_PREFIX}{run_id}#{}#{}",
                need.account,
                need_key(need)
            )),
        )
        .item("record_type", attr("aws_access_need"))
        .item("need", attr(&j))
        .item(
            "at",
            AttributeValue::N(chrono::Utc::now().timestamp_millis().to_string()),
        )
        .item("ttl", ttl())
        .send()
        .await
        .map(|_| ())
        .map_err(|e| format!("record aws access need: {e}"))
}

/// What run `run_id` was refused and needs granted, oldest first.
pub async fn needs_for_run(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    run_id: &str,
) -> Vec<Need> {
    query(
        dynamo,
        table,
        team_id,
        &format!("{NEED_PREFIX}{run_id}#"),
        50,
    )
    .await
    .into_iter()
    .filter_map(|i| {
        i.get("need")
            .and_then(|v| v.as_s().ok())
            .and_then(|j| serde_json::from_str(j).ok())
    })
    .collect()
}

/// What run `run_id` was refused at or after `since_ms` (Unix
/// milliseconds), oldest first: what one step of the run was refused, not a
/// read an earlier step was refused and has since been granted. Records
/// written before refusals carried their time count as older.
pub async fn needs_since(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    run_id: &str,
    since_ms: i64,
) -> Vec<Need> {
    query(
        dynamo,
        table,
        team_id,
        &format!("{NEED_PREFIX}{run_id}#"),
        50,
    )
    .await
    .into_iter()
    .filter(|i| {
        i.get("at")
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse::<i64>().ok())
            .is_some_and(|at| at >= since_ms)
    })
    .filter_map(|i| {
        i.get("need")
            .and_then(|v| v.as_s().ok())
            .and_then(|j| serde_json::from_str(j).ok())
    })
    .collect()
}

/// Records one AWS read run `run_id` made (best effort: a read is never
/// withheld for its audit line, the data-source log keeps it too).
pub async fn record_read(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    run_id: &str,
    read: &Read,
) {
    if run_id.is_empty() || table.is_empty() {
        return;
    }
    let Ok(j) = serde_json::to_string(read) else {
        return;
    };
    let res = dynamo
        .put_item()
        .table_name(table)
        .item("pk", attr(team_id))
        .item(
            "sk",
            attr(&format!(
                "{READ_PREFIX}{run_id}#{}#{}",
                read.at,
                ulid::Ulid::new()
            )),
        )
        .item("record_type", attr("aws_read"))
        .item("read", attr(&j))
        .item("ttl", ttl())
        .send()
        .await;
    if let Err(e) = res {
        tracing::warn!(run_id, error = %e, "Could not record an AWS read for the run page");
    }
}

/// Every AWS read run `run_id` made, oldest first.
pub async fn reads_for_run(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    run_id: &str,
) -> Vec<Read> {
    query(
        dynamo,
        table,
        team_id,
        &format!("{READ_PREFIX}{run_id}#"),
        MAX_READS,
    )
    .await
    .into_iter()
    .filter_map(|i| {
        i.get("read")
            .and_then(|v| v.as_s().ok())
            .and_then(|j| serde_json::from_str(j).ok())
    })
    .collect()
}

async fn query(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    prefix: &str,
    max: usize,
) -> Vec<std::collections::HashMap<String, AttributeValue>> {
    let mut out = Vec::new();
    let mut start = None;
    while out.len() < max {
        let page = dynamo
            .query()
            .table_name(table)
            .key_condition_expression("pk = :p AND begins_with(sk, :s)")
            .expression_attribute_values(":p", attr(team_id))
            .expression_attribute_values(":s", attr(prefix))
            .set_exclusive_start_key(start.take())
            .send()
            .await;
        let Ok(page) = page else {
            break;
        };
        out.extend(page.items().iter().cloned());
        match page.last_evaluated_key() {
            Some(k) if !k.is_empty() => start = Some(k.clone()),
            _ => break,
        }
    }
    out.truncate(max);
    out
}
