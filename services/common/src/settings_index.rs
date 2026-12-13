//! A small index partition in the settings table that names every record of
//! one kind, so a sweep reads those records by key instead of scanning the
//! whole table.
//!
//! The settings table holds analytics, markers and every team's settings
//! together; on a busy install it is well over 100,000 items. A sweep that
//! found its records with a filtered scan read all of it on every tick, and a
//! scan with a page cap stopped before reaching them at all.
//!
//! Layout (settings table):
//! - `pk = INDEX#<name>`, `sk = <member>`: one item per member (a team id, a
//!   name). Writers add the member when they save the record.
//! - `pk = INDEX#<name>`, `sk = #BUILT`: when the index was last rebuilt
//!   from a full scan (`at`, RFC 3339).
//!
//! Readers rebuild the index from one full scan when it was never built or
//! the last rebuild is older than [`REBUILD_AFTER_HOURS`], so records saved
//! before the index existed, or by a writer that failed to add itself, are
//! found within a day. Readers check each member's record by key and drop
//! members whose record is gone.
//!
//! A rebuild is a full scan of a big table, so it is never done by many
//! readers at once: each index comes due at its own hour (a spread of
//! [`SPREAD_HOURS`] by name, so indexes built together don't all scan
//! together the next day), one reader at a time holds the rebuild's claim,
//! and a rebuild that fails (DynamoDB throttling a scan) leaves the index
//! as it was built before: its members are read, and the next reader past
//! the claim tries again. Only an index never built has nothing to read.

use std::collections::{BTreeSet, HashMap};

use aws_sdk_dynamodb::types::{AttributeValue, PutRequest, WriteRequest};
use aws_sdk_dynamodb::Client as DynamoClient;
use chrono::{DateTime, Duration, Utc};
use tracing::{info, warn};

pub type Item = HashMap<String, AttributeValue>;

/// How old a rebuild may be before the next reader rebuilds again.
pub const REBUILD_AFTER_HOURS: i64 = 24;
/// Indexes come due spread over this many hours past [`REBUILD_AFTER_HOURS`].
pub const SPREAD_HOURS: u64 = 6;
const BUILT_SK: &str = "#BUILT";
/// The claim one reader holds while it rebuilds (`pk = INDEX#<name>`).
const REBUILDING_SK: &str = "#REBUILDING";
/// How long a rebuild's claim lasts: past it, a reader that died mid-scan
/// no longer holds the index back.
const REBUILD_CLAIM_SECS: u64 = 15 * 60;

/// One index: its name and how a full scan recognises its members.
pub struct Spec<'a> {
    /// `INDEX#<name>`.
    pub name: &'a str,
    /// The scan filter that matches the indexed records.
    pub filter: &'a str,
    pub values: Vec<(&'a str, AttributeValue)>,
    /// The member a matching record stands for (`None` skips it).
    pub member_of: fn(&Item) -> Option<String>,
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

pub fn partition(name: &str) -> String {
    format!("INDEX#{name}")
}

/// Pure: the minutes past [`REBUILD_AFTER_HOURS`] index `name` waits, the
/// same for a name every time, different across names.
pub fn spread_minutes(name: &str) -> i64 {
    // FNV-1a: stable across processes and releases (unlike `DefaultHasher`).
    let h = name.bytes().fold(0xcbf2_9ce4_8422_2325u64, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    });
    (h % (SPREAD_HOURS * 60)) as i64
}

/// Pure: whether a reader must rebuild index `name`, from the last rebuild
/// time.
pub fn needs_rebuild(name: &str, built_at: Option<&str>, now: DateTime<Utc>) -> bool {
    match built_at.and_then(|t| DateTime::parse_from_rfc3339(t).ok()) {
        Some(t) => {
            now - t.with_timezone(&Utc)
                >= Duration::hours(REBUILD_AFTER_HOURS) + Duration::minutes(spread_minutes(name))
        }
        None => true,
    }
}

/// What a reader does when the rebuild it is due for doesn't happen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoRebuild {
    /// The index was built before: its members are read as they are.
    ReadAsBuilt,
    /// Never built and the rebuild failed: the reader has nothing to read.
    Fail,
}

/// Pure: a due rebuild that failed (or another reader holds) leaves an index
/// that was built before readable; only a never-built one fails.
pub fn without_rebuild(built_at: Option<&str>) -> NoRebuild {
    if built_at.is_some_and(|t| DateTime::parse_from_rfc3339(t).is_ok()) {
        NoRebuild::ReadAsBuilt
    } else {
        NoRebuild::Fail
    }
}

/// A DynamoDB error with its code and message (the SDK's own display says
/// only "service error").
fn said<E: std::error::Error + 'static>(e: E) -> String {
    aws_sdk_dynamodb::error::DisplayErrorContext(e).to_string()
}

/// Adds `member` to the index (writers call this when they save a record).
pub async fn add(
    dynamo: &DynamoClient,
    table: &str,
    name: &str,
    member: &str,
) -> Result<(), String> {
    dynamo
        .put_item()
        .table_name(table)
        .item("pk", s(&partition(name)))
        .item("sk", s(member))
        .send()
        .await
        .map(|_| ())
        .map_err(|e| format!("index {name}: {e}"))
}

/// Drops `member` from the index (its record is gone).
pub async fn remove(dynamo: &DynamoClient, table: &str, name: &str, member: &str) {
    if let Err(e) = dynamo
        .delete_item()
        .table_name(table)
        .key("pk", s(&partition(name)))
        .key("sk", s(member))
        .send()
        .await
    {
        warn!(index = name, member, error = %e, "Could not drop a stale index member");
    }
}

/// Every member, rebuilding the index from one full scan when it is due.
pub async fn members(
    dynamo: &DynamoClient,
    table: &str,
    spec: &Spec<'_>,
) -> Result<Vec<String>, String> {
    let pk = partition(spec.name);
    let built = dynamo
        .get_item()
        .table_name(table)
        .key("pk", s(&pk))
        .key("sk", s(BUILT_SK))
        .send()
        .await
        .map_err(|e| format!("index {}: {e}", spec.name))?;
    let built_at = built
        .item()
        .and_then(|i| i.get("at"))
        .and_then(|v| v.as_s().ok())
        .cloned();
    if needs_rebuild(spec.name, built_at.as_deref(), Utc::now()) {
        match crate::claim::claim(dynamo, table, &pk, REBUILDING_SK, REBUILD_CLAIM_SECS).await {
            crate::claim::Claim::Won => {
                let built = rebuild(dynamo, table, spec).await;
                crate::claim::release(dynamo, table, &pk, REBUILDING_SK).await;
                if let Err(e) = built {
                    match without_rebuild(built_at.as_deref()) {
                        NoRebuild::ReadAsBuilt => {
                            warn!(index = spec.name, error = %e, "Index rebuild failed; its members are read as built before, the next reader tries again");
                        }
                        NoRebuild::Fail => return Err(e),
                    }
                }
            }
            // Another reader is rebuilding (or the claim couldn't be
            // written): read the index as it is.
            _ => info!(
                index = spec.name,
                "Index rebuild held by another reader; read as built"
            ),
        }
    }
    let mut out = BTreeSet::new();
    let mut start: Option<Item> = None;
    loop {
        let page = dynamo
            .query()
            .table_name(table)
            .key_condition_expression("pk = :p")
            .expression_attribute_values(":p", s(&pk))
            .projection_expression("sk")
            .set_exclusive_start_key(start.take())
            .send()
            .await
            .map_err(|e| format!("index {}: {e}", spec.name))?;
        for i in page.items() {
            if let Some(m) = i.get("sk").and_then(|v| v.as_s().ok()) {
                if m != BUILT_SK {
                    out.insert(m.clone());
                }
            }
        }
        match page.last_evaluated_key() {
            Some(k) if !k.is_empty() => start = Some(k.clone()),
            _ => break,
        }
    }
    Ok(out.into_iter().collect())
}

/// One full scan for the indexed records, written as members, then the
/// rebuild time. Every page is read: a cap would leave members out.
async fn rebuild(dynamo: &DynamoClient, table: &str, spec: &Spec<'_>) -> Result<(), String> {
    let pk = partition(spec.name);
    let mut found = BTreeSet::new();
    let (mut start, mut pages): (Option<Item>, usize) = (None, 0);
    loop {
        let mut scan = dynamo
            .scan()
            .table_name(table)
            .filter_expression(spec.filter)
            .set_exclusive_start_key(start.take());
        for (k, v) in &spec.values {
            scan = scan.expression_attribute_values(*k, v.clone());
        }
        let page = scan
            .send()
            .await
            .map_err(|e| format!("index {} rebuild: {}", spec.name, said(e)))?;
        pages += 1;
        found.extend(page.items().iter().filter_map(spec.member_of));
        match page.last_evaluated_key() {
            Some(k) if !k.is_empty() => start = Some(k.clone()),
            _ => break,
        }
    }
    let members: Vec<String> = found.into_iter().collect();
    for chunk in members.chunks(25) {
        let writes = chunk
            .iter()
            .filter_map(|m| {
                PutRequest::builder()
                    .item("pk", s(&pk))
                    .item("sk", s(m))
                    .build()
                    .ok()
                    .map(|p| WriteRequest::builder().put_request(p).build())
            })
            .collect::<Vec<_>>();
        let mut pending = Some(HashMap::from([(table.to_string(), writes)]));
        for _ in 0..5 {
            let Some(req) = pending.take().filter(|r| r.values().any(|w| !w.is_empty())) else {
                break;
            };
            let r = dynamo
                .batch_write_item()
                .set_request_items(Some(req))
                .send()
                .await
                .map_err(|e| format!("index {} rebuild write: {}", spec.name, said(e)))?;
            pending = r.unprocessed_items().cloned();
        }
        if pending.is_some_and(|r| r.values().any(|w| !w.is_empty())) {
            return Err(format!(
                "index {} rebuild: some members were not written",
                spec.name
            ));
        }
    }
    dynamo
        .put_item()
        .table_name(table)
        .item("pk", s(&pk))
        .item("sk", s(BUILT_SK))
        .item("at", s(&Utc::now().to_rfc3339()))
        .item("members", AttributeValue::N(members.len().to_string()))
        .send()
        .await
        .map_err(|e| format!("index {} rebuild mark: {}", spec.name, said(e)))?;
    info!(
        index = spec.name,
        pages,
        members = members.len(),
        "Rebuilt a settings index from a full scan"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_never_built_index_is_rebuilt() {
        assert!(needs_rebuild("X", None, Utc::now()));
        assert!(needs_rebuild("X", Some("not a time"), Utc::now()));
    }

    #[test]
    fn a_recent_rebuild_is_kept_and_an_old_one_is_redone() {
        let now = DateTime::parse_from_rfc3339("2026-11-07T12:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        assert!(!needs_rebuild("X", Some("2026-11-07T00:00:01Z"), now));
        assert!(needs_rebuild(
            "X",
            Some(&(now - Duration::hours(REBUILD_AFTER_HOURS + SPREAD_HOURS as i64)).to_rfc3339()),
            now
        ));
    }

    /// Indexes rebuilt together (a release's catch-up sweep reads them all
    /// within minutes) come due at different hours the next day, so their
    /// full scans of the settings table don't run at once and get throttled.
    #[test]
    fn indexes_built_together_come_due_apart() {
        let built = DateTime::parse_from_rfc3339("2026-11-07T12:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let names = [
            "LOG_AUTOFIX",
            "HYBRIDNAME",
            "REVIEW_CONFIG",
            "AGENT_FILE",
            "SECURITY_CONFIG",
        ];
        let due: BTreeSet<i64> = names.iter().map(|n| spread_minutes(n)).collect();
        assert_eq!(due.len(), names.len(), "two indexes come due together");
        for n in names {
            assert!(spread_minutes(n) < (SPREAD_HOURS * 60) as i64);
            let at = built + Duration::hours(REBUILD_AFTER_HOURS);
            let first_due = (0..SPREAD_HOURS as i64 * 60 + 1)
                .find(|m| needs_rebuild(n, Some(&built.to_rfc3339()), at + Duration::minutes(*m)))
                .unwrap();
            assert_eq!(first_due, spread_minutes(n));
        }
        assert_eq!(spread_minutes("LOG_AUTOFIX"), spread_minutes("LOG_AUTOFIX"));
    }

    /// A rebuild throttled by DynamoDB no longer fails the sweep reading an
    /// index built before: it reads the members it has.
    #[test]
    fn a_failed_rebuild_reads_the_index_as_built() {
        assert_eq!(
            without_rebuild(Some("2026-11-06T12:00:00Z")),
            NoRebuild::ReadAsBuilt
        );
        assert_eq!(without_rebuild(None), NoRebuild::Fail);
        assert_eq!(without_rebuild(Some("garbage")), NoRebuild::Fail);
    }

    #[test]
    fn the_index_lives_in_its_own_partition() {
        assert_eq!(partition("LOG_AUTOFIX"), "INDEX#LOG_AUTOFIX");
    }
}
