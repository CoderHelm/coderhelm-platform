//! The Free plan's gate counters (spec 7.3, 13.2): one DynamoDB transaction
//! per run or review that starts, so the meter, the gate and the 402 never
//! disagree.
//!
//! [`DynamoPlanCounter::take`] writes, together or not at all:
//!
//! 1. the once-only marker, `COUNTED#<team>` / `PLANRUN#<month>#<run>` or
//!    `REVIEWED#<month>#<repo>#<pr>`, in the analytics table next to the
//!    other count markers (`team_counts`);
//! 2. `ADD plan_runs_started :1` (or `plan_reviews_started`) on the team's
//!    `<month>` analytics item, with `< limit` as its condition on Free;
//! 3. the same `ADD` on each linked GitHub account's `GHACCT#<id>` /
//!    `USAGE#<month>` item in the billing table, with the same condition,
//!    so moving the installation to a fresh team or reinstalling the App
//!    doesn't reset the month.
//!
//! A marker that is there already means the work was counted before (a run
//! woken three times counts once). A limit condition that fails cancels the
//! whole transaction: nothing is added and the work waits.
//!
//! Which GitHub accounts a team is linked to is kept in the billing table
//! (`<team>` / `GHACCT#<id>`, and `GHACCT#<id>` / `LINK#<team>` the other
//! way), written by [`link_account`] when the gateway sees an event or a
//! link for the team.

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use aws_sdk_dynamodb::types::{AttributeValue, Put, TransactWriteItem, Update};
use serde_json::{json, Value};

use super::entitlements::{CountKind, PlanCounter, Taken};
use super::store::{Cond, Table};
use super::usage::{BUILD_SECONDS_FIELD, REVIEWS_FIELD, RUNS_FIELD};

/// The partition of a GitHub account's rows in the billing table.
pub fn account_pk(account: u64) -> String {
    format!("GHACCT#{account}")
}

/// An account's usage item's sort key for `month`.
pub fn account_usage_sk(month: &str) -> String {
    format!("USAGE#{month}")
}

/// The sort key of a team's link to an account (under the team's pk).
pub fn team_link_sk(account: u64) -> String {
    format!("GHACCT#{account}")
}

/// The sort key of an account's link to a team (under the account's pk).
pub fn account_link_sk(team: &str) -> String {
    format!("LINK#{team}")
}

/// The month a gate marker is for (`PLANRUN#2026-12#...` gives `2026-12`).
pub fn month_of_marker(marker: &str) -> Option<&str> {
    let mut parts = marker.splitn(3, '#');
    parts.next()?;
    let m = parts.next()?;
    (m.len() == 7 && m.as_bytes()[4] == b'-').then_some(m)
}

/// The field a count adds to.
pub fn field_of(kind: CountKind) -> &'static str {
    match kind {
        CountKind::Run => RUNS_FIELD,
        CountKind::Review => REVIEWS_FIELD,
    }
}

/// What a cancelled transaction means, from its reasons in order (the
/// marker's first): the marker there means counted before; any other
/// condition is the limit.
pub fn read_cancel(reasons: &[Option<&str>]) -> Option<Taken> {
    let failed = |r: &Option<&str>| *r == Some("ConditionalCheckFailed");
    if reasons.first().is_some_and(failed) {
        return Some(Taken::AlreadyCounted);
    }
    reasons.iter().any(failed).then_some(Taken::AtLimit)
}

/// The GitHub accounts linked to `team`.
pub async fn linked_accounts(table: &dyn Table, team: &str) -> Result<Vec<u64>, String> {
    let items = table
        .query(team, "GHACCT#")
        .await
        .map_err(|e| e.to_string())?;
    let mut out: Vec<u64> = items
        .iter()
        .filter_map(|i| i.get("account_id").and_then(Value::as_u64))
        .collect();
    out.sort_unstable();
    out.dedup();
    Ok(out)
}

/// The teams linked to the GitHub `account`.
pub async fn teams_of_account(table: &dyn Table, account: u64) -> Result<Vec<String>, String> {
    let items = table
        .query(&account_pk(account), "LINK#")
        .await
        .map_err(|e| e.to_string())?;
    Ok(items
        .iter()
        .filter_map(|i| i.get("team").and_then(Value::as_str).map(str::to_string))
        .collect())
}

/// Records that `team` uses the GitHub `account` (both ways). Idempotent.
pub async fn link_account(table: &dyn Table, team: &str, account: u64) -> Result<(), String> {
    if account == 0 || team.is_empty() {
        return Ok(());
    }
    let now = chrono::Utc::now().to_rfc3339();
    let a =
        json!({"pk": team, "sk": team_link_sk(account), "account_id": account, "linked_at": now});
    let b = json!({"pk": account_pk(account), "sk": account_link_sk(team), "team": team, "linked_at": now});
    for item in [a, b] {
        if let Value::Object(m) = item {
            match table.put(m, Cond::Absent).await {
                Ok(()) | Err(super::store::StoreError::Conflict) => {}
                Err(e) => return Err(e.to_string()),
            }
        }
    }
    Ok(())
}

/// Takes back [`link_account`]: `team` no longer uses the account.
pub async fn unlink_account(table: &dyn Table, team: &str, account: u64) -> Result<(), String> {
    for (pk, sk) in [
        (account_pk(account), account_link_sk(team)),
        (team.to_string(), team_link_sk(account)),
    ] {
        table.delete(&pk, &sk).await.map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// Accounts already recorded for a team in this instance (so an event
/// doesn't write the link again every time).
pub fn seen_link(team: &str, account: u64) -> bool {
    static SEEN: std::sync::OnceLock<Mutex<HashSet<(String, u64)>>> = std::sync::OnceLock::new();
    !SEEN
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert((team.to_string(), account))
}

const ACCOUNTS_FOR: Duration = Duration::from_secs(300);

/// The gate's transaction on DynamoDB.
pub struct DynamoPlanCounter {
    pub dynamo: aws_sdk_dynamodb::Client,
    pub analytics_table: String,
    pub billing_table: String,
    /// The billing table behind the `Table` trait, for the account links.
    pub links: std::sync::Arc<dyn Table>,
    accounts: Mutex<HashMap<String, (Instant, Vec<u64>)>>,
}

impl DynamoPlanCounter {
    pub fn new(
        dynamo: aws_sdk_dynamodb::Client,
        analytics_table: &str,
        billing_table: &str,
        links: std::sync::Arc<dyn Table>,
    ) -> DynamoPlanCounter {
        DynamoPlanCounter {
            dynamo,
            analytics_table: analytics_table.to_string(),
            billing_table: billing_table.to_string(),
            links,
            accounts: Mutex::new(HashMap::new()),
        }
    }

    async fn accounts(&self, team: &str) -> Vec<u64> {
        if let Some((at, a)) = self
            .accounts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(team)
        {
            if at.elapsed() < ACCOUNTS_FOR {
                return a.clone();
            }
        }
        // A failed read counts on the team alone: never stops the work.
        let a = linked_accounts(self.links.as_ref(), team)
            .await
            .unwrap_or_default();
        self.accounts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(team.to_string(), (Instant::now(), a.clone()));
        a
    }

    fn add(
        &self,
        table: &str,
        key: [(&str, String); 2],
        field: &str,
        n: u64,
        limit: Option<u64>,
    ) -> Result<TransactWriteItem, String> {
        let mut u = Update::builder()
            .table_name(table)
            .key(key[0].0, AttributeValue::S(key[0].1.clone()))
            .key(key[1].0, AttributeValue::S(key[1].1.clone()))
            .update_expression("ADD #f :n")
            .expression_attribute_names("#f", field)
            .expression_attribute_values(":n", AttributeValue::N(n.to_string()));
        if let Some(l) = limit {
            u = u
                .condition_expression("attribute_not_exists(#f) OR #f < :limit")
                .expression_attribute_values(":limit", AttributeValue::N(l.to_string()));
        }
        Ok(TransactWriteItem::builder()
            .update(u.build().map_err(|e| e.to_string())?)
            .build())
    }

    async fn transact(
        &self,
        team: &str,
        marker: &str,
        month: &str,
        field: &str,
        n: u64,
        limit: Option<u64>,
    ) -> Result<Taken, String> {
        use aws_sdk_dynamodb::operation::transact_write_items::TransactWriteItemsError;
        let put = Put::builder()
            .table_name(&self.analytics_table)
            .item(
                "team_id",
                AttributeValue::S(crate::team_counts::marker_pk(team)),
            )
            .item("period", AttributeValue::S(marker.to_string()))
            .item(
                "counted_at",
                AttributeValue::S(chrono::Utc::now().to_rfc3339()),
            )
            .condition_expression("attribute_not_exists(team_id)")
            .build()
            .map_err(|e| e.to_string())?;
        let mut tx = self
            .dynamo
            .transact_write_items()
            .transact_items(TransactWriteItem::builder().put(put).build())
            .transact_items(self.add(
                &self.analytics_table,
                [("team_id", team.to_string()), ("period", month.to_string())],
                field,
                n,
                limit,
            )?);
        // At most 98 more items fit in one transaction.
        for a in self.accounts(team).await.into_iter().take(90) {
            tx = tx.transact_items(self.add(
                &self.billing_table,
                [("pk", account_pk(a)), ("sk", account_usage_sk(month))],
                field,
                n,
                limit,
            )?);
        }
        match tx.send().await {
            Ok(_) => Ok(Taken::Counted),
            Err(e) => {
                if let Some(TransactWriteItemsError::TransactionCanceledException(c)) =
                    e.as_service_error()
                {
                    let reasons: Vec<Option<&str>> =
                        c.cancellation_reasons().iter().map(|r| r.code()).collect();
                    if let Some(t) = read_cancel(&reasons) {
                        return Ok(t);
                    }
                }
                Err(aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())
            }
        }
    }

    /// Adds a finished sandbox build's seconds, once per build id.
    pub async fn add_build_seconds(
        &self,
        team: &str,
        build_id: &str,
        secs: u64,
    ) -> Result<(), String> {
        if secs == 0 || build_id.is_empty() {
            return Ok(());
        }
        let month = chrono::Utc::now().format("%Y-%m").to_string();
        let marker = build_marker(&month, build_id);
        self.transact(team, &marker, &month, BUILD_SECONDS_FIELD, secs, None)
            .await
            .map(|_| ())
    }
}

static INSTALLED: std::sync::OnceLock<std::sync::Arc<DynamoPlanCounter>> =
    std::sync::OnceLock::new();

/// Installs the gate counter at start (hosted only; nothing on a self-hosted
/// install): `billing::set_counter`, and the build meter.
pub fn install(dynamo: aws_sdk_dynamodb::Client, analytics_table: &str) {
    if super::self_hosted() {
        return;
    }
    let Some(rt) = super::runtime() else {
        return;
    };
    let billing_table = std::env::var("BILLING_TABLE_NAME").unwrap_or_default();
    let c = std::sync::Arc::new(DynamoPlanCounter::new(
        dynamo,
        analytics_table,
        &billing_table,
        rt.table.clone(),
    ));
    let _ = INSTALLED.set(c.clone());
    super::set_counter(c);
}

tokio::task_local! {
    static BUILD_TEAM: String;
}

/// Runs `fut` with the sandbox builds inside it metered for `team`.
pub async fn metered<F: std::future::Future>(team: Option<String>, fut: F) -> F::Output {
    match team {
        Some(t) if !t.is_empty() => BUILD_TEAM.scope(t, fut).await,
        _ => fut.await,
    }
}

/// A finished sandbox build's seconds, for the team whose work ran it
/// ([`metered`]). Hosted only; never fails the build.
pub async fn count_build(build_id: &str, started: Option<i64>, ended: Option<i64>) {
    let Some(c) = INSTALLED.get() else {
        return;
    };
    let Ok(team) = BUILD_TEAM.try_with(|t| t.clone()) else {
        return;
    };
    let secs = match (started, ended) {
        (Some(a), Some(b)) if b > a => (b - a) as u64,
        _ => return,
    };
    // Off the build's path: the count runs on its own, within HOT_PATH.
    let (c, build_id) = (c.clone(), build_id.to_string());
    tokio::spawn(async move {
        let r = super::gate::bounded(
            "build count",
            Ok(()),
            c.add_build_seconds(&team, &build_id, secs),
        )
        .await;
        if let Err(e) = r {
            tracing::warn!(team_id = %team, build_id, error = %e, "build minutes not counted");
        }
    });
}

/// A build's once-only marker in `COUNTED#<team>`.
pub fn build_marker(month: &str, build_id: &str) -> String {
    format!("PLANBUILD#{month}#{build_id}")
}

#[async_trait::async_trait]
impl PlanCounter for DynamoPlanCounter {
    async fn take(
        &self,
        team: &str,
        kind: CountKind,
        marker: &str,
        limit: Option<u64>,
    ) -> Result<Taken, String> {
        let Some(month) = month_of_marker(marker) else {
            return Err(format!("not a gate marker: {marker}"));
        };
        self.transact(team, marker, month, field_of(kind), 1, limit)
            .await
    }
}

/// The same transaction in memory (tests): markers, team items and account
/// items, all or nothing.
#[derive(Default)]
pub struct MemoryPlanCounter {
    markers: Mutex<HashSet<(String, String)>>,
    /// (`team` or `GHACCT#<id>`, month, field) to its count.
    counts: Mutex<HashMap<(String, String, String), u64>>,
    accounts: Mutex<HashMap<String, Vec<u64>>>,
    fail: std::sync::atomic::AtomicBool,
    pub takes: std::sync::atomic::AtomicUsize,
}

impl MemoryPlanCounter {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn link(&self, team: &str, account: u64) {
        self.accounts
            .lock()
            .unwrap()
            .entry(team.into())
            .or_default()
            .push(account);
    }
    pub fn unlink(&self, team: &str) {
        self.accounts.lock().unwrap().remove(team);
    }
    pub fn count(&self, owner: &str, month: &str, field: &str) -> u64 {
        self.counts
            .lock()
            .unwrap()
            .get(&(owner.into(), month.into(), field.into()))
            .copied()
            .unwrap_or(0)
    }
    pub fn set(&self, owner: &str, month: &str, field: &str, n: u64) {
        self.counts
            .lock()
            .unwrap()
            .insert((owner.into(), month.into(), field.into()), n);
    }
    /// Makes every take fail (a DynamoDB error).
    pub fn fail(&self) {
        self.fail.store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

#[async_trait::async_trait]
impl PlanCounter for MemoryPlanCounter {
    async fn take(
        &self,
        team: &str,
        kind: CountKind,
        marker: &str,
        limit: Option<u64>,
    ) -> Result<Taken, String> {
        self.takes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self.fail.load(std::sync::atomic::Ordering::SeqCst) {
            return Err("injected DynamoDB error".into());
        }
        let month = month_of_marker(marker).ok_or("not a gate marker")?;
        let field = field_of(kind);
        let mut markers = self.markers.lock().unwrap();
        if markers.contains(&(team.to_string(), marker.to_string())) {
            return Ok(Taken::AlreadyCounted);
        }
        let owners: Vec<String> = std::iter::once(team.to_string())
            .chain(
                self.accounts
                    .lock()
                    .unwrap()
                    .get(team)
                    .cloned()
                    .unwrap_or_default()
                    .into_iter()
                    .map(account_pk),
            )
            .collect();
        let mut counts = self.counts.lock().unwrap();
        if let Some(l) = limit {
            let over = owners.iter().any(|o| {
                counts
                    .get(&(o.clone(), month.to_string(), field.to_string()))
                    .copied()
                    .unwrap_or(0)
                    >= l
            });
            if over {
                return Ok(Taken::AtLimit);
            }
        }
        markers.insert((team.to_string(), marker.to_string()));
        for o in owners {
            *counts
                .entry((o, month.to_string(), field.to_string()))
                .or_default() += 1;
        }
        Ok(Taken::Counted)
    }
}

/// The meter reads what the gate counted (tests: meter equals gate).
#[async_trait::async_trait]
impl super::usage::UsageReader for MemoryPlanCounter {
    async fn month_item(&self, team: &str, month: &str) -> Result<HashMap<String, u64>, String> {
        Ok([RUNS_FIELD, REVIEWS_FIELD, BUILD_SECONDS_FIELD]
            .iter()
            .map(|f| (f.to_string(), self.count(team, month, f)))
            .filter(|(_, n)| *n > 0)
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::billing::entitlements::{review_marker, run_marker};
    use crate::billing::store::Memory;

    #[test]
    fn markers_name_their_month() {
        assert_eq!(
            month_of_marker(&run_marker("2026-12", "r1")),
            Some("2026-12")
        );
        assert_eq!(
            month_of_marker(&review_marker("2027-01", "Acme/Web", 7)),
            Some("2027-01")
        );
        assert_eq!(
            month_of_marker(&build_marker("2026-12", "b:1")),
            Some("2026-12")
        );
        assert_eq!(month_of_marker("RUN#r1"), None);
        assert_eq!(month_of_marker("PLANRUN#soon#r1"), None);
    }

    #[test]
    fn a_cancelled_transaction_is_read_by_its_first_reason() {
        let ok: Option<&str> = Some("None");
        let cc = Some("ConditionalCheckFailed");
        assert_eq!(read_cancel(&[cc, ok, ok]), Some(Taken::AlreadyCounted));
        assert_eq!(read_cancel(&[ok, cc]), Some(Taken::AtLimit));
        assert_eq!(read_cancel(&[ok, ok, cc]), Some(Taken::AtLimit));
        assert_eq!(read_cancel(&[ok, Some("ThrottlingError")]), None);
        assert_eq!(read_cancel(&[]), None);
    }

    #[tokio::test]
    async fn account_links_go_both_ways_once() {
        let t = Memory::new();
        link_account(&t, "TEAM#a", 42).await.unwrap();
        link_account(&t, "TEAM#a", 42).await.unwrap();
        link_account(&t, "TEAM#b", 42).await.unwrap();
        link_account(&t, "TEAM#a", 0).await.unwrap();
        assert_eq!(linked_accounts(&t, "TEAM#a").await.unwrap(), vec![42]);
        let mut teams = teams_of_account(&t, 42).await.unwrap();
        teams.sort();
        assert_eq!(teams, vec!["TEAM#a", "TEAM#b"]);
    }

    #[tokio::test]
    async fn the_memory_counter_keeps_the_gate_rules() {
        let c = MemoryPlanCounter::new();
        c.link("TEAM#a", 7);
        let m = |i: u32| run_marker("2026-12", &format!("r{i}"));
        for i in 0..3 {
            assert_eq!(
                c.take("TEAM#a", CountKind::Run, &m(i), Some(3)).await,
                Ok(Taken::Counted)
            );
        }
        assert_eq!(
            c.take("TEAM#a", CountKind::Run, &m(3), Some(3)).await,
            Ok(Taken::AtLimit)
        );
        assert_eq!(
            c.take("TEAM#a", CountKind::Run, &m(0), Some(3)).await,
            Ok(Taken::AlreadyCounted)
        );
        assert_eq!(c.count("TEAM#a", "2026-12", RUNS_FIELD), 3);
        assert_eq!(c.count(&account_pk(7), "2026-12", RUNS_FIELD), 3);
        // A fresh team on the same account starts at the account's count.
        c.link("TEAM#b", 7);
        assert_eq!(
            c.take("TEAM#b", CountKind::Run, &m(9), Some(3)).await,
            Ok(Taken::AtLimit)
        );
        // Unlimited still counts.
        assert_eq!(
            c.take("TEAM#b", CountKind::Run, &m(9), None).await,
            Ok(Taken::Counted)
        );
    }
}
