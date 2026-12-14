//! A team's plan usage this month (spec 7.3), read from the gate fields on
//! its `<month>` analytics item: exactly what the Free gate counts (13.2),
//! never `total_runs` or `prs_reviewed`. The month is the calendar month in
//! UTC; it resets on the 1st at 00:00 UTC.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use chrono::{DateTime, Datelike, TimeZone, Utc};
use serde::{Deserialize, Serialize};

/// Runs the gate let start this month (task 2 adds them).
pub const RUNS_FIELD: &str = "plan_runs_started";
/// Distinct pull requests a review started on this month.
pub const REVIEWS_FIELD: &str = "plan_reviews_started";
/// Sandbox build seconds this month.
pub const BUILD_SECONDS_FIELD: &str = "build_seconds";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct MonthUsage {
    pub runs: u64,
    pub reviews: u64,
    pub build_minutes: u64,
    /// `YYYY-MM`
    pub month: String,
    /// The next month's start, RFC 3339 UTC.
    pub resets_at: String,
}

pub fn month_of(now: DateTime<Utc>) -> String {
    now.format("%Y-%m").to_string()
}

/// The first instant of the month after `now`.
pub fn resets_at(now: DateTime<Utc>) -> DateTime<Utc> {
    let (y, m) = if now.month() == 12 {
        (now.year() + 1, 1)
    } else {
        (now.year(), now.month() + 1)
    };
    Utc.with_ymd_and_hms(y, m, 1, 0, 0, 0)
        .single()
        .unwrap_or(now)
}

/// Reads a team's analytics item for a month (`team_id`, `period`).
#[async_trait::async_trait]
pub trait UsageReader: Send + Sync {
    async fn month_item(&self, team: &str, month: &str) -> Result<HashMap<String, u64>, String>;
}

pub struct DynamoUsage {
    pub client: aws_sdk_dynamodb::Client,
    pub table: String,
}

#[async_trait::async_trait]
impl UsageReader for DynamoUsage {
    async fn month_item(&self, team: &str, month: &str) -> Result<HashMap<String, u64>, String> {
        let r = self
            .client
            .get_item()
            .table_name(&self.table)
            .key("team_id", AttributeValue::S(team.into()))
            .key("period", AttributeValue::S(month.into()))
            .projection_expression("#r, #v, #b")
            .expression_attribute_names("#r", RUNS_FIELD)
            .expression_attribute_names("#v", REVIEWS_FIELD)
            .expression_attribute_names("#b", BUILD_SECONDS_FIELD)
            .send()
            .await
            .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())?;
        Ok(r.item()
            .map(|i| {
                i.iter()
                    .filter_map(|(k, v)| Some((k.clone(), v.as_n().ok()?.parse().ok()?)))
                    .collect()
            })
            .unwrap_or_default())
    }
}

/// Usage in memory (tests).
#[derive(Default)]
pub struct MemoryUsage {
    pub items: std::sync::Mutex<HashMap<(String, String), HashMap<String, u64>>>,
}

impl MemoryUsage {
    pub fn set(&self, team: &str, month: &str, field: &str, n: u64) {
        self.items
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry((team.into(), month.into()))
            .or_default()
            .insert(field.into(), n);
    }
}

#[async_trait::async_trait]
impl UsageReader for MemoryUsage {
    async fn month_item(&self, team: &str, month: &str) -> Result<HashMap<String, u64>, String> {
        Ok(self
            .items
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(team.to_string(), month.to_string()))
            .cloned()
            .unwrap_or_default())
    }
}

/// The usage from one analytics item.
pub fn from_item(item: &HashMap<String, u64>, now: DateTime<Utc>) -> MonthUsage {
    let secs = item.get(BUILD_SECONDS_FIELD).copied().unwrap_or(0);
    MonthUsage {
        runs: item.get(RUNS_FIELD).copied().unwrap_or(0),
        reviews: item.get(REVIEWS_FIELD).copied().unwrap_or(0),
        // A started minute counts: 61 seconds is 2 minutes of the cap.
        build_minutes: secs.div_ceil(60),
        month: month_of(now),
        resets_at: resets_at(now).to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
    }
}

/// Field by field, the larger of two analytics-style items.
pub fn max_item(mut a: HashMap<String, u64>, b: &HashMap<String, u64>) -> HashMap<String, u64> {
    for (k, v) in b {
        let e = a.entry(k.clone()).or_insert(0);
        *e = (*e).max(*v);
    }
    a
}

/// The gate fields of each GitHub account linked to `team`
/// (`GHACCT#<id>` / `USAGE#<month>` in the billing table, which the gate's
/// transaction adds to with the team's own), field by field the largest.
pub async fn accounts_item(
    table: &dyn super::store::Table,
    team: &str,
    month: &str,
) -> Result<HashMap<String, u64>, String> {
    let mut out = HashMap::new();
    for a in super::counter::linked_accounts(table, team).await? {
        let item = table
            .get(
                &super::counter::account_pk(a),
                &super::counter::account_usage_sk(month),
            )
            .await
            .map_err(|e| e.to_string())?
            .unwrap_or_default();
        let fields: HashMap<String, u64> = [RUNS_FIELD, REVIEWS_FIELD, BUILD_SECONDS_FIELD]
            .iter()
            .filter_map(|f| Some((f.to_string(), item.get(*f)?.as_u64()?)))
            .collect();
        out = max_item(out, &fields);
    }
    Ok(out)
}

/// A Free team's usage for its limits (7.3): the larger of the team's own
/// count and each linked GitHub account's, so a fresh team on the same
/// account, or a reinstall, doesn't start the month again. The account
/// reads are bounded and fail open (the team's own count stands).
pub async fn month_usage_free_with(
    reader: &dyn UsageReader,
    table: &dyn super::store::Table,
    team: &str,
    now: DateTime<Utc>,
) -> Result<MonthUsage, String> {
    let month = month_of(now);
    let own = reader.month_item(team, &month).await?;
    let accounts = super::gate::bounded(
        "account usage",
        Err("timed out".to_string()),
        accounts_item(table, team, &month),
    )
    .await;
    let item = match accounts {
        Ok(a) => max_item(own, &a),
        Err(e) => {
            tracing::warn!(metric = "billing.usage.read_error", team_id = %team, error = %e, "GitHub account usage not read; the team's own counts");
            own
        }
    };
    Ok(from_item(&item, now))
}

/// `month_usage(team)` with an explicit reader and clock.
pub async fn month_usage_with(
    reader: &dyn UsageReader,
    team: &str,
    now: DateTime<Utc>,
) -> Result<MonthUsage, String> {
    let item = reader.month_item(team, &month_of(now)).await?;
    Ok(from_item(&item, now))
}

/// This month's plan usage of `team`, from the gate fields only: on the
/// Free plan, the larger of the team's and its linked GitHub accounts'
/// counts (what the Free gate holds it to). Zero on a self-hosted install
/// or before billing is set up (nothing is read).
pub async fn month_usage(team: &str) -> MonthUsage {
    let now = Utc::now();
    let empty = from_item(&HashMap::new(), now);
    if super::self_hosted() {
        return empty;
    }
    let Some(rt) = super::runtime() else {
        return empty;
    };
    let free = match super::store::get_row(rt.table.as_ref(), team).await {
        Ok(Some(r)) => r.state.plan() == super::Plan::Free && !r.internal,
        Ok(None) => true,
        Err(_) => false,
    };
    let read = if free {
        month_usage_free_with(rt.usage.as_ref(), rt.table.as_ref(), team, now).await
    } else {
        month_usage_with(rt.usage.as_ref(), team, now).await
    };
    match read {
        Ok(u) => u,
        Err(e) => {
            tracing::warn!(metric = "billing.usage.read_error", error = %e, "plan usage not read");
            empty
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(s: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
    }

    #[test]
    fn the_month_turns_at_midnight_utc() {
        assert_eq!(month_of(t("2026-12-31T23:59:59Z")), "2026-12");
        assert_eq!(month_of(t("2027-01-01T00:00:00Z")), "2027-01");
        assert_eq!(
            resets_at(t("2026-12-31T23:59:59Z")),
            t("2027-01-01T00:00:00Z")
        );
        assert_eq!(
            resets_at(t("2026-02-10T08:00:00Z")),
            t("2026-03-01T00:00:00Z")
        );
        // Another zone's evening is already the next UTC month.
        assert_eq!(month_of(t("2026-12-31T19:00:00-05:00")), "2027-01");
    }

    #[tokio::test]
    async fn a_free_team_reads_the_larger_of_its_own_and_its_accounts_counts() {
        use crate::billing::counter::{account_pk, account_usage_sk, link_account};
        use crate::billing::store::{Cond, Memory, Table};
        let now = t("2026-12-11T10:00:00Z");
        let m = MemoryUsage::default();
        m.set("TEAM#fresh", "2026-12", RUNS_FIELD, 3);
        m.set("TEAM#fresh", "2026-12", REVIEWS_FIELD, 40);
        let table = Memory::new();
        // The team's GitHub account counted 25 runs this month under an
        // earlier team, and 10 reviews; another account 30 build minutes.
        link_account(&table, "TEAM#fresh", 77).await.unwrap();
        link_account(&table, "TEAM#fresh", 78).await.unwrap();
        let put = |pk: String, f: serde_json::Value| {
            let mut item = serde_json::json!({"pk": pk, "sk": account_usage_sk("2026-12")});
            item.as_object_mut()
                .unwrap()
                .extend(f.as_object().unwrap().clone());
            item.as_object().unwrap().clone()
        };
        table
            .put(
                put(
                    account_pk(77),
                    serde_json::json!({RUNS_FIELD: 25, REVIEWS_FIELD: 10}),
                ),
                Cond::Any,
            )
            .await
            .unwrap();
        table
            .put(
                put(
                    account_pk(78),
                    serde_json::json!({BUILD_SECONDS_FIELD: 1800}),
                ),
                Cond::Any,
            )
            .await
            .unwrap();
        // Last month's count on the account doesn't carry over.
        let mut old = put(account_pk(77), serde_json::json!({RUNS_FIELD: 99}));
        old.insert("sk".into(), account_usage_sk("2026-11").into());
        table.put(old, Cond::Any).await.unwrap();

        let u = month_usage_free_with(&m, &table, "TEAM#fresh", now)
            .await
            .unwrap();
        assert_eq!((u.runs, u.reviews, u.build_minutes), (25, 40, 30));
        // The team's own count alone is what an unlimited plan's meter reads.
        let own = month_usage_with(&m, "TEAM#fresh", now).await.unwrap();
        assert_eq!((own.runs, own.reviews, own.build_minutes), (3, 40, 0));
        // No linked account: the team's own count.
        let alone = month_usage_free_with(&m, &table, "TEAM#other", now)
            .await
            .unwrap();
        assert_eq!(alone.runs, 0);
    }

    #[tokio::test]
    async fn reads_the_gate_fields_only() {
        let m = MemoryUsage::default();
        m.set("TEAM#t1", "2026-12", RUNS_FIELD, 24);
        m.set("TEAM#t1", "2026-12", REVIEWS_FIELD, 100);
        m.set("TEAM#t1", "2026-12", BUILD_SECONDS_FIELD, 61);
        m.set("TEAM#t1", "2026-12", "total_runs", 999);
        m.set("TEAM#t1", "2026-11", RUNS_FIELD, 25);
        let u = month_usage_with(&m, "TEAM#t1", t("2026-12-11T10:00:00Z"))
            .await
            .unwrap();
        assert_eq!(
            u,
            MonthUsage {
                runs: 24,
                reviews: 100,
                build_minutes: 2,
                month: "2026-12".into(),
                resets_at: "2027-01-01T00:00:00Z".into(),
            }
        );
    }
}
