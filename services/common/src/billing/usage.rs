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

/// `month_usage(team)` with an explicit reader and clock.
pub async fn month_usage_with(
    reader: &dyn UsageReader,
    team: &str,
    now: DateTime<Utc>,
) -> Result<MonthUsage, String> {
    let item = reader.month_item(team, &month_of(now)).await?;
    Ok(from_item(&item, now))
}

/// This month's plan usage of `team`, from the gate fields only. Zero on a
/// self-hosted install or before billing is set up (nothing is read).
pub async fn month_usage(team: &str) -> MonthUsage {
    let now = Utc::now();
    let empty = from_item(&HashMap::new(), now);
    if super::self_hosted() {
        return empty;
    }
    let Some(rt) = super::runtime() else {
        return empty;
    };
    match month_usage_with(rt.usage.as_ref(), team, now).await {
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
