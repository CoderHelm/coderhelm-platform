//! Task 2's side of a billing transition ([`super::compose::PlanSide`]):
//!
//! * wake the team's work that waits on the Free plan (a `plan_wake`
//!   message to the worker, which starts waiting runs and re-reviews skipped
//!   pull requests: `worker::passes::plan_wake`);
//! * on a downgrade, switch off the repositories over the Free limit
//!   (`paused_by: "plan"`, their settings kept), keeping the ones chosen or
//!   else the most recently used; on an upgrade, switch them back on;
//! * the support queue's plan chip (spec 18.1), written on the queue copy
//!   of each of the team's tickets;
//! * the team's audit entry (`billing.<action>`).
//!
//! Every method is idempotent: the outbox may run one twice.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use chrono::{DateTime, Datelike, Duration, Utc, Weekday};

use super::compose::PlanSide;
use super::effects::RepoId;
use super::types::{BillingRow, State};

/// Marks a repository switched off by the plan (not by a person).
pub const PAUSED_BY: &str = "paused_by";
pub const PAUSED_BY_PLAN: &str = "plan";

/// The worker message that wakes a team's plan waiters.
pub fn wake_body(team: &str) -> String {
    serde_json::json!({"type": "plan_wake", "team_id": team}).to_string()
}

/// The deployment's tables and queue.
pub struct DynamoPlanSide {
    pub dynamo: aws_sdk_dynamodb::Client,
    pub sqs: aws_sdk_sqs::Client,
    pub queue_url: String,
    pub repos_table: String,
    pub settings_table: String,
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn str_of<'a>(i: &'a HashMap<String, AttributeValue>, k: &str) -> &'a str {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .map(String::as_str)
        .unwrap_or("")
}

/// A repository as the downgrade reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepoUse {
    /// `owner/name`
    pub repo: RepoId,
    pub enabled: bool,
    pub paused_by_plan: bool,
    /// The latest of its last run, last review and last change (RFC 3339).
    pub last_used: String,
}

/// Which switched-on repositories a downgrade switches off: all but the
/// `keep` ones chosen in the cancel dialog, or (none chosen) all but the
/// `limit` used most recently.
pub fn repos_to_pause(repos: &[RepoUse], keep: &[RepoId], limit: usize) -> Vec<RepoId> {
    let on: Vec<&RepoUse> = repos.iter().filter(|r| r.enabled).collect();
    let chosen: Vec<&RepoId> = keep
        .iter()
        .filter(|k| on.iter().any(|r| r.repo.eq_ignore_ascii_case(k)))
        .take(limit)
        .collect();
    let kept: Vec<RepoId> = if chosen.is_empty() {
        let mut by_use = on.clone();
        by_use.sort_by(|a, b| b.last_used.cmp(&a.last_used).then(a.repo.cmp(&b.repo)));
        by_use
            .into_iter()
            .take(limit)
            .map(|r| r.repo.clone())
            .collect()
    } else {
        chosen.into_iter().cloned().collect()
    };
    on.into_iter()
        .filter(|r| !kept.iter().any(|k| k.eq_ignore_ascii_case(&r.repo)))
        .map(|r| r.repo.clone())
        .collect()
}

/// The billing table's item where the cancel dialog keeps the team's choice
/// (written by the billing API).
pub use super::routes::team::CANCEL_KEEP_SK;

/// The repositories the team chose to keep on in the cancel dialog (none
/// when it didn't choose, or the item can't be read). The billing API keeps
/// them by the repos table's key (`REPO#owner/name`); the result is
/// `owner/name`, as the downgrade compares.
pub async fn kept_at_cancel(table: &dyn super::store::Table, team: &str) -> Vec<RepoId> {
    table
        .get(team, CANCEL_KEEP_SK)
        .await
        .ok()
        .flatten()
        .and_then(|i| i.get("repos").and_then(|v| v.as_array()).cloned())
        .unwrap_or_default()
        .iter()
        .filter_map(|v| v.as_str())
        .map(|r| {
            r.trim()
                .strip_prefix("REPO#")
                .unwrap_or(r.trim())
                .to_string()
        })
        .filter(|r| !r.is_empty())
        .collect()
}

impl DynamoPlanSide {
    async fn repos(&self, team: &str) -> Result<Vec<RepoUse>, String> {
        let mut out = Vec::new();
        let mut start = None;
        loop {
            let page = self
                .dynamo
                .query()
                .table_name(&self.repos_table)
                .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
                .expression_attribute_values(":pk", s(team))
                .expression_attribute_values(":p", s("REPO#"))
                .set_exclusive_start_key(start)
                .send()
                .await
                .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())?;
            for i in page.items() {
                let repo = str_of(i, "sk").trim_start_matches("REPO#").to_string();
                let last_used = ["last_run_at", "last_review_at", "updated_at"]
                    .iter()
                    .map(|k| str_of(i, k))
                    .max()
                    .unwrap_or("")
                    .to_string();
                out.push(RepoUse {
                    repo,
                    enabled: i.get("enabled").and_then(|v| v.as_bool().ok()) == Some(&true),
                    paused_by_plan: str_of(i, PAUSED_BY) == PAUSED_BY_PLAN,
                    last_used,
                });
            }
            start = page.last_evaluated_key().cloned();
            if start.is_none() {
                break;
            }
        }
        Ok(out)
    }

    async fn free_repos(&self) -> usize {
        match super::runtime() {
            Some(rt) => super::entitlements::flags(&rt.table).await.free_repos as usize,
            None => super::BillingFlags::default().free_repos as usize,
        }
    }
}

#[async_trait::async_trait]
impl PlanSide for DynamoPlanSide {
    async fn wake_plan_waiters(&self, team: &str) -> Result<(), String> {
        super::entitlements::invalidate(team);
        self.sqs
            .send_message()
            .queue_url(&self.queue_url)
            .message_body(wake_body(team))
            .send()
            .await
            .map(|_| ())
            .map_err(|e| aws_sdk_sqs::error::DisplayErrorContext(&e).to_string())
    }

    async fn pause_repos(&self, team: &str, keep: Vec<RepoId>) -> Result<(), String> {
        // None passed (the reconciler's downgrade): the ones chosen in the
        // cancel dialog, when the team chose.
        let keep = if keep.is_empty() {
            match super::runtime() {
                Some(rt) => kept_at_cancel(rt.table.as_ref(), team).await,
                None => keep,
            }
        } else {
            keep
        };
        let repos = self.repos(team).await?;
        let off = repos_to_pause(&repos, &keep, self.free_repos().await);
        let now = Utc::now().to_rfc3339();
        for repo in &off {
            // Only while it is still on: a person's own switch stands.
            let r = self
                .dynamo
                .update_item()
                .table_name(&self.repos_table)
                .key("pk", s(team))
                .key("sk", s(&format!("REPO#{repo}")))
                .update_expression("SET enabled = :off, #pb = :plan, updated_at = :now")
                .condition_expression("enabled = :on")
                .expression_attribute_names("#pb", PAUSED_BY)
                .expression_attribute_values(":off", AttributeValue::Bool(false))
                .expression_attribute_values(":on", AttributeValue::Bool(true))
                .expression_attribute_values(":plan", s(PAUSED_BY_PLAN))
                .expression_attribute_values(":now", s(&now))
                .send()
                .await;
            if let Err(e) = r {
                if !crate::run_fail::is_condition_failed(&e) {
                    return Err(aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string());
                }
            }
        }
        tracing::info!(team_id = %team, paused = off.len(), "Repositories over the Free plan switched off");
        Ok(())
    }

    async fn resume_repos(&self, team: &str) -> Result<(), String> {
        let repos = self.repos(team).await?;
        let now = Utc::now().to_rfc3339();
        let mut on = 0;
        for r in repos.iter().filter(|r| r.paused_by_plan && !r.enabled) {
            let res = self
                .dynamo
                .update_item()
                .table_name(&self.repos_table)
                .key("pk", s(team))
                .key("sk", s(&format!("REPO#{}", r.repo)))
                .update_expression("SET enabled = :on, updated_at = :now REMOVE #pb")
                .condition_expression("#pb = :plan")
                .expression_attribute_names("#pb", PAUSED_BY)
                .expression_attribute_values(":on", AttributeValue::Bool(true))
                .expression_attribute_values(":plan", s(PAUSED_BY_PLAN))
                .expression_attribute_values(":now", s(&now))
                .send()
                .await;
            match res {
                Ok(_) => on += 1,
                Err(e) if crate::run_fail::is_condition_failed(&e) => {}
                Err(e) => return Err(aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string()),
            }
        }
        tracing::info!(team_id = %team, resumed = on, "Repositories the plan switched off are on again");
        Ok(())
    }

    async fn refresh_support_queue(&self, team: &str) -> Result<(), String> {
        let Some(plan) = support_plan(team).await else {
            return Ok(());
        };
        let tickets = self
            .dynamo
            .query()
            .table_name(&self.settings_table)
            .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
            .expression_attribute_values(":pk", s(team))
            .expression_attribute_values(":p", s("SUPPORT#"))
            .projection_expression("sk")
            .send()
            .await
            .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())?;
        for t in tickets.items() {
            let id = str_of(t, "sk").trim_start_matches("SUPPORT#");
            if id.is_empty() {
                continue;
            }
            let r = self
                .dynamo
                .update_item()
                .table_name(&self.settings_table)
                .key("pk", s(SUPPORT_QUEUE_PK))
                .key("sk", s(id))
                .update_expression("SET #plan = :plan, paid = :paid")
                .condition_expression("attribute_exists(sk)")
                .expression_attribute_names("#plan", "plan")
                .expression_attribute_values(":plan", s(plan.label))
                .expression_attribute_values(":paid", AttributeValue::Bool(plan.paid))
                .send()
                .await;
            if let Err(e) = r {
                if !crate::run_fail::is_condition_failed(&e) {
                    return Err(aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string());
                }
            }
        }
        Ok(())
    }

    async fn audit(&self, team: &str, action: &str, key: &str) -> Result<(), String> {
        let kv = crate::plugins::kv::Dynamo {
            client: self.dynamo.clone(),
            table: self.settings_table.clone(),
        };
        crate::plugins::audit::record(
            &kv,
            team,
            crate::plugins::audit::Event::new(
                "billing",
                crate::plugins::audit::ActorKind::System,
                &format!("billing.{action}"),
                "ok",
            )
            .detail(key.to_string()),
        )
        .await;
        Ok(())
    }
}

/// The support queue's partition (`gateway::routes::support`).
pub const SUPPORT_QUEUE_PK: &str = "SUPPORT_QUEUE";

/// A team's plan as support sees it (spec 18.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SupportPlan {
    /// "Team", "Team, annual", "Free", "Internal", "Past due", "Paused",
    /// "Disputed".
    pub label: &'static str,
    /// Paid teams (Team, internal) come first in the queue and get a reply
    /// within 1 business day.
    pub paid: bool,
}

/// The chip for a billing row (no row: Free).
pub fn plan_chip(row: Option<&BillingRow>) -> SupportPlan {
    let Some(r) = row else {
        return SupportPlan {
            label: "Free",
            paid: false,
        };
    };
    if r.internal {
        return SupportPlan {
            label: "Internal",
            paid: true,
        };
    }
    let annual = matches!(r.interval, Some(super::types::Interval::Year));
    match r.state {
        State::Internal => SupportPlan {
            label: "Internal",
            paid: true,
        },
        State::Active | State::Canceling if annual => SupportPlan {
            label: "Team, annual",
            paid: true,
        },
        State::Active | State::Canceling => SupportPlan {
            label: "Team",
            paid: true,
        },
        State::PastDue => SupportPlan {
            label: "Past due",
            paid: true,
        },
        State::Restricted => SupportPlan {
            label: "Paused",
            paid: false,
        },
        State::Disputed => SupportPlan {
            label: "Disputed",
            paid: false,
        },
        State::Free | State::CheckoutPending => SupportPlan {
            label: "Free",
            paid: false,
        },
    }
}

/// The team's chip on the hosted deployment; `None` elsewhere, or when
/// the row can't be read (the ticket is then shown as before).
pub async fn support_plan(team: &str) -> Option<SupportPlan> {
    if !super::gate::hosted() {
        return None;
    }
    let rt = super::runtime()?;
    let row = super::store::get_row(rt.table.as_ref(), team).await.ok()?;
    Some(plan_chip(row.as_ref()))
}

/// When a ticket opened at `opened` is due its first reply: 1 business day
/// for paid teams, 3 for the rest, Monday to Friday in US Eastern time
/// (spec 18.2). Returned in UTC.
pub fn reply_due(opened: DateTime<Utc>, paid: bool) -> DateTime<Utc> {
    let days = if paid { 1 } else { 3 };
    let east = opened.with_timezone(&chrono_tz::America::New_York);
    let mut t = east;
    // A ticket opened on a weekend counts from Monday morning.
    while matches!(t.weekday(), Weekday::Sat | Weekday::Sun) {
        t = (t + Duration::days(1))
            .date_naive()
            .and_hms_opt(9, 0, 0)
            .and_then(|n| n.and_local_timezone(chrono_tz::America::New_York).single())
            .unwrap_or(t + Duration::days(1));
    }
    let mut left = days;
    while left > 0 {
        t += Duration::days(1);
        if !matches!(t.weekday(), Weekday::Sat | Weekday::Sun) {
            left -= 1;
        }
    }
    t.with_timezone(&Utc)
}

/// The staff email subject for a new ticket (spec 18.2): the plan first.
pub fn ticket_subject(plan: Option<SupportPlan>, team: &str, subject: &str) -> String {
    match plan {
        Some(p) => format!("[{}] New ticket from {team}: {subject}", p.label),
        None => format!("[Support] {team}: {subject}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn r(repo: &str, enabled: bool, last: &str) -> RepoUse {
        RepoUse {
            repo: repo.into(),
            enabled,
            paused_by_plan: false,
            last_used: last.into(),
        }
    }

    #[test]
    fn a_downgrade_keeps_the_chosen_or_the_most_recent_two() {
        let repos = vec![
            r("acme/web", true, "2026-12-01T00:00:00Z"),
            r("acme/api", true, "2026-12-09T00:00:00Z"),
            r("acme/infra", true, "2026-12-05T00:00:00Z"),
            r("acme/old", false, "2026-12-10T00:00:00Z"),
        ];
        assert_eq!(repos_to_pause(&repos, &[], 2), vec!["acme/web"]);
        assert_eq!(
            repos_to_pause(&repos, &["Acme/Web".into(), "acme/infra".into()], 2),
            vec!["acme/api"]
        );
        // A chosen repository that isn't on falls back to the recent ones.
        assert_eq!(
            repos_to_pause(&repos, &["acme/old".into()], 2),
            vec!["acme/web"]
        );
        assert!(repos_to_pause(&repos[..2], &[], 2).is_empty());
    }

    #[tokio::test]
    async fn a_downgrade_keeps_what_the_cancel_dialog_chose() {
        use crate::billing::store::{Cond, Memory, Table};
        let t = Memory::new();
        assert!(
            kept_at_cancel(&t, "TEAM#a").await.is_empty(),
            "nothing chosen"
        );
        let item = serde_json::json!({
            "pk": "TEAM#a", "sk": CANCEL_KEEP_SK,
            "repos": ["REPO#acme/web", "REPO#acme/infra"], "relay_installs": []
        });
        t.put(item.as_object().cloned().unwrap(), Cond::Any)
            .await
            .unwrap();
        let keep = kept_at_cancel(&t, "TEAM#a").await;
        assert_eq!(keep, vec!["acme/web", "acme/infra"]);
        let repos = vec![
            r("acme/web", true, "2026-12-01T00:00:00Z"),
            r("acme/api", true, "2026-12-09T00:00:00Z"),
            r("acme/infra", true, "2026-12-05T00:00:00Z"),
        ];
        // The most recent (acme/api) goes off: the team chose the others.
        assert_eq!(repos_to_pause(&repos, &keep, 2), vec!["acme/api"]);
    }

    #[test]
    fn chips_follow_the_state() {
        let mut row = BillingRow::free("TEAM#a");
        assert_eq!(plan_chip(None).label, "Free");
        assert_eq!(plan_chip(Some(&row)).label, "Free");
        row.state = State::Active;
        assert_eq!(
            plan_chip(Some(&row)),
            SupportPlan {
                label: "Team",
                paid: true
            }
        );
        row.state = State::Restricted;
        assert_eq!(
            plan_chip(Some(&row)),
            SupportPlan {
                label: "Paused",
                paid: false
            }
        );
        row.state = State::PastDue;
        assert!(plan_chip(Some(&row)).paid);
        row.state = State::Disputed;
        assert_eq!(plan_chip(Some(&row)).label, "Disputed");
        row.internal = true;
        assert_eq!(
            plan_chip(Some(&row)),
            SupportPlan {
                label: "Internal",
                paid: true
            }
        );
    }

    fn t(s: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
    }

    #[test]
    fn replies_are_due_in_business_days_eastern() {
        // Thursday 10:00 ET.
        let thu = t("2026-12-10T15:00:00Z");
        assert_eq!(reply_due(thu, true), t("2026-12-11T15:00:00Z"));
        // Three business days skip the weekend.
        assert_eq!(reply_due(thu, false), t("2026-12-15T15:00:00Z"));
        // Friday evening ET: next business day is Monday.
        let fri = t("2026-12-11T23:00:00Z");
        assert_eq!(reply_due(fri, true), t("2026-12-14T23:00:00Z"));
        // Saturday: counted from Monday 09:00 ET.
        let sat = t("2026-12-12T15:00:00Z");
        assert_eq!(reply_due(sat, true), t("2026-12-15T14:00:00Z"));
    }

    #[test]
    fn the_staff_subject_leads_with_the_plan() {
        let p = Some(SupportPlan {
            label: "Team",
            paid: true,
        });
        assert_eq!(
            ticket_subject(p, "Acme", "Can't link Jira"),
            "[Team] New ticket from Acme: Can't link Jira"
        );
        assert_eq!(ticket_subject(None, "Acme", "Hi"), "[Support] Acme: Hi");
    }

    #[test]
    fn the_wake_message_is_the_workers() {
        let v: serde_json::Value = serde_json::from_str(&wake_body("TEAM#a")).unwrap();
        let m: crate::messages::WorkerMessage = serde_json::from_value(v).unwrap();
        assert!(
            matches!(m, crate::messages::WorkerMessage::PlanWake(ref w) if w.team_id == "TEAM#a")
        );
    }
}
