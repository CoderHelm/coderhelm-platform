//! Who a ticket run is for: THE one step every new run of a ticket passes
//! before its record is written (the worker's `orchestrate_ticket`), and
//! that a person's start in the gateway takes first so it can answer them.
//!
//! In order, the first that answers:
//! 1. what the tracker says now (Jira's assignee through the team's Jira
//!    app, a GitHub issue's assignees), read by the caller (a webhook that
//!    carries the issue, or [`jira_now`]);
//! 2. what the message carried from the run it follows (its record);
//! 3. the newest earlier run of the ticket that kept who it was for;
//! 4. nobody, said so on the run page (`plan_reason = no_assignee`).
//!
//! The answer is kept on the message ([`Settled`] in
//! `TicketMessage::route_from`) and serialized: a continuation, a send
//! after a model error, a wait for GitHub or any re-queue of the same
//! message keeps its placement and is never settled again. A person who
//! starts their own ticket by hand (`TicketMessage::started_by`) chose
//! their Mac.

use std::collections::HashMap;
use std::time::Duration;

use aws_sdk_dynamodb::types::AttributeValue;
use aws_sdk_dynamodb::Client;
use serde::{Deserialize, Serialize};

use crate::mcp_remote::http::{Http, HttpRequest, Limit};
use crate::messages::{TicketMessage, TicketSource};

/// How long a start waits for the tracker to say who the ticket is for
/// before it goes on from CoderHelm's records.
pub const WAIT: Duration = Duration::from_secs(4);

/// How a run's assignee was settled.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Settled {
    /// The tracker said, when the run started.
    Tracker,
    /// The run it follows, as its record kept it.
    Record,
    /// The newest earlier run of the ticket that kept it.
    EarlierRun,
    /// Nobody: the tracker says nobody, or nothing could tell.
    Nobody,
}

impl Settled {
    pub fn as_str(self) -> &'static str {
        match self {
            Settled::Tracker => "tracker",
            Settled::Record => "record",
            Settled::EarlierRun => "earlier_run",
            Settled::Nobody => "nobody",
        }
    }
}

/// The run record's field for [`Settled`].
pub const FIELD_ROUTE_FROM: &str = "route_from";

/// What the tracker says now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Now {
    /// The Jira account the issue is assigned to (empty: nobody).
    Jira(String),
    /// The member a GitHub issue is assigned to, already matched by login
    /// (`None`: nobody who is a member).
    Github(Option<String>),
    /// Not read (a run CoderHelm started itself, or the tracker didn't
    /// answer in time).
    Unread,
}

/// The tables and transport the step reads.
pub struct Lookup<'a> {
    pub dynamo: &'a Client,
    pub runs: &'a str,
    pub settings: &'a str,
    pub users: &'a str,
    pub jira_config: &'a str,
    pub http: &'a dyn Http,
}

impl Lookup<'_> {
    fn reader(&self) -> crate::identity::Reader<'_> {
        crate::identity::Reader {
            dynamo: self.dynamo,
            settings: self.settings,
            users: self.users,
        }
    }
}

/// A run that needs settling: a new run of a ticket nobody settled yet.
pub fn needs_settling(m: &TicketMessage) -> bool {
    m.route_from.is_none()
}

/// THE step: settles `m`'s assignee from `now`, then what it carried, then
/// the ticket's earlier runs, then nobody; a person's own start is their
/// Mac. A message already settled is left as it is.
pub async fn settle(l: &Lookup<'_>, m: &mut TicketMessage, now: Now) -> Settled {
    if let Some(s) = m.route_from {
        return s;
    }
    let tracker =
        matches!(m.source, TicketSource::Jira | TicketSource::Github) && m.voyage_item.is_none();
    let settled = match now {
        Now::Jira(account) => {
            let account = account.trim().to_string();
            // A one-off route to the person it was assigned to before is not
            // this assignee's choice.
            if m.assignee_account.as_deref().unwrap_or("") != account {
                drop_mac_choice(m);
            }
            m.assignee_id = None;
            m.assignee_link = None;
            m.assignee_account = Some(account.clone()).filter(|a| !a.is_empty());
            if account.is_empty() {
                Settled::Nobody
            } else {
                resolve_account(l, m, &account).await;
                Settled::Tracker
            }
        }
        Now::Github(member) => {
            if m.assignee_id != member {
                drop_mac_choice(m);
            }
            m.assignee_link = None;
            m.assignee_account = None;
            m.assignee_id = member;
            if m.assignee_id.is_some() {
                Settled::Tracker
            } else {
                Settled::Nobody
            }
        }
        Now::Unread if carries(m) => {
            if m.assignee_id.is_none() && m.assignee_link.is_none() {
                let account = m.assignee_account.clone().unwrap_or_default();
                resolve_account(l, m, &account).await;
            }
            Settled::Record
        }
        Now::Unread if tracker => match earlier(l, &m.team_id, &m.ticket_id).await {
            Some((member, account)) => {
                m.assignee_account = Some(account.clone()).filter(|a| !a.is_empty());
                if member.is_empty() {
                    resolve_account(l, m, &account).await;
                } else {
                    m.assignee_id = Some(member);
                }
                Settled::EarlierRun
            }
            None => Settled::Nobody,
        },
        Now::Unread => {
            if m.assignee_id.is_some() {
                Settled::Record
            } else {
                Settled::Nobody
            }
        }
    };
    own_start(m);
    m.route_from = Some(settled);
    settled
}

fn carries(m: &TicketMessage) -> bool {
    let some = |v: &Option<String>| v.as_deref().is_some_and(|s| !s.trim().is_empty());
    some(&m.assignee_id) || some(&m.assignee_link) || some(&m.assignee_account)
}

fn drop_mac_choice(m: &mut TicketMessage) {
    if matches!(
        m.route_override.as_deref(),
        Some("local" | "wait_for_machine")
    ) {
        m.route_override = None;
    }
    if m.plan_on.as_deref() == Some("mac") {
        m.plan_on = None;
    }
}

async fn resolve_account(l: &Lookup<'_>, m: &mut TicketMessage, account: &str) {
    if account.trim().is_empty() {
        return;
    }
    let standing = crate::identity::assignee_of_account(&l.reader(), &m.team_id, account).await;
    m.assignee_id = standing.member().map(str::to_string);
    m.assignee_link = standing.problem().map(str::to_string);
}

/// A person starting a ticket assigned to them, by hand, chose to run it on
/// their own Mac: the run's one-off route is `local`, as Give with "Run on
/// my machine" is. Any choice already made (the cloud, one machine, a give)
/// stands; someone else's start never does this.
pub fn own_start(m: &mut TicketMessage) {
    let by = m.started_by.as_deref().map(str::trim).unwrap_or("");
    if !by.is_empty() && m.route_override.is_none() && m.assignee_id.as_deref() == Some(by) {
        m.route_override = Some("local".into());
    }
}

/// The Jira account `key` is assigned to now (`Some("")`: nobody), through
/// the team's Jira app lookup. `None` when the app isn't set up, doesn't
/// answer within [`WAIT`], or is too old to say.
pub async fn jira_now(l: &Lookup<'_>, team: &str, key: &str) -> Option<String> {
    tokio::time::timeout(WAIT, jira_read(l, team, key))
        .await
        .ok()
        .flatten()
}

async fn jira_read(l: &Lookup<'_>, team: &str, key: &str) -> Option<String> {
    assignee_of_issue(&jira_issue(l, team, key).await?)
}

/// The Jira issue `key` as the team's Jira app sees it now (`assignee_id`,
/// `status_category`), read as [`jira_now`] reads it.
pub async fn jira_issue_now(l: &Lookup<'_>, team: &str, key: &str) -> Option<serde_json::Value> {
    tokio::time::timeout(WAIT, jira_issue(l, team, key))
        .await
        .ok()
        .flatten()
}

async fn jira_issue(l: &Lookup<'_>, team: &str, key: &str) -> Option<serde_json::Value> {
    let item = l
        .dynamo
        .get_item()
        .table_name(l.jira_config)
        .key("pk", AttributeValue::S(team.to_string()))
        .key(
            "sk",
            AttributeValue::S(crate::live::jira_app::JIRA_CONFIG_SK.to_string()),
        )
        .send()
        .await
        .ok()?
        .item;
    let crate::jira_connection::TicketReads::Ready {
        issues_url, secret, ..
    } = crate::jira_connection::Connection::from_config(item.as_ref(), false).ticket_reads()
    else {
        return None;
    };
    let body = serde_json::json!({ "forge_secret": secret, "keys": [key] });
    let r = l
        .http
        .send(HttpRequest::json(&issues_url, &body, Limit::Metadata))
        .await
        .ok()?;
    if r.status != 200 {
        return None;
    }
    let v = r.json()?;
    v["issues"]
        .as_array()?
        .iter()
        .find(|i| i["key"].as_str() == Some(key))
        .cloned()
}

/// The account an issue from the Jira app's lookup is assigned to
/// (`Some("")`: nobody); `None` for an app too old to say.
pub fn assignee_of_issue(issue: &serde_json::Value) -> Option<String> {
    match issue.get("assignee_id")? {
        serde_json::Value::Null => Some(String::new()),
        v => Some(v.as_str()?.trim().to_string()),
    }
}

/// The member a GitHub login belongs to: the first of `logins` (CoderHelm
/// itself aside) that a member linked. `Err` when the members couldn't be
/// read.
pub async fn member_of_logins(
    l: &Lookup<'_>,
    team: &str,
    logins: &[String],
) -> Result<Option<String>, String> {
    let logins: Vec<&String> = logins
        .iter()
        .filter(|g| !super::route::coderhelm_assignee(g))
        .collect();
    if logins.is_empty() {
        return Ok(None);
    }
    let mut start = None;
    let mut people: Vec<(String, String)> = Vec::new();
    loop {
        let r = l
            .dynamo
            .query()
            .table_name(l.users)
            .key_condition_expression("pk = :p AND begins_with(sk, :u)")
            .expression_attribute_values(":p", AttributeValue::S(team.to_string()))
            .expression_attribute_values(":u", AttributeValue::S("USER#".into()))
            .set_exclusive_start_key(start.take())
            .send()
            .await
            .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())?;
        for i in r.items() {
            let g = |k: &str| i.get(k).and_then(|v| v.as_s().ok()).cloned();
            if g("status").as_deref() == Some("invited") {
                continue;
            }
            if let (Some(id), Some(login)) = (g("sk"), g("github_login")) {
                if !login.is_empty() {
                    people.push((id, login));
                }
            }
        }
        match r.last_evaluated_key() {
            Some(k) if !k.is_empty() => start = Some(k.clone()),
            _ => break,
        }
    }
    Ok(logins.iter().find_map(|l| {
        people
            .iter()
            .find(|(_, login)| login.eq_ignore_ascii_case(l))
            .map(|(id, _)| id.clone())
    }))
}

/// The newest run of `ticket` whose record kept who it was for:
/// `(member, Jira account)`, either possibly empty but not both.
pub async fn earlier(l: &Lookup<'_>, team: &str, ticket: &str) -> Option<(String, String)> {
    use super::route::{FIELD_ASSIGNEE, FIELD_ASSIGNEE_ACCOUNT};
    if ticket.trim().is_empty() {
        return None;
    }
    let mut runs = crate::log_findings::runs_for_ticket(l.dynamo, l.runs, team, ticket)
        .await
        .ok()?;
    runs.sort_by(|a, b| b.run_id.cmp(&a.run_id));
    for r in runs.iter().take(10) {
        let Ok(out) = l
            .dynamo
            .get_item()
            .table_name(l.runs)
            .key("team_id", AttributeValue::S(team.to_string()))
            .key("run_id", AttributeValue::S(r.run_id.clone()))
            .send()
            .await
        else {
            continue;
        };
        let Some(i) = out.item() else { continue };
        if let Some(found) = kept_route(i, FIELD_ASSIGNEE, FIELD_ASSIGNEE_ACCOUNT) {
            return Some(found);
        }
    }
    None
}

fn kept_route(
    i: &HashMap<String, AttributeValue>,
    assignee: &str,
    account: &str,
) -> Option<(String, String)> {
    let g = |k: &str| {
        i.get(k)
            .and_then(|v| v.as_s().ok())
            .map(|v| v.trim().to_string())
            .unwrap_or_default()
    };
    let member = Some(g(assignee))
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| g("assignee_id"));
    let account = g(account);
    (!member.is_empty() || !account.is_empty()).then_some((member, account))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn the_jira_apps_answer_says_who_or_nobody_or_nothing() {
        assert_eq!(
            assignee_of_issue(&json!({"key": "SHOP-1", "assignee_id": "712020:a"})),
            Some("712020:a".into())
        );
        assert_eq!(
            assignee_of_issue(&json!({"key": "SHOP-1", "assignee_id": null})),
            Some(String::new())
        );
        assert_eq!(assignee_of_issue(&json!({"key": "SHOP-1"})), None);
    }

    #[test]
    fn the_assignees_own_start_is_their_mac_and_nobody_elses_is() {
        let dana = "USER#dana";
        let t = |assignee: Option<&str>, by: Option<&str>, route: Option<&str>| TicketMessage {
            assignee_id: assignee.map(str::to_string),
            started_by: by.map(str::to_string),
            route_override: route.map(str::to_string),
            ..Default::default()
        };
        let mut m = t(Some(dana), Some(dana), None);
        own_start(&mut m);
        assert_eq!(m.route_override.as_deref(), Some("local"));
        let mut m = t(Some(dana), Some("USER#sam"), None);
        own_start(&mut m);
        assert_eq!(m.route_override, None);
        let mut m = t(Some(dana), None, None);
        own_start(&mut m);
        assert_eq!(m.route_override, None);
        let mut m = t(Some(dana), Some(dana), Some("cloud"));
        own_start(&mut m);
        assert_eq!(m.route_override.as_deref(), Some("cloud"));
    }

    #[test]
    fn a_kept_route_is_the_member_or_the_account() {
        let item = |pairs: &[(&str, &str)]| -> HashMap<String, AttributeValue> {
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), AttributeValue::S(v.to_string())))
                .collect()
        };
        let (a, b) = ("route_assignee", "route_assignee_account");
        assert_eq!(kept_route(&item(&[]), a, b), None);
        assert_eq!(
            kept_route(&item(&[(a, "USER#dana")]), a, b),
            Some(("USER#dana".into(), String::new()))
        );
        assert_eq!(
            kept_route(&item(&[(b, "712020:a")]), a, b),
            Some((String::new(), "712020:a".into()))
        );
        // Runs from before the record kept the route: the hand-off's field.
        assert_eq!(
            kept_route(&item(&[("assignee_id", "USER#dana")]), a, b),
            Some(("USER#dana".into(), String::new()))
        );
    }

    #[test]
    fn a_settled_message_keeps_its_placement_through_the_wire() {
        let m = TicketMessage {
            assignee_id: Some("USER#dana".into()),
            route_from: Some(Settled::Tracker),
            ..Default::default()
        };
        let back: TicketMessage =
            serde_json::from_str(&serde_json::to_string(&m).unwrap()).unwrap();
        assert_eq!(back.route_from, Some(Settled::Tracker));
        assert!(!needs_settling(&back));
        assert!(needs_settling(&TicketMessage::default()));
    }
}
