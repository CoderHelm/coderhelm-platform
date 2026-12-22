//! How a run was started and by whom, for the runs list and a run's page.
//!
//! Runs don't record "how they started" as one field: a run carries
//! `ticket_source` (`github`, `jira`, `alert` or `plugin`), a ticket id whose
//! prefix says which part of CoderHelm made it (`E2E-FIX-`, `LOG-`,
//! `ALERT-`, `SEC-`), who asked (`requester_*`, or the free-text `sender` on older
//! runs) and, for runs of a plan's task, `plan_id`. [`kind`] reads those
//! fields alone, so the runs list can filter on it while it scans; [`trigger`]
//! adds the words and the link, using a few records looked up once per page
//! ([`Lookups`]): the alert or log finding behind a ticket, Jira user names,
//! and the team's Jira site.

use std::collections::{HashMap, HashSet};

use aws_sdk_dynamodb::types::{AttributeValue, KeysAndAttributes};
use common::requester::{self, Requester};
use tracing::warn;

use super::run_search::Item;
use crate::AppState;

/// Ticket id of a flaky test CoderHelm fixes (`E2E-FIX-<test id>`).
const E2E_FIX: &str = "E2E-FIX-";
/// Ticket id of a new test CoderHelm writes (`E2E-GEN-<suggestion id>`).
const E2E_GEN: &str = "E2E-GEN-";
/// Ticket id of a quarantined test CoderHelm removes (`E2E-RM-<test id>`).
const E2E_RM: &str = common::e2e::quarantine::REMOVE_TICKET_PREFIX;
/// Ticket id of an alert (`ALERT-<hash>`).
const ALERT: &str = "ALERT-";
/// Ticket id of a security fix (`SEC-<hash>`, `common::security_fixes`).
const SEC: &str = common::security_fixes::TICKET_PREFIX;

/// The group a run's start belongs to, which the runs list filters on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, utoipa::ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum TriggerKind {
    /// A Jira ticket.
    Jira,
    /// A GitHub issue.
    Github,
    /// CoderHelm's own work: a flaky test, a new test, a log finding it
    /// picked up, a scheduled or release plugin run.
    Coderhelm,
    /// A monitoring alert.
    Alert,
    /// A task of a plan.
    Plan,
    /// A person in the dashboard: a log finding they sent, a plugin they ran.
    Dashboard,
    /// A message in Slack or Microsoft Teams.
    Chat,
}

impl TriggerKind {
    /// From a `started_by` filter value; unknown words are `None`.
    pub fn parse(s: &str) -> Option<TriggerKind> {
        Some(match s.trim().to_ascii_lowercase().as_str() {
            "jira" => TriggerKind::Jira,
            "github" => TriggerKind::Github,
            "coderhelm" => TriggerKind::Coderhelm,
            "alert" | "alerts" => TriggerKind::Alert,
            "plan" | "plans" => TriggerKind::Plan,
            "dashboard" => TriggerKind::Dashboard,
            "chat" | "slack" | "teams" => TriggerKind::Chat,
            _ => return None,
        })
    }
}

/// How a run was started, in words, with a link to what started it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, utoipa::ToSchema)]
pub struct RunTrigger {
    /// The group: `jira`, `github`, `coderhelm`, `alert`, `plan`,
    /// `dashboard` or `chat`. Treat a value you don't know as `coderhelm`.
    #[schema(example = "jira")]
    pub kind: TriggerKind,
    /// What started it, to show as is: `Jira`, `GitHub issue`, `Alert`,
    /// `Plan`, `Started by CoderHelm · flaky test`, `Dashboard · log finding`.
    #[schema(example = "Jira")]
    pub label: String,
    /// The thing that started it, when it has a name people know: a ticket
    /// key, `#42`, a plan's or an alert's title, a log group.
    #[schema(example = "WEB-42")]
    pub r#ref: Option<String>,
    /// Where that thing is: a full URL (GitHub, Jira) or a dashboard path
    /// starting with `/` (a test, a log finding, an alert, a plan).
    #[schema(example = "https://acme.atlassian.net/browse/WEB-42")]
    pub ref_url: Option<String>,
    /// The person who started it, when a person did: a name, GitHub login
    /// or email. Null for CoderHelm's own work.
    #[schema(example = "Dana Reyes")]
    pub by: Option<String>,
}

fn s<'a>(item: &'a Item, key: &str) -> &'a str {
    item.get(key)
        .and_then(|v| v.as_s().ok())
        .map(|s| s.as_str())
        .unwrap_or("")
}

fn n(item: &Item, key: &str) -> u64 {
    item.get(key)
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse().ok())
        .unwrap_or(0)
}

/// Senders that name a part of CoderHelm, not a person.
fn is_system_sender(sender: &str) -> bool {
    let s = sender.trim().to_ascii_lowercase();
    matches!(
        s.as_str(),
        "" | "e2e"
            | "voyage"
            | "alert"
            | "scheduled"
            | "schedule"
            | "release"
            | "system"
            | "log finding"
            | "jira"
    )
}

/// Who asked, as the run recorded it.
fn requester_of(item: &Item) -> Option<Requester> {
    Requester::from_run(
        s(item, "requester_key"),
        s(item, "requester_name"),
        s(item, "requester_email"),
        s(item, "sender"),
    )
}

/// A log finding's run that CoderHelm started on its own (automatic fixes).
fn log_fix_is_automatic(item: &Item) -> bool {
    match s(item, "requester_key") {
        "" => is_system_sender(s(item, "sender")),
        key => key.starts_with(requester::CODERHELM),
    }
}

/// The group a run's start belongs to, from the run's own fields.
pub fn kind(item: &Item) -> TriggerKind {
    let source = s(item, "ticket_source");
    let ticket = s(item, "ticket_id");
    let key = s(item, "requester_key");
    if !s(item, "plan_id").is_empty() {
        return TriggerKind::Plan;
    }
    if source == "task" {
        // The words came from a person or from a task that starts by itself
        // (`common::start_work::Origin`), whichever door they used.
        return match common::start_work::origin_of(item)
            .map(|o| o.source)
            .as_deref()
        {
            Some("slack" | "teams") => TriggerKind::Chat,
            Some("schedule" | "event" | "webhook") => TriggerKind::Coderhelm,
            _ => TriggerKind::Dashboard,
        };
    }
    if source == "plugin" {
        return if s(item, "sender").contains('@') {
            TriggerKind::Dashboard
        } else {
            TriggerKind::Coderhelm
        };
    }
    if ticket.starts_with(E2E_FIX) || ticket.starts_with(E2E_GEN) || ticket.starts_with(E2E_RM) {
        return TriggerKind::Coderhelm;
    }
    if ticket.starts_with(SEC) {
        return TriggerKind::Coderhelm;
    }
    if common::log_findings::is_log_ticket(ticket) {
        return if log_fix_is_automatic(item) {
            TriggerKind::Coderhelm
        } else {
            TriggerKind::Dashboard
        };
    }
    if key.starts_with("slack:") || key.starts_with("teams:") {
        return TriggerKind::Chat;
    }
    if key == format!("{}{}", requester::CODERHELM, requester::SCHEDULED)
        || s(item, "sender").eq_ignore_ascii_case(requester::SCHEDULED)
    {
        return TriggerKind::Coderhelm;
    }
    if source == "alert" || ticket.starts_with(ALERT) {
        return TriggerKind::Alert;
    }
    if source == "jira" {
        return TriggerKind::Jira;
    }
    TriggerKind::Github
}

/// "HELM-7 · Preselect the default address from Saved addresses".
fn voyage_ref(key: &str, title: &str, voyage: &str) -> String {
    let mut out = key.trim().to_string();
    if !title.trim().is_empty() {
        out.push_str(&format!(" · {}", title.trim()));
    }
    if !voyage.trim().is_empty() {
        out.push_str(&format!(" from {}", voyage.trim()));
    }
    out
}

/// Records looked up for one page of runs.
#[derive(Debug, Default)]
pub struct Lookups {
    /// The team's Jira site, `https://<site>.atlassian.net`.
    pub jira_site: Option<String>,
    /// Settings-table items by sort key: `LOG_TICKET#`, `ALERT_TICKET#`,
    /// `SEC_TICKET#`, `JIRAUSER#`.
    pub records: HashMap<String, Item>,
    /// The team's members' names by GitHub login and by email (both
    /// lowercase), so a run started by a member says their name, never the
    /// login it recorded.
    pub members: HashMap<String, String>,
}

impl Lookups {
    fn record(&self, sk: &str) -> Option<&Item> {
        self.records.get(sk)
    }

    /// A member's name for a GitHub login or an email, when one goes by it.
    fn member_name(&self, id: &str) -> Option<String> {
        self.members
            .get(&id.trim().to_ascii_lowercase())
            .filter(|n| !n.trim().is_empty())
            .cloned()
    }

    /// Adds a member: their name under their login and their email.
    pub fn add_member(&mut self, name: &str, github_login: &str, email: &str) {
        let name = name.trim();
        if name.is_empty() {
            return;
        }
        for id in [github_login, email] {
            let id = id.trim().to_ascii_lowercase();
            if !id.is_empty() {
                self.members.insert(id, name.to_string());
            }
        }
    }
}

/// The team's members' names, logins and emails, for [`Lookups::members`].
/// Best effort: a read that fails leaves the recorded login or email.
async fn load_members(state: &AppState, team_id: &str) -> Vec<(String, String, String)> {
    let mut out = Vec::new();
    let mut start: Option<Item> = None;
    // A team past a few pages of members is read no further: the rest keep
    // their login.
    for _ in 0..5 {
        let resp = state
            .dynamo
            .query()
            .table_name(&state.config.users_table_name)
            .key_condition_expression("pk = :pk AND begins_with(sk, :u)")
            .expression_attribute_values(":pk", AttributeValue::S(team_id.to_string()))
            .expression_attribute_values(":u", AttributeValue::S("USER#".into()))
            .projection_expression("email, #n, github_login")
            .expression_attribute_names("#n", "name")
            .set_exclusive_start_key(start.take())
            .send()
            .await;
        let Ok(resp) = resp else {
            warn!(
                team_id,
                "Could not read the team's members for who started the runs"
            );
            break;
        };
        out.extend(resp.items().iter().map(|i| {
            (
                s(i, "name").to_string(),
                s(i, "github_login").to_string(),
                s(i, "email").to_string(),
            )
        }));
        match resp.last_evaluated_key() {
            Some(k) => start = Some(k.clone()),
            None => break,
        }
    }
    out
}

/// Some run was started by a person who may be a member (a GitHub login or
/// an email recorded, no name): the members are worth reading.
fn wants_members<'a>(items: impl IntoIterator<Item = &'a Item>) -> bool {
    items.into_iter().any(|i| {
        requester_of(i).is_some_and(|r| {
            !r.is_coderhelm()
                && (r.key.starts_with("github:")
                    || r.key.starts_with("email:")
                    || !r.email.is_empty())
        })
    })
}

fn log_ticket_sk(ticket: &str) -> String {
    format!("LOG_TICKET#{ticket}")
}

fn alert_ticket_sk(ticket: &str) -> String {
    format!("ALERT_TICKET#{ticket}")
}

/// The Jira account id behind a run's requester, when that is all it has.
fn jira_account(item: &Item) -> Option<String> {
    let r = requester_of(item)?;
    if !r.name.is_empty() {
        return None;
    }
    r.jira_id().map(str::to_string)
}

/// The settings-table records [`trigger`] reads for these runs.
pub fn lookup_keys<'a>(items: impl IntoIterator<Item = &'a Item>) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for item in items {
        let ticket = s(item, "ticket_id");
        let mut keys = Vec::new();
        if common::log_findings::is_log_ticket(ticket) {
            keys.push(log_ticket_sk(ticket));
        } else if ticket.starts_with(ALERT) {
            keys.push(alert_ticket_sk(ticket));
        } else if ticket.starts_with(SEC) {
            keys.push(common::security_fixes::ticket_sk(ticket));
        }
        if let Some(id) = jira_account(item) {
            keys.push(requester::jira_user_sk(&id));
        }
        for k in keys {
            if seen.insert(k.clone()) {
                out.push(k);
            }
        }
    }
    out
}

/// Reads the records [`trigger`] needs for these runs: one batch read of the
/// settings table (100 keys a call) and, when a Jira run is among them, the
/// team's Jira site. A record that can't be read leaves its link out.
pub async fn load_lookups<'a>(
    state: &AppState,
    team_id: &str,
    items: impl IntoIterator<Item = &'a Item> + Clone,
) -> Lookups {
    let mut out = Lookups::default();
    let keys = lookup_keys(items.clone());
    let wants_site = items
        .clone()
        .into_iter()
        .any(|i| s(i, "ticket_source") == "jira");
    let members = wants_members(items.clone());
    // The record batches and the Jira site don't depend on each other:
    // read together.
    let (batches, site) = tokio::join!(
        futures::future::join_all(keys.chunks(100).map(|chunk| async move {
            let mut found: Vec<(String, Item)> = Vec::new();
            let mut ka = KeysAndAttributes::builder();
            for sk in chunk {
                ka = ka.keys(HashMap::from([
                    ("pk".to_string(), AttributeValue::S(team_id.to_string())),
                    ("sk".to_string(), AttributeValue::S(sk.clone())),
                ]));
            }
            let Ok(ka) = ka.build() else { return found };
            let mut request = HashMap::from([(state.config.settings_table_name.clone(), ka)]);
            // Unprocessed keys come back under load: one more try, then without.
            for _ in 0..2 {
                match state
                    .dynamo
                    .batch_get_item()
                    .set_request_items(Some(request.clone()))
                    .send()
                    .await
                {
                    Ok(res) => {
                        for item in res
                            .responses()
                            .and_then(|r| r.get(&state.config.settings_table_name))
                            .into_iter()
                            .flatten()
                        {
                            let sk = s(item, "sk").to_string();
                            found.push((sk, item.clone()));
                        }
                        match res.unprocessed_keys().filter(|u| !u.is_empty()) {
                            Some(left) => request = left.clone(),
                            None => break,
                        }
                    }
                    Err(e) => {
                        warn!(team_id, error = %e, "Could not read what started the runs");
                        break;
                    }
                }
            }

            found
        })),
        async {
            if !wants_site {
                return None;
            }
            state
                .dynamo
                .get_item()
                .table_name(&state.config.jira_config_table_name)
                .key("pk", AttributeValue::S(team_id.to_string()))
                .key("sk", AttributeValue::S("JIRA#config".into()))
                .projection_expression("site_url")
                .send()
                .await
                .ok()
                .and_then(|r| r.item)
                .map(|i| s(&i, "site_url").trim_end_matches('/').to_string())
                .filter(|u| u.starts_with("https://"))
        }
    );
    for (sk, item) in batches.into_iter().flatten() {
        out.records.insert(sk, item);
    }
    out.jira_site = site;
    if members {
        for (name, login, email) in load_members(state, team_id).await {
            out.add_member(&name, &login, &email);
        }
    }
    out
}

/// The person who started the run, in words, or `None` for CoderHelm's own
/// work and runs that recorded no one.
pub fn person(item: &Item, lookups: &Lookups) -> Option<String> {
    let r = requester_of(item)?;
    if r.is_coderhelm() {
        return None;
    }
    if s(item, "requester_key").is_empty() && is_system_sender(s(item, "sender")) {
        return None;
    }
    // A member is said by their name, as everywhere else: never the GitHub
    // login or email the run recorded (a name that is only that login
    // included).
    let login = r.key.strip_prefix("github:");
    let member = login
        .and_then(|l| lookups.member_name(l))
        .or_else(|| {
            (!r.email.is_empty())
                .then(|| lookups.member_name(&r.email))
                .flatten()
        })
        .or_else(|| {
            r.key
                .strip_prefix("email:")
                .and_then(|e| lookups.member_name(e))
        });
    let name_is_login = login.is_some_and(|l| r.name.trim().eq_ignore_ascii_case(l));
    if let Some(m) = member.filter(|_| r.name.is_empty() || name_is_login) {
        return Some(m);
    }
    if !r.name.is_empty() && !requester::is_jira_account_id(&r.name) {
        return Some(r.name);
    }
    if let Some(id) = r.jira_id() {
        return lookups
            .record(&requester::jira_user_sk(id))
            .map(|u| s(u, "name").trim().to_string())
            .filter(|n| !n.is_empty());
    }
    if let Some(login) = r.key.strip_prefix("github:") {
        return Some(login.to_string());
    }
    if !r.email.is_empty() {
        return Some(r.email);
    }
    r.key
        .strip_prefix("email:")
        .or_else(|| r.key.strip_prefix("name:"))
        .map(str::to_string)
}

/// The issue number of a GitHub run: `issue_number`, or the number in
/// `GH-42` / `owner/name#42`.
fn issue_number(item: &Item) -> Option<u64> {
    let n = n(item, "issue_number");
    if n > 0 {
        return Some(n);
    }
    let ticket = s(item, "ticket_id");
    ticket
        .rsplit_once(['-', '#'])
        .and_then(|(_, d)| d.parse::<u64>().ok())
        .filter(|n| *n > 0)
}

fn q(v: &str) -> String {
    urlencoding::encode(v).into_owned()
}

fn some(v: &str) -> Option<String> {
    let v = v.trim();
    (!v.is_empty()).then(|| v.to_string())
}

/// How a run was started, in words and with a link.
pub fn trigger(item: &Item, lookups: &Lookups) -> RunTrigger {
    let kind = kind(item);
    let ticket = s(item, "ticket_id");
    let by = person(item, lookups);
    let t = |label: &str, r: Option<String>, url: Option<String>, by: Option<String>| RunTrigger {
        kind,
        label: label.to_string(),
        r#ref: r,
        ref_url: url,
        by,
    };
    match kind {
        // A voyage item with no ticket: "HELM-7 · <title> from <voyage>",
        // linked to its voyage, never an alert.
        TriggerKind::Plan if !s(item, "voyage_item").is_empty() => {
            let voyage = s(item, "voyage_item").split('/').next().unwrap_or("");
            t(
                "Voyage",
                Some(voyage_ref(ticket, s(item, "title"), s(item, "plan_title"))),
                Some(format!("/voyages/detail?id={}", q(voyage))),
                some(s(item, "plan_by")).or(by),
            )
        }
        TriggerKind::Plan => t(
            "Plan",
            some(s(item, "plan_title")),
            Some(format!("/plans/detail?id={}", q(s(item, "plan_id")))),
            some(s(item, "plan_by")).or(by),
        ),
        _ if s(item, "ticket_source") == "task" => {
            let o = common::start_work::origin_of(item).unwrap_or_default();
            let link = some(&o.link);
            match o.source.as_str() {
                "slack" => t("Slack", some(&o.label), link, by),
                "teams" => t("Teams", some(&o.label), link, by),
                "api" => t(
                    "API key",
                    some(&o.label),
                    Some("/settings/api-keys".into()),
                    by,
                ),
                "mcp" => t("Connected app", None, None, by),
                "schedule" | "event" | "webhook" => t(
                    match o.source.as_str() {
                        "schedule" => "Automatic task · schedule",
                        "event" => "Automatic task · event",
                        _ => "Automatic task · webhook",
                    },
                    some(&o.label),
                    Some(format!("/skills/schedules?task={}", q(&o.auto_task))),
                    by,
                ),
                // A test of a task says which.
                _ => t("Dashboard", some(&o.label), link, by),
            }
        }
        TriggerKind::Coderhelm | TriggerKind::Dashboard if s(item, "ticket_source") == "plugin" => {
            let plugin = some(s(item, "plugin_id"))
                .or_else(|| ticket.strip_prefix("plugin:").and_then(some));
            let url = plugin
                .as_deref()
                .map(|p| format!("/plugins/plugin?id={}", q(p)));
            if kind == TriggerKind::Coderhelm {
                t("Started by CoderHelm · plugin", plugin, url, None)
            } else {
                t("Dashboard · plugin", plugin, url, by)
            }
        }
        _ if ticket.starts_with(E2E_FIX) => t(
            "Started by CoderHelm · flaky test",
            None,
            Some(format!("/tests/test?id={}", q(&ticket[E2E_FIX.len()..]))),
            None,
        ),
        _ if ticket.starts_with(E2E_RM) => t(
            "Started by CoderHelm · test removal",
            None,
            Some(format!("/tests/test?id={}", q(&ticket[E2E_RM.len()..]))),
            None,
        ),
        _ if ticket.starts_with(E2E_GEN) => t(
            "Started by CoderHelm · new test",
            None,
            Some("/tests".to_string()),
            None,
        ),
        _ if ticket.starts_with(SEC) => {
            let rec = lookups.record(&common::security_fixes::ticket_sk(ticket));
            let url = rec
                .map(|r| s(r, "lead_finding"))
                .filter(|id| !id.is_empty())
                .map(|id| format!("/security/detail?id={}", q(id)))
                .unwrap_or_else(|| "/security".to_string());
            let name = rec
                .and_then(|r| some(s(r, "title")))
                .or_else(|| some(s(item, "title")));
            t("Started by CoderHelm · security fix", name, Some(url), None)
        }
        _ if common::log_findings::is_log_ticket(ticket) => {
            let rec = lookups.record(&log_ticket_sk(ticket));
            let url = rec
                .map(|r| s(r, "rec_id"))
                .filter(|id| !id.is_empty())
                .map(|id| format!("/logs?finding={}", q(id)))
                .unwrap_or_else(|| "/logs".to_string());
            let group = rec.and_then(|r| some(s(r, "log_group")));
            if kind == TriggerKind::Coderhelm {
                t("Started by CoderHelm · log finding", group, Some(url), None)
            } else {
                t("Dashboard · log finding", group, Some(url), by)
            }
        }
        TriggerKind::Coderhelm => t("Started by CoderHelm · scheduled", None, None, None),
        TriggerKind::Alert => {
            let rec = lookups.record(&alert_ticket_sk(ticket));
            let url = rec
                .map(|r| s(r, "alert_id"))
                .filter(|id| !id.is_empty())
                .map(|id| format!("/alerts/detail?id={}", q(id)))
                .unwrap_or_else(|| "/alerts".to_string());
            let name = rec
                .and_then(|r| some(s(r, "title")))
                .or_else(|| some(s(item, "title")));
            t("Alert", name, Some(url), None)
        }
        TriggerKind::Jira => t(
            "Jira",
            some(ticket),
            lookups
                .jira_site
                .as_deref()
                .filter(|_| !ticket.is_empty())
                .map(|site| format!("{site}/browse/{}", q(ticket))),
            by,
        ),
        TriggerKind::Chat => t(
            if s(item, "requester_key").starts_with("teams:") {
                "Teams"
            } else {
                "Slack"
            },
            None,
            None,
            by,
        ),
        TriggerKind::Dashboard => t("Dashboard", None, None, by),
        TriggerKind::Github => {
            let repo = s(item, "repo");
            match issue_number(item) {
                Some(num) => t(
                    "GitHub issue",
                    Some(format!("#{num}")),
                    (repo.split_once('/').is_some())
                        .then(|| format!("https://github.com/{repo}/issues/{num}")),
                    by,
                ),
                None => t("GitHub", some(ticket), None, by),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(fields: &[(&str, &str)]) -> Item {
        fields
            .iter()
            .map(|(k, v)| {
                let v = if *k == "issue_number" {
                    AttributeValue::N((*v).into())
                } else {
                    AttributeValue::S((*v).into())
                };
                (k.to_string(), v)
            })
            .collect()
    }

    fn rec(fields: &[(&str, &str)]) -> Item {
        run(fields)
    }

    #[test]
    fn a_task_says_which_door_it_came_through() {
        let l = Lookups::default();
        let of = |source: &str, label: &str| {
            let origin = json_origin(source, label);
            trigger(
                &run(&[
                    ("ticket_source", "task"),
                    ("ticket_id", "ASK-12"),
                    ("requester_key", "github:dana-r"),
                    ("requester_name", "Dana Reyes"),
                    ("start_origin", &origin),
                ]),
                &l,
            )
        };
        let t = |kind, label: &str, r: Option<&str>, url: Option<&str>| RunTrigger {
            kind,
            label: label.into(),
            r#ref: r.map(str::to_string),
            ref_url: url.map(str::to_string),
            by: Some("Dana Reyes".into()),
        };
        assert_eq!(
            of("dashboard", ""),
            t(TriggerKind::Dashboard, "Dashboard", None, None)
        );
        assert_eq!(
            of("api", "Nightly"),
            t(
                TriggerKind::Dashboard,
                "API key",
                Some("Nightly"),
                Some("/settings/api-keys")
            )
        );
        assert_eq!(
            of("slack", "#storefront"),
            t(TriggerKind::Chat, "Slack", Some("#storefront"), None)
        );
        assert_eq!(
            of("schedule", "Weekly check"),
            t(
                TriggerKind::Coderhelm,
                "Automatic task · schedule",
                Some("Weekly check"),
                Some("/skills/schedules?task=t1")
            )
        );
    }

    fn json_origin(source: &str, label: &str) -> String {
        serde_json::json!({ "source": source, "label": label, "auto_task": "t1" }).to_string()
    }

    #[test]
    fn a_member_who_started_a_run_is_said_by_name_never_by_login() {
        let mut l = Lookups::default();
        l.add_member("Dana Reyes", "Dana-R", "dana@fernway.example");
        // A dashboard start keys on the login and records no name.
        let item = run(&[
            ("ticket_source", "github"),
            ("ticket_id", "fernway/shop#42"),
            ("requester_key", "github:dana-r"),
            ("requester_email", "dana@fernway.example"),
        ]);
        assert_eq!(person(&item, &l).as_deref(), Some("Dana Reyes"));
        // A name that is only the login is the member's name too.
        let item = run(&[
            ("ticket_id", "fernway/shop#42"),
            ("requester_key", "github:dana-r"),
            ("requester_name", "dana-r"),
        ]);
        assert_eq!(person(&item, &l).as_deref(), Some("Dana Reyes"));
        // An older run with only the login as its sender.
        let item = run(&[("ticket_id", "fernway/shop#42"), ("sender", "Dana-R")]);
        assert_eq!(person(&item, &l).as_deref(), Some("Dana Reyes"));
        // Someone who isn't a member keeps what the run recorded.
        let item = run(&[("ticket_id", "fernway/shop#43"), ("sender", "outside-dev")]);
        assert_eq!(person(&item, &l).as_deref(), Some("outside-dev"));
        assert_eq!(
            person(&item, &Lookups::default()).as_deref(),
            Some("outside-dev")
        );
        // A name a person gave stays theirs.
        let item = run(&[
            ("ticket_id", "fernway/shop#44"),
            ("requester_key", "github:dana-r"),
            ("requester_name", "Dana R."),
        ]);
        assert_eq!(person(&item, &l).as_deref(), Some("Dana R."));
        assert!(wants_members([&item]));
        assert!(!wants_members([&run(&[("sender", "e2e")])]));
    }

    #[test]
    fn jira_ticket_with_a_named_person_and_the_site() {
        let item = run(&[
            ("ticket_source", "jira"),
            ("ticket_id", "WEB-42"),
            ("requester_key", "jira:5b10ac8d82e05b22cc7d4ef5"),
            ("requester_name", "Dana Reyes"),
        ]);
        let l = Lookups {
            jira_site: Some("https://acme.atlassian.net".into()),
            ..Default::default()
        };
        let tr = trigger(&item, &l);
        assert_eq!(tr.kind, TriggerKind::Jira);
        assert_eq!(tr.label, "Jira");
        assert_eq!(tr.r#ref.as_deref(), Some("WEB-42"));
        assert_eq!(
            tr.ref_url.as_deref(),
            Some("https://acme.atlassian.net/browse/WEB-42")
        );
        assert_eq!(tr.by.as_deref(), Some("Dana Reyes"));
    }

    #[test]
    fn jira_account_id_only_reads_the_name_it_was_seen_with() {
        let item = run(&[
            ("ticket_source", "jira"),
            ("ticket_id", "WEB-7"),
            ("sender", "5b10ac8d82e05b22cc7d4ef5"),
        ]);
        assert_eq!(
            lookup_keys([&item]),
            vec!["JIRAUSER#5b10ac8d82e05b22cc7d4ef5".to_string()]
        );
        let mut l = Lookups::default();
        assert_eq!(trigger(&item, &l).by, None);
        l.records.insert(
            "JIRAUSER#5b10ac8d82e05b22cc7d4ef5".into(),
            rec(&[("name", "Sam Ito")]),
        );
        let tr = trigger(&item, &l);
        assert_eq!(tr.by.as_deref(), Some("Sam Ito"));
        // No site known: no link, the key still shows.
        assert_eq!(tr.ref_url, None);
        assert_eq!(tr.r#ref.as_deref(), Some("WEB-7"));
    }

    #[test]
    fn github_issue_links_to_the_issue() {
        let item = run(&[
            ("ticket_source", "github"),
            ("ticket_id", "GH-42"),
            ("repo", "acme/web"),
            ("issue_number", "42"),
            ("sender", "octocat"),
            ("requester_key", "github:octocat"),
        ]);
        let tr = trigger(&item, &Lookups::default());
        assert_eq!(tr.kind, TriggerKind::Github);
        assert_eq!(tr.label, "GitHub issue");
        assert_eq!(tr.r#ref.as_deref(), Some("#42"));
        assert_eq!(
            tr.ref_url.as_deref(),
            Some("https://github.com/acme/web/issues/42")
        );
        assert_eq!(tr.by.as_deref(), Some("octocat"));
    }

    #[test]
    fn github_number_from_the_ticket_id_on_older_runs() {
        let item = run(&[("ticket_id", "acme/web#318"), ("repo", "acme/web")]);
        let tr = trigger(&item, &Lookups::default());
        assert_eq!(tr.kind, TriggerKind::Github);
        assert_eq!(tr.r#ref.as_deref(), Some("#318"));
    }

    #[test]
    fn a_test_removal_links_to_its_test() {
        let item = run(&[
            ("ticket_source", "alert"),
            ("ticket_id", "E2E-RM-a7f51433483adf820849"),
            ("sender", "e2e"),
            ("requester_key", "coderhelm:e2e"),
            ("title", "Remove quarantined test: checkout works"),
        ]);
        let tr = trigger(&item, &Lookups::default());
        assert_eq!(tr.kind, TriggerKind::Coderhelm);
        assert_eq!(tr.label, "Started by CoderHelm · test removal");
        assert_eq!(tr.r#ref, None);
        assert_eq!(
            tr.ref_url.as_deref(),
            Some("/tests/test?id=a7f51433483adf820849")
        );
    }

    #[test]
    fn flaky_test_fix_never_shows_its_internal_id() {
        let item = run(&[
            ("ticket_source", "alert"),
            ("ticket_id", "E2E-FIX-a7f51433483adf820849"),
            ("sender", "e2e"),
            ("requester_key", "coderhelm:e2e"),
            ("title", "Fix flaky test: checkout works"),
        ]);
        let tr = trigger(&item, &Lookups::default());
        assert_eq!(tr.kind, TriggerKind::Coderhelm);
        assert_eq!(tr.label, "Started by CoderHelm · flaky test");
        assert_eq!(tr.r#ref, None);
        assert_eq!(
            tr.ref_url.as_deref(),
            Some("/tests/test?id=a7f51433483adf820849")
        );
        assert_eq!(tr.by, None);
        // The alert source alone doesn't make it an alert.
        assert_ne!(kind(&item), TriggerKind::Alert);
    }

    #[test]
    fn new_test_is_coderhelm() {
        let item = run(&[("ticket_source", "alert"), ("ticket_id", "E2E-GEN-01ABC")]);
        let tr = trigger(&item, &Lookups::default());
        assert_eq!(tr.label, "Started by CoderHelm · new test");
        assert_eq!(tr.ref_url.as_deref(), Some("/tests"));
    }

    #[test]
    fn log_finding_automatic_or_by_a_person() {
        let auto = run(&[
            ("ticket_source", "alert"),
            ("ticket_id", "LOG-1A2B3C4D"),
            ("sender", "log finding"),
            ("requester_key", "coderhelm:log_finding"),
        ]);
        let mut l = Lookups::default();
        l.records.insert(
            "LOG_TICKET#LOG-1A2B3C4D".into(),
            rec(&[("rec_id", "rec-9"), ("log_group", "/aws/lambda/api")]),
        );
        let tr = trigger(&auto, &l);
        assert_eq!(tr.kind, TriggerKind::Coderhelm);
        assert_eq!(tr.label, "Started by CoderHelm · log finding");
        assert_eq!(tr.r#ref.as_deref(), Some("/aws/lambda/api"));
        assert_eq!(tr.ref_url.as_deref(), Some("/logs?finding=rec-9"));

        let person = run(&[
            ("ticket_source", "alert"),
            ("ticket_id", "LOG-1A2B3C4D"),
            ("sender", "dev@acme.test"),
            ("requester_key", "email:dev@acme.test"),
            ("requester_email", "dev@acme.test"),
        ]);
        let tr = trigger(&person, &Lookups::default());
        assert_eq!(tr.kind, TriggerKind::Dashboard);
        assert_eq!(tr.label, "Dashboard · log finding");
        assert_eq!(tr.ref_url.as_deref(), Some("/logs"));
        assert_eq!(tr.by.as_deref(), Some("dev@acme.test"));
        assert_eq!(lookup_keys([&person]), vec!["LOG_TICKET#LOG-1A2B3C4D"]);
    }

    #[test]
    fn alert_names_the_alarm_and_links_the_event() {
        let item = run(&[
            ("ticket_source", "alert"),
            ("ticket_id", "ALERT-3f9c2a71"),
            ("sender", "alert"),
            ("requester_key", "coderhelm:alert"),
            ("title", "ALARM: api-5xx"),
        ]);
        let mut l = Lookups::default();
        assert_eq!(
            trigger(&item, &l).ref_url.as_deref(),
            Some("/alerts"),
            "an expired record still links somewhere"
        );
        l.records.insert(
            "ALERT_TICKET#ALERT-3f9c2a71".into(),
            rec(&[("alert_id", "ev 1"), ("title", "api-5xx")]),
        );
        let tr = trigger(&item, &l);
        assert_eq!(tr.kind, TriggerKind::Alert);
        assert_eq!(tr.label, "Alert");
        assert_eq!(tr.r#ref.as_deref(), Some("api-5xx"));
        assert_eq!(tr.ref_url.as_deref(), Some("/alerts/detail?id=ev%201"));
        assert_eq!(tr.by, None);
    }

    #[test]
    fn a_security_fix_is_coderhelms_and_links_its_finding() {
        let item = run(&[
            ("ticket_source", "alert"),
            ("ticket_id", "SEC-1A2B3C4D5E6F"),
            ("sender", "security"),
            ("requester_key", "coderhelm:security"),
            (
                "title",
                "fix(deps): bump undici 6.19.2 to 6.21.1 [SECURITY] (CVE-2026-31337)",
            ),
        ]);
        assert_eq!(kind(&item), TriggerKind::Coderhelm);
        assert_eq!(lookup_keys([&item]), vec!["SEC_TICKET#SEC-1A2B3C4D5E6F"]);
        let mut l = Lookups::default();
        assert_eq!(trigger(&item, &l).ref_url.as_deref(), Some("/security"));
        l.records.insert(
            "SEC_TICKET#SEC-1A2B3C4D5E6F".into(),
            rec(&[
                ("lead_finding", "abc123"),
                ("title", "fix(deps): bump undici"),
            ]),
        );
        let tr = trigger(&item, &l);
        assert_eq!(tr.label, "Started by CoderHelm · security fix");
        assert_eq!(tr.ref_url.as_deref(), Some("/security/detail?id=abc123"));
        assert_eq!(tr.by, None);
        assert_eq!(
            Requester::coderhelm(requester::SECURITY).key,
            "coderhelm:security"
        );
    }

    #[test]
    fn plan_task_names_the_plan_and_who_ran_it() {
        let item = run(&[
            ("ticket_source", "github"),
            ("ticket_id", "GH-9"),
            ("repo", "acme/web"),
            ("sender", "coderhelm-app[bot]"),
            ("plan_id", "p1"),
            ("plan_title", "Rate limits"),
            ("plan_by", "dana@acme.test"),
        ]);
        let tr = trigger(&item, &Lookups::default());
        assert_eq!(tr.kind, TriggerKind::Plan);
        assert_eq!(tr.label, "Plan");
        assert_eq!(tr.r#ref.as_deref(), Some("Rate limits"));
        assert_eq!(tr.ref_url.as_deref(), Some("/plans/detail?id=p1"));
        assert_eq!(tr.by.as_deref(), Some("dana@acme.test"));
    }

    #[test]
    fn plugin_by_a_person_or_by_a_release() {
        let manual = run(&[
            ("ticket_source", "plugin"),
            ("ticket_id", "plugin:release-notes"),
            ("plugin_id", "release-notes"),
            ("sender", "dev@acme.test"),
        ]);
        let tr = trigger(&manual, &Lookups::default());
        assert_eq!(tr.kind, TriggerKind::Dashboard);
        assert_eq!(tr.label, "Dashboard · plugin");
        assert_eq!(tr.r#ref.as_deref(), Some("release-notes"));
        assert_eq!(
            tr.ref_url.as_deref(),
            Some("/plugins/plugin?id=release-notes")
        );
        assert_eq!(tr.by.as_deref(), Some("dev@acme.test"));

        let release = run(&[
            ("ticket_source", "plugin"),
            ("ticket_id", "plugin:release-notes"),
            ("sender", "release"),
        ]);
        let tr = trigger(&release, &Lookups::default());
        assert_eq!(tr.kind, TriggerKind::Coderhelm);
        assert_eq!(tr.label, "Started by CoderHelm · plugin");
        assert_eq!(tr.by, None);
    }

    #[test]
    fn scheduled_and_chat() {
        let sched = run(&[("ticket_source", "github"), ("sender", "scheduled")]);
        assert_eq!(kind(&sched), TriggerKind::Coderhelm);
        let slack = run(&[
            ("ticket_source", "github"),
            ("requester_key", "slack:u123"),
            ("requester_name", "Ana"),
        ]);
        let tr = trigger(&slack, &Lookups::default());
        assert_eq!(tr.kind, TriggerKind::Chat);
        assert_eq!(tr.label, "Slack");
        assert_eq!(tr.by.as_deref(), Some("Ana"));
    }

    #[test]
    fn parse_filter_words() {
        assert_eq!(TriggerKind::parse("Alerts"), Some(TriggerKind::Alert));
        assert_eq!(TriggerKind::parse("plans"), Some(TriggerKind::Plan));
        assert_eq!(TriggerKind::parse("nope"), None);
        for k in [
            TriggerKind::Jira,
            TriggerKind::Github,
            TriggerKind::Coderhelm,
            TriggerKind::Alert,
            TriggerKind::Plan,
            TriggerKind::Dashboard,
            TriggerKind::Chat,
        ] {
            let word = serde_json::to_value(k).unwrap();
            assert_eq!(TriggerKind::parse(word.as_str().unwrap()), Some(k));
        }
    }

    #[test]
    fn a_voyage_items_run_reads_as_the_item_never_as_an_alert() {
        let item = run(&[
            ("ticket_source", "alert"),
            ("ticket_id", "HELM-7"),
            ("title", "Preselect the default address"),
            ("plan_id", "v1"),
            ("plan_title", "Saved addresses at checkout"),
            ("voyage_item", "v1/i7"),
            ("sender", "voyage"),
        ]);
        let t = trigger(&item, &Lookups::default());
        assert_eq!(t.kind, TriggerKind::Plan);
        assert_eq!(t.label, "Voyage");
        assert_eq!(
            t.r#ref.as_deref(),
            Some("HELM-7 · Preselect the default address from Saved addresses at checkout")
        );
        assert_eq!(t.ref_url.as_deref(), Some("/voyages/detail?id=v1"));
    }
}
