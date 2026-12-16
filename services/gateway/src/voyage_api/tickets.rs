//! Voyages tickets: Create (Jira, GitHub Issues, both or neither) with its dry
//! run and partial-failure retry, linking existing tickets, switching trackers,
//! and the two-way sync hooks the Jira and GitHub webhooks call.
//! Owner: the sync builder.
//!
//! The pure parts and the tracker clients are in [`common::voyage_sync`]; this
//! file reads the team's connections, holds the claims that make every ticket
//! once ([`PlansSync`], on the plans table), and writes what happened to the
//! voyage (its items, the decisions log, the events).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::{http::StatusCode, Json};
use common::voyage::{
    Decision, DecisionKind, Event, Item, ItemState, NeedsYou, SyncState, TicketLink, Tracker,
    Voyage,
};
use common::voyage_sync::{
    self as vs,
    github::{self, Github},
    jira::{self, ForgeJira},
    plan,
    store::{Claim, Snapshot, SyncRows, VoyageRows, IN_FLIGHT_SECS},
    sync::{self, Action, Change},
    TrackerError, GITHUB, JIRA,
};
use serde_json::Value;
use tracing::{info, warn};

use crate::models::Claims;
use crate::routes::voyages::*;
use crate::AppState;

type Res<T> = Result<Json<T>, StatusCode>;

// ── What one request works with ─────────────────────────────────────────────

/// The team's trackers and stores, as one request sees them.
pub struct Ctx {
    pub team: String,
    /// The caller (`USER#...`) and their name, for the decisions log.
    pub user: String,
    pub user_name: String,
    pub rows: Arc<dyn VoyageRows>,
    pub sync: Arc<dyn SyncRows>,
    pub jira: Option<ForgeJira>,
    /// Why there is no Jira, in words for the check.
    pub jira_off: String,
    /// The caller's linked Jira account.
    pub jira_account: Option<String>,
    pub github: Option<Github>,
    pub github_off: String,
    pub github_login: Option<String>,
    /// The team's trigger label (`coderhelm` unless set).
    pub trigger_label: String,
    pub now: chrono::DateTime<chrono::Utc>,
}

impl Ctx {
    fn ts(&self) -> String {
        self.now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
    }
    fn first_name(&self) -> String {
        let n = self
            .user_name
            .split(['@', ' '])
            .next()
            .unwrap_or("")
            .trim()
            .to_string();
        if n.is_empty() {
            "You".into()
        } else {
            let mut c = n.chars();
            c.next()
                .map(|f| f.to_uppercase().collect::<String>() + c.as_str())
                .unwrap_or(n)
        }
    }
    async fn decide(
        &self,
        voyage_id: &str,
        kind: DecisionKind,
        text: String,
        affects: Vec<String>,
    ) {
        let d = Decision {
            id: ulid::Ulid::new().to_string(),
            kind,
            text,
            by: self.user.clone(),
            by_name: self.user_name.clone(),
            approved_by: String::new(),
            at: self.ts(),
            affects,
        };
        if let Err(e) = self.rows.decide(&self.team, voyage_id, &d).await {
            warn!(voyage_id, "voyage decision not written: {e}");
        }
    }
    async fn event(
        &self,
        voyage_id: &str,
        kind: &str,
        title: String,
        detail: String,
        item_id: &str,
    ) {
        let e = Event {
            at: self.ts(),
            kind: kind.into(),
            title,
            detail,
            runner: None,
            item_id: item_id.into(),
        };
        if let Err(e) = self.rows.event(&self.team, voyage_id, &e).await {
            warn!(voyage_id, "voyage event not written: {e}");
        }
    }
}

// ── The sync's own rows: claims, snapshots, needs-you ───────────────────────

/// [`SyncRows`] on the plans table (pk = team):
///
/// - `VOYAGE#<id>#SYNC#CLAIM#<item>#<tracker>`: `state` (`in_flight` or
///   `made`), `since` (unix seconds), `link` (the ticket, JSON);
/// - `VOYAGE#<id>#SYNC#SNAP#<item>`: the text last synced (JSON `doc`);
/// - `VOYAGE#<id>#SYNC#NEED#<item>#<kind>`: one open needs-you entry.
pub struct PlansSync {
    pub dynamo: aws_sdk_dynamodb::Client,
    pub table: String,
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

/// `(voyage, item, tracker)` of a claim key.
fn split_claim(key: &str) -> Option<(&str, &str, &str)> {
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

impl PlansSync {
    pub fn of(state: &AppState) -> PlansSync {
        PlansSync {
            dynamo: state.dynamo.clone(),
            table: state.config.plans_table_name.clone(),
        }
    }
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
impl SyncRows for PlansSync {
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
                Some((vs::claim_key(voyage_id, item, tracker), link))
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
}

// ── The voyage's rows ───────────────────────────────────────────────────────

/// The voyage's own rows: the model's store and the order store.
pub fn rows_for(state: &AppState) -> Arc<dyn VoyageRows> {
    Arc::new(vs::store::StoreRows {
        voyages: Arc::new(common::voyage_store::DynamoVoyages {
            dynamo: state.dynamo.clone(),
            plans_table: state.config.plans_table_name.clone(),
            settings_table: state.config.settings_table_name.clone(),
            jira_config_table: state.config.jira_config_table_name.clone(),
        }),
        rules: Arc::new(common::order_rules::DynamoRules {
            dynamo: state.dynamo.clone(),
            settings_table: state.config.settings_table_name.clone(),
        }),
    })
}

// ── Reading the team's connections ──────────────────────────────────────────

async fn jira_for(state: &AppState, team: &str) -> (Option<ForgeJira>, String, String) {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.jira_config_table_name)
        .key("pk", s(team))
        .key("sk", s(common::live::jira_app::JIRA_CONFIG_SK))
        .send()
        .await
        .ok()
        .and_then(|r| r.item);
    let Some(i) = item else {
        return (
            None,
            common::jira_connection::NOT_CONNECTED.into(),
            "coderhelm".into(),
        );
    };
    let label = Some(attr(&i, "trigger_label"))
        .filter(|l| !l.trim().is_empty())
        .unwrap_or_else(|| "coderhelm".into());
    let (url, secret, site) = (
        attr(&i, "create_ticket_url"),
        attr(&i, "forge_secret"),
        attr(&i, "site_url"),
    );
    if !url.starts_with("https://") || secret.is_empty() {
        let why = "Jira is connected without the CoderHelm app, which makes tickets. Add the app from Settings, Integrations, Jira.";
        return (None, why.into(), label);
    }
    let http = crate::routes::team_jira::http_for(team);
    (
        Some(ForgeJira::new(http, &url, &secret, &site)),
        String::new(),
        label,
    )
}

async fn github_for(state: &AppState, team: &str) -> (Option<Github>, String) {
    let id = state
        .dynamo
        .get_item()
        .table_name(&state.config.teams_table_name)
        .key("team_id", s(team))
        .key("sk", s("META"))
        .projection_expression("github_installation_id")
        .send()
        .await
        .ok()
        .and_then(|r| r.item)
        .and_then(|i| {
            i.get("github_installation_id")
                .and_then(|v| v.as_n().ok())
                .and_then(|n| n.parse::<u64>().ok())
        })
        .filter(|&id| id > 0);
    let Some(id) = id else {
        return (None, "GitHub isn't connected to this team.".into());
    };
    match crate::auth::github_app::get_installation_token(state, id).await {
        Ok(t) => (
            Some(Github::new(Arc::new(vs::Reqwest::default()), &t)),
            String::new(),
        ),
        Err(e) => {
            warn!(team, "voyage tickets: no GitHub token: {e}");
            (
                None,
                "CoderHelm couldn't reach GitHub for this team just now.".into(),
            )
        }
    }
}

/// Everything a request needs, read for the caller.
pub async fn ctx_for(state: &Arc<AppState>, claims: &Claims) -> Ctx {
    let team = claims.team_id.clone();
    let ((jira, jira_off, trigger_label), (github, github_off), account) = tokio::join!(
        jira_for(state, &team),
        github_for(state, &team),
        crate::routes::foryou_link::linked_jira(state, &team, &claims.sub),
    );
    Ctx {
        user: claims.sub.clone(),
        user_name: claims.email.clone(),
        rows: rows_for(state),
        sync: Arc::new(PlansSync::of(state)),
        jira,
        jira_off,
        jira_account: account,
        github,
        github_off,
        github_login: claims.github_login.clone(),
        trigger_label,
        now: chrono::Utc::now(),
        team,
    }
}

// ── The assignee, out to the tracker ────────────────────────────────────────

/// Writes items' assignees to their tickets: the member's proven Jira
/// account, or their GitHub login (`logins`: user id to login). Trackers
/// have no "waiting for a yes", so the person shows as assigned there while
/// CoderHelm keeps the request; the tracker notifies them itself. Best
/// effort: the notes say what couldn't be set and why.
pub async fn push_assignees(
    state: &Arc<AppState>,
    claims: &Claims,
    items: &[&common::voyage::Item],
    logins: &std::collections::BTreeMap<String, String>,
) -> Vec<String> {
    let mut notes = Vec::new();
    let items: Vec<&&common::voyage::Item> = items.iter().filter(|i| i.ticket.is_some()).collect();
    if items.is_empty() {
        return notes;
    }
    let ctx = ctx_for(state, claims).await;
    for it in items {
        let Some(t) = &it.ticket else { continue };
        let who = it.assignee.clone();
        if t.tracker == "github" {
            let Some(gh) = &ctx.github else { continue };
            let Some((repo, n)) = common::voyage::parse_github_key(&t.key) else {
                continue;
            };
            let login = logins.get(&it.assignee_id).map(String::as_str);
            if !it.assignee.is_empty() && login.is_none() {
                notes.push(format!(
                    "{who} hasn't linked GitHub, so {} keeps its GitHub assignee.",
                    t.key
                ));
                continue;
            }
            match gh.set_assignee(&repo, n, login).await {
                Ok(true) => {}
                Ok(false) => notes.push(format!(
                    "GitHub didn't take {who} as the assignee of {}: they need access to {repo}.",
                    t.key
                )),
                Err(e) => notes.push(format!(
                    "{}'s GitHub assignee wasn't set: {}",
                    t.key, e.reason
                )),
            }
        } else {
            let Some(j) = &ctx.jira else { continue };
            let account = if it.assignee_id.is_empty() {
                None
            } else {
                crate::routes::foryou_link::proven_jira(state, &claims.team_id, &it.assignee_id)
                    .await
            };
            if !it.assignee.is_empty() && account.is_none() {
                notes.push(format!(
                    "{who}'s Jira account isn't linked, so {} keeps its Jira assignee.",
                    t.key
                ));
                continue;
            }
            if let Err(e) = j.set_assignee(&t.key, account.as_deref()).await {
                notes.push(format!(
                    "{}'s Jira assignee wasn't set: {}",
                    t.key, e.reason
                ));
            }
        }
    }
    notes
}

// ── Create ──────────────────────────────────────────────────────────────────

pub async fn create_tickets(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    body: CreateRequest,
) -> Res<CreateResult> {
    let ctx = ctx_for(state, claims).await;
    let start = body.start && !body.dry_run;
    let mut r = create_with(&ctx, voyage_id, body).await?;
    // Items already given to someone: their new tickets name them too.
    if !r.dry_run && !r.made.is_empty() {
        if let Ok(v) = load(&ctx, voyage_id).await {
            let given: Vec<&common::voyage::Item> = v
                .items
                .iter()
                .filter(|i| !i.assignee_id.is_empty() && r.made.iter().any(|m| m.item_id == i.id))
                .collect();
            let logins: BTreeMap<String, String> = super::assign::members(state, &claims.team_id)
                .await
                .into_iter()
                .filter(|(_, _, l)| !l.is_empty())
                .map(|(m, _, l)| (m.id, l))
                .collect();
            r.warnings
                .extend(push_assignees(state, claims, &given, &logins).await);
        }
    }
    if start && !r.made.is_empty() {
        let note = Note { note: None };
        if let Err(code) = super::run::start_next(state, claims, voyage_id, note).await {
            info!(voyage_id, %code, "voyage made; start left to the run engine");
        }
    }
    Ok(Json(r))
}

fn store_err(e: String) -> StatusCode {
    warn!("voyage tickets: {e}");
    StatusCode::INTERNAL_SERVER_ERROR
}

async fn load(ctx: &Ctx, voyage_id: &str) -> Result<Voyage, StatusCode> {
    ctx.rows
        .load(&ctx.team, voyage_id)
        .await
        .map_err(store_err)?
        .ok_or(StatusCode::NOT_FOUND)
}

/// What the checks found before anything is made.
#[derive(Default)]
struct Checked {
    checks: Vec<PreCheck>,
    /// Why Create can't go on (the first blocking check that failed).
    blocking: Option<String>,
    fields: Vec<TrackerField>,
    warnings: Vec<String>,
    /// Per Jira project: the story type, epic type and the values to set.
    jira: BTreeMap<String, JiraPlace>,
}

#[derive(Default, Clone)]
struct JiraPlace {
    story_type: String,
    epic_type: Option<String>,
    takes_parent: bool,
    values: BTreeMap<String, Value>,
    points: Option<String>,
}

fn check(c: &mut Checked, text: String, ok: bool, why: String, blocks: bool) {
    if !ok && blocks && c.blocking.is_none() {
        c.blocking = Some(if why.is_empty() {
            text.clone()
        } else {
            why.clone()
        });
    }
    c.checks.push(PreCheck { text, ok, why });
}

fn perm_words(codes: &[String]) -> String {
    codes
        .iter()
        .map(|c| {
            let w = c.replace('_', " ").to_lowercase();
            let mut ch = w.chars();
            ch.next()
                .map(|f| f.to_uppercase().collect::<String>() + ch.as_str())
                .unwrap_or(w)
        })
        .collect::<Vec<_>>()
        .join(", ")
}

async fn run_checks(
    ctx: &Ctx,
    v: &Voyage,
    items: &[&Item],
    targets: &[plan::Target],
    body: &CreateRequest,
) -> Checked {
    let mut c = Checked::default();
    let jira_places: BTreeSet<&str> = targets
        .iter()
        .filter(|t| t.tracker == JIRA)
        .map(|t| t.place.as_str())
        .collect();
    let gh_places: BTreeSet<&str> = targets
        .iter()
        .filter(|t| t.tracker == GITHUB)
        .map(|t| t.place.as_str())
        .collect();
    let titles: Vec<String> = items.iter().map(|i| i.title.clone()).collect();
    let mut same: Vec<(String, String)> = Vec::new();
    let ty = body.issue_type.clone().unwrap_or_default();
    if !jira_places.is_empty() {
        match &ctx.jira {
            None => check(
                &mut c,
                "Jira is connected".into(),
                false,
                ctx.jira_off.clone(),
                true,
            ),
            Some(j) => {
                for p in &jira_places {
                    match j.check(p, &ty, ctx.jira_account.as_deref()).await {
                        Err(e) => check(
                            &mut c,
                            format!("CoderHelm can read {p}"),
                            false,
                            e.reason,
                            true,
                        ),
                        Ok(k) => {
                            let blocking: Vec<String> = k
                                .app_missing
                                .iter()
                                .filter(|m| jira::APP_NEEDS.iter().any(|(n, b)| *b && n == m))
                                .cloned()
                                .collect();
                            check(
                                &mut c,
                                format!("CoderHelm can create issues and links in {p}"),
                                k.app_missing.is_empty(),
                                if k.app_missing.is_empty() {
                                    String::new()
                                } else {
                                    format!("The CoderHelm app lacks {} in {p}. A Jira admin can grant it in the project's permissions.", perm_words(&k.app_missing))
                                },
                                !blocking.is_empty(),
                            );
                            let who = ctx.first_name();
                            match &k.person_missing {
                                Some(m) => check(
                                    &mut c,
                                    format!("{who} can create issues in {p}"),
                                    m.is_empty(),
                                    if m.is_empty() {
                                        String::new()
                                    } else {
                                        format!("{who} lacks {} in {p}.", perm_words(m))
                                    },
                                    true,
                                ),
                                None => check(
                                    &mut c,
                                    format!("{who} can create issues in {p}"),
                                    false,
                                    k.person_why.clone(),
                                    false,
                                ),
                            }
                            let Some((story_id, _)) = k.issue_type.clone() else {
                                check(
                                    &mut c,
                                    format!("{p} has a story type"),
                                    false,
                                    format!("{p} has no issue type CoderHelm can make stories as."),
                                    true,
                                );
                                continue;
                            };
                            let needed = jira::required_fields(&k.fields, &body.fields, p);
                            let mut place = JiraPlace {
                                story_type: story_id,
                                epic_type: k.epic_type.as_ref().map(|e| e.0.clone()),
                                takes_parent: jira::takes_parent(&k.fields),
                                ..JiraPlace::default()
                            };
                            let mut missing = Vec::new();
                            for n in &needed {
                                c.fields.push(TrackerField {
                                    id: n.field.id.clone(),
                                    name: n.field.name.clone(),
                                    required: true,
                                    options: n.field.options.clone(),
                                    value: n.value.clone(),
                                });
                                match (&n.value, &n.problem) {
                                    (_, Some(pr)) => missing.push(pr.clone()),
                                    (None, _) => {
                                        missing.push(format!("{} needs a value.", n.field.name))
                                    }
                                    (Some(val), None) => {
                                        place.values.insert(
                                            n.field.id.clone(),
                                            jira::field_value(&n.field, val),
                                        );
                                    }
                                }
                            }
                            if !needed.is_empty() {
                                check(
                                    &mut c,
                                    format!("{p}'s required fields have values"),
                                    missing.is_empty(),
                                    missing.join(" "),
                                    true,
                                );
                            }
                            match jira::story_points(&k.fields) {
                                Some(f) => place.points = Some(f.id.clone()),
                                None => c.warnings.push(format!(
                                    "Story points can't be set: the field isn't on {p}'s create screen. CoderHelm keeps sizes in the voyage and leaves the field empty. A Jira admin can add it to the screen."
                                )),
                            }
                            if !place.takes_parent {
                                c.warnings.push(format!(
                                    "Stories in {p} can't be put under the epic: the parent field isn't on {p}'s create screen. The epic is made and each story links to it in its text."
                                ));
                            }
                            if v.settings.tracker.jira_epic.is_none()
                                && place.epic_type.is_none()
                                && v.settings
                                    .tracker
                                    .jira_project
                                    .as_deref()
                                    .is_some_and(|x| x.eq_ignore_ascii_case(p))
                            {
                                c.warnings.push(format!(
                                    "{p} has no Epic type: the stories are made without one."
                                ));
                            }
                            match j.find_titles(p, &titles).await {
                                Ok(f) => same.extend(f.into_iter().map(|f| (f.key, f.summary))),
                                Err(e) => c.warnings.push(format!(
                                    "Titles in {p} couldn't be checked: {}",
                                    e.reason
                                )),
                            }
                            c.jira.insert(p.to_string(), place);
                        }
                    }
                }
            }
        }
    }
    if !gh_places.is_empty() {
        match &ctx.github {
            None => check(
                &mut c,
                "GitHub is connected".into(),
                false,
                ctx.github_off.clone(),
                true,
            ),
            Some(g) => {
                let mut private = BTreeMap::new();
                for r in &gh_places {
                    match g.is_private(r).await {
                        Ok(p) => {
                            private.insert(r.to_string(), p);
                            check(
                                &mut c,
                                format!("CoderHelm can open issues in {r}"),
                                true,
                                String::new(),
                                true,
                            );
                        }
                        Err(e) => check(
                            &mut c,
                            format!("CoderHelm can open issues in {r}"),
                            false,
                            e.reason,
                            true,
                        ),
                    }
                    let who = ctx.first_name();
                    match ctx.github_login.as_deref() {
                        Some(login) => match g.permission(r, login).await {
                            Ok(p) => {
                                let ok = matches!(p.as_str(), "admin" | "maintain" | "write" | "triage");
                                check(&mut c, format!("{who} can open issues in {r}"), ok, if ok { String::new() } else { format!("{who} has {p} access to {r}; labels and milestones need triage or more.") }, true);
                            }
                            Err(e) => check(&mut c, format!("{who} can open issues in {r}"), false, e.reason, false),
                        },
                        None => check(&mut c, format!("{who} can open issues in {r}"), false, "No GitHub account is linked to you, so CoderHelm checked only its own access.".into(), false),
                    }
                    match g.find_titles(r, &titles).await {
                        Ok(f) => same.extend(f.into_iter().map(|i| (i.key(), i.title))),
                        Err(e) => c
                            .warnings
                            .push(format!("Titles in {r} couldn't be checked: {}", e.reason)),
                    }
                }
                c.warnings.extend(plan::public_warnings(targets, &private));
            }
        }
    }
    if !targets.is_empty() {
        let hits = plan::same_titles(items, &same);
        let why = hits
            .iter()
            .map(|(id, key)| {
                let n = items
                    .iter()
                    .find(|i| &i.id == id)
                    .map(|i| i.n.as_str())
                    .unwrap_or("");
                format!("{key} has the title of {n}.")
            })
            .collect::<Vec<_>>()
            .join(" ");
        let why = if why.is_empty() {
            why
        } else {
            format!("{why} Link them instead, or make new ones.")
        };
        check(
            &mut c,
            "No ticket with these titles exists already".into(),
            hits.is_empty(),
            why,
            false,
        );
    }
    c
}

/// What making tickets did.
#[derive(Default)]
struct Outcome {
    made: Vec<Made>,
    not_made: Vec<NotMade>,
    links_made: u32,
    warnings: Vec<String>,
}

/// One item's ticket, made once.
#[allow(clippy::too_many_arguments)]
async fn make_one(
    ctx: &Ctx,
    v: &Voyage,
    item: &Item,
    t: &plan::Target,
    place: Option<&JiraPlace>,
    parent: Option<&ParentRef>,
    milestone: Option<u64>,
    closed: bool,
    jira_link: Option<&TicketLink>,
) -> Result<(TicketLink, Option<github::Issue>), TrackerError> {
    let key = vs::claim_key(&v.id, &item.id, t.tracker);
    let marker = vs::marker(&v.id, &item.id, t.tracker);
    let now = ctx.now.timestamp();
    let claim = ctx
        .sync
        .claim(&ctx.team, &key, now)
        .await
        .map_err(|e| TrackerError::new(500, e))?;
    match claim {
        Claim::Made { link } => return Ok((link, None)),
        Claim::New => {}
        Claim::InFlight { since } => {
            // Another try took it: settle it by the ticket's marker.
            let found = find_marker(ctx, t, &marker).await?;
            if let Some(link) = found {
                ctx.sync
                    .made(&ctx.team, &key, &link)
                    .await
                    .map_err(|e| TrackerError::new(500, e))?;
                return Ok((link, None));
            }
            if now - since < IN_FLIGHT_SECS
                || !ctx
                    .sync
                    .retake(&ctx.team, &key, since, now)
                    .await
                    .map_err(|e| TrackerError::new(500, e))?
            {
                return Err(TrackerError::new(
                    409,
                    "Another try is making this ticket now. Try again in a minute.",
                ));
            }
        }
    }
    let made = match t.tracker {
        JIRA => {
            let j = ctx
                .jira
                .as_ref()
                .ok_or_else(|| TrackerError::new(400, ctx.jira_off.clone()))?;
            let place = place.cloned().unwrap_or_default();
            let mut fields = place.values.clone();
            if let Some(p) = &place.points {
                fields.insert(p.clone(), serde_json::json!(jira::points(item.size)));
            }
            let mut text = plan::ticket_text(item);
            let parent_key = parent.and_then(|p| p.jira.clone());
            if !place.takes_parent {
                if let Some(pk) = &parent_key {
                    text.push_str(&format!("\n\nPart of {pk}."));
                }
            }
            let n = jira::NewIssue {
                project: t.place.clone(),
                issue_type_id: place.story_type.clone(),
                summary: item.title.clone(),
                description: text,
                parent: parent_key.filter(|_| place.takes_parent),
                labels: vec![marker.clone()],
                fields,
            };
            j.create(&n).await.map(|(k, _)| {
                (
                    TicketLink {
                        tracker: JIRA.into(),
                        key: k.clone(),
                        url: j.browse(&k),
                        linked: false,
                    },
                    None,
                )
            })
        }
        _ => {
            let g = ctx
                .github
                .as_ref()
                .ok_or_else(|| TrackerError::new(400, ctx.github_off.clone()))?;
            let mut body = plan::github_body(item, &marker);
            if let Some(jl) = jira_link.or(item.ticket.as_ref().filter(|l| l.tracker == JIRA)) {
                body.push_str(&format!("\n\nJira: [{}]({})", jl.key, jl.url));
            }
            let n = github::NewIssue {
                repo: t.place.clone(),
                title: item.title.clone(),
                body,
                labels: Vec::new(),
                milestone: milestone.filter(|_| {
                    parent
                        .and_then(|p| p.github.as_ref())
                        .is_some_and(|p| p.repo == t.place)
                }),
            };
            g.create_issue(&n).await.map(|i| {
                (
                    TicketLink {
                        tracker: GITHUB.into(),
                        key: i.key(),
                        url: i.url.clone(),
                        linked: false,
                    },
                    Some(i),
                )
            })
        }
    };
    match made {
        Ok((link, issue)) => {
            ctx.sync
                .made(&ctx.team, &key, &link)
                .await
                .map_err(|e| TrackerError::new(500, e))?;
            if closed {
                close(ctx, &link).await;
            }
            Ok((link, issue))
        }
        Err(e) => {
            let _ = ctx.sync.release(&ctx.team, &key).await;
            Err(e)
        }
    }
}

async fn find_marker(
    ctx: &Ctx,
    t: &plan::Target,
    marker: &str,
) -> Result<Option<TicketLink>, TrackerError> {
    if t.tracker == JIRA {
        let Some(j) = &ctx.jira else { return Ok(None) };
        Ok(j.find_marker(&t.place, marker).await?.map(|f| TicketLink {
            tracker: JIRA.into(),
            url: j.browse(&f.key),
            key: f.key,
            linked: false,
        }))
    } else {
        let Some(g) = &ctx.github else {
            return Ok(None);
        };
        Ok(g.find_marker(&t.place, marker).await?.map(|i| TicketLink {
            tracker: GITHUB.into(),
            key: i.key(),
            url: i.url,
            linked: false,
        }))
    }
}

async fn close(ctx: &Ctx, link: &TicketLink) {
    let r = if link.tracker == JIRA {
        match &ctx.jira {
            Some(j) => j
                .move_for(&link.key, jira::Moment::Merged)
                .await
                .map(|_| ()),
            None => Ok(()),
        }
    } else {
        match (&ctx.github, common::voyage::parse_github_key(&link.key)) {
            (Some(g), Some((repo, n))) => g.close(&repo, n).await,
            _ => Ok(()),
        }
    };
    if let Err(e) = r {
        warn!(key = %link.key, "voyage ticket not closed: {}", e.reason);
    }
}

/// The voyage's own parent: the epic and the parent issue.
#[derive(Default)]
struct ParentRef {
    jira: Option<String>,
    github: Option<github::Issue>,
}

async fn make_parents(
    ctx: &Ctx,
    v: &mut Voyage,
    targets: &[plan::Target],
    checked: &Checked,
    out: &mut Outcome,
) -> ParentRef {
    let mut p = ParentRef::default();
    let tr = v.settings.tracker.clone();
    let mut changed = false;
    // Jira: the epic, in the voyage's own project.
    if targets.iter().any(|t| t.tracker == JIRA) {
        if let Some(k) = tr.jira_epic.clone() {
            p.jira = Some(k);
        } else if let (Some(j), Some(project)) = (
            &ctx.jira,
            tr.jira_project.as_deref().map(str::to_ascii_uppercase),
        ) {
            if let Some(epic_type) = checked
                .jira
                .get(&project)
                .and_then(|pl| pl.epic_type.clone())
            {
                let key = vs::claim_key(&v.id, vs::PARENT, JIRA);
                let marker = vs::marker(&v.id, vs::PARENT, JIRA);
                let link = match ctx.sync.claim(&ctx.team, &key, ctx.now.timestamp()).await {
                    Ok(Claim::Made { link }) => Some(link.key),
                    Ok(Claim::InFlight { .. }) => j
                        .find_marker(&project, &marker)
                        .await
                        .ok()
                        .flatten()
                        .map(|f| f.key),
                    Ok(Claim::New) => {
                        let n = jira::NewIssue {
                            project: project.clone(),
                            issue_type_id: epic_type,
                            summary: v.title.clone(),
                            description: format!("{}\n\n{}", v.goal.trim(), plan::FOOTER)
                                .trim()
                                .to_string(),
                            parent: None,
                            labels: vec![marker],
                            fields: BTreeMap::new(),
                        };
                        match j.create(&n).await {
                            Ok((k, _)) => {
                                let l = TicketLink {
                                    tracker: JIRA.into(),
                                    url: j.browse(&k),
                                    key: k.clone(),
                                    linked: false,
                                };
                                let _ = ctx.sync.made(&ctx.team, &key, &l).await;
                                Some(k)
                            }
                            Err(e) => {
                                let _ = ctx.sync.release(&ctx.team, &key).await;
                                out.warnings.push(format!("The epic wasn't made: Jira said: {} The stories are made without it.", e.reason));
                                None
                            }
                        }
                    }
                    Err(e) => {
                        warn!("voyage epic claim: {e}");
                        None
                    }
                };
                if let Some(k) = &link {
                    v.settings.tracker.jira_epic = Some(k.clone());
                    changed = true;
                }
                p.jira = link;
            }
        }
    }
    // GitHub: the parent issue, and the milestone.
    if targets.iter().any(|t| t.tracker == GITHUB) {
        if let (Some(g), Some(repo)) = (&ctx.github, tr.github_repo.clone()) {
            if let Some(n) = tr.github_parent {
                p.github = g.get_issue(&repo, n).await.ok();
            } else {
                let key = vs::claim_key(&v.id, vs::PARENT, GITHUB);
                let marker = vs::marker(&v.id, vs::PARENT, GITHUB);
                let issue = match ctx.sync.claim(&ctx.team, &key, ctx.now.timestamp()).await {
                    Ok(Claim::Made { link }) => match common::voyage::parse_github_key(&link.key) {
                        Some((r, n)) => g.get_issue(&r, n).await.ok(),
                        None => None,
                    },
                    Ok(Claim::InFlight { .. }) => {
                        g.find_marker(&repo, &marker).await.ok().flatten()
                    }
                    Ok(Claim::New) => {
                        let mut body = v.goal.trim().to_string();
                        body.push_str(&format!("\n\n{}\n\n<!-- {marker} -->", plan::FOOTER));
                        let n = github::NewIssue {
                            repo: repo.clone(),
                            title: v.title.clone(),
                            body,
                            ..Default::default()
                        };
                        match g.create_issue(&n).await {
                            Ok(i) => {
                                let l = TicketLink {
                                    tracker: GITHUB.into(),
                                    key: i.key(),
                                    url: i.url.clone(),
                                    linked: false,
                                };
                                let _ = ctx.sync.made(&ctx.team, &key, &l).await;
                                Some(i)
                            }
                            Err(e) => {
                                let _ = ctx.sync.release(&ctx.team, &key).await;
                                out.warnings.push(format!("The parent issue wasn't made: GitHub said: {} The issues are made without it.", e.reason));
                                None
                            }
                        }
                    }
                    Err(e) => {
                        warn!("voyage parent claim: {e}");
                        None
                    }
                };
                if let Some(i) = &issue {
                    v.settings.tracker.github_parent = Some(i.number);
                    changed = true;
                }
                p.github = issue;
            }
        }
    }
    if changed {
        if let Err(e) = ctx.rows.save_settings(&ctx.team, &v.id, &v.settings).await {
            warn!("voyage parent not saved: {e}");
        }
    }
    p
}

/// Makes the tickets for `targets`, then their order links.
async fn make_tickets(
    ctx: &Ctx,
    v: &mut Voyage,
    targets: &[plan::Target],
    checked: &Checked,
    closed: &BTreeSet<String>,
) -> Outcome {
    let mut out = Outcome::default();
    let parent = make_parents(ctx, v, targets, checked, &mut out).await;
    let milestone = match (
        &ctx.github,
        v.settings.tracker.github_repo.as_deref(),
        v.settings.tracker.github_milestone.as_deref(),
    ) {
        (Some(g), Some(repo), Some(m)) if targets.iter().any(|t| t.tracker == GITHUB) => {
            match g.milestone(repo, m).await {
                Ok(n) => Some(n),
                Err(e) => {
                    out.warnings.push(format!(
                        "The milestone \"{m}\" couldn't be used: {}",
                        e.reason
                    ));
                    None
                }
            }
        }
        _ => None,
    };
    // Tickets made before (a retry, a switch): their links are made too.
    let mut links: BTreeMap<(String, &'static str), TicketLink> = BTreeMap::new();
    for (k, l) in ctx
        .sync
        .made_for(&ctx.team, &v.id)
        .await
        .unwrap_or_default()
    {
        if let Some((_, item, tracker)) = split_claim(&k) {
            let tr = if tracker == JIRA { JIRA } else { GITHUB };
            links.insert((item.to_string(), tr), l);
        }
    }
    let mut issues: BTreeMap<String, github::Issue> = BTreeMap::new();
    for t in targets {
        let Some(item) = v.items.iter().find(|i| i.id == t.item_id).cloned() else {
            continue;
        };
        let place = checked.jira.get(&t.place);
        match make_one(
            ctx,
            v,
            &item,
            t,
            place,
            Some(&parent),
            milestone,
            closed.contains(&item.id),
            links.get(&(item.id.clone(), JIRA)),
        )
        .await
        {
            Ok((link, issue)) => {
                if let (Some(i), Some(p)) = (&issue, &parent.github) {
                    if let (Some(g), true) = (&ctx.github, i.number != p.number || i.repo != p.repo)
                    {
                        if let Err(e) = g.add_sub_issue(p, i.id).await {
                            out.warnings.push(format!(
                                "{} couldn't be listed under {}: {}",
                                i.key(),
                                p.key(),
                                e.reason
                            ));
                        }
                    }
                }
                if let Some(i) = issue {
                    issues.insert(item.id.clone(), i);
                }
                record_made(ctx, v, &item.id, &link).await;
                out.made.push(Made {
                    item_id: item.id.clone(),
                    key: link.key.clone(),
                    url: link.url.clone(),
                    tracker: t.tracker.into(),
                    linked: link.linked,
                });
                links.insert((item.id.clone(), t.tracker), link);
            }
            Err(e) => out.not_made.push(NotMade {
                item_id: item.id.clone(),
                title: format!("{} {}", item.n, item.title).trim().to_string(),
                tracker: t.tracker.into(),
                reason: format!(
                    "{} said: {}",
                    if t.tracker == JIRA { "Jira" } else { "GitHub" },
                    e.reason
                ),
            }),
        }
    }
    // The order, made after every ticket exists.
    for tracker in [JIRA, GITHUB] {
        let touched: BTreeSet<&str> = targets
            .iter()
            .filter(|t| t.tracker == tracker)
            .map(|t| t.item_id.as_str())
            .collect();
        let mut pairs: Vec<(String, String)> = Vec::new();
        for i in &v.items {
            for d in &i.depends_on {
                if (touched.contains(i.id.as_str()) || touched.contains(d.item.as_str()))
                    && d.item != i.id
                    && v.items
                        .iter()
                        .any(|x| x.id == d.item && x.state != ItemState::Dropped)
                {
                    pairs.push((d.item.clone(), i.id.clone()));
                }
            }
        }
        pairs.sort();
        pairs.dedup();
        for (blocker, blocked) in pairs {
            let (Some(a), Some(b)) = (
                links.get(&(blocker.clone(), tracker)),
                links.get(&(blocked.clone(), tracker)),
            ) else {
                continue;
            };
            let r = if tracker == JIRA {
                match &ctx.jira {
                    Some(j) => j.link(&a.key, &b.key).await,
                    None => continue,
                }
            } else {
                let Some(g) = &ctx.github else { continue };
                let get = |id: &str, l: &TicketLink| {
                    let known = issues.get(id).cloned();
                    let key = l.key.clone();
                    async move {
                        match known {
                            Some(i) => Ok(i),
                            None => {
                                let (r, n) = common::voyage::parse_github_key(&key)
                                    .ok_or_else(|| TrackerError::new(400, "not an issue"))?;
                                g.get_issue(&r, n).await
                            }
                        }
                    }
                };
                match (get(&blocker, a).await, get(&blocked, b).await) {
                    (Ok(x), Ok(y)) => g.add_blocked_by(&y, x.id).await,
                    (Err(e), _) | (_, Err(e)) => Err(e),
                }
            };
            match r {
                Ok(()) => out.links_made += 1,
                Err(e) => out.warnings.push(format!(
                    "The link \"{} before {}\" wasn't made in {}: {} CoderHelm keeps the order either way.",
                    a.key,
                    b.key,
                    if tracker == JIRA { "Jira" } else { "GitHub" },
                    e.reason
                )),
            }
        }
    }
    out
}

/// An item got a ticket: it carries it, its key follows (the old key stays
/// an alias, through the store's `rekey`), and the text is synced from now.
async fn record_made(ctx: &Ctx, v: &mut Voyage, item_id: &str, link: &TicketLink) {
    let Some(i) = v.items.iter_mut().find(|i| i.id == item_id) else {
        return;
    };
    let tr = i.tracker(&v.settings).clone();
    // With both, Jira is the item's ticket and key; GitHub's link is kept in the claim.
    let primary =
        link.tracker == JIRA || !tr.jira || i.ticket.as_ref().is_none_or(|t| t.tracker == GITHUB);
    if !primary {
        return;
    }
    i.ticket = Some(link.clone());
    if i.state == ItemState::Draft {
        i.state = ItemState::Waiting;
    }
    let item = i.clone();
    if let Err(e) = ctx.rows.save_item(&ctx.team, &v.id, &item).await {
        warn!(item_id, "voyage item not saved: {e}");
    }
    if item.key != link.key {
        match ctx.rows.rekey(&ctx.team, &v.id, item_id, &link.key).await {
            Ok(()) => {
                if let Some(i) = v.items.iter_mut().find(|i| i.id == item_id) {
                    let old = std::mem::replace(&mut i.key, link.key.clone());
                    if !i.aliases.contains(&old) {
                        i.aliases.push(old);
                    }
                }
            }
            Err(e) => warn!(item_id, "voyage item not re-keyed: {e}"),
        }
    }
    let text = sync::item_text(&item);
    let snap = sync::snapshot_of(&item, &link.key, &item.title, &text);
    if let Err(e) = ctx
        .sync
        .put_snapshot(&ctx.team, &v.id, item_id, &snap)
        .await
    {
        warn!(item_id, "voyage snapshot not saved: {e}");
    }
}

/// Links items to tickets that exist already (`CreateRequest.link`).
async fn link_existing(ctx: &Ctx, v: &mut Voyage, links: &[LinkTicket], out: &mut Outcome) {
    for l in links {
        let Some(item) = v.items.iter().find(|i| i.id == l.item).cloned() else {
            continue;
        };
        let key = l.key.trim();
        let found: Result<TicketLink, TrackerError> =
            if let Some((repo, n)) = common::voyage::parse_github_key(key) {
                match &ctx.github {
                    None => Err(TrackerError::new(400, ctx.github_off.clone())),
                    Some(g) => g.get_issue(&repo, n).await.map(|i| TicketLink {
                        tracker: GITHUB.into(),
                        key: i.key(),
                        url: i.url,
                        linked: true,
                    }),
                }
            } else if common::order_rules::valid_key(key).is_some() {
                match &ctx.jira {
                    None => Err(TrackerError::new(400, ctx.jira_off.clone())),
                    Some(j) => match j.get(&[key.to_ascii_uppercase()]).await {
                        Ok(f) if !f.is_empty() => Ok(TicketLink {
                            tracker: JIRA.into(),
                            url: j.browse(&f[0].key),
                            key: f[0].key.clone(),
                            linked: true,
                        }),
                        Ok(_) => Err(TrackerError::new(
                            404,
                            format!("{key} doesn't exist, or the app can't see it."),
                        )),
                        Err(e) => Err(e),
                    },
                }
            } else {
                Err(TrackerError::new(
                    400,
                    format!("\"{key}\" isn't a Jira key or a GitHub issue (acme/web#12)."),
                ))
            };
        match found {
            Ok(link) => {
                let ck = vs::claim_key(&v.id, &item.id, &link.tracker);
                if let Err(e) = ctx.sync.made(&ctx.team, &ck, &link).await {
                    warn!("voyage link not recorded: {e}");
                    continue;
                }
                record_made(ctx, v, &item.id, &link).await;
                ctx.decide(&v.id, DecisionKind::Tracker, format!("{} {} linked to {}, which exists already. CoderHelm never rewrites it without asking.", item.n, item.title, link.key), vec![item.id.clone()]).await;
                out.made.push(Made {
                    item_id: item.id.clone(),
                    key: link.key.clone(),
                    url: link.url.clone(),
                    tracker: link.tracker.clone(),
                    linked: true,
                });
            }
            Err(e) => out.not_made.push(NotMade {
                item_id: item.id.clone(),
                title: format!("{} {}", item.n, item.title),
                tracker: if key.contains('#') {
                    GITHUB.into()
                } else {
                    JIRA.into()
                },
                reason: e.reason,
            }),
        }
    }
}

/// Create's work, for a context (tests build their own).
pub async fn create_with(
    ctx: &Ctx,
    voyage_id: &str,
    body: CreateRequest,
) -> Result<CreateResult, StatusCode> {
    let mut v = load(ctx, voyage_id).await?;
    let mut out = Outcome::default();

    // "Keep them in CoderHelm only": the items asked for leave the trackers.
    if body.keep_failed_in_coderhelm && !body.items.is_empty() && !body.dry_run {
        let mut kept = Vec::new();
        for i in v.items.iter_mut().filter(|i| body.items.contains(&i.id)) {
            i.tracker = Some(Tracker::default());
            if i.state == ItemState::Draft {
                i.state = ItemState::Waiting;
            }
            if let Err(e) = ctx.rows.save_item(&ctx.team, &v.id, i).await {
                warn!("voyage item not saved: {e}");
            }
            kept.push((i.id.clone(), format!("{} {}", i.n, i.title)));
        }
        if !kept.is_empty() {
            let names = kept
                .iter()
                .map(|k| k.1.clone())
                .collect::<Vec<_>>()
                .join(", ");
            ctx.decide(
                &v.id,
                DecisionKind::Tracker,
                format!("Kept in CoderHelm only, with CoderHelm keys: {names}."),
                kept.iter().map(|k| k.0.clone()).collect(),
            )
            .await;
        }
        let summary = format!(
            "{} kept in CoderHelm only.",
            if kept.len() == 1 {
                "1 item is".to_string()
            } else {
                format!("{} items are", kept.len())
            }
        );
        let voyage = load(ctx, voyage_id).await?;
        return Ok(CreateResult {
            dry_run: false,
            summary,
            checks: vec![],
            fields: vec![],
            warnings: vec![],
            made: vec![],
            not_made: vec![],
            links_made: 0,
            voyage,
        });
    }

    if !body.dry_run {
        link_existing(ctx, &mut v, &body.link, &mut out).await;
    }
    let linked: BTreeSet<&str> = body.link.iter().map(|l| l.item.as_str()).collect();
    let items: Vec<Item> = plan::included(&v, &body.items, false)
        .into_iter()
        .filter(|i| body.dry_run || !linked.contains(i.id.as_str()))
        .cloned()
        .collect();
    let refs: Vec<&Item> = items.iter().collect();
    let targets = plan::targets(&v, &refs);
    let ty = body.issue_type.clone().unwrap_or_else(|| "Story".into());
    let summary = plan::summary(&v, refs.len(), &targets, &ty);
    let checked = run_checks(ctx, &v, &refs, &targets, &body).await;

    if body.dry_run {
        return Ok(CreateResult {
            dry_run: true,
            summary,
            checks: checked.checks,
            fields: checked.fields,
            warnings: checked.warnings,
            made: vec![],
            not_made: vec![],
            links_made: 0,
            voyage: v,
        });
    }
    if let Some(why) = &checked.blocking {
        for t in &targets {
            let i = refs.iter().find(|i| i.id == t.item_id);
            out.not_made.push(NotMade {
                item_id: t.item_id.clone(),
                title: i
                    .map(|i| format!("{} {}", i.n, i.title))
                    .unwrap_or_default(),
                tracker: t.tracker.into(),
                reason: why.clone(),
            });
        }
    } else {
        let made = make_tickets(ctx, &mut v, &targets, &checked, &BTreeSet::new()).await;
        out.made.extend(made.made);
        out.not_made.extend(made.not_made);
        out.links_made += made.links_made;
        out.warnings.extend(made.warnings);
        // Items with no tracker are made in CoderHelm only: they wait on order.
        for i in v
            .items
            .iter_mut()
            .filter(|i| refs.iter().any(|r| r.id == i.id))
        {
            if i.state == ItemState::Draft && !targets.iter().any(|t| t.item_id == i.id) {
                i.state = ItemState::Waiting;
                if let Err(e) = ctx.rows.save_item(&ctx.team, &v.id, i).await {
                    warn!("voyage item not saved: {e}");
                }
            }
        }
    }
    let mut warnings = checked.warnings;
    warnings.extend(out.warnings);

    if !out.made.is_empty() || !out.not_made.is_empty() {
        let n_made = out.made.iter().filter(|m| !m.linked).count();
        let text = if out.not_made.is_empty() {
            format!("Made {n_made} tickets. {summary}")
        } else {
            format!(
                "Made {n_made} tickets; {} weren't made. {summary}",
                out.not_made.len()
            )
        };
        ctx.decide(
            &v.id,
            DecisionKind::Tracker,
            text.clone(),
            out.made.iter().map(|m| m.item_id.clone()).collect(),
        )
        .await;
        ctx.event(&v.id, "created", "Tickets made".into(), text, "")
            .await;
        let parent_key = v.settings.tracker.jira_epic.clone().or_else(|| {
            let t = &v.settings.tracker;
            t.github_repo
                .as_deref()
                .zip(t.github_parent)
                .and_then(|(r, n)| common::voyage::github_key(r, n))
        });
        let sync_state = SyncState {
            status: if out.not_made.is_empty() {
                "in_sync".into()
            } else {
                "failing".into()
            },
            parent_url: match (&parent_key, &ctx.jira) {
                (Some(k), Some(j)) if !k.contains('#') => j.browse(k),
                (Some(k), _) => common::voyage::parse_github_key(k)
                    .map(|(r, n)| format!("https://github.com/{r}/issues/{n}"))
                    .unwrap_or_default(),
                _ => String::new(),
            },
            parent_key: parent_key.unwrap_or_default(),
            last_change: v.sync.last_change.clone(),
        };
        if let Err(e) = ctx.rows.save_sync(&ctx.team, &v.id, &sync_state).await {
            warn!("voyage sync state not saved: {e}");
        }
    }
    let voyage = load(ctx, voyage_id).await?;
    Ok(CreateResult {
        dry_run: false,
        summary: if out.not_made.is_empty() {
            summary
        } else {
            let made = out.made.len();
            let total = made + out.not_made.len();
            format!(
                "{made} of {total} tickets were made. {} weren't.",
                out.not_made.len()
            )
        },
        checks: checked.checks,
        fields: checked.fields,
        warnings,
        made: out.made,
        not_made: out.not_made,
        links_made: out.links_made,
        voyage,
    })
}

// ── Switching trackers ──────────────────────────────────────────────────────

pub async fn switch_tracker(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    body: SwitchTracker,
) -> Res<Voyage> {
    let ctx = ctx_for(state, claims).await;
    switch_with(&ctx, voyage_id, body).await.map(Json)
}

fn tracker_words(t: &Tracker) -> String {
    match (t.jira, t.github) {
        (true, true) => "Jira and GitHub Issues".into(),
        (true, false) => format!(
            "Jira{}",
            t.jira_project
                .as_deref()
                .map(|p| format!(" ({p})"))
                .unwrap_or_default()
        ),
        (false, true) => format!(
            "GitHub Issues{}",
            t.github_repo
                .as_deref()
                .map(|r| format!(" ({r})"))
                .unwrap_or_default()
        ),
        (false, false) => "CoderHelm only".into(),
    }
}

/// Switches the voyage's tracker (spec 6.4). Nothing is deleted: tickets in
/// the old tracker stay as they are. Open items get tickets in the new one;
/// merged items get closed ones only with `include_merged`. Every switch is
/// a logged decision.
pub async fn switch_with(
    ctx: &Ctx,
    voyage_id: &str,
    body: SwitchTracker,
) -> Result<Voyage, StatusCode> {
    let mut v = load(ctx, voyage_id).await?;
    let old = v.settings.tracker.clone();
    let mut new = body.tracker.clone();
    // A parent made for the voyage before stays its parent.
    if new.jira && new.jira_project == old.jira_project && new.jira_epic.is_none() {
        new.jira_epic = old.jira_epic.clone();
    }
    if new.github && new.github_repo == old.github_repo && new.github_parent.is_none() {
        new.github_parent = old.github_parent;
    }
    v.settings.tracker = new.clone();
    ctx.rows
        .save_settings(&ctx.team, &v.id, &v.settings)
        .await
        .map_err(store_err)?;

    let mut note = format!(
        "Tickets moved from {} to {}. Nothing was deleted",
        tracker_words(&old),
        tracker_words(&new)
    );
    if new.is_coderhelm_only() {
        note.push_str("; CoderHelm stopped following the tickets.");
        let st = SyncState {
            status: "off".into(),
            ..v.sync.clone()
        };
        let _ = ctx.rows.save_sync(&ctx.team, &v.id, &st).await;
        ctx.decide(&v.id, DecisionKind::Tracker, note, vec![]).await;
        return load(ctx, voyage_id).await;
    }
    // Tickets in the new tracker for what doesn't have one there yet.
    let have = ctx
        .sync
        .made_for(&ctx.team, &v.id)
        .await
        .map_err(store_err)?;
    let items: Vec<Item> = plan::included(&v, &[], body.include_merged)
        .into_iter()
        .cloned()
        .collect();
    let refs: Vec<&Item> = items.iter().collect();
    let targets: Vec<plan::Target> = plan::targets(&v, &refs)
        .into_iter()
        .filter(|t| !have.contains_key(&vs::claim_key(&v.id, &t.item_id, t.tracker)))
        .collect();
    let closed: BTreeSet<String> = items
        .iter()
        .filter(|i| i.state == ItemState::Merged)
        .map(|i| i.id.clone())
        .collect();
    let req = CreateRequest::default();
    let checked = run_checks(ctx, &v, &refs, &targets, &req).await;
    if let Some(why) = &checked.blocking {
        note.push_str(&format!(". No tickets were made yet: {why}"));
    } else if !targets.is_empty() {
        // When the item's key was the old tracker's, the new one becomes primary.
        for i in v.items.iter_mut() {
            if i.ticket.as_ref().is_some_and(|t| {
                (t.tracker == JIRA && !new.jira) || (t.tracker == GITHUB && !new.github)
            }) {
                i.ticket = None;
            }
        }
        let made = make_tickets(ctx, &mut v, &targets, &checked, &closed).await;
        note.push_str(&format!(". {} tickets made", made.made.len()));
        if !made.not_made.is_empty() {
            note.push_str(&format!(
                ", {} not made ({})",
                made.not_made.len(),
                made.not_made
                    .iter()
                    .map(|n| n.reason.clone())
                    .collect::<Vec<_>>()
                    .join("; ")
            ));
        }
        if body.include_merged && !closed.is_empty() {
            note.push_str(&format!(
                ", {} of them closed for the record",
                made.made
                    .iter()
                    .filter(|m| closed.contains(&m.item_id))
                    .count()
            ));
        }
    }
    note.push('.');
    ctx.decide(&v.id, DecisionKind::Tracker, note, vec![]).await;
    load(ctx, voyage_id).await
}

// ── Two-way sync: the webhook hooks ─────────────────────────────────────────

/// What a webhook does after the voyage hook.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Hook {
    /// Not a voyage's ticket: the usual handling.
    NotVoyage,
    /// A voyage's ticket: the usual handling goes on (a released item's run).
    Continue,
    /// Handled here (held, deleted, or an edit): nothing else to do.
    Stop,
}

/// Reads a Jira event into a [`Change`].
pub fn jira_change(payload: &Value) -> Option<Change> {
    let issue = payload.get("issue")?;
    let key = issue["key"].as_str()?.to_string();
    let event = payload["webhookEvent"].as_str().unwrap_or("");
    let f = &issue["fields"];
    let items: Vec<&Value> = payload["changelog"]["items"]
        .as_array()
        .map(|a| a.iter().collect())
        .unwrap_or_default();
    let changed = |name: &str| {
        items.iter().any(|i| {
            i["field"]
                .as_str()
                .is_some_and(|x| x.eq_ignore_ascii_case(name))
        })
    };
    let all = items.is_empty();
    let label_added = items.iter().find(|i| i["field"] == "labels").and_then(|i| {
        let from: BTreeSet<&str> = i["fromString"]
            .as_str()
            .unwrap_or("")
            .split_whitespace()
            .collect();
        i["toString"]
            .as_str()
            .unwrap_or("")
            .split_whitespace()
            .find(|l| !from.contains(l))
            .map(str::to_string)
    });
    Some(Change {
        tracker: JIRA.into(),
        key,
        title: f["summary"]
            .as_str()
            .filter(|_| all || changed("summary"))
            .map(str::to_string),
        text: (all || changed("description"))
            .then(|| match &f["description"] {
                Value::String(t) => Some(t.clone()),
                Value::Null => None,
                d => Some(common::jira_text::adf_text(d)),
            })
            .flatten(),
        status: f["status"]["name"].as_str().map(str::to_string),
        assignee: f["assignee"]["displayName"]
            .as_str()
            .filter(|_| all || changed("assignee"))
            .map(str::to_string),
        sprint: items
            .iter()
            .find(|i| i["field"] == "Sprint")
            .and_then(|i| i["toString"].as_str())
            .map(str::to_string),
        deleted: event.contains("deleted"),
        label_added,
        by: payload["user"]["displayName"]
            .as_str()
            .unwrap_or("")
            .to_string(),
        by_coderhelm: payload["self_generated"] == true,
    })
}

/// Reads a GitHub `issues` event into a [`Change`].
pub fn github_change(payload: &Value) -> Option<Change> {
    let issue = &payload["issue"];
    let repo = payload["repository"]["full_name"].as_str()?;
    let key = common::voyage::github_key(repo, issue["number"].as_u64()?)?;
    let action = payload["action"].as_str().unwrap_or("");
    let edited = action == "edited";
    Some(Change {
        tracker: GITHUB.into(),
        key,
        title: (edited && payload["changes"]["title"].is_object())
            .then(|| issue["title"].as_str().unwrap_or("").to_string()),
        text: (edited && payload["changes"]["body"].is_object())
            .then(|| issue["body"].as_str().unwrap_or("").to_string()),
        status: matches!(action, "closed" | "reopened")
            .then(|| issue["state"].as_str().unwrap_or("").to_string()),
        assignee: (action == "assigned").then(|| {
            payload["assignee"]["login"]
                .as_str()
                .unwrap_or("")
                .to_string()
        }),
        sprint: None,
        deleted: action == "deleted",
        label_added: (action == "labeled")
            .then(|| payload["label"]["name"].as_str().unwrap_or("").to_string()),
        by: payload["sender"]["login"]
            .as_str()
            .unwrap_or("")
            .to_string(),
        by_coderhelm: crate::routes::github_webhook::is_coderhelm_user(&payload["sender"]),
    })
}

/// One change applied to its item: what [`sync::decide`] said, done.
pub async fn on_change(ctx: &Ctx, c: &Change) -> Hook {
    let Ok(Some((voyage_id, item_id))) = ctx.rows.find_by_ticket(&ctx.team, &c.key).await else {
        return Hook::NotVoyage;
    };
    let Ok(Some(mut v)) = ctx.rows.load(&ctx.team, &voyage_id).await else {
        return Hook::NotVoyage;
    };
    let Some(mut item) = v.items.iter().find(|i| i.id == item_id).cloned() else {
        return Hook::NotVoyage;
    };
    let last = ctx
        .sync
        .snapshot(&ctx.team, &voyage_id, &item_id)
        .await
        .ok()
        .flatten();
    let actions = sync::decide(
        &item,
        last.as_ref(),
        c,
        v.settings.on_conflict,
        v.settings.on_deleted,
        &ctx.trigger_label,
    );
    let tn = if c.tracker == GITHUB {
        "GitHub"
    } else {
        "Jira"
    };
    let who = if c.by.is_empty() {
        "Someone".to_string()
    } else {
        c.by.clone()
    };
    let mut save = false;
    let mut hook = Hook::Stop;
    let mut snap = last.clone().unwrap_or_default();
    for a in actions {
        match a {
            Action::Title(t) => {
                ctx.event(
                    &voyage_id,
                    "ticket_changed",
                    format!("{who} renamed {} in {tn}", c.key),
                    format!("Now \"{t}\". The next round reads it."),
                    &item_id,
                )
                .await;
                item.title = t;
                save = true;
            }
            Action::Brief(b) => {
                ctx.event(
                    &voyage_id,
                    "ticket_changed",
                    format!("{who} edited {} in {tn}", c.key),
                    "The next round reads the new text.".into(),
                    &item_id,
                )
                .await;
                item.brief = b;
                save = true;
            }
            Action::Propose(n) | Action::Conflict(n) => {
                let _ = ctx.sync.add_needs(&ctx.team, &voyage_id, &n).await;
                ctx.event(
                    &voyage_id,
                    "ticket_changed",
                    n.title.clone(),
                    n.text.clone(),
                    &item_id,
                )
                .await;
            }
            Action::Status(st) => {
                snap.status = st.clone();
                let line = format!("{who} moved {} to {st} in {tn}.", c.key);
                ctx.event(
                    &voyage_id,
                    "ticket_changed",
                    line.clone(),
                    String::new(),
                    &item_id,
                )
                .await;
                let mut s = v.sync.clone();
                s.last_change = format!("Last change from {tn}: {line}");
                let _ = ctx.rows.save_sync(&ctx.team, &voyage_id, &s).await;
                v.sync = s;
            }
            Action::Assignee(a) => {
                snap.assignee = a.clone();
                // Set in the tracker: not a give by the assignee.
                if item.assignee != a {
                    item.assigned_by = String::new();
                    // Someone else in the tracker: whoever it is now
                    // answers afresh, and a yes to the old person doesn't
                    // carry over.
                    item.assignee_id = String::new();
                    item.assigned_by_id = String::new();
                    item.accept = Default::default();
                    item.accept_print = String::new();
                    item.decline_reason = String::new();
                }
                item.assignee = a;
                save = true;
            }
            Action::Sprint(sp) => {
                snap.sprint = sp.clone();
                ctx.event(
                    &voyage_id,
                    "ticket_changed",
                    format!("{who} moved {} to {sp} in {tn}.", c.key),
                    String::new(),
                    &item_id,
                )
                .await;
            }
            Action::RemoveAndTell(n) => {
                item.state = ItemState::Dropped;
                save = true;
                let _ = ctx.sync.add_needs(&ctx.team, &voyage_id, &n).await;
                ctx.decide(&voyage_id, DecisionKind::Drop, format!("{} was deleted in {tn}: {} {} left the plan and its order rules were dropped. Merged code stays.", c.key, item.n, item.title), vec![item_id.clone()]).await;
            }
            Action::Recreate => {
                let ck = vs::claim_key(&voyage_id, &item_id, &c.tracker);
                let _ = ctx.sync.forget(&ctx.team, &ck).await;
                item.ticket = None;
                if let Some(i) = v.items.iter_mut().find(|i| i.id == item_id) {
                    i.ticket = None;
                }
                let targets: Vec<plan::Target> = plan::targets(&v, &[&item])
                    .into_iter()
                    .filter(|t| t.tracker == c.tracker)
                    .collect();
                let checked =
                    run_checks(ctx, &v, &[&item], &targets, &CreateRequest::default()).await;
                let made = make_tickets(ctx, &mut v, &targets, &checked, &BTreeSet::new()).await;
                let text = match made.made.first() {
                    Some(m) => {
                        format!("{} was deleted in {tn} and made again as {}.", c.key, m.key)
                    }
                    None => format!(
                        "{} was deleted in {tn} and couldn't be made again: {}",
                        c.key,
                        made.not_made
                            .first()
                            .map(|n| n.reason.clone())
                            .unwrap_or_default()
                    ),
                };
                ctx.decide(
                    &voyage_id,
                    DecisionKind::Tracker,
                    text,
                    vec![item_id.clone()],
                )
                .await;
                return Hook::Stop;
            }
            Action::Hold { comment } => {
                hold(ctx, c, &comment).await;
                ctx.event(
                    &voyage_id,
                    "ticket_changed",
                    format!("{who} added the trigger label to {} early", c.key),
                    "Held until its order is met.".into(),
                    &item_id,
                )
                .await;
                return Hook::Stop;
            }
            Action::Nothing(why) => {
                info!(key = %c.key, why, "voyage ticket event");
                // A label on a released item starts its run the usual way.
                if c.label_added.is_some() {
                    hook = Hook::Continue;
                }
            }
        }
    }
    if c.label_added.is_some() && hook == Hook::Stop && sync::hold_reason(&item).is_none() {
        hook = Hook::Continue;
    }
    if save {
        if let Err(e) = ctx.rows.save_item(&ctx.team, &voyage_id, &item).await {
            warn!(key = %c.key, "voyage item not saved after a ticket change: {e}");
        }
        let text = c.text.clone().unwrap_or(snap.text.clone());
        let title = c.title.clone().unwrap_or(item.title.clone());
        let fresh = sync::snapshot_of(&item, &c.key, &title, &text);
        snap = Snapshot {
            status: snap.status,
            assignee: snap.assignee,
            sprint: snap.sprint,
            ..fresh
        };
    }
    let _ = ctx
        .sync
        .put_snapshot(&ctx.team, &voyage_id, &item_id, &snap)
        .await;
    hook
}

/// Takes an early trigger label off and says why.
async fn hold(ctx: &Ctx, c: &Change, comment: &str) {
    if c.tracker != GITHUB {
        return;
    }
    let (Some(g), Some((repo, n))) = (&ctx.github, common::voyage::parse_github_key(&c.key)) else {
        return;
    };
    if let Some(l) = &c.label_added {
        if let Err(e) = g.remove_label(&repo, n, l).await {
            warn!(key = %c.key, "early label not removed: {}", e.reason);
        }
    }
    let said = match g.thread(&repo, n) {
        Ok(t) => common::conversation::speak(
            &t,
            None,
            &common::conversation::Say::note("voyage-hold", comment),
            chrono::Utc::now().timestamp_millis(),
        )
        .await
        .map(|_| ()),
        Err(e) => Err(e.reason),
    };
    if let Err(e) = said {
        warn!(key = %c.key, "hold comment not posted: {e}");
    }
}

/// The Jira webhook's hook: called for every issue event.
pub async fn on_jira_event(state: &AppState, team: &str, payload: &Value) -> Hook {
    let Some(c) = jira_change(payload) else {
        return Hook::NotVoyage;
    };
    let rows = rows_for(state);
    if !matches!(rows.find_by_ticket(team, &c.key).await, Ok(Some(_))) {
        return Hook::NotVoyage;
    }
    let ctx = hook_ctx(state, team, rows).await;
    on_change(&ctx, &c).await
}

/// The GitHub webhook's hook: called for every `issues` event.
pub async fn on_github_issue(state: &AppState, team: &str, payload: &Value) -> Hook {
    let Some(c) = github_change(payload) else {
        return Hook::NotVoyage;
    };
    let rows = rows_for(state);
    if !matches!(rows.find_by_ticket(team, &c.key).await, Ok(Some(_))) {
        return Hook::NotVoyage;
    }
    let ctx = hook_ctx(state, team, rows).await;
    on_change(&ctx, &c).await
}

async fn hook_ctx(state: &AppState, team: &str, rows: Arc<dyn VoyageRows>) -> Ctx {
    let ((jira, jira_off, trigger_label), (github, github_off)) =
        tokio::join!(jira_for(state, team), github_for(state, team));
    Ctx {
        team: team.to_string(),
        user: "coderhelm".into(),
        user_name: "CoderHelm".into(),
        rows,
        sync: Arc::new(PlansSync::of(state)),
        jira,
        jira_off,
        jira_account: None,
        github,
        github_off,
        github_login: None,
        trigger_label,
        now: chrono::Utc::now(),
    }
}

#[cfg(test)]
#[path = "tickets_tests.rs"]
mod tests;
