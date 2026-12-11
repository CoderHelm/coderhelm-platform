//! When CoderHelm starts a ticket a person gives it: now, or after another
//! ticket merges (or reaches staging or production).
//!
//! There is no second store and no second wait. "After ACME-9 merges" is an
//! order rule like any other (`common::order_rules`, with its loop check), and
//! the ticket is held the way every order rule holds one: the worker's
//! `order_gate` sets the run `awaiting_change`, `change_wait` sends it on when
//! the rules hold. What is here is the one action around them:
//!
//! - [`give_with`]: the rule and the give together. A refused rule starts
//!   nothing, and a give that fails takes the rule back.
//! - [`POST /api/foryou/give/start`](change_start): a ticket already given:
//!   start it now, or wait on something else. The waiting run is read again at
//!   once.
//! - [`POST /api/navigator/items/:key/give-back`](give_back): CoderHelm lets
//!   go of the ticket.

use std::future::Future;
use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Extension, Json,
};
use common::course_model::{Condition, RuleKind};
use common::course_state::{self, Compare, Facts};
use common::order_rules::{
    self, Blocker, Draft, Rule, RuleError, RuleStore, Source, StartChange, Tri,
};
use serde::Deserialize;
use serde_json::{json, Value};
use tracing::warn;

use super::course::{rule_refusal, rules_store};
use super::foryou_link::user_of;
use crate::models::Claims;
use crate::AppState;

pub type Refusal = (StatusCode, Json<Value>);

fn refuse(code: StatusCode, msg: &str) -> Refusal {
    (code, Json(json!({ "error": msg })))
}

/// The other ticket, and how far it must get first.
#[derive(Debug, Clone, Deserialize)]
pub struct StartAfter {
    pub ticket: String,
    /// `merged` when not said.
    #[serde(default)]
    pub condition: Option<Condition>,
}

/// When the person asked for the ticket to start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Start {
    /// As the order already says: its rules hold it, or it starts now.
    Keep,
    /// Now: the order rules that hold it are removed.
    Now,
    /// After this rule holds, in place of the ones that hold it now.
    After(Box<Rule>),
}

/// What a request asked for, validated.
pub fn start_of(
    key: &str,
    after: Option<&StartAfter>,
    start_now: bool,
    by: &str,
    now: i64,
) -> Result<Start, Refusal> {
    match (after, start_now) {
        (Some(_), true) => Err(refuse(
            StatusCode::BAD_REQUEST,
            "Choose one: start now, or start after another ticket.",
        )),
        (None, true) => Ok(Start::Now),
        (None, false) => Ok(Start::Keep),
        (Some(a), false) => order_rules::draft_to_rule(
            &Draft {
                subject_key: key.to_string(),
                kind: Some(RuleKind::StartAfter),
                object_key: Some(a.ticket.clone()),
                condition: a.condition,
                ..Draft::default()
            },
            Source::Person,
            true,
            by,
            now,
        )
        .map(|r| Start::After(Box::new(r)))
        .map_err(rule_refusal),
    }
}

/// What a change of the start reads and writes.
pub struct Order<'a> {
    pub store: &'a dyn RuleStore,
    pub facts: &'a dyn Facts,
    pub cmp: &'a dyn Compare,
    pub team: &'a str,
    pub now: i64,
}

/// What the change did, and what the ticket waits on after it.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Changed {
    pub change: StartChange,
    /// The person asked to wait for something that has happened already.
    pub met: Option<String>,
    pub waits: Vec<Blocker>,
}

impl Order<'_> {
    async fn rules(&self) -> Result<Vec<Rule>, RuleError> {
        self.store
            .read(self.team)
            .await
            .map(|s| s.rules)
            .map_err(RuleError::Store)
    }

    async fn held(&self, rules: &[Rule], key: &str) -> Vec<Blocker> {
        course_state::start_blockers(self.facts, self.cmp, self.team, rules, key, self.now).await
    }

    /// The start rules that hold `key` now.
    pub async fn waits(&self, key: &str) -> Result<Vec<Blocker>, RuleError> {
        Ok(self.held(&self.rules().await?, key).await)
    }

    async fn sprint(&self) -> Vec<String> {
        self.facts
            .sprint(self.team)
            .await
            .ok()
            .flatten()
            .and_then(|s| s.fresh_keys(self.now).map(<[String]>::to_vec))
            .unwrap_or_default()
    }

    /// Changes when `key` starts. Nothing is written when it is refused.
    pub async fn change(&self, key: &str, start: &Start) -> Result<Changed, RuleError> {
        let rules = match (self.rules().await, start) {
            (Ok(r), _) => r,
            // A plain give is not stopped by rules that can't be read: the
            // run reads them itself when it starts.
            (Err(e), Start::Keep) => {
                warn!(team_id = self.team, error = %e.message(), "Give: the order rules couldn't be read");
                return Ok(Changed::default());
            }
            (Err(e), _) => return Err(e),
        };
        let held = self.held(&rules, key).await;
        let drop: Vec<String> = held.iter().map(|b| b.rule_id.clone()).collect();
        let sprint = self.sprint().await;
        let write = |after: Option<Rule>| {
            let (drop, sprint) = (&drop, &sprint);
            async move {
                order_rules::change_start(self.store, self.team, key, after.as_ref(), drop, sprint)
                    .await
            }
        };
        match start {
            Start::Keep => Ok(Changed {
                waits: held,
                ..Changed::default()
            }),
            Start::Now => Ok(Changed {
                change: write(None).await?,
                ..Changed::default()
            }),
            Start::After(rule) => {
                if self.held(std::slice::from_ref(rule), key).await.is_empty() {
                    return Ok(Changed {
                        met: Some(self.met_words(rule).await),
                        change: write(None).await?,
                        waits: Vec::new(),
                    });
                }
                let change = write(Some(rule.as_ref().clone())).await?;
                // Judged again on what is stored now: what the run will read.
                let waits = self.held(&self.rules().await?, key).await;
                Ok(Changed {
                    change,
                    met: None,
                    waits,
                })
            }
        }
    }

    async fn met_words(&self, rule: &Rule) -> String {
        let other = rule.object_key.as_deref().unwrap_or("");
        let code = self
            .facts
            .merged_prs(self.team, other)
            .await
            .map_or(true, |p| !p.is_empty());
        if !code {
            return format!("{other} is done in Jira");
        }
        match rule.condition.unwrap_or(Condition::Merged) {
            Condition::Merged => format!("{other} has merged already"),
            Condition::OnStaging => format!("{other} is in staging already"),
            Condition::InProduction => format!("{other} is in production already"),
        }
    }

    /// Takes a change back. `false`: it couldn't be, and the person is told.
    pub async fn undo(&self, changed: &Changed) -> bool {
        let sprint = self.sprint().await;
        match order_rules::undo_start(self.store, self.team, &changed.change, &sprint).await {
            Ok(()) => true,
            Err(e) => {
                warn!(team_id = self.team, error = %e.message(), "Give: the order change wasn't taken back");
                false
            }
        }
    }
}

/// The order change and the give as one action: the change first (refused, it
/// starts nothing), then `begin` (told what the ticket waits for), and when
/// `begin` fails the change is taken back.
pub async fn give_with<F, Fut>(
    order: &Order<'_>,
    key: &str,
    start: &Start,
    begin: F,
) -> Result<Changed, Refusal>
where
    F: FnOnce(String) -> Fut,
    Fut: Future<Output = Result<(), Refusal>>,
{
    let changed = order.change(key, start).await.map_err(rule_refusal)?;
    if let Err((code, Json(mut v))) = begin(waits_words(&changed.waits)).await {
        if !order.undo(&changed).await {
            let said = v["error"].as_str().unwrap_or_default().to_string();
            v["error"] = json!(format!(
                "{said} The order you chose for {key} stayed: remove it in Navigator if you don't want it."
            ));
        }
        return Err((code, Json(v)));
    }
    Ok(changed)
}

/// "ACME-9 to merge and ACME-7 to reach staging", or nothing.
pub fn waits_words(waits: &[Blocker]) -> String {
    waits
        .iter()
        .map(|w| w.waits_for.clone())
        .collect::<Vec<_>>()
        .join(" and ")
}

/// Each thing the ticket waits on, for the page.
pub fn waits_json(waits: &[Blocker]) -> Value {
    waits
        .iter()
        .map(|w| {
            json!({
                "rule_id": w.rule_id,
                "ticket": w.object_key,
                "waits_for": w.waits_for,
                "unknown": match &w.met {
                    Tri::Unknown(why) => json!(why),
                    _ => Value::Null,
                },
            })
        })
        .collect()
}

/// What can't be told about the waits, said where the person decides.
fn unknown_words(waits: &[Blocker]) -> String {
    waits
        .iter()
        .find_map(|w| match &w.met {
            Tri::Unknown(why) => Some(format!(" It can't be told yet: {why}.")),
            _ => None,
        })
        .unwrap_or_default()
}

/// The words the person hears after a give.
pub fn given_message(key: &str, changed: &Changed, plan_first: bool) -> String {
    if !changed.waits.is_empty() {
        let then = if plan_first {
            "then plans it by itself and asks for your OK before it codes"
        } else {
            "then starts by itself"
        };
        return format!(
            "CoderHelm has {key}. It waits for {}, {then}.{}",
            waits_words(&changed.waits),
            unknown_words(&changed.waits)
        );
    }
    match &changed.met {
        Some(met) => format!("{met}, so CoderHelm starts {key} now. You stay the owner."),
        None => format!("CoderHelm picked up {key}. You stay the owner."),
    }
}

// ── The Jira links behind the rules ─────────────────────────────────────────

/// Right after a change is written: a rule read from a Jira link, or written
/// to Jira as one, isn't read back from there while the link is still in the
/// last sprint read.
pub async fn links_ignored(state: &AppState, team: &str, change: &StartChange) {
    for r in &change.removed {
        super::course::ignore_link(state, team, r).await;
    }
}

/// The change stands: the links CoderHelm wrote for the rules that went are
/// taken away, and the new rule is written as one. A link a person made in
/// Jira stays there. Never a failure: the order is kept either way.
pub async fn links_written(state: &AppState, claims: &Claims, change: &StartChange) {
    for r in &change.removed {
        if r.source != Source::JiraLink && r.jira_sync == "written" {
            super::course::jira_link(state, claims, r, false).await;
        }
    }
    if let Some(r) = &change.added {
        super::course::unignore_link(state, &claims.team_id, r).await;
        let (sync, _) = super::course::jira_link(state, claims, r, true).await;
        if !sync.is_empty() {
            let store = rules_store(state);
            if let Err(e) = order_rules::set_jira_sync(&store, &claims.team_id, &r.id, &sync).await
            {
                warn!(error = %e.message(), "Give: the Jira link's state wasn't kept");
            }
        }
    }
}

// ── The ticket's run ────────────────────────────────────────────────────────

/// Where the ticket's newest run is, for a change of its start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Where {
    /// No run, or only finished ones.
    NotStarted,
    /// Held by the order rules.
    Held { run_id: String },
    /// Waiting on a change its plan found it needs; no rule of a person's.
    NeedsChange { run_id: String, waits_for: String },
    /// At work.
    Started { run_id: String },
}

/// [`Where`], from the run's status and what it waits on.
pub fn place(run_id: &str, status: &str, waiting_change: &str) -> Where {
    let run_id = run_id.to_string();
    if status == common::run_status::AWAITING_CHANGE {
        return match common::change_wait::Dependency::from_json(waiting_change) {
            Some(d) if d.rule_id.is_empty() => Where::NeedsChange {
                run_id,
                waits_for: d.waiting_for(),
            },
            _ => Where::Held { run_id },
        };
    }
    if common::ticket_stage::run_is_active(status) {
        return Where::Started { run_id };
    }
    Where::NotStarted
}

/// The ticket's newest run, read now.
pub async fn run_of(state: &AppState, team: &str, key: &str) -> Result<Where, Refusal> {
    let items = super::trigger_gate::ticket_runs(state, team, key)
        .await
        .map_err(|e| {
            warn!(error = %e, "Give: the ticket's runs couldn't be read");
            refuse(
                StatusCode::INTERNAL_SERVER_ERROR,
                "The ticket's run couldn't be read. Try again.",
            )
        })?;
    let g = |i: &std::collections::HashMap<String, AttributeValue>, k: &str| {
        i.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let Some(newest) = items.iter().max_by_key(|i| g(i, "run_id")) else {
        return Ok(Where::NotStarted);
    };
    Ok(place(
        &g(newest, "run_id"),
        &g(newest, "status"),
        &g(newest, common::change_wait::FIELD),
    ))
}

/// Asks the worker to read the team's waiting runs again now, the way a merge
/// or a deploy does. A check that isn't sent leaves the 15-minute sweep.
pub async fn check_waiting(state: &AppState, team: &str) -> bool {
    let check =
        crate::models::WorkerMessage::ChangeWaitCheck(common::messages::ChangeWaitCheckMessage {
            team_id: team.to_string(),
            repo: String::new(),
            pr: 0,
        });
    match super::github_webhook::send_to_queue(state, &state.config.ticket_queue_url, &check).await
    {
        Ok(_) => true,
        Err(e) => {
            warn!(team_id = team, error = ?e, "Waiting runs weren't asked to read the order again");
            false
        }
    }
}

// ── Routes ──────────────────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
pub struct ChangeBody {
    pub key: String,
    /// Wait on this instead. Not said: start now.
    #[serde(default)]
    pub start_after: Option<StartAfter>,
}

/// Why a change of the start can't reach the run, in words.
fn too_late(key: &str, at: &Where) -> Option<String> {
    match at {
        Where::Started { .. } => Some(format!(
            "CoderHelm has already started {key}, so its order no longer holds it. To stop it, use Give back."
        )),
        Where::NeedsChange { waits_for, .. } => Some(format!(
            "CoderHelm's plan for {key} needs a change that isn't there yet. It waits for {waits_for} and goes on by itself."
        )),
        _ => None,
    }
}

/// POST /api/foryou/give/start: changes when a ticket CoderHelm already has
/// starts.
pub async fn change_start(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<ChangeBody>,
) -> Result<Json<Value>, Refusal> {
    let denied = |c| refuse(c, "Your role can't change the order of work.");
    claims.require_role(1).map_err(denied)?;
    let team = claims.team_id.as_str();
    let key = order_rules::valid_key(&body.key)
        .ok_or_else(|| refuse(StatusCode::BAD_REQUEST, "That isn't a ticket key."))?;
    let now = chrono::Utc::now().timestamp();
    let start = start_of(
        &key,
        body.start_after.as_ref(),
        body.start_after.is_none(),
        &user_of(&claims),
        now,
    )?;
    let at = run_of(&state, team, &key).await?;
    if let Some(why) = too_late(&key, &at) {
        return Err(refuse(StatusCode::CONFLICT, &why));
    }
    // No run yet: only a ticket on its way to one is started by this.
    if at == Where::NotStarted {
        let table = &state.config.settings_table_name;
        let given = common::foryou::read_given(&state.dynamo, table, team, &key).await;
        if !given.is_some_and(|g| now - g.given_at <= common::foryou::GIVE_WINDOW_SECS) {
            return Err(refuse(
                StatusCode::CONFLICT,
                &format!("CoderHelm doesn't have {key}. Give it first."),
            ));
        }
    }
    let store = rules_store(&state);
    let facts = super::course_hooks::facts(&state);
    let cmp = super::course::compare(&state, team).await;
    let order = Order {
        store: &store,
        facts: &facts,
        cmp: &cmp,
        team,
        now,
    };
    let changed = order.change(&key, &start).await.map_err(rule_refusal)?;
    links_ignored(&state, team, &changed.change).await;
    let held = matches!(at, Where::Held { .. });
    let checked = if held {
        check_waiting(&state, team).await
    } else {
        true
    };
    links_written(&state, &claims, &changed.change).await;
    super::course::forget_all(&state, team).await;
    super::foryou::person_changed(&state, &claims).await;
    Ok(Json(json!({
        "state": if changed.waits.is_empty() { "starting" } else { "waiting" },
        "ticket": key,
        "waits": waits_json(&changed.waits),
        "met": changed.met,
        "message": change_message(&key, &changed, checked),
    })))
}

fn change_message(key: &str, changed: &Changed, checked: bool) -> String {
    if !changed.waits.is_empty() {
        return format!(
            "{key} now waits for {}. CoderHelm starts it by itself then.{}",
            waits_words(&changed.waits),
            unknown_words(&changed.waits)
        );
    }
    let when = if checked { "now" } else { "within 15 minutes" };
    match &changed.met {
        Some(met) => format!("{met}, so CoderHelm starts {key} {when}."),
        None => format!("CoderHelm starts {key} {when}."),
    }
}

/// How long a give may take to become a run (its Jira event has to arrive).
/// Until then there is nothing to stop, and stopping would be undone by it.
const STARTING_SECS: i64 = 120;

/// POST /api/navigator/items/:key/give-back: CoderHelm lets go of a ticket.
/// Its run is closed (a pull request it opened stays open) and it is no longer
/// given. Order rules stay: they are about the ticket, not about who does it.
pub async fn give_back(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(key): Path<String>,
) -> Result<Json<Value>, Refusal> {
    let denied = |c| refuse(c, "Your role can't stop runs.");
    claims.require_role(1).map_err(denied)?;
    let team = claims.team_id.as_str();
    let table = &state.config.settings_table_name;
    let key = order_rules::valid_key(&key)
        .ok_or_else(|| refuse(StatusCode::BAD_REQUEST, "That isn't a ticket key."))?;
    let given = common::foryou::read_given(&state.dynamo, table, team, &key).await;
    let at = run_of(&state, team, &key).await?;
    let now = chrono::Utc::now().timestamp();
    let run = match &at {
        Where::Held { run_id } | Where::NeedsChange { run_id, .. } | Where::Started { run_id } => {
            Some(run_id.clone())
        }
        Where::NotStarted => None,
    };
    let Some(run_id) = run else {
        let Some(g) = given else {
            return Err(refuse(
                StatusCode::NOT_FOUND,
                &format!("CoderHelm doesn't have {key}."),
            ));
        };
        if just_given(&g, now) {
            return Err(refuse(
                StatusCode::CONFLICT,
                &format!("CoderHelm is just picking up {key}. Try again in a minute."),
            ));
        }
        drop_given(&state, team, &key).await?;
        super::course::forget_all(&state, team).await;
        super::foryou::person_changed(&state, &claims).await;
        return Ok(Json(json!({
            "ticket": key,
            "message": format!("CoderHelm no longer has {key}."),
        })));
    };
    let (code, Json(closed)) = super::run_close::close_run(
        State(state.clone()),
        Extension(claims.clone()),
        Path(run_id.clone()),
        Some(Json(super::run_close::CloseBody {
            reason: Some("Given back from CoderHelm".into()),
            close_pr: false,
        })),
    )
    .await
    .map_err(|c| refuse(c, "The run couldn't be stopped. Try again."))?;
    if !code.is_success() {
        return Err(refuse(
            code,
            closed["message"]
                .as_str()
                .unwrap_or("The run couldn't be stopped. Try again."),
        ));
    }
    drop_given(&state, team, &key).await?;
    super::course::forget_all(&state, team).await;
    super::foryou::person_changed(&state, &claims).await;
    let message = match at {
        Where::Started { .. } => {
            format!("CoderHelm stopped working on {key}. A pull request it opened stays open.")
        }
        _ => format!("Cancelled: CoderHelm won't start {key}."),
    };
    Ok(Json(
        json!({"ticket": key, "run_id": run_id, "message": message}),
    ))
}

/// Given so recently that its run may still be on its way.
fn just_given(g: &common::foryou::Given, now: i64) -> bool {
    now - g.given_at < STARTING_SECS
}

async fn drop_given(state: &AppState, team: &str, key: &str) -> Result<(), Refusal> {
    common::foryou::delete_given(&state.dynamo, &state.config.settings_table_name, team, key)
        .await
        .map_err(|e| {
            warn!(error = %e, "Give back: the give wasn't removed");
            refuse(
                StatusCode::INTERNAL_SERVER_ERROR,
                "That couldn't be saved. Try again.",
            )
        })
}

#[cfg(test)]
mod tests;
