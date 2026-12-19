//! The team's Jira epics in Voyages, from the gateway: what the Voyages
//! list says about them ([`discovery_for`], which also asks the worker for
//! the first read), Jira's "created" event for a new epic ([`on_jira_event`]),
//! and the admin setting on the Jira data source. The decisions and the
//! reads are [`common::voyage_sync::epic_discover`]; the worker's sweep
//! reads every team's epics (`worker::passes::voyage_epic_sync`).
//!
//! The team's Jira record (`JIRA#config`) keeps:
//! - `epics_to_voyages`: "Bring Jira epics into Voyages" (on when missing);
//! - `epics_state`, `epics_text`, `epics_read_at`, `epics_found`: where the
//!   last read left off ([`Stored`]);
//! - `epics_asked_at`: when the gateway last asked the worker for a read.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use common::voyage_sync::epic_discover::{self as discover, EpicDiscovery, Setup, Stored};
use common::voyage_sync::epic_run::Ports;
use serde_json::Value;
use tracing::{info, warn};

use super::tickets::Ctx;
use crate::AppState;

/// How long the gateway waits before asking the worker again for a read
/// that hasn't finished.
const ASK_AGAIN_SECS: i64 = 120;

type Item = HashMap<String, AttributeValue>;

fn text(i: &Item, k: &str) -> String {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

/// The team's setting, app and last read, from its Jira record.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TeamEpics {
    pub on: bool,
    /// The CoderHelm app is set up (its trigger and secret).
    pub app: bool,
    pub default_project: String,
    pub last: Stored,
    pub asked_at: String,
}

/// Reads [`TeamEpics`] off the team's `JIRA#config` (none: Jira isn't
/// connected).
pub fn team_epics(item: Option<&Item>) -> TeamEpics {
    let Some(i) = item else {
        return TeamEpics::default();
    };
    TeamEpics {
        on: setting_on(i),
        app: text(i, "create_ticket_url").starts_with("https://")
            && !text(i, "forge_secret").is_empty(),
        default_project: text(i, "default_project"),
        last: Stored {
            state: text(i, "epics_state"),
            text: text(i, "epics_text"),
            read_at: text(i, "epics_read_at"),
            found: i
                .get("epics_found")
                .and_then(|v| v.as_n().ok())
                .and_then(|n| n.parse().ok())
                .unwrap_or(0),
        },
        asked_at: text(i, "epics_asked_at"),
    }
}

/// "Bring Jira epics into Voyages": on unless an admin turned it off.
pub fn setting_on(i: &Item) -> bool {
    i.get("epics_to_voyages")
        .and_then(|v| v.as_bool().ok())
        .copied()
        .unwrap_or(true)
}

async fn config(state: &AppState, team: &str) -> Option<Item> {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.jira_config_table_name)
        .key("pk", AttributeValue::S(team.into()))
        .key(
            "sk",
            AttributeValue::S(common::live::jira_app::JIRA_CONFIG_SK.into()),
        )
        .send()
        .await
        .ok()
        .and_then(|r| r.item)
}

/// The projects turned on under Settings, Integrations, Jira.
async fn project_rows(state: &AppState, team: &str) -> Vec<(String, bool)> {
    crate::routes::course::team_projects(state, team)
        .await
        .into_iter()
        .map(|(k, _)| (k, true))
        .collect()
}

/// Whether the gateway should ask the worker for a read now: the page
/// says "reading" and nobody asked in the last [`ASK_AGAIN_SECS`].
pub fn should_ask(d: &EpicDiscovery, asked_at: &str, now: chrono::DateTime<chrono::Utc>) -> bool {
    if d.state != "reading" {
        return false;
    }
    match chrono::DateTime::parse_from_rfc3339(asked_at) {
        Ok(t) => (now - t.with_timezone(&chrono::Utc)).num_seconds() >= ASK_AGAIN_SECS,
        Err(_) => true,
    }
}

/// What the Voyages list says about the team's Jira epics. While the
/// first read hasn't finished, the worker is asked for it (at most every
/// [`ASK_AGAIN_SECS`]).
pub async fn discovery_for(
    state: &AppState,
    team: &str,
    voyage_projects: &[String],
) -> EpicDiscovery {
    let item = config(state, team).await;
    let t = team_epics(item.as_ref());
    let projects = discover::projects_in_use_keys(
        &project_rows(state, team).await,
        &t.default_project,
        voyage_projects,
    );
    let d = discover::discovery(t.on, t.app, &projects, &t.last);
    let now = chrono::Utc::now();
    if should_ask(&d, &t.asked_at, now) && claim_ask(state, team, &t.asked_at, now).await {
        super::run::nudge(state, team, DISCOVER, "", "").await;
    }
    d
}

/// The worker's trigger for a read of the team's epics.
pub const DISCOVER: &str = "discover_epics";

/// Records that the gateway asked, only if nobody else did since `seen`
/// (two pages polling at once ask once).
async fn claim_ask(
    state: &AppState,
    team: &str,
    seen: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> bool {
    let at = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let mut u = state
        .dynamo
        .update_item()
        .table_name(&state.config.jira_config_table_name)
        .key("pk", AttributeValue::S(team.into()))
        .key(
            "sk",
            AttributeValue::S(common::live::jira_app::JIRA_CONFIG_SK.into()),
        )
        .update_expression("SET epics_asked_at = :now")
        .expression_attribute_values(":now", AttributeValue::S(at));
    u = if seen.is_empty() {
        u.condition_expression("attribute_exists(pk) AND attribute_not_exists(epics_asked_at)")
    } else {
        u.condition_expression("epics_asked_at = :seen")
            .expression_attribute_values(":seen", AttributeValue::S(seen.into()))
    };
    u.send().await.is_ok()
}

/// After an admin turns the setting on: the next look reads at once.
pub async fn turned_on(state: &AppState, team: &str) {
    let r = state
        .dynamo
        .update_item()
        .table_name(&state.config.jira_config_table_name)
        .key("pk", AttributeValue::S(team.into()))
        .key(
            "sk",
            AttributeValue::S(common::live::jira_app::JIRA_CONFIG_SK.into()),
        )
        .update_expression("REMOVE epics_state, epics_text, epics_asked_at")
        .send()
        .await;
    if let Err(e) = r {
        warn!(team, error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "Jira epics read not reset");
    }
    super::run::nudge(state, team, DISCOVER, "", "").await;
}

/// Jira's event for a new issue: a new open epic in a project the team
/// uses becomes its voyage now (the sweep would bring it in later).
pub async fn on_jira_event(state: &AppState, team: &str, payload: &Value) {
    if discover::created_epic(payload).is_none() {
        return;
    }
    let item = config(state, team).await;
    let t = team_epics(item.as_ref());
    if !t.on || !t.app {
        return;
    }
    let rows = super::tickets::rows_for(state);
    let voyages = rows.all(team).await.unwrap_or_default();
    let setup = Setup {
        on: t.on,
        projects: discover::projects_in_use(
            &project_rows(state, team).await,
            &t.default_project,
            &voyages,
        ),
        ..Setup::default()
    };
    let ctx = super::tickets::hook_ctx(state, team, rows).await;
    if let Some(id) = on_created_with(&ctx, &setup, payload).await {
        info!(team, voyage = %id, "A new Jira epic became a voyage");
    }
}

/// [`on_jira_event`] on a context: the voyage's id when one was made.
pub async fn on_created_with(ctx: &Ctx, setup: &Setup, payload: &Value) -> Option<String> {
    let p = Ports {
        team: &ctx.team,
        rows: ctx.rows.as_ref(),
        sync: ctx.sync.as_ref(),
        jira: ctx.jira.as_ref(),
        jira_off: &ctx.jira_off,
        by: "coderhelm",
        by_name: "CoderHelm",
        now: ctx.now,
    };
    discover::on_created(&p, setup, payload).await
}

#[cfg(test)]
#[path = "epic_discover_tests.rs"]
mod tests;
