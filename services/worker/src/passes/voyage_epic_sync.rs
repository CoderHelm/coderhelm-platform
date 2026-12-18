//! Voyages synced with a Jira epic, from the worker: the 15-minute read
//! that catches what no webhook brought (`common::voyage_sync::epic_run`),
//! the run-state moves a ticket owes after a run started, opened its
//! pull request or merged, and bringing the team's open Jira epics into
//! Voyages (`common::voyage_sync::epic_discover`) on the sweep and when the
//! gateway asks for the first read.

use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use common::voyage_sync::dynamo::DynamoSync;
use common::voyage_sync::epic::Source;
use common::voyage_sync::epic_run::{self, Ports};
use common::voyage_sync::jira::ForgeJira;
use common::voyage_sync::store::StoreRows;
use tracing::{info, warn};

use crate::WorkerState;

fn rows(state: &WorkerState) -> StoreRows {
    StoreRows {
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
    }
}

fn sync(state: &WorkerState) -> DynamoSync {
    DynamoSync {
        dynamo: state.dynamo.clone(),
        table: state.config.plans_table_name.clone(),
    }
}

/// The team's Jira app (its create-ticket trigger and secret), when set up.
async fn jira(state: &WorkerState, team: &str) -> Option<ForgeJira> {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.jira_config_table_name)
        .key("pk", AttributeValue::S(team.into()))
        .key("sk", AttributeValue::S("JIRA#config".into()))
        .send()
        .await
        .ok()?
        .item?;
    let get = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let (url, secret) = (get("create_ticket_url"), get("forge_secret"));
    if !url.starts_with("https://") || secret.is_empty() {
        return None;
    }
    Some(ForgeJira::new(
        Arc::new(common::mcp_remote::http::GuardedHttps),
        &url,
        &secret,
        &get("site_url"),
    ))
}

const NO_APP: &str = "Jira is connected without the CoderHelm app, which reads the epic. Add the app from Settings, Integrations, Jira.";

/// Reads every synced epic of `team` that is due ([`epic_run::due`]).
pub async fn sweep_team(state: &WorkerState, team: &str) {
    let r = rows(state);
    let Ok(list) = common::voyage_store::list(r.voyages.as_ref(), team).await else {
        return;
    };
    let now = chrono::Utc::now();
    // Moves owed (an item started by the sweep itself) for every synced
    // voyage; a whole read only for the ones due.
    for v in list.iter().filter(|v| {
        v.settings.tracker.jira_epic.is_some()
            && !epic_run::due(v, now)
            && common::voyage_sync::store::syncs(v)
    }) {
        push(state, team, &v.id).await;
    }
    let due: Vec<String> = list
        .iter()
        .filter(|v| epic_run::due(v, now))
        .map(|v| v.id.clone())
        .collect();
    if due.is_empty() {
        return;
    }
    let s = sync(state);
    let j = jira(state, team).await;
    let p = Ports {
        team,
        rows: &r,
        sync: &s,
        jira: j.as_ref(),
        jira_off: NO_APP,
        by: "coderhelm",
        by_name: "CoderHelm",
        now,
    };
    for id in due {
        let src = Source {
            trigger: "periodic".into(),
            ..Source::default()
        };
        match epic_run::reconcile(&p, &id, &src, false).await {
            Ok(rep) if rep.added + rep.changed > 0 => {
                info!(team, voyage = %id, added = rep.added, changed = rep.changed, "Epic sync caught up")
            }
            Ok(_) => {}
            Err(e) => warn!(team, voyage = %id, "Epic sync read: {e}"),
        }
    }
}

/// The run-state moves the voyage's tickets owe, after an advance.
pub async fn push(state: &WorkerState, team: &str, voyage_id: &str) {
    let r = rows(state);
    let s = sync(state);
    let Some(j) = jira(state, team).await else {
        return;
    };
    let p = Ports {
        team,
        rows: &r,
        sync: &s,
        jira: Some(&j),
        jira_off: NO_APP,
        by: "coderhelm",
        by_name: "CoderHelm",
        now: chrono::Utc::now(),
    };
    if let Err(e) = epic_run::push_moves(&p, voyage_id).await {
        warn!(team, voyage = %voyage_id, "Epic sync moves: {e}");
    }
}

// ── The team's Jira epics in Voyages ────────────────────────────────────────

/// Rounds one read may take to bring every open epic in (each makes at most
/// `epic_discover::PER_ROUND`); the rest wait for the next sweep.
const ROUNDS: usize = 8;

fn n_of(i: &std::collections::HashMap<String, AttributeValue>, k: &str) -> u32 {
    i.get(k)
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse().ok())
        .unwrap_or(0)
}

/// Brings the team's open Jira epics into Voyages when the team has the
/// CoderHelm Jira app and the setting on: when due, or now (`force`, the
/// gateway asking for the first read). Writes where the read left off on
/// the team's Jira record.
pub async fn discover_team(state: &WorkerState, team: &str, force: bool) {
    use common::voyage_sync::epic_discover::{self as d, Setup, Stored};
    let Some(item) = state
        .dynamo
        .get_item()
        .table_name(&state.config.jira_config_table_name)
        .key("pk", AttributeValue::S(team.into()))
        .key("sk", AttributeValue::S("JIRA#config".into()))
        .send()
        .await
        .ok()
        .and_then(|r| r.item)
    else {
        return;
    };
    let text = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let on = item
        .get("epics_to_voyages")
        .and_then(|v| v.as_bool().ok())
        .copied()
        .unwrap_or(true);
    if !on {
        return;
    }
    let Some(j) = jira(state, team).await else {
        return;
    };
    let r = rows(state);
    let voyages = common::voyage_store::list(r.voyages.as_ref(), team)
        .await
        .unwrap_or_default();
    let project_rows: Vec<(String, bool)> = super::followups::project_rows(state, team)
        .await
        .into_iter()
        .map(|(k, _, on)| (k, on))
        .collect();
    let setup = Setup {
        on,
        projects: d::projects_in_use(&project_rows, &text("default_project"), &voyages),
        last: Stored {
            state: text("epics_state"),
            text: text("epics_text"),
            read_at: text("epics_read_at"),
            found: n_of(&item, "epics_found"),
        },
        force,
    };
    let s = sync(state);
    let p = Ports {
        team,
        rows: &r,
        sync: &s,
        jira: Some(&j),
        jira_off: NO_APP,
        by: "coderhelm",
        by_name: "CoderHelm",
        now: chrono::Utc::now(),
    };
    let Some(out) = d::sweep(&p, &setup, ROUNDS).await else {
        return;
    };
    info!(team, state = %out.state, found = out.found, "Jira epics read for Voyages");
    let mut u = state
        .dynamo
        .update_item()
        .table_name(&state.config.jira_config_table_name)
        .key("pk", AttributeValue::S(team.into()))
        .key("sk", AttributeValue::S("JIRA#config".into()))
        .update_expression(
            "SET epics_state = :s, epics_text = :t, epics_found = :f, epics_read_at = :r",
        )
        .expression_attribute_values(":s", AttributeValue::S(out.state.clone()))
        .expression_attribute_values(":t", AttributeValue::S(out.text.clone()))
        .expression_attribute_values(":f", AttributeValue::N(out.found.to_string()))
        .expression_attribute_values(":r", AttributeValue::S(out.read_at.clone()));
    // Only while the team still has its Jira record.
    u = u.condition_expression("attribute_exists(pk)");
    if let Err(e) = u.send().await {
        warn!(team, error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "Jira epics read not recorded");
    }
}

/// Teams with the CoderHelm Jira app set up: a scan of the Jira config
/// table's `JIRA#config` rows, every page.
pub async fn teams_with_jira(state: &WorkerState) -> Result<Vec<String>, String> {
    let mut out = std::collections::BTreeSet::new();
    let mut start = None;
    loop {
        let r = state
            .dynamo
            .scan()
            .table_name(&state.config.jira_config_table_name)
            .filter_expression("sk = :c AND attribute_exists(create_ticket_url)")
            .expression_attribute_values(":c", AttributeValue::S("JIRA#config".into()))
            .projection_expression("pk")
            .set_exclusive_start_key(start.take())
            .send()
            .await
            .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())?;
        for i in r.items() {
            if let Some(pk) = i.get("pk").and_then(|v| v.as_s().ok()) {
                out.insert(pk.clone());
            }
        }
        match r.last_evaluated_key() {
            Some(k) if !k.is_empty() => start = Some(k.clone()),
            _ => break,
        }
    }
    Ok(out.into_iter().collect())
}
