//! Voyages synced with a Jira epic, from the worker: the 15-minute read
//! that catches what no webhook brought (`common::voyage_sync::epic_run`),
//! and the run-state moves a ticket owes after a run started, opened its
//! pull request or merged.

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
