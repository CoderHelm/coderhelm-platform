//! Where the runs of a list run, for its rows: read from the run records the
//! list already holds, with the team's machines read once, and only when a
//! machine had a part in one of them. Never a read per row.

use std::collections::BTreeMap;

use aws_sdk_dynamodb::types::AttributeValue;
use common::local_runs::place::{uses_machine, Placed, RunningNow, ATTRS};
use common::local_runs::store::Device;
use runner_api::machines::RunPlace;
use tracing::warn;

use super::run_search::Item;
use crate::models::Claims;
use crate::AppState;

/// Who looks at the list.
pub struct Who {
    team: String,
    user: String,
    admin: bool,
}

impl Who {
    pub fn of(claims: &Claims) -> Self {
        Who {
            team: claims.team_id.clone(),
            user: claims.sub.clone(),
            admin: super::local_runs::dash::is_admin(claims),
        }
    }

    /// The team's machines, or none when they can't be read: a row then says
    /// "machine" where it would say "Mac".
    pub async fn devices(&self, state: &AppState) -> Vec<Device> {
        match super::local_runs::tables(state).devices(&self.team).await {
            Ok(d) => d,
            Err(e) => {
                warn!(team_id = %self.team, error = %e, "Run places: machines not read");
                Vec::new()
            }
        }
    }

    /// The same, read only when a machine had a part in one of `placed`.
    pub async fn devices_for(
        &self,
        state: &AppState,
        placed: impl IntoIterator<Item = &Placed>,
    ) -> Vec<Device> {
        if placed.into_iter().any(|p| uses_machine(&p.facts)) {
            self.devices(state).await
        } else {
            Vec::new()
        }
    }

    pub fn sees(&self, placed: &Placed, devices: &[Device]) -> RunPlace {
        placed.seen_by(devices, &self.user, self.admin)
    }

    pub fn running(&self, placed: &[Placed], devices: &[Device]) -> RunningNow {
        RunningNow::count(placed, devices, &self.user)
    }
}

/// Every run's place by its id; a run whose place isn't known has none.
pub async fn places<'a>(
    state: &AppState,
    claims: &Claims,
    runs: impl IntoIterator<Item = &'a Item>,
) -> BTreeMap<String, RunPlace> {
    let placed: Vec<(String, Placed)> = runs
        .into_iter()
        .filter_map(|r| {
            let id = r.get("run_id")?.as_s().ok()?.clone();
            Some((id, Placed::of_item(r)?))
        })
        .collect();
    let who = Who::of(claims);
    let devices = who.devices_for(state, placed.iter().map(|(_, p)| p)).await;
    placed
        .iter()
        .map(|(id, p)| (id.clone(), who.sees(p, &devices)))
        .collect()
}

/// The same for runs known by id only, read together.
pub async fn places_of(
    state: &AppState,
    claims: &Claims,
    ids: &[String],
) -> BTreeMap<String, RunPlace> {
    if ids.is_empty() {
        return BTreeMap::new();
    }
    let runs = super::prs::run_items(state, &claims.team_id, ids).await;
    places(state, claims, &runs).await
}

/// The team's runs at work now, one read per status
/// (`common::pr_view::RUN_ACTIVE`), together. `None` when one failed: a
/// count that misses some is not said.
pub async fn at_work(state: &AppState, team_id: &str) -> Option<Vec<Placed>> {
    let found = futures::future::join_all(
        common::pr_view::RUN_ACTIVE
            .iter()
            .map(|status| of_status(state, team_id, status)),
    )
    .await;
    let mut out = Vec::new();
    for r in found {
        match r {
            Ok(items) => out.extend(items.iter().filter_map(Placed::of_item)),
            Err(e) => {
                warn!(team_id, error = %e, "Run places: runs at work not read");
                return None;
            }
        }
    }
    Some(out)
}

async fn of_status(state: &AppState, team_id: &str, status: &str) -> Result<Vec<Item>, String> {
    let p = common::dynamo_projection::Projection::of(ATTRS.iter().copied());
    let mut out = Vec::new();
    let mut start = None;
    loop {
        let page = state
            .dynamo
            .query()
            .table_name(&state.config.runs_table_name)
            .index_name("status-index")
            .key_condition_expression("team_id = :tid AND begins_with(status_run_id, :p)")
            .expression_attribute_values(":tid", AttributeValue::S(team_id.to_string()))
            .expression_attribute_values(":p", AttributeValue::S(format!("{status}#")))
            .projection_expression(&p.expression)
            .set_expression_attribute_names(Some(p.names.clone()))
            .set_exclusive_start_key(start.take())
            .send()
            .await
            .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())?;
        out.extend(page.items().iter().cloned());
        match page.last_evaluated_key().filter(|k| !k.is_empty()) {
            Some(k) => start = Some(k.clone()),
            None => return Ok(out),
        }
    }
}
