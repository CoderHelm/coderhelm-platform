//! A plan grown up: any plan can become a voyage, in place. The carry-over
//! itself is [`common::voyage_from_plan`]; this reads the plan's rows,
//! writes the voyage over them (the task rows become item rows, the plan row
//! becomes the voyage row last, so a failure halfway leaves a plan), logs
//! the plan's history as decisions and moves its order rules to the
//! voyage's. Owner: the model builder.

use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::{http::StatusCode, Json};
use common::voyage::Voyage;
use common::voyage_from_plan as fp;
use common::voyage_store as store;
use tracing::warn;

use super::{internal, name_of, order_store, status_of, view, voyages};
use crate::models::Claims;
use crate::routes::voyages::FromPlan;
use crate::AppState;

type Row = std::collections::HashMap<String, AttributeValue>;

/// The plan row and its task rows, exactly (no other plan whose id starts
/// the same).
async fn plan_rows(
    state: &AppState,
    team: &str,
    plan_id: &str,
) -> Result<Option<(Row, Vec<Row>)>, String> {
    let own = format!("PLAN#{plan_id}");
    let (items, _) = common::paged::all_pages(
        |start| {
            let q = state
                .dynamo
                .query()
                .table_name(&state.config.plans_table_name)
                .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
                .expression_attribute_values(":pk", AttributeValue::S(team.to_string()))
                .expression_attribute_values(":p", AttributeValue::S(own.clone()))
                .set_exclusive_start_key(start);
            async move {
                let out = q
                    .send()
                    .await
                    .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())?;
                Ok::<_, String>((out.items.unwrap_or_default(), out.last_evaluated_key))
            }
        },
        50,
    )
    .await?;
    let sk = |r: &Row| {
        r.get("sk")
            .and_then(|v| v.as_s().ok())
            .cloned()
            .unwrap_or_default()
    };
    let task_prefix = format!("{own}#TASK#");
    let plan = items.iter().find(|r| sk(r) == own).cloned();
    let tasks = items
        .iter()
        .filter(|r| sk(r).starts_with(&task_prefix))
        .cloned()
        .collect();
    Ok(plan.map(|p| (p, tasks)))
}

pub async fn turn(
    state: &Arc<AppState>,
    claims: &Claims,
    plan_id: &str,
    body: FromPlan,
) -> Result<Json<Voyage>, StatusCode> {
    if plan_id.is_empty()
        || plan_id.len() > 64
        || !plan_id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    let Some((plan, tasks)) = plan_rows(state, &claims.team_id, plan_id)
        .await
        .map_err(internal)?
    else {
        return Err(StatusCode::NOT_FOUND);
    };
    let p = fp::plan_in(&plan, &tasks);
    if p.kind == common::voyage::KIND {
        return Err(StatusCode::CONFLICT);
    }
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let (mut v, decisions) = fp::to_voyage(
        &p,
        body.title.as_deref(),
        &claims.sub,
        &name_of(claims),
        &now,
    );
    let s = voyages(state);
    let team = &claims.team_id;
    // Items with no ticket get a HELM key; a ticket's key is kept.
    store::ensure_keys(&s, team, &mut v)
        .await
        .map_err(internal)?;
    for m in &v.milestones {
        store::save_milestone(&s, team, &v.id, m)
            .await
            .map_err(|e| status_of(&e))?;
    }
    for src in &v.sources {
        store::save_source(&s, team, &v.id, src)
            .await
            .map_err(|e| status_of(&e))?;
    }
    for item in &v.items {
        store::save_item(&s, team, &v.id, item)
            .await
            .map_err(|e| status_of(&e))?;
    }
    // Last: the plan's row becomes the voyage's.
    store::save_head(&s, team, &v)
        .await
        .map_err(|e| status_of(&e))?;
    for d in decisions {
        if let Err(e) = store::add_decision(&s, team, &v.id, d).await {
            warn!(voyage_id = %v.id, error = %e, "Could not carry a plan decision");
        }
    }
    // The plan's waits were order rules (`plan-<plan>-<task>`): they become
    // the voyage's, one per edge, the old ones removed in the same sync.
    match store::sync_rules(&order_store(state), team, &v, &|_| None).await {
        Ok(left_out) => {
            for (r, why) in left_out {
                warn!(voyage_id = %v.id, rule = %r.id, why = %why.message(), "A plan wait is not kept as an order rule");
            }
        }
        Err(e) => {
            warn!(voyage_id = %v.id, error = %e.message(), "Plan waits not moved to the voyage")
        }
    }
    Ok(Json(view(state, claims, &v.id).await?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fake_aws;
    use common::order_rules::RuleStore;
    use common::voyage::{ItemState, VoyageState};
    use serde_json::json;

    const TEAM: &str = "TEAM#acme";

    fn claims() -> Claims {
        serde_json::from_value(json!({
            "sub": "USER#dana", "team_id": TEAM, "email": "dana@acme.example",
            "role": "member", "github_login": "dana-ortiz", "exp": 4_000_000_000u64, "iat": 1u64,
        }))
        .unwrap()
    }

    /// The task signal's number is the plan chat's own: if its "2-5 tasks"
    /// changes, the suggestion's number changes with it.
    #[test]
    fn the_task_signal_is_the_plan_chats_own_number() {
        let chat = include_str!("../routes/plans.rs");
        let want = format!("2-{} tasks is ideal", fp::PLAN_IDEAL_MAX_TASKS);
        assert!(chat.contains(&want), "{want}");
    }

    #[tokio::test]
    async fn a_plan_becomes_a_voyage_in_place() {
        let f = fake_aws::start().await;
        let st = fake_aws::state_all_tables(&f.url);
        let t = &st.config.plans_table_name;
        f.store.put(
            t,
            &[
                ("pk", json!(TEAM)),
                ("sk", json!("PLAN#P1")),
                ("plan_id", json!("P1")),
                ("title", json!("Saved addresses")),
                ("description", json!("Shoppers keep addresses.")),
                ("repo", json!("acme/api")),
                ("chat_id", json!("CH1")),
                ("status", json!("running")),
            ],
        );
        f.store.put(
            t,
            &[
                ("pk", json!(TEAM)),
                ("sk", json!("PLAN#P1#TASK#T1")),
                ("task_id", json!("T1")),
                ("plan_id", json!("P1")),
                ("title", json!("Store addresses")),
                ("status", json!("filed")),
                ("state", json!("working")),
                ("run_id", json!("R1")),
                ("jira_ticket_key", json!("ACME-12")),
                ("run_ids", json!("R1")),
            ],
        );
        f.store.put(
            t,
            &[
                ("pk", json!(TEAM)),
                ("sk", json!("PLAN#P1#TASK#T2")),
                ("task_id", json!("T2")),
                ("plan_id", json!("P1")),
                ("title", json!("Pick one")),
                ("status", json!("draft")),
                ("depends_on", json!("T1")),
            ],
        );
        // Another plan whose id starts the same is left alone.
        f.store.put(
            t,
            &[
                ("pk", json!(TEAM)),
                ("sk", json!("PLAN#P10")),
                ("plan_id", json!("P10")),
                ("title", json!("Other")),
            ],
        );
        let v = turn(&st, &claims(), "P1", FromPlan::default())
            .await
            .unwrap()
            .0;
        assert_eq!(v.id, "P1");
        assert_eq!(v.state, VoyageState::Breakdown);
        assert_eq!(v.made_from_plan.as_ref().unwrap().chat_id, "CH1");
        assert_eq!(v.items.len(), 2);
        assert_eq!(v.items[0].key, "ACME-12");
        assert_eq!(v.items[0].state, ItemState::Running);
        assert_eq!(v.items[0].run_id, "R1");
        assert!(v.items[1].key.starts_with("HELM-"), "{}", v.items[1].key);
        assert_eq!(v.recent_decisions[0].text, "Made from plan Saved addresses");
        // In place: the rows keep what other code wrote on them.
        let head = f.store.get(t, TEAM, "PLAN#P1").unwrap();
        assert_eq!(head["kind"], "voyage");
        assert_eq!(head["chat_id"], "CH1");
        let task = f.store.get(t, TEAM, "PLAN#P1#TASK#T1").unwrap();
        assert_eq!(task["run_ids"], "R1");
        // The wait is one voyage rule now.
        let rules = order_store(&st).read(TEAM).await.unwrap().rules;
        assert_eq!(rules.len(), 1);
        assert_eq!(rules[0].id, "plan-P1-T2-T1");
        assert_eq!(rules[0].object_key.as_deref(), Some("ACME-12"));
        // Twice is refused; a missing plan is not found.
        assert_eq!(
            turn(&st, &claims(), "P1", FromPlan::default())
                .await
                .unwrap_err(),
            StatusCode::CONFLICT
        );
        assert_eq!(
            turn(&st, &claims(), "P9", FromPlan::default())
                .await
                .unwrap_err(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            turn(&st, &claims(), "P#1", FromPlan::default())
                .await
                .unwrap_err(),
            StatusCode::BAD_REQUEST
        );
        // The other plan is still a plan.
        assert!(f
            .store
            .get(t, TEAM, "PLAN#P10")
            .unwrap()
            .get("kind")
            .is_none());
    }
}
