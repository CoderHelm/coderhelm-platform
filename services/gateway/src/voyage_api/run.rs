//! Voyages running: approvals, pause and resume, start next, replan and the
//! one-click actions; and the project manager's parts of a voyage (forecast,
//! needs you, lanes, since yesterday, risks, capacity) through [`enrich`] and
//! [`capacity`]. Owner: the run builder.

#![allow(unused_variables)]

use std::sync::Arc;

use axum::{http::StatusCode, Json};
use common::voyage::{DecisionKind, Event, ItemState, Voyage, VoyageState};
use common::voyage_run::replan::{self, Applied, Effect, Refused};
use common::voyage_run::{self as voyage_run, gates, rows};
use common::voyage_store::{self as store, DynamoVoyages, StoreError, VoyageStore};

use crate::models::Claims;
use crate::routes::voyages::*;
use crate::AppState;

type Res<T> = Result<Json<T>, StatusCode>;

fn run_store(state: &AppState) -> DynamoVoyages {
    DynamoVoyages {
        dynamo: state.dynamo.clone(),
        plans_table: state.config.plans_table_name.clone(),
        settings_table: state.config.settings_table_name.clone(),
        jira_config_table: state.config.jira_config_table_name.clone(),
    }
}

fn who(claims: &Claims) -> String {
    claims
        .github_login
        .clone()
        .filter(|l| !l.is_empty())
        .unwrap_or_else(|| claims.email.split('@').next().unwrap_or("").to_string())
}

fn now_iso() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

fn refusal(r: Refused) -> StatusCode {
    match r {
        Refused::NotFound => StatusCode::NOT_FOUND,
        Refused::Bad(_) => StatusCode::BAD_REQUEST,
        Refused::Conflict(_) => StatusCode::CONFLICT,
    }
}

fn store_err(e: StoreError) -> StatusCode {
    match e {
        StoreError::NotFound => StatusCode::NOT_FOUND,
        StoreError::Conflict => StatusCode::CONFLICT,
        StoreError::Refused(_) => StatusCode::CONFLICT,
        StoreError::Store(e) => {
            tracing::error!(error = %e, "Voyage store");
            StatusCode::INTERNAL_SERVER_ERROR
        }
    }
}

async fn load(state: &AppState, claims: &Claims, id: &str) -> Result<Voyage, StatusCode> {
    store::load(&run_store(state), &claims.team_id, id)
        .await
        .map_err(|e| store_err(StoreError::Store(e)))?
        .ok_or(StatusCode::NOT_FOUND)
}

/// Writes what a press changed: the voyage row's state, every item that
/// changed, the decision and the event; then the caller's effects.
async fn commit(
    state: &Arc<AppState>,
    claims: &Claims,
    before: &Voyage,
    after: &Voyage,
    a: &Applied,
) -> Result<(), StatusCode> {
    let s = run_store(state);
    let team = &claims.team_id;
    if before.state != after.state
        || before.started_at != after.started_at
        || before.owner != after.owner
    {
        let st = after.state;
        let started = after.started_at.clone();
        let (owner, owner_name) = (after.owner.clone(), after.owner_name.clone());
        store::patch(&s, team, &after.id, |v| {
            v.state = st;
            v.started_at = started.clone();
            // Only fills an owner a voyage had none of (one brought in from
            // a Jira epic); never takes a voyage from its owner.
            if v.owner.is_empty() {
                v.owner = owner.clone();
                v.owner_name = owner_name.clone();
            }
        })
        .await
        .map_err(store_err)?;
    }
    for it in &after.items {
        if before.items.iter().find(|b| b.id == it.id) != Some(it) {
            store::save_item(&s, team, &after.id, it)
                .await
                .map_err(store_err)?;
        }
    }
    let at = now_iso();
    if let Some(d) = replan::decision(a, "", &claims.sub, &who(claims), &at) {
        let _ = store::add_decision(&s, team, &after.id, d).await;
    }
    if let Some((kind, title, detail)) = &a.event {
        let _ = store::add_event(
            &s,
            team,
            &after.id,
            Event {
                at,
                kind: kind.clone(),
                title: title.clone(),
                detail: detail.clone(),
                runner: None,
                item_id: String::new(),
            },
        )
        .await;
    }
    effects(state, claims, after, &a.effects).await;
    Ok(())
}

/// The effects a press leaves for the worker: starts and the auto-advance
/// go as `VoyageAdvance`; a rule drop is done here; the rest ride on the
/// advance (`worker::passes::voyage_run`).
async fn effects(state: &Arc<AppState>, claims: &Claims, v: &Voyage, fx: &[Effect]) {
    let team = &claims.team_id;
    let fx = &replan::pressed_by(fx, &claims.sub, &who(claims))[..];
    let worker: Vec<Effect> = fx
        .iter()
        .filter(|e| {
            matches!(
                e,
                Effect::ToCloud { .. }
                    | Effect::FixRound { .. }
                    | Effect::MarkFlaky { .. }
                    | Effect::NewApproach { .. }
                    | Effect::TellPerson { .. }
                    | Effect::Scope { .. }
                    | Effect::EndChecked { .. }
                    | Effect::RerunCheck { .. }
            )
        })
        .cloned()
        .collect();
    if !worker.is_empty() {
        send(state, team, "", &v.id, "", worker).await;
    }
    let mut advanced = false;
    for e in fx {
        match e {
            Effect::StartItem { item_id } => {
                nudge(state, team, "start", &v.id, item_id).await;
                advanced = true;
            }
            // A split goes through the breakdown's own edit: CoderHelm
            // proposes the two halves and they wait for a yes.
            Effect::Split { item_id } => {
                let ops = Edits {
                    ops: vec![EditOp::Split {
                        item: item_id.clone(),
                        titles: Vec::new(),
                    }],
                };
                if let Err(code) = super::edit(state, claims, &v.id, ops).await {
                    tracing::warn!(item = %item_id, status = %code, "The split was not made");
                }
            }
            // Keep Jira's or CoderHelm's: applied here, on the voyage's
            // epic sync (`voyage_api::epic_sync`), never only logged.
            Effect::SettleConflict { item_id, keep } => {
                settle(state, claims, v, item_id, keep).await;
            }
            // A proposed item answered: the sync's card for it is done.
            Effect::Scope { item_id, .. } => {
                use common::voyage_sync::store::SyncRows;
                let _ = crate::voyage_api::tickets::plans_sync(state)
                    .clear_needs(team, &v.id, item_id)
                    .await;
            }
            Effect::DropRulesOn { item_id } => {
                if let Some(it) = v.items.iter().find(|i| &i.id == item_id) {
                    drop_rules_on(state, team, v, it).await;
                }
            }
            Effect::Advance if !advanced => {
                nudge(state, team, "", &v.id, "").await;
                advanced = true;
            }
            _ => {}
        }
    }
}

/// Applies "Keep the tracker's" or "Keep CoderHelm's" on an item's open
/// conflicts. A voyage synced with an epic settles them on its sync (the
/// value is written where it was kept, a run stops when Jira's closed it).
async fn settle(state: &Arc<AppState>, claims: &Claims, v: &Voyage, item_id: &str, keep: &str) {
    let keep = if keep == "coderhelm" {
        "coderhelm"
    } else {
        "jira"
    };
    let open = v.sync.conflicts.iter().any(|c| c.item_id == item_id);
    let ctx = crate::voyage_api::tickets::ctx_for(state, claims).await;
    if open {
        let body = EpicSync {
            action: "keep".into(),
            epic: None,
            conflict: Some(format!("item:{item_id}")),
            keep: Some(keep.into()),
        };
        match crate::voyage_api::epic_sync::act_with(&ctx, &v.id, &body).await {
            Ok(Some(run)) => crate::voyage_api::epic_sync::stop_run(state, claims, &run).await,
            Ok(None) => {}
            Err((_, why)) => tracing::warn!(item = %item_id, "conflict not settled: {why}"),
        }
    }
    // The needs-you card is answered either way.
    let _ = ctx.sync.clear_needs(&claims.team_id, &v.id, item_id).await;
}

/// A dropped item: the voyage's rules that wait on it go, so what waited on
/// it can start.
async fn drop_rules_on(state: &AppState, team: &str, v: &Voyage, it: &common::voyage::Item) {
    use common::order_rules::{self, RuleStore, Source};
    let rules = common::order_rules::DynamoRules {
        dynamo: state.dynamo.clone(),
        settings_table: state.config.settings_table_name.clone(),
    };
    let prefix = format!("plan-{}-", v.id);
    let Ok(snap) = rules.read(team).await else {
        return;
    };
    let keep: Vec<_> = snap
        .rules
        .iter()
        .filter(|r| r.source == Source::Plan && r.id.starts_with(&prefix))
        .filter(|r| {
            !r.object_key
                .as_deref()
                .is_some_and(|o| o.eq_ignore_ascii_case(&it.key))
        })
        .cloned()
        .collect();
    let scope = move |r: &common::order_rules::Rule| r.id.starts_with(&prefix);
    if let Err(e) = order_rules::sync_source(&rules, team, Source::Plan, &scope, keep, &[]).await {
        tracing::warn!(team, item = %it.key, error = ?e, "Rules on a dropped item not removed");
    }
}

/// The plan waiting for a yes: the one named, else the oldest.
pub async fn get_approval(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
) -> Res<PlanToApprove> {
    let v = load(state, claims, voyage_id).await?;
    let pending = rows::pending(&run_store(state), &claims.team_id, voyage_id).await;
    let p = pending
        .iter()
        .filter(|p| {
            v.items
                .iter()
                .any(|i| i.id == p.item_id && i.state == ItemState::AwaitingApproval)
        })
        .min_by(|a, b| a.asked_at.cmp(&b.asked_at))
        .ok_or(StatusCode::NOT_FOUND)?;
    let it = v
        .items
        .iter()
        .find(|i| i.id == p.item_id)
        .ok_or(StatusCode::NOT_FOUND)?;
    Ok(Json(PlanToApprove {
        item_id: it.id.clone(),
        item_key: it.key.clone(),
        title: it.title.clone(),
        position: gates::position_text(&v, it),
        covers_text: p.covers_text.clone(),
        steps: p
            .steps
            .iter()
            .map(|s| PlanStep {
                title: s.title.clone(),
                files: s.files.clone(),
            })
            .collect(),
        files: p.shape.files,
        tokens: p.tokens,
        runs_on: p.runs_on.clone(),
    }))
}

/// A person's yes (or "ask for changes") on a plan. No timer ever does this.
pub async fn approve(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    body: Approve,
) -> Res<Voyage> {
    if claims.api_key.is_some() {
        // A plan's yes is a person's, signed in, as approval cards are.
        return Err(StatusCode::FORBIDDEN);
    }
    let s = run_store(state);
    let team = &claims.team_id;
    let v = load(state, claims, voyage_id).await?;
    let pending = rows::pending(&s, team, voyage_id).await;
    let p = pending
        .iter()
        .filter(|p| match (&body.item, &body.milestone) {
            (Some(i), _) => &p.item_id == i,
            (None, Some(m)) => v
                .items
                .iter()
                .any(|i| i.id == p.item_id && &i.milestone_id == m),
            (None, None) => true,
        })
        .find(|p| {
            v.items
                .iter()
                .any(|i| i.id == p.item_id && i.state == ItemState::AwaitingApproval)
        })
        .ok_or(StatusCode::NOT_FOUND)?;
    let it = v
        .items
        .iter()
        .find(|i| i.id == p.item_id)
        .ok_or(StatusCode::NOT_FOUND)?
        .clone();
    let at = now_iso();
    let changes = body.decision.as_deref() == Some("changes");
    let mut next = v.clone();
    let mut a = Applied::default();
    if changes {
        let note = body.note.clone().unwrap_or_default();
        if note.trim().is_empty() {
            return Err(StatusCode::BAD_REQUEST);
        }
        if let Some(x) = next.items.iter_mut().find(|i| i.id == it.id) {
            x.state = ItemState::Ready;
            x.status_line = "A new plan with your changes".into();
        }
        a.effects = vec![
            Effect::NewApproach {
                item_id: it.id.clone(),
                note: note.clone(),
                by: claims.sub.clone(),
                by_name: who(claims),
            },
            Effect::StartItem {
                item_id: it.id.clone(),
            },
        ];
        a.decision = Some((
            DecisionKind::Approval,
            format!(
                "{}: changes asked to its plan: {}",
                it.key,
                common::truncate_str(note.trim(), 500)
            ),
            vec![it.id.clone()],
        ));
    } else {
        let yeses = rows::yeses(&s, team, voyage_id).await;
        let mut yes = gates::yes_for(&v, &it, &p.shape, &yeses, &claims.sub, &who(claims), &at);
        yes.card_id = p.card_id.clone();
        rows::put_yes(&s, team, voyage_id, &yes)
            .await
            .map_err(|e| store_err(StoreError::Store(e)))?;
        if yes.milestone {
            let name = who(claims);
            let _ = store::patch_milestone(&s, team, voyage_id, &it.milestone_id, |m| {
                m.approved_by = name.clone();
                m.state = common::voyage::MilestoneState::PlanApproved;
            })
            .await;
        }
        if let Some(x) = next.items.iter_mut().find(|i| i.id == it.id) {
            x.state = ItemState::Running;
            x.status_line = "Plan approved: coding".into();
        }
        a.effects = vec![Effect::Advance];
        let covers = if yes.milestone {
            " It covers the later items of its milestone while their plans keep this shape."
                .to_string()
        } else {
            String::new()
        };
        a.decision = Some((
            DecisionKind::Approval,
            format!("{}: plan approved.{covers}", it.key),
            vec![it.id.clone()],
        ));
        a.event = Some((
            "approved".into(),
            format!("{} plan approved", it.key),
            it.title.clone(),
        ));
    }
    rows::clear_pending(&s, team, voyage_id, &it.id).await;
    answer_card(
        state,
        claims,
        &p.card_id,
        !changes,
        body.note.as_deref().unwrap_or(""),
    )
    .await;
    // The run held at its plan goes on (a yes) or plans again (changes):
    // its question is answered the way the run page answers it.
    if !it.run_id.is_empty() {
        answer_held_run(
            state,
            claims,
            &it.run_id,
            !changes,
            body.note.as_deref().unwrap_or(""),
        )
        .await;
    }
    commit(state, claims, &v, &next, &a).await?;
    reload(state, claims, voyage_id).await
}

/// The approval card the plan was put on gets the person's answer and is
/// audited, as every card is.
async fn answer_card(state: &AppState, claims: &Claims, card: &str, yes: bool, note: &str) {
    use common::agent_policy::approvals::{Status, Via};
    use common::agent_policy::store::PolicyStore;
    if card.is_empty() {
        return;
    }
    let ps = common::agent_policy::store::DynamoStore::new(
        state.dynamo.clone(),
        &state.config.settings_table_name,
    );
    let Ok(Some(mut c)) = ps.get_approval(&claims.team_id, card).await else {
        return;
    };
    if c.status != Status::Pending {
        return;
    }
    c.status = if yes {
        Status::Approved
    } else {
        Status::Denied
    };
    c.decided_by = claims.email.clone();
    c.decided_via = Some(Via::RunPage);
    c.decided_at = Some(now_iso());
    c.note = common::truncate_str(note, 500).to_string();
    if let Err(e) = ps
        .update_approval(&claims.team_id, &c, Status::Pending)
        .await
    {
        tracing::warn!(card, error = %e, "Plan approval card not answered");
    }
}

/// Answers the plan question a voyage item's run is held on
/// (`foryou::PLAN_QUESTION`), through the run page's answer path.
async fn answer_held_run(state: &AppState, claims: &Claims, run_id: &str, yes: bool, note: &str) {
    use crate::routes::run_answer::{answer, AnswerRun, GivenAnswer};
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key(
            "team_id",
            aws_sdk_dynamodb::types::AttributeValue::S(claims.team_id.clone()),
        )
        .key(
            "run_id",
            aws_sdk_dynamodb::types::AttributeValue::S(run_id.to_string()),
        )
        .send()
        .await
        .ok()
        .and_then(|r| r.item);
    let Some(item) = item else {
        return;
    };
    let Some(q) = crate::routes::api::run_asked(&item).and_then(|a| {
        a.questions
            .into_iter()
            .find(|q| q.question.trim() == common::foryou::PLAN_QUESTION)
    }) else {
        return;
    };
    let text = if yes {
        common::foryou::PLAN_APPROVE.to_string()
    } else {
        format!(
            "{}: {}",
            common::foryou::PLAN_CHANGE,
            common::truncate_str(note.trim(), 3000)
        )
    };
    let body = AnswerRun {
        answers: vec![GivenAnswer {
            question_id: q.id,
            answer: text,
        }],
    };
    if let Err((code, _)) = answer(state, claims, run_id, body).await {
        tracing::warn!(run_id, status = %code, "The held run's plan question was not answered");
    }
}

async fn reload(state: &AppState, claims: &Claims, id: &str) -> Res<Voyage> {
    Ok(Json(load(state, claims, id).await?))
}

async fn press<F>(state: &Arc<AppState>, claims: &Claims, voyage_id: &str, f: F) -> Res<Voyage>
where
    F: FnOnce(&mut Voyage) -> Result<Applied, Refused>,
{
    let v = load(state, claims, voyage_id).await?;
    let mut next = v.clone();
    let a = f(&mut next).map_err(refusal)?;
    commit(state, claims, &v, &next, &a).await?;
    reload(state, claims, voyage_id).await
}

pub async fn pause(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    note: Note,
) -> Res<Voyage> {
    let n = note.note.unwrap_or_default();
    press(state, claims, voyage_id, |v| replan::pause(v, &n)).await
}

pub async fn resume(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    note: Note,
) -> Res<Voyage> {
    let n = note.note.unwrap_or_default();
    let default_budget = run_store(state)
        .team_settings(&claims.team_id)
        .await
        .map(|t| t.default_budget())
        .unwrap_or(0);
    press(state, claims, voyage_id, |v| {
        let over = voyage_run::over_budget(v, default_budget);
        replan::resume(v, &n, over)
    })
    .await
}

/// Starts a voyage that hasn't run yet ([`replan::start`]): it runs from
/// now, and the worker starts its first ready items.
pub async fn start(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    note: Note,
) -> Res<Voyage> {
    let n = note.note.unwrap_or_default();
    let now = now_iso();
    let (me, my_name) = (claims.sub.clone(), super::name_of(claims));
    press(state, claims, voyage_id, |v| {
        let a = replan::start(v, &n, &now)?;
        // A voyage CoderHelm brought in from a Jira epic has no owner: the
        // person who starts it owns it (plan yeses, stuck notes and the
        // digest go to them).
        if v.owner.is_empty() {
            v.owner = me;
            v.owner_name = my_name;
        }
        Ok(a)
    })
    .await
}

/// "Start next": the worker starts the next ready item (order, gates, the
/// limit and the budget still apply).
pub async fn start_next(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    note: Note,
) -> Res<Voyage> {
    let v = load(state, claims, voyage_id).await?;
    if v.state != VoyageState::Running {
        return Err(StatusCode::CONFLICT);
    }
    let _ = note;
    nudge(state, &claims.team_id, "start_next", voyage_id, "").await;
    Ok(Json(v))
}

pub async fn replan_view(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    item_id: &str,
) -> Res<ReplanView> {
    let v = load(state, claims, voyage_id).await?;
    let it = v
        .items
        .iter()
        .find(|i| i.id == item_id || i.key.eq_ignore_ascii_case(item_id))
        .ok_or(StatusCode::NOT_FOUND)?;
    let failure = it.status_line.clone();
    let chains = voyage_run::chains(&v);
    let longest = chains.values().copied().max().unwrap_or(1);
    let on_longest = chains.get(&it.id).copied().unwrap_or(1) >= longest && longest > 1;
    let waiting: Vec<String> = voyage_run::dependents(&v, &it.id)
        .iter()
        .filter_map(|d| v.items.iter().find(|i| &i.id == d))
        .filter(|i| !i.state.is_finished())
        .map(|i| i.key.clone())
        .collect();
    Ok(Json(ReplanView {
        item: it.clone(),
        why_stopped: gates::stuck(&v.settings, it)
            .unwrap_or_else(|| "It isn't stuck; you can still choose another way on.".to_string()),
        waiting,
        forecast_if_fixed_today: v.forecast.likely.clone(),
        forecast_change: if on_longest {
            "Later each day it waits".into()
        } else {
            "No change".into()
        },
        cost_per_day: if on_longest {
            "+1 day".into()
        } else {
            "None".into()
        },
        on_longest_chain: on_longest,
        failure: failure.clone(),
        run_id: it.run_id.clone(),
        choices: replan::choices(&v, it, &failure)
            .into_iter()
            .map(|(id, label, text, suggested)| ReplanChoice {
                id,
                label,
                text,
                suggested,
            })
            .collect(),
    }))
}

pub async fn replan(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    item_id: &str,
    body: Replan,
) -> Res<Voyage> {
    let note = body.note.clone().unwrap_or_default();
    press(state, claims, voyage_id, |v| {
        replan::replan(v, item_id, &body.choice, body.to.as_deref(), &note)
    })
    .await
}

pub async fn act(
    state: &Arc<AppState>,
    claims: &Claims,
    voyage_id: &str,
    item_id: &str,
    body: Replan,
) -> Res<Voyage> {
    let note = body.note.clone().unwrap_or_default();
    press(state, claims, voyage_id, |v| {
        replan::act(v, item_id, &body.choice, body.to.as_deref(), &note)
    })
    .await
}

/// The project manager's parts (forecast, needs you, lanes, since yesterday,
/// risks, scope) and the capacity strip live in `pm.rs`, kept beside this
/// file and re-exported here.
#[path = "pm.rs"]
pub mod pm;
pub use pm::{capacity, enrich};

/// Moves the named items' runs to the cloud now (a run on a machine whose
/// item now goes to the cloud, `move_now`): the worker ends the machine's
/// round lease and the cloud carries on from the same branch.
pub async fn move_to_cloud_now(state: &AppState, team: &str, voyage_id: &str, item_ids: &[String]) {
    let fx = item_ids
        .iter()
        .map(|i| Effect::ToCloud { item_id: i.clone() })
        .collect();
    send(state, team, "", voyage_id, "", fx).await
}

/// Ask the worker to move a team's voyages on (`WorkerMessage::VoyageAdvance`):
/// after a merge, a press, or a change to an order rule. `trigger` is
/// `start_next` or `start` for a press, empty for the auto-advance.
pub async fn nudge(state: &AppState, team: &str, trigger: &str, voyage_id: &str, item_id: &str) {
    send(state, team, trigger, voyage_id, item_id, Vec::new()).await
}

async fn send(
    state: &AppState,
    team: &str,
    trigger: &str,
    voyage_id: &str,
    item_id: &str,
    effects: Vec<Effect>,
) {
    let msg = crate::models::WorkerMessage::VoyageAdvance(common::messages::VoyageAdvanceMessage {
        team_id: team.to_string(),
        trigger: trigger.to_string(),
        voyage_id: voyage_id.to_string(),
        item_id: item_id.to_string(),
        effects,
    });
    let Ok(body) = serde_json::to_string(&msg) else {
        return;
    };
    if let Err(e) = state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(body)
        .send()
        .await
    {
        tracing::warn!(team, error = %aws_sdk_sqs::error::DisplayErrorContext(&e), "Voyage advance not sent");
    }
}

#[cfg(test)]
#[path = "run_tests.rs"]
mod tests;
