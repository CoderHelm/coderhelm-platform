//! The Learning page: what CoderHelm learned from outcomes, and the admin
//! controls over it (see `common::rewards`).
//!
//! Everything is read and written under the caller's own team. Anyone on the
//! team may look; only admins pin a prompt variant, revert or restore a
//! behavior change, or tune the signal weights.

use axum::extract::{Query, State};
use axum::{http::StatusCode, Extension, Json};
use common::rewards::{
    attempts, audit, bandit, earned, earned_store, event::AGENTS, health, judge, ledger, models,
    second_reading, store::Store, strategies, summary, trying,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;
use tracing::{error, info};

use crate::models::Claims;
use crate::AppState;

fn store(state: &AppState) -> Store {
    Store::new(&state.dynamo, &state.config.settings_table_name)
}

fn internal(e: String) -> StatusCode {
    error!(error = %e, "Learning store error");
    StatusCode::INTERNAL_SERVER_ERROR
}

#[derive(Deserialize)]
pub struct LearningQuery {
    days: Option<u32>,
    repo: Option<String>,
}

/// The repository filter: empty, or a valid `owner/name`.
pub fn repo_filter(raw: Option<&str>) -> Result<String, StatusCode> {
    let r = raw.unwrap_or("").trim();
    if r.is_empty() {
        return Ok(String::new());
    }
    if common::review_lessons::valid_scope(r) && r != common::review_lessons::TEAM_SCOPE {
        Ok(r.to_string())
    } else {
        Err(StatusCode::BAD_REQUEST)
    }
}

/// The period the page reads, in days: up to the events' whole life
/// (`event::KEEP_DAYS`, a little over a year).
pub fn days_of(raw: Option<u32>) -> u32 {
    raw.unwrap_or(30)
        .clamp(1, common::rewards::event::KEEP_DAYS as u32)
}

/// GET /api/learning — rewards, calibration, changes, examples and variants.
pub async fn get_learning(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<LearningQuery>,
) -> Result<Json<Value>, StatusCode> {
    let repo = repo_filter(q.repo.as_deref())?;
    let days = days_of(q.days);
    let team = claims.team_id.as_str();
    let st = store(&state);
    let now = chrono::Utc::now();
    let since = (now - chrono::Duration::days(days as i64)).to_rfc3339();
    // The period before, of the same length, for "better or worse than
    // before" (`progress::outcomes`).
    let before_since = (now - chrono::Duration::days(2 * days as i64)).to_rfc3339();
    let weights = st.weights(team).await;
    let read = st
        .events_since(team, &before_since)
        .await
        .map_err(internal)?;
    let (events, earlier): (Vec<_>, Vec<_>) = read
        .into_iter()
        .partition(|e| e.at.as_str() >= since.as_str());
    let categories = st.all_categories(team).await.map_err(internal)?;
    let changes = st.changes(team).await.map_err(internal)?;
    let exemplars = st
        .exemplars(team, (!repo.is_empty()).then_some(repo.as_str()))
        .await
        .map_err(internal)?;
    let mut arms = vec![];
    for agent in AGENTS {
        if bandit::arms_for(agent).is_empty() {
            continue;
        }
        let stats = st
            .arm_stats(team, agent, &weights)
            .await
            .map_err(internal)?;
        arms.push((agent.to_string(), st.pin(team, agent).await, stats));
    }
    // Custom roles included: whoever holds the "learning" capability.
    let can_manage = claims.holder().holds("learning");
    let mut page = summary::build(&summary::Inputs {
        team_id: team,
        days,
        repo: &repo,
        can_manage,
        weights: &weights,
        events: &events,
        categories: &categories,
        changes: &changes,
        exemplars: &exemplars,
        arms: &arms,
    });
    // Before the first recorded outcome, only what became of CoderHelm's
    // pull requests is known: read from runs, for a period that reaches
    // back past it (`progress::pr_history`).
    let recorded_since = st.first_event_at(team).await.unwrap_or_default();
    let history = if recorded_since.is_empty() || before_since.as_str() < recorded_since.as_str() {
        let runs = closed_runs(&state, team, &before_since).await;
        progress_history(team, &runs, &recorded_since)
    } else {
        vec![]
    };
    add_progress(&mut page, team, &repo, &events, &earlier, &weights);
    add_history(
        &mut page,
        team,
        &repo,
        &since,
        &events,
        &earlier,
        history,
        &recorded_since,
        &weights,
    );
    Ok(Json(page))
}

/// The pull requests in `runs` (run items), as `progress::OpenedPr`.
pub fn opened_prs(runs: &[Item]) -> Vec<common::rewards::progress::OpenedPr> {
    runs.iter()
        .filter_map(|r| {
            let (owner, name, pr) = common::pr_outcome::parse_pr_url(&item_s(r, "pr_url"))?;
            Some(common::rewards::progress::OpenedPr {
                run_id: item_s(r, "run_id"),
                repo: format!("{owner}/{name}"),
                pr,
                merged_at: item_s(r, "merged_at"),
                closed_at: item_s(r, "pr_closed_at"),
            })
        })
        .collect()
}

fn progress_history(
    team: &str,
    runs: &[Item],
    recorded_since: &str,
) -> Vec<common::rewards::RewardEvent> {
    common::rewards::progress::pr_history(team, &opened_prs(runs), recorded_since)
}

/// The page's figures over the team's whole history: the recorded outcomes,
/// the planner's for runs that recorded only the coding agent's, and, before
/// the first recorded outcome, what became of CoderHelm's pull requests.
/// `weekly`, `monthly` and `outcomes` are rebuilt from all of it; the older
/// fields stay on the recorded outcomes alone.
#[allow(clippy::too_many_arguments)]
pub fn add_history(
    page: &mut Value,
    team: &str,
    repo: &str,
    since: &str,
    events: &[common::rewards::RewardEvent],
    earlier: &[common::rewards::RewardEvent],
    history: Vec<common::rewards::RewardEvent>,
    recorded_since: &str,
    w: &common::rewards::score::Weights,
) {
    use common::rewards::progress;
    let history_until = history
        .iter()
        .map(|e| e.at.clone())
        .max()
        .unwrap_or_default();
    let mut all: Vec<_> = events.iter().chain(earlier).cloned().collect();
    all.extend(progress::planner_history(&all));
    all.extend(history);
    let (now, before): (Vec<_>, Vec<_>) = all.into_iter().partition(|e| e.at.as_str() >= since);
    page["weekly"] = json!(progress::weekly(team, repo, &now, w));
    page["monthly"] = json!(progress::monthly(team, repo, &now, w));
    page["outcomes"] = json!(progress::outcomes(team, repo, &now, &before, w));
    page["recorded_since"] = json!(recorded_since);
    // Points up to here come from pull requests only (empty with none).
    page["history_until"] = json!(history_until);
}

/// The page's plain figures (`common::rewards::progress`), added beside the
/// older fields so an older dashboard keeps working.
pub fn add_progress(
    page: &mut Value,
    team: &str,
    repo: &str,
    events: &[common::rewards::RewardEvent],
    earlier: &[common::rewards::RewardEvent],
    w: &common::rewards::score::Weights,
) {
    use common::rewards::progress;
    page["weekly"] = json!(progress::weekly(team, repo, events, w));
    page["outcomes"] = json!(progress::outcomes(team, repo, events, earlier, w));
    page["cost"] = json!(progress::cost(team, repo, events, w));
    page["verdict_min"] = json!(progress::MIN_VERDICT);
}

/// Pages read per record kind for the health page (keys and a few fields
/// only, never an example's embedding or a decision's picture).
const HEALTH_PAGES: usize = 10;

type Item = std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>;

fn item_s(i: &Item, k: &str) -> String {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

fn item_n(i: &Item, k: &str) -> f64 {
    i.get(k)
        .and_then(|v| v.as_n().ok())
        .and_then(|v| v.parse().ok())
        .unwrap_or(0.0)
}

/// The CoderHelm pull requests that closed, from run items: the same
/// reading the worker's retry sweep uses (`common::rewards::unscored`).
pub use common::rewards::unscored::closed_prs_of;

/// The team's runs whose PR merged or closed since `since`.
async fn closed_runs(state: &AppState, team: &str, since: &str) -> Vec<Item> {
    common::rewards::unscored::closed_runs(
        &state.dynamo,
        &state.config.runs_table_name,
        team,
        since,
        HEALTH_PAGES,
    )
    .await
    .unwrap_or_else(|e| {
        error!(error = %e, "Could not read the closed pull requests for the learning health");
        Vec::new()
    })
}

/// GET /api/learning/health — per learning loop: its last signal, its count
/// over the last 7 days, what should have fed it, and `quiet` (the page red)
/// when a loop that should have fired stayed silent.
pub async fn get_health(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    let team = claims.team_id.as_str();
    let st = store(&state);
    let now = chrono::Utc::now();
    let since = (now - chrono::Duration::days(health::WINDOW_DAYS)).to_rfc3339();
    let fields = |prefix: &'static str, f: &'static [&'static str]| {
        let st = st.clone();
        let team = team.to_string();
        async move {
            st.query_projected(&team, prefix, f, HEALTH_PAGES)
                .await
                .unwrap_or_default()
        }
    };
    let events = st.events_since(team, &since).await.map_err(internal)?;
    let runs = closed_runs(&state, team, &since).await;
    // Each review's pull request comes from its key (`REVIEW#{repo}#{pr}#{at}`),
    // so the review loops count pull requests on both sides.
    let reviews: Vec<health::Review> = fields("REVIEW#", &["sk"])
        .await
        .iter()
        .filter_map(|i| health::Review::of_sk(&item_s(i, "sk")))
        .filter(|r| r.created_at.as_str() >= since.as_str())
        .collect();
    let exemplar_last_used: Vec<String> =
        fields(common::rewards::exemplars::PREFIX, &["last_used_at"])
            .await
            .iter()
            .map(|i| item_s(i, "last_used_at"))
            .collect();
    let arms: Vec<health::ArmPull> = fields(
        common::rewards::store::ARM_PREFIX,
        &["agent", "pulls", "last_pull_at"],
    )
    .await
    .iter()
    .map(|i| health::ArmPull {
        agent: item_s(i, "agent"),
        pulls: item_n(i, "pulls").max(0.0) as u64,
        last_pull_at: item_s(i, "last_pull_at"),
    })
    .collect();
    let categories_updated: Vec<String> =
        fields(common::rewards::store::CAT_PREFIX, &["updated_at"])
            .await
            .iter()
            .map(|i| item_s(i, "updated_at"))
            .collect();
    let calibration_changes: Vec<(String, String)> = st
        .changes(team)
        .await
        .unwrap_or_default()
        .into_iter()
        .filter(|c| c.kind == common::rewards::changes::KIND_CALIBRATION)
        .map(|c| (c.at, c.to))
        .collect();
    let coder_lessons_seen: Vec<String> = st
        .lessons(team, None)
        .await
        .unwrap_or_default()
        .into_iter()
        .filter(|l| l.agent == common::rewards::event::AGENT_CODER)
        .map(|l| l.last_seen_at)
        .collect();
    let pending: Vec<health::Pending> = fields(
        common::review_lessons::PENDING_SK_PREFIX,
        &["status", "last_event_at", "judged_at", "learned"],
    )
    .await
    .iter()
    .map(|i| health::Pending {
        status: item_s(i, "status"),
        last_event_at_ms: item_n(i, "last_event_at") as i64,
        judged_at: item_s(i, "judged_at"),
        learned: item_n(i, "learned").max(0.0) as u64,
    })
    .collect();
    let review_lessons_seen: Vec<String> =
        fields(common::review_lessons::LESSON_SK_PREFIX, &["last_seen_at"])
            .await
            .iter()
            .map(|i| item_s(i, "last_seen_at"))
            .collect();
    let decisions = common::decision_log::since_light(
        &state.dynamo,
        &state.config.settings_table_name,
        team,
        &since,
        HEALTH_PAGES,
    )
    .await;
    let closed = closed_prs_of(&runs);
    let mut page = health::build(
        &health::Inputs {
            events: &events,
            closed_prs: &closed,
            reviews: &reviews,
            exemplar_last_used: &exemplar_last_used,
            arms: &arms,
            categories_updated: &categories_updated,
            calibration_changes: &calibration_changes,
            coder_lessons_seen: &coder_lessons_seen,
            pending: &pending,
            review_lessons_seen: &review_lessons_seen,
            decisions: &decisions,
        },
        now,
    );
    // Deploys stopping being recorded is a broken loop too.
    super::analytics::add_deploy_health(&state, team, &mut page).await;
    Ok(Json(page))
}

#[derive(Deserialize)]
pub struct PinBody {
    agent: String,
    arm: Option<String>,
}

/// Checks a pin request: a known agent with variants, and one of its arms.
pub fn check_pin(agent: &str, arm: Option<&str>) -> Result<(), StatusCode> {
    let known = strategies::builtin(agent);
    if known.is_empty() {
        return Err(StatusCode::BAD_REQUEST);
    }
    match arm {
        Some(a) if !known.iter().any(|s| s.key == a) => Err(StatusCode::BAD_REQUEST),
        _ => Ok(()),
    }
}

/// GET /api/learning/strategies: the strategy board. For every agent that
/// does work: each strategy's budget factor, value per dollar, settled and
/// provisional results, and why it moved; whether budgets are frozen; the
/// re-scoring's progress; proposed variants and their gate result; and the
/// independent check's drift.
pub async fn get_strategies(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    let team = claims.team_id.as_str();
    let st = store(&state);
    let weights = st.weights(team).await;
    let states = st.states(team).await.map_err(internal)?;
    let frozen = earned_store::frozen_from(&states);
    let all_changes = st.changes(team).await.map_err(internal)?;
    let team_models = team_models(&state, team).await;
    let can_manage = claims.holder().holds("learning");
    // The pace of each experiment: results in the last weeks.
    let now = chrono::Utc::now();
    let pace_since = (now - chrono::Duration::days((trying::PACE_WEEKS * 7.0) as i64)).to_rfc3339();
    let weights_now = st.weights(team).await;
    let recent = recent_results(
        &st.events_since(team, &pace_since).await.unwrap_or_default(),
        &weights_now,
        &now.to_rfc3339(),
    );
    let seconds: Vec<second_reading::Record> = st
        .query_prefix(team, second_reading::PREFIX, None)
        .await
        .unwrap_or_default()
        .iter()
        .map(second_reading::Record::from_item)
        .collect();
    let mut agents = vec![];
    let mut trying_in = vec![];
    for agent in AGENTS {
        let mut strats = strategies::builtin(agent);
        strats.extend(st.trial_strategies(team, agent).await);
        // Where the team allows a cheaper and a stronger model for the
        // step, choosing the model is a strategy too; one that would run
        // the step's own model again is no experiment (`model_variants_beside`).
        let allowed = models::allowed_models(agent, &team_models);
        let fixed_route = (*agent == common::rewards::event::AGENT_REVIEWER)
            .then(|| models::route_model(agent, &team_models, ""));
        strats.extend(models::model_variants_beside(
            agent,
            &allowed,
            fixed_route.as_deref(),
        ));
        let rows = st.stat_rows(team, agent).await.map_err(internal)?;
        let pulls: std::collections::BTreeMap<String, u64> = st
            .arm_stats(team, agent, &weights)
            .await
            .map_err(internal)?
            .into_iter()
            .map(|a| (a.key, a.pulls))
            .collect();
        let retired = earned_store::retired_from(&states, agent);
        let pinned = st.pin(team, agent).await;
        // Why each strategy moved: the newest change that names it.
        let mut why = std::collections::BTreeMap::new();
        for c in all_changes.iter().rev() {
            let named = if c.key == format!("{agent}:pin") {
                (!c.to.is_empty()).then(|| c.to.clone())
            } else {
                c.key.strip_prefix(&format!("{agent}:")).map(str::to_string)
            };
            if let Some(k) = named {
                why.insert(
                    k,
                    trying::plain_reason(
                        &c.reason,
                        "Stopped: very likely worse than another way, for the tokens it used.",
                    ),
                );
            }
        }
        let mut b = earned_store::board(&earned_store::BoardInput {
            agent,
            strategies: &strats,
            rows: &rows,
            pulls: &pulls,
            retired: &retired,
            pinned: pinned.as_deref(),
            frozen,
            why: &why,
        });
        // The change that retired or froze each strategy, for the undo.
        if let Some(list) = b["strategies"].as_array_mut() {
            for item in list {
                let key = item["key"].as_str().unwrap_or("").to_string();
                // The model a model strategy runs on; the others run on the
                // step's own route (null).
                item["model"] = json!(models::resolve(&key, &allowed));
                let sk = common::rewards::changes::state_sk(
                    common::rewards::changes::TEAM_REPO,
                    common::rewards::changes::KIND_RETIRE,
                    &format!("{agent}:{key}"),
                );
                if let Some((_, s)) = states.iter().find(|(k, _)| *k == sk) {
                    item["retire_change"] = json!(s.change_id);
                }
            }
        }
        trying_in.push(trying_input(
            agent,
            &b,
            &rows,
            &team_models,
            &allowed,
            &recent,
            &second_reading::tally(&seconds, agent),
        ));
        agents.push(b);
    }
    let second_settings =
        second_reading::load(&state.dynamo, &state.config.settings_table_name, team).await;
    let today = now.format("%Y-%m-%d").to_string();
    let mut trying_view = trying::view(&trying_in, can_manage);
    trying_view["second_reading"] = json!({
        "enabled": second_settings.enabled,
        "daily_tokens": second_settings.daily_tokens,
        "spent_today_tokens": second_reading::spent_on(&seconds, &today),
        "line": second_settings.line(second_reading::spent_on(&seconds, &today)),
    });
    trying_view["settings_link"] = json!("/settings/models");
    let audits = st.audits(team).await.map_err(internal)?;
    let drift = audit::drift(&audits);
    let judge_settings = judge::load(&state.dynamo, &state.config.settings_table_name, team).await;
    let judge_spent = judge_spent_today(&state, team).await;
    let attempts_view = attempts_view(&state, &st, team).await;
    let freeze_sk = common::rewards::changes::state_sk(
        common::rewards::changes::TEAM_REPO,
        common::rewards::changes::KIND_FREEZE,
        "all",
    );
    let freeze_change = states
        .iter()
        .find(|(k, _)| *k == freeze_sk)
        .map(|(_, s)| s.change_id.clone())
        .unwrap_or_default();
    let freeze_reason = all_changes
        .iter()
        .find(|c| c.id == freeze_change)
        .map(|c| c.reason.clone())
        .unwrap_or_default();
    let judge_price = judge_usd_per_token(&team_models);
    Ok(Json(json!({
        "agents": agents,
        "trying": trying_view,
        "frozen": frozen,
        "freeze": {"change": freeze_change, "reason": freeze_reason},
        "can_manage": can_manage,
        "check": {
            "judged": drift.judged,
            "checked": drift.checked,
            "disagreed": drift.disagreed,
            "outranked": drift.outranked,
            "contradicted": drift.contradicted,
            "rate": drift.rate,
            "tolerance": audit::TOLERANCE,
            "sample_share": audit::SAMPLE_SHARE,
            "judge": {
                "enabled": judge_settings.enabled,
                "daily_tokens": tokens_at(judge_settings.daily_usd, judge_price),
                "spent_today_tokens": tokens_at(judge_spent, judge_price),
                "line": judge_settings.board_line(judge_spent),
            },
        },
        "attempts": attempts_view,
        "rescore": st.rescore_progress(team).await,
        "proposals": st.proposals(team).await,
        "ranges": {"min_factor": earned::MULT_MIN, "max_factor": earned::MULT_MAX},
    })))
}

#[derive(Deserialize)]
pub struct StrategyBody {
    agent: String,
    strategy: String,
}

/// Results each (agent, strategy) had in `events` (settled or provisional).
pub fn recent_results(
    events: &[common::rewards::event::RewardEvent],
    w: &common::rewards::score::Weights,
    now: &str,
) -> std::collections::BTreeMap<(String, String), f64> {
    let mut m = std::collections::BTreeMap::new();
    for u in ledger::unit_results(events, w, now) {
        if matches!(
            u.settlement.state,
            ledger::State::Settled | ledger::State::Provisional
        ) {
            *m.entry((u.agent, u.strategy)).or_insert(0.0) += 1.0;
        }
    }
    m
}

/// One agent of the "what it's trying now" view, from its board.
pub fn trying_input(
    agent: &str,
    board: &Value,
    rows: &[earned_store::StatRow],
    team_models: &models::TeamModels,
    allowed: &[String],
    recent: &std::collections::BTreeMap<(String, String), f64>,
    second: &std::collections::BTreeMap<String, (u64, u64, u64)>,
) -> trying::AgentIn {
    let default = strategies::default_key(agent);
    // What the standard way runs on, per kind of work where that differs.
    let works: Vec<&str> =
        if agent == common::rewards::event::AGENT_REVIEWER || !models::has_model_choice(agent) {
            vec![""]
        } else {
            models::WORK_KINDS.to_vec()
        };
    let route: Vec<(String, String)> = works
        .iter()
        .map(|w| {
            (
                w.to_string(),
                models::model_name(&models::route_model(agent, team_models, w)),
            )
        })
        .collect();
    let route = if route.iter().all(|(_, m)| *m == route[0].1) {
        vec![(String::new(), route[0].1.clone())]
    } else {
        route
    };
    let arm_of = |item: &Value| {
        let key = item["key"].as_str().unwrap_or("").to_string();
        let plain = rows
            .iter()
            .filter(|r| r.agent == agent && r.strategy == key)
            .fold(earned_store::Plain::default(), |a, r| a.plus(&r.plain));
        let model = item["model"].as_str().map(str::to_string);
        // A model experiment that only differs on some work says where.
        let note = match &model {
            Some(m) if works.len() > 1 => {
                let differs: Vec<&str> = works
                    .iter()
                    .copied()
                    .filter(|w| models::route_model(agent, team_models, w) != *m)
                    .collect();
                if differs.len() < works.len() && !differs.is_empty() {
                    let words: Vec<&str> = differs
                        .iter()
                        .map(|w| match *w {
                            "small" => "small",
                            "complex" => "large",
                            _ => "medium",
                        })
                        .collect();
                    format!(
                        "Tried on {} tickets only: the standard way already runs on {} for the rest.",
                        words.join(" and "),
                        models::model_name(m)
                    )
                } else {
                    String::new()
                }
            }
            _ => String::new(),
        };
        trying::Arm {
            key: key.clone(),
            label: item["label"].as_str().unwrap_or("").to_string(),
            dimension: item["dimension"].as_str().unwrap_or("way").to_string(),
            proposed: item["proposed"].as_bool().unwrap_or(false),
            model,
            plain,
            results: item["settled"].as_f64().unwrap_or(0.0)
                + item["provisional"].as_f64().unwrap_or(0.0),
            tries: item["tries"].as_u64().unwrap_or(0),
            verdict: item["verdict"].as_str().unwrap_or("").to_string(),
            chance_better: item["chance_better"].as_f64(),
            retired: item["retired"].as_bool().unwrap_or(false),
            pinned: item["pinned"].as_bool().unwrap_or(false),
            why: item["why"].as_str().unwrap_or("").to_string(),
            recent: recent
                .get(&(agent.to_string(), key.clone()))
                .copied()
                .unwrap_or(0.0),
            note,
            second: second.get(&key).copied(),
        }
    };
    let list = board["strategies"].as_array().cloned().unwrap_or_default();
    let standard = list
        .iter()
        .find(|i| i["key"] == default)
        .map(arm_of)
        .unwrap_or_default();
    // An experiment is shown once it ran or was stopped.
    let experiments = list
        .iter()
        .filter(|i| i["key"] != default)
        .filter(|i| i["tries"].as_u64().unwrap_or(0) > 0 || i["retired"].as_bool().unwrap_or(false))
        .map(arm_of)
        .collect();
    trying::AgentIn {
        agent: agent.to_string(),
        standard,
        experiments,
        route,
        allowed: allowed.iter().map(|m| models::model_name(m)).collect(),
    }
}

/// Dollars per token of the independent judge's model, for stating its
/// budget in tokens: the judge of the team's usual model.
fn judge_usd_per_token(t: &models::TeamModels) -> f64 {
    common::usage::list_usd_per_token(audit::judge_model_for(&t.primary))
}

/// About how many tokens `usd` buys at `price` dollars per token.
pub fn tokens_at(usd: f64, price: f64) -> u64 {
    if price <= 0.0 || !usd.is_finite() {
        return 0;
    }
    (usd / price).round().max(0.0) as u64
}

/// The team's model settings, for the allowed models of each step.
async fn team_models(state: &AppState, team: &str) -> models::TeamModels {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key(
            "pk",
            aws_sdk_dynamodb::types::AttributeValue::S(team.to_string()),
        )
        .key(
            "sk",
            aws_sdk_dynamodb::types::AttributeValue::S("SETTINGS#MODEL_PROVIDER".into()),
        )
        .send()
        .await
        .ok()
        .and_then(|o| o.item);
    models::TeamModels::from_item(item.as_ref())
}

/// Dollars the judge's own feature spent today.
async fn judge_spent_today(state: &AppState, team: &str) -> f64 {
    common::token_watch::load_day(
        &state.dynamo,
        &state.config.analytics_table_name,
        team,
        &chrono::Utc::now().format("%Y-%m-%d").to_string(),
    )
    .await
    .get(common::usage::feature::REWARD_JUDGE)
    .map(|s| s.usd)
    .unwrap_or(0.0)
}

/// What the board says about two attempts: the admin's switch, and whether
/// the allocator's record supports it for risky work.
async fn attempts_view(state: &AppState, st: &Store, team: &str) -> Value {
    let settings = attempts::load(&state.dynamo, &state.config.settings_table_name, team).await;
    let rows = st
        .stat_rows(team, common::rewards::event::AGENT_CODER)
        .await
        .unwrap_or_default();
    let rec = |key: &str| {
        earned_store::record_of(
            &rows,
            common::rewards::event::AGENT_CODER,
            key,
            "",
            attempts::RISKY_WORK,
        )
    };
    let (light, strong) = (rec(models::LIGHTER), rec(models::STRONGER));
    let supported = attempts::pays(&light, &strong);
    // The board line: on or off, then the last pairs' results.
    let last =
        common::two_attempts::last_pairs(&state.dynamo, &state.config.teams_table_name, team).await;
    json!({
        "off": settings.off,
        "supported": supported,
        "lighter": {"settled": light.n},
        "stronger": {"settled": strong.n},
        "line": common::two_attempts::board_line(settings.off, supported, &last),
        "last": last
            .iter()
            .filter(|p| p.state == common::two_attempts::PairState::Settled)
            .map(|p| json!({
                "ticket": p.ticket,
                "outcome": p.outcome.map(|o| o.code()).unwrap_or(""),
                "settled_at": p.settled_at,
                "text": common::two_attempts::result_text(p),
            }))
            .collect::<Vec<_>>(),
    })
}

/// GET /api/settings/judge: the independent judge's setting.
pub async fn get_judge_setting(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Json<Value> {
    let s = judge::load(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
    )
    .await;
    let spent = judge_spent_today(&state, &claims.team_id).await;
    let price = judge_usd_per_token(&team_models(&state, &claims.team_id).await);
    Json(json!({
        "enabled": s.enabled,
        "daily_tokens": tokens_at(s.daily_usd, price),
        "max_daily_tokens": tokens_at(judge::MAX_DAILY_USD, price),
        "spent_today_tokens": tokens_at(spent, price),
        "line": s.board_line(spent),
        "can_manage": claims.holder().holds("learning"),
    }))
}

/// PUT /api/settings/judge: `{"enabled": bool, "daily_usd": number}`
/// (admins). Off, or out of its budget for the day, the check reads what
/// people and CI did alone.
pub async fn put_judge_setting(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    if let Err(s) = claims.require_role(3) {
        return Err((s, Json(json!({ "error": "Only admins can change this." }))));
    }
    let current = judge::load(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
    )
    .await;
    // The page sets the budget in tokens; it is kept as what those tokens
    // cost at the judge's model price.
    let mut body = body;
    if let Some(t) = body.get("daily_tokens").cloned() {
        let Some(t) = t.as_u64() else {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "`daily_tokens` must be a whole number" })),
            ));
        };
        let price = judge_usd_per_token(&team_models(&state, &claims.team_id).await);
        body["daily_usd"] = json!(t as f64 * price);
    }
    let next = parse_judge_body(&body, current)
        .map_err(|e| (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))))?;
    judge::save(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
        &next,
    )
    .await
    .map_err(|e| {
        error!(error = %e, "Could not save the judge setting");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "Could not save the setting." })),
        )
    })?;
    Ok(Json(json!({"enabled": next.enabled})))
}

/// GET /api/settings/second-reading: whether closed pull requests are read
/// a second time to compare the reviewer's experiments, and its daily cap.
pub async fn get_second_reading(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Json<Value> {
    let s = second_reading::load(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
    )
    .await;
    let records: Vec<second_reading::Record> = store(&state)
        .query_prefix(&claims.team_id, second_reading::PREFIX, None)
        .await
        .unwrap_or_default()
        .iter()
        .map(second_reading::Record::from_item)
        .collect();
    let spent =
        second_reading::spent_on(&records, &chrono::Utc::now().format("%Y-%m-%d").to_string());
    Json(json!({
        "enabled": s.enabled,
        "daily_tokens": s.daily_tokens,
        "max_daily_tokens": second_reading::MAX_DAILY_TOKENS,
        "spent_today_tokens": spent,
        "read": records.len(),
        "line": s.line(spent),
        "can_manage": claims.holder().holds("learning"),
    }))
}

/// PUT /api/settings/second-reading: `{"enabled": bool, "daily_tokens": n}`
/// (admins). Off by default; on, it never passes its cap or the team's
/// daily limit.
pub async fn put_second_reading(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    if let Err(s) = claims.require_role(3) {
        return Err((s, Json(json!({ "error": "Only admins can change this." }))));
    }
    let current = second_reading::load(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
    )
    .await;
    let next = second_reading::parse_body(&body, current)
        .map_err(|e| (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))))?;
    second_reading::save(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
        &next,
    )
    .await
    .map_err(|e| {
        error!(error = %e, "Could not save the second reading setting");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "Could not save the setting." })),
        )
    })?;
    info!(team_id = %claims.team_id, enabled = next.enabled, daily_tokens = next.daily_tokens, "Second readings set by an admin");
    Ok(Json(
        json!({"enabled": next.enabled, "daily_tokens": next.daily_tokens}),
    ))
}

/// The judge setting a PUT body asks for, on top of the saved one.
pub fn parse_judge_body(
    body: &Value,
    current: judge::JudgeSettings,
) -> Result<judge::JudgeSettings, String> {
    let mut next = current;
    if let Some(v) = body.get("enabled") {
        next.enabled = v.as_bool().ok_or("`enabled` must be true or false")?;
    }
    if let Some(v) = body.get("daily_usd") {
        let n = v.as_f64().ok_or("`daily_usd` must be a number")?;
        if !(0.0..=judge::MAX_DAILY_USD).contains(&n) {
            return Err(format!(
                "`daily_usd` must be between 0 and {}",
                judge::MAX_DAILY_USD
            ));
        }
        next.daily_usd = n;
    }
    Ok(next)
}

/// GET /api/settings/two-attempts: the admin's switch and the evidence.
pub async fn get_attempts_setting(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Json<Value> {
    let st = store(&state);
    let mut v = attempts_view(&state, &st, &claims.team_id).await;
    v["can_manage"] = json!(claims.holder().holds("learning"));
    Json(v)
}

/// PUT /api/settings/two-attempts: `{"off": bool}` (admins). Off always
/// wins; on only means the allocator may use it when its record supports it.
pub async fn put_attempts_setting(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    if let Err(s) = claims.require_role(3) {
        return Err((s, Json(json!({ "error": "Only admins can change this." }))));
    }
    let Some(off) = body.get("off").and_then(Value::as_bool) else {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "`off` must be true or false" })),
        ));
    };
    attempts::save(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
        &attempts::AttemptSettings { off },
    )
    .await
    .map_err(|e| {
        error!(error = %e, "Could not save the two attempts setting");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "Could not save the setting." })),
        )
    })?;
    Ok(Json(json!({"off": off})))
}

/// Whether `key` names a strategy of `agent`: a built-in one, a model
/// strategy or a variant in trial.
async fn real_strategy(st: &Store, team: &str, agent: &str, key: &str) -> bool {
    if strategies::builtin(agent).iter().any(|s| s.key == key) {
        return true;
    }
    if models::has_model_choice(agent) && (key == models::LIGHTER || key == models::STRONGER) {
        return true;
    }
    st.trial_strategies(team, agent)
        .await
        .iter()
        .any(|s| s.key == key)
}

/// POST /api/learning/strategies/retire: an admin retires a strategy (the
/// allocator stops picking it; reversible).
pub async fn retire_strategy(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<StrategyBody>,
) -> Result<Json<Value>, StatusCode> {
    claims.require_role(3)?;
    let st = store(&state);
    if !real_strategy(&st, &claims.team_id, &body.agent, &body.strategy).await {
        return Err(StatusCode::BAD_REQUEST);
    }
    let by = claims.display_name();
    let done = st
        .retire(
            &claims.team_id,
            &body.agent,
            &body.strategy,
            "retired from the strategy board",
            &by,
        )
        .await
        .map_err(internal)?;
    info!(team_id = %claims.team_id, agent = %body.agent, strategy = %body.strategy, "Strategy retired by an admin");
    Ok(Json(json!({"retired": done})))
}

/// Turns off the change that retired a strategy or froze the budgets, so
/// the strategy is back or the budgets move again. `None` when no such
/// change was ever made.
async fn undo_state(
    state: &AppState,
    claims: &Claims,
    kind: &str,
    key: &str,
) -> Result<Option<bool>, StatusCode> {
    let st = store(state);
    let states = st.states(&claims.team_id).await.map_err(internal)?;
    let sk = common::rewards::changes::state_sk(common::rewards::changes::TEAM_REPO, kind, key);
    let Some((_, s)) = states.iter().find(|(k, _)| *k == sk) else {
        return Ok(None);
    };
    let ok = st
        .revert(&claims.team_id, &s.change_id, &claims.display_name())
        .await
        .map_err(internal)?;
    Ok(Some(ok))
}

/// POST /api/learning/strategies/restore: undoes a retirement.
pub async fn restore_strategy(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<StrategyBody>,
) -> Result<Json<Value>, StatusCode> {
    claims.require_role(3)?;
    let st = store(&state);
    if !real_strategy(&st, &claims.team_id, &body.agent, &body.strategy).await {
        return Err(StatusCode::BAD_REQUEST);
    }
    let key = format!("{}:{}", body.agent, body.strategy);
    match undo_state(&state, &claims, common::rewards::changes::KIND_RETIRE, &key).await? {
        Some(ok) => Ok(Json(json!({"restored": ok}))),
        None => Err(StatusCode::NOT_FOUND),
    }
}

/// POST /api/learning/strategies/unfreeze: an admin lifts the hold the
/// independent check put on every budget factor.
pub async fn unfreeze(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    claims.require_role(3)?;
    match undo_state(
        &state,
        &claims,
        common::rewards::changes::KIND_FREEZE,
        "all",
    )
    .await?
    {
        Some(ok) => Ok(Json(json!({"unfrozen": ok}))),
        None => Err(StatusCode::NOT_FOUND),
    }
}

/// POST /api/learning/pin — pin (or with `arm: null` unpin) a prompt variant.
pub async fn pin_variant(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<PinBody>,
) -> Result<Json<Value>, StatusCode> {
    claims.require_role(3)?;
    let arm = body.arm.as_deref().filter(|a| !a.is_empty());
    // Any real strategy of the agent: a way of working, a model, or a
    // variant in trial.
    check_pin(&body.agent, None)?;
    if let Some(a) = arm {
        if !real_strategy(&store(&state), &claims.team_id, &body.agent, a).await {
            return Err(StatusCode::BAD_REQUEST);
        }
    }
    store(&state)
        .set_pin(&claims.team_id, &body.agent, arm, &claims.display_name())
        .await
        .map_err(internal)?;
    info!(team_id = %claims.team_id, agent = %body.agent, arm = ?arm, "Prompt variant pinned");
    Ok(Json(json!({"ok": true})))
}

#[derive(Deserialize)]
pub struct RevertBody {
    id: Option<String>,
    repo: Option<String>,
}

/// A change id as the log writes them (a ULID).
pub fn valid_change_id(id: &str) -> bool {
    id.len() == 26 && id.chars().all(|c| c.is_ascii_alphanumeric())
}

/// POST /api/learning/revert — turn one change off, or every active change
/// of a repository (`{"repo": "owner/name"}`).
pub async fn revert_change(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<RevertBody>,
) -> Result<Json<Value>, StatusCode> {
    claims.require_role(3)?;
    let st = store(&state);
    let by = claims.display_name();
    match (body.id.as_deref(), body.repo.as_deref()) {
        (Some(id), None) => {
            if !valid_change_id(id) {
                return Err(StatusCode::BAD_REQUEST);
            }
            if !st
                .revert(&claims.team_id, id, &by)
                .await
                .map_err(internal)?
            {
                return Err(StatusCode::NOT_FOUND);
            }
            Ok(Json(json!({"reverted": 1})))
        }
        (None, Some(repo)) => {
            let repo = repo_filter(Some(repo))?;
            if repo.is_empty() {
                return Err(StatusCode::BAD_REQUEST);
            }
            let n = st
                .revert_repo(&claims.team_id, &repo, &by)
                .await
                .map_err(internal)?;
            info!(team_id = %claims.team_id, repo = %repo, n, "Learning changes reverted for a repository");
            Ok(Json(json!({"reverted": n})))
        }
        _ => Err(StatusCode::BAD_REQUEST),
    }
}

#[derive(Deserialize)]
pub struct RestoreBody {
    id: String,
}

/// POST /api/learning/restore — undo a revert.
pub async fn restore_change(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<RestoreBody>,
) -> Result<Json<Value>, StatusCode> {
    claims.require_role(3)?;
    if !valid_change_id(&body.id) {
        return Err(StatusCode::BAD_REQUEST);
    }
    if !store(&state)
        .restore(&claims.team_id, &body.id, &claims.display_name())
        .await
        .map_err(internal)?
    {
        return Err(StatusCode::NOT_FOUND);
    }
    Ok(Json(json!({"ok": true})))
}

#[derive(Deserialize)]
pub struct WeightsBody {
    weights: serde_json::Map<String, Value>,
}

/// PUT /api/learning/weights — the team's signal weights (`{}` resets).
pub async fn put_weights(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<WeightsBody>,
) -> Result<Json<Value>, StatusCode> {
    claims.require_role(3)?;
    let w = common::rewards::score::Weights::validate(&body.weights)
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    store(&state)
        .put_weights(&claims.team_id, &w, &claims.display_name())
        .await
        .map_err(internal)?;
    Ok(Json(json!({"weights": w.effective()})))
}

// ── The scorecard, outcome lessons and reviewer asks ──────────────────

#[derive(Deserialize)]
pub struct ScorecardQuery {
    months: Option<u32>,
    repo: Option<String>,
}

/// The window in months; 0 is all time.
pub fn months_of(raw: Option<u32>) -> u32 {
    raw.unwrap_or(3).min(24)
}

/// GET /api/learning/scorecard — what became of the pull requests
/// CoderHelm opened, per team and per repository, from the counters the
/// webhooks keep (`common::scorecard`). `months=0` is all time.
pub async fn get_scorecard(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<ScorecardQuery>,
) -> Result<Json<Value>, StatusCode> {
    use common::scorecard::{self, Store as _};
    let repo = repo_filter(q.repo.as_deref())?;
    let months = months_of(q.months);
    let store = scorecard::Dynamo::new(&state.dynamo, &state.config.settings_table_name);
    let items = store
        .counters(&claims.team_id, scorecard::AGG_PREFIX)
        .await
        .map_err(internal)?;
    Ok(Json(scorecard::view(
        &items,
        months,
        &repo,
        chrono::Utc::now(),
    )))
}

/// Pure: the coder's lessons as the Learning page lists them, heaviest
/// first: the rule, how to check it, the evidence behind it, and where it
/// stands (recalled into runs, in the guide file, declined, turned off).
pub fn lessons_view(
    lessons: &[common::rewards::lessons::Lesson],
    guides: &[common::guide::Record],
    repo: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Value {
    use common::rewards::lessons as l;
    let mut rows: Vec<(f64, Value)> = lessons
        .iter()
        .filter(|x| x.agent == common::rewards::event::AGENT_CODER)
        .filter(|x| repo.is_empty() || x.repo == repo)
        .map(|x| {
            let weight = l::weight_of(x, now);
            let status = if x.reverted {
                "off"
            } else if x.in_guide {
                "in_guide"
            } else if weight < l::MIN_WEIGHT {
                if x.contradicted > 0 {
                    "contradicted"
                } else {
                    "faded"
                }
            } else {
                "recalled"
            };
            (
                weight,
                json!({
                    "id": x.id,
                    "repo": x.repo,
                    "text": x.text,
                    "check": x.check,
                    "applies_to": x.applies_to,
                    "source": x.source,
                    "seen": x.seen,
                    "contradicted": x.contradicted,
                    "prs": x.prs,
                    "evidence": x.evidence,
                    "created_at": x.created_at,
                    "last_seen_at": x.last_seen_at,
                    "status": status,
                    "guide_declined": x.guide_declined,
                    "guide_ready": l::guide_ready(x, now),
                }),
            )
        })
        .collect();
    rows.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));
    let guides: Vec<Value> = guides
        .iter()
        .filter(|g| repo.is_empty() || g.repo == repo)
        .filter(|g| g.pr > 0)
        .map(|g| {
            json!({
                "repo": g.repo,
                "pr": g.pr,
                "url": format!("https://github.com/{}/pull/{}", g.repo, g.pr),
                "state": g.state,
                "path": g.path,
                "lessons": g.lesson_ids.len(),
                "at": g.at,
            })
        })
        .collect();
    json!({
        "lessons": rows.into_iter().map(|(_, v)| v).collect::<Vec<_>>(),
        "guide_prs": guides,
        "guide_min_seen": l::GUIDE_MIN_SEEN,
    })
}

/// GET /api/learning/lessons — the coder's lessons with their evidence,
/// and each repository's guide pull request.
pub async fn get_outcome_lessons(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<LearningQuery>,
) -> Result<Json<Value>, StatusCode> {
    let repo = repo_filter(q.repo.as_deref())?;
    let st = store(&state);
    let team = claims.team_id.as_str();
    let lessons = st
        .lessons(team, (!repo.is_empty()).then_some(repo.as_str()))
        .await
        .map_err(internal)?;
    let guides: Vec<common::guide::Record> = st
        .query_prefix(team, common::guide::RECORD_PREFIX, None)
        .await
        .map_err(internal)?
        .iter()
        .filter_map(common::guide::Record::from_item)
        .collect();
    Ok(Json(lessons_view(
        &lessons,
        &guides,
        &repo,
        chrono::Utc::now(),
    )))
}

/// GET /api/learning/reviewers — what each reviewer repeatedly asks for on
/// CoderHelm's pull requests (`common::reviewer_prefs`): the ask, its
/// category and the pull requests it was seen on. Nothing else is kept.
pub async fn get_reviewer_asks(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    let prefs =
        common::reviewer_prefs::Store::new(&state.dynamo, &state.config.settings_table_name)
            .prefs(&claims.team_id, None)
            .await
            .map_err(internal)?;
    let mut v = common::reviewer_prefs::view(&prefs, chrono::Utc::now());
    v["can_manage"] = json!(claims.holder().holds("learning"));
    Ok(Json(v))
}

#[derive(Deserialize)]
pub struct ForgetBody {
    login: String,
    /// One ask; without it, everything kept about the reviewer.
    id: Option<String>,
}

/// What a forget request names: a plain login, and optionally one ask's id.
pub fn check_forget(login: &str, id: Option<&str>) -> Result<String, StatusCode> {
    let login = common::reviewer_prefs::login_key(login).ok_or(StatusCode::BAD_REQUEST)?;
    match id {
        Some(i) if !valid_change_id(i) => Err(StatusCode::BAD_REQUEST),
        _ => Ok(login),
    }
}

/// POST /api/learning/reviewers/forget — forget one ask, or everything
/// kept about a reviewer.
pub async fn forget_reviewer(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<ForgetBody>,
) -> Result<Json<Value>, StatusCode> {
    claims.require_role(3)?;
    let login = check_forget(&body.login, body.id.as_deref())?;
    let st = common::reviewer_prefs::Store::new(&state.dynamo, &state.config.settings_table_name);
    let forgotten = match body.id.as_deref() {
        Some(id) => {
            st.forget_ask(&claims.team_id, &login, id)
                .await
                .map_err(internal)?;
            1
        }
        None => st.forget(&claims.team_id, &login).await.map_err(internal)?,
    };
    info!(team_id = %claims.team_id, forgotten, "Reviewer asks forgotten");
    Ok(Json(json!({"forgotten": forgotten})))
}

/// GET /api/settings/guide-prs — whether CoderHelm may open pull requests
/// that add its lessons to a repository's guide file: for the team, and for
/// each repository set apart. On unless turned off.
pub async fn get_guide_setting(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    let switch = common::guide::load_switch(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
    )
    .await
    .map_err(internal)?;
    let mut v = switch.view();
    v["can_manage"] = json!(claims.holder().holds("learning"));
    Ok(Json(v))
}

/// PUT /api/settings/guide-prs — `{"enabled": bool, "repos": {"owner/name":
/// bool}}` (admins). Off stops new guide pull requests only: lessons still
/// reach the agents' prompts, and one already open is settled when it
/// closes.
pub async fn put_guide_setting(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    if let Err(s) = claims.require_role(3) {
        return Err((s, Json(json!({ "error": "Only admins can change this." }))));
    }
    let switch = common::guide::Switch::parse(&body)
        .map_err(|e| (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))))?;
    common::guide::save_switch(
        &state.dynamo,
        &state.config.settings_table_name,
        &claims.team_id,
        &switch,
        &claims.display_name(),
    )
    .await
    .map_err(|e| {
        error!(error = %e, "Could not save the guide pull request setting");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "Could not save. Try again." })),
        )
    })?;
    info!(team_id = %claims.team_id, enabled = switch.enabled, overrides = switch.repos.len(), "Guide pull request setting saved");
    let mut v = switch.view();
    v["can_manage"] = json!(true);
    Ok(Json(v))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_long_range_reaches_back_past_the_first_outcome_and_every_agent() {
        use common::rewards::{event::AGENT_CODER, RewardEvent, RewardKind};
        let w = common::rewards::score::Weights::defaults();
        let mut merged = RewardEvent::new(
            "TEAM#a",
            RewardKind::PrMergedUnchanged,
            AGENT_CODER,
            "2026-11-02T00:00:00Z",
            "1",
        )
        .with_repo("acme/web", 7);
        merged.run_id = "R7".into();
        let old_pr = common::rewards::progress::OpenedPr {
            run_id: "R1".into(),
            repo: "acme/web".into(),
            pr: 1,
            merged_at: String::new(),
            closed_at: "2026-04-03T00:00:00Z".into(),
        };
        let history =
            common::rewards::progress::pr_history("TEAM#a", &[old_pr], "2026-10-26T00:00:00Z");
        let mut page = json!({});
        add_history(
            &mut page,
            "TEAM#a",
            "",
            "2026-01-01T00:00:00Z",
            &[merged],
            &[],
            history,
            "2026-10-26T00:00:00Z",
            &w,
        );
        let weeks: Vec<&str> = page["weekly"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["week"].as_str().unwrap())
            .collect();
        // The first week is April's pull request, months before the first outcome.
        assert_eq!(weeks.iter().min(), Some(&"2026-03-30"));
        let months: Vec<(String, String)> = page["monthly"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| {
                (
                    r["month"].as_str().unwrap().to_string(),
                    r["agent"].as_str().unwrap().to_string(),
                )
            })
            .collect();
        assert!(months.contains(&("2026-04".into(), "planner".into())));
        assert!(months.contains(&("2026-11".into(), "planner".into())));
        assert_eq!(page["recorded_since"], "2026-10-26T00:00:00Z");
        assert_eq!(page["history_until"], "2026-04-03T00:00:00Z");
        let planner = page["outcomes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|o| o["agent"] == "planner")
            .unwrap()
            .clone();
        assert_eq!(planner["now"]["good"], 1);
        assert_eq!(planner["now"]["bad"], 1);
    }

    #[test]
    fn the_page_gets_plain_figures_beside_the_old_ones() {
        use common::rewards::{event::AGENT_REVIEWER, RewardEvent, RewardKind};
        let w = common::rewards::score::Weights::defaults();
        let now = vec![RewardEvent::new(
            "TEAM#a",
            RewardKind::FindingAccepted,
            AGENT_REVIEWER,
            "2026-12-08T00:00:00Z",
            "1",
        )
        .with_repo("acme/web", 1)];
        let mut page = json!({"totals": {"events": 1}});
        add_progress(&mut page, "TEAM#a", "", &now, &[], &w);
        assert_eq!(page["totals"]["events"], 1, "old fields stay");
        assert_eq!(page["weekly"][0]["week"], "2026-12-07");
        assert_eq!(page["outcomes"][0]["agent"], "all");
        assert_eq!(page["outcomes"][1]["verdict"], "too_early");
        assert_eq!(page["verdict_min"], 20);
        assert!(page["cost"].as_array().unwrap().is_empty());
    }

    #[test]
    fn the_scorecard_window_is_bounded_and_zero_is_all_time() {
        assert_eq!(months_of(None), 3);
        assert_eq!(months_of(Some(0)), 0);
        assert_eq!(months_of(Some(999)), 24);
    }

    #[test]
    fn a_forget_request_names_a_plain_login_and_a_real_id() {
        assert_eq!(check_forget("Pat-Lee", None), Ok("pat-lee".into()));
        assert_eq!(
            check_forget("pat", Some("01JBALERT3K8P2N6Q9R1S4T7V0")),
            Ok("pat".into())
        );
        assert_eq!(
            check_forget("acme/team", None),
            Err(StatusCode::BAD_REQUEST)
        );
        assert_eq!(check_forget("pat#x", None), Err(StatusCode::BAD_REQUEST));
        assert_eq!(
            check_forget("pat", Some("../x")),
            Err(StatusCode::BAD_REQUEST)
        );
    }

    #[test]
    fn lessons_are_listed_with_their_evidence_and_where_they_stand() {
        use chrono::TimeZone;
        use common::rewards::lessons::Lesson;
        let now = chrono::Utc.with_ymd_and_hms(2026, 10, 20, 0, 0, 0).unwrap();
        let base = Lesson {
            repo: "acme/web".into(),
            agent: "coder".into(),
            check: "No `fetch(` in the diff.".into(),
            seen: 2,
            prs: vec!["acme/web#12".into(), "acme/web#15".into()],
            last_seen_at: "2026-10-19T00:00:00Z".into(),
            evidence: vec!["PR #12 in people's words: \"Use the shared client\"".into()],
            ..Default::default()
        };
        let lessons = vec![
            Lesson {
                id: "ready".into(),
                text: "Use `useApi`.".into(),
                ..base.clone()
            },
            Lesson {
                id: "guide".into(),
                in_guide: true,
                seen: 5,
                ..base.clone()
            },
            Lesson {
                id: "against".into(),
                contradicted: 2,
                ..base.clone()
            },
            Lesson {
                id: "off".into(),
                reverted: true,
                seen: 9,
                ..base.clone()
            },
            Lesson {
                id: "faded".into(),
                last_seen_at: "2025-10-01T00:00:00Z".into(),
                ..base.clone()
            },
            Lesson {
                id: "reviewers".into(),
                agent: "reviewer".into(),
                ..base.clone()
            },
            Lesson {
                id: "other".into(),
                repo: "acme/api".into(),
                ..base.clone()
            },
        ];
        let guides = vec![common::guide::Record {
            repo: "acme/web".into(),
            state: "open".into(),
            pr: 40,
            path: "AGENTS.md".into(),
            lesson_ids: vec!["ready".into()],
            ..Default::default()
        }];
        let v = lessons_view(&lessons, &guides, "acme/web", now);
        let status: std::collections::BTreeMap<String, String> = v["lessons"]
            .as_array()
            .unwrap()
            .iter()
            .map(|l| {
                (
                    l["id"].as_str().unwrap().into(),
                    l["status"].as_str().unwrap().into(),
                )
            })
            .collect();
        assert_eq!(
            status.len(),
            5,
            "the reviewer's and the other repository's are not listed"
        );
        assert_eq!(status["ready"], "recalled");
        assert_eq!(status["guide"], "in_guide");
        assert_eq!(status["against"], "contradicted");
        assert_eq!(status["off"], "off");
        assert_eq!(status["faded"], "faded");
        let ready = v["lessons"]
            .as_array()
            .unwrap()
            .iter()
            .find(|l| l["id"] == "ready")
            .unwrap();
        assert_eq!(ready["guide_ready"], true);
        assert_eq!(
            ready["evidence"][0],
            "PR #12 in people's words: \"Use the shared client\""
        );
        assert_eq!(
            v["guide_prs"][0]["url"],
            "https://github.com/acme/web/pull/40"
        );
        // All repositories.
        assert_eq!(
            lessons_view(&lessons, &guides, "", now)["lessons"]
                .as_array()
                .unwrap()
                .len(),
            6
        );
    }

    #[test]
    fn repo_filters_are_owner_and_name_only() {
        assert_eq!(repo_filter(None), Ok(String::new()));
        assert_eq!(repo_filter(Some(" ")), Ok(String::new()));
        assert_eq!(repo_filter(Some("acme/web")), Ok("acme/web".into()));
        assert_eq!(repo_filter(Some("*")), Err(StatusCode::BAD_REQUEST));
        assert_eq!(repo_filter(Some("acme")), Err(StatusCode::BAD_REQUEST));
        assert_eq!(repo_filter(Some("a/b/c")), Err(StatusCode::BAD_REQUEST));
        assert_eq!(repo_filter(Some("../x")), Err(StatusCode::BAD_REQUEST));
    }

    #[test]
    fn days_are_bounded() {
        assert_eq!(days_of(None), 30);
        assert_eq!(days_of(Some(0)), 1);
        assert_eq!(days_of(Some(9999)), 400);
        assert_eq!(days_of(Some(365)), 365);
    }

    #[test]
    fn pins_name_a_real_agent_and_arm() {
        assert_eq!(check_pin("reviewer", Some("focused")), Ok(()));
        assert_eq!(check_pin("reviewer", None), Ok(()));
        assert_eq!(
            check_pin("reviewer", Some("bogus")),
            Err(StatusCode::BAD_REQUEST)
        );
        // The coder has variants now, so they can be pinned too.
        assert_eq!(check_pin("coder", None), Ok(()));
        assert_eq!(check_pin("coder", Some("read_first")), Ok(()));
        // Every agent that does work has strategies, so the planner can be pinned.
        assert_eq!(check_pin("planner", Some("fewest_tasks")), Ok(()));
        assert_eq!(
            check_pin("planner", Some("bogus")),
            Err(StatusCode::BAD_REQUEST)
        );
        assert_eq!(check_pin("nope", Some("x")), Err(StatusCode::BAD_REQUEST));
    }

    #[test]
    fn closed_prs_are_read_from_runs() {
        use aws_sdk_dynamodb::types::AttributeValue as A;
        let run = |url: &str, merged: &str, closed: &str| {
            let mut i = Item::new();
            i.insert("pr_url".into(), A::S(url.into()));
            if !merged.is_empty() {
                i.insert("merged_at".into(), A::S(merged.into()));
            }
            if !closed.is_empty() {
                i.insert("pr_closed_at".into(), A::S(closed.into()));
            }
            i
        };
        let got = closed_prs_of(&[
            run(
                "https://github.com/acme/web/pull/3",
                "2026-11-05T00:00:00Z",
                "",
            ),
            run(
                "https://github.com/acme/web/pull/4",
                "",
                "2026-11-04T00:00:00Z",
            ),
            run("https://github.com/acme/web/pull/5", "", ""),
            run("not a url", "2026-11-05T00:00:00Z", ""),
        ]);
        assert_eq!(got.len(), 2);
        assert_eq!((got[0].repo.as_str(), got[0].pr), ("acme/web", 3));
        assert_eq!(got[1].closed_at, "2026-11-04T00:00:00Z");
        assert_eq!(got[0].variant, "");

        // The coder arm its run picked comes along; a reviewer arm or a
        // made-up one does not.
        let with = |arm: &str| {
            let mut i = run(
                "https://github.com/acme/web/pull/6",
                "2026-11-05T00:00:00Z",
                "",
            );
            i.insert("prompt_variant".into(), A::S(arm.into()));
            i
        };
        let got = closed_prs_of(&[with("read_first"), with("focused"), with("nope")]);
        let arms: Vec<&str> = got.iter().map(|p| p.variant.as_str()).collect();
        assert_eq!(arms, vec!["read_first", "", ""]);
    }

    fn board_row(key: &str, dim: &str, over: Value) -> Value {
        let mut v = json!({
            "key": key, "label": key, "dimension": dim, "proposed": false,
            "retired": false, "pinned": false, "settled": 10.0, "provisional": 0.0,
            "tries": 12, "verdict": "too_early", "chance_better": null, "why": "",
            "model": null,
        });
        if let (Some(o), Some(m)) = (over.as_object(), v.as_object_mut()) {
            for (k, x) in o {
                m.insert(k.clone(), x.clone());
            }
        }
        v
    }

    #[test]
    fn the_trying_view_names_models_splits_ways_and_never_says_dollars() {
        let t = models::TeamModels::default();
        let allowed = models::allowed_models("coder", &t);
        let board = json!({"strategies": [
            board_row("standard", "prompt", json!({})),
            board_row("read_first", "prompt", json!({"tries": 3, "settled": 3.0})),
            board_row("model_stronger", "model", json!({"model": "claude-opus-5-5", "settled": 2.0})),
            // Never tried: not an experiment yet.
            board_row("smallest_change", "prompt", json!({"tries": 0, "settled": 0.0})),
        ]});
        let mut recent = std::collections::BTreeMap::new();
        recent.insert(("coder".to_string(), "read_first".to_string()), 4.0);
        let i = trying_input(
            "coder",
            &board,
            &[],
            &t,
            &allowed,
            &recent,
            &Default::default(),
        );
        assert_eq!(i.experiments.len(), 2);
        assert_eq!(i.allowed, vec!["Sonnet 5.5", "Opus 5.5"]);
        // The standard way runs on two models by size of ticket.
        assert_eq!(i.route.len(), 3);
        let stronger = i
            .experiments
            .iter()
            .find(|a| a.key == "model_stronger")
            .unwrap();
        assert_eq!(
            stronger.note,
            "Tried on small and medium tickets only: the standard way already runs on Opus 5.5 for the rest."
        );
        let v = trying::view(&[i], true);
        let text = v.to_string();
        assert!(!text.contains("dollar") && !text.contains('$'), "{text}");
        assert_eq!(v["agents"][0]["models"][0]["model_name"], "Opus 5.5");
        assert_eq!(v["agents"][0]["ways"][0]["progress"]["have"], 3);
        // The MCP tool answers with the same view, one agent when asked.
        let page = json!({"trying": v, "agents": []});
        let one = crate::mcp_server::trying_compact(&page, Some("reviewer"));
        assert_eq!(one["agents"].as_array().map(Vec::len), Some(0));
        let all = crate::mcp_server::trying_compact(&page, None);
        assert_eq!(all["agents"][0]["now"], v["agents"][0]["now"]);
        assert!(all["page"]
            .as_str()
            .unwrap_or("")
            .ends_with("/learning#trying"));
    }

    #[test]
    fn a_reviewer_whose_route_is_the_lighter_model_only_tries_the_stronger_one() {
        let t = models::TeamModels::default();
        let allowed = models::allowed_models("reviewer", &t);
        let route = models::route_model("reviewer", &t, "");
        let v = models::model_variants_beside("reviewer", &allowed, Some(route.as_str()));
        assert_eq!(v.len(), 1);
        assert_eq!(v[0].key, models::STRONGER);
    }

    #[test]
    fn a_judge_budget_in_dollars_is_said_in_tokens() {
        assert_eq!(tokens_at(2.0, 0.000_01), 200_000);
        assert_eq!(tokens_at(2.0, 0.0), 0);
        assert_eq!(tokens_at(f64::NAN, 0.1), 0);
        assert!(judge_usd_per_token(&models::TeamModels::default()) > 0.0);
    }

    #[test]
    fn change_ids_are_ulids() {
        assert!(valid_change_id(&ulid::Ulid::new().to_string()));
        assert!(!valid_change_id("../../x"));
        assert!(!valid_change_id(""));
    }

    #[test]
    fn the_judge_setting_body_is_checked() {
        let cur = judge::JudgeSettings::default();
        let off = parse_judge_body(&json!({"enabled": false}), cur).unwrap();
        assert!(!off.enabled);
        assert_eq!(off.daily_usd, judge::DEFAULT_DAILY_USD);
        let set = parse_judge_body(&json!({"daily_usd": 5.0}), cur).unwrap();
        assert_eq!(set.daily_usd, 5.0);
        assert!(parse_judge_body(&json!({"daily_usd": -1}), cur).is_err());
        assert!(parse_judge_body(&json!({"daily_usd": 9999}), cur).is_err());
        assert!(parse_judge_body(&json!({"enabled": "yes"}), cur).is_err());
    }
}
