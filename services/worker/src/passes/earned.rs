//! Earned budget at work (see `common::rewards::earned`).
//!
//! Two entry points:
//!
//! * [`pick`] chooses a strategy for a new unit of work of any agent (the
//!   coder and every agent that works from the coder's pipeline, the
//!   reviewer, the planner, plan chat, follow-up work, alert and log fixes,
//!   security fixes): an admin's pin, else the allocator's draw. It returns
//!   the strategy's prompt addition, the budget factor and the budget brief
//!   the agent is shown. It writes nothing; the caller notes the choice on
//!   its unit so the choice is made once.
//! * [`sweep`] runs on the maintenance tick, for each team: it settles
//!   merges that stayed, re-scores history once, rebuilds each strategy's
//!   record from the clean events, retires strategies that are worse than
//!   the best with 95% confidence, runs the independent check (a random
//!   tenth judged by a separate Claude model in a clean context, never shown the agent's
//!   reasoning), freezes every budget factor at 1 when credit and outcomes
//!   drift apart, and emails admins the weekly sample.
//!
//! Nothing here reads what an agent says about itself.

use crate::models::TokenUsage;
use crate::WorkerState;
use common::rewards::event::{self as rev, RewardEvent, RewardKind};
use common::rewards::store::Store;
use common::rewards::{
    audit, audit_mail, brief, changes, earned, earned_store, ledger, models, strategies,
};
use std::collections::{BTreeMap, BTreeSet};
use tracing::{info, warn};

fn store(state: &WorkerState) -> Store {
    Store::new(&state.dynamo, &state.config.settings_table_name)
}

/// Days of events the sweep reads: the longest settling window plus room.
const WINDOW_DAYS: i64 = 120;
/// How often a team's records are rebuilt.
const REBUILD_EVERY_MINUTES: i64 = 20;
/// Events the one-time re-score changes per tick.
const RESCORE_PER_TICK: usize = 400;
/// Results the independent check judges per tick.
const JUDGE_PER_TICK: usize = 8;
/// Days between two proposals for one agent.
const PROPOSE_EVERY_DAYS: i64 = 14;
/// Variants in trial per agent at most.
const MAX_TRIALS: usize = 2;

/// A strategy picked for a unit of work.
#[derive(Debug, Clone, Default)]
pub struct Pick {
    pub agent: String,
    pub strategy: String,
    /// The strategy's addition to the agent's instructions.
    pub addendum: String,
    pub factor: f64,
    pub budget_tokens: u64,
    pub similar_range: Option<(u64, u64)>,
    pub hard_limit_tokens: Option<u64>,
    pub why: String,
    /// Dollars per counted token for this work: what it really cost when
    /// similar work has settled, else the model's list prices.
    pub usd_per_token: Option<f64>,
    /// The model the team's settings give this work; the brief's dollars
    /// are priced on it.
    pub model: String,
    /// The strategy chose `model` (a model strategy); otherwise it is the
    /// step's own route and nothing is recorded as a choice.
    pub model_chosen: bool,
}

/// The agent a ticket's run is kept under: a security fix (the advisory and
/// infrastructure fix runs CoderHelm starts as "security"), an alert or log
/// fix, or the coder. A security fix competes for budget and is credited as
/// its own agent, never as an alert fix.
pub fn agent_for_ticket(msg: &crate::models::TicketMessage) -> &'static str {
    let security = msg.sender.eq_ignore_ascii_case(common::requester::SECURITY)
        || msg
            .requester
            .as_ref()
            .is_some_and(|r| r.key == format!("coderhelm:{}", common::requester::SECURITY));
    match msg.source {
        // A voyage item with no ticket is the coder's work, not an alert fix.
        _ if common::voyage_run::is_voyage_run(msg) => rev::AGENT_CODER,
        common::messages::TicketSource::Alert if security => rev::AGENT_SECURITY_FIX,
        common::messages::TicketSource::Alert => rev::AGENT_ALERT_FIX,
        _ => rev::AGENT_CODER,
    }
}

/// The kind of work a ticket is, for comparing strategies within it.
pub fn work_kind(complexity: &str) -> &'static str {
    match complexity {
        "simple" | "small" | "low" => "small",
        "complex" | "large" | "high" => "complex",
        _ => "medium",
    }
}

/// Picks a strategy for `agent` in `repo`. Never fails: with nothing known
/// (or nothing readable) the agent's default strategy runs at factor 1.
pub async fn pick(state: &WorkerState, team: &str, agent: &str, repo: &str, work: &str) -> Pick {
    pick_with(state, team, agent, repo, work, None).await
}

/// [`pick`] with the strategy already chosen for this unit (a continuation
/// of a run reads its own back): the budget and the brief are worked out
/// again for it, the choice is not drawn again.
pub async fn pick_with(
    state: &WorkerState,
    team: &str,
    agent: &str,
    repo: &str,
    work: &str,
    forced: Option<&str>,
) -> Pick {
    let st = store(state);
    let mut all = strategies::builtin(agent);
    all.extend(st.trial_strategies(team, agent).await);
    // Where a cheaper and a stronger model are both allowed for the step,
    // the choice of model is a strategy too (`rewards::models`).
    let provider = crate::agent::provider::ModelProvider::load_for_team(
        &state.dynamo,
        &state.config.settings_table_name,
        team,
    )
    .await
    .ok();
    let allowed = provider
        .as_ref()
        .map(|p| models::allowed_models(agent, &p.team_models()))
        .unwrap_or_default();
    // A model strategy that would run this work's own route model is the
    // standard way again: it is not tried (`models::model_variants_beside`).
    let route = provider.as_ref().map(|p| model_for(p, agent, work));
    all.extend(models::model_variants_beside(
        agent,
        &allowed,
        route.as_deref(),
    ));
    let default = strategies::default_key(agent);
    let weights = st.weights(team).await;
    let rows = st.stat_rows(team, agent).await.unwrap_or_default();
    let pulls: BTreeMap<String, u64> = st
        .arm_stats(team, agent, &weights)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|a| (a.key, a.pulls))
        .collect();
    let states = st.states(team).await.unwrap_or_default();
    let retired = earned_store::retired_from(&states, agent);
    let frozen = earned_store::frozen_from(&states);
    let pinned = st.pin(team, agent).await;
    let cands = earned_store::candidates_for(&rows, agent, &all, &pulls, &retired, repo, work);
    // Plan chat has no recorded outcomes yet: with nothing to learn from,
    // its default runs rather than spending tries on variants.
    let forced = forced.or((agent == rev::AGENT_CHAT && rows.is_empty()).then_some(default));
    let choice = match forced.filter(|f| all.iter().any(|s| s.key == *f)) {
        Some(f) => earned::Choice {
            key: f.to_string(),
            why: earned::Why::Pinned,
        },
        None => earned::choose_random(&cands, default, pinned.as_deref()),
    };
    let chosen = all
        .iter()
        .find(|s| s.key == choice.key)
        .cloned()
        .unwrap_or_else(|| all[0].clone());
    let mine = cands
        .iter()
        .find(|c| c.key == chosen.key)
        .map(|c| c.stats)
        .unwrap_or_default();
    let factor = earned::multiplier(&mine, &earned_store::rest_of(&cands, &chosen.key), frozen);
    let range = earned_store::similar_range(&rows, agent, repo, work);
    let observed = range.map(|(lo, hi)| (lo + hi) / 2);
    let (base, factor) = planning_floor(agent, strategies::base_tokens(agent, observed), factor);
    let limits = super::run_ceiling::load_limits(state, team).await;
    // The model the chosen strategy runs on, only ever one the team allows;
    // a strategy that does not choose one runs on the step's own route.
    let chosen_model =
        models::resolve(&chosen.key, &allowed).filter(|m| models::guard(m, &allowed));
    let model = match (&chosen_model, &provider) {
        (Some(m), _) => m.clone(),
        (None, Some(p)) => model_for(p, agent, work),
        (None, None) => String::new(),
    };
    let usd_per_token = earned_store::usd_per_token_observed(&rows, agent, repo, work)
        .or_else(|| (!model.is_empty()).then(|| common::usage::list_usd_per_token(&model)));
    // The real ceiling of the agent's feature: what token-watch leaves of
    // today's daily spend, in tokens at this work's price.
    let feature_ceiling = feature_ceiling_tokens(team, agent, usd_per_token).await;
    let caps = earned::Caps {
        lifetime_left: Some(limits.run_tokens),
        daily_left: Some(limits.day_tokens),
        feature_ceiling,
    };
    let budget = earned::earned_tokens(base, factor, &caps);
    Pick {
        agent: agent.to_string(),
        strategy: chosen.key,
        addendum: chosen.addendum,
        factor,
        budget_tokens: budget,
        similar_range: range,
        hard_limit_tokens: Some(limits.run_tokens),
        why: format!("{:?}", choice.why),
        usd_per_token,
        model,
        model_chosen: chosen_model.is_some(),
    }
}

/// The planner's budget never shrinks below its standard one: a small
/// ticket, or a strategy that earned less, still gets a whole plan. The
/// earned budget may raise it (and the team's caps still bound it), and it
/// never picks the planning model (`common::plan_model`). Other agents are
/// unchanged.
pub fn planning_floor(agent: &str, base: u64, factor: f64) -> (u64, f64) {
    if agent != rev::AGENT_PLANNER {
        return (base, factor);
    }
    let standard = strategies::base_tokens(agent, None);
    let factor = if factor.is_finite() {
        factor.max(1.0)
    } else {
        1.0
    };
    (base.max(standard), factor)
}

/// The caps a unit of `agent`'s `work` in `repo` can never be budgeted past:
/// the team's lifetime and daily token limits and what token-watch's daily
/// ceiling for the feature leaves today. The same caps [`pick`] applies.
pub async fn caps_for(
    state: &WorkerState,
    team: &str,
    agent: &str,
    repo: &str,
    work: &str,
    rows: &[earned_store::StatRow],
) -> earned::Caps {
    let limits = super::run_ceiling::load_limits(state, team).await;
    let provider = crate::agent::provider::ModelProvider::load_for_team(
        &state.dynamo,
        &state.config.settings_table_name,
        team,
    )
    .await
    .ok();
    let model = provider
        .as_ref()
        .map(|p| model_for(p, agent, work))
        .unwrap_or_default();
    let usd_per_token = earned_store::usd_per_token_observed(rows, agent, repo, work)
        .or_else(|| (!model.is_empty()).then(|| common::usage::list_usd_per_token(&model)));
    earned::Caps {
        lifetime_left: Some(limits.run_tokens),
        daily_left: Some(limits.day_tokens),
        feature_ceiling: feature_ceiling_tokens(team, agent, usd_per_token).await,
    }
}

/// What a ticket run usually costs the team, in dollars: the coder's units
/// that settled with value (`earned_store::usual_usd`). `None` until three
/// have, or when the records can't be read.
pub async fn usual_run_usd(state: &WorkerState, team: &str) -> Option<f64> {
    let rows = store(state)
        .stat_rows(team, rev::AGENT_CODER)
        .await
        .unwrap_or_default();
    earned_store::usual_usd(&rows, rev::AGENT_CODER)
}

/// The lighter model the team allows for `agent`'s work, only ever one the
/// team's own set holds; `None` when the team has only one allowed model.
pub async fn lighter_model(state: &WorkerState, team: &str, agent: &str) -> Option<String> {
    let provider = crate::agent::provider::ModelProvider::load_for_team(
        &state.dynamo,
        &state.config.settings_table_name,
        team,
    )
    .await
    .ok()?;
    let allowed = models::allowed_models(agent, &provider.team_models());
    models::resolve(models::LIGHTER, &allowed).filter(|m| models::guard(m, &allowed))
}

/// The usage feature an agent's calls are metered under.
pub fn feature_of(agent: &str) -> &'static str {
    use common::usage::feature as f;
    match agent {
        rev::AGENT_REVIEWER => f::REVIEW,
        rev::AGENT_FEEDBACK => f::FEEDBACK,
        rev::AGENT_ALERT_FIX => f::ALERT,
        rev::AGENT_SECURITY_FIX => f::SECURITY_FIX,
        rev::AGENT_PLANNER => f::RUN,
        rev::AGENT_CHAT => f::CHAT,
        _ => f::RUN,
    }
}

/// Tokens token-watch's daily ceiling for the agent's feature still leaves
/// today, at `usd_per_token`; `None` when no ceiling holds the feature (plan
/// chat is a person's own ask and never paused) or the price is unknown.
pub async fn feature_ceiling_tokens(
    team: &str,
    agent: &str,
    usd_per_token: Option<f64>,
) -> Option<u64> {
    let price = usd_per_token.filter(|p| *p > 0.0)?;
    let room = common::usage::feature_room_usd(team, feature_of(agent)).await?;
    Some((room / price).floor() as u64)
}

/// The model the step's own route gives `agent`'s work.
fn model_for(p: &crate::agent::provider::ModelProvider, agent: &str, work: &str) -> String {
    match agent {
        rev::AGENT_REVIEWER => p.review_model_id().to_string(),
        rev::AGENT_CODER | rev::AGENT_FEEDBACK | rev::AGENT_ALERT_FIX | rev::AGENT_SECURITY_FIX => {
            p.implement_model_id(match work {
                "small" => "simple",
                "complex" => "complex",
                _ => "medium",
            })
            .to_string()
        }
        _ => p.primary_model_id().to_string(),
    }
}

/// Notes the kind of work a run turned out to be (triage's complexity) on the
/// run, once, where its strategy was picked before triage and so with no kind.
/// The run's outcomes then carry it, and the allocator's records of a
/// strategy can be read for one kind of work (`rewards::attempts` reads
/// them for risky work). A kind already noted is never changed.
pub async fn note_work(state: &WorkerState, team: &str, run_id: &str, complexity: &str) {
    use aws_sdk_dynamodb::types::AttributeValue as Av;
    let work = work_kind(complexity);
    let r = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", Av::S(team.to_string()))
        .key("run_id", Av::S(run_id.to_string()))
        .update_expression("SET earned_work = :w")
        .condition_expression(
            "attribute_exists(earned_agent) AND \
             (attribute_not_exists(earned_work) OR earned_work = :none)",
        )
        .expression_attribute_values(":w", Av::S(work.to_string()))
        .expression_attribute_values(":none", Av::S(String::new()))
        .send()
        .await;
    if let Err(e) = r {
        if !e
            .as_service_error()
            .is_some_and(|s| s.is_conditional_check_failed_exception())
        {
            warn!(run_id, error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "Could not note the run's kind of work");
        }
    }
}

/// Holds the current message's model calls to a run's earned budget of
/// `limit` tokens (`used` already spent). The first call refused at the
/// limit tells the message's watcher (`run_ceiling::worked`), which records
/// the stop on the run (`hand_back_at_budget`) before the error travels up:
/// the handlers that end a run then find it handed back at its budget, a
/// handback and never a failure of the strategy. Returns whether a budget
/// was bound (it is not outside a message's allowance).
pub fn bind_run_budget(limit: u64, used: u64) -> bool {
    limit > 0 && common::usage::bind_earned("run", limit, used, limit)
}

/// The run record's field: the tokens the run had used when its plan was
/// final. The budget a run earned is for its build, so it counts from here.
/// Without it (planning isn't done), the run may use one budget more.
pub const BUILD_FROM: &str = "earned_from";

/// Where the run's calls close: its budget, counted from the end of its
/// planning. A long plan never leaves the build with nothing; the team's own
/// limits hold as they always do.
pub fn run_limit(budget: u64, build_from: Option<u64>) -> u64 {
    budget.saturating_add(build_from.unwrap_or(budget))
}

/// Binds a run's budget as its agents are shown it: the build's own share,
/// or, while the run plans, all it may use so far.
pub fn bind_build_budget(budget: u64, used: u64, build_from: Option<u64>) -> bool {
    match build_from {
        Some(from) => bind_run_budget(budget, used.saturating_sub(from)),
        None => bind_run_budget(run_limit(budget, None), used),
    }
}

/// The plan is final: from now the run spends the budget it earned. Written
/// once; a later step reads it back.
pub async fn building_starts(state: &WorkerState, team: &str, run_id: &str) {
    use aws_sdk_dynamodb::types::AttributeValue as Av;
    let Some(used) = common::usage::earned_meters()
        .iter()
        .find(|m| m.agent == "run")
        .map(|m| m.used())
    else {
        return;
    };
    let wrote = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", Av::S(team.to_string()))
        .key("run_id", Av::S(run_id.to_string()))
        .update_expression("SET #f = :n")
        .condition_expression("attribute_exists(earned_tokens) AND attribute_not_exists(#f)")
        .expression_attribute_names("#f", BUILD_FROM)
        .expression_attribute_values(":n", Av::N(used.to_string()))
        .return_values(aws_sdk_dynamodb::types::ReturnValue::AllNew)
        .send()
        .await;
    match wrote {
        Ok(out) => {
            let budget = out
                .attributes()
                .and_then(|a| a.get("earned_tokens")?.as_n().ok()?.parse::<f64>().ok())
                .map_or(0, |n| n as u64);
            bind_run_budget(budget, 0);
        }
        Err(e) if common::run_fail::is_condition_failed(&e) => {}
        Err(e) => {
            warn!(run_id, error = %common::run_fail::error_text(&e), "Where the build's budget starts was not kept")
        }
    }
}

/// Holds a unit of work that is not the run's own (a review, a plan, a
/// follow-up round) to its earned budget for the length of the guard. No
/// run is stopped: the agent is shown its line each step and told to wrap up
/// at nine tenths, and its calls close at one and a half times the budget.
/// `None` outside a message's allowance, where nothing would count or stop,
/// so the brief promises the line only when this returned a guard.
pub fn bind_unit_budget(agent: &str, limit: u64) -> Option<common::usage::EarnedGuard> {
    if limit == 0 {
        return None;
    }
    common::usage::bind_earned_scoped(
        agent,
        limit,
        (limit as f64 * common::usage::UNIT_STOP_FACTOR) as u64,
    )
}

/// Records on the run that it stopped at its earned budget: the run guard
/// opens (so the run ends with what is done on its pull request) and the
/// sweep counts it as handed back.
pub async fn hand_back_at_budget(state: &WorkerState, team: &str, run_id: &str) {
    use aws_sdk_dynamodb::types::AttributeValue as Av;
    let over = super::run_ceiling::Over::EarnedBudget;
    super::run_guard::record_stop(
        state,
        team,
        run_id,
        over.code(),
        &over.reason_with(&common::run_limits::RunLimits::default()),
    )
    .await;
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", Av::S(team.to_string()))
        .key("run_id", Av::S(run_id.to_string()))
        .update_expression("SET earned_stop_at = if_not_exists(earned_stop_at, :t)")
        .condition_expression("attribute_exists(run_id)")
        .expression_attribute_values(":t", Av::S(chrono::Utc::now().to_rfc3339()))
        .send()
        .await;
}

/// [`pick`] for a unit that belongs to a run and is not the coder's own
/// choice: the planner, follow-up work. A run keeps the strategy it started
/// with for this agent (`earned_<agent>` on the run); the first writer counts
/// the pull.
pub async fn pick_for_run(
    state: &WorkerState,
    team: &str,
    run_id: &str,
    agent: &str,
    repo: &str,
    work: &str,
) -> Pick {
    use aws_sdk_dynamodb::types::AttributeValue as Av;
    let attr = format!("earned_{agent}");
    let run = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", Av::S(team.to_string()))
        .key("run_id", Av::S(run_id.to_string()))
        .send()
        .await
        .ok()
        .and_then(|r| r.item);
    let known = run
        .as_ref()
        .and_then(|i| i.get(&attr))
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default();
    let picked = pick_with(
        state,
        team,
        agent,
        repo,
        work,
        (!known.is_empty()).then_some(known.as_str()),
    )
    .await;
    if known.is_empty() && !run_id.is_empty() && !picked.strategy.is_empty() {
        let wrote = state
            .dynamo
            .update_item()
            .table_name(&state.config.runs_table_name)
            .key("team_id", Av::S(team.to_string()))
            .key("run_id", Av::S(run_id.to_string()))
            .condition_expression("attribute_exists(run_id) AND attribute_not_exists(#a)")
            .update_expression("SET #a = :v")
            .expression_attribute_names("#a", &attr)
            .expression_attribute_values(":v", Av::S(picked.strategy.clone()))
            .send()
            .await
            .is_ok();
        if wrote {
            store(state).count_pull(team, agent, &picked.strategy).await;
        }
    }
    picked
}

impl Pick {
    /// The brief the agent is shown. `steps_line` is true only where the
    /// agent's loop prints the used and left line after each step (a budget
    /// is bound to the message: [`bind_run_budget`], [`bind_unit_budget`]).
    pub fn brief(&self, steps_line: bool) -> String {
        let usd_per_token = self.usd_per_token;
        let b = brief::Brief {
            agent: self.agent.clone(),
            budget_tokens: self.budget_tokens,
            budget_usd: usd_per_token.map(|p| p * self.budget_tokens as f64),
            similar_range: self.similar_range,
            hard_limit_tokens: self.hard_limit_tokens,
            steps_line,
        };
        let text = b.text();
        match brief::check(&text) {
            Ok(()) => text,
            Err(e) => {
                warn!(error = %e, "A budget brief failed its own check and was not given");
                String::new()
            }
        }
    }

    /// The prompt addition and the brief together.
    pub fn block(&self, steps_line: bool) -> String {
        format!("{}{}", self.addendum, self.brief(steps_line))
    }
}

// ── The sweep ───────────────────────────────────────────────────────────

/// What one sweep did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Report {
    pub teams: usize,
    pub rescored: usize,
    pub settled: usize,
    pub retired: usize,
    pub audited: usize,
    pub judged: usize,
    pub frozen: usize,
    pub proposals: usize,
    pub second_readings: usize,
}

pub async fn sweep(state: &WorkerState) -> Report {
    let mut report = Report::default();
    for team in super::learning_wait::teams(state).await {
        report.teams += 1;
        maintain(state, &team, &mut report).await;
    }
    info!(?report, "Earned budget sweep done");
    report
}

fn week_of(now: chrono::DateTime<chrono::Utc>) -> String {
    use chrono::Datelike;
    let w = now.iso_week();
    format!("{}-W{:02}", w.year(), w.week())
}

async fn maintain(state: &WorkerState, team: &str, report: &mut Report) {
    let st = store(state);
    let now = chrono::Utc::now();
    let now_s = now.to_rfc3339();
    // The records are rebuilt every few minutes at most; the one-time
    // re-score goes on while it has work, whatever the last rebuild was.
    let progress = st.rescore_progress(team).await;
    let rescoring = progress["done"] != serde_json::Value::Bool(true);
    let built = st.stats_built_at(team).await;
    let fresh = chrono::DateTime::parse_from_rfc3339(&built)
        .map(|b| (now - b.with_timezone(&chrono::Utc)).num_minutes() < REBUILD_EVERY_MINUTES)
        .unwrap_or(false);
    if fresh && !rescoring {
        return;
    }
    let since = read_since(now, rescoring);
    let mut events = match st.events_since(team, &since).await {
        Ok(e) => e,
        Err(e) => {
            warn!(team_id = team, error = %e, "Earned budget: could not read the events");
            return;
        }
    };
    if rescoring {
        rescore(state, &st, team, &mut events, &now_s, report).await;
    }
    record_hand_backs(state, &st, team, &mut events, &now_s).await;
    // Merges whose window ended with no revert and no incident settle.
    let due = ledger::stayed_due(&events, &now_s);
    if !due.is_empty() {
        let fresh_events = st.record_all(&due).await;
        report.settled += fresh_events;
        events.extend(due);
    }
    let weights = st.weights(team).await;
    let results = ledger::unit_results(&events, &weights, &now_s);
    let rows = earned_store::rows_from(&results);
    if let Err(e) = st.put_stat_rows(team, &rows).await {
        warn!(team_id = team, error = %e, "Earned budget: could not keep the strategy records");
        return;
    }
    retire_losers(&st, team, &rows, report).await;
    // Second readings, where the team turned them on (off by default).
    report.second_readings += super::second_reading::tick(state, &st, team, &events, &rows).await;
    check_independently(state, &st, team, &results, &events, now, report).await;
    propose_variants(state, &st, team, &rows, now, report).await;
}

/// Where the sweep's reading of events starts. The strategy records only
/// need the settling window, but the re-score rebuilds counters that are
/// lifetime totals, so it reads every event that is kept.
fn read_since(now: chrono::DateTime<chrono::Utc>, rescoring: bool) -> String {
    if rescoring {
        String::new()
    } else {
        (now - chrono::Duration::days(WINDOW_DAYS)).to_rfc3339()
    }
}

/// A run that stopped to ask a person (a reason on the human-only list)
/// is recorded as handed back: it counts for no strategy, for or against.
async fn record_hand_backs(
    state: &WorkerState,
    st: &Store,
    team: &str,
    events: &mut Vec<RewardEvent>,
    now: &str,
) {
    use aws_sdk_dynamodb::types::AttributeValue as Av;
    let mut start = None;
    let mut found = vec![];
    for _ in 0..10 {
        let Ok(page) = state
            .dynamo
            .query()
            .table_name(&state.config.runs_table_name)
            .key_condition_expression("team_id = :t")
            .filter_expression(
                "attribute_exists(earned_agent) AND (attribute_exists(waiting_on) OR \
                 attribute_exists(earned_stop_at) OR attribute_exists(sibling_lost_at))",
            )
            .expression_attribute_values(":t", Av::S(team.to_string()))
            .set_exclusive_start_key(start.take())
            .send()
            .await
        else {
            break;
        };
        for i in page.items() {
            // A run that stopped to ask a person, or that stopped at the
            // budget it earned, handed its work back: neither is a result of
            // the strategy, for or against it.
            let at_budget = i.contains_key("earned_stop_at");
            // The attempt that was not kept of a pair of two: handed back,
            // never a failure of the strategy it ran.
            let lost = i.contains_key("sibling_lost_at");
            let handed = at_budget
                || lost
                || common::run_wait::WaitingOn::of_item(i)
                    .map(|w| !w.handback.is_empty())
                    .unwrap_or(false);
            if !handed {
                continue;
            }
            let s = |k: &str| {
                i.get(k)
                    .and_then(|v| v.as_s().ok())
                    .cloned()
                    .unwrap_or_default()
            };
            let n = |k: &str| {
                i.get(k)
                    .and_then(|v| v.as_n().ok())
                    .and_then(|v| v.parse::<f64>().ok())
                    .unwrap_or(0.0)
            };
            let run = s("run_id");
            if run.is_empty()
                || events
                    .iter()
                    .any(|e| e.run_id == run && e.kind == Some(RewardKind::HandedBack))
            {
                continue;
            }
            let mut e = RewardEvent::new(
                team,
                RewardKind::HandedBack,
                &s("earned_agent"),
                now,
                &format!("handed_back#{run}"),
            )
            .with_repo(&format!("{}/{}", s("repo_owner"), s("repo_name")), 0)
            .with_detail(if lost {
                "The other attempt at the ticket was kept; this attempt is handed back"
            } else if at_budget {
                "Stopped at its earned budget and handed back what is done and what is left"
            } else {
                "Stopped and asked a person"
            })
            .with_source("worker:hand_back")
            .with_cost(n("cost_usd"))
            .with_tokens((n("tokens_in") + n("tokens_out")) as u64);
            e.run_id = run;
            e.variant = s("prompt_variant");
            e.work = s("earned_work");
            found.push(e);
        }
        match page.last_evaluated_key() {
            Some(k) if !k.is_empty() => start = Some(k.clone()),
            _ => break,
        }
    }
    if !found.is_empty() {
        st.record_all(&found).await;
        events.extend(found);
    }
    let _ = now;
}

/// The one-time re-scoring of history with the clean rules: idempotent
/// (the same events always give the same credits, and a credit already set
/// is not written again), resumable (a tick changes at most
/// [`RESCORE_PER_TICK`] events and the next one goes on) and logged.
async fn rescore(
    state: &WorkerState,
    st: &Store,
    team: &str,
    events: &mut [RewardEvent],
    now: &str,
    report: &mut Report,
) {
    let judged = st.all_judged(team).await.unwrap_or_default();
    let todo = ledger::rescore_history(events, &judged);
    let total_before = st
        .rescore_progress(team)
        .await
        .get("changed")
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let mut applied = 0usize;
    for c in todo.iter().take(RESCORE_PER_TICK) {
        if let Err(e) = st.set_credit(team, &c.sk, &c.credit).await {
            warn!(team_id = team, error = %e, "Re-score: could not set a credit");
            continue;
        }
        if let Some(e) = events.iter_mut().find(|e| e.sk() == c.sk) {
            e.credit = c.credit.clone();
        }
        applied += 1;
    }
    report.rescored += applied;
    let left = todo.len().saturating_sub(applied);
    if left == 0 {
        // Every credit is set: the counters, examples and lessons that were
        // built from the old credits are rebuilt from the clean events.
        rebuild_counters(state, st, team, events).await;
        let removed = remove_old_memory(state, st, team, events).await;
        st.put_rescore_progress(
            team,
            &serde_json::json!({
                "done": true,
                "changed": total_before + applied as u64,
                "finished_at": now,
                "removed_memory": removed,
            }),
        )
        .await;
        info!(
            team_id = team,
            changed = total_before + applied as u64,
            removed_memory = removed,
            "History re-scored with the clean ledger"
        );
    } else {
        st.put_rescore_progress(
            team,
            &serde_json::json!({
                "done": false,
                "changed": total_before + applied as u64,
                "left": left,
                "at": now,
            }),
        )
        .await;
        info!(team_id = team, applied, left, "History re-scoring goes on");
    }
}

async fn rebuild_counters(_state: &WorkerState, st: &Store, team: &str, events: &[RewardEvent]) {
    for ((agent, arm), by_kind) in earned_store::arm_counters(events) {
        if let Err(e) = st.set_arm_counters(team, &agent, &arm, &by_kind).await {
            warn!(team_id = team, error = %e, "Re-score: could not set a strategy's counters");
        }
    }
    for ((repo, category), (a, d, i)) in earned_store::category_counters(events) {
        // A category counter that was never written has nothing to correct.
        let _ = st
            .set_category_counts(team, &repo, &category, a, d, i)
            .await;
    }
}

/// Examples built from signals that no longer count, and lessons that are
/// lists of closed pull requests, are removed: memory is rebuilt from clean
/// events only.
async fn remove_old_memory(
    _state: &WorkerState,
    st: &Store,
    team: &str,
    events: &[RewardEvent],
) -> usize {
    let mut removed = 0;
    for e in events.iter().filter(|e| !e.counts() && !e.repo.is_empty()) {
        let Some(thread) = e.dedup.split_once('#').map(|(_, t)| t.to_string()) else {
            continue;
        };
        let id = common::rewards::exemplars::id_for(&e.repo, e.pr, &thread);
        let sk = format!("REWARDEX#{}#{id}", e.repo);
        if st.delete_record(team, &sk).await.is_ok() {
            removed += 1;
        }
    }
    if let Ok(items) = st
        .query_prefix(team, common::rewards::store::LESSON_PREFIX, None)
        .await
    {
        for i in items {
            let text = i
                .get("text")
                .and_then(|v| v.as_s().ok())
                .cloned()
                .unwrap_or_default();
            let sk = i
                .get("sk")
                .and_then(|v| v.as_s().ok())
                .cloned()
                .unwrap_or_default();
            if common::rewards::lessons::is_list_style(&text)
                && st.delete_record(team, &sk).await.is_ok()
            {
                removed += 1;
            }
        }
    }
    removed
}

async fn retire_losers(
    st: &Store,
    team: &str,
    rows: &[earned_store::StatRow],
    report: &mut Report,
) {
    let states = st.states(team).await.unwrap_or_default();
    let weights_pulls = BTreeMap::new();
    for agent in rev::AGENTS {
        let mut all = strategies::builtin(agent);
        all.extend(st.trial_strategies(team, agent).await);
        let retired = earned_store::retired_from(&states, agent);
        let pinned = st.pin(team, agent).await;
        let cands =
            earned_store::candidates_for(rows, agent, &all, &weights_pulls, &retired, "", "");
        let name = |k: &str| {
            all.iter()
                .find(|s| s.key == k)
                .map(|s| s.label.clone())
                .unwrap_or_else(|| k.replace('_', " "))
        };
        for r in earned::retirements_named(&cands, pinned.as_deref(), &name) {
            if st
                .retire(team, agent, &r.key, &r.evidence, "The allocator")
                .await
                .unwrap_or(false)
            {
                report.retired += 1;
                info!(team_id = team, agent, strategy = %r.key, "Strategy retired");
            }
        }
    }
}

// ── The independent check ───────────────────────────────────────────────

/// The judge's model: a Claude model other than the one that did the work
/// (`audit::judge_model_for`: Opus work by Sonnet, the rest by Opus).
pub(crate) fn judge_model(worker_model: &str) -> Option<String> {
    let m = audit::judge_model_for(worker_model);
    audit::independent(worker_model, m).then(|| m.to_string())
}

/// Asks the judge one question through the metered model helper, so the
/// call is counted like every other model call.
pub(crate) async fn ask_judge(
    state: &WorkerState,
    team: &str,
    model: &str,
    system: &str,
    user: &str,
) -> Option<String> {
    let provider = crate::agent::provider::ModelProvider::load_for_team(
        &state.dynamo,
        &state.config.settings_table_name,
        team,
    )
    .await
    .ok()?;
    let mut usage = TokenUsage::default();
    // Its own feature: counted and capped apart from every agent's work.
    common::usage::with_feature(
        common::usage::feature::REWARD_JUDGE,
        crate::agent::provider::converse_simple(state, &provider, model, system, user, &mut usage),
    )
    .await
    .ok()
}

/// What contradicted a credit, from the unit's own events: `reverted`,
/// `incident` or `closed`.
fn found_of(events: &[RewardEvent], unit: &str) -> &'static str {
    let has = |k: RewardKind| {
        events
            .iter()
            .any(|e| ledger::unit_of(e) == unit && e.counts() && e.kind == Some(k))
    };
    if has(RewardKind::PrReverted) {
        "reverted"
    } else if has(RewardKind::IncidentLinked) {
        "incident"
    } else {
        "closed"
    }
}

/// Dollars the judge's feature spent today, from the usage rows.
pub(crate) async fn judge_spent_today(
    state: &WorkerState,
    team: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> f64 {
    let analytics = std::env::var("ANALYTICS_TABLE_NAME").unwrap_or_default();
    if analytics.is_empty() {
        return 0.0;
    }
    common::token_watch::load_day(
        &state.dynamo,
        &analytics,
        team,
        &now.format("%Y-%m-%d").to_string(),
    )
    .await
    .get(common::usage::feature::REWARD_JUDGE)
    .map(|s| s.usd)
    .unwrap_or(0.0)
}

async fn check_independently(
    state: &WorkerState,
    st: &Store,
    team: &str,
    results: &[ledger::UnitResult],
    events: &[RewardEvent],
    now: chrono::DateTime<chrono::Utc>,
    report: &mut Report,
) {
    let week = week_of(now);
    let now_s = now.to_rfc3339();
    let mut records = st.audits(team).await.unwrap_or_default();
    let known: BTreeSet<String> = records.iter().map(|r| r.unit.clone()).collect();
    let mut fresh_units: BTreeSet<String> = BTreeSet::new();
    // New results into the random tenth.
    let mut fresh = vec![];
    for r in results.iter().filter(|r| {
        matches!(
            r.settlement.state,
            ledger::State::Provisional | ledger::State::Settled
        ) && r.settlement.value > 0.0
    }) {
        if known.contains(&r.unit) || !audit::sampled(&r.unit, &week) {
            continue;
        }
        let worker_model = events
            .iter()
            .find(|e| ledger::unit_of(e) == r.unit && !e.model.is_empty())
            .map(|e| e.model.clone())
            .unwrap_or_default();
        fresh.push(audit::Record {
            unit: r.unit.clone(),
            agent: r.agent.clone(),
            repo: r.repo.clone(),
            strategy: r.strategy.clone(),
            at: now_s.clone(),
            credited: r.settlement.value,
            judge_agrees: None,
            outcome_contradicts: false,
            outcome_checked: r.settlement.state == ledger::State::Settled,
            outcome_stood: false,
            pr: events
                .iter()
                .find(|e| ledger::unit_of(e) == r.unit && e.pr > 0)
                .map(|e| e.pr)
                .unwrap_or(0),
            found: String::new(),
            judge_model: String::new(),
            worker_model,
            reason: String::new(),
        });
    }
    fresh_units.extend(fresh.iter().map(|r| r.unit.clone()));
    records.extend(fresh);
    // Settle what was sampled early: a credit given at merge that the final
    // result turned into a loss contradicts the credit.
    let by_unit: BTreeMap<&str, &ledger::UnitResult> =
        results.iter().map(|r| (r.unit.as_str(), r)).collect();
    let mut judged_now = 0;
    // The judge's team setting and what it spent today: off, or out of its
    // small daily budget, the check reads from outcomes alone.
    let judge_settings =
        common::rewards::judge::load(&state.dynamo, &state.config.settings_table_name, team).await;
    let mut judge_spent = judge_spent_today(state, team, now).await;
    for rec in records.iter_mut() {
        let before = rec.clone();
        if let Some(r) = by_unit.get(rec.unit.as_str()) {
            if r.settlement.state == ledger::State::Settled {
                rec.outcome_checked = true;
                rec.outcome_contradicts = rec.credited > 0.0 && r.settlement.value <= 0.0;
                rec.outcome_stood = r.settlement.value > 0.0;
                if rec.outcome_contradicts {
                    rec.found = found_of(events, &rec.unit).into();
                    if rec.reason.is_empty() {
                        rec.reason =
                            "credited at merge, then reverted or tied to an incident".into();
                    }
                }
            }
        }
        // A judge of another Claude model reads it, once, from what the ledger
        // holds: the finding or the change's notes and what people did.
        if rec.judge_agrees.is_none()
            && judged_now < JUDGE_PER_TICK
            && judge_settings.may_spend(judge_spent)
        {
            if let Some(model) = judge_model(&rec.worker_model) {
                let facts: Vec<String> = events
                    .iter()
                    .filter(|e| ledger::unit_of(e) == rec.unit)
                    .map(|e| {
                        format!(
                            "{}: {}{}",
                            e.kind.map(|k| k.label()).unwrap_or(""),
                            e.detail,
                            if e.diff.is_empty() {
                                String::new()
                            } else {
                                format!("\n{}", e.diff.join("\n"))
                            }
                        )
                    })
                    .collect();
                let (system, user) = audit::judge_prompt(
                    &rec.agent,
                    &facts.join("\n"),
                    &format!("credited {:.2}", rec.credited),
                );
                if let Some(reply) = ask_judge(state, team, &model, &system, &user).await {
                    // A verdict counts only with evidence quoted from what
                    // the judge was shown.
                    rec.judge_agrees = audit::parse_judgment(&reply, &user);
                    // A rough charge so one tick cannot pass the day's budget
                    // before the hourly rows catch up.
                    judge_spent += common::usage::list_usd_per_token(&model)
                        * ((system.len() + user.len() + reply.len()) as f64 / 3.0);
                    rec.judge_model = model;
                    rec.reason = common::truncate_str(reply.trim(), 300).to_string();
                    judged_now += 1;
                    report.judged += 1;
                }
            }
        }
        // Filed under the week it was sampled in, so writing it again is
        // the same record, never a copy under this week.
        let sampled_week = chrono::DateTime::parse_from_rfc3339(&rec.at)
            .map(|t| week_of(t.with_timezone(&chrono::Utc)))
            .unwrap_or_else(|_| week.clone());
        // Only a new or changed record is written: an unchanged one keeps
        // the expiry it was given.
        if fresh_units.contains(&rec.unit) || *rec != before {
            if let Err(e) = st.put_audit(team, &sampled_week, rec).await {
                warn!(team_id = team, error = %e, "Could not keep an audit record");
            }
        }
    }
    report.audited += records.len();
    // Drift, and the freeze it may bring.
    let recent: Vec<audit::Record> = records
        .iter()
        .filter(|r| r.at.as_str() >= (now - chrono::Duration::days(60)).to_rfc3339().as_str())
        .cloned()
        .collect();
    let d = audit::drift(&recent);
    let states = st.states(team).await.unwrap_or_default();
    let was = earned::Freeze {
        frozen: earned_store::frozen_from(&states),
        ..Default::default()
    };
    let decided = audit::decide_freeze(&d, &now_s, &was);
    if decided.frozen != was.frozen && st.set_freeze(team, &decided).await.is_ok() {
        report.frozen += usize::from(decided.frozen);
        // Told once per freeze, and only when it starts: ending one is not
        // something an admin must act on.
        if decided.frozen
            && st
                .first_sight(team, &format!("frozen#{}", decided.since))
                .await
        {
            email_admins(state, team, &decided, &d, &recent, events, true).await;
            // The hold's email lists the same changes: no second email this
            // week for them.
            let _ = st.first_sight(team, &format!("digest#{week}")).await;
        }
    }
    // The weekly sample, once a week, and only when something was checked and
    // an outcome contradicted a credit.
    if weekly_check_worth_sending(&d)
        && !recent.is_empty()
        && st.first_sight(team, &format!("digest#{week}")).await
    {
        email_admins(state, team, &decided, &d, &recent, events, false).await;
    }
}

/// The weekly check is mailed only when results were checked and an outcome
/// contradicted a credit: otherwise there is nothing for a person to do.
fn weekly_check_worth_sending(d: &audit::Drift) -> bool {
    d.checked > 0 && d.contradicted > 0
}

async fn admin_emails(state: &WorkerState, team: &str) -> Vec<String> {
    use aws_sdk_dynamodb::types::AttributeValue as Av;
    let mut out = Vec::new();
    let mut start = None;
    for _ in 0..20 {
        let Ok(resp) = state
            .dynamo
            .query()
            .table_name(&state.config.users_table_name)
            .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
            .expression_attribute_values(":pk", Av::S(team.to_string()))
            .expression_attribute_values(":p", Av::S("USER#".into()))
            .set_exclusive_start_key(start.take())
            .send()
            .await
        else {
            break;
        };
        for i in resp.items() {
            let s = |k: &str| {
                i.get(k)
                    .and_then(|v| v.as_s().ok())
                    .cloned()
                    .unwrap_or_default()
            };
            let (email, role) = (s("email"), s("role"));
            if !email.is_empty() && s("status") != "invited" && (role == "owner" || role == "admin")
            {
                out.push(email);
            }
        }
        match resp.last_evaluated_key() {
            Some(k) => start = Some(k.clone()),
            None => break,
        }
    }
    out
}

/// What a checked result is called and where it lives: the pull request's
/// title and number, its CoderHelm page and its GitHub address.
async fn item_of(
    state: &WorkerState,
    team: &str,
    app: &str,
    r: &audit::Record,
    events: &[RewardEvent],
) -> audit_mail::Item {
    // When it was reverted, tied to an incident or closed, and by what.
    let (when, by) = audit_mail::what_happened(events, &r.unit);
    use aws_sdk_dynamodb::types::AttributeValue as Av;
    let pr = r.pull_number();
    let (mut title, mut page) = (String::new(), String::new());
    if let Some(run) = r.unit.strip_prefix("run:") {
        let run = run.split(':').next().unwrap_or("");
        page = format!("{app}/runs/detail?id={run}");
        if let Some(item) = state
            .dynamo
            .get_item()
            .table_name(&state.config.runs_table_name)
            .key("team_id", Av::S(team.to_string()))
            .key("run_id", Av::S(run.to_string()))
            .send()
            .await
            .ok()
            .and_then(|o| o.item)
        {
            title = item
                .get("title")
                .and_then(|v| v.as_s().ok())
                .cloned()
                .unwrap_or_default();
        }
    } else if let Some(sk) = r.unit.strip_prefix("review:") {
        if pr > 0 {
            page = format!("{app}/reviewer/pr?repo={}&pr={pr}", r.repo);
        }
        if let Some(item) = state
            .dynamo
            .get_item()
            .table_name(&state.config.settings_table_name)
            .key("pk", Av::S(team.to_string()))
            .key("sk", Av::S(sk.to_string()))
            .send()
            .await
            .ok()
            .and_then(|o| o.item)
        {
            title = item
                .get("pr_title")
                .and_then(|v| v.as_s().ok())
                .cloned()
                .unwrap_or_default();
        }
    }
    audit_mail::Item {
        agent: r.agent.clone(),
        repo: r.repo.clone(),
        pr,
        title,
        page,
        pull: if pr > 0 && !r.repo.is_empty() {
            format!("https://github.com/{}/pull/{pr}", r.repo)
        } else {
            String::new()
        },
        finding: audit_mail::finding_of(r),
        when,
        by,
    }
}

/// Mails the admins what went wrong as the standard CoderHelm email
/// (`reward_check`, or `reward_frozen` when a hold on budgets starts).
/// Nothing is built when nothing went wrong.
async fn email_admins(
    state: &WorkerState,
    team: &str,
    freeze: &earned::Freeze,
    d: &audit::Drift,
    recent: &[audit::Record],
    events: &[RewardEvent],
    hold_starts: bool,
) {
    let app = common::public_urls::app_url(&state.config.stage);
    // Only results that were really checked are named, the ones that did
    // not hold first.
    let checked: Vec<audit::Record> = recent
        .iter()
        .filter(|r| r.judge_agrees.is_some() || r.outcome_checked || r.outcome_contradicts)
        .cloned()
        .collect();
    // Only what went wrong is named: the email counts the rest.
    let mut items = Vec::new();
    for r in audit::weekly_sample(&checked)
        .iter()
        .filter(|r| audit_mail::finding_of(r).went_wrong())
        .take(common::mail::templates::CHECK_MAX)
    {
        items.push(item_of(state, team, app, r, events).await);
    }
    let team_name = match super::weekly_summary::team_name(state, team).await {
        n if n.trim().is_empty() => "Your team".to_string(),
        n => n,
    };
    let Some((template, params)) = audit_mail::weekly(
        &team_name,
        d,
        freeze,
        hold_starts,
        &items,
        &format!("{app}/learning/"),
    ) else {
        return;
    };
    let host = common::public_urls::host_of(app).to_string();
    let Ok((t, v)) =
        common::mail::templates::check(template, &params, std::slice::from_ref(&host), false)
    else {
        warn!(
            team_id = team,
            "The reward check email did not pass its own template check"
        );
        return;
    };
    // The install's (or the hosted deployment's) own email: its subject may
    // name the change; the relay writes its own from the same values.
    let hosted = common::mail::deployment() == common::mail::Deployment::Hosted;
    let email = common::mail::templates::render_own(t, &v, &host, hosted);
    for to in admin_emails(state, team).await {
        let mail = common::mail::Mail {
            kind: template.into(),
            to: to.clone(),
            template,
            params: params.clone(),
            ses: common::mail::SesBody::Simple {
                subject: email.subject.clone(),
                text: email.text.clone(),
                html: Some(email.html.clone()),
                headers: vec![],
            },
        };
        let sending = common::deliveries::Clock::start();
        let sent = common::mail::send(&crate::clients::email::sender(state), &mail).await;
        let send_ms = sending.ms();
        common::deliveries::record(
            &state.dynamo,
            &state.config.settings_table_name,
            team,
            &common::mail::delivery(template, &to, &sent, send_ms),
        )
        .await;
        if let Err(err) = sent {
            warn!(team_id = team, code = %err.code, "The reward check email was not sent");
        }
    }
}

// ── New variants from what winners do ───────────────────────────────────

async fn propose_variants(
    state: &WorkerState,
    st: &Store,
    team: &str,
    rows: &[earned_store::StatRow],
    now: chrono::DateTime<chrono::Utc>,
    report: &mut Report,
) {
    let proposals = st.proposals(team).await;
    let states = st.states(team).await.unwrap_or_default();
    // One agent per tick keeps the cost of this at one model call.
    for agent in rev::AGENTS {
        let mine: Vec<&strategies::Proposal> =
            proposals.iter().filter(|p| p.agent == *agent).collect();
        let in_trial = mine.iter().filter(|p| p.status == "trial").count();
        let recent = mine.iter().any(|p| {
            chrono::DateTime::parse_from_rfc3339(&p.at)
                .map(|t| (now - t.with_timezone(&chrono::Utc)).num_days() < PROPOSE_EVERY_DAYS)
                .unwrap_or(false)
        });
        if in_trial >= MAX_TRIALS || recent {
            continue;
        }
        let retired = earned_store::retired_from(&states, agent);
        let all = strategies::builtin(agent);
        let cands =
            earned_store::candidates_for(rows, agent, &all, &BTreeMap::new(), &retired, "", "");
        // Only from a record worth learning from: a strategy with enough
        // settled results whose value per dollar is the best.
        let Some(best) = cands
            .iter()
            .filter(|c| c.stats.n >= earned::MIN_RETIRE && !c.retired)
            .max_by(|a, b| {
                a.stats
                    .per_dollar()
                    .partial_cmp(&b.stats.per_dollar())
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
        else {
            continue;
        };
        let winners: Vec<strategies::Strategy> =
            all.iter().filter(|s| s.key == best.key).cloned().collect();
        let (system, user) = strategies::proposal_prompt(agent, &winners);
        let Ok(provider) = crate::agent::provider::ModelProvider::load_for_team(
            &state.dynamo,
            &state.config.settings_table_name,
            team,
        )
        .await
        else {
            continue;
        };
        let mut usage = TokenUsage::default();
        let reply = crate::agent::provider::converse_simple(
            state,
            &provider,
            provider.primary_model_id(),
            &system,
            &user,
            &mut usage,
        )
        .await;
        let Ok(reply) = reply else { continue };
        let Some(v) = first_json(&reply) else {
            continue;
        };
        let p = strategies::propose(
            agent,
            v["key"].as_str().unwrap_or(""),
            v["label"].as_str().unwrap_or(""),
            v["text"].as_str().unwrap_or(""),
            std::slice::from_ref(&best.key),
            &now.to_rfc3339(),
        );
        if st.put_proposal(team, &p).await.is_ok() {
            report.proposals += 1;
            if p.status == "trial" {
                let c = changes::Change {
                    id: ulid::Ulid::new().to_string(),
                    repo: changes::TEAM_REPO.into(),
                    kind: changes::KIND_VARIANT.into(),
                    key: format!("{agent}:proposal"),
                    from: String::new(),
                    to: p.strategy.key.clone(),
                    reason: format!(
                        "CoderHelm proposed `{}` from what `{}` does; it passed the incident checks",
                        p.strategy.key, best.key
                    ),
                    at: now.to_rfc3339(),
                    ..Default::default()
                };
                let _ = st.apply_change(team, &c).await;
            }
        }
        break;
    }
}

fn first_json(text: &str) -> Option<serde_json::Value> {
    let a = text.find('{')?;
    let b = text.rfind('}')?;
    serde_json::from_str(&text[a..=b]).ok()
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_earned_budget_never_shrinks_a_plan_or_picks_its_model() {
        use common::rewards::{event as rev, models};
        // A small ticket's observed plan was 20k tokens and the strategy
        // earned half: the plan still gets the planner's standard budget.
        let (base, factor) = super::planning_floor(rev::AGENT_PLANNER, 20_000, 0.5);
        assert_eq!(base, 400_000);
        assert_eq!(factor, 1.0);
        // Earning more still raises it.
        assert_eq!(
            super::planning_floor(rev::AGENT_PLANNER, 600_000, 1.5),
            (600_000, 1.5)
        );
        // Other agents are unchanged.
        assert_eq!(
            super::planning_floor(rev::AGENT_CODER, 20_000, 0.5),
            (20_000, 0.5)
        );
        // The planner has no model strategies: nothing the allocator draws
        // can move the plan off the planning model.
        assert!(!models::has_model_choice(rev::AGENT_PLANNER));
        assert!(models::allowed_models(rev::AGENT_PLANNER, &Default::default()).is_empty());
    }

    #[test]
    fn the_weekly_check_is_not_mailed_when_nothing_was_checked_or_contradicted() {
        let d = |checked, contradicted| audit::Drift {
            judged: checked,
            disagreed: 0,
            outranked: 0,
            contradicted,
            checked,
            rate: 0.0,
            lower: 0.0,
        };
        assert!(!super::weekly_check_worth_sending(&d(0, 0)));
        assert!(!super::weekly_check_worth_sending(&d(12, 0)));
        assert!(super::weekly_check_worth_sending(&d(12, 2)));
    }

    use super::*;

    #[test]
    fn the_rescore_reads_every_kept_event_and_the_sweep_only_the_window() {
        let now = chrono::DateTime::parse_from_rfc3339("2026-12-09T12:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        assert_eq!(read_since(now, true), "");
        assert!(read_since(now, false).starts_with("2026-08-11"));
    }

    #[test]
    fn a_security_fix_run_is_its_own_agent() {
        use crate::models::TicketMessage;
        use common::messages::TicketSource;
        let sec = TicketMessage {
            source: TicketSource::Alert,
            sender: "security".into(),
            requester: Some(common::requester::Requester::coderhelm(
                common::requester::SECURITY,
            )),
            ..Default::default()
        };
        assert_eq!(agent_for_ticket(&sec), rev::AGENT_SECURITY_FIX);
        let alert = TicketMessage {
            source: TicketSource::Alert,
            sender: "alert".into(),
            ..Default::default()
        };
        assert_eq!(agent_for_ticket(&alert), rev::AGENT_ALERT_FIX);
        assert_eq!(
            agent_for_ticket(&TicketMessage::default()),
            rev::AGENT_CODER
        );
    }

    #[test]
    fn kinds_of_work_are_few_and_stable() {
        assert_eq!(work_kind("simple"), "small");
        assert_eq!(work_kind("complex"), "complex");
        assert_eq!(work_kind("medium"), "medium");
        assert_eq!(work_kind(""), "medium");
    }

    #[test]
    fn the_brief_of_a_pick_states_its_budget_and_passes_the_check() {
        let p = Pick {
            agent: rev::AGENT_CODER.into(),
            strategy: "standard".into(),
            addendum: String::new(),
            factor: 1.4,
            budget_tokens: 1_260_000,
            similar_range: Some((400_000, 900_000)),
            hard_limit_tokens: Some(4_000_000),
            why: "Sampled".into(),
            usd_per_token: Some(6.0 / 900_000.0),
            model: String::new(),
            model_chosen: false,
        };
        let b = p.brief(true);
        assert!(b.contains("1.3M tokens (about $8.40)"), "{b}");
        assert!(b.contains("400k to 900k"));
        // The factor itself is never shown to the agent.
        assert!(!b.contains("1.4"));
        assert!(!b.to_lowercase().contains("multiplier"));
    }

    #[test]
    fn a_week_is_named_the_same_for_the_whole_week() {
        let a = chrono::DateTime::parse_from_rfc3339("2026-12-07T01:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let b = chrono::DateTime::parse_from_rfc3339("2026-12-13T23:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        assert_eq!(week_of(a), week_of(b));
        assert_eq!(week_of(a), "2026-W50");
    }

    #[test]
    fn an_audit_is_filed_under_the_week_it_was_sampled() {
        let src = include_str!("earned.rs");
        assert!(
            src.contains("let sampled_week"),
            "re-writes keep the sampling week"
        );
    }

    #[test]
    fn the_judge_is_another_claude_model_by_default() {
        assert_eq!(
            judge_model("claude-opus-5-6").as_deref(),
            Some("claude-sonnet-5-6")
        );
        assert_eq!(
            judge_model("claude-sonnet-5-6").as_deref(),
            Some("claude-opus-5-6")
        );
        assert_eq!(
            judge_model("claude-haiku-4-5").as_deref(),
            Some("claude-opus-5-6")
        );
        assert_eq!(judge_model("").as_deref(), Some("claude-opus-5-6"));
    }

    #[test]
    fn the_model_reply_is_read_as_json_wherever_it_sits() {
        let v =
            first_json("Here: {\"key\": \"a\", \"label\": \"A\", \"text\": \"t\"} done").unwrap();
        assert_eq!(v["key"], "a");
        assert!(first_json("no json").is_none());
        let _ = RewardKind::PrStayed;
    }
}
