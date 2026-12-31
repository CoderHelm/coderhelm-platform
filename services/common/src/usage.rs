//! Model usage accounting: the one path every model call goes through.
//!
//! Every call is a [`CallRecord`] with an id (Anthropic's `request-id`, or a
//! generated one). [`UsageMeter::record_call`] adds it exactly once: the
//! counter updates and a once-only marker for the id are one transaction, a
//! failed write is retried, and a call that still can't be written is handed
//! to the fallback (a `usage_record` message on the tickets queue) and added
//! later, once. Calls CoderHelm pays for itself (Titan embeddings) are kept
//! under `coderhelm#` counters, apart from the team's ([`BilledTo`]).
//!
//! Each Anthropic response carries four token counts: new (uncached) input,
//! input read from the prompt cache, input written to the cache (5-minute or
//! 1-hour), and output (thinking included, it is billed as output). [`record`]
//! ADDs one call's counts to the team's analytics counters: the month, all
//! time, and the day (the day is what the daily reconciliation compares with
//! Anthropic's own report). It is the ONLY writer of token and cost counters
//! on the analytics table; runs keep their own per-run totals on the run item.
//!
//! Prices live in `model_prices.json` (USD per million tokens, from Anthropic's
//! pricing page). Cost is worked out per call when it is recorded; admins and
//! owners see it under "Where tokens went", next to the prices it came from.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};

use aws_sdk_dynamodb::types::{AttributeValue, TransactWriteItem, Update};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tracing::warn;

/// Where a model call came from. Breakdowns are keyed by these names.
pub mod feature {
    /// Ticket runs: triage, plan, implement, self review, security, PR.
    pub const RUN: &str = "run";
    /// Follow-up work on a run's PR (review comments, CI fixes, conflicts).
    pub const FEEDBACK: &str = "feedback";
    /// PR reviews of people's pull requests.
    pub const REVIEW: &str = "review";
    /// A question asked of a team agent (skills).
    pub const AGENT_ASK: &str = "agent_ask";
    /// Syncing team agents' knowledge.
    pub const SKILL_SYNC: &str = "skill_sync";
    /// Alert triage and alert runs.
    pub const ALERT: &str = "alert";
    /// Security fixes: reachability triage of advisories.
    pub const SECURITY: &str = "security";
    /// Security fixes: the coding runs that open their pull requests.
    pub const SECURITY_FIX: &str = "security_fix";
    /// Repository onboarding.
    pub const ONBOARD: &str = "onboard";
    /// Infrastructure analysis.
    pub const INFRA: &str = "infra";
    /// Plan chat in the dashboard.
    pub const CHAT: &str = "chat";
    /// The company brain chat in the dashboard (questions answered from
    /// knowledge bases, connections, code, memory and data sources).
    pub const BRAIN: &str = "brain";
    /// Executing an approved plan's tasks.
    pub const PLAN: &str = "plan";
    /// The scheduled log analyzer.
    pub const LOG_ANALYSIS: &str = "log_analysis";
    /// Release notes.
    pub const RELEASE_NOTES: &str = "release_notes";
    /// Test result classification.
    pub const TESTS: &str = "tests";
    /// Live source descriptions and tool proposals.
    pub const LIVE_SOURCES: &str = "live_sources";
    /// Reading a connected data source's tables to suggest hidden fields.
    pub const DATA_SOURCE: &str = "data_source";
    /// Learnings extracted into memory after a run.
    pub const MEMORY: &str = "memory";
    /// Titan embeddings for memory (billed to CoderHelm, not the team).
    pub const EMBEDDING: &str = "embedding";
    /// A plugin's run (the plugin itself is the call's tag, `plugin:<id>`).
    pub const PLUGIN: &str = "plugin";
    /// A scheduled skill run (`skill_runs`).
    pub const SKILL_RUN: &str = "skill_run";
    /// The independent check of credited results: a separate Claude model
    /// in a clean context (`rewards::audit`). Its own small daily budget.
    pub const REWARD_JUDGE: &str = "reward_judge";
    /// The app map's part descriptions (only new or changed parts).
    pub const APP_MAP: &str = "app_map";
    /// Navigator: reading what a ticket's plan and pull request change.
    pub const NAVIGATOR: &str = "navigator";
    /// How CoderHelm would do a ticket, made when a person asks for it
    /// (`crate::ticket_approach`).
    pub const APPROACH: &str = "approach";
    /// Second readings: a closed pull request read again by the reviewer's
    /// standard way and one it is trying, never posted, to compare them on
    /// what people did (`rewards::second_reading`). Off unless a team turns
    /// it on, with its own daily token cap.
    pub const SECOND_READING: &str = "second_reading";
    /// CoderHelm's own housekeeping: release checks of the model, records
    /// and sweeps. Named so that a model call made there is never unnamed.
    pub const UPKEEP: &str = "upkeep";
    /// A call made outside any known scope (still counted in every total).
    /// Always CoderHelm's own bug: `model_call_sites` fails the build for one.
    pub const OTHER: &str = "other";

    /// Every feature and the name people see for it. A test fails when a
    /// constant above is missing here.
    pub const LABELS: &[(&str, &str)] = &[
        (RUN, "Ticket runs"),
        (FEEDBACK, "PR follow-ups"),
        (REVIEW, "PR reviews"),
        (AGENT_ASK, "Team agent questions"),
        (SKILL_SYNC, "Team agent sync"),
        (ALERT, "Alerts"),
        (SECURITY, "Security checks"),
        (SECURITY_FIX, "Security fix runs"),
        (ONBOARD, "Onboarding"),
        (INFRA, "Infrastructure analysis"),
        (CHAT, "Plan chat"),
        (BRAIN, "Chat"),
        (PLAN, "Plan tasks"),
        (LOG_ANALYSIS, "Log analysis"),
        (RELEASE_NOTES, "Release notes"),
        (TESTS, "Test results"),
        (LIVE_SOURCES, "Live sources"),
        (DATA_SOURCE, "Data sources"),
        (MEMORY, "Memory"),
        (EMBEDDING, "Search embeddings"),
        (PLUGIN, "Plugins"),
        (SKILL_RUN, "Scheduled skills"),
        (REWARD_JUDGE, "Reward judge"),
        (APP_MAP, "App map"),
        (NAVIGATOR, "Navigator"),
        (APPROACH, "Ticket approaches"),
        (SECOND_READING, "Second readings"),
        (UPKEEP, "Upkeep"),
        (OTHER, "Other"),
    ];

    /// The name people see for a feature, or its key in words for one this
    /// build doesn't know (a newer build's row).
    pub fn label(feature: &str) -> String {
        match LABELS.iter().find(|(k, _)| *k == feature) {
            Some((_, l)) => (*l).to_string(),
            None => {
                let words = feature.replace('_', " ");
                let mut c = words.chars();
                c.next()
                    .map(|f| f.to_uppercase().collect::<String>() + c.as_str())
                    .unwrap_or_default()
            }
        }
    }
}

tokio::task_local! {
    static FEATURE: &'static str;
}

/// Run `fut` with every model call inside it attributed to `feature`.
/// What one message of a run may still spend on model calls. Every call asks
/// it in [`UsageMeter::admit`], so nothing in a run spends past it.
pub struct RunAllowance {
    /// Millionths of a dollar left.
    left: std::sync::atomic::AtomicI64,
    /// Spent since the run guard last looked.
    unreported: std::sync::atomic::AtomicU64,
    /// New input and output tokens this message may still use for the run.
    tokens_left: std::sync::atomic::AtomicI64,
    /// Tokens used since the run's record last took them.
    tokens_unreported: std::sync::atomic::AtomicU64,
    /// Why nothing more may be spent, once something said so.
    closed: std::sync::Mutex<Option<String>>,
    /// The run this message's model calls are for, once it is known. Every
    /// call made inside is added to that run's record by the call's own
    /// write (see [`CallRecord::run_id`]).
    run: std::sync::Mutex<String>,
    /// The earned budgets this message's calls are held to, one per agent
    /// whose unit of work it runs (see [`EarnedMeter`]).
    earned: std::sync::Mutex<Vec<std::sync::Arc<EarnedMeter>>>,
    /// Told once when a call is first refused at an earned budget: the
    /// worker records the stop on the run before the error travels up, so
    /// the handlers that end a run find it already handed back.
    earned_signal: std::sync::Arc<EarnedSignal>,
}

/// The two-way signal between the first call refused at an earned budget and
/// the worker's watcher of the message (`passes::run_ceiling::worked`):
/// `hit` says it happened, `ack` says the stop was recorded.
#[derive(Debug, Default)]
pub struct EarnedSignal {
    pub hit: tokio::sync::Notify,
    pub ack: tokio::sync::Notify,
    fired: std::sync::atomic::AtomicBool,
}

impl EarnedSignal {
    /// The longest a refused call waits for the stop to be recorded.
    pub const ACK_WAIT: std::time::Duration = std::time::Duration::from_secs(10);
}

/// The tokens an agent's unit of work has earned, counted as its model calls
/// land. New input plus output tokens, the same count the run's own ceiling
/// keeps. Reaching the limit closes the message's model calls with
/// [`crate::model_retry::ModelErrorKind::EarnedBudget`], which is never a
/// failure of the strategy: the run hands back what is done and what is left.
#[derive(Debug)]
pub struct EarnedMeter {
    pub agent: String,
    pub limit: u64,
    /// Where the calls close. A run's budget closes them at the limit (the
    /// run hands back what is done); a unit that cannot hand back half way
    /// (a review, a plan, an answer) is told its line and to wrap up at the
    /// limit, and closes at [`UNIT_STOP_FACTOR`] times it.
    pub stop_at: u64,
    used: std::sync::atomic::AtomicU64,
    /// A wrap-up note was given at nine tenths.
    warned: std::sync::atomic::AtomicBool,
    /// A call was refused at the limit.
    hit: std::sync::atomic::AtomicBool,
}

/// How far past its budget a unit that cannot hand back half way runs
/// before its calls close.
pub const UNIT_STOP_FACTOR: f64 = 1.5;

/// The share of the budget at which the agent is told to wrap up.
pub const EARNED_WRAP_UP_SHARE: f64 = 0.9;

impl EarnedMeter {
    pub fn new(agent: &str, limit: u64, used: u64, stop_at: u64) -> Self {
        Self {
            agent: agent.to_string(),
            limit,
            stop_at: stop_at.max(limit),
            used: std::sync::atomic::AtomicU64::new(used),
            warned: std::sync::atomic::AtomicBool::new(false),
            hit: std::sync::atomic::AtomicBool::new(false),
        }
    }

    pub fn used(&self) -> u64 {
        self.used.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn left(&self) -> u64 {
        self.limit.saturating_sub(self.used())
    }

    pub fn reached(&self) -> bool {
        self.limit > 0 && self.used() >= self.limit
    }

    /// Whether the calls close now.
    pub fn closed(&self) -> bool {
        self.limit > 0 && self.used() >= self.stop_at
    }

    /// Whether the call-refusal at the limit happened in this message.
    pub fn was_hit(&self) -> bool {
        self.hit.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// True once, when nine tenths of the budget are used.
    fn take_wrap_up(&self) -> bool {
        self.limit > 0
            && (self.used() as f64) >= EARNED_WRAP_UP_SHARE * self.limit as f64
            && !self.reached()
            && !self.warned.swap(true, std::sync::atomic::Ordering::Relaxed)
    }
}

/// What the run is told when its earned budget closes its model calls.
pub const EARNED_STOP_TEXT: &str = "This work reached the budget it was given, so its model calls \
     stop here. What is done stays on its branch and pull request, and the hand-back says what is left.";

impl RunAllowance {
    pub fn new(left_usd: f64) -> Self {
        Self {
            left: std::sync::atomic::AtomicI64::new((left_usd.max(0.0) * 1e6).min(9e18) as i64),
            unreported: std::sync::atomic::AtomicU64::new(0),
            tokens_left: std::sync::atomic::AtomicI64::new(i64::MAX),
            tokens_unreported: std::sync::atomic::AtomicU64::new(0),
            closed: std::sync::Mutex::new(None),
            run: std::sync::Mutex::new(String::new()),
            earned: std::sync::Mutex::new(Vec::new()),
            earned_signal: Default::default(),
        }
    }

    /// This allowance for the calls of run `run_id`.
    pub fn for_run(self, run_id: &str) -> Self {
        *self.run.lock().unwrap_or_else(|e| e.into_inner()) = run_id.to_string();
        self
    }

    /// This allowance held to `left` more tokens (new input plus output).
    pub fn with_tokens_left(self, left: u64) -> Self {
        self.tokens_left.store(
            left.min(i64::MAX as u64) as i64,
            std::sync::atomic::Ordering::Relaxed,
        );
        self
    }

    /// The tokens counted since this was last asked.
    pub fn take_tokens(&self) -> u64 {
        self.tokens_unreported
            .swap(0, std::sync::atomic::Ordering::Relaxed)
    }

    fn refused(&self) -> Option<(crate::model_retry::ModelErrorKind, String)> {
        use crate::model_retry::ModelErrorKind as K;
        if let Some(why) = self
            .closed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
        {
            return Some((K::LimitReached, why));
        }
        if self.tokens_left.load(std::sync::atomic::Ordering::Relaxed) <= 0 {
            return Some((
                K::LimitReached,
                "This run has used all the model tokens one run may".to_string(),
            ));
        }
        if (self.left.load(std::sync::atomic::Ordering::Relaxed)) <= 0 {
            return Some((
                K::LimitReached,
                "This run has used all the model spend one run may".to_string(),
            ));
        }
        // The earned budget is the narrowest of the limits and is checked
        // last: a team's own caps always speak first.
        let meters = self.earned.lock().unwrap_or_else(|e| e.into_inner());
        meters.iter().find(|m| m.closed()).map(|m| {
            m.hit.store(true, std::sync::atomic::Ordering::Relaxed);
            (K::EarnedBudget, EARNED_STOP_TEXT.to_string())
        })
    }
}

tokio::task_local! {
    static RUN_ALLOWANCE: std::sync::Arc<RunAllowance>;
}

/// Runs `fut` with its model calls held to `allowance`.
pub async fn with_run_allowance<F: std::future::Future>(
    allowance: std::sync::Arc<RunAllowance>,
    fut: F,
) -> F::Output {
    RUN_ALLOWANCE.scope(allowance, fut).await
}

/// What one piece of work's model calls cost, whatever allowance holds
/// them: a review job reads it when it ends, for its session page.
#[derive(Default)]
pub struct SpendTally {
    /// Millionths of a dollar.
    micro: std::sync::atomic::AtomicU64,
    /// New input plus output tokens: what a person is shown (dollars stay
    /// on Settings, Budget).
    tokens: std::sync::atomic::AtomicU64,
}

impl SpendTally {
    /// Dollars spent so far.
    pub fn usd(&self) -> f64 {
        self.micro.load(std::sync::atomic::Ordering::Relaxed) as f64 / 1e6
    }

    /// New input plus output tokens used so far.
    pub fn tokens(&self) -> u64 {
        self.tokens.load(std::sync::atomic::Ordering::Relaxed)
    }
}

tokio::task_local! {
    static SPEND_TALLY: std::sync::Arc<SpendTally>;
}

/// Dollars the current tally counted since this was last asked, and zero
/// outside one: a review job adds it to its session as it ends.
pub fn take_spend_tally() -> f64 {
    SPEND_TALLY
        .try_with(|t| t.micro.swap(0, std::sync::atomic::Ordering::Relaxed) as f64 / 1e6)
        .unwrap_or(0.0)
}

/// New input plus output tokens the current tally counted since this was
/// last asked, and zero outside one.
pub fn take_token_tally() -> u64 {
    SPEND_TALLY
        .try_with(|t| t.tokens.swap(0, std::sync::atomic::Ordering::Relaxed))
        .unwrap_or(0)
}

/// Runs `fut` with what its model calls cost added to `tally`.
pub async fn with_spend_tally<F: std::future::Future>(
    tally: std::sync::Arc<SpendTally>,
    fut: F,
) -> F::Output {
    SPEND_TALLY.scope(tally, fut).await
}

/// A model call's cost, against the current allowance (and the current
/// tally, when there is one).
pub fn note_run_spend(cost_usd: f64) {
    let _ = SPEND_TALLY.try_with(|t| {
        t.micro.fetch_add(
            (cost_usd.max(0.0) * 1e6) as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
    });
    let _ = RUN_ALLOWANCE.try_with(|a| {
        let micro = (cost_usd.max(0.0) * 1e6) as u64;
        a.left
            .fetch_sub(micro as i64, std::sync::atomic::Ordering::Relaxed);
        a.unreported
            .fetch_add(micro, std::sync::atomic::Ordering::Relaxed);
    });
}

/// A model call's new input and output tokens, against the current
/// allowance: the run's token ceiling holds the calls after it.
pub fn note_run_tokens(tokens: u64) {
    let _ = SPEND_TALLY.try_with(|t| {
        t.tokens
            .fetch_add(tokens, std::sync::atomic::Ordering::Relaxed);
    });
    let _ = RUN_ALLOWANCE.try_with(|a| {
        for m in a.earned.lock().unwrap_or_else(|e| e.into_inner()).iter() {
            m.used
                .fetch_add(tokens, std::sync::atomic::Ordering::Relaxed);
        }
        a.tokens_left.fetch_sub(
            tokens.min(i64::MAX as u64) as i64,
            std::sync::atomic::Ordering::Relaxed,
        );
        a.tokens_unreported
            .fetch_add(tokens, std::sync::atomic::Ordering::Relaxed);
    });
}

/// The tokens counted since this was last asked, zero outside an allowance.
pub fn take_run_tokens() -> u64 {
    RUN_ALLOWANCE
        .try_with(|a| {
            a.tokens_unreported
                .swap(0, std::sync::atomic::Ordering::Relaxed)
        })
        .unwrap_or(0)
}

/// What was spent since this was last asked, in USD.
pub fn take_run_spend() -> f64 {
    RUN_ALLOWANCE
        .try_with(|a| a.unreported.swap(0, std::sync::atomic::Ordering::Relaxed) as f64 / 1e6)
        .unwrap_or(0.0)
}

/// From here, every model call this message makes is for run `run_id` and is
/// added to that run's record. A fresh ticket calls it once its record is
/// written; a message of a run known from the start is bound by
/// `run_ceiling::worked`. Outside an allowance it does nothing.
pub fn bind_run(run_id: &str) {
    let _ = RUN_ALLOWANCE.try_with(|a| {
        *a.run.lock().unwrap_or_else(|e| e.into_inner()) = run_id.to_string();
    });
}

/// The run the current message's calls are for, or "".
pub fn current_run() -> String {
    RUN_ALLOWANCE
        .try_with(|a| a.run.lock().unwrap_or_else(|e| e.into_inner()).clone())
        .unwrap_or_default()
}

/// No more model calls in this message, and why.
pub fn close_run_allowance(why: &str) {
    let _ = RUN_ALLOWANCE.try_with(|a| {
        *a.closed.lock().unwrap_or_else(|e| e.into_inner()) = Some(why.to_string());
    });
}

fn run_allowance_refused() -> Option<(crate::model_retry::ModelErrorKind, String)> {
    RUN_ALLOWANCE.try_with(|a| a.refused()).ok().flatten()
}

/// Holds the current message's model calls to an earned budget of `limit`
/// new input and output tokens for `agent`'s unit of work, of which `used`
/// are already spent (a run's earlier steps). A second call for the same
/// agent replaces the first. False outside an allowance: nothing then
/// counts or stops, so a caller states the used and left line (the brief's
/// `steps_line`) only when this returned true.
pub fn bind_earned(agent: &str, limit: u64, used: u64, stop_at: u64) -> bool {
    RUN_ALLOWANCE
        .try_with(|a| {
            let mut v = a.earned.lock().unwrap_or_else(|e| e.into_inner());
            v.retain(|m| m.agent != agent);
            v.push(std::sync::Arc::new(EarnedMeter::new(
                agent, limit, used, stop_at,
            )));
        })
        .is_ok()
}

/// The signal of the current message's earned budget, for the worker's
/// watcher; `None` outside an allowance.
pub fn earned_signal() -> Option<std::sync::Arc<EarnedSignal>> {
    RUN_ALLOWANCE.try_with(|a| a.earned_signal.clone()).ok()
}

/// Tells the watcher the earned budget refused a call, once, and waits
/// (briefly) until the stop is recorded.
async fn signal_earned_hit() {
    let Some(sig) = earned_signal() else { return };
    if sig.fired.swap(true, std::sync::atomic::Ordering::Relaxed) {
        return;
    }
    sig.hit.notify_one();
    let _ = tokio::time::timeout(EarnedSignal::ACK_WAIT, sig.ack.notified()).await;
}

/// Removes the earned budget of `agent` from the current message.
pub fn unbind_earned(agent: &str) {
    let _ = RUN_ALLOWANCE.try_with(|a| {
        a.earned
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|m| m.agent != agent);
    });
}

/// An earned budget bound for the length of a scope (a planner's turn inside
/// a ticket's step): it is taken off when the guard goes.
#[derive(Debug)]
pub struct EarnedGuard {
    agent: String,
}

impl EarnedGuard {
    /// Keeps the budget bound until the message ends.
    pub fn keep(mut self) {
        self.agent.clear();
    }
}

impl Drop for EarnedGuard {
    fn drop(&mut self) {
        if !self.agent.is_empty() {
            unbind_earned(&self.agent);
        }
    }
}

/// [`bind_earned`] for the length of the guard; `None` outside an allowance.
pub fn bind_earned_scoped(agent: &str, limit: u64, stop_at: u64) -> Option<EarnedGuard> {
    bind_earned(agent, limit, 0, stop_at).then(|| EarnedGuard {
        agent: agent.to_string(),
    })
}

/// The earned budgets bound to the current message, newest last.
pub fn earned_meters() -> Vec<std::sync::Arc<EarnedMeter>> {
    RUN_ALLOWANCE
        .try_with(|a| a.earned.lock().unwrap_or_else(|e| e.into_inner()).clone())
        .unwrap_or_default()
}

/// The line an agent is shown before each step: what its newest earned
/// budget has used and has left. `None` when no budget is bound.
pub fn earned_line() -> Option<String> {
    earned_meters()
        .last()
        .map(|m| crate::rewards::brief::used_left_line(m.used(), m.limit))
}

/// The one-time note when nine tenths of an earned budget are used: finish
/// the work in hand and say what is left.
pub fn earned_wrap_up() -> Option<String> {
    earned_meters()
        .iter()
        .find(|m| m.take_wrap_up())
        .map(|_| crate::rewards::brief::WRAP_UP_NOTE.to_string())
}

/// Whether a model call of the current message was refused at an earned
/// budget.
pub fn earned_hit() -> bool {
    earned_meters().iter().any(|m| m.was_hit())
}

pub async fn with_feature<F: std::future::Future>(feature: &'static str, fut: F) -> F::Output {
    FEATURE.scope(feature, fut).await
}

/// The feature of the current task, or [`feature::OTHER`].
pub fn current_feature() -> &'static str {
    FEATURE.try_with(|f| *f).unwrap_or(feature::OTHER)
}

tokio::task_local! {
    static STEP_LEASE: std::time::Instant;
}

/// Runs `fut`, one step of a fix round, finishing under its feature's daily
/// limit until `until` (the step's deadline): the step was let start because
/// the limit hadn't been reached, and a limit reached while it works never
/// cuts it half way. A fix round was once paused in the middle of a step for
/// hours, its work half written. The monthly limits and the run's own
/// ceiling still hold every call. The next step asks the limit again before
/// it starts ([`feature_refusal`]) and parks cleanly when it is held.
pub async fn with_step_lease<F: std::future::Future>(
    until: std::time::Instant,
    fut: F,
) -> F::Output {
    STEP_LEASE.scope(until, fut).await
}

/// Whether the current task is a round step started under its daily limit
/// and still within its deadline.
pub fn step_leased() -> bool {
    STEP_LEASE
        .try_with(|until| std::time::Instant::now() < *until)
        .unwrap_or(false)
}

tokio::task_local! {
    static AGENT: String;
}

/// Run `fut`, a turn of an agent with tools, at `effort` ("" for a model
/// that takes none). The run's record keeps what the last such call worked
/// with ([`crate::run_state::AgentNow`]), in the write that counts it.
pub async fn as_agent<F: std::future::Future>(effort: String, fut: F) -> F::Output {
    AGENT.scope(effort, fut).await
}

tokio::task_local! {
    static SUBJECT: String;
}

/// Run `fut` with every model call inside it also named for `subject`: the
/// pull request a review is for (`pr_owner/name#12`), the job a message is
/// about. The hourly rows keep spend per subject, so an alert can say which
/// run or pull request is spending. A call made for a run is named by its
/// run when no subject was set.
pub async fn with_subject<F: std::future::Future>(subject: String, fut: F) -> F::Output {
    SUBJECT.scope(subject, fut).await
}

/// The current task's subject, or "".
pub fn current_subject() -> String {
    SUBJECT.try_with(|s| s.clone()).unwrap_or_default()
}

tokio::task_local! {
    static TAG: String;
}

/// Run `fut` with every model call inside it also tagged `tag` (for a
/// plugin run, `plugin:<id>`). A tagged call still counts in every team
/// total and limit; the tag adds its own counters next to them.
pub async fn with_tag<F: std::future::Future>(tag: String, fut: F) -> F::Output {
    TAG.scope(tag, fut).await
}

/// The current task's tag, or "" when it has none.
pub fn current_tag() -> String {
    TAG.try_with(|t| t.clone()).unwrap_or_default()
}

/// The tag of a plugin's calls.
pub fn plugin_tag(plugin_id: &str) -> String {
    format!("plugin:{plugin_id}")
}

/// Attribute name of a per-plugin counter, e.g. `plugin#marketing#tokens_out`.
pub fn plugin_attr(plugin_id: &str, field: &str) -> String {
    format!("plugin#{}#{field}", key_part(plugin_id))
}

/// The plugin a tag names (`plugin:<id>`), if it names one.
pub fn tag_plugin(tag: &str) -> Option<&str> {
    tag.strip_prefix("plugin:").filter(|p| !p.is_empty())
}

// ── Prices ──────────────────────────────────────────────────────────────────

/// USD per million tokens for one model.
#[derive(Debug, Clone, Copy, PartialEq, Deserialize, Serialize)]
pub struct Rates {
    pub input: f64,
    pub output: f64,
    pub cache_read: f64,
    pub cache_write_5m: f64,
    pub cache_write_1h: f64,
    /// Higher prices for a request whose prompt (all input, cache included)
    /// is over `over_tokens` (Haiku 5.5).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub long_prompt: Option<LongPrompt>,
}

#[derive(Debug, Clone, Copy, PartialEq, Deserialize, Serialize)]
pub struct LongPrompt {
    pub over_tokens: u64,
    pub input: f64,
    pub output: f64,
    pub cache_read: f64,
    pub cache_write_5m: f64,
    pub cache_write_1h: f64,
}

#[derive(Deserialize)]
struct PriceFile {
    models: HashMap<String, Rates>,
}

/// The price table, shipped with the code. The log analyzer lambda carries a
/// byte-identical copy (a test keeps them equal).
pub const PRICE_TABLE_JSON: &str = include_str!("../model_prices.json");

fn prices() -> &'static HashMap<String, Rates> {
    static P: OnceLock<HashMap<String, Rates>> = OnceLock::new();
    P.get_or_init(|| {
        serde_json::from_str::<PriceFile>(PRICE_TABLE_JSON)
            .map(|f| f.models)
            .unwrap_or_default()
    })
}

/// Where the prices come from and when they were last read there: the price
/// file's own `source` and `checked`.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub struct PriceList {
    pub source: String,
    pub checked: String,
}

/// The price list the dollars are worked out from.
pub fn price_list() -> PriceList {
    serde_json::from_str(PRICE_TABLE_JSON).unwrap_or(PriceList {
        source: String::new(),
        checked: String::new(),
    })
}

/// A model's list prices, `None` when the table doesn't have it (its calls
/// are then costed at [`most_expensive_rates`]).
pub fn known_rates(model_id: &str) -> Option<Rates> {
    prices().get(&normalize_model(model_id)).copied()
}

/// The canonical id of a model: lowercase, without a provider or region
/// prefix (`anthropic.`, `us.`), a context suffix (`[1m]`), a Bedrock version
/// (`-v1:0`) or a date (`-20250805`, `@20250805`).
pub fn normalize_model(model_id: &str) -> String {
    let mut m = model_id.trim().to_ascii_lowercase();
    if let Some(i) = m.find('[') {
        m.truncate(i);
    }
    if let Some(i) = m.find('@') {
        m.truncate(i);
    }
    for p in ["global.", "us.", "eu.", "apac.", "jp.", "au."] {
        if let Some(rest) = m.strip_prefix(p) {
            m = rest.to_string();
        }
    }
    if let Some(rest) = m.strip_prefix("anthropic.") {
        m = rest.to_string();
    }
    if let Some(i) = m.find("-v1") {
        m.truncate(i);
    }
    if let Some(i) = m.find(':') {
        m.truncate(i);
    }
    // A trailing 8-digit date.
    if let Some((head, tail)) = m.rsplit_once('-') {
        if tail.len() == 8 && tail.chars().all(|c| c.is_ascii_digit()) {
            m = head.to_string();
        }
    }
    m
}

/// The most expensive known rates (used for a model the table doesn't know,
/// so an unknown model is never counted as free).
pub fn most_expensive_rates() -> Rates {
    prices()
        .values()
        .copied()
        .max_by(|a, b| {
            (a.output + a.input)
                .partial_cmp(&(b.output + b.input))
                .unwrap_or(std::cmp::Ordering::Equal)
        })
        .unwrap_or(Rates {
            input: 15.0,
            output: 75.0,
            cache_read: 1.5,
            cache_write_5m: 18.75,
            cache_write_1h: 30.0,
            long_prompt: None,
        })
}

/// Share of a run's counted tokens (new input plus output) that is output,
/// for stating a token budget in dollars from list prices when no run of
/// the same work has settled yet. Measured runs replace it
/// (`rewards::earned_store::usd_per_token_observed`).
pub const LIST_PRICE_OUTPUT_SHARE: f64 = 0.3;

/// Dollars per counted token (new input plus output) at the model's list
/// prices, the way cost recording prices a call (`CallUsage::cost_usd`).
pub fn list_usd_per_token(model_id: &str) -> f64 {
    let (r, _) = rates_for(model_id);
    (r.input * (1.0 - LIST_PRICE_OUTPUT_SHARE) + r.output * LIST_PRICE_OUTPUT_SHARE) / 1_000_000.0
}

/// Rates for a model, and whether the table knew it. An unknown model is
/// logged once per process and priced at [`most_expensive_rates`].
pub fn rates_for(model_id: &str) -> (Rates, bool) {
    let m = normalize_model(model_id);
    if let Some(r) = prices().get(&m) {
        return (*r, true);
    }
    static WARNED: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    let first = WARNED
        .get_or_init(|| Mutex::new(HashSet::new()))
        .lock()
        .map(|mut s| s.insert(m.clone()))
        .unwrap_or(false);
    if first {
        warn!(
            model = %model_id,
            "Model missing from the price table; costing it at the most expensive known rate"
        );
    }
    (most_expensive_rates(), false)
}

// ── One call's usage ────────────────────────────────────────────────────────

/// The cache lifetime a request asked for. Used to split cache writes when a
/// response doesn't break them down itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CacheTtl {
    #[default]
    FiveMinutes,
    OneHour,
}

/// Token counts of one model call.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CallUsage {
    /// `usage.input_tokens`: only the input that was neither read from nor
    /// written to the cache.
    pub uncached_input: u64,
    pub cache_read: u64,
    pub cache_write_5m: u64,
    pub cache_write_1h: u64,
    /// `usage.output_tokens`, thinking included.
    pub output: u64,
}

impl CallUsage {
    /// Parse a Messages API `usage` object. Cache writes are split by
    /// `cache_creation.ephemeral_{5m,1h}_input_tokens` when present, otherwise
    /// all of `cache_creation_input_tokens` goes to `ttl`.
    pub fn from_api(usage: &Value, ttl: CacheTtl) -> Self {
        let n = |v: &Value, k: &str| v.get(k).and_then(|x| x.as_u64()).unwrap_or(0);
        let write_total = n(usage, "cache_creation_input_tokens");
        let (w5, w1) = match usage.get("cache_creation").filter(|c| c.is_object()) {
            Some(c) => {
                let w5 = n(c, "ephemeral_5m_input_tokens");
                let w1 = n(c, "ephemeral_1h_input_tokens");
                // Trust the total if the breakdown misses part of it.
                let rest = write_total.saturating_sub(w5 + w1);
                match ttl {
                    CacheTtl::FiveMinutes => (w5 + rest, w1),
                    CacheTtl::OneHour => (w5, w1 + rest),
                }
            }
            None => match ttl {
                CacheTtl::FiveMinutes => (write_total, 0),
                CacheTtl::OneHour => (0, write_total),
            },
        };
        CallUsage {
            uncached_input: n(usage, "input_tokens"),
            cache_read: n(usage, "cache_read_input_tokens"),
            cache_write_5m: w5,
            cache_write_1h: w1,
            output: n(usage, "output_tokens"),
        }
    }

    pub fn cache_write(&self) -> u64 {
        self.cache_write_5m + self.cache_write_1h
    }

    /// Every input token of the request, cached or not.
    pub fn prompt_tokens(&self) -> u64 {
        self.uncached_input + self.cache_read + self.cache_write()
    }

    /// All four parts: what the token limit counts.
    pub fn total(&self) -> u64 {
        self.prompt_tokens() + self.output
    }

    pub fn is_empty(&self) -> bool {
        self.total() == 0
    }

    /// USD for this call on `model_id`.
    pub fn cost_usd(&self, model_id: &str) -> f64 {
        let (r, _) = rates_for(model_id);
        let (input, output, read, w5, w1) = match r.long_prompt {
            Some(lp) if self.prompt_tokens() > lp.over_tokens => (
                lp.input,
                lp.output,
                lp.cache_read,
                lp.cache_write_5m,
                lp.cache_write_1h,
            ),
            _ => (
                r.input,
                r.output,
                r.cache_read,
                r.cache_write_5m,
                r.cache_write_1h,
            ),
        };
        (self.uncached_input as f64 * input
            + self.output as f64 * output
            + self.cache_read as f64 * read
            + self.cache_write_5m as f64 * w5
            + self.cache_write_1h as f64 * w1)
            / 1_000_000.0
    }
}

// ── Counters ────────────────────────────────────────────────────────────────

/// The analytics periods one call is added to.
pub fn periods(now: chrono::DateTime<chrono::Utc>) -> [String; 3] {
    [
        now.format("%Y-%m").to_string(),
        "ALL_TIME".to_string(),
        format!("DAY#{}", now.format("%Y-%m-%d")),
    ]
}

/// The analytics row of the hour `now` is in: `HOUR#2026-12-09T14` (UTC).
/// It holds the same counters as the day's row, plus the spend by subject
/// (`by#<feature>#<subject>#cost_usd`), and expires after
/// [`HOUR_ROW_DAYS`] days.
pub fn hour_period(now: chrono::DateTime<chrono::Utc>) -> String {
    format!("HOUR#{}", now.format("%Y-%m-%dT%H"))
}

/// How long an hourly row is kept.
pub const HOUR_ROW_DAYS: i64 = 35;

/// A breakdown key part: lowercase letters, digits, `-`, `_`, `.` only.
fn key_part(s: &str) -> String {
    let k: String = s
        .chars()
        .map(|c| c.to_ascii_lowercase())
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        .collect();
    if k.is_empty() {
        "unknown".into()
    } else {
        k
    }
}

/// Attribute name of a per-model counter, e.g. `model#claude-opus-5-6#cache_read`.
pub fn model_attr(model_id: &str, field: &str) -> String {
    format!("model#{}#{field}", key_part(&normalize_model(model_id)))
}

/// Attribute name of a per-feature counter, e.g. `feature#review#tokens_out`.
pub fn feature_attr(feature: &str, field: &str) -> String {
    format!("feature#{}#{field}", key_part(feature))
}

fn cost_n(v: f64) -> String {
    format!("{v:.9}")
}

/// The ADD expression for one call: every counter, its name map and values.
/// Pure, so the exact attributes and amounts are tested.
pub fn add_expression(
    feature: &str,
    model_id: &str,
    call: &CallUsage,
) -> (
    String,
    HashMap<String, String>,
    HashMap<String, AttributeValue>,
) {
    let cost = call.cost_usd(model_id);
    let mut adds: Vec<(String, String)> = vec![
        // Kept names (history and other readers): total_tokens_in is the
        // UNCACHED input, as Anthropic's `input_tokens` always was.
        ("total_tokens_in".into(), call.uncached_input.to_string()),
        ("tokens_in_uncached".into(), call.uncached_input.to_string()),
        ("cache_read_tokens".into(), call.cache_read.to_string()),
        ("cache_write_tokens".into(), call.cache_write().to_string()),
        (
            "cache_write_5m_tokens".into(),
            call.cache_write_5m.to_string(),
        ),
        (
            "cache_write_1h_tokens".into(),
            call.cache_write_1h.to_string(),
        ),
        ("total_tokens_out".into(), call.output.to_string()),
        ("total_tokens".into(), call.total().to_string()),
        ("total_cost_usd".into(), cost_n(cost)),
        ("model_calls".into(), "1".into()),
    ];
    for (name_of, key) in [
        (model_attr as fn(&str, &str) -> String, model_id),
        (feature_attr as fn(&str, &str) -> String, feature),
    ] {
        adds.push((name_of(key, "tokens_in"), call.uncached_input.to_string()));
        adds.push((name_of(key, "cache_read"), call.cache_read.to_string()));
        adds.push((name_of(key, "cache_write"), call.cache_write().to_string()));
        // The write split by lifetime, so each feature's TTL choice can be
        // judged from its own counters (a 1-hour write costs 1.6x a 5-minute one).
        adds.push((
            name_of(key, "cache_write_5m"),
            call.cache_write_5m.to_string(),
        ));
        adds.push((
            name_of(key, "cache_write_1h"),
            call.cache_write_1h.to_string(),
        ));
        adds.push((name_of(key, "tokens_out"), call.output.to_string()));
        adds.push((name_of(key, "cost_usd"), cost_n(cost)));
        adds.push((name_of(key, "calls"), "1".into()));
    }
    let mut names = HashMap::new();
    let mut values = HashMap::new();
    let mut parts = Vec::new();
    for (i, (attr, n)) in adds.into_iter().enumerate() {
        names.insert(format!("#a{i}"), attr);
        values.insert(format!(":v{i}"), AttributeValue::N(n));
        parts.push(format!("#a{i} :v{i}"));
    }
    (format!("ADD {}", parts.join(", ")), names, values)
}

// ── Who pays for a call ─────────────────────────────────────────────────────

/// Who is billed for a model call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BilledTo {
    /// The team's own Anthropic key: the team's totals, its token limit and
    /// the reconciliation against Anthropic's report all count it.
    #[default]
    Team,
    /// CoderHelm's own AWS account (Titan embeddings on Bedrock). Kept on the
    /// same analytics items under `coderhelm#` counters only, so it never
    /// counts against a team's Anthropic spend or token limit, and never
    /// reads as drift against Anthropic's report.
    Coderhelm,
}

/// One model call as it is recorded: the unit of exactly-once accounting.
/// It is also the body of the `usage_record` worker message (a call whose
/// counters could not be written, added later), so its shape is a contract.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CallRecord {
    /// Anthropic's `request-id` when there is one, otherwise a generated id.
    /// The same id is never counted twice.
    pub call_id: String,
    pub team_id: String,
    /// When the call was made (ms since the epoch): the periods it counts in.
    pub at_ms: i64,
    pub feature: String,
    pub model: String,
    #[serde(default)]
    pub billed_to: BilledTo,
    /// The output (or, rarely, the input) is an estimate: the reply broke off
    /// before its final usage arrived. See `model_stream`.
    #[serde(default)]
    pub estimated: bool,
    pub usage: CallUsage,
    /// A tag the call also counts under (`plugin:<id>`), or "". Its own
    /// counters are added next to the team's; the team's totals and limits
    /// count the call either way.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub tag: String,
    /// The run the call was made for, or "". The run record gets the call
    /// in the same transaction that counts it for the team, so the two
    /// agree call for call: a step cut off, a run that has ended and a
    /// helper with no usage of its own all still reach the record, once.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub run_id: String,
    /// What the call was for besides its feature (a pull request, a job), or
    /// "": the hourly rows count spend per subject (the run when empty).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub subject: String,
    /// The effort of an agent's turn ([`as_agent`]); `None` for any other
    /// call. Said as it happens only: a call counted later isn't what the
    /// run works with then.
    #[serde(skip)]
    pub agent: Option<String>,
}

impl CallRecord {
    /// A call made now under `feature`, with a fresh id.
    pub fn now(team_id: &str, feature: &str, model: &str, usage: CallUsage) -> Self {
        Self {
            call_id: ulid::Ulid::new().to_string(),
            team_id: team_id.to_string(),
            at_ms: chrono::Utc::now().timestamp_millis(),
            feature: feature.to_string(),
            model: model.to_string(),
            billed_to: BilledTo::Team,
            estimated: false,
            usage,
            tag: current_tag(),
            run_id: current_run(),
            subject: current_subject(),
            agent: AGENT.try_with(|e| e.clone()).ok(),
        }
    }

    /// The name this call's spend is kept under on the hourly row: its
    /// subject, else its run, else nothing.
    pub fn subject_name(&self) -> String {
        if !self.subject.is_empty() {
            self.subject.clone()
        } else if !self.run_id.is_empty() {
            format!("run_{}", self.run_id)
        } else {
            String::new()
        }
    }

    fn at(&self) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::from_timestamp_millis(self.at_ms).unwrap_or_else(chrono::Utc::now)
    }
}

/// USD per million input tokens of the embedding models CoderHelm pays for,
/// from the `embedding_models` section of the price table.
fn embedding_prices() -> &'static HashMap<String, f64> {
    #[derive(Deserialize)]
    struct EmbeddingRate {
        input: f64,
    }
    #[derive(Deserialize)]
    struct File {
        #[serde(default)]
        embedding_models: HashMap<String, EmbeddingRate>,
    }
    static P: OnceLock<HashMap<String, f64>> = OnceLock::new();
    P.get_or_init(|| {
        serde_json::from_str::<File>(PRICE_TABLE_JSON)
            .map(|f| {
                f.embedding_models
                    .into_iter()
                    .map(|(k, v)| (k, v.input))
                    .collect()
            })
            .unwrap_or_default()
    })
}

/// USD for an embedding call (input tokens only). An unknown embedding model
/// is priced at the most expensive known embedding rate, never free.
pub fn embedding_cost_usd(model_id: &str, input_tokens: u64) -> f64 {
    let p = embedding_prices();
    let rate = p
        .get(&normalize_model(model_id))
        .copied()
        .unwrap_or_else(|| p.values().copied().fold(0.0_f64, f64::max).max(0.02));
    input_tokens as f64 * rate / 1_000_000.0
}

/// The ADD expression for a call CoderHelm pays for: `coderhelm#` counters
/// only, never the team's totals.
pub fn own_add_expression(
    feature: &str,
    model_id: &str,
    call: &CallUsage,
) -> (
    String,
    HashMap<String, String>,
    HashMap<String, AttributeValue>,
) {
    let cost = embedding_cost_usd(model_id, call.prompt_tokens());
    let m = key_part(&normalize_model(model_id));
    let f = key_part(feature);
    let input = call.prompt_tokens().to_string();
    let out = call.output.to_string();
    let adds: Vec<(String, String)> = vec![
        ("coderhelm#tokens_in".into(), input.clone()),
        ("coderhelm#tokens_out".into(), out.clone()),
        ("coderhelm#cost_usd".into(), cost_n(cost)),
        ("coderhelm#calls".into(), "1".into()),
        (format!("coderhelm#model#{m}#tokens_in"), input.clone()),
        (format!("coderhelm#model#{m}#tokens_out"), out),
        (format!("coderhelm#model#{m}#cost_usd"), cost_n(cost)),
        (format!("coderhelm#model#{m}#calls"), "1".into()),
        (format!("coderhelm#feature#{f}#tokens_in"), input),
        (format!("coderhelm#feature#{f}#calls"), "1".into()),
    ];
    expression(adds)
}

fn expression(
    adds: Vec<(String, String)>,
) -> (
    String,
    HashMap<String, String>,
    HashMap<String, AttributeValue>,
) {
    let mut names = HashMap::new();
    let mut values = HashMap::new();
    let mut parts = Vec::new();
    for (i, (attr, n)) in adds.into_iter().enumerate() {
        names.insert(format!("#a{i}"), attr);
        values.insert(format!(":v{i}"), AttributeValue::N(n));
        parts.push(format!("#a{i} :v{i}"));
    }
    (format!("ADD {}", parts.join(", ")), names, values)
}

/// Counters of the spend made outside any feature scope (feature `other`).
pub const UNATTRIBUTED_COST: &str = "unattributed#cost_usd";
pub const UNATTRIBUTED_CALLS: &str = "unattributed#calls";

/// The attribute name of what one subject spent under one feature in an
/// hour: `by#<feature>#<subject>#<field>`.
pub fn subject_attr(feature: &str, subject: &str, field: &str) -> String {
    format!("by#{}#{}#{field}", key_part(feature), subject_key(subject))
}

/// The attribute that keeps a subject's name as it was given (`by#` keys
/// hold a reduced form): `who#<reduced>` = `pr_acme/web#7`.
pub const SUBJECT_NAME_PREFIX: &str = "who#";

/// A subject's reduced form: what [`subject_attr`] puts in its key.
pub fn subject_key(subject: &str) -> String {
    key_part(&subject.replace(['/', '#', ' '], "_"))
}

/// The hourly row's update: the call's counters, the spend by subject (and
/// the subject's own name), and the row's expiry.
pub fn hour_expression(
    rec: &CallRecord,
    recovered: bool,
) -> (
    String,
    HashMap<String, String>,
    HashMap<String, AttributeValue>,
) {
    let (mut expr, mut names, mut values) = record_expression(rec, recovered);
    let subject = rec.subject_name();
    if rec.billed_to == BilledTo::Team && !subject.is_empty() {
        let cost = rec.usage.cost_usd(&rec.model);
        for (i, (field, n)) in [("cost_usd", cost_n(cost)), ("calls", "1".to_string())]
            .into_iter()
            .enumerate()
        {
            let (name, value) = (format!("#s{i}"), format!(":s{i}"));
            expr.push_str(&format!(", {name} {value}"));
            names.insert(name, subject_attr(&rec.feature, &subject, field));
            values.insert(value, AttributeValue::N(n));
        }
    }
    let expires = rec.at().timestamp() + HOUR_ROW_DAYS * 86_400;
    expr.push_str(" SET #hx = :hx");
    if rec.billed_to == BilledTo::Team && !subject.is_empty() {
        expr.push_str(", #hw = :hw");
        names.insert(
            "#hw".into(),
            format!("{SUBJECT_NAME_PREFIX}{}", subject_key(&subject)),
        );
        values.insert(":hw".into(), AttributeValue::S(subject.clone()));
    }
    names.insert("#hx".into(), "expires_at".into());
    values.insert(":hx".into(), AttributeValue::N(expires.to_string()));
    (expr, names, values)
}

/// Calls per period whose usage is an estimate (the reply broke off).
pub const ESTIMATED_CALLS: &str = "estimated_calls";
/// Calls per period added later from the fallback queue.
pub const RECOVERED_CALLS: &str = "recovered_calls";

/// The full ADD expression for one recorded call: the team's counters (or
/// CoderHelm's own), plus the estimated and recovered call counts.
pub fn record_expression(
    rec: &CallRecord,
    recovered: bool,
) -> (
    String,
    HashMap<String, String>,
    HashMap<String, AttributeValue>,
) {
    let (expr, mut names, mut values) = match rec.billed_to {
        BilledTo::Team => add_expression(&rec.feature, &rec.model, &rec.usage),
        BilledTo::Coderhelm => own_add_expression(&rec.feature, &rec.model, &rec.usage),
    };
    let mut expr = expr;
    // A plugin's calls also add to that plugin's own counters (the per-plugin
    // monthly limit reads them), never instead of the team's.
    if let (BilledTo::Team, Some(plugin)) = (rec.billed_to, tag_plugin(&rec.tag)) {
        let cost = rec.usage.cost_usd(&rec.model);
        let adds = [
            ("tokens_in", rec.usage.uncached_input.to_string()),
            ("cache_read", rec.usage.cache_read.to_string()),
            ("cache_write", rec.usage.cache_write().to_string()),
            ("tokens_out", rec.usage.output.to_string()),
            ("cost_usd", cost_n(cost)),
            ("calls", "1".to_string()),
        ];
        for (i, (field, n)) in adds.into_iter().enumerate() {
            let (name, value) = (format!("#p{i}"), format!(":p{i}"));
            expr.push_str(&format!(", {name} {value}"));
            names.insert(name, plugin_attr(plugin, field));
            values.insert(value, AttributeValue::N(n));
        }
    }
    // A call made outside any feature scope is still counted everywhere,
    // and counted here too, so it can be found and named.
    if rec.billed_to == BilledTo::Team && rec.feature == feature::OTHER {
        let cost = rec.usage.cost_usd(&rec.model);
        for (i, (attr, n)) in [
            (UNATTRIBUTED_COST, cost_n(cost)),
            (UNATTRIBUTED_CALLS, "1".to_string()),
        ]
        .into_iter()
        .enumerate()
        {
            let (name, value) = (format!("#u{i}"), format!(":u{i}"));
            expr.push_str(&format!(", {name} {value}"));
            names.insert(name, attr.to_string());
            values.insert(value, AttributeValue::N(n));
        }
    }
    let mut extra = Vec::new();
    if rec.estimated {
        extra.push(ESTIMATED_CALLS);
    }
    if recovered {
        extra.push(RECOVERED_CALLS);
    }
    for (i, attr) in extra.into_iter().enumerate() {
        let (n, v) = (format!("#x{i}"), format!(":x{i}"));
        expr.push_str(&format!(", {n} {v}"));
        names.insert(n, attr.to_string());
        values.insert(v, AttributeValue::N("1".into()));
    }
    (expr, names, values)
}

/// How long the once-only marker of a call is kept: longer than the
/// fallback queue keeps a message (14 days), so a replay always finds it.
pub const CALL_MARKER_DAYS: i64 = 35;

/// The key of a call's once-only marker on the analytics table. Its own
/// partition, so no team's period reads ever see it.
pub fn call_marker_key(call_id: &str) -> (String, String) {
    (format!("USAGE_CALL#{call_id}"), "CALL".to_string())
}

// ── Where calls are written ─────────────────────────────────────────────────

/// Whether a call was added now or had been added before.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Added {
    Counted,
    /// Counted for the team, but the run it was made for has no record to
    /// add it to (a record not written yet, or deleted).
    CountedWithoutRun,
    AlreadyCounted,
}

/// Attribute names of what a call adds to a run record: the names the run's
/// own writes use, so the run page and the ceilings read one set.
pub const RUN_TOKENS_IN: &str = "tokens_in";
pub const RUN_TOKENS_OUT: &str = "tokens_out";
pub const RUN_CACHE_READ: &str = "cache_read_tokens";
pub const RUN_CACHE_WRITE: &str = "cache_write_tokens";
pub const RUN_COST: &str = "cost_usd";

/// Counters on the analytics periods of the spend that reached a run record:
/// what the daily check ([`run_attribution`]) compares with the run
/// features' total.
pub const RUN_ATTRIBUTED_COST: &str = "run_attributed#cost_usd";
pub const RUN_ATTRIBUTED_CALLS: &str = "run_attributed#calls";

/// The ADD expression for what one call adds to its run's record.
pub fn run_add_expression(
    model_id: &str,
    call: &CallUsage,
) -> (
    String,
    HashMap<String, String>,
    HashMap<String, AttributeValue>,
) {
    expression(vec![
        (RUN_TOKENS_IN.into(), call.uncached_input.to_string()),
        (RUN_TOKENS_OUT.into(), call.output.to_string()),
        (RUN_CACHE_READ.into(), call.cache_read.to_string()),
        (RUN_CACHE_WRITE.into(), call.cache_write().to_string()),
        (RUN_COST.into(), format!("{:.6}", call.cost_usd(model_id))),
    ])
}

/// What a call writes on its run's record: [`run_add_expression`], and what
/// the agent works with when the call is an agent's turn with a count of its
/// own.
fn run_expression(
    rec: &CallRecord,
    recovered: bool,
) -> (
    String,
    HashMap<String, String>,
    HashMap<String, AttributeValue>,
) {
    let (mut expr, mut names, mut values) = run_add_expression(&rec.model, &rec.usage);
    if let Some(effort) = rec.agent.as_ref().filter(|_| !recovered && !rec.estimated) {
        let now = crate::run_state::AgentNow {
            model: rec.model.clone(),
            effort: effort.clone(),
            used: rec.usage.prompt_tokens(),
            at: rec.at_ms,
        };
        expr.push_str(" SET #agent = :agent");
        names.insert("#agent".into(), crate::run_state::AGENT_FIELD.into());
        values.insert(":agent".into(), AttributeValue::S(now.to_json()));
    }
    (expr, names, values)
}

static RUNS_TABLE: OnceLock<String> = OnceLock::new();

/// The table of run records (set once at startup by the worker). Without it
/// a call is counted for the team only.
pub fn set_runs_table(name: &str) {
    if !name.trim().is_empty() {
        let _ = RUNS_TABLE.set(name.to_string());
    }
}

/// Adds a call to its team's counters, exactly once per `call_id`.
#[async_trait::async_trait]
pub trait UsageStore: Send + Sync {
    async fn add(&self, rec: &CallRecord, recovered: bool) -> Result<Added, String>;
}

/// The analytics table: one transaction adds the call to its month, all-time
/// and day items and writes the call's once-only marker; a marker that is
/// already there cancels the whole transaction, so nothing is added twice.
/// A call made for a run adds to that run's record in the same transaction,
/// so a run's record and the team's counters hold the same calls.
pub struct DynamoStore {
    pub dynamo: aws_sdk_dynamodb::Client,
    pub table: String,
}

impl DynamoStore {
    async fn transact(
        &self,
        rec: &CallRecord,
        recovered: bool,
        run_table: Option<&str>,
    ) -> Result<Added, String> {
        use aws_sdk_dynamodb::operation::transact_write_items::TransactWriteItemsError;
        use aws_sdk_dynamodb::types::Put;
        let (mut expr, mut names, mut values) = record_expression(rec, recovered);
        if run_table.is_some() {
            let attributed = [
                (
                    RUN_ATTRIBUTED_COST,
                    format!("{:.9}", rec.usage.cost_usd(&rec.model)),
                ),
                (RUN_ATTRIBUTED_CALLS, "1".to_string()),
            ];
            for (i, (attr, n)) in attributed.into_iter().enumerate() {
                let (name, value) = (format!("#q{i}"), format!(":q{i}"));
                expr.push_str(&format!(", {name} {value}"));
                names.insert(name, attr.to_string());
                values.insert(value, AttributeValue::N(n));
            }
        }
        let (pk, sk) = call_marker_key(&rec.call_id);
        let expires = rec.at().timestamp() + CALL_MARKER_DAYS * 86_400;
        let marker = Put::builder()
            .table_name(&self.table)
            .item("team_id", AttributeValue::S(pk))
            .item("period", AttributeValue::S(sk))
            .item("for_team", AttributeValue::S(rec.team_id.clone()))
            .item("expires_at", AttributeValue::N(expires.to_string()))
            .condition_expression("attribute_not_exists(team_id)")
            .build()
            .map_err(|e| e.to_string())?;
        // The marker goes first: its cancellation reason is at index 0.
        let mut tx = self
            .dynamo
            .transact_write_items()
            .transact_items(TransactWriteItem::builder().put(marker).build());
        for period in periods(rec.at()) {
            let update = Update::builder()
                .table_name(&self.table)
                .key("team_id", AttributeValue::S(rec.team_id.clone()))
                .key("period", AttributeValue::S(period))
                .update_expression(&expr)
                .set_expression_attribute_names(Some(names.clone()))
                .set_expression_attribute_values(Some(values.clone()))
                .build()
                .map_err(|e| e.to_string())?;
            tx = tx.transact_items(TransactWriteItem::builder().update(update).build());
        }
        // The run's record goes last (index 4). Added to, never created: a
        // run with no record leaves the call counted for the team alone.
        if let Some(table) = run_table {
            let (r_expr, r_names, r_values) = run_expression(rec, recovered);
            let update = Update::builder()
                .table_name(table)
                .key("team_id", AttributeValue::S(rec.team_id.clone()))
                .key("run_id", AttributeValue::S(rec.run_id.clone()))
                .update_expression(r_expr)
                .condition_expression("attribute_exists(run_id)")
                .set_expression_attribute_names(Some(r_names))
                .set_expression_attribute_values(Some(r_values))
                .build()
                .map_err(|e| e.to_string())?;
            tx = tx.transact_items(TransactWriteItem::builder().update(update).build());
        }
        // The hour's own row, last: what the hourly watcher compares. Its
        // cancellation can never be the marker's or the run's.
        {
            let (h_expr, h_names, h_values) = hour_expression(rec, recovered);
            let update = Update::builder()
                .table_name(&self.table)
                .key("team_id", AttributeValue::S(rec.team_id.clone()))
                .key("period", AttributeValue::S(hour_period(rec.at())))
                .update_expression(h_expr)
                .set_expression_attribute_names(Some(h_names))
                .set_expression_attribute_values(Some(h_values))
                .build()
                .map_err(|e| e.to_string())?;
            tx = tx.transact_items(TransactWriteItem::builder().update(update).build());
        }
        match tx.send().await {
            Ok(_) => Ok(Added::Counted),
            Err(e) => {
                let code_at = |i: usize| -> Option<String> {
                    match e.as_service_error() {
                        Some(TransactWriteItemsError::TransactionCanceledException(c)) => c
                            .cancellation_reasons()
                            .get(i)
                            .and_then(|r| r.code())
                            .map(str::to_string),
                        _ => None,
                    }
                };
                if code_at(0).as_deref() == Some("ConditionalCheckFailed") {
                    return Ok(Added::AlreadyCounted);
                }
                if run_table.is_some() && code_at(4).as_deref() == Some("ConditionalCheckFailed") {
                    return Ok(Added::CountedWithoutRun);
                }
                Err(format!(
                    "{}",
                    aws_sdk_dynamodb::error::DisplayErrorContext(&e)
                ))
            }
        }
    }
}

#[async_trait::async_trait]
impl UsageStore for DynamoStore {
    async fn add(&self, rec: &CallRecord, recovered: bool) -> Result<Added, String> {
        let run_table = (rec.billed_to == BilledTo::Team && !rec.run_id.is_empty())
            .then(|| RUNS_TABLE.get().map(String::as_str))
            .flatten();
        match self.transact(rec, recovered, run_table).await? {
            // The run has no record: the cancelled transaction wrote nothing,
            // so the call is counted for the team alone, now.
            Added::CountedWithoutRun => {
                warn!(team_id = %rec.team_id, run_id = %rec.run_id, call_id = %rec.call_id,
                    "Model call counted for the team; the run has no record to add it to");
                match self.transact(rec, recovered, None).await? {
                    Added::Counted => Ok(Added::CountedWithoutRun),
                    other => Ok(other),
                }
            }
            other => Ok(other),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RecordedCall {
    pub call_id: String,
    pub team_id: String,
    pub feature: String,
    pub model: String,
    pub usage: CallUsage,
    pub billed_to: BilledTo,
    pub estimated: bool,
    pub recovered: bool,
    pub run_id: String,
}

/// What a run's record holds after its calls (tests): the five fields a call
/// adds, see [`run_add_expression`].
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct RunTotals {
    pub tokens_in: u64,
    pub tokens_out: u64,
    pub cache_read: u64,
    pub cache_write: u64,
    pub cost_usd: f64,
    pub calls: u64,
}

/// An in-memory store (tests): once per `call_id`, and it can be told to
/// fail like an unreachable table.
#[derive(Default)]
pub struct MemoryStore {
    pub calls: Arc<Mutex<Vec<RecordedCall>>>,
    seen: Mutex<HashSet<String>>,
    /// Every write fails while set.
    pub failing: std::sync::atomic::AtomicBool,
    /// Writes attempted, failed ones included.
    pub attempts: std::sync::atomic::AtomicUsize,
    /// The run records: the runs that exist, and what their calls added.
    /// A call for a run not in here is counted for the team alone.
    pub runs: Mutex<HashMap<String, RunTotals>>,
}

impl MemoryStore {
    /// A run record that exists (empty).
    pub fn open_run(&self, run_id: &str) {
        self.runs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(run_id.to_string())
            .or_default();
    }

    /// What the run's record holds.
    pub fn run(&self, run_id: &str) -> Option<RunTotals> {
        self.runs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(run_id)
            .copied()
    }
}

#[async_trait::async_trait]
impl UsageStore for MemoryStore {
    async fn add(&self, rec: &CallRecord, recovered: bool) -> Result<Added, String> {
        use std::sync::atomic::Ordering;
        self.attempts.fetch_add(1, Ordering::SeqCst);
        if self.failing.load(Ordering::SeqCst) {
            return Err("the table is unreachable".into());
        }
        let mut seen = self.seen.lock().map_err(|e| e.to_string())?;
        if !seen.insert(rec.call_id.clone()) {
            return Ok(Added::AlreadyCounted);
        }
        let mut run_added = rec.run_id.is_empty() || rec.billed_to != BilledTo::Team;
        if !run_added {
            if let Some(t) = self
                .runs
                .lock()
                .map_err(|e| e.to_string())?
                .get_mut(&rec.run_id)
            {
                t.tokens_in += rec.usage.uncached_input;
                t.tokens_out += rec.usage.output;
                t.cache_read += rec.usage.cache_read;
                t.cache_write += rec.usage.cache_write();
                t.cost_usd += rec.usage.cost_usd(&rec.model);
                t.calls += 1;
                run_added = true;
            }
        }
        self.calls
            .lock()
            .map_err(|e| e.to_string())?
            .push(RecordedCall {
                call_id: rec.call_id.clone(),
                team_id: rec.team_id.clone(),
                feature: rec.feature.clone(),
                model: rec.model.clone(),
                usage: rec.usage,
                billed_to: rec.billed_to,
                estimated: rec.estimated,
                recovered,
                run_id: rec.run_id.clone(),
            });
        Ok(if run_added {
            Added::Counted
        } else {
            Added::CountedWithoutRun
        })
    }
}

// ── The fallback for a call that could not be written ──────────────────────

/// Holds a call whose counters could not be written, so it is added later
/// (exactly once: the call id is kept).
#[async_trait::async_trait]
pub trait UsageFallback: Send + Sync {
    async fn hold(&self, rec: &CallRecord) -> Result<(), String>;
}

/// The `usage_record` worker message: a [`CallRecord`] with its type tag.
pub fn usage_record_message(rec: &CallRecord) -> Value {
    let mut v = serde_json::to_value(rec).unwrap_or_default();
    v["type"] = Value::String("usage_record".into());
    v
}

/// Sends the call to the worker's tickets queue as a `usage_record` message;
/// the worker adds it (once) and the period's `recovered_calls` counts it.
pub struct SqsFallback {
    pub sqs: aws_sdk_sqs::Client,
    pub queue_url: String,
}

#[async_trait::async_trait]
impl UsageFallback for SqsFallback {
    async fn hold(&self, rec: &CallRecord) -> Result<(), String> {
        if self.queue_url.is_empty() || self.queue_url == "unused" {
            return Err("no fallback queue configured".into());
        }
        self.sqs
            .send_message()
            .queue_url(&self.queue_url)
            .message_body(usage_record_message(rec).to_string())
            .send()
            .await
            .map(|_| ())
            .map_err(|e| format!("{}", aws_sdk_sqs::error::DisplayErrorContext(&e)))
    }
}

/// Collects held calls (tests).
#[derive(Default)]
pub struct MemoryFallback {
    pub held: Mutex<Vec<CallRecord>>,
}

#[async_trait::async_trait]
impl UsageFallback for MemoryFallback {
    async fn hold(&self, rec: &CallRecord) -> Result<(), String> {
        self.held
            .lock()
            .map_err(|e| e.to_string())?
            .push(rec.clone());
        Ok(())
    }
}

static FALLBACK: OnceLock<Arc<dyn UsageFallback>> = OnceLock::new();

/// The process's fallback (set once at startup by the worker and gateway).
pub fn set_fallback(f: Arc<dyn UsageFallback>) {
    let _ = FALLBACK.set(f);
}

/// Add a held call: the worker's `usage_record` handler. Counted once, ever:
/// replaying the same message again adds nothing. A write that loses a race
/// is tried again the way [`UsageMeter::record_call`] does before the message
/// fails: a held call usually comes back while the calls that crowded it
/// out are still writing.
pub async fn replay(store: &dyn UsageStore, rec: &CallRecord) -> Result<Added, String> {
    replay_with(store, rec, &WRITE_RETRY_MS).await
}

async fn replay_with(
    store: &dyn UsageStore,
    rec: &CallRecord,
    retry_ms: &[u64],
) -> Result<Added, String> {
    let mut last = String::new();
    for attempt in 0..=retry_ms.len() {
        match store.add(rec, true).await {
            Ok(a) => return Ok(a),
            Err(e) => last = e,
        }
        if let Some(ms) = retry_ms.get(attempt) {
            tokio::time::sleep(std::time::Duration::from_millis(jittered(*ms))).await;
        }
    }
    Err(last)
}

// ── The limit check before each call ───────────────────────────────────────

/// Whether a team has reached one of its monthly token limits, asked before
/// every model call ([`UsageMeter::admit`]). `Some(reason)` stops the call.
#[async_trait::async_trait]
pub trait LimitCheck: Send + Sync {
    async fn reached(&self, team_id: &str) -> Option<String>;

    /// Whether the team's automatic work under `feature` is paused today
    /// (its daily ceiling was reached and nobody resumed it): the reason.
    /// Asked before every call that is not a person's own ask.
    async fn feature_paused(&self, _team_id: &str, _feature: &str) -> Option<String> {
        None
    }

    /// Dollars `feature` may still spend today under its daily ceiling
    /// (`token_watch`): `None` when no ceiling holds it.
    async fn feature_room_usd(&self, _team_id: &str, _feature: &str) -> Option<f64> {
        None
    }
}

/// Dollars `feature` may still spend today under its ceiling, by the
/// process's limit check; `None` when no ceiling holds it or none is set.
pub async fn feature_room_usd(team_id: &str, feature: &str) -> Option<f64> {
    LIMITS.get()?.feature_room_usd(team_id, feature).await
}

/// Why the team's automatic work under `feature` may not start now (its
/// daily limit, the team's, or the feature turned off), by the process's
/// limit check: `None` when it may, when the feature is never paused, or
/// when no check is set. Work that makes many calls asks this before it
/// starts, so it waits whole instead of failing half way; every call still
/// asks [`UsageMeter::admit`].
pub async fn feature_refusal(team_id: &str, feature: &str) -> Option<String> {
    if team_id.is_empty() || !crate::token_watch::pausable(feature) {
        return None;
    }
    LIMITS.get()?.feature_paused(team_id, feature).await
}

/// Why the team's model calls are refused now by one of its monthly token
/// limits (the words every refused call gives, "Monthly new tokens limit
/// reached (40M of 40M) ..."), by the process's limit check: `None` when
/// none is reached or no check is set. Work that makes many calls asks this
/// before it starts, so it waits whole instead of failing half way.
pub async fn month_refusal(team_id: &str) -> Option<String> {
    if team_id.is_empty() {
        return None;
    }
    LIMITS.get()?.reached(team_id).await
}

static LIMITS: OnceLock<Arc<dyn LimitCheck>> = OnceLock::new();

/// The process's limit check (set once at startup by the worker and gateway;
/// see `token_limits::DynamoLimitCheck`).
pub fn set_limit_check(l: Arc<dyn LimitCheck>) {
    let _ = LIMITS.set(l);
}

/// A fixed answer (tests): `Some(reason)` refuses every call, and it counts
/// how often it was asked.
#[derive(Default)]
pub struct FixedLimit {
    pub reason: Mutex<Option<String>>,
    pub asked: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl LimitCheck for FixedLimit {
    async fn reached(&self, _team_id: &str) -> Option<String> {
        self.asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.reason.lock().ok().and_then(|r| r.clone())
    }
}

// ── The meter ───────────────────────────────────────────────────────────────

/// Waits (ms) before each retry of a failed counter write, each one
/// [`jittered`]. Every call of a team adds to the same day, month and year
/// items in one transaction, so calls made side by side (parallel reviewers,
/// a bulk triage) cancel each other with `TransactionConflict`. Three retries
/// at the same fixed waits put them side by side again: 399 calls in one day
/// on one install fell back to the queue, and their replays conflicted too.
const WRITE_RETRY_MS: [u64; 6] = [50, 150, 300, 600, 1_200, 2_400];

/// A wait spread over half to one and a half times `ms`, so writers that
/// lost the same race don't meet again at the next try.
pub fn jittered(ms: u64) -> u64 {
    if ms == 0 {
        return 0;
    }
    use rand::Rng;
    rand::rng().random_range(ms / 2..=ms + ms / 2)
}

/// A team's meter: what every model client holds so each call is counted.
#[derive(Clone)]
pub struct UsageMeter {
    pub team_id: String,
    store: Arc<dyn UsageStore>,
    fallback: Option<Arc<dyn UsageFallback>>,
    /// This meter's own limit check (tests); otherwise the process's.
    limits: Option<Arc<dyn LimitCheck>>,
    retry_ms: &'static [u64],
}

impl std::fmt::Debug for UsageMeter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UsageMeter")
            .field("team_id", &self.team_id)
            .finish_non_exhaustive()
    }
}

impl UsageMeter {
    pub fn dynamo(dynamo: aws_sdk_dynamodb::Client, table: &str, team_id: &str) -> Self {
        Self::with_store(
            team_id,
            Arc::new(DynamoStore {
                dynamo,
                table: table.to_string(),
            }),
        )
    }

    pub fn with_store(team_id: &str, store: Arc<dyn UsageStore>) -> Self {
        Self {
            team_id: team_id.to_string(),
            store,
            fallback: None,
            limits: None,
            retry_ms: &WRITE_RETRY_MS,
        }
    }

    /// A meter that keeps calls in memory (tests), and what it kept.
    pub fn memory(team_id: &str) -> (Self, Arc<Mutex<Vec<RecordedCall>>>) {
        let store = Arc::new(MemoryStore::default());
        let calls = store.calls.clone();
        let mut m = Self::with_store(team_id, store);
        m.retry_ms = &[0, 0];
        (m, calls)
    }

    /// This meter with its own fallback instead of the process's (tests).
    pub fn with_fallback(mut self, f: Arc<dyn UsageFallback>) -> Self {
        self.fallback = Some(f);
        self
    }

    /// This meter with no waits between write retries (tests).
    pub fn without_waits(mut self) -> Self {
        self.retry_ms = &[0, 0];
        self
    }

    /// This meter with its own limit check instead of the process's (tests).
    pub fn with_limits(mut self, l: Arc<dyn LimitCheck>) -> Self {
        self.limits = Some(l);
        self
    }

    /// Whether the team may make one more model call: `Err` with the reason
    /// once any of its monthly token limits is reached. Every metered helper
    /// asks this before EACH request it sends (retries included), so a long
    /// tool loop or a runaway retry stops at the limit instead of running
    /// the run to its end: the overshoot is at most the calls already in
    /// flight when the limit was crossed. A meter with no team (setup
    /// probes, tests) and a process with no check set are never limited.
    pub async fn admit(&self) -> Result<(), crate::model_retry::ModelCallError> {
        // A run over its ceiling makes no more calls, whatever the team's
        // limit says and whoever is calling (see worker `run_ceiling`).
        if let Some((kind, reason)) = run_allowance_refused() {
            warn!(%reason, "Model call refused: the run is over its ceiling or its earned budget");
            if kind == crate::model_retry::ModelErrorKind::EarnedBudget {
                signal_earned_hit().await;
            }
            return Err(crate::model_retry::ModelCallError::new(kind, reason));
        }
        if self.team_id.is_empty() {
            return Ok(());
        }
        let check = self.limits.clone().or_else(|| LIMITS.get().cloned());
        let Some(check) = check else {
            return Ok(());
        };
        // A step of a fix round that started under its daily limit finishes
        // under it (`with_step_lease`): a limit reached half way through
        // holds the round's next step, never this one's last calls.
        if crate::token_watch::pausable(current_feature()) && !step_leased() {
            if let Some(reason) = check.feature_paused(&self.team_id, current_feature()).await {
                warn!(team_id = %self.team_id, feature = current_feature(), %reason,
                    "Model call refused: the feature is paused for the day");
                return Err(crate::model_retry::ModelCallError::new(
                    crate::model_retry::ModelErrorKind::LimitReached,
                    reason,
                ));
            }
        }
        match check.reached(&self.team_id).await {
            None => Ok(()),
            Some(reason) => {
                warn!(team_id = %self.team_id, %reason, "Model call refused: token limit reached");
                Err(crate::model_retry::ModelCallError::new(
                    crate::model_retry::ModelErrorKind::LimitReached,
                    reason,
                ))
            }
        }
    }

    /// Count one call under the current task's feature. Never fails the
    /// caller.
    pub async fn record(&self, model_id: &str, call: &CallUsage) {
        self.record_as(current_feature(), model_id, call).await
    }

    pub async fn record_as(&self, feature: &str, model_id: &str, call: &CallUsage) {
        let rec = CallRecord::now(&self.team_id, feature, model_id, *call);
        self.record_call(rec).await
    }

    /// Count one call. A failed write is retried with backoff; if it still
    /// fails, the call is handed to the fallback (the tickets queue) to be
    /// added later, once. Only if that fails too is it lost, and then the
    /// whole record is logged as an error so it can be added by hand.
    pub async fn record_call(&self, rec: CallRecord) {
        if rec.usage.is_empty() || rec.team_id.is_empty() {
            return;
        }
        let mut last = String::new();
        for attempt in 0..=self.retry_ms.len() {
            match self.store.add(&rec, false).await {
                Ok(_) => return,
                Err(e) => last = e,
            }
            if let Some(ms) = self.retry_ms.get(attempt) {
                tokio::time::sleep(std::time::Duration::from_millis(jittered(*ms))).await;
            }
        }
        let fallback = self.fallback.clone().or_else(|| FALLBACK.get().cloned());
        let held = match &fallback {
            Some(f) => f.hold(&rec).await,
            None => Err("no fallback set".into()),
        };
        match held {
            Ok(()) => warn!(team_id = %rec.team_id, call_id = %rec.call_id, error = %last,
                "Couldn't record model usage; queued it to be added later"),
            Err(e) => tracing::error!(
                event = "usage_lost",
                record = %serde_json::to_string(&rec).unwrap_or_default(),
                write_error = %last,
                fallback_error = %e,
                "Couldn't record model usage or queue it"
            ),
        }
    }
}

// ── The check against Anthropic's report ───────────────────────────────────

/// Where the daily usage check (`usage_reconcile`) keeps its last outcome on
/// the analytics table: one item for the whole platform.
pub fn usage_check_key() -> (String, String) {
    ("__coderhelm__".to_string(), "USAGE_CHECK".to_string())
}

/// The outcome of one run of the usage check.
#[derive(Debug, Clone, PartialEq)]
pub enum UsageCheck {
    /// No Anthropic admin-key secret: nothing is compared.
    Off { secret: String },
    /// Compared `teams` teams for `day`; `flagged` models differed by more
    /// than the drift limit; `failed` teams' reports couldn't be read.
    Ran {
        day: String,
        teams: u64,
        flagged: u64,
        failed: u64,
    },
}

/// The analytics item for an outcome, stamped `checked_at`.
pub fn usage_check_item(check: &UsageCheck, checked_at: &str) -> HashMap<String, AttributeValue> {
    let (pk, sk) = usage_check_key();
    let s = |v: &str| AttributeValue::S(v.to_string());
    let n = |v: u64| AttributeValue::N(v.to_string());
    let mut item = HashMap::from([
        ("team_id".to_string(), s(&pk)),
        ("period".to_string(), s(&sk)),
        ("checked_at".to_string(), s(checked_at)),
    ]);
    match check {
        UsageCheck::Off { secret } => {
            item.insert("state".into(), s("off"));
            item.insert("secret".into(), s(secret));
        }
        UsageCheck::Ran {
            day,
            teams,
            flagged,
            failed,
        } => {
            item.insert("state".into(), s("ran"));
            item.insert("day".into(), s(day));
            item.insert("teams".into(), n(*teams));
            item.insert("flagged_models".into(), n(*flagged));
            item.insert("failed_teams".into(), n(*failed));
        }
    }
    item
}

/// The admin page's view of the check: `state` is `off`, `ran` or `never`
/// (the job hasn't run since this was deployed).
pub fn usage_check_json(item: Option<&HashMap<String, AttributeValue>>) -> Value {
    let Some(i) = item else {
        return serde_json::json!({ "state": "never" });
    };
    let s = |k: &str| i.get(k).and_then(|v| v.as_s().ok()).cloned();
    serde_json::json!({
        "state": s("state").unwrap_or_else(|| "never".into()),
        "checked_at": s("checked_at"),
        "secret": s("secret"),
        "day": s("day"),
        "teams": n_of(i, "teams"),
        "flagged_models": n_of(i, "flagged_models"),
        "failed_teams": n_of(i, "failed_teams"),
    })
}

// ── Reading counters back ───────────────────────────────────────────────────

/// The four parts of a period's usage, read from an analytics item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct UsageTotals {
    pub tokens_in_uncached: u64,
    pub cache_read: u64,
    pub cache_write: u64,
    pub tokens_out: u64,
}

fn n_of(item: &HashMap<String, AttributeValue>, k: &str) -> u64 {
    item.get(k)
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<f64>().ok())
        .map(|f| f.max(0.0) as u64)
        .unwrap_or(0)
}

impl UsageTotals {
    pub fn from_item(item: Option<&HashMap<String, AttributeValue>>) -> Self {
        let Some(i) = item else {
            return Self::default();
        };
        Self {
            tokens_in_uncached: n_of(i, "total_tokens_in"),
            cache_read: n_of(i, "cache_read_tokens"),
            cache_write: n_of(i, "cache_write_tokens"),
            tokens_out: n_of(i, "total_tokens_out"),
        }
    }

    /// All four parts. Summed from the parts (not `total_tokens`) so periods
    /// counted before `total_tokens` existed still add up.
    pub fn total(&self) -> u64 {
        self.tokens_in_uncached + self.cache_read + self.cache_write + self.tokens_out
    }

    /// The old limit rule: new input + output only.
    pub fn uncached_total(&self) -> u64 {
        self.tokens_in_uncached + self.tokens_out
    }

    /// Cache read ÷ (cache read + cache write + new input); 0 with no input.
    pub fn cache_hit_rate(&self) -> f64 {
        let denom = self.cache_read + self.cache_write + self.tokens_in_uncached;
        if denom == 0 {
            0.0
        } else {
            self.cache_read as f64 / denom as f64
        }
    }

    /// What the token limit compares with the team's `max_tokens`.
    pub fn counted(&self, counts_cache: bool) -> u64 {
        if counts_cache {
            self.total()
        } else {
            self.uncached_total()
        }
    }
}

/// Per-feature totals (all four parts summed) from an analytics item,
/// largest first.
pub fn feature_totals(
    item: Option<&HashMap<String, AttributeValue>>,
) -> Vec<(String, UsageTotals)> {
    let Some(i) = item else {
        return vec![];
    };
    let mut by: HashMap<String, UsageTotals> = HashMap::new();
    for (k, v) in i {
        let Some(rest) = k.strip_prefix("feature#") else {
            continue;
        };
        let Some((f, field)) = rest.rsplit_once('#') else {
            continue;
        };
        let n = v
            .as_n()
            .ok()
            .and_then(|n| n.parse::<f64>().ok())
            .unwrap_or(0.0)
            .max(0.0) as u64;
        let e = by.entry(f.to_string()).or_default();
        match field {
            "tokens_in" => e.tokens_in_uncached += n,
            "cache_read" => e.cache_read += n,
            "cache_write" => e.cache_write += n,
            "tokens_out" => e.tokens_out += n,
            _ => {}
        }
    }
    let mut out: Vec<_> = by.into_iter().filter(|(_, t)| t.total() > 0).collect();
    out.sort_by(|a, b| b.1.total().cmp(&a.1.total()).then(a.0.cmp(&b.0)));
    out
}

/// One slice of a period's usage (the whole period, one feature or one
/// model): the four token parts, the calls and what they cost.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct UsageSlice {
    /// New input: neither read from nor written to the cache.
    pub tokens_in: u64,
    pub tokens_out: u64,
    pub cache_read: u64,
    /// Both cache lifetimes together.
    pub cache_write: u64,
    pub calls: u64,
    /// Each call at its own model's price when it was made.
    pub cost_usd: f64,
}

impl UsageSlice {
    /// All four parts.
    pub fn total(&self) -> u64 {
        self.tokens_in + self.tokens_out + self.cache_read + self.cache_write
    }

    pub fn add(&mut self, other: &UsageSlice) {
        self.tokens_in += other.tokens_in;
        self.tokens_out += other.tokens_out;
        self.cache_read += other.cache_read;
        self.cache_write += other.cache_write;
        self.calls += other.calls;
        self.cost_usd += other.cost_usd;
    }

    /// Cache reads as a share of all input (cache read + cache write + new
    /// input); `None` with no input.
    pub fn cache_hit_share(&self) -> Option<f64> {
        let input = self.cache_read + self.cache_write + self.tokens_in;
        (input > 0).then(|| self.cache_read as f64 / input as f64)
    }
}

fn f_of(item: &HashMap<String, AttributeValue>, k: &str) -> f64 {
    item.get(k)
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<f64>().ok())
        .map(|f| f.max(0.0))
        .unwrap_or(0.0)
}

/// A period item's own totals: every call the team was billed for.
pub fn total_slice(item: &HashMap<String, AttributeValue>) -> UsageSlice {
    UsageSlice {
        tokens_in: n_of(item, "total_tokens_in"),
        tokens_out: n_of(item, "total_tokens_out"),
        cache_read: n_of(item, "cache_read_tokens"),
        cache_write: n_of(item, "cache_write_tokens"),
        calls: n_of(item, "model_calls"),
        cost_usd: f_of(item, "total_cost_usd"),
    }
}

/// Features whose calls are made for a run: their spend belongs on run
/// records ([`run_attribution`]).
pub const RUN_FEATURES: [&str; 3] = [feature::RUN, feature::FEEDBACK, feature::SECURITY_FIX];

/// How much of a period's run spend reached run records.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RunAttribution {
    /// USD the run features spent in the period.
    pub run_spend: f64,
    /// USD added to run records in the period (any feature).
    pub on_records: f64,
    /// USD of run features' spend that no run record got, at least 0.
    pub missing: f64,
}

impl RunAttribution {
    /// The share of run spend no record holds, 0 with no run spend.
    pub fn missing_share(&self) -> f64 {
        if self.run_spend <= 0.0 {
            0.0
        } else {
            self.missing / self.run_spend
        }
    }

    /// Whether the gap is worth saying: more than `share` of the spend and
    /// at least `min_usd`. A little is expected (a ticket's first calls
    /// before its record, a restack), a lot means calls are made for runs
    /// outside any run.
    pub fn drifted(&self, share: f64, min_usd: f64) -> bool {
        self.missing >= min_usd && self.missing_share() > share
    }
}

/// Compares what the run features spent in a period with what reached run
/// records, from the period's analytics item. Both sides are counted by the
/// same transaction per call ([`DynamoStore`]), so a gap is a call made for a
/// run with no run bound to it, or a run with no record.
pub fn run_attribution(item: Option<&HashMap<String, AttributeValue>>) -> RunAttribution {
    let Some(i) = item else {
        return RunAttribution {
            run_spend: 0.0,
            on_records: 0.0,
            missing: 0.0,
        };
    };
    let run_spend: f64 = RUN_FEATURES
        .iter()
        .map(|f| f_of(i, &feature_attr(f, "cost_usd")))
        .sum();
    let on_records = f_of(i, RUN_ATTRIBUTED_COST);
    RunAttribution {
        run_spend,
        on_records,
        missing: (run_spend - on_records).max(0.0),
    }
}

/// The breakdown counters on a period item, by key: `prefix` is `feature`
/// (keys are [`feature`] names) or `model` (keys are normalized model ids).
/// These are the counters [`add_expression`] writes with every call, so a
/// period has them from the day per-call counting started for the team.
pub fn slices(
    item: &HashMap<String, AttributeValue>,
    prefix: &str,
) -> std::collections::BTreeMap<String, UsageSlice> {
    let mut by: std::collections::BTreeMap<String, UsageSlice> = Default::default();
    let lead = format!("{prefix}#");
    for (k, v) in item {
        let Some((key, field)) = k.strip_prefix(&lead).and_then(|r| r.rsplit_once('#')) else {
            continue;
        };
        let f = v
            .as_n()
            .ok()
            .and_then(|n| n.parse::<f64>().ok())
            .unwrap_or(0.0)
            .max(0.0);
        let e = by.entry(key.to_string()).or_default();
        match field {
            "tokens_in" => e.tokens_in += f as u64,
            "tokens_out" => e.tokens_out += f as u64,
            "cache_read" => e.cache_read += f as u64,
            // `cache_write_5m` and `cache_write_1h` are parts of this one.
            "cache_write" => e.cache_write += f as u64,
            "calls" => e.calls += f as u64,
            "cost_usd" => e.cost_usd += f,
            _ => {}
        }
    }
    by.retain(|_, s| s.total() > 0 || s.calls > 0);
    by
}

/// The kinds of work a team's usage is shown under. Each [`feature`] is in
/// exactly one; a feature added later is `other` until it is placed here.
pub mod work_kind {
    use super::feature as f;

    /// Runs on tickets, and the tasks of an approved plan.
    pub const TICKET_RUNS: &str = "ticket_runs";
    /// Security fixes: triage of advisories and the runs that fix them
    /// (their follow-up work included).
    pub const SECURITY: &str = "security";
    /// Work on a pull request after it opened: review comments, CI fixes
    /// and conflicts. The meter doesn't tell these apart.
    pub const FOLLOW_UPS: &str = "follow_ups";
    /// Reviews of pull requests.
    pub const REVIEWS: &str = "reviews";
    /// Plan chat, the company brain and questions asked of team agents.
    pub const CHAT: &str = "chat";
    /// The log analyzer, and alert triage and alert runs.
    pub const LOGS: &str = "logs";
    pub const OTHER: &str = "other";

    /// Display order.
    pub const ALL: [&str; 7] = [
        TICKET_RUNS,
        SECURITY,
        FOLLOW_UPS,
        REVIEWS,
        CHAT,
        LOGS,
        OTHER,
    ];

    pub fn of_feature(feature: &str) -> &'static str {
        match feature {
            f::RUN | f::PLAN => TICKET_RUNS,
            f::SECURITY | f::SECURITY_FIX => SECURITY,
            f::FEEDBACK => FOLLOW_UPS,
            f::REVIEW => REVIEWS,
            f::CHAT | f::BRAIN | f::AGENT_ASK => CHAT,
            f::LOG_ANALYSIS | f::ALERT => LOGS,
            _ => OTHER,
        }
    }
}

/// Whether the token limit counts cache tokens for a team: the team's
/// `counts_cache` on `SETTINGS#TOKEN_LIMIT` wins; otherwise the
/// `TOKEN_LIMIT_COUNTS_CACHE` env default (off unless "true").
pub fn counts_cache_enabled(team_setting: Option<bool>, env_default: Option<&str>) -> bool {
    team_setting.unwrap_or_else(|| {
        env_default
            .map(|v| v.trim().eq_ignore_ascii_case("true"))
            .unwrap_or(false)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_tally_counts_what_its_work_spent_inside_any_allowance() {
        let tally = std::sync::Arc::new(SpendTally::default());
        with_spend_tally(tally.clone(), async {
            note_run_spend(0.25);
            let allowance = std::sync::Arc::new(RunAllowance::new(10.0));
            with_run_allowance(allowance, async { note_run_spend(0.5) }).await;
            note_run_spend(-1.0);
            note_run_tokens(12_000);
            assert!((take_spend_tally() - 0.75).abs() < 1e-9);
            assert_eq!(take_spend_tally(), 0.0);
            assert_eq!(take_token_tally(), 12_000);
            assert_eq!(take_token_tally(), 0);
            note_run_spend(0.75);
        })
        .await;
        assert_eq!(take_spend_tally(), 0.0);
        assert!((tally.usd() - 0.75).abs() < 1e-9, "{}", tally.usd());
        // Spend outside it isn't its own.
        note_run_spend(3.0);
        assert!((tally.usd() - 0.75).abs() < 1e-9);
    }
    use serde_json::json;

    /// A store whose first `conflicts` writes lose a transaction race.
    struct Crowded {
        conflicts: usize,
        inner: MemoryStore,
    }

    #[async_trait::async_trait]
    impl UsageStore for Crowded {
        async fn add(&self, rec: &CallRecord, recovered: bool) -> Result<Added, String> {
            use std::sync::atomic::Ordering;
            let n = self.inner.attempts.load(Ordering::SeqCst);
            if n < self.conflicts {
                self.inner.attempts.fetch_add(1, Ordering::SeqCst);
                return Err(
                    "TransactionCanceledException: [None, TransactionConflict, None, None]".into(),
                );
            }
            self.inner.add(rec, recovered).await
        }
    }

    fn crowded(conflicts: usize) -> Arc<Crowded> {
        Arc::new(Crowded {
            conflicts,
            inner: MemoryStore::default(),
        })
    }

    /// Calls side by side conflicted four times in a row; three fixed
    /// retries sent each one to the queue. The jittered retries count it.
    #[tokio::test]
    async fn a_call_that_loses_four_races_is_still_counted_now() {
        let store = crowded(4);
        let fallback = Arc::new(MemoryFallback::default());
        let meter = UsageMeter::with_store("TEAM#t", store.clone()).with_fallback(fallback.clone());
        let rec = CallRecord::now(
            "TEAM#t",
            "implement",
            "claude-sonnet-5-5",
            CallUsage {
                uncached_input: 10,
                output: 5,
                ..Default::default()
            },
        );
        meter.record_call(rec).await;
        assert_eq!(store.inner.calls.lock().unwrap().len(), 1);
        assert!(fallback.held.lock().unwrap().is_empty());
    }

    /// A held call whose replay loses a race is tried again in the same
    /// delivery, not failed back to the queue at once.
    #[tokio::test]
    async fn a_replay_that_loses_a_race_is_tried_again() {
        let store = crowded(2);
        let rec = CallRecord::now(
            "TEAM#t",
            "review",
            "claude-sonnet-5-5",
            CallUsage {
                uncached_input: 1,
                output: 1,
                ..Default::default()
            },
        );
        assert_eq!(replay(&*store, &rec).await, Ok(Added::Counted));
        assert!(store.inner.calls.lock().unwrap()[0].recovered);
        // Still bounded: a table that is down fails the message.
        let down = crowded(usize::MAX);
        assert!(replay_with(&*down, &rec, &[0, 0]).await.is_err());
    }

    #[test]
    fn waits_are_spread_around_their_base() {
        assert_eq!(jittered(0), 0);
        for _ in 0..200 {
            let w = jittered(100);
            assert!((50..=150).contains(&w), "{w}");
        }
    }

    #[test]
    fn price_table_parses_and_has_every_model_in_use() {
        for m in [
            "claude-opus-5-5",
            "claude-sonnet-5-5",
            "claude-fable-5-1",
            "claude-haiku-5-5",
            "claude-opus-4-8",
            "claude-sonnet-4-6",
            "claude-haiku-4-5",
        ] {
            assert!(rates_for(m).1, "{m} missing from the price table");
        }
        let (o, _) = rates_for("claude-opus-5-5");
        assert_eq!(
            (
                o.input,
                o.output,
                o.cache_read,
                o.cache_write_5m,
                o.cache_write_1h
            ),
            (4.0, 20.0, 0.20, 5.0, 8.0)
        );
        let (s, _) = rates_for("claude-sonnet-5-5");
        assert_eq!(
            (
                s.input,
                s.output,
                s.cache_read,
                s.cache_write_5m,
                s.cache_write_1h
            ),
            (2.0, 10.0, 0.10, 2.5, 4.0)
        );
        let (f, _) = rates_for("claude-fable-5-1");
        assert_eq!((f.input, f.output, f.cache_read), (10.0, 50.0, 0.25));
    }

    #[test]
    fn writes_cost_more_than_input_and_reads_less() {
        for (m, r) in prices() {
            assert!(r.cache_write_5m > r.input, "{m}");
            assert!(r.cache_write_1h > r.cache_write_5m, "{m}");
            assert!(r.cache_read < r.input, "{m}");
            assert!(r.output > r.input, "{m}");
        }
    }

    #[test]
    fn model_ids_normalize() {
        assert_eq!(normalize_model("claude-opus-5-5"), "claude-opus-5-5");
        assert_eq!(normalize_model("Claude-Opus-5-5[1m]"), "claude-opus-5-5");
        assert_eq!(
            normalize_model("us.anthropic.claude-sonnet-4-6-v1:0"),
            "claude-sonnet-4-6"
        );
        assert_eq!(
            normalize_model("claude-opus-4-1-20250805"),
            "claude-opus-4-1"
        );
        assert_eq!(
            normalize_model("claude-opus-4-5@20251101"),
            "claude-opus-4-5"
        );
        assert_eq!(
            normalize_model("anthropic.claude-haiku-4-5"),
            "claude-haiku-4-5"
        );
    }

    #[test]
    fn unknown_model_costs_the_most_expensive_rate_never_zero() {
        let (r, known) = rates_for("claude-imaginary-9");
        assert!(!known);
        assert_eq!(r, most_expensive_rates());
        let call = CallUsage {
            uncached_input: 1_000_000,
            output: 1_000_000,
            ..Default::default()
        };
        let unknown = call.cost_usd("claude-imaginary-9");
        assert!(unknown > 0.0);
        for m in prices().keys() {
            assert!(
                unknown >= call.cost_usd(m),
                "{m} costs more than the fallback"
            );
        }
    }

    #[test]
    fn cost_uses_each_part_at_its_own_rate() {
        let call = CallUsage {
            uncached_input: 1_000_000,
            cache_read: 2_000_000,
            cache_write_5m: 1_000_000,
            cache_write_1h: 1_000_000,
            output: 1_000_000,
        };
        // Opus 5.5: 4 + 2×0.20 + 5 + 8 + 20
        assert!((call.cost_usd("claude-opus-5-5") - 37.4).abs() < 1e-9);
        // Sonnet 5.5: 2 + 2×0.10 + 2.5 + 4 + 10 (cache reads are $0.10/MTok)
        assert!((call.cost_usd("claude-sonnet-5-5") - 18.7).abs() < 1e-9);
    }

    #[test]
    fn haiku_long_prompts_pay_the_higher_tier() {
        let short = CallUsage {
            uncached_input: 50_000,
            output: 1_000,
            ..Default::default()
        };
        let long = CallUsage {
            uncached_input: 50_000,
            cache_read: 60_000,
            output: 1_000,
            ..Default::default()
        };
        let s = short.cost_usd("claude-haiku-5-5");
        assert!((s - (50_000.0 * 0.10 + 1_000.0 * 0.50) / 1e6).abs() < 1e-12);
        let l = long.cost_usd("claude-haiku-5-5");
        assert!((l - (50_000.0 * 0.50 + 60_000.0 * 0.05 + 1_000.0 * 2.50) / 1e6).abs() < 1e-12);
    }

    #[test]
    fn api_usage_parses_all_parts_and_the_ttl_split() {
        let u = json!({
            "input_tokens": 12, "output_tokens": 300,
            "cache_read_input_tokens": 5000, "cache_creation_input_tokens": 900,
            "cache_creation": {"ephemeral_5m_input_tokens": 600, "ephemeral_1h_input_tokens": 300}
        });
        let c = CallUsage::from_api(&u, CacheTtl::FiveMinutes);
        assert_eq!(
            c,
            CallUsage {
                uncached_input: 12,
                cache_read: 5000,
                cache_write_5m: 600,
                cache_write_1h: 300,
                output: 300
            }
        );
        assert_eq!(c.total(), 12 + 5000 + 900 + 300);
        // No breakdown: all writes take the request's TTL.
        let u = json!({"input_tokens": 1, "output_tokens": 2, "cache_creation_input_tokens": 70});
        assert_eq!(
            CallUsage::from_api(&u, CacheTtl::OneHour).cache_write_1h,
            70
        );
        assert_eq!(
            CallUsage::from_api(&u, CacheTtl::FiveMinutes).cache_write_5m,
            70
        );
    }

    fn adds(feature: &str, model: &str, c: &CallUsage) -> HashMap<String, String> {
        let (expr, names, values) = add_expression(feature, model, c);
        assert!(expr.starts_with("ADD "));
        names
            .iter()
            .map(|(ph, attr)| {
                let v = values[&ph.replace("#a", ":v")].as_n().unwrap().clone();
                (attr.clone(), v)
            })
            .collect()
    }

    #[test]
    fn one_call_adds_every_counter_once() {
        let c = CallUsage {
            uncached_input: 10,
            cache_read: 1000,
            cache_write_5m: 200,
            cache_write_1h: 0,
            output: 50,
        };
        let a = adds("review", "claude-sonnet-5-5", &c);
        assert_eq!(a["total_tokens_in"], "10");
        assert_eq!(a["tokens_in_uncached"], "10");
        assert_eq!(a["cache_read_tokens"], "1000");
        assert_eq!(a["cache_write_tokens"], "200");
        assert_eq!(a["total_tokens_out"], "50");
        assert_eq!(a["total_tokens"], "1260");
        assert_eq!(a["model_calls"], "1");
        assert_eq!(a["model#claude-sonnet-5-5#cache_read"], "1000");
        assert_eq!(a["feature#review#tokens_out"], "50");
        let cost: f64 = a["total_cost_usd"].parse().unwrap();
        assert!((cost - c.cost_usd("claude-sonnet-5-5")).abs() < 1e-9);
        // Every attribute appears exactly once in the expression.
        let (expr, names, _) = add_expression("review", "claude-sonnet-5-5", &c);
        assert_eq!(expr.matches("#a").count(), names.len());
    }

    #[tokio::test]
    async fn the_meter_records_under_the_scoped_feature() {
        let (meter, calls) = UsageMeter::memory("t1");
        let c = CallUsage {
            uncached_input: 1,
            output: 1,
            ..Default::default()
        };
        meter.record("claude-opus-5-5", &c).await;
        with_feature(feature::REVIEW, meter.record("claude-opus-5-5", &c)).await;
        meter.record("claude-opus-5-5", &CallUsage::default()).await; // empty: skipped
        let got = calls.lock().unwrap().clone();
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].feature, feature::OTHER);
        assert_eq!(got[1].feature, feature::REVIEW);
    }

    #[test]
    fn limit_counts_all_four_parts_only_when_enabled() {
        let mut item = HashMap::new();
        for (k, v) in [
            ("total_tokens_in", "120000"),
            ("cache_read_tokens", "61400000"),
            ("cache_write_tokens", "8800000"),
            ("total_tokens_out", "1000000"),
        ] {
            item.insert(k.to_string(), AttributeValue::N(v.into()));
        }
        let t = UsageTotals::from_item(Some(&item));
        assert_eq!(t.total(), 120_000 + 61_400_000 + 8_800_000 + 1_000_000);
        assert_eq!(t.counted(true), t.total());
        assert_eq!(t.counted(false), 1_120_000);
        let rate = t.cache_hit_rate();
        assert!((rate - 61_400_000.0 / 70_320_000.0).abs() < 1e-12);
        assert_eq!(UsageTotals::from_item(None).total(), 0);
        assert_eq!(UsageTotals::default().cache_hit_rate(), 0.0);
    }

    #[test]
    fn the_flag_defaults_off_and_the_team_setting_wins() {
        assert!(!counts_cache_enabled(None, None));
        assert!(!counts_cache_enabled(None, Some("false")));
        assert!(counts_cache_enabled(None, Some("TRUE")));
        assert!(counts_cache_enabled(Some(true), Some("false")));
        assert!(!counts_cache_enabled(Some(false), Some("true")));
    }

    #[test]
    fn feature_totals_group_the_breakdown() {
        let (_, names, values) = add_expression(
            "review",
            "claude-sonnet-5-5",
            &CallUsage {
                uncached_input: 1,
                cache_read: 2,
                cache_write_5m: 3,
                cache_write_1h: 0,
                output: 4,
            },
        );
        let item: HashMap<String, AttributeValue> = names
            .iter()
            .map(|(ph, attr)| (attr.clone(), values[&ph.replace("#a", ":v")].clone()))
            .collect();
        let f = feature_totals(Some(&item));
        assert_eq!(f.len(), 1);
        assert_eq!(f[0].0, "review");
        assert_eq!(f[0].1.total(), 10);
    }

    /// The item two calls leave behind, as the table would hold it.
    fn item_of(calls: &[(&str, &str, CallUsage)]) -> HashMap<String, AttributeValue> {
        let mut item: HashMap<String, f64> = HashMap::new();
        for (feature, model, call) in calls {
            let (_, names, values) = add_expression(feature, model, call);
            for (ph, attr) in &names {
                let v: f64 = values[&ph.replace("#a", ":v")]
                    .as_n()
                    .unwrap()
                    .parse()
                    .unwrap();
                *item.entry(attr.clone()).or_default() += v;
            }
        }
        item.into_iter()
            .map(|(k, v)| (k, AttributeValue::N(v.to_string())))
            .collect()
    }

    #[test]
    fn slices_read_each_feature_and_model_with_its_parts_calls_and_cost() {
        let review = CallUsage {
            uncached_input: 100,
            cache_read: 9_000,
            cache_write_5m: 600,
            cache_write_1h: 300,
            output: 50,
        };
        let run = CallUsage {
            uncached_input: 1_000,
            cache_read: 0,
            cache_write_5m: 0,
            cache_write_1h: 0,
            output: 500,
        };
        let item = item_of(&[
            ("review", "claude-sonnet-5-5", review),
            ("review", "us.anthropic.claude-sonnet-5-5-v1:0", review),
            ("run", "claude-opus-5-5", run),
        ]);
        let by_feature = slices(&item, "feature");
        assert_eq!(by_feature.len(), 2);
        let r = by_feature["review"];
        assert_eq!(
            (
                r.tokens_in,
                r.cache_read,
                r.cache_write,
                r.tokens_out,
                r.calls
            ),
            (200, 18_000, 1_800, 100, 2),
            "the two cache lifetimes are one write, counted once"
        );
        assert!((r.cost_usd - 2.0 * review.cost_usd("claude-sonnet-5-5")).abs() < 1e-9);
        assert_eq!(r.total(), 20_100);

        let by_model = slices(&item, "model");
        assert_eq!(
            by_model.keys().collect::<Vec<_>>(),
            ["claude-opus-5-5", "claude-sonnet-5-5"],
            "a Bedrock id and the plain id are one model"
        );
        assert_eq!(by_model["claude-opus-5-5"].total(), 1_500);
        assert_eq!(by_model["claude-opus-5-5"].cache_hit_share(), Some(0.0));
        let share = by_model["claude-sonnet-5-5"].cache_hit_share().unwrap();
        assert!((share - 18_000.0 / 20_000.0).abs() < 1e-9);

        // The slices add up to the item's own totals.
        let total = total_slice(&item);
        let mut sum = UsageSlice::default();
        for s in by_feature.values() {
            sum.add(s);
        }
        assert_eq!(sum.total(), total.total());
        assert_eq!(sum.calls, total.calls);
        assert_eq!(total.calls, 3);
        assert!((sum.cost_usd - total.cost_usd).abs() < 1e-9);
    }

    #[test]
    fn a_slice_with_no_input_has_no_cache_share_and_other_counters_are_left_out() {
        assert_eq!(UsageSlice::default().cache_hit_share(), None);
        let mut item = item_of(&[(
            "chat",
            "claude-haiku-5-5",
            CallUsage {
                uncached_input: 5,
                output: 5,
                ..Default::default()
            },
        )]);
        // CoderHelm's own embeddings and a plugin's copy are not the team's
        // features or models.
        item.insert(
            "coderhelm#feature#embedding#tokens_in".into(),
            AttributeValue::N("999".into()),
        );
        item.insert(
            "plugin#p1#tokens_in".into(),
            AttributeValue::N("999".into()),
        );
        item.insert("feature#broken".into(), AttributeValue::N("1".into()));
        assert_eq!(
            slices(&item, "feature").keys().collect::<Vec<_>>(),
            ["chat"]
        );
        assert_eq!(
            slices(&item, "model").keys().collect::<Vec<_>>(),
            ["claude-haiku-5-5"]
        );
    }

    #[test]
    fn every_feature_is_shown_under_one_kind_of_work() {
        use work_kind as k;
        for (f, kind) in [
            (feature::RUN, k::TICKET_RUNS),
            (feature::PLAN, k::TICKET_RUNS),
            (feature::SECURITY_FIX, k::SECURITY),
            (feature::SECURITY, k::SECURITY),
            (feature::FEEDBACK, k::FOLLOW_UPS),
            (feature::REVIEW, k::REVIEWS),
            (feature::CHAT, k::CHAT),
            (feature::BRAIN, k::CHAT),
            (feature::AGENT_ASK, k::CHAT),
            (feature::LOG_ANALYSIS, k::LOGS),
            (feature::ALERT, k::LOGS),
            (feature::ONBOARD, k::OTHER),
            (feature::MEMORY, k::OTHER),
            (feature::OTHER, k::OTHER),
            ("a_feature_added_later", k::OTHER),
        ] {
            assert_eq!(k::of_feature(f), kind, "{f}");
            assert!(k::ALL.contains(&kind));
        }
    }

    /// Exactly once: no service adds tokens or cost to the analytics counters
    /// except through this module (runs keep per-run totals on the run item).
    #[test]
    fn nothing_else_adds_tokens_or_cost_to_the_team_counters() {
        const COUNTERS: &[&str] = &[
            "total_tokens_in",
            "total_tokens_out",
            "cache_read_tokens",
            "cache_write_tokens",
            "total_cost_usd",
            "review_cost_usd",
            "total_tokens",
        ];
        fn walk(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
            for e in std::fs::read_dir(dir).unwrap().flatten() {
                let p = e.path();
                if p.is_dir() {
                    walk(&p, out);
                } else if p.extension().is_some_and(|x| x == "rs") {
                    out.push(p);
                }
            }
        }
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let mut files = vec![];
        for svc in ["worker/src", "gateway/src"] {
            walk(&root.join(svc), &mut files);
        }
        assert!(files.len() > 20, "found the service sources");
        let mut offenders = vec![];
        for f in files {
            let src = std::fs::read_to_string(&f).unwrap();
            for (i, _) in src.match_indices("\"ADD ") {
                let rest = &src[i + 1..];
                let lit = &rest[..rest.find('"').unwrap_or(rest.len())];
                let words: Vec<&str> = lit
                    .split(|c: char| !(c.is_alphanumeric() || c == '_'))
                    .collect();
                if COUNTERS.iter().any(|c| words.contains(c)) {
                    offenders.push(format!("{}: {lit}", f.display()));
                }
            }
        }
        assert!(offenders.is_empty(), "counted twice: {offenders:#?}");
    }

    fn names_of(rec: &CallRecord, recovered: bool) -> HashMap<String, String> {
        let (expr, names, values) = record_expression(rec, recovered);
        assert_eq!(expr.matches(':').count(), names.len());
        names
            .iter()
            .map(|(ph, attr)| {
                let v = values[&ph.replacen('#', ":", 1).replace(":a", ":v")].clone();
                (attr.clone(), v.as_n().unwrap().clone())
            })
            .collect()
    }

    /// An agent's turn leaves what it worked with on the run's record, in the
    /// write that counts it. Any other call, one whose count is an estimate
    /// and one counted later leave what is there.
    #[tokio::test]
    async fn an_agents_turn_says_what_it_works_with_on_the_runs_record() {
        let usage = CallUsage {
            uncached_input: 200,
            cache_read: 84_000,
            output: 500,
            ..Default::default()
        };
        let made = || CallRecord::now("t1", "run", "claude-opus-5-6", usage);
        let mut turn = as_agent("high".into(), async { made() }).await;
        let (expr, names, values) = run_expression(&turn, false);
        assert!(expr.starts_with("ADD ") && expr.ends_with(" SET #agent = :agent"));
        assert_eq!(names["#agent"], crate::run_state::AGENT_FIELD);
        let item = HashMap::from([(names["#agent"].clone(), values[":agent"].clone())]);
        let now = crate::run_state::AgentNow::of_item(&item).unwrap();
        assert_eq!(
            (now.model.as_str(), now.effort.as_str()),
            ("claude-opus-5-6", "high")
        );
        assert_eq!((now.used, now.at), (84_200, turn.at_ms));
        let keeps = |r: &CallRecord, late: bool| !run_expression(r, late).0.contains("SET");
        assert!(keeps(&turn, true) && keeps(&made(), false));
        turn.estimated = true;
        assert!(keeps(&turn, false));
        // The message of a call that couldn't be written is as it was.
        assert!(usage_record_message(&turn).get("agent").is_none());
    }

    #[test]
    fn estimated_and_recovered_calls_are_counted_per_period() {
        let mut rec = CallRecord::now(
            "t1",
            "run",
            "claude-opus-5-5",
            CallUsage {
                uncached_input: 3,
                output: 4,
                ..Default::default()
            },
        );
        let plain = names_of(&rec, false);
        assert!(!plain.contains_key(ESTIMATED_CALLS));
        assert!(!plain.contains_key(RECOVERED_CALLS));
        rec.estimated = true;
        let a = names_of(&rec, true);
        assert_eq!(a[ESTIMATED_CALLS], "1");
        assert_eq!(a[RECOVERED_CALLS], "1");
        assert_eq!(a["total_tokens_out"], "4");
    }

    #[test]
    fn the_fallback_message_is_the_contract_sample() {
        let contract: Value = serde_json::from_str(crate::dlq::CONTRACT_JSON).unwrap();
        let sample = contract["gateway"]["usage_record"].clone();
        let rec: CallRecord = serde_json::from_value(sample.clone()).unwrap();
        assert_eq!(usage_record_message(&rec), sample);
    }

    #[test]
    fn the_usage_check_reads_off_ran_or_never() {
        assert_eq!(usage_check_json(None)["state"], "never");
        let off = usage_check_item(
            &UsageCheck::Off {
                secret: "coderhelm/prod/anthropic-admin-keys".into(),
            },
            "2026-10-23T00:00:00Z",
        );
        let j = usage_check_json(Some(&off));
        assert_eq!(j["state"], "off");
        assert_eq!(j["secret"], "coderhelm/prod/anthropic-admin-keys");
        let ran = usage_check_item(
            &UsageCheck::Ran {
                day: "2026-10-22".into(),
                teams: 3,
                flagged: 1,
                failed: 0,
            },
            "2026-10-23T00:00:00Z",
        );
        let j = usage_check_json(Some(&ran));
        assert_eq!(j["state"], "ran");
        assert_eq!(j["teams"], 3);
        assert_eq!(j["flagged_models"], 1);
        assert_eq!(off["team_id"], AttributeValue::S("__coderhelm__".into()));
    }

    #[test]
    fn the_log_analyzer_carries_the_same_price_table() {
        assert_eq!(
            PRICE_TABLE_JSON,
            include_str!("../../../lambda/log-analyzer/model_prices.json"),
            "copy services/common/model_prices.json to lambda/log-analyzer/"
        );
    }

    #[test]
    fn a_plugin_tagged_call_counts_for_the_team_and_for_the_plugin() {
        let usage = CallUsage {
            uncached_input: 100,
            cache_read: 10,
            cache_write_5m: 5,
            cache_write_1h: 0,
            output: 50,
        };
        let mut rec = CallRecord::now("TEAM#a", feature::PLUGIN, "claude-sonnet-5-5", usage);
        assert_eq!(rec.tag, "", "no tag outside a tagged task");
        rec.tag = plugin_tag("marketing");
        let (expr, names, _) = record_expression(&rec, false);
        let attrs: Vec<&String> = names.values().collect();
        // The team's own totals, which its three limits read, are still added.
        assert!(attrs.iter().any(|a| *a == "total_tokens_in"));
        assert!(attrs.iter().any(|a| *a == "cache_read_tokens"));
        assert!(attrs
            .iter()
            .any(|a| a.as_str() == feature_attr("plugin", "tokens_in")));
        // And the plugin's own counters next to them.
        for f in [
            "tokens_in",
            "cache_read",
            "cache_write",
            "tokens_out",
            "cost_usd",
            "calls",
        ] {
            assert!(
                attrs
                    .iter()
                    .any(|a| a.as_str() == plugin_attr("marketing", f)),
                "{f}"
            );
        }
        assert!(expr.starts_with("ADD "));
        // A call billed to CoderHelm never adds plugin counters.
        rec.billed_to = BilledTo::Coderhelm;
        let (_, names, _) = record_expression(&rec, false);
        assert!(!names.values().any(|a| a.starts_with("plugin#")));
    }

    #[tokio::test]
    async fn the_tag_follows_the_task() {
        let tag = with_tag(plugin_tag("p1"), async { current_tag() }).await;
        assert_eq!(tag, "plugin:p1");
        assert_eq!(current_tag(), "");
        assert_eq!(tag_plugin("plugin:p1"), Some("p1"));
        assert_eq!(tag_plugin("plugin:"), None);
        assert_eq!(tag_plugin("other"), None);
    }
}

#[cfg(test)]
mod run_attribution_tests {
    use super::*;

    fn call(out: u64) -> CallUsage {
        CallUsage {
            uncached_input: 1_000,
            cache_read: 20_000,
            cache_write_5m: 3_000,
            cache_write_1h: 0,
            output: out,
        }
    }

    fn meter() -> (UsageMeter, Arc<MemoryStore>) {
        let store = Arc::new(MemoryStore::default());
        (
            UsageMeter::with_store("TEAM#1", store.clone()).without_waits(),
            store,
        )
    }

    fn in_run(run: &str) -> Arc<RunAllowance> {
        Arc::new(RunAllowance::new(100.0).for_run(run))
    }

    #[tokio::test]
    async fn a_call_for_a_run_is_on_its_record_exactly_once() {
        let (meter, store) = meter();
        store.open_run("R1");
        with_run_allowance(in_run("R1"), async {
            meter.record("claude-opus-5-5", &call(500)).await;
            meter.record("claude-opus-5-5", &call(700)).await;
        })
        .await;
        let t = store.run("R1").unwrap();
        assert_eq!((t.calls, t.tokens_in, t.tokens_out), (2, 2_000, 1_200));
        assert_eq!((t.cache_read, t.cache_write), (40_000, 6_000));
        let expected =
            call(500).cost_usd("claude-opus-5-5") + call(700).cost_usd("claude-opus-5-5");
        assert!((t.cost_usd - expected).abs() < 1e-9);
        // The same call counted again (a retry, a replay of the queued
        // message) adds nothing to the team or the run.
        let rec = store.calls.lock().unwrap().first().cloned().unwrap();
        let again = CallRecord {
            call_id: rec.call_id.clone(),
            team_id: rec.team_id.clone(),
            at_ms: 0,
            feature: rec.feature.clone(),
            model: rec.model.clone(),
            billed_to: rec.billed_to,
            estimated: false,
            usage: rec.usage,
            tag: String::new(),
            run_id: "R1".into(),
            subject: String::new(),
            agent: None,
        };
        assert_eq!(replay(&*store, &again).await, Ok(Added::AlreadyCounted));
        assert_eq!(store.run("R1").unwrap().calls, 2);
        assert_eq!(store.calls.lock().unwrap().len(), 2);
    }

    /// The reconciliation: the run's record and the team's counters agree
    /// call for call, whatever became of the step that made the calls.
    #[tokio::test]
    async fn runs_and_the_team_agree_for_every_way_a_call_can_end() {
        let (meter, store) = meter();
        store.open_run("R1");
        store.open_run("R2");
        // A step cut off: its call is recorded by the drop of its in-flight
        // record, and no end-of-step write ever ran.
        with_run_allowance(in_run("R1"), async {
            meter.record_as("run", "claude-opus-5-5", &call(900)).await;
        })
        .await;
        // A helper with no usage of its own (a judge, a comment reply) and a
        // later message of a run that has ended: both are just calls made in
        // the run's scope.
        with_run_allowance(in_run("R1"), async {
            meter
                .record_as("feedback", "claude-sonnet-5-5", &call(40))
                .await;
        })
        .await;
        with_run_allowance(in_run("R2"), async {
            meter.record_as("run", "claude-sonnet-5-5", &call(60)).await;
        })
        .await;
        // A call made for no run counts for the team alone.
        meter
            .record_as("review", "claude-sonnet-5-5", &call(10))
            .await;

        let calls = store.calls.lock().unwrap().clone();
        let run_cost: f64 = ["R1", "R2"]
            .iter()
            .map(|r| store.run(r).unwrap().cost_usd)
            .sum();
        let team_run_cost: f64 = calls
            .iter()
            .filter(|c| !c.run_id.is_empty())
            .map(|c| c.usage.cost_usd(&c.model))
            .sum();
        assert!((run_cost - team_run_cost).abs() < 1e-9);
        assert_eq!(store.run("R1").unwrap().calls, 2);
        assert_eq!(store.run("R2").unwrap().calls, 1);
        assert_eq!(calls.len(), 4);
        assert!(calls.iter().filter(|c| c.run_id.is_empty()).count() == 1);
    }

    #[tokio::test]
    async fn a_run_with_no_record_still_counts_for_the_team() {
        let (meter, store) = meter();
        with_run_allowance(in_run("GONE"), async {
            meter.record("claude-opus-5-5", &call(100)).await;
        })
        .await;
        assert!(store.run("GONE").is_none());
        assert_eq!(store.calls.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_fresh_ticket_binds_its_run_once_the_record_is_written() {
        let (meter, store) = meter();
        store.open_run("R9");
        let allowance = Arc::new(RunAllowance::new(100.0));
        with_run_allowance(allowance, async {
            assert_eq!(current_run(), "");
            meter.record("claude-opus-5-5", &call(1)).await;
            bind_run("R9");
            assert_eq!(current_run(), "R9");
            meter.record("claude-opus-5-5", &call(2)).await;
        })
        .await;
        let t = store.run("R9").unwrap();
        assert_eq!((t.calls, t.tokens_out), (1, 2));
        // Outside an allowance there is no run to bind.
        bind_run("R9");
        assert_eq!(current_run(), "");
    }

    #[tokio::test]
    async fn an_allowance_held_only_to_tokens_refuses_once_they_are_used() {
        // A scheduled skill run: its tokens are its limit; no dollar cap of
        // its own (the team's daily budget is asked separately).
        let (meter, _) = meter();
        let allowance = Arc::new(RunAllowance::new(f64::MAX).with_tokens_left(1_000));
        with_run_allowance(allowance, async {
            note_run_spend(1_000_000.0);
            assert!(meter.admit().await.is_ok());
            note_run_tokens(999);
            assert!(meter.admit().await.is_ok());
            note_run_tokens(1);
            let e = meter.admit().await.unwrap_err();
            assert_eq!(e.kind, crate::model_retry::ModelErrorKind::LimitReached);
            assert!(e.message.contains("model tokens"), "{}", e.message);
        })
        .await;
    }

    #[test]
    fn a_calls_run_id_survives_the_fallback_queue() {
        let mut rec = CallRecord::now("TEAM#1", "run", "claude-opus-5-5", call(5));
        assert_eq!(usage_record_message(&rec).get("run_id"), None);
        rec.run_id = "R1".into();
        let msg = usage_record_message(&rec);
        let back: CallRecord = serde_json::from_value(msg).unwrap();
        assert_eq!(back.run_id, "R1");
    }

    #[test]
    fn the_daily_check_names_spend_no_run_record_holds() {
        let item = |run: f64, fb: f64, on_records: f64| {
            HashMap::from([
                (
                    feature_attr("run", "cost_usd"),
                    AttributeValue::N(run.to_string()),
                ),
                (
                    feature_attr("feedback", "cost_usd"),
                    AttributeValue::N(fb.to_string()),
                ),
                (
                    feature_attr("review", "cost_usd"),
                    AttributeValue::N("500".into()),
                ),
                (
                    RUN_ATTRIBUTED_COST.to_string(),
                    AttributeValue::N(on_records.to_string()),
                ),
            ])
        };
        // Review spend is nobody's run: never counted against the records.
        let ok = run_attribution(Some(&item(100.0, 20.0, 119.0)));
        assert!((ok.missing - 1.0).abs() < 1e-9 && !ok.drifted(0.05, 1.0));
        // About half of the run features' spend on no record.
        let bad = run_attribution(Some(&item(700.0, 160.0, 478.0)));
        assert!((bad.missing - 382.0).abs() < 1e-9);
        assert!(bad.drifted(0.05, 1.0));
        // More on records than the features spent (older records): no gap.
        assert_eq!(run_attribution(Some(&item(1.0, 0.0, 9.0))).missing, 0.0);
        assert_eq!(run_attribution(None).missing_share(), 0.0);
    }
}
