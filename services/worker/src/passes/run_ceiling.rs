//! The absolute ceiling of a run: what makes "a run cannot loop without end"
//! true whatever the code above it does.
//!
//! `run_guard` stops a run that makes no progress, and real progress resets it.
//! This doesn't reset. Each run record counts passes, continuations, spend and
//! worked time for the run's whole life (`ceil_*`), and only adds to them. A
//! person's Retry starts a new run, with a new record: that is the one new
//! allowance. The layers hold independently:
//!
//! 1. The counts, on the run record, added to by every pass and continuation
//!    (`run_guard`) and every message's time ([`worked`]).
//! 2. [`admit`], at the one place the worker picks up a message, before any
//!    dispatch: a message of a run over its ceiling doesn't run, whatever sent
//!    it. `WorkerMessage::run_ref` has no catch-all, so a new message kind has to
//!    say whether it belongs to a run or it doesn't compile.
//! 3. Model calls: `UsageMeter::admit`, which every model call must go through
//!    (`common::model_call_sites` fails the build otherwise), refuses once the
//!    run's allowance is spent or closed.
//! 4. The stuck-run sweep (`lambda/stuck-run-cleanup/handler.py`) reads the same
//!    counts outside the worker and hands off any run over them.
//!
//! Worked time is the time the worker spent on the run, not the calendar: a
//! pull request can rightly wait days for CI or a person, and that costs nothing.
//! It is the union of the run's invocations ([`Clock`]), never their sum: two
//! messages of one run that overlap (a CI resume beside a review event, a wait
//! sent on while a step runs) count their shared minutes once. A step that was
//! killed never says when it ended; it is known killed only once its marker is
//! older than the longest a step can live ([`STEP_SECS`] and
//! [`KILLED_AFTER_SLACK_SECS`]), and only then counts for all of its time,
//! recorded on the run (`ceil_killed`). A marker of an invocation still running
//! is never a kill.
//!
//! Sized for the largest real work the caps allow, far above any loop's stop by
//! `run_guard`: the existing 50-step ceiling at about $4 and 15 minutes a step,
//! plus the rounds on the pull request.

use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use common::messages::WorkerMessage;
use common::usage::RunAllowance;
use tracing::warn;

use super::{attr_n, attr_s};
use crate::WorkerState;

/// Passes in a run's life. The record keeps at most 200 in its history
/// (`run_lists::MAX_PASSES`), and a 50-step run with its fix rounds and a long
/// conversation on its pull request stays under this.
pub const MAX_RUN_PASSES: u32 = 300;
/// Continuations in a run's life: the step ceiling that was already there.
pub const MAX_RUN_CONTINUATIONS: u32 = super::steps::MAX_RUN_STEPS;
/// Hours the worker spends on a run: 50 steps of 15 minutes, 12.5 hours, and
/// room for the fix rounds on the pull request.
pub const MAX_RUN_WORKED_SECS: u64 = 16 * 3600;
/// USD in a run's life: 50 steps at about $4.
pub const MAX_RUN_SPEND_USD: f64 = 200.0;
/// New input plus output tokens in a run's life, over every round, resume,
/// feedback pass and self-heal: the run's whole allowance, never reset by
/// a round ending or a webhook. A normal run, fix rounds and a long
/// conversation included, stays far under it (a whole team's day is
/// usually under it); a run that loops reaches it and stops. Cache reads
/// and writes are not counted: they are the same context read again.
pub const MAX_RUN_TOKENS: u64 = 4_000_000;

/// What a step that never reported its end counts for: all of its time, the
/// most one invocation lives (the worker's Lambda timeout).
pub const STEP_SECS: u64 = 900;

/// Past [`STEP_SECS`], how long before a marker is taken for a killed step:
/// the function's start and its first write are not the same instant.
pub const KILLED_AFTER_SLACK_SECS: u64 = 60;

/// The run's worked time as intervals: the invocations running now (by
/// invocation, when each started) and the counted time that could still
/// overlap them. Everything here is epoch seconds.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Clock {
    /// Invocations that said they started and not yet that they ended.
    pub live: std::collections::BTreeMap<String, u64>,
    /// Counted time, merged, sorted: only what ends after the oldest live
    /// start is kept, since nothing counted later can start before it.
    pub spans: Vec<(u64, u64)>,
}

/// What an invocation's start found.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Entered {
    /// Markers of steps that were killed (older than any step lives).
    pub killed: u32,
    /// Seconds those kills add that weren't counted already.
    pub charged: u64,
}

impl Clock {
    /// Adds `[from, to)` to the counted time; returns the seconds of it that
    /// weren't counted yet.
    pub fn count(&mut self, from: u64, to: u64) -> u64 {
        if to <= from {
            return 0;
        }
        let covered: u64 = self
            .spans
            .iter()
            .map(|&(s, e)| e.min(to).saturating_sub(s.max(from)))
            .sum();
        let (mut lo, mut hi) = (from, to);
        let mut kept: Vec<(u64, u64)> = Vec::with_capacity(self.spans.len() + 1);
        for &(s, e) in &self.spans {
            if e < lo || s > hi {
                kept.push((s, e));
            } else {
                lo = lo.min(s);
                hi = hi.max(e);
            }
        }
        kept.push((lo, hi));
        kept.sort_unstable();
        self.spans = kept;
        (to - from) - covered
    }

    /// An invocation `id` starts at `now`. A marker older than any step
    /// lives was a killed step: it is taken off and counts for all of its
    /// time. A marker of a step that may still be running counts nothing.
    pub fn enter(&mut self, id: &str, now: u64) -> Entered {
        let dead: Vec<(String, u64)> = self
            .live
            .iter()
            .filter(|(_, &at)| at + STEP_SECS + KILLED_AFTER_SLACK_SECS <= now)
            .map(|(k, &at)| (k.clone(), at))
            .collect();
        let mut out = Entered::default();
        for (k, at) in dead {
            self.live.remove(&k);
            out.killed += 1;
            out.charged += self.count(at, at + STEP_SECS);
        }
        self.live.insert(id.to_string(), now);
        self.prune(now);
        out
    }

    /// Invocation `id`, which started at `started`, ends at `now`: the
    /// seconds it adds are the part of its time nothing else counted.
    pub fn leave(&mut self, id: &str, started: u64, now: u64) -> u64 {
        // Its own marker says when it started; a marker already taken for
        // a kill (it outlived the limit) still counts only what is new.
        let from = self.live.remove(id).unwrap_or(started).min(started);
        let added = self.count(from, now.max(from));
        self.prune(now);
        added
    }

    /// Drops counted time nothing to come can overlap: whatever ends before
    /// the oldest live start (or `now`, with nothing live).
    fn prune(&mut self, now: u64) {
        let floor = self.live.values().copied().min().unwrap_or(now).min(now);
        self.spans.retain(|&(_, e)| e > floor);
    }

    /// As kept on the run: `id=start;id=start` and `start-end,start-end`.
    pub fn to_attrs(&self) -> (String, String) {
        let live = self
            .live
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join(";");
        let spans = self
            .spans
            .iter()
            .map(|(s, e)| format!("{s}-{e}"))
            .collect::<Vec<_>>()
            .join(",");
        (live, spans)
    }

    pub fn from_attrs(live: &str, spans: &str) -> Self {
        let live = live
            .split(';')
            .filter_map(|p| {
                let (k, v) = p.split_once('=')?;
                Some((k.to_string(), v.parse().ok()?))
            })
            .collect();
        let spans = spans
            .split(',')
            .filter_map(|p| {
                let (s, e) = p.split_once('-')?;
                Some((s.parse().ok()?, e.parse().ok()?))
            })
            .collect();
        Self { live, spans }
    }
}

/// A run's counts, for its whole life.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Totals {
    pub passes: u32,
    pub continuations: u32,
    pub worked_secs: u64,
    pub spend_usd: f64,
    /// New input plus output tokens, the larger of what messages added as
    /// they ended (`ceil_tokens`) and what the run record's usage holds.
    pub tokens: u64,
    /// New input plus output tokens the run used today (UTC).
    pub day_tokens: u64,
    /// The team's limits for its runs (the defaults until read).
    pub limits: common::run_limits::RunLimits,
    /// The tokens this run's strategy earned for it (`earned_tokens`, set
    /// when the allocator picked the strategy). It is the run's budget:
    /// narrower than the team's caps, never wider (the pick was made under
    /// them), and reaching it hands the work back instead of failing it.
    pub earned_limit: Option<u64>,
}

/// Which ceiling a run is over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Over {
    Passes,
    Continuations,
    WorkedTime,
    Spend,
    Tokens,
    DayTokens,
    /// The run used the budget it earned (the allocator's pick).
    EarnedBudget,
}

impl Over {
    /// What analytics counts (`loop_stop_reason`). The sweep writes the same.
    pub fn code(self) -> &'static str {
        match self {
            Over::Passes => "ceiling_passes",
            Over::Continuations => "ceiling_continuations",
            Over::WorkedTime => "ceiling_worked_time",
            Over::Spend => "ceiling_spend",
            Over::Tokens => "ceiling_tokens",
            Over::DayTokens => "ceiling_day_tokens",
            Over::EarnedBudget => "earned_budget",
        }
    }

    #[cfg(test)]
    pub fn reason(self) -> String {
        Self::reason_with(self, &common::run_limits::RunLimits::default())
    }

    /// The reason with the team's own numbers.
    pub fn reason_with(self, l: &common::run_limits::RunLimits) -> String {
        let what = match self {
            Over::Passes => format!("it reached the limit of {MAX_RUN_PASSES} steps of work"),
            Over::Continuations => {
                format!("it reached the limit of {MAX_RUN_CONTINUATIONS} continuations")
            }
            Over::WorkedTime => format!(
                "it reached the limit of {} hours of work",
                MAX_RUN_WORKED_SECS / 3600
            ),
            Over::Spend => format!("it reached the limit of ${MAX_RUN_SPEND_USD:.0} of model use"),
            Over::EarnedBudget => {
                return "CoderHelm handed this run back at its budget: it used the tokens it was \
                        given for this work, which is a stop and not a failure. Everything it did \
                        is on its branch and pull request, and what is left is listed there. \
                        Retry starts a new run from there with a new budget."
                    .to_string();
            }
            Over::Tokens => {
                return format!(
                    "CoderHelm stopped this run: across all its rounds, reviews and resumes it used \
                     {:.1} million tokens, the most one run may, and nothing further runs on it until \
                     a person acts. Everything it did is on its branch and pull request. Press Retry \
                     on the run to start it again from there.",
                    l.run_tokens as f64 / 1_000_000.0
                );
            }
            Over::DayTokens => {
                return format!(
                    "CoderHelm stopped this run: it used {:.1} million tokens today, the most one \
                     run may in a day, and nothing further runs on it until a person acts. \
                     Everything it did is on its branch and pull request. Press Retry on the run \
                     to start it again from there.",
                    l.day_tokens as f64 / 1_000_000.0
                );
            }
        };
        format!(
            "CoderHelm ended this run: {what}, and nothing further runs on it. Everything it did \
             is on its branch and draft pull request. Retry starts a new run from there."
        )
    }
}

impl Totals {
    /// Whether this run is over its ceiling.
    pub fn over(&self) -> Option<Over> {
        if self.tokens > self.limits.run_tokens {
            return Some(Over::Tokens);
        }
        if self.day_tokens > self.limits.day_tokens {
            return Some(Over::DayTokens);
        }
        if self.spend_usd > MAX_RUN_SPEND_USD {
            return Some(Over::Spend);
        }
        if self.worked_secs > MAX_RUN_WORKED_SECS {
            return Some(Over::WorkedTime);
        }
        if self.passes > MAX_RUN_PASSES {
            return Some(Over::Passes);
        }
        if self.continuations > MAX_RUN_CONTINUATIONS {
            return Some(Over::Continuations);
        }
        None
    }

    /// Whether the run used the budget it earned. Only the coder's own
    /// steps are held to it: a person's later comment on the pull request
    /// (a feedback or resume round) has its own budget and is never refused
    /// because the first build spent its own.
    pub fn earned_over(&self) -> Option<Over> {
        self.earned_limit
            .is_some_and(|e| e > 0 && self.tokens >= e)
            .then_some(Over::EarnedBudget)
    }

    pub fn from_item(
        item: &std::collections::HashMap<String, AttributeValue>,
        limits: common::run_limits::RunLimits,
    ) -> Self {
        let n = |k: &str| -> f64 {
            item.get(k)
                .and_then(|v| v.as_n().ok())
                .and_then(|n| n.parse().ok())
                .unwrap_or(0.0)
        };
        Self {
            passes: n("ceil_passes") as u32,
            continuations: n("ceil_continuations") as u32,
            worked_secs: n("ceil_worked_secs") as u64,
            spend_usd: n("ceil_spend_usd"),
            tokens: (n("ceil_tokens") as u64).max(n("tokens_in") as u64 + n("tokens_out") as u64),
            day_tokens: if item
                .get("ceil_day")
                .and_then(|v| v.as_s().ok())
                .is_some_and(|d| *d == today())
            {
                n("ceil_day_tokens") as u64
            } else {
                0
            },
            limits,
            earned_limit: item
                .get("earned_tokens")
                .and_then(|v| v.as_n().ok())
                .and_then(|n| n.parse::<f64>().ok())
                .map(|n| n as u64)
                .filter(|n| *n > 0),
        }
    }

    /// Tokens left, never below nothing.
    pub fn tokens_left(&self) -> u64 {
        self.limits
            .run_tokens
            .saturating_sub(self.tokens)
            .min(self.limits.day_tokens.saturating_sub(self.day_tokens))
    }

    /// What is left to spend, never below nothing.
    pub fn spend_left(&self) -> f64 {
        (MAX_RUN_SPEND_USD - self.spend_usd).max(0.0)
    }
}

/// What the one entry point needs from the outside world.
#[allow(async_fn_in_trait)]
pub trait EntryGate {
    /// The run's counts. `None` when they can't be read: the entry fails open,
    /// and the model and sweep layers still hold.
    async fn totals(&self, team_id: &str, run_id: &str) -> Option<Totals>;
    /// Ends a run over its ceiling, once, without running the message.
    async fn end_over(&self, message: &WorkerMessage, over: Over);
}

/// The entry guard: whether this message may run. Comes before any dispatch.
pub async fn admit<G: EntryGate>(gate: &G, message: &WorkerMessage) -> bool {
    let Some((team_id, run_id)) = message.run_ref() else {
        return true;
    };
    let Some(totals) = gate.totals(team_id, run_id).await else {
        return true;
    };
    let ticket_step = matches!(message, WorkerMessage::Ticket(_));
    match totals
        .over()
        .or_else(|| ticket_step.then(|| totals.earned_over()).flatten())
    {
        None => true,
        Some(over) => {
            warn!(
                team_id,
                run_id,
                stop_reason = over.code(),
                ?totals,
                "Run over its ceiling: the message doesn't run"
            );
            gate.end_over(message, over).await;
            false
        }
    }
}

/// The real thing, on the run record.
pub struct DynamoGate<'a> {
    pub state: &'a WorkerState,
}

impl EntryGate for DynamoGate<'_> {
    async fn totals(&self, team_id: &str, run_id: &str) -> Option<Totals> {
        load(self.state, team_id, run_id).await
    }

    async fn end_over(&self, message: &WorkerMessage, over: Over) {
        let Some((team_id, run_id)) = message.run_ref() else {
            return;
        };
        let state = self.state;
        let limits = load_limits(state, team_id).await;
        super::run_guard::record_stop(
            state,
            team_id,
            run_id,
            over.code(),
            &over.reason_with(&limits),
        )
        .await;
        // The token ceiling is a person's to lift: no judge weighs it (a
        // judge call is itself a model call), and nothing wakes the run.
        if matches!(over, Over::Tokens | Over::DayTokens) {
            // The decision is the judge's rule path (`cannot_proceed`:
            // recorded, no model call): going on is impossible, so it holds.
            let reason = over.reason_with(&limits);
            let judged = super::stop_judge::cannot_proceed(
                state,
                team_id,
                &super::stop_judge::run_subject(run_id),
                super::stop_judge::Kind::Stop,
                "run_ceiling",
                &reason,
            )
            .await;
            super::stop_judge::hand_to_person_at_ceiling(state, team_id, run_id, &reason, &judged)
                .await;
            return;
        }
        // Fresh ticket steps have what a draft takes; the rest have their PR.
        if let WorkerMessage::Ticket(msg) = message {
            let checkpoint = super::load_checkpoint(state, team_id, run_id).await;
            super::run_guard::end_if_stopped(
                state,
                msg,
                run_id,
                checkpoint.as_ref().map(|c| c.1.as_str()),
            )
            .await;
        } else {
            super::run_guard::settle_open_pr(state, team_id, run_id).await;
        }
    }
}

/// The run record's fields a `Totals` is read from: every reader of a run's
/// counts (this entry guard and the run guard) asks for all of them, so none
/// reads a day count of nothing.
pub(crate) const TOTALS_FIELDS: &str = "ceil_passes, ceil_continuations, ceil_worked_secs, \
     ceil_spend_usd, ceil_tokens, tokens_in, tokens_out, ceil_day, ceil_day_tokens, earned_tokens";

pub(crate) async fn load(state: &WorkerState, team_id: &str, run_id: &str) -> Option<Totals> {
    match state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .projection_expression(TOTALS_FIELDS)
        .send()
        .await
    {
        Ok(out) => match out.item() {
            Some(item) => Some(Totals::from_item(item, load_limits(state, team_id).await)),
            None => None,
        },
        Err(e) => {
            warn!(run_id, error = %e, "Run ceiling: could not read the run");
            None
        }
    }
}

/// The date the day's token count is kept under.
fn today() -> String {
    chrono::Utc::now().format("%Y-%m-%d").to_string()
}

/// The team's limits for its runs: the defaults, or what its settings
/// item says. A read that fails keeps the defaults.
pub(crate) async fn load_limits(
    state: &WorkerState,
    team_id: &str,
) -> common::run_limits::RunLimits {
    match state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", attr_s(team_id))
        .key("sk", attr_s(common::token_limits::SETTINGS_SK))
        .send()
        .await
    {
        Ok(out) => common::run_limits::RunLimits::from_item(out.item()),
        Err(e) => {
            warn!(team_id, error = %e, "Run ceiling: could not read the team's run limits");
            common::run_limits::RunLimits::default()
        }
    }
}

/// Runs a message with its model calls metered against what the run has left,
/// and adds its time to the run's. A run with no record yet (a fresh ticket) has
/// its whole allowance.
pub async fn worked<F: std::future::Future>(
    state: &WorkerState,
    message: &WorkerMessage,
    fut: F,
) -> F::Output {
    let run = message
        .run_ref()
        .map(|(t, r)| (t.to_string(), r.to_string()));
    let loaded = match &run {
        Some((t, r)) => load(state, t, r).await,
        None => None,
    };
    let limits = loaded.as_ref().map(|t| t.limits).unwrap_or_default();
    // Only the coder's own steps are held to the run's earned budget.
    let earned = loaded
        .as_ref()
        .filter(|_| matches!(message, WorkerMessage::Ticket(_)))
        .and_then(|t| t.earned_limit.map(|e| (e, t.tokens)));
    let (left, tokens_left) = loaded.map_or((MAX_RUN_SPEND_USD, MAX_RUN_TOKENS), |t| {
        (t.spend_left(), t.tokens_left())
    });
    let id = ulid::Ulid::new().to_string();
    let started = now_epoch();
    if let Some((t, r)) = &run {
        mark_entered(state, t, r, &id, started).await;
    }
    let mut allowance = RunAllowance::new(left).with_tokens_left(tokens_left);
    // Every model call of the message is added to its run's record by the
    // call's own write, so the record holds every call: the steps that ended,
    // the ones cut off, and a run that had ended already.
    if let Some((_, r)) = message.usage_run_ref() {
        allowance = allowance.for_run(r);
    }
    let allowance = Arc::new(allowance);
    let team = team_of(message);
    // The coding work of a run reads the messages people send it while it
    // works (`common::steer`): its tool loops look before each turn.
    let watch = team
        .as_deref()
        .filter(|_| {
            matches!(
                message,
                WorkerMessage::Ticket(_) | WorkerMessage::Feedback(_) | WorkerMessage::Resume(_)
            )
        })
        .map(|t| {
            Arc::new(common::steer::Watch::new(Arc::new(
                common::steer::RunInbox {
                    dynamo: state.dynamo.clone(),
                    table: state.config.runs_table_name.clone(),
                    team: t.to_string(),
                },
            )))
        });
    // The same work stops when a person takes the run over (`common::hold`).
    let hold = watch.is_some().then(|| {
        Arc::new(common::hold::Watch::new(
            common::hold::Store {
                dynamo: state.dynamo.clone(),
                runs_table: state.config.runs_table_name.clone(),
            },
            team.as_deref().unwrap_or_default(),
        ))
    });
    let fut = async move {
        match hold {
            Some(h) => common::hold::with_watch(h, fut).await,
            None => fut.await,
        }
    };
    let fut = async move {
        match watch {
            Some(w) => common::steer::with_watch(w, fut).await,
            None => fut.await,
        }
    };
    let out = common::usage::with_run_allowance(allowance.clone(), async {
        // The run's earned budget holds the message's calls (a run that has
        // none, or that has not written its record yet, binds it when its
        // strategy is picked: `earned::bind_run_budget`).
        if let Some((limit, used)) = earned {
            super::earned::bind_run_budget(limit, used);
        }
        // The first call refused at the budget is recorded as the run
        // handed back at its budget before its error travels up.
        let signal = common::usage::earned_signal();
        let watcher = async {
            let Some(sig) = signal else {
                return std::future::pending::<()>().await;
            };
            sig.hit.notified().await;
            let run_id = common::usage::current_run();
            if let (Some(team), false) = (team.as_deref(), run_id.is_empty()) {
                Box::pin(super::earned::hand_back_at_budget(state, team, &run_id)).await;
            }
            sig.ack.notify_one();
            std::future::pending::<()>().await
        };
        tokio::select! {
            biased;
            out = fut => out,
            _ = watcher => unreachable!("the watcher never ends"),
        }
    })
    .await;
    if let Some((t, r)) = &run {
        add_tokens(state, t, r, allowance.take_tokens(), &limits).await;
        mark_left(state, t, r, &id, started).await;
    }
    out
}

/// The team a message's work is for, when it names one the run belongs to.
fn team_of(message: &WorkerMessage) -> Option<String> {
    match message {
        WorkerMessage::Ticket(t) => Some(t.team_id.clone()),
        other => other.run_ref().map(|(t, _)| t.to_string()),
    }
}

/// Adds the tokens a message used to the run's lifetime count, which only
/// ever grows. Retried: a lost write would let a loop run on.
async fn add_tokens(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    tokens: u64,
    limits: &common::run_limits::RunLimits,
) {
    if tokens == 0 {
        return;
    }
    let day = today();
    for _ in 0..3 {
        // Today's count adds while the record holds today.
        let same_day = state
            .dynamo
            .update_item()
            .table_name(&state.config.runs_table_name)
            .key("team_id", attr_s(team_id))
            .key("run_id", attr_s(run_id))
            .update_expression(
                "SET ceil_limit_run = :lr, ceil_limit_day = :ld ADD ceil_tokens :n, ceil_day_tokens :n",
            )
            .expression_attribute_values(":lr", attr_n(limits.run_tokens))
            .expression_attribute_values(":ld", attr_n(limits.day_tokens))
            .condition_expression("attribute_exists(run_id) AND ceil_day = :d")
            .expression_attribute_values(":n", attr_n(tokens))
            .expression_attribute_values(":d", attr_s(&day))
            .send()
            .await;
        let sent = match same_day {
            Err(e) if common::run_fail::is_condition_failed(&e) => {
                // A new day: the count starts again from this step.
                state
                    .dynamo
                    .update_item()
                    .table_name(&state.config.runs_table_name)
                    .key("team_id", attr_s(team_id))
                    .key("run_id", attr_s(run_id))
                    .update_expression(
                        "SET ceil_day = :d, ceil_day_tokens = :n, ceil_limit_run = :lr, \
                         ceil_limit_day = :ld ADD ceil_tokens :n",
                    )
                    .expression_attribute_values(":lr", attr_n(limits.run_tokens))
                    .expression_attribute_values(":ld", attr_n(limits.day_tokens))
                    .condition_expression("attribute_exists(run_id)")
                    .expression_attribute_values(":n", attr_n(tokens))
                    .expression_attribute_values(":d", attr_s(&day))
                    .send()
                    .await
            }
            other => other,
        };
        match sent {
            Ok(_) => return,
            Err(e) if common::run_fail::is_condition_failed(&e) => return,
            Err(e) => warn!(run_id, error = %e, "Run ceiling: could not add the step's tokens"),
        }
    }
}

fn now_epoch() -> u64 {
    chrono::Utc::now().timestamp().max(0) as u64
}

/// Writes of the clock tried before the step's time is left uncounted (each
/// lost write is another invocation's, which is read again).
const CLOCK_WRITES: u32 = 8;

/// An invocation starts: its marker is set, and any marker of a killed step
/// is charged once.
async fn mark_entered(state: &WorkerState, team_id: &str, run_id: &str, id: &str, now: u64) {
    let killed = update_clock(state, team_id, run_id, |c| {
        let e = c.enter(id, now);
        (e.charged, e.killed)
    })
    .await;
    if let Some((charged, killed)) = killed.filter(|(_, k)| *k > 0) {
        warn!(
            run_id,
            killed,
            charged,
            "Run ceiling: a step of this run was killed and counts for all its time"
        );
    }
}

/// The invocation ends: it adds what of its time nothing else counted.
async fn mark_left(state: &WorkerState, team_id: &str, run_id: &str, id: &str, started: u64) {
    let now = now_epoch();
    update_clock(state, team_id, run_id, |c| (c.leave(id, started, now), 0)).await;
}

/// Reads the run's clock, applies `f` (seconds to add, kills found), and
/// writes it back if nobody wrote in between; read again otherwise. The
/// worked time itself is only ever added to.
async fn update_clock(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
    f: impl Fn(&mut Clock) -> (u64, u32),
) -> Option<(u64, u32)> {
    for _ in 0..CLOCK_WRITES {
        let item = match state
            .dynamo
            .get_item()
            .table_name(&state.config.runs_table_name)
            .key("team_id", attr_s(team_id))
            .key("run_id", attr_s(run_id))
            .projection_expression("run_id, ceil_live, ceil_spans, ceil_ver")
            .consistent_read(true)
            .send()
            .await
        {
            Ok(o) => o.item?,
            Err(e) => {
                warn!(run_id, error = %e, "Run ceiling: could not read the run's clock");
                return None;
            }
        };
        let s = |k: &str| {
            item.get(k)
                .and_then(|v| v.as_s().ok())
                .cloned()
                .unwrap_or_default()
        };
        let ver: u64 = item
            .get("ceil_ver")
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse().ok())
            .unwrap_or(0);
        let mut clock = Clock::from_attrs(&s("ceil_live"), &s("ceil_spans"));
        let (secs, killed) = f(&mut clock);
        let (live, spans) = clock.to_attrs();
        let cond = if ver == 0 {
            "attribute_exists(run_id) AND attribute_not_exists(ceil_ver)"
        } else {
            "attribute_exists(run_id) AND ceil_ver = :v0"
        };
        let mut req = state
            .dynamo
            .update_item()
            .table_name(&state.config.runs_table_name)
            .key("team_id", attr_s(team_id))
            .key("run_id", attr_s(run_id))
            .update_expression(
                "SET ceil_live = :live, ceil_spans = :spans, ceil_ver = :v1 \
                 ADD ceil_worked_secs :s, ceil_killed :k REMOVE ceil_entered_at",
            )
            .condition_expression(cond)
            .expression_attribute_values(":live", attr_s(&live))
            .expression_attribute_values(":spans", attr_s(&spans))
            .expression_attribute_values(":v1", attr_n(ver + 1))
            .expression_attribute_values(":s", attr_n(secs))
            .expression_attribute_values(":k", attr_n(killed));
        if ver > 0 {
            req = req.expression_attribute_values(":v0", attr_n(ver));
        }
        match req.send().await {
            Ok(_) => return Some((secs, killed)),
            Err(e) if common::run_fail::is_condition_failed(&e) => continue,
            Err(e) => {
                warn!(run_id, error = %e, "Run ceiling: could not add the step's time");
                return None;
            }
        }
    }
    warn!(
        run_id,
        "Run ceiling: the run's clock kept changing; this step's time is not added"
    );
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_ceiling_fires_on_its_own() {
        assert_eq!(Totals::default().over(), None);
        let at = Totals {
            passes: MAX_RUN_PASSES,
            continuations: MAX_RUN_CONTINUATIONS,
            worked_secs: MAX_RUN_WORKED_SECS,
            spend_usd: MAX_RUN_SPEND_USD,
            tokens: MAX_RUN_TOKENS,
            ..Default::default()
        };
        assert_eq!(at.over(), None, "at the ceiling is still under it");
        let over = |f: fn(&mut Totals)| {
            let mut t = Totals::default();
            f(&mut t);
            t.over()
        };
        assert_eq!(over(|t| t.passes = MAX_RUN_PASSES + 1), Some(Over::Passes));
        assert_eq!(
            over(|t| t.continuations = MAX_RUN_CONTINUATIONS + 1),
            Some(Over::Continuations)
        );
        assert_eq!(
            over(|t| t.worked_secs = MAX_RUN_WORKED_SECS + 1),
            Some(Over::WorkedTime)
        );
        assert_eq!(
            over(|t| t.spend_usd = MAX_RUN_SPEND_USD + 0.01),
            Some(Over::Spend)
        );
    }

    /// A run whose rounds, resumes and self-heals keep taking a fresh budget
    /// of tokens: every message adds to the same lifetime count, and once it
    /// is past the ceiling the next message is refused and the model calls
    /// inside a message stop, whatever sent it.
    #[tokio::test]
    async fn rounds_that_each_start_fresh_still_share_one_token_ceiling() {
        let (meter, _calls) = common::usage::UsageMeter::memory("team");
        let round_tokens = 700_000u64;
        let mut lifetime = Totals::default();
        let mut rounds = 0u32;
        loop {
            if lifetime.over().is_some() {
                break;
            }
            // One message: its own allowance from what the run has left.
            let allowance = Arc::new(
                RunAllowance::new(MAX_RUN_SPEND_USD).with_tokens_left(lifetime.tokens_left()),
            );
            let used = common::usage::with_run_allowance(allowance.clone(), async {
                let mut used = 0;
                // The calls of one round, each asking before it goes.
                for _ in 0..10 {
                    if meter.admit().await.is_err() {
                        break;
                    }
                    common::usage::note_run_tokens(round_tokens / 10);
                    used += round_tokens / 10;
                }
                used
            })
            .await;
            assert_eq!(allowance.take_tokens(), used);
            lifetime.tokens += used;
            rounds += 1;
            assert!(rounds < 20, "the loop never stopped");
        }
        assert_eq!(lifetime.over(), Some(Over::Tokens));
        assert!(rounds <= (MAX_RUN_TOKENS / round_tokens) as u32 + 1);
        assert!(lifetime.tokens <= MAX_RUN_TOKENS + round_tokens / 10);
        // Past the ceiling nothing starts: no tokens left for a new message.
        assert_eq!(lifetime.tokens_left(), 0);
        let allowance = Arc::new(RunAllowance::new(10.0).with_tokens_left(lifetime.tokens_left()));
        let refused =
            common::usage::with_run_allowance(allowance, async { meter.admit().await.is_err() })
                .await;
        assert!(refused);
    }

    /// A run that spends a lot in a day stops within the day, long before its
    /// life total is near, and a new day starts its count again.
    #[test]
    fn a_run_that_spends_fast_stops_within_the_day() {
        let t = Totals {
            tokens: 2_100_000,
            day_tokens: 2_100_000,
            ..Default::default()
        };
        assert_eq!(t.over(), Some(Over::DayTokens));
        assert!(Over::DayTokens.reason().contains("today"));
        // The same run the next day: the day's count is not today's.
        let item = std::collections::HashMap::from([
            (
                "ceil_day".to_string(),
                AttributeValue::S("2020-01-01".into()),
            ),
            (
                "ceil_day_tokens".to_string(),
                AttributeValue::N("9000000".into()),
            ),
            (
                "ceil_tokens".to_string(),
                AttributeValue::N("2100000".into()),
            ),
        ]);
        assert_eq!(
            Totals::from_item(&item, common::run_limits::RunLimits::default()).over(),
            None
        );
        // A team's own limit holds the tokens left to it.
        let t = Totals {
            tokens: 900_000,
            limits: common::run_limits::RunLimits {
                run_tokens: 1_000_000,
                ..Default::default()
            },
            ..Default::default()
        };
        assert_eq!(t.tokens_left(), 100_000);
    }

    #[test]
    fn every_count_a_total_reads_is_asked_for() {
        for f in [
            "ceil_passes",
            "ceil_continuations",
            "ceil_worked_secs",
            "ceil_spend_usd",
            "ceil_tokens",
            "tokens_in",
            "tokens_out",
            "ceil_day",
            "ceil_day_tokens",
        ] {
            assert!(TOTALS_FIELDS.contains(f), "{f}");
        }
    }

    #[test]
    fn a_teams_own_limits_decide_when_a_run_is_over() {
        let today = today();
        let item = std::collections::HashMap::from([
            ("ceil_day".to_string(), AttributeValue::S(today)),
            (
                "ceil_day_tokens".to_string(),
                AttributeValue::N("600000".into()),
            ),
            (
                "ceil_tokens".to_string(),
                AttributeValue::N("700000".into()),
            ),
        ]);
        let team = common::run_limits::RunLimits {
            run_tokens: 5_000_000,
            day_tokens: 500_000,
            ..Default::default()
        };
        // Over the team's day limit, under the default's.
        assert_eq!(Totals::from_item(&item, team).over(), Some(Over::DayTokens));
        assert_eq!(
            Totals::from_item(&item, common::run_limits::RunLimits::default()).over(),
            None
        );
        // A lower run limit ends it on the run's own count.
        let low = common::run_limits::RunLimits {
            run_tokens: 650_000,
            day_tokens: 9_000_000,
            ..Default::default()
        };
        assert_eq!(Totals::from_item(&item, low).over(), Some(Over::Tokens));
    }

    #[test]
    fn the_token_stop_waits_on_a_person_in_plain_words() {
        let why = Over::Tokens.reason();
        assert!(why.contains("Press Retry"), "{why}");
        assert!(why.contains("until a person acts"), "{why}");
        assert_eq!(Over::Tokens.code(), "ceiling_tokens");
        let t = Totals {
            tokens: MAX_RUN_TOKENS + 1,
            ..Default::default()
        };
        assert_eq!(t.over(), Some(Over::Tokens));
    }

    #[test]
    fn the_record_usage_counts_when_the_message_counter_was_lost() {
        let item = std::collections::HashMap::from([
            ("tokens_in".to_string(), AttributeValue::N("3900000".into())),
            ("tokens_out".to_string(), AttributeValue::N("200000".into())),
        ]);
        assert_eq!(
            Totals::from_item(&item, common::run_limits::RunLimits::default()).over(),
            Some(Over::Tokens)
        );
    }

    /// The numbers are big enough for what the existing caps allow, and the
    /// no-progress guard always speaks first in a loop.
    #[test]
    fn the_ceiling_clears_the_largest_real_work_and_sits_above_the_guard() {
        use super::super::run_guard as g;
        const { assert!(MAX_RUN_PASSES >= 3 * super::super::steps::MAX_RUN_STEPS) };
        const { assert!(MAX_RUN_WORKED_SECS >= 50 * 900) };
        const { assert!(MAX_RUN_PASSES > g::MAX_TRANSITIONS_WITHOUT_PROGRESS) };
        const { assert!(MAX_RUN_CONTINUATIONS > g::MAX_CONTINUATIONS_WITHOUT_PROGRESS) };
        const { assert!(MAX_RUN_SPEND_USD >= 50.0 * 4.0) };
        const { assert!(MAX_RUN_SPEND_USD > g::MAX_SPEND_WITHOUT_PROGRESS_USD) };
    }

    #[test]
    fn the_sweep_reads_the_same_numbers_and_the_same_names() {
        let src = include_str!("../../../../lambda/stuck-run-cleanup/handler.py");
        assert!(src.contains(&format!("MAX_RUN_PASSES = {MAX_RUN_PASSES}\n")));
        assert!(src.contains(&format!(
            "MAX_RUN_CONTINUATIONS = {MAX_RUN_CONTINUATIONS}\n"
        )));
        assert!(src.contains(&format!("MAX_RUN_WORKED_SECS = {MAX_RUN_WORKED_SECS}\n")));
        assert!(src.contains(&format!("MAX_RUN_SPEND_USD = {MAX_RUN_SPEND_USD:.1}\n")));
        assert!(src.contains(&format!("MAX_RUN_TOKENS = {MAX_RUN_TOKENS}\n")));
        for name in [
            "ceil_passes",
            "ceil_continuations",
            "ceil_worked_secs",
            "ceil_spend_usd",
            "ceil_tokens",
            "guard_open",
            "loop_stop_reason",
            "loop_stop_detail",
        ] {
            assert!(src.contains(name), "{name}");
        }
        for over in [
            Over::Passes,
            Over::Continuations,
            Over::WorkedTime,
            Over::Spend,
            Over::Tokens,
            Over::DayTokens,
        ] {
            assert!(src.contains(over.code()), "{}", over.code());
        }
    }

    #[test]
    fn the_reason_says_what_to_do() {
        let why = Over::Spend.reason();
        assert!(why.contains("$200"), "{why}");
        assert!(why.contains("Retry starts a new run"), "{why}");
    }
}
