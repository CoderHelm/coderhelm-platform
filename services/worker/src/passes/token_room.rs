//! The worker's side of `common::token_room`: runs the team's token limit
//! refused are paused with their checkpoint kept, new runs wait for room,
//! and both go on by themselves.
//!
//! - [`start_room`]: before a new run's first pass, what is left of the
//!   month's limit after the runs in progress is compared with what a run
//!   of its kind takes. When it is short the run waits ("Waiting for token
//!   room") instead of starting and dying half way.
//! - [`pause`]: a run the limit refused (at its start, or mid-run) waits
//!   on the limit with its continuation kept (`recover::keep_resume_message`):
//!   the same run, from its checkpoint, plan and branch.
//! - [`wake_team`]: the limit's wake (`run_wake::wake_limit_waits`, from the
//!   15-minute sweep, the month's turn at 00:00 UTC on the 1st, and a saved
//!   limit) starts the waiting runs in place, runs paused half way first,
//!   new runs while room is left. A run a daily limit paused goes on once
//!   the check before each call lets its feature work again: the day
//!   turned, or an admin resumed it or changed the limit. Runs an older release stopped on the
//!   limit as "an error it doesn't know how to repair" are found by their
//!   stored words ([`is_token_wait`]) and go on the same way.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;
use common::run_wait::WaitingOn;
use common::token_room::{self as tr, Pause, PauseKind, RunUse, Waiting};
use common::usage::UsageTotals;
use tracing::{info, warn};

use super::{add_progress_note, attr_s};
use crate::models::{FeedbackMessage, TicketMessage, TicketSource, TokenUsage, WorkerMessage};
use crate::WorkerState;

type Item = HashMap<String, AttributeValue>;

/// Days of runs read for what a run takes and what the runs in progress
/// still need.
pub const HISTORY_DAYS: i64 = 30;

/// Most waiting runs one wake starts.
pub const MAX_WOKEN: usize = 50;

fn s<'a>(item: &'a Item, k: &str) -> &'a str {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .map(|x| x.as_str())
        .unwrap_or("")
}

fn n(item: &Item, k: &str) -> u64 {
    item.get(k)
        .and_then(|v| v.as_n().ok())
        .and_then(|x| x.parse::<f64>().ok())
        .map(|f| f.max(0.0) as u64)
        .unwrap_or(0)
}

/// The kind a run's estimate is read by: its ticket source.
pub fn kind_of(source: &TicketSource) -> &'static str {
    source.as_str()
}

/// What a run used so far, from its record.
pub fn used_of(item: &Item) -> UsageTotals {
    UsageTotals {
        tokens_in_uncached: n(item, "tokens_in"),
        cache_read: n(item, "cache_read_tokens"),
        cache_write: n(item, "cache_write_tokens"),
        tokens_out: n(item, "tokens_out"),
    }
}

/// The pause a waiting run's record holds, if any.
pub fn pause_of(item: &Item) -> Option<Pause> {
    WaitingOn::of_item(item).and_then(|w| w.pause)
}

/// Whether the run waits on the token limit (`token_room::waits_on_limit`).
/// A wait on the hosted plan or a model key is the plan's (`plan_wake`).
pub fn is_token_wait(item: &Item) -> bool {
    tr::waits_on_limit(item) && !pause_of(item).is_some_and(|p| p.billing_wait())
}

/// Whether the run waits on the token limit now, and then whether it was woken
/// a moment ago (its next step is on its way).
pub(crate) async fn waits(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
) -> Result<Option<bool>, String> {
    let item = run_item(state, team_id, run_id).await?;
    if !is_token_wait(&item) {
        return Ok(None);
    }
    let since = chrono::Utc::now() - chrono::Duration::minutes(tr::CLAIM_STALE_MINS);
    let woken = chrono::DateTime::parse_from_rfc3339(s(&item, tr::FIELD_WOKEN_AT));
    Ok(Some(woken.is_ok_and(|at| at >= since)))
}

/// The run's record as it is now.
pub(crate) async fn run_item(
    state: &WorkerState,
    team_id: &str,
    run_id: &str,
) -> Result<Item, String> {
    let read = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .consistent_read(true)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        .send()
        .await
        .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(&e).to_string())?;
    Ok(read.item.unwrap_or_default())
}

/// The token limit doesn't allow what `msg` asks for on an open pull request
/// (`why`: the refusal, or `None` when the run already waits for the limit).
/// The message is kept on the run, which waits on the limit like any other,
/// and the wake sends it. `begun`: when this step began, for a round that got
/// as far as its work branch: it goes on from there. False when nothing waits
/// here (a pull request that isn't a run's, a run that is over).
pub async fn comment_waits(
    state: &WorkerState,
    msg: &FeedbackMessage,
    why: Option<&str>,
    begun: Option<&str>,
) -> bool {
    if crate::clients::kept::current().is_some() {
        return false;
    }
    let (team_id, run_id) = (msg.team_id.as_str(), msg.run_id.as_str());
    let item = match run_item(state, team_id, run_id).await {
        Ok(item) => item,
        Err(e) => {
            warn!(run_id, error = %e, "The run wasn't read; what was asked for comes again");
            return super::feedback::feedback_again(state, msg, 300).await;
        }
    };
    let status = s(&item, "status");
    let over = common::run_status::OVER.contains(&status);
    if s(&item, "run_id").is_empty() || over || common::run_status::ended_by_person(status) {
        return false;
    }
    let local_round = n(&item, "local_round") as u32;
    let mut kept = msg.clone();
    let round = common::run_round::Round::from_item(&item).filter(|r| {
        r.kind == common::run_round::Kind::Feedback
            && begun.is_some_and(|at| r.started_at.as_str() >= at)
    });
    if let Some(r) = round {
        // Its work so far is on its branch: the next step goes on from it.
        kept.round_attempt = r.attempt.max(1);
        // What it took up from an earlier round is on the record alone, and
        // that step writes over it.
        if super::feedback::took_up(&r.feedback) {
            kept.review_body = r.feedback;
        }
    }
    let again = WorkerMessage::Feedback(kept);
    use super::local_run::fix_route;
    if let Err(e) = fix_route::keep_for_later(state, team_id, run_id, &again).await {
        warn!(run_id, error = %e, "What was asked for wasn't kept; it comes again");
        return super::feedback::feedback_again(state, msg, 300).await;
    }
    use common::run_status::{PENDING, QUEUED, RUNNING};
    if [PENDING, QUEUED, RUNNING].contains(&s(&item, "status")) {
        // A step of the run works: it meets the limit itself, and what was
        // asked for is looked at after it.
        fix_route::look_soon(state, team_id, run_id, local_round).await;
        return true;
    }
    if is_token_wait(&item) {
        // It waits already, and the page says so. The limit may allow it by
        // now: then the run goes on at once. One that was woken since it was
        // read here sent what it had before this was kept.
        wake_team(state, team_id, &[&item]).await;
        fix_route::release_or_later(state, team_id, run_id, local_round).await;
        return true;
    }
    let ticket = TicketMessage {
        team_id: team_id.to_string(),
        installation_id: msg.installation_id,
        source: TicketSource::parse(s(&item, "ticket_source")),
        ticket_id: s(&item, "ticket_id").to_string(),
        title: s(&item, "title").to_string(),
        body: s(&item, "ticket_body").to_string(),
        repo_owner: msg.repo_owner.clone(),
        repo_name: msg.repo_name.clone(),
        issue_number: n(&item, "issue_number"),
        ..Default::default()
    };
    let none = TokenUsage::default();
    let why = why.unwrap_or_default();
    let spent = n(&item, "duration_s");
    if let Err(e) = super::end_at_usage_limit(state, &ticket, run_id, why, &none, spent).await {
        warn!(run_id, error = %e, "The run wasn't set to wait for the token limit");
    }
    // The limit's wake sends what was kept, but only to a run that waits.
    match waits(state, team_id, run_id).await {
        Ok(Some(_)) => fix_route::release_or_later(state, team_id, run_id, local_round).await,
        _ => fix_route::look_soon(state, team_id, run_id, local_round).await,
    }
    true
}

/// One run's record as the estimate reads it.
pub fn run_use(item: &Item) -> RunUse {
    let paused_mid_run = s(item, "status") == common::run_status::NEEDS_INPUT
        && is_token_wait(item)
        && pause_of(item).is_none_or(|p| p.mid_run());
    RunUse {
        run_id: s(item, "run_id").to_string(),
        kind: s(item, "ticket_source").to_string(),
        status: s(item, "status").to_string(),
        updated_at: s(item, "updated_at").to_string(),
        used: used_of(item),
        paused_mid_run,
    }
}

/// A waiting run as the wake reads it.
pub fn waiting_of(item: &Item) -> Waiting {
    let wait = WaitingOn::of_item(item).unwrap_or_default();
    let mid_run = wait.pause.as_ref().is_none_or(Pause::mid_run);
    let room_wait = wait
        .pause
        .as_ref()
        .is_some_and(|p| p.kind == PauseKind::TokenRoom);
    Waiting {
        run_id: s(item, "run_id").to_string(),
        kind: s(item, "ticket_source").to_string(),
        mid_run,
        room_wait,
        since: if wait.since.is_empty() {
            s(item, "updated_at").to_string()
        } else {
            wait.since
        },
        used: used_of(item),
    }
}

/// The team's runs of the last [`HISTORY_DAYS`].
pub async fn history(state: &WorkerState, team_id: &str) -> Vec<RunUse> {
    let since = (chrono::Utc::now() - chrono::Duration::days(HISTORY_DAYS)).to_rfc3339();
    let filter = super::team_runs::Filter {
        expr: "updated_at >= :since",
        names: vec![
            ("#s", "status"),
            ("#wo", common::run_wait::FIELD_WAITING_ON),
        ],
        values: vec![(":since", attr_s(&since))],
        projection: Some(
            "run_id, ticket_source, #s, updated_at, tokens_in, tokens_out, cache_read_tokens, \
             cache_write_tokens, #wo, error_message, error_detail",
        ),
    };
    match super::team_runs::of_team(state, team_id, &filter).await {
        Ok(items) => items.iter().map(run_use).collect(),
        Err(e) => {
            warn!(team_id, error = %e, "Runs not read for the token room; nothing is held back");
            Vec::new()
        }
    }
}

/// The month's counts and the team's limits. `None` when either can't be
/// read: nothing is held back on a failed read.
async fn limits_and_month(
    state: &WorkerState,
    team_id: &str,
) -> Option<(common::token_limits::TokenLimits, UsageTotals)> {
    let limits =
        common::token_limits::load(&state.dynamo, &state.config.settings_table_name, team_id)
            .await
            .ok()?;
    let month = chrono::Utc::now().format("%Y-%m").to_string();
    let totals = common::token_limits::load_month_usage(
        &state.dynamo,
        &state.config.analytics_table_name,
        team_id,
        &month,
    )
    .await
    .ok()?;
    Some((limits, totals))
}

/// Before a new run's first pass: the wait when what is left of the
/// month's limit, after what the runs in progress still need, is less than
/// a run of its kind takes. `None`: it starts.
pub async fn start_room(state: &WorkerState, msg: &TicketMessage, run_id: &str) -> Option<Pause> {
    let (limits, month) = limits_and_month(state, &msg.team_id).await?;
    if limits.is_empty() {
        return None;
    }
    let history = history(state, &msg.team_id).await;
    let need = tr::estimate(&history, kind_of(&msg.source))?;
    let reserve = tr::reserved(&history, &[run_id]);
    tr::start_room(&limits, &month, &reserve, &need, chrono::Utc::now())
}

/// Before a costly step (the implement pass) of a run under way: the wait
/// when what is left of the month's limit is less than the rest of a run of
/// its kind. Pausing here, between steps, keeps the step whole instead of
/// meeting the limit half way through it. `None`: it goes on.
pub async fn step_room(state: &WorkerState, msg: &TicketMessage, run_id: &str) -> Option<Pause> {
    let (limits, month) = limits_and_month(state, &msg.team_id).await?;
    if limits.is_empty() {
        return None;
    }
    let history = history(state, &msg.team_id).await;
    let need = tr::estimate(&history, kind_of(&msg.source))?;
    let spent = history
        .iter()
        .find(|r| r.run_id == run_id)
        .map(|r| r.used)
        .unwrap_or_default();
    tr::step_room(&limits, &month, &need, &spent, chrono::Utc::now())
}

/// Pauses the run on the token limit: its continuation (the same run, from
/// its checkpoint, plan and branch) is kept for the wake, and the run waits
/// with its one line. Nothing is opened as a stopped draft and nobody is
/// asked to do anything.
pub async fn pause(
    state: &WorkerState,
    msg: &TicketMessage,
    run_id: &str,
    needs: &common::run_recovery::NeedsYou,
    usage: &TokenUsage,
    duration: u64,
) {
    // `stop_for_person` keeps the continuation for a pause.
    super::recover::stop_for_person(state, msg, run_id, needs, usage, duration).await;
    info!(
        run_id,
        line = needs.pause.as_ref().map_or("", |p| p.line.as_str()),
        "Run paused on the token limit"
    );
}

/// Starts the waiting run `item` in place: the same run, from its
/// checkpoint (its kept continuation, or one built from its record), after
/// one conditional write claims it so two wakes never send it twice.
pub async fn resume_in_place(state: &WorkerState, item: &Item, what: &str) -> bool {
    let team_id = s(item, "team_id");
    let run_id = s(item, "run_id");
    let Some(resend) = super::recover::resend_for(item) else {
        return false;
    };
    let now = chrono::Utc::now();
    let stale = (now - chrono::Duration::minutes(tr::CLAIM_STALE_MINS)).to_rfc3339();
    let claimed = state
        .dynamo
        .update_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", attr_s(team_id))
        .key("run_id", attr_s(run_id))
        // Its wait is over: how long it was says nothing about its checks.
        .update_expression("SET #w = :now, updated_at = :now")
        .condition_expression(format!(
            "#s = :waiting AND (attribute_not_exists(#w) OR #w < :stale) AND {}",
            common::local_runs::store::NOT_TAKEN
        ))
        .expression_attribute_values(":taken", attr_s(common::local_runs::store::TAKEN))
        .expression_attribute_names("#s", "status")
        .expression_attribute_names("#w", tr::FIELD_WOKEN_AT)
        .expression_attribute_values(":now", attr_s(&now.to_rfc3339()))
        .expression_attribute_values(":stale", attr_s(&stale))
        .expression_attribute_values(":waiting", attr_s(common::run_wake::WAITING))
        .send()
        .await
        .is_ok();
    if !claimed {
        return false;
    }
    let round = n(item, "local_round") as u32;
    let mut delay = 0;
    let body = match resend {
        super::recover::Resend::Ticket(t) => serde_json::to_string(&WorkerMessage::Ticket(*t)).ok(),
        super::recover::Resend::Resume { .. } => {
            // A run with its pull request open goes back to waiting on its
            // checks, where its resume picks it up.
            let _ = state
                .dynamo
                .update_item()
                .table_name(&state.config.runs_table_name)
                .key("team_id", attr_s(team_id))
                .key("run_id", attr_s(run_id))
                .update_expression("SET #s = :a, status_run_id = :sri")
                .condition_expression(format!(
                    "#s = :waiting AND {}",
                    common::local_runs::store::NOT_TAKEN
                ))
                .expression_attribute_values(":taken", attr_s(common::local_runs::store::TAKEN))
                .expression_attribute_names("#s", "status")
                .expression_attribute_values(":a", attr_s(common::run_status::AWAITING_CI))
                .expression_attribute_values(
                    ":sri",
                    common::run_ending::working(common::run_ending::Working::AwaitingCi, run_id)
                        .sri_attr(),
                )
                .expression_attribute_values(":waiting", attr_s(common::run_wake::WAITING))
                .send()
                .await;
            // What people asked for meanwhile goes first, and the look at the
            // checks after it. A parked fix goes before both: the look finds
            // it, and what people asked for comes once it has gone on.
            let fix_first = super::round::a_fix_goes_first(item);
            if !fix_first && something_waits(state, team_id, run_id).await {
                super::local_run::fix_route::release_or_later(state, team_id, run_id, round).await;
                delay = 60;
            }
            Some(
                serde_json::json!({
                    "type": "resume",
                    "team_id": team_id,
                    "run_id": run_id,
                    "installation_id": n(item, "installation_id"),
                })
                .to_string(),
            )
        }
    };
    let Some(body) = body else {
        return false;
    };
    match state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(body)
        .delay_seconds(delay)
        .send()
        .await
    {
        Ok(_) => {
            // What waits while it has no pull request comes after its step.
            if delay == 0 {
                super::local_run::fix_route::release_or_later(state, team_id, run_id, round).await;
            }
            add_progress_note(state, team_id, run_id, &tr::resumed_note(what)).await;
            info!(
                run_id,
                what, "Run waiting on the token limit resumed in place"
            );
            true
        }
        Err(e) => {
            warn!(run_id, error = %e, "Could not send the paused run on; the next wake tries again");
            false
        }
    }
}

/// Whether something people asked for waits on the run. One that can't be
/// read may have it: the look at the checks comes a minute later then.
async fn something_waits(state: &WorkerState, team_id: &str, run_id: &str) -> bool {
    use super::local_run::{fix_route::NEXT_FIELD, land};
    match land::read_text(state, team_id, run_id, NEXT_FIELD).await {
        Ok(text) => !text.is_empty(),
        Err(_) => true,
    }
}

/// The feature a daily limit's pause holds, from the name it gives (the
/// team's limit holds every feature: ticket runs stand for it).
pub fn day_feature(p: &Pause) -> &'static str {
    common::usage::feature::LABELS
        .iter()
        .find(|(_, label)| *label == p.limit)
        .map(|(k, _)| *k)
        .unwrap_or(common::usage::feature::RUN)
}

/// Whether the waiting run `item` was paused by a daily limit.
pub fn day_pause(item: &Item) -> Option<Pause> {
    pause_of(item).filter(|p| p.kind == PauseKind::DailyLimit)
}

/// What woke the team's runs, said on each run's page: `admin` when a
/// person resumed the daily limit that held them today. A run an admin
/// resumed once read "Resumed by itself".
pub fn wake_reason_by(
    waiting: &[&Item],
    now: chrono::DateTime<chrono::Utc>,
    admin: bool,
) -> &'static str {
    if waiting.iter().all(|i| day_pause(i).is_some()) {
        if admin {
            return tr::ADMIN_RESUMED;
        }
        return if waiting
            .iter()
            .filter_map(|i| day_pause(i))
            .any(|p| p.month_turned(now))
        {
            tr::DAY_RESET
        } else {
            "its daily limit allowed its work again"
        };
    }
    let turned = waiting
        .iter()
        .filter_map(|i| pause_of(i))
        .any(|p| p.month_turned(now));
    if turned {
        "the month turned and the token limit started again"
    } else {
        "the token limit allowed runs again"
    }
}

/// Whether a person resumed, today, the daily limit that holds the waiting
/// runs (their feature's, or the team's).
async fn admin_resumed(state: &WorkerState, team_id: &str, waiting: &[&Item]) -> bool {
    let pauses: Vec<Pause> = waiting.iter().filter_map(|i| day_pause(i)).collect();
    if pauses.is_empty() || pauses.len() < waiting.len() {
        return false;
    }
    let today = chrono::Utc::now().format("%Y-%m-%d").to_string();
    let settings = common::token_watch::load_settings(
        &state.dynamo,
        &state.config.settings_table_name,
        team_id,
    )
    .await;
    pauses.iter().any(|p| {
        settings.resumed_on(day_feature(p), &today)
            || settings.resumed_on(common::token_watch::TEAM, &today)
    })
}

/// The team's runs waiting on the token limit that start now
/// ([`tr::plan_wakes`]), each resumed in place. Returns how many started.
pub async fn wake_team(state: &WorkerState, team_id: &str, waiting: &[&Item]) -> usize {
    if waiting.is_empty() {
        return 0;
    }
    let Some((limits, month)) = limits_and_month(state, team_id).await else {
        return 0;
    };
    // Runs a daily limit paused wait until the check before each call lets
    // their feature work again; the month's limit still holds them too.
    let mut held: Vec<&str> = Vec::new();
    for i in waiting {
        if let Some(p) = day_pause(i) {
            let f = day_feature(&p);
            if limits.reached(&month).is_some()
                || common::usage::feature_refusal(team_id, f).await.is_some()
            {
                held.push(s(i, "run_id"));
            }
        }
    }
    let waiting: Vec<&Item> = waiting
        .iter()
        .copied()
        .filter(|i| !held.contains(&s(i, "run_id")))
        .collect();
    if waiting.is_empty() {
        return 0;
    }
    let waiting = waiting.as_slice();
    let history = history(state, team_id).await;
    let reads: Vec<Waiting> = waiting.iter().map(|i| waiting_of(i)).collect();
    let order = tr::plan_wakes(&limits, &month, &history, &reads, MAX_WOKEN);
    let what = wake_reason_by(
        waiting,
        chrono::Utc::now(),
        admin_resumed(state, team_id, waiting).await,
    );
    let mut started = 0;
    for id in order {
        if let Some(item) = waiting.iter().find(|i| s(i, "run_id") == id) {
            if resume_in_place(state, item, what).await {
                started += 1;
            }
        }
    }
    if started > 0 {
        info!(
            team_id,
            started, what, "Runs waiting on the token limit resumed"
        );
    }
    started
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(pairs: &[(&str, &str)]) -> Item {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), attr_s(v)))
            .collect()
    }

    #[test]
    fn a_run_an_older_release_stopped_on_the_limit_is_a_token_wait() {
        let stuck = item(&[
            ("status", "needs_input"),
            (
                "error_message",
                "CoderHelm met an error it doesn't know how to repair, and stopped without trying \
                 again: Monthly new tokens limit reached (40.3M of 40M). New model calls are \
                 stopped until the month turns or an admin raises the limit in Settings, Token \
                 limits.",
            ),
        ]);
        assert!(is_token_wait(&stuck));
        let w = waiting_of(&stuck);
        assert!(w.mid_run, "it was stopped half way");
        // Another wait is not.
        let other = item(&[
            ("status", "needs_input"),
            ("error_message", "Review pull request #4"),
        ]);
        assert!(!is_token_wait(&other));
        // Not waiting any more.
        let done = item(&[
            ("status", "completed"),
            (
                "error_message",
                "Monthly new tokens limit reached (1M of 1M).",
            ),
        ]);
        assert!(!is_token_wait(&done));
    }

    #[test]
    fn a_run_a_daily_limit_paused_waits_for_the_day_and_names_its_feature() {
        let now = chrono::DateTime::parse_from_rfc3339("2026-12-10T15:20:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let why = format!(
            "Implement failed: {}",
            common::token_watch::refusal_text("PR follow-ups", 12.0)
        );
        let needs = common::run_recovery::usage_limit_at(&why, now);
        let p = needs
            .pause
            .clone()
            .expect("a typed pause, never an unknown error");
        assert_eq!(p.kind, PauseKind::DailyLimit);
        assert_eq!(p.resumes_at, "2026-12-11T00:00:00+00:00");
        assert!(
            p.line.contains("PR follow-ups reached its daily limit. ") && !p.line.contains('$'),
            "{}",
            p.line
        );
        assert!(p.line.contains("Dec 11, 00:00 UTC"), "{}", p.line);
        assert_eq!(day_feature(&p), "feedback");
        // The team's limit holds every feature: ticket runs stand for it.
        let team = common::run_recovery::usage_limit_at(
            &common::token_watch::refusal_text("The team's automatic work", 90.0),
            now,
        );
        assert_eq!(day_feature(team.pause.as_ref().unwrap()), "run");
        // The run waits on it, and was under way.
        let wait = WaitingOn {
            action: p.line.clone(),
            handback: "usage_limit".into(),
            pause: Some(p),
            since: "2026-12-10T15:20:00Z".into(),
            ..Default::default()
        };
        let mut i = item(&[("status", "needs_input"), ("run_id", "01D")]);
        i.insert(common::run_wait::FIELD_WAITING_ON.into(), wait.to_attr());
        assert!(is_token_wait(&i));
        assert!(waiting_of(&i).mid_run);
        assert!(day_pause(&i).is_some());
        let tomorrow = now + chrono::Duration::hours(9);
        assert_eq!(
            wake_reason_by(&[&i], tomorrow, false),
            "the day turned and its daily limit started again"
        );
        assert_eq!(
            wake_reason_by(&[&i], now, false),
            "its daily limit allowed its work again"
        );
        // An admin resumed it: the page says who, never "by itself".
        let by_admin = wake_reason_by(&[&i], now, true);
        assert_eq!(
            tr::resumed_note(by_admin),
            "An admin resumed it: the run goes on from its checkpoint"
        );
        assert_eq!(
            tr::resumed_note(wake_reason_by(&[&i], tomorrow, false)),
            "Resumed when the daily limit reset: the run goes on from its checkpoint"
        );
        assert_eq!(
            tr::resumed_note("the month turned and the token limit started again"),
            "Resumed by itself when the month turned and the token limit started again: the run goes on from its checkpoint"
        );
    }

    #[test]
    fn a_pause_on_the_record_says_its_kind() {
        let now = chrono::Utc::now();
        let p = Pause::no_room("new tokens", 38, 40, 1, 3, now);
        let wait = WaitingOn {
            action: p.line.clone(),
            handback: "usage_limit".into(),
            pause: Some(p),
            since: "2026-11-20T10:00:00Z".into(),
            ..Default::default()
        };
        let mut i = item(&[("status", "needs_input"), ("run_id", "01Q")]);
        i.insert(common::run_wait::FIELD_WAITING_ON.into(), wait.to_attr());
        assert!(is_token_wait(&i));
        let w = waiting_of(&i);
        assert!(!w.mid_run, "a new run waiting for room");
        assert_eq!(w.since, "2026-11-20T10:00:00Z");
        assert!(!run_use(&i).paused_mid_run);
    }
}
