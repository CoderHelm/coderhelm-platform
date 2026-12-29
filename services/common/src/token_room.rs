//! A run the team's monthly token limit refuses is paused, never stopped.
//!
//! A model call refused by the limit ("Monthly new tokens limit reached
//! (85.2M of 85M) ...") was read by the error classifier as an error nobody
//! knew, so the run stopped as "met an error it doesn't know how to repair
//! ... then press Retry" and waited on a person for hours after the month
//! had turned. The classifier only knew the older wording ("limit
//! exceeded"); the refusal every model call now gives says "limit reached".
//!
//! Now the limit is a typed state, read in one place ([`refusal`]):
//!
//! - [`PauseKind::TokenLimit`]: a run whose model call the limit refused.
//!   It keeps its plan, branch and finished steps; its continuation (the
//!   same run, from its checkpoint) is kept on the record and sent when the
//!   month turns or an admin raises the limit.
//! - [`PauseKind::TokenRoom`]: a new run that would not fit in what is left
//!   of the month's limit, by what runs of its kind took lately
//!   ([`estimate`]). It waits instead of starting and dying half way.
//!
//! Runs already in progress come first on the room left ([`plan_wakes`]):
//! a half-finished run is woken before a queued new one, and a new run only
//! takes room the runs in progress don't need ([`start_room`]).
//!
//! A pause is said in one line ([`Pause::line`]) with the time it resumes
//! by itself (the run page shows that time in the viewer's own zone), never
//! as a person's to-do.

use chrono::{DateTime, Datelike, Duration, TimeZone, Utc};
use serde::{Deserialize, Serialize};

use crate::token_limits::{short_tokens, LimitKind, TokenLimits};
use crate::usage::UsageTotals;

/// The wake reason when an admin resumed the daily limit that held a run.
pub const ADMIN_RESUMED: &str = "an admin resumed it";
/// The wake reason when the UTC day turned and a daily limit started again.
pub const DAY_RESET: &str = "the day turned and its daily limit started again";

/// The note a resumed run's page reads: who resumed it. A run an admin
/// resumed once read "Resumed by itself".
pub fn resumed_note(what: &str) -> String {
    const GOES_ON: &str = "the run goes on from its checkpoint";
    match what {
        ADMIN_RESUMED => format!("An admin resumed it: {GOES_ON}"),
        DAY_RESET => format!("Resumed when the daily limit reset: {GOES_ON}"),
        _ => format!("Resumed by itself when {what}: {GOES_ON}"),
    }
}

/// Where an admin raises the limit (the dashboard's page).
pub const SETTINGS_PATH: &str = "/settings/budget";

/// Where a billing manager moves the team to Team.
pub const BILLING_PATH: &str = "/settings/billing";

/// Where an admin connects the team's model provider.
pub const MODELS_PATH: &str = "/settings/models";

/// How long a run waits when the model provider stayed busy past the
/// call's own retries.
pub const PROVIDER_BUSY_MINS: i64 = 15;
/// How many times one run resumes from a provider wait (refused or busy)
/// before the next refusal fails it with the provider's words.
pub const PROVIDER_RESUMES_MAX: u32 = 3;
/// The run's count of those resumes (a number on the run item).
pub const FIELD_PROVIDER_RESUMES: &str = "provider_resumes";

/// The longest provider message a pause keeps (one line).
pub const PROVIDER_MESSAGE_CHARS: usize = 200;

/// A Free plan limit's names in a [`PauseKind::PlanLimit`] pause.
pub const PLAN_RUNS: &str = "runs";
pub const PLAN_BUILD_MINUTES: &str = "build minutes";

/// Run attribute: when the token wake last claimed the run (RFC 3339), so
/// two sweeps never send its continuation twice.
pub const FIELD_WOKEN_AT: &str = "token_woken_at";

/// A claim older than this is taken again (the send it guarded failed).
pub const CLAIM_STALE_MINS: i64 = 10;

/// Finished runs of one kind read for an estimate, newest first.
pub const ESTIMATE_RUNS: usize = 20;
/// Fewer finished runs of the kind than this: every kind's runs are read.
pub const MIN_SAME_KIND: usize = 3;

/// What a paused run waits on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PauseKind {
    /// A model call was refused: this month's limit is used up.
    TokenLimit,
    /// A new run waits: what is left is less than a run like it takes.
    TokenRoom,
    /// A model call was refused by a daily limit (the feature's, the
    /// team's, or the feature turned off): it goes on at 00:00 UTC, or as
    /// soon as an admin resumes it or changes the limit.
    DailyLimit,
    /// A new run, or a run's sandbox build, waits on the hosted Free plan's
    /// monthly limit (runs or build minutes): it starts by itself when the
    /// month turns or as soon as the team moves to Team. Only ever written
    /// while billing is enforced (`common::billing::gate`).
    PlanLimit,
    /// A new run waits for the team's model provider: no key is connected.
    /// It starts by itself within a minute of a key being saved. Only ever
    /// written while billing is enforced.
    NoModelKey,
    /// The team's model provider refused its key (revoked, out of credit,
    /// billing): the run goes on by itself once a check call works again
    /// (every 15 minutes, and right away when a key is saved). `limit`
    /// holds the provider's own words, one line. Only ever written while
    /// billing is enforced.
    ProviderRefused,
    /// The team's model provider stayed overloaded or rate limited past the
    /// call's own retries: the run goes on by itself at `resumes_at`. Only
    /// ever written while billing is enforced.
    ProviderBusy,
}

/// A run waiting on the token limit, typed (kept in the run's
/// `waiting_on`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pause {
    pub kind: PauseKind,
    /// The limit's name ("new tokens").
    pub limit: String,
    /// This month's count of that limit, and the limit.
    pub used: u64,
    pub max: u64,
    /// For [`PauseKind::TokenRoom`]: what is left for new runs, and what a
    /// run like this takes.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub room: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub need: u64,
    /// For [`PauseKind::TokenRoom`]: the run had started (it waits before a
    /// costly step, not before its first), so it goes first on the room
    /// left when it is woken.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub in_progress: bool,
    /// When the month turns (RFC 3339, UTC): it resumes by itself then.
    pub resumes_at: String,
    /// The one line ([`Pause::line`]), with the time in UTC.
    #[serde(default)]
    pub line: String,
    /// Where an admin raises the limit.
    #[serde(default)]
    pub settings_path: String,
    /// For [`PauseKind::ProviderRefused`]: the model whose call was
    /// refused, which the check call asks (empty: the primary model).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub model: String,
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

/// A limit refusal read back from its words: the limit's name and the two
/// numbers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    pub limit: String,
    pub used: u64,
    pub max: u64,
}

/// "85.2M", "250K", "1.5K", "900", "1,200": a count as the limit messages
/// write it.
pub fn parse_count(s: &str) -> Option<u64> {
    let s = s.trim().trim_end_matches(['.', ',']).replace(',', "");
    let (num, mult) = match s.chars().last()? {
        'M' | 'm' => (&s[..s.len() - 1], 1_000_000f64),
        'K' | 'k' => (&s[..s.len() - 1], 1_000f64),
        _ => (s.as_str(), 1f64),
    };
    let v: f64 = num.trim().parse().ok()?;
    (v >= 0.0).then(|| (v * mult).round() as u64)
}

/// The refusal in `text`, wherever it sits (a pass error, a run's stored
/// error, the words of a stop that wrapped it). Both wordings are read:
/// every model call's "Monthly {limit} limit reached (85.2M of 85M)"
/// (`token_limits::call_refused_reason`) and the start check's "Monthly
/// {limit} limit exceeded (5 / 4 tokens)".
pub fn refusal(text: &str) -> Option<Refusal> {
    let low = text.to_ascii_lowercase();
    let mut from = 0;
    while let Some(i) = low[from..].find("monthly ") {
        let at = from + i + "monthly ".len();
        from = at;
        let rest = &low[at..];
        let Some((limit, after)) = [" limit reached (", " limit exceeded ("]
            .iter()
            .find_map(|m| rest.find(m).map(|j| (&rest[..j], &rest[j + m.len()..])))
        else {
            continue;
        };
        if limit.is_empty() || limit.len() > 40 || limit.contains('.') {
            continue;
        }
        let Some(close) = after.find(')') else {
            continue;
        };
        // The original case for the numbers ("85.2M").
        let start = text.len() - after.len();
        let inside = &text[start..start + close];
        let Some((a, b)) = inside
            .split_once(" of ")
            .or_else(|| inside.split_once(" / "))
        else {
            continue;
        };
        let b = b.split_whitespace().next().unwrap_or("");
        if let (Some(used), Some(max)) = (parse_count(a), parse_count(b)) {
            return Some(Refusal {
                limit: limit.trim().to_string(),
                used,
                max,
            });
        }
    }
    None
}

/// 00:00 UTC on the first day of the month after `now`'s: when the month's
/// counters start again.
pub fn month_turn(now: DateTime<Utc>) -> DateTime<Utc> {
    let (y, m) = if now.month() == 12 {
        (now.year() + 1, 1)
    } else {
        (now.year(), now.month() + 1)
    };
    Utc.with_ymd_and_hms(y, m, 1, 0, 0, 0)
        .single()
        .unwrap_or(now + Duration::days(31))
}

/// 00:00 UTC on the day after `now`'s: when the daily limits start again.
pub fn day_turn(now: DateTime<Utc>) -> DateTime<Utc> {
    (now.date_naive() + Duration::days(1))
        .and_hms_opt(0, 0, 0)
        .map(|t| t.and_utc())
        .unwrap_or(now + Duration::days(1))
}

/// 00:00 UTC on the first day of `now`'s month.
pub fn month_start(now: DateTime<Utc>) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(now.year(), now.month(), 1, 0, 0, 0)
        .single()
        .unwrap_or(now)
}

/// "Dec 1, 00:00 UTC".
pub fn utc_label(t: DateTime<Utc>) -> String {
    t.format("%b %-d, %H:%M UTC").to_string()
}

/// `s` as a sentence: ends with a full stop unless it already ends one.
fn end_sentence(s: &str) -> String {
    let s = s.trim();
    if s.is_empty() {
        "it didn't say why.".to_string()
    } else if s.ends_with(['.', '!', '?']) {
        s.to_string()
    } else {
        format!("{s}.")
    }
}

/// "this month's token limit" (the new tokens limit, or the old single
/// one), else "this month's cache read tokens limit".
fn limit_phrase(limit: &str) -> String {
    match limit.trim() {
        "" | "new tokens" | "token" => "this month's token limit".to_string(),
        other => format!("this month's {other} limit"),
    }
}

impl Pause {
    /// The pause for a refused model call at `now`.
    pub fn limit_reached(r: &Refusal, now: DateTime<Utc>) -> Pause {
        Pause {
            kind: PauseKind::TokenLimit,
            limit: r.limit.clone(),
            used: r.used,
            max: r.max,
            room: 0,
            need: 0,
            in_progress: false,
            resumes_at: month_turn(now).to_rfc3339(),
            line: String::new(),
            settings_path: SETTINGS_PATH.to_string(),
            model: String::new(),
        }
        .with_line()
    }

    /// The pause for a call a daily limit refused at `now` (its words read
    /// back by `token_watch::read_refusal`): `limit` names who the limit
    /// holds, `max` is the limit in cents when the words said it, 1 when
    /// they did not, and 0 for a feature turned off.
    pub fn day_limit_reached(r: &crate::token_watch::DayRefusal, now: DateTime<Utc>) -> Pause {
        Pause {
            kind: PauseKind::DailyLimit,
            limit: r.who.clone(),
            used: 0,
            max: if r.off {
                0
            } else {
                r.limit_usd
                    .map_or(1, |n| ((n * 100.0).round() as u64).max(1))
            },
            room: 0,
            need: 0,
            in_progress: false,
            resumes_at: day_turn(now).to_rfc3339(),
            line: String::new(),
            settings_path: SETTINGS_PATH.to_string(),
            model: String::new(),
        }
        .with_line()
    }

    /// The wait of a new run with `room` left for it and `need` to run.
    pub fn no_room(
        limit: &str,
        used: u64,
        max: u64,
        room: u64,
        need: u64,
        now: DateTime<Utc>,
    ) -> Pause {
        Pause {
            kind: PauseKind::TokenRoom,
            limit: limit.to_string(),
            used,
            max,
            room,
            need,
            in_progress: false,
            resumes_at: month_turn(now).to_rfc3339(),
            line: String::new(),
            settings_path: SETTINGS_PATH.to_string(),
            model: String::new(),
        }
        .with_line()
    }

    /// The wait of a run already under way, before a costly step: `room`
    /// left and `need` for the rest of it.
    pub fn no_room_mid_run(
        limit: &str,
        used: u64,
        max: u64,
        room: u64,
        need: u64,
        now: DateTime<Utc>,
    ) -> Pause {
        Pause {
            in_progress: true,
            ..Pause::no_room(limit, used, max, room, need, now)
        }
        .with_line()
    }

    /// The wait of a new run (`limit` [`PLAN_RUNS`]) or of a run's build
    /// ([`PLAN_BUILD_MINUTES`], the run had started) on the Free plan's
    /// monthly limit, `used` of `max`, until the month turns at `resets_at`.
    pub fn plan_limit(limit: &str, used: u64, max: u64, resets_at: &str) -> Pause {
        Pause {
            kind: PauseKind::PlanLimit,
            limit: limit.to_string(),
            used,
            max,
            room: 0,
            need: 0,
            in_progress: limit == PLAN_BUILD_MINUTES,
            resumes_at: resets_at.to_string(),
            line: String::new(),
            settings_path: BILLING_PATH.to_string(),
            model: String::new(),
        }
        .with_line()
    }

    /// The wait of a new run while the team has no model provider.
    pub fn no_model_key() -> Pause {
        Pause {
            kind: PauseKind::NoModelKey,
            limit: "model provider".to_string(),
            used: 0,
            max: 0,
            room: 0,
            need: 0,
            in_progress: false,
            resumes_at: String::new(),
            line: String::new(),
            settings_path: MODELS_PATH.to_string(),
            model: String::new(),
        }
        .with_line()
    }

    /// The wait of a run the team's model provider refused, with what the
    /// provider said (one line).
    pub fn provider_refused(message: &str) -> Pause {
        let one_line = message.split_whitespace().collect::<Vec<_>>().join(" ");
        Pause {
            kind: PauseKind::ProviderRefused,
            limit: crate::truncate_str(&one_line, PROVIDER_MESSAGE_CHARS).to_string(),
            used: 0,
            max: 0,
            room: 0,
            need: 0,
            in_progress: true,
            resumes_at: String::new(),
            line: String::new(),
            settings_path: MODELS_PATH.to_string(),
            model: String::new(),
        }
        .with_line()
    }

    /// The refused pause, naming the model whose call was refused.
    pub fn for_model(mut self, model: &str) -> Pause {
        self.model = model.trim().to_string();
        self
    }

    /// The wait of a run the model provider kept busy, until
    /// [`PROVIDER_BUSY_MINS`] after `now`.
    pub fn provider_busy(now: DateTime<Utc>) -> Pause {
        Pause {
            kind: PauseKind::ProviderBusy,
            limit: "model provider".to_string(),
            used: 0,
            max: 0,
            room: 0,
            need: 0,
            in_progress: true,
            resumes_at: (now + Duration::minutes(PROVIDER_BUSY_MINS)).to_rfc3339(),
            line: String::new(),
            settings_path: MODELS_PATH.to_string(),
            model: String::new(),
        }
        .with_line()
    }

    /// Whether the pause is a hosted plan's or provider's, which the token
    /// limit's wake leaves alone (`common::billing::gate` wakes them).
    pub fn billing_wait(&self) -> bool {
        matches!(
            self.kind,
            PauseKind::PlanLimit
                | PauseKind::NoModelKey
                | PauseKind::ProviderRefused
                | PauseKind::ProviderBusy
        )
    }

    /// Whether the run had started: it goes first when woken.
    pub fn mid_run(&self) -> bool {
        matches!(self.kind, PauseKind::TokenLimit | PauseKind::DailyLimit) || self.in_progress
    }

    fn with_line(mut self) -> Self {
        self.line = self.line();
        self
    }

    /// When it resumes by itself.
    pub fn resumes(&self) -> Option<DateTime<Utc>> {
        DateTime::parse_from_rfc3339(&self.resumes_at)
            .ok()
            .map(|t| t.with_timezone(&Utc))
    }

    /// What the ticket hears while the run waits for the month's limit. `None`
    /// for every other pause.
    pub fn ticket_words(&self) -> Option<String> {
        if self.kind != PauseKind::TokenLimit {
            return None;
        }
        let when = self
            .resumes()
            .map(utc_label)
            .unwrap_or_else(|| "the first of next month".to_string());
        Some(format!(
            "{} is used up. It goes on by itself on {when}, or as soon as an admin raises the \
             limit.",
            limit_phrase(&self.limit)
        ))
    }

    /// The one line the run page, the ticket and the run's record say.
    pub fn line(&self) -> String {
        let when = self
            .resumes()
            .map(utc_label)
            .unwrap_or_else(|| "the first of next month".to_string());
        match self.kind {
            PauseKind::DailyLimit if self.max == 0 => format!(
                "Paused: {} is turned off on the Token limits page. Goes on as soon as an admin \
                 turns it on again.",
                self.limit
            ),
            // The amount is not said here: limits in dollars are shown only
            // on Settings, Budget.
            PauseKind::DailyLimit => format!(
                "Paused: {} reached its daily limit. Resumes by itself on {when} when the day \
                 turns, or as soon as an admin resumes it or raises the limit on Settings, Budget.",
                self.limit
            ),
            PauseKind::TokenLimit => format!(
                "Paused: {} is used up ({} of {}). Resumes by itself on {when} when the month \
                 turns, or as soon as an admin raises the limit.",
                limit_phrase(&self.limit),
                short_tokens(self.used),
                short_tokens(self.max)
            ),
            PauseKind::TokenRoom if self.in_progress => format!(
                "Waiting for token room: {} has {} left and the rest of this run takes about {}. \
                 Goes on by itself on {when} when the month turns, or as soon as an admin raises \
                 the limit.",
                limit_phrase(&self.limit),
                short_tokens(self.room),
                short_tokens(self.need)
            ),
            PauseKind::TokenRoom => format!(
                "Waiting for token room: {} has {} left and a run like this takes about {}. \
                 Starts by itself on {when} when the month turns, or as soon as an admin raises \
                 the limit.",
                limit_phrase(&self.limit),
                short_tokens(self.room),
                short_tokens(self.need)
            ),
            PauseKind::PlanLimit if self.limit == PLAN_BUILD_MINUTES => format!(
                "Waiting: build minutes for this month are used on the Free plan ({} of {}). \
                 Builds resume on {when}, or right away on Team.",
                self.used, self.max
            ),
            PauseKind::PlanLimit => format!(
                "Waiting: Free plan limit reached ({} of {} {} this month). This run starts on \
                 {when}, or as soon as the team moves to Team.",
                self.used, self.max, self.limit
            ),
            PauseKind::NoModelKey => "Waiting: connect your model provider to start. CoderHelm \
                 runs on your own Anthropic API key; this run starts by itself within a minute of \
                 a key being saved."
                .to_string(),
            PauseKind::ProviderRefused => format!(
                "Waiting: your Anthropic account refused CoderHelm's calls: {} This run goes on \
                 by itself from where it stopped when the key works again (checked every 15 \
                 minutes, and right away when a key is saved in Settings, AI models).",
                end_sentence(&self.limit)
            ),
            PauseKind::ProviderBusy => format!(
                "Waiting: Anthropic is overloaded or rate limiting this key. This run goes on by \
                 itself from where it stopped on {when}."
            ),
        }
    }

    /// Whether the month it waited out has turned at `now`.
    pub fn month_turned(&self, now: DateTime<Utc>) -> bool {
        self.resumes().is_some_and(|t| now >= t)
    }
}

/// Whether the run record `item` waits on the token limit: its wait
/// carries a pause, or it waits on the usage limit, or (stopped by an older
/// release) a refused call is in its stored words. Such a run goes on by
/// itself, in place, from its checkpoint (the worker's `token_room`).
pub fn waits_on_limit(
    item: &std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>,
) -> bool {
    let s = |k: &str| {
        item.get(k)
            .and_then(|v| v.as_s().ok())
            .map(|x| x.as_str())
            .unwrap_or("")
    };
    if s("status") != crate::run_status::NEEDS_INPUT {
        return false;
    }
    let wait = crate::run_wait::WaitingOn::of_item(item).unwrap_or_default();
    wait.pause.is_some()
        || wait.handback == crate::handback::HumanOnly::UsageLimit.code()
        || [
            s(crate::run_recovery::FIELD_ERROR_DETAIL),
            s("error_message"),
            wait.detail.as_str(),
        ]
        .iter()
        .any(|t| refusal(t).is_some() || crate::token_watch::read_refusal(t).is_some())
}

// ── What a run takes, and the room left ─────────────────────────────────────

/// One run's record, as the estimate and the room read it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunUse {
    pub run_id: String,
    /// The run's kind: its ticket source (`jira`, `github`, `alert`).
    pub kind: String,
    pub status: String,
    pub updated_at: String,
    /// What the run used so far.
    pub used: UsageTotals,
    /// Paused on the limit mid-run (it is in progress).
    pub paused_mid_run: bool,
}

/// Runs that finished their work: what they used is what a run takes.
const FINISHED: [&str; 5] = [
    "completed",
    "success",
    "merged",
    "no_change",
    "covered_by_pr",
];

impl RunUse {
    /// Working now, or paused half way: it has a claim on the room left.
    pub fn in_progress(&self) -> bool {
        crate::run_status::IN_FLIGHT.contains(&self.status.as_str()) || self.paused_mid_run
    }

    fn finished(&self) -> bool {
        FINISHED.contains(&self.status.as_str()) && self.used.total() > 0
    }
}

fn median(mut v: Vec<u64>) -> u64 {
    if v.is_empty() {
        return 0;
    }
    v.sort_unstable();
    v[v.len() / 2]
}

/// What a run of `kind` takes: each part the median of the newest
/// [`ESTIMATE_RUNS`] finished runs of that kind (every kind's when fewer than
/// [`MIN_SAME_KIND`] of it finished). `None` with no finished run to go by:
/// nothing is held back on a guess.
pub fn estimate(history: &[RunUse], kind: &str) -> Option<UsageTotals> {
    let mut done: Vec<&RunUse> = history.iter().filter(|r| r.finished()).collect();
    done.sort_by(|a, b| b.updated_at.cmp(&a.updated_at));
    let same: Vec<&RunUse> = done.iter().copied().filter(|r| r.kind == kind).collect();
    let pick: Vec<&RunUse> = if same.len() >= MIN_SAME_KIND {
        same
    } else {
        done
    };
    let pick: Vec<&RunUse> = pick.into_iter().take(ESTIMATE_RUNS).collect();
    if pick.is_empty() {
        return None;
    }
    let part = |f: fn(&UsageTotals) -> u64| median(pick.iter().map(|r| f(&r.used)).collect());
    Some(UsageTotals {
        tokens_in_uncached: part(|u| u.tokens_in_uncached),
        cache_read: part(|u| u.cache_read),
        cache_write: part(|u| u.cache_write),
        tokens_out: part(|u| u.tokens_out),
    })
}

fn add(a: UsageTotals, b: UsageTotals) -> UsageTotals {
    UsageTotals {
        tokens_in_uncached: a.tokens_in_uncached + b.tokens_in_uncached,
        cache_read: a.cache_read + b.cache_read,
        cache_write: a.cache_write + b.cache_write,
        tokens_out: a.tokens_out + b.tokens_out,
    }
}

fn less(a: UsageTotals, b: UsageTotals) -> UsageTotals {
    UsageTotals {
        tokens_in_uncached: a.tokens_in_uncached.saturating_sub(b.tokens_in_uncached),
        cache_read: a.cache_read.saturating_sub(b.cache_read),
        cache_write: a.cache_write.saturating_sub(b.cache_write),
        tokens_out: a.tokens_out.saturating_sub(b.tokens_out),
    }
}

/// What the runs in progress still need: for each, what a run of its kind
/// takes less what it used so far. They come first on the room left.
pub fn reserved(history: &[RunUse], except: &[&str]) -> UsageTotals {
    history
        .iter()
        .filter(|r| r.in_progress() && !except.contains(&r.run_id.as_str()))
        .filter_map(|r| estimate(history, &r.kind).map(|e| less(e, r.used)))
        .fold(UsageTotals::default(), add)
}

/// Whether a new run that takes `need` fits in what is left of each set
/// limit after `reserve` (what the runs in progress still need). `None`:
/// it fits; else the wait, for the first limit it doesn't fit.
pub fn start_room(
    limits: &TokenLimits,
    month: &UsageTotals,
    reserve: &UsageTotals,
    need: &UsageTotals,
    now: DateTime<Utc>,
) -> Option<Pause> {
    for u in limits.uses(month) {
        let want = u.kind.used(need);
        if want == 0 {
            continue;
        }
        let room = u.max.saturating_sub(u.used);
        let free = room.saturating_sub(u.kind.used(reserve));
        if want > free {
            return Some(Pause::no_room(
                u.kind.label(),
                u.used,
                u.max,
                free,
                want,
                now,
            ));
        }
    }
    None
}

/// Before a costly step of a run under way that used `spent` so far:
/// the wait when what is left of a set limit is less than what the rest of
/// a run of its kind takes (`need` less `spent`). Runs in progress come
/// first, so nothing is held for the others. `None`: it goes on.
pub fn step_room(
    limits: &TokenLimits,
    month: &UsageTotals,
    need: &UsageTotals,
    spent: &UsageTotals,
    now: DateTime<Utc>,
) -> Option<Pause> {
    let rest = less(*need, *spent);
    for u in limits.uses(month) {
        let want = u.kind.used(&rest);
        if want == 0 {
            continue;
        }
        let room = u.max.saturating_sub(u.used);
        if want > room {
            return Some(Pause::no_room_mid_run(
                u.kind.label(),
                u.used,
                u.max,
                room,
                want,
                now,
            ));
        }
    }
    None
}

/// A run waiting on the limit, as the wake reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Waiting {
    pub run_id: String,
    pub kind: String,
    /// Paused mid-run (its pause is [`PauseKind::TokenLimit`], or an older
    /// stop on the limit with no pause written).
    pub mid_run: bool,
    /// It waits for room ([`PauseKind::TokenRoom`]): it is woken only when
    /// what it needs fits, so it never wakes to wait again.
    pub room_wait: bool,
    /// When it started waiting: the oldest goes first.
    pub since: String,
    pub used: UsageTotals,
}

/// Which waiting runs start now, in order, given the team's limits, the
/// month's counts and `history` (for what runs take and what the runs in
/// progress still need). Nothing while a limit is still reached. Runs
/// paused half way go first, oldest first, each holding what it still
/// needs; then new runs, oldest first. A run waiting for room (half way or
/// new) starts only when what it needs fits in what is left after those
/// holds.
pub fn plan_wakes(
    limits: &TokenLimits,
    month: &UsageTotals,
    history: &[RunUse],
    waiting: &[Waiting],
    max: usize,
) -> Vec<String> {
    if limits.reached(month).is_some() {
        return Vec::new();
    }
    let mut order: Vec<&Waiting> = waiting.iter().collect();
    order.sort_by(|a, b| b.mid_run.cmp(&a.mid_run).then(a.since.cmp(&b.since)));
    // The waiting runs' own needs are added as each is woken.
    let ids: Vec<&str> = waiting.iter().map(|w| w.run_id.as_str()).collect();
    let mut reserve = reserved(history, &ids);
    let mut out = Vec::new();
    for w in order {
        if out.len() >= max {
            break;
        }
        let need = estimate(history, &w.kind).map(|e| less(e, w.used));
        if w.mid_run && !w.room_wait {
            // Refused half way: it goes on, and its need is held.
            reserve = add(reserve, need.unwrap_or_default());
            out.push(w.run_id.clone());
            continue;
        }
        let need = need.unwrap_or_default();
        if start_room(limits, month, &reserve, &need, Utc::now()).is_none() {
            reserve = add(reserve, need);
            out.push(w.run_id.clone());
        }
    }
    out
}

// ── Warnings ────────────────────────────────────────────────────────────────

/// When the limit runs out at this month's pace (`used` since the month
/// started, at `now`), if before the month turns. `None` once it is used
/// up, with nothing used, or when the pace doesn't reach it this month.
pub fn projected_out(used: u64, max: u64, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    if used == 0 || used >= max {
        return None;
    }
    let elapsed = (now - month_start(now)).num_seconds().max(3_600) as f64;
    let per_sec = used as f64 / elapsed;
    let secs = ((max - used) as f64 / per_sec).ceil();
    if !secs.is_finite() || secs > 40.0 * 86_400.0 {
        return None;
    }
    let at = now + Duration::seconds(secs as i64);
    (at < month_turn(now)).then_some(at)
}

/// The warning's line about the pace, for the email and the banner.
pub fn pace_line(used: u64, max: u64, now: DateTime<Utc>) -> String {
    match projected_out(used, max, now) {
        Some(at) => format!(
            "At this month's pace the limit runs out on {}. Runs that reach it pause and go on by \
             themselves when the month turns or an admin raises the limit.",
            utc_label(at)
        ),
        None => "At this month's pace the limit lasts until the month turns. Runs that reach it \
                 pause and go on by themselves when the month turns or an admin raises the limit."
            .to_string(),
    }
}

/// Whether `kind` is one of the set limits a refusal names (the label the
/// refusal carries).
pub fn kind_of_label(limits: &TokenLimits, label: &str) -> Option<LimitKind> {
    limits
        .limits
        .iter()
        .map(|l| l.kind)
        .find(|k| k.label() == label.trim())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::token_limits::Limit;

    #[test]
    fn a_provider_wait_says_what_the_provider_said_and_goes_on_by_itself() {
        let now = DateTime::parse_from_rfc3339("2026-12-12T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let r = Pause::provider_refused("Your credit balance is too low\n to access the API");
        assert_eq!(r.kind, PauseKind::ProviderRefused);
        assert_eq!(r.limit, "Your credit balance is too low to access the API");
        assert!(r.line.contains(
            "your Anthropic account refused CoderHelm's calls: Your credit balance is too low to \
             access the API. This run goes on by itself"
        ), "{}", r.line);
        assert!(r.billing_wait() && r.mid_run() && r.resumes().is_none());
        assert_eq!(r.settings_path, MODELS_PATH);
        let quiet = Pause::provider_refused("  ");
        assert!(
            quiet.line.contains("calls: it didn't say why."),
            "{}",
            quiet.line
        );
        let b = Pause::provider_busy(now);
        assert_eq!(b.kind, PauseKind::ProviderBusy);
        assert_eq!(
            b.resumes(),
            Some(now + Duration::minutes(PROVIDER_BUSY_MINS))
        );
        assert!(b.line.contains("Dec 12, 10:15 UTC"), "{}", b.line);
        assert!(b.billing_wait());
        // Stored and read back, the kind keeps its name.
        let json = serde_json::to_value(&r).unwrap();
        assert_eq!(json["kind"], "provider_refused");
        assert_eq!(serde_json::to_value(&b).unwrap()["kind"], "provider_busy");
    }

    fn at(s: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
    }

    fn new_limit(max: u64) -> TokenLimits {
        TokenLimits {
            limits: vec![Limit {
                kind: LimitKind::NewTokens,
                max,
            }],
            legacy: false,
        }
    }

    fn new_tokens(n: u64) -> UsageTotals {
        UsageTotals {
            tokens_in_uncached: n / 2,
            tokens_out: n - n / 2,
            ..Default::default()
        }
    }

    fn run(id: &str, kind: &str, status: &str, at: &str, used: u64) -> RunUse {
        RunUse {
            run_id: id.into(),
            kind: kind.into(),
            status: status.into(),
            updated_at: at.into(),
            used: new_tokens(used),
            paused_mid_run: false,
        }
    }

    #[test]
    fn both_wordings_of_a_refusal_are_read_wherever_they_sit() {
        let call = crate::token_limits::call_refused_reason(&crate::token_limits::LimitUse {
            kind: LimitKind::NewTokens,
            max: 40_000_000,
            used: 40_300_000,
        });
        assert_eq!(
            refusal(&call),
            Some(Refusal {
                limit: "new tokens".into(),
                used: 40_300_000,
                max: 40_000_000
            })
        );
        // Wrapped by a pass and by the old stop.
        let wrapped = format!(
            "CoderHelm met an error it doesn't know how to repair, and stopped without trying \
             again: Implement failed: {call}"
        );
        assert_eq!(refusal(&wrapped).unwrap().used, 40_300_000);
        assert_eq!(
            refusal(
                "Monthly token limit exceeded (5 / 4 tokens). Increase your limit in Settings."
            ),
            Some(Refusal {
                limit: "token".into(),
                used: 5,
                max: 4
            })
        );
        assert_eq!(
            refusal("Monthly cache read tokens limit exceeded (60 / 50 cache read tokens)."),
            Some(Refusal {
                limit: "cache read tokens".into(),
                used: 60,
                max: 50
            })
        );
        assert_eq!(refusal("A monthly report failed to load."), None);
        assert_eq!(
            refusal("Monthly new tokens limit reached (lots of more)."),
            None
        );
    }

    #[test]
    fn the_month_turns_at_midnight_utc_on_the_first() {
        assert_eq!(
            month_turn(at("2026-11-30T23:59:59Z")),
            at("2026-12-01T00:00:00Z")
        );
        assert_eq!(
            month_turn(at("2026-12-14T08:00:00Z")),
            at("2027-01-01T00:00:00Z")
        );
        assert_eq!(
            month_start(at("2026-11-30T23:59:59Z")),
            at("2026-11-01T00:00:00Z")
        );
    }

    #[test]
    fn a_pause_says_one_line_with_when_it_resumes() {
        let r = Refusal {
            limit: "new tokens".into(),
            used: 40_300_000,
            max: 40_000_000,
        };
        let p = Pause::limit_reached(&r, at("2026-11-30T21:10:00Z"));
        assert_eq!(
            p.line,
            "Paused: this month's token limit is used up (40.3M of 40M). Resumes by itself on \
             Dec 1, 00:00 UTC when the month turns, or as soon as an admin raises the limit."
        );
        assert_eq!(p.resumes_at, "2026-12-01T00:00:00+00:00");
        assert_eq!(p.settings_path, SETTINGS_PATH);
        assert!(!p.month_turned(at("2026-11-30T23:59:00Z")));
        assert!(p.month_turned(at("2026-12-01T00:00:30Z")));
        assert_eq!(crate::rendered::person_text(&p.line), None, "{}", p.line);
        assert!(!p.line.to_lowercase().contains("retry"));

        let q = Pause::no_room(
            "new tokens",
            38_000_000,
            40_000_000,
            1_200_000,
            3_400_000,
            at("2026-11-20T10:00:00Z"),
        );
        assert!(q.line.starts_with("Waiting for token room: this month's token limit has 1.2M left and a run like this takes about 3.4M."), "{}", q.line);
        assert_eq!(crate::rendered::person_text(&q.line), None, "{}", q.line);
        let back: Pause = serde_json::from_str(&serde_json::to_string(&q).unwrap()).unwrap();
        assert_eq!(back, q);
    }

    #[test]
    fn a_run_takes_what_runs_of_its_kind_took_lately() {
        let h = vec![
            run("1", "jira", "completed", "2026-11-01", 2_000_000),
            run("2", "jira", "completed", "2026-11-02", 3_000_000),
            run("3", "jira", "merged", "2026-11-03", 4_000_000),
            run("4", "github", "completed", "2026-11-04", 9_000_000),
            run("5", "jira", "failed", "2026-11-05", 50_000_000),
        ];
        assert_eq!(estimate(&h, "jira").unwrap().uncached_total(), 3_000_000);
        // Too few of its kind: every kind's.
        assert_eq!(estimate(&h, "github").unwrap().uncached_total(), 4_000_000);
        assert_eq!(estimate(&[], "jira"), None);
    }

    #[test]
    fn a_new_run_waits_when_the_room_left_is_short() {
        let limits = new_limit(40_000_000);
        let h = vec![
            run("1", "jira", "completed", "2026-11-01", 3_000_000),
            run("2", "jira", "completed", "2026-11-02", 3_000_000),
            run("3", "jira", "completed", "2026-11-03", 3_000_000),
        ];
        let need = estimate(&h, "jira").unwrap();
        let now = at("2026-11-20T10:00:00Z");
        assert!(start_room(
            &limits,
            &new_tokens(30_000_000),
            &UsageTotals::default(),
            &need,
            now
        )
        .is_none());
        let p = start_room(
            &limits,
            &new_tokens(38_000_000),
            &UsageTotals::default(),
            &need,
            now,
        )
        .expect("2M left, 3M needed");
        assert_eq!(p.kind, PauseKind::TokenRoom);
        assert_eq!((p.room, p.need), (2_000_000, 3_000_000));
    }

    #[test]
    fn runs_in_progress_hold_their_room_first() {
        let limits = new_limit(40_000_000);
        let mut h = vec![
            run("1", "jira", "completed", "2026-11-01", 3_000_000),
            run("2", "jira", "completed", "2026-11-02", 3_000_000),
            run("3", "jira", "completed", "2026-11-03", 3_000_000),
            // Half way: it still needs 2M.
            run("live", "jira", "running", "2026-11-20", 1_000_000),
        ];
        let need = estimate(&h, "jira").unwrap();
        let now = at("2026-11-20T10:00:00Z");
        let reserve = reserved(&h, &["new"]);
        assert_eq!(reserve.uncached_total(), 2_000_000);
        // 4M left: enough for the new run alone, not with the live run's 2M.
        let month = new_tokens(36_000_000);
        assert!(start_room(&limits, &month, &UsageTotals::default(), &need, now).is_none());
        assert!(start_room(&limits, &month, &reserve, &need, now).is_some());
        // A run paused half way holds its room the same way.
        h[3].status = "needs_input".into();
        h[3].paused_mid_run = true;
        assert_eq!(reserved(&h, &["new"]).uncached_total(), 2_000_000);
    }

    #[test]
    fn the_wake_starts_runs_paused_half_way_before_new_ones() {
        let limits = new_limit(40_000_000);
        let h = vec![
            run("1", "jira", "completed", "2026-11-01", 3_000_000),
            run("2", "jira", "completed", "2026-11-02", 3_000_000),
            run("3", "jira", "completed", "2026-11-03", 3_000_000),
        ];
        let w = |id: &str, mid: bool, since: &str| Waiting {
            run_id: id.into(),
            kind: "jira".into(),
            mid_run: mid,
            room_wait: !mid,
            since: since.into(),
            used: if mid {
                new_tokens(1_000_000)
            } else {
                UsageTotals::default()
            },
        };
        let waiting = vec![
            w("new-old", false, "2026-11-10"),
            w("half", true, "2026-11-15"),
            w("new-young", false, "2026-11-12"),
        ];
        // Still at the limit: nothing.
        assert!(plan_wakes(&limits, &new_tokens(40_000_000), &h, &waiting, 50).is_empty());
        // 5M left: the half-way run (2M) first, then one new run (3M).
        assert_eq!(
            plan_wakes(&limits, &new_tokens(35_000_000), &h, &waiting, 50),
            vec!["half".to_string(), "new-old".to_string()]
        );
        // A new month: every run.
        assert_eq!(
            plan_wakes(&limits, &UsageTotals::default(), &h, &waiting, 50).len(),
            3
        );
    }

    #[test]
    fn a_run_under_way_waits_before_a_costly_step_it_cant_finish() {
        let limits = new_limit(40_000_000);
        let need = new_tokens(3_000_000);
        let now = at("2026-11-20T10:00:00Z");
        // 1M spent, 2M to go, 1.5M left: it waits before the step.
        let p = step_room(
            &limits,
            &new_tokens(38_500_000),
            &need,
            &new_tokens(1_000_000),
            now,
        )
        .expect("waits");
        assert!(p.in_progress && p.mid_run());
        assert_eq!((p.room, p.need), (1_500_000, 2_000_000));
        assert!(
            p.line.contains("the rest of this run takes about 2M"),
            "{}",
            p.line
        );
        assert_eq!(crate::rendered::person_text(&p.line), None, "{}", p.line);
        // 3M left: it goes on.
        assert!(step_room(
            &limits,
            &new_tokens(37_000_000),
            &need,
            &new_tokens(1_000_000),
            now
        )
        .is_none());
    }

    /// A run that waits for room before building is woken only when the
    /// rest of it fits: it never wakes to wait again.
    #[test]
    fn a_run_waiting_for_room_wakes_only_when_it_fits() {
        let limits = new_limit(40_000_000);
        let h = vec![
            run("1", "jira", "completed", "2026-11-01", 3_000_000),
            run("2", "jira", "completed", "2026-11-02", 3_000_000),
            run("3", "jira", "completed", "2026-11-03", 3_000_000),
        ];
        let waiting = vec![Waiting {
            run_id: "half".into(),
            kind: "jira".into(),
            mid_run: true,
            room_wait: true,
            since: "2026-11-15".into(),
            used: new_tokens(1_000_000),
        }];
        // 1.5M left, 2M to go: it waits.
        assert!(plan_wakes(&limits, &new_tokens(38_500_000), &h, &waiting, 50).is_empty());
        // 2.5M left: it goes on.
        assert_eq!(
            plan_wakes(&limits, &new_tokens(37_500_000), &h, &waiting, 50),
            vec!["half".to_string()]
        );
    }

    #[test]
    fn the_pace_says_when_the_limit_runs_out() {
        // 80% used in 20 days of a 30-day month: out on day 25.
        let now = at("2026-11-21T00:00:00Z");
        let out = projected_out(32_000_000, 40_000_000, now).unwrap();
        assert_eq!(out, at("2026-11-26T00:00:00Z"));
        assert!(pace_line(32_000_000, 40_000_000, now).contains("Nov 26, 00:00 UTC"));
        // A slow month never gets there.
        assert_eq!(projected_out(1_000_000, 40_000_000, now), None);
        assert_eq!(projected_out(40_000_000, 40_000_000, now), None);
    }
}
