//! Nobody unaware of where tokens go: the hourly watch, the per-feature
//! daily ceiling, and what the "Where tokens went" view reads.
//!
//! Every model call adds to the team's day row and to its hour row
//! (`HOUR#2026-12-09T14`, [`crate::usage::hour_period`]), each with
//! per-feature counters. The hour row also keeps the spend of each subject
//! (a run, a pull request) under each feature, so an alert can name who spent.
//!
//! - **The watch** compares each feature's last full hour with the same hour
//!   on past days and its day with the median of the 14 days before, and
//!   says so when either is [`ALARM_FACTOR`] times its usual (and over a
//!   dollar floor). One notice per feature per hour or day.
//! - **The ceiling** is a daily spend per feature: the team's own number, or
//!   [`CEILING_FACTOR`] times the feature's median over its active days of
//!   the last 14 ([`feature_day_median`]), never under
//!   [`CEILING_FLOOR_USD`]. At the ceiling the feature's automatic work
//!   pauses for the rest of the UTC day (`LimitCheck::feature_paused`, asked
//!   before every call) and admins are told. A person resumes it, which
//!   gives it one more day's limit from what it had spent then, never the
//!   rest of the day without one.
//! - **The team's daily limit** (optional, the team's own number) holds the
//!   automatic work of every feature together the same way, and a team can
//!   turn a feature's automatic work off.
//! - Work a person asks for in the moment (chat, the brain, a question to a
//!   team agent) and CoderHelm's own embeddings are never paused.
//!
//! Everything here is pure except the readers and writers at the end.

use std::collections::{BTreeMap, HashMap};

use aws_sdk_dynamodb::types::AttributeValue;
use aws_sdk_dynamodb::Client;

use crate::usage::{feature, hour_period};

type Item = HashMap<String, AttributeValue>;

/// The team's settings item for the watch (settings table, pk = team).
pub const SETTINGS_SK: &str = "SETTINGS#TOKEN_WATCH";

/// An hour's or a day's feature spend this many times its usual is flagged.
pub const ALARM_FACTOR: f64 = 3.0;
/// Under this a feature's day is never flagged (dollars).
pub const DAY_FLOOR_USD: f64 = 10.0;
/// Under this a feature's hour is never flagged (dollars).
pub const HOUR_FLOOR_USD: f64 = 3.0;
/// The default ceiling is this many times the feature's 14 day median.
pub const CEILING_FACTOR: f64 = 4.0;
/// The default ceiling is never under this (dollars a day).
pub const CEILING_FLOOR_USD: f64 = 25.0;
/// Days the baseline looks back.
pub const BASELINE_DAYS: usize = 14;
/// Past same-hour rows needed before they are the hour's baseline; with
/// fewer, a twelfth of the day's median is.
pub const MIN_HOUR_HISTORY: usize = 3;

/// Features whose work is a person's own ask in the moment, or CoderHelm's
/// own cost: a ceiling never pauses these.
const NEVER_PAUSED: [&str; 4] = [
    feature::CHAT,
    feature::BRAIN,
    feature::AGENT_ASK,
    feature::EMBEDDING,
];

/// Whether the ceiling can pause this feature's work.
pub fn pausable(f: &str) -> bool {
    f != feature::OTHER && f != TEAM && !NEVER_PAUSED.contains(&f)
}

/// The key the team's daily limit keeps its pause and resume under (never
/// a feature's name).
pub const TEAM: &str = "_team";

/// Features that are never paused, in the order the Token limits page names
/// them as exempt.
pub fn exempt() -> &'static [&'static str] {
    &NEVER_PAUSED
}

/// The most a daily limit may be set to (dollars).
pub const MAX_LIMIT_USD: f64 = 100_000.0;

/// Every feature a daily limit can hold, in the order the Token limits page
/// lists them: the main automatic work first, then the rest.
pub fn limited_features() -> Vec<&'static str> {
    let first = [
        feature::RUN,
        feature::REVIEW,
        feature::FEEDBACK,
        feature::SECURITY_FIX,
        feature::APP_MAP,
    ];
    let mut out: Vec<&'static str> = first.to_vec();
    for (k, _) in feature::LABELS {
        if pausable(k) && !out.contains(k) {
            out.push(k);
        }
    }
    out
}

/// Spend by feature summed over the work a limit can hold: what the team's
/// daily limit counts.
pub fn automatic_usd(spent: &BTreeMap<String, Spend>) -> f64 {
    spent
        .iter()
        .filter(|(f, _)| pausable(f))
        .map(|(_, s)| s.usd)
        .sum()
}

/// The words a refused call gives when a daily limit holds it. Runs read
/// them back ([`read_refusal`]) to wait instead of failing. People read them
/// too (a run's pause, the App map's hold), so the amount is not said: limits
/// in dollars are shown only on Settings, Budget.
pub fn refusal_text(who: &str, _limit_usd: f64) -> String {
    format!(
        "{who}{HELD} until 00:00 UTC, when it starts again by itself. An admin can resume it or \
         change the limit on Settings, Budget."
    )
}

/// The words after who in [`refusal_text`].
const HELD: &str = " reached its daily limit and its automatic work is paused";

/// The words a refused call gives for a feature a team turned off.
pub fn off_text(who: &str) -> String {
    format!(
        "{who} is turned off: its automatic work doesn't start until an admin turns it on again \
         on the Token limits page."
    )
}

/// What a daily limit's refusal says, read back from its words: who it
/// holds and the limit in dollars (`None` for a feature turned off).
#[derive(Debug, Clone, PartialEq)]
pub struct DayRefusal {
    pub who: String,
    /// The amount, only in the older words that said it.
    pub limit_usd: Option<f64>,
    /// Turned off by an admin, not held by a limit.
    pub off: bool,
}

/// The daily limit's refusal in `text`, wherever it sits (a pass error, a
/// run's stored words).
pub fn read_refusal(text: &str) -> Option<DayRefusal> {
    let who_before = |i: usize| {
        text[..i]
            .rsplit([':', '.', '\n'])
            .next()
            .unwrap_or("")
            .trim()
            .to_string()
    };
    if let Some(i) = text.find(HELD) {
        return Some(DayRefusal {
            who: who_before(i),
            limit_usd: None,
            off: false,
        });
    }
    // The older words, which said the amount.
    const AT: &str = " reached its daily limit ($";
    if let Some(i) = text.find(AT) {
        let who = text[..i]
            .rsplit([':', '.', '\n'])
            .next()
            .unwrap_or("")
            .trim()
            .to_string();
        let rest = &text[i + AT.len()..];
        let n = rest.split(')').next().unwrap_or("").replace(',', "");
        if let Ok(usd) = n.trim().parse::<f64>() {
            return Some(DayRefusal {
                who,
                limit_usd: Some(usd),
                off: false,
            });
        }
    }
    const OFF: &str = " is turned off: its automatic work doesn't start";
    let i = text.find(OFF)?;
    let who = text[..i]
        .rsplit([':', '.', '\n'])
        .next()
        .unwrap_or("")
        .trim()
        .to_string();
    Some(DayRefusal {
        who,
        limit_usd: None,
        off: true,
    })
}

/// The name a limit's holder goes by in its words.
pub fn who(f: &str) -> String {
    if f == TEAM {
        "The team's automatic work".to_string()
    } else {
        feature::label(f)
    }
}

/// The median of `xs` (zeros count), `None` for no values.
pub fn median(xs: &[f64]) -> Option<f64> {
    if xs.is_empty() {
        return None;
    }
    let mut v = xs.to_vec();
    v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let mid = v.len() / 2;
    Some(if v.len() % 2 == 1 {
        v[mid]
    } else {
        (v[mid - 1] + v[mid]) / 2.0
    })
}

/// The ceiling a feature runs under: the team's own, else the default from
/// the feature's 14 day median.
pub fn ceiling_usd(team_set: Option<f64>, day_median: f64) -> f64 {
    match team_set {
        Some(c) if c > 0.0 => c,
        _ => (day_median * CEILING_FACTOR).max(CEILING_FLOOR_USD),
    }
}

/// What an hour of this feature normally costs: the same hour on past days
/// when there are enough of them, else a twelfth of its day's median.
pub fn hour_baseline(same_hour_past: &[f64], day_median: f64) -> f64 {
    if same_hour_past.len() >= MIN_HOUR_HISTORY {
        median(same_hour_past).unwrap_or(0.0)
    } else {
        day_median / 12.0
    }
}

/// Whether `usd` is over `factor` times its `usual`, and over a floor: an
/// hour (floor [`HOUR_FLOOR_USD`]) and a day (floor [`DAY_FLOOR_USD`]) are
/// judged the same way.
fn over_usual(usd: f64, usual: f64, floor: f64) -> bool {
    usd >= floor && usd > usual * ALARM_FACTOR
}

/// Whether an hour's spend is over its usual.
pub fn hour_flagged(hour_usd: f64, baseline: f64) -> bool {
    over_usual(hour_usd, baseline, HOUR_FLOOR_USD)
}

/// Whether a day's spend is over its usual.
pub fn day_flagged(day_usd: f64, day_median: f64) -> bool {
    over_usual(day_usd, day_median, DAY_FLOOR_USD)
}

/// One feature's spend, and who made it.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Spend {
    pub usd: f64,
    pub calls: u64,
    /// New input plus output tokens: what a notice says (dollars are on
    /// Settings, Budget).
    pub tokens: u64,
}

/// A row's per-feature spend.
pub fn by_feature(item: Option<&Item>) -> BTreeMap<String, Spend> {
    let mut out: BTreeMap<String, Spend> = BTreeMap::new();
    let Some(item) = item else { return out };
    for (k, v) in item {
        let Some(rest) = k.strip_prefix("feature#") else {
            continue;
        };
        let Some((f, field)) = rest.split_once('#') else {
            continue;
        };
        let n = v.as_n().ok().and_then(|n| n.parse::<f64>().ok());
        let Some(n) = n else { continue };
        match field {
            "cost_usd" => out.entry(f.to_string()).or_default().usd = n,
            "calls" => out.entry(f.to_string()).or_default().calls = n as u64,
            "tokens_in" | "tokens_out" => {
                out.entry(f.to_string()).or_default().tokens += n.max(0.0) as u64
            }
            _ => {}
        }
    }
    out
}

/// Who spent under one feature on a row: `(subject, usd, calls)`, most
/// first. Subjects are the hour row's `by#<feature>#<subject>#cost_usd`.
pub fn top_subjects(item: Option<&Item>, feature: &str, n: usize) -> Vec<(String, f64, u64)> {
    let Some(item) = item else { return vec![] };
    let prefix = format!("by#{feature}#");
    let mut rows: Vec<(String, f64, u64)> = Vec::new();
    for (k, v) in item {
        let Some(rest) = k.strip_prefix(&prefix) else {
            continue;
        };
        let Some(subject) = rest.strip_suffix("#cost_usd") else {
            continue;
        };
        let usd = v
            .as_n()
            .ok()
            .and_then(|x| x.parse::<f64>().ok())
            .unwrap_or(0.0);
        let calls = item
            .get(&format!("{prefix}{subject}#calls"))
            .and_then(|c| c.as_n().ok())
            .and_then(|c| c.parse::<f64>().ok())
            .unwrap_or(0.0) as u64;
        rows.push((subject.to_string(), usd, calls));
    }
    rows.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
    rows.truncate(n);
    rows
}

/// A subject as people read it: `run_01abc` is a run, `pr_acme_web_7` a pull
/// request.
pub fn subject_label(subject: &str) -> String {
    if let Some(r) = subject.strip_prefix("run_") {
        return format!("run {r}");
    }
    if let Some(rest) = subject.strip_prefix("pr_") {
        return format!("pull request {rest}");
    }
    subject.to_string()
}

// ── What a team set ────────────────────────────────────────────────────────

/// A feature paused by its ceiling, for the UTC day `day`.
#[derive(Debug, Clone, PartialEq)]
pub struct Pause {
    pub day: String,
    pub since: String,
    pub usd: f64,
    pub ceiling: f64,
}

/// A person resumed a feature (or the team, [`TEAM`]) for the UTC day
/// `day`, when it had spent `from_usd`: from there it has one more day's
/// limit. A resume an older release wrote has no amount, and counts from
/// the limit itself.
#[derive(Debug, Clone, PartialEq)]
pub struct Resume {
    pub day: String,
    pub from_usd: Option<f64>,
}

/// The team's watch settings: its own ceilings, the pauses the watch wrote
/// and the resumes a person made.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct WatchSettings {
    pub ceilings: BTreeMap<String, f64>,
    pub paused: BTreeMap<String, Pause>,
    /// Feature (or [`TEAM`]) to the resume a person made.
    pub resumed: BTreeMap<String, Resume>,
    /// The team's own daily limit on every feature's automatic work
    /// together (dollars); none by default.
    pub team_ceiling: Option<f64>,
    /// Features whose automatic work the team turned off.
    pub off: std::collections::BTreeSet<String>,
}

/// What an admin sets on the Token limits page: the team's daily limit, each
/// feature's own, and the features turned off. Written whole.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct DailyLimits {
    pub team_usd: Option<f64>,
    pub features: BTreeMap<String, f64>,
    pub off: std::collections::BTreeSet<String>,
}

impl DailyLimits {
    /// The limits from the page's body: `{team_usd: number | null,
    /// features: [{feature, usd: number | null, off: bool}]}`. `Err` with
    /// the reason in plain words.
    pub fn from_body(body: &serde_json::Value) -> Result<Self, String> {
        let amount = |v: &serde_json::Value, what: &str| -> Result<Option<f64>, String> {
            match v {
                serde_json::Value::Null => Ok(None),
                v => match v.as_f64() {
                    Some(n) if n > 0.0 && n <= MAX_LIMIT_USD && n.is_finite() => {
                        Ok(Some((n * 100.0).round() / 100.0))
                    }
                    _ => Err(format!(
                        "{what}: a daily limit is a number of dollars over 0 and at most {MAX_LIMIT_USD:.0}, or empty for none"
                    )),
                },
            }
        };
        let mut out = DailyLimits {
            team_usd: amount(
                body.get("team_usd").unwrap_or(&serde_json::Value::Null),
                "The team's daily limit",
            )?,
            ..Default::default()
        };
        let Some(rows) = body.get("features").and_then(|f| f.as_array()) else {
            return Err("features: a list of each feature's limit".into());
        };
        let known = limited_features();
        let mut seen = std::collections::BTreeSet::new();
        for r in rows {
            let f = r["feature"].as_str().unwrap_or("");
            if !known.contains(&f) {
                return Err(format!("{f:?} is not a feature a daily limit can hold"));
            }
            if !seen.insert(f) {
                return Err(format!("{f} is given twice"));
            }
            if let Some(n) = amount(
                r.get("usd").unwrap_or(&serde_json::Value::Null),
                &feature::label(f),
            )? {
                out.features.insert(f.to_string(), n);
            }
            match r.get("off") {
                None | Some(serde_json::Value::Null) => {}
                Some(serde_json::Value::Bool(true)) => {
                    out.off.insert(f.to_string());
                }
                Some(serde_json::Value::Bool(false)) => {}
                Some(_) => return Err(format!("{f}: off is true or false")),
            }
        }
        Ok(out)
    }

    /// What changed from `before`, in the audit log's words (empty when
    /// nothing did).
    pub fn changes_from(&self, before: &WatchSettings) -> Vec<String> {
        let money = |n: Option<f64>| match n {
            Some(n) => format!("${n:.2}"),
            None => "the default".to_string(),
        };
        let mut out = Vec::new();
        if self.team_usd != before.team_ceiling {
            out.push(format!(
                "team daily limit {} to {}",
                before
                    .team_ceiling
                    .map_or("none".into(), |n| format!("${n:.2}")),
                self.team_usd.map_or("none".into(), |n| format!("${n:.2}"))
            ));
        }
        for f in limited_features() {
            let (was, now) = (
                before.ceilings.get(f).copied(),
                self.features.get(f).copied(),
            );
            if was != now {
                out.push(format!(
                    "{} {} to {}",
                    feature::label(f),
                    money(was),
                    money(now)
                ));
            }
            match (before.off.contains(f), self.off.contains(f)) {
                (false, true) => out.push(format!("{} turned off", feature::label(f))),
                (true, false) => out.push(format!("{} turned on", feature::label(f))),
                _ => {}
            }
        }
        out
    }
}

impl WatchSettings {
    pub fn from_item(item: Option<&Item>) -> Self {
        let mut s = Self::default();
        let Some(item) = item else { return s };
        if let Some(Ok(m)) = item.get("ceilings").map(|v| v.as_m()) {
            for (k, v) in m {
                if let Some(n) = v.as_n().ok().and_then(|n| n.parse::<f64>().ok()) {
                    s.ceilings.insert(k.clone(), n);
                }
            }
        }
        if let Some(Ok(m)) = item.get("paused").map(|v| v.as_m()) {
            for (k, v) in m {
                let Ok(p) = v.as_m() else { continue };
                let str_of = |f: &str| {
                    p.get(f)
                        .and_then(|x| x.as_s().ok())
                        .cloned()
                        .unwrap_or_default()
                };
                let num_of = |f: &str| {
                    p.get(f)
                        .and_then(|x| x.as_n().ok())
                        .and_then(|n| n.parse::<f64>().ok())
                        .unwrap_or(0.0)
                };
                s.paused.insert(
                    k.clone(),
                    Pause {
                        day: str_of("day"),
                        since: str_of("since"),
                        usd: num_of("usd"),
                        ceiling: num_of("ceiling"),
                    },
                );
            }
        }
        if let Some(Ok(m)) = item.get("resumed").map(|v| v.as_m()) {
            for (k, v) in m {
                let r = match v {
                    AttributeValue::S(d) => Resume {
                        day: d.clone(),
                        from_usd: None,
                    },
                    AttributeValue::M(r) => Resume {
                        day: r
                            .get("day")
                            .and_then(|x| x.as_s().ok())
                            .cloned()
                            .unwrap_or_default(),
                        from_usd: r
                            .get("from_usd")
                            .and_then(|x| x.as_n().ok())
                            .and_then(|n| n.parse::<f64>().ok()),
                    },
                    _ => continue,
                };
                s.resumed.insert(k.clone(), r);
            }
        }
        s.team_ceiling = item
            .get("team_ceiling")
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse::<f64>().ok())
            .filter(|n| *n > 0.0);
        if let Some(Ok(m)) = item.get("off").map(|v| v.as_m()) {
            for (k, v) in m {
                if v.as_bool().is_ok_and(|b| *b) {
                    s.off.insert(k.clone());
                }
            }
        }
        s
    }

    /// Whether a person resumed `f` (or the team) for `today`.
    pub fn resumed_on(&self, f: &str, today: &str) -> bool {
        self.resumed.get(f).is_some_and(|r| r.day == today)
    }

    /// What of `spent` counts against a limit of `limit` today: all of it,
    /// or after a resume today only what was spent since (a resume gives
    /// one more day's limit, never the rest of the day without one).
    pub fn counted(&self, f: &str, today: &str, spent: f64, limit: f64) -> f64 {
        match self.resumed.get(f) {
            Some(r) if r.day == today => (spent - r.from_usd.unwrap_or(limit)).max(0.0),
            _ => spent,
        }
    }

    /// Whether the limit holds `f` today: a pause the watch wrote for today
    /// (and nobody resumed), or what counts reached the limit.
    fn held(&self, f: &str, today: &str, spent: f64, limit: f64) -> bool {
        let paused =
            !self.resumed_on(f, today) && self.paused.get(f).is_some_and(|p| p.day == today);
        paused || self.counted(f, today, spent, limit) >= limit
    }

    /// Why the team's daily limit holds every feature's automatic work on
    /// `today`, with `automatic` spent so far ([`automatic_usd`]), or `None`.
    pub fn team_refusal(&self, today: &str, automatic: f64) -> Option<String> {
        let limit = self.team_ceiling?;
        self.held(TEAM, today, automatic, limit)
            .then(|| refusal_text(&who(TEAM), limit))
    }

    /// Dollars the team's automatic work may still spend today, or `None`
    /// with no team limit set.
    pub fn team_room_usd(&self, today: &str, automatic: f64) -> Option<f64> {
        let limit = self.team_ceiling?;
        if !self.resumed_on(TEAM, today) && self.paused.get(TEAM).is_some_and(|p| p.day == today) {
            return Some(0.0);
        }
        Some((limit - self.counted(TEAM, today, automatic, limit)).max(0.0))
    }

    /// Why `feature` may not make calls on `today`, or `None`. A pause the
    /// watch wrote holds for its own day; a feature whose spend today is at
    /// its ceiling is held at once, before the watch has written anything.
    pub fn refusal(
        &self,
        feature_name: &str,
        today: &str,
        spent_today: f64,
        day_median: f64,
    ) -> Option<String> {
        if !pausable(feature_name) {
            return None;
        }
        if self.off.contains(feature_name) {
            return Some(off_text(&who(feature_name)));
        }
        let ceiling = ceiling_usd(self.ceilings.get(feature_name).copied(), day_median);
        self.held(feature_name, today, spent_today, ceiling)
            .then(|| refusal_text(&who(feature_name), ceiling))
    }

    /// Dollars `feature` may still spend today under its ceiling: what is
    /// left of the ceiling, nothing for a feature the watch paused, and
    /// `None` when no ceiling holds it (never paused, or resumed today).
    pub fn room_usd(
        &self,
        feature: &str,
        today: &str,
        spent_today: f64,
        day_median: f64,
    ) -> Option<f64> {
        if !pausable(feature) {
            return None;
        }
        if self.off.contains(feature) {
            return Some(0.0);
        }
        if !self.resumed_on(feature, today)
            && self.paused.get(feature).is_some_and(|p| p.day == today)
        {
            return Some(0.0);
        }
        let ceiling = ceiling_usd(self.ceilings.get(feature).copied(), day_median);
        Some((ceiling - self.counted(feature, today, spent_today, ceiling)).max(0.0))
    }
}

// ── What the watch finds ───────────────────────────────────────────────────

/// Why a feature is flagged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Why {
    /// The last full hour is over the usual hour.
    Hour,
    /// The day so far is over the usual day.
    Day,
    /// The day's spend reached the feature's ceiling: it is paused.
    Ceiling,
}

/// One flagged feature.
#[derive(Debug, Clone, PartialEq)]
pub struct Flag {
    pub why: Why,
    pub feature: String,
    pub usd: f64,
    /// New input plus output tokens of the same window as `usd`.
    pub tokens: u64,
    pub baseline: f64,
    pub ceiling: f64,
    /// The top spenders of the hour (the last hour's row; for a day, the
    /// hours of the day added up).
    pub top: Vec<(String, f64, u64)>,
}

/// What the watch reads for one team at one moment.
#[derive(Debug, Clone, Default)]
pub struct Inputs {
    /// The last full hour's per-feature spend.
    pub last_hour: BTreeMap<String, Spend>,
    /// Today's per-feature spend so far.
    pub today: BTreeMap<String, Spend>,
    /// Per-feature spend of the 14 days before today (oldest or newest first).
    pub past_days: Vec<BTreeMap<String, Spend>>,
    /// Per-feature spend of the same hour on past days that have an hour row.
    pub past_same_hour: Vec<BTreeMap<String, Spend>>,
    pub settings: WatchSettings,
    /// Who spent in the last full hour, per feature.
    pub hour_top: BTreeMap<String, Vec<(String, f64, u64)>>,
    /// Who spent so far today, per feature.
    pub day_top: BTreeMap<String, Vec<(String, f64, u64)>>,
}

/// The median of one feature's daily spend over the days of the last 14 it
/// was active (spent something): what a working day of it costs. Days it was
/// idle are left out: a team that works three days a week had its ceiling set
/// by its quiet days, the median fell to the floor, and a fix round was paused
/// half way through a working day. No active day: 0 (the floor holds).
pub fn feature_day_median(past_days: &[BTreeMap<String, Spend>], f: &str) -> f64 {
    let xs: Vec<f64> = past_days
        .iter()
        .take(BASELINE_DAYS)
        .map(|d| d.get(f).map(|s| s.usd).unwrap_or(0.0))
        .filter(|usd| *usd > 0.0)
        .collect();
    median(&xs).unwrap_or(0.0)
}

/// Every feature the inputs flag, ceilings first, then the biggest first.
pub fn evaluate(i: &Inputs, day: &str) -> Vec<Flag> {
    let day = day.to_string();
    let mut features: Vec<&String> = i.last_hour.keys().chain(i.today.keys()).collect();
    features.sort();
    features.dedup();
    let mut out = Vec::new();
    for f in features {
        let median_day = feature_day_median(&i.past_days, f);
        let ceiling = ceiling_usd(i.settings.ceilings.get(f).copied(), median_day);
        let today = i.today.get(f).map(|s| s.usd).unwrap_or(0.0);
        let hour = i.last_hour.get(f).map(|s| s.usd).unwrap_or(0.0);
        let today_tokens = i.today.get(f).map(|s| s.tokens).unwrap_or(0);
        let hour_tokens = i.last_hour.get(f).map(|s| s.tokens).unwrap_or(0);
        let same: Vec<f64> = i
            .past_same_hour
            .iter()
            .map(|d| d.get(f).map(|s| s.usd).unwrap_or(0.0))
            .collect();
        let mut push =
            |why, usd, tokens, baseline, top: &BTreeMap<String, Vec<(String, f64, u64)>>| {
                out.push(Flag {
                    why,
                    feature: f.clone(),
                    usd,
                    tokens,
                    baseline,
                    ceiling,
                    top: top.get(f).cloned().unwrap_or_default(),
                })
            };
        let counted = i.settings.counted(f, &day, today, ceiling);
        if pausable(f) && !i.settings.off.contains(f.as_str()) && counted >= ceiling {
            push(Why::Ceiling, today, today_tokens, median_day, &i.day_top);
        } else if day_flagged(today, median_day) {
            push(Why::Day, today, today_tokens, median_day, &i.day_top);
        }
        let base = hour_baseline(&same, median_day);
        if hour_flagged(hour, base) {
            push(Why::Hour, hour, hour_tokens, base, &i.hour_top);
        }
    }
    // The team's own daily limit, on every feature's automatic work together.
    if let Some(limit) = i.settings.team_ceiling {
        let automatic = automatic_usd(&i.today);
        if i.settings.counted(TEAM, &day, automatic, limit) >= limit {
            out.push(Flag {
                why: Why::Ceiling,
                feature: TEAM.to_string(),
                usd: automatic,
                tokens: i
                    .today
                    .iter()
                    .filter(|(f, _)| pausable(f))
                    .map(|(_, s)| s.tokens)
                    .sum(),
                baseline: 0.0,
                ceiling: limit,
                top: Vec::new(),
            });
        }
    }
    out.sort_by(|a, b| {
        (a.why != Why::Ceiling).cmp(&(b.why != Why::Ceiling)).then(
            b.usd
                .partial_cmp(&a.usd)
                .unwrap_or(std::cmp::Ordering::Equal),
        )
    });
    out
}

/// The marker that keeps one notice per feature per hour or day.
pub fn notice_sk(f: &Flag, hour: &str, day: &str) -> String {
    match f.why {
        Why::Hour => format!("TOKEN_WATCH#hour#{}#{hour}", f.feature),
        Why::Day => format!("TOKEN_WATCH#day#{}#{day}", f.feature),
        Why::Ceiling => format!("TOKEN_WATCH#ceiling#{}#{day}", f.feature),
    }
}

/// How many times the usual a window was: "6", "2.5".
fn times(usd: f64, baseline: f64) -> Option<String> {
    (baseline > 0.0 && usd.is_finite()).then(|| {
        let x = usd / baseline;
        if x >= 10.0 {
            format!("{x:.0}")
        } else {
            format!("{x:.1}").trim_end_matches(".0").to_string()
        }
    })
}

/// The words of a notice: the headline (the feature and its tokens) and the
/// detail (against the usual, and who used them). Never dollars: the
/// amounts in dollars are on Settings, Budget, where the notice links.
pub fn notice_text(f: &Flag) -> (String, String) {
    let name = who(&f.feature);
    let used = crate::token_limits::tokens_text(f.tokens);
    let usual = |what: &str| match times(f.usd, f.baseline) {
        Some(x) => format!("about {x} times a usual {what}"),
        None => format!("far more than a usual {what}"),
    };
    let (head, window) = match f.why {
        Why::Hour => (
            format!("{name} used {used} in the last hour"),
            usual("hour"),
        ),
        Why::Day => (
            format!("{name} has used {used} today"),
            format!("{} (14 day median)", usual("day")),
        ),
        Why::Ceiling => (
            format!("{name} reached its daily limit and is paused ({used} today)"),
            "its automatic work waits until 00:00 UTC, or until an admin resumes it or changes the limit on Settings, Budget".into(),
        ),
    };
    let who = if f.top.is_empty() {
        "No run or pull request is named on these calls.".to_string()
    } else {
        let list: Vec<String> = f
            .top
            .iter()
            .map(|(s, _, calls)| format!("{} ({calls} calls)", subject_label(s)))
            .collect();
        format!("Most of it: {}.", list.join("; "))
    };
    (head, format!("{window}. {who}"))
}

// ── Readers and writers ────────────────────────────────────────────────────

async fn get(db: &Client, table: &str, team: &str, period: &str) -> Result<Option<Item>, String> {
    db.get_item()
        .table_name(table)
        .key("team_id", AttributeValue::S(team.to_string()))
        .key("period", AttributeValue::S(period.to_string()))
        .send()
        .await
        .map(|o| o.item)
        .map_err(|e| e.to_string())
}

/// The team's per-feature spend of the day `YYYY-MM-DD`; `Err` when the row
/// could not be read, which is not the same as a day with no spend.
pub async fn try_day(
    db: &Client,
    analytics: &str,
    team: &str,
    day: &str,
) -> Result<BTreeMap<String, Spend>, String> {
    let item = get(db, analytics, team, &format!("DAY#{day}")).await?;
    Ok(by_feature(item.as_ref()))
}

/// The same for a view that shows what it could read.
pub async fn load_day(
    db: &Client,
    analytics: &str,
    team: &str,
    day: &str,
) -> BTreeMap<String, Spend> {
    try_day(db, analytics, team, day).await.unwrap_or_default()
}

/// The team's watch settings.
pub async fn load_settings(db: &Client, settings: &str, team: &str) -> WatchSettings {
    let item = db
        .get_item()
        .table_name(settings)
        .key("pk", AttributeValue::S(team.to_string()))
        .key("sk", AttributeValue::S(SETTINGS_SK.to_string()))
        .send()
        .await
        .ok()
        .and_then(|o| o.item);
    WatchSettings::from_item(item.as_ref())
}

/// Reads one team's inputs at `now`: the last full hour, today, the 14 days
/// before, the same hour on those days, and who spent.
pub async fn load_inputs(
    db: &Client,
    analytics: &str,
    settings_table: &str,
    team: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Option<Inputs> {
    let last = now - chrono::Duration::hours(1);
    let today = now.format("%Y-%m-%d").to_string();
    // A row that could not be read is not a quiet day: nothing is judged
    // from it (the team is looked at again next hour).
    let hour_item = get(db, analytics, team, &hour_period(last)).await.ok()?;
    let mut i = Inputs {
        last_hour: by_feature(hour_item.as_ref()),
        today: try_day(db, analytics, team, &today).await.ok()?,
        settings: load_settings(db, settings_table, team).await,
        ..Default::default()
    };
    for f in i.last_hour.keys() {
        i.hour_top
            .insert(f.clone(), top_subjects(hour_item.as_ref(), f, 3));
    }
    for back in 1..=BASELINE_DAYS as i64 {
        let d = now - chrono::Duration::days(back);
        i.past_days.push(
            try_day(db, analytics, team, &d.format("%Y-%m-%d").to_string())
                .await
                .ok()?,
        );
        let hrow = get(
            db,
            analytics,
            team,
            &hour_period(last - chrono::Duration::days(back)),
        )
        .await
        .ok()
        .flatten();
        if hrow.is_some() {
            i.past_same_hour.push(by_feature(hrow.as_ref()));
        }
    }
    // Who spent today: the day's hours so far added up per subject.
    let mut sums: BTreeMap<String, BTreeMap<String, (f64, u64)>> = BTreeMap::new();
    let hours_so_far = now.format("%H").to_string().parse::<i64>().unwrap_or(0);
    for h in 0..=hours_so_far {
        let at = now - chrono::Duration::hours(h);
        if at.format("%Y-%m-%d").to_string() != today {
            break;
        }
        let Some(row) = get(db, analytics, team, &hour_period(at))
            .await
            .ok()
            .flatten()
        else {
            continue;
        };
        for f in by_feature(Some(&row)).keys() {
            for (s, usd, calls) in top_subjects(Some(&row), f, usize::MAX) {
                let e = sums.entry(f.clone()).or_default().entry(s).or_default();
                e.0 += usd;
                e.1 += calls;
            }
        }
    }
    for (f, m) in sums {
        let mut v: Vec<(String, f64, u64)> = m.into_iter().map(|(s, (u, c))| (s, u, c)).collect();
        v.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
        v.truncate(3);
        i.day_top.insert(f, v);
    }
    Some(i)
}

/// Writes the pause the watch found (once per feature per day).
pub async fn write_pause(
    db: &Client,
    settings_table: &str,
    team: &str,
    f: &Flag,
    day: &str,
    now: &str,
) -> Result<(), String> {
    use AttributeValue as V;
    let pause = V::M(HashMap::from([
        ("day".to_string(), V::S(day.to_string())),
        ("since".to_string(), V::S(now.to_string())),
        ("usd".to_string(), V::N(format!("{:.4}", f.usd))),
        ("ceiling".to_string(), V::N(format!("{:.4}", f.ceiling))),
    ]));
    // Both maps exist before a nested field is set into them.
    db.update_item()
        .table_name(settings_table)
        .key("pk", V::S(team.to_string()))
        .key("sk", V::S(SETTINGS_SK.to_string()))
        .update_expression("SET paused = if_not_exists(paused, :empty)")
        .expression_attribute_values(":empty", V::M(HashMap::new()))
        .send()
        .await
        .map_err(|e| e.to_string())?;
    db.update_item()
        .table_name(settings_table)
        .key("pk", V::S(team.to_string()))
        .key("sk", V::S(SETTINGS_SK.to_string()))
        .update_expression("SET paused.#f = :p")
        .expression_attribute_names("#f", &f.feature)
        .expression_attribute_values(":p", pause)
        .send()
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
}

/// A person resumes a feature (or the team, [`TEAM`]) on the UTC day `day`,
/// when it had spent `from_usd`: it has one more day's limit from there.
pub async fn resume(
    db: &Client,
    settings_table: &str,
    team: &str,
    feature_name: &str,
    day: &str,
    from_usd: f64,
) -> Result<(), String> {
    use AttributeValue as V;
    db.update_item()
        .table_name(settings_table)
        .key("pk", V::S(team.to_string()))
        .key("sk", V::S(SETTINGS_SK.to_string()))
        .update_expression("SET resumed = if_not_exists(resumed, :empty)")
        .expression_attribute_values(":empty", V::M(HashMap::new()))
        .send()
        .await
        .map_err(|e| e.to_string())?;
    db.update_item()
        .table_name(settings_table)
        .key("pk", V::S(team.to_string()))
        .key("sk", V::S(SETTINGS_SK.to_string()))
        .update_expression("SET resumed.#f = :d REMOVE paused.#f")
        .expression_attribute_names("#f", feature_name)
        .expression_attribute_values(
            ":d",
            V::M(HashMap::from([
                ("day".to_string(), V::S(day.to_string())),
                (
                    "from_usd".to_string(),
                    V::N(format!("{:.4}", from_usd.max(0.0))),
                ),
            ])),
        )
        .send()
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
}

/// A person sets (or with `None` clears) a feature's daily ceiling.
pub async fn set_ceiling(
    db: &Client,
    settings_table: &str,
    team: &str,
    feature_name: &str,
    usd: Option<f64>,
) -> Result<(), String> {
    use AttributeValue as V;
    let base = db
        .update_item()
        .table_name(settings_table)
        .key("pk", V::S(team.to_string()))
        .key("sk", V::S(SETTINGS_SK.to_string()));
    match usd {
        Some(n) => {
            db.update_item()
                .table_name(settings_table)
                .key("pk", V::S(team.to_string()))
                .key("sk", V::S(SETTINGS_SK.to_string()))
                .update_expression("SET ceilings = if_not_exists(ceilings, :empty)")
                .expression_attribute_values(":empty", V::M(HashMap::new()))
                .send()
                .await
                .map_err(|e| e.to_string())?;
            base.update_expression("SET ceilings.#f = :n")
                .expression_attribute_names("#f", feature_name)
                .expression_attribute_values(":n", V::N(format!("{n:.2}")))
                .send()
                .await
                .map(|_| ())
                .map_err(|e| e.to_string())
        }
        None => base
            .update_expression("REMOVE ceilings.#f")
            .expression_attribute_names("#f", feature_name)
            .send()
            .await
            .map(|_| ())
            .map_err(|e| e.to_string()),
    }
}

/// Writes what an admin set on the Token limits page, whole: the team's
/// daily limit, each feature's own and the features turned off. Pauses and
/// resumes are kept as they are.
pub async fn save_limits(
    db: &Client,
    settings_table: &str,
    team: &str,
    limits: &DailyLimits,
) -> Result<(), String> {
    use AttributeValue as V;
    let ceilings: HashMap<String, V> = limits
        .features
        .iter()
        .map(|(f, n)| (f.clone(), V::N(format!("{n:.2}"))))
        .collect();
    let off: HashMap<String, V> = limits
        .off
        .iter()
        .map(|f| (f.clone(), V::Bool(true)))
        .collect();
    let mut u = db
        .update_item()
        .table_name(settings_table)
        .key("pk", V::S(team.to_string()))
        .key("sk", V::S(SETTINGS_SK.to_string()))
        .expression_attribute_names("#off", "off")
        .expression_attribute_values(":c", V::M(ceilings))
        .expression_attribute_values(":o", V::M(off));
    u = match limits.team_usd {
        Some(n) => u
            .update_expression("SET ceilings = :c, #off = :o, team_ceiling = :t")
            .expression_attribute_values(":t", V::N(format!("{n:.2}"))),
        None => u.update_expression("SET ceilings = :c, #off = :o REMOVE team_ceiling"),
    };
    u.send().await.map(|_| ()).map_err(|e| e.to_string())
}

// ── The live check ─────────────────────────────────────────────────────────

/// Where the live check reads from: the analytics and settings tables (a
/// fake in tests).
pub trait Rows: Send + Sync {
    /// A day's per-feature spend, `Err` when it could not be read.
    fn day(
        &self,
        team: &str,
        day: &str,
    ) -> impl std::future::Future<Output = Result<BTreeMap<String, Spend>, String>> + Send;
    /// The team's watch settings (none set when they could not be read).
    fn settings(&self, team: &str) -> impl std::future::Future<Output = WatchSettings> + Send;
}

/// The real tables.
pub struct DynamoRows<'a> {
    pub db: &'a Client,
    pub analytics: &'a str,
    pub settings_table: &'a str,
}

impl Rows for DynamoRows<'_> {
    async fn day(&self, team: &str, day: &str) -> Result<BTreeMap<String, Spend>, String> {
        try_day(self.db, self.analytics, team, day).await
    }
    async fn settings(&self, team: &str) -> WatchSettings {
        load_settings(self.db, self.settings_table, team).await
    }
}

/// A team's read, and when it was made.
type Cached<T> = HashMap<String, (std::time::Instant, T)>;

/// Cached reads for the check before each call: a team's settings and its
/// spend today by feature, each kept a minute, and its 14 day history, kept
/// an hour.
#[derive(Default)]
pub struct PauseCache {
    settings: std::sync::Mutex<Cached<WatchSettings>>,
    today: std::sync::Mutex<Cached<BTreeMap<String, Spend>>>,
    medians: std::sync::Mutex<Cached<Vec<BTreeMap<String, Spend>>>>,
}

const SHORT: std::time::Duration = std::time::Duration::from_secs(60);
const LONG: std::time::Duration = std::time::Duration::from_secs(3600);

fn fresh<T: Clone>(
    cache: &std::sync::Mutex<Cached<T>>,
    team: &str,
    ttl: std::time::Duration,
) -> Option<T> {
    let c = cache.lock().ok()?;
    c.get(team)
        .filter(|(t, _)| t.elapsed() < ttl)
        .map(|(_, v)| v.clone())
}

fn keep<T>(cache: &std::sync::Mutex<Cached<T>>, team: &str, v: T) {
    if let Ok(mut c) = cache.lock() {
        c.insert(team.to_string(), (std::time::Instant::now(), v));
    }
}

impl PauseCache {
    /// What the ceilings are judged from: the team's settings, today's date,
    /// today's spend per feature and the 14 days before. `None` when a day
    /// could not be read: that is not a day with no spend and no history,
    /// so nothing is kept from the failed read.
    async fn read<R: Rows>(
        &self,
        rows: &R,
        team: &str,
    ) -> Option<(
        WatchSettings,
        String,
        BTreeMap<String, Spend>,
        Vec<BTreeMap<String, Spend>>,
    )> {
        let now = chrono::Utc::now();
        let today = now.format("%Y-%m-%d").to_string();
        let settings = match fresh(&self.settings, team, SHORT) {
            Some(s) => s,
            None => {
                let s = rows.settings(team).await;
                keep(&self.settings, team, s.clone());
                s
            }
        };
        let spent = match fresh(&self.today, team, SHORT) {
            Some(m) => m,
            None => {
                let m = rows.day(team, &today).await.ok()?;
                keep(&self.today, team, m.clone());
                m
            }
        };
        let past = match fresh(&self.medians, team, LONG) {
            Some(p) => p,
            None => {
                let mut p = Vec::new();
                for back in 1..=BASELINE_DAYS as i64 {
                    let d = (now - chrono::Duration::days(back))
                        .format("%Y-%m-%d")
                        .to_string();
                    p.push(rows.day(team, &d).await.ok()?);
                }
                keep(&self.medians, team, p.clone());
                p
            }
        };
        Some((settings, today, spent, past))
    }

    /// The refusal for `feature` right now, if the team's ceiling holds it.
    /// A day that could not be read lets the call go ahead.
    pub async fn refusal<R: Rows>(
        &self,
        rows: &R,
        team: &str,
        feature_name: &str,
    ) -> Option<String> {
        if !pausable(feature_name) {
            return None;
        }
        let (settings, today, spent, past) = self.read(rows, team).await?;
        let spent_usd = spent.get(feature_name).map(|s| s.usd).unwrap_or(0.0);
        // A feature turned off, then the team's limit, then the feature's own.
        if settings.off.contains(feature_name) {
            return Some(off_text(&who(feature_name)));
        }
        settings
            .team_refusal(&today, automatic_usd(&spent))
            .or_else(|| {
                settings.refusal(
                    feature_name,
                    &today,
                    spent_usd,
                    feature_day_median(&past, feature_name),
                )
            })
    }

    /// Dollars `feature` may still spend today under its ceiling
    /// ([`WatchSettings::room_usd`]); `None` when none holds it or the days
    /// could not be read.
    pub async fn room_usd<R: Rows>(&self, rows: &R, team: &str, feature_name: &str) -> Option<f64> {
        if !pausable(feature_name) {
            return None;
        }
        let (settings, today, spent, past) = self.read(rows, team).await?;
        let spent_usd = spent.get(feature_name).map(|s| s.usd).unwrap_or(0.0);
        let own = settings.room_usd(
            feature_name,
            &today,
            spent_usd,
            feature_day_median(&past, feature_name),
        );
        match (own, settings.team_room_usd(&today, automatic_usd(&spent))) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spend(pairs: &[(&str, f64)]) -> BTreeMap<String, Spend> {
        pairs
            .iter()
            .map(|(f, u)| {
                let s = Spend {
                    usd: *u,
                    calls: 10,
                    tokens: (*u * 100_000.0) as u64,
                };
                (f.to_string(), s)
            })
            .collect()
    }

    #[test]
    fn the_default_ceiling_is_four_times_the_median_and_never_under_the_floor() {
        assert_eq!(ceiling_usd(None, 10.0), 40.0);
        assert_eq!(ceiling_usd(None, 1.0), CEILING_FLOOR_USD);
        assert_eq!(ceiling_usd(Some(12.0), 10.0), 12.0);
        assert_eq!(ceiling_usd(Some(0.0), 10.0), 40.0);
    }

    /// The replay: a team that works on three days of fourteen. With its
    /// idle days counted the median was its quiet day, the ceiling fell to
    /// the floor and a working day's fix round was paused half way. Its
    /// working days set it now.
    #[test]
    fn the_median_is_over_the_days_the_feature_was_active() {
        let mut past: Vec<BTreeMap<String, Spend>> = (0..11).map(|_| BTreeMap::new()).collect();
        for usd in [30.0, 40.0, 50.0] {
            past.push(spend(&[("run", usd)]));
        }
        assert_eq!(feature_day_median(&past, "run"), 40.0);
        assert_eq!(ceiling_usd(None, feature_day_median(&past, "run")), 160.0);
        // Never active: the floor.
        assert_eq!(feature_day_median(&past, "review"), 0.0);
        assert_eq!(
            ceiling_usd(None, feature_day_median(&past, "review")),
            CEILING_FLOOR_USD
        );
    }

    #[test]
    fn chat_and_embeddings_are_never_paused() {
        for f in ["chat", "brain", "agent_ask", "embedding", "other"] {
            assert!(!pausable(f), "{f}");
        }
        for f in ["review", "app_map", "run", "alert", "feedback"] {
            assert!(pausable(f), "{f}");
        }
    }

    #[test]
    fn a_day_at_the_ceiling_refuses_and_a_resume_lifts_it_for_that_day_only() {
        let mut s = WatchSettings::default();
        assert!(s.refusal("app_map", "2026-12-09", 39.0, 10.0).is_none());
        assert!(s.refusal("app_map", "2026-12-09", 40.0, 10.0).is_some());
        s.resumed.insert(
            "app_map".into(),
            Resume {
                day: "2026-12-09".into(),
                from_usd: Some(40.0),
            },
        );
        // A resume is one more day's limit from where it stood, never the
        // rest of the day without one.
        assert!(s.refusal("app_map", "2026-12-09", 79.0, 10.0).is_none());
        assert!(s.refusal("app_map", "2026-12-09", 80.0, 10.0).is_some());
        assert!(s.refusal("app_map", "2026-12-10", 90.0, 10.0).is_some());
        // A resume an older release wrote counts from the limit itself.
        s.resumed.insert(
            "app_map".into(),
            Resume {
                day: "2026-12-10".into(),
                from_usd: None,
            },
        );
        assert!(s.refusal("app_map", "2026-12-10", 79.0, 10.0).is_none());
        assert!(s.refusal("app_map", "2026-12-10", 80.0, 10.0).is_some());
        // Never a person's own ask.
        assert!(s.refusal("chat", "2026-12-10", 900.0, 10.0).is_none());
    }

    #[test]
    fn the_team_limit_holds_every_automatic_feature_together_and_never_chat() {
        let mut s = WatchSettings {
            team_ceiling: Some(50.0),
            ..Default::default()
        };
        let spent = spend(&[("app_map", 20.0), ("review", 25.0), ("chat", 400.0)]);
        // Chat's own spend never counts toward the team's automatic limit.
        assert_eq!(automatic_usd(&spent), 45.0);
        assert!(s.team_refusal("2026-12-09", 45.0).is_none());
        assert_eq!(s.team_room_usd("2026-12-09", 45.0), Some(5.0));
        let why = s.team_refusal("2026-12-09", 50.0).unwrap();
        assert!(
            why.contains("The team's automatic work reached its daily limit and"),
            "{why}"
        );
        assert!(!why.contains('$'), "{why}");
        // The next day starts again from nothing.
        assert!(s.team_refusal("2026-12-10", 0.0).is_none());
        // A resume gives the team one more day's limit from there.
        s.resumed.insert(
            TEAM.into(),
            Resume {
                day: "2026-12-09".into(),
                from_usd: Some(50.0),
            },
        );
        assert!(s.team_refusal("2026-12-09", 99.0).is_none());
        assert!(s.team_refusal("2026-12-09", 100.0).is_some());
        // No team limit set: nothing holds the team.
        assert!(WatchSettings::default()
            .team_refusal("2026-12-09", 9_000.0)
            .is_none());
    }

    #[test]
    fn a_feature_turned_off_makes_no_automatic_call_and_chat_cannot_be_turned_off() {
        let mut s = WatchSettings::default();
        s.off.insert("app_map".into());
        let why = s.refusal("app_map", "2026-12-09", 0.0, 0.0).unwrap();
        assert!(why.contains("App map is turned off"), "{why}");
        assert_eq!(s.room_usd("app_map", "2026-12-09", 0.0, 0.0), Some(0.0));
        let body = serde_json::json!({
            "team_usd": null,
            "features": [{"feature": "chat", "usd": null, "off": true}],
        });
        assert!(DailyLimits::from_body(&body).is_err());
    }

    #[test]
    fn the_limits_an_admin_sends_are_checked_and_said_in_the_audit_log() {
        let body = serde_json::json!({
            "team_usd": 120,
            "features": [
                {"feature": "app_map", "usd": 8.5, "off": false},
                {"feature": "review", "usd": null, "off": false},
                {"feature": "security_fix", "usd": null, "off": true},
            ],
        });
        let l = DailyLimits::from_body(&body).unwrap();
        assert_eq!(l.team_usd, Some(120.0));
        assert_eq!(l.features.get("app_map"), Some(&8.5));
        assert!(!l.features.contains_key("review"));
        assert!(l.off.contains("security_fix"));
        let changes = l.changes_from(&WatchSettings::default());
        assert_eq!(
            changes,
            [
                "team daily limit none to $120.00",
                "Security fix runs turned off",
                "App map the default to $8.50",
            ]
        );
        for bad in [
            serde_json::json!({"team_usd": -1, "features": []}),
            serde_json::json!({"team_usd": 0, "features": []}),
            serde_json::json!({"team_usd": 1e9, "features": []}),
            serde_json::json!({"team_usd": "ten", "features": []}),
            serde_json::json!({"team_usd": null}),
            serde_json::json!({"team_usd": null, "features": [{"feature": "nope"}]}),
            serde_json::json!({"team_usd": null, "features": [{"feature": "review"}, {"feature": "review"}]}),
            serde_json::json!({"team_usd": null, "features": [{"feature": "review", "off": "yes"}]}),
        ] {
            assert!(DailyLimits::from_body(&bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_refusal_is_read_back_from_its_own_words() {
        let r = read_refusal(&format!(
            "Implement failed: {}",
            refusal_text("Ticket runs", 25.0)
        ))
        .unwrap();
        assert_eq!(r.who, "Ticket runs");
        assert!(!r.off);
        // The amount is not said to people: dollars are on Settings, Budget.
        assert!(!refusal_text("Ticket runs", 25.0).contains('$'));
        let team = read_refusal(&refusal_text(&who(TEAM), 1200.5)).unwrap();
        assert_eq!(team.who, "The team's automatic work");
        assert!(!team.off);
        let off = read_refusal(&off_text("PR reviews")).unwrap();
        assert!(off.off);
        assert_eq!(off.limit_usd, None);
        // The older wording, and a monthly refusal, which is not a daily one.
        let old =
            read_refusal("App map reached its daily limit ($40) and its automatic work is paused")
                .unwrap();
        assert_eq!((old.limit_usd, old.off), (Some(40.0), false));
        assert!(read_refusal("Monthly new tokens limit reached (40.3M of 40M).").is_none());
    }

    #[test]
    fn every_automatic_feature_is_listed_and_the_exempt_ones_are_not() {
        let all = limited_features();
        assert_eq!(
            &all[..5],
            ["run", "review", "feedback", "security_fix", "app_map"]
        );
        for f in exempt() {
            assert!(!all.contains(f), "{f}");
        }
        assert!(!all.contains(&"other") && !all.contains(&TEAM));
    }

    #[test]
    fn a_pause_the_watch_wrote_holds_for_its_own_day() {
        let mut s = WatchSettings::default();
        s.paused.insert(
            "review".into(),
            Pause {
                day: "2026-12-09".into(),
                since: "t".into(),
                usd: 30.0,
                ceiling: 25.0,
            },
        );
        assert!(s.refusal("review", "2026-12-09", 0.0, 0.0).is_some());
        assert!(s.refusal("review", "2026-12-10", 0.0, 0.0).is_none());
    }

    #[test]
    fn an_hour_is_judged_by_the_same_hour_on_past_days_when_there_are_enough() {
        assert_eq!(hour_baseline(&[1.0, 2.0, 3.0], 120.0), 2.0);
        assert_eq!(hour_baseline(&[1.0], 120.0), 10.0);
        assert!(hour_flagged(9.0, 2.0));
        assert!(!hour_flagged(2.9, 0.0), "under the floor");
        assert!(!hour_flagged(5.0, 2.0), "under three times usual");
    }

    #[test]
    fn evaluate_names_the_feature_and_puts_a_ceiling_first() {
        let past: Vec<_> = (0..14)
            .map(|_| spend(&[("app_map", 10.0), ("review", 20.0)]))
            .collect();
        let i = Inputs {
            last_hour: spend(&[("review", 12.0)]),
            today: spend(&[("app_map", 41.0), ("review", 70.0)]),
            past_days: past,
            hour_top: BTreeMap::from([(
                "review".to_string(),
                vec![("pr_acme_web_7".to_string(), 9.0, 12)],
            )]),
            ..Default::default()
        };
        let flags = evaluate(&i, "2026-12-09");
        assert_eq!(flags[0].why, Why::Ceiling);
        assert_eq!(flags[0].feature, "app_map");
        assert!(flags
            .iter()
            .any(|f| f.why == Why::Hour && f.feature == "review"));
        let hour = flags.iter().find(|f| f.why == Why::Hour).unwrap();
        let (head, detail) = notice_text(hour);
        assert_eq!(head, "PR reviews used 1.2M tokens in the last hour");
        assert!(detail.contains("about "), "{detail}");
        assert!(
            detail.contains("pull request acme_web_7 (12 calls)"),
            "{detail}"
        );
        assert!(
            !head.contains('$') && !detail.contains('$'),
            "{head} {detail}"
        );
    }

    #[test]
    fn a_feature_a_person_resumed_is_not_flagged_at_its_ceiling_again() {
        let past: Vec<_> = (0..14).map(|_| spend(&[("app_map", 10.0)])).collect();
        let mut i = Inputs {
            today: spend(&[("app_map", 41.0)]),
            past_days: past,
            ..Default::default()
        };
        assert_eq!(evaluate(&i, "2026-12-09")[0].why, Why::Ceiling);
        i.settings.resumed.insert(
            "app_map".into(),
            Resume {
                day: "2026-12-09".into(),
                from_usd: Some(41.0),
            },
        );
        let flags = evaluate(&i, "2026-12-09");
        assert!(flags.iter().all(|f| f.why != Why::Ceiling), "{flags:?}");
        // The next day it holds again.
        i.settings.resumed.insert(
            "app_map".into(),
            Resume {
                day: "2026-12-08".into(),
                from_usd: Some(41.0),
            },
        );
        assert_eq!(evaluate(&i, "2026-12-09")[0].why, Why::Ceiling);
    }

    /// Rows that answer from a table, or fail like an unreachable one.
    struct Fake {
        failing: std::sync::atomic::AtomicBool,
        today_usd: f64,
    }
    impl Rows for Fake {
        async fn day(&self, _team: &str, day: &str) -> Result<BTreeMap<String, Spend>, String> {
            if self.failing.load(std::sync::atomic::Ordering::SeqCst) {
                return Err("unreachable".into());
            }
            let today = chrono::Utc::now().format("%Y-%m-%d").to_string();
            Ok(if day == today {
                spend(&[("app_map", self.today_usd)])
            } else {
                spend(&[("app_map", 10.0)])
            })
        }
        async fn settings(&self, _team: &str) -> WatchSettings {
            WatchSettings::default()
        }
    }

    #[tokio::test]
    async fn a_day_that_cannot_be_read_never_pauses_a_feature_and_is_not_kept() {
        let rows = Fake {
            failing: std::sync::atomic::AtomicBool::new(true),
            today_usd: 90.0,
        };
        let cache = PauseCache::default();
        // The table is down: the call goes ahead, though today is over the ceiling.
        assert_eq!(cache.refusal(&rows, "TEAM#a", "app_map").await, None);
        // Back up: the failed read left nothing behind, so the ceiling holds.
        rows.failing
            .store(false, std::sync::atomic::Ordering::SeqCst);
        assert!(cache.refusal(&rows, "TEAM#a", "app_map").await.is_some());
        // A feature under its ceiling goes on, and chat is never asked.
        let ok = Fake {
            failing: std::sync::atomic::AtomicBool::new(false),
            today_usd: 12.0,
        };
        assert_eq!(
            PauseCache::default()
                .refusal(&ok, "TEAM#a", "app_map")
                .await,
            None
        );
        assert_eq!(cache.refusal(&rows, "TEAM#a", "chat").await, None);
    }

    #[test]
    fn a_quiet_feature_is_not_flagged() {
        let past: Vec<_> = (0..14).map(|_| spend(&[("review", 20.0)])).collect();
        let i = Inputs {
            last_hour: spend(&[("review", 2.0)]),
            today: spend(&[("review", 25.0)]),
            past_days: past,
            ..Default::default()
        };
        assert!(evaluate(&i, "2026-12-09").is_empty());
    }

    #[test]
    fn the_hour_row_keeps_spend_by_subject() {
        let rec = crate::usage::CallRecord {
            call_id: "c".into(),
            team_id: "t".into(),
            at_ms: 0,
            feature: "review".into(),
            model: "claude-opus-5-5".into(),
            billed_to: crate::usage::BilledTo::Team,
            estimated: false,
            usage: crate::usage::CallUsage {
                uncached_input: 1000,
                output: 500,
                ..Default::default()
            },
            tag: String::new(),
            run_id: String::new(),
            subject: "pr_acme/web#7".into(),
            agent: None,
        };
        let (_, names, values) = crate::usage::hour_expression(&rec, false);
        let item: Item = names
            .iter()
            .filter_map(|(n, attr)| {
                let v = match n.strip_prefix("#a") {
                    Some(rest) => format!(":v{rest}"),
                    None => format!(":{}", &n[1..]),
                };
                values.get(&v).map(|x| (attr.clone(), x.clone()))
            })
            .collect();
        let top = top_subjects(Some(&item), "review", 3);
        assert_eq!(top.len(), 1, "{item:?}");
        assert_eq!(top[0].0, "pr_acme_web_7");
        assert!(top[0].1 > 0.0);
        assert_eq!(top[0].2, 1);
        assert!(item.contains_key("expires_at"));
    }
}
