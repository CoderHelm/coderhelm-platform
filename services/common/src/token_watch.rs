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
//!   [`CEILING_FACTOR`] times the feature's 14 day median, never under
//!   [`CEILING_FLOOR_USD`]. At the ceiling the feature's automatic work
//!   pauses for the rest of the UTC day (`LimitCheck::feature_paused`, asked
//!   before every call) and admins are told. A person resumes it, and it
//!   stays on until the day ends.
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
    f != feature::OTHER && !NEVER_PAUSED.contains(&f)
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

/// The team's watch settings: its own ceilings, the pauses the watch wrote
/// and the resumes a person made.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct WatchSettings {
    pub ceilings: BTreeMap<String, f64>,
    pub paused: BTreeMap<String, Pause>,
    /// Feature to the UTC day a person resumed it for.
    pub resumed: BTreeMap<String, String>,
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
                if let Ok(d) = v.as_s() {
                    s.resumed.insert(k.clone(), d.clone());
                }
            }
        }
        s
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
        if !pausable(feature_name)
            || self.resumed.get(feature_name).map(String::as_str) == Some(today)
        {
            return None;
        }
        let ceiling = ceiling_usd(self.ceilings.get(feature_name).copied(), day_median);
        let paused_today = self
            .paused
            .get(feature_name)
            .is_some_and(|p| p.day == today);
        (paused_today || spent_today >= ceiling).then(|| {
            format!(
                "{} reached its daily limit (${ceiling:.0}) and its automatic work is paused until \
                 tomorrow (UTC). An admin can resume it from the Token limit page.",
                feature::label(feature_name)
            )
        })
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
        if !pausable(feature) || self.resumed.get(feature).map(String::as_str) == Some(today) {
            return None;
        }
        if self.paused.get(feature).is_some_and(|p| p.day == today) {
            return Some(0.0);
        }
        let ceiling = ceiling_usd(self.ceilings.get(feature).copied(), day_median);
        Some((ceiling - spent_today).max(0.0))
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

/// The 14 day median of one feature's daily spend (days without it count 0).
pub fn feature_day_median(past_days: &[BTreeMap<String, Spend>], f: &str) -> f64 {
    let xs: Vec<f64> = past_days
        .iter()
        .take(BASELINE_DAYS)
        .map(|d| d.get(f).map(|s| s.usd).unwrap_or(0.0))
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
        let same: Vec<f64> = i
            .past_same_hour
            .iter()
            .map(|d| d.get(f).map(|s| s.usd).unwrap_or(0.0))
            .collect();
        let mut push = |why, usd, baseline, top: &BTreeMap<String, Vec<(String, f64, u64)>>| {
            out.push(Flag {
                why,
                feature: f.clone(),
                usd,
                baseline,
                ceiling,
                top: top.get(f).cloned().unwrap_or_default(),
            })
        };
        let resumed = i.settings.resumed.get(f).map(String::as_str) == Some(day.as_str());
        if pausable(f) && today >= ceiling && !resumed {
            push(Why::Ceiling, today, median_day, &i.day_top);
        } else if day_flagged(today, median_day) {
            push(Why::Day, today, median_day, &i.day_top);
        }
        let base = hour_baseline(&same, median_day);
        if hour_flagged(hour, base) {
            push(Why::Hour, hour, base, &i.hour_top);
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

/// The words of a notice: the headline (the feature and the dollars) and the
/// detail (the usual, and who spent).
pub fn notice_text(f: &Flag) -> (String, String) {
    let name = feature::label(&f.feature);
    let (head, window) = match f.why {
        Why::Hour => (
            format!("{name} spent ${:.2} in the last hour", f.usd),
            format!("a usual hour is ${:.2}", f.baseline),
        ),
        Why::Day => (
            format!("{name} has spent ${:.2} today", f.usd),
            format!("a usual day is ${:.2} (14 day median)", f.baseline),
        ),
        Why::Ceiling => (
            format!(
                "{name} reached its daily limit of ${:.0} (spent ${:.2}) and is paused",
                f.ceiling, f.usd
            ),
            "its automatic work waits until tomorrow (UTC) or until an admin resumes it".into(),
        ),
    };
    let who = if f.top.is_empty() {
        "No run or pull request is named on these calls.".to_string()
    } else {
        let list: Vec<String> = f
            .top
            .iter()
            .map(|(s, usd, calls)| format!("{} ${usd:.2} ({calls} calls)", subject_label(s)))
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

/// A person resumes a feature for the rest of the UTC day `day`.
pub async fn resume(
    db: &Client,
    settings_table: &str,
    team: &str,
    feature_name: &str,
    day: &str,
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
        .expression_attribute_values(":d", V::S(day.to_string()))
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
        settings.refusal(
            feature_name,
            &today,
            spent_usd,
            feature_day_median(&past, feature_name),
        )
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
        settings.room_usd(
            feature_name,
            &today,
            spent_usd,
            feature_day_median(&past, feature_name),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spend(pairs: &[(&str, f64)]) -> BTreeMap<String, Spend> {
        pairs
            .iter()
            .map(|(f, u)| (f.to_string(), Spend { usd: *u, calls: 10 }))
            .collect()
    }

    #[test]
    fn the_default_ceiling_is_four_times_the_median_and_never_under_the_floor() {
        assert_eq!(ceiling_usd(None, 10.0), 40.0);
        assert_eq!(ceiling_usd(None, 1.0), CEILING_FLOOR_USD);
        assert_eq!(ceiling_usd(Some(12.0), 10.0), 12.0);
        assert_eq!(ceiling_usd(Some(0.0), 10.0), 40.0);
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
        s.resumed.insert("app_map".into(), "2026-12-09".into());
        assert!(s.refusal("app_map", "2026-12-09", 90.0, 10.0).is_none());
        assert!(s.refusal("app_map", "2026-12-10", 90.0, 10.0).is_some());
        // Never a person's own ask.
        assert!(s.refusal("chat", "2026-12-10", 900.0, 10.0).is_none());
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
        assert!(head.contains("PR reviews spent $12.00"), "{head}");
        assert!(detail.contains("pull request acme_web_7 $9.00"), "{detail}");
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
        i.settings
            .resumed
            .insert("app_map".into(), "2026-12-09".into());
        let flags = evaluate(&i, "2026-12-09");
        assert!(flags.iter().all(|f| f.why != Why::Ceiling), "{flags:?}");
        // The next day it holds again.
        i.settings
            .resumed
            .insert("app_map".into(), "2026-12-08".into());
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
