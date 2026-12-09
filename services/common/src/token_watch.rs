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

/// A day's feature spend this many times its 14 day median is flagged.
pub const ALARM_FACTOR: f64 = 3.0;
/// An hour's feature spend this many times its usual hour is flagged.
pub const HOUR_ALARM_FACTOR: f64 = 3.0;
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

/// Whether an hour's spend is over its usual.
pub fn hour_flagged(hour_usd: f64, baseline: f64) -> bool {
    hour_usd >= HOUR_FLOOR_USD && hour_usd > baseline * HOUR_ALARM_FACTOR
}

/// Whether a day's spend is over its usual.
pub fn day_flagged(day_usd: f64, day_median: f64) -> bool {
    day_usd >= DAY_FLOOR_USD && day_usd > day_median * ALARM_FACTOR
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
        feature: &str,
        today: &str,
        spent_today: f64,
        day_median: f64,
    ) -> Option<String> {
        if !pausable(feature) || self.resumed.get(feature).map(String::as_str) == Some(today) {
            return None;
        }
        let ceiling = ceiling_usd(self.ceilings.get(feature).copied(), day_median);
        let paused_today = self.paused.get(feature).is_some_and(|p| p.day == today);
        (paused_today || spent_today >= ceiling).then(|| {
            format!(
                "The {} feature reached its daily spend ceiling (${ceiling:.0}) and its automatic \
                 work is paused until tomorrow (UTC). An admin can resume it from the usage page.",
                feature.replace('_', " ")
            )
        })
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
pub fn evaluate(i: &Inputs) -> Vec<Flag> {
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
        if pausable(f) && today >= ceiling {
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

/// The words of a notice: the feature, the dollars, who, and the link.
pub fn notice_text(f: &Flag, link: &str) -> (String, String) {
    let name = f.feature.replace('_', " ");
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
                "{name} reached its daily ceiling of ${:.0} (spent ${:.2}) and is paused",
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
    (head, format!("{window}. {who} Where tokens went: {link}"))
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

/// The team's per-feature spend of the day `YYYY-MM-DD`.
pub async fn load_day(
    db: &Client,
    analytics: &str,
    team: &str,
    day: &str,
) -> BTreeMap<String, Spend> {
    by_feature(
        get(db, analytics, team, &format!("DAY#{day}"))
            .await
            .ok()
            .flatten()
            .as_ref(),
    )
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
) -> Inputs {
    let last = now - chrono::Duration::hours(1);
    let today = now.format("%Y-%m-%d").to_string();
    let hour_item = get(db, analytics, team, &hour_period(last))
        .await
        .ok()
        .flatten();
    let mut i = Inputs {
        last_hour: by_feature(hour_item.as_ref()),
        today: load_day(db, analytics, team, &today).await,
        settings: load_settings(db, settings_table, team).await,
        ..Default::default()
    };
    for f in i.last_hour.keys() {
        i.hour_top
            .insert(f.clone(), top_subjects(hour_item.as_ref(), f, 3));
    }
    for back in 1..=BASELINE_DAYS as i64 {
        let d = now - chrono::Duration::days(back);
        i.past_days
            .push(load_day(db, analytics, team, &d.format("%Y-%m-%d").to_string()).await);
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
    i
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

/// Cached reads for the check before each call: a team's settings and its
/// spend today by feature, each kept a minute, and its 14 day medians, kept
/// an hour.
/// A team's read, and when it was made.
type Cached<T> = HashMap<String, (std::time::Instant, T)>;

#[derive(Default)]
pub struct PauseCache {
    settings: std::sync::Mutex<Cached<WatchSettings>>,
    today: std::sync::Mutex<Cached<BTreeMap<String, Spend>>>,
    medians: std::sync::Mutex<Cached<Vec<BTreeMap<String, Spend>>>>,
}

const SHORT: std::time::Duration = std::time::Duration::from_secs(60);
const LONG: std::time::Duration = std::time::Duration::from_secs(3600);

impl PauseCache {
    /// The refusal for `feature` right now, if the team's ceiling holds it.
    /// A read that fails lets the call go ahead.
    pub async fn refusal(
        &self,
        db: &Client,
        analytics: &str,
        settings_table: &str,
        team: &str,
        feature_name: &str,
    ) -> Option<String> {
        if !pausable(feature_name) {
            return None;
        }
        let now = chrono::Utc::now();
        let today = now.format("%Y-%m-%d").to_string();
        let settings = {
            let hit = self
                .settings
                .lock()
                .ok()
                .and_then(|c| c.get(team).filter(|(t, _)| t.elapsed() < SHORT).cloned());
            match hit {
                Some((_, s)) => s,
                None => {
                    let s = load_settings(db, settings_table, team).await;
                    if let Ok(mut c) = self.settings.lock() {
                        c.insert(team.to_string(), (std::time::Instant::now(), s.clone()));
                    }
                    s
                }
            }
        };
        let spent = {
            let hit = self
                .today
                .lock()
                .ok()
                .and_then(|c| c.get(team).filter(|(t, _)| t.elapsed() < SHORT).cloned());
            let m = match hit {
                Some((_, m)) => m,
                None => {
                    let m = load_day(db, analytics, team, &today).await;
                    if let Ok(mut c) = self.today.lock() {
                        c.insert(team.to_string(), (std::time::Instant::now(), m.clone()));
                    }
                    m
                }
            };
            m.get(feature_name).map(|s| s.usd).unwrap_or(0.0)
        };
        let past = {
            let hit = self
                .medians
                .lock()
                .ok()
                .and_then(|c| c.get(team).filter(|(t, _)| t.elapsed() < LONG).cloned());
            match hit {
                Some((_, p)) => p,
                None => {
                    let mut p = Vec::new();
                    for back in 1..=BASELINE_DAYS as i64 {
                        let d = (now - chrono::Duration::days(back))
                            .format("%Y-%m-%d")
                            .to_string();
                        p.push(load_day(db, analytics, team, &d).await);
                    }
                    if let Ok(mut c) = self.medians.lock() {
                        c.insert(team.to_string(), (std::time::Instant::now(), p.clone()));
                    }
                    p
                }
            }
        };
        let median_day = feature_day_median(&past, feature_name);
        settings.refusal(feature_name, &today, spent, median_day)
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
        let flags = evaluate(&i);
        assert_eq!(flags[0].why, Why::Ceiling);
        assert_eq!(flags[0].feature, "app_map");
        assert!(flags
            .iter()
            .any(|f| f.why == Why::Hour && f.feature == "review"));
        let hour = flags.iter().find(|f| f.why == Why::Hour).unwrap();
        let (head, body) = notice_text(hour, "https://x/usage");
        assert!(head.contains("review spent $12.00"), "{head}");
        assert!(body.contains("pull request acme_web_7 $9.00"), "{body}");
        assert!(body.contains("https://x/usage"));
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
        assert!(evaluate(&i).is_empty());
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
