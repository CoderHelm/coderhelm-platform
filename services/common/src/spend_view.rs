//! What "Where tokens went" shows for one period: the total, the features,
//! the models with their prices, the comparison with the month before, and
//! who spent.
//!
//! Everything is read by key from rows the recorder already keeps
//! ([`crate::usage`]), so a month costs about as much as a day:
//!
//! - **A month** is its own row (`2026-11`), which holds every counter by
//!   feature and by model and never expires. Months are UTC, as the monthly
//!   token limits are.
//! - **Today and the last 7 days** are the viewer's own days. Whole UTC days
//!   come from the day rows; the part of the first one that belongs to the
//!   viewer's period comes from its hour rows. When that day's hour rows are
//!   no longer (or were not yet) kept, or the viewer's clock is not a whole
//!   number of hours from UTC, the period is UTC days and says so.
//! - **The month before, over the same number of days,** is its day rows,
//!   used only when they add up to the month's own row: a month that was
//!   first counted part way through is not compared.
//! - **Who spent** is one row per finished day (`SUBJECTS#2026-11-20`,
//!   [`subjects_period`]), written once from the hour rows before they
//!   expire, and the hour rows for the days that have none yet.

use std::collections::{BTreeMap, HashMap, HashSet};

use aws_sdk_dynamodb::types::{AttributeValue, KeysAndAttributes};
use aws_sdk_dynamodb::Client;
use chrono::{DateTime, Datelike, Duration, NaiveDate, Timelike, Utc};
use serde::Serialize;

use crate::usage::{self, CallUsage, Rates};

type Item = HashMap<String, AttributeValue>;
/// Rows by their period key.
pub type Rows = HashMap<String, Item>;

/// Most days without a subjects row whose hour rows one view reads (24 keys
/// each): a week and the day its window starts in.
const MAX_HOURLY_DAYS: usize = 8;
/// Most months the picker offers.
pub const MAX_MONTHS: i32 = 24;

// ── Periods ────────────────────────────────────────────────────────────────

/// What the viewer picked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Period {
    Today,
    Week,
    /// The first day of a month (UTC).
    Month(NaiveDate),
}

impl Period {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "today" => Some(Self::Today),
            "week" => Some(Self::Week),
            m if m.len() == 7 => NaiveDate::parse_from_str(&format!("{m}-01"), "%Y-%m-%d")
                .ok()
                .map(Self::Month),
            _ => None,
        }
    }
}

/// Why a period's days are UTC days and not the viewer's.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum UtcWhy {
    /// Months always are, as the monthly limits are.
    Month,
    /// The viewer's midnight is not on a whole UTC hour.
    PartHour,
    /// The hours of the period's first day are not kept.
    HoursNotKept,
    /// The page gave no midnight of its own.
    NotGiven,
}

pub fn day_key(d: NaiveDate) -> String {
    format!("DAY#{}", d.format("%Y-%m-%d"))
}

pub fn month_key(d: NaiveDate) -> String {
    d.format("%Y-%m").to_string()
}

/// The row that keeps who spent on a finished UTC day.
pub fn subjects_period(d: NaiveDate) -> String {
    format!("SUBJECTS#{}", d.format("%Y-%m-%d"))
}

fn hour_key(d: NaiveDate, h: u32) -> String {
    format!("HOUR#{}T{h:02}", d.format("%Y-%m-%d"))
}

fn next_month(d: NaiveDate) -> NaiveDate {
    let first = d.with_day(1).unwrap_or(d);
    (first + Duration::days(32)).with_day(1).unwrap_or(first)
}

fn month_before(d: NaiveDate) -> NaiveDate {
    let first = d.with_day(1).unwrap_or(d);
    (first - Duration::days(1)).with_day(1).unwrap_or(first)
}

fn days_in(d: NaiveDate) -> i64 {
    (next_month(d) - d.with_day(1).unwrap_or(d)).num_days()
}

/// The days of a period: whole UTC days, and the hours of the day its start
/// falls in when that start is not midnight UTC.
#[derive(Debug, Clone, PartialEq)]
pub struct Window {
    pub start: DateTime<Utc>,
    /// The UTC day cut by `start`, and the first hour of it that counts.
    pub cut: Option<(NaiveDate, u32)>,
    /// Whole UTC days, oldest first, today last.
    pub days: Vec<NaiveDate>,
    pub utc: Option<UtcWhy>,
}

impl Window {
    fn utc_days(today: NaiveDate, back: i64, why: UtcWhy) -> Self {
        let first = today - Duration::days(back);
        Self {
            start: first.and_hms_opt(0, 0, 0).unwrap_or_default().and_utc(),
            cut: None,
            days: (0..=back).map(|i| first + Duration::days(i)).collect(),
            utc: Some(why),
        }
    }

    /// Every UTC day the window touches.
    pub fn touched(&self) -> Vec<NaiveDate> {
        let mut v: Vec<NaiveDate> = self.cut.iter().map(|(d, _)| *d).collect();
        v.extend(&self.days);
        v
    }
}

/// The window of today or of the last 7 days. `since` is the viewer's own
/// midnight today, or six days before; anything that can't be that midnight
/// is left out.
pub fn window(period: Period, now: DateTime<Utc>, since: Option<DateTime<Utc>>) -> Window {
    let today = now.date_naive();
    let back = if period == Period::Today { 0 } else { 6 };
    let Some(since) = since else {
        return Window::utc_days(today, back, UtcWhy::NotGiven);
    };
    // A midnight is at most a day ago (and 25 hours when clocks change).
    let age = (now - since).num_minutes();
    if age < 0 || age > (back + 1) * 24 * 60 + 60 || age < back * 24 * 60 - 60 {
        return Window::utc_days(today, back, UtcWhy::NotGiven);
    }
    if since.minute() != 0 || since.second() != 0 || since.timestamp_subsec_millis() != 0 {
        return Window::utc_days(today, back, UtcWhy::PartHour);
    }
    let first = since.date_naive();
    let cut = (since.hour() != 0).then(|| (first, since.hour()));
    let whole = if cut.is_some() {
        first + Duration::days(1)
    } else {
        first
    };
    let n = (today - whole).num_days();
    Window {
        start: since,
        cut,
        days: (0..=n).map(|i| whole + Duration::days(i)).collect(),
        utc: None,
    }
}

// ── Adding rows up ─────────────────────────────────────────────────────────

fn num(item: &Item, k: &str) -> f64 {
    item.get(k)
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse::<f64>().ok())
        .map(|f| f.max(0.0))
        .unwrap_or(0.0)
}

/// Whether a month was counted call by call. One from before that has a token
/// total and nothing else to stand on: no features, no models, and dollars
/// nothing can prove, so none are shown.
fn by_call(month: &Item) -> bool {
    num(month, "model_calls") > 0.0
}

/// One model's tokens, calls and recorded dollars.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ModelUse {
    pub tokens_in: u64,
    pub tokens_out: u64,
    pub cache_read: u64,
    pub cache_write: u64,
    pub cache_write_5m: u64,
    pub cache_write_1h: u64,
    pub calls: u64,
    pub usd: f64,
}

/// A period's spend, added up from its rows.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Spend {
    pub usd: f64,
    pub calls: u64,
    pub tokens: u64,
    pub features: BTreeMap<String, crate::token_watch::Spend>,
    pub models: BTreeMap<String, ModelUse>,
    /// What CoderHelm's own embeddings cost; never part of `usd`.
    pub embeddings_usd: f64,
}

impl Spend {
    pub fn add(&mut self, item: &Item) {
        let total = usage::total_slice(item);
        self.usd += total.cost_usd;
        self.calls += total.calls;
        self.tokens += total.total();
        self.embeddings_usd += num(item, "coderhelm#cost_usd");
        for (f, s) in crate::token_watch::by_feature(Some(item)) {
            let e = self.features.entry(f).or_default();
            e.usd += s.usd;
            e.calls += s.calls;
        }
        for k in item.keys() {
            let Some((model, field)) = k.strip_prefix("model#").and_then(|r| r.rsplit_once('#'))
            else {
                continue;
            };
            let n = num(item, k);
            let m = self.models.entry(model.to_string()).or_default();
            match field {
                "tokens_in" => m.tokens_in += n as u64,
                "tokens_out" => m.tokens_out += n as u64,
                "cache_read" => m.cache_read += n as u64,
                "cache_write" => m.cache_write += n as u64,
                "cache_write_5m" => m.cache_write_5m += n as u64,
                "cache_write_1h" => m.cache_write_1h += n as u64,
                "calls" => m.calls += n as u64,
                "cost_usd" => m.usd += n,
                _ => {}
            }
        }
    }

    /// Spend on the period's row that its features don't hold: calls from
    /// before each was counted by feature and model.
    pub fn not_split_usd(&self) -> f64 {
        let split: f64 = self.features.values().map(|s| s.usd).sum();
        let left = self.usd - split;
        if left > 0.005 {
            left
        } else {
            0.0
        }
    }
}

/// Whether the hours kept for a day hold everything its day row does. A call
/// can land between the two reads on the day that is still going.
pub fn hours_complete(rows: &Rows, day: NaiveDate, today: NaiveDate) -> bool {
    let whole = rows.get(&day_key(day)).map(|i| num(i, "model_calls"));
    let Some(whole) = whole.filter(|c| *c > 0.0) else {
        return true;
    };
    let hours: f64 = (0..24)
        .filter_map(|h| rows.get(&hour_key(day, h)))
        .map(|i| num(i, "model_calls"))
        .sum();
    let slack = if day == today {
        (whole * 0.02).max(5.0)
    } else {
        0.0
    };
    (whole - hours).abs() <= slack
}

/// The window's spend, from its day rows and the hours of its cut day.
pub fn window_spend(rows: &Rows, w: &Window) -> Spend {
    let mut s = Spend::default();
    if let Some((day, from)) = w.cut {
        for h in from..24 {
            if let Some(i) = rows.get(&hour_key(day, h)) {
                s.add(i);
            }
        }
    }
    for d in &w.days {
        if let Some(i) = rows.get(&day_key(*d)) {
            s.add(i);
        }
    }
    s
}

// ── The month before ───────────────────────────────────────────────────────

/// What a month is held against: the month before, over the same number of
/// days (or all of it when it is shorter).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Compare {
    /// The month before, `YYYY-MM`.
    pub month: String,
    /// Its first days that are compared.
    pub days: i64,
    /// `None` when its days can't be added up: it was first counted call by
    /// call part way through, or not at all, so a share of it would be wrong.
    pub usd: Option<f64>,
}

/// Compares the month of `first` (with `days` of it gone) with the one
/// before; `None` when there is nothing before it.
pub fn compare(rows: &Rows, first: NaiveDate, days: i64) -> Option<Compare> {
    let before = month_before(first);
    let row = rows.get(&month_key(before))?;
    let whole = num(row, "total_cost_usd");
    if whole <= 0.0 && !by_call(row) {
        return None;
    }
    if !by_call(row) {
        return Some(Compare {
            month: month_key(before),
            days: days.min(days_in(before)),
            usd: None,
        });
    }
    let len = days_in(before);
    let n = days.min(len);
    let day_usd = |i: i64| {
        rows.get(&day_key(before + Duration::days(i)))
            .map(|r| num(r, "total_cost_usd"))
            .unwrap_or(0.0)
    };
    let all: f64 = (0..len).map(day_usd).sum();
    let usd = if n == len {
        Some(whole)
    } else {
        ((all - whole).abs() <= (whole * 0.001).max(0.01)).then(|| (0..n).map(day_usd).sum())
    };
    Some(Compare {
        month: month_key(before),
        days: n,
        usd,
    })
}

// ── Prices ─────────────────────────────────────────────────────────────────

/// One model's line in "How this is worked out".
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ModelLine {
    pub model: String,
    pub calls: u64,
    pub tokens_in: u64,
    pub tokens_out: u64,
    pub cache_read: u64,
    pub cache_write_5m: u64,
    pub cache_write_1h: u64,
    /// Cache writes from before the two lifetimes were counted apart.
    pub cache_write_unsplit: u64,
    /// What the calls were recorded at, each at the price when it was made.
    pub usd: f64,
    /// Today's list prices, dollars per million tokens.
    pub price: Rates,
    /// False when the price list doesn't have the model: its calls are
    /// costed at the most expensive known price.
    pub in_price_list: bool,
    /// True when tokens times today's prices is not `usd`: prices changed
    /// since, or long prompts were charged their higher price.
    pub priced_differently: bool,
}

fn line(model: &str, m: &ModelUse) -> ModelLine {
    let known = usage::known_rates(model);
    let price = known.unwrap_or_else(usage::most_expensive_rates);
    let unsplit = m
        .cache_write
        .saturating_sub(m.cache_write_5m + m.cache_write_1h);
    // The long prompt price is per request; a period's sum is not one.
    let plain = Rates {
        long_prompt: None,
        ..price
    };
    let now = dollars(
        &plain,
        &CallUsage {
            uncached_input: m.tokens_in,
            cache_read: m.cache_read,
            cache_write_5m: m.cache_write_5m + unsplit,
            cache_write_1h: m.cache_write_1h,
            output: m.tokens_out,
        },
    );
    ModelLine {
        model: model.to_string(),
        calls: m.calls,
        tokens_in: m.tokens_in,
        tokens_out: m.tokens_out,
        cache_read: m.cache_read,
        cache_write_5m: m.cache_write_5m,
        cache_write_1h: m.cache_write_1h,
        cache_write_unsplit: unsplit,
        usd: m.usd,
        price,
        in_price_list: known.is_some(),
        priced_differently: (now - m.usd).abs() > (m.usd * 0.005).max(0.01),
    }
}

/// Dollars for these tokens at these prices.
fn dollars(r: &Rates, u: &CallUsage) -> f64 {
    (u.uncached_input as f64 * r.input
        + u.output as f64 * r.output
        + u.cache_read as f64 * r.cache_read
        + u.cache_write_5m as f64 * r.cache_write_5m
        + u.cache_write_1h as f64 * r.cache_write_1h)
        / 1_000_000.0
}

/// Every model of the period, the most dollars first.
pub fn model_lines(s: &Spend) -> Vec<ModelLine> {
    let mut v: Vec<ModelLine> = s
        .models
        .iter()
        .filter(|(_, m)| m.calls > 0 || m.usd > 0.0)
        .map(|(k, m)| line(k, m))
        .collect();
    v.sort_by(|a, b| b.usd.total_cmp(&a.usd).then(a.model.cmp(&b.model)));
    v
}

// ── Who spent ──────────────────────────────────────────────────────────────

/// One subject's spend under one feature.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Who {
    /// The subject as it was given (`pr_acme/web#7`), when the row has it.
    pub name: Option<String>,
    pub usd: f64,
    pub calls: u64,
    pub days: HashSet<NaiveDate>,
}

/// Spend by `(feature, reduced subject)`.
pub type ByWho = BTreeMap<(String, String), Who>;

fn add_who(
    out: &mut ByWho,
    day: NaiveDate,
    f: String,
    key: String,
    name: Option<String>,
    usd: f64,
    calls: u64,
) {
    let e = out.entry((f, key)).or_default();
    e.usd += usd;
    e.calls += calls;
    e.days.insert(day);
    if e.name.is_none() {
        e.name = name;
    }
}

/// Adds an hour row's subjects.
fn add_hour(out: &mut ByWho, day: NaiveDate, item: &Item) {
    for f in crate::token_watch::by_feature(Some(item)).into_keys() {
        for (key, usd, calls) in crate::token_watch::top_subjects(Some(item), &f, usize::MAX) {
            let name = item
                .get(&format!("{}{key}", usage::SUBJECT_NAME_PREFIX))
                .and_then(|v| v.as_s().ok())
                .cloned();
            add_who(out, day, f.clone(), key, name, usd, calls);
        }
    }
}

/// One line of a subjects row: feature, reduced subject, name, dollars, calls.
type Kept = (String, String, Option<String>, f64, u64);

/// A subjects row's list.
fn kept_of(item: &Item) -> Vec<Kept> {
    item.get("who")
        .and_then(|v| v.as_s().ok())
        .and_then(|s| serde_json::from_str(s).ok())
        .unwrap_or_default()
}

/// The subjects row of a finished day, from its hour rows; `None` when no
/// hour names anyone.
pub fn subjects_item(team: &str, day: NaiveDate, hours: &[Item]) -> Option<Item> {
    let mut by = ByWho::new();
    for h in hours {
        add_hour(&mut by, day, h);
    }
    if by.is_empty() {
        return None;
    }
    let list: Vec<Kept> = by
        .into_iter()
        .map(|((f, key), w)| (f, key, w.name, (w.usd * 1e6).round() / 1e6, w.calls))
        .collect();
    let s = |v: String| AttributeValue::S(v);
    Some(HashMap::from([
        ("team_id".to_string(), s(team.to_string())),
        ("period".to_string(), s(subjects_period(day))),
        (
            "who".to_string(),
            s(serde_json::to_string(&list).unwrap_or_default()),
        ),
    ]))
}

/// Who spent in the window, and the first day anyone is named on.
pub fn who_spent(rows: &Rows, w: &Window) -> (ByWho, Option<NaiveDate>) {
    let mut out = ByWho::new();
    let mut first: Option<NaiveDate> = None;
    for d in w.touched() {
        let from = match w.cut {
            Some((c, h)) if c == d => h,
            _ => 0,
        };
        let mut named = false;
        match rows.get(&subjects_period(d)).filter(|_| from == 0) {
            Some(kept) => {
                for (f, key, name, usd, calls) in kept_of(kept) {
                    named = true;
                    add_who(&mut out, d, f, key, name, usd, calls);
                }
            }
            None => {
                for h in from..24 {
                    if let Some(i) = rows.get(&hour_key(d, h)) {
                        named = true;
                        add_hour(&mut out, d, i);
                    }
                }
            }
        }
        if named && first.is_none() {
            first = Some(d);
        }
    }
    (out, first)
}

// ── Reading ────────────────────────────────────────────────────────────────

/// Rows by key, 100 at a time side by side. Keys DynamoDB leaves out are
/// asked for again; a read that can't finish is an error, never a smaller
/// total.
pub async fn read_rows(
    db: &Client,
    table: &str,
    team: &str,
    mut keys: Vec<String>,
) -> Result<Rows, String> {
    keys.sort();
    keys.dedup();
    let one = |chunk: Vec<String>| async move {
        let mut ask: Vec<Item> = chunk
            .into_iter()
            .map(|p| {
                HashMap::from([
                    ("team_id".to_string(), AttributeValue::S(team.to_string())),
                    ("period".to_string(), AttributeValue::S(p)),
                ])
            })
            .collect();
        let mut out: Vec<Item> = Vec::new();
        for attempt in 0..6u64 {
            let req = KeysAndAttributes::builder()
                .set_keys(Some(std::mem::take(&mut ask)))
                .build()
                .map_err(|e| e.to_string())?;
            let res = db
                .batch_get_item()
                .request_items(table, req)
                .send()
                .await
                .map_err(|e| format!("{}", aws_sdk_dynamodb::error::DisplayErrorContext(&e)))?;
            if let Some(items) = res.responses.and_then(|mut r| r.remove(table)) {
                out.extend(items);
            }
            match res.unprocessed_keys.and_then(|mut u| u.remove(table)) {
                Some(left) if !left.keys().is_empty() => ask = left.keys().to_vec(),
                _ => return Ok(out),
            }
            tokio::time::sleep(std::time::Duration::from_millis(40 << attempt)).await;
        }
        Err(format!("{} usage rows could not be read", ask.len()))
    };
    let parts = futures::future::try_join_all(keys.chunks(100).map(|c| one(c.to_vec()))).await?;
    Ok(parts
        .into_iter()
        .flatten()
        .filter_map(|i| {
            let p = i.get("period")?.as_s().ok()?.clone();
            Some((p, i))
        })
        .collect())
}

/// A month the picker offers.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct MonthSpend {
    pub month: String,
    pub tokens: u64,
    /// False for a month that has only its token total.
    pub detailed: bool,
}

/// Every month with tokens, newest first.
pub async fn months(db: &Client, table: &str, team: &str) -> Result<Vec<MonthSpend>, String> {
    let s = |v: &str| AttributeValue::S(v.to_string());
    // Month rows are the only ones whose key starts with a digit.
    let out = db
        .query()
        .table_name(table)
        .key_condition_expression("team_id = :t AND period BETWEEN :a AND :b")
        .expression_attribute_values(":t", s(team))
        .expression_attribute_values(":a", s("2000-01"))
        .expression_attribute_values(":b", s("2999-12"))
        .projection_expression("period, model_calls, total_tokens_in, total_tokens_out, cache_read_tokens, cache_write_tokens")
        .scan_index_forward(false)
        .limit(MAX_MONTHS)
        .send()
        .await
        .map_err(|e| format!("{}", aws_sdk_dynamodb::error::DisplayErrorContext(&e)))?;
    Ok(months_of(out.items()))
}

fn months_of(items: &[Item]) -> Vec<MonthSpend> {
    items
        .iter()
        .filter_map(|i| {
            let month = i.get("period")?.as_s().ok()?.clone();
            Period::parse(&month)?;
            let tokens = usage::total_slice(i).total();
            (tokens > 0).then(|| MonthSpend {
                month,
                tokens,
                detailed: by_call(i),
            })
        })
        .collect()
}

/// Everything one view of a period is made from.
#[derive(Debug, Clone)]
pub struct View {
    /// False for a month that has only its token total: then `spend` holds
    /// that and no dollars.
    pub detailed: bool,
    pub spend: Spend,
    pub window: Window,
    pub compare: Option<Compare>,
    /// Days of the month that have passed, today included, and its length.
    pub month_days: Option<(i64, i64)>,
    pub who: ByWho,
    /// The first day runs and pull requests are named on, when the period
    /// has spend from before it.
    pub who_since: Option<NaiveDate>,
    /// Today's spend by feature and the days before it (UTC), for the daily
    /// limits. Empty for a month that is over.
    pub today: BTreeMap<String, crate::token_watch::Spend>,
    pub past: Vec<BTreeMap<String, crate::token_watch::Spend>>,
}

/// Keys of the hour rows of `d`.
fn hours_of(d: NaiveDate) -> impl Iterator<Item = String> {
    (0..24).map(move |h| hour_key(d, h))
}

/// Reads one period: one round of keys, and a second for finished days whose
/// spenders are not kept in a row of their own yet.
pub async fn load(
    db: &Client,
    table: &str,
    team: &str,
    period: Period,
    since: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> Result<View, String> {
    let today = now.date_naive();
    let this_month = today.with_day(1).unwrap_or(today);
    let (mut w, month) = match period {
        Period::Month(first) => {
            let last = (next_month(first) - Duration::days(1)).min(today);
            let w = Window::utc_days(last, (last - first).num_days(), UtcWhy::Month);
            (w, Some(first))
        }
        p => (window(p, now, since), None),
    };
    let current = month.is_none_or(|m| m == this_month);

    let mut keys: Vec<String> = Vec::new();
    if let Some(first) = month {
        let before = month_before(first);
        keys.push(month_key(first));
        keys.push(month_key(before));
        keys.extend((0..days_in(before)).map(|i| day_key(before + Duration::days(i))));
    } else {
        keys.extend(w.touched().into_iter().map(day_key));
    }
    if current {
        let back = crate::token_watch::BASELINE_DAYS as i64;
        keys.extend((0..=back).map(|i| day_key(today - Duration::days(i))));
    }
    if let Some((d, _)) = w.cut {
        keys.extend(hours_of(d));
    }
    // Who spent: a finished day's own row; today's hours.
    keys.extend(w.touched().into_iter().map(subjects_period));
    if w.days.contains(&today) {
        keys.extend(hours_of(today));
    }
    let mut rows = read_rows(db, table, team, keys).await?;

    if let Some((d, _)) = w.cut {
        if !hours_complete(&rows, d, today) {
            let back = if period == Period::Today { 0 } else { 6 };
            w = Window::utc_days(today, back, UtcWhy::HoursNotKept);
        }
    }
    // Days that finished but have no row of their own yet: their hours.
    let oldest_hour = today - Duration::days(usage::HOUR_ROW_DAYS);
    let unnamed: Vec<NaiveDate> = w
        .touched()
        .into_iter()
        .filter(|d| *d != today && !rows.contains_key(&subjects_period(*d)))
        .collect();
    let mut more: Vec<String> = unnamed
        .iter()
        .rev()
        .filter(|d| **d > oldest_hour)
        .take(MAX_HOURLY_DAYS)
        .flat_map(|d| hours_of(*d))
        .collect();
    // And whether the rest spent at all.
    more.extend(unnamed.iter().map(|d| day_key(*d)));
    more.retain(|k| !rows.contains_key(k));
    if !more.is_empty() {
        rows.extend(read_rows(db, table, team, more).await?);
    }

    let mut spend = Spend::default();
    let mut detailed = true;
    match month {
        Some(first) => {
            if let Some(i) = rows.get(&month_key(first)) {
                spend.add(i);
                detailed = by_call(i) || spend.tokens == 0;
                if !detailed {
                    spend = Spend {
                        tokens: spend.tokens,
                        ..Default::default()
                    };
                }
            }
        }
        None => spend = window_spend(&rows, &w),
    }
    let month_days = month.map(|m| (w.days.len() as i64, days_in(m)));
    let compare = month
        .zip(month_days)
        .filter(|_| detailed)
        .and_then(|(m, (gone, _))| compare(&rows, m, gone));
    let (who, first_named) = who_spent(&rows, &w);
    let spent_before = |d: NaiveDate| {
        w.touched().iter().any(|x| {
            *x < d
                && rows
                    .get(&day_key(*x))
                    .is_some_and(|i| num(i, "total_cost_usd") > 0.0)
        })
    };
    let who_since = first_named.filter(|d| spent_before(*d));
    let day = |back: i64| {
        crate::token_watch::by_feature(rows.get(&day_key(today - Duration::days(back))))
    };
    let (today_spend, past) = if current {
        let back = crate::token_watch::BASELINE_DAYS as i64;
        (day(0), (1..=back).map(day).collect())
    } else {
        Default::default()
    };
    Ok(View {
        detailed,
        spend,
        window: w,
        compare,
        month_days,
        who,
        who_since,
        today: today_spend,
        past,
    })
}

/// Keeps who spent on each finished day that still has its hour rows and no
/// row of its own. Returns the days written.
pub async fn keep_subject_days(
    db: &Client,
    table: &str,
    team: &str,
    now: DateTime<Utc>,
) -> Result<Vec<NaiveDate>, String> {
    let today = now.date_naive();
    let days: Vec<NaiveDate> = (1..usage::HOUR_ROW_DAYS)
        .map(|b| today - Duration::days(b))
        .collect();
    let have = read_rows(
        db,
        table,
        team,
        days.iter().map(|d| subjects_period(*d)).collect(),
    )
    .await?;
    let mut done = Vec::new();
    // A few days at a time: the first run has five weeks to read.
    let missing: Vec<NaiveDate> = days
        .into_iter()
        .filter(|d| !have.contains_key(&subjects_period(*d)))
        .collect();
    for chunk in missing.chunks(4) {
        let keys = chunk.iter().flat_map(|d| hours_of(*d)).collect();
        let rows = read_rows(db, table, team, keys).await?;
        for d in chunk {
            let hours: Vec<Item> = hours_of(*d).filter_map(|k| rows.get(&k).cloned()).collect();
            let Some(item) = subjects_item(team, *d, &hours) else {
                continue;
            };
            db.put_item()
                .table_name(table)
                .set_item(Some(item))
                .send()
                .await
                .map_err(|e| format!("{}", aws_sdk_dynamodb::error::DisplayErrorContext(&e)))?;
            done.push(*d);
        }
    }
    Ok(done)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::usage::{BilledTo, CallRecord};
    use chrono::TimeZone;

    fn d(s: &str) -> NaiveDate {
        NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap()
    }

    fn at(s: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
    }

    /// One call, added to the rows the recorder writes for it.
    fn call(rows: &mut Rows, when: &str, f: &str, model: &str, subject: &str, u: CallUsage) {
        let when = at(when);
        let rec = CallRecord {
            call_id: "c".into(),
            team_id: "t".into(),
            at_ms: when.timestamp_millis(),
            feature: f.into(),
            model: model.into(),
            billed_to: BilledTo::Team,
            estimated: false,
            usage: u,
            tag: String::new(),
            run_id: String::new(),
            subject: subject.into(),
            agent: None,
        };
        let mut apply = |period: String, (names, values): (_, _)| {
            let names: HashMap<String, String> = names;
            let values: HashMap<String, AttributeValue> = values;
            let row = rows.entry(period.clone()).or_default();
            row.insert("period".into(), AttributeValue::S(period));
            for (n, attr) in names {
                let v = match n.strip_prefix("#a") {
                    Some(rest) => format!(":v{rest}"),
                    None => format!(":{}", &n[1..]),
                };
                match &values[&v] {
                    AttributeValue::N(x) => {
                        let sum = num(row, &attr) + x.parse::<f64>().unwrap();
                        row.insert(attr, AttributeValue::N(format!("{sum:.9}")));
                    }
                    other => {
                        row.insert(attr, other.clone());
                    }
                }
            }
        };
        let (_, n, v) = usage::record_expression(&rec, false);
        for p in usage::periods(when) {
            apply(p, (n.clone(), v.clone()));
        }
        let (_, n, v) = usage::hour_expression(&rec, false);
        apply(usage::hour_period(when), (n, v));
    }

    fn tokens(input: u64, output: u64) -> CallUsage {
        CallUsage {
            uncached_input: input,
            output,
            ..Default::default()
        }
    }

    const OPUS: &str = "claude-opus-5-5";
    const SONNET: &str = "claude-sonnet-5-5";

    #[test]
    fn a_period_is_read_from_its_word() {
        assert_eq!(Period::parse("today"), Some(Period::Today));
        assert_eq!(Period::parse("week"), Some(Period::Week));
        assert_eq!(
            Period::parse("2026-02"),
            Some(Period::Month(d("2026-02-01")))
        );
        for bad in ["", "2026-13", "2026-2", "all", "2026-02-01", "ALL_TIM"] {
            assert_eq!(Period::parse(bad), None, "{bad}");
        }
    }

    #[test]
    fn days_are_the_viewers_own_when_the_hours_allow_it() {
        let now = at("2026-12-10T21:30:00Z");
        // New York: the day began at 05:00 UTC.
        let w = window(Period::Today, now, Some(at("2026-12-10T05:00:00Z")));
        assert_eq!(w.cut, Some((d("2026-12-10"), 5)));
        assert!(w.days.is_empty());
        assert_eq!(w.utc, None);
        // Tokyo is a date ahead: its today began at 15:00 UTC.
        let w = window(Period::Today, now, Some(at("2026-12-10T15:00:00Z")));
        assert_eq!(w.cut, Some((d("2026-12-10"), 15)));
        // Los Angeles in the evening there: the UTC day has turned.
        let late = at("2026-12-11T03:00:00Z");
        let w = window(Period::Today, late, Some(at("2026-12-10T08:00:00Z")));
        assert_eq!(w.cut, Some((d("2026-12-10"), 8)));
        assert_eq!(w.days, vec![d("2026-12-11")]);
        // A week is six days and today.
        let w = window(Period::Week, now, Some(at("2026-12-04T05:00:00Z")));
        assert_eq!(w.cut, Some((d("2026-12-04"), 5)));
        assert_eq!(w.days.len(), 6);
        assert_eq!(*w.days.last().unwrap(), d("2026-12-10"));
        // London in winter is UTC: whole days.
        let w = window(Period::Today, now, Some(at("2026-12-10T00:00:00Z")));
        assert_eq!((w.cut, w.days), (None, vec![d("2026-12-10")]));
    }

    #[test]
    fn days_fall_back_to_utc_and_say_why() {
        let now = at("2026-12-10T21:30:00Z");
        let w = window(Period::Week, now, None);
        assert_eq!(w.utc, Some(UtcWhy::NotGiven));
        assert_eq!(w.days.len(), 7);
        // India's midnight is on the half hour.
        let w = window(Period::Today, now, Some(at("2026-12-10T18:30:00Z")));
        assert_eq!(w.utc, Some(UtcWhy::PartHour));
        // Not a midnight of today: not trusted.
        for bad in ["2026-12-08T05:00:00Z", "2026-12-11T05:00:00Z"] {
            let w = window(Period::Today, now, Some(at(bad)));
            assert_eq!(w.utc, Some(UtcWhy::NotGiven), "{bad}");
            assert_eq!(w.days, vec![d("2026-12-10")]);
        }
    }

    #[test]
    fn a_window_adds_up_the_same_by_feature_by_model_and_in_total() {
        let mut rows = Rows::new();
        // Before the viewer's midnight: not today's.
        call(
            &mut rows,
            "2026-12-10T03:10:00Z",
            "review",
            OPUS,
            "pr_acme/web#7",
            tokens(1_000_000, 0),
        );
        call(
            &mut rows,
            "2026-12-10T05:00:00Z",
            "review",
            OPUS,
            "pr_acme/web#7",
            tokens(500_000, 10_000),
        );
        call(
            &mut rows,
            "2026-12-10T14:00:00Z",
            "run",
            SONNET,
            "run_01ABC",
            tokens(1_000_000, 100_000),
        );
        let now = at("2026-12-10T21:00:00Z");
        let w = window(Period::Today, now, Some(at("2026-12-10T05:00:00Z")));
        assert!(hours_complete(&rows, d("2026-12-10"), d("2026-12-10")));
        let s = window_spend(&rows, &w);
        assert_eq!(s.calls, 2);
        assert!((s.usd - (2.2 + 3.0)).abs() < 1e-6, "{}", s.usd);
        let features: f64 = s.features.values().map(|x| x.usd).sum();
        let lines = model_lines(&s);
        let models: f64 = lines.iter().map(|x| x.usd).sum();
        assert!((features - s.usd).abs() < 1e-6 && (models - s.usd).abs() < 1e-6);
        assert_eq!(s.not_split_usd(), 0.0);
        assert_eq!(lines[0].model, SONNET);
        assert!(lines
            .iter()
            .all(|l| l.in_price_list && !l.priced_differently));
        // The UTC day holds the early call too.
        let utc = window(Period::Today, now, None);
        assert_eq!(window_spend(&rows, &utc).calls, 3);
    }

    #[test]
    fn a_day_whose_hours_are_gone_is_not_cut() {
        let mut rows = Rows::new();
        call(
            &mut rows,
            "2026-12-04T12:00:00Z",
            "run",
            OPUS,
            "",
            tokens(10, 10),
        );
        let today = d("2026-12-10");
        assert!(hours_complete(&rows, d("2026-12-04"), today));
        rows.remove("HOUR#2026-12-04T12");
        assert!(!hours_complete(&rows, d("2026-12-04"), today));
        // A day with no calls has nothing to miss.
        assert!(hours_complete(&rows, d("2026-12-05"), today));
    }

    #[test]
    fn a_month_is_held_against_the_same_days_of_the_one_before() {
        let mut rows = Rows::new();
        for (day, m) in [("01", 1), ("09", 2), ("10", 3), ("25", 4)] {
            call(
                &mut rows,
                &format!("2026-11-{day}T12:00:00Z"),
                "run",
                OPUS,
                "",
                tokens(m * 1_000_000, 0),
            );
        }
        let c = compare(&rows, d("2026-12-01"), 10).unwrap();
        assert_eq!((c.month.as_str(), c.days), ("2026-11", 10));
        assert!((c.usd.unwrap() - 24.0).abs() < 1e-6, "days 1, 9 and 10");
        // A month longer than the one before: all of the one before.
        let c = compare(&rows, d("2026-12-01"), 31).unwrap();
        assert_eq!(c.days, 30);
        assert!((c.usd.unwrap() - 40.0).abs() < 1e-6);
        // Days missing from the month before: no number, and no guess.
        rows.remove("DAY#2026-11-01");
        assert_eq!(compare(&rows, d("2026-12-01"), 10).unwrap().usd, None);
        // Nothing before: nothing said.
        assert_eq!(compare(&rows, d("2026-11-01"), 10), None);
    }

    #[test]
    fn months_know_their_length_and_the_one_before() {
        assert_eq!(days_in(d("2026-02-01")), 28);
        assert_eq!(days_in(d("2028-02-01")), 29);
        assert_eq!(days_in(d("2026-12-01")), 31);
        assert_eq!(month_before(d("2026-01-01")), d("2025-12-01"));
        assert_eq!(next_month(d("2026-12-01")), d("2027-01-01"));
    }

    #[test]
    fn spend_from_before_features_were_counted_is_kept_apart() {
        let mut rows = Rows::new();
        call(
            &mut rows,
            "2026-10-20T12:00:00Z",
            "run",
            OPUS,
            "",
            tokens(1_000_000, 0),
        );
        let row = rows.get_mut("2026-10").unwrap();
        row.insert("total_cost_usd".into(), AttributeValue::N("9.5".into()));
        let mut s = Spend::default();
        s.add(&rows["2026-10"]);
        assert!((s.not_split_usd() - 5.5).abs() < 1e-6);
    }

    #[test]
    fn a_model_line_says_when_today_prices_do_not_give_its_dollars() {
        let mut m = ModelUse {
            tokens_in: 1_000_000,
            cache_write: 2_000_000,
            cache_write_5m: 1_000_000,
            calls: 3,
            usd: 14.0,
            ..Default::default()
        };
        let l = line(OPUS, &m);
        assert_eq!(l.cache_write_unsplit, 1_000_000);
        assert!(!l.priced_differently, "4 + 5 + 5");
        m.usd = 12.0;
        assert!(line(OPUS, &m).priced_differently);
        // A model the list doesn't have is costed at the highest price, and
        // says it isn't listed.
        let l = line("claude-next-9", &m);
        assert!(!l.in_price_list);
        assert_eq!(l.price, usage::most_expensive_rates());
    }

    #[test]
    fn who_spent_is_the_same_from_hours_and_from_the_days_own_row() {
        let mut rows = Rows::new();
        for h in ["01", "13"] {
            call(
                &mut rows,
                &format!("2026-12-08T{h}:00:00Z"),
                "review",
                OPUS,
                "pr_Acme/web_app#7",
                tokens(1_000_000, 0),
            );
        }
        call(
            &mut rows,
            "2026-12-09T09:00:00Z",
            "run",
            OPUS,
            "run_01ABC",
            tokens(1_000_000, 0),
        );
        let w = Window::utc_days(d("2026-12-09"), 1, UtcWhy::NotGiven);
        let (from_hours, first) = who_spent(&rows, &w);
        assert_eq!(first, Some(d("2026-12-08")));
        let pr = &from_hours[&("review".to_string(), "pr_acme_web_app_7".to_string())];
        assert_eq!(pr.name.as_deref(), Some("pr_Acme/web_app#7"));
        assert_eq!((pr.calls, pr.days.len()), (2, 1));
        // Kept as the day's own row, and the hours gone.
        let day = d("2026-12-08");
        let hours: Vec<Item> = hours_of(day).filter_map(|k| rows.remove(&k)).collect();
        let item = subjects_item("t", day, &hours).unwrap();
        rows.insert(subjects_period(day), item);
        let (from_row, _) = who_spent(&rows, &w);
        assert_eq!(from_row, from_hours);
        // A day nobody is named on writes nothing.
        assert_eq!(subjects_item("t", day, &[]), None);
    }

    #[test]
    fn a_month_from_before_calls_were_counted_has_only_its_tokens() {
        let row = |p: &str, calls: &str, tokens: &str| {
            Item::from([
                ("period".to_string(), AttributeValue::S(p.into())),
                ("model_calls".to_string(), AttributeValue::N(calls.into())),
                (
                    "total_tokens_in".to_string(),
                    AttributeValue::N(tokens.into()),
                ),
                ("total_cost_usd".to_string(), AttributeValue::N("3".into())),
            ])
        };
        let rows = [
            row("2026-12", "4", "90"),
            row("2026-11", "0", "70"),
            row("2026-10", "0", "0"),
        ];
        let got = months_of(&rows);
        let names: Vec<(&str, bool)> = got.iter().map(|m| (m.month.as_str(), m.detailed)).collect();
        // One with no tokens is not offered at all.
        assert_eq!(names, [("2026-12", true), ("2026-11", false)]);
        // Its dollars are never held against another month's.
        let rows = Rows::from([("2026-11".to_string(), rows[1].clone())]);
        assert_eq!(compare(&rows, d("2026-12-01"), 10).unwrap().usd, None);
    }

    #[test]
    fn an_hour_key_is_the_recorders() {
        let t = Utc.with_ymd_and_hms(2026, 12, 9, 4, 0, 0).unwrap();
        assert_eq!(hour_key(t.date_naive(), 4), usage::hour_period(t));
        assert_eq!(day_key(t.date_naive()), usage::periods(t)[2]);
        assert_eq!(month_key(t.date_naive()), usage::periods(t)[0]);
    }
}
