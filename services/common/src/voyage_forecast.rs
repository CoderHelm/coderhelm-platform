//! The voyage's honest forecast: a likely date and an 8-in-10 date, never
//! one date.
//!
//! - **Below [`OWN_PACE_MIN`] merged items** the voyage has too little pace
//!   of its own, so each open item takes a time drawn from the team's last
//!   [`TEAM_SAMPLES`] merged items of the same size (any size when there are
//!   too few of that one), the items are laid into the voyage's lanes in
//!   their order, and the page says the forecast is the team's.
//! - **From [`OWN_PACE_MIN`] merged items** a Monte Carlo draws each coming
//!   working day's merges from the voyage's own past days (ActionableAgile's
//!   "how long"), and each merge may add an item at the voyage's own split
//!   rate (Magennis), so growth is in the dates and not a surprise later.
//!
//! Working days skip Saturdays, Sundays and the team's quiet days. The
//! generator is seeded ([`seed_of`] the voyage id in use, a fixed seed in
//! tests), so the same facts always give the same dates.
//!
//! Besides the dates: the burn-up curve with its 1-in-10 to 9-in-10 band,
//! what moved the forecast since the last one, the one item most likely to
//! slip (the head of the longest chain still open), and the health against
//! a target date.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{Datelike, Duration, NaiveDate, Weekday};

use crate::voyage::{
    CurvePoint, Forecast, Health, Item, ItemState, Size, Slip, StateCounts, VoyageState,
};

/// Merged items before the voyage's own pace is used.
pub const OWN_PACE_MIN: u32 = 5;
/// The team's merged items the team basis reads, newest first.
pub const TEAM_SAMPLES: usize = 40;
/// Same-size samples needed before other sizes are left out.
pub const SAME_SIZE_MIN: usize = 8;
/// Trials of the Monte Carlo.
pub const TRIALS: usize = 1_000;
/// The forecast never looks further than this many working days.
pub const HORIZON_DAYS: usize = 260;
/// Working days per item when the team has merged nothing yet: CoderHelm's
/// starting guess, said as such.
pub fn starting_guess(size: Size) -> f64 {
    match size {
        Size::Small => 1.0,
        Size::Medium => 2.0,
        Size::Large => 4.0,
    }
}

/// One of the team's merged items: its size and the working days it took
/// from start to merge.
#[derive(Debug, Clone, PartialEq)]
pub struct TeamSample {
    pub size: Size,
    pub days: f64,
}

/// Everything the forecast reads.
#[derive(Debug, Clone)]
pub struct Inputs<'a> {
    pub state: VoyageState,
    pub items: &'a [Item],
    /// The date each merged item merged (team time zone), by item id.
    pub merged_on: BTreeMap<String, NaiveDate>,
    /// The voyage's first working day.
    pub start: NaiveDate,
    pub today: NaiveDate,
    /// The team's quiet days (holidays, a company week off).
    pub quiet: BTreeSet<NaiveDate>,
    /// The team's last merged items, newest first (only the first
    /// [`TEAM_SAMPLES`] are read).
    pub team: &'a [TeamSample],
    /// At most this many items at once.
    pub parallel: u8,
    /// Items at the start (for the split rate).
    pub at_start: u32,
    pub target: Option<NaiveDate>,
    /// The forecast as last shown, for "what moved it".
    pub previous: Option<&'a Forecast>,
    /// Item ids that are stuck now, with a short reason ("its checks failed
    /// 3 times on a test it doesn't touch").
    pub stuck: BTreeMap<String, String>,
    pub seed: u64,
}

// ── The generator ───────────────────────────────────────────────────────────

/// SplitMix64: small, fast and the same everywhere.
#[derive(Debug, Clone)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Rng {
        Rng(seed)
    }
    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    /// In `0..n` (n > 0).
    pub fn below(&mut self, n: usize) -> usize {
        (self.next_u64() % n.max(1) as u64) as usize
    }
    /// In `[0, 1)`.
    pub fn unit(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }
}

/// A stable seed for a voyage, so a page shows the same dates on every load
/// until a fact changes.
pub fn seed_of(voyage_id: &str) -> u64 {
    // FNV-1a.
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in voyage_id.bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

// ── Working days ────────────────────────────────────────────────────────────

pub fn is_working(d: NaiveDate, quiet: &BTreeSet<NaiveDate>) -> bool {
    !matches!(d.weekday(), Weekday::Sat | Weekday::Sun) && !quiet.contains(&d)
}

/// The working day `n` working days after `from` (0: `from` itself when it
/// is a working day, else the next one).
pub fn add_working(from: NaiveDate, n: usize, quiet: &BTreeSet<NaiveDate>) -> NaiveDate {
    let mut d = from;
    while !is_working(d, quiet) {
        d += Duration::days(1);
    }
    let mut left = n;
    while left > 0 {
        d += Duration::days(1);
        if is_working(d, quiet) {
            left -= 1;
        }
    }
    d
}

/// Working days from `from` to `to`, both counted.
pub fn working_between(from: NaiveDate, to: NaiveDate, quiet: &BTreeSet<NaiveDate>) -> u32 {
    let mut n = 0;
    let mut d = from;
    while d <= to {
        if is_working(d, quiet) {
            n += 1;
        }
        d += Duration::days(1);
    }
    n
}

fn month(m: u32) -> &'static str {
    [
        "January",
        "February",
        "March",
        "April",
        "May",
        "June",
        "July",
        "August",
        "September",
        "October",
        "November",
        "December",
    ][(m.clamp(1, 12) - 1) as usize]
}

/// "Tuesday 22 December".
pub fn long_date(d: NaiveDate) -> String {
    format!("{} {} {}", d.format("%A"), d.day(), month(d.month()))
}

/// "Tue 22 Dec".
pub fn short_date(d: NaiveDate) -> String {
    d.format("%a %-d %b").to_string()
}

/// "24 to 31 December count as quiet days." for the quiet weekdays between
/// `from` and `to`, in runs; empty when there are none.
pub fn quiet_text(quiet: &BTreeSet<NaiveDate>, from: NaiveDate, to: NaiveDate) -> String {
    let days: Vec<NaiveDate> = quiet
        .range(from..=to)
        .copied()
        .filter(|d| !matches!(d.weekday(), Weekday::Sat | Weekday::Sun))
        .collect();
    if days.is_empty() {
        return String::new();
    }
    // Runs, letting a weekend join two quiet weekdays.
    let mut runs: Vec<(NaiveDate, NaiveDate)> = Vec::new();
    for d in days {
        match runs.last_mut() {
            Some((_, end)) if (*end + Duration::days(1)..d).all_days_off(quiet) => *end = d,
            _ => runs.push((d, d)),
        }
    }
    let one = |(a, b): (NaiveDate, NaiveDate)| {
        if a == b {
            format!("{} {}", a.day(), month(a.month()))
        } else if a.month() == b.month() {
            format!("{} to {} {}", a.day(), b.day(), month(b.month()))
        } else {
            format!(
                "{} {} to {} {}",
                a.day(),
                month(a.month()),
                b.day(),
                month(b.month())
            )
        }
    };
    let parts: Vec<String> = runs.into_iter().map(one).collect();
    let (list, verb) = if parts.len() == 1 {
        (parts[0].clone(), "counts")
    } else {
        let (last, rest) = parts.split_last().unwrap_or((&parts[0], &[]));
        (format!("{} and {last}", rest.join(", ")), "count")
    };
    let verb = if parts.len() == 1 && list.contains(" to ") {
        "count"
    } else {
        verb
    };
    format!(
        "{list} {verb} as {}.",
        if parts.len() == 1 && !list.contains(" to ") {
            "a quiet day"
        } else {
            "quiet days"
        }
    )
}

trait AllOff {
    fn all_days_off(self, quiet: &BTreeSet<NaiveDate>) -> bool;
}

impl AllOff for std::ops::Range<NaiveDate> {
    /// Every day in the range is a weekend or quiet (an empty range is).
    fn all_days_off(self, quiet: &BTreeSet<NaiveDate>) -> bool {
        let mut d = self.start;
        while d < self.end {
            if is_working(d, quiet) {
                return false;
            }
            d += Duration::days(1);
        }
        true
    }
}

// ── Counts and the chain ────────────────────────────────────────────────────

pub fn counts(items: &[Item]) -> StateCounts {
    let mut c = StateCounts::default();
    for i in items {
        match i.state {
            // Done is done: closed in Jira counts as merged too; done_in_jira
            // only says how many of the merged ones were closed there.
            ItemState::Merged => {
                c.merged += 1;
                if i.done_in_jira() {
                    c.done_in_jira += 1;
                }
            }
            ItemState::Running | ItemState::InReview => c.running += 1,
            ItemState::Stuck | ItemState::Failed | ItemState::Reverted => c.stuck += 1,
            ItemState::NeedsAnswer | ItemState::AwaitingApproval => c.needs_answer += 1,
            ItemState::Waiting | ItemState::Ready => c.waiting += 1,
            ItemState::NotStarted | ItemState::Draft => c.not_started += 1,
            ItemState::Dropped => c.dropped += 1,
        }
    }
    c
}

fn open(i: &Item) -> bool {
    !i.state.is_finished()
}

/// Dependencies inside this voyage only (a `voyage/item` wait is another
/// voyage's, shown as a cross-voyage wait instead).
fn inner_deps(i: &Item) -> impl Iterator<Item = &str> {
    i.depends_on
        .iter()
        .map(|d| d.item.as_str())
        .filter(|d| !d.contains('/'))
}

/// The longest chain of open items by expected working days, first to last.
/// Cycles (which the order store refuses) are cut, never looped.
pub fn longest_chain(items: &[Item], days: &dyn Fn(&Item) -> f64) -> Vec<String> {
    let by_id: BTreeMap<&str, &Item> = items
        .iter()
        .filter(|i| open(i))
        .map(|i| (i.id.as_str(), i))
        .collect();
    // best[id] = (length ending at id, previous id)
    let mut best: BTreeMap<String, (f64, Option<String>)> = BTreeMap::new();
    fn walk(
        id: &str,
        by_id: &BTreeMap<&str, &Item>,
        best: &mut BTreeMap<String, (f64, Option<String>)>,
        on_path: &mut BTreeSet<String>,
        days: &dyn Fn(&Item) -> f64,
    ) -> f64 {
        if let Some((l, _)) = best.get(id) {
            return *l;
        }
        let Some(item) = by_id.get(id) else {
            return 0.0;
        };
        if !on_path.insert(id.to_string()) {
            return 0.0;
        }
        let mut top = (0.0, None);
        for d in inner_deps(item) {
            if by_id.contains_key(d) && !on_path.contains(d) {
                let l = walk(d, by_id, best, on_path, days);
                if l > top.0 {
                    top = (l, Some(d.to_string()));
                }
            }
        }
        on_path.remove(id);
        let len = top.0 + days(item);
        best.insert(id.to_string(), (len, top.1));
        len
    }
    let ids: Vec<&str> = by_id.keys().copied().collect();
    for id in &ids {
        walk(id, &by_id, &mut best, &mut BTreeSet::new(), days);
    }
    // The end with the longest chain; ties go to the item placed first.
    let pos = |id: &str| items.iter().position(|i| i.id == id).unwrap_or(usize::MAX);
    let Some(end) = best
        .iter()
        .max_by(|a, b| {
            a.1 .0
                .partial_cmp(&b.1 .0)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| pos(b.0).cmp(&pos(a.0)))
        })
        .map(|(k, _)| k.clone())
    else {
        return Vec::new();
    };
    let mut chain = vec![end.clone()];
    let mut at = end;
    while let Some((_, Some(prev))) = best.get(&at) {
        if chain.contains(prev) {
            break;
        }
        chain.push(prev.clone());
        at = prev.clone();
    }
    chain.reverse();
    chain
}

/// The one open item most likely to slip, and why: a stuck item on the
/// longest chain first, then the chain's first item not yet running.
pub fn likely_to_slip(
    items: &[Item],
    chain: &[String],
    stuck: &BTreeMap<String, String>,
) -> Option<Slip> {
    let item = |id: &str| items.iter().find(|i| i.id == id);
    let waiting_on = |id: &str| {
        items
            .iter()
            .filter(|i| open(i) && inner_deps(i).any(|d| d == id))
            .count()
    };
    let make = |i: &Item, why: String| Slip {
        item_id: i.id.clone(),
        item_key: i.key.clone(),
        title: i.title.clone(),
        why,
    };
    let after = |id: &str| match waiting_on(id) {
        0 => String::new(),
        1 => "; 1 item waits on it".to_string(),
        n => format!("; {n} items wait on it"),
    };
    if let Some(i) = chain
        .iter()
        .filter_map(|id| item(id))
        .find(|i| stuck.contains_key(&i.id))
    {
        let why = format!("on the longest chain; {}", stuck[&i.id]);
        return Some(make(i, why));
    }
    if let Some(i) = items.iter().find(|i| open(i) && stuck.contains_key(&i.id)) {
        let why = format!("{}{}", stuck[&i.id], after(&i.id));
        return Some(make(i, why));
    }
    let i = chain
        .iter()
        .filter_map(|id| item(id))
        .find(|i| !matches!(i.state, ItemState::Running | ItemState::InReview))
        .or_else(|| chain.first().and_then(|id| item(id)))?;
    let why = if chain.len() > 1 {
        format!(
            "on the longest chain: {} items in a row{}",
            chain.len(),
            after(&i.id)
        )
    } else {
        format!("the largest item still open{}", after(&i.id))
    };
    Some(make(i, why))
}

// ── The two simulations ─────────────────────────────────────────────────────

fn pct(sorted: &[usize], p: f64) -> usize {
    if sorted.is_empty() {
        return 0;
    }
    let i = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[i.min(sorted.len() - 1)]
}

fn pct_f(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let i = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[i.min(sorted.len() - 1)]
}

/// The team's samples a size draws from: the same size when there are
/// enough, else every size.
fn pool(team: &[TeamSample], size: Size) -> Vec<f64> {
    let recent = &team[..team.len().min(TEAM_SAMPLES)];
    let same: Vec<f64> = recent
        .iter()
        .filter(|s| s.size == size)
        .map(|s| s.days.max(0.25))
        .collect();
    if same.len() >= SAME_SIZE_MIN {
        return same;
    }
    recent.iter().map(|s| s.days.max(0.25)).collect()
}

/// One trial of the team basis: each open item's draw laid into `parallel`
/// lanes in the order the items wait on each other. Returns the working-day
/// offset (from today, 1 = end of today) each open item finishes at.
fn team_trial(
    open: &[&Item],
    pools: &std::collections::HashMap<Size, Vec<f64>>,
    parallel: usize,
    rng: &mut Rng,
) -> Vec<f64> {
    let draw = |i: &Item, rng: &mut Rng| -> f64 {
        let p = &pools[&i.size];
        let base = if p.is_empty() {
            starting_guess(i.size)
        } else {
            p[rng.below(p.len())]
        };
        // An item already running is about half done.
        if matches!(i.state, ItemState::Running | ItemState::InReview) {
            base * 0.5
        } else {
            base
        }
    };
    let idx: BTreeMap<&str, usize> = open
        .iter()
        .enumerate()
        .map(|(n, i)| (i.id.as_str(), n))
        .collect();
    let mut finish = vec![f64::NAN; open.len()];
    let mut lanes = vec![0.0f64; parallel.max(1)];
    let mut done = 0;
    let mut guard = 0;
    while done < open.len() && guard <= open.len() {
        guard += 1;
        let mut progressed = false;
        for (n, i) in open.iter().enumerate() {
            if !finish[n].is_nan() {
                continue;
            }
            let deps: Vec<usize> = inner_deps(i).filter_map(|d| idx.get(d).copied()).collect();
            if deps.iter().any(|d| finish[*d].is_nan()) {
                continue;
            }
            let ready = deps.iter().map(|d| finish[*d]).fold(0.0, f64::max);
            let (lane, free) = lanes
                .iter()
                .copied()
                .enumerate()
                .min_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal))
                .unwrap_or((0, 0.0));
            let start = ready.max(free);
            finish[n] = start + draw(i, rng);
            lanes[lane] = finish[n];
            done += 1;
            progressed = true;
        }
        if !progressed {
            // A wait on itself: lay the rest one after another.
            for (n, i) in open.iter().enumerate() {
                if finish[n].is_nan() {
                    let free = lanes.iter().copied().fold(f64::MAX, f64::min);
                    finish[n] = free + draw(i, rng);
                    lanes[0] = finish[n];
                    done += 1;
                }
            }
        }
    }
    finish
}

/// What one way of forecasting gives: the working day (offset from today,
/// 0 = today) the last item lands on in each trial, and the cumulative merged
/// count at the end of each future working day, per trial.
struct Sim {
    end_days: Vec<usize>,
    /// `curves[d]` = every trial's merged count at the end of day offset `d`.
    curves: Vec<Vec<f64>>,
}

fn team_sim(inp: &Inputs, merged_now: u32, rng: &mut Rng) -> Sim {
    let open: Vec<&Item> = inp.items.iter().filter(|i| open(i)).collect();
    let pools: std::collections::HashMap<Size, Vec<f64>> = [Size::Small, Size::Medium, Size::Large]
        .into_iter()
        .map(|s| (s, pool(inp.team, s)))
        .collect();
    let mut end_days = Vec::with_capacity(TRIALS);
    let mut finishes = Vec::with_capacity(TRIALS);
    for _ in 0..TRIALS {
        let f = team_trial(&open, &pools, inp.parallel as usize, rng);
        let end = f.iter().copied().fold(0.0, f64::max);
        end_days.push((end.ceil() as usize).saturating_sub(1).min(HORIZON_DAYS));
        finishes.push(f);
    }
    let horizon = end_days.iter().copied().max().unwrap_or(0);
    let curves = (0..=horizon)
        .map(|d| {
            finishes
                .iter()
                .map(|f| {
                    merged_now as f64 + f.iter().filter(|x| **x <= (d + 1) as f64).count() as f64
                })
                .collect()
        })
        .collect();
    Sim { end_days, curves }
}

fn own_sim(inp: &Inputs, merged_now: u32, daily: &[u32], split: f64, rng: &mut Rng) -> Sim {
    let open = inp.items.iter().filter(|i| open(i)).count() as u32;
    let mut end_days = Vec::with_capacity(TRIALS);
    let mut paths: Vec<Vec<f64>> = Vec::with_capacity(TRIALS);
    for _ in 0..TRIALS {
        let mut left = open as f64;
        let mut merged = merged_now as f64;
        let mut path = Vec::new();
        let mut day = 0;
        while left > 0.0 && day < HORIZON_DAYS {
            let t = daily[rng.below(daily.len())] as f64;
            let t = t.min(left);
            left -= t;
            merged += t;
            // Each merge may add an item, at the voyage's split rate.
            for _ in 0..(t as u32) {
                if rng.unit() < split {
                    left += 1.0;
                }
            }
            path.push(merged);
            if left <= 0.0 {
                break;
            }
            day += 1;
        }
        end_days.push(day.min(HORIZON_DAYS));
        paths.push(path);
    }
    let horizon = end_days.iter().copied().max().unwrap_or(0);
    let curves = (0..=horizon)
        .map(|d| {
            paths
                .iter()
                .map(|p| {
                    p.get(d)
                        .or_else(|| p.last())
                        .copied()
                        .unwrap_or(merged_now as f64)
                })
                .collect()
        })
        .collect();
    Sim { end_days, curves }
}

/// Merges per working day from `start` to yesterday (today counts when
/// something merged today), oldest first.
pub fn daily_throughput(inp: &Inputs) -> Vec<u32> {
    let mut per: BTreeMap<NaiveDate, u32> = BTreeMap::new();
    for d in inp.merged_on.values() {
        *per.entry(*d).or_default() += 1;
    }
    let mut out = Vec::new();
    let mut d = inp.start;
    let last = if per.contains_key(&inp.today) {
        inp.today
    } else {
        inp.today - Duration::days(1)
    };
    while d <= last {
        if is_working(d, &inp.quiet) || per.contains_key(&d) {
            out.push(per.get(&d).copied().unwrap_or(0));
        }
        d += Duration::days(1);
    }
    out
}

/// Items added after the start per merged item, from 0 to 1.
pub fn split_rate(items: &[Item], at_start: u32, merged: u32) -> f64 {
    let now = items
        .iter()
        .filter(|i| i.state != ItemState::Dropped)
        .count() as u32;
    let grown = now.saturating_sub(at_start) as f64;
    if merged == 0 {
        return 0.0;
    }
    (grown / merged as f64).clamp(0.0, 0.9)
}

/// The forecast.
pub fn forecast(inp: &Inputs) -> Forecast {
    let c = counts(inp.items);
    // Done is done: an item closed in Jira counts as merged and in the
    // total shown. The date math keeps to CoderHelm's own merges (its pace),
    // so the Jira closes are taken out of both sides for it.
    let shown_total = inp
        .items
        .iter()
        .filter(|i| i.state != ItemState::Dropped)
        .count() as u32;
    let total = shown_total.saturating_sub(c.done_in_jira);
    let merged = c.merged.saturating_sub(c.done_in_jira);
    let working_day = working_between(inp.start, inp.today, &inp.quiet);
    let mut f = Forecast {
        merged: c.merged,
        total: shown_total,
        done_in_jira: c.done_in_jira,
        working_day,
        counts: c,
        target: inp.target.map(|d| d.to_string()).unwrap_or_default(),
        ..Forecast::default()
    };
    // The usual days of an item's size; a running item is about half done,
    // a stuck one is behind by a day at least.
    let days_of = |i: &Item| {
        let mut p = pool(inp.team, i.size);
        let usual = if p.is_empty() {
            starting_guess(i.size)
        } else {
            p.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
            pct_f(&p, 0.5)
        };
        if inp.stuck.contains_key(&i.id) {
            usual + 1.0
        } else if matches!(i.state, ItemState::Running | ItemState::InReview) {
            usual * 0.5
        } else {
            usual
        }
    };
    let chain = longest_chain(inp.items, &days_of);
    f.likely_to_slip = likely_to_slip(inp.items, &chain, &inp.stuck);
    if !matches!(
        inp.state,
        VoyageState::Running
            | VoyageState::Paused
            | VoyageState::OverBudget
            | VoyageState::Creating
    ) && merged < total
    {
        f.basis = String::new();
        return f;
    }
    let mut past = Vec::new();
    {
        let mut d = inp.start;
        let mut cum = 0u32;
        let mut per: BTreeMap<NaiveDate, u32> = BTreeMap::new();
        for m in inp.merged_on.values() {
            *per.entry(*m).or_default() += 1;
        }
        // Merges dated before the start count on the first day.
        cum += per.range(..inp.start).map(|(_, n)| *n).sum::<u32>();
        while d <= inp.today {
            cum += per.get(&d).copied().unwrap_or(0);
            if is_working(d, &inp.quiet) || d == inp.today {
                past.push(CurvePoint {
                    date: d.to_string(),
                    merged: Some(cum as f32),
                    likely: None,
                    low: None,
                    high: None,
                });
            }
            d += Duration::days(1);
        }
    }
    let open_n = total.saturating_sub(merged);
    if open_n == 0 {
        let done = inp.merged_on.values().max().copied().unwrap_or(inp.today);
        f.likely = done.to_string();
        f.p80 = done.to_string();
        f.basis = "voyage".into();
        f.basis_text = "Every item has merged.".into();
        f.curve = past;
        return f;
    }
    let mut rng = Rng::new(inp.seed);
    let daily = daily_throughput(inp);
    let own = merged >= OWN_PACE_MIN && daily.iter().any(|n| *n > 0);
    let sim = if own {
        let split = split_rate(inp.items, inp.at_start, merged);
        f.basis = "voyage".into();
        f.basis_text = format!(
            "From this voyage's own pace: {merged} {} in {} working {}.{}",
            if merged == 1 { "item" } else { "items" },
            daily.len(),
            if daily.len() == 1 { "day" } else { "days" },
            if split >= 0.05 {
                format!(
                    " It grows about 1 item for every {} merged, and that is counted.",
                    (1.0 / split).round().max(1.0) as u32
                )
            } else {
                String::new()
            }
        );
        own_sim(inp, merged, &daily, split, &mut rng)
    } else {
        let n = inp.team.len().min(TEAM_SAMPLES);
        f.basis = "team".into();
        f.basis_text = if n == 0 {
            format!(
                "Fewer than {OWN_PACE_MIN} items have merged and this team has no merged items to learn from yet, so these dates use CoderHelm's starting guesses for each size."
            )
        } else {
            format!(
                "Fewer than {OWN_PACE_MIN} items have merged, so this uses the team's last {n} merged {} of similar size. From {OWN_PACE_MIN} merged items it uses this voyage's own pace.",
                if n == 1 { "item" } else { "items" }
            )
        };
        team_sim(inp, merged, &mut rng)
    };
    let mut ends = sim.end_days.clone();
    ends.sort_unstable();
    let (likely_off, p80_off) = (pct(&ends, 0.5), pct(&ends, 0.8).max(pct(&ends, 0.5)));
    // Offset 0 is the rest of today when today is a working day, else the
    // next working day.
    let day_at = |off: usize| add_working(inp.today, off, &inp.quiet);
    let likely = day_at(likely_off);
    let p80 = day_at(p80_off);
    f.likely = likely.to_string();
    f.p80 = p80.to_string();
    f.quiet_text = quiet_text(&inp.quiet, inp.today, p80);
    // The curve: the past, then the band out to the 9-in-10 day.
    let p90_off = pct(&ends, 0.9).max(p80_off);
    let mut curve = past;
    if let Some(last) = curve.last_mut() {
        if last.date == inp.today.to_string() {
            let v = last.merged;
            last.likely = v;
            last.low = v;
            last.high = v;
        }
    }
    for off in 0..=p90_off.min(sim.curves.len().saturating_sub(1)) {
        let date = day_at(off);
        if date == inp.today {
            continue;
        }
        let mut v = sim.curves[off].clone();
        v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        curve.push(CurvePoint {
            date: date.to_string(),
            merged: None,
            likely: Some(pct_f(&v, 0.5) as f32),
            low: Some(pct_f(&v, 0.1) as f32),
            high: Some(pct_f(&v, 0.9) as f32),
        });
    }
    f.curve = curve;
    f.moved = moved(inp, &f, &chain);
    f
}

/// "1 day later: ACME-518 is on the longest chain." when the likely date
/// moved since the last forecast; empty when it didn't.
pub fn moved(inp: &Inputs, now: &Forecast, chain: &[String]) -> String {
    let Some(prev) = inp.previous else {
        return String::new();
    };
    let (Ok(a), Ok(b)) = (
        NaiveDate::parse_from_str(&prev.likely, "%Y-%m-%d"),
        NaiveDate::parse_from_str(&now.likely, "%Y-%m-%d"),
    ) else {
        return String::new();
    };
    if a == b {
        return String::new();
    }
    let (from, to) = if a < b { (a, b) } else { (b, a) };
    let n = working_between(from + Duration::days(1), to, &inp.quiet).max(1);
    let dir = if b > a { "later" } else { "earlier" };
    let days = if n == 1 {
        "1 day".to_string()
    } else {
        format!("{n} days")
    };
    let grew = now.total > prev.total;
    let why = if grew && b > a {
        let added = now.total - prev.total;
        format!(
            "{added} {} added",
            if added == 1 { "item was" } else { "items were" }
        )
    } else if now.basis != prev.basis && !prev.basis.is_empty() {
        if now.basis == "voyage" {
            "it now uses this voyage's own pace".to_string()
        } else {
            "it now uses the team's history".to_string()
        }
    } else if b > a {
        match &now.likely_to_slip {
            Some(s) if chain.contains(&s.item_id) => {
                format!("{} is on the longest chain", s.item_key)
            }
            Some(s) => format!("{} is behind", s.item_key),
            None => "fewer items merged than the pace said".to_string(),
        }
    } else if now.merged > prev.merged {
        let n = now.merged - prev.merged;
        format!("{n} {} merged", if n == 1 { "item" } else { "items" })
    } else {
        "the pace picked up".to_string()
    };
    format!("{days} {dir}: {why}.")
}

/// The computed health against the target, else from what is stuck on the
/// longest chain.
pub fn health(state: VoyageState, f: &Forecast) -> Health {
    if !matches!(
        state,
        VoyageState::Running | VoyageState::Paused | VoyageState::OverBudget
    ) || f.likely.is_empty()
    {
        return Health::None;
    }
    if state == VoyageState::OverBudget {
        return Health::AtRisk;
    }
    let date = |s: &str| NaiveDate::parse_from_str(s, "%Y-%m-%d").ok();
    if let (Some(t), Some(l), Some(p)) = (date(&f.target), date(&f.likely), date(&f.p80)) {
        return if p <= t {
            Health::OnTrack
        } else if l <= t {
            Health::AtRisk
        } else {
            Health::OffTrack
        };
    }
    match &f.likely_to_slip {
        Some(s) if s.why.starts_with("on the longest chain;") => Health::AtRisk,
        _ => Health::OnTrack,
    }
}

/// The forecast's words for the list: ("Likely Tue 22 Dec", "8 in 10 by Wed
/// 30 Dec") or with a target the likely date misses, "Target was ...".
pub fn list_text(f: &Forecast) -> (String, String) {
    let date = |s: &str| NaiveDate::parse_from_str(s, "%Y-%m-%d").ok();
    let Some(l) = date(&f.likely) else {
        return ("Not started".into(), String::new());
    };
    let first = format!("Likely {}", short_date(l));
    let second = match (date(&f.target), date(&f.p80)) {
        (Some(t), _) if l > t => format!("Target was {}", short_date(t)),
        (_, Some(p)) => format!("8 in 10 by {}", short_date(p)),
        _ => String::new(),
    };
    (first, second)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::voyage::{Dep, Item};

    fn d(s: &str) -> NaiveDate {
        NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap()
    }

    pub(crate) fn item(id: &str, key: &str, state: ItemState, deps: &[&str]) -> Item {
        serde_json::from_value(serde_json::json!({
            "id": id, "n": "1.1", "key": key, "milestone_id": "m1",
            "title": format!("Item {key}"), "repo": "acme/web",
            "state": state,
            "depends_on": deps.iter().map(|x| serde_json::json!({"item": x})).collect::<Vec<_>>(),
        }))
        .unwrap()
    }

    fn samples(n: usize, days: f64) -> Vec<TeamSample> {
        (0..n)
            .map(|k| TeamSample {
                size: Size::Medium,
                days: days + (k % 3) as f64 * 0.5,
            })
            .collect()
    }

    fn base<'a>(items: &'a [Item], team: &'a [TeamSample]) -> Inputs<'a> {
        Inputs {
            state: VoyageState::Running,
            items,
            merged_on: BTreeMap::new(),
            start: d("2026-12-07"),
            today: d("2026-12-14"),
            quiet: BTreeSet::new(),
            team,
            parallel: 3,
            at_start: items.len() as u32,
            target: None,
            previous: None,
            stuck: BTreeMap::new(),
            seed: 7,
        }
    }

    /// Twelve items, seven merged on the voyage's first six working days.
    fn twelve() -> (Vec<Item>, BTreeMap<String, NaiveDate>) {
        let mut items = Vec::new();
        let mut merged = BTreeMap::new();
        let days = [
            "2026-12-07",
            "2026-12-08",
            "2026-12-08",
            "2026-12-09",
            "2026-12-10",
            "2026-12-11",
            "2026-12-11",
        ];
        for (k, day) in days.iter().enumerate() {
            let id = format!("i{k}");
            items.push(item(
                &id,
                &format!("ACME-{}", 512 + k),
                ItemState::Merged,
                &[],
            ));
            merged.insert(id, d(day));
        }
        items.push(item("i7", "ACME-517", ItemState::Running, &[]));
        items.push(item("i8", "ACME-518", ItemState::Stuck, &[]));
        items.push(item("i9", "ACME-521", ItemState::NeedsAnswer, &[]));
        items.push(item("i10", "ACME-522", ItemState::Waiting, &["i7", "i8"]));
        items.push(item("i11", "ACME-523", ItemState::NotStarted, &["i10"]));
        (items, merged)
    }

    #[test]
    fn items_closed_in_jira_count_as_merged_and_in_the_total() {
        let mut done = item("j", "ACME-9", ItemState::Merged, &[]);
        done.status_line = crate::voyage_sync::epic::DONE_IN_JIRA.into();
        let mut ours = item("a", "ACME-1", ItemState::Merged, &[]);
        ours.pr_number = 846;
        ours.pr_url = "https://github.com/acme/web/pull/846".into();
        let items = vec![done, ours, item("b", "ACME-2", ItemState::Waiting, &[])];
        let c = counts(&items);
        assert_eq!((c.merged, c.done_in_jira, c.waiting), (2, 1, 1));
        let team = samples(40, 2.0);
        let f = forecast(&base(&items, &team));
        assert_eq!(
            (f.merged, f.total, f.done_in_jira),
            (2, 3, 1),
            "done is done: 2 of 3 merged, 1 of them closed in Jira"
        );
    }

    #[test]
    fn an_item_stored_with_the_old_jira_line_is_still_closed_in_jira() {
        let mut old = item("j", "ACME-9", ItemState::Merged, &[]);
        old.status_line = crate::voyage_sync::epic::DONE_IN_JIRA_BEFORE.into();
        assert!(old.done_in_jira());
        let mut new = old.clone();
        new.status_line = crate::voyage_sync::epic::DONE_IN_JIRA.into();
        assert_eq!(new.status_line, "Closed in Jira");
        assert!(new.done_in_jira());
        let c = counts(&[old, new]);
        assert_eq!((c.merged, c.done_in_jira), (2, 2));
    }

    #[test]
    fn under_five_merged_uses_the_team_and_says_so() {
        let items = vec![
            item("a", "ACME-1", ItemState::Merged, &[]),
            item("b", "ACME-2", ItemState::Running, &[]),
            item("c", "ACME-3", ItemState::Waiting, &["b"]),
        ];
        let team = samples(40, 2.0);
        let mut inp = base(&items, &team);
        inp.merged_on.insert("a".into(), d("2026-12-08"));
        let f = forecast(&inp);
        assert_eq!(f.basis, "team");
        assert!(
            f.basis_text.contains("team's last 40 merged items"),
            "{}",
            f.basis_text
        );
        assert!(!f.likely.is_empty());
        assert!(f.p80 >= f.likely);
        assert_eq!(f.merged, 1);
        assert_eq!(f.total, 3);
    }

    #[test]
    fn no_history_says_it_uses_starting_guesses() {
        let items = vec![item("b", "ACME-2", ItemState::Waiting, &[])];
        let inp = base(&items, &[]);
        let f = forecast(&inp);
        assert_eq!(f.basis, "team");
        assert!(f.basis_text.contains("starting guesses"));
        // One medium item, two working days from Monday: Tuesday.
        assert_eq!(f.likely, "2026-12-15");
    }

    #[test]
    fn from_five_merged_uses_its_own_pace() {
        let (items, merged) = twelve();
        let team = samples(40, 9.0);
        let mut inp = base(&items, &team);
        inp.merged_on = merged;
        let f = forecast(&inp);
        assert_eq!(f.basis, "voyage");
        assert!(
            f.basis_text
                .starts_with("From this voyage's own pace: 7 items in 5 working days"),
            "{}",
            f.basis_text
        );
        // The team's slow history is not what it read: five open items at
        // the voyage's pace of more than one a day land within two weeks.
        let likely = d(&f.likely);
        assert!(likely <= d("2026-12-28"), "{likely}");
        assert!(f.p80 >= f.likely);
        assert_eq!(f.working_day, 6);
    }

    #[test]
    fn the_same_facts_give_the_same_dates() {
        let (items, merged) = twelve();
        let mut inp = base(&items, &[]);
        inp.merged_on = merged;
        assert_eq!(forecast(&inp), forecast(&inp));
    }

    #[test]
    fn p80_is_never_before_likely() {
        let (items, merged) = twelve();
        for seed in 0..25 {
            let mut inp = base(&items, &[]);
            inp.merged_on = merged.clone();
            inp.seed = seed;
            let f = forecast(&inp);
            assert!(f.p80 >= f.likely, "seed {seed}: {} {}", f.likely, f.p80);
        }
        let items = vec![
            item("a", "A-1", ItemState::Waiting, &[]),
            item("b", "A-2", ItemState::Waiting, &["a"]),
        ];
        let team = samples(20, 3.0);
        for seed in 0..25 {
            let mut inp = base(&items, &team);
            inp.seed = seed;
            let f = forecast(&inp);
            assert!(f.p80 >= f.likely);
        }
    }

    #[test]
    fn quiet_days_push_the_dates_and_are_named() {
        let items = vec![item("a", "A-1", ItemState::Waiting, &[])];
        let team: Vec<TeamSample> = (0..20)
            .map(|_| TeamSample {
                size: Size::Medium,
                days: 6.0,
            })
            .collect();
        let mut inp = base(&items, &team);
        inp.today = d("2026-12-21");
        let plain = forecast(&inp);
        // 6 days from Monday 21: Monday 28.
        assert_eq!(plain.likely, "2026-12-28");
        assert!(plain.quiet_text.is_empty());
        for day in 24..=31 {
            inp.quiet.insert(d(&format!("2026-12-{day}")));
        }
        let quiet = forecast(&inp);
        assert!(quiet.likely > plain.likely);
        assert_eq!(quiet.likely, "2027-01-05");
        assert_eq!(quiet.quiet_text, "24 to 31 December count as quiet days.");
    }

    #[test]
    fn the_curve_has_the_past_then_a_band() {
        let (items, merged) = twelve();
        let mut inp = base(&items, &[]);
        inp.merged_on = merged;
        let f = forecast(&inp);
        let first = &f.curve[0];
        assert_eq!(first.date, "2026-12-07");
        assert_eq!(first.merged, Some(1.0));
        let today = f.curve.iter().find(|p| p.date == "2026-12-14").unwrap();
        assert_eq!(today.merged, Some(7.0));
        let future: Vec<&CurvePoint> = f.curve.iter().filter(|p| p.merged.is_none()).collect();
        assert!(!future.is_empty());
        for p in &future {
            let (lo, li, hi) = (p.low.unwrap(), p.likely.unwrap(), p.high.unwrap());
            assert!(lo <= li && li <= hi, "{p:?}");
        }
        // Weekends are not on the curve.
        assert!(!f.curve.iter().any(|p| p.date == "2026-12-12"));
    }

    #[test]
    fn what_moved_it_names_the_longest_chain() {
        let (mut items, merged) = twelve();
        items[8].state = ItemState::Stuck;
        let mut inp = base(&items, &[]);
        inp.merged_on = merged;
        inp.stuck.insert(
            "i8".into(),
            "its checks failed 3 times on a test it doesn't touch".into(),
        );
        let now = forecast(&inp);
        let mut prev = now.clone();
        let earlier = d(&now.likely) - Duration::days(1);
        let earlier = if is_working(earlier, &inp.quiet) {
            earlier
        } else {
            d(&now.likely) - Duration::days(3)
        };
        prev.likely = earlier.to_string();
        inp.previous = Some(&prev);
        let f = forecast(&inp);
        assert_eq!(f.moved, "1 day later: ACME-518 is on the longest chain.");
        assert_eq!(health(VoyageState::Running, &f), Health::AtRisk);
        let slip = f.likely_to_slip.unwrap();
        assert_eq!(slip.item_key, "ACME-518");
        assert!(slip
            .why
            .starts_with("on the longest chain; its checks failed"));
    }

    #[test]
    fn nothing_moved_says_nothing() {
        let (items, merged) = twelve();
        let mut inp = base(&items, &[]);
        inp.merged_on = merged;
        let prev = forecast(&inp);
        inp.previous = Some(&prev);
        assert_eq!(forecast(&inp).moved, "");
    }

    #[test]
    fn the_longest_chain_follows_the_order() {
        let (items, _) = twelve();
        let chain = longest_chain(&items, &|_| 1.0);
        assert_eq!(chain, vec!["i7", "i10", "i11"]);
        let slip = likely_to_slip(&items, &chain, &BTreeMap::new()).unwrap();
        // i7 is running; the first on the chain not yet running.
        assert_eq!(slip.item_key, "ACME-522");
        assert!(slip.why.contains("3 items in a row"), "{}", slip.why);
    }

    #[test]
    fn a_wait_on_itself_never_loops() {
        let items = vec![
            item("a", "A-1", ItemState::Waiting, &["b"]),
            item("b", "A-2", ItemState::Waiting, &["a"]),
        ];
        let chain = longest_chain(&items, &|_| 1.0);
        assert!(!chain.is_empty() && chain.len() <= 2);
        let inp = base(&items, &[]);
        assert!(!forecast(&inp).likely.is_empty());
    }

    #[test]
    fn health_against_a_target() {
        let mut f = Forecast {
            likely: "2026-12-22".into(),
            p80: "2026-12-30".into(),
            target: "2026-12-31".into(),
            ..Forecast::default()
        };
        assert_eq!(health(VoyageState::Running, &f), Health::OnTrack);
        f.target = "2026-12-24".into();
        assert_eq!(health(VoyageState::Running, &f), Health::AtRisk);
        f.target = "2026-12-18".into();
        assert_eq!(health(VoyageState::Running, &f), Health::OffTrack);
        assert_eq!(health(VoyageState::Breakdown, &f), Health::None);
        assert_eq!(list_text(&f).1, "Target was Fri 18 Dec");
        f.target.clear();
        assert_eq!(
            list_text(&f),
            ("Likely Tue 22 Dec".into(), "8 in 10 by Wed 30 Dec".into())
        );
    }

    #[test]
    fn growth_is_counted_from_the_split_rate() {
        let (mut items, merged) = twelve();
        let mut inp = base(&items, &[]);
        inp.merged_on = merged.clone();
        let flat = forecast(&inp);
        // Started with 8 of these 12: four were added along the way.
        items.push(item("i12", "ACME-524", ItemState::Waiting, &[]));
        let mut grown = base(&items, &[]);
        grown.merged_on = merged;
        grown.at_start = 8;
        let g = forecast(&grown);
        assert!(
            g.basis_text.contains("grows about 1 item for every"),
            "{}",
            g.basis_text
        );
        assert!(g.p80 >= flat.p80);
    }

    #[test]
    fn working_days_and_words() {
        let q = BTreeSet::new();
        assert_eq!(add_working(d("2026-12-11"), 1, &q), d("2026-12-14"));
        assert_eq!(add_working(d("2026-12-12"), 0, &q), d("2026-12-14"));
        assert_eq!(working_between(d("2026-12-07"), d("2026-12-14"), &q), 6);
        assert_eq!(long_date(d("2026-12-22")), "Tuesday 22 December");
        assert_eq!(short_date(d("2026-12-30")), "Wed 30 Dec");
        let one: BTreeSet<NaiveDate> = [d("2026-12-25")].into();
        assert_eq!(
            quiet_text(&one, d("2026-12-20"), d("2026-12-31")),
            "25 December counts as a quiet day."
        );
        let two: BTreeSet<NaiveDate> = [d("2026-12-25"), d("2027-01-01")].into();
        assert_eq!(
            quiet_text(&two, d("2026-12-20"), d("2027-01-10")),
            "25 December and 1 January count as quiet days."
        );
        let _ = Dep {
            item: "x".into(),
            condition: crate::course_model::Condition::Merged,
            why: String::new(),
        };
    }
}
