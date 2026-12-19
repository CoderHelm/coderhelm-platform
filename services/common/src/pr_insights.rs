//! What changed in how pull requests move, why, and what would help: the
//! overview's insights, worked out from the history with no model call.
//!
//! A scorecard says a number went up. An insight says what changed, the
//! driver behind it with its evidence, and one thing someone could do,
//! with the pull requests behind it. Each kind here has its own rule, and
//! says nothing unless the effect is large and enough pull requests back
//! it: an empty list is an answer ("nothing unusual"), never a filler line.
//!
//! The kinds, each over the last [`WINDOW_DAYS`] against the
//! [`WINDOW_DAYS`] before:
//!
//! - `repo_review_wait`: one repository's wait for a first review moved a
//!   lot, and when one regular first reviewer gave far fewer (never named);
//! - `merge_time`: the org's time to merge moved, and the repository that
//!   accounts for most of the move;
//! - `coderhelm_wait`: CoderHelm's pull requests wait much longer for a
//!   first review than people's, and how many of its open ones have nobody
//!   asked;
//! - `coderhelm_unreviewed`: CoderHelm's pull requests closing without
//!   merging and without anyone having reviewed them;
//! - `big_prs`: in this team's own history, big pull requests take much
//!   longer to merge (a correlation here, never a law);
//! - `stale_pile`: one repository holds most of the pull requests nobody
//!   has touched for months.
//!
//! The list is ranked by how many pull requests stand behind each insight
//! times how big the effect is, and cut to [`MAX_SHOWN`].

use std::collections::BTreeMap;

use serde_json::{json, Value};

use crate::pr_history::History;
use crate::pr_kept::{counted, dependency_bot};
use crate::pr_overview::dur_words;
use crate::pr_record::{is_coderhelm, PrRecord};

const HOUR: i64 = 3_600;
const DAY: i64 = 86_400;

/// The window each side of a comparison covers.
pub const WINDOW_DAYS: i64 = 30;
/// Most insights shown.
pub const MAX_SHOWN: usize = 5;
/// Pull requests listed under one insight (the most telling first).
pub const LISTED: usize = 20;
/// No median on fewer pull requests than this, on either side.
pub const MIN_PRS: usize = 8;
/// How many times bigger (or smaller) a wait must be to be said.
pub const RATIO: f64 = 2.0;
/// And by at least this much: a wait going from 10 to 25 minutes is not
/// an insight.
pub const MIN_DELTA_SECS: i64 = 4 * HOUR;
/// The org's time to merge must move by this share, and by
/// [`MIN_MERGE_DELTA_SECS`].
pub const MERGE_RATIO: f64 = 1.5;
pub const MIN_MERGE_DELTA_SECS: i64 = 2 * HOUR;
/// The org-wide comparison needs this many merges on each side.
pub const MIN_ORG_PRS: usize = 20;
/// CoderHelm's wait against people's must be this many times longer.
pub const GAP_RATIO: f64 = 3.0;
/// Closed without merging and never reviewed: at least this many, and this
/// share of CoderHelm's closed ones.
pub const MIN_UNREVIEWED: usize = 5;
pub const UNREVIEWED_SHARE: f64 = 0.3;
/// Lines changed from which a pull request counts as big.
pub const BIG_LINES: u32 = 500;
/// Big ones must take this many times longer than the rest.
pub const BIG_RATIO: f64 = 3.0;
/// Untouched this long, an open pull request is part of the stale pile.
pub const STALE_SECS: i64 = 90 * DAY;
/// A repository holding this many stale ones, and this share of them all.
pub const MIN_STALE: usize = 5;
pub const STALE_SHARE: f64 = 0.5;
/// A first reviewer's drop worth naming: this many fewer, and down to this
/// share of before.
const MIN_REVIEWER_DROP: usize = 5;
const REVIEWER_KEEP: f64 = 0.7;
/// Weeks in a small supporting line.
const SPARK_WEEKS: i64 = 8;

/// The windows: (last start, last end, before start). Last is
/// `(now - 30d, now]`, before is `(now - 60d, now - 30d]`.
fn windows(now: i64) -> (i64, i64, i64) {
    (now - WINDOW_DAYS * DAY, now, now - 2 * WINDOW_DAYS * DAY)
}

fn median(v: &[i64]) -> Option<i64> {
    crate::pr_history::percentile(v, 50)
}

fn url(repo: &str, number: u64) -> String {
    format!("https://github.com/{repo}/pull/{number}")
}

/// "web" for "acme/web": the name people say.
fn short(repo: &str) -> &str {
    repo.rsplit('/').next().unwrap_or(repo)
}

fn plural(n: usize, one: &str, many: &str) -> String {
    format!("{n} {}", if n == 1 { one } else { many })
}

fn is_person(h: &History) -> bool {
    h.author_type == "person" && !dependency_bot(h) && !is_coderhelm(&h.author)
}

fn is_ch(h: &History) -> bool {
    h.author_type == "coderhelm" || is_coderhelm(&h.author)
}

fn lines(h: &History) -> u32 {
    h.additions.saturating_add(h.deletions)
}

/// The first person to review it, when the log says.
fn first_reviewer(h: &History) -> Option<&str> {
    h.review_log
        .iter()
        .filter(|r| r.human && r.state != "DISMISSED")
        .min_by_key(|r| r.at)
        .map(|r| r.who.as_str())
}

/// A first-review wait the row can stand behind: its reviews were read.
fn first_wait(h: &History) -> Option<i64> {
    if h.reviews_unknown() {
        return None;
    }
    h.first_review_secs()
}

fn pr_json(h: &History, note: String) -> Value {
    json!({
        "key": format!("{}#{}", h.repo, h.number),
        "repo": h.repo,
        "number": h.number,
        "title": h.title,
        "url": url(&h.repo, h.number),
        "coderhelm": is_ch(h),
        "note": note,
    })
}

fn open_json(r: &PrRecord, note: String) -> Value {
    json!({
        "key": format!("{}#{}", r.repo, r.number),
        "repo": r.repo,
        "number": r.number,
        "title": r.title,
        "url": if r.url.is_empty() { url(&r.repo, r.number) } else { r.url.clone() },
        "coderhelm": r.author_is_coderhelm(),
        "note": note,
    })
}

/// One insight. `score` ranks; it is not shown.
#[derive(Debug, Clone)]
pub struct Insight {
    pub kind: &'static str,
    /// A key that is the same insight from one read to the next.
    pub key: String,
    pub headline: String,
    pub evidence: String,
    pub help: String,
    pub prs: Vec<Value>,
    /// How many pull requests stand behind it (`prs` lists at most
    /// [`LISTED`]).
    pub count: usize,
    /// A small supporting line, oldest first: `{label, secs}` (kept for
    /// dashboards from before `chart`).
    pub spark: Vec<Value>,
    /// The number to read first and what it is set against ([`figure`]).
    pub figure: Value,
    /// The small chart behind it ([`line_chart`], [`bar_chart`]), or null.
    pub chart: Value,
    pub score: f64,
}

impl Insight {
    pub fn json(&self) -> Value {
        json!({
            "kind": self.kind,
            "key": self.key,
            "headline": self.headline,
            "evidence": self.evidence,
            "help": self.help,
            "count": self.count,
            "prs": self.prs,
            "more": self.count.saturating_sub(self.prs.len()),
            "spark": self.spark,
            "figure": self.figure,
            "chart": self.chart,
        })
    }
}

/// Weekly medians of `val` over the merges `keep` picks, the last
/// [`SPARK_WEEKS`] weeks; empty unless most weeks have a value.
fn spark(
    hist: &[&History],
    now: i64,
    keep: impl Fn(&History) -> bool,
    val: impl Fn(&History) -> Option<i64>,
) -> Vec<Value> {
    let mut out = Vec::new();
    for w in (0..SPARK_WEEKS).rev() {
        let end = now - w * 7 * DAY;
        let start = end - 7 * DAY;
        let v: Vec<i64> = hist
            .iter()
            .filter(|h| h.merged && h.merged_at > start && h.merged_at <= end && keep(h))
            .filter_map(|h| val(h))
            .collect();
        if let Some(m) = median(&v) {
            out.push(
                json!({"label": crate::pr_overview::day_of(start + DAY), "secs": m, "n": v.len()}),
            );
        }
    }
    if (out.len() as i64) < SPARK_WEEKS - 2 {
        return Vec::new();
    }
    out
}

/// The headline figure: `now` against `was` (null when there is nothing
/// to set it against), each with a few words; `unit` is `secs` or `count`.
pub fn figure(unit: &str, now: i64, now_label: &str, was: Option<i64>, was_label: &str) -> Value {
    json!({"unit": unit, "now": now, "now_label": now_label, "was": was, "was_label": was_label})
}

/// The last [`SPARK_WEEKS`] weeks, oldest first: (start, end, label).
fn weeks(now: i64) -> Vec<(i64, i64, String)> {
    (0..SPARK_WEEKS)
        .rev()
        .map(|w| {
            let end = now - w * 7 * DAY;
            let start = end - 7 * DAY;
            (start, end, crate::pr_overview::day_of(start + DAY))
        })
        .collect()
}

/// One line of weekly medians of `val` over the rows `keep` picks, each
/// placed in its week by `at`. A week with no row has a null value.
fn weekly_medians(
    hist: &[&History],
    now: i64,
    name: &str,
    keep: impl Fn(&History) -> bool,
    at: impl Fn(&History) -> i64,
    val: impl Fn(&History) -> Option<i64>,
) -> Value {
    let points: Vec<Value> = weeks(now)
        .into_iter()
        .map(|(start, end, label)| {
            let v: Vec<i64> = hist
                .iter()
                .filter(|h| keep(h) && at(h) > start && at(h) <= end)
                .filter_map(|h| val(h))
                .collect();
            json!({"label": label, "value": median(&v), "n": v.len()})
        })
        .collect();
    json!({"name": name, "points": points})
}

/// Weekly counts of the rows `keep` picks, placed by `at`.
fn weekly_counts(
    hist: &[&History],
    now: i64,
    name: &str,
    keep: impl Fn(&History) -> bool,
    at: impl Fn(&History) -> i64,
) -> Value {
    let points: Vec<Value> = weeks(now)
        .into_iter()
        .map(|(start, end, label)| {
            let n = hist
                .iter()
                .filter(|h| keep(h) && at(h) > start && at(h) <= end)
                .count();
            json!({"label": label, "value": n, "n": n})
        })
        .collect();
    json!({"name": name, "points": points})
}

/// A small line chart of one or two weekly series, or null when the first
/// has too few weeks with a value to draw a line.
pub fn line_chart(unit: &str, series: Vec<Value>) -> Value {
    let filled = series
        .first()
        .and_then(|s| s["points"].as_array())
        .map(|p| p.iter().filter(|x| !x["value"].is_null()).count())
        .unwrap_or(0);
    if (filled as i64) < SPARK_WEEKS - 2 {
        return Value::Null;
    }
    json!({"kind": "line", "unit": unit, "series": series})
}

/// A small bar chart: one series of labelled values.
pub fn bar_chart(unit: &str, series: Value) -> Value {
    json!({"kind": "bars", "unit": unit, "series": [series]})
}

fn merged_at(h: &History) -> i64 {
    if h.merged {
        h.merged_at
    } else {
        0
    }
}

fn ended_at(h: &History) -> i64 {
    if h.merged {
        h.merged_at
    } else {
        h.closed_at
    }
}

fn moved(before: i64, now: i64, ratio: f64, min_delta: i64) -> bool {
    let (lo, hi) = (before.min(now), before.max(now));
    (hi - lo) >= min_delta && (hi as f64) >= ratio * (lo.max(1) as f64)
}

fn ratio_of(a: i64, b: i64) -> f64 {
    a.max(b) as f64 / a.min(b).max(60) as f64
}

/// A repository's first-review wait moved a lot.
pub fn repo_review_wait(hist: &[&History], now: i64) -> Vec<Insight> {
    let (start, end, before_start) = windows(now);
    let merged_in = |h: &History, a: i64, b: i64| {
        counted(h) && is_person(h) && h.merged_at > a && h.merged_at <= b
    };
    let mut repos: BTreeMap<String, (Vec<&History>, Vec<&History>)> = BTreeMap::new();
    for h in hist {
        if merged_in(h, start, end) {
            repos
                .entry(h.repo.to_ascii_lowercase())
                .or_default()
                .1
                .push(h);
        } else if merged_in(h, before_start, start) {
            repos
                .entry(h.repo.to_ascii_lowercase())
                .or_default()
                .0
                .push(h);
        }
    }
    let total_wait = |a: i64, b: i64| -> i64 {
        hist.iter()
            .filter(|h| merged_in(h, a, b))
            .filter_map(|h| first_wait(h))
            .sum()
    };
    let (all_now, all_before) = (total_wait(start, end), total_wait(before_start, start));
    let mut out = Vec::new();
    for (before, last) in repos.values() {
        let wb: Vec<i64> = before.iter().filter_map(|h| first_wait(h)).collect();
        let wl: Vec<i64> = last.iter().filter_map(|h| first_wait(h)).collect();
        if wb.len() < MIN_PRS || wl.len() < MIN_PRS {
            continue;
        }
        let (Some(mb), Some(ml)) = (median(&wb), median(&wl)) else {
            continue;
        };
        if !moved(mb, ml, RATIO, MIN_DELTA_SECS) {
            continue;
        }
        let repo = last[0].repo.clone();
        let name = short(&repo).to_string();
        let up = ml > mb;
        let headline = if up {
            format!(
                "Pull requests in {name} now wait {} for a first review, up from {}.",
                dur_words(ml),
                dur_words(mb)
            )
        } else {
            format!(
                "Pull requests in {name} now get a first review within {}, down from {}.",
                dur_words(ml),
                dur_words(mb)
            )
        };
        let over_day = wl.iter().filter(|w| **w > DAY).count();
        let mut ev = format!(
            "Half of the {} reviewed in the last {WINDOW_DAYS} days waited longer than {}{}.",
            wl.len(),
            dur_words(ml),
            match over_day {
                0 => String::new(),
                n => format!("; {n} waited more than a day"),
            }
        );
        let (sum_l, sum_b): (i64, i64) = (wl.iter().sum(), wb.iter().sum());
        if up && all_now > 0 && all_before > 0 {
            let (sn, sb) = (
                sum_l as f64 / all_now as f64,
                sum_b as f64 / all_before as f64,
            );
            if sn >= 0.3 && sn > sb + 0.1 {
                ev.push_str(&format!(
                    " That is {}% of all the time pull requests waited for a first review, up from {}%.",
                    (sn * 100.0).round(),
                    (sb * 100.0).round()
                ));
            }
        }
        // A regular first reviewer who gave far fewer: the driver when it
        // is one person's change. Never named: the page says what changed,
        // it doesn't blame anyone (no per-person counts, as everywhere).
        let firsts = |v: &[&History]| -> BTreeMap<String, usize> {
            let mut m = BTreeMap::new();
            for h in v {
                if let Some(w) = first_reviewer(h) {
                    *m.entry(w.to_string()).or_insert(0) += 1;
                }
            }
            m
        };
        let (fb, fl) = (firsts(before), firsts(last));
        let drop = fb
            .iter()
            .map(|(w, b)| (w, *b, fl.get(w).copied().unwrap_or(0)))
            .filter(|(_, b, l)| {
                b >= l && b - l >= MIN_REVIEWER_DROP && (*l as f64) <= REVIEWER_KEEP * *b as f64
            })
            .max_by_key(|(w, b, l)| (b - l, std::cmp::Reverse((*w).clone())));
        if let (true, Some((_, b, l))) = (up, drop) {
            ev.push_str(&format!(
                " One regular first reviewer went from {b} first reviews to {l}."
            ));
        }
        let help = if up {
            format!("Name who reviews {name} (a CODEOWNERS entry or a review rotation), so each new pull request has someone asked the day it opens.")
        } else {
            format!("Whatever changed in how {name} is reviewed is working; keep it.")
        };
        let mut slow: Vec<(&History, i64)> = last
            .iter()
            .filter_map(|h| first_wait(h).map(|w| (*h, w)))
            .collect();
        if up {
            slow.retain(|(_, w)| *w > mb);
            slow.sort_by_key(|(h, w)| (std::cmp::Reverse(*w), h.number));
        } else {
            slow.sort_by_key(|(h, w)| (*w, h.number));
        }
        let count = slow.len();
        let prs = slow
            .iter()
            .take(LISTED)
            .map(|(h, w)| pr_json(h, format!("{} to a first review", dur_words(*w))))
            .collect();
        let key_repo = repo.to_ascii_lowercase();
        out.push(Insight {
            kind: "repo_review_wait",
            key: format!("repo_review_wait:{key_repo}"),
            headline,
            evidence: ev,
            help,
            prs,
            count,
            spark: spark(
                hist,
                now,
                |h| is_person(h) && h.repo.eq_ignore_ascii_case(&key_repo),
                first_wait,
            ),
            figure: figure(
                "secs",
                ml,
                "to a first review",
                Some(mb),
                &format!("the {WINDOW_DAYS} days before"),
            ),
            chart: line_chart(
                "secs",
                vec![weekly_medians(
                    hist,
                    now,
                    &name,
                    |h| counted(h) && is_person(h) && h.repo.eq_ignore_ascii_case(&key_repo),
                    merged_at,
                    first_wait,
                )],
            ),
            score: wl.len() as f64 * ratio_of(mb, ml),
        });
    }
    out
}

/// The org's time to merge moved, and which repository moved it.
pub fn merge_time(hist: &[&History], now: i64) -> Option<Insight> {
    let (start, end, before_start) = windows(now);
    let side = |a: i64, b: i64| -> Vec<(&History, i64)> {
        hist.iter()
            .filter(|h| counted(h) && is_person(h) && h.merged_at > a && h.merged_at <= b)
            .filter_map(|h| h.cycle_secs().map(|c| (*h, c)))
            .collect()
    };
    let (last, before) = (side(start, end), side(before_start, start));
    if last.len() < MIN_ORG_PRS || before.len() < MIN_ORG_PRS {
        return None;
    }
    let ml = median(&last.iter().map(|x| x.1).collect::<Vec<_>>())?;
    let mb = median(&before.iter().map(|x| x.1).collect::<Vec<_>>())?;
    if !moved(mb, ml, MERGE_RATIO, MIN_MERGE_DELTA_SECS) {
        return None;
    }
    let up = ml > mb;
    // Each repository's part of the move: its merges now times how far
    // its own median moved, in the direction the org moved.
    let mut per: BTreeMap<String, (Vec<i64>, Vec<i64>, String)> = BTreeMap::new();
    for (h, c) in &before {
        per.entry(h.repo.to_ascii_lowercase())
            .or_insert_with(|| (vec![], vec![], h.repo.clone()))
            .0
            .push(*c);
    }
    for (h, c) in &last {
        per.entry(h.repo.to_ascii_lowercase())
            .or_insert_with(|| (vec![], vec![], h.repo.clone()))
            .1
            .push(*c);
    }
    let parts: Vec<(String, f64, i64, i64)> = per
        .values()
        .filter(|(b, l, _)| b.len() >= MIN_PRS / 2 && l.len() >= MIN_PRS / 2)
        .filter_map(|(b, l, name)| {
            let (rb, rl) = (median(b)?, median(l)?);
            let d = (rl - rb) as f64 * l.len() as f64 * if up { 1.0 } else { -1.0 };
            Some((name.clone(), d, rb, rl))
        })
        .collect();
    let pos: f64 = parts.iter().map(|p| p.1.max(0.0)).sum();
    let driver = parts
        .iter()
        .filter(|p| p.1 > 0.0 && p.1 >= 0.5 * pos)
        .max_by(|a, b| a.1.total_cmp(&b.1));
    let headline = match (up, driver) {
        (true, Some(d)) => format!(
            "Pull requests take {} to merge, up from {}; {} accounts for most of it.",
            dur_words(ml),
            dur_words(mb),
            short(&d.0)
        ),
        (true, None) => format!(
            "Pull requests take {} to merge, up from {}, across several repositories.",
            dur_words(ml),
            dur_words(mb)
        ),
        (false, Some(d)) => format!(
            "Pull requests merge in {}, down from {}; most of the gain is in {}.",
            dur_words(ml),
            dur_words(mb),
            short(&d.0)
        ),
        (false, None) => format!(
            "Pull requests merge in {}, down from {}, across several repositories.",
            dur_words(ml),
            dur_words(mb)
        ),
    };
    let mut ev = format!(
        "Half of the {} merged in the last {WINDOW_DAYS} days took longer than {}, from ready for review to merged ({} the {WINDOW_DAYS} days before).",
        last.len(),
        dur_words(ml),
        before.len()
    );
    if let Some(d) = driver {
        ev.push_str(&format!(
            " In {}, half took longer than {}, against {}.",
            short(&d.0),
            dur_words(d.3),
            dur_words(d.2)
        ));
    }
    let help = match (up, driver) {
        (true, Some(d)) => format!(
            "Start with {}: open its slowest pull requests below and see where each one waited.",
            short(&d.0)
        ),
        (true, None) => {
            "Open the slowest pull requests below and see where each one waited.".to_string()
        }
        (false, _) => {
            "Nothing to fix here; the slowest ones below are still worth a look.".to_string()
        }
    };
    let mut slow: Vec<&(&History, i64)> = last
        .iter()
        .filter(|(h, _)| driver.is_none_or(|d| h.repo.eq_ignore_ascii_case(&d.0)))
        .collect();
    slow.sort_by_key(|(h, c)| (std::cmp::Reverse(*c), h.number));
    let count = slow.len();
    Some(Insight {
        kind: "merge_time",
        key: match driver {
            Some(d) => format!("merge_time:{}", d.0.to_ascii_lowercase()),
            None => "merge_time".into(),
        },
        headline,
        evidence: ev,
        help,
        prs: slow
            .iter()
            .take(LISTED)
            .map(|(h, c)| pr_json(h, format!("{} to merge", dur_words(*c))))
            .collect(),
        count,
        spark: spark(hist, now, is_person, |h| h.cycle_secs()),
        figure: figure(
            "secs",
            ml,
            "to merge",
            Some(mb),
            &format!("the {WINDOW_DAYS} days before"),
        ),
        chart: line_chart(
            "secs",
            vec![weekly_medians(
                hist,
                now,
                "Time to merge",
                |h| counted(h) && is_person(h),
                merged_at,
                |h| h.cycle_secs(),
            )],
        ),
        score: last.len() as f64 * ratio_of(mb, ml) * 0.8,
    })
}

/// An open pull request nobody has been asked to review, and nobody has.
fn nobody_asked(r: &PrRecord) -> bool {
    r.closed_at == 0
        && !r.draft
        && r.requested.is_empty()
        && r.requested_teams.is_empty()
        && r.request_log.is_empty()
        && !r.reviews.keys().any(|w| !is_coderhelm(w))
}

/// CoderHelm's pull requests wait much longer for a first review.
pub fn coderhelm_wait(hist: &[&History], open: &[&PrRecord], now: i64) -> Option<Insight> {
    let (start, end, _) = windows(now);
    let closed_in = |h: &History| {
        let t = if h.merged { h.merged_at } else { h.closed_at };
        t > start && t <= end
    };
    let ch: Vec<(&History, i64)> = hist
        .iter()
        .filter(|h| is_ch(h) && closed_in(h))
        .filter_map(|h| first_wait(h).map(|w| (*h, w)))
        .collect();
    let people: Vec<i64> = hist
        .iter()
        .filter(|h| is_person(h) && !crate::pr_kept::is_revert(h) && closed_in(h))
        .filter_map(|h| first_wait(h))
        .collect();
    if ch.len() < MIN_PRS || people.len() < MIN_PRS {
        return None;
    }
    let mc = median(&ch.iter().map(|x| x.1).collect::<Vec<_>>())?;
    let mp = median(&people)?;
    if mc < mp || !moved(mp, mc, GAP_RATIO, MIN_DELTA_SECS) {
        return None;
    }
    let mut unasked: Vec<&PrRecord> = open
        .iter()
        .copied()
        .filter(|r| {
            r.author_is_coderhelm() && nobody_asked(r) && now - r.ready_at.max(r.created_at) > DAY
        })
        .collect();
    unasked.sort_by_key(|r| (r.ready_at.max(r.created_at), r.number));
    let mut ev = format!(
        "Over the last {WINDOW_DAYS} days, half of CoderHelm's {} waited longer than {} for a person's first review; half of people's {} got one within {}.",
        ch.len(),
        dur_words(mc),
        people.len(),
        dur_words(mp)
    );
    if !unasked.is_empty() {
        let mut by: BTreeMap<&str, usize> = BTreeMap::new();
        for r in &unasked {
            *by.entry(short(&r.repo)).or_insert(0) += 1;
        }
        let (top, n) = by
            .iter()
            .max_by_key(|(r, n)| (**n, std::cmp::Reverse(**r)))
            .map(|(r, n)| (*r, *n))
            .unwrap_or(("", 0));
        ev.push_str(&format!(
            " {} of its open ones {} waited over a day with nobody asked to review{}.",
            unasked.len(),
            if unasked.len() == 1 { "has" } else { "have" },
            match (n * 2 > unasked.len(), n == unasked.len()) {
                (_, true) => format!(", all in {top}"),
                (true, false) => format!(", {n} of them in {top}"),
                _ => String::new(),
            }
        ));
    }
    let mut prs: Vec<Value> = unasked
        .iter()
        .take(LISTED)
        .map(|r| {
            open_json(
                r,
                format!(
                    "open {}, nobody asked",
                    dur_words(now - r.ready_at.max(r.created_at))
                ),
            )
        })
        .collect();
    let mut slow = ch.clone();
    slow.sort_by_key(|(h, w)| (std::cmp::Reverse(*w), h.number));
    for (h, w) in slow.iter().filter(|(_, w)| *w > mp) {
        if prs.len() >= LISTED {
            break;
        }
        prs.push(pr_json(h, format!("{} to a first review", dur_words(*w))));
    }
    let count = unasked.len() + slow.iter().filter(|(_, w)| *w > mp).count();
    Some(Insight {
        kind: "coderhelm_wait",
        key: "coderhelm_wait".into(),
        headline: format!(
            "CoderHelm's pull requests wait {} for a first review; people's wait {}.",
            dur_words(mc),
            dur_words(mp)
        ),
        evidence: ev,
        help: "Ask a named reviewer on CoderHelm's pull requests as they open; the ones nobody is asked on wait the longest.".into(),
        prs,
        count,
        spark: Vec::new(),
        figure: figure("secs", mc, "CoderHelm's", Some(mp), "people's"),
        chart: line_chart(
            "secs",
            vec![
                weekly_medians(hist, now, "CoderHelm's", is_ch, ended_at, first_wait),
                weekly_medians(
                    hist,
                    now,
                    "People's",
                    |h| is_person(h) && !crate::pr_kept::is_revert(h),
                    ended_at,
                    first_wait,
                ),
            ],
        ),
        score: (ch.len() + unasked.len()) as f64 * ratio_of(mp, mc),
    })
}

/// One of CoderHelm's pull requests closed without merging, its reviews
/// read and none by a person.
fn unreviewed_close(h: &History) -> bool {
    is_ch(h)
        && !h.merged
        && !crate::pr_kept::is_revert(h)
        && !h.reviews_unknown()
        && h.first_human_review_at == 0
}

/// CoderHelm's pull requests closing without merging, never reviewed.
pub fn coderhelm_unreviewed(hist: &[&History], now: i64) -> Option<Insight> {
    let (start, end, before_start) = windows(now);
    let side = |a: i64, b: i64| -> Vec<&History> {
        hist.iter()
            .copied()
            .filter(|h| is_ch(h) && !crate::pr_kept::is_revert(h))
            .filter(|h| {
                let t = if h.merged { h.merged_at } else { h.closed_at };
                t > a && t <= b
            })
            .collect()
    };
    let (last, before) = (side(start, end), side(before_start, start));
    let mut never: Vec<&History> = last
        .iter()
        .copied()
        .filter(|h| unreviewed_close(h))
        .collect();
    let before_never = before.iter().filter(|h| unreviewed_close(h)).count();
    if never.len() < MIN_UNREVIEWED || (never.len() as f64) < UNREVIEWED_SHARE * last.len() as f64 {
        return None;
    }
    let rate = |v: &[&History]| -> Option<f64> {
        (!v.is_empty()).then(|| v.iter().filter(|h| h.merged).count() as f64 / v.len() as f64)
    };
    let mut by: BTreeMap<String, usize> = BTreeMap::new();
    for h in &never {
        *by.entry(short(&h.repo).to_string()).or_insert(0) += 1;
    }
    let (top, n_top) = by
        .iter()
        .max_by_key(|(r, n)| (**n, std::cmp::Reverse((*r).clone())))
        .map(|(r, n)| (r.clone(), *n))
        .unwrap_or_default();
    let in_top = n_top * 2 > never.len();
    let asked = never.iter().filter(|h| !h.request_log.is_empty()).count();
    let headline = format!(
        "{} of CoderHelm's pull requests closed without merging, and no person had reviewed {}{}.",
        never.len(),
        if never.len() == 1 { "it" } else { "them" },
        match (in_top, n_top == never.len()) {
            (_, true) => format!(", all in {top}"),
            (true, false) => format!("; {n_top} were in {top}"),
            _ => String::new(),
        }
    );
    let mut ev = String::new();
    if let (Some(a), Some(b)) = (rate(&last), rate(&before)) {
        if before.len() >= MIN_PRS {
            ev.push_str(&format!(
                "CoderHelm merged {}% of its pull requests that closed in the last {WINDOW_DAYS} days, against {}% the {WINDOW_DAYS} days before. ",
                (a * 100.0).round(),
                (b * 100.0).round()
            ));
        }
    }
    ev.push_str(&format!(
        "{} of the {} had a reviewer asked.",
        if asked == 0 {
            "None".to_string()
        } else {
            asked.to_string()
        },
        never.len()
    ));
    let help = if in_top {
        format!("Agree who reviews CoderHelm's work in {top} before it opens more there, and close the ones nobody will take.")
    } else {
        "Agree who reviews CoderHelm's pull requests before it opens more, and close the ones nobody will take.".into()
    };
    never.sort_by_key(|h| (std::cmp::Reverse(h.closed_at), h.number));
    let count = never.len();
    Some(Insight {
        kind: "coderhelm_unreviewed",
        key: "coderhelm_unreviewed".into(),
        headline,
        evidence: ev,
        help,
        prs: never
            .iter()
            .take(LISTED)
            .map(|h| {
                pr_json(
                    h,
                    format!(
                        "closed after {}",
                        dur_words((h.closed_at - h.created_at).max(0))
                    ),
                )
            })
            .collect(),
        count,
        spark: Vec::new(),
        figure: figure(
            "count",
            count as i64,
            "closed, nobody reviewed",
            Some(before_never as i64),
            &format!("the {WINDOW_DAYS} days before"),
        ),
        chart: bar_chart(
            "count",
            weekly_counts(
                hist,
                now,
                "Closed, nobody reviewed",
                unreviewed_close,
                |h| h.closed_at,
            ),
        ),
        score: count as f64 * 3.0,
    })
}

/// A merged pull request with its ready-to-merged time.
type Merged<'a> = (&'a History, i64);

/// Big pull requests take much longer to merge here.
pub fn big_prs(hist: &[&History], now: i64) -> Option<Insight> {
    let (start, end, _) = windows(now);
    let last: Vec<(&History, i64)> = hist
        .iter()
        .filter(|h| counted(h) && is_person(h) && h.merged_at > start && h.merged_at <= end)
        .filter_map(|h| h.cycle_secs().map(|c| (*h, c)))
        .collect();
    let (big, small): (Vec<&Merged>, Vec<&Merged>) =
        last.iter().partition(|(h, _)| lines(h) >= BIG_LINES);
    if big.len() < MIN_PRS || small.len() < MIN_PRS {
        return None;
    }
    let mb = median(&big.iter().map(|x| x.1).collect::<Vec<_>>())?;
    let ms = median(&small.iter().map(|x| x.1).collect::<Vec<_>>())?;
    if mb < ms || !moved(ms, mb, BIG_RATIO, MIN_DELTA_SECS) {
        return None;
    }
    let mut ev = format!(
        "{} of the {} merged in the last {WINDOW_DAYS} days changed {BIG_LINES} lines or more.",
        big.len(),
        last.len()
    );
    let fw = |v: &[&(&History, i64)]| {
        median(
            &v.iter()
                .filter_map(|(h, _)| first_wait(h))
                .collect::<Vec<_>>(),
        )
    };
    if let (Some(a), Some(b)) = (fw(&big), fw(&small)) {
        if a > b {
            ev.push_str(&format!(
                " They waited {} for a first review, against {}.",
                dur_words(a),
                dur_words(b)
            ));
        }
    }
    let mut slow = big.clone();
    slow.sort_by_key(|(h, c)| (std::cmp::Reverse(*c), h.number));
    Some(Insight {
        kind: "big_prs",
        key: "big_prs".into(),
        headline: format!(
            "Pull requests of {BIG_LINES} lines or more take {} to merge here; smaller ones take {}.",
            dur_words(mb),
            dur_words(ms)
        ),
        evidence: ev,
        help: "Where the work allows, split it into smaller pull requests; in this team's history they get reviewed sooner.".into(),
        prs: slow
            .iter()
            .take(LISTED)
            .map(|(h, c)| pr_json(h, format!("{} lines, {} to merge", lines(h), dur_words(*c))))
            .collect(),
        count: big.len(),
        spark: Vec::new(),
        figure: figure("secs", mb, &format!("{BIG_LINES}+ lines"), Some(ms), "smaller ones"),
        chart: line_chart(
            "secs",
            vec![
                weekly_medians(
                    hist,
                    now,
                    &format!("{BIG_LINES}+ lines"),
                    |h| counted(h) && is_person(h) && lines(h) >= BIG_LINES,
                    merged_at,
                    |h| h.cycle_secs(),
                ),
                weekly_medians(
                    hist,
                    now,
                    "Smaller",
                    |h| counted(h) && is_person(h) && lines(h) < BIG_LINES,
                    merged_at,
                    |h| h.cycle_secs(),
                ),
            ],
        ),
        score: big.len() as f64 * ratio_of(ms, mb) * 0.5,
    })
}

/// When someone last worked on an open pull request.
fn touched(r: &PrRecord) -> i64 {
    [
        r.last_author_action_at,
        r.last_reviewer_action_at,
        r.ready_at,
        r.created_at,
    ]
    .into_iter()
    .max()
    .unwrap_or(0)
}

/// One repository holds most of the pull requests nobody has touched for
/// months.
pub fn stale_pile(open: &[&PrRecord], now: i64) -> Option<Insight> {
    let stale: Vec<&PrRecord> = open
        .iter()
        .copied()
        .filter(|r| r.closed_at == 0 && touched(r) > 0 && now - touched(r) >= STALE_SECS)
        .collect();
    let mut by: BTreeMap<String, Vec<&PrRecord>> = BTreeMap::new();
    for r in &stale {
        by.entry(r.repo.to_ascii_lowercase()).or_default().push(r);
    }
    let (_, mut v) = by
        .into_iter()
        .max_by_key(|(k, v)| (v.len(), std::cmp::Reverse(k.clone())))?;
    if v.len() < MIN_STALE || (v.len() as f64) < STALE_SHARE * stale.len() as f64 {
        return None;
    }
    v.sort_by_key(|r| (touched(r), r.number));
    let name = short(&v[0].repo).to_string();
    let drafts = v.iter().filter(|r| r.draft).count();
    let bots = v
        .iter()
        .filter(|r| {
            crate::pr_record::is_bot(&r.author)
                || r.author.to_ascii_lowercase().starts_with("dependabot")
        })
        .count();
    let oldest = now - touched(v[0]);
    let mut ev = format!("The oldest was last touched {} ago.", dur_words(oldest));
    if bots > 0 {
        ev.push_str(&format!(
            " {} opened by a bot.",
            if bots == v.len() {
                "All were".to_string()
            } else {
                format!("{bots} were")
            }
        ));
    }
    if stale.len() > v.len() {
        ev.push_str(&format!(
            " {} more across other repositories.",
            stale.len() - v.len()
        ));
    }
    let count = v.len();
    Some(Insight {
        kind: "stale_pile",
        key: format!("stale_pile:{}", v[0].repo.to_ascii_lowercase()),
        headline: format!(
            "{} in {name} {} sat untouched for over three months{}.",
            plural(count, "pull request", "pull requests"),
            if count == 1 { "has" } else { "have" },
            match drafts {
                0 => String::new(),
                d if d == count => ", all drafts".into(),
                d => format!(", {d} of them drafts"),
            }
        ),
        evidence: ev,
        help: "Close the ones nobody plans to finish; each one still counts as open work and hides the pull requests that need a person.".into(),
        prs: v
            .iter()
            .take(LISTED)
            .map(|r| open_json(r, format!("untouched {}", dur_words(now - touched(r)))))
            .collect(),
        count,
        spark: Vec::new(),
        figure: figure("count", count as i64, "untouched 3 months or more", None, ""),
        chart: bar_chart("count", stale_ages(&v, now)),
        score: count as f64,
    })
}

/// How long the stale pile has sat: how many in each age band.
fn stale_ages(v: &[&PrRecord], now: i64) -> Value {
    let bands: [(&str, i64, i64); 3] = [
        ("3 to 6 months", 90, 180),
        ("6 to 12 months", 180, 365),
        ("Over a year", 365, i64::MAX / DAY),
    ];
    let points: Vec<Value> = bands
        .iter()
        .map(|(label, lo, hi)| {
            let n = v
                .iter()
                .filter(|r| {
                    let d = (now - touched(r)) / DAY;
                    d >= *lo && d < *hi
                })
                .count();
            json!({"label": label, "value": n, "n": n})
        })
        .collect();
    json!({"name": "Untouched for", "points": points})
}

/// Every insight that holds, the strongest first, at most [`MAX_SHOWN`].
pub fn all(hist: &[&History], open: &[&PrRecord], now: i64) -> Vec<Insight> {
    let mut v = repo_review_wait(hist, now);
    // The org's merge time moved by the same repository whose first-review
    // wait moved is one story, told once: by the repository's insight.
    v.extend(merge_time(hist, now).filter(|m| {
        !v.iter().any(|r| {
            r.kind == "repo_review_wait"
                && m.key.strip_prefix("merge_time:") == r.key.strip_prefix("repo_review_wait:")
        })
    }));
    v.extend(coderhelm_wait(hist, open, now));
    v.extend(coderhelm_unreviewed(hist, now));
    v.extend(big_prs(hist, now));
    v.extend(stale_pile(open, now));
    v.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.key.cmp(&b.key)));
    v.truncate(MAX_SHOWN);
    v
}

/// The overview's `insights` field.
pub fn build(hist: &[&History], open: &[&PrRecord], now: i64) -> Value {
    let v = all(hist, open, now);
    json!({
        "days": WINDOW_DAYS,
        "items": v.iter().map(Insight::json).collect::<Vec<_>>(),
        "empty": if v.is_empty() { format!("Nothing unusual in the last {WINDOW_DAYS} days.") } else { String::new() },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pr_record::{RequestEvent, ReviewEvent};

    const NOW: i64 = 1_800_000_000;

    /// A person's merged pull request: ready `ago` before now, first review
    /// `wait` later, merged `cycle` after ready.
    fn pr(repo: &str, n: u64, ago: i64, wait: Option<i64>, cycle: i64) -> History {
        let ready = NOW - ago;
        let mut h = History {
            repo: repo.into(),
            number: n,
            title: format!("Change {n}"),
            author: "ana".into(),
            author_type: "person".into(),
            created_at: ready,
            ready_at: ready,
            merged: true,
            merged_at: ready + cycle,
            closed_at: ready + cycle,
            additions: 40,
            deletions: 10,
            reviews_checked: true,
            source: "events".into(),
            coverage: "human_approved".into(),
            ..Default::default()
        };
        if let Some(w) = wait {
            h.first_human_review_at = ready + w;
            h.review_log = vec![ReviewEvent {
                who: "ben".into(),
                state: "APPROVED".into(),
                at: ready + w,
                human: true,
                ..Default::default()
            }];
        }
        h
    }

    fn refs(v: &[History]) -> Vec<&History> {
        v.iter().collect()
    }

    /// `n` merged in each window of `repo`, waiting `before` then `last`.
    fn waits(repo: &str, n: u64, before: i64, last: i64) -> Vec<History> {
        let mut v = Vec::new();
        for i in 0..n {
            v.push(pr(
                repo,
                i,
                45 * DAY + i as i64 * HOUR,
                Some(before),
                before + HOUR,
            ));
            v.push(pr(
                repo,
                100 + i,
                10 * DAY + i as i64 * HOUR,
                Some(last),
                last + HOUR,
            ));
        }
        v
    }

    #[test]
    fn a_repository_whose_first_review_wait_grew_fires() {
        let v = waits("acme/fernway", 10, 2 * HOUR, 20 * HOUR);
        let got = repo_review_wait(&refs(&v), NOW);
        assert_eq!(got.len(), 1);
        assert_eq!(
            got[0].headline,
            "Pull requests in fernway now wait 20 hours for a first review, up from 2 hours."
        );
        assert_eq!(got[0].count, 10);
        assert!(got[0].prs[0]["url"]
            .as_str()
            .unwrap()
            .starts_with("https://github.com/acme/fernway/pull/"));
    }

    #[test]
    fn a_small_or_short_move_in_first_review_wait_says_nothing() {
        // Doubled, but by only an hour.
        let v = waits("acme/fernway", 10, HOUR, 2 * HOUR);
        assert!(repo_review_wait(&refs(&v), NOW).is_empty());
        // Large, but on too few pull requests.
        let v = waits("acme/fernway", 5, 2 * HOUR, 20 * HOUR);
        assert!(repo_review_wait(&refs(&v), NOW).is_empty());
    }

    #[test]
    fn a_first_reviewer_who_stopped_is_the_driver_and_never_named() {
        let mut v = waits("acme/fernway", 10, 2 * HOUR, 20 * HOUR);
        for h in v.iter_mut().filter(|h| h.number < 100) {
            h.review_log[0].who = "carla".into();
        }
        let got = repo_review_wait(&refs(&v), NOW);
        assert!(!got[0].evidence.contains("carla"), "{}", got[0].evidence);
        assert!(
            got[0]
                .evidence
                .contains("One regular first reviewer went from 10 first reviews to 0."),
            "{}",
            got[0].evidence
        );
    }

    #[test]
    fn the_orgs_merge_time_names_the_repository_that_moved_it() {
        let mut v = Vec::new();
        for i in 0..15 {
            v.push(pr("acme/fernway", i, 45 * DAY, Some(HOUR), 2 * HOUR));
            v.push(pr("acme/depot", 50 + i, 45 * DAY, Some(HOUR), 2 * HOUR));
        }
        for i in 0..20 {
            v.push(pr("acme/fernway", 100 + i, 10 * DAY, Some(HOUR), 30 * HOUR));
        }
        for i in 0..10 {
            v.push(pr("acme/depot", 150 + i, 10 * DAY, Some(HOUR), 2 * HOUR));
        }
        let got = merge_time(&refs(&v), NOW).expect("fires");
        assert!(
            got.headline.ends_with("fernway accounts for most of it."),
            "{}",
            got.headline
        );
        assert!(got.prs.iter().all(|p| p["repo"] == "acme/fernway"));
        // The same on both sides: nothing.
        let same: Vec<History> = (0..30)
            .flat_map(|i| {
                [
                    pr("acme/fernway", i, 45 * DAY, None, 3 * HOUR),
                    pr("acme/fernway", 100 + i, 10 * DAY, None, 4 * HOUR),
                ]
            })
            .collect();
        assert!(merge_time(&refs(&same), NOW).is_none());
    }

    fn ch(mut h: History) -> History {
        h.author = "coderhelm[bot]".into();
        h.author_type = "coderhelm".into();
        h
    }

    fn open_pr(n: u64, author: &str, age: i64) -> PrRecord {
        PrRecord {
            repo: "acme/fernway".into(),
            number: n,
            title: format!("Open {n}"),
            author: author.into(),
            created_at: NOW - age,
            ready_at: NOW - age,
            ..Default::default()
        }
    }

    #[test]
    fn coderhelms_long_wait_against_peoples_fires_with_the_unasked_open_ones() {
        let mut v: Vec<History> = (0..10)
            .map(|i| pr("acme/fernway", i, 10 * DAY, Some(2 * HOUR), 3 * HOUR))
            .collect();
        v.extend((0..10).map(|i| {
            ch(pr(
                "acme/fernway",
                100 + i,
                10 * DAY,
                Some(30 * HOUR),
                31 * HOUR,
            ))
        }));
        let open = [
            open_pr(7, "coderhelm[bot]", 3 * DAY),
            open_pr(8, "ana", 3 * DAY),
        ];
        let o: Vec<&PrRecord> = open.iter().collect();
        let got = coderhelm_wait(&refs(&v), &o, NOW).expect("fires");
        assert_eq!(
            got.headline,
            "CoderHelm's pull requests wait 30 hours for a first review; people's wait 2 hours."
        );
        assert!(got.evidence.contains("1 of its open ones has waited over a day with nobody asked to review, all in fernway."), "{}", got.evidence);
        assert_eq!(got.prs[0]["number"], 7);
        // A short gap: nothing.
        let mut v: Vec<History> = (0..10)
            .map(|i| pr("acme/fernway", i, 10 * DAY, Some(2 * HOUR), 3 * HOUR))
            .collect();
        v.extend((0..10).map(|i| {
            ch(pr(
                "acme/fernway",
                100 + i,
                10 * DAY,
                Some(4 * HOUR),
                5 * HOUR,
            ))
        }));
        assert!(coderhelm_wait(&refs(&v), &o, NOW).is_none());
    }

    fn closed_unmerged(n: u64, reviewed: bool) -> History {
        let mut h = ch(pr(
            "acme/fernway",
            n,
            20 * DAY,
            reviewed.then_some(HOUR),
            14 * DAY,
        ));
        h.merged = false;
        h.merged_at = 0;
        h.coverage = if reviewed {
            "human_approved".into()
        } else {
            "no_review".into()
        };
        h
    }

    #[test]
    fn coderhelms_unreviewed_closes_fire_and_name_the_repository() {
        let mut v: Vec<History> = (0..8).map(|i| closed_unmerged(i, false)).collect();
        v.extend((0..4).map(|i| ch(pr("acme/fernway", 50 + i, 10 * DAY, Some(HOUR), 2 * HOUR))));
        v[0].request_log = vec![RequestEvent {
            who: "ben".into(),
            at: 1,
            removed_at: 0,
        }];
        let got = coderhelm_unreviewed(&refs(&v), NOW).expect("fires");
        assert_eq!(got.headline, "8 of CoderHelm's pull requests closed without merging, and no person had reviewed them, all in fernway.");
        assert!(
            got.evidence.ends_with("1 of the 8 had a reviewer asked."),
            "{}",
            got.evidence
        );
        assert_eq!(got.count, 8);
    }

    #[test]
    fn coderhelms_closes_after_review_or_with_unknown_reviews_say_nothing() {
        let v: Vec<History> = (0..8).map(|i| closed_unmerged(i, true)).collect();
        assert!(coderhelm_unreviewed(&refs(&v), NOW).is_none());
        // Reviews never read: not "nobody reviewed".
        let v: Vec<History> = (0..8)
            .map(|i| {
                let mut h = closed_unmerged(i, false);
                h.source = "search".into();
                h.reviews_checked = false;
                h.review_log.clear();
                h
            })
            .collect();
        assert!(coderhelm_unreviewed(&refs(&v), NOW).is_none());
    }

    #[test]
    fn big_pull_requests_taking_much_longer_fire() {
        let mut v: Vec<History> = (0..20)
            .map(|i| pr("acme/fernway", i, 10 * DAY, Some(HOUR), 2 * HOUR))
            .collect();
        v.extend((0..10).map(|i| {
            let mut h = pr(
                "acme/fernway",
                100 + i,
                10 * DAY,
                Some(10 * HOUR),
                20 * HOUR,
            );
            h.additions = 900;
            h
        }));
        let got = big_prs(&refs(&v), NOW).expect("fires");
        assert_eq!(got.headline, "Pull requests of 500 lines or more take 20 hours to merge here; smaller ones take 2 hours.");
        assert!(
            got.evidence.starts_with("10 of the 30 merged"),
            "{}",
            got.evidence
        );
        // Big ones no slower: nothing.
        for h in v.iter_mut().filter(|h| h.number >= 100) {
            h.merged_at = h.ready_at + 3 * HOUR;
        }
        assert!(big_prs(&refs(&v), NOW).is_none());
    }

    #[test]
    fn a_line_chart_needs_most_weeks_and_says_null_otherwise() {
        // One merge every three days over eight weeks: waits of 20 hours
        // lately, 2 hours before.
        let v: Vec<History> = (0..20u64)
            .map(|i| {
                let w = if i < 10 { 20 * HOUR } else { 2 * HOUR };
                pr(
                    "acme/fernway",
                    i,
                    (2 + 3 * i as i64) * DAY,
                    Some(w),
                    w + HOUR,
                )
            })
            .collect();
        let got = repo_review_wait(&refs(&v), NOW);
        assert_eq!(got[0].figure["now"], 20 * HOUR);
        assert_eq!(got[0].figure["was"], 2 * HOUR);
        assert_eq!(got[0].chart["kind"], "line");
        let pts = got[0].chart["series"][0]["points"].as_array().unwrap();
        assert_eq!(pts.len() as i64, SPARK_WEEKS);
        let sparse = json!({"name": "x", "points": [{"label": "a", "value": 1}, {"label": "b", "value": null}]});
        assert!(line_chart("secs", vec![sparse]).is_null());
    }

    #[test]
    fn a_stale_pile_in_one_repository_fires_and_a_scattered_one_does_not() {
        let mut open: Vec<PrRecord> = (0..6)
            .map(|i| {
                let mut r = open_pr(i, "ana", 200 * DAY);
                r.draft = true;
                r
            })
            .collect();
        let o: Vec<&PrRecord> = open.iter().collect();
        let got = stale_pile(&o, NOW).expect("fires");
        assert_eq!(
            got.headline,
            "6 pull requests in fernway have sat untouched for over three months, all drafts."
        );
        for (i, r) in open.iter_mut().enumerate() {
            r.repo = format!("acme/r{i}");
        }
        let o: Vec<&PrRecord> = open.iter().collect();
        assert!(stale_pile(&o, NOW).is_none());
        // Recently touched: not stale.
        let fresh: Vec<PrRecord> = (0..6)
            .map(|i| {
                let mut r = open_pr(i, "ana", 200 * DAY);
                r.last_author_action_at = NOW - DAY;
                r
            })
            .collect();
        let o: Vec<&PrRecord> = fresh.iter().collect();
        assert!(stale_pile(&o, NOW).is_none());
    }

    #[test]
    fn quiet_history_says_nothing_unusual_and_the_list_is_capped_and_ranked() {
        let calm: Vec<History> = (0..30)
            .flat_map(|i| {
                [
                    pr("acme/fernway", i, 45 * DAY, Some(HOUR), 2 * HOUR),
                    pr("acme/fernway", 100 + i, 10 * DAY, Some(HOUR), 2 * HOUR),
                ]
            })
            .collect();
        let b = build(&refs(&calm), &[], NOW);
        assert_eq!(b["items"].as_array().unwrap().len(), 0);
        assert_eq!(b["empty"], "Nothing unusual in the last 30 days.");
        let v = waits("acme/fernway", 30, 2 * HOUR, 20 * HOUR);
        let got = all(&refs(&v), &[], NOW);
        assert!(got.len() <= MAX_SHOWN);
        assert!(got.windows(2).all(|w| w[0].score >= w[1].score));
    }

    /// The dashboard's fixture: `build` over an invented team, written to
    /// `INSIGHTS_FIXTURE_OUT` when it is set (the e2e checks and the docs
    /// screenshots read it). Without the variable it only checks the team
    /// gives the five kinds a screenshot needs.
    #[test]
    fn invented_team_for_the_dashboard() {
        let titles = [
            "Show delivery windows at checkout",
            "Retry card payments once on timeout",
            "Move tax rates to the pricing service",
            "Add gift notes to orders",
            "Cache shipping quotes for an hour",
            "Split the cart page into sections",
            "Log refunds with their reason",
            "Fix rounding on discounted totals",
        ];
        let reviewers = ["mei", "jonas", "priya"];
        let mut v: Vec<History> = Vec::new();
        let mut n = 400u64;
        let mut next = |repo: &str, ago: i64, wait: Option<i64>, cycle: i64, who: &str| {
            n += 1;
            let mut h = pr(repo, n, ago, wait, cycle);
            h.title = titles[(n % 8) as usize].to_string();
            h.author = ["priya", "tomas", "lena", "omar"][(n % 4) as usize].into();
            if let Some(r) = h.review_log.first_mut() {
                r.who = who.into();
            }
            h
        };
        for i in 0..14i64 {
            // checkout: mei gave most first reviews before, few now.
            let who = if i < 11 { "mei" } else { "jonas" };
            v.push(next(
                "acme/checkout",
                33 * DAY + i * 2 * DAY,
                Some(90 * 60 + i * 600),
                3 * HOUR + i * 600,
                who,
            ));
            let who = if i < 3 {
                "mei"
            } else {
                reviewers[1 + (i % 2) as usize]
            };
            v.push(next(
                "acme/checkout",
                2 * DAY + i * 2 * DAY,
                Some(15 * HOUR + i * 3_000),
                26 * HOUR + i * 3_600,
                who,
            ));
            v.push(next(
                "acme/web",
                33 * DAY + i * 2 * DAY,
                Some(HOUR + i * 300),
                2 * HOUR + i * 600,
                "jonas",
            ));
            v.push(next(
                "acme/web",
                2 * DAY + i * 2 * DAY,
                Some(HOUR + i * 300),
                2 * HOUR + i * 600,
                "priya",
            ));
        }
        for i in 0..16i64 {
            let mut h = next(
                "acme/web",
                2 * DAY + i * 84 * HOUR,
                Some(9 * HOUR + i * 900),
                22 * HOUR + i * 1_800,
                "jonas",
            );
            h.additions = 700 + i as u32 * 40;
            v.push(h);
        }
        for i in 0..16i64 {
            v.push(ch(next(
                "acme/storefront",
                2 * DAY + i * 3 * DAY,
                Some(31 * HOUR + i * 1_800),
                40 * HOUR,
                "priya",
            )));
        }
        for i in 0..7u64 {
            let mut h = closed_unmerged(600 + i, false);
            h.repo = "acme/storefront".into();
            h.title = titles[(i % 8) as usize].to_string();
            if i == 0 {
                h.request_log = vec![RequestEvent {
                    who: "mei".into(),
                    at: h.ready_at,
                    removed_at: 0,
                }];
            }
            v.push(h);
        }
        let mut open: Vec<PrRecord> = (0..3)
            .map(|i| {
                let mut r = open_pr(700 + i, "coderhelm[bot]", (2 + i as i64) * DAY);
                r.repo = "acme/storefront".into();
                r.title = titles[(i + 3) as usize].to_string();
                r
            })
            .collect();
        open.extend((0..6).map(|i| {
            let mut r = open_pr(
                40 + i,
                if i < 4 { "renovate[bot]" } else { "omar" },
                (120 + i as i64 * 9) * DAY,
            );
            r.repo = "acme/legacy-api".into();
            r.draft = true;
            r.title = format!("Bump the build image to {}", 14 + i);
            r
        }));
        let o: Vec<&PrRecord> = open.iter().collect();
        let b = build(&refs(&v), &o, NOW);
        let kinds: Vec<&str> = b["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|i| i["kind"].as_str().unwrap())
            .collect();
        for k in [
            "repo_review_wait",
            "coderhelm_wait",
            "coderhelm_unreviewed",
            "big_prs",
            "stale_pile",
        ] {
            assert!(kinds.contains(&k), "{k} missing from {kinds:?}");
        }
        // Every insight carries its figure and a chart to draw.
        for i in b["items"].as_array().unwrap() {
            assert!(i["figure"]["now"].is_i64(), "{}", i["kind"]);
            assert!(!i["chart"].is_null(), "{} has no chart", i["kind"]);
        }
        if let Ok(path) = std::env::var("INSIGHTS_FIXTURE_OUT") {
            std::fs::write(path, serde_json::to_string_pretty(&b).unwrap()).unwrap();
        }
    }

    /// A team's own history, read from `INSIGHTS_HISTORY_IN` (a JSON list
    /// of history rows) and `INSIGHTS_OPEN_IN` (open records), printed:
    /// for checking the rules against real data on a builder's machine.
    #[test]
    #[ignore]
    fn print_from_files() {
        let Ok(h) = std::env::var("INSIGHTS_HISTORY_IN") else {
            return;
        };
        let hist: Vec<History> =
            serde_json::from_str(&std::fs::read_to_string(h).unwrap()).unwrap();
        let open: Vec<PrRecord> = std::env::var("INSIGHTS_OPEN_IN")
            .ok()
            .map(|p| {
                serde_json::from_str::<Vec<PrRecord>>(&std::fs::read_to_string(p).unwrap()).unwrap()
            })
            .unwrap_or_default();
        let open: Vec<&PrRecord> = open
            .iter()
            .filter(|r| r.closed_at == 0 && r.status == "open")
            .collect();
        let now = std::env::var("INSIGHTS_NOW")
            .ok()
            .and_then(|n| n.parse().ok())
            .unwrap_or(NOW);
        println!(
            "{}",
            serde_json::to_string_pretty(&build(&refs(&hist), &open, now)).unwrap()
        );
    }
}
