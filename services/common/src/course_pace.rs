//! Navigator's sprint forecast, from how past sprints really went on from here.
//!
//! In each of the last closed sprints, how many tickets were finished after
//! the same point of the sprint as now? Each of those sprints is one answer to
//! "how many more will finish", never more than the tickets open now. The
//! likely number is their average and the range is the fewest and the most, so
//! someone who finishes late, early or evenly is forecast that way with no
//! special case:
//!
//!   likely done = done + average over past sprints of min(finished after this point, open now)
//!
//! The team's view counts the team's finishes. A person's own view counts
//! theirs: from Jira's dated record, else from their merged pull requests,
//! else (too little of either) the team's numbers at their part of the open
//! tickets, and the answer says which. A ticket that joined a past sprint
//! after this point of it is not counted when Jira says when it joined: it was
//! not among the tickets open then. What is at risk is exactly what the
//! forecast leaves out. Too little history says so and forecasts nothing,
//! never a zero.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Datelike, TimeZone, Timelike, Utc, Weekday};
use serde_json::{json, Value};

use crate::course_model::Stage;
use crate::pr_history::History;

/// Past sprints needed before the team's numbers mean anything, and the
/// finished tickets they must hold between them.
pub const MIN_SPRINTS: usize = 2;
pub const MIN_FINISHED: usize = 8;
/// The same for one person, counted from the first sprint they finished
/// anything in.
pub const MIN_OWN_SPRINTS: usize = 3;
pub const MIN_OWN_FINISHED: usize = 5;
/// The most past sprints a forecast is read from.
pub const MAX_SPRINTS: usize = 6;

const DAY: i64 = 86_400;

/// One finished ticket of a past sprint.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Finish {
    pub key: String,
    /// The Jira account that had it when it was finished; empty for nobody and
    /// for CoderHelm itself.
    pub by: String,
    pub at: i64,
    /// When it was put in the sprint; 0 when that isn't known.
    pub joined: i64,
}

/// One closed sprint: its name, when it ran (unix seconds), how many tickets
/// were finished in it, and each of them when the Jira app dates them.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PastSprint {
    pub name: String,
    pub start: i64,
    pub end: i64,
    pub done: u32,
    /// `None`: the app is from before it dated them, only the count is known.
    pub finishes: Option<Vec<Finish>>,
}

/// The past sprints as they are kept, or as the older Jira app answers them
/// (`team_sprint.pace.sprints`, counts only).
pub fn past_sprints_of(v: &Value) -> Vec<PastSprint> {
    let text = |v: &Value| v.as_str().unwrap_or("").to_string();
    v.as_array()
        .into_iter()
        .flatten()
        .filter_map(|s| {
            Some(PastSprint {
                name: text(&s["name"]),
                start: s["start"].as_i64()?,
                end: s["end"].as_i64()?,
                done: s["done"].as_u64().unwrap_or(0).min(u32::MAX as u64) as u32,
                finishes: s["finishes"].as_array().map(|f| {
                    f.iter()
                        .map(|f| Finish {
                            key: text(&f[0]),
                            by: text(&f[1]),
                            at: f[2].as_i64().unwrap_or(0),
                            joined: f[3].as_i64().unwrap_or(0),
                        })
                        .collect()
                }),
            })
        })
        .collect()
}

/// The past sprints in the shape they are kept in, read back by
/// [`past_sprints_of`].
pub fn kept_form(past: &[PastSprint]) -> Value {
    past.iter()
        .map(|s| {
            let mut v = json!({"name": s.name, "start": s.start, "end": s.end, "done": s.done});
            if let Some(f) = &s.finishes {
                v["finishes"] = f
                    .iter()
                    .map(|f| json!([f.key, f.by, f.at, f.joined]))
                    .collect();
            }
            v
        })
        .collect()
}

/// The past sprints out of the Jira app's dated answers (each page's
/// `team_sprint.pace`). `from` is how far back the pages reach: a sprint that
/// began before it was only read in part, and is left out. A ticket counts for
/// the sprints it was in that were running when it was finished, or, when none
/// was, for the one that closed less than a day before.
pub fn from_pages(pages: &[Value], from: i64) -> Vec<PastSprint> {
    let mut sprints: BTreeMap<i64, PastSprint> = BTreeMap::new();
    for s in pages
        .iter()
        .filter_map(|p| p["sprints"].as_array())
        .flatten()
    {
        let (Some(id), Some(start), Some(end)) =
            (s["id"].as_i64(), s["start"].as_i64(), s["end"].as_i64())
        else {
            continue;
        };
        sprints.entry(id).or_insert_with(|| PastSprint {
            name: s["name"].as_str().unwrap_or("").to_string(),
            start,
            end,
            done: 0,
            finishes: Some(Vec::new()),
        });
    }
    let mut seen: BTreeSet<&str> = BTreeSet::new();
    for f in pages
        .iter()
        .filter_map(|p| p["finishes"].as_array())
        .flatten()
    {
        let (Some(key), Some(at)) = (f["key"].as_str(), f["at"].as_i64()) else {
            continue;
        };
        if !seen.insert(key) {
            continue;
        }
        let rows: Vec<(i64, i64)> = f["in"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|r| Some((r[0].as_i64()?, r[1].as_i64().unwrap_or(0))))
            .collect();
        let ran = |slack: i64| -> Vec<(i64, i64)> {
            rows.iter()
                .copied()
                .filter(|(id, _)| {
                    sprints
                        .get(id)
                        .is_some_and(|s| at >= s.start && at <= s.end + slack)
                })
                .collect()
        };
        let during = ran(0);
        let hits = if during.is_empty() { ran(DAY) } else { during };
        for (id, joined) in hits {
            if let Some(s) = sprints.get_mut(&id) {
                s.done += 1;
                s.finishes.get_or_insert_with(Vec::new).push(Finish {
                    key: key.to_string(),
                    by: f["by"].as_str().unwrap_or("").to_string(),
                    at,
                    joined,
                });
            }
        }
    }
    let mut out: Vec<PastSprint> = sprints.into_values().filter(|s| s.start >= from).collect();
    out.sort_by_key(|s| std::cmp::Reverse(s.end));
    out
}

fn words_of(name: &str) -> BTreeSet<String> {
    name.to_lowercase()
        .split(|c: char| !c.is_alphabetic())
        .filter(|w| !w.is_empty())
        .map(str::to_string)
        .collect()
}

/// The last closed sprints of the same team as the sprint `name` (which began
/// at `start`), newest first: one project often runs several teams' sprints
/// side by side, and their finishes are not this team's. A team is told by the
/// words that come back from sprint to sprint: in "Web sprint 12 - Falcon"
/// they are "web sprint", for "Falcon" is that one sprint's own. When no past
/// sprint shares them (a team that names its sprints freely), the newest of
/// all are used.
pub fn same_team(past: &[PastSprint], name: &str, start: i64) -> Vec<PastSprint> {
    let mut sorted: Vec<&PastSprint> = past.iter().collect();
    sorted.sort_by_key(|s| std::cmp::Reverse(s.end));
    // When each word was first and last seen: side by side sprints that share
    // a nickname start together.
    let mut seen: BTreeMap<String, (i64, i64)> = BTreeMap::new();
    for (n, at) in sorted
        .iter()
        .map(|s| (s.name.as_str(), s.start))
        .chain([(name, start)])
    {
        for w in words_of(n) {
            let e = seen.entry(w).or_insert((at, at));
            *e = (e.0.min(at), e.1.max(at));
        }
    }
    let team = |n: &str| -> BTreeSet<String> {
        words_of(n)
            .into_iter()
            .filter(|w| seen.get(w).is_some_and(|(a, b)| b - a > DAY))
            .collect()
    };
    let own = team(name);
    let same: Vec<&PastSprint> = sorted
        .iter()
        .copied()
        .filter(|s| !own.is_empty() && team(&s.name) == own)
        .collect();
    if same.is_empty() { sorted } else { same }
        .into_iter()
        .cloned()
        .collect()
}

fn utc(t: i64) -> Option<DateTime<Utc>> {
    Utc.timestamp_opt(t, 0).single()
}

/// The working days of `[from, to)` counted by [`working_days`], each as the
/// start (UTC midnight) of its day.
pub fn working_day_starts(from: i64, to: i64) -> Vec<i64> {
    let mut out = Vec::new();
    if to <= from {
        return out;
    }
    let (Some(a), Some(b)) = (utc(from), utc(to)) else {
        return out;
    };
    let mut d = a.date_naive();
    let last = b.date_naive();
    while d <= last {
        let counts = d < last || b.hour() >= 12 || a.date_naive() == last;
        if counts && !matches!(d.weekday(), Weekday::Sat | Weekday::Sun) {
            if let Some(t) = d.and_hms_opt(0, 0, 0) {
                out.push(t.and_utc().timestamp());
            }
        }
        d = match d.succ_opt() {
            Some(x) => x,
            None => break,
        };
    }
    out
}

/// Whole working days (Monday to Friday) of `[from, to)`, by calendar day. The
/// first day counts. The last counts only when the time runs to its noon: a
/// sprint that ends at midnight in the team's own zone is written a few hours
/// into the next day in UTC, and that day is not one of its days.
pub fn working_days(from: i64, to: i64) -> u32 {
    if to <= from {
        return 0;
    }
    let (Some(a), Some(b)) = (utc(from), utc(to)) else {
        return 0;
    };
    let mut d = a.date_naive();
    let last = b.date_naive();
    let mut n = 0;
    while d <= last {
        let counts = d < last || b.hour() >= 12 || a.date_naive() == last;
        if counts && !matches!(d.weekday(), Weekday::Sat | Weekday::Sun) {
            n += 1;
        }
        d = match d.succ_opt() {
            Some(x) => x,
            None => break,
        };
    }
    n
}

// ── Whose finishes ──────────────────────────────────────────────────────────

/// A ticket's merged pull requests: when the last one merged, and who wrote
/// them or asked CoderHelm for them (GitHub logins, lower case).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Merged {
    pub at: i64,
    pub people: BTreeSet<String>,
}

/// The merged pull requests of the team's history, by the ticket they name.
pub fn merged_of(history: &[History]) -> BTreeMap<String, Merged> {
    let mut out: BTreeMap<String, Merged> = BTreeMap::new();
    for h in history.iter().filter(|h| h.merged && h.merged_at > 0) {
        let who = if h.author_type == "person" {
            &h.author
        } else {
            &h.requester
        };
        for key in crate::course_state::keys_of_pr(&h.title, "") {
            let m = out.entry(key).or_default();
            m.at = m.at.max(h.merged_at);
            if !who.is_empty() {
                m.people.insert(who.to_lowercase());
            }
        }
    }
    out
}

/// The person whose own view is forecast.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Person {
    /// Their Jira accounts, by a link or a match.
    pub accounts: BTreeSet<String>,
    /// Their GitHub login.
    pub login: String,
    /// Tickets they gave to CoderHelm.
    pub given: BTreeSet<String>,
}

/// Where the numbers of a forecast come from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    /// The team's finishes.
    Team,
    /// The person's own, from Jira's record.
    OwnJira,
    /// The person's own, from their merged pull requests.
    OwnPrs,
    /// The team's, at the person's part of the open tickets.
    TeamShare,
}

impl Source {
    pub fn as_str(self) -> &'static str {
        match self {
            Source::Team => "team",
            Source::OwnJira => "own_jira",
            Source::OwnPrs => "own_pull_requests",
            Source::TeamShare => "team_share",
        }
    }
}

/// Everything a forecast is worked out from besides the sprint itself.
#[derive(Debug, Clone, Default)]
pub struct Record<'a> {
    /// The team's past sprints, newest first ([`same_team`]); `None` when they
    /// were not read.
    pub past: Option<&'a [PastSprint]>,
    pub merged: Option<&'a BTreeMap<String, Merged>>,
    /// How far back (unix seconds) `merged` reaches.
    pub merged_from: i64,
    /// Set for a person's own view.
    pub person: Option<&'a Person>,
    /// The person's part of the sprint's open tickets: theirs, and everyone's.
    pub share: (usize, usize),
}

/// The sprints of `past` that hold the person's own finishes only, or `None`
/// when that is too little to go by. Sprints from before the first one they
/// finished anything in are not theirs; one they finished nothing in since is.
fn own_sprints(
    past: &[PastSprint],
    theirs: impl Fn(&PastSprint) -> Option<Vec<Finish>>,
) -> Option<Vec<PastSprint>> {
    let mut out: Vec<PastSprint> = past
        .iter()
        .map_while(|s| {
            let f = theirs(s)?;
            Some(PastSprint {
                done: f.len() as u32,
                finishes: Some(f),
                ..s.clone()
            })
        })
        .collect();
    while out.last().is_some_and(|s| s.done == 0) {
        out.pop();
    }
    let finished: usize = out.iter().map(|s| s.done as usize).sum();
    (out.len() >= MIN_OWN_SPRINTS && finished >= MIN_OWN_FINISHED).then_some(out)
}

/// The person's own past sprints and where they were read.
fn own_record(past: &[PastSprint], r: &Record) -> Option<(Vec<PastSprint>, Source)> {
    let p = r.person?;
    let login = p.login.to_lowercase();
    let wrote = |m: &Merged| !login.is_empty() && m.people.contains(&login);
    // In Jira: theirs when it was finished, theirs to give to CoderHelm, or
    // done with their pull request: what their own view shows of a sprint.
    let credited = |f: &Finish| {
        p.accounts.contains(&f.by)
            || (f.by.is_empty() && p.given.contains(&f.key))
            || r.merged.and_then(|m| m.get(&f.key)).is_some_and(wrote)
    };
    let jira = own_sprints(past, |s| {
        let f = s.finishes.as_ref()?;
        Some(f.iter().filter(|f| credited(f)).cloned().collect())
    });
    if let Some(s) = jira {
        return Some((s, Source::OwnJira));
    }
    let prs = own_sprints(past, |s| {
        (s.start >= r.merged_from).then(|| {
            r.merged
                .into_iter()
                .flatten()
                .filter(|(_, m)| wrote(m) && m.at >= s.start && m.at <= s.end)
                .map(|(k, m)| Finish {
                    key: k.clone(),
                    at: m.at,
                    ..Finish::default()
                })
                .collect()
        })
    });
    prs.map(|s| (s, Source::OwnPrs))
}

// ── From this point on ──────────────────────────────────────────────────────

/// The same point of the past sprint `s` as `now` is of the sprint `(start,
/// end)`: as long after it began, or, when they are not equally long, as far
/// through it. `None` when they are too unlike to compare.
fn same_point(s: &PastSprint, now: i64, (start, end): (i64, i64)) -> Option<i64> {
    let (len, then) = (end - start, s.end - s.start);
    let off = (then - len).abs();
    if len <= 0 || then <= 0 || off > (2 * DAY).max(len / 3) {
        return None;
    }
    let gone = (now - start).clamp(0, len);
    Some(if off <= 2 * DAY {
        s.start + gone
    } else {
        s.start + (gone as f64 * then as f64 / len as f64) as i64
    })
}

/// How many of the sprint's tickets were finished after `point` of it. With
/// only a count for the whole sprint, its part of the working days left then.
fn more_after(
    s: &PastSprint,
    point: i64,
    merged: Option<&BTreeMap<String, Merged>>,
    at_start: bool,
) -> f64 {
    let Some(_) = &s.finishes else {
        let all = working_days(s.start, s.end);
        return if at_start {
            s.done as f64
        } else if all == 0 {
            0.0
        } else {
            s.done as f64 * working_days(point, s.end).min(all) as f64 / all as f64
        };
    };
    more_between(s, point, i64::MAX, merged)
}

/// How many of the tickets open at `point` of a past sprint were finished
/// after it and by `until`; 0 when the sprint holds only a count.
fn more_between(
    s: &PastSprint,
    point: i64,
    until: i64,
    merged: Option<&BTreeMap<String, Merged>>,
) -> f64 {
    let Some(finishes) = &s.finishes else {
        return 0.0;
    };
    finishes
        .iter()
        .filter(|f| f.at > point && f.at <= until)
        // It joined later: it was not one of the tickets open at that point.
        .filter(|f| f.joined <= point)
        // Navigator counts a ticket done once its work is merged, so one that
        // was merged and only waited for its status was done already.
        .filter(|f| {
            merged
                .and_then(|m| m.get(&f.key))
                .is_none_or(|m| m.at > point)
        })
        .count() as f64
}

/// One ticket of the sprint as the forecast reads it, in the order the board
/// shows them. `stuck` is why it is stuck, when it is.
#[derive(Debug, Clone)]
pub struct Item {
    pub key: String,
    pub stage: Stage,
    pub stuck: Option<String>,
    /// When it was finished (unix seconds); 0 when open or not known.
    pub done_at: i64,
}

fn finished(s: Stage) -> bool {
    matches!(s, Stage::Merged | Stage::Deployed | Stage::DoneNoCode)
}

/// The order tickets are left out in when not all of them should finish: work
/// in review or in progress finishes more often than work not started.
fn left_out(open: &[&Item], n: usize) -> Vec<Value> {
    let place = |i: &Item| match i.stage {
        Stage::InReview => 3,
        _ if i.stuck.is_some() => 0,
        Stage::Building => 2,
        _ => 1,
    };
    let mut ranked: Vec<(usize, &Item)> = open.iter().copied().enumerate().collect();
    // Within a group the last in the order goes first; the stuck keep theirs.
    ranked.sort_by_key(|(at, i)| {
        let p = place(i);
        (p, if p == 0 { *at as i64 } else { -(*at as i64) })
    });
    ranked
        .into_iter()
        .take(n)
        .map(|(_, i)| {
            let more = "more is open than usually finishes from here";
            let reason = match (&i.stuck, i.stage) {
                (Some(why), _) => format!("Stuck, and {more}: {why}"),
                (None, Stage::InReview) => format!("In review, but {more}."),
                (None, Stage::Building) => format!("In progress, but {more}."),
                _ => "Not started, and low in the order.".to_string(),
            };
            json!({"key": i.key, "reason": reason})
        })
        .collect()
}

/// "5 to 9 more", "3 more each time", "nothing more".
fn more_words(low: i64, high: i64) -> String {
    match (low, high) {
        (_, 0) => "nothing more".into(),
        (a, b) if a == b => format!("{b} more each time"),
        _ => format!("{low} to {high} more"),
    }
}

/// One sentence when most finishes of these sprints come in their second
/// half, from the counts themselves; `None` when they don't.
fn late_words(used: &[&PastSprint], team: bool) -> Option<String> {
    let (mut all, mut late, mut later) = (0, 0, 0);
    for s in used {
        let f = s.finishes.as_ref()?;
        let half = s.start + (s.end - s.start) / 2;
        let n = f.iter().filter(|f| f.at >= half).count();
        all += f.len();
        late += n;
        later += usize::from(n * 2 > f.len());
    }
    (all >= 10 && late * 10 >= all * 6 && later * 3 >= used.len() * 2).then(|| {
        format!(
            " {} more in the second half of a sprint: {late} of {all} in those.",
            if team {
                "The team finishes"
            } else {
                "You finish"
            }
        )
    })
}

/// Of `n` past sprints, how many of the fewest are set aside for "at least":
/// one from three on, so "at least" is what all but one of them reached.
fn set_aside(n: usize) -> usize {
    usize::from(n >= 3)
}

/// The sprint day by day, for a chart of tickets done: the working days, which
/// of them is today, how many of the sprint's tickets were done by the end of
/// each day up to today, and (with `from_here`) what the past sprints went on
/// to finish by the end of each day from today: their average, and the
/// fewest and the most of them. The last day's are the forecast and its
/// range.
struct FromHere<'a> {
    used: &'a [&'a PastSprint],
    merged: Option<&'a BTreeMap<String, Merged>>,
    part: f64,
}

fn curve(items: &[Item], now: i64, (start, end): (i64, i64), from_here: Option<FromHere>) -> Value {
    let days = working_day_starts(start, end);
    if days.is_empty() || now < start {
        return Value::Null;
    }
    let last = days.len() - 1;
    // Today, or the next working day on a weekend; the last once it is over.
    let today = days.iter().filter(|d| **d + DAY <= now).count().min(last);
    let done_now = items.iter().filter(|i| finished(i.stage)).count();
    let done: Vec<usize> = (0..=today)
        .map(|d| {
            if d == today {
                return done_now;
            }
            // A finished ticket with no date is counted from today.
            items
                .iter()
                .filter(|i| finished(i.stage) && i.done_at > 0 && i.done_at < days[d] + DAY)
                .count()
        })
        .collect();
    let mut out = json!({"days": days, "today": today, "done": done, "likely": Value::Null, "low": Value::Null, "high": Value::Null});
    let Some(h) = from_here else {
        return out;
    };
    let open = (items.len() - done_now) as f64;
    let n = h.used.len();
    if n == 0 || now >= end || h.used.iter().any(|s| s.finishes.is_none()) {
        return out;
    }
    let (mut likely, mut low, mut high) = (Vec::new(), Vec::new(), Vec::new());
    for (d, day) in days.iter().enumerate().skip(today) {
        let mut each: Vec<f64> = h
            .used
            .iter()
            .map(|s| {
                let Some(p) = same_point(s, now, (start, end)) else {
                    return 0.0;
                };
                // The last day runs to wherever the sprint's own finishes do.
                let until = if d == last {
                    i64::MAX
                } else {
                    same_point(s, (*day + DAY).min(end), (start, end)).unwrap_or(s.end)
                };
                (more_between(s, p, until, h.merged) * h.part).min(open)
            })
            .collect();
        let mean = (each.iter().sum::<f64>() / n as f64).round() as usize;
        each.sort_by(|a, b| a.total_cmp(b));
        likely.push(done_now + mean);
        low.push(done_now + each[0].round() as usize);
        high.push(done_now + each[n - 1].round() as usize);
    }
    out["likely"] = json!(likely);
    out["low"] = json!(low);
    out["high"] = json!(high);
    out
}

/// The forecast, as the page's JSON fields (merged into `forecast`). `sprint`
/// is when the sprint starts and ends.
pub fn forecast(items: &[Item], record: &Record, now: i64, sprint: (i64, i64)) -> Value {
    let (start, end) = sprint;
    let total = items.len();
    let open: Vec<&Item> = items.iter().filter(|i| !finished(i.stage)).collect();
    let done = total - open.len();
    let days_left = if end > now {
        ((end - now) as f64 / DAY as f64).ceil() as i64
    } else {
        0
    };
    let mut out = json!({
        "total": total, "done": done, "likely_done": Value::Null, "range": Value::Null,
        "at_risk": [], "unknown": 0, "unknown_items": [], "days_left": days_left,
        // Today is one of the days left.
        "workdays_left": working_days(now.max(start), end),
        "workdays_total": if start > 0 { json!(working_days(start, end)) } else { Value::Null },
    });
    let dated = start > 0 && end > start;
    let alike: Vec<PastSprint> = record
        .past
        .unwrap_or_default()
        .iter()
        .filter(|s| same_point(s, now, sprint).is_some())
        .cloned()
        .collect();
    let (past, source) = own_record(&alike, record).unwrap_or((
        alike,
        if record.person.is_some() {
            Source::TeamShare
        } else {
            Source::Team
        },
    ));
    let used: Vec<&PastSprint> = past.iter().take(MAX_SPRINTS).collect();
    let finishes: usize = used.iter().map(|s| s.done as usize).sum();
    let own = matches!(source, Source::OwnJira | Source::OwnPrs);
    if !dated || (!own && (used.len() < MIN_SPRINTS || finishes < MIN_FINISHED)) {
        out["pace"] = json!({"state": "thin"});
        out["basis"] = json!(match (record.past, dated) {
            (_, false) => "Not enough history to forecast yet: this sprint has no start and end date.",
            (None, _) => "Not enough history to forecast yet: the past sprints haven't been read from Jira yet.",
            _ => "Not enough history to forecast yet: it needs at least two finished sprints about as long as this one.",
        });
        if dated {
            out["curve"] = curve(items, now, sprint, None);
        }
        return out;
    }
    let (theirs, everyones) = record.share;
    let part = if source == Source::TeamShare && everyones > theirs {
        theirs as f64 / everyones as f64
    } else {
        1.0
    };
    // Once the sprint is over nothing more finishes in it.
    let over = now >= end;
    // Each past sprint's answer, newest first.
    let whole: Vec<f64> = used
        .iter()
        .map(|s| {
            let point = same_point(s, now, sprint).unwrap_or(s.end);
            more_after(s, point, record.merged, now <= start)
        })
        .collect();
    let capped: Vec<f64> = whole
        .iter()
        .map(|n| {
            if over {
                0.0
            } else {
                (n * part).min(open.len() as f64)
            }
        })
        .collect();
    let least = |v: &[f64]| v.iter().copied().fold(f64::INFINITY, f64::min).round() as i64;
    let most = |v: &[f64]| v.iter().copied().fold(0.0, f64::max).round() as i64;
    let likely = done + (capped.iter().sum::<f64>() / capped.len() as f64).round() as usize;
    let (low, high) = (done as i64 + least(&capped), done as i64 + most(&capped));
    let n = used.len();
    let counts_only = used.iter().any(|s| s.finishes.is_none());
    let more = more_words(least(&whole), most(&whole));
    let team_did = if counts_only {
        let all: Vec<f64> = used.iter().map(|s| s.done as f64).collect();
        let span = |a: i64, b: i64| {
            if a == b {
                b.to_string()
            } else {
                format!("{a} to {b}")
            }
        };
        format!(
            "the team finished {} tickets in each of its last {n} sprints. Spread evenly over a sprint, that is {} more from here",
            span(least(&all), most(&all)),
            span(least(&whole), most(&whole))
        )
    } else {
        format!("at this point in its last {n} sprints the team went on to finish {more}")
    };
    let joined = used
        .iter()
        .filter_map(|s| s.finishes.as_ref())
        .flatten()
        .any(|f| f.joined > 0);
    let aside = match source {
        Source::OwnPrs => " Counted from your merged pull requests, so tickets that joined a sprint later are in it.",
        _ if joined => " Tickets that joined a sprint later aren't counted.",
        _ => "",
    };
    let late = if counts_only || now >= start + (end - start) / 2 {
        None
    } else {
        late_words(&used, !own)
    };
    out["basis"] = json!(if open.is_empty() {
        "Every ticket is done.".to_string()
    } else if over {
        format!("{done} done, and the sprint is over.")
    } else {
        let so_far = format!("{done} done and {} still open.", open.len());
        let late = late.unwrap_or_default();
        match source {
            Source::OwnJira | Source::OwnPrs => format!(
                "{so_far} At this point in your last {n} sprints you went on to finish {more}.{aside}{late}"
            ),
            Source::Team => {
                let mut s = team_did;
                s[..1].make_ascii_uppercase();
                format!("{so_far} {s}.{aside}{late}")
            }
            Source::TeamShare => format!(
                "{so_far} There isn't enough history of your own yet, so this is your part of the team's, {theirs} of its {} open tickets: {team_did}.{aside}",
                everyones.max(theirs)
            ),
        }
    });
    out["likely_done"] = json!(likely);
    out["range"] = json!({"low": low, "high": high});
    out["at_risk"] = json!(left_out(&open, total - likely));
    // What all but the fewest of those sprints reached from here, and how many
    // of them would have finished everything open now.
    let k = set_aside(n);
    let mut sorted = capped.clone();
    sorted.sort_by(|a, b| a.total_cmp(b));
    let at_least = json!({"done": done + sorted[k].round() as usize, "sprints": n - k, "of": n});
    let all_in = capped
        .iter()
        .filter(|c| !open.is_empty() && **c + 0.5 >= open.len() as f64)
        .count();
    // How many of those sprints' finishes came in their second half.
    let halves = (!counts_only).then(|| {
        let (mut late, mut all) = (0, 0);
        for s in &used {
            let half = s.start + (s.end - s.start) / 2;
            let f = s.finishes.as_deref().unwrap_or_default();
            late += f.iter().filter(|f| f.at >= half).count();
            all += f.len();
        }
        json!({"second": late, "all": all, "mostly_second": all >= 10 && late * 10 >= all * 6})
    });
    out["curve"] = curve(
        items,
        now,
        sprint,
        Some(FromHere {
            used: &used,
            merged: record.merged,
            part,
        }),
    );
    out["pace"] = json!({
        "state": "ok",
        "source": source.as_str(),
        "yours": record.person.is_some(),
        "sprints": n,
        "finished": finishes,
        "at_least": if over || open.is_empty() { Value::Null } else { at_least },
        "all_in": if over || open.is_empty() { Value::Null } else { json!(all_in) },
        "open": open.len(),
        "halves": halves,
        // How many more were finished from this point on, sprint by sprint,
        // newest first: what the likely number and the range come from.
        "past": if counts_only { Value::Null } else {
            used.iter().zip(&whole).map(|(s, n)| json!({"name": s.name, "more": *n as u64})).collect()
        },
    });
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    // 2026-10-05 is a Monday: two-week sprints that begin on it, one after
    // the other.
    const MON: i64 = 1_791_158_400;
    /// The sprint being forecast is the one after the past ones.
    const NOW_SPRINT: i64 = MON + 10 * 14 * DAY;
    const SPRINT: (i64, i64) = (NOW_SPRINT, NOW_SPRINT + 14 * DAY);

    /// Noon of day `d` (0: the first Monday) of the sprint.
    fn day(d: i64) -> i64 {
        NOW_SPRINT + d * DAY + DAY / 2
    }

    /// The sprint `ago` sprints back, with a ticket finished in the morning
    /// of each of `days`, all `by` the same person.
    fn sprint_by(ago: i64, by: &str, days: &[i64]) -> PastSprint {
        let start = NOW_SPRINT - ago * 14 * DAY;
        PastSprint {
            name: format!("Web sprint {}", 20 - ago),
            start,
            end: start + 14 * DAY,
            done: days.len() as u32,
            finishes: Some(
                days.iter()
                    .enumerate()
                    .map(|(n, d)| Finish {
                        key: format!("ACME-{}{n:02}", 10 + ago),
                        by: by.into(),
                        at: start + d * DAY + DAY / 4,
                        joined: start,
                    })
                    .collect(),
            ),
        }
    }

    fn sprint(ago: i64, days: &[i64]) -> PastSprint {
        sprint_by(ago, "acct-ana", days)
    }

    fn counted(ago: i64, done: u32) -> PastSprint {
        PastSprint {
            done,
            finishes: None,
            ..sprint(ago, &[])
        }
    }

    fn items(done: usize, open: usize) -> Vec<Item> {
        (0..done + open)
            .map(|n| Item {
                key: format!("ACME-{n}"),
                stage: if n < done {
                    Stage::DoneNoCode
                } else {
                    Stage::Ready
                },
                stuck: None,
                done_at: 0,
            })
            .collect()
    }

    fn ana() -> Person {
        Person {
            accounts: BTreeSet::from(["acct-ana".to_string()]),
            login: "ana-dev".into(),
            given: BTreeSet::new(),
        }
    }

    fn team_view(items: &[Item], past: &[PastSprint], now: i64) -> Value {
        let r = Record {
            past: Some(past),
            ..Record::default()
        };
        checked(forecast(items, &r, now, SPRINT))
    }

    fn own_view(items: &[Item], past: &[PastSprint], now: i64) -> Value {
        let p = ana();
        let open = items.iter().filter(|i| !finished(i.stage)).count();
        let r = Record {
            past: Some(past),
            person: Some(&p),
            share: (open, open * 4),
            ..Record::default()
        };
        checked(forecast(items, &r, now, SPRINT))
    }

    /// Every number of a forecast agrees with the others, whatever it is.
    fn checked(v: Value) -> Value {
        let v = curve_checked(v);
        if v["likely_done"].is_null() {
            assert_eq!(v["at_risk"], json!([]), "{v}");
            assert!(v["range"].is_null(), "{v}");
            return v;
        }
        let n = |v: &Value| v.as_i64().unwrap();
        let (done, likely, total) = (n(&v["done"]), n(&v["likely_done"]), n(&v["total"]));
        let (low, high) = (n(&v["range"]["low"]), n(&v["range"]["high"]));
        assert!(
            done <= low && low <= likely && likely <= high && high <= total,
            "{v}"
        );
        assert_eq!(
            v["at_risk"].as_array().unwrap().len() as i64,
            total - likely,
            "{v}"
        );
        let basis = v["basis"].as_str().unwrap();
        assert!(!basis.contains(" a day"), "{basis}");
        // What a reader does with the sprints shown: cap each at what is open
        // now and take the average.
        if let (Some(past), "team" | "own_jira" | "own_pull_requests") = (
            v["pace"]["past"].as_array(),
            v["pace"]["source"].as_str().unwrap(),
        ) {
            let each: Vec<i64> = past
                .iter()
                .map(|p| n(&p["more"]).min(total - done))
                .collect();
            if n(&v["days_left"]) > 0 {
                let mean = (each.iter().sum::<i64>() as f64 / each.len() as f64).round() as i64;
                assert_eq!(likely, done + mean, "{v}");
                assert_eq!(low, done + each.iter().min().unwrap(), "{v}");
                assert_eq!(high, done + each.iter().max().unwrap(), "{v}");
            }
        }
        v
    }

    /// The day by day curve agrees with the forecast: as many days as the
    /// sprint has working days, done so far never falling and ending at what
    /// is done, and from today the average inside its band, never falling,
    /// never past the sprint's tickets, ending at the headline and its range.
    fn curve_checked(v: Value) -> Value {
        let c = &v["curve"];
        if c.is_null() {
            return v;
        }
        let list = |k: &str| -> Option<Vec<i64>> {
            c[k].as_array()
                .map(|a| a.iter().map(|x| x.as_i64().unwrap()).collect())
        };
        let days = c["days"].as_array().unwrap().len();
        assert_eq!(days as i64, v["workdays_total"].as_i64().unwrap(), "{v}");
        let today = c["today"].as_u64().unwrap() as usize;
        assert!(today < days, "{v}");
        let done = list("done").unwrap();
        assert_eq!(done.len(), today + 1, "{v}");
        assert!(done.windows(2).all(|w| w[0] <= w[1]), "{v}");
        assert_eq!(done[today], v["done"].as_i64().unwrap(), "{v}");
        let Some(likely) = list("likely") else {
            return v;
        };
        let (low, high) = (list("low").unwrap(), list("high").unwrap());
        assert_eq!(likely.len(), days - today, "{v}");
        let total = v["total"].as_i64().unwrap();
        for d in 0..likely.len() {
            assert!(
                done[today] <= low[d]
                    && low[d] <= likely[d]
                    && likely[d] <= high[d]
                    && high[d] <= total,
                "{v}"
            );
        }
        for l in [&likely, &low, &high] {
            assert!(l.windows(2).all(|w| w[0] <= w[1]), "{v}");
        }
        assert_eq!(likely.last(), v["likely_done"].as_i64().as_ref(), "{v}");
        assert_eq!(low.last(), v["range"]["low"].as_i64().as_ref(), "{v}");
        assert_eq!(high.last(), v["range"]["high"].as_i64().as_ref(), "{v}");
        if let Some(a) = v["pace"]["at_least"]["done"].as_i64() {
            assert!(
                *low.last().unwrap() <= a && a <= *high.last().unwrap(),
                "{v}"
            );
        }
        v
    }

    fn nums(v: &Value) -> (i64, i64, i64) {
        (
            v["range"]["low"].as_i64().unwrap(),
            v["likely_done"].as_i64().unwrap(),
            v["range"]["high"].as_i64().unwrap(),
        )
    }

    /// Finishes everything in the last days of a sprint.
    const LATE: &[i64] = &[2, 8, 9, 10, 10, 11, 11];
    /// Finishes most of it in the first days.
    const EARLY: &[i64] = &[0, 1, 1, 2, 2, 3, 10];

    #[test]
    fn a_late_finisher_and_an_early_one_are_told_apart_at_the_same_point() {
        let late: Vec<_> = (1..=5).map(|k| sprint(k, LATE)).collect();
        let early: Vec<_> = (1..=5).map(|k| sprint(k, EARLY)).collect();
        // The same seven finished in every sprint of both, and the middle of
        // this one with one done.
        let v = own_view(&items(1, 7), &late, day(7));
        assert_eq!(nums(&v), (7, 7, 7));
        assert_eq!(v["pace"]["source"], "own_jira");
        let v = own_view(&items(1, 7), &early, day(7));
        assert_eq!(nums(&v), (2, 2, 2));
        assert_eq!(v["at_risk"].as_array().unwrap().len(), 6);
    }

    #[test]
    fn the_words_are_the_persons_own_sprints_from_this_point_on() {
        let past = [
            sprint(1, &[1, 4, 5, 7, 8, 9]),
            sprint(2, &[1, 2, 4, 5, 8, 9, 10, 10, 11, 11]),
            sprint(3, &[0, 4, 7, 8, 9, 10, 11]),
        ];
        let v = own_view(&items(1, 9), &past, day(3));
        assert_eq!(
            v["basis"],
            "1 done and 9 still open. At this point in your last 3 sprints you went on to finish 5 to 8 more. Tickets that joined a sprint later aren't counted. You finish more in the second half of a sprint: 14 of 23 in those."
        );
        assert_eq!(nums(&v), (6, 7, 9));
        assert_eq!(
            v["pace"]["past"],
            json!([
                {"name": "Web sprint 19", "more": 5},
                {"name": "Web sprint 18", "more": 8},
                {"name": "Web sprint 17", "more": 6},
            ])
        );
    }

    #[test]
    fn it_follows_the_sprint_from_its_first_day_to_its_last() {
        let past: Vec<_> = (1..=4).map(|k| sprint(k, &[1, 3, 4, 8, 9, 11])).collect();
        let more = |now: i64| {
            let v = own_view(&items(0, 10), &past, now);
            v["likely_done"].as_i64().unwrap()
        };
        // Before it starts, the first noon, day 4, the weekend, the second
        // Thursday, the last noon with a finish that morning behind it.
        assert_eq!(more(NOW_SPRINT - DAY), 6);
        assert_eq!(more(day(0)), 6);
        assert_eq!(more(day(3)), 4);
        assert_eq!(more(day(5)), 3);
        assert_eq!(more(day(6)), 3);
        assert_eq!(more(day(10)), 1);
        assert_eq!(more(day(11)), 0);
        let last = own_view(&items(5, 2), &past, day(11));
        assert_eq!(nums(&last), (5, 5, 5));
        assert!(last["basis"]
            .as_str()
            .unwrap()
            .contains("you went on to finish nothing more"));
        // Over: nothing more finishes in it.
        let over = own_view(&items(5, 2), &past, SPRINT.1 + 1);
        assert_eq!(over["basis"], "5 done, and the sprint is over.");
        assert_eq!(nums(&over), (5, 5, 5));
    }

    #[test]
    fn no_more_than_what_is_open_counts_from_any_sprint() {
        // Eleven more twice and one once, with three open: not three for sure.
        let past = [
            sprint(1, &[4, 5, 5, 6, 7, 7, 8, 8, 9, 10, 11]),
            sprint(2, &[4, 5, 5, 6, 7, 7, 8, 8, 9, 10, 11]),
            sprint(3, &[0, 1, 9]),
        ];
        let v = own_view(&items(2, 3), &past, day(3));
        assert_eq!(nums(&v), (3, 4, 5));
        assert!(v["basis"].as_str().unwrap().contains("finish 1 to 11 more"));
        let all = own_view(&items(2, 1), &past, day(3));
        assert_eq!(nums(&all), (3, 3, 3));
        assert_eq!(all["at_risk"], json!([]));
        assert_eq!(
            own_view(&items(4, 0), &past, day(3))["basis"],
            "Every ticket is done."
        );
    }

    #[test]
    fn a_ticket_that_joined_after_this_point_was_not_open_then() {
        let mut past: Vec<_> = (1..=3).map(|k| sprint(k, &[2, 5, 8, 9, 10])).collect();
        let open = items(0, 9);
        assert_eq!(nums(&own_view(&open, &past, day(3))), (4, 4, 4));
        // The last two of each sprint were put in it in its second week.
        for s in &mut past {
            let start = s.start;
            for f in s.finishes.as_mut().unwrap().iter_mut().skip(3) {
                f.joined = start + 7 * DAY;
            }
        }
        assert_eq!(nums(&own_view(&open, &past, day(3))), (2, 2, 2));
        // At the end of that week they were in it.
        assert_eq!(nums(&own_view(&open, &past, day(8))), (2, 2, 2));
        // When Jira can't say when, the ticket counts, and nothing is claimed.
        for f in past.iter_mut().flat_map(|s| s.finishes.as_mut().unwrap()) {
            f.joined = 0;
        }
        let v = own_view(&open, &past, day(3));
        assert_eq!(nums(&v), (4, 4, 4));
        assert!(!v["basis"].as_str().unwrap().contains("joined"));
    }

    #[test]
    fn too_little_history_forecasts_nothing_never_zero() {
        let one = [sprint(1, &[1, 2, 3, 4, 5, 6, 7, 8, 9])];
        let few = [sprint(1, &[3]), sprint(2, &[4, 5])];
        for past in [&one[..], &few[..], &[]] {
            for v in [
                team_view(&items(1, 8), past, day(3)),
                own_view(&items(1, 8), past, day(3)),
            ] {
                assert!(v["likely_done"].is_null());
                assert_eq!(v["pace"]["state"], "thin");
                assert!(v["basis"]
                    .as_str()
                    .unwrap()
                    .starts_with("Not enough history to forecast yet"));
            }
        }
        let unread = forecast(&items(1, 8), &Record::default(), day(3), SPRINT);
        assert!(unread["basis"]
            .as_str()
            .unwrap()
            .contains("haven't been read"));
        let past: Vec<_> = (1..=3).map(|k| sprint(k, LATE)).collect();
        let r = Record {
            past: Some(&past),
            ..Record::default()
        };
        assert!(forecast(&items(1, 8), &r, day(3), (SPRINT.0, 0))["likely_done"].is_null());
        // A sprint of another length says nothing about this one.
        let month = (SPRINT.0, SPRINT.0 + 30 * DAY);
        assert!(forecast(&items(1, 8), &r, day(3), month)["likely_done"].is_null());
    }

    #[test]
    fn the_teams_view_counts_everyones_finishes() {
        let past: Vec<_> = (1..=3)
            .map(|k| {
                let mut s = sprint_by(k, "acct-ana", &[1, 5, 9]);
                let bo = sprint_by(k, "acct-bo", &[2, 4, 8, 10]);
                s.finishes.as_mut().unwrap().extend(bo.finishes.unwrap());
                s.done = 7;
                s
            })
            .collect();
        let v = team_view(&items(2, 20), &past, day(3));
        assert_eq!(nums(&v), (7, 7, 7));
        assert_eq!(v["pace"]["source"], "team");
        assert_eq!(v["pace"]["yours"], false);
        assert!(v["basis"].as_str().unwrap().starts_with(
            "2 done and 20 still open. At this point in its last 3 sprints the team went on to finish 5 more each time."
        ));
        // Ana's own view is hers alone.
        let hers = own_view(&items(1, 4), &past, day(3));
        assert_eq!(hers["likely_done"], 3);
    }

    #[test]
    fn a_new_person_gets_their_part_of_the_teams_until_their_own_is_enough() {
        // The team finishes twelve more from here; Ana has one sprint.
        let team = [4, 4, 5, 5, 6, 7, 8, 8, 9, 9, 10, 11];
        let mut past: Vec<_> = (1..=4).map(|k| sprint_by(k, "acct-bo", &team)).collect();
        for f in past[0].finishes.as_mut().unwrap().iter_mut().take(6) {
            f.by = "acct-ana".into();
        }
        let v = own_view(&items(0, 5), &past, day(3));
        assert_eq!(v["pace"]["source"], "team_share");
        assert_eq!(v["likely_done"], 3);
        assert_eq!(
            v["basis"],
            "0 done and 5 still open. There isn't enough history of your own yet, so this is your part of the team's, 5 of its 20 open tickets: at this point in its last 4 sprints the team went on to finish 12 more each time. Tickets that joined a sprint later aren't counted."
        );
        // Three sprints of hers, and a sprint off since counts as it was.
        let mut past: Vec<_> = (1..=5).map(|k| sprint(k, &[5, 9])).collect();
        past[1] = sprint_by(2, "acct-bo", &team);
        past[4] = sprint_by(5, "acct-bo", &team);
        let v = own_view(&items(0, 5), &past, day(3));
        assert_eq!(v["pace"]["source"], "own_jira");
        assert_eq!(v["pace"]["sprints"], 4);
        assert_eq!(nums(&v), (0, 2, 2));
    }

    fn pr(n: u64, title: &str, author: &str, requester: &str, at: i64) -> History {
        History {
            repo: "acme/web".into(),
            number: n,
            title: title.into(),
            author: author.into(),
            author_type: if requester.is_empty() {
                "person"
            } else {
                "coderhelm"
            }
            .into(),
            requester: requester.into(),
            merged: true,
            merged_at: at,
            ..History::default()
        }
    }

    #[test]
    fn an_older_jira_app_leaves_the_persons_merged_pull_requests_to_go_by() {
        let past: Vec<_> = (1..=4).map(|k| counted(k, 30)).collect();
        let mut history = Vec::new();
        for (k, s) in past.iter().enumerate() {
            for (n, d) in [1, 6, 9].iter().enumerate() {
                let key = format!("ACME-{k}{n}");
                // The first try and the one that finished it, and one CoderHelm wrote for her.
                let t = s.start + d * DAY;
                history.push(pr(1, &format!("{key}: try"), "Ana-Dev", "", t - 3600));
                let (who, asked) = if n == 2 {
                    ("coderhelm", "ana-dev")
                } else {
                    ("ana-dev", "")
                };
                history.push(pr(2, &format!("{key}: it"), who, asked, t));
            }
            history.push(pr(
                3,
                &format!("ACME-9{k}: his"),
                "bo-dev",
                "",
                s.start + 8 * DAY,
            ));
            history.push(pr(4, "No ticket named", "ana-dev", "", s.start + 8 * DAY));
        }
        let merged = merged_of(&history);
        let p = ana();
        let open = items(1, 7);
        let mut r = Record {
            past: Some(&past),
            merged: Some(&merged),
            merged_from: 0,
            person: Some(&p),
            share: (7, 58),
        };
        let v = checked(forecast(&open, &r, day(3), SPRINT));
        assert_eq!(v["pace"]["source"], "own_pull_requests");
        assert_eq!(nums(&v), (3, 3, 3));
        assert!(v["basis"]
            .as_str()
            .unwrap()
            .contains("Counted from your merged pull requests"));
        // Pull requests only known for part of the past: not enough of it.
        r.merged_from = past[1].start;
        let v = checked(forecast(&open, &r, day(3), SPRINT));
        assert_eq!(v["pace"]["source"], "team_share");
        // The team by counts alone: evenly over the working days, seven of
        // ten left at Thursday noon.
        r.person = None;
        let v = checked(forecast(&items(10, 48), &r, day(3), SPRINT));
        assert_eq!(nums(&v), (31, 31, 31));
        assert!(v["basis"].as_str().unwrap().contains(
            "The team finished 30 tickets in each of its last 4 sprints. Spread evenly over a sprint, that is 21 more from here."
        ));
        assert!(v["pace"]["past"].is_null());
    }

    #[test]
    fn credit_follows_who_had_it_who_gave_it_and_whose_work_it_was() {
        let mut past: Vec<_> = (1..=3)
            .map(|k| sprint_by(k, "acct-bo", &[5, 6, 7, 8]))
            .collect();
        let mut p = ana();
        let mut merged = BTreeMap::new();
        for s in &mut past {
            let f = s.finishes.as_mut().unwrap();
            // Given to CoderHelm by her; CoderHelm's for someone else; and one
            // closed by a tester after her pull request merged.
            f[0].by = String::new();
            p.given.insert(f[0].key.clone());
            f[1].by = String::new();
            merged.insert(
                f[2].key.clone(),
                Merged {
                    at: f[2].at,
                    people: BTreeSet::from(["ana-dev".to_string()]),
                },
            );
        }
        let r = Record {
            past: Some(&past),
            merged: Some(&merged),
            person: Some(&p),
            share: (5, 20),
            ..Record::default()
        };
        let v = checked(forecast(&items(0, 5), &r, day(3), SPRINT));
        assert_eq!(v["pace"]["source"], "own_jira");
        assert_eq!(nums(&v), (2, 2, 2));
    }

    #[test]
    fn a_ticket_merged_before_this_point_was_done_already() {
        let past: Vec<_> = (1..=3).map(|k| sprint(k, &[5, 6, 7])).collect();
        let mut merged = BTreeMap::new();
        for s in &past {
            // Merged on day 2, moved to Done in Jira on day 5.
            let f = &s.finishes.as_ref().unwrap()[0];
            let at = s.start + 2 * DAY;
            merged.insert(
                f.key.clone(),
                Merged {
                    at,
                    ..Merged::default()
                },
            );
        }
        let r = Record {
            past: Some(&past),
            merged: Some(&merged),
            ..Record::default()
        };
        assert_eq!(
            checked(forecast(&items(1, 9), &r, day(3), SPRINT))["likely_done"],
            3
        );
        assert_eq!(
            checked(forecast(&items(1, 9), &r, day(0), SPRINT))["likely_done"],
            4
        );
    }

    #[test]
    fn the_last_six_sprints_are_used() {
        let past: Vec<_> = (1..=8)
            .map(|k| sprint(k, if k <= 6 { &[5, 6] } else { &[5, 6, 7, 8, 9] }))
            .collect();
        let v = own_view(&items(0, 9), &past, day(3));
        assert_eq!(v["pace"]["sprints"], 6);
        assert_eq!(nums(&v), (2, 2, 2));
    }

    #[test]
    fn what_is_left_out_is_work_not_started_before_work_in_review() {
        let past: Vec<_> = (1..=3).map(|k| sprint(k, &[1, 5, 8, 9])).collect();
        let mut open = items(1, 6);
        open[1].stage = Stage::InReview;
        open[2].stage = Stage::Building;
        open[3].stuck = Some("waiting on a decision".into());
        let v = own_view(&open, &past, day(3));
        let keys: Vec<&str> = v["at_risk"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["key"].as_str().unwrap())
            .collect();
        // Three of six finish: the stuck one, then the lowest in the order.
        assert_eq!(keys, ["ACME-3", "ACME-6", "ACME-5"]);
        assert!(v["at_risk"][0]["reason"]
            .as_str()
            .unwrap()
            .contains("waiting on a decision"));
    }

    #[test]
    fn the_numbers_agree_at_every_point_of_every_kind_of_sprint() {
        let shapes: [&[i64]; 4] = [LATE, EARLY, &[0, 3, 5, 9], &[]];
        for a in shapes {
            for b in shapes {
                let past = [sprint(1, a), sprint(2, b), sprint(3, a), sprint(4, b)];
                let counts: Vec<_> = (1..=3).map(|k| counted(k, 9 + 8 * k as u32)).collect();
                for d in -1..=15 {
                    for (done, open) in [(0, 1), (1, 7), (3, 40), (9, 0)] {
                        let t = items(done, open);
                        own_view(&t, &past, day(d));
                        team_view(&t, &past, day(d));
                        own_view(&t, &counts, day(d));
                        team_view(&t, &counts, day(d));
                    }
                }
            }
        }
    }

    #[test]
    fn working_days_skip_weekends_and_gain_no_day_at_local_midnight() {
        assert_eq!(working_days(MON, MON + 14 * DAY - 1), 10);
        assert_eq!(working_days(MON + 5 * DAY, MON + 6 * DAY), 0);
        assert_eq!(working_days(MON, MON), 0);
        // Ends at midnight in New York as Monday starts: 05:00 UTC on Monday.
        assert_eq!(working_days(MON, MON + 7 * DAY + 5 * 3600), 5);
        // One that ends on Monday evening has Monday.
        assert_eq!(working_days(MON, MON + 7 * DAY + 22 * 3600), 6);
        // The last morning is still a day.
        assert_eq!(working_days(MON + 3600, MON + 9 * 3600), 1);
    }

    #[test]
    fn a_sprint_is_this_teams_by_the_words_that_come_back() {
        let named = |name: &str, ago: i64| PastSprint {
            name: name.into(),
            ..sprint(ago, &[])
        };
        let names = |past: &[PastSprint], name: &str| -> Vec<String> {
            same_team(past, name, NOW_SPRINT)
                .into_iter()
                .map(|s| s.name)
                .collect()
        };
        let past = [
            named("Web sprint 11", 1),
            named("Mobile sprint 11", 1),
            named("Web sprint 10", 2),
            named("Mobile sprint 10", 2),
        ];
        assert_eq!(
            names(&past, "Web sprint 12"),
            ["Web sprint 11", "Web sprint 10"]
        );
        // One finished sprint of its own: that one, never another team's.
        assert_eq!(names(&past[1..3], "Web sprint 12"), ["Web sprint 10"]);
        // Each sprint has a nickname of its own, shared by both teams.
        let past = [
            named("ACME Sprint 11 - Heron", 1),
            named("ACME Sprint 11 Mobile - Heron", 1),
            named("ACME Sprint 10 - Gull", 2),
            named("ACME Sprint 10 Mobile- Gull", 2),
        ];
        assert_eq!(
            names(&past, "ACME Sprint 12 - Ibis"),
            ["ACME Sprint 11 - Heron", "ACME Sprint 10 - Gull"]
        );
        assert_eq!(
            names(&past, "ACME Sprint 12 Mobile - Ibis"),
            [
                "ACME Sprint 11 Mobile - Heron",
                "ACME Sprint 10 Mobile- Gull"
            ]
        );
        // Free names: the newest of all.
        assert_eq!(
            names(&[named("Osprey", 2), named("Kite", 1)], "Falcon"),
            ["Kite", "Osprey"]
        );
    }

    #[test]
    fn the_jira_apps_pages_make_the_past_sprints_and_are_kept_whole() {
        let s = |id: i64, ago: i64| {
            let p = sprint(ago, &[]);
            json!({"id": id, "name": p.name, "start": p.start, "end": p.end})
        };
        let (one, two, three) = (sprint(1, &[]), sprint(2, &[]), sprint(3, &[]));
        let pages = [
            json!({"sprints": [s(1, 1), s(2, 2)], "finishes": [
                {"key": "ACME-1", "by": "acct-ana", "at": one.start + DAY, "in": [[2, two.start], [1, one.start - 60]]},
                // Closed as the sprint was closed, and again on the next page.
                {"key": "ACME-2", "by": "", "at": two.end + 600, "in": [[2, 0]]},
            ]}),
            json!({"sprints": [s(2, 2), s(3, 3)], "finishes": [
                {"key": "ACME-2", "by": "", "at": two.end + 600, "in": [[2, 0]]},
                {"key": "ACME-3", "by": "acct-bo", "at": three.end - 5, "in": [[3, three.start]]},
                // Long after its sprint: no sprint's finish.
                {"key": "ACME-4", "by": "acct-bo", "at": one.end + 9 * DAY, "in": [[3, three.start]]},
            ]}),
        ];
        // Sprint 3 began before the pages reach: it would count too low.
        let past = from_pages(&pages, three.start + DAY);
        assert_eq!(
            past.iter()
                .map(|s| (s.name.as_str(), s.done))
                .collect::<Vec<_>>(),
            [("Web sprint 19", 1), ("Web sprint 18", 1)]
        );
        assert_eq!(past[0].finishes.as_ref().unwrap()[0].joined, one.start - 60);
        assert_eq!(from_pages(&pages, 0).len(), 3);
        assert_eq!(past_sprints_of(&kept_form(&past)), past);
        // An older app's answer holds counts, and is kept as that.
        let old = past_sprints_of(
            &json!([{"id": 6, "name": "Web sprint 11", "start": 1, "end": 2, "done": 30}]),
        );
        assert_eq!((old[0].done, old[0].finishes.is_none()), (30, true));
        assert_eq!(past_sprints_of(&kept_form(&old)), old);
    }

    fn ints(v: &Value) -> Vec<i64> {
        v.as_array()
            .unwrap()
            .iter()
            .map(|x| x.as_i64().unwrap())
            .collect()
    }

    #[test]
    fn at_least_is_what_all_but_the_fewest_reached_and_all_in_counts_whole_finishes() {
        // From day 7 on: 6, 3, 5, 1, 2 and 7 more.
        let shapes: [&[i64]; 6] = [
            &[1, 8, 8, 9, 9, 10, 11],
            &[1, 2, 3, 8, 9, 10],
            &[1, 8, 9, 9, 10, 11],
            &[1, 2, 3, 4, 9],
            &[1, 2, 3, 8, 11],
            &[8, 8, 9, 9, 10, 10, 11],
        ];
        let past: Vec<_> = shapes
            .iter()
            .enumerate()
            .map(|(k, d)| sprint(k as i64 + 1, d))
            .collect();
        let v = own_view(&items(2, 6), &past, day(7));
        // Capped at 6 open: 6, 3, 5, 1, 2, 6; the fewest (1) is set aside.
        assert_eq!(
            v["pace"]["at_least"],
            json!({"done": 4, "sprints": 5, "of": 6})
        );
        assert_eq!(v["pace"]["all_in"], 2);
        assert_eq!(v["pace"]["open"], 6);
        assert_eq!(v["likely_done"], 6);
        // Two sprints have no fewest to set aside.
        let v = own_view(&items(2, 6), &past[..2], day(7));
        assert!(v["pace"]["at_least"].is_null() || v["pace"]["at_least"]["of"] == 2);
        // Nothing is open: nothing to be sure of.
        let v = own_view(&items(8, 0), &past, day(7));
        assert!(v["pace"]["at_least"].is_null(), "{v}");
        assert!(v["pace"]["all_in"].is_null(), "{v}");
    }

    #[test]
    fn the_curve_shows_a_late_finisher_flat_then_steep_and_an_early_one_the_other_way() {
        let late: Vec<_> = (1..=5).map(|k| sprint(k, LATE)).collect();
        let early: Vec<_> = (1..=5).map(|k| sprint(k, EARLY)).collect();
        // The first morning, before anything was finished, nothing done yet.
        let now = NOW_SPRINT + 3600;
        let l = own_view(&items(0, 7), &late, now);
        let e = own_view(&items(0, 7), &early, now);
        let (ll, el) = (ints(&l["curve"]["likely"]), ints(&e["curve"]["likely"]));
        assert_eq!(l["curve"]["today"], 0);
        assert_eq!(ll.len(), 10);
        // By the end of the first week the early one is mostly done, the late
        // one barely started; both end at all seven.
        assert_eq!(el[4], 6, "{e}");
        assert_eq!(ll[4], 1, "{l}");
        assert_eq!((ll[9], el[9]), (7, 7));
        // On the second Monday the late one has most of it still to come.
        assert!(ll[5] < 3 && el[5] >= 6, "{l} {e}");
        // Most of the late one's finishes are in the second half.
        assert_eq!(l["pace"]["halves"]["mostly_second"], true);
        assert_eq!(e["pace"]["halves"]["mostly_second"], false);
        assert_eq!(l["pace"]["halves"]["all"], 35);
    }

    #[test]
    fn done_so_far_is_counted_by_the_day_each_ticket_finished() {
        let past: Vec<_> = (1..=4).map(|k| sprint(k, LATE)).collect();
        let mut t = items(3, 4);
        // Monday morning, Wednesday, and one with no date.
        t[0].done_at = day(0) - DAY / 4;
        t[1].done_at = day(2);
        t[2].done_at = 0;
        let v = own_view(&t, &past, day(4));
        // Through Thursday, then what is done now, the undated one included.
        assert_eq!(ints(&v["curve"]["done"]), [1, 1, 2, 2, 3]);
        assert_eq!(v["curve"]["days"][0], NOW_SPRINT);
        // Too little history: the days and what is done, nothing forecast.
        let v = own_view(&t, &past[..1], day(4));
        assert!(v["likely_done"].is_null());
        assert_eq!(ints(&v["curve"]["done"]), [1, 1, 2, 2, 3]);
        assert!(v["curve"]["likely"].is_null());
        // Over: nothing more is forecast to finish.
        let v = own_view(&t, &past, day(20));
        assert!(v["curve"]["likely"].is_null(), "{v}");
        assert_eq!(v["curve"]["today"], 9);
    }

    #[test]
    fn working_day_starts_are_the_days_working_days_counts() {
        for from in [MON, MON + 3600, MON + 4 * DAY + 20 * 3600] {
            for len in [0, 1, 5, 7, 14, 15] {
                for tail in [0, 5 * 3600, 13 * 3600] {
                    let to = from + len * DAY + tail;
                    let s = working_day_starts(from, to);
                    assert_eq!(s.len() as u32, working_days(from, to), "{from} {to}");
                    assert!(s.iter().all(|d| d % DAY == 0));
                }
            }
        }
    }
}
