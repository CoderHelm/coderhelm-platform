//! The team's pull requests in one answer, for the overview page and the
//! weekly summary: where every open pull request is and what moves it, then
//! whether things are getting better.
//!
//! It is written to be understood in five seconds by someone who has never
//! heard of a cycle time:
//!
//! - `headline`: one sentence, and a second that accounts for the rest;
//! - `groups`: every open pull request by its one plain status
//!   ([`crate::pr_needs::Status`], the same the list shows), what a person
//!   can move first, each with why and the pull requests themselves;
//! - `forgotten`: the ones nobody has touched for a month, in one line.
//!   The groups and the forgotten add up to `total`, always;
//! - `kept`: the headline figure, pull requests merged and kept a week
//!   ([`crate::pr_kept`]);
//! - `better`: a few trends, a sentence each. The merge rate is
//!   [`crate::merge_rate`]'s, the one definition;
//! - `alerts`: security, a failing main branch and merges around the
//!   rules, only when there is one;
//! - `details`: the exact figures, for whoever opens them.
//!
//! Rules that hold for all of it:
//!
//! - computed facts only. What GitHub didn't give is named in `unavailable`
//!   and what isn't there yet in `missing`; neither is ever read as zero;
//! - no share and no "usually" on fewer than [`MIN_EVENTS`];
//! - no per-person count, ranking or duration. A login appears only as the
//!   `owner` of one open pull request: who has to act on it.
//!
//! Pure: the gateway and the worker read the rows and call [`build`].

use std::collections::{BTreeMap, BTreeSet};

use chrono::Datelike;
use serde_json::{json, Value};

use crate::merge_rate::{self, CleanUps};
use crate::pr_history::{Backfill, History, CLOSED_WINDOW_DAYS, MIN_MERGED_FOR_OWN};
use crate::pr_needs::{Status, STATUSES};
use crate::pr_record::{is_bot, is_coderhelm, PrRecord};
use crate::pr_view::{rfc3339, Row};

const HOUR: i64 = 3_600;
const DAY: i64 = 86_400;

/// No share and no "usually" on fewer events than this.
pub const MIN_EVENTS: usize = 10;
/// Pull requests named in a group; the rest are in the list.
pub const SHOWN: usize = 5;
/// Most dots the age chart sends (the oldest).
pub const MAX_DOTS: usize = 400;
/// Most repositories in the details.
pub const MAX_REPOS: usize = 300;
/// Most pull requests named under each month of the speed trend (the
/// slowest) and each week of the open trend (the oldest).
pub const LISTED: usize = 10;

/// Security deadlines by severity (days). Known-exploited counts as critical.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sla {
    pub critical: i64,
    pub high: i64,
    pub medium: i64,
    pub low: i64,
}

impl Default for Sla {
    fn default() -> Self {
        Sla {
            critical: 7,
            high: 30,
            medium: 90,
            low: 180,
        }
    }
}

impl Sla {
    pub fn days(&self, severity: &str) -> i64 {
        match severity {
            "critical" | "kev" => self.critical,
            "high" => self.high,
            "medium" | "moderate" => self.medium,
            _ => self.low,
        }
    }
}

/// One open pull request: its record and its row (the same decision the
/// list shows).
pub struct Open {
    pub rec: PrRecord,
    pub row: Row,
}

/// Everything the overview reads, already scoped to the team.
pub struct Input<'a> {
    pub open: &'a [Open],
    /// History rows closed in the last ~400 days.
    pub hist: &'a [History],
    pub backfill: &'a [Backfill],
    pub org: Option<&'a str>,
    pub repo: Option<&'a str>,
    pub sla: Sla,
    pub now: i64,
    /// Each repository's default-branch CI (`pr_ci`).
    pub main_ci: &'a [crate::pr_ci::MainCi],
    /// Open security alerts.
    pub alerts: &'a [Alert],
    /// What the stale clean-up closed.
    pub cleaned: &'a CleanUps,
}

/// One open security alert (Dependabot), with whether a pull request fixes it.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Alert {
    pub repo: String,
    pub id: String,
    /// `critical`, `high`, `medium` or `low`; known-exploited is `critical`.
    pub severity: String,
    pub age_secs: i64,
    pub has_pr: bool,
}

/// The team's open security alerts and the state of each source.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Alerts {
    pub open: Vec<Alert>,
    /// Dependabot access: `on`, `off`, `no_permission`, `not_accepted`,
    /// `error`, or empty when never read.
    pub dependabot: String,
}

fn in_scope(org: Option<&str>, repo: Option<&str>, name: &str) -> bool {
    if let Some(r) = repo {
        return name.eq_ignore_ascii_case(r);
    }
    match org {
        Some(o) => name
            .split('/')
            .next()
            .is_some_and(|x| x.eq_ignore_ascii_case(o)),
        None => true,
    }
}

fn pct(v: &[i64], p: u32) -> Option<i64> {
    (v.len() >= MIN_EVENTS)
        .then(|| crate::pr_history::percentile(v, p))
        .flatten()
}

/// "2026-01-05" for a time (UTC); the one day format the overview's parts share.
pub(crate) fn day_of(t: i64) -> String {
    chrono::DateTime::from_timestamp(t, 0)
        .map(|d| d.format("%Y-%m-%d").to_string())
        .unwrap_or_default()
}

/// "45 minutes", "11 hours", "3 days": a duration in a sentence.
pub fn dur_words(secs: i64) -> String {
    let n = |n: i64, one: &str| format!("{n} {one}{}", if n == 1 { "" } else { "s" });
    if secs < HOUR {
        n((secs / 60).max(1), "minute")
    } else if secs < 36 * HOUR {
        n((secs + HOUR / 2) / HOUR, "hour")
    } else {
        n((secs + DAY / 2) / DAY, "day")
    }
}

/// Who holds the next move when one person or team does: the only place a
/// name appears.
pub fn owner_of(row: &Row) -> (Option<String>, Option<&'static str>) {
    for f in &row.next.from {
        if let Some(p) = f.strip_prefix("person:") {
            if !is_bot(p) {
                return (Some(p.to_string()), Some("person"));
            }
        }
        if let Some(t) = f.strip_prefix("team:") {
            return (Some(t.to_string()), Some("team"));
        }
        if f == "author" && !is_bot(&row.author.login) {
            return (Some(row.author.login.clone()), Some("person"));
        }
    }
    (None, None)
}

/// Who acts when it is no one person: said where a name would be.
fn who_words(row: &Row, status: Status) -> &'static str {
    let from = |w: &str| row.next.from.iter().any(|f| f == w);
    match status {
        Status::CoderHelm => "CoderHelm",
        Status::ChecksRunning | Status::Merging => "Nobody, it moves on its own",
        Status::Unknown => "Nobody yet",
        _ if from("admin") => "An admin",
        _ if row.turn == "coderhelm" => "CoderHelm",
        _ => "Anyone on the team",
    }
}

/// What is special about this one, in a few words, beside its title.
pub(crate) fn note_of(o: &Open, status: Status) -> String {
    let r = &o.row;
    match status {
        Status::Ready | Status::Merging => r.approval.text.clone(),
        Status::ChecksFailing if r.next.code == crate::outside_cause::CODE => {
            "Waits on something outside the code".into()
        }
        Status::ChecksFailing => {
            let f = &r.checks.required_failed;
            match f.len() {
                0 => String::new(),
                1 => format!("{} fails", f[0]),
                n => format!("{} and {} more fail", f[0], n - 1),
            }
        }
        Status::Conflicts if !r.base.is_empty() => format!("Clashes with {}", r.base),
        Status::Changes if r.state == "open_threads" => match r.open_threads {
            0 => String::new(),
            1 => "1 open conversation".into(),
            n => format!("{n} open conversations"),
        },
        Status::Review => match r.state.as_str() {
            "needs_reviewer" => "Nobody was asked".into(),
            "re_review" => "Changed since the last review".into(),
            "needs_code_owner" => "Needs a code owner".into(),
            _ => String::new(),
        },
        Status::WaitingOnPr => r
            .links
            .iter()
            .find(|l| matches!(l.kind.as_str(), "stack_base" | "depends"))
            .map(|l| format!("#{} merges first", l.number))
            .unwrap_or_default(),
        Status::Draft | Status::Forgotten if r.draft => "Draft".into(),
        _ => String::new(),
    }
}

/// The comment that asks CoderHelm to fix it: only on its own pull
/// requests, the ones its fix loop takes.
pub(crate) fn ask_of(o: &Open, status: Status) -> Option<&'static str> {
    if !o.rec.author_is_coderhelm() {
        return None;
    }
    match status {
        Status::Conflicts => Some("@coderhelm fix conflicts"),
        // No code change fixes it.
        Status::ChecksFailing if o.row.next.code == crate::outside_cause::CODE => None,
        Status::ChecksFailing => Some("@coderhelm fix ci"),
        _ => None,
    }
}

fn capital(s: &str) -> String {
    let mut c = s.chars();
    c.next()
        .map(|f| f.to_uppercase().collect::<String>() + c.as_str())
        .unwrap_or_default()
}

/// "a", "a and b", "a, b and c".
fn and(v: &[String]) -> String {
    match v {
        [] => String::new(),
        [one] => one.clone(),
        [rest @ .., last] => format!("{} and {last}", rest.join(", ")),
    }
}

/// Why the pull requests of a group are in it, as one sentence about them.
fn why_of(status: Status, prs: &[&Open]) -> String {
    let n = prs.len();
    match status {
        Status::Ready => {
            let by = |w: &str| prs.iter().filter(|o| o.row.approval.by == w).count();
            let parts = [
                (by("people"), "approved by a person"),
                (by("coderhelm"), "approved by CoderHelm's review only"),
                (by("github"), "approved on GitHub"),
                (by("reviewed"), "looked at, not approved"),
                (by("nobody"), "reviewed by nobody"),
                (by("unknown"), "with reviews GitHub didn't give"),
            ];
            let said: Vec<String> = parts
                .iter()
                .filter(|(k, _)| *k > 0)
                .map(|(k, w)| {
                    if *k == n {
                        format!("{} {w}", if n == 1 { "It is" } else { "All are" })
                    } else {
                        format!("{k} {w}")
                    }
                })
                .collect();
            format!("Nothing required is missing. {}.", capital(&and(&said)))
        }
        Status::NeedsAnswer => "CoderHelm stopped with a question and waits for the answer.".into(),
        Status::Review => {
            let alone = prs
                .iter()
                .filter(|o| o.row.state == "needs_reviewer")
                .count();
            match alone {
                0 => "Someone was asked to review and hasn't yet.".into(),
                a if a == n => "Nobody was asked to review yet.".into(),
                a => format!("Nobody was asked to review {a} of them yet."),
            }
        }
        Status::Changes => "A reviewer asked for something and it isn't settled yet.".into(),
        Status::ChecksFailing => "A check that has to pass is failing.".into(),
        Status::Conflicts => "The branch they merge into moved on, and the changes clash.".into(),
        Status::WaitingOnPr => "Another pull request has to merge first.".into(),
        Status::ChecksRunning => "Checks are still running.".into(),
        Status::CoderHelm => "CoderHelm is changing or reviewing them now.".into(),
        Status::Merging => "They merge by themselves when the last check passes.".into(),
        Status::Draft => "Not ready for review yet, and worked on in the last month.".into(),
        Status::Forgotten => "Nobody has worked on them for a month or more.".into(),
        Status::Unknown => "GitHub hasn't told CoderHelm everything about them yet.".into(),
    }
}

/// What to do about a group, when a person can.
fn act_of(status: Status) -> &'static str {
    match status {
        Status::Ready => "Open one and merge it.",
        Status::NeedsAnswer => "Open one and answer it.",
        Status::Review => "Review one, or ask someone to.",
        Status::Changes => "Make the change, or answer the comment.",
        Status::ChecksFailing => "Fix the check.",
        Status::Conflicts => "Bring the branch up to date and settle the clash.",
        Status::WaitingOnPr => "Merge the other one first.",
        Status::Forgotten => "Close the ones nobody needs.",
        _ => "",
    }
}

fn status_of(o: &Open) -> Status {
    o.row
        .status
        .as_deref()
        .and_then(Status::from_code)
        .unwrap_or(Status::Unknown)
}

/// How long it has waited where it is.
fn waited(o: &Open, now: i64) -> i64 {
    o.row
        .waiting_since
        .as_deref()
        .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
        .map(|t| (now - t.timestamp()).max(0))
        .unwrap_or(0)
}

/// Age since ready (drafts from creation).
fn age(o: &Open, now: i64) -> i64 {
    let start = if o.rec.draft {
        o.rec.created_at
    } else {
        o.rec.ready_or_created()
    };
    (now - start).max(0)
}

fn pr_json(o: &Open, now: i64) -> Value {
    let status = status_of(o);
    let (owner, kind) = owner_of(&o.row);
    json!({
        "key": o.row.key,
        "repo": o.rec.repo,
        "number": o.rec.number,
        "title": o.rec.title,
        "url": o.row.url,
        "coderhelm": o.rec.author_is_coderhelm(),
        "owner": owner,
        "owner_kind": kind,
        "who": if kind.is_some() { Value::Null } else { json!(who_words(&o.row, status)) },
        "note": note_of(o, status),
        "waiting_since": o.row.waiting_since,
        "waited_secs": waited(o, now),
        "ask": ask_of(o, status),
    })
}

/// The one sentence at the top, and the one that accounts for the rest.
pub fn headline(count: &BTreeMap<Status, usize>, total: usize) -> Value {
    let of = |f: &dyn Fn(Status) -> bool| -> usize {
        count.iter().filter(|(s, _)| f(**s)).map(|(_, n)| n).sum()
    };
    let ready = of(&|s| s == Status::Ready);
    let stuck = of(&Status::is_stuck);
    let moving = of(&Status::is_moving);
    let review = of(&|s| s == Status::Review);
    let draft = of(&|s| s == Status::Draft);
    let forgotten = of(&|s| s == Status::Forgotten);
    let unknown = of(&|s| s == Status::Unknown);
    let is = |n: usize| if n == 1 { "is" } else { "are" };
    let text = match (total, ready, stuck) {
        (0, _, _) => "No pull requests are open.".to_string(),
        (1, 1, _) => "The one open pull request can be merged right now.".into(),
        (t, r, _) if t == r => format!("All {t} open pull requests can be merged right now."),
        (_, 0, 0) if review > 0 => format!(
            "Nothing is stuck. {review} pull request{} for a review.",
            if review == 1 { " waits" } else { "s wait" }
        ),
        (_, 0, 0) => "Nothing is stuck, and nothing can be merged yet.".into(),
        (_, 0, s) => format!("Nothing can be merged right now. {s} {} stuck.", is(s)),
        (_, r, s) => format!(
            "{r} pull request{} can be merged right now. {}",
            if r == 1 { "" } else { "s" },
            if s == 0 {
                "Nothing is stuck.".to_string()
            } else {
                format!("{s} {} stuck.", is(s))
            }
        ),
    };
    let said_review = ready == 0 && stuck == 0;
    let rest: Vec<String> = [
        (
            if said_review { 0 } else { review },
            "waits for a review",
            "wait for a review",
        ),
        (moving, "is moving on its own", "are moving on their own"),
        (draft, "is a draft", "are drafts"),
        (forgotten, "is forgotten", "are forgotten"),
        (
            unknown,
            "hasn't been read from GitHub yet",
            "haven't been read from GitHub yet",
        ),
    ]
    .iter()
    .filter(|(n, _, _)| *n > 0)
    .map(|(n, one, many)| format!("{n} {}", if *n == 1 { one } else { many }))
    .collect();
    let detail = if total == 0 || total == ready || rest.is_empty() {
        String::new()
    } else {
        format!("Of the {total} open, {}.", and(&rest))
    };
    json!({
        "text": text,
        "detail": detail,
        "ready": ready,
        "stuck": stuck,
        "review": review,
        "moving": moving,
        "draft": draft,
        "forgotten": forgotten,
        "unknown": unknown,
    })
}

/// How long things usually take: half within `half_secs`, most (85 in
/// 100) within `most_secs`.
fn usual(v: &[i64]) -> Value {
    match (pct(v, 50), pct(v, 85)) {
        (Some(h), Some(m)) => json!({"half_secs": h, "most_secs": m, "of": v.len()}),
        _ => Value::Null,
    }
}

fn cycles(hist: &[&History], from: i64, to: i64) -> Vec<i64> {
    hist.iter()
        .filter(|h| h.merged && h.merged_at > from && h.merged_at <= to)
        .filter_map(|h| h.cycle_secs())
        .collect()
}

fn ts(d: chrono::NaiveDate) -> i64 {
    d.and_hms_opt(0, 0, 0)
        .unwrap_or_default()
        .and_utc()
        .timestamp()
}

/// Merged in `(from, to]`, each with how long it took from ready to merged.
fn merged_in<'a>(hist: &[&'a History], from: i64, to: i64) -> Vec<(i64, &'a History)> {
    hist.iter()
        .filter(|h| h.merged && h.merged_at > from && h.merged_at <= to)
        .filter_map(|h| h.cycle_secs().map(|s| (s, *h)))
        .collect()
}

fn gh_url(repo: &str, number: u64) -> String {
    format!("https://github.com/{repo}/pull/{number}")
}

/// The slowest of `v` (at most [`LISTED`]), slowest first.
fn slowest(v: &[(i64, &History)]) -> Vec<Value> {
    let mut v: Vec<&(i64, &History)> = v.iter().collect();
    v.sort_by_key(|(s, h)| (std::cmp::Reverse(*s), h.repo.clone(), h.number));
    v.iter()
        .take(LISTED)
        .map(|(secs, h)| {
            json!({
                "key": format!("{}#{}", h.repo, h.number),
                "repo": h.repo,
                "number": h.number,
                "title": h.title,
                "url": gh_url(&h.repo, h.number),
                "secs": secs,
                "merged_at": rfc3339(h.merged_at),
                "coderhelm": h.author_type == "coderhelm",
            })
        })
        .collect()
}

/// How fast pull requests merge: the last 30 days beside each whole month
/// before them (up to six), said against the newest month with enough. Each
/// month names its slowest pull requests (`prs`, at most [`LISTED`]).
fn speed(hist: &[&History], now: i64) -> Value {
    let from = now - CLOSED_WINDOW_DAYS * DAY;
    let last_prs = merged_in(hist, from, now);
    let last: Vec<i64> = last_prs.iter().map(|(s, _)| *s).collect();
    let Some(half) = pct(&last, 50) else {
        return Value::Null;
    };
    let mut months: Vec<(String, String, i64, usize, Vec<Value>)> = Vec::new();
    let Some(mut end) =
        chrono::DateTime::from_timestamp(from, 0).and_then(|d| d.date_naive().with_day(1))
    else {
        return Value::Null;
    };
    for _ in 0..6 {
        let Some(start) = end.pred_opt().and_then(|d| d.with_day(1)) else {
            break;
        };
        let m = merged_in(hist, ts(start) - 1, ts(end) - 1);
        let v: Vec<i64> = m.iter().map(|(s, _)| *s).collect();
        if let Some(h) = pct(&v, 50) {
            months.push((
                start.format("%B").to_string(),
                start.format("%b").to_string(),
                h,
                v.len(),
                slowest(&m),
            ));
        }
        end = start;
    }
    let (text, tone) = match months.first() {
        Some((m, _, b, _, _)) => {
            let (a, w) = (dur_words(half), dur_words(*b));
            if a == w {
                (
                    format!("Half of pull requests merge within {a}, the same as in {m}."),
                    "same",
                )
            } else {
                (
                    format!("Half of pull requests merge within {a}. It was {w} in {m}."),
                    match half as f64 / (*b).max(1) as f64 {
                        r if r > 1.2 => "worse",
                        r if r < 0.8 => "better",
                        _ => "same",
                    },
                )
            }
        }
        None => (
            format!("Half of pull requests merge within {}.", dur_words(half)),
            "same",
        ),
    };
    let mut series: Vec<Value> = months
        .iter()
        .rev()
        .map(|(_, short, h, n, prs)| json!({"label": short, "secs": h, "merged": n, "prs": prs}))
        .collect();
    series.push(json!({"label": "Last 30 days", "secs": half, "merged": last.len(), "prs": slowest(&last_prs)}));
    json!({"text": text, "tone": tone, "half_secs": half, "series": series})
}

/// Whether work piles up: how many were open, week by week, for 12 weeks.
fn pile(hist: &[&History], open: &[&Open], now: i64) -> Value {
    let recs: Vec<&PrRecord> = open.iter().map(|o| &o.rec).collect();
    let days = crate::pr_trends::open_per_day(hist, &recs, now);
    let (Some((_, was)), Some((_, is))) = (days.first(), days.last()) else {
        return Value::Null;
    };
    let (was, is) = (*was, *is);
    if was == 0 && is == 0 {
        return Value::Null;
    }
    // Who was open at the end of each week: the same lives
    // `open_per_day` counts, so `prs` and `more` add up to `open`.
    let open_keys: BTreeSet<(String, u64)> = open
        .iter()
        .map(|o| (o.rec.repo.to_ascii_lowercase(), o.rec.number))
        .collect();
    let lives: Vec<(i64, i64, &str, u64, &str, String)> = hist
        .iter()
        .filter(|h| !open_keys.contains(&(h.repo.to_ascii_lowercase(), h.number)))
        .map(|h| {
            (
                h.created_at,
                if h.merged { h.merged_at } else { h.closed_at },
                h.repo.as_str(),
                h.number,
                h.title.as_str(),
                gh_url(&h.repo, h.number),
            )
        })
        .chain(open.iter().map(|o| {
            (
                o.rec.created_at,
                0,
                o.rec.repo.as_str(),
                o.rec.number,
                o.rec.title.as_str(),
                o.row.url.clone(),
            )
        }))
        .filter(|l| l.0 > 0)
        .collect();
    let today = now - now.rem_euclid(DAY);
    let mut series: Vec<Value> = days
        .iter()
        .rev()
        .step_by(7)
        .enumerate()
        .map(|(k, (day, n))| {
            let back = 7 * k as i64;
            let t = if back == 0 {
                now
            } else {
                today - back * DAY + DAY - 1
            };
            let mut at: Vec<&(i64, i64, &str, u64, &str, String)> = lives
                .iter()
                .filter(|(c, e, ..)| *c <= t && (*e == 0 || *e > t))
                .collect();
            at.sort_by_key(|l| (l.0, l.2, l.3));
            let prs: Vec<Value> = at
                .iter()
                .take(LISTED)
                .map(|(c, e, repo, number, title, url)| {
                    json!({
                        "key": format!("{repo}#{number}"),
                        "repo": repo,
                        "number": number,
                        "title": title,
                        "url": url,
                        "open_secs": t - c,
                        "still_open": *e == 0,
                    })
                })
                .collect();
            json!({"day": day, "open": n, "prs": prs, "more": at.len().saturating_sub(LISTED)})
        })
        .collect();
    series.reverse();
    let weeks = crate::pr_trends::OPEN_DAYS / 7;
    let noun = if is == 1 { "is" } else { "are" };
    let (text, tone) = if is == was {
        (
            format!("{is} {noun} open, the same as {weeks} weeks ago."),
            "same",
        )
    } else {
        (
            format!("{is} {noun} open. {weeks} weeks ago it was {was}."),
            if is.abs_diff(was) * 10 < was.max(10) {
                "same"
            } else if is > was {
                "worse"
            } else {
                "better"
            },
        )
    };
    json!({"text": text, "tone": tone, "open": is, "before": was, "weeks": weeks, "series": series})
}

fn pr_ref(repo: &str, number: u64, title: &str) -> Value {
    json!({"key": format!("{repo}#{number}"), "repo": repo, "number": number, "title": title, "url": format!("https://github.com/{repo}/pull/{number}")})
}

/// A person reviewed it after it merged.
fn reviewed_after(h: &History) -> bool {
    h.review_log
        .iter()
        .any(|r| r.human && r.at > h.merged_at && h.merged_at > 0)
}

/// A failing main branch, a security deadline passed, a merge around the
/// rules with no review since: only what there is now.
fn alerts(i: &Input, open: &[&Open], hist: &[&History]) -> Vec<Value> {
    let now = i.now;
    let mut out = Vec::new();
    for m in i
        .main_ci
        .iter()
        .filter(|m| in_scope(i.org, i.repo, &m.repo))
    {
        let Some(e) = m.red_now() else { continue };
        let branch = if m.branch.is_empty() {
            "main"
        } else {
            &m.branch
        };
        out.push(json!({
            "kind": "main_red",
            "text": format!("{branch} has been failing in {} for {}.", m.repo, dur_words(e.secs(now))),
            "detail": and(&e.checks.iter().take(3).cloned().collect::<Vec<_>>()),
            "url": format!("https://github.com/{}/commits/{branch}", m.repo),
            "prs": [],
        }));
    }
    let late: Vec<&&Open> = open
        .iter()
        .filter(|o| o.rec.category == "security")
        .filter(|o| age(o, now) > i.sla.days(&o.rec.severity) * DAY)
        .collect();
    if !late.is_empty() {
        out.push(json!({
            "kind": "security_late",
            "text": if late.len() == 1 { "1 security fix is open past your team's deadline.".to_string() } else { format!("{} security fixes are open past your team's deadline.", late.len()) },
            "detail": "",
            "prs": late.iter().take(SHOWN).map(|o| pr_ref(&o.rec.repo, o.rec.number, &o.rec.title)).collect::<Vec<_>>(),
        }));
    }
    let bare = i
        .alerts
        .iter()
        .filter(|a| in_scope(i.org, i.repo, &a.repo))
        .filter(|a| !a.has_pr && a.age_secs > i.sla.days(&a.severity) * DAY)
        .count();
    if bare > 0 {
        out.push(json!({
            "kind": "security_unfixed",
            "text": if bare == 1 { "1 known security problem is past your team's deadline with no fix open.".to_string() } else { format!("{bare} known security problems are past your team's deadline with no fix open.") },
            "detail": "",
            "url": "/security",
            "prs": [],
        }));
    }
    // One whose reviews GitHub didn't give is never said to have none.
    let around: Vec<&&History> = hist
        .iter()
        .filter(|h| h.merged && h.merged_at > now - 7 * DAY)
        .filter(|h| h.bypass.is_some() && !h.reviews_unknown() && !reviewed_after(h))
        .collect();
    if !around.is_empty() {
        out.push(json!({
            "kind": "around_rules",
            "text": if around.len() == 1 { "1 pull request was merged around the branch rules this week, and nobody has reviewed it since.".to_string() } else { format!("{} pull requests were merged around the branch rules this week, and nobody has reviewed them since.", around.len()) },
            "detail": "",
            "prs": around.iter().take(SHOWN).map(|h| pr_ref(&h.repo, h.number, &h.title)).collect::<Vec<_>>(),
        }));
    }
    out
}

/// Who approved what merged in the last 30 days.
fn reviewed(hist: &[&History], now: i64) -> Value {
    let merged: Vec<&&History> = hist
        .iter()
        .filter(|h| h.merged && h.merged_at > now - CLOSED_WINDOW_DAYS * DAY)
        .collect();
    let (mut people, mut coderhelm, mut nobody, mut unknown) = (0, 0, 0, 0);
    for h in &merged {
        let approved = |f: &dyn Fn(&crate::pr_record::ReviewEvent) -> bool| {
            h.review_log
                .iter()
                .any(|r| f(r) && r.state == "APPROVED" && r.at <= h.merged_at)
        };
        if h.reviews_unknown() {
            unknown += 1;
        } else if approved(&|r| r.human) {
            people += 1;
        } else if approved(&|r| is_coderhelm(&r.who)) {
            coderhelm += 1;
        } else {
            nobody += 1;
        }
    }
    json!({"merged": merged.len(), "people": people, "coderhelm": coderhelm, "nobody": nobody, "unknown": unknown})
}

/// The checks holding open pull requests now, and the ones that failed and
/// then passed unchanged in the last 30 days.
fn checks(open: &[&Open], hist: &[&History], now: i64) -> Vec<Value> {
    let mut m: BTreeMap<(String, String), (usize, usize)> = BTreeMap::new();
    for o in open {
        if status_of(o) == Status::ChecksFailing {
            for c in &o.row.checks.required_failed {
                m.entry((c.clone(), o.rec.repo.clone())).or_default().0 += 1;
            }
        }
        for c in crate::pr_record::flaky_checks(&o.rec.check_attempts) {
            m.entry((c, o.rec.repo.clone())).or_default().1 += 1;
        }
    }
    for h in hist
        .iter()
        .filter(|h| h.closed_at > now - CLOSED_WINDOW_DAYS * DAY)
    {
        for c in &h.flaky_checks {
            m.entry((c.clone(), h.repo.clone())).or_default().1 += 1;
        }
    }
    let mut v: Vec<_> = m
        .into_iter()
        .filter(|(_, (a, b))| *a > 0 || *b > 1)
        .collect();
    v.sort_by_key(|(_, (a, b))| std::cmp::Reverse((*a, *b)));
    v.into_iter()
        .take(8)
        .map(|((c, r), (holding, retried))| {
            json!({"check": c, "repo": r, "holding": holding, "retried": retried})
        })
        .collect()
}

fn repos(open: &[&Open], hist: &[&History], now: i64) -> Vec<Value> {
    let from = now - CLOSED_WINDOW_DAYS * DAY;
    let mut by: BTreeMap<&str, Vec<&Open>> = BTreeMap::new();
    for o in open {
        by.entry(&o.rec.repo).or_default().push(o);
    }
    for h in hist.iter().filter(|h| h.merged && h.merged_at > from) {
        by.entry(&h.repo).or_default();
    }
    let mut v: Vec<(usize, Value)> = by
        .into_iter()
        .map(|(repo, prs)| {
            let n = |f: &dyn Fn(Status) -> bool| prs.iter().filter(|o| f(status_of(o))).count();
            let own: Vec<&History> = hist.iter().copied().filter(|h| h.repo == repo).collect();
            (
                prs.len(),
                json!({
                    "repo": repo,
                    "open": prs.len(),
                    "ready": n(&|s| s == Status::Ready),
                    "stuck": n(&Status::is_stuck),
                    "forgotten": n(&|s| s == Status::Forgotten),
                    "merged": own.iter().filter(|h| h.merged && h.merged_at > from).count(),
                    "half_secs": pct(&cycles(&own, from, now), 50),
                }),
            )
        })
        .collect();
    v.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| a.1["repo"].as_str().cmp(&b.1["repo"].as_str()))
    });
    v.into_iter().take(MAX_REPOS).map(|(_, r)| r).collect()
}

/// What a kind of unread data is called, and the GitHub App permission an
/// admin adds when GitHub refuses it.
fn unavailable_label(what: &str) -> &'static str {
    match what {
        "reviews" => "reviews",
        "checks" => "checks",
        _ => "branch rules",
    }
}

fn unavailable_needs(what: &str) -> &'static str {
    match what {
        "reviews" => "Pull requests: read",
        "checks" => "Checks: read and Commit statuses: read",
        _ => "Administration: read",
    }
}

/// "Not available: GitHub didn't return reviews for 3 repos (14 pull
/// requests). ..."
fn unavailable_text(what: &str, prs: usize, repos: usize) -> String {
    format!(
        "Not available: GitHub didn't return {} for {} repo{} ({} pull request{}). The GitHub App needs {} for it; an admin can add it in the app's settings.",
        unavailable_label(what),
        repos,
        if repos == 1 { "" } else { "s" },
        prs,
        if prs == 1 { "" } else { "s" },
        unavailable_needs(what),
    )
}

/// What GitHub would not give, over the last 8 weeks and the open pull
/// requests: counted by kind, never read as zero.
fn unavailable(open: &[&Open], hist: &[&History], now: i64) -> Vec<Value> {
    let win56 = now - 56 * DAY;
    let unread_in = |what: &str| -> (usize, BTreeSet<String>) {
        let mut repos: BTreeSet<String> = BTreeSet::new();
        let mut n = 0;
        for h in hist.iter().filter(|h| h.closed_at > win56) {
            let un = if what == "reviews" {
                h.reviews_unknown()
            } else {
                h.unread.iter().any(|u| u == what)
            };
            if un {
                n += 1;
                repos.insert(h.repo.clone());
            }
        }
        for o in open.iter().filter(|o| o.rec.is_unread(what)) {
            n += 1;
            repos.insert(o.rec.repo.clone());
        }
        (n, repos)
    };
    ["reviews", "checks", "rules"]
        .iter()
        .filter_map(|what| {
            let (n, repos) = unread_in(what);
            (n > 0).then(|| {
                json!({
                    "what": what,
                    "label": unavailable_label(what),
                    "prs": n,
                    "repos": repos.len(),
                    "repo_names": repos.iter().take(5).collect::<Vec<_>>(),
                    "needs": unavailable_needs(what),
                    "text": unavailable_text(what, n, repos.len()),
                })
            })
        })
        .collect()
}

/// The whole answer.
pub fn build(i: &Input) -> Value {
    let now = i.now;
    let open: Vec<&Open> = i
        .open
        .iter()
        .filter(|o| in_scope(i.org, i.repo, &o.rec.repo))
        .collect();
    let hist: Vec<&History> = i
        .hist
        .iter()
        .filter(|h| in_scope(i.org, i.repo, &h.repo))
        .collect();
    let mut missing: Vec<Value> = Vec::new();

    // ── Where every open one is ──
    let mut by: BTreeMap<Status, Vec<&Open>> = BTreeMap::new();
    for o in &open {
        by.entry(status_of(o)).or_default().push(o);
    }
    for v in by.values_mut() {
        v.sort_by_key(|o| std::cmp::Reverse(waited(o, now)));
    }
    let count: BTreeMap<Status, usize> = by.iter().map(|(s, v)| (*s, v.len())).collect();
    let mut order: Vec<Status> = STATUSES
        .iter()
        .copied()
        .filter(|s| *s != Status::Forgotten && count.contains_key(s))
        .collect();
    // What a person can move first, the biggest first; then what moves on
    // its own, drafts, and what isn't read yet.
    order.sort_by_key(|s| {
        let n = std::cmp::Reverse(count[s]);
        match s {
            Status::Ready => (0, n),
            Status::NeedsAnswer => (1, n),
            s if s.is_stuck() || *s == Status::Review => (2, n),
            s if s.is_moving() => (3, n),
            _ => (4, n),
        }
    });
    let group = |s: Status| -> Value {
        let v = &by[&s];
        json!({
            "code": s.code(),
            // A draft untouched for a month is forgotten, so these are the
            // recent ones; said so beside the forgotten drafts.
            "label": if s == Status::Draft { "Recent drafts" } else { s.label() },
            "count": v.len(),
            "stuck": s.is_stuck(),
            "moving": s.is_moving(),
            "why": why_of(s, v),
            "act": act_of(s),
            "prs": v.iter().take(SHOWN).map(|o| pr_json(o, now)).collect::<Vec<_>>(),
            "more": v.len().saturating_sub(SHOWN),
        })
    };
    let groups: Vec<Value> = order.iter().map(|s| group(*s)).collect();
    let forgotten = by.get(&Status::Forgotten).map(|v| {
        let drafts = v.iter().filter(|o| o.rec.draft).count();
        let n = v.len();
        let mut g = group(Status::Forgotten);
        g["drafts"] = json!(drafts);
        g["text"] = json!(format!(
            "{n} {} for a month or more{}.",
            if n == 1 {
                "hasn't been touched"
            } else {
                "haven't been touched"
            },
            match drafts {
                0 => String::new(),
                d if d == n && n == 1 => ", a draft".into(),
                d if d == n => ", all drafts".into(),
                1 => ", 1 of them a draft".into(),
                d => format!(", {d} of them drafts"),
            }
        ));
        g
    });

    // ── How long they have been open, against what is usual here ──
    let own = cycles(&hist, now - 90 * DAY, now);
    // A repository with few merges of its own is held to its org's.
    let wide: Vec<i64> = match i.repo {
        Some(r) if own.len() < MIN_MERGED_FOR_OWN => {
            let org = r.split('/').next();
            let h: Vec<&History> = i
                .hist
                .iter()
                .filter(|h| in_scope(org, None, &h.repo))
                .collect();
            cycles(&h, now - 90 * DAY, now)
        }
        _ => Vec::new(),
    };
    let borrowed = wide.len() > own.len();
    let merge_usual = usual(if borrowed { &wide } else { &own });
    let most = merge_usual["most_secs"].as_i64();
    let longer = most.map(|m| open.iter().filter(|o| age(o, now) > m).count());
    let ages_text = match (most, longer) {
        (Some(m), Some(0)) if !open.is_empty() => format!(
            "Most pull requests here merge within {}. None of the open ones has been open longer.",
            dur_words(m)
        ),
        (Some(m), Some(n)) if !open.is_empty() => format!(
            "Most pull requests here merge within {}. {n} {} been open longer than that.",
            dur_words(m),
            if n == 1 { "has" } else { "have" }
        ),
        _ => String::new(),
    };
    let mut by_age: Vec<&&Open> = open.iter().collect();
    by_age.sort_by_key(|o| std::cmp::Reverse(age(o, now)));
    let dots: Vec<Value> = by_age
        .iter()
        .take(MAX_DOTS)
        .map(|o| {
            let s = status_of(o);
            json!({
                "key": o.row.key,
                "repo": o.rec.repo,
                "number": o.rec.number,
                "title": o.rec.title,
                "url": o.row.url,
                "status": s.code(),
                "label": s.label(),
                "age_secs": age(o, now),
                "coderhelm": o.rec.author_is_coderhelm(),
            })
        })
        .collect();

    // ── How much history there is ──
    let org = i.org.or(i.repo.and_then(|r| r.split('/').next()));
    let backfills: Vec<&Backfill> = i
        .backfill
        .iter()
        .filter(|b| org.is_none_or(|o| b.owner.eq_ignore_ascii_case(o)))
        .collect();
    let read_back = !backfills.is_empty() && backfills.iter().all(|b| b.done);
    if !read_back {
        missing.push(json!({
            "path": "better",
            "reason": "history",
            "text": "CoderHelm is still reading merged and closed pull requests back from GitHub, so the trends may be missing or still change.",
        }));
    }

    // ── Is it getting better ──
    let closed = merge_rate::fates(i.hist, i.cleaned);
    let rate = merge_rate::report(&closed, |r| in_scope(i.org, i.repo, r), now);
    let speed = speed(&hist, now);
    let pile = if read_back {
        pile(&hist, &open, now)
    } else {
        Value::Null
    };
    // The headline figure: merged and kept, a week (`pr_kept`).
    let kept = if read_back {
        crate::pr_kept::build(&hist, now)
    } else {
        Value::Null
    };
    // What changed, why, and what would help (`pr_insights`).
    let insights = if read_back {
        let recs: Vec<&PrRecord> = open.iter().map(|o| &o.rec).collect();
        crate::pr_insights::build(&hist, &recs, now)
    } else {
        Value::Null
    };
    let first: Vec<i64> = hist
        .iter()
        .filter(|h| h.closed_at > now - 90 * DAY)
        .filter_map(|h| h.first_review_secs())
        .collect();

    json!({
        "scope": {"org": i.org, "repo": i.repo},
        "generated_at": rfc3339(now),
        "total": open.len(),
        "headline": headline(&count, open.len()),
        "groups": groups,
        "forgotten": forgotten,
        "ages": {
            "dots": dots,
            "shown": open.len().min(MAX_DOTS),
            "usual": merge_usual,
            "longer": longer,
            "text": ages_text,
        },
        "kept": kept,
        "insights": insights,
        "better": {"rate": rate, "speed": speed, "open": pile},
        "alerts": alerts(i, &open, &hist),
        "details": {
            "usual": [
                {"label": "From ready for review to merged", "usual": merge_usual, "days": 90},
                {"label": "From ready for review to a person's first review", "usual": usual(&first), "days": 90},
            ],
            "borrowed": borrowed,
            "reviewed": reviewed(&hist, now),
            "checks": checks(&open, &hist, now),
            "repos": repos(&open, &hist, now),
            "days": CLOSED_WINDOW_DAYS,
        },
        "history_read": read_back,
        "missing": missing,
        "unavailable": unavailable(&open, &hist, now),
    })
}

/// Every count the page shows, and that they add up: the groups and the
/// forgotten to the total, the headline to the groups.
pub fn counts_agree(v: &Value) -> bool {
    let total = v["total"].as_u64().unwrap_or(0);
    let g: u64 = v["groups"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|g| g["count"].as_u64().unwrap_or(0))
        .sum();
    let f = v["forgotten"]["count"].as_u64().unwrap_or(0);
    let of = |code: &str| {
        v["groups"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|g| g["code"] == code)
            .and_then(|g| g["count"].as_u64())
            .unwrap_or(0)
    };
    let stuck: u64 = v["groups"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|g| g["stuck"] == true)
        .map(|g| g["count"].as_u64().unwrap_or(0))
        .sum();
    g + f == total
        && v["headline"]["ready"].as_u64() == Some(of("ready"))
        && v["headline"]["stuck"].as_u64() == Some(stuck)
        && v["headline"]["forgotten"].as_u64() == Some(f)
        && v["ages"]["dots"].as_array().map_or(0, Vec::len) as u64 == total.min(MAX_DOTS as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn count(v: &[(Status, usize)]) -> BTreeMap<Status, usize> {
        v.iter().copied().collect()
    }

    #[test]
    fn the_headline_says_what_can_merge_and_what_is_stuck() {
        let h = |v: &[(Status, usize)]| {
            let t = v.iter().map(|x| x.1).sum();
            headline(&count(v), t)
        };
        assert_eq!(h(&[])["text"], "No pull requests are open.");
        assert_eq!(
            h(&[(Status::Ready, 1)])["text"],
            "The one open pull request can be merged right now."
        );
        assert_eq!(
            h(&[(Status::Ready, 4)])["text"],
            "All 4 open pull requests can be merged right now."
        );
        let v = h(&[
            (Status::Ready, 12),
            (Status::Conflicts, 5),
            (Status::ChecksFailing, 4),
            (Status::Review, 7),
            (Status::Forgotten, 3),
        ]);
        assert_eq!(
            v["text"],
            "12 pull requests can be merged right now. 9 are stuck."
        );
        assert_eq!(
            v["detail"],
            "Of the 31 open, 7 wait for a review and 3 are forgotten."
        );
        assert_eq!(
            h(&[(Status::Review, 2)])["text"],
            "Nothing is stuck. 2 pull requests wait for a review."
        );
        assert_eq!(
            h(&[(Status::Conflicts, 1), (Status::Draft, 1)])["text"],
            "Nothing can be merged right now. 1 is stuck."
        );
    }

    fn merged(n: u64, ready_days_ago: i64, took: i64) -> History {
        let ready = NOW - ready_days_ago * DAY;
        History {
            repo: "acme/web".into(),
            number: n,
            title: format!("Change {n}"),
            author_type: "person".into(),
            created_at: ready,
            ready_at: ready,
            merged: true,
            merged_at: ready + took,
            closed_at: ready + took,
            ..Default::default()
        }
    }

    // Monday 2026-01-05 12:00 UTC.
    const NOW: i64 = 1_767_571_200 + 12 * HOUR;

    #[test]
    fn each_month_of_the_speed_trend_names_its_slowest_pull_requests() {
        // 14 merged in the last 30 days, n hours each; 12 in November.
        let mut v: Vec<History> = (1..=14).map(|n| merged(n, 20, n as i64 * HOUR)).collect();
        v.extend((20..32).map(|n| merged(n, 60, (n as i64 - 18) * DAY)));
        let hist: Vec<&History> = v.iter().collect();
        let s = speed(&hist, NOW);
        let series = s["series"].as_array().unwrap();
        let last = series.last().unwrap();
        assert_eq!(last["label"], "Last 30 days");
        assert_eq!(last["merged"], 14);
        let prs = last["prs"].as_array().unwrap();
        assert_eq!(prs.len(), LISTED);
        assert_eq!(prs[0]["key"], "acme/web#14");
        assert_eq!(prs[0]["secs"], 14 * HOUR);
        assert_eq!(prs[0]["url"], "https://github.com/acme/web/pull/14");
        let secs: Vec<i64> = prs.iter().map(|p| p["secs"].as_i64().unwrap()).collect();
        assert!(secs.windows(2).all(|w| w[0] >= w[1]), "slowest first");
        let month = &series[series.len() - 2];
        assert_eq!(month["label"], "Nov");
        assert_eq!(month["merged"], 12);
        assert_eq!(month["prs"].as_array().unwrap().len(), LISTED);
        assert_eq!(month["prs"][0]["key"], "acme/web#31");
    }

    #[test]
    fn each_week_of_the_open_trend_names_who_was_open_and_adds_up() {
        // 15 opened 70 days ago; one closes every 4 days from 54 days
        // ago, the last one still to come.
        let v: Vec<History> = (1..=15)
            .map(|n| {
                let mut h = merged(n, 70, (12 + 4 * n as i64) * DAY);
                h.created_at = NOW - 70 * DAY + n as i64 * HOUR;
                h
            })
            .collect();
        let hist: Vec<&History> = v.iter().collect();
        let p = pile(&hist, &[], NOW);
        let series = p["series"].as_array().unwrap();
        assert!(!series.is_empty());
        for w in series {
            let n = w["open"].as_u64().unwrap();
            let shown = w["prs"].as_array().unwrap().len() as u64;
            assert!(shown <= LISTED as u64);
            assert_eq!(shown + w["more"].as_u64().unwrap(), n, "{w}");
        }
        let busy = series.iter().find(|w| w["open"] == 15).unwrap();
        assert_eq!(busy["more"], 5);
        // The oldest first, with how long it had been open that week.
        assert_eq!(busy["prs"][0]["key"], "acme/web#1");
        assert!(busy["prs"][0]["open_secs"].as_i64().unwrap() > 0);
        assert_eq!(busy["prs"][0]["still_open"], false);
    }

    #[test]
    fn durations_are_words() {
        assert_eq!(dur_words(90), "1 minute");
        assert_eq!(dur_words(5 * HOUR), "5 hours");
        assert_eq!(dur_words(30 * HOUR), "30 hours");
        assert_eq!(dur_words(3 * DAY), "3 days");
        assert_eq!(dur_words(DAY + 13 * HOUR), "2 days");
    }
}
